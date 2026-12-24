#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Compare local accumulation against either two physical GPUs or two
# workers sharing a single GPU via the test-only collective transport.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${ANTFLY_INKLING2_MODEL_DIR:?point to the released Inkling 2 Mini checkpoint}"
trainer="$PWD/zig-out/bin/antfly-inference-inkling2-train-cuda"
model=$(realpath "$ANTFLY_INKLING2_MODEL_DIR")
files=(adapter_model.safetensors training_state.safetensors)
qat=()
if [[ ${1:-} == --qat ]]; then
    shift
    qat=(--arithmetic fast --qat-q8-0-start 0)
    files+=(qat/projections.gguf)
fi
case ${1:-} in
    "") ;;
    --loopback) pair=(bash scripts/test_cuda_ranks.sh) ;;
    --two-gpu) pair=("$PWD/zig-out/bin/cuda-train-launch" --gpus 2 --timeout 600 --) ;;
    *) echo "usage: $0 [--qat] [--loopback|--two-gpu]" >&2; exit 2 ;;
esac
mkdir -p .zig-cache
work=$(mktemp -d "$PWD/.zig-cache/inkling-controls.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/metrics"
train="$work/train.jsonl"
cat > "$train" <<'JSON'
{"messages":[{"role":"user","content":"Two plus two?"},{"role":"assistant","content":"Four."}]}
{"messages":[{"role":"user","content":"Name one color."},{"role":"assistant","content":"Blue."}]}
JSON
cat > "$work/eval.jsonl" <<'JSON'
{"messages":[{"role":"user","content":"Name a fruit."},{"role":"assistant","content":"A green apple."}]}
JSON

# A large delta forces the patience counter to expire at update three,
# even if a later evaluation sets a small new minimum.
flags=("${qat[@]}" --targets all --rank 4 --seed 7 --save-state --eval-dataset "$work/eval.jsonl"
       --scoring validation --eval-every 1 --patience 2 --min-delta 100
       --max-grad-norm 0.2 --warmup-steps 2 --decay-end-step 5)
single=("${flags[@]}" --accumulation-steps 2)
"$trainer" "$model" "$train" "$work/full" "${single[@]}" --steps 5 --metrics-dir "$work/metrics" \
    --next "$train" "$work/partial" "${single[@]}" --steps 2 \
    --next "$train" "$work/resume" "${single[@]}" --steps 5 \
        --resume-state "$work/partial/training_state.safetensors"

for file in "${files[@]}"; do
    cmp "$work/full/$file" "$work/resume/$file"
done
test -s "$work/full/best-step-1/adapter_model.safetensors"
grep -q '"stopped_early": true' "$work/full/result.json"
grep -q '"steps": 3,' "$work/full/result.json"
grep -q '"resumed_steps": 2,' "$work/resume/result.json"
test "$(grep -c '"event":"update"' "$work/metrics/rank-0.jsonl")" -eq 3
test "$(grep -c '"event":"validation"' "$work/metrics/rank-0.jsonl")" -eq 3

if [[ -n ${1:-} ]]; then
    # One validation row leaves rank one idle for scoring. Both workers
    # must still participate in each score collective and stop together.
    mkdir "$work/dual-metrics"
    "${pair[@]}" "$trainer" "$model" "$train" "$work/dual" \
        "${flags[@]}" --distributed-eval --steps 5 --metrics-dir "$work/dual-metrics" \
        --next "$train" "$work/dual-partial" "${flags[@]}" --distributed-eval --steps 2
    # Launcher preflight requires all resume inputs before either worker starts.
    "${pair[@]}" "$trainer" "$model" "$train" "$work/dual-resume" \
        "${flags[@]}" --distributed-eval --steps 5 \
        --resume-state "$work/dual-partial/training_state.safetensors"
    for file in "${files[@]}"; do
        cmp "$work/dual/$file" "$work/dual-resume/$file"
    done
    for rank in 0 1; do
        test "$(grep -c '"event":"update"' "$work/dual-metrics/rank-$rank.jsonl")" -eq 3
    done
    cmp "$work/full/adapter_model.safetensors" "$work/dual/adapter_model.safetensors"
    if (( ${#qat[@]} )); then
        cmp "$work/full/qat/projections.gguf" "$work/dual/qat/projections.gguf"
        grep -q '"qat_updates": 3,' "$work/dual/result.json"
    fi
    diff <(grep '"eval_nll_after"' "$work/full/result.json") \
         <(grep '"eval_nll_after"' "$work/dual/result.json")
fi
echo "PASS native Inkling training controls"
