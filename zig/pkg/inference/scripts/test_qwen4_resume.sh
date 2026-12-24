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

# One GPU, two native launchers, and a small chat fixture with an even
# supervised token count. Checkpoint after step three of five.
set -euo pipefail
if (( $# < 2 )); then
    echo "usage: $0 MODEL DATASET [--eval-dataset FILE] [--feature-cache DIR] [--check-local] [--qat-q8-0-start N]" >&2
    exit 1
fi
package=$(cd "$(dirname "$0")/.." && pwd)
model=$1
data=$2
shift 2
mkdir -p "$package/.zig-cache"
root=$(mktemp -d "$package/.zig-cache/test-qwen.XXXXXXXX")
trap 'rm -rf -- "$root"' EXIT
cache=$root/features
check_local=false
eval_args=()
qat_args=()
while (( $# )); do
    case $1 in
        --eval-dataset) eval_args=("$1" "$2"); shift 2 ;;
        --feature-cache) cache=$2; shift 2 ;;
        --qat-q8-0-start) qat_args=("$1" "$2"); shift 2 ;;
        --check-local) check_local=true; shift ;;
        *) echo "unknown argument $1" >&2; exit 1 ;;
    esac
done
run_training() {
    local name=$1
    shift
    bash "$package/scripts/test_cuda_ranks.sh" "$package/zig-out/bin/antfly-inference-qwen4-train-cuda" \
        train "$model" "$data" "$root/$name" --steps 5 --rank 4 --batch-size 6 --save-state \
        "${eval_args[@]}" "${qat_args[@]}" "$@"
}
compare_runs() {
    local file
    for file in training_state.safetensors adapter_model.safetensors; do
        cmp "$root/full/$file" "$root/$1/$file"
    done
    if (( ${#qat_args[@]} )); then
        cmp "$root/full/qat/projections.gguf" "$root/$1/qat/projections.gguf"
    fi
    local pattern='"(features_blake3|train_nll_after|eval_nll_after)"'
    grep -E "$pattern" "$root/full/result.json" > "$root/full.metrics"
    grep -E "$pattern" "$root/$1/result.json" > "$root/$1.metrics"
    cmp "$root/full.metrics" "$root/$1.metrics"
    echo "PASS $1 matched adapter, training state, feature digest and final losses"
}
expect_failure() {
    local name=$1 expected=$2
    shift 2
    if run_training "$name" --feature-cache "$cache" "$@" > "$root/$name.log" 2>&1 ||
       ! grep -q "$expected" "$root/$name.log" || [[ -e $root/$name ]]; then
        cat "$root/$name.log" >&2
        exit 1
    fi
    echo "PASS $name rejected with $expected"
}
hit=false
if [[ -d $cache ]]; then hit=true; fi
run_training full --feature-cache "$cache" --checkpoint-every 3
grep -q "\"feature_cache_hit\": $hit" "$root/full/result.json"
step=$root/full.checkpoints/step-3/training_state.safetensors
run_training resumed --feature-cache "$cache" --resume-state "$step"
grep -q '"resumed_steps": 3' "$root/resumed/result.json"
grep -q '"feature_cache_hit": true' "$root/resumed/result.json"
compare_runs resumed
if (( ${#qat_args[@]} )); then
    saved_qat_args=("${qat_args[@]}")
    qat_args=()
    expect_failure missing-qat LoraTrainingStateConfigurationMismatch --resume-state "$step"
    qat_args=("${saved_qat_args[@]}")
fi
expect_failure changed-seed LoraTrainingStateConfigurationMismatch --resume-state "$step" --seed 8
# Flip one low bit of the first FP32 value after the SafeTensors header.
cp "$step" "$root/damaged"
offset=$((8 + $(od -An -tu8 -N8 "$step")))
byte=$(od -An -tu1 -j "$offset" -N1 "$step")
printf '%b' "$(printf '\\%03o' "$((byte ^ 1))")" | dd of="$root/damaged" bs=1 seek="$offset" conv=notrunc status=none
expect_failure corrupted TrainingStateChecksumMismatch --resume-state "$root/damaged"
if [[ $check_local == true ]]; then
    run_training local --feature-storage local --resume-state "$step"
    compare_runs local
fi
