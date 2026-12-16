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

# Check native vocabulary-head gradients, exports and cross-version Qwen4
# continuation on the same frozen features. Use one worker for both binaries.
set -euo pipefail
source "$(dirname "$0")/training_sample.sh"
if [[ $# != 5 ]]; then
    echo "usage: $0 qwen4|gemma4 BASELINE CANDIDATE chats.jsonl|job.json NEW_RESULTS_DIR" >&2
    exit 2
fi
# Keep the paired check and Qwen4's exact half-run continuation at
# the same step budget as the timed jobs. Gemma accepts at most 10k.
steps=${ANTFLY_HEAD_STEPS:-32}
if [[ ! $steps =~ ^[1-9][0-9]{0,4}$ ]] || (( steps < 32 || steps > 10000 || steps % 2 )); then
    echo "ANTFLY_HEAD_STEPS must be an even integer between 32 and 10000" >&2
    exit 2
fi
half=$((steps / 2))
model=$1
baseline=$(realpath -e "$2")
candidate=$(realpath -e "$3")
data=$(realpath -e "$4")
case "$model" in
    qwen4) : "${ANTFLY_QWEN4_MODEL_DIR:?set the Qwen4 NVFP4 directory}" ;;
    gemma4) jq -e '.examples | length > 0' "$data" >/dev/null ;;
    *) exit 2 ;;
esac
mkdir "$5"
root=$(realpath "$5")
sha256sum "$baseline" "$candidate" "$data" > "$root/inputs.sha256"

run_head() {
    local bin=$1 run="$root/$2" start=$3
    mkdir "$run"
    if [[ $model == gemma4 ]]; then
        jq --arg path "$run/export" --argjson steps "$steps" '.output_dir = $path | .steps = $steps' "$data" > "$run/job.json"
        run_training_sample "$run" "$bin" "$run/job.json"
        grep -q '^Gemma4 .* rank=0/1$' "$run/log"
        grep '^rank=0 step=' "$run/log" > "$run/updates"
        grep '^rank=0 example=' "$run/log" > "$run/scores"
        test "$(wc -l < "$run/scores")" -eq "$(jq '.examples | length' "$data")"
    else
        local -a extra=()
        if (( start )); then
            extra=(--resume-state "$root/control/export.checkpoints/step-$half/training_state.safetensors")
        elif [[ $2 == control ]]; then
            extra=(--checkpoint-every "$half")
        fi
        run_training_sample "$run" "$bin" train "$ANTFLY_QWEN4_MODEL_DIR" "$data" "$run/export" --feature-cache "$root/features" \
            --steps "$steps" --rank 4 --batch-size 3 --save-state "${extra[@]}"
        jq -e --argjson steps "$steps" --argjson start "$start" --argjson hit "$([[ $2 == control ]] && echo false || echo true)" '
            .resumed_steps == $start and .feature_cache_hit == $hit and .world_size == 1 and
            .steps == $steps and .train_tokens > 0 and (.train_nll_after | type == "number" and isfinite)
        ' "$run/export/result.json" >/dev/null
        grep '^step=' "$run/log" > "$run/updates"
        jq -c '[.features_blake3,.base_head_sha256,.train_tokens,.train_nll_after]' "$run/export/result.json" > "$run/scores"
        sha256sum < "$run/export/training_state.safetensors" > "$run/state.sha256"
    fi
    test "$(wc -l < "$run/updates")" -eq "$((steps-start))"
    if grep -Eiq '=[-+]?(nan|inf)' "$run/updates" "$run/scores"; then exit 1; fi
    sha256sum < "$run/export/adapter_model.safetensors" > "$run/adapter.sha256"
    if [[ $2 != control ]]; then
        tail -n "$((steps-start))" "$root/control/updates" | cmp - "$run/updates"
        cmp "$root/control/scores" "$run/scores"
        cmp "$root/control/adapter.sha256" "$run/adapter.sha256"
        if [[ $model == qwen4 ]]; then cmp "$root/control/state.sha256" "$run/state.sha256"; fi
    fi
}

run_head "$baseline" control 0
run_head "$candidate" candidate 0
if [[ $model == qwen4 ]]; then run_head "$candidate" resumed "$half"; fi
echo "$model head updates, scores and exports matched"

# Keep cache preparation, checkpoint I/O and resume outside timing.
if [[ ${ANTFLY_TRAIN_WINDOW:-0} == 1 ]]; then
    run_job() {
        run_head "$2" "$1" 0
        read_training_window "$root/$1" "$1" "$steps"
    }
    compare_training_orders window_mean
fi
