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

# Run the same short resident training job in alternating order. Exit
# nonzero on a changed state, greater device peak, or slower median.
set -euo pipefail
if [[ $# != 5 ]]; then
    echo "usage: $0 embeddinggemma2|inkling2|inkling2-head baseline-bin candidate-bin job.json|train.jsonl NEW_RESULTS_DIR" >&2
    exit 2
fi
model=$1
baseline=$(realpath "$2")
candidate=$(realpath "$3")
data=$(realpath "$4")
mkdir "$5"
root=$(realpath "$5")
case "$model" in
    embeddinggemma2) ;;
    inkling2|inkling2-head) : "${ANTFLY_INKLING2_MODEL_DIR:?set the Inkling 2 Mini model directory}" ;;
    *) exit 2 ;;
esac
sha256sum "$baseline" "$candidate" "$data" > "$root/inputs.sha256"
steps=16
if [[ $model == inkling2-head ]]; then steps=256; fi
if [[ $model == inkling2 ]]; then
    steps=${INKLING_STEPS:-16}
    if [[ ! $steps =~ ^[1-9][0-9]*$ ]] || (( steps < 16 )); then
        echo "INKLING_STEPS must be an integer of at least 16" >&2
        exit 2
    fi
fi
run_job() {
    local label=$1 bin=$2 run="$root/$1"
    mkdir "$run"
    if [[ $model == embeddinggemma2 ]]; then
        jq --arg output "$run/export" '.output_dir = $output | .checkpoint_every_steps = 16' "$data" > "$run/job.json"
        "$bin" "$run/job.json" --stop-after-steps 16 > "$run/log" 2>&1
        grep '^{"event":"step"' "$run/log" | jq -s '[.[].step_ms | . / 1000]' > "$run/times.json"
        jq -e '.tracked_peak_device_bytes' "$run/export/result.json" > "$run/peak"
        grep '^{"event":"step"' "$run/log" | jq -s '[.[].loss]' > "$run/losses.json"
        sha256sum < "$run/export/checkpoint-00000016/training.safetensors" > "$run/state.sha256"
        sha256sum < "$run/export/checkpoint-00000016/state.json" >> "$run/state.sha256"
    elif [[ $model == inkling2-head ]]; then
        "$bin" "$ANTFLY_INKLING2_MODEL_DIR" "$data" "$run/export" --rank 4 --targets head \
            --steps "$steps" --seed 7 > "$run/log" 2>&1
        jq -e '.adapter_reload_exact == true' "$run/export/result.json" > /dev/null
        jq -e '.device_peak_bytes' "$run/export/result.json" > "$run/peak"
        # The head CLI prints seconds at 100 us resolution. Keep exact
        # endpoint NLLs alongside the less precise per-update samples.
        awk '/^step / {sub("seconds=","",$6); print $6}' "$run/log" | jq -s . > "$run/times.json"
        awk '/^step / {sub("loss=","",$3); print $3}' "$run/log" | jq -s . > "$run/losses.json"
        sha256sum < "$run/export/adapter_model.safetensors" > "$run/state.sha256"
        jq -c '[.train_nll_before,.train_nll_after]' "$run/export/result.json" >> "$run/state.sha256"
    else
        "$bin" "$ANTFLY_INKLING2_MODEL_DIR" "$data" "$run/export" --rank 4 --targets all \
            --steps "$steps" --seed 7 --save-state > "$run/log" 2>&1
        jq -e '.adapter_reload_exact == true' "$run/export/result.json" > /dev/null
        jq '.step_seconds' "$run/export/result.json" > "$run/times.json"
        jq '.step_losses' "$run/export/result.json" > "$run/losses.json"
        jq -e '.device_peak_bytes' "$run/export/result.json" > "$run/peak"
        sha256sum < "$run/export/training_state.safetensors" > "$run/state.sha256"
        sha256sum < "$run/export/adapter_model.safetensors" >> "$run/state.sha256"
    fi
    jq -e --argjson steps "$steps" 'length == $steps and all(.[]; type == "number" and isfinite)' "$run/losses.json" > /dev/null
    jq -e --argjson steps "$steps" --arg run "$label" --slurpfile peak "$run/peak" '
        if length != $steps or any(.[]; type != "number" or . <= 0 or (isfinite|not)) or ($peak[0] <= 0)
        then error("invalid sample") else
        {run: $run, steps: $steps, peak_bytes: $peak[0],
         median_seconds: (.[3:] | sort | (.[length/2|floor] + .[(length-1)/2|floor])/2)} end
    ' "$run/times.json" | tee "$run/stats.json"
    if [[ $label != baseline1 ]]; then
        cmp "$root/baseline1/state.sha256" "$run/state.sha256"
        cmp "$root/baseline1/losses.json" "$run/losses.json"
    fi
}
run_job baseline1 "$baseline"
run_job candidate1 "$candidate"
run_job candidate2 "$candidate"
run_job baseline2 "$baseline"
jq -s '
    def summary($name):
        map(select(.run|startswith($name))) |
        {peak_bytes: (map(.peak_bytes)|max), seconds: (map(.median_seconds)|add/length)};
    {baseline: summary("baseline"), candidate: summary("candidate")} |
    .pass = (.candidate.seconds <= .baseline.seconds and .candidate.peak_bytes <= .baseline.peak_bytes)
' "$root"/*/stats.json | tee "$root/comparison.json"
jq -e .pass "$root/comparison.json" > /dev/null
