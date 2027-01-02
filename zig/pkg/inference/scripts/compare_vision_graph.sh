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

# Compare all vision factor and dense gradients, including the merger.
# Usage: compare_vision_graph.sh BASELINE CANDIDATE JOB.json NEW_RESULTS_DIR
# Use a small image-only fixture with at least eight equal-work updates.
# Trajectory files include dense gradients. Check available space first.
set -euo pipefail
source "$(dirname "$0")/training_sample.sh"
if [[ $# != 4 ]]; then
    echo "usage: $0 baseline-bin candidate-bin job.json NEW_RESULTS_DIR" >&2
    exit 2
fi
baseline=$(realpath -e "$1")
candidate=$(realpath -e "$2")
data=$(realpath -e "$3")
window=${ANTFLY_TRAIN_WINDOW:-0}
if [[ $window == 1 ]]; then
    jq -e '.method=="lora" or .method=="qlora"' "$data" >/dev/null
else
    jq -e '.target == "vision" and .method == "lora"' "$data" >/dev/null
fi
train=$(jq -er '.train_file' "$data")
if [[ $window != 1 || $(jq -r '.target' "$data") == vision ]]; then
    jq -se 'length > 0 and all(.[]; (.image_paths | length) > 0)' "$train" >/dev/null
fi
mkdir "$4"
root=$(realpath "$4")
sha256sum "$baseline" "$candidate" "$data" "$train" > "$root/inputs.sha256"

# The window gate covers both decision and vision adapters. Disable
# trajectory snapshots so their copies and writes cannot bias the loop.
if [[ $window == 1 ]]; then
    run_job() {
        local run="$root/$1"
        mkdir "$run"
        jq --arg dir "$run/export" '.output_dir=$dir | .capture_trajectory=false' "$data" > "$run/job.json"
        run_training_sample "$run" "$2" "$run/job.json"
        local report="$run/export/report.json"
        jq -e --slurpfile job "$run/job.json" '
            .backend=="cuda" and .world_size==1 and .updates>=8 and
            (.target // "decision")==($job[0].target // "decision") and
            .updates==(.step_nll|length) and all(.step_nll[]; type=="number" and isfinite) and
            (.target_weights|length>0)' "$report" >/dev/null
        test -s "$run/export/adapter_model.safetensors"
        if [[ $1 != baseline1 ]]; then
            cmp "$root/baseline1/export/report.json" "$report"
            cmp "$root/baseline1/export/adapter_model.safetensors" "$run/export/adapter_model.safetensors"
        fi
        read_training_window "$run" "$1" "$(jq '.updates' "$report")"
    }
    compare_training_orders window_mean
    exit 0
fi

run_job() {
    local bin=$1 run="$root/$2" steps i file
    mkdir "$run"
    jq --arg dir "$run/export" '.output_dir = $dir | .capture_trajectory = true' "$data" > "$run/job.json"
    run_training_sample "$run" "$bin" "$run/job.json"
    local report="$run/export/report.json"
    steps=$(jq -e '.updates' "$report")
    jq -e '.target == "vision" and .backend == "cuda" and .world_size == 1 and
        .updates >= 8 and .updates == (.step_nll | length) and
        all(.step_nll[]; type == "number" and isfinite) and
        (.target_weights | length > 0)' "$report" >/dev/null
    (
        cd "$run/export"
        sha256sum initial.safetensors adapter_model.safetensors
        for ((i=1; i<=steps; i++)); do
            file="step-$i.safetensors"
            test -s "$file"
            sha256sum "$file"
        done
    ) > "$run/trajectory.sha256"
    # A snapshot synchronizes the gradients. Difference successive snapshot
    # completion times after three warm-ups. This includes host copy and I/O.
    for ((i=3; i<=steps; i++)); do
        date --date="$(stat --format=%y "$run/export/step-$i.safetensors")" +%s.%N
    done | jq -s '
        [range(1; length) as $i | .[$i] - .[$i-1]] |
        if any(.[]; . <= 0) then error("non-monotonic snapshot times") else
        {samples: ., median_seconds: (sort | (.[length/2|floor] + .[(length-1)/2|floor])/2)} end
    ' > "$run/intervals.json"
}
run_job "$baseline" baseline
run_job "$candidate" candidate
cmp "$root/baseline/trajectory.sha256" "$root/candidate/trajectory.sha256"
cmp "$root/baseline/export/report.json" "$root/candidate/export/report.json"
jq -s '{exact: true, baseline: .[0], candidate: .[1],
    interval_ratio: (.[1].median_seconds / .[0].median_seconds)}' \
    "$root"/{baseline,candidate}/intervals.json | tee "$root/comparison.json"

