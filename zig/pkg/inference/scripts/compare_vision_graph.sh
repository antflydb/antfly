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
if [[ $# != 4 ]]; then
    echo "usage: $0 baseline-bin candidate-bin job.json NEW_RESULTS_DIR" >&2
    exit 2
fi
baseline=$(realpath -e "$1")
candidate=$(realpath -e "$2")
data=$(realpath -e "$3")
jq -e '.target == "vision" and .method == "lora"' "$data" >/dev/null
train=$(jq -er '.train_file' "$data")
jq -se 'length > 0 and all(.[]; (.image_paths | length) > 0)' "$train" >/dev/null
mkdir "$4"
root=$(realpath "$4")
sha256sum "$baseline" "$candidate" "$data" "$train" > "$root/inputs.sha256"

run_job() {
    local bin=$1 run="$root/$2" steps i file
    mkdir "$run"
    jq --arg dir "$run/export" '.output_dir = $dir | .capture_trajectory = true' "$data" > "$run/job.json"
    "$bin" "$run/job.json" > "$run/log" 2>&1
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

