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

# Source this file in a comparison script. On a dedicated host, sample
# outside the trainer and refuse timing data if another process was seen.
# Launch native executables directly so $! identifies the CUDA client.
run_training_sample() (
    set -euo pipefail
    local directory=$1
    shift
    if [[ ${ANTFLY_PLAN_REQUIRE_IDLE:-0} != 1 ]]; then
        exec "$@" > "$directory/log" 2>&1
    fi

    local pid status=0 contaminated=0 seen=0 client=''
    local log="$directory/clients.csv"
    : > "$log"
    sample_clients() {
        local expected=$1 clients uuid owner
        if ! clients=$(nvidia-smi --query-compute-apps=gpu_uuid,pid --format=csv,noheader,nounits); then
            echo "Could not query GPU clients" >&2
            return 1
        fi
        while IFS=, read -r uuid owner; do
            [[ -n $uuid ]] || continue
            owner=${owner//[[:space:]]/}
            printf '%s,%s,%s,%s\n' "$EPOCHREALTIME" "$expected" "$uuid" "$owner" >> "$log"
            # EmbeddingGemma2 supervises a direct worker of the same executable.
            # Reject unrelated clients and multiple trainer processes.
            if [[ $expected == idle || ! $owner =~ ^[0-9]+$ || ( -n $client && $client != "$owner" ) ]]; then
                contaminated=1
            elif [[ $owner == "$expected" ]] ||
                 { [[ /proc/$owner/exe -ef /proc/$expected/exe ]] &&
                   grep -Eq "^PPid:[[:space:]]+$expected$" "/proc/$owner/status"; }; then
                seen=1
                client=$owner
            else
                contaminated=1
            fi
        done <<< "$clients"
    }

    sample_clients idle
    if (( contaminated )); then
        echo "GPU busy before launch. See $log" >&2
        exit 1
    fi
    "$@" > "$directory/log" 2>&1 &
    pid=$!
    while kill -0 "$pid" 2>/dev/null; do
        sample_clients "$pid" || contaminated=1
        sleep 0.5
    done
    wait "$pid" || status=$?
    sample_clients idle
    if (( status != 0 )); then
        echo "Training failed ($status). See $directory/log" >&2
        exit "$status"
    fi
    if (( contaminated || !seen )); then
        echo "GPU isolation unverified for PID $pid. See $log" >&2
        exit 1
    fi
)

# Compare synchronized update windows only against other windows.
# Verify the update count independently against the report or step log.
read_training_window() {
    jq -Rne --arg run "$2" --argjson steps "$3" '
        [inputs | select(startswith("training_window"))] |
        if length != 1 then error("expected one training window") else .[0] end |
        capture("^training_window updates=(?<n>[0-9]+) elapsed_ns=(?<ns>[0-9]+) peak_bytes=(?<peak>[0-9]+)$") |
        map_values(tonumber) |
        if .n != $steps or .n < 8 or any(.[]; (isfinite|not) or .<=0)
        then error("invalid training window") else
        {run:$run, steps:.n, peak_bytes:.peak, mean_seconds:(.ns/1e9/.n)} end
    ' "$1/log" | tee "$1/stats.json"
}

# Each driver supplies run_job LABEL BIN and validates exact outputs.
compare_training_orders() {
    local metric=$1
    run_job baseline1 "$baseline"
    run_job candidate1 "$candidate"
    run_job candidate2 "$candidate"
    run_job baseline2 "$baseline"
    if [[ ${ANTFLY_TRAIN_BOTH_ORDERS:-0} == 1 ]]; then
        run_job candidate3 "$candidate"
        run_job baseline3 "$baseline"
        run_job baseline4 "$baseline"
        run_job candidate4 "$candidate"
    fi
    jq -s --arg metric "$metric" --arg idle "${ANTFLY_PLAN_REQUIRE_IDLE:-0}" '
        def summary($name):
            map(select(.run|startswith($name))) |
            {peak_bytes: (map(.peak_bytes)|max), seconds: (map(.median_seconds // .mean_seconds)|add/length)};
        {metric:$metric, baseline: summary("baseline"), candidate: summary("candidate"), launches:length, isolation_checked:($idle=="1")} |
        .pass = (.candidate.seconds <= .baseline.seconds and .candidate.peak_bytes <= .baseline.peak_bytes)
    ' "$root"/{baseline,candidate}*/stats.json | tee "$root/comparison.json"
    jq -e .pass "$root/comparison.json" > /dev/null
}
