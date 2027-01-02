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

set -euo pipefail

# Synthetic only. The active WAL suffix must never enter the replay.
binary=${1:?checkpoint-layout-bench Linux binary}
device=${2:?Docker volume device}
number=${3:?cgroup major:minor}
out=${4:?new output directory}
dims=${ANTFLY_BENCH_SYNTHETIC_DIMS:-1536}
[[ -f "$binary" && "$number" =~ ^[0-9]+:[0-9]+$ ]] || exit 2
[[ "$dims" == 384 || "$dims" == 1536 ]] || exit 2
life=${ANTFLY_BENCH_WAL_LIFECYCLE:-0}
[[ "$life" == 0 || ( "$life" == 1 && "$dims" == 1536 ) ]] || exit 2
costs=${ANTFLY_BENCH_COST_PAIR:-0}
[[ "$costs" == 0 || ( "$costs" == 1 && "$life" == 1 ) ]] || exit 2
mkdir "$out"
digest=$(shasum -a 256 "$binary" | awk '{print $1}')
echo "$digest" >"$out/binary.sha256"
arms=(1-direct 1-compose 1-plan 1-control 2-control 2-plan 2-compose 2-direct)
if [[ "$costs" == 1 ]]; then
    arms=(1-direct-resolve 1-direct-capture 2-direct-capture 2-direct-resolve)
elif [[ "$life" == 1 ]]; then
    arms=(1-direct-logical 1-plan-logical 1-plan-scan 1-direct-scan
          2-direct-scan 2-plan-scan 2-plan-logical 2-direct-logical)
elif [[ "$dims" == 384 ]]; then
    # The smoke fixture does not emit full replacements.
    arms=(1-compose 1-plan 1-control 2-control 2-plan 2-compose)
fi
for spec in "${arms[@]}"; do
    log="$out/$spec.log"
    plan=0
    compose=0
    direct=0
    logical=0
    resolve=0
    case "$spec" in
        *-logical|*-capture) logical=1 ;;
        *-resolve) logical=1; resolve=1 ;;
    esac
    case "$spec" in
        *-plan|*-plan-*) plan=1 ;;
        *-compose) compose=1 ;;
        *-direct|*-direct-*) compose=1; direct=1 ;;
    esac
    docker run --rm -i --network=none --cpus=4 --memory=8g --memory-swap=8g \
        -e ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0 \
        --tmpfs /runner:exec,size=192m --device-read-iops "$device:300" -v /work -w /work \
        -e "FIXTURE_SHA256=$digest" -e "ANTFLY_BENCH_DENSE_IO_DEVICE=$number" \
        -e ANTFLY_BENCH_RESTART_PATH=fixture -e "ANTFLY_BENCH_COLD_PATCH_CHAIN=$((1-life))" \
        -e "ANTFLY_BENCH_FLATTEN_CHAIN=$life" -e "ANTFLY_BENCH_COLD_FLATTEN=$life" \
        -e "ANTFLY_BENCH_FLATTEN_HASH=$life" -e "ANTFLY_BENCH_COLD_SUFFIX=$life" \
        -e "ANTFLY_BENCH_REOPEN_SUFFIX=$life" -e "ANTFLY_BENCH_EVICT_SUFFIX=$life" \
        -e "ANTFLY_BENCH_COLD_RESTART_SUFFIX=$life" -e "ANTFLY_BENCH_LOGICAL_DELTAS=$logical" \
        -e "ANTFLY_BENCH_RESOLVE_LOGICAL_COSTS=$resolve" \
        -e "ANTFLY_EXPERIMENT_REOPEN_NODE_PLAN=$life" -e "ANTFLY_EXPERIMENT_FLATTEN_SCAN_PLAN=$life" \
        -e "ANTFLY_EXPERIMENT_DEFER_CHECKPOINT_PATCHES=$life" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN=$life" -e "ANTFLY_EXPERIMENT_FLATTEN_DIRECTORY_PLAN=$life" \
        -e ANTFLY_BENCH_TIGHT_SCAN_EDGES=1 -e ANTFLY_BENCH_DB_POLICY=1 \
        -e "ANTFLY_BENCH_SYNTHETIC_DIMS=$dims" -e ANTFLY_BENCH_SYNTHETIC_ROWS=4096 \
        -e ANTFLY_CHECKPOINT_PREFIX=3840 -e ANTFLY_BENCH_WAL_CONTROL=1 -e "ANTFLY_BENCH_WAL_DIRECT=$direct" \
        -e "ANTFLY_BENCH_WAL_COMPOSE=$compose" -e "ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=$plan" \
        "${ANTFLY_BENCH_ALPINE_IMAGE:-alpine:3.22}" sh -ec '
            cat >/runner/fixture
            chmod 500 /runner/fixture
            echo "$FIXTURE_SHA256  /runner/fixture" | sha256sum -c -
            grep -E "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300( |$)" /sys/fs/cgroup/io.max
            dd if=/dev/zero of=counter-init bs=4096 count=1 conv=fsync
            exec /runner/fixture --suite-filter "segmented HBC compares checkpoint layouts"
        ' <"$binary" >"$log" 2>&1 || { tail -15 "$log" >&2; exit 1; }
    grep -q '^1 passed; 0 skipped; 0 failed; 0 leaked.' "$log"
    grep -E '^checkpoint_order queries=8 boundaries=5 sha256=[0-9a-f]{64}$' "$log" >"$out/$spec.order"
    if [[ "$spec" != "${arms[0]}" ]]; then
        cmp "$out/${arms[0]}.order" "$out/$spec.order"
    fi
    echo "$spec"
    grep -E '^checkpoint_(patch_audit|composed|cold|suffix arm=delta)' "$log"
done
"${PYTHON:-python3}" "$(dirname "$0")/hbc_compose.py" "$out" >"$out/summary.json"
