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

# Fast storage-only screen. No corpus, privileged Docker flags or server.
# The compiled fixture checks pre/post-publication and reopened rankings.
binary=${1:?Linux checkpoint-layout-bench binary}
out=${2:?new output directory}
[[ -f "$binary" ]] || exit 2
binary=$(cd "$(dirname "$binary")" && pwd)/$(basename "$binary")
# Supply both the Docker VM block device and its cgroup major:minor
# for a cold ABBA comparison. Eviction targets only the fixture files.
cold=()
trials=(0 1)
if [[ $# == 4 && $3 == /dev/* && $4 =~ ^[0-9]+:[0-9]+$ ]]; then
    cold=(--device-read-iops "$3:300" --memory-swap=8g
          -e "ANTFLY_BENCH_DENSE_IO_DEVICE=$4" -e ANTFLY_BENCH_RESTART_PATH=fixture
          -e ANTFLY_BENCH_COLD_PATCH_CHAIN=1)
    trials+=(1-repeat 0-repeat)
elif [[ $# != 2 ]]; then
    echo "Expected binary output [device major:minor]" >&2
    exit 2
fi
mkdir "$out"
shasum -a 256 "$binary" >"$out/binary.sha256"
for trial in "${trials[@]}"; do
    budget=${trial%%-*}
    log="$out/budget-$trial.log"
    shasum -a 256 -c "$out/binary.sha256" >/dev/null
    docker run --rm --pull=never --network none --cpus 4 --memory 8g \
        -v "$binary:/bench:ro" -v /work -w /work ${cold[@]+"${cold[@]}"} \
        -e ANTFLY_BENCH_SYNTHETIC_ROWS=4096 -e ANTFLY_CHECKPOINT_PREFIX=3840 \
        -e ANTFLY_BENCH_SYNTHETIC_DIMS=1536 -e ANTFLY_BENCH_DB_POLICY=1 \
        -e ANTFLY_EXPERIMENT_NODE_PATCH_BUDGET="$budget" \
        "${ANTFLY_BENCH_ALPINE_IMAGE:-alpine:3.22}" sh -ec '
            if test -n "${ANTFLY_BENCH_DENSE_IO_DEVICE:-}"; then
                grep -E "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300( |$)" /sys/fs/cgroup/io.max
                dd if=/dev/zero of=counter-init bs=4096 count=1 conv=fsync
            fi
            exec timeout 300 /bench --suite-filter "segmented HBC compares checkpoint layouts"
        ' \
        >"$log" 2>&1 || { tail -15 "$log" >&2; exit 1; }
    grep -qx '1 passed; 0 skipped; 0 failed; 0 leaked.' "$log"
    grep -E '^checkpoint_order queries=8 boundaries=5 sha256=[0-9a-f]{64}$' "$log" >"$log.order"
    [[ $(wc -l <"$log.order") -eq 1 ]]
    awk -v budget="$budget" -v cuts="$log.cuts" '
        /^checkpoint_layout layout=delta / {
            n++
            wal=through=charged=-1
            for (i=3;i<=NF;i++) {
                split($i, a, "=")
                if (a[1]=="through") through=a[2]
                if (a[1]=="wal") wal=a[2]
                if (a[1]=="direct_node_bytes") {seen++; charged=a[2]; direct+=charged}
                if (a[1]=="node_lookup_ns") lookup+=a[2]
                if (a[1]=="written") written+=a[2]
            }
            if (through!=3840+n*64 || wal<=0 || charged<0 || 16*charged>wal) bad=1
            print through, wal >cuts
        }
        END {
            if (bad || n!=4 || seen!=4 || written<=0 || (direct>0)!=budget) exit 1
            print "budget=" budget, "direct_node_bytes=" direct, "written=" written, "node_lookup_ns=" lookup
        }' "$log"
    grep '^checkpoint_suffix arm=delta ' "$log"
    if [[ "$trial" != 0 ]]; then
        cmp "$out/budget-0.log.cuts" "$log.cuts"
        cmp "$out/budget-0.log.order" "$log.order"
    fi
done
cat "$out/budget-1.log.order"

if [[ $# == 4 ]]; then
    python3 -B - "$(dirname "$0")" "$out" <<'PYTHON'
import json
from pathlib import Path
import sys
sys.path.insert(0, sys.argv[1])
from hbc_lifecycle import isolated_node_trials

root = Path(sys.argv[2])
report = isolated_node_trials([
    (root / f"budget-{trial}.log").read_text()
    for trial in ("0", "1", "1-repeat", "0-repeat")
])
(root / "cold.json").write_text(json.dumps(report, indent=2) + "\n")
for run in report["runs"]:
    print("checkpoint", {key: run[key] for key in (
        "checkpoint_reads", "checkpoint_read_bytes", "checkpoint_write_bytes",
        "wall_ns", "node_lookup_ns", "segment_bytes"
    )})
print("both_beat_both", report["both_beat_both"])
PYTHON
fi
