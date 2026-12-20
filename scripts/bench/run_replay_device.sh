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
binary=${1:?cold-storage-tests Linux binary}
out=${2:?new receipt directory}
device=${3:?Docker block device}
counter=${4:?cgroup major:minor}
[[ -f "$binary" && "$device" == /dev/* && "$counter" =~ ^[0-9]+:[0-9]+$ ]] || exit 2
binary=$(cd "$(dirname "$binary")" && pwd)/$(basename "$binary")
mkdir "$out"
shasum -a 256 "$binary" >"$out/binary.sha256"
for trial in alone shipping permit scope paced paced-repeat scope-repeat permit-repeat shipping-repeat alone-repeat; do
    replay=1 budget=0 scoped=0 paced=0
    case ${trial%%-*} in
        alone) replay=0 ;;
        permit) budget=1 ;;
        scope) budget=1 scoped=1 ;;
        paced) budget=1 scoped=1 paced=1 ;;
    esac
    log="$out/$trial.log"
    shasum -a 256 -c "$out/binary.sha256" >/dev/null
    docker run --rm --pull=never --network none --cpus 4 --memory 8g --memory-swap 8g \
        --device-read-iops "$device:300" -v "$binary:/bench:ro" -v /work -w /work \
        -e "ANTFLY_BENCH_DENSE_IO_DEVICE=$counter" -e ANTFLY_BENCH_REPLAY_DEVICE=1 \
        -e "ANTFLY_BENCH_WITH_REPLAY=$replay" -e "ANTFLY_EXPERIMENT_PACE_COLD_REPLAY=$paced" -e "ANTFLY_EXPERIMENT_STORAGE_IO=$budget" \
        -e "ANTFLY_EXPERIMENT_REPLAY_QUERY_SCOPE=$scoped" \
        "${ANTFLY_BENCH_ALPINE_IMAGE:-alpine:3.22}" sh -ec '
            grep -E "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300( |$)" /sys/fs/cgroup/io.max
            exec timeout 60 /bench --suite-filter "replay helper scheduled device contention"
        ' >"$log" 2>&1 || { tail -16 "$log" >&2; exit 1; }
    grep -qx '1 passed; 0 skipped; 0 failed; 0 leaked.' "$log"
    bool() { if [[ "$1" == 1 ]]; then echo true; else echo false; fi; }
    grep -E "^replay_wave active=$(bool "$replay") budget=$(bool "$budget") scoped=$(bool "$scoped") observed=$(bool "$scoped") paced=$(bool "$paced") " "$log"
done

python3 - "$out" <<'PY'
import json
import re
import sys
from pathlib import Path

out = Path(sys.argv[1])
results = {}
for name in ("alone", "shipping", "permit", "scope", "paced"):
    rows = []
    for suffix in ("", "-repeat"):
        log = (out / f"{name}{suffix}.log").read_text()
        line, = re.findall(r"^replay_wave .+$", log, re.M)
        row = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)\b", line)}
        latency = [int(v) for v in re.search(r"latency_ns=\{ ([\d, ]+) \}", line)[1].split(", ")]
        pages = 512 if name == "alone" else 2560
        if (len(latency) != 8 or min(latency) <= 0 or
                max(i * 500_000_000 + ns for i, ns in enumerate(latency)) != row["wave_ns"] or
                row["bytes"] != pages * 4096 or row["reads"] != pages or
                (row["replay_ns"] > 0) != (name != "alone") or
                not (0 <= row["pages_at_wave"] <= pages - 512)):
            raise SystemExit(f"unmatched I/O or schedule in {name}{suffix}")
        row["latency_ns"] = latency
        rows.append(row)
    results[name] = rows
    print(name, "wave_ms", [round(r["wave_ns"]/1e6) for r in rows],
          "slowest_ms", [round(max(r["latency_ns"])/1e6) for r in rows],
          "replay_ms", [round(r["replay_ns"]/1e6) for r in rows])
(out / "comparison.json").write_text(json.dumps(results, indent=2) + "\n")
PY
