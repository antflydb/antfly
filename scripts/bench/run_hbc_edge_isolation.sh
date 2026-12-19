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

# Four un-timed diagnostic arms. The byte counter perturbs CPU timings.
set -euo pipefail
bin=${1:?expected absolute binary path}
out=${2:?expected fresh directory}
dev=${3:?expected Docker block device}
id=${4:?expected major:minor}
[[ -f "$bin" && "$bin" = /* && "$dev" = /dev/* && "$id" =~ ^[0-9]+:[0-9]+$ ]] || exit 2
mkdir "$out"
shasum -a 256 "$bin" >"$out/binary.sha256"
for seed in 0 1; do
  for delta in 0 1; do
    log="$out/$seed-$delta.log"
    docker run --rm --network none --cpus 4 --memory 8g --memory-swap 8g \
      --device-read-iops "$dev:300" -v "$bin:/bench:ro" \
      -e ANTFLY_BENCH_DENSE_IO_DEVICE="$id" -e ANTFLY_EXPERIMENT_SCAN_EDGES="$delta" \
      -e ANTFLY_BENCH_WAVE_RSS=2 -e ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR=1 \
      -e ANTFLY_EXPERIMENT_KEEP_SMALL_POSTINGS=0 -e ANTFLY_BENCH_HBC_SEED_EDGES="$seed" \
      alpine:3.22 sh -ec '
        cd /sys/fs/cgroup
        grep "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300 " io.max
        cat cpu.max memory.max
        cd /tmp
        /bench /tmp/index 24576 ingest bypass mapped 16384
        cat /sys/fs/cgroup/memory.events
      ' >"$log" 2>&1 || { tail -15 "$log"; exit 1; }
    grep -qx 'oom_kill 0' "$log"
    grep -qx 'quick_live phase=closed bytes=0' "$log"
    grep -Eq '^quick_reopen_and_search_us=[0-9]+ ordered_hash=e7906771abc533b0$' "$log"
    for spec in full:$seed delta:$delta; do
      pattern=0
      if [[ "${spec#*:}" == 1 ]]; then pattern='[1-9][0-9]*'; fi
      grep -Eq "^info: dense posting checkpoint published .*kind=${spec%:*} .* edge_hint_bytes=$pattern " "$log"
    done
    shasum -a 256 -c "$out/binary.sha256" >/dev/null
    grep -E '^quick_(edges|memory|live)|^quick_io stage=checkpoint' "$log"
  done
done
(cd "$out" && shasum -a 256 *.log binary.sha256 >SHA256SUMS)
