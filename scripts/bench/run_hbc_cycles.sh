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

# One fresh container per trial. The two arms share a full checkpoint policy.
set -euo pipefail
bin=${1:?expected absolute binary path}
out=${2:?expected fresh directory}
dev=${3:?expected Docker block device}
id=${4:?expected major:minor}
profile=${5:-screen}
[[ -x "$bin" && "$bin" = /* && "$dev" = /dev/* && "$id" =~ ^[0-9]+:[0-9]+$ ]] || exit 2
case "$profile" in
  screen) pairs=4; mode=mixed; samples=2048 ;;
  repeat) pairs=20; mode=mixed; samples=2048 ;;
  *) exit 2 ;;
esac
mkdir "$out"
shasum -a 256 "$bin" >"$out/binary.sha256"
python3 - "$pairs" <<'PY' >"$out/order"
import random
import sys
starts = [0, 1] * (int(sys.argv[1]) // 2)
random.Random(20261217).shuffle(starts)
for first in starts:
    print(first)
    print(1 - first)
PY
test "$(grep -cx '[01]' "$out/order")" = "$((pairs * 2))"
i=0
for edge in $(cat "$out/order"); do
  [[ "$edge" == 0 || "$edge" == 1 ]] || exit 2
  i=$((i+1))
  log="$out/$i-$edge.log"
  docker run --rm --network none --cpus 4 --memory 8g --memory-swap 8g \
    --device-read-iops "$dev:300" -v "$bin:/bench:ro" \
    -e ANTFLY_BENCH_DENSE_IO_DEVICE="$id" -e ANTFLY_EXPERIMENT_DELTA_SCAN_EDGES="$edge" \
    -e ANTFLY_BENCH_HBC_CYCLES=3 -e ANTFLY_EXPERIMENT_SCAN_EDGES=0 \
    -e ANTFLY_BENCH_WAVE_RSS=1 -e ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR=1 \
    -e ANTFLY_EXPERIMENT_KEEP_SMALL_POSTINGS=0 alpine:3.22 sh -ec '
      cd /sys/fs/cgroup
      grep "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300 " io.max
      read quota period < cpu.max
      test "$quota" = "$((4 * period))"
      echo quota="$quota" period="$period"
      echo memory_limit=$(cat memory.max)
      echo delta_policy=$ANTFLY_EXPERIMENT_DELTA_SCAN_EDGES
      cd /tmp
      /bench /tmp/index 24576 "$1" bypass mapped "$2"
      cd /sys/fs/cgroup
      echo peak_bytes=$(cat memory.peak)
      cat memory.events
    ' bench "$mode" "$samples" >"$log" 2>&1 || { tail -16 "$log";exit 1; }
  grep -qx 'oom_kill 0' "$log"
  test "$(grep -c '^quick_cycle end=' "$log")" = 3
  shasum -a 256 -c "$out/binary.sha256" >/dev/null
  echo "trial=$i retention=$edge"
  grep -E 'quick_cycle end=|stage=checkpoint |quick_reopen' "$log"
done
(cd "$out" && shasum -a 256 *.log order binary.sha256 >SHA256SUMS)
