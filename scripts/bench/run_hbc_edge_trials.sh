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
# One binary per series. Alternate the order to expose warm-up and drift.
bin=${1:?expected Linux binary}
out=${2:?expected fresh results directory}
dev=${3:?expected Docker block device}
id=${4:?expected cgroup major:minor}
mem=${5:-8g}
profile=${6:-mixed}
case "$profile" in
  mixed) args=(mixed bypass cold 2048); samples=2048; options=(-e ANTFLY_EXPERIMENT_KEEP_SMALL_POSTINGS=1) ;;
  steady|paired) args=(ingest bypass mapped 16384); samples=16384; options=(-e ANTFLY_EXPERIMENT_KEEP_SMALL_POSTINGS=0) ;;
  *) exit 2 ;;
esac
process=${ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR:-0}
[[ "$process" == 0 || "$process" == 1 ]] || exit 2
[[ -f "$bin" && "$bin" = /* && "$dev" = /dev/* && "$id" =~ ^[0-9]+:[0-9]+$ ]] || exit 2
mkdir "$out"
shasum -a 256 "$bin" >"$out/binary.sha256"
i=0
if [[ "$profile" == paired ]]; then
  [[ "$process" == 1 ]] || exit 2
  # Freeze the schedule before timing. Exactly ten pairs in either direction.
  python3 - <<'SCHEDULE' >"$out/order"
from random import Random
starts = [0, 1] * 10
Random(20261217).shuffle(starts)
for first in starts:
    print(first, 1 - first, sep="\n")
SCHEDULE
else
  printf '%s\n' 0 1 1 0 1 0 0 1 >"$out/order"
fi
for edges in $(cat "$out/order"); do
  i=$((i + 1))
  f="$out/$i-$edges.log"
  docker run --rm --network none --cpus 4 --memory "$mem" --memory-swap "$mem" \
    --device-read-iops "$dev:300" -v "$bin:/bench:ro" \
    -e ANTFLY_BENCH_DENSE_IO_DEVICE="$id" -e ANTFLY_EXPERIMENT_SCAN_EDGES="$edges" \
    -e ANTFLY_BENCH_WAVE_RSS=1 -e ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR="$process" \
    "${options[@]}" alpine:3.22 sh -ec '
      cd /sys/fs/cgroup
      grep "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300 " io.max
      read quota period < cpu.max
      test "$quota" = "$((4 * period))"
      echo quota="$quota" period="$period"
      echo memory_limit=$(cat memory.max) edges=$ANTFLY_EXPERIMENT_SCAN_EDGES
      cd /tmp
      status=0
      /bench /tmp/index 24576 "$@" || status=$?
      echo benchmark_exit=$status
      cd /sys/fs/cgroup
      echo peak_bytes=$(cat memory.peak)
      cat memory.events
      grep -E "^(anon|file|pgmajfault|pgscan|pgsteal|workingset_refault_file) " memory.stat
      exit "$status"
    ' bench "${args[@]}" >"$f" 2>&1 || {
      status=$?
      echo "container_exit=$status" >>"$f"
      (cd "$out" && shasum -a 256 *.log binary.sha256 >FAILED.SHA256SUMS)
      tail -18 "$f"
      exit "$status"
    }
  grep -q "phase=published queries=$samples " "$f"
  if [[ "$profile" = mixed ]]; then grep -q 'phase=consolidating queries=' "$f"; fi
  grep -q '^oom_kill 0$' "$f"
  sed -n 's/^quick_reopen_and_search_us=[0-9]* ordered_hash=\([0-9a-f]*\)$/\1/p' "$f" >"$f.hash"
  grep -qx e7906771abc533b0 "$f.hash"
  shasum -a 256 -c "$out/binary.sha256" >/dev/null
  echo "$mem run=$i edges=$edges"
  grep -E 'phase=published |stage=checkpoint |peak_bytes=|^max ' "$f"
done
(cd "$out" && shasum -a 256 *.log *.hash order binary.sha256 >SHA256SUMS)
