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

# One fresh container per trial. All arms start from a full checkpoint.
set -euo pipefail
bin=${1:?expected absolute binary path}
out=${2:?expected fresh directory}
dev=${3:?expected Docker block device}
id=${4:?expected major:minor}
profile=${5:-screen}
[[ -x "$bin" && "$bin" = /* && "$dev" = /dev/* && "$id" =~ ^[0-9]+:[0-9]+$ ]] || exit 2
case "$profile" in
  nodes|cold-nodes|small-delta-nodes|layouts|layouts-refill|layouts-quality|layouts-quality-refill|layouts-quality-cold|layouts-quality-direct|layouts-direct|layouts-start|layouts-interrupt|layouts-charges|layouts-capture|layouts-prime|layouts-matrix|layouts-cut|layouts-cut-refill|layouts-flatten|layouts-worker|layouts-directory|layouts-reserve|layouts-window|layouts-combined|layouts-sampling|layouts-plan-refill|layouts-plan|layouts-wal|layouts-wal-plan|layouts-wal-short)
    sample=${6:?expected absolute public 1536-dimensional sample path}
    [[ "$sample" = /* && -f "$sample" ]] || exit 2
    [[ $(wc -c < "$sample") -eq 177733632 ]] || exit 2
    mode=mixed; samples=2048 ;;
  screen) pairs=4; mode=mixed; samples=2048 ;;
  repeat) pairs=20; mode=mixed; samples=2048 ;;
  *) exit 2 ;;
esac
mkdir "$out"
shasum -a 256 "$bin" >"$out/binary.sha256"
if [[ "$profile" == *nodes || "$profile" == layouts* ]]; then
  shasum -a 256 "$sample" >"$out/sample.sha256"
  if [[ "$profile" == layouts-interrupt ]]; then
    printf '%s\n' drop resume resume drop >"$out/order"
  elif [[ "$profile" == layouts-reserve ]]; then
    printf '%s\n' first reserved reserved first >"$out/order"
  elif [[ "$profile" == layouts-matrix ]]; then
    printf '%s\n' natural matrix matrix natural >"$out/order"
  elif [[ "$profile" == layouts-prime ]]; then
    printf '%s\n' natural prime prime natural >"$out/order"
  elif [[ "$profile" == layouts-capture ]]; then
    printf '%s\n' natural evict evict natural >"$out/order"
  elif [[ "$profile" == layouts-charges ]]; then
    printf '%s\n' prefetch >"$out/order"
  elif [[ "$profile" == layouts-plan-refill || "$profile" == layouts-start ]]; then
    printf '%s\n' coupled coupled >"$out/order"
  elif [[ "$profile" == layouts-plan ]]; then
    printf '%s\n' delta prefetch prefetch delta >"$out/order"
  elif [[ "$profile" == layouts-sampling ]]; then
    printf '%s\n' delta refill sampled sampled refill delta >"$out/order"
  elif [[ "$profile" == layouts-wal-short ]]; then
    printf '%s\n' planned short short planned >"$out/order"
  elif [[ "$profile" == layouts-wal-plan ]]; then
    printf '%s\n' control planned planned control >"$out/order"
  elif [[ "$profile" == layouts-wal ]]; then
    printf '%s\n' control batched batched control >"$out/order"
  elif [[ "$profile" == layouts-direct ]]; then
    printf '%s\n' coupled direct direct coupled >"$out/order"
  elif [[ "$profile" == layouts-quality-direct ]]; then
    printf '%s\n' coupled direct >"$out/order"
  elif [[ "$profile" == layouts-quality-refill || "$profile" == layouts-quality-cold || "$profile" == layouts-quality-direct ]]; then
    printf '%s\n' delta coupled >"$out/order"
  elif [[ "$profile" == layouts-quality ]]; then
    printf '%s\n' delta full >"$out/order"
  elif [[ "$profile" == layouts-window || "$profile" == layouts-combined ]]; then
    printf '%s\n' window window >"$out/order"
  elif [[ "$profile" == layouts-cut-refill ]]; then
    # Reuse the full rewrite pair from layouts-directory.
    printf '%s\n' coupled coupled >"$out/order"
  elif [[ "$profile" == layouts-directory ]]; then
    printf '%s\n' parked parked-dir active active-dir active-refill-dir active-refill-dir active-dir active parked-dir parked >"$out/order"
  elif [[ "$profile" == layouts-worker ]]; then
    printf '%s\n' parked active active parked >"$out/order"
  elif [[ "$profile" == layouts-flatten ]]; then
    printf '%s\n' full flatten flatten full >"$out/order"
  elif [[ "$profile" == layouts || "$profile" == layouts-refill || "$profile" == layouts-cut ]]; then
    printf '%s\n' delta full full delta >"$out/order"
  else
    printf '%s\n' control budget cache cache budget control >"$out/order"
  fi
else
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
fi
i=0
for arm in $(cat "$out/order"); do
  edge=0; budget=0; cache=0
  extra=()
  refill=0
  if [[ "$profile" == *nodes || "$profile" == layouts* ]]; then
    case "$arm" in
      control|delta|full) ;;
      parked|active) [[ "$profile" == layouts-worker || "$profile" == layouts-directory ]] || exit 2 ;;
      parked-dir|active-dir|active-refill-dir) [[ "$profile" == layouts-directory ]] || exit 2 ;;
      flatten) [[ "$profile" == layouts-flatten ]] || exit 2 ;;
      natural) [[ "$profile" == layouts-capture || "$profile" == layouts-prime || "$profile" == layouts-matrix ]] || exit 2 ;;
      evict) [[ "$profile" == layouts-capture ]] || exit 2 ;;
      matrix) [[ "$profile" == layouts-matrix ]] || exit 2 ;;
      prime) [[ "$profile" == layouts-prime ]] || exit 2 ;;
      first|reserved) [[ "$profile" == layouts-reserve ]] || exit 2 ;;
      drop|resume) [[ "$profile" == layouts-interrupt ]] || exit 2 ;;
      sampled|refill) [[ "$profile" == layouts-sampling ]] || exit 2 ;;
      direct) [[ "$profile" == layouts-quality-direct || "$profile" == layouts-direct ]] || exit 2; budget=1 ;;
      coupled) [[ "$profile" == layouts-cut-refill || "$profile" == layouts-start || "$profile" == layouts-plan-refill || "$profile" == layouts-quality-refill || "$profile" == layouts-quality-cold || "$profile" == layouts-quality-direct || "$profile" == layouts-direct ]] || exit 2 ;;
      prefetch) [[ "$profile" == layouts-plan || "$profile" == layouts-charges ]] || exit 2 ;;
      short) [[ "$profile" == layouts-wal-short ]] || exit 2 ;;
      planned) [[ "$profile" == layouts-wal-plan || "$profile" == layouts-wal-short ]] || exit 2 ;;
      batched) [[ "$profile" == layouts-wal ]] || exit 2 ;;
      window) [[ "$profile" == layouts-window || "$profile" == layouts-combined ]] || exit 2 ;;
      budget) budget=1 ;;
      cache) cache=1 ;;
      *) exit 2 ;;
    esac
    extra=(-v "$sample:/sample.f32:ro" -e ANTFLY_BENCH_HBC_F32=/sample.f32
      -e ANTFLY_EXPERIMENT_NODE_PATCH_BUDGET="$budget" -e ANTFLY_EXPERIMENT_CACHE_WAL_NODES="$cache")
    if [[ "$profile" == layouts-wal* ]]; then
      reads=0; plan=0
      if [[ "$arm" == short ]]; then extra+=(-e ANTFLY_BENCH_HBC_SHORT_WAVES=1); fi
      if [[ "$arm" == planned || "$arm" == short ]]; then plan=1; fi
      if [[ "$arm" == batched ]]; then reads=1; fi
      extra+=(-e ANTFLY_BENCH_HBC_WAL_RECOVERY=1 -e ANTFLY_DB_OPEN_PROFILE=1
        -e ANTFLY_EXPERIMENT_WAL_PATCH_READS="$reads" -e ANTFLY_EXPERIMENT_WAL_PAGE_PLAN="$plan")
    elif [[ "$profile" == layouts-quality* ]]; then
      extra+=(-e ANTFLY_BENCH_HBC_LIFECYCLE=1)
      if [[ "$profile" == layouts-quality-cold || "$profile" == layouts-quality-direct ]]; then extra+=(-e ANTFLY_BENCH_HBC_EVICT_BASES=1); fi
    elif [[ "$profile" == layouts-capture || "$profile" == layouts-prime || "$profile" == layouts-matrix ]]; then
      extra+=(-e ANTFLY_BENCH_HBC_BATCH_TRACE=1 -e ANTFLY_EXPERIMENT_CAPTURE_STAGES=1 -e ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=1)
      if [[ "$arm" == matrix ]]; then extra+=(-e ANTFLY_BENCH_HBC_MATRIX=1); fi
      if [[ "$arm" == prime ]]; then extra+=(-e ANTFLY_EXPERIMENT_CAPTURE_PAGE_PLAN=1); fi
      if [[ "$arm" == evict ]]; then extra+=(-e ANTFLY_BENCH_HBC_EVICT_BASES=1); fi
    elif [[ "$profile" != nodes ]]; then
      extra+=(-e ANTFLY_BENCH_HBC_EVICT_BASES=1)
    fi
    if [[ "$profile" == layouts-interrupt ]]; then
      refill=1
      interrupt=1
      if [[ "$arm" == resume ]]; then interrupt=2; fi
      extra+=(-e ANTFLY_BENCH_HBC_INTERRUPT="$interrupt" -e ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=1
        -e ANTFLY_EXPERIMENT_SAMPLE_POSTING_RESIDENCY=1)
    fi
    if [[ "$profile" == layouts-reserve ]]; then
      edge=1
      reserve=0
      if [[ "$arm" == reserved ]]; then reserve=1; fi
      extra+=(-e ANTFLY_BENCH_HBC_SCALED_EDGES=1 -e ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=1
        -e ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES="$reserve")
    fi
    if [[ "$profile" == layouts-charges ]]; then
      extra+=(-e ANTFLY_BENCH_HBC_SCAN_CHARGES=1 -e ANTFLY_BENCH_HBC_BATCH_TRACE=1)
    fi
    if [[ "$profile" == layouts-start ]]; then
      extra+=(-e ANTFLY_EXPERIMENT_CHECKPOINT_START_TIMING=1)
    fi
    if [[ "$profile" == layouts-worker || "$profile" == layouts-directory ]]; then
      extra+=(-e ANTFLY_BENCH_WORKER_IO=1 -e ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN=1)
      if [[ "$arm" == *-dir ]]; then extra+=(-e ANTFLY_EXPERIMENT_FLATTEN_DIRECTORY_PLAN=1); fi
      if [[ "$arm" == active-refill-dir ]]; then
        refill=1
        extra+=(-e ANTFLY_EXPERIMENT_SAMPLE_POSTING_RESIDENCY=1)
      fi
      if [[ "$arm" == parked* ]]; then extra+=(-e ANTFLY_BENCH_PARK_CHECKPOINT_READER=1); fi
    fi
    if [[ "$profile" == layouts-cut-refill || "$profile" == layouts-cut || "$profile" == layouts-flatten || "$profile" == layouts-worker || "$profile" == layouts-directory ]]; then
      if [[ "$arm" == flatten ]]; then extra+=(-e ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN=1); fi
      extra+=(-e ANTFLY_BENCH_HBC_MATRIX=1 -e ANTFLY_BENCH_HBC_BATCH_TRACE=1)
      if [[ "$arm" == delta ]]; then extra+=(-e ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=1); fi
    fi
    if [[ "$arm" == prefetch || "$arm" == coupled || "$arm" == direct ]]; then
      extra+=(-e ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=1)
    fi
    if [[ "$arm" == coupled || "$arm" == direct || "$arm" == sampled ]]; then
      extra+=(-e ANTFLY_EXPERIMENT_SAMPLE_POSTING_RESIDENCY=1)
    fi
    if [[ "$arm" == coupled || "$arm" == direct || "$arm" == sampled || "$arm" == refill || "$profile" == layouts-refill || "$profile" == layouts-combined ]]; then
      refill=1
    fi
    if [[ "$arm" == window ]]; then
      extra+=(-e ANTFLY_EXPERIMENT_PATCH_WINDOW=1 -e ANTFLY_EXPERIMENT_DELTA_PATCH_READS=1
        -e ANTFLY_EXPERIMENT_GROUP_DELTA_READS=1)
    fi
    if [[ "$profile" == layouts* ]]; then
      full=0
      if [[ "$arm" == full || "$arm" == flatten || "$profile" == layouts-worker || "$profile" == layouts-directory ]]; then full=1; fi
      extra+=(-e ANTFLY_BENCH_HBC_FULL_CYCLES="$full")
    fi
    if [[ "$profile" == small-delta-nodes || "$profile" == layouts* ]]; then
      extra+=(-e ANTFLY_BENCH_HBC_SMALL_DELTA=1)
    fi
  else
    [[ "$arm" == 0 || "$arm" == 1 ]] || exit 2
    edge=$arm
  fi
  i=$((i+1))
  log="$out/$i-$arm.log"
  docker run --rm --network none --cpus 4 --memory 8g --memory-swap 8g \
    -e ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0 \
    --device-read-iops "$dev:300" -v "$bin:/bench:ro" ${extra[@]+"${extra[@]}"} \
    -e ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS="$refill" \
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
      if test "${ANTFLY_BENCH_HBC_SCALED_EDGES:-}" = 1; then
        echo reserve_scan_edges=$ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES
      fi
      if test -n "${ANTFLY_BENCH_HBC_F32:-}"; then
        echo node_budget=$ANTFLY_EXPERIMENT_NODE_PATCH_BUDGET node_cache=$ANTFLY_EXPERIMENT_CACHE_WAL_NODES
      fi
      if test "${ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS:-}" = 1; then
        echo refill_evicted=1
      fi
      if test "${ANTFLY_EXPERIMENT_SAMPLE_POSTING_RESIDENCY:-}" = 1; then
        echo sample_residency=1
      fi
      cd /tmp
      inserts=24576
      if test "${ANTFLY_BENCH_HBC_SMALL_DELTA:-}" = 1; then inserts=3072; fi
      /bench /tmp/index "$inserts" "$1" bypass mapped "$2"
      cd /sys/fs/cgroup
      echo peak_bytes=$(cat memory.peak)
      cat memory.events
    ' bench "$mode" "$samples" >"$log" 2>&1 || { tail -16 "$log";exit 1; }
  grep -qx 'oom_kill 0' "$log"
  if [[ "$profile" == layouts-capture || "$profile" == layouts-prime || "$profile" == layouts-matrix ]]; then
    test "$(grep -c '^quick_cycle end=' "$log")" = 3
    test "$(grep -c '^quick_batch batch=' "$log")" = 24
    test "$(grep -c '^quick_batch_phases batch=' "$log")" = 24
    if [[ "$arm" == evict ]]; then
      test "$(grep -c '^quick_evicted segment=' "$log")" = 6
    elif grep -q '^quick_evicted segment=' "$log"; then exit 1; fi
    diff -u <(grep '^quick_cycle end=' "$out/1-natural.log") <(grep '^quick_cycle end=' "$log")
  elif [[ "$profile" == layouts-charges ]]; then
    test "$(grep -c '^quick_cycle end=' "$log")" = 3
    test "$(grep -c '^quick_evicted segment=' "$log")" = 22
    test "$(grep -c '^quick_charges retained=true ' "$log")" = 2
    test "$(grep -c '^quick_charges retained=false ' "$log")" = 2
    grep -qx 'quick_charge_selection production=true' "$log"
    test "$(grep -c '^quick_batch batch=' "$log")" = 24
    grep '^quick_charges ' "$log"
  elif [[ "$profile" == layouts-wal* ]]; then
    grep -Eq '^quick_io stage=wal_reopen .* reads=[1-9]' "$log"
    grep -q '^quick_recovery rows=28672 queries=256 ' "$log"
    grep -Eq 'dense_posting_activation_profile segments=3 .*wal_ns=[1-9]' "$log"
    if [[ "$arm" == planned || "$arm" == short ]]; then
      grep -Eq 'dense_wal_page_plan ranges=[1-9][0-9]* hints=[1-9]' "$log"
    elif grep -q 'dense_wal_page_plan ' "$log"; then exit 1; fi
    if [[ "$arm" == batched ]]; then
      grep -Eq 'dense_wal_patch_reads .* (calls|hints)=[1-9]' "$log"
    elif grep -q 'dense_wal_patch_reads ' "$log"; then exit 1; fi
    diff -u <(grep '^quick_recovery ' "$out/1-$(head -1 "$out/order").log") <(grep '^quick_recovery ' "$log")
  elif [[ "$profile" == layouts-quality* ]]; then
    test "$(grep -c '^quick_quality through=' "$log")" = 3
    python3 -B - "$(dirname "$0")" "$log" "$profile" "$arm" <<'VERIFY'
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from check_hbc_split import verify_checkpoint_quality, verify_cold_checkpoint_plan
path = Path(sys.argv[2])
text = path.read_text()
verify_checkpoint_quality(path, text)
if sys.argv[3] in ("layouts-quality-cold", "layouts-quality-direct") and sys.argv[4] != "delta":
    verify_cold_checkpoint_plan(path, text, direct=sys.argv[4] == "direct")
VERIFY
    if [[ "$profile" == layouts-quality-cold || "$profile" == layouts-quality-direct ]]; then
      # Three boundaries with 1+2, 2+3 and 3+4 evicted segments.
      test "$(grep -c '^quick_evicted segment=' "$log")" = 15
    fi
    if [[ "$arm" == coupled || "$arm" == direct ]]; then
      grep -qx 'refill_evicted=1' "$log"
      grep -qx 'sample_residency=1' "$log"
      test "$(grep -c 'dense_checkpoint_page_plan sequence=' "$log")" = 3
    fi
  else
    test "$(grep -c '^quick_cycle end=' "$log")" = 3
  fi
  shasum -a 256 -c "$out/binary.sha256" >/dev/null
  if [[ "$profile" == *nodes || "$profile" == layouts* ]]; then
    shasum -a 256 -c "$out/sample.sha256" >/dev/null
  fi
  echo "trial=$i arm=$arm"
  grep -E 'stage=wal_reopen |^quick_recovery |quick_cycle end=|stage=checkpoint |quick_reopen|^quick_quality |^life_recall ' "$log"
done
if [[ "$profile" == layouts-quality* ]]; then
  diff -u <(grep -E '^(quick_input|quick_quality|life_recall|life_query) ' "$out/1-$(head -1 "$out/order").log") \
          <(grep -E '^(quick_input|quick_quality|life_recall|life_query) ' "$out/2-$(tail -1 "$out/order").log")
fi
(cd "$out" && shasum -a 256 *.log order *.sha256 >SHA256SUMS)
