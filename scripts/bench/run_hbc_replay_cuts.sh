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

# Run from zig/ after install-checkpoint-layout-bench.
set -euo pipefail
mode=${3:-quick}
[[ $mode == captures || $mode == quick || $mode == extended || $mode == chains || $mode == planner || $mode == readers || $mode == focused || $mode == compose ]] || exit 2
bin=$1
out=$2
mkdir "$out"
checker="$(dirname "$0")/hbc_replay_cuts.py"

run() {
  local name=$1 prefix=$2 reuse=$3 limit=$4
  ANTFLY_BENCH_CHECKPOINT_SCHEDULES=1 ANTFLY_BENCH_DB_POLICY=1 \
  ANTFLY_BENCH_SCHEDULE_REPLAY=1 ANTFLY_BENCH_SCHEDULE_BATCH=256 \
  ANTFLY_BENCH_SYNTHETIC_ROWS="${5:-4096}" ANTFLY_BENCH_RECORDS_PER_CAPTURE="$limit" \
  ANTFLY_EXPERIMENT_CAPTURE_SPLIT_PREFIX="$prefix" ANTFLY_HBC_SPLIT_REUSE="$reuse" \
    "$bin" --suite-filter 'segmented HBC compares checkpoint layouts' >"$out/$name.log" 2>&1
}

if [[ $mode == captures ]]; then
  # Keep the same 4:1 prefix ratio as the 1M + 250K trial. The four
  # 128-vector routing boundaries stay fixed inside every suffix.
  export ANTFLY_CHECKPOINT_PREFIX=8192 ANTFLY_BENCH_SYNTHETIC_DIMS=128
  export ANTFLY_BENCH_RECORD_DELTAS=1
  if run legacy 0 1 1 10240; then
    echo "Expected capture-dependent routing in the legacy arm" >&2
    exit 1
  fi
  grep -Eq '^checkpoint_schedule schedule=records cut=1 .*placement=false .*changed=[1-9]' "$out/legacy.log"
  grep -q 'CheckpointScheduleDivergence' "$out/legacy.log"
  for cap in 1 4; do
    run "capture-$cap" 1 1 "$cap" 10240
    grep -Eq 'dense split capture prefix rows=[1-9]' "$out/capture-$cap.log"
  done
  python3 -B "$checker" "$out/capture-1.log" --shared-capture-log "$out/capture-4.log" >"$out/captures.json"
  exit 0
fi

if [[ $mode == planner || $mode == readers || $mode == focused || $mode == compose ]]; then
  device=${4:?Linux Docker volume device}
  number=${5:?cgroup major:minor}
  [[ -f $bin && $number =~ ^[0-9]+:[0-9]+$ ]] || exit 2
  digest=$(shasum -a 256 "$bin" | awk '{print $1}')
  echo "$digest" >"$out/binary.sha256"
  specs=(4096:64 2048:1536)
  focused=0
  if [[ $mode == focused || $mode == compose ]]; then
    specs=(10240:1536)
    focused=1
  fi
  for spec in "${specs[@]}"; do
    rows=${spec%:*}
    dims=${spec#*:}
    arms=(0 1)
    if [[ $mode == readers ]]; then arms=(1 edges inherit); fi
    prefix=$((rows / 2))
    if [[ $mode == focused ]]; then
      arms=(0 1 edges inherit)
      prefix=8192
    fi
    if [[ $mode == compose ]]; then
      arms=(planned composed unplanned)
      prefix=8192
    fi
    for arm in "${arms[@]}"; do
      plan=1 edges=0 inherit=0 audit=0 compose=0
      case "$arm" in
        0) plan=0 ;;
        planned) audit=1 ;;
        composed) audit=1; compose=1 ;;
        unplanned) audit=1; compose=1; plan=0 ;;
        edges) edges=1 ;;
        inherit) edges=1; inherit=1 ;;
      esac
      log="$out/plan-$dims-$arm.log"
      docker run --rm --pull=never -i --network none --cpus 4 --memory 8g --memory-swap 8g \
        --tmpfs /runner:exec,size=192m --device-read-iops "$device:300" -v /work -w /work \
        -e "FIXTURE_SHA256=$digest" -e "ANTFLY_BENCH_DENSE_IO_DEVICE=$number" \
        -e "ANTFLY_CHECKPOINT_PREFIX=$prefix" -e "ANTFLY_BENCH_FOCUSED_REPLAY=$focused" \
        -e "ANTFLY_BENCH_WAL_CONTROL=$audit" -e "ANTFLY_BENCH_WAL_COMPOSE=$compose" -e "ANTFLY_BENCH_WAL_DIRECT=$compose" \
        -e "ANTFLY_BENCH_SMP_ALLOCATOR=$focused" \
        -e ANTFLY_BENCH_CHECKPOINT_SCHEDULES=1 -e ANTFLY_BENCH_DB_POLICY=1 \
        -e ANTFLY_BENCH_SCHEDULE_REPLAY=1 -e ANTFLY_BENCH_SCHEDULE_BATCH=256 \
        -e "ANTFLY_BENCH_SYNTHETIC_ROWS=$rows" -e ANTFLY_BENCH_RECORDS_PER_CAPTURE=1 \
        -e ANTFLY_EXPERIMENT_CAPTURE_SPLIT_PREFIX=1 -e ANTFLY_HBC_SPLIT_REUSE=1 \
        -e ANTFLY_BENCH_RECORD_DELTAS=1 -e ANTFLY_BENCH_FLATTEN_CHAIN=1 \
        -e ANTFLY_BENCH_LOGICAL_DELTAS=0 -e ANTFLY_BENCH_RECORD_HASH=1 \
        -e ANTFLY_BENCH_COLD_PATCH_CHAIN=1 -e "ANTFLY_BENCH_SYNTHETIC_DIMS=$dims" \
        -e "ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=$plan" \
        -e "ANTFLY_EXPERIMENT_DELTA_SCAN_EDGES=$edges" -e "ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES=$edges" \
        -e "ANTFLY_EXPERIMENT_REUSE_DELTA_PREFIX=$inherit" \
        "${ANTFLY_BENCH_ALPINE_IMAGE:-alpine:3.22}" sh -ec '
          cat >/runner/fixture
          chmod 500 /runner/fixture
          echo "$FIXTURE_SHA256  /runner/fixture" | sha256sum -c -
          grep -E "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300( |$)" /sys/fs/cgroup/io.max
          dd if=/dev/zero of=counter-init bs=4096 count=1 conv=fsync
          exec /runner/fixture --suite-filter "segmented HBC compares checkpoint layouts"
        ' <"$bin" >"$log" 2>&1 || { tail -15 "$log" >&2; exit 1; }
    done
    if [[ $mode == compose ]]; then
      python3 -B "$checker" --focused "$out/plan-$dims-planned.log" --composed-logs "$out/plan-$dims-composed.log" "$out/plan-$dims-unplanned.log" >"$out/compose.json"
    elif [[ $mode == focused ]]; then
      python3 -B "$checker" --focused "$out/plan-$dims-0.log" --planned-log "$out/plan-$dims-1.log" >"$out/planner.json"
      python3 -B "$checker" --focused "$out/plan-$dims-1.log" --reader-logs "$out/plan-$dims-edges.log" "$out/plan-$dims-inherit.log" >"$out/readers.json"
    elif [[ $mode == readers ]]; then
      python3 -B "$checker" "$out/plan-$dims-1.log" --reader-logs "$out/plan-$dims-edges.log" "$out/plan-$dims-inherit.log" >"$out/plan-$dims.json"
    else
      python3 -B "$checker" "$out/plan-$dims-0.log" --planned-log "$out/plan-$dims-1.log" >"$out/plan-$dims.json"
    fi
  done
  exit 0
fi

compare_chains() {
  local name=$1 rows=$2 dims=$3
  # Force eligibility on small suffixes. Keep routing and capture boundaries fixed.
  for logical in 0 1; do
    ANTFLY_BENCH_RECORD_DELTAS=1 ANTFLY_BENCH_FLATTEN_CHAIN=1 \
      ANTFLY_BENCH_LOGICAL_DELTAS="$logical" ANTFLY_BENCH_SYNTHETIC_DIMS="$dims" \
      run "$name-$logical" 1 1 1 "$rows"
  done
  local args=("$out/$name-0.log" --logical-log "$out/$name-1.log")
  if [[ ${ANTFLY_BENCH_HOT_LOGICAL_LEAVES:-0} == 1 ]]; then args+=(--require-paired-scans); fi
  python3 -B "$checker" "${args[@]}" >"$out/$name.json"
}

if [[ $mode == chains || $mode == extended ]]; then
  compare_chains chain 4096 64
  compare_chains chain-wide 2048 1536
  if [[ $mode == chains ]]; then exit 0; fi
fi

# An unrelated error or an insensitive fixture cannot prove the control.
if run legacy 0 1 1; then
  echo "Expected capture-dependent routing in the legacy arm" >&2
  exit 1
fi
grep -Eq '^checkpoint_schedule schedule=records cut=1 .*placement=false .*changed=[1-9]' "$out/legacy.log"
grep -q 'CheckpointScheduleDivergence' "$out/legacy.log"
run exact 0 0 1
run single 1 1 1
run paired 1 1 2
for name in single paired; do
  grep -Eq 'dense split capture prefix rows=[1-9]' "$out/$name.log"
done
for name in exact single paired; do
  python3 -B "$checker" --require-costs "$out/$name.log" >"$out/$name.json"
done

# The small fixture does not reparent the same leaf between appends.
# Keep this case independent of timing and require the branch to execute.
if [[ $mode == extended ]]; then
  extended() {
    local name=$1 rows=$2 dims=$3 base=$4 width=$5 limit=$6
    ANTFLY_BENCH_CHECKPOINT_SCHEDULES=1 ANTFLY_BENCH_DB_POLICY=1 \
    ANTFLY_BENCH_SCHEDULE_REPLAY=1 ANTFLY_BENCH_SCHEDULE_BATCH="$width" \
    ANTFLY_BENCH_SYNTHETIC_ROWS="$rows" ANTFLY_BENCH_SYNTHETIC_DIMS="$dims" \
    ANTFLY_CHECKPOINT_PREFIX="$base" ANTFLY_BENCH_RECORDS_PER_CAPTURE="$limit" \
    ANTFLY_EXPERIMENT_CAPTURE_SPLIT_PREFIX=1 ANTFLY_HBC_SPLIT_REUSE=1 \
      "$bin" --suite-filter 'segmented HBC compares checkpoint layouts' >"$out/$name.log" 2>&1
    python3 -B "$checker" --require-costs "$out/$name.log" >"$out/$name.json"
  }
  extended wide 2048 1536 1024 256 1
  extended tree 28672 128 4096 768 4
  grep -q 'split_capture reparented=true' "$out/tree.log"
fi
