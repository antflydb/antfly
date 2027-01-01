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

#
# Pruned-build sweep: type-checks every single-family narrowing of the
# inference package, which full builds never compile.
#
#   -Ddev-architectures=<family>  zig build check                 (dev CLI)
#   -Dtest-architectures=<family> zig build check-inference-tests (test binary)
#
# each with and without -Dcuda=true, always -Dstrip=true. Exits 1 if any
# combination fails and lists the failures; per-run logs go to --log-dir.
#
# Usage: scripts/check_pruned_builds.sh [options]
#   --zig PATH          zig compiler (default: $ZIG or zig on PATH)
#   --families a,b      families to sweep (default: every built.Family)
#   --kinds dev,test    which options to sweep (default: dev,test)
#   --cuda on,off       which backends to sweep (default: off,on)
#   --jobs N            concurrent zig builds (default 1)
#   --log-dir DIR       log directory (default: zig/pkg/inference/.zig-cache/pruned-sweep)
#   --wrapper CMD       prefix for each zig build, e.g. ~/zig-build-slot.sh
#
# The sweep is the one place a gate builds pruned binaries, so it clears
# CI/ANTFLY_GATE for its own builds (build.zig rejects pruned builds when
# either is set).
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
pkg="$repo/zig/pkg/inference"
zig=${ZIG:-zig}
families=""
kinds="dev,test"
cuda="off,on"
jobs=1
log_dir="$pkg/.zig-cache/pruned-sweep"
wrapper=""

while [ $# -gt 0 ]; do
  case "$1" in
    --zig) zig=$2; shift 2 ;;
    --families) families=$2; shift 2 ;;
    --kinds) kinds=$2; shift 2 ;;
    --cuda) cuda=$2; shift 2 ;;
    --jobs) jobs=$2; shift 2 ;;
    --log-dir) log_dir=$2; shift 2 ;;
    --wrapper) wrapper=$2; shift 2 ;;
    -h|--help) sed -n '18,/^set -euo/p' "$0" | sed '$d'; exit 0 ;;
    *) echo "check_pruned_builds: unknown argument $1" >&2; exit 2 ;;
  esac
done

if [ -z "$families" ]; then
  families=$(awk '/^pub const Family = enum \{/{on=1; next} on && /^\};/{exit} on {gsub(/[ ,]/, ""); if ($0 != "") print}' \
    "$pkg/src/architectures/built.zig" | paste -sd, -)
fi
[ -n "$families" ] || { echo "check_pruned_builds: no families found" >&2; exit 2; }
mkdir -p "$log_dir"

runs=()
for kind in ${kinds//,/ }; do
  case "$kind" in
    dev) step=check ;;
    test) step=check-inference-tests ;;
    *) echo "check_pruned_builds: unknown kind $kind" >&2; exit 2 ;;
  esac
  for backend in ${cuda//,/ }; do
    case "$backend" in
      on) cuda_flag=-Dcuda=true ;;
      off) cuda_flag=-Dcuda=false ;;
      *) echo "check_pruned_builds: unknown --cuda value $backend" >&2; exit 2 ;;
    esac
    for family in ${families//,/ }; do
      runs+=("$kind $step $cuda_flag $family")
    done
  done
done

run_one() {
  local kind=$1 step=$2 cuda_flag=$3 family=$4
  local log="$log_dir/$kind-$family-${cuda_flag#-D}.log"
  local -a cmd=("$zig" build "$step" -Dstrip=true "$cuda_flag" "-D$kind-architectures=$family")
  [ -n "$wrapper" ] && cmd=($wrapper "${cmd[@]}")
  if (cd "$pkg" && env -u CI -u ANTFLY_GATE "${cmd[@]}") >"$log" 2>&1; then
    echo "ok   $kind $family $cuda_flag"
  else
    echo "FAIL $kind $family $cuda_flag ($log)"
  fi
}

results="$log_dir/results.txt"
: >"$results"
# Plain job slots instead of `wait -n`, which macOS's bash 3.2 lacks.
pids=()
kill_tree() {
  local child
  for child in $(pgrep -P "$1"); do kill_tree "$child"; done
  kill "$1" 2>/dev/null || true
}
trap 'for pid in "${pids[@]+"${pids[@]}"}"; do kill_tree "$pid"; done; exit 143' INT TERM
for run in "${runs[@]}"; do
  while [ "${#pids[@]}" -ge "$jobs" ]; do
    live=()
    for pid in "${pids[@]}"; do kill -0 "$pid" 2>/dev/null && live+=("$pid"); done
    pids=("${live[@]+"${live[@]}"}")
    [ "${#pids[@]}" -ge "$jobs" ] && sleep 5
  done
  # shellcheck disable=SC2086
  run_one $run >>"$results" &
  pids+=("$!")
done
wait

sort "$results"
failures=$(grep -c '^FAIL' "$results" || true)
echo "pruned sweep: ${#runs[@]} builds, $failures failed"
[ "$failures" -eq 0 ]
