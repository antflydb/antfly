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
bin=${1:?expected absolute Linux binary path}
out=${2:?expected fresh directory}
[[ -x "$bin" && "$bin" = /* ]] || exit 2
mkdir "$out"
shasum -a 256 "$bin" >"$out/binary.sha256"
for edge in 0 1; do
  log="$out/$edge.log"
  docker run --rm --network none --cpus 4 --memory 8g --memory-swap 8g \
    -v "$bin:/bench:ro" -e ANTFLY_EXPERIMENT_DELTA_SCAN_EDGES="$edge" \
    -e ANTFLY_BENCH_HBC_CYCLES=3 -e ANTFLY_BENCH_HBC_LIFECYCLE=1 \
    -e ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR=1 alpine:3.22 \
    /bench /tmp/index 24576 mixed bypass mapped 64 >"$log" 2>&1 || { tail -16 "$log";exit 1; }
  shasum -a 256 -c "$out/binary.sha256" >/dev/null
  pattern=0
  if [[ "$edge" = 1 ]]; then pattern='[1-9][0-9]*'; fi
  test "$(grep -Ec "^info: dense posting checkpoint published .*kind=delta .* edge_hint_bytes=$pattern " "$log")" = 3
  grep -Eq '^life_debt .*durable=28672 applied=28672 searchable=28672 consolidated=28672 segments=1 overlays=0 debt_leaves=0 dirty=0$' "$log"
  grep -E '^quick_quality |^life_recall ' "$log" >"$log.quality"
  test "$(grep -c '^quick_quality ' "$log.quality")" = 3
  for phase in published settled reopened;do
    grep -Eq "^life_recall phase=$phase rows=28672 queries=256 hits=[0-9]+ possible=2560 ordered_hash=[a-f0-9]+$" "$log.quality"
  done
done
cmp "$out/0.log.quality" "$out/1.log.quality"
cat "$out/0.log.quality"
(cd "$out" && shasum -a 256 *.log *.quality binary.sha256 >SHA256SUMS)
