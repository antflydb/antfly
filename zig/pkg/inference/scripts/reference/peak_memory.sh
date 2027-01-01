#!/bin/bash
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

# Run a command in its own session and report the peaks of that session:
# device MiB as nvidia-smi attributes them to its processes, and resident MiB.
#
#   peak_memory.sh <tag> <command> [args...]
#
# Prints `PEAK <tag> device_mib= rss_mib= wall_s= rc=` after the command's own
# output. On a unified-memory device (GB10) pinned host memory is the same
# physical memory but is not in the nvidia-smi number, so read both columns.
# Run under `flock ~/gpu-timing.lock` on a shared host.
tag=${1:?tag}; shift
start=$(date +%s.%N)
setsid "$@" &
pid=$!
sid=$pid
dev=0; rss=0
while kill -0 "$pid" 2>/dev/null; do
  d=0
  for row in $(nvidia-smi --query-compute-apps=pid,used_memory --format=csv,noheader,nounits 2>/dev/null | tr -d ' '); do
    p=${row%,*}
    [ "$(ps -o sid= -p "$p" 2>/dev/null | tr -d ' ')" = "$sid" ] && d=$((d + ${row#*,}))
  done
  r=$(ps -e -o sid=,rss= | awk -v s="$sid" '$1==s{t+=$2} END{print int(t/1024)}')
  [ "$d" -gt "$dev" ] && dev=$d
  [ "${r:-0}" -gt "$rss" ] && rss=$r
  sleep 0.5
done
wait "$pid"; rc=$?
echo "PEAK $tag device_mib=$dev rss_mib=$rss wall_s=$(echo "$(date +%s.%N) - $start" | bc) rc=$rc"
