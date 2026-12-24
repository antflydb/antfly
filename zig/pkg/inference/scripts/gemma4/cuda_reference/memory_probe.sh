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

# Device memory of one warm server: idle after load, after a 31-token request,
# after a 3,481-token request, and after a short one again.
#
#   ANTFLY_BIN=<antfly-inference-dev> memory_probe.sh ours <tag> <org/model> [ENV=V]...
#   memory_probe.sh llama <tag> <model.gguf>
#
# Prints `MEM <kind> <tag> idle= short= long= short_after= rss_kb=`: MiB as
# nvidia-smi attributes them to the server's processes (our server loads the
# model on the first request, so its idle is 0), then (ours) the
# ledger lines of ANTFLY_INFERENCE_CUDA_GEMMA4_MEMORY_STATS=1: weights by
# role and copy, live and idle temporaries. On a unified-memory device (GB10)
# a pinned host allocation is the same physical memory but is not in the
# nvidia-smi number, so compare rss_kb too. Run under
# `flock ~/gpu-timing.lock` on a shared host.
here=$(cd "$(dirname "$0")" && pwd)
export WORK=${WORK:-$PWD/cuda-reference}
kind=${1:?kind}; tag=${2:?tag}; model=${3:?model}; shift 3
port=${PORT:-18982}
# Every process of the server's session.
smi() {
  local sid=$1 total=0 row p
  for row in $(nvidia-smi --query-compute-apps=pid,used_memory --format=csv,noheader,nounits | tr -d ' '); do
    p=${row%,*}
    [ "$(ps -o sid= -p "$p" 2>/dev/null | tr -d ' ')" = "$sid" ] && total=$((total + ${row#*,}))
  done
  echo $total
}
rss() { ps -e -o sid=,rss= | awk -v s="$1" '$1==s{t+=$2} END{print t+0}'; }
req() { python3 "$here/serve_bench.py" "$WORK/probe-$tag.json" 1 "$1" 0 "$2" > /dev/null 2>&1; }
if [ "$kind" = ours ]; then
  "$here/server.sh" start "probe-$tag" "$port" ours x ANTFLY_INFERENCE_CUDA_GEMMA4_MEMORY_STATS=1 "$@" > /dev/null
  arm="o=ours=http://127.0.0.1:$port=$model"
else
  "$here/server.sh" start "probe-$tag" "$port" llama "$model" > /dev/null
  arm="l=llama=http://127.0.0.1:$port=x"
fi
pid=$(cat "$WORK/srv/probe-$tag.pid")
sid=$(ps -o sid= -p "$pid" | tr -d ' ')
m0=$(smi "$sid"); req 15 "$arm"; m1=$(smi "$sid"); req 3000 "$arm"; m2=$(smi "$sid"); req 15 "$arm"; m3=$(smi "$sid")
echo "MEM $kind $tag idle=$m0 short=$m1 long=$m2 short_after=$m3 rss_kb=$(rss "$sid")"
if [ "$kind" = ours ]; then
  grep -a -o "cuda_gemma4_memory[^\"]*" "$WORK/srv/probe-$tag.log" | grep -v "cuda_gemma4_memory_weight name=" | tail -14
  grep -a -o "cuda_gemma4_memory_weight name=[^\"]*" "$WORK/srv/probe-$tag.log" | sort -u | tail -12
fi
"$here/server.sh" stop "probe-$tag"
