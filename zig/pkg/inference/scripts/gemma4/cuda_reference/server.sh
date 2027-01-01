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

# Start or stop one warm server for the comparisons in this directory.
#
#   server.sh start <name> <port> ours x [ENV=V]...     # $ANTFLY_BIN run, models from the model store
#   server.sh start <name> <port> llama <model.gguf>    # $LLAMA_BIN/llama-server -ngl 99 -c ${LLAMA_CTX:-8192} -np 1
#   server.sh start <name> <port> vllm <model dir>      # $VLLM_PY -m vllm ... serve, served as <name>, $VLLM_ARGS appended
#   server.sh stop <name>
#
# LLAMA_CTX is llama-server's context (default 8192); LLAMA_EXTRA adds
# arguments (e.g. "--mmproj <projector.gguf>" for image requests).
#
# vLLM runs offline from a local checkpoint directory with VLLM_PY (default
# ~/ref/torch/bin/python) and one sequence at a time. Pass its context and
# memory share in VLLM_ARGS, e.g. "--max-model-len 140000
# --gpu-memory-utilization 0.4": its default share is 0.9 of the device, which
# on a unified-memory host is most of the machine. Triton compiles a C
# extension at startup: without the Python development headers installed, set
# VLLM_CPATH to a directory holding them (apt-get download libpython3.12-dev,
# dpkg -x, then <dir>/usr/include/python3.12:<dir>/usr/include). Its start can
# take several minutes (weights, then compiled kernels), so the wait is
# START_WAIT seconds (default 180; use 900 for vLLM). A vLLM that exits
# during start fails the command (status 1). On a unified-memory host its
# start-up memory profile asserts when any other process frees memory
# meanwhile ("Error in memory profiling"): start it again.
#
# RUN_ARGS adds arguments to our server, e.g. RUN_ARGS="--config chunks.json"
# with {"inference":{"generation_batching":{"max_idle_prefill_chunk_size":512}}}.
#
# ANTFLY_BIN is antfly-inference-dev; LLAMA_BIN defaults to
# ~/ref/llama.cpp-build/bin; logs and pid files go to $WORK/srv (default
# ./cuda-reference). Each server gets its own session: our server forks the
# worker that owns the device memory, and memory_probe.sh sums the session.
#
# On macOS (no setsid) a server runs as a plain background process; set
# LLAMA_BIN to the Metal build. depth_bench.py then reads memory from
# `footprint` over the server and its children.
cmd=$1
SETSID=$(command -v setsid)
name=${2:?name}
D=${WORK:-$PWD/cuda-reference}/srv
mkdir -p "$D"
pidfile=$D/$name.pid
if [ "$cmd" = stop ]; then
  if [ -f "$pidfile" ]; then
    p=$(cat "$pidfile")
    # The server's session (setsid above) also holds our worker or vLLM's
    # engine core. List its members by pid before signalling any of them,
    # and signal only those pids: never a process group or session, which
    # on a shared host can reach processes that are not ours.
    members=$p
    [ -n "$SETSID" ] && [ -n "$p" ] && members=$(ps -o pid= --sid "$p" 2>/dev/null | tr -s ' \n' ' ')
    [ -n "$members" ] || members=$p
    kill $members 2>/dev/null
    for i in $(seq 30); do
      alive=
      for m in $members; do kill -0 "$m" 2>/dev/null && alive=1; done
      [ -z "$alive" ] && break
      sleep 1
    done
    kill -9 $members 2>/dev/null
    : > "$pidfile"
  fi
  exit 0
fi
port=$3; kind=$4; gguf=$5; shift 5
LLAMA_BIN=${LLAMA_BIN:-$HOME/ref/llama.cpp-build/bin}
if [ "$kind" = ours ]; then
  env "$@" $SETSID nohup "${ANTFLY_BIN:?set ANTFLY_BIN}" run --port "$port" --max-loaded-models 1 $RUN_ARGS > "$D/$name.log" 2>&1 &
elif [ "$kind" = vllm ]; then
  mkdir -p "$D/$name.cwd"
  (cd "$D/$name.cwd" || exit 1
  CPATH=${VLLM_CPATH:-$CPATH} HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 VLLM_NO_USAGE_STATS=1 DO_NOT_TRACK=1 \
    $SETSID nohup "${VLLM_PY:-$HOME/ref/torch/bin/python}" -I -m vllm.entrypoints.cli.main serve "$gguf" --served-model-name "$name" \
    --host 127.0.0.1 --port "$port" --max-num-seqs 1 $VLLM_ARGS > "$D/$name.log" 2>&1 &
  echo $! > "$pidfile")
else
  LD_LIBRARY_PATH=$LLAMA_BIN $SETSID nohup "$LLAMA_BIN/llama-server" -m "$gguf" -ngl 99 -c "${LLAMA_CTX:-8192}" --port "$port" --host 127.0.0.1 --no-webui -np 1 $LLAMA_EXTRA > "$D/$name.log" 2>&1 &
fi
[ "$kind" = vllm ] || echo $! > "$pidfile"
for i in $(seq "${START_WAIT:-180}"); do
  case $kind in
    ours) curl -s -o /dev/null "http://127.0.0.1:$port/" && break;;
    vllm) curl -s -f -o /dev/null "http://127.0.0.1:$port/health" && break; kill -0 "$(cat "$pidfile")" 2>/dev/null || { echo "vllm exited: see $D/$name.log"; exit 1; };;
    *) curl -s "http://127.0.0.1:$port/health" | grep -q ok && break;;
  esac
  sleep 1
done
echo "started $name pid=$(cat "$pidfile") after ${i}s"
