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
#   server.sh stop <name>
#
# LLAMA_CTX is llama-server's context (default 8192).
#
# RUN_ARGS adds arguments to our server, e.g. RUN_ARGS="--config chunks.json"
# with {"inference":{"generation_batching":{"max_idle_prefill_chunk_size":512}}}.
#
# ANTFLY_BIN is antfly-inference-dev; LLAMA_BIN defaults to
# ~/ref/llama.cpp-build/bin; logs and pid files go to $WORK/srv (default
# ./cuda-reference). Each server gets its own session: our server forks the
# worker that owns the device memory, and memory_probe.sh sums the session.
cmd=$1
name=${2:?name}
D=${WORK:-$PWD/cuda-reference}/srv
mkdir -p "$D"
pidfile=$D/$name.pid
if [ "$cmd" = stop ]; then
  if [ -f "$pidfile" ]; then
    p=$(cat "$pidfile")
    kill "$p" 2>/dev/null
    for i in $(seq 30); do kill -0 "$p" 2>/dev/null || break; sleep 1; done
    kill -9 "$p" 2>/dev/null
    : > "$pidfile"
  fi
  exit 0
fi
port=$3; kind=$4; gguf=$5; shift 5
LLAMA_BIN=${LLAMA_BIN:-$HOME/ref/llama.cpp-build/bin}
if [ "$kind" = ours ]; then
  env "$@" setsid nohup "${ANTFLY_BIN:?set ANTFLY_BIN}" run --port "$port" --max-loaded-models 1 $RUN_ARGS > "$D/$name.log" 2>&1 &
else
  LD_LIBRARY_PATH=$LLAMA_BIN setsid nohup "$LLAMA_BIN/llama-server" -m "$gguf" -ngl 99 -c "${LLAMA_CTX:-8192}" --port "$port" --host 127.0.0.1 --no-webui -np 1 > "$D/$name.log" 2>&1 &
fi
echo $! > "$pidfile"
for i in $(seq 180); do
  if [ "$kind" = ours ]; then curl -s -o /dev/null "http://127.0.0.1:$port/" && break; else curl -s "http://127.0.0.1:$port/health" | grep -q ok && break; fi
  sleep 1
done
echo "started $name pid=$(cat "$pidfile") after ${i}s"
