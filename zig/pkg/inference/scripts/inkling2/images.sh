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

# Inkling 2 Mini image requests on one engine: start its server, run
# image_bench.py over the cases, stop it. Run one engine at a time under the
# host's GPU lock.
#
#   images.sh fixtures                       # $WORK/fix: scenes, variants, the invoice, cases
#   images.sh <ours|vllm|llama> <tag> [reps] [cases.json]
#
# ours:  $ANTFLY_BIN run (RUN_ARGS appended, e.g. "--process-memory-budget-mb
#        30000" on a Mac whose other tenants hold memory).
# vllm:  vLLM through vllm_sdpa_launch.py (its FA2 vision kernel does not run
#        on a GB10 with driver 580), no prefix or processor cache, 32,768-token
#        context, 16,384 batched tokens so a 4096x4096 image fits.
# llama: $LLAMA_BIN/llama-server with the NVFP4 GGUF and BF16 mmproj in
#        $GGUF_DIR, --image-max-tokens 4096 (its limit), the media marker pinned
#        so image_bench can continue the rendered prompt.
# Output: $WORK/img-<engine>-<tag>.json and the server log.
here=$(cd "$(dirname "$0")" && pwd)
export WORK=${WORK:-$PWD/inkling-images}
mkdir -p "$WORK"
M=${MODEL:-$HOME/.antfly/inference/models/thinkingmachines/Inkling-2-Mini}
SETSID=$(command -v setsid)
cmd=${1:?command}
if [ "$cmd" = fixtures ]; then
  mkdir -p "$WORK/fix"
  uv run --with pillow python "$here/image_fixtures.py" "$WORK/fix" || exit 1
  cp "$here/../../src/models/testdata/lightonocr3/invoice.png" "$WORK/fix/"
  uv run --with pillow python "$here/image_fixtures.py" "$WORK/fix" > /dev/null
  cp "$here/image_cases.json" "$WORK/fix/cases.json"
  exit 0
fi
tag=${2:?tag}; reps=${3:-3}; cases=${4:-$WORK/fix/cases.json}
pid=
# Our server forks the worker that owns the device memory, and vLLM's engine
# core can outlive SIGTERM: stop the server's whole session, escalating, on
# any exit (a caller's timeout included), so no server outlives this script
# or holds the caller's GPU lock.
stop_server() {
  [ -n "$pid" ] || return 0
  sid=$(ps -o sid= -p "$pid" | tr -d ' ')
  if [ -n "$SETSID" ] && [ -n "$sid" ]; then kill -- "-$sid" 2>/dev/null; else pkill -P "$pid"; kill "$pid"; fi
  for i in $(seq 30); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
  if kill -0 "$pid" 2>/dev/null; then
    if [ -n "$SETSID" ] && [ -n "$sid" ]; then kill -9 -- "-$sid" 2>/dev/null; else pkill -9 -P "$pid"; kill -9 "$pid"; fi
  fi
  if [ -n "$sid" ]; then pkill -9 -s "$sid" 2>/dev/null; fi
  pid=
  sleep 5
}
trap stop_server EXIT
trap 'stop_server; exit 143' INT TERM
case $cmd in
  ours)
    $SETSID nohup "${ANTFLY_BIN:?set ANTFLY_BIN}" run --port "${OURS_PORT:-28991}" --max-loaded-models 1 $RUN_ARGS > "$WORK/ours-$tag.log" 2>&1 9>&- &
    pid=$!
    url=http://127.0.0.1:${OURS_PORT:-28991}; ready=/ai/v1/models; model=thinkingmachines/Inkling-2-Mini;;
  vllm)
    (cd "$WORK" && CPATH=${VLLM_CPATH:-$CPATH} HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 VLLM_NO_USAGE_STATS=1 DO_NOT_TRACK=1 \
      $SETSID nohup "${VLLM_PY:-$HOME/ref/torch/bin/python}" -I "$here/vllm_sdpa_launch.py" serve "$M" --served-model-name inkling \
      --host 127.0.0.1 --port 28990 --max-num-seqs 1 --max-model-len 32768 --gpu-memory-utilization ${VLLM_SHARE:-0.5} \
      --max-num-batched-tokens 16384 --no-enable-prefix-caching --mm-processor-cache-gb 0 --limit-mm-per-prompt '{"image":4}' \
      > "$WORK/vllm-$tag.log" 2>&1 9>&- & echo $! > "$WORK/vllm.pid")
    sleep 1; pid=$(cat "$WORK/vllm.pid")
    url=http://127.0.0.1:28990; ready=/health; model=inkling;;
  llama)
    G=${GGUF_DIR:-$HOME/ref/models/Inkling-2-Mini-GGUF}
    LLAMA_MEDIA_MARKER="<__media__>" $SETSID nohup "${LLAMA_BIN:-$HOME/ref/llama.cpp-build/bin}/llama-server" -m "$G/Inkling-2-Mini-NVFP4.gguf" \
      --mmproj "$G/mmproj-Inkling-2-Mini-BF16.gguf" -ngl 99 -c 32768 -np 1 --image-max-tokens 4096 --host 127.0.0.1 --port 28992 \
      > "$WORK/llama-$tag.log" 2>&1 9>&- &
    pid=$!
    url=http://127.0.0.1:28992; ready=/health; model=x;;
  *) echo "unknown engine $cmd" >&2; exit 2;;
esac
ready_ok=
for i in $(seq 900); do curl -s -m 10 -o /dev/null -f "$url$ready" && { ready_ok=1; break; }; kill -0 "$pid" 2>/dev/null || { echo SERVER_DIED; exit 1; }; sleep 2; done
if [ -z "$ready_ok" ]; then
  echo SERVER_NOT_READY
  sid=$(ps -o sid= -p "$pid" | tr -d ' ')
  [ -n "$sid" ] && pkill -9 -s "$sid"
  kill -9 "$pid" 2>/dev/null
  exit 1
fi
# A hung server or request must not hold the caller's GPU lock: the whole
# bench is bounded (BENCH_TIMEOUT seconds), and the server is killed below
# whatever the bench's exit.
timeout "${BENCH_TIMEOUT:-3000}" python3 "$here/image_bench.py" "$cases" "$WORK/img-$cmd-$tag.json" "$reps" "$cmd=$cmd=$url=$model=$pid"
# A timing arm only counts on the backend it names: a server that fell
# back (CUDA context creation failing on another tenant's memory) fails it
# and its results are discarded.
if [ "$cmd" = ours ] && [ -n "${REQUIRE_BACKEND:-}" ] && ! grep -q "selected backend $REQUIRE_BACKEND" "$WORK/ours-$tag.log"; then
  echo "SERVER_NOT_ON_$REQUIRE_BACKEND"
  mv "$WORK/img-$cmd-$tag.json" "$WORK/img-$cmd-$tag.invalid.json" 2>/dev/null
  exit 4
fi
# The server is stopped by the EXIT trap set where it started.
stop_server
trap - EXIT INT TERM
