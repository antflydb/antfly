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

# Inkling 2 Mini against its references: vLLM serving the same NVFP4/MXFP8
# checkpoint (CUDA), and llama.cpp serving the NVFP4 GGUF
# (ggml-org/Inkling-2-Mini-GGUF; CUDA and Metal). Uses
# gemma4/cuda_reference/server.sh and depth_bench.py; on a shared CUDA host
# run each command under `flock ~/gpu-timing.lock`, on a Mac under its lock.
#
#   reference.sh ids <vllm|llama|none>         # greedy ids of `inkling2 generate` against a reference, two prompts
#   reference.sh depth <ours|vllm|llama> <paragraphs csv> <tokens> <reps> [tag]
#
# BACKEND is `inkling2 generate`'s backend (default cuda; metal on a Mac). On a Mac
# set LLAMA_BIN to the Metal llama.cpp build; vLLM is CUDA only here.
#
# `depth` starts one server, runs depth_bench.py against it and stops it:
# the three servers do not fit the host together with other tenants, so
# compare arms run back to back and read the `others=` column. Thinking
# effort is 0 on every arm (the effort our CLI renders by default).
# OURS_BODY replaces our arm's request fields (default
# '{"reasoning_effort":0}'), e.g. to add "speculation_policy" and
# "speculative_k": the script sets depth_bench.py's DEPTH_BODY itself, so a
# caller's DEPTH_BODY never reaches the requests.
#
# ANTFLY_BIN is antfly-inference-dev (a `-Ddev-architectures=inkling2` build
# is enough for `ids`; `depth ours` serves, so it needs the default build). MODEL is the checkpoint directory
# (default the shared model store), GGUF the llama.cpp file. OURS_PORT is our
# server's port (default 28991; images.sh reads it too). CTX is the
# reference server's context in tokens (default 140000): vLLM sizes its KV
# pool for it at start and llama-server allocates it. VLLM_SHARE is vLLM's
# --gpu-memory-utilization (default 0.4). The vision tower is disabled in
# vLLM (--limit-mm-per-prompt image=0): on a GB10 with driver 580 its
# flash-attention extension fails with "PTX was compiled with an unsupported
# toolchain". Output goes to $WORK (default ./inkling-reference).
here=$(cd "$(dirname "$0")" && pwd)
ref=$here/../gemma4/cuda_reference
export WORK=${WORK:-$PWD/inkling-reference}
mkdir -p "$WORK"
M=${MODEL:-$HOME/.antfly/inference/models/thinkingmachines/Inkling-2-Mini}
CTX=${CTX:-140000}
vllm_start() {
  export START_WAIT=900
  export VLLM_ARGS="--max-model-len $CTX --gpu-memory-utilization ${VLLM_SHARE:-0.4} --tensor-parallel-size 1 --limit-mm-per-prompt {\"image\":0} $VLLM_EXTRA"
  # Its start-up memory profile fails when another process frees memory meanwhile: try twice.
  "$ref/server.sh" start inkling-vllm 28990 vllm "$M" || "$ref/server.sh" start inkling-vllm 28990 vllm "$M"
}
cmd=${1:?command}; shift
case $cmd in
  ids)
    ref_kind=${1:-vllm}
    # Ours first, alone: its checkpoint and a reference server together do
    # not fit a 36 GB Mac.
    prompts=("What is the capital of France?" "Describe a lighthouse in two sentences.")
    for n in 1 2; do
      "${ANTFLY_BIN:?set ANTFLY_BIN}" inkling2 generate --model "$M" "${prompts[$((n - 1))]}" --backend "${BACKEND:-cuda}" --max-tokens 64 > "$WORK/ids-ours-$n.txt" 2>&1
      grep -a -E "^inkling2-ops:|^text:" "$WORK/ids-ours-$n.txt" | cut -c1-300
    done
    # A caller's timeout must not leave the reference server behind.
    case $ref_kind in vllm|llama) trap '"$ref/server.sh" stop "inkling-$ref_kind"' EXIT; trap 'exit 143' INT TERM;; esac
    case $ref_kind in
      vllm) vllm_start || exit 1; url=http://127.0.0.1:28990; served=inkling-vllm;;
      llama) LLAMA_CTX=4096 "$ref/server.sh" start inkling-llama 28992 llama "${GGUF:?set GGUF}"; url=http://127.0.0.1:28992; served=llama;;
      *) exit 0;;
    esac
    for n in 1 2; do
      python3 "$here/reference_ids.py" "$url" "$served" 64 "${prompts[$((n - 1))]}" "$WORK/ids-ours-$n.txt"
    done
    case $ref_kind in vllm|llama) "$ref/server.sh" stop "inkling-$ref_kind";; esac;;
  depth)
    kind=${1:?kind}; depths=${2:?paragraphs}; tokens=${3:?tokens}; reps=${4:?reps}; tag=${5:-$kind}
    # Whatever ends this script (a caller's timeout included) stops its server.
    trap '[ -n "$name" ] && "$ref/server.sh" stop "$name"' EXIT; trap 'exit 143' INT TERM
    case $kind in ours) name=inkling-ours;; vllm) name=inkling-vllm;; llama) name=inkling-llama;; esac
    case $kind in
      ours)
        "$ref/server.sh" start inkling-ours "${OURS_PORT:-28991}" ours x
        arm="ours=ours=http://127.0.0.1:${OURS_PORT:-28991}=thinkingmachines/Inkling-2-Mini=$(cat "$WORK/srv/inkling-ours.pid")"
        ours_body=${OURS_BODY:-}; [ -n "$ours_body" ] || ours_body='{"reasoning_effort":0}'
        body="{\"ours\":$ours_body}"; name=inkling-ours;;
      vllm)
        vllm_start || exit 1
        arm="vllm=vllm=http://127.0.0.1:28990=inkling-vllm=$(cat "$WORK/srv/inkling-vllm.pid")"
        body='{"vllm":{"chat_template_kwargs":{"reasoning_effort":0}}}'; name=inkling-vllm;;
      llama)
        LLAMA_CTX=$CTX "$ref/server.sh" start inkling-llama 28992 llama "${GGUF:?set GGUF}"
        arm="llama=llama=http://127.0.0.1:28992=x=$(cat "$WORK/srv/inkling-llama.pid")"
        body='{"llama":{"chat_template_kwargs":{"reasoning_effort":0}}}'; name=inkling-llama;;
      *) echo "unknown kind $kind" >&2; exit 2;;
    esac
    DEPTH_BODY=$body DEPTH_NONCE=${DEPTH_NONCE:-1000} python3 "$ref/depth_bench.py" "$WORK/depth-$tag.json" "$reps" "$depths" "$tokens" "$arm"
    "$ref/server.sh" stop "$name";;
  *) echo "unknown command $cmd" >&2; exit 2;;
esac
