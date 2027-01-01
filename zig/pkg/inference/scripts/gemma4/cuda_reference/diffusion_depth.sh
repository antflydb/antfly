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

# DiffusionGemma 26B-A4B on CUDA against vLLM serving the same BF16
# checkpoint: one warm server at a time through depth_bench.py.
#
#   diffusion_depth.sh <ours|vllm> <paragraphs csv> <tokens> <reps> [tag]
#   diffusion_depth.sh cli <paragraphs csv> <tokens> <reps> [tag]
#
# `cli` runs our `generate` command, a fresh process a request, on the same
# prompts: only it selects the resident BF16 text path on a GB10 (device
# expert banks and sampling); the server's session does not. Each run writes
# its --json-timing to $WORK/cli-<tag>-<paragraphs>-<rep>.json (request_ns is
# the request after the load, first_commit_ns from the start) and prints a
# CLI line. CLI_ARGS adds arguments (budgets, e.g. "--kv-budget-mb 25088
# --scratch-budget-mb 16384").
#
# A request's first text is its first committed 256-token block, so
# depth_bench's prefill column is the time to the first commit and the whole
# request is the figure to compare; a block's tokens arrive together, so the
# per-token column is the remaining blocks over the remaining tokens. Both
# servers sample with the checkpoint's schedule (temperature 0 in the request
# selects it), so texts differ run to run and between engines.
#
# ANTFLY_BIN is antfly-inference-dev; OURS_MODEL names our model under the
# model store (default google/diffusiongemma-26B-A4B-it-bf16-gguf), MODEL the
# safetensors directory vLLM loads. CTX is vLLM's --max-model-len (default
# 40000) and VLLM_SHARE its memory share (default 0.55 of a GB10: 51 GB of
# BF16 weights plus its diffusion state and KV pool). EOS=1 lets a request
# stop at the end of its answer instead of filling <tokens>. The two servers
# do not fit a GB10 together. Run under `flock ~/gpu-timing.lock`, and only
# with about 100 GB available: either server alone holds more than 50 GB.
# vLLM's flags are Google's (developers.googleblog.com/diffusiongemma-the-developer-guide)
# with one sequence, a smaller context and text only.
here=$(cd "$(dirname "$0")" && pwd)
export WORK=${WORK:-$PWD/diffusion-reference}
mkdir -p "$WORK"
kind=${1:?kind}; depths=${2:?paragraphs}; tokens=${3:?tokens}; reps=${4:?reps}; tag=${5:-$kind}
eos=false; [ "${EOS:-0}" = 1 ] && eos=true
store=$HOME/.antfly/inference/models
if [ "$kind" = cli ]; then
  om=${OURS_MODEL:-google/diffusiongemma-26B-A4B-it-bf16-gguf}
  [ -e "$store/$om/tokenizer.json" ] || om=$om-served
  nonce=${DEPTH_NONCE:-1000}
  for depth in ${depths//,/ }; do
    for rep in $(seq "$reps"); do
      f=$WORK/cli-$tag-$depth-$rep
      python3 -c 'import sys; sys.path.insert(0, sys.argv[1]); import prompts; sys.stdout.write("Run %s. " % sys.argv[3] + prompts.deep(int(sys.argv[2])))' "$here" "$depth" "$nonce" > "$f.txt"
      nonce=$((nonce + 1))
      eos_flag=--ignore-eos; [ $eos = true ] && eos_flag=
      "${ANTFLY_BIN:?set ANTFLY_BIN}" generate "$store/$om" --prompt-file "$f.txt" --backend cuda --max-tokens "$tokens" $eos_flag $CLI_ARGS \
        --json-timing "$f.json" > "$f.out" 2>&1
      echo "CLI $depth rep=$rep rc=$? $(cat "$f.json" 2>/dev/null || tail -2 "$f.out")"
    done
  done
  exit 0
fi
case $kind in
  ours)
    om=${OURS_MODEL:-google/diffusiongemma-26B-A4B-it-bf16-gguf}
    # The fork's GGUF carries no tokenizer our loader reads and the store's
    # GGUF directory has no tokenizer.json. The loader refuses artifacts
    # outside the model root (symlinks out of it), so serve a sibling
    # directory in the store of hard links: the GGUF and the safetensors
    # snapshot's tokenizer files, no copies. Text only: with the vision
    # projector beside it the directory resolves to the projector's
    # architecture (`clip`).
    if [ ! -e "$store/$om/tokenizer.json" ]; then
      served=$om-served; mkdir -p "$store/$served"
      for f in "$store/$om"/text-*.gguf "$store/$om/model_manifest.json" \
        "$store/google/diffusiongemma-26B-A4B-it/tokenizer.json" "$store/google/diffusiongemma-26B-A4B-it/tokenizer_config.json"; do
        [ -e "$store/$served/$(basename "$f")" ] || ln "$f" "$store/$served/$(basename "$f")"
      done
      om=$served
    fi
    "$here/server.sh" start dg-ours 28993 ours x
    arm="ours=ours=http://127.0.0.1:28993=$om=$(cat "$WORK/srv/dg-ours.pid")"
    body="{\"ours\":{\"ignore_eos\":$([ $eos = true ] && echo false || echo true)}}"; name=dg-ours;;
  vllm)
    export START_WAIT=1500
    export VLLM_ARGS="--max-model-len ${CTX:-40000} --gpu-memory-utilization ${VLLM_SHARE:-0.55} --tensor-parallel-size 1 --attention-backend TRITON_ATTN --generation-config vllm --hf-overrides {\"diffusion_sampler\":\"entropy_bound\",\"diffusion_entropy_bound\":0.1} --diffusion-config {\"canvas_length\":256} --limit-mm-per-prompt {\"image\":0} $VLLM_EXTRA"
    M=${MODEL:-$HOME/.antfly/inference/models/google/diffusiongemma-26B-A4B-it}
    # Its start-up memory profile fails when another process frees memory meanwhile: try twice.
    "$here/server.sh" start dg-vllm 28994 vllm "$M" || "$here/server.sh" start dg-vllm 28994 vllm "$M" || exit 1
    arm="vllm=vllm=http://127.0.0.1:28994=dg-vllm=$(cat "$WORK/srv/dg-vllm.pid")"
    body="{\"vllm\":{\"ignore_eos\":$([ $eos = true ] && echo false || echo true)}}"; name=dg-vllm;;
  *) echo "unknown kind $kind" >&2; exit 2;;
esac
DEPTH_BODY=$body DEPTH_NONCE=${DEPTH_NONCE:-1000} python3 "$here/depth_bench.py" "$WORK/depth-$tag.json" "$reps" "$depths" "$tokens" "$arm"
"$here/server.sh" stop "$name"
