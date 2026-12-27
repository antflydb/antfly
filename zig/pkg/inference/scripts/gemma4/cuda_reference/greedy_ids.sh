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

# Greedy token ids of our CLI, as an md5 a model and prompt: the id baseline a
# change that must not move outputs is compared with.
#
#   ANTFLY_BIN=<antfly-inference-dev> [PROMPTS="short long p200 p800"] \
#       [GENERATE_ARGS="--prefill-chunk-size 512"] \
#       greedy_ids.sh <tag> <E2B,E4B,A4B or model directories> [ENV=V]...
#
# Prints `IDS <tag> <model> <prompt> rc= md5= n= prefill= decode_tok_per_s=`;
# two tags agree when their md5 columns do. Output goes to $WORK/ids (default
# ./cuda-reference). Models come from $MODELS (default the shared model
# store's google directory). Run under `flock ~/gpu-timing.lock` on a shared host.
tag=${1:?tag}; models=${2:?models}; shift 2
here=$(cd "$(dirname "$0")" && pwd)
W=${WORK:-$PWD/cuda-reference}
O=$W/ids
mkdir -p "$O"
G=${MODELS:-$HOME/.antfly/inference/models/google}
[ -f "$W/prompts/long.txt" ] || python3 "$here/prompts.py" "$W/prompts"
SHORT="Write a detailed 500 word essay about the history of Paris."
for m in ${models//,/ }; do
  case $m in
    E2B) D=$G/gemma-4-E2B-it-qat-q4_0-gguf;;
    E4B) D=$G/gemma-4-E4B-it-qat-q4_0-gguf;;
    A4B) D=$G/gemma-4-26B-A4B-it-qat-q4_0-gguf;;
    *) D=$m;;
  esac
  for p in ${PROMPTS:-short long}; do
    f=$O/$tag-$(basename "$m")-$p
    if [ "$p" = short ]; then
      env "$@" "${ANTFLY_BIN:?set ANTFLY_BIN}" generate "$D" "$SHORT" --backend cuda --temperature 0 --ignore-eos --print-timing --print-token-ids --max-tokens 48 $GENERATE_ARGS > "$f.out" 2> "$f.err" < /dev/null
    else
      env "$@" "${ANTFLY_BIN:?set ANTFLY_BIN}" generate "$D" --prompt-file "$W/prompts/$p.txt" --backend cuda --temperature 0 --ignore-eos --print-timing --print-token-ids --max-tokens 32 $GENERATE_ARGS > "$f.out" 2> "$f.err" < /dev/null
    fi
    rc=$?
    ids=$(cat "$f.out" "$f.err" | grep -a -m1 -E '^(token_ids|raw_token_ids|ids)')
    echo "IDS $tag $m $p rc=$rc md5=$(echo "$ids" | md5sum | cut -c1-12) n=$(echo "$ids" | wc -w) $(cat "$f.out" "$f.err" | grep -a -oE ' prefill=[0-9]+|decode_tok_per_s=[0-9.]+' | tr '\n' ' ')"
  done
done
