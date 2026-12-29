#!/bin/zsh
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

# DSpark timing on a shared Mac: waits until at least half the memory is
# free, takes ~/laptop-gpu.lock, then runs each item: ours:<prompt> and
# oursplan:<prompt> (`inkling2 generate --dspark --rounds 2`, eager or --plan),
# llama:<prompt> and llamaspec:<prompt> (llama-server without or with
# draft-dspark, timed by llama_spec_bench.py). Prompts are
# $WORK/<prompt>_prompt.txt. ANTFLY_BIN is antfly-inference-dev (a
# `-Ddev-architectures=inkling2` build is enough).
S=${WORK:?set WORK}
here=$(cd "$(dirname "$0")" && pwd)
BIN=${ANTFLY_BIN:?set ANTFLY_BIN}
M=~/.antfly/inference/models/thinkingmachines/Inkling-2-Mini
G=~/.antfly/inference/models/ggml-org/Inkling-2-Mini-GGUF/Inkling-2-Mini-NVFP4.gguf
D=~/.antfly/inference/models/thinkingmachines/Inkling-2-Mini-DSpark-GGUF/Inkling-2-Mini-DSpark-BF16.gguf
L=~/ref/llama.cpp-build/bin/llama-server
quiet() { while true; do f=$(memory_pressure | tail -1 | sed -E 's/.*: ([0-9]+)%/\1/'); [ "$f" -ge 50 ] && return; sleep 60; done; }
for item in "$@"; do
  kind=${item%%:*}; name=${item#*:}
  quiet
  until mkdir ~/laptop-gpu.lock 2>/dev/null; do sleep 20; done
  echo "$(date) start $item swap=$(sysctl -n vm.swapusage)" >> $S/timing.status
  case $kind in
    ours|oursplan) pl=(); [ $kind = oursplan ] && pl=(--plan)
          $BIN inkling2 generate --model $M x --prompt-file $S/${name}_prompt.txt --backend metal --max-tokens 128 --dspark --prefill-rows 8 --rounds 2 "${pl[@]}" > $S/t-$kind-$name-$(date +%H%M).log 2>&1 &
          pid=$!; sleep 200; footprint $pid 2>/dev/null | sed -n 2p >> $S/timing.status; wait $pid;;
    llama|llamaspec)
      extra=(); [ $kind = llamaspec ] && extra=(-md $D --spec-type draft-dspark --spec-draft-n-max 7)
      $L -m $G "${extra[@]}" -fa on --jinja -c 16384 -ngl 99 --port 28992 --no-webui > $S/llama-server-$kind.log 2>&1 &
      spid=$!
      for i in $(seq 1 120); do curl -s localhost:28992/health | grep -q ok && break; sleep 5; done
      python3 -I $here/llama_spec_bench.py http://127.0.0.1:28992 3 128 @$S/${name}_prompt.txt $kind-$name >> $S/llama-results.txt 2>&1
      footprint $spid 2>/dev/null | sed -n 2p >> $S/timing.status
      kill $spid; wait $spid 2>/dev/null;;
  esac
  rmdir ~/laptop-gpu.lock
  echo "$(date) done $item" >> $S/timing.status
done
