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

# Process memory and request times of one model on a warm server, on macOS.
#
# usage: mem.sh <tag> <ours|llama|wcpp> <case> [NAME=value ...]
#
#   ours   our server:      BIN=<antfly-inference-dev binary> (required)
#   llama  llama-server:    LLAMA_SERVER=<binary>   (cases e2b, e4b, a4b)
#   wcpp   whisper-server:  WHISPER_CPP=<checkout with build/ and models/ggml-small.bin>
#
# case is one of e2b e4b a4b eg2 whisper parakeet diar gliner ocr08 ocr4.
# Trailing NAME=value pairs are set for both the server and the driver:
# PHASES=a,b limits the phases, REPS=n repeats each one (13 gives three
# warm-ups and ten timed requests for summary.py), and any runtime switch
# such as ANTFLY_METAL_TRACE_BUFFER_ALLOC_MIN_MB=64 reaches our server.
#
# Starts the server, runs driver.py against it, stops it. After every phase
# the driver stores `footprint <pid>` in $OUT/<tag>-<kind>-<case>-<n>-<phase>.fp
# and prints one line with phys_footprint, its peak, the request times and a
# hash of the responses to $OUT/<tag>-<kind>-<case>.txt. Run one copy at a
# time: the ports are fixed.
#
# Inputs (defaults are the layout used for the 2026-12-23 measurements):
#   OUT            result directory                      (~/metalmem/out)
#   GEMMA_MODELS   models dir holding google/gemma-4-*   (~/.antfly/inference/models)
#   EMB_ROOT       models/ and inputs/ for EmbeddingGemma 2, Whisper, LightOnOCR-3 (~/t1emb)
#   ENC_ROOT       models/ and inputs/ for GLiNER2.5, Parakeet, the diarizer       (~/t1enc)
#   MEDIA          invoice1440.png, whisper_quality.wav  (~/mm-media)
#   LONG_PROMPT    text file of about 3,500 tokens       (~/lc-3000.txt)
# A models dir must hold real directories; the server rejects symlinked models.
# The diarizer caches results on disk: remove $ENC_ROOT/models/.antfly-speaker-plans
# before a diarizer run. A4B gets --process-memory-budget-mb 30000 because the
# automatic live-memory policy refuses long prompts on a busy 36 GB host.
set -u
tag=$1; kind=$2; case=$3; shift 3
here=$(cd "$(dirname "$0")" && pwd)
OUT=${OUT:-$HOME/metalmem/out}; mkdir -p "$OUT"; cd "$OUT"; ulimit -n 65536; O=$OUT/$tag-$kind-$case
GEMMA_MODELS=${GEMMA_MODELS:-$HOME/.antfly/inference/models}; EMB_ROOT=${EMB_ROOT:-$HOME/t1emb}; ENC_ROOT=${ENC_ROOT:-$HOME/t1enc}
export EMB_ROOT ENC_ROOT MEDIA=${MEDIA:-$HOME/mm-media} LONG_PROMPT=${LONG_PROMPT:-$HOME/lc-3000.txt}
G=$GEMMA_MODELS/google
rm -f $O.done
case $kind in
  ours) P=18461; : "${BIN:?set BIN to the antfly-inference-dev binary}"
    case $case in eg2|whisper|ocr08|ocr4) MD=$EMB_ROOT/models;; gliner|parakeet|diar) MD=$ENC_ROOT/models;; *) MD=$GEMMA_MODELS;; esac
    X=""; [ $case = a4b ] && X="--process-memory-budget-mb 30000"
    (env "$@" nohup $BIN run --host 127.0.0.1 --port $P --models-dir $MD $X > $O-srv.log 2>&1 & echo $! > srv.pid); sleep 6;;
  llama) P=18462
    case $case in e2b) D=$G/gemma-4-E2B-it-qat-q4_0-gguf;; e4b) D=$G/gemma-4-E4B-it-qat-q4_0-gguf;; a4b) D=$G/gemma-4-26B-A4B-it-qat-q4_0-gguf/default;; esac
    MM=$(ls $D/*mmproj*.gguf | head -1); MD=$(ls $D/*.gguf | grep -v mmproj | head -1)
    (nohup ${LLAMA_SERVER:-$HOME/llama.cpp/build/bin/llama-server} -m $MD --mmproj $MM -ngl 99 --jinja -c ${LLAMA_CTX:-8192} -np 1 --host 127.0.0.1 --port $P ${LLAMA_ARGS:-} > $O-srv.log 2>&1 & echo $! > srv.pid)
    for i in $(seq 1 180); do curl -s -o /dev/null -f http://127.0.0.1:$P/health && break; sleep 2; done;;
  wcpp) P=18462; W=${WHISPER_CPP:-$HOME/ref/whisper.cpp}
    (nohup $W/build/bin/whisper-server -m $W/models/ggml-small.bin --host 127.0.0.1 --port $P -t 4 -bs 1 -bo 1 -l en > $O-srv.log 2>&1 & echo $! > srv.pid)
    for i in $(seq 1 60); do curl -s -o /dev/null http://127.0.0.1:$P/ && break; sleep 2; done;;
esac
pid=$(cat srv.pid)
env "$@" python3 "$here/driver.py" $kind http://127.0.0.1:$P $case $pid $O > $O.txt 2>&1
kill $pid; pkill -f "run --host 127.0.0.1 --port 18461 --models-dir"; sleep 3; kill -0 $pid 2>/dev/null && { sleep 10; kill -9 $pid; }
touch $O.done
