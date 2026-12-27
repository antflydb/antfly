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

# Both prompt sets through validate_llama.py for one model, llama-server
# started only for phase B.
#
#   ANTFLY_BIN=<cli> run.sh <tag> <E2B|E4B|A4B> name=ENV=V ...
#
# Results: $OUT/val-<tag>-<model>.res (default OUT=./out). LLAMA_SERVER names
# llama-server (default ~/llama.cpp/build/bin/llama-server), PORT its port,
# MODELS the directory holding the model directories. Run it on a device
# nothing else is using: the caller holds whatever host lock applies.
set -u
tag=$1; M=$2; shift 2
HERE=$(cd "$(dirname "$0")" && pwd)
OUT=${OUT:-$PWD/out}; mkdir -p "$OUT"; O=$OUT/val-$tag-$M; P=${PORT:-18472}
G=${MODELS:-$HOME/.antfly/inference/models/google}
case $M in E2B) D=$G/gemma-4-E2B-it-qat-q4_0-gguf;; E4B) D=$G/gemma-4-E4B-it-qat-q4_0-gguf;; A4B) D=$G/gemma-4-26B-A4B-it-qat-q4_0-gguf/default;; *) echo "unknown model $M"; exit 2;; esac
MD=$(ls "$D"/*.gguf | grep -v mmproj | head -1)
V="python3 $HERE/validate_llama.py"
$V A $M $O-long $P "$@" > $O.log 2>&1
PROMPTSET=short $V A $M $O-short $P "$@" >> $O.log 2>&1
nohup ${LLAMA_SERVER:-$HOME/llama.cpp/build/bin/llama-server} -m "$MD" -ngl 99 -c 8192 -np 1 --host 127.0.0.1 --port $P > $O-llama.log 2>&1 &
pid=$!
for i in $(seq 1 180); do curl -s -o /dev/null -f http://127.0.0.1:$P/health && break; sleep 2; done
$V B $M $O-long $P "$@" >> $O.log 2>&1
PROMPTSET=short $V B $M $O-short $P "$@" >> $O.log 2>&1
kill $pid 2>/dev/null; sleep 3; kill -0 $pid 2>/dev/null && { sleep 8; kill -9 $pid 2>/dev/null; }
$V C $M $O-long $P "$@" >> $O.log 2>&1
PROMPTSET=short $V C $M $O-short $P "$@" >> $O.log 2>&1
$V S $M $O-long $P "$@" > $O.res 2>&1
PROMPTSET=short $V S $M $O-short $P "$@" >> $O.res 2>&1
cat $O.res
