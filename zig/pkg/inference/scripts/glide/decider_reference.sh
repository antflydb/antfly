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

# The Decider references on one CUDA host: the publisher's PyTorch package
# (eager oracle, then its compiled CUDA-graph path) and llama.cpp, on the
# fixtures test-decider-cuda reads. DECIDER.md describes each timing.
#
#   decider_reference.sh capture                 # the three short states
#   decider_reference.sh long <tokens>           # one repeated-text state of 2048..262144 tokens (ours stops at 38912)
#   decider_reference.sh torch <fixture.json> [engine...]   # graph (default), packed, reference
#   decider_reference.sh llama <fixture.json>
#   decider_reference.sh ours <fixture.json>     # $DECIDER_TEST, the test-decider-cuda binary
#
# CHECKPOINT is the unmodified BF16 snapshot (default the shared model store),
# PY a Python with torch and transformers (default ~/ref/torch/bin/python),
# FLA a directory holding flash-linear-attention 0.5.2 (uv pip install
# --target), LLAMA a llama.cpp build with bench_decider_llama.cpp compiled to
# $WORK/bench-llama and the BF16 GGUF at $GGUF. Fixtures and logs go to
# $WORK (default ./decider-reference). RUNS is the timed samples a case
# (default 9). Each run prints `PEAK` from reference/peak_memory.sh after
# its DECIDER_BENCH lines. Run under `flock ~/gpu-timing.lock` on a shared host.
here=$(cd "$(dirname "$0")" && pwd)
W=${WORK:-$PWD/decider-reference}; mkdir -p "$W/run"
C=${CHECKPOINT:-$HOME/.antfly/inference/models/perplexity-ai/pplx-decider-flash-v1.2}
PY=${PY:-$HOME/ref/torch/bin/python}
FLA=${FLA:-$HOME/ref/decider-fla}
RUNS=${RUNS:-9}
peak=$here/../reference/peak_memory.sh
# The publisher's package is read from the snapshot and the scripts from this
# directory; -I keeps the working directory and the environment off sys.path.
py() {
  script=$1; shift
  (cd "$W/run" && "$PY" -I -c 'import sys, runpy
sys.path[:0] = sys.argv[1:3]
script = sys.argv[3]
sys.argv = sys.argv[3:]
runpy.run_path(script, run_name="__main__")' "$C/source/src" "$FLA" "$here/$script" "$@")
}
cmd=${1:?command}; shift
case $cmd in
  capture) py capture_decider.py "$C" "$W/short.json" && echo "wrote $W/short.json";;
  long)
    n=${1:?tokens}
    py bench_decider.py "$C" "$W/short.json" --long "$W/long-$n.json" --lengths "$n" --engine reference --runs 1;;
  torch)
    f=${1:?fixture}; shift
    export -f py; export W C PY FLA here
    "$peak" "torch-$(basename "$f" .json)" bash -c 'py bench_decider.py "$C" "$0" --runs "$1" --engine "${@:2}"' "$f" "$RUNS" "${@:-graph}";;
  llama)
    f=${1:?fixture}
    "$peak" "llama-$(basename "$f" .json)" "$W/bench-llama" "${GGUF:?set GGUF}" "$C/decision_config.json" "$f" "$RUNS";;
  ours)
    f=${1:?fixture}
    ANTFLY_DECIDER_CHECKPOINT=$C ANTFLY_DECIDER_REFERENCE=$f ANTFLY_DECIDER_BENCH_RUNS=$RUNS \
      "$peak" "ours-$(basename "$f" .json)" "${DECIDER_TEST:?set DECIDER_TEST}";;
  *) echo "unknown command $cmd" >&2; exit 2;;
esac
