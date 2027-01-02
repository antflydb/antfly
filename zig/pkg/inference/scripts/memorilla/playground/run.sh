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

# Run a single local worker and the loopback page in the foreground.
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
W=$(cd "$HERE/../../../../../.." && pwd)
BIN=${BIN:-$W/zig/zig-out/bin/antfly-memorilla}
BACKEND=${BACKEND:-cuda}
DECODER_PRECISION=${DECODER_PRECISION:-dense}
ENCODER=${ENCODER:-${A:?set ENCODER or A}/managed-f32/encoder}
RELEASED=${RELEASED:-${A:?set RELEASED or A}/bundles/stage3}
BUNDLE=${BUNDLE:-${D:?set BUNDLE or D}/span1-35k-cascade/hybrid-span-bundle}
unset ANTFLY_MEMORILLA_METAL_Q4_DECODER ANTFLY_MEMORILLA_RESEARCH_FAST_PREFILL
case "$DECODER_PRECISION" in
  dense) DECODER_DIR=${DECODER_DIR:-${A:?set DECODER_DIR or A}/managed-f32/decoder} ;;
  q4_k_m)
    [[ "$BACKEND" == metal ]] || { echo "Q4_K_M requires Metal" >&2; exit 1; }
    : "${DECODER_DIR:?set DECODER_DIR to the managed Q4_K_M bundle}"
    export ANTFLY_MEMORILLA_METAL_Q4_DECODER=1
    RESEARCH=${RESEARCH:-1}
    ;;
  *) echo "DECODER_PRECISION must be dense or q4_k_m" >&2; exit 1 ;;
esac
case "$BACKEND" in
  cuda)
    RESEARCH=${RESEARCH:-1}
    export ANTFLY_MEMORILLA_RESEARCH_FAST_PREFILL="$RESEARCH"
    budget=104 ;;
  metal)
    RESEARCH=${RESEARCH:-0}
    if [[ "$RESEARCH" == 0 ]]; then budget=144
    elif [[ "$DECODER_PRECISION" == q4_k_m ]]; then budget=19
    else budget=27
    fi ;;
  *) echo "BACKEND must be cuda or metal" >&2; exit 1 ;;
esac
[[ "$RESEARCH" == 0 || "$RESEARCH" == 1 ]] || { echo "RESEARCH must be 0 or 1" >&2; exit 1; }
export ANTFLY_MEMORILLA_RESEARCH_BF16_MATRICES="$RESEARCH"
exec "${PY:-python3}" -I "$HERE/server.py" --port "${PORT:-8765}" --ranking "${RANKING:-dense}" \
    --tokenizer "$ENCODER/tokenizer.json" --bundle "$BUNDLE" -- \
    "$BIN" "--$BACKEND" "${BUDGET_GIB:-$budget}" --hybrid "$ENCODER" "$DECODER_DIR" "$BUNDLE" "$RELEASED" --playground
