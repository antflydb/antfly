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

set -euo pipefail

# The build renders the source with `tile-kernel-codegen --emit-cuda-attention`;
# there is no checked-in copy.

if [ "$#" -ne 2 ]; then
  printf 'usage: %s RENDERED_SOURCE OUTPUT_CUBIN\n' "$0" >&2
  exit 2
fi

src="$1"
out="$2"

case "$src" in
  */attention_decode_score_prework_hd256.cu|\
  */attention_decode_score_prework_hd512.cu) ;;
  *)
    printf 'error: unsupported generated CUDA candidate: %s\n' "$src" >&2
    exit 1
    ;;
esac

# Differential binaries compile both experimental and promoted artifacts.
# Promotion remains owned by the generated runtime catalog, not this compiler.
if ! grep -Eq '^// production_enabled=(true|false)$' "$src"; then
  printf 'error: generated source is missing its explicit promotion marker: %s\n' "$src" >&2
  exit 1
fi

cuda_home="${CUDA_HOME:-}"
if [ -n "${NVCC:-}" ]; then
  nvcc="$NVCC"
elif [ -n "$cuda_home" ] && [ -x "$cuda_home/bin/nvcc" ]; then
  nvcc="$cuda_home/bin/nvcc"
elif [ -x /usr/local/cuda-13.2/bin/nvcc ]; then
  nvcc=/usr/local/cuda-13.2/bin/nvcc
else
  nvcc="$(command -v nvcc || true)"
fi

if [ -z "$nvcc" ]; then
  printf 'error: nvcc not found. Set CUDA_HOME or NVCC to a CUDA 13.2 toolkit.\n' >&2
  exit 1
fi

version="$($nvcc --version)"
case "$version" in
  *"release 13.2"*) ;;
  *)
    printf 'error: expected CUDA toolkit 13.2 for generated candidate checks.\n' >&2
    printf '%s\n' "$version" >&2
    exit 1
    ;;
esac

mkdir -p "$(dirname "$out")"
"$nvcc" -cubin -arch=sm_89 -diag-suppress 550 "$src" -o "$out"
