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
pkg_root="$(cd "$(dirname "$0")/../.." && pwd)"
repo_root="$(cd "$pkg_root/../../.." && pwd)"
output_dir="${ANTFLY_LIGHTON_CUDA_CHECK_DIR:-$repo_root/.cache/lighton-cuda-attention}"
case "$output_dir/" in
  "$repo_root/"*) ;;
  *) echo "qualification output must be inside the worktree" >&2; exit 2 ;;
esac
nvcc="${NVCC:-/usr/local/cuda/bin/nvcc}"
case "$("$nvcc" --version)" in
  *"release 13.0"*) ;;
  *) echo "Use CUDA 13.0 to reproduce the driver-13.0-compatible PTX image" >&2; exit 2 ;;
esac
mkdir -p "$output_dir"
"${PYTHON:-python3}" "$pkg_root/scripts/regen_cuda_standalone.py" \
  --root "$repo_root" --nvcc "$nvcc" --family paged_attention_bf16 \
  --report "$output_dir/native-image-identity.json"
cp "$pkg_root/src/ops/cuda/paged_attention_bf16.ptx" "$output_dir/paged_attention_bf16.ptx"
"${PYTHON:-python3}" "$pkg_root/scripts/lightonocr3/check_cuda_attention.py" \
  --artifact "$output_dir/paged_attention_bf16.ptx" \
  --output "$output_dir/qualification.json"

"${PYTHON:-python3}" "$pkg_root/scripts/lightonocr3/check_cuda_attention.py" \
  --artifact "$output_dir/paged_attention_bf16.ptx" --chunk128 \
  --output "$output_dir/chunk128-qualification.json"
"${PYTHON:-python3}" "$pkg_root/scripts/lightonocr3/check_cuda_attention.py" \
  --artifact "$output_dir/paged_attention_bf16.ptx" --grouped \
  --output "$output_dir/grouped-qualification.json"
"${PYTHON:-python3}" "$pkg_root/scripts/lightonocr3/check_cuda_attention.py" \
  --artifact "$output_dir/paged_attention_bf16.ptx" --grouped --chunk128 \
  --output "$output_dir/grouped-chunk128-qualification.json"

"${PYTHON:-python3}" "$pkg_root/scripts/lightonocr3/check_cuda_decode_graph.py" \
  --artifact "$output_dir/paged_attention_bf16.ptx" \
  --output "$output_dir/decoder-graph-qualification.json"
