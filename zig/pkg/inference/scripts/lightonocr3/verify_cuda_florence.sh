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
output_dir="${ANTFLY_FLORENCE_CUDA_CHECK_DIR:-$repo_root/.cache/florence-cuda-fused}"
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
  --root "$repo_root" --nvcc "$nvcc" --family encoder_decoder_f16 \
  --report "$output_dir/native-image-identity.json"
cp "$pkg_root/src/ops/cuda/encoder_decoder_f16.ptx" "$output_dir/encoder_decoder_f16.ptx"
# Optional independent F64 regression under adversarial warp scheduling.
# PyTorch is needed only for this qualification mode, never by the runtime.
if [[ "${1:-}" == "--schedule-stress" ]]; then
  "${PYTHON:-python3}" "$pkg_root/scripts/lightonocr3/check_cuda_florence_schedule.py" \
    --output-dir "$output_dir/schedule" --nvcc "$nvcc"
fi
# Numeric, ownership and model-isolation checks are in the focused native
# `LightOnOCR3 CUDA` suite. An already built binary can be checked here too.
if [[ -n "${ANTFLY_FLORENCE_CUDA_TEST_BINARY:-}" ]]; then
  ANTFLY_TEST_REQUIRE_LIGHTON_CUDNN=1 "$ANTFLY_FLORENCE_CUDA_TEST_BINARY"
fi
