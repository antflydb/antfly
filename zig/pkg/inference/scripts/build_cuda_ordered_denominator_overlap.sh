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
inference_dir=$(cd "$(dirname "$0")/.." && pwd)
output_dir=${1:-"$inference_dir/.zig-cache/ordered-denominator-overlap"}
mkdir -p "$output_dir"
output_dir=$(cd "$output_dir" && pwd)
source_dir="$output_dir/source"
# The copy mirrors zig/ so the generated sources' relative template includes resolve.
zig_dir=$(cd "$inference_dir/../.." && pwd)
for path in lib/tile/src/templates/{cuda_gqa_score_prework_f32,cuda_attention_scalar_phases}.cuh \
            pkg/inference/src/ops/cuda/generated/attention_decode_score_prework_hd{256,512}.cu; do
    mkdir -p "$source_dir/$(dirname "$path")"
    cp "$zig_dir/$path" "$source_dir/$path"
done
(cd "$source_dir" && patch -F 0 -p1 < "$inference_dir/scripts/gemma4/qualification/a4b-cuda-decode-denominator-overlap.patch")
for width in 256 512; do
    "${NVCC:-nvcc}" -O3 -cubin -arch=sm_121 \
        "$source_dir/pkg/inference/src/ops/cuda/generated/attention_decode_score_prework_hd$width.cu" \
        -o "$output_dir/overlap-$width.cubin"
done

# To substitute the diagnostic in a fresh CLI request, set LD_PRELOAD to this
# library and ANTFLY_QUALIFICATION_OVERLAP_DIR to the absolute cubin directory.
nvcc_exe=$(command -v "${NVCC:-nvcc}")
cuda_dir=$(cd "$(dirname "$(readlink -f "$nvcc_exe")")/.." && pwd)
"${CC:-cc}" -shared -fPIC -O2 -I"$cuda_dir/include" \
    "$inference_dir/scripts/gemma4/qualification/a4b-cuda-decode-denominator-launch.c" \
    -ldl -o "$output_dir/libordered_denominator_probe.so"
