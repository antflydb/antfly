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

"""Build the activation qualification image from shipped F32 operations."""

import argparse
from pathlib import Path

from make_cuda_vision_oracle import extract
from native_source_closure import expand_native_source


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prototype", type=Path, required=True)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    reference = args.reference.read_text()
    headers = [
        "__device__ __forceinline__ unsigned short antfly_f32_to_bf16(",
        "template<bool Weighted, bool Residual, bool Bf16, int ScaleStage>\n__device__ __forceinline__ void antfly_rms_norm_impl(",
        "__device__ __forceinline__ float antfly_rms_sum_tree_256_f32(float value, float* partial) {",
        "template <unsigned Op>\n__device__ __forceinline__ void antfly_rms_register_2560_f32(",
        'extern "C" __global__ void antfly_rms_norm_f32(',
        'extern "C" __global__ void antfly_f32_to_f16(',
        'extern "C" __global__ void antfly_add_scalar_f32(',
        'extern "C" __global__ void antfly_f32_to_bf16(',
        "__device__ __forceinline__ float antfly_decoder_activation_precise_f32(",
        'extern "C" __global__ void antfly_silu_multiply_f32(',
        'extern "C" __global__ void antfly_activation_multiply_fused_gate_up_f32(',
    ]
    functions = "\n\n".join(extract(reference, header) for header in headers)
    abi = expand_native_source(args.reference.parent.parent / "kernels/kernel_abi.cuh")
    args.output.write_text(
        abi + "\n" + expand_native_source(args.prototype) + "\n\n" + functions + "\n"
    )


if __name__ == "__main__":
    main()
