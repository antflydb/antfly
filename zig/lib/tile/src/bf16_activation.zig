// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! BF16 activation publication for the CUDA `activation_bf16` image
//! (`activation.bf16_publication`): the round-to-nearest-even F32-to-BF16
//! conversion its regions share, the SiLU product of a packed gate/up row,
//! the SiLU product of BF16 gate and up projections, and the BF16 projection
//! plus F32 residual.
//!
//! Tile codegen writes one region per entry into
//! `pkg/inference/src/ops/cuda/prototypes/bf16_activation_programs.cu`,
//! next to the `normalization.heads`, `statistics.register_softmax`,
//! `projection.gated` and `normalization.narrow` regions of the same image;
//! `scripts/regen_cuda_standalone.py` builds `bf16_activation.ptx` from it
//! (CUDA 13.0, compute_80).

/// One region per entry, in file order.
pub const cuda_source =
    \\// native-program:entry antfly_activation_round_bf16
    \\__device__ __forceinline__ unsigned short antfly_activation_round_bf16(float x) {
    \\    unsigned bits=__float_as_uint(x);
    \\    return (unsigned short)((bits+0x7fffu+((bits>>16)&1u))>>16);
    \\}
    \\// native-program:entry antfly_packed_silu_product_f32_bf16
    \\extern "C" __global__ void antfly_packed_silu_product_f32_bf16(
    \\    unsigned short* out,const float* joined,unsigned rows,unsigned dim) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;if(i>=rows*dim)return;
    \\    const unsigned row=i/dim,col=i%dim;
    \\    const float g=joined[row*(2*dim)+col];
    \\    const float value=(g/(1.f+expf(-g)))*joined[row*(2*dim)+dim+col];
    \\    out[i]=antfly_activation_round_bf16(value);
    \\}
    \\// native-program:entry antfly_silu_product_bf16
    \\// Experimental BF16 projection policy: consume compact projection outputs
    \\// directly rather than widening gate/up only to narrow their product again.
    \\extern "C" __global__ void antfly_silu_product_bf16(
    \\    unsigned short* out,const unsigned short* gate,const unsigned short* up,unsigned count) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;if(i>=count)return;
    \\    const float g=__uint_as_float((unsigned)gate[i]<<16);
    \\    const float u=__uint_as_float((unsigned)up[i]<<16);
    \\    out[i]=antfly_activation_round_bf16((g/(1.f+expf(-g)))*u);
    \\}
    \\// native-program:entry antfly_bf16_residual_add_f32
    \\extern "C" __global__ void antfly_bf16_residual_add_f32(
    \\    float* out,const unsigned short* projected,const float* residual,unsigned count) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;if(i>=count)return;
    \\    out[i]=__uint_as_float((unsigned)projected[i]<<16)+residual[i];
    \\}
    \\
;
