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

//! Fused AdamW update in F32 for CUDA (`adamw_f32`): each moment is two
//! rounded FMAs and the bias corrections use the optimizer state's precision.
//!
//! Tile codegen writes this source to `pkg/inference/src/ops/cuda/prototypes/adamw_f32.cu`;
//! `scripts/regen_cuda_standalone.py` builds `adamw_f32.ptx` (CUDA 13.0, compute_80).

pub const cuda_source =
    \\#include <cuda_runtime.h>
    \\
    \\namespace antfly_optimizer {
    \\// The FP32 fused optimizer forms each moment with two rounded FMAs.
    \\// Bias corrections use the same precision as the optimizer state.
    \\template<bool guarded>
    \\__device__ __forceinline__ void adamw(
    \\    float* weights, const float* gradients, float* means, float* variances,
    \\    unsigned count, float rate, float beta1, float beta2, float epsilon,
    \\    float decay, unsigned step, const float *clip
    \\) {
    \\    const float scale = guarded ? *clip : 1.0f;
    \\    // The entire grid must skip both moments and weights on rejection.
    \\    if (guarded && !(scale >= 0.f && scale <= 1.f)) return;
    \\    __shared__ float step_size, bias2_sqrt;
    \\    if (threadIdx.x == 0) {
    \\        step_size = rate / (1.0f - powf(beta1, float(step)));
    \\        bias2_sqrt = sqrtf(1.0f - powf(beta2, float(step)));
    \\    }
    \\    __syncthreads();
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= count) return;
    \\    const float g = gradients[i] * scale;
    \\    const float square = g * g;
    \\    const float mean = __fmaf_rn(beta1, means[i], __fmaf_rn(-beta1, g, g));
    \\    const float variance = __fmaf_rn(beta2, variances[i], __fmaf_rn(-beta2, square, square));
    \\    means[i] = mean;
    \\    variances[i] = variance;
    \\    const float denom = sqrtf(variance) / bias2_sqrt + epsilon;
    \\    float weight = weights[i];
    \\    if (decay != 0.0f) weight = __fmaf_rn(-rate * decay, weight, weight);
    \\    weights[i] = weight - (step_size * mean) / denom;
    \\}
    \\
    \\// Match the existing 512-thread, four-accumulator reduction, including
    \\// the scalar path for factors starting between float4 boundaries.
    \\__device__ __forceinline__ float warpSum(float v) {
    \\    for (unsigned shift=16; shift; shift>>=1)
    \\        v=__fadd_rn(v,__shfl_down_sync(0xffffffff,v,shift));
    \\    return v;
    \\}
    \\__device__ __forceinline__ float blockSum(float v) {
    \\    __shared__ float sums[16];
    \\    const unsigned lane=threadIdx.x;
    \\    v=warpSum(v);
    \\    if (!(lane%32)) sums[lane/32]=v;
    \\    __syncthreads();
    \\    return lane<32 ? warpSum(lane<16 ? sums[lane] : 0.f) : 0.f;
    \\}
    \\}
    \\extern "C" __global__ void antfly_segment_norm_chunks_f32_512(
    \\    float *out, const float *x, const unsigned *offsets) {
    \\    const unsigned id=blockIdx.x, base=blockIdx.y*65536u;
    \\    const unsigned size=offsets[id+1]-offsets[id];
    \\    if (base>=size) return;
    \\    x+=offsets[id]+base;
    \\    const unsigned n=min(65536u,size-base);
    \\    const bool packed=!(size%4) && !(reinterpret_cast<unsigned long long>(x)%16);
    \\    float sums[4]={};
    \\    for (unsigned t=0; t<n; t+=2048) {
    \\        #pragma unroll
    \\        for (unsigned k=0; k<4; ++k) {
    \\            const unsigned i=t+(packed ? threadIdx.x*4+k : threadIdx.x+k*512);
    \\            if (i<n) sums[k]=__fmaf_rn(x[i],x[i],sums[k]);
    \\        }
    \\    }
    \\    const float sum=antfly_optimizer::blockSum(((sums[0]+sums[1])+sums[2])+sums[3]);
    \\    if (!threadIdx.x) out[id*gridDim.y+blockIdx.y]=sum;
    \\}
    \\extern "C" __global__ void antfly_segment_norm_finish_f32_512(
    \\    float *out, const float *chunks, const unsigned *offsets, unsigned stride) {
    \\    const unsigned id=blockIdx.x, n=(offsets[id+1]-offsets[id]-1)/65536+1;
    \\    float sum=0;
    \\    for (unsigned i=threadIdx.x; i<n; i+=512) sum+=chunks[id*stride+i];
    \\    sum=antfly_optimizer::blockSum(sum);
    \\    if (!threadIdx.x) out[id]=__fsqrt_rn(sum);
    \\}
    \\// Ordered double accumulation preserves the host global clipping policy.
    \\// Negative scale rejects the whole update even if just the loss is invalid.
    \\struct AntflyClipReport {
    \\    double loss, norm;
    \\    float scale;
    \\    unsigned active_a, active_b, reserved;
    \\};
    \\extern "C" __global__ void antfly_global_norm_clipping_pairs_f64_ordered(
    \\    AntflyClipReport *out, const float *norms, unsigned n,
    \\    const float *losses, unsigned labels, double limit, double epsilon) {
    \\    double loss=0, squares=0;
    \\    unsigned active[2]={};
    \\    for (unsigned i=0; i<labels; ++i) loss+=losses[i];
    \\    for (unsigned i=0; i<n; ++i) {
    \\        const double v=norms[i];
    \\        squares+=v*v;
    \\        active[i%2]+=(v>0);
    \\    }
    \\    const double norm=sqrt(squares);
    \\    const float scale=isfinite(norm) && isfinite(loss)
    \\        ? float(fmin(1.,limit/(norm+epsilon))) : -1.f;
    \\    *out={loss/labels,norm,scale,active[0],active[1],0};
    \\}
    \\extern "C" __global__ void antfly_adamw_f32_fused_moments(
    \\    float *w, const float *g, float *m, float *v, unsigned n,
    \\    float lr, float b1, float b2, float eps, float decay, unsigned step) {
    \\    antfly_optimizer::adamw<false>(w,g,m,v,n,lr,b1,b2,eps,decay,step,nullptr);
    \\}
    \\extern "C" __global__ void antfly_adamw_f32_guarded_scale(
    \\    float *w, const float *g, float *m, float *v, unsigned n,
    \\    float lr, float b1, float b2, float eps, float decay, unsigned step, const float *scale) {
    \\    antfly_optimizer::adamw<true>(w,g,m,v,n,lr,b1,b2,eps,decay,step,scale);
    \\}
    \\
;
