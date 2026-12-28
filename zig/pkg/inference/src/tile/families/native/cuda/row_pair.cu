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

// native-program:entry antfly_linear_f16_rowpair_f32
#include <cuda_fp16.h>
// One warp reduces two rows. Shared by plain/bias/GELU and three-output
// projection entrypoints; static epilogue, no duplicated dot/reduction body.
template<bool Gelu>
__device__ void antfly_f16_rowpair_impl(float* out, const float* input,
    const __half* weight, const float* bias, unsigned inputs, unsigned outputs) {
    const unsigned lane = threadIdx.x % 32;
    const unsigned row = blockIdx.x * 8 + (threadIdx.x / 32) * 2;
    float a = 0, b = 0;
    if ((inputs & 7) == 0 && ((reinterpret_cast<size_t>(input) | reinterpret_cast<size_t>(weight)) & 15) == 0) {
        // Eight columns a lane from one 16-byte weight load per row; the
        // even and odd columns keep separate accumulators as below.
        float a1 = 0, b1 = 0;
        for (unsigned c = lane * 8; c < inputs; c += 256) {
            const float4 x0 = *reinterpret_cast<const float4*>(input + c);
            const float4 x1 = *reinterpret_cast<const float4*>(input + c + 4);
            const float2 f0 = __half22float2(__floats2half2_rn(x0.x, x0.y)), f1 = __half22float2(__floats2half2_rn(x0.z, x0.w));
            const float2 f2 = __half22float2(__floats2half2_rn(x1.x, x1.y)), f3 = __half22float2(__floats2half2_rn(x1.z, x1.w));
            if (row < outputs) {
                const uint4 raw = *reinterpret_cast<const uint4*>(weight + size_t(row) * inputs + c);
                const __half2* w = reinterpret_cast<const __half2*>(&raw);
                const float2 w0 = __half22float2(w[0]), w1 = __half22float2(w[1]), w2 = __half22float2(w[2]), w3 = __half22float2(w[3]);
                a = fmaf(f0.x, w0.x, a); a1 = fmaf(f0.y, w0.y, a1);
                a = fmaf(f1.x, w1.x, a); a1 = fmaf(f1.y, w1.y, a1);
                a = fmaf(f2.x, w2.x, a); a1 = fmaf(f2.y, w2.y, a1);
                a = fmaf(f3.x, w3.x, a); a1 = fmaf(f3.y, w3.y, a1);
            }
            if (row + 1 < outputs) {
                const uint4 raw = *reinterpret_cast<const uint4*>(weight + size_t(row + 1) * inputs + c);
                const __half2* w = reinterpret_cast<const __half2*>(&raw);
                const float2 w0 = __half22float2(w[0]), w1 = __half22float2(w[1]), w2 = __half22float2(w[2]), w3 = __half22float2(w[3]);
                b = fmaf(f0.x, w0.x, b); b1 = fmaf(f0.y, w0.y, b1);
                b = fmaf(f1.x, w1.x, b); b1 = fmaf(f1.y, w1.y, b1);
                b = fmaf(f2.x, w2.x, b); b1 = fmaf(f2.y, w2.y, b1);
                b = fmaf(f3.x, w3.x, b); b1 = fmaf(f3.y, w3.y, b1);
            }
        }
        a += a1; b += b1;
    } else if ((inputs & 1) == 0) {
        float a1 = 0, b1 = 0;
        for (unsigned c = lane * 2; c < inputs; c += 64) {
            const float x = __half2float(__float2half_rn(input[c]));
            const float y = __half2float(__float2half_rn(input[c + 1]));
            if (row < outputs) {
                const float2 w = __half22float2(*reinterpret_cast<const __half2*>(weight + size_t(row) * inputs + c));
                a = fmaf(x, w.x, a); a1 = fmaf(y, w.y, a1);
            }
            if (row + 1 < outputs) {
                const float2 w = __half22float2(*reinterpret_cast<const __half2*>(weight + size_t(row + 1) * inputs + c));
                b = fmaf(x, w.x, b); b1 = fmaf(y, w.y, b1);
            }
        }
        a += a1; b += b1;
    } else {
        for (unsigned c = lane; c < inputs; c += 32) {
            const float x = __half2float(__float2half_rn(input[c]));
            if (row < outputs) a = fmaf(x, __half2float(weight[size_t(row) * inputs + c]), a);
            if (row + 1 < outputs) b = fmaf(x, __half2float(weight[size_t(row + 1) * inputs + c]), b);
        }
    }
    for (unsigned offset = 16; offset; offset >>= 1) {
        a += __shfl_down_sync(0xffffffff, a, offset);
        b += __shfl_down_sync(0xffffffff, b, offset);
    }
    if (lane == 0) {
        if (row < outputs) {
            const float x = a + (bias ? bias[row] : 0);
            out[row] = Gelu ? antfly_decoder_activation_precise_f32(x, 0u) : x;
        }
        if (row + 1 < outputs) {
            const float x = b + (bias ? bias[row + 1] : 0);
            out[row + 1] = Gelu ? antfly_decoder_activation_precise_f32(x, 0u) : x;
        }
    }
}
extern "C" __global__ void antfly_linear_f16_rowpair_f32(float* dst,
    const float* input, const __half* weight, const float* bias, unsigned inputs, unsigned outputs) {
    antfly_f16_rowpair_impl<false>(dst, input, weight, bias, inputs, outputs);
}
// native-program:entry antfly_linear_f16_rowpair_gelu_f32
extern "C" __global__ void antfly_linear_f16_rowpair_gelu_f32(float* dst,
    const float* input, const __half* weight, const float* bias, unsigned inputs, unsigned outputs) {
    antfly_f16_rowpair_impl<true>(dst, input, weight, bias, inputs, outputs);
}
// native-program:entry antfly_linear_f16_rowpair_qkv_f32
extern "C" __global__ void antfly_linear_f16_rowpair_qkv_f32(float* q, float* k, float* v,
    const float* input, const __half* qw, const __half* kw, const __half* vw,
    const float* qb, const float* kb, const float* vb, unsigned inputs, unsigned q_outputs, unsigned kv_outputs) {
    float* out = blockIdx.y == 0 ? q : (blockIdx.y == 1 ? k : v);
    const __half* weight = blockIdx.y == 0 ? qw : (blockIdx.y == 1 ? kw : vw);
    const float* bias = blockIdx.y == 0 ? qb : (blockIdx.y == 1 ? kb : vb);
    const unsigned outputs = blockIdx.y == 0 ? q_outputs : kv_outputs;
    antfly_f16_rowpair_impl<false>(out, input, weight, bias, inputs, outputs);
}
// native-program:entry antfly_linear_f32_rowpair_f32
// The F32-weight form of the same schedule: one warp reduces two rows, each
// lane accumulating four lane-strided columns from 16-byte loads (scalar when
// the width or an address is not 16-byte aligned), folded x+y and z+w, then
// the same shuffle tree and epilogue. No activation rounding.
template<bool Gelu>
__device__ void antfly_f32_rowpair_impl(float* out, const float* input,
    const float* weight, const float* bias, unsigned inputs, unsigned outputs) {
    const unsigned lane = threadIdx.x % 32;
    const unsigned row = blockIdx.x * 8 + (threadIdx.x / 32) * 2;
    float a = 0, b = 0;
    if ((inputs & 3) == 0 && ((reinterpret_cast<size_t>(input) | reinterpret_cast<size_t>(weight)) & 15) == 0) {
        float4 av = make_float4(0, 0, 0, 0), bv = make_float4(0, 0, 0, 0);
        for (unsigned c = lane * 4; c < inputs; c += 128) {
            const float4 x = *reinterpret_cast<const float4*>(input + c);
            if (row < outputs) {
                const float4 w = *reinterpret_cast<const float4*>(weight + size_t(row) * inputs + c);
                av.x = fmaf(x.x, w.x, av.x); av.y = fmaf(x.y, w.y, av.y);
                av.z = fmaf(x.z, w.z, av.z); av.w = fmaf(x.w, w.w, av.w);
            }
            if (row + 1 < outputs) {
                const float4 w = *reinterpret_cast<const float4*>(weight + size_t(row + 1) * inputs + c);
                bv.x = fmaf(x.x, w.x, bv.x); bv.y = fmaf(x.y, w.y, bv.y);
                bv.z = fmaf(x.z, w.z, bv.z); bv.w = fmaf(x.w, w.w, bv.w);
            }
        }
        a = (av.x + av.y) + (av.z + av.w);
        b = (bv.x + bv.y) + (bv.z + bv.w);
    } else {
        for (unsigned c = lane; c < inputs; c += 32) {
            const float x = input[c];
            if (row < outputs) a = fmaf(x, weight[size_t(row) * inputs + c], a);
            if (row + 1 < outputs) b = fmaf(x, weight[size_t(row + 1) * inputs + c], b);
        }
    }
    for (unsigned offset = 16; offset; offset >>= 1) {
        a += __shfl_down_sync(0xffffffff, a, offset);
        b += __shfl_down_sync(0xffffffff, b, offset);
    }
    if (lane == 0) {
        if (row < outputs) {
            const float x = a + (bias ? bias[row] : 0);
            out[row] = Gelu ? antfly_decoder_activation_precise_f32(x, 0u) : x;
        }
        if (row + 1 < outputs) {
            const float x = b + (bias ? bias[row + 1] : 0);
            out[row + 1] = Gelu ? antfly_decoder_activation_precise_f32(x, 0u) : x;
        }
    }
}
extern "C" __global__ void antfly_linear_f32_rowpair_f32(float* dst,
    const float* input, const float* weight, const float* bias, unsigned inputs, unsigned outputs) {
    antfly_f32_rowpair_impl<false>(dst, input, weight, bias, inputs, outputs);
}
// native-program:entry antfly_linear_f32_rowpair_gelu_f32
extern "C" __global__ void antfly_linear_f32_rowpair_gelu_f32(float* dst,
    const float* input, const float* weight, const float* bias, unsigned inputs, unsigned outputs) {
    antfly_f32_rowpair_impl<true>(dst, input, weight, bias, inputs, outputs);
}
// native-program:entry antfly_add_bias_gelu_rows_f32
extern "C" __global__ void antfly_add_bias_gelu_rows_f32(float* dst,
    const float* bias, unsigned rows, unsigned outputs) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < rows * outputs) dst[i] = antfly_decoder_activation_precise_f32(dst[i] + bias[i % outputs], 0u);
}
