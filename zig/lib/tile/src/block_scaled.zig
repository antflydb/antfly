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

//! Block-scaled weight formats and the capped SwiGLU epilogue, for Metal and
//! CUDA.
//!
//! - NVFP4: E2M1 values (sign bit 3, magnitudes 0, 0.5, 1, 1.5, 2, 3, 4, 6),
//!   two per byte, one E4M3 scale per 16 values and one F32 outer scale per
//!   expert (`amax / denominator`).
//! - MXFP8: E4M3 values, one E8M0 scale (a power of two) per 32 values.
//!
//! E4M3 is 1-4-3 with bias 7, no infinities and NaN at magnitude 127; E8M0
//! is a biased exponent with NaN at 255 and 2^-127 at 0. The decoders give
//! the same bits on both backends.
//!
//! The capped SwiGLU of a gate/up pair is
//! `((cap_g tanh(g / cap_g)) * sigmoid(g)) * (cap_u tanh(u / cap_u))`,
//! associated in that order. Metal evaluates `tanh` and `exp` precisely;
//! CUDA uses the PTX approximations (`tanh.approx`, `ex2.approx`,
//! `rcp.approx`) after a correctly rounded division, so the two differ in
//! the last bits and each matches its own qualified reference.
//!
//! The Metal expert projection family and the CUDA format headers
//! (`block_scaled_formats.cuh`, `quantize_bf16_nvfp4.cuh`,
//! `quantize_bf16_mxfp8.cuh`, `routed_swiglu.cuh`) are generated from here.

const std = @import("std");
const head_norm = @import("head_norm.zig");

pub const Lang = head_norm.Lang;

fn tokens(comptime lang: Lang, comptime text: []const u8) []const u8 {
    comptime {
        @setEvalBranchQuota(200_000);
        const pairs = if (lang == .metal) .{
            .{ "$BITS_TO_FLOAT(", "as_type<float>(" },
        } else .{
            .{ "$BITS_TO_FLOAT(", "__uint_as_float(" },
        };
        var out: []const u8 = text;
        for (pairs) |pair| {
            var next: []const u8 = "";
            var rest = out;
            while (std.mem.indexOf(u8, rest, pair[0])) |at| {
                next = next ++ rest[0..at] ++ pair[1];
                rest = rest[at + pair[0].len ..];
            }
            out = next ++ rest;
        }
        return head_norm.dialect(lang, out);
    }
}

/// The E2M1, E4M3 and E8M0 decoders, named `<prefix>e2m1` and so on, so a
/// source that cannot share another's definitions renders its own copy of
/// the same formulas.
pub fn decoders(comptime lang: Lang, comptime prefix: []const u8) []const u8 {
    comptime {
        const text = tokens(lang,
            \\// E2M1 as an exact float.
            \\$QUAL float antfly_decode_e2m1(unsigned code) {
            \\    constexpr float magnitude[8] = {0.0f, 0.5f, 1.0f, 1.5f, 2.0f, 3.0f, 4.0f, 6.0f};
            \\    const float value = magnitude[code & 7u];
            \\    return (code & 8u) == 0 ? value : -value;
            \\}
            \\
            \\// E2M1 doubled, as an exact integer, for integer block dot products.
            \\$QUAL int antfly_decode_e2m1_twice(unsigned code) {
            \\    const unsigned mag = code & 7u;
            \\    const int value = mag < 4u ? (int)mag : (2 + (int)(mag & 1u)) << ((mag >> 1) - 1);
            \\    return code & 8u ? -value : value;
            \\}
            \\
            \\$QUAL float antfly_decode_e4m3(unsigned code) {
            \\    const unsigned mag = code & 127u;
            \\    const unsigned exp = mag >> 3;
            \\    const unsigned fraction = mag & 7u;
            \\    if (mag == 127u) return $BITS_TO_FLOAT(0x7fc00000u);
            \\    const float value = exp == 0u
            \\        ? (float)fraction * (1.0f / 512.0f)
            \\        : $BITS_TO_FLOAT(((exp + 120u) << 23) | (fraction << 20));
            \\    return code & 128u ? -value : value;
            \\}
            \\
            \\$QUAL float antfly_decode_e8m0(unsigned exponent) {
            \\    if (exponent == 255u) return $BITS_TO_FLOAT(0x7fc00000u);
            \\    return $BITS_TO_FLOAT(exponent == 0u ? 0x00400000u : exponent << 23);
            \\}
            \\
        );
        var out: []const u8 = "";
        var rest: []const u8 = text;
        while (std.mem.indexOf(u8, rest, "antfly_decode_")) |at| {
            out = out ++ rest[0..at] ++ prefix;
            rest = rest[at + "antfly_decode_".len ..];
        }
        return out ++ rest;
    }
}

/// Format decoders and the capped SwiGLU over the dialect's own `tanh` and
/// sigmoid.
pub fn fragments(comptime lang: Lang) []const u8 {
    const math = if (lang == .metal)
        \\inline float antfly_softcap(float x, float cap) { return cap * precise::tanh(x / cap); }
        \\inline float antfly_sigmoid(float x) { return 1.0f / (1.0f + precise::exp(-x)); }
        \\
    else
        \\__device__ __forceinline__ float antfly_sigmoid(float x) {
        \\    float result;
        \\    asm("{ .reg .f32 t; mul.rn.f32 t, %1, 0fBFB8AA3B; "
        \\        "ex2.approx.ftz.f32 t, t; add.rn.f32 t, t, 0f3F800000; "
        \\        "rcp.approx.ftz.f32 %0, t; }" : "=f"(result) : "f"(x));
        \\    return result;
        \\}
        \\
        \\__device__ __forceinline__ float antfly_softcap(float x, float cap) {
        \\    const float scaled = __fdiv_rn(x, cap);
        \\    float value;
        \\    asm("tanh.approx.f32 %0, %1;" : "=f"(value) : "f"(scaled));
        \\    return cap * value;
        \\}
        \\
    ;
    return decoders(lang, "antfly_decode_") ++ math ++ tokens(lang,
        \\$QUAL float antfly_capped_swiglu(float gate, float up, float gate_cap, float up_cap) {
        \\    return (antfly_softcap(gate, gate_cap) * antfly_sigmoid(gate)) * antfly_softcap(up, up_cap);
        \\}
        \\
    );
}

/// `ops/cuda/kernels/block_scaled_formats.cuh`.
pub const cuda_formats_header = "#pragma once\n\n" ++ fragments(.cuda);

/// `ops/cuda/kernels/quantize_bf16_nvfp4.cuh`: activation quantization to NVFP4.
pub const cuda_nvfp4_header =
    \\#pragma once
    \\
    \\#include <cuda_bf16.h>
    \\#include <cuda_fp4.h>
    \\#include <cuda_fp8.h>
    \\#include <float.h>
    \\#include <math.h>
    \\#include <stdint.h>
    \\#include "row_program.cuh"
    \\#include "block_scaled_formats.cuh"
    \\
    \\namespace antfly_nvfp4 {
    \\
    \\__device__ inline float e4m3(uint32_t code) { return antfly_decode_e4m3(code); }
    \\
    \\// E2M1 values are exact multiples of one half. Sum each 16-element inner
    \\// product as integers before applying the two block scales and the factor 1/4.
    \\__device__ inline int e2m1_twice(uint32_t code) { return antfly_decode_e2m1_twice(code); }
    \\
    \\__device__ inline uint8_t encode_e2m1(float x) {
    \\    const float v = fabsf(x);
    \\    const unsigned mag = (v > 0.25f) + (v >= 0.75f) + (v > 1.25f) +
    \\        (v >= 1.75f) + (v > 2.5f) + (v >= 3.5f) + (v > 5.0f);
    \\    return (uint8_t)(mag | ((__float_as_uint(x) >> 28) & 8u));
    \\}
    \\
    \\template<bool Native, unsigned Elements = 16>
    \\__device__ inline float quantize_e2m1_candidate(
    \\    uint8_t* packed, const float* input, float inverse, float scale, float outer
    \\) {
    \\    float errors[Elements];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < Elements; i += 2u) {
    \\        const float left = input[i] * inverse;
    \\        const float right = input[i + 1] * inverse;
    \\        float2 decoded;
    \\        if constexpr (Native) {
    \\            // The software encoder maps a NaN to zero with its original sign.
    \\            const float x = isnan(left) ? copysignf(0.0f, left) : left;
    \\            const float y = isnan(right) ? copysignf(0.0f, right) : right;
    \\            const uint8_t code = __nv_cvt_float2_to_fp4x2(make_float2(x, y), __NV_E2M1, cudaRoundNearest);
    \\            packed[i / 2] = code;
    \\            decoded = __half22float2(static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(code, __NV_E2M1)));
    \\        } else {
    \\            const uint8_t x = encode_e2m1(left);
    \\            const uint8_t y = encode_e2m1(right);
    \\            packed[i / 2] = x | (y << 4);
    \\            decoded = make_float2((float)e2m1_twice(x) * 0.5f, (float)e2m1_twice(y) * 0.5f);
    \\        }
    \\        errors[i] = fabsf((decoded.x * scale) * outer - input[i]);
    \\        errors[i + 1] = fabsf((decoded.y * scale) * outer - input[i + 1]);
    \\    }
    \\    #pragma unroll
    \\    for (unsigned stride = 1; stride < Elements; stride <<= 1) {
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < Elements; i += stride * 2u) errors[i] += errors[i + stride];
    \\    }
    \\    return errors[0];
    \\}
    \\
    \\template<bool Native>
    \\__device__ inline uint8_t e2m1_block(uint8_t* packed, const __nv_bfloat16* source, float amax) {
    \\    float input[16];
    \\    float block_max = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 16u; ++i) {
    \\        input[i] = __bfloat162float(source[i]);
    \\        block_max = fmaxf(block_max, fabsf(input[i]));
    \\    }
    \\    const float encoder = fminf(__fdiv_rn(1536.0f, amax), FLT_MAX);
    \\    const float decoder = __frcp_rn(encoder);
    \\    const float outer = amax * (1.0f / 1536.0f);
    \\    const uint8_t code6 = __nv_cvt_float_to_fp8(fminf(block_max * (encoder * (1.0f / 6.0f)), 448.0f), __NV_SATFINITE, __NV_E4M3);
    \\    const uint8_t code4 = __nv_cvt_float_to_fp8(fminf(block_max * (encoder * 0.25f), 448.0f), __NV_SATFINITE, __NV_E4M3);
    \\    const float scale6 = e4m3(code6);
    \\    const float scale4 = e4m3(code4);
    \\    uint8_t values6[8], values4[8];
    \\    const float error6 = quantize_e2m1_candidate<Native>(values6, input, fminf(__frcp_rn(scale6 * decoder), FLT_MAX), scale6, outer);
    \\    const float error4 = quantize_e2m1_candidate<Native>(values4, input, fminf(__frcp_rn(scale4 * decoder), FLT_MAX), scale4, outer);
    \\    const bool choose4 = error4 < error6;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 8u; ++i)
    \\        packed[i] = choose4 ? values4[i] : values6[i];
    \\    return choose4 ? code4 : code6;
    \\}
    \\
    \\template<bool Native>
    \\__device__ inline void quantize_nvfp4_rows(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    \\    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    \\    uint32_t width, uint32_t repeat, uint32_t expert_count,
    \\    // A fixed per-expert checkpoint scale (ModelOpt NVFP4 exports ship this
    \\    // as the projection's `input_scale`) in place of the row's own peak
    \\    // magnitude. e2m1_block's `amax` and the final outer scale both already
    \\    // divide by 1536 at the point they would otherwise multiply by the
    \\    // dynamic `maximum`, so scaling the calibrated value up by 1536 here
    \\    // reuses every line below unchanged.
    \\    const float* calibrated_scale = nullptr
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned tid = threadIdx.x;
    \\    const __nv_bfloat16* source = input + (size_t)(row / repeat) * width;
    \\    float maximum;
    \\    if (calibrated_scale != nullptr) {
    \\        const uint32_t calibrated_expert = ids[row];
    \\        maximum = calibrated_expert < expert_count ? calibrated_scale[calibrated_expert] * 1536.0f : 0.0f;
    \\    } else {
    \\        __shared__ float warp_maxima[8];
    \\        const unsigned lane = tid % 32;
    \\        maximum = 0.0f;
    \\        for (unsigned i = tid; i < width; i += blockDim.x)
    \\            maximum = fmaxf(maximum, fabsf(__bfloat162float(source[i])));
    \\        maximum = antfly_row_warp_max(maximum);
    \\        if (lane == 0) warp_maxima[tid / 32] = maximum;
    \\        __syncthreads();
    \\        maximum = antfly_row_warp_max(lane < blockDim.x / 32 ? warp_maxima[lane] : 0.0f);
    \\        maximum = __shfl_sync(0xffffffffu, maximum, 0);
    \\    }
    \\    const unsigned group_count = width / 16u;
    \\    for (unsigned group = tid; group < group_count; group += blockDim.x) {
    \\        uint8_t* dst = values + (size_t)row * (width / 2u) + group * 8u;
    \\        scales[(size_t)row * group_count + group] = e2m1_block<Native>(dst, source + group * 16u, maximum);
    \\    }
    \\    if (tid == 0) {
    \\        const uint32_t expert = ids[row];
    \\        outer[row] = expert < expert_count ? (maximum * weight_amax[expert]) * __frcp_rn(1536.0f * *weight_denominator) : 0.0f;
    \\    }
    \\}
    \\
    \\} // namespace antfly_nvfp4
    \\
;

/// `ops/cuda/kernels/quantize_bf16_mxfp8.cuh`: activation quantization to MXFP8.
pub const cuda_mxfp8_header =
    \\#pragma once
    \\
    \\#include <stdint.h>
    \\#include "block_scaled_formats.cuh"
    \\
    \\namespace antfly_mxfp8 {
    \\
    \\__device__ inline float e8m0(uint32_t exponent) { return antfly_decode_e8m0(exponent); }
    \\
    \\__device__ inline unsigned block_exponent(float maximum) {
    \\    const float raw = maximum * (1.0f / 448.0f);
    \\    const unsigned rounded = ((__float_as_uint(raw) + 0x007fffffu) & 0x7f800000u) >> 23;
    \\    return raw <= 0x1p-127f ? 0u : min(rounded, 254u);
    \\}
    \\
    \\__device__ inline float inverse_scale(unsigned exponent) {
    \\    return exponent == 0u ? 0x1p127f : __frcp_rn(e8m0(exponent));
    \\}
    \\
    \\} // namespace antfly_mxfp8
    \\
;

/// `ops/cuda/kernels/routed_swiglu.cuh`: the weighted capped SwiGLU and its
/// input adjoint.
pub const cuda_swiglu_header =
    \\#pragma once
    \\
    \\#include <cuda_bf16.h>
    \\#include <math.h>
    \\#include "block_scaled_formats.cuh"
    \\
    \\namespace antfly_routed_swiglu {
    \\
    \\__device__ inline float sigmoid(float x) { return antfly_sigmoid(x); }
    \\
    \\__device__ inline float softcap(float x, float cap) { return antfly_softcap(x, cap); }
    \\
    \\__device__ inline __nv_bfloat16 weighted(__nv_bfloat16 gate_word, __nv_bfloat16 up_word,
    \\                                        float route_weight, float gate_cap, float up_cap) {
    \\    const float gate = __bfloat162float(gate_word);
    \\    const float up = __bfloat162float(up_word);
    \\    const float value = antfly_capped_swiglu(gate, up, gate_cap, up_cap) * route_weight;
    \\    return __float2bfloat16_rn(value);
    \\}
    \\
    \\template<bool fused_gate_derivative = false>
    \\__device__ inline float2 input_adjoint(float gate, float up, float grad, float gate_cap, float up_cap) {
    \\    const float g = tanhf(gate / gate_cap);
    \\    const float u = tanhf(up / up_cap);
    \\    const float s = sigmoid(gate);
    \\    const float gate_value = gate_cap * g;
    \\    if constexpr (fused_gate_derivative) {
    \\        const float gate_sigmoid = gate_value * s;
    \\        const float d_gate = __fmaf_rn(s, __fmaf_rn(-g, g, 1.0f), (1.0f - s) * gate_sigmoid);
    \\        return make_float2(grad * (up_cap * u) * d_gate, grad * gate_sigmoid * __fmaf_rn(-u, u, 1.0f));
    \\    }
    \\    return make_float2(
    \\        grad * (up_cap * u) * (s * (1.0f - g * g) + gate_value * s * (1.0f - s)),
    \\        grad * (gate_value * s) * (1.0f - u * u)
    \\    );
    \\}
    \\
    \\} // namespace antfly_routed_swiglu
    \\
;

/// `ops/cuda/kernels/routed_block_scaled_dot.cuh`: the routed block-scaled
/// (NVFP4 or MXFP8) dot of a quantized activation row against a quantized
/// weight row -- one warp per output column, group-strided across lanes --
/// and its two `extern "C"` entries. Relocated verbatim (arithmetic and
/// instruction order unchanged) from the hand-written
/// `prototypes/routed_block_scaled_projection.cu`; the quantize, route,
/// activation, combine and training/VJP entries in that file are unrelated
/// mechanisms and stay there.
pub const cuda_routed_dot_header =
    \\#pragma once
    \\
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\#include "quantize_bf16_nvfp4.cuh"
    \\#include "quantize_bf16_mxfp8.cuh"
    \\
    \\namespace {
    \\
    \\using antfly_nvfp4::e4m3;
    \\using antfly_nvfp4::e2m1_twice;
    \\
    \\using antfly_mxfp8::e8m0;
    \\
    \\template <bool FP4>
    \\__device__ void project(
    \\    __nv_bfloat16* output,
    \\    const uint8_t* act,
    \\    const uint8_t* act_scales,
    \\    const uint8_t* weights,
    \\    const uint8_t* weight_scales,
    \\    const uint32_t* experts,
    \\    const float* outer_scale,
    \\    uint32_t k,
    \\    uint32_t n,
    \\    uint32_t expert_count
    \\) {
    \\    constexpr unsigned block_values = FP4 ? 16 : 32;
    \\    const unsigned lane = threadIdx.x & 31u;
    \\    const unsigned column = blockIdx.x * (blockDim.x / 32u) + threadIdx.x / 32u;
    \\    if (column >= n) return;
    \\    const unsigned row = blockIdx.y;
    \\    const unsigned expert = experts[row];
    \\    if (expert >= expert_count) {
    \\        if (lane == 0) output[(size_t)row * n + column] = __float2bfloat16_rn(0);
    \\        return;
    \\    }
    \\
    \\    const size_t packed_k = FP4 ? k / 2 : k;
    \\    const unsigned group_count = k / block_values;
    \\    const size_t weight_row = (size_t)expert * n + column;
    \\    const uint8_t* a = act + (size_t)row * packed_k;
    \\    const uint8_t* w = weights + weight_row * packed_k;
    \\    const uint8_t* sa = act_scales + (size_t)row * group_count;
    \\    const uint8_t* sw = weight_scales + weight_row * group_count;
    \\    float sum = 0.0f;
    \\    for (unsigned group = lane; group < group_count; group += 32u) {
    \\        if (FP4) {
    \\            int dot = 0;
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 8u; ++j) {
    \\                const uint32_t ai = a[group * 8u + j];
    \\                const uint32_t wi = w[group * 8u + j];
    \\                dot += e2m1_twice(ai) * e2m1_twice(wi);
    \\                dot += e2m1_twice(ai >> 4) * e2m1_twice(wi >> 4);
    \\            }
    \\            const float scale = e4m3(sa[group]) * e4m3(sw[group]);
    \\            sum = __fmaf_rn((float)dot * 0.25f, scale, sum);
    \\        } else {
    \\            const float input_scale = e8m0(sa[group]);
    \\            const float weight_scale = e8m0(sw[group]);
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 32u; ++j) {
    \\                const unsigned index = group * 32u + j;
    \\                const float av = __bfloat162float(__float2bfloat16_rn(e4m3(a[index]) * input_scale));
    \\                const float wv = __bfloat162float(__float2bfloat16_rn(e4m3(w[index]) * weight_scale));
    \\                sum = __fmaf_rn(av, wv, sum);
    \\            }
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (int stride = 16; stride > 0; stride >>= 1)
    \\        sum += __shfl_down_sync(0xffffffffu, sum, stride);
    \\    if (lane == 0) {
    \\        if (FP4) sum *= outer_scale[row];
    \\        output[(size_t)row * n + column] = __float2bfloat16_rn(sum);
    \\    }
    \\}
    \\
    \\} // namespace
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_projection_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as,
    \\    const uint8_t* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t expert_count
    \\) {
    \\    project<true>(out, a, as, w, ws, ids, scale, k, n, expert_count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_projection_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as,
    \\    const uint8_t* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t expert_count
    \\) {
    \\    project<false>(out, a, as, w, ws, ids, scale, k, n, expert_count);
    \\}
    \\
;

/// `ops/cuda/kernels/routed_block_scaled_route.cuh`: the biased-sigmoid
/// top-k router (a warp-per-row fast path for 128 experts, plus a scalar
/// fallback for other expert counts) and its `extern "C"` entry. Relocated
/// verbatim from `prototypes/routed_block_scaled_projection.cu`; the
/// quantize, activation, combine and training/VJP entries in that file are
/// unrelated mechanisms and stay there.
pub const cuda_route_header =
    \\#pragma once
    \\
    \\#include <math.h>
    \\#include <stdint.h>
    \\#include "row_program.cuh"
    \\
    \\namespace {
    \\
    \\__device__ float stable_log_sigmoid(float x) {
    \\    return fminf(x, 0.0f) - log1pf(expf(-fabsf(x)));
    \\}
    \\
    \\__device__ void normalize_selected_routes(float* weights, float (&selected)[8], unsigned topk, float maximum, float route_scale) {
    \\    float sum = 0.0f;
    \\    for (unsigned k = 0; k < topk; ++k) {
    \\        selected[k] = expf(selected[k] - maximum);
    \\        sum += selected[k];
    \\    }
    \\    for (unsigned k = 0; k < topk; ++k) weights[k] = (selected[k] / sum) * route_scale;
    \\}
    \\
    \\__device__ void route_warp_128(uint32_t* ids, float* weights, const float* logits, const float* bias, unsigned topk, float route_scale) {
    \\    const unsigned lane = threadIdx.x;
    \\    unsigned long long keys[4];
    \\    #pragma unroll
    \\    for (unsigned tile = 0; tile < 4; ++tile) {
    \\        const unsigned expert = tile * 32 + lane;
    \\        const float score = __frcp_rn(1.0f + expf(-logits[expert])) + bias[expert];
    \\        const unsigned bits = score == 0.0f ? 0 : __float_as_uint(score);
    \\        const unsigned ordered = bits >> 31 ? ~bits : bits ^ 0x80000000u;
    \\        // The scalar scan never selects NaN or -infinity and resolves ties
    \\        // by advancing in expert order. Keep both rules in the key.
    \\        keys[tile] = score > -INFINITY ? ((unsigned long long)ordered << 32) | ~expert : 0;
    \\    }
    \\
    \\    unsigned selected_expert = 0;
    \\    for (unsigned k = 0; k < topk; ++k) {
    \\        auto best = max(max(keys[0], keys[1]), max(keys[2], keys[3]));
    \\        #pragma unroll
    \\        for (unsigned offset = 16; offset != 0; offset /= 2)
    \\            best = max(best, __shfl_down_sync(0xffffffffu, best, offset));
    \\        best = __shfl_sync(0xffffffffu, best, 0);
    \\        const unsigned expert = best != 0 ? ~(unsigned)best : 0;
    \\        #pragma unroll
    \\        for (unsigned tile = 0; tile < 4; ++tile)
    \\            if (expert == tile * 32 + lane) keys[tile] = 0;
    \\        if (lane == k) selected_expert = expert;
    \\        if (lane == 0) ids[k] = expert;
    \\    }
    \\    const float log_weight = lane < topk ? stable_log_sigmoid(logits[selected_expert]) : -INFINITY;
    \\    const float maximum = __shfl_sync(0xffffffffu, antfly_row_warp_max(log_weight), 0);
    \\    const float value = expf(log_weight - maximum);
    \\    float sum = 0.0f;
    \\    for (unsigned k = 0; k < topk; ++k) sum += __shfl_sync(0xffffffffu, value, k);
    \\    if (lane < topk) weights[lane] = (value / sum) * route_scale;
    \\}
    \\
    \\} // namespace
    \\
    \\extern "C" __global__ void antfly_route_biased_sigmoid_topk_f32(
    \\    uint32_t* ids, float* weights, const float* logits, const float* bias,
    \\    uint32_t experts, uint32_t topk, float route_scale
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned tid = threadIdx.x;
    \\    const float* row_logits = logits + (size_t)row * experts;
    \\    if (experts == 128 && blockDim.x == 32) {
    \\        route_warp_128(ids + (size_t)row * topk, weights + (size_t)row * topk, row_logits, bias, topk, route_scale);
    \\        return;
    \\    }
    \\    __shared__ float scores[256];
    \\    if (tid < experts) scores[tid] = __frcp_rn(1.0f + expf(-row_logits[tid])) + bias[tid];
    \\    __syncthreads();
    \\    if (tid != 0) return;
    \\
    \\    float selected[8];
    \\    float maximum = -INFINITY;
    \\    for (unsigned k = 0; k < topk; ++k) {
    \\        unsigned best = 0;
    \\        float best_score = -INFINITY;
    \\        for (unsigned expert = 0; expert < experts; ++expert) {
    \\            const float value = scores[expert];
    \\            if (value > best_score) {
    \\                best_score = value;
    \\                best = expert;
    \\            }
    \\        }
    \\        scores[best] = -INFINITY;
    \\        ids[(size_t)row * topk + k] = best;
    \\        selected[k] = stable_log_sigmoid(row_logits[best]);
    \\        maximum = fmaxf(maximum, selected[k]);
    \\    }
    \\    normalize_selected_routes(weights + (size_t)row * topk, selected, topk, maximum, route_scale);
    \\}
    \\
;

/// `ops/cuda/kernels/routed_block_scaled_quantize.cuh`: the three row
/// quantizers (NVFP4 per-row-amax, NVFP4 per-expert-calibrated, MXFP8) that
/// feed the routed block-scaled projection, and their `extern "C"` entries.
/// Relocated verbatim from `prototypes/routed_block_scaled_projection.cu`;
/// the route, activation, combine and training/VJP entries in that file are
/// unrelated mechanisms and stay there.
pub const cuda_quantize_entries_header =
    \\#pragma once
    \\
    \\#include <cuda_bf16.h>
    \\#include <cuda_fp8.h>
    \\#include <stdint.h>
    \\#include "quantize_bf16_nvfp4.cuh"
    \\#include "quantize_bf16_mxfp8.cuh"
    \\
    \\namespace {
    \\
    \\__device__ uint8_t e4m3_block(uint8_t* encoded, const __nv_bfloat16* source) {
    \\    float maximum = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 32u; ++i)
    \\        maximum = fmaxf(maximum, fabsf(__bfloat162float(source[i])));
    \\    const unsigned exponent = antfly_mxfp8::block_exponent(maximum);
    \\    const float inverse = antfly_mxfp8::inverse_scale(exponent);
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 32u; ++i)
    \\        encoded[i] = __nv_cvt_float_to_fp8(__bfloat162float(source[i]) * inverse, __NV_SATFINITE, __NV_E4M3);
    \\    return (uint8_t)exponent;
    \\}
    \\
    \\} // namespace
    \\
    \\extern "C" __global__ void antfly_quantize_bf16_rows_e2m1_e4m3(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    \\    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    \\    uint32_t width, uint32_t repeat, uint32_t expert_count
    \\) {
    \\    antfly_nvfp4::quantize_nvfp4_rows<false>(values, scales, outer, input, ids, weight_amax,
    \\                                              weight_denominator, width, repeat, expert_count);
    \\}
    \\
    \\// ModelOpt NVFP4 checkpoints (Qwen4's routed experts) calibrate one scale
    \\// per expert per projection instead of deriving it from each row's data.
    \\extern "C" __global__ void antfly_quantize_bf16_rows_e2m1_e4m3_calibrated(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    \\    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    \\    uint32_t width, uint32_t repeat, uint32_t expert_count, const float* calibrated_scale
    \\) {
    \\    antfly_nvfp4::quantize_nvfp4_rows<false>(values, scales, outer, input, ids, weight_amax,
    \\                                              weight_denominator, width, repeat, expert_count, calibrated_scale);
    \\}
    \\
    \\extern "C" __global__ void antfly_quantize_bf16_rows_e4m3_e8m0(
    \\    uint8_t* values, uint8_t* scales, float*, const __nv_bfloat16* input,
    \\    const uint32_t*, const float*, const float*,
    \\    uint32_t width, uint32_t repeat, uint32_t
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned group_count = width / 32u;
    \\    const __nv_bfloat16* source = input + (size_t)(row / repeat) * width;
    \\    for (unsigned group = threadIdx.x; group < group_count; group += blockDim.x) {
    \\        uint8_t* dst = values + (size_t)row * width + group * 32u;
    \\        scales[(size_t)row * group_count + group] = e4m3_block(dst, source + group * 32u);
    \\    }
    \\}
    \\
;

/// `ops/cuda/kernels/routed_block_scaled_combine.cuh`: the two unweighted
/// and weighted per-route row reducers, and the gathered weighted combine
/// over a `topk`-sized inverse-index table, with their `extern "C"` entries.
/// Relocated verbatim from `prototypes/routed_block_scaled_projection.cu`;
/// the quantize, route, activation and training/VJP entries in that file
/// are unrelated mechanisms and stay there.
pub const cuda_combine_header =
    \\#pragma once
    \\
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\
    \\extern "C" __global__ void antfly_reduce_routed_rows_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input,
    \\    uint32_t columns, uint32_t rows, uint32_t route_count
    \\) {
    \\    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const unsigned row = blockIdx.y;
    \\    if (column >= columns || row >= rows) return;
    \\    const size_t base = (size_t)row * route_count * columns + column;
    \\    float sum = 0.0f;
    \\    for (unsigned i = 0; i < route_count; ++i)
    \\        sum += __bfloat162float(input[base + (size_t)i * columns]);
    \\    output[(size_t)row * columns + column] = __float2bfloat16_rn(sum);
    \\}
    \\
    \\// Same per-row-contiguous route layout as `antfly_reduce_routed_rows_bf16`,
    \\// weighting each route before the sum instead of after a pre-weighted
    \\// activation: `route_weights` uses the same `[row * route_count + i]`
    \\// layout the separate-gate/up activation kernels already take, since a
    \\// routed row's routes are contiguous. The down projection must run on the
    \\// unweighted activation (see `antfly_routed_swiglu_separate_bf16`) for calibrated
    \\// NVFP4 quantization to see the magnitude it was calibrated against; this
    \\// kernel applies the weight after that projection instead, matching the
    \\// hand-built ModelOpt NVFP4 graph's `combine_routed_bf16`.
    \\extern "C" __global__ void antfly_reduce_weighted_routed_rows_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input, const float* route_weights,
    \\    uint32_t columns, uint32_t rows, uint32_t route_count
    \\) {
    \\    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const unsigned row = blockIdx.y;
    \\    if (column >= columns || row >= rows) return;
    \\    const size_t base = (size_t)row * route_count * columns + column;
    \\    float sum = 0.0f;
    \\    for (unsigned i = 0; i < route_count; ++i)
    \\        sum += __bfloat162float(input[base + (size_t)i * columns]) * route_weights[(size_t)row * route_count + i];
    \\    output[(size_t)row * columns + column] = __float2bfloat16_rn(sum);
    \\}
    \\
    \\extern "C" __global__ void antfly_combine_weighted_routed_outputs_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* expert, const float* weights,
    \\    const uint32_t* inverse, unsigned width, unsigned topk
    \\) {
    \\    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (c >= width) return;
    \\    const size_t base = (size_t)blockIdx.y * topk;
    \\    float sum = 0;
    \\    for (unsigned k = 0; k < topk; ++k) {
    \\        const float v = __bfloat162float(expert[(size_t)inverse[base + k] * width + c]);
    \\        sum += v * weights[base + k];
    \\    }
    \\    out[(size_t)blockIdx.y * width + c] = __float2bfloat16_rn(sum);
    \\}
    \\
;

/// `ops/cuda/kernels/routed_block_scaled_activate.cuh`: the three thin
/// `extern "C"` entries over `antfly_routed_swiglu`'s weighted capped SwiGLU
/// -- interleaved gate/up, separate gate/up (unweighted, uncapped), and
/// column-split (unweighted). Relocated verbatim from
/// `prototypes/routed_block_scaled_projection.cu`; the quantize, route,
/// combine and training/VJP entries in that file are unrelated mechanisms
/// and stay there.
/// Routed projections over Q8_0 expert banks (`BlockScaledFormat.q8_0`:
/// values `[experts * n, k]` INT8, scales `[experts * n, k / 32]` F16) with
/// BF16 activations (`routedQ8Reference` is the host form, bit for bit).
/// One warp computes one output of one route. Lane `l` takes blocks `l`,
/// `l + 32`, ...: each block's 32 products of the activation and the code
/// accumulate in order from zero through `fma`, and the block joins the
/// lane's total through one `fma` with its scale. The warp then adds its
/// lanes' totals by an exchange butterfly (offsets 16, 8, 4, 2, 1). A route's
/// outputs never depend on the other routes, so a row's bits are the same
/// at any row count. Route `r` reads input row `r / repeat`; an expert id
/// past `experts` writes zeros.
///
/// | buffers | grid | threads |
/// |---------|------|---------|
/// | out, input, values, scales, expert_ids | (ceil(n / 4), routes) | 128 |
pub const cuda_routed_q8_header =
    \\#pragma once
    \\
    \\#include <cuda_bf16.h>
    \\#include <cuda_fp16.h>
    \\#include <stdint.h>
    \\
    \\extern "C" __global__ void __launch_bounds__(128) antfly_routed_q8_0_projection_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* input, const int8_t* values, const __half* scales,
    \\    const uint32_t* expert_ids, unsigned k, unsigned n, unsigned experts, unsigned repeat
    \\) {
    \\    const unsigned lane = threadIdx.x % 32;
    \\    const unsigned column = blockIdx.x * 4 + threadIdx.x / 32;
    \\    const unsigned route = blockIdx.y;
    \\    if (column >= n) return;
    \\    const unsigned expert = expert_ids[route];
    \\    float total = 0.0f;
    \\    if (expert < experts) {
    \\        const size_t weight_row = (size_t)expert * n + column;
    \\        const uint4* codes = reinterpret_cast<const uint4*>(values + weight_row * k);
    \\        const __half* row_scales = scales + weight_row * (k / 32);
    \\        const uint4* x = reinterpret_cast<const uint4*>(input + (size_t)(route / repeat) * k);
    \\        for (unsigned block = lane; block < k / 32; block += 32) {
    \\            const uint4 c0 = __ldg(codes + 2 * block), c1 = __ldg(codes + 2 * block + 1);
    \\            const uint32_t c[8] = {c0.x, c0.y, c0.z, c0.w, c1.x, c1.y, c1.z, c1.w};
    \\            float sum = 0.0f;
    \\            #pragma unroll
    \\            for (unsigned v = 0; v < 4; ++v) {
    \\                const uint4 a = __ldg(x + 4 * block + v);
    \\                const uint32_t w[4] = {a.x, a.y, a.z, a.w};
    \\                #pragma unroll
    \\                for (unsigned i = 0; i < 8; ++i) {
    \\                    const float activation = __uint_as_float(i % 2 == 0 ? w[i / 2] << 16 : w[i / 2] & 0xffff0000u);
    \\                    const unsigned index = v * 8 + i;
    \\                    const float code = static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(c[index / 4] >> (8 * (index % 4)))));
    \\                    sum = __fmaf_rn(activation, code, sum);
    \\                }
    \\            }
    \\            total = __fmaf_rn(__half2float(__ldg(row_scales + block)), sum, total);
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned offset = 16; offset; offset >>= 1) total += __shfl_xor_sync(0xffffffffu, total, offset);
    \\    if (lane == 0) out[(size_t)route * n + column] = __float2bfloat16_rn(total);
    \\}
    \\
;

/// `cuda_routed_q8_header`'s arithmetic on the host: route `route`'s output
/// `column` before the BF16 rounding.
pub fn routedQ8Reference(input_row: []const u16, codes: []const i8, scales: []const u16) f32 {
    const blocks = codes.len / 32;
    var lanes: [32]f32 = @splat(0);
    for (&lanes, 0..) |*total, lane| {
        var block = lane;
        while (block < blocks) : (block += 32) {
            var sum: f32 = 0;
            for (0..32) |i| {
                const activation: f32 = @bitCast(@as(u32, input_row[block * 32 + i]) << 16);
                sum = @mulAdd(f32, activation, @floatFromInt(codes[block * 32 + i]), sum);
            }
            const scale: f16 = @bitCast(scales[block]);
            total.* = @mulAdd(f32, @floatCast(scale), sum, total.*);
        }
    }
    var offset: usize = 16;
    while (offset != 0) : (offset >>= 1) {
        var next: [32]f32 = undefined;
        for (&next, 0..) |*value, lane| value.* = lanes[lane] + lanes[lane ^ offset];
        lanes = next;
    }
    return lanes[0];
}

pub const cuda_routed_activate_header =
    \\#pragma once
    \\
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\#include "routed_swiglu.cuh"
    \\
    \\extern "C" __global__ void antfly_weighted_softcapped_swiglu_interleaved_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* gate_up, const float* route_weights,
    \\    uint32_t columns, uint32_t rows, float gate_cap, float up_cap
    \\) {
    \\    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const unsigned row = blockIdx.y;
    \\    if (column >= columns || row >= rows) return;
    \\    const size_t index = (size_t)row * columns + column;
    \\    output[index] = antfly_routed_swiglu::weighted(gate_up[2 * index], gate_up[2 * index + 1], route_weights[row], gate_cap, up_cap);
    \\}
    \\
    \\// Plain SwiGLU (`gate * sigmoid(gate) * up`) over two independent gate/up
    \\// buffers, for checkpoints that calibrate and store those projections as
    \\// separate matrices instead of one interleaved or column-split operand.
    \\// `gate_cap`/`up_cap` do not apply: there is no softcap to skip. Unweighted:
    \\// the route weight is applied after the down projection instead (see
    \\// `antfly_reduce_weighted_routed_rows_bf16`), because a per-expert
    \\// *calibrated* NVFP4 quantizer (fixed, checkpoint-exported scale, not the
    \\// row's own peak magnitude) assumes the down projection's input carries the
    \\// unweighted SwiGLU magnitude the checkpoint was calibrated against;
    \\// pre-multiplying by a route weight well below 1 here shrinks that input
    \\// below the calibrated scale's useful range before it is quantized, losing
    \\// most of the signal to FP4 underflow.
    \\extern "C" __global__ void antfly_routed_swiglu_separate_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* gate, const __nv_bfloat16* up,
    \\    uint32_t columns, uint32_t rows
    \\) {
    \\    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const unsigned row = blockIdx.y;
    \\    if (column >= columns || row >= rows) return;
    \\    const size_t index = (size_t)row * columns + column;
    \\    const float g = __bfloat162float(gate[index]);
    \\    const float u = __bfloat162float(up[index]);
    \\    const float value = g * antfly_routed_swiglu::sigmoid(g) * u;
    \\    output[index] = __float2bfloat16_rn(value);
    \\}
    \\
    \\extern "C" __global__ void antfly_softcapped_swiglu_split_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input, unsigned width, float gate_cap, float up_cap
    \\) {
    \\    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (column >= width) return;
    \\    const size_t base = (size_t)blockIdx.y * width * 2 + column;
    \\    output[(size_t)blockIdx.y * width + column] =
    \\        antfly_routed_swiglu::weighted(input[base], input[base + width], 1.0f, gate_cap, up_cap);
    \\}
    \\
;

/// The Metal family (`expert.projection.block_scaled`).
pub const metal_source =
    \\// native-program:entry antfly_routed_block_scaled_bf16
    \\
++ fragments(.metal) ++ "\n" ++
    \\struct RoutedBlockScaledParams {
    \\    uint rows;
    \\    uint input_width;
    \\    uint output_width;
    \\    uint expert_count;
    \\    uint input_repeat;
    \\    uint format;
    \\    uint short_dot_rows;
    \\};
    \\
    \\constant ushort antfly_routed_weight_format [[function_constant(1)]];
    \\
    \\inline uint antfly_routed_format(constant RoutedBlockScaledParams &p) {
    \\    return is_function_constant_defined(antfly_routed_weight_format) ? uint(antfly_routed_weight_format) : p.format;
    \\}
    \\
    \\
    \\// Pack the four E4M3 exponent bits and three mantissa bits into IEEE half.
    \\// Adjusting the exponent bias by eight also scales subnormals exactly.
    \\inline float antfly_routed_decode_e4m3_half(uchar bits) {
    \\    const ushort magnitude = ushort(bits & 127u);
    \\    if (magnitude == 127u) return as_type<float>(0x7fc00000u);
    \\    const ushort h = (magnitude << 7u) | (ushort(bits & 128u) << 8u);
    \\    return float(as_type<half>(h)) * 256.0f;
    \\}
    \\
    \\
    \\inline bfloat antfly_routed_weight(
    \\    device const uchar *weight, device const uchar *scales, uint index, uint format, float outer
    \\) {
    \\    if (format == 2u) {
    \\        const uint offset = (index / 32u) * 2u;
    \\        const ushort bits = ushort(uint(scales[offset]) | (uint(scales[offset + 1u]) << 8u));
    \\        return bfloat(float(as_type<char>(weight[index])) * float(as_type<half>(bits)));
    \\    }
    \\    const bool fp4 = format == 0u;
    \\    const uint packet = weight[fp4 ? index / 2u : index];
    \\    const uint scale = scales[index / (fp4 ? 16u : 32u)];
    \\    const float value = fp4
    \\        ? (antfly_decode_e2m1(packet >> (4u * (index & 1u))) * antfly_decode_e4m3(scale)) * outer
    \\        : antfly_decode_e4m3(packet) * antfly_decode_e8m0(scale);
    \\    return bfloat(value);
    \\}
    \\
    \\kernel void antfly_routed_block_scaled_bf16(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]],
    \\    device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]],
    \\    device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]],
    \\    constant RoutedBlockScaledParams &p [[buffer(7)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint simd_group [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]],
    \\    uint simd_width [[threads_per_simdgroup]]
    \\) {
    \\    const uint column = group.x * 4u + simd_group;
    \\    const uint row = group.y;
    \\    if (column >= p.output_width || row >= p.rows) return;
    \\    const ulong output_index = ulong(row) * p.output_width + column;
    \\    const uint expert = expert_ids[row];
    \\    if (expert >= p.expert_count) {
    \\        if (lane == 0) output[output_index] = bfloat(0.0f);
    \\        return;
    \\    }
    \\    const bool fp4 = antfly_routed_format(p) == 0;
    \\    const uint block = fp4 ? 16u : 32u;
    \\    const uint blocks = p.input_width / block;
    \\    const uint packed_width = fp4 ? p.input_width / 2u : p.input_width;
    \\    const ulong weight_row = ulong(expert) * p.output_width + column;
    \\    const device uchar *weight = values + weight_row * packed_width;
    \\    const device uchar *weight_scales = scales + weight_row * blocks * (antfly_routed_format(p) == 2u ? 2u : 1u);
    \\    const device bfloat *activation = input + ulong(row / p.input_repeat) * p.input_width;
    \\    const float outer = fp4 ? outer_amax[expert] / outer_denominator[0] : 1.0f;
    \\    float accumulator = 0.0f;
    \\    for (uint index = lane; index < p.input_width; index += simd_width) {
    \\        accumulator = fma(float(activation[index]), float(antfly_routed_weight(weight, weight_scales, index, antfly_routed_format(p), outer)), accumulator);
    \\    }
    \\    const float total = simd_sum(accumulator);
    \\    if (lane == 0) output[output_index] = bfloat(total);
    \\}
    \\
    \\// native-program:entry antfly_routed_biased_sigmoid_topk
    \\struct RoutedExpertSelectionParams {
    \\    uint experts;
    \\    uint count;
    \\    float scale;
    \\    uint normalize_sigmoids;
    \\};
    \\
    \\inline float antfly_routed_log_sigmoid(float value) {
    \\    return min(value, 0.0f) - log(1.0f + exp(-abs(value)));
    \\}
    \\
    \\kernel void antfly_routed_biased_sigmoid_topk(
    \\    device const float *logits [[buffer(0)]],
    \\    device const float *bias [[buffer(1)]],
    \\    device uint *indices [[buffer(2)]],
    \\    device float *weights [[buffer(3)]],
    \\    constant RoutedExpertSelectionParams &p [[buffer(4)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint grid [[threadgroups_per_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    float selected[8];
    \\    const ulong start = ulong(row) * p.experts;
    \\    uint local_indices[8];
    \\    float scores[8];
    \\    for (uint tile = 0; tile < 8; ++tile) {
    \\        const uint index = tile * 32u + lane;
    \\        local_indices[tile] = index < p.experts ? index : 0xffffffffu;
    \\        const float value = index < p.experts ? logits[start + index] : -INFINITY;
    \\        const float probability = p.normalize_sigmoids ? precise::divide(1.0f, 1.0f + precise::exp(-value)) : 1.0f / (1.0f + exp(-value));
    \\        const float score = index < p.experts ? probability + bias[index] : -INFINITY;
    \\        scores[tile] = isnan(score) ? -INFINITY : score;
    \\    }
    \\    for (uint rank = 0; rank < p.count; ++rank) {
    \\        float best = -INFINITY;
    \\        uint best_index = 0xffffffffu;
    \\        for (uint tile = 0; tile < 8; ++tile) {
    \\            const float score = scores[tile];
    \\            if (score > best || (score == best && score > -INFINITY && local_indices[tile] < best_index)) {
    \\                best = score;
    \\                best_index = local_indices[tile];
    \\            }
    \\        }
    \\        const float row_best = simd_max(best);
    \\        const uint picked = simd_min(best == row_best ? best_index : 0xffffffffu);
    \\        const uint selected_index = picked < p.experts ? picked : 0u;
    \\        const float logit = logits[start + selected_index];
    \\        selected[rank] = p.normalize_sigmoids ? precise::divide(1.0f, 1.0f + precise::exp(-logit)) : antfly_routed_log_sigmoid(logit);
    \\        if (lane == 0) indices[ulong(row) * p.count + rank] = selected_index;
    \\        for (uint tile = 0; tile < 8; ++tile) {
    \\            if (local_indices[tile] == picked) scores[tile] = -INFINITY;
    \\        }
    \\    }
    \\    if (p.normalize_sigmoids) {
    \\        // The gathered scores form a contiguous eight-element row. Match the
    \\        // reference's adjacent-pair sum, division, and final scaling.
    \\        float sum = lane < p.count ? selected[lane] : 0.0f;
    \\        if (grid == 1u) {
    \\            sum = 0.0f;
    \\            for (uint route = 0; route < p.count; ++route) sum += selected[route];
    \\        } else {
    \\            for (uint stride = 1; stride < 8u; stride *= 2u)
    \\                sum += simd_shuffle_down(sum, stride);
    \\        }
    \\        const float denominator = simd_broadcast(sum, 0) + 1e-20f;
    \\        if (lane < p.count)
    \\            weights[ulong(row) * p.count + lane] = precise::divide(selected[lane], denominator) * p.scale;
    \\        return;
    \\    }
    \\    const float value = lane < p.count ? selected[lane] : -INFINITY;
    \\    const float maximum = simd_max(value);
    \\    const float probability = (lane < p.count && maximum > -INFINITY) ? exp(value - maximum) : 0.0f;
    \\    const float sum = simd_sum(probability);
    \\    if (lane < p.count) weights[ulong(row) * p.count + lane] = sum > 0.0f
    \\        ? probability * (p.scale / sum)
    \\        : p.scale / float(p.count);
    \\}
    \\
    \\// native-program:entry antfly_routed_capped_gate_bf16
    \\struct RoutedGateParams {
    \\    uint width;
    \\    uint rows;
    \\    float gate_cap;
    \\    float up_cap;
    \\    uint weight_after_projection;
    \\};
    \\
    \\kernel void antfly_routed_capped_gate_bf16(
    \\    device const bfloat *pairs [[buffer(0)]],
    \\    device const float *route_weights [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant RoutedGateParams &p [[buffer(3)]],
    \\    uint2 index [[thread_position_in_grid]]
    \\) {
    \\    if (index.x >= p.width || index.y >= p.rows) return;
    \\    const ulong offset = ulong(index.y) * p.width + index.x;
    \\    const float gate = float(pairs[offset * 2]);
    \\    const float up = float(pairs[offset * 2 + 1]);
    \\    output[offset] = bfloat(antfly_capped_swiglu(gate, up, p.gate_cap, p.up_cap) * (p.weight_after_projection ? 1.0f : route_weights[index.y]));
    \\}
    \\
    \\// native-program:entry antfly_routed_reduce_bf16
    \\struct RoutedReduceParams {
    \\    uint width;
    \\    uint rows;
    \\    uint count;
    \\    uint weight_after_projection;
    \\};
    \\
    \\kernel void antfly_routed_reduce_bf16(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device bfloat *output [[buffer(1)]],
    \\    device const float *weights [[buffer(2)]],
    \\    constant RoutedReduceParams &p [[buffer(3)]],
    \\    uint2 index [[thread_position_in_grid]]
    \\) {
    \\    if (index.x >= p.width || index.y >= p.rows) return;
    \\    const ulong offset = ulong(index.y) * p.count * p.width + index.x;
    \\    float sum = 0.0f;
    \\    if (p.weight_after_projection) {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        for (uint route = 0; route < p.count; ++route)
    \\            sum += float(input[offset + ulong(route) * p.width]) * weights[index.y * p.count + route];
    \\    } else {
    \\        for (uint route = 0; route < p.count; ++route)
    \\            sum += float(input[offset + ulong(route) * p.width]);
    \\    }
    \\    output[ulong(index.y) * p.width + index.x] = bfloat(sum);
    \\}
    \\
    \\struct RoutedGroupParams {
    \\    uint rows;
    \\    uint experts;
    \\    uint short_dot_rows;
    \\};
    \\
    \\template<uint group_rows>
    \\inline void antfly_write_routed_group(device uint *groups, thread const uint *routes, uint count) {
    \\    if (count >= 4u || (group_rows == 16u && count >= 2u)) {
    \\        device uint *leader = groups + ulong(routes[0]) * (group_rows + 1u);
    \\        leader[0] = count;
    \\        for (uint i = 0u; i < count; ++i) leader[i + 1u] = routes[i];
    \\        for (uint i = 1u; i < count; ++i) groups[ulong(routes[i]) * (group_rows + 1u)] = 0u;
    \\    } else {
    \\        for (uint i = 0u; i < count; ++i) groups[ulong(routes[i]) * (group_rows + 1u)] = 1u;
    \\    }
    \\}
    \\
    \\template<uint group_rows>
    \\inline uint2 antfly_build_routed_groups(device const uint *expert_ids, device uint *groups,
    \\                                      constant RoutedGroupParams &p, uint expert) {
    \\    if (expert > p.experts) return uint2(0, p.rows);
    \\    uint pending[group_rows];
    \\    uint total = 0, first = p.rows;
    \\    bool tiled = false;
    \\    uint count = 0;
    \\    for (uint route = 0u; route < p.rows; ++route) {
    \\        const uint id = expert_ids[route];
    \\        if (id != expert && !(expert == p.experts && id > p.experts)) continue;
    \\        first = min(first, route);
    \\        ++total;
    \\        pending[count++] = route;
    \\        if (count == group_rows) {
    \\            antfly_write_routed_group<group_rows>(groups, pending, count);
    \\            tiled = true;
    \\            count = 0;
    \\        }
    \\    }
    \\    antfly_write_routed_group<group_rows>(groups, pending, count);
    \\    // A tail of a full expert tile retains the full matrix reduction.
    \\    if (group_rows == 16u && count > 0u && count < 16u)
    \\        groups[ulong(pending[0]) * 17u + 16u] = uint(tiled);
    \\    return uint2(total, first);
    \\}
    \\
    \\// native-program:entry antfly_routed_build_groups
    \\kernel void antfly_routed_build_groups(
    \\    device const uint *expert_ids [[buffer(0)]], device uint *groups [[buffer(1)]],
    \\    constant RoutedGroupParams &p [[buffer(2)]], uint expert [[thread_position_in_grid]]
    \\) {
    \\    antfly_build_routed_groups<8u>(expert_ids, groups, p, expert);
    \\}
    \\
    \\template<bool full_group, bool nvfp4_repeat8 = false>
    \\inline void antfly_routed_group_dot(
    \\    device const bfloat *input, device const uchar *weight, device const uchar *weight_scales,
    \\    device bfloat *output, device const uint *entry, constant RoutedBlockScaledParams &p,
    \\    uint count, uint column, uint lane, bool fp4, float outer
    \\) {
    \\    uint rows[8];
    \\    float accum[8] = {0.0f};
    \\    ulong offsets[8];
    \\    const uint input_repeat = nvfp4_repeat8 ? 8u : p.input_repeat;
    \\    #pragma unroll
    \\    for (uint i = 0u; i < 8u; ++i) {
    \\        rows[i] = (full_group || i < count) ? entry[1u + i] : 0u;
    \\        offsets[i] = ulong(rows[i] / input_repeat) * p.input_width;
    \\    }
    \\    uint k = lane;
    \\    if (full_group && fp4 && (nvfp4_repeat8 || input_repeat == 1u)) {
    \\        // Amortize loop overhead for independently routed rows. Each
    \\        // accumulator still consumes its two weight steps in order.
    \\        const uint full_width = p.input_width & ~63u;
    \\        for (; k < full_width; k += 64u) {
    \\            #pragma unroll
    \\            for (uint step = 0u; step < 2u; ++step) {
    \\                const uint index = k + step * 32u;
    \\                const float w = float(antfly_routed_weight(weight, weight_scales, index, antfly_routed_format(p), outer));
    \\                #pragma unroll
    \\                for (uint i = 0u; i < 8u; ++i)
    \\                    accum[i] = fma(float(input[offsets[i] + index]), w, accum[i]);
    \\            }
    \\        }
    \\    }
    \\    for (; k < p.input_width; k += 32u) {
    \\        const float w = float(antfly_routed_weight(weight, weight_scales, k, antfly_routed_format(p), outer));
    \\        // Keep the per-lane accumulation and reduction order of the one-row
    \\        // kernel. Only the decoded weight is shared across grouped rows.
    \\        #pragma unroll
    \\        for (uint i = 0u; i < 8u; ++i)
    \\            if ((full_group || i < count)) accum[i] = fma(float(input[offsets[i] + k]), w, accum[i]);
    \\    }
    \\    #pragma unroll
    \\    for (uint i = 0u; i < 8u; ++i) {
    \\        if ((full_group || i < count)) {
    \\            const float dot = simd_sum(accum[i]);
    \\            if (lane == 0u) output[ulong(rows[i]) * p.output_width + column] = bfloat(dot);
    \\        }
    \\    }
    \\}
    \\
    \\template<bool specialize, bool nvfp4_repeat8 = false>
    \\inline void antfly_routed_group_projection(
    \\    device const bfloat *input,
    \\    device const uchar *values,
    \\    device const uchar *scales,
    \\    device const uint *expert_ids,
    \\    device const float *outer_amax,
    \\    device const float *outer_denominator,
    \\    device bfloat *output,
    \\    device const uint *groups,
    \\    constant RoutedBlockScaledParams &p,
    \\    uint2 group,
    \\    uint warp,
    \\    uint lane
    \\) {
    \\    const uint column = group.x * 4u + warp;
    \\    const uint route = group.y;
    \\    if (column >= p.output_width) return;
    \\    const device uint *entry = groups + ulong(route) * 9u;
    \\    const uint count = entry[0];
    \\    if (count == 0u) return;
    \\    const uint expert = expert_ids[route];
    \\    if (expert >= p.expert_count) {
    \\        if (lane == 0u) {
    \\            for (uint i = 0u; i < count; ++i) {
    \\                const uint destination = count == 1u ? route : entry[1u + i];
    \\                output[ulong(destination) * p.output_width + column] = bfloat(0.0f);
    \\            }
    \\        }
    \\        return;
    \\    }
    \\
    \\    const bool fp4 = nvfp4_repeat8 || antfly_routed_format(p) == 0u;
    \\    const uint packed_width = fp4 ? p.input_width / 2u : p.input_width;
    \\    const uint blocks = p.input_width / (fp4 ? 16u : 32u);
    \\    const ulong weight_row = ulong(expert) * p.output_width + column;
    \\    const device uchar *weight = values + weight_row * packed_width;
    \\    const device uchar *weight_scales = scales + weight_row * blocks * (antfly_routed_format(p) == 2u ? 2u : 1u);
    \\    const float outer = fp4 ? outer_amax[expert] / outer_denominator[0] : 1.0f;
    \\    if (count == 1u) {
    \\        const device bfloat *activation = input + ulong(route / (nvfp4_repeat8 ? 8u : p.input_repeat)) * p.input_width;
    \\        float accumulator = 0.0f;
    \\        for (uint k = lane; k < p.input_width; k += 32u) {
    \\            const float w = float(antfly_routed_weight(weight, weight_scales, k, antfly_routed_format(p), outer));
    \\            accumulator = fma(float(activation[k]), w, accumulator);
    \\        }
    \\        const float dot = simd_sum(accumulator);
    \\        if (lane == 0u) output[ulong(route) * p.output_width + column] = bfloat(dot);
    \\        return;
    \\    }
    \\
    \\    if (specialize && count == 8u) {
    \\        antfly_routed_group_dot<true, nvfp4_repeat8>(input, weight, weight_scales, output, entry, p, count, column, lane, fp4, outer);
    \\    } else {
    \\        antfly_routed_group_dot<false, nvfp4_repeat8>(input, weight, weight_scales, output, entry, p, count, column, lane, fp4, outer);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_bf16_grouped
    \\kernel void antfly_routed_block_scaled_bf16_grouped(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]],
    \\    device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]],
    \\    device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]],
    \\    device const uint *groups [[buffer(7)]],
    \\    constant RoutedBlockScaledParams &p [[buffer(8)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint warp [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_routed_group_projection<false>(input, values, scales, expert_ids, outer_amax,
    \\        outer_denominator, output, groups, p, group, warp, lane);
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_bf16_grouped_wide
    \\kernel void antfly_routed_block_scaled_bf16_grouped_wide(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]],
    \\    device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]],
    \\    device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]],
    \\    device const uint *groups [[buffer(7)]],
    \\    constant RoutedBlockScaledParams &p [[buffer(8)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint warp [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_routed_group_projection<true>(input, values, scales, expert_ids, outer_amax,
    \\        outer_denominator, output, groups, p, group, warp, lane);
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_bf16_nvfp4_repeat8
    \\kernel void antfly_routed_block_scaled_bf16_nvfp4_repeat8(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]],
    \\    device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]],
    \\    device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]],
    \\    device const uint *groups [[buffer(7)]],
    \\    constant RoutedBlockScaledParams &p [[buffer(8)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint warp [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_routed_group_projection<true, true>(input, values, scales, expert_ids, outer_amax,
    \\        outer_denominator, output, groups, p, group, warp, lane);
    \\}
    \\
    \\// native-program:entry antfly_routed_build_groups16
    \\kernel void antfly_routed_build_groups16(
    \\    device const uint *expert_ids [[buffer(0)]], device uint *groups [[buffer(1)]],
    \\    constant RoutedGroupParams &p [[buffer(2)]], uint expert [[thread_position_in_grid]]
    \\) {
    \\    const uint2 entry = antfly_build_routed_groups<16u>(expert_ids, groups, p, expert);
    \\    if (!p.short_dot_rows) return;
    \\    // The reference contracts batches of eight experts padded to the longest
    \\    // member. Stable occupancy order breaks ties by first routed position.
    \\    threadgroup uint2 occupancy[256];
    \\    occupancy[expert] = entry;
    \\    if (expert == 0u && p.experts == 256u)
    \\        antfly_build_routed_groups<16u>(expert_ids, groups, p, 256u);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (expert >= p.experts || !entry.x || entry.x > p.short_dot_rows) return;
    \\    uint rank = 0, narrow = 0, live = 0;
    \\    for (uint e = 0; e < p.experts; ++e) {
    \\        const uint2 other = occupancy[e];
    \\        if (!other.x) continue;
    \\        ++live;
    \\        narrow += uint(other.x <= p.short_dot_rows);
    \\        rank += uint(other.x < entry.x || (other.x == entry.x && other.y < entry.y));
    \\    }
    \\    groups[ulong(entry.y) * 17u + 16u] = uint(min((rank / 8u + 1u) * 8u, live) > narrow);
    \\}
    \\
    \\template<bool scaled_half = false>
    \\inline bfloat4 antfly_routed_nvfp4_quartet(uint packet, float scale, float outer) {
    \\    const ushort4 bits = (ushort4(ushort(packet)) >> ushort4(0,4,8,12)) & 15u;
    \\    if (scaled_half) {
    \\        // E2M1 magnitudes shifted into half encode the value divided by 2^14.
    \\        const ushort4 h = ((bits & 7u) << 9u) | ((bits & 8u) << 12u);
    \\        return bfloat4((float4(as_type<half4>(h)) * (scale * 16384.0f)) * outer);
    \\    }
    \\    const ushort4 magnitude = bits & 7u;
    \\    // E2M1 codes 2 through 7 map to half bits 0x3c00 through 0x4600 in steps of 0x200.
    \\    const ushort4 regular = (magnitude + 28u) << 9u;
    \\    const ushort4 nonzero = select(ushort4(0x3800u), regular, magnitude > 1u);
    \\    const ushort4 half_bits = select(ushort4(0u), nonzero, magnitude != 0u) | ((bits & 8u) << 12u);
    \\    return bfloat4((float4(as_type<half4>(half_bits)) * scale) * outer);
    \\}
    \\
    \\template<bool vector_nvfp4, uint tile_rows = 16u, bool vector_q8 = false, bool vector_mxfp8 = false>
    \\inline void antfly_routed_matrix_projection(
    \\    device const bfloat *input, device const uchar *values, device const uchar *scales,
    \\    device const uint *expert_ids, device const float *outer_amax, device const float *outer_denominator,
    \\    device bfloat *output, device const uint *groups, constant RoutedBlockScaledParams &p,
    \\    uint2 group, uint tid, uint warp, threadgroup bfloat *activations,
    \\    threadgroup bfloat *weight_tile, threadgroup float *results
    \\) {
    \\    constexpr uint ROUTES = tile_rows;
    \\    const uint route = group.y;
    \\    const device uint *entry = groups + ulong(route) * 17u;
    \\    const uint count = entry[0];
    \\    if (count == 0u) return;
    \\    const uint expert = expert_ids[route];
    \\    const uint column = group.x * 32u;
    \\    if (expert >= p.expert_count) {
    \\        for (uint at = tid; at < count * 32u; at += 128u) {
    \\            const uint destination = count == 1u ? route : entry[1u + at / 32u];
    \\            output[ulong(destination) * p.output_width + column + at % 32u] = bfloat(0.0f);
    \\        }
    \\        return;
    \\    }
    \\    const bool fp4 = vector_nvfp4 || (!vector_q8 && !vector_mxfp8 && antfly_routed_format(p) == 0u);
    \\    const uint packed_width = fp4 ? p.input_width / 2u : p.input_width;
    \\    const uint blocks = p.input_width / (fp4 ? 16u : 32u);
    \\    const float outer = fp4 ? outer_amax[expert] / outer_denominator[0] : 1.0f;
    \\    // For narrow expert batches each lane contracts four adjacent BF16
    \\    // values, then merges its FP32 sum with adjacent lanes in a binary tree.
    \\    // Decode each quartet once per output column across the routed rows.
    \\    if (!vector_q8 && !vector_mxfp8 && p.format != 2u && p.short_dot_rows && count <= min(p.short_dot_rows, 15u) && !entry[16]) {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        const uint lane = tid % 32u;
    \\        ulong source_row[15];
    \\        for (uint r = 0; r < count; ++r) {
    \\            const uint dest = count == 1u ? route : entry[1u + r];
    \\            source_row[r] = ulong(dest / p.input_repeat) * p.input_width;
    \\        }
    \\        for (uint c = warp; c < 32u; c += 4u) {
    \\            const ulong wr = ulong(expert) * p.output_width + column + c;
    \\            const device uchar *packed = values + wr * packed_width;
    \\            const device uchar *scale = scales + wr * blocks;
    \\            float sums[15] = {};
    \\            for (uint k = lane * 4u; k < p.input_width; k += 128u) {
    \\                float4 w;
    \\                if (vector_nvfp4) {
    \\                    const uint packet = reinterpret_cast<const device ushort *>(packed)[k / 4u];
    \\                    w = float4(antfly_routed_nvfp4_quartet(packet, antfly_decode_e4m3(scale[k / 16u]), outer));
    \\                } else {
    \\                    for (uint j = 0; j < 4; ++j)
    \\                        w[j] = float(antfly_routed_weight(packed, scale, k + j, antfly_routed_format(p), outer));
    \\                }
    \\                for (uint r = 0; r < count; ++r) {
    \\                    const device bfloat *x = input + source_row[r] + k;
    \\                    const float4 a = float4(x[0], x[1], x[2], x[3]);
    \\                    float4 terms = a * w;
    \\                    sums[r] += ((terms.x + terms.y) + terms.z) + terms.w;
    \\                }
    \\            }
    \\            for (uint r = 0; r < count; ++r) {
    \\                float value = sums[r];
    \\                for (uint offset = 1u; offset < 32u; offset *= 2u)
    \\                    value += simd_shuffle_down(value, offset);
    \\                const uint dest = count == 1u ? route : entry[1u + r];
    \\                if (!lane) output[ulong(dest) * p.output_width + column + c] = bfloat(value);
    \\            }
    \\        }
    \\        return;
    \\    }
    \\    simdgroup_float8x8 accumulator[ROUTES / 8];
    \\    #pragma unroll
    \\    for (uint mr = 0u; mr < ROUTES / 8u; ++mr)
    \\        accumulator[mr] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    ulong input_offset[ROUTES / 2];
    \\    // A vector projection has 64 aligned activations per routed row.
    \\    // Cooperating lanes copy four consecutive values at a time.
    \\    constexpr uint chunk = vector_nvfp4 || vector_q8 || vector_mxfp8 ? 4u : 1u;
    \\    #pragma unroll
    \\    for (uint i = tid * chunk, n = 0u; i < ROUTES * 64u; i += 128u * chunk, ++n) {
    \\        const uint r = i / 64u;
    \\        const uint dest = count == 1u || r >= count ? route : entry[1u + r];
    \\        input_offset[n] = ulong(dest / p.input_repeat) * p.input_width + i % 64u;
    \\    }
    \\    for (uint start = 0; start < p.input_width; start += 64u) {
    \\        #pragma unroll
    \\        for (uint i = tid * chunk, n = 0u; i < ROUTES * 64u; i += 128u * chunk, ++n) {
    \\            if (chunk == 4u) {
    \\                reinterpret_cast<threadgroup bfloat4 *>(activations)[i / 4u] = i / 64u < count ?
    \\                    *reinterpret_cast<const device bfloat4 *>(input + input_offset[n] + start) : bfloat4(0);
    \\            } else activations[i] = i / 64u < count ? input[input_offset[n] + start] : bfloat(0);
    \\        }
    \\        if (vector_nvfp4) {
    \\            // A lane decodes one 16-value block and reuses the scale for each quartet.
    \\            const uint at = tid * 16u;
    \\            const ulong wr = ulong(expert) * p.output_width + column + at / 64u;
    \\            const uint index = start + at % 64u;
    \\            const float scale = antfly_decode_e4m3(scales[wr * blocks + index / 16u]);
    \\            const device ushort *packets = reinterpret_cast<const device ushort *>(values + wr * packed_width + index / 2u);
    \\            #pragma unroll
    \\            for (uint quartet = 0u; quartet < 4u; ++quartet) {
    \\                reinterpret_cast<threadgroup bfloat4 *>(weight_tile + at)[quartet] =
    \\                    antfly_routed_nvfp4_quartet(packets[quartet], scale, outer);
    \\            }
    \\        } else if (vector_q8) {
    \\            const uint at = tid * 16u;
    \\            const ulong wr = ulong(expert) * p.output_width + column + at / 64u;
    \\            const uint index = start + at % 64u;
    \\            const device uchar *scale_bytes = scales + (wr * blocks + index / 32u) * 2u;
    \\            const ushort bits = ushort(scale_bytes[0]) | (ushort(scale_bytes[1]) << 8u);
    \\            const float scale = float(as_type<half>(bits));
    \\            const device char4 *packets = reinterpret_cast<const device char4 *>(values + wr * packed_width + index);
    \\            #pragma unroll
    \\            for (uint quartet = 0u; quartet < 4u; ++quartet)
    \\                reinterpret_cast<threadgroup bfloat4 *>(weight_tile + at)[quartet] = bfloat4(float4(packets[quartet]) * scale);
    \\        } else if (vector_mxfp8) {
    \\            // A lane decodes sixteen E4M3 values of one 32-value block under
    \\            // its E8M0 scale. Both factors and their product are exact.
    \\            const uint at = tid * 16u;
    \\            const ulong wr = ulong(expert) * p.output_width + column + at / 64u;
    \\            const uint index = start + at % 64u;
    \\            const float scale = antfly_decode_e8m0(scales[wr * blocks + index / 32u]);
    \\            const device uchar4 *packets = reinterpret_cast<const device uchar4 *>(values + wr * packed_width + index);
    \\            #pragma unroll
    \\            for (uint quartet = 0u; quartet < 4u; ++quartet) {
    \\                const uchar4 q = packets[quartet];
    \\                const float4 w = float4(antfly_routed_decode_e4m3_half(q.x), antfly_routed_decode_e4m3_half(q.y),
    \\                    antfly_routed_decode_e4m3_half(q.z), antfly_routed_decode_e4m3_half(q.w));
    \\                reinterpret_cast<threadgroup bfloat4 *>(weight_tile + at)[quartet] = bfloat4(w * scale);
    \\            }
    \\        } else {
    \\            #pragma unroll
    \\            for (uint i = tid; i < 32u * 64u; i += 128u) {
    \\                const ulong wr = ulong(expert) * p.output_width + column + i / 64u;
    \\                weight_tile[i] = antfly_routed_weight(values + wr * packed_width, scales + wr * blocks * (antfly_routed_format(p) == 2u ? 2u : 1u), start + i % 64u, antfly_routed_format(p), outer);
    \\            }
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        #pragma unroll
    \\        for (uint k = 0; k < 64u; k += 8u) {
    \\            simdgroup_matrix<bfloat, 8, 8> right;
    \\            simdgroup_load(right, weight_tile + warp * 8u * 64u + k, 64, ulong2(0), true);
    \\            #pragma unroll
    \\            for (uint mr = 0u; mr < ROUTES / 8u; ++mr) {
    \\                simdgroup_matrix<bfloat, 8, 8> left;
    \\                simdgroup_load(left, activations + mr * 8u * 64u + k, 64);
    \\                simdgroup_multiply_accumulate(accumulator[mr], left, right, accumulator[mr]);
    \\            }
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    #pragma unroll
    \\    for (uint mr = 0u; mr < ROUTES / 8u; ++mr)
    \\        simdgroup_store(accumulator[mr], results + mr * 8u * 32u + warp * 8u, 32);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint at = tid; at < count * 32u; at += 128u) {
    \\        const uint destination = count == 1u ? route : entry[1u + at / 32u];
    \\        output[ulong(destination) * p.output_width + column + at % 32u] = bfloat(results[at]);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_bf16_mma16
    \\kernel void antfly_routed_block_scaled_bf16_mma16(
    \\    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]], device const uint *groups [[buffer(7)]],
    \\    constant RoutedBlockScaledParams &p [[buffer(8)]],
    \\    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    \\    uint warp [[simdgroup_index_in_threadgroup]]
    \\) {
    \\    threadgroup bfloat activations[16 * 64];
    \\    alignas(8) threadgroup bfloat weight_tile[32 * 64];
    \\    threadgroup float results[16 * 32];
    \\    antfly_routed_matrix_projection<false>(input, values, scales, expert_ids, outer_amax, outer_denominator,
    \\        output, groups, p, group, tid, warp, activations, weight_tile, results);
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_bf16_mma16_nvfp4_vector
    \\kernel void antfly_routed_block_scaled_bf16_mma16_nvfp4_vector(
    \\    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]], device const uint *groups [[buffer(7)]],
    \\    constant RoutedBlockScaledParams &p [[buffer(8)]],
    \\    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    \\    uint warp [[simdgroup_index_in_threadgroup]]
    \\) {
    \\    alignas(8) threadgroup bfloat activations[16 * 64];
    \\    alignas(8) threadgroup bfloat weight_tile[32 * 64];
    \\    threadgroup float results[16 * 32];
    \\    const uint count = groups[ulong(group.y) * 17u];
    \\    if (count <= 8u) {
    \\        antfly_routed_matrix_projection<true, 8u>(input, values, scales, expert_ids, outer_amax, outer_denominator,
    \\            output, groups, p, group, tid, warp, activations, weight_tile, results);
    \\    } else {
    \\        antfly_routed_matrix_projection<true>(input, values, scales, expert_ids, outer_amax, outer_denominator,
    \\            output, groups, p, group, tid, warp, activations, weight_tile, results);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_bf16_nvfp4_vector16
    \\kernel void antfly_routed_block_scaled_bf16_nvfp4_vector16(
    \\    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]], constant RoutedBlockScaledParams &p [[buffer(7)]],
    \\    uint2 group [[threadgroup_position_in_grid]], uint warp [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    const uint col = group.x * 8u + warp * 2u;
    \\    const uint row = group.y;
    \\    const uint expert = expert_ids[row];
    \\    if (col >= p.output_width) return;
    \\    const ulong output_index = ulong(row) * p.output_width + col;
    \\    const bool second = col + 1u < p.output_width;
    \\    if (expert >= p.expert_count) {
    \\        if (lane == 0u) {
    \\            output[output_index] = bfloat(0.0f);
    \\            if (second) output[output_index + 1u] = bfloat(0.0f);
    \\        }
    \\        return;
    \\    }
    \\    const ulong w_row = ulong(expert) * p.output_width + col;
    \\    const device ushort *weight = reinterpret_cast<const device ushort *>(values + w_row * (p.input_width / 2u));
    \\    const device uchar *weight_scales = scales + w_row * (p.input_width / 16u);
    \\    const device bfloat4 *activation = reinterpret_cast<const device bfloat4 *>(input + ulong(row / p.input_repeat) * p.input_width);
    \\    const float outer = outer_amax[expert] / outer_denominator[0];
    \\    constexpr uint lane_width = 16u;
    \\    const device ushort *weight2 = weight + (second ? p.input_width / 4u : 0u);
    \\    const device uchar *scale2 = weight_scales + (second ? p.input_width / 16u : 0u);
    \\    float4 acc = 0.0f, acc2 = 0.0f;
    \\    for (uint start = lane * lane_width; start < p.input_width; start += 32u * lane_width) {
    \\        const float scale = antfly_routed_decode_e4m3_half(weight_scales[start / 16u]);
    \\        const float second_scale = antfly_routed_decode_e4m3_half(scale2[start / 16u]);
    \\        const ushort4 packets = *reinterpret_cast<const device packed_ushort4 *>(weight + start / 4u);
    \\        const ushort4 packets2 = *reinterpret_cast<const device packed_ushort4 *>(weight2 + start / 4u);
    \\        #pragma unroll
    \\        for (uint quartet = 0u; quartet < lane_width / 4u; ++quartet) {
    \\            const uint index = start / 4u + quartet;
    \\            const bfloat4 decoded = antfly_routed_nvfp4_quartet<true>(packets[quartet], scale, outer);
    \\            const float4 x = float4(activation[index]);
    \\            acc = fma(x, float4(decoded), acc);
    \\            acc2 = fma(x, float4(antfly_routed_nvfp4_quartet<true>(packets2[quartet], second_scale, outer)), acc2);
    \\        }
    \\    }
    \\    const float dot = simd_sum((acc.x + acc.y) + (acc.z + acc.w));
    \\    const float dot2 = simd_sum((acc2.x + acc2.y) + (acc2.z + acc2.w));
    \\    if (lane == 0u) {
    \\        output[output_index] = bfloat(dot);
    \\        if (second) output[output_index + 1u] = bfloat(dot2);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_bf16_mma16_mxfp8_vector
    \\kernel void antfly_routed_block_scaled_bf16_mma16_mxfp8_vector(
    \\    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]], device const uint *groups [[buffer(7)]],
    \\    constant RoutedBlockScaledParams &p [[buffer(8)]],
    \\    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    \\    uint warp [[simdgroup_index_in_threadgroup]]
    \\) {
    \\    alignas(8) threadgroup bfloat activations[16 * 64];
    \\    alignas(8) threadgroup bfloat weight_tile[32 * 64];
    \\    threadgroup float results[16 * 32];
    \\    const uint count = groups[ulong(group.y) * 17u];
    \\    if (count <= 8u) {
    \\        antfly_routed_matrix_projection<false, 8u, false, true>(input, values, scales, expert_ids, outer_amax, outer_denominator,
    \\            output, groups, p, group, tid, warp, activations, weight_tile, results);
    \\    } else {
    \\        antfly_routed_matrix_projection<false, 16u, false, true>(input, values, scales, expert_ids, outer_amax, outer_denominator,
    \\            output, groups, p, group, tid, warp, activations, weight_tile, results);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_bf16_mma16_q8_vector
    \\kernel void antfly_routed_block_scaled_bf16_mma16_q8_vector(
    \\    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    \\    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    \\    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    \\    device bfloat *output [[buffer(6)]], device const uint *groups [[buffer(7)]],
    \\    constant RoutedBlockScaledParams &p [[buffer(8)]],
    \\    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    \\    uint warp [[simdgroup_index_in_threadgroup]]
    \\) {
    \\    alignas(8) threadgroup bfloat activations[16 * 64];
    \\    alignas(8) threadgroup bfloat weight_tile[32 * 64];
    \\    threadgroup float results[16 * 32];
    \\    antfly_routed_matrix_projection<false, 16u, true>(input, values, scales, expert_ids, outer_amax, outer_denominator,
    \\        output, groups, p, group, tid, warp, activations, weight_tile, results);
    \\}
    \\
;

test "block-scaled decoders agree with the formats" {
    const sources = .{ cuda_formats_header, metal_source, cuda_nvfp4_header, cuda_mxfp8_header, cuda_swiglu_header };
    inline for (sources) |text| try std.testing.expect(std.mem.indexOf(u8, text, "$") == null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_routed_block_scaled_bf16") != null);
}
