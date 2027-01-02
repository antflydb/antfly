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

//! Merged LoRA export into GGUF blocks for CUDA (`merged_lora_q8`): one warp
//! per 32-column block adds the scaled low-rank product to the BF16 base in the
//! original merge order, then quantizes to Q8_0 with the original scale or to
//! Q4_K, recording rows that cannot be represented.
//!
//! Tile codegen writes this source to
//! `pkg/inference/src/ops/cuda/prototypes/merged_lora_q8.cu`;
//! `scripts/regen_cuda_standalone.py` builds `merged_lora_q8.ptx` (CUDA 13.0,
//! compute_80).

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <cuda_fp16.h>
    \\
    \\// One warp owns one 32-column GGUF block. Preserve merge order and
    \\// quantize with the original scale, then decode with the stored FP16 scale.
    \\// Untrained vocabulary padding has no B rows, but belongs in the export.
    \\extern "C" __global__ void antfly_merged_lora_bf16_q8_0(
    \\    const __nv_bfloat16* base, const float* a, const float* b,
    \\    __nv_bfloat16* dense, unsigned char* packed, unsigned* invalid,
    \\    unsigned cols, unsigned trained_rows, unsigned rank, float multiplier,
    \\    unsigned first_block, unsigned blocks) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i / 32 >= blocks) return;
    \\    const unsigned index = first_block * 32 + i;
    \\    const unsigned row = index / cols;
    \\    const unsigned col = index % cols;
    \\    float value = __bfloat162float(base[index]);
    \\    if (row < trained_rows) {
    \\        for (unsigned r = 0; r < rank; ++r)
    \\            value += a[r * cols + col] * b[row * rank + r] * multiplier;
    \\    }
    \\    float peak = fabsf(value);
    \\    for (int d = 16; d; d >>= 1)
    \\        peak = fmaxf(peak, __shfl_xor_sync(0xffffffff, peak, d));
    \\    const float scale = peak == 0 ? 1.f : peak / 127.f;
    \\    const float inv = peak == 0 ? 0.f : 1.f / scale;
    \\    const __half stored = __float2half_rn(scale);
    \\    if (__any_sync(0xffffffff, !isfinite(value) || !isfinite(inv) ||
    \\                               !isfinite(__half2float(stored)))) {
    \\        if ((i & 31) == 0) atomicExch(invalid, 1u);
    \\        return;
    \\    }
    \\    const int q = max(-127, min(127, (int)roundf(value * inv)));
    \\    dense[index] = __float2bfloat16_rn(__half2float(stored) * q);
    \\    if (packed) {
    \\        unsigned char* bytes = packed + (i / 32) * 34;
    \\        if ((i & 31) == 0) {
    \\            const unsigned short bits = __half_as_ushort(stored);
    \\            bytes[0] = bits;
    \\            bytes[1] = bits >> 8;
    \\        }
    \\        bytes[2 + (i & 31)] = (unsigned char)q;
    \\    }
    \\}
    \\
    \\// Match quant_codec.fitQ4KGroup including sequential sums and strict
    \\// improvement. Compiled with --fmad=false. Each lane fits one affine grid.
    \\static __device__ int code(float x, int limit = 15) {
    \\    return __float2int_rn(fminf(fmaxf(x, 0.f), (float)limit));
    \\}
    \\
    \\static __device__ float2 fit_group(const float (&x)[32]) {
    \\    float lo = 0, hi = x[0], ss = 0;
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; i++) {
    \\        lo = fminf(lo, x[i]);
    \\        hi = fmaxf(hi, x[i]);
    \\        ss += x[i] * x[i];
    \\    }
    \\    const float range = hi - lo;
    \\    if (range == 0) return make_float2(0.f, -lo);
    \\    const float rms = sqrtf(ss / 32.f), inv = 15.f / range;
    \\    float scale = 1.f / inv, best = 0, sw = 0, sx = 0;
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; i++) {
    \\        const float w = rms + fabsf(x[i]);
    \\        sw += w;
    \\        sx += w * x[i];
    \\        const float r = scale * code(inv * (x[i] - lo)) + lo - x[i];
    \\        best += w * (r * r);
    \\    }
    \\    #pragma unroll 1
    \\    for (int step = 0; step <= 20; step++) {
    \\        const float inverse = (14.f + 0.1f * step) / range;
    \\        float sq = 0, sqq = 0, sxq = 0, q[32];
    \\        #pragma unroll
    \\        for (int i = 0; i < 32; i++) {
    \\            q[i] = code(inverse * (x[i] - lo));
    \\            const float wq = (rms + fabsf(x[i])) * q[i];
    \\            sq += wq;
    \\            sqq += wq * q[i];
    \\            sxq += wq * x[i];
    \\        }
    \\        const float det = sw * sqq - sq * sq;
    \\        if (det <= 0) continue;
    \\        float d = (sw * sxq - sx * sq) / det;
    \\        float m = (sqq * sx - sq * sxq) / det;
    \\        if (m > 0) { d = sxq / sqq; m = 0; }
    \\        if (d <= 0) continue;
    \\        float err = 0;
    \\        #pragma unroll
    \\        for (int i = 0; i < 32; i++) {
    \\            const float r = d * q[i] + m - x[i];
    \\            err += (rms + fabsf(x[i])) * (r * r);
    \\        }
    \\        if (err < best) { best = err; scale = d; lo = m; }
    \\    }
    \\    return make_float2(scale, -lo);
    \\}
    \\
    \\// Eight lanes own one GGUF block. Use a fixed subgroup mask even when
    \\// neighboring groups finish the variable-length search at different times.
    \\extern "C" __global__ void antfly_merged_lora_bf16_q4_k(
    \\    const __nv_bfloat16* base, const float* a, const float* b,
    \\    __nv_bfloat16* dense, unsigned char* packed, unsigned* invalid,
    \\    unsigned cols, unsigned trained_rows, unsigned rank, float multiplier,
    \\    unsigned first_block, unsigned blocks) {
    \\    const unsigned group = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (group / 8 >= blocks) return;
    \\    const unsigned lane = group % 8, mask = 255u << (group & 24);
    \\    const unsigned start = first_block * 256 + group * 32;
    \\    const unsigned row = start / cols, col = start % cols;
    \\    float x[32];
    \\    bool bad = false;
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; i++) x[i] = __bfloat162float(base[start+i]);
    \\    if (row < trained_rows) {
    \\        for (unsigned r = 0; r < rank; ++r) {
    \\            #pragma unroll
    \\            for (int i = 0; i < 32; i++)
    \\                x[i] += a[r * cols + col + i] * b[row * rank + r] * multiplier;
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; i++)
    \\        bad |= !isfinite(x[i]) || fabsf(x[i]) > 16.f * 63 * 65504;
    \\    if (__any_sync(mask, bad)) {
    \\        if (!lane) atomicExch(invalid, 1u);
    \\        return;
    \\    }
    \\    const float2 fit = fit_group(x);
    \\    float ds = fit.x, dm = fmaxf(0.f, fit.y);
    \\    for (int s = 4; s; s >>= 1) {
    \\        ds = fmaxf(ds, __shfl_xor_sync(mask, ds, s, 8));
    \\        dm = fmaxf(dm, __shfl_xor_sync(mask, dm, s, 8));
    \\    }
    \\    const int sc = ds > 0 ? code(fit.x * (63.f / ds), 63) : 0;
    \\    const int mn = dm > 0 ? code(fit.y * (63.f / dm), 63) : 0;
    \\    const __half d = __float2half_rn(ds / 63.f), m = __float2half_rn(dm / 63.f);
    \\    const float scale = __half2float(d) * sc, offset = __half2float(m) * mn;
    \\    if (__any_sync(mask, !isfinite(scale) || !isfinite(offset))) {
    \\        if (!lane) atomicExch(invalid, 1u);
    \\        return;
    \\    }
    \\    unsigned char* bytes = packed ? packed + (group / 8) * 144 : nullptr;
    \\    if (bytes) {
    \\        if (!lane) {
    \\            bytes[0] = __half_as_ushort(d); bytes[1] = __half_as_ushort(d) >> 8;
    \\            bytes[2] = __half_as_ushort(m); bytes[3] = __half_as_ushort(m) >> 8;
    \\        }
    \\        const int other_sc = __shfl_xor_sync(mask, sc, 4, 8);
    \\        const int other_mn = __shfl_xor_sync(mask, mn, 4, 8);
    \\        if (lane < 4) {
    \\            bytes[4 + lane] = sc | ((other_sc >> 4) << 6);
    \\            bytes[8 + lane] = mn | ((other_mn >> 4) << 6);
    \\        } else bytes[8 + lane] = (sc & 15) | ((mn & 15) << 4);
    \\    }
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; i++) {
    \\        const int q = scale > 0 ? code((x[i] + offset) / scale) : 0;
    \\        dense[start+i] = __float2bfloat16_rn(scale * q - offset);
    \\        if (bytes) {
    \\            const int sibling = __shfl_xor_sync(mask, q, 1, 8);
    \\            if (!(lane & 1)) bytes[16 + lane / 2 * 32 + i] = q | (sibling << 4);
    \\        }
    \\    }
    \\}
    \\
;
