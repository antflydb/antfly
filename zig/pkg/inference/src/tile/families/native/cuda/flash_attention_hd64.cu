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

// native-program:entry antfly_flash_attention_unmasked_f16_hd64_w4
#include <cuda_fp16.h>
// Unmasked token-major attention over width-64 heads with F32 query, key,
// value and output planes ([batch, sequence, heads * 64]). One CTA owns
// Warps * 16 query rows of one head; each warp holds its 16 rows' query
// fragments (pre-scaled, rounded to F16) in registers for the whole key loop.
// Key tiles of 64 are staged once per CTA as F16, keys row-major and values
// transposed, so both products read 32-bit shared words in mma.sync
// m16n8k16 (F16 operands, F32 accumulators) fragment order. The online
// softmax state and the output accumulators stay in F32 registers; the
// probabilities are rounded to F16 for the P*V product. Keys past the end are
// excluded; rows past the end are not written. A row with no finite score
// writes zeros.
__device__ __forceinline__ void antfly_flash_mma_m16n8k16_f16(float* c, const uint32_t* a, const uint32_t* b) {
    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\n"
                 : "+f"(c[0]), "+f"(c[1]), "+f"(c[2]), "+f"(c[3])
                 : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b[0]), "r"(b[1]));
}
__device__ __forceinline__ uint32_t antfly_flash_pack_half2(float lo, float hi) {
    __half2 h = __floats2half2_rn(lo, hi);
    return *reinterpret_cast<uint32_t*>(&h);
}
template <unsigned Warps>
__device__ __forceinline__ void antfly_flash_attention_unmasked_f16_hd64_impl(float* __restrict__ out, const float* __restrict__ q,
    const float* __restrict__ k, const float* __restrict__ v, unsigned seq, unsigned heads, float scale) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    constexpr unsigned D = 64, KT = 64, P = 72; // padded F16 row stride: conflict-free fragment reads
    constexpr unsigned M = Warps * 16;
    __shared__ __align__(16) half ks[KT * P];
    __shared__ __align__(16) half vt[D * P];
    const unsigned tid = threadIdx.x, lane = tid & 31u, warp = tid >> 5u;
    const unsigned qblocks = (seq + M - 1) / M;
    const unsigned qb = blockIdx.x % qblocks, h = (blockIdx.x / qblocks) % heads, b = blockIdx.x / (qblocks * heads);
    const unsigned hidden = heads * D;
    const size_t base = (size_t)b * seq * hidden + h * D;
    const unsigned r0 = qb * M + warp * 16 + lane / 4, r1 = r0 + 8;
    const unsigned c = (lane % 4) * 2;
    uint32_t qa[4][4];
#pragma unroll
    for (unsigned step = 0; step < 4; ++step) {
        const unsigned d0 = step * 16 + c;
        const float2 x0 = r0 < seq ? *reinterpret_cast<const float2*>(q + base + (size_t)r0 * hidden + d0) : make_float2(0, 0);
        const float2 x1 = r1 < seq ? *reinterpret_cast<const float2*>(q + base + (size_t)r1 * hidden + d0) : make_float2(0, 0);
        const float2 x2 = r0 < seq ? *reinterpret_cast<const float2*>(q + base + (size_t)r0 * hidden + d0 + 8) : make_float2(0, 0);
        const float2 x3 = r1 < seq ? *reinterpret_cast<const float2*>(q + base + (size_t)r1 * hidden + d0 + 8) : make_float2(0, 0);
        qa[step][0] = antfly_flash_pack_half2(x0.x * scale, x0.y * scale);
        qa[step][1] = antfly_flash_pack_half2(x1.x * scale, x1.y * scale);
        qa[step][2] = antfly_flash_pack_half2(x2.x * scale, x2.y * scale);
        qa[step][3] = antfly_flash_pack_half2(x3.x * scale, x3.y * scale);
    }
    float o[8][4];
#pragma unroll
    for (unsigned i = 0; i < 8; ++i) o[i][0] = o[i][1] = o[i][2] = o[i][3] = 0.f;
    float m0 = -INFINITY, m1 = -INFINITY, l0 = 0.f, l1 = 0.f;
    for (unsigned key0 = 0; key0 < seq; key0 += KT) {
        __syncthreads();
        for (unsigned i = tid; i < KT * D / 4; i += Warps * 32) {
            const unsigned row = i / (D / 4), d = (i % (D / 4)) * 4, key = key0 + row;
            float4 kv = make_float4(0, 0, 0, 0), vv = make_float4(0, 0, 0, 0);
            if (key < seq) {
                kv = *reinterpret_cast<const float4*>(k + base + (size_t)key * hidden + d);
                vv = *reinterpret_cast<const float4*>(v + base + (size_t)key * hidden + d);
            }
            *reinterpret_cast<uint32_t*>(ks + row * P + d) = antfly_flash_pack_half2(kv.x, kv.y);
            *reinterpret_cast<uint32_t*>(ks + row * P + d + 2) = antfly_flash_pack_half2(kv.z, kv.w);
            vt[(d + 0) * P + row] = __float2half_rn(vv.x);
            vt[(d + 1) * P + row] = __float2half_rn(vv.y);
            vt[(d + 2) * P + row] = __float2half_rn(vv.z);
            vt[(d + 3) * P + row] = __float2half_rn(vv.w);
        }
        __syncthreads();
        float s[8][4];
#pragma unroll
        for (unsigned n = 0; n < 8; ++n) {
            s[n][0] = s[n][1] = s[n][2] = s[n][3] = 0.f;
#pragma unroll
            for (unsigned step = 0; step < 4; ++step) {
                uint32_t frag[2];
                const half* kp = ks + (n * 8 + lane / 4) * P + step * 16 + c;
                frag[0] = *reinterpret_cast<const uint32_t*>(kp);
                frag[1] = *reinterpret_cast<const uint32_t*>(kp + 8);
                antfly_flash_mma_m16n8k16_f16(s[n], qa[step], frag);
            }
        }
        if (key0 + KT > seq) {
#pragma unroll
            for (unsigned n = 0; n < 8; ++n) {
                const unsigned key = key0 + n * 8 + c;
                if (key >= seq) { s[n][0] = -INFINITY; s[n][2] = -INFINITY; }
                if (key + 1 >= seq) { s[n][1] = -INFINITY; s[n][3] = -INFINITY; }
            }
        }
        float next0 = m0, next1 = m1;
#pragma unroll
        for (unsigned n = 0; n < 8; ++n) {
            next0 = fmaxf(next0, fmaxf(s[n][0], s[n][1]));
            next1 = fmaxf(next1, fmaxf(s[n][2], s[n][3]));
        }
        next0 = fmaxf(next0, __shfl_xor_sync(0xffffffff, next0, 1));
        next0 = fmaxf(next0, __shfl_xor_sync(0xffffffff, next0, 2));
        next1 = fmaxf(next1, __shfl_xor_sync(0xffffffff, next1, 1));
        next1 = fmaxf(next1, __shfl_xor_sync(0xffffffff, next1, 2));
        // A row with no finite score so far keeps a zero state.
        const float base0 = isfinite(next0) ? next0 : 0.f, base1 = isfinite(next1) ? next1 : 0.f;
        const float a0 = expf(m0 - base0), a1 = expf(m1 - base1);
        m0 = next0;
        m1 = next1;
        float sum0 = 0.f, sum1 = 0.f;
        uint32_t pa[4][4];
#pragma unroll
        for (unsigned n = 0; n < 8; ++n) {
            const float p0 = expf(s[n][0] - base0), p1 = expf(s[n][1] - base0);
            const float p2 = expf(s[n][2] - base1), p3 = expf(s[n][3] - base1);
            sum0 += p0 + p1;
            sum1 += p2 + p3;
            pa[n / 2][(n & 1) * 2 + 0] = antfly_flash_pack_half2(p0, p1);
            pa[n / 2][(n & 1) * 2 + 1] = antfly_flash_pack_half2(p2, p3);
        }
        l0 = l0 * a0 + sum0;
        l1 = l1 * a1 + sum1;
#pragma unroll
        for (unsigned i = 0; i < 8; ++i) {
            o[i][0] *= a0; o[i][1] *= a0;
            o[i][2] *= a1; o[i][3] *= a1;
        }
#pragma unroll
        for (unsigned step = 0; step < 4; ++step) {
#pragma unroll
            for (unsigned n = 0; n < 8; ++n) {
                uint32_t frag[2];
                const half* vp = vt + (n * 8 + lane / 4) * P + step * 16 + c;
                frag[0] = *reinterpret_cast<const uint32_t*>(vp);
                frag[1] = *reinterpret_cast<const uint32_t*>(vp + 8);
                antfly_flash_mma_m16n8k16_f16(o[n], pa[step], frag);
            }
        }
    }
    l0 += __shfl_xor_sync(0xffffffff, l0, 1);
    l0 += __shfl_xor_sync(0xffffffff, l0, 2);
    l1 += __shfl_xor_sync(0xffffffff, l1, 1);
    l1 += __shfl_xor_sync(0xffffffff, l1, 2);
    const float i0 = l0 > 0.f ? 1.f / l0 : 0.f, i1 = l1 > 0.f ? 1.f / l1 : 0.f;
#pragma unroll
    for (unsigned n = 0; n < 8; ++n) {
        const unsigned d = n * 8 + c;
        if (r0 < seq) *reinterpret_cast<float2*>(out + base + (size_t)r0 * hidden + d) = make_float2(o[n][0] * i0, o[n][1] * i0);
        if (r1 < seq) *reinterpret_cast<float2*>(out + base + (size_t)r1 * hidden + d) = make_float2(o[n][2] * i1, o[n][3] * i1);
    }
#else
    (void)out; (void)q; (void)k; (void)v; (void)seq; (void)heads; (void)scale;
#endif
}
extern "C" __global__ __launch_bounds__(128) void antfly_flash_attention_unmasked_f16_hd64_w4(float* out,
    const float* q, const float* k, const float* v, unsigned seq, unsigned heads, float scale) {
    antfly_flash_attention_unmasked_f16_hd64_impl<4>(out, q, k, v, seq, heads, scale);
}
// native-program:entry antfly_flash_attention_unmasked_f16_hd64_w8
extern "C" __global__ __launch_bounds__(256) void antfly_flash_attention_unmasked_f16_hd64_w8(float* out,
    const float* q, const float* k, const float* v, unsigned seq, unsigned heads, float scale) {
    antfly_flash_attention_unmasked_f16_hd64_impl<8>(out, q, k, v, seq, heads, scale);
}
