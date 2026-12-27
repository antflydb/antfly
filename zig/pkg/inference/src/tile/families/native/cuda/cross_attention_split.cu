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

// native-program:entry antfly_cross_split_hd64_f32
#include <cuda_fp16.h>
// Dense BSHD layout and KV dtype are static program properties. The key tile
// is 128 over four warps. Scores: eight lanes own a key, each reading eight
// head dimensions with 16-byte loads, folded by three butterfly shuffles.
// P*V: every warp takes every fourth key, each lane two adjacent dimensions,
// and the four warp partials are summed (0+1)+(2+3). The partial layout
// (maximum, weight sum, 64 numerators) is the merge kernel's.
// No runtime dtype/layout switch occurs in the arithmetic body.
template<typename Kv> struct AntflyCrossKvLoad;
template<> struct AntflyCrossKvLoad<float> {
    __device__ static void load8(const float* p, float* out) {
        const float4 a = *reinterpret_cast<const float4*>(p), b = *reinterpret_cast<const float4*>(p + 4);
        out[0] = a.x; out[1] = a.y; out[2] = a.z; out[3] = a.w; out[4] = b.x; out[5] = b.y; out[6] = b.z; out[7] = b.w;
    }
    __device__ static float2 load2(const float* p) { return *reinterpret_cast<const float2*>(p); }
};
template<> struct AntflyCrossKvLoad<__half> {
    __device__ static void load8(const __half* p, float* out) {
        const uint4 raw = *reinterpret_cast<const uint4*>(p);
        const __half2* h = reinterpret_cast<const __half2*>(&raw);
#pragma unroll
        for (int i = 0; i < 4; ++i) { const float2 f = __half22float2(h[i]); out[2 * i] = f.x; out[2 * i + 1] = f.y; }
    }
    __device__ static float2 load2(const __half* p) { return __half22float2(*reinterpret_cast<const __half2*>(p)); }
};
struct AntflyCrossBshd64 {
    __device__ static size_t row(unsigned batch, unsigned token, unsigned tokens, unsigned head, unsigned heads) {
        return ((size_t(batch) * tokens + token) * heads + head) * 64;
    }
};
// `scores` holds KeyTile floats; `weights` holds 2 * KeyTile + 256 (16-byte aligned).
// A CTA owns key tiles blockIdx.y, blockIdx.y + gridDim.y, ... and folds
// them with the online-softmax rescale; a CTA with one tile runs exactly
// the single-tile arithmetic (the first tile is taken, not rescaled), so a
// grid with a tile per CTA is unchanged. `key_words`, when given, holds the
// live key count at word 2 (a planned decode step's device words): the
// grid is then sized for the cache's capacity and the count read here.
template<typename Kv, typename Layout, unsigned KeyTile>
__device__ void antfly_cross_split_hd64_impl(float* partial, const float* q,
    const Kv* k, const Kv* v, const long long* mask,
    unsigned queries, unsigned keys, unsigned heads, unsigned splits,
    const unsigned* key_words, float* scores, float* weights) {
    static_assert(KeyTile == 128, "four-warp key schedule");
    const unsigned t = threadIdx.x, lane = t % 32, warp = t / 32;
    const unsigned h = blockIdx.x % heads, row = blockIdx.x / heads;
    const unsigned b = row / queries, qi = row % queries;
    if (key_words) keys = key_words[2];
    const float* qr = q + Layout::row(b, qi, queries, h, heads);
    const unsigned sub = lane / 8, part = lane % 8;
    float qv[8];
    {
        const float4 a = *reinterpret_cast<const float4*>(qr + part * 8), c = *reinterpret_cast<const float4*>(qr + part * 8 + 4);
        qv[0] = a.x; qv[1] = a.y; qv[2] = a.z; qv[3] = a.w; qv[4] = c.x; qv[5] = c.y; qv[6] = c.z; qv[7] = c.w;
    }
    float maximum = -INFINITY, weight = 0;
    float2 acc = make_float2(0, 0);
    bool first = true;
    for (unsigned start = blockIdx.y * KeyTile; start < keys; start += gridDim.y * KeyTile) {
        if (!first) __syncthreads();
        for (unsigned j = warp * 4 + sub; j < KeyTile; j += 16) {
            const unsigned key = start + j;
            const bool valid = key < keys && (!mask || mask[size_t(b) * keys + key]);
            float dot = 0;
            if (valid) {
                float kv[8];
                AntflyCrossKvLoad<Kv>::load8(k + Layout::row(b, key, keys, h, heads) + part * 8, kv);
#pragma unroll
                for (int i = 0; i < 8; ++i) dot = fmaf(qv[i], kv[i], dot);
            }
            dot += __shfl_xor_sync(0xffffffff, dot, 4);
            dot += __shfl_xor_sync(0xffffffff, dot, 2);
            dot += __shfl_xor_sync(0xffffffff, dot, 1);
            if (part == 0) scores[j] = valid ? dot * 0.125f : -INFINITY;
        }
        __syncthreads();
        float tile_max = scores[t];
        for (unsigned off = 16; off; off >>= 1)
            tile_max = fmaxf(tile_max, __shfl_xor_sync(0xffffffff, tile_max, off));
        if (lane == 0) weights[KeyTile + warp] = tile_max;
        __syncthreads();
        tile_max = fmaxf(fmaxf(weights[KeyTile], weights[KeyTile + 1]), fmaxf(weights[KeyTile + 2], weights[KeyTile + 3]));
        const float tile_weight = isfinite(tile_max) ? expf(scores[t] - tile_max) : 0;
        weights[t] = tile_weight;
        __syncthreads();
        float2 tile_acc = make_float2(0, 0);
        const unsigned limit = min(KeyTile, keys > start ? keys - start : 0u);
        for (unsigned j = warp; j < limit; j += 4) {
            const float w = weights[j];
            const float2 value = AntflyCrossKvLoad<Kv>::load2(v + Layout::row(b, start + j, keys, h, heads) + lane * 2);
            tile_acc.x = fmaf(w, value.x, tile_acc.x);
            tile_acc.y = fmaf(w, value.y, tile_acc.y);
        }
        if (first) {
            maximum = tile_max; weight = tile_weight; acc = tile_acc;
        } else {
            const float joined = fmaxf(maximum, tile_max);
            const float kept = isfinite(maximum) ? expf(maximum - joined) : 0;
            const float added = isfinite(tile_max) ? expf(tile_max - joined) : 0;
            weight = weight * kept + tile_weight * added;
            acc.x = acc.x * kept + tile_acc.x * added;
            acc.y = acc.y * kept + tile_acc.y * added;
            maximum = joined;
        }
        first = false;
    }
    reinterpret_cast<float2*>(weights + 2 * KeyTile)[warp * 32 + lane] = acc;
    for (unsigned off = 16; off; off >>= 1)
        weight += __shfl_down_sync(0xffffffff, weight, off);
    if (lane == 0) scores[warp] = weight;
    __syncthreads();
    float* out = partial + (size_t(blockIdx.x) * splits + blockIdx.y) * 66;
    if (t < 64) {
        const float* sums = weights + 2 * KeyTile;
        out[t + 2] = (sums[t] + sums[64 + t]) + (sums[128 + t] + sums[192 + t]);
    }
    if (t == 0) { out[0] = maximum; out[1] = scores[0] + scores[1] + scores[2] + scores[3]; }
}
extern "C" __global__ void antfly_cross_split_hd64_f32(float* partial,
    const float* q, const float* k, const float* v, const long long* mask,
    unsigned queries, unsigned keys, unsigned heads, unsigned splits, const unsigned* key_words) {
    __shared__ __align__(16) float scores[128], weights[2 * 128 + 256];
    antfly_cross_split_hd64_impl<float, AntflyCrossBshd64, 128>(partial, q, k, v, mask,
        queries, keys, heads, splits, key_words, scores, weights);
}
// native-program:entry antfly_cross_split_hd64_f16
extern "C" __global__ void antfly_cross_split_hd64_f16(float* partial,
    const float* q, const __half* k, const __half* v, const long long* mask,
    unsigned queries, unsigned keys, unsigned heads, unsigned splits, const unsigned* key_words) {
    __shared__ __align__(16) float scores[128], weights[2 * 128 + 256];
    antfly_cross_split_hd64_impl<__half, AntflyCrossBshd64, 128>(partial, q, k, v, mask,
        queries, keys, heads, splits, key_words, scores, weights);
}
// native-program:entry antfly_cross_split_hd64_merge_f32
extern "C" __global__ void antfly_cross_split_hd64_merge_f32(float* out,
    const float* partial, unsigned splits) {
    const unsigned c = threadIdx.x;
    const float* base = partial + size_t(blockIdx.x) * splits * 66;
    float maximum = -INFINITY;
    for (unsigned s = 0; s < splits; ++s) maximum = fmaxf(maximum, base[s * 66]);
    float numerator = 0, denominator = 0;
    for (unsigned s = 0; s < splits; ++s) {
        const float* p = base + s * 66;
        const float scale = isfinite(p[0]) ? expf(p[0] - maximum) : 0;
        numerator += p[c + 2] * scale;
        denominator += p[1] * scale;
    }
    out[size_t(blockIdx.x) * 64 + c] = denominator > 0 ? numerator / denominator : 0;
}
