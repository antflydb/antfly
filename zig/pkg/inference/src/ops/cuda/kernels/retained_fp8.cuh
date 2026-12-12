// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda_fp8.h>
#include <cub/block/block_radix_sort.cuh>

// One persistent row per physical KV head. Both planes use identical geometry.
struct KvRow256 {
    uint8_t data[256];
    half scale[4];
};
struct IndexRow128 {
    uint8_t data[128];
    float scale;
};
static_assert(sizeof(KvRow256) == 264 && sizeof(IndexRow128) == 132);

static __device__ float expand_e4m3(uint8_t value) {
    return __half2float(static_cast<half>(__nv_cvt_fp8_to_halfraw(value, __NV_E4M3)));
}
static __device__ uint8_t pack_e4m3(float value, float scale) {
    return __nv_cvt_float_to_fp8(value / scale, __NV_SATFINITE, __NV_E4M3);
}
extern "C" __global__ void kv_store_e4m3_d256(const float *key, const float *value,
        KvRow256 *keys, KvRow256 *values, const int *position) {
    const int head = blockIdx.x, row = blockIdx.y, d = threadIdx.x;
    const bool is_value = blockIdx.z != 0;
    KvRow256 &out = (is_value ? values : keys)[((*position + row) * 2 + head)];
    float x = (is_value ? value : key)[(row * 2 + head) * 256 + d];
    __shared__ float maxima[8];
    const float m = warp_max(fabsf(x));
    if (!(d % 32)) maxima[d / 32] = m;
    __syncthreads();
    const int first = (d / 64) * 2;
    float peak = fmaxf(maxima[first], maxima[first + 1]);
    half scale = __float2half_rn(peak == 0 ? 1.f : fmaxf(peak / 448.f, 0x1p-24f));
    if (!(d % 64)) out.scale[d / 64] = scale;
    out.data[d] = pack_e4m3(x, __half2float(scale));
}

// Normalize and rotate only after pooling raw keys. Each CTA owns a full row.
static __device__ void index_pack_row(float x, const float *gamma, int position, IndexRow128 *out) {
    const int d = threadIdx.x;
    __shared__ float normalized[128], maxima[4];
    const float y = x * rsqrtf(block_sum(x * x) / 128.f + 1e-6f) * gamma[d];
    normalized[d] = y;
    __syncthreads();
    float rotated = y;
    if (d < 64) {
        float sn, cs;
        sincosf(position * powf(1e7f, -float(d % 32) / 32.f), &sn, &cs);
        rotated = y * cs + (d < 32 ? -sn : sn) * normalized[d ^ 32];
    }
    float peak = warp_max(fabsf(rotated));
    if (!(d % 32)) maxima[d / 32] = peak;
    __syncthreads();
    peak = fmaxf(fmaxf(maxima[0], maxima[1]), fmaxf(maxima[2], maxima[3]));
    const float scale = peak == 0 ? 1.f : peak / 448.f;
    if (d == 0) out->scale = scale;
    out->data[d] = pack_e4m3(rotated, scale);
}
extern "C" __global__ void index_query_e4m3(const float *query, const float *gamma,
        const int *position, IndexRow128 *out) {
    const int row = blockIdx.y, head = blockIdx.x;
    const int index = row * 4 + head;
    index_pack_row(query[index * 128 + threadIdx.x], gamma, *position + row, out + index);
}
extern "C" __global__ void index_pool4_e4m3(const float *raw, const float *tail,
        const float *gamma, const int *position, IndexRow128 *pools, int rows) {
    // First row that completes a pool in this chunk.
    const int end = 3 - (*position % 4) + 4 * blockIdx.x;
    if (end >= rows) return;
    float sum = 0;
    for (int i = end - 3; i <= end; ++i) {
        sum += i < 0 ? tail[((*position + i) % 4) * 128 + threadIdx.x] : raw[i * 128 + threadIdx.x];
    }
    const int start = *position + end - 3;
    index_pack_row(sum * .25f, gamma, start, pools + start / 4);
}
extern "C" __global__ void index_save_tail(const float *raw, float *tail, const int *position, int rows) {
    const int row = rows - 1 - blockIdx.x;
    if (row >= 0) tail[((*position + row) % 4) * 128 + threadIdx.x] = raw[row * 128 + threadIdx.x];
}

extern "C" __global__ void index_relu_scores_e4m3(const IndexRow128 *query, const IndexRow128 *pools,
        const int *position, float *scores, int stride) {
    const int row = blockIdx.y, lane = threadIdx.x % 32;
    const int pool = blockIdx.x * 8 + threadIdx.x / 32;
    const int completed = (*position + row + 1) / 4;
    if (completed <= 512 || pool >= completed) return;
    const IndexRow128 &k = pools[pool];
    float total = 0;
    float keys[4];
    for (int i = 0; i < 4; ++i) keys[i] = expand_e4m3(k.data[lane + i * 32]);
    for (int h = 0; h < 4; ++h) {
        const IndexRow128 &q = query[row * 4 + h];
        float dot = 0;
        for (int i = 0; i < 4; ++i) dot = fmaf(expand_e4m3(q.data[lane + i * 32]), keys[i], dot);
        total += fmaxf(0.f, warp_sum(dot)) * q.scale;
    }
    if (!lane) scores[row * stride + pool] = total * k.scale * rsqrtf(128.f);
}

// Stable radix ordering makes the smaller block ID win a score tie. Padded
// entries sort after every causal score, including genuine zero scores.
template<int Items>
static __device__ void index_top_blocks(const float *scores, int count, int *selected) {
    using Sort = cub::BlockRadixSort<float, 256, Items, int>;
    __shared__ typename Sort::TempStorage scratch;
    int ids[Items];
    float values[Items];
    for (int i = 0; i < Items; ++i) {
        ids[i] = threadIdx.x * Items + i;
        values[i] = ids[i] < count ? scores[ids[i]] : -INFINITY;
    }
    Sort(scratch).SortDescendingBlockedToStriped(values, ids);
    for (int i = 0; i < 2; ++i) selected[i * 256 + threadIdx.x] = ids[i];
}
extern "C" __global__ void index_select512(const float *scores, int stride, const int *position, int *selected) {
    const int row = blockIdx.x, count = (*position + row + 1) / 4;
    if (count <= 512) return;
    scores += row * stride;
    selected += row * 512;
    if (count <= 1024) index_top_blocks<4>(scores, count, selected);
    else if (count <= 2048) index_top_blocks<8>(scores, count, selected);
    else if (count <= 4096) index_top_blocks<16>(scores, count, selected);
    else index_top_blocks<32>(scores, count, selected);
}

// Split the selected keys across CTAs. Every partial consists of an unnormalized
// value sum and its softmax maximum and denominator. No expanded KV plane.
constexpr int split_keys = 128;
struct AttentionPartial { float values[256], maximum, denominator; };
// In prefill several queries share each physical KV row. Accumulate eight
// heads together to reuse its FP8 decode and expose independent FP32 FMAs.
template<int Heads, bool SplitHeads = false>
static __device__ void retained_attention_group(const float *query, const KvRow256 *keys,
        const KvRow256 *values, const int *selected, const int *position, AttentionPartial *partials) {
    const int d = threadIdx.x, lane = d % 32, warp = d / 32;
    const int split = blockIdx.x, first_head = blockIdx.y * Heads, row = blockIdx.z;
    const int end = *position + row + 1, pools = end / 4;
    const int count = min(split_keys, min(pools, 512) * 4 + end % 4 - split * split_keys);
    if (count <= 0) return;
    __shared__ int indices[split_keys];
    __shared__ float weights[Heads][split_keys], maxima[Heads][8];
    if (d < count) {
        const int i = split * split_keys + d;
        const int token = pools <= 512 ? i : i < 2048 ? 4 * selected[row * 512 + i / 4] + i % 4 : pools * 4 + i - 2048;
        indices[d] = token * 2 + first_head / 8;
    }
    __syncthreads();
    query += (row * 16 + first_head) * 256;
    float q[Heads][8], maximum[Heads];
    #pragma unroll
    for (int h = 0; h < Heads; ++h) {
        maximum[h] = -INFINITY;
        #pragma unroll
        for (int i = 0; i < 8; ++i) q[h][i] = query[h * 256 + lane + i * 32];
    }
    for (int t = warp; t < count; t += 8) {
        const KvRow256 &k = keys[indices[t]];
        float dot[Heads] = {};
        #pragma unroll
        for (int i = 0; i < 8; ++i) {
            const float v = expand_e4m3(k.data[lane + i * 32]) * __half2float(k.scale[i / 2]);
            #pragma unroll
            for (int h = 0; h < Heads; ++h) dot[h] = fmaf(q[h][i], v, dot[h]);
        }
        if constexpr (SplitHeads) {
            static_assert(Heads == 8);
            // In the first three XOR stages each lane keeps half the heads and
            // sends its partner the other half. Four neighboring lanes then
            // own one head and finish its original FP32 reduction tree.
            #pragma unroll
            for (int heads = Heads / 2; heads > 0; heads >>= 1) {
                const int offset = heads * 4;
                #pragma unroll
                for (int h = 0; h < heads; ++h) {
                    const float lo = dot[h], hi = dot[h + heads];
                    const float send = (lane & offset) ? lo : hi;
                    dot[h] = ((lane & offset) ? hi : lo) + __shfl_xor_sync(~0u, send, offset);
                }
            }
            dot[0] += __shfl_xor_sync(~0u, dot[0], 2);
            dot[0] += __shfl_xor_sync(~0u, dot[0], 1);
            if (lane % 4 == 0) {
                const float score = dot[0] * .0625f;
                maximum[0] = fmaxf(score, maximum[0]);
                weights[lane / 4][t] = score;
            }
        } else {
            #pragma unroll
            for (int h = 0; h < Heads; ++h) {
                float score = warp_sum(dot[h]) * .0625f;
                maximum[h] = fmaxf(score, maximum[h]);
                if (!lane) weights[h][t] = score;
            }
        }
    }
    if constexpr (SplitHeads) {
        if (lane % 4 == 0) maxima[lane / 4][warp] = maximum[0];
    } else if (!lane) {
        #pragma unroll
        for (int h = 0; h < Heads; ++h) maxima[h][warp] = maximum[h];
    }
    __syncthreads();
    float sums[Heads] = {};
    // One warp owns each head's softmax. Reduce the same 32-key groups and
    // then their lane-zero sums in the original block reduction order.
    if (warp < Heads) {
        const float m = warp_max(lane < 8 ? maxima[warp][lane] : -INFINITY);
        float group_sum = 0.f;
        #pragma unroll
        for (int group = 0; group < split_keys / 32; ++group) {
            const int t = group * 32 + lane;
            const float w = t < count ? expf(weights[warp][t] - m) : 0.f;
            weights[warp][t] = w;
            const float subtotal = __shfl_sync(~0u, warp_sum(w), 0);
            if (lane == group) group_sum = subtotal;
        }
        const float denom = warp_sum(group_sum);
        if (lane == 0) {
            auto &out = partials[((row * 16 + first_head + warp) * gridDim.x) + split];
            out.maximum = m;
            out.denominator = denom;
        }
    }
    __syncthreads();
    auto accumulate_value = [&](int t) {
        const KvRow256 &v = values[indices[t]];
        const float x = expand_e4m3(v.data[d]) * __half2float(v.scale[d / 64]);
        #pragma unroll
        for (int h = 0; h < Heads; ++h) sums[h] = fmaf(weights[h][t], x, sums[h]);
    };
    if constexpr (SplitHeads) {
        #pragma unroll 8
        for (int t = 0; t < count; ++t) accumulate_value(t);
    } else {
        for (int t = 0; t < count; ++t) accumulate_value(t);
    }
    #pragma unroll
    for (int h = 0; h < Heads; ++h)
        partials[((row * 16 + first_head + h) * gridDim.x) + split].values[d] = sums[h];
}
extern "C" __global__ void retained_attention_e4m3(const float *query, const KvRow256 *keys, const KvRow256 *values,
        const int *selected, const int *position, AttentionPartial *partials) {
    if (gridDim.y == 2) return retained_attention_group<8>(query, keys, values, selected, position, partials);
    return retained_attention_group<1>(query, keys, values, selected, position, partials);
}
extern "C" __global__ void retained_attention_e4m3_gqa8_prefill(const float *query, const KvRow256 *keys,
        const KvRow256 *values, const int *selected, const int *position, AttentionPartial *partials) {
    retained_attention_group<8, true>(query, keys, values, selected, position, partials);
}
extern "C" __global__ void retained_attention_finish(const AttentionPartial *partials, const float *gate,
        const int *position, int stride, float *out) {
    const int row = blockIdx.y, index = row * 16 + blockIdx.x, d = threadIdx.x;
    const int end = *position + row + 1;
    const int count = (min(end / 4, 512) * 4 + end % 4 + split_keys - 1) / split_keys;
    partials += index * stride;
    float maximum = -INFINITY;
    for (int i = 0; i < count; ++i) maximum = fmaxf(maximum, partials[i].maximum);
    float sum = 0, denom = 0;
    for (int i = 0; i < count; ++i) {
        float scale = expf(partials[i].maximum - maximum);
        sum = fmaf(scale, partials[i].values[d], sum);
        denom = fmaf(scale, partials[i].denominator, denom);
    }
    out[index * 256 + d] = sum / denom * sigmoid(gate[index * 512 + 256 + d]);
}
extern "C" __global__ void advance_position(int *position, int rows) {
    if (threadIdx.x == 0) *position += rows;
}
