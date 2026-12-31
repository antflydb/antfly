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

#pragma once

#include <mma.h>
#include "row_program.cuh"

__device__ __forceinline__ void antfly_attention_mma_bf16_k16(float (&c)[4], const unsigned (&a)[4], unsigned b0, unsigned b1) {
    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
        "{%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};"
        : "+f"(c[0]), "+f"(c[1]), "+f"(c[2]), "+f"(c[3])
        : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b0), "r"(b1));
}

// A warp owns both 8-row halves of an unmasked head-major tile. Its
// four-lane rows carry the online denominator, scores and output in
// registers. K16 fragments zero-fill only the final incomplete channel group.
template<unsigned D, unsigned KT, bool Split = false>
__device__ __forceinline__ void antfly_attention_warp_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k, const __nv_bfloat16* v,
    unsigned rows, float* lse, float scale, float log2_scale) {
    static_assert(D % 8 == 0 && KT % 16 == 0);
    if (Split && (rows <= KT || rows > 2 * KT)) return;
    const unsigned lane = threadIdx.x % 32, r = lane / 4, col = (lane % 4) * 2;
    const unsigned qt = (blockIdx.y * (blockDim.x / 32) + threadIdx.x / 32) * 16;
    if (qt >= rows) return;
    const size_t base = (size_t)blockIdx.z * rows;
    constexpr unsigned N = KT / 8, C = D / 8;
    auto pair = [&](const __nv_bfloat16* x, unsigned row, unsigned d) {
        return row < rows && d < D ? *reinterpret_cast<const unsigned*>(x + (base + row) * D + d) : 0u;
    };
    unsigned query[(C + 1) / 2][4];
    #pragma unroll
    for (unsigned d = 0; d < C; d += 2) {
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j)
            query[d / 2][j] = pair(q, qt + r + (j % 2) * 8, (d + j / 2) * 8 + col);
    }
    float sums[2] = {}, maxima[2] = {-INFINITY, -INFINITY}, acc[C][4] = {};
    // A two-part schedule normalizes each tile independently. Keep its
    // first result in F32 until the final log-sum-exp merge.
    float partial[Split ? C : 1][4] = {}, partition[2] = {};
    for (unsigned t = (rows + KT - 1) / KT; t; --t) {
        const unsigned kt = Split ? (2 - t) * KT : (t - 1) * KT;
        if constexpr (Split) {
            #pragma unroll
            for (unsigned h = 0; h < 2; ++h) {
                if (t == 1) {
                    float sum = sums[h];
                    sum += __shfl_xor_sync(0xffffffffu, sum, 2);
                    sum += __shfl_xor_sync(0xffffffffu, sum, 1);
                    partition[h] = __fmaf_rn(maxima[h], scale, __logf(sum));
                    for (unsigned d = 0; d < C; ++d)
                        for (unsigned j = 0; j < 2; ++j)
                            partial[d][2 * h + j] = acc[d][2 * h + j] * (1.0f / sum);
                }
                for (unsigned d = 0; d < C; ++d)
                    for (unsigned j = 0; j < 2; ++j) acc[d][2 * h + j] = 0;
                sums[h] = 0;
                maxima[h] = -INFINITY;
            }
        }
        float score[N][4] = {};
        #pragma unroll
        for (unsigned n = 0; n < N; ++n) {
            const unsigned key = kt + n * 8 + r;
            #pragma unroll
            for (unsigned d = 0; d < C; d += 2)
                antfly_attention_mma_bf16_k16(score[n], query[d / 2], pair(k, key, d * 8 + col), pair(k, key, d * 8 + 8 + col));
        }
        unsigned prob[N / 2][4];
        #pragma unroll
        for (unsigned h = 0; h < 2; ++h) {
            float m = maxima[h];
            #pragma unroll
            for (unsigned n = 0; n < N; ++n) {
                for (unsigned j = 0; j < 2; ++j) {
                    float& x = score[n][2 * h + j];
                    if (kt + 8 * n + col + j >= rows) x = -INFINITY;
                    m = fmaxf(m, x);
                }
            }
            m = fmaxf(m, __shfl_xor_sync(0xffffffffu, m, 2));
            m = fmaxf(m, __shfl_xor_sync(0xffffffffu, m, 1));
            constexpr auto schedule = AntflyAttentionSchedule::FlashBF16;
            const float alpha = antfly_attention_rescale_bf16<schedule>(maxima[h], m, log2_scale);
            maxima[h] = m;
            #pragma unroll
            for (unsigned d = 0; d < C; ++d) {
                acc[d][2 * h] *= alpha;
                acc[d][2 * h + 1] *= alpha;
            }
            #pragma unroll
            for (unsigned n = 0; n < N; ++n) {
                const float a = antfly_attention_exponent_bf16<schedule>(score[n][2 * h], m, log2_scale);
                const float b = antfly_attention_exponent_bf16<schedule>(score[n][2 * h + 1], m, log2_scale);
                sums[h] = (n ? sums[h] + a : __fmaf_rn(sums[h], alpha, a)) + b;
                prob[n / 2][(n % 2) * 2 + h] = __bfloat16_as_ushort(antfly_attention_probability_bf16(a)) |
                    (unsigned(__bfloat16_as_ushort(antfly_attention_probability_bf16(b))) << 16);
            }
        }
        #pragma unroll
        for (unsigned n = 0; n < N; n += 2) {
            #pragma unroll
            for (unsigned d = 0; d < C; ++d) {
                unsigned val[2];
                for (unsigned j = 0; j < 2; ++j) {
                    const unsigned key = kt + (n + j) * 8 + col;
                    const size_t i = (base + key) * D + d * 8 + r;
                    const unsigned lo = key < rows ? __bfloat16_as_ushort(v[i]) : 0u;
                    const unsigned hi = key + 1 < rows ? __bfloat16_as_ushort(v[i + D]) : 0u;
                    val[j] = lo | (hi << 16);
                }
                antfly_attention_mma_bf16_k16(acc[d], prob[n / 2], val[0], val[1]);
            }
        }
    }
    #pragma unroll
    for (unsigned h = 0; h < 2; ++h) {
        float sum = sums[h];
        sum += __shfl_xor_sync(0xffffffffu, sum, 2);
        sum += __shfl_xor_sync(0xffffffffu, sum, 1);
        const unsigned row = qt + r + h * 8;
        if (row >= rows) continue;
        float log_z = __fmaf_rn(maxima[h], scale, __logf(sum));
        float w1 = 0, w2 = 1;
        if constexpr (Split) {
            const float m = fmaxf(partition[h], log_z);
            // Partition merge uses full logf/expf, while each tile uses __logf.
            const float merged = m + logf(expf(partition[h] - m) + expf(log_z - m));
            w1 = expf(partition[h] - merged);
            w2 = expf(log_z - merged);
            log_z = merged;
        }
        if (lse && !col) lse[base + row] = log_z;
        const float inv = 1.0f / sum;
        #pragma unroll
        for (unsigned d = 0; d < C; ++d) {
            for (unsigned j = 0; j < 2; ++j) {
                float& x = acc[d][2 * h + j];
                x *= inv;
                if constexpr (Split) x = __fmaf_rn(x, w2, partial[d][2 * h + j] * w1);
            }
            *reinterpret_cast<__nv_bfloat162*>(out + (base + row) * D + d * 8 + col) = __floats2bfloat162_rn(acc[d][2 * h], acc[d][2 * h + 1]);
        }
    }
}

// Generic BF16 online attention schedules. The policy is an explicit numerical
// descriptor: both use full-K Tensor Core accumulation with their source
// key-block sizes, traversal, row-reduction and normalization ownership.
// RF keeps the scaled F32 output live through the next PV MMA. The legacy
// gmem schedules retain their original tiles, lane mapping and epilogues.
template<AntflyAttentionSchedule Schedule, unsigned Dim, bool PrefixKeys>
struct AntflyAttentionTileTraits {
    static constexpr bool output_in_rf = PrefixKeys;
    static constexpr unsigned query_tile = output_in_rf ? 64 : 16;
    static constexpr unsigned key_tile = output_in_rf ? 64
        : Schedule == AntflyAttentionSchedule::FlashBF16 ? 64 : 128;
    static_assert(!output_in_rf || (Schedule == AntflyAttentionSchedule::EfficientBF16 && Dim == 64),
                  "RF prefix schedule requires BF16 HD64");
};
template<AntflyAttentionSchedule Schedule, unsigned Dim, bool Split = false, bool PrefixKeys = false>
__device__ __forceinline__ void antfly_attention_block_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k,
    const __nv_bfloat16* v, const long long* mask, unsigned batch,
    unsigned seq, unsigned source_seq, unsigned q_heads, unsigned kv_heads,
    unsigned local_radius, float* partial_output, float* partial_lse, unsigned split_count,
    unsigned query_sequence = 0, float score_scale = 1.0f) {
    using namespace nvcuda;
    using Tile = AntflyAttentionTileTraits<Schedule, Dim, PrefixKeys>;
    static_assert(!PrefixKeys || !Split, "RF prefix attention has no split-output ABI");
    constexpr bool KeepOutputInRF = Tile::output_in_rf;
    constexpr unsigned QT = Tile::query_tile, KT = Tile::key_tile, MMA = 16, THREADS = 128, WARPS = 4;
    constexpr unsigned dim = Dim;
    const unsigned tid = threadIdx.x, warp = tid >> 5, lane = tid & 31;
    const unsigned query_row_base = KeepOutputInRF ? warp * MMA : 0;
    // The unscaled efficient schedule uses its original single-argument
    // log2 conversion. Keep the static scale on the scaled paths only.
    const bool scaled = KeepOutputInRF ||
        (Schedule == AntflyAttentionSchedule::EfficientBF16 && score_scale != 1.0f);
    const float log2_scale = scaled ? __fmul_rn(score_scale, 1.4426950408889634074f) : 1.0f;
    const unsigned qh = blockIdx.x, qt = blockIdx.y * QT;
    const unsigned b = Split ? blockIdx.z % batch : blockIdx.z;
    const unsigned split = Split ? blockIdx.z / batch : 0;
    if (blockDim.x != THREADS || b >= batch || qh >= q_heads || qt >= seq || source_seq == 0 || source_seq > seq ||
        (!PrefixKeys && ((dim != 256 && dim != 512) || (kv_heads != 1 && kv_heads != 2)))) return;
    // Prefix keys do not imply invalid padded query rows. Keep independent
    // extents while reusing the same BSHD loads and Efficient K8 arithmetic.
    const unsigned query_limit = PrefixKeys ? query_sequence : source_seq;
    if (PrefixKeys && (dim != 64 || kv_heads != q_heads || query_limit == 0 || query_limit > seq)) return;
    const unsigned valid_rows = min(QT, seq - qt), kvh = qh * kv_heads / q_heads;
    extern __shared__ unsigned char storage[];
    __nv_bfloat16* qs = reinterpret_cast<__nv_bfloat16*>(storage);
    __nv_bfloat16* kvs = qs + QT * dim;
    // Efficient QK/PV read K/V directly. The gmem schedule overlays QS and
    // dead scores with previous output. RF instead keeps QS immutable and
    // carries output in registers, so it needs no overlay padding.
    constexpr unsigned KV_BYTES = KeepOutputInRF ? 0 : Schedule == AntflyAttentionSchedule::FlashBF16
        ? MMA * dim * 2
        : (QT * dim * 4 > QT * dim * 2 + QT * KT * 4
            ? QT * dim * 4 - QT * dim * 2 - QT * KT * 4 : 0);
    float* scores = reinterpret_cast<float*>(reinterpret_cast<unsigned char*>(kvs) + KV_BYTES);
    __nv_bfloat16* probs = reinterpret_cast<__nv_bfloat16*>(scores + QT * KT);
    float* running_max = reinterpret_cast<float*>(probs + QT * KT);
    float* running_sum = running_max + QT; // Four Flash partials, one efficient sum.
    float* alpha = running_sum + QT * 4;
    for (unsigned i = tid; i < QT * dim; i += THREADS) {
        const unsigned row = i / dim, d = i % dim;
        const bool live = row < valid_rows && qt + row < query_limit && (!mask || mask[(size_t)b * seq + qt + row]);
        qs[i] = live ? q[(((size_t)b * seq + qt + row) * q_heads + qh) * dim + d]
                     : __float2bfloat16_rn(0.0f);
    }
    if (tid < QT) running_max[tid] = -INFINITY;
    // Keep the legacy row phase literally predicated by the original tid.
    // Only RF introduces a second row pass. Its local tid shadows the outer
    // lane for this phase alone; threadIdx.x avoids self-initialization.
#define ANTFLY_BF16_ATTENTION_ROW_PHASE(...) \
    if constexpr (!KeepOutputInRF) { \
        if (tid < QT * 4) { __VA_ARGS__ } \
    } else { \
        _Pragma("unroll") \
        for (unsigned row_pass = 0; row_pass < (QT * 4 + THREADS - 1) / THREADS; ++row_pass) { \
            const unsigned tid = threadIdx.x + row_pass * THREADS; \
            if (tid < QT * 4) { __VA_ARGS__ } \
        } \
    }
    ANTFLY_BF16_ATTENTION_ROW_PHASE(running_sum[tid] = 0.0f;);
    __syncthreads();
    float out_frag[8][2][4] = {};
    const unsigned fragments = KeepOutputInRF ? dim / MMA : dim / (MMA * WARPS);
    unsigned first = 0, last = source_seq;
    if (local_radius) {
        first = qt > local_radius ? qt - local_radius : 0;
        last = min(source_seq, qt + valid_rows + local_radius);
    }
    first = (first / KT) * KT;
    if (Split) {
        const unsigned blocks = (source_seq + KT - 1) / KT;
        const unsigned per_split = (blocks + split_count - 1) / split_count;
        first = max(first, split * per_split * KT);
        last = min(last, min(blocks, (split + 1) * per_split) * KT);
    }
    first = min(first, ((last + KT - 1) / KT) * KT);
    const unsigned tiles = (last + KT - 1) / KT - first / KT;
    for (unsigned tile = 0; tile < tiles; ++tile) {
        const unsigned kt = first + (Schedule == AntflyAttentionSchedule::FlashBF16 ? tiles - 1 - tile : tile) * KT;
        // Only the gmem schedule overlays QS with previous output. RF keeps
        // the original BF16 queries live in shared memory across key blocks.
        if (Schedule == AntflyAttentionSchedule::EfficientBF16 && !KeepOutputInRF) {
            for (unsigned i = tid; i < QT * dim; i += THREADS) {
                const unsigned row = i / dim, d = i % dim;
                const bool live = row < valid_rows && qt + row < query_limit && (!mask || mask[(size_t)b * seq + qt + row]);
                qs[i] = live ? q[(((size_t)b * seq + qt + row) * q_heads + qh) * dim + d]
                             : __float2bfloat16_rn(0.0f);
            }
            __syncthreads();
        }
        // Each warp owns independent 16-key score columns. Every score keeps
        // its original full ordered K8/K16 accumulator; no split-K summation.
        if (Schedule == AntflyAttentionSchedule::EfficientBF16) {
            for (unsigned sub = KeepOutputInRF ? 0 : warp * MMA; sub < KT; sub += KeepOutputInRF ? MMA : WARPS * MMA) {
                float sf[2][4] = {};
                #pragma unroll
                for (unsigned d = 0; d < dim; d += 8) {
                    const unsigned row = lane / 4, column = (lane % 4) * 2;
                    const unsigned a0 = *reinterpret_cast<const unsigned*>(qs + (query_row_base + row) * dim + d + column);
                    const unsigned a1 = *reinterpret_cast<const unsigned*>(qs + (query_row_base + row + 8) * dim + d + column);
                    #pragma unroll
                    for (unsigned half = 0; half < 2; ++half) {
                        const unsigned key = kt + sub + half * 8 + row;
                        const bool live = key < source_seq && (!mask || mask[(size_t)b * seq + key]);
                        const unsigned b0 = live
                            ? *reinterpret_cast<const unsigned*>(k + (((size_t)b * seq + key) * kv_heads + kvh) * dim + d + column)
                            : 0u;
                        antfly_attention_mma_bf16_k8(sf[half], a0, a1, b0);
                    }
                }
                #pragma unroll
                for (unsigned half = 0; half < 2; ++half) {
                    #pragma unroll
                    for (unsigned i = 0; i < 4; ++i) {
                        const unsigned row = lane / 4 + (i >= 2 ? 8 : 0);
                        const unsigned col = half * 8 + (lane % 4) * 2 + (i & 1);
                        scores[(query_row_base + row) * KT + sub + col] = sf[half][i];
                    }
                }
            }
            __syncthreads();
        } else {
            for (unsigned sub = 0; sub < KT; sub += MMA) {
                for (unsigned i = tid; i < MMA * dim; i += THREADS) {
                    const unsigned key = kt + sub + i / dim, d = i % dim;
                    const bool live = key < source_seq && (!mask || mask[(size_t)b * seq + key]);
                    kvs[i] = live ? k[(((size_t)b * seq + key) * kv_heads + kvh) * dim + d]
                                  : __float2bfloat16_rn(0.0f);
                }
                __syncthreads();
                if (warp == 0) {
                wmma::fragment<wmma::accumulator, 16, 16, 16, float> sf;
                wmma::fill_fragment(sf, 0.0f);
                #pragma unroll
                for (unsigned d = 0; d < dim; d += MMA) {
                    wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> af;
                    wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> bf;
                    wmma::load_matrix_sync(af, qs + d, dim);
                    wmma::load_matrix_sync(bf, kvs + d, dim);
                    wmma::mma_sync(sf, af, bf, sf);
                }
                wmma::store_matrix_sync(scores + sub, sf, KT, wmma::mem_row_major);
                }
                __syncthreads();
            }
        }
        // Tensor Core accumulator columns belong to four adjacent lanes:
        // lane c visits 2*c,2*c+1,2*c+8,2*c+9,... in that exact order.
        ANTFLY_BF16_ATTENTION_ROW_PHASE(
            const unsigned row = tid / 4, c = tid % 4, query = qt + row;
            float maximum = -INFINITY;
            for (unsigned n = 0; n < KT / 8; ++n) {
                for (unsigned half = 0; half < 2; ++half) {
                    const unsigned col = n * 8 + c * 2 + half, key = kt + col;
                    const bool live = row < valid_rows && query < query_limit && key < source_seq &&
                        (!mask || (mask[(size_t)b * seq + query] && mask[(size_t)b * seq + key])) &&
                        (!local_radius || (key <= query + local_radius && query <= key + local_radius));
                    float score = live ? scores[row * KT + col] : -INFINITY;
                    // The already-published BF16 Q may carry a prescale. Scale
                    // the completed F32 dot, never round Q again or normalize P.
                    if (scaled) score = __fmul_rn(score, log2_scale);
                    else if (Schedule == AntflyAttentionSchedule::EfficientBF16) score = antfly_attention_log2_score(score);
                    scores[row * KT + col] = score;
                    maximum = fmaxf(maximum, score);
                }
            }
            maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu, maximum, 2));
            maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu, maximum, 1));
            const float previous = running_max[row], next = fmaxf(previous, maximum);
            const float scale = isfinite(previous) ? antfly_attention_rescale_bf16<Schedule>(previous, next, 1.4426950408889634074f) : 0.0f;
            const float previous_sum = Schedule == AntflyAttentionSchedule::FlashBF16 ? running_sum[tid] : 0.0f;
            float sum = 0.0f;
            float efficient_sums[4] = {};
            for (unsigned n = 0; n < KT / 8; ++n) {
                for (unsigned half = 0; half < 2; ++half) {
                    const unsigned col = n * 8 + c * 2 + half;
                    const float score = scores[row * KT + col];
                    const float p = isfinite(score) ? antfly_attention_exponent_bf16<Schedule>(score, next, 1.4426950408889634074f) : 0.0f;
                    probs[row * KT + col] = antfly_attention_probability_bf16(p);
                    if (Schedule == AntflyAttentionSchedule::FlashBF16) {
                        // The original nonfirst-tile row reduction contracts
                        // rescale-old + first-probability as one F32 FMA.
                        // Later probabilities keep their sequential additions.
                        if (n == 0 && half == 0) sum = tile == 0 ? p : __fmaf_rn(previous_sum, scale, p);
                        else sum += p;
                    } else efficient_sums[col / 32] += p;
                }
            }
            if (Schedule == AntflyAttentionSchedule::FlashBF16) running_sum[tid] = sum;
            else {
                float total = __fmul_rn(running_sum[row * 4], scale);
                _Pragma("unroll")
                for (unsigned n = 0; n < KT / 32; ++n) {
                    float part = efficient_sums[n];
                    part += __shfl_xor_sync(0xffffffffu, part, 1);
                    part += __shfl_xor_sync(0xffffffffu, part, 2);
                    total += part;
                }
                if (c == 0) running_sum[row * 4] = total;
            }
            if (c == 0) { running_max[row] = next; alpha[row] = scale; }
        );
        __syncthreads();
        #pragma unroll
        for (unsigned f = 0; f < fragments; ++f) {
            for (unsigned half = 0; half < 2; ++half) {
                for (unsigned i = 0; i < 4; ++i) {
                    const unsigned row = query_row_base + (lane >> 2) + (i >= 2 ? 8 : 0);
                    if (Schedule == AntflyAttentionSchedule::FlashBF16) out_frag[f][half][i] *= alpha[row];
                    else if (KeepOutputInRF) {
                        // RF updates the existing F32 accumulator before the
                        // next ordered K8 PV operations, not in an epilogue.
                        if (tile != 0) out_frag[f][half][i] = __fmul_rn(out_frag[f][half][i], alpha[row]);
                    } else {
                        const unsigned col = (warp + f * WARPS) * MMA + half * 8 + (lane % 4) * 2 + (i & 1);
                        reinterpret_cast<float*>(qs)[row * dim + col] = out_frag[f][half][i];
                        out_frag[f][half][i] = 0.0f;
                    }
                }
            }
        }
        if (Schedule == AntflyAttentionSchedule::EfficientBF16 && !KeepOutputInRF) __syncthreads();
        // Both efficient schedules use the same ordered K8 PV body. The gmem
        // schedule reads its previous F32 output from QS after this product;
        // RF supplies the already-rescaled register accumulator directly.
        if (Schedule == AntflyAttentionSchedule::EfficientBF16) {
            const auto* values = reinterpret_cast<const unsigned short*>(v);
            for (unsigned k8 = 0; k8 < KT; k8 += 8) {
                const unsigned row = lane / 4, column = (lane % 4) * 2;
                const unsigned a0 = *reinterpret_cast<const unsigned*>(probs + (query_row_base + row) * KT + k8 + column);
                const unsigned a1 = *reinterpret_cast<const unsigned*>(probs + (query_row_base + row + 8) * KT + k8 + column);
                const unsigned key0 = kt + k8 + column, key1 = key0 + 1;
                const bool live0 = key0 < source_seq && (!mask || mask[(size_t)b * seq + key0]);
                const bool live1 = key1 < source_seq && (!mask || mask[(size_t)b * seq + key1]);
                #pragma unroll
                for (unsigned f = 0; f < fragments; ++f) {
                    const unsigned ot = KeepOutputInRF ? f : warp + f * WARPS;
                    #pragma unroll
                    for (unsigned half = 0; half < 2; ++half) {
                        const unsigned col = ot * MMA + half * 8 + row;
                        const unsigned lo = live0 ? values[(((size_t)b * seq + key0) * kv_heads + kvh) * dim + col] : 0u;
                        const unsigned hi = live1 ? values[(((size_t)b * seq + key1) * kv_heads + kvh) * dim + col] : 0u;
                        antfly_attention_mma_bf16_k8(out_frag[f][half], a0, a1, lo | (hi << 16));
                    }
                }
            }
        } else {
            for (unsigned sub = 0; sub < KT; sub += MMA) {
                for (unsigned i = tid; i < MMA * dim; i += THREADS) {
                    const unsigned key = kt + sub + i / dim, d = i % dim;
                    const bool live = key < source_seq && (!mask || mask[(size_t)b * seq + key]);
                    kvs[i] = live ? v[(((size_t)b * seq + key) * kv_heads + kvh) * dim + d]
                                  : __float2bfloat16_rn(0.0f);
                }
                __syncthreads();
            unsigned pf[4];
            const unsigned pp = __cvta_generic_to_shared(probs + (lane % 16) * KT + sub + (lane / 16) * 8);
            asm volatile("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];"
                : "=r"(pf[0]), "=r"(pf[1]), "=r"(pf[2]), "=r"(pf[3]) : "r"(pp));
            #pragma unroll
            for (unsigned f = 0; f < fragments; ++f) {
                const unsigned ot = warp + f * WARPS;
                unsigned vf[4];
                const unsigned vp = __cvta_generic_to_shared(kvs + (lane % 16) * dim + ot * MMA + (lane / 16) * 8);
                asm volatile("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0,%1,%2,%3}, [%4];"
                    : "=r"(vf[0]), "=r"(vf[1]), "=r"(vf[2]), "=r"(vf[3]) : "r"(vp));
                for (unsigned half = 0; half < 2; ++half) {
                    auto& tf = out_frag[f][half];
                    antfly_attention_mma_bf16_k16(tf, pf, vf[half*2], vf[half*2+1]);
                }
            }
                __syncthreads();
            }
        }
        // Efficient attention keeps each key block's PV accumulator separate.
        // Its epilogue merges the previous F32 output, and applies final
        // normalization to both terms before the last BF16 output store.
        if (Schedule == AntflyAttentionSchedule::EfficientBF16 && !KeepOutputInRF) {
            #pragma unroll
            for (unsigned f = 0; f < fragments; ++f) {
                for (unsigned half = 0; half < 2; ++half) {
                    for (unsigned i = 0; i < 4; ++i) {
                        const unsigned row = (lane >> 2) + (i >= 2 ? 8 : 0);
                        const float denom = running_sum[row * 4];
                        const float scale = kt + KT >= source_seq && denom > 0.0f ? 1.0f / denom : 1.0f;
                        const float beta = scale * alpha[row];
                        const unsigned col = (warp + f * WARPS) * MMA + half * 8 + (lane % 4) * 2 + (i & 1);
                        const float old_output = reinterpret_cast<const float*>(qs)[row * dim + col];
                        // CUTLASS specializes nonfinal epilogues with alpha=1:
                        // rescale-old + new-PV contracts as that exact FMA.
                        // Final normalization instead rounds beta*old before
                        // the alpha*new-PV FMA. Cancellation makes the two
                        // contraction orders observably different in BF16.
                        out_frag[f][half][i] = tile == 0 ? scale * out_frag[f][half][i]
                            : kt + KT >= source_seq
                                ? __fmaf_rn(scale, out_frag[f][half][i], beta * old_output)
                                : __fmaf_rn(alpha[row], old_output, out_frag[f][half][i]);
                    }
                }
            }
        }
        // QS will become queries again on the next tile. Every prior-output
        // read must finish before any warp starts that role transition.
        if (Schedule == AntflyAttentionSchedule::EfficientBF16 && !KeepOutputInRF) __syncthreads();
    }
    // All warps must finish using the shared rescale before alpha becomes
    // the final normalization plane: gmem reads it in its merge, RF before PV.
    // This final barrier also protects a late RF warp's carry rescale.
    if (Schedule == AntflyAttentionSchedule::EfficientBF16) __syncthreads();
    ANTFLY_BF16_ATTENTION_ROW_PHASE(
        const unsigned row = tid / 4;
        float sum = running_sum[tid];
        if (Schedule == AntflyAttentionSchedule::FlashBF16) {
            sum += __shfl_xor_sync(0xffffffffu, sum, 2);
            sum += __shfl_xor_sync(0xffffffffu, sum, 1);
        } else sum = running_sum[row * 4];
        if (tid % 4 == 0) {
            // An explicit local bias still normalizes at the full sequence's
            // final key block in CUTLASS. If we skipped its zero-P tail, retain
            // that separate normalization after the last nonempty PV merge.
            const bool normalized_in_loop = tiles && ((last + KT - 1) / KT) * KT >= source_seq;
            alpha[row] = KeepOutputInRF ? (sum > 0.0f ? 1.0f / sum : 0.0f)
                : Schedule == AntflyAttentionSchedule::EfficientBF16
                    ? (normalized_in_loop || sum <= 0.0f ? 1.0f : 1.0f / sum)
                    : (sum > 0.0f ? 1.0f / sum : 0.0f);
            if (Split && row < valid_rows)
                partial_lse[(((size_t)split * batch + b) * q_heads + qh) * seq + qt + row] = sum > 0.0f ? __fadd_rn(running_max[row], __logf(sum)) : -INFINITY;
            // Efficient scores are in log2 space. Training replays normalized
            // probabilities from the natural-log partition of each live row.
            if (!Split && Schedule == AntflyAttentionSchedule::EfficientBF16 && partial_lse && row < valid_rows)
                partial_lse[((size_t)b * q_heads + qh) * seq + qt + row] = sum > 0.0f
                    ? __fmaf_rn(running_max[row], 0.6931471805599453f, __logf(sum)) : -INFINITY;
        }
    );
#undef ANTFLY_BF16_ATTENTION_ROW_PHASE
    __syncthreads();
    #pragma unroll
    for (unsigned f = 0; f < fragments; ++f) {
        const unsigned ot = KeepOutputInRF ? f : warp + f * WARPS;
        for (unsigned half = 0; half < 2; ++half) {
            for (unsigned i = 0; i < 4; ++i) {
                const unsigned row = query_row_base + (lane >> 2) + (i >= 2 ? 8 : 0), col = half * 8 + (lane % 4) * 2 + (i & 1);
                if (row < valid_rows && ot * MMA + col < dim) {
                    const float result = out_frag[f][half][i] * alpha[row];
                    if (Split)
                        partial_output[((((size_t)split * batch + b) * q_heads + qh) * seq + qt + row) * dim + ot * MMA + col] = result;
                    else out[(((size_t)b * seq + qt + row) * q_heads + qh) * dim + ot * MMA + col] = __float2bfloat16_rn(result);
                }
            }
        }
    }
}
