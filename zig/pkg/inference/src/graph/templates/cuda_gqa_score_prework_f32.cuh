// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// Runtime source supplies these phases before embedding the template.
#if !defined(ANTFLY_CAUSAL_KEY_WINDOW_PHASES) || !defined(ANTFLY_DECODE_REPLAY_PHASES)
#include "cuda_attention_scalar_phases.cuh"
#endif
// Exact score prework and chronological online-softmax consumers. Geometry
// specializes statically; serial and tiled schedules retain their own lane
// ownership, scratch capacity, launch admission, and floating-point recurrence.
#ifndef ANTFLY_GQA_SCORE_PREWORK_F32
#define ANTFLY_GQA_SCORE_PREWORK_F32

#define ANTFLY_GQA_SCORE_PARAMS \
    float* scores,\
    const float* q,\
    const unsigned char* k,\
    const unsigned int* block_table,\
    unsigned int batch,\
    unsigned int q_seq_len,\
    unsigned int kv_seq_len,\
    unsigned int num_heads,\
    unsigned int num_kv_heads,\
    unsigned int head_dim,\
    unsigned int query_position_offset,\
    unsigned int kv_position_offset,\
    unsigned int sliding_window,\
    unsigned int total_sequence_len,\
    unsigned int key_row_bytes,\
    unsigned int base_key_row_bytes,\
    unsigned int block_count,\
    unsigned int page_size_tokens,\
    unsigned int format,\
    unsigned int physical_token_capacity,\
    unsigned int score_capacity,\
    unsigned int chunk_size,\
    unsigned int chunk_count,\
    const unsigned int* decode_scalars
#define ANTFLY_GQA_SCORE_ARGS scores, q, k, block_table, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, key_row_bytes, base_key_row_bytes, block_count, page_size_tokens, format, physical_token_capacity, score_capacity, chunk_size, chunk_count, decode_scalars

#define ANTFLY_GQA_SCORE_CONSUMER_PARAMS \
    float* dst,\
    const float* scores,\
    const unsigned char* v,\
    const unsigned int* block_table,\
    unsigned int batch,\
    unsigned int q_seq_len,\
    unsigned int kv_seq_len,\
    unsigned int num_heads,\
    unsigned int num_kv_heads,\
    unsigned int head_dim,\
    unsigned int query_position_offset,\
    unsigned int kv_position_offset,\
    unsigned int sliding_window,\
    unsigned int total_sequence_len,\
    unsigned int value_row_bytes,\
    unsigned int block_count,\
    unsigned int page_size_tokens,\
    unsigned int value_format,\
    unsigned int physical_token_capacity,\
    unsigned int score_capacity,\
    const unsigned int* decode_scalars
#define ANTFLY_GQA_SCORE_CONSUMER_ARGS dst, scores, v, block_table, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, value_row_bytes, block_count, page_size_tokens, value_format, physical_token_capacity, score_capacity, decode_scalars

template<unsigned HeadDim, unsigned Threads, unsigned HeadsPerKv, unsigned MaxHeads, unsigned Chunks, unsigned MaxScores>
__device__ __forceinline__ void antfly_gqa_score_prework(ANTFLY_GQA_SCORE_PARAMS) {
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    if (batch != 1u || q_seq_len != 1u || head_dim != HeadDim || blockDim.x != Threads ||
        score_capacity == 0u || score_capacity > MaxScores || chunk_size == 0u ||
        chunk_count != Chunks || key_row_bytes == 0u || base_key_row_bytes != key_row_bytes ||
        (format != 0u && format != 2u) || num_kv_heads == 0u || num_heads == 0u ||
        (num_heads % num_kv_heads) != 0u || (num_heads / num_kv_heads) > HeadsPerKv ||
        num_heads > MaxHeads) return;
    const unsigned int block = blockIdx.x;
    const unsigned int head = block / chunk_count;
    const unsigned int chunk = block - head * chunk_count;
    if (head >= num_heads) return;
    __shared__ float warp_sums[Threads / 32u];
    const unsigned int lane = threadIdx.x;
    const unsigned int query_pos = query_position_offset;
    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
    const unsigned int visible_count = key_end - key_start;
    if (visible_count > score_capacity) return;
    unsigned int chunk_begin = key_start + chunk * chunk_size;
    unsigned int chunk_end = chunk_begin + chunk_size;
    if (chunk_end > key_end) chunk_end = key_end;
    if (chunk_begin >= chunk_end) return;
    const unsigned int heads_per_group = num_heads / num_kv_heads;
    const unsigned int kv_head = head / heads_per_group;
    const unsigned int q_base = head * head_dim;
    const float scale_input = (float)head_dim;
    float scale;
    asm volatile ("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"(scale_input));
    for (unsigned int ki = chunk_begin; ki < chunk_end; ++ki) {
        const unsigned int physical_token = termite_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
        const bool valid = physical_token != 0xffffffffu;
        const unsigned char* k_row = valid ? k + (size_t)physical_token * key_row_bytes : k;
        float partial = 0.0f;
        if (valid && lane < head_dim) {
            const unsigned int value_index = kv_head * head_dim + lane;
            const float key_value = format == 0u
                ? termite_tq_decode_polar4_at(k_row, value_index)
                : termite_tq_f16_value(k_row, value_index);
            partial = q[q_base + lane] * key_value;
        }
        const float dot = termite_block_reduce_sum_f32(partial, warp_sums);
        if (lane == 0u && valid) scores[(size_t)head * score_capacity + (ki - key_start)] = dot * scale;
    }
    (void)total_sequence_len;
}

// Prefix maxima commute across lanes. The denominator and value sums still
// follow the scalar online recurrence in chronological order.
__device__ __forceinline__ float antfly_gqa_warp_prefix_max(float value) {
    const unsigned int lane = threadIdx.x & 31u;
#pragma unroll
    for (unsigned int offset = 1u; offset < 32u; offset *= 2u) {
        const float previous = __shfl_up_sync(0xffffffffu, value, offset);
        if (lane >= offset) value = fmaxf(value, previous);
    }
    return value;
}

__device__ __forceinline__ void antfly_gqa_online_coefficients(
    const float* scores, const unsigned int* physical_rows, unsigned int count,
    float* group_maxima, float* alpha, float* beta) {
    const unsigned int warp = threadIdx.x / 32u;
    const unsigned int lane = threadIdx.x & 31u;
    const unsigned int warps = blockDim.x / 32u;
    const unsigned int groups = (count + 31u) / 32u;
    const float floor = -3.402823466e+38f;
    for (unsigned int group = warp; group < groups; group += warps) {
        const unsigned int i = group * 32u + lane;
        const float score = i < count && physical_rows[i] != 0xffffffffu ? scores[i] : floor;
        const float maximum = antfly_gqa_warp_prefix_max(score);
        if (lane == 31u) group_maxima[group] = maximum;
    }
    __syncthreads();
    if (warp == 0u) {
        // Propagate the last group's maximum into the next 1,024 keys.
        float carry = floor;
        for (unsigned int base = 0u; base < groups; base += 32u) {
            const unsigned int group = base + lane;
            const float maximum = antfly_gqa_warp_prefix_max(fmaxf(carry, group < groups ? group_maxima[group] : floor));
            const float previous = __shfl_up_sync(0xffffffffu, maximum, 1);
            if (group < groups) group_maxima[group] = lane == 0u ? carry : previous;
            carry = __shfl_sync(0xffffffffu, maximum, 31);
        }
    }
    __syncthreads();
    for (unsigned int group = warp; group < groups; group += warps) {
        const unsigned int i = group * 32u + lane;
        const bool valid = i < count && physical_rows[i] != 0xffffffffu;
        const float score = valid ? scores[i] : floor;
        const float prior_group = group_maxima[group];
        const float maximum = antfly_gqa_warp_prefix_max(fmaxf(prior_group, score));
        const float previous = __shfl_up_sync(0xffffffffu, maximum, 1);
        if (i < count) {
            alpha[i] = valid ? expf((lane == 0u ? prior_group : previous) - maximum) : 1.0f;
            beta[i] = valid ? expf(score - maximum) : 0.0f;
        }
    }
    __syncthreads();
}

template<unsigned HeadDim, unsigned Threads, unsigned HeadsPerKv, unsigned MaxHeads, unsigned MaxScores, bool Tiled>
__device__ __forceinline__ void antfly_gqa_score_consumer(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    const unsigned int head = blockIdx.x;
    const unsigned int output_tile = blockIdx.y;
    if (batch != 1u || q_seq_len != 1u || head >= num_heads ||
        head_dim != HeadDim || blockDim.x != Threads ||
        (Tiled && output_tile >= head_dim / 64u) || value_row_bytes == 0u ||
        (value_format != 0u && value_format != 2u) || score_capacity == 0u || score_capacity > MaxScores || num_kv_heads == 0u ||
        num_heads == 0u || (num_heads % num_kv_heads) != 0u ||
        (num_heads / num_kv_heads) > HeadsPerKv || num_heads > MaxHeads) return;
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    __shared__ float shared_alpha[MaxScores];
    __shared__ float shared_beta[MaxScores];
    const unsigned int tile_lane = threadIdx.x;
    const unsigned int lane = Tiled ? output_tile * 64u + tile_lane : tile_lane;
    const unsigned int query_pos = query_position_offset;
    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
    if (key_start > key_end) key_start = key_end;
    if (key_end - key_start > score_capacity) return;
    const unsigned int heads_per_group = num_heads / num_kv_heads;
    const unsigned int kv_head = head / heads_per_group;
    extern __shared__ unsigned int score_scratch[];
    unsigned int scratch_bytes = 0u;
    if (!Tiled) asm("mov.u32 %0, %%dynamic_smem_size;" : "=r"(scratch_bytes));
    const unsigned int count = key_end - key_start;
    const unsigned int groups = (count + 31u) / 32u;
    const bool parallel = !Tiled && count <= 2560u && scratch_bytes >= (count + groups) * sizeof(unsigned int);
    if (parallel) {
        for (unsigned int i = tile_lane; i < count; i += Threads)
            score_scratch[i] = termite_tq_physical_token(key_start + i, block_table, block_count, page_size_tokens, physical_token_capacity);
        __syncthreads();
        antfly_gqa_online_coefficients(scores + (size_t)head * score_capacity, score_scratch, count,
            reinterpret_cast<float*>(score_scratch + count), shared_alpha, shared_beta);
        if (tile_lane == 0u) {
            float denom = 0.0f;
            for (unsigned int i = 0u; i < count; ++i)
                denom = __fmaf_rn(denom, shared_alpha[i], shared_beta[i]);
            shared_denom = denom;
        }
    } else if (tile_lane == 0u) {
        shared_max_score = -3.402823466e+38f;
        shared_denom = 0.0f;
        for (unsigned int ki = key_start; ki < key_end; ++ki) {
            const unsigned int physical_token = termite_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
            const bool valid = physical_token != 0xffffffffu;
            const unsigned int recurrence_index = ki - key_start;
            if (valid) {
                const float score = scores[(size_t)head * score_capacity + (ki - key_start)];
                const float next_max = fmaxf(shared_max_score, score);
                shared_alpha[recurrence_index] = expf(shared_max_score - next_max);
                shared_beta[recurrence_index] = expf(score - next_max);
                shared_denom = shared_denom * shared_alpha[recurrence_index] + shared_beta[recurrence_index];
                shared_max_score = next_max;
            } else {
                shared_alpha[recurrence_index] = 1.0f;
                shared_beta[recurrence_index] = 0.0f;
            }
        }
    }
    __syncthreads();
    float acc = 0.0f;
    if (lane < head_dim) {
        unsigned int ki = key_start;
        if (!Tiled && parallel && value_format == 2u && count >= 1024u) {
            // Issue independent F16 row loads before the ordered FP32 recurrence.
            constexpr unsigned int rows = 8u;
            const unsigned int column = kv_head * head_dim + lane;
            for (; key_end - ki >= rows; ki += rows) {
                float values[rows], alpha[rows], beta[rows];
                bool present[rows];
#pragma unroll
                for (unsigned int j = 0u; j < rows; ++j) {
                    const unsigned int index = ki - key_start + j;
                    const unsigned int physical = score_scratch[index];
                    present[j] = physical != 0xffffffffu;
                    alpha[j] = shared_alpha[index];
                    beta[j] = shared_beta[index];
                    if (present[j]) {
                        const unsigned char* row = v + (size_t)physical * value_row_bytes;
                        values[j] = termite_tq_f16_value(row, column);
                    }
                }
#pragma unroll
                for (unsigned int j = 0u; j < rows; ++j) {
                    acc *= alpha[j];
                    if (present[j]) acc += beta[j] * values[j];
                }
            }
        }
        for (; ki < key_end; ++ki) {
            const unsigned int physical_token = parallel ? score_scratch[ki - key_start] : termite_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
            const bool valid = physical_token != 0xffffffffu;
            const unsigned int recurrence_index = ki - key_start;
            acc *= shared_alpha[recurrence_index];
            if (valid) {
                const unsigned char* v_row = v + (size_t)physical_token * value_row_bytes;
                const unsigned int value_index = kv_head * head_dim + lane;
                const float value = value_format == 0u
                    ? reinterpret_cast<const float*>(v_row)[value_index]
                    : termite_tq_f16_value(v_row, value_index);
                acc += shared_beta[recurrence_index] * value;
            }
        }
    }
    if (lane < head_dim) dst[head * head_dim + lane] = shared_denom > 0.0f ? acc / shared_denom : 0.0f;
    (void)total_sequence_len;
}

#endif
