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

//! Decode attention for one query row over a long cache load.
//!
//! One block serves one head. Each warp scores one key at a time, so a block of
//! 1024 threads scores 32 keys in the time the online kernel scores one. Scores
//! for a chunk of keys stay in shared memory; the chunk is normalized there and
//! its weighted values are joined to the running result with the online softmax
//! rule, so the cache load is not bounded by the chunk size.
//!
//! The family has one variant per cache layout. The dense variant reads
//! contiguous F32 rows. The paged variant reads the generation cache: rows found
//! through the block table, polar4 or F16 keys, and any stored value format.

const program = @import("../../native_program.zig");
const cuda_phases = @import("cuda_phases.zig");

const Variant = struct {
    entry: []const u8,
    parameters: []const u8,
    shared_scores: []const u8,
    storage_guards: []const u8,
    storage_locals: []const u8,
    score: []const u8,
    weight: []const u8,
    value: []const u8,
};

const dense: Variant = .{
    .entry = "antfly_gqa_attention_decode_scalars_wide_f32",
    .parameters = cuda_phases.attention.dense_gqa_parameters ++
        \\
        \\    unsigned int bias_mode,
        \\    const unsigned int* decode_scalars
    ,
    .shared_scores =
    \\    __shared__ float scores[2048];
    ,
    .storage_guards = "",
    .storage_locals =
    \\    const unsigned int kv_hidden = num_kv_heads * head_dim;
    \\    const unsigned int kv_base = (head / (num_heads / num_kv_heads)) * head_dim;
    ,
    .score =
    \\            const float* key = k + (size_t)(chunk + i) * kv_hidden + kv_base;
    \\            float dot = 0.0f;
    \\            for (unsigned int d = lane; d < head_dim; d += 32u) dot += query[d] * key[d];
    ,
    .weight =
    \\            const float weight = expf(scores[i] - chunk_best);
    ,
    .value =
    \\            const float* value = v + (size_t)chunk * kv_hidden + kv_base + dim;
    \\            for (unsigned int i = group; i < count; i += groups) part += scores[i] * value[(size_t)i * kv_hidden];
    ,
};

const paged: Variant = .{
    .entry = "antfly_gqa_attention_decode_turboquant_wide_f32",
    .parameters =
    \\    ANTFLY_CUDA_PAGED_ATTENTION_PARAMS
    ,
    // A logical key outside the block table or the allocation has no row. Its
    // slot keeps the marker so the weight and the value sum both skip it.
    .shared_scores =
    \\    __shared__ float scores[2048];
    \\    __shared__ unsigned int rows[2048];
    ,
    .storage_guards =
    \\ ||
    \\        (format != 0u && format != 2u) ||
    \\        base_key_row_bytes != key_row_bytes ||
    \\        key_row_bytes == 0u ||
    \\        value_row_bytes == 0u
    ,
    .storage_locals =
    \\    const unsigned int kv_head = head / (num_heads / num_kv_heads);
    \\    const unsigned int kv_base = kv_head * head_dim;
    ,
    .score =
    \\            const unsigned int row = antfly_tq_physical_token(chunk + i, block_table, block_count, page_size_tokens, physical_token_capacity);
    \\            if (lane == 0u) rows[i] = row;
    \\            if (row == 0xffffffffu) continue;
    \\            const unsigned char* key = k + tq_row_offset(row, key_row_bytes);
    \\            float dot = 0.0f;
    \\            if (format == 0u) {
    \\                for (unsigned int d = lane; d < head_dim; d += 32u) dot += query[d] * antfly_tq_decode_polar4_at(key, kv_base + d);
    \\            } else {
    \\                for (unsigned int d = lane; d < head_dim; d += 32u) dot += query[d] * antfly_tq_f16_value(key, kv_base + d);
    \\            }
    ,
    .weight =
    \\            const float weight = rows[i] == 0xffffffffu ? 0.0f : expf(scores[i] - chunk_best);
    ,
    .value =
    \\            for (unsigned int i = group; i < count; i += groups) {
    \\                const unsigned int row = rows[i];
    \\                if (row != 0xffffffffu) part += scores[i] * antfly_tq_value_at(v + tq_row_offset(row, value_row_bytes), kv_head, dim, head_dim, value_format);
    \\            }
    ,
};

const template =
    \\extern "C" __global__ void {{entry}}(
    \\{{parameters}}
    \\) {
    \\    (void)attn_or_mask;
    \\    (void)bias;
    \\    if (decode_scalars != 0) {
    \\        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    \\    }
    \\    (void)total_sequence_len;
    \\
    \\    const unsigned int kChunkKeys = 2048u;
    \\{{shared_scores}}
    \\    __shared__ float query[512];
    \\    __shared__ float parts[1024];
    \\    __shared__ float warp_max[32];
    \\    __shared__ float warp_sum[32];
    \\    const unsigned int tid = threadIdx.x, threads = blockDim.x;
    \\    const unsigned int lane = tid & 31u, warp = tid >> 5u, warps = threads >> 5u;
    \\    const unsigned int head = blockIdx.x;
    \\    if (batch != 1u ||
    \\        q_seq_len != 1u ||
    \\        mask_len != 0u ||
    \\        bias_mode != 0u ||
    \\        head >= num_heads ||
    \\        head_dim > 512u ||
    \\        (head_dim & 31u) != 0u ||
    \\        threads < head_dim ||
    \\        threads > 1024u ||
    \\        (threads & 31u) != 0u ||
    \\        num_kv_heads == 0u ||
    \\        (num_heads % num_kv_heads) != 0u{{storage_guards}}) return;
    \\
    \\    const unsigned int query_pos = query_position_offset;
    \\    unsigned int key_start = 0u;
    \\    unsigned int key_end = 0u;
    \\    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
    \\        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    \\    }
    \\{{storage_locals}}
    \\    const unsigned int q_base = head * head_dim;
    \\    const float scale = rsqrtf((float)head_dim);
    \\    // Value accumulation: a group of head_dim threads owns every groups-th key.
    \\    const unsigned int groups = threads / head_dim;
    \\    const unsigned int group = tid / head_dim;
    \\    const unsigned int dim = tid - group * head_dim;
    \\    if (tid < head_dim) query[tid] = q[q_base + tid];
    \\    float acc = 0.0f;
    \\    float denom = 0.0f;
    \\    float best = -3.402823466e+38f;
    \\    __syncthreads();
    \\    for (unsigned int chunk = key_start; chunk < key_end; chunk += kChunkKeys) {
    \\        const unsigned int left = key_end - chunk;
    \\        const unsigned int count = left < kChunkKeys ? left : kChunkKeys;
    \\        float local = -3.402823466e+38f;
    \\        for (unsigned int i = warp; i < count; i += warps) {
    \\{{score}}
    \\            dot = antfly_device_warp_reduce_sum_f32(dot) * scale;
    \\            if (lane == 0u) scores[i] = dot;
    \\            local = fmaxf(local, dot);
    \\        }
    \\        if (lane == 0u) warp_max[warp] = local;
    \\        __syncthreads();
    \\        float chunk_best = warp_max[0];
    \\        for (unsigned int w = 1u; w < warps; ++w) chunk_best = fmaxf(chunk_best, warp_max[w]);
    \\        float sum = 0.0f;
    \\        for (unsigned int i = tid; i < count; i += threads) {
    \\{{weight}}
    \\            scores[i] = weight;
    \\            sum += weight;
    \\        }
    \\        sum = antfly_device_warp_reduce_sum_f32(sum);
    \\        if (lane == 0u) warp_sum[warp] = sum;
    \\        __syncthreads();
    \\        float chunk_sum = 0.0f;
    \\        for (unsigned int w = 0u; w < warps; ++w) chunk_sum += warp_sum[w];
    \\        float part = 0.0f;
    \\        if (group < groups) {
    \\{{value}}
    \\        }
    \\        const float next = fmaxf(best, chunk_best);
    \\        const float carry = expf(best - next);
    \\        const float join = expf(chunk_best - next);
    \\        acc = acc * carry + part * join;
    \\        denom = denom * carry + chunk_sum * join;
    \\        best = next;
    \\        __syncthreads();
    \\    }
    \\    parts[tid] = acc;
    \\    __syncthreads();
    \\    if (tid < head_dim) {
    \\        float total = 0.0f;
    \\        for (unsigned int g = 0u; g < groups; ++g) total += parts[g * head_dim + tid];
    \\        dst[q_base + tid] = denom > 0.0f ? total / denom : 0.0f;
    \\    }
    \\}
    \\
;

pub const source_0 = program.render(template, dense);
pub const source_1 = program.render(template, paged);
