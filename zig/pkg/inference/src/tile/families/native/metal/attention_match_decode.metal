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

// native-program:entry antfly_attention_match_partial_f16
// Ragged, bias- and coverage-aware attention over a fitted (attention
// matched) KV cache: the Metal form of attention_match_decode_kernels.cuh.
// A layer's heads share one ring capacity; head h's rows live at
// [h * capacity, (h + 1) * capacity) of each plane, starting at
// head_start[h] and wrapping. Row r is visible to query position qp when
// r < head_rows[h], coverage_end - 1 <= qp, position <= qp and, with a
// window, position >= qp - (window - 1). Scores are scale * q.k, an
// optional softcap, plus the row's bias. Partials are split-innermost
// [sum p.v (dim), sum p, max], merged by antfly_attention_match_merge.
// Sentinels are finite and non-finite tests read the exponent bits, so the
// programs hold under either math mode. Every launch uses 256 threads.
struct antfly_attention_match_params {
    uint query_heads, kv_heads, dim, splits;
    uint capacity, rows, first_position, window;
    float scale, softcap;
    uint reserved0, reserved1;
    uint head_rows[64];
    uint head_start[64];
};
constant float antfly_attention_match_floor = -3.402823466e+38f;
template<typename T>
inline void antfly_attention_match_partial(device const float *queries, device const T *keys, device const T *values,
    device const float *bias, device const uint *positions, device const uint *coverage_ends, device float *partials,
    constant antfly_attention_match_params &p, threadgroup float *scores, threadgroup uint *rows_at, threadgroup float *scratch,
    uint tid, uint lane, uint warp, uint split, uint query) {
    const uint kv_head = (query % p.query_heads) / (p.query_heads / p.kv_heads);
    const uint rows = p.head_rows[kv_head], start = p.head_start[kv_head];
    const uint qp = p.first_position + query / p.query_heads;
    const uint first = (p.window != 0u && qp >= p.window - 1u) ? qp - (p.window - 1u) : 0u;
    const ulong head_base = ulong(kv_head) * ulong(p.capacity);
    device const float *q = queries + ulong(query) * p.dim;
    for (uint r = warp; r < 256u; r += 8u) {
        const uint logical = split * 256u + r;
        const uint row = (start + logical) % p.capacity;
        bool visible = logical < rows;
        if (visible) {
            const uint end = coverage_ends[head_base + row], position = positions[head_base + row];
            visible = end != 0u && end - 1u <= qp && position <= qp && (p.window == 0u || position >= first);
        }
        float dot = 0.0f;
        if (visible) {
            device const T *k = keys + (head_base + row) * ulong(p.dim);
            for (uint d = lane; d < p.dim; d += 32u) dot = fma(q[d], float(k[d]), dot);
        }
        dot = simd_sum(dot);
        if (lane == 0u) {
            dot *= p.scale;
            if (p.softcap > 0.0f) dot = p.softcap * tanh(dot / p.softcap);
            scores[r] = visible ? dot + bias[head_base + row] : antfly_attention_match_floor;
            rows_at[r] = visible ? row : 0xffffffffu;
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    scratch[tid] = scores[tid];
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) scratch[tid] = max(scratch[tid], scratch[tid + stride]);
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    const float maximum = scratch[0];
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float probability = (rows_at[tid] == 0xffffffffu || maximum <= -3.0e+38f) ? 0.0f : exp(scores[tid] - maximum);
    scores[tid] = probability;
    scratch[tid] = probability;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) scratch[tid] += scratch[tid + stride];
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    device float *out = partials + (ulong(query) * p.splits + split) * ulong(p.dim + 2u);
    if (tid == 0u) { out[p.dim] = scratch[0]; out[p.dim + 1u] = maximum; }
    for (uint d = tid; d < p.dim; d += 256u) {
        float sum = 0.0f;
        for (uint r = 0u; r < 256u; ++r) {
            const uint row = rows_at[r];
            if (row != 0xffffffffu && scores[r] != 0.0f) sum = fma(scores[r], float(values[(head_base + row) * ulong(p.dim) + d]), sum);
        }
        out[d] = sum;
    }
}
kernel void antfly_attention_match_partial_f16(device const float *queries [[buffer(0)]], device const half *keys [[buffer(1)]],
    device const half *values [[buffer(2)]], device const float *bias [[buffer(3)]], device const uint *positions [[buffer(4)]],
    device const uint *coverage_ends [[buffer(5)]], device float *partials [[buffer(6)]], constant antfly_attention_match_params &p [[buffer(7)]],
    uint tid [[thread_index_in_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint warp [[simdgroup_index_in_threadgroup]],
    uint2 group [[threadgroup_position_in_grid]]) {
    threadgroup float scores[256];
    threadgroup uint rows_at[256];
    threadgroup float scratch[256];
    antfly_attention_match_partial<half>(queries, keys, values, bias, positions, coverage_ends, partials, p, scores, rows_at, scratch, tid, lane, warp, group.x, group.y);
}
kernel void antfly_attention_match_partial_f32(device const float *queries [[buffer(0)]], device const float *keys [[buffer(1)]],
    device const float *values [[buffer(2)]], device const float *bias [[buffer(3)]], device const uint *positions [[buffer(4)]],
    device const uint *coverage_ends [[buffer(5)]], device float *partials [[buffer(6)]], constant antfly_attention_match_params &p [[buffer(7)]],
    uint tid [[thread_index_in_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint warp [[simdgroup_index_in_threadgroup]],
    uint2 group [[threadgroup_position_in_grid]]) {
    threadgroup float scores[256];
    threadgroup uint rows_at[256];
    threadgroup float scratch[256];
    antfly_attention_match_partial<float>(queries, keys, values, bias, positions, coverage_ends, partials, p, scores, rows_at, scratch, tid, lane, warp, group.x, group.y);
}
// One threadgroup per (query row, query head): the log-sum-exp merge of
// its split partials. A row with no visible key writes zeros.
kernel void antfly_attention_match_merge(device const float *partials [[buffer(0)]], device float *output [[buffer(1)]],
    constant antfly_attention_match_params &p [[buffer(2)]], uint tid [[thread_index_in_threadgroup]],
    uint query [[threadgroup_position_in_grid]]) {
    threadgroup float scratch[256];
    const ulong width = ulong(p.dim + 2u);
    device const float *part = partials + ulong(query) * p.splits * width;
    float maximum = antfly_attention_match_floor;
    for (uint s = tid; s < p.splits; s += 256u) maximum = max(maximum, part[s * width + p.dim + 1u]);
    scratch[tid] = maximum;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) scratch[tid] = max(scratch[tid], scratch[tid + stride]);
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    maximum = scratch[0];
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const bool any = maximum > -3.0e+38f;
    float mass = 0.0f;
    if (any) for (uint s = tid; s < p.splits; s += 256u) {
        const float split_max = part[s * width + p.dim + 1u];
        if (split_max > -3.0e+38f) mass += part[s * width + p.dim] * exp(split_max - maximum);
    }
    scratch[tid] = mass;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) scratch[tid] += scratch[tid + stride];
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    mass = scratch[0];
    for (uint d = tid; d < p.dim; d += 256u) {
        float value = 0.0f;
        if (mass > 0.0f) for (uint s = 0u; s < p.splits; ++s) {
            const float split_max = part[s * width + p.dim + 1u];
            if (split_max > -3.0e+38f) value = fma(part[s * width + d], exp(split_max - maximum), value);
        }
        output[ulong(query) * p.dim + d] = mass > 0.0f ? value / mass : 0.0f;
    }
}
// Append `rows` post-RoPE token-major F32 rows to each head's ring at
// (head_start + head_rows + r) % capacity, with bias 0, position
// first_position + r and coverage end position + 1. A non-finite value,
// or one past the F16 range for F16 planes, sets the sticky status and
// writes nothing for that element.
template<typename T>
inline void antfly_attention_match_append(device const float *keys_in, device const float *values_in, device T *keys, device T *values,
    device float *bias, device uint *positions, device uint *coverage_ends, device atomic_uint *status,
    constant antfly_attention_match_params &p, uint i, bool half_range) {
    const uint total = p.rows * p.kv_heads * p.dim;
    if (i >= total) return;
    const uint d = i % p.dim, h = (i / p.dim) % p.kv_heads, r = i / (p.dim * p.kv_heads);
    const float k = keys_in[i], v = values_in[i];
    const bool bad = (as_type<uint>(k) & 0x7f800000u) == 0x7f800000u || (as_type<uint>(v) & 0x7f800000u) == 0x7f800000u ||
        (half_range && (fabs(k) > 65504.0f || fabs(v) > 65504.0f));
    if (bad) { atomic_store_explicit(status, 1u, memory_order_relaxed); return; }
    const uint physical = (p.head_start[h] + p.head_rows[h] + r) % p.capacity;
    const ulong row = ulong(h) * ulong(p.capacity) + physical;
    keys[row * p.dim + d] = T(k);
    values[row * p.dim + d] = T(v);
    if (d == 0u) {
        bias[row] = 0.0f;
        positions[row] = p.first_position + r;
        coverage_ends[row] = p.first_position + r + 1u;
    }
}
kernel void antfly_attention_match_append_f16(device const float *keys_in [[buffer(0)]], device const float *values_in [[buffer(1)]],
    device half *keys [[buffer(2)]], device half *values [[buffer(3)]], device float *bias [[buffer(4)]], device uint *positions [[buffer(5)]],
    device uint *coverage_ends [[buffer(6)]], device atomic_uint *status [[buffer(7)]], constant antfly_attention_match_params &p [[buffer(8)]],
    uint i [[thread_position_in_grid]]) {
    antfly_attention_match_append<half>(keys_in, values_in, keys, values, bias, positions, coverage_ends, status, p, i, true);
}
kernel void antfly_attention_match_append_f32(device const float *keys_in [[buffer(0)]], device const float *values_in [[buffer(1)]],
    device float *keys [[buffer(2)]], device float *values [[buffer(3)]], device float *bias [[buffer(4)]], device uint *positions [[buffer(5)]],
    device uint *coverage_ends [[buffer(6)]], device atomic_uint *status [[buffer(7)]], constant antfly_attention_match_params &p [[buffer(8)]],
    uint i [[thread_position_in_grid]]) {
    antfly_attention_match_append<float>(keys_in, values_in, keys, values, bias, positions, coverage_ends, status, p, i, false);
}
