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
// A layer's heads share one ring capacity; head h's row metadata (bias,
// positions, coverage ends) lives at [h * capacity, (h + 1) * capacity) of
// each plane, starting at head_start[h] and wrapping. Row r is visible to
// query position qp when r < head_rows[h], coverage_end - 1 <= qp,
// position <= qp and, with a window, position >= qp - (window - 1). Scores
// are scale * q.k, an optional softcap, plus the row's bias. Partials are
// split-innermost [sum p.v (dim), sum p, max], merged by
// antfly_attention_match_merge. Sentinels are finite and non-finite tests
// read the exponent bits, so the programs hold under either math mode.
// Every launch uses 256 threads.
//
// Exact key and value rows of physical row r live at head_exact_base[h] + r
// of the key and value planes. A layer holding rotated (compressed) rows
// instead keeps a per-row index plane: an entry p >= 0 names packed row p
// (rotated4 key: f32 scale and dim/2 nibble codes; int8 value: f32 scale and
// dim bytes), an entry e < 0 names exact row -e - 1. Such a layer's
// compressed rows are a full-history head's prefix spans, never in a ring.
// Packed rows score against the query rotated by the rotated4 transform
// (antfly_attention_match_rotate_queries), as the CUDA kernels do.
struct antfly_attention_match_params {
    uint query_heads, kv_heads, dim, splits;
    uint capacity, rows, first_position, window;
    float scale, softcap;
    uint reserved0, reserved1;
    uint head_rows[64];
    uint head_start[64];
    int head_exact_base[64];
};
constant float antfly_attention_match_floor = -3.402823466e+38f;
// Kept rows one split partial covers (`split_rows` in
// ops/metal/attention_match.zig): short splits give a decode step enough
// threadgroups and shorten the serial value loop.
constant uint antfly_attention_match_tile = 64u;
constant int antfly_attention_match_hidden = -2147483647 - 1;
constant float antfly_attention_match_centroids[16] = {
    -2.73258957099535f, -2.06901722653160f, -1.61804638602210f, -1.25623119734739f,
    -0.94234045648714f, -0.65675911853260f, -0.38804829949038f, -0.12839502985118f,
    0.12839502985118f, 0.38804829949038f, 0.65675911853260f, 0.94234045648714f,
    1.25623119734739f, 1.61804638602210f, 2.06901722653160f, 2.73258957099535f
};
template<typename T, bool PACKED>
inline void antfly_attention_match_partial(device const float *queries, device const float *rotated, device const T *keys, device const T *values,
    device const float *bias, device const uint *positions, device const uint *coverage_ends, device const int *row_index,
    device const uchar *packed_keys, device const uchar *packed_values, device float *partials,
    constant antfly_attention_match_params &p, threadgroup float *scores, threadgroup int *codes, threadgroup float *scratch,
    uint tid, uint lane, uint warp, uint split, uint query) {
    const uint kv_head = (query % p.query_heads) / (p.query_heads / p.kv_heads);
    const uint rows = p.head_rows[kv_head], start = p.head_start[kv_head];
    const uint qp = p.first_position + query / p.query_heads;
    const uint first = (p.window != 0u && qp >= p.window - 1u) ? qp - (p.window - 1u) : 0u;
    const ulong head_base = ulong(kv_head) * ulong(p.capacity);
    const long exact_base = long(p.head_exact_base[kv_head]);
    device const float *q = queries + ulong(query) * p.dim;
    device const float *qr = rotated + ulong(query) * p.dim;
    const ulong key_width = 4ul + ulong(p.dim / 2u), value_width = ulong(p.dim) + 4ul;
    for (uint r = warp; r < antfly_attention_match_tile; r += 8u) {
        const uint logical = split * antfly_attention_match_tile + r;
        const uint row = (start + logical) % p.capacity;
        bool visible = logical < rows;
        if (visible) {
            const uint end = coverage_ends[head_base + row], position = positions[head_base + row];
            visible = end != 0u && end - 1u <= qp && position <= qp && (p.window == 0u || position >= first);
        }
        float dot = 0.0f;
        int code = antfly_attention_match_hidden;
        if (visible) {
            code = PACKED ? row_index[head_base + row] : -int(exact_base + long(row)) - 1;
            if (PACKED && code >= 0) {
                device const uchar *k = packed_keys + ulong(code) * key_width;
                for (uint d = lane; d < p.dim; d += 32u) {
                    const uint nibble = (uint(k[4u + d / 2u]) >> ((d & 1u) * 4u)) & 15u;
                    dot = fma(qr[d], antfly_attention_match_centroids[nibble], dot);
                }
                dot *= *reinterpret_cast<device const float *>(k);
            } else {
                device const T *k = keys + ulong(-(code + 1)) * ulong(p.dim);
                for (uint d = lane; d < p.dim; d += 32u) dot = fma(q[d], float(k[d]), dot);
            }
        }
        dot = simd_sum(dot);
        if (lane == 0u) {
            dot *= p.scale;
            if (p.softcap > 0.0f) dot = p.softcap * tanh(dot / p.softcap);
            scores[r] = visible ? dot + bias[head_base + row] : antfly_attention_match_floor;
            codes[r] = code;
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    scratch[tid] = tid < antfly_attention_match_tile ? scores[tid] : antfly_attention_match_floor;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) scratch[tid] = max(scratch[tid], scratch[tid + stride]);
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    const float maximum = scratch[0];
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float probability = (tid >= antfly_attention_match_tile || codes[tid] == antfly_attention_match_hidden || maximum <= -3.0e+38f) ? 0.0f : exp(scores[tid] - maximum);
    if (tid < antfly_attention_match_tile) scores[tid] = probability;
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
        for (uint r = 0u; r < antfly_attention_match_tile; ++r) {
            const int code = codes[r];
            if (code == antfly_attention_match_hidden || scores[r] == 0.0f) continue;
            float value;
            if (PACKED && code >= 0) {
                device const uchar *v = packed_values + ulong(code) * value_width;
                value = float(as_type<char>(v[4u + d])) * *reinterpret_cast<device const float *>(v);
            } else value = float(values[ulong(-(code + 1)) * ulong(p.dim) + d]);
            sum = fma(scores[r], value, sum);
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
    threadgroup int codes[256];
    threadgroup float scratch[256];
    antfly_attention_match_partial<half, false>(queries, queries, keys, values, bias, positions, coverage_ends, (device const int *)positions,
        (device const uchar *)positions, (device const uchar *)positions, partials, p, scores, codes, scratch, tid, lane, warp, group.x, group.y);
}
kernel void antfly_attention_match_partial_f32(device const float *queries [[buffer(0)]], device const float *keys [[buffer(1)]],
    device const float *values [[buffer(2)]], device const float *bias [[buffer(3)]], device const uint *positions [[buffer(4)]],
    device const uint *coverage_ends [[buffer(5)]], device float *partials [[buffer(6)]], constant antfly_attention_match_params &p [[buffer(7)]],
    uint tid [[thread_index_in_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint warp [[simdgroup_index_in_threadgroup]],
    uint2 group [[threadgroup_position_in_grid]]) {
    threadgroup float scores[256];
    threadgroup int codes[256];
    threadgroup float scratch[256];
    antfly_attention_match_partial<float, false>(queries, queries, keys, values, bias, positions, coverage_ends, (device const int *)positions,
        (device const uchar *)positions, (device const uchar *)positions, partials, p, scores, codes, scratch, tid, lane, warp, group.x, group.y);
}
// The split partials of a layer holding rotated rows: the index plane, the
// packed planes and the rotated queries bind after the ordinary buffers.
kernel void antfly_attention_match_packed_f16(device const float *queries [[buffer(0)]], device const half *keys [[buffer(1)]],
    device const half *values [[buffer(2)]], device const float *bias [[buffer(3)]], device const uint *positions [[buffer(4)]],
    device const uint *coverage_ends [[buffer(5)]], device float *partials [[buffer(6)]], device const int *row_index [[buffer(7)]],
    device const uchar *packed_keys [[buffer(8)]], device const uchar *packed_values [[buffer(9)]], device const float *rotated [[buffer(10)]],
    constant antfly_attention_match_params &p [[buffer(11)]],
    uint tid [[thread_index_in_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint warp [[simdgroup_index_in_threadgroup]],
    uint2 group [[threadgroup_position_in_grid]]) {
    threadgroup float scores[256];
    threadgroup int codes[256];
    threadgroup float scratch[256];
    antfly_attention_match_partial<half, true>(queries, rotated, keys, values, bias, positions, coverage_ends, row_index,
        packed_keys, packed_values, partials, p, scores, codes, scratch, tid, lane, warp, group.x, group.y);
}
kernel void antfly_attention_match_packed_f32(device const float *queries [[buffer(0)]], device const float *keys [[buffer(1)]],
    device const float *values [[buffer(2)]], device const float *bias [[buffer(3)]], device const uint *positions [[buffer(4)]],
    device const uint *coverage_ends [[buffer(5)]], device float *partials [[buffer(6)]], device const int *row_index [[buffer(7)]],
    device const uchar *packed_keys [[buffer(8)]], device const uchar *packed_values [[buffer(9)]], device const float *rotated [[buffer(10)]],
    constant antfly_attention_match_params &p [[buffer(11)]],
    uint tid [[thread_index_in_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint warp [[simdgroup_index_in_threadgroup]],
    uint2 group [[threadgroup_position_in_grid]]) {
    threadgroup float scores[256];
    threadgroup int codes[256];
    threadgroup float scratch[256];
    antfly_attention_match_partial<float, true>(queries, rotated, keys, values, bias, positions, coverage_ends, row_index,
        packed_keys, packed_values, partials, p, scores, codes, scratch, tid, lane, warp, group.x, group.y);
}
inline float antfly_attention_match_sign(uint round, uint d) {
    ulong x = (round != 0u ? 0x24d8a6511b73c409ul : 0x8f3f73b5cf1c9adeul) + ulong(d) * 0x9e3779b97f4a7c15ul;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ul;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebul;
    return ((x ^ (x >> 31)) & 1ul) != 0ul ? -1.0f : 1.0f;
}
// One threadgroup per query vector (row, head): the rotated4 rotation (two
// rounds of signs then a normalized Walsh-Hadamard butterfly), p.dim <= 512.
kernel void antfly_attention_match_rotate_queries(device const float *input [[buffer(0)]], device float *output [[buffer(1)]],
    constant antfly_attention_match_params &p [[buffer(2)]], uint tid [[thread_index_in_threadgroup]],
    uint vector [[threadgroup_position_in_grid]]) {
    threadgroup float values[512];
    const uint dim = p.dim;
    const ulong base = ulong(vector) * dim;
    for (uint d = tid; d < dim; d += 256u) values[d] = input[base + d];
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float norm = 1.0f / sqrt(float(dim));
    for (uint round = 0u; round < 2u; ++round) {
        for (uint d = tid; d < dim; d += 256u) values[d] *= antfly_attention_match_sign(round, d);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint width = 1u; width < dim; width *= 2u) {
            if (tid < dim / 2u) {
                const uint a = (tid / width) * (2u * width) + tid % width;
                const float left = values[a], right = values[a + width];
                values[a] = left + right;
                values[a + width] = left - right;
            }
            threadgroup_barrier(mem_flags::mem_threadgroup);
        }
        for (uint d = tid; d < dim; d += 256u) values[d] *= norm;
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    for (uint d = tid; d < dim; d += 256u) output[base + d] = values[d];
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
// physical row (head_start + head_rows + r) % capacity, with bias 0,
// position first_position + r and coverage end position + 1; key and value
// go to exact row head_exact_base[h] + physical. The indexed form also
// records that exact row in the layer's index plane. A non-finite value,
// or one past the F16 range for F16 planes, sets the sticky status and
// writes nothing for that element.
template<typename T, bool INDEXED>
inline void antfly_attention_match_append(device const float *keys_in, device const float *values_in, device T *keys, device T *values,
    device float *bias, device uint *positions, device uint *coverage_ends, device atomic_uint *status, device int *row_index,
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
    const ulong exact = ulong(long(p.head_exact_base[h]) + long(physical));
    keys[exact * p.dim + d] = T(k);
    values[exact * p.dim + d] = T(v);
    if (d == 0u) {
        bias[row] = 0.0f;
        positions[row] = p.first_position + r;
        coverage_ends[row] = p.first_position + r + 1u;
        if (INDEXED) row_index[row] = -int(exact) - 1;
    }
}
kernel void antfly_attention_match_append_f16(device const float *keys_in [[buffer(0)]], device const float *values_in [[buffer(1)]],
    device half *keys [[buffer(2)]], device half *values [[buffer(3)]], device float *bias [[buffer(4)]], device uint *positions [[buffer(5)]],
    device uint *coverage_ends [[buffer(6)]], device atomic_uint *status [[buffer(7)]], constant antfly_attention_match_params &p [[buffer(8)]],
    uint i [[thread_position_in_grid]]) {
    antfly_attention_match_append<half, false>(keys_in, values_in, keys, values, bias, positions, coverage_ends, status, (device int *)positions, p, i, true);
}
kernel void antfly_attention_match_append_f32(device const float *keys_in [[buffer(0)]], device const float *values_in [[buffer(1)]],
    device float *keys [[buffer(2)]], device float *values [[buffer(3)]], device float *bias [[buffer(4)]], device uint *positions [[buffer(5)]],
    device uint *coverage_ends [[buffer(6)]], device atomic_uint *status [[buffer(7)]], constant antfly_attention_match_params &p [[buffer(8)]],
    uint i [[thread_position_in_grid]]) {
    antfly_attention_match_append<float, false>(keys_in, values_in, keys, values, bias, positions, coverage_ends, status, (device int *)positions, p, i, false);
}
kernel void antfly_attention_match_append_indexed_f16(device const float *keys_in [[buffer(0)]], device const float *values_in [[buffer(1)]],
    device half *keys [[buffer(2)]], device half *values [[buffer(3)]], device float *bias [[buffer(4)]], device uint *positions [[buffer(5)]],
    device uint *coverage_ends [[buffer(6)]], device atomic_uint *status [[buffer(7)]], device int *row_index [[buffer(8)]],
    constant antfly_attention_match_params &p [[buffer(9)]], uint i [[thread_position_in_grid]]) {
    antfly_attention_match_append<half, true>(keys_in, values_in, keys, values, bias, positions, coverage_ends, status, row_index, p, i, true);
}
kernel void antfly_attention_match_append_indexed_f32(device const float *keys_in [[buffer(0)]], device const float *values_in [[buffer(1)]],
    device float *keys [[buffer(2)]], device float *values [[buffer(3)]], device float *bias [[buffer(4)]], device uint *positions [[buffer(5)]],
    device uint *coverage_ends [[buffer(6)]], device atomic_uint *status [[buffer(7)]], device int *row_index [[buffer(8)]],
    constant antfly_attention_match_params &p [[buffer(9)]], uint i [[thread_position_in_grid]]) {
    antfly_attention_match_append<float, true>(keys_in, values_in, keys, values, bias, positions, coverage_ends, status, row_index, p, i, false);
}
