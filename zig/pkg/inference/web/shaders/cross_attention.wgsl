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

// Fused cross-attention for encoder-decoder models (Whisper, Florence-2).
// out = softmax(Q @ K^T / sqrt(head_dim) + enc_mask) @ V
//
// Asymmetric: Q from decoder [batch, dec_seq, H], K/V from encoder [batch, enc_seq, H].
// Score matrix is [dec_seq, enc_seq] per head.
// Encoder mask: [batch * enc_seq] as u32 (0 = masked/pad, 1 = attend).
//
// Each workgroup computes one output row for one (batch, head, query_position).
// Dispatch: (num_heads, batch, dec_seq) workgroups.
//
// Max enc_seq: 2048 for the row kernel. The D64 tiled schedule uses bounded
// online-softmax scratch, independent of the live query/key lengths.

struct Params {
    dec_seq: u32,
    enc_seq: u32,
    num_heads: u32,
    head_dim: u32,
    scale: f32,       // 1.0 / sqrt(head_dim), precomputed on host
    has_mask: u32,
};

@group(0) @binding(0) var<storage, read> Q: array<f32>;
@group(0) @binding(1) var<storage, read> K: array<f32>;
@group(0) @binding(2) var<storage, read> V: array<f32>;
@group(0) @binding(3) var<storage, read> enc_mask: array<u32>;
@group(0) @binding(4) var<storage, read_write> out: array<f32>;
@group(0) @binding(5) var<uniform> params: Params;

const WG: u32 = 256u;
const MAX_SEQ: u32 = 2048u;

var<workgroup> scores: array<f32, MAX_SEQ>;
var<workgroup> reduce_buf: array<f32, WG>;

@compute @workgroup_size(WG)
fn cross_attention(
    @builtin(workgroup_id) wg_id: vec3<u32>,
    @builtin(local_invocation_index) tid: u32,
) {
    let h = wg_id.x;      // head index
    let b = wg_id.y;      // batch index
    let qi = wg_id.z;     // query (decoder) position

    let DS = params.dec_seq;
    let ES = params.enc_seq;
    let H = params.num_heads;
    let D = params.head_dim;
    let q_stride = H * D;  // stride for Q/out (decoder layout)
    let k_stride = H * D;  // stride for K/V (encoder layout)

    let q_base = (b * DS + qi) * q_stride + h * D;

    // ---- Step 1: scores[ki] = dot(Q[qi,:], K[ki,:]) * scale + enc_mask ----
    var local_max: f32 = -3.402823466e+38;

    for (var ki = tid; ki < ES; ki += WG) {
        if (params.has_mask != 0u && enc_mask[b * ES + ki] == 0u) {
            scores[ki] = -3.402823466e+38;
            continue;
        }
        var dot: f32 = 0.0;
        let k_base = (b * ES + ki) * k_stride + h * D;
        for (var d: u32 = 0u; d < D; d++) {
            dot += Q[q_base + d] * K[k_base + d];
        }
        dot *= params.scale;

        scores[ki] = dot;
        local_max = max(local_max, dot);
    }

    // ---- Step 2: parallel max reduction ----
    reduce_buf[tid] = local_max;
    workgroupBarrier();

    for (var s = WG >> 1u; s > 0u; s >>= 1u) {
        if (tid < s) {
            reduce_buf[tid] = max(reduce_buf[tid], reduce_buf[tid + s]);
        }
        workgroupBarrier();
    }
    let row_max = reduce_buf[0];
    // Capture the reduction before another SIMD group reuses its storage.
    workgroupBarrier();

    // ---- Step 3: exp(score - max) and partial sum ----
    var local_sum: f32 = 0.0;
    for (var ki = tid; ki < ES; ki += WG) {
        var e = 0.0;
        if (params.has_mask == 0u || enc_mask[b * ES + ki] != 0u) {
            e = exp(scores[ki] - row_max);
        }
        scores[ki] = e;
        local_sum += e;
    }

    // ---- Step 4: parallel sum reduction ----
    reduce_buf[tid] = local_sum;
    workgroupBarrier();

    for (var s = WG >> 1u; s > 0u; s >>= 1u) {
        if (tid < s) {
            reduce_buf[tid] += reduce_buf[tid + s];
        }
        workgroupBarrier();
    }
    let inv_sum = 1.0 / max(reduce_buf[0], 1e-12);

    // ---- Step 5: normalize softmax scores ----
    for (var ki = tid; ki < ES; ki += WG) {
        scores[ki] *= inv_sum;
    }
    workgroupBarrier();

    // ---- Step 6: output[d] = sum_ki scores[ki] * V[ki, d] ----
    let out_base = (b * DS + qi) * q_stride + h * D;
    for (var d = tid; d < D; d += WG) {
        var acc: f32 = 0.0;
        for (var vi: u32 = 0u; vi < ES; vi++) {
            if (params.has_mask != 0u && enc_mask[b * ES + vi] == 0u) { continue; }
            acc += scores[vi] * V[(b * ES + vi) * k_stride + h * D + d];
        }
        out[out_base + d] = acc;
    }
}

// Sixteen queries share coalesced 32-key tiles. Reuse the K staging for V
// after producing probabilities; total workgroup storage is 14,848 bytes.
// This is the same token-major attention contract as cross_attention, with
// D64 selected by the dispatcher (no model-specific arithmetic or ABI).
var<workgroup> tile_q: array<vec4<f32>, 256>;
var<workgroup> tile_kv: array<vec4<f32>, 512>;
var<workgroup> tile_scores: array<f32, 512>;
var<workgroup> tile_reduce: array<f32, 128>;

@compute @workgroup_size(128)
fn cross_attention_tiled64(
    @builtin(workgroup_id) wg_id: vec3<u32>,
    @builtin(local_invocation_index) tid: u32,
) {
    let h = wg_id.x;
    let b = wg_id.y;
    let q_start = wg_id.z * 16u;
    let row = tid / 8u;
    let lane = tid % 8u;
    let qi = q_start + row;
    let stride = params.num_heads * 64u;
    let negative = -3.402823466e+38;

    for (var i = tid; i < 256u; i += 128u) {
        let q = q_start + i / 16u;
        let base = (b * params.dec_seq + q) * stride + h * 64u + (i % 16u) * 4u;
        var value = vec4<f32>(0.0);
        if (q < params.dec_seq) {
            value = vec4<f32>(Q[base], Q[base + 1u], Q[base + 2u], Q[base + 3u]);
        }
        tile_q[i] = value;
    }

    var row_max = negative;
    var row_sum = 0.0;
    var acc0 = vec4<f32>(0.0);
    var acc1 = vec4<f32>(0.0);
    for (var start = 0u; start < params.enc_seq; start += 32u) {
        for (var i = tid; i < 512u; i += 128u) {
            let key = start + i / 16u;
            let base = (b * params.enc_seq + key) * stride + h * 64u + (i % 16u) * 4u;
            var value = vec4<f32>(0.0);
            if (key < params.enc_seq) {
                value = vec4<f32>(K[base], K[base + 1u], K[base + 2u], K[base + 3u]);
            }
            tile_kv[i] = value;
        }
        workgroupBarrier();

        var local_max = negative;
        for (var key = lane; key < 32u; key += 8u) {
            var score = negative;
            if (start + key < params.enc_seq) {
                if (params.has_mask == 0u || enc_mask[b * params.enc_seq + start + key] != 0u) {
                    score = 0.0;
                    for (var d = 0u; d < 16u; d++) {
                        score += dot(tile_q[row * 16u + d], tile_kv[key * 16u + d]);
                    }
                    score *= params.scale;
                }
            }
            tile_scores[row * 32u + key] = score;
            local_max = max(local_max, score);
        }
        tile_reduce[tid] = local_max;
        workgroupBarrier();
        for (var s = 4u; s > 0u; s >>= 1u) {
            if (lane < s) {
                tile_reduce[tid] = max(tile_reduce[tid], tile_reduce[tid + s]);
            }
            workgroupBarrier();
        }
        let next_max = max(row_max, tile_reduce[row * 8u]);
        let rescale = exp(row_max - next_max);
        workgroupBarrier();

        var local_sum = 0.0;
        for (var key = lane; key < 32u; key += 8u) {
            var probability = 0.0;
            if (start + key < params.enc_seq) {
                if (params.has_mask == 0u || enc_mask[b * params.enc_seq + start + key] != 0u) {
                    probability = exp(tile_scores[row * 32u + key] - next_max);
                }
            }
            tile_scores[row * 32u + key] = probability;
            local_sum += probability;
        }
        tile_reduce[tid] = local_sum;
        workgroupBarrier();
        for (var s = 4u; s > 0u; s >>= 1u) {
            if (lane < s) { tile_reduce[tid] += tile_reduce[tid + s]; }
            workgroupBarrier();
        }
        row_sum = row_sum * rescale + tile_reduce[row * 8u];
        row_max = next_max;

        for (var i = tid; i < 512u; i += 128u) {
            let key = start + i / 16u;
            let base = (b * params.enc_seq + key) * stride + h * 64u + (i % 16u) * 4u;
            var value = vec4<f32>(0.0);
            if (key < params.enc_seq && (params.has_mask == 0u || enc_mask[b * params.enc_seq + key] != 0u)) {
                value = vec4<f32>(V[base], V[base + 1u], V[base + 2u], V[base + 3u]);
            }
            tile_kv[i] = value;
        }
        workgroupBarrier();

        acc0 *= rescale;
        acc1 *= rescale;
        for (var key = 0u; key < 32u; key++) {
            let probability = tile_scores[row * 32u + key];
            acc0 += probability * tile_kv[key * 16u + lane];
            acc1 += probability * tile_kv[key * 16u + lane + 8u];
        }
        workgroupBarrier();
    }

    if (qi < params.dec_seq) {
        let base = (b * params.dec_seq + qi) * stride + h * 64u + lane * 4u;
        let result0 = acc0 / max(row_sum, 1e-12);
        let result1 = acc1 / max(row_sum, 1e-12);
        out[base] = result0.x;
        out[base + 1u] = result0.y;
        out[base + 2u] = result0.z;
        out[base + 3u] = result0.w;
        out[base + 32u] = result1.x;
        out[base + 33u] = result1.y;
        out[base + 34u] = result1.z;
        out[base + 35u] = result1.w;
    }
}
