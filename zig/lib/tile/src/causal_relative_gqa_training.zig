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

//! Training kernels of causal grouped-query attention with relative position
//! scores at head width 128, BF16 operands and F32 statistics, for CUDA
//! (`causal_relative_gqa_training`): the forward that publishes the ungated
//! output and row normalizers (F32, single-tile BF16 or tiled BF16
//! probabilities, with attention sinks, sliding window and output gate), the
//! query and key/value VJPs, and the adjoint prepare, pack, weights, publish
//! and K8 contraction phases.
//!
//! Tile codegen writes this source to
//! `pkg/inference/src/ops/cuda/prototypes/causal_relative_gqa_training.cu`;
//! `scripts/regen_cuda_standalone.py` builds `causal_relative_gqa_training.ptx`
//! (CUDA 13.0, compute_80). The decode/prefill side of the same attention is
//! `decode_attention_online`.

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <math.h>
    \\#include "../kernels/row_program.cuh"
    \\#include "../kernels/causal_relative_gqa.cuh"
    \\
    \\enum class ProbabilityContext : unsigned { f32, single_tile_bf16, tiled_bf16 };
    \\
    \\// A named ABI type keeps the shared-memory symbols stable across nvcc runs.
    \\struct CausalRelativeGqaTrainingParams {
    \\    const __nv_bfloat16 *q, *k, *v, *relative, *sinks, *gate;
    \\    __nv_bfloat16* output;
    \\    float* ungated;
    \\    float* normalizers;
    \\    const float* upstream;
    \\    float *center, *dq, *dk, *dv, *dr, *dsink, *dgate, *gated_upstream;
    \\    unsigned rows, keys, q_start, k_start, q_heads, kv_heads, window, extent;
    \\    float score_scale;
    \\    ProbabilityContext probability_context;
    \\};
    \\static_assert(sizeof(CausalRelativeGqaTrainingParams) == 184, "causal relative GQA training ABI");
    \\
    \\namespace {
    \\using Params = CausalRelativeGqaTrainingParams;
    \\constexpr unsigned dim = 128;
    \\constexpr unsigned lanes = 32;
    \\
    \\__device__ size_t q_row(const Params& p, unsigned position, unsigned head) {
    \\    return (size_t)(position - p.q_start) * p.q_heads + head;
    \\}
    \\
    \\__device__ size_t k_row(const Params& p, unsigned position, unsigned head) {
    \\    return (size_t)(position - p.k_start) * p.kv_heads + head;
    \\}
    \\
    \\__device__ float sigmoid(float v) {
    \\    return 1.0f / (1.0f + __expf(-v));
    \\}
    \\
    \\__device__ bool uses_bf16_context(const Params& p) {
    \\    return p.probability_context != ProbabilityContext::f32;
    \\}
    \\
    \\__device__ bool uses_published_adjoints(const Params& p) {
    \\    return p.probability_context == ProbabilityContext::tiled_bf16;
    \\}
    \\
    \\__device__ float gate_factor(const Params& p, size_t index) {
    \\    const float x = __bfloat162float(p.gate[index]);
    \\    return uses_bf16_context(p) ? 1.0f / (1.0f + expf(-x)) : sigmoid(x);
    \\}
    \\
    \\__device__ float exp_score(const Params& p, float x) {
    \\    return uses_bf16_context(p) ? expf(x) : __expf(x);
    \\}
    \\
    \\__device__ float sum(float x) {
    \\    return __shfl_sync(0xffffffffu, antfly_row_warp_sum(x), 0);
    \\}
    \\
    \\template<typename T>
    \\__device__ void load(float (&out)[4], const T* ptr, unsigned lane) {
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j)
    \\        out[j] = (float)ptr[j * lanes + lane];
    \\}
    \\
    \\__device__ float dot(const float (&a)[4], const float (&b)[4]) {
    \\    float result = 0;
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j) result = __fmaf_rn(a[j], b[j], result);
    \\    return sum(result);
    \\}
    \\
    \\// Match the two eight-element streams of the tiled BF16 attention backward pass.
    \\__device__ float tiled_context_dot(const float (&a)[4], const float (&b)[4], unsigned lane) {
    \\    float partial = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j) {
    \\        const float product = a[j] * b[j];
    \\        #pragma unroll
    \\        for (unsigned block = 0; block < lanes; block += 16) {
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < 8; ++i)
    \\                partial += __shfl_sync(0xffffffffu, product, block + 8 * (lane & 1) + i);
    \\        }
    \\    }
    \\    return __shfl_sync(0xffffffffu, partial, 0) + __shfl_sync(0xffffffffu, partial, 1);
    \\}
    \\
    \\__device__ const __nv_bfloat16* bias(const Params& p, size_t row) {
    \\    return p.extent ? p.relative + row * p.extent : nullptr;
    \\}
    \\
    \\__device__ void upstream(const Params& p, size_t row, unsigned lane, float (&grad)[4]) {
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j) {
    \\        const size_t index = row * dim + j * lanes + lane;
    \\        const float grad_context = p.upstream[index] * gate_factor(p, index);
    \\        grad[j] = uses_bf16_context(p) ? __bfloat162float(__float2bfloat16_rn(grad_context)) : grad_context;
    \\    }
    \\}
    \\__device__ float round_bf16(float value) {
    \\    return __bfloat162float(__float2bfloat16_rn(value));
    \\}
    \\
    \\__device__ float probability_at(const Params& p, size_t row, float score) {
    \\    // Tiled attention stores logsumexp so each query/key VJP can reuse it.
    \\    const float normalizer = p.normalizers[row * 2];
    \\    if (uses_published_adjoints(p)) return expf(score - normalizer);
    \\    return exp_score(p, score - normalizer) * p.normalizers[row * 2 + 1];
    \\}
    \\
    \\__device__ float scaled_score_adjoint(const Params& p, float score_adjoint) {
    \\    const float scaled = score_adjoint * p.score_scale;
    \\    return uses_published_adjoints(p) ? round_bf16(scaled) : scaled;
    \\}
    \\
    \\} // namespace
    \\
    \\// A block owns a query head. Store the ungated value and the F32 softmax
    \\// normalizer so that backward does not have to infer them from rounded output.
    \\extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_forward(
    \\    const __grid_constant__ Params p
    \\) {
    \\    const unsigned lane = threadIdx.x & (lanes - 1);
    \\    const unsigned warp = threadIdx.x / lanes;
    \\    const unsigned warps = blockDim.x / lanes;
    \\    __shared__ float partial_value[4][dim], maxima[4], masses[4];
    \\    const unsigned pos = p.q_start + blockIdx.x;
    \\    const unsigned h = blockIdx.y;
    \\    const size_t qr = q_row(p, pos, h);
    \\    const unsigned kv_head = h / (p.q_heads / p.kv_heads);
    \\    const unsigned first = max(p.k_start, antfly_relative_gqa_begin(pos + 1, p.window));
    \\    const __nv_bfloat16* relative = bias(p, qr);
    \\    float q[4], value[4] = {};
    \\    load(q, p.q + qr * dim, lane);
    \\    // Include the sink as a key with a zero value.
    \\    float maximum = warp == 0 ? __bfloat162float(p.sinks[qr]) : -INFINITY;
    \\    float denominator = warp == 0 ? 1.0f : 0.0f;
    \\    for (unsigned key = first + warp; key <= pos; key += warps) {
    \\        const size_t kr = k_row(p, key, kv_head);
    \\        float k[4], v[4];
    \\        load(k, p.k + kr * dim, lane);
    \\        load(v, p.v + kr * dim, lane);
    \\        const float score = antfly_relative_gqa_score(dot(q, k), p.score_scale, relative, p.extent, pos - key);
    \\        const float new_max = fmaxf(maximum, score);
    \\        const float previous = __expf(maximum - new_max);
    \\        const float current = __expf(score - new_max);
    \\        denominator = __fmaf_rn(previous, denominator, current);
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j)
    \\            value[j] = __fmaf_rn(current, v[j], value[j] * previous);
    \\        maximum = new_max;
    \\    }
    \\    if (warps > 1) {
    \\        if (lane == 0) {
    \\            maxima[warp] = maximum;
    \\            masses[warp] = denominator;
    \\        }
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j)
    \\            partial_value[warp][j * lanes + lane] = value[j];
    \\        __syncthreads();
    \\        if (warp != 0) return;
    \\        for (unsigned w = 1; w < warps; ++w) maximum = fmaxf(maximum, maxima[w]);
    \\        denominator = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) value[j] = 0.0f;
    \\        for (unsigned w = 0; w < warps; ++w) {
    \\            const float mass = __expf(maxima[w] - maximum);
    \\            denominator = __fmaf_rn(mass, masses[w], denominator);
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 4; ++j)
    \\                value[j] = __fmaf_rn(mass, partial_value[w][j * lanes + lane], value[j]);
    \\        }
    \\    }
    \\    const float inverse = 1.0f / denominator;
    \\    if (lane == 0) {
    \\        p.normalizers[qr * 2] = maximum;
    \\        p.normalizers[qr * 2 + 1] = inverse;
    \\    }
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j) {
    \\        const size_t i = qr * dim + j * lanes + lane;
    \\        const float y = value[j] * inverse;
    \\        p.ungated[i] = y;
    \\        p.output[i] = __float2bfloat16_rn(y * sigmoid(__bfloat162float(p.gate[i])));
    \\    }
    \\}
    \\
    \\// Single-tile attention publishes the unnormalized softmax weights in
    \\// BF16 before the value contraction. The F32 denominator remains intact,
    \\// and the normalized context is rounded to BF16 before applying the gate.
    \\extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_single_tile(
    \\    const __grid_constant__ Params p
    \\) {
    \\    const unsigned column = threadIdx.x;
    \\    const unsigned lane = column & 31u;
    \\    const unsigned warp = column / 32u;
    \\    const unsigned pos = p.q_start + blockIdx.x;
    \\    const unsigned head = blockIdx.y;
    \\    const unsigned group = head / (p.q_heads / p.kv_heads);
    \\    const size_t qr = q_row(p, pos, head);
    \\    const unsigned first = max(p.k_start, antfly_relative_gqa_begin(pos + 1, p.window));
    \\    const unsigned count = pos + 1 - first;
    \\    const auto* relative = bias(p, qr);
    \\    __shared__ float scores[32], denominator;
    \\    float q[4];
    \\    load(q, p.q + qr * dim, lane);
    \\    for (unsigned key = warp; key < count; key += 4) {
    \\        float k[4];
    \\        load(k, p.k + k_row(p, first + key, group) * dim, lane);
    \\        const float score = antfly_relative_gqa_score(dot(q, k), p.score_scale, relative, p.extent, count - 1 - key);
    \\        if (lane == 0) scores[key] = score;
    \\    }
    \\    __syncthreads();
    \\    if (column == 0) {
    \\        const float sink = __bfloat162float(p.sinks[qr]);
    \\        float maximum = sink;
    \\        for (unsigned key = 0; key < count; ++key) maximum = fmaxf(maximum, scores[key]);
    \\        float total = 0;
    \\        for (unsigned key = 0; key < count; ++key) {
    \\            const float weight = expf(scores[key] - maximum);
    \\            total += weight;
    \\            scores[key] = __bfloat162float(__float2bfloat16_rn(weight));
    \\        }
    \\        denominator = total + expf(sink - maximum);
    \\        p.normalizers[qr * 2] = maximum;
    \\        p.normalizers[qr * 2 + 1] = 1.0f / denominator;
    \\    }
    \\    __syncthreads();
    \\    float value = 0;
    \\    for (unsigned key = 0; key < count; ++key) {
    \\        const size_t index = k_row(p, first + key, group) * dim + column;
    \\        value = __fmaf_rn(scores[key], __bfloat162float(p.v[index]), value);
    \\    }
    \\    const size_t row = qr * dim + column;
    \\    const float y = value / denominator;
    \\    p.ungated[row] = y;
    \\    p.output[row] = __float2bfloat16_rn(__bfloat162float(__float2bfloat16_rn(y)) * gate_factor(p, row));
    \\}
    \\
    \\// A query owns its own Q, relative-distance, sink and gate gradients.
    \\template<bool contract_query>
    \\__device__ __forceinline__ void query_adjoint(const Params& p) {
    \\    const unsigned lane = threadIdx.x & (lanes - 1);
    \\    const unsigned warp = threadIdx.x / lanes;
    \\    const unsigned warps = blockDim.x / lanes;
    \\    __shared__ float partial_q[4][dim];
    \\    const unsigned pos = p.q_start + blockIdx.x;
    \\    const unsigned h = blockIdx.y;
    \\    const size_t qr = q_row(p, pos, h);
    \\    const unsigned kv_head = h / (p.q_heads / p.kv_heads);
    \\    const unsigned first = max(p.k_start, antfly_relative_gqa_begin(pos + 1, p.window));
    \\    const __nv_bfloat16* relative = bias(p, qr);
    \\    float q[4], grad[4], ungated[4], dq[4] = {};
    \\    if constexpr (contract_query) load(q, p.q + qr * dim, lane);
    \\    load(ungated, p.ungated + qr * dim, lane);
    \\    upstream(p, qr, lane, grad);
    \\    if (uses_bf16_context(p)) {
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) ungated[j] = __bfloat162float(__float2bfloat16_rn(ungated[j]));
    \\    }
    \\    const float center = uses_published_adjoints(p) ? tiled_context_dot(grad, ungated, lane) : dot(grad, ungated);
    \\    if (warp == 0 && lane == 0) {
    \\        p.center[qr] = center;
    \\        const float probability = probability_at(p, qr, __bfloat162float(p.sinks[qr]));
    \\        p.dsink[qr] = -(uses_published_adjoints(p) ? round_bf16(probability) : probability) * center;
    \\    }
    \\    if (warp == 0)
    \\        for (unsigned d = pos + 1 - first + lane; d < p.extent; d += lanes)
    \\            p.dr[qr * p.extent + d] = 0;
    \\    if constexpr (contract_query) {
    \\        for (unsigned key = first + warp; key <= pos; key += warps) {
    \\            const size_t kr = k_row(p, key, kv_head);
    \\            float k[4], v[4];
    \\            load(k, p.k + kr * dim, lane);
    \\            load(v, p.v + kr * dim, lane);
    \\            const unsigned distance = pos - key;
    \\            const float score = antfly_relative_gqa_score(dot(q, k), p.score_scale, relative, p.extent, distance);
    \\            const float probability = probability_at(p, qr, score);
    \\            const float published = uses_published_adjoints(p) ? round_bf16(probability) : probability;
    \\            const float ds = published * (dot(grad, v) - center);
    \\            if (lane == 0 && distance < p.extent) p.dr[qr * p.extent + distance] = ds;
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 4; ++j)
    \\                dq[j] = __fmaf_rn(scaled_score_adjoint(p, ds), k[j], dq[j]);
    \\        }
    \\        if (warps > 1) {
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 4; ++j)
    \\                partial_q[warp][j * lanes + lane] = dq[j];
    \\            __syncthreads();
    \\            if (warp != 0) return;
    \\            for (unsigned w = 1; w < warps; ++w) {
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < 4; ++j) dq[j] += partial_q[w][j * lanes + lane];
    \\            }
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j) {
    \\        const size_t i = qr * dim + j * lanes + lane;
    \\        if constexpr (contract_query) p.dq[i] = uses_published_adjoints(p) ? round_bf16(dq[j]) : dq[j];
    \\        p.gated_upstream[i] = grad[j];
    \\        const float gate = gate_factor(p, i);
    \\        p.dgate[i] = uses_published_adjoints(p)
    \\            ? ((p.upstream[i] * ungated[j]) * (1.0f - gate)) * gate
    \\            : (p.upstream[i] * gate) * ungated[j] * (1.0f - gate);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_query_vjp(
    \\    const __grid_constant__ Params p
    \\) {
    \\    query_adjoint<true>(p);
    \\}
    \\
    \\extern "C" __global__ void antfly_gqa_adjoint_prepare(const __grid_constant__ Params p) {
    \\    // One warp per row supplies the center and the sink/gate adjoints.
    \\    // The K8 contractions compute the score, query, key and value adjoints.
    \\    query_adjoint<false>(p);
    \\}
    \\
    \\namespace {
    \\
    \\__device__ void add_key_value_gradient(const Params& p, unsigned key, unsigned pos, unsigned head, unsigned lane,
    \\                                       const float (&k)[4], const float (&v)[4], float (&dk)[4], float (&dv)[4]) {
    \\    const size_t qr = q_row(p, pos, head);
    \\    float q[4], grad[4];
    \\    load(q, p.q + qr * dim, lane);
    \\    load(grad, p.gated_upstream + qr * dim, lane);
    \\    const float score = antfly_relative_gqa_score(dot(q, k), p.score_scale, bias(p, qr), p.extent, pos - key);
    \\    const float probability = probability_at(p, qr, score);
    \\    const float value_probability = uses_bf16_context(p)
    \\        ? __bfloat162float(__float2bfloat16_rn(probability)) : probability;
    \\    const float published = uses_published_adjoints(p) ? value_probability : probability;
    \\    const float ds = published * (dot(grad, v) - p.center[qr]);
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j) {
    \\        dk[j] = __fmaf_rn(scaled_score_adjoint(p, ds), q[j], dk[j]);
    \\        dv[j] = __fmaf_rn(value_probability, grad[j], dv[j]);
    \\    }
    \\}
    \\
    \\} // namespace
    \\
    \\// A key owns all of its shared-head contributions. The visit order is fixed
    \\// so dK and dV do not need floating-point atomic accumulation.
    \\extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_kv_vjp(
    \\    const __grid_constant__ Params p
    \\) {
    \\    const unsigned lane = threadIdx.x & (lanes - 1);
    \\    const unsigned warp = threadIdx.x / lanes;
    \\    const unsigned warps = blockDim.x / lanes;
    \\    __shared__ float partial_k[4][dim], partial_v[4][dim];
    \\    const unsigned key = p.k_start + blockIdx.x;
    \\    const unsigned kv_head = blockIdx.y;
    \\    const unsigned group_size = p.q_heads / p.kv_heads;
    \\    const size_t kr = k_row(p, key, kv_head);
    \\    float k[4], v[4], dk[4] = {}, dv[4] = {};
    \\    load(k, p.k + kr * dim, lane);
    \\    load(v, p.v + kr * dim, lane);
    \\    const unsigned q_end = p.q_start + p.rows;
    \\    const unsigned last = p.window && key < q_end && p.window < q_end - key ? key + p.window : q_end;
    \\    if (uses_bf16_context(p)) {
    \\        // Publish each replicated head's BF16 value adjoint before folding it
    \\        // into the shared head. The tiled schedule also publishes key adjoints.
    \\        const bool publish_keys_per_head = uses_published_adjoints(p);
    \\        for (unsigned offset = 0; offset < group_size; ++offset) {
    \\            float head_dv[4] = {}, head_dk[4] = {};
    \\            for (unsigned pos = max(key, p.q_start) + warp; pos < last; pos += warps)
    \\                add_key_value_gradient(p, key, pos, kv_head * group_size + offset, lane, k, v,
    \\                                       publish_keys_per_head ? head_dk : dk, head_dv);
    \\            if (warps > 1) {
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < 4; ++j) {
    \\                    partial_v[warp][j * lanes + lane] = head_dv[j];
    \\                    if (publish_keys_per_head) partial_k[warp][j * lanes + lane] = head_dk[j];
    \\                }
    \\                __syncthreads();
    \\                if (warp == 0) {
    \\                    for (unsigned w = 1; w < warps; ++w) {
    \\                        #pragma unroll
    \\                        for (unsigned j = 0; j < 4; ++j) {
    \\                            head_dv[j] += partial_v[w][j * lanes + lane];
    \\                            if (publish_keys_per_head) head_dk[j] += partial_k[w][j * lanes + lane];
    \\                        }
    \\                    }
    \\                }
    \\                __syncthreads();
    \\            }
    \\            if (warp == 0) {
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < 4; ++j) {
    \\                    dv[j] += round_bf16(head_dv[j]);
    \\                    if (publish_keys_per_head) dk[j] += round_bf16(head_dk[j]);
    \\                }
    \\            }
    \\        }
    \\    } else {
    \\        for (unsigned pos = max(key, p.q_start) + warp; pos < last; pos += warps)
    \\            for (unsigned offset = 0; offset < group_size; ++offset)
    \\                add_key_value_gradient(p, key, pos, kv_head * group_size + offset, lane, k, v, dk, dv);
    \\    }
    \\    if (warps > 1) {
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) {
    \\            const unsigned component = j * lanes + lane;
    \\            partial_k[warp][component] = dk[j];
    \\            if (!uses_bf16_context(p)) partial_v[warp][component] = dv[j];
    \\        }
    \\        __syncthreads();
    \\        if (warp != 0) return;
    \\        for (unsigned w = 1; w < warps; ++w) {
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 4; ++j) {
    \\                const unsigned component = j * lanes + lane;
    \\                dk[j] += partial_k[w][component];
    \\                if (!uses_bf16_context(p)) dv[j] += partial_v[w][component];
    \\            }
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j) {
    \\        const size_t i = kr * dim + j * lanes + lane;
    \\        p.dk[i] = uses_published_adjoints(p) ? round_bf16(dk[j]) : dk[j];
    \\        p.dv[i] = uses_bf16_context(p) ? __bfloat162float(__float2bfloat16_rn(dv[j])) : dv[j];
    \\    }
    \\}
    \\
    \\namespace {
    \\__device__ unsigned pack_bf16(__nv_bfloat16 a, __nv_bfloat16 b) {
    \\    return unsigned(__bfloat16_as_ushort(a)) | (unsigned(__bfloat16_as_ushort(b)) << 16);
    \\}
    \\__device__ void mma_bf16(float (&acc)[4], unsigned a0, unsigned a1, unsigned b0, unsigned b1) {
    \\    asm("mma.sync.aligned.m16n8k8.row.col.f32.bf16.bf16.f32 "
    \\        "{%0,%1,%2,%3}, {%4,%4}, {%5}, {%0,%1,%2,%3};"
    \\        : "+f"(acc[0]), "+f"(acc[1]), "+f"(acc[2]), "+f"(acc[3])
    \\        : "r"(a0), "r"(b0));
    \\    asm("mma.sync.aligned.m16n8k8.row.col.f32.bf16.bf16.f32 "
    \\        "{%0,%1,%2,%3}, {%4,%4}, {%5}, {%0,%1,%2,%3};"
    \\        : "+f"(acc[0]), "+f"(acc[1]), "+f"(acc[2]), "+f"(acc[3])
    \\        : "r"(a1), "r"(b1));
    \\}
    \\}
    \\
    \\extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_tiled(
    \\    const __grid_constant__ Params p
    \\) {
    \\    constexpr unsigned key_tile = 128;
    \\    constexpr float log2e = 1.4426950408889634074f;
    \\    const unsigned column = threadIdx.x;
    \\    const unsigned lane = column & 31u;
    \\    const unsigned warp = column / 32u;
    \\    const unsigned pair = lane % 4u;
    \\    const unsigned quad = lane / 4u;
    \\    const unsigned pos = p.q_start + blockIdx.x;
    \\    const unsigned head = blockIdx.y;
    \\    const unsigned group = head / (p.q_heads / p.kv_heads);
    \\    const size_t qr = q_row(p, pos, head);
    \\    const unsigned first = max(p.k_start, antfly_relative_gqa_begin(pos+1,p.window));
    \\    const auto* relative = bias(p, qr);
    \\    const auto* q = p.q + qr * dim;
    \\    __shared__ float scores[key_tile], warp_mass[4], top, numerator_scale;
    \\    __shared__ __nv_bfloat16 probability[key_tile];
    \\    unsigned q_word[8][2];
    \\    #pragma unroll
    \\    for (unsigned k = 0; k < 8; ++k) {
    \\        const unsigned feature = k * 16 + pair * 2;
    \\        q_word[k][0] = pack_bf16(q[feature],q[feature+1]);
    \\        q_word[k][1] = pack_bf16(q[feature+8],q[feature+9]);
    \\    }
    \\    float accumulated[4][4] = {};
    \\    float center = -INFINITY, mass = 0.0f;
    \\    for (unsigned begin = p.k_start; begin <= p.k_start+p.keys; begin += key_tile) {
    \\        const bool sink_tile = p.k_start+p.keys < begin+key_tile;
    \\        if (!sink_tile && (pos < begin || first >= begin+key_tile)) continue;
    \\        for (unsigned n = warp*32; n < (warp+1)*32; n += 8) {
    \\            const unsigned key = begin+n+quad;
    \\            const auto* k = key <= pos && key >= first && key < p.k_start+p.keys ?
    \\                p.k+k_row(p,key,group)*dim : nullptr;
    \\            float dot[4] = {};
    \\            #pragma unroll
    \\            for (unsigned i=0; i<8; ++i) {
    \\                const unsigned feat = i*16+pair*2;
    \\                const unsigned k0 = k ? pack_bf16(k[feat],k[feat+1]) : 0;
    \\                const unsigned k1 = k ? pack_bf16(k[feat+8],k[feat+9]) : 0;
    \\                mma_bf16(dot,q_word[i][0],q_word[i][1],k0,k1);
    \\            }
    \\            if (lane < 4) for (unsigned j=0;j<2;++j) {
    \\                const unsigned i = n+lane*2+j;
    \\                const unsigned index = begin+i;
    \\                const bool keeps = index <= pos && index >= first && index < p.k_start+p.keys;
    \\                scores[i] = keeps ? (dot[j]*p.score_scale + (pos-index < p.extent ?
    \\                    __bfloat162float(relative[pos-index]) : 0.0f))*log2e : -INFINITY;
    \\                if (index == p.k_start+p.keys) scores[i] = __bfloat162float(p.sinks[qr])*log2e;
    \\            }
    \\        }
    \\        __syncthreads();
    \\        if (column == 0) {
    \\            top = center;
    \\            for (unsigned i=0;i<key_tile;++i) top = fmaxf(top,scores[i]);
    \\            numerator_scale = center < top ? exp2f(center-top) : 1.0f;
    \\        }
    \\        __syncthreads();
    \\        if (lane < 4) {
    \\            float sum = 0;
    \\            for (unsigned i=warp*32 + lane*2; i<(warp+1)*32; i+=8) {
    \\                const float a = exp2f(scores[i]-top), b = exp2f(scores[i+1]-top);
    \\                sum += a;
    \\                sum += b;
    \\                probability[i] = __float2bfloat16_rn(a);
    \\                probability[i+1] = __float2bfloat16_rn(b);
    \\            }
    \\            const unsigned mask = 0xfu;
    \\            sum += __shfl_xor_sync(mask,sum,1);
    \\            sum += __shfl_xor_sync(mask,sum,2);
    \\            if (lane == 0) warp_mass[warp] = sum;
    \\        }
    \\        __syncthreads();
    \\        if (column == 0) {
    \\            mass *= numerator_scale;
    \\            for (unsigned w=0;w<4;++w) mass += warp_mass[w];
    \\            center = top;
    \\        }
    \\        const unsigned end = min(key_tile, p.k_start+p.keys+1-begin);
    \\        const unsigned terms = (end+15u)/16u*16u;
    \\        #pragma unroll
    \\        for (unsigned out=0; out<4; ++out) {
    \\            for (unsigned j=0;j<4;++j) accumulated[out][j] *= numerator_scale;
    \\            const unsigned feature=out*32+warp*8+quad;
    \\            for (unsigned k=0;k<terms;k+=16) {
    \\                const unsigned i=k+pair*2;
    \\                const auto read=[&](unsigned u) {
    \\                    const unsigned index = begin+u;
    \\                    return index<p.k_start+p.keys ? p.v[k_row(p,index,group)*dim+feature]
    \\                        : __float2bfloat16_rn(0);
    \\                };
    \\                mma_bf16(accumulated[out],pack_bf16(probability[i],probability[i+1]),
    \\                    pack_bf16(probability[i+8],probability[i+9]),
    \\                    pack_bf16(read(i),read(i+1)),pack_bf16(read(i+8),read(i+9)));
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\    if (column == 0) {
    \\        top = 1.0f/mass;
    \\        const float inverse_mass = 1.0f / mass;
    \\        const float maximum = center / log2e;
    \\        p.normalizers[qr * 2] = uses_published_adjoints(p) ? maximum + logf(mass) : maximum;
    \\        p.normalizers[qr * 2 + 1] = inverse_mass;
    \\    }
    \\    __syncthreads();
    \\    if (lane < 4) for (unsigned out=0;out<4;++out) for (unsigned j=0;j<2;++j) {
    \\        const size_t index=qr*dim+out*32+warp*8+lane*2+j;
    \\        const float y=accumulated[out][j]*top;
    \\        p.ungated[index]=y;
    \\        p.output[index]=__float2bfloat16_rn(__bfloat162float(__float2bfloat16_rn(y))*gate_factor(p,index));
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_gqa_adjoint_pack(
    \\    const __grid_constant__ Params p, __nv_bfloat16* query, __nv_bfloat16* key,
    \\    __nv_bfloat16* value, __nv_bfloat16* upstream, unsigned rows, unsigned first_head
    \\) {
    \\    const unsigned row = blockIdx.x, head = blockIdx.y, component = threadIdx.x;
    \\    const unsigned group = (first_head + head) / (p.q_heads / p.kv_heads);
    \\    const size_t output = (size_t(head) * rows + row) * dim + component;
    \\    const size_t q = q_row(p, row, first_head + head) * dim + component;
    \\    const size_t k = k_row(p, row, group) * dim + component;
    \\    query[output] = p.q[q];
    \\    key[output] = p.k[k];
    \\    value[output] = p.v[k];
    \\    upstream[output] = __float2bfloat16_rn(p.gated_upstream[q]);
    \\}
    \\
    \\extern "C" __global__ void antfly_gqa_adjoint_weights(
    \\    const __grid_constant__ Params p, const float* scores, const float* d_probability,
    \\    __nv_bfloat16* probability, __nv_bfloat16* d_score, unsigned rows, unsigned first_head
    \\) {
    \\    const unsigned row = blockIdx.x, head = blockIdx.y;
    \\    const size_t query = q_row(p, row, first_head + head);
    \\    for (unsigned key = threadIdx.x; key < rows; key += blockDim.x) {
    \\        const size_t index = (size_t(head) * rows + row) * rows + key;
    \\        if (key > row || (p.window && row - key >= p.window)) {
    \\            probability[index] = d_score[index] = __float2bfloat16_rn(0.0f);
    \\            continue;
    \\        }
    \\        const unsigned distance = row - key;
    \\        const float bias = distance < p.extent ? __bfloat162float(p.relative[query * p.extent + distance]) : 0.0f;
    \\        probability[index] = __float2bfloat16_rn(expf(scores[index] * p.score_scale + bias - p.normalizers[2 * query]));
    \\        const float adjoint = __bfloat162float(probability[index]) * (d_probability[index] - p.center[query]);
    \\        d_score[index] = __float2bfloat16_rn(adjoint * p.score_scale);
    \\        if (distance < p.extent) p.dr[query * p.extent + distance] = adjoint;
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_gqa_adjoint_publish(
    \\    const __grid_constant__ Params p, const __nv_bfloat16* d_query,
    \\    const __nv_bfloat16* d_key, const __nv_bfloat16* d_value, unsigned rows, unsigned first_head
    \\) {
    \\    const unsigned row = blockIdx.x, head = blockIdx.y, component = threadIdx.x;
    \\    const size_t query = (size_t(head) * rows + row) * dim + component;
    \\    p.dq[q_row(p, row, first_head + head) * dim + component] = __bfloat162float(d_query[query]);
    \\    const unsigned group_size = p.q_heads / p.kv_heads;
    \\    if (head >= gridDim.y / group_size) return;
    \\    float key = 0.0f, value = 0.0f;
    \\    for (unsigned lane = 0; lane < group_size; ++lane) {
    \\        const size_t source = (size_t(head * group_size + lane) * rows + row) * dim + component;
    \\        key += __bfloat162float(d_key[source]);
    \\        value += __bfloat162float(d_value[source]);
    \\    }
    \\    const size_t destination = k_row(p, row, first_head / group_size + head) * dim + component;
    \\    p.dk[destination] = round_bf16(key);
    \\    p.dv[destination] = round_bf16(value);
    \\}
    \\
    \\enum class AdjointProduct : unsigned { normal, transpose_left, transpose_right_f32 };
    \\
    \\// One warp computes one 16-by-8 tile. K8 sets the FP32 accumulation boundary
    \\// for each pair of BF16 fragments, including the last partial tile.
    \\extern "C" __global__ void antfly_gqa_adjoint_contract_k8(
    \\    void* output, const __nv_bfloat16* a, const __nv_bfloat16* b,
    \\    unsigned m, unsigned n, unsigned k, AdjointProduct product
    \\) {
    \\    const unsigned column_tiles = (n + 7) / 8;
    \\    const unsigned tile_column = (blockIdx.y % column_tiles) * 8;
    \\    const unsigned head = blockIdx.y / column_tiles;
    \\    const unsigned row = blockIdx.x * 16 + threadIdx.x / 4;
    \\    const unsigned column = tile_column + threadIdx.x / 4;
    \\    const unsigned pair = threadIdx.x % 4;
    \\    const auto read_left = [&](unsigned r, unsigned depth) {
    \\        if (r >= m || depth >= k) return __float2bfloat16(0.0f);
    \\        return a[head * m * k + (product == AdjointProduct::transpose_left ? depth * m + r : r * k + depth)];
    \\    };
    \\    const auto read_right = [&](unsigned depth, unsigned c) {
    \\        if (depth >= k || c >= n) return __float2bfloat16(0.0f);
    \\        return b[head * k * n + (product == AdjointProduct::transpose_right_f32 ? c * k + depth : depth * n + c)];
    \\    };
    \\    float accumulator[4] = {};
    \\    for (unsigned tile = 0; tile < (k + 15) / 16; ++tile) {
    \\        unsigned left[4], right[2];
    \\        for (unsigned half = 0; half < 2; ++half) {
    \\            const unsigned depth = 16 * tile + 2 * pair + 8 * half;
    \\            left[2 * half] = pack_bf16(read_left(row, depth), read_left(row, depth + 1));
    \\            left[2 * half + 1] = pack_bf16(read_left(row + 8, depth), read_left(row + 8, depth + 1));
    \\            right[half] = pack_bf16(read_right(depth, column), read_right(depth + 1, column));
    \\        }
    \\        for (unsigned half = 0; half < 2; ++half) {
    \\            asm("mma.sync.aligned.m16n8k8.row.col.f32.bf16.bf16.f32 "
    \\                "{%0,%1,%2,%3}, {%4,%5}, {%6}, {%0,%1,%2,%3};"
    \\                : "+f"(accumulator[0]), "+f"(accumulator[1]), "+f"(accumulator[2]), "+f"(accumulator[3])
    \\                : "r"(left[2 * half]), "r"(left[2 * half + 1]), "r"(right[half]));
    \\        }
    \\    }
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const unsigned r = row + 8 * (i / 2);
    \\        const unsigned c = tile_column + 2 * pair + i % 2;
    \\        if (r >= m || c >= n) continue;
    \\        const size_t index = (size_t(head) * m + r) * n + c;
    \\        if (product == AdjointProduct::transpose_right_f32) static_cast<float*>(output)[index] = accumulator[i];
    \\        else static_cast<__nv_bfloat16*>(output)[index] = __float2bfloat16_rn(accumulator[i]);
    \\    }
    \\}
    \\
;
