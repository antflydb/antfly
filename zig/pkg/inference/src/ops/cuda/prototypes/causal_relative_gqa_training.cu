// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

#include <cuda_bf16.h>
#include <math.h>
#include "../kernels/row_program.cuh"
#include "../kernels/causal_relative_gqa.cuh"

// A named ABI type keeps the shared-memory symbols stable across nvcc runs.
struct CausalRelativeGqaTrainingParams {
    const __nv_bfloat16 *q, *k, *v, *relative, *sinks, *gate;
    __nv_bfloat16* output;
    float* ungated;
    float* normalizers;
    const float* upstream;
    float *center, *dq, *dk, *dv, *dr, *dsink, *dgate, *gated_upstream;
    unsigned rows, keys, q_start, k_start, q_heads, kv_heads, window, extent;
    float score_scale;
    unsigned bf16_probability_context;
};
static_assert(sizeof(CausalRelativeGqaTrainingParams) == 184, "causal relative GQA training ABI");

namespace {
using Params = CausalRelativeGqaTrainingParams;
constexpr unsigned dim = 128;
constexpr unsigned lanes = 32;

__device__ size_t q_row(const Params& p, unsigned position, unsigned head) {
    return (size_t)(position - p.q_start) * p.q_heads + head;
}

__device__ size_t k_row(const Params& p, unsigned position, unsigned head) {
    return (size_t)(position - p.k_start) * p.kv_heads + head;
}

__device__ float sigmoid(float v) {
    return 1.0f / (1.0f + __expf(-v));
}

__device__ float gate_factor(const Params& p, size_t index) {
    const float x = __bfloat162float(p.gate[index]);
    return p.bf16_probability_context ? 1.0f / (1.0f + expf(-x)) : sigmoid(x);
}

__device__ float exp_score(const Params& p, float x) {
    return p.bf16_probability_context ? expf(x) : __expf(x);
}

__device__ float sum(float x) {
    return __shfl_sync(0xffffffffu, antfly_row_warp_sum(x), 0);
}

template<typename T>
__device__ void load(float (&out)[4], const T* ptr, unsigned lane) {
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j)
        out[j] = (float)ptr[j * lanes + lane];
}

__device__ float dot(const float (&a)[4], const float (&b)[4]) {
    float result = 0;
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) result = __fmaf_rn(a[j], b[j], result);
    return sum(result);
}

__device__ const __nv_bfloat16* bias(const Params& p, size_t row) {
    return p.extent ? p.relative + row * p.extent : nullptr;
}

__device__ void upstream(const Params& p, size_t row, unsigned lane, float (&grad)[4]) {
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) {
        const size_t index = row * dim + j * lanes + lane;
        const float grad_context = p.upstream[index] * gate_factor(p, index);
        grad[j] = p.bf16_probability_context ? __bfloat162float(__float2bfloat16_rn(grad_context)) : grad_context;
    }
}
} // namespace

// A block owns a query head. Store the ungated value and the F32 softmax
// normalizer so that backward does not have to infer them from rounded output.
extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_forward(
    const __grid_constant__ Params p
) {
    const unsigned lane = threadIdx.x & (lanes - 1);
    const unsigned warp = threadIdx.x / lanes;
    const unsigned warps = blockDim.x / lanes;
    __shared__ float partial_value[4][dim], maxima[4], masses[4];
    const unsigned pos = p.q_start + blockIdx.x;
    const unsigned h = blockIdx.y;
    const size_t qr = q_row(p, pos, h);
    const unsigned kv_head = h / (p.q_heads / p.kv_heads);
    const unsigned first = max(p.k_start, antfly_relative_gqa_begin(pos + 1, p.window));
    const __nv_bfloat16* relative = bias(p, qr);
    float q[4], value[4] = {};
    load(q, p.q + qr * dim, lane);
    // Include the sink as a key with a zero value.
    float maximum = warp == 0 ? __bfloat162float(p.sinks[qr]) : -INFINITY;
    float denominator = warp == 0 ? 1.0f : 0.0f;
    for (unsigned key = first + warp; key <= pos; key += warps) {
        const size_t kr = k_row(p, key, kv_head);
        float k[4], v[4];
        load(k, p.k + kr * dim, lane);
        load(v, p.v + kr * dim, lane);
        const float score = antfly_relative_gqa_score(dot(q, k), p.score_scale, relative, p.extent, pos - key);
        const float new_max = fmaxf(maximum, score);
        const float previous = __expf(maximum - new_max);
        const float current = __expf(score - new_max);
        denominator = __fmaf_rn(previous, denominator, current);
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j)
            value[j] = __fmaf_rn(current, v[j], value[j] * previous);
        maximum = new_max;
    }
    if (warps > 1) {
        if (lane == 0) {
            maxima[warp] = maximum;
            masses[warp] = denominator;
        }
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j)
            partial_value[warp][j * lanes + lane] = value[j];
        __syncthreads();
        if (warp != 0) return;
        for (unsigned w = 1; w < warps; ++w) maximum = fmaxf(maximum, maxima[w]);
        denominator = 0.0f;
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j) value[j] = 0.0f;
        for (unsigned w = 0; w < warps; ++w) {
            const float mass = __expf(maxima[w] - maximum);
            denominator = __fmaf_rn(mass, masses[w], denominator);
            #pragma unroll
            for (unsigned j = 0; j < 4; ++j)
                value[j] = __fmaf_rn(mass, partial_value[w][j * lanes + lane], value[j]);
        }
    }
    const float inverse = 1.0f / denominator;
    if (lane == 0) {
        p.normalizers[qr * 2] = maximum;
        p.normalizers[qr * 2 + 1] = inverse;
    }
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) {
        const size_t i = qr * dim + j * lanes + lane;
        const float y = value[j] * inverse;
        p.ungated[i] = y;
        p.output[i] = __float2bfloat16_rn(y * sigmoid(__bfloat162float(p.gate[i])));
    }
}

// Single-tile attention publishes the unnormalized softmax weights in
// BF16 before the value contraction. The F32 denominator remains intact,
// and the normalized context is rounded to BF16 before applying the gate.
extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_single_tile(
    const __grid_constant__ Params p
) {
    const unsigned column = threadIdx.x;
    const unsigned lane = column & 31u;
    const unsigned warp = column / 32u;
    const unsigned pos = p.q_start + blockIdx.x;
    const unsigned head = blockIdx.y;
    const unsigned group = head / (p.q_heads / p.kv_heads);
    const size_t qr = q_row(p, pos, head);
    const unsigned first = max(p.k_start, antfly_relative_gqa_begin(pos + 1, p.window));
    const unsigned count = pos + 1 - first;
    const auto* relative = bias(p, qr);
    __shared__ float scores[32], denominator;
    float q[4];
    load(q, p.q + qr * dim, lane);
    for (unsigned key = warp; key < count; key += 4) {
        float k[4];
        load(k, p.k + k_row(p, first + key, group) * dim, lane);
        const float score = antfly_relative_gqa_score(dot(q, k), p.score_scale, relative, p.extent, count - 1 - key);
        if (lane == 0) scores[key] = score;
    }
    __syncthreads();
    if (column == 0) {
        const float sink = __bfloat162float(p.sinks[qr]);
        float maximum = sink;
        for (unsigned key = 0; key < count; ++key) maximum = fmaxf(maximum, scores[key]);
        float total = 0;
        for (unsigned key = 0; key < count; ++key) {
            const float weight = expf(scores[key] - maximum);
            total += weight;
            scores[key] = __bfloat162float(__float2bfloat16_rn(weight));
        }
        denominator = total + expf(sink - maximum);
        p.normalizers[qr * 2] = maximum;
        p.normalizers[qr * 2 + 1] = 1.0f / denominator;
    }
    __syncthreads();
    float value = 0;
    for (unsigned key = 0; key < count; ++key) {
        const size_t index = k_row(p, first + key, group) * dim + column;
        value = __fmaf_rn(scores[key], __bfloat162float(p.v[index]), value);
    }
    const size_t row = qr * dim + column;
    const float y = value / denominator;
    p.ungated[row] = y;
    p.output[row] = __float2bfloat16_rn(__bfloat162float(__float2bfloat16_rn(y)) * gate_factor(p, row));
}

// A query owns its own Q, relative-distance, sink and gate gradients.
extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_query_vjp(
    const __grid_constant__ Params p
) {
    const unsigned lane = threadIdx.x & (lanes - 1);
    const unsigned warp = threadIdx.x / lanes;
    const unsigned warps = blockDim.x / lanes;
    __shared__ float partial_q[4][dim];
    const unsigned pos = p.q_start + blockIdx.x;
    const unsigned h = blockIdx.y;
    const size_t qr = q_row(p, pos, h);
    const unsigned kv_head = h / (p.q_heads / p.kv_heads);
    const unsigned first = max(p.k_start, antfly_relative_gqa_begin(pos + 1, p.window));
    const __nv_bfloat16* relative = bias(p, qr);
    float q[4], grad[4], ungated[4], dq[4] = {};
    load(q, p.q + qr * dim, lane);
    load(ungated, p.ungated + qr * dim, lane);
    upstream(p, qr, lane, grad);
    if (p.bf16_probability_context) {
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j) ungated[j] = __bfloat162float(__float2bfloat16_rn(ungated[j]));
    }
    const float center = dot(grad, ungated);
    const float maximum = p.normalizers[qr * 2];
    const float inverse = p.normalizers[qr * 2 + 1];
    if (warp == 0 && lane == 0) {
        p.center[qr] = center;
        p.dsink[qr] = -(exp_score(p, __bfloat162float(p.sinks[qr]) - maximum) * inverse) * center;
    }
    if (warp == 0)
        for (unsigned d = pos + 1 - first + lane; d < p.extent; d += lanes)
            p.dr[qr * p.extent + d] = 0;
    for (unsigned key = first + warp; key <= pos; key += warps) {
        const size_t kr = k_row(p, key, kv_head);
        float k[4], v[4];
        load(k, p.k + kr * dim, lane);
        load(v, p.v + kr * dim, lane);
        const unsigned distance = pos - key;
        const float score = antfly_relative_gqa_score(dot(q, k), p.score_scale, relative, p.extent, distance);
        const float probability = exp_score(p, score - maximum) * inverse;
        const float ds = probability * (dot(grad, v) - center);
        if (lane == 0 && distance < p.extent) p.dr[qr * p.extent + distance] = ds;
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j)
            dq[j] = __fmaf_rn(ds * p.score_scale, k[j], dq[j]);
    }
    if (warps > 1) {
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j)
            partial_q[warp][j * lanes + lane] = dq[j];
        __syncthreads();
        if (warp != 0) return;
        for (unsigned w = 1; w < warps; ++w) {
            #pragma unroll
            for (unsigned j = 0; j < 4; ++j) dq[j] += partial_q[w][j * lanes + lane];
        }
    }
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) {
        const size_t i = qr * dim + j * lanes + lane;
        p.dq[i] = dq[j];
        p.gated_upstream[i] = grad[j];
        const float gate = gate_factor(p, i);
        p.dgate[i] = (p.upstream[i] * gate) * ungated[j] * (1.0f - gate);
    }
}

namespace {

__device__ void add_key_value_gradient(const Params& p, unsigned key, unsigned pos, unsigned head, unsigned lane,
                                       const float (&k)[4], const float (&v)[4], float (&dk)[4], float (&dv)[4]) {
    const size_t qr = q_row(p, pos, head);
    float q[4], grad[4];
    load(q, p.q + qr * dim, lane);
    load(grad, p.gated_upstream + qr * dim, lane);
    const float score = antfly_relative_gqa_score(dot(q, k), p.score_scale, bias(p, qr), p.extent, pos - key);
    const float probability = exp_score(p, score - p.normalizers[qr * 2]) * p.normalizers[qr * 2 + 1];
    const float value_probability = p.bf16_probability_context
        ? __bfloat162float(__float2bfloat16_rn(probability)) : probability;
    const float ds = probability * (dot(grad, v) - p.center[qr]);
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) {
        dk[j] = __fmaf_rn(ds * p.score_scale, q[j], dk[j]);
        dv[j] = __fmaf_rn(value_probability, grad[j], dv[j]);
    }
}

} // namespace

// A key owns all of its shared-head contributions. The visit order is fixed
// so dK and dV do not need floating-point atomic accumulation.
extern "C" __global__ void antfly_causal_relative_gqa_d128_bf16_training_kv_vjp(
    const __grid_constant__ Params p
) {
    const unsigned lane = threadIdx.x & (lanes - 1);
    const unsigned warp = threadIdx.x / lanes;
    const unsigned warps = blockDim.x / lanes;
    __shared__ float partial_k[4][dim], partial_v[4][dim];
    const unsigned key = p.k_start + blockIdx.x;
    const unsigned kv_head = blockIdx.y;
    const unsigned group_size = p.q_heads / p.kv_heads;
    const size_t kr = k_row(p, key, kv_head);
    float k[4], v[4], dk[4] = {}, dv[4] = {};
    load(k, p.k + kr * dim, lane);
    load(v, p.v + kr * dim, lane);
    const unsigned q_end = p.q_start + p.rows;
    const unsigned last = p.window && key < q_end && p.window < q_end - key ? key + p.window : q_end;
    if (p.bf16_probability_context) {
        // Efficient attention rounds the value gradient of each replicated
        // head before reducing those gradients back into the shared KV head.
        for (unsigned offset = 0; offset < group_size; ++offset) {
            float head_dv[4] = {};
            for (unsigned pos = max(key, p.q_start) + warp; pos < last; pos += warps)
                add_key_value_gradient(p, key, pos, kv_head * group_size + offset, lane, k, v, dk, head_dv);
            if (warps > 1) {
                #pragma unroll
                for (unsigned j = 0; j < 4; ++j) partial_v[warp][j * lanes + lane] = head_dv[j];
                __syncthreads();
                if (warp == 0) {
                    for (unsigned w = 1; w < warps; ++w) {
                        #pragma unroll
                        for (unsigned j = 0; j < 4; ++j) head_dv[j] += partial_v[w][j * lanes + lane];
                    }
                }
                __syncthreads();
            }
            if (warp == 0) {
                #pragma unroll
                for (unsigned j = 0; j < 4; ++j) dv[j] += __bfloat162float(__float2bfloat16_rn(head_dv[j]));
            }
        }
    } else {
        for (unsigned pos = max(key, p.q_start) + warp; pos < last; pos += warps)
            for (unsigned offset = 0; offset < group_size; ++offset)
                add_key_value_gradient(p, key, pos, kv_head * group_size + offset, lane, k, v, dk, dv);
    }
    if (warps > 1) {
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j) {
            const unsigned component = j * lanes + lane;
            partial_k[warp][component] = dk[j];
            if (!p.bf16_probability_context) partial_v[warp][component] = dv[j];
        }
        __syncthreads();
        if (warp != 0) return;
        for (unsigned w = 1; w < warps; ++w) {
            #pragma unroll
            for (unsigned j = 0; j < 4; ++j) {
                const unsigned component = j * lanes + lane;
                dk[j] += partial_k[w][component];
                if (!p.bf16_probability_context) dv[j] += partial_v[w][component];
            }
        }
    }
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) {
        const size_t i = kr * dim + j * lanes + lane;
        p.dk[i] = dk[j];
        p.dv[i] = p.bf16_probability_context ? __bfloat162float(__float2bfloat16_rn(dv[j])) : dv[j];
    }
}
