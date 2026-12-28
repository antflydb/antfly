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

// Generated from zig/lib/tile/src/transducer_step.zig.
#include <math.h>
#include <cuda_fp16.h>
#ifndef INFINITY
#define INFINITY __int_as_float(0x7f800000)
#endif
static __device__ __forceinline__ float antfly_transducer_warp_sum(float v) {
    for (int offset = 16; offset; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
    return v;
}
struct AntflyTransducerJointParams { unsigned int window; unsigned int width; unsigned int batch; unsigned int frame_stride; };
struct AntflyTransducerAdvanceParams { unsigned int window; unsigned int vocab; unsigned int outputs; unsigned int blank; unsigned int max_symbols; unsigned int duration_count; unsigned int width; unsigned int log_capacity; unsigned int batch; unsigned int durations[8]; };
struct AntflyLstmStepParams { unsigned int width; unsigned int input_width; unsigned int projected_input; unsigned int batch; };
struct AntflyTransducerHeadParams { unsigned int rows; unsigned int width; unsigned int outputs; };
extern "C" __global__ void __launch_bounds__(32) antfly_lstm_step_masked_f32(const float *__restrict__ input, const float *__restrict__ input_weight, const float *__restrict__ state_weight, const float *__restrict__ bias, float *__restrict__ cell, const float *__restrict__ hidden_in, float *__restrict__ hidden_out, const float *__restrict__ state, const AntflyLstmStepParams p) {
    const unsigned int group = blockIdx.x, lane = threadIdx.x;
    // One SIMD group per hidden unit and sequence, the sequences of a
    // unit adjacent so they share its four weight rows in cache.
    const unsigned int h = p.width, n = p.input_width, j = group / p.batch, b = group - j * p.batch;
    if (j >= h) return;
    if (state[b * 8u + 4u] == 0.0f) {
        if (lane == 0u) hidden_out[b * h + j] = hidden_in[b * h + j];
        return;
    }
    const unsigned int input_stride = p.projected_input != 0u ? 4u * h : n;
    float acc[4] = { 0.0f, 0.0f, 0.0f, 0.0f };
    if (p.projected_input == 0u) {
        for (unsigned int k = lane; k < n; k += 32u) {
            const float x = input[b * input_stride + k];
            for (unsigned int g = 0u; g < 4u; ++g) acc[g] += input_weight[(g * h + j) * n + k] * x;
        }
    }
    for (unsigned int k = lane; k < h; k += 32u) {
        const float x = hidden_in[b * h + k];
        for (unsigned int g = 0u; g < 4u; ++g) acc[g] += state_weight[(g * h + j) * h + k] * x;
    }
    float pre[4];
    for (unsigned int g = 0u; g < 4u; ++g) {
        float sum = antfly_transducer_warp_sum(acc[g]);
        if (p.projected_input != 0u) sum += input[b * input_stride + g * h + j];
        pre[g] = sum + bias[g * h + j];
    }
    if (lane != 0u) return;
    const float i_gate = 1.0f / (1.0f + expf(-pre[0]));
    const float f_gate = 1.0f / (1.0f + expf(-pre[1]));
    const float g_gate = tanhf(pre[2]);
    const float o_gate = 1.0f / (1.0f + expf(-pre[3]));
    const float kept = f_gate * cell[b * h + j];
    const float added = i_gate * g_gate;
    const float c = kept + added;
    cell[b * h + j] = c;
    hidden_out[b * h + j] = o_gate * tanhf(c);
}
extern "C" __global__ void __launch_bounds__(32) antfly_transducer_joint_input_f32(const float *__restrict__ projected, const float *__restrict__ hidden, const float *__restrict__ projector_weight, const float *__restrict__ projector_bias, const float *__restrict__ state, float *__restrict__ output, const AntflyTransducerJointParams p) {
    const unsigned int group = blockIdx.x, lane = threadIdx.x;
    // One SIMD group per output column and sequence, the sequences of a
    // column adjacent so they share its weight row in cache.
    const unsigned int w = p.width, j = group / p.batch, b = group - j * p.batch;
    if (j >= w) return;
    float sum = 0.0f;
    for (unsigned int k = lane; k < w; k += 32u) sum += projector_weight[j * w + k] * hidden[b * w + k];
    const float prediction = antfly_transducer_warp_sum(sum) + projector_bias[j];
    const unsigned int frame = (unsigned int)state[b * 8u + 0u], frames = (unsigned int)state[b * 8u + 2u];
    for (unsigned int r = lane; r < p.window; r += 32u) {
        const unsigned int out = (b * p.window + r) * w + j;
        if (frames == 0u) { output[out] = 0.0f; continue; }
        const unsigned int row = b * p.frame_stride + min(frame + r, frames - 1u);
        output[out] = fmaxf(projected[row * w + j] + prediction, 0.0f);
    }
}
static __device__ __forceinline__ unsigned int antfly_transducer_first_max(const float *__restrict__ values, unsigned int count, float *vals, unsigned int *ids, unsigned int tid) {
    float best = -INFINITY;
    unsigned int best_idx = 0xffffffffu;
    for (unsigned int i = tid; i < count; i += 256u) {
        const float v = values[i];
        if (v > best) { best = v; best_idx = i; }
    }
    vals[tid] = best;
    ids[tid] = best_idx;
    __syncthreads();
    for (unsigned int stride = 128u; stride != 0u; stride >>= 1u) {
        if (tid < stride) {
            const float other = vals[tid + stride];
            const unsigned int other_idx = ids[tid + stride];
            if (other > vals[tid] || (other == vals[tid] && other_idx < ids[tid])) { vals[tid] = other; ids[tid] = other_idx; }
        }
        __syncthreads();
    }
    const unsigned int found = ids[0];
    __syncthreads();
    return (count == 0u || isnan(values[0]) || found == 0xffffffffu) ? 0u : found;
}
extern "C" __global__ void __launch_bounds__(256) antfly_transducer_greedy_advance_f32(const float *__restrict__ logits, const float *__restrict__ table, float *__restrict__ state, float *__restrict__ log, float *__restrict__ input, const AntflyTransducerAdvanceParams p) {
    const unsigned int tid = threadIdx.x, sequence = blockIdx.x;
    if (sequence >= p.batch) return;
    logits += sequence * p.window * p.outputs;
    state += sequence * 8u;
    log += sequence * p.log_capacity * 4u;
    input += sequence * p.width;
    __shared__ float vals[256];
    __shared__ unsigned int ids[256];
    unsigned int frame = (unsigned int)state[0];
    unsigned int symbols = (unsigned int)state[1];
    const unsigned int frames = (unsigned int)state[2];
    unsigned int count = (unsigned int)state[3];
    unsigned int steps = (unsigned int)state[5];
    unsigned int emitted = 0u, token = 0u;
    if (frame < frames) {
        const unsigned int start = frame;
        const unsigned int end = min(start + p.window, frames);
        while (frame < end) {
            steps += 1u;
            const float *__restrict__ row = logits + (frame - start) * p.outputs;
            const unsigned int id = antfly_transducer_first_max(row, p.vocab, vals, ids, tid);
            unsigned int duration = p.durations[antfly_transducer_first_max(row + p.vocab, p.duration_count, vals, ids, tid)];
            if (id != p.blank) {
                if (tid == 0u && count < p.log_capacity) {
                    log[count * 4u + 0u] = (float)id;
                    log[count * 4u + 1u] = (float)frame;
                    log[count * 4u + 2u] = (float)duration;
                    log[count * 4u + 3u] = 0.0f;
                }
                count += 1u;
                symbols += 1u;
                emitted = 1u;
                token = id;
            } else if (duration == 0u) duration = 1u;
            if (duration == 0u && symbols >= p.max_symbols) duration = 1u;
            if (duration > 0u) symbols = 0u;
            frame += duration;
            if (emitted != 0u) break;
        }
    }
    if (tid == 0u) {
        state[0] = (float)frame;
        state[1] = (float)symbols;
        state[3] = (float)count;
        state[4] = (float)emitted;
        state[5] = (float)steps;
    }
    if (emitted != 0u) for (unsigned int j = tid; j < p.width; j += 256u) input[j] = (table[token * p.width + j]);
}
static __device__ __forceinline__ float4 antfly_transducer_h4(const __half *__restrict__ p, unsigned int k) {
    const uint2 raw = reinterpret_cast<const uint2 *>(p)[k];
    const float2 lo = __half22float2(*reinterpret_cast<const __half2 *>(&raw.x));
    const float2 hi = __half22float2(*reinterpret_cast<const __half2 *>(&raw.y));
    return make_float4(lo.x, lo.y, hi.x, hi.y);
}
static __device__ __forceinline__ float4 antfly_transducer_f4(const float *p, unsigned int k) { return reinterpret_cast<const float4 *>(p)[k]; }
static __device__ __forceinline__ float antfly_transducer_dot4(float4 a, float4 b) { return a.x * b.x + a.y * b.y + a.z * b.z + a.w * b.w; }
extern "C" __global__ void __launch_bounds__(32) antfly_lstm_step_masked_f16w(const float *__restrict__ input, const __half *__restrict__ input_weight, const __half *__restrict__ state_weight, const float *__restrict__ bias, float *__restrict__ cell, const float *__restrict__ hidden_in, float *__restrict__ hidden_out, const float *__restrict__ state, const AntflyLstmStepParams p) {
    const unsigned int group = blockIdx.x, lane = threadIdx.x;
    const unsigned int h = p.width, n = p.input_width, j = group / p.batch, b = group - j * p.batch;
    if (j >= h) return;
    if (state[b * 8u + 4u] == 0.0f) {
        if (lane == 0u) hidden_out[b * h + j] = hidden_in[b * h + j];
        return;
    }
    const unsigned int input_stride = p.projected_input != 0u ? 4u * h : n;
    float acc[4] = { 0.0f, 0.0f, 0.0f, 0.0f };
    if (p.projected_input == 0u) {
        for (unsigned int k = lane; k < n / 4u; k += 32u) {
            const float4 x = antfly_transducer_f4(input + b * input_stride, k);
            for (unsigned int g = 0u; g < 4u; ++g) acc[g] += antfly_transducer_dot4(antfly_transducer_h4(input_weight + (g * h + j) * n, k), x);
        }
    }
    for (unsigned int k = lane; k < h / 4u; k += 32u) {
        const float4 x = antfly_transducer_f4(hidden_in + b * h, k);
        for (unsigned int g = 0u; g < 4u; ++g) acc[g] += antfly_transducer_dot4(antfly_transducer_h4(state_weight + (g * h + j) * h, k), x);
    }
    float pre[4];
    for (unsigned int g = 0u; g < 4u; ++g) {
        float sum = antfly_transducer_warp_sum(acc[g]);
        if (p.projected_input != 0u) sum += input[b * input_stride + g * h + j];
        pre[g] = sum + bias[g * h + j];
    }
    if (lane != 0u) return;
    const float i_gate = 1.0f / (1.0f + expf(-pre[0]));
    const float f_gate = 1.0f / (1.0f + expf(-pre[1]));
    const float g_gate = tanhf(pre[2]);
    const float o_gate = 1.0f / (1.0f + expf(-pre[3]));
    const float kept = f_gate * cell[b * h + j];
    const float added = i_gate * g_gate;
    const float c = kept + added;
    cell[b * h + j] = c;
    hidden_out[b * h + j] = o_gate * tanhf(c);
}
extern "C" __global__ void __launch_bounds__(32) antfly_transducer_joint_input_f16w(const float *__restrict__ projected, const float *__restrict__ hidden, const __half *__restrict__ projector_weight, const float *__restrict__ projector_bias, const float *__restrict__ state, float *__restrict__ output, const AntflyTransducerJointParams p) {
    const unsigned int group = blockIdx.x, lane = threadIdx.x;
    const unsigned int w = p.width, j = group / p.batch, b = group - j * p.batch;
    if (j >= w) return;
    float sum = 0.0f;
    for (unsigned int k = lane; k < w / 4u; k += 32u) sum += antfly_transducer_dot4(antfly_transducer_h4(projector_weight + j * w, k), antfly_transducer_f4(hidden + b * w, k));
    const float prediction = antfly_transducer_warp_sum(sum) + projector_bias[j];
    const unsigned int frame = (unsigned int)state[b * 8u + 0u], frames = (unsigned int)state[b * 8u + 2u];
    for (unsigned int r = lane; r < p.window; r += 32u) {
        const unsigned int out = (b * p.window + r) * w + j;
        if (frames == 0u) { output[out] = 0.0f; continue; }
        const unsigned int row = b * p.frame_stride + min(frame + r, frames - 1u);
        output[out] = fmaxf(projected[row * w + j] + prediction, 0.0f);
    }
}
extern "C" __global__ void __launch_bounds__(256) antfly_transducer_greedy_advance_f16t(const float *__restrict__ logits, const __half *__restrict__ table, float *__restrict__ state, float *__restrict__ log, float *__restrict__ input, const AntflyTransducerAdvanceParams p) {
    const unsigned int tid = threadIdx.x, sequence = blockIdx.x;
    if (sequence >= p.batch) return;
    logits += sequence * p.window * p.outputs;
    state += sequence * 8u;
    log += sequence * p.log_capacity * 4u;
    input += sequence * p.width;
    __shared__ float vals[256];
    __shared__ unsigned int ids[256];
    unsigned int frame = (unsigned int)state[0];
    unsigned int symbols = (unsigned int)state[1];
    const unsigned int frames = (unsigned int)state[2];
    unsigned int count = (unsigned int)state[3];
    unsigned int steps = (unsigned int)state[5];
    unsigned int emitted = 0u, token = 0u;
    if (frame < frames) {
        const unsigned int start = frame;
        const unsigned int end = min(start + p.window, frames);
        while (frame < end) {
            steps += 1u;
            const float *__restrict__ row = logits + (frame - start) * p.outputs;
            const unsigned int id = antfly_transducer_first_max(row, p.vocab, vals, ids, tid);
            unsigned int duration = p.durations[antfly_transducer_first_max(row + p.vocab, p.duration_count, vals, ids, tid)];
            if (id != p.blank) {
                if (tid == 0u && count < p.log_capacity) {
                    log[count * 4u + 0u] = (float)id;
                    log[count * 4u + 1u] = (float)frame;
                    log[count * 4u + 2u] = (float)duration;
                    log[count * 4u + 3u] = 0.0f;
                }
                count += 1u;
                symbols += 1u;
                emitted = 1u;
                token = id;
            } else if (duration == 0u) duration = 1u;
            if (duration == 0u && symbols >= p.max_symbols) duration = 1u;
            if (duration > 0u) symbols = 0u;
            frame += duration;
            if (emitted != 0u) break;
        }
    }
    if (tid == 0u) {
        state[0] = (float)frame;
        state[1] = (float)symbols;
        state[3] = (float)count;
        state[4] = (float)emitted;
        state[5] = (float)steps;
    }
    if (emitted != 0u) for (unsigned int j = tid; j < p.width; j += 256u) input[j] = __half2float(table[token * p.width + j]);
}
extern "C" __global__ void __launch_bounds__(128) antfly_transducer_joint_head_f16w(const float *__restrict__ joint, const __half *__restrict__ weight, const float *__restrict__ bias, float *__restrict__ logits, const AntflyTransducerHeadParams p) {
    const unsigned int tid = threadIdx.x, group = blockIdx.x, lane = tid & 31u, simd = tid >> 5u;
    __shared__ __align__(16) float x[5120];
    const unsigned int w = p.width, rows = p.rows;
    for (unsigned int i = tid; i < rows * w; i += 128u) x[i] = joint[i];
    __syncthreads();
    for (unsigned int q = 0u; q < 2u; ++q) {
        const unsigned int o = (group * 4u + simd) * 2u + q;
        if (o >= p.outputs) return;
        float acc[8];
        for (unsigned int r = 0u; r < 8u; ++r) acc[r] = 0.0f;
        for (unsigned int k = lane; k < w / 4u; k += 32u) {
            const float4 wv = antfly_transducer_h4(weight + o * w, k);
            for (unsigned int r = 0u; r < rows; ++r) acc[r] += antfly_transducer_dot4(wv, antfly_transducer_f4(x + r * w, k));
        }
        for (unsigned int r = 0u; r < rows; ++r) {
            const float sum = antfly_transducer_warp_sum(acc[r]);
            if (lane == 0u) logits[r * p.outputs + o] = sum + bias[o];
        }
    }
}
