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
extern "C" __global__ void __launch_bounds__(32) antfly_lstm_step_masked_f32(const float *__restrict__ input, const float *__restrict__ input_weight, const float *__restrict__ state_weight, const float *__restrict__ bias, float *__restrict__ cell, const float *__restrict__ hidden_in, float *__restrict__ hidden_out, const float *__restrict__ state, const AntflyLstmStepParams p) {
    const unsigned int j = blockIdx.x, lane = threadIdx.x;
    const unsigned int h = p.width, n = p.input_width, batch = p.batch;
    if (j >= h) return;
    const unsigned int input_stride = p.projected_input != 0u ? 4u * h : n;
    float acc[8][4];
#pragma unroll
    for (unsigned int b = 0u; b < 8u; ++b) for (unsigned int g = 0u; g < 4u; ++g) acc[b][g] = 0.0f;
    if (p.projected_input == 0u) {
        for (unsigned int k = lane; k < n; k += 32u) {
            float wv[4];
            for (unsigned int g = 0u; g < 4u; ++g) wv[g] = input_weight[(g * h + j) * n + k];
#pragma unroll
            for (unsigned int b = 0u; b < 8u; ++b) {
                if (b >= batch) break;
                const float x = input[b * input_stride + k];
                for (unsigned int g = 0u; g < 4u; ++g) acc[b][g] += wv[g] * x;
            }
        }
    }
    for (unsigned int k = lane; k < h; k += 32u) {
        float wv[4];
        for (unsigned int g = 0u; g < 4u; ++g) wv[g] = state_weight[(g * h + j) * h + k];
#pragma unroll
        for (unsigned int b = 0u; b < 8u; ++b) {
            if (b >= batch) break;
            const float x = hidden_in[b * h + k];
            for (unsigned int g = 0u; g < 4u; ++g) acc[b][g] += wv[g] * x;
        }
    }
    // Every lane holds every sum; lane b finishes sequence b.
    float pre[4] = { 0.0f, 0.0f, 0.0f, 0.0f };
#pragma unroll
    for (unsigned int b = 0u; b < 8u; ++b) {
        if (b >= batch) break;
        for (unsigned int g = 0u; g < 4u; ++g) {
            float sum = antfly_transducer_warp_sum(acc[b][g]);
            if (p.projected_input != 0u) sum += input[b * input_stride + g * h + j];
            if (lane == b) pre[g] = sum + bias[g * h + j];
        }
    }
    if (lane >= batch) return;
    const unsigned int b = lane;
    if (state[b * 8u + 4u] == 0.0f) {
        hidden_out[b * h + j] = hidden_in[b * h + j];
        return;
    }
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
    const unsigned int j = blockIdx.x, lane = threadIdx.x;
    const unsigned int w = p.width;
    if (j >= w) return;
    for (unsigned int b = 0u; b < p.batch; ++b) {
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
    if (emitted != 0u) for (unsigned int j = tid; j < p.width; j += 256u) input[j] = table[token * p.width + j];
}
