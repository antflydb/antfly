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
struct AntflyTransducerJointParams { unsigned int window; unsigned int width; };
struct AntflyTransducerAdvanceParams { unsigned int window; unsigned int vocab; unsigned int outputs; unsigned int blank; unsigned int max_symbols; unsigned int duration_count; unsigned int width; unsigned int log_capacity; unsigned int durations[8]; };
struct AntflyLstmCellParams { unsigned int width; };
extern "C" __global__ void antfly_transducer_joint_input_f32(const float *__restrict__ projected, const float *__restrict__ prediction, const float *__restrict__ state, float *__restrict__ output, const AntflyTransducerJointParams p) {
    const unsigned int gid = blockIdx.x * blockDim.x + threadIdx.x;
    if (gid >= p.window * p.width) return;
    const unsigned int r = gid / p.width, j = gid - r * p.width;
    const unsigned int frame = (unsigned int)state[0], frames = (unsigned int)state[2];
    if (frames == 0u) { output[gid] = 0.0f; return; }
    const unsigned int row = min(frame + r, frames - 1u);
    const float sum = projected[row * p.width + j] + prediction[j];
    output[gid] = fmaxf(sum, 0.0f);
}
extern "C" __global__ void antfly_lstm_cell_masked_f32(const float *__restrict__ gates, const float *__restrict__ bias, float *__restrict__ cell, float *__restrict__ hidden, const float *__restrict__ state, const AntflyLstmCellParams p) {
    const unsigned int j = blockIdx.x * blockDim.x + threadIdx.x;
    if (j >= p.width || state[4] == 0.0f) return;
    const unsigned int h = p.width;
    const float i_gate = 1.0f / (1.0f + expf(-(gates[j] + bias[j])));
    const float f_gate = 1.0f / (1.0f + expf(-(gates[h + j] + bias[h + j])));
    const float g_gate = tanhf(gates[2u * h + j] + bias[2u * h + j]);
    const float o_gate = 1.0f / (1.0f + expf(-(gates[3u * h + j] + bias[3u * h + j])));
    const float kept = f_gate * cell[j];
    const float added = i_gate * g_gate;
    const float c = kept + added;
    cell[j] = c;
    hidden[j] = o_gate * tanhf(c);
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
    const unsigned int tid = threadIdx.x;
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
