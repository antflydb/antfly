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

// native-program:entry antfly_normalize_pair_f32_to_bf16
struct GatedResidualParams { uint width; float epsilon; uint rows, ordered; };

kernel void antfly_normalize_pair_f32_to_bf16(
    device const float *destination [[buffer(0)]],
    device const float *message [[buffer(1)]],
    device bfloat *pair [[buffer(2)]],
    constant GatedResidualParams &p [[buffer(3)]],
    uint row [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]]
) {
    const ulong base = ulong(row) * p.width;
    threadgroup float row_values[2304], segments[36];
    if (p.ordered && p.width == 2304u && p.rows <= 128u) {
        for (uint source = 0; source < 2; ++source) {
            device const float *input = source == 0u ? destination : message;
            for (uint i = tid; i < 2304u; i += 128u) row_values[i] = input[base + i];
            threadgroup_barrier(mem_flags::mem_threadgroup);
            const float mean = antfly_residual_mean_square_2304(row_values, p.rows, tid, segments);
            const float inv = precise::divide(1.0f, precise::sqrt(mean + p.epsilon));
            for (uint i = tid; i < 2304u; i += 128u)
                pair[2u * base + source * 2304u + i] = bfloat(row_values[i] * inv);
            threadgroup_barrier(mem_flags::mem_threadgroup);
        }
        return;
    }
    threadgroup float partial[4];
    float d = 0.0f, m = 0.0f;
    for (uint i = tid; i < p.width; i += 128u) {
        d = fma(destination[base + i], destination[base + i], d);
        m = fma(message[base + i], message[base + i], m);
    }
    const float dn = rsqrt(antfly_residual_mix_reduce(d, tid, partial) / float(p.width) + p.epsilon);
    const float mn = rsqrt(antfly_residual_mix_reduce(m, tid, partial) / float(p.width) + p.epsilon);
    for (uint i = tid; i < p.width; i += 128u) {
        pair[2u * base + i] = bfloat(destination[base + i] * dn);
        pair[2u * base + p.width + i] = bfloat(message[base + i] * mn);
    }
}

// native-program:entry antfly_gated_residual_rms_f32_to_bf16
inline float antfly_gated_residual(float destination, float message, float gain, float forget) {
    return (1.0f - precise::tanh(forget)) * destination + precise::tanh(gain) * message;
}

kernel void antfly_gated_residual_rms_f32_to_bf16(
    device const float *destination [[buffer(0)]],
    device const float *message [[buffer(1)]],
    device const float *gates [[buffer(2)]],
    device const bfloat *gamma [[buffer(3)]],
    device bfloat *output [[buffer(4)]],
    constant GatedResidualParams &p [[buffer(5)]],
    uint row [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]]
) {
    const ulong base = ulong(row) * p.width;
    threadgroup float row_values[2304], segments[36];
    if (p.ordered && p.width == 2304u && p.rows <= 128u) {
        #pragma clang fp contract(off)
        #pragma clang fp reassociate(off)
        for (uint i = tid; i < 2304u; i += 128u) {
            const float gain = precise::tanh(gates[2u * base + i]);
            const float keep = 1.0f - precise::tanh(gates[2u * base + 2304u + i]);
            row_values[i] = keep * destination[base + i] + gain * message[base + i];
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        const float mean = antfly_residual_mean_square_2304(row_values, p.rows, tid, segments);
        const float inv = precise::divide(1.0f, precise::sqrt(mean + p.epsilon));
        for (uint i = tid; i < 2304u; i += 128u)
            output[base + i] = bfloat((row_values[i] * inv) * float(gamma[i]));
        return;
    }
    threadgroup float partial[4];
    float square = 0.0f;
    for (uint i = tid; i < p.width; i += 128u) {
        const float value = antfly_gated_residual(destination[base + i], message[base + i],
            gates[2u * base + i], gates[2u * base + p.width + i]);
        if (p.width == 2304u) row_values[i] = value;
        square = fma(value, value, square);
    }
    const float norm = rsqrt(antfly_residual_mix_reduce(square, tid, partial) / float(p.width) + p.epsilon);
    for (uint i = tid; i < p.width; i += 128u) {
        const float value = p.width == 2304u ? row_values[i] : antfly_gated_residual(destination[base + i], message[base + i],
            gates[2u * base + i], gates[2u * base + p.width + i]);
        output[base + i] = bfloat((value * norm) * float(gamma[i]));
    }
}
