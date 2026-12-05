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

// native-program:entry antfly_categorical_entropy_bf16_rows_256
extern "C" __global__ void antfly_categorical_entropy_bf16_rows_256(
    const float *logits, float *conditioning, const float *uniforms,
    unsigned *results, unsigned width, float temperature) {
    // Contiguous lane intervals preserve the categorical CDF's vocabulary order.
    constexpr unsigned lanes = 256;
    __shared__ double masses[lanes], moments[lanes];
    __shared__ float peaks[lanes];
    __shared__ unsigned indices[lanes], invalid;
    const unsigned lane = threadIdx.x, row = blockIdx.x;
    const size_t base = (size_t)row * width;
    unsigned *result = results + (size_t)row * 3;
    const unsigned span = 1 + (width - 1) / lanes;
    const size_t start = (size_t)lane * span;
    const unsigned begin = start < width ? (unsigned)start : width;
    const unsigned end = begin + min(span, width - begin);
    if (lane == 0) invalid = 0;
    __syncthreads();

    float peak = -__int_as_float(0x7f800000);
    unsigned best = begin;
    for (unsigned j = begin; j < end; ++j) {
        const float value = __fdiv_rn(logits[base + j], temperature);
        if (!isfinite(value)) atomicOr(&invalid, 1u);
        const unsigned bits = __float_as_uint(value);
        conditioning[base + j] = __uint_as_float((bits + 0x7fff + ((bits >> 16) & 1)) & 0xffff0000u);
        if (value > peak) {
            peak = value;
            best = j;
        }
    }
    peaks[lane] = peak;
    indices[lane] = best;
    __syncthreads();
    if (invalid) {
        if (lane == 0) {
            result[0] = ~0u;
            result[1] = ~0u;
            result[2] = 0;
        }
        return;
    }
    for (unsigned step = lanes / 2; step; step /= 2) {
        if (lane < step && (peaks[lane + step] > peaks[lane] ||
            (peaks[lane + step] == peaks[lane] && indices[lane + step] < indices[lane]))) {
            peaks[lane] = peaks[lane + step];
            indices[lane] = indices[lane + step];
        }
        __syncthreads();
    }
    peak = peaks[0];
    double sum = 0, moment = 0;
    for (unsigned j = begin; j < end; ++j) {
        const float delta = __fsub_rn(__fdiv_rn(logits[base + j], temperature), peak);
        const float weight = expf(delta);
        sum += weight;
        if (weight > 0) moment += (double)weight * delta;
    }
    masses[lane] = sum;
    moments[lane] = moment;
    __syncthreads();
    if (lane == 0) {
        double total = 0, weighted_delta = 0;
        for (unsigned i = 0; i < lanes; ++i) {
            const double mass = masses[i];
            masses[i] = total;
            total += mass;
            weighted_delta += moments[i];
        }
        const double threshold = total * uniforms[row];
        moments[0] = threshold;
        result[0] = indices[0];
        result[1] = ~0u;
        result[2] = __float_as_uint((float)(log(total) - weighted_delta / total));
        unsigned owner = 0;
        while (owner + 1 < lanes && masses[owner + 1] <= threshold) ++owner;
        indices[0] = owner;
    }
    __syncthreads();
    if (lane == indices[0]) {
        double cumulative = masses[lane];
        for (unsigned j = begin; j < end; ++j) {
            const float delta = __fsub_rn(__fdiv_rn(logits[base + j], temperature), peak);
            cumulative += expf(delta);
            if (cumulative > moments[0]) {
                result[1] = j;
                break;
            }
        }
    }
}
