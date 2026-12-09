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

// Generated from src/tile/families/gated_residual_streams_f32.zig.
#include <stdint.h>
#include <math.h>
struct StreamShape { unsigned int rows; unsigned int streams; unsigned int width; };
struct StridedAddShape { unsigned int rows; unsigned int streams; unsigned int width; unsigned int inject_row_stride; };
static __device__ __forceinline__ float stream_sigmoid(float x) { return 1.0f / (1.0f + expf(-x)); }
extern "C" __global__ void __launch_bounds__(128) antfly_stream_gated_mean_f32(const float *normalized, const float *gate, float *mixed, const StreamShape p) {
    const unsigned row = blockIdx.x, col = blockIdx.y * blockDim.x + threadIdx.x;
    if (row >= p.rows || col >= p.width) return;
    const uint64_t base = uint64_t(row) * p.streams * p.width + col;
    float sum = 0.0f;
    for (unsigned stream = 0; stream < p.streams; ++stream) {
        const uint64_t i = base + uint64_t(stream) * p.width;
        sum += normalized[i] * stream_sigmoid(gate[i]);
    }
    mixed[uint64_t(row) * p.width + col] = sum * (1.0f / float(p.streams));
}
extern "C" __global__ void __launch_bounds__(128) antfly_stream_gated_add_f32(const float *residual, const float *update, const float *inject, float *out, const StreamShape p) {
    const unsigned inject_stride = p.streams;
    const unsigned row = blockIdx.x, col = blockIdx.y * blockDim.x + threadIdx.x, stream = blockIdx.z;
    if (row >= p.rows || col >= p.width || stream >= p.streams) return;
    const uint64_t stream_row = uint64_t(row) * p.streams + stream;
    const uint64_t i = stream_row * p.width + col;
    const float scale = 2.0f * stream_sigmoid(inject[uint64_t(row) * inject_stride + stream]);
    out[i] = residual[i] + update[uint64_t(row) * p.width + col] * scale;
}
extern "C" __global__ void __launch_bounds__(128) antfly_stream_gated_add_strided_f32(const float *residual, const float *update, const float *inject, float *out, const StridedAddShape p) {
    const unsigned inject_stride = p.inject_row_stride;
    const unsigned row = blockIdx.x, col = blockIdx.y * blockDim.x + threadIdx.x, stream = blockIdx.z;
    if (row >= p.rows || col >= p.width || stream >= p.streams) return;
    const uint64_t stream_row = uint64_t(row) * p.streams + stream;
    const uint64_t i = stream_row * p.width + col;
    const float scale = 2.0f * stream_sigmoid(inject[uint64_t(row) * inject_stride + stream]);
    out[i] = residual[i] + update[uint64_t(row) * p.width + col] * scale;
}
