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

#include <cuda_runtime.h>
#include "../../gpu/depthwise_program.h"

namespace {

template<bool Backward>
__global__ void depthwise4(float* output, const float* input, const float* weight, unsigned steps, unsigned channels) {
    const unsigned index = blockIdx.x * blockDim.x + threadIdx.x;
    if (index >= steps * channels) return;
    const unsigned channel = index % channels;
    const unsigned time = index / channels;
    const size_t offset = (size_t)blockIdx.y * steps * channels;
    if constexpr (!Backward) {
        output[offset + index] = antfly_causal_depthwise<true, false, false, false, 4>(
            input + offset, weight, nullptr, time, channel, channels, 4, 0
        );
    } else {
        float value = 0.0f;
        #pragma unroll
        for (unsigned lag = 0; lag < 4; ++lag) {
            if (time + lag < steps)
                value = fmaf(input[offset + index + lag * channels], weight[channel * 4 + 3 - lag], value);
        }
        output[offset + index] = value;
    }
}

} // namespace

extern "C" int antfly_causal_depthwise4_f32(
    float* output, const float* input, const float* weight,
    unsigned batch, unsigned steps, unsigned channels, int backward, cudaStream_t stream
) {
    if (batch == 0 || steps == 0 || channels == 0) return cudaErrorInvalidValue;
    constexpr unsigned threads = 256;
    const dim3 grid((steps * channels + threads - 1) / threads, batch);
    if (backward) depthwise4<true><<<grid, threads, 0, stream>>>(output, input, weight, steps, channels);
    else depthwise4<false><<<grid, threads, 0, stream>>>(output, input, weight, steps, channels);
    return cudaPeekAtLastError();
}
