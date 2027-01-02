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

// Generated from zig/lib/tile/src/native_convolution.zig (StencilReluDepthwise, GatedDepthwiseSilu).
extern "C" __global__ void antfly_conv2d_relu_depthwise_f32(float *out, const float *input, const float *dense_weight, const float *dense_bias, const float *depthwise_weight, const float *depthwise_bias, unsigned int channels, unsigned int height, unsigned int width, unsigned int mid_h, unsigned int mid_w, unsigned int out_h, unsigned int out_w, unsigned int kernel, unsigned int stride, unsigned int padding) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= channels * out_h * out_w) return;
    unsigned int ox = idx % out_w;
    unsigned int tmp = idx / out_w;
    unsigned int oy = tmp % out_h;
    unsigned int c = tmp / out_h;
    float acc = depthwise_bias[c];
    for (unsigned int ky = 0; ky < kernel; ++ky) {
        int my = (int)(oy * stride + ky) - (int)padding;
        if (my < 0 || my >= (int)mid_h) continue;
        for (unsigned int kx = 0; kx < kernel; ++kx) {
            int mx = (int)(ox * stride + kx) - (int)padding;
            if (mx < 0 || mx >= (int)mid_w) continue;
            float mid = dense_bias[c];
            for (unsigned int uy = 0; uy < kernel; ++uy) {
                int iy = (int)((unsigned int)my * stride + uy) - (int)padding;
                if (iy < 0 || iy >= (int)height) continue;
                for (unsigned int ux = 0; ux < kernel; ++ux) {
                    int ix = (int)((unsigned int)mx * stride + ux) - (int)padding;
                    if (ix < 0 || ix >= (int)width) continue;
                    mid += input[(unsigned int)iy * width + (unsigned int)ix] * dense_weight[(c * kernel + uy) * kernel + ux];
                }
            }
            mid = fmaxf(mid, 0.0f);
            acc += mid * depthwise_weight[(c * kernel + ky) * kernel + kx];
        }
    }
    out[idx] = acc;
}

extern "C" __global__ void antfly_gated_depthwise_silu_f32(float *out, const float *input, const float *weight, const float *bias, unsigned int rows, unsigned int dim, unsigned int kernel) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if ((size_t)idx >= (size_t)rows * dim) return;
    unsigned int row = idx / dim;
    unsigned int c = idx - row * dim;
    int pad = (int)((kernel - 1u) / 2u);
    float sum = 0.0f;
    for (unsigned int k = 0; k < kernel; ++k) {
        int source = (int)row + (int)k - pad;
        if (source < 0 || source >= (int)rows) continue;
        size_t base = (size_t)source * dim * 2u;
        float gated = input[base + c] / (1.0f + expf(-input[base + dim + c]));
        sum = __fadd_rn(sum, __fmul_rn(gated, weight[(size_t)c * kernel + k]));
    }
    float value = sum + bias[c];
    out[idx] = value / (1.0f + expf(-value));
}
