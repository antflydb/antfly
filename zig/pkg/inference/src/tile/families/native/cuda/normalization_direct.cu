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

// native-program:entry antfly_rms_norm_add_weighted_embedding_i32_q6_k_f32
extern "C" __global__ void antfly_rms_norm_add_weighted_embedding_i32_q6_k_f32(ANTFLY_CUDA_RMS_NORM_ADD_WEIGHTED_EMBEDDING_I32_Q6_K_F32_PARAMS) {
    unsigned int group_row = blockIdx.x;
    unsigned int rows = total * num_groups;
    if (group_row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int token_row = group_row / num_groups;
    unsigned int group = group_row - token_row * num_groups;
    unsigned int base = token_row * embedding_dim + group * group_dim;
    __shared__ float partial[256];
    float norm_scale = antfly_row_rms_tree_inverse(group_dim, eps, partial,
        [&](unsigned i) { return input[base + i]; });
    unsigned long long src_row = (unsigned long long)((unsigned int)ids[token_row]);
    unsigned int row_blocks = embedding_dim / 256u;
    for (unsigned int i = tid; i < group_dim; i += blockDim.x) {
        unsigned int col = group * group_dim + i;
        unsigned int block = col / 256u;
        unsigned int value_index = col - block * 256u;
        const unsigned char* bp = embedding_weight + (src_row * row_blocks + block) * 210ull;
        unsigned int idx = base + i;
        float token_value = antfly_q6k_value(bp, value_index);
        float normed_value = input[idx] * norm_scale * norm_weight[i];
        // The rounding of the gather then `antfly_add_weighted_scalars_f32`.
        dst[idx] = fmaf(token_value, lhs_scale, normed_value * rhs_scale);
    }
}
// native-program:entry antfly_gliner_qkv_rope_f32
extern "C" __global__ void antfly_gliner_qkv_rope_f32(
    float* q, float* k, float* v, const float* packed,
    unsigned int batch, unsigned int sequence, unsigned int heads,
    unsigned int dimension, float theta
) {
    const unsigned int index = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int half = dimension / 2u;
    const unsigned int count = batch * sequence * heads * half;
    if (index >= count) return;
    const unsigned int chunk = index / half, d = index % half;
    const unsigned int row = chunk / heads, head = chunk % heads;
    const unsigned int hidden = heads * dimension;
    const unsigned int source = row * 3u * hidden + head * dimension + d;
    const unsigned int dest = chunk * dimension + d;
    const float frequency = 1.0f / powf(theta, (2.0f * (float)d) / (float)dimension);
    const float angle = (float)(row % sequence) * frequency;
    const float s = sinf(angle), c = cosf(angle);
    const float q0 = packed[source], q1 = packed[source + half];
    const float k0 = packed[source + hidden], k1 = packed[source + hidden + half];
    q[dest] = q0 * c - q1 * s;
    q[dest + half] = q0 * s + q1 * c;
    k[dest] = k0 * c - k1 * s;
    k[dest + half] = k0 * s + k1 * c;
    v[dest] = packed[source + 2u * hidden];
    v[dest + half] = packed[source + 2u * hidden + half];
}
// native-program:entry antfly_row_softmax_f32_vec4_block1024
// One block owns a contiguous, four-wide vocabulary row. Keep each lane's
// source addition order and round the final division once per probability.
extern "C" __global__ void antfly_row_softmax_f32_vec4_block1024(
    float* output, const float* input, unsigned width
) {
    __shared__ float partials[32];
    const size_t base = (size_t)blockIdx.x * width;
    const float* row = input + base;
    float maximum = antfly_training_softmax_vector_rows<0>(row, width, 0.0f);
    maximum = antfly_training_softmax_block_reduce<true>(maximum, partials);
    float sum = antfly_training_softmax_vector_rows<1>(row, width, maximum);
    sum = antfly_training_softmax_block_reduce<false>(sum, partials);
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
        output[base + i] = __fdiv_rn(expf(row[i] - maximum), sum);
    }
}
// native-program:entry antfly_row_softmax_bf16_vec4_block1024_bf16
// The same row softmax over BF16 rows held as BF16 (the sampler's
// conditioning rows), publishing each probability's BF16 rounding: every
// lane reads the same values in the same order as the F32 entry over those
// rows, so the results are that entry's probabilities rounded to BF16 as
// the BF16 projection's operand packing rounds them, with half the bytes
// read and a quarter of the bytes written.
extern "C" __global__ void antfly_row_softmax_bf16_vec4_block1024_bf16(
    unsigned short* output, const unsigned short* input, unsigned width
) {
    __shared__ float partials[32];
    const size_t base = (size_t)blockIdx.x * width;
    const uint2* row4 = reinterpret_cast<const uint2*>(input + base);
    const unsigned short* row = input + base;
    float maximum = -3.40282346638528859812e+38f;
    for (unsigned offset = threadIdx.x; offset * 4 < width; offset += blockDim.x) {
        const uint2 packed = row4[offset];
        const float values[4] = {__uint_as_float(packed.x << 16), __uint_as_float(packed.x & 0xffff0000u), __uint_as_float(packed.y << 16), __uint_as_float(packed.y & 0xffff0000u)};
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j) maximum = antfly_training_softmax_accumulate<0>(maximum, values[j], 0.0f);
    }
    maximum = antfly_training_softmax_block_reduce<true>(maximum, partials);
    float sum = 0.0f;
    for (unsigned offset = threadIdx.x; offset * 4 < width; offset += blockDim.x) {
        const uint2 packed = row4[offset];
        const float values[4] = {__uint_as_float(packed.x << 16), __uint_as_float(packed.x & 0xffff0000u), __uint_as_float(packed.y << 16), __uint_as_float(packed.y & 0xffff0000u)};
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j) sum = antfly_training_softmax_accumulate<1>(sum, values[j], maximum);
    }
    sum = antfly_training_softmax_block_reduce<false>(sum, partials);
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
        const float probability = __fdiv_rn(expf(__uint_as_float((unsigned)row[i] << 16) - maximum), sum);
        output[base + i] = __bfloat16_as_ushort(__float2bfloat16_rn(probability));
    }
}
