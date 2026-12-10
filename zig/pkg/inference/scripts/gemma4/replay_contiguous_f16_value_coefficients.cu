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

// Compile with nvcc -O3 -arch=sm_121 -cubin for a captured-input CUDA replay.
// Launch a head by column-tile grid with 256 threads and two 128-column tiles.
#include "../../src/ops/cuda/generated/attention_decode_score_prework_hd256.cu"

// Replay of contiguous F16 local values. One CTA handles a single head and
// column tile.
extern "C" __global__ void
local_coefficients(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
  if (decode_scalars) {
    ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
  }
  unsigned begin = 0, end = 0;
  if (kv_seq_len && query_position_offset >= kv_position_offset) {
    ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
                             kv_position_offset, sliding_window, begin, end)
  }
  if (head_dim != 256 || block_count || end > physical_token_capacity ||
      end - begin > 544 || end - begin > score_capacity)
    return;
  if (blockDim.x % 32 || gridDim.y == 0 || gridDim.y > 8 || (256 % gridDim.y) ||
      blockDim.x * 2 < 256 / gridDim.y || num_heads == 0 || !num_kv_heads ||
      num_heads % num_kv_heads || gridDim.x != num_heads || value_format != 2 ||
      value_row_bytes % 4)
    return;
  constexpr float floor = -3.402823466e+38f;
  unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
  unsigned tile = blockIdx.y, columns = 256 / gridDim.y, head = blockIdx.x;
  unsigned keys = end - begin, stripes = (keys + 31) / 32;
  __shared__ float previous[17], alpha[544], beta[544];
  __shared__ unsigned flat[17];
  // Publish one maximum per 32 keys, then scan these maxima in the first warp.
  for (unsigned stripe = warp; stripe < stripes; stripe += blockDim.x / 32) {
    unsigned key = stripe * 32 + lane;
    float score = key < keys ? scores[head * score_capacity + key] : floor;
    float peak = antfly_gqa_warp_prefix_max(score);
    if (lane == 31)
      previous[stripe] = peak;
  }
  __syncthreads();
  if (!warp) {
    float peak =
        antfly_gqa_warp_prefix_max(lane < stripes ? previous[lane] : floor);
    float prev = __shfl_up_sync(0xffffffffu, peak, 1);
    if (lane < stripes)
      previous[lane] = lane ? prev : floor;
  }
  __syncthreads();
  for (unsigned stripe = warp; stripe < stripes; stripe += blockDim.x / 32) {
    unsigned key = stripe * 32 + lane;
    float score = key < keys ? scores[head * score_capacity + key] : floor;
    float prev = previous[stripe];
    unsigned raised = __any_sync(0xffffffffu, score > prev);
    float peak = antfly_gqa_warp_prefix_max(fmaxf(prev, score));
    float left = __shfl_up_sync(0xffffffffu, peak, 1);
    if (!lane)
      flat[stripe] = !raised && isfinite(prev);
    alpha[key] = key < keys ? expf((lane ? left : prev) - peak) : 1;
    beta[key] = key < keys ? expf(score - peak) : 0;
  }
  __syncthreads();
  // All threads participate in coefficient construction. Only column owners
  // consume the values. Both paths round in chronological key order.
  unsigned column = tile * columns + 2 * threadIdx.x;
  if (2 * threadIdx.x >= columns)
    return;
  unsigned kv_head = head / (num_heads / num_kv_heads);
  float2 sum = make_float2(0, 0);
  float denominator = 0;
  for (unsigned stripe = 0; stripe < stripes; ++stripe) {
    half2 data[32];
    unsigned count = min(32u, keys - 32 * stripe);
#pragma unroll
    for (unsigned j = 0; j < 32; ++j) {
      const half *row = reinterpret_cast<const half *>(
          v + size_t(begin + 32 * stripe + j) * value_row_bytes);
      data[j] =
          j < count
              ? *reinterpret_cast<const half2 *>(row + kv_head * 256 + column)
              : half2{};
    }
    if (flat[stripe]) {
#pragma unroll
      for (unsigned j = 0; j < 32; ++j)
        if (j < count) {
          float b = beta[32 * stripe + j];
          float2 val = __half22float2(data[j]);
          sum.x = __fmaf_rn(b, val.x, sum.x);
          sum.y = __fmaf_rn(b, val.y, sum.y);
          denominator = __fadd_rn(denominator, b);
        }
    } else {
#pragma unroll
      for (unsigned j = 0; j < 32; ++j)
        if (j < count) {
          float a = alpha[32 * stripe + j], b = beta[32 * stripe + j];
          float2 val = __half22float2(data[j]);
          sum.x = __fmaf_rn(b, val.x, __fmul_rn(sum.x, a));
          sum.y = __fmaf_rn(b, val.y, __fmul_rn(sum.y, a));
          denominator = __fmaf_rn(denominator, a, b);
        }
    }
  }
  dst[head * 256 + column] = denominator > 0 ? sum.x / denominator : 0;
  dst[head * 256 + column + 1] = denominator > 0 ? sum.y / denominator : 0;
}
