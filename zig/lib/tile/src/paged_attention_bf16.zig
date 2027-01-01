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

//! Paged F16-KV decode attention at head width 256 for CUDA
//! (`paged_attention_bf16`): F32 queries against F16 key/value pages named by
//! a per-item page table (inline in the launch packet or device resident),
//! split over key chunks of 32 or 128 with per-chunk partials and
//! max/denominator statistics, a grouped schedule that serves four query
//! heads per KV head (one or two query positions), the partial combine, the
//! F32-to-F16 append of new key/value rows, and the device step that advances
//! decode-graph positions and progress.
//!
//! Tile codegen writes this source to
//! `pkg/inference/src/ops/cuda/prototypes/paged_attention_bf16_programs.cu`;
//! `scripts/regen_cuda_standalone.py` builds `paged_attention_bf16.ptx`
//! (CUDA 13.0, compute_75).

pub const cuda_source =
    \\#include <cuda_fp16.h>
    \\#include <math.h>
    \\#include <stdint.h>
    \\
    \\struct PagedAttentionPage {
    \\  uint32_t tokens;
    \\  uint32_t query_position;
    \\  uint32_t block_count;
    \\  uint32_t block_offset;
    \\};
    \\struct PagedAttentionParams {
    \\  const float *q;
    \\  const __half *k;
    \\  const __half *v;
    \\  float *out;
    \\  float *partials;
    \\  float *statistics;
    \\  const float *new_k;
    \\  const float *new_v;
    \\  uint32_t items;
    \\  uint32_t heads;
    \\  uint32_t kv_heads;
    \\  uint32_t chunks;
    \\  uint32_t page_size;
    \\  uint32_t row_values;
    \\  uint32_t capacity;
    \\  PagedAttentionPage pages[64];
    \\  uint32_t blocks[4096];
    \\  const uint32_t *graph_progress;
    \\  uint32_t graph_step;
    \\  uint32_t page_table_offset;
    \\};
    \\static_assert(sizeof(PagedAttentionPage) == 16, "page ABI");
    \\static_assert(sizeof(PagedAttentionParams) == 17520, "packet ABI");
    \\
    \\struct PagedAttentionPageTable {
    \\  PagedAttentionPage pages[64];
    \\  uint32_t blocks[4096];
    \\};
    \\static_assert(sizeof(PagedAttentionPageTable) == 17408, "page table ABI");
    \\
    \\__device__ __forceinline__ const PagedAttentionPageTable *device_page_table(
    \\    const PagedAttentionParams &p) {
    \\  return p.page_table_offset == 0 ? nullptr :
    \\      reinterpret_cast<const PagedAttentionPageTable *>(
    \\          reinterpret_cast<const char *>(p.graph_progress) + p.page_table_offset);
    \\}
    \\
    \\__device__ __forceinline__ bool valid_page(const PagedAttentionParams &p,
    \\                                           const PagedAttentionPage &page,
    \\                                           uint32_t delta) {
    \\  if (p.page_size == 0 || page.tokens == 0 || page.block_count == 0 ||
    \\      page.block_offset > 4096 || page.block_count > 4096 - page.block_offset)
    \\    return false;
    \\  const uint64_t tokens = uint64_t(page.tokens) + delta;
    \\  return tokens <= uint64_t(page.block_count) * p.page_size &&
    \\         tokens <= UINT32_MAX && uint64_t(page.query_position) + delta < tokens;
    \\}
    \\
    \\// Shared live-page validation; delta remains in the caller's lexical scope.
    \\#define ANTFLY_ATTENTION_PAGE_PROGRESS() \
    \\const uint32_t progress = p.graph_progress ? *p.graph_progress : 0; \
    \\if (p.graph_progress && progress < p.graph_step) \
    \\return; \
    \\const uint32_t delta = p.graph_progress ? progress - (table ? 0 : p.graph_step) : 0; \
    \\if (!valid_page(p, page, delta)) \
    \\return;
    \\
    \\// Each page owns an exclusive writable tail. Host validation proves bounds,
    \\// physical capacity and non-aliasing before a single suffix is changed.
    \\template <unsigned Positions>
    \\__device__ __forceinline__ void write_paged_suffix(const PagedAttentionParams &p) {
    \\  const uint32_t row = blockIdx.y, item = row / Positions;
    \\  const uint32_t d = blockIdx.x * blockDim.x + threadIdx.x;
    \\  if (item >= p.items || d >= p.row_values)
    \\    return;
    \\  const auto *table = device_page_table(p);
    \\  const auto &page = table ? table->pages[item] : p.pages[item];
    \\  ANTFLY_ATTENTION_PAGE_PROGRESS()
    \\  const uint32_t tokens = page.tokens + delta;
    \\  if constexpr (Positions > 1)
    \\    if (tokens < Positions) return;
    \\  const uint32_t token = tokens - Positions + row % Positions;
    \\  if (token / p.page_size >= page.block_count)
    \\    return;
    \\  const uint32_t physical =
    \\      (table ? table->blocks : p.blocks)[page.block_offset + token / p.page_size] * p.page_size + token % p.page_size;
    \\  if (physical >= p.capacity)
    \\    return;
    \\  const uint32_t destination = physical * p.row_values + d;
    \\  const uint32_t source = row * p.row_values + d;
    \\  const_cast<__half *>(p.k)[destination] = __float2half_rn(p.new_k[source]);
    \\  const_cast<__half *>(p.v)[destination] = __float2half_rn(p.new_v[source]);
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_kv_write_f32_f16(
    \\    const __grid_constant__ PagedAttentionParams p) {
    \\  write_paged_suffix<1>(p);
    \\}
    \\extern "C" __global__ void antfly_paged_kv_write_pair_f32_f16(
    \\    const __grid_constant__ PagedAttentionParams p) {
    \\  write_paged_suffix<2>(p);
    \\}
    \\
    \\__device__ __forceinline__ float warp_sum(float x) {
    \\  for (int offset = 16; offset; offset /= 2)
    \\    x += __shfl_down_sync(0xffffffff, x, offset);
    \\  return x;
    \\}
    \\__device__ __forceinline__ float warp_max(float x) {
    \\  for (int offset = 16; offset; offset /= 2)
    \\    x = fmaxf(x, __shfl_down_sync(0xffffffff, x, offset));
    \\  return x;
    \\}
    \\
    \\// Small cohorts retain four warps per query head to fill the device.
    \\template <unsigned Chunk>
    \\__device__ __forceinline__ void
    \\attention_chunks(const PagedAttentionParams &p) {
    \\  const uint32_t head = blockIdx.x;
    \\  const uint32_t item = blockIdx.y / p.chunks;
    \\  const uint32_t chunk = blockIdx.y % p.chunks;
    \\  const uint32_t tid = threadIdx.x;
    \\  const uint32_t lane = tid % 32;
    \\  const uint32_t warp = tid / 32;
    \\  if (item >= p.items || head >= p.heads || blockDim.x != 128)
    \\    return;
    \\  const auto *table = device_page_table(p);
    \\  const auto &page = table ? table->pages[item] : p.pages[item];
    \\  ANTFLY_ATTENTION_PAGE_PROGRESS()
    \\  const uint32_t tokens = page.tokens + delta;
    \\  const uint32_t query_position = page.query_position + delta;
    \\  if (chunk * Chunk >= tokens || chunk * Chunk > query_position) {
    \\    const uint32_t row = (item * p.heads + head) * p.chunks + chunk;
    \\    p.partials[row * 256 + tid] = 0.f;
    \\    p.partials[row * 256 + tid + 128] = 0.f;
    \\    if (tid == 0) {
    \\      p.statistics[row * 2] = -INFINITY;
    \\      p.statistics[row * 2 + 1] = 0.f;
    \\    }
    \\    return;
    \\  }
    \\  const uint32_t kv_head = head / (p.heads / p.kv_heads);
    \\  const uint32_t q_base = (item * p.heads + head) * 256;
    \\  __shared__ float scores[Chunk];
    \\  __shared__ float maximum;
    \\  __shared__ float denominator;
    \\  float query[8];
    \\#pragma unroll
    \\  for (uint32_t d = 0; d < 8; ++d)
    \\    query[d] = p.q[q_base + lane + d * 32];
    \\#pragma unroll(Chunk == 32 ? 8 : 1)
    \\  for (uint32_t local_key = warp; local_key < Chunk; local_key += 4) {
    \\    const uint32_t key = chunk * Chunk + local_key;
    \\    const uint32_t logical_page = key / p.page_size;
    \\    uint32_t physical = p.capacity;
    \\    if (key < tokens && key <= query_position &&
    \\        logical_page < page.block_count)
    \\      physical = (table ? table->blocks : p.blocks)[page.block_offset + logical_page] * p.page_size + key % p.page_size;
    \\    float score = 0;
    \\    if (physical < p.capacity) {
    \\      const uint32_t base = physical * p.row_values + kv_head * 256;
    \\#pragma unroll
    \\      for (uint32_t d = 0; d < 8; ++d)
    \\        score += query[d] * __half2float(p.k[base + lane + d * 32]);
    \\    }
    \\    score = warp_sum(score) * 0.0625f;
    \\    if (lane == 0)
    \\      scores[local_key] = physical < p.capacity ? score : -INFINITY;
    \\  }
    \\  __syncthreads();
    \\  if (warp == 0) {
    \\    if constexpr (Chunk == 32) {
    \\      float m = warp_max(scores[lane]);
    \\      m = __shfl_sync(0xffffffff, m, 0);
    \\      const float e = isfinite(m) ? expf(scores[lane] - m) : 0;
    \\      scores[lane] = e;
    \\      const float sum = warp_sum(e);
    \\      if (lane == 0) {
    \\        maximum = m;
    \\        denominator = sum;
    \\      }
    \\    } else {
    \\      float m = -INFINITY;
    \\      for (uint32_t key = lane; key < Chunk; key += 32)
    \\        m = fmaxf(m, scores[key]);
    \\      m = warp_max(m);
    \\      m = __shfl_sync(0xffffffff, m, 0);
    \\      float sum = 0;
    \\      for (uint32_t key = lane; key < Chunk; key += 32) {
    \\        const float e = isfinite(m) ? expf(scores[key] - m) : 0;
    \\        scores[key] = e;
    \\        sum += e;
    \\      }
    \\      sum = warp_sum(sum);
    \\      if (lane == 0) {
    \\        maximum = m;
    \\        denominator = sum;
    \\      }
    \\    }
    \\  }
    \\  __syncthreads();
    \\  float first = 0, second = 0;
    \\#pragma unroll(Chunk == 32 ? 32 : 1)
    \\  for (uint32_t local_key = 0; local_key < Chunk; ++local_key) {
    \\    const uint32_t key = chunk * Chunk + local_key;
    \\    if (key < tokens && key <= query_position && scores[local_key] != 0) {
    \\      const uint32_t physical =
    \\          (table ? table->blocks : p.blocks)[page.block_offset + key / p.page_size] * p.page_size + key % p.page_size;
    \\      if (physical < p.capacity) {
    \\        const uint32_t base = physical * p.row_values + kv_head * 256;
    \\        first += scores[local_key] * __half2float(p.v[base + tid]);
    \\        second += scores[local_key] * __half2float(p.v[base + tid + 128]);
    \\      }
    \\    }
    \\  }
    \\  const uint32_t index = (item * p.heads + head) * p.chunks + chunk;
    \\  p.partials[index * 256 + tid] = first;
    \\  p.partials[index * 256 + tid + 128] = second;
    \\  if (tid == 0) {
    \\    p.statistics[index * 2] = maximum;
    \\    p.statistics[index * 2 + 1] = denominator;
    \\  }
    \\}
    \\
    \\// Adjacent lanes cover one contiguous 256-element head. Borrowed half arrays
    \\// retain the scalar path if their base does not satisfy a 128-bit load.
    \\__device__ __forceinline__ void load_half8(const __half *src, float (&out)[8]) {
    \\  if ((reinterpret_cast<uintptr_t>(src) & 15u) == 0) {
    \\    const uint4 packed = *reinterpret_cast<const uint4 *>(src);
    \\    const uint32_t words[4] = {packed.x, packed.y, packed.z, packed.w};
    \\#pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\      out[2 * i] = __half2float(__ushort_as_half(uint16_t(words[i])));
    \\      out[2 * i + 1] = __half2float(__ushort_as_half(uint16_t(words[i] >> 16)));
    \\    }
    \\  } else {
    \\#pragma unroll
    \\    for (unsigned i = 0; i < 8; ++i)
    \\      out[i] = __half2float(src[i]);
    \\  }
    \\}
    \\
    \\template <unsigned Chunk, unsigned Positions = 1>
    \\__device__ __forceinline__ void
    \\attention_grouped_chunks(const PagedAttentionParams &p) {
    \\  const unsigned item = blockIdx.y / p.chunks, chunk = blockIdx.y % p.chunks;
    \\  const unsigned lane = threadIdx.x & 31, warp = threadIdx.x >> 5,
    \\                 kh = blockIdx.x, head = kh * 4 + (Positions == 1 ? warp : warp % 4);
    \\  const unsigned position = Positions == 1 ? 0 : warp / 4, query_row = item * Positions + position;
    \\  if (item >= p.items || head >= p.heads || p.heads != p.kv_heads * 4 ||
    \\      blockDim.x != Positions * 128)
    \\    return;
    \\  const auto *table = device_page_table(p);
    \\  const auto &page = table ? table->pages[item] : p.pages[item];
    \\  ANTFLY_ATTENTION_PAGE_PROGRESS()
    \\  const uint32_t tokens = page.tokens + delta;
    \\  const uint32_t query_position = page.query_position + delta;
    \\  if constexpr (Positions > 1)
    \\    if (query_position < Positions - 1) return;
    \\  // Use the last query for CTA-wide exits. Earlier queries can end in the
    \\  // preceding chunk and still have to participate in the page-table barrier.
    \\  if (chunk * Chunk >= tokens || chunk * Chunk > query_position) {
    \\    const unsigned row = (query_row * p.heads + head) * p.chunks + chunk;
    \\#pragma unroll
    \\    for (unsigned d = 0; d < 8; ++d)
    \\      p.partials[row * 256 + lane * 8 + d] = 0.f;
    \\    if (lane == 0) {
    \\      p.statistics[row * 2] = -INFINITY;
    \\      p.statistics[row * 2 + 1] = 0.f;
    \\    }
    \\    return;
    \\  }
    \\  __shared__ float scores[4 * Positions][Chunk];
    \\  // All four query heads use the same physical K/V row. Resolve it once per token.
    \\  __shared__ uint32_t bases[Chunk];
    \\  for (unsigned local = threadIdx.x; local < Chunk; local += blockDim.x) {
    \\    const uint32_t key = chunk * Chunk + local;
    \\    uint32_t base = UINT32_MAX;
    \\    if (key < tokens && key <= query_position) {
    \\      const uint32_t block = key / p.page_size;
    \\      if (block < page.block_count) {
    \\        const uint64_t physical = uint64_t((table ? table->blocks : p.blocks)[page.block_offset + block]) * p.page_size + key % p.page_size;
    \\        if (physical < p.capacity) base = uint32_t(physical * p.row_values + kh * 256);
    \\      }
    \\    }
    \\    bases[local] = base;
    \\  }
    \\  __syncthreads();
    \\  float query[8];
    \\#pragma unroll
    \\  for (unsigned d = 0; d < 8; ++d)
    \\    query[d] = p.q[(query_row * p.heads + head) * 256 + lane * 8 + d];
    \\#pragma unroll 1
    \\  for (unsigned local = 0; local < Chunk; ++local) {
    \\    unsigned base = bases[local];
    \\    if constexpr (Positions > 1)
    \\      if (chunk * Chunk + local > query_position - (Positions - 1 - position)) base = UINT32_MAX;
    \\    float score = 0.f;
    \\    if (base != UINT32_MAX) {
    \\      float key[8];
    \\      load_half8(p.k + base + lane * 8, key);
    \\#pragma unroll
    \\      for (unsigned d = 0; d < 8; ++d)
    \\        score += query[d] * key[d];
    \\    }
    \\    score = warp_sum(score) * 0.0625f;
    \\    if (lane == 0)
    \\      scores[warp][local] = base != UINT32_MAX ? score : -INFINITY;
    \\  }
    \\  __syncwarp();
    \\  float maximum = -INFINITY;
    \\#pragma unroll
    \\  for (unsigned local = lane; local < Chunk; local += 32)
    \\    maximum = fmaxf(maximum, scores[warp][local]);
    \\  maximum = warp_max(maximum);
    \\  maximum = __shfl_sync(0xffffffffu, maximum, 0);
    \\  float denominator = 0.f;
    \\#pragma unroll
    \\  for (unsigned local = lane; local < Chunk; local += 32) {
    \\    float e = isfinite(maximum) ? expf(scores[warp][local] - maximum) : 0.f;
    \\    scores[warp][local] = e;
    \\    denominator += e;
    \\  }
    \\  denominator = warp_sum(denominator);
    \\  denominator = __shfl_sync(0xffffffffu, denominator, 0);
    \\  __syncwarp();
    \\  float values[8] = {};
    \\#pragma unroll 1
    \\  for (unsigned local = 0; local < Chunk; ++local) {
    \\    const unsigned base = bases[local];
    \\    const float weight = scores[warp][local];
    \\    if (base != UINT32_MAX && weight != 0.f) {
    \\      float value[8];
    \\      load_half8(p.v + base + lane * 8, value);
    \\#pragma unroll
    \\      for (unsigned d = 0; d < 8; ++d)
    \\        values[d] += weight * value[d];
    \\    }
    \\  }
    \\  unsigned row = (query_row * p.heads + head) * p.chunks + chunk;
    \\#pragma unroll
    \\  for (unsigned d = 0; d < 8; ++d)
    \\    p.partials[row * 256 + lane * 8 + d] = values[d];
    \\  if (lane == 0) {
    \\    p.statistics[row * 2] = maximum;
    \\    p.statistics[row * 2 + 1] = denominator;
    \\  }
    \\}
    \\
    \\extern "C" __global__ void
    \\antfly_paged_attention_chunks32_d256(const __grid_constant__ PagedAttentionParams p) {
    \\  attention_chunks<32>(p);
    \\}
    \\extern "C" __global__ void
    \\antfly_paged_attention_chunks128_d256(const __grid_constant__ PagedAttentionParams p) {
    \\  attention_chunks<128>(p);
    \\}
    \\
    \\// The producer already resolved the page table and wrote per-chunk partials.
    \\// Combine uses only their geometry and storage.
    \\struct AttentionCombineParams {
    \\  float *out;
    \\  const float *partials;
    \\  const float *statistics;
    \\  uint32_t rows;
    \\  uint32_t chunks;
    \\};
    \\static_assert(sizeof(AttentionCombineParams) == 32, "partial reduction ABI");
    \\
    \\extern "C" __global__ void
    \\antfly_paged_attention_combine_partials_d256(const __grid_constant__ AttentionCombineParams p) {
    \\  const uint32_t row = blockIdx.x;
    \\  const uint32_t tid = threadIdx.x;
    \\  if (row >= p.rows || blockDim.x != 128)
    \\    return;
    \\  __shared__ float maximum;
    \\  __shared__ float denominator;
    \\  __shared__ float scales[32];
    \\  if (tid < 32) {
    \\    float m = -INFINITY;
    \\    for (uint32_t chunk = tid; chunk < p.chunks; chunk += 32)
    \\      m = fmaxf(m, p.statistics[(row * p.chunks + chunk) * 2]);
    \\    m = warp_max(m);
    \\    if (tid == 0)
    \\      maximum = m;
    \\  }
    \\  __syncthreads();
    \\  float sum = 0;
    \\  float first = 0, second = 0;
    \\  // Tile the scale staging rather than indexing a 32-entry shared array
    \\  // with the full document context. Shared memory stays constant as the
    \\  // admitted partial workspace grows with the number of chunks.
    \\  for (uint32_t tile = 0; tile < p.chunks; tile += 32) {
    \\    const uint32_t count = min(32u, p.chunks - tile);
    \\    if (tid < count) {
    \\      const uint32_t index = (row * p.chunks + tile + tid) * 2;
    \\      const float scale = expf(p.statistics[index] - maximum);
    \\      scales[tid] = scale;
    \\      // Lane tid visits chunks tid, tid+32, ... in the original sum order.
    \\      sum += scale * p.statistics[index + 1];
    \\    }
    \\    __syncthreads();
    \\    for (uint32_t local = 0; local < count; ++local) {
    \\      const uint32_t base = (row * p.chunks + tile + local) * 256;
    \\      first += scales[local] * p.partials[base + tid];
    \\      second += scales[local] * p.partials[base + tid + 128];
    \\    }
    \\    __syncthreads();
    \\  }
    \\  if (tid < 32) {
    \\    sum = warp_sum(sum);
    \\    if (tid == 0)
    \\      denominator = sum;
    \\  }
    \\  __syncthreads();
    \\  p.out[row * 256 + tid] = first / denominator;
    \\  p.out[row * 256 + tid + 128] = second / denominator;
    \\}
    \\
    \\// One ordered stream operation advances both graph steps and all M-RoPE axes.
    \\extern "C" __global__ void
    \\antfly_decode_graph_advance_positions(uint32_t *positions, uint32_t *progress, uint32_t count) {
    \\  if (blockIdx.x != 0 || blockDim.x != 512 || count == 0 || count > 384)
    \\    return;
    \\  if (threadIdx.x < count)
    \\    positions[threadIdx.x] += 1;
    \\  if (threadIdx.x == 0)
    \\    *progress += 1;
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_gqa4_chunks32_d256(
    \\    const __grid_constant__ PagedAttentionParams p) {
    \\  attention_grouped_chunks<32>(p);
    \\}
    \\extern "C" __global__ void antfly_paged_gqa4_chunks128_d256(
    \\    const __grid_constant__ PagedAttentionParams p) {
    \\  attention_grouped_chunks<128>(p);
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_gqa_pair_chunks32_d256(
    \\    const __grid_constant__ PagedAttentionParams p) {
    \\  attention_grouped_chunks<32, 2>(p);
    \\}
    \\
    \\#undef ANTFLY_ATTENTION_PAGE_PROGRESS
    \\
;
