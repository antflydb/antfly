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

// Build: nvcc -O3 -ptx -arch=compute_80 -std=c++17 attention_match_pairs.cu
#include "row_program.cuh"
#include <cuda_fp16.h>
#include <cuda_fp8.h>

// Each fitted row represents two historical positions, with mass two.
// Expanding it twice gives the exact native decoder the fitted log(2) bias.
struct PairParams {
  unsigned short *keys, *values, *fit_k, *fit_v, *store_k, *store_v;
  const void *queries;
  float *errors;
  unsigned *offsets;
  const unsigned *position;
  uint2 *members;
  float *risk;
  unsigned *order;
  unsigned heads, groups, dim, protected_rows, pairs, capacity, prefix, start,
      count, formats;
};
template <bool BF> __device__ float read16(unsigned short v) {
  if constexpr (BF)
    return __bfloat162float(__ushort_as_bfloat16(v));
  else
    return __half2float(__ushort_as_half(v));
}
template <bool BF> __device__ unsigned short round16(float v) {
  if constexpr (BF)
    return __bfloat16_as_ushort(__float2bfloat16_rn(v));
  else
    return __half_as_ushort(__float2half_rn(v));
}
template <bool BF>
__device__ float query(const PairParams &p, unsigned pos, unsigned head,
                       unsigned d) {
  size_t i = (size_t(pos) * p.heads * p.groups + head) * p.dim + d;
  if constexpr (BF)
    return read16<true>(static_cast<const unsigned short *>(p.queries)[i]);
  else
    return static_cast<const float *>(p.queries)[i];
}
__device__ float sum(float x) {
  return __shfl_sync(0xffffffffu, antfly_row_warp_sum(x), 0);
}
// All rows in these blocks are outside the position-sensitive horizon. Pair
// rows with similar attention logits across query heads and four training
// positions. The fitted representatives can then be stored in any order.
template <bool BF> __device__ void match_rows(PairParams p) {
  constexpr unsigned block_rows = 32, feature_stride = 32;
  __shared__ float features[block_rows][feature_stride];
  __shared__ float distances[block_rows][block_rows];
  unsigned t = threadIdx.x, warp = t / 32, lane = t % 32, head = blockIdx.y;
  unsigned first = block_rows * blockIdx.x;
  unsigned n = min(block_rows, 2 * p.pairs - first);
  unsigned samples = min(4u, p.count), nf = samples * p.groups;
  for (unsigned job = warp; job < n * nf; job += blockDim.x / 32) {
    unsigned row = job / nf, f = job % nf;
    unsigned q = (f / p.groups) * p.count / samples;
    unsigned k = ((p.protected_rows + first + row) * p.heads + head) * p.dim;
    float dot = 0;
    for (unsigned d = lane; d < p.dim; d += 32)
      dot += read16<BF>(p.keys[k + d]) *
             query<BF>(p, q, head * p.groups + f % p.groups, d);
    dot = sum(dot);
    if (!lane)
      features[row][f] = dot;
  }
  __syncthreads();
  for (unsigned i = t; i < n * n; i += blockDim.x) {
    unsigned a = i / n, b = i % n;
    if (a >= b)
      continue;
    float cost = 0;
    for (unsigned f = 0; f < nf; ++f) {
      float delta = features[a][f] - features[b][f];
      cost = fmaf(delta, delta, cost);
    }
    distances[a][b] = cost;
  }
  __syncthreads();
  if (t)
    return;
  unsigned available = ~0u >> (32 - n);
  for (unsigned pair = 0; available; ++pair) {
    unsigned a = __ffs(available) - 1;
    available &= ~(1u << a);
    unsigned b = __ffs(available) - 1;
    for (unsigned rest = available & ~(1u << b); rest; rest &= rest - 1) {
      unsigned j = __ffs(rest) - 1;
      if (distances[a][j] < distances[a][b])
        b = j;
    }
    available &= ~(1u << b);
    p.members[((first / 2 + pair) * p.heads) + head] =
        make_uint2(first + a, first + b);
  }
}
// Fit K along the line between the exact keys by least squares in log mass.
// Fit V to the pair's attention output averaged over the training queries.
template <bool BF> __device__ void fit_pair(PairParams p) {
  unsigned pair = blockIdx.x, head = blockIdx.y, lane = threadIdx.x;
  unsigned width = p.heads * p.dim;
  uint2 rows = p.members[pair * p.heads + head];
  unsigned first = (p.protected_rows + rows.x) * width + head * p.dim;
  unsigned second = (p.protected_rows + rows.y) * width + head * p.dim;
  float numerator = 0, denominator = 0, weight = 0, risk = -INFINITY;
  for (unsigned row = 0; row < p.count; ++row)
    for (unsigned h = 0; h < p.groups; ++h) {
      float delta = 0, rhs = 0;
      for (unsigned d = lane; d < p.dim; d += 32) {
        float q = query<BF>(p, row, head * p.groups + h, d);
        float b = read16<BF>(p.keys[second + d]);
        delta += q * (read16<BF>(p.keys[first + d]) - b);
        rhs += q * b;
      }
      delta = sum(delta) * rsqrtf(float(p.dim));
      rhs = sum(rhs) * rsqrtf(float(p.dim));
      float target =
          fmaxf(delta, 0.f) + log1pf(expf(-fabsf(delta))) - 0.69314718056f;
      numerator += delta * target;
      denominator += delta * delta;
      weight += 1.f / (1.f + expf(-delta));
      risk = fmaxf(risk, logf(fmaxf(1e-12f, fabsf(delta))) + rhs + target);
    }
  float k = denominator > 1e-12f
                ? fminf(1.f, fmaxf(0.f, numerator / denominator))
                : .5f;
  float v = weight / (p.count * p.groups);
  if (!lane)
    p.risk[pair * p.heads + head] = risk;
  for (unsigned d = lane; d < p.dim; d += 32) {
    unsigned i = (pair * p.heads + head) * p.dim + d;
    float k1 = read16<BF>(p.keys[second + d]),
          v1 = read16<BF>(p.values[second + d]);
    p.fit_k[i] = round16<BF>(fmaf(k, read16<BF>(p.keys[first + d]) - k1, k1));
    p.fit_v[i] = round16<BF>(fmaf(v, read16<BF>(p.values[first + d]) - v1, v1));
  }
}
// Rank pairs by training mass times within-pair logit difference. The
// highest-risk quarter stays exact. The permutation is transient fit state.
__device__ void rank_rows(const float *scores, unsigned *order, unsigned heads,
                          unsigned rows, unsigned *index) {
  unsigned h = blockIdx.x, t = threadIdx.x;
  unsigned n = 1u << (32 - __clz(rows - 1));
  for (unsigned i = t; i < n; i += blockDim.x)
    index[i] = i;
  __syncthreads();
  for (unsigned span = 2; span <= n; span *= 2) {
    for (unsigned dist = span / 2; dist; dist /= 2) {
      for (unsigned i = t; i < n; i += blockDim.x) {
        unsigned j = i ^ dist;
        if (i >= j)
          continue;
        unsigned a = index[i], b = index[j];
        // Place invalid scores last and keep real rows ahead of padding on
        // ties.
        float x =
            a < rows ? fmaxf(scores[a * heads + h], -INFINITY) : -INFINITY;
        float y =
            b < rows ? fmaxf(scores[b * heads + h], -INFINITY) : -INFINITY;
        bool before = x > y || (x == y && a < b);
        if (before != ((i & span) == 0)) {
          index[i] = b;
          index[j] = a;
        }
      }
      __syncthreads();
    }
  }
  for (unsigned i = t; i < rows; i += blockDim.x)
    order[i * heads + h] = index[i];
}
extern "C" __global__ void rank_pair_mass_risk(PairParams p) {
  __shared__ unsigned index[4096];
  rank_rows(p.risk, p.order, p.heads, p.pairs, index);
}
__device__ unsigned char encode_fp8(float x) {
  return __nv_cvt_float_to_fp8(x, __NV_SATFINITE, __NV_E4M3);
}
__device__ float decode_fp8(unsigned char x) {
  return __half2float(
      static_cast<__half>(__nv_cvt_fp8_to_halfraw(x, __NV_E4M3)));
}
template <bool BF, unsigned Format> __device__ float operand(unsigned short x) {
  float value = read16<BF>(x);
  if constexpr (Format == 2)
    return decode_fp8(encode_fp8(value));
  return value;
}
template <bool BF, unsigned Format, unsigned D>
__device__ void summarize(PairParams p, unsigned row, unsigned qh,
                          float (&out)[D / 32], float &mass) {
  float maximum = -INFINITY, denom = 0;
  unsigned lane = threadIdx.x, head = qh / p.groups;
  float q[D / 32];
  for (unsigned i = 0; i < D / 32; ++i)
    q[i] = query<BF>(p, row, qh, i * 32 + lane);
  unsigned keep = p.pairs / 4, begin = Format == 1 ? 0 : p.protected_rows,
           n = Format == 1 ? p.pairs + keep : 2 * p.pairs;
  for (unsigned t = begin; t < begin + n; ++t) {
    bool fitted = Format == 1 && t >= 2 * keep;
    unsigned row_id = t;
    if constexpr (Format == 1) {
      unsigned rank = fitted ? t - keep : t / 2;
      unsigned pair = p.order[rank * p.heads + head];
      if (fitted)
        row_id = pair;
      else {
        uint2 m = p.members[pair * p.heads + head];
        row_id = p.protected_rows + ((t & 1) ? m.y : m.x);
      }
    }
    const unsigned short *k = fitted ? p.fit_k : p.keys,
                         *v = fitted ? p.fit_v : p.values;
    unsigned base = (row_id * p.heads + head) * D + lane;
    float dot = 0;
    for (unsigned i = 0; i < D / 32; ++i)
      dot += q[i] * operand<BF, Format>(k[base + 32 * i]);
    float s = sum(dot) * rsqrtf(float(D)) + (fitted ? 0.69314718056f : 0.f),
          next = fmaxf(s, maximum);
    float carry = expf(maximum - next), w = expf(s - next);
    denom = fmaf(carry, denom, w);
    for (unsigned i = 0; i < D / 32; ++i)
      out[i] = fmaf(carry, out[i], w * operand<BF, Format>(v[base + 32 * i]));
    maximum = next;
  }
  for (unsigned i = 0; i < D / 32; ++i)
    out[i] /= denom;
  mass = maximum + logf(denom);
}
// Validate every query head on positions excluded from fitting, after storage
// rounding.
template <bool BF, unsigned D> __device__ void validate_pair(PairParams p) {
  unsigned h = blockIdx.x, row = blockIdx.y;
  float exact[D / 32] = {}, exact_mass;
  summarize<BF, 0, D>(p, p.start + row, h, exact, exact_mass);
  for (unsigned mode = 1; mode <= 2; ++mode) {
    if (!(p.formats & mode))
      continue;
    float candidate[D / 32] = {}, mass;
    if (mode == 1)
      summarize<BF, 1, D>(p, p.start + row, h, candidate, mass);
    else
      summarize<BF, 2, D>(p, p.start + row, h, candidate, mass);
    float norm = 0, delta = 0;
    for (unsigned i = 0; i < D / 32; ++i) {
      norm += exact[i] * exact[i];
      float diff = exact[i] - candidate[i];
      delta += diff * diff;
    }
    float error = sqrtf(sum(delta) / fmaxf(sum(norm), 1e-12f));
    if (threadIdx.x == 0) {
      unsigned i = 4 * (row * p.heads * p.groups + h) + 2 * (mode - 1);
      p.errors[i] = fabsf(expm1f(mass - exact_mass));
      p.errors[i + 1] = error;
    }
  }
}
extern "C" __global__ void match_rows_f16_f32(PairParams p) {
  match_rows<false>(p);
}
extern "C" __global__ void match_rows_bf16(PairParams p) {
  match_rows<true>(p);
}
extern "C" __global__ void fit_pairs_f16_f32(PairParams p) {
  fit_pair<false>(p);
}
extern "C" __global__ void fit_pairs_bf16(PairParams p) { fit_pair<true>(p); }
extern "C" __global__ void validate_pairs_d256_f16_f32(PairParams p) {
  validate_pair<false, 256>(p);
}
extern "C" __global__ void validate_pairs_d128_bf16(PairParams p) {
  validate_pair<true, 128>(p);
}

// An offset table defines the variable physical capacity of each head.
template <bool Pack> __device__ void transfer(PairParams p) {
  unsigned row = blockIdx.x, head = blockIdx.y, from = p.offsets[head];
  unsigned format = p.offsets[p.heads + 1 + head];
  bool compact = format != 0;
  unsigned split = p.protected_rows, end = split + 2 * p.pairs;
  unsigned keep = format == 1 ? p.pairs / 4 : 0;
  bool history = compact && row >= split && row < end;
  bool fitted = history && row >= split + 2 * keep;
  unsigned packed_row = compact && row >= split + 2 * keep
                            ? (row < end ? split + keep + (row - split) / 2
                                         : row - (p.pairs - keep))
                            : row;
  if constexpr (Pack) {
    if (row >= p.prefix || (fitted && (row - split) % 2))
      return;
  } else if (row >= (p.position ? *p.position : p.start))
    return;
  for (unsigned d = threadIdx.x; d < p.dim; d += blockDim.x) {
    unsigned dense = (row * p.heads + head) * p.dim + d,
             dst = (from + packed_row) * p.dim + d;
    if constexpr (Pack) {
      if (fitted && format == 2) {
        unsigned other = dense + p.heads * p.dim;
        bool bf = p.dim == 128;
        auto encode = [&](const unsigned short *plane) {
          unsigned lo = encode_fp8(bf ? read16<true>(plane[dense])
                                      : read16<false>(plane[dense]));
          unsigned hi = encode_fp8(bf ? read16<true>(plane[other])
                                      : read16<false>(plane[other]));
          return static_cast<unsigned short>(lo | (hi << 8));
        };
        p.store_k[dst] = encode(p.keys);
        p.store_v[dst] = encode(p.values);
      } else {
        unsigned src = dense;
        if (format == 1 && history) {
          unsigned pair = p.order[((row - split) / 2) * p.heads + head];
          unsigned id = pair;
          if (!fitted) {
            uint2 m = p.members[pair * p.heads + head];
            id = split + (((row - split) & 1) ? m.y : m.x);
          }
          src = (id * p.heads + head) * p.dim + d;
        }
        p.store_k[dst] = fitted ? p.fit_k[src] : p.keys[src];
        p.store_v[dst] = fitted ? p.fit_v[src] : p.values[src];
      }
    } else if (fitted && format == 2) {
      unsigned shift = ((row - split) & 1) * 8;
      auto expand = [&](unsigned short word) {
        float f = decode_fp8(static_cast<unsigned char>(word >> shift));
        return p.dim == 128 ? round16<true>(f) : round16<false>(f);
      };
      p.keys[dense] = expand(p.store_k[dst]);
      p.values[dense] = expand(p.store_v[dst]);
    } else {
      p.keys[dense] = p.store_k[dst];
      p.values[dense] = p.store_v[dst];
    }
  }
}
extern "C" __global__ void pack_pair_cache_u16(PairParams p) {
  transfer<true>(p);
}
extern "C" __global__ void expand_pair_cache_u16(PairParams p) {
  transfer<false>(p);
}
extern "C" __global__ void append_pair_cache_u16(PairParams p) {
  unsigned h = blockIdx.y,
           row = (p.position ? *p.position : p.start) + blockIdx.x;
  unsigned off = p.offsets[h], removed = p.capacity - (p.offsets[h + 1] - off);
  for (unsigned d = threadIdx.x; d < p.dim; d += blockDim.x) {
    unsigned dest = (off + row - removed) * p.dim + d;
    unsigned src = ((p.position ? row : blockIdx.x) * p.heads + h) * p.dim + d;
    p.store_k[dest] = p.keys[src];
    p.store_v[dest] = p.values[src];
  }
}

// SnapKV for global grouped-query attention. Scores are conditioned on the
// eligible old interval. Its keys have already received all position
// transforms.
struct SnapParams {
  const unsigned short *keys, *values;
  const void *queries;
  float *probabilities, *votes, *pooled;
  unsigned *order, *selected;
  unsigned short *store_k, *store_v;
  const unsigned *logical_position;
  unsigned *compact_position;
  unsigned heads, groups, dim, protected_rows, eligible, removed, observations,
      prefix;
};
template <bool BF> __device__ void observation_vote(SnapParams p) {
  unsigned h = blockIdx.x, q = blockIdx.y, row = threadIdx.x / 32,
           lane = threadIdx.x % 32;
  unsigned qheads = p.heads * p.groups;
  const unsigned offset = (q * qheads + h) * p.dim;
  float query_vec[8];
  for (unsigned i = 0; i < p.dim / 32; ++i)
    query_vec[i] =
        BF ? read16<true>(static_cast<const unsigned short *>(
                 p.queries)[offset + i * 32 + lane])
           : static_cast<const float *>(p.queries)[offset + i * 32 + lane];
  float *scores = p.probabilities + (q * qheads + h) * p.eligible;
  float maximum = -INFINITY;
  for (unsigned k = row; k < p.eligible; k += blockDim.x / 32) {
    unsigned base = ((k + p.protected_rows) * p.heads + h / p.groups) * p.dim;
    float dot = 0;
    for (unsigned i = 0; i < p.dim / 32; ++i)
      dot += query_vec[i] * read16<BF>(p.keys[base + i * 32 + lane]);
    float score = sum(dot) * rsqrtf(float(p.dim));
    if (!lane)
      scores[k] = score;
    maximum = fmaxf(maximum, score);
  }
  __shared__ float partial[8];
  if (!lane)
    partial[row] = maximum;
  __syncthreads();
  maximum = -INFINITY;
  for (unsigned i = 0; i < blockDim.x / 32; ++i)
    maximum = fmaxf(maximum, partial[i]);
  __syncthreads();
  float denom = 0;
  for (unsigned k = threadIdx.x; k < p.eligible; k += blockDim.x) {
    float v = expf(scores[k] - maximum);
    scores[k] = v;
    denom += v;
  }
  denom = sum(denom);
  if (!lane)
    partial[row] = denom;
  __syncthreads();
  denom = 0;
  for (unsigned i = 0; i < blockDim.x / 32; ++i)
    denom += partial[i];
  for (unsigned k = threadIdx.x; k < p.eligible; k += blockDim.x)
    scores[k] /= denom;
}
extern "C" __global__ void snap_observe_f16_f32(SnapParams p) {
  observation_vote<false>(p);
}
extern "C" __global__ void snap_observe_bf16(SnapParams p) {
  observation_vote<true>(p);
}
extern "C" __global__ void snap_sum_votes(SnapParams p) {
  unsigned k = blockIdx.x * blockDim.x + threadIdx.x, h = blockIdx.y;
  if (k >= p.eligible)
    return;
  float score = 0;
  for (unsigned q = 0; q < p.observations; ++q)
    for (unsigned g = 0; g < p.groups; ++g)
      score +=
          p.probabilities[((q * p.heads + h) * p.groups + g) * p.eligible + k];
  p.votes[k * p.heads + h] = score;
}
extern "C" __global__ void snap_pool_votes(SnapParams p) {
  unsigned k = blockIdx.x * blockDim.x + threadIdx.x, h = blockIdx.y;
  if (k >= p.eligible)
    return;
  float score = 0;
  for (int j = max(0, int(k) - 2); j <= min(int(p.eligible) - 1, int(k) + 2);
       ++j)
    score += p.votes[j * p.heads + h];
  p.pooled[k * p.heads + h] = score / 5.f;
}
extern "C" __global__ void snap_select(SnapParams p) {
  __shared__ unsigned keep[8192];
  rank_rows(p.pooled, p.order, p.heads, p.eligible, keep);
  // Convert top-k membership to a chronological source list for packing.
  unsigned h = blockIdx.x, t = threadIdx.x;
  __syncthreads();
  for (unsigned i = t; i < p.eligible; i += blockDim.x)
    keep[p.order[i * p.heads + h]] = i < p.eligible - p.removed;
  __syncthreads();
  if (!t)
    for (unsigned i = 0, n = 0; i < p.eligible; ++i)
      if (keep[i])
        p.selected[(n++) * p.heads + h] = i;
}
extern "C" __global__ void snap_pack(SnapParams p) {
  unsigned row = blockIdx.x, h = blockIdx.y, src = row;
  if (row >= p.protected_rows) {
    unsigned j = row - p.protected_rows;
    src = j < p.eligible - p.removed
              ? p.protected_rows + p.selected[j * p.heads + h]
              : row + p.removed;
  }
  for (unsigned d = threadIdx.x; d < p.dim; d += blockDim.x) {
    unsigned in = (src * p.heads + h) * p.dim + d,
             out = (row * p.heads + h) * p.dim + d;
    p.store_k[out] = p.keys[in];
    p.store_v[out] = p.values[in];
  }
}
// RoPE uses the original logical index. The attention decoder reads only the
// selected bank, indexing new tokens after the compacted prefix.
extern "C" __global__ void snap_append_positioned(SnapParams p) {
  unsigned pos = *p.logical_position, compact = pos - p.removed, h = blockIdx.y;
  if (!threadIdx.x && !h)
    *p.compact_position = compact;
  for (unsigned d = threadIdx.x; d < p.dim; d += blockDim.x) {
    unsigned in = (pos * p.heads + h) * p.dim + d,
             out = (compact * p.heads + h) * p.dim + d;
    p.store_k[out] = p.keys[in];
    p.store_v[out] = p.values[in];
  }
}
