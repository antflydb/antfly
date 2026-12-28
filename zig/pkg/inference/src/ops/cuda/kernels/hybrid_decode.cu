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

#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include "quantize_bf16_nvfp4.cuh"
#include <math.h>
#include <stdint.h>
using u8 = unsigned char;
__device__ inline float sigmoid(float x) { return 1.f / (1.f + expf(-x)); }
__device__ inline float warp_sum(float x) {
  for (int i = 16; i; i >>= 1)
    x += __shfl_xor_sync(~0u, x, i);
  return x;
}
__device__ inline float warp_max(float x) {
  for (int i = 16; i; i >>= 1)
    x = fmaxf(x, __shfl_xor_sync(~0u, x, i));
  return x;
}
__device__ inline float block_sum(float x) {
  __shared__ float s[32];
  int w = threadIdx.x / 32, l = threadIdx.x % 32;
  x = warp_sum(x);
  if (!l)
    s[w] = x;
  __syncthreads();
  if (!w) {
    x = warp_sum(l < blockDim.x / 32 ? s[l] : 0);
    if (!l)
      s[0] = x;
  }
  __syncthreads();
  return s[0];
}
__device__ inline float bf(const void *p, int i) {
  return __bfloat162float(((const __nv_bfloat16 *)p)[i]);
}
__device__ inline float hf(const u8 *p) {
  return __half2float(*(const half *)p);
}
__device__ inline void scales(const u8 *p, int g, int &s, int &m) {
  p += 4;
  if (g < 4) {
    s = p[g] & 63;
    m = p[g + 4] & 63;
  } else {
    s = (p[g + 4] & 15) | ((p[g - 4] >> 6) << 4);
    m = (p[g + 4] >> 4) | ((p[g] >> 6) << 4);
  }
}
__device__ inline unsigned word2(const u8 *p) {
  return *(const unsigned short *)p |
         (unsigned(*(const unsigned short *)(p + 2)) << 16);
}
extern "C" __global__ void embed(const u8 *w, const int *tokens, const int *pos,
                                 float *y) {
  int i = blockIdx.x * blockDim.x + threadIdx.x, r = blockIdx.y;
  if (i >= 2048)
    return;
  int z = i % 256, g = z / 32;
  auto b = w + (size_t(tokens[*pos + r]) * 8 + i / 256) * 144;
  int s, m;
  scales(b, g, s, m);
  float val =
      hf(b) * s * ((b[16 + (g / 2) * 32 + z % 32] >> ((g & 1) * 4)) & 15) -
      hf(b + 2) * m;
  for (int h = 0; h < 4; ++h)
    y[(r * 4 + h) * 2048 + i] = val;
}
extern "C" __global__ void embed_bf16(const __nv_bfloat16 *w, const int *tokens,
                                      const int *pos, float *y) {
  const int i = blockIdx.x * blockDim.x + threadIdx.x, r = blockIdx.y;
  const float value = __bfloat162float(w[size_t(tokens[*pos + r]) * 2048 + i]);
  for (int h = 0; h < 4; ++h)
    y[(r * 4 + h) * 2048 + i] = value;
}
__device__ inline uint64_t ngram_row(const int *ids, const int *pos,
                                     const uint64_t *cfg) {
  const int h = blockIdx.x, at = *pos + blockIdx.y;
  const int p = at > 0 ? ids[at - 1] : 248044;
  const int pp = at > 1 && p != 248044 ? ids[at - 2] : 248044;
  uint64_t mix = uint64_t(ids[at]) * cfg[0] ^ (uint64_t(p) * cfg[1]);
  if (h >= 8) mix ^= uint64_t(pp) * cfg[2];
  return mix % cfg[19 + h] + cfg[3 + h];
}
__device__ inline void publish_e4m3_row(const u8 *row, float *y, const float *scale) {
  const int col = threadIdx.x;
  y[(blockIdx.y * 16 + blockIdx.x) * 128 + col] =
      antfly_nvfp4::e4m3(row[col]) * *scale;
}
extern "C" __global__ void ple_lookup_e4m3(const u8 *w, const int *ids,
                                           const int *pos, const uint64_t *cfg,
                                           float *y, const float *scale) {
  publish_e4m3_row(w + ngram_row(ids, pos, cfg) * 128, y, scale);
}
extern "C" __global__ void ngram_lookup_sharded_e4m3(
    const u8 *const *shards, const int *ids, const int *pos, const uint64_t *cfg,
    float *y, const float *scale, unsigned rows_per_shard) {
  const uint64_t row = ngram_row(ids, pos, cfg);
  const u8 *bank = shards[row / rows_per_shard];
  publish_e4m3_row(bank + (row % rows_per_shard) * 128, y, scale);
}
extern "C" __global__ void ple_lookup(const u8 *w, const int *ids,
                                      const int *pos, const uint64_t *cfg,
                                      float *y) {
  const int h = blockIdx.x, r = blockIdx.y, col = threadIdx.x;
  const uint64_t row = ngram_row(ids, pos, cfg);
  auto b = w + (row * 4 + col / 32) * 22;
  int z = col % 32;
  unsigned hi = word2(b + 2);
  int q = ((b[6 + z % 16] >> (4 * (z / 16))) & 15) | (((hi >> z) & 1) << 4);
  y[r * 2048 + h * 128 + col] = hf(b) * (q - 16);
}
template <bool Pack>
__device__ void normalize_row(const float *x, const float *w, float *y,
                              int width, int heads, int shared_weight,
                              __nv_bfloat16 *packed) {
  int h = blockIdx.x, r = blockIdx.y;
  size_t off = (size_t(r) * heads + h) * width;
  float ss = 0;
  for (int i = threadIdx.x; i < width; i += blockDim.x)
    ss = fmaf(x[off + i], x[off + i], ss);
  float inv = rsqrtf(block_sum(ss) / width + 1e-6f);
  for (int i = threadIdx.x; i < width; i += blockDim.x) {
    float v = x[off + i] * inv * w[(shared_weight ? 0 : h) * width + i];
    y[off + i] = v;
    if (Pack)
      packed[off + i] = __float2bfloat16(v);
  }
}
extern "C" __global__ void rownorm(const float *x, const float *w, float *y,
                                   int width, int heads, int shared_weight) {
  normalize_row<false>(x, w, y, width, heads, shared_weight, nullptr);
}
extern "C" __global__ void rownorm_pack_bf16(const float *x, const float *w,
                                             float *y, __nv_bfloat16 *packed) {
  normalize_row<true>(x, w, y, 2048, 4, 0, packed);
}
__device__ inline void quantize_warp(float v, int i, signed char *y,
                                     float *scale, float *sums) {
  float d = warp_max(fabsf(v)) / 127.f;
  int q = d ? __float2int_rn(v / d) : 0;
  y[i] = q;
  float sum = sums ? warp_sum(float(q)) : 0.f;
  if (!(i % 32)) {
    scale[i / 32] = d;
    if (sums) sums[i / 32] = sum * d;
  }
}
template <bool Pack, bool Quantize = false>
__device__ void low_activation(float *x, int stride, __nv_bfloat16 *packed,
                               signed char *codes = nullptr, float *scales = nullptr) {
  int i = threadIdx.x + blockDim.x * blockIdx.x;
  if (i >= stride)
    return;
  float a = x[blockIdx.y * stride + i] * .25f;
  if (i < 256) {
    a *= sigmoid(a);
    if (Quantize)
      quantize_warp(a, blockIdx.y * 256 + i, codes, scales, nullptr);
    if (Pack)
      packed[blockIdx.y * 256 + i] = __float2bfloat16(a);
  }
  x[blockIdx.y * stride + i] = a;
}
extern "C" __global__ void lowact_pack_q8(float *x, int stride,
                                          signed char *codes, float *scales) {
  low_activation<false, true>(x, stride, nullptr, codes, scales);
}
extern "C" __global__ void lowact(float *x, int stride) {
  low_activation<false>(x, stride, nullptr);
}
extern "C" __global__ void lowact_pack_bf16(float *x, int stride,
                                            __nv_bfloat16 *packed) {
  low_activation<true>(x, stride, packed);
}
extern "C" __global__ void dense(const void *w, const float *x, float *y, int k,
                                 int n, int input_stride, int is_bf) {
  int row = blockIdx.x * (blockDim.x / 32) + threadIdx.x / 32,
      l = threadIdx.x % 32, r = blockIdx.y;
  if (row >= n)
    return;
  float sum = 0;
  for (int i = l; i < k; i += 32) {
    float v = is_bf ? bf(w, row * k + i) : ((float *)w)[row * k + i];
    sum = fmaf(v, x[r * input_stride + i], sum);
  }
  sum = warp_sum(sum);
  if (!l)
    y[r * n + row] = sum;
}
extern "C" __global__ void quant(const float *x, signed char *y, float *scale,
                                 float *sums, int k) {
  int i = blockDim.x * blockIdx.x + threadIdx.x;
  if (i < k) {
    i += blockIdx.y * k;
    quantize_warp(x[i], i, y, scale, sums);
  }
}
extern "C" __global__ void quant_pack_bf16(const float *x, signed char *y,
                                           float *scale, float *sums,
                                           __nv_bfloat16 *packed) {
  int i = blockIdx.y * 2048 + blockDim.x * blockIdx.x + threadIdx.x;
  float v = x[i];
  packed[i] = __float2bfloat16(v);
  quantize_warp(v, i, y, scale, sums);
}
extern "C" __global__ void route(const float *x, int *ids, float *wt) {
  __shared__ float z[256];
  __shared__ int ix[256];
  __shared__ float chosen[8];
  int i = threadIdx.x, r = blockIdx.x;
  float v = x[r * 256 + i];
  for (int e = 0; e < 8; ++e) {
    z[i] = v;
    ix[i] = i;
    __syncthreads();
    for (int j = 128; j; j >>= 1) {
      if (i < j &&
          (z[i + j] > z[i] || (z[i + j] == z[i] && ix[i + j] < ix[i]))) {
        z[i] = z[i + j];
        ix[i] = ix[i + j];
      }
      __syncthreads();
    }
    if (!i) {
      ids[r * 8 + e] = ix[0];
      chosen[e] = z[0];
    }
    if (i == ix[0])
      v = -INFINITY;
    __syncthreads();
  }
  if (i < 8) {
    float sum = 0;
    for (int j = 0; j < 8; ++j)
      sum += expf(chosen[j] - chosen[0]);
    wt[r * 8 + i] = expf(chosen[i] - chosen[0]) / sum;
  }
}
// Match the gated product's FP32 association before publishing its projection
// input.
__device__ inline float prefill_swiglu(float g, float u) {
  return g * (sigmoid(g) * u);
}
extern "C" __global__ void swiglu_pack_bf16(const float *g, const float *u,
                                            __nv_bfloat16 *y) {
  int i = blockIdx.y * 512 + blockIdx.x * blockDim.x + threadIdx.x;
  y[i] = __float2bfloat16(prefill_swiglu(g[i], u[i]));
}
extern "C" __global__ void swiglu_pack_q8(const float *g, const float *u,
                                          signed char *y, float *scale,
                                          float *sums) {
  int i = blockIdx.y * 512 + blockIdx.x * blockDim.x + threadIdx.x;
  quantize_warp(prefill_swiglu(g[i], u[i]), i, y, scale, sums);
}
extern "C" __global__ void swiglu_bf16(const __nv_bfloat16 *g, const __nv_bfloat16 *u, __nv_bfloat16 *y) {
  const size_t i = size_t(blockIdx.y) * 512 + blockIdx.x * blockDim.x + threadIdx.x;
  y[i] = __float2bfloat16_rn(prefill_swiglu(__bfloat162float(g[i]), __bfloat162float(u[i])));
}
template<typename T>
__device__ void combine_rows(const T *e, const float *w,
                                   const float *g, float *y) {
  int i = blockIdx.x * blockDim.x + threadIdx.x, r = blockIdx.y;
  float sum = y[r * 2048 + i] * sigmoid(g[r]);
  for (int j = 0; j < 8; ++j)
    sum += float(e[(r * 8 + j) * 2048 + i]) * w[r * 8 + j];
  y[r * 2048 + i] = sum;
}
extern "C" __global__ void combine(const float *e, const float *w, const float *g, float *y) {
  combine_rows(e, w, g, y);
}
extern "C" __global__ void combine_routed_bf16(const __nv_bfloat16 *e, const float *w, const float *g, float *y) {
  combine_rows(e, w, g, y);
}
extern "C" __global__ void ple_gate(const float *k, const float *q,
                                    const float *v, float *y) {
  int h = blockIdx.x, r = blockIdx.y, off = (r * 4 + h) * 2048;
  float a = 0;
  for (int i = threadIdx.x; i < 2048; i += blockDim.x)
    a += k[off + i] * q[off + i];
  float s = block_sum(a) * rsqrtf(2048.f);
  float g = sigmoid(copysignf(sqrtf(fmaxf(fabsf(s), 1e-6f)), s));
  for (int i = threadIdx.x; i < 2048; i += blockDim.x)
    y[off + i] = v[r * 2048 + i] * g;
}
// Verification reads earlier taps from the committed ring and newer
// taps from the packet. Only the accepted prefix may update the ring.
template <bool publish>
__device__ void dilated_conv(float *res, const float *g, const float *x,
                                    const void *w, float *history,
                                    const int *pos, int rows) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  for (int r = 0; r < rows; ++r) {
    int at = *pos + r, p = at % 10;
    if constexpr (publish) history[p * 8192 + i] = x[r * 8192 + i];
    float v = 0;
    for (int j = 0; j < 4; ++j) {
      int t = at - 3 * (3 - j);
      if (t >= 0) {
        float tap = !publish && t >= *pos ? x[(t - *pos) * 8192 + i]
                                          : history[(t % 10) * 8192 + i];
        v += bf(w, i * 4 + j) * tap;
      }
    }
    res[r * 8192 + i] += g[r * 8192 + i] + v * sigmoid(v);
  }
}
extern "C" __global__ void ple_conv(float *res, const float *g, const float *x,
                                    const void *w, float *history,
                                    const int *pos, int rows) {
  dilated_conv<true>(res, g, x, w, history, pos, rows);
}
extern "C" __global__ void dilated_conv_preview(
    float *res, const float *g, const float *x, const void *w,
    float *history, const int *pos, int rows) {
  dilated_conv<false>(res, g, x, w, history, pos, rows);
}
// A channel owns its four history elements. Publish the current element
// before the dot so the final tap sees the new input on ring wraparound.
__device__ inline float depthwise4_silu_step(const float *input, const float *w,
                                             float *history, int pos, int channel) {
  history[(pos % 4) * 8192 + channel] = input[channel];
  float sum = 0;
#pragma unroll
  for (int tap = 0; tap < 4; ++tap) {
    const int t = pos - 3 + tap;
    if (t >= 0) sum += w[channel * 4 + tap] * history[(t % 4) * 8192 + channel];
  }
  return sum * sigmoid(sum);
}

template <bool publish>
__device__ void depthwise_packet(const float *qkv, const float *w, float *hist,
                                float *y, const int *pos, int rows) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  // The first three rows can read the old ring. Give their CTA sole
  // ownership of both that history and its final update. All other CTAs
  // read only this chunk, so no grid-wide history barrier is necessary.
  if (!publish || gridDim.y > 1) {
    const int base = *pos;
    const int first = !publish ? int(blockIdx.y) : (blockIdx.y ? int(blockIdx.y) + 2 : 0);
    const int limit = !publish || blockIdx.y ? first + 1 : 3;
    for (int r = first; r < limit; ++r) {
      float a = 0;
      for (int j = 0; j < 4; ++j) {
        const int t = r - 3 + j;
        if (t >= 0)
          a += w[i * 4 + j] * qkv[t * 12288 + i];
        else if (base + t >= 0)
          a += w[i * 4 + j] * hist[((base + t) % 4) * 8192 + i];
      }
      y[r * 8192 + i] = a * sigmoid(a);
    }
    if (publish && blockIdx.y == 0) {
      for (int r = rows - 4; r < rows; ++r)
        hist[((base + r) % 4) * 8192 + i] = qkv[r * 12288 + i];
    }
    return;
  }
  if constexpr (publish) for (int r = 0; r < rows; ++r) {
    y[r * 8192 + i] = depthwise4_silu_step(qkv + r * 12288, w, hist, *pos + r, i);
  }
}
extern "C" __global__ void conv(const float *qkv, const float *w, float *hist,
                                float *y, const int *pos, int rows) {
  depthwise_packet<true>(qkv, w, hist, y, pos, rows);
}
extern "C" __global__ void depthwise4_silu_preview(
    const float *qkv, const float *w, float *hist, float *y, const int *pos, int rows) {
  depthwise_packet<false>(qkv, w, hist, y, pos, rows);
}
extern "C" __global__ void l2(float *y) {
  int h = blockIdx.x, r = blockIdx.y, i = threadIdx.x;
  float *p = y + r * 8192 + h * 128;
  float v = p[i];
  p[i] = v * rsqrtf(block_sum(v * v) + 1e-6f);
}
template <typename T>
__device__ inline T *request_pointer(int row, T *p0, T *p1, T *p2, T *p3) {
  return row < 2 ? (row == 0 ? p0 : p1) : (row == 2 ? p2 : p3);
}
// Independent histories and positions, packed QKV activations. One CTA owns
// a 128-channel head, so it can apply the scalar L2 reduction to Q and K.
extern "C" __global__ void depthwise4_silu_l2_rows(
    const float *qkv, const float *w, float *out,
    float *h0, float *h1, float *h2, float *h3,
    const int *p0, const int *p1, const int *p2, const int *p3) {
  const int row = blockIdx.y, head = blockIdx.x, channel = head * 128 + threadIdx.x;
  float *history = request_pointer(row, h0, h1, h2, h3);
  const int pos = *request_pointer(row, p0, p1, p2, p3);
  float v = depthwise4_silu_step(qkv + row * 12288, w, history, pos, channel);
  if (head < 32) v *= rsqrtf(block_sum(v * v) + 1e-6f);
  out[row * 8192 + channel] = v;
}
__device__ inline float2 recurrent_gates(const float *ba, const float *a,
                                         const float *dt, int row, int head) {
  float alpha = ba[row * 64 + 32 + head] + dt[head];
  float decay = expf(a[head] * (alpha > 20 ? alpha : log1pf(expf(alpha))));
  return make_float2(decay, sigmoid(ba[row * 64 + head]));
}
template <bool prefill, bool publish = true>
__device__ void recurrent(const float *in, const float *ba, const float *a,
                          const float *dt, float *state, float *out, int rows) {
  // Prefill shares a query, key and gate pair across four value columns.
  constexpr int columns = prefill ? 4 : 1;
  int h = blockIdx.y, col = (blockIdx.x * (blockDim.x / 32) + threadIdx.x / 32) * columns,
      l = threadIdx.x % 32;
  // Stage one gate pair per prompt row. All value columns of
  // this head consume the same gates during the serial state update.
  extern __shared__ float2 cached_gates[];
  if constexpr (prefill) {
    for (int r = threadIdx.x; r < rows; r += blockDim.x)
      cached_gates[r] = recurrent_gates(ba, a, dt, r, h);
    __syncthreads();
  }
  float m[columns][4];
  float *p = state + (h * 128 + col) * 128 + l;
#pragma unroll
  for (int c = 0; c < columns; ++c)
#pragma unroll
    for (int j = 0; j < 4; ++j)
      m[c][j] = p[c * 128 + j * 32];
  constexpr int unroll = prefill ? 4 : 1;
#pragma unroll unroll
  for (int r = 0; r < rows; ++r) {
    const float *q = in + r * 8192 + (h % 16) * 128;
    const float2 gate = prefill ? cached_gates[r] : recurrent_gates(ba, a, dt, r, h);
    float query[4], key[4];
#pragma unroll
    for (int j = 0; j < 4; ++j) {
      query[j] = q[l + j * 32];
      key[j] = q[2048 + l + j * 32];
    }
#pragma unroll
    for (int c = 0; c < columns; ++c) {
      float pred = 0, score = 0;
#pragma unroll
      for (int j = 0; j < 4; ++j) {
        m[c][j] *= gate.x;
        pred += m[c][j] * key[j];
      }
      float delta = (in[r * 8192 + 4096 + h * 128 + col + c] - warp_sum(pred)) * gate.y;
#pragma unroll
      for (int j = 0; j < 4; ++j) {
        m[c][j] += key[j] * delta;
        score += m[c][j] * query[j];
      }
      score = warp_sum(score);
      if (!l)
        out[r * 4096 + h * 128 + col + c] = score * rsqrtf(128.f);
    }
  }
#pragma unroll
  for (int c = 0; c < columns; ++c)
#pragma unroll
    for (int j = 0; j < 4; ++j)
      if constexpr (publish) p[c * 128 + j * 32] = m[c][j];
}
extern "C" __global__ void gated_delta_recurrent_preview(
    const float *in, const float *ba, const float *a, const float *dt,
    float *state, float *out, int rows) {
  recurrent<false, false>(in, ba, a, dt, state, out, rows);
}
extern "C" __global__ void recur(const float *in, const float *ba,
                                 const float *a, const float *dt, float *state,
                                 float *out, int rows) {
  recurrent<false>(in, ba, a, dt, state, out, rows);
}
extern "C" __global__ void gated_delta_recurrent_rows(
    const float *in, const float *ba, const float *a, const float *dt,
    float *out, float *s0, float *s1, float *s2, float *s3) {
  const int row = blockIdx.z;
  recurrent<false>(in + row * 8192, ba + row * 64, a, dt,
                   request_pointer(row, s0, s1, s2, s3), out + row * 4096, 1);
}
extern "C" __global__ void recur_prefill(const float *in, const float *ba,
                                         const float *a, const float *dt,
                                         float *state, float *out, int rows) {
  // Older callers launch one warp per value column. Each active warp now
  // owns four columns, so surplus whole blocks have no state to update.
  if (blockIdx.x * (blockDim.x / 32) >= 128 / 4)
    return;
  recurrent<true>(in, ba, a, dt, state, out, rows);
}
extern "C" __global__ void gdngate(float *out, const float *qkvz,
                                   const float *w) {
  int i = threadIdx.x, h = blockIdx.x, r = blockIdx.y;
  float *v = out + r * 4096 + h * 128;
  float a = v[i];
  v[i] = a * rsqrtf(block_sum(a * a) / 128.f + 1e-6f) * w[i] *
         sigmoid(qkvz[r * 12288 + 8192 + h * 128 + i]);
}
extern "C" __global__ void rotary(const float *x, const float *w, float *q,
                                  half *cache, const float *v, half *vc,
                                  const int *pos, int heads, int stride) {
  int h = blockIdx.x, r = blockIdx.y, i = threadIdx.x, t = *pos + r;
  const float *p = x + r * heads * stride + h * stride;
  float a = p[i];
  float inv = rsqrtf(block_sum(a * a) / 256.f + 1e-6f);
  float y = a * inv * w[i];
  if (i < 64) {
    int j = i % 32;
    float sn, cs;
    sincosf(t * powf(1e7f, -2.f * j / 64.f), &sn, &cs);
    int other = i ^ 32;
    y = y * cs + (i < 32 ? -sn : sn) * (p[other] * inv * w[other]);
  }
  if (q)
    q[(r * heads + h) * 256 + i] = y;
  else {
    int z = (t * heads + h) * 256 + i;
    cache[z] = __float2half(y);
    vc[z] = __float2half(v[(r * heads + h) * 256 + i]);
  }
}
// The catalogued D256 tile consumes four query heads per physical KV
// head. Duplicate each half-precision KV head into two adjacent slots.
extern "C" __global__ void repeat_kv_half(const half *k, const half *v,
                                          half *expanded_k, half *expanded_v) {
  int i = threadIdx.x, head = blockIdx.x, row = blockIdx.y;
  int from = (row * 2 + head / 2) * 256 + i;
  int to = (row * 4 + head) * 256 + i;
  expanded_k[to] = k[from];
  expanded_v[to] = v[from];
}
extern "C" __global__ void attention_output_gate(float *out,
                                                 const float *qgate) {
  int i = threadIdx.x, head = blockIdx.y * 16 + blockIdx.x;
  out[head * 256 + i] *= sigmoid(qgate[head * 512 + 256 + i]);
}
__device__ inline float attention_dot(const float *q, const half *k, int lane) {
  float a = 0;
  for (int d = lane; d < 256; d += 32)
    a += q[d] * __half2float(k[d]);
  return warp_sum(a) * .0625f;
}
// Single-token decode has only 16 query heads. Spread the history across
// blocks, then normalize and accumulate values in the original token order.
extern "C" __global__ void decode_attention_scores(const float *q,
                                                   const half *k, float *scores,
                                                   const int *pos,
                                                   int capacity) {
  int h = blockIdx.y, lane = threadIdx.x % 32;
  int t = blockIdx.x * 8 + threadIdx.x / 32;
  const int row = blockIdx.z;
  if (t > *pos + row)
    return;
  const int head = row * 16 + h;
  float score = attention_dot(q + head * 256, k + (t * 2 + h / 8) * 256, lane);
  if (!lane)
    scores[head * capacity + t] = score;
}
extern "C" __global__ void
decode_attention_values(const float *scores, const half *v, const float *qgate,
                        float *y, const int *pos, int capacity) {
  int h = blockIdx.x, i = threadIdx.x, n = *pos + int(blockIdx.y) + 1;
  const int head = blockIdx.y * 16 + h;
  extern __shared__ float weights[];
  __shared__ float maximum, denominator;
  const float *row = scores + head * capacity;
  if (!i) {
    float m = -INFINITY;
    for (int t = 0; t < n; ++t)
      m = fmaxf(m, row[t]);
    maximum = m;
  }
  __syncthreads();
  for (int t = i; t < n; t += blockDim.x)
    weights[t] = expf(row[t] - maximum);
  __syncthreads();
  if (!i) {
    float sum = 0;
    for (int t = 0; t < n; ++t)
      sum += weights[t];
    denominator = sum;
  }
  __syncthreads();
  for (int t = i; t < n; t += blockDim.x)
    weights[t] /= denominator;
  __syncthreads();
  float a = 0;
  for (int t = 0; t < n; ++t)
    a += weights[t] * __half2float(v[(t * 2 + h / 8) * 256 + i]);
  y[head * 256 + i] = a * sigmoid(qgate[head * 512 + 256 + i]);
}
extern "C" __global__ void attend(const float *q, const half *k, const half *v,
                                  const float *qgate, float *y,
                                  const int *pos) {
  int h = blockIdx.x, r = blockIdx.y, i = threadIdx.x;
  int n = *pos + r + 1;
  extern __shared__ float score[];
  int kh = h / 8;
  for (int t = i / 32; t < n; t += 8) {
    float score_t =
        attention_dot(q + (r * 16 + h) * 256, k + (t * 2 + kh) * 256, i % 32);
    if (!(i % 32))
      score[t] = score_t;
  }
  __syncthreads();
  if (!i) {
    float mx = -INFINITY, sum = 0;
    for (int t = 0; t < n; ++t)
      mx = fmaxf(mx, score[t]);
    for (int t = 0; t < n; ++t) {
      score[t] = expf(score[t] - mx);
      sum += score[t];
    }
    for (int t = 0; t < n; ++t)
      score[t] /= sum;
  }
  __syncthreads();
  float a = 0;
  for (int t = 0; t < n; ++t)
    a += score[t] * __half2float(v[(t * 2 + kh) * 256 + i]);
  y[(r * 16 + h) * 256 + i] = a * sigmoid(qgate[(r * 16 + h) * 512 + 256 + i]);
}
extern "C" __global__ void argmax_parts(const float *l, float *vals, int *ids,
                                        int n) {
  int i = blockIdx.x * 256 + threadIdx.x;
  __shared__ float v[256];
  __shared__ int id[256];
  v[threadIdx.x] = i < n ? l[i] : -INFINITY;
  id[threadIdx.x] = i;
  __syncthreads();
  for (int s = 128; s; s >>= 1) {
    int j = threadIdx.x;
    if (j < s && (v[j + s] > v[j] || (v[j + s] == v[j] && id[j + s] < id[j]))) {
      v[j] = v[j + s];
      id[j] = id[j + s];
    }
    __syncthreads();
  }
  if (!threadIdx.x) {
    vals[blockIdx.x] = v[0];
    ids[blockIdx.x] = id[0];
  }
}
extern "C" __global__ void finish(const float *vals, const int *ix, int *pos,
                                  int *tokens, int rows, int *predictions,
                                  const int *reference, int force) {
  int l = threadIdx.x;
  float v = -INFINITY;
  int id = 0x7fffffff;
  for (int i = l; i < 970; i += 32) {
    float q = vals[i];
    if (q > v || (q == v && ix[i] < id)) {
      v = q;
      id = ix[i];
    }
  }
  for (int off = 16; off; off >>= 1) {
    float q = __shfl_xor_sync(~0u, v, off);
    int candidate = __shfl_xor_sync(~0u, id, off);
    if (q > v || (q == v && candidate < id)) {
      v = q;
      id = candidate;
    }
  }
  if (!l) {
    *pos += rows;
    predictions[*pos] = id;
    tokens[*pos] = force ? reference[*pos] : id;
  }
}
// One CTA multiplies the selected token probabilities in a greedy
// proposal chain. Only the continuation decision leaves the device.
extern "C" __global__ void greedy_chain_continue_f32(
    const float *logits, int width, const int *ids, const int *pos,
    float *confidence, int *more, float threshold, int first) {
  const int id = ids[*pos];
  const bool valid = id >= 0 && id < width;
  const float best = valid ? logits[id] : 0.f;
  float sum = 0.f;
  for (int j = threadIdx.x; j < width; j += blockDim.x)
    sum += expf(logits[j] - best);
  sum = block_sum(sum);
  if (!threadIdx.x) {
    const float p = valid && sum >= 1.f ? (first ? 1.f : *confidence) / sum : 0.f;
    *confidence = p;
    *more = p >= threshold;
  }
}
// Each block owns one wide output or eight narrow outputs. Reuse each
// aligned BF16 load across independent input vectors. Keep the single-vector
// FMA and warp reduction order for each result.
template <int Rows, int Width, bool Wide>
__device__ void dense_bf16_shared_rows(const __nv_bfloat16 *w, const float *x,
                                       float *y, int n, int pitch) {
  const int warp = threadIdx.x / 32, lane = threadIdx.x % 32;
  const int tile = blockIdx.y * gridDim.x + blockIdx.x;
  const int channel = Wide ? tile : tile * 8 + warp;
  if (channel >= n)
    return;
  float sums[Rows] = {};
  const int first = Wide ? threadIdx.x : lane, step = Wide ? blockDim.x : 32;
  for (int i = first * 8; i < Width; i += step * 8) {
    uint4 packed = *reinterpret_cast<const uint4 *>(w + size_t(channel) * Width + i);
    const auto *weights = reinterpret_cast<const __nv_bfloat16 *>(&packed);
#pragma unroll
    for (int r = 0; r < Rows; ++r) {
      const float4 *input = reinterpret_cast<const float4 *>(x + r * pitch + i);
#pragma unroll
      for (int h = 0; h < 2; ++h) {
        float4 v = input[h];
        sums[r] = fmaf(__bfloat162float(weights[h * 4]), v.x, sums[r]);
        sums[r] = fmaf(__bfloat162float(weights[h * 4 + 1]), v.y, sums[r]);
        sums[r] = fmaf(__bfloat162float(weights[h * 4 + 2]), v.z, sums[r]);
        sums[r] = fmaf(__bfloat162float(weights[h * 4 + 3]), v.w, sums[r]);
      }
    }
  }
  __shared__ float partial[Rows][8];
#pragma unroll
  for (int r = 0; r < Rows; ++r) {
    sums[r] = warp_sum(sums[r]);
    if (!lane) {
      if (Wide) partial[r][warp] = sums[r];
      else y[r * n + channel] = sums[r];
    }
  }
  if (Wide) {
    __syncthreads();
    if (!warp) {
#pragma unroll
      for (int r = 0; r < Rows; ++r) {
        float sum = warp_sum(lane < 8 ? partial[r][lane] : 0.f);
        if (!lane) y[r * n + channel] = sum;
      }
    }
  }
}
template <int Rows>
__device__ void dense_bf16_decode_width(const __nv_bfloat16 *w, const float *x,
                                        float *y, int k, int n, int pitch, bool wide) {
  if (wide && k == 8192) dense_bf16_shared_rows<Rows, 8192, true>(w, x, y, n, pitch);
  else if (wide && k == 4096) dense_bf16_shared_rows<Rows, 4096, true>(w, x, y, n, pitch);
  else if (wide && k == 2048) dense_bf16_shared_rows<Rows, 2048, true>(w, x, y, n, pitch);
  else dense_bf16_shared_rows<Rows, 256, false>(w, x, y, n, pitch);
}
// Separate entrypoints keep scalar register allocation independent of the
// extra accumulators and shared memory required by the multi-row schedule.
extern "C" __global__ void bf16_f32_shared_rows(const __nv_bfloat16 *w,
    const float *x, float *y, int k, int n, int pitch, int wide) {
  if (gridDim.y == 2) dense_bf16_decode_width<2>(w, x, y, k, n, pitch, wide);
  else if (gridDim.y == 3) dense_bf16_decode_width<3>(w, x, y, k, n, pitch, wide);
  else dense_bf16_decode_width<4>(w, x, y, k, n, pitch, wide);
}
// Single-vector BF16 projection. Contiguous 16-byte loads cover 256
// columns/warp.
extern "C" __global__ void dense_vector(const __nv_bfloat16 *w, const float *x,
                                        float *y, int k, int n, int pitch,
                                        int wide) {
  int row =
      wide ? blockIdx.x : blockIdx.x * (blockDim.x / 32) + threadIdx.x / 32;
  if (row >= n)
    return;
  int r = blockIdx.y, l = wide ? threadIdx.x : threadIdx.x % 32,
      step = wide ? blockDim.x : 32;
  float sum = 0;
  for (int i = l * 8; i < k; i += step * 8) {
    uint4 packed = *reinterpret_cast<const uint4 *>(w + size_t(row) * k + i);
    const __nv_bfloat16 *a = reinterpret_cast<const __nv_bfloat16 *>(&packed);
#pragma unroll
    for (int j = 0; j < 8; ++j)
      sum = fmaf(__bfloat162float(a[j]), x[r * pitch + i + j], sum);
  }
  if (wide) {
    sum = block_sum(sum);
    if (!threadIdx.x)
      y[r * n + row] = sum;
  } else {
    sum = warp_sum(sum);
    if (!l)
      y[r * n + row] = sum;
  }
}
extern "C" __global__ void pack_activation(const float *x, __nv_bfloat16 *y,
                                           int k, int pitch) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  if (i < k)
    y[blockIdx.y * k + i] = __float2bfloat16(x[blockIdx.y * pitch + i]);
}
extern "C" __global__ void expand_bf16(const u8 *w, __nv_bfloat16 *y, int kind,
                                       int count) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  if (i >= count)
    return;
  int g = (i % 256) / 32, j = i % 32;
  auto b = w + (i / 256) * (kind == 12 ? 144 : 210);
  float v;
  if (kind == 12) {
    int s, m;
    scales(b, g, s, m);
    int q = (b[16 + g / 2 * 32 + j] >> (4 * (g & 1))) & 15;
    v = hf(b) * s * q - hf(b + 2) * m;
  } else {
    int pass = g / 4;
    int lo = b[pass * 64 + (g % 2) * 32 + j];
    int hi = b[128 + pass * 32 + j];
    int q =
        ((lo >> ((g % 4 >= 2) * 4)) & 15) | (((hi >> (2 * (g % 4))) & 3) << 4);
    v = hf(b + 208) * ((const signed char *)b)[192 + 2 * g + j / 16] * (q - 32);
  }
  y[i] = __float2bfloat16(v);
}
#include "expert_qk_tiles.cuh"
// Affine Q4 or signed Q6, arranged as independent aligned code and scale
// planes.
template <bool Q6>
__device__ void flatpack(const u8 *src, u8 *dst, int blocks) {
  int b = blockIdx.x + blockIdx.y * gridDim.x;
  if (b >= blocks)
    return;
  int l = threadIdx.x;
  auto w = src + size_t(b) * (Q6 ? 210 : 144);
  unsigned *q = (unsigned *)dst + size_t(b) * (Q6 ? 48 : 32);
  if (l < (Q6 ? 48 : 32))
    q[l] = word2(w + (Q6 ? 0 : 16) + 4 * l);
  unsigned *factors = (unsigned *)(dst + size_t(blocks) * (Q6 ? 192 : 128));
  if (l == 0)
    factors[b] = Q6 ? *(const unsigned short *)(w + 208) : *(const unsigned *)w;
  unsigned short *sub = (unsigned short *)(factors + blocks) + size_t(b) * 8;
  if (l < 8) {
    if (Q6)
      sub[l] = *(const unsigned short *)(w + 192 + 2 * l);
    else {
      int s, m;
      scales(w, l, s, m);
      sub[l] = s + (m << 8);
    }
  }
}
extern "C" __global__ void flatpack4(const u8 *w, u8 *y, int blocks) {
  flatpack<false>(w, y, blocks);
}
extern "C" __global__ void flatpack6(const u8 *w, u8 *y, int blocks) {
  flatpack<true>(w, y, blocks);
}

template <bool Q6>
__device__ void flatdot(const u8 *w, const signed char *x, const float *dx,
                        const float *sums, float *y, const int *ids, int k,
                        int n, int experts, int separated, int blocks,
                        int split, int lane_override = -1) {
  int warp = threadIdx.x / 32, l = threadIdx.x % 32, r = lane_override < 0 ? blockIdx.y : 0,
      e = lane_override < 0 ? blockIdx.z : lane_override;
  int row = blockIdx.x * ((blockDim.x / 32) >> split) + (warp >> split);
  if (row >= n)
    return;
  int xr = r * (separated ? experts : 1) + (separated ? e : 0);
  int wi = ((experts == 1 ? 0 : ids[r * 8 + e]) * n + row) * (k / 256);
  auto fact = (const unsigned *)(w + size_t(blocks) * (Q6 ? 192 : 128));
  auto subs = (const unsigned short *)(fact + blocks);
  float sum = 0;
  for (int bl = warp % (1 << split); bl < k / 256; bl += 1 << split) {
    int z = wi + bl;
    auto q = (const unsigned *)w + size_t(z) * (Q6 ? 48 : 32);
    unsigned f = fact[z], p = q[l];
    float d = __half2float(__ushort_as_half(f)),
          m = __half2float(__ushort_as_half(f >> 16));
    int j = (l % 8) * 4,
        g = Q6 ? ((l / 16) * 4 + ((l / 8) % 2)) : ((l / 8) * 2);
    unsigned high = Q6 ? (q[32 + (l / 16) * 8 + l % 8] >> (2 * (g % 4))) : 0;
#pragma unroll
    for (int v = 0; v < 2; ++v) {
      int group = g + v * (Q6 ? 2 : 1), off = xr * k + bl * 256 + group * 32;
      unsigned codes = (p >> (4 * v)) & 0xf0f0f0f;
      unsigned meta = subs[z * 8 + group];
      int val = *(const int *)(x + off + j);
      if (Q6) {
        codes |= ((high >> (v * 4)) & 0x03030303) << 4;
        int dp = __dp4a(int(__vsub4(codes, 0x20202020)), val, 0);
        int sc = (signed char)(meta >> (8 * (j / 16)));
        sum += dx[off / 32] * d * sc * dp;
      } else {
        sum += dx[off / 32] * d * (meta & 255) * __dp4a(int(codes), val, 0);
        if (!j)
          sum -= sums[off / 32] * m * (meta >> 8);
      }
    }
  }
  sum = warp_sum(sum);
  if (!split) {
    if (!l)
      y[(r * experts + e) * n + row] = sum;
    return;
  }
  __shared__ float part[32];
  if (!l)
    part[warp] = sum;
  __syncthreads();
  if (!l && !(warp % (1 << split))) {
    for (int s = 1; s < (1 << split); ++s)
      sum += part[warp + s];
    y[(r * experts + e) * n + row] = sum;
  }
}
#define FLAT_ARGS                                                              \
  const u8 *w, const signed char *x, const float *d, const float *s, float *y, \
      const int *ids, int k, int n, int experts, int separated, int blocks,    \
      int split
// A 16-lane group carries both halves of the scalar warp. Fold its first XOR
// in registers after accumulating all K tiles, keeping each scalar FMA and
// partial sum in order. Routed and dense outputs share the same weight layout.
template <int Rows, bool Q6, int Width, int Splits, int Lanes = 16>
__device__ __forceinline__ void quantized_rows(
    const u8 *w, const signed char *x, const float *d, const float *s, float *y,
    int blocks, int n, int weight_row, int channel,
    const int (&inputs)[Rows], const int (&outputs)[Rows]) {
  constexpr int words_per_block = Q6 ? 48 : 32;
  const int lane = threadIdx.x % Lanes, group = threadIdx.x / Lanes;
  const int split = group % Splits;
  const auto *words = reinterpret_cast<const unsigned *>(w);
  const auto *factors = words + size_t(blocks) * words_per_block;
  const auto *meta = reinterpret_cast<const unsigned short *>(factors + blocks);
  float sums[Rows][32 / Lanes] = {};
#pragma unroll
  for (int tile = split; tile < Width / 256; tile += Splits) {
    const int block = weight_row * (Width / 256) + tile;
    const auto *packed = words + size_t(block) * words_per_block;
    const unsigned factor = factors[block];
    const float scale = __half2float(__ushort_as_half(factor));
    const float minimum = __half2float(__ushort_as_half(factor >> 16));
#pragma unroll
    for (int i = 0; i < 32 / Lanes; ++i) {
      const int logical = lane + i * Lanes, column = (logical % 8) * 4;
      const int first = Q6 ? (logical / 16) * 4 + (logical / 8) % 2 : (logical / 8) * 2;
      const unsigned low = packed[logical];
      const unsigned high = Q6 ? packed[32 + (logical / 16) * 8 + logical % 8] >> (2 * (first % 4)) : 0;
#pragma unroll
      for (int half = 0; half < 2; ++half) {
        const int part = first + half * (Q6 ? 2 : 1);
        unsigned codes = (low >> (4 * half)) & 0x0f0f0f0f;
        if (Q6) codes = __vsub4(codes | (((high >> (4 * half)) & 0x03030303) << 4), 0x20202020);
        const unsigned sub = meta[block * 8 + part];
        const int level = Q6 ? (signed char)(sub >> (8 * (column / 16))) : (sub & 255);
#pragma unroll
        for (int row = 0; row < Rows; ++row) {
          const int offset = inputs[row] * Width + tile * 256 + part * 32;
          const int vector = *reinterpret_cast<const int *>(x + offset + column);
          sums[row][i] += d[offset / 32] * scale * level * __dp4a(int(codes), vector, 0);
          if (!Q6 && !column) sums[row][i] -= s[offset / 32] * minimum * (sub >> 8);
        }
      }
    }
  }
  __shared__ float partial[Rows][256 / Lanes];
#pragma unroll
  for (int row = 0; row < Rows; ++row) {
    float sum = sums[row][0];
    if constexpr (Lanes == 16) sum += sums[row][1];
#pragma unroll
    for (int stride = Lanes / 2; stride; stride >>= 1) sum += __shfl_xor_sync(~0u, sum, stride);
    if constexpr (Splits * Lanes == 32) {
      // Both down-projection partials are in the same warp.
      const float second = __shfl_sync(~0u, sum, Lanes);
      if (!split && !lane) y[outputs[row] * n + channel] = sum + second;
    } else if (!lane) partial[row][group] = sum;
  }
  if constexpr (Splits * Lanes > 32) {
    __syncthreads();
    if (!lane && !split && channel < n) {
#pragma unroll
      for (int row = 0; row < Rows; ++row) {
        float sum = partial[row][group];
#pragma unroll
        for (int t = 1; t < Splits; ++t) sum += partial[row][group + t];
        y[outputs[row] * n + channel] = sum;
      }
    }
  }
}
template <int Rows, bool Q6, int Width, int Lanes = 16>
__device__ void flat_shared_rows(FLAT_ARGS) {
  const int tile = blockIdx.y * gridDim.x + blockIdx.x;
  const int channel = tile * (blockDim.x / (8 * Lanes)) + threadIdx.x / (8 * Lanes);
  int rows[Rows];
#pragma unroll
  for (int row = 0; row < Rows; ++row) rows[row] = row;
  // Tail groups still participate in the block barrier.
  quantized_rows<Rows, Q6, Width, 8, Lanes>(w, x, d, s, y, blocks, n,
      min(channel, n - 1), channel, rows, rows);
}
#define FLAT_VALUES w, x, d, s, y, ids, k, n, experts, separated, blocks, split
template <int Rows, bool Q6> __device__ void flat_decode_width(FLAT_ARGS) {
  if (k == 2048) flat_shared_rows<Rows, Q6, 2048>(FLAT_VALUES);
  else flat_shared_rows<Rows, Q6, 4096>(FLAT_VALUES);
}
template <bool Q6> __device__ void flat_decode_rows(FLAT_ARGS) {
  if (gridDim.y == 2) return flat_decode_width<2, Q6>(FLAT_VALUES);
  if (gridDim.y == 3) return flat_decode_width<3, Q6>(FLAT_VALUES);
  return flat_decode_width<4, Q6>(FLAT_VALUES);
}
extern "C" __global__ void q4k_q8_shared_rows(FLAT_ARGS) { flat_decode_rows<false>(FLAT_VALUES); }
extern "C" __global__ void q6k_q8_shared_rows(FLAT_ARGS) { flat_decode_rows<true>(FLAT_VALUES); }
extern "C" __global__ void flat4(FLAT_ARGS) { flatdot<false>(FLAT_VALUES); }
extern "C" __global__ void flat6(FLAT_ARGS) {
  // Preserve the compact 2048-wide Q6 head ABI used by the original runner.
  if (k == 2048 && experts == 1 && !separated && split == 3 && blockDim.x == 256 &&
      gridDim.y >= 2 && gridDim.y <= 4 && gridDim.x < n &&
      gridDim.x == (n + gridDim.y - 1) / gridDim.y) {
    if (gridDim.y == 2) return flat_shared_rows<2, true, 2048, 32>(FLAT_VALUES);
    if (gridDim.y == 3) return flat_shared_rows<3, true, 2048, 32>(FLAT_VALUES);
    return flat_shared_rows<4, true, 2048, 32>(FLAT_VALUES);
  }
  flatdot<true>(FLAT_VALUES);
}
#undef FLAT_VALUES
extern "C" __global__ void router_proj(const float *w, const float *shared,
                                       const float *x, float *y, float *gate) {
  int row = blockIdx.x, r = blockIdx.y;
  float sum = 0;
  const float4 *a = (const float4 *)(row == 256 ? shared : w + row * 2048),
               *v = (const float4 *)(x + r * 2048);
  for (int i = threadIdx.x; i < 512; i += blockDim.x) {
    float4 k = a[i], q = v[i];
    sum = fmaf(k.x, q.x, sum);
    sum = fmaf(k.y, q.y, sum);
    sum = fmaf(k.z, q.z, sum);
    sum = fmaf(k.w, q.w, sum);
  }
  sum = block_sum(sum);
  if (!threadIdx.x) {
    if (row == 256)
      gate[r] = sum;
    else
      y[r * 256 + row] = sum;
  }
}
#define GATE_UP_ARGS \
  const u8 *wg, const u8 *wu, const u8 *sg, const u8 *su, const signed char *x, \
  const float *d, const float *s, float *g, float *u, const int *ids
// Eight distinct top-k slots per request. Store the consuming (row, slot)
// pairs in four bytes so a block can unpack one expert for all of its users.
// The header stores the row and group counts. The shared expert comes last.
extern "C" __global__ void group_decode_routes(const int *ids, uint2 *groups, int rows) {
  const int lane = threadIdx.x, count = rows * 8;
  const int expert = lane < count ? ids[lane] : -1;
  const unsigned peers = __match_any_sync(~0u, expert);
  const unsigned below = (1u << lane) - 1;
  const bool leader = lane < count && (__popc(peers & below) % 4 == 0);
  const unsigned leaders = __ballot_sync(~0u, leader);
  if (leader) {
    unsigned jobs = 0, remaining = peers & ~below;
    for (int shift = 0; remaining && shift < 32; shift += 8) {
      const int member = __ffs(remaining) - 1;
      jobs |= unsigned(1 + (member / 8) * 9 + member % 8) << shift;
      remaining &= remaining - 1;
    }
    groups[1 + __popc(leaders & below)] = make_uint2(expert, jobs);
  }
  if (!lane) {
    const int count_with_shared = __popc(leaders) + 1;
    groups[0] = make_uint2(rows, count_with_shared);
    unsigned jobs = 0;
    for (int r = 0; r < rows; ++r) jobs |= unsigned((r + 1) * 9) << (8 * r);
    groups[count_with_shared] = make_uint2(256, jobs);
  }
}
template <int Rows, bool Q6, int Width>
__device__ void routed_rows(const u8 *w, const signed char *x, const float *d,
                            const float *s, float *y, uint2 group, int rows) {
  constexpr int splits = Width / 256, channels = Width == 2048 ? 512 : 2048;
  const int channel = blockIdx.x * (blockDim.x / (16 * splits)) + threadIdx.x / (16 * splits);
  const bool shared = group.x == 256;
  int inputs[Rows], outputs[Rows];
#pragma unroll
  for (int i = 0; i < Rows; ++i) {
    const int job = int((group.y >> (8 * i)) & 255) - 1;
    inputs[i] = Width == 2048 ? job / 9 : job;
    outputs[i] = Width == 2048 ? job : (shared ? rows * 8 + job / 9 : (job / 9) * 8 + job % 9);
  }
  quantized_rows<Rows, Q6, Width, splits>(w, x, d, s, y, shared ? 4096 : 256 * 4096,
      channels, (shared ? 0 : group.x * channels) + channel, channel, inputs, outputs);
}
template <bool Q6, int Width>
__device__ void project_group(const u8 *expert, const u8 *shared, const signed char *x,
                              const float *d, const float *s, float *y, const uint2 *groups) {
  const uint2 header = groups[0];
  // A fixed graph launch can serve any routing pattern. Reuse blocks for
  // additional experts instead of launching a grid for 32 distinct choices.
  for (unsigned index = blockIdx.y + 1; index <= header.y; index += gridDim.y) {
    const uint2 group = groups[index];
    const u8 *w = group.x == 256 ? shared : expert;
    if (!(group.y >> 8)) routed_rows<1, Q6, Width>(w, x, d, s, y, group, header.x);
    else if (!(group.y >> 16)) routed_rows<2, Q6, Width>(w, x, d, s, y, group, header.x);
    else if (!(group.y >> 24)) routed_rows<3, Q6, Width>(w, x, d, s, y, group, header.x);
    else routed_rows<4, Q6, Width>(w, x, d, s, y, group, header.x);
    // Finish reading split-K partials before the next expert reuses them.
    if constexpr (Width == 2048) __syncthreads();
  }
}
extern "C" __global__ void gates(GATE_UP_ARGS) {
  const int role = blockIdx.z, slot = role % 9;
  const bool shared = slot == 8, up = role >= 9;
  const u8 *w = shared ? (up ? su : sg) : (up ? wu : wg);
  flatdot<false>(w, x, d, s, (up ? u : g) + (shared ? 4096 : 0), ids, 2048,
                 512, shared ? 1 : 8, 0, 4096 * (shared ? 1 : 256), 3, shared ? 0 : slot);
}
extern "C" __global__ void q4k_q8_expert_gate_up_rows(
    const u8 *wg, const u8 *wu, const u8 *sg, const u8 *su, const signed char *x,
    const float *d, const float *s, float *g, float *u, const uint2 *groups) {
  const bool up = blockIdx.z != 0;
  project_group<false, 2048>(up ? wu : wg, up ? su : sg, x, d, s, up ? u : g, groups);
}
#undef GATE_UP_ARGS
extern "C" __global__ void swiglu_quant(const float *g, const float *u,
                                        signed char *y, float *dx,
                                        float *sums) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  float v = g[i] * sigmoid(g[i]) * u[i], d = warp_max(fabsf(v)) / 127.f;
  int q = d ? __float2int_rn(v / d) : 0;
  y[i] = q;
  float s = warp_sum(float(q));
  if (!(i % 32)) {
    dx[i / 32] = d;
    sums[i / 32] = d * s;
  }
}
template <bool Q6>
__device__ void down_nine(const u8 *expert, const u8 *shared,
                          const signed char *x, const float *d, const float *s,
                          float *y, const int *ids) {
  const int slot = blockIdx.z;
  const bool sh = slot == 8;
  flatdot<Q6>(sh ? shared : expert, x + (sh ? 4096 : 0), d + (sh ? 128 : 0),
              s + (sh ? 128 : 0), y + (sh ? 16384 : 0), ids, 512, 2048,
              sh ? 1 : 8, 1, 4096 * (sh ? 1 : 256), 1, sh ? 0 : slot);
}
#define NINE_ARGS                                                              \
  const u8 *ex, const u8 *sh, const signed char *x, const float *d,            \
      const float *s, float *y, const int *ids
extern "C" __global__ void down4(NINE_ARGS) {
  down_nine<false>(ex, sh, x, d, s, y, ids);
}
extern "C" __global__ void down6(NINE_ARGS) {
  down_nine<true>(ex, sh, x, d, s, y, ids);
}
extern "C" __global__ void q4k_q8_expert_down_rows(
    const u8 *ex, const u8 *sh, const signed char *x, const float *d,
    const float *s, float *y, const uint2 *groups) {
  project_group<false, 512>(ex, sh, x, d, s, y, groups);
}
extern "C" __global__ void q6k_q8_expert_down_rows(
    const u8 *ex, const u8 *sh, const signed char *x, const float *d,
    const float *s, float *y, const uint2 *groups) {
  project_group<true, 512>(ex, sh, x, d, s, y, groups);
}
extern "C" __global__ void conv_prefill(const float *x, const float *w,
                                        float *hist, float *y, int rows) {
  int i = blockIdx.x * blockDim.x + threadIdx.x, r = blockIdx.y;
  float a = 0;
  for (int j = 0; j < 4; j++) {
    int t = r - 3 + j;
    if (t >= 0)
      a += w[i * 4 + j] * x[t * 12288 + i];
  }
  y[r * 8192 + i] = a * sigmoid(a);
  if (r + 4 >= rows)
    hist[(r % 4) * 8192 + i] = x[r * 12288 + i];
}

#include "retained_fp8.cuh"
