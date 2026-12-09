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
extern "C" __global__ void ple_lookup(const u8 *w, const int *ids,
                                      const int *pos, const uint64_t *cfg,
                                      float *y) {
  int h = blockIdx.x, r = blockIdx.y, col = threadIdx.x, at = *pos + r,
      cur = ids[at], p = (at > 0 ? ids[at - 1] : 248044),
      pp = (at > 1 && p != 248044 ? ids[at - 2] : 248044);
  uint64_t mix = uint64_t(cur) * cfg[0] ^ (uint64_t(p) * cfg[1]);
  if (h >= 8)
    mix ^= uint64_t(pp) * cfg[2];
  uint64_t row = mix % cfg[19 + h] + cfg[3 + h];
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
template <bool Pack>
__device__ void low_activation(float *x, int stride, __nv_bfloat16 *packed) {
  int i = threadIdx.x + blockDim.x * blockIdx.x;
  if (i >= stride)
    return;
  float a = x[blockIdx.y * stride + i] * .25f;
  if (i < 256) {
    a *= sigmoid(a);
    if (Pack)
      packed[blockIdx.y * 256 + i] = __float2bfloat16(a);
  }
  x[blockIdx.y * stride + i] = a;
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
__device__ inline void quantize_warp(float v, int i, signed char *y,
                                     float *scale, float *sums) {
  float d = warp_max(fabsf(v)) / 127.f;
  int q = d ? __float2int_rn(v / d) : 0;
  y[i] = q;
  float sum = warp_sum(float(q));
  if (!(i % 32)) {
    scale[i / 32] = d;
    sums[i / 32] = sum * d;
  }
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
extern "C" __global__ void combine(const float *e, const float *w,
                                   const float *g, float *y) {
  int i = blockIdx.x * blockDim.x + threadIdx.x, r = blockIdx.y;
  float sum = y[r * 2048 + i] * sigmoid(g[r]);
  for (int j = 0; j < 8; ++j)
    sum += e[(r * 8 + j) * 2048 + i] * w[r * 8 + j];
  y[r * 2048 + i] = sum;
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
extern "C" __global__ void ple_conv(float *res, const float *g, const float *x,
                                    const void *w, float *history,
                                    const int *pos, int rows) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  for (int r = 0; r < rows; ++r) {
    int at = *pos + r, p = at % 10;
    history[p * 8192 + i] = x[r * 8192 + i];
    float v = 0;
    for (int j = 0; j < 4; ++j) {
      int t = at - 3 * (3 - j);
      if (t >= 0)
        v += bf(w, i * 4 + j) * history[(t % 10) * 8192 + i];
    }
    res[r * 8192 + i] += g[r * 8192 + i] + v * sigmoid(v);
  }
}
extern "C" __global__ void conv(const float *qkv, const float *w, float *hist,
                                float *y, const int *pos, int rows) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  for (int r = 0; r < rows; ++r) {
    int at = *pos + r;
    hist[(at % 4) * 8192 + i] = qkv[r * 12288 + i];
    float a = 0;
    for (int j = 0; j < 4; ++j) {
      int t = at - 3 + j;
      if (t >= 0)
        a += w[i * 4 + j] * hist[(t % 4) * 8192 + i];
    }
    y[r * 8192 + i] = a * sigmoid(a);
  }
}
extern "C" __global__ void l2(float *y) {
  int h = blockIdx.x, r = blockIdx.y, i = threadIdx.x;
  float *p = y + r * 8192 + h * 128;
  float v = p[i];
  p[i] = v * rsqrtf(block_sum(v * v) + 1e-6f);
}
__device__ inline float2 recurrent_gates(const float *ba, const float *a,
                                         const float *dt, int row, int head) {
  float alpha = ba[row * 64 + 32 + head] + dt[head];
  float decay = expf(a[head] * (alpha > 20 ? alpha : log1pf(expf(alpha))));
  return make_float2(decay, sigmoid(ba[row * 64 + head]));
}
template <bool prefill>
__device__ void recurrent(const float *in, const float *ba, const float *a,
                          const float *dt, float *state, float *out, int rows) {
  // Each warp owns one value column, with four keys per lane.
  int h = blockIdx.y, col = blockIdx.x * (blockDim.x / 32) + threadIdx.x / 32,
      l = threadIdx.x % 32;
  // Stage one gate pair per prompt row. All value columns of
  // this head consume the same gates during the serial state update.
  extern __shared__ float2 cached_gates[];
  if constexpr (prefill) {
    for (int r = threadIdx.x; r < rows; r += blockDim.x)
      cached_gates[r] = recurrent_gates(ba, a, dt, r, h);
    __syncthreads();
  }
  float m[4];
  float *p = state + (h * 128 + col) * 128 + l;
#pragma unroll
  for (int j = 0; j < 4; ++j)
    m[j] = p[j * 32];
  for (int r = 0; r < rows; ++r) {
    const float *q = in + r * 8192 + (h % 16) * 128, *k = q + 2048;
    float2 gate;
    if constexpr (prefill)
      gate = cached_gates[r];
    else
      gate = recurrent_gates(ba, a, dt, r, h);
    float d = gate.x, b = gate.y;
    float pred = 0, score = 0;
#pragma unroll
    for (int j = 0; j < 4; ++j) {
      m[j] *= d;
      pred += m[j] * k[l + j * 32];
    }
    float delta = (in[r * 8192 + 4096 + h * 128 + col] - warp_sum(pred)) * b;
#pragma unroll
    for (int j = 0; j < 4; ++j) {
      m[j] += k[l + j * 32] * delta;
      score += m[j] * q[l + j * 32];
    }
    score = warp_sum(score);
    if (!l)
      out[r * 4096 + h * 128 + col] = score * rsqrtf(128.f);
  }
#pragma unroll
  for (int j = 0; j < 4; ++j)
    p[j * 32] = m[j];
}
extern "C" __global__ void recur(const float *in, const float *ba,
                                 const float *a, const float *dt, float *state,
                                 float *out, int rows) {
  recurrent<false>(in, ba, a, dt, state, out, rows);
}
extern "C" __global__ void recur_prefill(const float *in, const float *ba,
                                         const float *a, const float *dt,
                                         float *state, float *out, int rows) {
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
  if (t > *pos)
    return;
  float score = attention_dot(q + h * 256, k + (t * 2 + h / 8) * 256, lane);
  if (!lane)
    scores[h * capacity + t] = score;
}
extern "C" __global__ void
decode_attention_values(const float *scores, const half *v, const float *qgate,
                        float *y, const int *pos, int capacity) {
  int h = blockIdx.x, i = threadIdx.x, n = *pos + 1;
  extern __shared__ float weights[];
  __shared__ float maximum, denominator;
  const float *row = scores + h * capacity;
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
  y[h * 256 + i] = a * sigmoid(qgate[h * 512 + 256 + i]);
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
  int warp = threadIdx.x / 32, l = threadIdx.x % 32, r = blockIdx.y,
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
extern "C" __global__ void flat4(FLAT_ARGS) {
  flatdot<false>(w, x, d, s, y, ids, k, n, experts, separated, blocks, split);
}
extern "C" __global__ void flat6(FLAT_ARGS) {
  flatdot<true>(w, x, d, s, y, ids, k, n, experts, separated, blocks, split);
}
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
extern "C" __global__ void gates(const u8 *wg, const u8 *wu, const u8 *sg,
                                 const u8 *su, const signed char *x,
                                 const float *d, const float *s, float *g,
                                 float *u, const int *ids) {
  int role = blockIdx.z, slot = role % 9;
  bool shared = slot == 8, up = role >= 9;
  const u8 *w = shared ? (up ? su : sg) : (up ? wu : wg);
  float *y = (up ? u : g) + (shared ? 4096 : 0);
  flatdot<false>(w, x, d, s, y, ids, 2048, 512, shared ? 1 : 8, 0,
                 4096 * (shared ? 1 : 256), 3, shared ? 0 : slot);
}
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
  int slot = blockIdx.z;
  bool sh = slot == 8;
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
