// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// A tile represents 16 output rows and 256 input columns. The GGUF half
// factors and integer subscales are preserved separately through packing.
template <bool Q6> struct BlockTile {
  // Three words contain all four fragments' six-bit codes, two for four-bit
  // codes.
  unsigned words[8][Q6 ? 3 : 2][32];
  unsigned short sub[8][16];
  unsigned factors[16];
};
template <bool Q6>
__device__ unsigned unsigned_code(const u8 *b, int g, int j) {
  if (!Q6)
    return (b[16 + (g / 2) * 32 + j] >> (4 * (g & 1))) & 15;
  int lo = b[(g / 4) * 64 + (g % 2) * 32 + j], hi = b[128 + (g / 4) * 32 + j];
  return ((lo >> ((g % 4 >= 2) * 4)) & 15) | (((hi >> (2 * (g % 4))) & 3) << 4);
}
template <bool Q6>
__device__ void pack_blocks(const u8 *src, BlockTile<Q6> *dst, int k) {
  int bl = blockIdx.x, rowtile = blockIdx.y;
  size_t expert = blockIdx.z;
  size_t tile = expert * gridDim.y + rowtile;
  auto &t = dst[tile * (k / 256) + bl];
  int g = threadIdx.x / 32, l = threadIdx.x % 32;
  unsigned hi = 0;
  for (int h = 0; h < 2; ++h) {
    int r = l / 4 + 8 * h, col = (l % 4) * 4;
    auto b = src + ((tile * 16 + r) * (k / 256) + bl) * (Q6 ? 210 : 144);
    if (!(l % 4)) {
      if (!g)
        t.factors[r] =
            Q6 ? *((const unsigned short *)(b + 208)) : *(const unsigned *)b;
      if (Q6)
        t.sub[g][r] = *(const unsigned short *)(b + 192 + 2 * g);
      else {
        int s, m;
        scales(b, g, s, m);
        t.sub[g][r] = s + (m << 8);
      }
    }
    unsigned a = 0, c = 0;
#pragma unroll
    for (int j = 0; j < 4; ++j) {
      a |= unsigned_code<Q6>(b, g, col + j) << (8 * j);
      c |= unsigned_code<Q6>(b, g, col + 16 + j) << (8 * j);
    }
    if (Q6) {
      hi |= ((a >> 4) & 0x03030303) << (2 * h);
      hi |= ((c >> 4) & 0x03030303) << (4 + 2 * h);
    }
    t.words[g][h][l] = (a & 0x0f0f0f0f) | ((c & 0x0f0f0f0f) << 4);
  }
  if (Q6)
    t.words[g][2][l] = hi;
}
extern "C" __global__ void pack4(const u8 *w, BlockTile<false> *v, int k) {
  pack_blocks<false>(w, v, k);
}
extern "C" __global__ void pack6(const u8 *w, BlockTile<true> *v, int k) {
  pack_blocks<true>(w, v, k);
}
extern "C" __global__ void membership(const int *ids, int *members, int *counts,
                                      int rows) {
  int ex = blockIdx.x;
  __shared__ int total;
  if (!threadIdx.x)
    total = 0;
  __syncthreads();
  for (int r = threadIdx.x; r < rows; r += blockDim.x) {
    for (int e = 0; e < 8; ++e)
      if (ids[r * 8 + e] == ex) {
        int at = atomicAdd(&total, 1);
        members[ex * rows + at] = r * 8 + e;
      }
  }
  __syncthreads();
  if (!threadIdx.x)
    counts[ex] = total;
}
__device__ inline void mma32(int (&z)[4], unsigned a, unsigned b, unsigned c,
                             unsigned d, unsigned x, unsigned y) {
  asm("mma.sync.aligned.m16n8k32.row.col.s32.s8.s8.s32 {%0,%1,%2,%3}, "
      "{%4,%5,%6,%7}, {%8,%9}, {0,0,0,0};"
      : "=r"(z[0]), "=r"(z[1]), "=r"(z[2]), "=r"(z[3])
      : "r"(a), "r"(b), "r"(c), "r"(d), "r"(x), "r"(y));
}
__device__ inline void mma16(int (&z)[4], unsigned a, unsigned b, unsigned x) {
  asm("mma.sync.aligned.m16n8k16.row.col.s32.s8.s8.s32 {%0,%1,%2,%3}, {%4,%5}, "
      "{%6}, {0,0,0,0};"
      : "=r"(z[0]), "=r"(z[1]), "=r"(z[2]), "=r"(z[3])
      : "r"(a), "r"(b), "r"(x));
}
__device__ inline unsigned signed_q6_fragment(unsigned low, unsigned high) {
  return __vsub4((low & 0x0f0f0f0f) | ((high & 0x03030303) << 4), 0x20202020);
}
static_assert(sizeof(BlockTile<false>) == 2368 &&
              sizeof(BlockTile<true>) == 3392);
extern "C" __global__ void group_list(const int *counts, int *groups) {
  int t = threadIdx.x, w = t / 32, l = t % 32;
  int n = (counts[t] + 7) / 8;
  int scan = n;
  for (int k = 1; k < 32; k *= 2) {
    int v = __shfl_up_sync(~0u, scan, k);
    if (l >= k)
      scan += v;
  }
  __shared__ int totals[8];
  if (l == 31)
    totals[w] = scan;
  __syncthreads();
  int pos = scan - n;
  for (int i = 0; i < w; ++i)
    pos += totals[i];
  for (int i = 0; i < n; i++)
    groups[1 + pos + i] = t + (i << 8);
  if (t == 255)
    groups[0] = pos + n;
}
template <bool Q6>
__device__ void grouped(const BlockTile<Q6> *w, const signed char *x,
                        const float *dx, const float *sx, float *y,
                        const int *members, const int *counts,
                        const int *groups, int k, int n, int separated,
                        int split, int member_stride) {
  int group_id = blockIdx.y, output_tile = blockIdx.x;
  // A full 256-row packet has 512 group slots. Neighboring blocks process
  // successive routed groups at the same output tile, reusing expert weights
  // while each group keeps its original members and reduction order.
  if (member_stride == 256 && gridDim.y == 512) {
    constexpr int group_tile = 128;
    int local = (group_id % group_tile) * gridDim.x + output_tile;
    output_tile = local / group_tile;
    group_id = (group_id / group_tile) * group_tile + local % group_tile;
  }
  if (group_id >= groups[0])
    return;
  int desc = groups[group_id + 1], ex = desc & 255, start = (desc >> 8) * 8,
      nt = counts[ex];
  int l = threadIdx.x % 32, r = l / 4, j = l % 4, warp = threadIdx.x / 32,
      nw = blockDim.x / 32;
  int tile = output_tile * (nw / split) + warp / split;
  int slot = start + r < nt ? members[ex * member_stride + start + r] : 0,
      input = separated ? slot : (slot / 8);
  int d0 = __shfl_sync(~0u, slot, j * 8),
      d1 = __shfl_sync(~0u, slot, j * 8 + 4);
  auto weights = w + (size_t(ex) * (n / 16) + tile) * (k / 256);
  auto vx = (const int *)(x + input * k);
  dx += input * (k / 32);
  sx += input * (k / 32);
  float acc[4] = {};
  for (int h = warp % split; h < k / 32; h += split) {
    const auto &tile_weights = weights[h / 8];
    const auto &words = tile_weights.words[h % 8];
    unsigned a = words[0][l], b = words[1][l];
    int z[4], v[4];
    if (Q6) {
      unsigned hi = words[2][l];
      mma16(z, signed_q6_fragment(a, hi), signed_q6_fragment(b, hi >> 2),
            vx[h * 8 + j]);
      mma16(v, signed_q6_fragment(a >> 4, hi >> 4),
            signed_q6_fragment(b >> 4, hi >> 6), vx[h * 8 + j + 4]);
    } else
      mma32(z, a & 0xf0f0f0f, b & 0xf0f0f0f, (a >> 4) & 0xf0f0f0f,
            (b >> 4) & 0xf0f0f0f, vx[h * 8 + j], vx[h * 8 + j + 4]);
    float d = dx[h], s = Q6 ? 0 : sx[h];
    float de[] = {__shfl_sync(~0u, d, j * 8), __shfl_sync(~0u, d, j * 8 + 4)};
    float su[] = {__shfl_sync(~0u, s, j * 8), __shfl_sync(~0u, s, j * 8 + 4)};
    float2 coeff[2];
#pragma unroll
    for (int v = 0; v < 2; v++) {
      int row = r + v * 8;
      unsigned f = tile_weights.factors[row], m = tile_weights.sub[h % 8][row];
      float d = __half2float(__ushort_as_half(f));
      if (Q6)
        coeff[v] = {d * (signed char)(m & 255), d * (signed char)(m >> 8)};
      else
        coeff[v] = {d * (m & 255),
                    __half2float(__ushort_as_half(f >> 16)) * (m >> 8)};
    }
#pragma unroll
    for (int i = 0; i < 4; i++) {
      auto sc = coeff[i / 2];
      int c = i % 2;
      if (Q6)
        acc[i] += (sc.x * z[i] + sc.y * v[i]) * de[c];
      else
        acc[i] += sc.x * z[i] * de[c] - sc.y * su[c];
    }
  }
  if (split > 1) {
    __shared__ float parts[8][4][32];
#pragma unroll
    for (int i = 0; i < 4; i++)
      parts[warp][i][l] = acc[i];
    __syncthreads();
    if (warp % split)
      return;
    for (int w = 1; w < split; w++)
      for (int i = 0; i < 4; i++)
        acc[i] += parts[warp + w][i][l];
  }
  if (start + j * 2 < nt) {
    y[d0 * n + tile * 16 + r] = acc[0];
    y[d0 * n + tile * 16 + r + 8] = acc[2];
  }
  if (start + j * 2 + 1 < nt) {
    y[d1 * n + tile * 16 + r] = acc[1];
    y[d1 * n + tile * 16 + r + 8] = acc[3];
  }
}
#define GROUP_ARGS                                                             \
  const signed char *x, const float *d, const float *s, float *y,              \
      const int *m, const int *c, const int *g, int k, int n, int sep,         \
      int split, int member_stride
extern "C" __global__ void grouped4(const BlockTile<false> *w, GROUP_ARGS) {
  grouped<false>(w, x, d, s, y, m, c, g, k, n, sep, split, member_stride);
}
extern "C" __global__ void grouped6(const BlockTile<true> *w, GROUP_ARGS) {
  grouped<true>(w, x, d, s, y, m, c, g, k, n, sep, split, member_stride);
}
