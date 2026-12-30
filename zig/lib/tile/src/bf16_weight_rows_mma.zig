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

//! BF16-weight row projections on m16n8k16 tensor cores for CUDA
//! (`projection.bf16_weight_rows`), here the fused vocabulary top-1: weights are `[N][K]` BF16 rows, one
//! output feature each, inputs `[rows][K]`, outputs `[rows][N]`. Every
//! output is one F32 accumulator chain over K in ascending 16-wide steps from
//! zero, so the block and warp tiles never change a result; K is a multiple
//! of 32 and N of 8, both runtime values.
//!
//! | entry | epilogue |
//! |-------|----------|
//! | `antfly_bf16_weight_rows_top1_partial_f32_m256n{16,32}` | F32 inputs rounded to BF16 in the tile loads; per 256-feature tile and input row the largest admitted logit and its lowest feature |
//! | `antfly_bf16_weight_rows_round_inputs_f32_bf16`, then `antfly_bf16_weight_rows_top1_partial_bf16_m256n{64,128}` | the same, with the inputs rounded to BF16 once beforehand (33 to 128 rows) |
//! | `antfly_top1_partials_finish` | per input row the largest tile maximum, lowest feature among equals, 0 when none exceeds -FLT_MAX |
//!
//! These replace the Triton SM121 head images (`projection_top1_bf16_*`)
//! with identical ids on GB10. The vision MLP's GELU and residual
//! projections stay on their Triton images until a schedule here matches
//! them in every row band (see plan-execution.md). Tile codegen
//! writes this source to `pkg/inference/src/ops/cuda/prototypes/bf16_weight_rows_mma.cu`;
//! `scripts/regen_cuda_standalone.py` builds `bf16_weight_rows_mma.ptx`
//! (CUDA 13.0, compute_80).

/// Launch geometry of the top-1 entries: grid `ceil(N / features)`, one finish block per input row.
pub const schedule = struct {
    pub const top1 = struct {
        pub const features: u32 = 256;
        pub const threads: u32 = 256;
        /// Input-row tiles: 16, 32 and 64 rows triple-buffered, 128 double.
        /// The 64- and 128-row tiles read inputs rounded to BF16 beforehand
        /// (`round_inputs`, eight values a thread) instead of converting F32
        /// in its loads.
        pub const row_tiles = [_]u32{ 16, 32, 64, 128 };
        pub const shared = [_]u32{ 3 * (256 + 16) * 64, 3 * (256 + 32) * 64, 3 * (256 + 64) * 64, 2 * (256 + 128) * 64 };
        pub const max_rows: u32 = 128;
        pub const finish_threads: u32 = 256;
        pub const round_threads: u32 = 256;
        pub const round_per_thread: u32 = 8;
        /// First row-tile index whose inputs are rounded beforehand.
        pub const rounded_tile: usize = 2;
    };
};

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\
    \\// BF16-weight row projections on m16n8k16 tensor cores with a fused top-1
    \\// epilogue. Weights are [N][K] row-major BF16 (one output feature per row),
    \\// inputs are [rows][K] and outputs [rows][N]. Each output element is one F32
    \\// accumulator chain over K in ascending 16-wide steps, starting from zero,
    \\// so tile shapes never change a result. K must be a multiple of 32, N of 8.
    \\// F32 inputs round to BF16 to nearest even.
    \\
    \\namespace bf16_weight_rows {
    \\
    \\constexpr unsigned BK = 32;           // one 64-byte shared row per tile row
    \\constexpr unsigned row_bytes = BK * 2;
    \\
    \\__device__ __forceinline__ uint32_t shared_address(const void *p) {
    \\  return static_cast<uint32_t>(__cvta_generic_to_shared(p));
    \\}
    \\// 16-byte chunk c of row r lives at chunk c ^ ((r >> 1) & 3): eight rows read
    \\// by one ldmatrix phase then touch eight distinct 16-byte bank groups.
    \\__device__ __forceinline__ uint32_t swizzled(unsigned row, unsigned chunk) {
    \\  return row * row_bytes + ((chunk ^ ((row >> 1) & 3u)) << 4);
    \\}
    \\__device__ __forceinline__ void copy16(uint32_t dst, const void *src, bool keep) {
    \\  asm volatile("cp.async.cg.shared.global [%0], [%1], 16, %2;\n" ::"r"(dst), "l"(src), "r"(keep ? 16 : 0));
    \\}
    \\__device__ __forceinline__ void commit() { asm volatile("cp.async.commit_group;\n" ::); }
    \\template <unsigned Pending> __device__ __forceinline__ void wait_pending() {
    \\  asm volatile("cp.async.wait_group %0;\n" ::"n"(Pending));
    \\}
    \\__device__ __forceinline__ void load_x4(uint32_t (&r)[4], uint32_t address) {
    \\  asm volatile("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];\n"
    \\               : "=r"(r[0]), "=r"(r[1]), "=r"(r[2]), "=r"(r[3])
    \\               : "r"(address));
    \\}
    \\__device__ __forceinline__ void mma(float (&d)[4], const uint32_t (&a)[4], uint32_t b0, uint32_t b1) {
    \\  asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\n"
    \\               : "+f"(d[0]), "+f"(d[1]), "+f"(d[2]), "+f"(d[3])
    \\               : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b0), "r"(b1));
    \\}
    \\
    \\__device__ __forceinline__ unsigned short bf16_bits(float x) { return __bfloat16_as_ushort(__float2bfloat16_rn(x)); }
    \\// One block computes a BM x BN tile of output features x input rows with
    \\// (BM / WM) x (BN / WN) warps; each warp holds WM / 16 x WN / 8 accumulator
    \\// fragments. Stages are double or triple buffered through cp.async.
    \\template <unsigned BM, unsigned BN, unsigned WM, unsigned WN, unsigned Stages, bool F32Input> struct Tile {
    \\  static constexpr unsigned bm = BM, bn = BN, wm = WM;
    \\  static constexpr unsigned warps_m = BM / WM, warps_n = BN / WN, threads = warps_m * warps_n * 32;
    \\  static constexpr unsigned frag_m = WM / 16, frag_n = WN / 8;
    \\  static constexpr unsigned a_bytes = BM * row_bytes, b_bytes = BN * row_bytes, stage_bytes = a_bytes + b_bytes;
    \\  static constexpr unsigned shared_bytes = Stages * stage_bytes;
    \\  static_assert(WN % 16 == 0, "B fragments load two n8 tiles per ldmatrix");
    \\  static constexpr unsigned b_chunks = BN * 4;
    \\  // F32 inputs go through registers: each thread converts eight values per chunk.
    \\  static constexpr unsigned b_per_thread = (b_chunks + threads - 1) / threads;
    \\
    \\  float acc[frag_m][frag_n][4];
    \\
    \\  __device__ __forceinline__ void load_a(unsigned char *stage, const unsigned short *w, unsigned m0, unsigned k0, unsigned N, unsigned K) {
    \\    const uint32_t base = shared_address(stage);
    \\    for (unsigned i = threadIdx.x; i < BM * 4; i += threads) {
    \\      const unsigned row = i >> 2, chunk = i & 3u, m = m0 + row;
    \\      const bool keep = m < N;
    \\      copy16(base + swizzled(row, chunk), w + (size_t)(keep ? m : 0) * K + k0 + chunk * 8, keep);
    \\    }
    \\  }
    \\  __device__ __forceinline__ void load_b(unsigned char *stage, const unsigned short *x, unsigned n0, unsigned k0, unsigned rows, unsigned K) {
    \\    const uint32_t base = shared_address(stage + a_bytes);
    \\    for (unsigned i = threadIdx.x; i < b_chunks; i += threads) {
    \\      const unsigned row = i >> 2, chunk = i & 3u, n = n0 + row;
    \\      const bool keep = n < rows;
    \\      copy16(base + swizzled(row, chunk), x + (size_t)(keep ? n : 0) * K + k0 + chunk * 8, keep);
    \\    }
    \\  }
    \\  __device__ __forceinline__ void fetch_b(uint4 (&held)[b_per_thread], const float *x, unsigned n0, unsigned k0, unsigned rows, unsigned K) {
    \\#pragma unroll
    \\    for (unsigned j = 0; j < b_per_thread; ++j) {
    \\      const unsigned i = threadIdx.x + j * threads, row = i >> 2, chunk = i & 3u, n = n0 + row;
    \\      float4 lo = make_float4(0.f, 0.f, 0.f, 0.f), hi = lo;
    \\      if (i < b_chunks && n < rows) {
    \\        const float4 *p = reinterpret_cast<const float4 *>(x + (size_t)n * K + k0 + chunk * 8);
    \\        lo = p[0];
    \\        hi = p[1];
    \\      }
    \\      held[j] = make_uint4(bf16_bits(lo.x) | unsigned(bf16_bits(lo.y)) << 16, bf16_bits(lo.z) | unsigned(bf16_bits(lo.w)) << 16,
    \\                           bf16_bits(hi.x) | unsigned(bf16_bits(hi.y)) << 16, bf16_bits(hi.z) | unsigned(bf16_bits(hi.w)) << 16);
    \\    }
    \\  }
    \\  __device__ __forceinline__ void store_b(unsigned char *stage, const uint4 (&held)[b_per_thread]) {
    \\#pragma unroll
    \\    for (unsigned j = 0; j < b_per_thread; ++j) {
    \\      const unsigned i = threadIdx.x + j * threads;
    \\      if (i < b_chunks) *reinterpret_cast<uint4 *>(stage + a_bytes + swizzled(i >> 2, i & 3u)) = held[j];
    \\    }
    \\  }
    \\  __device__ __forceinline__ void compute(const unsigned char *stage, unsigned warp_m, unsigned warp_n, unsigned lane) {
    \\    const uint32_t a_base = shared_address(stage), b_base = a_base + a_bytes;
    \\#pragma unroll
    \\    for (unsigned kk = 0; kk < BK / 16; ++kk) {
    \\      uint32_t a[frag_m][4];
    \\#pragma unroll
    \\      for (unsigned i = 0; i < frag_m; ++i) load_x4(a[i], a_base + swizzled(warp_m * WM + i * 16 + (lane & 15u), kk * 2 + (lane >> 4)));
    \\#pragma unroll
    \\      for (unsigned j = 0; j < frag_n; j += 2) {
    \\        uint32_t b[4];
    \\        load_x4(b, b_base + swizzled(warp_n * WN + j * 8 + ((lane >> 4) << 3) + (lane & 7u), kk * 2 + ((lane >> 3) & 1u)));
    \\#pragma unroll
    \\        for (unsigned i = 0; i < frag_m; ++i) {
    \\          mma(acc[i][j], a[i], b[0], b[1]);
    \\          mma(acc[i][j + 1], a[i], b[2], b[3]);
    \\        }
    \\      }
    \\    }
    \\  }
    \\  template <class Input>
    \\  __device__ __forceinline__ void run(unsigned char *shared, const unsigned short *w, const Input *x, unsigned m0, unsigned n0, unsigned rows, unsigned K, unsigned N) {
    \\    const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5, warp_m = warp % warps_m, warp_n = warp / warps_m;
    \\#pragma unroll
    \\    for (unsigned i = 0; i < frag_m; ++i)
    \\#pragma unroll
    \\      for (unsigned j = 0; j < frag_n; ++j)
    \\#pragma unroll
    \\        for (unsigned e = 0; e < 4; ++e) acc[i][j][e] = 0.f;
    \\    const unsigned tiles = K / BK;
    \\    if constexpr (F32Input) {
    \\      uint4 held[b_per_thread];
    \\#pragma unroll
    \\      for (unsigned s = 0; s + 1 < Stages; ++s) {
    \\        if (s < tiles) {
    \\          load_a(shared + s * stage_bytes, w, m0, s * BK, N, K);
    \\          fetch_b(held, x, n0, s * BK, rows, K);
    \\          store_b(shared + s * stage_bytes, held);
    \\        }
    \\        commit();
    \\      }
    \\      for (unsigned t = 0; t < tiles; ++t) {
    \\        const unsigned next = t + Stages - 1;
    \\        const bool more = next < tiles;
    \\        if (more) fetch_b(held, x, n0, next * BK, rows, K);
    \\        wait_pending<Stages - 2>();
    \\        __syncthreads();
    \\        if (more) load_a(shared + (next % Stages) * stage_bytes, w, m0, next * BK, N, K);
    \\        commit();
    \\        compute(shared + (t % Stages) * stage_bytes, warp_m, warp_n, lane);
    \\        if (more) store_b(shared + (next % Stages) * stage_bytes, held);
    \\      }
    \\    } else {
    \\      // Each thread copies the same 16-byte chunk column of fixed tile rows
    \\      // every stage: resolve their global rows and shared offsets once.
    \\      static_assert((BM * 4) % threads == 0 && b_chunks % threads == 0, "whole copy plans");
    \\      constexpr unsigned a_copies = BM * 4 / threads, b_copies = b_chunks / threads;
    \\      const unsigned chunk = threadIdx.x & 3u, first = threadIdx.x >> 2, step = threads >> 2;
    \\      const unsigned short *a_src[a_copies];
    \\      uint32_t a_dst[a_copies];
    \\      bool a_keep[a_copies];
    \\#pragma unroll
    \\      for (unsigned j = 0; j < a_copies; ++j) {
    \\        const unsigned row = first + j * step, m = m0 + row;
    \\        a_keep[j] = m < N;
    \\        a_src[j] = w + (size_t)(a_keep[j] ? m : 0) * K + chunk * 8;
    \\        a_dst[j] = swizzled(row, chunk);
    \\      }
    \\      const unsigned short *b_src[b_copies];
    \\      uint32_t b_dst[b_copies];
    \\      bool b_keep[b_copies];
    \\#pragma unroll
    \\      for (unsigned j = 0; j < b_copies; ++j) {
    \\        const unsigned row = first + j * step, n = n0 + row;
    \\        b_keep[j] = n < rows;
    \\        b_src[j] = x + (size_t)(b_keep[j] ? n : 0) * K + chunk * 8;
    \\        b_dst[j] = a_bytes + swizzled(row, chunk);
    \\      }
    \\      const uint32_t base = shared_address(shared);
    \\      auto issue = [&](unsigned stage, unsigned k0) {
    \\        const uint32_t at = base + stage * stage_bytes;
    \\#pragma unroll
    \\        for (unsigned j = 0; j < a_copies; ++j) copy16(at + a_dst[j], a_src[j] + k0, a_keep[j]);
    \\#pragma unroll
    \\        for (unsigned j = 0; j < b_copies; ++j) copy16(at + b_dst[j], b_src[j] + k0, b_keep[j]);
    \\      };
    \\#pragma unroll
    \\      for (unsigned s = 0; s + 1 < Stages; ++s) {
    \\        if (s < tiles) issue(s, s * BK);
    \\        commit();
    \\      }
    \\      unsigned stage = 0, next_stage = Stages - 1;
    \\      for (unsigned t = 0; t < tiles; ++t) {
    \\        wait_pending<Stages - 2>();
    \\        __syncthreads();
    \\        const unsigned next = t + Stages - 1;
    \\        if (next < tiles) issue(next_stage, next * BK);
    \\        commit();
    \\        compute(shared + stage * stage_bytes, warp_m, warp_n, lane);
    \\        stage = stage + 1 == Stages ? 0 : stage + 1;
    \\        next_stage = next_stage + 1 == Stages ? 0 : next_stage + 1;
    \\      }
    \\    }
    \\    wait_pending<0>();
    \\    __syncthreads();
    \\  }
    \\  // Visit every accumulator with its output feature m and input row n.
    \\  template <class F> __device__ __forceinline__ void each(unsigned m0, unsigned n0, F &&f) const {
    \\    const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5, warp_m = warp % warps_m, warp_n = warp / warps_m;
    \\#pragma unroll
    \\    for (unsigned i = 0; i < frag_m; ++i)
    \\#pragma unroll
    \\      for (unsigned j = 0; j < frag_n; ++j)
    \\#pragma unroll
    \\        for (unsigned e = 0; e < 4; ++e)
    \\          f(m0 + warp_m * WM + i * 16 + (lane >> 2) + (e >> 1) * 8, n0 + warp_n * WN + j * 8 + (lane & 3u) * 2 + (e & 1u), acc[i][j][e]);
    \\  }
    \\};
    \\
    \\// Top-1 over a vocabulary of N features for F32 input rows rounded to BF16
    \\// (in the tile's loads, or once beforehand by round_inputs for BF16 tiles).
    \\// A tile publishes, per input row, its largest admitted value (non-NaN, at
    \\// least -FLT_MAX, not suppressed) and the lowest feature holding it.
    \\constexpr float lowest = -3.402823466e38f;
    \\__device__ __forceinline__ bool better(float v, unsigned i, float best, unsigned best_i) {
    \\  return v > best || (v == best && i < best_i);
    \\}
    \\template <bool B> struct Checked { static constexpr bool value = B; };
    \\template <class Head, class Input>
    \\__device__ __forceinline__ void top1_partial(const Input *x, const unsigned short *w, float *partial, unsigned *indices, const unsigned *suppress, unsigned rows, unsigned suppress_count, unsigned K, unsigned N) {
    \\  extern __shared__ __align__(16) unsigned char shared[];
    \\  const unsigned m0 = blockIdx.x * 256, tiles = (N + 255) / 256;
    \\  Head tile;
    \\  tile.run(shared, w, x, m0, 0, rows, K, N);
    \\  const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5, warp_m = warp % Head::warps_m, warp_n = warp / Head::warps_m;
    \\  // A suppressed feature has one owning accumulator row per thread group.
    \\  // Each thread owns frag_m * 2 rows of the tile; mark the suppressed ones
    \\  // in a bit set and test it in the admission pass, so the accumulators
    \\  // are never rewritten (the 128-row tile keeps them in registers).
    \\  static_assert(Head::frag_m * 2 <= 32, "suppression bit set holds a thread's rows");
    \\  unsigned suppressed = 0;
    \\  for (unsigned s = 0; s < suppress_count; ++s) {
    \\    const unsigned id = suppress[s];
    \\    if (id < m0 || id >= m0 + 256) continue;
    \\    const unsigned local = id - m0, within = local % (Head::frag_m * 16);
    \\    if (local / (Head::frag_m * 16) != warp_m || (within & 7u) != (lane >> 2)) continue;
    \\    suppressed |= 1u << (within >> 3);
    \\  }
    \\  constexpr unsigned per_n = Head::frag_n * 2;
    \\  float best[per_n];
    \\  unsigned best_i[per_n];
    \\#pragma unroll
    \\  for (unsigned j = 0; j < per_n; ++j) {
    \\    best[j] = -INFINITY;
    \\    best_i[j] = 0xffffffffu;
    \\  }
    \\  // Only the warps owning a suppressed row test the set (a warp-uniform
    \\  // branch): the rest, and every launch without suppressed ids, admit
    \\  // without it.
    \\  const auto admit = [&](auto checked) {
    \\#pragma unroll
    \\    for (unsigned i = 0; i < Head::frag_m; ++i)
    \\#pragma unroll
    \\      for (unsigned j = 0; j < Head::frag_n; ++j)
    \\#pragma unroll
    \\        for (unsigned e = 0; e < 4; ++e) {
    \\          const unsigned m = m0 + warp_m * (Head::frag_m * 16) + i * 16 + (lane >> 2) + (e >> 1) * 8;
    \\          const float v = tile.acc[i][j][e];
    \\          bool ok = m < N && v == v && v >= lowest;
    \\          if (decltype(checked)::value) ok = ok && !((suppressed >> (i * 2 + (e >> 1))) & 1u);
    \\          const unsigned slot = j * 2 + (e & 1u);
    \\          if (ok && better(v, m, best[slot], best_i[slot])) {
    \\            best[slot] = v;
    \\            best_i[slot] = m;
    \\          }
    \\        }
    \\  };
    \\  // suppress_count is a launch argument: launches without suppressed ids
    \\  // skip the warp vote and admit unchecked.
    \\  if (suppress_count != 0 && __any_sync(0xffffffffu, suppressed != 0)) admit(Checked<true>{});
    \\  else admit(Checked<false>{});
    \\  // Lanes sharing an input column differ in their upper three lane bits.
    \\#pragma unroll
    \\  for (unsigned j = 0; j < per_n; ++j)
    \\#pragma unroll
    \\    for (unsigned d = 4; d < 32; d <<= 1) {
    \\      const float v = __shfl_xor_sync(0xffffffffu, best[j], d);
    \\      const unsigned i = __shfl_xor_sync(0xffffffffu, best_i[j], d);
    \\      if (better(v, i, best[j], best_i[j])) {
    \\        best[j] = v;
    \\        best_i[j] = i;
    \\      }
    \\    }
    \\  float *values = reinterpret_cast<float *>(shared);
    \\  unsigned *ids = reinterpret_cast<unsigned *>(values + Head::warps_m * Head::warps_n * Head::frag_n * 8);
    \\  if (lane < 4) {
    \\#pragma unroll
    \\    for (unsigned j = 0; j < per_n; ++j) {
    \\      const unsigned column = warp_n * (Head::frag_n * 8) + (j >> 1) * 8 + lane * 2 + (j & 1u);
    \\      values[warp_m * (Head::warps_n * Head::frag_n * 8) + column] = best[j];
    \\      ids[warp_m * (Head::warps_n * Head::frag_n * 8) + column] = best_i[j];
    \\    }
    \\  }
    \\  __syncthreads();
    \\  constexpr unsigned columns = Head::warps_n * Head::frag_n * 8;
    \\  for (unsigned n = threadIdx.x; n < columns; n += Head::threads) {
    \\    if (n >= rows) continue;
    \\    float v = values[n];
    \\    unsigned i = ids[n];
    \\    for (unsigned g = 1; g < Head::warps_m; ++g) {
    \\      const float o = values[g * columns + n];
    \\      const unsigned oi = ids[g * columns + n];
    \\      if (better(o, oi, v, i)) {
    \\        v = o;
    \\        i = oi;
    \\      }
    \\    }
    \\    partial[n * tiles + blockIdx.x] = v;
    \\    indices[n * tiles + blockIdx.x] = i;
    \\  }
    \\}
    \\
    \\} // namespace bf16_weight_rows
    \\
    \\// native-program:entry antfly_bf16_weight_rows_top1_partial_f32_m256n16
    \\extern "C" __global__ __launch_bounds__(256) void antfly_bf16_weight_rows_top1_partial_f32_m256n16(
    \\    const float *x, const unsigned short *w, float *partial, unsigned *indices, const unsigned *suppress, unsigned rows, unsigned suppress_count, unsigned K, unsigned N) {
    \\  bf16_weight_rows::top1_partial<bf16_weight_rows::Tile<256, 16, 32, 16, 3, true>>(x, w, partial, indices, suppress, rows, suppress_count, K, N);
    \\}
    \\// native-program:entry antfly_bf16_weight_rows_top1_partial_f32_m256n32
    \\extern "C" __global__ __launch_bounds__(256) void antfly_bf16_weight_rows_top1_partial_f32_m256n32(
    \\    const float *x, const unsigned short *w, float *partial, unsigned *indices, const unsigned *suppress, unsigned rows, unsigned suppress_count, unsigned K, unsigned N) {
    \\  bf16_weight_rows::top1_partial<bf16_weight_rows::Tile<256, 32, 32, 32, 3, true>>(x, w, partial, indices, suppress, rows, suppress_count, K, N);
    \\}
    \\// native-program:entry antfly_bf16_weight_rows_round_inputs_f32_bf16
    \\// F32 rows rounded to BF16 (nearest even) once, for the BF16-input tiles:
    \\// the same values the F32-input tiles round in their loads. count % 8 == 0.
    \\extern "C" __global__ __launch_bounds__(256) void antfly_bf16_weight_rows_round_inputs_f32_bf16(unsigned short *out, const float *x, unsigned count) {
    \\  const unsigned i = (blockIdx.x * 256 + threadIdx.x) * 8;
    \\  if (i >= count) return;
    \\  using bf16_weight_rows::bf16_bits;
    \\  // F32 inputs need only 4-byte alignment; the BF16 copy is 16-byte aligned.
    \\  unsigned packed[4];
    \\#pragma unroll
    \\  for (unsigned j = 0; j < 4; ++j) packed[j] = bf16_bits(x[i + 2 * j]) | unsigned(bf16_bits(x[i + 2 * j + 1])) << 16;
    \\  *reinterpret_cast<uint4 *>(out + i) = make_uint4(packed[0], packed[1], packed[2], packed[3]);
    \\}
    \\// native-program:entry antfly_bf16_weight_rows_top1_partial_bf16_m256n64
    \\// Inputs already rounded to BF16: both operands stream through cp.async.
    \\extern "C" __global__ __launch_bounds__(256) void antfly_bf16_weight_rows_top1_partial_bf16_m256n64(
    \\    const unsigned short *x, const unsigned short *w, float *partial, unsigned *indices, const unsigned *suppress, unsigned rows, unsigned suppress_count, unsigned K, unsigned N) {
    \\  bf16_weight_rows::top1_partial<bf16_weight_rows::Tile<256, 64, 32, 64, 3, false>>(x, w, partial, indices, suppress, rows, suppress_count, K, N);
    \\}
    \\// native-program:entry antfly_bf16_weight_rows_top1_partial_bf16_m256n128
    \\extern "C" __global__ __launch_bounds__(256) void antfly_bf16_weight_rows_top1_partial_bf16_m256n128(
    \\    const unsigned short *x, const unsigned short *w, float *partial, unsigned *indices, const unsigned *suppress, unsigned rows, unsigned suppress_count, unsigned K, unsigned N) {
    \\  bf16_weight_rows::top1_partial<bf16_weight_rows::Tile<256, 128, 64, 64, 2, false>>(x, w, partial, indices, suppress, rows, suppress_count, K, N);
    \\}
    \\// native-program:entry antfly_top1_partials_finish
    \\// One block per input row: the largest partial, lowest index among equals;
    \\// index 0 when no admitted value exceeds -FLT_MAX.
    \\extern "C" __global__ __launch_bounds__(256) void antfly_top1_partials_finish(const float *partial, const unsigned *indices, unsigned *output, unsigned tiles) {
    \\  const unsigned row = blockIdx.x;
    \\  float v = -INFINITY;
    \\  unsigned id = 0xffffffffu;
    \\  for (unsigned t = threadIdx.x; t < tiles; t += 256) {
    \\    const float o = partial[row * tiles + t];
    \\    const unsigned oi = indices[row * tiles + t];
    \\    if (bf16_weight_rows::better(o, oi, v, id)) {
    \\      v = o;
    \\      id = oi;
    \\    }
    \\  }
    \\  for (unsigned d = 16; d; d >>= 1) {
    \\    const float o = __shfl_xor_sync(0xffffffffu, v, d);
    \\    const unsigned oi = __shfl_xor_sync(0xffffffffu, id, d);
    \\    if (bf16_weight_rows::better(o, oi, v, id)) {
    \\      v = o;
    \\      id = oi;
    \\    }
    \\  }
    \\  __shared__ float values[8];
    \\  __shared__ unsigned ids[8];
    \\  if ((threadIdx.x & 31u) == 0) {
    \\    values[threadIdx.x >> 5] = v;
    \\    ids[threadIdx.x >> 5] = id;
    \\  }
    \\  __syncthreads();
    \\  if (threadIdx.x == 0) {
    \\    for (unsigned w = 1; w < 8; ++w)
    \\      if (bf16_weight_rows::better(values[w], ids[w], v, id)) {
    \\        v = values[w];
    \\        id = ids[w];
    \\      }
    \\    output[row] = v > bf16_weight_rows::lowest ? id : 0u;
    \\  }
    \\}
    \\
    \\
;
