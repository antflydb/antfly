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

//! Element-wise precision boundaries for CUDA (`precision_boundary_f32`):
//! the optional F32 clamp (alone or before F16/BF16 narrowing), exact
//! F16/BF16 widening, a shared non-finite F16 flag, the split of F32 into non-overlapping BF16 terms toward zero or into
//! nearest-even F16/BF16 planes, and the F32 completion of a split projection
//! that repairs non-finite outputs from the original inputs (warp-shared F32
//! dots, repeated in F64 only when the F32 partials overflow). These replace
//! the hand-written `scalar_clamp.ptx` with identical outputs.
//!
//! Tile codegen writes this source to
//! `pkg/inference/src/ops/cuda/prototypes/precision_boundary_f32.cu`;
//! `scripts/regen_cuda_standalone.py` builds `precision_boundary_f32.ptx`
//! (CUDA 13.0, compute_75).

pub const cuda_source =
    \\#include <cuda_fp16.h>
    \\#include <math.h>
    \\#include <stdint.h>
    \\
    \\// Element-wise precision boundaries used around narrowed projections: an
    \\// optional F32 clamp, exact widening of stored 16-bit values, a shared
    \\// non-finite F16 flag, splitting F32 into non-overlapping BF16/F16 terms, and
    \\// the F32 completion of a split projection that repairs non-finite outputs
    \\// from the original inputs. Every rounding point is an explicit intrinsic.
    \\
    \\namespace precision_boundary {
    \\
    \\__device__ __forceinline__ unsigned index() { return blockIdx.x * blockDim.x + threadIdx.x; }
    \\__device__ __forceinline__ float bf16_bits_value(unsigned short bits) { return __uint_as_float(unsigned(bits) << 16); }
    \\__device__ __forceinline__ float widen(unsigned short bits, bool bf16) {
    \\  return bf16 ? bf16_bits_value(bits) : __half2float(__ushort_as_half(bits));
    \\}
    \\
    \\} // namespace precision_boundary
    \\
    \\// native-program:entry antfly_clamp_f32
    \\// Bit 0 of `bounds` enables the lower bound, bit 1 the upper; NaN bounds and
    \\// inputs follow max/min (a NaN operand yields the other).
    \\extern "C" __global__ void antfly_clamp_f32(const float *input, float *output, unsigned count, float lower, float upper, unsigned bounds) {
    \\  const unsigned i = precision_boundary::index();
    \\  if (i >= count) return;
    \\  float value = input[i];
    \\  if (bounds & 1u) value = fmaxf(value, lower);
    \\  if (bounds & 2u) value = fminf(value, upper);
    \\  output[i] = value;
    \\}
    \\
    \\// native-program:entry antfly_clamp_narrow_f16
    \\// `antfly_clamp_f32` then the F16 narrowing of `antfly_f32_to_f16`
    \\// (round to nearest even) in one pass: a clipped projection's input
    \\// published straight into the GEMM's F16 activation plane.
    \\extern "C" __global__ void antfly_clamp_narrow_f16(const float *input, unsigned short *output, unsigned count, float lower, float upper, unsigned bounds) {
    \\  const unsigned i = precision_boundary::index();
    \\  if (i >= count) return;
    \\  float value = input[i];
    \\  if (bounds & 1u) value = fmaxf(value, lower);
    \\  if (bounds & 2u) value = fminf(value, upper);
    \\  output[i] = __half_as_ushort(__float2half_rn(value));
    \\}
    \\
    \\// native-program:entry antfly_clamp_narrow_bf16
    \\// `antfly_clamp_f32` then the BF16 narrowing of `antfly_f32_to_bf16` (the
    \\// same round-to-nearest-even on the bits, NaN included) in one pass: a
    \\// clipped projection's input published straight into the GEMM's BF16
    \\// activation plane.
    \\extern "C" __global__ void antfly_clamp_narrow_bf16(const float *input, unsigned short *output, unsigned count, float lower, float upper, unsigned bounds) {
    \\  const unsigned i = precision_boundary::index();
    \\  if (i >= count) return;
    \\  float value = input[i];
    \\  if (bounds & 1u) value = fmaxf(value, lower);
    \\  if (bounds & 2u) value = fminf(value, upper);
    \\  const unsigned bits = __float_as_uint(value);
    \\  output[i] = (unsigned short)((bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16);
    \\}
    \\
    \\// native-program:entry antfly_widen_16bit_f32
    \\// Exact widening of stored F16 or BF16 values.
    \\extern "C" __global__ void antfly_widen_16bit_f32(const unsigned short *input, float *output, unsigned count, unsigned bf16) {
    \\  const unsigned i = precision_boundary::index();
    \\  if (i >= count) return;
    \\  output[i] = precision_boundary::widen(input[i], bf16 != 0);
    \\}
    \\
    \\// native-program:entry antfly_mark_nonfinite_f16
    \\// Accumulate a shared flag across disjoint compact weights: exponent 31 is
    \\// both infinity and NaN in binary16.
    \\extern "C" __global__ void antfly_mark_nonfinite_f16(const unsigned short *input, unsigned *status, unsigned count) {
    \\  const unsigned i = precision_boundary::index();
    \\  if (i >= count) return;
    \\  if ((input[i] & 0x7c00u) == 0x7c00u) atomicOr(status, 1u);
    \\}
    \\
    \\// native-program:entry antfly_split_bf16_terms_toward_zero
    \\// Split F32 into non-overlapping BF16 terms truncated toward zero. Finite
    \\// terms cannot overflow, even at FLT_MAX; a NaN input publishes a quiet NaN
    \\// head and zero below it. The optional third term carries the tail.
    \\extern "C" __global__ void antfly_split_bf16_terms_toward_zero(const float *input, unsigned short *high, unsigned short *low, unsigned short *tail, unsigned count) {
    \\  const unsigned i = precision_boundary::index();
    \\  if (i >= count) return;
    \\  float value = input[i];
    \\  unsigned bits = __float_as_uint(value);
    \\  high[i] = isnan(value) ? 0x7fc0u : (unsigned short)(bits >> 16);
    \\  const float head = __uint_as_float(bits & 0xffff0000u);
    \\  value = __fsub_rn(value, head);
    \\  if (!isfinite(head)) value = 0.f;
    \\  bits = __float_as_uint(value);
    \\  low[i] = (unsigned short)(bits >> 16);
    \\  if (tail == nullptr) return;
    \\  value = __fsub_rn(value, __uint_as_float(bits & 0xffff0000u));
    \\  tail[i] = (unsigned short)(__float_as_uint(value) >> 16);
    \\}
    \\
    \\// native-program:entry antfly_split_rounded_terms
    \\// Split F32 into up to three F16 or BF16 planes, each the nearest-even
    \\// rounding of what the planes before it leave, without F32 residual planes.
    \\// A plane pointer of zero ends the split.
    \\extern "C" __global__ void antfly_split_rounded_terms(const float *input, unsigned short *high, unsigned short *low, unsigned short *tail, unsigned count, unsigned bf16) {
    \\  const unsigned i = precision_boundary::index();
    \\  if (i >= count) return;
    \\  float value = input[i];
    \\  unsigned short *planes[3] = {high, low, tail};
    \\  for (unsigned plane = 0; plane < 3; ++plane) {
    \\    unsigned short part;
    \\    float rounded;
    \\    if (bf16) {
    \\      const unsigned bits = __float_as_uint(value);
    \\      unsigned r = (bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16;
    \\      if (isnan(value)) r = 0x7fc0u;
    \\      part = (unsigned short)r;
    \\      rounded = __uint_as_float(r << 16);
    \\    } else {
    \\      const __half h = __float2half_rn(value);
    \\      part = __half_as_ushort(h);
    \\      rounded = __half2float(h);
    \\    }
    \\    planes[plane][i] = part;
    \\    if (plane == 2 || planes[plane + 1] == nullptr) return;
    \\    value = __fsub_rn(value, rounded);
    \\  }
    \\}
    \\
    \\namespace precision_boundary {
    \\
    \\// One lane's partial of `x . w` over K, F32 or (wide) F64 FMAs.
    \\__device__ __forceinline__ void dot_terms(const float *x, const unsigned short *w, unsigned inner, unsigned lane, bool bf16, bool wide, float &sum, double &acc) {
    \\  sum = 0.f;
    \\  acc = 0.0;
    \\  const bool vector = (((uintptr_t)x | (uintptr_t)w) & 15u) == 0 && !wide && (inner & 127u) == 0;
    \\  if (vector) {
    \\    // Four adjacent coefficients per lane amortize address calculation.
    \\    for (unsigned k = lane * 4; k < inner; k += 128) {
    \\      const float4 v = *reinterpret_cast<const float4 *>(x + k);
    \\      const uint2 packed = *reinterpret_cast<const uint2 *>(w + k);
    \\      sum = __fmaf_rn(v.x, widen((unsigned short)(packed.x & 0xffffu), bf16), sum);
    \\      sum = __fmaf_rn(v.y, widen((unsigned short)(packed.x >> 16), bf16), sum);
    \\      sum = __fmaf_rn(v.z, widen((unsigned short)(packed.y & 0xffffu), bf16), sum);
    \\      sum = __fmaf_rn(v.w, widen((unsigned short)(packed.y >> 16), bf16), sum);
    \\    }
    \\    return;
    \\  }
    \\  for (unsigned k = lane; k < inner; k += 32) {
    \\    const float a = x[k], b = widen(w[k], bf16);
    \\    if (wide) acc = __fma_rn((double)a, (double)b, acc);
    \\    else sum = __fmaf_rn(a, b, sum);
    \\    if (inner - k <= 32) break;
    \\  }
    \\}
    \\
    \\} // namespace precision_boundary
    \\
    \\// native-program:entry antfly_finish_projection_repair_nonfinite
    \\// Complete a split projection's F32 sum (output += correction when present).
    \\// A non-finite result can come from a narrowed activation even when the F32
    \\// dot is finite: only those outputs reread the original F32 inputs and 16-bit
    \\// weights, repeating in F64 only if the F32 partial sums overflow. Below 128
    \\// inputs a lane repairs its own output serially; above, the warp shares each
    \\// repair, lowest lane first.
    \\extern "C" __global__ void antfly_finish_projection_repair_nonfinite(float *output, const float *correction, const float *input, const unsigned short *weights, unsigned count, unsigned inputs, unsigned outputs, unsigned bf16) {
    \\  const unsigned i = precision_boundary::index(), lane = threadIdx.x & 31u;
    \\  const bool active = i < count;
    \\  float sum = 0.f;
    \\  if (active) sum = output[i];
    \\  if (correction != nullptr && active) {
    \\    sum = __fadd_rn(sum, correction[i]);
    \\    output[i] = sum;
    \\  }
    \\  const bool repair = active && !isfinite(sum);
    \\  const bool is_bf = bf16 != 0;
    \\  if (inputs < 128) {
    \\    if (!repair) return;
    \\    const unsigned row = i / outputs, col = i % outputs;
    \\    const float *x = input + (size_t)row * inputs;
    \\    const unsigned short *w = weights + (size_t)col * inputs;
    \\    float value = 0.f;
    \\    for (unsigned k = 0; k < inputs; ++k) value = __fmaf_rn(x[k], precision_boundary::widen(w[k], is_bf), value);
    \\    if (!isfinite(value)) {
    \\      double acc = 0.0;
    \\      for (unsigned k = 0; k < inputs; ++k) acc = __fma_rn((double)x[k], (double)precision_boundary::widen(w[k], is_bf), acc);
    \\      value = __double2float_rn(acc);
    \\    }
    \\    output[i] = value;
    \\    return;
    \\  }
    \\  unsigned mask = __ballot_sync(0xffffffffu, repair);
    \\  while (mask != 0) {
    \\    const unsigned slot = __ffs(mask) - 1, id = i - lane + slot;
    \\    const unsigned row = id / outputs, col = id % outputs;
    \\    const float *x = input + (size_t)row * inputs;
    \\    const unsigned short *w = weights + (size_t)col * inputs;
    \\    float value;
    \\    double acc;
    \\    precision_boundary::dot_terms(x, w, inputs, lane, is_bf, false, value, acc);
    \\    for (unsigned d = 16; d; d >>= 1) value = __fadd_rn(value, __shfl_xor_sync(0xffffffffu, value, d));
    \\    if (!__all_sync(0xffffffffu, isfinite(value))) {
    \\      precision_boundary::dot_terms(x, w, inputs, lane, is_bf, true, value, acc);
    \\      for (unsigned d = 16; d; d >>= 1) acc = __dadd_rn(acc, __shfl_xor_sync(0xffffffffu, acc, d));
    \\      value = __double2float_rn(acc);
    \\    }
    \\    if (lane == 0) output[id] = value;
    \\    mask &= mask - 1;
    \\  }
    \\}
    \\
;
