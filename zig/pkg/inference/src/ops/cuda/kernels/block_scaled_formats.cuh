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

#pragma once

// E2M1 as an exact float.
__device__ __forceinline__ float antfly_decode_e2m1(unsigned code) {
    constexpr float magnitude[8] = {0.0f, 0.5f, 1.0f, 1.5f, 2.0f, 3.0f, 4.0f, 6.0f};
    const float value = magnitude[code & 7u];
    return (code & 8u) == 0 ? value : -value;
}

// E2M1 doubled, as an exact integer, for integer block dot products.
__device__ __forceinline__ int antfly_decode_e2m1_twice(unsigned code) {
    const unsigned mag = code & 7u;
    const int value = mag < 4u ? (int)mag : (2 + (int)(mag & 1u)) << ((mag >> 1) - 1);
    return code & 8u ? -value : value;
}

__device__ __forceinline__ float antfly_decode_e4m3(unsigned code) {
    const unsigned mag = code & 127u;
    const unsigned exp = mag >> 3;
    const unsigned fraction = mag & 7u;
    if (mag == 127u) return __uint_as_float(0x7fc00000u);
    const float value = exp == 0u
        ? (float)fraction * (1.0f / 512.0f)
        : __uint_as_float(((exp + 120u) << 23) | (fraction << 20));
    return code & 128u ? -value : value;
}

__device__ __forceinline__ float antfly_decode_e8m0(unsigned exponent) {
    if (exponent == 255u) return __uint_as_float(0x7fc00000u);
    return __uint_as_float(exponent == 0u ? 0x00400000u : exponent << 23);
}
__device__ __forceinline__ float antfly_sigmoid(float x) {
    float result;
    asm("{ .reg .f32 t; mul.rn.f32 t, %1, 0fBFB8AA3B; "
        "ex2.approx.ftz.f32 t, t; add.rn.f32 t, t, 0f3F800000; "
        "rcp.approx.ftz.f32 %0, t; }" : "=f"(result) : "f"(x));
    return result;
}

__device__ __forceinline__ float antfly_softcap(float x, float cap) {
    const float scaled = __fdiv_rn(x, cap);
    float value;
    asm("tanh.approx.f32 %0, %1;" : "=f"(value) : "f"(scaled));
    return cap * value;
}
__device__ __forceinline__ float antfly_capped_swiglu(float gate, float up, float gate_cap, float up_cap) {
    return (antfly_softcap(gate, gate_cap) * antfly_sigmoid(gate)) * antfly_softcap(up, up_cap);
}
