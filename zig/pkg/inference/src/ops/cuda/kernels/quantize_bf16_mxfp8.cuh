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

#include <stdint.h>
#include "block_scaled_formats.cuh"

namespace antfly_mxfp8 {

__device__ inline float e8m0(uint32_t exponent) { return antfly_decode_e8m0(exponent); }

__device__ inline unsigned block_exponent(float maximum) {
    const float raw = maximum * (1.0f / 448.0f);
    const unsigned rounded = ((__float_as_uint(raw) + 0x007fffffu) & 0x7f800000u) >> 23;
    return raw <= 0x1p-127f ? 0u : min(rounded, 254u);
}

__device__ inline float inverse_scale(unsigned exponent) {
    return exponent == 0u ? 0x1p127f : __frcp_rn(e8m0(exponent));
}

} // namespace antfly_mxfp8
