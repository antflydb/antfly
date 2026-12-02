// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once

__device__ __forceinline__ unsigned antfly_relative_gqa_begin(unsigned prefix, unsigned window) {
    return window != 0 && prefix > window ? prefix - window : 0u;
}

__device__ __forceinline__ float antfly_relative_gqa_score(
    float dot, float scale, const __nv_bfloat16* relative, unsigned extent, unsigned distance
) {
    const float bias = distance < extent ? __bfloat162float(relative[distance]) : 0.0f;
    return dot * scale + bias;
}
