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

// native-program:entry antfly_categorical_entropy_bf16_rows_256
// The final-logit softcap over a logit rounded to BF16, in the operation
// order of the BF16-logit softcap entry (`antfly_softcap_bf16_logits_f32`,
// an `--fmad=false` image: tanhf's expansion with its fused multiply-adds
// and separate roundings elsewhere), so a capped logit is that entry's bits.
__device__ __forceinline__ float antfly_softcap_bf16_logit_f32(float raw, float cap) {
    const float x = __bfloat162float(__float2bfloat16_rn(raw));
    const float u = __fdiv_rn(x, cap);
    const float a = fabsf(u);
    float e, r;
    asm("ex2.approx.ftz.f32 %0, %1;" : "=f"(e) : "f"(__fmul_rn(a, __int_as_float(0x4038AA3B))));
    asm("rcp.approx.ftz.f32 %0, %1;" : "=f"(r) : "f"(__fadd_rn(e, 1.0f)));
    const float wide = copysignf(a >= __int_as_float(0x41102CB4) ? 1.0f : __fmaf_rn(r, -2.0f, 1.0f), u);
    const float u2 = __fmul_rn(u, u);
    float p = __fmaf_rn(__int_as_float(0x3C80F082), u2, __int_as_float(0xBD563CAE));
    p = __fmaf_rn(p, u2, __int_as_float(0x3E085941));
    p = __fmaf_rn(p, u2, __int_as_float(0xBEAAA9ED));
    p = __fmaf_rn(p, u2, 0.0f);
    const float narrow = __fmaf_rn(p, u, u);
    return __fmul_rn(a >= __int_as_float(0x3F19999A) ? wide : narrow, cap);
}

// `cap` > 0: the logits are uncapped and each is capped as it is read
// (the softcap pass folded in); 0: the logits arrive capped.
extern "C" __global__ void antfly_categorical_entropy_bf16_rows_256(
    const float *logits, unsigned short *conditioning, const float *uniforms,
    unsigned *results, unsigned width, float temperature, float cap) {
    constexpr unsigned bins = 256, warp_size = 32, warps = 8;
    __shared__ double masses[bins], moments[bins];
    __shared__ float peaks[warps];
    __shared__ unsigned indices[warps], invalid, selected_bin;
    __shared__ double target;
    unsigned tid = threadIdx.x, warp = tid / warp_size, lane = tid % warp_size;
    size_t base = (size_t)blockIdx.x * width;
    auto logit = [&](size_t j) { const float raw = logits[base + j]; return cap > 0.0f ? antfly_softcap_bf16_logit_f32(raw, cap) : raw; };
    unsigned *result = results + (size_t)blockIdx.x * 3;
    if (!tid) invalid = 0;
    __syncthreads();
    float peak = -__int_as_float(0x7f800000);
    unsigned best = ~0u;
    for (size_t j = tid; j < width; j += bins) {
        float v = __fdiv_rn(logit(j), temperature);
        if (!isfinite(v)) atomicOr(&invalid, 1u);
        unsigned bits = __float_as_uint(v);
        // The BF16 rounding of the scaled logit, as BF16 storage (the same
        // value the F32 rows held with their low half cleared).
        conditioning[base+j] = (unsigned short)((bits + 0x7fff + ((bits>>16)&1)) >> 16);
        if (v > peak) { peak = v; best = (unsigned)j; }
    }
    for (unsigned d = warp_size/2; d; d /= 2) {
        float v = __shfl_down_sync(~0u, peak, d);
        unsigned i = __shfl_down_sync(~0u, best, d);
        if (v > peak || (v == peak && i < best)) { peak = v; best = i; }
    }
    if (!lane) { peaks[warp] = peak; indices[warp] = best; }
    __syncthreads();
    if (invalid) { if (!tid) { result[0] = ~0u; result[1] = ~0u; result[2] = 0; } return; }
    if (!tid) {
        for (unsigned w = 1; w < warps; ++w)
            if (peaks[w] > peak || (peaks[w] == peak && indices[w] < best)) { peak = peaks[w]; best = indices[w]; }
        peaks[0] = peak; result[0] = best;
    }
    __syncthreads();
    peak = peaks[0];
    const unsigned span = 1 + (width-1) / bins;
    // Each warp reads one contiguous vocabulary interval. The final scan
    // visits intervals in token order and uses the original uniform draw.
    for (unsigned bin = warp; bin < bins; bin += warps) {
        size_t a = (size_t)bin * span, end = min((size_t)width, a + span);
        double sum = 0, moment = 0;
        for (size_t j = a + lane; j < end; j += warp_size) {
            float delta = __fsub_rn(__fdiv_rn(logit(j), temperature), peak);
            float weight = expf(delta);
            sum += weight;
            if (weight > 0) moment += (double)weight * delta;
        }
        for (unsigned d = warp_size/2; d; d /= 2) {
            sum += __shfl_down_sync(~0u, sum, d);
            moment += __shfl_down_sync(~0u, moment, d);
        }
        if (!lane) { masses[bin] = sum; moments[bin] = moment; }
    }
    __syncthreads();
    if (!tid) {
        double total = 0, weighted = 0;
        for (unsigned b = 0; b < bins; ++b) {
            double partial = masses[b]; masses[b] = total; total += partial; weighted += moments[b];
        }
        target = total * uniforms[blockIdx.x];
        unsigned bin = 0; while (bin + 1 < bins && masses[bin+1] <= target) ++bin;
        selected_bin = bin;
        result[1] = ~0u; result[2] = __float_as_uint((float)(log(total)-weighted/total));
    }
    __syncthreads();
    if (!tid) {
        size_t a = (size_t)selected_bin * span, end = min((size_t)width, a + span);
        double cumulative = masses[selected_bin];
        for (size_t j = a; j < end; ++j) {
            float delta = __fsub_rn(__fdiv_rn(logit(j),temperature),peak);
            cumulative += expf(delta);
            if (cumulative > target) { result[1] = (unsigned)j; break; }
        }
    }
}
