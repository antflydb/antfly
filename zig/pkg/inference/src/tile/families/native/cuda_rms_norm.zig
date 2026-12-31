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

//! Qualified native program instances and specialization exports.

const program = @import("../../native_program.zig");
const norm = @import("antfly_tile").native_normalization;
fn rms(comptime e: norm.RmsExport) []const u8 {
    return norm.cudaRms(e, "antfly_rms_norm_impl") ++ "\n";
}
pub const source_0 = program.join(&.{
    rms(.{ .name = "antfly_rms_norm_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_PARAMS", .register_row = .{ .width = 2560 } }),
    rms(.{ .name = "antfly_rms_norm_f32_bf16", .params_macro = "ANTFLY_CUDA_RMS_NORM_F32_BF16_PARAMS", .bf16 = true }),
    rms(.{ .name = "antfly_rms_norm_add_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_ADD_PARAMS", .residual = true, .register_row = .{ .width = 2560 } }),
    rms(.{ .name = "antfly_rms_norm_add_f32_bf16", .params_macro = "ANTFLY_CUDA_RMS_NORM_ADD_F32_BF16_PARAMS", .residual = true, .bf16 = true }),
    rms(.{ .name = "antfly_rms_norm_add_mul_scalar_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_ADD_MUL_SCALAR_PARAMS", .residual = true, .scale = .before_residual }),
    rms(.{ .name = "antfly_rms_norm_add_output_scale_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_ADD_MUL_SCALAR_PARAMS", .residual = true, .scale = .output, .register_row = .{ .width = 2560 } }),
    rms(.{ .name = "antfly_rms_norm_bare_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_BARE_PARAMS", .weighted = false }),
    \\
    \\#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
    \\extern "C" __global__ void antfly_rms_norm_f32_register_2816(ANTFLY_CUDA_RMS_NORM_PARAMS) {
    \\    antfly_rms_register_2816_f32<0>(dst, input, weight, nullptr, nullptr, eps);
    \\}
    \\extern "C" __global__ void antfly_rms_norm_add_f32_register_2816(ANTFLY_CUDA_RMS_NORM_ADD_PARAMS) {
    \\    antfly_rms_register_2816_f32<1>(dst, input, weight, residual, nullptr, eps);
    \\}
    \\#endif
    \\
    ,
});

pub const source_1 =
    \\extern "C" __global__ void antfly_gemma4_a4b_rms_norm_triple_f32(ANTFLY_CUDA_GEMMA4_A4B_RMS_NORM_TRIPLE_PARAMS) {
    \\    const unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    const unsigned int tid = threadIdx.x;
    \\    const unsigned int base = row * dim;
    \\    __shared__ float partial[256];
    \\    const float scale = antfly_row_rms_tree_inverse(dim, eps, partial,
    \\        [&](unsigned i) { return input[base + i]; });
    \\
    \\    for (unsigned int i = tid; i < dim; i += blockDim.x) {
    \\        const unsigned int idx = base + i;
    \\        const float normalized = input[idx] * scale;
    \\        first[idx] = normalized * first_weight[i];
    \\        second[idx] = normalized * second_weight[i];
    \\        third[idx] = normalized * third_weight[i];
    \\    }
    \\}
    \\
    \\#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
    \\__device__ __forceinline__ float antfly_register_row_rms_inverse_2816(
    \\    float partial_sum, float* partial, float eps) {
    \\    const float sum = antfly_rms_sum_tree_256_f32(partial_sum, partial);
    \\    float mean;
    \\    asm volatile("div.rn.f32 %0, %1, %2;" : "=f"(mean) : "f"(sum), "f"(2816.0f));
    \\    return rsqrtf(mean + eps);
    \\}
    \\
    \\extern "C" __global__ void antfly_rms_norm_triple_f32_register_2816(ANTFLY_CUDA_GEMMA4_A4B_RMS_NORM_TRIPLE_PARAMS) {
    \\    __shared__ float partial[256];
    \\    float x[11], w0[11], w1[11], w2[11];
    \\    float sum = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 11; ++j) {
    \\        const unsigned i = threadIdx.x + 256 * j;
    \\        x[j] = input[i];
    \\        w0[j] = first_weight[i];
    \\        w1[j] = second_weight[i];
    \\        w2[j] = third_weight[i];
    \\        sum += x[j] * x[j];
    \\    }
    \\    const float scale = antfly_register_row_rms_inverse_2816(sum, partial, eps);
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 11; ++j) {
    \\        const unsigned i = threadIdx.x + 256 * j;
    \\        const float normalized = x[j] * scale;
    \\        first[i] = normalized * w0[j];
    \\        second[i] = normalized * w1[j];
    \\        third[i] = normalized * w2[j];
    \\    }
    \\}
    \\#endif
    \\
;

/// Contiguous row reductions for BF16 training. Each lane accumulates four
/// adjacent columns independently across the row, folds them left to right,
/// then exchanges partials in descending warp order. Preserve separate FP32
/// multiplies and adds in the standalone training image.
pub const training = struct {
    const plan = @import("../../cuda_standalone.zig").VectorRowNorm;
    const fmt = @import("std").fmt.comptimePrint;
    const f = @import("antfly_tile").fexpr;
    const dx = f.operand("dy").times(f.operand("inv")).plus(f.operand("twice").times(f.operand("dsq")));
    pub const source_0 = program.render(
        \\struct AntflyRowMoments {
        \\    float square[{{vec}}] = {}, dot[{{vec}}] = {};
        \\    __device__ void add(unsigned j, float x, float dy) {
        \\        square[j] += x * x;
        \\        dot[j] += dy * x;
        \\    }
        \\    __device__ static float sum(const float* partial) {
        \\        float value = partial[0];
        \\        #pragma unroll
        \\        for (unsigned j = 1; j < {{vec}}; ++j) value += partial[j];
        \\        return warp_sum(value);
        \\    }
        \\    __device__ float inverse(float factor, float eps) const {
        \\        return rsqrtf(sum(square) * factor + eps);
        \\    }
        \\    __device__ float square_grad(float inv, unsigned divisor) const {
        \\        return (-0.5f * sum(dot)) * (inv * inv * inv) / divisor;
        \\    }
        \\    __device__ static float grad(float x, float dy, float inv, float dsq) {
        \\        return {{gradient}};
        \\    }
        \\};
        \\
        \\// The SiLU quotient is evaluated in F32 even when the normalized
        \\// activation and weighted product are published separately in BF16.
        \\__device__ static float antfly_vec4_silu(float v) { return {{silu}}; }
        \\__device__ static float antfly_vec4_rms_dy(
        \\    const float* gate, unsigned i, float seed, float w) {
        \\    return gate ? bf16(bf16(seed * antfly_vec4_silu(gate[i])) * w) : seed * w;
        \\}
        \\
        \\template<class Input>
        \\__device__ __forceinline__ void antfly_rms_vec4(
        \\    const Input* input, const float* weight, const float* dy, float* out,
        \\    unsigned width, float eps, float offset, const float* gate, float* dgate) {
        \\    const unsigned row = blockIdx.x * width;
        \\    const unsigned first = threadIdx.x * {{vec}};
        \\    AntflyRowMoments moments;
        \\    for (unsigned base = first; base < width; base += {{dim}}) {
        \\        #pragma unroll
        \\        for (unsigned j = 0; j < {{vec}}; ++j) {
        \\            const unsigned i = base + j;
        \\            const float d = dy ? antfly_vec4_rms_dy(gate, row+i, dy[row+i], weight[i] + offset) : 0.0f;
        \\            moments.add(j, float(input[row+i]), d);
        \\        }
        \\    }
        \\    const float inv = moments.inverse(1.0f / width, eps);
        \\    const float dsq = dy ? moments.square_grad(inv, width) : 0.0f;
        \\    for (unsigned i = threadIdx.x; i < width; i += {{threads}}) {
        \\        const float x = input[row+i], w = weight[i] + offset;
        \\        const float weighted = gate ? bf16(bf16(x * inv) * w) : (x * inv) * w;
        \\        if (dy) {
        \\            const float d = antfly_vec4_rms_dy(gate, row+i, dy[row+i], w);
        \\            out[row+i] = bf16(moments.grad(x, d, inv, dsq));
        \\            if (gate) dgate[row+i] = bf16((dy[row+i] * weighted) * silu_grad(gate[row+i]));
        \\        } else out[row+i] = bf16(gate ? weighted * antfly_vec4_silu(gate[row+i]) : weighted);
        \\    }
        \\}
        \\
        \\extern "C" __global__ void {{rms}}(
        \\    const float* input, const float* weight, const float* dy, float* out,
        \\    unsigned width, float eps, float offset, const float* gate, float* dgate) {
        \\    antfly_rms_vec4(input, weight, dy, out, width, eps, offset, gate, dgate);
        \\}
        \\
        \\extern "C" __global__ void {{rms_packed}}(
        \\    const __nv_bfloat16* input, const float* weight, const float* dy, float* out,
        \\    unsigned width, float eps, float offset) {
        \\    antfly_rms_vec4(input, weight, dy, out, width, eps, offset, nullptr, nullptr);
        \\}
        \\
        \\// The recurrence consumes full fragments, including a zero-padded
        \\// suffix. Address a scalar in its warp-local accumulator layout.
        \\__device__ static unsigned antfly_delta_fragment(unsigned t,unsigned d) {
        \\    const unsigned tile=(t%64/16)*8+d/16, lane=(t%8)*4+d%8/2;
        \\    return tile*256+lane*8+(d%16/8)*4+(t%16/8)*2+d%2;
        \\}
        \\
        \\// The packed VJP produces its seed in matrix order and its gate
        \\// derivative directly in projection order. Keep all four lanes live.
        \\extern "C" __global__ void {{tile_norm}}(
        \\    const __nv_bfloat16* x, const float* w, const __nv_bfloat16* gate,
        \\    const __nv_bfloat16* dy, __nv_bfloat16* out, __nv_bfloat16* dz,
        \\    unsigned n, unsigned heads, float eps) {
        \\    const unsigned t=blockIdx.x/heads, h=blockIdx.x%heads, base=threadIdx.x*{{vec}};
        \\    const unsigned tile=(t/64*heads+h)*64*{{dim}};
        \\    const unsigned row=blockIdx.x*{{dim}};
        \\    AntflyRowMoments moments;
        \\    float input[{{vec}}], d[{{vec}}], z[{{vec}}], seed[{{vec}}];
        \\    #pragma unroll
        \\    for(unsigned j=0;j<{{vec}};j++) {
        \\        const unsigned c=base+j, i=row+c;
        \\        input[j]=x[tile+antfly_delta_fragment(t,c)];
        \\        z[j]=t<n?float(gate[i]):0;
        \\        seed[j]=dy && t<n?float(dy[i]):0;
        \\        d[j]=bf16(bf16(seed[j]*antfly_vec4_silu(z[j]))*w[c]);
        \\        moments.add(j,input[j],d[j]);
        \\    }
        \\    const float inv=moments.inverse(1.0f/{{dim}},eps);
        \\    const float dsq=dy?moments.square_grad(inv,{{dim}}):0;
        \\    #pragma unroll
        \\    for(unsigned j=0;j<{{vec}};j++){
        \\        const unsigned c=base+j,i=row+c;
        \\        const float weighted=bf16(bf16(input[j]*inv)*w[c]);
        \\        if(dy){
        \\            out[tile+antfly_delta_fragment(t,c)]=t<n?moments.grad(input[j],d[j],inv,dsq):0;
        \\            if(t<n) dz[i]=(seed[j]*weighted)*silu_grad(z[j]);
        \\        } else if(t<n) out[i]=weighted*antfly_vec4_silu(z[j]);
        \\    }
        \\}
        \\
        \\template<bool tiled,class Input, class Output, class Grad>
        \\__device__ void antfly_depthwise_l2(
        \\    const Input* x, const float* taps, Output* out, const Grad* grad, const Grad* dv,
        \\    unsigned kh, unsigned vh, unsigned copies, unsigned n) {
        \\    const unsigned heads = 2 * kh + vh, width = heads * {{dim}};
        \\    const unsigned head = blockIdx.x % heads, t = blockIdx.x / heads;
        \\    const unsigned channel = head * {{dim}} + threadIdx.x * {{vec}};
        \\    const unsigned start = t * width + channel;
        \\    const unsigned repeats = head < 2 * kh ? copies : 1;
        \\    const unsigned expanded = 2 * kh * copies + vh;
        \\    const unsigned first = head < 2 * kh ? head * copies : head + expanded - heads;
        \\    const unsigned base = (t * expanded + first) * {{dim}} + threadIdx.x * {{vec}};
        \\    const float scale = head < kh ? {{scale}} : 1.0f;
        \\    float conv[{{vec}}], z[{{vec}}], sum[{{vec}}] = {};
        \\    AntflyRowMoments moments;
        \\    #pragma unroll
        \\    for (unsigned j = 0; j < {{vec}}; ++j) {
        \\        conv[j] = tiled && t >= n ? 0.0f : bf16(antfly_causal_depthwise<true,false,false,false,4>(
        \\            x, taps, nullptr, t, channel+j, width, 4u, 0u));
        \\        z[j] = bf16(antfly_vec4_silu(conv[j]));
        \\        moments.add(j, z[j], 0.0f);
        \\    }
        \\    const float inv = head < 2 * kh ? moments.inverse(1.0f, 1e-6f) : 1.0f;
        \\    // Each repeated head has an independent normalization adjoint.
        \\    // Round each contribution before summing across the repeated axis.
        \\    for (unsigned r = 0; r < repeats; ++r) {
        \\        const unsigned row = base + r * {{dim}};
        \\        if (!grad) {
        \\            #pragma unroll
        \\            for (unsigned j = 0; j < {{vec}}; ++j) {
        \\                const unsigned index = tiled ?
        \\                    ((t/64*vh+(first+r)%vh)*3+(first+r)/vh)*64*{{dim}}+
        \\                    antfly_delta_fragment(t,threadIdx.x*{{vec}}+j) : row+j;
        \\                out[index] = (z[j] * inv) * scale;
        \\            }
        \\            continue;
        \\        }
        \\        float dz[{{vec}}];
        \\        #pragma unroll
        \\        for (unsigned j = 0; j < {{vec}}; ++j) {
        \\            if constexpr (tiled) {
        \\                const unsigned index = antfly_delta_fragment(t,threadIdx.x*{{vec}}+j);
        \\                const unsigned tile = t/64*vh+(first+r)%vh;
        \\                dz[j] = (head < 2*kh ? float(grad[(tile*2+(first+r)/vh)*64*{{dim}}+index])
        \\                                      : float(dv[tile*64*{{dim}}+index])) * scale;
        \\            } else dz[j] = grad[row+j] * scale;
        \\            moments.dot[j] = dz[j] * z[j];
        \\        }
        \\        const float dsq = head < 2 * kh ? moments.square_grad(inv, 1) : 0.0f;
        \\        #pragma unroll
        \\        for (unsigned j = 0; j < {{vec}}; ++j)
        \\            sum[j] += bf16(moments.grad(z[j], dz[j], inv, dsq));
        \\    }
        \\    if (grad) {
        \\        #pragma unroll
        \\        for (unsigned j = 0; j < {{vec}}; ++j)
        \\            out[start+j] = bf16(bf16(sum[j]) * silu_grad(conv[j]));
        \\    }
        \\}
        \\
        \\extern "C" __global__ void {{depthwise}}(
        \\    const float* x, const float* taps, float* out, const float* grad,
        \\    unsigned kh, unsigned vh, unsigned copies) {
        \\    antfly_depthwise_l2<false>(x,taps,out,grad,grad,kh,vh,copies,0);
        \\}
        \\extern "C" __global__ void {{tile_depthwise}}(
        \\    const __nv_bfloat16* x, const float* taps, __nv_bfloat16* out,
        \\    const __nv_bfloat16* grad, const __nv_bfloat16* dv, unsigned kh, unsigned vh, unsigned n) {
        \\    antfly_depthwise_l2<true>(x,taps,out,grad,dv,kh,vh,vh/kh,n);
        \\}
        \\
        \\template<class Storage>
        \\__device__ void antfly_depthwise4_input(const Storage* grad, const float* taps,
        \\        Storage* dx, int width, int n) {
        \\    const int i=blockIdx.x*blockDim.x+threadIdx.x;
        \\    if(i>=n) return;
        \\    float z=0;
        \\    #pragma unroll
        \\    for(int j=0;j<4 && i+j*width<n;j++) z+=float(grad[i+j*width])*taps[4*(i%width)+3-j];
        \\    dx[i]=z;
        \\}
        \\
        \\extern "C" __global__ void {{conv_wide}}(const float* grad, const float* taps,
        \\        float* dx, int width, int n) {
        \\    antfly_depthwise4_input(grad,taps,dx,width,n);
        \\}
        \\extern "C" __global__ void {{conv_packed}}(const __nv_bfloat16* grad, const float* taps,
        \\        __nv_bfloat16* dx, int width, int n) {
        \\    antfly_depthwise4_input(grad,taps,dx,width,n);
        \\}
        \\
    , .{
        .conv_wide = @import("../../cuda_standalone.zig").bidirectional_delta_training_entries.causal_depthwise4_f32_adjoint,
        .conv_packed = @import("../../cuda_standalone.zig").DeltaTensor.conv,
        .rms = plan.rms,
        .rms_packed = plan.rms_packed,
        .tile_norm = @import("../../cuda_standalone.zig").DeltaTensor.norm,
        .tile_depthwise = @import("../../cuda_standalone.zig").DeltaTensor.depthwise,
        .depthwise = plan.depthwise,
        .threads = fmt("{d}", .{plan.threads}),
        .vec = fmt("{d}", .{plan.elements}),
        .dim = fmt("{d}", .{plan.head_dim}),
        .scale = fmt("{d}f", .{1.0 / @sqrt(@as(f32, plan.head_dim))}),
        .gradient = dx.renderNative(.{}, .{ .dy = "dy", .inv = "inv", .twice = "(2.0f * x)", .dsq = "dsq" }, null),
        .silu = f.operand("x").siluOf().renderNative(.{ .exp = "expf" }, .{ .x = "v" }, null),
    });
};

/// Use the shared 128-lane Welford tree with the BF16 count grouping.
pub const affine_training = struct {
    pub const source_0 = @import("../../native_program.zig").render(
        \\#define ANTFLY_WELFORD_MOMENTS_ONLY
        \\#include "../kernels/training_welford_layer_norm.cuh"
        \\#undef ANTFLY_WELFORD_MOMENTS_ONLY
        \\extern "C" __global__ void {{entry}}(
        \\    float* out, const float* x, const float* gamma, const float* beta,
        \\    unsigned width, float eps) {
        \\    __shared__ float scratch[8];
        \\    const unsigned start = blockIdx.x * width;
        \\    const float2 stats = antfly_training_norm::moments<true>(x + start, width, eps, scratch);
        \\    for (unsigned col = threadIdx.x; col < width; col += 128) {
        \\        const float normalized = (x[start + col] - stats.x) * stats.y;
        \\        out[start + col] = bf16(__fmaf_rn(normalized, gamma[col], beta[col]));
        \\    }
        \\}
        \\
    , .{ .entry = @import("../../cuda_standalone.zig").bidirectional_delta_training_entries.affine_vec4 });
};

pub const scalar_training = struct {
    pub const source_0 = @import("../../native_program.zig").render(
        \\// Row norm and its input adjoint. Scale and offset are frozen.
        \\extern "C" __global__ void {{row_norm_f32_vjp}}(const float *x,const float *w,const float *b,
        \\        const float *dy,float *out,int width,float epsilon,float offset,
        \\        int narrow,int narrow_normalized) {
        \\    int row=(blockIdx.x*gridDim.y+blockIdx.y)*width;
        \\    w+=blockIdx.y*width;
        \\    float mean=0, sq=0, dot=0, sum=0;
        \\    if(b) {
        \\        for(int i=threadIdx.x;i<width;i+=blockDim.x) mean+=x[row+i];
        \\        mean=total(mean)/width;
        \\    }
        \\    for(int i=threadIdx.x;i<width;i+=blockDim.x) {
        \\        float v=x[row+i]-mean;
        \\        sq+=v*v;
        \\        if(dy) {
        \\            float d=dy[row+i]*(w[i]+offset);
        \\            if(narrow_normalized) d=bf16(d);
        \\            sum+=d;
        \\            dot+=d*v;
        \\        }
        \\    }
        \\    float inv=rsqrtf(total(sq)/width+epsilon);
        \\    if(dy) {
        \\        dot=total(dot)*inv*inv/width;
        \\        sum=b ? total(sum)/width : 0;
        \\    }
        \\    for(int i=threadIdx.x;i<width;i+=blockDim.x) {
        \\        float v=x[row+i]-mean;
        \\        float result;
        \\        if(dy) {
        \\            float d=dy[row+i]*(w[i]+offset);
        \\            result=inv*((narrow_normalized ? bf16(d) : d)-sum-v*dot);
        \\        } else {
        \\            float normalized=v*inv;
        \\            result=(narrow_normalized ? bf16(normalized) : normalized)*(w[i]+offset)+(b ? b[i] : 0.f);
        \\        }
        \\        out[row+i]=narrow ? bf16(result) : result;
        \\    }
        \\}
        \\
    , @import("../../cuda_standalone.zig").bidirectional_delta_training_entries);
};

pub const depthwise_training = struct {
    pub const source_0 = @import("../../native_program.zig").render(
        \\// Four causal taps. Q and K use L2 normalization, only Q gets 1/sqrt(128).
        \\extern "C" __global__ void {{causal_depthwise4_l2_f32_vjp}}(const float *x,const float *w,
        \\        float *qkv,float *g,int kh,int vh,int narrow) {
        \\    int head=blockIdx.x%(2*kh+vh), t=blockIdx.x/(2*kh+vh);
        \\    int width=(2*kh+vh)*128,c=head*128+threadIdx.x,i=t*width+c;
        \\    float v=antfly_causal_depthwise<true,false,false,false,4>(x,w,nullptr,t,c,width,4u,0u);
        \\    if(narrow) v=bf16(v);
        \\    float z=v*sigmoid(v), dz=g ? g[i] : 0;
        \\    if(narrow) z=bf16(z);
        \\    if(head<2*kh) {
        \\        float inv=rsqrtf(total(z*z)+1e-6f), s=head<kh ? 0.08838834764831845f : 1.f;
        \\        if(g) dz=(dz-z*inv*inv*total(dz*z))*inv*s;
        \\        z*=inv*s;
        \\    }
        \\    if(g) g[i]=narrow ? bf16(bf16(dz)*silu_grad(v)) : dz*silu_grad(v);
        \\    else qkv[i]=z;
        \\}
        \\
    , @import("../../cuda_standalone.zig").bidirectional_delta_training_entries);
};
