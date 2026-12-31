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

const program = @import("../../native_program.zig");
const tile = @import("antfly_tile");
const f = tile.fexpr;
const expr = tile.native_math.cudaExpression;
pub const source_0 = program.render(
    \\template <unsigned int ROWS_PER_BLOCK, unsigned int COLS, unsigned int MODE>
    \\__device__ void antfly_linear_bias_f32_tile_rows_cols(
    \\    float* dst,
    \\    const float* input,
    \\    const float* weight,
    \\    const float* bias,
    \\    const float* residual,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int out_dim
    \\) {
    \\    unsigned int col_tile = blockIdx.x * COLS;
    \\    unsigned int row_base = blockIdx.y * ROWS_PER_BLOCK;
    \\    unsigned int tid = threadIdx.x;
    \\    __shared__ float partial[ROWS_PER_BLOCK][COLS][256];
    \\    float acc[ROWS_PER_BLOCK][COLS];
    \\#include "../kernels/projection_rows_cols_init.cuh"
    \\
    \\    for (unsigned int k = tid; k < in_dim; k += 256u) {
    \\        float x[ROWS_PER_BLOCK];
    \\        #pragma unroll
    \\        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
    \\            unsigned int row = row_base + r;
    \\            x[r] = row < rows ? input[row * in_dim + k] : 0.0f;
    \\        }
    \\        #pragma unroll
    \\        for (unsigned int c = 0; c < COLS; ++c) {
    \\            unsigned int col = col_tile + c;
    \\            if (col < out_dim) {
    \\                float w = weight[col * in_dim + k];
    \\                #pragma unroll
    \\                for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
    \\                    acc[r][c] += x[r] * w;
    \\                }
    \\            }
    \\        }
    \\    }
    \\
    \\    #pragma unroll
    \\    for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
    \\        #pragma unroll
    \\        for (unsigned int c = 0; c < COLS; ++c) partial[r][c][tid] = acc[r][c];
    \\    }
    \\#include "../kernels/projection_rows_cols_tree.cuh"
    \\    if (tid == 0u) {
    \\        #pragma unroll
    \\        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
    \\            unsigned int row = row_base + r;
    \\            if (row >= rows) continue;
    \\            #pragma unroll
    \\            for (unsigned int c = 0; c < COLS; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                if (col >= out_dim) continue;
    \\                float y = {{bias}};
    \\                if (MODE == 1u && y < 0.0f) y = 0.0f;
    \\                if (MODE == 2u) y = {{gelu}};
    \\                unsigned int idx = row * out_dim + col;
    \\                if (MODE == 3u) y += residual[idx];
    \\                dst[idx] = y;
    \\            }
    \\        }
    \\    }
    \\}
    \\
, .{
    .bias = expr(f.acc.plus(.bias), "partial[r][c][0]", "bias[col]", "", ""),
    .gelu = expr(tile.native_math.activation(.gelu, .left_associated).expr, "y", "", "", ""),
});

// A dense pair publishes one compact or strided operand of the next GEMM.
// Keep SiLU and the product in F32 until the final storage conversion.
pub const gated = struct {
    const product = expr(f.acc.siluOf().times(.gate), "g", "", "up[i]", "");
    pub const source_0 = program.render(
        \\extern "C" __global__ void antfly_silu_product_f32_bf16(
        \\    unsigned short* out,const float* gate,const float* up,unsigned count) {
        \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;if(i>=count)return;
        \\    const float g=gate[i];
        \\    const float value={{product}};
        \\    out[i]=antfly_activation_round_bf16(value);
        \\}
        \\extern "C" __global__ void antfly_silu_product_strided_f16(
        \\    half* out,const float* gate,const float* up,unsigned cols,unsigned stride) {
        \\    const unsigned col=blockIdx.x*blockDim.x+threadIdx.x;
        \\    if(col>=cols)return;
        \\    const unsigned i=blockIdx.y*cols+col;
        \\    const float g=gate[i];
        \\    out[blockIdx.y*stride+col]=__float2half_rn({{product}});
        \\}
        \\
    , .{ .product = product });
};

pub const gated_training = struct {
    const plan = @import("../../cuda_standalone.zig").GatedProduct;
    pub const source_0 = program.render(
        \\// The GEMMs already publish BF16 pairs. Consume and produce that layout
        \\// directly, including both cotangents, without staging through F32 arrays.
        \\extern "C" __global__ void {{silu}}(
        \\        const __nv_bfloat162* gate, const __nv_bfloat162* up, const __nv_bfloat162* dy,
        \\        __nv_bfloat162* out, __nv_bfloat162* other, unsigned pairs) {
        \\    const unsigned i = blockIdx.x*blockDim.x + threadIdx.x;
        \\    if (i >= pairs) return;
        \\    const float2 x = __bfloat1622float2(gate[i]), y = __bfloat1622float2(up[i]);
        \\    const float2 act = make_float2(bf16(x.x*sigmoid(x.x)), bf16(x.y*sigmoid(x.y)));
        \\    if (dy) {
        \\        const float2 g = __bfloat1622float2(dy[i]);
        \\        other[i] = __floats2bfloat162_rn(g.x*act.x, g.y*act.y);
        \\        out[i] = __floats2bfloat162_rn(bf16(g.x*y.x)*silu_grad(x.x), bf16(g.y*y.y)*silu_grad(x.y));
        \\    } else {
        \\        out[i] = __floats2bfloat162_rn(act.x*y.x, act.y*y.y);
        \\    }
        \\}
        \\
        \\extern "C" __global__ void {{add}}(const float* x, const float* y, float* out, unsigned n) {
        \\    const unsigned i = blockIdx.x*blockDim.x + threadIdx.x;
        \\    if (i < n) out[i] = bf16(x[i]+y[i]);
        \\}
        \\
        \\// Add a packed projection directly to a residual. The residual is
        \\// wide at the embedding boundary and packed between decoder blocks.
        \\extern "C" __global__ void {{residual}}(
        \\    const void* residual, const __nv_bfloat162* projection, void* out,
        \\    unsigned pairs, unsigned read_packed, unsigned write_packed) {
        \\    const unsigned i = blockIdx.x*blockDim.x + threadIdx.x;
        \\    if (i >= pairs) return;
        \\    const float2 x = read_packed
        \\        ? __bfloat1622float2(static_cast<const __nv_bfloat162*>(residual)[i])
        \\        : static_cast<const float2*>(residual)[i];
        \\    const float2 y = __bfloat1622float2(projection[i]);
        \\    const __nv_bfloat162 sum = __floats2bfloat162_rn(x.x+y.x, x.y+y.y);
        \\    if (write_packed) static_cast<__nv_bfloat162*>(out)[i] = sum;
        \\    else static_cast<float2*>(out)[i] = __bfloat1622float2(sum);
        \\}
        \\
    , .{ .silu = plan.silu, .add = plan.add, .residual = plan.residual });
};

pub const activation_training = struct {
    pub const source_0 = @import("../../native_program.zig").render(
        \\// SiLU product, sigmoid product, tanh GELU and erf GELU respectively.
        \\extern "C" __global__ void {{activation_product_f32_vjp}}(const float *x,const float *y,
        \\        const float *dy,float *dx,float *other,int n,int op,int narrow,int float_gate) {
        \\    int i=blockIdx.x*blockDim.x+threadIdx.x;
        \\    if(i>=n) return;
        \\    float v=x[i], a, da;
        \\    if(op<2) {
        \\        float s=sigmoid(v);
        \\        a=op ? s : v*s;
        \\        da=op ? s*(1-s) : silu_grad(v);
        \\        if(narrow) {
        \\            // The recurrent gate applies SiLU in F32. The MLP and
        \\            // sigmoid gates expose a BF16 activation before multiplication.
        \\            if(!float_gate) a=bf16(a);
        \\            if(dy) {
        \\                other[i]=bf16(dy[i]*a);
        \\                float seed=dy[i]*y[i];
        \\                if(!float_gate) seed=bf16(seed);
        \\                dx[i]=op ? sigmoid_grad_bf16(seed,a) : bf16(seed*da);
        \\            } else dx[i]=bf16(a*y[i]);
        \\            return;
        \\        }
        \\        if(dy) other[i]=dy[i]*a;
        \\        a*=y[i];
        \\        da*=y[i];
        \\    } else if(op==2) {
        \\        float t=tanhf(0.7978845608f*v*(1+0.044715f*v*v));
        \\        a=v*0.5f*(1+t);
        \\        da=0.5f*(1+t+v*(1-t*t)*0.7978845608f*(1+3*0.044715f*v*v));
        \\    } else {
        \\        float c=0.5f*(1+erff(v*0.7071067812f));
        \\        a=v*c;
        \\        da=c+v*0.3989422804f*expf(-0.5f*v*v);
        \\    }
        \\    float result=dy ? dy[i]*da : a;
        \\    dx[i]=narrow ? bf16(result) : result;
        \\}
        \\
    , @import("../../cuda_standalone.zig").bidirectional_delta_training_entries);
};

pub const low_rank = struct {
    pub const source_0 = @import("../../native_program.zig").render(
        \\extern "C" __global__ void {{add_low_rank_bf16}}(const void *base,float *delta,float scale,int dtype,int n) {
        \\    int i=blockIdx.x*blockDim.x+threadIdx.x;
        \\    if(i>=n) return;
        \\    float w=dtype==0 ? ((const float*)base)[i] : dtype==1 ?
        \\        __half2float(((const half*)base)[i]) : __bfloat162float(((const __nv_bfloat16*)base)[i]);
        \\    delta[i]=__bfloat162float(__float2bfloat16(w+scale*delta[i]));
        \\}
        \\
    , @import("../../cuda_standalone.zig").bidirectional_delta_training_entries);
};
