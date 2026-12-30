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

//! Token-major FP32 contractions for saved-probability training.
//! Each 16x16 tile owns its output, including the reduction over GQA
//! query heads for dK/dV. No atomic accumulation or expanded KV storage.
const program = @import("../../native_program.zig");
const Layout = enum { scores, context, transposed };
fn contract(comptime layout: Layout, comptime name: []const u8) []const u8 {
    return program.render(
        \\extern "C" __global__ __launch_bounds__(256) void {{entry}}(
        \\    float *out, const float *x, const float *y,
        \\    unsigned n, unsigned h, unsigned kv, unsigned d, unsigned causal) {
        \\    constexpr bool scores={{scores}}, trans={{trans}};
        \\    const unsigned width = scores ? n : d, inner = scores ? d : n;
        \\    const unsigned xtiles=(width+15)/16, ytiles=(n+15)/16;
        \\    const unsigned head=blockIdx.x/(xtiles*ytiles), group=h/kv;
        \\    const unsigned tx=threadIdx.x%16, ty=threadIdx.x/16;
        \\    const unsigned i=blockIdx.x/xtiles%ytiles*16+ty, j=blockIdx.x%xtiles*16+tx;
        \\    __shared__ float a[16][17], b[16][17];
        \\    float sum=0;
        \\    for(unsigned r=0;r<(trans ? group : 1);++r) {
        \\        const unsigned qh=trans ? head*group+r : head;
        \\        for(unsigned t=0;t<inner;t+=16) {
        \\            const unsigned u=t+tx, v=t+ty;
        \\            a[ty][tx]=(i<n && u<inner) ? x[trans ? (u*h+qh)*n+i : (i*h+qh)*inner+u] : 0;
        \\            b[ty][tx]=(j<width && v<inner) ? y[scores ? (j*kv+head/group)*d+v :
        \\                (trans ? (v*h+qh)*d+j : (v*kv+head/group)*d+j)] : 0;
        \\            __syncthreads();
        \\            #pragma unroll
        \\            for(unsigned k=0;k<16;++k) sum=fmaf(a[ty][k],b[k][tx],sum);
        \\            __syncthreads();
        \\        }
        \\    }
        \\    if(i>=n || j>=width) return;
        \\    const unsigned index=(i*(trans ? kv : h)+head)*width+j;
        \\    if(trans) out[index]+=sum;
        \\    else out[index]=(scores && causal && j>i) ? -INFINITY : sum;
        \\}
        \\
    , .{ .entry = name, .scores = if (layout == .scores) "true" else "false", .trans = if (layout == .transposed) "true" else "false" });
}
pub const source_0 = contract(.scores, "antfly_thd_score_f32");
pub const source_1 = contract(.context, "antfly_thd_context_f32");
pub const source_2 = contract(.transposed, "antfly_thd_grouped_adjoint_f32");

pub const source_3 =
    \\extern "C" __global__ void antfly_scaled_gate_f32_vjp(
    \\    float *dst,const float *x,const float *dy,unsigned n,float scale,unsigned op) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(i>=n) return;
    \\    float z=x[i]*scale, y=z, d=1;
    \\    if(op==0 || op==1) {
    \\        float s=sigmoid(z);
    \\        y=op ? z*s : s;
    \\        d=op ? s*(1+z*(1-s)) : s*(1-s);
    \\    } else if(op==3) {
    \\        float a=sqrtf(fmaxf(fabsf(z),1e-6f));
    \\        y=copysignf(a,z);
    \\        d=fabsf(z)<1e-6f ? 0.f : .5f/a;
    \\    }
    \\    if(dy) dst[i]+=dy[i]*(scale*d);
    \\    else dst[i]=y;
    \\}
    \\
;
pub const source_4 =
    \\extern "C" __global__ void antfly_broadcast_product_f32_vjp(
    \\    float *out,const float *a,const float *b,unsigned n,unsigned cols,unsigned k,unsigned block,unsigned reverse,float scale) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(i>=n) return;
    \\    float value=(a ? a[i] : scale)*b[(i/cols)*k+i%cols/block%k];
    \\    if(reverse) out[i]+=value;
    \\    else out[i]=value;
    \\}
    \\
;
pub const source_5 =
    \\extern "C" __global__ void antfly_reduce_blocks_f32(
    \\    float *out,const float *x,const float *dy,unsigned n,unsigned cols,unsigned k,unsigned block,float scale) {
    \\    unsigned j=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(j>=n) return;
    \\    unsigned row=j/k*cols;
    \\    float sum=0.f;
    \\    for(unsigned i=row+j%k*block;i<row+cols;i+=block*k)
    \\        for(unsigned t=i;t<min(i+block,row+cols);++t) sum+=x[t]*(dy ? dy[t] : scale);
    \\    if(dy) out[j]+=sum;
    \\    else out[j]=sum;
    \\}
    \\
;
pub const source_6 =
    \\extern "C" __global__ void antfly_strided_rows_f32_vjp(
    \\    float *dst,const float *src,unsigned n,unsigned cols,unsigned offset,unsigned width,unsigned reverse) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(i>=n) return;
    \\    unsigned j=i/width*cols+offset+i%width;
    \\    if(reverse) dst[j]+=src[i];
    \\    else dst[i]=src[j];
    \\}
    \\
;
pub const source_7 =
    \\extern "C" __global__ void antfly_rotary_angles_thd_f32_vjp(
    \\    float *dst,const float *src,const float *angles,unsigned n,unsigned heads,unsigned dim,unsigned half_width,unsigned reverse) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(i>=n) return;
    \\    unsigned d=i%dim;
    \\    float z=src[i];
    \\    if(d<2*half_width) {
    \\        float s,c;
    \\        sincosf(angles[i/dim/heads*half_width+d%half_width],&s,&c);
    \\        if(reverse) s=-s;
    \\        z=z*c+(d<half_width ? -src[i+half_width] : src[i-half_width])*s;
    \\    }
    \\    if(reverse) dst[i]+=z;
    \\    else dst[i]=z;
    \\}
    \\
;
pub const source_8 =
    \\extern "C" __global__ void antfly_causal_depthwise_dilated_f32_vjp(
    \\    float *dst,const float *src,const float *w,unsigned n,unsigned width,unsigned taps,unsigned dilation,unsigned reverse) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(i>=n) return;
    \\    float z=0.f;
    \\    for(unsigned t=0;t<taps;++t) {
    \\        unsigned tap=reverse ? taps-1-t : t;
    \\        unsigned shift=(taps-1-tap)*dilation*width;
    \\        unsigned j=reverse ? i+shift : i-shift;
    \\        if(j<n) z+=src[j]*w[i%width*taps+tap];
    \\    }
    \\    if(reverse) dst[i]+=z;
    \\    else dst[i]=z;
    \\}
    \\
;
pub const source_9 =
    \\extern "C" __global__ void antfly_add_periodic_f32(
    \\    float *out,const float *a,const float *b,unsigned n,unsigned period,float scale) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(i<n) out[i]=(a ? a[i] : 0.f)+scale*b[i%period];
    \\}
    \\
;
pub const source_10 =
    \\extern "C" __global__ void antfly_route_topk_rows_f32_vjp(
    \\    unsigned *ids,float *out,const float *in,unsigned width,unsigned k,unsigned reverse) {
    \\    unsigned base=blockIdx.x*width, row=blockIdx.x*k;
    \\    if(reverse) {
    \\        for(unsigned i=threadIdx.x;i<k;i+=blockDim.x) out[base+ids[row+i]]+=in[row+i];
    \\        return;
    \\    }
    \\    __shared__ float scores[256];
    \\    unsigned t=threadIdx.x;
    \\    scores[t]=t<width ? in[base+t] : -INFINITY;
    \\    __syncthreads();
    \\    if(t==0) for(unsigned i=0;i<k;++i) {
    \\        unsigned best=0;
    \\        for(unsigned j=1;j<width;++j) if(scores[j]>scores[best]) best=j;
    \\        ids[row+i]=best;
    \\        out[row+i]=scores[best];
    \\        scores[best]=-INFINITY;
    \\    }
    \\}
    \\
;
pub const source_11 =
    \\// Preserve the serial FP32 mean and variance of the host reference at
    \\// BF16 projection boundaries. Lanes share the statistics for both passes.
    \\extern "C" __global__ void antfly_row_norm_ordered_f32_vjp(
    \\    const float *x,const float *w,const float *b,const float *dy,float *out,
    \\    unsigned width,float epsilon,float offset) {
    \\    const unsigned row=(blockIdx.x*gridDim.y+blockIdx.y)*width;
    \\    w+=blockIdx.y*width;
    \\    __shared__ float mean, inv;
    \\    const float scale=__fdiv_rn(1.f,float(width));
    \\    if(threadIdx.x==0) {
    \\        float m=0.f, sq=0.f;
    \\        if(b) {
    \\            for(unsigned i=0;i<width;++i) m+=x[row+i];
    \\            m*=scale;
    \\        }
    \\        for(unsigned i=0;i<width;++i) {
    \\            const float v=x[row+i]-m;
    \\            sq+=v*v;
    \\        }
    \\        mean=m;
    \\        inv=__fdiv_rn(1.f,__fsqrt_rn(sq*scale+epsilon));
    \\    }
    \\    __syncthreads();
    \\    float sum=0.f,dot=0.f;
    \\    if(dy) {
    \\        for(unsigned i=threadIdx.x;i<width;i+=blockDim.x) {
    \\            const float d=dy[row+i]*(w[i]+offset);
    \\            sum+=d;
    \\            dot+=d*((x[row+i]-mean)*inv);
    \\        }
    \\        sum=b ? total(sum)*scale : 0.f;
    \\        dot=total(dot)*scale;
    \\    }
    \\    for(unsigned i=threadIdx.x;i<width;i+=blockDim.x) {
    \\        const float z=(x[row+i]-mean)*inv;
    \\        out[row+i]=dy ? inv*(dy[row+i]*(w[i]+offset)-sum-z*dot) :
    \\            z*(w[i]+offset)+(b ? b[i] : 0.f);
    \\    }
    \\}
    \\
;
