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
        \\    const unsigned width = scores ? n : d;
        \\    const unsigned xtiles=(width+15)/16, ytiles=(n+15)/16;
        \\    const unsigned head=blockIdx.x/(xtiles*ytiles), group=h/kv;
        \\    const unsigned tx=threadIdx.x%16, ty=threadIdx.x/16;
        \\    const unsigned i=blockIdx.x/xtiles%ytiles*16+ty, j=blockIdx.x%xtiles*16+tx;
        \\    __shared__ float a[16][17], b[16][17];
        \\    float sum=0;
        \\    // Dot products use a single FMA chain. Value contractions round the
        \\    // product before the add, in token then query-head order for dK/dV.
        \\    const unsigned inner=scores ? d : (trans ? n*group : n);
        \\    for(unsigned t=0;t<inner;t+=16) {
        \\        const unsigned u=t+tx, v=t+ty;
        \\        const unsigned q=trans ? (u/group*h+head*group+u%group) : i*h+head;
        \\        const unsigned z=trans ? (v/group*h+head*group+v%group) : v*kv+head/group;
        \\        a[ty][tx]=(i<n && u<inner) ? x[trans ? q*n+i : q*inner+u] : 0;
        \\        b[ty][tx]=(j<width && v<inner) ? y[scores ? (j*kv+head/group)*d+v : z*d+j] : 0;
        \\        __syncthreads();
        \\        #pragma unroll
        \\        for(unsigned k=0;k<16;++k) {
        \\            if constexpr(scores) sum=__fmaf_rn(a[ty][k],b[k][tx],sum);
        \\            else sum=__fadd_rn(sum,__fmul_rn(a[ty][k],b[k][tx]));
        \\        }
        \\        __syncthreads();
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
    \\// Match Zig's f32 tanh and expm1 (musl, MIT license reproduced with
    \\// ordered_exp_f32). Only tanh calls this helper, with -0.511 <= x <= 20.
    \\// Keeping the low correction avoids rounding GELU across BF16 midpoints.
    \\static __device__ float tanh_expm1_f32(float x) {
    \\    const unsigned mag=__float_as_uint(fabsf(x));
    \\    if(mag<0x33000000U) return x;
    \\    int k=0;
    \\    float c=0;
    \\    if(mag>0x3eb17218U) {
    \\        k=mag<0x3f851592U ? (x<0 ? -1 : 1) : __float2int_rz(x*1.4426950216f+0.5f);
    \\        const float hi=x-k*6.9313812256e-1f, lo=k*9.0580006145e-6f;
    \\        x=hi-lo;
    \\        c=(hi-x)-lo;
    \\    }
    \\    const float half_x=0.5f*x, square=x*half_x;
    \\    const float r=1+square*(-3.3333212137e-2f+square*1.5807170421e-3f);
    \\    const float t=3-r*half_x;
    \\    float e=square*((r-t)/(6-x*t));
    \\    if(!k) return x-(x*e-square);
    \\    e=(x*(e-c)-c)-square;
    \\    if(k==-1) return 0.5f*(x-e)-0.5f;
    \\    if(k==1) return x<-0.25f ? -2*(e-(x+0.5f)) : 1+2*(x-e);
    \\    const float inv=__uint_as_float((127-k)<<23);
    \\    return (k<23 ? x-e+(1-inv) : x-(e+inv)+1)*__uint_as_float((127+k)<<23);
    \\}
    \\
    \\static __device__ float ordered_tanh_f32(float x) {
    \\    const unsigned mag=__float_as_uint(fabsf(x));
    \\    if(mag<0x00800000U || isnan(x)) return x;
    \\    if(mag>0x41200000U) return copysignf(1.f,x);
    \\    const bool small=mag<=0x3e82c578U;
    \\    const float t=tanh_expm1_f32((small ? -2 : 2)*fabsf(x));
    \\    return copysignf(mag>0x3f0c9f54U ? 1-2/(t+2) : t/(t+2),x);
    \\}
    \\
    \\// Same series and termination as tile.vmath.erfF64, rounded once to FP32.
    \\static __device__ float ordered_erf_f32(double x) {
    \\    if(fabs(x)>5) return copysignf(1.f,float(x));
    \\    double term=x, sum=x;
    \\    for(int n=1;n<=401 && (n<=4 || fabs(term)>1e-17*fabs(sum));++n) {
    \\        term*=-x*x/n;
    \\        sum+=term/(2*n+1);
    \\    }
    \\    return float(sum*2/1.7724538509055159);
    \\}
    \\
    \\extern "C" __global__ void antfly_scaled_gate_f32_vjp(
    \\    float *dst,const float *x,const float *dy,unsigned n,float scale,unsigned op) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(i>=n) return;
    \\    float z=x[i]*scale, y=z, d=scale;
    \\    if(op==0 || op==1) {
    \\        float s=1/(1+ordered_exp_f32(-z));
    \\        y=op ? z*s : s;
    \\        d=scale*s*(op ? 1+z*(1-s) : 1-s);
    \\    } else if(op==3) {
    \\        float a=sqrtf(fmaxf(fabsf(z),1e-6f));
    \\        y=copysignf(a,z);
    \\        d=fabsf(z)<1e-6f ? 0.f : scale*0.5f/a;
    \\    } else if(op==4) {
    \\        const float h=ordered_tanh_f32(0.79788456f*z*(1+0.044715f*z*z));
    \\        y=0.5f*z*(1+h);
    \\        d=0.5f*scale*(1+h+z*(1-h*h)*0.79788456f*(1+0.134145f*z*z));
    \\    } else if(op==5) {
    \\        const float h=0.5f*(1+ordered_erf_f32(z*0.70710678f));
    \\        y=z*h;
    \\        if(dy) d=scale*(h+z*0.39894228f*ordered_exp_f32(-0.5f*z*z));
    \\    }
    \\    if(dy) dst[i]+=dy[i]*d;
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
    \\// Reduced-angle polynomials from Zig compiler_rt/trig.zig and
    \\// rem_pio2f.zig (musl, MIT license reproduced with ordered_exp_f32).
    \\// Evaluate both components once per pair, then round before rotation.
    \\static __device__ float2 ordered_sincos_f32(float angle) {
    \\    const unsigned mag=__float_as_uint(angle)&0x7fffffff;
    \\    if(mag<0x39800000) return make_float2(angle,1.f);
    \\    if(mag>=0x4dc90fdb) {
    \\        float2 sc;
    \\        sincosf(angle,&sc.x,&sc.y);
    \\        return sc;
    \\    }
    \\    const int q=__double2int_rn(double(angle)*6.36619772367581382433e-01);
    \\    const double x=mag<=0x40e231d5
    \\        ? double(angle)-q*1.57079632679489661923
    \\        : double(angle)-q*1.57079631090164184570-q*1.58932547735281966916e-08;
    \\    const double z=x*x, w=z*z, cube=x*z;
    \\    const double s0=-0x15555554cbac77.0p-55, s1=0x111110896efbb2.0p-59;
    \\    const double s2=-0x1a00f9e2cae774.0p-65, s3=0x16cd878c3b46a7.0p-71;
    \\    const double c0=-0x1ffffffd0c5e81.0p-54, c1=0x155553e1053a42.0p-57;
    \\    const double c2=-0x16c087e80f1e27.0p-62, c3=0x199342e0ee5069.0p-68;
    \\    const float sn=float((x+cube*(s0+z*s1))+cube*w*(s2+z*s3));
    \\    const float cs=float(((1.+z*c0)+w*c1)+w*z*(c2+z*c3));
    \\    const float s=(q&1) ? cs : sn, c=(q&1) ? sn : cs;
    \\    return make_float2((q&2) ? -s : s, ((q+1)&2) ? -c : c);
    \\}
    \\extern "C" __global__ void antfly_rotary_angles_thd_f32_vjp(
    \\    float *dst,const float *src,const float *angles,unsigned n,unsigned heads,unsigned dim,unsigned half_width,unsigned reverse) {
    \\    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    \\    if(i>=n) return;
    \\    unsigned d=i%dim;
    \\    float z=src[i];
    \\    if(d<2*half_width) {
    \\        if(d>=half_width) return;
    \\        const float2 sc=ordered_sincos_f32(angles[i/dim/heads*half_width+d]);
    \\        const float s=reverse ? -sc.x : sc.x, c=sc.y;
    \\        const float partner=src[i+half_width];
    \\        const float other=partner*c+z*s;
    \\        z=z*c-partner*s;
    \\        if(reverse) dst[i+half_width]+=other;
    \\        else dst[i+half_width]=other;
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
    \\    __shared__ float mean, inv, center, corr;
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
    \\        // Match the forward reduction order in the adjoint too. Scale
    \\        // the combined correction once, after summing the full row.
    \\        if(dy) {
    \\            float sum=0.f,dot=0.f;
    \\            for(unsigned i=0;i<width;++i) {
    \\                const float d=dy[row+i]*(w[i]+offset);
    \\                if(b) sum+=d;
    \\                dot+=d*((x[row+i]-m)*inv);
    \\            }
    \\            center=sum;
    \\            corr=dot;
    \\        }
    \\    }
    \\    __syncthreads();
    \\    for(unsigned i=threadIdx.x;i<width;i+=blockDim.x) {
    \\        const float z=(x[row+i]-mean)*inv;
    \\        if(dy) out[row+i]+=inv*(dy[row+i]*(w[i]+offset)-(corr*z+center)*scale);
    \\        else out[row+i]=z*(w[i]+offset)+(b ? b[i] : 0.f);
    \\    }
    \\}
    \\
;
pub const source_12 =
    \\// Scale before subtracting the maximum. Sum rounded exponentials in
    \\// token order. The adjoint contracts the saved context with its seed.
    \\extern "C" __global__ void antfly_thd_softmax_f32_ordered_vjp(
    \\    float *x,const float *p,const float *out,const float *dy,
    \\    unsigned n,unsigned width,float scale) {
    \\    const unsigned lane=threadIdx.x, row=blockIdx.x;
    \\    x+=row*n;
    \\    __shared__ float tmp[256];
    \\    if(p) {
    \\        if(!lane) {
    \\            float center=0;
    \\            for(unsigned i=0;i<width;++i)
    \\                center=__fmaf_rn(out[row*width+i],dy[row*width+i],center);
    \\            tmp[0]=center;
    \\        }
    \\        __syncthreads();
    \\        for(unsigned i=lane;i<n;i+=256) x[i]=scale*p[row*n+i]*(x[i]-tmp[0]);
    \\        return;
    \\    }
    \\    float m=-INFINITY;
    \\    for(unsigned i=lane;i<n;i+=256) m=fmaxf(m,x[i]*scale);
    \\    tmp[lane]=m;
    \\    for(unsigned k=128;k;k>>=1) {
    \\        __syncthreads();
    \\        if(lane<k) tmp[lane]=fmaxf(tmp[lane],tmp[lane+k]);
    \\    }
    \\    __syncthreads();
    \\    for(unsigned i=lane;i<n;i+=256) x[i]=ordered_exp_f32(x[i]*scale-tmp[0]);
    \\    __syncthreads();
    \\    if(!lane) {
    \\        float sum=0;
    \\        for(unsigned i=0;i<n;++i) sum=__fadd_rn(sum,x[i]);
    \\        tmp[0]=sum;
    \\    }
    \\    __syncthreads();
    \\    for(unsigned i=lane;i<n;i+=256) x[i]=__fdiv_rn(x[i],tmp[0]);
    \\}
    \\
;

pub const exponent = struct {
    pub const source_0 =
        \\// Arithmetic profile for ordered FP32 exponentiation before BF16 publication.
        \\// Adapted from Zig 0.17 compiler_rt/exp.zig (exp_f32), derived from musl.
        \\// Copyright (c) Zig contributors. Copyright (c) 2005-2020 Rich Felker et al.
        \\// The MIT License (Expat)
        \\//
        \\// Copyright (c) Zig contributors
        \\//
        \\// Permission is hereby granted, free of charge, to any person obtaining a copy
        \\// of this software and associated documentation files (the "Software"), to deal
        \\// in the Software without restriction, including without limitation the rights
        \\// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
        \\// copies of the Software, and to permit persons to whom the Software is
        \\// furnished to do so, subject to the following conditions:
        \\//
        \\// The above copyright notice and this permission notice shall be included in
        \\// all copies or substantial portions of the Software.
        \\//
        \\// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
        \\// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
        \\// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
        \\// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
        \\// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
        \\// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
        \\// THE SOFTWARE.
        \\// Keep each range reduction and polynomial operation separately rounded.
        \\// Even one BF16 midpoint crossing can redirect subsequent top-k selections.
        \\static __device__ float ordered_exp_f32(float x) {
        \\    const unsigned magnitude = __float_as_uint(x) & 0x7fffffffU;
        \\    if (magnitude <= 0x39000000U) return 1.0f + x;
        \\    if (magnitude >= 0x42aeac50U) {
        \\        if (isnan(x)) return x;
        \\        if (x > 0 && magnitude >= 0x42b17218U) return INFINITY;
        \\        if (x < 0 && magnitude >= 0x42cff1b5U) return 0;
        \\    }
        \\    int k = 0;
        \\    float hi = x, lo = 0;
        \\    if (magnitude > 0x3eb17218U) {
        \\        k = magnitude > 0x3f851592U
        \\            ? __float2int_rz(x * 1.4426950216f + copysignf(0.5f, x))
        \\            : (x < 0 ? -1 : 1);
        \\        hi -= k * 6.9314575195e-1f;
        \\        lo = k * 1.4286067653e-6f;
        \\        x = hi - lo;
        \\    }
        \\    const float square = x * x;
        \\    const float c = x - square * (1.6666625440e-1f - square * 2.7667332906e-3f);
        \\    const float y = 1.0f + (x * c / (2.0f - c) - lo + hi);
        \\    return ldexpf(y, k);
        \\}
        \\
    ;
};
