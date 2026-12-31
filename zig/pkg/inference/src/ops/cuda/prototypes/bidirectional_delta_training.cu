// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0 AND MIT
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

// tile-codegen:begin training.arithmetic_f32 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../../gpu/depthwise_program.h"
#include <math.h>
#include <cuda_bf16.h>
#include <cuda_fp16.h>

// Activations and their adjoints retain the existing F32 workspace layout.
// Narrow only at the graph's BF16 boundaries, never inside reductions.
static __device__ float bf16(float x) {
    return __bfloat162float(__float2bfloat16_rn(x));
}

static __device__ float sigmoid(float x) { return 1.f/(1.f+expf(-x)); }
// Match the CUDA BF16 sigmoid adjoint, including the intermediate
// subtraction and product. Reassociating these changes rounded gradients.
static __device__ float sigmoid_grad_bf16(float seed, float output) {
    return bf16(bf16(seed*bf16(1.f-output))*output);
}
static __device__ float silu_grad(float x) {
    float g = sigmoid(x);
    return g * (1 + x * (1 - g));
}
static __device__ float warp_sum(float x) {
    for (int i=16;i;i/=2) x += __shfl_xor_sync(0xffffffff,x,i);
    return x;
}
static __device__ float total(float x) {
    __shared__ float sums[32];
    int i=threadIdx.x;
    x=warp_sum(x);
    __syncthreads();
    if (!(i%32)) sums[i/32]=x;
    __syncthreads();
    return warp_sum(i%32 < blockDim.x/32 ? sums[i%32] : 0.f);
}
// tile-codegen:end training.arithmetic_f32 family

// tile-codegen:begin normalization.rows_f32_vjp family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Row norm and its input adjoint. Scale and offset are frozen.
extern "C" __global__ void row_norm_f32_vjp(const float *x,const float *w,const float *b,
        const float *dy,float *out,int width,float epsilon,float offset,
        int narrow,int narrow_normalized) {
    int row=(blockIdx.x*gridDim.y+blockIdx.y)*width;
    w+=blockIdx.y*width;
    float mean=0, sq=0, dot=0, sum=0;
    if(b) {
        for(int i=threadIdx.x;i<width;i+=blockDim.x) mean+=x[row+i];
        mean=total(mean)/width;
    }
    for(int i=threadIdx.x;i<width;i+=blockDim.x) {
        float v=x[row+i]-mean;
        sq+=v*v;
        if(dy) {
            float d=dy[row+i]*(w[i]+offset);
            if(narrow_normalized) d=bf16(d);
            sum+=d;
            dot+=d*v;
        }
    }
    float inv=rsqrtf(total(sq)/width+epsilon);
    if(dy) {
        dot=total(dot)*inv*inv/width;
        sum=b ? total(sum)/width : 0;
    }
    for(int i=threadIdx.x;i<width;i+=blockDim.x) {
        float v=x[row+i]-mean;
        float result;
        if(dy) {
            float d=dy[row+i]*(w[i]+offset);
            result=inv*((narrow_normalized ? bf16(d) : d)-sum-v*dot);
        } else {
            float normalized=v*inv;
            result=(narrow_normalized ? bf16(normalized) : normalized)*(w[i]+offset)+(b ? b[i] : 0.f);
        }
        out[row+i]=narrow ? bf16(result) : result;
    }
}
// tile-codegen:end normalization.rows_f32_vjp family

// tile-codegen:begin projection.product_f32_vjp family (do not edit; run: zig build tile-kernel-codegen -- --write)
// SiLU product, sigmoid product, tanh GELU and erf GELU respectively.
extern "C" __global__ void activation_product_f32_vjp(const float *x,const float *y,
        const float *dy,float *dx,float *other,int n,int op,int narrow,int float_gate) {
    int i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    float v=x[i], a, da;
    if(op<2) {
        float s=sigmoid(v);
        a=op ? s : v*s;
        da=op ? s*(1-s) : silu_grad(v);
        if(narrow) {
            // The recurrent gate applies SiLU in F32. The MLP and
            // sigmoid gates expose a BF16 activation before multiplication.
            if(!float_gate) a=bf16(a);
            if(dy) {
                other[i]=bf16(dy[i]*a);
                float seed=dy[i]*y[i];
                if(!float_gate) seed=bf16(seed);
                dx[i]=op ? sigmoid_grad_bf16(seed,a) : bf16(seed*da);
            } else dx[i]=bf16(a*y[i]);
            return;
        }
        if(dy) other[i]=dy[i]*a;
        a*=y[i];
        da*=y[i];
    } else if(op==2) {
        float t=tanhf(0.7978845608f*v*(1+0.044715f*v*v));
        a=v*0.5f*(1+t);
        da=0.5f*(1+t+v*(1-t*t)*0.7978845608f*(1+3*0.044715f*v*v));
    } else {
        float c=0.5f*(1+erff(v*0.7071067812f));
        a=v*c;
        da=c+v*0.3989422804f*expf(-0.5f*v*v);
    }
    float result=dy ? dy[i]*da : a;
    dx[i]=narrow ? bf16(result) : result;
}
// tile-codegen:end projection.product_f32_vjp family

// tile-codegen:begin projection.low_rank_bf16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void add_low_rank_bf16(const void *base,float *delta,float scale,int dtype,int n) {
    int i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    float w=dtype==0 ? ((const float*)base)[i] : dtype==1 ?
        __half2float(((const half*)base)[i]) : __bfloat162float(((const __nv_bfloat16*)base)[i]);
    delta[i]=__bfloat162float(__float2bfloat16(w+scale*delta[i]));
}
// tile-codegen:end projection.low_rank_bf16 family

// tile-codegen:begin reduce.rotary.grouped_f32 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Token-major <-> head-major. Transposing the repetition of a KV head
// sums over its query group. The transpose of a rotary pair negates sine.
extern "C" __global__ void rotary_grouped_heads_f32(const float *x,float *y,
        const unsigned *pos,int n,int heads,int repeat,int dim,int rotary,
        float theta,int height,int width,int inverse,int narrow) {
    int i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n*heads*dim) return;
    int d=i%dim,h=(i/dim)%heads,t=i/(dim*heads);
    int pair=d%(rotary ? rotary/2 : 1), shift=d<rotary/2 ? rotary/2 : -rotary/2;
    float u=0,v=0;
    if(inverse) {
        for(int j=0;j<repeat;j++) {
            int k=((h*repeat+j)*n+t)*dim+d;
            u+=x[k];
            if(d<rotary) v+=x[k+shift];
        }
    } else {
        u=x[i];
        if(d<rotary) v=x[i+shift];
    }
    if(d<rotary) {
        int axis=height<0 ? pair/(rotary/4) :
          (pair%3==1 && pair<3*height ? 1 : pair%3==2 && pair<3*width ? 2 : 0);
        int freq=height<0 ? pair%(rotary/4) : pair;
        float angle=pos[axis*n+t]*powf(theta,-(height<0 ? 4.f : 2.f)*freq/rotary);
        float partner=(shift>0)^inverse ? -v : v;
        if(narrow && height>=0) {
            u=bf16(bf16(u)*bf16(cosf(angle)))+bf16(bf16(partner)*bf16(sinf(angle)));
        } else u=u*cosf(angle)+partner*sinf(angle);
    }
    if(narrow) u=bf16(u);
    if(inverse) y[i]=u;
    else for(int j=0;j<repeat;j++) y[((h*repeat+j)*n+t)*dim+d]=u;
}
// tile-codegen:end reduce.rotary.grouped_f32 family

// tile-codegen:begin attention.scaled_rows_f32_vjp family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void softmax_rows_scaled_f32_vjp(float *x,const float *p,int n,float scale) {
    __shared__ float maxima[256];
    int lane=threadIdx.x;
    x+=blockIdx.x*n;
    if(p) p+=blockIdx.x*n;
    float sum=0;
    if(!p) {
        float m=-INFINITY;
        for(int i=lane;i<n;i+=256) m=fmaxf(m,x[i]);
        maxima[lane]=m;
        for(int k=128;k;k/=2) {
            __syncthreads();
            if(lane<k) maxima[lane]=fmaxf(maxima[lane],maxima[lane+k]);
        }
        __syncthreads();
        for(int i=lane;i<n;i+=256) {
            x[i]=expf((x[i]-maxima[0])*scale);
            sum+=x[i];
        }
    } else for(int i=lane;i<n;i+=256) sum+=x[i]*p[i];
    sum=total(sum);
    for(int i=lane;i<n;i+=256) x[i]=p ? scale*p[i]*(x[i]-sum) : x[i]/sum;
}
// tile-codegen:end attention.scaled_rows_f32_vjp family

// tile-codegen:begin normalization.depthwise4_l2_f32_vjp family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Four causal taps. Q and K use L2 normalization, only Q gets 1/sqrt(128).
extern "C" __global__ void causal_depthwise4_l2_f32_vjp(const float *x,const float *w,
        float *qkv,float *g,int kh,int vh,int narrow) {
    int head=blockIdx.x%(2*kh+vh), t=blockIdx.x/(2*kh+vh);
    int width=(2*kh+vh)*128,c=head*128+threadIdx.x,i=t*width+c;
    float v=antfly_causal_depthwise<true,false,false,false,4>(x,w,nullptr,t,c,width,4u,0u);
    if(narrow) v=bf16(v);
    float z=v*sigmoid(v), dz=g ? g[i] : 0;
    if(narrow) z=bf16(z);
    if(head<2*kh) {
        float inv=rsqrtf(total(z*z)+1e-6f), s=head<kh ? 0.08838834764831845f : 1.f;
        if(g) dz=(dz-z*inv*inv*total(dz*z))*inv*s;
        z*=inv*s;
    }
    if(g) g[i]=narrow ? bf16(bf16(dz)*silu_grad(v)) : dz*silu_grad(v);
    else qkv[i]=z;
}
// tile-codegen:end normalization.depthwise4_l2_f32_vjp family

// tile-codegen:begin recurrence.delta_striped_f32 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void delta_gates_f32(const float *a,const float *b,const float *log_a,
        const float *bias,float2 *gates,int vh,int n,int narrow) {
    int i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    float v=a[i]+bias[i%vh];
    float beta=sigmoid(b[i]);
    gates[i]=make_float2(expf(-expf(log_a[i%vh])*(v>20 ? v : log1pf(expf(v)))),narrow ? bf16(beta) : beta);
}

// One warp per value channel. S = decay*Sprev + k*u, u = beta*(v - decay*k.Sprev).
// Retain the prediction error, never the state trajectory, on the forward pass.
extern "C" __global__ void delta128_innovation_f32(const float *qkv,const float2 *gates,
        float *core,float *residual,int n,int kh,int vh) {
    int h=blockIdx.x/128,c=blockIdx.x%128,lane=threadIdx.x;
    float s[4]={};
    for(int t=0;t<n;t++) {
        int i=t*vh+h, base=t*(2*kh+vh)*128;
        const float *q=qkv+base+h/(vh/kh)*128, *k=q+128*kh;
        float2 g=gates[i];
        float pred=0;
        #pragma unroll
        for(int j=0;j<4;j++) {
            s[j]*=g.x;
            pred+=s[j]*k[lane+32*j];
        }
        float e=qkv[base+(2*kh+h)*128+c]-warp_sum(pred);
        float y=0;
        #pragma unroll
        for(int j=0;j<4;j++) {
            s[j]+=k[lane+32*j]*(g.y*e);
            y+=s[j]*q[lane+32*j];
        }
        y=warp_sum(y);
        if(!lane) {
            core[i*128+c]=y;
            residual[i*128+c]=e;
        }
    }
}

// Reverse scan independent of S. Only this scan's dS is materialized,
// for a bounded stripe of heads. The forward scan below reconstructs S.
extern "C" __global__ void delta128_value_adjoint_f32(const float *qkv,const float2 *gates,
        const float *dy,float *ds,float *grad,int n,int kh,int vh,int start) {
    int h=start+blockIdx.x/128,c=blockIdx.x%128,lane=threadIdx.x;
    float s[4]={};
    for(int t=n-1;t>=0;t--) {
        int i=t*vh+h,base=t*(2*kh+vh)*128;
        const float *q=qkv+base+h/(vh/kh)*128,*k=q+128*kh;
        float2 g=gates[i];
        float du=0;
        #pragma unroll
        for(int j=0;j<4;j++) {
            int r=lane+32*j;
            s[j]+=dy[i*128+c]*q[r];
            ds[((size_t)t*gridDim.x+blockIdx.x)*128+r]=s[j];
            du+=s[j]*k[r];
        }
        float dv=warp_sum(du)*g.y;
        if(!lane) grad[base+(2*kh+h)*128+c]=dv;
        #pragma unroll
        for(int j=0;j<4;j++) s[j]=g.x*(s[j]-k[lane+32*j]*dv);
    }
}

// A block per key channel reduces value channels in a fixed order. Repeated
// heads are reduced locally, so no gradient uses a floating point atomic.
extern "C" __global__ void delta128_key_adjoint_f32(const float *qkv,const float2 *gates,
        const float *dy,const float *e,const float *ds,float *grad,float *dg,int n,int kh,int vh,int start) {
    int key=blockIdx.x/128,r=blockIdx.x%128,c=threadIdx.x,group=vh/kh;
    float state[3]={};
    for(int t=0;t<n;t++) {
        int base=t*(2*kh+vh)*128, qi=base+(start/group+key)*128+r;
        float k=qkv[qi+kh*128],dq=0,dk=0;
        for(int j=0;j<group;j++) {
            int h=start+key*group+j,i=t*vh+h;
            float2 g=gates[i];
            float u=g.y*e[i*128+c];
            float dv=grad[base+(2*kh+h)*128+c];
            float d=ds[(((size_t)t*gridDim.x*group+(h-start)*128+c)*128)+r];
            float decay_grad=total((d-k*dv)*state[j]);
            if(!c) dg[i*128+r]=decay_grad;
            dk+=d*u-dv*g.x*state[j];
            state[j]=g.x*state[j]+k*u;
            dq+=state[j]*dy[i*128+c];
        }
        dq=total(dq);
        dk=total(dk);
        if(!c) {
            grad[qi]=dq;
            grad[qi+kh*128]=dk;
        }
    }
}

extern "C" __global__ void delta128_gate_adjoint_f32(const float *a,const float *log_a,
        const float *bias,const float2 *gates,const float *e,const float *dg,
        const float *grad,float *da,float *db,int kh,int vh,int narrow) {
    int i=blockIdx.x, h=i%vh, t=i/vh, c=threadIdx.x;
    float2 g=gates[i];
    float dv=grad[(t*(2*kh+vh)+2*kh+h)*128+c];
    float product=total(dv*e[i*128+c]);
    float b=narrow && g.y>0 ? sigmoid_grad_bf16(bf16(product/g.y),g.y) : product*(1-g.y);
    float v=a[i]+bias[h];
    float x=total(dg[i*128+c])*g.x*(-expf(log_a[h]))*(v>20 ? 1.f : sigmoid(v));
    if(!c) { da[i]=narrow ? bf16(x) : x; db[i]=narrow ? bf16(b) : b; }
}
// tile-codegen:end recurrence.delta_striped_f32 family

// tile-codegen:begin attention.hsd_bf16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/online_attention_bf16.cuh"
extern "C" __global__ __launch_bounds__(128, 4) void antfly_sdpa_hsd_bf16_d256_m16n128(
    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k,
    const __nv_bfloat16* v, unsigned rows, float* lse) {
    using Tile = AntflyAttentionTileTraits<AntflyAttentionSchedule::EfficientBF16, 256, false>;
    static_assert(Tile::query_tile == 16 && Tile::key_tile == 128);
    antfly_attention_block_bf16<AntflyAttentionSchedule::EfficientBF16, 256>(
        out, q, k, v, nullptr, gridDim.z, rows, rows, 1, 1, 0, nullptr, lse, 1, 0, 0.0625f);
}
extern "C" __global__ __launch_bounds__(128) void antfly_sdpa_hsd_bf16_d64_m64n128(
    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k,
    const __nv_bfloat16* v, unsigned rows, float* lse) {
    static_assert(128 / 32 * 16 == 64);
    antfly_attention_warp_bf16<64, 128, false>(
        out, q, k, v, rows, lse, 0.125f, 0.18033688f);
}
extern "C" __global__ __launch_bounds__(128) void antfly_sdpa_hsd_bf16_d72_m64n64(
    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k,
    const __nv_bfloat16* v, unsigned rows, float* lse) {
    static_assert(128 / 32 * 16 == 64);
    antfly_attention_warp_bf16<72, 64, false>(
        out, q, k, v, rows, lse, 0.11785113f, 0.17002325f);
}
extern "C" __global__ __launch_bounds__(128) void antfly_sdpa_hsd_bf16_d72_m64n128_split2(
    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k,
    const __nv_bfloat16* v, unsigned rows, float* lse) {
    static_assert(128 / 32 * 16 == 64);
    antfly_attention_warp_bf16<72, 128, true>(
        out, q, k, v, rows, lse, 0.11785113f, 0.17002325f);
}
// tile-codegen:end attention.hsd_bf16 family

// tile-codegen:begin attention.hsd_bf16_vjp family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_sdpa_hsd_bf16_d256_score_vjp(
    __nv_bfloat16* prob, __nv_bfloat16* ds, const float* scores, const float* dp,
    const __nv_bfloat16* out, const __nv_bfloat16* dout, const float* lse, unsigned rows) {
    constexpr float scale = 0.0625f;
    const unsigned row = blockIdx.x, lane = threadIdx.x;
    const size_t channel = (size_t)row * 256 + lane;
    const float center = total(__bfloat162float(out[channel]) * __bfloat162float(dout[channel]));
    for (unsigned col = lane; col < rows; col += blockDim.x) {
        const size_t i = (size_t)row * rows + col;
        const __nv_bfloat16 p = __float2bfloat16_rn(expf(scores[i] * scale - lse[row]));
        prob[i] = p;
        ds[i] = __float2bfloat16_rn((dp[i] - center) * __bfloat162float(p) * scale);
    }
}
// Flash keeps P in F32 for dS and scales dQ/dK after contraction.
extern "C" __global__ void antfly_sdpa_hsd_bf16_flash_score_vjp(
    __nv_bfloat16* prob, __nv_bfloat16* ds, const float* scores, const float* dp,
    const __nv_bfloat16* out, const __nv_bfloat16* dout, const float* lse,
    unsigned rows, unsigned width, float log2_scale) {
    const unsigned row = blockIdx.x, lane = threadIdx.x;
    const size_t channel = (size_t)row * width + lane;
    const float center = total(lane < width ? __bfloat162float(out[channel]) * __bfloat162float(dout[channel]) : 0.f);
    const float log2_z = __fmul_rn(lse[row], 1.4426950408889634074f);
    for (unsigned col = lane; col < rows; col += blockDim.x) {
        const size_t i = (size_t)row * rows + col;
        const float p = antfly_attention_exp2_bf16(__fsub_rn(__fmul_rn(scores[i], log2_scale), log2_z));
        prob[i] = antfly_attention_probability_bf16(p);
        ds[i] = __float2bfloat16_rn((dp[i] - center) * p);
    }
}
// tile-codegen:end attention.hsd_bf16_vjp family

// tile-codegen:begin normalization.affine_vec4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#define ANTFLY_WELFORD_MOMENTS_ONLY
#include "../kernels/training_welford_layer_norm.cuh"
#undef ANTFLY_WELFORD_MOMENTS_ONLY
extern "C" __global__ void antfly_affine_layer_norm_bf16_vec4_block128(
    float* out, const float* x, const float* gamma, const float* beta,
    unsigned width, float eps) {
    __shared__ float scratch[8];
    const unsigned start = blockIdx.x * width;
    const float2 stats = antfly_training_norm::moments<true>(x + start, width, eps, scratch);
    for (unsigned col = threadIdx.x; col < width; col += 128) {
        const float normalized = (x[start + col] - stats.x) * stats.y;
        out[start + col] = bf16(__fmaf_rn(normalized, gamma[col], beta[col]));
    }
}
// tile-codegen:end normalization.affine_vec4 family

// tile-codegen:begin normalization.vec4_warp_vjp family (do not edit; run: zig build tile-kernel-codegen -- --write)
struct AntflyRowMoments {
    float square[4] = {}, dot[4] = {};
    __device__ void add(unsigned j, float x, float dy) {
        square[j] += x * x;
        dot[j] += dy * x;
    }
    __device__ static float sum(const float* partial) {
        float value = partial[0];
        #pragma unroll
        for (unsigned j = 1; j < 4; ++j) value += partial[j];
        return warp_sum(value);
    }
    __device__ float inverse(float factor, float eps) const {
        return rsqrtf(sum(square) * factor + eps);
    }
    __device__ float square_grad(float inv, unsigned divisor) const {
        return (-0.5f * sum(dot)) * (inv * inv * inv) / divisor;
    }
    __device__ static float grad(float x, float dy, float inv, float dsq) {
        return dy * inv + (2.0f * x) * dsq;
    }
};

// The SiLU quotient is evaluated in F32 even when the normalized
// activation and weighted product are published separately in BF16.
__device__ static float antfly_vec4_silu(float v) { return v / (1.0f + expf(-v)); }
__device__ static float antfly_vec4_rms_dy(
    const float* gate, unsigned i, float seed, float w) {
    return gate ? bf16(bf16(seed * antfly_vec4_silu(gate[i])) * w) : seed * w;
}

template<class Input>
__device__ __forceinline__ void antfly_rms_vec4(
    const Input* input, const float* weight, const float* dy, float* out,
    unsigned width, float eps, float offset, const float* gate, float* dgate) {
    const unsigned row = blockIdx.x * width;
    const unsigned first = threadIdx.x * 4;
    AntflyRowMoments moments;
    for (unsigned base = first; base < width; base += 128) {
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j) {
            const unsigned i = base + j;
            const float d = dy ? antfly_vec4_rms_dy(gate, row+i, dy[row+i], weight[i] + offset) : 0.0f;
            moments.add(j, float(input[row+i]), d);
        }
    }
    const float inv = moments.inverse(1.0f / width, eps);
    const float dsq = dy ? moments.square_grad(inv, width) : 0.0f;
    for (unsigned i = threadIdx.x; i < width; i += 32) {
        const float x = input[row+i], w = weight[i] + offset;
        const float weighted = gate ? bf16(bf16(x * inv) * w) : (x * inv) * w;
        if (dy) {
            const float d = antfly_vec4_rms_dy(gate, row+i, dy[row+i], w);
            out[row+i] = bf16(moments.grad(x, d, inv, dsq));
            if (gate) dgate[row+i] = bf16((dy[row+i] * weighted) * silu_grad(gate[row+i]));
        } else out[row+i] = bf16(gate ? weighted * antfly_vec4_silu(gate[row+i]) : weighted);
    }
}

extern "C" __global__ void antfly_rms_bf16_vec4_warp_vjp(
    const float* input, const float* weight, const float* dy, float* out,
    unsigned width, float eps, float offset, const float* gate, float* dgate) {
    antfly_rms_vec4(input, weight, dy, out, width, eps, offset, gate, dgate);
}

extern "C" __global__ void antfly_rms_bf16_input_vec4_warp_vjp(
    const __nv_bfloat16* input, const float* weight, const float* dy, float* out,
    unsigned width, float eps, float offset) {
    antfly_rms_vec4(input, weight, dy, out, width, eps, offset, nullptr, nullptr);
}

// The recurrence consumes full fragments, including a zero-padded
// suffix. Address a scalar in its warp-local accumulator layout.
__device__ static unsigned antfly_delta_fragment(unsigned t,unsigned d) {
    const unsigned tile=(t%64/16)*8+d/16, lane=(t%8)*4+d%8/2;
    return tile*256+lane*8+(d%16/8)*4+(t%16/8)*2+d%2;
}

// The packed VJP produces its seed in matrix order and its gate
// derivative directly in projection order. Keep all four lanes live.
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_silu_rms_vjp(
    const __nv_bfloat16* x, const float* w, const __nv_bfloat16* gate,
    const __nv_bfloat16* dy, __nv_bfloat16* out, __nv_bfloat16* dz,
    unsigned n, unsigned heads, float eps) {
    const unsigned t=blockIdx.x/heads, h=blockIdx.x%heads, base=threadIdx.x*4;
    const unsigned tile=(t/64*heads+h)*64*128;
    const unsigned row=blockIdx.x*128;
    AntflyRowMoments moments;
    float input[4], d[4], z[4], seed[4];
    #pragma unroll
    for(unsigned j=0;j<4;j++) {
        const unsigned c=base+j, i=row+c;
        input[j]=x[tile+antfly_delta_fragment(t,c)];
        z[j]=t<n?float(gate[i]):0;
        seed[j]=dy && t<n?float(dy[i]):0;
        d[j]=bf16(bf16(seed[j]*antfly_vec4_silu(z[j]))*w[c]);
        moments.add(j,input[j],d[j]);
    }
    const float inv=moments.inverse(1.0f/128,eps);
    const float dsq=dy?moments.square_grad(inv,128):0;
    #pragma unroll
    for(unsigned j=0;j<4;j++){
        const unsigned c=base+j,i=row+c;
        const float weighted=bf16(bf16(input[j]*inv)*w[c]);
        if(dy){
            out[tile+antfly_delta_fragment(t,c)]=t<n?moments.grad(input[j],d[j],inv,dsq):0;
            if(t<n) dz[i]=(seed[j]*weighted)*silu_grad(z[j]);
        } else if(t<n) out[i]=weighted*antfly_vec4_silu(z[j]);
    }
}

template<bool tiled,class Input, class Output, class Grad>
__device__ void antfly_depthwise_l2(
    const Input* x, const float* taps, Output* out, const Grad* grad, const Grad* dv,
    unsigned kh, unsigned vh, unsigned copies, unsigned n) {
    const unsigned heads = 2 * kh + vh, width = heads * 128;
    const unsigned head = blockIdx.x % heads, t = blockIdx.x / heads;
    const unsigned channel = head * 128 + threadIdx.x * 4;
    const unsigned start = t * width + channel;
    const unsigned repeats = head < 2 * kh ? copies : 1;
    const unsigned expanded = 2 * kh * copies + vh;
    const unsigned first = head < 2 * kh ? head * copies : head + expanded - heads;
    const unsigned base = (t * expanded + first) * 128 + threadIdx.x * 4;
    const float scale = head < kh ? 0.088388346f : 1.0f;
    float conv[4], z[4], sum[4] = {};
    AntflyRowMoments moments;
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) {
        conv[j] = tiled && t >= n ? 0.0f : bf16(antfly_causal_depthwise<true,false,false,false,4>(
            x, taps, nullptr, t, channel+j, width, 4u, 0u));
        z[j] = bf16(antfly_vec4_silu(conv[j]));
        moments.add(j, z[j], 0.0f);
    }
    const float inv = head < 2 * kh ? moments.inverse(1.0f, 1e-6f) : 1.0f;
    // Each repeated head has an independent normalization adjoint.
    // Round each contribution before summing across the repeated axis.
    for (unsigned r = 0; r < repeats; ++r) {
        const unsigned row = base + r * 128;
        if (!grad) {
            #pragma unroll
            for (unsigned j = 0; j < 4; ++j) {
                const unsigned index = tiled ?
                    ((t/64*vh+(first+r)%vh)*3+(first+r)/vh)*64*128+
                    antfly_delta_fragment(t,threadIdx.x*4+j) : row+j;
                out[index] = (z[j] * inv) * scale;
            }
            continue;
        }
        float dz[4];
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j) {
            if constexpr (tiled) {
                const unsigned index = antfly_delta_fragment(t,threadIdx.x*4+j);
                const unsigned tile = t/64*vh+(first+r)%vh;
                dz[j] = (head < 2*kh ? float(grad[(tile*2+(first+r)/vh)*64*128+index])
                                      : float(dv[tile*64*128+index])) * scale;
            } else dz[j] = grad[row+j] * scale;
            moments.dot[j] = dz[j] * z[j];
        }
        const float dsq = head < 2 * kh ? moments.square_grad(inv, 1) : 0.0f;
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j)
            sum[j] += bf16(moments.grad(z[j], dz[j], inv, dsq));
    }
    if (grad) {
        #pragma unroll
        for (unsigned j = 0; j < 4; ++j)
            out[start+j] = bf16(bf16(sum[j]) * silu_grad(conv[j]));
    }
}

extern "C" __global__ void antfly_causal_depthwise4_l2_d128_bf16_vec4_warp_vjp(
    const float* x, const float* taps, float* out, const float* grad,
    unsigned kh, unsigned vh, unsigned copies) {
    antfly_depthwise_l2<false>(x,taps,out,grad,grad,kh,vh,copies,0);
}
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_depthwise_l2_vjp(
    const __nv_bfloat16* x, const float* taps, __nv_bfloat16* out,
    const __nv_bfloat16* grad, const __nv_bfloat16* dv, unsigned kh, unsigned vh, unsigned n) {
    antfly_depthwise_l2<true>(x,taps,out,grad,dv,kh,vh,vh/kh,n);
}

template<class Storage>
__device__ void antfly_depthwise4_input(const Storage* grad, const float* taps,
        Storage* dx, int width, int n) {
    const int i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    float z=0;
    #pragma unroll
    for(int j=0;j<4 && i+j*width<n;j++) z+=float(grad[i+j*width])*taps[4*(i%width)+3-j];
    dx[i]=z;
}

extern "C" __global__ void causal_depthwise4_f32_adjoint(const float* grad, const float* taps,
        float* dx, int width, int n) {
    antfly_depthwise4_input(grad,taps,dx,width,n);
}
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_depthwise_input_vjp(const __nv_bfloat16* grad, const float* taps,
        __nv_bfloat16* dx, int width, int n) {
    antfly_depthwise4_input(grad,taps,dx,width,n);
}
// tile-codegen:end normalization.vec4_warp_vjp family

// tile-codegen:begin recurrence.delta_chunk family (do not edit; run: zig build tile-kernel-codegen -- --write)
namespace delta_chunk {
constexpr unsigned T = 64, D = 128;
static_assert(T == 64 && D == 2*T);

// One warp covers a chunk. For many independent rows, the second
// half starts with the carry from the first half before its scan.
extern "C" __global__ void antfly_delta_f32_d128_t64_prefix(
    const float* a, const float* b, const float* log_a, const float* bias,
    float2* gates, float* prefix, unsigned n, unsigned heads) {
    const unsigned h = blockIdx.x % heads, base = blockIdx.x / heads * T;
    const unsigned lane = threadIdx.x;
    __shared__ float s[T];
    #pragma unroll
    for (unsigned j = lane; j < T; j += 32) {
        const unsigned i = (base+j)*heads+h;
        float g = 0.0f;
        if (base+j < n) {
            const float v = a[i] + bias[h];
            g = -expf(log_a[h]) * (v > 20.0f ? v : log1pf(expf(v)));
            gates[i] = make_float2(expf(g), bf16(sigmoid(b[i])));
        }
        s[j] = g;
    }
    __syncwarp();
    const unsigned span = gridDim.x > 32 ? 32 : T;
    for (unsigned start = 0; start < T; start += span) {
        if (start && lane == 0) s[start] += s[start-1];
        __syncwarp();
        for (unsigned stride = 1; stride < span; stride *= 2) {
            const unsigned middle = start + 2*(lane & ~(stride-1)) + stride;
            if (lane < span/2) s[middle + lane%stride] += s[middle-1];
            __syncwarp();
        }
    }
    for (unsigned j = lane; j < T; j += 32) prefix[blockIdx.x*T+j] = s[j];
}

// Q already includes its head scale. Pad all four operands with
// zeros so a partial chunk has an identity tail in the unit solve.
extern "C" __global__ void antfly_delta_f32_d128_t64_pack_pair(
    const float* qkv, const float2* gates, float* q, float* k, float* kb, float* vb,
    float* state, float* system, float** tables, unsigned first, unsigned n, unsigned kh, unsigned vh) {
    const unsigned h = blockIdx.x/T, t = first + blockIdx.x%T, c = threadIdx.x;
    const unsigned i = blockIdx.x*D + c;
    if (first == 0) {
        state[2*i] = 0.0f;
        state[2*i+1] = 0.0f;
        if (c == 0 && blockIdx.x%T == 0) {
            tables[h] = tables[vh+h] = system + h*T*T;
            tables[2*vh+h] = kb + h*T*D;
            tables[3*vh+h] = vb + h*T*D;
        }
    }
    if (t >= n) { q[i] = k[i] = kb[i] = vb[i] = 0.0f; return; }
    const unsigned base = t*(2*kh+vh)*D + c;
    const unsigned j = base + h/(vh/kh)*D;
    const float beta = gates[t*vh+h].y;
    q[i] = qkv[j];
    k[i] = qkv[j+kh*D];
    kb[i] = k[i]*beta;
    vb[i] = qkv[base+(2*kh+h)*D]*beta;
}

// Read the state with decayed Q and beta*K, write it with K
// decayed to the chunk end. Form both causal matrices in place.
extern "C" __global__ void antfly_delta_f32_d128_t64_decay(
    const float* prefix, float* q, float* k, float* kb, float* system, float* att) {
    const unsigned row = blockIdx.x, c = threadIdx.x, i = row*D+c;
    const float* s = prefix + row/T*T;
    const float g = prefix[row], d = expf(g);
    q[i] *= d;
    kb[i] *= d;
    k[i] *= expf(s[T-1] - g);
    if (c < T) {
        const unsigned j = row*T+c;
        const float pair = c <= row%T ? expf(g - s[c]) : 0.0f;
        system[j] *= pair;
        att[j] *= pair;
    }
}

extern "C" __global__ void antfly_delta_f32_d128_t64_innovation(float* values, const float* prediction) {
    const unsigned i = blockIdx.x*D + threadIdx.x;
    values[i] -= prediction[i];
}

extern "C" __global__ void antfly_delta_f32_d128_t64_update(
    const float* inter, const float* intra, const float* prefix, const float* delta,
    float* state, float* core, unsigned first, unsigned n, unsigned heads) {
    const unsigned h = blockIdx.x/T, t = first + blockIdx.x%T, c = threadIdx.x;
    const unsigned i = blockIdx.x*D+c;
    if (t < n) core[(t*heads+h)*D+c] = (first == 0 ? 0.0f : inter[i]) + intra[i];
    if (n-first <= T) return;
    const float decay = expf(prefix[(h+1)*T-1]);
    #pragma unroll
    for (unsigned j = 2*i; j < 2*i+2; ++j) state[j] = state[j] * decay + delta[j];
}
} // namespace delta_chunk
namespace delta_adjoint {
constexpr int D = 128;
constexpr int C = 8;
static_assert(D == 128 && C == 8);

// Independent scans over eight adjacent value channels. The backward scan requires
// only the output cotangent, not the forward trajectory. Their warp
// reductions retain the four-term lane order of the tokenwise scan.
template <bool reverse, int G, int T> static __device__ __forceinline__ void scan(
    const float* __restrict__ qkv, const float2* __restrict__ gates, const float* __restrict__ dy,
    float* __restrict__ error, float* __restrict__ grad, float* __restrict__ boundary, float4* __restrict__ updates, int n, int heads, int start) {
    const int lane = threadIdx.x, c = (blockIdx.x % (D/C))*C;
    const int local = (blockIdx.x / (D/C)) / 2, h = start + local;
    const int slices = (n-1)/T, keys = heads/G;
    float states[C][4] = {};
    #pragma unroll 1
    for (int step = 0; step < n; ++step) {
        const int t = reverse ? n-1-step : step, i = t*heads+h;
        // Interleave independent channel reductions. Each dot still
        // accumulates four products per lane before the same XOR tree.
        float dots[C] = {};
        #pragma unroll
        for (int idx = 0; idx < C; ++idx) {
            const int channel = c+idx;
            float* s = states[idx];
            const int q = (t*(2*keys+heads)+h/G)*D, k = q+keys*D;
            const float2 g = gates[i];
            float sum = 0;
            #pragma unroll
            for (int j = 0; j < 4; ++j) {
                const int r = lane+32*j;
                s[j] = reverse ? s[j]+dy[i*D+channel]*qkv[q+r] : s[j]*g.x;
                sum += s[j]*qkv[k+r];
            }
            dots[idx] = sum;
        }
        #pragma unroll
        for (int shift = 16; shift; shift /= 2) {
            #pragma unroll
            for (int idx = 0; idx < C; ++idx)
                dots[idx] += __shfl_xor_sync(0xffffffff, dots[idx], shift);
        }
        #pragma unroll
        for (int idx = 0; idx < C; ++idx) {
            const int channel = c+idx;
            float* s = states[idx];
            const int row = t*(2*keys+heads);
            const int k = (row+keys+h/G)*D, v = (row+2*keys+h)*D+channel;
            const float2 g = gates[i];
            const float dot = dots[idx];
            const float value = reverse ? dot*g.y : qkv[v]-dot;
            if (lane == 0) {
                if (reverse) grad[v] = value;
                else {
                    // Publish the already rounded innovation in replay lane order.
                    // Preserve the raw error for the independent gate derivative.
                    error[i*D+channel] = value;
                    const int col = (channel/32)*32 + (channel%8)*4 + (channel%32)/8;
                    reinterpret_cast<float*>(updates)[(local*n+t)*D+col] = g.y*value;
                }
            }
            const int edge = reverse ? t : t+1;
            #pragma unroll
            for (int j = 0; j < 4; ++j) {
                const int r = lane+32*j;
                const float key = qkv[k+r];
                s[j] = reverse ? g.x*(s[j]-key*value) : s[j]+key*(g.y*value);
                // Only internal edges need storage. The exterior states are zero.
                if (edge % T == 0 && edge > 0 && edge < n) {
                    const int slot = 2*(local*slices+edge/T-1)+int(reverse);
                    boundary[(slot*D+channel)*D+r] = s[j];
                }
            }
        }
    }
}

// Compute one full 128-channel reduction per warp. Four values per lane
// implement the first two XOR stages. The final two stages fold across
// the four original warps after their partials have been rounded.
static __device__ __forceinline__ float fold(const float (&v)[4]) {
    float x = (v[0]+v[2])+(v[1]+v[3]);
    #pragma unroll
    for (int i=4; i; i/=2) x += __shfl_xor_sync(0xffffffff,x,i);
    // Preserve the first addition to zero in total(), including signed zero.
    x += 0.f;
    x += __shfl_xor_sync(0xffffffff,x,16);
    return x+__shfl_xor_sync(0xffffffff,x,8);
}
template <int G, int T> static __device__ __forceinline__ void replay(
    const float* __restrict__ qkv, const float2* __restrict__ gates,
    const float* __restrict__ dy, const float4* __restrict__ updates,
    const float* __restrict__ boundary, float* __restrict__ grad, float* __restrict__ dg,
    int n, int heads, int start) {
    const int slices = (n-1)/T, r = blockIdx.x % D, lane = threadIdx.x;
    const int tile = (blockIdx.x / D) % (slices+1);
    const int local = (blockIdx.x / D) / (slices+1);
    const int keys = heads/G, key_head = start/G+local, width = 2*keys+heads;
    // Each lane holds channels i, i+8, i+16, i+24 of the original warp.
    // Keep independent state and decay gradients for each value head.
    const int base = (lane/8)*32+lane%8;
    const bool complete = tile < n/T;
    float s[G][4], ds[G][4], previous[T][G][4];
    #pragma unroll
    for (int g = 0; g < G; ++g) {
        const int slot = 2*((local*G+g)*slices+tile);
        #pragma unroll
        for (int z = 0; z < 4; ++z) {
            const int c = base+8*z;
            s[g][z] = tile ? boundary[((slot-2)*D+c)*D+r] : 0.f;
            ds[g][z] = tile < slices ? boundary[((slot+1)*D+c)*D+r] : 0.f;
        }
    }
    #pragma unroll
    for (int j = 0; j < T; ++j) {
        const int t = tile*T+j;
        if (complete || t < n) {
            const float key = qkv[(t*width+keys+key_head)*D+r];
            #pragma unroll
            for (int g = 0; g < G; ++g) {
                const int head = local*G+g;
                const float decay = gates[t*heads+start+head].x;
                const float4 v = updates[(head*n+t)*(D/4)+lane];
                const float u[4] = {v.x,v.y,v.z,v.w};
                #pragma unroll
                for (int z = 0; z < 4; ++z) {
                    previous[j][g][z] = s[g][z];
                    s[g][z] = decay*s[g][z]+key*u[z];
                }
            }
        }
    }
    #pragma unroll
    for (int j = T-1; j >= 0; --j) {
        const int t = tile*T+j;
        if (complete || t < n) {
            const int q = (t*width+key_head)*D+r;
            const float key = qkv[q+keys*D];
            float dq[4] = {}, dk[4] = {};
            // Match the striped schedule: accumulate heads in increasing
            // order per channel, then apply the XOR tree once per key.
            #pragma unroll
            for (int g = 0; g < G; ++g) {
                const int head = local*G+g, h = start+head, i = t*heads+h;
                const float decay = gates[i].x;
                const float4 v = updates[(head*n+t)*(D/4)+lane];
                const float u[4] = {v.x,v.y,v.z,v.w};
                float da[4];
                #pragma unroll
                for (int z = 0; z < 4; ++z) {
                    const int c = base+8*z;
                    const float seed = dy[i*D+c], dv = grad[(t*width+2*keys+h)*D+c];
                    const float prev = previous[j][g][z];
                    const float d = ds[g][z]+seed*qkv[q];
                    dq[z] += s[g][z]*seed;
                    dk[z] += d*u[z]-dv*decay*prev;
                    da[z] = (d-key*dv)*prev;
                    ds[g][z] = decay*(d-key*dv);
                    s[g][z] = prev;
                }
                const float d = fold(da);
                if (lane == 0) dg[i*D+r] = d;
            }
            const float a = fold(dq), b = fold(dk);
            if (lane == 0) {
                grad[q] = a;
                grad[q+keys*D] = b;
            }
        }
    }
}
extern "C" __global__ void antfly_delta_f32_d128_t14_c8_boundaries_update4(
    const float* __restrict__ qkv, const float2* __restrict__ gates, const float* __restrict__ dy,
    float* __restrict__ error, float* __restrict__ grad, float* __restrict__ boundary, float4* __restrict__ updates, int n, int heads, int start) {
    if ((blockIdx.x / (D/C)) & 1) scan<true,1,14>(qkv,gates,dy,error,grad,boundary,updates,n,heads,start);
    else scan<false,1,14>(qkv,gates,dy,error,grad,boundary,updates,n,heads,start);
}

extern "C" __global__ void antfly_delta_f32_d128_t14_update4_warp_replay(
    const float* __restrict__ qkv, const float2* __restrict__ gates,
    const float* __restrict__ dy, const float4* __restrict__ updates,
    const float* __restrict__ boundary, float* __restrict__ grad, float* __restrict__ dg,
    int n, int heads, int start) {
    replay<1,14>(qkv,gates,dy,updates,boundary,grad,dg,n,heads,start);
}
extern "C" __global__ void antfly_delta_f32_d128_t10_g2_c8_boundaries_update4(
    const float* __restrict__ qkv, const float2* __restrict__ gates, const float* __restrict__ dy,
    float* __restrict__ error, float* __restrict__ grad, float* __restrict__ boundary, float4* __restrict__ updates, int n, int heads, int start) {
    if ((blockIdx.x / (D/C)) & 1) scan<true,2,10>(qkv,gates,dy,error,grad,boundary,updates,n,heads,start);
    else scan<false,2,10>(qkv,gates,dy,error,grad,boundary,updates,n,heads,start);
}

extern "C" __global__ void antfly_delta_f32_d128_t10_g2_update4_warp_replay(
    const float* __restrict__ qkv, const float2* __restrict__ gates,
    const float* __restrict__ dy, const float4* __restrict__ updates,
    const float* __restrict__ boundary, float* __restrict__ grad, float* __restrict__ dg,
    int n, int heads, int start) {
    replay<2,10>(qkv,gates,dy,updates,boundary,grad,dg,n,heads,start);
}
extern "C" __global__ void antfly_delta_f32_d128_t7_g3_c8_boundaries_update4(
    const float* __restrict__ qkv, const float2* __restrict__ gates, const float* __restrict__ dy,
    float* __restrict__ error, float* __restrict__ grad, float* __restrict__ boundary, float4* __restrict__ updates, int n, int heads, int start) {
    if ((blockIdx.x / (D/C)) & 1) scan<true,3,7>(qkv,gates,dy,error,grad,boundary,updates,n,heads,start);
    else scan<false,3,7>(qkv,gates,dy,error,grad,boundary,updates,n,heads,start);
}

extern "C" __global__ void antfly_delta_f32_d128_t7_g3_update4_warp_replay(
    const float* __restrict__ qkv, const float2* __restrict__ gates,
    const float* __restrict__ dy, const float4* __restrict__ updates,
    const float* __restrict__ boundary, float* __restrict__ grad, float* __restrict__ dg,
    int n, int heads, int start) {
    replay<3,7>(qkv,gates,dy,updates,boundary,grad,dg,n,heads,start);
}
} // namespace delta_adjoint
namespace delta_tile {
constexpr int T=64, D=128, N=T/16, K=D/16;
static_assert(T == 64 && D == 2*T);
using Word=unsigned;
using Tile=uint4;
__device__ int lane() { return threadIdx.x%32; }
__device__ Word pack(float x,float y) {
    __nv_bfloat162 v=__floats2bfloat162_rn(x,y);
    return *reinterpret_cast<Word*>(&v);
}
__device__ float2 unpack(Word v) { return __bfloat1622float2(*reinterpret_cast<__nv_bfloat162*>(&v)); }
__device__ Word transpose8(Word a) {
    Word b;
    asm("movmatrix.sync.aligned.m8n8.trans.b16 %0, %1;" : "=r"(b) : "r"(a));
    return b;
}
__device__ Tile tr(Tile a) { return make_uint4(transpose8(a.x),transpose8(a.z),transpose8(a.y),transpose8(a.w)); }
__device__ Tile load(const Tile* p,int i) { return p[i*32+lane()]; }
__device__ void put(Tile* p,int i,Tile x) { p[i*32+lane()]=x; }
struct Acc {
    float x[8];
    __device__ void half(Tile a,Word b,Word c,int j) {
        asm("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};"
          : "+f"(x[j]),"+f"(x[j+1]),"+f"(x[j+2]),"+f"(x[j+3])
          : "r"(a.x),"r"(a.y),"r"(a.z),"r"(a.w),"r"(b),"r"(c));
    }
    __device__ void dot(Tile a,Tile b) {
        half(a,b.x,b.z,0);
        half(a,b.y,b.w,4);
    }
    __device__ Tile cast() const {
        return make_uint4(pack(x[0],x[1]),pack(x[2],x[3]),pack(x[4],x[5]),pack(x[6],x[7]));
    }
    __device__ void scale(float a,float b) {
        #pragma unroll
        for(int j=0;j<8;j++) x[j]*=(j&2)?b:a;
    }
};
__device__ Acc expand(Tile a) {
    float2 p=unpack(a.x), q=unpack(a.y), r=unpack(a.z), s=unpack(a.w);
    return { {p.x,p.y,q.x,q.y,r.x,r.y,s.x,s.y} };
}
__device__ Tile scaled(Tile a,float u,float v) {
    Acc b=expand(a);
    b.scale(u,v);
    return b.cast();
}
__device__ int row(int j) { return lane()/4+(j&2)*4; }
__device__ int col(int j) { return lane()%4*2+(j&1)+(j&4)*2; }
__device__ float warpSum(float x) {
    #pragma unroll
    for(int i=16;i;i/=2) x+=__shfl_xor_sync(0xffffffff,x,i);
    return x;
}
// Fragment order matches the two m16n8 accumulator halves. Four warps
// build the causal matrices, one block row each. B=(I+beta L)^-1 beta.
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_triangular(const Tile* x,const float* g,const float2* gates,Tile* tape,int n,int heads) {
    int s=blockIdx.x, i=threadIdx.x/32;
    const Tile* q=x+s*3*N*K*32;
    const Tile* k=q+N*K*32;
    Tile* b=tape+s*2*N*N*32;
    Tile* r=b+N*N*32;
    g+=s*T;
    __shared__ Tile lower[N*N*32], inv[N*N*32], tmp[4*32];
    Acc diag={};
    int strong = 0;
    float beta[2];
    #pragma unroll
    for(int j=0;j<2;j++) {
        int t=s/heads*T+i*16+lane()/4+j*8;
        beta[j]=t<n?gates[t*heads+s%heads].y:0;
    }
    #pragma unroll
    for(int j=0;j<N;j++) {
        Acc l={},a={};
        if(j<=i) {
            #pragma unroll
            for(int d=0;d<K;d++){
                Tile v=load(k,j*K+d);
                l.dot(load(k,i*K+d),v);
                a.dot(load(q,i*K+d),v);
            }
            #pragma unroll
            for(int z=0;z<8;z++){
                int u=i*16+row(z),v=j*16+col(z);
                float e=u>=v?__expf(g[u]-g[v]):0;
                l.x[z]*=u>v?-e:0;
                a.x[z]*=e;
                strong += fabsf(l.x[z])*beta[(z/2)%2] > 0.375f;
            }
        }
        if(i==j) diag=l;
        put(lower,i*N+j,l.cast());
        put(r,i*N+j,a.cast());
        put(inv,i*N+j,Tile{});
    }
    // Keep the policy word outside the matrices. Count strongly
    // coupled pairs across the complete chunk, including a short tail.
    __shared__ int counts[N];
    const int count = int(warpSum(float(strong)));
    if (!lane()) counts[i] = count;
    __syncthreads();
    if (!threadIdx.x)
        reinterpret_cast<int*>(tape+gridDim.x*2*N*N*32)[s] =
            counts[0]+counts[1]+counts[2]+counts[3] >= 32;

    // Each lane solves one column of the unit lower diagonal block.
    // Repeated keys make powers of the strict lower part large, even
    // when the inverse is well conditioned. Keep substitution in FP32.
    __shared__ float diagonal[N][16][16];
    diag.scale(beta[0], beta[1]);
    #pragma unroll
    for (int z = 0; z < 8; ++z)
        diagonal[i][row(z)][col(z)] = diag.x[z];
    __syncwarp();
    if (lane() < 16) {
        float column[16];
        #pragma unroll
        for (int u = 0; u < 16; ++u) {
            float value = u == lane() ? 1.f : 0.f;
            #pragma unroll
            for (int v = 0; v < u; ++v)
                value = fmaf(diagonal[i][u][v], column[v], value);
            column[u] = value;
        }
        __syncwarp(0xffff);
        #pragma unroll
        for (int u = 0; u < 16; ++u)
            diagonal[i][u][lane()] = column[u];
    }
    __syncwarp();
    Acc sum;
    #pragma unroll
    for (int z = 0; z < 8; ++z)
        sum.x[z] = diagonal[i][row(z)][col(z)];
    #pragma unroll
    for(int z=0;z<8;z++) {
        int t=s/heads*T+i*16+col(z);
        sum.x[z]*=t<n?gates[t*heads+s%heads].y:0;
    }
    put(inv,i*N+i,sum.cast());
    __syncthreads();
    if(i%2) {
        Acc mid={},block={};
        mid.dot(load(lower,i*N+i-1),tr(load(inv,(i-1)*N+i-1)));
        block.dot(sum.cast(),tr(mid.cast()));
        put(inv,i*N+i-1,block.cast());
    }
    __syncthreads();
    int u=i/2,v=i%2;
    Acc mid={},block={};
    #pragma unroll
    for(int j=0;j<2;j++) mid.dot(load(lower,(2+u)*N+j),tr(load(inv,j*N+v)));
    put(tmp,i,mid.cast());
    __syncthreads();
    #pragma unroll
    for(int j=0;j<2;j++) block.dot(load(inv,(2+u)*N+2+j),tr(load(tmp,j*2+v)));
    put(inv,(2+u)*N+v,block.cast());
    __syncthreads();
    #pragma unroll
    for(int j=0;j<N;j++) put(b,i*N+j,load(inv,i*N+j));
}
// A cluster of nearly parallel keys and slow decay can make the read
// and write terms in the prefix derivative almost cancel. For such a
// chunk keep the same stripe and state registers but apply the rank-one
// updates directly. The unused B/R span holds the low BF16 part of Y.
// For the reverse pass use the state inner-product identity
//   <S_prev,H_prev> - <S,H> = <Y,dY> - <V,dV>.
// The final chunk edge is added exactly as for the matrix schedule.
template<bool reverse>
__device__ __forceinline__ void coupled(
        Acc (&state)[K], const Tile* q, const Tile* k, const Tile* seed,
        Tile* updates, Tile* low, Tile* output, const float2* gates, float2* partial,
        int s, int v, int heads, int n) {
    const int base = s / heads * T, length = min(T, n - base);
    const auto* query = reinterpret_cast<const __nv_bfloat16*>(q);
    const auto* key = reinterpret_cast<const __nv_bfloat16*>(k);
    const auto* value = key + T*D;
    const auto* dy = reinterpret_cast<const __nv_bfloat16*>(seed);
    auto* result = reinterpret_cast<__nv_bfloat16*>(output);
    auto* residual = reinterpret_cast<__nv_bfloat16*>(low);
    auto* update = reinterpret_cast<__nv_bfloat16*>(updates);
    #pragma unroll 1
    for (int step = 0; step < T; ++step) {
        const int t = reverse ? T-1-step : step;
        const bool valid = t < length;
        const float2 gate = valid ? gates[(base+t)*heads+s%heads] : make_float2(1.f,0.f);
        float products[4] = {}, inputs[4];
        #pragma unroll
        for (int j = 0; j < 4; ++j) {
            int offset = antfly_delta_fragment(t, v*16+col((j/2)*4+j%2));
            inputs[j] = reverse ? float(dy[s*T*D+offset]) : float(value[offset]);
        }
        #pragma unroll
        for (int d = 0; d < K; ++d) {
            #pragma unroll
            for (int z = 0; z < 8; ++z) {
                int offset = antfly_delta_fragment(t, d*16+row(z));
                int j = (z/4)*2+z%2;
                float& x = state[d].x[z];
                x = reverse ? fmaf(query[offset], inputs[j], x) : x*gate.x;
                products[j] = fmaf(x, key[offset], products[j]);
            }
        }
        #pragma unroll
        for (int j = 0; j < 4; ++j) {
            #pragma unroll
            for (int m = 16; m >= 4; m /= 2)
                products[j] += __shfl_xor_sync(0xffffffff, products[j], m);
            products[j] = gate.y * (reverse ? products[j] : inputs[j]-products[j]);
        }
        float y[4] = {};
        #pragma unroll
        for (int d = 0; d < K; ++d) {
            #pragma unroll
            for (int z = 0; z < 8; ++z) {
                int offset = antfly_delta_fragment(t, d*16+row(z));
                int j = (z/4)*2+z%2;
                float& x = state[d].x[z];
                x = fmaf(key[offset], reverse ? -products[j] : products[j], x);
                if (reverse) x *= gate.x;
                else y[j] = fmaf(x, query[offset], y[j]);
            }
        }
        float dg = 0;
        #pragma unroll
        for (int j = 0; j < 4; ++j) {
            int offset = antfly_delta_fragment(t, v*16+col((j/2)*4+j%2));
            if (!reverse) {
                #pragma unroll
                for (int m = 16; m >= 4; m /= 2)
                    y[j] += __shfl_xor_sync(0xffffffff, y[j], m);
            }
            if (lane() < 4) {
                update[s*T*D+offset] = products[j];
                if (reverse) {
                    float out = float(result[s*T*D+offset]) + float(residual[offset]);
                    dg += out*inputs[j] - float(value[offset])*products[j];
                } else {
                    result[s*T*D+offset] = y[j];
                    residual[offset] = y[j]-bf16(y[j]);
                }
            }
        }
        if (reverse) {
            dg = warpSum(dg);
            if (!lane()) partial[(s*T+t)*K+v].x = dg;
        }
    }
}

// Value stripes are independent. Only the D x D state crosses a chunk
// boundary. Keep its running sum in FP32 and publish BF16 snapshots.
template<bool reverse>
__device__ void sweep(const Tile* x,const float* prefix,Tile* tape,const Tile* seed,
                     const float2* gates,float2* partial,int n,
                     Tile* updates,Tile* edges,Tile* output,int chunks,int heads) {
    int id=blockIdx.x*(blockDim.x/32)+threadIdx.x/32,h=id/K,v=id%K;
    Acc state[K]={};
    for(int it=0;it<chunks;it++){
        int s=(reverse?chunks-1-it:it)*heads+h;
        const Tile* q=x+s*3*N*K*32;
        const Tile* k=q+N*K*32;
        const Tile* b=tape+s*2*N*N*32;
        const Tile* r=b+N*N*32;
        const float* g=prefix+s*T;
        float end=g[T-1];
        if (it) {
            #pragma unroll
            for (int d=0;d<K;d++) put(edges,(s*K+d)*K+v,state[d].cast());
        }
        const int* flags = reinterpret_cast<const int*>(tape+chunks*heads*2*N*N*32);
        if (flags[s]) {
            coupled<reverse>(state,q,k,seed,updates,tape+s*2*N*N*32,output,gates,partial,s,v,heads,n);
            continue;
        }
        Tile rhs[N],u[N];
        #pragma unroll
        for(int i=0;i<N;i++){
            Acc p={};
            if(it) {
                #pragma unroll
                for(int d=0;d<K;d++){
                    Tile mat=state[d].cast();
                    p.dot(load(k,i*K+d),tr(mat));
                }
                float a=g[i*16+row(0)],c=g[i*16+row(2)];
                p.scale(reverse?__expf(end-a):-__expf(a),reverse?__expf(end-c):-__expf(c));
            }
            if(reverse) {
                #pragma unroll
                for(int j=0;j<N;j++) p.dot(tr(load(r,j*N+i)),tr(load(seed,(s*N+j)*K+v)));
            } else {
                Acc val=expand(load(k,(N+i)*K+v));
                #pragma unroll
                for(int z=0;z<8;z++) p.x[z]+=val.x[z];
            }
            rhs[i]=p.cast();
        }
        #pragma unroll
        for(int i=0;i<N;i++) {
            Acc a={};
            #pragma unroll
            for(int j=0;j<N;j++) a.dot(reverse?tr(load(b,j*N+i)):load(b,i*N+j),tr(rhs[j]));
            u[i]=a.cast();
            put(updates,(s*N+i)*K+v,u[i]);
        }
        if(!reverse) {
            #pragma unroll
            for(int i=0;i<N;i++){
                Acc y={};
                if(it) {
                    #pragma unroll
                    for(int d=0;d<K;d++) y.dot(load(q,i*K+d),tr(state[d].cast()));
                    y.scale(__expf(g[i*16+row(0)]),__expf(g[i*16+row(2)]));
                }
                #pragma unroll
                for(int j=0;j<N;j++) y.dot(load(r,i*N+j),tr(u[j]));
                put(output,(s*N+i)*K+v,y.cast());
            }
        }
        if(it+1==chunks) break;
        float e=__expf(end);
        #pragma unroll
        for(int d=0;d<K;d++){
            state[d].scale(e,e);
            #pragma unroll
            for(int i=0;i<N;i++){
                float a=g[i*16+row(0)],c=g[i*16+row(2)];
                Tile key=load(k,i*K+d);
                if(reverse){
                    float l=__expf(a),m=__expf(c);
                    state[d].dot(tr(scaled(load(q,i*K+d),l,m)),tr(load(seed,(s*N+i)*K+v)));
                    key=scaled(key,-l,-m);
                } else key=scaled(key,__expf(end-a),__expf(end-c));
                state[d].dot(tr(key),tr(u[i]));
            }
        }
    }
}
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_state(const Tile* x,const float* g,Tile* tape,Tile* u,Tile* edges,Tile* y,int chunks,int heads,const float2* gates,int n) {
    sweep<false>(x,g,tape,nullptr,gates,nullptr,n,u,edges,y,chunks,heads);
}
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_state_vjp(const Tile* x,const float* g,Tile* tape,const Tile* seed,Tile* dv,Tile* dh,int chunks,int heads,const float2* gates,int n,Tile* y,float2* partial) {
    sweep<true>(x,g,tape,seed,gates,partial,n,dv,dh,y,chunks,heads);
}
// C = tril(dY U^T * E), J = -strict_tril(dV U^T * E).
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_pairs_vjp(const Tile* seed,const Tile* u,const Tile* dv,const float* prefix,Tile* pairs) {
    int id=blockIdx.x*(blockDim.x/32)+threadIdx.x/32;
    int s=id/(N*N),i=id/N%N,j=id%N;
    Acc c={},a={};
    if(i>=j) {
        #pragma unroll
        for(int d=0;d<K;d++) {
            Tile v=load(u,(s*N+j)*K+d);
            c.dot(load(seed,(s*N+i)*K+d),v);
            a.dot(load(dv,(s*N+i)*K+d),v);
        }
        #pragma unroll
        for(int z=0;z<8;z++){
            int l=s*T+i*16+row(z),r=s*T+j*16+col(z);
            float e=l>=r?__expf(prefix[l]-prefix[r]):0;
            c.x[z]*=e;
            a.x[z]*=l>r?-e:0;
        }
    }
    put(pairs,(2*s*N+i)*N+j,c.cast());
    put(pairs,((2*s+1)*N+i)*N+j,a.cast());
}
// One CTA owns 16 tokens over the whole key axis. Split dK into the
// write and read terms: only the former negates the local log prefix.
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_qk_vjp(const Tile* x,const float* prefix,const Tile* seed,const Tile* u,const Tile* dv,
                    const Tile* state,const Tile* dh,const Tile* pairs,Tile* grad,float2* partial,int chunks,int heads,const Tile* tape) {
    int s=blockIdx.x/N,i=blockIdx.x%N,d=threadIdx.x/32;
    const Tile* c=pairs+s*2*N*N*32;
    const Tile* a=c+N*N*32;
    const Tile* q=x+s*3*N*K*32;
    const Tile* k=q+N*K*32;
    const float* g=prefix+s*T;
    int r=(s*N+i)*K;
    Acc dq={},read={},write={};
    float edge=0;
    if(s>=heads) {
        #pragma unroll
        for(int j=0;j<K;j++){
            Tile h=load(state,(s*K+d)*K+j);
            dq.dot(load(seed,r+j),h);
            read.dot(load(dv,r+j),h);
            if(i==0){
                Acc p=expand(h),w=expand(load(dh,((s-heads)*K+d)*K+j));
                #pragma unroll
                for(int z=0;z<8;z++) edge+=p.x[z]*w.x[z];
            }
        }
        float l=__expf(g[i*16+row(0)]),m=__expf(g[i*16+row(2)]);
        dq.scale(l,m);
        read.scale(-l,-m);
    }
    if(s/heads+1<chunks) {
        #pragma unroll
        for(int j=0;j<K;j++) write.dot(load(u,r+j),load(dh,(s*K+d)*K+j));
        write.scale(__expf(g[T-1]-g[i*16+row(0)]),__expf(g[T-1]-g[i*16+row(2)]));
    }
    #pragma unroll
    for(int j=0;j<N;j++){
        Tile key=load(k,j*K+d);
        dq.dot(load(c,i*N+j),tr(key));
        read.dot(load(a,i*N+j),tr(key));
        write.dot(tr(load(c,j*N+i)),tr(load(q,j*K+d)));
        write.dot(tr(load(a,j*N+i)),tr(key));
    }
    Acc query=expand(load(q,i*K+d)),key=expand(load(k,i*K+d));
    Acc update=expand(load(u,r+d)),value=expand(load(dv,r+d));
    float dg[2]={},db[2]={};
    #pragma unroll
    for(int z=0;z<8;z++){
        dg[z/2%2]+=query.x[z]*dq.x[z]+key.x[z]*(read.x[z]-write.x[z]);
        db[z/2%2]+=update.x[z]*value.x[z];
        read.x[z]+=write.x[z];
    }
    put(grad,(s*2*N+i)*K+d,dq.cast());
    put(grad,((s*2+1)*N+i)*K+d,read.cast());
    if(i==0 && s>=heads){
        edge=warpSum(edge);
        if(!lane()) partial[chunks*heads*T*K+(s-heads)*K+d]=make_float2(edge,0);
    }
    #pragma unroll
    for(int j=0;j<2;j++){
        #pragma unroll
        for(int m=2;m;m/=2) {
            dg[j]+=__shfl_xor_sync(0xffffffff,dg[j],m);
            db[j]+=__shfl_xor_sync(0xffffffff,db[j],m);
        }
        if (lane()%4==0) {
            const int* flags = reinterpret_cast<const int*>(tape+chunks*heads*2*N*N*32);
            const int slot = (blockIdx.x*16+row(j*2))*K+d;
            if (!flags[s]) partial[slot].x = dg[j];
            partial[slot].y = db[j];
        }
    }
}
extern "C" __global__ void antfly_delta_bf16_d128_t64_m16_gates_vjp(const float2* partial,const float2* gates,float* dg,float* db,
        const float* input,const float* log_a,const float* bias,int n,int heads) {
    int s=blockIdx.x,l=threadIdx.x,base=s/heads*T;
    __shared__ float p[T];
    float a=0,b=0;
    #pragma unroll
    for(int d=0;d<K;d++){
        float2 x=partial[(s*T+l)*K+d];
        a+=x.x;
        b+=x.y;
        if(l==T-1 && base+T<n) a+=partial[(gridDim.x*T+s)*K+d].x;
    }
    p[l]=a;
    __syncthreads();
    #pragma unroll
    for(int m=1;m<T;m*=2) {
        if(l+m<T) a+=p[l+m];
        __syncthreads();
        p[l]=a;
        __syncthreads();
    }
    if(base+l<n){
        int t=(base+l)*heads+s%heads;
        float beta=gates[t].y;
        // dV = beta * dU, U = beta * error. Divide sequentially to
        // avoid underflow in beta squared. A zero sigmoid is saturated.
        const float grad=beta>0?(b/beta)/beta:0;
        if(input){
            const int h=s%heads;
            const float x=input[t]+bias[h];
            dg[t]=bf16(a*(-expf(log_a[h]))*(x>20?1.f:sigmoid(x)));
            db[t]=sigmoid_grad_bf16(bf16(grad),beta);
        } else {
            dg[t]=a;
            db[t]=grad;
        }
    }
}
} // namespace delta_tile
// tile-codegen:end recurrence.delta_chunk family

// tile-codegen:begin reduce.rotary.grouped_bf16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
static __constant__ float antfly_axial_a[] = { 1e0f, 5.6234133e-1f, 3.1622776e-1f, 1.7782794e-1f, 1e-1f, 5.623413e-2f, 3.162278e-2f, 1.7782794e-2f, 1e-2f, 5.6234132e-3f, 3.1622779e-3f, 1.7782794e-3f, 1e-3f, 5.623413e-4f, 3.162278e-4f, 1.7782794e-4f, };
static __constant__ float antfly_axial_b[] = { 1e0f, 5.994842e-1f, 3.5938138e-1f, 2.1544345e-1f, 1.2915497e-1f, 7.742636e-2f, 4.6415884e-2f, 2.7825594e-2f, 1.6681006e-2f, 1e-2f, 5.9948415e-3f, 3.5938139e-3f, 2.1544343e-3f, 1.2915498e-3f, 7.742636e-4f, 4.6415895e-4f, 2.7825593e-4f, 1.668101e-4f, };
static __device__ float antfly_grouped_phase(
    const unsigned* positions, unsigned token_count, unsigned chunk, unsigned d,
    unsigned head_dim, float theta, unsigned section_height, unsigned section_width) {
    const unsigned chunks_per_token = 1;
    const float freq_scale = 1.0f;
    unsigned int rotary_pairs = head_dim / 2u;
    unsigned int pair = d < rotary_pairs ? d : d - rotary_pairs;
    unsigned int axis = 0u;
    if ((pair % 3u) == 1u && pair < section_height * 3u) {
        axis = 1u;
    } else if ((pair % 3u) == 2u && pair < section_width * 3u) {
        axis = 2u;
    }
    unsigned int token = chunk / chunks_per_token;
    unsigned int position = positions[axis * token_count + token];
    float exponent = (2.0f * (float)pair) / (float)head_dim;
    float frequency = 1.0f / powf(theta, exponent);
    float angle = (float)position * freq_scale * frequency;
    return angle;
}

extern "C" __global__ void antfly_rotary_grouped_heads_bf16(
    const float* x, float* y, const unsigned* positions,
    unsigned n, unsigned heads, unsigned repeat, unsigned dim, unsigned rotary,
    float theta, int height, unsigned width, unsigned inverse) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= n * heads * dim) return;
    const unsigned d = i % dim, h = (i / dim) % heads, t = i / (dim * heads);
    const unsigned first = (h * repeat * n + t) * dim + d;
    const int half_dim = (int)rotary / 2;
    const int shift = d < rotary / 2 ? half_dim : -half_dim;
    float u = 0.0f, v = 0.0f;
    for (unsigned j = 0; j < (inverse ? repeat : 1u); ++j) {
        const unsigned k = inverse ? first + j * n * dim : i;
        u += x[k];
        if (d < rotary) v += x[k + shift];
    }
    if (d < rotary) {
        const float partner = (shift > 0) != (inverse != 0) ? -v : v;
        if (height < 0) {
            // Axial rotation keeps both products in F32. Reproduce the
            // host frequency table's F32 power and separate reciprocal.
            const unsigned axis_width = rotary / 4, pair = d % half_dim;
            const unsigned freq = pair % axis_width;
            const float frequency = rotary == 64 ? antfly_axial_a[freq] : antfly_axial_b[freq];
            const float a = positions[(pair / axis_width) * n + t] * frequency;
            u = u * cosf(a) + partner * sinf(a);
        } else {
            const float a = antfly_grouped_phase(positions, n, t, d, rotary, theta, height, width);
            u = bf16(bf16(u) * bf16(cosf(a))) + bf16(bf16(partner) * bf16(sinf(a)));
        }
    }
    if (inverse) y[i] = bf16(u);
    else for (unsigned j = 0; j < repeat; ++j) y[first + j * n * dim] = bf16(u);
}
// tile-codegen:end reduce.rotary.grouped_bf16 family

// tile-codegen:begin projection.gated_bf16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// The GEMMs already publish BF16 pairs. Consume and produce that layout
// directly, including both cotangents, without staging through F32 arrays.
extern "C" __global__ void antfly_silu_product_bf16_pair_vjp(
        const __nv_bfloat162* gate, const __nv_bfloat162* up, const __nv_bfloat162* dy,
        __nv_bfloat162* out, __nv_bfloat162* other, unsigned pairs) {
    const unsigned i = blockIdx.x*blockDim.x + threadIdx.x;
    if (i >= pairs) return;
    const float2 x = __bfloat1622float2(gate[i]), y = __bfloat1622float2(up[i]);
    const float2 act = make_float2(bf16(x.x*sigmoid(x.x)), bf16(x.y*sigmoid(x.y)));
    if (dy) {
        const float2 g = __bfloat1622float2(dy[i]);
        other[i] = __floats2bfloat162_rn(g.x*act.x, g.y*act.y);
        out[i] = __floats2bfloat162_rn(bf16(g.x*y.x)*silu_grad(x.x), bf16(g.y*y.y)*silu_grad(x.y));
    } else {
        out[i] = __floats2bfloat162_rn(act.x*y.x, act.y*y.y);
    }
}

extern "C" __global__ void antfly_add_round_bf16_f32(const float* x, const float* y, float* out, unsigned n) {
    const unsigned i = blockIdx.x*blockDim.x + threadIdx.x;
    if (i < n) out[i] = bf16(x[i]+y[i]);
}

// Add a packed projection directly to a residual. The residual is
// wide at the embedding boundary and packed between decoder blocks.
extern "C" __global__ void antfly_add_bf16_pair_residual(
    const void* residual, const __nv_bfloat162* projection, void* out,
    unsigned pairs, unsigned read_packed, unsigned write_packed) {
    const unsigned i = blockIdx.x*blockDim.x + threadIdx.x;
    if (i >= pairs) return;
    const float2 x = read_packed
        ? __bfloat1622float2(static_cast<const __nv_bfloat162*>(residual)[i])
        : static_cast<const float2*>(residual)[i];
    const float2 y = __bfloat1622float2(projection[i]);
    const __nv_bfloat162 sum = __floats2bfloat162_rn(x.x+y.x, x.y+y.y);
    if (write_packed) static_cast<__nv_bfloat162*>(out)[i] = sum;
    else static_cast<float2*>(out)[i] = __bfloat1622float2(sum);
}
// tile-codegen:end projection.gated_bf16 family

// tile-codegen:begin training.exp_rows family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Arithmetic profile for ordered FP32 exponentiation before BF16 publication.
// Adapted from Zig 0.17 compiler_rt/exp.zig (exp_f32), derived from musl.
// Copyright (c) Zig contributors. Copyright (c) 2005-2020 Rich Felker et al.
// The MIT License (Expat)
//
// Copyright (c) Zig contributors
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.
// Keep each range reduction and polynomial operation separately rounded.
// Even one BF16 midpoint crossing can redirect subsequent top-k selections.
static __device__ float ordered_exp_f32(float x) {
    const unsigned magnitude = __float_as_uint(x) & 0x7fffffffU;
    if (magnitude <= 0x39000000U) return 1.0f + x;
    if (magnitude >= 0x42aeac50U) {
        if (isnan(x)) return x;
        if (x > 0 && magnitude >= 0x42b17218U) return INFINITY;
        if (x < 0 && magnitude >= 0x42cff1b5U) return 0;
    }
    int k = 0;
    float hi = x, lo = 0;
    if (magnitude > 0x3eb17218U) {
        k = magnitude > 0x3f851592U
            ? __float2int_rz(x * 1.4426950216f + copysignf(0.5f, x))
            : (x < 0 ? -1 : 1);
        hi -= k * 6.9314575195e-1f;
        lo = k * 1.4286067653e-6f;
        x = hi - lo;
    }
    const float square = x * x;
    const float c = x - square * (1.6666625440e-1f - square * 2.7667332906e-3f);
    const float y = 1.0f + (x * c / (2.0f - c) - lo + hi);
    return ldexpf(y, k);
}
// tile-codegen:end training.exp_rows family

// tile-codegen:begin training.token_rows_f32.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_thd_score_f32(
    float *out, const float *x, const float *y,
    unsigned n, unsigned h, unsigned kv, unsigned d, unsigned causal) {
    constexpr bool scores=true, trans=false;
    const unsigned width = scores ? n : d;
    const unsigned xtiles=(width+15)/16, ytiles=(n+15)/16;
    const unsigned head=blockIdx.x/(xtiles*ytiles), group=h/kv;
    const unsigned tx=threadIdx.x%16, ty=threadIdx.x/16;
    const unsigned i=blockIdx.x/xtiles%ytiles*16+ty, j=blockIdx.x%xtiles*16+tx;
    __shared__ float a[16][17], b[16][17];
    float sum=0;
    // Dot products use a single FMA chain. Value contractions round the
    // product before the add, in token then query-head order for dK/dV.
    const unsigned inner=scores ? d : (trans ? n*group : n);
    for(unsigned t=0;t<inner;t+=16) {
        const unsigned u=t+tx, v=t+ty;
        const unsigned q=trans ? (u/group*h+head*group+u%group) : i*h+head;
        const unsigned z=trans ? (v/group*h+head*group+v%group) : v*kv+head/group;
        a[ty][tx]=(i<n && u<inner) ? x[trans ? q*n+i : q*inner+u] : 0;
        b[ty][tx]=(j<width && v<inner) ? y[scores ? (j*kv+head/group)*d+v : z*d+j] : 0;
        __syncthreads();
        #pragma unroll
        for(unsigned k=0;k<16;++k) {
            if constexpr(scores) sum=__fmaf_rn(a[ty][k],b[k][tx],sum);
            else sum=__fadd_rn(sum,__fmul_rn(a[ty][k],b[k][tx]));
        }
        __syncthreads();
    }
    if(i>=n || j>=width) return;
    const unsigned index=(i*(trans ? kv : h)+head)*width+j;
    if(trans) out[index]+=sum;
    else out[index]=(scores && causal && j>i) ? -INFINITY : sum;
}
// tile-codegen:end training.token_rows_f32.0 family

// tile-codegen:begin training.token_rows_f32.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_thd_context_f32(
    float *out, const float *x, const float *y,
    unsigned n, unsigned h, unsigned kv, unsigned d, unsigned causal) {
    constexpr bool scores=false, trans=false;
    const unsigned width = scores ? n : d;
    const unsigned xtiles=(width+15)/16, ytiles=(n+15)/16;
    const unsigned head=blockIdx.x/(xtiles*ytiles), group=h/kv;
    const unsigned tx=threadIdx.x%16, ty=threadIdx.x/16;
    const unsigned i=blockIdx.x/xtiles%ytiles*16+ty, j=blockIdx.x%xtiles*16+tx;
    __shared__ float a[16][17], b[16][17];
    float sum=0;
    // Dot products use a single FMA chain. Value contractions round the
    // product before the add, in token then query-head order for dK/dV.
    const unsigned inner=scores ? d : (trans ? n*group : n);
    for(unsigned t=0;t<inner;t+=16) {
        const unsigned u=t+tx, v=t+ty;
        const unsigned q=trans ? (u/group*h+head*group+u%group) : i*h+head;
        const unsigned z=trans ? (v/group*h+head*group+v%group) : v*kv+head/group;
        a[ty][tx]=(i<n && u<inner) ? x[trans ? q*n+i : q*inner+u] : 0;
        b[ty][tx]=(j<width && v<inner) ? y[scores ? (j*kv+head/group)*d+v : z*d+j] : 0;
        __syncthreads();
        #pragma unroll
        for(unsigned k=0;k<16;++k) {
            if constexpr(scores) sum=__fmaf_rn(a[ty][k],b[k][tx],sum);
            else sum=__fadd_rn(sum,__fmul_rn(a[ty][k],b[k][tx]));
        }
        __syncthreads();
    }
    if(i>=n || j>=width) return;
    const unsigned index=(i*(trans ? kv : h)+head)*width+j;
    if(trans) out[index]+=sum;
    else out[index]=(scores && causal && j>i) ? -INFINITY : sum;
}
// tile-codegen:end training.token_rows_f32.1 family

// tile-codegen:begin training.token_rows_f32.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_thd_grouped_adjoint_f32(
    float *out, const float *x, const float *y,
    unsigned n, unsigned h, unsigned kv, unsigned d, unsigned causal) {
    constexpr bool scores=false, trans=true;
    const unsigned width = scores ? n : d;
    const unsigned xtiles=(width+15)/16, ytiles=(n+15)/16;
    const unsigned head=blockIdx.x/(xtiles*ytiles), group=h/kv;
    const unsigned tx=threadIdx.x%16, ty=threadIdx.x/16;
    const unsigned i=blockIdx.x/xtiles%ytiles*16+ty, j=blockIdx.x%xtiles*16+tx;
    __shared__ float a[16][17], b[16][17];
    float sum=0;
    // Dot products use a single FMA chain. Value contractions round the
    // product before the add, in token then query-head order for dK/dV.
    const unsigned inner=scores ? d : (trans ? n*group : n);
    for(unsigned t=0;t<inner;t+=16) {
        const unsigned u=t+tx, v=t+ty;
        const unsigned q=trans ? (u/group*h+head*group+u%group) : i*h+head;
        const unsigned z=trans ? (v/group*h+head*group+v%group) : v*kv+head/group;
        a[ty][tx]=(i<n && u<inner) ? x[trans ? q*n+i : q*inner+u] : 0;
        b[ty][tx]=(j<width && v<inner) ? y[scores ? (j*kv+head/group)*d+v : z*d+j] : 0;
        __syncthreads();
        #pragma unroll
        for(unsigned k=0;k<16;++k) {
            if constexpr(scores) sum=__fmaf_rn(a[ty][k],b[k][tx],sum);
            else sum=__fadd_rn(sum,__fmul_rn(a[ty][k],b[k][tx]));
        }
        __syncthreads();
    }
    if(i>=n || j>=width) return;
    const unsigned index=(i*(trans ? kv : h)+head)*width+j;
    if(trans) out[index]+=sum;
    else out[index]=(scores && causal && j>i) ? -INFINITY : sum;
}
// tile-codegen:end training.token_rows_f32.2 family

// tile-codegen:begin training.token_rows_f32.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Match Zig's f32 tanh and expm1 (musl, MIT license reproduced with
// ordered_exp_f32). Only tanh calls this helper, with -0.511 <= x <= 20.
// Keeping the low correction avoids rounding GELU across BF16 midpoints.
static __device__ float tanh_expm1_f32(float x) {
    const unsigned mag=__float_as_uint(fabsf(x));
    if(mag<0x33000000U) return x;
    int k=0;
    float c=0;
    if(mag>0x3eb17218U) {
        k=mag<0x3f851592U ? (x<0 ? -1 : 1) : __float2int_rz(x*1.4426950216f+0.5f);
        const float hi=x-k*6.9313812256e-1f, lo=k*9.0580006145e-6f;
        x=hi-lo;
        c=(hi-x)-lo;
    }
    const float half_x=0.5f*x, square=x*half_x;
    const float r=1+square*(-3.3333212137e-2f+square*1.5807170421e-3f);
    const float t=3-r*half_x;
    float e=square*((r-t)/(6-x*t));
    if(!k) return x-(x*e-square);
    e=(x*(e-c)-c)-square;
    if(k==-1) return 0.5f*(x-e)-0.5f;
    if(k==1) return x<-0.25f ? -2*(e-(x+0.5f)) : 1+2*(x-e);
    const float inv=__uint_as_float((127-k)<<23);
    return (k<23 ? x-e+(1-inv) : x-(e+inv)+1)*__uint_as_float((127+k)<<23);
}

static __device__ float ordered_tanh_f32(float x) {
    const unsigned mag=__float_as_uint(fabsf(x));
    if(mag<0x00800000U || isnan(x)) return x;
    if(mag>0x41200000U) return copysignf(1.f,x);
    const bool small=mag<=0x3e82c578U;
    const float t=tanh_expm1_f32((small ? -2 : 2)*fabsf(x));
    return copysignf(mag>0x3f0c9f54U ? 1-2/(t+2) : t/(t+2),x);
}

// Same series and termination as tile.vmath.erfF64, rounded once to FP32.
static __device__ float ordered_erf_f32(double x) {
    if(fabs(x)>5) return copysignf(1.f,float(x));
    double term=x, sum=x;
    for(int n=1;n<=401 && (n<=4 || fabs(term)>1e-17*fabs(sum));++n) {
        term*=-x*x/n;
        sum+=term/(2*n+1);
    }
    return float(sum*2/1.7724538509055159);
}

extern "C" __global__ void antfly_scaled_gate_f32_vjp(
    float *dst,const float *x,const float *dy,unsigned n,float scale,unsigned op) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    float z=x[i]*scale, y=z, d=scale;
    if(op==0 || op==1) {
        float s=1/(1+ordered_exp_f32(-z));
        y=op ? z*s : s;
        d=scale*s*(op ? 1+z*(1-s) : 1-s);
    } else if(op==3) {
        float a=sqrtf(fmaxf(fabsf(z),1e-6f));
        y=copysignf(a,z);
        d=fabsf(z)<1e-6f ? 0.f : scale*0.5f/a;
    } else if(op==4) {
        const float h=ordered_tanh_f32(0.79788456f*z*(1+0.044715f*z*z));
        y=0.5f*z*(1+h);
        d=0.5f*scale*(1+h+z*(1-h*h)*0.79788456f*(1+0.134145f*z*z));
    } else if(op==5) {
        const float h=0.5f*(1+ordered_erf_f32(z*0.70710678f));
        y=z*h;
        if(dy) d=scale*(h+z*0.39894228f*ordered_exp_f32(-0.5f*z*z));
    }
    if(dy) dst[i]+=dy[i]*d;
    else dst[i]=y;
}
// tile-codegen:end training.token_rows_f32.3 family

// tile-codegen:begin training.token_rows_f32.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_broadcast_product_f32_vjp(
    float *out,const float *a,const float *b,unsigned n,unsigned cols,unsigned k,unsigned block,unsigned reverse,float scale) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    float value=(a ? a[i] : scale)*b[(i/cols)*k+i%cols/block%k];
    if(reverse) out[i]+=value;
    else out[i]=value;
}
// tile-codegen:end training.token_rows_f32.4 family

// tile-codegen:begin training.token_rows_f32.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_reduce_blocks_f32(
    float *out,const float *x,const float *dy,unsigned n,unsigned cols,unsigned k,unsigned block,float scale) {
    unsigned j=blockIdx.x*blockDim.x+threadIdx.x;
    if(j>=n) return;
    unsigned row=j/k*cols;
    float sum=0.f;
    for(unsigned i=row+j%k*block;i<row+cols;i+=block*k)
        for(unsigned t=i;t<min(i+block,row+cols);++t) sum+=x[t]*(dy ? dy[t] : scale);
    if(dy) out[j]+=sum;
    else out[j]=sum;
}
// tile-codegen:end training.token_rows_f32.5 family

// tile-codegen:begin training.token_rows_f32.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_strided_rows_f32_vjp(
    float *dst,const float *src,unsigned n,unsigned cols,unsigned offset,unsigned width,unsigned reverse) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    unsigned j=i/width*cols+offset+i%width;
    if(reverse) dst[j]+=src[i];
    else dst[i]=src[j];
}
// tile-codegen:end training.token_rows_f32.6 family

// tile-codegen:begin training.token_rows_f32.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Reduced-angle polynomials from Zig compiler_rt/trig.zig and
// rem_pio2f.zig (musl, MIT license reproduced with ordered_exp_f32).
// Evaluate both components once per pair, then round before rotation.
static __device__ float2 ordered_sincos_f32(float angle) {
    const unsigned mag=__float_as_uint(angle)&0x7fffffff;
    if(mag<0x39800000) return make_float2(angle,1.f);
    if(mag>=0x4dc90fdb) {
        float2 sc;
        sincosf(angle,&sc.x,&sc.y);
        return sc;
    }
    const int q=__double2int_rn(double(angle)*6.36619772367581382433e-01);
    const double x=mag<=0x40e231d5
        ? double(angle)-q*1.57079632679489661923
        : double(angle)-q*1.57079631090164184570-q*1.58932547735281966916e-08;
    const double z=x*x, w=z*z, cube=x*z;
    const double s0=-0x15555554cbac77.0p-55, s1=0x111110896efbb2.0p-59;
    const double s2=-0x1a00f9e2cae774.0p-65, s3=0x16cd878c3b46a7.0p-71;
    const double c0=-0x1ffffffd0c5e81.0p-54, c1=0x155553e1053a42.0p-57;
    const double c2=-0x16c087e80f1e27.0p-62, c3=0x199342e0ee5069.0p-68;
    const float sn=float((x+cube*(s0+z*s1))+cube*w*(s2+z*s3));
    const float cs=float(((1.+z*c0)+w*c1)+w*z*(c2+z*c3));
    const float s=(q&1) ? cs : sn, c=(q&1) ? sn : cs;
    return make_float2((q&2) ? -s : s, ((q+1)&2) ? -c : c);
}
extern "C" __global__ void antfly_rotary_angles_thd_f32_vjp(
    float *dst,const float *src,const float *angles,unsigned n,unsigned heads,unsigned dim,unsigned half_width,unsigned reverse) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    unsigned d=i%dim;
    float z=src[i];
    if(d<2*half_width) {
        if(d>=half_width) return;
        const float2 sc=ordered_sincos_f32(angles[i/dim/heads*half_width+d]);
        const float s=reverse ? -sc.x : sc.x, c=sc.y;
        const float partner=src[i+half_width];
        const float other=partner*c+z*s;
        z=z*c-partner*s;
        if(reverse) dst[i+half_width]+=other;
        else dst[i+half_width]=other;
    }
    if(reverse) dst[i]+=z;
    else dst[i]=z;
}
// tile-codegen:end training.token_rows_f32.7 family

// tile-codegen:begin training.token_rows_f32.8 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_causal_depthwise_dilated_f32_vjp(
    float *dst,const float *src,const float *w,unsigned n,unsigned width,unsigned taps,unsigned dilation,unsigned reverse) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n) return;
    float z=0.f;
    for(unsigned t=0;t<taps;++t) {
        unsigned tap=reverse ? taps-1-t : t;
        unsigned shift=(taps-1-tap)*dilation*width;
        unsigned j=reverse ? i+shift : i-shift;
        if(j<n) z+=src[j]*w[i%width*taps+tap];
    }
    if(reverse) dst[i]+=z;
    else dst[i]=z;
}
// tile-codegen:end training.token_rows_f32.8 family

// tile-codegen:begin training.token_rows_f32.9 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_periodic_f32(
    float *out,const float *a,const float *b,unsigned n,unsigned period,float scale) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i<n) out[i]=(a ? a[i] : 0.f)+scale*b[i%period];
}
// tile-codegen:end training.token_rows_f32.9 family

// tile-codegen:begin training.token_rows_f32.10 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_route_topk_rows_f32_vjp(
    unsigned *ids,float *out,const float *in,unsigned width,unsigned k,unsigned reverse) {
    unsigned base=blockIdx.x*width, row=blockIdx.x*k;
    if(reverse) {
        for(unsigned i=threadIdx.x;i<k;i+=blockDim.x) out[base+ids[row+i]]+=in[row+i];
        return;
    }
    __shared__ float scores[256];
    unsigned t=threadIdx.x;
    scores[t]=t<width ? in[base+t] : -INFINITY;
    __syncthreads();
    if(t==0) for(unsigned i=0;i<k;++i) {
        unsigned best=0;
        for(unsigned j=1;j<width;++j) if(scores[j]>scores[best]) best=j;
        ids[row+i]=best;
        out[row+i]=scores[best];
        scores[best]=-INFINITY;
    }
}
// tile-codegen:end training.token_rows_f32.10 family

// tile-codegen:begin training.token_rows_f32.11 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Preserve the serial FP32 mean and variance of the host reference at
// BF16 projection boundaries. Lanes share the statistics for both passes.
extern "C" __global__ void antfly_row_norm_ordered_f32_vjp(
    const float *x,const float *w,const float *b,const float *dy,float *out,
    unsigned width,float epsilon,float offset) {
    const unsigned row=(blockIdx.x*gridDim.y+blockIdx.y)*width;
    w+=blockIdx.y*width;
    __shared__ float mean, inv, center, corr;
    const float scale=__fdiv_rn(1.f,float(width));
    if(threadIdx.x==0) {
        float m=0.f, sq=0.f;
        if(b) {
            for(unsigned i=0;i<width;++i) m+=x[row+i];
            m*=scale;
        }
        for(unsigned i=0;i<width;++i) {
            const float v=x[row+i]-m;
            sq+=v*v;
        }
        mean=m;
        inv=__fdiv_rn(1.f,__fsqrt_rn(sq*scale+epsilon));
        // Match the forward reduction order in the adjoint too. Scale
        // the combined correction once, after summing the full row.
        if(dy) {
            float sum=0.f,dot=0.f;
            for(unsigned i=0;i<width;++i) {
                const float d=dy[row+i]*(w[i]+offset);
                if(b) sum+=d;
                dot+=d*((x[row+i]-m)*inv);
            }
            center=sum;
            corr=dot;
        }
    }
    __syncthreads();
    for(unsigned i=threadIdx.x;i<width;i+=blockDim.x) {
        const float z=(x[row+i]-mean)*inv;
        if(dy) out[row+i]+=inv*(dy[row+i]*(w[i]+offset)-(corr*z+center)*scale);
        else out[row+i]=z*(w[i]+offset)+(b ? b[i] : 0.f);
    }
}
// tile-codegen:end training.token_rows_f32.11 family

// tile-codegen:begin training.token_rows_f32.12 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Scale before subtracting the maximum. Sum rounded exponentials in
// token order. The adjoint contracts the saved context with its seed.
extern "C" __global__ void antfly_thd_softmax_f32_ordered_vjp(
    float *x,const float *p,const float *out,const float *dy,
    unsigned n,unsigned width,float scale) {
    const unsigned lane=threadIdx.x, row=blockIdx.x;
    x+=row*n;
    __shared__ float tmp[256];
    if(p) {
        if(!lane) {
            float center=0;
            for(unsigned i=0;i<width;++i)
                center=__fmaf_rn(out[row*width+i],dy[row*width+i],center);
            tmp[0]=center;
        }
        __syncthreads();
        for(unsigned i=lane;i<n;i+=256) x[i]=scale*p[row*n+i]*(x[i]-tmp[0]);
        return;
    }
    float m=-INFINITY;
    for(unsigned i=lane;i<n;i+=256) m=fmaxf(m,x[i]*scale);
    tmp[lane]=m;
    for(unsigned k=128;k;k>>=1) {
        __syncthreads();
        if(lane<k) tmp[lane]=fmaxf(tmp[lane],tmp[lane+k]);
    }
    __syncthreads();
    for(unsigned i=lane;i<n;i+=256) x[i]=ordered_exp_f32(x[i]*scale-tmp[0]);
    __syncthreads();
    if(!lane) {
        float sum=0;
        for(unsigned i=0;i<n;++i) sum=__fadd_rn(sum,x[i]);
        tmp[0]=sum;
    }
    __syncthreads();
    for(unsigned i=lane;i<n;i+=256) x[i]=__fdiv_rn(x[i],tmp[0]);
}
// tile-codegen:end training.token_rows_f32.12 family
