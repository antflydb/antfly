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

#include <math.h>
#include "../kernels/row_program.cuh"
// tile-codegen:begin activation.bf16_publication.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
__device__ __forceinline__ unsigned short antfly_activation_round_bf16(float x) {
    unsigned bits=__float_as_uint(x);
    return (unsigned short)((bits+0x7fffu+((bits>>16)&1u))>>16);
}
// tile-codegen:end activation.bf16_publication.0 family
// tile-codegen:begin normalization.heads family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_head_rms_silu_f16_d128(
    half* out,const float* input,const float* z,const float* weight,float eps) {
    const unsigned d=threadIdx.x, i=blockIdx.x*128+d;
    __shared__ float sums[4];
    const float x=input[i], w=weight[d];
    const float sum=antfly_row_warp_sum(x*x);
    if((d&31)==0)sums[d>>5]=sum;
    __syncthreads();
    if(d==0)sums[0]=rsqrtf((sums[0]+sums[1]+sums[2]+sums[3])/128.f+eps);
    __syncthreads();
    const float scale=sums[0], gate=z[i];
    out[i]=__float2half_rn((x * scale * w)*(gate / (1.0f + expf(-gate))));
}
extern "C" __global__ void antfly_head_sigmoid_product_f16_d256(
    half* out,const float* input,const float* packed) {
    const unsigned i=blockIdx.x*256+threadIdx.x;
    const float gate=packed[blockIdx.x*512+256+threadIdx.x];
    out[i]=__float2half_rn(input[i]*(1.0f / (1.0f + expf(-gate))));
}
extern "C" __global__ void antfly_head_rms_partial_rope_d256(
    float* out,const float* input,const float* weight,const unsigned* positions,
    unsigned token_count,unsigned chunks_per_token,unsigned stride,unsigned head_dim,
    unsigned section_height,unsigned section_width,float theta,float eps,float offset) {
    const unsigned chunk=blockIdx.x,d=threadIdx.x;
    __shared__ float partial[256];
    const float x=input[chunk*stride+d];
    const float scale=antfly_row_rms_tree_inverse(256,eps,partial,[&](unsigned){return x;});
    const float w=offset==0.f?weight[d]:__fadd_rn(weight[d],offset);
    float value=x * scale * w;
    __syncthreads();
    partial[d]=value;
    __syncthreads();
    if(d<head_dim){
    const float freq_scale=1.f;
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
    float s=sinf(angle),c=cosf(angle);
    float left=partial[pair],right=partial[rotary_pairs+pair];
    value=d<rotary_pairs?left*c-right*s:left*s+right*c;
    }
    out[chunk*256+d]=value;
}
// tile-codegen:end normalization.heads family
// tile-codegen:begin statistics.register_softmax family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_softmax_strided_f16_4096(
    half* out,const float* scores,unsigned keys,unsigned stride,float scale) {
    const unsigned base=blockIdx.x*stride, lane=threadIdx.x;
    __shared__ float partial[256];
    float* const planes[]={partial};
    float x[16],v[]={-3.402823466e38f};
    #pragma unroll
    for(unsigned j=0;j<16;j++){
        const unsigned col=lane+256*j;
        x[j]=col<keys?scores[base+col]*scale:-3.402823466e38f;
        v[0]=fmaxf(v[0],x[j]);
    }
    antfly_row_warp_finish_256<1,true>(v,planes);
    const float maximum=partial[0];
    __syncthreads();
    v[0]=0.f;
    #pragma unroll
    for(unsigned j=0;j<16;j++){
        x[j]=lane+256*j<keys?expf(x[j]-maximum):0.f;
        v[0]+=x[j];
    }
    antfly_row_warp_finish_256<1>(v,planes);
    #pragma unroll
    for(unsigned j=0;j<16;j++){
        const unsigned col=lane+256*j;
        if(col<stride)out[base+col]=col<keys?__float2half_rn(x[j]/partial[0]):__float2half_rn(0.f);
    }
}
extern "C" __global__ void antfly_softmax_strided_f16_8192(
    half* out,const float* scores,unsigned keys,unsigned stride,float scale) {
    const unsigned base=blockIdx.x*stride, lane=threadIdx.x;
    __shared__ float partial[256];
    float* const planes[]={partial};
    float x[32],v[]={-3.402823466e38f};
    #pragma unroll
    for(unsigned j=0;j<32;j++){
        const unsigned col=lane+256*j;
        x[j]=col<keys?scores[base+col]*scale:-3.402823466e38f;
        v[0]=fmaxf(v[0],x[j]);
    }
    antfly_row_warp_finish_256<1,true>(v,planes);
    const float maximum=partial[0];
    __syncthreads();
    v[0]=0.f;
    #pragma unroll
    for(unsigned j=0;j<32;j++){
        x[j]=lane+256*j<keys?expf(x[j]-maximum):0.f;
        v[0]+=x[j];
    }
    antfly_row_warp_finish_256<1>(v,planes);
    #pragma unroll
    for(unsigned j=0;j<32;j++){
        const unsigned col=lane+256*j;
        if(col<stride)out[base+col]=col<keys?__float2half_rn(x[j]/partial[0]):__float2half_rn(0.f);
    }
}
// tile-codegen:end statistics.register_softmax family
// tile-codegen:begin projection.gated family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_silu_product_f32_bf16(
    unsigned short* out,const float* gate,const float* up,unsigned count) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;if(i>=count)return;
    const float g=gate[i];
    const float value=g / (1.0f + expf(-g)) * up[i];
    out[i]=antfly_activation_round_bf16(value);
}
extern "C" __global__ void antfly_silu_product_strided_f16(
    half* out,const float* gate,const float* up,unsigned cols,unsigned stride) {
    const unsigned col=blockIdx.x*blockDim.x+threadIdx.x;
    if(col>=cols)return;
    const unsigned i=blockIdx.y*cols+col;
    const float g=gate[i];
    out[blockIdx.y*stride+col]=__float2half_rn(g / (1.0f + expf(-g)) * up[i]);
}
// tile-codegen:end projection.gated family
// tile-codegen:begin activation.bf16_publication.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_packed_silu_product_f32_bf16(
    unsigned short* out,const float* joined,unsigned rows,unsigned dim) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;if(i>=rows*dim)return;
    const unsigned row=i/dim,col=i%dim;
    const float g=joined[row*(2*dim)+col];
    const float value=(g/(1.f+expf(-g)))*joined[row*(2*dim)+dim+col];
    out[i]=antfly_activation_round_bf16(value);
}
// tile-codegen:end activation.bf16_publication.1 family

// tile-codegen:begin normalization.narrow family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_rms_tree_bf16(
    unsigned short* out, const float* input, const float* raw_weight,
    unsigned rows, unsigned dim, float eps, float weight_offset) {
    unsigned row=blockIdx.x;if(row>=rows)return;
    unsigned tid=threadIdx.x,base=row*dim;
    __shared__ float partial[256];
    const float scale=antfly_row_rms_tree_inverse(dim,eps,partial,[&](unsigned i){return input[base+i];});
    for(unsigned i=tid;i<dim;i+=blockDim.x){
        const float w=weight_offset==0.f?raw_weight[i]:__fadd_rn(raw_weight[i],weight_offset);
        out[base+i]=antfly_activation_round_bf16(input[base+i] * scale * w);
    }
}
extern "C" __global__ void antfly_rms_tree_f16(
    half* out, const float* input, const float* raw_weight,
    unsigned rows, unsigned dim, float eps, float weight_offset) {
    unsigned row=blockIdx.x;if(row>=rows)return;
    unsigned tid=threadIdx.x,base=row*dim;
    __shared__ float partial[256];
    const float scale=antfly_row_rms_tree_inverse(dim,eps,partial,[&](unsigned i){return input[base+i];});
    for(unsigned i=tid;i<dim;i+=blockDim.x){
        const float w=weight_offset==0.f?raw_weight[i]:__fadd_rn(raw_weight[i],weight_offset);
        out[base+i]=__float2half_rn(input[base+i] * scale * w);
    }
}
// tile-codegen:end normalization.narrow family

// tile-codegen:begin activation.bf16_publication.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Experimental BF16 projection policy: consume compact projection outputs
// directly rather than widening gate/up only to narrow their product again.
extern "C" __global__ void antfly_silu_product_bf16(
    unsigned short* out,const unsigned short* gate,const unsigned short* up,unsigned count) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;if(i>=count)return;
    const float g=__uint_as_float((unsigned)gate[i]<<16);
    const float u=__uint_as_float((unsigned)up[i]<<16);
    out[i]=antfly_activation_round_bf16((g/(1.f+expf(-g)))*u);
}
// tile-codegen:end activation.bf16_publication.2 family
// tile-codegen:begin activation.bf16_publication.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_bf16_residual_add_f32(
    float* out,const unsigned short* projected,const float* residual,unsigned count) {
    unsigned i=blockIdx.x*blockDim.x+threadIdx.x;if(i>=count)return;
    out[i]=__uint_as_float((unsigned)projected[i]<<16)+residual[i];
}
// tile-codegen:end activation.bf16_publication.3 family
