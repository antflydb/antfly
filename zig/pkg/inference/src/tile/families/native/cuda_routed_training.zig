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

//! Stable device grouping and packed forward and transposed BF16 tiles.
pub const source_0 =
    \\// One block builds stable expert order and the inverse reduction slots.
    \\// Each expert owns its ordered runs of at most eight routes.
    \\extern "C" __global__ void antfly_group_routes_stable8(
    \\    unsigned *order, unsigned *slots, uint4 *runs, const unsigned *ids,
    \\    unsigned routes, unsigned top, unsigned experts) {
    \\    __shared__ unsigned counts[256], starts[256], tiles[256];
    \\    const unsigned lane=threadIdx.x;
    \\    unsigned count=0;
    \\    for(unsigned i=0;i<routes;++i) count+=ids[i]==lane;
    \\    counts[lane]=count;
    \\    __syncthreads();
    \\    if(!lane) {
    \\        unsigned offset=0, tile=1;
    \\        for(unsigned i=0;i<experts;++i) {
    \\            starts[i]=offset;
    \\            tiles[i]=tile;
    \\            offset+=counts[i];
    \\            tile+=(counts[i]+7)/8;
    \\        }
    \\        runs[0]=make_uint4(tile-1,0,0,0);
    \\    }
    \\    __syncthreads();
    \\    if(lane<experts && count) {
    \\        unsigned pos=starts[lane];
    \\        for(unsigned i=0;i<routes;++i) if(ids[i]==lane) {
    \\            order[pos]=i;
    \\            slots[i]=pos++;
    \\        }
    \\        for(unsigned i=0;i<count;i+=8)
    \\            runs[tiles[lane]+i/8]=make_uint4(lane,starts[lane]+i,min(8u,count-i),0);
    \\    }
    \\    __syncthreads();
    \\    for(unsigned base=lane*top;base<routes;base+=blockDim.x*top) {
    \\        for(unsigned j=1;j<top;++j) {
    \\            unsigned v=slots[base+j], i=j;
    \\            while(i && slots[base+i-1]>v) {
    \\                slots[base+i]=slots[base+i-1];
    \\                --i;
    \\            }
    \\            slots[base+i]=v;
    \\        }
    \\    }
    \\}
    \\
;
pub const source_1 =
    \\namespace antfly_route_training {
    \\struct Matrix {
    \\    const uint8_t *values, *scales;
    \\    const float *outer;
    \\};
    \\__device__ __forceinline__ unsigned pair(const Matrix& w, unsigned pos, float factor) {
    \\    const float s=antfly_nvfp4::e4m3(w.scales[pos/16]);
    \\    const float2 x=__half22float2(static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(w.values[pos/2],__NV_E2M1)));
    \\    auto v=__floats2bfloat162_rn((x.x*s)*factor,(x.y*s)*factor);
    \\    return *reinterpret_cast<unsigned*>(&v);
    \\}
    \\__device__ __forceinline__ unsigned transpose(unsigned x) {
    \\    unsigned y;
    \\    asm("movmatrix.sync.aligned.m8n8.trans.b16 %0, %1;" : "=r"(y) : "r"(x));
    \\    return y;
    \\}
    \\// One warp owns 16 output features for up to eight routes. Keep K
    \\// serial across fragments. Transpose the same rounded weights for dX.
    \\template<bool Back>
    \\__device__ void product(float *dst, const unsigned *src, const Matrix *bank,
    \\                        const uint4 *runs, unsigned in, unsigned out) {
    \\    if(blockIdx.y>=runs[0].x) return;
    \\    const uint4 run=runs[blockIdx.y+1];
    \\    const unsigned row=16*(blockIdx.x*4+threadIdx.x/32);
    \\    if(row>=out) return;
    \\    const Matrix w=bank[run.x];
    \\    const float factor=*w.outer;
    \\    const unsigned lane=threadIdx.x%32, i=lane/4, j=lane%4*2;
    \\    const unsigned stride=Back ? out : in;
    \\    const unsigned *x=src+((run.y+(i<run.z ? i : 0))*in+j)/2;
    \\    float a=0,b=0,c=0,d=0;
    \\    for(unsigned t=0;t<in;t+=16) {
    \\        const unsigned p=Back ? (t+i)*stride+row+j : (row+i)*stride+t+j;
    \\        unsigned m=pair(w,p,factor), n=pair(w,p+8*stride,factor);
    \\        unsigned r=pair(w,p+8,factor), s=pair(w,p+8*stride+8,factor);
    \\        if constexpr(Back) {
    \\            unsigned tmp=n;
    \\            m=transpose(m); n=transpose(r); r=transpose(tmp); s=transpose(s);
    \\        }
    \\        asm("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};"
    \\            : "+f"(a),"+f"(b),"+f"(c),"+f"(d)
    \\            : "r"(m),"r"(n),"r"(r),"r"(s),"r"(x[t/2]),"r"(x[t/2+4]));
    \\    }
    \\    unsigned z=(run.y+j)*out+row+i;
    \\    if(j<run.z) {dst[z]=a;dst[z+8]=c;}
    \\    if(j+1<run.z) {dst[z+out]=b;dst[z+out+8]=d;}
    \\}
    \\}
    \\extern "C" __global__ void antfly_grouped_e2m1_bf16_to_f32_m16n8k16(
    \\    float *dst, const unsigned *src, const antfly_route_training::Matrix *bank,
    \\    const uint4 *runs, unsigned in, unsigned out, unsigned backward) {
    \\    if(backward) antfly_route_training::product<true>(dst,src,bank,runs,in,out);
    \\    else antfly_route_training::product<false>(dst,src,bank,runs,in,out);
    \\}
    \\
;
