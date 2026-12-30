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
    \\        // The plan caps routes at 65535. Pack group size and local tile index.
    \\        for(unsigned i=0;i<count;i+=8)
    \\            runs[tiles[lane]+i/8]=make_uint4(lane,starts[lane]+i,min(8u,count-i),count|((i/8)<<16));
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
    \\// One lane holds a 2x2 fragment of a 16x8 output tile. Transpose the
    \\// same rounded BF16 weights for the input adjoint.
    \\struct Fragment {
    \\    float a,b,c,d;
    \\    __device__ void add(Fragment x) {
    \\        a=__fadd_rn(a,x.a); b=__fadd_rn(b,x.b);
    \\        c=__fadd_rn(c,x.c); d=__fadd_rn(d,x.d);
    \\    }
    \\};
    \\
    \\template<bool Back>
    \\struct Tile {
    \\    const Matrix w;
    \\    const unsigned *x;
    \\    unsigned row,stride,i,j;
    \\    float factor;
    \\
    \\    __device__ __forceinline__ void step(Fragment& f,unsigned t) const {
    \\        const unsigned p=Back ? (t+i)*stride+row+j : (row+i)*stride+t+j;
    \\        unsigned m=pair(w,p,factor), n=pair(w,p+8*stride,factor);
    \\        unsigned r=pair(w,p+8,factor), s=pair(w,p+8*stride+8,factor);
    \\        if constexpr(Back) {
    \\            unsigned tmp=n;
    \\            m=transpose(m); n=transpose(r); r=transpose(tmp); s=transpose(s);
    \\        }
    \\        asm("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};"
    \\            : "+f"(f.a),"+f"(f.b),"+f"(f.c),"+f"(f.d)
    \\            : "r"(m),"r"(n),"r"(r),"r"(s),"r"(x[t/2]),"r"(x[t/2+4]));
    \\    }
    \\
    \\    __device__ Fragment serial(unsigned begin,unsigned end) const {
    \\        Fragment f={};
    \\        for(unsigned t=begin;t<end;t+=16) step(f,t);
    \\        return f;
    \\    }
    \\
    \\    // Stripes partition each period of K fragments. Fully unroll only
    \\    // the inner period so accumulators stay in registers.
    \\    template<int Stripes,int Period>
    \\    __device__ Fragment striped(unsigned in,unsigned phase=0) const {
    \\        Fragment f[Stripes]={};
    \\        for(unsigned t=0;t<in;t+=16*Period) {
    \\            #pragma unroll
    \\            for(int s=0;s<Period;++s) step(f[s%Stripes],t+16*s);
    \\        }
    \\        if constexpr(Stripes==4) {
    \\            if(phase==2) {f[1].add(f[2]); f[1].add(f[0]); f[1].add(f[3]); return f[1];}
    \\            f[0].add(phase==1 ? f[1] : f[3]);
    \\            f[0].add(phase==1 ? f[3] : f[2]);
    \\            f[0].add(phase==1 ? f[2] : f[1]);
    \\        } else if constexpr(Stripes==3) {
    \\            if(phase==2) {f[1].add(f[2]); f[1].add(f[0]); return f[1];}
    \\            f[0].add(phase==1 ? f[2] : f[1]);
    \\            f[0].add(phase==1 ? f[1] : f[2]);
    \\        } else f[0].add(f[1]);
    \\        return f[0];
    \\    }
    \\
    \\    // SM121 ordered profile for 2048 x 512 gated experts. Count is
    \\    // the whole expert group, including runs outside the current CTA.
    \\    // Each interval selects an observed accumulation order, independent
    \\    // of runtime library choices. Other widths use the serial entry.
    \\    __device__ Fragment ordered(unsigned in,unsigned descriptor) const {
    \\        // Reduction order can rotate between successive eight-row tiles
    \\        // within a group. Index phases relative to the expert, not the grid.
    \\        const unsigned count=descriptor&65535u, tile=descriptor>>16;
    \\        const unsigned phase24=tile%3, phase32=tile%4%3;
    \\        if(in==2048) {
    \\            if(count<=16) {
    \\                Fragment f={};
    \\                #pragma unroll 1
    \\                for(unsigned t=0;t<2048;t+=256) f.add(serial(t,t+256));
    \\                return f;
    \\            }
    \\            if(count<=64) return striped<3,8>(in);
    \\            if(count<=(Back?72:96)) return striped<4,4>(in,phase24);
    \\            if(count<=128) {
    \\                if constexpr(Back) {
    \\                    if(count<=80) return striped<3,8>(in);
    \\                    return striped<3,4>(in,phase32);
    \\                }
    \\                return striped<3,8>(in,phase32);
    \\            }
    \\            if(count<=160 || (!Back && count>=361 && count<=400)) return striped<2,2>(in);
    \\            if(!Back && count>=188 && count<=192) return striped<3,8>(in,phase32);
    \\        } else {
    \\            if(count>=17 && count<=24) return striped<4,4>(in,phase24);
    \\            if(count>=25 && count<=32) return striped<3,4>(in,phase32);
    \\            if(Back && count==60) {
    \\                const unsigned phase=(row&16) ? ((tile&1) ? 0 : 2) : tile&1;
    \\                return striped<3,4>(in,phase);
    \\            }
    \\            if(!Back && count>=73 && count<=80) return striped<2,2>(in);
    \\        }
    \\        return serial(0,in);
    \\    }
    \\};
    \\
    \\// A singleton is a matrix-vector product. Lanes visit contiguous strips
    \\// at a fixed pitch, then reduce in descending powers of two.
    \\template<bool Back,int Block,int Lanes>
    \\__device__ void vectorProduct(float *dst,const unsigned *src,Matrix w,unsigned row,unsigned in,unsigned out) {
    \\    const unsigned lane=threadIdx.x%Lanes;
    \\    const float factor=*w.outer;
    \\    // Each warp owns 16 outputs. In the transposed product a lane
    \\    // consumes its whole contiguous strip of output pairs so we only
    \\    // decode each packed byte once. Keep the original K order per lane.
    \\    constexpr int Width=Back ? 16/(32/Lanes) : 1;
    \\    const unsigned first=row+Width*(threadIdx.x%32/Lanes);
    \\    for(unsigned col=first;col<row+16;col+=Width*(32/Lanes)) {
    \\        float sums[Width]={};
    \\        #pragma unroll 1
    \\        for(unsigned base=lane*Block;base<in;base+=Block*Lanes) {
    \\            constexpr int Unroll=Back ? 1 : 4;
    \\            #pragma unroll Unroll
    \\            for(unsigned i=base;i<base+Block;++i) {
    \\                const float b=__uint_as_float((src[i/2]>>((i&1)*16))<<16);
    \\                if constexpr(Back) {
    \\                    #pragma unroll
    \\                    for(int j=0;j<Width;j+=2) {
    \\                        const unsigned packed=pair(w,i*out+col+j,factor);
    \\                        sums[j]=__fmaf_rn(__uint_as_float(packed<<16),b,sums[j]);
    \\                        sums[j+1]=__fmaf_rn(__uint_as_float(packed&0xffff0000u),b,sums[j+1]);
    \\                    }
    \\                } else {
    \\                    const unsigned packed=pair(w,col*in+(i&~1u),factor);
    \\                    const float a=__uint_as_float((packed>>((i&1)*16))<<16);
    \\                    sums[0]=__fmaf_rn(a,b,sums[0]);
    \\                }
    \\            }
    \\        }
    \\        #pragma unroll
    \\        for(int j=0;j<Width;++j) {
    \\            float sum=sums[j];
    \\            for(int offset=Lanes/2;offset;offset/=2)
    \\                sum=__fadd_rn(sum,__shfl_down_sync(0xffffffff,sum,offset,Lanes));
    \\            if(!lane) dst[col+j]=sum;
    \\        }
    \\    }
    \\}
    \\
    \\template<bool Back,bool Ordered>
    \\__device__ void product(float *dst, const unsigned *src, const Matrix *bank,
    \\                        const uint4 *runs, unsigned in, unsigned out) {
    \\    if(blockIdx.y>=runs[0].x) return;
    \\    const uint4 run=runs[blockIdx.y+1];
    \\    const unsigned row=16*(blockIdx.x*4+threadIdx.x/32);
    \\    if(row>=out) return;
    \\    const Matrix w=bank[run.x];
    \\    if constexpr(Ordered) {
    \\        if(run.w==1) {
    \\            dst+=run.y*out;
    \\            src+=run.y*in/2;
    \\            if constexpr(Back) {
    \\                if(in==2048) vectorProduct<true,64,16>(dst,src,w,row,in,out);
    \\                else vectorProduct<true,4,32>(dst,src,w,row,in,out);
    \\            } else {
    \\                if(in==2048) vectorProduct<false,1,32>(dst,src,w,row,in,out);
    \\                else vectorProduct<false,16,32>(dst,src,w,row,in,out);
    \\            }
    \\            return;
    \\        }
    \\    }
    \\    const unsigned lane=threadIdx.x%32, i=lane/4, j=lane%4*2;
    \\    const unsigned *x=src+((run.y+(i<run.z ? i : 0))*in+j)/2;
    \\    const Tile<Back> tile={w,x,row,Back ? out : in,i,j,*w.outer};
    \\    const Fragment f=Ordered ? tile.ordered(in,run.w) : tile.serial(0,in);
    \\    unsigned z=(run.y+j)*out+row+i;
    \\    if(j<run.z) {dst[z]=f.a;dst[z+8]=f.c;}
    \\    if(j+1<run.z) {dst[z+out]=f.b;dst[z+out+8]=f.d;}
    \\}
    \\}
    \\extern "C" __global__ void antfly_grouped_e2m1_bf16_to_f32_m16n8k16(
    \\    float *dst, const unsigned *src, const antfly_route_training::Matrix *bank,
    \\    const uint4 *runs, unsigned in, unsigned out, unsigned backward) {
    \\    if(backward) antfly_route_training::product<true,false>(dst,src,bank,runs,in,out);
    \\    else antfly_route_training::product<false,false>(dst,src,bank,runs,in,out);
    \\}
    \\extern "C" __global__ void antfly_grouped_e2m1_bf16_to_f32_m16n8k16_ordered(
    \\    float *dst, const unsigned *src, const antfly_route_training::Matrix *bank,
    \\    const uint4 *runs, unsigned in, unsigned out, unsigned backward) {
    \\    if(backward) antfly_route_training::product<true,true>(dst,src,bank,runs,in,out);
    \\    else antfly_route_training::product<false,true>(dst,src,bank,runs,in,out);
    \\}
    \\
;
