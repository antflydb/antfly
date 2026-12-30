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

//! Chunked gated delta rule with grouped value heads at key width 128 for CUDA
//! (`grouped_delta_chunk`): a 32-token WY prepare (F32 lower-triangular solve,
//! F16 operands for the tensor-core products) and a chunk scan, or one fused
//! 16-token kernel, each for two or three value heads per key head.
//!
//! Tile codegen writes this source to
//! `pkg/inference/src/ops/cuda/prototypes/grouped_delta_chunk.cu`;
//! `scripts/regen_cuda_standalone.py` builds `grouped_delta_chunk.ptx` (CUDA 13.0,
//! compute_80, default FMA contraction).

pub const cuda_source =
    \\#include <cuda_fp16.h>
    \\#include <mma.h>
    \\using namespace nvcuda;
    \\struct ChunkDeltaParams {
    \\    const float *conv, *gates;
    \\    half *w, *attention, *scaled_k;
    \\    float *u, *decay;
    \\    float *state, *out;
    \\    unsigned tokens, heads;
    \\};
    \\// WY representation of 32 rank-one recurrent updates. Chunks and heads are
    \\// independent here; the lower-triangular solve retains F32 arithmetic.
    \\template<unsigned ValueHeadsPerKey>
    \\__device__ __forceinline__ void prepare_delta_chunk(ChunkDeltaParams p) {
    \\    unsigned chunk=blockIdx.x, head=blockIdx.y, tid=threadIdx.x, warp=tid/32;
    \\    unsigned first=chunk*32, length=min(32u,p.tokens-first), width=p.heads*128;
    \\    unsigned key_width=width/ValueHeadsPerKey, channels=2*key_width+width;
    \\    unsigned key_offset=(head/ValueHeadsPerKey)*128+tid;
    \\    unsigned base=(chunk*p.heads+head)*32;
    \\    // The fully unrolled triangular solve retains previous rows in
    \\    // registers; shared memory holds only the two tensor-core dot products.
    \\    __shared__ __align__(32) half k[32*128],q[32*128];
    \\    __shared__ __align__(32) float qk[32*32];
    \\    __shared__ __align__(32) float kk[32*32];
    \\    __shared__ float g[32], beta[32], cumulative[32];
    \\    for(unsigned t=0;t<32;++t) {
    \\        unsigned index=(first+t)*channels+key_offset;
    \\        k[t*128+tid]=__float2half_rn(t<length ? p.conv[index+key_width] : 0.f);
    \\        q[t*128+tid]=__float2half_rn(t<length ? p.conv[index] : 0.f);
    \\    }
    \\    if(tid<32) {
    \\        g[tid]=tid<length ? p.gates[(first+tid)*width+head*128] : 1.f;
    \\        beta[tid]=tid<length ? p.gates[(first+tid)*width+head*128+1] : 0.f;
    \\    }
    \\    __syncthreads();
    \\    if(tid<32) {
    \\        float value=1;
    \\        for(unsigned j=0;j<=tid;++j) value*=g[j];
    \\        cumulative[tid]=value;
    \\        p.decay[base+tid]=value;
    \\    }
    \\    unsigned r=(warp/2)*16,c=(warp%2)*16;
    \\    wmma::fragment<wmma::accumulator,16,16,16,float> keys,queries;
    \\    wmma::fill_fragment(keys,0.f);wmma::fill_fragment(queries,0.f);
    \\    #pragma unroll
    \\    for(unsigned d=0;d<128;d+=16) {
    \\        wmma::fragment<wmma::matrix_a,16,16,16,half,wmma::row_major> ka,qa;
    \\        wmma::fragment<wmma::matrix_b,16,16,16,half,wmma::col_major> kb;
    \\        wmma::load_matrix_sync(ka,k+r*128+d,128);
    \\        wmma::load_matrix_sync(qa,q+r*128+d,128);
    \\        wmma::load_matrix_sync(kb,k+c*128+d,128);
    \\        wmma::mma_sync(keys,ka,kb,keys);wmma::mma_sync(queries,qa,kb,queries);
    \\    }
    \\    wmma::store_matrix_sync(kk+r*32+c,keys,32,wmma::mem_row_major);
    \\    wmma::store_matrix_sync(qk+r*32+c,queries,32,wmma::mem_row_major);
    \\    __syncthreads();
    \\    for(unsigned index=tid;index<32*32;index+=128) {
    \\        unsigned t=index/32,i=index%32;
    \\        float decay=1;
    \\        for(unsigned j=i+1;j<=t;++j) decay*=g[j];
    \\        kk[index]=(i<t ? kk[index]*beta[t]*decay : 0.f);
    \\        p.attention[base*32+index]=__float2half_rn(i<=t ? qk[index]*decay : 0.f);
    \\    }
    \\    __syncthreads();
    \\    float previous_w[32], previous_u[32];
    \\    #pragma unroll
    \\    for(unsigned t=0;t<32;++t) {
    \\        unsigned index=(first+t)*channels+key_offset;
    \\        float w=t<length ? beta[t]*cumulative[t]*p.conv[index+key_width] : 0.f;
    \\        float u=t<length ? beta[t]*p.conv[(first+t)*channels+2*key_width+head*128+tid] : 0.f;
    \\        #pragma unroll
    \\        for(unsigned i=0;i<t;++i) {
    \\            w-=kk[t*32+i]*previous_w[i];
    \\            u-=kk[t*32+i]*previous_u[i];
    \\        }
    \\        previous_w[t]=w;
    \\        previous_u[t]=u;
    \\        p.w[(base+t)*128+tid]=__float2half_rn(w);
    \\        p.u[(base+t)*128+tid]=u;
    \\        float decay=1;
    \\        for(unsigned j=t+1;j<length;++j) decay*=g[j];
    \\        p.scaled_k[(base+t)*128+tid]=__float2half_rn(t<length ? p.conv[index+key_width]*decay : 0.f);
    \\    }
    \\}
    \\
    \\// Each block owns 32 value columns of one head. Tensor cores apply an entire
    \\// chunk, preserving the recurrent state in F32 between chunks.
    \\template<unsigned ValueHeadsPerKey>
    \\__device__ __forceinline__ void scan_delta_chunks(ChunkDeltaParams p) {
    \\    unsigned head=blockIdx.y, column=blockIdx.x*32, tid=threadIdx.x,warp=tid/32;
    \\    unsigned width=p.heads*128, channels=(2*(p.heads/ValueHeadsPerKey)+p.heads)*128;
    \\    unsigned key_offset=(head/ValueHeadsPerKey)*128;
    \\    __shared__ __align__(32) float state[128*32],delta[32*32],output[32*32];
    \\    __shared__ __align__(32) half staged[128*32],dh[32*32],q[32*128];
    \\    wmma::fragment<wmma::accumulator,16,16,16,float> history[2];
    \\    #pragma unroll
    \\    for(unsigned tile=0;tile<2;++tile) wmma::fill_fragment(history[tile],0.f);
    \\    for(unsigned chunk=0;chunk<(p.tokens+31)/32;++chunk) {
    \\        unsigned first=chunk*32,length=min(32u,p.tokens-first),base=(chunk*p.heads+head)*32;
    \\        #pragma unroll
    \\        for(unsigned j=0;j<2;++j) {
    \\            unsigned tile=warp+j*8,sr=(tile/2)*16,sc=(tile%2)*16;
    \\            wmma::store_matrix_sync(state+sr*32+sc,history[j],32,wmma::mem_row_major);
    \\        }
    \\        __syncthreads();
    \\        for(unsigned i=tid;i<128*32;i+=256) {
    \\            staged[i]=__float2half_rn(state[i]);
    \\            unsigned t=i/128,d=i%128;
    \\            q[i]=__float2half_rn(t<length ? p.conv[(first+t)*channels+key_offset+d] : 0.f);
    \\        }
    \\        __syncthreads();
    \\        unsigned r=((warp%4)/2)*16,c=(warp%2)*16;
    \\        wmma::fragment<wmma::accumulator,16,16,16,float> product;
    \\        wmma::fill_fragment(product,0.f);
    \\        #pragma unroll
    \\        for(unsigned d=0;d<128;d+=16) {
    \\            wmma::fragment<wmma::matrix_a,16,16,16,half,wmma::row_major> a;
    \\            wmma::fragment<wmma::matrix_b,16,16,16,half,wmma::row_major> s;
    \\            if(warp<4) wmma::load_matrix_sync(a,p.w+(base+r)*128+d,128);
    \\            else wmma::load_matrix_sync(a,q+r*128+d,128);
    \\            wmma::load_matrix_sync(s,staged+d*32+c,32);
    \\            wmma::mma_sync(product,a,s,product);
    \\        }
    \\        wmma::store_matrix_sync((warp<4 ? delta : output)+r*32+c,product,32,wmma::mem_row_major);
    \\        __syncthreads();
    \\        for(unsigned i=tid;i<32*32;i+=256) {
    \\            unsigned t=i/32,d=i%32;
    \\            delta[i]=p.u[(base+t)*128+column+d]-delta[i];
    \\            dh[i]=__float2half_rn(delta[i]);
    \\            output[i]*=p.decay[base+t];
    \\        }
    \\        __syncthreads();
    \\        if(warp<4) {
    \\        wmma::fragment<wmma::accumulator,16,16,16,float> result;
    \\        wmma::load_matrix_sync(result,output+r*32+c,32,wmma::mem_row_major);
    \\        #pragma unroll
    \\        for(unsigned d=0;d<32;d+=16) {
    \\            wmma::fragment<wmma::matrix_a,16,16,16,half,wmma::row_major> a;
    \\            wmma::fragment<wmma::matrix_b,16,16,16,half,wmma::row_major> b;
    \\            wmma::load_matrix_sync(a,p.attention+base*32+r*32+d,32);
    \\            wmma::load_matrix_sync(b,dh+d*32+c,32);
    \\            wmma::mma_sync(result,a,b,result);
    \\        }
    \\        wmma::store_matrix_sync(output+r*32+c,result,32,wmma::mem_row_major);
    \\        }
    \\        __syncthreads();
    \\        for(unsigned i=tid;i<32*32;i+=256) if(i/32<length)
    \\            p.out[(first+i/32)*width+head*128+column+i%32]=output[i];
    \\        float decay=p.decay[base+length-1];
    \\        #pragma unroll
    \\        for(unsigned j=0;j<2;++j) {
    \\            unsigned tile=warp+j*8,sr=(tile/2)*16,sc=(tile%2)*16;
    \\            #pragma unroll
    \\            for(unsigned i=0;i<history[j].num_elements;++i) history[j].x[i]*=decay;
    \\            #pragma unroll
    \\            for(unsigned d=0;d<32;d+=16) {
    \\                wmma::fragment<wmma::matrix_a,16,16,16,half,wmma::col_major> k;
    \\                wmma::fragment<wmma::matrix_b,16,16,16,half,wmma::row_major> v;
    \\                wmma::load_matrix_sync(k,p.scaled_k+(base+d)*128+sr,128);
    \\                wmma::load_matrix_sync(v,dh+d*32+sc,32);
    \\                wmma::mma_sync(history[j],k,v,history[j]);
    \\            }
    \\
    \\        }
    \\        __syncthreads();
    \\    }
    \\    #pragma unroll
    \\    for(unsigned j=0;j<2;++j) {
    \\        unsigned tile=warp+j*8,sr=(tile/2)*16,sc=(tile%2)*16;
    \\        wmma::store_matrix_sync(state+sr*32+sc,history[j],32,wmma::mem_row_major);
    \\    }
    \\    __syncthreads();
    \\    for(unsigned i=tid;i<128*32;i+=256) p.state[(head*128+i/32)*128+column+i%32]=state[i];
    \\}
    \\
    \\
    \\// The grouped layout stores two or three independent V/state heads for each
    \\// shared Q/K head in token-major order. Its entry points are emitted by
    \\// tools/cuda/generate_decider_ptx.py.
    \\
    \\// One warp owns a 16x16 tile. Register positions follow the documented
    \\// mma.m16n8k16 accumulator layout (two adjacent columns in each of two rows).
    \\namespace grouped_delta {
    \\struct Accumulator16x16 {
    \\    float x[2][4];
    \\    __device__ __forceinline__ void apply(uint4 a, uint4 b) {
    \\#pragma unroll
    \\        for (int j = 0; j < 2; ++j) {
    \\            asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, "
    \\                         "{%0,%1,%2,%3};"
    \\                         : "+f"(x[j][0]), "+f"(x[j][1]), "+f"(x[j][2]), "+f"(x[j][3])
    \\                         : "r"(a.x), "r"(a.y), "r"(a.z), "r"(a.w), "r"(j ? b.z : b.x), "r"(j ? b.w : b.y));
    \\        }
    \\    }
    \\};
    \\__device__ __forceinline__ uint4 transposed_tile(const half *ptr) {
    \\    uint4 v;
    \\    asm volatile("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0,%1,%2,%3}, [%4];"
    \\                 : "=r"(v.x), "=r"(v.y), "=r"(v.z), "=r"(v.w)
    \\                 : "r"((unsigned)__cvta_generic_to_shared(ptr)));
    \\    return v;
    \\}
    \\__device__ __forceinline__ uint4 normal_tile(const half *p) {
    \\    uint4 v;
    \\    asm volatile("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];"
    \\                 : "=r"(v.x), "=r"(v.y), "=r"(v.z), "=r"(v.w)
    \\                 : "r"((unsigned)__cvta_generic_to_shared(p)));
    \\    return v;
    \\}
    \\
    \\// One 512-thread block owns the full 128x128 F32 state of one value head.
    \\// A 16-token solve fits in shared memory together with the staged F16
    \\// history. No inter-block traffic or temporary WY planes are required.
    \\// Padding by eight half values staggers successive 16-byte rows
    \\// across shared memory banks. The two sets of eight warps own K and Q respectively.
    \\template <unsigned ValueHeadsPerKey> __device__ __forceinline__ void grouped_delta_chunk16(ChunkDeltaParams p) {
    \\    const unsigned tid = threadIdx.x, warp = tid / 32, lane = tid % 32, head = blockIdx.y;
    \\    const unsigned row = lane / 4, col = (lane % 4) * 2;
    \\    const unsigned width = p.heads * 128, kw = width / ValueHeadsPerKey, channels = width + 2 * kw;
    \\    const unsigned c = (warp % 8) * 16;
    \\    __shared__ __align__(32) half s[128 * 136], q[16 * 136], k[16 * 136];
    \\    __shared__ __align__(32) float kk[256], qk[256];
    \\    __shared__ float g[16], beta[16], prefix[16], suffix[16];
    \\    Accumulator16x16 hist[4] = {};
    \\    for (unsigned t0 = 0; t0 < p.tokens; t0 += 16) {
    \\        const unsigned len = min(16u, p.tokens - t0);
    \\#pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) {
    \\#pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) {
    \\                const unsigned sr = 32 * j + (warp / 8) * 16 + row + (i % 2) * 8, sc = c + col + (i / 2) * 8;
    \\                *(half2 *)&s[sr * 136 + sc] =
    \\                    __floats2half2_rn(hist[j].x[i / 2][(i % 2) * 2], hist[j].x[i / 2][(i % 2) * 2 + 1]);
    \\            }
    \\        }
    \\        unsigned t = tid / 32, d = (tid % 32) * 4;
    \\        const float *src = p.conv + (t0 + t) * channels + (head / ValueHeadsPerKey) * 128 + d;
    \\        float4 qr = t < len ? *(const float4 *)src : make_float4(0, 0, 0, 0);
    \\        float4 kr = t < len ? *(const float4 *)(src + kw) : make_float4(0, 0, 0, 0);
    \\        *(half2 *)(q + t * 136 + d) = __floats2half2_rn(qr.x, qr.y);
    \\        *(half2 *)(q + t * 136 + d + 2) = __floats2half2_rn(qr.z, qr.w);
    \\        *(half2 *)(k + t * 136 + d) = __floats2half2_rn(kr.x, kr.y);
    \\        *(half2 *)(k + t * 136 + d + 2) = __floats2half2_rn(kr.z, kr.w);
    \\        if (tid < 16) {
    \\            const float *gates = p.gates + (t0 + tid) * width + head * 128;
    \\            g[tid] = tid < len ? gates[0] : 1.f;
    \\            beta[tid] = tid < len ? gates[1] : 0.f;
    \\        }
    \\        __syncthreads();
    \\        // Previous history contributes K*S to the solve and Q*S to
    \\        // the output. Warp zero of each set also computes K*K^T or Q*K^T.
    \\        Accumulator16x16 prod = {}, scores = {};
    \\#pragma unroll
    \\        for (unsigned off = 0; off < 128; off += 16) {
    \\            uint4 a = normal_tile((warp < 8 ? k : q) + (lane % 16) * 136 + off + lane / 16 * 8);
    \\            prod.apply(a, transposed_tile(s + (off + lane % 16) * 136 + c + lane / 16 * 8));
    \\            if (c == 0)
    \\                scores.apply(a, normal_tile(k + (lane % 8 + (lane / 16) * 8) * 136 + off + ((lane / 8) % 2) * 8));
    \\        }
    \\        if (c == 0) {
    \\#pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) {
    \\                unsigned r = row + (i % 2) * 8, b = col + (i / 2) * 8;
    \\                *(float2 *)((warp < 8 ? kk : qk) + r * 16 + b) =
    \\                    make_float2(scores.x[i / 2][(i % 2) * 2], scores.x[i / 2][(i % 2) * 2 + 1]);
    \\            }
    \\        }
    \\        if (tid < 16) {
    \\            float a = 1, b = 1;
    \\#pragma unroll
    \\            for (unsigned i = 0; i < 16; ++i) {
    \\                if (i <= tid)
    \\                    a *= g[i];
    \\                else
    \\                    b *= g[i];
    \\            }
    \\            prefix[tid] = a;
    \\            suffix[tid] = b;
    \\        }
    \\        __syncthreads();
    \\        // No warp still reads the staged state or Q after this barrier.
    \\        // Reuse their storage for K*S, the solved deltas and the causal
    \\        // 16x16 attention matrix. The F32 and F16 regions do not overlap.
    \\        float *prior = (float *)s;
    \\        if (warp < 8) {
    \\#pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) {
    \\                unsigned r = row + (i % 2) * 8, b = c + col + (i / 2) * 8;
    \\                *(float2 *)(prior + r * 136 + b) =
    \\                    make_float2(prod.x[i / 2][(i % 2) * 2], prod.x[i / 2][(i % 2) * 2 + 1]);
    \\            }
    \\        }
    \\        if (tid < 256) {
    \\            unsigned r = tid / 16, b = tid % 16;
    \\            // Multiply the intervening gates directly. An exact zero
    \\            // resets history without ever dividing by a prefix product.
    \\            float decay = 1.f;
    \\#pragma unroll
    \\            for (unsigned j = 1; j < 16; ++j)
    \\                if (j > b && j <= r)
    \\                    decay *= g[j];
    \\            kk[tid] = b < r ? kk[tid] * beta[r] * decay : 0;
    \\            q[tid] = __float2half_rn(b <= r ? qk[tid] * decay : 0);
    \\        }
    \\        __syncthreads();
    \\        half *delta = s + 32 * 136;
    \\        // Each lane solves one value column in F32. Round only when
    \\        // publishing the solved deltas to the tensor-core updates.
    \\        if (tid < 128) {
    \\            float u[16];
    \\#pragma unroll
    \\            for (unsigned i = 0; i < 16; ++i) {
    \\                float v = i < len ? p.conv[(t0 + i) * channels + 2 * kw + head * 128 + tid] : 0;
    \\                float x = (v - prior[i * 136 + tid] * prefix[i]) * beta[i];
    \\#pragma unroll
    \\                for (unsigned j = 0; j < i; ++j) x -= kk[i * 16 + j] * u[j];
    \\                u[i] = x;
    \\                delta[i * 136 + tid] = __float2half_rn(x);
    \\            }
    \\        }
    \\        *(half2 *)(k + t * 136 + d) = __floats2half2_rn(kr.x * suffix[t], kr.y * suffix[t]);
    \\        *(half2 *)(k + t * 136 + d + 2) = __floats2half2_rn(kr.z * suffix[t], kr.w * suffix[t]);
    \\        const float scale = prefix[15];
    \\#pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) {
    \\#pragma unroll
    \\            for (unsigned i = 0; i < 8; ++i) hist[j].x[i / 4][i % 4] *= scale;
    \\        }
    \\        __syncthreads();
    \\        // Advance history by the scaled key outer products, then
    \\        // combine within-chunk attention with the decayed Q*S term.
    \\        uint4 v = transposed_tile(delta + (lane % 16) * 136 + c + lane / 16 * 8);
    \\#pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) {
    \\            unsigned sr = 32 * j + warp / 8 * 16;
    \\            hist[j].apply(transposed_tile(k + (lane % 8 + (lane / 16) * 8) * 136 + sr + ((lane / 8) % 2) * 8), v);
    \\        }
    \\        if (warp >= 8) {
    \\#pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) {
    \\                float scale = prefix[row + (i % 2) * 8];
    \\                prod.x[i / 2][(i % 2) * 2] *= scale;
    \\                prod.x[i / 2][(i % 2) * 2 + 1] *= scale;
    \\            }
    \\            prod.apply(normal_tile(q + lane % 16 * 16 + lane / 16 * 8), v);
    \\#pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) {
    \\                unsigned r = row + (i % 2) * 8, b = c + col + (i / 2) * 8;
    \\                if (r < len)
    \\                    *(float2 *)(p.out + (t0 + r) * width + head * 128 + b) =
    \\                        make_float2(prod.x[i / 2][(i % 2) * 2], prod.x[i / 2][(i % 2) * 2 + 1]);
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\#pragma unroll
    \\    for (unsigned j = 0; j < 4; ++j) {
    \\#pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) {
    \\            unsigned sr = 32 * j + (warp / 8) * 16 + row + (i % 2) * 8, sc = c + col + (i / 2) * 8;
    \\            *(float2 *)(p.state + (head * 128 + sr) * 128 + sc) =
    \\                make_float2(hist[j].x[i / 2][(i % 2) * 2], hist[j].x[i / 2][(i % 2) * 2 + 1]);
    \\        }
    \\    }
    \\}
    \\
    \\} // namespace grouped_delta
    \\
    \\// Both schedules for each grouped value-to-key ratio (formerly appended by
    \\// tools/cuda/generate_decider_ptx.py).
    \\extern "C" __global__ void antfly_grouped_delta_prepare_f16_k128_chunk32_g3(ChunkDeltaParams p) {
    \\    prepare_delta_chunk<3>(p);
    \\}
    \\extern "C" __global__ void antfly_grouped_delta_scan_f16_k128_chunk32_g3(ChunkDeltaParams p) {
    \\    scan_delta_chunks<3>(p);
    \\}
    \\extern "C" __global__ void antfly_grouped_delta_fused_f16_k128_chunk16_g3(ChunkDeltaParams p) {
    \\    grouped_delta::grouped_delta_chunk16<3>(p);
    \\}
    \\extern "C" __global__ void antfly_grouped_delta_prepare_f16_k128_chunk32_g2(ChunkDeltaParams p) {
    \\    prepare_delta_chunk<2>(p);
    \\}
    \\extern "C" __global__ void antfly_grouped_delta_scan_f16_k128_chunk32_g2(ChunkDeltaParams p) {
    \\    scan_delta_chunks<2>(p);
    \\}
    \\extern "C" __global__ void antfly_grouped_delta_fused_f16_k128_chunk16_g2(ChunkDeltaParams p) {
    \\    grouped_delta::grouped_delta_chunk16<2>(p);
    \\}
    \\
;
