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

//! The Gated DeltaNet step (`lib/tile` `gated_delta_step`) for CUDA.

const step = @import("antfly_tile").gated_delta_step;

pub const source_0 = step.render(.cuda, step.qualified);

/// FP32 chunked delta rule. The unit lower triangular solves and matrix
/// products use the shared BLAS backend. These stages own the log-space
/// prefix, layout, masks and separately rounded additions around them.
pub const chunk = struct {
    const plan = @import("../../cuda_standalone.zig").DeltaChunk;
    const program = @import("../../native_program.zig");
    const fmt = @import("std").fmt.comptimePrint;
    const f = @import("antfly_tile").fexpr;
    const state = f.operand("previous").times(f.operand("decay")).plus(f.operand("update"));
    const tensor = @import("../../cuda_standalone.zig").DeltaTensor;
    const adjoint = @import("../../cuda_standalone.zig").DeltaAdjoint;
    fn adjointEntries(comptime spec: adjoint.Schedule) []const u8 {
        return program.render(
            \\extern "C" __global__ void {{scan}}(
            \\    const float* __restrict__ qkv, const float2* __restrict__ gates, const float* __restrict__ dy,
            \\    float* __restrict__ error, float* __restrict__ grad, float* __restrict__ boundary, float4* __restrict__ updates, int n, int heads, int start) {
            \\    if ((blockIdx.x / (D/C)) & 1) scan<true,{{group}},{{tile}}>(qkv,gates,dy,error,grad,boundary,updates,n,heads,start);
            \\    else scan<false,{{group}},{{tile}}>(qkv,gates,dy,error,grad,boundary,updates,n,heads,start);
            \\}
            \\
            \\extern "C" __global__ void {{replay}}(
            \\    const float* __restrict__ qkv, const float2* __restrict__ gates,
            \\    const float* __restrict__ dy, const float4* __restrict__ updates,
            \\    const float* __restrict__ boundary, float* __restrict__ grad, float* __restrict__ dg,
            \\    int n, int heads, int start) {
            \\    replay<{{group}},{{tile}}>(qkv,gates,dy,updates,boundary,grad,dg,n,heads,start);
            \\}
            \\
        , .{
            .group = fmt("{d}", .{spec.group}),
            .tile = fmt("{d}", .{spec.rows}),
            .scan = spec.scan,
            .replay = spec.replay,
        });
    }

    pub const source_0 = program.render(
        \\namespace delta_chunk {
        \\constexpr unsigned T = {{rows}}, D = {{dim}};
        \\static_assert(T == 64 && D == 2*T);
        \\
        \\// One warp covers a chunk. For many independent rows, the second
        \\// half starts with the carry from the first half before its scan.
        \\extern "C" __global__ void {{prefix}}(
        \\    const float* a, const float* b, const float* log_a, const float* bias,
        \\    float2* gates, float* prefix, unsigned n, unsigned heads) {
        \\    const unsigned h = blockIdx.x % heads, base = blockIdx.x / heads * T;
        \\    const unsigned lane = threadIdx.x;
        \\    __shared__ float s[T];
        \\    #pragma unroll
        \\    for (unsigned j = lane; j < T; j += 32) {
        \\        const unsigned i = (base+j)*heads+h;
        \\        float g = 0.0f;
        \\        if (base+j < n) {
        \\            const float v = a[i] + bias[h];
        \\            g = -expf(log_a[h]) * (v > 20.0f ? v : log1pf(expf(v)));
        \\            gates[i] = make_float2(expf(g), bf16(sigmoid(b[i])));
        \\        }
        \\        s[j] = g;
        \\    }
        \\    __syncwarp();
        \\    const unsigned span = gridDim.x > 32 ? 32 : T;
        \\    for (unsigned start = 0; start < T; start += span) {
        \\        if (start && lane == 0) s[start] += s[start-1];
        \\        __syncwarp();
        \\        for (unsigned stride = 1; stride < span; stride *= 2) {
        \\            const unsigned middle = start + 2*(lane & ~(stride-1)) + stride;
        \\            if (lane < span/2) s[middle + lane%stride] += s[middle-1];
        \\            __syncwarp();
        \\        }
        \\    }
        \\    for (unsigned j = lane; j < T; j += 32) prefix[blockIdx.x*T+j] = s[j];
        \\}
        \\
        \\// Q already includes its head scale. Pad all four operands with
        \\// zeros so a partial chunk has an identity tail in the unit solve.
        \\extern "C" __global__ void {{pack}}(
        \\    const float* qkv, const float2* gates, float* q, float* k, float* kb, float* vb,
        \\    float* state, float* system, float** tables, unsigned first, unsigned n, unsigned kh, unsigned vh) {
        \\    const unsigned h = blockIdx.x/T, t = first + blockIdx.x%T, c = threadIdx.x;
        \\    const unsigned i = blockIdx.x*D + c;
        \\    if (first == 0) {
        \\        state[2*i] = 0.0f;
        \\        state[2*i+1] = 0.0f;
        \\        if (c == 0 && blockIdx.x%T == 0) {
        \\            tables[h] = tables[vh+h] = system + h*T*T;
        \\            tables[2*vh+h] = kb + h*T*D;
        \\            tables[3*vh+h] = vb + h*T*D;
        \\        }
        \\    }
        \\    if (t >= n) { q[i] = k[i] = kb[i] = vb[i] = 0.0f; return; }
        \\    const unsigned base = t*(2*kh+vh)*D + c;
        \\    const unsigned j = base + h/(vh/kh)*D;
        \\    const float beta = gates[t*vh+h].y;
        \\    q[i] = qkv[j];
        \\    k[i] = qkv[j+kh*D];
        \\    kb[i] = k[i]*beta;
        \\    vb[i] = qkv[base+(2*kh+h)*D]*beta;
        \\}
        \\
        \\// Read the state with decayed Q and beta*K, write it with K
        \\// decayed to the chunk end. Form both causal matrices in place.
        \\extern "C" __global__ void {{decay}}(
        \\    const float* prefix, float* q, float* k, float* kb, float* system, float* att) {
        \\    const unsigned row = blockIdx.x, c = threadIdx.x, i = row*D+c;
        \\    const float* s = prefix + row/T*T;
        \\    const float g = prefix[row], d = expf(g);
        \\    q[i] *= d;
        \\    kb[i] *= d;
        \\    k[i] *= expf(s[T-1] - g);
        \\    if (c < T) {
        \\        const unsigned j = row*T+c;
        \\        const float pair = c <= row%T ? expf(g - s[c]) : 0.0f;
        \\        system[j] *= pair;
        \\        att[j] *= pair;
        \\    }
        \\}
        \\
        \\extern "C" __global__ void {{innovation}}(float* values, const float* prediction) {
        \\    const unsigned i = blockIdx.x*D + threadIdx.x;
        \\    values[i] -= prediction[i];
        \\}
        \\
        \\extern "C" __global__ void {{update}}(
        \\    const float* inter, const float* intra, const float* prefix, const float* delta,
        \\    float* state, float* core, unsigned first, unsigned n, unsigned heads) {
        \\    const unsigned h = blockIdx.x/T, t = first + blockIdx.x%T, c = threadIdx.x;
        \\    const unsigned i = blockIdx.x*D+c;
        \\    if (t < n) core[(t*heads+h)*D+c] = (first == 0 ? 0.0f : inter[i]) + intra[i];
        \\    if (n-first <= T) return;
        \\    const float decay = expf(prefix[(h+1)*T-1]);
        \\    #pragma unroll
        \\    for (unsigned j = 2*i; j < 2*i+2; ++j) state[j] = {{state}};
        \\}
        \\} // namespace delta_chunk
        \\
    , .{
        .rows = fmt("{d}", .{plan.rows}),
        .dim = fmt("{d}", .{plan.dim}),
        .prefix = plan.prefix,
        .pack = plan.pack,
        .decay = plan.decay,
        .innovation = plan.innovation,
        .update = plan.update,
        .state = state.renderNative(.{}, .{ .previous = "state[j]", .decay = "decay", .update = "delta[j]" }, null),
    }) ++ program.render(
        \\namespace delta_adjoint {
        \\constexpr int D = {{dim}};
        \\constexpr int C = {{channels}};
        \\static_assert(D == 128 && C == 8);
        \\
        \\// Independent scans over eight adjacent value channels. The backward scan requires
        \\// only the output cotangent, not the forward trajectory. Their warp
        \\// reductions retain the four-term lane order of the tokenwise scan.
        \\template <bool reverse, int G, int T> static __device__ __forceinline__ void scan(
        \\    const float* __restrict__ qkv, const float2* __restrict__ gates, const float* __restrict__ dy,
        \\    float* __restrict__ error, float* __restrict__ grad, float* __restrict__ boundary, float4* __restrict__ updates, int n, int heads, int start) {
        \\    const int lane = threadIdx.x, c = (blockIdx.x % (D/C))*C;
        \\    const int local = (blockIdx.x / (D/C)) / 2, h = start + local;
        \\    const int slices = (n-1)/T, keys = heads/G;
        \\    float states[C][4] = {};
        \\    #pragma unroll 1
        \\    for (int step = 0; step < n; ++step) {
        \\        const int t = reverse ? n-1-step : step, i = t*heads+h;
        \\        // Interleave independent channel reductions. Each dot still
        \\        // accumulates four products per lane before the same XOR tree.
        \\        float dots[C] = {};
        \\        #pragma unroll
        \\        for (int idx = 0; idx < C; ++idx) {
        \\            const int channel = c+idx;
        \\            float* s = states[idx];
        \\            const int q = (t*(2*keys+heads)+h/G)*D, k = q+keys*D;
        \\            const float2 g = gates[i];
        \\            float sum = 0;
        \\            #pragma unroll
        \\            for (int j = 0; j < 4; ++j) {
        \\                const int r = lane+32*j;
        \\                s[j] = reverse ? s[j]+dy[i*D+channel]*qkv[q+r] : s[j]*g.x;
        \\                sum += s[j]*qkv[k+r];
        \\            }
        \\            dots[idx] = sum;
        \\        }
        \\        #pragma unroll
        \\        for (int shift = 16; shift; shift /= 2) {
        \\            #pragma unroll
        \\            for (int idx = 0; idx < C; ++idx)
        \\                dots[idx] += __shfl_xor_sync(0xffffffff, dots[idx], shift);
        \\        }
        \\        #pragma unroll
        \\        for (int idx = 0; idx < C; ++idx) {
        \\            const int channel = c+idx;
        \\            float* s = states[idx];
        \\            const int row = t*(2*keys+heads);
        \\            const int k = (row+keys+h/G)*D, v = (row+2*keys+h)*D+channel;
        \\            const float2 g = gates[i];
        \\            const float dot = dots[idx];
        \\            const float value = reverse ? dot*g.y : qkv[v]-dot;
        \\            if (lane == 0) {
        \\                if (reverse) grad[v] = value;
        \\                else {
        \\                    // Publish the already rounded innovation in replay lane order.
        \\                    // Preserve the raw error for the independent gate derivative.
        \\                    error[i*D+channel] = value;
        \\                    const int col = (channel/32)*32 + (channel%8)*4 + (channel%32)/8;
        \\                    reinterpret_cast<float*>(updates)[(local*n+t)*D+col] = g.y*value;
        \\                }
        \\            }
        \\            const int edge = reverse ? t : t+1;
        \\            #pragma unroll
        \\            for (int j = 0; j < 4; ++j) {
        \\                const int r = lane+32*j;
        \\                const float key = qkv[k+r];
        \\                s[j] = reverse ? g.x*(s[j]-key*value) : s[j]+key*(g.y*value);
        \\                // Only internal edges need storage. The exterior states are zero.
        \\                if (edge % T == 0 && edge > 0 && edge < n) {
        \\                    const int slot = 2*(local*slices+edge/T-1)+int(reverse);
        \\                    boundary[(slot*D+channel)*D+r] = s[j];
        \\                }
        \\            }
        \\        }
        \\    }
        \\}
        \\
        \\// Compute one full 128-channel reduction per warp. Four values per lane
        \\// implement the first two XOR stages. The final two stages fold across
        \\// the four original warps after their partials have been rounded.
        \\static __device__ __forceinline__ float fold(const float (&v)[4]) {
        \\    float x = (v[0]+v[2])+(v[1]+v[3]);
        \\    #pragma unroll
        \\    for (int i=4; i; i/=2) x += __shfl_xor_sync(0xffffffff,x,i);
        \\    // Preserve the first addition to zero in total(), including signed zero.
        \\    x += 0.f;
        \\    x += __shfl_xor_sync(0xffffffff,x,16);
        \\    return x+__shfl_xor_sync(0xffffffff,x,8);
        \\}
        \\template <int G, int T> static __device__ __forceinline__ void replay(
        \\    const float* __restrict__ qkv, const float2* __restrict__ gates,
        \\    const float* __restrict__ dy, const float4* __restrict__ updates,
        \\    const float* __restrict__ boundary, float* __restrict__ grad, float* __restrict__ dg,
        \\    int n, int heads, int start) {
        \\    const int slices = (n-1)/T, r = blockIdx.x % D, lane = threadIdx.x;
        \\    const int tile = (blockIdx.x / D) % (slices+1);
        \\    const int local = (blockIdx.x / D) / (slices+1);
        \\    const int keys = heads/G, key_head = start/G+local, width = 2*keys+heads;
        \\    // Each lane holds channels i, i+8, i+16, i+24 of the original warp.
        \\    // Keep independent state and decay gradients for each value head.
        \\    const int base = (lane/8)*32+lane%8;
        \\    const bool complete = tile < n/T;
        \\    float s[G][4], ds[G][4], previous[T][G][4];
        \\    #pragma unroll
        \\    for (int g = 0; g < G; ++g) {
        \\        const int slot = 2*((local*G+g)*slices+tile);
        \\        #pragma unroll
        \\        for (int z = 0; z < 4; ++z) {
        \\            const int c = base+8*z;
        \\            s[g][z] = tile ? boundary[((slot-2)*D+c)*D+r] : 0.f;
        \\            ds[g][z] = tile < slices ? boundary[((slot+1)*D+c)*D+r] : 0.f;
        \\        }
        \\    }
        \\    #pragma unroll
        \\    for (int j = 0; j < T; ++j) {
        \\        const int t = tile*T+j;
        \\        if (complete || t < n) {
        \\            const float key = qkv[(t*width+keys+key_head)*D+r];
        \\            #pragma unroll
        \\            for (int g = 0; g < G; ++g) {
        \\                const int head = local*G+g;
        \\                const float decay = gates[t*heads+start+head].x;
        \\                const float4 v = updates[(head*n+t)*(D/4)+lane];
        \\                const float u[4] = {v.x,v.y,v.z,v.w};
        \\                #pragma unroll
        \\                for (int z = 0; z < 4; ++z) {
        \\                    previous[j][g][z] = s[g][z];
        \\                    s[g][z] = decay*s[g][z]+key*u[z];
        \\                }
        \\            }
        \\        }
        \\    }
        \\    #pragma unroll
        \\    for (int j = T-1; j >= 0; --j) {
        \\        const int t = tile*T+j;
        \\        if (complete || t < n) {
        \\            const int q = (t*width+key_head)*D+r;
        \\            const float key = qkv[q+keys*D];
        \\            float dq[4] = {}, dk[4] = {};
        \\            // Match the striped schedule: accumulate heads in increasing
        \\            // order per channel, then apply the XOR tree once per key.
        \\            #pragma unroll
        \\            for (int g = 0; g < G; ++g) {
        \\                const int head = local*G+g, h = start+head, i = t*heads+h;
        \\                const float decay = gates[i].x;
        \\                const float4 v = updates[(head*n+t)*(D/4)+lane];
        \\                const float u[4] = {v.x,v.y,v.z,v.w};
        \\                float da[4];
        \\                #pragma unroll
        \\                for (int z = 0; z < 4; ++z) {
        \\                    const int c = base+8*z;
        \\                    const float seed = dy[i*D+c], dv = grad[(t*width+2*keys+h)*D+c];
        \\                    const float prev = previous[j][g][z];
        \\                    const float d = ds[g][z]+seed*qkv[q];
        \\                    dq[z] += s[g][z]*seed;
        \\                    dk[z] += d*u[z]-dv*decay*prev;
        \\                    da[z] = (d-key*dv)*prev;
        \\                    ds[g][z] = decay*(d-key*dv);
        \\                    s[g][z] = prev;
        \\                }
        \\                const float d = fold(da);
        \\                if (lane == 0) dg[i*D+r] = d;
        \\            }
        \\            const float a = fold(dq), b = fold(dk);
        \\            if (lane == 0) {
        \\                grad[q] = a;
        \\                grad[q+keys*D] = b;
        \\            }
        \\        }
        \\    }
        \\}
        \\
    , .{
        .dim = fmt("{d}", .{adjoint.dim}),
        .channels = fmt("{d}", .{adjoint.channels}),
    }) ++ adjointEntries(adjoint.single) ++ adjointEntries(adjoint.pair) ++ adjointEntries(adjoint.triple) ++
        \\} // namespace delta_adjoint
        \\
    ++ program.render(
        \\namespace delta_tile {
        \\constexpr int T={{rows}}, D={{dim}}, N=T/16, K=D/16;
        \\static_assert(T == 64 && D == 2*T);
        \\using Word=unsigned;
        \\using Tile=uint4;
        \\__device__ int lane() { return threadIdx.x%32; }
        \\__device__ Word pack(float x,float y) {
        \\    __nv_bfloat162 v=__floats2bfloat162_rn(x,y);
        \\    return *reinterpret_cast<Word*>(&v);
        \\}
        \\__device__ float2 unpack(Word v) { return __bfloat1622float2(*reinterpret_cast<__nv_bfloat162*>(&v)); }
        \\__device__ Word transpose8(Word a) {
        \\    Word b;
        \\    asm("movmatrix.sync.aligned.m8n8.trans.b16 %0, %1;" : "=r"(b) : "r"(a));
        \\    return b;
        \\}
        \\__device__ Tile tr(Tile a) { return make_uint4(transpose8(a.x),transpose8(a.z),transpose8(a.y),transpose8(a.w)); }
        \\__device__ Tile load(const Tile* p,int i) { return p[i*32+lane()]; }
        \\__device__ void put(Tile* p,int i,Tile x) { p[i*32+lane()]=x; }
        \\struct Acc {
        \\    float x[8];
        \\    __device__ void half(Tile a,Word b,Word c,int j) {
        \\        asm("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};"
        \\          : "+f"(x[j]),"+f"(x[j+1]),"+f"(x[j+2]),"+f"(x[j+3])
        \\          : "r"(a.x),"r"(a.y),"r"(a.z),"r"(a.w),"r"(b),"r"(c));
        \\    }
        \\    __device__ void dot(Tile a,Tile b) {
        \\        half(a,b.x,b.z,0);
        \\        half(a,b.y,b.w,4);
        \\    }
        \\    __device__ Tile cast() const {
        \\        return make_uint4(pack(x[0],x[1]),pack(x[2],x[3]),pack(x[4],x[5]),pack(x[6],x[7]));
        \\    }
        \\    __device__ void scale(float a,float b) {
        \\        #pragma unroll
        \\        for(int j=0;j<8;j++) x[j]*=(j&2)?b:a;
        \\    }
        \\};
        \\__device__ Acc expand(Tile a) {
        \\    float2 p=unpack(a.x), q=unpack(a.y), r=unpack(a.z), s=unpack(a.w);
        \\    return { {p.x,p.y,q.x,q.y,r.x,r.y,s.x,s.y} };
        \\}
        \\__device__ Tile scaled(Tile a,float u,float v) {
        \\    Acc b=expand(a);
        \\    b.scale(u,v);
        \\    return b.cast();
        \\}
        \\__device__ int row(int j) { return lane()/4+(j&2)*4; }
        \\__device__ int col(int j) { return lane()%4*2+(j&1)+(j&4)*2; }
        \\__device__ float warpSum(float x) {
        \\    #pragma unroll
        \\    for(int i=16;i;i/=2) x+=__shfl_xor_sync(0xffffffff,x,i);
        \\    return x;
        \\}
        \\// Fragment order matches the two m16n8 accumulator halves. Four warps
        \\// build the causal matrices, one block row each. B=(I+beta L)^-1 beta.
        \\extern "C" __global__ void {{system}}(const Tile* x,const float* g,const float2* gates,Tile* tape,int n,int heads) {
        \\    int s=blockIdx.x, i=threadIdx.x/32;
        \\    const Tile* q=x+s*3*N*K*32;
        \\    const Tile* k=q+N*K*32;
        \\    Tile* b=tape+s*2*N*N*32;
        \\    Tile* r=b+N*N*32;
        \\    g+=s*T;
        \\    __shared__ Tile lower[N*N*32], inv[N*N*32], tmp[4*32];
        \\    Acc diag={};
        \\    int strong = 0;
        \\    float beta[2];
        \\    #pragma unroll
        \\    for(int j=0;j<2;j++) {
        \\        int t=s/heads*T+i*16+lane()/4+j*8;
        \\        beta[j]=t<n?gates[t*heads+s%heads].y:0;
        \\    }
        \\    #pragma unroll
        \\    for(int j=0;j<N;j++) {
        \\        Acc l={},a={};
        \\        if(j<=i) {
        \\            #pragma unroll
        \\            for(int d=0;d<K;d++){
        \\                Tile v=load(k,j*K+d);
        \\                l.dot(load(k,i*K+d),v);
        \\                a.dot(load(q,i*K+d),v);
        \\            }
        \\            #pragma unroll
        \\            for(int z=0;z<8;z++){
        \\                int u=i*16+row(z),v=j*16+col(z);
        \\                float e=u>=v?__expf(g[u]-g[v]):0;
        \\                l.x[z]*=u>v?-e:0;
        \\                a.x[z]*=e;
        \\                strong += fabsf(l.x[z])*beta[(z/2)%2] > 0.375f;
        \\            }
        \\        }
        \\        if(i==j) diag=l;
        \\        put(lower,i*N+j,l.cast());
        \\        put(r,i*N+j,a.cast());
        \\        put(inv,i*N+j,Tile{});
        \\    }
        \\    // Keep the policy word outside the matrices. Count strongly
        \\    // coupled pairs across the complete chunk, including a short tail.
        \\    __shared__ int counts[N];
        \\    const int count = int(warpSum(float(strong)));
        \\    if (!lane()) counts[i] = count;
        \\    __syncthreads();
        \\    if (!threadIdx.x)
        \\        reinterpret_cast<int*>(tape+gridDim.x*2*N*N*32)[s] =
        \\            counts[0]+counts[1]+counts[2]+counts[3] >= 32;
        \\
        \\    // Each lane solves one column of the unit lower diagonal block.
        \\    // Repeated keys make powers of the strict lower part large, even
        \\    // when the inverse is well conditioned. Keep substitution in FP32.
        \\    __shared__ float diagonal[N][16][16];
        \\    diag.scale(beta[0], beta[1]);
        \\    #pragma unroll
        \\    for (int z = 0; z < 8; ++z)
        \\        diagonal[i][row(z)][col(z)] = diag.x[z];
        \\    __syncwarp();
        \\    if (lane() < 16) {
        \\        float column[16];
        \\        #pragma unroll
        \\        for (int u = 0; u < 16; ++u) {
        \\            float value = u == lane() ? 1.f : 0.f;
        \\            #pragma unroll
        \\            for (int v = 0; v < u; ++v)
        \\                value = fmaf(diagonal[i][u][v], column[v], value);
        \\            column[u] = value;
        \\        }
        \\        __syncwarp(0xffff);
        \\        #pragma unroll
        \\        for (int u = 0; u < 16; ++u)
        \\            diagonal[i][u][lane()] = column[u];
        \\    }
        \\    __syncwarp();
        \\    Acc sum;
        \\    #pragma unroll
        \\    for (int z = 0; z < 8; ++z)
        \\        sum.x[z] = diagonal[i][row(z)][col(z)];
        \\    #pragma unroll
        \\    for(int z=0;z<8;z++) {
        \\        int t=s/heads*T+i*16+col(z);
        \\        sum.x[z]*=t<n?gates[t*heads+s%heads].y:0;
        \\    }
        \\    put(inv,i*N+i,sum.cast());
        \\    __syncthreads();
        \\    if(i%2) {
        \\        Acc mid={},block={};
        \\        mid.dot(load(lower,i*N+i-1),tr(load(inv,(i-1)*N+i-1)));
        \\        block.dot(sum.cast(),tr(mid.cast()));
        \\        put(inv,i*N+i-1,block.cast());
        \\    }
        \\    __syncthreads();
        \\    int u=i/2,v=i%2;
        \\    Acc mid={},block={};
        \\    #pragma unroll
        \\    for(int j=0;j<2;j++) mid.dot(load(lower,(2+u)*N+j),tr(load(inv,j*N+v)));
        \\    put(tmp,i,mid.cast());
        \\    __syncthreads();
        \\    #pragma unroll
        \\    for(int j=0;j<2;j++) block.dot(load(inv,(2+u)*N+2+j),tr(load(tmp,j*2+v)));
        \\    put(inv,(2+u)*N+v,block.cast());
        \\    __syncthreads();
        \\    #pragma unroll
        \\    for(int j=0;j<N;j++) put(b,i*N+j,load(inv,i*N+j));
        \\}
        \\// A cluster of nearly parallel keys and slow decay can make the read
        \\// and write terms in the prefix derivative almost cancel. For such a
        \\// chunk keep the same stripe and state registers but apply the rank-one
        \\// updates directly. The unused B/R span holds the low BF16 part of Y.
        \\// For the reverse pass use the state inner-product identity
        \\//   <S_prev,H_prev> - <S,H> = <Y,dY> - <V,dV>.
        \\// The final chunk edge is added exactly as for the matrix schedule.
        \\template<bool reverse>
        \\__device__ __forceinline__ void coupled(
        \\        Acc (&state)[K], const Tile* q, const Tile* k, const Tile* seed,
        \\        Tile* updates, Tile* low, Tile* output, const float2* gates, float2* partial,
        \\        int s, int v, int heads, int n) {
        \\    const int base = s / heads * T, length = min(T, n - base);
        \\    const auto* query = reinterpret_cast<const __nv_bfloat16*>(q);
        \\    const auto* key = reinterpret_cast<const __nv_bfloat16*>(k);
        \\    const auto* value = key + T*D;
        \\    const auto* dy = reinterpret_cast<const __nv_bfloat16*>(seed);
        \\    auto* result = reinterpret_cast<__nv_bfloat16*>(output);
        \\    auto* residual = reinterpret_cast<__nv_bfloat16*>(low);
        \\    auto* update = reinterpret_cast<__nv_bfloat16*>(updates);
        \\    #pragma unroll 1
        \\    for (int step = 0; step < T; ++step) {
        \\        const int t = reverse ? T-1-step : step;
        \\        const bool valid = t < length;
        \\        const float2 gate = valid ? gates[(base+t)*heads+s%heads] : make_float2(1.f,0.f);
        \\        float products[4] = {}, inputs[4];
        \\        #pragma unroll
        \\        for (int j = 0; j < 4; ++j) {
        \\            int offset = antfly_delta_fragment(t, v*16+col((j/2)*4+j%2));
        \\            inputs[j] = reverse ? float(dy[s*T*D+offset]) : float(value[offset]);
        \\        }
        \\        #pragma unroll
        \\        for (int d = 0; d < K; ++d) {
        \\            #pragma unroll
        \\            for (int z = 0; z < 8; ++z) {
        \\                int offset = antfly_delta_fragment(t, d*16+row(z));
        \\                int j = (z/4)*2+z%2;
        \\                float& x = state[d].x[z];
        \\                x = reverse ? fmaf(query[offset], inputs[j], x) : x*gate.x;
        \\                products[j] = fmaf(x, key[offset], products[j]);
        \\            }
        \\        }
        \\        #pragma unroll
        \\        for (int j = 0; j < 4; ++j) {
        \\            #pragma unroll
        \\            for (int m = 16; m >= 4; m /= 2)
        \\                products[j] += __shfl_xor_sync(0xffffffff, products[j], m);
        \\            products[j] = gate.y * (reverse ? products[j] : inputs[j]-products[j]);
        \\        }
        \\        float y[4] = {};
        \\        #pragma unroll
        \\        for (int d = 0; d < K; ++d) {
        \\            #pragma unroll
        \\            for (int z = 0; z < 8; ++z) {
        \\                int offset = antfly_delta_fragment(t, d*16+row(z));
        \\                int j = (z/4)*2+z%2;
        \\                float& x = state[d].x[z];
        \\                x = fmaf(key[offset], reverse ? -products[j] : products[j], x);
        \\                if (reverse) x *= gate.x;
        \\                else y[j] = fmaf(x, query[offset], y[j]);
        \\            }
        \\        }
        \\        float dg = 0;
        \\        #pragma unroll
        \\        for (int j = 0; j < 4; ++j) {
        \\            int offset = antfly_delta_fragment(t, v*16+col((j/2)*4+j%2));
        \\            if (!reverse) {
        \\                #pragma unroll
        \\                for (int m = 16; m >= 4; m /= 2)
        \\                    y[j] += __shfl_xor_sync(0xffffffff, y[j], m);
        \\            }
        \\            if (lane() < 4) {
        \\                update[s*T*D+offset] = products[j];
        \\                if (reverse) {
        \\                    float out = float(result[s*T*D+offset]) + float(residual[offset]);
        \\                    dg += out*inputs[j] - float(value[offset])*products[j];
        \\                } else {
        \\                    result[s*T*D+offset] = y[j];
        \\                    residual[offset] = y[j]-bf16(y[j]);
        \\                }
        \\            }
        \\        }
        \\        if (reverse) {
        \\            dg = warpSum(dg);
        \\            if (!lane()) partial[(s*T+t)*K+v].x = dg;
        \\        }
        \\    }
        \\}
        \\
        \\// Value stripes are independent. Only the D x D state crosses a chunk
        \\// boundary. Keep its running sum in FP32 and publish BF16 snapshots.
        \\template<bool reverse>
        \\__device__ void sweep(const Tile* x,const float* prefix,Tile* tape,const Tile* seed,
        \\                     const float2* gates,float2* partial,int n,
        \\                     Tile* updates,Tile* edges,Tile* output,int chunks,int heads) {
        \\    int id=blockIdx.x*(blockDim.x/32)+threadIdx.x/32,h=id/K,v=id%K;
        \\    Acc state[K]={};
        \\    for(int it=0;it<chunks;it++){
        \\        int s=(reverse?chunks-1-it:it)*heads+h;
        \\        const Tile* q=x+s*3*N*K*32;
        \\        const Tile* k=q+N*K*32;
        \\        const Tile* b=tape+s*2*N*N*32;
        \\        const Tile* r=b+N*N*32;
        \\        const float* g=prefix+s*T;
        \\        float end=g[T-1];
        \\        if (it) {
        \\            #pragma unroll
        \\            for (int d=0;d<K;d++) put(edges,(s*K+d)*K+v,state[d].cast());
        \\        }
        \\        const int* flags = reinterpret_cast<const int*>(tape+chunks*heads*2*N*N*32);
        \\        if (flags[s]) {
        \\            coupled<reverse>(state,q,k,seed,updates,tape+s*2*N*N*32,output,gates,partial,s,v,heads,n);
        \\            continue;
        \\        }
        \\        Tile rhs[N],u[N];
        \\        #pragma unroll
        \\        for(int i=0;i<N;i++){
        \\            Acc p={};
        \\            if(it) {
        \\                #pragma unroll
        \\                for(int d=0;d<K;d++){
        \\                    Tile mat=state[d].cast();
        \\                    p.dot(load(k,i*K+d),tr(mat));
        \\                }
        \\                float a=g[i*16+row(0)],c=g[i*16+row(2)];
        \\                p.scale(reverse?__expf(end-a):-__expf(a),reverse?__expf(end-c):-__expf(c));
        \\            }
        \\            if(reverse) {
        \\                #pragma unroll
        \\                for(int j=0;j<N;j++) p.dot(tr(load(r,j*N+i)),tr(load(seed,(s*N+j)*K+v)));
        \\            } else {
        \\                Acc val=expand(load(k,(N+i)*K+v));
        \\                #pragma unroll
        \\                for(int z=0;z<8;z++) p.x[z]+=val.x[z];
        \\            }
        \\            rhs[i]=p.cast();
        \\        }
        \\        #pragma unroll
        \\        for(int i=0;i<N;i++) {
        \\            Acc a={};
        \\            #pragma unroll
        \\            for(int j=0;j<N;j++) a.dot(reverse?tr(load(b,j*N+i)):load(b,i*N+j),tr(rhs[j]));
        \\            u[i]=a.cast();
        \\            put(updates,(s*N+i)*K+v,u[i]);
        \\        }
        \\        if(!reverse) {
        \\            #pragma unroll
        \\            for(int i=0;i<N;i++){
        \\                Acc y={};
        \\                if(it) {
        \\                    #pragma unroll
        \\                    for(int d=0;d<K;d++) y.dot(load(q,i*K+d),tr(state[d].cast()));
        \\                    y.scale(__expf(g[i*16+row(0)]),__expf(g[i*16+row(2)]));
        \\                }
        \\                #pragma unroll
        \\                for(int j=0;j<N;j++) y.dot(load(r,i*N+j),tr(u[j]));
        \\                put(output,(s*N+i)*K+v,y.cast());
        \\            }
        \\        }
        \\        if(it+1==chunks) break;
        \\        float e=__expf(end);
        \\        #pragma unroll
        \\        for(int d=0;d<K;d++){
        \\            state[d].scale(e,e);
        \\            #pragma unroll
        \\            for(int i=0;i<N;i++){
        \\                float a=g[i*16+row(0)],c=g[i*16+row(2)];
        \\                Tile key=load(k,i*K+d);
        \\                if(reverse){
        \\                    float l=__expf(a),m=__expf(c);
        \\                    state[d].dot(tr(scaled(load(q,i*K+d),l,m)),tr(load(seed,(s*N+i)*K+v)));
        \\                    key=scaled(key,-l,-m);
        \\                } else key=scaled(key,__expf(end-a),__expf(end-c));
        \\                state[d].dot(tr(key),tr(u[i]));
        \\            }
        \\        }
        \\    }
        \\}
        \\extern "C" __global__ void {{forward}}(const Tile* x,const float* g,Tile* tape,Tile* u,Tile* edges,Tile* y,int chunks,int heads,const float2* gates,int n) {
        \\    sweep<false>(x,g,tape,nullptr,gates,nullptr,n,u,edges,y,chunks,heads);
        \\}
        \\extern "C" __global__ void {{reverse}}(const Tile* x,const float* g,Tile* tape,const Tile* seed,Tile* dv,Tile* dh,int chunks,int heads,const float2* gates,int n,Tile* y,float2* partial) {
        \\    sweep<true>(x,g,tape,seed,gates,partial,n,dv,dh,y,chunks,heads);
        \\}
        \\// C = tril(dY U^T * E), J = -strict_tril(dV U^T * E).
        \\extern "C" __global__ void {{pairs}}(const Tile* seed,const Tile* u,const Tile* dv,const float* prefix,Tile* pairs) {
        \\    int id=blockIdx.x*(blockDim.x/32)+threadIdx.x/32;
        \\    int s=id/(N*N),i=id/N%N,j=id%N;
        \\    Acc c={},a={};
        \\    if(i>=j) {
        \\        #pragma unroll
        \\        for(int d=0;d<K;d++) {
        \\            Tile v=load(u,(s*N+j)*K+d);
        \\            c.dot(load(seed,(s*N+i)*K+d),v);
        \\            a.dot(load(dv,(s*N+i)*K+d),v);
        \\        }
        \\        #pragma unroll
        \\        for(int z=0;z<8;z++){
        \\            int l=s*T+i*16+row(z),r=s*T+j*16+col(z);
        \\            float e=l>=r?__expf(prefix[l]-prefix[r]):0;
        \\            c.x[z]*=e;
        \\            a.x[z]*=l>r?-e:0;
        \\        }
        \\    }
        \\    put(pairs,(2*s*N+i)*N+j,c.cast());
        \\    put(pairs,((2*s+1)*N+i)*N+j,a.cast());
        \\}
        \\// One CTA owns 16 tokens over the whole key axis. Split dK into the
        \\// write and read terms: only the former negates the local log prefix.
        \\extern "C" __global__ void {{finish}}(const Tile* x,const float* prefix,const Tile* seed,const Tile* u,const Tile* dv,
        \\                    const Tile* state,const Tile* dh,const Tile* pairs,Tile* grad,float2* partial,int chunks,int heads,const Tile* tape) {
        \\    int s=blockIdx.x/N,i=blockIdx.x%N,d=threadIdx.x/32;
        \\    const Tile* c=pairs+s*2*N*N*32;
        \\    const Tile* a=c+N*N*32;
        \\    const Tile* q=x+s*3*N*K*32;
        \\    const Tile* k=q+N*K*32;
        \\    const float* g=prefix+s*T;
        \\    int r=(s*N+i)*K;
        \\    Acc dq={},read={},write={};
        \\    float edge=0;
        \\    if(s>=heads) {
        \\        #pragma unroll
        \\        for(int j=0;j<K;j++){
        \\            Tile h=load(state,(s*K+d)*K+j);
        \\            dq.dot(load(seed,r+j),h);
        \\            read.dot(load(dv,r+j),h);
        \\            if(i==0){
        \\                Acc p=expand(h),w=expand(load(dh,((s-heads)*K+d)*K+j));
        \\                #pragma unroll
        \\                for(int z=0;z<8;z++) edge+=p.x[z]*w.x[z];
        \\            }
        \\        }
        \\        float l=__expf(g[i*16+row(0)]),m=__expf(g[i*16+row(2)]);
        \\        dq.scale(l,m);
        \\        read.scale(-l,-m);
        \\    }
        \\    if(s/heads+1<chunks) {
        \\        #pragma unroll
        \\        for(int j=0;j<K;j++) write.dot(load(u,r+j),load(dh,(s*K+d)*K+j));
        \\        write.scale(__expf(g[T-1]-g[i*16+row(0)]),__expf(g[T-1]-g[i*16+row(2)]));
        \\    }
        \\    #pragma unroll
        \\    for(int j=0;j<N;j++){
        \\        Tile key=load(k,j*K+d);
        \\        dq.dot(load(c,i*N+j),tr(key));
        \\        read.dot(load(a,i*N+j),tr(key));
        \\        write.dot(tr(load(c,j*N+i)),tr(load(q,j*K+d)));
        \\        write.dot(tr(load(a,j*N+i)),tr(key));
        \\    }
        \\    Acc query=expand(load(q,i*K+d)),key=expand(load(k,i*K+d));
        \\    Acc update=expand(load(u,r+d)),value=expand(load(dv,r+d));
        \\    float dg[2]={},db[2]={};
        \\    #pragma unroll
        \\    for(int z=0;z<8;z++){
        \\        dg[z/2%2]+=query.x[z]*dq.x[z]+key.x[z]*(read.x[z]-write.x[z]);
        \\        db[z/2%2]+=update.x[z]*value.x[z];
        \\        read.x[z]+=write.x[z];
        \\    }
        \\    put(grad,(s*2*N+i)*K+d,dq.cast());
        \\    put(grad,((s*2+1)*N+i)*K+d,read.cast());
        \\    if(i==0 && s>=heads){
        \\        edge=warpSum(edge);
        \\        if(!lane()) partial[chunks*heads*T*K+(s-heads)*K+d]=make_float2(edge,0);
        \\    }
        \\    #pragma unroll
        \\    for(int j=0;j<2;j++){
        \\        #pragma unroll
        \\        for(int m=2;m;m/=2) {
        \\            dg[j]+=__shfl_xor_sync(0xffffffff,dg[j],m);
        \\            db[j]+=__shfl_xor_sync(0xffffffff,db[j],m);
        \\        }
        \\        if (lane()%4==0) {
        \\            const int* flags = reinterpret_cast<const int*>(tape+chunks*heads*2*N*N*32);
        \\            const int slot = (blockIdx.x*16+row(j*2))*K+d;
        \\            if (!flags[s]) partial[slot].x = dg[j];
        \\            partial[slot].y = db[j];
        \\        }
        \\    }
        \\}
        \\extern "C" __global__ void {{gates}}(const float2* partial,const float2* gates,float* dg,float* db,
        \\        const float* input,const float* log_a,const float* bias,int n,int heads) {
        \\    int s=blockIdx.x,l=threadIdx.x,base=s/heads*T;
        \\    __shared__ float p[T];
        \\    float a=0,b=0;
        \\    #pragma unroll
        \\    for(int d=0;d<K;d++){
        \\        float2 x=partial[(s*T+l)*K+d];
        \\        a+=x.x;
        \\        b+=x.y;
        \\        if(l==T-1 && base+T<n) a+=partial[(gridDim.x*T+s)*K+d].x;
        \\    }
        \\    p[l]=a;
        \\    __syncthreads();
        \\    #pragma unroll
        \\    for(int m=1;m<T;m*=2) {
        \\        if(l+m<T) a+=p[l+m];
        \\        __syncthreads();
        \\        p[l]=a;
        \\        __syncthreads();
        \\    }
        \\    if(base+l<n){
        \\        int t=(base+l)*heads+s%heads;
        \\        float beta=gates[t].y;
        \\        // dV = beta * dU, U = beta * error. Divide sequentially to
        \\        // avoid underflow in beta squared. A zero sigmoid is saturated.
        \\        const float grad=beta>0?(b/beta)/beta:0;
        \\        if(input){
        \\            const int h=s%heads;
        \\            const float x=input[t]+bias[h];
        \\            dg[t]=bf16(a*(-expf(log_a[h]))*(x>20?1.f:sigmoid(x)));
        \\            db[t]=sigmoid_grad_bf16(bf16(grad),beta);
        \\        } else {
        \\            dg[t]=a;
        \\            db[t]=grad;
        \\        }
        \\    }
        \\}
        \\} // namespace delta_tile
        \\
    , .{
        .dim = fmt("{d}", .{tensor.dim}),
        .rows = fmt("{d}", .{tensor.rows}),
        .system = tensor.system,
        .forward = tensor.forward,
        .reverse = tensor.reverse,
        .pairs = tensor.pairs,
        .finish = tensor.finish,
        .gates = tensor.gates,
    });
};

pub const striped = struct {
    const catalog = @import("../../cuda_standalone.zig");
    const entries = catalog.bidirectional_delta_training_entries;
    pub const source_0 = @import("../../native_program.zig").render(
        \\extern "C" __global__ void {{delta_gates_f32}}(const float *a,const float *b,const float *log_a,
        \\        const float *bias,float2 *gates,int vh,int n,int narrow) {
        \\    int i=blockIdx.x*blockDim.x+threadIdx.x;
        \\    if(i>=n) return;
        \\    float v=a[i]+bias[i%vh];
        \\    float beta=sigmoid(b[i]);
        \\    gates[i]=make_float2(expf(-expf(log_a[i%vh])*(v>20 ? v : log1pf(expf(v)))),narrow ? bf16(beta) : beta);
        \\}
        \\
        \\// One warp per value channel. S = decay*Sprev + k*u, u = beta*(v - decay*k.Sprev).
        \\// Retain the prediction error, never the state trajectory, on the forward pass.
        \\extern "C" __global__ void {{delta128_innovation_f32}}(const float *qkv,const float2 *gates,
        \\        float *core,float *residual,int n,int kh,int vh) {
        \\    int h=blockIdx.x/128,c=blockIdx.x%128,lane=threadIdx.x;
        \\    float s[4]={};
        \\    for(int t=0;t<n;t++) {
        \\        int i=t*vh+h, base=t*(2*kh+vh)*128;
        \\        const float *q=qkv+base+h/(vh/kh)*128, *k=q+128*kh;
        \\        float2 g=gates[i];
        \\        float pred=0;
        \\        #pragma unroll
        \\        for(int j=0;j<4;j++) {
        \\            s[j]*=g.x;
        \\            pred+=s[j]*k[lane+32*j];
        \\        }
        \\        float e=qkv[base+(2*kh+h)*128+c]-warp_sum(pred);
        \\        float y=0;
        \\        #pragma unroll
        \\        for(int j=0;j<4;j++) {
        \\            s[j]+=k[lane+32*j]*(g.y*e);
        \\            y+=s[j]*q[lane+32*j];
        \\        }
        \\        y=warp_sum(y);
        \\        if(!lane) {
        \\            core[i*128+c]=y;
        \\            residual[i*128+c]=e;
        \\        }
        \\    }
        \\}
        \\
        \\// Reverse scan independent of S. Only this scan's dS is materialized,
        \\// for a bounded stripe of heads. The forward scan below reconstructs S.
        \\extern "C" __global__ void {{delta128_value_adjoint_f32}}(const float *qkv,const float2 *gates,
        \\        const float *dy,float *ds,float *grad,int n,int kh,int vh,int start) {
        \\    int h=start+blockIdx.x/128,c=blockIdx.x%128,lane=threadIdx.x;
        \\    float s[4]={};
        \\    for(int t=n-1;t>=0;t--) {
        \\        int i=t*vh+h,base=t*(2*kh+vh)*128;
        \\        const float *q=qkv+base+h/(vh/kh)*128,*k=q+128*kh;
        \\        float2 g=gates[i];
        \\        float du=0;
        \\        #pragma unroll
        \\        for(int j=0;j<4;j++) {
        \\            int r=lane+32*j;
        \\            s[j]+=dy[i*128+c]*q[r];
        \\            ds[((size_t)t*gridDim.x+blockIdx.x)*128+r]=s[j];
        \\            du+=s[j]*k[r];
        \\        }
        \\        float dv=warp_sum(du)*g.y;
        \\        if(!lane) grad[base+(2*kh+h)*128+c]=dv;
        \\        #pragma unroll
        \\        for(int j=0;j<4;j++) s[j]=g.x*(s[j]-k[lane+32*j]*dv);
        \\    }
        \\}
        \\
        \\// A block per key channel reduces value channels in a fixed order. Repeated
        \\// heads are reduced locally, so no gradient uses a floating point atomic.
        \\extern "C" __global__ void {{delta128_key_adjoint_f32}}(const float *qkv,const float2 *gates,
        \\        const float *dy,const float *e,const float *ds,float *grad,float *dg,int n,int kh,int vh,int start) {
        \\    int key=blockIdx.x/128,r=blockIdx.x%128,c=threadIdx.x,group=vh/kh;
        \\    float state[{{groups}}]={};
        \\    for(int t=0;t<n;t++) {
        \\        int base=t*(2*kh+vh)*128, qi=base+(start/group+key)*128+r;
        \\        float k=qkv[qi+kh*128],dq=0,dk=0;
        \\        for(int j=0;j<group;j++) {
        \\            int h=start+key*group+j,i=t*vh+h;
        \\            float2 g=gates[i];
        \\            float u=g.y*e[i*128+c];
        \\            float dv=grad[base+(2*kh+h)*128+c];
        \\            float d=ds[(((size_t)t*gridDim.x*group+(h-start)*128+c)*128)+r];
        \\            float decay_grad=total((d-k*dv)*state[j]);
        \\            if(!c) dg[i*128+r]=decay_grad;
        \\            dk+=d*u-dv*g.x*state[j];
        \\            state[j]=g.x*state[j]+k*u;
        \\            dq+=state[j]*dy[i*128+c];
        \\        }
        \\        dq=total(dq);
        \\        dk=total(dk);
        \\        if(!c) {
        \\            grad[qi]=dq;
        \\            grad[qi+kh*128]=dk;
        \\        }
        \\    }
        \\}
        \\
        \\extern "C" __global__ void {{delta128_gate_adjoint_f32}}(const float *a,const float *log_a,
        \\        const float *bias,const float2 *gates,const float *e,const float *dg,
        \\        const float *grad,float *da,float *db,int kh,int vh,int narrow) {
        \\    int i=blockIdx.x, h=i%vh, t=i/vh, c=threadIdx.x;
        \\    float2 g=gates[i];
        \\    float dv=grad[(t*(2*kh+vh)+2*kh+h)*128+c];
        \\    float product=total(dv*e[i*128+c]);
        \\    float b=narrow && g.y>0 ? sigmoid_grad_bf16(bf16(product/g.y),g.y) : product*(1-g.y);
        \\    float v=a[i]+bias[h];
        \\    float x=total(dg[i*128+c])*g.x*(-expf(log_a[h]))*(v>20 ? 1.f : sigmoid(v));
        \\    if(!c) { da[i]=narrow ? bf16(x) : x; db[i]=narrow ? bf16(b) : b; }
        \\}
        \\
    , .{
        .delta_gates_f32 = entries.delta_gates_f32,
        .delta128_innovation_f32 = entries.delta128_innovation_f32,
        .delta128_value_adjoint_f32 = entries.delta128_value_adjoint_f32,
        .delta128_key_adjoint_f32 = entries.delta128_key_adjoint_f32,
        .delta128_gate_adjoint_f32 = entries.delta128_gate_adjoint_f32,
        .groups = @import("std").fmt.comptimePrint("{d}", .{catalog.DeltaAdjoint.max_group}),
    });
};
