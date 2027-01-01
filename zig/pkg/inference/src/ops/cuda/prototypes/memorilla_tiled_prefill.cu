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

// Generated from src/tile/families/dense_gqa_d128.zig.
// F32 in and out. Dense attention without a mask, bias or sliding window.
// One block = 32 query rows of one (batch, head); 256 threads. Q (pre-scaled)
// stays in shared memory; 32-key tiles of K, then V, stream through one shared
// buffer; online softmax per row (running max, running sum, rescale), so each
// score is computed once. Layouts match antfly_gqa_attention_f32:
// q/dst [batch, q_seq, heads, 128], k/v [batch, kv_seq, kv_heads, 128].

#define DENSE_GQA_D 128
#define DENSE_GQA_BQ 32
#define DENSE_GQA_BK 32
#define DENSE_GQA_THREADS 256
#define DENSE_GQA_NEG_INF __int_as_float(0xff800000)

extern "C" __global__ void __launch_bounds__(DENSE_GQA_THREADS) memorilla_gqa_prefill_tiled_f32(
    float* __restrict__ dst,
    const float* __restrict__ q,
    const float* __restrict__ k,
    const float* __restrict__ v,
    unsigned int batch,
    unsigned int q_seq_len,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int query_position_offset,
    unsigned int kv_position_offset)
{
    __shared__ float qs[DENSE_GQA_BQ][DENSE_GQA_D];
    __shared__ float kvs[DENSE_GQA_BK][DENSE_GQA_D + 1];
    __shared__ float ss[DENSE_GQA_BQ][DENSE_GQA_BK + 1];
    __shared__ float row_m[DENSE_GQA_BQ];
    __shared__ float row_l[DENSE_GQA_BQ];
    __shared__ float row_scale[DENSE_GQA_BQ];

    const unsigned int tid = threadIdx.x;
    const unsigned int q0 = blockIdx.x * DENSE_GQA_BQ;
    const unsigned int head = blockIdx.y;
    const unsigned int b = blockIdx.z;
    if (b >= batch || head >= num_heads || q0 >= q_seq_len || num_kv_heads == 0u || (num_heads % num_kv_heads) != 0u) return;
    const unsigned int kv_head = head / (num_heads / num_kv_heads);
    const size_t q_hidden = (size_t)num_heads * DENSE_GQA_D;
    const size_t kv_hidden = (size_t)num_kv_heads * DENSE_GQA_D;
    const float scale = rsqrtf((float)DENSE_GQA_D);

    for (unsigned int i = tid; i < DENSE_GQA_BQ * DENSE_GQA_D; i += DENSE_GQA_THREADS) {
        const unsigned int r = i / DENSE_GQA_D, c = i % DENSE_GQA_D;
        const unsigned int qi = q0 + r;
        qs[r][c] = qi < q_seq_len ? q[((size_t)b * q_seq_len + qi) * q_hidden + (size_t)head * DENSE_GQA_D + c] * scale : 0.0f;
    }
    if (tid < DENSE_GQA_BQ) {
        row_m[tid] = DENSE_GQA_NEG_INF;
        row_l[tid] = 0.0f;
        row_scale[tid] = 1.0f;
    }
    const unsigned int orow = tid >> 3;
    const unsigned int ocol = (tid & 7u) * 16u;
    float acc[16];
#pragma unroll
    for (int j = 0; j < 16; ++j) acc[j] = 0.0f;
    __syncthreads();

    // Keys visible to the tile's last query (absolute positions, causal).
    const unsigned int q_last = min(q0 + DENSE_GQA_BQ, q_seq_len) - 1u;
    const long long last_visible = (long long)query_position_offset + q_last - (long long)kv_position_offset;
    const unsigned int kv_end = last_visible < 0 ? 0u : (unsigned int)min((long long)kv_seq_len, last_visible + 1);

    for (unsigned int k0 = 0; k0 < kv_end; k0 += DENSE_GQA_BK) {
        for (unsigned int i = tid; i < DENSE_GQA_BK * DENSE_GQA_D; i += DENSE_GQA_THREADS) {
            const unsigned int r = i / DENSE_GQA_D, c = i % DENSE_GQA_D;
            const unsigned int ki = k0 + r;
            kvs[r][c] = ki < kv_seq_len ? k[((size_t)b * kv_seq_len + ki) * kv_hidden + (size_t)kv_head * DENSE_GQA_D + c] : 0.0f;
        }
        __syncthreads();
#pragma unroll
        for (int j = 0; j < 4; ++j) {
            const unsigned int e = tid + DENSE_GQA_THREADS * j;
            const unsigned int r = e >> 5, kc = e & 31u;
            float dot = 0.0f;
#pragma unroll 8
            for (int c = 0; c < DENSE_GQA_D; ++c) dot = fmaf(qs[r][c], kvs[kc][c], dot);
            const unsigned long long qpos = (unsigned long long)query_position_offset + q0 + r;
            const unsigned long long kpos = (unsigned long long)kv_position_offset + k0 + kc;
            const bool valid = (q0 + r) < q_seq_len && (k0 + kc) < kv_seq_len && kpos <= qpos;
            ss[r][kc] = valid ? dot : DENSE_GQA_NEG_INF;
        }
        __syncthreads();
        {
            const unsigned int warp = tid >> 5, lane = tid & 31u;
#pragma unroll
            for (int rr = 0; rr < 4; ++rr) {
                const unsigned int r = warp * 4u + rr;
                const float s = ss[r][lane];
                float mx = s;
#pragma unroll
                for (int off = 16; off > 0; off >>= 1) mx = fmaxf(mx, __shfl_xor_sync(0xffffffffu, mx, off));
                const float m_old = row_m[r];
                const float m_new = fmaxf(m_old, mx);
                const float p = (s == DENSE_GQA_NEG_INF) ? 0.0f : expf(s - m_new);
                float sum = p;
#pragma unroll
                for (int off = 16; off > 0; off >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, off);
                ss[r][lane] = p;
                __syncwarp();
                if (lane == 0) {
                    const float alpha = (m_old == DENSE_GQA_NEG_INF) ? 0.0f : expf(m_old - m_new);
                    row_scale[r] = alpha;
                    row_l[r] = row_l[r] * alpha + sum;
                    row_m[r] = m_new;
                }
            }
        }
        __syncthreads();
        for (unsigned int i = tid; i < DENSE_GQA_BK * DENSE_GQA_D; i += DENSE_GQA_THREADS) {
            const unsigned int r = i / DENSE_GQA_D, c = i % DENSE_GQA_D;
            const unsigned int ki = k0 + r;
            kvs[r][c] = ki < kv_seq_len ? v[((size_t)b * kv_seq_len + ki) * kv_hidden + (size_t)kv_head * DENSE_GQA_D + c] : 0.0f;
        }
        __syncthreads();
        const float alpha = row_scale[orow];
#pragma unroll
        for (int j = 0; j < 16; ++j) acc[j] *= alpha;
        for (int kc = 0; kc < DENSE_GQA_BK; ++kc) {
            const float p = ss[orow][kc];
#pragma unroll
            for (int j = 0; j < 16; ++j) acc[j] = fmaf(p, kvs[kc][ocol + j], acc[j]);
        }
        __syncthreads();
    }

    const unsigned int qi = q0 + orow;
    if (qi < q_seq_len) {
        const float l = row_l[orow];
        const float inv = l > 0.0f ? 1.0f / l : 0.0f;
        float* out = dst + ((size_t)b * q_seq_len + qi) * q_hidden + (size_t)head * DENSE_GQA_D + ocol;
#pragma unroll
        for (int j = 0; j < 16; ++j) out[j] = acc[j] * inv;
    }
}
// Generated from src/tile/families/lora_up_add_f32.zig.
// Rank-r adapter epilogue: out = base + scale * down @ up^T,
// F32, base/out [rows, out_dim], down [rows, rank], up [out_dim, rank],
// rank <= 64. One block = 8 rows x 256 output columns; the 8 down rows sit in
// shared memory, each thread reads its up row once for all 8 rows.
extern "C" __global__ void __launch_bounds__(256) memorilla_lora_up_add_f32(
    float* __restrict__ out,
    const float* __restrict__ base,
    const float* __restrict__ down,
    const float* __restrict__ up,
    float scale,
    unsigned int rows,
    unsigned int out_dim,
    unsigned int rank)
{
    __shared__ float sd[8][64];
    if (rank == 0u || rank > 64u) return;
    const unsigned int r0 = blockIdx.x * 8u;
    const unsigned int j = blockIdx.y * 256u + threadIdx.x;
    for (unsigned int i = threadIdx.x; i < 8u * rank; i += 256u) {
        const unsigned int rr = i / rank, k = i % rank;
        sd[rr][k] = (r0 + rr < rows) ? down[(size_t)(r0 + rr) * rank + k] : 0.f;
    }
    __syncthreads();
    if (j >= out_dim) return;
    float acc[8];
#pragma unroll
    for (int rr = 0; rr < 8; ++rr) acc[rr] = 0.f;
    const float* uj = up + (size_t)j * rank;
    for (unsigned int k = 0; k < rank; ++k) {
        const float w = uj[k];
#pragma unroll
        for (int rr = 0; rr < 8; ++rr) acc[rr] = fmaf(sd[rr][k], w, acc[rr]);
    }
#pragma unroll
    for (int rr = 0; rr < 8; ++rr) {
        const unsigned int r = r0 + rr;
        if (r < rows) {
            const size_t o = (size_t)r * out_dim + j;
            out[o] = base[o] + scale * acc[rr];
        }
    }
}
