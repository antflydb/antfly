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

inline void project_q4_indexed_row(device const float *input, device const uchar *weight,
    device float *output, constant termite_metal_linear_id_params &p, uint r, uint input_row,
    uint expert, ushort lane, ushort sgitg, uint3 tg) {
    const uint NR0 = 4u; const uint NSG = 2u; const uint NQ = 16u; const uint NW = 32u; uint first_o = (tg.x * NSG + uint(sgitg)) * NR0; if (r >= p.rows || lane >= NW) return;
    if (expert >= p.expert_count) { if (lane == 0u) { uint idx = r * p.out_dim + first_o; TERMITE_FOR_UNROLL (uint row = 0u; row < NR0; ++row) if (first_o + row < p.out_dim) output[idx + row] = 0.0f; } return; }
    uint ix = lane / (NW / NQ); uint il = (lane - ix * (NW / NQ)) * 8u; uint ib0 = ix; uint in_row = input_row * p.in_dim; uint expert_row = expert * p.source_out_dim + p.row_offset; float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    for (uint b = ib0; b < p.row_blocks; b += NQ) { float yl[16]; float sumy = 0.0f; uint in_off = in_row + b * 32u + il; TERMITE_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { float x0 = input[in_off + i]; float x1 = input[in_off + i + 1u]; float x16 = input[in_off + 16u + i]; float x17 = input[in_off + 16u + i + 1u]; sumy += x0 + x1 + x16 + x17; yl[i] = x0; yl[i + 1u] = x1 / 256.0f; yl[i + 8u] = x16 / 16.0f; yl[i + 9u] = x17 / 4096.0f; } TERMITE_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { uint o = first_o + row; if (o >= p.out_dim) continue; uint off = (expert_row + o) * p.row_blocks * 18u + b * 18u; ushort bits = (ushort(weight[off + 1]) << 8) | ushort(weight[off]); float d = float(as_type<half>(bits)); const device ushort *qs = reinterpret_cast<const device ushort *>(weight + off + 2u) + (il >> 1); float qacc[4] = {0.0f, 0.0f, 0.0f, 0.0f}; TERMITE_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { uint packed = uint(qs[i >> 1]); qacc[0] += yl[i] * float(packed & 0x000Fu); qacc[1] += yl[i + 1u] * float(packed & 0x0F00u); qacc[2] += yl[i + 8u] * float(packed & 0x00F0u); qacc[3] += yl[i + 9u] * float(packed & 0xF000u); } acc[row] += d * (qacc[0] + qacc[1] + qacc[2] + qacc[3] - 8.0f * sumy); } }
    TERMITE_FOR_UNROLL (uint row = 0u; row < NR0; ++row) acc[row] = simd_sum(acc[row]); if (lane == 0u) { uint idx = r * p.out_dim + first_o; TERMITE_FOR_UNROLL (uint row = 0u; row < NR0; ++row) if (first_o + row < p.out_dim) output[idx + row] = acc[row]; }
}

kernel void termite_q4_0_linear_id(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint *expert_ids [[buffer(3)]], constant termite_metal_linear_id_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    if (tg.y >= p.rows) return;
    project_q4_indexed_row(input, weight, output, p, tg.y, p.reserved ? tg.y / p.reserved : tg.y, expert_ids[tg.y], lane, sgitg, tg);
}

kernel void q4_0_routed_short_projection(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint2 *short_rows [[buffer(3)]], constant termite_metal_linear_id_params &p [[buffer(4)]], device const uint *routes [[buffer(5)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    const uint2 pair = short_rows[tg.y];
    project_q4_indexed_row(input, weight, output, p, pair.x, p.reserved ? routes[pair.x] / p.reserved : pair.x, pair.y, lane, sgitg, tg);
}

// For a run of one expert, reuse its packed weights across two input rows.
// The explicit FMA fixes the block accumulation rounding of the indexed control.
inline void load_q4_input_pair(device const float *input, uint in_dim, uint2 rows,
                               uint block, uint il, thread float (&yl)[2][16],
                               thread float (&sumy)[2]) {
    #pragma unroll
    for (uint r=0;r<2;r++) {
        sumy[r]=0.0f;
        const uint start=rows[r]*in_dim+block*32u+il;
        #pragma unroll
        for (uint i=0;i<8;i+=2) {
            const float x0=input[start+i], x1=input[start+i+1], x16=input[start+i+16], x17=input[start+i+17];
            sumy[r]+=x0+x1+x16+x17;
            yl[r][i]=x0;
            yl[r][i+1]=x1/256.0f;
            yl[r][i+8]=x16/16.0f;
            yl[r][i+9]=x17/4096.0f;
        }
    }
}

template<bool Sequential>
inline float2 indexed_q4_two_row_block(device const uchar *packed, uint il,
                                       thread const float (&yl)[2][16], thread const float (&sumy)[2], float2 accum) {
    const ushort bits=(ushort(packed[1])<<8)|ushort(packed[0]);
    const float d=float(as_type<half>(bits));
    const device ushort *qs=reinterpret_cast<const device ushort*>(packed+2)+(il>>1);
    float2 total=0.0f;
    if (Sequential) {
        #pragma unroll
        for (uint i=0;i<8;i+=2) {
            const uint q=uint(qs[i>>1]);
            total+=float2(yl[0][i],yl[1][i])*float(q&0xfu);
            total+=float2(yl[0][i+1],yl[1][i+1])*float(q&0xf00u);
            total+=float2(yl[0][i+8],yl[1][i+8])*float(q&0xf0u);
            total+=float2(yl[0][i+9],yl[1][i+9])*float(q&0xf000u);
        }
    } else {
        float2 qacc[4]={0.0f,0.0f,0.0f,0.0f};
        #pragma unroll
        for (uint i=0;i<8;i+=2) {
            const uint q=uint(qs[i>>1]);
            qacc[0]+=float2(yl[0][i],yl[1][i])*float(q&0xfu);
            qacc[1]+=float2(yl[0][i+1],yl[1][i+1])*float(q&0xf00u);
            qacc[2]+=float2(yl[0][i+8],yl[1][i+8])*float(q&0xf0u);
            qacc[3]+=float2(yl[0][i+9],yl[1][i+9])*float(q&0xf000u);
        }
        total=qacc[0]+qacc[1]+qacc[2]+qacc[3];
    }
    return fma(float2(d),total-8.0f*float2(sumy[0],sumy[1]),accum);
}

template<bool Pair>
inline void indexed_q4_two_rows(device const float *input, device const uchar *a, device const uchar *b,
                               device float *first, device float *second,
                               constant termite_metal_linear_id_params &p,
                               constant termite_metal_linear_id_params &up,
                               ushort lane, ushort sg, uint3 tg) {
    constexpr uint Outputs = 4u;
    const uint row=tg.y*2u;
    if (row>=p.rows) return;
    const uint2 rows=uint2(row,min(row+1u,p.rows-1u));
    const uint col0=(tg.x*2u+uint(sg))*Outputs;
    const uint il=(uint(lane)%2u)*8u;
    float2 acc_a[Outputs]={}, acc_b[Outputs]={};
    for (uint k=uint(lane)/2u;k<p.row_blocks;k+=16u) {
        float yl[2][16], sumy[2];
        load_q4_input_pair(input,p.in_dim,rows,k,il,yl,sumy);
        #pragma unroll
        for (uint c=0;c<Outputs;c++) {
            uint output_col=col0+c;
            if (output_col>=p.out_dim) continue;
            const uint offset=((p.row_offset+output_col)*p.row_blocks+k)*18u;
            acc_a[c]=indexed_q4_two_row_block<Pair>(a+offset,il,yl,sumy,acc_a[c]);
            if (Pair) {
                const uint up_offset=((up.row_offset+output_col)*up.row_blocks+k)*18u;
                acc_b[c]=indexed_q4_two_row_block<true>(b+up_offset,il,yl,sumy,acc_b[c]);
            }
        }
    }
    #pragma unroll
    for (uint c=0;c<Outputs;c++) {
        const float2 ta=float2(simd_sum(acc_a[c].x),simd_sum(acc_a[c].y));
        const float2 tb=Pair?float2(simd_sum(acc_b[c].x),simd_sum(acc_b[c].y)):float2(0.0f);
        const uint col=col0+c;
        if (lane==0u && col<p.out_dim) {
            first[row*p.out_dim+col]=ta.x;
            if (Pair) second[row*p.out_dim+col]=tb.x;
            if (rows.y!=row) {
                first[rows.y*p.out_dim+col]=ta.y;
                if (Pair) second[rows.y*p.out_dim+col]=tb.y;
            }
        }
    }
}
#define TWO_ROW_SINGLE(NAME) \
kernel void NAME(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], \
                 device float *out [[buffer(2)]], constant termite_metal_linear_id_params &p [[buffer(4)]], \
                 ushort lane [[thread_index_in_simdgroup]], ushort sg [[simdgroup_index_in_threadgroup]], \
                 uint3 tg [[threadgroup_position_in_grid]]) { \
    indexed_q4_two_rows<false>(input,weight,weight,out,out,p,p,lane,sg,tg); \
}
#define TWO_ROW_PAIR(NAME) \
kernel void NAME(device const float *input [[buffer(0)]], device const uchar *a [[buffer(1)]], \
                 device const uchar *b [[buffer(2)]], device float *first [[buffer(3)]], \
                 device float *second [[buffer(4)]], constant termite_metal_linear_pair_id_params &p [[buffer(6)]], \
                 ushort lane [[thread_index_in_simdgroup]], ushort sg [[simdgroup_index_in_threadgroup]], \
                 uint3 tg [[threadgroup_position_in_grid]]) { \
    indexed_q4_two_rows<true>(input,a,b,first,second,p.first,p.second,lane,sg,tg); \
}
TWO_ROW_SINGLE(indexed_q4_f32_two_rows)
TWO_ROW_PAIR(paired_indexed_q4_f32_two_rows)
#undef TWO_ROW_SINGLE
#undef TWO_ROW_PAIR
