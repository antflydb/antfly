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

//! Gated delta recurrence schedules at head dimension 128, for Metal
//! (`recurrence.direct`) and, in `cuda_source`, the CUDA standalone image
//! `gated_delta_recurrent.ptx`.
//!
//! Every kernel advances the same recurrence over a `[head][key][value]`
//! state matrix, one token at a time: `s *= decay`, `memory = sum_k s k`,
//! `delta = (v - memory) * beta`, `s += k * delta`, `out = sum_k s q`. They
//! differ in how a value column's 128 keys are spread over threads and in
//! what is fused around the update. `lib/tile`'s `gated_delta_step.zig`
//! describes the single fused step shared with CUDA; these are separately
//! tuned Metal schedules.
//!
//! | entry | schedule |
//! |-------|----------|
//! | `antfly_lightonocr3_recurrent_parallel` | fused step over a table of rows; 16 SIMD groups own eight value columns each, four keys per lane, then RMS and SiLU gate |
//! | `antfly_lightonocr3_recurrent_parallel_from` | the same step reading each row's state from a separate source buffer (a planned step's other slot) |
//! | `antfly_qwen35_fused_decode` | fused single-token step; one thread per value column walks the 128 keys serially |
//! | `antfly_gdn_causal_conv_vec4_f32` | four-tap causal depthwise conv plus SiLU, four channels per thread |
//! | `antfly_gdn_causal_conv_f32` | the same conv, one channel per thread, through `antfly_causal_depthwise` |
//! | `antfly_qwen35_recurrent_decode` | token stream, one thread per value column, state in device memory |
//! | `antfly_qwen35_recurrent_columns4` | ABI shell over `antfly_qwen35_recurrent_columns_body<4>` |
//! | `antfly_qwen35_recurrent` | token stream, one SIMD group per value column, four keys per lane held in registers |
//! | `antfly_gated_delta_f32_strict_columns4` | four value columns per SIMD group in the one-column schedule's reduction order |
//!
//! The entry names are a device ABI and keep their historical prefixes.
//! Each entry's `native-program:indent` line sets the indentation of its
//! string literals in the generated host source.
//! `CoreRow`, `CoreStateSource`, `CoreParams`, `antfly_qwen35_params`,
//! `antfly_gdn_fused_prepare`, `antfly_causal_depthwise` and
//! `antfly_qwen35_recurrent_columns_body` are defined earlier in the same
//! translation unit.

/// The Metal family (`recurrence.direct`).
pub const metal_source =
    \\// native-program:entry antfly_lightonocr3_recurrent_parallel
    \\// native-program:indent 8
    \\// One row's step. The state is read from `state_in` and written to the
    \\// row's state buffer; the in-place entry passes that buffer for both. Each
    \\// lane reads every element it writes before writing it, so the two
    \\// entries compute the same values.
    \\__attribute__((always_inline)) inline void antfly_lightonocr3_recurrent_row(constant CoreRow &r, device const float *state_in, uint2 group,
    \\        uint d, ushort lane, ushort simd, threadgroup float *q, threadgroup float *k, threadgroup float *values,
    \\        threadgroup float *reduction, threadgroup float *scales) {
    \\    constant CoreParams &p = r.params;
    \\    uint h = group.x;
    \\    device const float *mixed = r.buffers[0];
    \\    device const float *weight = r.buffers[1];
    \\    device const float *beta = r.buffers[2];
    \\    device const float *a = r.buffers[3];
    \\    device const float *alog = r.buffers[4];
    \\    device const float *dt = r.buffers[5];
    \\    device const float *history = r.buffers[6];
    \\    device float *next = r.buffers[7];
    \\    device float *state = r.buffers[8];
    \\    device float *conv = r.buffers[9];
    \\    device float *gates = r.buffers[10];
    \\    device float *core = r.buffers[11];
    \\    device const float *z = r.buffers[12];
    \\    device const float *norm = r.buffers[13];
    \\    device float *output = r.buffers[14];
    \\
    \\    const uint TM = 8, SG = 128 / TM;
    \\    antfly_gdn_fused_prepare<true>(mixed,weight,beta,a,alog,dt,history,next,conv,gates,p,h,d,uint(lane),uint(simd),q,k,values,reduction,scales,core!=nullptr);
    \\    uint col = simd * TM;
    \\    float4 memories[TM / 4], previous[4][TM / 4], outputs[TM / 4];
    \\#pragma unroll
    \\    for (uint t = 0; t < TM / 4; t++)
    \\        memories[t] = 0;
    \\#pragma unroll
    \\    for (uint i = 0; i < 4; i++) {
    \\        uint key = lane * 4 + i;
    \\#pragma unroll
    \\        for (uint t = 0; t < TM / 4; t++) {
    \\            float4 v = p.initialized
    \\                           ? *((device const float4 *)(state_in + h * 128 * 128 + key * 128 + col + t * 4))
    \\                           : float4(0);
    \\            previous[i][t] = v * scales[2];
    \\            memories[t] += previous[i][t] * k[key];
    \\        }
    \\    }
    \\#pragma unroll
    \\    for (uint t = 0; t < TM / 4; t++) {
    \\        float4 memory = float4(simd_sum(memories[t].x), simd_sum(memories[t].y), simd_sum(memories[t].z),
    \\                               simd_sum(memories[t].w));
    \\        float4 delta = (float4(values[col + t * 4], values[col + t * 4 + 1], values[col + t * 4 + 2],
    \\                               values[col + t * 4 + 3]) -
    \\                        memory) *
    \\                       scales[3];
    \\        outputs[t] = 0;
    \\#pragma unroll
    \\        for (uint i = 0; i < 4; i++) {
    \\            uint key = lane * 4 + i;
    \\            float4 v = previous[i][t] + k[key] * delta;
    \\            *((device float4 *)(state + h * 128 * 128 + key * 128 + col + t * 4)) = v;
    \\            outputs[t] += v * q[key];
    \\        }
    \\        outputs[t] = float4(simd_sum(outputs[t].x), simd_sum(outputs[t].y), simd_sum(outputs[t].z),
    \\                            simd_sum(outputs[t].w));
    \\    }
    \\    if (lane == 0) {
    \\        float sum = 0;
    \\#pragma unroll
    \\        for (uint t = 0; t < TM / 4; t++) {
    \\            float4 v = outputs[t];
    \\            sum += dot(v, v);
    \\            if (core != nullptr) *((device float4 *)(core + h * 128 + col + t * 4)) = v;
    \\        }
    \\        reduction[simd] = sum;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (d == 0) {
    \\        float sum = 0;
    \\        for (uint s = 0; s < SG; s++)
    \\            sum += reduction[s];
    \\        scales[0] = 1.0f / sqrt(sum / 128.0f + 1e-6f);
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (lane == 0) {
    \\#pragma unroll
    \\        for (uint t = 0; t < TM / 4; t++) {
    \\            float4 gate = *((device const float4 *)(z + h * 128 + col + t * 4)),
    \\                   n = *((device const float4 *)(norm + col + t * 4));
    \\            *((device float4 *)(output + h * 128 + col + t * 4)) =
    \\                outputs[t] * scales[0] * n * (gate / (1.0f + exp(-gate)));
    \\        }
    \\    }
    \\}
    \\kernel void antfly_lightonocr3_recurrent_parallel(constant CoreRow *rows [[buffer(0)]],
    \\                                                   uint2 group [[threadgroup_position_in_grid]],
    \\                                                   uint d [[thread_index_in_threadgroup]],
    \\                                                   ushort lane [[thread_index_in_simdgroup]],
    \\                                                   ushort simd [[simdgroup_index_in_threadgroup]]) {
    \\    threadgroup float q[128], k[128], values[128], reduction[64], scales[4];
    \\    constant CoreRow &r = rows[group.y];
    \\    antfly_lightonocr3_recurrent_row(r, r.buffers[8], group, d, lane, simd, q, k, values, reduction, scales);
    \\}
    \\// native-program:entry antfly_qwen35_fused_decode
    \\// native-program:indent 11
    \\kernel void antfly_qwen35_fused_decode(
    \\    device const float *mixed [[buffer(0)]], device const float *weight [[buffer(1)]],
    \\    device const float *beta [[buffer(2)]], device const float *a [[buffer(3)]],
    \\    device const float *alog [[buffer(4)]], device const float *dt [[buffer(5)]],
    \\    device const float *history [[buffer(6)]], device float *next [[buffer(7)]],
    \\    device float *state [[buffer(8)]], device float *conv [[buffer(9)]],
    \\    device float *gates [[buffer(10)]], device float *core [[buffer(11)]],
    \\    device const float *z [[buffer(12)]], device const float *norm [[buffer(13)]],
    \\    device float *output [[buffer(14)]], constant antfly_qwen35_params &p [[buffer(15)]],
    \\    uint h [[threadgroup_position_in_grid]], uint d [[thread_index_in_threadgroup]],
    \\    ushort lane [[thread_index_in_simdgroup]], ushort simd [[simdgroup_index_in_threadgroup]]) {
    \\    threadgroup float q[128], k[128], reduction[12], scales[4];
    \\    float value_input=antfly_gdn_fused_prepare<false>(mixed,weight,beta,a,alog,dt,history,next,conv,gates,p,h,d,uint(lane),uint(simd),q,k,q,reduction,scales);
    \\    uint base=h*128*128+d;
    \\    float memory=0;
    \\    for(uint row=0;row<128;row++) {
    \\        float value=p.initialized?state[base+row*128]:0.0f;
    \\        memory+=(value*scales[2])*k[row];
    \\    }
    \\    float delta=(value_input-memory)*scales[3],value=0;
    \\    for(uint row=0;row<128;row++) {
    \\        float previous=p.initialized?state[base+row*128]:0.0f;
    \\        float updated=previous*scales[2]+k[row]*delta;
    \\        state[base+row*128]=updated;value+=updated*q[row];
    \\    }
    \\    core[h*128+d]=value;
    \\    float sum=simd_sum(value*value);
    \\    if(lane==0)reduction[8+simd]=sum;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if(d==0) {
    \\        float sum=0;for(uint s=0;s<4;s++)sum+=reduction[8+s];
    \\        scales[0]=1.0f/sqrt(sum/128.0f+1e-6f);
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    float gate=z[h*128+d];
    \\    output[h*128+d]=value*scales[0]*norm[d]*(gate/(1.0f+exp(-gate)));
    \\}
    \\// native-program:entry antfly_gdn_causal_conv_vec4_f32
    \\// native-program:indent 11
    \\kernel void antfly_gdn_causal_conv_vec4_f32(device const float*mixed[[buffer(0)]],device const float*weight[[buffer(1)]],device const float*history[[buffer(6)]],device float*conv[[buffer(9)]],constant antfly_qwen35_params&p[[buffer(15)]],uint gid[[thread_position_in_grid]]){
    \\ uint channels=(2*p.key_heads+p.value_heads)*p.dim;
    \\ if(gid>=p.seq*(channels/4))return;uint t=gid/(channels/4),c=gid%(channels/4)*4;
    \\ float4 w0=*((device const float4*)(weight+c*4)),w1=*((device const float4*)(weight+(c+1)*4)),w2=*((device const float4*)(weight+(c+2)*4)),w3=*((device const float4*)(weight+(c+3)*4));
    \\ float4 sum=0;
    \\ #pragma unroll
    \\ for(uint k=0;k<4;k++){int src=int(t)+int(k)-3;float4 x=0;if(src>=0)x=*((device const float4*)(mixed+uint(src)*channels+c));else if(p.initialized)x=float4(history[c*4+uint(4+src)],history[(c+1)*4+uint(4+src)],history[(c+2)*4+uint(4+src)],history[(c+3)*4+uint(4+src)]);sum+=x*float4(w0[k],w1[k],w2[k],w3[k]);}
    \\ *((device float4*)(conv+t*channels+c))=sum/(1.0f+exp(-sum));
    \\}
    \\// native-program:entry antfly_gdn_causal_conv_f32
    \\// native-program:indent 11
    \\kernel void antfly_gdn_causal_conv_f32(device const float *mixed [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *history [[buffer(6)]], device float *conv [[buffer(9)]], constant antfly_qwen35_params &p [[buffer(15)]], uint gid [[thread_position_in_grid]]) {
    \\    uint channels=(2*p.key_heads+p.value_heads)*p.dim;if(gid>=p.seq*channels)return;
    \\    conv[gid]=antfly_causal_depthwise<true,true,true,false>(mixed,weight,history,gid/channels,gid%channels,channels,p.kernel_size,p.initialized);
    \\}
    \\// native-program:entry antfly_qwen35_recurrent_decode
    \\// native-program:indent 11
    \\kernel void antfly_qwen35_recurrent_decode(device float *state [[buffer(8)]], device const float *conv [[buffer(9)]], device const float *gates [[buffer(10)]], device float *output [[buffer(11)]], constant antfly_qwen35_params &p [[buffer(15)]], uint gid [[thread_position_in_grid]]) {
    \\    if(gid>=p.value_heads*p.dim)return;
    \\    uint h=gid/p.dim,col=gid%p.dim,kh=h/(p.value_heads/p.key_heads);
    \\    uint channels=(2*p.key_heads+p.value_heads)*p.dim;
    \\    uint base=h*p.dim*p.dim+col;
    \\    if(!p.initialized)for(uint k=0;k<p.dim;k++)state[base+k*p.dim]=0.0f;
    \\    // Each lane owns one value column for the entire token stream. Adjacent
    \\    // lanes access adjacent state elements; columns and heads are independent.
    \\    for(uint t=0;t<p.seq;t++) {
    \\        uint qb=t*channels+kh*p.dim,kb=qb+p.key_heads*p.dim;
    \\        float decay=gates[(t*p.value_heads+h)*2],beta=gates[(t*p.value_heads+h)*2+1];
    \\        float memory=0;
    \\        for(uint k=0;k<p.dim;k++)memory+=(state[base+k*p.dim]*decay)*conv[kb+k];
    \\        float value=conv[t*channels+2*p.key_heads*p.dim+h*p.dim+col];
    \\        float delta=(value-memory)*beta,out=0;
    \\        for(uint k=0;k<p.dim;k++) {
    \\            float decayed=state[base+k*p.dim]*decay;
    \\            float updated=decayed+conv[kb+k]*delta;
    \\            state[base+k*p.dim]=updated;
    \\            out+=updated*conv[qb+k];
    \\        }
    \\        output[(t*p.value_heads+h)*p.dim+col]=out;
    \\    }
    \\}
    \\// native-program:entry antfly_qwen35_recurrent_columns4
    \\// native-program:indent 11
    \\kernel void antfly_qwen35_recurrent_columns4(device float*s[[buffer(8)]],device const float*x[[buffer(9)]],device const float*g[[buffer(10)]],device float*y[[buffer(11)]],constant antfly_qwen35_params&p[[buffer(15)]],uint gid[[thread_position_in_grid]],uint lane[[thread_index_in_simdgroup]]){antfly_qwen35_recurrent_columns_body<4>(s,x,g,y,p,gid,lane);}
    \\// native-program:entry antfly_qwen35_recurrent
    \\// native-program:indent 11
    \\kernel void antfly_qwen35_recurrent(device float *state [[buffer(8)]], device const float *conv [[buffer(9)]], device const float *gates [[buffer(10)]], device float *output [[buffer(11)]], constant antfly_qwen35_params &p [[buffer(15)]], uint gid [[thread_position_in_grid]], ushort lane [[thread_index_in_simdgroup]]) {
    \\    uint column=gid/32;
    \\    if(column>=p.value_heads*128)return;
    \\    uint h=column/128,col=column%128,kh=h/(p.value_heads/p.key_heads);
    \\    uint channels=(2*p.key_heads+p.value_heads)*128;
    \\    uint base=h*128*128+uint(lane)*128+col;
    \\    // A SIMD group owns one value column: four recurrent values per lane.
    \\    // Only the initial/final state touches device memory across the stream.
    \\    float4 values=p.initialized?float4(state[base],state[base+32*128],state[base+64*128],state[base+96*128]):float4(0.0f);
    \\    for(uint t=0;t<p.seq;t++) {
    \\        uint qb=t*channels+kh*128+uint(lane),kb=qb+p.key_heads*128;
    \\        float4 q=float4(conv[qb],conv[qb+32],conv[qb+64],conv[qb+96]);
    \\        float4 k=float4(conv[kb],conv[kb+32],conv[kb+64],conv[kb+96]);
    \\        float decay=gates[(t*p.value_heads+h)*2],beta=gates[(t*p.value_heads+h)*2+1];
    \\        values*=decay;
    \\        float memory=simd_sum(dot(values,k));
    \\        float value=conv[t*channels+2*p.key_heads*128+h*128+col];
    \\        float delta=(value-memory)*beta;
    \\        values+=k*delta;
    \\        float out=simd_sum(dot(values,q));
    \\        if(lane==0)output[(t*p.value_heads+h)*128+col]=out;
    \\    }
    \\    state[base]=values.x;state[base+32*128]=values.y;state[base+64*128]=values.z;state[base+96*128]=values.w;
    \\}
    \\// native-program:entry antfly_gated_delta_f32_strict_columns4
    \\// native-program:indent 11
    \\kernel void antfly_gated_delta_f32_strict_columns4(
    \\    device float *state [[buffer(8)]], device const float *conv [[buffer(9)]],
    \\    device const float *gates [[buffer(10)]], device float *output [[buffer(11)]],
    \\    constant antfly_qwen35_params &p [[buffer(15)]], uint gid [[thread_position_in_grid]],
    \\    ushort lane [[thread_index_in_simdgroup]]) {
    \\    const uint group = gid / 32u;
    \\    const uint head = group / 32u;
    \\    if (head >= p.value_heads) return;
    \\    const uint column = (group % 32u) * 4u;
    \\    const uint key_head = head / (p.value_heads / p.key_heads);
    \\    const uint channels = (2u * p.key_heads + p.value_heads) * 128u;
    \\    const uint base = head * 128u * 128u + uint(lane) * 128u + column;
    \\    float4 values[4];
    \\#pragma unroll
    \\    for (uint c = 0; c < 4; ++c) {
    \\        values[c] = p.initialized ? float4(state[base+c], state[base+32u*128u+c],
    \\                                          state[base+64u*128u+c], state[base+96u*128u+c]) : float4(0);
    \\    }
    \\    for (uint t = 0; t < p.seq; ++t) {
    \\        const uint qb = t * channels + key_head * 128u + uint(lane);
    \\        const uint kb = qb + p.key_heads * 128u;
    \\        const float4 q = float4(conv[qb], conv[qb+32u], conv[qb+64u], conv[qb+96u]);
    \\        const float4 k = float4(conv[kb], conv[kb+32u], conv[kb+64u], conv[kb+96u]);
    \\        const uint gate = (t * p.value_heads + head) * 2u;
    \\        const float decay = gates[gate], beta = gates[gate+1u];
    \\        const uint vb = t * channels + (2u * p.key_heads + head) * 128u + column;
    \\        const uint ob = (t * p.value_heads + head) * 128u + column;
    \\        // Keep the four key coordinates and SIMD reduction of the one-column schedule.
    \\        // Each independent value column consumes the same lane's Q, K and gate loads.
    \\#pragma unroll
    \\        for (uint c = 0; c < 4; ++c) {
    \\            values[c] *= decay;
    \\            const float memory = simd_sum(dot(values[c], k));
    \\            const float delta = (conv[vb+c] - memory) * beta;
    \\            values[c] += k * delta;
    \\            const float out = simd_sum(dot(values[c], q));
    \\            if (lane == 0) output[ob+c] = out;
    \\        }
    \\    }
    \\#pragma unroll
    \\    for (uint c = 0; c < 4; ++c) {
    \\        state[base+c] = values[c].x;
    \\        state[base+32u*128u+c] = values[c].y;
    \\        state[base+64u*128u+c] = values[c].z;
    \\        state[base+96u*128u+c] = values[c].w;
    \\    }
    \\}
    \\// native-program:entry antfly_lightonocr3_recurrent_parallel_from
    \\// native-program:indent 8
    \\// The same step reading each row's state from `sources` (a planned step's
    \\// other slot), so the slot it writes needs no copy of it first.
    \\kernel void antfly_lightonocr3_recurrent_parallel_from(constant CoreRow *rows [[buffer(0)]],
    \\                                                        constant CoreStateSource *sources [[buffer(1)]],
    \\                                                        uint2 group [[threadgroup_position_in_grid]],
    \\                                                        uint d [[thread_index_in_threadgroup]],
    \\                                                        ushort lane [[thread_index_in_simdgroup]],
    \\                                                        ushort simd [[simdgroup_index_in_threadgroup]]) {
    \\    threadgroup float q[128], k[128], values[128], reduction[64], scales[4];
    \\    antfly_lightonocr3_recurrent_row(rows[group.y], sources[group.y].state, group, d, lane, simd, q, k, values, reduction, scales);
    \\}
    \\
;

const std = @import("std");

test "gated delta recurrence Metal source carries its nine schedules in order" {
    const entries = [_][]const u8{
        "antfly_lightonocr3_recurrent_parallel",
        "antfly_qwen35_fused_decode",
        "antfly_gdn_causal_conv_vec4_f32",
        "antfly_gdn_causal_conv_f32",
        "antfly_qwen35_recurrent_decode",
        "antfly_qwen35_recurrent_columns4",
        "antfly_qwen35_recurrent",
        "antfly_gated_delta_f32_strict_columns4",
        "antfly_lightonocr3_recurrent_parallel_from",
    };
    var cursor: usize = 0;
    inline for (entries) |name| {
        const marker = "// native-program:entry " ++ name ++ "\n";
        cursor = (std.mem.indexOfPos(u8, metal_source, cursor, marker) orelse return error.MissingEntry) + marker.len;
        const kernel = "kernel void " ++ name ++ "(";
        cursor = (std.mem.indexOfPos(u8, metal_source, cursor, kernel) orelse return error.MissingKernel) + kernel.len;
    }
    try std.testing.expectEqual(entries.len, std.mem.count(u8, metal_source, "// native-program:entry "));
    try std.testing.expect(std.mem.startsWith(u8, metal_source, "// native-program:entry "));
    try std.testing.expect(std.mem.endsWith(u8, metal_source, "}\n"));
    try std.testing.expectEqual(entries.len, std.mem.count(u8, metal_source, "// native-program:indent "));
}

/// CUDA gated delta recurrence programs (`gated_delta`, entries `antfly_gdn_*`):
/// causal depthwise convolution with SiLU, Q/K L2 normalization, the
/// head-dimension-128 recurrence `s *= decay; delta = (v - s k) beta;
/// s += k delta; out = s q` in single-token, batched, prefix, ragged and
/// cached-gate schedules, the gated RMS output norm, projection splitting,
/// and the fused decode, speculative verify and matching-commit steps.
///
/// Tile codegen writes this source to
/// `pkg/inference/src/ops/cuda/prototypes/gated_delta_recurrent.cu`;
/// `scripts/regen_cuda_standalone.py` builds `gated_delta_recurrent.ptx`
/// (CUDA 13.0, compute_75). The Metal schedules of the same recurrence are
/// `metal_source` above.
pub const cuda_source =
    \\#include "../../gpu/depthwise_program.h"
    \\#include <math.h>
    \\
    \\__device__ __forceinline__ void conv_channel(
    \\    const float *x, const float *weight, const float *history,
    \\    float *next_history, float *out, int seq, int channels, int initialized, int c) {
    \\    if (c >= channels) return;
    \\    for (int t = 0; t < seq; ++t) {
    \\        out[t*channels+c]=antfly_causal_depthwise<true,true,true,false,4>(x,weight,history,t,c,channels,4u,initialized);
    \\    }
    \\    // History is always the last four samples, left-padded with zero for a
    \\    // fresh short prefix, so continuation consumes the same causal window.
    \\    for (int k = 0; k < 4; ++k) {
    \\        int source = seq + k - 4;
    \\        next_history[c * 4 + k] = source >= 0 && source < seq
    \\            ? x[source * channels + c]
    \\            : (initialized && source < 0 ? history[c * 4 + source + 4] : 0.0f);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_causal_conv(
    \\    const float *x, const float *weight, const float *history,
    \\    float *next_history, float *out, int seq, int channels, int initialized) {
    \\    conv_channel(x, weight, history, next_history, out, seq, channels, initialized,
    \\                 blockIdx.x * blockDim.x + threadIdx.x);
    \\}
    \\
    \\__device__ float warp_sum(float x) {
    \\    for (int d = 16; d; d >>= 1) x += __shfl_down_sync(0xffffffffu, x, d);
    \\    return x;
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_normalize(float *conv, int channels, int key_heads) {
    \\    __shared__ float partial[4];
    \\    int d = threadIdx.x;
    \\    int head = blockIdx.x % (2 * key_heads);
    \\    int t = blockIdx.x / (2 * key_heads);
    \\    float *row = conv + t * channels + head * 128;
    \\    float v = row[d];
    \\    float sum = warp_sum(v * v);
    \\    if ((d & 31) == 0) partial[d >> 5] = sum;
    \\    __syncthreads();
    \\    if (d == 0) partial[0] = 1.0f / sqrtf(partial[0] + partial[1] + partial[2] + partial[3] + 1e-6f);
    \\    __syncthreads();
    \\    row[d] = v * partial[0] * (head < key_heads ? 0.08838834764831845f : 1.0f);
    \\}
    \\
    \\__device__ __forceinline__ void recurrent_head(
    \\    const float *conv, const float *beta, const float *a,
    \\    const float *a_log, const float *dt_bias, float *state, float *out,
    \\    int seq, int key_heads, int value_heads, int initialized, int vh, const float* cached_gates = nullptr) {
    \\    // Each warp owns eight value columns, distributed over four key partitions.
    \\    // State loads are contiguous in the value dimension and stay in registers
    \\    // for the complete prefix. Four warps cover 32 columns per block.
    \\    int lane = threadIdx.x & 31;
    \\    int key_partition = lane >> 3;
    \\    int column = blockIdx.x * 32 + (threadIdx.x >> 5) * 8 + (lane & 7);
    \\    int kh = vh / (value_heads / key_heads);
    \\    int channels = (2 * key_heads + value_heads) * 128;
    \\    int width = value_heads * 128;
    \\    float memory[32];
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; ++i) {
    \\        int k = key_partition * 32 + i;
    \\        memory[i] = initialized ? state[(vh * 128 + k) * 128 + column] : 0.0f;
    \\    }
    \\    for (int t = 0; t < seq; ++t) {
    \\        float decay, b;
    \\        if (cached_gates != nullptr) {
    \\            decay = cached_gates[t * width];
    \\            b = cached_gates[t * width + 1];
    \\        } else {
    \\            float p = a[t * value_heads + vh] + dt_bias[vh];
    \\            float softplus = p > 20.0f ? p : log1pf(expf(p));
    \\            decay = expf(-expf(a_log[vh]) * softplus);
    \\            b = 1.0f / (1.0f + expf(-beta[t * value_heads + vh]));
    \\        }
    \\        const float *q = conv + t * channels + kh * 128;
    \\        const float *k = q + key_heads * 128;
    \\        float prediction = 0;
    \\        #pragma unroll
    \\        for (int i = 0; i < 32; ++i) {
    \\            memory[i] *= decay;
    \\            prediction += memory[i] * k[key_partition * 32 + i];
    \\        }
    \\        prediction += __shfl_xor_sync(0xffffffffu, prediction, 8);
    \\        prediction += __shfl_xor_sync(0xffffffffu, prediction, 16);
    \\        float v = conv[t * channels + 2 * key_heads * 128 + vh * 128 + column];
    \\        float delta = (v - prediction) * b;
    \\        float result = 0;
    \\        #pragma unroll
    \\        for (int i = 0; i < 32; ++i) {
    \\            int index = key_partition * 32 + i;
    \\            memory[i] += k[index] * delta;
    \\            result += memory[i] * q[index];
    \\        }
    \\        result += __shfl_xor_sync(0xffffffffu, result, 8);
    \\        result += __shfl_xor_sync(0xffffffffu, result, 16);
    \\        if (key_partition == 0) out[t * width + vh * 128 + column] = result;
    \\    }
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; ++i)
    \\        state[(vh * 128 + key_partition * 32 + i) * 128 + column] = memory[i];
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_recurrent(
    \\    const float *conv, const float *beta, const float *a,
    \\    const float *a_log, const float *dt_bias, float *state, float *out,
    \\    int seq, int key_heads, int value_heads, int initialized) {
    \\    recurrent_head(conv, beta, a, a_log, dt_bias, state, out, seq,
    \\                   key_heads, value_heads, initialized, blockIdx.y);
    \\}
    \\
    \\// The final output buffer is private and not consumed until gated_norm.
    \\// Its first two values per token/head hold exact FP32 gates temporarily.
    \\// This removes 512 identical nonlinear evaluations per head and token.
    \\extern "C" __global__ void antfly_gdn_conv_cached_gates(
    \\    const float *x, const float *weight, const float *history,
    \\    float *next_history, float *out, int seq, int channels, int initialized,
    \\    const float *beta, const float *a, const float *a_log, const float *dt_bias,
    \\    float *cached, int value_heads) {
    \\    conv_channel(x, weight, history, next_history, out, seq, channels, initialized,
    \\                 blockIdx.x * blockDim.x + threadIdx.x);
    \\    const int head = blockIdx.x;
    \\    if (threadIdx.x == 0 && head < value_heads) {
    \\        for (int t = 0; t < seq; ++t) {
    \\            const float p = a[t * value_heads + head] + dt_bias[head];
    \\            const float softplus = p > 20.f ? p : log1pf(expf(p));
    \\            const int base = (t * value_heads + head) * 128;
    \\            cached[base] = expf(-expf(a_log[head]) * softplus);
    \\            cached[base+1] = 1.f / (1.f + expf(-beta[t * value_heads + head]));
    \\        }
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_recurrent_cached_gates(
    \\    const float *conv, const float *beta, const float *a,
    \\    const float *a_log, const float *dt_bias, float *state, float *out,
    \\    int seq, int key_heads, int value_heads, int initialized, const float* cached) {
    \\    recurrent_head(conv, beta, a, a_log, dt_bias, state, out, seq,
    \\                   key_heads, value_heads, initialized, blockIdx.y,
    \\                   cached + blockIdx.y * 128);
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_gated_norm(
    \\    const float *core, const float *z, const float *weight, float *out,
    \\    int value_heads, float eps) {
    \\    __shared__ float partial[4];
    \\    int d = threadIdx.x;
    \\    int index = blockIdx.x * 128 + d;
    \\    float v = core[index];
    \\    float sum = warp_sum(v * v);
    \\    if ((d & 31) == 0) partial[d >> 5] = sum;
    \\    __syncthreads();
    \\    if (d == 0) partial[0] = rsqrtf((partial[0] + partial[1] + partial[2] + partial[3]) / 128.0f + eps);
    \\    __syncthreads();
    \\    float gate = z[index];
    \\    out[index] = v * partial[0] * weight[d] * (gate / (1.0f + expf(-gate)));
    \\}
    \\
    \\// Snapshot page pointers by value. No persistent upload buffer or cross-stream
    \\// lifetime is introduced; all page state remains independently admitted.
    \\struct BatchPage { float *history, *next_history, *state; };
    \\struct BatchParams {
    \\    const float *mixed, *conv_weight;
    \\    float *conv;
    \\    const float *z, *beta, *a, *a_log, *dt_bias;
    \\    float *core;
    \\    const float *norm_weight;
    \\    float *out;
    \\    int key_heads, value_heads, items;
    \\    float eps;
    \\    BatchPage pages[64];
    \\};
    \\static_assert(sizeof(BatchPage) == 24 && sizeof(BatchParams) == 1640, "batch ABI");
    \\extern "C" __global__ void antfly_gdn_batch_conv(const __grid_constant__ BatchParams p) {
    \\    int page = blockIdx.y;
    \\    int channels = (2 * p.key_heads + p.value_heads) * 128;
    \\    conv_channel(p.mixed + page * channels, p.conv_weight,
    \\        p.pages[page].history, p.pages[page].next_history,
    \\        p.conv + page * channels, 1, channels, 1,
    \\        blockIdx.x * blockDim.x + threadIdx.x);
    \\}
    \\extern "C" __global__ void antfly_gdn_batch_recurrent(const __grid_constant__ BatchParams p) {
    \\    int page = blockIdx.y / p.value_heads;
    \\    int head = blockIdx.y % p.value_heads;
    \\    int channels = (2 * p.key_heads + p.value_heads) * 128;
    \\    int width = p.value_heads * 128;
    \\    recurrent_head(p.conv + page * channels,
    \\        p.beta + page * p.value_heads, p.a + page * p.value_heads,
    \\        p.a_log, p.dt_bias, p.pages[page].state, p.core + page * width,
    \\        1, p.key_heads, p.value_heads, 1, head);
    \\}
    \\
    \\// Keep the exact scalar/reduction order while removing two stream boundaries.
    \\// A 128-channel convolution block already owns one complete Q or K head.
    \\__device__ __forceinline__ void batch_conv_normalize(const BatchParams& p, bool cached) {
    \\    int page = blockIdx.y;
    \\    int channels = (2 * p.key_heads + p.value_heads) * 128;
    \\    int head = blockIdx.x;
    \\    int d = threadIdx.x;
    \\    conv_channel(p.mixed + page * channels, p.conv_weight,
    \\        p.pages[page].history, p.pages[page].next_history,
    \\        p.conv + page * channels, 1, channels, 1, head * 128 + d);
    \\    if (cached && d == 0 && head < p.value_heads) {
    \\        const float value = p.a[page * p.value_heads + head] + p.dt_bias[head];
    \\        const float softplus = value > 20.f ? value : log1pf(expf(value));
    \\        const int base = (page * p.value_heads + head) * 128;
    \\        p.out[base] = expf(-expf(p.a_log[head]) * softplus);
    \\        p.out[base+1] = 1.f / (1.f + expf(-p.beta[page * p.value_heads + head]));
    \\    }
    \\    if (head >= 2 * p.key_heads) return; // Uniform across this block.
    \\    __shared__ float partial[4];
    \\    __syncthreads();
    \\    float* row = p.conv + page * channels + head * 128;
    \\    float value = row[d];
    \\    float sum = warp_sum(value * value);
    \\    if ((d & 31) == 0) partial[d >> 5] = sum;
    \\    __syncthreads();
    \\    if (d == 0) partial[0] = 1.0f / sqrtf(partial[0] + partial[1] + partial[2] + partial[3] + 1e-6f);
    \\    __syncthreads();
    \\    row[d] = value * partial[0] * (head < p.key_heads ? 0.08838834764831845f : 1.0f);
    \\}
    \\
    \\__device__ __forceinline__ void batch_recurrent_norm(const BatchParams& p, bool cached) {
    \\    // Four old 128-thread column blocks become one 512-thread head block.
    \\    // recurrent_head's warp/key partition arithmetic remains identical.
    \\    int page = blockIdx.y / p.value_heads;
    \\    int head = blockIdx.y % p.value_heads;
    \\    int channels = (2 * p.key_heads + p.value_heads) * 128;
    \\    int width = p.value_heads * 128;
    \\    recurrent_head(p.conv + page * channels,
    \\        p.beta + page * p.value_heads, p.a + page * p.value_heads,
    \\        p.a_log, p.dt_bias, p.pages[page].state, p.core + page * width,
    \\        1, p.key_heads, p.value_heads, 1, head, cached ? p.out + (page * p.value_heads + head) * 128 : nullptr);
    \\    __shared__ float partial[4];
    \\    __syncthreads();
    \\    int d = threadIdx.x;
    \\    float value = 0;
    \\    if (d < 128) {
    \\        value = p.core[page * width + head * 128 + d];
    \\        float sum = warp_sum(value * value);
    \\        if ((d & 31) == 0) partial[d >> 5] = sum;
    \\    }
    \\    __syncthreads();
    \\    if (d == 0) partial[0] = rsqrtf((partial[0] + partial[1] + partial[2] + partial[3]) / 128.0f + p.eps);
    \\    __syncthreads();
    \\    if (d < 128) {
    \\        int index = page * width + head * 128 + d;
    \\        float gate = p.z[index];
    \\        p.out[index] = value * partial[0] * p.norm_weight[d] * (gate / (1.0f + expf(-gate)));
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_batch_conv_normalize(const __grid_constant__ BatchParams p) {
    \\    batch_conv_normalize(p, false);
    \\}
    \\extern "C" __global__ void antfly_gdn_batch_recurrent_norm(const __grid_constant__ BatchParams p) {
    \\    batch_recurrent_norm(p, false);
    \\}
    \\extern "C" __global__ void antfly_gdn_batch_conv_normalize_cached_gates(const __grid_constant__ BatchParams p) {
    \\    batch_conv_normalize(p, true);
    \\}
    \\extern "C" __global__ void antfly_gdn_batch_recurrent_norm_cached_gates(const __grid_constant__ BatchParams p) {
    \\    batch_recurrent_norm(p, true);
    \\}
    \\
    \\// Exactly split a packed FP32 projection at its original public boundaries.
    \\// Packing BF16 checkpoint rows changes neither operand precision nor layout.
    \\extern "C" __global__ void antfly_gdn_split_projections(
    \\    float* mixed, float* z, float* beta, float* a, const float* joined,
    \\    unsigned count, unsigned mixed_dim, unsigned z_dim, unsigned heads) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= count) return;
    \\    const unsigned stride = mixed_dim + z_dim + 2 * heads;
    \\    const unsigned row = i / stride, column = i % stride;
    \\    const float value = joined[i];
    \\    if (column < mixed_dim) mixed[row * mixed_dim + column] = value;
    \\    else if (column < mixed_dim + z_dim) z[row * z_dim + column - mixed_dim] = value;
    \\    else if (column < mixed_dim + z_dim + heads) beta[row * heads + column - mixed_dim - z_dim] = value;
    \\    else a[row * heads + column - mixed_dim - z_dim - heads] = value;
    \\}
    \\
    \\// Prefix tokens do not depend on each other's convolution outputs. Give each
    \\// token/channel head its own block, preserving the scalar F32 arithmetic and
    \\// the exact normalization reduction used by antfly_gdn_normalize.
    \\__device__ __forceinline__ void prefix_conv_normalize_cached_gates(
    \\    const float *x, const float *weight, const float *history,
    \\    float *next_history, float *out, int seq, int channels, int initialized,
    \\    const float *beta, const float *a, const float *a_log, const float *dt_bias,
    \\    float *cached, int value_heads, int head, int t) {
    \\    __shared__ float partial[4];
    \\    const int d = threadIdx.x;
    \\    const int c = head * 128 + d;
    \\    const int key_heads = (channels / 128 - value_heads) / 2;
    \\    float v=antfly_causal_depthwise<true,true,true,false,4>(x,weight,history,t,c,channels,4u,initialized);
    \\    if (head < 2 * key_heads) {
    \\        const float square = warp_sum(v * v);
    \\        if ((d & 31) == 0) partial[d >> 5] = square;
    \\        __syncthreads();
    \\        if (d == 0) partial[0] = 1.f / sqrtf(partial[0] + partial[1] + partial[2] + partial[3] + 1e-6f);
    \\        __syncthreads();
    \\        v = v * partial[0] * (head < key_heads ? 0.08838834764831845f : 1.f);
    \\    }
    \\    out[t * channels + c] = v;
    \\    if (t == 0) {
    \\        for (int k = 0; k < 4; ++k) {
    \\            const int source = seq + k - 4;
    \\            next_history[c * 4 + k] = source >= 0 && source < seq
    \\                ? x[source * channels + c]
    \\                : (initialized && source < 0 ? history[c * 4 + source + 4] : 0.f);
    \\        }
    \\    }
    \\    if (d == 0 && head < value_heads) {
    \\        const float p = a[t * value_heads + head] + dt_bias[head];
    \\        const float softplus = p > 20.f ? p : log1pf(expf(p));
    \\        const int base = (t * value_heads + head) * 128;
    \\        cached[base] = expf(-expf(a_log[head]) * softplus);
    \\        cached[base + 1] = 1.f / (1.f + expf(-beta[t * value_heads + head]));
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_prefix_conv_normalize_cached_gates(
    \\    const float *x, const float *weight, const float *history,
    \\    float *next_history, float *out, int seq, int channels, int initialized,
    \\    const float *beta, const float *a, const float *a_log, const float *dt_bias,
    \\    float *cached, int value_heads) {
    \\    // Tokens past gridDim.y's 65,535 continue in blockIdx.z.
    \\    const int t = blockIdx.y + blockIdx.z * gridDim.y;
    \\    if (t >= seq) return;
    \\    prefix_conv_normalize_cached_gates(x, weight, history, next_history, out,
    \\        seq, channels, initialized, beta, a, a_log, dt_bias, cached, value_heads,
    \\        blockIdx.x, t);
    \\}
    \\
    \\struct PrefixBatchParams { BatchParams base; int seq, reserved; };
    \\static_assert(sizeof(PrefixBatchParams) == 1648, "prefix batch ABI");
    \\extern "C" __global__ void antfly_gdn_prefix_batch_conv_normalize(const __grid_constant__ PrefixBatchParams p) {
    \\    const int page = blockIdx.y / p.seq;
    \\    const int t = blockIdx.y % p.seq;
    \\    const int channels = (2 * p.base.key_heads + p.base.value_heads) * 128;
    \\    const int width = p.base.value_heads * 128;
    \\    prefix_conv_normalize_cached_gates(
    \\        p.base.mixed + page * p.seq * channels, p.base.conv_weight,
    \\        p.base.pages[page].history, p.base.pages[page].next_history,
    \\        p.base.conv + page * p.seq * channels, p.seq, channels, 0,
    \\        p.base.beta + page * p.seq * p.base.value_heads,
    \\        p.base.a + page * p.seq * p.base.value_heads,
    \\        p.base.a_log, p.base.dt_bias, p.base.out + page * p.seq * width,
    \\        p.base.value_heads, blockIdx.x, t);
    \\}
    \\extern "C" __global__ void antfly_gdn_prefix_batch_recurrent(const __grid_constant__ PrefixBatchParams p) {
    \\    const int page = blockIdx.y / p.base.value_heads;
    \\    const int head = blockIdx.y % p.base.value_heads;
    \\    const int channels = (2 * p.base.key_heads + p.base.value_heads) * 128;
    \\    const int width = p.base.value_heads * 128;
    \\    recurrent_head(p.base.conv + page * p.seq * channels,
    \\        p.base.beta + page * p.seq * p.base.value_heads,
    \\        p.base.a + page * p.seq * p.base.value_heads,
    \\        p.base.a_log, p.base.dt_bias, p.base.pages[page].state,
    \\        p.base.core + page * p.seq * width,
    \\        p.seq, p.base.key_heads, p.base.value_heads, 0, head,
    \\        p.base.out + page * p.seq * width + head * 128);
    \\}
    \\
    \\// One padded eight-token Q/K scan for fresh and resumed page schedules.
    \\// Expand in the caller so register lifetimes, barriers and state stores retain
    \\// their original lexical scope. Initialization and packet admission stay local.
    \\#define ANTFLY_GDN_SHARED_QK_SCAN(Sequence) \
    \\for (int base = 0; base < Sequence; base += 8) { \
    \\    const int d = threadIdx.x; \
    \\    const int slot = (d / 32) * 33 + d % 32; \
    \\    _Pragma("unroll") \
    \\    for (int local = 0; local < 8; ++local) { \
    \\        const int t = base + local; \
    \\        qtile[local][slot] = t < Sequence ? conv[t * channels + kh * 128 + d] : 0.f; \
    \\        ktile[local][slot] = t < Sequence ? conv[t * channels + (kh + p.base.key_heads) * 128 + d] : 0.f; \
    \\    } \
    \\    __syncthreads(); \
    \\    _Pragma("unroll 1") \
    \\    for (int local = 0; local < 8 && base + local < Sequence; ++local) { \
    \\        const int t = base + local; \
    \\        const float decay = gates[t * width]; \
    \\        const float beta = gates[t * width + 1]; \
    \\        float prediction = 0; \
    \\        _Pragma("unroll") \
    \\        for (int i = 0; i < 32; ++i) { \
    \\            memory[i] *= decay; \
    \\            prediction += memory[i] * ktile[local][partition * 33 + i]; \
    \\        } \
    \\        prediction += __shfl_xor_sync(0xffffffffu, prediction, 8); \
    \\        prediction += __shfl_xor_sync(0xffffffffu, prediction, 16); \
    \\        const float value = conv[t * channels + 2 * p.base.key_heads * 128 + vh * 128 + column]; \
    \\        const float delta = (value - prediction) * beta; \
    \\        float result = 0; \
    \\        _Pragma("unroll") \
    \\        for (int i = 0; i < 32; ++i) { \
    \\            memory[i] += ktile[local][partition * 33 + i] * delta; \
    \\            result += memory[i] * qtile[local][partition * 33 + i]; \
    \\        } \
    \\        result += __shfl_xor_sync(0xffffffffu, result, 8); \
    \\        result += __shfl_xor_sync(0xffffffffu, result, 16); \
    \\        if (partition == 0) output[t * width + column] = result; \
    \\    } \
    \\    __syncthreads(); \
    \\} \
    \\_Pragma("unroll") \
    \\for (int i = 0; i < 32; ++i) p.base.pages[page].state[(vh * 128 + partition * 32 + i) * 128 + column] = memory[i];
    \\
    \\// Fresh-prefix Q/K staging preserves the original per-element arithmetic.
    \\// Padding each 32-key partition avoids shared-memory bank conflicts between
    \\// the four partitions in a warp. Eight tokens amortize both block barriers.
    \\extern "C" __global__ void antfly_gdn_prefix_batch_recurrent_shared_qk(const __grid_constant__ PrefixBatchParams p) {
    \\    const int page = blockIdx.y / p.base.value_heads;
    \\    const int vh = blockIdx.y % p.base.value_heads;
    \\    const int kh = vh / (p.base.value_heads / p.base.key_heads);
    \\    const int channels = (2 * p.base.key_heads + p.base.value_heads) * 128;
    \\    const int width = p.base.value_heads * 128;
    \\    const int lane = threadIdx.x & 31;
    \\    const int partition = lane >> 3;
    \\    const int column = blockIdx.x * 32 + (threadIdx.x >> 5) * 8 + (lane & 7);
    \\    __shared__ float qtile[8][132];
    \\    __shared__ float ktile[8][132];
    \\    float memory[32];
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; ++i) memory[i] = 0.f;
    \\    const float* conv = p.base.conv + page * p.seq * channels;
    \\    const float* gates = p.base.out + page * p.seq * width + vh * 128;
    \\    float* output = p.base.core + page * p.seq * width + vh * 128;
    \\    ANTFLY_GDN_SHARED_QK_SCAN(p.seq)
    \\}
    \\
    \\// Compact page rows; every page keeps its own sequence, initialization and state.
    \\struct RaggedParams {
    \\    BatchParams base;
    \\    int offsets[64], lengths[64], initialized[64];
    \\};
    \\static_assert(sizeof(RaggedParams) == 2408, "ragged ABI");
    \\extern "C" __global__ void antfly_gdn_ragged_conv_normalize_cached_gates(const __grid_constant__ RaggedParams p) {
    \\    const int row = blockIdx.y;
    \\    int lo = 0, hi = p.base.items;
    \\    while (lo + 1 < hi) {
    \\        const int mid = lo + (hi - lo) / 2;
    \\        if (p.offsets[mid] <= row) lo = mid; else hi = mid;
    \\    }
    \\    const int page = lo, offset = p.offsets[page], t = row - offset;
    \\    const int channels = (2 * p.base.key_heads + p.base.value_heads) * 128;
    \\    const int width = p.base.value_heads * 128;
    \\    prefix_conv_normalize_cached_gates(
    \\        p.base.mixed + offset * channels, p.base.conv_weight,
    \\        p.base.pages[page].history, p.base.pages[page].next_history,
    \\        p.base.conv + offset * channels, p.lengths[page], channels, p.initialized[page],
    \\        p.base.beta + offset * p.base.value_heads, p.base.a + offset * p.base.value_heads,
    \\        p.base.a_log, p.base.dt_bias, p.base.out + offset * width,
    \\        p.base.value_heads, blockIdx.x, t);
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_ragged_recurrent_shared_qk(const __grid_constant__ RaggedParams p) {
    \\    const int page = blockIdx.y / p.base.value_heads;
    \\    const int vh = blockIdx.y % p.base.value_heads;
    \\    const int seq = p.lengths[page], offset = p.offsets[page];
    \\    const int kh = vh / (p.base.value_heads / p.base.key_heads);
    \\    const int channels = (2 * p.base.key_heads + p.base.value_heads) * 128;
    \\    const int width = p.base.value_heads * 128;
    \\    const int lane = threadIdx.x & 31;
    \\    const int partition = lane >> 3;
    \\    const int column = blockIdx.x * 32 + (threadIdx.x >> 5) * 8 + (lane & 7);
    \\    __shared__ float qtile[8][132];
    \\    __shared__ float ktile[8][132];
    \\    float memory[32];
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; ++i) memory[i] = p.initialized[page] ? p.base.pages[page].state[(vh * 128 + partition * 32 + i) * 128 + column] : 0.f;
    \\    const float* conv = p.base.conv + offset * channels;
    \\    const float* gates = p.base.out + offset * width + vh * 128;
    \\    float* output = p.base.core + offset * width + vh * 128;
    \\    ANTFLY_GDN_SHARED_QK_SCAN(seq)
    \\}
    \\
    \\extern "C" __global__ void antfly_gdn_ragged_prefix_conv(const __grid_constant__ RaggedParams p) {
    \\    const int row = blockIdx.y;
    \\    int lo = 0, hi = p.base.items;
    \\    while (lo + 1 < hi) {
    \\        const int mid = lo + (hi - lo) / 2;
    \\        if (p.offsets[mid] <= row) lo = mid; else hi = mid;
    \\    }
    \\    const int page = lo, offset = p.offsets[page], t = row - offset;
    \\    if(p.lengths[page]==1)return;
    \\    const int channels = (2 * p.base.key_heads + p.base.value_heads) * 128;
    \\    const int width = p.base.value_heads * 128;
    \\    prefix_conv_normalize_cached_gates(
    \\        p.base.mixed + offset * channels, p.base.conv_weight,
    \\        p.base.pages[page].history, p.base.pages[page].next_history,
    \\        p.base.conv + offset * channels, p.lengths[page], channels, p.initialized[page],
    \\        p.base.beta + offset * p.base.value_heads, p.base.a + offset * p.base.value_heads,
    \\        p.base.a_log, p.base.dt_bias, p.base.out + offset * width,
    \\        p.base.value_heads, blockIdx.x, t);
    \\}
    \\
    \\
    \\
    \\extern "C" __global__ void antfly_gdn_ragged_recurrent_prefix_only(const __grid_constant__ RaggedParams p) {
    \\    const int page = blockIdx.y / p.base.value_heads;
    \\    const int vh = blockIdx.y % p.base.value_heads;
    \\    const int seq = p.lengths[page], offset = p.offsets[page];
    \\    if (seq == 1) return;
    \\    const int kh = vh / (p.base.value_heads / p.base.key_heads);
    \\    const int channels = (2 * p.base.key_heads + p.base.value_heads) * 128;
    \\    const int width = p.base.value_heads * 128;
    \\    const int lane = threadIdx.x & 31;
    \\    const int partition = lane >> 3;
    \\    const int column = blockIdx.x * 32 + (threadIdx.x >> 5) * 8 + (lane & 7);
    \\    __shared__ float qtile[8][132];
    \\    __shared__ float ktile[8][132];
    \\    float memory[32];
    \\    #pragma unroll
    \\    for (int i = 0; i < 32; ++i) memory[i] = p.initialized[page] ? p.base.pages[page].state[(vh * 128 + partition * 32 + i) * 128 + column] : 0.f;
    \\    const float* conv = p.base.conv + offset * channels;
    \\    const float* gates = p.base.out + offset * width + vh * 128;
    \\    float* output = p.base.core + offset * width + vh * 128;
    \\    ANTFLY_GDN_SHARED_QK_SCAN(seq)
    \\}
    \\
    \\
    \\// F32 only. One CTA owns a complete head: no inter-block reductions or state aliases.
    \\// The proposal publishes its output and convolution history. Its matrix update
    \\// is a scalar decay and a rank-one outer product, retained until acceptance.
    \\struct GdnDeferredUpdate {
    \\    float key[128];
    \\    float change[128];
    \\    float decay;
    \\};
    \\static_assert(sizeof(GdnDeferredUpdate) == 257 * sizeof(float), "GDN update ABI");
    \\
    \\__device__ __forceinline__ float replay_gdn_update(float old_value, const GdnDeferredUpdate& update, unsigned key, unsigned col) {
    \\    return old_value * update.decay + update.key[key] * update.change[col];
    \\}
    \\
    \\__device__ __forceinline__ float decode_conv_one(const RaggedParams& p, const BatchPage& binding,int page,int row,int channel,int owns_history){
    \\    int channels=(2*p.base.key_heads+p.base.value_heads)*128;
    \\    const float* hist=binding.history+channel*4;
    \\    const float* weight=p.base.conv_weight+channel*4;
    \\    float sample=p.base.mixed[row*channels+channel],sum=0.f;
    \\    #pragma unroll
    \\    for(int k=0;k<4;++k){float v=k==3?sample:(p.initialized[page]?hist[k+1]:0.f);sum+=v*weight[k];}
    \\    if(owns_history){
    \\        float* next=binding.next_history+channel*4;
    \\        #pragma unroll
    \\        for(int k=0;k<4;++k)next[k]=p.initialized[page]?(k==3?sample:hist[k+1]):(k==3?sample:0.f);
    \\    }
    \\    return sum/(1.f+expf(-sum));
    \\}
    \\template<int P, bool Bound = false, bool Deferred = false> __device__ __forceinline__ void fused_decode_head(const RaggedParams& p, const BatchPage* pages = nullptr, int step = 0, GdnDeferredUpdate* updates = nullptr){
    \\    int page=blockIdx.y/p.base.value_heads,vh=blockIdx.y%p.base.value_heads;
    \\    if(p.lengths[page]!=1)return;
    \\    BatchPage binding;
    \\    if constexpr (Bound) {
    \\        binding = pages[page];
    \\        if (step != 0) {
    \\            float* previous = binding.history;
    \\            binding.history = binding.next_history;
    \\            binding.next_history = previous;
    \\        }
    \\    } else {
    \\        binding = p.base.pages[page];
    \\    }
    \\
    \\    const int tid=threadIdx.x,row=p.offsets[page],kh=vh/(p.base.value_heads/p.base.key_heads);
    \\    const int width=p.base.value_heads*128;
    \\    __shared__ float q[132],k[132],values[128],results[128],sq[4],sk[4],gates[2];
    \\    if(tid<128){
    \\        int owns_qk=vh%(p.base.value_heads/p.base.key_heads)==0;
    \\        float qv=decode_conv_one(p,binding,page,row,kh*128+tid,owns_qk);
    \\        float kv=decode_conv_one(p,binding,page,row,(kh+p.base.key_heads)*128+tid,owns_qk);
    \\        values[tid]=decode_conv_one(p,binding,page,row,2*p.base.key_heads*128+vh*128+tid,1);
    \\        float qsum=warp_sum(qv*qv),ksum=warp_sum(kv*kv);
    \\        if((tid&31)==0){sq[tid/32]=qsum;sk[tid/32]=ksum;}
    \\        int slot=(tid/32)*33+tid%32;q[slot]=qv;k[slot]=kv;
    \\    }
    \\    __syncthreads();
    \\    if(tid==0){
    \\        sq[0]=1.f/sqrtf(sq[0]+sq[1]+sq[2]+sq[3]+1e-6f);
    \\        sk[0]=1.f/sqrtf(sk[0]+sk[1]+sk[2]+sk[3]+1e-6f);
    \\        float a=p.base.a[row*p.base.value_heads+vh]+p.base.dt_bias[vh];
    \\        float sp=a>20.f?a:log1pf(expf(a));
    \\        gates[0]=expf(-expf(p.base.a_log[vh])*sp);
    \\        gates[1]=1.f/(1.f+expf(-p.base.beta[row*p.base.value_heads+vh]));
    \\    }
    \\    __syncthreads();
    \\    if(tid<128){int slot=(tid/32)*33+tid%32;q[slot]=q[slot]*sq[0]*0.08838834764831845f;k[slot]=k[slot]*sk[0]*1.f;}
    \\    __syncthreads();
    \\    const int lane=tid&31,part=lane/(32/P),col=(tid/32)*(32/P)+lane%(32/P);
    \\    float memory[128/P];
    \\    float* state=binding.state+vh*128*128;
    \\    #pragma unroll
    \\    for(int i=0;i<128/P;++i)memory[i]=p.initialized[page]?state[(part*(128/P)+i)*128+col]:0.f;
    \\    float pred[4/P];
    \\    #pragma unroll
    \\    for(int group=0;group<4/P;++group){
    \\        pred[group]=0.f;
    \\        #pragma unroll
    \\        for(int i=0;i<32;++i){int x=group*32+i,idx=part*(128/P)+x;memory[x]*=gates[0];pred[group]+=memory[x]*k[(idx/32)*33+idx%32];}
    \\    }
    \\    float prediction;
    \\    if constexpr(P==4){prediction=pred[0];prediction+=__shfl_xor_sync(0xffffffffu,prediction,8);prediction+=__shfl_xor_sync(0xffffffffu,prediction,16);}
    \\    if constexpr(P==2){prediction=pred[0]+pred[1];prediction+=__shfl_xor_sync(0xffffffffu,prediction,16);}
    \\    if constexpr(P==1)prediction=(pred[0]+pred[1])+(pred[2]+pred[3]);
    \\    float change=(values[col]-prediction)*gates[1];
    \\    float dot[4/P];
    \\    #pragma unroll
    \\    for(int group=0;group<4/P;++group){
    \\        dot[group]=0.f;
    \\        #pragma unroll
    \\        for(int i=0;i<32;++i){int x=group*32+i,idx=part*(128/P)+x,slot=(idx/32)*33+idx%32;memory[x]+=k[slot]*change;dot[group]+=memory[x]*q[slot];}
    \\    }
    \\    float result;
    \\    if constexpr(P==4){result=dot[0];result+=__shfl_xor_sync(0xffffffffu,result,8);result+=__shfl_xor_sync(0xffffffffu,result,16);}
    \\    if constexpr(P==2){result=dot[0]+dot[1];result+=__shfl_xor_sync(0xffffffffu,result,16);}
    \\    if constexpr(P==1)result=(dot[0]+dot[1])+(dot[2]+dot[3]);
    \\    if constexpr (Deferred) {
    \\        auto& update = updates[blockIdx.y];
    \\        if (tid == 0) update.decay = gates[0];
    \\        if (tid < 128) update.key[tid] = k[(tid/32)*33+tid%32];
    \\        if (part == 0) update.change[col] = change;
    \\    } else {
    \\        #pragma unroll
    \\        for(int i=0;i<128/P;++i)state[(part*(128/P)+i)*128+col]=memory[i];
    \\    }
    \\    if(part==0)results[col]=result;
    \\    __syncthreads();
    \\    if(tid<128){float value=results[tid],sum=warp_sum(value*value);if((tid&31)==0)sq[tid/32]=sum;}
    \\    __syncthreads();
    \\    if(tid==0)sq[0]=rsqrtf((sq[0]+sq[1]+sq[2]+sq[3])/128.f+p.base.eps);
    \\    __syncthreads();
    \\    if(tid<128){int i=row*width+vh*128+tid;float z=p.base.z[i];p.base.out[i]=results[tid]*sq[0]*p.base.norm_weight[tid]*(z/(1.f+expf(-z)));}
    \\}
    \\extern "C" __global__ void antfly_gdn_decode_fused_p2(const __grid_constant__ RaggedParams p){fused_decode_head<2>(p);}
    \\extern "C" __global__ void antfly_gdn_decode_p2_device_pages(
    \\    const __grid_constant__ RaggedParams p, const BatchPage* pages, int step) {
    \\    fused_decode_head<2, true>(p, pages, step);
    \\}
    \\extern "C" __global__ void antfly_gdn_verify_proposal_p2(
    \\    const __grid_constant__ RaggedParams p, GdnDeferredUpdate* updates) {
    \\    fused_decode_head<2, false, true>(p, nullptr, 0, updates);
    \\}
    \\
    \\struct GdnCommitBinding { float* state; const GdnDeferredUpdate* updates; };
    \\struct GdnCommitPacket { GdnCommitBinding pages[192]; };
    \\static_assert(sizeof(GdnCommitPacket) == 3072, "GDN commit ABI");
    \\
    \\struct GdnPairSelection {
    \\    const unsigned* winners;
    \\    unsigned rows, proposed, tokens[16];
    \\};
    \\static_assert(sizeof(GdnPairSelection) == 80, "GDN selection ABI");
    \\
    \\// Each packet starts at a layer boundary. The first target ID in each
    \\// two-position row is available on this stream before token readback.
    \\extern "C" __global__ void antfly_gdn_commit_matching_pair_f32(
    \\    const __grid_constant__ GdnCommitPacket p, unsigned value_heads,
    \\    const __grid_constant__ GdnPairSelection selection) {
    \\    const unsigned item = blockIdx.y / value_heads;
    \\    const unsigned row = item % selection.rows;
    \\    if (!(selection.proposed & (1u << row)) ||
    \\        selection.winners[2 * row] != selection.tokens[row]) return;
    \\    const auto binding = p.pages[item];
    \\    const unsigned head = blockIdx.y % value_heads;
    \\    const unsigned index = blockIdx.x * blockDim.x + threadIdx.x;
    \\    float& value = binding.state[head * 128 * 128 + index];
    \\    value = replay_gdn_update(value, binding.updates[head], index / 128, index % 128);
    \\}
    \\extern "C" __global__ void antfly_gdn_ragged_prefix_gated_norm(const __grid_constant__ RaggedParams p){
    \\    int row=blockIdx.x/p.base.value_heads,vh=blockIdx.x%p.base.value_heads;
    \\    int lo=0,hi=p.base.items;while(lo+1<hi){int mid=lo+(hi-lo)/2;if(p.offsets[mid]<=row)lo=mid;else hi=mid;}
    \\    if(p.lengths[lo]==1)return;
    \\    __shared__ float partial[4];int d=threadIdx.x,index=(row*p.base.value_heads+vh)*128+d;
    \\    float value=p.base.core[index],sum=warp_sum(value*value);
    \\    if((d&31)==0)partial[d>>5]=sum;__syncthreads();
    \\    if(d==0)partial[0]=rsqrtf((partial[0]+partial[1]+partial[2]+partial[3])/128.f+p.base.eps);
    \\    __syncthreads();float z=p.base.z[index];p.base.out[index]=value*partial[0]*p.base.norm_weight[d]*(z/(1.f+expf(-z)));
    \\}
    \\
    \\#undef ANTFLY_GDN_SHARED_QK_SCAN
    \\
;
