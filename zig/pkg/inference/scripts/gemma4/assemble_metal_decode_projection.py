#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Assemble a matched one-token expert replay from the two implementations."""

import argparse
import ast
from pathlib import Path


def function(source, declaration):
    start = source.index(declaration)
    return source[start : source.index("\n}", start) + 2]


def native_function(native, declaration):
    lines = native[native.index('"' + declaration) :].splitlines()
    body = []
    for line in lines:
        decoded = ast.literal_eval(line.strip())
        body.append(decoded)
        if decoded == "}\n":
            break
    else:
        raise ValueError("missing end of Antfly projection")
    return "".join(body)


def assemble_router(native, ggml):
    reduce = native_function(
        native, "template<typename W> inline void antfly_dense_reduce"
    )
    kernel = native_function(native, "kernel void antfly_apply_linear_1x_reduce(")
    entry = "antfly_apply_linear_1x_reduce("
    baseline = kernel.replace(entry, "control_router(")
    candidate = kernel.replace(entry, "vector_router(")
    finish = function(ggml, "static inline void helper_mv_reduce_and_write(")
    dense = function(
        ggml,
        "template<typename T0, typename T04, typename T1, typename T14, short NR0, typename args_t>\nvoid kernel_mul_mv_t_t_4_impl",
    )
    return (
        PREAMBLE
        + ROUTER_TYPES
        + reduce
        + baseline
        + "#define ANTFLY_F32_VECTOR_DOT_2816_128\n"
        + candidate
        + "template<short NR0>\n"
        + finish
        + "\n"
        + dense
        + ROUTER_WRAPPER
    )


ROUTER_TYPES = """
struct antfly_metal_apply_linear_params { uint in_dim, out_dim; };
inline float antfly_dense_weight(float x) { return x; }
"""
ROUTER_WRAPPER = """
kernel void pinned_router(device const float *x [[buffer(0)]], device const float *w [[buffer(1)]],
    device float *out [[buffer(3)]], ushort lane [[thread_index_in_simdgroup]],
    ushort sg [[simdgroup_index_in_threadgroup]], uint3 g [[threadgroup_position_in_grid]]) {
    ReplayArgs a = {K, N, K*4, 0, 0, 0, 0, 0, N, 1};
    threadgroup float scratch[64];
    kernel_mul_mv_t_t_4_impl<float,float4,float,float4,2>(a, (device const char *)w,
        (device const char *)x, (device char *)out, (threadgroup char *)scratch,g,lane,sg);
}
"""


def assemble_head(native, ggml):
    reference = function(
        ggml, "template<int nr0, typename args_t>\nvoid kernel_mul_mv_q6_K_f32_impl"
    )
    host = native_function(
        native, "inline void antfly_q6_k_linear_1x_reduce_nbodd_impl"
    )
    return PREAMBLE + HEAD_TYPES + host + reference + HEAD_WRAPPERS


LEGACY_DECLARATION = "template<uint ROW_BLOCKS, uint OUT_DIM, bool PerRouteInput"
FAMILY_DECLARATIONS = (
    "template<uint ROW_BLOCKS, uint NQ, bool PerRouteInput>",
    "template<uint EXPERTS, uint TOP_K, uint ROW_BLOCKS, uint OUT_DIM, uint NQ, bool PerRouteInput> __attribute__((always_inline)) inline void q4_0_routed_expert_gemv_impl",
)
FAMILY_NAMES = ("q4_0_routed_expert_accumulate", "q4_0_routed_expert_gemv_impl")
# The A4B instance of the routed-expert family, under the name the wrappers
# below call.
A4B_SHIM = """template<uint ROW_BLOCKS, uint OUT_DIM, bool PerRouteInput> __attribute__((always_inline)) inline void antfly_q4_0_a4b_projection_impl(device const float *input, device const uchar *weight, device float *output, device const uint *expert_ids, constant antfly_metal_linear_id_params &p, ushort lane, ushort sgitg, uint3 tg, uint groups) {
    q4_0_routed_expert_gemv_impl<128u, 8u, ROW_BLOCKS, OUT_DIM, 16u, PerRouteInput>(input, weight, output, expert_ids, p, lane, sgitg, tg, groups);
}
"""


def projection(source):
    """The A4B projection template from a metal_kernels.m, before or after
    the routed-expert family replaced it, as `antfly_q4_0_a4b_projection_impl`."""
    if '"' + FAMILY_DECLARATIONS[0] in source:
        return (
            "".join(native_function(source, d) for d in FAMILY_DECLARATIONS) + A4B_SHIM
        )
    return native_function(source, LEGACY_DECLARATION)


def assemble(native, ggml, control):
    body = projection(native)
    frozen = projection(control).replace(
        "antfly_q4_0_a4b_projection_impl", "control_projection_impl"
    )
    for name in FAMILY_NAMES:
        frozen = frozen.replace(name, "control_" + name)
    dot = function(ggml, "inline float block_q_n_dot_y(device const block_q4_0")
    mv = function(
        ggml,
        "template<typename block_q_type, short NR0, typename args_t>\nvoid mul_vec_q_n_f32_impl",
    )
    wrapper = WRAPPERS[: WRAPPERS.index("kernel void pinned_projection")]
    frozen_wrapper = wrapper.replace("native_projection", "control_projection").replace(
        "antfly_q4_0_a4b_projection_impl", "control_projection_impl"
    )
    tile = Path(__file__).with_name("metal_decode_projection_tiles.metal").read_text()
    schedules = "".join(
        wrapper.replace("native_projection", f"rows{rows}_projection")
        .replace("<K / 32, N, DOWN>", f"<K / 32, N, DOWN, {rows}>")
        .replace("antfly_q4_0_a4b_projection_impl", "q4_half_block_row_tile")
        for rows in (2, 4, 8)
    )
    return (
        PREAMBLE
        + body
        + frozen
        + dot
        + "\n"
        + mv
        + WRAPPERS
        + frozen_wrapper
        + tile
        + schedules
    )


PREAMBLE = """#include <metal_stdlib>
using namespace metal;
#define ANTFLY_FOR_UNROLL _Pragma("clang loop unroll(full)") for
#define FOR_UNROLL ANTFLY_FOR_UNROLL
#define QK4_0 32
#define N_SIMDWIDTH 32
constant short FC_mul_mv_nsg [[function_constant(0)]];
constant int FC_mul_mv_ne12 = 1, FC_mul_mv_r2 = 1, FC_mul_mv_r3 = 1;
struct block_q4_0 { half d; uchar qs[16]; };
struct antfly_metal_linear_id_params { uint unused; };
struct ReplayArgs { uint ne00, ne01, nb01, nb02, nb03, nb11, nb12, nb13, ne0, ne1; };
"""
WRAPPERS = """
kernel void native_projection(device const float *x [[buffer(0)]],
    device const uchar *w [[buffer(1)]], device float *out [[buffer(2)]],
    device const uint *ids [[buffer(3)]], constant antfly_metal_linear_id_params &p [[buffer(4)]],
    ushort lane [[thread_index_in_simdgroup]], ushort sg [[simdgroup_index_in_threadgroup]],
    uint3 g [[threadgroup_position_in_grid]]) {
    antfly_q4_0_a4b_projection_impl<K / 32, N, DOWN>(x, w, out, ids, p, lane, sg, g, FC_mul_mv_nsg);
}
kernel void pinned_projection(device const float *x [[buffer(0)]],
    device const uchar *w [[buffer(1)]], device float *out [[buffer(2)]],
    device const uint *ids [[buffer(3)]], ushort lane [[thread_index_in_simdgroup]],
    ushort sg [[simdgroup_index_in_threadgroup]], uint3 g [[threadgroup_position_in_grid]]) {
    ReplayArgs a = {K, N, K/32*18, 0, 0, 0, 0, 0, N, 1};
    mul_vec_q_n_f32_impl<block_q4_0, 4>(a,
        (device const char *)(w + ids[g.y] * N * (K/32*18)),
        (device const char *)(x + (DOWN ? g.y*K : 0)),
        (device char *)(out + g.y*N), nullptr, uint3(g.x,0,0), lane, sg);
}
"""

HEAD_TYPES = """
#define QK_K 256
struct block_q6_K { uchar ql[128]; uchar qh[64]; int8_t scales[16]; half d; };
struct antfly_metal_linear_params { uint rows, in_dim, out_dim, row_blocks; };
struct HeadArgs { uint ne00, nb01, nb02, nb03, nb11, nb12, nb13, ne0, ne1; };
"""
HEAD_WRAPPERS = """
kernel void native_head(device const float *x [[buffer(0)]], device const uchar *w [[buffer(1)]],
    device float *out [[buffer(2)]], constant antfly_metal_linear_params &p [[buffer(4)]],
    ushort lane [[thread_index_in_simdgroup]], ushort sg [[simdgroup_index_in_threadgroup]],
    uint3 g [[threadgroup_position_in_grid]]) {
    antfly_q6_k_linear_1x_reduce_nbodd_impl(x,w,out,p,nullptr,lane,sg,g,4,1);
}
kernel void pinned_head(device const float *x [[buffer(0)]], device const uchar *w [[buffer(1)]],
    device float *out [[buffer(2)]], ushort lane [[thread_index_in_simdgroup]],
    ushort sg [[simdgroup_index_in_threadgroup]], uint3 g [[threadgroup_position_in_grid]]) {
    HeadArgs a = {K,K/256*210,0,0,0,0,0,N,1};
    kernel_mul_mv_q6_K_f32_impl<2>(a,(device const char *)w,(device const char *)x,
        (device char *)out,nullptr,g,lane,sg);
}
"""

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("native", type=Path, help="Antfly metal_kernels.m")
    parser.add_argument("ggml", type=Path, help="pinned ggml kernels/mul_mv.metal")
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "control",
        type=Path,
        nargs="?",
        help="frozen metal_kernels.m for the expert comparison",
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--head", action="store_true", help="assemble the packed Q6_K vocabulary head"
    )
    modes.add_argument(
        "--router", action="store_true", help="assemble the FP32 gate projection"
    )
    args = parser.parse_args()
    if args.router:
        args.output.write_text(
            assemble_router(args.native.read_text(), args.ggml.read_text())
        )
    elif args.head:
        args.output.write_text(
            assemble_head(args.native.read_text(), args.ggml.read_text())
        )
    else:
        if args.control is None:
            parser.error("expert replay requires the frozen control source")
        args.output.write_text(
            assemble(
                args.native.read_text(), args.ggml.read_text(), args.control.read_text()
            )
        )
