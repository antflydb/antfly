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

"""Assemble the offline grouped projection probe with Antfly's live Q4_0 program."""

import argparse
import ast
import json
import re
import subprocess
from pathlib import Path


def extract_macro(source, name):
    lines = source.splitlines()
    begin = next(
        i for i, line in enumerate(lines) if line.startswith("#define " + name + "(")
    )
    end = begin + 1
    while lines[end - 1].endswith("\\"):
        end += 1
    return "\n".join(lines[begin:end])


def between(source, start, stop):
    begin = source.index(start)
    return source[begin : source.index(stop, begin)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "backend_source", type=Path, help="src/backends/metal_kernels.m"
    )
    parser.add_argument(
        "probe_source", type=Path, help="metal_single_expert_projection.metal"
    )
    parser.add_argument(
        "grouped_source", type=Path, help="native grouped_q4_0_projection.metal"
    )
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--route-source",
        type=Path,
        help="GPU directory and gather programs for --device-directory replay",
    )
    args = parser.parse_args()
    source = args.backend_source.read_text()
    macros = (
        "ANTFLY_MSL_QUANT_SWIZZLE16",
        "ANTFLY_MSL_QUANT_SCALAR_INPUT8",
        "ANTFLY_MSL_MATRIX_4X2_MMA",
        "ANTFLY_MSL_MATRIX_4X2_STORE",
    )
    pieces = [extract_macro(source, name) for name in macros]
    preamble = (
        "#include <metal_stdlib>\n#include <metal_simdgroup_matrix>\nusing namespace metal;\n"
        '#define TERMITE_FOR_UNROLL(x) _Pragma("clang loop unroll(full)") for (x)\n'
        "struct termite_metal_linear_params { uint rows,in_dim,out_dim,row_blocks,weight_offset,second_weight_offset; };\n"
    )
    pieces += [
        "const char *source =",
        json.dumps(preamble),
        between(
            source,
            '           "struct termite_block_q4_0 {',
            '           "struct termite_block_q8_0 {',
        ),
        between(
            source,
            '           "template<uint Mode> inline void termite_q4_0_matrix_aligned_impl',
            "           // tile-codegen:begin quant_metal.q4_0_mm_sg.1",
        ),
        ";",
    ]
    generated = subprocess.run(
        ["xcrun", "clang", "-E", "-P", "-x", "c", "-"],
        input="\n".join(pieces),
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    strings = generated.split("=", 1)[1]
    program = "".join(
        ast.literal_eval(x) for x in re.findall(r'"(?:[^"\\]|\\.)*"', strings)
    )
    if program.count("void termite_q4_0_matrix_aligned_impl") != 1:
        raise ValueError("expected one production matrix implementation")
    short_program = ""
    if args.route_source:
        # Replay the deployed indexed Q4 arithmetic. Only the source of the
        # (grouped row, expert ID) pair changes for the indirect launch.
        body = between(
            source,
            "TERMITE_MSL_ABI_QUANT_EXPERT_SIMD(termite_q4_0_linear_id) ",
            "// tile-codegen:end",
        )
        body = "".join(
            ast.literal_eval(word) for word in re.findall(r'"(?:[^"\\]|\\.)*"', body)
        )
        signature = extract_macro(source, "TERMITE_MSL_ABI_QUANT_EXPERT_SIMD")
        signature = ast.literal_eval(signature.split("#Kernel ", 1)[1])
        short_program = "\nstruct termite_metal_linear_id_params { uint rows, in_dim, out_dim, row_blocks, source_out_dim, row_offset, expert_count, reserved; };\n"
        short_program += "kernel void indexed_control" + signature + body
        assert (
            body.count("uint r = tg.y;") == 1
            and body.count("uint expert = expert_ids[r];") == 1
        )
        indexed = signature.replace("uint *expert_ids", "uint2 *short_rows")
        short_program += (
            "kernel void indexed_short_rows"
            + indexed
            + body.replace("uint r = tg.y;", "uint r = short_rows[tg.y].x;").replace(
                "uint expert = expert_ids[r];", "uint expert = short_rows[tg.y].y;"
            )
        )
        # The matrix and SIMD consumers can fetch the original token row
        # directly. Preserve every weight load, reduction and output address.
        address = "uint(r1 + lr1) * p.in_dim"
        assert program.count(address) == 2
        program = program.replace(
            "template<uint Mode>", "template<uint Mode, bool Routed = false>"
        )
        start = program.index("inline void termite_q4_0_matrix_aligned_impl")
        signature_end = program.index("uint3 tg) {", start)
        program = program[:signature_end] + program[signature_end:].replace(
            "uint3 tg) {",
            "uint3 tg, device const uint *routes = nullptr, uint fanout = 1) {",
            1,
        )
        program = program.replace(address, "source_row * p.in_dim").replace(
            "device const float *y = input + source_row",
            "const uint source_row = Routed ? routes[uint(r1 + lr1)] / fanout : uint(r1 + lr1);\n"
            "    device const float *y = input + source_row",
        )
        grouped = args.grouped_source.read_text().split("kernel void ", 1)[1]
        grouped = grouped.replace(
            "q4_0_f32_grouped_projection_32x64(", "routed_input_projection("
        )
        grouped = grouped.replace(
            "    threadgroup char *scratch",
            "    device const uint *routes [[buffer(6)]],\n    constant uint &fanout [[buffer(7)]],\n    threadgroup char *scratch",
        )
        grouped = grouped.replace(
            "input += ulong(plane.first_row) * plane.linear.in_dim;",
            "routes += plane.first_row;",
        )
        assert grouped.count("simd_group, position);") == 2
        grouped = (
            grouped.replace("impl<1>", "impl<1, true>")
            .replace("impl<0>", "impl<0, true>")
            .replace("simd_group, position);", "simd_group, position, routes, fanout);")
        )
        short_program += "\nkernel void " + grouped
        mapped = indexed.replace(
            "ushort lane", "device const uint *routes [[buffer(5)]], ushort lane"
        )
        assert "uint input_row = p.reserved == 0u ? r : r / p.reserved;" in body
        routed_body = body.replace(
            "uint r = tg.y;", "uint r = short_rows[tg.y].x;"
        ).replace("uint expert = expert_ids[r];", "uint expert = short_rows[tg.y].y;")
        short_program += (
            "kernel void indexed_routed_input"
            + mapped
            + routed_body.replace(
                "uint input_row = p.reserved == 0u ? r : r / p.reserved;",
                "uint input_row = routes[r] / p.reserved;",
            )
        )
    args.output.write_text(
        program
        + "\n"
        + args.probe_source.read_text()
        + "\n"
        + args.grouped_source.read_text()
        + short_program
        + ("\n" + args.route_source.read_text() if args.route_source else "")
    )


if __name__ == "__main__":
    main()
