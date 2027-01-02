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


def metal_literal(path, name="metal_source"):
    """The Metal text of a lib/tile description's multiline string constant."""
    lines = path.read_text().splitlines()
    begin = lines.index("pub const " + name + " =") + 1
    end = begin
    while lines[end].lstrip().startswith("\\\\"):
        end += 1
    return "\n".join(line.lstrip()[2:] for line in lines[begin:end])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "backend_source", type=Path, help="src/backends/metal_kernels.m"
    )
    parser.add_argument(
        "probe_source", type=Path, help="metal_single_expert_projection.metal"
    )
    parser.add_argument(
        "grouped_source", type=Path, help="lib/tile grouped_q4_0_projection.zig"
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
        "ANTFLY_MSL_ABI_QUANT_MATRIX",
        "ANTFLY_MSL_QUANT_SWIZZLE16",
        "ANTFLY_MSL_QUANT_SCALAR_INPUT8",
        "ANTFLY_MSL_MATRIX_4X2_MMA",
        "ANTFLY_MSL_MATRIX_4X2_STORE",
    )
    pieces = [extract_macro(source, name) for name in macros]
    preamble = (
        "#include <metal_stdlib>\n#include <metal_simdgroup_matrix>\nusing namespace metal;\n"
        '#define ANTFLY_FOR_UNROLL(x) _Pragma("clang loop unroll(full)") for (x)\n'
        "struct antfly_metal_linear_params { uint rows,in_dim,out_dim,row_blocks,weight_offset,second_weight_offset; };\n"
    )
    pieces += [
        "const char *source =",
        json.dumps(preamble),
        between(
            source,
            '           "struct antfly_block_q4_0 {',
            '           "struct antfly_block_q8_0 {',
        ),
        between(
            source,
            '           "template<uint Mode, bool Routed = false, bool PackedF16 = false> inline void antfly_q4_0_matrix_aligned_impl',
            "           // tile-codegen:begin quant_metal.q4_0_mm_sg.1",
        ),
        between(
            source,
            "           ANTFLY_MSL_ABI_QUANT_MATRIX(antfly_q4_0_linear_mm_sg_unrolled)",
            '           "struct q4_0_grouped_plane {',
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
    if program.count("void antfly_q4_0_matrix_aligned_impl") != 1:
        raise ValueError("expected one production matrix implementation")
    grouped = metal_literal(args.grouped_source)
    short_program = ""
    if args.route_source:
        short_program = (
            "\nstruct antfly_metal_linear_id_params { uint rows, in_dim, out_dim, row_blocks, source_out_dim, row_offset, expert_count, reserved; };\n"
            + (
                Path(__file__).resolve().parents[2]
                / "src/tile/families/native/metal/indexed_q4_0_projection.metal"
            ).read_text()
        )
        # The isolated down projection uses a route-indexed GEGLU fixture.
        # The serving down projection instead consumes the grouped gate output.
        program = program.replace(
            "packed_input = nullptr)", "packed_input = nullptr, uint fanout = 8u)"
        ).replace("] / 8u : uint(r1 + lr1)", "] / fanout : uint(r1 + lr1)")
        grouped = grouped.replace(
            "packed_input = nullptr)", "packed_input = nullptr, uint fanout = 8u)"
        ).replace(
            "position, route_rows, packed_input);",
            "position, route_rows, packed_input, fanout);",
        )
        grouped = grouped.replace(
            "device const uint *route_rows [[buffer(6)]],",
            "device const uint *route_rows [[buffer(6)]], constant uint &fanout [[buffer(7)]],",
            1,
        ).replace(
            "route_rows, scratch, thread_id, simd_group, group);",
            "route_rows, scratch, thread_id, simd_group, group, nullptr, fanout);",
        )
    args.output.write_text(
        program
        + "\n"
        + args.probe_source.read_text()
        + "\n"
        + grouped
        + short_program
        + ("\n" + args.route_source.read_text() if args.route_source else "")
    )


if __name__ == "__main__":
    main()
