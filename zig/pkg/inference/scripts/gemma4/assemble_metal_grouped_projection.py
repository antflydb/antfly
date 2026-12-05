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
    args.output.write_text(
        program
        + "\n"
        + args.probe_source.read_text()
        + "\n"
        + args.grouped_source.read_text()
    )


if __name__ == "__main__":
    main()
