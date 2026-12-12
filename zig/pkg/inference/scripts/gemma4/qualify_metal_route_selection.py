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

"""Compare the two production Metal selector schedules. Run on an Apple GPU."""

import ast
import re
import subprocess
import tempfile
from pathlib import Path

from assemble_metal_decode_projection import native_function


def assemble(source: str) -> str:
    # Expand the production ABI and shared selection/publish phases before
    # decoding the C string literals. This also exercises the rollback body.
    abi = next(
        line
        for line in source.splitlines()
        if line.startswith("#define ANTFLY_MSL_ABI_MOE_ROUTE(Kernel)")
    )
    phases = source.split("#define ANTFLY_MSL_MOE_ROUTE_SELECT", 1)[1]
    phases = "#define ANTFLY_MSL_MOE_ROUTE_SELECT" + phases.split("\n\n", 1)[0]
    start = source.index(
        "ANTFLY_MSL_ABI_MOE_ROUTE(antfly_moe_route_select_tg_register)"
    )
    end = source.index('"}\\n"', start) + len('"}\\n"')
    expanded = subprocess.run(
        ["xcrun", "clang", "-E", "-P", "-x", "c", "-"],
        input="\n".join((abi, phases, source[start:end])),
        text=True,
        capture_output=True,
        check=True,
    ).stdout
    kernel = "".join(
        ast.literal_eval(s) for s in re.findall(r'"(?:[^"\\]|\\.)*"', expanded)
    )
    return (
        "#include <metal_stdlib>\nusing namespace metal;\n"
        '#define ANTFLY_FOR_UNROLL _Pragma("clang loop unroll(full)") for\n'
        "struct antfly_metal_moe_route_select_params {uint rows,num_experts,top_k;float logit_scale;};\n"
        + native_function(source, "inline float antfly_exp_approx")
        + kernel
    )


if __name__ == "__main__":
    here = Path(__file__).resolve().parent
    runtime = here.parents[1] / "src/backends/metal_kernels.m"
    with tempfile.TemporaryDirectory() as temp:
        shader = Path(temp) / "selection.metal"
        shader.write_text(assemble(runtime.read_text()))
        subprocess.run(
            [
                "xcrun",
                "swift",
                str(here / "qualify_metal_route_selection.swift"),
                str(shader),
            ],
            check=True,
        )
