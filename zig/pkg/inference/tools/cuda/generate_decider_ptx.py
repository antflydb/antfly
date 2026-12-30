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

"""Regenerate the Decider CUDA family PTX with NVRTC 13.0 (SM80+ portable image).

Every checked-in PTX is built with CUDA 13.0 (PTX ISA 9.0), the toolkit the
Driver API 13.0 contract admits.
"""

import argparse
import ctypes as c
import hashlib
from pathlib import Path

p = argparse.ArgumentParser(description=__doc__)
p.add_argument(
    "--kernel",
    choices=["decider_attention", "decider_delta", "decider_activation"],
    default="decider_attention",
)
p.add_argument("--nvrtc", default="libnvrtc.so.13")
p.add_argument(
    "--include",
    action="append",
    required=True,
    help="CUDA 13.0 include directory (repeat for crt headers)",
)
a = p.parse_args()
root = Path(__file__).resolve().parents[2] / "src/ops/cuda"
source = root / f"prototypes/{a.kernel}.cu"
lib = c.CDLL(a.nvrtc)
program = c.c_void_p()


def check(code):
    if code:
        size = c.c_size_t()
        lib.nvrtcGetProgramLogSize(program, c.byref(size))
        log = c.create_string_buffer(size.value)
        lib.nvrtcGetProgramLog(program, log)
        raise RuntimeError(f"NVRTC {code}: {log.value.decode()}")


program_source = source.read_bytes()
if a.kernel == "decider_delta":
    # Generate both schedules for each grouped value-to-key ratio.
    for ratio in (3, 2):
        for phase, body in (
            ("prepare", "prepare_delta_chunk"),
            ("scan", "scan_delta_chunks"),
        ):
            program_source += (
                f'extern "C" __global__ void grouped_delta_{phase}_f16_k128_chunk32_g{ratio}(ChunkDeltaParams p) {{\n'
                f"    {body}<{ratio}>(p);\n}}\n"
            ).encode()

        program_source += (
            f'extern "C" __global__ void grouped_delta_fused_f16_k128_chunk16_g{ratio}(ChunkDeltaParams p) {{\n'
            f"    grouped_delta::grouped_delta_chunk16<{ratio}>(p);\n}}\n"
        ).encode()

major, minor = c.c_int(), c.c_int()
check(lib.nvrtcVersion(c.byref(major), c.byref(minor)))
assert (major.value, minor.value) == (13, 0), "use NVRTC 13.0"
check(
    lib.nvrtcCreateProgram(
        c.byref(program), program_source, f"{a.kernel}.cu".encode(), 0, None, None
    )
)
try:
    flags = [b"--gpu-architecture=compute_80", b"--std=c++17"] + [
        f"--include-path={path}".encode() for path in a.include
    ]
    options = (c.c_char_p * len(flags))(*flags)
    check(lib.nvrtcCompileProgram(program, len(flags), options))
    size = c.c_size_t()
    check(lib.nvrtcGetPTXSize(program, c.byref(size)))
    out = c.create_string_buffer(size.value)
    check(lib.nvrtcGetPTX(program, out))
    (
        root / "families/qwen35/decider" / f"{a.kernel.removeprefix('decider_')}.ptx"
    ).write_bytes(
        b"// source-sha256: "
        + hashlib.sha256(program_source).hexdigest().encode()
        + b"\n"
        + out.value.rstrip()
        + b"\n"
    )
finally:
    lib.nvrtcDestroyProgram(c.byref(program))
