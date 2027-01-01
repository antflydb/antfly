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

"""Regenerate the isolated CUDA training math profile with NVRTC 13.0 (no GPU needed).

Every checked-in PTX is built with CUDA 13.0 (PTX ISA 9.0).
"""

import argparse
import ctypes as c
import hashlib
import json
import os
import re
from pathlib import Path
import tempfile

ARTIFACTS = Path(__file__).resolve().parents[1] / "src/ops/cuda/artifacts"
OPTIONS = (
    b"--gpu-architecture=compute_75",
    b"--std=c++17",
    b"--fmad=true",
    b"--ftz=false",
    b"--prec-div=true",
    b"--prec-sqrt=true",
)
COMPILER = b"Cuda compilation tools, release 13.0, V13.0.88"


def compile_ptx(library, source, include=None):
    nvrtc = c.CDLL(str(library))

    def check(code):
        if code:
            raise RuntimeError(f"NVRTC error {code}")

    major, minor = c.c_int(), c.c_int()
    check(nvrtc.nvrtcVersion(c.byref(major), c.byref(minor)))
    if (major.value, minor.value) != (13, 0):
        raise RuntimeError("training math requires NVRTC 13.0")
    program = c.c_void_p()
    check(
        nvrtc.nvrtcCreateProgram(
            c.byref(program), source, b"gliner25_training_math.cu", 0, None, None
        )
    )
    try:
        # The include path locates the CUDA 13.0 headers (cuda_bf16.h). It is
        # machine-specific, so it is not part of the recorded options.
        flags = OPTIONS + (
            (b"--include-path=" + str(include).encode(),) if include else ()
        )
        options = (c.c_char_p * len(flags))(*flags)
        code = nvrtc.nvrtcCompileProgram(program, len(options), options)
        size = c.c_size_t()
        check(nvrtc.nvrtcGetProgramLogSize(program, c.byref(size)))
        log = c.create_string_buffer(size.value)
        check(nvrtc.nvrtcGetProgramLog(program, log))
        if code:
            raise RuntimeError(
                f"NVRTC compilation failed ({code}): {log.value.decode()}"
            )
        check(nvrtc.nvrtcGetPTXSize(program, c.byref(size)))
        output = c.create_string_buffer(size.value)
        check(nvrtc.nvrtcGetPTX(program, output))
        ptx = output.raw.rstrip(b"\0")
        if (
            COMPILER not in ptx
            or b".version 9.0" not in ptx
            or b".target sm_75" not in ptx
        ):
            raise RuntimeError("expected NVRTC 13.0.88, PTX 9.0, compute_75")
        return ptx
    finally:
        check(nvrtc.nvrtcDestroyProgram(c.byref(program)))


def source_bytes():
    source = (ARTIFACTS / "gliner25_training_math.cu").read_bytes()
    marker = b'#include "../kernels/training_row_softmax.cuh"'
    if source.count(marker) != 1:
        raise RuntimeError("expected exactly one shared softmax include")
    return source.replace(
        marker, (ARTIFACTS.parent / "kernels/training_row_softmax.cuh").read_bytes()
    )


def artifacts(
    source,
    ptx,
    stem="gliner25_training_math",
    profile="gliner25_training_norm_v16",
):
    metadata = {
        "profile": profile,
        "compiler": COMPILER.decode(),
        "options": [option.decode() for option in OPTIONS],
        "source_sha256": hashlib.sha256(source).hexdigest(),
        "ptx_sha256": hashlib.sha256(ptx).hexdigest(),
    }
    return {
        f"{stem}.ptx": ptx,
        f"{stem}.json": (
            json.dumps(metadata, indent=2, sort_keys=True) + "\n"
        ).encode(),
    }


def loader_entries():
    # The loader resolves every entry when the module initializes, so a
    # regenerated image must export exactly the names training_math.zig maps.
    loader = (ARTIFACTS.parent / "training_math.zig").read_text()
    constants = dict(
        re.findall(r'const (\w+) = @embedFile\("artifacts/(\w+)\.ptx"\);', loader)
    )
    entries = {}
    for image, names in re.findall(
        r"EmbeddedModule\(struct \{\s*pub const image = (.*?);\s*\}, \.\{(.*?)\}\);",
        loader,
        re.S,
    ):
        embedded = re.fullmatch(r'@embedFile\("artifacts/(\w+)\.ptx"\)', image)
        stem = embedded.group(1) if embedded else constants.get(image)
        entries[stem] = re.findall(r'"(\w+)"', names)
    if set(entries) != {
        "gliner25_training_math",
        "reduce_contiguous_rows_f32",
    } or not all(entries.values()):
        raise RuntimeError("cannot read the training math loader entry map")
    return entries


def validate_entries(stem, ptx, entries):
    missing = [
        name for name in entries[stem] if f".visible .entry {name}(".encode() not in ptx
    ]
    if missing:
        raise RuntimeError(
            f"{stem}.ptx is missing loader entries: {', '.join(missing)}"
        )


def publish(directory, outputs, write):
    # Compile and validate everything before touching any artifact. Each file
    # is replaced atomically; --check detects a partial/interrupted pair.
    for name, content in outputs.items():
        destination = directory / name
        if not write:
            if not destination.exists() or destination.read_bytes() != content:
                raise RuntimeError(f"stale CUDA training math artifact: {destination}")
            continue
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=directory, prefix=".training-math-", delete=False
            ) as f:
                temporary = Path(f.name)
                f.write(content)
            temporary.chmod(0o644)
            temporary.replace(destination)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    parser.add_argument(
        "--nvrtc", default=os.environ.get("ANTFLY_CUDA_PTX_NVRTC", "libnvrtc.so.13")
    )
    parser.add_argument(
        "--include",
        default=os.environ.get("ANTFLY_CUDA_PTX_INCLUDE"),
        help="CUDA 13.0 include directory containing cuda_bf16.h",
    )
    args = parser.parse_args()
    entries = loader_entries()
    source = source_bytes()
    ptx = compile_ptx(args.nvrtc, source, args.include)
    validate_entries("gliner25_training_math", ptx, entries)
    outputs = artifacts(source, ptx)
    # The original image is part of durable GLiNER checkpoint identity.
    # Compile the new schedule separately and load it only when selected.
    row_source = b"#define ANTFLY_DESCENDING_ROW_ONLY\n" + source
    row_ptx = compile_ptx(args.nvrtc, row_source, args.include)
    validate_entries("reduce_contiguous_rows_f32", row_ptx, entries)
    outputs.update(
        artifacts(
            row_source,
            row_ptx,
            "reduce_contiguous_rows_f32",
            "vec4_descending_v2",
        )
    )
    publish(ARTIFACTS, outputs, args.write)
    print("CUDA 13.0 training math artifacts " + ("written" if args.write else "match"))


if __name__ == "__main__":
    main()
