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

"""Check spatial RMS/RoPE against the original CUDA operators and a float64 reference."""

import argparse
import csv
import ctypes
import hashlib
import math
import random
import sys
from array import array
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from benchmark_cuda_gqa_decode_fused_prototype import Cuda, ptr, u32

CASES = [
    (1, 1, 1, 100, 3),
    (7, 5, 1, 100, 9),
    (21, 27, 2, 100, 17),
    (27, 21, 4, 100, 39),
    (28, 28, 3, 256, 511),
    (27, 21, 4, 10000, 89),
]


def relative_error(data, weights, output, grid_x, grid_y, theta, scale):
    """Independently compute both spatial axes on heads across the complete batch."""
    x = memoryview(data).cast("f")
    actual = memoryview(output).cast("f")
    heads = len(x) // 72
    samples = min(20, heads)
    squared_error = squared_reference = 0.0
    for sample in range(samples):
        head = sample * (heads - 1) // (samples - 1)
        start = head * 72
        frame_row = head // 16
        inverse = (sum(x[start + i] ** 2 for i in range(72)) / 72 + 1e-6) ** -0.5
        for axis, position in enumerate(
            (frame_row % grid_x, frame_row // grid_x % grid_y)
        ):
            for j in range(18):
                a = axis * 36 + j
                b = a + 18
                angle = position * theta ** (-j / 18)
                left = x[start + a] * inverse * weights[a]
                right = x[start + b] * inverse * weights[b]
                cos, sin = math.cos(angle), math.sin(angle)
                for i, result in (
                    (a, left * cos - right * sin),
                    (b, left * sin + right * cos),
                ):
                    expected = result * scale
                    squared_error += (actual[start + i] - expected) ** 2
                    squared_reference += expected**2
    return math.sqrt(squared_error / squared_reference)


def check_case(cuda, reference, candidate, case, repetitions, write):
    gx, gy, frames, theta, seed = case
    rows = gx * gy * frames
    chunks = rows * 16
    count = chunks * 72
    num_blocks = (count + 255) // 256
    buffers = [cuda.alloc(4 * count) for _ in range(7)]
    src, normed, swapped, rotated, restored, scaled, result = buffers
    weight, positions = cuda.alloc(72 * 4), cuda.alloc(2 * rows * 4)
    try:
        rng = random.Random(seed)
        pattern = array(
            "f", (rng.uniform(-1, 1) * 2 ** rng.randrange(-4, 5) for _ in range(32771))
        ).tobytes()
        data = (pattern * (4 * count // len(pattern) + 1))[: 4 * count]
        weights = array("f", (rng.uniform(-2, 2) for _ in range(72)))
        cuda.upload(src, data)
        cuda.upload(weight, weights.tobytes())
        coords = [r % gx for r in range(rows)] + [r // gx % gy for r in range(rows)]
        cuda.upload(positions, array("I", coords).tobytes())
        perm = [u32(x) for x in (rows, 16, 2, 2, 18, 0, 0, 0, 0, 1, 3, 2, 4, 0, 0, 0)]
        rms, transpose, rope, multiply = reference

        def launch(kernel, blocks, threads, *arguments):
            cuda.launch(kernel, (blocks, 1, 1), (threads, 1, 1), arguments)

        for scale in (1, math.sqrt(72)):

            def control(scale=scale):
                launch(
                    rms,
                    chunks,
                    256,
                    ptr(normed),
                    ptr(src),
                    ptr(weight),
                    u32(chunks),
                    u32(72),
                    ctypes.c_float(1e-6),
                )
                launch(
                    transpose,
                    num_blocks,
                    256,
                    ptr(swapped),
                    ptr(normed),
                    u32(count),
                    u32(5),
                    *perm,
                )
                launch(
                    rope,
                    num_blocks,
                    256,
                    ptr(rotated),
                    ptr(swapped),
                    ptr(positions),
                    u32(chunks),
                    u32(rows),
                    u32(16),
                    u32(72),
                    ctypes.c_float(theta),
                )
                launch(
                    transpose,
                    num_blocks,
                    256,
                    ptr(restored),
                    ptr(rotated),
                    u32(count),
                    u32(5),
                    *perm,
                )
                if scale != 1:
                    launch(
                        multiply,
                        num_blocks,
                        256,
                        ptr(scaled),
                        ptr(restored),
                        u32(count),
                        ctypes.c_float(scale),
                    )

            def fused(scale=scale):
                launch(
                    candidate,
                    chunks // 4,
                    128,
                    ptr(result),
                    ptr(src),
                    ptr(weight),
                    u32(rows),
                    u32(gx),
                    u32(gy),
                    ctypes.c_float(1e-6),
                    ctypes.c_float(theta),
                    ctypes.c_float(scale),
                )

            control()
            fused()
            cuda.synchronize()
            expected = cuda.download(restored if scale == 1 else scaled, count * 4)
            actual = cuda.download(result, count * 4)
            error = relative_error(data, weights, actual, gx, gy, theta, scale)
            mismatches = (
                sum(
                    x != y
                    for x, y in zip(
                        memoryview(expected).cast("I"), memoryview(actual).cast("I")
                    )
                )
                if expected != actual
                else 0
            )
            write(
                [
                    gx,
                    gy,
                    frames,
                    rows,
                    scale,
                    theta,
                    seed,
                    count,
                    mismatches,
                    hashlib.sha256(expected).hexdigest(),
                    hashlib.sha256(actual).hexdigest(),
                    error,
                    round(cuda.time(repetitions, control), 3),
                    round(cuda.time(repetitions, fused), 3),
                ]
            )
            if mismatches or error >= 3e-6:
                raise ValueError(
                    f"{case} scale {scale}: {mismatches} unequal floats, relative error {error}"
                )
    finally:
        for pointer in [*buffers, weight, positions]:
            cuda.check(cuda.cuMemFree(pointer), "cuMemFree_v2")
            cuda.allocations.remove(pointer)


def main():
    default = SCRIPTS.parent / "src/ops/cuda/artifacts/inference_cuda_kernels.fatbin"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, default=default)
    parser.add_argument("--candidate", type=Path, default=default)
    parser.add_argument("--repetitions", type=int, default=12)
    parser.add_argument("--csv", type=Path, required=True)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be positive")
    cuda = Cuda(required_capability="12.1")
    try:
        baseline = cuda.load_module(args.reference)
        names = (
            "termite_rms_norm_f32",
            "termite_primitive_transpose_f32",
            "termite_qwen3vl_vision_rope_f32",
            "termite_scale_f32",
        )
        operators = [cuda.function(baseline, name) for name in names]
        fused = cuda.function(
            cuda.load_module(args.candidate), "antfly_spatial_rms_rope_f32_hd72"
        )
        with args.csv.open("x") as output:
            writer = csv.writer(output, lineterminator="\n")
            writer.writerow(
                [
                    "grid_x",
                    "grid_y",
                    "frames",
                    "rows",
                    "scale",
                    "theta",
                    "seed",
                    "output_values",
                    "mismatched_f32_words",
                    "baseline_sha256",
                    "candidate_sha256",
                    "independent_sample_relative_l2",
                    "baseline_us",
                    "candidate_us",
                ]
            )
            for case in CASES:
                check_case(
                    cuda, operators, fused, case, args.repetitions, writer.writerow
                )
    finally:
        cuda.close()


if __name__ == "__main__":
    main()
