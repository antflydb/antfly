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

"""Compare both CUDA HD72 score schedules to the frozen module and sampled FP64 dots."""

import argparse
import csv
import math
import random
import statistics
import sys
from array import array
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmark_cuda_gqa_decode_fused_prototype import Cuda, ptr, u32


KEYS, HEADS, CHANNELS = 567, 16, 72
CASES = [(0, 256), (256, 256), (512, 55), (360, 128), (415, 129), (542, 25), (11, 255)]


def verify(cuda, frozen, candidate, tile, inputs, outputs, host_inputs, first, rows):
    grid_x = (KEYS + 31) // 32
    guard = b"\xa5" * 128
    payload = rows * HEADS * KEYS * 4
    results, operations = [], []
    for kernel, schedule, output in zip((frozen, candidate), (8, tile), outputs):
        cuda.upload(output, guard + b"\xa5" * payload + guard)
        arguments = [ptr(output + len(guard)), *(ptr(buffer) for buffer in inputs)]
        arguments.extend(u32(value) for value in (KEYS, HEADS, CHANNELS, first, rows))
        grid = (grid_x, (rows + schedule - 1) // schedule, HEADS)

        def run(fn=kernel, blocks=grid, args=arguments):
            cuda.launch(fn, blocks, (256, 1, 1), args)

        run()
        cuda.synchronize()
        image = cuda.download(output, payload + 2 * len(guard))
        if image[: len(guard)] != guard or image[-len(guard) :] != guard:
            raise ValueError(f"guard overwritten for {first=} {rows=} {schedule=}")
        results.append(memoryview(image)[len(guard) : -len(guard)])
        operations.append(run)

    if results[0] != results[1]:
        raise ValueError(
            f"output differs from the frozen score kernel for {first=} {rows=} {tile=}"
        )
    actual = results[1].cast("f")
    queries, keys = host_inputs
    rng = random.Random(first + rows)
    max_error = 0.0
    for _ in range(512):
        row, head, key = rng.randrange(rows), rng.randrange(HEADS), rng.randrange(KEYS)
        q = ((first + row) * HEADS + head) * CHANNELS
        k = (key * HEADS + head) * CHANNELS
        dot = math.fsum(queries[q + i] * keys[k + i] for i in range(CHANNELS))
        expected = dot / math.sqrt(CHANNELS)
        max_error = max(
            max_error, abs(actual[(row * HEADS + head) * KEYS + key] - expected)
        )
    if max_error > 1e-5:
        raise ValueError(f"FP64 score error {max_error} for {first=} {rows=} {tile=}")
    times = [[], []]
    for trial in range(6):
        for i in (trial % 2, 1 - trial % 2):
            times[i].append(cuda.time(20, operations[i]))
    return [
        KEYS,
        first,
        rows,
        HEADS,
        payload // 4,
        tile,
        *(statistics.median(t) for t in times),
        max_error,
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("frozen", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    cuda = Cuda("12.1")
    try:
        frozen = cuda.function(
            cuda.load_module(args.frozen), "antfly_sdpa_f32_hd72_scores_q8k32"
        )
        module = cuda.load_module(args.candidate)
        kernels = {
            t: cuda.function(module, f"antfly_sdpa_f32_hd72_scores_q{t}k32")
            for t in (8, 64)
        }
        rng = random.Random(7223)
        host = [
            array("f", (rng.uniform(-2, 2) for _ in range(KEYS * HEADS * CHANNELS)))
            for _ in range(2)
        ]
        inputs = [cuda.alloc(len(values) * 4) for values in host]
        for buffer, values in zip(inputs, host):
            cuda.upload(buffer, values.tobytes())
        outputs = [cuda.alloc(256 * HEADS * KEYS * 4 + 256) for _ in range(2)]
        writer = csv.writer(sys.stdout, lineterminator="\n")
        writer.writerow(
            "keys first rows heads bitwise_equal_values query_tile frozen_us candidate_us fp64_max_abs".split()
        )
        for first, rows in CASES:
            for tile, candidate in kernels.items():
                writer.writerow(
                    verify(
                        cuda,
                        frozen,
                        candidate,
                        tile,
                        inputs,
                        outputs,
                        host,
                        first,
                        rows,
                    )
                )
                sys.stdout.flush()
    finally:
        cuda.close()


if __name__ == "__main__":
    main()
