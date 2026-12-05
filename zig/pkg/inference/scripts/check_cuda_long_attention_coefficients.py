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

"""Compare serial and parallel online-softmax coefficients from a CUDA artifact."""

import argparse
import csv
import itertools
import sys
from array import array
from pathlib import Path

from benchmark_cuda_gqa_decode_fused_prototype import Cuda, ptr, u32


REFERENCE_KEYS = (1, 1024, 1025, 1747, 2048, 2259, 2560, 2561)


def check(
    cuda,
    artifact,
    baseline,
    width,
    mixed_sign,
    keys_to_check,
    matching_scratch,
    value_banks,
    score_capacity,
):
    symbol = (
        f"antfly_gqa_attention_decode_turboquant_score_prework_serial_hd{width}_f32_v1"
    )
    candidate = cuda.function(cuda.load_module(artifact), symbol)
    reference = (
        cuda.function(cuda.load_module(baseline), symbol) if baseline else candidate
    )
    heads, kv_heads = 16, 8 if width == 256 else 2
    pages, page_size = 50, 64
    physical_capacity = pages * page_size
    output_bytes = 4 * heads * width

    def upload(values):
        data = values.tobytes()
        device = cuda.alloc(len(data))
        cuda.upload(device, data)
        return device

    scores = upload(
        array(
            "f",
            (
                ((i * 2377 + i // 393) % 2048) * 0.001 + (i % score_capacity) * 0.002
                for i in range(heads * score_capacity)
            ),
        )
    )

    # Include cancellation and small magnitudes in the second fixture. Both
    # images receive the same F16 bit patterns and reversed physical page map.
    def value_bits(i):
        if mixed_sign:
            row = i // (kv_heads * width)
            return ((i * 31337 + i // 67) % 0x5800) | (((i ^ row) & 1) << 15)
        return 0xB000 + (i * 131 + i // 991) % 1024

    value_host = array(
        "H", (value_bits(i) for i in range(physical_capacity * kv_heads * width))
    )
    values = [upload(value_host) for _ in range(value_banks)]
    out = cuda.alloc(output_bytes)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        [
            "keys",
            "missing_pages",
            "fp32_values",
            "previous_parallel_us" if matching_scratch else "serial_us",
            "parallel_us",
        ]
    )
    shared_bytes = (1024 + 32 if width == 256 else 2560 + 80) * 4
    for missing in (False, True):
        table = upload(
            array(
                "I",
                (
                    0xFFFFFFFF if missing and i % 13 == 5 else pages - 1 - i
                    for i in range(pages)
                ),
            )
        )
        for keys in keys_to_check:
            args = [ptr(out), ptr(scores), ptr(values[0]), ptr(table)]
            args += list(
                map(
                    u32,
                    (
                        1,
                        1,
                        keys,
                        heads,
                        kv_heads,
                        width,
                        keys - 1,
                        0,
                        1024 if width == 256 else 0,
                        keys,
                        kv_heads * width * 2,
                        pages,
                        page_size,
                        2,
                        physical_capacity,
                        score_capacity,
                    ),
                )
            )
            args.append(ptr(0))
            outputs, times = [], []
            for function, shared, poison in (
                (reference, shared_bytes if matching_scratch else 0, 0x55),
                (candidate, shared_bytes, 0xAA),
            ):
                cuda.upload(out, bytes([poison]) * output_bytes)
                bank_addresses = itertools.cycle(values)

                def launch():
                    args[2] = ptr(next(bank_addresses))
                    cuda.launch(function, (heads, 1, 1), (width, 1, 1), args, shared)

                launch()
                times.append(cuda.time(max(20, value_banks * 2), launch))
                outputs.append(cuda.download(out, output_bytes))
            if outputs[0] != outputs[1]:
                raise ValueError(
                    f"FP32 output mismatch at {keys} keys (missing={missing})"
                )
            writer.writerow([keys, int(missing), heads * width, *times])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument(
        "--head-width",
        type=int,
        choices=(256, 512),
        default=512,
        help="256 exercises the 1024-key sliding window; 512 uses global attention",
    )
    parser.add_argument("--mixed-sign-values", action="store_true")
    parser.add_argument("--keys", nargs="+", type=int, default=REFERENCE_KEYS)
    parser.add_argument(
        "--score-capacity", type=int, choices=(1024, 4096), default=4096
    )
    parser.add_argument(
        "--value-banks",
        type=int,
        default=1,
        help="Rotate through independent device value buffers to vary cache residency",
    )
    parser.add_argument(
        "--matching-baseline-scratch",
        action="store_true",
        help="Give the reference artifact the same dynamic scratch as the candidate",
    )
    parser.add_argument(
        "--baseline", type=Path, help="Frozen CUDA artifact for serial execution"
    )
    args = parser.parse_args()
    if any(not 1 <= n <= 3200 for n in args.keys):
        parser.error("--keys must fit the fixture's 3200 physical slots")
    if args.matching_baseline_scratch and not args.baseline:
        parser.error("--matching-baseline-scratch requires a --baseline artifact")
    if not 1 <= args.value_banks <= 64:
        parser.error("--value-banks must be between 1 and 64")
    if args.head_width == 512 and max(args.keys) > args.score_capacity:
        parser.error("all global keys must fit the score buffer")
    cuda = Cuda(required_capability="12.1")
    try:
        check(
            cuda,
            args.artifact,
            args.baseline,
            args.head_width,
            args.mixed_sign_values,
            args.keys,
            args.matching_baseline_scratch,
            args.value_banks,
            args.score_capacity,
        )
    finally:
        cuda.close()
