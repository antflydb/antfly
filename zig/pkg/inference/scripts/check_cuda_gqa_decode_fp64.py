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

"""Compare F16 ordered and split A4B decode against float64 attention.

For the exact denominator overlap experiment, run build_cuda_ordered_denominator_overlap.sh,
then pass --capture <frozen-tensors> --denominator-overlap <build-directory>.
The capture contains each geometry's JSON descriptor, FP32 query and ordered output,
F16 key and value rows, and the physical page table. The fixture manifest in
scripts/gemma4/qualification records the hashes from the 24-frame clip.
"""

import argparse
import csv
import hashlib
import itertools
import json
import sys
from pathlib import Path

import numpy as np
from benchmark_cuda_gqa_decode_fused_prototype import Cuda, ptr, u32


def time_denominator_schedules(
    cuda,
    baseline,
    candidate,
    args,
    value_banks,
    expected,
    shared,
    width,
    keys,
    window,
    score_capacity,
    writer,
):
    for bank_count in (1, len(value_banks)):
        for trial in range(6):
            for overlap in (0, 1) if trial % 2 == 0 else (1, 0):
                fn = candidate if overlap else baseline
                bank_addresses = itertools.cycle(value_banks[:bank_count])
                threads = width + (32 if overlap else 0)

                def launch(bank_addresses=bank_addresses, fn=fn, threads=threads):
                    args[2] = next(bank_addresses)
                    cuda.launch(fn, (16, 1, 1), (threads, 1, 1), args, shared)

                # Poison every output separately, including the expected-zero case.
                cuda.upload(
                    args[0].value, bytes([0xAA if overlap else 0x55]) * len(expected)
                )
                launch()
                assert cuda.download(args[0].value, len(expected)) == expected
                duration = cuda.time(48, launch)
                writer.writerow(
                    [
                        width,
                        keys,
                        window,
                        score_capacity,
                        bank_count,
                        trial,
                        overlap,
                        len(expected) // 4,
                        duration,
                        hashlib.sha256(expected).hexdigest(),
                    ]
                )


def run_case(
    cuda, module, width, keys, pattern, missing, writer, capture=None, overlap_dir=None
):
    heads = 16
    groups = 8 if width == 256 else 2
    window = 1024 if width == 256 else 0
    capacity, page = 2560, 16
    blocks = capacity // page
    stride = groups * width * np.dtype(np.float16).itemsize
    score_capacity = capacity
    if capture is None:
        rng = np.random.default_rng(6103 + width + keys)
        query = rng.standard_normal((heads, width), dtype=np.float32)
        key = rng.standard_normal((capacity, groups, width), dtype=np.float32).astype(
            "f2"
        )
        value = rng.standard_normal(key.shape, dtype=np.float32).astype("f2")
        if pattern == "peaked":
            query *= 5
        elif pattern == "ties":
            key[1::2] = key[::2]
            value[1::2] = -value[::2]
        table = np.arange(blocks - 1, -1, -1, dtype=np.uint32)
        if missing:
            table[2::11] = 0xFFFFFFFF
    else:
        metadata = json.loads((capture / f"{width}-meta.json").read_text())
        assert (
            metadata["width"] == width
            and metadata["heads"] == heads
            and metadata["groups"] == groups
        )
        assert metadata["window"] == window and metadata["stride"] == stride
        assert metadata["kvpos"] == 0 and metadata["qpos"] == metadata["keys"] - 1
        keys, page, blocks = metadata["keys"], metadata["page"], metadata["blocks"]
        capacity, score_capacity = metadata["capacity"], metadata["score_capacity"]
        assert (
            metadata["score_chunks"] == 128
            and metadata["score_chunk"] == (score_capacity + 127) // 128
        )
        query = np.fromfile(capture / f"{width}-query.f32", "f4").reshape(heads, width)
        key = np.fromfile(capture / f"{width}-key.f16", "f2").reshape(
            capacity, groups, width
        )
        value = np.fromfile(capture / f"{width}-value.f16", "f2").reshape(
            capacity, groups, width
        )
        table = np.fromfile(capture / f"{width}-table.u32", "u4")
        assert len(table) == blocks
    first = max(0, keys - window) if window else 0
    logical = np.arange(first, keys)
    if blocks:
        logical = logical[table[logical // page] != 0xFFFFFFFF]
        physical = table[logical // page] * page + logical % page
    else:
        physical = logical
    ref = np.empty((heads, width), dtype=np.float64)
    for h in range(heads):
        group = h // (heads // groups)
        dots = key[physical, group].astype("f8") @ query[h].astype("f8")
        scores = dots / np.sqrt(width)
        weights = np.exp(scores - np.max(scores))
        ref[h] = weights @ value[physical, group].astype("f8") / weights.sum()

    allocations = []

    def device(array):
        size = array.nbytes
        buf = cuda.alloc(size)
        allocations.append(buf)
        cuda.upload(buf, array.tobytes())
        return ptr(buf)

    def release():
        for allocation in allocations:
            cuda.check(cuda.cuMemFree(allocation), "cuMemFree")
            cuda.allocations.remove(allocation)

    def fn(name):
        return cuda.function(module, name)

    def scalars(*v):
        return list(map(u32, v))

    q, k, v = map(device, (query, key, value))
    pages = device(table) if blocks else ptr(0)
    ordered, split = [device(np.full((heads, width), np.nan, "f4")) for _ in range(2)]
    scores_dev = device(np.full((heads, score_capacity), np.nan, "f4"))
    chunk = 64 if window else 128
    chunks = (capacity + chunk - 1) // chunk
    partial = device(np.full((heads, chunks, width), np.nan, "f4"))
    meta = device(np.full((heads, chunks, 2), np.nan, "f4"))
    score_chunks = 128
    score_chunk = (score_capacity + score_chunks - 1) // score_chunks
    prefix = "antfly_gqa_attention_decode_turboquant_score_prework"
    geometry = scalars(1, 1, keys, heads, groups, width, keys - 1, 0, window, keys)
    cuda.launch(
        fn(f"{prefix}_hd{width}_f32_v1"),
        (heads * score_chunks, 1, 1),
        (width, 1, 1),
        [
            scores_dev,
            q,
            k,
            pages,
            *geometry,
            *scalars(
                stride,
                stride,
                blocks,
                page,
                2,
                capacity,
                score_capacity,
                score_chunk,
                score_chunks,
            ),
            ptr(0),
        ],
    )
    visible = min(window or capacity, keys)
    symbol = f"{prefix}_serial_hd{width}_f32_v1"
    consumer_args = [
        ordered,
        scores_dev,
        v,
        pages,
        *geometry,
        *scalars(stride, blocks, page, 2, capacity, score_capacity),
        ptr(0),
    ]
    shared = (visible + (visible + 31) // 32) * 4
    if overlap_dir is not None:
        candidate_module = cuda.load_module(overlap_dir / f"overlap-{width}.cubin")
        banks = [v, *(device(value) for _ in range(23))]
        expected = (capture / f"{width}-ordered.f32").read_bytes()
        time_denominator_schedules(
            cuda,
            fn(symbol),
            cuda.function(candidate_module, symbol),
            consumer_args,
            banks,
            expected,
            shared,
            width,
            keys,
            window,
            score_capacity,
            writer,
        )
        release()
        return
    cuda.launch(fn(symbol), (heads, 1, 1), (width, 1, 1), consumer_args, shared)
    cuda.launch(
        fn("termite_gqa_attention_decode_f16_warp_stage1_f32"),
        (heads, chunks, 1),
        (256, 1, 1),
        [
            partial,
            meta,
            q,
            k,
            v,
            pages,
            *scalars(
                keys,
                heads,
                groups,
                width,
                keys - 1,
                0,
                window,
                stride,
                stride,
                blocks,
                page,
                2,
                2,
                capacity,
            ),
            ptr(0),
            *scalars(chunk, chunks),
        ],
    )
    cuda.launch(
        fn("termite_gqa_attention_decode_turboquant_split_stage2_f32"),
        (heads, 1, 1),
        (width, 1, 1),
        [
            split,
            partial,
            meta,
            *scalars(heads, width, keys),
            ptr(0),
            *scalars(chunk, chunks),
        ],
    )
    cuda.synchronize()
    for schedule, output in (("ordered", ordered), ("split", split)):
        raw = cuda.download(output.value, heads * width * 4)
        if capture is not None and schedule == "ordered":
            assert raw == (capture / f"{width}-ordered.f32").read_bytes(), (
                "capture did not reproduce the original ordered output"
            )
        result = np.frombuffer(raw, dtype="f4").reshape(ref.shape)
        error = result - ref
        rms = np.sqrt(np.mean(error**2))
        max_abs = np.max(np.abs(error))
        assert np.isfinite(result).all() and max_abs < 0.0002, (schedule, max_abs)
        writer.writerow(
            [
                width,
                keys,
                window,
                page,
                capacity,
                pattern,
                missing,
                len(physical),
                result.size,
                schedule,
                rms,
                max_abs,
                np.linalg.norm(error),
                np.linalg.norm(ref),
                hashlib.sha256(raw).hexdigest(),
            ]
        )
    release()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument(
        "--capture",
        type=Path,
        help="Check the first HD256/HD512 calls captured from a real video generation",
    )
    parser.add_argument(
        "--denominator-overlap",
        type=Path,
        metavar="MODULE_DIR",
        help="Time the diagnostic extra-warp cubins built by build_cuda_ordered_denominator_overlap.sh against the captured ordered output",
    )
    args = parser.parse_args()
    if args.denominator_overlap and not args.capture:
        parser.error("--denominator-overlap requires --capture")
    cuda = Cuda(required_capability="12.1")
    try:
        module = cuda.load_module(args.artifact)
        writer = csv.writer(sys.stdout, lineterminator="\n")
        if args.denominator_overlap:
            writer.writerow(
                [
                    "head_dim",
                    "keys",
                    "window",
                    "score_capacity",
                    "value_buffers",
                    "trial",
                    "overlap",
                    "matched_fp32_values",
                    "kernel_us",
                    "output_fp32_sha256",
                ]
            )
            for width in (256, 512):
                run_case(
                    cuda,
                    module,
                    width,
                    0,
                    "model_video",
                    False,
                    writer,
                    args.capture,
                    args.denominator_overlap,
                )
            return
        writer.writerow(
            [
                "head_dim",
                "keys",
                "sliding_window",
                "page_size",
                "capacity",
                "pattern",
                "missing_pages",
                "visible_keys",
                "f32_values",
                "schedule",
                "rms_error",
                "max_abs_error",
                "error_l2",
                "reference_l2",
                "f32_sha256",
            ]
        )
        for width in (256, 512):
            if args.capture:
                run_case(
                    cuda, module, width, 0, "model_video", False, writer, args.capture
                )
                continue
            for keys in (1748, 2258):
                for pattern in ("normal", "peaked", "ties"):
                    for missing in (False, True):
                        run_case(cuda, module, width, keys, pattern, missing, writer)
    finally:
        cuda.close()


if __name__ == "__main__":
    main()
