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

"""Compare the packaged GB10 paged Q16 prefill kernels with FP32 attention."""

import argparse
import ctypes as C
import json
import math
from pathlib import Path

import torch

FLASH_LOCAL = b"antfly_gqa_attention_prefill_flash_sm121_q16_kv8_hd256_swa1024_f32_v1"
FLASH_GLOBAL = b"antfly_gqa_attention_prefill_flash_sm121_q16_kv2_hd512_global_f32_v1"
GENERIC = b"antfly_gqa_attention_decode_turboquant_f32"


def checked(status):
    if status:
        raise RuntimeError(f"CUDA driver returned {status}")


def compare(lib, function, shared, kv_heads, width, queries, prefix, window):
    length = prefix + queries
    pages = (length + 15) // 16
    capacity = pages * 16
    table = torch.arange(pages - 1, -1, -1, device="cuda", dtype=torch.int32)
    q = torch.randn(queries, 16, width, device="cuda")
    k = torch.randn(capacity, kv_heads, width, device="cuda", dtype=torch.float16)
    v = torch.randn_like(k)
    output = torch.full_like(q, float("nan"))
    keys = torch.arange(length, device="cuda")
    positions = keys[prefix:]
    allowed = keys[None, :] <= positions[:, None]
    visibility = None
    if window:
        # A subset of frame peers in each four-token block can see future keys.
        visibility = (
            (keys[:, None] // 4 == keys[None, :] // 4) & (keys[:, None] % 5 != 0)
        ).byte()
        allowed = (allowed | visibility[prefix:].bool()) & (
            keys[None, :] > positions[:, None] - window
        )

    buffers = (output, q, k, v, table, visibility, None)
    row_bytes = width * kv_heads * k.element_size()
    geometry = (1, queries, length, 16, kv_heads, width, prefix, 0, window, length)
    layout = (
        length**2 if window else 0,
        0,
        row_bytes,
        row_bytes,
        row_bytes,
        pages,
        16,
        2,
        2,
        capacity,
    )
    arguments = [C.c_void_p(t.data_ptr() if t is not None else 0) for t in buffers]
    arguments.extend(C.c_uint(value) for value in (*geometry, *layout))
    arguments.append(C.c_void_p())  # no device replay scalars
    params = (C.c_void_p * len(arguments))(*(C.addressof(arg) for arg in arguments))
    grid = (16, (queries + 63) // 64) if shared else (16 * queries, 1)
    stream = C.c_void_p(torch.cuda.current_stream().cuda_stream)
    checked(
        lib.cuLaunchKernel(function, *grid, 1, 256, 1, 1, shared, stream, params, None)
    )
    torch.cuda.synchronize()

    physical = table[keys // 16] * 16 + keys % 16
    dense_k = k[physical].repeat_interleave(16 // kv_heads, 1).float()
    dense_v = v[physical].repeat_interleave(16 // kv_heads, 1).float()
    logits = torch.einsum("qhd,khd->hqk", q, dense_k) / math.sqrt(width)
    probabilities = logits.masked_fill(~allowed, -math.inf).softmax(-1)
    expected = torch.einsum("hqk,khd->qhd", probabilities, dense_v)
    difference = (output - expected).abs()
    maximum = difference.max().item()
    rms = difference.square().mean().sqrt().item()
    if not (maximum < 0.012 and rms < 0.001):
        raise ValueError(f"{kv_heads=} {width=} {queries=} {prefix=} {maximum=} {rms=}")
    return {
        "kv_heads": kv_heads,
        "queries": queries,
        "prefix": prefix,
        "max_abs": maximum,
        "rms": rms,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--fatbin",
        type=Path,
        default=Path(__file__).resolve().parents[2]
        / "src/ops/cuda/artifacts/inference_cuda_kernels.fatbin",
    )
    args = parser.parse_args()
    torch.cuda.init()
    torch.empty(1, device="cuda")  # make the primary context current on this thread
    torch.set_float32_matmul_precision("highest")
    driver = C.CDLL("libcuda.so.1")
    module = C.c_void_p()
    checked(driver.cuModuleLoad(C.byref(module), str(args.fatbin.resolve()).encode()))
    local = [(8, q, p) for q, p in ((3, 0), (65, 0), (67, 53), (7, 1034))]
    global_cases = [
        (1, q, p)
        for q, p in ((3, 0), (65, 0), (67, 53), (437, 0), (1685, 0), (2, 4094))
    ]
    global_cases.append((2, 65, 0))
    try:
        for symbol, shared, width, window, cases in (
            (FLASH_GLOBAL, 101188, 512, 0, global_cases),
            (FLASH_LOCAL, 84804, 256, 1024, local),
            (GENERIC, 0, 256, 1024, local),
        ):
            if symbol == FLASH_GLOBAL:
                torch.manual_seed(407)
            elif symbol == FLASH_LOCAL:
                torch.manual_seed(519)
            function = C.c_void_p()
            checked(driver.cuModuleGetFunction(C.byref(function), module, symbol))
            if shared:
                checked(driver.cuFuncSetAttribute(function, 8, shared))
            for kv_heads, queries, prefix in cases:
                result = compare(
                    driver, function, shared, kv_heads, width, queries, prefix, window
                )
                print(json.dumps(dict(kernel=symbol.decode(), **result)), flush=True)
    finally:
        checked(driver.cuModuleUnload(module))


if __name__ == "__main__":
    main()
