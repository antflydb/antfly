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

"""Compare production Turbo3 tiled prefill and split decode with the scalar CUDA oracle."""

import argparse
import array
import math
from pathlib import Path
import random
import struct

from benchmark_cuda_gqa_decode_splitk_online_prototype import Cuda, ptr, u32


def compare(
    cuda,
    module,
    query_rows,
    tile_rows,
    length,
    window,
    dim=256,
    value_format=1,
    *,
    large_page=False,
):
    heads, groups, page = 16, 4, 16
    blocks = math.ceil(length / page)
    capacity = blocks * page
    base = groups * dim * 3 // 8
    stride = base + 4 * groups
    if (
        cuda.compute_capability == "7.5"
        and query_rows > 1
        and (tile_rows == 32 or dim > 256)
    ):
        return
    rng = random.Random(131)

    def upload(data):
        address = cuda.alloc(len(data))
        cuda.upload(address, data)
        return ptr(address)

    table = upload(array.array("I", reversed(range(blocks))).tobytes())
    key_data = rng.randbytes(capacity * stride)
    if value_format == 1:
        value_stride = groups * (dim + 4)
        value_data = b"".join(
            struct.pack("<f", 1 / 64) + rng.randbytes(dim)
            for _ in range(groups * capacity)
        )
    elif value_format == 2:
        value_stride = groups * dim * 2
        value_data = b"".join(
            struct.pack("<e", rng.uniform(-2, 2))
            for _ in range(groups * capacity * dim)
        )
    elif value_format == 3:
        value_stride = groups * dim // 32 * 18
        value_data = b"".join(
            struct.pack("<e", 1 / 8) + rng.randbytes(16)
            for _ in range(groups * capacity * dim // 32)
        )
    else:
        value_stride = groups * dim * 4
        value_data = array.array(
            "f", (rng.uniform(-2, 2) for _ in range(groups * capacity * dim))
        ).tobytes()
    key, value = upload(key_data), upload(value_data)
    count = dim * heads * query_rows
    query = upload(
        array.array("f", (rng.uniform(-2, 2) for _ in range(count))).tobytes()
    )
    out = upload(struct.pack("<f", math.nan) * count)
    inputs = [out, query, key, value, table, ptr(0), ptr(0)]
    shape = [
        1,
        query_rows,
        length,
        heads,
        groups,
        dim,
        length - query_rows,
        0,
        window,
        length,
        0,
        0,
        stride,
        base,
        value_stride,
        blocks,
        page,
        1,
        value_format,
        capacity,
    ]
    args = inputs + list(map(u32, shape)) + [ptr(0)]

    def kernel(suffix):
        return cuda.function(module, "termite_gqa_attention_" + suffix)

    oracle = kernel("decode_turboquant_f32")

    threads = 256 if dim <= 256 else 512

    def reference():
        cuda.launch(oracle, (heads * query_rows, 1, 1), (threads, 1, 1), args)

    reference()

    def read():
        return array.array("f", cuda.download(out.value, count * 4))

    expected = read()
    cuda.upload(out.value, struct.pack("<f", math.nan) * count)
    if large_page:
        assert query_rows == 1, "large-page case exercises split decode"
        # Keep the oracle compact. Map the same bytes beyond 4 GiB in both
        # planes and zero the wrapped locations so 32-bit addressing fails.
        page_shift = math.ceil((1 << 32) / (page * min(stride, value_stride)))
        token_shift = page_shift * page

        def relocate(data, row_bytes):
            offset = token_shift * row_bytes
            address = cuda.alloc(offset + len(data))
            cuda.upload(address + (offset & 0xFFFFFFFF), bytes(len(data)))
            cuda.upload(address + offset, data)
            return ptr(address)

        key, value = relocate(key_data, stride), relocate(value_data, value_stride)
        table = upload(
            array.array(
                "I", (page_shift + i for i in reversed(range(blocks)))
            ).tobytes()
        )
        capacity += token_shift
    if query_rows > 1:
        function = kernel(
            "prefill_turbo3_mma" + ("_m32" if tile_rows == 32 else "") + "_f32"
        )
        if tile_rows == 32:
            shared = 320 * dim + 14848
        else:
            shared = 224 * dim + 7936 if dim <= 256 else 160 * dim + 7424
        cuda.check(cuda.cuFuncSetAttribute(function, 8, shared), "opt-in shared memory")

        def optimized():
            cuda.launch(
                function,
                (heads, math.ceil(query_rows / tile_rows), 1),
                (256, 1, 1),
                args,
                shared,
            )

    else:
        chunk = 64
        chunks = math.ceil(length / chunk)
        acc = ptr(cuda.alloc(heads * chunks * dim * 4))
        meta = ptr(cuda.alloc(heads * chunks * 8))
        first = kernel("decode_turbo3_split_stage1_f32")
        merge = kernel("decode_turboquant_split_stage2_f32")
        first_args = (
            [acc, meta, query, key, value, table]
            + list(
                map(
                    u32,
                    [
                        length,
                        heads,
                        groups,
                        dim,
                        length - 1,
                        0,
                        window,
                        stride,
                        value_stride,
                        blocks,
                        page,
                        1,
                        value_format,
                        capacity,
                    ],
                )
            )
            + [ptr(0), u32(chunk), u32(chunks)]
        )
        merge_args = [
            out,
            acc,
            meta,
            u32(heads),
            u32(dim),
            u32(length),
            ptr(0),
            u32(chunk),
            u32(chunks),
        ]

        def optimized():
            cuda.launch(first, (heads, chunks, 1), (threads, 1, 1), first_args)
            cuda.launch(merge, (heads, 1, 1), (threads, 1, 1), merge_args)

    optimized()
    actual = read()
    if not all(map(math.isfinite, expected)) or not all(map(math.isfinite, actual)):
        raise AssertionError("unwritten or non-finite output")
    error = max(abs(x - y) for x, y in zip(expected, actual))
    print(
        f"{length=} {dim=} {value_format=} {query_rows=} {tile_rows=} {window=} {error=:.6g} "
        f"reference_us={cuda.time(4, reference):.1f} optimized_us={cuda.time(4, optimized):.1f}",
        flush=True,
    )
    if error > (0.003 if query_rows > 1 else 0.00002):
        raise AssertionError(error)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument(
        "--large-page",
        action="store_true",
        help="also exercise physical KV offsets above 4 GiB (requires about 10 GiB of GPU memory)",
    )
    opts = parser.parse_args()
    cases = [
        (97, 32, 1917, 0),
        (35, 16, 1917, 67),
        (1, 0, 1917, 0),
        (1, 0, 1917, 65),
        (17, 16, 131, 0, 512, 0),
        (1, 0, 131, 0, 128, 0),
        (33, 32, 79, 17, 128, 2),
        (1, 0, 129, 17, 64, 3),
    ]

    cuda = Cuda(require_sm89=False)
    try:
        module = cuda.load_module(opts.artifact)
        for case in cases:
            compare(cuda, module, *case)
            for pointer in reversed(cuda.allocations.copy()):
                cuda.free(pointer)
        if opts.large_page:
            compare(cuda, module, 1, 0, 65, 0, 64, 3, large_page=True)
    finally:
        cuda.close()
