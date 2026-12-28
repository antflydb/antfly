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

"""Compare the serving NVFP4 tile packer and MMA against a CPU reference on GB10."""

import argparse
import ctypes
import json
from pathlib import Path
import sys

import torch
from safetensors import safe_open

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmark_cuda_gqa_decode_fused_prototype import Cuda

FP4 = torch.tensor([0, 0.5, 1, 1.5, 2, 3, 4, 6], dtype=torch.float32)
CUDA = Path(__file__).resolve().parents[2] / "src/ops/cuda"


def encode(x):
    # E2M1 rounds exact midpoints to the code with an even significand.
    boundaries = (FP4[:-1] + FP4[1:]) / 2
    code = torch.bucketize(x.abs().contiguous(), boundaries)
    for i in (1, 3, 5):
        code += x.abs() == boundaries[i]
    return code.byte() | (x.signbit().byte() << 3)


def decode(code):
    return FP4[(code & 7).long()] * torch.where(code & 8 != 0, -1, 1)


def weights(model, projection, k, n):
    if model is None:
        return (
            torch.randint(256, (2, n, k // 2), dtype=torch.uint8),
            torch.randint(32, 120, (2, n, k // 16), dtype=torch.uint8),
            torch.tensor([0.015625, 0.0234375]),
            torch.tensor([0.0008, 0.003]),
        )
    index = json.loads((model / "model.safetensors.index.json").read_text())[
        "weight_map"
    ]

    def read(e, suffix):
        name = (
            f"model.language_model.layers.0.mlp.experts.{e}.{projection}_proj.{suffix}"
        )
        with safe_open(model / index[name], framework="pt") as f:
            return f.get_tensor(name)

    return (
        torch.stack([read(e, "weight") for e in (0, 1)]),
        torch.stack([read(e, "weight_scale").view(torch.uint8) for e in (0, 1)]),
        torch.stack([read(e, "weight_scale_2") for e in (0, 1)]),
        torch.stack([read(e, "input_scale") for e in (0, 1)]),
    )


def check(cuda, module, model, projection, k, n, repeat):
    w, ws, global_w, global_x = weights(model, projection, k, n)
    copies = 18 if model is None else 2
    ids = torch.tensor([1, 0, 1, 1, 0, 0, 1, 0] * copies, dtype=torch.int32)
    if model is None:
        ids[-1] = 2  # A masked route is outside the two-expert bank.
    ids[1] = 1  # Uneven tails for the two experts.
    valid = ids < 2
    safe_ids = ids.clamp(max=1)
    routes = len(ids)
    x = torch.randn(routes // repeat, k).bfloat16()
    x[0, :16] = 0
    x[0, 16:32] = torch.tensor([6.0, 5.0, 3.5, 2.5, 1.75, 1.25, 0.75, 0.25] * 2)
    if model is None:
        x[-1, -16:] = 64  # Saturate the local E4M3 scale.

    def upload(t):
        data = t.contiguous().reshape(-1).view(torch.uint8).numpy().tobytes()
        ptr = cuda.alloc(len(data))
        cuda.upload(ptr, data)
        return ptr

    def run(name, grid, threads, addresses, integers):
        fn = cuda.function(module, name)
        args = [ctypes.c_uint64(ptr) for ptr in addresses] + [
            ctypes.c_uint32(v) for v in integers
        ]
        cuda.launch(fn, (*grid, 1), (threads, 1, 1), args)

    def read(ptr, numel, dtype):
        size = numel * torch.empty((), dtype=dtype).element_size()
        return torch.frombuffer(bytearray(cuda.download(ptr, size)), dtype=dtype)

    tw, ts = cuda.alloc(w.numel()), cuda.alloc(ws.numel())
    run(
        "antfly_pack_m16n8_routed_weights_sm120",
        (2 * n // 16, 1),
        256,
        [tw, ts, upload(w), upload(ws)],
        [k // 64, 4],
    )
    a, sf, outer = (
        cuda.alloc(routes * k // 2),
        cuda.alloc(routes * k // 16),
        cuda.alloc(routes * 4),
    )
    route_ptr = upload(ids)
    run(
        "antfly_quantize_bf16_routed_e2m1_e4m3_calibrated",
        ((k // 16 + 127) // 128, routes),
        128,
        [upload(x), route_ptr, upload(global_x), upload(global_w), a, sf, outer],
        [k, repeat, 2],
    )
    expanded = x.float().repeat_interleave(repeat, 0).reshape(routes, -1, 16)
    global_scales = torch.where(valid, global_x[safe_ids], 1)[:, None]
    scale = (
        (expanded.abs().amax(-1) / (6 * global_scales))
        .clamp(max=448)
        .to(torch.float8_e4m3fn)
    )
    torch.testing.assert_close(
        read(sf, routes * k // 16, torch.uint8).reshape_as(scale),
        scale.view(torch.uint8),
    )
    factor = scale.float() * global_scales
    normalized = expanded * torch.where(factor > 0, factor.reciprocal(), 0)[:, :, None]
    codes = encode(normalized)
    packed = codes[..., ::2] | (codes[..., 1::2] << 4)
    torch.testing.assert_close(
        read(a, packed.numel(), torch.uint8).reshape_as(packed), packed
    )
    expected_outer = torch.where(valid, global_w[safe_ids] * global_x[safe_ids], 0)
    torch.testing.assert_close(
        read(outer, routes, torch.float32), expected_outer, rtol=0, atol=0
    )

    dst = cuda.alloc(routes * n * 2)
    run(
        "antfly_routed_e2m1_e4m3_m16n8k64_bf16_sm120",
        (n // 16, routes),
        128,
        [dst, a, sf, tw, ts, route_ptr, outer],
        [k, n, 2],
    )
    # Compare grouped MMA with the original four-way split-K path, including
    # the invalid-expert bucket, multiple tiles for one expert and tail slots.
    expected_bits = read(dst, routes * n, torch.int16)
    for width, columns, schedule in (
        (8, 16, "routes8_m16n8k64"),
        (64, 32, "routes64_cols32_k64"),
    ):
        capacity = min(routes, 2 + routes // width + 1)  # Include the masked bucket.
        groups, count = cuda.alloc(capacity * (1 + width) * 4), cuda.alloc(4)
        prefixes, cursors = cuda.alloc(3 * 4), cuda.alloc(3 * 4)
        run(
            f"antfly_group_routed_rows{width}_count",
            (1, 1),
            256,
            [groups, count, prefixes, cursors, route_ptr],
            [routes, 2],
        )
        run(
            f"antfly_group_routed_rows{width}_scatter",
            ((routes + 255) // 256, 1),
            256,
            [groups, prefixes, cursors, route_ptr],
            [routes, 2],
        )
        group_count = read(count, 1, torch.int32).item()
        assert group_count == sum(
            (int((ids == e).sum()) + width - 1) // width for e in range(3)
        )
        grouped = upload(~expected_bits)  # An unwritten row must fail the comparison.
        fn = cuda.function(module, f"antfly_routed_e2m1_e4m3_{schedule}_bf16_sm120")
        ptrs = [grouped, a, sf, tw, ts, groups, outer]
        args = [ctypes.c_uint64(ptr) for ptr in ptrs] + [
            ctypes.c_uint32(k),
            ctypes.c_uint32(n),
            ctypes.c_uint32(2),
            ctypes.c_uint64(count),
        ]
        cuda.launch(fn, (n // columns, capacity, 1), (128, 1, 1), args)
        assert torch.equal(read(grouped, routes * n, torch.int16), expected_bits), (
            schedule
        )
    wc = torch.stack((w & 15, w >> 4), dim=-1).reshape(2, n, k // 16, 16)
    decoded_w = (
        decode(wc) * ws.view(torch.float8_e4m3fn).float().unsqueeze(-1)
    ).reshape(2, n, k)
    decoded_a = (decode(codes) * scale.float().unsqueeze(-1)).reshape(routes, k)
    oracle = torch.stack(
        [decoded_w[e].double() @ decoded_a[r].double() for r, e in enumerate(safe_ids)]
    )
    oracle = oracle * expected_outer[:, None]
    actual = read(dst, routes * n, torch.bfloat16).reshape(routes, n).float()
    # FP32 partial reductions can cross a BF16 midpoint. Bound each element by
    # one BF16 ULP plus the cancellation error of its unrounded dot product.
    expected = oracle.float().bfloat16().float()
    tolerance = expected.abs() / 128 + 2e-6 * oracle.abs().amax().item()
    error = (actual - expected).abs()
    if not torch.all(error <= tolerance):
        raise AssertionError(
            f"{projection}: {int((error > tolerance).sum())} incorrect elements"
        )
    if repeat > 1:
        # A common input scale permits packing once for both banks. Keep
        # weights and output scales distinct to catch swapped projections.
        up, us = cuda.alloc(w.numel()), cuda.alloc(ws.numel())
        run("antfly_pack_m16n8_routed_weights_sm120", (2 * n // 16, 1), 256,
            [up, us, upload(w.flip(0)), upload(ws.flip(0))], [k // 64, 4])
        common = global_x[0].expand_as(global_x)
        uniform = int(common[0].view(torch.int32))
        xptr = upload(x)
        gains = [upload(global_w), upload(global_w.flip(0) * .875)]
        expected_pair = []
        for tile, scales, gain in ((tw, ts, gains[0]), (up, us, gains[1])):
            run("antfly_quantize_bf16_routed_e2m1_e4m3_calibrated", ((k // 16 + 127) // 128, routes), 128,
                [xptr, route_ptr, upload(common), gain, a, sf, outer], [k, repeat, 2])
            run("antfly_routed_e2m1_e4m3_m16n8k64_bf16_sm120", (n // 16, routes), 128,
                [dst, a, sf, tile, scales, route_ptr, outer], [k, n, 2])
            expected_pair.append(read(dst, routes * n, torch.int16))
        run("antfly_quantize_bf16_e2m1_e4m3_uniform", ((k // 16 + 127) // 128, routes // repeat), 128,
            [xptr, a, sf], [k, uniform])
        outputs = [upload(~bits) for bits in expected_pair]
        args = [ctypes.c_uint64(v) for v in [*outputs, a, sf, tw, ts, up, us, route_ptr, *gains]]
        args += [ctypes.c_uint32(v) for v in [k, n, 2, repeat, uniform]]
        fn = cuda.function(module, "antfly_routed_e2m1_e4m3_pair_m16n8k64_bf16_sm120")
        cuda.launch(fn, (n // 16, routes, 2), (128, 1, 1), args)
        for address, bits in zip(outputs, expected_pair):
            assert torch.equal(read(address, routes * n, torch.int16), bits), projection
    return dict(
        projection=projection,
        rows=routes,
        elements=actual.numel(),
        exact_bf16=int((actual == expected).sum()),
        max_abs=error.max().item(),
    )


def check_packed_head(cuda):
    """Check every supported decode batch against the scalar FP32 dot order."""
    module = cuda.load_module(CUDA / "dense_bf16_matvec.ptx")
    scalar = cuda.load_module(CUDA / "hybrid_decode_sm121a.cubin")
    k, n = 2048, 129
    weights = (torch.randn(n, k) * 0.01).bfloat16()
    weights[::4, 0] = 256  # Include raw spill packets among compact tiles.
    weights[1::4, :256] = torch.linspace(32, 64, 256).bfloat16()
    inputs = torch.randn(4, k)

    def upload(tensor):
        data = tensor.contiguous().view(torch.uint8).numpy().tobytes()
        pointer = cuda.alloc(len(data))
        cuda.upload(pointer, data)
        return pointer

    def run(image, name, blocks, args):
        cuda.launch(cuda.function(image, name), (blocks, 1, 1), (256, 1, 1), args)

    ptr, size = ctypes.c_uint64, ctypes.c_uint32
    raw, x = upload(weights), upload(inputs)
    count = upload(torch.zeros(1, dtype=torch.int32))
    tiles = n * k // 256
    blocks = (tiles + 7) // 8
    run(
        module,
        "antfly_count_adaptive_bf16_spill_tiles",
        blocks,
        [ptr(raw), size(tiles), ptr(count)],
    )
    spills = int.from_bytes(cuda.download(count, 4), "little")
    assert 0 < spills < tiles
    planes = [
        cuda.alloc(length) for length in (n * k, n * k // 2, tiles * 4, spills * 512)
    ]
    cuda.upload(count, bytes(4))
    run(
        module,
        "antfly_pack_adaptive_bf16_tiles",
        blocks,
        [
            ptr(raw),
            (ptr * 4)(*planes),
            size(tiles),
            ptr(count),
            size(spills),
            size(k // 8),
            size(32),
        ],
    )
    descriptors = torch.frombuffer(
        bytearray(cuda.download(planes[2], tiles * 4)), dtype=torch.int32
    )
    assert (
        (descriptors < 0).any() and (descriptors == 0).any() and (descriptors > 0).any()
    )
    restored = cuda.alloc(n * k * 2)
    vectors = n * k // 8
    run(
        module,
        "antfly_unpack_bf16_exponent_tiles",
        (vectors + 255) // 256,
        [*map(ptr, planes), ptr(restored), size(vectors)],
    )
    assert (
        cuda.download(restored, n * k * 2)
        == weights.view(torch.uint8).numpy().tobytes()
    )
    reference, output = cuda.alloc(4 * n * 4), cuda.alloc(4 * n * 4)
    for row in range(4):
        run(
            scalar,
            "dense_vector",
            n,
            [
                ptr(raw),
                ptr(x + row * k * 4),
                ptr(reference + row * n * 4),
                size(k),
                size(n),
                size(k),
                size(1),
            ],
        )
    expected = cuda.download(reference, 4 * n * 4)
    for rows in range(1, 5):
        run(
            module,
            "antfly_dense_packed_bf16_f32_rows_2048",
            n,
            [*map(ptr, planes), ptr(x), ptr(output), size(n), size(rows)],
        )
        assert cuda.download(output, rows * n * 4) == expected[: rows * n * 4]
    print(
        json.dumps(dict(packed_head_rows=[1, 2, 3, 4], channels=n, spill_tiles=spills)),
        flush=True,
    )


def check_decode_projections(cuda):
    """Validate generated weight layouts and every temporal window against CPU math."""
    module = cuda.load_module(CUDA / "dense_bf16_matvec.ptx")
    ptr, size = ctypes.c_uint64, ctypes.c_uint32

    def upload(tensor):
        data = tensor.contiguous().view(torch.uint8).numpy().tobytes()
        addr = cuda.alloc(len(data))
        cuda.upload(addr, data)
        return addr

    def read(addr, count):
        return torch.frombuffer(bytearray(cuda.download(addr, count * 4)), dtype=torch.float32)

    def launch(name, x, args, y=1):
        cuda.launch(cuda.function(module, "antfly_" + name), (x, y, 1), (128, 1, 1), args)

    for k, n, lanes in [(256, 132, 8), (2048, 129, 32), (4096, 65, 32), (8192, 260, 32)]:
        blocks = k // 32
        weights = (torch.randn(n, blocks, 32) / 64).bfloat16()
        weights[0, 0] = 0
        scale = (weights.float().abs().amax(-1) / 127).half().float()
        codes = (weights.float() / scale.unsqueeze(-1)).nan_to_num().round().clamp(-127, 127).to(torch.int8)
        x = torch.randint(-127, 128, (4, blocks, 32), dtype=torch.int8)
        sx = torch.rand(4, blocks) / 64
        # The CUDA reduction order differs. Form the integer products
        # independently, then accumulate the scaled block products in FP64.
        expected = ((codes.double()[None] * x[:, None]).sum(-1) *
                    (scale * sx[:, None]).double()).sum(-1).float()
        packed = cuda.alloc(n * blocks * 34)
        planes = (ptr * 3)(packed, packed + k * n // 2, packed + k * n)
        invalid = upload(torch.zeros(1, dtype=torch.int32))
        grid = (blocks * n + 127) // 128
        launch("pack_interleaved_q8_block_matvec_tiles", grid, [
            ptr(upload(weights)), planes, size(n), size(k), size(lanes), ptr(invalid)])
        assert cuda.download(invalid, 4) == bytes(4)
        restored = cuda.alloc(n * k * 2)
        launch("restore_q8_block_tiles_bf16", grid, [
            planes, ptr(restored), size(0), size(n), size(k), size(lanes)])
        decoded = (codes * scale.unsqueeze(-1)).bfloat16()
        assert cuda.download(restored, n * k * 2) == decoded.view(torch.uint8).numpy().tobytes()
        inputs, scales, out = upload(x), upload(sx), cuda.alloc(4 * n * 4)

        def dot(rows, first):
            launch("interleaved_q8_blocks_dp4a_rows_f32", (n * lanes + 127) // 128, [
                planes, ptr(inputs + k * first), ptr(scales + blocks * first * 4),
                ptr(out), size(n), size(blocks), size(rows)])
            return read(out, rows * n).reshape(rows, n)

        single = torch.cat([dot(1, i) for i in range(4)])
        torch.testing.assert_close(single, expected, atol=2e-6, rtol=2e-6)
        for rows in range(2, 5):
            assert torch.equal(dot(rows, 0), single[:rows])

    ids = torch.tensor([2, 0, 1, 2, 2, 1, 0, 0], dtype=torch.int32)
    for k, n, repeat in ((2048, 512, 8), (512, 2048, 1)):
        parts = 2 if repeat == 8 else 1
        weights = (torch.randn(3, parts, n, k) / 64).bfloat16()
        x = torch.randn(8 // repeat, k).bfloat16()
        w, inputs, out = upload(weights), upload(x), cuda.alloc(8 * n * 4)
        for part in range(parts):
            launch("indexed_bf16_matvec_f32", n // 4, [
                ptr(w + part * n * k * 2), ptr(inputs), ptr(upload(ids)), ptr(out),
                size(n), size(k), size(parts * n), size(repeat), size(3)], y=8)
            expected = (weights[ids.long(), part].double() *
                        x.repeat_interleave(repeat, dim=0)[:, None]).sum(-1)
            torch.testing.assert_close(read(out, 8 * n).reshape(8, n), expected.float(),
                                       atol=2e-6, rtol=2e-6)
    print("Q8 dot, restoration, and indexed BF16 experts matched CPU references.", flush=True)


def check_shared_expert(cuda):
    """Each batched FP32 dot must equal the real serial cuBLAS GEMV."""
    lib = ctypes.CDLL("libcublas.so.13")
    pointer, integer = ctypes.c_void_p, ctypes.c_int
    lib.cublasGemmEx.argtypes = [
        pointer,
        integer,
        integer,
        integer,
        integer,
        integer,
        pointer,
        pointer,
        integer,
        integer,
        pointer,
        integer,
        integer,
        pointer,
        pointer,
        integer,
        integer,
        integer,
        integer,
    ]
    handle = pointer()
    assert lib.cublasCreate_v2(ctypes.byref(handle)) == 0
    try:
        workspace_size = 32 << 20
        assert (
            lib.cublasSetWorkspace_v2(
                handle,
                pointer(cuda.alloc(workspace_size)),
                ctypes.c_size_t(workspace_size),
            )
            == 0
        )
        mod = cuda.load_module(CUDA / "dense_bf16_matvec.ptx")
        op = cuda.function(mod, "antfly_dense_bf16_shared_expert_f32")
        alpha, beta = ctypes.c_float(1), ctypes.c_float(0)
        for k, n in ((2048, 512), (512, 2048)):
            w, x = cuda.alloc(n * k * 2), cuda.alloc(4 * k * 2)
            for addr, shape in ((w, (n, k)), (x, (4, k))):
                cuda.upload(
                    addr,
                    torch.randn(*shape).bfloat16().view(torch.uint8).numpy().tobytes(),
                )
            ref, out = cuda.alloc(4 * n * 4), cuda.alloc(4 * n * 4)
            for row in range(4):
                assert (
                    lib.cublasGemmEx(
                        handle,
                        1,
                        0,
                        n,
                        1,
                        k,
                        ctypes.byref(alpha),
                        w,
                        14,
                        k,
                        x + row * k * 2,
                        14,
                        k,
                        ctypes.byref(beta),
                        ref + row * n * 4,
                        0,
                        n,
                        68,
                        -1,
                    )
                    == 0
                )
            expected = cuda.download(ref, 4 * n * 4)
            for rows in (2, 3, 4):
                args = [ctypes.c_uint64(addr) for addr in (w, x, out)]
                args.extend(ctypes.c_uint32(v) for v in (n, k, rows))
                cuda.launch(op, (n // 4, 1, 1), (128, 1, 1), args)
                assert cuda.download(out, rows * n * 4) == expected[: rows * n * 4]
        print(
            "Batched shared experts matched serial cuBLAS at both widths for two, three and four rows.",
            flush=True,
        )
    finally:
        lib.cublasDestroy_v2(handle)


def check_mapped_lookup(cuda, model):
    """Read real checkpoint pages via CUDA after closing all file descriptors."""
    import mmap
    from contextlib import ExitStack
    import numpy as np

    for attr in (41, 88, 100):  # UVA, pageable access, host page tables
        value = ctypes.c_int()
        cuda.check(cuda.cuDeviceGetAttribute(ctypes.byref(value), attr, cuda.device), "cuDeviceGetAttribute")
        if not value.value or sys.platform != "linux":
            print("Skipping mapped E4M3 check on this device.", flush=True)
            return

    def upload(t):
        data = t.contiguous().view(torch.uint8).numpy().tobytes()
        addr = cuda.alloc(len(data))
        cuda.upload(addr, data)
        return ctypes.c_uint64(addr)

    module = cuda.load_module(CUDA / "hybrid_decode_sm121a.cubin")
    fn = cuda.function(module, "ngram_lookup_sharded_e4m3")
    rows = 1250028
    index = json.loads((model / "model.safetensors.index.json").read_text())["weight_map"]
    headers, pointers, banks = {}, [], []
    with ExitStack() as stack:
        for shard in range(128):
            key = f"model.language_model.layers.1.ple.ple_embedding.ngram_embedding.shard_{shard}.weight"
            path = model / index[key]
            with path.open("rb") as f:
                if path not in headers:
                    count = int.from_bytes(f.read(8), "little")
                    headers[path] = (8 + count, json.loads(f.read(count)))
                start, metadata = headers[path]
                lo, hi = metadata[key]["data_offsets"]
                assert hi - lo == rows * 128 and start + hi <= path.stat().st_size
                base = (start + lo) // mmap.PAGESIZE * mmap.PAGESIZE
                region = stack.enter_context(mmap.mmap(f.fileno(), start + hi - base,
                    flags=mmap.MAP_SHARED, prot=mmap.PROT_READ, offset=base))
            offset = start + lo - base
            pointers.append(np.frombuffer(region, dtype=np.uint8, offset=offset).ctypes.data)
            banks.append((region, offset))
        directory = upload(torch.tensor(pointers, dtype=torch.int64))
        zero = upload(torch.zeros(1, dtype=torch.int32))
        scale = upload(torch.tensor([.125]))
        output = cuda.alloc(2048 * 4)
        for first in range(0, len(banks), 8):
            offsets = [i * rows + row for i in range(first, first + 8) for row in (0, rows - 1)]
            config = upload(torch.tensor([1, 3, 7] + offsets + [1] * 16, dtype=torch.int64))
            cuda.launch(fn, (16, 1, 1), (128, 1, 1), [directory, zero, zero, config,
                        ctypes.c_uint64(output), scale, ctypes.c_uint32(rows)])
            actual = cuda.download(output, 2048 * 4)
            reference = bytearray()
            for index_row in offsets:
                shard, row = divmod(index_row, rows)
                region, offset = banks[shard]
                at = offset + row * 128
                reference.extend(region[at:at + 128])
            expected = torch.frombuffer(reference, dtype=torch.float8_e4m3fn).float() * .125
            assert actual == expected.numpy().tobytes(), first
    print("Verified both boundaries of all 128 read-only E4M3 checkpoint mappings.", flush=True)


def check_verification(cuda, reference=None):
    """Compare multi-position previews to ordinary causal execution, including wraps."""
    module = cuda.load_module(CUDA / "hybrid_decode_sm121a.cubin")
    single = cuda.load_module(reference) if reference else module
    ptr, size = ctypes.c_uint64, ctypes.c_uint32

    def raw(t):
        return t.contiguous().view(torch.uint8).numpy().tobytes()

    def upload(t):
        data = raw(t)
        addr = cuda.alloc(len(data))
        cuda.upload(addr, data)
        return addr

    def run(image, op, grid, args, shared=0):
        cuda.launch(cuda.function(image, op), grid, (256, 1, 1), args, shared)

    def position(i):
        return ptr(upload(torch.tensor([i], dtype=torch.int32)))

    # Cross shard boundaries, including the last row of the final bank.
    shard_rows = 7
    table = torch.arange(128 * shard_rows * 128).remainder(126).byte()
    # Match the eight-byte alignment of some checkpoint tensors.
    chunks = [upload(torch.cat((torch.zeros(8, dtype=torch.uint8), t))) + 8
              for t in table.chunk(128)]
    directory = upload(torch.tensor(chunks, dtype=torch.int64))
    offsets = [0, 6, 7, 8, 895, 894, 889, 888] * 2
    config = upload(torch.tensor([1, 3, 7] + offsets + [1] * 16, dtype=torch.int64))
    ids = upload(torch.tensor([23, 248044, 9], dtype=torch.int32))
    scale = upload(torch.tensor([.125]))
    expected, result = [cuda.alloc(3 * 2048 * 4) for _ in range(2)]
    inputs = [ptr(ids), position(0), ptr(config)]
    cuda.launch(cuda.function(single, "ple_lookup_e4m3"), (16, 3, 1), (128, 1, 1),
                [ptr(upload(table)), *inputs, ptr(expected), ptr(scale)])
    cuda.launch(cuda.function(module, "ngram_lookup_sharded_e4m3"), (16, 3, 1), (128, 1, 1),
                [ptr(directory), *inputs, ptr(result), ptr(scale), size(shard_rows)])
    assert cuda.download(expected, 3 * 2048 * 4) == cuda.download(result, 3 * 2048 * 4)

    for stride in [256, 260]:
        for rows in range(1, 5):
            values = torch.randn(rows, stride)
            values[0, :32] = 0
            values[:, 256:] *= 1e5
            before, fused = upload(values), upload(values)
            count = rows * 256
            a, b, sa, sb, sums = [cuda.alloc(n) for n in [count, count, count // 8, count // 8, count // 8]]
            grid = ((stride + 255) // 256, rows, 1)
            run(single, "lowact", grid, [ptr(before), size(stride)])
            for row in range(rows):
                run(single, "quant", (1, 1, 1), [ptr(before + row * stride * 4), ptr(a + row * 256),
                    ptr(sa + row * 32), ptr(sums + row * 32), size(256)])
            run(module, "lowact_pack_q8", grid, [ptr(fused), size(stride), ptr(b), ptr(sb)])
            for x, y, length in [(before, fused, values.numel() * 4), (a, b, count), (sa, sb, count // 8)]:
                assert cuda.download(x, length) == cuda.download(y, length), (stride, rows)
    print("Sharded E4M3 lookup and fused activation Q8 packing matched byte for byte.", flush=True)

    for rows, start in [(2, 0), (3, 9), (4, 31)]:
        pos = position(start)
        for dilated in (False, True):
            history = torch.randn(10 if dilated else 4, 8192)
            h = upload(history)
            saved = upload(history)
            output = torch.randn(rows, 8192)
            a, b = upload(output), upload(output)
            if dilated:
                w = upload(torch.randn(8192, 4).bfloat16())
                x, g = [ptr(upload(torch.randn(rows, 8192))) for _ in range(2)]

                def args(dst, ring):
                    return [ptr(dst), g, x, ptr(w), ptr(ring), pos, size(rows)]

                run(module, "dilated_conv_preview", (32, 1, 1), args(a, h))
                run(single, "ple_conv", (32, 1, 1), args(b, saved))
            else:
                w = upload(torch.randn(8192, 4))
                x = ptr(upload(torch.randn(rows, 12288)))

                def args(dst, ring):
                    return [x, ptr(w), ptr(ring), ptr(dst), pos, size(rows)]

                run(module, "depthwise4_silu_preview", (32, rows, 1), args(a, h))
                run(single, "conv", (32, max(1, rows - 2), 1), args(b, saved))
            assert cuda.download(h, len(raw(history))) == raw(history)
            assert cuda.download(a, len(raw(output))) == cuda.download(b, len(raw(output)))

        state = torch.randn(32, 128, 128)
        h = upload(state)
        args = [ptr(upload(t)) for t in (torch.randn(rows, 8192), torch.randn(rows, 64),
                                         -torch.rand(32), torch.randn(32))]
        length = rows * 4096 * 4
        a, b = cuda.alloc(length), cuda.alloc(length)
        run(module, "gated_delta_recurrent_preview", (16, 32, 1), args + [ptr(h), ptr(a), size(rows)])
        assert cuda.download(h, len(raw(state))) == raw(state)
        run(single, "recur", (16, 32, 1), args + [ptr(h), ptr(b), size(rows)])
        assert cuda.download(a, length) == cuda.download(b, length)

    for capacity, rows in [(513, 2), (1024, 3), (2048, 4)]:
        start = capacity - rows
        q = upload(torch.randn(rows, 4096))
        gate = upload(torch.randn(rows, 8192))
        k, v = [ptr(upload(torch.randn(capacity, 512).half())) for _ in range(2)]
        scores = ptr(cuda.alloc(rows * capacity * 16 * 4))
        a, b = cuda.alloc(rows * 16384), cuda.alloc(rows * 16384)

        def attention(image, row, count, dst):
            pos = position(start + row)
            suffix = [pos, size(capacity)]
            run(image, "decode_attention_scores", ((capacity + 7) // 8, 16, count),
                [ptr(q + row * 16384), k, scores] + suffix)
            run(image, "decode_attention_values", (16, count, 1),
                [scores, v, ptr(gate + row * 32768), ptr(dst + row * 16384)] + suffix, capacity * 4)

        attention(module, 0, rows, a)
        for row in range(rows):
            attention(single, row, 1, b)
        assert cuda.download(a, rows * 16384) == cuda.download(b, rows * 16384)

    confidence, more = ptr(cuda.alloc(4)), cuda.alloc(4)
    for first, expected in [(True, 1), (False, 0), (True, 1)]:
        # Two equal winners give probability 1/2, then cumulative 1/4.
        logits = torch.full((65536,), -1000.)
        logits[13] = logits[40000] = 0
        run(module, "greedy_chain_continue_f32", (1, 1, 1),
            [ptr(upload(logits)), size(logits.numel()), position(13), position(0),
             confidence, ptr(more), ctypes.c_float(0.35), size(first)])
        assert int.from_bytes(cuda.download(more, 4), "little") == expected
    print("Verified untouched rings and recurrence, causal scores and draft confidence.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--model", type=Path, help="Original RadixArk sharded model directory"
    )
    parser.add_argument("--reference-cubin", type=Path, help="Frozen single-step hybrid decode artifact")
    args = parser.parse_args()
    torch.set_num_threads(4)
    torch.manual_seed(42)
    cuda = Cuda(required_capability="12.1")
    try:
        check_packed_head(cuda)
        check_shared_expert(cuda)
        check_decode_projections(cuda)
        check_verification(cuda, args.reference_cubin)
        if args.model:
            check_mapped_lookup(cuda, args.model)
        module = cuda.load_module(CUDA / "routed_block_scaled_matvec_sm120.ptx")
        for proj, k, n, repeat in (
            ("gate", 2048, 512, 8),
            ("up", 2048, 512, 8),
            ("down", 512, 2048, 1),
        ):
            print(
                json.dumps(check(cuda, module, args.model, proj, k, n, repeat)),
                flush=True,
            )
    finally:
        cuda.close()


if __name__ == "__main__":
    main()
