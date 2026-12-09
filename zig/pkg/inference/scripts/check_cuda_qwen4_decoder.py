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

"""Check long-prompt CUDA routing, recurrence and attention against independent references."""

import argparse
import ctypes
import json
from contextlib import ExitStack

import numpy as np
from benchmark_cuda_gqa_decode_splitk_online_prototype import Cuda, ptr, u32
from qwen4.run import BUILD, ROOT


def check_attention(cuda, module, tiled, spec, rows):
    rng = np.random.default_rng(rows)
    heads, kv_heads, dim = 16, 2, 256
    q = rng.standard_normal((rows, heads, dim), dtype=np.float32)
    k, v = (
        rng.standard_normal((rows, kv_heads, dim)).astype("float16") for _ in range(2)
    )
    gate = rng.standard_normal((rows, heads, dim * 2), dtype=np.float32)
    guard = b"\xa5" * 256
    with ExitStack() as cleanup:

        def alloc(size):
            address = cuda.alloc(size)
            cleanup.callback(cuda.free, address)
            return address

        def upload(arr):
            address = alloc(arr.nbytes)
            cuda.upload(address, arr.tobytes())
            return address

        def launch(name, gx, gy, args, shared=0):
            cuda.launch(
                cuda.function(module, name), (gx, gy, 1), (256, 1, 1), args, shared
            )

        dq, dk, dv, dg = (upload(arr) for arr in (q, k, v, gate))
        out = alloc(q.nbytes + 2 * len(guard))
        cuda.upload(out, guard)
        cuda.upload(out + len(guard) + q.nbytes, guard)
        dst = out + len(guard)
        expanded_k, expanded_v = (alloc(2 * k.nbytes) for _ in range(2))
        launch(
            "repeat_kv_half", 4, rows, list(map(ptr, (dk, dv, expanded_k, expanded_v)))
        )
        cuda.launch(
            tiled,
            ((rows + 63) // 64, heads, 1),
            (spec["threads"], 1, 1),
            [
                *map(ptr, (dst, dq, expanded_k, expanded_v, 0)),
                *map(u32, (rows, heads, rows, 0, 0)),
                ptr(0),
                ptr(0),
            ],
            spec["shared"],
        )
        launch("attention_output_gate", heads, rows, [ptr(dst), ptr(dg)])
        cuda.synchronize()
        assert (
            cuda.download(out, len(guard))
            == cuda.download(dst + q.nbytes, len(guard))
            == guard
        )
        actual = np.frombuffer(cuda.download(dst, q.nbytes), dtype=np.float32).reshape(
            q.shape
        )
        pos = upload(np.array([rows - 1], dtype=np.int32))
        last_q = dq + (rows - 1) * heads * dim * 4
        last_g = dg + (rows - 1) * heads * dim * 8
        expected_bytes = heads * dim * 4
        scores, split, scalar = (
            alloc(size) for size in (heads * rows * 4, expected_bytes, expected_bytes)
        )
        launch(
            "decode_attention_scores",
            (rows + 7) // 8,
            heads,
            [*map(ptr, (last_q, dk, scores, pos)), u32(rows)],
        )
        launch(
            "decode_attention_values",
            heads,
            1,
            [*map(ptr, (scores, dv, last_g, split, pos)), u32(rows)],
            rows * 4,
        )
        launch(
            "attend",
            heads,
            1,
            list(map(ptr, (last_q, dk, dv, last_g, scalar, pos))),
            rows * 4,
        )
        cuda.synchronize()
        decode = cuda.download(split, expected_bytes)
        assert decode == cuda.download(scalar, expected_bytes)
        decode = np.frombuffer(decode, dtype=np.float32).reshape(heads, dim)
        for row in (0, 63, 64, 127, rows - 1):
            for head in range(heads):
                kv = head // (heads // kv_heads)
                logits = (
                    k[: row + 1, kv].astype("float64")
                    @ q[row, head].astype("float64")
                    / np.sqrt(dim)
                )
                weights = np.exp(logits - logits.max())
                ref = (weights / weights.sum()) @ v[: row + 1, kv].astype("float64")
                ref /= 1 + np.exp(-gate[row, head, dim:].astype("float64"))
                np.testing.assert_allclose(actual[row, head], ref, atol=1e-3, rtol=1e-3)
                if row == rows - 1:
                    np.testing.assert_allclose(decode[head], ref, atol=4e-6, rtol=4e-6)
    print(
        f"{rows} rows passed causal, grouped-head, gate, output guard and decode parity checks"
    )


def check_routing(cuda, module, rows):
    # One expert gets every token, one gets none, and the rest have ragged tails.
    token = np.arange(rows)[:, None]
    ids = np.concatenate(
        (np.zeros((rows, 1), dtype="int32"), 1 + (token * 11 + np.arange(7)) % 254),
        axis=1,
    ).astype("int32")
    guard = bytes([0xA5]) * 256
    with ExitStack() as cleanup:

        def buffer(n):
            address = cuda.alloc(n + len(guard))
            cleanup.callback(cuda.free, address)
            cuda.upload(address + n, guard)
            return address

        source = buffer(ids.nbytes)
        members = buffer(256 * rows * 4)
        counts = buffer(256 * 4)
        groups = buffer((1 + 256 + rows) * 4)
        cuda.upload(source, ids.tobytes())
        cuda.launch(
            cuda.function(module, "membership"),
            (256, 1, 1),
            (128, 1, 1),
            [ptr(source), ptr(members), ptr(counts), u32(rows)],
        )
        cuda.launch(
            cuda.function(module, "group_list"),
            (1, 1, 1),
            (256, 1, 1),
            [ptr(counts), ptr(groups)],
        )
        cuda.synchronize()
        counts_cpu = np.frombuffer(cuda.download(counts, 256 * 4), dtype="int32")
        actual = np.frombuffer(
            cuda.download(members, 256 * rows * 4), dtype="int32"
        ).reshape(256, rows)
        descriptors = np.frombuffer(
            cuda.download(groups, (1 + 256 + rows) * 4), dtype="int32"
        )
        expected_groups = []
        for expert, count in enumerate(counts_cpu):
            expected = np.flatnonzero(ids.ravel() == expert)
            assert count == len(expected)
            np.testing.assert_array_equal(np.sort(actual[expert, :count]), expected)
            expected_groups.extend(
                expert + (chunk << 8) for chunk in range((count + 7) // 8)
            )
        assert descriptors[0] == len(expected_groups)
        np.testing.assert_array_equal(
            descriptors[1 : 1 + len(expected_groups)], expected_groups
        )
        for address, size in [
            (members, 256 * rows * 4),
            (counts, 256 * 4),
            (groups, (1 + 256 + rows) * 4),
        ]:
            assert cuda.download(address + size, len(guard)) == guard


def check_recurrence(cuda, module, rows):
    rng = np.random.default_rng(rows)
    x = rng.standard_normal((rows, 8192), dtype=np.float32) * 0.07
    ba = rng.uniform(-3.0, 3.0, (rows, 64)).astype("float32")
    ba[::17, 32] = 21.0
    decay = -rng.uniform(0.05, 0.5, 32).astype("float32")
    bias = rng.uniform(-0.3, 0.3, 32).astype("float32")
    initial = rng.uniform(-0.1, 0.1, (32, 128, 128)).astype("float32")
    with ExitStack() as cleanup:

        def buffer(n):
            address = cuda.alloc(n)
            cleanup.callback(cuda.free, address)
            return address

        def upload(arr):
            address = buffer(arr.nbytes)
            cuda.upload(address, arr.tobytes())
            return address

        inputs = [ptr(upload(arr)) for arr in (x, ba, decay, bias)]
        state = buffer(initial.nbytes)
        out = buffer(rows * 4096 * 4)

        def evaluate(name, shared):
            cuda.upload(state, initial.tobytes())
            cuda.launch(
                cuda.function(module, name),
                (16, 32, 1),
                (256, 1, 1),
                [*inputs, ptr(state), ptr(out), u32(rows)],
                shared,
            )
            cuda.synchronize()
            return cuda.download(state, initial.nbytes), cuda.download(
                out, rows * 4096 * 4
            )

        final, outputs = evaluate("recur_prefill", rows * 8)
        assert (final, outputs) == evaluate("recur", 0)
        # Follow one value column over every timestep with independent FP64 gates and state.
        state_ref = initial[0, 0].astype("float64")
        output_ref = []
        for r in range(rows):
            alpha = float(ba[r, 32]) + float(bias[0])
            state_ref *= np.exp(
                float(decay[0]) * (alpha if alpha > 20 else np.logaddexp(0.0, alpha))
            )
            key = x[r, 2048:2176].astype("float64")
            delta = (x[r, 4096] - key @ state_ref) / (1.0 + np.exp(-float(ba[r, 0])))
            state_ref += key * delta
            output_ref.append((x[r, :128] @ state_ref) / np.sqrt(128.0))
        np.testing.assert_allclose(
            np.frombuffer(final, dtype="float32")[:128], state_ref, atol=2e-6, rtol=2e-6
        )
        np.testing.assert_allclose(
            np.frombuffer(outputs, dtype="float32")[::4096],
            output_ref,
            atol=2e-6,
            rtol=2e-6,
        )
    print(f"{rows} rows passed routed membership and recurrent state checks")


def check_experts(cuda, module, ggml, rows, bits, k):
    # Retain empty slots and an incomplete final group on the second expert.
    rng = np.random.default_rng(41 + bits + k)
    columns = 128
    separated = k == 512
    split = 1 if separated else 2
    width = {4: 144, 6: 210}[bits]
    tiles = {4: 2368, 6: 3392}[bits]
    raw = rng.integers(0, 256, (2, columns, k // 256, width), dtype=np.uint8)
    factor = 208 if bits == 6 else 0
    raw[..., factor : factor + 2] = [17, 36]  # finite FP16 block scale
    if bits == 4:
        raw[..., 2:4] = [119, 37]  # FP16 block minimum
    weights = np.empty((2, columns, k), dtype=np.float32)
    dequantize = getattr(ggml, f"dequantize_row_q{bits}_K")
    dequantize.argtypes = (ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int64)
    dequantize.restype = None
    dequantize(raw.ctypes.data, weights.ctypes.data, weights.size)
    x = rng.integers(-127, 128, (rows * (8 if separated else 1), k), dtype=np.int8)
    scales = rng.uniform(0.001, 0.025, (x.shape[0], k // 32)).astype(np.float32)
    sums = x.reshape(-1, k // 32, 32).sum(axis=2).astype(np.float32) * scales
    members = np.zeros((256, rows), dtype=np.int32)
    counts = np.zeros(256, dtype=np.int32)
    counts[:2] = [rows, 19]
    members[0] = np.arange(rows) * 8
    members[1, :19] = np.arange(19) * 24 + 1
    groups = [ex + (i << 8) for ex in range(2) for i in range((counts[ex] + 7) // 8)]
    descriptors = np.asarray([len(groups), *groups], dtype=np.int32)
    guard = bytes([0xA5]) * 256
    with ExitStack() as cleanup:

        def alloc(n):
            address = cuda.alloc(n)
            cleanup.callback(cuda.free, address)
            return address

        def upload(arr):
            address = alloc(arr.nbytes)
            cuda.upload(address, arr.tobytes())
            return address

        packed_bytes = 2 * (columns // 16) * (k // 256) * tiles
        packed = alloc(packed_bytes + len(guard))
        cuda.upload(packed + packed_bytes, guard)
        cuda.launch(
            cuda.function(module, f"pack{bits}"),
            (k // 256, columns // 16, 2),
            (256, 1, 1),
            [ptr(upload(raw)), ptr(packed), u32(k)],
        )
        output = np.full((rows * 8, columns), np.nan, dtype=np.float32)
        dest = upload(output)
        cuda.launch(
            cuda.function(module, f"grouped{bits}"),
            (columns // 16 // (8 // split), len(groups) + 1, 1),
            (256, 1, 1),
            [
                ptr(packed),
                *map(ptr, map(upload, (x, scales, sums))),
                ptr(dest),
                *map(ptr, map(upload, (members, counts, descriptors))),
                *map(u32, (k, columns, int(separated), split, rows)),
            ],
        )
        cuda.synchronize()
        assert cuda.download(packed + packed_bytes, len(guard)) == guard
        result = np.frombuffer(
            cuda.download(dest, output.nbytes), dtype=np.float32
        ).reshape(output.shape)
        written = np.zeros(rows * 8, dtype=bool)
        for ex in range(2):
            slots = members[ex, : counts[ex]]
            written[slots] = True
            inputs = slots if separated else slots // 8
            scaled = x[inputs].astype("float64") * np.repeat(scales[inputs], 32, axis=1)
            matrix = weights[ex].astype("float64")
            reference = scaled @ matrix.T
            absolute_sum = np.abs(scaled) @ np.abs(matrix).T
            assert np.all(
                np.abs(reference - result[slots]) <= 2e-6 * absolute_sum + 1e-6
            )
        assert np.isnan(result[~written]).all()
    print(
        f"{rows} rows passed GGML Q{bits}_K projection checks with inner dimension {k}"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--ggml-base",
        help="also verify the expert tiles using the pinned libggml-base.so.1 CPU dequantizers",
    )
    args = parser.parse_args()
    ops = ROOT / "zig/pkg/inference/src/ops/cuda"
    catalog = json.loads((ops / "generated/standalone_programs.json").read_text())
    spec = next(s for s in catalog if s["family"] == "paged_causal_prefill_f16")
    cuda = Cuda(require_sm89=False)
    try:
        module = cuda.load_module(BUILD / "primitives.cubin")
        tiled = cuda.function(cuda.load_module(ops / spec["file"]), spec["entry"])
        cuda.check(
            cuda.cuFuncSetAttribute(tiled, 8, spec["shared"]),
            "opt in to tiled shared memory",
        )
        for rows in (129, 1000, 2000, 2048):
            check_routing(cuda, module, rows)
            check_recurrence(cuda, module, rows)
            check_attention(cuda, module, tiled, spec, rows)
        if args.ggml_base:
            ggml = ctypes.CDLL(args.ggml_base)
            for rows in (1000, 2000):
                for bits in (4, 6):
                    for k in (512, 2048):
                        check_experts(cuda, module, ggml, rows, bits, k)
    finally:
        cuda.close()


if __name__ == "__main__":
    main()
