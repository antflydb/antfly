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
from pathlib import Path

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


def check_shared_output_projection(
    cuda, module, channels=257, width=2048, bits=6, reference_module=None
):
    """Compare every logit with separate requests, including ragged grids."""
    rng = np.random.default_rng(147)
    lanes = 4
    codes_per_block = 192 if bits == 6 else 128
    blocks = channels * width // 256
    # Flat block formats have separate code, FP16 factor and subscale planes.
    packed = rng.bytes(blocks * codes_per_block)
    factors = rng.uniform(0.001, 0.04, blocks).astype("f2").view("u2").astype("u4")
    if bits == 4:
        minima = rng.uniform(0.001, 0.04, blocks).astype("f2").view("u2").astype("u4")
        factors |= minima << 16
    subscales = rng.bytes(blocks * 16)
    weights = packed + factors.tobytes() + subscales
    vectors = rng.integers(-127, 128, (lanes, width), dtype="i1")
    scales = rng.uniform(0.001, 0.02, (lanes, width // 32)).astype("f4")
    guard = bytes([0xA5]) * 256
    with ExitStack() as cleanup:

        def upload(data):
            address = cuda.alloc(len(data))
            cleanup.callback(cuda.free, address)
            cuda.upload(address, data)
            return address

        w, x, d = (
            upload(data) for data in (weights, vectors.tobytes(), scales.tobytes())
        )
        sums = vectors.reshape(lanes, -1, 32).sum(axis=2).astype("f4") * scales
        total = upload(sums.tobytes())
        row_bytes = channels * 4
        guarded_size = lanes * row_bytes + len(guard) * 2
        sentinel = bytes([0xA5]) * guarded_size
        output = upload(sentinel)
        dst = output + len(guard)
        kernels = [(cuda.function(module, f"q{bits}k_q8_shared_rows"), False)]
        if bits == 6 and width == 2048:
            # Existing standalone callers can launch the compact head through flat6.
            kernels.append((cuda.function(module, "flat6"), True))
        scalar = cuda.function(reference_module or module, f"flat{bits}")

        def project(fn, rows, input_row, dest, legacy=True, threads=256):
            per_block = 1 if legacy else threads // 128
            tiles = (channels + per_block - 1) // per_block
            cuda.launch(
                fn,
                ((tiles + rows - 1) // rows, rows, 1),
                (threads, 1, 1),
                [
                    *map(
                        ptr,
                        (
                            w,
                            x + input_row * width,
                            d + input_row * width // 8,
                            total + input_row * width // 8,
                            dest,
                            0,
                        ),
                    ),
                    *map(u32, (width, channels, 1, 0, blocks, 3)),
                ],
            )

        for lane in range(lanes):
            project(scalar, 1, lane, dst + lane * row_bytes)
        reference = cuda.download(dst, lanes * row_bytes)
        # Decode the packed GGML weights independently in column order and
        # check a spread of channels against a double-precision dot product.
        sample = np.array([0, channels // 2, channels - 1])
        selected = sample[:, None] * (width // 256) + np.arange(width // 256)
        codes = np.frombuffer(packed, "u1").reshape(blocks, codes_per_block)[selected]
        index = np.arange(256)
        group, column = index // 32, index % 32
        factor = factors[selected].astype("u2").view("f2").astype("f8")[..., None]
        if bits == 6:
            low = codes[..., (group // 4) * 64 + (group % 2) * 32 + column]
            high = codes[..., 128 + (group // 4) * 32 + column]
            quant = ((low >> (4 * ((group % 4) // 2))) & 15) | (
                ((high >> (2 * (group % 4))) & 3) << 4
            )
            sub = np.frombuffer(subscales, "i1").reshape(blocks, 16)[selected][
                ..., index // 16
            ]
            decoded = (quant.astype("f8") - 32) * sub * factor
        else:
            quant = (codes[..., (group // 2) * 32 + column] >> (4 * (group % 2))) & 15
            sub = np.frombuffer(subscales, "u1").reshape(blocks, 16)[selected]
            minimum = (
                (factors[selected] >> 16)
                .astype("u2")
                .view("f2")
                .astype("f8")[..., None]
            )
            decoded = (
                quant.astype("f8") * factor * sub[..., group * 2]
                - minimum * sub[..., group * 2 + 1]
            )
        matrix = decoded.reshape(len(sample), width)
        activations = vectors.astype("f8") * np.repeat(scales, 32, axis=1)
        actual = np.frombuffer(reference, "f4").reshape(lanes, channels)[:, sample]
        expected = activations @ matrix.T
        assert np.all(
            np.abs(actual - expected)
            <= 2e-6 * (np.abs(activations) @ np.abs(matrix).T) + 1e-6
        )

        for kernel, legacy in kernels:
            for threads in (256,) if legacy else (128, 256):
                for rows in (2, 3, 4):
                    cuda.upload(output, sentinel)
                    project(kernel, rows, 0, dst, legacy, threads)
                    size = rows * row_bytes
                    assert (
                        cuda.download(output, guarded_size)
                        == guard + reference[:size] + sentinel[len(guard) + size :]
                    )


def check_shared_bf16_projection(cuda, module, reference_module=None):
    rng = np.random.default_rng(457)
    for width, pitch, channels in (
        (8192, 8192, 260),
        (4096, 4096, 203),
        (2048, 2048, 64),
        (256, 260, 259),
    ):
        with ExitStack() as cleanup:

            def upload(data):
                address = cuda.alloc(len(data))
                cleanup.callback(cuda.free, address)
                cuda.upload(address, data)
                return address

            wide = width >= 2048
            tiles = channels if wide else (channels + 7) // 8
            bits = (
                rng.normal(size=(channels, width)).astype("f4").view("u4") >> 16
            ).astype("u2")
            inputs = rng.normal(size=(4, pitch)).astype("f4")
            w, x = (upload(a.tobytes()) for a in (bits, inputs))
            guard = bytes([0xA5]) * 256
            sentinel = guard + bytes([0xA5]) * (channels * 4 * 4) + guard
            out = upload(sentinel)
            for rows in (1, 2, 3, 4):
                cuda.upload(out, sentinel)
                for row in range(4 if rows == 1 else 1):
                    cuda.launch(
                        cuda.function(
                            (reference_module or module) if rows == 1 else module,
                            "dense_vector" if rows == 1 else "bf16_f32_shared_rows",
                        ),
                        ((tiles + rows - 1) // rows, rows, 1),
                        (256, 1, 1),
                        [
                            *map(
                                ptr,
                                (
                                    w,
                                    x + row * pitch * 4,
                                    out + len(guard) + row * channels * 4,
                                ),
                            ),
                            *map(u32, (width, channels, pitch, int(wide))),
                        ],
                    )
                actual = cuda.download(out, len(sentinel))
                if rows == 1:
                    reference = actual
                    matrix = (bits.astype("u4") << 16).view("f4").astype("f8")
                    observed = np.frombuffer(
                        actual[len(guard) : -len(guard)], "f4"
                    ).reshape(4, channels)
                    vector = inputs[:, :width].astype("f8")
                    expected = vector @ matrix.T
                    assert np.all(
                        np.abs(observed - expected)
                        <= 2e-6 * (np.abs(vector) @ np.abs(matrix).T) + 1e-6
                    )
                else:
                    stop = len(guard) + channels * rows * 4
                    assert actual == reference[:stop] + sentinel[stop:]


def check_decode_experts(cuda, module, scalar_module, scalar_name, batch_name, bits):
    """Check all eight routed outputs and the shared expert as requests join."""
    rng = np.random.default_rng(5890)
    guard = b"\xa5" * 256
    gate_up = scalar_name == "gates"
    width, channels = (2048, 512) if gate_up else (512, 2048)
    pitch = width if gate_up else 9 * width
    row_bytes = 9 * channels * 4
    with ExitStack() as cleanup:

        def upload(data):
            address = cuda.alloc(len(data))
            cleanup.callback(cuda.free, address)
            cuda.upload(address, data)
            return address

        def weights(experts):
            blocks = experts * width * channels // 256
            factor = (
                rng.uniform(0.0005, 0.003, blocks).astype("f2").view("u2").astype("u4")
            )
            if bits == 4:
                factor |= factor[::-1].copy() << 16
            codes = rng.bytes(blocks * (128 if bits == 4 else 192))
            return upload(codes + factor.tobytes() + rng.bytes(blocks * 16))

        matrices = [weights(n) for n in ((256, 256, 1, 1) if gate_up else (256, 1))]
        x = upload(rng.integers(-127, 128, (4, pitch), dtype="i1").tobytes())
        scale = upload(
            rng.uniform(0.001, 0.02, (4, pitch // 32)).astype("f4").tobytes()
        )
        sums = upload(rng.uniform(-1, 1, (4, pitch // 32)).astype("f4").tobytes())
        # Includes one-, two-, three- and four-member routed experts, at
        # different slot positions. The two sentinel IDs exercise both ends.
        routes = [
            [0, 1, 2, 3, 4, 5, 6, 255],
            [7, 8, 0, 9, 2, 10, 255, 1],
            [11, 255, 12, 13, 14, 1, 0, 15],
            [255, 16, 17, 18, 19, 0, 20, 21],
        ]
        ids = upload(np.asarray(routes, dtype="i4").tobytes())
        sentinel = guard + bytes([0xA5]) * (4 * row_bytes) + guard
        outputs = [upload(sentinel) for _ in range(2 if gate_up else 1)]
        dst = [out + len(guard) for out in outputs]
        scalar = cuda.function(scalar_module, scalar_name)
        batched = cuda.function(module, batch_name)
        group_routes = cuda.function(module, "group_decode_routes")
        table = upload(bytes([0xA5]) * (34 * 8 + len(guard)))
        roles = 18 if gate_up else 9
        # Also exercise a fully populated descriptor table and a table with
        # complete overlap. Reusing it across patterns catches stale counts.
        for pattern in (routes, np.arange(32).reshape(4, 8), [list(range(8))] * 4):
            cuda.upload(ids, np.asarray(pattern, dtype="i4").tobytes())
            for row in range(4):
                args = [
                    *matrices,
                    x + row * pitch,
                    scale + row * pitch // 8,
                    sums + row * pitch // 8,
                    *(p + row * row_bytes for p in dst),
                    ids + row * 32,
                ]
                cuda.launch(scalar, (512, 1, roles), (256, 1, 1), list(map(ptr, args)))
            reference = [cuda.download(p, 4 * row_bytes) for p in dst]

            for rows in (2, 3, 4):
                for out in outputs:
                    cuda.upload(out, sentinel)
                cuda.upload(table, bytes([0xA5]) * (34 * 8 + len(guard)))
                cuda.launch(
                    group_routes,
                    (1, 1, 1),
                    (32, 1, 1),
                    [ptr(ids), ptr(table), u32(rows)],
                )
                header = cuda.download(table, 8)
                active, count = np.frombuffer(header, "u4").tolist()
                assert active == rows and 1 <= count <= 8 * rows + 1
                raw = cuda.download(table + 8, count * 8 + len(guard))
                assert raw[count * 8 :] == guard
                groups = {}
                for expert, jobs in np.frombuffer(raw[: count * 8], "u4").reshape(
                    -1, 2
                ):
                    assert jobs
                    groups.setdefault(int(expert), []).extend(
                        ((int(jobs) >> shift) & 255) - 1
                        for shift in (0, 8, 16, 24)
                        if (int(jobs) >> shift) & 255
                    )
                expected_groups = {}
                for r, route in enumerate(pattern[:rows]):
                    for slot, expert in enumerate([*route, 256]):
                        expected_groups.setdefault(expert, []).append(r * 9 + slot)
                assert groups == expected_groups
                args = [*matrices, x, scale, sums, *dst, table]
                threads = 128 if bits == 4 else 256
                tiles = channels // (threads // ((width // 256) * 16))
                cuda.launch(
                    batched,
                    (tiles, 3 * rows, 2 if gate_up else 1),
                    (threads, 1, 1),
                    list(map(ptr, args)),
                )
                for out, full in zip(outputs, reference):
                    expected = full[: rows * row_bytes]
                    if not gate_up:
                        # Combine consumes every routed row, followed by the shared row for each request.
                        values = np.frombuffer(expected, dtype="f4").reshape(
                            rows, 9, channels
                        )
                        expected = values[:, :8].tobytes() + values[:, 8].tobytes()
                    end = len(guard) + len(expected)
                    assert (
                        cuda.download(out, len(sentinel))
                        == guard + expected + sentinel[end:]
                    )


def check_positioned_convolution(cuda, module):
    # Every chunk starts with the preceding ring, including short tails.
    rng = np.random.default_rng(271)
    chunks = [4, 1, 2, 3, 17, 256, 5]
    rows = sum(chunks)
    x = rng.standard_normal((rows, 12288), dtype=np.float32)
    weights = rng.uniform(-0.5, 0.5, (8192, 4)).astype("f4")
    conv = cuda.function(module, "conv")
    with ExitStack() as cleanup:

        def buffer(size):
            address = cuda.alloc(size)
            cleanup.callback(cuda.free, address)
            return address

        dx, dw = buffer(x.nbytes), buffer(weights.nbytes)
        pos, hist, out = buffer(4), buffer(4 * 8192 * 4), buffer(rows * 8192 * 4)
        cuda.upload(dx, x.tobytes())
        cuda.upload(dw, weights.tobytes())

        def evaluate(parallel):
            cuda.upload(hist, bytes(4 * 8192 * 4))
            base = 0
            for n in chunks:
                cuda.upload(pos, np.int32(base).tobytes())
                cuda.launch(
                    conv,
                    (32, n - 2 if parallel and n >= 4 else 1, 1),
                    (256, 1, 1),
                    [
                        ptr(dx + base * 12288 * 4),
                        ptr(dw),
                        ptr(hist),
                        ptr(out + base * 8192 * 4),
                        ptr(pos),
                        u32(n),
                    ],
                )
                base += n
            return cuda.download(out, rows * 8192 * 4), cuda.download(
                hist, 4 * 8192 * 4
            )

        output, history = evaluate(True)
        assert (output, history) == evaluate(False)
        sample = x[:, :16].astype("f8")
        expected = np.zeros_like(sample)
        for tap in range(4):
            lag = 3 - tap
            expected[lag:] += sample[: rows - lag] * weights[:16, tap]
        expected /= 1 + np.exp(-expected)
        np.testing.assert_allclose(
            np.frombuffer(output, dtype="f4").reshape(rows, 8192)[:, :16],
            expected,
            rtol=2e-6,
            atol=2e-7,
        )


def check_independent_recurrence(cuda, module, scalar):
    """Compare the packed decode step and every private state word at ragged positions."""
    rng = np.random.default_rng(4126)
    with ExitStack() as cleanup:

        def upload(data):
            if isinstance(data, np.ndarray):
                data = data.tobytes()
            address = cuda.alloc(len(data))
            cleanup.callback(cuda.free, address)
            cuda.upload(address, data)
            return address

        weights = upload(rng.normal(size=(8192, 4)).astype("f4"))
        gate = upload(rng.normal(size=(4, 64)).astype("f4"))
        decay = upload(-rng.uniform(0.01, 1, 32).astype("f4"))
        bias = upload(rng.normal(size=32).astype("f4"))
        split = 32 * 128 * 128
        initial = rng.normal(0, 0.1, (4, split + 4 * 8192)).astype("f4")
        states = [[upload(row) for row in initial] for _ in range(2)]
        conv = [upload(bytes([0xA5]) * (4 * 8192 * 4)) for _ in range(2)]
        out = [upload(bytes([0xA5]) * (4 * 4096 * 4)) for _ in range(2)]
        positions = [upload(bytes(4)) for _ in range(4)]
        qkv = upload(bytes(4 * 12288 * 4))
        scalar_conv, scalar_l2, scalar_recur = [
            cuda.function(scalar, name) for name in ("conv", "l2", "recur")
        ]
        packed_conv = cuda.function(module, "depthwise4_silu_l2_rows")
        packed_recur = cuda.function(module, "gated_delta_recurrent_rows")
        # Include an empty ring, a partially filled ring and wrapped rings.
        # Change the batch size between steps while inactive rows retain state.
        for step, rows in enumerate((4, 2, 3, 4)):
            cuda.upload(qkv, rng.normal(size=(4, 12288)).astype("f4").tobytes())
            for r in range(rows):
                cuda.upload(positions[r], np.int32((0, 1, 3, 73)[r] + step).tobytes())
                row = conv[0] + r * 8192 * 4
                args = (
                    qkv + r * 12288 * 4,
                    weights,
                    states[0][r] + split * 4,
                    row,
                    positions[r],
                )
                cuda.launch(
                    scalar_conv, (32, 1, 1), (256, 1, 1), [*map(ptr, args), u32(1)]
                )
                cuda.launch(scalar_l2, (32, 1, 1), (128, 1, 1), [ptr(row)])
                args = (
                    row,
                    gate + r * 64 * 4,
                    decay,
                    bias,
                    states[0][r],
                    out[0] + r * 4096 * 4,
                )
                cuda.launch(
                    scalar_recur, (16, 32, 1), (256, 1, 1), [*map(ptr, args), u32(1)]
                )
            # Null inactive pointers make accidental private-state access observable.
            active_states = states[1][:rows] + [0] * (4 - rows)
            histories = [state + split * 4 if state else 0 for state in active_states]
            active_positions = positions[:rows] + [0] * (4 - rows)
            cuda.launch(
                packed_conv,
                (64, rows, 1),
                (128, 1, 1),
                list(map(ptr, [qkv, weights, conv[1], *histories, *active_positions])),
            )
            cuda.launch(
                packed_recur,
                (16, 32, rows),
                (256, 1, 1),
                list(map(ptr, [conv[1], gate, decay, bias, out[1], *active_states])),
            )
            for buffers, n in ((conv, 4 * 8192 * 4), (out, 4 * 4096 * 4)):
                assert cuda.download(buffers[0], n) == cuda.download(buffers[1], n)
            for frozen, packed in zip(*states):
                assert cuda.download(frozen, initial[0].nbytes) == cuda.download(
                    packed, initial[0].nbytes
                )


def check_recurrence(cuda, module, rows, scalar=None):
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

        def evaluate(name, shared, image=module, blocks=16):
            cuda.upload(state, initial.tobytes())
            cuda.launch(
                cuda.function(image, name),
                (blocks, 32, 1),
                (256, 1, 1),
                [*inputs, ptr(state), ptr(out), u32(rows)],
                shared,
            )
            cuda.synchronize()
            return cuda.download(state, initial.nbytes), cuda.download(
                out, rows * 4096 * 4
            )

        final, outputs = evaluate("recur_prefill", rows * 8, blocks=4)
        assert (final, outputs) == evaluate("recur_prefill", rows * 8)
        assert (final, outputs) == evaluate("recur", 0, scalar or module)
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


def check_experts(cuda, module, ggml, rows, bits, k, frozen=None):
    # Retain empty slots and an incomplete group on the last expert.
    rng = np.random.default_rng(41 + bits + k)
    columns = 128
    separated = k == 512
    if rows == 256:
        # Cross the 128-group scheduling boundary with production K splits.
        experts = 8
        split = 2 if separated else 8
    else:
        experts = 2
        split = 1 if separated else 2
    width = {4: 144, 6: 210}[bits]
    tiles = {4: 2368, 6: 3392}[bits]
    raw = rng.integers(0, 256, (experts, columns, k // 256, width), dtype=np.uint8)
    factor = 208 if bits == 6 else 0
    raw[..., factor : factor + 2] = [17, 36]  # finite FP16 block scale
    if bits == 4:
        raw[..., 2:4] = [119, 37]  # FP16 block minimum
    weights = np.empty((experts, columns, k), dtype=np.float32)
    dequantize = getattr(ggml, f"dequantize_row_q{bits}_K")
    dequantize.argtypes = (ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int64)
    dequantize.restype = None
    dequantize(raw.ctypes.data, weights.ctypes.data, weights.size)
    x = rng.integers(-127, 128, (rows * (8 if separated else 1), k), dtype=np.int8)
    scales = rng.uniform(0.001, 0.025, (x.shape[0], k // 32)).astype(np.float32)
    sums = x.reshape(-1, k // 32, 32).sum(axis=2).astype(np.float32) * scales
    members = np.zeros((256, rows), dtype=np.int32)
    counts = np.zeros(256, dtype=np.int32)
    counts[:experts] = rows
    counts[experts - 1] = 19
    for ex in range(experts - 1):
        members[ex] = np.arange(rows) * 8 + ex
    members[experts - 1, :19] = np.arange(19) * 24 + experts - 1
    groups = [
        ex + (i << 8) for ex in range(experts) for i in range((counts[ex] + 7) // 8)
    ]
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

        packed_bytes = experts * (columns // 16) * (k // 256) * tiles
        packed = alloc(packed_bytes + len(guard))
        cuda.upload(packed + packed_bytes, guard)
        cuda.launch(
            cuda.function(module, f"pack{bits}"),
            (k // 256, columns // 16, experts),
            (256, 1, 1),
            [ptr(upload(raw)), ptr(packed), u32(k)],
        )
        output = np.full((rows * 8, columns), np.nan, dtype=np.float32)
        dest = upload(output)
        grid = (columns // 16 // (8 // split), rows + 256, 1)
        args = [
            ptr(packed),
            *map(ptr, map(upload, (x, scales, sums))),
            ptr(dest),
            *map(ptr, map(upload, (members, counts, descriptors))),
            *map(u32, (k, columns, int(separated), split, rows)),
        ]

        def project(image):
            cuda.upload(dest, output.tobytes())
            cuda.launch(cuda.function(image, f"grouped{bits}"), grid, (256, 1, 1), args)
            return cuda.download(dest, output.nbytes)

        packed_output = project(module)
        if frozen is not None:
            assert packed_output == project(frozen)
        assert cuda.download(packed + packed_bytes, len(guard)) == guard
        result = np.frombuffer(packed_output, dtype=np.float32).reshape(output.shape)
        written = np.zeros(rows * 8, dtype=bool)
        for ex in range(experts):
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
    parser.add_argument(
        "--cubin",
        type=Path,
        default=BUILD / "primitives.cubin",
        help="device image to qualify (defaults to the standalone runner build)",
    )
    parser.add_argument(
        "--scalar-cubin",
        type=Path,
        help="frozen device image for bitwise projection and recurrent-state checks",
    )
    args = parser.parse_args()
    ops = ROOT / "zig/pkg/inference/src/ops/cuda"
    catalog = json.loads((ops / "generated/standalone_programs.json").read_text())
    spec = next(s for s in catalog if s["family"] == "paged_causal_prefill_f16")
    cuda = Cuda(require_sm89=False)
    try:
        module = cuda.load_module(args.cubin)
        scalar = cuda.load_module(args.scalar_cubin) if args.scalar_cubin else module
        tiled = cuda.function(cuda.load_module(ops / spec["file"]), spec["entry"])
        cuda.check(
            cuda.cuFuncSetAttribute(tiled, 8, spec["shared"]),
            "opt in to tiled shared memory",
        )
        check_shared_bf16_projection(cuda, module, scalar)
        for bits in (4, 6):
            for width in (2048, 4096):
                check_shared_output_projection(
                    cuda, module, width=width, bits=bits, reference_module=scalar
                )
        for scalar_name, batch_name, bits in (
            ("gates", "q4k_q8_expert_gate_up_rows", 4),
            ("down4", "q4k_q8_expert_down_rows", 4),
            ("down6", "q6k_q8_expert_down_rows", 6),
        ):
            check_decode_experts(cuda, module, scalar, scalar_name, batch_name, bits)
        check_independent_recurrence(cuda, module, scalar)
        check_positioned_convolution(cuda, module)
        for rows in (129, 256, 1000, 2000, 2048):
            check_routing(cuda, module, rows)
            check_recurrence(cuda, module, rows, scalar)
            check_attention(cuda, module, tiled, spec, rows)
        if args.ggml_base:
            ggml = ctypes.CDLL(args.ggml_base)
            frozen = scalar if args.scalar_cubin else None
            for rows in (256, 1000, 2000):
                for bits in (4, 6):
                    for k in (512, 2048):
                        check_experts(cuda, module, ggml, rows, bits, k, frozen)
    finally:
        cuda.close()


if __name__ == "__main__":
    main()
