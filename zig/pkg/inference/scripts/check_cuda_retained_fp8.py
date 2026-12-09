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

"""Check the shipped SM121 image against a CPU reference at the first sparse row."""

from pathlib import Path

import numpy as np

from benchmark_cuda_gqa_decode_splitk_online_prototype import Cuda, ptr, u32


def decode_e4m3(data):
    bits = data.astype(np.int32)
    exp, mant = (bits >> 3) & 15, bits & 7
    magnitude = np.where(exp == 0, mant * 2.0**-9, (1 + mant / 8) * np.exp2(exp - 7))
    assert not np.any((bits & 127) == 127)
    return np.where(bits < 128, magnitude, -magnitude)


def normalize_rope(raw, gamma, positions):
    y = raw.astype(np.float64)
    y *= gamma / np.sqrt(np.mean(y * y, axis=-1, keepdims=True) + 1e-6)
    angle = positions[:, None] * 1e7 ** (-np.arange(32) / 32)
    angle = angle.reshape((len(positions),) + (1,) * (y.ndim - 2) + (32,))
    a, b = y[..., :32].copy(), y[..., 32:64].copy()
    y[..., :32] = a * np.cos(angle) - b * np.sin(angle)
    y[..., 32:64] = b * np.cos(angle) + a * np.sin(angle)
    return y


def check(cuda):
    module = cuda.load_module(
        Path(__file__).resolve().parents[1] / "src/ops/cuda/hybrid_decode_sm121a.cubin"
    )

    def upload(x):
        dev = cuda.alloc(x.nbytes)
        cuda.upload(dev, x.tobytes())
        return dev

    def read(dev, dtype, shape):
        return np.frombuffer(
            cuda.download(dev, int(np.prod(shape)) * np.dtype(dtype).itemsize), dtype
        ).reshape(shape)

    def call(name, grid, threads, args):
        cuda.launch(cuda.function(module, name), grid, (threads, 1, 1), args)

    def check_quantized(data, scale, ref):
        # E4M3 nearest rounding has a maximum relative error of 1/17 at a
        # binade boundary. Include the absolute subnormal rounding error.
        decoded = decode_e4m3(data) * scale
        assert np.all(
            np.abs(decoded - ref) <= np.abs(ref) * 0.059 + scale / 1024 + 2e-5
        )
        return decoded

    rng = np.random.default_rng(421)
    first, rows = 2047, 13
    n = first + rows
    pos = upload(np.array([0], dtype="<i4"))
    indices = cuda.alloc(rows * 512 * 4)
    q = rng.standard_normal((rows, 4, 128), dtype=np.float32)
    raw = rng.standard_normal((n, 128), dtype=np.float32)
    qgamma, kgamma = (rng.uniform(0.3, 1.7, 128).astype("f4") for _ in range(2))
    dq, dr, qg, kg = map(upload, (q, raw, qgamma, kgamma))
    pool_row = np.dtype([("codes", "u1", 128), ("scale", "<f4")])
    pools = cuda.alloc(n // 4 * pool_row.itemsize)
    packed_q = cuda.alloc(rows * 4 * pool_row.itemsize)
    tail = cuda.alloc(4 * 128 * 4)

    def position(i):
        cuda.upload(pos, np.array([i], dtype="<i4").tobytes())

    # Irregular chunks exercise a pool spanning old and new raw projections.
    offset = 0
    for size in (first, 1, 2, 1, 4, 5):
        position(offset)
        start = dr + offset * 128 * 4
        call(
            "index_pool4_e4m3",
            ((size + 3) // 4, 1, 1),
            128,
            [ptr(start), ptr(tail), ptr(kg), ptr(pos), ptr(pools), u32(size)],
        )
        call(
            "index_save_tail",
            (min(size, 4), 1, 1),
            128,
            [ptr(start), ptr(tail), ptr(pos), u32(size)],
        )
        offset += size
    assert offset == n
    position(first)
    call("index_query_e4m3", (4, rows, 1), 128, list(map(ptr, (dq, qg, pos, packed_q))))
    kp = read(pools, pool_row, (n // 4,))
    qp = read(packed_q, pool_row, (rows, 4))
    kref = normalize_rope(
        raw.reshape(-1, 4, 128).mean(axis=1), kgamma, np.arange(0, n, 4)
    )
    qref = normalize_rope(q, qgamma, np.arange(first, n))
    k = check_quantized(kp["codes"], kp["scale"][..., None], kref)
    iq = check_quantized(qp["codes"], qp["scale"][..., None], qref)
    scores = cuda.alloc(rows * (n // 4) * 4)
    call(
        "index_relu_scores_e4m3",
        ((n // 4 + 7) // 8, rows, 1),
        256,
        [ptr(packed_q), ptr(pools), ptr(pos), ptr(scores), u32(n // 4)],
    )
    call(
        "index_select512",
        (rows, 1, 1),
        256,
        [ptr(scores), u32(n // 4), ptr(pos), ptr(indices)],
    )
    ref_indices = []
    for r, end in enumerate(range(first + 1, n + 1)):
        count = end // 4
        ids = np.arange(count)
        if count > 512:
            # Dense queries bypass the indexer. Sparse queries write only the
            # causal score prefix and their selected block IDs.
            actual_scores = read(scores + r * (n // 4) * 4, "<f4", (count,))
            selected = read(indices + r * 512 * 4, "<i4", (512,))
            reference = np.maximum(iq[r] @ k[:count].T, 0).sum(axis=0) / np.sqrt(128)
            np.testing.assert_allclose(actual_scores, reference, atol=3e-6, rtol=3e-6)
            # Rectified scores can tie at exactly zero.
            ids = np.argsort(-reference, kind="stable")[:512]
            np.testing.assert_array_equal(selected, ids)
        ref_indices.append(
            np.r_[(4 * ids[:, None] + np.arange(4)).ravel(), np.arange(count * 4, end)]
        )

    kv_row = np.dtype([("codes", "u1", 256), ("scales", "<f2", 4)])
    keys, values = (
        rng.standard_normal((n, 2, 256), dtype=np.float32) for _ in range(2)
    )
    keys[:1] = 0
    values[1:2] *= 1e-5
    dk, dv = (cuda.alloc(n * 2 * kv_row.itemsize) for _ in range(2))
    position(0)
    call(
        "kv_store_e4m3_d256",
        (2, n, 2),
        256,
        list(map(ptr, (upload(keys), upload(values), dk, dv, pos))),
    )

    def verify_plane(dev, ref):
        plane = read(dev, kv_row, (n, 2))
        groups = ref.reshape(n, 2, 4, 64)
        peak = np.abs(groups).max(axis=3)
        scales = np.where(peak == 0, 1, np.maximum(peak / 448, 2.0**-24)).astype("<f2")
        np.testing.assert_array_equal(plane["scales"], scales)
        # Rounding the stored scale down can saturate the largest code.
        return check_quantized(
            plane["codes"], np.repeat(scales.astype("f4"), 64, axis=2), ref
        )

    keys, values = verify_plane(dk, keys), verify_plane(dv, values)
    query = rng.standard_normal((rows, 16, 256), dtype=np.float32)
    gate = rng.standard_normal((rows, 16, 512), dtype=np.float32)
    dg = upload(gate)
    position(first)
    splits = 17
    parts = cuda.alloc(rows * 16 * splits * 258 * 4)
    out = cuda.alloc(query.nbytes)
    attention_args = list(map(ptr, (upload(query), dk, dv, indices, pos, parts)))

    def attend(head_groups, program="retained_attention_e4m3"):
        # Poison skipped splits equally on each run. Compare every stored
        # numerator, denominator and maximum before the split merge.
        partial_bytes = rows * 16 * splits * 258 * 4
        cuda.upload(parts, bytes([0xA5]) * partial_bytes)
        call(program, (splits, head_groups, rows), 256, attention_args)
        call(
            "retained_attention_finish",
            (16, rows, 1),
            256,
            [ptr(parts), ptr(dg), ptr(pos), u32(splits), ptr(out)],
        )
        return read(out, "<f4", query.shape), cuda.download(parts, partial_bytes)

    # Cover a single valid key, a partial split and the first sparse row.
    for start in (0, 119, first):
        position(start)
        actual, grouped_parts = attend(2, "retained_attention_e4m3_gqa8_prefill")
        for geometry in (2, 16):
            reference, reference_parts = attend(geometry)
            assert grouped_parts == reference_parts, (start, geometry)
            np.testing.assert_array_equal(actual, reference)
    worst = 0
    for r, ids in enumerate(ref_indices):
        for h in range(16):
            logits = keys[ids, h // 8] @ query[r, h] / 16
            weights = np.exp(logits - logits.max())
            expect = (
                weights
                @ values[ids, h // 8]
                / weights.sum()
                / (1 + np.exp(-gate[r, h, 256:]))
            )
            np.testing.assert_allclose(actual[r, h], expect, atol=8e-7, rtol=2e-5)
            worst = max(worst, float(np.abs(actual[r, h] - expect).max()))
    # Exercise every specialization and the 32K boundary, with many ties.
    for count in (513, 1024, 1025, 2049, 4097, 8192):
        position(count * 4 - 1)
        tied = rng.integers(0, 12, count).astype("<f4")
        call(
            "index_select512",
            (1, 1, 1),
            256,
            [ptr(upload(tied)), u32(count), ptr(pos), ptr(indices)],
        )
        np.testing.assert_array_equal(
            read(indices, "<i4", (512,)), np.argsort(-tied, kind="stable")[:512]
        )
    # With 8K pools the selection is genuinely selective. Check the exact
    # ranking of the stored values and measure the full-precision overlap.
    count = 8192
    long_raw = rng.standard_normal((count * 4, 128), dtype=np.float32)
    pooled = cuda.alloc(count * pool_row.itemsize)
    long_scores = cuda.alloc(rows * count * 4)
    position(0)
    call(
        "index_pool4_e4m3",
        (count, 1, 1),
        128,
        [
            ptr(upload(long_raw)),
            ptr(tail),
            ptr(kg),
            ptr(pos),
            ptr(pooled),
            u32(count * 4),
        ],
    )
    position(count * 4 - rows)
    call("index_query_e4m3", (4, rows, 1), 128, list(map(ptr, (dq, qg, pos, packed_q))))
    call(
        "index_relu_scores_e4m3",
        (count // 8, rows, 1),
        256,
        [ptr(packed_q), ptr(pooled), ptr(pos), ptr(long_scores), u32(count)],
    )
    call(
        "index_select512",
        (rows, 1, 1),
        256,
        [ptr(long_scores), u32(count), ptr(pos), ptr(indices)],
    )
    chosen = read(indices, "<i4", (rows, 512))
    stored = read(pooled, pool_row, (count,))
    stored_q = read(packed_q, pool_row, (rows, 4))
    k8 = decode_e4m3(stored["codes"]) * stored["scale"][:, None]
    q8 = decode_e4m3(stored_q["codes"]) * stored_q["scale"][..., None]
    kfull = normalize_rope(
        long_raw.reshape(-1, 4, 128).mean(axis=1), kgamma, np.arange(0, 4 * count, 4)
    )
    qfull = normalize_rope(q, qgamma, np.arange(4 * count - rows, 4 * count))
    overlaps = []
    for r in range(rows):
        live = (4 * count - rows + r + 1) // 4

        def top(keys, queries):
            scores = np.maximum(queries[r] @ keys[:live].T, 0).sum(axis=0)
            return np.argsort(-scores, kind="stable")[:512]

        np.testing.assert_array_equal(np.sort(chosen[r]), np.sort(top(k8, q8)))
        overlaps.append(len(np.intersect1d(chosen[r], top(kfull, qfull))) / 512)
    print(
        f"32K synthetic index overlap with full precision across {rows} queries: {np.mean(overlaps):.2%}"
    )
    print(
        f"FP8 cache, rolling pool, causal selection, stable ties and attention passed; max attention error {worst:.3g}"
    )


if __name__ == "__main__":
    gpu = Cuda(require_sm89=False)
    try:
        check(gpu)
    finally:
        gpu.close()
