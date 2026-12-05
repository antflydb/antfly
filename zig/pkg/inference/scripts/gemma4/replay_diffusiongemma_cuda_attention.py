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

"""Replay the frozen Transformers CUDA attention products on the CPU."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
from safetensors import safe_open


def bf16_from_f32(x):
    bits = x.view(np.uint32)
    return (
        (bits + np.uint32(0x7FFF) + ((bits >> 16) & 1)) & np.uint32(0xFFFF0000)
    ).view(np.float32)


def bf16_from_f64(x):
    # The captured products are zero or in the normal BF16 exponent range.
    nonzero = np.abs(x[x != 0])
    if not np.all(np.isfinite(x)) or (
        nonzero.size and (nonzero.min() < 2.0**-126 or nonzero.max() >= 2.0**128)
    ):
        raise ValueError("trace exceeds the normal BF16 range")
    bits = x.view(np.uint64)
    mask = np.uint64((1 << 45) - 1)
    return (
        (bits + (mask >> np.uint64(1)) + ((bits >> np.uint64(45)) & np.uint64(1)))
        & ~mask
    ).view(np.float64)


def grouped_product(lhs, rhs):
    """Evaluate an eight-product, shared-exponent accumulation hypothesis."""
    result = np.empty((lhs.shape[0], lhs.shape[1], rhs.shape[2]), dtype=np.float32)
    for head in range(lhs.shape[0]):
        acc = np.zeros(result.shape[1:], dtype=np.float64)
        for begin in range(0, lhs.shape[2], 8):
            products = (
                lhs[head, :, begin : begin + 8, None]
                * rhs[head, None, begin : begin + 8, :]
            ).astype(np.float64)
            exponent = np.frexp(
                np.maximum(np.abs(acc), np.max(np.abs(products), axis=1))
            )[1]
            unit = np.exp2(exponent - 26)
            aligned = np.trunc(products / unit[:, None, :])
            subtotal = (np.trunc(acc / unit) + np.sum(aligned, axis=1)) * unit
            nearest = subtotal.astype(np.float32)
            acc = np.where(
                np.abs(nearest) > np.abs(subtotal),
                np.nextafter(nearest, np.float32(0)),
                nearest,
            ).astype(np.float64)
        result[head] = bf16_from_f32(acc.astype(np.float32))
    return result


def compare_softmax(scores, expected):
    """Replay ATen PersistentSoftmax's per-lane accumulation and XOR butterfly."""
    rows = scores.reshape(-1, scores.shape[-1])
    width = rows.shape[1]
    lanes = min(32, 1 << (width - 1).bit_length())
    exponentials = np.exp(
        (rows - rows.max(axis=1, keepdims=True)).astype(np.float64)
    ).astype(np.float32)
    aligned = np.pad(exponentials, ((0, 0), (0, -width % lanes)))
    total = np.zeros((len(rows), lanes), dtype=np.float32)
    for start in range(0, width, lanes):
        total += aligned[:, start : start + lanes]
    offset = lanes // 2
    while offset:
        total = total + total[:, np.arange(lanes) ^ offset]
        offset //= 2
    published = bf16_from_f32(exponentials / total[:, 0:1]).reshape(expected.shape)
    reciprocal = bf16_from_f32(exponentials * (np.float32(1) / total[:, 0:1])).reshape(
        expected.shape
    )
    return {
        "shape": list(expected.shape),
        "different_warp_division": int(np.count_nonzero(published != expected)),
        "different_warp_reciprocal_multiply": int(
            np.count_nonzero(reciprocal != expected)
        ),
    }


def compare(path):
    with safe_open(path, framework="numpy") as fixture:
        return compare_tensors(fixture.get_tensor)


def compare_tensors(tensor):
    q, k, v = (tensor("attn_" + s) for s in ("q", "k", "v"))
    rep = q.shape[0] // k.shape[0]
    matrices = {
        "scores": (q, k.repeat(rep, axis=0).swapaxes(-1, -2), tensor("raw_scores")),
        "values": (tensor("attn_probs"), v.repeat(rep, axis=0), tensor("attn_mixed")),
    }
    result = {}
    for name, (a, b, expected) in matrices.items():
        acc = a.astype("f8") @ b.astype("f8")
        rounded = bf16_from_f64(acc)
        down = bf16_from_f32(acc.astype("f4"))
        native_like = bf16_from_f32(a @ b)
        diff = np.argwhere(down != expected)
        cases = []
        for h, i, j in diff[:4]:
            cases.append(
                {
                    "head": int(h),
                    "row": int(i),
                    "column": int(j),
                    "f64": float(acc[h, i, j]),
                    "f32": float(np.float32(acc[h, i, j])),
                    "bf16_via_f32": float(down[h, i, j]),
                    "bf16_direct": float(rounded[h, i, j]),
                    "cuda": float(expected[h, i, j]),
                }
            )
        result[name] = {
            "shape": list(expected.shape),
            "different_fp32_dot": int(np.sum(native_like != expected)),
            "different_fp64_dot_via_f32": int(np.sum(down != expected)),
            "different_fp64_dot_direct": int(np.sum(rounded != expected)),
            "different_eight_product_hypothesis": int(
                np.count_nonzero(grouped_product(a, b) != expected)
            ),
            "double_rounding_differences": int(np.sum(down != rounded)),
            "cases": cases,
        }
    result["softmax"] = compare_softmax(tensor("masked_scores"), tensor("attn_probs"))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "encoder", type=Path, help="layer-zero encoder safetensors capture"
    )
    parser.add_argument(
        "decoder", type=Path, help="layer-zero decoder safetensors capture"
    )
    args = parser.parse_args()
    result = {side: compare(getattr(args, side)) for side in ("encoder", "decoder")}
    for side, output in result.items():
        with getattr(args, side).open("rb") as f:
            output["fixture_sha256"] = hashlib.file_digest(f, "sha256").hexdigest()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
