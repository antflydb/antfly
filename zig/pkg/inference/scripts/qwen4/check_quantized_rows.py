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

"""Compare sampled GGUF weight rows against the pinned Qwen4 BF16 conversion source."""

import argparse
import hashlib
import json
import math
from collections import defaultdict

import numpy as np
from gguf import GGUFReader, dequantize
from prepare_q4_0 import check_shape


def selected_rows(name, count):
    # Include the ends and one deterministic interior row from each stratum.
    seed = int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], "little")
    rng = np.random.default_rng(seed)
    rows = {0, count - 1}
    strata = 128 if name == "per_layer_token_embd.weight" else 4
    for group in range(strata):
        lo, hi = count * group // strata, count * (group + 1) // strata
        if lo < hi:
            rows.add(int(rng.integers(lo, hi)))
    return sorted(rows)


def read_rows(tensor, indices):
    storage = tensor.data.reshape(-1, tensor.data.shape[-1])
    return dequantize(storage[indices], tensor.tensor_type).astype(np.float64)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source")
    parser.add_argument("quantized")
    args = parser.parse_args()
    source = {t.name: t for t in GGUFReader(args.source).tensors}
    candidate = {t.name: t for t in GGUFReader(args.quantized).tensors}
    if source.keys() != candidate.keys():
        raise ValueError("different tensor names")
    groups = defaultdict(
        lambda: dict(
            tensors=0,
            rows=0,
            elements=0,
            squared_error=0.0,
            squared_reference=0.0,
            max_abs=0.0,
        )
    )
    for name, src in sorted(source.items()):
        dst = candidate[name]
        check_shape(src, dst)
        indices = selected_rows(name, math.prod(map(int, src.shape[1:])))
        expected, actual = read_rows(src, indices), read_rows(dst, indices)
        if (
            expected.shape != (len(indices), int(src.shape[0]))
            or actual.shape != expected.shape
        ):
            raise ValueError(f"invalid decoded row shape for {name}")
        if not np.isfinite(expected).all() or not np.isfinite(actual).all():
            raise ValueError(f"nonfinite sampled value for {name}")
        if src.tensor_type == dst.tensor_type and not np.array_equal(expected, actual):
            raise ValueError(
                f"unchanged tensor type has different sampled values for {name}"
            )
        family = (
            "expert"
            if name.endswith("_exps.weight")
            else "ngram"
            if name == "per_layer_token_embd.weight"
            else "other"
        )
        group = groups[f"{family}.{src.tensor_type.name}.{dst.tensor_type.name}"]
        diff = actual - expected
        group["tensors"] += 1
        group["rows"] += len(indices)
        group["elements"] += expected.size
        group["squared_error"] += float(np.sum(np.square(diff)))
        group["squared_reference"] += float(np.sum(np.square(expected)))
        group["max_abs"] = max(group["max_abs"], float(np.max(np.abs(diff))))
    for group in groups.values():
        err, ref = group.pop("squared_error"), group.pop("squared_reference")
        group["relative_l2"] = math.sqrt(err / ref) if ref else None
    print(json.dumps(groups, sort_keys=True, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
