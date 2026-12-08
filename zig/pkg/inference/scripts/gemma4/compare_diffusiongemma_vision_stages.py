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

"""Compare saved DiffusionGemma CUDA vision intermediates to a Transformers capture."""

import argparse
import json
from pathlib import Path

import numpy as np
from safetensors import safe_open


def compare_stage(reference, native):
    expected = reference.reshape(-1)
    if native.stat().st_size != expected.size * np.dtype("<f4").itemsize:
        raise ValueError(f"{native}: native byte count differs from {expected.shape}")
    actual = np.memmap(native, mode="r", dtype="<f4")
    differing = 0
    squared_error = 0.0
    squared_norm = 0.0
    max_absolute = 0.0
    for first in range(0, expected.size, 262144):
        chunk = slice(first, first + 262144)
        x, y = actual[chunk], expected[chunk]
        differing += int(np.count_nonzero(x.view("<u4") != y.view("<u4")))
        delta = x.astype(np.float64) - y
        squared_error += np.square(delta).sum().item()
        squared_norm += np.square(y, dtype=np.float64).sum().item()
        max_absolute = max(max_absolute, np.abs(delta).max().item())
    relative = (squared_error / squared_norm) ** 0.5 if squared_norm else None
    return {
        "count": expected.size,
        "different_words": differing,
        "relative_l2": relative,
        "max_abs": max_absolute,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "reference", type=Path, help="Reference --stages safetensors file"
    )
    parser.add_argument("native", type=Path, help="Native test vision stage directory")
    args = parser.parse_args()
    if not args.native.is_dir():
        parser.error(f"native stage directory does not exist: {args.native}")
    measured = {}
    missing = []
    with safe_open(args.reference, framework="np") as fixture:
        for name in fixture.keys():
            path = args.native / (name + ".f32")
            if path.is_file():
                measured[name] = compare_stage(fixture.get_tensor(name), path)
            else:
                missing.append(name)
    if not measured:
        parser.error("no matching native stages")
    print(json.dumps({"stages": measured, "missing_native_stages": missing}, indent=2))


if __name__ == "__main__":
    main()
