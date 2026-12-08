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

"""Check a CLI first-pass dump against a Transformers checkpoint capture."""

import argparse
import json
import math
from pathlib import Path

import numpy as np
from safetensors import safe_open

from compare_diffusiongemma_vision_stages import compare_stage


def check_first_pass(reference, dump_prefix, tolerance):
    ids = json.loads(Path(f"{dump_prefix}.0.diffusion-ids.json").read_text())
    logits = Path(f"{dump_prefix}.0.diffusion.f32")
    with safe_open(reference, framework="np") as fixture:
        for key in ("prompt_ids", "canvas_ids"):
            if ids[key] != fixture.get_tensor(key).reshape(-1).tolist():
                raise ValueError(f"{key} differs from the reference")
        expected = fixture.get_tensor("first_logits")
        rows = len(ids["canvas_ids"])
        if rows == 0 or expected.shape[-2:] != (rows, 262144):
            raise ValueError(f"unexpected first-pass geometry {expected.shape}")
        expected = expected.reshape(rows, 262144)
        if expected.dtype != np.dtype("<f4"):
            raise ValueError(f"expected FP32 reference, got {expected.dtype}")
        result = compare_stage(expected, logits)
        actual = np.memmap(logits, mode="r", dtype="<f4", shape=expected.shape)
        result["argmax_matches"] = int((actual.argmax(1) == expected.argmax(1)).sum())
    error = result["relative_l2"]
    result["passed"] = error is not None and math.isfinite(error) and error <= tolerance
    result["threshold"] = tolerance
    if error is not None and not math.isfinite(error):
        result["relative_l2"] = None
    if not math.isfinite(result["max_abs"]):
        result["max_abs"] = None
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path)
    parser.add_argument(
        "dump_prefix", type=Path, help="TERMITE_METAL_DUMP_GENERATE_LOGITS_F32 prefix"
    )
    parser.add_argument("--relative-l2", type=float, default=0.03)
    args = parser.parse_args()
    if not math.isfinite(args.relative_l2) or args.relative_l2 < 0:
        parser.error("relative-L2 threshold must be finite and nonnegative")
    result = check_first_pass(args.reference, args.dump_prefix, args.relative_l2)
    print(json.dumps(result, allow_nan=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
