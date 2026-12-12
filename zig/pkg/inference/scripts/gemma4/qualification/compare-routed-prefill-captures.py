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

"""Compare Gemma 4 A4B route captures and estimate issued projection rows."""

import argparse
import hashlib
import json
import struct
from collections import Counter
from pathlib import Path


def compare(reference_dir, candidate_dir, rows):
    routes = rows * 8
    route_bytes = routes * 4
    output_row_bytes = 2816 * 4
    captures = [
        (folder / f"{rows}.bin").read_bytes()
        for folder in (reference_dir, candidate_dir)
    ]
    if any(len(data) != 3 * route_bytes + rows * output_row_bytes for data in captures):
        raise ValueError(f"unexpected capture size for {rows} rows")
    reference, candidate = captures
    ids = struct.unpack_from(f"<{routes}I", reference)
    counts = Counter(ids)
    if any(expert >= 128 for expert in counts):
        raise ValueError("invalid expert ID")
    short_tokens = set()
    for token in range(rows):
        selected = ids[token * 8 : (token + 1) * 8]
        if len(set(selected)) != 8:
            raise ValueError(f"duplicate expert at token {token}")
        if any(counts[expert] <= 8 for expert in selected):
            short_tokens.add(token)

    # The short-expert path computes each valid row separately. The split path
    # uses one 16-row tile for a final remainder of 1..16 on a longer run.
    full = sum(
        count if count <= 8 else ((count + 31) // 32) * 32 for count in counts.values()
    )
    half_tiles = sum(0 < count % 32 <= 16 for count in counts.values() if count > 8)
    unequal_tokens = set()
    for token in range(rows):
        start = 3 * route_bytes + token * output_row_bytes
        end = start + output_row_bytes
        if reference[start:end] != candidate[start:end]:
            unequal_tokens.add(token)

    sections = ("ids", "weights", "scaled_weights")
    equal = {
        name: reference[i * route_bytes : (i + 1) * route_bytes]
        == candidate[i * route_bytes : (i + 1) * route_bytes]
        for i, name in enumerate(sections)
    }
    return {
        "tokens": rows,
        "routes": routes,
        "active_experts": len(counts),
        "expert_row_counts": [counts[i] for i in range(128)],
        "issued_rows_32": full,
        "issued_rows_32_with_half_tails": full - 16 * half_tiles,
        "half_tiles": half_tiles,
        "tokens_with_short_experts": len(short_tokens),
        "short_tokens_differing_after_scatter": len(unequal_tokens & short_tokens),
        "other_tokens_differing_after_scatter": len(unequal_tokens - short_tokens),
        "equal": {**equal, "post_scatter": not unequal_tokens},
        "capture_sha256": [hashlib.sha256(data).hexdigest() for data in captures],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference_dir", type=Path)
    parser.add_argument("candidate_dir", type=Path)
    parser.add_argument("--rows", type=int, nargs="+", default=[896, 166])
    args = parser.parse_args()
    results = [
        compare(args.reference_dir, args.candidate_dir, rows) for rows in args.rows
    ]
    print(json.dumps(results, indent=2))
    raise SystemExit(any(not all(result["equal"].values()) for result in results))
