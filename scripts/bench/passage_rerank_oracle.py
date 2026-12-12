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

"""Check retained_payload.zig receipts using independent exact cosine scores."""

import argparse
import hashlib
import json
import math
import re
import struct
from pathlib import Path


VECTOR = struct.Struct("<768f")
RESULT = struct.Struct("<Qd")


def score_plan(plan, packed):
    expected = {}
    for query in plan["queries"]:
        ordinal = query["ordinal"]
        if ordinal in expected:
            raise ValueError("duplicate ordinal")
        q = VECTOR.unpack(VECTOR.pack(*query["vector"]))
        qnorm = 0.0
        for v in q:
            qnorm += v * v
        scores = []
        for row in query["rows"]:
            packed.seek(row["packed_offset"])
            x = VECTOR.unpack(packed.read(VECTOR.size))
            dot = norm = 0.0
            for a, b in zip(q, x):
                dot += a * b
                norm += b * b
            distance = 1 - dot / math.sqrt(norm * qnorm)
            if not math.isfinite(distance):
                raise ValueError("invalid cosine distance")
            scores.append((distance, row["id"]))
        if not scores:
            raise ValueError("empty candidate set")
        digest = hashlib.sha256()
        for distance, member in sorted(scores):
            digest.update(RESULT.pack(member, distance))
        expected[ordinal] = (len(scores), digest.hexdigest())
    if not expected:
        raise ValueError("empty plan")
    return expected


def verify(lines, expected):
    seen = set()
    phase = None
    for line in lines:
        if line.startswith("WAVE "):
            phase = re.fullmatch(r"WAVE warm=(true|false) ns=\d+", line.strip())[1]
        if not line.startswith("QUERY "):
            continue
        fields = dict(pair.split("=", 1) for pair in line.split()[1:])
        ordinal = int(fields["ordinal"])
        key = (phase, ordinal)
        if key in seen or (int(fields["n"]), fields["sha"]) != expected.get(ordinal):
            raise ValueError(f"candidate count or ranking mismatch for {key}")
        seen.add(key)
    if seen != {
        (phase, ordinal) for phase in ("true", "false") for ordinal in expected
    }:
        raise ValueError("incomplete cold/warm receipt")
    return len(seen)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("packed_vectors", type=Path)
    parser.add_argument("receipts", nargs="+", type=Path)
    parser.add_argument("--ordinal", type=int)
    args = parser.parse_args()
    plan = json.loads(args.plan.read_bytes())
    if args.ordinal is not None:
        plan["queries"] = [q for q in plan["queries"] if q["ordinal"] == args.ordinal]
    with args.packed_vectors.open("rb") as packed:
        expected = score_plan(plan, packed)
    for receipt in args.receipts:
        with receipt.open() as stream:
            matched = verify(stream, expected)
        print(
            json.dumps(
                dict(
                    receipt=receipt.name,
                    matching_samples=matched,
                    queries=len(expected),
                )
            )
        )
