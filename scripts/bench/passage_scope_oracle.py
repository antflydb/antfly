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

"""Build per-query top-100 digests from frozen OfficeQA rows and rerank shortlists."""

import argparse
import hashlib
import json
import math
import struct
from collections import defaultdict
from pathlib import Path

from passage_rerank_oracle import VECTOR


def build(plan, questions, members, source_files, packed, k=100):
    pending = defaultdict(list)
    reference = {}
    candidates = {}
    for query in plan["queries"]:
        ordinal = query["ordinal"]
        q = questions[ordinal]
        coordinates = VECTOR.pack(*q["a"])
        if ordinal in reference or coordinates != VECTOR.pack(*query["vector"]):
            raise ValueError("duplicate or inconsistent frozen query")
        v = VECTOR.unpack(coordinates)
        reference[ordinal] = (q, v, math.sqrt(sum(x * x for x in v)))
        candidates[ordinal] = []
        seen = set()
        for row in query["rows"]:
            doc = members[row["id"]]
            if doc in seen:
                raise ValueError("duplicate candidate document")
            seen.add(doc)
            pending[doc].append((ordinal, row["packed_offset"]))

    for path in source_files:
        with path.open() as stream:
            for line in stream:
                src = json.loads(line)
                page = src["page"]
                for tenant, view in src["views"].items():
                    doc = hashlib.sha256((tenant + "\0" + page).encode()).hexdigest()
                    occurrences = pending.get(doc)
                    if occurrences is None:
                        continue
                    raw = VECTOR.pack(*src["a"])
                    v = VECTOR.unpack(raw)
                    norm = math.sqrt(sum(x * x for x in v))
                    for ordinal, pos in occurrences:
                        q, qv, qnorm = reference[ordinal]
                        filt = q["filter"]
                        if (
                            tenant != q["tenant"]
                            or set(filt) != {"field", "equals"}
                            or view[filt["field"]] != filt["equals"]
                        ):
                            raise ValueError(
                                f"candidate outside source scope at ordinal {ordinal}"
                            )
                        packed.seek(pos)
                        if packed.read(VECTOR.size) != raw:
                            raise ValueError(
                                f"source vector mismatch at ordinal {ordinal}"
                            )
                        # Evaluate independently in double precision, then use the
                        # public float32 distance to decide which scores tie.
                        distance = 1 - sum(x * y for x, y in zip(v, qv)) / (
                            norm * qnorm
                        )
                        if not math.isfinite(distance):
                            raise ValueError("nonfinite cosine distance")
                        (distance,) = struct.unpack("<f", struct.pack("<f", distance))
                        candidates[ordinal].append((distance, doc, page))
    digests = {}
    for query in plan["queries"]:
        i = query["ordinal"]
        rows = candidates[i]
        if (
            len(rows) != len(query["rows"])
            or len({doc for _, doc, _ in rows}) != len(rows)
            or len(rows) < k
        ):
            raise ValueError(f"incomplete or ambiguous source shortlist at ordinal {i}")
        pairs = [(d, p) for _, d, p in sorted(rows)[:k]]
        digests[str(i)] = hashlib.sha256(
            json.dumps(pairs, separators=(",", ":")).encode()
        ).hexdigest()
    return digests


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("plan", "packed", "member_docs", "questions", "source_directory"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    with args.member_docs.open() as f:
        members = {int(i): doc for line in f for i, doc in [line.rstrip().split("\t")]}
    questions = [
        q
        for q in json.loads(args.questions.read_text())
        if q["phase"] == "after-schema-change"
    ]
    with args.packed.open("rb") as packed:
        print(
            json.dumps(
                build(
                    json.loads(args.plan.read_text()),
                    questions,
                    members,
                    sorted(args.source_directory.glob("*.jsonl")),
                    packed,
                ),
                sort_keys=True,
            )
        )
