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
import re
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
            pending[doc].append(
                (ordinal, row["packed_offset"] if packed is not None else None)
            )

    for path in source_files:
        with path.open() as stream:
            for line in stream:
                src = json.loads(line)
                page = src["page"]
                # Every source page has a public row and optional tenant views.
                for tenant, view in {"public": {}, **src["views"]}.items():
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
                        if tenant != q["tenant"] or (
                            tenant != "public"
                            and (
                                not isinstance(filt, dict)
                                or set(filt) != {"field", "equals"}
                                or view.get(filt["field"]) != filt["equals"]
                            )
                        ):
                            raise ValueError(
                                f"candidate outside source scope at ordinal {ordinal}"
                            )
                        if packed is not None:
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


def four_bit_capture(manifest, receipt):
    """Use measured rerank counts for the rebuilt index, retaining the frozen vectors."""
    from passage_refinement_plan import plan, rankings

    lines = receipt.read_text().splitlines()
    ranked = rankings(lines)
    _, counts = plan(lines)
    if [q["ordinal"] for q in manifest] != list(range(8)):
        raise ValueError("expected the frozen eight-query manifest")
    rebuilt = [dict(q, candidates=counts[q["ordinal"]]["reranked"]) for q in manifest]
    return captured_plan(rebuilt, receipt, strict=True), {
        str(i): ranked[i, "false"][0] for i in range(8)
    }


def captured_plan(manifest, receipt, *, strict=False):
    ids = {q["ordinal"]: set() for q in manifest}
    if len(ids) != len(manifest) or not ids:
        raise ValueError("empty or duplicate manifest ordinal")
    with receipt.open() as stream:
        success = False
        for line in stream:
            if line.startswith("passage_shortlist "):
                match = re.fullmatch(
                    r"passage_shortlist ordinal=(\d+) ids=(\[.*\])", line.rstrip()
                )
                if not match or int(match[1]) not in ids:
                    raise ValueError("invalid shortlist record")
                batch = json.loads(match[2])
                if (
                    not isinstance(batch, list)
                    or not batch
                    or any(type(i) is not int or not 0 <= i < 2**64 for i in batch)
                ):
                    raise ValueError("invalid shortlist member")
                if strict and (
                    len(set(batch)) != len(batch)
                    or not ids[int(match[1])].isdisjoint(batch)
                ):
                    raise ValueError("duplicate four-bit shortlist position")
                ids[int(match[1])].update(batch)
            if line.strip() == "1 passed; 0 skipped; 0 failed; 0 leaked.":
                success = True
    if not success or any(len(ids[q["ordinal"]]) != q["candidates"] for q in manifest):
        raise ValueError("incomplete shortlist capture")
    return {
        "queries": [
            {
                "ordinal": q["ordinal"],
                "vector": q["vector"],
                "rows": [{"id": i} for i in sorted(ids[q["ordinal"]])],
            }
            for q in manifest
        ]
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument(
        "packed",
        type=Path,
        nargs="?",
        help="packed payload for layout-plan verification",
    )
    parser.add_argument(
        "--shortlist-receipt",
        type=Path,
        help="untimed Zig candidate capture for a frozen serving manifest",
    )
    parser.add_argument(
        "--four-bit",
        action="store_true",
        help="require full four-bit profile counts and verify ordered projected results",
    )
    for arg in ("member_docs", "questions", "source_directory"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    if bool(args.packed) == bool(args.shortlist_receipt):
        parser.error("select a packed layout or a Zig shortlist receipt")
    with args.member_docs.open() as f:
        members = {int(i): doc for line in f for i, doc in [line.rstrip().split("\t")]}
    questions = [
        q
        for q in json.loads(args.questions.read_text())
        if q["phase"] == "after-schema-change"
    ]
    plan = json.loads(args.plan.read_text())
    files = sorted(args.source_directory.glob("*.jsonl"))
    if args.four_bit:
        if not args.shortlist_receipt:
            parser.error("--four-bit requires --shortlist-receipt")
        capture, actual = four_bit_capture(plan, args.shortlist_receipt)
        result = build(capture, questions, members, files, None)
        if result != actual:
            failures = sorted(i for i in actual if result.get(i) != actual[i])
            raise ValueError(f"four-bit source ranking mismatch at ordinals {failures}")
    elif args.shortlist_receipt:
        result = build(
            captured_plan(plan, args.shortlist_receipt), questions, members, files, None
        )
    else:
        with args.packed.open("rb") as packed:
            result = build(plan, questions, members, files, packed)
    print(json.dumps(result, sort_keys=True))
