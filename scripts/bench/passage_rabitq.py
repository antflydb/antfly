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

"""Build a private HBC precision fixture with exhaustive scoped cosine oracles."""

import argparse
import hashlib
import heapq
import json
import math
import mmap
import re
import struct
from pathlib import Path

VECTOR = struct.Struct("<768f")


def prepare(manifest, questions, members, documents, files, packed):
    if len(manifest) != 8 or len({q["ordinal"] for q in manifest}) != 8:
        raise ValueError("expected eight distinct frozen requests")
    offsets = dict(members)
    if (
        len(members) != len(offsets)
        or len(documents) != len(offsets)
        or set(documents.values()) != set(offsets)
    ):
        raise ValueError("member mapping must be one-to-one")
    queries = []
    scopes = []
    for m in manifest:
        q = questions[m["ordinal"]]
        raw = VECTOR.pack(*m["vector"])
        if raw != VECTOR.pack(*q["a"]):
            raise ValueError("query vector mismatch")
        filt = q["filter"]
        if q["tenant"] != "public" and (
            not isinstance(filt, dict) or set(filt) != {"field", "equals"}
        ):
            raise ValueError("unsupported tenant predicate")
        scopes.append((q["tenant"], filt))
        queries.append(
            dict(
                ordinal=m["ordinal"],
                arrival_offset_ns=m.get("arrival_offset_ns", 0),
                vector=VECTOR.unpack(raw),
                eligible=[],
            )
        )

    seen = set()
    for path in files:
        with path.open() as stream:
            for line in stream:
                row = json.loads(line)
                # The public row is implicit. Only tenant overrides occur in views.
                for tenant, view in {"public": {}, **row["views"]}.items():
                    key = hashlib.sha256(
                        (tenant + "\0" + row["page"]).encode()
                    ).hexdigest()
                    if key not in documents:
                        continue
                    member = documents[key]
                    off = offsets[member]
                    if (
                        member in seen
                        or off < 0
                        or off % VECTOR.size
                        or packed[off : off + VECTOR.size] != VECTOR.pack(*row["a"])
                    ):
                        raise ValueError("duplicate member or mismatched source vector")
                    seen.add(member)
                    for query, (owner, predicate) in zip(queries, scopes):
                        if tenant == owner and (
                            tenant == "public"
                            or view.get(predicate["field"]) == predicate["equals"]
                        ):
                            query["eligible"].append(member)
    if len(seen) != len(members):
        raise ValueError("source membership incomplete")

    for q, m in zip(queries, manifest):
        ids = q["eligible"]
        ids.sort()
        if len(ids) != m["eligible"] or len(ids) < 100:
            raise ValueError("source scope differs from retained filter count")
        vector = q["vector"]
        norm = math.hypot(*vector)

        def distance(member):
            x = VECTOR.unpack_from(packed, offsets[member])
            similarity = sum(a * b for a, b in zip(x, vector)) / (norm * math.hypot(*x))
            if not math.isfinite(similarity):
                raise ValueError("invalid cosine")
            return -similarity, member

        q["oracle"] = heapq.nsmallest(100, ids, key=distance)
    return dict(members=sorted(members), queries=queries)


def db_inputs(fixture, questions, documents, directory):
    """Retain the original member order and compact, fixed-width DB keys."""
    keys = {ident: doc for doc, ident in documents.items()}
    if len(keys) != len(documents) or any(
        not re.fullmatch("[0-9a-f]{64}", doc) for doc in keys.values()
    ):
        raise ValueError("invalid source keys")
    scoped = [
        dict(q, tenant=questions[q["ordinal"]]["tenant"]) for q in fixture["queries"]
    ]
    directory.mkdir(mode=0o700)
    with (directory / "docids").open("xb") as out:
        for member, _ in fixture["members"]:
            out.write(keys[member].encode("ascii"))
    with (directory / "scoped.json").open("x") as out:
        json.dump(
            dict(fixture, queries=scoped), out, allow_nan=False, separators=(",", ":")
        )


def gates(trials):
    if [t["bits"] for t in trials] != [1, 4, 4, 1]:
        raise ValueError("expected a balanced 1/4/4/1 comparison")
    for t in trials:
        if any(t["cold"][k] != t["warm"][k] for k in ("ordered", "overlap")):
            raise ValueError("warm ranking changed")
    for i, j in ((0, 3), (1, 2)):
        if any(
            trials[i]["cold"][key] != trials[j]["cold"][key]
            for key in ("ordered", "overlap")
        ):
            raise ValueError("same-precision result changed between rebuilds")
    control, candidate = trials[0]["cold"]["overlap"], trials[1]["cold"]["overlap"]

    def wins(key):
        return max(trials[i]["cold"][key] for i in (1, 2)) < min(
            trials[i]["cold"][key] for i in (0, 3)
        )

    return dict(
        recall_at_100=[sum(v) / (100 * len(v)) for v in (control, candidate)],
        per_query_delta=[b - a for a, b in zip(control, candidate, strict=True)],
        recall_preserved=sum(candidate) >= sum(control),
        fewer_reads=wins("physical_reads"),
        faster_wave=wins("wave_s"),
        faster_slowest=wins("slowest_s"),
        five_seconds=max(trials[i]["cold"]["wave_s"] for i in (1, 2)) < 5,
    )


def compare_db(paths, plan):
    from passage_cold_wave import db_wave

    trials = []
    for path, bits in zip(paths, (1, 4, 4, 1), strict=True):
        text = path.read_text()
        builds = re.findall(r"passage_db_rebuild bits=(\d+) rows=(\d+) ns=(\d+)", text)
        sizes = re.findall(r"passage_db_rebuilt_bytes bytes=(\d+)", text)
        if (
            len(builds) != 1
            or int(builds[0][0]) != bits
            or len(sizes) != 1
            or min(int(sizes[0]), int(builds[0][1]), int(builds[0][2])) <= 0
        ):
            raise ValueError("invalid preparation receipt")
        cold, warm = [
            db_wave(path, plan, len(plan), warm=w, precision=bits)[2]
            for w in (False, True)
        ]
        if cold["concurrent_recovery_io"] != {"reads": 0, "bytes": 0}:
            raise ValueError("recovery was not paused")
        trials.append(
            dict(
                bits=bits,
                rows=int(builds[0][1]),
                build_s=int(builds[0][2]) / 1e9,
                index_bytes=int(sizes[0]),
                cold=cold,
                warm=warm,
            )
        )
    if len({t["rows"] for t in trials}) != 1:
        raise ValueError("population changed")
    return dict(gates=gates(trials), trials=trials)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "manifest",
        "questions",
        "members",
        "member_docs",
        "documents",
        "packed",
        "output",
    ):
        parser.add_argument(name, type=Path)
    parser.add_argument("--db-inputs", type=Path)
    args = parser.parse_args()
    docs = {}
    with args.member_docs.open() as stream:
        for line in stream:
            ident, doc = line.rstrip().split("\t")
            if doc in docs:
                raise ValueError("duplicate document")
            docs[doc] = int(ident)
    with (
        args.packed.open("rb") as stream,
        mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as packed,
    ):
        questions = [
            q
            for q in json.loads(args.questions.read_text())
            if q["phase"] == "after-schema-change"
        ]
        fixture = prepare(
            json.loads(args.manifest.read_text()),
            questions,
            json.loads(args.members.read_text())["members"],
            docs,
            sorted(args.documents.glob("*.jsonl")),
            packed,
        )
    with args.output.open("x") as out:
        json.dump(fixture, out, allow_nan=False, separators=(",", ":"))

    if args.db_inputs:
        db_inputs(fixture, questions, docs, args.db_inputs)
