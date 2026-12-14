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

"""Build an on-host split quality fixture from frozen scoped HBC inputs."""

import argparse
import hashlib
import json
import math
import mmap
import os
import random
import re
import struct
from pathlib import Path

ROW = struct.Struct("<768f")


def prepare(plan, payload):
    questions = plan["queries"]
    if len(questions) != 8 or len({q["tenant"] for q in questions}) != 2:
        raise ValueError("expected eight scopes across two tenants")
    offsets = dict(plan["members"])
    if len(offsets) != len(plan["members"]) or len(payload) % ROW.size:
        raise ValueError("invalid source mapping")
    tenants = {}
    membership = {}
    for scope, q in enumerate(questions):
        owner = tenants.setdefault(q["tenant"], len(tenants))
        for member in q["eligible"]:
            offset = offsets[member]
            if offset < 0 or offset % ROW.size or offset + ROW.size > len(payload):
                raise ValueError("invalid offset")
            existing, mask = membership.get(member, (owner, 0))
            if existing != owner or mask & (1 << scope):
                raise ValueError("ambiguous scope membership")
            membership[member] = owner, mask | (1 << scope)

    # Keep only one row per distinct vector to avoid ambiguous ID ties.
    # Reserve query vectors before sampling, including across tenant copies.
    rng = random.Random(812)
    held = []
    seen = {hashlib.sha256(ROW.pack(*q["vector"])).digest() for q in questions}

    def take(ids, count):
        pool = sorted(ids)
        rng.shuffle(pool)
        result = []
        for member in pool:
            start = offsets[member]
            raw = payload[start : start + ROW.size]
            digest = hashlib.sha256(raw).digest()
            if digest in seen:
                continue
            seen.add(digest)
            vector = ROW.unpack(raw)
            norm = math.hypot(*vector)
            if not math.isfinite(norm) or not norm:
                raise ValueError("invalid vector")
            result.append((member, vector))
            if len(result) == count:
                return result
        raise ValueError("insufficient distinct vectors")

    for q in questions:
        held.append([v for _, v in take(q["eligible"], 8)])
    sample = take(membership, 4096)
    rows = [
        dict(vector=v, tenant=membership[i][0], scopes=membership[i][1])
        for i, v in sample
    ]
    norms = [math.hypot(*row["vector"]) for row in rows]
    probes = []
    for scope, q in enumerate(questions):
        owner = tenants[q["tenant"]]
        ids = [
            i
            for i, row in enumerate(rows)
            if row["tenant"] == owner and row["scopes"] & (1 << scope)
        ]
        if len(ids) < 100:
            raise ValueError("insufficient scoped rows")
        for j, v in enumerate([ROW.unpack(ROW.pack(*q["vector"])), *held[scope]]):
            norm = math.hypot(*v)
            if not math.isfinite(norm) or not norm:
                raise ValueError("invalid query")

            def score(i):
                return math.fsum(x * y for x, y in zip(v, rows[i]["vector"])) / (
                    norm * norms[i]
                )

            ranked = sorted(((-score(i), i) for i in ids))
            for k in (10, 100):
                if k < len(ranked) and ranked[k - 1][0] == ranked[k][0]:
                    raise ValueError("ambiguous oracle cutoff")
            probes.append(
                dict(
                    scope=scope,
                    tenant=owner,
                    held_out=j != 0,
                    vector=v,
                    oracle=[i for _, i in ranked[:100]],
                )
            )
    return dict(rows=rows, probes=probes)


def receipts(text, order, reuse, *, mutations=False):
    """Accept one complete fresh build plus its reopen, never a partial run."""
    if "1 passed; 0 skipped; 0 failed; 0 leaked." not in text or "FAIL (" in text:
        raise ValueError("failed benchmark")
    activations = text.count("split_reuse members=")
    if bool(activations) != reuse:
        raise ValueError("split activation mismatch")
    edits = re.findall(r"split_mutations [^\n]*", text)
    expected = [
        f"split_mutations pass={phase} moved_tenant=128 deleted=64 inserted=64 targeted=512"
        for phase in range(2)
    ]
    if edits != (expected if mutations else []):
        raise ValueError("wrong or incomplete mutation treatment")
    pattern = (
        r"split_quality order=(\d+) pass=(\d+) ordinal=(\d+) scope=(\d+) "
        r"tenant=(\d+) held_out=(true|false) hits10=(\d+) hits100=(\d+)"
    )
    rows = []
    for seed, phase, index, scope, tenant, held, at10, at100 in re.findall(
        pattern, text
    ):
        n = len(rows)
        if (int(seed), int(phase), int(index), int(scope), held == "true") != (
            order,
            n // 72,
            n % 72,
            (n % 72) // 9,
            n % 9 != 0,
        ):
            raise ValueError("unexpected probe order")
        row = (int(scope), int(tenant), held == "true", int(at10), int(at100))
        if row[1] not in (0, 1) or row[3] > 10 or row[4] > 100 or row[3] > row[4]:
            raise ValueError("invalid result")
        rows.append(row)
    if len(rows) != 144 or rows[:72] != rows[72:]:
        raise ValueError("incomplete or changed reopen")
    return activations, rows[:72]


def compare(pairs, *, mutations=False):
    if len(pairs) < 2:
        raise ValueError("need multiple insertion orders")
    result = {}
    baseline = None
    for seed, (exact, default) in pairs.items():
        a = receipts(exact, seed, False, mutations=mutations)[1]
        reused, b = receipts(default, seed, True, mutations=mutations)
        scopes = [x[:3] for x in a]
        if baseline is None:
            baseline = scopes
        if (
            baseline != scopes
            or [x[:3] for x in b] != scopes
            or len({x[1] for x in scopes}) != 2
        ):
            raise ValueError("unpaired scopes")
        result[seed] = {"reused": reused}
        for label, selector in [
            ("questions", lambda x: not x[2]),
            ("held_out_pages", lambda x: x[2]),
            *((f"scope_{scope}", lambda x, s=scope: x[0] == s) for scope in range(8)),
            *(
                (f"tenant_{tenant}", lambda x, t=tenant: x[1] == t)
                for tenant in range(2)
            ),
        ]:
            selected = [(x, y) for x, y in zip(a, b, strict=True) if selector(x)]
            result[seed][label] = dict(
                n=len(selected),
                **{
                    f"at{k}": [sum(pair[j][pos] for pair in selected) for j in (0, 1)]
                    for pos, k in ((3, 10), (4, 100))
                },
            )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scoped", type=Path)
    parser.add_argument("payload", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    with (
        args.payload.open("rb") as stream,
        mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as data,
    ):
        fixture = prepare(json.loads(args.scoped.read_bytes()), data)
    with os.fdopen(
        os.open(args.out, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
    ) as output:
        json.dump(fixture, output, separators=(",", ":"), allow_nan=False)
    print(
        "rows",
        len(fixture["rows"]),
        "probes",
        len(fixture["probes"]),
        "eligible",
        [sum(bool(r["scopes"] & (1 << i)) for r in fixture["rows"]) for i in range(8)],
    )
