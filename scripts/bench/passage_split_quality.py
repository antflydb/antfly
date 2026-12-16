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


def boundary_ties(ranked, k):
    """Return all tied IDs only when a tie straddles the exact cutoff."""
    if len(ranked) <= k or ranked[k - 1][0] != ranked[k][0]:
        return []
    return [i for score, i in ranked if score == ranked[k][0]]


def prepare(plan, payload, *, duplicate_sample=False):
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

    # Reserve query vectors before sampling, including across tenant copies.
    # The larger sample preserves repeated payloads under distinct identities.
    rng = random.Random(812)
    held = []
    seen = {hashlib.sha256(ROW.pack(*q["vector"])).digest() for q in questions}

    def take(ids, count, *, allow_duplicates=False):
        pool = sorted(ids)
        rng.shuffle(pool)
        result = []
        for member in pool:
            start = offsets[member]
            raw = payload[start : start + ROW.size]
            digest = hashlib.sha256(raw).digest()
            if digest in seen:
                continue
            if not allow_duplicates:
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
    sample = take(
        membership,
        16384 if duplicate_sample else 4096,
        allow_duplicates=duplicate_sample,
    )
    rows = [
        dict(vector=v, tenant=membership[i][0], scopes=membership[i][1])
        for i, v in sample
    ]
    return label_sample(rows, questions, tenants, held, duplicate_sample)


def synthetic(copies, *, mirrored=False):
    """Deterministic duplicate stress fixture independent of private source files."""
    if not 1 <= copies <= 512:
        raise ValueError("copies must be in [1, 512]")
    rng = random.Random(8135)

    def unit():
        raw = [rng.uniform(-1, 1) for _ in range(768)]
        length = math.hypot(*raw)
        return ROW.unpack(ROW.pack(*(x / length for x in raw)))

    questions = [dict(tenant=s % 2, vector=unit()) for s in range(8)]
    rows = []
    for scope in range(8):
        for i in range(512):
            if i % copies == 0:
                vector = unit()
            rows.append(dict(tenant=scope % 2, scopes=1 << scope, vector=vector))
    if mirrored:
        # Give each tenant the same vector distribution and query, but
        # separate document keys. A foreign hit can have the perfect score.
        for scope in range(1, 8, 2):
            questions[scope]["vector"] = questions[scope - 1]["vector"]
            for i in range(scope * 512, (scope + 1) * 512):
                rows[i]["vector"] = rows[i - 512]["vector"]
    rng.shuffle(rows)
    return label_sample(rows, questions, [0, 1], [[] for _ in questions], True)


def label_sample(rows, questions, tenants, held, duplicate_sample):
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
            ties = {
                f"ties{k}": group
                for k in (10, 100)
                if (group := boundary_ties(ranked, k))
            }
            if not duplicate_sample and ties:
                raise ValueError("ambiguous oracle cutoff")
            probes.append(
                dict(
                    scope=scope,
                    tenant=owner,
                    held_out=j != 0,
                    vector=v,
                    oracle=[i for _, i in ranked[:100]],
                    **ties,
                )
            )
    return dict(rows=rows, probes=probes)


def expand_questions(fixture, scoped, queries):
    """Map the frozen workload to existing predicates, then recompute exact top-k."""
    queries = [q for q in queries if q["phase"] == "after-schema-change"]
    if len(queries) != 408 or len({ROW.pack(*q["a"]) for q in queries}) != 90:
        raise ValueError("incomplete frozen workload")

    def predicate(q):
        return q["tenant"], json.dumps(q["filter"], sort_keys=True)

    masks = {}
    rows = fixture["rows"]
    for i, sample in enumerate(scoped["queries"]):
        if not 0 <= sample["ordinal"] < len(queries):
            raise ValueError("invalid anchor ordinal")
        original = queries[sample["ordinal"]]
        probe = fixture["probes"][9 * i]
        if (
            sample["tenant"] != original["tenant"]
            or ROW.pack(*sample["vector"]) != ROW.pack(*original["a"])
            or ROW.pack(*sample["vector"]) != ROW.pack(*probe["vector"])
            or probe["scope"] != i
            or probe["held_out"]
        ):
            raise ValueError("scope anchor mismatch")
        ids = [j for j, row in enumerate(rows) if row["scopes"] & (1 << i)]
        owner = probe["tenant"]
        if len(ids) < 100 or any(rows[j]["tenant"] != owner for j in ids):
            raise ValueError("invalid predicate membership")
        key = predicate(original)
        if key in masks and masks[key][1:] != (owner, ids):
            raise ValueError("inconsistent masks for one predicate")
        masks.setdefault(key, (i, owner, ids))

    norms = [math.hypot(*row["vector"]) for row in rows]
    if any(not math.isfinite(n) or not n for n in norms):
        raise ValueError("invalid member norm")
    indexed = {ROW.pack(*r["vector"]) for r in rows}
    probes = []
    for q in queries:
        if predicate(q) not in masks:
            raise ValueError("unrepresented predicate")
        scope, owner, ids = masks[predicate(q)]
        raw = ROW.pack(*q["a"])
        v = ROW.unpack(raw)
        norm = math.hypot(*v)
        if raw in indexed or not math.isfinite(norm) or not norm:
            raise ValueError("invalid or indexed question")

        def score(j):
            return math.fsum(x * y for x, y in zip(v, rows[j]["vector"])) / (
                norm * norms[j]
            )

        ranked = sorted((-score(j), j) for j in ids)
        ties = {
            f"ties{k}": group for k in (10, 100) if (group := boundary_ties(ranked, k))
        }
        probes.append(
            dict(
                scope=scope,
                tenant=owner,
                held_out=False,
                vector=v,
                oracle=[j for _, j in ranked[:100]],
                **ties,
            )
        )
    return dict(rows=rows, probes=probes)


def fixture_digest(text):
    [digest] = re.findall(r"split_quality_fixture sha256=([0-9a-f]{64})$", text, re.M)
    return digest


ROUTE_MODES = ("batch_route", "guard_route", "representative_route", "all_groups")


def route_budget(text, diagnostic):
    """Count requested prefix vectors. Device reads may be shared or cached."""
    records = re.findall(
        r"split_route_budget members=(\d+) groups=(\d+) prefix=(\d+) requested=(\d+)(?=\n|$)",
        text,
    )
    activations = re.findall(
        r"split_reuse members=(\d+) decoded=(\d+) exact_suffix=(\d+)(?=\n|$)", text
    )
    if (
        diagnostic not in ROUTE_MODES
        or not activations
        or len(activations) != text.count("split_reuse ")
        or len(records) != text.count("split_route_budget ")
        or len(records) != len(activations)
    ):
        raise ValueError("missing routing budget")
    total = requested = triggered = 0
    for record, activation in zip(records, activations, strict=True):
        members, groups, prefix, reads = map(int, record)
        n, decoded, suffix = map(int, activation)
        if not (
            0 < groups <= members == n == prefix + suffix and 0 < prefix == decoded < n
        ):
            raise ValueError("invalid routing population")
        active = diagnostic == "all_groups" or (
            diagnostic != "batch_route" and 4 * (members - groups) >= members
        )
        if not active and reads:
            raise ValueError("unexpected routing load")
        if active:
            triggered += 1
            if diagnostic == "guard_route" and reads != prefix:
                raise ValueError("partial exact routing")
            if diagnostic in ("representative_route", "all_groups") and not (
                max(0, groups - suffix) <= reads <= min(prefix, groups - 1)
            ):
                raise ValueError("invalid representative count")
        total += prefix
        requested += reads
    return dict(activated=triggered, prefix=total, requested=requested)


def matching_budget(text):
    """Check complete-row representatives separately from extended-code groups."""
    reused = re.findall(
        r"split_reuse members=(\d+) decoded=(\d+) exact_suffix=(\d+)(?=\n|$)", text
    )
    matching = re.findall(
        r"split_matching members=(\d+) guarded=(true|false) groups=(\d+) prefix=(\d+) requested=(\d+)(?=\n|$)",
        text,
    )
    if (
        not reused
        or len(reused) != text.count("split_reuse ")
        or len(reused) != len(matching)
        or text.count("split_matching ") != len(matching)
    ):
        raise ValueError("incomplete matching receipts")
    triggered = total = requested = 0
    for activation, record in zip(reused, matching, strict=True):
        count, decoded, suffix = map(int, activation)
        members, guarded, groups, prefix, reads = record
        members, groups, prefix, reads = map(int, (members, groups, prefix, reads))
        if not (
            0 < groups <= members == count == decoded + suffix
            and 0 < prefix == decoded < count
        ):
            raise ValueError("invalid matching population")
        if guarded == "true":
            triggered += 1
            if not max(0, groups - suffix) <= reads <= min(prefix, groups - 1):
                raise ValueError("impossible matching count")
        elif reads or members != groups:
            raise ValueError("inactive guard requested vectors")
        total += prefix
        requested += reads
    return dict(activated=triggered, prefix=total, requested=requested)


def receipts(
    text, order, reuse, *, mutations=False, probes=None, diagnostic=None, effort=None
):
    """Accept one complete fresh build plus its reopen, never a partial run."""
    if effort not in (None, 0.55):
        raise ValueError("unsupported split effort")
    markers = re.findall(r"split_effort[^\n]*", text)
    if markers != ([] if effort is None else ["split_effort value=0.55"]):
        raise ValueError("unexpected or missing split effort")
    count = 72 if probes is None else len(probes)
    if count < 8:
        raise ValueError("incomplete probe plan")
    summaries = re.findall(r"^\d+ passed; .*leaked\.$", text, re.M)
    if summaries != ["1 passed; 0 skipped; 0 failed; 0 leaked."] or "FAIL (" in text:
        raise ValueError("failed benchmark")
    activations = text.count("split_reuse members=")
    if bool(activations) != reuse:
        raise ValueError("split activation mismatch")
    if diagnostic is not None and (
        not reuse
        or diagnostic
        not in (
            "exact_route",
            "fresh_children",
            "uniform_route",
            "unguarded_route",
            "matching_rows",
            *ROUTE_MODES,
        )
    ):
        raise ValueError("invalid split diagnostic")
    if diagnostic == "matching_rows":
        matching_budget(text)
    elif "split_matching " in text:
        raise ValueError("unexpected matching diagnostic")
    if diagnostic in ROUTE_MODES:
        route_budget(text, diagnostic)
    elif "split_route_budget " in text:
        raise ValueError("unexpected routing experiment")
    markers = re.findall(r"split_diagnostic ([^\n]*)", text)
    if markers != ([] if diagnostic is None else [diagnostic] * activations):
        raise ValueError("wrong or incomplete split diagnostic")
    if "split_exact_routing" in text:
        guarded_routing(text, diagnostic=diagnostic)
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
        expected_phase, ordinal = divmod(n, count)
        if (int(seed), int(phase), int(index)) != (order, expected_phase, ordinal):
            raise ValueError("unexpected probe order")
        row = (int(scope), int(tenant), held == "true", int(at10), int(at100))
        if probes is None:
            if (row[0], row[2]) != (ordinal // 9, ordinal % 9 != 0):
                raise ValueError("unexpected probe scope")
        else:
            p = probes[ordinal]
            if row[:3] != (p["scope"], p["tenant"], p["held_out"]):
                raise ValueError("probe differs from frozen plan")
        if row[1] not in (0, 1) or row[3] > 10 or row[4] > 100 or row[3] > row[4]:
            raise ValueError("invalid result")
        rows.append(row)
    if (
        len(rows) != 2 * count
        or text.count("split_quality order=") != len(rows)
        or rows[:count] != rows[count:]
    ):
        raise ValueError("incomplete or changed reopen")
    return activations, rows[:count]


def ordered_digests(text, seed, count):
    """Require one physical-ID digest per checked probe before and after reopen."""
    found = re.findall(
        r"^split_rank order=(\d+) pass=([01]) ordinal=(\d+) sha256=([a-f0-9]{64})$",
        text,
        re.M,
    )
    if count < 1 or len(found) != 2 * count or text.count("split_rank ") != len(found):
        raise ValueError("incomplete ordered ranking proof")
    result = []
    for index, (order, phase, ordinal, digest) in enumerate(found):
        if int(order) != seed or (int(phase), int(ordinal)) != divmod(index, count):
            raise ValueError("misordered ranking proof")
        result.append(digest)
    if result[:count] != result[count:]:
        raise ValueError("changed ordered ranking on reopen")
    return result[:count]


def guarded_routing(text, *, diagnostic=None):
    """Count logical prefix requests for guarded splits, excluding fresh rows."""
    events = re.findall(r"(?:split_reuse members=|split_exact_routing)[^\n]*", text)
    members = prefix = requested = guarded = eligible = 0
    for event in events:
        row = re.fullmatch(
            r"split_reuse members=(\d+) decoded=(\d+) exact_suffix=(\d+)", event
        )
        if row:
            members, decoded, suffix = map(int, row.groups())
            if not (0 < decoded < members == decoded + suffix):
                raise ValueError("invalid split population")
            prefix += decoded
            eligible += 1
        elif (
            members
            and diagnostic is None
            and event == f"split_exact_routing members={members}"
        ):
            guarded += 1
            requested += decoded
            members = 0
        else:
            raise ValueError("invalid exact routing fallback")
    return {
        "eligible": eligible,
        "guarded": guarded,
        "prefix": prefix,
        "requested": requested,
    }


def paired_observations(pairs, mutations, probes, diagnostic, efforts=(None, None)):
    if len(pairs) < 2:
        raise ValueError("need multiple insertion orders")
    baseline = None
    fixture = None
    for seed, (exact, candidate) in pairs.items():
        digest = fixture_digest(exact)
        if fixture is None:
            fixture = digest
        if fixture != digest or fixture_digest(candidate) != fixture:
            raise ValueError("unpaired quality fixtures")
        a = receipts(
            exact, seed, False, mutations=mutations, probes=probes, effort=efforts[0]
        )[1]
        reused, b = receipts(
            candidate,
            seed,
            True,
            mutations=mutations,
            probes=probes,
            diagnostic=diagnostic,
            effort=efforts[1],
        )
        scopes = [x[:3] for x in a]
        if baseline is None:
            baseline = scopes
        if (
            baseline != scopes
            or [x[:3] for x in b] != scopes
            or len({x[1] for x in scopes}) != 2
        ):
            raise ValueError("unpaired scopes")
        yield seed, reused, a, b


def compare(pairs, *, mutations=False, probes=None, diagnostic=None):
    result = {}
    for seed, reused, a, b in paired_observations(pairs, mutations, probes, diagnostic):
        result[seed] = {"reused": reused}
        if diagnostic:
            result[seed]["diagnostic"] = diagnostic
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


def clustered_recall(
    pairs,
    probes,
    *,
    mutations=False,
    draws=20000,
    diagnostic=None,
    efforts=(None, None),
):
    """Resample whole question vectors, preserving orders and variant weights."""
    groups = {}
    for i, p in enumerate(probes):
        if p["held_out"]:
            raise ValueError("expected question-only probes")
        groups.setdefault(ROW.pack(*p["vector"]), []).append(i)
    if len(groups) < 2 or draws < 100:
        raise ValueError("insufficient clusters or draws")
    arms = [
        (a, b)
        for _, _, a, b in paired_observations(
            pairs, mutations, probes, diagnostic, efforts
        )
    ]
    result = {}
    label = diagnostic or ("reuse" if efforts[1] is not None else "default")
    for k, pos in ((10, 3), (100, 4)):
        totals = [
            [sum(pair[j][i][pos] for pair in arms) for i in range(len(probes))]
            for j in range(2)
        ]
        clusters = [
            (sum(totals[1][i] - totals[0][i] for i in ids), len(ids))
            for ids in groups.values()
        ]
        rng = random.Random(8135)
        scale = 100 / (k * len(arms))
        deltas = []
        for _ in range(draws):
            sample = rng.choices(clusters, k=len(clusters))
            hits, count = zip(*sample)
            deltas.append(scale * sum(hits) / sum(count))
        deltas.sort()
        result[k] = dict(
            questions=len(groups),
            declined=sum(h < 0 for h, _ in clusters),
            exact_pct=scale * sum(totals[0]) / len(probes),
            **{f"{label}_pct": scale * sum(totals[1]) / len(probes)},
            **(
                {"efforts": [0.5 if x is None else x for x in efforts]}
                if efforts != (None, None)
                else {}
            ),
            paired_pp_95=[deltas[draws // 40], deltas[draws - 1 - draws // 40]],
        )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scoped", type=Path, nargs="?")
    parser.add_argument("payload", type=Path, nargs="?")
    parser.add_argument(
        "--synthetic-copies",
        type=int,
        help="generate 4,096 synthetic rows with this many copies per payload",
    )
    parser.add_argument("out", type=Path)
    parser.add_argument("--questions", type=Path, help="full archive queries.json")
    parser.add_argument(
        "--duplicate-sample",
        action="store_true",
        help="sample 16,384 members without deduplicating vectors",
    )
    parser.add_argument(
        "--mirror-tenants",
        action="store_true",
        help="pair equal synthetic payloads and queries across distinct tenants",
    )
    args = parser.parse_args()
    if args.mirror_tenants and args.synthetic_copies is None:
        parser.error("--mirror-tenants requires --synthetic-copies")
    if args.duplicate_sample and not args.questions:
        parser.error("--duplicate-sample requires --questions")
    if args.synthetic_copies is not None:
        if args.scoped or args.payload or args.questions:
            parser.error("synthetic mode accepts only the output path")
        fixture = synthetic(args.synthetic_copies, mirrored=args.mirror_tenants)
    else:
        if not args.scoped or not args.payload:
            parser.error("supply scoped and payload files or --synthetic-copies")
        with (
            args.payload.open("rb") as stream,
            mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as data,
        ):
            scoped = json.loads(args.scoped.read_bytes())
            fixture = prepare(scoped, data, duplicate_sample=args.duplicate_sample)
            if args.questions:
                fixture = expand_questions(
                    fixture, scoped, json.loads(args.questions.read_bytes())
                )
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
