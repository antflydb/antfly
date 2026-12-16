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

"""Build a public 768-dimensional exact-rerank workload from qualification aggregates."""

import argparse
import json
import os
import random
import struct
from collections import defaultdict
from contextlib import ExitStack, nullcontext
from pathlib import Path

COUNTS = (521, 376, 899, 871, 737, 854, 612, 896)
UNIQUE = 5307
VECTOR = struct.Struct("<768f")
POSTING_ROWS = 128


# Membership of the eight opening shortlists, aggregated without document IDs.
OPENING_MEMBERSHIP = (
    ((0,), 373),
    ((0, 2), 148),
    ((1,), 373),
    ((1, 5), 148),
    ((2,), 724),
    ((3,), 789),
    ((4,), 503),
    ((5,), 724),
    ((6,), 789),
    ((7,), 449),
)


def opening_queries(rng, rows):
    shuffled = rows.copy()
    rng.shuffle(shuffled)
    vectors = [[rng.uniform(-1, 1) for _ in range(768)] for _ in range(2)]
    queries = [
        {"ordinal": i, "vector": vectors[int(i >= 2)], "rows": []} for i in range(8)
    ]
    cursor = 0
    for ordinals, count in OPENING_MEMBERSHIP:
        members = shuffled[cursor : cursor + count]
        for ordinal in ordinals:
            queries[ordinal]["rows"].extend(members)
        cursor += count
    assert cursor == len(rows)
    for query in queries:
        rng.shuffle(query["rows"])
    return queries


def mixed_queries(rng, rows):
    cursor = 0
    queries = []
    for ordinal, count in enumerate(COUNTS):
        # Distribute the 459 cross-query repeats over the last seven readers.
        repeats = 0 if ordinal == 0 else 65 + (ordinal <= 4)
        selected = rng.sample(range(cursor), repeats)
        selected.extend(range(cursor, cursor + count - repeats))
        cursor += count - repeats
        rng.shuffle(selected)
        queries.append(
            {
                "ordinal": ordinal,
                "vector": [rng.uniform(-1, 1) for _ in range(768)],
                "rows": [rows[i] for i in selected],
            }
        )
    assert cursor == UNIQUE
    return queries


def opening_payload_partners(queries):
    membership = defaultdict(list)
    for q in queries:
        for row in q["rows"]:
            membership[row["id"]].append(q["ordinal"])
    groups = defaultdict(list)
    for ident, ordinals in sorted(membership.items()):
        groups[tuple(ordinals)].append(ident)
    partners = {}
    for left, right, count in (
        ((0,), (1,), 373),
        ((0, 2), (1, 5), 148),
        ((2,), (5,), 723),
        ((3,), (6,), 789),
    ):
        for source, duplicate in zip(
            groups[left][:count], groups[right][:count], strict=True
        ):
            partners[duplicate] = source
    if len(partners) != 2033:
        raise ValueError("unexpected opening payload membership")
    return partners


def share_opening_payloads(queries, rows, native, packed):
    partners = opening_payload_partners(queries)
    with ExitStack() as stack:
        files = [(stack.enter_context(native.open("r+b")), "offset")]
        if packed != native:
            files.append((stack.enter_context(packed.open("r+b")), "packed_offset"))
        for f, field in files:
            for duplicate, source in partners.items():
                f.seek(rows[source][field])
                data = f.read(VECTOR.size)
                if len(data) != VECTOR.size:
                    raise ValueError("short source vector")
                f.seek(rows[duplicate][field])
                f.write(data)
            f.flush()
            os.fsync(f.fileno())
    # Both plans keep each member's original ID and authoritative oracle
    # offset. Only the physical address consumed by the native scorer changes.
    return [
        dict(
            q,
            rows=[
                dict(row, offset=rows[partners.get(row["id"], row["id"])]["offset"])
                for row in q["rows"]
            ],
        )
        for q in queries
    ]


def write_packed_generation(path, rows, source, population, rng):
    """Place sampled payloads in a generation-sized file without using query order."""
    if population <= 0:
        raise ValueError("packed generation size must be positive")
    members = {}
    unique = {}
    with source.open("rb") as original:
        for row in rows:
            original.seek(row["packed_offset"])
            raw = original.read(VECTOR.size)
            if len(raw) != VECTOR.size:
                raise ValueError("short reference payload")
            members[row["id"]] = unique.setdefault(raw, len(unique))
    if population < len(unique):
        raise ValueError("packed generation cannot hold all distinct payloads")
    slots = rng.sample(range(population), len(unique))
    selected = dict(zip(slots, unique, strict=True))
    # The other slots represent unsampled finite float32 vectors. Materialize
    # them so sparse-file holes cannot make the physical I/O trial cheaper.
    finite = bytes(x & 0xBF for x in range(256))
    with path.open("xb") as output:
        for slot in range(population):
            raw = selected.get(slot)
            if raw is None:
                raw = bytearray(rng.randbytes(VECTOR.size))
                raw[3::4] = raw[3::4].translate(finite)
                struct.pack_into("<f", raw, 0, float(slot + 2))
            output.write(raw)
        output.flush()
        os.fsync(output.fileno())
    return {
        member: slots[representative] * VECTOR.size
        for member, representative in members.items()
    }


def generate(
    path,
    seed,
    *,
    packed_copy=False,
    wave="mixed",
    opening_payload_sharing=False,
    packed_generation_payloads=None,
):
    if packed_generation_payloads is not None and not (
        packed_copy and opening_payload_sharing
    ):
        raise ValueError(
            "packed generation requires a separate oracle and the opening sharing fixture"
        )
    if opening_payload_sharing and wave != "opening":
        raise ValueError("payload sharing requires the opening wave")
    rng = random.Random(seed)
    path.mkdir(parents=True, exist_ok=False)
    unique = sum(n for _, n in OPENING_MEMBERSHIP) if wave == "opening" else UNIQUE
    positions = list(range(unique))
    rng.shuffle(positions)
    native = path / "vectors.f32"
    packed = path / "packed.f32" if packed_copy else native
    rows = []
    with (
        native.open("xb") as f,
        packed.open("xb") if packed_copy else nullcontext() as out,
    ):
        for member, pos in enumerate(positions):
            offset = pos * 16384 + rng.randrange(1024) * 4
            f.seek(offset)
            data = VECTOR.pack(*(rng.uniform(-1, 1) for _ in range(768)))
            f.write(data)
            packed_offset = offset
            if out is not None:
                packed_offset = out.tell()
                out.write(data)
            rows.append(
                {
                    "id": member,
                    "file": 1,
                    "offset": offset,
                    "packed_offset": packed_offset,
                }
            )
        f.flush()
        os.fsync(f.fileno())
        if out is not None:
            out.flush()
            os.fsync(out.fileno())
    if packed_copy:
        for member, row in enumerate(rows):
            row["leaf"] = 1 + member // POSTING_ROWS
            row["slot"] = member % POSTING_ROWS
        (path / "members.json").write_text(
            json.dumps(
                {
                    "postings": sorted({row["leaf"] for row in rows}),
                    "members": [[row["id"], row["packed_offset"]] for row in rows],
                }
            )
        )
    queries = (
        opening_queries(rng, rows) if wave == "opening" else mixed_queries(rng, rows)
    )
    paths = [str(packed.resolve()), str(native.resolve())]
    layouts = [("", queries)]
    if opening_payload_sharing:
        layouts.append(
            ("shared-", share_opening_payloads(queries, rows, native, packed))
        )
    generation = path / "generation.f32"
    if packed_generation_payloads is not None:
        offsets = write_packed_generation(
            generation, rows, packed, packed_generation_payloads, rng
        )
        layouts.append(
            (
                "packed-",
                [
                    dict(
                        q,
                        rows=[
                            dict(
                                row, file=0, offset=0, packed_offset=offsets[row["id"]]
                            )
                            for row in q["rows"]
                        ],
                    )
                    for q in queries
                ],
            )
        )
    for prefix, wave_queries in layouts:
        for name, sample in (
            ("broad", wave_queries),
            ("sparse", [dict(q, rows=q["rows"][:1]) for q in wave_queries]),
        ):
            (path / (prefix + name + ".json")).write_text(
                json.dumps(
                    {
                        "paths": [str(generation.resolve())]
                        if prefix == "packed-"
                        else paths,
                        "queries": sample,
                    }
                )
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--seed", type=int, default=2067)
    parser.add_argument(
        "--packed-copy",
        action="store_true",
        help="also write densely packed identical vectors for certified rerank analysis",
    )
    parser.add_argument("--wave", choices=("mixed", "opening"), default="mixed")
    parser.add_argument(
        "--opening-payload-sharing",
        action="store_true",
        help="reproduce byte-identical members and also emit shared-location controls",
    )
    parser.add_argument(
        "--packed-generation-payloads",
        type=int,
        help="materialize this many distinct vectors for a packed-layout control",
    )
    args = parser.parse_args()
    generate(
        args.output,
        args.seed,
        packed_copy=args.packed_copy,
        wave=args.wave,
        opening_payload_sharing=args.opening_payload_sharing,
        packed_generation_payloads=args.packed_generation_payloads,
    )
