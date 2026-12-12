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

"""Validate private four-bit HBC captures and emit synthetic refinement addresses."""

import argparse
import hashlib
import json
import re
from pathlib import Path


def rankings(lines):
    results = {}
    passed = 0
    for line in lines:
        passed += line.strip() == "1 passed; 0 skipped; 0 failed; 0 leaked."
        if not line.startswith("passage_db_recall "):
            continue
        f = dict(x.split("=", 1) for x in line.split()[1:])
        key = (int(f["ordinal"]), f["warm"])
        if (
            key in results
            or f["bits"] != "4"
            or not re.fullmatch(r"[0-9a-f]{64}", f["digest"])
            or not 0 <= int(f["overlap"]) <= 100
        ):
            raise ValueError("invalid or duplicate recall record")
        results[key] = (f["digest"], int(f["overlap"]))
    if passed != 1 or results.keys() != {
        (q, warm) for q in range(8) for warm in ("true", "false")
    }:
        raise ValueError("incomplete scoped recall evidence")
    for q in range(8):
        if results[q, "true"] != results[q, "false"]:
            raise ValueError("warm and cold order differ")
    return results


def plan(lines):
    leaves = [{} for _ in range(8)]
    planes = [{} for _ in range(8)]
    visits = [[] for _ in range(8)]
    totals = {}
    profiles = {}
    responses = set()
    slots = {}
    metadata = {}
    passed = 0
    for line in lines:
        passed += line.strip() == "1 passed; 0 skipped; 0 failed; 0 leaked."
        tag = line.split(" ", 1)[0]
        if tag not in {
            "passage_leaf",
            "passage_plane",
            "passage_refine",
            "passage_refine_total",
            "passage_frozen_query",
            "passage_frozen_phases",
        }:
            continue
        prefix, _, profile = line.partition(" profile=")
        f = dict(x.split("=", 1) for x in prefix.split()[1:])
        q = int(f["ordinal"])
        if not 0 <= q < 8:
            raise ValueError("unknown query")
        if tag == "passage_frozen_query":
            key = (q, f["warm"])
            if (
                key in responses
                or f["outcome"] != "ok"
                or key[1] not in ("true", "false")
            ):
                raise ValueError("bad response")
            responses.add(key)
        elif tag == "passage_frozen_phases":
            if f["warm"] == "false":
                if q in profiles:
                    raise ValueError("duplicate profile")
                profiles[q] = json.loads(profile)["hbc_native_leaf_scan_hits"]
        elif tag == "passage_refine_total":
            if q in totals or int(f["fallbacks"]):
                raise ValueError("duplicate or incomplete native scan")
            totals[q] = {k: int(f[k]) for k in ("refined", "scored", "reranked")}
            if (
                not 0 <= totals[q]["refined"] <= totals[q]["scored"]
                or totals[q]["reranked"] < 0
            ):
                raise ValueError("inconsistent score counts")
        else:
            posting = int(f["posting"])
            if tag == "passage_leaf":
                slot, size = int(f["slot"]), int(f["directory_rows"])
                if not 0 <= slot < size or posting in leaves[q]:
                    raise ValueError("invalid or repeated leaf")
                # Single-entry overlay directories have independent slot zeros.
                address = (size, slot, posting if size == 1 else 0)
                if slots.setdefault(address, posting) != posting:
                    raise ValueError("conflicting slot")
                leaves[q][posting] = address
            elif tag == "passage_plane":
                n = int(f["rows"])
                if (
                    n <= 0
                    or int(f["bits"]) != 4
                    or int(f["code_bytes"]) != n * 384
                    or int(f["factor_bytes"]) != n * 8
                    or posting in planes[q]
                    or metadata.setdefault(posting, n) != n
                ):
                    raise ValueError("inconsistent four-bit geometry")
                planes[q][posting] = n
            else:
                visits[q].append((posting, int(f["row"])))
    if passed != 1 or len(responses) != 16 or len(totals) != 8 or len(profiles) != 8:
        raise ValueError("incomplete run")
    if len(slots) != len(metadata) or set(slots.values()) != set(metadata):
        raise ValueError("ambiguous posting generation")
    # Model a compact immutable plane over the observed union only. Group by
    # directory and slot. Unvisited slots have unknown lengths and are omitted.
    bases = {}
    rows = 0
    for address in sorted(slots):
        p = slots[address]
        bases[p] = rows
        rows += metadata[p]
    queries = []
    for q in range(8):
        if (
            not leaves[q]
            or leaves[q].keys() != planes[q].keys()
            or len(leaves[q]) != profiles[q]
            or len(visits[q]) != totals[q]["refined"]
            or len(set(visits[q])) != len(visits[q])
        ):
            raise ValueError("profile and capture disagree")
        selected = []
        for p, r in visits[q]:
            if p not in planes[q] or not 0 <= r < planes[q][p]:
                raise ValueError("invalid refinement row")
            selected.append(bases[p] + r)
        queries.append(
            {
                "spans": [[bases[p], planes[q][p]] for p in leaves[q]],
                "selected": selected,
            }
        )
    return {"rows": rows, "queries": queries}, totals


def footprint(data, kib):
    size = kib * 1024
    selected = {row for q in data["queries"] for row in q["selected"]}
    touched = {
        offset // size for r in selected for offset in (r * 392, (r + 1) * 392 - 1)
    }
    total = data["rows"] * 392
    return {
        "kib": kib,
        "blocks": len(touched),
        "payload_bytes": total,
        "touched_bytes": sum(min(size, total - i * size) for i in touched),
    }


def validate_replay(directory, data, plan_digest):
    """Fail closed on missing modes, incorrect block coverage or cold leakage."""
    results = []
    for width, mode in (
        (8, "eager"),
        (8, "selective"),
        (1, "selective"),
        (8, "sparse"),
    ):
        for kib in (4, 16, 64, 256):
            trace = directory / f"replay-{width}-{mode}-{kib}.log"
            content = trace.read_text()
            if content.splitlines().count("All 1 tests passed.") != 1:
                raise ValueError(f"{trace}: failed or incomplete replay")
            identities = re.findall(r"^REFINE_PLAN (.+)$", content, re.MULTILINE)
            if identities != [f"sha256={plan_digest} column=refinement"]:
                raise ValueError(f"{trace}: plan identity or column differs")
            passes = re.findall(r"REFINE mode=([^\n]+)", content)
            if len(passes) != 2:
                raise ValueError(f"{trace}: expected cold and warm receipts")
            cases = []
            for i, warm in enumerate(("false", "true")):
                record = passes[i]
                fields = dict(x.split("=", 1) for x in ("mode=" + record).split())
                if (
                    fields.pop("mode") != mode
                    or fields.pop("warm") != warm
                    or int(fields.pop("callers")) != width
                    or int(fields.pop("kib")) != kib
                ):
                    raise ValueError(f"{trace}: mismatched replay")
                cases.append({k: int(v) for k, v in fields.items()})
            cold, warm = cases
            if mode == "eager":
                expected = data["rows"] * 392
            else:
                queries = data["queries"][:width]
                if mode == "sparse":
                    queries = [{"selected": q["selected"][:1]} for q in queries]
                expected = footprint({"queries": queries, "rows": data["rows"]}, kib)[
                    "touched_bytes"
                ]
            if (
                cold["checked"] != expected
                or cold["reads"] <= 0
                or cold["bytes"] < expected
                or warm["checked"]
                or warm["reads"]
                or warm["bytes"]
            ):
                raise ValueError(f"{trace}: inconsistent checks or physical reads")
            hashes = re.findall(r"^REFINE_HASH (.+)$", content, re.MULTILINE)
            if len(hashes) != 1:
                raise ValueError(f"{trace}: missing resident hash measurement")
            h = {k: int(v) for k, v in (x.split("=", 1) for x in hashes[0].split())}
            if h["bytes"] != expected:
                raise ValueError(f"{trace}: hash coverage differs")
            results.append(
                {
                    "mode": mode,
                    "width": width,
                    "kib": kib,
                    "cold": cold,
                    "warm": warm,
                    "hash": h,
                }
            )
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument(
        "reference", type=Path, help="successful uninstrumented 4-bit DB receipt"
    )
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--replays", type=Path, help="verify 16 paired logs against an existing plan"
    )
    args = parser.parse_args()
    lines = args.capture.read_text().splitlines()
    if rankings(lines) != rankings(args.reference.read_text().splitlines()):
        raise ValueError("ordered scoped rankings changed")
    data, totals = plan(lines)
    if args.replays:
        raw_plan = args.output.read_bytes()
        if json.loads(raw_plan) != data:
            raise ValueError("the existing plan differs from the captured decisions")
        print(
            json.dumps(
                validate_replay(
                    args.replays, data, hashlib.sha256(raw_plan).hexdigest()
                )
            )
        )
        raise SystemExit(0)
    with args.output.open("x") as dst:
        json.dump(data, dst, separators=(",", ":"))
    print(
        json.dumps(
            {
                "rows": data["rows"],
                "queries": totals,
                "unique_refined": len(
                    {i for q in data["queries"] for i in q["selected"]}
                ),
                "layouts": [footprint(data, k) for k in (4, 16, 64, 256)],
            }
        )
    )
