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

"""Validate and summarize the matched six-filter Zig fixture from stdin."""

import json
import math
import statistics
import sys


def events(lines, name):
    return [json.loads(s.split(name + " ", 1)[1]) for s in lines if name + " {" in s]


def summarize(rows):
    n = len(rows)
    fields = (
        "positions",
        "hits",
        "ranges",
        "windows",
        "leaves",
        "reranked",
        "resolution_ns",
        "hbc_ns",
        "leaf_lookup_ns",
        "leaf_score_ns",
        "artifact_ns",
        "rerank_ns",
        "projection_ns",
        "constraint_docs_ns",
    )
    for row in rows:
        w = row["work"]
        if (
            any(type(w[k]) is not int or w[k] < 0 for k in fields)
            or not w["positions"]
            or not w["leaves"]
            or w["windows"] > w["positions"]
            or w["hits"] + w["ranges"] > w["positions"]
            or type(row["us"]) is not int
            or row["us"] <= 0
        ):
            raise ValueError("invalid filter measurements")
    counts = {
        k: sum(r["work"][k] for r in rows) for k in fields if not k.endswith("_ns")
    }
    counts["other"] = counts["positions"] - counts["hits"] - counts["ranges"]

    def times(vals):
        return {
            "mean_us": statistics.mean(vals),
            "p50_us": statistics.median(vals),
            "p95_us": sorted(vals)[math.ceil(len(vals) * 0.95) - 1],
        }

    # A fully populated cache can hide the first lookup in an overall p95.
    misses = [r for r in rows if r["work"]["positions"] > r["work"]["hits"]]
    return {
        "requests": n,
        "miss_requests": len(misses),
        "on_miss": {
            "elapsed": times([r["us"] for r in misses]),
            "resolution": times([r["work"]["resolution_ns"] / 1000 for r in misses]),
            "hbc": times([r["work"]["hbc_ns"] / 1000 for r in misses]),
        }
        if misses
        else None,
        "positions_and_work": counts,
        "elapsed": times([r["us"] for r in rows]),
        "stages": {
            k[:-3]: times([r["work"][k] / 1000 for r in rows])
            for k in fields
            if k.endswith("_ns")
        },
    }


def analyze(lines):
    transitions = events(lines, "memory_transition")
    (truth,) = events(lines, "memory_transition_truth")
    phases = ["indexed", "idle", "intervention"] + ["reopened", "warm"] * 4
    samples = events(lines, "memory_layout")
    n = truth["queries"]
    if (
        not 0 < n <= 512
        or n % 6
        or len(samples) != n * len(phases)
        or [t["phase"] for t in transitions] != phases
        or any(t["queries"] != n for t in transitions)
        or len({t["ordered"] for t in transitions}) != 1
        or truth["total"] != 10 * n
        or not 0 <= truth["matches"] <= truth["total"]
    ):
        raise ValueError("incomplete fixture or ordered results changed")
    initial = samples[0]["cursor"]
    layout = samples[0]["layout"]
    if layout not in ("replicated", "matched") or type(initial) is not bool:
        raise ValueError("unexpected layout or cursor")
    out = []
    for i, phase in enumerate(phases):
        rows = samples[i * n : (i + 1) * n]
        cursor = not initial if 5 <= i < 9 else initial
        reverse = i >= 7
        if any(
            r["phase"] != phase
            or r["layout"] != layout
            or r["query"] != j
            or r["reverse"] is not reverse
            or r["cursor"] is not cursor
            for j, r in enumerate(rows)
        ):
            raise ValueError("unexpected order or cursor")
        p95 = sorted(r["us"] for r in rows)[math.ceil(n * 0.95) - 1]
        if p95 != transitions[i]["p95_us"]:
            raise ValueError("inconsistent latency counters")
        process = {
            k: transitions[i][k]
            for k in (
                "read_bytes",
                "major_faults",
                "minor_faults",
                "anon_before",
                "anon_after",
            )
        }
        if any(
            v is not None and (type(v) is not int or v < 0) for v in process.values()
        ):
            raise ValueError("invalid process counters")
        out.append(
            dict(
                phase=phase,
                cursor=cursor,
                reverse=reverse,
                p95_us=p95,
                process=process,
                **{
                    kind: summarize(
                        [row for j, row in enumerate(rows) if (j % 6 < 4) == triple]
                    )
                    for kind, triple in (("triple", True), ("pair", False))
                },
            )
        )
    if len({r["work"]["positions"] for r in samples}) != 1:
        raise ValueError("different filter cardinalities")
    closed = events(lines, "memory_cycle")[-1]
    if closed["phase"] != "closed" or closed["live"] or closed["blocks"]:
        raise ValueError("missing clean shutdown")
    return {
        "layout": layout,
        "recall_at_10": truth["matches"] / truth["total"],
        "queries": n,
        "passes": out,
    }


if __name__ == "__main__":
    print(json.dumps(analyze(sys.stdin.readlines()), allow_nan=False))
