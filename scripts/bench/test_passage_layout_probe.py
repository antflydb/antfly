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

import json
import unittest

from passage_layout_probe import analyze


def sample():
    n = 12
    lines = []

    def emit(name, row):
        lines.append("memory_" + name + " " + json.dumps(row))

    for i, phase in enumerate(
        ["indexed", "idle", "intervention"] + ["reopened", "warm"] * 4
    ):
        for q in range(n):
            emit(
                "layout",
                {
                    "layout": "replicated",
                    "phase": phase,
                    "query": q,
                    "cursor": 5 <= i < 9,
                    "reverse": i >= 7,
                    "us": 100 + q,
                    "work": {
                        "positions": 50,
                        "hits": 25,
                        "ranges": 10,
                        "windows": 50,
                        "leaves": 10,
                        "reranked": 25,
                        "resolution_ns": 850,
                        "hbc_ns": 7000,
                        "leaf_lookup_ns": 200,
                        "leaf_score_ns": 40,
                        "artifact_ns": 1100,
                        "rerank_ns": 1200,
                        "projection_ns": 150,
                        "constraint_docs_ns": 180,
                    },
                },
            )
        emit(
            "transition",
            {
                "phase": phase,
                "queries": n,
                "ordered": "same",
                "p95_us": 111,
                "read_bytes": 4096,
                "major_faults": 1,
                "minor_faults": 3,
                "anon_before": None,
                "anon_after": None,
            },
        )
    emit("transition_truth", {"queries": n, "matches": 90, "total": 120})
    emit("cycle", {"phase": "closed", "live": 0, "blocks": 0})
    return lines


class LayoutProbe(unittest.TestCase):
    def test_aggregate_same_filter_work(self):
        r = analyze(sample())
        self.assertEqual(r["recall_at_10"], 0.75)
        p = r["passes"][-1]
        self.assertTrue(p["reverse"])
        self.assertEqual(p["process"]["read_bytes"], 4096)
        self.assertFalse(p["cursor"])
        self.assertEqual(p["triple"]["requests"], 8)
        self.assertEqual(p["pair"]["positions_and_work"]["other"], 60)
        self.assertEqual(p["pair"]["elapsed"]["p95_us"], 111)
        self.assertEqual(p["triple"]["stages"]["resolution"]["p95_us"], 0.85)

    def test_rejects_incomplete_unbalanced_or_inconsistent_runs(self):
        for i, key, value in [
            (0, "query", 1),
            (0, "cursor", True),
            (0, "reverse", True),
            (12, "ordered", "different"),
            (12, "p95_us", 120),
            (12, "major_faults", -1),
            (-1, "live", 1),
        ]:
            with self.subTest(key=key):
                lines = sample()
                name, row = lines[i].split(" ", 1)
                lines[i] = name + " " + json.dumps(json.loads(row) | {key: value})
                with self.assertRaises(ValueError):
                    analyze(lines)
        with self.assertRaises(ValueError):
            analyze(sample()[1:])

    def test_misses_do_not_include_fully_cached_requests(self):
        lines = sample()
        for i in range(1, 12):
            name, raw = lines[i].split(" ", 1)
            row = json.loads(raw)
            row["work"].update(hits=50, ranges=0)
            lines[i] = name + " " + json.dumps(row)
        p = analyze(lines)["passes"][0]
        self.assertEqual(p["triple"]["miss_requests"], 1)
        self.assertEqual(p["triple"]["on_miss"]["elapsed"]["p95_us"], 100)
        self.assertIsNone(p["pair"]["on_miss"])
