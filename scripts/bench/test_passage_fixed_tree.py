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

import argparse
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import passage_fixed_tree as fixture
import passage_tree_probe as probe


class FixedTree(unittest.TestCase):
    def setUp(self):
        self.setup = {"rate": 6000, "prime": False}
        self.seed = {"config": {"queries": 20}, "ordered": "a" * 64}
        self.lines = []

        def emit(name, **value):
            self.lines.append(f"passage_{name} {json.dumps(value)}")

        emit("config", **self.seed["config"])
        emit("prime", enabled=False, initial=40, after=40, elapsed_us=0, bypassed=0)
        emit("reopen", elapsed_us=4000)
        emit("quiet", elapsed_us=1_000_000)
        samples = [("start", 0, 100, 0)]
        for phase in ("open", "idle", "indexed", "repeat"):
            for q in range(1, 5) if phase in ("indexed", "repeat") else [0]:
                emit(
                    "io",
                    phase=phase,
                    quarter=q,
                    refaults=800,
                    major_faults=50,
                    anon=200,
                    file=150,
                    device={
                        "reads": 12000,
                        "writes": 0,
                        "bytes": 50000000,
                        "written": 0,
                    },
                )
                # Alternate two sets of pages to force returns, not just misses.
                emit("rss", phase=phase, quarter=q, anon=130)
                mask = (1 << 50) - 1
                samples.append((phase, q, 100, mask if q % 2 else mask << 50))
            if phase != "open":
                emit(
                    "cache",
                    phase=phase,
                    capacity=64 * 1024**2,
                    entries=20,
                    used=5000,
                    managed=10000,
                    reclaimed=0,
                    bypassed=0,
                )
            if phase in ("indexed", "repeat"):
                times = dict(
                    first_us=300, p50_us=250, p95_us=400, p99_us=500, max_us=600
                )
                emit(
                    "pass",
                    phase=phase,
                    latency=times,
                    waves=times,
                    ordered=self.seed["ordered"],
                    work=dict(hbc_leaves_explored=10, hbc_approx_vectors_scored=1000),
                    locality={},
                )
                emit("residency", phase=phase, hot_bytes=0)
        for event in probe.transitions(samples):
            emit("vectors", **event)
            emit("pages", **event)

    def row(self):
        result = fixture.parse(self.lines, self.setup, self.seed)
        result.update(arm="control", flags={})
        return result

    def test_pressure_needs_repeat_io_and_posting_churn(self):
        row = self.row()
        self.assertEqual([], fixture.rejection_reasons(row))
        self.assertTrue(fixture.exercised(row))
        row["totals"]["repeat"]["reads"] = 0
        self.assertEqual(["warm_repeat"], fixture.rejection_reasons(row))
        row["totals"]["repeat"]["reads"] = 12000
        for p in row["posting_pages"]:
            if p["phase"] == "repeat":
                p["returned"] = 0
        self.assertEqual(
            ["insufficient_posting_turnover"], fixture.rejection_reasons(row)
        )

    def test_policies_require_observed_activity(self):
        row = self.row()
        row.update(arm="lsm16", flags={})
        self.assertFalse(fixture.exercised(row))
        for c in row["cache"].values():
            c["capacity"] = 16 * 1024**2
        self.assertTrue(fixture.exercised(row))
        row.update(
            arm="lsm16-adaptive", flags={"ANTFLY_EXPERIMENT_ADAPTIVE_POSTING_READS": 1}
        )
        self.assertFalse(fixture.exercised(row))
        row["posting_requests"]["selected_calls"] = 3
        self.assertTrue(fixture.exercised(row))
        row = self.row()
        row.update(arm="resident16", flags={"ANTFLY_EXPERIMENT_HOT_POSTING_MIB": 16})
        self.assertFalse(fixture.exercised(row))
        row["hot"] = {"indexed": 20, "repeat": 16 * 1024**2}
        self.assertTrue(fixture.exercised(row))
        row["hot"]["repeat"] += 1
        self.assertFalse(fixture.exercised(row))

    def test_sweep_requires_a_real_bypass(self):
        row = self.row()
        row.update(arm="guard", flags={"ANTFLY_EXPERIMENT_INGEST_CACHE_GUARD": 1})
        row["setup"]["prime"] = True
        self.assertFalse(fixture.exercised(row))
        row["prime"]["enabled"] = True
        self.assertFalse(fixture.exercised(row))
        row["cache"]["idle"]["bypassed"] = 8
        self.assertFalse(fixture.exercised(row))
        row["prime"]["bypassed"] = 3
        self.assertFalse(fixture.exercised(row, 3))
        self.assertTrue(fixture.exercised(row, 2))
        row.update(arm="no-scan", flags={})
        self.assertFalse(fixture.exercised(row))
        row["prime"]["enabled"] = False
        self.assertTrue(fixture.exercised(row))

    def test_pressure_release_must_be_observed(self):
        row = self.row()
        row.update(arm="return32", flags={})
        self.assertFalse(fixture.exercised(row))
        row["totals"]["indexed"]["last_anon"] += 24 * 1024**2
        self.assertTrue(fixture.exercised(row))
        row["totals"]["repeat"]["last_anon"] += 1
        self.assertFalse(fixture.exercised(row))

    def test_mismatched_scores_or_setup_fail(self):
        for field, value in (("ordered", "b" * 64), ("config", {"queries": 21})):
            with self.subTest(field=field), self.assertRaises(ValueError):
                fixture.parse(self.lines, self.setup, {**self.seed, field: value})

    def test_counter_integrity(self):
        for event in ("io", "pages", "vectors", "rss", "cache", "pass", "residency"):
            with self.subTest(event=event), self.assertRaises(ValueError):
                partial = self.lines.copy()
                partial.pop(
                    next(
                        i
                        for i, line in enumerate(partial)
                        if line.startswith(f"passage_{event} ")
                    )
                )
                fixture.parse(partial, self.setup, self.seed)
        self.lines[-1] = "passage_pages " + json.dumps(
            dict(
                phase="repeat",
                quarter=4,
                pages=100,
                resident=1,
                returned=80,
                evicted=50,
            )
        )
        with self.assertRaisesRegex(ValueError, "transitions"):
            self.row()

    def test_distinguish_child_from_container_and_handle_exit(self):
        self.assertEqual(130, self.row()["child_rss"][1]["anon"])
        self.assertEqual(200, self.row()["totals"]["idle"]["last_anon"])
        rss = [
            i for i, line in enumerate(self.lines) if line.startswith("passage_rss ")
        ]

        def omit(index):
            record = json.loads(self.lines[index].split(" ", 1)[1])
            self.lines[index] = "passage_rss " + json.dumps({**record, "anon": None})

        omit(rss[-1])
        self.assertIsNone(self.row()["child_rss"][-1]["anon"])
        omit(rss[1])
        with self.assertRaises(ValueError):
            self.row()

    def test_vector_files_must_be_cold_and_returns_require_prior_eviction(self):
        samples = self.row()["vector_pages"]
        want = [(s["phase"], s["quarter"]) for s in samples[1:]]
        samples[0]["resident"] = 2
        with self.assertRaisesRegex(ValueError, "still warm"):
            fixture.check_pages(samples, want, "vector")
        samples[0]["resident"] = 0
        samples[1]["returned"] = 1
        with self.assertRaisesRegex(ValueError, "transitions"):
            fixture.check_pages(samples, want, "vector")

    def test_return_requires_three_observations(self):
        changes = list(
            probe.transitions(
                [
                    ("repeat", q, 4, bits)
                    for q, bits in enumerate([0b0011, 0b0110, 0b1110, 0b1011])
                ]
            )
        )
        self.assertEqual([0, 0, 0, 1], [r["returned"] for r in changes])
        self.assertEqual([0, 1, 0, 1], [r["evicted"] for r in changes])

    def test_frozen_inventory_covers_postings_and_vector_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "index.afps").write_bytes(b"posting")
            postings = probe.inventory(root, True)
            with self.assertRaises(ValueError):
                probe.inventory(root)
            for kind in ("afvb", "afvmeta"):
                (root / f"vectors.{kind}").write_bytes(b"v")
            original = probe.inventory(root)
            (root / "other.wal").write_bytes(b"change")
            self.assertEqual(original, probe.inventory(root))
            for kind in ("afvb", "afvmeta"):
                new = root / "next"
                new.write_bytes(b"x")
                new.replace(root / f"vectors.{kind}")
                self.assertNotEqual(original, probe.inventory(root))
                original = probe.inventory(root)
                self.assertEqual(postings, probe.inventory(root, True))
            (root / "index.afps").write_bytes(b"posting change")
            self.assertNotEqual(original, probe.inventory(root))
            self.assertNotEqual(postings, probe.inventory(root, True))

    def test_reject_invalid_comparisons_before_start(self):
        default = dict(
            prime=False,
            queries=20,
            rows=65536,
            callers=1,
            hold_mib=1116,
            limit_mib=1280,
            rate=6000,
            release_mib=128,
            arms=["control", "relief", "control"],
        )
        with mock.patch.object(fixture, "docker") as docker:
            for invalid in (
                dict(callers=8),
                dict(arms=[]),
                dict(arms=["control", "control"]),
                dict(arms=["control", "selected"]),
                dict(arms=["control", "guard", "control"]),
                dict(hold_mib=127),
                dict(hold_mib=1260),
            ):
                with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                    fixture.run(argparse.Namespace(**(default | invalid)))
            docker.assert_not_called()
