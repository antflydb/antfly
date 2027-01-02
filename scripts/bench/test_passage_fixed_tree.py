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
        emit(
            "files",
            tbl=[2, 40],
            journal=[1, 8],
            log=[1, 7],
            afvw=[0, 0],
            afpw=[0, 0],
            seg=[0, 0],
        )
        emit(
            "prime",
            enabled=False,
            used_counter=False,
            initial=40,
            after=40,
            elapsed_us=0,
            bypassed=0,
        )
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
                    table_loads=10,
                    table_evictions=3,
                    table_bytes=1000,
                    table_hits=9,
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

    def test_flat_trace_needs_balanced_spans_and_real_reads(self):
        self.setup["trace_stages"] = True
        with self.assertRaisesRegex(ValueError, "stage measurements"):
            self.row()
        counts = {k: dict(spans=0, reads=0, bytes=0) for k in fixture.DEVICE_STAGES}
        counts["ordered_postings"].update(spans=20, reads=48000, bytes=200000000)
        counts["scan_admission"].update(spans=20)
        for phase in ("indexed", "repeat"):
            self.lines.append(
                "passage_stages " + json.dumps(dict(phase=phase, stage_io=counts))
            )
        self.assertIn("no_ordered_reads", fixture.rejection_reasons(self.row()))
        self.lines.append("passage_ordered_reads calls=2 bytes=400000 span=1048576")
        row = self.row()
        self.assertEqual(fixture.rejection_reasons(row), [])
        profile = row["posting_profile"]
        self.assertEqual(profile["leaves_per_query"], 0.5)
        self.assertEqual(profile["ordered_calls_per_query"], 0.05)
        self.assertEqual(profile["ordered_bytes_per_query"], 10000)
        self.assertEqual(profile["reads_per_query"]["ordered_postings"], 2400)
        row["stage_io"]["repeat"]["scan_admission"]["spans"] = 0
        self.assertIn("repeat_missing_flat_path", fixture.rejection_reasons(row))
        row["stage_io"]["repeat"]["scan_admission"]["spans"] = 20
        row["stage_io"]["indexed"]["primary_scan"]["spans"] = 1
        self.assertEqual(["indexed_primary_scan"], fixture.rejection_reasons(row))
        self.assertFalse(fixture.exercised(row))
        self.lines[-2] = self.lines[-2].replace("48000", "48001")
        with self.assertRaisesRegex(ValueError, "disagree"):
            self.row()

    def test_location_measurements_cannot_be_mixed_with_older_traces(self):
        phases = ("indexed", "repeat")
        totals = {name: {"reads": 0, "read_bytes": 0} for name in phases}
        stages = [
            {
                "phase": name,
                "stage_io": {
                    key: {"reads": 0, "bytes": 0, "spans": 0}
                    for key in fixture.SCAN_STAGES
                },
            }
            for name in phases
        ]
        events = {"stages": stages}
        old = fixture.measured_stages(events, totals, phases)
        self.assertNotIn("vector_location", old["indexed"])
        stages[-1]["stage_io"]["vector_location"] = {"spans": 1, "reads": 0, "bytes": 0}
        with self.assertRaisesRegex(ValueError, "inconsistent stage"):
            fixture.measured_stages(events, totals, phases)

    def test_posting_windows_require_sliced_work_in_both_passes(self):
        self.lines.append("passage_ordered_reads calls=2 bytes=400000 span=1048576")
        row = self.row()
        row.update(arm="window256", flags={"ANTFLY_EXPERIMENT_WINDOW_POSTING_READS": 1})
        self.assertFalse(fixture.exercised(row))
        row["stage_io"] = {
            p: dict(ordered_postings=dict(spans=80)) for p in ["indexed", "repeat"]
        }
        self.assertTrue(fixture.exercised(row))
        row["stage_io"]["repeat"]["ordered_postings"]["spans"] = 20
        self.assertFalse(fixture.exercised(row))

    def test_ordered_control_is_independent_of_the_worker_default(self):
        key = "ANTFLY_EXPERIMENT_ORDERED_POSTING_READS"
        self.assertEqual(fixture.policy_flags("shipping"), {})
        self.assertEqual(fixture.policy_flags("mapped"), {key: 0})
        self.assertEqual(fixture.policy_flags("control"), {key: 1})
        for arm in (
            "window256",
            "selected",
            "adaptive",
            "resident16",
            "lsm16-adaptive",
        ):
            self.assertEqual(fixture.policy_flags(arm)[key], 1)

    def test_mapped_policy_requires_admission_and_no_ordered_work(self):
        row = self.row()
        for arm in ("mapped", "shipping"):
            row.update(arm=arm, flags=fixture.policy_flags(arm), stage_io={})
            self.assertFalse(fixture.exercised(row))
            row["stage_io"] = {
                p: dict(scan_admission=dict(spans=20), ordered_postings=dict(spans=0))
                for p in ["indexed", "repeat"]
            }
            self.assertTrue(fixture.exercised(row))
            row["stage_io"]["repeat"]["ordered_postings"]["spans"] = 1
            self.assertFalse(fixture.exercised(row))
            row["stage_io"]["repeat"]["ordered_postings"]["spans"] = 0
            row["stage_io"]["indexed"]["scan_admission"]["spans"] = 0
            self.assertFalse(fixture.exercised(row))

    def test_adaptive_flat_path_must_use_changed_window(self):
        def active():
            row = self.row()
            row.update(
                arm="adaptive", flags={"ANTFLY_EXPERIMENT_ADAPTIVE_POSTING_READS": 1}
            )
            return fixture.exercised(row)

        self.lines.append("passage_ordered_reads calls=1 bytes=400000 span=1048576")
        self.lines.append("passage_ordered_reads calls=0 bytes=0 span=262144")
        self.assertFalse(active())
        self.lines.append("passage_ordered_reads calls=1 bytes=200000 span=262144")
        self.assertTrue(active())
        self.assertFalse(fixture.exercised(self.row()))

    def test_cloned_probe_preserves_inodes_and_isolates_mutable_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "index"
            root.mkdir()
            target = root.parent / "copy"
            for name in ("a.tbl", "b.journal", "c.afps", "d.afvb"):
                (root / name).write_bytes(b"data")
            with (
                mock.patch.object(probe.os, "posix_fadvise", create=True),
                mock.patch.object(probe.os, "POSIX_FADV_DONTNEED", 4, create=True),
            ):
                digest = probe.clone_storage(root, target)
                self.assertEqual(probe.inventory(target), probe.inventory(root))
                (target / "a.tbl").write_bytes(b"next")
                self.assertEqual(probe.mutable_digest(root), digest)
                self.assertNotEqual(probe.mutable_digest(target), digest)
                (root / "link").symlink_to(root / "a.tbl")
                with self.assertRaisesRegex(ValueError, "symlink"):
                    probe.mutable_digest(root)

    def test_missing_or_changed_mutable_clone_fails_closed(self):
        row = self.row()
        row["setup"]["clone_storage"] = True
        with self.assertRaises(ValueError):
            fixture.check_clone(row, None)
        row["clone"] = [{"digest": "a" * 64}]
        self.assertEqual(fixture.check_clone(row, None), "a" * 64)
        with self.assertRaisesRegex(ValueError, "mutable fixture changed"):
            fixture.check_clone(row, "b" * 64)
        row["setup"]["clone_storage"] = False
        with self.assertRaisesRegex(ValueError, "unexpected fixture clone"):
            fixture.check_clone(row, None)

    def test_inventory_counts_mutable_files_outside_the_immutable_digest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("a.tbl", "b.journal", "c.afps", "d.afvb"):
                (root / name).write_bytes(b"data")
            frozen = probe.inventory(root)
            (root / "another.tbl").write_bytes(b"more")
            self.assertEqual(probe.storage_files(root)["tbl"], [2, 8])
            self.assertEqual(probe.storage_files(root)["journal"], [1, 4])
            self.assertEqual(probe.storage_files(root)["afpw"], [0, 0])
            self.assertEqual(probe.inventory(root), frozen)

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

    def test_counter_needs_independent_audit_and_no_legacy_fallback(self):
        self.setup["prime"] = True
        self.seed["config"]["rows"] = 65536
        for i, line in enumerate(self.lines):
            if line.startswith("passage_config "):
                self.lines[i] = "passage_config " + json.dumps(self.seed["config"])
            if line.startswith("passage_prime "):
                prime = json.loads(line.split(" ", 1)[1])
                prime.update(enabled=True, used_counter=True)
                self.lines[i] = "passage_prime " + json.dumps(prime)
        with self.assertRaisesRegex(ValueError, "count audit"):
            self.row()
        self.lines.append('passage_audit {"physical":65535}')
        with self.assertRaisesRegex(ValueError, "count audit"):
            self.row()
        self.lines[-1] = 'passage_audit {"physical":65536}'
        row = self.row()
        self.assertEqual(row["audited_rows"], 65536)
        self.assertFalse(fixture.exercised(row))
        row["arm"] = "counter"
        self.assertTrue(fixture.exercised(row))
        row["prime"]["used_counter"] = False
        self.assertFalse(fixture.exercised(row))

    def test_startup_pool_must_be_bounded_and_exercised_only_in_treatment(self):
        row = self.row()
        row["arm"] = "startup"
        self.assertFalse(fixture.exercised(row))
        pool = {"peak": 65536, "retained": 32768, "misses": 2}
        self.lines.append("passage_startup " + json.dumps(pool))
        row = self.row()
        self.assertFalse(fixture.exercised(row))
        row["arm"] = "startup"
        self.assertTrue(fixture.exercised(row))
        for change in ({"peak": 65 * 1024**2}, {"retained": 65537}):
            self.lines[-1] = "passage_startup " + json.dumps(pool | change)
            with self.assertRaisesRegex(ValueError, "invalid startup pool"):
                self.row()

    def test_open_trace_must_cover_synchronization_and_close(self):
        self.setup["trace_open"] = True
        with self.assertRaisesRegex(ValueError, "incomplete DB open"):
            self.row()
        names = (
            "before primary core source_vectors hbc dense text indexes before_replay "
            "replayed journals launched optional workers synchronized idle indexed repeat closed"
        )
        for stage in names.split():
            live = 0 if stage in ("before", "closed") else 20
            sample = {
                "stage": stage,
                "live": live,
                "by_size": [live, 0, 0],
                "anon": 120,
                "idle": 0,
                "sampled": 0,
            }
            self.lines.append("passage_ownership " + json.dumps(sample))
        self.assertEqual(19, len(self.row()["ownership"]))
        self.setup["trace_open"] = False
        with self.assertRaisesRegex(ValueError, "unexpected DB allocator"):
            self.row()
        self.setup["trace_open"] = True
        self.lines[-1] = "passage_ownership " + json.dumps({**sample, "live": 1})
        with self.assertRaisesRegex(ValueError, "outstanding DB"):
            self.row()
        self.lines.pop()
        with self.assertRaisesRegex(ValueError, "incomplete DB open"):
            self.row()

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

    def test_failed_exec_records_cgroup_counters_without_inferring_oom(self):
        error = RuntimeError("status 137")
        events = "high 0\nmax 46\noom 3\noom_kill 1\nfuture 9"
        with mock.patch.object(fixture, "docker", return_value=events):
            r = fixture.failure_receipt("owner", "05-control", error)
            self.assertEqual(r["stage"], "05-control")
            self.assertEqual(
                r["memory_events"], {"high": 0, "max": 46, "oom": 3, "oom_kill": 1}
            )
        with mock.patch.object(fixture, "docker", side_effect=RuntimeError):
            r = fixture.failure_receipt("owner", "seed", error)
            self.assertNotIn("memory_events", r)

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
            trace_stages=False,
            arms=["control", "relief", "control"],
        )
        with mock.patch.object(fixture, "docker") as docker:
            for invalid in (
                dict(callers=8),
                dict(queries=32, callers=8, trace_stages=True),
                dict(arms=[]),
                dict(arms=["control", "control"]),
                dict(arms=["control", "selected"]),
                dict(arms=["control", "guard", "control"]),
                dict(arms=["control", "counter", "control"]),
                dict(arms=["control", "mapped", "control"]),
                dict(hold_mib=127),
                dict(hold_mib=1260),
            ):
                with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                    fixture.run(argparse.Namespace(**(default | invalid)))
            docker.assert_not_called()
