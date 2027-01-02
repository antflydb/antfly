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
import tempfile
import unittest
from pathlib import Path

from vdb_compare import (
    ARMS,
    CHECKPOINT_ARMS,
    MATCH,
    arm_args,
    checkpoint_work,
    compare,
    comparison_arms,
    diagnose,
    ingestion_windows,
    paired_effort,
    replacement_drift,
    paired_warm_p95,
    publication_windows,
    read,
    review_reopen_plan,
    review_source_metadata,
    saturated_slots,
    witness_exposure,
    source_progress,
    tail_window,
    validation_diagnostics,
    validation_metrics,
    worker_windows,
)
from vdb_scale import (
    checkpoint_summary,
    progress_summary,
    serving_counts,
    serving_phases,
    summary,
)


class DiagnosticTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.samples = [
            {"i": 0, "ms": 10},
            {"i": 1, "skip": True, "reason": "client_limit"},
            {"i": 2, "error": "timeout"},
            {"i": 3, "ms": 12},
        ]

        def system(value):
            return {
                "devices": {
                    "253:16": dict.fromkeys(("rbytes", "wbytes", "rios", "wios"), value)
                }
            }

        load = {
            "table": "replacement",
            "rows": 128,
            "elapsed": 1.0,
            "serving": {},
            "dense": {
                "total_indexed": 64,
                "dense_replay_target_sequence": 10,
                "dense_posting_frontier": {
                    "durable": 4,
                    "applied": 4,
                    "searchable": None,
                    "consolidated": 2,
                },
                "dense_vector_projection_pending": True,
            },
            "text": {"total_indexed": 128},
            "system": system(2),
            "serving_completed": {"slots": 2, "errors": 0, "skips": 1},
        }
        self.records = [
            load,
            dict(
                load,
                phase="drain",
                elapsed=1.8,
                system=system(4),
                serving_completed={"slots": 2, "errors": 1, "skips": 0},
            ),
        ]
        (self.root / "server.log").touch()
        self.receipt = dict(
            arm="shipping",
            flags=[],
            complete=False,
            rows=128,
            acknowledged=128,
            preload=100,
            batch=128,
            binary_sha256="a" * 64,
            baseline=system(1),
            ingestion_s=1,
            scheduled_seconds=2,
            writes_ms=summary([100]),
            **serving_counts(self.samples, 2),
            serving_phases=serving_phases(self.samples, 1),
            checkpoints=checkpoint_summary(self.root / "server.log"),
        )
        self.save()

    def test_slowest_confirmed_batch_uses_bracketed_guest_time_and_half_open_slots(
        self,
    ):
        from vdb_compare import slowest_acknowledged_write

        records = [
            {
                "table": "replacement",
                "observation_s": {"system": [t, t + 0.125]},
                "system": {"monotonic_ns": (t + 1) * 10**9},
            }
            for t in (1, 4)
        ]
        records[0].update(
            witness_scheduled=True, witness_s={"vector_probe": [1.9, 3.2]}
        )
        tag = "generation=2 sequence=10 kind=full attempt=2400000000_1"
        (self.root / "server.log").write_text(
            f"dense posting checkpoint build started {tag} trigger=obsolete wal_prefix_bytes=111\n"
            f"dense checkpoint worker {tag} queue_ns=100000000 admission_ns=0 build_wall_ns=3000000000 success=true\n"
        )

        def run():
            (self.root / "progress.jsonl").write_text(
                "\n".join(map(json.dumps, records))
            )
            return slowest_acknowledged_write(
                self.root,
                [(0, 0.5), (2, 4)],
                [
                    {"i": 4, "skip": True},
                    {"i": 7, "error": "test"},
                    {"i": 8, "skip": True},
                ],
            )

        result = run()
        self.assertEqual(
            (result["scheduled"], result["skips"], result["errors"]), (2, 1, 1)
        )
        self.assertAlmostEqual(result["vector_probe_overlap_s"], 1.2)
        self.assertEqual(
            result["checkpoint_overlap"]["workers"][0]["overlap_lower_s"], 1.875
        )
        records.pop()
        del records[0]["witness_s"]
        result = run()
        self.assertIsNone(result["vector_probe_overlap_s"])
        self.assertIn("unavailable", result["checkpoint_overlap"])

    def test_enclosing_io_reports_pressure_without_attributing_all_reads_to_writer(
        self,
    ):
        from vdb_compare import enclosing_io

        def observation(t):
            return {
                "observation_s": {"system": [t, t + 0.1]},
                "system": {
                    "monotonic_ns": t * 10**9,
                    "devices": {"x": {"rios": 300 * t}},
                    "memory_stat": {"pgmajfault": 50 * t},
                    "io_pressure_us": {"full": 600000 * t},
                },
            }

        left, right = observation(1), observation(11)
        request = {"begin_s": 2, "end_s": 10}
        io = enclosing_io(left, right, request, "x")
        self.assertEqual(io["read_iops"], 300)
        self.assertEqual(io["request_fraction"], 0.8)
        self.assertEqual(io["io_pressure_full_fraction"], 0.6)
        self.assertEqual(io["pgmajfault_per_s"], 50)
        self.assertIsNone(enclosing_io(left, right, request, "y"))
        self.assertIsNone(enclosing_io(left, right, dict(request, begin_s=1), "x"))
        right["system"]["monotonic_ns"] += 10**9
        self.assertIsNone(enclosing_io(left, right, request, "x"))

    def test_unconfirmed_worker_overlap_requires_bracketed_attempts(self):
        from vdb_compare import failed_write_overlap

        def anchor(t, guest):
            return {
                "system": {"monotonic_ns": guest},
                "observation_s": {"system": [t, t + 0.125]},
            }

        def report():
            return failed_write_overlap(
                self.root,
                anchor(1, 2000000000),
                anchor(4, 5000000000),
                {"begin_s": 2, "end_s": 4},
            )

        key = "generation=2 sequence=10 kind=full attempt=2400000000_1"
        start = f"dense posting checkpoint build started {key} trigger=obsolete wal_prefix_bytes=111\n"
        worker = f"dense checkpoint worker {key} queue_ns=100000000 admission_ns=0 build_wall_ns=3000000000 success=false\n"
        path = self.root / "server.log"
        path.write_text(start)
        self.assertIn("unavailable", report())
        path.write_text(start + worker)
        (row,) = report()["workers"]
        self.assertEqual(row["trigger"], "obsolete")
        self.assertTrue(row["started_before_write"])
        self.assertTrue(row["running_at_observation"])
        self.assertFalse(row["eventual_worker_success"])
        self.assertEqual(row["overlap_lower_s"], 1.875)
        self.assertEqual(row["overlap_upper_s"], 2)
        incompatible = failed_write_overlap(
            self.root,
            anchor(1, 2000000000),
            anchor(4, 5400000000),
            {"begin_s": 2, "end_s": 4},
        )
        self.assertEqual(incompatible, {"unavailable": "incompatible clock anchors"})
        path.write_text(start + worker + worker)
        self.assertIn("unavailable", report())

    def test_publication_windows_separate_boundary_and_missing_samples(self):
        path = self.root / "progress.jsonl"

        def record(at, consolidated, device=True):
            return {
                "table": "replacement",
                "elapsed": at,
                "dense": {"dense_posting_frontier": {"consolidated": consolidated}},
                "system": {"devices": {"d": {"rios": int(at * 10)}} if device else {}},
            }

        data = [
            record(0.1, 0),
            record(1, 1),
            record(1.5, 1),
            record(2, 2, False),
            record(3, None),
            record(4, 3),
        ]
        data.append(dict(record(5, 4), phase="drain"))
        data.append(dict(record(6, 3), phase="drain"))
        path.write_text("".join(json.dumps(r) + "\n" for r in data))
        windows = publication_windows(path, "d", list(reversed(self.samples)))
        advanced = windows["ingest_advanced"]
        self.assertEqual(advanced["arrivals"], 2)
        self.assertEqual(advanced["skips"], 1)
        self.assertEqual(advanced["serving_ms"], summary([12]))
        self.assertNotIn("rios", advanced)
        self.assertEqual(windows["ingest_unchanged"]["errors"], 1)
        self.assertEqual(windows["ingest_unchanged"]["rios"], 5)
        self.assertEqual(windows["ingest_unknown"]["windows"], 2)
        self.assertEqual(windows["transition_advanced"]["windows"], 1)
        self.assertEqual(windows["drain_regressed"]["windows"], 1)

    def save(self):
        progress = self.root / "progress.jsonl"
        progress.write_text("".join(json.dumps(r) + "\n" for r in self.records))
        self.receipt["progress"] = progress_summary(progress)
        for name, obj in (
            ("reads", self.samples),
            ("writes_ms", [100]),
            ("summary", self.receipt),
        ):
            (self.root / (name + ".json")).write_text(json.dumps(obj))

    def test_write_receipts_match_acknowledged_schedule(self):
        self.receipt["timed_write_intervals"] = True
        self.receipt["dispatch_after_cutoff"] = 0
        for sample in self.samples:
            if "skip" not in sample:
                sample["dispatch_ms"] = 1
        self.receipt["serving_phases"] = serving_phases(self.samples, 1)
        self.save()
        path = self.root / "write_intervals_s.json"
        path.write_text("[[0.9,1]]")
        diagnose(self.root, "253:16")
        self.receipt["dispatch_after_cutoff"] = 1
        self.save()
        with self.assertRaisesRegex(ValueError, "cutoff dispatch mismatch"):
            diagnose(self.root, "253:16")
        self.receipt["dispatch_after_cutoff"] = 0
        self.save()
        for broken in ("[]", "[[0.8,1]]", "[[0.7,0.8]]"):
            path.write_text(broken)
            with self.assertRaisesRegex(ValueError, "write interval|acknowledgement"):
                diagnose(self.root, "253:16")

    def test_live_write_windows_exclude_probes_and_uncertain_requests(self):
        from vdb_compare import check_write_windows
        from vdb_scale import write_window

        path = self.root / "progress.jsonl"
        intervals = [(0, 1), (173, 248), (248.5, 249)]
        receipt = {"initial_rows": 1024, "batch": 128, "acknowledged": 300}
        records = [
            {
                "table": "replacement",
                "rows": 1152,
                "elapsed": 1,
                "write_window": write_window(intervals[:1], 0),
            },
            {
                "table": "replacement",
                "rows": 1324,
                "elapsed": 249,
                "write_window": write_window(intervals, 1),
            },
        ]
        receipt["last_write_window"] = dict(records[-1]["write_window"])
        self.assertEqual(receipt["last_write_window"]["request_s"], 75.5)
        self.assertEqual(receipt["last_write_window"]["slowest_ms"], 75000)

        def verify():
            path.write_text("".join(json.dumps(rec) + "\n" for rec in records))
            check_write_windows(self.root, receipt, intervals)

        verify()
        records[-1]["write_window"]["slowest_ms"] = 172000
        with self.assertRaisesRegex(ValueError, "changed write window"):
            verify()
        records.pop()
        with self.assertRaisesRegex(ValueError, "unobserved final"):
            verify()
        receipt.update(
            acknowledged=384, unconfirmed_batch={"begin_s": 250, "end_s": 430}
        )
        verify()
        receipt["last_write_window"]["batches"] += 1
        with self.assertRaisesRegex(ValueError, "changed last"):
            verify()

    def test_partial_load_keeps_uncertain_writes_out_of_success_metrics(self):
        from vdb_compare import partial_ingestion

        del self.receipt["ingestion_s"]
        self.receipt.update(rows=256, serving_phases=serving_phases(self.samples, 2))
        self.records.pop()
        self.save()
        report = partial_ingestion(self.root, "253:16")
        self.assertIsNone(report["unconfirmed_batch"])
        self.assertEqual(report["acknowledged"], 128)
        self.assertEqual(report["serving"]["arrivals"], 4)
        self.assertNotIn("rows_per_s", report)
        with self.assertRaisesRegex(ValueError, "unfinished lifecycle"):
            read(self.root, "253:16")
        self.receipt["unconfirmed_batch"] = {
            "begin_s": 1.2,
            "end_s": 1.99,
            "rows": 128,
            "error": "ReadTimeout",
        }
        self.save()
        self.assertEqual(
            partial_ingestion(self.root, "253:16")["timing_through_cutoff_s"], 1.2
        )
        import subprocess

        from vdb_scale import failure_observation

        def failed(*, timeout):
            self.assertEqual(timeout, 3)
            raise subprocess.TimeoutExpired("docker", timeout)

        self.receipt["failure_observation"] = failure_observation(
            failed, 10, iter([12, 15]).__next__
        )
        self.save()
        report = partial_ingestion(self.root, "253:16")
        self.assertIsNone(report["io_last_sample_to_failure_observation"])
        self.assertEqual(report["failure_observation"]["error"], "TimeoutExpired")
        self.records[0]["system"]["monotonic_ns"] = 10
        self.records[0]["observation_s"] = {
            k: [1, 1] for k in ("dense", "text", "system", "serving")
        }
        self.receipt["failure_observation"] = failure_observation(
            lambda **_: {
                "monotonic_ns": 20,
                "devices": {"253:16": {"rios": 9, "wios": 2, "rbytes": 2, "wbytes": 2}},
            },
            10,
            iter([12, 12.1]).__next__,
        )
        self.receipt["unconfirmed_batch"]["begin_s"] = 1.5
        self.save()
        report = partial_ingestion(self.root, "253:16")
        groups = report["scheduled_reads_by_unconfirmed_batch"]
        self.assertEqual(groups["before"]["skips"], 1)
        self.assertEqual(groups["during"]["arrivals"], 1)
        self.assertEqual(groups["after"]["arrivals"], 0)
        self.assertEqual(report["io_last_sample_to_failure_observation"]["rios"], 7)
        self.assertEqual(
            report["worker_windows"]["outside"]["frontier"]["unknown"]["arrivals"], 2
        )
        self.receipt["failure_observation"]["observation_s"]["system"][0] = 1.8
        self.save()
        with self.assertRaisesRegex(ValueError, "invalid failure observation"):
            partial_ingestion(self.root, "253:16")
        self.receipt["unconfirmed_batch"]["end_s"] = 3
        self.save()
        with self.assertRaisesRegex(ValueError, "invalid unconfirmed batch"):
            partial_ingestion(self.root, "253:16")
        self.receipt["complete"] = True
        self.save()
        with self.assertRaisesRegex(ValueError, "invalid partial ingestion"):
            partial_ingestion(self.root, "253:16")

    def test_timeout_is_diagnostic_only(self):
        report = diagnose(self.root, "253:16")
        self.assertTrue(report["diagnostic_only"])
        self.assertIsNone(report["recorded_catchup_s"])
        self.assertIsNone(report["source_progress"]["final_searchable"])
        self.assertEqual(report["last_dense_rows"], 64)
        self.assertEqual(report["io_through_last_sample"]["rios"], 3)
        self.assertEqual(report["serving_phases"]["ingestion"]["skips"], 1)
        self.assertEqual(report["serving_phases"]["drain"]["errors"], 1)
        with self.assertRaisesRegex(ValueError, "unfinished lifecycle"):
            read(self.root, "253:16")

    def test_seeded_denominators_and_absolute_frontier(self):
        self.receipt.update(
            initial_rows=1_000_000,
            seed_sha256="seed",
            rows=1_250_000,
            batch=250_000,
            acknowledged=250_000,
        )
        for rec in self.records:
            rec["rows"] = 1_250_000
            rec["dense"]["total_indexed"] = 1_100_000
            rec["text"]["total_indexed"] = 1_250_000
        self.save()
        result = diagnose(self.root, "253:16")
        self.assertEqual(result["rows_per_s"], 250_000)
        self.assertEqual(result["last_backlog_rows"]["dense"], 150_000)
        self.assertEqual(
            result["ingestion_windows"]["interrupted"]["inserted"], 250_000
        )

    def test_short_replay_retains_partial_evidence_without_qualifying(self):
        self.receipt.update(
            initial_rows=1_000_000,
            rows=1_016_384,
            seed_sha256="seed",
            oracle_sha256="exact",
            probe_queries=32,
            diagnostic_only=True,
            replay_probe=True,
            async_witness=True,
            witness_join_s=0,
            witness_busy_samples=0,
            acknowledged=16384,
            writes_ms=summary([1] * 128),
        )
        for rec in self.records:
            rec["rows"] = 1_016_384
            rec["dense"]["total_indexed"] = 1_010_000
            rec["text"]["total_indexed"] = 1_016_384
        self.save()
        (self.root / "writes_ms.json").write_text(json.dumps([1] * 128))
        report = diagnose(self.root, "253:16")
        self.assertEqual(report["last_backlog_rows"]["dense"], 6384)
        self.assertEqual(report["rows_per_s"], 16384)
        with self.assertRaisesRegex(ValueError, "cannot qualify"):
            read(self.root, "253:16")
        with self.assertRaisesRegex(ValueError, "incomplete replay"):
            read(self.root, "253:16", replay_probe=True)

        from vdb_scale import restart_rankings

        self.records[-1].update(drain_ready=True, witness_busy=True)
        self.receipt["witness_busy_samples"] = 1
        self.save()
        (self.root / "writes_ms.json").write_text(json.dumps([1] * 128))

        def sample(n):
            return dict(
                monotonic_ns=n * 10**9,
                peak=100,
                memory=50,
                disk_free=1024,
                devices={
                    "253:16": dict.fromkeys(("rbytes", "wbytes", "rios", "wios"), n)
                },
            )

        rankings = {"before": ["a" * 64] * 32, "after": ["a" * 64] * 32}
        for slot in self.samples:
            if "skip" not in slot:
                slot["dispatch_ms"] = 0
        self.receipt.update(
            probe_finished=True,
            drain_outcome="ready",
            drain_budget_s=600,
            replacement_rankings=restart_rankings(**rankings, count=32),
            post_drain_witness=dict(
                row=1016384, term=True, limit=100, rank=1, begin_s=2, end_s=3
            ),
            replacement_warm={"n": 128},
            reopened_warm={"n": 128},
            timed_write_intervals=True,
            audit_mode="sample",
            verified=False,
            serving_phases=serving_phases(self.samples, 1),
            dispatch_after_cutoff=0,
            shutdown=[{"code": "0"}] * 2,
            recovered_witnesses=1,
            recall_at_100=0.98,
            catchup_s=0.8,
            query_per_s=100,
            warm_after={},
            document_s=1,
            recovered_ready_s=2,
            recovered_query_s=3,
            measured_read_rate=2,
            ordered_sha256="a" * 64,
            baseline=sample(1),
            before_restart=sample(5),
            after_validation=sample(6),
            validation_s=1,
            load_and_drain_io=sample(4)["devices"],
            restart_observations=dict(
                through_query_devices=sample(1)["devices"],
                device_sample_s=4,
                through_search_devices=sample(2)["devices"],
                search_sample_s=5,
            ),
        )
        for filename, value in (
            ("summary", self.receipt),
            ("reads", self.samples),
            ("restart-rankings", rankings),
            (
                "write_intervals_s",
                [[(i + 1) / 128 - 0.001, (i + 1) / 128] for i in range(128)],
            ),
        ):
            (self.root / (filename + ".json")).write_text(json.dumps(value))
        _, metrics = read(self.root, "253:16", replay_probe=True)
        self.assertEqual(metrics["replacement_rankings"]["checked"], 32)
        self.assertEqual(
            metrics["load_drain_window"]["checkpoint_overlap"]["build_ns"], 0
        )
        self.assertEqual(metrics["search_io"]["observed_total"]["rios"], 7)

    def test_truncated_schedule(self):
        self.samples.pop()
        self.save()
        with self.assertRaisesRegex(ValueError, "serving stopped"):
            diagnose(self.root, "253:16")

    def test_wrong_skip_count(self):
        self.receipt["skips"] = 0
        self.save()
        with self.assertRaisesRegex(ValueError, "schedule mismatch"):
            diagnose(self.root, "253:16")

    def test_unscheduled_drain(self):
        self.records[-1]["elapsed"] = 3
        self.save()
        with self.assertRaisesRegex(ValueError, "invalid drain observation"):
            diagnose(self.root, "253:16")


def consolidated_cut(target):
    return {
        "target": target,
        "searchable": target,
        "consolidated": target,
        "layout": dict(
            segments=2, overlay_depth=0, debt_leaves=0, debt_chunks=0, debt_runs=0
        ),
    }


def fixture(arm):
    r = dict.fromkeys(MATCH, "matched")
    r.update(rows=2000000, batch=128, arm=arm, complete=True)
    r["_ranking_proof"] = {"before": ["a", "b"], "after": ["a", "b"]}
    m = {
        "source_progress": {
            "final_text_target": 129,
            "final_dense_ready": True,
            "final_rows": r["rows"],
            "final_text_count": r["rows"],
            "final_probe_row": r["rows"],
            "final_probe_rank": 1,
            "final_probe_lexical": True,
            "probe_errors": 0,
            "active_unready_samples": 0,
            "frontier_regressions": 0,
            "unknown_source_gap": 0,
            "samples_with_serving_and_searchable_progress": 1,
            "final_target": 129,
            "final_text_applied": 129,
            "final_searchable": 129,
        },
        "replacement_rankings": {"checked": 1000, "changed": 0},
        "rows_per_s": 100,
        "tail_rows_per_s": 100,
        "tail_rows": 250112,
        "rows_per_s_through_catchup": 99,
        "warm_after": {w: {"qps": 250, "ms": {"p95": 20}} for w in ("1", "8")},
        "errors": 0,
        "skips": 0,
        "ordered_sha256": "same",
        "recall_at_100": 0.95,
        "writes_ms": {"p95": 300},
        "document_s": 1,
        "progress": {"distinct_rank_one_ahead_of_checkpoint": 1},
        "checkpoint_bytes_per_row": 512,
    }
    for phase in ("replacement_warm", "reopened_warm"):
        cut = consolidated_cut(129)
        m[phase] = {"start": cut, "end": cut.copy(), "n": 128, "ms": {"p95": 20}}
    return r, m


class CompareTests(unittest.TestCase):
    def test_timed_scan_diagnostic_requires_matching_control_and_observed_handoff(self):
        from vdb_compare import scan_costs
        from vdb_scale import BASE_SCAN_FIELDS, SCAN_FIELDS, scan_profile

        fields = dict.fromkeys(SCAN_FIELDS, 0)
        fields.update(
            hbc_scan_bandwidth_queue_ns=20,
            hbc_timed_scan_yields=1,
            private_candidate="omit",
        )
        response = {"profile": {"dense_search": fields}}
        observed = scan_profile(response)
        self.assertNotIn("private_candidate", observed)
        fields["hbc_timed_scan_yields"] = True
        with self.assertRaisesRegex(ValueError, "invalid scan"):
            scan_profile(response)
        with self.assertRaisesRegex(ValueError, "invalid scan"):
            scan_costs([{"scan": fields}])
        old = {"scan": dict.fromkeys(BASE_SCAN_FIELDS, 0)}
        self.assertNotIn("total_ns", scan_costs([old])["counters"])
        with self.assertRaisesRegex(ValueError, "invalid scan"):
            scan_costs([old, {"scan": observed}])
        costs = scan_costs([{"scan": observed}, {"skip": True}])
        self.assertEqual(costs["queries"], 1)
        self.assertEqual(costs["yielding"], 1)
        self.assertEqual(costs["counters"]["hbc_scan_bandwidth_queue_ns"]["total"], 20)
        self.assertEqual(
            arm_args("timed_rotation"),
            arm_args("rotation") + ["-e", "ANTFLY_EXPERIMENT_TIMED_SCAN_ROTATION=1"],
        )
        inputs = {
            name: fixture(name) for name in ("shipping", "rotation", "timed_rotation")
        }
        self.assertIn(
            "scan_contention_unverified",
            compare(inputs, policy="timed_rotation")["arms"]["timed_rotation"][
                "review"
            ],
        )
        inputs["shipping"][0]["profile_scans"] = True
        with self.assertRaisesRegex(ValueError, "unmatched scan profiling"):
            compare(inputs, policy="timed_rotation")
        for r, m in inputs.values():
            r["profile_scans"] = True
        self.assertIn(
            "no_observed_yielding",
            compare(inputs, policy="timed_rotation")["arms"]["timed_rotation"][
                "review"
            ],
        )
        inputs["timed_rotation"][1]["source_progress"]["driver_timing"] = {
            "scan_costs": {"witness": costs}
        }
        result = compare(inputs, policy="timed_rotation")
        self.assertIn(
            "diagnostic_scan_profile", result["arms"]["timed_rotation"]["review"]
        )
        self.assertNotIn(
            "no_observed_yielding", result["arms"]["timed_rotation"]["review"]
        )

    def test_compare_enforces_same_disk_limit_across_restart_and_arms(self):
        from vdb_compare import verified_cap

        trials = {a: fixture(a) for a in ARMS}
        cap = {"device": "253:16", "path": "/dev/vdb", "riops": 300}
        checks = {k: cap.copy() for k in ("initial", "pre_restart", "reopened")}
        base = trials["shipping"][0]
        base["read_cap"] = checks
        with self.assertRaisesRegex(ValueError, "unmatched read limits"):
            compare(trials)
        with self.assertRaisesRegex(ValueError, "accounting device"):
            verified_cap(base, "253:17")
        for r, _ in trials.values():
            r["read_cap"] = checks
        self.assertEqual(compare(trials)["matched"]["read_cap"], cap)
        self.assertFalse(compare(trials)["matched"]["resource_limits_verified"])
        for limits in checks.values():
            limits.update(cpus=4, memory_bytes=8 << 30, swap_bytes=0)
        self.assertTrue(compare(trials)["matched"]["resource_limits_verified"])
        for limits in checks.values():
            limits["cpus"] = 8
        with self.assertRaisesRegex(ValueError, "CPU"):
            compare(trials)
        for limits in checks.values():
            limits["cpus"] = 4
        for rate in (3000, 6000):
            for limits in checks.values():
                limits["riops"] = rate
            self.assertEqual(compare(trials)["matched"]["read_cap"]["riops"], rate)
            base["read_cap"] = {k: dict(v, riops=300) for k, v in checks.items()}
            with self.assertRaisesRegex(ValueError, "unmatched read limits"):
                compare(trials)
            base["read_cap"] = checks
            checks["reopened"]["riops"] = 300
            with self.assertRaisesRegex(ValueError, "inconsistent read limit"):
                compare(trials)
        checks["reopened"]["riops"] = 301
        with self.assertRaisesRegex(ValueError, "inconsistent read limit"):
            compare(trials)
        del checks["reopened"]
        with self.assertRaisesRegex(ValueError, "incomplete read limit"):
            compare(trials)

    def test_checkpoint_attempts_disambiguate_retries_and_restarts(self):
        from vdb_scale import checkpoint_summary

        key = "generation=3 sequence=9 kind=delta"
        start = f"dense posting checkpoint build started {key} wal_prefix_bytes=40"
        worker = f"dense checkpoint worker {key} success=true build_wall_ns=12"
        handoff = f"dense checkpoint handoff {key} completed_wait_ns=1 install_ns=2 written_bytes=80"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            # Interleave workers with matching generation, sequence and kind.
            # One retry is abandoned. A restarted server reuses ordinal 1.
            path.write_text(
                "\n".join(
                    [
                        start + " attempt=100_1",
                        start + " attempt=100_2",
                        worker + " attempt=100_2",
                        worker + " attempt=100_1",
                        handoff + " attempt=100_2",
                        worker + " attempt=201_1",
                        start + " attempt=201_1",
                        handoff + " attempt=201_1",
                        start + " attempt=301_1",
                        worker + " attempt=301_2",
                        handoff + " attempt=301_3",
                    ]
                )
            )
            ratio = checkpoint_summary(path)["wal_comparison"]
            self.assertEqual(ratio["pairs"], 2)
            self.assertEqual(ratio["excluded_handoffs"], 1)
            self.assertEqual(ratio["segment_per_wal_byte"], 2)
            layout = checkpoint_work(path)["matched_layouts"]["delta"]
            self.assertEqual(layout["count"], 2)
            self.assertEqual(layout["build_ns"], 24)
            self.assertEqual(layout["written_per_prefix_byte"], 2)
            for suffix in ("", " attempt=0_0", " attempt=invalid"):
                path.write_text(
                    "\n".join(
                        [start + " attempt=5_1", worker + suffix, handoff + suffix]
                    )
                )
                self.assertEqual(checkpoint_work(path)["matched_layouts"], {})
                self.assertEqual(checkpoint_summary(path)["wal_comparison"]["pairs"], 0)

    def test_checkpoint_output_change_separates_frequency_and_size(self):
        from vdb_compare import checkpoint_output_change

        def sample(count, size):
            return {"checkpoints": {"count": count, "written_bytes": size}}

        ref = sample(11, 13042367842)
        alt = sample(14, 17155609424)
        change = checkpoint_output_change(ref, alt)
        self.assertEqual(change["largest_count_below_reference_at_candidate_mean"], 10)
        self.assertAlmostEqual(
            change["count_effect_bytes"] + change["mean_size_effect_bytes"],
            change["change_bytes"],
            places=5,
        )
        reverse = checkpoint_output_change(alt, ref)
        for key in ("count_effect_bytes", "mean_size_effect_bytes", "change_bytes"):
            self.assertEqual(reverse[key], -change[key])
        self.assertEqual(
            checkpoint_output_change(ref, ref)[
                "largest_count_below_reference_at_candidate_mean"
            ],
            10,
        )
        self.assertEqual(
            checkpoint_output_change(sample(2, 20), sample(3, 30))[
                "mean_size_effect_bytes"
            ],
            0,
        )
        self.assertEqual(
            checkpoint_output_change(sample(2, 20), sample(2, 30))[
                "count_effect_bytes"
            ],
            0,
        )
        for invalid in ({}, sample(0, 0), sample(True, 1), sample(2, 0)):
            self.assertIn("unavailable", checkpoint_output_change(invalid, ref))

    def test_installed_worker_windows_do_not_prorate_crossing_segments(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def logs(queued, tail):
                key = f"generation=3 sequence=9 kind=full attempt={queued}_1"
                return (
                    f"dense posting checkpoint build started {key} wal_prefix_bytes=40 trigger=wal\n"
                    f"dense checkpoint worker {key} queue_ns=3 admission_ns=2 success=true build_wall_ns=10\n"
                    f"dense checkpoint handoff {key} written_bytes=80\n"
                    f"dense posting checkpoint published {key} wal_prefix_bytes=40 wal_tail_bytes={tail} bytes=80\n"
                )

            def read(cuts=(100, 120, 140)):
                return checkpoint_work(path, cuts=cuts)["installed_worker_windows"]

            limit = 256 * 2**20 - 40
            path.write_text(
                "".join(logs(n, limit) for n in (85, 105, 111, 115, 135))
                + logs(95, limit - 1)
            )
            result = read()
            self.assertEqual(result["matched"], 6)
            self.assertEqual(result["excluded_publications"], 0)
            groups = result["groups"]
            load = groups["load_and_drain"]["full.wal"]
            self.assertEqual(load["segment_bytes"], 160)
            self.assertEqual(load["prefix_plus_tail_ge_256_mib"], 1)
            self.assertEqual(load["peak_prefix_plus_tail_bytes"], 256 * 2**20)
            self.assertEqual(load["prefix_plus_tail_ge_512_mib"], 0)
            self.assertEqual(load["below_full_threshold"], 2)
            self.assertEqual(load["additional_promotions_at_fixed_tail"], 1)
            path.write_text(logs(105, 512 * 2**20 - 40))
            limit_case = read()["groups"]["load_and_drain"]["full.wal"]
            self.assertEqual(limit_case["prefix_plus_tail_ge_512_mib"], 1)
            self.assertEqual(limit_case["additional_promotions_at_fixed_tail"], 0)
            crossing = groups["crosses_drain"]["full.wal"]
            self.assertEqual(crossing["segment_bytes"], 80)
            self.assertEqual(crossing["load_and_drain_overlap_ns"], 4)
            self.assertEqual(crossing["validation_overlap_ns"], 6)
            self.assertEqual(groups["validation"]["full.wal"]["segment_bytes"], 80)
            path.write_text(logs(93, limit) + logs(130, limit))
            self.assertEqual(
                set(read()["groups"]), {"crosses_load_start", "crosses_validation_end"}
            )
            path.write_text(
                logs(93, limit).replace("success=true", "success=true staged_bytes=79")
            )
            self.assertEqual(read()["excluded_publications"], 1)
            self.assertIn("unavailable", read((100, 90, 200)))
            self.assertIn("unavailable", read((100, 120, None)))
            path.write_text(
                logs(105, limit) * 2
                + logs(115, limit).replace("written_bytes=80", "written_bytes=20")
            )
            self.assertEqual(
                read(), dict(groups={}, matched=0, excluded_publications=3)
            )

    def test_replacement_drift_separates_restart_from_search_differences(self):
        a = {
            "_ranking_proof": {
                "before": ["a", "b", "c", "d"],
                "after": ["a", "b", "c", "d"],
            },
            "_default_hits": [(10, 99)] * 4,
        }
        b = {
            "_ranking_proof": {
                "before": ["a", "w", "x", "d"],
                "after": ["a", "w", "x", "z"],
            },
            "_default_hits": [(10, 99), (9, 98), (10, 100), (10, 99)],
        }
        report = replacement_drift(a, b)
        self.assertEqual(report["stable_in_both_but_different"], 2)
        self.assertEqual(report["changed_on_either_restart"], 1)
        self.assertEqual(report["different_ordered_results_equal_hit_counts"], 1)
        self.assertEqual(report["recall_at_100"]["net_hits"], 0)
        self.assertEqual(report["recall_at_100"]["lost"], 1)
        self.assertEqual(report["recall_at_100"]["gained"], 1)
        b["_default_hits"][0] = (9, 99)
        with self.assertRaisesRegex(ValueError, "same ordered"):
            replacement_drift(a, b)
        b["_default_hits"].pop()
        with self.assertRaises(ValueError):
            replacement_drift(a, b)

    def test_retired_delta_scans_require_complete_unambiguous_publications(self):
        def marker(g, kind, depth, retained, dead, written):
            tag = f"generation={g} sequence={g} kind={kind} attempt=2_1"
            return "\n".join(
                [
                    f"dense posting checkpoint build started {tag} trigger=wal wal_prefix_bytes=5 chain_deltas={depth} obsolete_scan_bytes={dead}",
                    f"dense checkpoint worker {tag} success=true build_wall_ns=10",
                    f"dense checkpoint handoff {tag} completed_wait_ns=1 prepare_ns=2 install_ns=3 written_bytes={written} retained_bytes={retained}",
                    f"dense posting checkpoint published {tag} wal_prefix_bytes=5 bytes={written} chain_deltas={depth + 1 if kind == 'delta' else 0}",
                ]
            )

        seed = marker(1, "delta", 1, 75, 5, 30)
        base = marker(2, "full", 2, 0, 10, 100)
        first = marker(3, "delta", 0, 100, 0, 40)
        second = marker(4, "delta", 1, 140, 12, 20)
        end = marker(5, "full", 2, 0, 30, 120)
        tail = marker(6, "delta", 0, 120, 0, 12)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def report(*events):
                path.write_text("\n".join(events))
                return checkpoint_work(path)["retired_delta_scans"]

            result = report(seed, base, first, second, end, tail)
            self.assertEqual(result["obsolete_share"], 0.5)
            self.assertEqual(result["delta_bytes"], 60)
            self.assertEqual(result["chains"][0]["delta_wal_bytes"], 10)
            for invalid in [
                "",
                second + "\n" + second,
                second.replace("retained_bytes=140", "retained_bytes=141"),
                second.replace("sequence=4", "sequence=1"),
                second.replace("success=true", "success=false"),
                second.replace("attempt=2_1", "attempt=2_2", 1),
                second.replace("obsolete_scan_bytes=12", "obsolete_scan_bytes=41"),
                second.replace("written_bytes=20", "written_bytes=21"),
            ]:
                with self.subTest(invalid=invalid):
                    self.assertIsNone(
                        report(base, first, invalid, end)["obsolete_share"]
                    )
            self.assertIsNone(
                report(base, first, second, end.replace("bytes=30", "bytes=5"))[
                    "obsolete_share"
                ]
            )
            resealed = marker(7, "full", 1, 0, 3, 125)
            self.assertEqual(
                report(base, second, end, tail, resealed)["obsolete_share"], 0.25
            )

    def test_full_staging_requires_exact_worker_and_extent(self):
        tag = "sequence=6 generation=5 kind=full attempt=2_1"
        records = [
            f"dense posting checkpoint build started {tag} trigger=obsolete wal_prefix_bytes=12",
            f"dense checkpoint worker {tag} success=true build_wall_ns=100",
            f"dense checkpoint handoff {tag} completed_wait_ns=1 prepare_ns=2 install_ns=3 written_bytes=120",
        ]
        stage = f"dense posting checkpoint staging {tag} bytes=120 overlay_ns=1 topology_ns=15 scans_ns=70 directory_ns=5 sync_ns=1 total_ns=92 deferred_patches=3"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def report(*events):
                path.write_text("\n".join([*events, *records]))
                return checkpoint_work(path)["publication_costs"]["groups"][
                    "full.obsolete.wal"
                ]

            retry = stage.replace("2_1", "2_2")
            direct = stage.replace(tag, "sequence=6")
            row = report(retry, stage, direct)
            self.assertEqual(row["staged_count"], 1)
            self.assertEqual(row["staging_totals"]["scans_ns"], 70)
            self.assertEqual(row["slowest_staging"]["deferred_patches"], 3)
            for events in [
                (direct,),
                (retry,),
                (stage, stage),
                (stage.replace("120", "121"),),
                (stage.replace("92", "91"),),
                (stage.replace("92", "101"),),
            ]:
                self.assertNotIn("staged_count", report(*events))

            self.assertNotIn("paced_build_count", row)
            self.assertNotIn("paced_staging_count", row)
            records[1] += " build_pause_ns=25"
            measured = (
                stage
                + " overlay_pause_ns=0 topology_pause_ns=4 scans_pause_ns=17 directory_pause_ns=1 sync_pause_ns=0"
            )
            row = report(measured)
            self.assertEqual(row["slowest_build"]["build_unpaced_ns"], 75)
            self.assertEqual(row["paced_build_count"], 1)
            self.assertEqual(row["paced_staging_count"], 1)
            self.assertEqual(row["paced_staging_totals"]["scans_unpaced_ns"], 53)
            self.assertEqual(row["slowest_staging"]["topology_unpaced_ns"], 11)
            for bad in [
                stage,
                measured.replace("scans_pause_ns=17", "scans_pause_ns=21"),
                measured.replace("sync_pause_ns=0", "sync_pause_ns=2"),
                measured.replace("overlay_pause_ns=0", "overlay_pause_ns=null"),
            ]:
                row = report(bad)
                self.assertEqual(row["staged_count"], 1)
                self.assertNotIn("paced_staging_count", row)
                self.assertNotIn("scans_unpaced_ns", row["slowest_staging"])
            records[1] = records[1].replace("pause_ns=25", "pause_ns=101")
            row = report(measured)
            self.assertNotIn("paced_build_count", row)
            self.assertNotIn("paced_staging_count", row)

    def test_publication_wait_is_paired_with_its_own_worker(self):
        def markers(sequence, attempt, prefix, build, wait):
            tag = f"generation=5 sequence={sequence} kind=full attempt={attempt}"
            return [
                f"dense posting checkpoint build started {tag} trigger=obsolete wal_prefix_bytes={prefix}",
                f"dense checkpoint worker {tag} success=true build_wall_ns={build}",
                f"dense checkpoint handoff {tag} completed_wait_ns={wait} prepare_ns=2 install_ns=3 written_bytes=120",
                f"dense checkpoint completion blockers generation=5 attempt={attempt} first_attempt_delay_ns={wait - 2} first_attempt_sweep=1 source_capture_overlap_ns={wait - 1} rebase_stage_ns={wait + 1}",
            ]

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            left = markers(6, "1_1", 5, 99, 3)
            right = markers(6, "2_2", 5, 1, 71)
            idle = markers(7, "3_3", 0, 20, 11)
            lines = left[:2] + right + idle + left[2:]
            path.write_text("\n".join(lines))
            result = checkpoint_work(path)["publication_costs"]
            row = result["groups"]["full.obsolete.wal"]
            self.assertEqual(row["totals"]["build_ns"], 100)
            self.assertEqual(row["totals"]["wait_ns"], 74)
            self.assertEqual(row["slowest_wait"]["build_ns"], 1)
            self.assertEqual(row["slowest_wait"]["source_capture_overlap_ns"], 70)
            self.assertEqual(row["slowest_wait"]["first_attempt_delay_ns"], 69)
            self.assertIs(row["slowest_wait"]["first_attempt_sweep"], True)
            self.assertNotIn("rebase_stage_ns", row["slowest_wait"])
            self.assertEqual(
                result["groups"]["full.obsolete.no_wal"]["totals"]["written_bytes"], 120
            )
            path.write_text("\n".join(lines + [right[-1], idle[2]]))
            result = checkpoint_work(path)["publication_costs"]
            self.assertEqual(result["excluded_handoffs"], 2)
            self.assertNotIn(
                "source_capture_overlap_ns",
                result["groups"]["full.obsolete.wal"]["slowest_wait"],
            )

    def test_shutdown_phase_attribution_keeps_concurrent_owners_separate(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"

            def phase(owner, stage, ms):
                return f"info: antfly_close phase={stage} at_ns={ms * 1000000} close_id={owner}"

            path.write_text(
                "\n".join(
                    [
                        phase(1, "begin", 1),
                        phase(2, "begin", 2),
                        phase(2, "core_deinit", 3),
                        phase(1, "executor_deinit", 4),
                        phase(2, "end", 5),
                        "error: graceful shutdown watchdog forcing exit timeout_ms=30000 stage=provider_owner_close stage_ms=20000 at_ns=30004000000",
                        phase(1, "begin", 31000),
                        phase(1, "end", 31002),
                    ]
                )
            )
            report = checkpoint_work(path)
            self.assertEqual(
                report["watchdog_exits"][0]["open_close_phases"],
                [{"phase": "executor_deinit", "observed_ms": 30000}],
            )
            self.assertEqual(report["close_phases_ms"]["core_deinit"]["max"], 2)
            self.assertEqual(report["close_phases_ms"]["begin"]["total"], 6)
            self.assertEqual(report["invalid_close_events"], 0)
            self.assertEqual(report["unfinished_close_attempts"], 0)
            path.write_text(
                "\n".join(
                    [phase(1, "begin", 3), phase(1, "end", 2), phase(2, "begin", 5)]
                )
            )
            report = checkpoint_work(path)
            self.assertEqual(report["invalid_close_events"], 1)
            self.assertEqual(report["unfinished_close_attempts"], 1)

    def test_completed_files_include_unpublished_and_direct_outputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            key = "generation=9 sequence=12 kind=delta attempt=99_"
            start = "dense posting checkpoint build started " + key
            worker = "dense checkpoint worker " + key
            handoff = "dense checkpoint handoff " + key
            install = "dense checkpoint install generation=9 sequence=17"
            log = [
                start + "1",
                worker + "1 success=false staged_bytes=25",
                start + "2",
                worker + "2 success=true staged_bytes=75",
                install,
                handoff + "2 written_bytes=75",
                start + "3",
                worker + "3 success=true staged_bytes=0",
                start + "4",
                worker + "4 success=true staged_bytes=20",
                install,
                "dense checkpoint direct source=initial staged_bytes=100 installed=true",
                "dense checkpoint direct source=flatten staged_bytes=30 installed=false",
            ]

            def measured(lines):
                path.write_text("\n".join(lines))
                return checkpoint_work(path)["segment_output"]

            self.assertEqual(
                measured(log),
                dict(
                    issues=[],
                    completed_bytes=250,
                    installed_bytes=175,
                    unpublished_bytes=75,
                    direct_bytes=130,
                ),
            )
            for invalid in [
                log + [install],
                log + [log[1]],
                log + [start + "5"],
                log + [worker + "bad"],
                log + [handoff + "1 written_bytes=25"],
                [line.replace("staged_bytes=25", "") for line in log],
                [line.replace("written_bytes=75", "written_bytes=77") for line in log],
            ]:
                result = measured(invalid)
                self.assertTrue(result["issues"])
                self.assertIsNone(result["completed_bytes"])

    def test_worker_without_handoff_and_provider_timeout(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            worker = "dense checkpoint worker generation=2 sequence=10 kind=delta success=true attempt=51_1"
            handoff = "dense checkpoint handoff generation=2 sequence=10 kind=delta attempt=51_2"
            watchdog = "error: graceful shutdown watchdog forcing exit timeout_ms=30000 stage=provider_jobs stage_ms=15271"
            path.write_text(f"{worker}\n{handoff}\n{watchdog}")
            report = checkpoint_work(path)
            self.assertEqual(report["successful_workers_without_handoff"], 1)
            self.assertEqual(
                report["watchdog_exits"],
                [{"timeout_ms": 30000, "stage": "provider_jobs", "stage_ms": 15271}],
            )
            path.write_text("\n".join([worker, handoff.replace("51_2", "51_1")]))
            self.assertEqual(
                checkpoint_work(path)["successful_workers_without_handoff"], 0
            )

    def test_patch_tradeoffs_require_a_consistent_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            key = " generation=2 sequence=100 kind=delta attempt=81_1 "
            lines = [
                "dense posting checkpoint build started" + key + "trigger=acceleration",
                "dense checkpoint worker" + key + "success=true",
                "dense checkpoint patch costs"
                + key
                + "node_bases=2 node_patches=1 node_saved=1048576 node_lookup_ns=1500000000 quantized_bases=3 quantized_patches=0 quantized_saved=0 quantized_lookup_ns=600",
                "dense posting checkpoint published"
                + key
                + "bytes=4096 patched_value_bytes=1048580 encoded_patch_bytes=4 patches=1",
                "dense checkpoint handoff" + key + "written_bytes=4096",
            ]

            def measure(data):
                path.write_text(data)
                return checkpoint_work(path)["published_patch_costs"]

            log = "\n".join(lines)
            m = measure(log)["acceleration"]
            self.assertEqual(m["node_lookup_s_per_mib_saved"], 1.5)
            self.assertIsNone(m["quantized_lookup_s_per_mib_saved"])
            for bad in (
                log.replace("written_bytes=4096", "written_bytes=64"),
                log.replace("node_saved=1048576", "node_saved=1"),
                log.replace("81_1", "81_2", 1),
                log + "\n" + lines[2],
                log.replace("success=true", "success=false"),
            ):
                self.assertEqual(measure(bad), {})

    def test_longest_checkpoint_only_joins_same_attempt(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            key = " generation=2 sequence=100 kind=delta"
            worker = "dense checkpoint worker" + key + " success=true "
            patch = "dense checkpoint patch costs" + key
            lines = [
                worker + "attempt=81_1 build_wall_ns=100 build_pause_ns=30",
                worker + "attempt=81_2 build_wall_ns=80 build_pause_ns=50",
                patch + " attempt=81_2 node_lookup_ns=60",
                patch + " attempt=81_1 node_lookup_ns=10",
                "dense checkpoint delta scan" + key + " attempt=81_1 rebuild_ns=20",
                "dense checkpoint handoff" + key + " completed_wait_ns=99",
            ]
            path.write_text("\n".join(lines))
            self.assertEqual(
                checkpoint_work(path)["longest_builds_ns"]["delta.true"],
                {
                    "build_wall_ns": 100,
                    "build_pause_ns": 30,
                    "node_lookup_ns": 10,
                    "rebuild_ns": 20,
                },
            )
            path.write_text("\n".join(lines + [lines[3]]))
            self.assertNotIn(
                "node_lookup_ns",
                checkpoint_work(path)["longest_builds_ns"]["delta.true"],
            )

            path.write_text(
                "\n".join(
                    [
                        lines[0] + " query_pause_ns=24 query_quiet_pause_ns=7",
                        lines[1] + " query_pause_ns=48",
                    ]
                )
            )
            result = checkpoint_work(path)
            self.assertEqual(
                result["longest_builds_ns"]["delta.true"]["query_active_pause_ns"], 17
            )
            self.assertEqual(
                result["stages_ms"]["worker.delta.true.query_active_pause"]["samples"],
                1,
            )
            path.write_text(lines[0] + " query_pause_ns=2 query_quiet_pause_ns=3")
            with self.assertRaisesRegex(
                ValueError, "invalid checkpoint quiet interval"
            ):
                checkpoint_work(path)

    def test_write_exposure_includes_lexical_verification_and_missing_observations(
        self,
    ):
        from vdb_compare import witness_windows, write_exposure

        record = {
            "witness_scheduled": True,
            "probe": {"rank": 1},
            "witness_s": {
                "vector_probe": [1, 2],
                "text_probe": [2, 3],
                "verify": [3, 4],
            },
            "observation_s": {"system": [0, 1]},
        }
        windows = witness_windows([record])
        report = write_exposure([(0, 1), (2, 2.5), (3.25, 3.5), (4, 5)], windows)
        self.assertEqual(report["during_witness"]["batches"], 2)
        self.assertEqual(report["during_witness"]["slow_request_s"], 0.5)
        self.assertEqual(report["outside_witness"]["batches"], 2)
        self.assertEqual(report["outside_witness"]["slow_request_s"], 2)
        del record["witness_s"]
        self.assertIn(
            "unavailable", write_exposure([(0, 1)], witness_windows([record]))
        )

    def test_probe_intersections_count_acknowledgements_and_split_intervals(self):
        from vdb_compare import probe_write_overlap

        overlap = probe_write_overlap(
            [(1, 2), (3, 6), (8, 10)],
            [(0, 1), (1, 1.25), (1.25, 4), (4, 5), (6, 8), (9, 11)],
        )
        self.assertEqual(
            overlap,
            {
                "write_overlap_s": 4,
                "writes_overlapping": 4,
                "writes_completed_by_probe_end": 3,
                "writes_fully_inside": 2,
                "writes_started_during_finished_after": 2,
                "median_s_after_probe": 1.5,
                "probe_intervals": 3,
                "acknowledged_writes": 6,
            },
        )

    def test_probe_trailing_writes_ignore_older_requests_and_touching_intervals(self):
        from vdb_compare import probe_write_overlap

        intervals = [(0, 2), (3, 4), (5, 8)]
        probes = [(1, 3), (4, 5), (6, 7)]
        result = probe_write_overlap(probes, intervals)
        self.assertEqual(result["writes_started_during_finished_after"], 0)
        self.assertIsNone(result["median_s_after_probe"])
        result = probe_write_overlap(probes, [(1, 9)])
        self.assertEqual(result["writes_started_during_finished_after"], 1)
        self.assertEqual(result["median_s_after_probe"], 6)

    def test_background_probes_can_overlap_writes_but_not_each_other(self):
        from vdb_compare import driver_timing

        def record(t):
            return {
                "elapsed": t,
                "observation_s": {
                    k: [t, t] for k in ("dense", "text", "serving", "system")
                },
            }

        a, b = record(1), record(4)
        a.update(
            witness_scheduled=True,
            probe={"rank": 1},
            witness_s={"vector_probe": [1, 6], "text_probe": [6, 7], "verify": [7, 8]},
        )
        timing = driver_timing([a, b], 5, [5000], write_intervals=[(0, 5)])
        self.assertEqual(timing["vector_probe_writes"]["write_overlap_s"], 4)
        self.assertEqual(timing["independent_operations_s"], {"vector_probe": 4})
        self.assertEqual(timing["diagnostics_s"], 0)
        b.update(
            witness_scheduled=True,
            probe={"rank": None},
            witness_s={"vector_probe": [4, 5], "text_probe": [5, 6]},
        )
        with self.assertRaisesRegex(ValueError, "overlapping witnesses"):
            driver_timing([a, b], 5, [5000])
        del b["probe"]
        with self.assertRaisesRegex(ValueError, "missing independent witness"):
            driver_timing([a, b], 5, [5000])
        trials = {name: fixture(name) for name in ("shipping", "capture")}
        trials["capture"][0]["async_witness"] = True
        with self.assertRaisesRegex(ValueError, "unmatched witness scheduling"):
            compare(trials, policy="capture")

    def test_driver_observations_exclude_post_ack_and_keep_legacy_unknown(self):
        from vdb_compare import driver_timing

        rec = {
            "elapsed": 1,
            "observation_s": {
                "dense": [1, 2],
                "text": [2, 3],
                "serving": [3, 4],
                "system": [4, 5],
                "vector_probe": [5, 10],
                "text_probe": [10, 11],
                "verify": [11, 12],
            },
            "probe": {"rank": 1},
        }
        final = {
            "elapsed": 15,
            "observation_s": {
                "dense": [15, 50],
                "text": [51, 52],
                "serving": [52, 53],
                "system": [53, 54],
            },
        }
        result = driver_timing([rec, final], 15, [1000, 2000])
        self.assertEqual(result["diagnostics_s"], 11)
        self.assertEqual(result["other_driver_s"], 1)
        self.assertEqual(result["by_operation_s"]["vector_probe"], 5)
        self.assertIsNone(driver_timing([rec, {}], 15, [1000])["diagnostics_s"])
        # The witness spans [5,10). Slot 30 belongs to drain. Results
        # arrive out of order, and a skipped request has no dispatch time.
        slots = [
            {"i": 30, "skip": True},
            {"i": 20, "ms": 2},
            {"i": 10, "skip": True},
            {"i": 9, "ms": 2000},
            {"i": 19, "error": "timeout"},
        ]
        with self.assertRaisesRegex(ValueError, "synchronous vector probe overlaps"):
            driver_timing(
                [rec, final], 15, [1000, 2000], write_intervals=[(0, 1), (5, 7)]
            )
        timing = driver_timing([rec, final], 15, [1000], slots, [(0, 1)])
        self.assertEqual(timing["vector_probe_writes"]["writes_overlapping"], 0)
        self.assertEqual(timing["vector_probe_count"], 1)
        self.assertEqual(timing["vector_probe_max_s"], 5)
        groups = timing["scheduled_reads"]
        self.assertEqual(groups["during_vector_probe"]["arrivals"], 2)
        self.assertEqual(groups["during_vector_probe"]["skips"], 1)
        self.assertEqual(groups["during_vector_probe"]["errors"], 1)
        self.assertEqual(groups["outside_vector_probe"]["arrivals"], 2)
        self.assertEqual(groups["outside_vector_probe"]["skips"], 0)
        for bad in ([1, 3], [3, 2], [2, float("nan")], [2, float("inf")]):
            rec["observation_s"]["text"] = bad
            with self.assertRaises(ValueError):
                driver_timing([rec], 15, [1000])

    def test_stalled_visibility_excludes_probe_time_and_breaks_on_missing_evidence(
        self,
    ):
        from vdb_compare import longest_dense_stall

        def sample(t, seq, target=20):
            return {
                "observation_s": {"dense": [t, t + 1]},
                "dense": {
                    "dense_posting_frontier": {"searchable": seq},
                    "dense_replay_target_sequence": target,
                },
            }

        records = [sample(0, 10), sample(2, 11), sample(5, 11, 21), sample(8, 11, 22)]
        slots = [
            {"i": 5, "skip": True},
            {"i": 6, "error": "timeout"},
            {"i": 15, "skip": True},
            {"i": 16, "skip": True},
        ]
        self.assertEqual(
            longest_dense_stall(records, slots),
            dict(begin_s=3, end_s=8, duration_s=5, scheduled=2, errors=1, skips=1),
        )
        missing_window = sample(5, 11)
        del missing_window["observation_s"]
        for broken in (
            sample(5, None),
            sample(5, 11, 11),
            sample(5, 11, 19),
            sample(5, 12),
            sample(2.5, 11),
            missing_window,
        ):
            self.assertIsNone(longest_dense_stall([records[1], broken], None))
        records[2].pop("observation_s")
        self.assertIsNone(longest_dense_stall(records, slots))

    def test_old_replay_position_does_not_certify_searchability(self):
        from vdb_compare import longest_dense_stall

        records = [
            dict(
                observation_s={"dense": [t, t + 1]},
                dense={
                    "async_indexing": {
                        "dense_catch_up": dict(
                            current_sequence=8411,
                            current_target_sequence=9774,
                            phase="replay",
                        )
                    }
                },
            )
            for t in (0, 30, 60)
        ]
        self.assertIsNone(longest_dense_stall(records, None))
        self.assertEqual(
            longest_dense_stall(records, None, position="replay")["duration_s"], 59
        )
        records[1]["dense"]["async_indexing"]["dense_catch_up"]["phase"] = "ready"
        self.assertIsNone(longest_dense_stall(records, None, position="replay"))

    def test_aborted_replay_keeps_applied_debt_distinct_from_stale_cursor(self):
        from vdb_compare import longest_dense_stall

        def sample(t, **kw):
            return dict(
                observation_s={"dense": [t, t + 1]},
                dense=dict(
                    dense_replay_applied_sequence=8314,
                    dense_replay_target_sequence=9774,
                    async_indexing={
                        "dense_catch_up": dict(
                            {
                                "current_sequence": 8411,
                                "current_target_sequence": 9774,
                                "active": False,
                                "phase": "idle",
                                "progress_updates": 126,
                            },
                            **kw,
                        )
                    },
                ),
            )

        records = [
            sample(0, active=True, phase="replay"),
            sample(30),
            sample(60),
            sample(90),
        ]
        self.assertIsNone(longest_dense_stall(records, None))
        self.assertIsNone(longest_dense_stall(records, None, position="replay"))
        full = longest_dense_stall(records, None, position="applied")
        self.assertEqual(full["duration_s"], 89)
        self.assertEqual(full["applied_sequence"], 8314)
        idle = longest_dense_stall(
            records,
            [{"i": 60, "skip": True}, {"i": 62}, {"i": 179, "skip": True}],
            position="idle_debt",
        )
        self.assertEqual(
            (idle["duration_s"], idle["scheduled"], idle["skips"]), (59, 2, 1)
        )
        for middle in (
            sample(60, active=True),
            sample(60, phase="bulk_finish"),
            sample(60, progress_updates=127),
            sample(60, progress_updates=None),
        ):
            records[2] = middle
            self.assertIsNone(longest_dense_stall(records, None, position="idle_debt"))

    def test_flat_count_may_hide_progress_and_slow_sampling(self):
        from vdb_compare import indexing_intervals

        def sample(start, end, seq):
            return {
                "elapsed": start,
                "rows": 100,
                "serving_completed": {"skips": 0},
                "dense": {
                    "total_indexed": 10,
                    "dense_posting_frontier": {"searchable": seq},
                },
                "observation_s": {"dense": [start, end]},
            }

        records = [sample(1, 29, 1), sample(31, 32, 2), sample(61, 62, 2)]
        result = indexing_intervals(records, "dense")
        self.assertEqual(result["longest_flat_with_backlog_s"], 60)
        self.assertEqual(result["longest_flat_lower_bound_s"], 32)
        self.assertEqual(result["flat_intervals_with_frontier_progress"], 1)
        del records[1]["observation_s"]
        self.assertIsNone(
            indexing_intervals(records, "dense")["longest_flat_lower_bound_s"]
        )

    def setUp(self):
        self.inputs = {arm: fixture(arm) for arm in ARMS}

    def test_comparability(self):
        for k in MATCH:
            with self.subTest(k=k):
                inputs = {arm: fixture(arm) for arm in ARMS}
                inputs["candidate"][0][k] = None
                with self.assertRaisesRegex(ValueError, k):
                    compare(inputs)

    def test_replay_handoff_needs_published_tail_and_lower_wait(self):
        inputs = {
            name: fixture(name) for name in ("shipping", "capture", "replay_handoff")
        }
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            for prepared, wait in ((0, 1), (1, 11), (1, 3)):
                for arm, ms in zip(inputs, (20, 11, wait), strict=True):
                    log.write_text(
                        f"dense checkpoint handoff generation=1 completed_wait_ns={ms * 1000000} install_ns=20\n"
                        f"dense checkpoint completion blockers generation=1 replay_prepared={prepared} replay_install=0\n"
                    )
                    inputs[arm][1]["checkpoint_work"] = checkpoint_work(log)
                    inputs[arm][0]["_ranking_proof"] = {"before": [1], "after": [1]}
                flags = compare(inputs, policy="replay_handoff")["arms"][
                    "replay_handoff"
                ]["review"]
                self.assertEqual(
                    "checkpoint_policy_not_exercised" in flags, not prepared
                )
                self.assertEqual(
                    "no_handoff_wait_saving_vs_capture" in flags, wait >= 11
                )
                self.assertNotIn("no_handoff_wait_saving_vs_shipping", flags)
            inputs["capture"][0]["_ranking_proof"]["before"] = [2]
            flags = compare(inputs, policy="replay_handoff")["arms"]["replay_handoff"][
                "review"
            ]
            self.assertIn("ordered_change_vs_capture", flags)

    def test_capture_policy_requires_actual_publication(self):
        self.assertEqual(
            arm_args("capture"), ["-e", "ANTFLY_EXPERIMENT_CHECKPOINT_DURING_CAPTURE=1"]
        )
        inputs = {name: fixture(name) for name in ("shipping", "capture")}
        with self.assertRaisesRegex(ValueError, "unmatched comparison arms"):
            compare(inputs, policy="headroom")
        for total in (0, 1):
            inputs["capture"][1]["checkpoint_work"] = {
                "work": {
                    "completion blockers.during_source_capture": {
                        "samples": 7,
                        "total": total,
                    },
                    "completion blockers.source_capture_overlap_ns": {"total": 1000},
                }
            }
            result = compare(inputs, policy="capture")
            self.assertEqual(
                "checkpoint_policy_not_exercised"
                in result["arms"]["capture"]["review"],
                total == 0,
            )

    def test_classic_admission_requires_reuse_and_device_savings(self):
        self.assertEqual(
            arm_args("classic_inherit"),
            ["-e", "ANTFLY_EXPERIMENT_INHERIT_DELTA_SCANS=1"],
        )
        trials = {arm: fixture(arm) for arm in ("shipping", "classic_inherit")}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"

            def evidence(arm, reads, ns, inherited, captured):
                log.write_text(
                    "dense checkpoint worker kind=delta success=true "
                    f"reader_blocks_ns={ns} reader_scan_ns={ns} reader_latest_rows=10 "
                    f"reader_prior_rows={10 - inherited} reader_inherited_scans={inherited} "
                    f"reader_captured_costs={captured} reader_resolved_costs={4 - captured}\n"
                )
                trials[arm][1].update(
                    checkpoint_work=checkpoint_work(log),
                    guest_reads_per_row=reads,
                    reads_per_row_through_validation=reads,
                )

            def flags():
                return compare(trials, policy="classic_inherit")["arms"][
                    "classic_inherit"
                ]["review"]

            evidence("shipping", 2, 1000000, 0, 0)
            evidence("classic_inherit", 1, 900000, 10, 4)
            self.assertEqual([], flags())
            evidence("classic_inherit", 2, 1000000, 0, 4)
            self.assertIn("incomplete_classic_reuse", flags())
            self.assertIn("no_classic_admission_saving", flags())
            self.assertIn("no_saving_reads_per_row_through_validation", flags())
            evidence("shipping", 2, 1000000, 1, 0)
            self.assertIn("inheritance_in_control", flags())

    def test_metadata_pages_require_observed_work_and_physical_savings(self):
        trials = {arm: fixture(arm) for arm in ("shipping", "metadata_pages")}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"

            def set_trial(arm, latest, hinted, reads):
                log.write_text(
                    "dense checkpoint worker kind=delta success=true "
                    f"reader_blocks_ns=100000 reader_latest_rows={latest} "
                    f"reader_latest_ns=20000 reader_prior_ns=60000 reader_prior_rows=10 reader_hint_bytes={hinted}\n"
                )
                trial = trials[arm][1]
                trial["checkpoint_work"] = checkpoint_work(log)
                trial["guest_reads_per_row"] = reads

            def flags():
                return compare(trials, policy="metadata_pages")["arms"][
                    "metadata_pages"
                ]["review"]

            set_trial("shipping", 10, 0, 2)
            set_trial("metadata_pages", 10, 0, 2)
            self.assertIn("no_physical_read_saving", flags())
            self.assertIn("checkpoint_policy_not_exercised", flags())
            self.assertIn("no_reader_blocks_saving_per_directory", flags())
            set_trial("metadata_pages", 20, 8192, 1)
            self.assertNotIn("no_reader_blocks_saving_per_directory", flags())
            self.assertNotIn("checkpoint_policy_not_exercised", flags())
            set_trial("shipping", 10, 8192, 2)
            self.assertIn("metadata_hints_in_control", flags())

    def test_writer_edge_retention_requires_actual_latest_reader_saving(self):
        self.assertEqual(
            arm_args("scan_edges"), ["-e", "ANTFLY_EXPERIMENT_SCAN_EDGES=1"]
        )
        trials = {arm: fixture(arm) for arm in ("shipping", "scan_edges")}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"

            def trial(arm, hints, ns, reads, selected=0):
                log.write_text(
                    "dense checkpoint worker kind=delta success=true reader_latest_rows=10 reader_prior_rows=0 "
                    f"reader_blocks_ns={ns + 200} reader_latest_ns={ns} reader_hint_bytes=0\n"
                    f"dense posting checkpoint published kind=delta edge_hint_bytes={hints} scan_edge_bytes={selected}\n"
                )
                trials[arm][1].update(
                    checkpoint_work=checkpoint_work(log),
                    guest_reads_per_row=reads,
                    reads_per_row_through_validation=reads,
                )

            def flags():
                return compare(trials, policy="scan_edges")["arms"]["scan_edges"][
                    "review"
                ]

            trial("shipping", 0, 100000, 4)
            trial("scan_edges", 0, 10000, 3)
            self.assertIn("checkpoint_policy_not_exercised", flags())
            trial("scan_edges", 8192, 100000, 3)
            self.assertIn("no_latest_directory_saving", flags())
            trial("scan_edges", 8192, 10000, 4)
            self.assertIn("no_validation_read_saving", flags())
            trial("scan_edges", 8192, 10000, 3)
            self.assertEqual([], flags())

            self.assertEqual(
                arm_args("delta_scan_edges"),
                ["-e", "ANTFLY_EXPERIMENT_DELTA_SCAN_EDGES=1"],
            )
            isolated = {
                "shipping": trials["shipping"],
                "delta_scan_edges": fixture("delta_scan_edges"),
            }
            from copy import deepcopy

            isolated["delta_scan_edges"][1].update(deepcopy(trials["scan_edges"][1]))

            def delta_review():
                return compare(isolated, policy="delta_scan_edges")["arms"][
                    "delta_scan_edges"
                ]["review"]

            self.assertIn("no_directory_edges_retained", delta_review())
            self.assertEqual(
                arm_args("delta_reserved"),
                arm_args("delta_scan_edges")
                + ["-e", "ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES=1"],
            )
            trials["delta_reserved"] = fixture("delta_reserved")
            trial("delta_reserved", 8192, 9000, 2, 4096)

            def reserved_delta():
                return compare(
                    {**isolated, "delta_reserved": trials["delta_reserved"]},
                    policy="delta_reserved",
                )["arms"]["delta_reserved"]

            self.assertEqual([0, 0.5], reserved_delta()["scan_edge_share"])
            self.assertEqual([], reserved_delta()["review"])
            work = isolated["delta_scan_edges"][1]["checkpoint_work"]["work"]
            work["published.delta.scan_edge_bytes"]["total"] = 4096
            self.assertEqual([], delta_review())
            self.assertIn("no_scan_edge_priority_gain", reserved_delta()["review"])
            work["published.full.edge_hint_bytes"] = {"total": 4096}
            self.assertIn("retention_outside_delta", delta_review())
            del work["published.full.edge_hint_bytes"]
            planned = {
                "shipping": trials["shipping"],
                "checkpoint_plan": fixture("checkpoint_plan"),
                "planned_reserved": fixture("planned_reserved"),
            }
            planned["checkpoint_plan"][1].update(deepcopy(trials["shipping"][1]))
            planned["planned_reserved"][1].update(deepcopy(trials["delta_reserved"][1]))

            for _, metrics in planned.values():
                metrics.update(
                    guest_write_bytes_per_row=100,
                    write_bytes_per_row_through_validation=100,
                )

            def combined():
                return compare(planned, policy="planned_reserved")["arms"][
                    "planned_reserved"
                ]

            self.assertIn("missing_planned_publications", combined()["review"])
            for arm in ("checkpoint_plan", "planned_reserved"):
                planned[arm][1]["checkpoint_work"]["work"][
                    "published.delta.page_plan_calls"
                ] = {"total": 8, "samples": 1}
            self.assertEqual([0, 0.5], combined()["scan_edge_share"])
            self.assertEqual([], combined()["review"])
            prefix_trials = deepcopy(planned)
            prefix_trials["planned_prefix"] = fixture("planned_prefix")
            child = prefix_trials["planned_prefix"][1]
            child.update(deepcopy(planned["planned_reserved"][1]))
            child.update(guest_reads_per_row=1, reads_per_row_through_validation=1)
            blocks = "worker.delta.true.reader_blocks"
            child["checkpoint_work"]["stages_ms"][blocks]["total"] /= 2
            for name, skip in (("planned_reserved", 0), ("planned_prefix", 3)):
                counts = prefix_trials[name][1]["checkpoint_work"]["work"]
                for key, value in (
                    ("prefix_segments", skip),
                    ("inherited_scans", 0),
                    ("captured_costs", 0),
                ):
                    counts["worker.delta.true.reader_" + key] = {
                        "samples": 1,
                        "total": value,
                    }

            def prefix_review():
                return compare(prefix_trials, policy="planned_prefix")["arms"][
                    "planned_prefix"
                ]["review"]

            self.assertEqual([], prefix_review())
            prefix_work = child["checkpoint_work"]["work"]
            missing = prefix_work["worker.delta.true.reader_prefix_segments"].pop(
                "total"
            )
            self.assertIn("incomplete_prefix_evidence_planned_prefix", prefix_review())
            prefix_work["worker.delta.true.reader_prefix_segments"]["total"] = missing
            for field, bad, reason in (
                (
                    "worker.delta.true.reader_prefix_segments",
                    0,
                    "checkpoint_policy_not_exercised",
                ),
                (
                    "worker.delta.true.reader_captured_costs",
                    1,
                    "contaminated_prefix_planned_prefix",
                ),
                (
                    "published.delta.page_plan_calls",
                    0,
                    "missing_prefix_planning_planned_prefix",
                ),
            ):
                old_value = prefix_work[field]["total"]
                prefix_work[field]["total"] = bad
                self.assertIn(reason, prefix_review())
                prefix_work[field]["total"] = old_value
            child["guest_write_bytes_per_row"] = 106
            self.assertIn(
                "prefix_guest_write_bytes_per_row_vs_planned_reserved", prefix_review()
            )
            child["guest_write_bytes_per_row"] = 100
            child["checkpoint_work"]["stages_ms"][blocks]["total"] *= 2
            self.assertIn("no_prefix_preparation_saving", prefix_review())

            self.assertEqual(
                arm_args("planned_paired"),
                arm_args("planned_reserved")
                + ["-e", "ANTFLY_EXPERIMENT_PAIR_SCAN_EDGES=1"],
            )
            padded = fixture("planned_paired")
            padded[1].update(deepcopy(planned["planned_reserved"][1]))
            padded[1].update(guest_reads_per_row=1, reads_per_row_through_validation=1)
            stats = padded[1]["checkpoint_work"]
            for field in ("reader_latest", "reader_blocks"):
                stats["stages_ms"]["worker.delta.true." + field]["total"] /= 2

            def padded_review():
                return compare(
                    {**planned, "planned_paired": padded}, policy="planned_paired"
                )["arms"]["planned_paired"]["review"]

            self.assertIn("missing_or_unmatched_directory_padding", padded_review())
            for sample, padding in ((planned["planned_reserved"], 0), (padded, 128)):
                sample[1]["checkpoint_work"]["work"][
                    "published.delta.scan_padding_bytes"
                ] = {"total": padding, "samples": 1}
            self.assertEqual([], padded_review())
            self.assertEqual(
                arm_args("planned_elastic"),
                arm_args("planned_paired")
                + ["-e", "ANTFLY_EXPERIMENT_ELASTIC_SCAN_EDGES=1"],
            )
            elastic = fixture("planned_elastic")
            elastic[1].update(deepcopy(padded[1]))
            elastic[1].update(
                guest_reads_per_row=0.5, reads_per_row_through_validation=0.5
            )
            estats = elastic[1]["checkpoint_work"]
            for field in ("reader_latest", "reader_blocks"):
                estats["stages_ms"]["worker.delta.true." + field]["total"] /= 2

            def elastic_review():
                return compare(
                    {**planned, "planned_paired": padded, "planned_elastic": elastic},
                    policy="planned_elastic",
                )["arms"]["planned_elastic"]["review"]

            self.assertIn("missing_or_unmatched_extended_edges", elastic_review())
            stats["work"]["published.delta.scan_edge_bytes"]["max"] = 4096
            estats["work"]["published.delta.scan_edge_bytes"].update(
                max=34783232, total=34783232
            )
            estats["work"]["published.delta.edge_hint_bytes"]["total"] = 34783232
            estats["events"]["extended_delta_edges"] = 1
            self.assertIn("missing_observed_search_reads_per_row", elastic_review())
            for side in (padded, elastic):
                side[1].update(
                    observed_search_reads_per_row=2,
                    observed_search_read_bytes_per_row=4096,
                )
            self.assertIn("no_saving_observed_search_reads_per_row", elastic_review())
            elastic[1]["observed_search_reads_per_row"] = 1
            elastic[1]["observed_search_read_bytes_per_row"] += 1
            self.assertIn(
                "no_saving_observed_search_read_bytes_per_row", elastic_review()
            )
            elastic[1]["observed_search_read_bytes_per_row"] -= 1
            self.assertEqual([], elastic_review())
            estats["work"]["published.delta.scan_edge_bytes"]["max"] = 41 * 1024**2
            self.assertIn("invalid_edge_peak", elastic_review())
            stats["work"]["published.delta.page_plan_calls"]["total"] = 0
            self.assertIn("missing_planned_publications", padded_review())
            planned["planned_reserved"][1]["guest_write_bytes_per_row"] = 105
            self.assertIn(
                "write_amplification_guest_write_bytes_per_row_vs_checkpoint_plan",
                combined()["review"],
            )
            planned["planned_reserved"][1]["guest_write_bytes_per_row"] = 100
            planned["checkpoint_plan"][1]["checkpoint_work"]["work"][
                "published.delta.edge_hint_bytes"
            ]["total"] = 128
            self.assertIn("metadata_hints_in_planner_control", combined()["review"])
            del trials["delta_reserved"]
            trials["reserve_scan_edges"] = fixture("reserve_scan_edges")

            def reserved():
                return compare(trials, policy="reserve_scan_edges")["arms"][
                    "reserve_scan_edges"
                ]["review"]

            trial("reserve_scan_edges", 8192, 9000, 2)
            self.assertIn("no_scan_edge_priority_gain", reserved())
            trial("reserve_scan_edges", 8192, 12000, 2, 4096)
            self.assertIn("no_latest_directory_saving", reserved())
            trial("reserve_scan_edges", 8192, 9000, 2, 4096)
            self.assertEqual([], reserved())

    def test_delta_write_slice_requires_measured_shortening(self):
        arm = "delta_write_slice"
        self.assertEqual(arm_args(arm), ["-e", "ANTFLY_EXPERIMENT_DELTA_WRITE_SLICE=1"])
        trials = {name: fixture(name) for name in ("shipping", arm)}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"

            def trial(name, shortened, extra=""):
                log.write_text(
                    "dense checkpoint worker kind=delta success=true write_pause_ns=4000000 "
                    f"query_pause_ns=1000000 read_queue_pause_ns=2000000 short_write_slices={shortened}\n"
                    + extra
                )
                trials[name][1]["checkpoint_work"] = checkpoint_work(log)

            def flags():
                return compare(trials, policy=arm)["arms"][arm]["review"]

            trial(arm, 0)
            self.assertIn("missing_delta_write_pressure", flags())
            trial("shipping", 0)
            self.assertIn("checkpoint_policy_not_exercised", flags())
            trial(arm, 1)
            self.assertEqual([], flags())
            trial("shipping", 1)
            self.assertIn("write_slice_in_control", flags())
            trial("shipping", 0)
            trial(
                arm,
                1,
                "dense checkpoint worker kind=full success=true short_write_slices=1\n",
            )
            self.assertIn("write_slice_outside_delta", flags())

    def test_apply_budget_needs_a_measured_yield(self):
        self.assertEqual(
            arm_args("apply"), ["-e", "ANTFLY_EXPERIMENT_DENSE_APPLY_BUDGET=1"]
        )
        inputs = {name: fixture(name) for name in ("shipping", "apply")}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            for observed in (False, True):
                log.write_text(
                    "dense replay collection checkpoint_yield=true\n"
                    + "dense replay apply yield apply_ns=3050000000 items=768 applied_windows=1 slices=32\n"
                    * observed
                )
                inputs["apply"][1]["checkpoint_work"] = checkpoint_work(log)
                result = compare(inputs, policy="apply")
                self.assertEqual(
                    "checkpoint_policy_not_exercised"
                    in result["arms"]["apply"]["review"],
                    not observed,
                )

    def test_replay_slices_need_multiple_applied_windows(self):
        self.assertEqual(
            arm_args("slices"), ["-e", "ANTFLY_EXPERIMENT_DENSE_REPLAY_SLICES=1"]
        )
        inputs = {name: fixture(name) for name in ("shipping", "slices")}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            for windows, items, accepted in [
                (1, 512, False),
                (2, 0, False),
                (17, 3, False),
                (6, 9216, True),
            ]:
                log.write_text(
                    f"dense replay sliced apply windows={windows} items={items} apply_ns=501 collect_ns=19\n"
                )
                counters = checkpoint_work(log)
                inputs["slices"][1]["checkpoint_work"] = counters
                result = compare(inputs, policy="slices")
                self.assertEqual(
                    "checkpoint_policy_not_exercised"
                    in result["arms"]["slices"]["review"],
                    not accepted,
                )
                if accepted:
                    self.assertEqual(counters["events"]["sliced_items"], items)
                    self.assertEqual(counters["events"]["sliced_windows"], windows)
                    self.assertEqual(counters["events"]["sliced_apply_ns"], 501)

    def test_packed_lifecycle_requires_publication_and_convergence(self):
        self.assertEqual(
            arm_args("row_packed_idle"),
            arm_args("row_pack") + ["-e", "ANTFLY_EXPERIMENT_ADAPTIVE_ROW_IDLE=1"],
        )
        self.assertEqual(
            comparison_arms(False, "row_pack"), ("shipping", "row_batch", "row_pack")
        )
        for policy, arm in (
            ("packed_lifecycle", "row_pack"),
            ("row_packed_idle", "row_packed_idle"),
        ):
            self.assertEqual(comparison_arms(False, policy), ("shipping", arm))
            trials = {k: fixture(k) for k in ("shipping", arm)}
            _, m = trials[arm]
            review = compare(trials, policy=policy)["arms"][arm]["review"]
            for reason in (
                "no_faster_searchable_convergence",
                "no_checkpoint_amplification_saving",
                "checkpoint_policy_not_exercised",
                "missing_pre_repack_search",
                "missing_published_repack_search",
            ):
                self.assertIn(reason, review)
            m.update(
                rows_per_s_through_catchup=101,
                checkpoint_bytes_per_row=480,
                checkpoint_work={
                    "matched_row_layouts": {"delta.row_burst.1": {"count": 1}},
                    "events": {"wal_folded_runs": 2},
                },
            )
            result = compare(trials, policy=policy)["arms"][arm]
            self.assertEqual(
                result["adaptive_idle"],
                {"enabled": arm == "row_packed_idle", "published": 1},
            )
            self.assertEqual(
                "unexpected_adaptive_publication" in result["review"], arm == "row_pack"
            )
            self.assertNotIn("checkpoint_policy_not_exercised", result["review"])
            self.assertNotIn("no_checkpoint_amplification_saving", result["review"])
            self.assertNotIn("no_faster_searchable_convergence", result["review"])

    def test_lifecycle_policy_requires_observed_rows_and_counts_only_admitted_bursts(
        self,
    ):
        self.assertEqual(
            arm_args("row_lifecycle"),
            arm_args("row_inherit") + ["-e", "ANTFLY_EXPERIMENT_ADAPTIVE_ROW_IDLE=1"],
        )
        trials = {a: fixture(a) for a in ("shipping", "row_lifecycle")}
        clean = {
            "segments": 2,
            "overlay_depth": 0,
            "debt_leaves": 0,
            "debt_chunks": 0,
            "debt_runs": 0,
        }
        for _, stats in trials.values():
            for phase in ("replacement_warm", "reopened_warm"):
                for key in ("start", "end"):
                    stats[phase][key]["layout"] = clean.copy()
        for i, (_, m) in enumerate(trials.values()):
            m.update(
                guest_reads_per_row=3 - i,
                reads_per_row_through_validation=4 - i,
                guest_write_bytes_per_row=100 + i,
                write_bytes_per_row_through_validation=100 + i,
            )

        def result():
            return compare(trials, policy="row_lifecycle")["arms"]["row_lifecycle"]

        r, m = trials["row_lifecycle"]
        self.assertIn("no_fragmented_generation_sample", result()["review"])
        for name, (_, stats) in trials.items():
            self.assertIn(f"missing_worker_search_{name}", result()["review"])
            stats["worker_windows"] = {
                "building": {"request_interval": {"completed": 1}}
            }
        self.assertIn("missing_published_repack_search", result()["review"])
        self.assertIn("missing_pre_repack_search", result()["review"])
        self.assertIn("missing_repack_io_or_duration", result()["review"])
        m["worker_windows"]["outside"] = {"before_repack": {"completed": 1}}
        m["worker_windows"]["building"]["published_repack"] = {
            "completed": 1,
            "whole_workers": 1,
            "guest_ns": 100,
            "io": {"rios": 1},
        }
        self.assertNotIn("missing_published_repack_search", result()["review"])
        m["progress"]["peak_layout"] = dict(
            clean, debt_leaves=5, debt_chunks=13, debt_runs=18
        )
        wave = m["replacement_warm"]
        dirty = dict(clean, debt_leaves=5, debt_chunks=13, debt_runs=18)
        wave["start"]["layout"] = dirty
        self.assertIn(
            "layout_transition_row_lifecycle_replacement_warm", result()["review"]
        )
        wave["end"]["layout"] = dirty
        self.assertIn(
            "residual_debt_row_lifecycle_replacement_warm", result()["review"]
        )
        wave["start"]["layout"] = wave["end"]["layout"] = clean
        control = trials["shipping"][1]["reopened_warm"]["end"]
        del control["layout"]
        self.assertIn("missing_layout_shipping_reopened_warm", result()["review"])
        control["layout"] = clean
        self.assertIn("checkpoint_policy_not_exercised", result()["review"])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            key = "generation=12 sequence=40 kind=delta attempt=1_2"
            start = f"dense posting checkpoint build started {key} wal_prefix_bytes=100 trigger=row_burst chain_deltas=3\n"
            written = f"dense posting checkpoint published {key} bytes=100 wal_prefix_bytes=100 row_manifests=19 row_debts=3\n"
            folded = "dense posting WAL omitted superseded rows sequence=12 payload_bytes=3456 folded_runs=2\n"
            worker = f"dense checkpoint worker {key} build_wall_ns=100 success=true\n"
            handoff = f"dense checkpoint handoff {key} written_bytes=100 completed_wait_ns=10\n"
            for suffix, expected in (
                (worker, 0),
                (worker + handoff, 1),
                (worker + handoff + handoff, 0),
                (worker + handoff + written, 0),
                (worker + handoff.replace("1_2", "1_3"), 0),
                (worker + handoff.replace("written_bytes=100", "written_bytes=99"), 0),
            ):
                path.write_text(start + written + folded + suffix)
                m["checkpoint_work"] = checkpoint_work(path)
                self.assertEqual(
                    result()["review"],
                    [] if expected else ["checkpoint_policy_not_exercised"],
                )
                self.assertEqual(
                    result()["lifecycle_publications"],
                    {
                        "peak_row_manifests": 19,
                        "peak_row_debts": 3,
                        "folded_runs": 2,
                        "adaptive_publications": expected,
                        "matched_publications": expected,
                    },
                )
            path.write_text(start + folded + worker)
            m["checkpoint_work"] = checkpoint_work(path)
            self.assertIn("checkpoint_policy_not_exercised", result()["review"])
        del r["_ranking_proof"]
        m["guest_write_bytes_per_row"] = 105
        m["guest_reads_per_row"] = 3
        flags = result()["review"]
        self.assertIn("missing_ordered_comparison", flags)
        self.assertIn("write_amplification_guest_write_bytes_per_row", flags)
        self.assertIn("no_saving_guest_reads_per_row_vs_shipping", flags)

    def test_row_reservation_needs_both_lifecycle_and_directory_evidence(self):
        self.assertEqual(
            arm_args("row_reserved"),
            arm_args("row_lifecycle")
            + ["-e", "ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES=1"],
        )
        trials = {
            arm: fixture(arm) for arm in ("shipping", "row_lifecycle", "row_reserved")
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for i, (_, stats) in enumerate(trials.values()):
                path.write_text(
                    "dense checkpoint worker kind=delta success=true reader_latest_rows=10 reader_prior_rows=0 "
                    f"reader_blocks_ns={200 - i * 10} reader_latest_ns={100 - i * 10} reader_hint_bytes=0\n"
                    f"dense posting checkpoint published kind=delta edge_hint_bytes=8192 scan_edge_bytes={2048 * i}\n"
                )
                stats.update(
                    checkpoint_work=checkpoint_work(path),
                    guest_reads_per_row=4 - i,
                    reads_per_row_through_validation=4 - i,
                )
            report = compare(trials, policy="row_reserved")["arms"]["row_reserved"]
            self.assertEqual(report["scan_edge_share"], [0.25, 0.5])
            self.assertIn("checkpoint_policy_not_exercised", report["review"])
            self.assertIn("missing_pre_repack_search", report["review"])
            self.assertNotIn("no_scan_edge_priority_gain", report["review"])
            trials["row_reserved"][1]["checkpoint_work"] = trials["row_lifecycle"][1][
                "checkpoint_work"
            ]
            self.assertIn(
                "no_scan_edge_priority_gain",
                compare(trials, policy="row_reserved")["arms"]["row_reserved"][
                    "review"
                ],
            )

    def test_directory_pairing_requires_measured_padding(self):
        self.assertEqual(
            arm_args("row_paired"),
            arm_args("row_reserved") + ["-e", "ANTFLY_EXPERIMENT_PAIR_SCAN_EDGES=1"],
        )
        trials = {
            arm: fixture(arm) for arm in ("shipping", "row_reserved", "row_paired")
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for padding in (0, 128):
                for i, (_, stats) in enumerate(trials.values()):
                    path.write_text(
                        "dense checkpoint worker kind=delta success=true reader_latest_rows=10 reader_prior_rows=0 "
                        f"reader_blocks_ns={200 - i * 10} reader_latest_ns={100 - i * 10} reader_hint_bytes=0\n"
                        f"dense posting checkpoint published kind=delta edge_hint_bytes=8192 scan_edge_bytes=8192 scan_padding_bytes={padding if i == 2 else 0}\n"
                    )
                    stats.update(
                        checkpoint_work=checkpoint_work(path),
                        guest_reads_per_row=4 - i,
                        reads_per_row_through_validation=4 - i,
                    )
                flags = compare(trials, policy="row_paired")["arms"]["row_paired"][
                    "review"
                ]
                self.assertEqual(
                    "missing_or_unmatched_directory_padding" in flags, padding == 0
                )
                self.assertNotIn("no_scan_edge_priority_gain", flags)
            trials["row_reserved"][1]["guest_write_bytes_per_row"] = 100
            trials["row_paired"][1]["guest_write_bytes_per_row"] = 105
            self.assertIn(
                "write_amplification_guest_write_bytes_per_row_vs_row_reserved",
                compare(trials, policy="row_paired")["arms"]["row_paired"]["review"],
            )

    def test_append_snapshot_requires_observed_lag_and_concurrent_writes(self):
        arms = comparison_arms(False, "append_snapshot")
        self.assertEqual(arms, ("shipping", "append_snapshot"))
        trials = {a: fixture(a) for a in arms}
        for receipt, stats in trials.values():
            receipt["async_witness"] = True
            stats["source_progress"]["driver_timing"] = {
                "vector_probe_writes": {"writes_overlapping": 2}
            }

        def issues():
            return compare(trials, policy="append_snapshot")["arms"]["append_snapshot"][
                "review"
            ]

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            path.write_text(
                "dense append snapshot lag=0 at_ns=300\ndense append snapshot lag=5 at_ns=600\n"
            )
            _, m = trials["append_snapshot"]
            m["checkpoint_work"] = checkpoint_work(path)
            m["worker_windows"] = {"saturation": {"ingest_guest_ns": [200, 400]}}
            self.assertIn("checkpoint_policy_not_exercised", issues())
            path.write_text("dense append snapshot lag=5 at_ns=300\n")
            m["checkpoint_work"] = checkpoint_work(path)
            self.assertEqual([], issues())
            trials["shipping"][1]["checkpoint_work"] = m["checkpoint_work"]
            self.assertIn("contaminated_append_snapshot_control", issues())
            trials["shipping"][1]["source_progress"]["driver_timing"] = {}
            self.assertIn("missing_probe_overlap_shipping", issues())

    def test_query_scope_requires_suppressed_helpers_inside_ingestion(self):
        arms = comparison_arms(False, "query_scope")
        self.assertEqual(arms, ("shipping", "storage_io", "query_scope"))
        trials = {a: fixture(a) for a in arms}
        ctrl, stats = trials["storage_io"]
        ctrl.update(
            baseline={"monotonic_ns": 100}, before_restart={"monotonic_ns": 600}
        )
        stats["checkpoint_work"] = {"replay_pressure_ns": [200]}
        r, m = trials["query_scope"]

        def issues():
            return compare(trials, policy="query_scope")["arms"]["query_scope"][
                "review"
            ]

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            path.write_text(
                "dense replay helpers query_gap_limit=1 available=3 at_ns=500\n"
                "dense replay helpers query_gap_limit=1 available=1 at_ns=320\n"
            )
            m["checkpoint_work"] = checkpoint_work(path)
            m["worker_windows"] = {"saturation": {"ingest_guest_ns": [200, 400]}}
            self.assertIn("checkpoint_policy_not_exercised", issues())
            path.write_text(
                "dense replay helpers query_gap_limit=1 available=2 at_ns=350\n"
            )
            m["checkpoint_work"] = checkpoint_work(path)
            self.assertEqual([], issues())
            all_trials = dict(trials, paced_replay=fixture("paced_replay"))
            paced = all_trials["paced_replay"][1]
            paced["worker_windows"] = m["worker_windows"]

            def paced_issues():
                return compare(all_trials, policy="paced_replay")["arms"][
                    "paced_replay"
                ]["review"]

            path.write_text("dense replay paced delay_ms=8 at_ns=420\n")
            paced["checkpoint_work"] = checkpoint_work(path)
            self.assertIn("checkpoint_policy_not_exercised", paced_issues())
            path.write_text("dense replay paced delay_ms=8 at_ns=240\n")
            paced["checkpoint_work"] = checkpoint_work(path)
            self.assertEqual([], paced_issues())
            m["checkpoint_work"]["replay_paced_ns"] = [310]
            self.assertIn("unexpected_replay_paced_query_scope", paced_issues())
            stats["checkpoint_work"]["query_gap_ns"] = [301]
            self.assertIn("unexpected_query_gap_storage_io", issues())
            ctrl["_ranking_proof"]["before"].reverse()
            self.assertIn("ordered_change_vs_storage_io", issues())

    def test_replay_helpers_require_foreground_overlap_before_validation(self):
        trials = {arm: fixture(arm) for arm in ("shipping", "storage_io")}
        self.assertEqual(
            arm_args("storage_io"), ["-e", "ANTFLY_EXPERIMENT_STORAGE_IO=1"]
        )
        r, m = trials["storage_io"]
        r.update(baseline={"monotonic_ns": 100}, before_restart={"monotonic_ns": 300})

        def issues():
            return compare(trials, policy="storage_io")["arms"]["storage_io"]["review"]

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            path.write_text(
                "dense replay helpers foreground_limit=1 at_ns=50\n"
                "dense replay helpers foreground_limit=1 at_ns=450\n"
                "dense replay helpers foreground_limit=1 at_ns=210x\n"
            )
            m["checkpoint_work"] = checkpoint_work(path)
            self.assertIn("checkpoint_policy_not_exercised", issues())
            path.write_text("dense replay helpers foreground_limit=1 at_ns=210\n")
            m["checkpoint_work"] = checkpoint_work(path)
            self.assertEqual([], issues())
            trials["shipping"][1]["checkpoint_work"] = checkpoint_work(path)
            self.assertIn("unexpected_replay_pressure_control", issues())

    def test_quiet_drain_only_skips_intermediate_replacement_checks(self):
        from vdb_compare import replay_witness_counts

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "progress.jsonl"
            rec = dict(
                table="replacement",
                phase="drain",
                drain_ready=False,
                witness_suppressed=True,
            )
            last = dict(
                table="replacement",
                phase="drain",
                drain_ready=True,
                witness_scheduled=True,
            )

            def read(quiet):
                path.write_text(json.dumps(rec) + "\n" + json.dumps(last) + "\n")
                return replay_witness_counts(path, quiet)

            self.assertEqual(read(True)["suppressed"], 1)
            with self.assertRaisesRegex(ValueError, "unexpected suppressed"):
                read(False)
            rec.update(witness_suppressed=False, witness_scheduled=True)
            self.assertEqual(read(False)["intermediate"], 1)
            with self.assertRaisesRegex(ValueError, "intermediate witness"):
                read(True)
            last.update(witness_scheduled=False)
            with self.assertRaisesRegex(ValueError, "missing final"):
                read(False)

    def test_short_replay_requires_same_work_and_reports_order_changes(self):
        from vdb_compare import replay_probe_comparison, MATCHED_LIMITS

        cap = dict(device="253:16", path="/dev/vdb", riops=300, **MATCHED_LIMITS)
        trials = [fixture(arm) for arm in ("shipping", "checkpoint_plan")]
        for r, m in trials:
            r.update(
                replay_probe=True,
                diagnostic_only=True,
                probe_queries=32,
                complete=False,
                async_witness=True,
                initial_rows=1_000_000,
                rows=1_016_384,
                seed_sha256="seed",
                flags=arm_args(r["arm"]),
                ordered_sha256="same",
                profile_scans=False,
                read_cap=dict.fromkeys(("initial", "pre_restart", "reopened"), cap),
            )
            m.update(
                serving_phases=dict(
                    ingestion=dict(skips=0, arrivals=4), drain=dict(skips=0, arrivals=0)
                ),
                checkpoints={"written_bytes": 120},
                checkpoint_work={},
                load_drain_window={"checkpoint_overlap": {"build_ns": 1}},
            )
            m["source_progress"].update(
                final_rows=r["rows"],
                final_text_count=r["rows"],
                final_probe_row=r["rows"],
            )

        def run():
            return replay_probe_comparison(trials, "253:16")

        self.assertTrue(run()["diagnostic_only"])
        self.assertEqual(run()["review"], [])
        from copy import deepcopy
        from vdb_compare import replay_probe_series

        pair = deepcopy(trials)
        pair[1][0].update(arm="coalesce_reopen", flags=arm_args("coalesce_reopen"))
        self.assertIn(
            "unmatched_recovered_prefix",
            replay_probe_comparison(pair, "253:16")["review"],
        )
        pair[1][0].update(arm="append_snapshot", flags=arm_args("append_snapshot"))
        review = replay_probe_comparison(pair, "253:16")["review"]
        self.assertIn("no_append_snapshot_during_ingestion", review)
        self.assertIn("missing_probe_overlap_shipping", review)
        for _, stats in pair:
            stats["source_progress"]["driver_timing"] = {
                "vector_probe_writes": {"writes_overlapping": 1}
            }
        pair[1][1]["worker_windows"] = {"saturation": {"ingest_guest_ns": [100, 300]}}
        pair[1][1]["checkpoint_work"]["append_snapshot_ns"] = [200]
        self.assertEqual(replay_probe_comparison(pair, "253:16")["review"], [])

        series = []
        for arm, effect in zip(
            comparison_arms(False, "paced_replay"),
            (None, "replay_pressure", "query_gap", "replay_paced"),
            strict=True,
        ):
            r1, m1 = deepcopy(trials[0])
            r1.update(
                arm=arm,
                flags=arm_args(arm),
                baseline={"monotonic_ns": 1},
                before_restart={"monotonic_ns": 500},
            )
            m1["worker_windows"] = {"saturation": {"ingest_guest_ns": [100, 300]}}
            if effect:
                m1["checkpoint_work"][effect + "_ns"] = [200]
            series.append((r1, m1))
        records = []
        for i, label in enumerate(comparison_arms(False, "record_shared_prefix")):
            rr, mm = deepcopy(series[0])
            rr.update(arm=label, flags=arm_args(label))
            if i:
                pubs = 2 if i == 1 else 1
                mm["checkpoint_work"]["events"] = dict(
                    record_calls=pubs,
                    record_records=2,
                    record_items=256,
                    record_background_publications=pubs,
                    record_background_callbacks=2,
                    record_background_items=256,
                    record_background_shared=2 - pubs,
                    sliced_calls=2 - pubs,
                    capture_prefix_reports=int(i == 3),
                )
            records.append((rr, mm))

        def assess():
            return replay_probe_series(records, "253:16")

        self.assertEqual(assess()["review"], [])
        records[2][0]["_ranking_proof"]["before"].reverse()
        self.assertTrue(assess()["negative_control_changed"])
        self.assertEqual(assess()["record_contrast"]["review"], [])
        records[3][0]["_ranking_proof"]["before"].reverse()
        self.assertIn("replacement_order_vs_record_replay", assess()["review"])
        events = records[3][1]["checkpoint_work"]["events"]
        events["record_background_items"] = 128
        self.assertIn("unmatched_persisted_record_work", assess()["review"])
        events["capture_prefix_reports"] = 0
        self.assertIn(
            "record_shared_prefix_unproven_prefix_contrast", assess()["review"]
        )
        events["record_background_shared"] = 0
        self.assertIn(
            "record_shared_prefix_unproven_sharing_contrast", assess()["review"]
        )
        records[0][1]["checkpoint_work"]["events"] = {"record_calls": 1}
        self.assertIn("contaminated_record_control", assess()["review"])
        report = replay_probe_series(series, "253:16")
        self.assertTrue(report["diagnostic_only"])
        self.assertEqual(report["review"], [])
        m1["checkpoint_work"]["replay_paced_ns"] = [301]
        series[1][1]["checkpoint_work"]["query_gap_ns"] = [222]
        r1["_ranking_proof"]["after"].reverse()
        report = replay_probe_series(series, "253:16")
        self.assertIn("paced_replay_no_ingestion_replay_paced", report["review"])
        self.assertIn("storage_io_unexpected_query_gap", report["review"])
        self.assertEqual(report["changed_vs_previous"]["paced_replay"]["after"], 2)
        with self.assertRaisesRegex(ValueError, "in order"):
            replay_probe_series(series[::-1], "253:16")
        r1["binary_sha256"] = "stale"
        with self.assertRaisesRegex(ValueError, "binary_sha256"):
            replay_probe_series(series, "253:16")
        r["quiet_drain"] = True
        with self.assertRaisesRegex(ValueError, "same policy"):
            run()
        r.update(arm="shipping", flags=[])
        for _, side in trials:
            side["drain_probes"] = {}
        self.assertIn("no_drain_probe_contrast", run()["review"])
        trials[0][1]["drain_probes"]["intermediate"] = 2
        m["drain_probes"]["suppressed"] = 2
        self.assertEqual(run()["review"], [])
        self.assertIn("shipping_quiet_drain", run()["arms"])
        m["serving_phases"]["drain"].update(arrivals=4, skips=1)
        rates = run()["phase_skip_rates"]
        self.assertEqual(rates["shipping"], {"ingestion": 0, "drain": None})
        self.assertEqual(rates["shipping_quiet_drain"]["drain"], 0.25)
        r.update(
            arm="checkpoint_plan", flags=arm_args("checkpoint_plan"), quiet_drain=False
        )
        m["load_drain_window"]["checkpoint_overlap"] = {"build_ns": 0}
        self.assertIn("checkpoint_plan_checkpoint_overlap_unproven", run()["review"])
        m["checkpoints"]["written_bytes"] = 0
        self.assertIn("checkpoint_plan_no_checkpoint", run()["review"])
        r["_ranking_proof"]["after"][0] = "changed"
        self.assertIn("changed_replacement_rankings", run()["review"])
        m["skips"] = 2
        self.assertIn("checkpoint_plan_serving", run()["review"])
        r["seed_sha256"] = "wrong"
        with self.assertRaisesRegex(ValueError, "unmatched replay"):
            run()

    def test_checkpoint_policy_isolation(self):
        from vdb_scale import parse_args

        for arm in CHECKPOINT_ARMS:
            args = parse_args(
                [
                    "--dataset",
                    "in",
                    "--output",
                    "out",
                    "--binary",
                    "server",
                    "--arm",
                    arm,
                ]
            )
            self.assertEqual(args.arm, arm)
        inputs = {name: fixture(name) for name in CHECKPOINT_ARMS}
        with self.assertRaisesRegex(ValueError, "unmatched comparison arms"):
            compare(inputs)
        result = compare(inputs, checkpoint_policies=True)
        self.assertEqual(set(result["arms"]), set(CHECKPOINT_ARMS))
        self.assertIn(
            "checkpoint_policy_not_exercised", result["arms"]["headroom"]["review"]
        )
        inputs["headroom"][1]["checkpoint_work"] = {
            "events": {"headroom_blocked_builds": 1, "headroom_rejected": 1}
        }
        result = compare(inputs, checkpoint_policies=True)
        self.assertIn(
            "checkpoint_policy_not_exercised", result["arms"]["headroom"]["review"]
        )
        inputs["headroom"][1]["checkpoint_work"]["events"].update(
            headroom_blocked_builds=2, headroom_predictive=1
        )
        result = compare(inputs, checkpoint_policies=True)
        self.assertNotIn(
            "checkpoint_policy_not_exercised", result["arms"]["headroom"]["review"]
        )
        self.assertEqual(arm_args("shipping"), [])
        self.assertEqual(
            arm_args("headroom"), ["-e", "ANTFLY_EXPERIMENT_REPLAY_HEADROOM=1"]
        )
        self.assertEqual(
            arm_args("broad"),
            [
                "-e",
                "ANTFLY_EXPERIMENT_BROAD_POSTING_REWRITE=1",
                "-e",
                "ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=0",
            ],
        )
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "dense posting checkpoint build started broad_rewrite=true\n"
                "dense posting checkpoint build started broad_rewrite=false\n"
                "dense checkpoint replay headroom sequence=40\n"
                "dense checkpoint replay headroom sequence=45 rejected=true completed=false\n"
                "dense checkpoint replay headroom sequence=55 rejected=false completed=true\n"
                "dense posting WAL publication failed before applied watermark err=PostingWalTooLarge\n"
                "dense posting WAL publication failed before applied watermark err=Other\n"
                "worker err=PostingWalTooLarge\n"
            )
            self.assertEqual(
                checkpoint_work(log)["events"],
                {
                    "broad_rewrite_started": 1,
                    "headroom_blocked_builds": 3,
                    "headroom_rejected": 1,
                    "headroom_predictive": 1,
                    "headroom_completed": 1,
                    "wal_capacity_rejection": 1,
                },
            )

    def test_terminal_publish_failure_is_distinct_from_retried_capacity(self):
        from vdb_compare import serving_progress_review

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            path.write_text(
                "error: dense posting WAL publication failed before applied watermark index=private sequence=8411 err=PostingWalTooLarge\n"
                "warn: derived worker retrying recoverable failure worker=private error=PostingWalTooLarge failures=1\n"
            )
            r, m = fixture("shipping")
            m["checkpoint_work"] = checkpoint_work(path)
            self.assertEqual(serving_progress_review(r, m), [])
            with path.open("a") as out:
                out.write(
                    "error: derived worker failed worker=private stage=publish_catch_up_exhausted: PostingWalTooLarge\n"
                    * 2
                )
                out.write(
                    "error: derived worker failed worker=other stage=begin_catch_up_session_exhausted: PostingRowBackpressure\n"
                )
            m["checkpoint_work"] = checkpoint_work(path)
            self.assertEqual(m["checkpoint_work"]["wal_rejections"]["total"], 1)
            self.assertEqual(
                m["checkpoint_work"]["derived_worker_failures"],
                {
                    "publish_catch_up_exhausted.PostingWalTooLarge": 2,
                    "begin_catch_up_session_exhausted.PostingRowBackpressure": 1,
                },
            )
            self.assertEqual(serving_progress_review(r, m), ["derived_worker_failure"])

    def test_repeated_capacity_rejections_are_scoped_to_index_sequence(self):
        prefix = "dense posting WAL publication failed before applied watermark "
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "".join(
                    prefix + ident + " err=PostingWalTooLarge\n"
                    for ident in (
                        "index=a sequence=8411",
                        "index=b sequence=8411",
                        "index=a sequence=8411",
                        "index=a sequence=8412",
                        "index=a sequence=8411",
                        "",
                    )
                )
            )
            self.assertEqual(
                checkpoint_work(log)["wal_rejections"],
                dict(
                    total=6,
                    unattributed=1,
                    distinct_index_sequences=3,
                    repeated=2,
                    most_at_one_index_sequence=3,
                ),
            )

    def test_layouts_isolates_native_rows_and_measures_net_checkpoint_bytes(self):
        self.assertEqual(
            arm_args("rows"),
            [
                "-e",
                "ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1",
                "-e",
                "ANTFLY_EXPERIMENT_TRIM_ROW_DELTA=1",
            ],
        )
        inputs = {arm: fixture(arm) for arm in ("shipping", "broad", "rows")}
        metrics = inputs["rows"][1]
        inputs["shipping"][1]["guest_write_bytes_per_row"] = 200
        metrics["guest_write_bytes_per_row"] = 180
        metrics["checkpoint_bytes_per_row"] = (
            1.25 * inputs["shipping"][1]["checkpoint_bytes_per_row"]
        )
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            for kind, manifests in (
                ("full", "5"),
                ("delta", "null"),
                ("delta", "0"),
                ("delta", "5"),
            ):
                log.write_text(
                    f"dense posting checkpoint published kind={kind} trimmed_row_bytes=0 row_manifests={manifests} row_debts=2\n"
                )
                metrics["checkpoint_work"] = checkpoint_work(log)
                report = compare(inputs, policy="layouts")["arms"]["rows"]
                self.assertEqual(
                    "checkpoint_policy_not_exercised" in report["review"],
                    kind == "full" or manifests != "5",
                )
                self.assertAlmostEqual(
                    report["percent_vs_shipping"]["checkpoint_bytes_per_row"], 25
                )
                self.assertAlmostEqual(
                    report["percent_vs_shipping"]["guest_write_bytes_per_row"], -10
                )

    def test_reopened_search_uses_fresh_cgroup_and_excludes_audit(self):
        def devices(n):
            return {"1:0": dict(rios=n, wios=n, rbytes=n * 4096, wbytes=n * 8192)}

        def sample(n):
            return dict(devices=devices(n), peak=512, disk_free=1024)

        restart = dict(device_sample_s=5, through_query_devices=devices(3))
        r = dict(
            baseline=sample(10),
            before_restart=sample(20),
            after_validation=sample(30),
            validation_s=7,
            document_s=1,
            recovered_ready_s=3,
            recovered_query_s=4,
            restart_observations=restart,
            recovery_audit={"io": devices(1000)},
        )

        def metrics():
            return validation_metrics(r, "1:0", 2)

        self.assertNotIn("search_io", metrics())
        restart.update(search_sample_s=10, after_repeat_s=9)
        with self.assertRaisesRegex(ValueError, "search counters"):
            metrics()
        restart.update(through_search_devices=devices(8))
        m = metrics()
        self.assertEqual(m["search_io"]["observed_total"], devices(28)["1:0"])
        self.assertEqual(m["search_io"]["reopened_after_witness"], devices(5)["1:0"])
        self.assertEqual(m["observed_search_reads_per_row"], 14)
        restart["through_search_devices"] = devices(2)
        with self.assertRaisesRegex(ValueError, "search counters"):
            metrics()
        restart.update(through_search_devices=devices(8), search_sample_s=8)
        with self.assertRaisesRegex(ValueError, "search interval"):
            metrics()

    def test_charge_post_convergence_io_before_cgroup_restart(self):
        def sample(written):
            return {
                "devices": {"1:0": {"wbytes": written}},
                "peak": 512,
                "disk_free": 1000 - written,
            }

        self.assertEqual(validation_metrics({}, "1:0", 2), {})
        receipt = {
            "baseline": sample(100),
            "before_restart": sample(300),
            "after_validation": sample(400),
            "validation_s": 7,
            "document_s": 1,
            "recovered_ready_s": 3,
            "recovered_query_s": 4,
        }
        m = validation_metrics(receipt, "1:0", 2)
        self.assertEqual(m["validation_io"]["wbytes"], 100)
        self.assertEqual(m["write_bytes_per_row_through_validation"], 150)
        with self.assertRaises(ValueError):
            validation_metrics(dict(receipt, recovered_query_s=2), "1:0", 2)
        with self.assertRaises(ValueError):
            validation_metrics(dict(receipt, after_validation=sample(50)), "1:0", 2)
        del receipt["validation_s"]
        with self.assertRaises(ValueError):
            validation_metrics(receipt, "1:0", 2)

    def test_repack_regression_can_hide_behind_faster_parent(self):
        trials = {arm: fixture(arm) for arm in ("shipping", "row_wal", "row_repack")}
        trials["row_wal"][1].update(rows_per_s=120, checkpoint_bytes_per_row=80)
        trials["row_repack"][1].update(rows_per_s=110, checkpoint_bytes_per_row=60)
        report = compare(trials, policy="row_repack")["arms"]["row_repack"]
        self.assertAlmostEqual(report["percent_vs_shipping"]["rows_per_s"], 10)
        self.assertAlmostEqual(report["percent_vs_row_wal"]["rows_per_s"], -100 / 12)
        self.assertEqual(report["percent_vs_row_wal"]["checkpoint_bytes_per_row"], -25)
        self.assertIn("rows_per_s", report["review_vs_row_wal"])
        self.assertIn("review_vs_row_wal", report["review"])

    def test_repack_policy_requires_published_deferral(self):
        self.assertEqual(
            arm_args("row_repack"),
            arm_args("row_wal") + ["-e", "ANTFLY_EXPERIMENT_INGEST_ROW_REPACK=1"],
        )
        trials = {arm: fixture(arm) for arm in ("shipping", "row_wal", "row_repack")}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for kind, flag in (("full", 1), ("delta", 0), ("delta", 1)):
                path.write_text(
                    f"dense posting checkpoint published kind={kind} row_manifests=8 "
                    f"deferred_append_repack={flag} repacked_leaves=2\n"
                )
                trials["row_repack"][1]["checkpoint_work"] = checkpoint_work(path)
                arm = compare(trials, policy="row_repack")["arms"]["row_repack"]
                self.assertEqual(
                    "no_append_repack_deferred" in arm["review"],
                    (kind, flag) != ("delta", 1),
                )

    def test_row_tail_requires_published_retention_and_net_savings(self):
        self.assertEqual(
            arm_args("row_tail"),
            arm_args("rows") + ["-e", "ANTFLY_EXPERIMENT_REPACK_APPEND_TAIL=1"],
        )
        trials = {a: fixture(a) for a in ("shipping", "rows", "row_tail")}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for i, (arm, (r, m)) in enumerate(trials.items()):
                r["_ranking_proof"] = {"before": [1, 2], "after": [1, 2]}
                path.write_text(
                    f"dense posting checkpoint published kind=delta bytes=400 row_manifests=3 repacked_leaves=2 retained_row_base_bytes={100 if arm == 'row_tail' else 0}"
                )
                m.update(
                    checkpoint_work=checkpoint_work(path),
                    checkpoint_bytes_per_row=100 - i,
                    guest_write_bytes_per_row=100 - i,
                    write_bytes_per_row_through_validation=100 - i,
                )

        def issues():
            return compare(trials, policy="row_tail")["arms"]["row_tail"]["review"]

        self.assertEqual([], issues())
        trials["rows"][0]["_ranking_proof"]["after"].reverse()
        self.assertIn("replacement_order_vs_rows", issues())
        trials["row_tail"][1]["write_bytes_per_row_through_validation"] = 99
        self.assertIn(
            "no_saving_write_bytes_per_row_through_validation_vs_rows", issues()
        )
        key = "published.delta.retained_row_base_bytes"
        trials["rows"][1]["checkpoint_work"]["work"][key] = {"total": 30}
        self.assertIn("contaminated_row_tail_rows", issues())
        del trials["row_tail"][1]["checkpoint_work"]["work"][key]
        self.assertIn("checkpoint_policy_not_exercised", issues())

    def test_batched_rows_need_wide_publication_and_ordered_results(self):
        self.assertEqual(
            arm_args("row_batch"),
            arm_args("row_repack")
            + [
                "-e",
                "ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1",
                "-e",
                "ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1",
                "-e",
                "ANTFLY_EXPERIMENT_DELTA_METADATA_RANGES=1",
            ],
        )
        trials = {a: fixture(a) for a in ("shipping", "row_repack", "row_batch")}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for kind, leaves in (("full", 90), ("delta", 64), ("delta", 65)):
                path.write_text(
                    f"dense posting checkpoint published kind={kind} row_manifests=95 "
                    f"deferred_append_repack=1 repacked_leaves={leaves}\n"
                )
                trials["row_batch"][1]["checkpoint_work"] = checkpoint_work(path)
                arm = compare(trials, policy="row_batch")["arms"]["row_batch"]
                self.assertIn("percent_vs_row_repack", arm)
                self.assertNotIn("missing_ordered_comparison", arm["review"])
                self.assertEqual(
                    "no_wide_repack_published" in arm["review"],
                    (kind, leaves) != ("delta", 65),
                )

        del trials["row_batch"][0]["_ranking_proof"]
        arm = compare(trials, policy="row_batch")["arms"]["row_batch"]
        self.assertIn("missing_ordered_comparison", arm["review"])

    def test_capture_packing_needs_committed_folds_and_lower_physical_writes(self):
        self.assertEqual(
            arm_args("row_pack"),
            arm_args("row_batch") + ["-e", "ANTFLY_EXPERIMENT_PACK_ROW_WAL=1"],
        )
        trials = {a: fixture(a) for a in ("shipping", "row_batch", "row_pack")}
        for _, metrics in trials.values():
            metrics["guest_write_bytes_per_row"] = 900
            metrics["write_bytes_per_row_through_validation"] = 1200
        candidate = trials["row_pack"][1]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for folded in (0, 45):
                path.write_text(
                    "dense posting WAL omitted superseded rows sequence=12 "
                    f"payload_bytes=3456 folded_runs={folded}\n"
                )
                candidate["checkpoint_work"] = checkpoint_work(path)
                report = compare(trials, policy="row_pack")["arms"]["row_pack"]
                self.assertIn("percent_vs_row_batch", report)
                self.assertEqual(
                    "checkpoint_policy_not_exercised" in report["review"], folded == 0
                )
                self.assertIn("no_write_saving_vs_shipping", report["review"])
                self.assertIn("no_write_saving_vs_row_batch", report["review"])
        candidate["guest_write_bytes_per_row"] = 800
        report = compare(trials, policy="row_pack")["arms"]["row_pack"]
        self.assertIn("no_write_saving_vs_shipping", report["review"])
        candidate["write_bytes_per_row_through_validation"] = 1050
        trials["row_batch"][0]["_ranking_proof"]["after"].reverse()
        report = compare(trials, policy="row_pack")["arms"]["row_pack"]
        self.assertIn("replacement_order_vs_row_batch", report["review"])
        self.assertNotIn("no_write_saving_vs_shipping", report["review"])
        self.assertNotIn("no_write_saving_vs_row_batch", report["review"])
        del trials["row_batch"][0]["_ranking_proof"]
        report = compare(trials, policy="row_pack")["arms"]["row_pack"]
        self.assertIn("missing_ordered_comparison", report["review"])

    def test_row_wal_policy_requires_a_real_saving(self):
        self.assertEqual(
            arm_args("row_wal"),
            arm_args("rows") + ["-e", "ANTFLY_EXPERIMENT_TRIM_ROW_WAL=1"],
        )
        trials = {arm: fixture(arm) for arm in ("shipping", "rows", "row_wal")}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for text in ("0", "11", "12bad"):
                path.write_text(
                    "dense posting checkpoint published kind=delta row_manifests=1\n"
                    f"dense posting WAL omitted superseded rows sequence=2 payload_bytes={text}\n"
                )
                trials["row_wal"][1]["checkpoint_work"] = checkpoint_work(path)
                review = compare(trials, policy="row_wal")["arms"]["row_wal"]["review"]
                self.assertEqual("no_wal_rows_pruned" in review, text != "11")

    def test_threshold_costs_only_credit_confirmed_delta_publications(self):
        from vdb_compare import delta_threshold_coverage

        def attempt(keys, eligible="false"):
            return {
                "start": [
                    {
                        "trigger": "wal",
                        "changed_scan_keys": str(keys),
                        "node_count": "12",
                        "wal_prefix_bytes": str(128 * 2**20),
                        "broad_rewrite": "false",
                        "broad_eligible": eligible,
                    }
                ],
                "worker": [{"success": "true", "build_wall_ns": "50"}],
                "published": [{"wal_prefix_bytes": str(128 * 2**20), "bytes": "320"}],
                "handoff": [{"written_bytes": "320"}],
            }

        trials = [
            attempt(7),
            attempt(8),
            attempt(9, "true"),
            attempt(10),
            attempt(8, "true"),
            attempt(8),
            attempt(8),
            attempt(8),
            attempt(8),
        ]
        trials[5]["published"][0]["bytes"] = "300"
        trials[6]["worker"] *= 2
        trials[7]["start"][0]["trigger"] = "explicit"
        trials[8]["start"][0]["wal_prefix_bytes"] = trials[8]["published"][0][
            "wal_prefix_bytes"
        ] = "1"
        report = delta_threshold_coverage(
            {(3, i, "delta", str(i + 1)): x for i, x in enumerate(trials)}
        )
        self.assertEqual(
            set(report),
            {"eligible", "other_exclusion", "below_two_thirds", "two_thirds_to_75"},
        )
        for row in report.values():
            self.assertEqual(
                row,
                {
                    "count": 1,
                    "build_ns": 50,
                    "written_bytes": 320,
                    "prefix_bytes": 128 * 2**20,
                },
            )

    def test_broad_burst_needs_growing_flat_publication_and_less_total_work(self):
        arm = "coalesce_broad"
        arms = comparison_arms(False, arm)
        self.assertEqual(arms, ("shipping", "broad", arm))
        self.assertEqual(
            arm_args(arm),
            [*arm_args("broad"), "-e", "ANTFLY_EXPERIMENT_COALESCE_BROAD=1"],
        )
        trials = {k: fixture(k) for k in arms}

        def issues():
            return compare(trials, policy=arm)["arms"][arm]["review"]

        prior, stats = trials["broad"][1], trials[arm][1]
        prior.update(
            checkpoints={"count": 14},
            checkpoint_work={"broad_eligible_layouts": {"full": {"count": 11}}},
            write_bytes_per_row_through_validation=600,
        )
        stats.update(
            rows_per_s_through_catchup=105,
            checkpoint_bytes_per_row=400,
            write_bytes_per_row_through_validation=500,
            checkpoints={"count": 12},
        )
        key = "generation=45 sequence=8600 kind=full attempt=20_1"
        lines = (
            f"dense posting checkpoint resumed {key} deferred_prefix=150000000 deferred_sequence=8500 growth_window_ns=0 held_above_delta=150000000 held_sequence=8500\n"
            f"dense posting checkpoint build started {key} wal_prefix_bytes=202000000 broad_rewrite=true broad_eligible=true trigger=wal node_count=9697 changed_scan_keys=8000 chain_deltas=0\n"
            f"dense checkpoint worker {key} success=true build_wall_ns=123\n"
            f"dense posting checkpoint published {key} bytes=400 wal_prefix_bytes=202000000\n"
            f"dense checkpoint handoff {key} completed_wait_ns=7 written_bytes=400\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for old, new in (
                ("chain_deltas=0", "chain_deltas=1"),
                ("held_sequence=8500", "held_sequence=8600"),
                ("bytes=400 wal", "bytes=401 wal"),
                ("8000", "7200"),
                ("success=true", "success=false"),
            ):
                path.write_text(lines.replace(old, new))
                stats["checkpoint_work"] = checkpoint_work(path)
                self.assertIn("checkpoint_policy_not_exercised", issues())
            path.write_text(lines)
            stats["checkpoint_work"] = checkpoint_work(path)
            self.assertEqual([], issues())
            stats["checkpoints"]["count"] = 14
            self.assertIn("no_fewer_checkpoints_vs_broad", issues())
            prior["checkpoint_work"] = stats["checkpoint_work"]
            self.assertIn("contaminated_broad_burst_control", issues())

    def test_flat_base_requires_matched_published_transition(self):
        trials = {a: fixture(a) for a in ("shipping", "broad", "flat_base")}
        self.assertEqual(
            arm_args("flat_base"),
            [*arm_args("broad"), "-e", "ANTFLY_EXPERIMENT_FLAT_BASE_REWRITE=1"],
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def sample(arm, keys=7237, depth=0, published=400):
                full = arm == "flat_base"
                key = f"generation=45 sequence=8600 kind={'full' if full else 'delta'} attempt=20_1"
                path.write_text(
                    f"dense posting checkpoint build started {key} wal_prefix_bytes=138101567 broad_rewrite={str(full).lower()} broad_eligible=false trigger=wal node_count=9697 changed_scan_keys={keys} chain_deltas={depth} flat_eligible=true\n"
                    f"dense checkpoint worker {key} success=true build_wall_ns=123\n"
                    f"dense posting checkpoint published {key} bytes={published} wal_prefix_bytes=138101567\n"
                    f"dense checkpoint handoff {key} completed_wait_ns=7 written_bytes=400\n"
                )
                trials[arm][1]["checkpoint_work"] = checkpoint_work(path)

            def review():
                return compare(trials, policy="flat_base")["arms"]["flat_base"][
                    "review"
                ]

            sample("flat_base")
            self.assertIn("missing_flat_delta_control", review())
            sample("broad")
            self.assertIn("no_faster_convergence_vs_broad", review())
            self.assertIn("no_checkpoint_amplification_saving", review())
            trials["flat_base"][1].update(
                rows_per_s_through_catchup=105, checkpoint_bytes_per_row=450
            )
            self.assertEqual([], review())
            for kw in (
                dict(depth=1),
                dict(keys=6464),
                dict(keys=7273),
                dict(published=401),
            ):
                sample("flat_base", **kw)
                self.assertIn("checkpoint_policy_not_exercised", review())

    def test_flatten_requires_plan_in_the_published_broad_rewrite(self):
        trials = {a: fixture(a) for a in ("shipping", "broad", "broad_flatten")}
        self.assertEqual(
            arm_args("broad_flatten"),
            [*arm_args("broad"), "-e", "ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN=1"],
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def evidence(arm, hints):
                full = arm != "shipping"
                key = f"generation=3 sequence=9 kind={'full' if full else 'delta'} attempt=20_1"
                path.write_text(
                    f"dense posting checkpoint build started {key} wal_prefix_bytes=134217728 broad_rewrite={str(full).lower()} broad_eligible=true trigger=wal node_count=9 changed_scan_keys=7\n"
                    f"dense checkpoint worker {key} success=true build_wall_ns=123\n"
                    f"dense posting checkpoint published {key} bytes=400 wal_prefix_bytes=134217728 {hints}\n"
                    f"dense checkpoint handoff {key} completed_wait_ns=7 written_bytes=400\n"
                )
                trials[arm][1]["checkpoint_work"] = checkpoint_work(path)

            def issues():
                return compare(trials, policy="broad_flatten")["arms"]["broad_flatten"][
                    "review"
                ]

            for arm, reads in zip(trials, (3, 2, 1), strict=True):
                trials[arm][1].update(
                    guest_reads_per_row=reads, reads_per_row_through_validation=reads
                )
                evidence(arm, "page_plan_calls=0 page_plan_bytes=0")
            self.assertIn("checkpoint_policy_not_exercised", issues())
            evidence("broad_flatten", "page_plan_calls=3 page_plan_bytes=8192")
            self.assertIn("checkpoint_policy_not_exercised", issues())
            self.assertIn("invalid_page_plan", issues())
            evidence("broad_flatten", "page_plan_calls=1 page_plan_bytes=8192")
            self.assertEqual([], issues())
            trials["broad"][1]["checkpoint_work"] = {}
            self.assertIn("missing_broad_full_control", issues())
            evidence("broad", "page_plan_calls=0 page_plan_bytes=0")
            trials["broad_directory"] = fixture("broad_directory")
            trials["broad_directory"][1].update(
                guest_reads_per_row=0.75, reads_per_row_through_validation=0.75
            )

            def directory_review():
                return compare(trials, policy="broad_directory")["arms"][
                    "broad_directory"
                ]["review"]

            topo = "page_plan_calls=1 page_plan_bytes=8192"
            both = topo + " directory_plan_calls=2 directory_plan_bytes=524288"
            evidence("broad_directory", topo)
            self.assertIn("checkpoint_policy_not_exercised", directory_review())
            evidence("broad_directory", both.replace("524288", "528384"))
            self.assertIn("checkpoint_policy_not_exercised", directory_review())
            self.assertIn("invalid_directory_plan", directory_review())
            evidence("broad_directory", both)
            self.assertEqual([], directory_review())
            trials["broad_refill"] = fixture("broad_refill")
            evidence("broad_refill", both)

            def refill_review():
                return compare(trials, policy="broad_refill")["arms"]["broad_refill"][
                    "review"
                ]

            for arm in ("broad_directory", "broad_refill"):
                trials[arm][1].update(
                    guest_read_bytes_per_row=75,
                    read_bytes_per_row_through_validation=78,
                )
            trials["broad_refill"][1].update(
                guest_reads_per_row=0.5, reads_per_row_through_validation=0.5
            )
            self.assertEqual([], refill_review())
            trials["broad_refill"][1]["guest_read_bytes_per_row"] = 110
            self.assertIn("higher_refill_guest_read_bytes_per_row", refill_review())
            del trials["broad_refill"]
            evidence("broad_flatten", both)
            self.assertIn("contaminated_directory_broad_flatten", directory_review())
            evidence("broad_flatten", topo)
            del trials["broad_directory"]
            trials["broad_flatten"][1]["guest_reads_per_row"] = 2
            self.assertIn("no_flatten_saving_guest_reads_per_row", issues())
            evidence("broad", "page_plan_calls=1 page_plan_bytes=8192")
            self.assertIn("contaminated_flatten_broad", issues())
            trials["broad"][0].pop("_ranking_proof")
            self.assertIn("missing_or_different_order_vs_broad", issues())

    def test_logical_wal_requires_broad_published_deferral_and_recovery_savings(self):
        self.assertEqual(
            arm_args("logical_wal"), ["-e", "ANTFLY_EXPERIMENT_LOGICAL_WAL_DELTAS=1"]
        )
        trials = {a: fixture(a) for a in ("shipping", "logical_wal")}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def record(arm, trigger="wal", written=None, staged="true", captured=6):
                treatment = arm == "logical_wal"
                key = "generation=3 sequence=9 kind=delta attempt=20_1"
                extra = "deferred_scan_build=1" if treatment else ""
                rows = written if written is not None else (0 if treatment else 6)
                path.write_text(
                    f"dense posting checkpoint build started {key} wal_prefix_bytes=134217728 broad_rewrite=false broad_eligible=true trigger={trigger} node_count=9 changed_scan_keys=7\n"
                    f"dense checkpoint worker {key} success=true build_wall_ns=123 readers_staged={staged} reader_captured_costs={captured} reader_resolved_costs=1\n"
                    f"dense checkpoint delta scan {key} written_rows={rows} captured_wal_bytes=134217728\n"
                    f"dense posting checkpoint published {key} bytes=400 wal_prefix_bytes=134217728 {extra}\n"
                    f"dense checkpoint handoff {key} completed_wait_ns=7 written_bytes=400\n"
                )
                r, m = trials[arm]
                r["_ranking_proof"] = {"before": [1], "after": [1]}
                cost = 90 if treatment else 100
                m.update(
                    checkpoint_work=checkpoint_work(path),
                    checkpoint_bytes_per_row=cost,
                    guest_write_bytes_per_row=cost,
                    write_bytes_per_row_through_validation=cost,
                    guest_reads_per_row=100,
                    reads_per_row_through_validation=100,
                )

            def issues():
                return compare(trials, policy="logical_wal")["arms"]["logical_wal"][
                    "review"
                ]

            record("shipping")
            record("logical_wal")
            self.assertEqual([], issues())
            trials["logical_wal"][1]["reads_per_row_through_validation"] = 105
            self.assertIn(
                "read_amplification_reads_per_row_through_validation", issues()
            )
            for staged, captured in (("false", 6), ("true", 0), ("true", "null")):
                record("logical_wal", staged=staged, captured=captured)
                self.assertIn("missing_captured_costs_logical_wal", issues())
            record("logical_wal", "idle_wal")
            self.assertIn("checkpoint_policy_not_exercised", issues())
            record("logical_wal", written=1)
            self.assertIn("checkpoint_policy_not_exercised", issues())
            record("shipping", written=0)
            self.assertIn("missing_accelerated_wal_control", issues())

    def test_broad_policy_requires_eligible_publications_in_both_arms(self):
        inputs = {arm: fixture(arm) for arm in ("shipping", "broad")}

        def review():
            return compare(inputs, policy="broad")["arms"]["broad"]["review"]

        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            for arm, kind, rewrite in (
                ("broad", "full", "true"),
                ("shipping", "delta", "false"),
            ):
                key = f"generation=3 sequence=9 kind={kind}"
                start = f"dense posting checkpoint build started {key} wal_prefix_bytes={128 * 2**20} broad_rewrite={rewrite} broad_eligible=true trigger=wal node_count=9 changed_scan_keys=7\n"
                worker = (
                    f"dense checkpoint worker {key} success=true build_wall_ns=123\n"
                )
                install = f"dense checkpoint handoff {key} completed_wait_ns=7 written_bytes=400\n"
                metrics = inputs[arm][1]
                flag = (
                    "checkpoint_policy_not_exercised"
                    if arm == "broad"
                    else "missing_broad_delta_control"
                )
                for invalid in (
                    start + worker,
                    start + worker * 2 + install,
                    start.replace("eligible=true", "eligible=false") + worker + install,
                    start.replace("keys=7", "keys=6") + worker + install,
                    start.replace("keys=7", "missing") + worker + install,
                    start.replace("trigger=wal", "trigger=idle") + worker + install,
                    start.replace(str(128 * 2**20), str(128 * 2**20 - 1))
                    + worker
                    + install,
                ):
                    log.write_text(invalid)
                    metrics["checkpoint_work"] = checkpoint_work(log)
                    self.assertIn(flag, review())
                log.write_text(start + worker + install)
                metrics["checkpoint_work"] = checkpoint_work(log)
                self.assertNotIn(flag, review())
                for reason in ("acceleration", "idle_wal"):
                    log.write_text(
                        start.replace("trigger=wal", f"trigger={reason}")
                        + worker
                        + install
                    )
                    metrics["checkpoint_work"] = checkpoint_work(log)
                    self.assertNotIn(flag, review())
                cohort = metrics["checkpoint_work"]["broad_eligible_layouts"][kind]
                self.assertEqual(cohort["min_changed_per_node"], 7 / 9)
                self.assertEqual(cohort["max_changed_per_node"], 7 / 9)

    def test_layout_normalization_excludes_ambiguous_or_unpublished_workers(self):
        def attempt(seq, size, kind="delta", success="true", extra=False):
            fields = f"generation=3 sequence={seq} kind={kind}"
            worker = f"dense checkpoint worker {fields} success={success} build_wall_ns=1000000000\n"
            return (
                f"dense posting checkpoint build started {fields} wal_prefix_bytes={size}\n"
                + worker * (2 if extra else 1)
                + f"dense checkpoint handoff {fields} completed_wait_ns=7 written_bytes=800\n"
            )

        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                attempt(1, 100)
                + attempt(2, 300)
                + attempt(3, 0)
                + attempt(4, 100, success="false")
                + attempt(5, 2, extra=True)
                + attempt(1, 2**30, kind="full")
                + "dense checkpoint worker generation=3 sequence=7 kind=full success=true build_wall_ns=99\n"
            )
            result = checkpoint_work(log)["matched_layouts"]
        self.assertEqual(result["delta"]["count"], 2)
        self.assertEqual(result["delta"]["wait_ns"], 14)
        self.assertEqual(result["delta"]["written_per_prefix_byte"], 4)
        self.assertEqual(result["full"]["build_s_per_prefix_gib"], 1)

    def test_checkpoint_costs_separate_triggers_and_input_depth(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            with log.open("w") as f:
                for i, group in enumerate(
                    [
                        "trigger=wal chain_deltas=3",
                        "trigger=obsolete chain_deltas=3",
                        "trigger=wal chain_deltas=2",
                        "",
                    ]
                ):
                    key = f"generation=1 sequence=1 kind=full attempt=1_{i + 1}"
                    print(
                        f"dense posting checkpoint build started {key} wal_prefix_bytes=10 {group}",
                        file=f,
                    )
                    print(
                        f"dense checkpoint worker {key} success=true build_wall_ns=100",
                        file=f,
                    )
                    print(
                        f"dense checkpoint handoff {key} completed_wait_ns=1 written_bytes={10 * (i + 1)}",
                        file=f,
                    )
            result = checkpoint_work(log)
        self.assertEqual(result["matched_layouts"]["full"]["count"], 4)
        groups = result["layouts_by_trigger_depth"]
        self.assertEqual(
            {k: v["written_per_prefix_byte"] for k, v in groups.items()},
            {
                "full.wal.3": 1,
                "full.obsolete.3": 2,
                "full.wal.2": 3,
                "full.unknown.unknown": 4,
            },
        )

    def test_handoff_by_layout_does_not_join_other_indexes(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "dense checkpoint handoff generation=1 kind=delta completed_wait_ns=3000000 written_bytes=13 retained_bytes=400\n"
                "dense checkpoint handoff generation=1 kind=full completed_wait_ns=7000000 written_bytes=500 retained_bytes=0\n"
                "dense checkpoint handoff generation=2 completed_wait_ns=1000000\n"
            )
            result = checkpoint_work(log)
        stages = result["stages_ms"]
        self.assertEqual(stages["handoff.completed_wait"]["total"], 11)
        self.assertEqual(stages["handoff.full.completed_wait"]["total"], 7)
        self.assertEqual(stages["handoff.delta.completed_wait"]["total"], 3)
        self.assertEqual(result["work"]["handoff.delta.written_bytes"]["total"], 13)
        self.assertEqual(result["work"]["handoff.full.retained_bytes"]["max"], 0)

    def test_checkpoint_attempts_do_not_merge_failed_builds_or_missing_cpu(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "dense checkpoint worker kind=delta queue_ns=2000000 build_thread_cpu_ns=null success=true reader_open_ns=3000000 reader_scan_ns=2000000 reader_debt_ns=null reader_pause_ns=0 reader_captured_costs=37 reader_resolved_costs=0 query_pause_ns=7000000 query_quiet_pause_ns=3000000\n"
                "dense checkpoint worker kind=delta queue_ns=0 build_thread_cpu_ns=3000000 success=true\n"
                "dense checkpoint worker kind=delta queue_ns=9000000 success=false\n"
                "dense checkpoint completion blockers maintenance_capture_overlap_ns=7000000\n"
                "dense checkpoint install sequence=0 readers_ns=9000000\n"
                "dense checkpoint install sequence=32 readers_ns=4000000\n"
                "dense checkpoint handoff install_ns=5000000\n"
            )
            result = checkpoint_work(log)
        stages = result["stages_ms"]
        self.assertEqual(result["events"]["worker.delta.true"], 2)
        self.assertEqual(stages["worker.delta.true.queue"]["total"], 2)
        self.assertEqual(stages["worker.delta.true.build_thread_cpu"]["samples"], 1)
        self.assertEqual(stages["worker.delta.false.queue"]["max"], 9)
        self.assertEqual(stages["worker.delta.true.reader_open"]["total"], 3)
        self.assertEqual(stages["worker.delta.true.query_pause"]["total"], 7)
        self.assertEqual(stages["worker.delta.true.query_quiet_pause"]["total"], 3)
        self.assertEqual(stages["worker.delta.true.query_quiet_pause"]["samples"], 1)
        self.assertEqual(stages["worker.delta.true.reader_scan"]["total"], 2)
        self.assertEqual(stages["worker.delta.true.reader_pause"]["samples"], 1)
        self.assertNotIn("worker.delta.true.reader_debt", stages)
        self.assertEqual(
            result["work"]["worker.delta.true.reader_captured_costs"]["total"], 37
        )
        self.assertEqual(
            result["work"]["worker.delta.true.reader_resolved_costs"]["total"], 0
        )
        self.assertEqual(
            stages["completion blockers.maintenance_capture_overlap"]["total"], 7
        )
        self.assertEqual(stages["install.sequence_zero.readers"]["max"], 9)
        self.assertEqual(stages["install.readers"]["total"], 4)
        self.assertEqual(stages["handoff.install"]["total"], 5)

    def test_extended_delta_advice_requires_one_planned_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            line = "dense posting checkpoint published kind=delta edge_hint_bytes=34783232 scan_edge_bytes=34783232 page_plan_calls=2 page_plan_bytes=16384"
            path.write_text(line)
            self.assertEqual(checkpoint_work(path)["events"]["extended_delta_edges"], 1)
            path.write_text(line.replace("34783232", "44040192"))
            self.assertEqual(
                checkpoint_work(path)["events"]["invalid_extended_edges"], 1
            )
            path.write_text(
                line.replace("page_plan_calls=2", "page_plan_calls=0")
                + "\n"
                + line.replace("34783232", "33554432")
            )
            self.assertNotIn("extended_delta_edges", checkpoint_work(path)["events"])

    def test_full_scan_timings_require_a_complete_nonoverlapping_record(self):
        line = (
            "dense posting checkpoint staging sequence=8 scans_ns=20000000 "
            "scan_node_ns=1000000 scan_projection_ns=0 scan_logical_ns=5000000 "
            "scan_private_ns=3000000 scan_scalar_reads=12\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "dense posting checkpoint staging sequence=3 scans_ns=40000000\n" + line
            )
            report = checkpoint_work(log)
            times = report["stages_ms"]
            self.assertEqual(times["staging.scans"]["total"], 60)
            self.assertEqual(times["staging.scan_other"]["total"], 11)
            self.assertEqual(times["staging.scan_private"]["total"], 3)
            self.assertEqual(report["work"]["staging.scan_scalar_reads"]["total"], 12)
            for bad in (
                line.replace("scan_node_ns", "missing"),
                line.replace("20000000", "8000000"),
            ):
                log.write_text(bad)
                with self.assertRaisesRegex(ValueError, "scan timing"):
                    checkpoint_work(log)

    def test_checkpoint_patch_and_full_rewrite_costs_are_independent(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "dense posting checkpoint staging sequence=0 topology_ns=1000000\n"
                "dense posting checkpoint staging sequence=6 topology_ns=314000000000 deferred_patches=17 centroid_ns=6000000 centroid_calls=2\n"
                "dense posting checkpoint published kind=delta bytes=82 patched_value_bytes=100 encoded_patch_bytes=14 wal_prefix_bytes=38\n"
                "dense posting checkpoint published kind=full bytes=800 patched_value_bytes=0 encoded_patch_bytes=0\n"
                "dense checkpoint delta scan changed_leaves=19 written_rows=7 retained_manifests=12\n"
            )
            result = checkpoint_work(log)
        self.assertEqual(result["stages_ms"]["staging.topology"]["total"], 314000)
        self.assertEqual(result["stages_ms"]["staging.centroid"]["total"], 6)
        self.assertEqual(
            result["stages_ms"]["staging.topology_excluding_centroid"]["total"], 313994
        )
        self.assertNotIn("staging.sequence_zero.centroid", result["stages_ms"])
        self.assertEqual(result["work"]["staging.centroid_calls"]["total"], 2)
        work = result["work"]
        self.assertEqual(work["published.delta.patched_value_bytes"]["total"], 100)
        self.assertEqual(work["published.delta.encoded_patch_bytes"]["total"], 14)
        self.assertEqual(work["published.full.bytes"]["total"], 800)
        self.assertEqual(work["published.delta.wal_prefix_bytes"]["total"], 38)
        self.assertNotIn("published.full.wal_prefix_bytes", work)
        self.assertEqual(work["delta scan.retained_manifests"]["total"], 12)
        self.assertEqual(work["staging.deferred_patches"]["total"], 17)
        self.assertNotIn("staging.sequence_zero.deferred_patches", work)

    def test_patch_lookups_count_unpublished_work_without_inventing_cache_hits(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "dense checkpoint patch costs sequence=3 attempts=5 hits=2 hit_bytes=81 node_lookup_ns=1000000 quantized_lookup_ns=5000000 encode_ns=1000000\n"
                "dense checkpoint patch costs sequence=4 attempts=4 hits=0 hit_bytes=0 node_bases=2 node_patches=1 node_saved=79 quantized_bases=1 quantized_patches=0 quantized_saved=0 node_lookup_ns=3000000 quantized_lookup_ns=7000000 encode_ns=2000000\n"
                "dense checkpoint completion blockers lock_deferrals=7 during_source_capture=1 skipped_observations=3 source_capture_overlap_ns=5000000\n"
                "dense checkpoint completion blockers lock_deferrals=2 source_capture_overlap_ns=1000000\n"
                "dense posting checkpoint published kind=delta patches=6\n"
            )
            result = checkpoint_work(log)
        work = result["work"]
        stages = result["stages_ms"]
        self.assertEqual(work["patch costs.attempts"]["total"], 9)
        self.assertEqual(work["patch costs.hits"]["total"], 2)
        self.assertEqual(work["patch costs.hit_bytes"]["total"], 81)
        self.assertEqual(work["patch costs.node_bases"]["total"], 2)
        self.assertEqual(work["patch costs.node_patches"]["total"], 1)
        self.assertEqual(work["patch costs.node_saved"]["total"], 79)
        self.assertEqual(work["patch costs.quantized_saved"]["total"], 0)
        self.assertEqual(work["published.delta.patches"]["total"], 6)
        self.assertEqual(work["completion blockers.lock_deferrals"]["total"], 9)
        self.assertEqual(work["completion blockers.skipped_observations"]["total"], 3)
        self.assertEqual(
            work["completion blockers.during_source_capture"]["samples"], 1
        )
        self.assertEqual(work["completion blockers.during_source_capture"]["total"], 1)
        self.assertEqual(stages["patch costs.node_lookup"]["total"], 4)
        self.assertEqual(stages["patch costs.quantized_lookup"]["total"], 12)
        self.assertEqual(stages["patch costs.encode"]["total"], 3)

    def test_resample_paired_questions(self):
        raw = {
            "0.50": [[5, 3, 60], [9, 7, 80]],
            "0.55": [[7, 4, 62], [10, 8, 82]],
            "0.60": [[6, 5, 61], [8, 7, 83]],
        }
        result = paired_effort(raw)
        same = result["0.55_minus_0.50"]
        self.assertEqual(same["recall_at_10"]["ci95_pp"], [10, 10])
        self.assertEqual(same["recall_at_100"]["ci95_pp"], [2, 2])
        self.assertAlmostEqual(same["p95_ms"]["change_pct"], 100 / 9)
        self.assertAlmostEqual(same["p95_ms"]["ci95_pct"][1], 40)
        speed = same["serial_query_per_s"]
        self.assertAlmostEqual(speed["change_pct"], -300 / 17)
        self.assertAlmostEqual(speed["ci95_pct"][0], -200 / 7)
        self.assertAlmostEqual(speed["ci95_pct"][1], -10)
        mixed = result["0.60_minus_0.55"]["recall_at_100"]
        self.assertEqual(mixed["delta_pp"], 0)
        self.assertEqual(mixed["improved"], 1)
        self.assertEqual(mixed["regressed"], 1)
        self.assertEqual(mixed["ci95_pp"], [-1, 1])

    def test_partial_effort_sweep(self):
        self.inputs["candidate"][1]["effort_sweep"] = {}
        with self.assertRaisesRegex(ValueError, "unmatched effort"):
            compare(self.inputs)

    def test_restart_requires_ordered_replacement_proof(self):
        del self.inputs["candidate"][1]["replacement_rankings"]
        self.inputs["incremental"][1]["replacement_rankings"]["changed"] = 1
        arms = compare(self.inputs)["arms"]
        self.assertIn("missing_restart_rankings", arms["candidate"]["review"])
        self.assertIn(
            "replacement_restart_ranking_changed", arms["incremental"]["review"]
        )

    def test_same_recall_and_restart_can_hide_cross_arm_ranking_change(self):
        self.inputs["candidate"][0]["_ranking_proof"] = {
            "before": ["c", "b"],
            "after": ["c", "b"],
        }
        result = compare(self.inputs)["arms"]["candidate"]
        self.assertEqual(result["review"], ["replacement_order_vs_shipping"])
        self.assertEqual(
            result["replacement_changes_vs_shipping"], {"before": 1, "after": 1}
        )
        self.assertNotIn("_ranking_proof", json.dumps(result))

    def test_final_drain_requires_each_index_and_last_witness(self):
        for field, value, reason in (
            ("final_text_target", 130, "missing_text_coverage"),
            ("final_text_target", None, "missing_text_coverage"),
            ("final_text_count", 1999999, "incomplete_final_index"),
            ("final_dense_ready", False, "incomplete_final_index"),
            ("final_probe_rank", 2, "missing_final_rank_one_or_text"),
            ("final_probe_row", 1999999, "missing_final_rank_one_or_text"),
            ("final_probe_lexical", False, "missing_final_rank_one_or_text"),
        ):
            with self.subTest(field=field):
                self.inputs["candidate"] = fixture("candidate")
                self.inputs["candidate"][1]["source_progress"][field] = value
                self.assertEqual(
                    compare(self.inputs)["arms"]["candidate"]["review"], [reason]
                )

    def test_absolute_warm_gate_applies_under_concurrency(self):
        for _, m in self.inputs.values():
            m["warm_after"]["8"]["ms"]["p95"] = 50
        self.assertEqual(
            compare(self.inputs)["arms"]["shipping"]["review"], ["warm_latency_8"]
        )

    def test_tail_window_counts_scheduled_arrivals_and_partial_last_batch(self):
        r = {
            "rows": 250003,
            "batch": 2,
            "tail_rows": 250001,
            "ingestion_s": 10,
            "tail_rows_per_s": 250001 / 2,
        }
        samples = [
            {"i": 20, "ms": 999},  # drain
            {"i": 19, "error": "timeout"},
            {"i": 15, "ms": 888},  # before tail, completes inside it
            {"i": 16, "ms": 3},
            {"i": 17, "skip": True},
            {"i": 18, "ms": 7},
        ]
        writes = [5000] + [0.01] * 125000 + [3]
        result = tail_window(r, samples, writes)
        self.assertEqual(result["write_batches"], 125001)
        self.assertEqual(result["writes_ms"]["max"], 3)
        self.assertEqual(result["arrivals"], 4)
        self.assertEqual(result["skips"], 1)
        self.assertEqual(result["errors"], 1)
        self.assertEqual(result["serving_ms"]["p95"], 7)
        with self.assertRaisesRegex(ValueError, "misaligned"):
            tail_window(dict(r, tail_rows=250000), samples, writes)
        with self.assertRaisesRegex(ValueError, "duration"):
            tail_window(dict(r, tail_rows_per_s=250001), samples, writes)
        self.assertIsNone(tail_window({"rows": 250000, "batch": 128}, [], []))

    def test_relative_write_regression_below_absolute_target(self):
        self.inputs["candidate"][1]["writes_ms"]["p95"] = 315
        arm = compare(self.inputs)["arms"]["candidate"]
        self.assertEqual(arm["review"], ["write_p95"])

    def test_io_windows_use_arrival_time_and_exclude_drain(self):
        def system(n):
            return {
                "devices": {
                    "disk": {"rios": n, "rbytes": n * 512, "wios": 1, "wbytes": n * 100}
                }
            }

        def sample(t, n, io):
            return {
                "table": "replacement",
                "elapsed": t,
                "rows": n,
                "system": system(io),
            }

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "ticks"
            samples = [
                {"i": 2, "skip": True, "reason": "client_limit"},
                {"i": 1, "ms": 2},
                {"i": 0, "ms": 3000},
                {"i": 3, "error": "timeout"},
                {"i": 4, "ms": 1},
                {"i": 5, "skip": True, "reason": "scheduler_late"},
                {"i": 6, "ms": 9},
                {"i": 7, "ms": 1},
                {"i": 8, "skip": True, "reason": "client_limit"},
            ]
            records = [
                {"table": "serve"},
                sample(1, 10, 4),
                sample(3, 14, 24),
                sample(4, 18, 24),
                dict(sample(7, 18, 300), phase="drain"),
            ]

            def summarize():
                path.write_text("".join(json.dumps(r) + "\n" for r in records))
                return ingestion_windows(path, "disk", system(2), samples)

            result = summarize()
            good, bad = result["served"], result["interrupted"]
            self.assertEqual(good["windows"], 2)
            self.assertEqual(good["read_iops"], 1)
            self.assertEqual(good["serving_ms"]["max"], 3000)
            self.assertEqual(good["rows_per_s"], 7)
            self.assertEqual(bad["client_limit"], 1)
            self.assertEqual(bad["scheduler_late"], 1)
            self.assertEqual(bad["errors"], 1)
            self.assertEqual(bad["read_iops"], 10)
            self.assertEqual(bad["bytes_per_read"], 512)
            self.assertEqual(bad["written_bytes_per_row"], 500)
            records[2]["system"] = system(1)
            with self.assertRaisesRegex(ValueError, "reset"):
                summarize()
            records[2]["system"] = {}
            self.assertIsNone(summarize())

    def test_busy_final_lane_requires_ordered_post_drain_proof(self):
        from vdb_compare import post_drain_evidence
        from vdb_scale import final_replacement_check

        def run():
            return compare(self.inputs)["arms"]["incremental"]["review"]

        for r, m in self.inputs.values():
            r["async_witness"] = True
            r["scheduled_seconds"] = 5
        r, m = self.inputs["incremental"]
        progress = m["source_progress"]
        progress.update(
            final_probe_busy=True,
            final_probe_row=None,
            final_probe_rank=None,
            final_probe_lexical=False,
        )
        self.assertIn("missing_final_rank_one_or_text", run())
        times = iter([17.0, 18.0])
        proof = final_replacement_check(
            0,
            "vec",
            r["rows"],
            10,
            lambda table, key: True,
            lambda table, vec: list(range(100)),
            times.__next__,
        )
        r["post_drain_witness"] = m["post_drain_witness"] = proof
        post_drain_evidence(r, 7.0)
        self.assertNotIn("missing_final_rank_one_or_text", run())
        with self.assertRaisesRegex(ValueError, "invalid post-drain"):
            post_drain_evidence(r, 7.1)
        proof["rank"] = 2
        self.assertIn("missing_final_rank_one_or_text", run())
        proof["rank"] = 1
        progress.update(
            final_probe_busy=False,
            final_probe_row=r["rows"],
            final_probe_rank=2,
            final_probe_lexical=True,
        )
        self.assertIn("missing_final_rank_one_or_text", run())
        with self.assertRaisesRegex(ValueError, "dense witness"):
            final_replacement_check(
                100,
                "vec",
                r["rows"],
                0,
                lambda *args: True,
                lambda *args: list(range(100)),
            )

    def test_paired_warm_gate_preserves_query_clusters(self):
        def measure(x):
            return {"ordered_ms": x, "ms": summary(x), "qps": 250}

        for _, m in self.inputs.values():
            m["warm_after"]["1"] = measure([20] * 256)
        wave = self.inputs["incremental"][1]["warm_after"]
        for lat, decision in (
            ([20] * 32, "pass"),
            ([21] * 32, "inconclusive"),
            ([22] * 32, "regression"),
            ([25, 25] + [20] * 30, "inconclusive"),
        ):
            wave["1"] = measure(lat * 8)
            result = compare(self.inputs)["arms"]["incremental"]
            self.assertEqual(
                result["paired_warm_p95"]["warm_p95_1"]["decision"], decision
            )
            self.assertEqual("warm_p95_1" in result["review"], decision == "regression")
        for bad in (None, [20] * 255, [20] * 256, [0] * 256, [float("nan")] * 256):
            wave["1"]["ordered_ms"] = bad
            with self.assertRaisesRegex(ValueError, "invalid paired warm"):
                compare(self.inputs)

    def test_recovery_audit_walks_pages_and_rejects_missing_or_modified_rows(self):
        import hashlib
        import struct
        from types import SimpleNamespace

        from vdb_scale import D, recovered_documents, row

        vector = [0.25] * D
        digest = hashlib.sha256(struct.pack(f"<{D}f", *vector)).digest()
        ids = bytearray([0, 1, 1])

        def document(i):
            return {**row(i, None), "_id": f"key:{i}", "_embeddings": {"vec": vector}}

        def audit(rows, vectors=None, progress=None):
            stream = iter(rows)

            def post(path, json):
                self.assertEqual(path, "replacement/documents")
                self.assertEqual(json["limit"], 1)
                self.assertFalse(json["inclusive_from"])
                return SimpleNamespace(
                    raise_for_status=lambda: None, iter_lines=lambda: next(stream)
                )

            return recovered_documents(
                SimpleNamespace(post=post),
                ids,
                2,
                limit=1,
                vectors=vectors,
                progress=progress,
            )

        one = [json.dumps(document(1))]
        two = [json.dumps(document(2))]
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "validation.jsonl"
            with self.assertRaises(ValueError):
                audit([one, two, two], progress=log)
            self.assertNotIn(
                2, [json.loads(x)["completed"] for x in log.read_text().splitlines()]
            )
            self.assertEqual(audit([one, two, []], progress=log)["documents"], 2)
            final = json.loads(log.read_text().splitlines()[-1])
            self.assertEqual(final["completed"], 2)
            self.assertEqual(final["phase"], "document_audit")
        self.assertEqual(audit([one, two, []], digest * 3)["vectors"], 2)
        self.assertEqual(ids, bytearray([0, 1, 1]))
        for pages in (
            [one, []],
            [two, one, []],
            [one, one, []],
            [one + two, []],
            [[json.dumps(document(0))], []],
            [one, [json.dumps({**document(2), "body": "changed"})], []],
        ):
            with self.assertRaises(ValueError):
                audit(pages)
        with self.assertRaisesRegex(ValueError, "vector mismatch"):
            audit([one, two, []], digest * 2 + bytes(32))

    def test_matching_complete_recovery_required(self):
        for r, _ in self.inputs.values():
            r["audit_mode"] = "documents"
            r["recovery_audit"] = {
                "documents": r["rows"],
                "vectors": 0,
                "pages": r["rows"] + 1,
                "elapsed_s": 1.5,
                "ids_sha256": "a" * 64,
            }
        compare(self.inputs)
        r = self.inputs["incremental"][0]
        r["recovery_audit"]["ids_sha256"] = "b" * 64
        with self.assertRaisesRegex(ValueError, "different recovered ID sets"):
            compare(self.inputs)
        r["audit_mode"] = "vectors"
        with self.assertRaisesRegex(ValueError, "unmatched recovery audits"):
            compare(self.inputs)
        r["audit_mode"] = "documents"
        r["recovery_audit"]["documents"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete recovery audit"):
            compare(self.inputs)

    def test_replacement_warm_gate(self):
        for _, m in self.inputs.values():
            cut = consolidated_cut(129)
            m["replacement_warm"] = {
                "start": cut,
                "end": cut.copy(),
                "n": 128,
                "ms": {"p95": 20},
            }
        wave = self.inputs["incremental"][1]["replacement_warm"]
        wave["ms"]["p95"] = 21
        self.assertEqual(
            compare(self.inputs)["arms"]["incremental"]["review"],
            ["replacement_warm_p95"],
        )
        wave["start"]["consolidated"] = 128
        result = compare(self.inputs)["arms"]["incremental"]
        self.assertEqual(result["review"], ["replacement_warm_unconsolidated"])
        self.assertNotIn("replacement_warm_p95", result["percent_vs_shipping"])
        wave["start"]["consolidated"] = 129
        wave["end"]["target"] += 1
        self.assertIn(
            "replacement_warm_unconsolidated",
            compare(self.inputs)["arms"]["incremental"]["review"],
        )

    def test_covered_sequence_does_not_prove_physical_consolidation(self):
        wave = self.inputs["incremental"][1]["replacement_warm"]
        for layout in (
            None,
            dict(consolidated_cut(129)["layout"], segments=3),
            dict(consolidated_cut(129)["layout"], debt_leaves=1),
        ):
            wave["end"]["layout"] = layout
            if layout and layout["debt_leaves"]:
                wave["start"]["layout"] = layout.copy()
            result = compare(self.inputs)["arms"]["incremental"]
            self.assertIn("replacement_warm_unconsolidated", result["review"])
            self.assertNotIn("replacement_warm_p95", result["percent_vs_shipping"])

    def test_reopen_does_not_mask_unconsolidated_search(self):
        for _, m in self.inputs.values():
            cut = consolidated_cut(129)
            m["replacement_warm"] = {
                "start": dict(cut, consolidated=100),
                "end": cut,
                "n": 128,
                "ms": {"p95": 20},
            }
            m["reopened_warm"] = {"start": cut, "end": cut, "n": 128, "ms": {"p95": 20}}
        self.inputs["incremental"][1]["reopened_warm"]["ms"]["p95"] = 21
        self.assertEqual(
            compare(self.inputs)["arms"]["incremental"]["review"],
            ["replacement_warm_unconsolidated", "reopened_warm_p95"],
        )

    def test_no_warm_fields_in_any_arm_cannot_pass(self):
        for _, m in self.inputs.values():
            del m["replacement_warm"], m["reopened_warm"]
        flags = compare(self.inputs)["arms"]["incremental"]["review"]
        self.assertIn("missing_replacement_warm", flags)
        self.assertIn("missing_reopened_warm", flags)

    def test_legacy_receipts_cannot_certify_replacement_latency(self):
        for _, m in self.inputs.values():
            m["replacement_warm"] = None
        self.assertIn(
            "missing_replacement_warm",
            compare(self.inputs)["arms"]["incremental"]["review"],
        )
        self.inputs["incremental"][1]["replacement_warm"] = {"n": 128}
        with self.assertRaisesRegex(ValueError, "unmatched replacement warm"):
            compare(self.inputs)

    def test_replacement_warm_checks_each_ranking(self):
        from vdb_scale import ranking_digest, replacement_warm

        def status(_):
            return {
                "total_indexed": 32,
                "query_visible_doc_count": 32,
                "publication": {"complete": True},
                "backfill_state": "ready",
                "dense_replay_applied_sequence": 129,
                "dense_replay_target_sequence": 129,
                "dense_posting_frontier": {"searchable": 129, "consolidated": 129},
            }

        queries = [(i, None) for i in range(32)]
        oracle = [ranking_digest([i, i + 1]) for i in range(32)]
        calls = 0

        def search(table, i):
            nonlocal calls
            self.assertEqual("replacement", table)
            calls += 1
            return [i, i + 1] if calls != 320 else [i + 1, i]

        wave = replacement_warm(queries, oracle, search, status, 32)
        self.assertEqual(wave["n"], 128)
        self.assertEqual(calls, 160)
        with self.assertRaisesRegex(ValueError, "ranking changed"):
            replacement_warm(queries, oracle, search, status, 32)

    def test_packed_io_requires_installed_hints_and_incremental_savings(self):
        self.assertEqual(
            arm_args("row_edges"),
            arm_args("row_pack") + ["-e", "ANTFLY_EXPERIMENT_SCAN_EDGES=1"],
        )
        self.assertEqual(
            arm_args("row_io"),
            arm_args("row_edges") + ["-e", "ANTFLY_EXPERIMENT_PATCH_WINDOW=1"],
        )
        cut = consolidated_cut(100)
        self.assertEqual(
            arm_args("row_cache"),
            arm_args("row_edges") + ["-e", "ANTFLY_EXPERIMENT_REPACK_CACHE=1"],
        )
        self.assertEqual(
            arm_args("row_directory"),
            arm_args("row_cache") + ["-e", "ANTFLY_EXPERIMENT_DIRECTORY_CACHE=1"],
        )
        self.assertEqual(
            arm_args("row_bounds"),
            arm_args("row_directory")
            + ["-e", "ANTFLY_EXPERIMENT_COUNT_RERANK_BOUNDS=1"],
        )
        self.assertEqual(
            arm_args("row_overflow"),
            arm_args("row_bounds") + ["-e", "ANTFLY_EXPERIMENT_SKIP_STABLE_OVERFLOW=1"],
        )
        self.assertEqual(
            arm_args("row_sort"),
            arm_args("row_overflow")
            + ["-e", "ANTFLY_EXPERIMENT_COMPACT_RERANK_SORT=1"],
        )
        for policy in (
            "row_edges",
            "row_io",
            "row_cache",
            "row_directory",
            "row_bounds",
            "row_overflow",
            "row_sort",
            "row_nodes",
            "row_inherit",
        ):
            parent = {
                "row_cache": "row_edges",
                "row_directory": "row_cache",
                "row_bounds": "row_directory",
                "row_overflow": "row_bounds",
                "row_sort": "row_overflow",
                "row_nodes": "row_sort",
                "row_inherit": "row_nodes",
            }.get(policy, "row_pack")
            arms = ("shipping", parent, policy)
            trials = {a: fixture(a) for a in arms}

            def issues(trials=trials, policy=policy):
                return compare(trials, policy=policy)["arms"][policy]["review"]

            for i, a in enumerate(arms):
                m = trials[a][1]
                m.update(
                    guest_reads_per_row=3 - i,
                    reads_per_row_through_validation=4 - i,
                    guest_write_bytes_per_row=500 if i else 600,
                    write_bytes_per_row_through_validation=700 if i else 800,
                )
                for phase in ("replacement_warm", "reopened_warm"):
                    m[phase] = {"n": 128, "ms": {"p95": 20}, "start": cut, "end": cut}
            candidate = trials[policy][1]
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "server.log"
                prefix = "dense posting WAL omitted superseded rows sequence=12 payload_bytes=3456 folded_runs=2\n"
                fields = "kind=delta window_calls=2 window_entries=4 window_bytes=32768 edge_hint_bytes=4096 direct_node_bytes=512"
                path.write_text(prefix + "dense checkpoint worker " + fields)
                candidate["checkpoint_work"] = checkpoint_work(path)
                self.assertIn("no_published_edge_hints", issues())
                self.assertEqual(
                    policy == "row_io", "no_published_grouped_reads" in issues()
                )
                path.write_text(prefix + "dense posting checkpoint published " + fields)
                candidate["checkpoint_work"] = checkpoint_work(path)
                self.assertEqual(
                    candidate["checkpoint_work"]["work"][
                        "published.delta.direct_node_bytes"
                    ]["total"],
                    512,
                )
                if policy in (
                    "row_cache",
                    "row_directory",
                    "row_bounds",
                    "row_overflow",
                    "row_sort",
                    "row_nodes",
                    "row_inherit",
                ):
                    self.assertIn("no_published_compact_hints", issues())
                    path.write_text(
                        prefix
                        + "dense posting checkpoint published "
                        + fields
                        + " compact_hint_bytes=4096"
                    )
                    candidate["checkpoint_work"] = checkpoint_work(path)
                if policy in (
                    "row_directory",
                    "row_bounds",
                    "row_overflow",
                    "row_sort",
                    "row_nodes",
                    "row_inherit",
                ):
                    self.assertIn("no_published_directory_hints", issues())
                    path.write_text(
                        path.read_text()
                        + "\ndense posting checkpoint published kind=full edge_hint_bytes=4096 directory_hint_bytes=4096"
                    )
                    candidate["checkpoint_work"] = checkpoint_work(path)
                if policy == "row_inherit":
                    self.assertEqual(
                        arm_args(policy),
                        arm_args(parent)
                        + ["-e", "ANTFLY_EXPERIMENT_INHERIT_DELTA_SCANS=1"],
                    )
                    self.assertIn("no_inherited_scans", issues())
                    worker = "\ndense checkpoint worker kind=delta success=true reader_inherited_scans=2 reader_blocks_ns="
                    path.write_text(path.read_text() + worker + "1000000\n")
                    candidate["checkpoint_work"] = checkpoint_work(path)
                    self.assertIn("no_reader_blocks_saving", issues())
                    path.write_text(
                        "dense checkpoint worker kind=delta success=true reader_inherited_scans=0 reader_blocks_ns=2000000\n"
                    )
                    trials[parent][1]["checkpoint_work"] = checkpoint_work(path)
                if policy == "row_nodes":
                    self.assertEqual(
                        arm_args(policy),
                        arm_args(parent)
                        + ["-e", "ANTFLY_EXPERIMENT_CACHE_WAL_NODES=1"],
                    )
                    self.assertIn("no_extra_node_hits", issues())
                    self.assertIn("no_node_lookup_saving", issues())
                    prefix_cost = (
                        "\ndense checkpoint patch costs node_hits=2 node_lookup_ns="
                    )
                    path.write_text(path.read_text() + prefix_cost + "1000000\n")
                    candidate["checkpoint_work"] = checkpoint_work(path)
                    self.assertIn("no_node_lookup_saving", issues())
                    path.write_text(
                        "dense checkpoint patch costs node_lookup_ns=2000000\n"
                    )
                    trials[parent][1]["checkpoint_work"] = checkpoint_work(path)
                    self.assertIn("no_extra_node_hits", issues())
                    path.write_text(
                        "dense checkpoint patch costs node_hits=1 node_lookup_ns=2000000\n"
                    )
                    trials[parent][1]["checkpoint_work"] = checkpoint_work(path)
                if policy in ("row_bounds", "row_overflow", "row_sort"):
                    self.assertIn(f"no_reopened_warm_gain_vs_{parent}", issues())
                    for phase in ("replacement_warm", "reopened_warm"):
                        candidate[phase]["ms"]["p95"] = 18
                    candidate["reads_per_row_through_validation"] = 3
                self.assertEqual([], issues())
                candidate["reads_per_row_through_validation"] = (
                    4 if policy in ("row_bounds", "row_overflow", "row_sort") else 3
                )
                self.assertIn(
                    f"no_saving_reads_per_row_through_validation_vs_{parent}", issues()
                )
                candidate["guest_write_bytes_per_row"] = 501
                self.assertIn(f"no_write_saving_vs_{parent}", issues())
                trials[parent][0]["_ranking_proof"]["before"].reverse()
                self.assertIn(f"replacement_order_vs_{parent}", issues())
                for _, m in trials.values():
                    del m["reopened_warm"]
                self.assertIn("missing_reopened_warm", issues())

    def test_repack_worker_requires_same_successful_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "progress.jsonl").write_text(
                "".join(
                    json.dumps(
                        {
                            "table": "replacement",
                            "system": {
                                "monotonic_ns": 100 + i * 10,
                                "devices": {"x": {"rios": i}},
                            },
                            "observation_s": {"system": [i, i + 0.1]},
                        }
                    )
                    + "\n"
                    for i in range(5)
                )
            )
            samples = [
                {"i": 1, "dispatch_ms": 1, "ms": 51},
                {"i": 3, "dispatch_ms": 1, "ms": 1500},
            ]

            def trial(status="true", attempt="100_1", leaves=7, duplicates=1):
                key = "generation=2 sequence=8 kind=delta attempt="
                lines = []
                for tag in ("100_1", "120_2"):
                    lines.extend(
                        [
                            f"dense posting checkpoint build started {key}{tag}",
                            f"dense checkpoint worker {key}{tag} queue_ns=0 admission_ns=0 build_wall_ns=20 success={status}",
                        ]
                    )
                lines += [
                    f"dense posting checkpoint published {key}{attempt} repacked_leaves={leaves}"
                ] * duplicates
                lines.append(
                    f"dense posting checkpoint published {key}120_2 repacked_leaves=3"
                )
                (root / "server.log").write_text("\n".join(lines))
                return worker_windows(root, "x", samples)["building"]

            group = trial()
            self.assertEqual(group["request_interval"]["completed"], 2)
            stats = group["published_repack"]
            self.assertEqual(stats["completed"], 1)
            self.assertEqual(stats["request_ms"]["p95"], 50)
            self.assertEqual(stats["whole_worker_leaf_visits"], 10)
            self.assertEqual(stats["whole_worker_ns"], 40)
            self.assertEqual(stats["io"]["rios"], 4)
            for result in (
                trial(status="false"),
                trial(attempt="100_3"),
                trial(leaves=0),
                trial(duplicates=2),
            ):
                self.assertEqual(result["published_repack"]["completed"], 0)

    def test_fragmented_search_must_precede_real_repack(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            key = "generation=2 sequence=8 kind=delta attempt=120_1"
            (root / "server.log").write_text(
                f"dense posting checkpoint build started {key}\n"
                f"dense checkpoint worker {key} queue_ns=0 admission_ns=0 build_wall_ns=10 success=true\n"
                f"dense posting checkpoint published {key} repacked_leaves=2\n"
            )
            layout = {
                "segments": 2,
                "overlay_depth": 0,
                "debt_leaves": 2,
                "debt_chunks": 5,
                "debt_runs": 6,
            }
            frontier = {"searchable": 8, "consolidated": 8, "layout": layout}
            samples = [{"i": i, "dispatch_ms": 1, "ms": i + 10} for i in (1, 5, 7)]
            for debt in (2, 0):
                layout.update(
                    debt_leaves=debt, debt_chunks=debt * 2, debt_runs=debt * 3
                )
                (root / "progress.jsonl").write_text(
                    "".join(
                        json.dumps(
                            {
                                "table": "replacement",
                                "system": {
                                    "monotonic_ns": 100 + i * 10,
                                    "devices": {"x": {"rios": i}},
                                },
                                "observation_s": {
                                    "system": [i, i + 0.1],
                                    "dense": [i, i + 0.1],
                                },
                                "dense": {"dense_posting_frontier": frontier},
                            }
                        )
                        + "\n"
                        for i in range(5)
                    )
                )
                result = worker_windows(root, "x", samples)["outside"]["before_repack"]
                self.assertEqual(result["completed"], int(bool(debt)))
                if debt:
                    self.assertEqual(result["request_ms"]["p95"], 10)

    def test_saturation_counts_carried_requests_and_unknown_stages(self):
        probes = [{"i": i, "dispatch_ms": 0, "ms": 10000} for i in range(8)]
        skip = {
            "i": 15,
            "skip": True,
            "reason": "client_limit",
            "pending": 8,
            "lag_ms": 1,
        }

        def classify(start, stop):
            self.assertEqual(start, 0)
            self.assertAlmostEqual(stop, 7.501)
            return "transition", 0, 1

        def report():
            return saturated_slots(probes + [skip], classify)

        window = report()["intervals"]["transition"]
        self.assertEqual(
            window,
            {
                "skips": 1,
                "all_eight_over_four_s": 1,
                "dense_slot_observations": 7,
                "unknown_slot_observations": 1,
            },
        )
        probes[0]["lexical_start_ms"] = 5000
        self.assertEqual(
            report()["intervals"]["transition"]["lexical_slot_observations"], 1
        )
        probes[0]["lexical_start_ms"] = 8000
        self.assertEqual(
            report()["intervals"]["transition"]["dense_slot_observations"], 8
        )
        probes[0]["lexical_start_ms"] = 11000
        with self.assertRaisesRegex(ValueError, "invalid lexical boundary"):
            report()
        probes[0] = {"i": 0, "error": "timeout"}
        self.assertEqual(report()["counts"]["unresolved"], 1)
        probes[0] = {"i": 0, "dispatch_ms": 0, "ms": 7500}
        self.assertEqual(report()["counts"]["unresolved"], 1)
        skip["reason"] = "scheduler_late"
        self.assertFalse(report()["counts"])

    def test_saturation_brackets_shared_occupancy_and_keeps_uncertain_stages(self):
        probes = [dict(i=i, dispatch_ms=0, ms=10000) for i in range(8)]
        missed = [
            dict(i=i, skip=True, reason="client_limit", pending=8, lag_ms=0)
            for i in (8, 9, 10)
        ]

        def worker_label(begin, end):
            self.assertEqual(begin, 3.5)
            return "building.delta.wal" if end < 5 else "transition"

        def run():
            return saturated_slots(
                probes + missed,
                lambda a, b: ("transition", 0, 1),
                worker_label=worker_label,
            )

        report = run()
        self.assertEqual(report["intervals"]["transition"]["skips"], 3)
        buckets = report["simultaneous_by_worker"]
        self.assertEqual(
            buckets["building.delta.wal"],
            dict(skips=2, max_all_busy_ms=1000, max_oldest_ms=4500, all_dense=0),
        )
        self.assertEqual(buckets["transition"]["skips"], 1)
        probes[0]["lexical_start_ms"] = 4500
        self.assertEqual(
            run()["simultaneous_by_worker"]["building.delta.wal"]["all_dense"], 1
        )
        probes[0]["ms"] = 4500
        probes[0]["lexical_start_ms"] = 4400
        self.assertEqual(run()["counts"]["unresolved"], 2)

    def test_saturation_distinguishes_carried_and_replaced_occupants(self):
        probes = [dict(i=i, dispatch_ms=0, ms=10000 - i * 500) for i in range(8)]
        probes[0]["ms"] = 5000
        missed = [
            dict(i=i, skip=True, reason="client_limit", pending=8, lag_ms=0)
            for i in (8, 9, 11)
        ]
        rows = probes + missed[:2] + [dict(i=10, dispatch_ms=0, ms=5000), missed[-1]]
        report = saturated_slots(
            rows,
            lambda a, b: ("transition", 0, 1),
            dispatch_label=lambda a, b: "outside" if a < 1 else "building",
        )
        self.assertEqual(
            report["oldest_to_newest_dispatch"],
            {
                "outside": {
                    "building": dict(
                        sets=2,
                        skips=3,
                        finish_within_one_slot=1,
                        dispatch_span_over_four_s=1,
                        dense_only=1,
                    )
                }
            },
        )

    def test_repeated_skips_count_each_occupied_request_once(self):
        probes = [{"i": i, "dispatch_ms": 1, "ms": 10000} for i in range(8)]
        missed = [
            dict(i=i, skip=True, reason="client_limit", pending=8, lag_ms=0)
            for i in (8, 9, 10, 12)
        ]
        report = saturated_slots(probes + missed, lambda a, b: ("outside", 0, 1))
        self.assertEqual(report["counts"]["runs"], 2)
        self.assertEqual(report["counts"]["longest_run_slots"], 3)
        self.assertEqual(report["occupied_requests"]["distinct"], 8)
        self.assertEqual(report["occupied_requests"]["request_ms"]["max"], 9999)
        self.assertIsNone(report["occupied_requests"]["scan"])

    def test_repeat_probe_exposure_follows_actual_dispatch_and_ack_boundary(self):
        def probe(start, end, row, **result):
            return {
                "witness_s": {"vector_probe": [start, end]},
                "probe": {"row": row, **result},
            }

        records = [
            probe(0, 1, 1, rank=1, term=False),
            probe(1, 2, 1, rank=1, term=True),
            probe(2, 4, 1, rank=None, term=False),
            probe(4, 5, 2, rank=1, term=True),
            probe(5, 6, 1, vector_error="timeout", text_error="timeout"),
        ]
        slots = [{"i": i, "skip": True} for i in range(13)]
        report, _, prior = witness_exposure(records, slots, 3.25)
        load = prior["ingestion"]
        drain = prior["drain"]
        self.assertEqual(load["unconfirmed"]["started"], 2)
        self.assertEqual(load["repeat"]["missing_from_top_ten"], 1)
        self.assertEqual(load["repeat"]["lexical_misses"], 1)
        self.assertEqual(load["repeat"]["vector_seconds"], 1.25)
        self.assertEqual(load["repeat"]["skips"], 3)
        self.assertEqual(drain["repeat"]["vector_seconds"], 1.75)
        self.assertEqual(drain["repeat"]["skips"], 3)
        self.assertEqual(drain["repeat"]["vector_errors"], 1)
        self.assertEqual(drain["repeat"]["text_errors"], 1)
        self.assertEqual(drain["repeat"]["missing_from_top_ten"], 0)
        self.assertEqual(drain["unconfirmed"]["rank_one"], 1)
        self.assertEqual(report["drain"]["outside"]["skips"], 1)

    def test_vector_witness_overlap_uses_all_occupied_slots(self):
        slots = [{"i": i, "dispatch_ms": 0, "ms": 10000} for i in range(8)]
        slots.append(dict(i=8, skip=True, reason="client_limit", pending=8, lag_ms=100))
        records = [dict(witness_scheduled=True, witness_s={})]
        for bounds, label in [
            ([0, 4.11], "all_started_during_probe"),
            ([1, 5], "mixed_starts"),
            ([4.05, 5], "all_started_before_probe"),
            ([0, 4.1], "ended_before_decision"),
            ([4.11, 6], "no_overlap"),
        ]:
            records[0]["witness_s"]["vector_probe"] = bounds
            phases, observe, _ = witness_exposure(records, slots, 4)
            saturated_slots(slots, lambda a, b: ("outside", 0, 1), observe)
            self.assertEqual(phases["drain"]["occupied"]["outside"], {label: 1})
            group = "during" if bounds[0] <= 4 < bounds[1] else "outside"
            self.assertEqual(phases["drain"][group]["skips"], 1)
            self.assertEqual(
                sum(v["arrivals"] for v in phases["ingestion"].values()), 8
            )
        with self.assertRaisesRegex(ValueError, "invalid probe timeline"):
            witness_exposure(records * 2, slots, 4)
        self.assertIsNone(witness_exposure([{"probe": {}}], slots, 4))
        self.assertIsNone(witness_exposure([{"witness_scheduled": True}], slots, 4))
        self.assertIsNone(witness_exposure([], slots, 4))

    def test_guest_worker_windows(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            progress = root / "progress.jsonl"
            log = root / "server.log"
            samples = [{"i": i, "ms": i + 1} for i in range(11)]
            samples[3] = {"i": 3, "skip": True}
            samples[5] = {"i": 5, "error": "timeout"}
            records = [
                {
                    "table": "replacement",
                    "system": {
                        "monotonic_ns": 100 + i * 10,
                        "devices": {"x": {"rios": i}},
                    },
                    "observation_s": {"system": [i, i + 0.1]},
                }
                for i in range(6)
            ]

            def save():
                progress.write_text("".join(json.dumps(r) + "\n" for r in records))

            save()
            key = "generation=1 sequence=5 kind=delta attempt=100_1"
            start = f"dense posting checkpoint build started {key}\n"
            log.write_text(start)
            self.assertIn("unavailable", worker_windows(root, "x", samples))
            log.write_text(
                start
                + f"dense checkpoint worker {key} queue_ns=2 admission_ns=3 build_wall_ns=16 success=false\n"
                + "dense checkpoint worker generation=2 sequence=6 kind=full attempt=120_2 queue_ns=0 admission_ns=0 build_wall_ns=10 success=true\n"
            )
            result = worker_windows(
                root,
                "x",
                list(reversed(samples)),
                write_intervals=[(0, 0.05), (0.2, 1.2), (1.5, 2.75), (3.5, 4.5)],
            )
            for state in ("building", "outside", "transition", "unbracketed"):
                self.assertEqual(
                    result[state]["write_interval"]["acknowledged_batches"], 1
                )
            self.assertEqual(
                result["building"]["write_interval"]["request_ms"]["max"], 1250
            )
            self.assertEqual(
                result["building"]["write_interval"]["async_exposure"][
                    "outside_witness"
                ]["slow_request_s"],
                1.25,
            )
            bounds = worker_windows(root, "x", samples, ingestion_s=3.05)
            self.assertEqual(bounds["saturation"]["ingest_guest_ns"], [100, 120])
            self.assertEqual(result["building"]["arrivals"], 2)
            self.assertEqual(result["building"]["errors"], 1)
            self.assertEqual(result["building"]["skips"], 1)
            self.assertEqual(result["building"]["io"]["rios"], 2)
            self.assertEqual(result["building"]["guest_ns"], 20)
            self.assertNotIn("reader_blocks", result["building"])
            original = log.read_text()
            by_trigger = result["building"]["by_trigger"]["unknown"]
            self.assertEqual(by_trigger["delta.unknown"]["skips"], 1)
            self.assertEqual(by_trigger["mixed"]["errors"], 1)
            # A shared boundary is not overlap. The failed worker still
            # consumed resources, so keep its complete interval.
            log.write_text(
                start.replace("started ", "started trigger=wal ")
                + f"dense checkpoint worker {key} queue_ns=2 admission_ns=3 build_wall_ns=15 success=false\n"
                + "dense posting checkpoint build started generation=2 sequence=6 kind=full attempt=120_2 trigger=obsolete\n"
                + "dense checkpoint worker generation=2 sequence=6 kind=full attempt=120_2 queue_ns=0 admission_ns=0 build_wall_ns=10 success=true\n"
            )
            split = worker_windows(root, "x", samples, ingestion_s=2.05)["building"][
                "by_trigger"
            ]
            self.assertEqual(split["ingest"]["delta.wal"]["skips"], 1)
            self.assertEqual(split["drain"]["full.obsolete"]["errors"], 1)
            self.assertEqual(split["drain"]["full.obsolete"]["io"]["rios"], 1)
            log.write_text(
                original.replace(
                    "build_wall_ns=16",
                    "build_wall_ns=16 reader_blocks_start_ns=110 reader_blocks_ns=10",
                )
            )
            blocks = worker_windows(root, "x", samples)["building"]["reader_blocks"]
            self.assertEqual(blocks["io"]["rios"], 1)
            self.assertEqual(blocks["guest_ns"], 10)
            self.assertEqual(blocks["skips"], 1)
            self.assertEqual(blocks["errors"], 0)
            log.write_text(
                log.read_text().replace("reader_blocks_ns=10", "reader_blocks_ns=12")
            )
            self.assertIn("unavailable", worker_windows(root, "x", samples))
            log.write_text(original)
            self.assertNotIn("pressure", result["building"])
            for i, rec in enumerate(records):
                rec["system"]["io_pressure_us"] = {"full": 3 * i}
                if i < 3:
                    rec["system"]["memory_stat"] = {"pgmajfault": i}
            save()
            building = worker_windows(root, "x", samples)["building"]
            grouped = building["by_arrival_status"]
            self.assertEqual(grouped["skipped"]["skips"], 1)
            self.assertEqual(grouped["skipped"]["io"]["rios"], 1)
            self.assertEqual(grouped["no_skips"]["arrivals"], 1)
            self.assertEqual(
                grouped["no_skips"]["pressure"]["full"], {"delta": 3, "covered_ns": 10}
            )
            self.assertNotIn("pgmajfault", grouped["no_skips"]["pressure"])
            details = building["by_trigger"]["unknown"]
            self.assertEqual(
                sum(d["pressure"]["full"]["delta"] for d in details.values()), 6
            )
            measured = [d for d in details.values() if "pgmajfault" in d["pressure"]]
            self.assertEqual(len(measured), 1)
            self.assertEqual(
                measured[0]["pressure"]["pgmajfault"], {"delta": 1, "covered_ns": 10}
            )
            self.assertEqual(measured[0]["skips"], 1)
            pressure = building["pressure"]
            self.assertEqual(pressure["full"], {"delta": 6, "covered_ns": 20})
            self.assertEqual(pressure["pgmajfault"], {"delta": 1, "covered_ns": 10})
            records[2]["system"]["io_pressure_us"]["full"] = 0
            save()
            with self.assertRaisesRegex(ValueError, "invalid worker pressure counter"):
                worker_windows(root, "x", samples)
            for rec in records:
                del rec["system"]["io_pressure_us"]
                rec["system"].pop("memory_stat", None)
            save()
            self.assertEqual(result["building"]["io_per_s"]["rios"], 1e8)
            self.assertNotIn("io_per_s", result["unbracketed"])
            self.assertEqual(result["transition"]["arrivals"], 1)
            self.assertEqual(result["outside"]["arrivals"], 2)
            self.assertEqual(result["unbracketed"]["arrivals"], 6)
            self.assertEqual(sum(r["arrivals"] for r in result.values()), 11)
            intervals = worker_windows(
                root,
                "x",
                [
                    # Dispatch delayed into the worker. Finishes after two observations.
                    {"i": 1, "dispatch_ms": 700, "ms": 2400},
                    # Due during the worker but finishes after it.
                    {"i": 3, "dispatch_ms": 0, "ms": 2700},
                    {"i": 7, "dispatch_ms": 0, "ms": 50},
                    {"i": 9, "dispatch_ms": 0, "ms": 1500},
                ],
            )
            for state in ("building", "outside", "transition", "unbracketed"):
                self.assertEqual(intervals[state]["request_interval"]["completed"], 1)
            self.assertEqual(
                intervals["building"]["request_interval"]["request_ms"]["p95"], 1700
            )
            for i, rec in enumerate(records):
                rec["observation_s"]["dense"] = [i - 0.1, i]
                rec["dense"] = {
                    "dense_posting_frontier": {
                        "searchable": 9,
                        "consolidated": 4 if i < 3 else 9,
                    }
                }
            save()
            timed = worker_windows(root, "x", samples)
            self.assertEqual(
                timed["building"]["frontier"]["searchable_ahead"]["skips"], 1
            )
            self.assertEqual(timed["building"]["frontier"]["transition"]["errors"], 1)
            self.assertEqual(
                timed["outside"]["frontier"]["checkpoint_only"]["arrivals"], 2
            )
            clean = {
                "segments": 2,
                "overlay_depth": 0,
                "debt_leaves": 0,
                "debt_chunks": 0,
                "debt_runs": 0,
            }
            dirty = dict(clean, debt_leaves=2, debt_chunks=5, debt_runs=6)
            for i, rec in enumerate(records):
                rec["dense"]["dense_posting_frontier"]["layout"] = (
                    dirty if i < 5 else clean
                )
            save()
            physical = worker_windows(root, "x", samples)["outside"]["frontier"]
            self.assertEqual(physical["checkpointed_with_debt"]["arrivals"], 1)
            self.assertEqual(physical["layout_transition"]["arrivals"], 1)

            def by_cut():
                group = worker_windows(
                    root,
                    "x",
                    [
                        {"i": 7, "dispatch_ms": 10, "ms": 120},
                        {"i": 7, "dispatch_ms": 20, "ms": 1100},
                        {"i": 7, "dispatch_ms": 600, "ms": 720},
                        {"i": 7, "dispatch_ms": 0, "ms": 1450},
                    ],
                )["outside"]["request_interval"]
                self.assertEqual(group["completed"], 4)
                return {
                    key: (v["completed"], v["request_ms"]["max"])
                    for key, v in group["frontier"].items()
                }

            self.assertEqual(
                by_cut(),
                {
                    "checkpointed_with_debt": (1, 110),
                    "transition": (1, 1080),
                    "layout_transition": (1, 120),
                    "unbracketed": (1, 1450),
                },
            )
            for rec in records:
                rec["dense"]["dense_posting_frontier"]["layout"] = clean
            records[5]["observation_s"]["dense"] = [4.4, 4.6]
            save()
            self.assertEqual(
                by_cut(), {"stable_layout_only": (2, 120), "unbracketed": (2, 1450)}
            )
            clean.update(checkpoint_generation=9, scan_verified=False)
            save()
            self.assertEqual(by_cut()["scan_unverified"], (2, 120))
            clean["scan_verified"] = True
            save()
            self.assertEqual(
                by_cut(), {"stable_consolidated": (2, 120), "unbracketed": (2, 1450)}
            )
            gap = worker_windows(root, "x", samples)["outside"]["frontier"]
            self.assertEqual(gap["unknown"]["arrivals"], 1)
            self.assertEqual(gap["stable_consolidated"]["arrivals"], 1)
            records[2]["system"]["monotonic_ns"] = 90
            save()
            with self.assertRaisesRegex(ValueError, "invalid worker clock"):
                worker_windows(root, "x", samples)

    def test_planned_rewrite_needs_two_independent_effects_and_net_savings(self):
        delays = ("defer_obsolete", "coalesce_growth", "obsolete_full_cost")
        calls = "published.delta.page_plan_calls"
        for idx, delay in enumerate(delays):
            arm = "planned_" + delay
            arms = ("shipping", *delays[: idx + 1], "checkpoint_plan", arm)
            self.assertEqual(comparison_arms(False, arm), arms)
            self.assertEqual(
                arm_args(arm), arm_args("checkpoint_plan") + arm_args(delay)
            )
            trials = {a: fixture(a) for a in arms}
            for i, label in enumerate(arms):
                _, metrics = trials[label]
                metrics.update(
                    rows_per_s_through_catchup=100 + i,
                    checkpoint_bytes_per_row=500 - i,
                    completed_segment_bytes_per_row=510 - i,
                    write_bytes_per_row_through_validation=600 - i,
                    reads_per_row_through_validation=700 - i,
                )
                work = metrics["checkpoint_work"] = {}
                if label in ("checkpoint_plan", arm):
                    work["work"] = {calls: {"total": 1}}
                if label in delays or label == arm:
                    base = delay if label == arm else label
                    work["events"] = {"wide_resumed": 1}
                    work["resumed_obsolete_layouts"] = {
                        "advanced": {
                            "count": 1,
                            "extended": int(base != delays[0]),
                            "held_above_delta": int(base == delays[2]),
                            "full_cost_advances": int(base == delays[2]),
                        }
                    }

            def issues():
                return compare(trials, policy=arm)["arms"][arm]["review"]

            self.assertEqual(issues(), [])
            metrics["reads_per_row_through_validation"] = 700
            self.assertIn(
                "no_saving_reads_per_row_through_validation_vs_shipping", issues()
            )
            work["work"][calls]["total"] = 0
            self.assertIn("checkpoint_policy_not_exercised", issues())
            work["work"][calls]["total"] = 1
            work["events"]["wide_resumed"] = 2
            self.assertIn("unexpected_rewrite_delay_" + arm, issues())
            trials[delay][1]["checkpoint_work"]["work"] = {calls: {"total": 1}}
            self.assertIn("unexpected_page_plan_" + delay, issues())
            trials["checkpoint_plan"][1]["checkpoint_work"]["events"] = {
                "wide_resumed": 1
            }
            self.assertIn("unexpected_rewrite_delay_checkpoint_plan", issues())

    def test_linux_default_rollout_does_not_collapse_planner_arms(self):
        prefix = ["-e", "ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0"]
        self.assertEqual(arm_args("shipping"), [])
        self.assertEqual(arm_args("shipping", prior_linux_defaults=True), prefix)
        self.assertEqual(
            arm_args("flatten_stages", prior_linux_defaults=True),
            prefix + arm_args("flatten_stages"),
        )
        trials = {a: fixture(a) for a in ("shipping", "candidate", "incremental")}
        trials["candidate"][0]["prior_linux_defaults"] = True
        with self.assertRaisesRegex(ValueError, "unmatched Linux defaults"):
            compare(trials)

    def test_broad_plan_requires_published_work_and_clean_controls(self):
        trials = {
            a: fixture(a)
            for a in ("shipping", "broad", "checkpoint_plan", "broad_plan")
        }
        self.assertEqual(
            arm_args("broad_plan"),
            arm_args("broad")[:2] + arm_args("checkpoint_plan")[:2],
        )
        self.assertEqual(
            arm_args("legacy_checkpoint"),
            arm_args("checkpoint_plan")[2:] + arm_args("broad")[2:],
        )
        calls = "published.delta.page_plan_calls"
        for arm, (_, metrics) in trials.items():
            metrics["checkpoint_work"] = {
                "broad_eligible_layouts": {
                    "full" if "broad" in arm else "delta": {"count": 1}
                },
                "work": {calls: {"total": int("plan" in arm)}},
            }

        def issues():
            return compare(trials, policy="broad_plan")["arms"]["broad_plan"]["review"]

        self.assertNotIn("checkpoint_policy_not_exercised", issues())
        self.assertIn("no_faster_convergence_vs_checkpoint_plan", issues())
        self.assertIn("no_saving_checkpoint_bytes_per_row_vs_broad", issues())
        self.assertIn("no_saving_guest_reads_per_row_vs_broad", issues())
        for name, (_, metrics) in trials.items():
            metrics["guest_reads_per_row"] = 1 if name == "broad_plan" else 2
        self.assertNotIn("no_saving_guest_reads_per_row_vs_broad", issues())
        planned = trials["checkpoint_plan"][1]["checkpoint_work"][
            "broad_eligible_layouts"
        ]
        planned["full"] = planned.pop("delta")
        self.assertIn("contaminated_broad_control_checkpoint_plan", issues())
        self.assertIn("missing_eligible_delta_checkpoint_plan", issues())
        trials["broad"][1]["checkpoint_work"]["work"][calls]["total"] = 1
        self.assertIn("contaminated_page_plan_control_broad", issues())
        trials["checkpoint_plan"][1]["checkpoint_work"]["work"][calls]["total"] = 0
        self.assertIn("missing_isolated_effect_checkpoint_plan", issues())
        work = trials["broad_plan"][1]["checkpoint_work"]
        work["work"][calls]["total"] = 0
        self.assertIn("checkpoint_policy_not_exercised", issues())
        work["work"][calls]["total"] = 1
        work["broad_eligible_layouts"].clear()
        self.assertIn("checkpoint_policy_not_exercised", issues())

    def test_broad_defer_needs_both_isolated_effects(self):
        arms = ("shipping", "broad", "defer_wide", "broad_defer")
        trials = {arm: fixture(arm) for arm in arms}
        self.assertEqual(
            arm_args("broad_defer"), arm_args("broad") + arm_args("defer_wide")
        )
        for arm, (_, metrics) in trials.items():
            metrics["checkpoint_bytes_per_row"] = 10 if arm == "shipping" else 8
            metrics["checkpoint_work"] = {
                "broad_eligible_layouts": {
                    "full" if "broad" in arm else "delta": {"count": 1}
                }
            }
            if "defer" in arm:
                metrics["checkpoint_work"].update(
                    events={"wide_resumed": 1},
                    resumed_layouts={"advanced": {"count": 1}},
                )

        def issues():
            return compare(trials, policy="broad_defer")["arms"]["broad_defer"][
                "review"
            ]

        self.assertNotIn("checkpoint_policy_not_exercised", issues())
        self.assertIn("no_faster_convergence_vs_broad", issues())
        self.assertIn("no_saving_checkpoint_bytes_per_row_vs_defer_wide", issues())
        trials["broad_defer"][1]["checkpoint_work"]["broad_eligible_layouts"].clear()
        self.assertIn("checkpoint_policy_not_exercised", issues())
        trials["defer_wide"][1]["checkpoint_work"]["resumed_layouts"].clear()
        self.assertIn("missing_isolated_effect_defer_wide", issues())

    def test_defer_wide_requires_resumption(self):
        trials = {a: fixture(a) for a in ("shipping", "defer_wide")}

        def issues():
            return compare(trials, policy="defer_wide")["arms"]["defer_wide"]["review"]

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            key = "generation=4 sequence=10 kind=delta attempt=12_1"
            lines = [
                f"dense posting checkpoint resumed {key} deferred_prefix=67108864 deferred_sequence=9",
                f"dense posting checkpoint build started {key} wal_prefix_bytes=134217728",
                f"dense checkpoint worker {key} success=true build_wall_ns=400",
                f"dense checkpoint handoff {key} written_bytes=501 completed_wait_ns=40",
                f"dense posting checkpoint published {key} bytes=501 wal_prefix_bytes=134217728",
            ]
            data = "\n".join(lines)

            def load(text):
                path.write_text(text)
                result = checkpoint_work(path)
                trials["defer_wide"][1]["checkpoint_work"] = result
                return result["resumed_layouts"]

            for bad in (
                data.replace("success=true", "success=false"),
                data.replace("attempt=12_1", "attempt=12_2", 1),
                data.replace("bytes=501 wal", "bytes=502 wal"),
                data.replace("deferred_prefix=67108864", "deferred_prefix=1"),
                data + "\n" + lines[0],
                "\n".join(lines[:-1]),
            ):
                self.assertFalse(load(bad))
                self.assertIn("unmatched_deferred_checkpoint", issues())
            self.assertIn(
                "deferred_only",
                load(data.replace("deferred_sequence=9", "deferred_sequence=10")),
            )
            self.assertIn("checkpoint_policy_not_exercised", issues())
            self.assertEqual(load(data)["advanced"]["extra_prefix_bytes"], 67108864)
            self.assertNotIn("checkpoint_policy_not_exercised", issues())
            self.assertIn("no_checkpoint_amplification_saving", issues())
            trials["shipping"][1]["checkpoint_bytes_per_row"] = 10
            trials["defer_wide"][1]["checkpoint_bytes_per_row"] = 9
            self.assertNotIn("no_checkpoint_amplification_saving", issues())
            trials["shipping"][1]["checkpoint_work"] = checkpoint_work(path)
            self.assertIn("contaminated_wide_control", issues())

    def test_reopen_delay_requires_verified_recovered_breadth_and_prefix_growth(self):
        policy = "coalesce_reopen"
        self.assertEqual(
            arm_args(policy), ["-e", "ANTFLY_EXPERIMENT_COALESCE_REOPEN=1"]
        )
        trials = {a: fixture(a) for a in ("shipping", policy)}
        for i, (_, m) in enumerate(trials.values()):
            m.update(
                checkpoint_bytes_per_row=500 - i,
                completed_segment_bytes_per_row=510 - i,
                rows_per_s_through_catchup=100 + i,
                reads_per_row_through_validation=100 - i,
                write_bytes_per_row_through_validation=600 - i,
            )
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            seed = "generation=40 sequence=7819 kind=delta attempt=2_1"
            log.write_text(
                "\n".join(
                    [
                        f"dense posting checkpoint build started {seed} trigger=acceleration wal_prefix_bytes=52269102",
                        f"dense checkpoint worker {seed} success=true build_wall_ns=1000",
                        f"dense checkpoint handoff {seed} written_bytes=500 completed_wait_ns=40",
                        f"dense posting checkpoint published {seed} bytes=500 wal_prefix_bytes=52269102",
                    ]
                )
            )
            trials["shipping"][1]["checkpoint_work"] = checkpoint_work(log)
            tag = "generation=40 sequence=7825 kind=delta attempt=9_1"

            def review(keys=4429, prior=52269102, seq=7819, written=500):
                log.write_text(
                    "\n".join(
                        [
                            f"dense posting checkpoint resumed {tag} deferred_prefix={prior} deferred_sequence={seq} recovered_keys={keys} recovered_nodes=8839",
                            f"dense posting checkpoint build started {tag} wal_prefix_bytes=66269102",
                            f"dense checkpoint worker {tag} success=true build_wall_ns=1000",
                            f"dense checkpoint handoff {tag} written_bytes=500 completed_wait_ns=40",
                            f"dense posting checkpoint published {tag} bytes={written} wal_prefix_bytes=66269102",
                        ]
                    )
                )
                m["checkpoint_work"] = checkpoint_work(log)
                return compare(trials, policy=policy)["arms"][policy]["review"]

            self.assertEqual(review(), [])
            self.assertEqual(m["checkpoint_work"]["resumed_layouts"], {})
            self.assertIn("unmatched_recovered_prefix", review(prior=52269103))
            for kwargs in (
                dict(keys=2946),
                dict(keys="bad"),
                dict(seq=7825),
                dict(prior=1),
                dict(prior=66269102),
                dict(written=499),
            ):
                self.assertIn("checkpoint_policy_not_exercised", review(**kwargs))
            m["reads_per_row_through_validation"] = 100
            self.assertIn("no_saving_reads_per_row_through_validation", review())

    def test_defer_obsolete_requires_full_publication_of_a_larger_tail(self):
        self.assertEqual(
            arm_args("defer_obsolete"),
            ["-e", "ANTFLY_EXPERIMENT_DEFER_OBSOLETE_REWRITE=1"],
        )
        trials = {a: fixture(a) for a in ("shipping", "defer_obsolete")}
        key = "generation=41 sequence=9900 kind=full attempt=13_1"
        text = "\n".join(
            [
                f"dense posting checkpoint resumed {key} deferred_prefix=127623146 deferred_sequence=9875",
                f"dense posting checkpoint build started {key} wal_prefix_bytes=135000000 obsolete_scan_bytes=1644994204",
                f"dense checkpoint worker {key} success=true build_wall_ns=4200",
                f"dense checkpoint handoff {key} written_bytes=501 completed_wait_ns=40",
                f"dense posting checkpoint published {key} bytes=501 wal_prefix_bytes=135000000",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def exercised(log):
                path.write_text(log)
                trials["defer_obsolete"][1]["checkpoint_work"] = checkpoint_work(path)
                return (
                    "checkpoint_policy_not_exercised"
                    not in compare(trials, policy="defer_obsolete")["arms"][
                        "defer_obsolete"
                    ]["review"]
                )

            self.assertTrue(exercised(text))
            self.assertFalse(exercised(text.replace("kind=full", "kind=delta")))
            self.assertFalse(exercised(text.replace("1644994204", "0")))
            self.assertFalse(exercised(text.replace("135000000", "127623146")))
            self.assertFalse(exercised(text.replace("success=true", "success=false")))

    def test_obsolete_full_cost_needs_a_larger_published_prefix_above_delta(self):
        policy = "obsolete_full_cost"
        arms = ("shipping", "defer_obsolete", "coalesce_growth", policy)
        self.assertEqual(comparison_arms(False, policy), arms)
        self.assertEqual(
            arm_args(policy), ["-e", "ANTFLY_EXPERIMENT_OBSOLETE_FULL_COST=1"]
        )
        trials = {a: fixture(a) for a in arms}
        tag = "generation=54 sequence=9774 kind=full attempt=9_1"
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"

            def receipt(
                held=0, growth=0, prior=68336604, total=152782037, held_seq=9760
            ):
                log.write_text(
                    "\n".join(
                        [
                            f"dense posting checkpoint resumed {tag} deferred_prefix={prior} deferred_sequence=9695 growth_window_ns={growth} held_above_delta={held} held_sequence={held_seq}",
                            f"dense posting checkpoint build started {tag} wal_prefix_bytes={total} obsolete_scan_bytes=1828974276",
                            f"dense checkpoint worker {tag} success=true build_wall_ns=4200",
                            f"dense checkpoint handoff {tag} written_bytes=500 completed_wait_ns=40",
                            f"dense posting checkpoint published {tag} bytes=500 wal_prefix_bytes={total}",
                        ]
                    )
                )
                return checkpoint_work(log)

            for i, arm in enumerate(arms):
                trials[arm][1].update(
                    checkpoint_bytes_per_row=500 - i,
                    completed_segment_bytes_per_row=510 - i,
                    write_bytes_per_row_through_validation=600 - i,
                    rows_per_s_through_catchup=100 + i,
                )
            trials["defer_obsolete"][1]["checkpoint_work"] = receipt()
            trials["coalesce_growth"][1]["checkpoint_work"] = receipt(growth=10)

            def review(**kwargs):
                trials[policy][1]["checkpoint_work"] = receipt(**kwargs)
                return compare(trials, policy=policy)["arms"][policy]

            report = review(held=135000000)
            self.assertEqual(report["review"], [])
            self.assertEqual(
                report["resumed_layouts"]["advanced"]["bytes_after_delta_threshold"],
                17782037,
            )
            self.assertEqual(review(held=135000000, prior=135000000)["review"], [])
            for seq in (9694, 9774, 9775, "bad"):
                self.assertIn(
                    "checkpoint_policy_not_exercised",
                    review(held=135000000, held_seq=seq)["review"],
                )
            for held in (0, "bad", 128 * 2**20 - 1, 152782037, 152782038, 192 * 2**20):
                self.assertIn(
                    "checkpoint_policy_not_exercised", review(held=held)["review"]
                )
            self.assertIn(
                "checkpoint_policy_not_exercised",
                review(held=192 * 2**20, total=210000000)["review"],
            )
            trials["coalesce_growth"][1]["checkpoint_work"] = receipt(
                held=135000000, growth=10
            )
            self.assertIn("missing_growth_control", review(held=135000000)["review"])

    def test_obsolete_growth_requires_actual_renewal_and_reduced_work(self):
        policy = "coalesce_growth"
        arms = ("shipping", "defer_obsolete", policy)
        self.assertEqual(comparison_arms(False, policy), arms)
        self.assertEqual(
            arm_args(policy), ["-e", "ANTFLY_EXPERIMENT_COALESCE_OBSOLETE_GROWTH=1"]
        )
        trials = {a: fixture(a) for a in arms}
        tag = "generation=9 sequence=11 kind=full attempt=2_1"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def history(window):
                path.write_text(
                    "\n".join(
                        [
                            f"dense posting checkpoint resumed {tag} deferred_prefix=67108864 deferred_sequence=10 growth_window_ns={window}",
                            f"dense posting checkpoint build started {tag} wal_prefix_bytes=140000000 obsolete_scan_bytes=1700000000",
                            f"dense checkpoint worker {tag} success=true build_wall_ns=4200",
                            f"dense checkpoint handoff {tag} written_bytes=501 completed_wait_ns=40",
                            f"dense posting checkpoint published {tag} bytes=501 wal_prefix_bytes=140000000",
                        ]
                    )
                )
                return checkpoint_work(path)

            for n, arm in enumerate(arms):
                trials[arm][1].update(
                    checkpoint_bytes_per_row=500 - n,
                    completed_segment_bytes_per_row=510 - n,
                    write_bytes_per_row_through_validation=600 - n,
                    rows_per_s_through_catchup=99 + n,
                )
            trials["defer_obsolete"][1]["checkpoint_work"] = history(0)

            def review(window):
                trials[policy][1]["checkpoint_work"] = history(window)
                return compare(trials, policy=policy)["arms"][policy]["review"]

            self.assertEqual(review(20000000000), [])
            for window in (0, 90000000001, "bad"):
                self.assertIn("checkpoint_policy_not_exercised", review(window))
            trials[policy][1]["write_bytes_per_row_through_validation"] = 599
            self.assertIn(
                "no_saving_write_bytes_per_row_through_validation_vs_defer_obsolete",
                review(1),
            )
            trials["defer_obsolete"][1]["checkpoint_work"] = history(1)
            self.assertIn("missing_fixed_delay_control", review(1))

    def test_paired_members_require_incremental_savings_and_matched_controls(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            trials = {}
            for i, arm in enumerate(
                (
                    "shipping",
                    "delta_scan_edges",
                    "delta_reserved",
                    "delta_paired",
                    "paired_members",
                )
            ):
                trials[arm] = fixture(arm)
                ns = 10000 - i * 1000
                log.write_text(
                    "dense checkpoint worker kind=delta success=true reader_latest_rows=10 reader_prior_rows=0 "
                    f"reader_blocks_ns={ns + 200} reader_latest_ns={ns} reader_hint_bytes=0\n"
                    f"dense posting checkpoint published kind=delta edge_hint_bytes={8192 if i else 0} "
                    f"scan_edge_bytes={0 if not i else 1024 if i == 1 else 4096} "
                    f"scan_padding_bytes={128 if i >= 3 else 0} member_hints={15 if i == 4 else 0}\n"
                )
                trials[arm][1].update(
                    checkpoint_work=checkpoint_work(log),
                    guest_reads_per_row=5 - i,
                    reads_per_row_through_validation=5 - i,
                    guest_write_bytes_per_row=100,
                    write_bytes_per_row_through_validation=100,
                )

            def issues(arm="paired_members"):
                return compare(trials, policy="paired_members")["arms"][arm]["review"]

            for arm in trials:
                self.assertEqual([], issues(arm), arm)
            trials["paired_members"][1]["guest_reads_per_row"] = 2
            self.assertIn("no_parent_saving_guest_reads_per_row", issues())
            trials["paired_members"][1]["guest_write_bytes_per_row"] = 105
            self.assertIn(
                "write_amplification_guest_write_bytes_per_row_vs_shipping", issues()
            )
            work = trials["delta_paired"][1]["checkpoint_work"]["work"]
            work["published.delta.member_hints"]["total"] = 1
            self.assertIn("contaminated_membership_delta_paired", issues())
            work["published.delta.scan_padding_bytes"]["total"] = 0
            self.assertIn("missing_paired_edges_delta_paired", issues())
            self.assertIn(
                "missing_or_unmatched_directory_padding", issues("delta_paired")
            )

    def test_delta_membership_needs_published_hits_and_physical_savings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def issues(kind="delta", hits=5, existing=0, reads=1):
                trials = {a: fixture(a) for a in ("shipping", "delta_members")}
                for arm, (_, m) in trials.items():
                    control = arm == "shipping"
                    path.write_text(
                        f"dense posting checkpoint published kind={kind} bytes=400 member_hints={existing if control else hits}"
                    )
                    m["checkpoint_work"] = checkpoint_work(path)
                    m["guest_reads_per_row"] = m["reads_per_row_through_validation"] = (
                        2 if control else reads
                    )
                return compare(trials, policy="delta_members")["arms"]["delta_members"][
                    "review"
                ]

            self.assertEqual([], issues())
            self.assertIn("checkpoint_policy_not_exercised", issues(hits=0))
            self.assertIn("checkpoint_policy_not_exercised", issues(kind="full"))
            self.assertIn("contaminated_membership_control", issues(existing=3))
            self.assertIn("no_saving_guest_reads_per_row", issues(reads=2))

    def test_recall_windows_preserve_ranking_and_account_for_partial_tail(self):
        from vdb_scale import TIMED_SCAN_FIELDS, replacement_recall

        def search(table, vec, *, observation=None):
            if observation is not None:
                observation["scan"] = dict.fromkeys(TIMED_SCAN_FIELDS, 0)
            return list(range(vec, vec + 100))

        def sample():
            i = next(clock)
            return {
                "monotonic_ns": i * 1000000000,
                "peak": 42,
                "memory": 20,
                "memory_stat": {"pgmajfault": i * 10},
                "devices": {"1:0": {"rios": i * 300, "rbytes": i * 300 * 4096}},
            }

        clock = iter(range(1, 8))
        q = [(i, search("replacement", i)) for i in range(35)]

        def run(profile):
            ticks = iter(range(200))
            with tempfile.TemporaryDirectory() as tmp:
                return replacement_recall(
                    q,
                    search,
                    Path(tmp) / "progress",
                    timer=lambda: next(ticks) / 1024,
                    sample=profile,
                )

        receipt = {
            "profile_scans": True,
            "before_restart": sample(),
            "replacement_rankings": {"checked": len(q)},
        }
        baseline, ordinary = run(None)
        actual, measured = run(sample)
        self.assertEqual(actual, baseline)
        self.assertEqual(ordinary["recall_at_100"], 1)
        self.assertNotIn("recall_windows", ordinary)
        self.assertEqual(ordinary, {k: measured[k] for k in ordinary})
        receipt.update(measured, after_validation=sample())

        def report():
            return validation_diagnostics(receipt, "1:0", [(1500000000, 2500000000)])[
                "replacement_recall"
            ]

        windows = report()
        self.assertEqual([x["queries"] for x in windows], [32, 3])
        self.assertEqual(
            [x["checkpoint_overlap"]["fraction"] for x in windows], [0.5, 0]
        )
        self.assertEqual(windows[0]["memory"]["events"]["pgmajfault"], 10)
        self.assertEqual(windows[1]["io"]["rios"], 300)
        groups = validation_diagnostics(receipt, "1:0", [(1500000000, 2500000000)])[
            "recall_by_checkpoint"
        ]
        self.assertEqual(set(groups), {"mixed", "no_build"})
        self.assertEqual(groups["no_build"]["io_per_query"]["rios"], 100)
        self.assertEqual(groups["mixed"]["scan"]["queries"], 32)
        for intervals, group in [
            ({"unavailable": "untimed"}, "unknown"),
            ([(0, 6000000000)], "during_build"),
        ]:
            whole = validation_diagnostics(receipt, "1:0", intervals)[
                "recall_by_checkpoint"
            ][group]
            self.assertEqual(whole["ms"], ordinary["query_ms"])
            self.assertEqual(whole["io"]["rios"], 600)
            self.assertEqual(whole["queries"], 35)
        tail = measured["recall_windows"][-1]
        tail["requests"][0]["ms"] += 1
        with self.assertRaisesRegex(ValueError, "differ from timing"):
            report()
        tail["requests"].pop()
        with self.assertRaisesRegex(ValueError, "incomplete recall profile"):
            report()
        tail["before"] = measured["recall_windows"][0]["before"]
        with self.assertRaisesRegex(ValueError, "out-of-order"):
            report()

    def test_profiled_warm_passes_respect_checkpoint_and_restart_boundaries(self):
        from vdb_scale import TIMED_SCAN_FIELDS, ranking_digest, replacement_warm

        def observation(t):
            return {
                "monotonic_ns": (t + 1) * 1000000000,
                "peak": 42,
                "memory": 20,
                "memory_stat": {"pgmajfault": t},
                "devices": {"1:0": {"rios": t * 300, "rbytes": t * 300 * 4096}},
            }

        def search(table, vec, observation):
            observation["scan"] = dict.fromkeys(TIMED_SCAN_FIELDS, 0)
            return [vec]

        def status(_):
            return {
                "total_indexed": 42,
                "query_visible_doc_count": 42,
                "publication": {"complete": True},
                "backfill_state": "ready",
                "dense_replay_target_sequence": 42,
                "dense_replay_applied_sequence": 42,
                "dense_posting_frontier": {"searchable": 42, "consolidated": 42},
            }

        clock = iter(range(1, 31))

        def wave():
            return replacement_warm(
                [(i, None) for i in range(32)],
                [ranking_digest([i]) for i in range(32)],
                search,
                status,
                42,
                timer=iter(range(320)).__next__,
                sample=lambda: observation(next(clock)),
            )

        receipt = {
            "profile_scans": True,
            "before_restart": observation(0),
            "replacement_warm": wave(),
            "after_validation": observation(10),
            "reopened_warm": wave(),
        }

        def result():
            return validation_diagnostics(receipt, "1:0", [(2500000000, 5000000000)])

        out = result()
        self.assertEqual(
            0.25, out["through_validation"]["checkpoint_overlap"]["fraction"]
        )
        passes = out["replacement_warm"]
        self.assertEqual(
            [0.5, 1, 0, 0, 0], [w["checkpoint_overlap"]["fraction"] for w in passes]
        )
        self.assertEqual(300, passes[0]["reads_per_s"])
        self.assertEqual(1, passes[0]["memory"]["events"]["pgmajfault"])
        self.assertTrue(passes[0]["priming"])
        self.assertFalse(passes[1]["priming"])
        self.assertEqual(32, out["reopened_warm"][0]["scan"]["queries"])
        receipt["profile_scans"] = False
        with self.assertRaises(ValueError):
            result()
        receipt["profile_scans"] = True
        receipt["replacement_warm"]["ordered_ms"][0] += 1
        with self.assertRaises(ValueError):
            result()

    def test_slow_first_pass_stays_in_paired_gate(self):
        from vdb_scale import summary

        def wave(times):
            return {"ordered_ms": times, "ms": summary(times)}

        ref = wave([20] * 128)
        observed = wave([100] * 32 + [50] * 11 + [20] * 85)
        result = paired_warm_p95(ref, observed, 4)
        self.assertEqual("regression", result["decision"])
        desc = result["candidate_passes"]
        self.assertEqual(
            [32, 11, 0, 0], [row["at_or_above_50ms"] for row in desc["passes"]]
        )
        self.assertEqual(11, desc["positions_slow_multiple_passes"])
        self.assertEqual(20, desc["passes"][-1]["ms"]["p95"])

    def test_source_metadata_needs_coverage_and_first_query_io(self):
        trials = {}
        for label, n in (("shipping", 0), ("source_metadata", 16)):
            trials[label] = (
                {"read_cap": {"initial": {"device": "254:0"}}},
                {
                    "recovered_ready_s": 2,
                    "recovered_query_s": 5 if n else 6,
                    "restart_observations": {
                        "lexical_witness_s": 4,
                        "device_sample_s": 7,
                        "through_query_devices": {
                            "254:0": {"rios": 64 - n, "rbytes": 4096}
                        },
                        "source_opens": [
                            {"blocks": 64, "metadata_blocks": n, "logged_s": 1}
                        ],
                    },
                },
            )
        report = {"review": []}
        self.assertTrue(review_source_metadata(trials, report))
        self.assertEqual([], report["review"])
        self.assertEqual(
            report["source_restart"]["source_metadata"]["metadata_block_fraction"], 0.25
        )
        restart = trials["source_metadata"][1]["restart_observations"]
        restart["through_query_devices"]["254:0"]["rbytes"] = 8192
        self.assertTrue(review_source_metadata(trials, report))
        self.assertIn("source_reopen_byte_amplification", report["review"])
        restart["source_opens"][0]["metadata_blocks"] = 65
        self.assertFalse(review_source_metadata(trials, report))
        restart["source_opens"][0]["metadata_blocks"] = 16
        restart["through_query_devices"]["254:0"]["rios"] = 65
        self.assertTrue(review_source_metadata(trials, report))
        self.assertIn("no_source_saving_reads", report["review"])
        restart["source_opens"][0]["metadata_blocks"] = 0
        self.assertFalse(review_source_metadata(trials, report))
        del restart["source_opens"][0]["metadata_blocks"]
        self.assertFalse(review_source_metadata(trials, report))

    def test_reopen_needs_actual_advice_before_first_query_and_new_cgroup_counters(
        self,
    ):
        self.assertEqual(
            comparison_arms(False, "logical_reopen"),
            ("shipping", "checkpoint_stages", "logical_stages", "logical_reopen"),
        )
        trials = {}
        plan = {"logged_s": 0.5, "calls": 1, "bytes": 8192}
        for label in ("logical_stages", "logical_reopen"):
            r, m = trials[label] = fixture(label)
            r["read_cap"] = {"initial": {"device": "253:16"}}
            enabled = label == "logical_reopen"
            m["recovered_query_s"] = 1 if enabled else 2
            m["restart_observations"] = {
                "device_sample_s": 3,
                "node_plans": [plan] if enabled else [],
                "through_query_devices": {
                    "253:16": {"rios": 5 if enabled else 10, "rbytes": 40960}
                },
            }
        findings = []
        self.assertTrue(review_reopen_plan(trials, findings))
        self.assertEqual([], findings)
        m["restart_observations"]["through_query_devices"]["253:16"]["rios"] = 10
        plan["logged_s"] = 1.1
        self.assertFalse(review_reopen_plan(trials, findings))
        self.assertIn("unexpected_reopen_plan_logical_reopen", findings)
        self.assertIn("no_reopen_read_saving", findings)
        del m["restart_observations"]["through_query_devices"]
        self.assertFalse(review_reopen_plan(trials, findings))
        self.assertIn("missing_reopen_io_logical_reopen", findings)

    def test_logical_stages_needs_less_device_writing_and_matched_planners(self):
        policy = "logical_stages"
        arms = comparison_arms(False, policy)
        self.assertEqual(arms, ("shipping", "checkpoint_stages", policy))
        self.assertEqual(
            arm_args(policy), arm_args("checkpoint_stages") + arm_args("logical_wal")
        )
        trials = {}
        for arm in arms:
            _, metrics = trials[arm] = fixture(arm)
            planned, logical = arm != "shipping", arm == policy
            work = {
                "published." + kind + ".bytes": {"total": 42}
                for kind in ("delta", "full")
            }
            if planned:
                for key in (
                    "delta.page_plan_calls",
                    "full.page_plan_calls",
                    "full.deferred_patches",
                    "full.scan_plan_calls",
                    "full.directory_plan_calls",
                ):
                    work["published." + key] = {"total": 1}
            wal = "logical_wal" if logical else "accelerated_wal"
            metrics.update(
                checkpoint_work={
                    "work": work,
                    "events": {"combined_full_plans": int(planned)},
                    "broad_eligible_layouts": {
                        "delta": {wal: 1, "logical_captured": int(logical)}
                    },
                },
                guest_reads_per_row=100 if planned else 200,
                reads_per_row_through_validation=100 if planned else 200,
                guest_write_bytes_per_row=90 if logical else 100,
                write_bytes_per_row_through_validation=90 if logical else 100,
                checkpoint_bytes_per_row=300 if logical else 512,
                rows_per_s_through_catchup=110 if logical else 99,
            )

        def issues():
            return compare(trials, policy=policy)["arms"][policy]["review"]

        self.assertEqual([], issues())
        metrics = trials[policy][1]
        metrics["write_bytes_per_row_through_validation"] = 100
        self.assertIn(
            "write_amplification_write_bytes_per_row_through_validation_vs_checkpoint_stages",
            issues(),
        )
        metrics["guest_reads_per_row"] = 105
        self.assertIn(
            "read_amplification_guest_reads_per_row_vs_checkpoint_stages", issues()
        )
        metrics["checkpoint_work"]["broad_eligible_layouts"]["delta"].clear()
        self.assertIn("missing_logical_wal_publication", issues())
        self.assertIn("checkpoint_policy_not_exercised", issues())
        del trials["checkpoint_stages"][1]["checkpoint_work"]["events"][
            "combined_full_plans"
        ]
        self.assertIn("unexpected_full_activity_checkpoint_stages", issues())

    def test_scan_inputs_requires_cold_publication_and_savings_over_parent(self):
        policy = "flatten_inputs"
        arms = ("shipping", "flatten_stages", policy)
        self.assertEqual(arms, comparison_arms(False, policy))
        self.assertEqual(
            arm_args(policy),
            arm_args("flatten_stages")
            + ["-e", "ANTFLY_EXPERIMENT_FLATTEN_SCAN_INPUTS=1"],
        )
        trials = {}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for n, arm in enumerate(arms):
                line = "dense posting checkpoint published kind=delta bytes=42\ndense posting checkpoint published kind=full bytes=80"
                if n:
                    line += " deferred_patches=2 scan_plan_calls=1 scan_plan_bytes=8192 page_plan_calls=1 page_plan_bytes=8192 directory_plan_calls=1 directory_plan_bytes=8192"
                if n == 2:
                    line += " scan_input_ranges=7"
                path.write_text(line)
                trials[arm] = fixture(arm)
                trials[arm][1].update(
                    checkpoint_work=checkpoint_work(path),
                    guest_reads_per_row=4 - n,
                    reads_per_row_through_validation=4 - n,
                    guest_write_bytes_per_row=100,
                    write_bytes_per_row_through_validation=100,
                )

        def issues():
            return compare(trials, policy=policy)["arms"][policy]["review"]

        self.assertEqual([], issues())
        trials[policy][1]["guest_reads_per_row"] = 3
        self.assertIn("no_saving_guest_reads_per_row_vs_flatten_stages", issues())
        del trials[policy][1]["checkpoint_work"]["events"]["scan_input_plans"]
        self.assertIn("unexpected_scan_inputs_flatten_inputs", issues())

    def test_node_prefix_requires_verified_reuse_on_the_same_full_publication(self):
        policy = "flatten_prefix"
        arms = (
            "shipping",
            "flatten_stages",
            "flatten_inputs",
            "flatten_centroids",
            policy,
        )
        self.assertEqual(arms, comparison_arms(False, policy))
        self.assertEqual(
            arm_args(policy),
            arm_args("flatten_centroids")
            + ["-e", "ANTFLY_EXPERIMENT_FLATTEN_NODE_PREFIX=1"],
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            trials = {}
            for n, arm in enumerate(arms):
                line = "dense posting checkpoint published kind=delta bytes=42\ndense posting checkpoint published kind=full bytes=80"
                if n:
                    line += " deferred_patches=2 scan_plan_calls=1 scan_plan_bytes=8192 page_plan_calls=1 page_plan_bytes=8192 directory_plan_calls=1 directory_plan_bytes=8192"
                if n in (2, 3):
                    line += " scan_input_ranges=7"
                if n == 3:
                    line += (
                        " centroid_ranges=4 centroid_calls=1 centroid_hint_bytes=8192"
                    )
                path.write_text(line)
                trials[arm] = fixture(arm)
                trials[arm][1].update(
                    checkpoint_work=checkpoint_work(path),
                    guest_reads_per_row=5 - n,
                    reads_per_row_through_validation=5 - n,
                    guest_write_bytes_per_row=100,
                    write_bytes_per_row_through_validation=100,
                )

            def review(extra):
                path.write_text(line + extra)
                trials[policy][1]["checkpoint_work"] = checkpoint_work(path)
                return compare(trials, policy=policy)["arms"][policy]["review"]

            valid = " prefix_reserved=1024 prefix_used=800 prefix_centroids=46 prefix_scans=45"
            self.assertEqual([], review(valid))
            counters = trials[policy][1]["checkpoint_work"]["work"]
            self.assertEqual(counters["published.full.prefix_scans"]["total"], 45)
            candidate = "flatten_members"
            self.assertEqual(comparison_arms(False, candidate), (*arms, candidate))
            self.assertEqual(
                arm_args(candidate),
                arm_args(policy) + ["-e", "ANTFLY_EXPERIMENT_FLATTEN_MEMBERS=1"],
            )
            from copy import deepcopy

            variant = fixture(candidate)
            variant[1].update(deepcopy(trials[policy][1]))
            variant[1].update(
                guest_reads_per_row=0.5, reads_per_row_through_validation=0.5
            )

            def member_review(extra):
                path.write_text(line + extra)
                variant[1]["checkpoint_work"] = checkpoint_work(path)
                return compare({**trials, candidate: variant}, policy=candidate)[
                    "arms"
                ][candidate]["review"]

            compact = valid + " prefix_compact=1"
            self.assertEqual([], member_review(compact.replace("45", "55")))
            for bad in (
                valid,
                compact,
                compact.replace("45", "62"),
                compact.replace("compact=1", "compact=0"),
            ):
                self.assertIn(
                    "unexpected_member_retention_flatten_members", member_review(bad)
                )

            for invalid in (
                "",
                valid.replace("1024", "512"),
                valid.replace("800", "invalid"),
                valid.replace("45", "0"),
                valid.replace("45", "47"),
                "\ndense posting checkpoint published kind=full bytes=1" + valid,
                valid
                + "\ndense posting checkpoint published kind=delta bytes=1"
                + valid,
            ):
                self.assertIn("unexpected_node_prefix_flatten_prefix", review(invalid))
            trials[policy][1]["guest_reads_per_row"] = 2
            self.assertIn(
                "no_saving_guest_reads_per_row_vs_flatten_centroids", review(valid)
            )
            trials["flatten_centroids"][1]["checkpoint_work"] = trials[policy][1][
                "checkpoint_work"
            ]
            self.assertIn("unexpected_node_prefix_flatten_centroids", review(valid))

    def test_centroid_plan_requires_cold_hints_on_the_same_full_publication(self):
        policy = "flatten_centroids"
        arms = ("shipping", "flatten_stages", "flatten_inputs", policy)
        self.assertEqual(arms, comparison_arms(False, policy))
        self.assertEqual(
            arm_args(policy),
            arm_args("flatten_inputs")
            + ["-e", "ANTFLY_EXPERIMENT_FLATTEN_CENTROID_PLAN=1"],
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            trials = {}
            for n, arm in enumerate(arms):
                line = "dense posting checkpoint published kind=delta bytes=42\ndense posting checkpoint published kind=full bytes=80"
                if n:
                    line += " deferred_patches=2 scan_plan_calls=1 scan_plan_bytes=8192 page_plan_calls=1 page_plan_bytes=8192 directory_plan_calls=1 directory_plan_bytes=8192"
                if n >= 2:
                    line += " scan_input_ranges=7"
                path.write_text(line)
                trials[arm] = fixture(arm)
                trials[arm][1].update(
                    checkpoint_work=checkpoint_work(path),
                    guest_reads_per_row=5 - n,
                    reads_per_row_through_validation=5 - n,
                    guest_write_bytes_per_row=100,
                    write_bytes_per_row_through_validation=100,
                )

            def review(extra):
                path.write_text(line + extra)
                trials[policy][1]["checkpoint_work"] = checkpoint_work(path)
                return compare(trials, policy=policy)["arms"][policy]["review"]

            hints = " centroid_ranges=4 centroid_calls=1 centroid_hint_bytes=8192"
            self.assertEqual([], review(hints))
            for invalid in (
                "",
                hints.replace("8192", "8193"),
                hints.replace("calls=1", "calls=0").replace("8192", "0"),
                "\ndense posting checkpoint published kind=full bytes=1" + hints,
            ):
                self.assertIn(
                    "unexpected_centroid_plan_flatten_centroids", review(invalid)
                )
            trials[policy][1]["guest_reads_per_row"] = 3
            self.assertIn(
                "no_saving_guest_reads_per_row_vs_flatten_inputs", review(hints)
            )

    def test_checkpoint_stages_requires_independent_published_controls(self):
        policy = "checkpoint_stages"
        arms = ("shipping", "checkpoint_plan", "flatten_stages", policy)
        self.assertEqual(arms, comparison_arms(False, policy))
        trials = {}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for n, arm in enumerate(arms):
                delta = " page_plan_calls=1 page_plan_bytes=8192" if n & 1 else ""
                full = (
                    " deferred_patches=2 scan_plan_calls=1 scan_plan_bytes=8192"
                    " page_plan_calls=1 page_plan_bytes=8192 directory_plan_calls=1 directory_plan_bytes=8192"
                    if n & 2
                    else ""
                )
                path.write_text(
                    "dense posting checkpoint published kind=delta bytes=42"
                    + delta
                    + "\ndense posting checkpoint published kind=full bytes=80"
                    + full
                )
                trials[arm] = fixture(arm)
                trials[arm][1].update(
                    checkpoint_work=checkpoint_work(path),
                    guest_reads_per_row=4 - n,
                    reads_per_row_through_validation=4 - n,
                    guest_write_bytes_per_row=100,
                    write_bytes_per_row_through_validation=100,
                )

        def issues():
            return compare(trials, policy=policy)["arms"][policy]["review"]

        self.assertCountEqual(
            ["no_checkpoint_amplification_saving", "no_faster_searchable_convergence"],
            issues(),
        )
        trials[policy][1].update(
            checkpoint_bytes_per_row=500, rows_per_s_through_catchup=101
        )
        self.assertEqual([], issues())
        trials[policy][1]["reads_per_row_through_validation"] = 2
        self.assertIn(
            "no_saving_reads_per_row_through_validation_vs_flatten_stages", issues()
        )
        trials["flatten_stages"][1]["checkpoint_work"]["work"][
            "published.delta.page_plan_calls"
        ] = {"total": 1}
        self.assertIn("unexpected_delta_activity_flatten_stages", issues())
        trials["checkpoint_plan"][0]["_ranking_proof"]["before"].reverse()
        self.assertIn("missing_or_different_order_vs_checkpoint_plan", issues())
        del trials[policy][1]["checkpoint_work"]["events"]["combined_full_plans"]
        self.assertIn("unexpected_full_activity_checkpoint_stages", issues())
        del trials["shipping"][1]["checkpoint_work"]["work"]["published.delta.bytes"]
        self.assertIn("missing_delta_publication_shipping", issues())

    def test_full_rewrite_needs_both_new_plans(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            trials = {}
            flags = ""
            for n, (arm, new) in enumerate(
                (
                    ("shipping", ""),
                    ("flatten_defer", " deferred_patches=10"),
                    ("flatten_scans", " scan_plan_calls=1 scan_plan_bytes=8192"),
                    (
                        "flatten_stages",
                        " page_plan_calls=2 page_plan_bytes=16384 directory_plan_calls=1 directory_plan_bytes=8192",
                    ),
                )
            ):
                flags += new
                path.write_text(
                    "dense posting checkpoint published kind=full bytes=42" + flags
                )
                trials[arm] = fixture(arm)
                trials[arm][1].update(
                    checkpoint_work=checkpoint_work(path),
                    guest_reads_per_row=4 - n,
                    reads_per_row_through_validation=4 - n,
                    guest_write_bytes_per_row=100,
                    write_bytes_per_row_through_validation=100,
                )

            def issues():
                return compare(trials, policy="flatten_stages")["arms"][
                    "flatten_stages"
                ]["review"]

            self.assertEqual([], issues())
            candidate = trials["flatten_stages"][1]
            events = candidate["checkpoint_work"]["events"]
            self.assertEqual(1, events.pop("combined_full_plans"))
            self.assertIn("checkpoint_policy_not_exercised", issues())
            events["combined_full_plans"] = 1
            candidate["guest_reads_per_row"] = 2
            self.assertIn("no_saving_guest_reads_per_row_vs_flatten_scans", issues())
            candidate["checkpoint_work"]["work"]["published.full.directory_plan_calls"][
                "total"
            ] = 0
            self.assertIn("checkpoint_policy_not_exercised", issues())

    def test_scan_planner_requires_deferred_parent_and_incremental_saving(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            hints = "scan_plan_calls=2 scan_plan_bytes=16384"
            patches = "deferred_patches=12"

            def issues(
                plan=hints,
                parent=patches,
                reads=1,
                reorder=False,
                policy="flatten_scans",
            ):
                trials = {}
                for arm, marker, count in (
                    ("shipping", "", 3),
                    ("flatten_defer", parent, 2),
                    (policy, patches + " " + plan, reads),
                ):
                    trials[arm] = fixture(arm)
                    if arm == "flatten_defer" and reorder:
                        trials[arm][0]["_ranking_proof"]["before"].reverse()
                    m = trials[arm][1]
                    path.write_text(
                        "dense posting checkpoint published kind=full bytes=42 "
                        + marker
                    )
                    m["checkpoint_work"] = checkpoint_work(path)
                    m["guest_reads_per_row"] = m["reads_per_row_through_validation"] = (
                        count
                    )
                return compare(trials, policy=policy)["arms"][policy]["review"]

            self.assertEqual([], issues())
            self.assertIn("checkpoint_policy_not_exercised", issues(""))
            self.assertIn("invalid_defer_control", issues(parent=""))
            self.assertIn("replacement_order_vs_defer", issues(reorder=True))
            window = "window_calls=2 window_entries=6 window_bytes=131072"
            self.assertEqual([], issues(window, policy="flatten_window"))
            self.assertIn(
                "mixed_flatten_policy",
                issues(window + " " + hints, policy="flatten_window"),
            )
            self.assertIn(
                "invalid_scan_window",
                issues(window.replace("131072", "2097153"), policy="flatten_window"),
            )
            self.assertIn(
                "invalid_scan_window",
                issues(
                    window.replace("entries=6", "entries=13"), policy="flatten_window"
                ),
            )
            self.assertIn(
                "checkpoint_policy_not_exercised", issues("", policy="flatten_window")
            )
            self.assertIn("invalid_defer_control", issues(parent=patches + " " + hints))
            self.assertIn("invalid_scan_plan", issues(hints.replace("16384", "8192")))
            self.assertIn("no_parent_saving_guest_reads_per_row", issues(reads=2))

    def test_full_rewrite_requires_isolated_published_reuse_and_real_savings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def issues(arm, marker, reads=1, other=""):
                trials = {a: fixture(a) for a in ("shipping", arm)}
                for name, (_, m) in trials.items():
                    path.write_text(
                        "dense posting checkpoint published kind=full bytes=42 "
                        + (marker if name == arm else other)
                    )
                    m["checkpoint_work"] = checkpoint_work(path)
                    m["guest_reads_per_row"] = m["reads_per_row_through_validation"] = (
                        2 if name == "shipping" else reads
                    )
                return compare(trials, policy=arm)["arms"][arm]["review"]

            nodes = "node_reuse_hits=2 node_reuse_peak_bytes=4000"
            deferred = "deferred_patches=15"
            self.assertEqual([], issues("flatten_nodes", nodes))
            self.assertEqual([], issues("flatten_defer", deferred))
            self.assertIn(
                "checkpoint_policy_not_exercised", issues("flatten_nodes", "")
            )
            self.assertIn(
                "invalid_node_reuse_budget",
                issues("flatten_nodes", nodes.replace("4000", "33554433")),
            )
            self.assertIn(
                "mixed_flatten_policy", issues("flatten_defer", nodes + " " + deferred)
            )
            self.assertIn(
                "contaminated_flatten_control",
                issues("flatten_nodes", nodes, other=deferred),
            )
            self.assertIn(
                "no_saving_guest_reads_per_row", issues("flatten_nodes", nodes, reads=2)
            )

    def test_record_logical_requires_a_matched_accelerated_parent(self):
        arm = "record_shared_logical"
        parent = "record_shared_prefix"
        arms = comparison_arms(False, arm)
        self.assertEqual(
            arms, ("shipping", "record_replay", "record_shared", parent, arm)
        )
        self.assertEqual(
            arm_args(arm),
            arm_args(parent) + ["-e", "ANTFLY_EXPERIMENT_LOGICAL_WAL_DELTAS=1"],
        )
        trials = {a: fixture(a) for a in arms}

        def review():
            return compare(trials, policy=arm)["arms"][arm]["review"]

        self.assertIn("missing_accelerated_wal_control", review())
        self.assertIn("invalid_shared_reference", review())
        for name in (parent, arm):
            stats = trials[name][1]
            stats["checkpoint_work"] = {
                "events": {
                    "record_calls": 1,
                    "record_records": 2,
                    "record_items": 4,
                    "record_background_shared": 1,
                    "record_background_publications": 1,
                    "record_background_callbacks": 2,
                    "record_background_items": 4,
                    "sliced_calls": 1,
                    "capture_prefix_reports": 1,
                },
                "broad_eligible_layouts": {
                    "delta": {"logical_wal": 1}
                    if name == arm
                    else {"accelerated_wal": 1}
                },
            }
            stats["checkpoint_bytes_per_row"] = 100 if name == parent else 75
        self.assertNotIn("missing_accelerated_wal_control", review())
        self.assertNotIn("invalid_shared_reference", review())
        trials[parent][1]["checkpoint_work"]["events"][
            "record_background_publications"
        ] = 0
        self.assertIn("invalid_shared_reference", review())
        trials[parent][1]["checkpoint_work"]["events"][
            "record_background_publications"
        ] = 1
        self.assertIn("missing_captured_costs_" + arm, review())
        self.assertNotIn("no_saving_checkpoint_bytes_per_row", review())
        trials[parent][1]["checkpoint_bytes_per_row"] = 50
        self.assertIn("no_saving_checkpoint_bytes_per_row", review())

    def test_record_sharing_needs_successful_background_publication(self):
        arms = (
            "shipping",
            "record_replay",
            "record_shared",
            "record_shared_prefix",
            "record_shared_plan",
        )
        self.assertEqual(comparison_arms(False, "record_shared_plan"), arms)
        self.assertEqual(
            arm_args("record_shared"),
            arm_args("record_replay")
            + ["-e", "ANTFLY_EXPERIMENT_DENSE_REPLAY_SLICES=1"],
        )
        trials = {a: fixture(a) for a in arms[:3]}

        def report():
            return compare(trials, policy="record_shared")["arms"]["record_shared"]

        attempts = "dense replay record boundaries windows=4 records=4 items=512 apply_ns=500\n"
        sliced = "dense replay sliced apply windows=4 items=512 apply_ns=500 collect_ns=100\n"
        success = "dense replay records persisted records=4 items=512 forced=false checkpoint_yield=false\n"
        single = success.replace("records=4 items=512", "records=1 items=128")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def put(arm, source):
                path.write_text(source)
                trials[arm][1]["checkpoint_work"] = checkpoint_work(path)

            put(
                "record_replay",
                (
                    attempts.replace(
                        "windows=4 records=4 items=512", "windows=1 records=1 items=128"
                    )
                    + single
                )
                * 4,
            )
            put("record_shared", attempts + sliced)
            self.assertIn("missing_shared_publication", report()["review"])
            put(
                "record_shared",
                attempts + sliced + success.replace("forced=false", "forced=true"),
            )
            self.assertIn("missing_shared_publication", report()["review"])
            put("record_shared", attempts + sliced + success)
            value = report()
            self.assertEqual(
                4,
                value["record_publications"]["background"]["callbacks_per_publication"],
            )
            self.assertEqual(
                1,
                value["record_control_publications"]["background"][
                    "callbacks_per_publication"
                ],
            )
            self.assertNotIn("missing_shared_publication", value["review"])
            self.assertNotIn("invalid_unshared_reference", value["review"])
            self.assertNotIn("unmatched_record_publications", report()["review"])
            handoff_arms = comparison_arms(False, "record_handoff")
            self.assertEqual(handoff_arms, (*arms[:3], "record_handoff"))
            trials["record_handoff"] = fixture("record_handoff")

            def handoff_review():
                return compare(trials, policy="record_handoff")["arms"][
                    "record_handoff"
                ]["review"]

            put("record_handoff", attempts + sliced + success)
            self.assertIn("missing_checkpoint_handoff", handoff_review())
            put(
                "record_handoff",
                attempts
                + sliced
                + success.replace("checkpoint_yield=false", "checkpoint_yield=true"),
            )
            self.assertNotIn("missing_checkpoint_handoff", handoff_review())
            del trials["record_handoff"]
            put(
                "record_shared",
                attempts + sliced + success.replace("items=512", "items=513"),
            )
            self.assertIn("unmatched_record_publications", report()["review"])
            put("record_shared", attempts + sliced + success * 2)
            self.assertIn("unmatched_record_publications", report()["review"])
            put("record_replay", attempts + success)
            self.assertIn("invalid_unshared_reference", report()["review"])
            put(
                "record_shared",
                attempts + sliced + success.replace("records=4", "records=0"),
            )
            self.assertIn("invalid_record_publications", report()["review"])

    def test_capture_prefix_requires_runtime_evidence_and_matching_plan_order(self):
        arms = ("shipping", "record_replay", "record_prefix", "record_prefix_plan")
        self.assertEqual(comparison_arms(False, "record_prefix_plan"), arms)
        self.assertIn(
            "ANTFLY_EXPERIMENT_CAPTURE_SPLIT_PREFIX=1", arm_args("record_prefix")
        )
        trials = {a: fixture(a) for a in arms}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            for arm in arms[1:]:
                log.write_text(
                    "dense replay record boundaries windows=3 records=3 items=384 apply_ns=145\n"
                    + (
                        "dense split capture prefix rows=123\n"
                        if arm == "record_prefix"
                        else ""
                    )
                )
                trials[arm][1]["checkpoint_work"] = checkpoint_work(log)

        def review():
            return compare(trials, policy="record_prefix_plan")["arms"][
                "record_prefix_plan"
            ]["review"]

        self.assertIn("missing_capture_prefix", review())
        self.assertIn("missing_valid_record_plan", review())
        stats = trials["record_prefix_plan"][1]["checkpoint_work"]
        stats["events"]["capture_prefix_reports"] = 1
        stats["work"]["published.delta.page_plan_calls"] = {"total": 2}
        self.assertNotIn("missing_capture_prefix", review())
        self.assertNotIn("invalid_prefix_reference", review())
        self.assertNotIn("missing_valid_record_plan", review())
        trials["record_prefix"][0]["_ranking_proof"]["before"].reverse()
        self.assertIn("replacement_order_vs_record_prefix", review())

    def test_record_replay_isolates_page_plan_and_retains_shipping_gate(self):
        arms = ("shipping", "record_replay", "record_plan")
        self.assertEqual(comparison_arms(False, "record_plan"), arms)
        trials = {a: fixture(a) for a in arms}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "dense replay record boundaries windows=4 records=4 items=128 apply_ns=145\n"
            )
            for arm in arms[1:]:
                trials[arm][1]["checkpoint_work"] = checkpoint_work(log)

        def review():
            return compare(trials, policy="record_plan")["arms"]["record_plan"][
                "review"
            ]

        self.assertIn("missing_valid_record_plan", review())
        trials["record_plan"][1]["checkpoint_work"]["work"][
            "published.delta.page_plan_calls"
        ] = {"total": 8}
        self.assertNotIn("missing_valid_record_plan", review())
        trials["record_plan"][0]["_ranking_proof"]["before"].reverse()
        self.assertIn("replacement_order_vs_record_replay", review())
        self.assertIn("replacement_order_vs_shipping", review())
        trials["record_replay"][0]["_ranking_proof"]["before"].reverse()
        self.assertNotIn("replacement_order_vs_record_replay", review())
        self.assertIn("replacement_order_vs_shipping", review())

    def test_checkpoint_plan_requires_published_savings(self):
        self.assertEqual(
            arm_args("checkpoint_plan"),
            [
                "-e",
                "ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=1",
                "-e",
                "ANTFLY_EXPERIMENT_BROAD_POSTING_REWRITE=0",
            ],
        )
        trials = {a: fixture(a) for a in ("shipping", "checkpoint_plan")}
        for name, (_, m) in trials.items():
            m["guest_reads_per_row"] = m["reads_per_row_through_validation"] = (
                2 if name == "shipping" else 1
            )
            m["guest_write_bytes_per_row"] = m[
                "write_bytes_per_row_through_validation"
            ] = 100
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"

            def evidence(arm, calls, size, ns):
                path.write_text(
                    f"dense checkpoint patch costs quantized_lookup_ns={ns}\ndense posting checkpoint published kind=delta wal_prefix_bytes=1600 page_plan_calls={calls} page_plan_bytes={size}"
                )
                trials[arm][1]["checkpoint_work"] = checkpoint_work(path)

            def issues(calls=2, size=8192, ns=2000000):
                evidence("checkpoint_plan", calls, size, ns)
                return compare(trials, policy="checkpoint_plan")["arms"][
                    "checkpoint_plan"
                ]["review"]

            evidence("shipping", 0, 0, 4000000)
            self.assertIn("no_faster_searchable_convergence", issues())
            self.assertIn("no_checkpoint_amplification_saving", issues())
            metrics = trials["checkpoint_plan"][1]
            metrics.update(rows_per_s_through_catchup=100, checkpoint_bytes_per_row=450)
            self.assertEqual([], issues())
            metrics["completed_segment_bytes_per_row"] = 520
            self.assertIn("no_completed_segment_saving", issues())
            trials["shipping"][1]["completed_segment_bytes_per_row"] = 550
            self.assertEqual([], issues())
            del metrics["completed_segment_bytes_per_row"]
            self.assertIn("missing_completed_segment_bytes", issues())
            metrics["completed_segment_bytes_per_row"] = 520
            self.assertIn("invalid_page_plan", issues(1, 1048577))
            self.assertIn("checkpoint_policy_not_exercised", issues(0, 0))
            self.assertIn("no_quantized_lookup_saving", issues(ns=4000000))
            evidence("shipping", 1, 4096, 4000000)
            self.assertIn("contaminated_page_plan_control", issues())

    def test_refill_is_measured_against_an_active_planner(self):
        self.assertEqual(
            arm_args("planned_refill"),
            [
                *arm_args("checkpoint_plan"),
                "-e",
                "ANTFLY_EXPERIMENT_SAMPLE_POSTING_RESIDENCY=1",
                "-e",
                "ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS=1",
            ],
        )
        trials = {
            a: fixture(a) for a in ("shipping", "checkpoint_plan", "planned_refill")
        }

        def issues():
            return compare(trials, policy="planned_refill")["arms"]["planned_refill"][
                "review"
            ]

        for count, (_, m) in enumerate(trials.values()):
            m.update(
                guest_reads_per_row=3 - count,
                reads_per_row_through_validation=3 - count,
                guest_read_bytes_per_row=10,
                read_bytes_per_row_through_validation=11,
            )
            m["checkpoint_work"] = {
                "work": {"published.delta.page_plan_calls": {"total": count}}
            }
        self.assertEqual([], issues())
        trials["planned_refill"][1]["guest_read_bytes_per_row"] = 12
        self.assertIn("higher_refill_guest_read_bytes_per_row", issues())
        trials["checkpoint_plan"][1]["checkpoint_work"] = {}
        self.assertIn("missing_checkpoint_plan_control", issues())
        trials["planned_refill"][1]["checkpoint_work"] = {}
        self.assertIn("checkpoint_policy_not_exercised", issues())

    def test_node_budget_requires_bounded_publication_and_measured_savings(self):
        self.assertEqual(
            arm_args("node_budget"), ["-e", "ANTFLY_EXPERIMENT_NODE_PATCH_BUDGET=1"]
        )
        trials = {a: fixture(a) for a in ("shipping", "node_budget")}
        for name, (_, m) in trials.items():
            m["guest_reads_per_row"] = m["reads_per_row_through_validation"] = (
                2 if name == "shipping" else 1
            )
            m["guest_write_bytes_per_row"] = m[
                "write_bytes_per_row_through_validation"
            ] = 100
        candidate = trials["node_budget"][1]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            event = "dense posting checkpoint published kind=delta wal_prefix_bytes=1600 direct_node_bytes="
            path.write_text(
                "dense checkpoint patch costs node_lookup_ns=4000000\n" + event + "0"
            )
            trials["shipping"][1]["checkpoint_work"] = checkpoint_work(path)

            def issues(charge, ns=2000000):
                path.write_text(
                    f"dense checkpoint patch costs node_lookup_ns={ns}\n{event}{charge}"
                )
                candidate["checkpoint_work"] = checkpoint_work(path)
                return compare(trials, policy="node_budget")["arms"]["node_budget"][
                    "review"
                ]

            self.assertEqual([], issues(100))
            self.assertIn("invalid_node_budget", issues(101))
            self.assertIn("checkpoint_policy_not_exercised", issues(0))
            self.assertIn("no_node_lookup_saving", issues(100, 4000000))
            candidate["guest_write_bytes_per_row"] = 105
            self.assertIn("write_amplification_guest_write_bytes_per_row", issues(100))
            candidate["reads_per_row_through_validation"] = 2
            self.assertIn("no_saving_reads_per_row_through_validation", issues(100))

    def test_delta_reads_require_matching_chain_and_io_savings(self):
        self.assertEqual(
            arm_args("delta_patch_reads"),
            arm_args("patch_window") + ["-e", "ANTFLY_EXPERIMENT_DELTA_PATCH_READS=1"],
        )
        trials = {
            arm: fixture(arm)
            for arm in ("shipping", "patch_window", "delta_patch_reads")
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            for i, (_, m) in enumerate(trials.values()):
                m["guest_reads_per_row"] = m["reads_per_row_through_validation"] = 3 - i
                m["guest_read_bytes_per_row"] = m[
                    "read_bytes_per_row_through_validation"
                ] = 100
                calls = int(i == 2)
                path.write_text(
                    f"dense posting checkpoint published generation=4 sequence=9 kind=delta window_calls=1 window_entries=3 window_bytes=85000 delta_prime_calls={calls} delta_prime_bytes={calls * 16384}"
                )
                m["checkpoint_work"] = checkpoint_work(path)

        def issues():
            return compare(trials, policy="delta_patch_reads")["arms"][
                "delta_patch_reads"
            ]["review"]

        self.assertEqual(issues(), [])
        candidate = trials["delta_patch_reads"][1]
        self.assertEqual(
            arm_args("group_delta_reads"),
            arm_args("delta_patch_reads")
            + ["-e", "ANTFLY_EXPERIMENT_GROUP_DELTA_READS=1"],
        )
        from copy import deepcopy

        grouped = deepcopy(candidate)
        group_count = {"samples": 1, "total": 1}
        grouped["checkpoint_work"]["work"]["published.delta.delta_group_calls"] = (
            group_count
        )
        expanded = {
            **trials,
            "group_delta_reads": (fixture("group_delta_reads")[0], grouped),
        }

        def grouped_issues():
            return compare(expanded, policy="group_delta_reads")["arms"][
                "group_delta_reads"
            ]["review"]

        self.assertIn(
            "no_saving_guest_reads_per_row_vs_delta_patch_reads", grouped_issues()
        )
        grouped["guest_reads_per_row"] = grouped["reads_per_row_through_validation"] = (
            0.75
        )
        self.assertEqual(grouped_issues(), [])
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "server.log"
            log.write_text(
                "dense posting checkpoint published generation=4 sequence=9 kind=delta delta_prime_calls=1 delta_prime_bytes=4096 delta_group_calls=2\n"
                "dense posting checkpoint published generation=5 sequence=10 kind=delta delta_prime_calls=9 delta_prime_bytes=49152 delta_group_calls=0\n"
            )
            self.assertEqual(checkpoint_work(log)["events"]["invalid_delta_prime"], 1)
        group_count["total"] = 2
        self.assertIn("invalid_grouped_delta_counters", grouped_issues())
        group_count["total"] = 0
        self.assertIn("checkpoint_policy_not_exercised", grouped_issues())
        candidate["guest_reads_per_row"] = 2
        self.assertIn("no_saving_guest_reads_per_row_vs_patch_window", issues())
        candidate["guest_read_bytes_per_row"] = 106
        self.assertIn("excess_delta_prime_read_bytes", issues())
        candidate["guest_read_bytes_per_row"] = 100
        del candidate["read_bytes_per_row_through_validation"]
        self.assertIn("excess_delta_prime_read_bytes", issues())
        trials["patch_window"][1]["checkpoint_work"]["work"][
            "published.delta.delta_prime_calls"
        ]["total"] = 1
        self.assertIn("primed_delta_control", issues())
        candidate["checkpoint_work"]["work"]["published.delta.delta_prime_bytes"][
            "total"
        ] = 262145
        self.assertIn("invalid_delta_prime_counters", issues())

    def test_patch_window_requires_committed_group_reads(self):
        self.assertEqual(
            arm_args("patch_window"), ["-e", "ANTFLY_EXPERIMENT_PATCH_WINDOW=1"]
        )
        trials = {a: fixture(a) for a in ("shipping", "patch_window")}
        for arm, (_, metrics) in trials.items():
            metrics["guest_reads_per_row"] = 1 if arm == "shipping" else 0.5
            metrics["reads_per_row_through_validation"] = (
                2 if arm == "shipping" else 1.5
            )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "server.log"
            event = (
                "dense posting checkpoint published generation=4 sequence=9 kind=delta"
            )
            path.write_text(event)
            trials["shipping"][1]["checkpoint_work"] = checkpoint_work(path)
            for used, size, accepted in (
                (1, 100, False),
                (2, 1048577, False),
                (3, 85000, True),
            ):
                path.write_text(
                    f"{event} window_calls=1 window_entries={used} window_bytes={size}"
                )
                trials["patch_window"][1]["checkpoint_work"] = checkpoint_work(path)
                report = compare(trials, policy="patch_window")["arms"]["patch_window"]
                self.assertEqual(
                    report["review"],
                    [] if accepted else ["checkpoint_policy_not_exercised"],
                )

        trials["patch_window"][1]["reads_per_row_through_validation"] = 2
        self.assertIn(
            "no_saving_reads_per_row_through_validation",
            compare(trials, policy="patch_window")["arms"]["patch_window"]["review"],
        )

    def test_threshold(self):
        m = self.inputs["incremental"][1]
        m["tail_rows_per_s"] = 95
        m["warm_after"]["8"]["ms"]["p95"] = 21
        self.assertEqual(
            compare(self.inputs)["arms"]["incremental"]["review"],
            ["tail_rows_per_s", "warm_p95_8"],
        )

    def test_diagnostic_incomplete(self):
        r, m = self.inputs["shipping"]
        r["complete"] = False
        m["skips"] = 1
        m["progress"]["distinct_rank_one_ahead_of_checkpoint"] = 0
        m["ordered_sha256"] = "other"
        arms = compare(self.inputs)["arms"]
        self.assertEqual(
            arms["shipping"]["review"], ["serving", "no_precheckpoint_witness"]
        )
        self.assertEqual(arms["candidate"]["review"], ["ranking_changed"])

    def test_drain_does_not_prove_concurrent_progress(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "progress.jsonl"
            records = []
            for t, rows, seq in [
                (10, 100000, 0),
                (20, 200000, 0),
                (40, 300000, 0),
                (60, 300000, 300000),
            ]:
                records.append(
                    {
                        "table": "replacement",
                        "rows": rows,
                        "elapsed": t,
                        "dense": {
                            "total_indexed": seq,
                            "dense_posting_frontier": {"searchable": seq},
                        },
                        "text": {"total_indexed": rows},
                        "serving": {},
                        "serving_completed": {"slots": 10, "errors": 0, "skips": 1},
                    }
                )
            records[-1]["phase"] = "drain"

            def result():
                path.write_text("".join(json.dumps(r) + "\n" for r in records))
                return source_progress(path, 4096, 300000)

            progress = result()
            self.assertEqual(
                progress["samples_with_serving_and_searchable_progress"], 0
            )
            phases = progress["indexing"]
            self.assertEqual(
                phases["ingestion"]["dense"]["longest_flat_with_backlog_s"], 30
            )
            self.assertEqual(phases["tail"]["dense"]["final_backlog"], 300000)
            self.assertEqual(
                phases["ingestion"]["text"]["indexed_rows_per_s"], 200000 / 30
            )
            self.assertEqual(phases["drain"]["dense"]["indexed_rows_per_s"], 15000)
            self.assertEqual(phases["drain"]["dense"]["skips"], 1)
            for rec, row in zip(records, [128, 256, 256, 384]):
                rec["probe"] = {"row": row, "rank": 1}
                rec["dense"]["dense_vector_projection_pending"] = True
                rec["dense"]["dense_posting_frontier"]["searchable"] = None
            observed = result()
            self.assertEqual(observed["uncertified_projection_pending"], 4)
            self.assertEqual(observed["serving_windows_with_new_rank_one_witness"], 1)
            self.assertEqual(
                observed["uncertified_windows_with_new_rank_one_witness"], 1
            )
            self.assertEqual(
                observed["samples_with_serving_and_searchable_progress"], 0
            )
            records[1]["serving_completed"]["skips"] = 10
            self.assertEqual(result()["serving_windows_with_new_rank_one_witness"], 0)
            records[1]["serving_completed"]["skips"] = 1
            for rec in records:
                rec.pop("probe")
                rec["dense"].pop("dense_vector_projection_pending")
                rec["dense"]["dense_posting_frontier"]["searchable"] = rec["dense"][
                    "total_indexed"
                ]
            records[1]["dense"]["dense_posting_frontier"]["searchable"] = 1
            self.assertEqual(
                result()["samples_with_serving_and_searchable_progress"], 1
            )
            for value in (None, 1):
                records[1]["dense"]["total_indexed"] = value
                info = result()["indexing"]["ingestion"]["dense"]
                self.assertEqual(info["invalid_intervals"], 2 if value is None else 1)
                self.assertFalse(info["longest_flat_with_backlog_s"])

    def test_layout_shrinks_independently_of_sequence_watermarks(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "progress.jsonl"
            records = []
            for n in (3, 2, 1):
                frontier = dict.fromkeys(
                    ("durable", "applied", "searchable", "consolidated"), 12
                )
                frontier["layout"] = dict(
                    segments=n,
                    overlay_depth=n - 1,
                    debt_leaves=n - 1,
                    debt_chunks=n - 1,
                    debt_runs=n - 1,
                )
                records.append(
                    dict(
                        table="replacement",
                        phase="drain",
                        text={},
                        serving={},
                        serving_completed=dict(slots=1, errors=0, skips=0),
                        dense=dict(
                            dense_replay_target_sequence=12,
                            dense_posting_frontier=frontier,
                        ),
                    )
                )

            def regressions():
                path.write_text("".join(json.dumps(r) + "\n" for r in records))
                return source_progress(path, 4096)["frontier_regressions"]

            self.assertEqual(regressions(), 0)
            last = records[-1]["dense"]
            last["dense_replay_target_sequence"] -= 1
            for key in ("durable", "applied", "searchable", "consolidated"):
                last["dense_posting_frontier"][key] -= 1
            self.assertEqual(regressions(), 5)
            last["dense_posting_frontier"]["layout"]["segments"] = 0
            with self.assertRaisesRegex(ValueError, "inconsistent posting layout"):
                regressions()

    def test_primary_target_can_lead_synced_postings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "progress.jsonl"
            records = []
            for target, seq in ((116, 0), (129, None), (129, 129)):
                records.append(
                    {
                        "phase": "drain",
                        "table": "replacement",
                        "dense": {
                            "dense_replay_target_sequence": target,
                            "dense_posting_frontier": {
                                "searchable": seq,
                                "durable": seq,
                            },
                        },
                        "serving_completed": {"slots": 10, "errors": 0, "skips": 0},
                        "text": {"replay_applied_sequence": seq},
                        "serving": {},
                    }
                )
            path.write_text("".join(json.dumps(r) + "\n" for r in records))
            result = source_progress(path, 4096)
            self.assertEqual(result["peak_target_searchable_gap"], 116)
            self.assertEqual(result["unknown_source_gap"], 1)
            self.assertEqual(result["final_searchable"], 129)
            self.assertEqual(result["active_unready_samples"], 3)
            self.assertEqual(result["samples_with_serving_and_searchable_progress"], 0)
