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
from unittest.mock import patch

import vdb_revisions as rev
from vdb_scale import MATCHED_LIMITS


class Revisions(unittest.TestCase):
    def test_release_limits_are_strict_and_independent(self):
        trial = {
            "warm_after": {k: {"ms": {"p95": 49.99}} for k in ("1", "8")},
            "writes_ms": {"p95": 499.99},
            "document_s": 1.999,
        }
        self.assertFalse(any(rev.absolute_latency_limits(trial).values()))
        for record, key, limit, expected in (
            (trial["warm_after"]["1"]["ms"], "p95", 50, "warm_latency"),
            (trial["warm_after"]["8"]["ms"], "p95", 50, "warm_latency_8"),
            (trial["writes_ms"], "p95", 500, "write_latency"),
            (trial, "document_s", 2, "restart_latency"),
        ):
            old = record[key]
            record[key] = limit
            self.assertEqual(
                [expected],
                [k for k, v in rev.absolute_latency_limits(trial).items() if v],
            )
            record[key] = old

    def setUp(self):
        self.base = {
            "rows": 1250000,
            "initial_rows": 1000000,
            "arm": "shipping",
            "flags": [],
            "preload": 65536,
            "batch": 128,
            "binary_sha256": "old",
            "driver_sha256": "driver",
            "input_manifest_sha256": "input",
            "oracle_sha256": "oracle",
            "seed_sha256": "seed",
            "ordered_sha256": "ranking",
            "acknowledged": 250000,
            "read_cap": {
                "initial": dict(
                    device="253:16", path="/dev/vdb", riops=300, **MATCHED_LIMITS
                )
            },
        }
        self.pr = {**self.base, "binary_sha256": "new"}

    def test_probe_comparison_is_diagnostic_and_requires_actual_lane(self):
        base = dict(
            self.base,
            ingestion_s=100,
            catchup_s=50,
            complete=True,
            skips=0,
            errors=0,
            arrivals=300,
            _ranking_proof={"before": ["same"], "after": ["same"]},
        )
        async_run = dict(base, async_witness=True, ingestion_s=50, catchup_s=100)

        def metrics(r, lane):
            timing = {
                lane: {"vector_probe": 40},
                "vector_probe_writes": {
                    "writes_overlapping": int(r is async_run),
                    "writes_fully_inside": 0,
                    "writes_completed_by_probe_end": 0,
                },
            }
            return (
                r,
                {
                    "source_progress": {"driver_timing": timing},
                    "rows_per_s": 250000 / r["ingestion_s"],
                    "rows_per_s_through_catchup": 250000 / 150,
                    "checkpoint_bytes_per_row": 123,
                },
            )

        def compare():
            return rev.compare_probes("sync", "async", "a" * 40)

        with (
            patch.object(
                rev,
                "receipt",
                side_effect=lambda path, sha: base if path == "sync" else async_run,
            ),
            patch.object(rev, "read") as read,
        ):
            sync = metrics(base, "by_operation_s")
            read.side_effect = [sync, metrics(async_run, "independent_operations_s")]
            report = compare()
            self.assertTrue(report["diagnostic_only"])
            self.assertEqual(
                report["async_over_sync"], {"rows_s": 2, "searchable_rows_s": 1}
            )
            self.assertEqual(
                report["seconds_saved"],
                {"ingestion_s": 50, "catchup_s": -50, "elapsed_to_searchable_s": 0},
            )
            self.assertEqual(report["sync"]["probe_fraction_of_ingestion"], 0.4)
            self.assertTrue(report["observed_write_overlap"])
            independent = metrics(async_run, "independent_operations_s")
            independent[1]["source_progress"]["driver_timing"]["vector_probe_writes"][
                "writes_overlapping"
            ] = 0
            read.side_effect = [sync, independent]
            result = compare()
            self.assertFalse(result["observed_write_overlap"])
            self.assertEqual(result["async_write_progress"], "no_overlap")
            self.assertEqual(
                report["async_write_progress"], "overlap_without_completion"
            )
            overlap = independent[1]["source_progress"]["driver_timing"][
                "vector_probe_writes"
            ]
            overlap.update(writes_overlapping=1, writes_completed_by_probe_end=1)
            read.side_effect = [sync, independent]
            self.assertEqual(compare()["async_write_progress"], "prior_write_completed")
            overlap["writes_fully_inside"] = 1
            read.side_effect = [sync, independent]
            self.assertEqual(compare()["async_write_progress"], "completed_inside")
            self.assertTrue(report["ranking_match"])
            for before, after, reason in (
                ("other", "other", "stable_in_both_but_different"),
                ("same", "other", "changed_on_either_restart"),
                ("other", "same", "changed_on_either_restart"),
            ):
                async_run["_ranking_proof"] = {"before": [before], "after": [after]}
                read.side_effect = [sync, independent]
                with self.assertRaisesRegex(ValueError, "changed replacement"):
                    compare()
                read.side_effect = [sync, independent]
                diagnostic = rev.compare_probes(
                    "sync", "async", "a" * 40, report_drift=True
                )
                self.assertFalse(diagnostic["ranking_match"])
                self.assertEqual(diagnostic["replacement_drift"][reason], 1)
                self.assertEqual(diagnostic["seconds_saved"], report["seconds_saved"])
                self.assertNotIn("other", str(diagnostic))
            async_run["_ranking_proof"] = {}
            read.side_effect = [sync, independent]
            with self.assertRaisesRegex(ValueError, "missing ranking"):
                rev.compare_probes("sync", "async", "a" * 40, report_drift=True)
            async_run["_ranking_proof"] = base["_ranking_proof"]
            async_run["acknowledged"] -= 1
            with self.assertRaisesRegex(ValueError, "partial probe"):
                compare()
            async_run["acknowledged"] += 1
            read.side_effect = [sync, metrics(async_run, "by_operation_s")]
            with self.assertRaisesRegex(ValueError, "probe timing"):
                compare()
            async_run["binary_sha256"] = "different"
            with self.assertRaisesRegex(ValueError, "different probe controls"):
                compare()
            with self.assertRaisesRegex(ValueError, "different trial settings"):
                rev.check_pair(base, async_run)

    def test_read_iops_is_part_of_the_baseline(self):
        def at(r, rate):
            cap = dict(r["read_cap"]["initial"], riops=rate)
            return dict(r, read_cap={"initial": cap})

        for rate in (3000, 6000):
            rev.check_pair(at(self.base, rate), at(self.pr, rate))
            with self.assertRaisesRegex(ValueError, "different trial settings"):
                rev.check_pair(at(self.base, rate), at(self.pr, 9000 - rate))
        for rate in (0, 300.0, 12000):
            with self.assertRaisesRegex(ValueError, "invalid VM limits"):
                rev.check_pair(at(self.base, rate), at(self.pr, rate))

    def test_shipping_against_shipping(self):
        rev.check_pair(self.base, self.pr)
        for field in (
            "driver_sha256",
            "ordered_sha256",
            "oracle_sha256",
            "batch",
            "profile_scans",
            "seed_sha256",
        ):
            with self.subTest(field=field), self.assertRaises(ValueError):
                rev.check_pair(self.base, {**self.pr, field: "changed"})
        with self.assertRaisesRegex(ValueError, "same-binary"):
            rev.check_pair(self.base, self.base)

    def test_short_replay_seal_never_becomes_a_timed_control(self):
        with tempfile.TemporaryDirectory() as tmp:
            trial = Path(tmp)
            binary = trial / "binary"
            driver = trial / "driver"
            binary.write_bytes(b"binary")
            driver.write_bytes(b"driver")
            r = dict(
                self.base,
                binary_sha256=rev.digest(binary),
                driver_sha256=rev.digest(driver),
                diagnostic_only=True,
                replay_probe=True,
                rows=1016384,
                complete=False,
                probe_queries=32,
                acknowledged=16384,
                async_witness=True,
                checkpoints={},
            )
            (trial / "server.log").touch()
            (trial / "summary.json").write_text(json.dumps(r))
            archive = trial / "sealed"
            args = trial, archive, "a" * 40, binary, driver
            with self.assertRaisesRegex(ValueError, "diagnostic cannot"):
                rev.capture(*args)
            with self.assertRaisesRegex(ValueError, "unfinished"):
                rev.capture(*args, replay_probe=True)
            (trial / "progress.jsonl").write_text("{}")
            rev.capture(*args, replay_probe=True)
            self.assertEqual(
                rev.checked(archive)["identity"]["diagnostic"], "replay_probe"
            )
            with self.assertRaisesRegex(ValueError, "timed trial"):
                rev.receipt(archive, "a" * 40)

    def test_archive_binds_driver_binary_and_revision(self):
        with tempfile.TemporaryDirectory() as tmp:
            trial = Path(tmp)
            archive = trial / "sealed"
            driver = trial / "driver"
            binary = trial / "server"
            binary.write_bytes(b"binary")
            driver.write_bytes(b"driver")
            r = {
                **self.base,
                "binary_sha256": rev.digest(binary),
                "driver_sha256": rev.digest(driver),
            }
            (trial / "summary.json").write_text(json.dumps(r))
            (trial / "server.log").touch()
            with self.assertRaisesRegex(ValueError, "wrong artifact"):
                rev.capture(trial, archive, "a" * 40, driver, binary)
            rev.capture(trial, archive, "a" * 40, binary, driver)
            self.assertEqual(r, rev.receipt(archive, "a" * 40))
            with self.assertRaisesRegex(ValueError, "wrong artifact"):
                rev.receipt(archive, "b" * 40)

    def test_startup_failure_cannot_supply_a_timed_baseline(self):
        with tempfile.TemporaryDirectory() as tmp:
            trial = Path(tmp)
            archive = trial / "diagnostic"
            binary, driver = trial / "binary", trial / "driver"
            binary.write_bytes(b"binary")
            driver.write_bytes(b"driver")
            args = (trial, archive, "a" * 40, binary, driver)
            r = dict(
                arm="shipping",
                flags=rev.arm_args("shipping"),
                complete=False,
                acknowledged=0,
                seed_sha256="b" * 64,
                binary_sha256=rev.digest(binary),
                driver_sha256=rev.digest(driver),
            )
            (trial / "summary.json").write_text(json.dumps(r))
            log = trial / "server.log"
            log.touch()
            with self.assertRaisesRegex(ValueError, "missing timing preflight"):
                rev.capture(*args)
            with self.assertRaisesRegex(ValueError, "missing startup"):
                rev.capture(*args, startup_failure=True)
            log.write_text("standalone startup failed step=local_metadata_init")
            progress = trial / "progress.jsonl"
            progress.touch()
            with self.assertRaisesRegex(ValueError, "before timing"):
                rev.capture(*args, startup_failure=True)
            progress.unlink()
            rev.capture(*args, startup_failure=True)
            self.assertEqual(rev.checked(archive)["identity"]["seed"], r["seed_sha256"])
            with self.assertRaisesRegex(ValueError, "expected a timed trial"):
                rev.receipt(archive, "a" * 40)

    def test_single_arm_passes_keep_early_tail_and_validate_summary(self):
        from vdb_scale import summary

        raw = [1100] * 32 + [406] * 32 + [22] * 64
        wave = {"ordered_ms": raw, "ms": summary(raw)}
        result = rev.warm_passes(rev.warm_samples(wave, 4))
        self.assertEqual(
            [p["ms"]["p95"] for p in result["passes"]], [1100, 406, 22, 22]
        )
        self.assertEqual(result["positions_slow_multiple_passes"], 32)
        wave["ms"] = summary(raw[-64:])
        with self.assertRaisesRegex(ValueError, "invalid paired warm samples"):
            rev.warm_samples(wave, 4)

    def test_cross_revision_has_no_implied_consolidation(self):
        from vdb_scale import summary

        def fixture(ms):
            timing = [ms] * 128
            cut = {
                "target": 7,
                "consolidated": 7,
                "searchable": 7,
                "layout": dict(
                    segments=2,
                    overlay_depth=0,
                    debt_leaves=0,
                    debt_chunks=0,
                    debt_runs=0,
                ),
            }
            return {
                "start": cut,
                "end": dict(cut),
                "ordered_ms": timing,
                "ms": summary(timing),
            }

        base = {"replacement_warm": fixture(20)}
        candidate = {"replacement_warm": fixture(21)}
        base["replacement_warm"]["end"].pop("consolidated")
        evidence = rev.warm_evidence(base, candidate)
        self.assertFalse(evidence["replacement"]["base_consolidated"])
        self.assertTrue(evidence["replacement"]["candidate_consolidated"])
        self.assertFalse(evidence["replacement"]["candidate_verified_scans"])
        wave = candidate["replacement_warm"]
        for boundary in ("start", "end"):
            wave[boundary]["layout"] = dict(
                wave[boundary]["layout"], checkpoint_generation=12, scan_verified=True
            )
        self.assertTrue(rev.consolidated_wave(wave, require_scan_proof=True))
        # Same source, same number of segments, different publication.
        wave["end"]["layout"]["checkpoint_generation"] = 13
        self.assertFalse(rev.consolidated_wave(wave))
        for boundary in ("start", "end"):
            wave[boundary]["layout"].update(
                checkpoint_generation=13, scan_verified=False
            )
        self.assertFalse(rev.consolidated_wave(wave))
        wave["start"]["layout"]["scan_verified"] = True
        self.assertFalse(rev.consolidated_wave(wave))
        self.assertEqual(evidence["replacement"]["decision"], "inconclusive")
        self.assertEqual(evidence["reopened"]["decision"], "unmeasured")
        candidate["replacement_warm"]["end"].pop("layout")
        self.assertFalse(
            rev.warm_evidence(base, candidate)["replacement"]["candidate_consolidated"]
        )
        candidate["replacement_warm"] = fixture(22)
        self.assertEqual(
            rev.warm_evidence(base, candidate)["replacement"]["decision"], "regression"
        )

    def test_full_ingestion_without_convergence_preserves_the_other_base(self):
        stalled = dict(self.base, complete=False, drain_outcome="deadline")
        diagnosis = dict(
            acknowledged=250000,
            ingestion_s=1600,
            rows_per_s=156.25,
            observed_drain_s=7195,
            drain_outcome="deadline",
            drain_budget_s=7200,
            last_dense_rows=1063232,
            last_backlog_rows=186768,
            serving_phases={},
            io_through_last_sample={},
            checkpoint_work={"wal_rejections": {"repeated": 11}},
        )
        runs = {"m": stalled, "r": stalled, "p": self.pr}
        with (
            patch.object(rev, "receipt", side_effect=lambda path, sha: runs[path]),
            patch.object(rev, "diagnose", return_value=diagnosis) as diagnose,
            patch.object(rev, "read", return_value=(self.pr, {})),
            patch.object(
                rev,
                "performance",
                return_value=dict(
                    passed=True,
                    warm_consolidated={"replacement": True, "reopened": False},
                    replacement_p95_ms=49,
                    reopened_p95_ms=100,
                    progress_review=[],
                    latency_failures=[],
                    errors=0,
                    skips=0,
                    watchdogs=0,
                    recovery_audit={"documents": 1250000},
                ),
            ) as metrics,
        ):
            report = rev.compare_bases("m", "1", "r", "2", "p", "3")
            self.assertEqual(report["decision"], "inconclusive")
            self.assertEqual(diagnose.call_count, 2)
            main = report["comparisons"]["main"]
            self.assertEqual(main["base"]["observed_drain_s"], 7195)
            self.assertEqual(main["base"]["wal_rejections"]["repeated"], 11)
            self.assertNotIn("faster_searchable_convergence", main)
            metrics.return_value["replacement_p95_ms"] = 50
            report = rev.compare_bases("m", "1", "r", "2", "p", "3")
            self.assertEqual(report["decision"], "fail")
            self.assertIn("main:replacement_warm_latency", report["failed"])
            self.assertNotIn("main:reopened_warm_latency", report["failed"])
            metrics.return_value.update(skips=1, latency_failures=["write_latency"])
            report = rev.compare_bases(
                "m", "1", "r", "2", "p", "3", require_vector_audit=True
            )
            self.assertEqual(report["decision"], "fail")
            self.assertIn("main:serving_or_recovery", report["failed"])
            self.assertIn("v0.3.x:write_latency", report["failed"])
            self.assertIn("main:vector_audit", report["inconclusive"])
            runs["p"] = dict(self.pr, complete=False, drain_outcome="deadline")
            report = rev.compare_bases("m", "1", "r", "2", "p", "3")
            self.assertIn("main:pr_drain_deadline", report["failed"])
            self.assertEqual(report["decision"], "fail")
            runs["p"]["catchup_s"] = 1
            with self.assertRaises(ValueError):
                rev.compare("m", "1", "p", "3")

    def test_both_bases_require_convergence_and_ordered_recovered_results(self):
        success = {
            "diagnostic_only": False,
            "both_valid": True,
            "ordered_equal": True,
            "faster_searchable_convergence": True,
            "ingestion_within_budget": True,
            "lower_checkpoint_bytes_per_row": True,
            "consolidation_proven_on_both": True,
            "candidate_scans_verified": True,
            "warm_latency_evidence": "pass",
            "base": {"checkpoint_bytes_per_row": 5, "progress_review": []},
            "pr": {
                "passed": True,
                "watchdogs": 0,
                "errors": 0,
                "skips": 0,
                "checkpoint_bytes_per_row": 3,
                "completed_segment_bytes_per_row": 4,
                "recovery_audit": {"documents": 1250000},
                "latency_failures": [],
                "progress_review": [],
                "warm_consolidated": {"replacement": True, "reopened": True},
                "replacement_p95_ms": 49.99,
                "reopened_p95_ms": 49.99,
            },
        }
        for changes, expected in (
            ({}, "pass"),
            ({"diagnostic_only": True}, "inconclusive"),
            ({"faster_searchable_convergence": False}, "fail"),
            ({"ordered_equal": False}, "fail"),
            ({"lower_checkpoint_bytes_per_row": False}, "fail"),
            (
                {"pr": {**success["pr"], "completed_segment_bytes_per_row": 6}},
                "inconclusive",
            ),
            (
                {
                    "base": {**success["base"], "completed_segment_bytes_per_row": 6},
                    "pr": {**success["pr"], "completed_segment_bytes_per_row": 6},
                },
                "fail",
            ),
            ({"consolidation_proven_on_both": False}, "inconclusive"),
            (
                {
                    "consolidation_proven_on_both": False,
                    "pr": {**success["pr"], "reopened_p95_ms": 50},
                },
                "fail",
            ),
            ({"warm_latency_evidence": "inconclusive"}, "inconclusive"),
            ({"warm_latency_evidence": "regression"}, "fail"),
            (
                {
                    "warm_latency_evidence": "regression",
                    "consolidation_proven_on_both": False,
                },
                "inconclusive",
            ),
            ({"pr": {**success["pr"], "recovery_audit": None}}, "inconclusive"),
            ({"pr": {**success["pr"], "progress_review": ["probe_errors"]}}, "fail"),
            (
                {"pr": {**success["pr"], "progress_review": ["frontier_regressions"]}},
                "fail",
            ),
            (
                {
                    "pr": {
                        **success["pr"],
                        "progress_review": ["no_concurrent_progress_sample"],
                    }
                },
                "inconclusive",
            ),
            (
                {"base": {**success["base"], "progress_review": ["probe_errors"]}},
                "inconclusive",
            ),
            (
                {"pr": {**success["pr"], "latency_failures": ["restart_latency"]}},
                "fail",
            ),
            ({"pr": {**success["pr"], "replacement_p95_ms": 50}}, "fail"),
            ({"pr": {**success["pr"], "reopened_p95_ms": 50}}, "fail"),
            ({"both_valid": False, "pr": {**success["pr"], "skips": 1}}, "fail"),
        ):
            with (
                self.subTest(changes=changes),
                patch.object(
                    rev, "compare", side_effect=[success, {**success, **changes}]
                ),
            ):
                self.assertEqual(
                    rev.compare_bases("a", "1", "b", "2", "p", "3")["decision"],
                    expected,
                )
        legacy = {
            **success,
            "pr": {
                **success["pr"],
                "completed_segment_bytes_per_row": None,
                "recovery_audit": {"documents": 1250000, "vectors": 1250000},
            },
        }
        with patch.object(rev, "compare", return_value=legacy):
            result = rev.compare_bases(
                "a", "1", "b", "2", "p", "3", require_vector_audit=True
            )
            self.assertIn("main:segment_output", result["inconclusive"])
        with patch.object(
            rev, "compare", return_value={**success, "candidate_scans_verified": False}
        ):
            final = rev.compare_bases(
                "a", "1", "b", "2", "p", "3", require_vector_audit=True
            )
            self.assertIn("main:scan_coverage", final["inconclusive"])
        for vectors in (0, 1249999, 1250000):
            audit = {"documents": 1250000, "vectors": vectors}
            report = {**success, "pr": {**success["pr"], "recovery_audit": audit}}
            with patch.object(rev, "compare", return_value=report):
                final = rev.compare_bases(
                    "a", "1", "b", "2", "p", "3", require_vector_audit=True
                )
            self.assertEqual(final["required_recovery_audit"], "vectors")
            self.assertEqual(
                final["decision"], "pass" if vectors == 1250000 else "inconclusive"
            )
            if vectors != 1250000:
                self.assertIn("v0.3.x:vector_audit", final["inconclusive"])
        with self.assertRaises(ValueError):
            rev.compare_bases("a", "1", "b", "1", "p", "3")

    def test_gate(self):
        m = {
            "ingestion_rows_s": 100,
            "searchable_rows_s": 90,
            "warm_p95_ms": 20,
            "replacement_p95_ms": 19,
            "reopened_p95_ms": 21,
            "passed": True,
            "watchdogs": 0,
            "errors": 0,
            "skips": 0,
        }
        with (
            patch.object(rev, "receipt", side_effect=[self.base, self.pr]),
            patch.object(
                rev,
                "read",
                side_effect=[
                    (
                        {"_ranking_proof": {"before": [x], "after": [x]}},
                        {"effort_sweep": {}},
                    )
                    for x in (1, 2)
                ],
            ),
            patch.object(
                rev,
                "performance",
                side_effect=[
                    m,
                    {**m, "skips": 1, "warm_p95_ms": 21, "ingestion_rows_s": 95},
                ],
            ),
        ):
            result = rev.compare(Path("a"), "a", Path("b"), "b")
        self.assertEqual(
            result["replacement_drift_vs_base"]["stable_in_both_but_different"], 1
        )
        for k in (
            "steady_state_within_budget",
            "ingestion_within_budget",
            "ordered_equal",
            "both_valid",
        ):
            self.assertFalse(result[k])
