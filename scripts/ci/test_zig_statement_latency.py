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

"""Synthetic offline checks for statement latency diagnostics."""

import io
import json
import runpy
import sys
import tempfile
import unittest
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

script = runpy.run_path(str(Path(__file__).with_name("zig-statement-latency.py")))
diagnose = script["diagnose"]


def receipt(batch, ns):
    return dict(
        batch=batch,
        rows=24 if batch % 2 else 120,
        status="committed",
        ack_ns=ns - 100,
        confirmed_ns=ns,
    )


def reads():
    normal = dict(admission=[1] * 900, delivery=[2] * 900, client=[3] * 900)
    # Five forced replies were slow in admission. Five others were slow
    # only during validation. Each subgroup is 0.5% of the observed mix.
    forced = dict(
        admission=[1] * 90 + [20] * 5 + [1] * 5,
        delivery=[2] * 90 + [21] * 5 + [2] * 5,
        client=[3] * 90 + [22] * 5 + [105] * 5,
    )
    return dict(
        receipts=[],
        completed=1000,
        read_samples_ns={"normal/materialized_temporal": normal, "forced/scan": forced},
    )


def native_manifest(series=False):
    fixture = runpy.run_path(
        str(Path(__file__).with_name("test_zig_statement_compare.py"))
    )["release_report"]
    order = ["main", "fresh", "fresh", "main"]
    if series:
        order.extend(["fresh", "main"])
    manifest = dict(
        base_commit="base",
        candidate="candidate",
        build_verified=True,
        sources_verified_after=True,
        measured_all_arms=True,
        complete=True,
        release_series=series,
        size="release",
        layout="skewed",
        workload="concurrent",
        data_control_tick_ms=5,
        unique_documents=False,
        reader_period_ms=100,
        order=order,
        runs=[],
    )
    for i, arm in enumerate(order):
        report = fixture("fresh", rounds=1200, paced=True, read_clocks=series)
        elapsed = 10_000_000_000 - i * 1_000_000
        for samples in report["read_samples_ns"].values():
            n = len(samples["client"])
            samples["start"] = [j % 100 * 100_000_000 for j in range(n)]
            samples["delivery"] = list(samples["client"])
            if series:
                samples["advanced"] = [t >= 10**9 for t in samples["start"]]
        if series:
            overlap = {"normal/materialized_temporal": 270, "forced/scan": 90}
            report["replacement_overlap"] = dict(
                delivered=overlap, advanced=overlap.copy()
            )
        # A one-second outlier falls above the whole-run p99. Add drift
        # only to 24-row writes and vary the main baseline on each repeat.
        for receipt in report["receipts"]:
            j = receipt["batch"] - 1
            end = 10**9 + j * (elapsed - 10**9) // 1199
            ms = 1 + i + ((j // 200) / 10 if j % 2 == 0 else 0)
            ns = round(ms * 1e6) if j else 10**9
            receipt.update(start_ns=end - ns, confirmed_ns=ns)
        # This run deliberately changes the receipt cadence. Rebuild the
        # per-route counts at those confirmation boundaries, including reads
        # which are still draining when the writer stops.
        for key, route in report["revision_progress"]["by_route"].items():
            start = 0
            for window in route["windows"]:
                last = report["receipts"][window["through_batch"] - 1]
                end = last["start_ns"] + last["confirmed_ns"]
                count = sum(
                    start <= t < end for t in report["read_samples_ns"][key]["start"]
                )
                window["worst_gap_revisions_per_reply"]["samples"] = count
                window["shard_gap_revisions"]["samples"] = count * 16
                start = end
        report.update(
            writer_seconds=elapsed / 1e9,
            seconds=elapsed / 1e9,
            confirmed_batches_s=1200 * 1e9 / elapsed,
        )
        report["writer_window"].update(correct=400, correct_reads_s=400 * 1e9 / elapsed)
        report["p99_observations"] = script["runner"]["p99_observations"](report)
        manifest["runs"].append(
            dict(
                index=i,
                arm=arm,
                commit="base" if arm == "main" else "candidate",
                exit_code=0,
                compiler_overlap=False,
                metrics=report,
            )
        )
    return manifest


class LatencyTests(unittest.TestCase):
    def test_cli_compares_adjacent_runs_and_separates_drift_by_size(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "manifest.json"
            path.write_text(json.dumps(native_manifest(series=True)))
            output = io.StringIO()
            with (
                patch.object(sys, "argv", ["latency", "--compare", str(path)]),
                redirect_stdout(output),
            ):
                script["main"]()
            result = json.loads(output.getvalue())
        self.assertEqual(result["performance_review"], "pending")
        self.assertEqual(result["issues"], [])
        self.assertTrue(
            all(not r["issues"] for r in result["runs"]),
            [r["issues"] for r in result["runs"]],
        )
        pairs = result["pairs"]
        self.assertEqual(
            [(p["candidate"], p["main"]) for p in pairs], [(1, 0), (2, 3), (4, 5)]
        )
        for pair, expected in zip(pairs, (1, -1, -1), strict=True):
            diff = pair["candidate_minus_main"]
            self.assertEqual(diff["p99_ms"]["confirmed_commit"]["delta"], expected)
            self.assertEqual(diff["p99_ms"]["acquisition"]["delta"], 0)
            for rate in ("confirmed_batches_s", "correct_reads_s"):
                self.assertGreater(expected * diff["throughput"][rate]["percent"], 0)
        run = result["runs"][0]
        self.assertEqual(
            run["tails"]["confirmed_commit"], dict(n=1200, max_ms=1000, at_least_1s=1)
        )
        self.assertEqual(
            [w["first"] for w in run["windows"]], [1, 201, 401, 601, 801, 1001]
        )
        self.assertEqual(run["last_minus_first_ms"]["commit_24"]["p99_ms"], 0.5)
        self.assertEqual(run["last_minus_first_ms"]["commit_120"]["p50_ms"], 0)
        self.assertIsNone(run["windows"][0]["clocks"]["exact"]["p99_ms"])

    def test_drained_outlier_counts_for_latency_only(self):
        report = native_manifest(series=True)
        metrics = report["runs"][0]["metrics"]
        # The last scan starts 0.1 s before the last receipt. Its one-second
        # response is outside the writer interval and above the p99 rank.
        metrics["read_samples_ns"]["forced/scan"]["client"][-1] = 10**9
        metrics["pacing_by_intent"]["forced"]["on_time"] = 99
        metrics.update(host_samples=12, seconds=10.9, reader_drain_seconds=0.9)
        metrics["writer_window"].update(
            completed=399, correct=399, drained=1, correct_reads_s=39.9
        )
        metrics["reader_streams"][3].update(
            completed=99, correct=99, drained=1, overruns=1, slot_overruns=1
        )
        result = script["compare"](report)
        run = result["runs"][0]
        self.assertEqual(run["issues"], [])
        self.assertEqual(run["tails"]["exact"], dict(n=100, max_ms=1000, at_least_1s=1))
        self.assertEqual(run["throughput"]["correct_reads_s"], 39.9)
        # A self-consistent rate and denominator that include the drain
        # still cannot be compared to a writer-window rate.
        metrics["writer_window"].update(correct=400, correct_reads_s=40)
        result = script["compare"](report)
        self.assertIn("writer_window", result["runs"][0]["issues"])
        self.assertIsNone(result["pairs"][0]["candidate_minus_main"])

    def test_series_requires_reader_and_overlap_evidence_on_both_arms(self):
        report = native_manifest(series=True)
        for index, key, expected in (
            (0, "reader", "release_window"),
            (1, "advanced", "replacement_overlap"),
        ):
            raw = report["runs"][index]["metrics"]["read_samples_ns"]["forced/scan"]
            with patch.dict(raw):
                del raw[key]
                result = script["compare"](report)
                self.assertIn(expected, result["runs"][index]["issues"])
                self.assertIsNone(result["pairs"][0]["candidate_minus_main"])
                self.assertIsNotNone(result["pairs"][1]["candidate_minus_main"])
                diagnostic = list(diagnose(report))[index]
                self.assertTrue(diagnostic["runner"]["complete"])
                self.assertIn(
                    expected, diagnostic["runner"]["replayed_workload_mismatches"]
                )
                self.assertIsNone(diagnostic["release"])

        # Older four-trial diagnostics retain their original clocks. They
        # can still show paired deltas without inventing per-reader evidence.
        legacy = native_manifest()
        before = json.dumps(legacy)
        result = script["compare"](legacy)
        self.assertTrue(result["diagnostic_only"])
        self.assertTrue(all(pair["candidate_minus_main"] for pair in result["pairs"]))
        self.assertEqual(before, json.dumps(legacy))

    def test_comparisons_never_repair_failed_or_missing_repeats(self):
        report = native_manifest()
        compare = script["compare"]
        self.assertEqual(len(compare(report)["pairs"]), 2)
        run = report["runs"][1]
        for key, value in (
            ("timing_exclusions", ["zig_overlap"]),
            ("exit_code", 124),
            ("commit", "other"),
        ):
            with patch.dict(run, {key: value}):
                result = compare(report)
                self.assertTrue(result["runs"][1]["issues"])
                self.assertIsNone(result["pairs"][0]["candidate_minus_main"])
                self.assertIsNotNone(result["pairs"][1]["candidate_minus_main"])
        with patch.dict(run["metrics"], {"layout": "balanced"}):
            bad = compare(report)
            self.assertIn("layout", bad["runs"][1]["issues"])
            self.assertIsNone(bad["pairs"][0]["candidate_minus_main"])
        del run["metrics"]["read_samples_ns"]["forced/scan"]["start"]
        self.assertIsNone(compare(report)["pairs"][0]["candidate_minus_main"])
        del report["runs"][1]
        self.assertEqual(compare(report)["pairs"], [])

    def test_window_size_and_actual_receipt_pair(self):
        records = [receipt(i, i * 1_000_000) for i in range(1, 401)]
        records[196]["ack_ns"] = 123
        report = {"receipts": records, "seed_receipts": [receipt(1, 999_000_000)]}
        (result,) = diagnose(report)
        self.assertIsNone(result["runner"])
        a, b, c, d = result["writes"]
        self.assertEqual([r["rows"] for r in (a, b, c, d)], [24, 120, 24, 120])
        self.assertEqual((c["first"], c["last"]), (201, 400))
        self.assertEqual(a["p99"]["batch"], 197)
        self.assertEqual(a["p99"]["after_ack_ms"], (197_000_000 - 123) / 1e6)
        self.assertEqual(a["maximum"]["batch"], 199)
        self.assertEqual(d["p99"]["confirmed_ms"], 398)
        self.assertEqual(d["p99_change_from_first_window_ms"], 200)
        self.assertEqual(d["at_least_250ms"][0]["batch"], 250)

    def test_dispatch_windows_cover_drained_clocks_and_do_not_guess_missing_start(self):
        receipts = [
            dict(receipt(i + 1, 1_000_000), start_ns=i * 1_000_000) for i in range(4)
        ]
        samples = dict(
            start=[1_999_999] * 100 + [2_000_000, 3_999_999],
            client=[2_000_000] * 100 + [3_000_000, 4_000_000],
            admission=[1_000_000] * 102,
        )
        report = dict(
            workload="concurrent",
            receipts=receipts,
            read_samples_ns={"forced/scan": samples},
        )
        first, second = script["read_windows"](report, 2)
        self.assertEqual(first["clocks"]["forced/scan"]["p99_ms"], 2)
        self.assertEqual(first["clocks"]["acquisition"]["n"], 100)
        self.assertEqual(
            second["clocks"]["forced/scan"], dict(n=2, p50_ms=3, p99_ms=None, max_ms=4)
        )
        for invalid in ([], [0] * 101, [4_000_000] * 102, [-1] * 102, None):
            samples["start"] = invalid
            self.assertIsNone(script["read_windows"](report, 2))

    def test_unobserved_or_pending_is_never_zero_latency(self):
        pending = dict(receipt(1, 1_000), status="committed_pending")
        bad = dict(receipt(2, 2_000), ack_ns=2_001)
        missing = receipt(3, 3_000)
        del missing["confirmed_ns"]
        (result,) = diagnose({"receipts": [pending, bad, missing]}, width=2)
        self.assertEqual(result["writes"][0]["outcomes"], {"committed_pending": 1})
        self.assertTrue(
            all(c["confirmed"] == 0 and "p99" not in c for c in result["writes"])
        )
        with self.assertRaises(ValueError):
            list(diagnose({"receipts": [pending, pending]}))

    def test_only_unique_matched_commits_supply_terminal_clocks(self):
        def window(batch, match):
            event = dict(
                matched_write=match,
                commit_delivery_ns=300,
                delivery_tail=dict(
                    statement_admission_ns=200, terminal_confirmation_ns=0
                ),
            )
            return dict(batch=batch, overlap={"transaction_commit": event})

        report = dict(
            receipts=[receipt(i, 500) for i in range(1, 5)],
            slow_write_windows=[
                window(2, True),
                window(1, False),
                window(3, True),
                window(3, True),
            ],
            write_phases={"write_seal": {"samples": 18, "p99_ms": 4}},
        )
        (result,) = diagnose(report, width=1)
        a, b, c, d = result["writes"]
        self.assertEqual(
            b["p99"]["matched_clocks_ms"],
            dict(
                delivery=300 / 1e6,
                statement_admission=200 / 1e6,
                terminal_confirmation=0,
            ),
        )
        for cell in (a, c, d):
            self.assertNotIn("matched_clocks_ms", cell["p99"])
        self.assertEqual(result["unpaired_run_phases"], report["write_phases"])

    def test_median_keeps_the_matching_phase_clocks_and_projection_boundary(self):
        event = dict(
            matched_write=True,
            commit_delivery_ns=410,
            commit_delivery_projection_ns=215,
            commit_delivery_tail_is_projection=False,
            commit_delivery_rediscovery_ns=0,
            delivery_tail=dict(
                admission_probe_ns=8,
                decision_collect_ns=36,
                admission_refresh_ns=-10,
                terminal_confirmation_ns=True,
            ),
        )
        first = dict(batch=1, overlap=dict(transaction_commit=event))
        second = dict(batch=2, overlap=dict(transaction_commit=event))
        report = dict(
            receipts=[
                receipt(1, 900),
                dict(receipt(2, 600), rows=24),
                receipt(3, 1200),
            ],
            control_write_windows=[first, second],
            slow_write_windows=[second],
        )
        (result,) = diagnose(report, width=3)
        (cell,) = result["writes"]
        self.assertEqual(cell["matched_commits"], 1)
        middle = cell["p50"]
        self.assertEqual(middle["batch"], 1)
        self.assertEqual(middle["confirmed_ms"], cell["p50_ms"])
        self.assertIs(middle["delivery_tail_is_projection"], False)
        self.assertEqual(
            middle["matched_clocks_ms"],
            dict(
                delivery=410 / 1e6,
                delivery_projection=215 / 1e6,
                delivery_rediscovery=0,
                admission_probe=8 / 1e6,
                decision_collect=36 / 1e6,
            ),
        )
        self.assertNotIn("matched_clocks_ms", cell["p99"])

    def test_fixed_mix_uses_matching_request_for_each_clock(self):
        baseline = runpy.run_path(
            str(Path(__file__).with_name("zig-statement-compare.py"))
        )
        report = reads()
        (result,) = diagnose(report)
        ranks = result["run_reads"]["fixed_3_to_1_p99"]
        for clock, selected in ranks.items():
            normal, forced = report["read_samples_ns"].values()
            self.assertEqual(
                selected[clock + "_ms"],
                baseline["fixed_admission_p99_ms"](
                    Counter(normal[clock]), Counter(forced[clock])
                ),
            )
        self.assertEqual(ranks["client"]["admission_ms"], 1 / 1e6)
        self.assertEqual(ranks["client"]["validation_ms"], 103 / 1e6)
        self.assertEqual(ranks["delivery"]["admission_ms"], 20 / 1e6)
        self.assertEqual(ranks["delivery"]["client_ms"], 22 / 1e6)

    def test_do_not_repair_missing_or_contradictory_read_pairs(self):
        for change in ([], [1] * 100, [4] * 100, [True] * 100, None):
            report = reads()
            report["read_samples_ns"]["forced/scan"]["delivery"] = change
            (result,) = diagnose(report)
            self.assertIsNone(result["run_reads"]["fixed_3_to_1_p99"])
        report = reads()
        report["completed"] += 1
        self.assertIsNone(next(diagnose(report))["run_reads"]["fixed_3_to_1_p99"])
        report = reads()
        report["reader_streams"] = [
            dict(kind="normal", issued=901),
            dict(kind="forced", issued=99),
        ]
        self.assertIsNone(next(diagnose(report))["run_reads"]["fixed_3_to_1_p99"])

    def test_cli_separates_input_files_and_honors_window_size(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "fixture.json"
            path.write_text(
                json.dumps(
                    dict(receipts=[receipt(i, 300_000_000) for i in range(1, 5)])
                )
            )
            output = io.StringIO()
            with (
                patch.object(
                    sys, "argv", ["latency", str(path), str(path), "--window", "2"]
                ),
                redirect_stdout(output),
            ):
                script["main"]()
            first, second = map(json.loads, output.getvalue().splitlines())
            self.assertEqual(first, second)
            self.assertEqual([cell["first"] for cell in first["writes"]], [1, 1, 3, 3])

    def test_manifest_preserves_exclusions_and_arm_identity(self):
        metrics = dict(arm="fresh", receipts=[receipt(1, 1000)])
        manifest = dict(
            complete=False,
            runs=[
                dict(
                    index=0,
                    arm="main",
                    metrics=metrics,
                    timing_exclusions=["host_probe_failed"],
                ),
                dict(
                    index=1, arm="fresh", metrics=metrics, offered_p99_observable=False
                ),
                dict(index=2, arm="fresh", timing_exclusions=["measurement_timeout"]),
            ],
        )
        first, second, third = json.loads(json.dumps(list(diagnose(manifest))))
        self.assertTrue(all(r["diagnostic_only"] for r in (first, second, third)))
        self.assertEqual(first["arm"], "main")
        self.assertEqual(first["runner"]["timing_exclusions"], ["host_probe_failed"])
        self.assertFalse(second["runner"]["offered_p99_observable"])
        self.assertNotIn("writes", third)


if __name__ == "__main__":
    unittest.main()
