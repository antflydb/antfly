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


class LatencyTests(unittest.TestCase):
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
