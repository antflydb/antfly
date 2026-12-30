#!/usr/bin/env python3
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

import contextlib
import io
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
from attribute_json_wire import attribute
from measure_json_wire import (
    check_budget,
    confirm_regressions,
    paired_change,
    paired_samples,
    timed_build,
    timings,
)


def result(size=100, peak=100, calls=10, ns=100):
    return {
        "bytes": size,
        "builds": [{"peak": "1G", "wall_s": 1}],
        "ns_per_op": {"Query": ns},
        "memory": {"Query": {"peak_bytes": peak, "allocations": calls}},
    }


class MeasurementTests(unittest.TestCase):
    def test_build_retries_only_transient_fetch_once(self):
        fetch = subprocess.CalledProcessError(
            1, "zig", "unable to discover remote git server capabilities: ProtocolError"
        )
        compile_error = subprocess.CalledProcessError(1, "zig", "error: invalid type")
        with (
            patch("measure_json_wire.run", side_effect=[fetch, "built"]),
            patch("measure_json_wire.time.sleep"),
            patch("measure_json_wire.time.monotonic", side_effect=[1, 10, 14]),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            self.assertEqual(("built", 4), timed_build("zig"))
        for error, attempts in ((fetch, 2), (compile_error, 1)):
            with (
                patch("measure_json_wire.run", side_effect=error) as run,
                patch("measure_json_wire.time.sleep"),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(subprocess.CalledProcessError),
            ):
                timed_build("zig")
            self.assertEqual(attempts, run.call_count)

    def test_memory_and_size_limits(self):
        variants = {"standard": result(), "descriptor": result(95, 120, 12)}
        for op in ("client", "server", "populated"):
            self.assertEqual([], check_budget("debug", op, variants))
        variants["descriptor"] = result(96, 121, 13)
        self.assertEqual(1, len(check_budget("fast", "client", variants)))
        self.assertEqual(2, len(check_budget("fast", "populated", variants)))
        self.assertEqual([], check_budget("fast", "mixed", variants))

    def test_timing_and_compiler_peaks_are_advisory(self):
        candidate = result(80, ns=130)
        candidate["builds"] = [{"wall_s": 1.3, "peak": "1300M"}]
        variants = {"standard": result(), "descriptor": candidate}
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            self.assertEqual([], check_budget("fast", "server", variants))
        self.assertEqual(3, output.getvalue().count("::warning::"))

    def test_paired_paths_have_equal_encoded_lengths(self):
        with self.assertRaisesRegex(ValueError, "byte length"):
            paired_samples(("old", "néw"), 1)

    def test_interleaved_samples_and_ranges(self):
        with patch(
            "measure_json_wire.run", side_effect=["X 1 0", "X 2 0", "X 4 0", "X 3 0"]
        ) as execute:
            a, b = paired_samples(("old", "new"), 2)
        self.assertEqual(
            [c.args[0] for c in execute.call_args_list], ["old", "new", "new", "old"]
        )
        self.assertEqual(
            timings(a), {"samples_ns": {"X": [1, 3]}, "ns_per_op": {"X": 2}}
        )
        self.assertEqual(b, {"X": [2, 4]})
        with (
            patch("measure_json_wire.run", side_effect=["X 1 0", "Y 2 0"]),
            self.assertRaises(RuntimeError),
        ):
            paired_samples(("old", "new"), 1)

    def test_paired_change_uses_corresponding_rounds(self):
        self.assertEqual(
            paired_change([100, 5, 6], [99, 4, 70]), {"median_ns": -1, "ci95_ns": None}
        )
        self.assertEqual(
            paired_change([0] * 31, list(range(31))),
            {"median_ns": 15, "ci95_ns": [9, 21]},
        )
        with self.assertRaises(ValueError):
            paired_change([1], [2, 3])

    def test_previous_latency_and_escape_targets(self):
        variants = {
            "standard": result(),
            "descriptor": result(90, ns=106),
            "previous": result(91),
        }
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            self.assertEqual([], check_budget("fast", "server", variants))
            for v in variants.values():
                v["ns_per_op"] = {"Escapes": v["ns_per_op"]["Query"]}
            self.assertEqual([], check_budget("debug", "populated", variants))
        self.assertEqual(3, output.getvalue().count("::warning::"))
        self.assertIn("debug populated previous Escapes ns/op", output.getvalue())

    def test_populated_scanner_requires_repeated_regression(self):
        for case in ("Escapes", "EscapedStrings", "UnknownFields"):
            with self.subTest(case=case):
                before, after = result(), result()
                old, new = {case: [100] * 31}, {case: [105] * 31}
                before.update(timings(old))
                after.update(timings(new))
                after["paired"] = {case: paired_change(old[case], new[case])}
                variants = {"previous": before, "standard": before, "descriptor": after}
                with patch("measure_json_wire.paired_samples", return_value=(new, old)):
                    confirm_regressions("fast", ("old", "new"), before, after, 31)
                failures = check_budget("fast", "populated", variants)
                self.assertEqual(1, len(failures))
                self.assertIn(f"previous {case} ns/op", failures[0])

    def test_handler_budget_uses_owning_reference(self):
        variants = {"previous": result(), "handler": result(99, ns=104)}
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            self.assertEqual([], check_budget("fast", "client", variants))
        self.assertIn("previous Query ns/op", output.getvalue())

    def test_populated_handler_allocation_and_timing(self):
        variants = {"previous": result(), "handler": result(calls=11, ns=106)}
        variants["handler"]["paired"] = {"Query": {"ci95_ns": [-1, 7]}}
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            failures = check_budget("debug", "populated", variants)
        self.assertEqual(1, len(failures))
        self.assertIn("allocations", failures[0])
        self.assertEqual("", output.getvalue())

    def test_require_two_paired_intervals_above_tolerance(self):
        for first, repeat, expected in [
            (101, 110, False),
            (106, 100, False),
            (106, 105, True),
        ]:
            before, after = result(), result(ns=first)
            old, new = [100] * 31, [first] * 31
            before.update(timings({"Query": old}))
            after.update(timings({"Query": new}))
            after["paired"] = {"Query": paired_change(old, new)}
            with (
                patch(
                    "measure_json_wire.paired_samples",
                    return_value=({"Query": [repeat] * 31}, {"Query": old}),
                ) as run_again,
                contextlib.redirect_stderr(io.StringIO()),
            ):
                confirm_regressions("fast", ("old", "new"), before, after, 31)
                if first > 101:
                    run_again.assert_called_once_with(("new", "old"), 31)
                else:
                    run_again.assert_not_called()
                failures = check_budget(
                    "fast", "client", {"previous": before, "handler": after}
                )
                self.assertEqual(bool(failures), expected)
                self.assertEqual(after["samples_ns"]["Query"], new)

    def test_largest_generic_families(self):
        labels = [
            "0100 t _sort.block.block__anon_1",
            "0110 t sort.block.block__anon_2",
            "0130 t module.Generic(u32).foo",
            "0140 t end",
        ]
        self.assertEqual(
            {"sort.block.block": {"count": 2, "estimated_bytes": 48}},
            attribute(labels, top=1),
        )

    def test_text_ranges_exclude_data_and_final_symbol(self):
        labels = [
            "0100 t _types.openApiParseObjectFromValue__func_2",
            "0108 d data",
            "0120 T other",
            "0140 t _types.openApiParseObject__func_1",
        ]
        self.assertEqual(
            {"openApiParseObjectFromValue": {"count": 1, "estimated_bytes": 32}},
            attribute(labels),
        )


if __name__ == "__main__":
    unittest.main()
