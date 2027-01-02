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
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
from attribute_json_wire import attribute, map_sizes, rank_units
from measure_json_wire import (
    ROOT,
    build_command,
    check_budget,
    compare_executables,
    confirm_regressions,
    over_budget,
    paired_change,
    paired_samples,
    previous_sources,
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
    def test_previous_sources_requires_exact_files_and_bytes(self):
        with (
            tempfile.TemporaryDirectory() as local,
            patch("measure_json_wire.ROOT", Path(local)),
        ):
            src = Path(local) / "lib/json/src"
            src.mkdir(parents=True)
            probe = src / "probe.zig"
            probe.write_bytes(b"abc")

            def listing(*args):
                return "probe.zig" if args[-1].endswith("/json/src") else ""

            def matches():
                with tempfile.TemporaryDirectory() as dest:
                    result = previous_sources("ref", Path(dest))
                    self.assertEqual(
                        (Path(dest) / "lib/json/src/probe.zig").read_bytes(), b"abc"
                    )
                    return result

            with (
                patch("measure_json_wire.run", side_effect=listing),
                patch("measure_json_wire.subprocess.check_output", return_value=b"abc"),
            ):
                self.assertTrue(matches())
                probe.write_bytes(b"abd")
                self.assertFalse(matches())
                probe.unlink()
                self.assertFalse(matches())
                probe.write_bytes(b"abc")
                (src / "extra.zig").touch()
                self.assertFalse(matches())

    def test_compare_executables_checks_contents_and_outputs(self):
        paths = (Path("old"), Path("new"))
        with patch.object(
            Path, "read_bytes", side_effect=[b"abc", b"abc", b"abc", b"abd"]
        ):
            self.assertTrue(compare_executables(*paths, {"a": "1"}, {"a": "1"}))
            self.assertFalse(compare_executables(*paths, {"a": "1"}, {"a": "1"}))
        with self.assertRaisesRegex(RuntimeError, "checksums differ"):
            compare_executables(*paths, {"a": "1"}, {"a": "2"})

    def test_standalone_probe_uses_workspace_cache_and_prefix(self):
        for cache in (None, ROOT / ".zig-cache" / "isolated"):
            cmd = build_command(cache)
            build_file = ROOT / cmd[cmd.index("--build-file") + 1]
            self.assertTrue(build_file.is_file())
            self.assertNotEqual(ROOT, build_file.parent)
            self.assertEqual(ROOT / "zig-out", cmd[cmd.index("--prefix") + 1])
            self.assertEqual(
                cache or ROOT / ".zig-cache", cmd[cmd.index("--cache-dir") + 1]
            )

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

    def test_fractional_cleanup_samples_preserve_fast_budget(self):
        with patch(
            "measure_json_wire.run",
            side_effect=["ArenaCleanup 5.990 0", "ArenaCleanup 6.010 0"],
        ):
            old, new = paired_samples(("old", "new"), 1)
        a, b = old["ArenaCleanup"], new["ArenaCleanup"]
        self.assertEqual((a, b), ([5.99], [6.01]))
        self.assertEqual(paired_change(a, b)["median_ns"], 0.02)
        self.assertFalse(over_budget("fast", a * 31, b * 31))
        self.assertTrue(over_budget("fast", a * 31, [6.06] * 31))
        with patch("measure_json_wire.run", return_value="ArenaCleanup nan 0"):
            with self.assertRaises(ValueError):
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

    def test_map_signatures_include_nested_arguments_and_stop_at_member_boundaries(
        self,
    ):
        name = "hash_map.Custom(u64,Entry(u8),AutoContext(u64),80)"
        result = map_sizes(
            [
                f"0100 t l_{name}.get",
                f"0120 t {name}.put",
                f"0130 t caller({name})",
                "0140 t _array_hash_map.Custom(a,b).get",
                "lib.a(member.o):",
                "0190 t _array_hash_map.Custom(a,b).get",
                "0198 t end",
            ],
            1,
        )
        self.assertEqual(56, result["estimated_bytes"])
        self.assertEqual(2, result["distinct_signatures"])
        self.assertEqual(
            {name: {"methods": 2, "estimated_bytes": 48}}, result["largest"]
        )

    def test_rank_units_separates_compiler_costs_from_symbol_sizes(self):
        def fake_run(*cmd):
            if cmd[0] == "nm":
                return "0100 t _sort.block__func_1\n0120 t end"
            peak = "2G" if "-Dstructures=true" in cmd else "512M"
            return f"compile exe json-wire debug native success 81ms MaxRSS:{peak}"

        with (
            patch("attribute_json_wire.run", side_effect=fake_run),
            patch(
                "attribute_json_wire.time.monotonic",
                side_effect=[0, 1, 1, 4, 4, 5, 5, 6, 6, 7],
            ),
        ):
            result = rank_units("handler", 1)
        self.assertEqual("server", result["by_wall_time"][0])
        self.assertEqual("structures", result["by_peak_rss"][0])
        unit = result["units"]["structures"]
        self.assertEqual(2 << 30, unit["peak_bytes"])
        self.assertEqual(32, unit["families"]["sort.block"]["estimated_bytes"])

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
