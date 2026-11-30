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

"""Exercise runtime selection against a small compiled test inventory."""

import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

ZIG_ROOT = Path(__file__).resolve().parents[1]


class TestRunnerSelection(unittest.TestCase):
    runner_path = ZIG_ROOT / "pkg/antfly-embedded/src/test_runner.zig"
    progress_prefix = "test"

    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        root = Path(cls.temp.name)
        source = root / "selection.zig"
        (root / "retirement_selection.zig").write_text('test "borrowed anchor" {}\n')
        source.write_text(
            'const std = @import("std");\n'
            'comptime { _ = @import("retirement_selection.zig"); }\n'
            'test "enrichment split" {}\ntest "enrichment merge" {}\ntest "unrelated anchor" {}\n'
            'test "enrichment logging" { std.log.debug("quiet debug", .{}); '
            'std.log.info("quiet info", .{}); std.log.warn("visible warning", .{}); }\n'
            'test "verbose logging" { std.testing.log_level = .debug; '
            'std.log.debug("visible debug", .{}); }\n'
            'test "timed body" { try std.testing.io.sleep(.fromMilliseconds(20), .awake); }\n'
            'test "progress body" { var token: [1]u8 = undefined; '
            "const count = try std.Io.File.stdin().readStreaming(std.testing.io, &.{&token}); "
            "try std.testing.expectEqual(@as(usize, 1), count); "
            "try std.testing.expectEqual(@as(u8, 'r'), token[0]); }\n"
            'test "error logging" { std.log.err("visible error", .{}); }\n'
            'test "environment unavailable" { return error.SkipZigTest; }\n'
            'test "debug allocator policy" { '
            "const actual = std.debug.getDebugInfoAllocator(); "
            "try std.testing.expectEqual(std.heap.c_allocator.vtable, actual.vtable); "
            "const scratch = try actual.alloc(u8, 4096); actual.free(scratch); "
            "var frames: [8]usize = undefined; "
            "for (0..2000) |_| { "
            "const trace = std.debug.captureCurrentStackTrace(.{}, &frames); "
            "try std.testing.expect(trace.return_addresses.len != 0); } }\n"
            'test "diagnostic assertion failure" { try std.testing.expect(false); }\n'
            'test "diagnostic memory leak" { _ = try std.testing.allocator.alloc(u8, 8); }\n'
        )
        cls.binary = root / "tests"
        subprocess.run(
            [
                "zig",
                "test",
                "--dep",
                "antfly_platform",
                "--dep",
                "antfly_test_error_logs",
                f"-Mroot={source}",
                f"-Mantfly_platform={ZIG_ROOT / 'lib/platform/src/root.zig'}",
                f"-Mantfly_test_error_logs={ZIG_ROOT / 'pkg/antfly-embedded/src/test_error_logs.zig'}",
                "--test-runner",
                str(cls.runner_path),
                "--test-no-exec",
                "-lc",
                f"-femit-bin={cls.binary}",
                "--cache-dir",
                str(root / "cache"),
                "--global-cache-dir",
                os.environ.get("ZIG_GLOBAL_CACHE_DIR", str(root / "global-cache")),
            ],
            check=True,
        )

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def run_selection(self, *args):
        return subprocess.run(
            [str(self.binary), "--suite-filter", "enrichment", *args],
            text=True,
            capture_output=True,
        )

    def test_debug_allocator_reclaims_without_disabling_diagnostics(self):
        result = subprocess.run(
            [str(self.binary), "--test-filter", "debug allocator policy"],
            text=True,
            capture_output=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("1 passed", result.stderr)
        traced = {**os.environ, "ANTFLY_TEST_ALLOC_TRACES": "1"}
        for name, diagnostic in (
            ("diagnostic assertion failure", "FAIL"),
            ("diagnostic memory leak", "1 leaked"),
        ):
            result = subprocess.run(
                [str(self.binary), "--test-filter", name],
                text=True,
                capture_output=True,
                timeout=15,
                env=traced,
            )
            self.assertNotEqual(result.returncode, 0, result.stderr)
            self.assertIn(diagnostic, result.stderr)
            self.assertIn("selection.zig", result.stderr)
        # Without the option a leak still fails, naming how to get its trace.
        untraced = {
            k: v
            for k, v in os.environ.items()
            if k not in ("ANTFLY_TEST_ALLOC_TRACES", "ANTFLY_TEST_DEEP_ALLOC_TRACES")
        }
        result = subprocess.run(
            [str(self.binary), "--test-filter", "diagnostic memory leak"],
            text=True,
            capture_output=True,
            timeout=15,
            env=untraced,
        )
        self.assertNotEqual(result.returncode, 0, result.stderr)
        self.assertIn("1 leaked", result.stderr)
        self.assertIn("ANTFLY_TEST_ALLOC_TRACES=1", result.stderr)

    def test_required_execution_rejects_skips_but_inventory_still_lists(self):
        for required, owner, expected in (
            (False, False, 0),
            (True, False, 1),
            (True, True, 1),
        ):
            args = [str(self.binary), "--test-filter", "environment unavailable"]
            if required:
                args.append("--require-no-skips")
            if owner:
                args.extend(("--allow-empty-test-filter", "--allow-empty-owner"))
            result = subprocess.run(args, text=True, capture_output=True, timeout=5)
            self.assertEqual(result.returncode, expected, result.stderr)
            self.assertIn("1 skipped", result.stderr)
        result = subprocess.run(
            args + ["--list-tests", "--timeout-ms=1"],
            text=True,
            capture_output=True,
            timeout=5,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("TEST\tselection.test.environment unavailable", result.stderr)
        result = subprocess.run(
            [
                str(self.binary),
                "--test-filter",
                "does not exist",
                "--allow-empty-test-filter",
                "--require-no-skips",
            ],
            text=True,
            capture_output=True,
            timeout=5,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("matched no runnable tests", result.stderr)

    def test_execution_budget_excludes_compilation_and_bounds_a_stuck_test(self):
        for limit, expected in ((20, 124), (5000, 0)):
            progress_dir = Path(self.temp.name) / f"watchdog-{limit}"
            progress_dir.mkdir(exist_ok=True)
            process = subprocess.Popen(
                [
                    str(self.binary),
                    "--test-filter",
                    "progress body",
                    f"--timeout-ms={limit}",
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env={**os.environ, "ANTFLY_TEST_LOG_DIR": str(progress_dir)},
            )
            try:
                if expected:
                    # Leave the release pipe open: only the watchdog can end
                    # this blocked fixture, rather than a fixed sleep expiring.
                    process.wait(timeout=7)
                    _, stderr = process.communicate(timeout=1)
                else:
                    path = progress_dir / f"{self.progress_prefix}-{process.pid}.log"
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        if path.exists() and "START\t" in path.read_text():
                            break
                        time.sleep(0.01)
                    else:
                        self.fail("watchdog fixture did not start")
                    # Begin after START, when the watchdog is active. The
                    # longer budget must survive beyond the 20 ms short case.
                    with self.assertRaises(subprocess.TimeoutExpired):
                        process.wait(timeout=0.1)
                    _, stderr = process.communicate(input="r", timeout=7)
                self.assertEqual(process.returncode, expected, stderr)
                if expected:
                    self.assertIn("test execution timed out", stderr)
            finally:
                if process.poll() is None:
                    process.kill()
                process.communicate()

    def test_timings_measure_body_and_cleanup(self):
        result = subprocess.run(
            [str(self.binary), "--test-filter", "timed body"],
            text=True,
            capture_output=True,
            env={**os.environ, "ANTFLY_TEST_TIMINGS": "1"},
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        records = [
            line.split("\t")
            for line in result.stderr.splitlines()
            if line.startswith("TIMING\t")
        ]
        self.assertEqual(len(records), 1, result.stderr)
        _, setup, body, io_cleanup, allocator_cleanup, name = records[0]
        self.assertIn("timed body", name)
        self.assertGreaterEqual(int(body), 20_000_000)
        for value in (setup, io_cleanup, allocator_cleanup):
            self.assertGreaterEqual(int(value), 0)
        disabled = subprocess.run(
            [str(self.binary), "--test-filter", "timed body"],
            text=True,
            capture_output=True,
            env={**os.environ, "ANTFLY_TEST_TIMINGS": "0"},
        )
        self.assertEqual(disabled.returncode, 0, disabled.stderr)
        self.assertNotIn("TIMING\t", disabled.stderr)

    def test_progress_survives_captured_output_before_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            process = subprocess.Popen(
                [str(self.binary), "--test-filter", "progress body"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env={**os.environ, "ANTFLY_TEST_LOG_DIR": directory},
            )
            try:
                path = Path(directory) / f"{self.progress_prefix}-{process.pid}.log"
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if path.exists() and "START\t" in path.read_text():
                        break
                    time.sleep(0.01)
                else:
                    self.fail("test attribution was buffered until process exit")
                self.assertIsNone(process.poll())
                progress = path.read_text()
                self.assertIn(f"ARG\t{self.binary}\n", progress)
                self.assertIn("progress body", progress)
                self.assertNotIn("DONE\t", progress)
                # Release only after observing flushed attribution from a
                # still-running test. Slow hosts cannot outrun this handshake.
                _, stderr = process.communicate(input=b"r", timeout=5)
                self.assertEqual(process.returncode, 0, stderr.decode())
                progress = path.read_text()
                for phase in ("IO_DEINIT", "ALLOCATOR_DEINIT", "DONE"):
                    self.assertIn(f"{phase}\tselection.test.progress body\n", progress)
            finally:
                if process.poll() is None:
                    process.kill()
                process.communicate()

    def test_inventory_does_not_create_progress_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [str(self.binary), "--list-tests"],
                capture_output=True,
                env={**os.environ, "ANTFLY_TEST_LOG_DIR": directory},
            )
            self.assertEqual(result.returncode, 0, result.stderr.decode())
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_default_and_narrowed_inventory(self):
        result = self.run_selection("--list-tests")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr.count("TEST\t"), 3)
        self.assertNotIn("unrelated", result.stderr)
        result = self.run_selection("--list-tests", "--test-filter", "split")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr.count("TEST\t"), 1)
        self.assertIn("enrichment split", result.stderr)

    def test_namespace_prefix_does_not_exclude_suffix_module(self):
        result = subprocess.run(
            [
                str(self.binary),
                "--list-tests",
                "--suite-filter",
                "anchor",
                "--skip-test-filter",
                "^selection.",
            ],
            text=True,
            capture_output=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr.count("TEST\t"), 1)
        self.assertIn("retirement_selection.test.borrowed anchor", result.stderr)

    def test_anchor_cannot_satisfy_caller_filter(self):
        result = self.run_selection("--test-filter", "anchor")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("matched no declared tests", result.stderr)

    def test_execution_and_skip(self):
        result = self.run_selection("--skip-test-filter", "merge")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("enrichment split", result.stderr)
        self.assertNotIn("enrichment merge", result.stderr)

    def test_logging_obeys_per_test_level(self):
        result = self.run_selection("--test-filter", "logging")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("quiet debug", result.stderr)
        self.assertNotIn("quiet info", result.stderr)
        self.assertIn("visible warning", result.stderr)
        verbose = subprocess.run(
            [str(self.binary), "--test-filter", "verbose logging"],
            text=True,
            capture_output=True,
        )
        self.assertEqual(verbose.returncode, 0, verbose.stderr)
        self.assertIn("visible debug", verbose.stderr)
        failure = subprocess.run(
            [str(self.binary), "--test-filter", "error logging"],
            text=True,
            capture_output=True,
            env={**os.environ, "ANTFLY_TEST_FAIL_ON_ERROR_LOGS": "1"},
        )
        self.assertNotEqual(failure.returncode, 0)
        self.assertIn("visible error", failure.stderr)


class InferenceRunnerProgress(unittest.TestCase):
    runner_path = ZIG_ROOT / "pkg/inference/src/test_runner_filter.zig"
    progress_prefix = "inference-test"
    setUpClass = classmethod(TestRunnerSelection.setUpClass.__func__)
    tearDownClass = classmethod(TestRunnerSelection.tearDownClass.__func__)
    test_progress_survives_captured_output_before_exit = (
        TestRunnerSelection.test_progress_survives_captured_output_before_exit
    )

    test_debug_allocator_reclaims_without_disabling_diagnostics = (
        TestRunnerSelection.test_debug_allocator_reclaims_without_disabling_diagnostics
    )

    def test_focused_empty_companion_is_explicit_and_primary_stays_strict(self):
        missing = ["--test-filter", "not-in-this-owner"]
        primary = subprocess.run(
            [str(self.binary), *missing], capture_output=True, timeout=5, check=False
        )
        self.assertNotEqual(primary.returncode, 0)
        self.assertIn(b"No tests matched runtime filters", primary.stderr)
        companion = subprocess.run(
            [str(self.binary), "--allow-empty-filtered-suite", *missing],
            capture_output=True,
            timeout=5,
            check=False,
        )
        self.assertEqual(companion.returncode, 0, companion.stderr.decode())
        valid = subprocess.run(
            [
                str(self.binary),
                "--allow-empty-filtered-suite",
                "--test-filter",
                "enrichment split",
            ],
            capture_output=True,
            timeout=5,
            check=False,
        )
        self.assertEqual(valid.returncode, 0, valid.stderr.decode())
        self.assertIn(b"1 selected; 1 passed", valid.stderr)

    def test_empty_include_and_skip_values_remain_invalid_for_companions(self):
        for option in ("--test-filter", "--skip-test-filter"):
            with self.subTest(option=option):
                result = subprocess.run(
                    [str(self.binary), "--allow-empty-filtered-suite", option, ""],
                    capture_output=True,
                    timeout=5,
                    check=False,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b"missing value after", result.stderr)

    def test_companion_allowance_preserves_default_and_offset_validation(self):
        empty_default = subprocess.run(
            [
                str(self.binary),
                "--allow-empty-filtered-suite",
                "--skip-test-filter",
                "test.",
            ],
            capture_output=True,
            timeout=5,
            check=False,
        )
        self.assertNotEqual(empty_default.returncode, 0)
        self.assertIn(b"No tests matched runtime filters", empty_default.stderr)
        exhausted = subprocess.run(
            [
                str(self.binary),
                "--allow-empty-filtered-suite",
                "--test-filter",
                "enrichment split",
            ],
            env={**os.environ, "ANTFLY_INFERENCE_TEST_RUNTIME_OFFSET": "100"},
            capture_output=True,
            timeout=5,
            check=False,
        )
        self.assertNotEqual(exhausted.returncode, 0)
        self.assertIn(b"No tests matched runtime filters", exhausted.stderr)

    def test_namespace_prefix_does_not_exclude_suffix_module(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "inventory.txt"
            result = subprocess.run(
                [
                    str(self.binary),
                    "--test-filter",
                    "anchor",
                    "--skip-test-filter",
                    "^selection.",
                ],
                capture_output=True,
                timeout=5,
                env={**os.environ, "ANTFLY_INFERENCE_TEST_LIST_FILE": str(output)},
            )
            self.assertEqual(result.returncode, 0, result.stderr.decode())
            self.assertEqual(
                output.read_text().splitlines(),
                ["retirement_selection.test.borrowed anchor"],
            )

    def test_inventory_preserves_selection_without_running_tests(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "inventory.txt"
            result = subprocess.run(
                [
                    str(self.binary),
                    "--test-filter",
                    "enrichment",
                    "--skip-test-filter",
                    "merge",
                ],
                capture_output=True,
                timeout=5,
                env={**os.environ, "ANTFLY_INFERENCE_TEST_LIST_FILE": str(output)},
            )
            self.assertEqual(result.returncode, 0, result.stderr.decode())
            self.assertEqual(
                output.read_text().splitlines(),
                [
                    "selection.test.enrichment split",
                    "selection.test.enrichment logging",
                ],
            )
            self.assertNotIn(b"visible warning", result.stderr)


if __name__ == "__main__":
    unittest.main()
