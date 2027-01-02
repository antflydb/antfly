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

import importlib.util
import io
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock


SCRIPT = Path(__file__).with_name("run_bounded_zig_build.py")
SPEC = importlib.util.spec_from_file_location("run_bounded_zig_build", SCRIPT)
assert SPEC and SPEC.loader
launcher = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = launcher
sys.path.insert(0, str(SCRIPT.parent))
SPEC.loader.exec_module(launcher)


class BoundedZigBuildTest(unittest.TestCase):
    def test_measured_build_persists_progress_and_failure_accounting(self):
        import json
        import check_storage_compilation as measurement

        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / "reports/build.json"

            def measured(command, cwd, *, timeout_seconds, progress):
                self.assertEqual(command, ["zig", "build"])
                self.assertEqual(timeout_seconds, 7200)
                progress(
                    {
                        "active_processes": [{"artifact": "antfly-runtime-api_kernel"}],
                        "wall_seconds": 30,
                    }
                )
                self.assertEqual(json.loads(report.read_text())[0]["status"], "running")
                return 3, "compiler failed\n", {"wall_seconds": 31, "cpu_seconds": 29}

            with (
                mock.patch.object(measurement, "measured_build", side_effect=measured),
                mock.patch("sys.stdout", new=io.StringIO()) as output,
            ):
                self.assertEqual(launcher.execute_build(["zig", "build"], report), 3)
                self.assertIn("compiler failed", output.getvalue())
            final = json.loads(report.read_text())[0]
            self.assertEqual(final["status"], "failed")
            self.assertEqual(final["returncode"], 3)
            self.assertEqual(final["cpu_seconds"], 29)

    def test_unit_inventory_failure_never_launches_the_unit_build(self):
        monitor = SCRIPT.parents[2] / "scripts/ci/run-zig-unit-tests.sh"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "zig").mkdir()
            binaries = root / "bin"
            binaries.mkdir()
            trace = root / "commands"
            # This preflight fails before any test links or loads Wasmtime.
            wasmtime = root / "libwasmtime.so"
            wasmtime.touch()
            taskset = binaries / "taskset"
            taskset.write_text(
                '#!/bin/sh\nprintf "%s\\n" "$*" >> "$PREFLIGHT_TRACE"\n'
                'case "$*" in *unit-storage-test-audit*) exit 42;; *) exit 99;; esac\n'
            )
            taskset.chmod(0o755)
            # The production watchdog enables ptrace on Linux. This test must
            # never change the host's settings, even if sudo is available.
            sudo = binaries / "sudo"
            sudo.write_text("#!/bin/sh\nexit 0\n")
            sudo.chmod(0o755)
            result = subprocess.run(
                ["bash", str(monitor), "0-1", "21474836480"],
                cwd=root,
                env={
                    **os.environ,
                    "PATH": f"{binaries}{os.pathsep}{os.environ['PATH']}",
                    "RUNNER_TEMP": str(root),
                    "PREFLIGHT_TRACE": str(trace),
                    "ANTFLY_WASMTIME_LIB": str(wasmtime),
                },
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(result.returncode, 42, result.stdout + result.stderr)
            commands = trace.read_text().splitlines()
            self.assertEqual(len(commands), 1)
            self.assertIn("unit-storage-test-audit", commands[0])
            self.assertNotIn("make zig-unit-test", commands[0])

    def test_runtime_memory_profiles(self):
        # Exercise the admission policy itself without constructing or compiling
        # the product graph. In particular, host/target and backend fallbacks
        # must not inherit claims measured only for native Linux CPU releases.
        subprocess.run(
            [
                os.environ.get("ZIG", "zig"),
                "test",
                "build_memory_profile_test.zig",
            ],
            cwd=SCRIPT.parents[1],
            check=True,
        )

    def test_remote_claims_follow_server_dependencies_before_explicit_overrides(self):
        root = SCRIPT.parents[1]
        cache = root / ".zig-cache"
        cache.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache) as temp:
            fixture = Path(temp)
            (fixture / "compile_memory.zig").write_bytes(
                (root / "build_support/compile_memory.zig").read_bytes()
            )
            (fixture / "lib.zig").write_text("")
            (fixture / "build.zig").write_text("""
const std = @import("std");
const policy = @import("compile_memory.zig");
pub fn build(b: *std.Build) void {
    const mod = b.createModule(.{
        .root_source_file = b.path("lib.zig"), .target = b.graph.host,
        .optimize = .debug, .strip = true,
    });
    const query = b.addLibrary(.{ .name = "antfly-runtime-local_query", .root_module = mod, .max_rss = 1024 });
    const app = b.addExecutable(.{ .name = "antfly", .root_module = b.createModule(.{
        .root_source_file = b.path("lib.zig"), .target = b.graph.host, .optimize = .debug, .strip = true,
    }) });
    app.root_module.linkLibrary(query);
    const coordinator = b.addLibrary(.{ .name = "antfly-query-coordinator", .root_module = mod, .max_rss = 1024 });
    app.root_module.linkLibrary(coordinator);
    b.step("runtime-unit-local_query", "Query").dependOn(&query.step);
    const other = b.addLibrary(.{ .name = "antfly-pdf-font-assets", .root_module = mod, .max_rss = 4096 });
    b.getInstallStep().dependOn(&other.step);
    b.getInstallStep().dependOn(&app.step);
    policy.StrippedRemote.linux_debug.apply(b, &app.step, false);
    policy.applyMemoryOverrides(b);
}
""")
            for flags, expected in (
                ([], (187_000_000 * 6 + 1279) // 1280 * 256),
                (["-Dmemory-overrides=antfly-runtime-local_query=2GiB"], 2 << 30),
            ):
                output = subprocess.check_output(
                    [
                        os.environ.get("ZIG", "zig"),
                        "build",
                        "--print-configuration",
                        *flags,
                    ],
                    cwd=fixture,
                    text=True,
                )
                claims = dict(
                    re.findall(
                        r'\.name = "compile lib (\S+) [^"]+",.*?\.max_rss = (\d+),',
                        output,
                        re.DOTALL,
                    )
                )
                self.assertEqual(int(claims["antfly-runtime-local_query"]), expected)
                self.assertEqual(int(claims["antfly-query-coordinator"]), 150_000_128)
                self.assertEqual(int(claims["antfly-pdf-font-assets"]), 4096)

    def test_memory_override_changes_only_the_named_compiler(self):
        root = SCRIPT.parents[1]
        cache = root / ".zig-cache"
        cache.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache) as temp:
            fixture = Path(temp)
            (fixture / "compile_memory.zig").write_bytes(
                (root / "build_support/compile_memory.zig").read_bytes()
            )
            (fixture / "lib.zig").write_text("")
            (fixture / "build.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    const module = b.createModule(.{ .root_source_file = b.path("lib.zig"), .target = b.graph.host });
    const core = b.addLibrary(.{ .name = "antfly-inference-core", .root_module = module, .max_rss = 1024 });
    const app = b.addLibrary(.{ .name = "consumer", .root_module = b.createModule(.{
        .root_source_file = b.path("lib.zig"), .target = b.graph.host,
    }), .max_rss = 4096 });
    app.root_module.linkLibrary(core);
    b.getInstallStep().dependOn(&app.step);
    b.step("also-consumer", "Reach the same compiler twice").dependOn(&app.step);
    for ([_][]const []const u8{ &.{ "routing", "cold" }, &.{"chaos"}, &.{ "routing", "warm" } }) |filters| {
        const tests = b.addTest(.{ .root_module = module, .filters = filters });
        b.getInstallStep().dependOn(&tests.step);
    }
    @import("compile_memory.zig").applyMemoryOverrides(b);
}
""")

            def configure(*options):
                return subprocess.run(
                    [
                        os.environ.get("ZIG", "zig"),
                        "build",
                        "--print-configuration",
                        *options,
                    ],
                    cwd=fixture,
                    text=True,
                    capture_output=True,
                )

            for options, inference, consumer in (
                ([], 1024, 4096),
                (["-Dmemory-overrides=inference=36GiB"], 36 << 30, 4096),
                (["-Dmemory-overrides=inference=513B"], 768, 4096),
                (
                    ["-Dmemory-overrides=antfly-inference-core=2MiB,consumer=8GiB"],
                    2 << 20,
                    8 << 30,
                ),
            ):
                result = configure(*options)
                self.assertEqual(result.returncode, 0, result.stderr)
                claims = re.findall(
                    r'\.name = "compile lib (\S+) [^"]+",.*?\.max_rss = (\d+),',
                    result.stdout,
                    re.DOTALL,
                )
                self.assertEqual(
                    {name: int(size) for name, size in claims},
                    {"antfly-inference-core": inference, "consumer": consumer},
                )
            for value, diagnostic in (
                ("absent=1GiB", "no compiler artifact named"),
                ("inference=0", "positive size"),
                ("inference=1TiB", "scheduler limit"),
                ("inference=oops", "invalid memory reservation"),
                (
                    "inference=1GiB,antfly-inference-core=2GiB",
                    "duplicate memory override",
                ),
            ):
                result = configure(f"-Dmemory-overrides={value}")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(diagnostic, result.stderr)

            result = configure("-Dmemory-overrides=test=3GiB")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(
                "ambiguous -Dmemory-overrides name 'test' matches 3 compiler steps",
                result.stderr,
            )
            rows = [
                line.split("[lib.zig] ", 1)[1]
                for line in result.stderr.splitlines()
                if line.startswith("  compile ") and "[lib.zig] " in line
            ]
            self.assertEqual(rows, ["(filter: chaos)", "(filter: routing) (2 steps)"])

    def test_ci_unit_watchdog_leaves_runtime_after_cold_compilation(self):
        workflow = (SCRIPT.parents[2] / ".github/workflows/zig-tests.yml").read_text(
            encoding="utf-8"
        )
        monitor = (SCRIPT.parents[2] / "scripts/ci/run-zig-unit-tests.sh").read_text(
            encoding="utf-8"
        )
        defaults = {}
        for kind in ("IDLE", "HARD"):
            match = re.search(rf"ANTFLY_UNIT_WATCHDOG_{kind}_SECS:-(\d+)", monitor)
            self.assertIsNotNone(match)
            defaults[kind] = int(match.group(1))
        self.assertEqual(defaults["IDLE"], 30 * 60)
        # Cold Linux compilation was still making progress at the old 90-minute
        # cutoff. Both jobs must leave room for execution and artifact upload.
        self.assertGreaterEqual(defaults["HARD"], 150 * 60)
        self.assertLess(defaults["IDLE"], defaults["HARD"])
        for name in ("zig-base-tests", "zig-full-tests"):
            job = re.search(
                rf"^  {name}:\n(.*?)(?=^  [a-z][a-z0-9-]*:|\Z)",
                workflow,
                re.MULTILINE | re.DOTALL,
            )
            self.assertIsNotNone(job)
            self.assertIn("bash scripts/ci/run-zig-unit-tests.sh", job.group(1))
            self.assertIn("name: Retain unit test progress", job.group(1))
            outer = re.search(
                r"^    timeout-minutes: (\d+)$", job.group(1), re.MULTILINE
            )
            self.assertIsNotNone(outer)
            self.assertGreaterEqual(
                int(outer.group(1)) * 60 - defaults["HARD"], 30 * 60
            )

    def test_base_benchmark_gate_uses_qualified_compiler_and_memory_admission(self):
        workflow = (SCRIPT.parents[2] / ".github/workflows/zig-tests.yml").read_text()
        job = workflow.split("  zig-base-tests:\n", 1)[1].split(
            "  zig-full-tests:\n", 1
        )[0]
        compiler = job.split("      - name: Install glibc-linked Zig\n", 1)[1].split(
            "      - name:", 1
        )[0]
        self.assertIn("steps.toolchain.outputs.zig_nix_attribute", compiler)
        self.assertIn("steps.toolchain.outputs.zig_version", compiler)
        self.assertIn("dynamically linked", compiler)
        benchmark = job.split(
            "      - name: Compile consolidated storage and graph benchmark contracts\n",
            1,
        )[1].split("      - name:", 1)[0]
        self.assertIn("python3 tools/run_bounded_zig_build.py", benchmark)
        self.assertIn("--build-file ./build.zig", benchmark)
        self.assertIn("antfly-storage-bench antfly-graph-bench", benchmark)
        self.assertIn("-Doptimize=debug -Dcpu=baseline", benchmark)
        self.assertIn("-Dstrip=true", benchmark)
        self.assertNotIn("-j1", benchmark)

    def test_ci_scheduler_caps_admit_the_storage_compile_claim(self):
        # Check the reservations used by the physical engine and runtime adapter.
        workflow = (SCRIPT.parents[2] / ".github/workflows/zig-tests.yml").read_text(
            encoding="utf-8"
        )
        claim = subprocess.run(
            [
                os.environ.get("ZIG", "zig"),
                "run",
                "--dep",
                "profiles",
                "-Mroot=tools/runtime_storage_compile_claim.zig",
                "-Mprofiles=build_memory_profile_test.zig",
            ],
            cwd=SCRIPT.parents[1],
            check=True,
            capture_output=True,
            text=True,
        )
        # These CI caps apply to Linux; the separate macOS reservation is
        # checked by the runtime profile tests above.
        # Physical storage is its own archive. The distributed reservation no
        # longer includes DB codegen and cannot establish this admission check.
        unit_required, e2e_required = map(int, claim.stderr.split())
        self.assertGreater(unit_required, 0)
        self.assertGreater(e2e_required, 0)
        caps = re.findall(r"--max-rss-cap (\d+)", workflow)
        self.assertTrue(caps)
        for cap in caps:
            self.assertGreaterEqual(int(cap), unit_required)

        # Check the effective job budget, not just the command-line cap. Match
        # each job's profile inside the 24 GiB pod. Include E2E builders that
        # do not pass --max-rss-cap at all.
        jobs = dict(
            re.findall(
                r"^  ([a-z][a-z0-9-]*):\n(.*?)(?=^  [a-z][a-z0-9-]*:|\Z)",
                workflow,
                re.MULTILINE | re.DOTALL,
            )
        )
        expected_runners = {
            "zig-base-tests": "arc-antfly-heavy",
            "zig-full-tests": "arc-antfly-heavy",
            "zig-build-cache-tests": "arc-antfly-heavy",
            "e2e-base-build": "arc-antfly-heavy",
            "e2e-full-build": "arc-antfly-heavy",
        }
        for job, runner in expected_runners.items():
            with self.subTest(job=job):
                self.assertIn(f"    runs-on: {runner}\n", jobs[job])
                e2e = job in ("e2e-base-build", "e2e-full-build")
                required = e2e_required if e2e else unit_required
                if e2e:
                    # Compilation needs job-owned scratch on the heavy PVC,
                    # not the runtime runner's 10 GiB ephemeral filesystem.
                    self.assertIn("mountpoint -q /mnt/cache", jobs[job])
                    self.assertIn("$cache_root/zig-local", jobs[job])
                    self.assertIn("$cache_root/zig-global", jobs[job])
                    self.assertIn("$cache_root/tmp", jobs[job])
                    self.assertIn("Release completed E2E build scratch", jobs[job])
                budget = re.search(
                    r'^      ANTFLY_ZIG_MAX_RSS: "(\d+)"$',
                    jobs[job],
                    re.MULTILINE,
                )
                self.assertIsNotNone(budget, "declare the ARC compiler budget")
                configured = budget.group(1)
                # Keep driver, fixture pages and runtime tests inside the pod
                # envelope while admitting two 8 GiB compiler steps together.
                self.assertEqual(int(configured), (18 if e2e else 20) * 1024**3)
                self.assertGreaterEqual(int(configured), 2 * 8 * 1024**3)
                # The observed OOM overlapped three default 7 GiB compiles,
                # whose combined physical RSS exceeded the 24 GiB pod limit.
                self.assertLess(int(configured), 3 * 7 * 1024**3)
                with mock.patch.dict(
                    os.environ, {launcher.MAX_RSS_ENV: configured}, clear=True
                ):
                    self.assertGreaterEqual(launcher.detect_max_rss(), required)
                    for cap in caps:
                        self.assertGreaterEqual(
                            launcher.detect_max_rss(int(cap)), required
                        )

    def test_environment_override_is_used_as_exact_budget(self):
        with mock.patch.dict(os.environ, {launcher.MAX_RSS_ENV: "123456"}):
            self.assertEqual(123456, launcher.detect_max_rss())

    def test_invalid_environment_override_is_rejected(self):
        with mock.patch.dict(os.environ, {launcher.MAX_RSS_ENV: "not-bytes"}):
            with self.assertRaisesRegex(RuntimeError, "positive byte count"):
                launcher.detect_max_rss()

    def test_detected_memory_limit_reserves_twenty_percent_headroom(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch.object(
                launcher,
                "detect_memory_limit",
                return_value=10_000,
            ):
                self.assertEqual(8_000, launcher.detect_max_rss())

    def test_workload_cap_limits_a_large_host(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch.object(
                launcher,
                "detect_memory_limit",
                return_value=64 * 1024 * 1024 * 1024,
            ):
                self.assertEqual(
                    16 * 1024 * 1024 * 1024,
                    launcher.detect_max_rss(16 * 1024 * 1024 * 1024),
                )

    def test_uncapped_build_uses_detected_host_budget(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch.object(
                launcher, "detect_memory_limit", return_value=40_000
            ):
                self.assertEqual(32_000, launcher.detect_max_rss())

    def test_ci_cap_admits_storage_kernel_without_overriding_small_cgroup(self):
        cap = 22 * 1024 * 1024 * 1024
        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch.object(
                launcher, "detect_memory_limit", return_value=64 * 1024**3
            ):
                self.assertEqual(cap, launcher.detect_max_rss(cap))
            with mock.patch.object(
                launcher, "detect_memory_limit", return_value=16 * 1024**3
            ):
                self.assertEqual(int(16 * 1024**3 * 0.8), launcher.detect_max_rss(cap))

    def test_command_adds_missing_scheduler_options(self):
        command = launcher.build_command(
            "zig",
            ["build", "antfly-unit-test", "-Doptimize=debug"],
            Path("/tmp/patched-runner.zig"),
            10_000,
        )

        self.assertEqual(
            [
                "zig",
                "build",
                "antfly-unit-test",
                "-Doptimize=debug",
                "--build-runner",
                "/tmp/patched-runner.zig",
                "--maxrss",
                "10000",
            ],
            command,
        )

    def test_command_preserves_explicit_scheduler_options(self):
        arguments = [
            "build",
            "antfly-unit-test",
            "--build-runner=/tmp/ci-runner.zig",
            "--maxrss=20000",
        ]

        self.assertEqual(
            ["zig", *arguments],
            launcher.build_command("zig", arguments, Path("unused"), 10_000),
        )

    def test_command_adds_scheduler_options_before_runtime_arguments(self):
        command = launcher.build_command(
            "zig",
            ["build", "antfly-metadata-test", "--", "reconciler test"],
            Path("/tmp/patched-runner.zig"),
            10_000,
        )

        self.assertEqual(
            [
                "zig",
                "build",
                "antfly-metadata-test",
                "--build-runner",
                "/tmp/patched-runner.zig",
                "--maxrss",
                "10000",
                "--",
                "reconciler test",
            ],
            command,
        )

    def test_newer_unrecognized_zig_uses_stock_runner(self):
        with mock.patch.object(launcher, "zig_lib_dir", return_value=Path("/zig/lib")):
            with mock.patch.object(
                launcher,
                "patch_build_runner",
                side_effect=RuntimeError("unknown runner"),
            ):
                with mock.patch.object(launcher, "zig_version", return_value="0.17.0"):
                    self.assertIsNone(
                        launcher.prepare_build_runner("zig", Path("/tmp/patched.zig"))
                    )

    def test_unrecognized_zig_0_16_runner_fails_closed(self):
        with mock.patch.object(launcher, "zig_lib_dir", return_value=Path("/zig/lib")):
            with mock.patch.object(
                launcher,
                "patch_build_runner",
                side_effect=RuntimeError("unknown runner"),
            ):
                with mock.patch.object(launcher, "zig_version", return_value="0.16.0"):
                    with self.assertRaisesRegex(RuntimeError, "unknown runner"):
                        launcher.prepare_build_runner("zig", Path("/tmp/patched.zig"))

    def test_print_max_rss_uses_shared_host_aware_detection(self):
        with mock.patch.object(sys, "argv", [str(SCRIPT), "--print-max-rss"]):
            with mock.patch.object(launcher, "detect_max_rss", return_value=123_456):
                output = io.StringIO()
                with mock.patch("sys.stdout", output):
                    self.assertEqual(0, launcher.main())
        self.assertEqual("123456\n", output.getvalue())


if __name__ == "__main__":
    unittest.main()
