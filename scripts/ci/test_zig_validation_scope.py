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

"""Exercise the Zig workflow's actual Git path filter against tracked inputs."""

import ast
import json
import os
import re
import shlex
import subprocess
import tarfile
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def lake_fixture_command(fixture, options=(), *, report_dir=None):
    # Exercise the real argument parser and print the array at the call site.
    # Never run the MinIO setup, build wrapper or compiler.
    invocation = fixture.split("python3 tools/run_bounded_zig_build.py -- ", 1)[1]
    # bash -c has no BASH_SOURCE. Supply the real script location as $0.
    setup = fixture[: fixture.index("\nversion=")].replace("${BASH_SOURCE[0]}", "$0")
    script = setup + "\nprintf '%s\\n' " + invocation.split(" 2>&1", 1)[0] + "\n"
    if report_dir is not None:
        script += "report_dir=" + shlex.quote(str(report_dir)) + "\n"
        script += invocation[invocation.index('python3 - "${report_dir}"') :]
    script_path = ROOT / "scripts/test-lake-s3-integration.sh"
    return subprocess.run(
        ["bash", "-c", script, str(script_path), *options],
        capture_output=True,
        text=True,
    )


class ZigValidationScopeTests(unittest.TestCase):
    def test_native_sources_release_requires_retained_checkpoint_pages(self):
        checkpoint = "TestLocalAntflyCheckpointRead"
        driver = (ROOT / "scripts/ci/check_source_native.py").read_text()
        self.assertIn('"ANTFLY_SOURCE_SMOKE_ENGINE": "local"', driver)
        selectors = [
            ast.literal_eval(node.elts[i + 1])
            for node in ast.walk(ast.parse(driver))
            if isinstance(node, ast.List)
            for i, arg in enumerate(node.elts)
            if isinstance(arg, ast.Constant) and arg.value == "-run"
        ]
        # Execute just the ladder's evidence check against synthetic Go output.
        ladder = (ROOT / "scripts/ci/zig-statement-ladder.sh").read_text()
        source = ladder.split('tee "$reports/sources.log"', 1)[1]
        loop = source.split("for observed in", 1)[1].split("\n    done", 1)[0]
        names = shlex.split(loop.split("; do", 1)[0].replace("\\\n", " "))
        self.assertIn(checkpoint, names)
        for name in names:
            case = name.split("/", 1)[0]
            selected = [s for s in selectors if re.fullmatch(s, case)]
            self.assertEqual(len(selected), 1, case)

        successes = "".join(
            ("    " if "/" in name else "") + f"--- PASS: {name} (1.00s)\n"
            for name in names
            if name != checkpoint
        )
        passed = f"--- PASS: {checkpoint} (0.25s)"
        script = "for observed in" + loop + "\n    done\n"
        with tempfile.TemporaryDirectory() as reports:
            for line in (
                passed,
                f"--- SKIP: {checkpoint} (0.00s)",
                f"--- PASS: {checkpoint}Other (0.25s)",
                f"log: {passed}",
                "testing: warning: no tests to run",
            ):
                with self.subTest(line=line):
                    (Path(reports) / "sources.log").write_text(successes + line + "\n")
                    result = subprocess.run(
                        ["bash", "-eu", "-c", script],
                        env={**os.environ, "reports": reports},
                        capture_output=True,
                        text=True,
                    )
                    if line == passed:
                        self.assertEqual(result.returncode, 0, result.stderr)
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn(checkpoint, result.stderr)

    def test_recovery_builds_do_not_require_local_inference(self):
        fixture = ROOT / "zig/e2e/antfly/test_managed_raft_upgrade.py"
        driver = next(
            node
            for node in ast.parse(fixture.read_text()).body
            if isinstance(node, ast.FunctionDef) and node.name == "managed_raft_driver"
        )
        recovery_args = [
            arg.value
            for node in ast.walk(driver)
            if isinstance(node, ast.List)
            for arg in node.elts
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str)
        ]
        backup = (ROOT / "scripts/test-backup-s3-integration.sh").read_text()
        backup_args = shlex.split(backup.rsplit("zig build ", 1)[1])
        for args, step in (
            (recovery_args, "install-managed-raft-recovery-tests"),
            (backup_args, "antfly-api-storage-authority-test"),
        ):
            self.assertIn(step, args)
            for prefix, value in (
                ("-Dlocal-inference=", "false"),
                ("-Dstrip=", "true"),
                ("-j", "1"),
            ):
                self.assertEqual(
                    [arg for arg in args if arg.startswith(prefix)], [prefix + value]
                )

    def test_sdk_zig_outputs_use_the_existing_build_volume(self):
        workflow = (ROOT / ".github/workflows/sdks-ci.yml").read_text()
        block = workflow.split("      - name: Prepare SDK build caches\n", 1)[1]
        command = textwrap.dedent(
            block.split("run: |\n", 1)[1].split("\n      - name:", 1)[0]
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            checkout, volume = root / "checkout", root / "volume"
            (checkout / "zig").mkdir(parents=True)
            env_file = root / "env"
            subprocess.run(
                ["bash", "-c", command],
                cwd=checkout,
                check=True,
                env={
                    **os.environ,
                    "GITHUB_WORKSPACE": str(checkout),
                    "SDK_CI_WORK_DIR": str(volume),
                    "GITHUB_ENV": str(env_file),
                },
            )
            for local, destination in (
                (".zig-cache", "zig-cache"),
                ("zig-out", "zig-out"),
            ):
                output = checkout / "zig" / local / "probe"
                output.write_text("artifact")
                self.assertEqual(
                    (volume / destination / "probe").read_text(), "artifact"
                )
            self.assertIn(
                f"ZIG_GLOBAL_CACHE_DIR={checkout}/zig/.zig-cache/global",
                env_file.read_text(),
            )

    def test_owner_qualification_reuses_stripped_lake_and_audits_archives(self):
        workflow = (ROOT / ".github/workflows/zig-owner-qualification.yml").read_text()
        fixture = (ROOT / "scripts/test-lake-s3-integration.sh").read_text()
        builds = [
            shlex.split(line)
            for line in workflow.splitlines()
            if "tools/run_bounded_zig_build.py -- build" in line or "zig build " in line
        ]
        native = next(
            args for args in builds if "lake-execution-abi-integration-test" in args
        )
        archives = next(args for args in builds if "runtime-archives" in args)
        self.assertIn("opaque-read-session-test", archives)
        self.assertIn("tools/check_owner_archive_symbols.py --report", workflow)
        self.assertIn("run: scripts/test-lake-s3-integration.sh", workflow)
        self.assertIn('env -i PATH="${PATH}" HOME="${fixture_dir}"', fixture)
        result = lake_fixture_command(fixture)
        self.assertEqual(result.returncode, 0, result.stderr)
        replay = result.stdout.splitlines()
        self.assertIn("lake-execution-abi-integration-test", replay)
        self.assertIn("LAKE_S3_QUALIFIED source=s3", fixture)
        self.assertTrue(
            any("storage-fd-admission-link-test" in args for args in builds)
        )
        for args in [*builds, replay]:
            self.assertEqual(
                [arg for arg in args if arg.startswith("-Dstrip=")], ["-Dstrip=true"]
            )
        self.assertEqual(
            sorted(arg for arg in native if arg.startswith("-D")),
            sorted(arg for arg in replay if arg.startswith("-D")),
        )

    def test_lake_fixture_selects_only_the_requested_inference_mode(self):
        fixture = (ROOT / "scripts/test-lake-s3-integration.sh").read_text()
        for options, expected in (
            ([], []),
            (["--no-local-inference"], ["-Dlocal-inference=false"]),
            (["-Dstrip=false"], None),
            (["--no-local-inference", "-j8"], None),
            (["--no-local-inference", "--no-local-inference"], None),
            (["--memory-overrides", "/tmp/name=8GiB"], None),
            (["--memory-overrides", "owner=8GiB\n-j9"], None),
            (
                [
                    "--memory-overrides",
                    "owner=8GiB",
                    "--memory-overrides",
                    "other=1GiB",
                ],
                None,
            ),
        ):
            with self.subTest(options=options):
                result = lake_fixture_command(fixture, options)
                if expected is None:
                    self.assertEqual(result.returncode, 2)
                    self.assertFalse(result.stdout)
                    continue
                self.assertEqual(result.returncode, 0, result.stderr)
                args = result.stdout.splitlines()
                self.assertEqual(
                    [a for a in args if a.startswith("-Dlocal-inference=")], expected
                )
                self.assertEqual(
                    [a for a in args if a.startswith("-Dstrip=")], ["-Dstrip=true"]
                )
                self.assertEqual([a for a in args if a.startswith("-j")], ["-j1"])

    def test_lake_receipt_identifies_minio_and_the_exact_public_build_arguments(self):
        fixture = (ROOT / "scripts/test-lake-s3-integration.sh").read_text()
        module = {
            "Path": "github.com/minio/minio",
            "Version": "v0.0.0-20250422221226-0d7408fc9969",
            "Sum": "h1:module",
            "GoModSum": "h1:go-mod",
        }
        overrides = (
            "antfly-runtime-api_kernel=11GiB,antfly-storage-kernel=11GiB,"
            "antfly-storage-engine=11GiB,antfly-runtime-distributed=11GiB"
        )
        for options in (
            [],
            ["--no-local-inference"],
            ["--memory-overrides", overrides],
            ["--memory-overrides", overrides, "--no-local-inference"],
        ):
            with (
                self.subTest(options=options),
                tempfile.TemporaryDirectory() as temporary,
            ):
                root = Path(temporary)
                (root / "source-module.json").write_text(
                    json.dumps(
                        module
                        | {
                            "Dir": str(root / "cache"),
                            "Info": str(root / "module.info"),
                            "Origin": {"URL": "private-origin"},
                        }
                    )
                )
                (root / "binary-sha256.txt").write_text("b" * 64 + "\n")
                (root / "test.log").write_text(
                    "LAKE_S3_QUALIFIED source=s3 artifacts=s3 catalog=managed "
                    "pinned=7 head=8 missing_head=fenced incarnation=fenced "
                    "retired=fenced\n"
                )
                result = lake_fixture_command(fixture, options, report_dir=root)
                self.assertEqual(result.returncode, 0, result.stderr)
                body = (root / "result.json").read_text()
                report = json.loads(body)
                self.assertIs(report["passed"], True)
                self.assertEqual(report["zig_build_args"], result.stdout.splitlines())
                self.assertEqual(
                    report["zig_build_args"][:2],
                    ["build", "lake-execution-abi-integration-test"],
                )
                args = report["zig_build_args"]
                self.assertIs(
                    report["local_inference"], "--no-local-inference" not in options
                )
                self.assertEqual([a for a in args if a.startswith("-j")], ["-j1"])
                self.assertEqual(
                    [a for a in args if a.startswith("-Dmemory-overrides=")],
                    [f"-Dmemory-overrides={overrides}"] if overrides in options else [],
                )
                self.assertIs(report["strip"], True)
                self.assertEqual(report["source_module"], module)
                self.assertEqual(report["minio_binary_sha256"], "b" * 64)
                self.assertEqual(report["binary_sha256"], report["minio_binary_sha256"])
                self.assertNotIn(str(root), body)
                self.assertNotIn("private-origin", body)

    def test_lake_receipt_requires_successful_s3_marker(self):
        fixture = (ROOT / "scripts/test-lake-s3-integration.sh").read_text()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "test.log").write_text("Skipped S3 integration test\n")
            result = lake_fixture_command(fixture, report_dir=root)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("missing successful real S3 completion marker", result.stderr)
            self.assertFalse((root / "result.json").exists())

    def test_owner_cache_policy_overrides_setup_zig_defaults(self):
        workflow = (ROOT / ".github/workflows/zig-owner-qualification.yml").read_text()
        jobs = dict(
            re.findall(r"\n  ([\w-]+):\n(.*?)(?=\n  [\w-]+:\n|\Z)", workflow, re.DOTALL)
        )
        selected = [
            (name, block)
            for name, block in jobs.items()
            if "Place compiler caches on the build runner volume" in block
        ]
        self.assertEqual(len(selected), 3)
        for name, block in selected:
            self.assertLess(
                block.index("uses: mlugg/setup-zig"),
                block.index("Place compiler caches"),
            )
            step = block.split(
                "      - name: Place compiler caches on the build runner volume\n", 1
            )[1]
            command = textwrap.dedent(
                step.split("run: |\n", 1)[1].split("\n      - ", 1)[0]
            )
            profiles = ("",)
            if name == "linux-production-ownership":
                self.assertIn("OWNER_PROFILE: ${{ matrix.profile }}", block)
                profiles = ("archive", "sessions", "capture", "publication")
            for profile in profiles:
                with (
                    self.subTest(job=name, profile=profile),
                    tempfile.TemporaryDirectory() as temporary,
                ):
                    root = Path(temporary)
                    checkout, volume = root / "checkout", root / "volume"
                    (checkout / "zig").mkdir(parents=True)
                    volume.mkdir()
                    env_file = root / "env"
                    # Reproduce the preceding action's cache override. The step
                    # must replace it rather than relying on workflow-level env.
                    env_file.write_text(
                        f"ZIG_LOCAL_CACHE_DIR={checkout}/.zig-cache\nZIG_GLOBAL_CACHE_DIR={checkout}/.zig-cache\n"
                    )
                    subprocess.run(
                        ["bash", "-c", command.replace("/mnt/cache", str(volume))],
                        cwd=checkout,
                        check=True,
                        env={
                            **os.environ,
                            **({"OWNER_PROFILE": profile} if profile else {}),
                            "GITHUB_WORKSPACE": str(checkout),
                            "GITHUB_ENV": str(env_file),
                        },
                    )
                    actual = dict(
                        line.split("=", 1) for line in env_file.read_text().splitlines()
                    )
                    self.assertEqual(
                        actual["ZIG_LOCAL_CACHE_DIR"], str(checkout / "zig/.zig-cache")
                    )
                    self.assertEqual(
                        Path(actual["ZIG_LOCAL_CACHE_DIR"]).resolve(),
                        (volume / "operation-owners" / profile / "zig-cache").resolve(),
                    )
                    self.assertEqual(
                        actual["ZIG_GLOBAL_CACHE_DIR"],
                        str(checkout / "zig/.zig-cache/global"),
                    )

    def test_vopr_qualification_is_an_optional_admitted_suite(self):
        config = json.loads((ROOT / ".github/scripts/pr-ci-config.json").read_text())
        suite = next(suite for suite in config["suites"] if suite["id"] == "vopr")
        self.assertEqual(suite["label"], "ci:vopr")
        self.assertEqual(suite["workflow"], "zig-vopr-pr.yml")
        wrapper = (ROOT / ".github/workflows/zig-vopr-pr.yml").read_text()
        self.assertIn("uses: ./.github/workflows/pr-ci-admission.yml", wrapper)
        self.assertIn("suite: ${{ inputs.full_soak && 'soak' || 'vopr' }}", wrapper)
        self.assertIn("qualification_only: ${{ !inputs.full_soak }}", wrapper)
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        self.assertNotIn("vopr-qualification:", workflow)
        self.assertIn("vopr-test", workflow)
        self.assertIn("vopr-build", workflow)

    def test_e2e_debug_build_honors_strip_policy(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            script = root / "scripts/ci/zig-build-e2e-binaries.sh"
            script.parent.mkdir(parents=True)
            script.write_bytes((ROOT / script.relative_to(root)).read_bytes())
            zig = root / "bin/zig"
            zig.parent.mkdir()
            zig.write_text("#!/bin/sh\nexit 0\n")
            zig.chmod(0o755)
            runner = root / "zig/tools/run_bounded_zig_build.py"
            runner.parent.mkdir(parents=True)
            runner.write_text("import json, sys\nprint(json.dumps(sys.argv[1:]))\n")
            binary = root / "zig/zig-out/bin/antfly"
            binary.parent.mkdir(parents=True)
            binary.touch()
            for ci, override, expected in (
                ("true", "", "true"),
                ("true", "false", "false"),
                ("false", "", "false"),
                ("false", "true", "true"),
            ):
                with self.subTest(ci=ci, override=override):
                    result = subprocess.run(
                        ["bash", str(script)],
                        check=True,
                        capture_output=True,
                        text=True,
                        env={
                            **os.environ,
                            "CI": ci,
                            "ANTFLY_CI_ZIG_STRIP": override,
                            "ANTFLY_CI_BUILD_CAPI": "false",
                            "ANTFLY_CI_ZIG_CUDA": "false",
                            "ANTFLY_CI_ZIG_OPTIMIZE": "debug",
                            "PATH": str(zig.parent) + os.pathsep + os.environ["PATH"],
                            "ZIG_LOCAL_CACHE_DIR": str(root / ".zig-cache"),
                            "ZIG_GLOBAL_CACHE_DIR": str(root / ".zig-cache/global"),
                        },
                    )
                    args = json.loads(result.stdout.splitlines()[-1])
                    self.assertIn("-Doptimize=debug", args)
                    self.assertEqual(
                        [a for a in args if a.startswith("-Dstrip=")],
                        [f"-Dstrip={expected}"],
                    )

    def test_e2e_archives_package_the_selected_executables(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        jobs = dict(
            re.findall(r"\n  ([\w-]+):\n(.*?)(?=\n  [\w-]+:\n|\Z)", workflow, re.DOTALL)
        )
        selector = textwrap.dedent(
            jobs["grep-qualification"]
            .split("name: Identify the standalone grep package", 1)[1]
            .split("run: |\n", 1)[1]
            .split("\n      - ", 1)[0]
        )
        for job, flavor, full, cli in (
            ("e2e-base-build", "base", False, "antfly-grep"),
            ("e2e-base-build", "base", False, "grepaf"),
            ("e2e-base-build", "base", True, "grepaf"),
            ("e2e-full-build", "full", True, "antfly-grep"),
            ("e2e-full-build", "full", True, "grepaf"),
        ):
            with self.subTest(job=job, full=full), tempfile.TemporaryDirectory() as tmp:
                self.assertIn('ANTFLY_CI_ZIG_STRIP: "true"', jobs[job])
                step = re.search(
                    r"^      - name: Package E2E executable\n(.*?)(?=^      - |\Z)",
                    jobs[job],
                    re.MULTILINE | re.DOTALL,
                )
                self.assertIsNotNone(step)
                run = step[1].split("        run: ", 1)[1]
                command = (
                    textwrap.dedent(run.split("\n", 1)[1])
                    if run.startswith("|")
                    else run.strip()
                )
                root = Path(tmp)
                self.assertIn("- *grep_package", jobs[job])
                manifest = root / "zig/pkg" / cli / "compatibility.json"
                manifest.parent.mkdir(parents=True)
                manifest.write_text("{}")
                github_env = root / "env"
                subprocess.run(
                    ["bash", "-eu", "-c", selector],
                    cwd=root,
                    env={**os.environ, "GITHUB_ENV": str(github_env)},
                    check=True,
                )
                key, name = github_env.read_text().strip().split("=")
                self.assertEqual((key, name), ("CI_GREP_CLI", cli))
                expected = {"zig-out/bin/antfly", f"zig-out/bin/{cli}"}
                if full:
                    expected.add("zig-out/bin/antfly-inference-http-server")
                # Ordinary base packaging must also work when the optimized
                # executable was never built. Verify contents and permissions
                # of the real tar command rather than its shell spelling.
                for member in expected:
                    binary = root / "zig" / member
                    binary.parent.mkdir(parents=True, exist_ok=True)
                    binary.write_text(member)
                    binary.chmod(0o755)
                subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", command],
                    cwd=root,
                    env={
                        **os.environ,
                        "RUNNER_TEMP": tmp,
                        "FULL_VALIDATION": str(full).lower(),
                        key: name,
                        # Match Linux tar without macOS AppleDouble metadata.
                        "COPYFILE_DISABLE": "1",
                    },
                    check=True,
                )
                with tarfile.open(root / f"antfly-e2e-{flavor}.tar.gz") as archive:
                    self.assertEqual(set(archive.getnames()), expected)
                    for member in expected:
                        self.assertEqual(
                            archive.extractfile(member).read().decode(), member
                        )
                        self.assertEqual(archive.getmember(member).mode & 0o777, 0o755)

    def test_full_validation_job_admission_and_build_reuse(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        blocks = dict(
            re.findall(r"\n  ([\w-]+):\n(.*?)(?=\n  [\w-]+:\n|\Z)", workflow, re.DOTALL)
        )

        def selected(
            job,
            *,
            full=False,
            pr="7",
            event="workflow_dispatch",
            matrix=False,
            **overrides,
        ):
            values = {
                "inputs.full_validation": full,
                "inputs.pr_number": pr,
                "inputs.validation_scope": "all",
                "github.run_attempt": 1,
                "github.event_name": event,
                "github.ref": "refs/heads/main",
                "github.event.schedule": "",
                "needs.admission.result": "success",
                "needs.changes.result": "success",
                "needs.changes.outputs.zig_tests": "true",
                "needs.changes.outputs.model_check": "true",
                "needs.changes.outputs.trace_validate": "true",
                "needs.changes.outputs.e2e": "true",
                "needs.e2e-base-build.result": "success" if pr else "skipped",
                "needs.e2e-base-plan.result": "success",
                "needs.e2e-full-build.result": "skipped" if pr else "success",
            }
            values.update(overrides)
            condition = (
                blocks[job]
                .split("include: >-", 1)[1]
                .split("fromJSON(", 1)[1]
                .split(") }}", 1)[0]
                if matrix
                else blocks[job].split("${{", 1)[1].split("}}", 1)[0]
            )
            condition = re.sub(
                r"\b(?:inputs|github|needs)\.[\w.-]+",
                lambda m: repr(values[m[0]]),
                condition,
            )
            condition = (
                condition.replace("!cancelled()", "True")
                .replace("success()", "True")
                .replace("always()", "True")
            )
            condition = (
                re.sub(r"!(?!=)", "not ", condition)
                .replace("&&", " and ")
                .replace("||", " or ")
            )
            result = eval(" ".join(condition.split()), {"__builtins__": {}})
            return json.loads(result) if matrix else bool(result)

        # Grep selects one profile for the same admitted suite as its gate.
        # Full validation must not rerun the base compile/test job as well.
        grep_profiles = (
            ({}, "base", 500),
            ({"full": True}, "full", 5000),
            ({"pr": "", "event": "push"}, "full", 5000),
            ({"pr": "", "event": "merge_group"}, "full", 5000),
            ({"pr": ""}, "full", 5000),
            (
                {"pr": "", "event": "schedule", "github.event.schedule": "0 8 * * *"},
                "full",
                5000,
            ),
            (
                {"pr": "", "event": "schedule", "github.event.schedule": "0 3 * * 0"},
                "base",
                500,
            ),
        )
        for context, suite, count in grep_profiles:
            with self.subTest(grep_context=context):
                self.assertTrue(selected("grep-qualification", **context))
                self.assertEqual(
                    selected("grep-qualification", matrix=True, **context),
                    [{"suite": suite, "cases": count}],
                )
        for context in (
            {"needs.admission.result": "failure"},
            {"github.run_attempt": 2},
            {
                "needs.changes.outputs.zig_tests": "false",
                "needs.changes.outputs.model_check": "false",
                "needs.changes.outputs.trace_validate": "false",
            },
            {"pr": "", "inputs.validation_scope": "inference-e2e"},
            {"pr": "", "event": "push", "github.ref": "refs/heads/other"},
        ):
            with self.subTest(grep_skipped=context):
                self.assertFalse(selected("grep-qualification", **context))
        grep = blocks["grep-qualification"]
        self.assertIn("name: zig-${{ matrix.suite }} / grep", grep)
        self.assertIn("needs: [admission, changes]", grep)
        self.assertIn("DIFFERENTIAL_CASES: ${{ matrix.cases }}", grep)
        self.assertIn('--cases "$DIFFERENTIAL_CASES"', grep)
        self.assertIn("install grep-test grep-fixture-build", grep)
        self.assertIn("test_grep_packaging.py", grep)
        benchmarks = grep.split(
            "      - name: Benchmark native CPU and cache configurations\n", 1
        )[1].split("\n      - ", 1)[0]
        self.assertIn("if: matrix.suite == 'full'", benchmarks)
        self.assertIn("--extended --codecs", benchmarks)
        self.assertIn("for jobs in 1 2 4 8;", benchmarks)
        self.assertIn("name: zig-${{ matrix.suite }}-grep", grep)
        for gate in ("zig-base", "zig-full"):
            self.assertIn("grep-qualification]", blocks[gate])
            self.assertIn(
                "GREP_RESULT: ${{ needs.grep-qualification.result }}", blocks[gate]
            )
            self.assertIn('test "$GREP_RESULT" = "success"', blocks[gate])

        full_jobs = [
            "zig-full-tests",
            "zig-build-cache-tests",
            "zig-full",
            "e2e-full-tests",
            "e2e-full",
            "arm64-codec",
        ]
        base_jobs = [
            "zig-base-tests",
            "zig-base-lite-models",
            "zig-base",
            "e2e-base-tests",
            "e2e-base",
        ]
        self.assertTrue(selected("e2e-base-plan"))
        self.assertTrue(selected("e2e-base-plan", full=True))
        self.assertTrue(selected("e2e-base-plan", pr="", event="push"))
        self.assertFalse(
            selected(
                "e2e-base-plan", full=True, **{"needs.admission.result": "failure"}
            )
        )
        self.assertFalse(
            selected(
                "e2e-full-tests", full=True, **{"needs.e2e-base-plan.result": "failure"}
            )
        )
        for job in full_jobs:
            with self.subTest(job=job):
                self.assertTrue(selected(job, full=True))
                self.assertTrue(selected(job, pr="", event="push"))
                self.assertFalse(
                    selected(job, full=True, **{"needs.admission.result": "failure"})
                )
                self.assertFalse(selected(job, full=True, **{"github.run_attempt": 2}))
                if job != "arm64-codec":
                    self.assertFalse(selected(job))
        for job in base_jobs:
            self.assertTrue(selected(job))
            self.assertFalse(selected(job, full=True))
            self.assertFalse(selected(job, **{"needs.admission.result": "failure"}))
            self.assertFalse(selected(job, **{"github.run_attempt": 2}))
        self.assertFalse(
            selected(
                "zig-base-lite-models", **{"needs.changes.outputs.zig_tests": "false"}
            )
        )
        self.assertTrue(
            selected("zig-base-wasm", **{"needs.changes.outputs.zig_tests": "false"})
        )
        for aggregate, context in (
            ("zig-base", {}),
            ("zig-full", {"full": True}),
            ("zig-full", {"pr": "", "event": "merge_group"}),
            ("zig-full", {"pr": "", "event": "push"}),
            ("zig-full", {"pr": ""}),
            (
                "zig-full",
                {"pr": "", "event": "schedule", "github.event.schedule": "0 8 * * *"},
            ),
            (
                "zig-base",
                {"pr": "", "event": "schedule", "github.event.schedule": "0 3 * * 0"},
            ),
        ):
            with self.subTest(wasm_selected=context):
                self.assertTrue(selected(aggregate, **context))
                self.assertTrue(selected("zig-base-wasm", **context))
                self.assertFalse(
                    selected(
                        "zig-base-wasm",
                        **context,
                        **{"needs.admission.result": "failure"},
                    )
                )
        for context in (
            {"github.run_attempt": 2},
            {"full": True, "github.run_attempt": 2},
            {"needs.changes.result": "failure"},
            {
                "needs.changes.outputs.zig_tests": "false",
                "needs.changes.outputs.model_check": "false",
                "needs.changes.outputs.trace_validate": "false",
            },
        ):
            with self.subTest(wasm_skipped=context):
                self.assertFalse(selected("zig-base-wasm", **context))
        self.assertTrue(selected("e2e-base-build", full=True))
        self.assertTrue(selected("e2e-base-low-fd"))
        self.assertTrue(selected("e2e-base-low-fd", full=True))
        self.assertFalse(selected("e2e-base-low-fd", pr="", event="push"))
        self.assertFalse(
            selected("e2e-base-tests", **{"needs.e2e-base-plan.result": "failure"})
        )
        self.assertFalse(selected("e2e-full-build", full=True))
        self.assertTrue(selected("e2e-full-build", pr="", event="push"))
        self.assertFalse(
            selected(
                "e2e-full-tests",
                full=True,
                **{"needs.e2e-base-build.result": "failure"},
            )
        )

        # Evaluate the actual aggregate shell, including independent low-FD
        # coverage. Full validation must not hide a failed specialized lane.
        aggregate = blocks["e2e-full"]
        self.assertIn(
            "e2e-base-low-fd, embedded-sdk-native, source-sdk-native, signed-native-primary, pgwire-driver-conformance, better-auth]",
            aggregate,
        )
        self.assertIn("LOW_FD_RESULT: ${{ needs.e2e-base-low-fd.result }}", aggregate)
        command = textwrap.dedent(aggregate.split("run: |\n", 1)[1]).split(
            "\n- uses:", 1
        )[0]
        for build, tests, low_fd, required, native, success in (
            ("success", "success", "success", "true", "success", True),
            ("success", "success", "failure", "true", "success", False),
            ("success", "success", "skipped", "true", "success", False),
            ("success", "success", "skipped", "false", "success", True),
            ("failure", "success", "success", "true", "success", False),
            ("success", "failure", "success", "true", "success", False),
            ("success", "success", "skipped", "false", "failure", False),
            ("success", "success", "success", "true", "skipped", False),
        ):
            with self.subTest(
                build=build, tests=tests, low_fd=low_fd, required=required
            ):
                result = subprocess.run(
                    ["bash", "-c", command],
                    env={
                        **os.environ,
                        "BUILD_RESULT": build,
                        "TEST_RESULT": tests,
                        "PLAN_RESULT": "success",
                        "LOW_FD_RESULT": low_fd,
                        "REQUIRE_LOW_FD": required,
                        "NATIVE_SDK_RESULT": native,
                        "SOURCE_SDK_RESULT": "success",
                        "SIGNED_NATIVE_RESULT": "success",
                        "PGWIRE_DRIVER_RESULT": "success",
                        "BETTER_AUTH_RESULT": "success",
                    },
                    check=False,
                    capture_output=True,
                )
                self.assertEqual(result.returncode == 0, success, result.stderr)

        self.assertTrue(selected("better-auth"))
        self.assertTrue(selected("better-auth", full=True))
        self.assertTrue(selected("better-auth", pr="", event="push"))
        self.assertFalse(
            selected(
                "better-auth",
                **{
                    "needs.e2e-base-build.result": "failure",
                    "needs.e2e-full-build.result": "skipped",
                },
            )
        )
        self.assertTrue(selected("source-sdk-native"))
        self.assertTrue(selected("source-sdk-native", full=True))
        self.assertTrue(selected("source-sdk-native", pr="", event="push"))
        self.assertFalse(
            selected(
                "source-sdk-native",
                **{
                    "needs.e2e-base-build.result": "failure",
                    "needs.e2e-full-build.result": "skipped",
                },
            )
        )
        self.assertTrue(selected("embedded-sdk-native"))
        self.assertTrue(selected("embedded-sdk-native", full=True))
        self.assertTrue(selected("embedded-sdk-native", pr="", event="push"))
        self.assertFalse(
            selected(
                "embedded-sdk-native",
                **{
                    "needs.e2e-base-build.result": "failure",
                    "needs.e2e-full-build.result": "skipped",
                },
            )
        )
        self.assertTrue(selected("signed-native-primary"))
        self.assertTrue(selected("signed-native-primary", full=True))
        self.assertTrue(selected("signed-native-primary", pr="", event="push"))
        self.assertFalse(
            selected(
                "signed-native-primary",
                **{
                    "needs.e2e-base-build.result": "failure",
                    "needs.e2e-full-build.result": "skipped",
                },
            )
        )
        signed = blocks["signed-native-primary"]
        self.assertLess(
            signed.index("install_ubuntu_packages.sh xz-utils patchelf"),
            signed.index("uses: cachix/install-nix-action@"),
        )
        self.assertIn("--focus signed-native-primary", signed)
        # The signer is a Nix executable. The verifier loads inside the
        # Ubuntu-linked Antfly process and must use that process's libc.
        copy = signed.index(
            'install -m 600 "$openssl_lib/lib/libcrypto.so.3" "$verifier"'
        )
        prepare = signed.index('patchelf --remove-rpath "$verifier"')
        preflight = signed.index("ctypes.CDLL(sys.argv[1])")
        dispatch = signed.index('--openssl-library "$verifier"')
        self.assertLess(copy, prepare)
        self.assertLess(prepare, preflight)
        self.assertLess(preflight, dispatch)
        self.assertNotIn("LD_LIBRARY_PATH", signed)
        self.assertIn('ANTFLY_PQ_OPENSSL="$openssl_bin/bin/openssl"', signed)
        self.assertTrue(selected("pgwire-driver-conformance"))
        self.assertTrue(selected("pgwire-driver-conformance", full=True))
        self.assertTrue(selected("pgwire-driver-conformance", pr="", event="push"))
        self.assertFalse(
            selected(
                "pgwire-driver-conformance",
                **{
                    "needs.e2e-base-build.result": "failure",
                    "needs.e2e-full-build.result": "skipped",
                },
            )
        )

        # Execute both actual aggregate checks: a skipped/failed driver job
        # cannot be hidden by otherwise successful E2E and native SDK results.
        for job in ("e2e-base", "e2e-full"):
            command = textwrap.dedent(blocks[job].split("run: |\n", 1)[1])
            command = command.split("\n- uses:", 1)[0]
            self.assertIn("needs.signed-native-primary.result", blocks[job])
            for driver, auth, source, signed in (
                ("success", "success", "success", "success"),
                ("failure", "success", "success", "success"),
                ("skipped", "success", "success", "success"),
                ("success", "failure", "success", "success"),
                ("success", "skipped", "success", "success"),
                ("success", "success", "failure", "success"),
                ("success", "success", "skipped", "success"),
                ("success", "success", "success", "failure"),
                ("success", "success", "success", "skipped"),
            ):
                with self.subTest(job=job, driver=driver, signed=signed):
                    result = subprocess.run(
                        ["bash", "-c", command],
                        env={
                            **os.environ,
                            "BUILD_RESULT": "success",
                            "TEST_RESULT": "success",
                            "PLAN_RESULT": "success",
                            "LOW_FD_RESULT": "success",
                            "REQUIRE_LOW_FD": "true",
                            "NATIVE_SDK_RESULT": "success",
                            "SOURCE_SDK_RESULT": source,
                            "SIGNED_NATIVE_RESULT": signed,
                            "PGWIRE_DRIVER_RESULT": driver,
                            "BETTER_AUTH_RESULT": auth,
                        },
                        check=False,
                        capture_output=True,
                    )
                    self.assertEqual(
                        result.returncode == 0,
                        driver == auth == source == signed == "success",
                        result.stderr,
                    )

    def test_base_native_wasm_and_model_qualification_have_independent_owners(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        blocks = dict(
            re.findall(r"\n  ([\w-]+):\n(.*?)(?=\n  [\w-]+:\n|\Z)", workflow, re.DOTALL)
        )
        native, wasm, models = (
            blocks[name]
            for name in ("zig-base-tests", "zig-base-wasm", "zig-base-lite-models")
        )
        for block in (native, wasm, models):
            self.assertIn("needs: [admission, changes]", block)
            self.assertIn("runs-on: arc-antfly-heavy", block)
            self.assertIn('ANTFLY_ZIG_MAX_RSS: "21474836480"', block)
        self.assertIn("Run hermetic Antfly unit tests", native)
        self.assertIn("Set up Node for generated source checks", native)
        for name in (
            "Build and test Apache WASM artifacts",
            "Exercise real Lite extraction through public graph APIs",
        ):
            self.assertNotIn(name, native)
        for command in (
            "node pkg/antfly-embedded/wasm_client_test.mjs",
            "build wasm-test -Dmetal=false -j1",
            "build inference-wasm -Dmetal=false -j1",
            "--report reports/wasm-webgpu-build.json build inference-wasm -Dwebgpu=true",
            "--report reports/wasm-inference64-build.json build inference-wasm -Dwasm-memory-model=wasm64",
            "--report ../../reports/wasm-abi32-build.json build wasm -Dwasm=true -j1",
            "--report ../../reports/wasm-abi64-build.json build wasm -Dwasm=true -Dwasm-memory-model=wasm64",
            "node web/test-wasm-abi.mjs wasm32",
            "node web/test-wasm-abi.mjs wasm64",
        ):
            self.assertIn(command, wasm)
        self.assertIn("Install glibc-linked Zig", wasm)
        self.assertNotIn("mlugg/setup-zig", wasm)
        self.assertIn("--report reports/wasm-embedded-build.json", wasm)
        self.assertIn("--report reports/wasm-inference-build.json", wasm)
        self.assertLess(
            wasm.index("build wasm-test -Dmetal=false -j1"),
            wasm.index("build inference-wasm -Dmetal=false -j1"),
        )
        self.assertIn("path: zig/reports/wasm-*-build.json", wasm)
        libraries, evaluation = models.split(
            "      - name: Exercise real Lite extraction through public graph APIs", 1
        )
        self.assertIn("build capi \\", libraries)
        for name in ("zig-base-lite-models", "zig-full-tests"):
            jobs = blocks[name].replace("\\\n", " ")
            builds = re.findall(
                r"run_bounded_zig_build\.py build (?:capi(?:-test)?|test-inference-focused) ([^\n]+)",
                jobs,
            )
            self.assertEqual(len(builds), 3 if name == "zig-base-lite-models" else 2)
            for options in builds:
                self.assertIn("-Dstrip=true", options.split())
            self.assertIn(
                "python3 scripts/ci/prepare_lite_previous_reader.py --strip", jobs
            )
        for target in (
            "recall-harness",
            "antfly-integration-test",
            "antfly-recall-conformance",
            "antfly-chaos-test",
        ):
            self.assertIn(
                f"          {target} -Dstrip=true\n", blocks["zig-full-tests"]
            )
        self.assertIn("timeout-minutes: 25", evaluation)
        self.assertIn("Compile and run Lite model unit contracts", libraries)
        self.assertIn("build capi-test", libraries)
        self.assertIn('--cache-dir "$ZIG_LOCAL_CACHE_DIR"', libraries)
        self.assertNotIn("run_bounded_zig_build.py", evaluation)
        self.assertNotIn("--cache-dir ../../.zig-cache", models)
        self.assertNotIn("--cache-dir ../../.zig-cache", blocks["zig-full-tests"])
        self.assertIn("tests/test_graph_edge_readiness.py", evaluation)
        self.assertIn("scripts/ci/run_lite_extraction_eval.py", evaluation)
        self.assertIn("scripts/ci/run_lite_embedding_test.py", evaluation)
        for block in (wasm, models):
            self.assertIn("if: always() && steps.cache.outcome == 'success'", block)
            self.assertIn('--release-phase "$ZIG_LOCAL_CACHE_DIR"', block)

    def test_base_aggregate_requires_each_selected_qualification(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        aggregate = workflow.split("\n  zig-base:\n", 1)[1].split("\n  zig-full:\n", 1)[
            0
        ]
        self.assertIn("zig-base-wasm, zig-base-lite-models", aggregate)
        command = textwrap.dedent(aggregate.split("run: |\n", 1)[1]).split(
            "\n- uses:", 1
        )[0]
        healthy = {
            "CHANGES_RESULT": "success",
            "X86_64_RESULT": "success",
            "ARM64_CODEC_RESULT": "success",
            "GREP_RESULT": "success",
            "WASM_RESULT": "success",
            "LITE_MODEL_RESULT": "success",
            "REQUIRE_LITE_MODELS": "true",
        }
        cases = [({}, True)]
        for key in (
            "CHANGES_RESULT",
            "X86_64_RESULT",
            "ARM64_CODEC_RESULT",
            "GREP_RESULT",
            "WASM_RESULT",
            "LITE_MODEL_RESULT",
        ):
            for status in ("failure", "skipped", "cancelled"):
                cases.append(({key: status}, False))
        for status in ("success", "skipped", "failure", "cancelled"):
            cases.append(
                (
                    {
                        "REQUIRE_LITE_MODELS": "false",
                        "LITE_MODEL_RESULT": status,
                    },
                    status in ("success", "skipped"),
                )
            )
        for overrides, expected in cases:
            with self.subTest(overrides=overrides):
                result = subprocess.run(
                    ["bash", "-c", command],
                    env={**os.environ, **healthy, **overrides},
                    capture_output=True,
                    check=False,
                )
                self.assertEqual(result.returncode == 0, expected, result.stderr)

    def test_full_aggregate_requires_wasm_qualification(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        aggregate = workflow.split("\n  zig-full:\n", 1)[1].split(
            "\n  e2e-base-build:\n", 1
        )[0]
        self.assertIn("zig-full-tests, zig-base-wasm, zig-build-cache-tests", aggregate)
        self.assertIn("WASM_RESULT: ${{ needs.zig-base-wasm.result }}", aggregate)
        command = textwrap.dedent(aggregate.split("run: |\n", 1)[1])
        for wasm in ("success", "failure", "skipped", "cancelled"):
            with self.subTest(wasm=wasm):
                result = subprocess.run(
                    ["bash", "-c", command],
                    env={
                        **os.environ,
                        "CHANGES_RESULT": "success",
                        "X86_64_RESULT": "success",
                        "BUILD_CACHE_RESULT": "success",
                        "ARM64_CODEC_RESULT": "success",
                        "GREP_RESULT": "success",
                        "WASM_RESULT": wasm,
                    },
                    capture_output=True,
                    check=False,
                )
                self.assertEqual(
                    result.returncode == 0, wasm == "success", result.stderr
                )

    def test_codegen_and_laya_inputs_select_zig_validation(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        command = workflow.split('if ! "$helper"', 1)[1].split("\n          then", 1)[0]
        pathspecs = shlex.split(command.split(" -- ", 1)[1].replace("\\\n", " "))
        inputs = {
            "scripts/laya/prepare_laya_finetune.py",
            "scripts/laya/qualify_laya_finetune_quality.py",
            "scripts/laya/test_run_laya_qualification.py",
            "scripts/laya/test_prepare_laya_finetune.py",
            "scripts/laya/test_qualify_laya_finetune_quality.py",
            "scripts/laya/test_benchmark_laya_metal.py",
            "scripts/openapi_inputs.py",
            "scripts/openapi_joiner.py",
            "scripts/join_openapi.py",
            "scripts/join_public_openapi.py",
            "scripts/public_openapi_overlays.py",
            "scripts/yaml_to_json.py",
            "scripts/generate_graph_identifier_policy.py",
            "scripts/generate_mcp_schema_fragments.py",
            "scripts/generate_memory_openapi.py",
            "scripts/pyproject.toml",
            "scripts/uv.lock",
            "specs/openapi/new-owner/nested/new-schema.yaml",
            "openapi.yaml",
            "zig/lib/yacc/src/main.zig",
            "zig/tools/test_runtime_cache.py",
            "zig/tools/test_linked_tests.py",
            "zig/tools/test_audit_test_selection.py",
            "scripts/ci/test_zig_validation_scope.py",
        }
        unrelated = {
            "scripts/unrelated.py",
            "docs/guide.md",
            "zig/pkg/antfly/antfarm/index.html",
        }
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-q", temporary], check=True)
            for name in inputs | unrelated:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
            subprocess.run(["git", "add", "."], cwd=root, check=True)
            selected = subprocess.check_output(
                ["git", "ls-files", "-z", "--", *pathspecs], cwd=root
            )
        self.assertEqual(
            {path.decode() for path in selected.split(b"\0") if path}, inputs
        )

    def test_activation_evidence_selects_the_bounded_proof_job(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        job = workflow.split("name: Check bounded statement activation", 1)[1].split(
            "\n      - name:", 1
        )[0]
        self.assertIn("if: needs.changes.outputs.zig_tests == 'true'", job)
        evidence = {
            "scripts/recovery/encryption_qualification.py",
            "scripts/recovery/encryption_release.py",
            "scripts/recovery/zig_evidence.py",
        }
        # Offline tests and unrelated recovery adapters still use the E2E
        # selector without also requesting the Zig component builds.
        offline = {
            "scripts/test_encryption_release.py",
            "scripts/recovery/checkpoint_archive.py",
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            subprocess.run(["git", "init", "-q", tmp], check=True)
            for name in evidence | offline:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
            for output, expected in (
                ("zig_tests", evidence),
                ("e2e", evidence | offline),
            ):
                command = workflow.split(
                    f'echo "{output}=false" >> "$GITHUB_OUTPUT"\n          else', 1
                )[0]
                paths = command.rsplit('if ! "$helper"', 1)[1].split(
                    "\n          then", 1
                )[0]
                pathspecs = shlex.split(paths.split(" -- ", 1)[1].replace("\\\n", " "))
                selected = subprocess.check_output(
                    ["git", "ls-files", "--others", "-z", "--", *pathspecs], cwd=root
                )
                with self.subTest(output=output):
                    self.assertEqual(
                        {path.decode() for path in selected.split(b"\0") if path},
                        expected,
                    )

    def test_ingestion_e2e_uses_checkout_sdk_and_matching_native_artifact(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        full = workflow.split("\n  e2e-full-tests:\n", 1)[1].split(
            "\n  e2e-full:\n", 1
        )[0]
        self.assertIn("name: Download ingestion native library", full)
        self.assertIn("if: startsWith(matrix.suite, 'antfly-')", full)
        self.assertIn(
            "libantfly-e2e-${{ inputs.full_validation && 'base' || 'full' }}-${{ github.run_id }}",
            full,
        )
        self.assertIn(
            "ANTFLY_LIBRARY=${GITHUB_WORKSPACE}/zig/zig-out/lib/libantfly.so", full
        )
        manifest = (ROOT / "zig/e2e/antfly/pyproject.toml").read_text()
        self.assertIn(
            '"antfly-embedded"', manifest.split("iceberg =", 1)[1].split("\n", 1)[0]
        )
        self.assertIn(
            'antfly-embedded = { path = "../../../py/packages/embedded", editable = true }',
            manifest,
        )
        lock = (ROOT / "zig/e2e/antfly/uv.lock").read_text()
        self.assertIn('source = { editable = "../../../py/packages/embedded" }', lock)

    def test_retirement_evidence_and_native_proofs_share_the_locked_interpreter(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()

        def step(name):
            return workflow.split("      - name: " + name + "\n", 1)[1].split(
                "\n      - name: ", 1
            )[0]

        contract = step("Check the encryption controller plan and report contracts")
        for schema in ("plan", "operation"):
            self.assertIn(
                f"uv run --locked --project scripts python scripts/test_encryption_{schema}_schema.py",
                contract,
            )
        proofs = step("Verify managed Raft proofs and terminal journal retirement")
        self.assertIn('python_bin="$(uv run --locked --project e2e/antfly ', proofs)
        self.assertIn('ANTFLY_RETAINED_TEST_PYTHON="$python_bin"', proofs)
        for name, expected in (
            (
                "Verify encryption dependency reports and recovery with the candidate CLI",
                [
                    "scripts/test_checkpoint_archive.py",
                    "scripts/test_checkpoint_journal_retention.py",
                    "scripts/test_native_return_inventory.py",
                    "scripts/test_native_report.py",
                    "scripts/test_retained_quepaxa_return.py",
                    "scripts/test_retained_return_predecessors.py",
                    "scripts/test_retained_return_lineage.py",
                    "zig/bench/consensus/test_native_raft_return_live.py",
                    "zig/bench/consensus/test_native_raft_return_donors.py",
                    "zig/bench/consensus/test_native_raft_return_fleet.py",
                    "zig/bench/consensus/test_native_raft_return_repair.py",
                    "scripts/test_raft_return_receipt.py",
                    "scripts/test_operation_voter.py",
                    "scripts/test_operation_archive.py",
                    "scripts/test_operation_detached.py",
                    "scripts/test_operation_voter_recovery.py",
                    "scripts/test_operation_rotation.py",
                    "scripts/test_operation_replica.py",
                    "scripts/test_operation_retirement.py",
                    "scripts/test_operation_standby.py",
                    "scripts/test_operation_standby_restore.py",
                    "scripts/test_operation_standby_rewrap.py",
                    "scripts/test_verify_key_retirement_evidence.py",
                    "scripts/test_verify_aws_storage_encryption.py",
                    "scripts/test_verify_gcp_disk_retirement.py",
                ],
            ),
            (
                "Check portable backup measurements with the E2E cluster fixtures",
                ["scripts/bench/test_cluster_portable_backup.py"],
            ),
        ):
            command = shlex.split(step(name).split("run: >-\n", 1)[1])
            self.assertIn("--locked", command)
            self.assertEqual(command[command.index("--project") + 1], "zig/e2e/antfly")
            for fixture in expected:
                self.assertIn(fixture, command)
        native = step("Verify encrypted operations with the installed C ABI and CLI")
        self.assertIn("ANTFLY_CLI:", native)
        for suite in (
            "operations",
            "operation_managed",
            "operation_fleet",
            "operation_restore",
        ):
            self.assertIn(f"scripts/test_{suite}.py", native)
        self.assertIn("ANTFLY_LIBRARY:", native)
        self.assertIn("scripts/bench/test_embedded_archive_export.py", native)

    def test_embedded_sdk_and_driver_inputs_select_the_capi_producer(self):
        workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
        command = workflow.split('if ! "$helper"')[2].split("\n          then", 1)[0]
        pathspecs = shlex.split(command.split(" -- ", 1)[1].replace("\\\n", " "))
        inputs = {
            "go/pkg/embedded/sql_driver.go",
            "rs/crates/embedded/src/sqlx.rs",
            "rs/crates/embedded-sys/build.rs",
            "rs/Cargo.lock",
            "py/packages/embedded/tests/test_sql.py",
            "ts/packages/embedded/src/kysely.ts",
            "ts/packages/embedded-linux-x64/package.json",
            "ts/pnpm-lock.yaml",
            "zig/pkg/antfly-embedded/include/antfly.h",
            "zig/pkg/antfly-embedded/src/capi/sql.zig",
            "scripts/ci/test-embedded-sdk-native.sh",
            "scripts/ci/test_embedded_sdk_native.py",
            "scripts/ci/check_source_native.py",
            "go/pkg/sources/native_integration_test.go",
            "examples/grepstein/main.go",
            "scripts/pgwire_drivers/rust/src/main.rs",
            "scripts/test_pgwire_drivers.py",
            "scripts/recovery/checkpoint_archive.py",
            "scripts/test_encryption_operation_schema.py",
            "scripts/test_encryption_plan_schema.py",
            "docs/operations/encryption-operation-plan-v1.schema.json",
            "docs/operations/encryption-operation-report-v1.schema.json",
            "scripts/test_checkpoint_archive.py",
            "scripts/test_checkpoint_journal_retention.py",
            "scripts/bench/cluster_portable_backup.py",
            "scripts/bench/test_cluster_portable_backup.py",
            "scripts/bench/embedded_archive_export.py",
            "scripts/bench/test_embedded_archive_export.py",
        }
        unrelated = {
            "go/pkg/sdk/client.go",
            "py/packages/sdk/src/client.py",
            "docs/guide.md",
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            subprocess.run(["git", "init", "-q", tmp], check=True)
            for name in inputs | unrelated:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
            subprocess.run(["git", "add", "."], cwd=root, check=True)
            selected = subprocess.check_output(
                ["git", "ls-files", "-z", "--", *pathspecs], cwd=root
            )
        self.assertEqual(
            {path.decode() for path in selected.split(b"\0") if path}, inputs
        )


def embedded_helper() -> str:
    """Return the change-filter script exactly as the workflow writes it.

    The workflow runs from the default branch but checks out the PR head, so
    the filter is embedded in the workflow rather than read from the checkout;
    this test exercises that embedded text.
    """
    workflow = (ROOT / ".github/workflows/zig-tests.yml").read_text()
    match = re.search(
        r'cat > "\$helper" <<\'HELPER\'\n(.*?)\n {10}HELPER\n', workflow, re.DOTALL
    )
    assert match, "embedded zig-relevant-changes helper not found in zig-tests.yml"
    lines = [
        line[10:] if line.startswith(" " * 10) else line
        for line in match.group(1).splitlines()
    ]
    return "\n".join(lines) + "\n"


def _relevant(root: Path, base: str, head: str, *pathspecs: str) -> int:
    return subprocess.run(
        [str(SCRIPT), base, head, "--", *pathspecs],
        cwd=root,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    ).returncode


def _commit(root: Path, message: str) -> None:
    subprocess.run(["git", "add", "-A"], cwd=root, check=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "-m",
            message,
        ],
        cwd=root,
        check=True,
    )


SCRIPT: Path


class ZigRelevantChangesScriptTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        global SCRIPT
        cls.script_dir = tempfile.TemporaryDirectory()
        SCRIPT = Path(cls.script_dir.name) / "zig-relevant-changes.sh"
        SCRIPT.write_text(embedded_helper())
        SCRIPT.chmod(0o755)

    @classmethod
    def tearDownClass(cls):
        cls.script_dir.cleanup()

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        subprocess.run(["git", "init", "-q", self.temporary.name], check=True)
        for name in (
            "zig/source.zig",
            "zig/DESIGN.md",
            "zig/pkg/inference/testdata/gliner25/README.md",
            "zig/pkg/inference/QUANT_KERNEL_COMPILER.md",
        ):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("v1\n")
        _commit(self.root, "base")

    def tearDown(self):
        self.temporary.cleanup()

    def _change(self, name: str, text: str = "v2\n") -> None:
        (self.root / name).write_text(text)

    def test_markdown_only_change_is_not_relevant(self):
        self._change("zig/DESIGN.md")
        _commit(self.root, "docs")
        self.assertEqual(_relevant(self.root, "HEAD~1", "HEAD", ":(glob)zig/**"), 1)

    def test_code_change_is_relevant(self):
        self._change("zig/source.zig")
        _commit(self.root, "code")
        self.assertEqual(_relevant(self.root, "HEAD~1", "HEAD", ":(glob)zig/**"), 0)

    def test_testdata_readme_is_relevant(self):
        self._change("zig/pkg/inference/testdata/gliner25/README.md")
        _commit(self.root, "fixture policy")
        self.assertEqual(_relevant(self.root, "HEAD~1", "HEAD", ":(glob)zig/**"), 0)

    def test_markdown_read_by_a_test_is_relevant(self):
        self._change("zig/pkg/inference/QUANT_KERNEL_COMPILER.md")
        _commit(self.root, "doc contract")
        self.assertEqual(_relevant(self.root, "HEAD~1", "HEAD", ":(glob)zig/**"), 0)

    def test_renaming_code_to_markdown_is_relevant(self):
        (self.root / "zig/source.zig").rename(self.root / "zig/source.md")
        _commit(self.root, "rename")
        self.assertEqual(_relevant(self.root, "HEAD~1", "HEAD", ":(glob)zig/**"), 0)

    def test_pathspec_outside_the_change_is_not_relevant(self):
        self._change("zig/source.zig")
        _commit(self.root, "code")
        self.assertEqual(_relevant(self.root, "HEAD~1", "HEAD", ":(glob)go/**"), 1)

    def test_git_failure_selects_tests(self):
        self.assertEqual(
            _relevant(self.root, "no-such-revision", "HEAD", ":(glob)zig/**"), 0
        )

    def test_missing_separator_is_a_usage_error(self):
        code = subprocess.run(
            [str(SCRIPT), "HEAD", "HEAD", ":(glob)zig/**"],
            cwd=self.root,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        ).returncode
        self.assertEqual(code, 2)


if __name__ == "__main__":
    unittest.main()
