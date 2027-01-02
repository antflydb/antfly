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
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest.mock import patch

import zig_vopr_qualification as qualification
import zig_vopr_soak as soak


def clean_report(scenario, seed, count):
    return {
        "format": "vopr-run-results-v1",
        "scenario": scenario,
        "base_seed": seed,
        "budget": {"histories_limit": count, "histories_consumed": count},
        "histories": {
            "clean": count,
            "failed": 0,
            "harness_errors": 0,
            "replay_divergences": 0,
            "exact_replays": count,
        },
        "corpus": {"seeded": 0},
    }


class SoakTests(unittest.TestCase):
    def test_success_requires_every_requested_history_to_replay(self):
        scenario = "replicated-topology-quepaxa"
        report = clean_report(scenario, 42, 4)
        self.assertTrue(soak.complete_replay(report, scenario, 42, 4))
        self.assertFalse(
            soak.complete_replay(report, "replicated-topology-raft", 42, 4)
        )
        self.assertFalse(soak.complete_replay(report, scenario, 43, 4))
        self.assertFalse(soak.complete_replay(report, scenario, 42, 5))
        for section in ("budget", "histories"):
            for key in report[section]:
                with self.subTest(section=section, field=key):
                    partial = clean_report(scenario, 42, 4)
                    del partial[section][key]
                    self.assertFalse(soak.complete_replay(partial, scenario, 42, 4))
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            output = root / "run"
            report["histories"]["exact_replays"] = 3

            def incomplete(command, **kwargs):
                (output / "results.json").write_text(json.dumps(report))
                return subprocess.CompletedProcess(command, 0)

            with patch.object(soak, "run_process", side_effect=incomplete):
                self.assertEqual(
                    soak.run_shard(
                        Path("vopr"), scenario, 42, 4, root / "empty", output
                    ),
                    1,
                )
            self.assertEqual(
                json.loads((output / "run.json").read_text())["status"],
                "incomplete_replay",
            )

    def test_replicated_campaign_replay_preserves_engine_and_history(self):
        def generate(command, *, stdout, timeout):
            trace = Path(command[-1])
            if command[1] == "run":
                scenario = command[command.index("--scenario") + 1]
                engine = scenario.rsplit("-", 1)[1]
                is_qp = engine == "quepaxa"
                workload = scenario.rsplit("-", 1)[0]
                if case == "swapped":
                    engine = "raft" if is_qp else "quepaxa"
                if case == "identity":
                    engine = "raft"
                ids = [1, qualification.consensus_id(engine)]
                if case == "mixed":
                    ids.append(qualification.consensus_id("quepaxa"))
                protocol = "replicated.protocol"
                count = 4 if workload == "replicated-topology" else 1
                evidence = {
                    "type": "event",
                    "name": protocol,
                    "id": qualification.stable_id("event", protocol),
                    "kind": "domain",
                    "index": count,
                    "ordinal": 0,
                    "actor_id": None,
                    "resource_id": None,
                    "payload_digest": 11 if is_qp else 17,
                }
                if case == "zero":
                    evidence["payload_digest"] = 0
                if case == "scope":
                    evidence["actor_id"] = 1
                records = [
                    {
                        "type": "header",
                        "scenario": "different" if case == "workload" else workload,
                    },
                    {
                        "type": "config",
                        "seed": 42,
                        "backend_ids": sorted(ids),
                    },
                    *[{"type": "transition"} for _ in range(count)],
                    *([evidence] if case != "missing" else []),
                    *([evidence] if case == "duplicate" else []),
                    {
                        "type": "observation",
                        "digest": int(is_qp and case == "divergence"),
                    },
                    {
                        "type": "summary",
                        "transitions": count + int(case == "truncated"),
                        "property_failures": int(case == "failed"),
                    },
                ]
                trace.write_text("".join(json.dumps(line) + "\n" for line in records))
            else:
                self.assertEqual(command[1], "replay")
                self.assertTrue(trace.exists())
                if case == "interrupted":
                    return subprocess.CompletedProcess(command, 1)
            return subprocess.CompletedProcess(command, 0)

        for case in (
            "clean",
            "missing",
            "duplicate",
            "zero",
            "scope",
            "identity",
            "swapped",
            "mixed",
            "workload",
            "truncated",
            "divergence",
            "failed",
            "interrupted",
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "paired"
                with patch.object(soak, "run_process", side_effect=generate) as invoke:
                    if case == "clean":
                        qualification.qualify_replicated(Path("vopr"), output)
                        self.assertEqual(invoke.call_count, 16)
                    else:
                        with self.assertRaises(RuntimeError):
                            qualification.qualify_replicated(Path("vopr"), output)

    def test_corpus_reuse_rejects_an_unverified_or_cross_engine_seed(self):
        scenario = "replicated-worker-quepaxa"
        workload = "replicated-worker"

        def merge(binary, first, merged, retained, *, timeout):
            merged.mkdir(parents=True)
            retained.mkdir()
            manifest = {
                "scenario": workload,
                "exact_replays": 0 if fault == "unreplayed" else 1,
                "quarantine": [{}] if fault == "quarantined" else [],
            }
            (merged / "index.json").write_text(json.dumps(manifest))
            ids = [qualification.consensus_id("quepaxa")]
            if fault in ("mixed", "swapped"):
                ids.append(qualification.consensus_id("raft"))
            if fault == "swapped":
                ids.pop(0)
            if fault != "empty":
                header = {"scenario": workload if fault != "wrong" else "raft"}
                (retained / "history.voprtrace").write_text(
                    json.dumps(header) + "\n" + json.dumps({"backend_ids": ids})
                )
            return 0

        for fault in (
            "wrong",
            "empty",
            "mixed",
            "swapped",
            "unreplayed",
            "quarantined",
        ):
            with (
                self.subTest(fault=fault),
                tempfile.TemporaryDirectory() as root,
                patch.object(soak, "REPLICATED_SCENARIOS", {scenario: 4}),
                patch.object(soak, "merge_corpus", side_effect=merge),
                patch.object(soak, "run_shard", return_value=0) as run,
            ):
                with self.assertRaises(RuntimeError):
                    qualification.qualify_replicated_corpora(Path("vopr"), Path(root))
                run.assert_called_once()

    def test_qualification_requires_every_distinct_split_merge_schedule(self):
        seeds = qualification.TOPOLOGY_SEEDS
        self.assertEqual(24, len(set(seeds)))
        self.assertIn(2709476105, seeds)
        self.assertIn(2709476119, seeds)
        cases = sorted(qualification.topology_cases())
        self.assertEqual(24, len(cases))
        assignment = dict(zip(seeds, cases))

        def recorded(_, directory, *, seed, topology_only):
            self.assertEqual(seed != 42, topology_only)
            self.assertEqual("replicated", directory.name)
            directory.mkdir(parents=True)
            return [
                {"type": "transition", "name": f"distributed_data.{stage}.{choice}"}
                for stage, choice in zip(
                    ("transport", "split", "merge"), assignment[seed]
                )
            ] + [
                {
                    "type": "transition",
                    "name": "distributed_data.execute_split_merge_history",
                }
            ]

        with (
            tempfile.TemporaryDirectory() as root,
            patch.object(qualification, "qualify_replicated", side_effect=recorded),
            patch.object(qualification, "record_and_replay") as replay,
            patch.object(qualification, "verify_public_topology") as verify,
            patch("builtins.print"),
        ):

            def run(label, all_schedules=True):
                output = Path(root) / label
                return qualification.qualify_schedules(
                    Path("vopr"), output, all_schedules=all_schedules
                )

            self.assertEqual(24, run("all"))
            self.assertEqual(
                list(seeds), [c.kwargs["seed"] for c in replay.call_args_list]
            )
            self.assertEqual(24, verify.call_count)
            self.assertEqual(1, run("one", False))
            self.assertEqual(42, replay.call_args.kwargs["seed"])
            with patch.object(qualification, "TOPOLOGY_SEEDS", seeds[:-1]):
                with self.assertRaisesRegex(
                    RuntimeError, "incomplete topology schedule"
                ):
                    run("missing")
            assignment[seeds[1]] = assignment[seeds[0]]
            with self.assertRaisesRegex(RuntimeError, "duplicate topology schedule"):
                run("duplicate")

    def test_rejection_requires_exact_replay_of_a_changed_last_digest(self):
        proof = "replicated.protocol"
        event = {"type": "event", "name": proof, "payload_digest": 87}
        rows = [event, dict(event, payload_digest=18), {"type": "summary"}]
        match = "VOPR command failed: ReplayArtifactDiverged"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            original = root / "transaction.voprtrace"
            original.write_text("".join(json.dumps(row) + "\n" for row in rows))

            def run(*, status="exited", code=1, message=match):
                def replay(command, stdout, timeout):
                    self.assertEqual(command[1:3], ["replay", "--trace"])
                    self.assertGreater(timeout, 0)
                    changed = [
                        json.loads(line)
                        for line in Path(command[3]).read_text().splitlines()
                    ]
                    self.assertEqual(
                        changed, [event, dict(event, payload_digest=19), rows[-1]]
                    )
                    stdout.write(message + "\n")
                    result = subprocess.CompletedProcess(command, code)
                    result.status = status
                    return result

                with patch.object(soak, "run_process", side_effect=replay):
                    qualification.reject_altered_evidence("vopr", original, proof, root)

            run()
            for failure in [
                {"code": 0},
                {"status": "timeout"},
                {"code": -9},
                {"message": "VOPR command failed: NonCanonicalEventOrder"},
            ]:
                with (
                    self.subTest(**failure),
                    self.assertRaisesRegex(RuntimeError, "did not reject"),
                ):
                    run(**failure)
            self.assertEqual(
                [json.loads(line) for line in original.read_text().splitlines()], rows
            )

    def test_http_topology_keeps_the_paired_schedule_and_oracle(self):
        reference = [
            {"type": "header"},
            {"type": "config", "backend_ids": [1]},
            {
                "type": "choice",
                "site_name": "paired",
                "site_id": 11,
                "enabled_ids": [2, 3],
                "selected_id": 2,
            },
            {
                "type": "event",
                "index": 4,
                "ordinal": 0,
                "name": "distributed_data.phase_completed",
                "payload_digest": 7,
            },
            {"type": "observation", "digest": 8},
            {"type": "summary", "transitions": 4},
        ]
        hosted = [row.copy() for row in reference]
        hosted[1]["backend_ids"] = sorted(
            [
                1,
                qualification.backend_id("raft.file_image"),
                qualification.backend_id("storage.vopr_files"),
            ]
        )
        hosted[2].update(site_name="hosted", site_id=12)
        with self.assertRaises(RuntimeError):
            qualification.verify_public_topology(reference, hosted)
        hosted[3]["ordinal"] = 1
        name = "distributed_data.scheduler"
        hosted.insert(
            3,
            {
                "type": "event",
                "index": 4,
                "ordinal": 0,
                "name": name,
                "id": qualification.stable_id("event", name),
                "kind": "domain",
                "actor_id": None,
                "resource_id": None,
                "payload_digest": 11,
            },
        )
        qualification.verify_public_topology(reference, hosted)
        with self.assertRaises(RuntimeError):
            qualification.verify_public_topology(reference, hosted[:4] + hosted[3:])
        for index, key, replacement in (
            (1, "backend_ids", [1]),
            (2, "enabled_ids", [2]),
            (2, "selected_id", 3),
            (3, "id", 0),
            (3, "kind", "client_response"),
            (3, "ordinal", 1),
            (3, "actor_id", 8),
            (3, "payload_digest", 0),
            (4, "payload_digest", 99),
            (4, "ordinal", 0),
            (5, "digest", 9),
            (6, "transitions", 3),
        ):
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                changed = [row.copy() for row in hosted]
                changed[index][key] = replacement
                qualification.verify_public_topology(reference, changed)

    def test_batched_campaign_runs_both_shards_after_a_failure(self):
        workflow = (
            Path(__file__).resolve().parents[2] / ".github/workflows/zig-vopr-soak.yml"
        ).read_text()
        step = workflow.split("      - name: Run retained-corpus campaign\n", 1)[1]
        step = step.split("      - name:", 1)[0]
        command = textwrap.dedent(step.split("        run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stub = root / "stub.py"
            stub.write_text(
                "import json, sys\n"
                "from pathlib import Path\n"
                "args = sys.argv[1:]\n"
                "output = Path(args[args.index('--output') + 1])\n"
                "output.mkdir(parents=True)\n"
                "(output / 'run.json').write_text(json.dumps(args))\n"
                "sys.exit(37 if output.name == '0' else 0)\n"
            )
            command = command.replace(
                "python3 ../scripts/ci/zig_vopr_soak.py", f"python3 {stub}"
            )
            result = subprocess.run(
                ["bash", "-e", "-o", "pipefail", "-c", command],
                check=False,
                cwd=root,
                env={
                    **os.environ,
                    "RUNNER_TEMP": directory,
                    "SCENARIO": "standby",
                    "HISTORY_BUDGET": "0",
                    "DEFAULT_HISTORY_BUDGET": "1000",
                    "RUN_NUMBER": "42",
                    "REQUIRE_SEED": "false",
                },
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            for shard, policy in (("0", "bounded-fair"), ("1", "adversarial")):
                args = json.loads((root / "vopr-run" / shard / "run.json").read_text())
                self.assertEqual(args[args.index("--exploration-policy") + 1], policy)
                self.assertEqual(args[args.index("--histories") + 1], "1000")

    def test_production_pipelines_preserve_the_producer_failure(self):
        workflow = (
            Path(__file__).resolve().parents[2] / ".github/workflows/zig-vopr-soak.yml"
        ).read_text()
        # Match GitHub's invocation for an explicit bash shell; its implicit
        # bash fallback omits pipefail, which previously hid the failed soak.
        explicit_bash = re.search(
            r"(?m)^defaults:\n  run:\n(?:    #[^\n]*\n)*    shell: bash$",
            workflow,
        )
        shell = ["bash", "--noprofile", "--norc", "-e"]
        if explicit_bash:
            shell += ["-o", "pipefail"]
        for step_name in (
            "Build production executable and qualify owner publication",
            "Soak public overwrite restore with concurrent readers and status",
            "Soak cross-shard Autograph resolution, promotion, and hydration",
            "Soak three by three cluster backup delete and restore",
            "Soak large catalog control and diagnostic isolation",
            "Soak concurrent aggregations and transaction session recovery",
        ):
            with (
                self.subTest(step=step_name),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory)
                (root / "production-e2e-soak").mkdir()
                (root / "scripts/ci").mkdir(parents=True)
                (root / "tools").mkdir()
                for helper in (
                    "run_e2e_case.py",
                    "zig_vopr_soak.py",
                    "measure_disk_usage.py",
                ):
                    shutil.copyfile(
                        Path(__file__).with_name(helper), root / "scripts/ci" / helper
                    )
                (root / "tools/run_bounded_zig_build.py").write_text(
                    "import os, sys\n"
                    "args = sys.argv[1:]\n"
                    "assert '--max-rss-cap' in args and '-j1' not in args\n"
                    "os.execvp('zig', ['zig', *args[args.index('--') + 1:]])\n"
                )
                for filename in (
                    "zig",
                    "scripts/ci/zig-e2e-regression-loop.sh",
                    "scripts/ci/zig-e2e-autograph-soak.sh",
                    "scripts/ci/zig-e2e-cluster-restore-soak.sh",
                    "scripts/ci/zig-e2e-catalog-soak.sh",
                    "scripts/ci/zig-e2e-query-transaction-soak.sh",
                ):
                    stub = root / filename
                    stub.write_text(
                        "#!/usr/bin/env bash\necho injected-soak-failure\nexit 37\n"
                    )
                    stub.chmod(0o755)
                step = workflow.split(f"      - name: {step_name}\n", 1)[1]
                step = step.split("      - name:", 1)[0]
                command = textwrap.dedent(step.split("        run: |\n", 1)[1])
                result = subprocess.run(
                    shell + ["-c", command],
                    check=False,
                    cwd=root,
                    env={
                        **os.environ,
                        "RUNNER_TEMP": directory,
                        "GITHUB_WORKSPACE": directory,
                        "PATH": f"{root}{os.pathsep}{os.environ['PATH']}",
                    },
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(result.returncode, 37, result.stdout + result.stderr)
                logs = list((root / "production-e2e-soak").glob("*.log"))
                self.assertEqual(len(logs), 1)
                self.assertIn("injected-soak-failure", logs[0].read_text())

    def test_qualification_and_runner_build_use_bounded_parallelism(self):
        workflow = (
            Path(__file__).resolve().parents[2] / ".github/workflows/zig-vopr-soak.yml"
        ).read_text()
        self.assertLess(
            workflow.index("      - name: Audit replayable VOPR sources\n"),
            workflow.index(
                "      - name: Test production transport and runtime scheduling\n"
            ),
        )
        self.assertIn("ref: ${{ inputs.head_sha || github.sha }}", workflow)
        self.assertIn("zig_vopr_qualification.py --all-topology-schedules", workflow)
        for step_name, mode, targets in (
            ("Audit replayable VOPR sources", "audit", ["vopr-determinism-audit"]),
            (
                "Test production transport and runtime scheduling",
                "runtime",
                [
                    "quepaxa-vopr-test",
                    "replicated-cluster-vopr-test",
                    "antfly-raft-transport-test",
                    "standby-vopr-test",
                    "vopr-runtime-test",
                    "restore-admission-vopr-test",
                    "secrets-vopr-test",
                ],
            ),
            ("Build campaign runner", None, ["vopr-build"]),
        ):
            with (
                self.subTest(step=step_name),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory)
                (root / "tools").mkdir()
                (root / "scripts/ci").mkdir(parents=True)
                shutil.copyfile(
                    Path(__file__).with_name("measure_disk_usage.py"),
                    root / "scripts/ci/measure_disk_usage.py",
                )
                shutil.copyfile(
                    Path(__file__).with_name("zig_vopr_qualify.sh"),
                    root / "scripts/ci/zig_vopr_qualify.sh",
                )
                (root / "tools/run_bounded_zig_build.py").write_text(
                    "import json, sys, os\n"
                    "from pathlib import Path\n"
                    "Path('cache-env.txt').write_text(os.environ['ZIG_GLOBAL_CACHE_DIR'])\n"
                    "Path('invocation.json').write_text(json.dumps(sys.argv[1:]))\n"
                    "sys.exit(37)\n"
                )
                step = workflow.split(f"      - name: {step_name}\n", 1)[1]
                step = step.split("      - name:", 1)[0]
                if mode is not None:
                    self.assertIn(
                        f'run: bash "$GITHUB_WORKSPACE/scripts/ci/zig_vopr_qualify.sh" {mode}',
                        step,
                    )
                    command = [
                        "bash",
                        str(root / "scripts/ci/zig_vopr_qualify.sh"),
                        mode,
                    ]
                else:
                    command = [
                        "bash",
                        "-e",
                        "-o",
                        "pipefail",
                        "-c",
                        textwrap.dedent(step.split("        run: |\n", 1)[1]),
                    ]
                result = subprocess.run(
                    command,
                    cwd=root,
                    env={
                        **os.environ,
                        "VOPR_LOCAL_CACHE_DIR": "local-cache",
                        "VOPR_GLOBAL_CACHE_DIR": "global-cache",
                        "GITHUB_WORKSPACE": directory,
                        "RUNNER_TEMP": directory,
                    },
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(result.returncode, 37, result.stdout + result.stderr)
                args = json.loads((root / "invocation.json").read_text())
                self.assertEqual(
                    args[:4], ["--max-rss-cap", "23622320128", "--", "build"]
                )
                self.assertEqual(args[4 : 4 + len(targets)], targets)
                self.assertNotIn("secrets-test", args)
                self.assertFalse(
                    any(re.fullmatch(r"-j(?:[0-9]+)?", arg) for arg in args)
                )
                self.assertIn("-Doptimize=safe", args)
                self.assertIn("-Dstrip=true", args)
                self.assertIn("-Dlocal-inference=false", args)
                self.assertEqual(
                    args[-2:],
                    ["--cache-dir", "local-cache"],
                )

                self.assertNotIn("--global-cache-dir", args)
                self.assertEqual((root / "cache-env.txt").read_text(), "global-cache")

    def test_timeout_kills_and_reaps_a_child_that_ignores_termination(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            child = root / "child.py"
            child.write_text(
                "import os, signal, time\n"
                "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                "print(os.getpid(), flush=True)\n"
                "time.sleep(60)\n"
            )
            with (root / "log").open("w") as log:
                result = soak.run_process(
                    [sys.executable, str(child)], stdout=log, timeout=0.5, grace=0.1
                )
            self.assertEqual(result.returncode, 124)
            self.assertEqual(result.status, "timeout")
            self.assertLess(result.elapsed_seconds, 5)
            pid = int((root / "log").read_text())
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def test_timeout_allows_nested_supervisor_to_finish_after_parent_exits(self):
        import signal
        import time

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            heartbeat = root / "heartbeat"
            pid_file = root / "server.pid"
            finished = root / "supervisor-finished"
            child = root / "server.py"
            child.write_text(
                "import os, signal, time\nfrom pathlib import Path\n"
                "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                f"Path({str(pid_file)!r}).write_text(str(os.getpid()))\n"
                f"p = Path({str(heartbeat)!r})\n"
                "while True:\n p.write_text(str(time.monotonic())); time.sleep(.01)\n"
            )
            supervisor = root / "supervisor.py"
            supervisor.write_text(
                "import sys\nfrom pathlib import Path\n"
                f"sys.path.insert(0, {str(Path(soak.__file__).parent)!r})\n"
                "from zig_vopr_soak import run_process\n"
                f"result = run_process([sys.executable, {str(child)!r}], "
                "stdout=None, timeout=60, grace=.3, clean_descendants=True)\n"
                f"Path({str(finished)!r}).write_text(str(result.returncode))\n"
            )
            # Like the profile wrapper, this parent exits immediately on TERM.
            # Its supervisor owns a server in a separate process group.
            parent = root / "parent.py"
            parent.write_text(
                "import subprocess, sys, time\n"
                f"subprocess.Popen([sys.executable, {str(supervisor)!r}])\n"
                "time.sleep(60)\n"
            )
            try:
                result = soak.run_process(
                    [sys.executable, str(parent)],
                    stdout=subprocess.DEVNULL,
                    timeout=2,
                    grace=2,
                    clean_descendants=True,
                )
                self.assertEqual(result.returncode, 124)
                self.assertTrue(heartbeat.exists(), "server must have started")
                self.assertTrue(
                    finished.exists(), "inner supervisor must finish cleanup"
                )
                self.assertEqual(finished.read_text(), "130")
                stopped = heartbeat.read_text()
                time.sleep(0.1)
                self.assertEqual(heartbeat.read_text(), stopped)
            finally:
                if pid_file.exists():
                    try:
                        os.kill(int(pid_file.read_text()), signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    def test_completed_parent_cannot_leave_writing_server_descendants(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            heartbeat = root / "heartbeat"
            child = root / "server.py"
            child.write_text(
                "import signal, time\nfrom pathlib import Path\n"
                "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                f"p = Path({str(heartbeat)!r})\n"
                "while True:\n p.write_text(str(time.monotonic())); time.sleep(.01)\n"
            )
            parent = root / "parent.py"
            parent.write_text(
                "import subprocess, sys, time\nfrom pathlib import Path\n"
                f"subprocess.Popen([sys.executable, {str(child)!r}])\n"
                f"while not Path({str(heartbeat)!r}).exists(): time.sleep(.01)\n"
            )
            with (root / "log").open("w") as log:
                result = soak.run_process(
                    [sys.executable, str(parent)],
                    stdout=log,
                    timeout=5,
                    grace=0.1,
                    clean_descendants=True,
                )
            self.assertEqual(result.returncode, 0)
            import time

            time.sleep(0.1)
            stopped = heartbeat.read_text()
            time.sleep(0.1)
            self.assertEqual(heartbeat.read_text(), stopped)

    def test_interrupted_campaign_keeps_partial_evidence_and_durable_status(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            binary = root / "vopr"
            binary.write_text(
                f"#!{sys.executable}\n"
                "import os, signal, sys, time\n"
                "from pathlib import Path\n"
                "output = Path(sys.argv[sys.argv.index('--artifact-dir') + 1])\n"
                "(output / 'partial.flight.json').write_text('{}')\n"
                "os.kill(os.getppid(), signal.SIGTERM)\n"
                "time.sleep(60)\n"
            )
            binary.chmod(0o755)
            output = root / "run"
            self.assertEqual(
                soak.run_shard(binary, "raft", 1, 1, root / "empty", output), 130
            )
            status = json.loads((output / "run.json").read_text())
            self.assertEqual(status["status"], "interrupted")
            self.assertFalse(status["completed"])
            self.assertTrue((output / "partial.flight.json").exists())

    def test_liveness_failure_is_distinct_from_safety_and_replay_failures(self):
        result = subprocess.CompletedProcess([], 1)
        report = {
            "properties": [
                {
                    "name": "production-standby-scaling.history-completes",
                    "status": "fail",
                }
            ]
        }
        self.assertEqual(soak.result_status(result, report), "incomplete_history")
        report["properties"].append(
            {"name": "production-standby-scaling.owners-quiesce", "status": "fail"}
        )
        self.assertEqual(soak.result_status(result, report), "property_failure")
        report["histories"] = {"replay_divergences": 1}
        self.assertEqual(soak.result_status(result, report), "replay_diverged")

    def test_qualification_requires_actual_consumption_of_restored_entries(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            corpus = root / "corpus"
            corpus.mkdir()
            (corpus / "seed.voprtrace").write_text("incompatible trace")
            output = root / "run"

            def campaign(command, **kwargs):
                (output / "results.json").write_text(
                    json.dumps(clean_report("raft", 1, 1))
                )
                return subprocess.CompletedProcess(command, 0)

            with patch.object(soak, "run_process", side_effect=campaign):
                self.assertEqual(
                    soak.run_shard(
                        Path("vopr"), "raft", 1, 1, corpus, output, require_seed=True
                    ),
                    1,
                )
            self.assertEqual(
                json.loads((output / "run.json").read_text())["status"],
                "corpus_not_consumed",
            )

    def test_workflow_shares_one_matrix_across_scheduling_and_corpus_replay(self):
        workflow = (
            Path(__file__).resolve().parents[2] / ".github/workflows/zig-vopr-soak.yml"
        ).read_text()
        command = [sys.executable, str(Path(soak.__file__)), "matrix"]
        rows = json.loads(subprocess.check_output(command))["include"]
        self.assertEqual(len(rows), len(soak.SCENARIOS))
        self.assertEqual(
            {row["scenario"]: row["histories"] for row in rows}, soak.SCENARIOS
        )
        workloads = ("transaction", "topology", "recovery", "worker")
        self.assertEqual(
            set(soak.REPLICATED_SCENARIOS),
            {
                f"replicated-{workload}-{engine}"
                for workload in workloads
                for engine in ("raft", "quepaxa")
            },
        )
        for workload in workloads:
            left = soak.SCENARIOS[f"replicated-{workload}-raft"]
            self.assertGreater(left, 0)
            self.assertEqual(left, soak.SCENARIOS[f"replicated-{workload}-quepaxa"])
        self.assertIn("python3 scripts/ci/zig_vopr_soak.py matrix", workflow)
        self.assertIn("campaigns: ${{ steps.binary.outputs.campaigns }}", workflow)
        for name in ("campaign", "corpus"):
            job = workflow.split(f"\n  {name}:\n", 1)[1].split("\n    steps:", 1)[0]
            self.assertIn("matrix: ${{ fromJSON(needs.build.outputs.campaigns) }}", job)
            self.assertIn("fail-fast: false", job)
        self.assertIn("pattern: vopr-run-${{ matrix.scenario }}--*", workflow)
        self.assertIn("name: vopr-corpus-${{ matrix.scenario }}", workflow)
        self.assertIn("steps.merge.outcome == 'success'", workflow)
        self.assertEqual(
            workflow.count(
                "key: vopr-corpus-v2-${{ github.ref_name }}--${{ matrix.scenario }}--"
                "${{ needs.build.outputs.binary_sha256 }}--"
            ),
            2,
        )

    def test_workflow_resolves_scheduled_and_dispatch_history_budgets(self):
        workflow = (
            Path(__file__).resolve().parents[2] / ".github/workflows/zig-vopr-soak.yml"
        ).read_text()
        step = workflow.split("      - name: Run retained-corpus campaign\n", 1)[1]
        step = step.split("      - name:", 1)[0]
        command = textwrap.dedent(step.split("        run: |\n", 1)[1])
        # Execute the workflow's actual shell; intercept only the expensive
        # campaign launch so the CLI boundary sees exactly what CI would pass.
        capture = "python3() { printf '%s\\0' \"$@\"; }\n"
        for scenario, default in soak.SCENARIOS.items():
            for override in ("", "0", "7", "-1"):
                with self.subTest(scenario=scenario, override=override):
                    result = subprocess.run(
                        ["bash", "-e", "-c", capture + command],
                        env={
                            **os.environ,
                            "SCENARIO": scenario,
                            "SHARD": "1",
                            "RUN_NUMBER": "2",
                            "RUNNER_TEMP": "/tmp/vopr soak contract",
                            "HISTORY_BUDGET": override,
                            "DEFAULT_HISTORY_BUDGET": str(default),
                        },
                        check=True,
                        capture_output=True,
                    )
                    arguments = result.stdout.decode().rstrip("\0").split("\0")
                    expected = str(default) if override in ("", "0") else override
                    self.assertEqual(
                        arguments[arguments.index("--histories") + 1], expected
                    )
                    self.assertEqual(
                        arguments[arguments.index("--scenario") + 1], scenario
                    )

    def test_finding_retains_seed_and_failure_evidence_and_fails(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            corpus, output = root / "corpus", root / "run"
            corpus.mkdir()
            (corpus / "retained.voprtrace").write_bytes(b"retained history")
            (corpus / "results.json").write_text("stale report")

            def campaign(command, **kwargs):
                self.assertIn("--fail-on-findings", command)
                self.assertIn("--defer-diagnostics", command)
                self.assertEqual(command[command.index("--workers") + 1], "1")
                self.assertFalse((output / "results.json").exists())
                (output / "history-failure.voprtrace").write_bytes(b"finding")
                (output / "results.json").write_text('{"failed": 1}')
                return subprocess.CompletedProcess(command, 1)

            with patch.object(soak, "run_process", side_effect=campaign):
                self.assertEqual(
                    soak.run_shard(Path("vopr"), "raft", 42, 1, corpus, output), 1
                )
            self.assertTrue((output / "history-failure.voprtrace").exists())
            self.assertEqual(len(list(output.glob("seed-*.voprtrace"))), 1)
            provenance = json.loads((output / "run.json").read_text())
            self.assertEqual(provenance["exit_code"], 1)
            self.assertEqual(provenance["seed"], 42)
            with self.assertRaises(ValueError):
                soak.run_shard(Path("vopr"), "raft", 42, 1, corpus, output)

    def test_missing_aggregate_is_not_success(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            with patch.object(
                soak, "run_process", return_value=subprocess.CompletedProcess([], 0)
            ):
                self.assertEqual(
                    soak.run_shard(
                        Path("vopr"), "standby", 1, 1, root / "empty", root / "run"
                    ),
                    1,
                )

    def test_merge_uses_fresh_authority_and_deduplicates_across_shards(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            inputs, output = root / "shards", root / "merged"
            for shard in ("a", "b"):
                (inputs / shard).mkdir(parents=True)
                (inputs / shard / "seed-old.voprtrace").write_bytes(b"old version")
                (inputs / shard / "history-0.voprtrace").write_bytes(b"current history")

            def merge(command, **kwargs):
                self.assertEqual(command[1], "corpus-merge")
                self.assertNotIn("--base", command)
                self.assertTrue(
                    Path(command[command.index("--trace") + 1]).name.startswith(
                        "history-"
                    )
                )
                self.assertEqual(command.count("--trace"), 2)
                (output / "index.json").write_text(
                    '{"artifacts": [], "quarantine": []}'
                )
                return subprocess.CompletedProcess(command, 0)

            with patch.object(soak, "run_process", side_effect=merge):
                self.assertEqual(soak.merge_corpus(Path("vopr"), inputs, output), 0)

    def test_merge_replay_divergence_is_retained_and_fails(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            inputs, output = root / "shards", root / "merged"
            inputs.mkdir()
            (inputs / "history-0.voprtrace").write_bytes(b"current history")

            def merge(command, **kwargs):
                (output / "index.json").write_text(
                    '{"artifacts": [], "quarantine": [{"reason": "replay_diverged"}]}'
                )
                return subprocess.CompletedProcess(command, 0)

            with patch.object(soak, "run_process", side_effect=merge):
                self.assertEqual(soak.merge_corpus(Path("vopr"), inputs, output), 1)
            self.assertTrue((output / "index.json").exists())

    def test_divergent_first_history_is_quarantined_with_valid_history_retained(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            inputs, output, retained = (
                root / "shards",
                root / "merged",
                root / "retained",
            )
            inputs.mkdir()
            bad = inputs / "history-0.voprtrace"
            good = inputs / "history-1.voprtrace"
            bad.write_bytes(b"divergent")
            good.write_bytes(b"current history")

            def merge(command, **kwargs):
                self.assertEqual(command[1], "corpus-merge")
                self.assertEqual(
                    command[-4:], ["--trace", str(bad), "--trace", str(good)]
                )
                (output / "trace-good.voprtrace").write_bytes(good.read_bytes())
                (output / "quarantine").mkdir()
                (output / "quarantine" / "bad.voprquarantine").write_bytes(
                    bad.read_bytes()
                )
                (output / "index.json").write_text(
                    json.dumps(
                        {
                            "scenario": "raft-group",
                            "artifacts": [{"path": "trace-good.voprtrace"}],
                            "quarantine": [{"reason": "replay_diverged"}],
                        }
                    )
                )
                return subprocess.CompletedProcess(command, 0)

            with patch.object(soak, "run_process", side_effect=merge):
                self.assertEqual(
                    soak.merge_corpus(Path("vopr"), inputs, output, retained), 1
                )
            self.assertEqual(
                (retained / "trace-good.voprtrace").read_bytes(), good.read_bytes()
            )
            self.assertEqual(
                (output / "quarantine" / "bad.voprquarantine").read_bytes(),
                bad.read_bytes(),
            )

    def test_duplicate_only_campaign_uses_current_replayable_seed_authority(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            corpus, run, output = root / "corpus", root / "run", root / "merged"
            corpus.mkdir()
            (corpus / "current.voprtrace").write_bytes(b"current history")
            (corpus / "old.voprtrace").write_bytes(b"old version")

            def campaign(command, **kwargs):
                (run / "results.json").write_text(
                    json.dumps(clean_report("raft", 42, 1))
                )
                return subprocess.CompletedProcess(command, 0)

            with patch.object(soak, "run_process", side_effect=campaign):
                self.assertEqual(
                    soak.run_shard(Path("vopr"), "raft", 42, 1, corpus, run), 0
                )
            self.assertEqual(list(run.glob("history-*.voprtrace")), [])

            def merge(command, **kwargs):
                self.assertEqual(command[1], "corpus-merge")
                candidates = [
                    Path(command[i + 1]).read_bytes()
                    for i, arg in enumerate(command)
                    if arg == "--trace"
                ]
                self.assertEqual(set(candidates), {b"current history", b"old version"})
                (output / "index.json").write_text(
                    '{"artifacts": [], "quarantine": [{"reason": "scenario_version_changed"}]}'
                )
                return subprocess.CompletedProcess(command, 0)

            with patch.object(soak, "run_process", side_effect=merge):
                self.assertEqual(soak.merge_corpus(Path("vopr"), run, output), 0)

    def test_no_replayable_authority_fails_without_publishing_a_corpus(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            inputs, output, retained = (
                root / "shards",
                root / "merged",
                root / "retained",
            )
            inputs.mkdir()
            bad = inputs / "history-0.voprtrace"
            bad.write_bytes(b"divergent")

            def replay(command, **kwargs):
                self.assertEqual(command[1], "corpus-merge")
                return subprocess.CompletedProcess(command, 1)

            with patch.object(soak, "run_process", side_effect=replay):
                self.assertEqual(
                    soak.merge_corpus(Path("vopr"), inputs, output, retained), 1
                )
            self.assertFalse(
                json.loads((output / "merge.json").read_text())["completed"]
            )
            self.assertFalse((output / "index.json").exists())
            self.assertFalse(retained.exists())
            self.assertEqual(bad.read_bytes(), b"divergent")

    def test_working_corpus_bounds_clean_traces_and_preserves_unique_findings(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            output, retained = root / "merged", root / "retained"
            output.mkdir()
            artifacts = []
            for index, fingerprints in enumerate(((), (), (), (7,), (7, 8), (9,))):
                name = f"trace-{index}.voprtrace"
                content = "".join(
                    json.dumps(
                        {"type": "failure", "fingerprint": value}, separators=(",", ":")
                    )
                    + "\n"
                    for value in fingerprints
                )
                (output / name).write_text(content)
                artifacts.append({"path": name})
            soak.retain_working_corpus(
                output,
                retained,
                {
                    "scenario": "production-standby-scaling",
                    "artifacts": artifacts,
                },
            )
            self.assertEqual(
                sorted(path.name for path in retained.iterdir()),
                [f"trace-{index}.voprtrace" for index in (0, 1, 3, 4, 5)],
            )
            selection = json.loads((output / "retention.json").read_text())
            self.assertEqual(selection["unique_findings"], 3)
            self.assertEqual(selection["archived"], 1)
            self.assertEqual(len(list(output.glob("*.voprtrace"))), 6)


if __name__ == "__main__":
    unittest.main()
