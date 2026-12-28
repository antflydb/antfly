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
import json
import os
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import zig_e2e_shard as shards
from merge_e2e_durations import merge
from summarize_e2e_timings import summarize


def item(name, distributed=False):
    return SimpleNamespace(
        nodeid=name,
        fixturenames=[shards.DISTRIBUTED_FIXTURE] if distributed else ["backup_api"],
    )


def config(shard, plan=None):
    values = {
        "antfly_ci_shard": shard,
        "antfly_ci_plan": plan,
        "antfly_ci_plan_output": None,
    }
    return SimpleNamespace(
        getoption=lambda name, default=None: values.get(name, default),
        hook=SimpleNamespace(pytest_deselected=lambda **kw: None),
    )


class ShardTests(unittest.TestCase):
    def test_balanced_partition_preserves_groups_and_is_order_independent(self):
        rows = [
            (
                f"test_a.py::test_{i}",
                f"group-{i // 2}",
                "ordinary" if i < 12 else "recovery",
                float(i + 1),
            )
            for i in range(24)
        ]
        plan = shards.balance_records(rows)
        self.assertEqual(plan, shards.balance_records(list(reversed(rows))))
        for i in range(0, 24, 2):
            self.assertEqual(
                plan["assignments"][rows[i][0]], plan["assignments"][rows[i + 1][0]]
            )
        self.assertEqual(len(plan["assignments"]), 24)
        self.assertEqual(
            set(plan["assignments"].values()),
            {f"{family}-{i}" for family in ("ordinary", "recovery") for i in range(3)},
        )
        entries = [item(row[0], row[2] == "recovery") for row in rows]
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "plan.json"
            path.write_text(json.dumps(plan))
            selected = []
            for shard in set(plan["assignments"].values()):
                lane = list(reversed(entries))
                shards.pytest_collection_modifyitems(config(shard, str(path)), lane)
                selected.extend(i.nodeid for i in lane)
            self.assertEqual(sorted(selected), sorted(i.nodeid for i in entries))
            self.assertEqual(len(selected), len(set(selected)))
            with self.assertRaisesRegex(ValueError, "collection differs"):
                shards.pytest_collection_modifyitems(
                    config("ordinary-0", str(path)), entries[:-1]
                )

    @unittest.skipUnless(importlib.util.find_spec("pytest"), "requires pytest")
    def test_base_plan_and_execution_collect_the_same_marked_tests(self):
        # Exercise pytest's marker deselection and the real planning hook,
        # including the integration marker that previously split collection.
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            (root / "pytest.ini").write_text(
                "[pytest]\nmarkers =\n    iceberg_integration: full suite only\n"
            )
            (root / "test_collection.py").write_text(
                "import pytest\n"
                "def test_base(): pass\n"
                "@pytest.mark.iceberg_integration\n"
                "def test_iceberg(): pass\n"
            )
            marker = subprocess.check_output(
                [sys.executable, str(Path(shards.__file__)), "base-marker"],
                text=True,
            ).strip()
            command = [
                sys.executable,
                "-m",
                "pytest",
                "--collect-only",
                "-q",
                "-p",
                "zig_e2e_shard",
                "-m",
                marker,
                str(root),
            ]
            env = dict(
                os.environ,
                PYTHONPATH=os.pathsep.join(
                    (
                        str(Path(shards.__file__).parent),
                        str(Path(__file__).resolve().parents[2] / "zig/e2e/antfly"),
                    )
                ),
            )
            env.pop("ANTFLY_E2E_SHARD_PLAN", None)
            plan = root / "plan.json"
            result = subprocess.run(
                command + ["--antfly-ci-plan-output", str(plan)],
                capture_output=True,
                text=True,
                env=env,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(plan.read_text())
            self.assertEqual(len(data["assignments"]), 1)
            self.assertTrue(next(iter(data["assignments"])).endswith("::test_base"))
            shard = next(iter(data["assignments"].values()))
            result = subprocess.run(
                command + ["--antfly-ci-plan", str(plan), "--antfly-ci-shard", shard],
                capture_output=True,
                text=True,
                env=env,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("test_base", result.stdout)
            self.assertNotIn("test_iceberg", result.stdout)

    def test_balancing_accounts_for_long_cases(self):
        rows = [
            (str(i), str(i), "recovery", v)
            for i, v in enumerate([300, 200, 100, 100, 100, 100])
        ]
        totals = shards.balance_records(rows)["estimated_seconds"]["recovery"]
        self.assertLessEqual(max(totals), 300)

    def test_duplicates_fail_and_mixed_groups_stay_in_recovery(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            shards.balance_records(
                [("a", "g", "ordinary", 1), ("a", "h", "ordinary", 1)]
            )
        plan = shards.balance_records(
            [("a", "g", "ordinary", 1), ("b", "g", "recovery", 1)]
        )
        self.assertEqual(plan["assignments"], {"a": "recovery-0", "b": "recovery-0"})
        self.assertEqual(plan["estimated_seconds"]["recovery"], [2, 0, 0])

    def test_legacy_workflow_keeps_its_complete_two_lane_partition(self):
        entries = [item(f"test_a.py::test_{i}", i % 3 != 0) for i in range(120)]
        selected = []
        for shard in ("ordinary", "recovery-0", "recovery-1"):
            lane = entries.copy()
            shards.pytest_collection_modifyitems(config(shard), lane)
            selected.extend(i.nodeid for i in lane)
        self.assertEqual(sorted(selected), sorted(i.nodeid for i in entries))
        self.assertEqual(
            shards.shard_for_item(item("test_online_merge_recovery.py::test_codec")),
            "ordinary",
        )
        for shard in ("ordinary-0", "recovery-2"):
            with self.assertRaisesRegex(ValueError, "requires"):
                shards.pytest_collection_modifyitems(config(shard), entries)

    def test_identity_and_full_selection(self):
        names = (
            "test_a.py::test_a[x]",
            "e2e/antfly/test_a.py::test_a[x]",
            "e2e/antfly/test_a.py::test_a[x]@group",
        )
        self.assertEqual(len({shards.shard_for_item(item(n, True)) for n in names}), 1)
        entries = [item(n) for n in names]
        before = entries.copy()
        shards.pytest_collection_modifyitems(config("all"), entries)
        self.assertEqual(entries, before)

    def test_history_merge_preserves_other_lane_observations(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            baseline = root / "base.json"
            base = {
                "version": 1,
                "tests": {
                    "a": {"seconds": 1, "samples": 1},
                    "b": {"seconds": 2, "samples": 1},
                },
            }
            baseline.write_text(json.dumps(base))
            observations = []
            for node, seconds in [("a", 3), ("b", 4)]:
                data = json.loads(json.dumps(base))
                data["tests"][node] = {"seconds": seconds, "samples": 2}
                path = root / f"{node}.json"
                path.write_text(json.dumps(data))
                observations.append(path)
            result = merge(baseline, observations)
            self.assertEqual(result["tests"]["a"]["seconds"], 3)
            self.assertEqual(result["tests"]["b"]["seconds"], 4)
            with self.assertRaisesRegex(ValueError, "multiple lanes"):
                merge(baseline, [observations[0], observations[0]])

    def test_history_merge_migrates_prefixed_seed_and_measured_keys(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            baseline = root / "base.json"
            lane = root / "lane.json"
            baseline.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "tests": {
                            "e2e/antfly/test_a.py::test_case[a@b]": {
                                "seconds": 350,
                                "samples": 1,
                            },
                            "test_a.py::test_case[a@b]": {"seconds": 300, "samples": 2},
                        },
                    }
                )
            )
            lane.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "tests": {
                            "e2e/antfly/test_a.py::test_case[a@b]": {
                                "seconds": 350,
                                "samples": 1,
                            },
                            "test_a.py::test_case[a@b]": {"seconds": 240, "samples": 3},
                        },
                    }
                )
            )
            result = merge(baseline, [lane])
            self.assertEqual(
                result["tests"],
                {
                    "test_a.py::test_case[a@b]": {"seconds": 240, "samples": 3},
                },
            )
            self.assertEqual(
                shards.canonical_nodeid("e2e/antfly/test_a.py::test_case[a@b]@group"),
                "test_a.py::test_case[a@b]",
            )

    def test_summary_includes_setup_and_teardown_for_each_group(self):
        plan = shards.balance_records(
            [("a", "shared", "ordinary", 1), ("b", "shared", "ordinary", 1)]
        )
        text = summarize(
            plan,
            {
                "tests": {
                    "a": {"setup": 2, "call": 3, "teardown": 4},
                    "b": {"setup": 1, "call": 5, "teardown": 6},
                }
            },
        )
        self.assertIn("| `shared` | 3.00 | 8.00 | 10.00 |", text)
        self.assertIn("| teardown | 10.00 |", text)

    def test_full_api_suite_uses_every_planned_lane_without_raising_parallelism(self):
        import re

        workflow = (
            Path(__file__).resolve().parents[2] / ".github/workflows/zig-tests.yml"
        ).read_text()
        full = workflow.split("  e2e-full-tests:\n", 1)[1].split("  e2e-full:\n", 1)[0]
        choices = re.findall(r"'(\[[^'\n]+\])'", full.split("    env:\n", 1)[0])
        suites = json.loads(choices[-1])
        lanes = {
            name.removeprefix("antfly-")
            for name in suites
            if name.startswith("antfly-")
        }
        self.assertEqual(
            lanes, {name for name in shards.SHARDS if name not in {"all", "ordinary"}}
        )
        self.assertIn("max-parallel: 2", full)
        self.assertIn("--antfly-ci-plan", full)
        self.assertIn('--antfly-ci-shard "${suite#antfly-}"', full)
        self.assertIn("ANTFLY_E2E_FULL_LAKE", full)
        self.assertNotIn("base-marker", full)
        self.assertIn("antfly-e2e-full-timings-", full)
        self.assertIn(
            'test "$PLAN_RESULT" = "success"', workflow.split("  e2e-full:\n", 1)[1]
        )

    def test_workflow_requires_all_shards_plan_and_fd_lane(self):
        workflow = (
            Path(__file__).resolve().parents[2] / ".github/workflows/zig-tests.yml"
        ).read_text()
        planner = workflow.split("  e2e-base-plan:\n", 1)[1].split(
            "  e2e-base-tests:\n", 1
        )[0]
        # Collecting backup and inventory tests imports the recovery package.
        # A cone containing scripts/ci only includes siblings that are files.
        _, sparse, paths = planner.partition("sparse-checkout: |")
        if sparse:
            checkout = paths.partition("\n      - ")[0]
            self.assertTrue({"scripts", "scripts/recovery"} & set(checkout.split()))
        runner = (Path(__file__).with_name("zig-e2e-base-linux.sh")).read_text()
        for invocation in (planner, runner):
            self.assertIn("zig_e2e_shard.py", invocation)
            self.assertIn("base-marker)", invocation)
            self.assertNotIn("not objectstore_integration", invocation)
        base = workflow.split("  e2e-base-tests:\n", 1)[1].split(
            "  e2e-base-low-fd:\n", 1
        )[0]
        for family in ("ordinary", "recovery"):
            for i in range(3):
                self.assertIn(f"shard: {family}-{i}", base)
        self.assertNotIn("continue-on-error:", base)
        self.assertIn('ANTFLY_E2E_PROCESS_WORKERS: "1"', base)
        self.assertIn("ANTFLY_E2E_SHARD_PLAN=", base)
        self.assertIn("if: always()", base)
        self.assertNotIn("Run low-FD", base)
        low_fd = workflow.split("  e2e-base-low-fd:\n", 1)[1].split("  e2e-base:\n", 1)[
            0
        ]
        self.assertIn(
            "Retain failed low-FD server logs and cluster diagnostics", low_fd
        )
        self.assertIn("if: failure()", low_fd)
        self.assertIn("/native-stacks.txt", low_fd)
        self.assertIn("/failure-diagnostics.json", low_fd)
        self.assertIn("*.log", low_fd)
        gate = workflow.split("  e2e-base:\n")[1].split("  e2e-full-build:\n")[0]
        needs = next(
            line for line in gate.splitlines() if line.strip().startswith("needs:")
        )
        dependencies = {
            name.strip() for name in needs.split("[", 1)[1].split("]", 1)[0].split(",")
        }
        self.assertTrue(
            {
                "e2e-base-plan",
                "e2e-base-tests",
                "e2e-base-low-fd",
                "embedded-sdk-native",
                "source-sdk-native",
                "pgwire-driver-conformance",
                "better-auth",
            }
            <= dependencies
        )
        self.assertIn('test "$LOW_FD_RESULT" = "success"', gate)
        self.assertIn('test "$PLAN_RESULT" = "success"', gate)
        self.assertIn('test "$BETTER_AUTH_RESULT" = "success"', gate)
        self.assertIn('test "$SOURCE_SDK_RESULT" = "success"', gate)
        for block in workflow.split('if ! "$helper"')[1:3]:
            paths = shlex.split(
                block.split("\n          then", 1)[0]
                .split(" -- ", 1)[1]
                .replace("\\\n", " ")
            )
            for name in (
                "zig_e2e_shard.py",
                "merge_e2e_durations.py",
                "antfly_e2e_durations.json",
            ):
                self.assertIn("scripts/ci/" + name, paths)


if __name__ == "__main__":
    unittest.main()
