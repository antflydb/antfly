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

import unittest

from cache_overlay import compile_state


class CompileState(unittest.TestCase):
    def test_selects_only_the_requested_unit_and_profile(self):
        output = """
+- compile lib antfly-restore-coordinator fast x86_64-linux-gnu success 110ms MaxRSS:110M
+- compile lib antfly-runtime-api_kernel fast native cached 217ms MaxRSS:35M
+- compile lib antfly-runtime-api_kernel debug native success 2m MaxRSS:10G
"""
        name = "antfly-runtime-api_kernel"
        self.assertEqual(compile_state(output, "lib", name), "success")
        self.assertEqual(compile_state(output, "lib", name, "fast"), "cached")
        with self.assertRaises(RuntimeError):
            compile_state(output, "lib", "antfly-restore-coordinator", "debug")
        with self.assertRaises(RuntimeError):
            compile_state(output, "lib", name, "safe")


class OperationProfiles(unittest.TestCase):
    def test_control_can_restore_top_level_build_helpers_without_mutating_source(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory

        from cache_overlay import freeze_zig_sources, link_children

        cache = Path(__file__).resolve().parents[1] / ".zig-cache"
        cache.mkdir(exist_ok=True)
        with TemporaryDirectory(dir=cache) as tmp:
            source = Path(tmp) / "source"
            overlay = Path(tmp) / "control"
            files = ["build.zig", "build_memory_profile_test.zig", "pkg/api/root.zig"]
            for name in files:
                path = source / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("new")
            link_children(source, overlay)
            frozen = freeze_zig_sources(source, overlay)
            self.assertCountEqual(frozen, [overlay / name for name in files])
            for path in frozen:
                self.assertEqual(path.resolve(), path)
                path.write_text("old")
                self.assertEqual((source / path.relative_to(overlay)).read_text(), "new")

    def phases(self, step, existing, mode="debug"):
        from pathlib import Path
        from unittest.mock import patch

        from measure_restore_units import OWNERS, phases

        files = {Path(OWNERS[f"antfly-{name}-coordinator"]) for name in existing}
        with patch.object(Path, "exists", lambda path: path in files):
            return list(phases(Path("."), mode, "runtime-unit-" + step))

    def test_caller_control_and_existing_restore_owner(self):
        from measure_restore_units import API, HANDLER, OWNERS

        restore = "antfly-restore-coordinator"
        control = ("edit", API, HANDLER)
        cold = ("cold", None, None)
        owner = ("edit-restore", restore, OWNERS[restore])
        self.assertEqual(self.phases("api_kernel", []), [cold, control])
        self.assertEqual(self.phases("api_kernel", ["restore"]), [cold, control, owner])
        self.assertEqual(self.phases("api_kernel", ["restore"], "fast"), [cold, owner])

    def test_private_edits_follow_consumers(self):
        owners = ["restore", "backup", "query"]
        for step, expected in [
            ("api_kernel", ["cold", "edit-restore", "edit-backup", "edit-query"]),
            ("storage-adapter", ["cold", "edit-query"]),
            ("distributed", ["cold", "edit-query"]),
            ("serverless", ["cold"]),
        ]:
            with self.subTest(step=step):
                self.assertEqual([p[0] for p in self.phases(step, owners)], expected)
        storage = self.phases("storage-adapter", ["restore"])
        self.assertEqual(storage[-1][1], "antfly-storage-kernel")
        self.assertTrue(storage[-1][2].endswith("/table_reads.zig"))

    def test_candidate_only_uses_one_snapshot_and_no_baseline(self):
        from unittest.mock import patch

        import measure_restore_units as profile

        cli = [
            "measure_restore_units.py",
            "--candidate-only",
            "--optimize",
            "fast",
            "--report",
            ".zig-cache/test-operation-profile.json",
        ]
        with (
            patch("sys.argv", cli),
            patch.object(profile, "git", return_value=b"") as git,
            patch.object(profile, "snapshot") as snapshot,
            patch.object(profile, "measure") as measure,
        ):
            profile.main()
        snapshot.assert_called_once()
        self.assertIsNone(snapshot.call_args.args[1])
        measure.assert_called_once()
        self.assertEqual(measure.call_args.args[2], "after")
        self.assertIsNone(measure.call_args.args[3]["baseline"])
        self.assertFalse(any("--verify" in call.args for call in git.call_args_list))
