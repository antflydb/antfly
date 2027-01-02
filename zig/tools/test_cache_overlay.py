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

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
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
    def test_successful_build_preserves_exact_zig_reservation_overruns(self):
        from measure_restore_units import reservation_overruns

        output = """
runtime-unit-distributed
+- compile lib antfly-runtime-distributed fast native failure
error: memory usage peaked at 19.40GB (19395936256 bytes), exceeding the declared upper bound of 19.32GB (19318486016 bytes)

Build Summary: 36/36 steps succeeded
+- compile lib antfly-runtime-distributed fast native success 11m MaxRSS:19G
"""
        self.assertEqual(
            list(reservation_overruns(output)),
            [
                {
                    "kind": "lib",
                    "unit": "antfly-runtime-distributed",
                    "mode": "fast",
                    "peak_rss_bytes": 19395936256,
                    "reservation_bytes": 19318486016,
                }
            ],
        )
        clean = "Build Summary: 1/1 steps succeeded"
        self.assertEqual(list(reservation_overruns(clean)), [])

    def test_control_can_restore_top_level_build_helpers_without_mutating_source(self):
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
                self.assertEqual(
                    (source / path.relative_to(overlay)).read_text(), "new"
                )

    def phases(self, step, existing, mode="debug", linux_baseline=True):
        from unittest.mock import patch

        from measure_restore_units import OWNERS, SQL, phases

        files = {
            Path(OWNERS[SQL if name == "sql" else f"antfly-{name}-coordinator"])
            for name in existing
        }
        with patch.object(Path, "exists", lambda path: path in files):
            return list(phases(Path("."), mode, "runtime-unit-" + step, linux_baseline))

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
        owners = ["restore", "backup", "query", "sql"]
        for step, expected in [
            (
                "api_kernel",
                ["cold", "edit-restore", "edit-backup", "edit-query", "edit-sql"],
            ),
            ("storage-adapter", ["cold", "edit-query", "edit-sql"]),
            ("distributed", ["cold", "edit-query", "edit-sql"]),
            ("serverless", ["cold"]),
        ]:
            with self.subTest(step=step):
                self.assertEqual([p[0] for p in self.phases(step, owners)], expected)
        storage = self.phases("storage-adapter", ["restore"])
        self.assertEqual(storage[-1][1], "antfly-storage-kernel")
        self.assertTrue(storage[-1][2].endswith("/table_reads.zig"))

    def test_fast_profiles_only_measure_linked_sql(self):
        from unittest.mock import patch

        owners = ["restore", "backup", "query", "sql"]
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
        ):
            for step in ("api_kernel", "storage-adapter", "distributed"):
                with self.subTest(step=step):
                    darwin = self.phases(step, owners, "fast", linux_baseline=False)
                    self.assertEqual(darwin[-1][0], "edit-sql")
                    self.assertEqual(self.phases(step, owners, "fast"), darwin[:-1])

    def test_debug_cache_matrix_tracks_grammar_ownership(self):
        from unittest.mock import patch

        from check_query_owner_cache import operation_matrix

        with (
            patch("platform.system", return_value="Linux"),
            patch("platform.machine", return_value="aarch64"),
        ):
            units, edits = operation_matrix(False)
            self.assertNotIn("sql", units)
            self.assertEqual(
                edits["grammar"][1], {"api", "distributed", "storage", "embedded"}
            )
            self.assertFalse(edits["sql_compiler"][1])
            units, edits = operation_matrix(True)
            self.assertIn("sql", units)
            self.assertEqual(edits["grammar"][1], {"sql", "embedded"})
            self.assertEqual(edits["sql_compiler"][1], {"sql"})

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
