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
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from passage_frozen_replay import arm_settings, digest, verify


class ReplayTests(unittest.TestCase):
    def test_retention_arms_isolate_each_change(self):
        control = arm_settings("batch")
        for arm, flag in (
            ("point", "COVERAGE_BATCH_READS"),
            ("reserve", "RESERVE_VECTOR_DIRECTORY"),
            ("leveled", "RETAIN_LEVELED_PAGES"),
        ):
            settings = arm_settings(arm)
            self.assertEqual(
                [k for k in control if control[k] != settings[k]],
                ["ANTFLY_EXPERIMENT_" + flag],
            )
        self.assertEqual(set(arm_settings("combined").values()), {"1"})
        with self.assertRaises(ValueError):
            arm_settings("typo")

    def test_copy_detects_equal_length_corruption_and_links(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            image = root / "seed"
            image.mkdir()
            with self.assertRaises(ValueError):
                digest(image)
            (image / "wal").write_bytes(b"one")
            clone = shutil.copytree(image, root / "trial")
            self.assertEqual(digest(image), digest(clone))
            (clone / "wal").write_bytes(b"two")
            self.assertNotEqual(digest(image), digest(clone))
            (clone / "other").symlink_to(image / "wal")
            with self.assertRaises(ValueError):
                digest(clone)

    def test_must_check_counters_at_every_boundary_and_match_control(self):
        good = [
            "memory_progress "
            + json.dumps({"rows": 5120, "open_us": 75, "replay_us": 100}),
            "26 passed; 0 skipped; 0 failed; 0 leaked.",
        ]
        for phase in ("recovered", "reopened", "updated", "deleted", "reinserted"):
            count = 5116 if phase == "deleted" else 5120
            good.append(
                "memory_coverage "
                + json.dumps(
                    {
                        "phase": phase,
                        "documents": count,
                        "produced": count,
                        "failed": 0,
                        "skipped": 0,
                    }
                )
            )
        transition = {"intervals": {"recovery": {}}, "passes": [{"ordered": "same"}]}
        with patch("passage_frozen_replay.transition_summary", return_value=transition):
            self.assertEqual(
                verify(good, 5120, 6, "same")["progress"]["replay_us"], 100
            )
            with self.assertRaises(ValueError):
                verify(good, 5120, 6, "different")
            with self.assertRaises(ValueError):
                verify(
                    [s.replace("0 failed", "10 failed") for s in good], 5120, 6, "same"
                )
            for bad in (
                good[:-1],
                good[1:],
                good + [good[-1]],
                [s.replace("5116", "5120") for s in good],
            ):
                with self.assertRaises(ValueError):
                    verify(bad, 5120, 6, "same")
