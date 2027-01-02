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

"""Reject invalid and incomplete synthetic checkpoint comparisons."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).parent))
from hbc_tier import planned_flags, receipt
from vdb_scale import POLICY_FLAGS

FIXTURE = """checkpoint_order queries=8 boundaries=10 sha256=HASH
1 passed; 0 skipped; 0 failed; 0 leaked.
checkpoint_tier through=4096 kept=4 depth=5 retained_bytes=9 wal=1 written=2 build_ns=3 publish_ns=1
checkpoint_suffix arm=delta inserted=36 apply_ns=7 build_ns=14 publish_ns=4 written=19 wal=6 close_ns=4 reopen_ns=2 probe_p95_ns=10 recall_hits=778 recall_total=800
checkpoint_cold through=4096 reads=5 read_bytes=20480 writes=3 write_bytes=12288 wall_ns=4
checkpoint_after_publish through=4096 queries=8 ns=100 reads=5 read_bytes=20480
checkpoint_suffix_warm through=4096 queries=32 p95_ns=8
""".replace("HASH", "c" * 64)


class Tier(unittest.TestCase):
    def test_staged_plan_only_changes_overlay_and_requires_full_rewrite(self):
        base, combined = planned_flags(True), planned_flags(False)
        key = "ANTFLY_EXPERIMENT_FLATTEN_OVERLAY_PLAN"
        self.assertEqual(0, base.pop(key))
        self.assertEqual(1, combined.pop(key))
        self.assertEqual(base, combined)
        self.assertEqual(
            {f"ANTFLY_EXPERIMENT_{name}": 1 for name in POLICY_FLAGS["flatten_stages"]},
            base,
        )
        folded = FIXTURE.replace("kept=4 depth=5", "kept=0 depth=1")
        for arm in ("flatten_stages", "planned", "control"):
            with self.assertRaises(ValueError):
                receipt(folded, 4, arm)

    def test_suffix_and_cut_are_distinct(self):
        record = receipt(FIXTURE, 4, "force")
        self.assertEqual(2, record["boundary"]["written"])
        self.assertEqual(19, record["suffix"]["written"])
        self.assertEqual(5, record["first_wave"]["reads"])
        self.assertEqual(778, record["suffix"]["recall_hits"])
        self.assertEqual(8, record["warm"]["p95_ns"])

    def test_missing_wrong_and_duplicate_measurements(self):
        for malformed in (
            FIXTURE * 2,
            FIXTURE.replace("depth=5", "depth=1"),
            FIXTURE.replace("inserted=36", "inserted=4"),
            FIXTURE.replace("boundaries=10", "boundaries=9"),
            FIXTURE.replace("0 leaked", "1 leaked"),
            FIXTURE.replace("queries=32", "queries=0"),
        ):
            with self.assertRaises(ValueError):
                receipt(malformed, 4, "auto")
        with self.assertRaises(ValueError):
            receipt(FIXTURE, 4, "control")
