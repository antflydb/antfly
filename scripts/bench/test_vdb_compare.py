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

from vdb_compare import ARMS, MATCH, compare


def fixture(arm):
    r = dict.fromkeys(MATCH, "matched")
    r.update(rows=2000000, batch=128, arm=arm, complete=True)
    m = {
        "rows_per_s": 100,
        "tail_rows_per_s": 100,
        "tail_rows": 250112,
        "rows_per_s_through_catchup": 99,
        "warm_after": {w: {"qps": 250, "ms": {"p95": 20}} for w in ("1", "8")},
        "errors": 0,
        "skips": 0,
        "ordered_sha256": "same",
        "recall_at_100": 0.95,
        "writes_ms": {"p95": 300},
        "document_s": 1,
        "progress": {"distinct_rank_one_ahead_of_checkpoint": 1},
        "checkpoint_bytes_per_row": 512,
    }
    return r, m


class CompareTests(unittest.TestCase):
    def setUp(self):
        self.inputs = {arm: fixture(arm) for arm in ARMS}

    def test_comparability(self):
        for k in MATCH:
            with self.subTest(k=k):
                inputs = {arm: fixture(arm) for arm in ARMS}
                inputs["candidate"][0][k] = None
                with self.assertRaisesRegex(ValueError, k):
                    compare(inputs)

    def test_threshold(self):
        m = self.inputs["incremental"][1]
        m["tail_rows_per_s"] = 95
        m["warm_after"]["8"]["ms"]["p95"] = 21
        self.assertEqual(
            compare(self.inputs)["arms"]["incremental"]["review"],
            ["tail_rows_per_s", "warm_p95_8"],
        )

    def test_diagnostic_incomplete(self):
        r, m = self.inputs["shipping"]
        r["complete"] = False
        m["skips"] = 1
        m["progress"]["distinct_rank_one_ahead_of_checkpoint"] = 0
        m["ordered_sha256"] = "other"
        arms = compare(self.inputs)["arms"]
        self.assertEqual(
            arms["shipping"]["review"], ["serving", "no_precheckpoint_witness"]
        )
        self.assertEqual(arms["candidate"]["review"], ["ranking_changed"])
