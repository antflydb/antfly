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

from passage_posting_plan import parse_plan


class PostingPlanTest(unittest.TestCase):
    def setUp(self):
        self.lines = []
        for i in range(8):
            for j in range(1212):
                slot = (j * 3 + i) % 2624
                self.lines.append(
                    f"passage_leaf ordinal={i} slot={slot} posting={slot + 50} directory_rows=2624"
                )
            self.lines.append(
                f'passage_frozen_phases ordinal={i} warm=false profile={{"hbc_native_leaf_scan_hits":1212}}'
            )
            for warm in ("false", "true"):
                self.lines.append(
                    f"passage_frozen_query ordinal={i} warm={warm} outcome=ok"
                )
        self.lines.append("1 passed; 0 skipped; 0 failed; 0 leaked.")

    def test_preserves_per_query_order_and_overlap(self):
        orders = parse_plan(self.lines)
        self.assertEqual([0, 3, 6], orders[0][:3])
        self.assertEqual([3, 6, 9], orders[3][:3])

    def test_singleton_slot_zero_is_scoped_to_each_posting(self):
        lines = [
            line.replace(
                "slot=0 posting=50 directory_rows=2624",
                "slot=0 posting=9000 directory_rows=1",
            ).replace(
                "slot=3 posting=53 directory_rows=2624",
                "slot=0 posting=9001 directory_rows=1",
            )
            for line in self.lines
        ]
        orders = parse_plan(lines)
        self.assertEqual([2624, 2625, 6], orders[0][:3])
        self.assertEqual(2625, orders[3][0])
        lines[0] = self.lines[0].replace("posting=50", "posting=9001")
        with self.assertRaises(ValueError):
            parse_plan(lines)

    def test_rejects_missing_visit_bad_rank_or_conflicting_binding(self):
        for lines in (
            self.lines[:-1] + [self.lines[-1].replace("1 passed", "11 passed")],
            self.lines[1:],
            self.lines[:-2] + self.lines[-1:],
            [self.lines[0].replace("posting=50", "posting=53")] + self.lines[1:],
            [self.lines[1]] + self.lines[1:],
            [self.lines[0].replace("2624", "2625")] + self.lines[1:],
        ):
            with self.assertRaises(ValueError):
                parse_plan(lines)
