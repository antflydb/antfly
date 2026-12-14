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

from unittest import TestCase

from passage_projection_ranges import batch_plan, capture, grouping, LIMIT, PAGE


class ProjectionRangesTest(TestCase):
    trace = """PROJECTION_BEGIN id=1 keys=3 ns=3
PROJECTION_BEGIN id=1 keys=3 ns=10
PROJECTION_BEGIN id=2 keys=1 ns=12
PROJECTION_RANGE id=1 mode=sync file=af offset=1 len=5 ns=15
PROJECTION_RANGE id=2 mode=async file=af offset=4095 len=2 ns=14
PROJECTION_RANGE id=1 mode=sync file=af offset=8192 len=5 ns=18
PROJECTION_RANGE id=1 mode=sync file=bf offset=0 len=5 ns=20
PROJECTION_END id=2 ns=21
PROJECTION_END id=1 ns=24
passage_io_interval release_ns=10 last_response_ns=24 warm=false
PROJECTION_BEGIN id=3 keys=7 ns=25
"""

    def test_scope_and_page_alignment(self):
        batches, rows, modes = capture(self.trace.splitlines())
        self.assertEqual(dict(modes), {"sync": 3, "async": 1})
        self.assertEqual(rows[0], [0, 0, PAGE * 2, 4, 2])
        self.assertEqual(grouping(rows, batches, 0, "batch"), (4, PAGE * 5))
        self.assertEqual(grouping(rows, batches, PAGE, "batch"), (3, PAGE * 6))
        self.assertEqual(grouping(rows, batches, 0, "10ms"), (2, PAGE * 4))
        plan = batch_plan(batches, rows)
        self.assertEqual([r[3:] for r in plan], [[0, 1]] * 3 + [[2, 2]])
        self.assertEqual([r[:3] for r in plan], [r[:3] for r in rows[1:] + rows[:1]])
        batches[2] = (10_000_010, 1)
        self.assertEqual(grouping(rows, batches, 0, "10ms"), (4, PAGE * 5))
        self.assertEqual(grouping(rows, batches, 0, "wave"), (2, PAGE * 4))

    def test_reject_incomplete_or_invalid_traces(self):
        for item in (
            "PROJECTION_END id=1 ns=24",
            "passage_io_interval release_ns=10 last_response_ns=24 warm=false",
            "PROJECTION_BEGIN id=2 keys=1 ns=12",
        ):
            with self.assertRaises(ValueError):
                capture(self.trace.replace(item, "").splitlines())
        for field in ("len=0", "len=1048577", "len=-2"):
            with self.assertRaises(ValueError):
                capture(self.trace.replace("len=5", field).splitlines())

    def test_group_span_bound(self):
        rows = [[0, 0, LIMIT, 0, 1], [0, LIMIT, PAGE, 1, 1]]
        self.assertEqual(grouping(rows, {1: (1, 2)}, PAGE, "batch"), (2, LIMIT + PAGE))
