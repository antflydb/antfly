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

from passage_cycle_residency import changes


class CycleResidency(unittest.TestCase):
    def test_changed_file_is_not_a_refault_and_gains_are_per_page(self):
        old = {1: (".afps", bytes([1, 0, 0, 1])), 2: (".tbl", bytes([0, 1]))}
        new = {1: (".afps", bytes([0, 1, 0, 1])), 3: (".tbl", bytes([1]))}
        ranges = {1: [("quantized", 0, 1), ("vector_directory", 1, 4)]}
        a, b = (1, 2, old, {}), (5, 6, new, ranges)
        report = changes(a, b, dict(start_unix_ns=3, end_unix_ns=4))
        self.assertEqual(report["only_before"], 2)
        self.assertEqual(report["only_after"], 1)
        self.assertNotIn(".tbl", report["groups"])
        self.assertEqual(
            report["groups"][".afps"], dict(pages=4, initial=2, gained=1, lost=1)
        )
        self.assertEqual(report["owners"]["quantized"]["lost"], 1)
        self.assertEqual(report["owners"]["vector_directory"]["gained"], 1)
        for start, end in [(1, 4), (3, 6), (4, 3)]:
            with self.assertRaisesRegex(ValueError, "bracket"):
                changes(a, b, dict(start_unix_ns=start, end_unix_ns=end))

    def test_replaced_postings_cannot_be_compared(self):
        with self.assertRaisesRegex(ValueError, "no shared"):
            changes(
                (1, 2, {1: (".afps", b"\0")}, {}),
                (5, 6, {2: (".afps", b"\1")}, {}),
                dict(start_unix_ns=3, end_unix_ns=4),
            )
