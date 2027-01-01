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

from benchmark_ocr_context import summarize


class ContextTests(unittest.TestCase):
    def test_separates_evidence_and_call_savings(self):
        row = {
            "route": "quality_retry",
            "calls": 2,
            "reasons": ["footer_only"],
            "outcome": "review",
        }
        hit = [{"match": True}]
        result = summarize(
            [
                row,
                dict(row, candidates=hit),
                dict(row, candidates=[], generated=hit),
                dict(row, candidates=hit, route="detected"),
                dict(row, calls=1),
                dict(row, reasons=["footer_only", "redacted"]),
            ]
        )
        self.assertEqual(result["context_outcomes"], {"review": 3})
        self.assertEqual(result["calls_without_context"], 8)
        self.assertEqual(result["candidates_matched"], 2)
        self.assertEqual(result["context_matches"], 1)
        self.assertEqual(result["labeled_context_pages"], 2)
        self.assertEqual(result["labeled_pages"], 3)

    def test_rejects_ambiguous_match(self):
        with self.assertRaises(ValueError):
            summarize([{"calls": 1, "flags": [], "candidates": [{"match": "false"}]}])
