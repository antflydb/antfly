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
import unittest

from ocr_routing import summarize


def row(text="sign sign", **extra):
    fields = {
        "id": "page",
        "sha256": "a" * 64,
        "reference": "sign sign",
        "text": text,
        "failed": False,
        "calls": 1,
        "pixels": 100,
        "gpu_ms": 1.0,
    }
    return json.dumps(fields | extra)


class RoutingReport(unittest.TestCase):
    def test_preserves_repeated_words_and_accounts_for_skips(self):
        report = summarize(
            [row()], [row("sign", failed=True, calls=0, pixels=0, gpu_ms=0)]
        )
        self.assertEqual(report["candidate"]["newly_missed_words"], 1)
        self.assertEqual(report["candidate"]["new_failures"], 1)
        self.assertEqual(report["candidate"]["calls"], 0)

    def test_does_not_offset_loss_with_unrelated_improvement(self):
        report = summarize([row("sign", reference="sign label")], [row("label")])
        self.assertEqual(report["candidate"]["newly_missed_words"], 1)

    def test_rejects_missing_duplicate_and_changed_pages(self):
        for candidate in (
            [],
            [row(id="other")],
            [row(sha256="b" * 64)],
            [row(gpu_ms=-1)],
        ):
            with self.assertRaises(ValueError):
                summarize([row()], candidate)
        with self.assertRaises(ValueError):
            summarize([row()] * 2, [row()] * 2)


if __name__ == "__main__":
    unittest.main()
