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

from repair_ocr_page import make_batch


class PageRepairTests(unittest.TestCase):
    def setUp(self):
        self.plan = dict(
            reader="reader@revision",
            document="scan",
            document_version="9",
            artifact="pages",
            generation=3,
            source_fingerprint="sha256:source",
            page_number=2,
            page_bbox=[0, 0, 60, 80],
            max_tokens=32,
            images=[{"bbox": [0, 60, 60, 80]}, {"bbox": [0, 0, 60, 10]}],
        )
        self.result = {
            "model": "reader@revision",
            "data": [
                {"index": 1, "text": "second", "status": "complete"},
                {"index": 0, "text": "café", "finish_reason": "stop"},
            ],
            "usage": {"completion_tokens": 9},
        }

    def test_repair_uses_input_order_and_utf8_bytes(self):
        (row,) = make_batch(self.plan, self.result)["transforms"]
        value = row["operations"][0]["value"]["value"]
        self.assertEqual(row["expected_version"], "9")
        self.assertEqual(
            value["repair"], {"generation": 3, "source_fingerprint": "sha256:source"}
        )
        (page,) = value["units"]
        self.assertEqual(page["text"], "café\nsecond")
        self.assertEqual([r["span"] for r in page["text_regions"]], [[0, 5], [6, 12]])
        self.assertEqual(page["reader_revision"], "revision")

    def test_unpinned_reader_uses_one_verified_serving_revision(self):
        self.plan["reader"] = self.result["model"] = "reader"
        for item in self.result["data"]:
            item["reader_attribution"] = {
                "model": "reader:safetensors",
                "revision": "a" * 40,
                "revision_source": "verified_installation",
            }
        (row,) = make_batch(self.plan, self.result)["transforms"]
        (page,) = row["operations"][0]["value"]["value"]["units"]
        self.assertEqual(page["reader_model"], "reader:safetensors")
        self.assertEqual(page["reader_revision"], "a" * 40)

        proof = self.result["data"][1]["reader_attribution"]
        proof["revision"] = "b" * 40
        with self.assertRaisesRegex(ValueError, "different model revisions"):
            make_batch(self.plan, self.result)
        del self.result["data"][1]["reader_attribution"]
        with self.assertRaisesRegex(ValueError, "omitted a verified serving revision"):
            make_batch(self.plan, self.result)

    def test_explicit_pin_accepts_matching_configured_attribution(self):
        revision = "a" * 40
        self.plan["reader"] = self.result["model"] = "reader:safetensors@" + revision
        for item in self.result["data"]:
            item["reader_attribution"] = {
                "model": "reader:safetensors",
                "revision": revision,
                "revision_source": "configured",
            }
        (row,) = make_batch(self.plan, self.result)["transforms"]
        (page,) = row["operations"][0]["value"]["value"]["units"]
        self.assertEqual(page["reader_revision"], revision)
        self.result["data"][0]["reader_attribution"]["revision"] = "b" * 40
        with self.assertRaisesRegex(ValueError, "different revision than requested"):
            make_batch(self.plan, self.result)

    def test_unknown_completion_at_cap_and_reported_truncation_are_rejected(self):
        del self.result["data"][0]["status"]
        self.result["usage"]["completion_tokens"] = 1
        with self.assertRaises(ValueError):
            make_batch(self.plan, self.result)
        self.result["usage"]["completion_tokens"] = 1
        self.result["data"][0]["status"] = "truncated"
        with self.assertRaises(ValueError):
            make_batch(self.plan, self.result)

    def test_wrong_model_missing_crop_and_invalid_geometry_are_rejected(self):
        self.result["model"] = "unrelated"
        with self.assertRaises(ValueError):
            make_batch(self.plan, self.result)
        self.result["model"] = "reader"
        with self.assertRaises(ValueError):
            make_batch(self.plan, self.result)
        self.result["model"] = self.plan["reader"]
        self.plan["images"][0]["bbox"][1] = -1
        with self.assertRaises(ValueError):
            make_batch(self.plan, self.result)
        self.result["data"].pop()
        with self.assertRaises(ValueError):
            make_batch(self.plan, self.result)
