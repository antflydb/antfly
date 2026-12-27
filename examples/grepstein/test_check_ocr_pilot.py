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

import hashlib
import unittest

from check_ocr_pilot import ALIAS, ROLES, audit, check, compare, score_grid


class PilotEvidence(unittest.TestCase):
    def test_repetitive_tail_is_diagnostic_only_on_truncation(self):
        item = {"status": "truncated", "text": "abc" * 200}
        self.assertIn("repeating", next(iter(audit({"data": [item]})))["reason"])
        item["status"] = "complete"
        self.assertEqual(list(audit({"data": [item]})), [])

    def setUp(self):
        self.result = {
            "model": "antfly/grepstein-ocr",
            "document": {
                "status": "complete",
                "sources": [{"sha256": hashlib.sha256(b"image").hexdigest()}],
                "models": [
                    {
                        "model": ALIAS + r,
                        "identity": hashlib.sha256(r.encode()).hexdigest(),
                    }
                    for r in ROLES
                ],
                "definition_sha256": "a" * 64,
                "runtime_version": "0.3.10",
            },
            "usage": {
                "visited_pages": 1,
                "completed_pages": 1,
                "physical_model_calls": 1,
            },
            "events": [
                {"phase": "reading", "model": ALIAS + "fast"},
                {"phase": "decision", "action": "accept"},
                {"phase": "accepted"},
            ],
            "data": [
                {
                    "text": '<table><tr style="x"><td>42</td></tr></table> footer',
                    "model": ALIAS + "fast",
                    "status": "complete",
                }
            ],
        }

    def verify(self):
        return check(b"image", self.result, ["footer"], 1, 1)

    def test_reviewed_grid_checks_positions_blanks_and_image_identity(self):
        ref = {
            "image_sha256": hashlib.sha256(b"image").hexdigest(),
            "cells": [["A", "B"], ["", "42"]],
        }
        for text in (
            "<table><tr><th>A</th><th>B</th></tr><tr><td></td><td>42</td></tr></table>",
            "|A|B|\n|---|---|\n| |42|",
        ):
            self.result["data"][0]["text"] = text
            self.assertTrue(score_grid(b"image", self.result, ref)["exact"])
            with self.assertRaises(ValueError):
                score_grid(b"other", self.result, ref)
        self.result["data"][0]["text"] = "|A|B|\n|---|---|\n|42| |"
        self.assertEqual(score_grid(b"image", self.result, ref)["mismatches"], 2)
        self.result["data"][0]["text"] = "|A|\n|---|\n|42|"
        with self.assertRaises(ValueError):
            score_grid(b"image", self.result, ref)

    def test_partial_or_unbound_grid_never_qualifies(self):
        ref = {"image_sha256": hashlib.sha256(b"image").hexdigest(), "cells": [["42"]]}
        del self.result["document"]
        self.assertFalse(score_grid(b"image", self.result, ref)["exact"])
        ref["cells"] = [[None]]
        with self.assertRaises(ValueError):
            score_grid(b"image", self.result, ref)

    def test_two_reader_retry(self):
        self.result["document"]["models"] = self.result["document"]["models"][:2]
        with self.assertRaisesRegex(ValueError, "missing table retry"):
            self.verify()
        self.result["usage"]["physical_model_calls"] = 2
        self.result["data"][0]["model"] = ALIAS + "accurate"
        self.result["events"][1:1] = [
            {"phase": "decision", "action": "accurate"},
            {"phase": "reading", "model": ALIAS + "accurate"},
        ]
        check(b"image", self.result, ["footer"])
        del self.result["events"][2]
        with self.assertRaises(ValueError):
            check(b"image", self.result, ["footer"])

    def test_two_reader_page_completion(self):
        doc = self.result["document"]
        doc["models"] = doc["models"][:2]
        doc["sources"][0]["id"] = "image-0"
        self.result["data"][0]["text"] = "footer"
        events = self.result["events"]
        events[-1].update(source_id="image-0", page_number=1)
        completion = dict(events[-1], status="complete")
        events.extend([completion, {"phase": "complete", "status": "complete"}])
        self.assertEqual(check(b"image", self.result, ["footer"])["calls"], 1)
        for field, value in (
            ("source_id", "image-1"),
            ("page_number", 2),
            ("status", None),
            ("status", "unresolved"),
            ("action", "accept"),
        ):
            with self.subTest(field=field, value=value):
                events[-2] = {**completion, field: value}
                with self.assertRaisesRegex(ValueError, "invalid page completion"):
                    check(b"image", self.result, ["footer"])
        events[-2:] = [completion]
        with self.assertRaisesRegex(ValueError, "invalid full-page selection"):
            check(b"image", self.result, ["footer"])

    def test_fast(self):
        self.assertEqual(self.verify()["calls"], 1)

    def test_unrelated_source(self):
        with self.assertRaisesRegex(ValueError, "source"):
            check(b"other", self.result, ["footer"])

    def test_truncated(self):
        self.result["data"][0]["status"] = "truncated"
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.verify()

    def test_missing_row(self):
        with self.assertRaisesRegex(ValueError, "table"):
            check(b"image", self.result, ["footer"], 2, 1)

    def test_shifted_columns(self):
        header = "<th>Heading</th>" * 10
        for width in (7, 9, 10):
            row = "<td></td>" * (width - 1) + "<td>Monday</td>"
            self.result["data"][0]["text"] = (
                f"<table><thead><tr>{header}</tr></thead><tbody><tr>{row}</tr></tbody></table> footer"
            )
            if width == 10:
                check(b"image", self.result, ["footer"], 2, 10)
            else:
                with self.assertRaisesRegex(ValueError, "width"):
                    check(b"image", self.result, ["footer"], 2, 10)

    def test_duplicate_binding(self):
        models = self.result["document"]["models"]
        models[-1]["identity"] = models[1]["identity"]
        with self.assertRaisesRegex(ValueError, "identity"):
            self.verify()

    def test_replacement(self):
        self.result["data"][0]["model"] = ALIAS + "accurate"
        self.result["events"].pop()
        self.result["events"][1]["action"] = "accurate"
        with self.assertRaisesRegex(ValueError, "replacement"):
            self.verify()
        self.result["events"].append(
            {"phase": "verification", "model": ALIAS + "accurate"}
        )
        self.result["usage"]["physical_model_calls"] = 3
        with self.assertRaisesRegex(ValueError, "replacement"):
            self.verify()
        self.result["events"].append({"phase": "accepted"})
        self.assertEqual(self.verify()["producer"], ALIAS + "accurate")

    def test_audit_old_batch(self):
        good = self.result["data"][0]
        rows = [
            good,
            dict(good, text="  "),
            dict(
                good,
                text="<table><tr><th>A</th><th>B</th></tr><tr><td>B</td></tr></table>",
            ),
            dict(good, findings=["unresolved_table_markup"]),
        ]
        findings = list(audit({"data": rows}))
        self.assertEqual([v["position"] for v in findings], [1, 2, 3])
        for finding in findings:
            self.assertEqual(set(finding), {"position", "reason"})

    def test_markdown_screen(self):
        header = "|A|B|\n|---|---|\n"
        good = self.result["data"][0]
        rows = [
            dict(good, text=header + row)
            for row in ("Monday", "|a|b|c|", "||Monday|", r"|A\|B|Monday|")
        ]
        rows.append(dict(good, text="~~~\n" + header + "Monday\n~~~"))
        self.assertEqual([f["position"] for f in audit({"data": rows})], [0, 1])

    def test_verification_comparison(self):
        def reply(text):
            return {"data": [{"text": text, "status": "complete"}]}

        source = reply("# Receipt\n<table><tr><td>Total</td><td>42</td></tr></table>")
        self.assertEqual(compare(source, source), "exact_text")
        self.assertEqual(
            compare(source, reply("Receipt Total 42")), "same_words_different_cells"
        )
        self.assertEqual(compare(source, reply("Receipt Total 24")), "different_text")
        self.assertEqual(
            compare(
                source,
                reply("Receipt\n<table><tr><td>Total 42</td><td></td></tr></table>"),
            ),
            "same_words_different_cells",
        )
        self.assertEqual(
            compare(reply("# Title\n42"), reply("Title 42")), "same_words_and_cells"
        )
        md = "A|B\n---|---\n||42|"
        self.assertEqual(
            compare(reply(md), reply(md.replace("||42|", "|42||"))),
            "same_words_different_cells",
        )
        self.assertEqual(
            compare(reply(md), reply(md + "\n\nTotal 41")), "different_text"
        )
        footer = reply(md + "\n# Footer")
        self.assertEqual(compare(footer, footer), "exact_text")
        self.assertEqual(
            compare(footer, reply(md + "\n\nFooter")), "same_words_and_cells"
        )
        self.assertEqual(compare(source, reply("")), "needs_review")
        self.assertEqual(compare(reply("<REDACTED> 42"), reply("42")), "different_text")

    def test_incomplete_evidence(self):
        item = self.result["data"][0]
        item["text"] = "<table><tr><td>1<td>2</tr><tr><td>3</tr></table> footer"
        with self.assertRaises(ValueError):
            check(b"image", self.result, ["footer"])
        self.assertEqual(compare(self.result, self.result), "needs_review")
        rows = [
            None,
            {},
            dict(item, text=None),
            dict(item, text="\ufeff\u200b"),
            dict(item, text="valid"),
        ]
        self.assertEqual([f["position"] for f in audit({"data": rows})], [0, 1, 2, 3])

    def test_different_sources(self):
        other = dict(
            self.result,
            document=dict(self.result["document"], sources=[{"sha256": "f" * 64}]),
        )
        self.assertEqual(compare(self.result, other), "needs_review")

    def test_rejected_attempt(self):
        self.result["data"][0]["model"] = ALIAS + "accurate"
        self.result["usage"]["physical_model_calls"] = 3
        self.result["events"][1:2] = [
            {"phase": "decision", "action": "accurate"},
            {"phase": "verification", "model": ALIAS + "accurate"},
            {"phase": "unresolved", "model": ALIAS + "accurate"},
        ]
        with self.assertRaisesRegex(ValueError, "replacement"):
            self.verify()


class ContentQualification(unittest.TestCase):
    def test_photo_label_redactions_and_blank_grid_footer(self):
        from check_ocr_pilot import score_content

        image = b"synthetic"
        digest = hashlib.sha256(image).hexdigest()
        doc = {"status": "complete", "sources": [{"sha256": digest}]}
        for expected, actual in [
            ("Court document AB123456", "AB123456"),
            ("Evidence tape AB123456", "AB123456"),
            ("S/N A100", "S/N A1000"),
            ("Faint label S/N A100", "S/N A100"),
            ("[REDACTED] [REDACTED]", "[REDACTED]"),
            ("Visible", "| Visible |"),
            ("AB123456", "AB123456"),
        ]:
            response = {
                "document": doc,
                "data": [{"status": "complete", "text": actual}],
            }
            ref = {
                "image_sha256": digest,
                "transcript": expected,
                "reviewer": "fixture",
                "source_generation": "1",
                "identifiers": ["A100"] if "S/N" in expected else [],
            }
            score = score_content(image, response, ref)
            self.assertEqual(score["exact"], expected == actual)
            if actual.endswith("A1000"):
                self.assertEqual(score["identifier_matches"], 0)
            if actual == "[REDACTED]":
                self.assertEqual(score["missing_redactions"], 1)
        ref["barcodes"] = ["AB999999"]
        self.assertEqual(
            score_content(image, response, ref)["identifier_disagreement"], 1
        )
        with self.assertRaises(ValueError):
            score_content(b"other", response, ref)
