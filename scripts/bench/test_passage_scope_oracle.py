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
import io
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from passage_scope_oracle import VECTOR, build, captured_plan


class ScopeOracleTest(unittest.TestCase):
    def test_implicit_public_row_is_ranked_without_a_view_override(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "rows.jsonl"
            vector = [1] + [0] * 767
            doc = hashlib.sha256(b"public\0page").hexdigest()
            source = {
                "page": "page",
                "a": vector,
                "views": {"archive": {"retention_years": 5}},
            }
            path.write_text(json.dumps(source) + "\n")
            queries = [{"a": vector, "tenant": "public", "filter": None}]
            plan = {"queries": [{"ordinal": 0, "vector": vector, "rows": [{"id": 1}]}]}
            expected = json.dumps([(doc, "page")], separators=(",", ":")).encode()
            self.assertEqual(
                build(plan, queries, {1: doc}, [path], None, k=1),
                {"0": hashlib.sha256(expected).hexdigest()},
            )

    def test_tie_order_source_scope_and_payload(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "rows.jsonl"
            v = [1] + [0] * 767
            pages = ["p1", "p2"]
            docs = {
                i: hashlib.sha256(("archive\0" + p).encode()).hexdigest()
                for i, p in enumerate(pages)
            }
            source = [
                {"page": p, "a": v, "views": {"archive": {"retention_years": 5}}}
                for p in pages
            ]
            path.write_text("".join(json.dumps(row) + "\n" for row in source))
            packed = io.BytesIO(VECTOR.pack(*v) * 2)
            plan = {
                "queries": [
                    {
                        "ordinal": 0,
                        "vector": v,
                        "rows": [
                            {"id": i, "packed_offset": i * VECTOR.size} for i in (1, 0)
                        ],
                    }
                ]
            }
            question = {
                "a": v,
                "tenant": "archive",
                "filter": {"field": "retention_years", "equals": 5},
            }
            expected = sorted((doc, pages[i]) for i, doc in docs.items())
            self.assertEqual(
                build(plan, [question], docs, [path], packed, k=2)["0"],
                hashlib.sha256(
                    json.dumps(expected, separators=(",", ":")).encode()
                ).hexdigest(),
            )
            receipt = Path(tmp) / "capture.log"
            manifest = [dict(ordinal=0, vector=v, candidates=2)]
            receipt.write_text(
                "passage_shortlist ordinal=0 ids=[1,0]\n1 passed; 0 skipped; 0 failed; 0 leaked.\n"
            )
            self.assertEqual(
                build(
                    captured_plan(manifest, receipt),
                    [question],
                    docs,
                    [path],
                    None,
                    k=2,
                ),
                build(plan, [question], docs, [path], packed, k=2),
            )
            receipt.write_text(receipt.read_text().replace("[1,0]", "[0,0]"))
            with self.assertRaisesRegex(ValueError, "incomplete shortlist"):
                captured_plan(manifest, receipt)
            with self.assertRaisesRegex(ValueError, "outside source scope"):
                build(plan, [dict(question, tenant="audit")], docs, [path], packed, k=2)
            with self.assertRaisesRegex(ValueError, "source vector mismatch"):
                build(
                    plan,
                    [question],
                    docs,
                    [path],
                    io.BytesIO(bytes(2 * VECTOR.size)),
                    k=2,
                )
