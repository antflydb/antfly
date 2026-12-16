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

from passage_exact import audit, build


class ExactTests(unittest.TestCase):
    def setUp(self):
        self.rows = []
        for i, v in enumerate([[1, 0], [0, 1], [0, 1], [-1, 0], [1, 0]]):
            page = f"{i}#page=1"
            self.rows.append(
                {
                    "id": page,
                    "page": page,
                    "a": v,
                    "views": {"audit": {"review_band": int(i < 4)}},
                }
            )
        self.q = [
            {
                "id": "q",
                "tenant": "audit",
                "filter": {"field": "review_band", "equals": 1},
                "a": [1, 0],
            }
        ]
        self.j = {"q": {"eligible": ["0", "1", "2", "3"]}}
        self.ref = build(self.rows, self.q, self.j, 5, dimension=2, block=2)

    def score(self, *ids):
        hits = []
        for i in ids:
            page = self.rows[i]["page"]
            key = hashlib.sha256(("audit\0" + page).encode()).hexdigest()
            hits.append({"_id": key, "_source": {"page": page, "tenant": "audit"}})
        return audit(self.ref, self.q, [{"id": "q", "hits": hits}], (1, 2))

    def test_ties(self):
        self.assertEqual(self.score(0, 2)["recall"]["2"], 1)
        self.assertEqual(self.score(1, 2)["recall"]["2"], 0.5)
        self.assertEqual(self.score(1, 0)["inverted_lists"], 1)
        self.assertEqual(self.score(3, 0)["recall"]["1"], 0)

    def test_scope(self):
        for ids in ((0, 4), (1, 1)):
            with self.assertRaises(ValueError):
                self.score(*ids)
        self.q[0]["filter"]["equals"] = 0
        with self.assertRaisesRegex(ValueError, "frozen"):
            self.score(0, 1)

    def test_judgment(self):
        self.j["q"]["eligible"].append("4")
        with self.assertRaisesRegex(ValueError, "judgments"):
            build(self.rows, self.q, self.j, 5, dimension=2)

    def test_wrong_projection_or_tenant(self):
        hit = {"_id": hashlib.sha256(b"audit\x000#page=1").hexdigest()}
        for tenant, page in (("archive", "0#page=1"), ("audit", "1#page=1")):
            hit["_source"] = {"tenant": tenant, "page": page}
            with self.assertRaisesRegex(ValueError, "projection"):
                audit(self.ref, self.q, [{"id": "q", "hits": [hit]}], (1,))

    def test_bad_vector_and_duplicate_source(self):
        self.rows[-1] = self.rows[0]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            build(self.rows, self.q, self.j, 5, dimension=2)
        self.rows[0]["a"] = [0, 0]
        with self.assertRaisesRegex(ValueError, "cosine"):
            build(self.rows, self.q, self.j, 5, dimension=2)
