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

import numpy as np

from passage_exact import audit, audit_replacement, build, recall_at_cutoffs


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

    def test_replacement_streams_chunk_ties_and_validates_scopes(self):
        rows = [dict(r, b=r["a"]) for r in self.rows]
        rows[2]["page"] = rows[1]["page"]
        queries = [dict(self.q[0], b=[1, 0])]
        judgments = {"q": {"eligible": ["0", "1", "3"]}}

        def hit(i, tenant="audit"):
            return {
                "_id": hashlib.sha256(
                    (tenant + "\0" + rows[i]["id"]).encode()
                ).hexdigest(),
                "_source": {"page": rows[i]["page"]},
            }

        def run(hits, count=10):
            return audit_replacement(
                iter(rows),
                queries,
                judgments,
                {"arm": [{"id": "q", "hits": hits}]},
                count,
                cutoffs=(1, 2),
                block=2,
            )["arm"]

        self.assertEqual(run([hit(0), hit(2)])["recall"], {"1": 1.0, "2": 1.0})
        self.assertEqual(run([hit(1), hit(2)])["recall"], {"1": 0.0, "2": 0.5})
        self.assertEqual(run([hit(3), hit(0)])["inversions"], 1)
        for other in (hit(0), hit(4), hit(1, "public"), hit(1, "missing")):
            with self.assertRaises(ValueError):
                run([hit(0), other])
        with self.assertRaises(ValueError):
            run([hit(0), hit(1)], 11)

        # A valid control must not vouch for another arm's stale page.
        wrong = hit(0)
        wrong["_source"]["page"] = rows[3]["page"]
        control = [{"id": "q", "hits": [hit(0), hit(1)]}]
        stale = [{"id": "q", "hits": [wrong, hit(1)]}]
        with self.assertRaisesRegex(ValueError, "mismatched page"):
            audit_replacement(
                iter(rows),
                queries,
                judgments,
                {"control": control, "stale": stale},
                10,
                cutoffs=(1, 2),
                block=2,
            )
        with self.assertRaisesRegex(ValueError, "mismatched page"):
            run([wrong, hit(1)])
        streamed = audit_replacement(
            iter(rows), queries, judgments, {"control": iter(control)}, 10, (1, 2)
        )
        self.assertEqual(streamed["control"], run([hit(0), hit(1)]))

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

    def test_cutoffs_share_a_tie_without_replacing_closer_pages(self):
        # Three pages tie for the last two places at k=3. The returned
        # pages miss the closest eligible page, so only two earn credit.
        distances = np.array([0.6, 0.2, 0.6, 0.0, 0.6])
        eligible = np.array([True, True, True, False, True])
        ranked = distances[[0, 2, 4]]
        self.assertEqual(
            recall_at_cutoffs(distances, eligible, ranked, (3, 1, 2)),
            {3: 2 / 3, 1: 0, 2: 0.5},
        )

    def test_partition_preserves_reference_and_returned_order(self):
        distances = np.array([0.7, 0.5, 0.1, 0.2])
        eligible = np.ones(4, dtype=bool)
        ranked = distances[[1, 2, 3]]
        self.assertEqual(
            recall_at_cutoffs(distances, eligible, ranked, (1, 2, 3)),
            {1: 0, 2: 0.5, 3: 1},
        )
        np.testing.assert_array_equal(distances, [0.7, 0.5, 0.1, 0.2])
        np.testing.assert_array_equal(ranked, [0.5, 0.1, 0.2])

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


class FrozenBindingTests(unittest.TestCase):
    def test_scoped_approximate_control_is_independent_of_timed_server(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from unittest.mock import Mock

        from passage_exact import bind_frozen, capture_control, frozen_queries

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            ref, control = root / "reference.npz", root / "control.jsonl"
            vector = [1.0] + [0.0] * 767
            queries = [
                {
                    "id": str(i),
                    "phase": "after-schema-change",
                    "tenant": "audit" if i % 2 else "public",
                    "filter": {"field": "retention_years", "equals": 5},
                    "a": vector,
                }
                for i in range(408)
            ]
            (root / "queries.json").write_text(json.dumps(queries))
            (root / "manifest.json").write_text("{}")
            (root / "judgments.json").write_text("{}")
            questions, identity = frozen_queries(root, root / "judgments.json")
            rows = [
                {
                    "id": f"{i}#page=1",
                    "page": f"{i}#page=1",
                    "a": [1.0, i / 100] + [0.0] * 766,
                    "views": {"audit": {"retention_years": 5}},
                }
                for i in range(101)
            ]
            judgments = {
                q["id"]: {"eligible": list(map(str, range(101)))} for q in questions
            }
            np.savez_compressed(
                ref, identity=identity, **build(rows, questions, judgments, 101)
            )

            # A legitimate approximate result misses the nearest page.
            def hits(tenant):
                return [
                    {
                        "_id": hashlib.sha256(
                            (tenant + "\0" + row["page"]).encode()
                        ).hexdigest(),
                        "_source": {"tenant": tenant, "page": row["page"]},
                    }
                    for row in rows[1:]
                ]

            ordered = {tenant: hits(tenant) for tenant in ("audit", "public")}

            def serve(tenant, payload):
                return 200, {
                    "responses": [{"status": 200, "hits": {"hits": ordered[tenant]}}]
                }

            with self.assertRaisesRegex(ValueError, "failed control"):
                capture_control(
                    root, root, ref, control, "active", lambda *_: (503, {})
                )
            self.assertFalse(control.exists())
            baseline = capture_control(root, root, ref, control, "active", serve)
            self.assertEqual(control.stat().st_mode & 0o077, 0)
            post = Mock()
            with self.assertRaisesRegex(ValueError, "changed serving"):
                bind_frozen(root, root, ref, control, "other", post)
            reads, scores = bind_frozen(root, root, ref, control, "active", post)
            post.assert_not_called()
            self.assertEqual(scores, baseline)
            self.assertAlmostEqual(scores["recall"]["100"], 0.99)
            self.assertAlmostEqual(scores["recall"]["10"], 0.9)

            post.side_effect = serve
            for slot, tenant in ((0, "public"), (1, "audit"), (408, "public")):
                self.assertTrue(reads.read(slot)["match"])
                selected, payload = post.call_args.args
                self.assertEqual(selected, tenant)
                body = json.loads(payload)
                self.assertEqual(body["embeddings"]["vec"], vector)
                self.assertNotIn("search_effort", body)
                terms = body["filter_query"]["conjuncts"]
                self.assertEqual(terms[0], {"term": {"tenant": tenant}})
                if tenant == "audit":
                    interval = terms[1]["numeric_range"]
                    self.assertEqual(interval["min"], interval["max"])
                    self.assertEqual(interval["min"], 5)
                else:
                    self.assertEqual(len(terms), 1)
            with self.assertRaises(FileExistsError):
                capture_control(root, root, ref, control, "active", serve)
            ordered["audit"].reverse()
            self.assertEqual(reads.read(1)["failure"], "ranking")
            (root / "judgments.json").write_text('{"other": true}')
            with self.assertRaisesRegex(ValueError, "judgments"):
                bind_frozen(root, root, ref, control, "active", post)
            _, identity = frozen_queries(root, root / "judgments.json")
            with np.load(ref, allow_pickle=False) as old:
                changed = dict(old)
            changed["identity"] = identity
            np.savez_compressed(ref, **changed)
            with self.assertRaisesRegex(ValueError, "different reference"):
                bind_frozen(root, root, ref, control, "active", post)
