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
import tempfile
import unittest
from pathlib import Path

from scripts import eval_reason


class EvalReasonTest(unittest.TestCase):
    def test_f1_normalizes_and_handles_abstention(self):
        self.assertEqual(eval_reason.f1("The Dana Li.", "dana li"), 1.0)
        self.assertEqual(eval_reason.f1("Sam Roe", "Dana Li"), 0.0)
        self.assertAlmostEqual(eval_reason.f1("Dana Li leads it", "Dana Li"), 2 / 3)
        self.assertEqual(eval_reason.best_f1("Li", ["Dana Li", "Li"]), 1.0)
        for answer in (None, "", "  ", "Unknown.", "unknown"):
            self.assertTrue(eval_reason.abstained(answer))
            self.assertEqual(eval_reason.best_f1(answer, ["unknown"]), 0.0)

    def test_requests_differ_only_by_tool_policy(self):
        common = dict(
            tables=["docs", "entities"], graph="kb", generator={"m": 1}, max_iterations=4
        )
        retrieval = eval_reason.build_request("retrieval", "q", **common)
        self.assertNotIn("tools", retrieval)
        self.assertEqual(retrieval["queries"], [{"table": "docs"}, {"table": "entities"}])

        catalog = eval_reason.build_request("reason_catalog", "q", **common)
        self.assertEqual(catalog["queries"], [])
        self.assertEqual(catalog["tools"]["enabled_tools"], ["reason"])
        self.assertEqual(
            catalog["tools"]["reason_config"], {"graph": "kb", "grounding": "catalog"}
        )

        search = eval_reason.build_request("reason_search", "q", **common)
        self.assertEqual(search["queries"], retrieval["queries"])
        self.assertIn("semantic_search", search["tools"]["enabled_tools"])
        self.assertEqual(search["tools"]["reason_config"]["grounding"], "search")

        for request in (retrieval, catalog, search):
            self.assertEqual(request["agent_knowledge"], eval_reason.ANSWER_STYLE)
            self.assertIs(request["stream"], False)
        with self.assertRaises(ValueError):
            eval_reason.build_request("retrieval", "q", **dict(common, tables=[]))
        with self.assertRaises(ValueError):
            eval_reason.build_request("other", "q", **common)
        # The catalog arm needs no table scope.
        eval_reason.build_request("reason_catalog", "q", **dict(common, tables=[]))

        # The rules arm is the catalog arm with rule text attached.
        rules = eval_reason.build_request("reason_rules", "q", **common, rules="a(X) :- b(X).")
        self.assertEqual(rules["queries"], [])
        self.assertEqual(
            rules["tools"]["reason_config"],
            {"graph": "kb", "grounding": "catalog", "rules": "a(X) :- b(X)."},
        )
        with self.assertRaises(ValueError):
            eval_reason.build_request("reason_rules", "q", **common)

    def test_summary_splits_bound_from_unbound(self):
        row = {"id": "q", "answers": ["Dana Li"]}
        records = [
            eval_reason.score(
                row,
                {
                    "generation": "Dana Li",
                    "proof": {
                        "status": "proven",
                        "query": "MATCH ...",
                        "answer_in_bindings": True,
                    },
                    "usage": {"llm_calls": 3},
                    "tool_calls_made": 2,
                },
                1.0,
                None,
            ),
            eval_reason.score(
                row, {"generation": "Sam Roe", "proof": {"status": "not_proven"}}, 3.0, None
            ),
            eval_reason.score(
                row, {"generation": "unknown", "proof": {"status": "incomplete"}}, 2.0, None
            ),
            eval_reason.score(row, None, 0.5, "HTTP 500: boom"),
        ]
        summary = eval_reason.summarize(records)
        self.assertEqual(summary["questions"], 4)
        self.assertEqual(summary["errors"], 1)
        self.assertEqual(summary["f1"], 0.25)
        self.assertEqual(summary["answered_share"], 0.5)
        self.assertEqual(summary["wrong_answer_rate"], 0.5)
        self.assertEqual(summary["bound_share"], 0.25)
        self.assertEqual(summary["f1_when_bound"], 1.0)
        self.assertEqual(summary["f1_when_not_bound"], 0.0)
        self.assertEqual(summary["incomplete_proofs"], 1)
        self.assertEqual(summary["proven_answer_not_in_rows"], 0)
        self.assertEqual(summary["f1_when_answer_in_rows"], 1.0)
        self.assertIsNone(summary["f1_when_answer_not_in_rows"])
        self.assertEqual(summary["mean_llm_calls"], 3)
        # An arm without the tool has no bound questions and no proof metrics.
        plain = eval_reason.summarize(
            [eval_reason.score(row, {"generation": "Dana Li"}, 1.0, None)]
        )
        self.assertEqual(plain["bound_share"], 0.0)
        self.assertIsNone(plain["f1_when_bound"])
        self.assertEqual(plain["f1"], 1.0)

    def test_question_files_are_validated(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "q.jsonl"
            path.write_text(
                json.dumps({"id": "a", "question": "Who?", "answers": ["x"]}) + "\n\n"
            )
            self.assertEqual(len(eval_reason.load_questions(path)), 1)
            for bad in (
                {"id": "a", "question": "Who?", "answers": []},
                {"id": "a", "question": " ", "answers": ["x"]},
                {"id": "", "question": "Who?", "answers": ["x"]},
                {"id": "a", "question": "Who?", "answers": ["the"]},
            ):
                path.write_text(json.dumps(bad) + "\n")
                with self.assertRaises(ValueError):
                    eval_reason.load_questions(path)
            row = {"id": "a", "question": "Who?", "answers": ["x"]}
            path.write_text(json.dumps(row) + "\n" + json.dumps(row) + "\n")
            with self.assertRaises(ValueError):
                eval_reason.load_questions(path)


if __name__ == "__main__":
    unittest.main()
