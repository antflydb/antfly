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

from batch_control import AUDIT_SECONDS, audit_due, tick


class BatchTests(unittest.TestCase):
    def test_poll(self):
        item = {
            "readiness": {"queryable": True, "state": "partial"},
            "published_revision": 1,
            "target_revision": 2,
            "repair_issue_count": 0,
            "milestones": {"complete": {"reached": False}},
            "doc_count": 498,
        }
        calls = []

        def due(elapsed=300):
            def status(name):
                calls.append(name)
                return item

            return audit_due(elapsed=elapsed, expected_pages=500, status=status)

        self.assertTrue(due(AUDIT_SECONDS))
        self.assertTrue(due(-1))
        self.assertFalse(calls)
        self.assertFalse(due())
        self.assertEqual(calls, ["document_units_text", "document_text"])
        item["target_revision"] = 1
        item["milestones"]["complete"]["reached"] = True
        self.assertFalse(due())
        item["doc_count"] = 500
        self.assertTrue(due())
        item["milestones"]["complete"]["reached"] = False
        self.assertFalse(due())
        item["doc_count"] = 498
        item["repair_issue_count"] = 1
        item["readiness"]["pending_reasons"] = ["repair"]
        self.assertTrue(due())
        item["readiness"]["pending_reasons"] = ["scanning"]
        self.assertFalse(due())
        item["readiness"]["queryable"] = False
        with self.assertRaises(RuntimeError):
            due()

    def test_handoff(self):
        issued = []

        def step(stages, audit=lambda _: True, pause=lambda: False):
            items = iter(enumerate(stages))

            def prepare():
                item = next(items, None)
                return (item[1], item[0]) if item else None

            return tick(
                paused=pause,
                prepare=prepare,
                audit=audit,
                submit=lambda i: issued.append(i) or True,
            )

        self.assertEqual(step([]), "queue drained")
        self.assertEqual(step(["submitted"]), "batch audited")
        self.assertEqual(
            step(["submitted", "sealed"], lambda _: False),
            "waiting for source receipts",
        )
        held = []
        self.assertEqual(
            step(
                ["submitted", "sealed"],
                lambda _: held.append(True) or True,
                lambda: bool(held),
            ),
            "held",
        )
        for stage in ("submitted", "intent", "unknown"):
            with self.assertRaises(RuntimeError):
                step(["submitted", stage])
        for ambiguous in (None, 1, "waiting"):
            with self.assertRaisesRegex(RuntimeError, "explicit audit"):
                step(["submitted", "sealed"], lambda _, value=ambiguous: value)
        self.assertFalse(issued)
        self.assertEqual(step(["submitted", "sealed", "sealed"]), "batch submitted")
        self.assertEqual(issued, [1])

    def test_intent_only_reconciles_without_submission(self):
        def resume(reconcile=None):
            return tick(
                paused=lambda: False,
                prepare=lambda: ("intent", 1),
                audit=self.fail,
                submit=self.fail,
                reconcile=reconcile,
            )

        for reconcile in (None, lambda _: False, lambda _: "unknown"):
            with self.assertRaisesRegex(RuntimeError, "inspect interrupted"):
                resume(reconcile)
        seen = []
        self.assertEqual(resume(lambda i: seen.append(i) or True), "batch reconciled")
        self.assertEqual(seen, [1])

    def test_ambiguous_submission_has_no_retry(self):
        seen = []

        def submit(i):
            seen.append(i)

        with self.assertRaisesRegex(RuntimeError, "inspect ambiguous"):
            tick(
                paused=lambda: False,
                prepare=lambda: ("sealed", 1),
                audit=self.fail,
                submit=submit,
            )
        self.assertEqual(seen, [1])
