# SPDX-License-Identifier: Apache-2.0
"""Exercise the retry rules of the paired worker takeover workload."""

import json
import unittest
from unittest.mock import patch

import hosted_worker_failover as worker
from hosted_catalog_recovery import REQUEST_DISPATCH_UNAVAILABLE

COMMITTED = (201, b'{"status":"committed","inserted":1}')


class WorkerWriteTest(unittest.TestCase):
    def run_writes(self, outcomes):
        with (
            patch.object(worker, "json_request", side_effect=outcomes) as send,
            patch.object(worker.time, "sleep"),
        ):
            result = worker.write_during_failover(
                "http://voter/batch", 101, 1, worker.time.monotonic() + 10
            )
        return result, [call.args[2]["inserts"] for call in send.call_args_list]

    def test_definite_rejection_repeats_the_insert(self):
        (acks, pending, unavailable), requests = self.run_writes(
            [(503, REQUEST_DISPATCH_UNAVAILABLE), COMMITTED]
        )
        self.assertEqual(unavailable, 1)
        self.assertEqual(pending, [])
        self.assertEqual([key for key, _ in acks], ["worker-load-101-0"])
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0], requests[1])

    def test_lost_response_is_neither_acknowledged_nor_replayed(self):
        for outcome in (
            (409, b"write outcome unknown"),
            (503, b"unavailable"),
            (504, REQUEST_DISPATCH_UNAVAILABLE),
            TimeoutError(),
        ):
            with self.subTest(outcome=outcome):
                (acks, pending, _), requests = self.run_writes([outcome, COMMITTED])
                self.assertEqual(pending, ["worker-load-101-0"])
                self.assertEqual([key for key, _ in acks], ["worker-load-101-1"])
                self.assertEqual(
                    requests,
                    [
                        {"worker-load-101-0": {"count": 0}},
                        {"worker-load-101-1": {"count": 1}},
                    ],
                )

    def test_unrelated_conflict_or_uncommitted_reply_fails_the_run(self):
        for reply in ((409, b"conflict"), (201, b'{"status":"pending"}')):
            with self.subTest(reply=reply), self.assertRaises(AssertionError):
                self.run_writes([reply, COMMITTED])


class WorkerVisibilityTest(unittest.TestCase):
    def setUp(self):
        with patch.object(worker, "ThreadingHTTPServer"):
            self.probe = worker.EmbeddingProbe()

    def result(self, found):
        hits = [{"_id": self.probe.document}] if found else []
        return 200, json.dumps({"responses": [{"status": 200, "hits": {"hits": hits}}]})

    def test_stale_vector_cannot_be_hidden_by_a_later_empty_result(self):
        with (
            patch.object(
                worker,
                "json_request",
                side_effect=[self.result(True), self.result(False)],
            ) as send,
            patch.object(worker.time, "sleep"),
        ):
            with self.assertRaisesRegex(AssertionError, "stale vector"):
                self.probe.wait_for_vector("fixture", self.probe.stale_vector, False)
            self.assertEqual(send.call_count, 1)

    def test_failed_query_cannot_prove_absence(self):
        for failure in (
            (422, b"unsupported query"),
            (200, b'{"responses":[{"status":422}]}'),
            (200, b'{"responses":[{"status":200}]}'),
        ):
            with (
                self.subTest(failure=failure),
                patch.object(
                    worker, "json_request", side_effect=[failure, self.result(False)]
                ) as send,
                patch.object(worker.time, "sleep"),
            ):
                with self.assertRaises(AssertionError):
                    self.probe.wait_for_vector(
                        "fixture", self.probe.stale_vector, False
                    )
                self.assertEqual(send.call_count, 1)

    def test_observe_replacement_through_unavailability_and_index_lag(self):
        with (
            patch.object(
                worker,
                "json_request",
                side_effect=[
                    (503, b"unavailable"),
                    self.result(False),
                    self.result(True),
                    self.result(False),
                ],
            ) as send,
            patch.object(worker.time, "sleep"),
        ):
            self.probe.wait_for_vector("fixture", self.probe.replacement_vector, True)
            self.probe.wait_for_vector("fixture", self.probe.stale_vector, False)
            self.assertEqual(send.call_count, 4)
            for call in send.call_args_list:
                self.assertEqual(call.args[2]["distance_under"], 0.1)
