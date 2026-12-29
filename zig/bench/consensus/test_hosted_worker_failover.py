# SPDX-License-Identifier: Apache-2.0
"""Exercise the retry rules of the paired worker takeover workload."""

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
