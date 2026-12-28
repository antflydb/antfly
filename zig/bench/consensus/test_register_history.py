# SPDX-License-Identifier: Apache-2.0
"""Exercise the real-time constraints used by the hosted register fixture."""

import json
import unittest

from hosted_catalog_recovery import (
    REQUEST_DISPATCH_UNAVAILABLE,
    check_register_history,
    definite_write_rejection,
    unknown_stateless_conflict,
)


def write(version, start, end):
    return dict(kind="write", version=version, start=start, end=end)


def read(version, start, end):
    return dict(kind="read", version=version, start=start, end=end)


class RegisterHistoryTest(unittest.TestCase):
    def test_overlapping_writes_can_linearize_out_of_label_order(self):
        history = [
            write(1, 0, 8),
            write(2, 1, 7),
            read(2, 2, 3),
            read(1, 4, 5),
        ]
        self.assertEqual(check_register_history(history), [2, 1])

    def test_reads_reject_a_cycle_between_overlapping_writes(self):
        history = [
            write(1, 0, 10),
            write(2, 0, 10),
            read(1, 1, 2),
            read(2, 3, 4),
            read(2, 5, 6),
            read(1, 7, 8),
        ]
        with self.assertRaisesRegex(AssertionError, "no legal register write order"):
            check_register_history(history)

    def test_read_cannot_finish_before_its_write_begins(self):
        with self.assertRaisesRegex(AssertionError, "read before its write"):
            check_register_history([read(1, 0, 1), write(1, 2, 3)])

    def test_read_cannot_return_a_value_no_writer_submitted(self):
        with self.assertRaises(AssertionError):
            check_register_history([write(1, 0, 1), read(2, 2, 3)])

    def test_unknown_stateless_conflicts_require_explicit_nonretryable_outcome(self):
        self.assertTrue(unknown_stateless_conflict(409, b"write outcome unknown"))
        problem = {"code": "transaction_outcome_unknown", "retryable": False}
        self.assertTrue(unknown_stateless_conflict(409, json.dumps(problem).encode()))
        self.assertFalse(unknown_stateless_conflict(503, b"write outcome unknown"))
        for body in (
            b"batch transaction conflicted",
            b'{"code":"transaction_outcome_unknown"}',
            b'{"code":"transaction_outcome_unknown","retryable":true}',
            b'{"details":{"code":"transaction_outcome_unknown"},"retryable":false}',
            json.dumps({**problem, "status": "committed"}).encode(),
        ):
            self.assertFalse(unknown_stateless_conflict(409, body), body)

    def test_no_retry_on_ambiguous_write_errors(self):
        for body in (
            b"write unavailable",
            b"write outcome unknown",
            b'{"retryable":true,"code":"constraint_activation_pending","transaction_id":"invalid"}',
            b'{"retryable":true,"code":"transaction_precommit_read_unavailable","status":"committed"}',
            b'{"retryable":true,"code":"transaction_precommit_aborted"}',
            b'{"retryable":true,"code":"transaction_outcome_unknown"}',
            b"null",
        ):
            self.assertIsNone(definite_write_rejection(503, body))
        self.assertIsNone(definite_write_rejection(504, REQUEST_DISPATCH_UNAVAILABLE))

    def test_storage_admission_rejections_are_status_scoped(self):
        for code in ("table_backpressured", "dense_repair_backpressure"):
            problem = {"code": code, "retryable": True}
            body = json.dumps(problem).encode()
            self.assertEqual(definite_write_rejection(429, body), "admission")
            self.assertIsNone(definite_write_rejection(503, body))
            problem["status"] = "committed_pending"
            self.assertIsNone(
                definite_write_rejection(429, json.dumps(problem).encode())
            )

    def test_explicit_nonadmission_and_abort_allow_retry(self):
        self.assertEqual(
            definite_write_rejection(429, b"write capacity exhausted"), "admission"
        )
        self.assertEqual(
            definite_write_rejection(503, REQUEST_DISPATCH_UNAVAILABLE), "dispatch"
        )
        for code in (
            "constraint_activation_pending",
            "transaction_precommit_read_unavailable",
            "transaction_precommit_aborted",
        ):
            data = {"code": code, "retryable": True}
            if code == "transaction_precommit_aborted":
                data["status"] = "aborted"
            self.assertEqual(
                definite_write_rejection(503, json.dumps(data).encode()), "precommit"
            )

    def test_rejected_write_cannot_appear_even_after_another_commit(self):
        history = [
            write(1, 0, 1),
            {**write(2, 2, 3), "outcome": "rejected"},
            write(3, 4, 5),
            read(3, 6, 7),
        ]
        self.assertEqual(check_register_history(history), [1, 3])
        with self.assertRaisesRegex(AssertionError, "read of rejected write"):
            check_register_history(history + [read(2, 8, 9)])

    def test_lost_reply_does_not_end_the_write(self):
        history = [
            write(1, 0, 1),
            {**write(2, 2, 3), "outcome": "unknown"},
            write(3, 4, 5),
            read(3, 6, 7),
            read(2, 8, 9),
        ]
        self.assertEqual(check_register_history(history), [1, 3, 2])

    def test_unobserved_write_with_a_lost_reply_can_be_omitted(self):
        history = [
            write(1, 0, 1),
            {**write(2, 2, 3), "outcome": "unknown"},
            read(1, 4, 5),
        ]
        self.assertEqual(check_register_history(history), [1])

    def test_lost_reply_does_not_let_a_read_precede_the_write_invocation(self):
        history = [
            read(1, 0, 1),
            {**write(1, 2, 3), "outcome": "unknown"},
        ]
        with self.assertRaisesRegex(AssertionError, "read before its write"):
            check_register_history(history)


if __name__ == "__main__":
    unittest.main()
