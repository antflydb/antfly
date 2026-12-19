# SPDX-License-Identifier: Apache-2.0
"""Exercise the real-time constraints used by the hosted register fixture."""

import unittest

from hosted_catalog_recovery import check_register_history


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
