# SPDX-License-Identifier: Apache-2.0
"""The recovery proxy must leave admission and replay decisions to the voter."""

import hashlib
import http.client
import struct
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.parse import urlsplit

from hosted_catalog_recovery import (
    NativeFkRecoveryFaults,
    reported_raft_partition_owner,
    statement_read_unavailable,
)


class PartitionOwnerTest(unittest.TestCase):
    def test_only_a_definite_read_refusal_permits_retry(self):
        refusal = {
            "code": "53300",
            "message": "A consistent SQL statement read is temporarily unavailable.",
            "retryable": True,
        }
        self.assertTrue(statement_read_unavailable(503, refusal))
        self.assertFalse(statement_read_unavailable(409, refusal))
        for override in (
            {"code": "40003"},
            {"message": "Unknown outcome"},
            {"retryable": False},
            {"transaction_id": "a" * 32},
        ):
            self.assertFalse(statement_read_unavailable(503, refusal | override))

    def setUp(self):
        self.voters = (102, 100, 101)
        roster = hashlib.sha256(
            b"antfly-raft-voter-set-v1\0" + struct.pack(">4Q", 3, 100, 101, 102)
        ).digest()
        self.stores = [
            {
                "node_id": node,
                "live": True,
                "group_statuses": [
                    {
                        "group_id": 42,
                        "local_voter": True,
                        "local_leader": node == 101,
                        "raft_term": 9,
                        "voter_count": 3,
                        "voter_set_known": True,
                        "voter_set_fingerprint": list(roster),
                        "joint_consensus": False,
                        "transition_pending": False,
                    }
                ],
            }
            for node in self.voters
        ]

    def owner(self):
        return reported_raft_partition_owner({"stores": self.stores}, 42, self.voters)

    def test_one_current_leader_with_a_majority_in_its_term(self):
        self.assertEqual(self.owner(), 101)
        self.stores[0]["group_statuses"][0]["raft_term"] = 8
        self.assertEqual(self.owner(), 101)
        self.stores[1]["group_statuses"][0]["raft_term"] = 8
        self.assertIsNone(self.owner())

    def test_waits_for_stable_reports_before_injecting_a_fault(self):
        follower = self.stores[0]["group_statuses"][0]
        for field, value in (
            ("local_leader", True),
            ("local_voter", False),
            ("group_id", 24),
            ("raft_term", 10),
            ("voter_count", 4),
            ("voter_set_known", False),
            ("voter_set_fingerprint", [0] * 32),
            ("joint_consensus", True),
            ("transition_pending", True),
        ):
            with self.subTest(field=field):
                previous = follower[field]
                follower[field] = value
                self.assertIsNone(self.owner())
                follower[field] = previous
        self.stores[0]["live"] = False
        self.assertIsNone(self.owner())


class NativeFkRecoveryTest(unittest.TestCase):
    def setUp(self):
        calls = self.calls = []

        class Voter(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                calls.append((self.client_address, body))
                if body == b"lost":
                    self.close_connection = True
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        voter = ThreadingHTTPServer(("127.0.0.1", 0), Voter)
        self.addCleanup(voter.server_close)
        thread = Thread(target=voter.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(voter.shutdown)
        self.faults = NativeFkRecoveryFaults()
        self.addCleanup(self.faults.close)
        proxy = self.faults.proxy(f"http://127.0.0.1:{voter.server_port}")
        self.client = http.client.HTTPConnection(urlsplit(proxy).netloc, timeout=5)
        self.addCleanup(self.client.close)

    def post(self, body):
        self.client.request("POST", "/catalog", body=body)
        with self.client.getresponse() as response:
            return response.status, response.read()

    def test_persistent_requests_do_not_replay_a_lost_publication(self):
        self.assertEqual(self.post(b"first"), (200, b"first"))
        self.assertEqual(self.post(b"second"), (200, b"second"))
        with self.assertRaises(http.client.RemoteDisconnected):
            self.post(b"lost")
        self.assertEqual([b for _, b in self.calls], [b"first", b"second", b"lost"])
        self.assertEqual(len({address for address, _ in self.calls}), 1)

    def test_each_reused_request_observes_the_current_fault(self):
        command = b'{"fk_initial_create_mutate":{"action":"publish_child"}}'
        self.assertEqual(self.post(b"prepare"), (200, b"prepare"))
        self.faults.pause_publish.set()
        self.assertEqual(self.post(command)[0], 503)
        self.assertEqual([b for _, b in self.calls], [b"prepare"])
        self.faults.pause_publish.clear()
        self.assertEqual(self.post(command), (200, command))
        self.assertEqual([b for _, b in self.calls], [b"prepare", command])
