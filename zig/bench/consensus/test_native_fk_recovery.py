# SPDX-License-Identifier: Apache-2.0
"""The recovery proxy must leave admission and replay decisions to the voter."""

import http.client
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.parse import urlsplit

from hosted_catalog_recovery import NativeFkRecoveryFaults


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
