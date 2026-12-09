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

import threading
import time
import unittest
from types import SimpleNamespace
from concurrent.futures import Future
from unittest.mock import patch

from passage_write_stall import await_ack, probe_restart


class OutstandingWriteTest(unittest.TestCase):
    def test_reports_while_write_is_pending(self):
        future = Future()
        observations = []

        def observe():
            observations.append(future.done())
            future.set_result("ack")

        self.assertEqual(await_ack(future, observe, interval=0), "ack")
        self.assertEqual(observations, [False])

    def test_propagates_request_timeout(self):
        future = Future()
        future.set_exception(TimeoutError("client timeout"))
        with self.assertRaisesRegex(TimeoutError, "client timeout"):
            await_ack(future, self.fail, interval=0)


class RestartProbeTest(unittest.TestCase):
    def test_document_can_serve_while_catalog_and_dense_probe_are_pending(self):
        point_read = threading.Event()

        def request(path, body, timeout):
            if "/documents/" in path:
                point_read.set()
                return {"label": "known"}
            self.assertTrue(point_read.wait(timeout))
            return {"hits": {"hits": [1]}} if body else [{"name": "serve_vec"}]

        server = SimpleNamespace(
            started_at=time.monotonic(),
            args=SimpleNamespace(timeout=2),
            process=SimpleNamespace(poll=lambda: None),
            request=request,
        )
        receipts = {}
        probe_restart(server, "known", b"{}", receipts)
        self.assertEqual(set(receipts), {"catalog", "document", "dense"})
        for record in receipts.values():
            self.assertIsNotNone(record["first_success_ms"])
            self.assertEqual(record["errors"], {})

    def test_ready_response_arriving_after_deadline_is_not_counted(self):
        clock = threading.local()
        all_requests = threading.Barrier(3)

        def request(path, body, timeout):
            self.assertEqual(timeout, 2)
            all_requests.wait(timeout)
            clock.received = True
            if "/documents/" in path:
                return {"label": "known"}
            return {"hits": {"hits": [1]}} if body else [{"name": "serve_vec"}]

        server = SimpleNamespace(
            started_at=10,
            args=SimpleNamespace(timeout=2),
            process=SimpleNamespace(poll=lambda: None),
            request=request,
        )
        receipts = {}
        with patch(
            "passage_write_stall.time.monotonic",
            side_effect=lambda: 13 if getattr(clock, "received", False) else 10,
        ):
            with self.assertRaisesRegex(TimeoutError, "restart catalog probe failed"):
                probe_restart(server, "known", b"{}", receipts)
        for record in receipts.values():
            self.assertIsNone(record["first_success_ms"])
            self.assertEqual(
                record["errors"], {"response arrived after the restart deadline": 1}
            )
