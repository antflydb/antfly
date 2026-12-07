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

"""Real HTTP cancellation against production inference routes and supervision.

Only model computation is synthetic, so these tests need no GPU or downloads.
Every wait is bounded; cleanup owns the complete fixture process group.
"""

import base64
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

FIXTURE = os.path.abspath(sys.argv.pop(1))


class CancellationE2E(unittest.TestCase):
    def start(self, mode, extra_env=None):
        temp = tempfile.TemporaryDirectory(prefix="inference-cancellation-")
        self.addCleanup(temp.cleanup)
        model = Path(temp.name).resolve() / "fixture-model"
        model.mkdir()
        (model / "config.json").write_text(
            json.dumps(
                {
                    "model_type": "bert",
                    "hidden_size": 4,
                    "num_hidden_layers": 1,
                    "num_attention_heads": 1,
                    "intermediate_size": 8,
                    "vocab_size": 2,
                    "max_position_embeddings": 16,
                }
            )
        )
        # A minimal safetensors artifact lets the normal compatibility
        # gate discover a native bundle. Computation uses the resident fixture.
        header = json.dumps(
            {"fixture": {"dtype": "F32", "shape": [1], "data_offsets": [0, 4]}}
        ).encode()
        header += b" " * (-len(header) % 8)
        (model / "model.safetensors").write_bytes(
            len(header).to_bytes(8, "little") + header + b"\0" * 4
        )
        if mode == "bounded_rerank":
            (model / "model_manifest.json").write_text(
                json.dumps(
                    {
                        "type": "reranker",
                        "tasks": ["rerank"],
                        "inputs": ["text"],
                        "capabilities": ["cross_encoder"],
                    }
                )
            )
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            self.port = reservation.getsockname()[1]
        self.model = model.name
        env = {
            k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_INFERENCE_")
        }
        env.update(
            FIXTURE_MODEL_DIR=str(model), FIXTURE_PORT=str(self.port), FIXTURE_MODE=mode
        )
        env.update(extra_env or {})
        # addCleanup closes the log after terminating the process group.
        self.log = tempfile.TemporaryFile(mode="w+b")  # noqa: SIM115
        self.addCleanup(self.log.close)
        self.proc = subprocess.Popen(
            [FIXTURE, "run"],
            env=env,
            stdout=self.log,
            stderr=self.log,
            start_new_session=True,
        )
        self.addCleanup(self.stop)
        return self.wait_state(lambda state: True)

    def stop(self):
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self.proc.wait(timeout=5)

    def request(self, method, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=1)
        try:
            conn.request(
                method,
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json"},
            )
            response = conn.getresponse()
            return response.status, json.loads(response.read())
        finally:
            conn.close()

    def wait_state(self, predicate, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                break
            try:
                status, last = self.request("GET", "/_fixture/state")
                if status == 200 and predicate(last):
                    return last
            except (OSError, http.client.HTTPException, ValueError):
                pass
            time.sleep(0.025)
        self.fail(f"state condition timed out; last={last}; log={self.read_log()}")

    def read_log(self):
        # Do not move the file offset shared with the worker's stderr.
        size = os.fstat(self.log.fileno()).st_size
        return os.pread(self.log.fileno(), 12000, max(0, size - 12000)).decode(
            errors="replace"
        )

    def embed(self):
        status, result = self.request(
            "POST", "/ai/v1/embed", {"model": self.model, "input": ["ab"]}
        )
        self.assertEqual(status, 200, (result, self.read_log()))
        return result

    def rerank(self):
        status, result = self.request(
            "POST",
            "/ai/v1/rerank",
            {"model": self.model, "query": "ab", "documents": ["ab"]},
        )
        self.assertEqual(status, 200, (result, self.read_log()))
        return result

    def exercise(self, mode):
        initial = self.start(mode)
        expected = self.embed()
        baseline = self.wait_state(
            lambda s: s["requests"] == 0 and s["units"] == 0 and s["active"] == 0
        )
        self.assertEqual(baseline["entered"], 1)
        self.assertEqual(self.request("POST", "/_fixture/arm")[0], 200)
        client = socket.create_connection(("127.0.0.1", self.port), timeout=2)
        self.addCleanup(client.close)
        body = json.dumps({"model": self.model, "input": ["ab"]}).encode()
        client.sendall(
            b"POST /ai/v1/embed HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: "
            + str(len(body)).encode()
            + b"\r\n\r\n"
            + body
        )
        running = self.wait_state(lambda s: s["active"] == 1)
        self.assertEqual(running["pid"], initial["pid"])
        self.assertEqual(running["entered"], 2)
        self.assertEqual(running["requests"], 1)
        self.assertGreater(running["units"], 0)
        self.assertGreater(running["scratch"], baseline["scratch"])
        # Abort with RST, not FIN: an orderly TCP half-close is legal while
        # waiting for the response and intentionally does not cancel HTTP/1.
        # Never set a cancellation token or invoke the watchdog directly.
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        client.close()
        if mode == "hard":
            recovered = self.wait_state(lambda s: s["pid"] != initial["pid"])
            with self.assertRaises(ProcessLookupError):
                os.kill(initial["pid"], 0)
            # The watchdog exits with its reserved code without logging: a
            # wedged worker may hold stderr's lock. Check the supervisor's
            # exit report so an unrelated native crash cannot make this pass.
            log = self.read_log()
            self.assertIn(".exited = 86", log)
        else:
            recovered = self.wait_state(
                lambda s: (
                    s["cancelled"] == 1
                    and s["active"] == 0
                    and s["requests"] == 0
                    and s["units"] == 0
                )
            )
            self.assertEqual(recovered["pid"], initial["pid"])
        self.assertEqual(recovered["scratch"], baseline["scratch"])
        self.assertIsNone(self.proc.poll(), "supervisor must survive cancellation")
        self.assertEqual(self.embed(), expected)
        completed = self.wait_state(
            lambda s: (
                s["active"] == 0
                and s["requests"] == 0
                and s["units"] == 0
                and s["scratch"] == baseline["scratch"]
            )
        )
        self.assertEqual(completed["pid"], recovered["pid"])
        self.assertEqual(completed["entered"], 1 if mode == "hard" else 3)

    def test_disconnect_unwinds_cooperative_inference(self):
        self.exercise("cooperative")

    def test_disconnect_replaces_uninterruptible_worker(self):
        self.exercise("hard")

    def exercise_bounded_call(self, mode, path):
        initial = self.start(mode)
        if path == "/ai/v1/rerank":
            expected = self.rerank()
        elif path == "/ai/v1/embed":
            expected = self.embed()
        else:
            status, expected = self.request("POST", path, {})
            self.assertEqual(status, 200, (expected, self.read_log()))
        baseline = self.wait_state(
            lambda s: s["requests"] == 0 and s["units"] == 0 and s["active"] == 0
        )
        self.assertEqual(self.request("POST", "/_fixture/arm")[0], 200)

        client = socket.create_connection(("127.0.0.1", self.port), timeout=2)
        self.addCleanup(client.close)
        body = json.dumps(
            {"model": self.model, "query": "ab", "documents": ["ab"] * 30}
            if path == "/ai/v1/rerank"
            else (
                {"model": self.model, "input": ["ab"]} if path == "/ai/v1/embed" else {}
            )
        ).encode()
        client.sendall(
            f"POST {path} HTTP/1.1\r\nHost: localhost\r\n".encode()
            + b"Content-Type: application/json\r\n"
            b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
        )
        running = self.wait_state(lambda s: s["active"] == 1)
        self.assertEqual(running["pid"], initial["pid"])
        # A TCP reset proves the client abandoned the response. An orderly
        # HTTP/1 half-close can still leave the client reading it.
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        client.close()
        time.sleep(0.1)
        during = self.wait_state(lambda s: s["active"] == 1)
        self.assertEqual(during["pid"], initial["pid"])
        self.assertEqual(self.request("POST", "/_fixture/release")[0], 200)

        completed = self.wait_state(
            lambda s: (
                s["cancelled"] == 1
                and s["active"] == 0
                and s["requests"] == 0
                and s["units"] == 0
                and s["scratch"] == baseline["scratch"]
            )
        )
        self.assertEqual(completed["pid"], initial["pid"])
        if path == "/ai/v1/rerank":
            self.assertEqual(self.rerank(), expected)
        elif path == "/ai/v1/embed":
            self.assertEqual(self.embed(), expected)
        else:
            self.assertEqual(self.request("POST", path, {}), (200, expected))

    def test_hosted_ocr_terminal_page_cancels_blocked_sibling(self):
        files = Path(__file__).resolve().parent.parent
        corpus = files / "scripts/lightonocr3/corpus"
        paths = [
            files / "src/models/testdata/lightonocr3/invoice.png",
            corpus / "receipt.png",
            corpus / "shipping.png",
        ]
        uris = [
            "data:image/png;base64," + base64.b64encode(path.read_bytes()).decode()
            for path in paths
        ]
        blocked = threading.Event()
        release = threading.Event()
        unexpected = threading.Event()

        class Upstream(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(
                    self.rfile.read(int(self.headers["Content-Length"]))
                )
                uri = request["messages"][0]["content"][0]["image_url"]["url"]
                if uri == uris[1]:
                    blocked.set()
                    release.wait(15)
                    return
                if uri == uris[0] and blocked.wait(5):
                    self.send_error(503)
                    return
                unexpected.set()
                self.send_error(500)

            def log_message(self, *_args):
                pass

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(upstream.server_close)
        self.addCleanup(thread.join, 5)
        self.addCleanup(upstream.shutdown)
        self.addCleanup(release.set)
        self.start(
            "hosted_ocr",
            {"FIXTURE_OCR_ENDPOINT": f"http://127.0.0.1:{upstream.server_port}/v1"},
        )
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=8)
        self.addCleanup(connection.close)
        connection.request(
            "POST",
            "/ai/v1/read",
            json.dumps(
                {
                    "model": "readers/fixture",
                    "images": [{"url": uri} for uri in uris],
                }
            ),
            {"Content-Type": "application/json"},
        )
        response = connection.getresponse()
        result = json.loads(response.read())
        self.assertEqual(response.status, 502, (result, self.read_log()))
        self.assertEqual(result["error"], "READER_UPSTREAM_FAILED")
        self.assertTrue(blocked.is_set())
        self.assertFalse(release.is_set())
        self.assertFalse(unexpected.is_set())

    def test_rerank_disconnect_stops_at_batch_boundary_without_worker_restart(self):
        self.exercise_bounded_call("bounded_rerank", "/ai/v1/rerank")

    def test_linked_rerank_disconnect_stops_at_batch_boundary_without_worker_restart(
        self,
    ):
        self.exercise_bounded_call("bounded_rerank", "/_fixture/rerank_direct")

    def test_embedding_disconnect_finishes_native_call_without_worker_restart(self):
        self.exercise_bounded_call("bounded_embed", "/ai/v1/embed")


if __name__ == "__main__":
    unittest.main()
