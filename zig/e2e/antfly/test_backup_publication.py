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

"""Interrupt real conditional S3 writes at the public backup boundary."""

import http.client
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest
from test_backup_restore import (
    BACKUP_CONNECTION,
    _remote_backup_location,
    _wait_until_table_absent,
)


@pytest.fixture
def lost_publication_reply(monkeypatch, request):
    target = request.param
    location = _remote_backup_location("s3")
    endpoint = urlsplit(os.environ.get("AWS_ENDPOINT_URL", ""))
    if endpoint.scheme != "http" or endpoint.hostname not in ("127.0.0.1", "localhost"):
        pytest.skip("requires a loopback HTTP S3 test endpoint")
    lost = threading.Event()
    recovered = threading.Event()
    decision = []
    observed = []

    class Proxy(BaseHTTPRequestHandler):
        def forward(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if (
                target == "decision_unavailable"
                and self.command == "PUT"
                and self.path.endswith("/.antfly-cluster-reservation")
                and body.startswith(b"!publish-v1:")
                and not recovered.is_set()
            ):
                assert self.headers.get("If-Match")
                lost.set()
                self.send_error(503)
                return
            if (
                target == "unavailable"
                and self.command == "PUT"
                and self.path.endswith("/interrupted-cluster-metadata.json")
                and not recovered.is_set()
            ):
                assert self.headers.get("If-None-Match") == "*"
                lost.set()
                self.send_error(503)
                return
            upstream = http.client.HTTPConnection(
                endpoint.hostname, endpoint.port, timeout=30
            )
            try:
                # Keep Host and all signed headers verbatim for SigV4.
                upstream.request(self.command, self.path, body, dict(self.headers))
                response = upstream.getresponse()
                payload = response.read()
                if self.command == "PUT" and 200 <= response.status < 300:
                    if (
                        self.path.endswith("/.antfly-cluster-reservation")
                        and body.startswith(b"!publish-v1:")
                        and not decision
                    ):
                        decision.append(
                            (self.headers.get("If-Match"), body.split(b"\n", 2)[2])
                        )
                        if target == "decision":
                            lost.set()
                            self.close_connection = True
                            return
                    if self.path.endswith("/interrupted-cluster-metadata.json"):
                        observed.append((self.headers.get("If-None-Match"), body))
                        if target == "aggregate" and not lost.is_set():
                            lost.set()
                            self.close_connection = True
                            return
                self.send_response_only(response.status)
                for key, value in response.getheaders():
                    if key.lower() not in ("connection", "transfer-encoding"):
                        self.send_header(key, value)
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(payload)
            finally:
                upstream.close()

        do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = forward

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as proxy:
        worker = threading.Thread(target=proxy.serve_forever, daemon=True)
        worker.start()
        monkeypatch.setenv("AWS_ENDPOINT_URL", f"http://127.0.0.1:{proxy.server_port}")
        try:
            yield location, lost, decision, observed, target, recovered
        finally:
            proxy.shutdown()
            worker.join()


@pytest.mark.objectstore_integration
@pytest.mark.parametrize(
    "lost_publication_reply",
    ["decision", "aggregate", "unavailable", "decision_unavailable"],
    indirect=True,
)
def test_s3_recover_publication_after_lost_reply(lost_publication_reply, backup_api):
    location, lost, decision, observed, target, recovered = lost_publication_reply
    table = f"lost_reply_{time.time_ns()}"
    backup_api.create_table(table, num_shards=1)
    backup_api.batch_write(
        table, inserts={"row": {"title": "original"}}, sync_level="full_text"
    )
    repository = {"location": location, "connection": f"{BACKUP_CONNECTION}-s3"}
    result = backup_api.s.post(
        f"{backup_api.url}/backup",
        json=dict(repository, backup_id="interrupted"),
        timeout=120,
    )
    assert lost.is_set(), (result.text, backup_api.debug_logs())
    authorized = target != "decision_unavailable"
    if authorized:
        assert decision[0][0]
    else:
        assert decision == []
    if target in ("unavailable", "decision_unavailable"):
        assert result.status_code >= 500, (result.text, backup_api.debug_logs())
        assert observed == []
        recovered.set()
    else:
        assert result.status_code == 200, (result.text, backup_api.debug_logs())
        assert result.json()["status"] == "completed"
    # A successor must finish an authorized decision byte-for-byte. If
    # authorization failed, only the successor's own backup may appear.
    backup_api.batch_write(
        table, inserts={"row": {"title": "later"}}, sync_level="full_text"
    )
    if not authorized:
        # A 503 cannot prove an in-flight conditional PUT will never arrive.
        # Respect the five-minute lease and two-minute clock skew allowance.
        # The successor must reclaim it without publishing the old bytes.
        deadline = time.monotonic() + 480
        blocked = False
        while True:
            successor = backup_api.s.post(
                f"{backup_api.url}/backup",
                json=dict(repository, backup_id="next"),
                timeout=120,
            )
            if successor.status_code != 409:
                break
            assert "repository is busy" in successor.text, successor.text
            assert time.monotonic() < deadline, backup_api.debug_logs()
            blocked = True
            time.sleep(10)
        assert blocked
        assert successor.status_code == 200, (successor.text, backup_api.debug_logs())
        assert successor.json()["status"] == "completed"
    else:
        assert (
            backup_api.cluster_backup(backup_id="next", **repository)["status"]
            == "completed"
        )
    assert observed == ([("*", decision[0][1])] if authorized else [])
    backup_api.delete_table(table)
    _wait_until_table_absent(backup_api, table, timeout_s=10, interval_s=0.5)
    restored = backup_api.cluster_restore(
        backup_id="interrupted" if authorized else "next",
        restore_mode="fail_if_exists",
        **repository,
    )
    assert restored["status"] == "completed"
    assert backup_api.lookup_key(table, "row")["title"] == (
        "original" if authorized else "later"
    )
