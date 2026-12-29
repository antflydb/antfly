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
import json
import os
import sys
import threading
import time
from builtins import ExceptionGroup
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest
import requests
import test_backup_restore as backups
from helpers import wait_until
from local_s3 import loopback_bucket
from test_backup_restore import (
    BACKUP_CONNECTION,
    _remote_backup_location,
    _wait_until_table_absent,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


@pytest.fixture
def publication_endpoint(tmp_path, monkeypatch):
    if os.environ.get("ANTFLY_E2E_LOOPBACK_S3") == "1":
        with loopback_bucket(tmp_path, monkeypatch) as endpoint:
            yield endpoint
        return
    yield os.environ.get("AWS_ENDPOINT_URL", "")


@contextmanager
def publication_proxy(handler):
    failures = []

    class Server(ThreadingHTTPServer):
        # Drain in-flight handlers before inspecting their assertions or
        # tearing down the upstream bucket.
        daemon_threads = False

        def handle_error(self, request, client_address):
            failures.append(sys.exception())

    with Server(("127.0.0.1", 0), handler) as proxy:
        worker = threading.Thread(target=proxy.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{proxy.server_port}"
        finally:
            proxy.shutdown()
            worker.join()
    if failures:
        raise ExceptionGroup("S3 publication proxy failed", failures)


def test_publication_proxy_propagates_handler_assertions():
    class Handler(BaseHTTPRequestHandler):
        def do_PUT(self):
            self.send_response_only(204)
            self.end_headers()
            assert self.headers.get("If-Match"), "missing decision precondition"

    # A successful client response must not hide an assertion on the worker.
    with pytest.raises(ExceptionGroup) as caught:
        with publication_proxy(Handler) as endpoint:
            with requests.Session() as session:
                session.trust_env = False
                response = session.put(endpoint, timeout=5)
    assert response.status_code == 204
    (failure,) = caught.value.exceptions
    assert isinstance(failure, AssertionError)
    assert "missing decision precondition" in str(failure)


@pytest.fixture
def lost_publication_reply(monkeypatch, request, publication_endpoint):
    target = request.param
    location = _remote_backup_location("s3")
    endpoint = urlsplit(publication_endpoint)
    if endpoint.scheme != "http" or endpoint.hostname not in ("127.0.0.1", "localhost"):
        pytest.skip("requires a loopback HTTP S3 test endpoint")
    lost = threading.Event()
    recovered = threading.Event()
    decision = []
    observed = []

    class Proxy(BaseHTTPRequestHandler):
        timeout = 30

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

    with publication_proxy(Proxy) as endpoint_url:
        monkeypatch.setenv("AWS_ENDPOINT_URL", endpoint_url)
        yield location, lost, decision, observed, target, recovered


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


@pytest.mark.objectstore_integration
@backups.both_replication_backends
@pytest.mark.parametrize("backup_format", ["native", "portable"])
@pytest.mark.parametrize(
    "lost_publication_reply",
    ["decision", "aggregate", "unavailable", "decision_unavailable"],
    indirect=True,
)
def test_distributed_s3_publication_after_cold_catalog(
    lost_publication_reply, three_by_three_backup_cluster, backup_format
):
    location, lost, decision, observed, target, recovered = lost_publication_reply
    cluster = three_by_three_backup_cluster
    table = "publication_source"
    repository = {"location": location, "connection": f"{BACKUP_CONNECTION}-s3"}
    with requests.Session() as session:
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {"row": {"title": "original"}}
        )

        def submit(url, backup_id):
            return session.post(
                f"{url}/backup",
                json=dict(
                    repository,
                    backup_id=backup_id,
                    table_names=[table],
                    format=backup_format,
                ),
                timeout=120,
            )

        result = submit(cluster.backup_url(timeout_s=30), "interrupted")
        assert lost.is_set(), (result.text, cluster.debug_logs())
        authorized = target != "decision_unavailable"
        if authorized:
            assert decision and decision[0][0]
        else:
            assert decision == []
        if target in ("unavailable", "decision_unavailable"):
            assert result.status_code >= 500, result.text
            assert observed == []
        else:
            assert backups._check_response(result)["status"] == "completed"

        # Lose all in-memory catalog state before the new gateway tries to
        # finish the interrupted publication or reclaim its reservation.
        cluster.restart_cold_majority(metadata=True)
        recovered.set()
        gateway = cluster.data_api_urls[1]
        # A failed conditional decision may still be in flight. Use the
        # real lease and skew grace period, including after a catalog crash.
        # Only an explicit pre-execution refusal permits resubmission.
        deadline = time.monotonic() + (10 if authorized else 480)
        blocked = False
        while True:
            successor = submit(gateway, "next")
            if (
                successor.status_code != 409
                or successor.text != "backup repository is busy; retry later"
            ):
                break
            blocked = True
            cluster.assert_processes_alive(offline_metadata=0)
            assert time.monotonic() < deadline, cluster.debug_logs()
            time.sleep(0.25 if authorized else 10)
        assert backups._check_response(successor)["status"] == "completed"
        if authorized:
            assert observed == [("*", decision[0][1])]
        else:
            assert blocked and not observed
            assert decision and decision[0][0]
            assert json.loads(decision[0][1])["backup_id"] == "next"
        listing = session.get(f"{gateway}/backups", params=repository, timeout=30)
        entries = backups._check_response(listing)["backups"]
        expected = ["interrupted", "next"] if authorized else ["next"]
        assert sorted(entry["backup_id"] for entry in entries) == expected
        assert all(entry["tables"] == [table] for entry in entries)
