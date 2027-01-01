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

import gzip
import http.client
import json
import os
import subprocess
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
    with (
        pytest.raises(ExceptionGroup) as caught,
        publication_proxy(Handler) as endpoint,
        requests.Session() as session,
    ):
        session.trust_env = False
        response = session.put(endpoint, timeout=5)
    assert response.status_code == 204
    (failure,) = caught.value.exceptions
    assert isinstance(failure, AssertionError)
    assert "missing decision precondition" in str(failure)


# Retain the object metadata consumed by the S3 transport, including
# Content-Length on HEAD, server time for lease decisions and opaque ETags.
# http.client removes chunk framing but leaves compressed list bodies intact.
_PUBLICATION_HEADERS = {
    name.lower(): name
    for name in (
        "Content-Length",
        "Content-Encoding",
        "Content-Range",
        "Content-Type",
        "Date",
        "ETag",
        "Last-Modified",
        "x-amz-version-id",
        "x-amz-checksum-type",
        "x-amz-checksum-sha512",
        "x-amz-checksum-sha256",
        "x-amz-checksum-sha1",
        "x-amz-checksum-crc64nvme",
        "x-amz-checksum-crc32c",
        "x-amz-checksum-crc32",
        "x-amz-checksum-md5",
        "x-amz-checksum-xxhash128",
        "x-amz-checksum-xxhash64",
        "x-amz-checksum-xxhash3",
    )
}


def _publication_headers(headers):
    result = {}
    for key, raw in headers:
        name = _PUBLICATION_HEADERS.get(key.lower())
        if name is None:
            continue
        # Reject a folded field instead of changing a signing precondition.
        value = raw.replace("\r", "").replace("\n", "")
        if (
            name in result
            or value != raw
            or not value.isascii()
            or not value.isprintable()
        ):
            raise ValueError("invalid S3 publication response metadata")
        if name == "Content-Length" and not value.isdecimal():
            raise ValueError("invalid S3 publication content length")
        result[name] = value
    return result


def test_publication_proxy_preserves_only_single_line_object_metadata():
    selected = [
        ("etag", '"part-1"'),
        ("Content-Length", "23"),
        ("content-encoding", "gzip"),
    ]
    assert _publication_headers(
        [*selected, ("Transfer-Encoding", "chunked"), ("X-Other", "unrelated")]
    ) == {"ETag": '"part-1"', "Content-Length": "23", "Content-Encoding": "gzip"}
    for invalid in (
        [*selected, ("ETag", '"part-2"')],
        [*selected, ("Content-Encoding", "deflate")],
        [("ETag", "one\rtwo")],
        [("ETag", "one\ntwo")],
        [("Content-Length", "unknown")],
    ):
        with pytest.raises(ValueError):
            _publication_headers(invalid)


def _send_publication_reply(handler, status, headers, body):
    # A restarting voter or a client that only needed the status can
    # close before we finish writing the response.
    # Limit disconnect handling to the downstream socket. An upstream loss
    # or a failed precondition check must still fail the test at teardown.
    selected = _publication_headers(headers)
    handler.send_response_only(status)
    for key, value in selected.items():
        handler.send_header(key, value)
    handler.send_header("Connection", "close")
    try:
        handler.end_headers()
        handler.wfile.write(body)
    except (BrokenPipeError, ConnectionResetError):
        handler.close_connection = True


@pytest.mark.parametrize("disconnect", [BrokenPipeError, ConnectionResetError])
def test_publication_proxy_allows_disconnect_after_headers(disconnect):
    class Handler(BaseHTTPRequestHandler):
        def end_headers(self):
            super().end_headers()

            def lost_body(body):
                assert body == b"absent"
                raise disconnect()

            # Force the write race without relying on socket timing.
            self.wfile.write = lost_body

        def do_GET(self):
            _send_publication_reply(self, 404, [("Content-Length", "6")], b"absent")
            assert self.close_connection

    with publication_proxy(Handler) as endpoint, requests.Session() as session:
        session.trust_env = False
        with session.get(endpoint, stream=True, timeout=5) as response:
            assert response.status_code == 404


def test_publication_proxy_propagates_upstream_disconnect():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response_only(204)
            self.end_headers()
            raise BrokenPipeError("upstream disconnected")

    with (
        pytest.raises(ExceptionGroup) as caught,
        publication_proxy(Handler) as endpoint,
        requests.Session() as session,
    ):
        session.trust_env = False
        assert session.get(endpoint, timeout=5).status_code == 204
    (failure,) = caught.value.exceptions
    assert isinstance(failure, BrokenPipeError)
    assert str(failure) == "upstream disconnected"


def _seed_cleanup_fence(endpoint, location, tmp_path, owner):
    """Model a cleaner that crashed after claiming a retired journal's slot."""
    # Never seed control records in a configured external repository.
    if os.environ.get("ANTFLY_E2E_LOOPBACK_S3") != "1":
        pytest.skip("cleanup conflicts require a disposable loopback bucket")
    repo = urlsplit(location)
    lease = tmp_path / f"{owner}.lease"
    lease.write_text(f"antfly-cleanup:{owner}\n{2**64 - 1}")
    result = subprocess.run(
        [
            "aws",
            "--endpoint-url",
            endpoint,
            "s3api",
            "put-object",
            "--bucket",
            repo.netloc,
            "--key",
            f"{repo.path.lstrip('/')}/.antfly-cluster-reservation",
            "--body",
            str(lease),
            "--query",
            "ETag",
            "--output",
            "text",
        ],
        check=True,
        capture_output=True,
        timeout=30,
        text=True,
    )
    etag = result.stdout.strip().strip('"')
    assert etag and etag != "None"
    return etag


@pytest.fixture
def strip_listing_encoding():
    return threading.Event()


@pytest.fixture
def lost_publication_reply(
    monkeypatch, request, publication_endpoint, tmp_path, strip_listing_encoding
):
    target = request.param
    location = _remote_backup_location("s3")
    endpoint = urlsplit(publication_endpoint)
    if endpoint.scheme != "http" or endpoint.hostname not in ("127.0.0.1", "localhost"):
        pytest.skip("requires a loopback HTTP S3 test endpoint")
    lost = threading.Event()
    recovered = threading.Event()
    decision = []
    observed = []
    cleanup_tags = []
    if target == "cleanup_conflict":
        cleanup_tags.append(
            _seed_cleanup_fence(publication_endpoint, location, tmp_path, "retired")
        )

    class Proxy(BaseHTTPRequestHandler):
        timeout = 30

        def forward(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            cleanup = (
                target == "cleanup_conflict"
                and self.command == "PUT"
                and self.path.endswith("/.antfly-cluster-reservation")
                and body.startswith(b"afbr-")
                and bool(cleanup_tags)
            )
            if cleanup:
                # Replace the orphan *after* the gateway's GET. The real
                # object store must reject its now-stale conditional PUT.
                tag = cleanup_tags.pop()
                assert self.headers.get("If-Match", "").strip('"') == tag
                if not lost.is_set():
                    replacement = _seed_cleanup_fence(
                        publication_endpoint, location, tmp_path, "replacement"
                    )
                    assert replacement != tag
                    cleanup_tags.append(replacement)
            if (
                target == "marker_full"
                and self.command == "PUT"
                and "/.antfly-incomplete/" in self.path
                and self.path.endswith(".json")
                and not recovered.is_set()
            ):
                assert self.headers.get("If-None-Match") == "*"
                assert json.loads(body)["cluster_backup_id"] == "interrupted"
                lost.set()
                failure = (
                    b"<Error><Code>XMinioStorageFull</Code>"
                    b"<Message>private-capacity-detail</Message></Error>"
                )
                _send_publication_reply(
                    self,
                    507,
                    [
                        ("Content-Type", "application/xml"),
                        ("Content-Length", str(len(failure))),
                    ],
                    failure,
                )
                return
            if (
                target == "decision_unavailable"
                and self.command == "PUT"
                and self.path.endswith("/.antfly-cluster-reservation")
                and body.startswith(b"!publish-v1:")
                and not recovered.is_set()
            ):
                assert self.headers.get("If-Match")
                lost.set()
                _send_publication_reply(self, 503, [("Content-Length", "0")], b"")
                return
            if (
                target == "unavailable"
                and self.command == "PUT"
                and self.path.endswith("/interrupted-cluster-metadata.json")
                and not recovered.is_set()
            ):
                assert self.headers.get("If-None-Match") == "*"
                lost.set()
                _send_publication_reply(self, 503, [("Content-Length", "0")], b"")
                return
            upstream = http.client.HTTPConnection(
                endpoint.hostname, endpoint.port, timeout=30
            )
            try:
                # Keep Host and all signed headers verbatim for SigV4.
                upstream.request(self.command, self.path, body, dict(self.headers))
                response = upstream.getresponse()
                payload = response.read()
                if (
                    strip_listing_encoding.is_set()
                    and self.command == "GET"
                    and "list-type=2" in self.path
                ):
                    # Reproduce a proxy losing Content-Encoding even when
                    # this MinIO build sends small lists uncompressed.
                    assert response.status == 200
                    if response.getheader("Content-Encoding") != "gzip":
                        payload = gzip.compress(payload)
                    strip_listing_encoding.clear()
                    _send_publication_reply(
                        self, 200, [("Content-Length", str(len(payload)))], payload
                    )
                    return
                if cleanup:
                    if lost.is_set():
                        assert recovered.is_set() and response.status == 200
                    else:
                        assert response.status == 412
                        lost.set()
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
                _send_publication_reply(
                    self, response.status, response.getheaders(), payload
                )
            finally:
                upstream.close()

        do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = forward

    with publication_proxy(Proxy) as endpoint_url:
        monkeypatch.setenv("AWS_ENDPOINT_URL", endpoint_url)
        yield location, lost, decision, observed, target, recovered
    if decision:
        assert not cleanup_tags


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
    [
        "decision",
        "aggregate",
        "unavailable",
        "decision_unavailable",
        "cleanup_conflict",
        "marker_full",
    ],
    indirect=True,
)
def test_distributed_s3_publication_after_cold_catalog(
    lost_publication_reply,
    three_by_three_backup_cluster,
    backup_format,
    strip_listing_encoding,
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
        authorized = target not in (
            "decision_unavailable",
            "cleanup_conflict",
            "marker_full",
        )
        if authorized:
            assert decision and decision[0][0]
        else:
            assert decision == []
        if target == "marker_full":
            assert result.status_code >= 500, result.text
            assert not observed
            # A failed conditional PUT is not a lease conflict. Keep the
            # operator diagnostic specific without exposing the store's body.
            diagnostic = "phase=attempt_marker class=InsufficientStorage"
            logs = [
                path.read_text(errors="replace")
                for path in (*cluster.metadata_log_paths, *cluster.data_log_paths)
            ]
            assert any(diagnostic in log for log in logs), cluster.debug_logs()
            assert "private-capacity-detail" not in result.text
            assert all("private-capacity-detail" not in log for log in logs)
        elif target == "cleanup_conflict":
            assert result.status_code == 409, result.text
            assert result.text == "backup repository is busy; retry later"
            assert observed == []
        elif target in ("unavailable", "decision_unavailable"):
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
        deadline = time.monotonic() + (480 if target == "decision_unavailable" else 10)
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
            time.sleep(10 if target == "decision_unavailable" else 0.25)
        assert backups._check_response(successor)["status"] == "completed"
        if authorized:
            assert observed == [("*", decision[0][1])]
        else:
            if target == "decision_unavailable":
                assert blocked
            assert not observed
            assert decision and decision[0][0]
            assert json.loads(decision[0][1])["backup_id"] == "next"
        if target == "aggregate":
            # Losing the response metadata must not make both backups
            # disappear. Retry the read through the intact proxy below.
            strip_listing_encoding.set()
            broken = session.get(f"{gateway}/backups", params=repository, timeout=30)
            assert broken.status_code == 500, broken.text
            assert broken.text == "backup list failed"
            assert not strip_listing_encoding.is_set()
        listing = session.get(f"{gateway}/backups", params=repository, timeout=30)
        entries = backups._check_response(listing)["backups"]
        expected = ["interrupted", "next"] if authorized else ["next"]
        assert sorted(entry["backup_id"] for entry in entries) == expected
        assert all(entry["tables"] == [table] for entry in entries)
