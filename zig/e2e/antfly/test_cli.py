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

"""E2E tests for the antfly CLI client commands.

These tests start an antfly standalone server, then exercise the CLI binary
(table, insert, lookup, query, delete, internal) by shelling out via
subprocess and verifying stdout JSON and exit codes.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from conftest import (
    DEFAULT_ANTFLY_BIN,
    InferenceEmbeddingServer,
    InferenceGeneratorServer,
    InferenceRerankerServer,
    StandaloneAntflyServer,
    defer_module_tempdir_cleanup,
    resolve_binary_path,
)
from helpers import wait_until
from port_reservations import find_free_port

# enrichment_runtime.zig permits six worker attempts, each containing six
# provider attempts. Inline sleeps total 7.75s per worker attempt; the five
# worker backoffs total 15.5s. Exhaustion therefore needs 62s of scheduled
# backoff alone, plus HTTP/storage work and scheduling. Keep this finite
# allowance aligned with that policy instead of relying on no-op retry sleeps.
TRANSIENT_EMBEDDING_SETTLE_TIMEOUT_S = 90.0


class TinyImageServer:
    """Local HTTP origin used to exercise remoteMedia's real transport path."""

    _PNG = bytes.fromhex(
        "89504e470d0a1a0a0000000d4948445200000001000000010804000000b51c0c02"
        "0000000b4944415478da63fcff1f0002eb01f58f59952f0000000049454e44ae426082"
    )

    def __init__(self, host: str = "127.0.0.1"):
        self.request_count = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path != "/tiny.png":
                    self.send_error(404)
                    return
                outer.request_count += 1
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Content-Length", str(len(outer._PNG)))
                self.end_headers()
                self.wfile.write(outer._PNG)

            def log_message(self, format: str, *args: object) -> None:
                _ = format
                _ = args

        # Bind port zero atomically; probing and then reopening a selected port
        # leaves an avoidable race with parallel E2E workers.
        self._server = ThreadingHTTPServer((host, 0), Handler)
        port = self._server.server_address[1]
        self.url = f"http://{host}:{port}/tiny.png"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


@pytest.fixture(scope="module")
def cli_inference_servers():
    # Explicit release proves control-plane independence without comparing
    # wall time to scheduler speed on a shared CI node.
    embedder = InferenceEmbeddingServer(response_delay_s=None)
    generator = InferenceGeneratorServer()
    reranker = InferenceRerankerServer()
    yield {
        "embedder": embedder.url,
        "embedder_server": embedder,
        "generator": generator.url,
        "reranker": reranker.url,
    }
    reranker.stop()
    generator.stop()
    embedder.stop()


@pytest.fixture(scope="module")
def cli_media_server():
    server = TinyImageServer()
    yield server
    server.stop()


@pytest.fixture(scope="module")
def cli_server(cli_inference_servers, request):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"antfly binary not found: {binary}")

    port = find_free_port()
    server = StandaloneAntflyServer(binary, "127.0.0.1", port)
    server.cli_inference_urls = cli_inference_servers
    yield server
    # Stop processes now, but wait for the final teardown report before deciding
    # whether this module's runtime directory should be retained for diagnostics.
    defer_module_tempdir_cleanup(request.node, server.tempdir)
    server.stop(cleanup_root=False)


@pytest.fixture(scope="module")
def cli(cli_server):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    env = os.environ.copy()
    env["ANTFLY_URL"] = cli_server.url

    def run_cli(
        *args: str, check: bool = True, timeout_s: float = 30.0, output: str = "json"
    ) -> subprocess.CompletedProcess[str]:
        cmd = [binary, "--no-agent", "--output", output] + list(args)
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            env=env,
            check=False,
        )
        if check and result.returncode != 0:
            raise AssertionError(
                f"CLI failed (exit {result.returncode}): {' '.join(cmd)}\n"
                f"stdout: {result.stdout}\n"
                f"stderr: {result.stderr}\n"
                f"server logs:\n{cli_server.debug_logs()[-2000:]}"
            )
        return result

    return run_cli


def parse_json(output: str) -> dict | list:
    return json.loads(output.strip())


def test_released_store_root_proof_status_only(tmp_path):
    # Public output of v0.3.12 internal store-root proof with the synthetic
    # bytes(range(32)) test identity from test_cli_agent_contract.py and
    # root incarnation (456 << 64) + 123. Darwin arm64 CLI SHA-256
    # d9c0ce1e605d2bfba322c27814d4d42c56e60ce7894f3a070f77a74caa22dfb6
    identity = {
        "metadata_incarnation": "0123456789abcdef0123456789abcdef",
        "node_id": 7,
        "store_id": 8,
        "root_incarnation": "8411715297611555537019",
        "public_key": "03a107bff3ce10be1d70dd18e74bc09967e4d6309ba50d5f1ddc8664125531b8",
    }
    proof = {
        "identity": identity,
        "signature": (
            "f4a334a46195feb06d122c889628ff0ffe26de4d348e957dffe270abd77f5d68"
            "95db24eaa0bde9dacced279cc32b1059f2289d1bfb1dcc154f340c502ae75d0e"
        ),
    }
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            calls.append((self.path, json.loads(body)))
            response = json.dumps(identity).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

    def invoke(action, artifact):
        path = tmp_path / "proof.json"
        path.write_text(json.dumps(artifact))
        return subprocess.run(
            [
                binary,
                "--no-agent",
                "--output",
                "json",
                "internal",
                "store-root",
                action,
                "--file",
                path,
            ],
            env={"ANTFLY_URL": f"http://127.0.0.1:{server.server_port}"},
            capture_output=True,
            text=True,
            timeout=10,
        )

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            result = invoke("status", proof)
            assert result.returncode == 0, result.stderr
            assert json.loads(result.stdout) == identity
            # Verify the signature locally before contacting metadata. A valid
            # historical signature never authorizes a fresh classical write.
            for action, artifact in (
                ("status", dict(proof, signature="00" + proof["signature"][2:])),
                ("status", dict(proof, identity=dict(identity, store_id=9))),
                ("status", dict(proof, identity=dict(identity, pq_key_id="02" * 32))),
                ("enroll", proof),
            ):
                rejected = invoke(action, artifact)
                assert rejected.returncode > 0, rejected.stdout
                assert "InvalidStoreRootEnrollment" in rejected.stderr
        finally:
            server.shutdown()
            worker.join(timeout=5)
    assert calls == [("/db/v1/store-roots/enrollment-status", identity)]


def test_backup_cli_explicit_deadline_extends_response_wait():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            calls.append((self.path, self.headers.get("x-antfly-timeout-ms")))
            # A backup sends no response while building the snapshot. This
            # interval exceeds httpx's default 30-second socket read timeout.
            time.sleep(31)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            result = subprocess.run(
                [
                    binary,
                    "--no-agent",
                    "--deadline-ms",
                    "40000",
                    "backup",
                    "--url",
                    f"http://127.0.0.1:{server.server_address[1]}",
                    "--table",
                    "docs",
                    "--backup-id",
                    "slow-backup",
                    "--connection",
                    "recovery",
                    "--location",
                    "file:///backups",
                ],
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        finally:
            server.shutdown()
            worker.join(timeout=5)
    assert result.returncode == 0, result.stderr
    assert calls == [("/db/v1/tables/docs/backup", "40000")]


@pytest.mark.parametrize(
    "mismatch",
    [
        "admission",
        "completion",
        "missing-signer",
        "zero-generation",
        "intermediate",
        "manifest",
        "repository",
        "signer",
        "none",
    ],
)
def test_restore_cli_checks_encrypted_policy_through_completion(mismatch):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    policy = "a" * 32
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def send_job(self, step, status, phase):
            job = {
                "scope": "table",
                "table_name": "docs",
                "job_id": "123",
                "attempt_id": 1,
                "backup_id": "nightly",
                "phase": phase,
                "destination_primary_key_policy_id": "b" * 32
                if step == mismatch
                else policy,
                "native_manifest_sha256": "1" * 64,
                "manifest_repository_id": "2" * 64,
                "manifest_policy_generation": 7,
                "manifest_mldsa_key_sha256": "3" * 64,
                "manifest_slhdsa_key_sha256": "4" * 64,
                "cancel_requested": False,
                "durability_pending_table_count": 0,
                "published_table_count": int(phase == "succeeded"),
                "completed_table_count": int(phase == "succeeded"),
                "created_at_ms": 1,
                "updated_at_ms": 2,
            }
            if step == "admission":
                if mismatch == "missing-signer":
                    del job["manifest_slhdsa_key_sha256"]
                elif mismatch == "zero-generation":
                    job["manifest_policy_generation"] = 0
            elif step == "poll":
                job["manifest_policy_generation"] += 1
            elif mismatch in {"manifest", "repository", "signer"}:
                field = {
                    "manifest": "native_manifest_sha256",
                    "repository": "manifest_repository_id",
                    "signer": "manifest_mldsa_key_sha256",
                }[mismatch]
                job[field] = "5" * 64
            body = json.dumps(job).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append((self.path, body.get("destination_primary_key_policy_id")))
            self.send_job("admission", 202, "running")

        def do_GET(self):
            calls.append((self.path, None))
            if mismatch == "intermediate" and len(calls) == 2:
                self.send_job("poll", 200, "running")
                return
            self.send_job("completion", 200, "succeeded")

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            result = subprocess.run(
                [
                    binary,
                    "--no-agent",
                    "--output",
                    "json",
                    "restore",
                    "--url",
                    f"http://127.0.0.1:{server.server_address[1]}",
                    "--table",
                    "docs",
                    "--backup-id",
                    "nightly",
                    "--connection",
                    "reader",
                    "--location",
                    "file:///backups",
                    "--destination-primary-key-policy-id",
                    policy,
                    "--wait",
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
        finally:
            server.shutdown()
            worker.join(timeout=5)
    expected = [("/db/v1/tables/docs/restore", policy)]
    if mismatch not in {"admission", "missing-signer", "zero-generation"}:
        expected.append(("/db/v1/restore/jobs/123", None))
    assert calls == expected, result.stderr
    if mismatch == "none":
        assert result.returncode == 0, result.stderr
        assert parse_json(result.stdout)["phase"] == "succeeded"
    else:
        assert result.returncode != 0
        error = (
            "RestoreDestinationKeyPolicyMismatch"
            if mismatch in {"admission", "completion"}
            else "RestoreManifestPolicyMismatch"
        )
        assert error in result.stderr
        assert "succeeded" not in result.stdout


@pytest.fixture
def restore_wait_server(cli_reply_server):
    return cli_reply_server


@pytest.mark.parametrize("scoped", [False, True], ids=["default", "namespace"])
def test_managed_lookup_cli_routes_public_filter_once(cli_reply_server, scoped):
    server = cli_reply_server
    scope = ["--database", "clinic", "--namespace", "care"] if scoped else []
    fields = "visits,patient.*,-patient.ward"
    predicate = json.dumps(
        {"conjuncts": [{"term": {"visits": 7}}, {"term": {"ward": "A+B & C/50% #1"}}]}
    )
    args = [*scope, "--table", "docs", "--key", "a", "--decrypt", "--fields", fields]
    doc = {"visits": 7, "patient": {"diagnosis": "stable"}}
    route = "/db/v1" + ("/databases/clinic/namespaces/care" if scoped else "")
    for options in ([], ["--filter-query", predicate]):
        server.replies.append((200, doc))
        result = server.invoke(*args, *options, command="lookup")
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == doc
        (method, path, _) = server.calls.pop()
        uri = urlsplit(path)
        assert method == "GET"
        assert uri.path == route + "/tables/docs/documents/a"
        query = {"fields": [fields], "decrypt": ["true"]}
        if options:
            query["filter_query"] = [predicate]
        assert parse_qs(uri.query, keep_blank_values=True, strict_parsing=True) == query
    for invalid in (
        [],
        [""],
        ["{}"],
        ['{"term":{"visits":7,"visits":6}}'],
        ['{"term":{"visits":7.1}}'],
        [predicate, "--filter-query", predicate],
        [predicate.ljust(2049)],
    ):
        result = server.invoke(*args, "--filter-query", *invalid, command="lookup")
        assert result.returncode != 0
        assert "--filter-query" in result.stderr
        assert not server.calls


@pytest.fixture
def cli_reply_server():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    job_id = "9007199254740993"
    request_key = "encrypted-drill-1"
    job = {
        "job_id": job_id,
        "idempotency_key": request_key,
        "attempt_id": 1,
        "scope": "cluster",
        "backup_id": "retained-copy",
        "phase": "running",
        "cancel_requested": False,
        "durability_pending_table_count": 0,
        "published_table_count": 0,
        "completed_table_count": 0,
        "created_at_ms": 1,
        "updated_at_ms": 1,
    }
    calls = []
    replies = []
    admissions = []
    submissions = []
    late_response = threading.Event()
    exceeded_request_budget = threading.Event()
    delay = False

    class Handler(BaseHTTPRequestHandler):
        def send_job(self, status, response=None):
            if callable(response):
                response = response()
            body = json.dumps(response if response is not None else job).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            submissions.append(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append((self.command, self.path, self.headers.get("Idempotency-Key")))
            if admissions:
                self.send_job(*admissions.pop(0))
            else:
                self.send_job(202)

        def do_GET(self):
            calls.append((self.command, self.path, None))
            if replies:
                status, body = replies.pop(0)
                if status is None:
                    self.close_connection = True
                    return
                self.send_job(status, body)
                return
            if delay and len(calls) == 2:
                # Hold a successful terminal response until after the CLI
                # has returned. The HTTP request must use the poll budget.
                if not late_response.wait(6):
                    exceeded_request_budget.set()
                try:
                    self.send_job(200, dict(job, phase="succeeded"))
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return
            self.send_job(200)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        url = f"http://127.0.0.1:{server.server_address[1]}"

        def invoke(*args, late=False, agent=False, command="restore"):
            nonlocal delay
            delay = late
            return subprocess.run(
                [
                    binary,
                    "--agent" if agent else "--no-agent",
                    "--output",
                    "json",
                    command,
                    "--url",
                    url,
                    *args,
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )

        try:
            yield SimpleNamespace(
                binary=binary,
                url=url,
                invoke=invoke,
                restore=invoke,
                job=job,
                calls=calls,
                replies=replies,
                admissions=admissions,
                submissions=submissions,
                late_response=late_response,
                exceeded_request_budget=exceeded_request_budget,
            )
        finally:
            late_response.set()
            server.shutdown()
            worker.join(timeout=5)


@pytest.mark.parametrize("wait", ["expired", "sleep", "late-response"])
def test_restore_cli_reconciles_admitted_job_after_wait_timeout(
    wait, restore_wait_server
):
    server = restore_wait_server
    restore, job, calls = server.restore, server.job, server.calls
    job_id = job["job_id"]
    request_key = job["idempotency_key"]
    submission = restore(
        "--backup-id",
        "retained-copy",
        "--connection",
        "recovery",
        "--location",
        "file:///backups",
        "--idempotency-key",
        request_key,
        "--wait-timeout",
        "0" if wait == "expired" else "1",
        late=wait == "late-response",
    )
    server.late_response.set()
    assert not server.exceeded_request_budget.is_set()
    assert submission.returncode != 0
    assert "RestoreWaitTimeout" in submission.stderr
    assert parse_json(submission.stdout)["job_id"] == job_id
    assert parse_json(submission.stdout)["idempotency_key"] == request_key
    assert parse_json(submission.stdout)["phase"] == "running"
    lookup = ("GET", f"/db/v1/restore/jobs/{job_id}", None)
    expected = [("POST", "/db/v1/restore", request_key)]
    if wait != "expired":
        expected.append(lookup)
    assert calls == expected

    expired = restore("--job-id", job_id, "--wait-timeout", "0")
    assert expired.returncode != 0
    assert "RestoreWaitTimeout" in expired.stderr
    assert calls == expected

    invalid = restore("--job-id", job_id, "--backup-id", "another-copy")
    assert invalid.returncode != 0
    assert "cannot be combined" in invalid.stderr

    job.update(phase="succeeded", published_table_count=1, completed_table_count=1)
    resumed = restore("--job-id", job_id, "--wait")
    assert resumed.returncode == 0, resumed.stderr
    result = parse_json(resumed.stdout)
    assert result["phase"] == "succeeded"
    assert result["completed_table_count"] == 1
    assert result["job_id"] == job_id
    assert calls == [*expected, lookup]


@pytest.mark.parametrize(
    "case", ["resume", "changed", "reused", "single", "deadline", "missing", "denied"]
)
def test_restore_cli_detached_wait_keeps_one_job_through_handoff(
    case, restore_wait_server
):
    server = restore_wait_server
    restore, job, calls, replies = (
        server.restore,
        server.job,
        server.calls,
        server.replies,
    )
    lookup = ("GET", f"/db/v1/restore/jobs/{job['job_id']}", None)
    unavailable = (503, {"error": "leader unavailable"})
    missing = (404, {"error": "not visible"})
    args = ["--job-id", job["job_id"]]
    if case == "single":
        replies.append(unavailable)
    elif case == "denied":
        replies.append((403, {"error": "permission denied"}))
        args.append("--wait")
    elif case == "deadline":
        replies.append(missing)
        args.extend(["--wait-timeout", "1"])
    elif case == "missing":
        # The sixth consecutive ambiguous response exhausts the grace polls.
        replies.extend([missing] * 6)
        args.append("--wait")
    else:
        completed = dict(
            job,
            attempt_id=2,
            phase="succeeded",
            completed_table_count=1,
            updated_at_ms=3,
        )
        if case == "changed":
            completed["backup_id"] = "different-copy"
        elif case == "reused":
            # The same idempotency key can yield the same ID after retention.
            completed["created_at_ms"] = 2
        if case == "resume":
            replies.extend([unavailable, missing])
        replies.extend([(200, job), (200, completed)])
        args.append("--wait")
    expected = [lookup] * len(replies)
    result = restore(*args)
    assert calls == expected, result.stderr
    assert not replies
    if case == "resume":
        assert result.returncode == 0, result.stderr
        result_job = parse_json(result.stdout)
        for key in ("job_id", "attempt_id", "phase", "backup_id", "idempotency_key"):
            assert result_job[key] == completed[key]
    else:
        assert result.returncode != 0
        if case == "deadline":
            assert "RestoreWaitTimeout" in result.stderr
        elif case in ("changed", "reused"):
            assert "InvalidRestoreResponse" in result.stderr
            receipt = parse_json(result.stdout)
            assert receipt["backup_id"] == job["backup_id"]
            assert receipt["created_at_ms"] == job["created_at_ms"]
        else:
            assert "RestoreWaitTimeout" not in result.stderr


@pytest.mark.parametrize("scope", ["table", "cluster"])
@pytest.mark.parametrize("case", ["different", "missing", "null"])
def test_restore_cli_requires_requested_admission_key(scope, case, restore_wait_server):
    server = restore_wait_server
    server.job["scope"] = scope
    if case == "missing":
        del server.job["idempotency_key"]
    else:
        server.job["idempotency_key"] = "different" if case == "different" else None
    table_args = []
    endpoint = "/db/v1/restore"
    if scope == "table":
        server.job["table_name"] = "docs"
        table_args = ["--table", "docs"]
        endpoint = "/db/v1/tables/docs/restore"
    result = server.restore(
        *table_args,
        "--backup-id",
        server.job["backup_id"],
        "--connection",
        "recovery",
        "--location",
        "file:///backups",
        "--idempotency-key",
        "original-submission",
    )
    assert result.returncode != 0
    # The OpenAPI decoder rejects an explicit null before admission checks.
    error = "InvalidApiResponse" if case == "null" else "InvalidRestoreResponse"
    assert error in result.stderr
    assert not result.stdout
    assert server.calls == [("POST", endpoint, "original-submission")]


def test_restore_cli_binds_admission_to_requested_table(restore_wait_server):
    server = restore_wait_server
    server.job.update(scope="table", table_name="other", phase="succeeded")
    result = server.restore(
        "--table",
        "docs",
        "--backup-id",
        server.job["backup_id"],
        "--connection",
        "recovery",
        "--location",
        "file:///backups",
        "--wait",
    )
    assert result.returncode != 0
    assert "InvalidRestoreResponse" in result.stderr
    assert server.calls == [("POST", "/db/v1/tables/docs/restore", None)]


@pytest.mark.parametrize(
    "step,phase",
    [
        ("admission", "failed"),
        ("admission", "cancelled"),
        ("poll", "failed"),
        ("poll", "cancelled"),
        ("disconnect", "running"),
    ],
)
def test_restore_cli_reconciles_delivery_failure(step, phase, restore_wait_server):
    server = restore_wait_server
    job = server.job
    key = job["idempotency_key"]
    terminal = dict(job, phase=phase, updated_at_ms=2)
    expected = [("POST", "/db/v1/restore", key)]
    args = []
    if step == "admission":
        server.admissions.append((202, terminal))
    else:
        server.replies.append((None, None) if step == "disconnect" else (200, terminal))
        args.append("--wait")
        expected.append(("GET", f"/db/v1/restore/jobs/{job['job_id']}", None))
    result = server.restore(
        "--backup-id",
        job["backup_id"],
        "--connection",
        "recovery",
        "--location",
        "file:///backups",
        "--idempotency-key",
        key,
        *args,
    )
    assert result.returncode != 0
    assert server.calls == expected
    receipt = parse_json(result.stdout)
    assert receipt["job_id"] == job["job_id"]
    assert receipt["idempotency_key"] == key
    assert receipt["phase"] == phase
    assert receipt["updated_at_ms"] == (1 if step == "disconnect" else 2)
    if step != "disconnect":
        assert f"RestoreJob{phase.title()}" in result.stderr


@pytest.mark.parametrize("case", ["invalid-id", "bad-phase", "unexpected-status"])
def test_restore_cli_rejects_malformed_job(case, restore_wait_server):
    server = restore_wait_server
    job = server.job
    if case == "invalid-id":
        server.admissions.append((202, dict(job, job_id="01")))
        result = server.restore(
            "--backup-id",
            job["backup_id"],
            "--connection",
            "recovery",
            "--location",
            "file:///backups",
        )
        assert server.calls == [("POST", "/db/v1/restore", None)]
    else:
        server.replies.append(
            (200, dict(job, phase="unknown")) if case == "bad-phase" else (202, job)
        )
        result = server.restore("--job-id", job["job_id"], "--wait")
        assert server.calls == [("GET", f"/db/v1/restore/jobs/{job['job_id']}", None)]
    assert result.returncode != 0
    assert not result.stdout
    assert "InvalidRestoreResponse" in result.stderr


@pytest.mark.parametrize(
    "case", ["cluster", "table", "backup", "denied", "invalid-job", "invalid-artifact"]
)
def test_cli_preserves_unconfirmed_receipts(case, restore_wait_server):
    server = restore_wait_server
    backup_id = server.job["backup_id"]
    secret = "https://example.invalid/archive?signature=private-token"
    args = [
        "--backup-id",
        backup_id,
        "--connection",
        "recovery",
        "--location",
        "file:///backups",
    ]
    if case != "cluster":
        args.extend(["--table", "docs"])
    if case in ("backup", "invalid-artifact"):
        command = "backup"
        endpoint = "/db/v1/tables/docs/backup"
        key = None
        status = 409
        expected = {
            "code": "backup_outcome_ambiguous",
            "backup_id": backup_id,
            "retryable": False,
        }
        if case == "backup":
            expected["artifact_backup_id"] = "retained-copy.123"
        response = dict(expected)
        if case == "invalid-artifact":
            response["artifact_backup_id"] = secret
    else:
        command = "restore"
        endpoint = (
            "/db/v1/restore" if case == "cluster" else "/db/v1/tables/docs/restore"
        )
        key = server.job["idempotency_key"]
        args.extend(["--idempotency-key", key, "--wait"])
        status = 403 if case == "denied" else 503
        response = {
            "admission_outcome": "unknown",
            "job_id": secret if case == "invalid-job" else server.job["job_id"],
            "idempotency_key": key,
        }
        expected = (
            response if case in ("table", "cluster") else {"idempotency_key": key}
        )
    server.admissions.append((status, dict(response, error=secret, message=secret)))
    result = server.restore(*args, agent=True, command=command)
    assert server.calls == [("POST", endpoint, key)], result.stderr
    assert result.returncode != 0
    assert not result.stdout
    assert "private-token" not in result.stderr
    report = json.loads(result.stderr)
    assert report["agent_contract"] == 1
    error = report["error"]
    assert error["http_status"] == status
    assert error["execution"] == "unconfirmed"
    assert error["diagnostic"] == expected


@pytest.mark.parametrize(
    "mode",
    [
        "timeout",
        "changed",
        "handoff",
        "no-wait",
        "terminal",
        "missing-pin",
        "changed-pin",
        "pending",
        "incomplete",
    ],
)
def test_restore_cli_tracks_encrypted_lite_promotion(
    mode, restore_wait_server, tmp_path
):
    server = restore_wait_server
    job = server.job
    job.update(scope="table", table_name="docs")
    command = [server.binary, "lite"]
    keyring = tmp_path / "file-keys.json"
    keyring.write_text(
        json.dumps(
            {"active": "disk", "keys": [{"id": "disk", "key": secrets.token_hex(32)}]}
        )
    )
    keyring.chmod(0o600)
    command += ["--file-keyring", str(keyring)]
    source = str(tmp_path / "promote.aflite")
    created = subprocess.run(
        [*command, "init", source, "--cipher", "aes256-gcm"],
        text=True,
        capture_output=True,
        timeout=10,
    )
    assert created.returncode == 0, created.stderr
    target = tmp_path / "promotion"
    target.mkdir(mode=0o700)
    args = [
        "promote",
        source,
        "--table",
        "docs",
        "--target",
        server.url,
        "--connection",
        "reader",
        "--location",
        target.as_uri(),
        "--backup-id",
        job["backup_id"],
        "--idempotency-key",
        job["idempotency_key"],
    ]

    def staged_pin():
        manifest = target / f"{job['backup_id']}-metadata.json"
        return hashlib.sha256(manifest.read_bytes()).hexdigest()

    # Compute the expected pin from the staged bytes, independently of the
    # request. Staging happens inside the command before the first POST.
    def admission():
        if mode == "missing-pin":
            return job
        return dict(job, table_manifest_sha256=staged_pin())

    server.admissions.append((202, admission))
    expected = [("POST", "/db/v1/tables/docs/restore", job["idempotency_key"])]
    if mode == "timeout":
        args.extend(["--wait-timeout", "0"])
    elif mode in {"no-wait", "missing-pin"}:
        args.append("--no-wait")
    elif mode in {"terminal", "incomplete"}:
        job.update(
            phase="succeeded",
            published_table_count=1,
            completed_table_count=int(mode != "incomplete"),
        )
    else:
        attempt = dict(
            job,
            attempt_id=2,
            phase="succeeded",
            published_table_count=1,
            completed_table_count=1,
        )
        if mode == "changed":
            attempt["idempotency_key"] = "other-admission"
        if mode == "pending":
            attempt["durability_pending_table_count"] = 1

        def completion():
            pin = "0" * 64 if mode == "changed-pin" else staged_pin()
            return dict(attempt, table_manifest_sha256=pin)

        server.replies.append((200, completion))
        expected.append(("GET", f"/db/v1/restore/jobs/{job['job_id']}", None))

    result = subprocess.run(
        [*command, *args], text=True, capture_output=True, timeout=10
    )
    assert server.calls == expected, result.stderr
    assert not server.replies and not server.admissions
    assert json.loads(server.submissions[0])["table_manifest_sha256"] == staged_pin()
    if mode in {"missing-pin", "incomplete"}:
        assert result.returncode != 0
        assert "InvalidRestoreResponse" in result.stderr
        assert not result.stdout
        return
    if mode in {"changed", "changed-pin", "pending", "timeout"}:
        assert result.returncode != 0
        error = "RestoreWaitTimeout" if mode == "timeout" else "InvalidRestoreResponse"
        assert error in result.stderr
    else:
        assert result.returncode == 0, result.stderr
    receipt = parse_json(result.stdout)
    assert receipt["job_id"] == job["job_id"]
    assert receipt["idempotency_key"] == job["idempotency_key"]
    assert receipt["table_manifest_sha256"] == staged_pin()
    assert receipt["phase"] == (
        "succeeded" if mode in {"handoff", "terminal"} else "running"
    )


def assert_no_unexpected_semantic_warning(
    result: subprocess.CompletedProcess[str], index_name: str
) -> None:
    warning_lines = [
        line.lower()
        for line in result.stderr.splitlines()
        if "warning:" in line.lower()
    ]
    if not warning_lines:
        return

    assert len(warning_lines) == 1, result.stderr
    warning = warning_lines[0]
    assert f"warning: semantic index {index_name} is queryable_partial" in warning
    assert "results may be incomplete" in warning
    assert "--until complete" in warning


def test_lite_cli_reopens_dense_index_for_batch_and_query(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    database = tmp_path / "vectors.aflite"

    def run(*command, body=None):
        args = [binary, "lite", *command, str(database)]
        if body is not None:
            request = tmp_path / "request.json"
            request.write_text(json.dumps(body))
            args.extend(["--file", str(request)])
        result = subprocess.run(args, capture_output=True, check=True, timeout=60)
        return json.loads(result.stdout)

    run("init")
    run(
        "index",
        "create",
        body={
            "name": "vectors",
            "kind": "dense_vector",
            "config_json": json.dumps(
                {
                    "field": "embedding",
                    "dims": 2,
                    "metric": "l2_squared",
                    "external": True,
                }
            ),
        },
    )
    written = run(
        "batch",
        body={
            "inserts": {
                "doc:alpha": {"title": "Alpha", "_embeddings": {"vectors": [1, 0]}}
            },
            "sync_level": "full_index",
        },
    )
    assert written["inserted"] == 1
    response = run(
        "query",
        body={
            "retrievers": {
                "nearest": {"semantic": {"index": "vectors", "vector": [1, 0], "k": 1}}
            },
            "limit": 1,
        },
    )
    assert [hit["_id"] for hit in response["responses"][0]["hits"]["hits"]] == [
        "doc:alpha"
    ]


# ---------------------------------------------------------------------------
# Table lifecycle
# ---------------------------------------------------------------------------


def test_table_create_list_get_drop(cli):
    table = f"cli_test_{int(time.time() * 1000)}"

    # create
    cli("table", "create", "--table", table, "--shards", "1")

    # Human discovery is a compact table; structured data is selected explicitly.
    result = cli("table", "list", output="auto")
    assert all(
        column.lower() in result.stdout.lower()
        for column in ("NAME", "SHARDS", "INDEXES", "STORAGE")
    )
    assert table in result.stdout

    # detailed machine-readable output remains available explicitly
    result = cli("table", "list", "--output", "json")
    tables = parse_json(result.stdout)
    assert isinstance(tables, list)
    names = [t["name"] for t in tables]
    assert table in names

    # get
    result = cli("table", "get", "--table", table)
    info = parse_json(result.stdout)
    assert info["name"] == table

    # drop
    cli("table", "drop", "--table", table)

    # list again — should be gone (eventually)
    def table_gone() -> bool:
        r = cli("table", "list", "--output", "json")
        tbl_list = parse_json(r.stdout)
        return table not in [t["name"] for t in tbl_list]

    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if table_gone():
            break
        time.sleep(0.25)
    else:
        pytest.fail(f"table {table} still present after drop")


def assert_cli_indexes_survive_restart(cli, cli_server, table: str) -> None:
    # A partial published generation is the restart availability unit. The
    # same exact incarnations must be admitted promptly after reopen while
    # any remaining source coverage continues in the background.
    before_restart = {
        name: parse_json(cli("index", "get", "--table", table, "--index", name).stdout)[
            "status"
        ]["incarnation"]
        for name in ("title_body", "thumbnail")
    }
    cli_server.restart()

    def same_incarnations_are_queryable() -> dict | None:
        statuses = {
            name: parse_json(
                cli("index", "get", "--table", table, "--index", name).stdout
            )["status"]
            for name in before_restart
        }
        if all(
            status["incarnation"] == before_restart[name]
            and status["milestones"]["queryable"]["reached"] is True
            for name, status in statuses.items()
        ):
            return statuses
        return None

    restarted = wait_until(
        same_incarnations_are_queryable, timeout_s=8.0, interval_s=0.05
    )
    if restarted is None:
        restart_diagnostics = {}
        for name, expected_incarnation in before_restart.items():
            status = parse_json(
                cli("index", "get", "--table", table, "--index", name).stdout
            )["status"]
            restart_diagnostics[name] = {
                "expected_incarnation": expected_incarnation,
                "incarnation": status.get("incarnation"),
                "milestones": status.get("milestones"),
                "source_coverage": status.get("source_coverage"),
                "publication": status.get("publication"),
                "searchable_vectors": status.get("searchable_vectors"),
                "runtime_present": status.get("runtime_present"),
                "runtime_fresh": status.get("runtime_fresh"),
                "repair": status.get("repair"),
            }
        pytest.fail(json.dumps(restart_diagnostics, indent=2, sort_keys=True))


def test_cli_inline_create_load_wait_query_image_and_rag_pipeline(
    cli, cli_server, cli_inference_servers, cli_media_server, tmp_path
):
    """Exercise the documented CLI path across parsing, readiness, and retrieval."""
    table = f"cli_quickstart_{time.time_ns()}"
    embedder_url = cli_server.cli_inference_urls["embedder"]
    generator_url = cli_server.cli_inference_urls["generator"]
    reranker_url = cli_server.cli_inference_urls["reranker"]
    embedder_server = cli_inference_servers["embedder_server"]
    inline_index = json.dumps(
        {
            "name": "title_body",
            "type": "embeddings",
            "template": (
                "{{#if (scrubHtml title)}}{{#if (scrubHtml body)}}"
                "{{title}} {{body}}{{/if}}{{/if}}"
            ),
            "coverage_policy": "partial",
            "dimension": 3,
            "embedder": {
                "provider": "antfly",
                "model": "antfly-embed-v1",
                "api_url": embedder_url,
            },
            "chunker": {
                "provider": "antfly",
                "store_chunks": True,
                "text": {
                    "target_tokens": 200,
                    "overlap_tokens": 25,
                },
            },
        }
    )
    records = tmp_path / "quickstart.jsonl"
    records.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "id": "doc:alpha",
                        "title": "Alpha",
                        "body": "alpha concept overview",
                        "thumbnail_url": cli_media_server.url,
                    }
                ),
                json.dumps(
                    {
                        "id": "doc:beta",
                        "title": "Beta",
                        "body": " \t",
                    }
                ),
            ]
        )
        + "\n"
    )

    try:
        cli(
            "table",
            "create",
            "--table",
            table,
            "--shards",
            "1",
            "--index",
            inline_index,
        )
        # Hold the first generated batch open. Full-text publication is already
        # complete and must remain independently readable while the resident
        # embeddings owner is waiting on its provider.
        embedder_server.arm_delay()
        load = cli(
            "load",
            "--table",
            table,
            "--file",
            str(records),
            "--id-field",
            "id",
            "--sync-level",
            "full_text",
            "--no-checkpoint",
        )
        load_summary = parse_json(load.stdout)
        assert load_summary["sync_level"] == "full_text"
        assert load_summary["load"]["committed"] == 2
        assert embedder_server.wait_for_embedding_request(10.0)

        full_text_query = cli(
            "query",
            "--table",
            table,
            "--full-text-search",
            "body:alpha",
            "--fields",
            "title,body",
            "--limit",
            "2",
        )
        assert embedder_server.embedding_delay_blocked, (
            "a ready full-text read queued behind generated-index backfill"
        )
        full_text_hits = parse_json(full_text_query.stdout)["responses"][0]["hits"][
            "hits"
        ]
        assert full_text_hits[0]["_id"] == "doc:alpha"
        embedder_server.release_delay()

        # `searchable-artifacts` is intentionally index-type neutral. Exercise
        # it against the real default full-text index so the CLI cannot regress
        # to requiring an embeddings-only incarnation projection.
        listed_indexes = parse_json(
            cli("index", "list", "--table", table, "--output", "json").stdout
        )
        full_text_index = next(
            item for item in listed_indexes if item["config"]["type"] == "full_text"
        )
        full_text_name = full_text_index["config"]["name"]
        full_text_incarnation = full_text_index["status"]["incarnation"]
        assert full_text_incarnation
        assert full_text_index["status"]["incarnation"] == full_text_incarnation
        full_text_wait = cli(
            "index",
            "wait",
            "--table",
            table,
            "--index",
            full_text_name,
            "--until",
            "searchable-artifacts=1",
            "--timeout",
            "20s",
            "--poll-interval",
            "25ms",
            timeout_s=30.0,
            output="auto",
        )
        assert (
            f"Index {full_text_name} (full_text) reached searchable-artifacts=1:"
            in full_text_wait.stdout
        )

        text_wait = cli(
            "index",
            "wait",
            "--table",
            table,
            "--index",
            "title_body",
            "--until",
            "searchable-artifacts=1",
            "--timeout",
            "20s",
            "--poll-interval",
            "25ms",
            timeout_s=30.0,
            output="auto",
        )
        assert (
            "Index title_body (embeddings) reached searchable-artifacts=1:"
            in text_wait.stdout
        )
        assert "source_coverage=" in text_wait.stdout
        assert "searchable_vectors=" in text_wait.stdout
        assert "pending_reasons=" in text_wait.stdout
        assert "complete_blockers=" in text_wait.stdout

        # The first searchable artifact may belong to either source. Exact
        # ranking across the two-document corpus requires complete publication,
        # just as the image query below waits for complete before asserting it.
        # Retain the partial milestone above as its own CLI contract.
        text_complete = cli(
            "index",
            "wait",
            "--table",
            table,
            "--index",
            "title_body",
            "--until",
            "complete",
            "--timeout",
            "20s",
            "--poll-interval",
            "25ms",
            timeout_s=30.0,
            output="auto",
        )
        assert "Index title_body (embeddings) reached complete:" in text_complete.stdout

        text_query = cli(
            "query",
            "--table",
            table,
            "--semantic",
            "alpha concept",
            "--indexes",
            "title_body",
            "--limit",
            "2",
        )
        assert_no_unexpected_semantic_warning(text_query, "title_body")
        text_hits = parse_json(text_query.stdout)["responses"][0]["hits"]["hits"]
        # The chunked index returns direct matches with source ancestry.
        assert text_hits and all(
            hit["hierarchy"]["level"] == "chunk"
            and hit["hierarchy"]["ancestors"]["source"]["id"] == "doc:alpha"
            for hit in text_hits
        ), (
            f"complete semantic query did not return Alpha\n"
            f"partial wait: {text_wait.stdout}\n"
            f"complete wait: {text_complete.stdout}\n"
            f"query: {text_query.stdout}\nstderr: {text_query.stderr}\n"
            f"index: {cli('index', 'get', '--table', table, '--index', 'title_body').stdout}"
        )

        # Reproduce the documented live-add path while another managed index
        # is actively awaiting inference. Activation/control work must bypass
        # the corpus lane and acknowledge the new incarnation without restart.
        embedder_server.arm_delay()
        cli(
            "insert",
            "--table",
            table,
            "--key",
            "doc:concurrent",
            "--document",
            json.dumps(
                {
                    "title": "Concurrent",
                    "body": "embedding build remains active during image activation",
                }
            ),
        )
        assert embedder_server.wait_for_embedding_request(10.0)
        cli(
            "index",
            "create",
            "--table",
            table,
            "--index",
            "thumbnail",
            "--type",
            "embeddings",
            "--coverage-policy",
            "partial",
            "--template",
            "{{#if thumbnail_url}}{{remoteMedia url=thumbnail_url}}{{/if}}",
            "--embedder",
            json.dumps(
                {
                    "provider": "antfly",
                    "model": "antflydb/clipclap",
                    "api_url": embedder_url,
                }
            ),
        )
        assert embedder_server.embedding_delay_blocked, (
            "second-index activation queued behind provider execution"
        )

        def thumbnail_is_owned() -> dict | None:
            index = parse_json(
                cli(
                    "index",
                    "get",
                    "--table",
                    table,
                    "--index",
                    "thumbnail",
                ).stdout
            )
            assert index["config"]["dimension"] == 3
            status = index["status"]
            if (
                status["incarnation"]
                and status["readiness_state"] != "runtime_unavailable"
            ):
                return status
            return None

        image_activation = wait_until(
            thumbnail_is_owned, timeout_s=5.0, interval_s=0.025
        )
        assert image_activation is not None, cli(
            "index", "get", "--table", table, "--index", "thumbnail"
        ).stdout

        def generated_coverage_is_observed() -> dict | None:
            statuses = {
                name: parse_json(
                    cli("index", "get", "--table", table, "--index", name).stdout
                )["status"]
                for name in ("title_body", "thumbnail")
            }
            if all(
                status["source_coverage"]["observation_complete"]
                for status in statuses.values()
            ):
                return statuses
            return None

        observed_coverage = wait_until(
            generated_coverage_is_observed, timeout_s=5.0, interval_s=0.025
        )
        assert observed_coverage is not None, cli(
            "index", "list", "--table", table, "--output", "json"
        ).stdout

        # An incomplete generated corpus is owned by ordinary initial-build
        # work. Keep the provider blocked across multiple periodic startup
        # observations and prove they neither synthesize repair debt, invalidate
        # runtime observations, nor overwrite the exact repair owner's bounded
        # wake with a hot immediate loop. This is the live quickstart
        # regression: a second index is activated while its sibling already has
        # pending generated coverage.
        rebuild_log_counts = {
            name: cli_server.debug_logs().count(
                f"dense startup artifact rebuild planned index={name} "
            )
            for name in ("title_body", "thumbnail")
        }
        repair_pass_log = "provisioned index repair begin group="
        repair_passes_before = sum(
            1
            for line in cli_server.debug_logs().splitlines()
            if repair_pass_log in line and f"table={table} " in line
        )
        # Span two complete five-second audit periods. A level observation of
        # known debt must not erase owner backoff or turn the queue into a hot
        # immediate-repair loop after the first audit fires.
        status_stability_deadline = time.monotonic() + 10.5
        while time.monotonic() < status_stability_deadline:
            for name in ("title_body", "thumbnail"):
                status = parse_json(
                    cli("index", "get", "--table", table, "--index", name).stdout
                )["status"]
                assert status["readiness_state"] != "runtime_unavailable", json.dumps(
                    status, indent=2
                )
                source_coverage = status["source_coverage"]
                if source_coverage["observation_complete"]:
                    assert source_coverage["pending"] > 0, json.dumps(status, indent=2)
                else:
                    # A concurrent runtime-status publication may temporarily
                    # make the census freshness unknown. That is explicit and
                    # must never be represented as authoritative zero work.
                    assert source_coverage["pending"] is None
                    assert source_coverage["observation_incomplete_reasons"]
                assert source_coverage["failed"] == 0
                assert status.get("repair") is None, json.dumps(status, indent=2)
                assert status["enrichment_runtime"]["worker_failed"] is False
            time.sleep(0.2)
        logs_while_building = cli_server.debug_logs()
        repair_passes_after = sum(
            1
            for line in logs_while_building.splitlines()
            if repair_pass_log in line and f"table={table} " in line
        )
        # The group may consume one causal wake for each of the two indexes in
        # addition to the two five-second level audits. The regression produced
        # hundreds of no-op passes by promoting every repeated observation to
        # an immediate wake; keep the assertion on that bounded event budget,
        # rather than depending on which side of the sampling boundary the two
        # legitimate activation wakes land.
        repair_pass_delta = repair_passes_after - repair_passes_before
        assert repair_pass_delta <= 4, (
            "periodic startup observation repeatedly promoted known repair "
            f"debt to an immediate wake: delta={repair_pass_delta}\n"
            + "\n".join(
                line
                for line in logs_while_building.splitlines()
                if (
                    (repair_pass_log in line or "provisioned index repair pass" in line)
                    and f"table={table} " in line
                )
            )
        )
        for name, before_count in rebuild_log_counts.items():
            assert (
                logs_while_building.count(
                    f"dense startup artifact rebuild planned index={name} "
                )
                == before_count
            ), (
                f"ordinary generated coverage for {name} was misclassified as "
                "artifact repair"
            )
        embedder_server.release_delay()
        text_status_after_index_create = parse_json(
            cli("index", "get", "--table", table, "--index", "title_body").stdout
        )
        assert (
            text_status_after_index_create["status"]["milestones"]["queryable"][
                "reached"
            ]
            is True
        ), json.dumps(text_status_after_index_create, indent=2)
        image_wait = cli(
            "index",
            "wait",
            "--table",
            table,
            "--index",
            "thumbnail",
            "--until",
            "searchable-artifacts=1",
            "--timeout",
            "20s",
            "--poll-interval",
            "25ms",
            timeout_s=30.0,
            check=False,
            output="auto",
        )
        assert image_wait.returncode == 0, (
            f"{image_wait.stderr}\nindex diagnostics:\n"
            f"{cli('index', 'list', '--table', table, '--output', 'json').stdout}"
        )
        assert (
            "Index thumbnail (embeddings) reached searchable-artifacts=1:"
            in image_wait.stdout
        )
        image_status = parse_json(
            cli("index", "get", "--table", table, "--index", "thumbnail").stdout
        )
        image_coverage = image_status["status"]["source_coverage"]
        assert image_coverage["policy"] == "partial"
        assert image_coverage["total"] == 3
        # The query-visible vector count and asynchronous source census have
        # independent publication points. searchable-artifacts only promises
        # the former; check exact source outcomes after complete readiness below.
        assert image_coverage["failed"] == 0
        assert image_status["status"]["milestones"]["queryable"]["reached"] is True
        assert image_status["status"]["searchable_vectors"] >= 1

        # A source census can settle before replay/publication does. The
        # warning-free query below requires the full readiness milestone,
        # not only one searchable image or completed source decisions.
        def completed_image_coverage() -> dict | None:
            current = parse_json(
                cli("index", "get", "--table", table, "--index", "thumbnail").stdout
            )
            coverage = current["status"]["source_coverage"]
            if (
                coverage["observation_complete"]
                and coverage["complete"]
                and current["status"]["readiness_state"] == "ready"
                and current["status"]["milestones"]["complete"]["reached"]
            ):
                return current
            return None

        completed_image_status = wait_until(
            completed_image_coverage, timeout_s=20.0, interval_s=0.025
        )
        assert completed_image_status is not None, json.dumps(image_status, indent=2)
        completed_image_coverage_status = completed_image_status["status"][
            "source_coverage"
        ]
        assert completed_image_coverage_status["covered"] == 1
        assert completed_image_coverage_status["skipped"] == 2
        assert completed_image_coverage_status["healthy"] is True
        # The query advisory reads the table-wide list projection, while the
        # completion loop above reads the named-index projection. Once the
        # exact source target is settled, neither route may accept a late
        # owner snapshot that forgets classified coverage without a source
        # mutation. Sample several publication cycles to make that authority
        # boundary deterministic rather than relying on the query timing.
        for _ in range(8):
            listed = parse_json(
                cli("index", "list", "--table", table, "--output", "json").stdout
            )
            listed_thumbnail = next(
                item for item in listed if item["config"]["name"] == "thumbnail"
            )["status"]
            listed_coverage = listed_thumbnail["source_coverage"]
            assert listed_coverage["observation_complete"] is True, json.dumps(
                listed_thumbnail, indent=2
            )
            listed_settled = sum(
                int(listed_coverage.get(field) or 0)
                for field in ("covered", "skipped", "failed")
            )
            assert listed_settled == 3, json.dumps(listed_thumbnail, indent=2)
            assert listed_coverage["complete"] is True, json.dumps(
                listed_thumbnail, indent=2
            )
            time.sleep(0.025)
        assert cli_media_server.request_count >= 1, (
            "the image quickstart path did not exercise remoteMedia over HTTP"
        )

        image_query = cli(
            "query",
            "--table",
            table,
            "--semantic-search",
            "map of a country",
            "--indexes",
            "thumbnail",
            "--limit",
            "2",
        )
        assert "warning:" not in image_query.stderr.lower()
        image_hits = parse_json(image_query.stdout)["responses"][0]["hits"]["hits"]
        assert image_hits[0]["_id"] == "doc:alpha"

        assert_cli_indexes_survive_restart(cli, cli_server, table)

        rag = cli(
            "agents",
            "retrieval",
            "--table",
            table,
            "--semantic-search",
            "alpha concept",
            "--indexes",
            "title_body",
            "--prompt",
            "Summarize the alpha document",
            "--fields",
            "body",
            "--limit",
            "1",
            "--reranker",
            json.dumps(
                {
                    "provider": "antfly",
                    "model": "test-reranker",
                    "url": reranker_url,
                    "field": "body",
                }
            ),
            "--pruner",
            json.dumps({"min_score_ratio": 0.01}),
            "--generator",
            json.dumps(
                {
                    "provider": "antfly",
                    "model": "local-generator",
                    "api_url": generator_url,
                    "api_key": "test-key",
                }
            ),
            "--generate",
            "--no-streaming",
            timeout_s=60.0,
        )
        assert_no_unexpected_semantic_warning(rag, "title_body")
        rag_result = parse_json(rag.stdout)
        assert rag_result["status"] == "completed"
        assert rag_result["generation"]
        assert rag_result["hits"], rag_result
        assert rag_result["hits"][0]["_id"] == text_hits[0]["_id"]
    finally:
        embedder_server.release_delay()
        cli("table", "drop", "--table", table, check=False)


def test_cli_index_wait_survives_retry_exhaustion_and_restart(
    cli, cli_server, cli_inference_servers
):
    """Exhaust real provider backoff, then recover without losing index availability."""
    table = f"cli_retry_exhaustion_{time.time_ns()}"
    embedder_url = cli_server.cli_inference_urls["embedder"]
    embedder_server = cli_inference_servers["embedder_server"]
    tiny_png = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9Y9ZlS8AAAAASUVORK5CYII="
    later_wait: subprocess.Popen[str] | None = None

    try:
        cli("table", "create", "--table", table, "--shards", "1")
        for name, template, model in (
            ("title_body", "{{title}} {{body}}", "antfly-embed-v1"),
            (
                "thumbnail",
                "{{#if thumbnail_url}}{{remoteMedia url=thumbnail_url}}{{/if}}",
                "antflydb/clipclap",
            ),
        ):
            cli(
                "index",
                "create",
                "--table",
                table,
                "--index",
                name,
                "--type",
                "embeddings",
                "--coverage-policy",
                "partial",
                "--template",
                template,
                "--embedder",
                json.dumps(
                    {"provider": "antfly", "model": model, "api_url": embedder_url}
                ),
            )
        cli(
            "insert",
            "--table",
            table,
            "--key",
            "doc:healthy",
            "--document",
            json.dumps(
                {
                    "title": "Healthy image",
                    "body": "initial usable image",
                    "thumbnail_url": tiny_png,
                }
            ),
        )
        for name in ("title_body", "thumbnail"):
            cli(
                "index",
                "wait",
                "--table",
                table,
                "--index",
                name,
                "--until",
                "complete",
                "--timeout",
                "20s",
                "--poll-interval",
                "25ms",
                timeout_s=30.0,
                output="auto",
            )

        # A retry-exhausted ClipClap request is a per-source terminal outcome,
        # not a table-wide worker failure. This is the production quickstart
        # edge: the text and image indexes share one resident enrichment owner
        # while the thumbnail provider repeatedly returns 503.
        embedder_server.arm_transient_embedding_failures("antflydb/clipclap")
        insert_started = time.monotonic()
        cli(
            "insert",
            "--table",
            table,
            "--key",
            "doc:image-broken",
            "--document",
            json.dumps(
                {
                    "title": "Broken image",
                    "body": "source-specific image failure",
                    "thumbnail_url": tiny_png,
                }
            ),
        )
        assert time.monotonic() - insert_started < 5.0, (
            "the default point-mutation barrier waited for generated indexing"
        )

        def isolated_failure_is_settled() -> dict | None:
            status = parse_json(
                cli("index", "get", "--table", table, "--index", "thumbnail").stdout
            )["status"]
            if status["source_coverage"]["failed"] >= 1:
                return status
            return None

        retry_started = time.monotonic()
        settled_failure = wait_until(
            isolated_failure_is_settled,
            timeout_s=TRANSIENT_EMBEDDING_SETTLE_TIMEOUT_S,
            interval_s=0.05,
        )
        retry_elapsed = time.monotonic() - retry_started
        retry_requests = embedder_server.transient_embedding_requests
        assert settled_failure is not None, (
            f"ClipClap failure did not settle after {retry_elapsed:.2f}s; "
            f"provider_requests={retry_requests}\n"
            + cli("index", "get", "--table", table, "--index", "thumbnail").stdout
        )
        print(
            f"ClipClap retries settled after {retry_elapsed:.2f}s "
            f"({retry_requests} provider requests)"
        )
        embedder_server.release_transient_embedding_failures()
        assert embedder_server.transient_embedding_requests > 1
        assert settled_failure["enrichment_runtime"]["worker_failed"] is False
        text_after_media_failure = parse_json(
            cli("index", "get", "--table", table, "--index", "title_body").stdout
        )["status"]
        assert text_after_media_failure["milestones"]["queryable"]["reached"] is True
        assert text_after_media_failure["enrichment_runtime"]["worker_failed"] is False

        # Hold a later healthy request open so the CLI observes and waits
        # through the exact degraded-but-progressing boundary.
        embedder_server.arm_delay()
        cli(
            "insert",
            "--table",
            table,
            "--key",
            "doc:image-later",
            "--document",
            json.dumps(
                {
                    "title": "Later image",
                    "body": "later usable image",
                    "thumbnail_url": tiny_png,
                }
            ),
        )
        assert embedder_server.wait_for_embedding_request(10.0)
        assert embedder_server.embedding_delay_blocked, (
            "the default point-mutation barrier inherited provider latency"
        )

        def isolated_failure_is_pending() -> dict | None:
            status = parse_json(
                cli("index", "get", "--table", table, "--index", "thumbnail").stdout
            )["status"]
            coverage = status["source_coverage"]
            if (
                coverage["observation_complete"]
                and coverage["failed"] >= 1
                and coverage["pending"] is not None
                and coverage["pending"] >= 1
                and status["readiness_state"] == "queryable_partial"
                and status["searchable_vectors"] == 1
            ):
                return status
            return None

        pending_status = wait_until(
            isolated_failure_is_pending, timeout_s=10.0, interval_s=0.025
        )
        assert pending_status is not None, cli(
            "index", "get", "--table", table, "--index", "thumbnail"
        ).stdout

        binary = resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
        )
        wait_env = os.environ.copy()
        wait_env["ANTFLY_URL"] = cli_server.url
        wait_env["ANTFLY_AGENT_MODE"] = "0"
        later_wait = subprocess.Popen(
            [
                binary,
                "index",
                "wait",
                "--table",
                table,
                "--index",
                "thumbnail",
                "--until",
                "searchable-artifacts=2",
                "--timeout",
                "20s",
                "--poll-interval",
                "25ms",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=wait_env,
        )
        time.sleep(0.15)
        assert later_wait.poll() is None, (
            "index wait treated an isolated source failure as terminal while "
            f"later work remained: {later_wait.communicate(timeout=1.0)}"
        )
        embedder_server.release_delay()
        later_stdout, later_stderr = later_wait.communicate(timeout=30.0)
        assert later_wait.returncode == 0, (
            f"stdout: {later_stdout}\nstderr: {later_stderr}\n"
            f"pending status: {json.dumps(pending_status, indent=2)}"
        )
        assert (
            "Index thumbnail (embeddings) reached searchable-artifacts=2:"
            in later_stdout
        )

        assert_cli_indexes_survive_restart(cli, cli_server, table)
    finally:
        embedder_server.release_delay()
        embedder_server.release_transient_embedding_failures()
        if later_wait is not None and later_wait.poll() is None:
            later_wait.terminate()
            try:
                later_wait.communicate(timeout=5.0)
            except subprocess.TimeoutExpired:
                later_wait.kill()
                later_wait.communicate(timeout=5.0)
        cli("table", "drop", "--table", table, check=False)


# ---------------------------------------------------------------------------
# Insert + Lookup + Delete
# ---------------------------------------------------------------------------


def test_insert_lookup_delete(cli):
    table = f"cli_crud_{int(time.time() * 1000)}"

    cli("table", "create", "--table", table, "--shards", "1")

    # insert
    doc = json.dumps({"title": "Hello", "body": "world"})
    cli("insert", "--table", table, "--key", "doc1", "--document", doc)

    # lookup
    def lookup_succeeds() -> dict | None:
        r = cli("lookup", "--table", table, "--key", "doc1", check=False)
        if r.returncode != 0:
            return None
        try:
            data = parse_json(r.stdout)
        except json.JSONDecodeError:
            return None
        if not data:
            return None
        return data

    result = wait_until(lookup_succeeds, timeout_s=10.0, interval_s=0.25)
    assert result is not None
    assert result["title"] == "Hello"
    assert result["body"] == "world"

    # delete
    cli("delete", "--table", table, "--key", "doc1")

    # verify gone
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        r = cli("lookup", "--table", table, "--key", "doc1", check=False)
        if r.returncode != 0 or not r.stdout.strip():
            break
        time.sleep(0.25)

    # cleanup
    cli("table", "drop", "--table", table)


@pytest.mark.parametrize(
    "args",
    [
        (
            "insert",
            "--table",
            "docs",
            "--key",
            "doc:a",
            "--document",
            "{}",
            "--typo",
            "value",
        ),
        ("delete", "--table", "docs", "--key", "doc:a", "--typo", "value"),
        ("lookup", "--table", "docs", "--key", "doc:a", "--typo", "value"),
        ("artifact", "list", "--table", "docs", "--typo", "value"),
        (
            "agents",
            "query-builder",
            "--intent",
            "find documents",
            "--generator",
            '{"provider":"openai","model":"test"}',
            "--typo",
            "value",
        ),
    ],
)
def test_client_commands_reject_unknown_options_before_network_work(cli, args):
    result = cli(*args, check=False)
    assert result.returncode != 0
    assert "unknown" in result.stderr.lower()


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (
            ("load", "--table", "docs", "--file", "missing.jsonl", "--checkpoint"),
            "--checkpoint requires a value",
        ),
        (
            ("load", "--table", "docs", "-t", "other", "--file", "missing.jsonl"),
            "-t may only be provided once",
        ),
        (
            (
                "load",
                "--table",
                "docs",
                "--file",
                "missing.jsonl",
                "--checkpoint",
                "state",
                "--no-checkpoint",
            ),
            "--checkpoint cannot be used with --no-checkpoint",
        ),
    ],
)
def test_load_rejects_missing_duplicate_and_conflicting_options_before_io(
    cli, args, message
):
    result = cli(*args, check=False)
    assert result.returncode != 0
    assert message in result.stderr


def test_semantic_query_requires_table_before_network_work(cli):
    result = cli("query", "--semantic-search", "alpha", check=False)
    assert result.returncode != 0
    assert "--table is required" in result.stderr


def test_semantic_preflight_reports_missing_selected_index(cli):
    table = f"cli_missing_semantic_{time.time_ns()}"
    try:
        cli("table", "create", "--table", table, "--shards", "1")
        missing = cli(
            "query",
            "--table",
            table,
            "--semantic-search",
            "alpha",
            "--indexes",
            "missing_dense",
            check=False,
        )
        assert missing.returncode != 0
        assert (
            f"selected semantic index missing_dense was not found on table {table}"
            in missing.stderr
        )

        wrong_type = cli(
            "query",
            "--table",
            table,
            "--semantic-search",
            "alpha",
            "--indexes",
            "full_text_index_v0",
            check=False,
        )
        assert wrong_type.returncode != 0
        assert (
            "selected semantic index full_text_index_v0 is type full_text, not embeddings"
            in wrong_type.stderr
        )

        none_available = cli(
            "query",
            "--table",
            table,
            "--semantic-search",
            "alpha",
            check=False,
        )
        assert none_available.returncode != 0
        assert (
            f"table {table} has no embeddings indexes available for semantic search"
            in none_available.stderr
        )
    finally:
        cli("table", "drop", "--table", table, check=False)


# ---------------------------------------------------------------------------
# Query (full-text search via CLI)
# ---------------------------------------------------------------------------


def test_query_full_text_search(cli):
    table = f"cli_query_{int(time.time() * 1000)}"

    cli("table", "create", "--table", table, "--shards", "1")

    for key, body in [
        ("alpha", json.dumps({"content": "alpha retrieval architecture"})),
        ("beta", json.dumps({"content": "beta unrelated noise"})),
    ]:
        cli("insert", "--table", table, "--key", key, "--value", body)

    def query_hits() -> dict | None:
        r = cli(
            "query",
            "--table",
            table,
            "--full-text-search",
            "content:alpha",
            "--limit",
            "5",
            check=False,
        )
        if r.returncode != 0:
            return None
        try:
            data = parse_json(r.stdout)
        except json.JSONDecodeError:
            return None
        responses = data.get("responses", [])
        if not responses:
            return None
        hits = responses[0].get("hits", {}).get("hits", [])
        if not hits:
            return None
        return data

    result = wait_until(query_hits, timeout_s=15.0, interval_s=0.5)
    assert result is not None
    responses = result["responses"]
    hits = responses[0]["hits"]["hits"]
    assert hits[0]["_id"] == "alpha"

    cli("table", "drop", "--table", table)


# ---------------------------------------------------------------------------
# Internal metadata status
# ---------------------------------------------------------------------------


def test_internal_metadata_status(cli):
    result = cli("internal", "metadata", "status")
    status = parse_json(result.stdout)
    assert isinstance(status, dict)


def test_catalog_cli_keeps_scope_separate_from_literal_table_name(cli):
    database = f"cli_catalog_{time.time_ns()}"
    table = "sales/archive.v1"
    cli("database", "create", database)
    scope = ("--database", database, "--namespace", "public")
    cli("table", "create", "--table", table, "--shards", "1", *scope)
    cli("table", "create", "--table", table, "--shards", "1")
    try:
        scoped = parse_json(cli("table", "get", "--table", table, *scope).stdout)
        literal = parse_json(cli("table", "get", "--table", table).stdout)
        assert scoped["table_id"] != literal["table_id"]
        cli(
            "insert",
            "--table",
            table,
            "--key",
            "row",
            "--document",
            '{"scope":"selected"}',
            *scope,
        )
        document = wait_until(
            lambda: parse_json(
                cli("lookup", "--table", table, "--key", "row", *scope).stdout
            ),
            timeout_s=10,
            interval_s=0.1,
        )
        assert document["scope"] == "selected"
        assert [
            item["name"]
            for item in parse_json(
                cli("table", "list", "--output", "json", *scope).stdout
            )
        ] == [table]
    finally:
        cli("table", "drop", "--table", table, *scope)
        cli("table", "drop", "--table", table)
        cli("database", "drop", database)
