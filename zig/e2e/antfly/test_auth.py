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

from __future__ import annotations

import base64
import json
import math
import os
import re
import signal
import subprocess
import tempfile
import threading
import time
from contextlib import ExitStack, closing
from pathlib import Path
from urllib.parse import urlencode

import pytest
import requests
from catalog_mutations import create_catalog_table
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    E2E_BACKUP_CONNECTION,
    StatefulAntflyServer,
    _read_log_tail,
    _standalone_stateful_command,
    antfly_public_api_url,
    lookup_key_path,
    maybe_preserve_tempdir,
    raise_if_server_process_exited,
    raise_request_error_with_logs,
    resolve_binary_path,
    wait_for_server,
)
from port_reservations import LoopbackPortReservations, find_free_port

AUTH_PUBLIC_API_ROOT = "/auth/v1"
AUTH_STARTUP_TIMEOUT_SECONDS = 30.0
AUTH_SETUP_RETRY_TIMEOUT_SECONDS = 30.0


def _basic_auth(username: str, password: str) -> str:
    raw = f"{username}:{password}".encode()
    return "Basic " + base64.b64encode(raw).decode("ascii")


def _wait_for_auth_server(url: str, timeout: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            resp = requests.get(f"{url}/status", timeout=2)
            if resp.status_code in (200, 401):
                return True
        except requests.ConnectionError:
            pass
        time.sleep(0.25)
    return False


def _wait_for_admin_auth(
    auth_url: str, timeout: float = AUTH_STARTUP_TIMEOUT_SECONDS
) -> bool:
    deadline = time.monotonic() + timeout
    session = requests.Session()
    session.headers["Connection"] = "close"
    session.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    while time.monotonic() < deadline:
        try:
            # Password verification in a Debug build can exceed two seconds.
            # Give one verification the remaining setup budget; repeatedly
            # timing it out only starts more expensive verification work.
            request_timeout = max(0.1, deadline - time.monotonic())
            response = session.get(f"{auth_url}/me", timeout=request_timeout)
            if (
                response.status_code == 200
                and response.json().get("username") == "admin"
            ):
                return True
        except (ValueError, requests.RequestException):
            pass
        time.sleep(0.25)
    return False


def _wait_until(predicate, timeout: float = 30.0, interval: float = 0.25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return None


def _try_lookup(api: AuthApi, table_name: str, key: str):
    try:
        return api.lookup_key(table_name, key)
    except requests.HTTPError as err:
        if err.response is not None and err.response.status_code == 404:
            return None
        raise
    except requests.RequestException:
        return None


class AuthApi:
    def __init__(
        self, base_url: str, server_ref: StandaloneAuthServer | SplitAuthServer
    ):
        self.url = base_url.rstrip("/")
        self.auth_url = self._auth_url_from_db_url(self.url)
        self.s = requests.Session()
        self.s.headers["Content-Type"] = "application/json"
        self.s.headers["Connection"] = "close"
        self._server = server_ref
        self._request_lock = threading.Lock()

    @staticmethod
    def _auth_url_from_db_url(db_url: str) -> str:
        rootless = db_url.removesuffix("/db/v1")
        return f"{rootless}{AUTH_PUBLIC_API_ROOT}"

    def _url_for(self, path: str) -> str:
        if path == AUTH_PUBLIC_API_ROOT:
            return self.auth_url
        if path.startswith(f"{AUTH_PUBLIC_API_ROOT}/"):
            return f"{self.auth_url}{path[len(AUTH_PUBLIC_API_ROOT) :]}"
        return f"{self.url}{path}"

    def _check(self, response: requests.Response):
        if response.status_code >= 400:
            logs = self._server.debug_logs().strip()
            body = response.text.strip()
            if logs:
                raise requests.HTTPError(
                    f"{response.status_code} {response.reason} for url: {response.url} body={body}\nserver logs:\n{logs}",
                    response=response,
                )
            raise requests.HTTPError(
                f"{response.status_code} {response.reason} for url: {response.url} body={body}",
                response=response,
            )
        if not response.content:
            return {}
        return response.json()

    def get(self, path: str):
        deadline = time.monotonic() + 5.0
        with self._request_lock:
            while True:
                raise_if_server_process_exited(self._server)
                try:
                    response = self.s.get(self._url_for(path), timeout=30)
                    break
                except requests.RequestException as err:
                    if time.monotonic() >= deadline:
                        raise_request_error_with_logs(err, self._server)
                    time.sleep(0.1)
            return self._check(response)

    def post(self, path: str, payload: dict):
        with self._request_lock:
            raise_if_server_process_exited(self._server)
            try:
                response = self.s.post(self._url_for(path), json=payload, timeout=30)
            except requests.RequestException as err:
                raise_request_error_with_logs(err, self._server)
            return self._check(response)

    def put(self, path: str, payload: dict):
        with self._request_lock:
            raise_if_server_process_exited(self._server)
            try:
                response = self.s.put(self._url_for(path), json=payload, timeout=30)
            except requests.RequestException as err:
                raise_request_error_with_logs(err, self._server)
            return self._check(response)

    def delete(self, path: str):
        with self._request_lock:
            raise_if_server_process_exited(self._server)
            try:
                response = self.s.delete(self._url_for(path), timeout=30)
            except requests.RequestException as err:
                raise_request_error_with_logs(err, self._server)
            return self._check(response)

    def request_raw(self, method: str, path: str, **kwargs) -> requests.Response:
        """Issue a request whose non-2xx response is part of the assertion contract."""
        with self._request_lock:
            raise_if_server_process_exited(self._server)
            try:
                return self.s.request(method, self._url_for(path), **kwargs)
            except requests.RequestException as err:
                raise_request_error_with_logs(err, self._server)

    def create_table(self, table_name: str, payload: dict | None = None):
        return self.create_table_at(f"/tables/{table_name}", payload)

    def create_table_at(self, path: str, payload: dict | None = None):
        with self._request_lock:
            raise_if_server_process_exited(self._server)
            try:
                response = create_catalog_table(
                    self.s,
                    self._url_for(path),
                    payload or {"num_shards": 1},
                    timeout_s=AUTH_SETUP_RETRY_TIMEOUT_SECONDS,
                )
            except requests.RequestException as err:
                raise_request_error_with_logs(err, self._server)
            return self._check(response)

    def batch_write(self, table_name: str, payload: dict):
        return self.post(f"/tables/{table_name}/batch", payload)

    def lookup_key(self, table_name: str, key: str):
        return self.get(lookup_key_path(table_name, key))

    def scan_keys(self, table_name: str, payload: dict) -> list[dict]:
        raise_if_server_process_exited(self._server)
        response = self.s.post(
            f"{self.url}/tables/{table_name}/documents", json=payload, timeout=30
        )
        if response.status_code >= 400:
            self._check(response)
        if not response.content:
            return []
        return [json.loads(line) for line in response.text.splitlines() if line.strip()]


class StandaloneAuthServer:
    def __init__(
        self,
        binary: str,
        host: str,
        port: int,
        *,
        storage_engine: str | None = None,
        file_keyring: Path | None = None,
        root_parent: Path | None = None,
        oauth: dict | list[dict] | None = None,
        identity: dict | list[dict] | None = None,
        pgwire_port: int | None = None,
    ):
        with ExitStack() as setup:
            self.port_reservations = LoopbackPortReservations(host)
            setup.callback(self.port_reservations.close)
            port = self.port_reservations.reserve_requested(port)
            self.url = f"http://{host}:{port}"
            self.api_url = antfly_public_api_url(self.url)
            self.tempdir = tempfile.TemporaryDirectory(
                prefix="antfly-zig-auth-e2e-", dir=root_parent
            )
            setup.callback(self.tempdir.cleanup)
            root = Path(self.tempdir.name)
            self.root = root
            self.log_path = root / "server.log"
            self.log_file = setup.enter_context(self.log_path.open("w"))
            command = _standalone_stateful_command(
                binary, host=host, port=port, root=root, pgwire_port=pgwire_port
            )
            command.extend(["--auth", "true"])
            if oauth is not None:
                secrets = root / "oauth-secrets.json"
                secrets.write_text(
                    json.dumps(
                        {
                            "secrets": [
                                *(
                                    [
                                        {
                                            "key": "antfly.identity.config",
                                            "value": json.dumps(identity),
                                        }
                                    ]
                                    if identity is not None
                                    else []
                                ),
                                {
                                    "key": "antfly.oauth.config",
                                    "value": json.dumps(oauth),
                                },
                                {
                                    "key": "antfly.trusted_principal.secret",
                                    "value": os.urandom(32).hex(),
                                },
                                {
                                    "key": "antfly.trusted_principal.issuer",
                                    "value": "test-gateway",
                                },
                            ]
                        }
                    )
                )
                command.extend(["--secret-store-path", str(secrets)])
            if storage_engine is not None:
                command.extend(["--storage-engine", storage_engine])
                if storage_engine == "lite":
                    command.extend(["--storage-path", str(root / "db.aflite")])
            if file_keyring is not None:
                command.extend(["--file-keyring", str(file_keyring)])
            self.command = tuple(command)
            self.proc: subprocess.Popen[str] | None = None
            setup.pop_all()
        try:
            self.proc = self.port_reservations.handoff_to(
                (port,),
                lambda: subprocess.Popen(
                    command,
                    env={
                        **os.environ,
                        "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
                    },
                    stdout=self.log_file,
                    stderr=subprocess.STDOUT,
                    cwd=root,
                ),
            )
        except BaseException:
            self.stop()
            raise
        if not wait_for_server(
            self.api_url, allow_unauthorized=True, processes=[("server", self.proc)]
        ):
            out = self.debug_logs()
            self.stop()
            raise RuntimeError(
                f"Auth standalone failed to start at {self.api_url}\n{out}"
            )
        self.metadata_admin_url = self._poll_metadata_admin_url()
        if not _wait_for_admin_auth(AuthApi._auth_url_from_db_url(self.api_url)):
            out = self.debug_logs()
            self.stop()
            raise RuntimeError(
                f"Auth standalone failed to initialize admin auth at {self.api_url}\n{out}"
            )

    def debug_logs(self) -> str:
        self.log_file.flush()
        return _read_log_tail(self.log_path)

    def restart(self) -> None:
        """Crash and reopen the same owned database without removing its root."""
        assert self.proc is not None
        self.proc.kill()
        self.proc.wait(timeout=10)
        self.proc = subprocess.Popen(
            self.command,
            env={
                **os.environ,
                "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
            },
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            cwd=self.root,
        )
        if not wait_for_server(
            self.api_url, allow_unauthorized=True, processes=[("server", self.proc)]
        ):
            raise RuntimeError(f"Auth standalone restart failed\n{self.debug_logs()}")
        if not _wait_for_admin_auth(AuthApi._auth_url_from_db_url(self.api_url)):
            raise RuntimeError(
                f"Auth standalone restart authentication failed\n{self.debug_logs()}"
            )

    def _poll_metadata_admin_url(self) -> str:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            logs = _read_log_tail(self.log_path)
            matches = re.findall(
                r"(?:standalone )?metadata admin api listening on (http://[^\s]+)", logs
            )
            if matches:
                return matches[-1].rstrip("/")
            time.sleep(0.1)
        return ""

    def stop(self) -> None:
        self.port_reservations.close()
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.log_file.close()
        if not maybe_preserve_tempdir(self.tempdir):
            self.tempdir.cleanup()


class SplitAuthServer:
    def __init__(
        self, binary: str, host: str, port: int, *, root_parent: Path | None = None
    ):
        self._server = StatefulAntflyServer(
            binary, host, port, auth_enabled=True, root_parent=root_parent
        )
        self.url = self._server.url
        self.api_url = self._server.api_url
        if not _wait_for_admin_auth(AuthApi._auth_url_from_db_url(self.api_url)):
            out = self.debug_logs()
            self.stop()
            raise RuntimeError(
                f"Stateful auth server failed to initialize admin auth at {self.api_url}\n{out}"
            )

    def debug_logs(self) -> str:
        return self._server.debug_logs()

    def restart(self) -> None:
        self._server.restart()
        if not _wait_for_admin_auth(AuthApi._auth_url_from_db_url(self.api_url)):
            raise RuntimeError(self.debug_logs())

    def stop(self) -> None:
        self._server.stop()


@pytest.fixture
def auth_api():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"antfly binary not found: {binary}")
    if Path(binary).name != "antfly":
        pytest.skip("auth parity requires the unified antfly CLI")

    port = find_free_port()
    server = StandaloneAuthServer(binary, "127.0.0.1", port)
    try:
        yield AuthApi(server.api_url, server)
    finally:
        server.stop()


@pytest.fixture
def stateful_auth_api():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"antfly binary not found: {binary}")
    if Path(binary).name != "antfly":
        pytest.skip("auth parity requires the unified antfly CLI")

    port = find_free_port()
    server = SplitAuthServer(binary, "127.0.0.1", port)
    try:
        yield AuthApi(server.api_url, server)
    finally:
        server.stop()


def test_standalone_auth_uses_configured_admin_password(auth_api: AuthApi):
    rejected = auth_api.s.get(
        f"{auth_api.auth_url}/me",
        headers={"Authorization": _basic_auth("admin", "admin")},
        timeout=30,
    )
    assert rejected.status_code == 401
    response = auth_api.s.get(f"{auth_api.url}/status", timeout=30)
    assert response.status_code == 401

    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    me = auth_api.get("/auth/v1/me")
    assert me["username"] == "admin"
    assert any(
        permission["resource_type"] == "*"
        and permission["resource"] == "*"
        and permission["type"] == "admin"
        for permission in me["permissions"]
    )


def test_standalone_auth_user_and_api_key_flow(auth_api: AuthApi):
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)

    created = auth_api.post(
        "/auth/v1/users/alice",
        {
            "password": "secret",
            "initial_policies": [
                {
                    "resource": "docs",
                    "resource_type": "table",
                    "type": "read",
                }
            ],
        },
    )
    assert created["username"] == "alice"
    assert "password_hash" not in created
    assert "password_hash" not in auth_api.get("/auth/v1/users/alice")

    row_filter = auth_api.put(
        "/auth/v1/users/alice/row-filters/docs", {"term": {"tier": "gold"}}
    )
    assert row_filter["table"] == "docs"
    assert row_filter["filter"]["term"]["tier"] == "gold"

    api_key = auth_api.post("/auth/v1/users/alice/api-keys", {"name": "ci"})
    assert api_key["username"] == "alice"
    assert api_key["key_secret"]
    assert api_key["encoded"]

    subjects = auth_api.get("/auth/v1/subjects")
    assert any(
        subject["subject"] == "alice" and subject["kind"] == "user"
        for subject in subjects
    )

    auth_api.s.headers["Authorization"] = f"Bearer {api_key['encoded']}"
    me = auth_api.get("/auth/v1/me")
    assert me["username"] == "alice"
    assert any(
        permission["resource_type"] == "table"
        and permission["resource"] == "docs"
        and permission["type"] == "read"
        for permission in me["permissions"]
    )


def test_research_jobs_recheck_credential_and_row_scope(auth_api: AuthApi):
    admin = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    reader = _basic_auth("researcher", "reader-password")
    user = "/auth/v1/users/researcher"
    auth_api.s.headers["Authorization"] = admin
    auth_api.post(
        user,
        {
            "password": "reader-password",
            "initial_policies": [
                {"resource": "docs", "resource_type": "table", "type": "read"}
            ],
        },
    )
    other = auth_api.post(f"{user}/api-keys", {"name": "same-owner"})
    marker = "restricted research checkpoint"
    jobs = "/agents/research/jobs"
    auth_api.s.headers["Authorization"] = reader
    created = auth_api.post(
        jobs,
        {
            "request": {
                "query": marker,
                "queries": [{"table": "docs"}],
                "generator": {
                    "provider": "ollama",
                    "model": "unused",
                    "url": "http://127.0.0.1:1",
                },
            },
            "advance": 0,
        },
    )
    path = f"{jobs}/{created['job_id']}"
    assert auth_api.get(path)["query"] == marker

    def denied(method, suffix=""):
        response = auth_api.request_raw(method, path + suffix, timeout=10)
        assert response.status_code == 404, response.text
        assert marker not in response.text

    # An API key must not inherit its owner's password-session results.
    auth_api.s.headers["Authorization"] = f"Bearer {other['encoded']}"
    denied("GET")
    auth_api.s.headers["Authorization"] = admin
    auth_api.put(f"{user}/row-filters/docs", {"term": {"team": "sales"}})
    auth_api.s.headers["Authorization"] = reader
    denied("GET")
    denied("POST", "/advance")
    denied("POST", "/cancel")

    # Once the original scope is restored, the job is still untouched.
    auth_api.s.headers["Authorization"] = admin
    auth_api.delete(f"{user}/row-filters/docs")
    auth_api.s.headers["Authorization"] = reader
    assert auth_api.get(path)["query"] == marker
    assert auth_api.post(f"{path}/cancel", {})["cancel_requested"] is True


def test_authenticated_cli_backup_restore(auth_api: AuthApi, tmp_path: Path):
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    token = auth_api.post("/auth/v1/users/admin/api-keys", {"name": "archive"})[
        "encoded"
    ]
    auth_api.create_table(
        "archive_test",
        {
            "num_shards": 1,
            "schema": {
                "default_type": "doc",
                "document_schemas": {
                    "doc": {
                        "schema": {
                            "type": "object",
                            "properties": {"body": {"type": "text"}},
                        }
                    }
                },
            },
        },
    )
    auth_api.batch_write(
        "archive_test",
        {"inserts": {"a": {"body": "original"}}, "sync_level": "full_index"},
    )
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    archive = tmp_path / "archive"
    archive.mkdir()
    args = [
        "--tables",
        "archive_test",
        "--backup-id",
        "scheduled",
        "--connection",
        E2E_BACKUP_CONNECTION,
        "--location",
        archive.as_uri(),
    ]
    env = {
        **os.environ,
        "ANTFLY_URL": auth_api.url.removesuffix("/db/v1"),
        "ANTFLY_TOKEN": token,
    }
    for name in ("ANTFLY_USERNAME", "ANTFLY_PASSWORD"):
        env.pop(name, None)
    rejected = subprocess.run(
        [binary, "backup", *args],
        env={**env, "ANTFLY_TOKEN": "invalid"},
        check=False,
        capture_output=True,
        timeout=30,
    )
    assert rejected.returncode != 0
    subprocess.run([binary, "backup", *args], env=env, check=True, timeout=90)
    auth_api.batch_write(
        "archive_test",
        {"inserts": {"a": {"body": "changed"}}, "sync_level": "full_index"},
    )
    assert auth_api.lookup_key("archive_test", "a")["body"] == "changed"
    subprocess.run(
        [binary, "restore", *args, "--mode", "overwrite", "--wait"],
        env=env,
        check=True,
        timeout=90,
    )
    assert auth_api.lookup_key("archive_test", "a")["body"] == "original"


def test_v04_request_spellings(auth_api: AuthApi):
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    for field, value in (
        ("ttl_field", "created"),
        ("ttl_duration_ns", 10),
        ("ttl_duration", "1d"),
    ):
        response = auth_api.s.post(
            f"{auth_api.url}/tables/ttl_test",
            json={"schema": {field: value}},
            timeout=10,
        )
        assert response.status_code == 400, response.text
    auth_api.create_table(
        "ttl_test", {"num_shards": 1, "schema": {"ttl": {"duration": "1d"}}}
    )
    assert auth_api.get("/tables/ttl_test")["schema"]["ttl"]["duration"] == "1d"
    path = f"{auth_api.url}/tables/ttl_test/indexes"
    for field in (
        "query_input_type",
        "document_input_type",
        "query_instruction",
        "input_type",
    ):
        response = auth_api.s.post(
            f"{path}/vectors",
            json={
                "type": "embeddings",
                "dimension": 3,
                "embedder": {"provider": "cohere", "model": "embed-v4.0", field: "old"},
            },
            timeout=10,
        )
        assert response.status_code == 400, response.text
        assert "embedder.retrieval" in response.text, response.text
    decision = {
        "version": "v1",
        "decider": {
            "decision_method": "embedding_similarity",
            "embedder": "dense",
            "embedding_options": {"dimensions": 3},
        },
        "embedders": {
            "dense": {
                "provider": "cohere",
                "model": "embed-v4.0",
                "dimensions": 3,
                "input_type": "classification",
            }
        },
        "questions": [
            {
                "name": "route",
                "type": "choice",
                "instructions": "Choose.",
                "choices": [{"value": "a"}, {"value": "b"}],
            }
        ],
    }
    endpoint = f"{auth_api.url}/tables/ttl_test/artifacts/route/enrichment"
    recipe = {
        "kind": "asset",
        "field": "body",
        "content_type": "application/json",
        "producer": {"type": "decision", "config": decision},
    }
    response = auth_api.s.put(endpoint, json=recipe, timeout=10)
    assert response.status_code == 400, response.text
    assert "embedder.retrieval" in response.text, response.text
    dense = decision["embedders"]["dense"]
    role = dense.pop("input_type")
    dense["retrieval"] = {"query_input_type": role, "document_input_type": role}
    response = auth_api.s.put(endpoint, json=recipe, timeout=10)
    assert response.ok, response.text
    for field in ("embedding_name", "source_artifact_name"):
        response = auth_api.s.post(
            f"{path}/vectors",
            json={"type": "embeddings", "dimension": 3, field: "old"},
            timeout=10,
        )
        assert response.status_code == 400, response.text
    response = auth_api.s.post(
        f"{path}/edges", json={"type": "graph", "ttl_duration": "1d"}, timeout=10
    )
    assert response.status_code == 400, response.text
    auth_api.post(
        "/tables/ttl_test/indexes/edges", {"type": "graph", "ttl": {"duration": "1d"}}
    )
    assert (
        auth_api.get("/tables/ttl_test/indexes/edges")["config"]["ttl"]["duration"]
        == "1d"
    )
    for step in ("classification", "generation", "followup", "confidence"):
        response = auth_api.s.post(
            f"{auth_api.url}/agents/retrieval",
            json={
                "query": "find docs",
                "stream": False,
                "steps": {step: {"enabled": False}},
                "queries": [
                    {
                        "table": "ttl_test",
                        "full_text_search": {"match": "docs", "field": "body"},
                    }
                ],
            },
            timeout=10,
        )
        assert response.status_code == 400, (step, response.text)


def test_service_credential_query_timing(auth_api: AuthApi):
    """Set ANTFLY_AUTH_SAMPLES to qualify a release build with paired requests."""
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    auth_api.create_table("docs")
    auth_api.batch_write(
        "docs",
        {
            "inserts": {"allowed": {"tier": "gold"}, "hidden": {"tier": "silver"}},
            "sync_level": "full_index",
        },
    )
    read_docs = {"resource_type": "table", "resource": "docs", "type": "read"}
    auth_api.post(
        "/auth/v1/users/reader",
        {"password": "reader", "initial_policies": [read_docs]},
    )
    auth_api.put("/auth/v1/users/reader/row-filters/docs", {"term": {"tier": "gold"}})
    key = auth_api.post(
        "/auth/v1/users/reader/api-keys",
        {"name": "benchmark", "permissions": [read_docs]},
    )
    credentials = [
        ("basic", _basic_auth("reader", "reader")),
        ("api_key", f"Bearer {key['encoded']}"),
    ]
    query = {"full_text_search": {"match_all": {}}, "limit": 2}
    samples = int(os.environ.get("ANTFLY_AUTH_SAMPLES", "1"))
    assert samples >= 1
    durations = {
        name: {"auth_ms": [], "query_ms": [], "client_ms": []}
        for name, _ in credentials
    }
    for trial in range(samples + 1):
        for name, credential in (
            credentials if trial % 2 == 0 else reversed(credentials)
        ):
            headers = {"Authorization": credential}
            if trial:
                headers["X-Antfly-Server-Timing"] = "1"
            start = time.perf_counter_ns()
            response = auth_api.request_raw(
                "POST", "/tables/docs/query", headers=headers, json=query, timeout=30
            )
            client_ms = (time.perf_counter_ns() - start) / 1e6
            response.raise_for_status()
            result = response.json()["responses"][0]
            assert [hit["_id"] for hit in result["hits"]["hits"]] == ["allowed"]
            timing = response.headers.get("Server-Timing")
            if trial == 0:  # Warm each credential and check the default response.
                assert timing is None
                continue
            match = re.fullmatch(r"auth;dur=(\d+\.\d{3})", timing or "")
            assert match, timing
            durations[name]["auth_ms"].append(float(match[1]))
            durations[name]["query_ms"].append(result["took"])
            durations[name]["client_ms"].append(client_ms)

    # Invalid credentials must not expose a verifier timing.
    rejected = auth_api.request_raw(
        "POST",
        "/tables/docs/query",
        json=query,
        timeout=30,
        headers={
            "Authorization": _basic_auth("reader", "wrong"),
            "X-Antfly-Server-Timing": "1",
        },
    )
    assert rejected.status_code == 401
    assert "Server-Timing" not in rejected.headers

    if samples > 1:
        for name, phases in durations.items():
            for phase, values in phases.items():
                values.sort()
                p50 = values[math.ceil(samples * 0.50) - 1]
                p95 = values[math.ceil(samples * 0.95) - 1]
                print(f"{name} {phase} n={samples} p50={p50:.3f} p95={p95:.3f}")


def test_standalone_auth_api_keys_follow_owner_permissions(auth_api: AuthApi):
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    auth_api.create_table("docs")
    auth_api.batch_write(
        "docs",
        {
            "inserts": {
                "doc-1": {
                    "title": "hello",
                    "body": "world",
                }
            },
            "sync_level": "full_index",
        },
    )

    auth_api.post("/auth/v1/users/alice", {"password": "password123"})
    auth_api.post(
        "/auth/v1/users/alice/permissions",
        {
            "resource": "*",
            "resource_type": "table",
            "type": "read",
        },
    )
    auth_api.post(
        "/auth/v1/users/alice/permissions",
        {
            "resource": "docs",
            "resource_type": "table",
            "type": "write",
        },
    )

    full_key = auth_api.post(
        "/auth/v1/users/alice/api-keys", {"name": "full-access key"}
    )
    assert full_key["username"] == "alice"
    assert full_key["encoded"]

    auth_api.s.headers["Authorization"] = f"ApiKey {full_key['encoded']}"
    assert auth_api.get("/status")["auth_enabled"] is True
    tables = auth_api.get("/tables")
    assert any(table["name"] == "docs" for table in tables)

    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    read_only_key = auth_api.post(
        "/auth/v1/users/alice/api-keys",
        {
            "name": "read-only key",
            "permissions": [
                {
                    "resource": "docs",
                    "resource_type": "table",
                    "type": "read",
                }
            ],
        },
    )
    assert len(read_only_key["permissions"]) == 1

    auth_api.s.headers["Authorization"] = f"Bearer {read_only_key['encoded']}"
    assert auth_api.get("/status")["auth_enabled"] is True
    found = _wait_until(lambda: _try_lookup(auth_api, "docs", "doc-1"))
    assert found is not None
    assert found["title"] == "hello"

    write_resp = auth_api.s.post(
        f"{auth_api.url}/tables/docs/batch",
        json={"inserts": {"doc-2": {"title": "blocked"}}},
        timeout=30,
    )
    assert write_resp.status_code == 403

    tables_resp = auth_api.s.get(f"{auth_api.url}/tables", timeout=30)
    assert tables_resp.status_code == 200
    assert [table["name"] for table in tables_resp.json()] == ["docs"]

    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    escalated = auth_api.s.post(
        f"{auth_api.auth_url}/users/alice/api-keys",
        json={
            "name": "escalated key",
            "permissions": [
                {
                    "resource": "*",
                    "resource_type": "*",
                    "type": "admin",
                }
            ],
        },
        timeout=30,
    )
    assert escalated.status_code == 403

    fake_encoded = base64.b64encode(b"fakeid:fakesecret").decode("ascii")
    auth_api.s.headers["Authorization"] = f"ApiKey {fake_encoded}"
    invalid = auth_api.s.get(f"{auth_api.url}/status", timeout=30)
    assert invalid.status_code == 401

    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    keys = auth_api.get("/auth/v1/users/alice/api-keys")
    assert len(keys) == 2
    auth_api.delete(f"/auth/v1/users/alice/api-keys/{full_key['key_id']}")

    auth_api.s.headers["Authorization"] = f"ApiKey {full_key['encoded']}"
    deleted = auth_api.s.get(f"{auth_api.url}/status", timeout=30)
    assert deleted.status_code == 401

    auth_api.s.headers["Authorization"] = f"ApiKey {read_only_key['encoded']}"
    assert auth_api.get("/status")["auth_enabled"] is True

    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    remaining = auth_api.get("/auth/v1/users/alice/api-keys")
    assert len(remaining) == 1
    assert remaining[0]["key_id"] == read_only_key["key_id"]


def test_standalone_auth_enforces_row_filters_on_lookup_and_scan(auth_api: AuthApi):
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    auth_api.create_table("docs")
    auth_api.batch_write(
        "docs",
        {
            "inserts": {
                "doc:gold": {
                    "title": "gold doc",
                    "body": "visible body",
                    "tier": "gold",
                    "tenant_id": "a",
                },
                "doc:other": {
                    "title": "other tenant",
                    "tier": "gold",
                    "tenant_id": "b",
                },
                "doc:silver": {
                    "title": "silver doc",
                    "body": "hidden body",
                    "tier": "silver",
                    "tenant_id": "a",
                },
            },
            "sync_level": "full_index",
        },
    )
    auth_api.post(
        "/auth/v1/users/reader",
        {
            "password": "reader",
            "initial_policies": [
                {
                    "resource": "docs",
                    "resource_type": "table",
                    "type": "read",
                }
            ],
        },
    )
    auth_api.put("/auth/v1/users/reader/row-filters/*", {"term": {"tenant_id": "a"}})
    auth_api.put("/auth/v1/users/reader/row-filters/docs", {"term": {"tier": "gold"}})

    auth_api.s.headers["Authorization"] = _basic_auth("reader", "reader")

    visible = _wait_until(lambda: _try_lookup(auth_api, "docs", "doc:gold"))
    assert visible["title"] == "gold doc"

    hidden_lookup = auth_api.s.get(
        f"{auth_api.url}/tables/docs/documents/doc:silver", timeout=30
    )
    assert hidden_lookup.status_code == 404

    scan_result = _wait_until(
        lambda: auth_api.scan_keys(
            "docs",
            {
                "from": "doc:",
                "to": "doc;",
                "inclusive_from": True,
                "fields": ["title", "tier"],
            },
        )
    )
    assert scan_result is not None
    assert [entry["_id"] for entry in scan_result] == ["doc:gold"]
    assert scan_result[0]["tier"] == "gold"
    assert scan_result[0]["title"] == "gold doc"

    query = auth_api.post(
        "/tables/docs/query",
        {"full_text_search": {"match_all": {}}, "limit": 10},
    )["responses"][0]
    assert [hit["_id"] for hit in query["hits"]["hits"]] == ["doc:gold"]
    hidden = auth_api.request_raw("GET", "/tables/docs/documents/doc:other")
    assert hidden.status_code == 404, hidden.text

    # Admission limits apply to each policy, including when the combined
    # executable predicate exceeds a single policy's node/depth allowance.
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    auth_api.put(
        "/auth/v1/users/reader/row-filters/docs",
        {"terms": {"tier": ["gold"] * 9000}},
    )
    deep = {"term": {"tenant_id": "a"}}
    for _ in range(30):
        deep = {"conjuncts": [deep]}
    for global_policy in ({"terms": {"tenant_id": ["a"] * 9000}}, deep):
        auth_api.s.headers["Authorization"] = _basic_auth(
            "admin", AUTH_BOOTSTRAP_PASSWORD
        )
        auth_api.put("/auth/v1/users/reader/row-filters/*", global_policy)
        auth_api.s.headers["Authorization"] = _basic_auth("reader", "reader")
        response = auth_api.post(
            "/tables/docs/query",
            {"full_text_search": {"match_all": {}}, "limit": 10},
        )["responses"][0]
        assert [hit["_id"] for hit in response["hits"]["hits"]] == ["doc:gold"]

    # The explicit aggregate cap is an authorization denial on every read
    # surface, including handlers that resolve policies before dispatch.
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    for scope, field, value in (
        ("*", "tenant_id", "a"),
        ("docs", "tier", "gold"),
        ("*?database=default&namespace=public&all_tables=true", "tenant_id", "a"),
    ):
        auth_api.put(
            f"/auth/v1/users/reader/row-filters/{scope}",
            {"terms": {field: [value] * 12000}},
        )
    auth_api.s.headers["Authorization"] = _basic_auth("reader", "reader")
    denied = auth_api.request_raw(
        "POST",
        "/tables/docs/query",
        json={"full_text_search": {"match_all": {}}, "limit": 10},
        timeout=30,
    )
    assert denied.status_code == 403, denied.text
    denied = auth_api.request_raw("GET", "/tables/docs/documents/doc:gold", timeout=30)
    assert denied.status_code == 403, denied.text
    denied = auth_api.request_raw(
        "POST",
        "/tables/docs/documents",
        json={"from": "doc:", "to": "doc;", "inclusive_from": True},
        timeout=30,
    )
    assert denied.status_code == 403, denied.text


def test_stateful_auth_uses_configured_admin_password(stateful_auth_api: AuthApi):
    response = stateful_auth_api.s.get(f"{stateful_auth_api.url}/status", timeout=30)
    assert response.status_code == 401

    stateful_auth_api.s.headers["Authorization"] = _basic_auth(
        "admin", AUTH_BOOTSTRAP_PASSWORD
    )
    me = stateful_auth_api.get("/auth/v1/me")
    assert me["username"] == "admin"
    assert any(
        permission["resource_type"] == "*"
        and permission["resource"] == "*"
        and permission["type"] == "admin"
        for permission in me["permissions"]
    )


def test_stateful_auth_enforces_table_permissions(stateful_auth_api: AuthApi):
    stateful_auth_api.s.headers["Authorization"] = _basic_auth(
        "admin", AUTH_BOOTSTRAP_PASSWORD
    )
    stateful_auth_api.create_table("docs")
    stateful_auth_api.batch_write(
        "docs",
        {
            "inserts": {
                "doc-1": {
                    "title": "hello",
                    "body": "world",
                }
            },
            "sync_level": "full_index",
        },
    )
    stateful_auth_api.post(
        "/auth/v1/users/reader",
        {
            "password": "reader",
            "initial_policies": [
                {
                    "resource": "docs",
                    "resource_type": "table",
                    "type": "read",
                }
            ],
        },
    )

    stateful_auth_api.s.headers["Authorization"] = _basic_auth("reader", "reader")
    found = _wait_until(lambda: _try_lookup(stateful_auth_api, "docs", "doc-1"))
    assert found is not None
    assert found["title"] == "hello"

    write_resp = stateful_auth_api.request_raw(
        "POST",
        "/tables/docs/batch",
        json={"inserts": {"doc-2": {"title": "blocked"}}},
        timeout=30,
    )
    assert write_resp.status_code == 403

    tables_resp = stateful_auth_api.request_raw("GET", "/tables", timeout=30)
    assert tables_resp.status_code == 200
    assert [table["name"] for table in tables_resp.json()] == ["docs"]

    admin_resp = stateful_auth_api.request_raw("GET", "/auth/v1/users", timeout=30)
    assert admin_resp.status_code == 403


def test_stateful_auth_enforces_row_filters_on_lookup_and_scan(
    stateful_auth_api: AuthApi,
):
    stateful_auth_api.s.headers["Authorization"] = _basic_auth(
        "admin", AUTH_BOOTSTRAP_PASSWORD
    )
    stateful_auth_api.create_table("docs")
    stateful_auth_api.batch_write(
        "docs",
        {
            "inserts": {
                "doc:gold": {
                    "title": "gold doc",
                    "body": "visible body",
                    "tier": "gold",
                },
                "doc:silver": {
                    "title": "silver doc",
                    "body": "hidden body",
                    "tier": "silver",
                },
            },
            "sync_level": "full_index",
        },
    )

    stateful_auth_api.post(
        "/auth/v1/users/reader",
        {
            "password": "reader",
            "initial_policies": [
                {
                    "resource": "docs",
                    "resource_type": "table",
                    "type": "read",
                }
            ],
        },
    )
    stateful_auth_api.put(
        "/auth/v1/users/reader/row-filters/docs", {"term": {"tier": "gold"}}
    )

    stateful_auth_api.s.headers["Authorization"] = _basic_auth("reader", "reader")

    visible = _wait_until(lambda: _try_lookup(stateful_auth_api, "docs", "doc:gold"))
    assert visible is not None
    assert visible["title"] == "gold doc"

    hidden_lookup = stateful_auth_api.s.get(
        f"{stateful_auth_api.url}/tables/docs/documents/doc:silver", timeout=30
    )
    assert hidden_lookup.status_code == 404

    scan_result = _wait_until(
        lambda: stateful_auth_api.scan_keys(
            "docs",
            {
                "from": "doc:",
                "to": "doc;",
                "inclusive_from": True,
                "fields": ["title", "tier"],
            },
        )
    )
    assert scan_result is not None
    assert [entry["_id"] for entry in scan_result] == ["doc:gold"]
    assert scan_result[0]["tier"] == "gold"
    assert scan_result[0]["title"] == "gold doc"


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("fixture_name", ["auth_api", "stateful_auth_api"])
def test_system_catalog_scoped_permissions_and_row_filters(request, fixture_name):
    api = request.getfixturevalue(fixture_name)
    api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    api.post("/databases/tenant", {})
    for namespace in ("allowed", "secret"):
        api.post(f"/databases/tenant/namespaces/{namespace}", {})
        path = f"/databases/tenant/namespaces/{namespace}/tables/events"
        api.create_table_at(path)
        api.post(
            path + "/batch",
            {
                "inserts": {
                    "gold": {"tier": "gold", "tenant_id": "a"},
                    "silver": {"tier": "silver", "tenant_id": "a"},
                    "other": {"tier": "gold", "tenant_id": "b"},
                },
                "sync_level": "full_index",
            },
        )
    api.post(
        "/auth/v1/users/reader",
        {
            "password": "reader",
            "initial_policies": [
                {
                    "table_target": {
                        "database": "tenant",
                        "namespace": "allowed",
                        "table": "events",
                    },
                    "resource_type": "table",
                    "type": "read",
                }
            ],
        },
    )
    # This policy must not leak into the unrelated tenant namespace when its
    # tables are bound to opaque storage IDs.
    api.put(
        "/auth/v1/users/reader/row-filters/*?database=default&namespace=public&all_tables=true",
        {"term": {"visibility": "public"}},
    )
    api.put(
        "/auth/v1/users/reader/row-filters/*?database=tenant&namespace=allowed&all_tables=true",
        {"term": {"tenant_id": "a"}},
    )
    api.put(
        "/auth/v1/users/reader/row-filters/events?database=tenant&namespace=allowed",
        {"term": {"tier": "gold"}},
    )
    api.s.headers["Authorization"] = _basic_auth("reader", "reader")
    for path in ("/databases/tenant/namespaces/allowed/tables/events",):
        assert api.get(path + "/documents/gold") == {"tier": "gold", "tenant_id": "a"}
        hidden = api.s.get(api.url + path + "/documents/silver", timeout=30)
        assert hidden.status_code == 404, hidden.text
        result = api.post(
            path + "/query", {"full_text_search": {"match_all": {}}, "limit": 10}
        )
        response = result["responses"][0]
        assert response["table"] == "tenant.allowed.events"
        assert response["hits"]["total"]["value"] == 1
        assert [hit["_id"] for hit in response["hits"]["hits"]] == ["gold"]
        joined = api.post(
            path + "/query",
            {
                "full_text_search": {"match_all": {}},
                "join": {
                    "right_target": {
                        "database": "tenant",
                        "namespace": "allowed",
                        "table": "events",
                    },
                    "on": {"left_field": "tier", "right_field": "tier"},
                    "right_fields": ["tier"],
                },
                "limit": 10,
            },
        )["responses"][0]
        assert len(joined["hits"]["hits"]) == 1, joined
        assert (
            joined["hits"]["hits"][0]["_source"]["tenant.allowed.events.tier"] == "gold"
        )
        forbidden = api.s.post(
            api.url + path + "/batch", json={"inserts": {"bad": {}}}, timeout=30
        )
        assert forbidden.status_code == 403, forbidden.text
        forbidden = api.s.post(
            api.url + path + "/indexes/graph_idx/graph-metrics/rank:pause",
            json={},
            timeout=30,
        )
        assert forbidden.status_code == 403, forbidden.text
    for path in ("/databases/tenant/namespaces/secret/tables/events",):
        forbidden = api.s.get(api.url + path + "/documents/gold", timeout=30)
        assert forbidden.status_code == 403, forbidden.text
    line = {
        "table_target": {
            "database": "tenant",
            "namespace": "allowed",
            "table": "events",
        },
        "full_text_search": {"match_all": {}},
        "limit": 10,
    }
    allowed = api.s.post(
        api.url + "/query",
        data=json.dumps(line) + "\n",
        headers={"Content-Type": "application/x-ndjson"},
        timeout=30,
    )
    assert allowed.status_code == 200, allowed.text
    assert allowed.json()["responses"][0]["table"] == "tenant.allowed.events"
    assert allowed.json()["responses"][0]["hits"]["total"]["value"] == 1
    denied = api.s.post(
        api.url + "/query",
        data=json.dumps(line)
        + "\n"
        + json.dumps(
            {
                **line,
                "table_target": {
                    "database": "tenant",
                    "namespace": "secret",
                    "table": "events",
                },
            }
        )
        + "\n",
        headers={"Content-Type": "application/x-ndjson"},
        timeout=30,
    )
    assert denied.status_code == 403, denied.text
    api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    original = api.get("/databases/tenant/namespaces/allowed/tables/events")["table_id"]
    api.post("/databases/tenant/namespaces/allowed/rename", {"name": "moved"})
    assert (
        api.get("/databases/tenant/namespaces/moved/tables/events")["table_id"]
        == original
    )
    missing = api.s.get(
        api.url + "/databases/tenant/namespaces/allowed/tables/events", timeout=30
    )
    assert missing.status_code == 404, missing.text
    api.s.headers["Authorization"] = _basic_auth("reader", "reader")
    denied = api.s.get(
        api.url + "/databases/tenant/namespaces/moved/tables/events/documents/gold",
        timeout=30,
    )
    assert denied.status_code == 403, denied.text
    api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    api.delete("/databases/tenant/namespaces/moved/tables/events")
    api.delete("/databases/tenant/namespaces/secret/tables/events")
    api.delete("/databases/tenant")


def test_system_catalog_exact_star_grant_is_not_global(auth_api):
    api = auth_api
    api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("%21")
    for name in ("%2A", "other"):
        api.create_table(name)
        api.post(
            "/tables/" + name + "/batch",
            {
                "inserts": {"gold": {"tier": "gold"}, "silver": {"tier": "silver"}},
                "sync_level": "full_index",
            },
        )
    api.post(
        "/auth/v1/users/star_reader",
        {
            "password": "reader",
            "initial_policies": [
                {
                    "resource_type": "table",
                    "table_target": {"table": "*"},
                    "type": "read",
                }
            ],
        },
    )
    api.put(
        "/auth/v1/users/star_reader/row-filters/%2A?database=default&namespace=public",
        {"term": {"tier": "gold"}},
    )
    api.s.headers["Authorization"] = _basic_auth("star_reader", "reader")
    assert api.get("/tables/%2A/documents/gold") == {"tier": "gold"}
    assert (
        api.s.get(api.url + "/tables/%2A/documents/silver", timeout=30).status_code
        == 404
    )
    assert (
        api.s.get(api.url + "/tables/other/documents/gold", timeout=30).status_code
        == 403
    )
    assert api.get("/tables/%2A")["name"] == "*"
    assert api.s.get(api.url + "/tables/other", timeout=30).status_code == 403
    assert [table["name"] for table in api.get("/tables")] == ["*"]
    # A bounded page can contain only denied rows. Its cursor must advance
    # without exposing private names or granting access on the next request.
    response = api.s.get(api.url + "/tables", params={"limit": 1}, timeout=30)
    assert response.status_code == 200, response.text
    assert response.json() == []
    cursor = response.headers["X-Antfly-Next-Cursor"]
    response = api.s.get(
        api.url + "/tables", params={"limit": 1, "cursor": cursor}, timeout=30
    )
    assert response.status_code == 200, response.text
    assert [table["name"] for table in response.json()] == ["*"]
    cursor = response.headers["X-Antfly-Next-Cursor"]
    response = api.s.get(
        api.url + "/tables", params={"limit": 1, "cursor": cursor}, timeout=30
    )
    assert response.status_code == 200, response.text
    assert response.json() == []
    assert "X-Antfly-Next-Cursor" not in response.headers
    api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    api.delete("/tables/%2A")
    api.delete("/tables/other")
    api.delete("/tables/%21")


def test_resolver_entity_state_requires_source_scopes_on_api_keys(auth_api: AuthApi):
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    destination = "curation_entities"
    sources = ["curation_notes", "curation_memory"]
    auth_api.create_table(destination)
    graph = {
        "type": "graph",
        "source": {
            "artifact": "kg",
            "format": "extraction_graph",
            "mention_edge_type": "mentions",
        },
        "artifact": {
            "name": "kg",
            "kind": "asset",
            "source": {"type": "field", "value": "kg"},
            "content_type": "application/json",
        },
        "edge_types": [{"name": "mentions"}],
        "resolvers": [
            {
                "name": "concepts",
                "table": destination,
                "promote": False,
                "source_artifact": "kg",
                "resolution_artifact": "resolved",
                "key_template": "concept/{{uslug _entity.text}}",
            }
        ],
    }
    for source in sources:
        auth_api.create_table(
            source, {"num_shards": 1, "indexes": {"knowledge": graph}}
        )
        auth_api.post(
            f"/tables/{source}/resolvers/concepts/suppressions",
            {
                "keys": ["concept/noise", "concept/private"],
                "texts": ["private source text"],
            },
        )
    # The owner has broad access; the key's narrower scopes must survive fanout.
    auth_api.post(
        "/auth/v1/users/curator",
        {
            "password": "password123",
            "initial_policies": [
                {"resource": "*", "resource_type": "table", "type": "read"}
            ],
        },
    )
    keys = []
    for resources in ([destination], [destination, *sources]):
        keys.append(
            auth_api.post(
                "/auth/v1/users/curator/api-keys",
                {
                    "name": f"curation-{len(resources)}",
                    "permissions": [
                        {"resource": table, "resource_type": "table", "type": "read"}
                        for table in resources
                    ],
                },
            )["encoded"]
        )
    suffix = f"/tables/{destination}/entities/concept%2Fnoise/redirects"
    for prefix in ("", "/databases/default/namespaces/public"):
        auth_api.s.headers["Authorization"] = f"Bearer {keys[0]}"
        denied = auth_api.s.get(f"{auth_api.url}{prefix}{suffix}", timeout=30)
        assert denied.status_code == 403, denied.text
        assert "private source text" not in denied.text
        auth_api.s.headers["Authorization"] = f"Bearer {keys[1]}"
        allowed = auth_api.get(prefix + suffix)
        # Independent legacy sources fold into one exact-template namespace.
        assert allowed["complete"] and len(allowed["results"]) == 1, allowed
        for row in allowed["results"]:
            assert row["curation"]["suppress"]["keys"] == ["concept/noise"]
            assert row["curation"]["suppress"]["texts"] == []
        assert "private source text" not in str(allowed)
        assert "concept/private" not in str(allowed)

    # Explicit adoption moves authority to the destination. Reading its
    # namespace no longer borrows private source policy or needs source scopes.
    auth_api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    auth_api.post(f"/tables/{destination}/entities/concept%2Fnoise:suppress", {})
    auth_api.s.headers["Authorization"] = f"Bearer {keys[0]}"
    for prefix in ("", "/databases/default/namespaces/public"):
        owned = auth_api.get(prefix + suffix)
        assert owned["complete"] and len(owned["results"]) == 1, owned
        assert owned["results"][0]["curation"]["suppress"]["keys"] == ["concept/noise"]
        assert "private source text" not in str(owned)


def _resolver_graph(candidate_search):
    return {
        "type": "graph",
        "source": {
            "artifact": "kg",
            "format": "extraction_graph",
            "mention_edge_type": "mentions",
        },
        "artifact": {
            "name": "kg",
            "kind": "asset",
            "source": {"type": "field", "value": "kg"},
            "content_type": "application/json",
        },
        "edge_types": [{"name": "mentions"}],
        "resolvers": [
            {
                "name": "concepts",
                "table": "resolver_entities",
                "promote": False,
                "source_artifact": "kg",
                "resolution_artifact": "resolved",
                "key_template": "concept/{{uslug _entity.text}}",
                "candidate_search": candidate_search,
                "scorer": {
                    "comparisons": [
                        {
                            "name": "name",
                            "left": "canonical_text",
                            "right": "match_name",
                            "levels": [
                                {"when": "exact", "weight": 8.0},
                                {"else": True, "weight": -6.0},
                            ],
                        }
                    ],
                    "combine": {"bias": -3.0},
                    "decision": {"match": 0.9, "review": 0.6},
                },
            }
        ],
    }


def test_resolver_rejects_regrant_during_extraction(auth_api: AuthApi):
    from concurrent.futures import ThreadPoolExecutor
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from helpers import start_http_server

    entered = threading.Event()
    release = threading.Event()

    class Extractor(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            entered.set()
            if not release.wait(20):
                return self.send_error(504)
            entity = {
                "label": "concept",
                "text": "Alpha",
                "start": 0,
                "end": 5,
                "score": 1.0,
            }
            result = {"offset_unit": "utf8_bytes", "entities": [entity]}
            if "id" in body["inputs"][0]:
                result["id"] = body["inputs"][0]["id"]
            data = json.dumps(
                {
                    "object": "extraction",
                    "model": body["model"],
                    "schema_version": 2,
                    "data": [result],
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    api = auth_api
    api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    api.create_table("resolver_entities")
    with ThreadingHTTPServer(("127.0.0.1", 0), Extractor) as server:
        thread = start_http_server(server)
        try:
            graph = _resolver_graph("exact_key")
            # Register the producer before the graph so the same named
            # enrichment is available to the interactive resolver.
            del graph["artifact"]
            asset = {
                "kind": "asset",
                "content_type": "application/json",
                "field": "body",
                "producer": {
                    "type": "extractor",
                    "config": {
                        "model": "fixture",
                        "provider": "antfly",
                        "schema_version": 2,
                        "schema": {"entities": ["concept"]},
                        "api_url": f"http://127.0.0.1:{server.server_port}",
                    },
                },
            }
            api.create_table("resolver_notes", {"num_shards": 1})
            api.put("/tables/resolver_notes/artifacts/kg/enrichment", asset)
            api.post("/tables/resolver_notes/indexes/knowledge", graph)
            api.post(
                "/auth/v1/users/query_reader",
                {
                    "password": "password123",
                    "initial_policies": [
                        {"resource": "*", "resource_type": "table", "type": "read"}
                    ],
                },
            )

            def resolve():
                return requests.post(
                    api.url + "/tables/resolver_notes/resolvers/concepts:resolve",
                    auth=("query_reader", "password123"),
                    json={"text": "Alpha"},
                    timeout=30,
                )

            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(resolve)
                try:
                    assert entered.wait(10), pending.result().text
                    path = "/auth/v1/users/query_reader/row-filters/resolver_entities"
                    api.put(path, {"term": {"tier": "public"}})
                    api.delete(path)
                finally:
                    release.set()
                stale = pending.result()
            assert stale.status_code == 403, stale.text
            assert "Alpha" not in stale.text
            fresh = resolve()
            assert fresh.status_code == 200, fresh.text
            assert "Alpha" in fresh.text
        finally:
            release.set()
            server.shutdown()
            thread.join(timeout=5)


@pytest.mark.parametrize("candidate_search", ["exact_key", "prefix"])
def test_resolver_query_enforces_destination_scopes_and_row_filters(
    auth_api: AuthApi, candidate_search
):
    api = auth_api
    admin = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    api.s.headers["Authorization"] = admin
    api.create_table("resolver_entities")
    api.batch_write(
        "resolver_entities",
        {
            "inserts": {
                "concept/alpha": {
                    "entity_type": "concept",
                    "canonical_name": "CONFIDENTIAL_ENTITY",
                    "match_name": "Alpha",
                    "tier": "private",
                },
                "concept/beta": {
                    "entity_type": "concept",
                    "canonical_name": "Public entity",
                    "match_name": "Beta",
                    "tier": "public",
                },
            },
            "sync_level": "full_index",
        },
    )
    graph = _resolver_graph(candidate_search)
    api.create_table(
        "resolver_notes", {"num_shards": 1, "indexes": {"knowledge": graph}}
    )
    api.post(
        "/auth/v1/users/query_reader",
        {
            "password": "password123",
            "initial_policies": [
                {"resource": "*", "resource_type": "table", "type": "read"},
            ],
        },
    )
    restricted = api.post(
        "/auth/v1/users/query_reader/api-keys",
        {
            "name": "source only",
            "permissions": [
                {
                    "resource": "resolver_notes",
                    "resource_type": "table",
                    "type": "read",
                },
            ],
        },
    )["encoded"]
    allowed = api.post(
        "/auth/v1/users/query_reader/api-keys",
        {
            "name": "source and destination",
            "permissions": [
                {"resource": table, "resource_type": "table", "type": "read"}
                for table in ("resolver_notes", "resolver_entities")
            ],
        },
    )["encoded"]

    def resolve(prefix, text):
        return api.s.post(
            api.url + prefix + "/tables/resolver_notes/resolvers/concepts:resolve",
            json={
                "extraction": {
                    "entities": [{"id": "a", "text": text, "label": "concept"}]
                },
            },
            timeout=30,
        )

    for prefix in ("", "/databases/default/namespaces/public"):
        api.s.headers["Authorization"] = f"Bearer {restricted}"
        denied = resolve(prefix, "Alpha")
        assert denied.status_code == 403, denied.text
        assert "CONFIDENTIAL_ENTITY" not in denied.text
        api.s.headers["Authorization"] = f"Bearer {allowed}"
        visible = resolve(prefix, "Alpha")
        assert visible.status_code == 200, visible.text
        assert "CONFIDENTIAL_ENTITY" in visible.text
    api.s.headers["Authorization"] = admin
    api.put(
        "/auth/v1/users/query_reader/row-filters/resolver_entities",
        {"term": {"tier": "public"}},
    )
    api.s.headers["Authorization"] = f"Bearer {allowed}"
    hidden = api.s.get(
        api.url + lookup_key_path("resolver_entities", "concept/alpha"), timeout=30
    )
    assert hidden.status_code == 404, hidden.text
    for prefix in ("", "/databases/default/namespaces/public"):
        filtered = resolve(prefix, "Alpha")
        assert filtered.status_code == 200, filtered.text
        assert "CONFIDENTIAL_ENTITY" not in filtered.text
        public = resolve(prefix, "Beta")
        assert public.status_code == 200, public.text
        assert (
            public.json()["resolution"]["entities"][0]["canonical_name"]
            == "Public entity"
        )
    # A readable tombstone cannot grant access to a different survivor table.
    api.s.headers["Authorization"] = admin
    api.create_table("private_survivors")
    api.batch_write(
        "private_survivors",
        {
            "inserts": {
                "concept/hidden": {
                    "entity_type": "concept",
                    "canonical_name": "CONFIDENTIAL_SURVIVOR",
                }
            },
            "sync_level": "full_index",
        },
    )
    api.batch_write(
        "resolver_entities",
        {
            "inserts": {
                "concept/redirect": {
                    "entity_type": "concept",
                    "name": "Redirect",
                    "canonical_name": "Redirect",
                    "match_name": "Redirect",
                    "tier": "public",
                    "merged_into": "concept/hidden",
                    "merged_into_table": "private_survivors",
                }
            },
            "sync_level": "full_index",
        },
    )
    api.s.headers["Authorization"] = f"Bearer {allowed}"
    denied = resolve("", "Redirect")
    assert denied.status_code == 403, denied.text
    assert "CONFIDENTIAL_SURVIVOR" not in denied.text


@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_memory_evaluation_pages_and_indexed_candidates_with_admin_key(storage_engine):
    """Exercise exact-ID hydration and lexical search through real owner archives."""
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists() or Path(binary).name != "antfly":
        pytest.skip("requires the unified antfly CLI")
    server = StandaloneAuthServer(
        binary, "127.0.0.1", find_free_port(), storage_engine=storage_engine
    )
    try:
        api = AuthApi(server.api_url, server)
        api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
        key = api.post("/auth/v1/users/admin/api-keys", {"name": "memory-regression"})
        api.s.headers["Authorization"] = f"Bearer {key['encoded']}"
        root = server.url + "/memory/v1/spaces"
        counter = 0

        def call(method, suffix, body=None):
            nonlocal counter
            counter += 1
            response = api.s.request(
                method,
                root + suffix,
                json=body,
                headers={"Idempotency-Key": f"memory-{counter}"},
                timeout=30,
            )
            return api._check(response)

        call("POST", "", {"space": "qualification"})
        space = "/qualification"

        def revision():
            return call("GET", space)["state"]["revision"]

        cases = [
            {
                "id": f"case-{i}",
                "task": "identity",
                "input": {"left": "KG", "right": "knowledge graph"},
                "expected": "same",
            }
            for i in range(3)
        ]
        call(
            "POST",
            space + "/evaluation-datasets",
            {"id": "labels", "expected_revision": revision(), "cases": cases},
        )
        judge = {"provider": "codex", "model": "external", "revision": "pinned-client"}
        call(
            "POST",
            space + "/evaluations",
            {
                "id": "run",
                "dataset": "labels",
                "expected_revision": revision(),
                "mode": "external",
                "judge": judge,
            },
        )
        tasks = call("GET", space + "/evaluations/run/tasks")["items"]
        assert len(tasks) == 3
        assert call("POST", space + "/evaluations/run/tasks", {})["items"] == tasks
        assert (
            len(call("GET", space + "/evaluation-datasets/labels/cases")["items"]) == 3
        )
        assert all("expected" not in task["input"] for task in tasks)
        for endpoint in (
            "/evaluation-datasets/labels/cases",
            "/evaluations/run/tasks",
            "/evaluations/run/results",
        ):
            first = call("GET", space + endpoint + "?limit=1")
            assert len(first["items"]) == 1
            assert first["next_cursor"]
            page_request = {"limit": 1, "cursor": first["next_cursor"]}
            second = (
                call("POST", space + endpoint, page_request)
                if endpoint.endswith("/tasks")
                else call("GET", space + endpoint + "?" + urlencode(page_request))
            )
            assert len(second["items"]) == 1
            assert first["items"] != second["items"]
        verdicts = [
            {
                **{
                    field: task[field]
                    for field in ("case_id", "case_revision", "input_fingerprint")
                },
                "prediction": {"label": "same"},
            }
            for task in tasks
        ]
        # External-evaluation maintenance can advance the space while the
        # caller assembles a verdict. Refresh a rejected space CAS while keeping
        # the task's pinned case revisions and fingerprints.
        for attempt in range(4):
            try:
                call(
                    "POST",
                    space + "/evaluations/run/verdicts",
                    {
                        "expected_revision": revision(),
                        "verdicts": verdicts,
                        "model": judge,
                    },
                )
                break
            except requests.HTTPError as error:
                response = error.response
                if (
                    response is None
                    or response.status_code != 409
                    or response.json().get("code") != "MemoryRevisionConflict"
                    or attempt == 3
                ):
                    raise
        assert call("GET", space + "/evaluations/run")["identity"]["accuracy"] == 1
        assert len(call("GET", space + "/evaluations/run/results")["items"]) == 3
        claims = [
            {
                "id": f"claim-{i}",
                "subject": "production" if i < 2 else "unrelated",
                "predicate": "deploys",
                "value": f"value-{i}",
                "statement": "Deployment uses Helm",
                "evidence": [{"id": "e"}],
            }
            for i in range(3)
        ]
        call(
            "POST",
            space + "/observations",
            {
                "evidence": [{"id": "e", "text": "Deployment uses Helm"}],
                "assertions": claims,
            },
        )
        deadline = time.monotonic() + 60
        maintenance_requested = False
        while True:
            try:
                # Exercise explicit maintenance once, then observe the resident
                # worker. Repeated mutations create new receipts and replay
                # targets while the indexes we are waiting for are rebuilding.
                if not maintenance_requested:
                    call("POST", space + "/maintenance", {})
                    maintenance_requested = True
                page = call(
                    "POST",
                    space + "/memories/claim-0/supersession-candidates",
                    {"mode": "lexical"},
                )
            except requests.HTTPError as error:
                # Standalone advances memory in the background. Both mutation
                # CAS and read-snapshot fences require a fresh bounded attempt.
                response = error.response
                payload = response.json() if response is not None else {}
                if response is None or not (
                    (
                        response.status_code == 409
                        and payload.get("code") == "MemoryRevisionConflict"
                    )
                    or (
                        response.status_code == 503 and payload.get("retryable") is True
                    )
                ):
                    raise
                assert time.monotonic() < deadline
                time.sleep(0.1)
                continue
            if page["retrieval"] == "indexed":
                assert [
                    item["view"]["memory"]["assertion"]["id"] for item in page["items"]
                ] == ["claim-1"]
                table = api.get("/tables/memory_qualification")
                assert (
                    sum(
                        name.startswith("memory_recall_text_")
                        for name in table["indexes"]
                    )
                    >= 2
                )
                break
            assert time.monotonic() < deadline, page
            time.sleep(0.1)
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("fixture_name", ["auth_api", "stateful_auth_api"])
def test_privacy_scoped_routes_and_permissions(request, fixture_name):
    """Every privacy operation selects and authorizes the explicit table scope."""
    api = request.getfixturevalue(fixture_name)
    admin = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    api.s.headers["Authorization"] = admin
    api.post("/databases/privacy_tenant", {})
    api.post("/databases/privacy_tenant/namespaces/serving", {})
    scoped = "/databases/privacy_tenant/namespaces/serving/tables/notes"
    literal = "/tables/notes"
    policy = {"mode": "monitor", "fields": ["absent"]}
    for path in (literal, scoped):
        api.create_table_at(path)
        api.post(
            path + "/batch",
            {"inserts": {"doc": {"value": path}}, "sync_level": "full_index"},
        )
    api.post(
        "/auth/v1/users/privacy_curator",
        {
            "password": "curator",
            "initial_policies": [
                {
                    "table_target": {
                        "database": "privacy_tenant",
                        "namespace": "serving",
                        "table": "notes",
                    },
                    "resource_type": "table",
                    "type": "admin",
                }
            ],
        },
    )
    api.post(
        "/auth/v1/users/privacy_reader",
        {
            "password": "reader",
            "initial_policies": [
                {
                    "table_target": {
                        "database": "privacy_tenant",
                        "namespace": "serving",
                        "table": "notes",
                    },
                    "resource_type": "table",
                    "type": "read",
                }
            ],
        },
    )
    path = scoped + "/privacy"
    api.s.headers["Authorization"] = _basic_auth("privacy_curator", "curator")
    assert not api.get(path)["configured"]
    preview_body = {"policy": policy, "sample": {"keys": ["doc"]}}
    preview = api.post(path + "/preview", preview_body)
    assert preview["documents"][0]["fields"][0]["findings"] == []

    def wait_for_scan(scan_id):
        # The worker and scan admission both replace the table definition.
        # Finish this fixture's prior job before submitting the next change.
        def completed():
            progress = api.get(f"{path}/scans/{scan_id}")
            assert progress["scan_id"] == scan_id
            assert progress["phase"] not in ("failed", "superseded"), progress
            return progress["phase"] == "succeeded"

        assert _wait_until(completed), api.get(f"{path}/scans/{scan_id}")

    def accepted_scan(response, previous_id=None):
        if response.status_code == 202:
            result = response.json()
        else:
            assert response.status_code == 409, response.text
            assert response.json()["code"] == "privacy_mutation_outcome_unknown"

            # The worker can advance the catalog before the writer observes
            # its receipt. Only this test starts scans on this fresh table.
            # Confirm a new scan without replaying a possibly committed write.
            def newly_committed():
                current = api.get(path)
                if current.get("scan_id") and current["scan_id"] != previous_id:
                    return current

            result = _wait_until(newly_committed)
            assert result is not None, (response.text, api.get(path))
        assert result["scan_id"] and result["scan_id"] != previous_id
        return result

    saved = accepted_scan(api.s.put(api.url + path, json=policy, timeout=30))
    assert saved["policy_version"] == preview["policy_version"]
    wait_for_scan(saved["scan_id"])
    scan = accepted_scan(
        api.s.post(api.url + path + "/scans", json={"limit": 1}, timeout=30),
        saved["scan_id"],
    )
    progress = api.get(path + "/scans/" + scan["scan_id"])
    assert progress["scan_id"] == scan["scan_id"]
    assert progress["policy_version"] == saved["policy_version"]
    assert api.get(path + "/findings")["findings"] == []
    assert api.post(path + "/findings", {"limit": 1})["findings"] == []
    operations = [
        ("GET", "", None),
        ("PUT", "", policy),
        ("POST", "/preview", preview_body),
        ("POST", "/scans", {}),
        ("GET", "/scans/" + scan["scan_id"], None),
        ("GET", "/findings", None),
        ("POST", "/findings", {"limit": 1}),
    ]
    # A table read grant cannot inspect policies/findings; the scoped admin
    # grant cannot administer an identically named default.public table.
    for auth, base in (
        (_basic_auth("privacy_reader", "reader"), path),
        (_basic_auth("privacy_curator", "curator"), literal + "/privacy"),
    ):
        api.s.headers["Authorization"] = auth
        for method, suffix, body in operations:
            response = api.s.request(
                method, api.url + base + suffix, json=body, timeout=30
            )
            assert response.status_code == 403, (method, base + suffix, response.text)
    api.s.headers["Authorization"] = admin
    assert not api.get(literal + "/privacy")["configured"]
    assert api.get(path)["policy_version"] == saved["policy_version"]
    # The public lifecycle remains terminal across A -> B -> A, including
    # jobs that completed before the replacement.
    for replacement in ({**policy, "replacement": "mask"}, policy):
        before = api.get(path)
        wait_for_scan(before["scan_id"])
        response = api.s.put(
            api.url + path,
            json=replacement,
            headers={"If-Match": before["etag"]},
            timeout=30,
        )
        replaced = accepted_scan(response, before["scan_id"])
        assert replaced["resource_version"] == before["resource_version"] + 1
        assert replaced["policy_version"] != before["policy_version"]
        assert api.get(path + "/scans/" + saved["scan_id"])["phase"] == "superseded"
    assert api.get(path)["policy_version"] == saved["policy_version"]


def test_malformed_credentials_are_unauthorized(auth_api):
    root = auth_api.url.removesuffix("/db/v1")
    for scheme in ("Basic", "Bearer", "ApiKey"):
        for token in ("garbage", "!!!!", "YQ==", ""):
            for method, path, body in [
                ("GET", "/auth/v1/me", None),
                ("GET", "/db/v1/tables", None),
                (
                    "POST",
                    "/mcp/v1",
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2025-06-18",
                            "capabilities": {},
                            "clientInfo": {"name": "regression", "version": "1"},
                        },
                    },
                ),
            ]:
                response = requests.request(
                    method,
                    root + path,
                    json=body,
                    headers={"Authorization": f"{scheme} {token}"},
                    timeout=10,
                )
                assert response.status_code == 401, response.text


def test_auth_create_file_owns_nested_strings(auth_api, tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    source = tmp_path / "user.json"
    source.write_text(
        json.dumps(
            {
                "password": "file-password-123",
                "metadata": {"tenant_id": "acme"},
                "initial_policies": [
                    {"resource": "docs", "resource_type": "table", "type": "read"}
                ],
            }
        )
    )
    root = auth_api.url.removesuffix("/db/v1")
    result = subprocess.run(
        [
            binary,
            "--no-agent",
            "auth",
            "users",
            "create",
            "file-user",
            "--file",
            str(source),
            "--url",
            root,
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
        env={
            **os.environ,
            "ANTFLY_USERNAME": "admin",
            "ANTFLY_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
        },
    )
    assert result.returncode == 0, result.stderr
    user = requests.get(
        root + "/auth/v1/users/file-user",
        auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
        timeout=10,
    )
    assert user.status_code == 200, user.text
    assert user.json()["metadata"]["tenant_id"] == "acme"
    assert "password_hash" not in user.json()
    me = requests.get(
        root + "/auth/v1/me", auth=("file-user", "file-password-123"), timeout=10
    )
    assert me.status_code == 200, me.text
    assert any(p["resource"] == "docs" for p in me.json()["permissions"])


ISSUER_GO = os.environ.get("ANTFLY_ISSUER_GO", "go")


@pytest.mark.e2e_resource("antfly_process")
def test_standalone_oauth_role_and_rotation(tmp_path):
    """Exercise Go-issued JWTs against real HTTP and pgwire ingress."""
    import shutil

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file() or not shutil.which(ISSUER_GO):
        pytest.skip("requires standalone Antfly and Go")
    role = "role:engineering"
    jwks = tmp_path / "oauth.jwks"
    pg_port = find_free_port()
    server = StandaloneAuthServer(
        binary,
        "127.0.0.1",
        find_free_port(),
        pgwire_port=pg_port,
        oauth={
            "issuer": "https://id.example",
            "audience": "antfly",
            "jwks_file": str(jwks),
            "mappings": [{"group": "engineering", "role": role}]
            + [
                {"group": "engineering", "role": f"role:additional-{i}"}
                for i in range(128)
            ],
            "attributes": ["attr_region"],
            "table_grants": [
                {"role": role, "table": table, "operation": "read"}
                for table in ("docs", "secured")
            ],
        },
    )
    try:
        api = AuthApi(server.api_url, server)
        api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
        api.create_table("docs")
        api.batch_write(
            "docs",
            {
                "inserts": {
                    "visible": {"region": "west", "title": "shown"},
                    "hidden": {"region": "east", "title": "other"},
                },
                "sync_level": "full_index",
            },
        )
        api.put(
            f"/auth/v1/subjects/{role}/row-filters/docs",
            {"term": {"region": {"$auth": "metadata.attr_region"}}},
        )
        for statement in (
            "CREATE TABLE secured (id BIGINT PRIMARY KEY, region TEXT)",
            "INSERT INTO secured (id, region) VALUES (1, 'west'), (2, 'east')",
            f"""CREATE POLICY west_read ON secured FOR SELECT TO "{role}" USING (region = 'west')""",
            "ALTER TABLE secured ENABLE ROW LEVEL SECURITY",
        ):
            api.post("/sql", {"statement": statement})
        token = _oauth_fixture(tmp_path, "https://id.example")
        api.s.headers["Authorization"] = "Bearer " + token
        assert api.get("/auth/v1/me")["username"].startswith("oauth:")
        assert (
            api.s.get(
                api.auth_url + "/me",
                headers={"X-Antfly-Trusted-Principal": "invalid"},
                timeout=15,
            ).status_code
            == 401
        )
        assert (
            _wait_until(lambda: _try_lookup(api, "docs", "visible"))["title"] == "shown"
        )
        assert (
            api.request_raw("GET", "/tables/docs/documents/hidden").status_code == 404
        )
        assert (
            api.request_raw(
                "POST", "/tables/docs/batch", json={"inserts": {"x": {}}}
            ).status_code
            == 403
        )
        headers = {}

        def mcp(method, params):
            return api.s.post(
                server.url + "/mcp/v1",
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                headers=headers,
                timeout=15,
            )

        initialized = mcp(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "oauth", "version": "1"},
            },
        )
        initialized.raise_for_status()
        headers["Mcp-Session-Id"] = initialized.headers["Mcp-Session-Id"]
        headers["Mcp-Protocol-Version"] = "2025-06-18"

        def lookup(key):
            return mcp(
                "tools/call",
                {
                    "name": "get_document",
                    "arguments": {"tableName": "docs", "key": key},
                },
            )

        assert (
            lookup("visible").json()["result"]["structuredContent"]["title"] == "shown"
        )
        hidden = lookup("hidden").json()["result"]
        assert hidden["isError"] and "other" not in json.dumps(hidden)

        if shutil.which("psql"):
            # Test-only loopback. Deployed pgwire requires a TLS terminator.
            args = [
                "psql",
                "-X",
                "-w",
                "-h",
                "127.0.0.1",
                "-p",
                str(pg_port),
                "-U",
                "__antfly_oauth__",
                "-d",
                "default",
                "-Atc",
                "SELECT _id FROM docs",
            ]
            env = {**os.environ, "PGPASSWORD": token, "PGSSLMODE": "disable"}

            def read_rows(statement):
                # Only retry a read while newly installed catalog policy propagates.
                deadline = time.monotonic() + 10
                while True:
                    result = subprocess.run(
                        args[:-1] + [statement],
                        env=env,
                        capture_output=True,
                        timeout=15,
                        check=False,
                    )
                    if result.returncode == 0:
                        return result.stdout.strip()
                    assert (
                        b'retryable":true' in result.stderr
                        and time.monotonic() < deadline
                    ), result.stderr
                    time.sleep(0.25)

            assert read_rows("SELECT _id FROM docs") == b"visible"
        if shutil.which("pg_config") and shutil.which("cc"):

            def pg_config(flag):
                return subprocess.check_output(["pg_config", flag], text=True).strip()

            if int(pg_config("--version").split()[1].split(".")[0]) >= 18:
                helper = tmp_path / "oauth-libpq"
                subprocess.run(
                    [
                        "cc",
                        "-I" + pg_config("--includedir"),
                        "-L" + pg_config("--libdir"),
                        str(Path(__file__).with_name("oauth_libpq.c")),
                        "-lpq",
                        "-o",
                        str(helper),
                    ],
                    check=True,
                )
                import select
                from contextlib import contextmanager

                @contextmanager
                def held_session(kind, credential):
                    with subprocess.Popen(
                        [str(helper), kind],
                        env={
                            **os.environ,
                            "PGPORT": str(pg_port),
                            "PGPASSWORD": credential,
                        },
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                    ) as proc:
                        try:
                            assert select.select([proc.stdout], [], [], 15)[0]
                            assert proc.stdout.readline().strip() == b"ready"
                            yield
                            proc.communicate(input=b"1", timeout=15)
                            assert proc.returncode == 0
                        finally:
                            if proc.poll() is None:
                                proc.kill()

                short = (tmp_path / "expiring.jwt").read_text()
                expiry = json.loads(
                    base64.urlsafe_b64decode(short.split(".")[1] + "==")
                )["exp"]
                subprocess.run(
                    [str(helper), "transaction"],
                    env={**os.environ, "PGPORT": str(pg_port), "PGPASSWORD": token},
                    check=True,
                    timeout=15,
                )
                with held_session("cursor", short):
                    time.sleep(max(0, expiry - time.time() + 0.1))
                assert (
                    api.s.get(
                        api.auth_url + "/me",
                        headers={"Authorization": "Bearer " + short},
                        timeout=15,
                    ).status_code
                    == 401
                )

                wide = (tmp_path / "wide.jwt").read_text()
                for mode in ["explicit", "discovery"]:
                    subprocess.run(
                        [str(helper), mode],
                        env={
                            **os.environ,
                            "PGPORT": str(pg_port),
                            "ANTFLY_TEST_TOKEN": wide,
                        },
                        check=True,
                        timeout=15,
                    )
                with held_session("prepared", token):
                    admin = AuthApi(server.api_url, server)
                    admin.s.headers["Authorization"] = _basic_auth(
                        "admin", AUTH_BOOTSTRAP_PASSWORD
                    )
                    admin.put(
                        f"/auth/v1/subjects/{role}/row-filters/docs",
                        {"term": {"region": "north"}},
                    )
                assert (
                    api.request_raw("GET", "/tables/docs/documents/visible").status_code
                    == 404
                )

        if shutil.which("psql"):
            assert read_rows("SELECT id FROM secured") == b"1"
            denied = subprocess.run(
                args[:-1] + ["DELETE FROM secured"],
                check=False,
                env=env,
                timeout=15,
                capture_output=True,
            )
            assert denied.returncode != 0 and b"denied" in denied.stderr.lower()

        jwks.write_text('{"keys":[]}')
        assert lookup("visible").status_code == 401
        assert api.request_raw("GET", "/auth/v1/me").status_code == 401
        if shutil.which("psql"):
            assert (
                subprocess.run(args, env=env, timeout=15, check=False).returncode != 0
            )
    finally:
        server.stop()


def _oauth_fixture(tmp_path, issuer, **env):
    subprocess.run(
        [
            ISSUER_GO,
            "test",
            "-run",
            "^TestSAMLDeviceAssertion$",
            "-count=1",
            ".",
        ],
        cwd=Path(__file__).resolve().parents[3] / "go/pkg/identity",
        env={
            **os.environ,
            **env,
            "ANTFLY_TEST_FIXTURE_DIR": str(tmp_path),
            "ANTFLY_TEST_ISSUER": issuer,
            "GOWORK": "off",
        },
        check=True,
        timeout=120,
    )
    return (tmp_path / "oauth.jwt").read_text()


@pytest.mark.e2e_resource("antfly_process")
def test_standalone_oauth_transactions(tmp_path):
    """Psycopg opens transactions implicitly, including for simple SELECTs."""
    import shutil

    import psycopg

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file() or not shutil.which(ISSUER_GO):
        pytest.skip("requires standalone Antfly and Go")

    role = "role:engineering"
    issuer = "https://id.example"
    port = find_free_port()
    server = StandaloneAuthServer(
        binary,
        "127.0.0.1",
        find_free_port(),
        pgwire_port=port,
        oauth={
            "issuer": issuer,
            "audience": "antfly",
            "jwks_file": str(tmp_path / "oauth.jwks"),
            "mappings": [{"group": "engineering", "role": role}],
            "table_grants": [
                {"role": role, "table": "tx_rows", "operation": op}
                for op in ("read", "write")
            ],
        },
    )

    def connect(token):
        return psycopg.connect(
            host="127.0.0.1",
            port=port,
            dbname="default",
            user="__antfly_oauth__",
            password=token,
            sslmode="disable",
            connect_timeout=10,
        )

    try:
        admin = AuthApi(server.api_url, server)
        admin.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
        for statement in (
            "CREATE TABLE tx_rows (id BIGINT PRIMARY KEY, region TEXT)",
            "CREATE TABLE restricted_rows (id BIGINT PRIMARY KEY)",
        ):
            admin.post("/sql", {"statement": statement})
        token = _oauth_fixture(tmp_path, issuer)
        short = (tmp_path / "expiring.jwt").read_text()
        expiry = json.loads(base64.urlsafe_b64decode(short.split(".")[1] + "=="))["exp"]

        def ids(conn):
            return conn.execute("SELECT id FROM tx_rows ORDER BY id").fetchall()

        wide = (tmp_path / "wide.jwt").read_text()
        assert 4096 < len(wide) <= 16384
        assert requests.get(
            server.url + "/auth/v1/me",
            headers={"Authorization": "Bearer " + wide},
            timeout=15,
        ).ok
        with connect(wide) as reader:
            assert ids(reader) == []
        with connect(token) as writer, connect(token) as observer:
            writer.execute("INSERT INTO tx_rows (id,region) VALUES (1,'west')")
            assert ids(writer) == [(1,)]
            assert ids(observer) == []
            observer.rollback()
            # Unrelated native changes must leave a staged OAuth write valid.
            admin.post("/auth/v1/users/admin/api-keys", {"name": "integration-only"})
            admin.post("/auth/v1/users/unrelated", {"password": "password123"})
            admin.put(
                "/auth/v1/subjects/role:unrelated/row-filters/tx_rows",
                {"term": {"region": "north"}},
            )
            writer.commit()
            assert ids(observer) == [(1,)]
            observer.commit()
            writer.execute("INSERT INTO tx_rows (id,region) VALUES (2,'west')")
            writer.rollback()
            assert ids(observer) == [(1,)]
            observer.rollback()
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                writer.execute("SELECT id FROM restricted_rows")
            writer.rollback()
            assert ids(writer) == [(1,)]
            writer.commit()
            # Even a valid table writer cannot create a persistent two-phase
            # transaction that would need a local catalog identity to recover.
            writer.execute("INSERT INTO tx_rows (id,region) VALUES (5,'west')")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                writer.execute("PREPARE TRANSACTION 'oauth_detached'")
            writer.rollback()
            assert ids(observer) == [(1,)]

        # An expired credential cannot commit a write it staged when valid.
        with closing(connect(short)) as expiring:
            expiring.execute("INSERT INTO tx_rows (id,region) VALUES (3,'west')")
            assert ids(expiring) == [(1,), (3,)]
            time.sleep(max(0, expiry - time.time() + 0.1))
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                expiring.commit()

        # Also fence a transaction on a local authorization revision change.
        with closing(connect(token)) as changing:
            assert ids(changing) == [(1,)]
            changing.execute("INSERT INTO tx_rows (id,region) VALUES (4,'east')")
            admin.put(
                f"/auth/v1/subjects/{role}/row-filters/tx_rows",
                {"term": {"region": "west"}},
            )
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                changing.commit()
        with psycopg.connect(
            host="127.0.0.1",
            port=port,
            dbname="default",
            user="admin",
            password=AUTH_BOOTSTRAP_PASSWORD,
            sslmode="disable",
            autocommit=True,
        ) as local:
            assert ids(local) == [(1,)]
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("source_mode", ["discovery", "direct"])
@pytest.mark.parametrize(
    "policy,group,leaf,accepted",
    [
        (None, "X25519MLKEM768", "rsa", True),
        (None, "CurveP384", "rsa", False),
        ("require_mlkem1024", "SecP384r1MLKEM1024", "rsa", True),
        ("require_mlkem1024", "X25519MLKEM768", "rsa", False),
        ("require_mlkem1024", "CurveP384", "rsa", False),
        ("require_mlkem1024_mldsa87", "CurveP384", "pq", False),
        ("require_mlkem1024_mldsa87", "X25519MLKEM768", "pq", False),
        ("require_mlkem1024_mldsa87", "SecP384r1MLKEM1024", "pq", True),
        ("require_mlkem1024_mldsa87", "SecP384r1MLKEM1024", "classical", False),
    ],
    ids=[
        "default",
        "classical-kex",
        "mlkem1024",
        "smaller-group",
        "mlkem1024-classical",
        "strict-classical",
        "strict-smaller",
        "strict",
        "classical-cert",
    ],
)
def test_standalone_oauth_discovery(
    tmp_path, policy, group, leaf, accepted, source_mode, record_property
):
    import shutil
    from concurrent.futures import ThreadPoolExecutor
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file() or not shutil.which(ISSUER_GO):
        pytest.skip("requires standalone Antfly and Go")
    # The loopback proxy offers one TLS group and records each negotiated GET.
    proxy = os.environ.get("ANTFLY_ISSUER_PROXY")
    if not proxy:
        proxy = tmp_path / "oauth-tls-proxy"
        source = Path(__file__).resolve().parents[1] / "fixtures/s3_tls_proxy/main.go"
        subprocess.run(
            [ISSUER_GO, "build", "-o", proxy, source],
            check=True,
            timeout=120,
            env={**os.environ, "GOWORK": "off"},
        )
    if leaf == "rsa":
        openssl = os.environ.get("ANTFLY_PQ_OPENSSL", "openssl")
        if not shutil.which(openssl):
            pytest.skip("requires OpenSSL for the RSA fixture")
        cert, key = tmp_path / "ca.pem", tmp_path / "key.pem"
        config = tmp_path / "openssl.cnf"
        config.write_text(
            "[req]\ndistinguished_name=dn\nx509_extensions=ext\n[dn]\n[ext]\nbasicConstraints=critical,CA:true\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n"
        )
        subprocess.run(
            [
                openssl,
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-keyout",
                str(key),
                "-out",
                str(cert),
                "-config",
                str(config),
            ],
            check=True,
            capture_output=True,
        )
        ca = cert
    else:
        identity = tmp_path / "tls"
        subprocess.run(
            [proxy, "--generate-test-identity", identity], check=True, timeout=30
        )
        ca = identity / "ca.pem"
        prefix = "classical-" if leaf == "classical" else ""
        cert, key = identity / f"{prefix}cert.pem", identity / f"{prefix}key.pem"
    flags = {
        "CurveP384": ["--classical"],
        "X25519MLKEM768": ["--mlkem768"],
        "SecP384r1MLKEM1024": [],
    }
    log = tmp_path / "oauth-tls.log"
    offline = threading.Event()
    downloads = []

    class Directory(BaseHTTPRequestHandler):
        def do_GET(self):
            if offline.is_set():
                self.send_error(503)
                return
            if self.path == "/.well-known/openid-configuration":
                body = json.dumps(
                    {"issuer": issuer, "jwks_uri": issuer + "/jwks"}
                ).encode()
            elif self.path == "/jwks":
                downloads.append(self.path)
                time.sleep(0.3)
                body = (tmp_path / "oauth.jwks").read_bytes()
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ExitStack() as cleanup:
        directory = cleanup.enter_context(
            ThreadingHTTPServer(("127.0.0.1", 0), Directory)
        )
        relay = cleanup.enter_context(
            subprocess.Popen(
                [
                    proxy,
                    "--issuer",
                    "--upstream",
                    f"http://127.0.0.1:{directory.server_port}",
                    "--cert",
                    cert,
                    "--key",
                    key,
                    *flags[group],
                ],
                stdout=subprocess.PIPE,
                stderr=cleanup.enter_context(log.open("w")),
                text=True,
            )
        )
        cleanup.callback(relay.terminate)
        issuer = relay.stdout.readline().strip()
        assert issuer.startswith("https://localhost:"), log.read_text()
        thread = threading.Thread(target=directory.serve_forever, daemon=True)
        thread.start()
        cleanup.callback(thread.join)
        cleanup.callback(directory.shutdown)
        old = _oauth_fixture(tmp_path, issuer)
        server = StandaloneAuthServer(
            binary,
            "127.0.0.1",
            find_free_port(),
            oauth={
                "issuer": issuer,
                "audience": "antfly",
                **(
                    {"discovery": True}
                    if source_mode == "discovery"
                    else {"jwks_uri": issuer + "/jwks"}
                ),
                "jwks_ca_file": str(ca),
                **({"jwks_tls_key_exchange": policy} if policy else {}),
                "jwks_refresh_seconds": 5,
                "jwks_max_age_seconds": 12,
                "table_grants": [
                    {"role": "role:engineering", "table": "docs", "operation": "read"}
                ],
                "mappings": [{"group": "engineering", "role": "role:engineering"}],
            },
        )
        cleanup.callback(server.stop)
        api = AuthApi(server.api_url, server)

        def status(token):
            api.s.headers["Authorization"] = "Bearer " + token
            return api.request_raw("GET", "/auth/v1/me").status_code

        def burst(token):
            # AuthApi serializes access to its requests.Session, so use
            # independent sockets to exercise overlapping admissions.
            barrier = threading.Barrier(12)

            def login(_):
                barrier.wait(timeout=10)
                return requests.get(
                    server.url + "/auth/v1/me",
                    headers={"Authorization": "Bearer " + token},
                    timeout=12,
                ).status_code

            with ThreadPoolExecutor(max_workers=12) as pool:
                assert list(pool.map(login, range(12))) == [200] * 12

        if not accepted:
            assert status(old) == 503
            trace = log.read_text()
            assert f"ClientHello for {group}" in trace
            reason, message = (
                (
                    "signature",
                    "peer doesn't support any of the certificate's signature algorithms",
                )
                if leaf == "classical"
                else ("group", "no key exchanges supported by both client and server")
            )
            failures = [
                line for line in trace.splitlines() if "TLS handshake error" in line
            ]
            assert failures and all(line.endswith(message) for line in failures)
            assert not downloads and "issuer " not in trace
            record_property(
                "issuer_rejection",
                f"{source_mode} {policy or 'require_hybrid'} {group} {leaf} {reason}",
            )
            return

        def record_download(phase, offset):
            sessions = [
                line.split("issuer ", 1)[1]
                for line in log.read_text().splitlines()
                if "issuer " in line
            ]
            routes = ["discovery", "jwks"] if source_mode == "discovery" else ["jwks"]
            assert len(sessions) == offset + len(routes)
            for route, session in zip(routes, sessions[offset:], strict=True):
                assert session.startswith(f"GET {route} TLS 1.3 {group} ")
                record_property(
                    "issuer_session",
                    f"{source_mode} {phase} {policy or 'require_hybrid'} {leaf} {session}",
                )
            return len(sessions)

        burst(old)
        offset = record_download("initial", 0)
        assert len(downloads) == 1
        new = _oauth_fixture(tmp_path, issuer)
        time.sleep(5.1)
        burst(new)
        record_download("rotated", offset)
        assert len(downloads) == 2
        assert status(old) == 401
        offline.set()
        time.sleep(5.1)
        assert status(new) == 200
        time.sleep(7.1)
        assert status(new) == 503


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_standalone_ranked_grant_revocation(
    tmp_path,
    inference_reranker_server,
    progressive_openai_embedder,
    storage_engine,
    record_property,
):
    """A regrant during reranking cannot release an earlier ranked page or graph."""
    import shutil

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file() or (
        storage_engine == "local" and not shutil.which(ISSUER_GO)
    ):
        pytest.skip("requires standalone Antfly and Go")
    issuer = "https://id.example"
    role = "role:engineering"
    # The standalone runtime admits mapped identities only on local storage.
    # Lite uses an independently revocable native bearer credential.
    lite = storage_engine == "lite"
    ring = None
    if lite:
        ring = tmp_path / "file-keyring.json"
        ring.touch(mode=0o600)
        ring.write_text(
            json.dumps(
                {
                    "active": "owner",
                    "keys": [{"id": "owner", "key": os.urandom(32).hex()}],
                }
            )
        )
    server = StandaloneAuthServer(
        binary,
        "127.0.0.1",
        find_free_port(),
        storage_engine=storage_engine,
        file_keyring=ring,
        oauth=None
        if lite
        else {
            "issuer": issuer,
            "audience": "antfly",
            "jwks_file": str(tmp_path / "oauth.jwks"),
            "mappings": [{"group": "engineering", "role": role}],
            "table_grants": [{"role": role, "table": "docs", "operation": "read"}],
        },
    )
    model = inference_reranker_server
    try:
        admin = AuthApi(server.api_url, server)
        admin.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
        admin.create_table("docs")
        admin.post(
            "/tables/docs/indexes/links",
            {"type": "graph", "edge_types": [{"name": "cites", "field": "links"}]},
        )
        admin.put(
            "/tables/docs/artifacts/dense/enrichment",
            {
                "kind": "embedding",
                "field": "body",
                "expected_dims": 3,
                "producer": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": progressive_openai_embedder.url,
                },
            },
        )
        admin.post(
            "/tables/docs/indexes/semantic",
            {"type": "embeddings", "sources": [{"artifact": "dense"}]},
        )
        admin.batch_write(
            "docs",
            {
                "sync_level": "enrichments",
                "inserts": {
                    "origin": {
                        "body": "classified comet",
                        "region": "west",
                        "links": ["destination"],
                    },
                    "destination": {"body": "protected target", "region": "east"},
                },
            },
        )
        if lite:
            with (server.root / "db.aflite").open("rb") as stream:
                assert b"antfly/lite-file-key/aes256-gcm/v1" in stream.read(65536)
            admin.post(
                "/auth/v1/users/reader",
                {
                    "password": "reader",
                    "initial_policies": [
                        {"resource_type": "table", "resource": "docs", "type": "read"}
                    ],
                },
            )
            keys = "/auth/v1/users/reader/api-keys"
            token = admin.post(keys, {"name": "reader"})["encoded"]
            policy = "/auth/v1/users/reader/row-filters/docs"
        else:
            token = _oauth_fixture(tmp_path, issuer)
            policy = f"/auth/v1/subjects/{role}/row-filters/docs"
        reader = AuthApi(server.api_url, server)
        reader.s.headers["Authorization"] = "Bearer " + token
        path = "/tables/docs/query"
        query = {
            "full_text_search": {"field": "body", "match": "comet"},
            "highlight": {"fields": ["body"]},
            "aggregations": {
                "regions": {"type": "terms", "field": "region", "size": 10}
            },
            "graph_queries": {
                "walk": {
                    "index": "links",
                    "traverse": {
                        "start": {"result_ref": "$query_results", "limit": 1},
                        "edge_types": ["cites"],
                        "max_depth": 1,
                    },
                }
            },
            "reranker": {
                "provider": "antfly",
                "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
                "url": model.url,
                "field": "body",
            },
            "profile": True,
            "limit": 10,
        }

        def visible():
            page = reader.post(path, query)["responses"][0]
            assert page["profile"]["reranker"]["documents_reranked"] == 1
            (hit,) = page["hits"]["hits"]
            assert hit["_id"] == "origin" and hit["_highlights"]["body"]
            assert page["aggregations"]["regions"]["buckets"][0]["key"] == "west"
            assert [n["key"] for n in page["graph_results"]["walk"]["nodes"]] == [
                "destination"
            ]

        def during_model(change, credential=token, *, provider=model, payload=query):
            changed = threading.Event()

            def before_reply(inputs=None):
                if inputs is not None and payload["semantic_search"] not in inputs:
                    return
                provider.before_reply = None
                change()
                changed.set()

            provider.before_reply = before_reply
            response = reader.request_raw(
                "POST",
                path,
                json=payload,
                headers={"Authorization": "Bearer " + credential},
            )
            assert changed.is_set(), response.text
            return response

        def withheld(response):
            assert response.status_code == 403, response.text
            for marker in (
                "classified",
                "origin",
                "destination",
                "west",
                '"hits"',
                '"graph_results"',
                '"_highlights"',
                '"aggregations"',
                '"profile"',
            ):
                assert marker not in response.text

        def revoke_and_regrant():
            admin.put(policy, {"term": {"region": "north"}})
            # Observe effective revocation on a separate connection before regrant.
            hidden = requests.get(
                reader.url + "/tables/docs/documents/origin",
                headers={"Authorization": "Bearer " + token},
                timeout=10,
            )
            assert hidden.status_code == 404
            admin.delete(policy)

        def unrelated():
            admin.put(
                "/auth/v1/subjects/role:unrelated/row-filters/docs",
                {"term": {"region": "north"}},
            )

        visible()
        if not lite:
            allowed = during_model(unrelated)
            assert allowed.status_code == 200, allowed.text
            assert allowed.json()["responses"][0]["hits"]["hits"][0]["_id"] == "origin"
        withheld(during_model(revoke_and_regrant))
        record_property("ranked_revocation", "rerank-regrant")
        visible()

        # A policy change in query embedding must also prevent sending
        # the candidate documents to a downstream model.
        semantic = {
            **query,
            "indexes": ["semantic"],
            "semantic_search": "comet revision check",
        }
        before = model.requests_received
        withheld(
            during_model(
                revoke_and_regrant,
                provider=progressive_openai_embedder,
                payload=semantic,
            )
        )
        assert model.requests_received == before
        record_property("ranked_revocation", "embedding-regrant")
        page = reader.post(path, semantic)["responses"][0]
        assert page["profile"]["reranker"]["documents_reranked"] > 0
        assert model.requests_received > before

        if lite:
            temporary = admin.post(keys, {"name": "revoke"})
            retired = temporary["encoded"]

            def invalidate():
                admin.delete(f"{keys}/{temporary['key_id']}")
        else:
            # Park only the last few seconds of the token's life inside the model.
            retired = (tmp_path / "expiring.jwt").read_text()
            expiry = json.loads(base64.urlsafe_b64decode(retired.split(".")[1] + "=="))[
                "exp"
            ]
            time.sleep(max(0, expiry - time.time() - 4))

            def invalidate():
                time.sleep(max(0, expiry - time.time() + 0.1))

        withheld(during_model(invalidate, retired))
        before = model.requests_received
        retry = reader.request_raw(
            "POST", path, json=query, headers={"Authorization": "Bearer " + retired}
        )
        assert retry.status_code == 401, retry.text
        assert model.requests_received == before
        visible()
        record_property(
            "ranked_revocation",
            "encrypted-lite-key-revoked" if lite else "mapped-token-expired",
        )
    finally:
        progressive_openai_embedder.before_reply = None
        model.before_reply = None
        server.stop()


@pytest.mark.parametrize("restart", [False, True], ids=["offline", "serve"])
def test_released_auth_directory_enrollment(
    tmp_path, pinned_plaintext_writer, monkeypatch, restart
):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StandaloneAuthServer(pinned_plaintext_writer, "127.0.0.1", 0)
    try:
        api = AuthApi(server.api_url, server)
        api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
        name = "reader-" + os.urandom(12).hex()
        user = "/auth/v1/users/" + name
        api.post(
            user,
            {
                "password": os.urandom(24).hex(),
                "initial_policies": [
                    {"resource": "docs", "resource_type": "table", "type": "read"}
                ],
            },
        )
        predicate = {"term": {"tenant": name}}
        api.put(user + "/row-filters/docs", predicate)
        key = api.post(user + "/api-keys", {"name": "upgrade"})
        api.s.headers["Authorization"] = "Bearer " + key["encoded"]
        assert api.get("/auth/v1/me")["username"] == name
        server.proc.terminate()
        server.proc.wait(timeout=30)
        source = server.root / "metadata" / "auth"
        assert source.is_dir()
        protected = source.with_name("protected-auth")
        old, new = tmp_path / "first.json", tmp_path / "second.json"
        for path in (old, new):
            path.touch(mode=0o600)
            path.write_text(
                json.dumps(
                    {
                        "active": path.stem,
                        "keys": [{"id": path.stem, "key": os.urandom(32).hex()}],
                    }
                )
            )

        def storage(*args, reject=False):
            result = subprocess.run(
                [binary, "storage", *args], check=False, capture_output=True, timeout=60
            )
            assert (result.returncode == 0) != reject, (args, result.stderr)
            if not reject and result.stdout:
                return json.loads(result.stdout)

        migrate = ("encrypt-auth-store", source, protected, old)
        verify = ("verify-auth-store", protected)
        storage("encrypt-auth-store", source, source / "invalid", old, reject=True)
        before = storage(*migrate)
        assert before["owner"].startswith("antfly/auth-store/v1/")
        assert before["directory"]["key_dependency"]["member"] == before["owner"]
        assert before["directory"]["wrapping_key_id"] == "first"
        assert before["user_records"] > 0 and before["policy_records"] >= 2
        assert not (source / "directory.key").exists()
        assert not (protected / "chatgpt").exists()
        storage(*migrate, reject=True)
        assert storage(*verify, old) == before
        storage(*verify, new, reject=True)
        storage("rewrap-directory-primary", protected, before["owner"], old, new)
        storage(*verify, old, reject=True)
        after = storage(*verify, new)
        assert after["directory"]["store_id"] == before["directory"]["store_id"]
        assert after["directory"]["wrapping_key_id"] == "second"
        assert after["directory"]["sha256"] != before["directory"]["sha256"]
        from retained_root import check_auth_retirement

        check_auth_retirement(binary, tmp_path, protected, after, new)
        identity = protected / "root_identity.checkpoint"
        if os.name == "posix":
            assert identity.stat().st_mode & 0o077 == 0
        saved = identity.rename(tmp_path / "saved.identity")
        storage(*verify, new, reject=True)
        assert not identity.exists()
        saved.rename(identity)
        for path in protected.rglob("*"):
            if path.is_file():
                assert name.encode() not in path.read_bytes()
        if restart:
            source.rename(source.with_name("original-auth"))
            protected.rename(source)
            monkeypatch.setenv("ANTFLY_AUTH_DIRECTORY_KEYRING", str(new))
            server.command = (binary, *server.command[1:])
            for _ in range(2):
                server.restart()
                api.s.headers["Authorization"] = "Bearer " + key["encoded"]
                assert api.get("/auth/v1/me")["username"] == name
                api.s.headers["Authorization"] = _basic_auth(
                    "admin", AUTH_BOOTSTRAP_PASSWORD
                )
                assert api.get(user + "/row-filters/docs")["filter"] == predicate
    finally:
        server.stop()
