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

"""Shared fixtures for antfly-zig E2E tests.

Usage:
    ANTFLY_SERVERLESS_URL=http://127.0.0.1:8080 uv run --project e2e/antfly pytest e2e/antfly

    # Start a local standalone binary automatically:
    ANTFLY_BIN=./zig-out/bin/antfly uv run --project e2e/antfly pytest e2e/antfly

    # Run stateful tests against an existing server:
    ANTFLY_STATEFUL_URL=http://127.0.0.1:8080 uv run --project e2e/antfly pytest e2e/antfly/test_schema_migration.py
    # For Go Antfly, also set ANTFLY_STATEFUL_API_ROOT=/db/v1.

    # Or start the local unified stateful entrypoint automatically:
    ANTFLY_BIN=./zig-out/bin/antfly uv run --project e2e/antfly pytest e2e/antfly/test_schema_migration.py

Modules marked ``reuse_antfly_process`` share one local process and clean their
tables after each test. Set ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 to compare or
debug those modules with the original one-process-per-test isolation.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote, unquote, urlparse

import pytest
import requests
from helpers import create_index_with_retry, start_http_server, write_private_fixture
from port_reservations import LoopbackPortReservations, find_free_port

pytest_plugins = ("e2e_scheduler",)

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ANTFLY_BIN = REPO_ROOT / "zig-out" / "bin" / "antfly"


def publication_retry_delay(
    response: requests.Response | None, interval_s: float
) -> float | None:
    """Retry only explicit publication contention, never arbitrary server errors.

    The current runtime emits Retry-After delta-seconds for temporary authority
    failures. A 503 without that signal (e.g. missing source resolution) needs
    intervention. This policy must not be applied to document mutation POSTs.
    """
    if response is None:
        return None
    if response.status_code == 409:
        return interval_s
    if response.status_code != 503:
        return None
    retry_after = response.headers.get("Retry-After", "").strip()
    if not re.fullmatch(r"[0-9]+", retry_after):
        return None
    return max(interval_s, float(retry_after))


class TableCreateReadiness:
    """Bind a pending statement timeline to the physical table that reported it."""

    def __init__(self):
        self.pending_id: int | None = None

    def observe(self, table: dict) -> bool:
        if "statement_ready" not in table:
            # Lite, SQL and historical controls can omit the marker entirely.
            assert self.pending_id is None, "table lost its statement readiness marker"
            return True
        ready = table["statement_ready"]
        assert isinstance(ready, bool), "invalid statement readiness marker"
        raw = table.get("table_id")
        assert (
            type(raw) in (str, int)
            and re.fullmatch(r"[1-9][0-9]{0,19}", str(raw))
            and int(raw) < 2**64
        ), "missing or invalid physical table ID"
        table_id = int(raw)
        if self.pending_id is not None:
            assert table_id == self.pending_id, "table changed identity during CREATE"
        elif not ready:
            self.pending_id = table_id
        return ready


def finish_create_table(api, table_name: str, response, *, timeout_s: float = 30.0):
    """Resolve a committed create by observation, never by replaying its POST."""
    created = api._check(response)
    api._created_tables.add(table_name)
    return observe_committed_create(
        table_name,
        created,
        lambda: api._request("GET", f"/tables/{table_name}"),
        api._check,
        http_status=response.status_code,
        timeout_s=timeout_s,
    )


def observe_committed_create(
    table_name, created, get_table, check, *, http_status=202, timeout_s=30.0
):
    """Observe a committed CREATE until the same physical table is ready."""
    readiness = TableCreateReadiness()
    if http_status == 202:
        if created.get("status") not in (
            "committed_visibility_pending",
            "committed_repair_required",
        ):
            raise AssertionError(
                f"Table create needs intervention: {table_name}: {created}"
            )
    elif not isinstance(created, dict) or readiness.observe(created):
        return created
    deadline = time.monotonic() + timeout_s
    last = created
    while time.monotonic() < deadline:
        observed = get_table()
        if observed.status_code == 200:
            last = check(observed)
            if (last.get("name") or last.get("table_name")) == table_name:
                if readiness.observe(last):
                    return last
        elif observed.status_code not in (404, 500, 503):
            check(observed)
            raise AssertionError(
                f"Unexpected table observation: {observed.status_code}"
            )
        time.sleep(0.1)
    raise AssertionError(
        f"Committed table create did not become visible: {table_name}: {last}"
    )


def annotate_metadata_table_names(
    snapshot: dict[str, Any], public_api_urls: list[str], *, timeout_s: float = 1.0
) -> dict[str, Any]:
    """Join public labels to physical metadata by immutable ID for diagnostics.

    Keep ``name`` untouched: internal mutation routes must use storage names.
    Polling callers retry if public catalog visibility is temporarily behind.
    """
    if not any(
        str(table.get("name", "")).startswith("table:")
        for table in snapshot.get("tables", [])
    ):
        return snapshot
    for base in public_api_urls:
        try:
            response = requests.get(base.rstrip("/") + "/tables", timeout=timeout_s)
            response.raise_for_status()
            names = {int(table["table_id"]): table["name"] for table in response.json()}
            for table in snapshot.get("tables", []):
                if int(table.get("table_id", 0)) in names:
                    table["logical_name"] = names[int(table["table_id"])]
            return snapshot
        except (requests.RequestException, ValueError, KeyError, TypeError):
            continue
    return snapshot


E2E_BACKUP_CONNECTION = "e2e-backups"
AUTH_BOOTSTRAP_PASSWORD = "e2e-bootstrap-password"
ANTFLY_PUBLIC_API_ROOT = "/db/v1"
ANTFLY_INTERNAL_API_ROOT = "/internal/v1"
INFERENCE_PUBLIC_API_ROOT = "/ai/v1"
EMBEDDINGGEMMA2_MODEL = "google/embeddinggemma-2:bf16-safetensors-bundle-v1"
EMBEDDINGGEMMA2_FILES = (
    "model.safetensors",
    "config.json",
    "tokenizer.json",
    "tokenizer.model",
    "tokenizer_config.json",
    "chat_template.jinja",
    "preprocessor_config.json",
    "processor_config.json",
    "modules.json",
    "sentence_bert_config.json",
    "config_sentence_transformers.json",
    "1_Pooling/config.json",
    "2_Normalize/config.json",
    "model_manifest.json",
    ".antfly-download-complete.json",
)
ALLOW_REAL_MODEL_DOWNLOAD_ENV = "ANTFLY_E2E_ALLOW_REAL_MODEL_DOWNLOAD"
FAILURE_LOG_TAIL_LIMIT = 20_000
SERVER_LOG_DIAGNOSTIC_MARKER = "\nserver logs:\n"

# Distributed binaries fail fast without an isolated internal RPC identity.
# Every subprocess launched by this pytest tree inherits this test-only key;
# production deployments must provision their own random credential as
# documented in docs/reference/secrets.md.
os.environ.setdefault(
    "ANTFLY_INTERNAL_SERVICE_SECRET",
    "antfly-e2e-dedicated-internal-service-secret-v1",
)
os.environ.setdefault("ANTFLY_INTERNAL_SERVICE_ISSUER", "antfly-e2e")
os.environ.setdefault(
    "ANTFLY_SETTING_AUTHORITY_SECRET",
    "antfly-e2e-setting-authority-secret-v1",
)
os.environ.setdefault("ANTFLY_SETTING_AUTHORITY_ISSUER", "antfly-e2e")


def internal_service_headers() -> dict[str, str]:
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "iss": os.environ["ANTFLY_INTERNAL_SERVICE_ISSUER"],
        "sub": "antfly-e2e-client",
        "aud": "antfly-internal-v1",
        "principal_kind": "service",
        "admin": True,
        "iat": now,
        "exp": now + 60,
    }

    def encode(value: dict[str, object]) -> str:
        raw = json.dumps(value, separators=(",", ":"), sort_keys=True).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()

    signing_input = f"{encode(header)}.{encode(payload)}"
    signature = hmac.new(
        os.environ["ANTFLY_INTERNAL_SERVICE_SECRET"].encode(),
        signing_input.encode(),
        hashlib.sha256,
    ).digest()
    encoded_signature = base64.urlsafe_b64encode(signature).rstrip(b"=").decode()
    return {"X-Antfly-Trusted-Principal": f"{signing_input}.{encoded_signature}"}


def setting_authority_header(body: bytes, purpose: str) -> dict[str, str]:
    expires = int(time.time()) + 60
    key = hmac.digest(
        os.environ["ANTFLY_SETTING_AUTHORITY_SECRET"].encode(),
        b"antfly/sql-setting-authority/key/v1",
        "sha256",
    )
    payload = (
        b"sql-setting-catalog-v1"
        + os.environ["ANTFLY_SETTING_AUTHORITY_ISSUER"].encode()
        + b"\0"
        + purpose.encode()
        + expires.to_bytes(8, "little", signed=True)
        + hashlib.sha256(body).digest()
    )
    return {
        "X-Antfly-Setting-Grant": f"v1:{expires}:{hmac.digest(key, payload, 'sha256').hex()}"
    }


def resolve_binary_path(binary: str) -> str:
    return str(Path(binary).expanduser().resolve())


def _pinned_plaintext_writer(prefix):
    """Apply the same release and digest checks to direct pytest invocations."""
    source = os.environ.get(f"{prefix}_BIN")
    pin = os.environ.get(f"{prefix}_SHA256")
    if not source and not pin:
        pytest.skip("requires a digest-pinned released plaintext writer")
    if not source or not pin:
        pytest.fail(f"set both {prefix}_BIN and {prefix}_SHA256")
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
        from recovery.local_transport import check_released_writer, fingerprint

    configured = {
        "released": source,
        "antfly": os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)),
    }
    paths = {name: Path(resolve_binary_path(raw)) for name, raw in configured.items()}
    builds = {name: fingerprint(path) for name, path in paths.items()}
    check_released_writer(paths["released"], builds, pin)
    yield str(paths["released"])
    for name, raw in configured.items():
        path = Path(resolve_binary_path(raw))
        if path != paths[name] or fingerprint(path) != builds[name]:
            raise ValueError(f"executable changed during qualification: {name}")


@pytest.fixture
def pinned_plaintext_writer():
    yield from _pinned_plaintext_writer("ANTFLY_RELEASED_RAFT")


@pytest.fixture
def pinned_lake_plaintext_writer():
    yield from _pinned_plaintext_writer("ANTFLY_RELEASED_LAKE")


@pytest.fixture
def pinned_lite_plaintext_writer():
    yield from _pinned_plaintext_writer("ANTFLY_PRE_ENCRYPTION_LITE")


def preserve_e2e_root() -> bool:
    value = os.environ.get("ANTFLY_E2E_PRESERVE_ROOT", "")
    return value != "" and value not in {"0", "false", "False"}


def preserve_failed_e2e_root() -> bool:
    value = os.environ.get("ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE", "")
    return value != "" and value not in {"0", "false", "False"}


def maybe_preserve_tempdir(
    tempdir: tempfile.TemporaryDirectory[str],
    *,
    failed: bool = False,
) -> bool:
    if not preserve_e2e_root() and not (failed and preserve_failed_e2e_root()):
        return False
    tempdir._finalizer.detach()
    print(f"preserving e2e tempdir: {tempdir.name}")
    return True


_DEFERRED_MODULE_TEMPDIRS = pytest.StashKey[list[tempfile.TemporaryDirectory[str]]]()


def defer_module_tempdir_cleanup(
    module: pytest.Module, tempdir: tempfile.TemporaryDirectory[str]
) -> None:
    # Keep ownership until the report for the module's last teardown is ready.
    module.stash.setdefault(_DEFERRED_MODULE_TEMPDIRS, []).append(tempdir)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[object]):
    outcome = yield
    report = outcome.get_result()
    setattr(item, f"rep_{report.when}", report)
    module = item.getparent(pytest.Module)
    if report.when != "teardown" or module is None:
        return
    pending = module.stash.get(_DEFERRED_MODULE_TEMPDIRS, [])
    if not pending:
        return
    del module.stash[_DEFERRED_MODULE_TEMPDIRS]
    failed = any(
        phase_report is not None and phase_report.failed
        for module_item in item.session.items
        if module_item.getparent(pytest.Module) is module
        for phase in ("setup", "call", "teardown")
        for phase_report in (getattr(module_item, f"rep_{phase}", None),)
    )
    for tempdir in pending:
        if not maybe_preserve_tempdir(tempdir, failed=failed):
            try:
                tempdir.cleanup()
            except OSError as err:
                # Cleanup now runs after fixture teardown; attach errors to its
                # report rather than turning them into a pytest internal error.
                diagnostic = f"E2E directory cleanup failed for {tempdir.name}: {err}"
                report.longrepr = (
                    f"{report.longrepr}\n{diagnostic}"
                    if report.longrepr is not None
                    else diagnostic
                )
                report.outcome = "failed"
                failed = True


def default_antfly_api_root(binary: str) -> str:
    return ANTFLY_PUBLIC_API_ROOT if Path(binary).name == "antfly" else ""


def with_api_root(base_url: str, root: str) -> str:
    normalized_root = root.strip()
    normalized_base = base_url.rstrip("/")
    if normalized_root and normalized_root != "/":
        if not normalized_root.startswith("/"):
            normalized_root = f"/{normalized_root}"
        normalized_base = f"{normalized_base}{normalized_root.rstrip('/')}"
    return normalized_base


def prefixed_api_path(root: str, path: str) -> str:
    normalized_root = root.rstrip("/")
    normalized_path = path.strip()
    if not normalized_path:
        return normalized_root or "/"
    if not normalized_path.startswith("/"):
        normalized_path = f"/{normalized_path}"
    return f"{normalized_root}{normalized_path}"


def antfly_public_api_url(
    base_url: str, *, binary: str | None = None, root: str | None = None
) -> str:
    if root is None:
        root = (
            default_antfly_api_root(binary)
            if binary is not None
            else ANTFLY_PUBLIC_API_ROOT
        )
    return with_api_root(base_url, root)


def lookup_key_path(table_name: str, key: str) -> str:
    return f"/tables/{table_name}/documents/{quote(key, safe='')}"


def antfly_internal_api_path(path: str) -> str:
    return prefixed_api_path(ANTFLY_INTERNAL_API_ROOT, path)


def inference_public_api_url(base_url: str) -> str:
    return with_api_root(base_url, INFERENCE_PUBLIC_API_ROOT)


def wait_for_server(
    url: str,
    timeout: float = float(os.environ.get("ANTFLY_E2E_SERVER_START_TIMEOUT_S", "30.0")),
    path: str = "/status",
    *,
    allow_unauthorized: bool = False,
    processes: list[tuple[str, subprocess.Popen[Any]]] | None = None,
    listener_ready: Callable[[], bool] | None = None,
    required_successes: int = 2,
) -> bool:
    deadline = time.monotonic() + timeout
    consecutive_successes = 0
    while time.monotonic() < deadline:
        if _dead_process_statuses(processes):
            return False
        if listener_ready is not None and not listener_ready():
            time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
            continue
        try:
            request_timeout = max(0.1, min(2.0, deadline - time.monotonic()))
            resp = requests.get(f"{url}{path}", timeout=request_timeout)
            if _dead_process_statuses(processes):
                return False
            if resp.ok or allow_unauthorized and resp.status_code == 401:
                consecutive_successes += 1
                if consecutive_successes >= required_successes:
                    return True
            else:
                consecutive_successes = 0
        except requests.RequestException:
            consecutive_successes = 0
        time.sleep(0.25)
    return False


def wait_for_listener(url: str, timeout: float = 5.0) -> bool:
    parsed = urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port
    if port is None:
        return False
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def comparison_progress(phase, **fields):
    # Preserve the last observation separately from a completed report.
    if path := os.getenv("ANTFLY_COMPARISON_PROGRESS"):
        write_private_fixture(
            Path(path), dict(phase=phase, sampled_ns=time.monotonic_ns(), **fields)
        )


def _start_stateful_server_with_retry(
    binary: str,
    port: int,
    *,
    raft_data_config: dict | None = None,
    enroll_store_root: bool = True,
) -> PublicAntflyServer | StandaloneAntflyServer | StatefulAntflyServer:
    if Path(binary).name != "antfly":
        return PublicAntflyServer(binary, "127.0.0.1", port)

    last_error: RuntimeError | None = None
    for _ in range(3):
        try:
            if (
                raft_data_config is not None
                or os.environ.get("ANTFLY_E2E_STATEFUL_RAFT") == "1"
            ):
                return StatefulAntflyServer(
                    binary,
                    "127.0.0.1",
                    port,
                    data_config=raft_data_config,
                    # A withheld root must still have an authenticated admin.
                    metadata_auth_enabled=True,
                    enroll_store_root=enroll_store_root,
                )
            return StandaloneAntflyServer(binary, "127.0.0.1", port)
        except RuntimeError as exc:
            last_error = exc
            time.sleep(0.5)
    assert last_error is not None
    raise last_error


def _uses_reusable_antfly_process(request: pytest.FixtureRequest) -> bool:
    disabled = os.environ.get("ANTFLY_E2E_DISABLE_PROCESS_REUSE", "").lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    force_fresh = request.node.get_closest_marker("fresh_antfly_process") is not None
    return (
        not disabled
        and not force_fresh
        and request.node.get_closest_marker("reuse_antfly_process") is not None
    )


class ReusableAntflyRuntime:
    """A module-owned server shared by explicitly opted-in API tests."""

    def __init__(
        self,
        server: PublicAntflyServer | StandaloneAntflyServer | StatefulAntflyServer,
        *,
        default_api_root: str,
    ):
        self.server = server
        self.default_api_root = default_api_root
        self.test_failed = False


def _cleanup_created_tables(api: Any, table_names: set[str]) -> list[str]:
    """Remove resources owned by one test and return any cleanup diagnostics."""

    cleanup_errors: list[str] = []
    for table_name in sorted(table_names, reverse=True):
        try:
            _delete_created_table(api, table_name)
        except (requests.RequestException, RuntimeError) as err:
            cleanup_errors.append(f"{table_name}: {err}")
    return cleanup_errors


def _delete_created_table(api: Any, table_name: str) -> None:
    # DELETE is idempotent: a lost response may mean the table is already gone.
    # Retry transport failures within one cleanup deadline, but never hide an
    # exited server or a real HTTP error behind a later successful request.
    deadline = time.monotonic() + 30
    for attempt in range(3):
        raise_if_server_process_exited(api._server)
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise requests.Timeout(
                    "table cleanup deadline expired before request lock"
                )
            if not api._request_lock.acquire(timeout=remaining):
                raise requests.Timeout(
                    "table cleanup timed out waiting for request lock"
                )
            try:
                # Lock acquisition may consume the deadline, including when
                # the waiter is descheduled just as the lock becomes available.
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise requests.Timeout(
                        "table cleanup deadline expired before DELETE"
                    )
                response = api.s.delete(
                    f"{api.url}/tables/{quote(table_name, safe='')}",
                    timeout=remaining,
                )
            finally:
                api._request_lock.release()
        except (requests.ConnectionError, requests.Timeout) as err:
            raise_if_server_process_exited(api._server)
            remaining = deadline - time.monotonic()
            if attempt == 2 or remaining <= 0.1:
                raise_request_error_with_logs(err, api._server)
            print(
                f"retrying table cleanup for {table_name}: {type(err).__name__}: {err}"
            )
            time.sleep(0.1)
            continue
        except requests.RequestException as err:
            raise_request_error_with_logs(err, api._server)
        raise_if_server_process_exited(api._server)
        if response.status_code not in (200, 202, 204, 404):
            raise_request_error_with_logs(
                requests.HTTPError(
                    f"HTTP {response.status_code} {response.text[:500]}",
                    response=response,
                ),
                api._server,
            )
        return


def _created_table_from_path(path: str) -> str | None:
    parts = path.partition("?")[0].strip("/").split("/")
    if len(parts) != 2 or parts[0] != "tables" or not parts[1]:
        return None
    return unquote(parts[1])


class IndexReadinessProtocolError(AssertionError):
    """The server advertised canonical readiness with an invalid shape."""


def _canonical_index_readiness(status: dict[str, Any]) -> dict[str, Any] | None:
    if "readiness_state" in status:
        milestones = status.get("milestones")
        if not isinstance(milestones, dict):
            raise IndexReadinessProtocolError("status.milestones must be an object")
        readiness = {**status, "state": status["readiness_state"]}
        for field in ("queryable", "complete"):
            milestone = milestones.get(field)
            if not isinstance(milestone, dict):
                raise IndexReadinessProtocolError(
                    f"status.milestones.{field} must be an object"
                )
            readiness[field] = milestone.get("reached")
    elif "readiness" in status:
        readiness = status["readiness"]
    else:
        return None
    if not isinstance(readiness, dict):
        raise IndexReadinessProtocolError(
            "status.readiness must be an object when present, "
            f"got {type(readiness).__name__}"
        )
    state = readiness.get("state")
    if state not in {"pending", "queryable_partial", "ready", "failed"}:
        raise IndexReadinessProtocolError(
            f"status.readiness.state has unsupported value {state!r}"
        )
    for field in ("queryable", "complete"):
        if type(readiness.get(field)) is not bool:
            raise IndexReadinessProtocolError(
                f"status.readiness.{field} must be a boolean"
            )
    pending_reasons = readiness.get("pending_reasons")
    if not isinstance(pending_reasons, list) or not all(
        isinstance(reason, str) for reason in pending_reasons
    ):
        raise IndexReadinessProtocolError(
            "status.readiness.pending_reasons must be an array of strings"
        )
    published_revision = readiness.get("published_revision")
    target_revision = readiness.get("target_revision")
    for field, value in (
        ("published_revision", published_revision),
        ("target_revision", target_revision),
    ):
        if value is not None and type(value) is not int:
            raise IndexReadinessProtocolError(
                f"status.readiness.{field} must be an integer when present"
            )
    if (published_revision is None) != (target_revision is None):
        raise IndexReadinessProtocolError(
            "status.readiness.published_revision and target_revision "
            "must be provided together"
        )
    return readiness


def ready_index_status(
    index_info: dict[str, Any],
    *,
    until: Literal["queryable", "complete"],
    require_query_fresh: bool = False,
) -> dict[str, Any] | None:
    status = index_info.get("status")
    if status is None:
        return None
    if not isinstance(status, dict):
        return None
    if status.get("error"):
        return None
    # Current status owns readiness through milestone-specific facts. Once the
    # requested milestone is reached, background work belonging only to a
    # later milestone must not be reinterpreted as a blocker by this client.
    if isinstance(status.get("milestones"), dict):
        milestone = status["milestones"].get(until)
        readiness = _canonical_index_readiness(status)
        if not isinstance(milestone, dict) or milestone.get("reached") is not True:
            return None
        blockers = milestone.get("blockers")
        if not isinstance(blockers, list) or blockers:
            return None
        if readiness is None or readiness.get("state") == "failed":
            return None
        published_revision = readiness.get("published_revision")
        target_revision = readiness.get("target_revision")
        if published_revision is not None and published_revision < target_revision:
            return None
        if require_query_fresh and not _index_query_observation_fresh(status):
            return None
        return status

    # Released v0.3.x lake and serverless observations may lack milestones.
    readiness = _canonical_index_readiness(status)
    if readiness is None:
        return None
    if readiness.get("state") != "ready":
        return None
    if readiness.get("queryable") is not True or readiness.get("complete") is not True:
        return None
    published_revision = readiness.get("published_revision")
    target_revision = readiness.get("target_revision")
    # Revision receipts are optional for immutable serverless artifacts
    # that do not expose a replay domain. When a receipt is present, the
    # parser above guarantees a complete integer pair and readiness must
    # still fail closed until the published revision reaches its target.
    if published_revision is not None and published_revision < target_revision:
        return None
    if "backfill_state" in status and status.get("backfill_state") != "ready":
        return None
    if status.get("materialization_blocked", False):
        return None
    if status.get("rebuilding", status.get("backfill_active", False)):
        return None
    if isinstance(status.get("repair"), dict):
        return None
    if status.get("repair_degraded") is True:
        return None
    if status.get("repair_summary_ready") is False:
        return None
    repair_issue_count = status.get("repair_issue_count")
    if type(repair_issue_count) is int and repair_issue_count > 0:
        return None
    if status.get("dense_publish_pending", False):
        return None
    if status.get("replay_catch_up_required", False):
        return None
    if status.get("catch_up_active", False):
        return None
    coverage = status.get("coverage")
    if isinstance(coverage, dict):
        if coverage.get("observation_complete") is not True:
            return None
        mismatch_count = coverage.get("config_mismatch_group_count")
        if type(mismatch_count) is not int or mismatch_count != 0:
            return None
    if require_query_fresh and not _index_query_observation_fresh(status):
        return None
    return status


def _index_query_observation_fresh(status: dict[str, Any]) -> bool:
    expected_groups = status.get("expected_groups")
    fresh_groups = status.get("fresh_groups")
    if not isinstance(expected_groups, int) or expected_groups <= 0:
        return False
    if not isinstance(fresh_groups, int) or fresh_groups < expected_groups:
        return False
    if status.get("runtime_present") is not True:
        return False
    stale_groups = status.get("stale_groups")
    if isinstance(stale_groups, int) and stale_groups > 0:
        return False
    return status.get("runtime_fresh") is not False


def _index_ready_timeout_message(
    table_name: str,
    index_name: str,
    until: Literal["queryable", "complete"],
    timeout_s: float,
    last_info: dict[str, Any] | None,
    last_error: BaseException | None,
    server: Any,
) -> str:
    parts = [
        f"index did not reach {until} within {timeout_s}s table={table_name!r} index={index_name!r}",
    ]
    if last_info is not None:
        parts.append("[last index response]")
        parts.append(json.dumps(last_info, indent=2, sort_keys=True)[:12000])
    if last_error is not None:
        parts.append("[last poll error]")
        parts.append(repr(last_error))
    if server is not None:
        try:
            logs = server.debug_logs().strip()
        except (OSError, ValueError, RuntimeError) as exc:
            logs = f"<failed to read server logs: {exc!r}>"
        if logs:
            parts.append("[server logs tail]")
            parts.append(logs[-12000:])
    return "\n".join(parts)


def ready_serverless_build_status(status: dict[str, Any]) -> dict[str, Any] | None:
    if status.get("head_version", 0) < 1 or status.get("published_wal_end_lsn", 0) < 1:
        return None
    pending_families = status.get("pending_materialization_families")
    full_text_pending = isinstance(pending_families, dict) and pending_families.get(
        "full_text", False
    )
    chunk_preview_pending = isinstance(pending_families, dict) and pending_families.get(
        "chunk_preview", False
    )
    if full_text_pending:
        return None
    if status.get("next_publish_reason") is not None:
        return None
    for field in ("full_text_index_actions",):
        actions = status.get(field)
        if not isinstance(actions, list):
            continue
        for action in actions:
            if not isinstance(action, dict):
                continue
            if action.get("action") == "rebuild":
                return None
            if action.get("chunked_source_count", 0) > 0 and chunk_preview_pending:
                return None
    return status


def _wait_for_restore_job(
    get_job: Callable[[str], Any],
    accepted: dict[str, Any],
    *,
    timeout_s: float = 120.0,
    debug_logs: Callable[[], str] | None = None,
) -> dict[str, Any]:
    job_id = accepted.get("job_id")
    if not isinstance(job_id, str) or not job_id:
        raise AssertionError(
            f"restore admission did not return an opaque job id: {accepted}"
        )
    deadline = time.monotonic() + timeout_s
    while True:
        job = get_job(f"/restore/jobs/{job_id}")
        phase = job.get("phase")
        if phase == "succeeded":
            result = job.get("result")
            return result if isinstance(result, dict) else job
        if phase in {"failed", "cancelled"}:
            raise AssertionError(
                f"restore job {job_id} ended in {phase}: {job.get('error')}\n"
                f"{debug_logs() if debug_logs else ''}"
            )
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"restore job {job_id} did not complete within {timeout_s}s: {job}\n"
                f"{_bounded_failure_log_tail(debug_logs()) if debug_logs else ''}"
            )
        time.sleep(0.1)


def raise_request_error_with_logs(
    err: requests.RequestException,
    server_ref: (
        AntflyServer
        | PublicAntflyServer
        | StandaloneAntflyServer
        | StatefulAntflyServer
        | None
    ),
) -> None:
    logs = ""
    proc_statuses: list[str] = []
    if server_ref is not None:
        logs = _bounded_failure_log_tail(server_ref.debug_logs().strip())
        for name, proc in _server_processes(server_ref):
            proc_statuses.append(f"{name}: {proc.poll()}")
    if not logs and not proc_statuses:
        raise err from None

    # Some response decoders historically attached the complete server log
    # before their request wrapper reached this shared diagnostic boundary.
    # Normalize such errors so a failure contains one bounded log tail rather
    # than two full copies rendered again through exception chaining.
    message = str(err).split(SERVER_LOG_DIAGNOSTIC_MARKER, 1)[0].rstrip()
    if logs:
        message += f"{SERVER_LOG_DIAGNOSTIC_MARKER}{logs}"
    if proc_statuses:
        message += "\nserver exit status:\n" + "\n".join(proc_statuses)
    err.args = (message, *err.args[1:])
    raise err from None


def _bounded_failure_log_tail(logs: str, *, limit: int = FAILURE_LOG_TAIL_LIMIT) -> str:
    if len(logs) <= limit:
        return logs
    omitted = len(logs) - limit
    return f"... omitted {omitted} earlier server-log characters ...\n{logs[-limit:]}"


def raise_if_server_process_exited(server_ref: Any) -> None:
    statuses = _dead_process_statuses(_server_processes(server_ref))
    if not statuses:
        return
    logs = (
        _bounded_failure_log_tail(server_ref.debug_logs().strip())
        if server_ref is not None
        else ""
    )
    message = "server process exited during request retry"
    if logs:
        message += f"\nserver logs:\n{logs}"
    message += "\nserver exit status:\n" + "\n".join(statuses)
    raise RuntimeError(message)


def _dead_process_statuses(
    processes: list[tuple[str, subprocess.Popen[Any]]] | None,
) -> list[str]:
    statuses: list[str] = []
    for name, proc in processes or []:
        status = proc.poll()
        if status is not None:
            statuses.append(f"{name}: {status}")
    return statuses


def _server_processes(server_ref: Any) -> list[tuple[str, subprocess.Popen[Any]]]:
    processes: list[tuple[str, subprocess.Popen[Any]]] = []
    proc = getattr(server_ref, "proc", None)
    if proc is not None:
        processes.append(("proc", proc))
    metadata_proc = getattr(server_ref, "metadata_proc", None)
    if metadata_proc is not None:
        processes.append(("metadata_proc", metadata_proc))
    data_proc = getattr(server_ref, "data_proc", None)
    if data_proc is not None:
        processes.append(("data_proc", data_proc))
    nested = getattr(server_ref, "_server", None)
    if nested is not None and nested is not server_ref:
        for name, nested_proc in _server_processes(nested):
            processes.append((f"_server.{name}", nested_proc))
    return processes


def _log_contains_since(path: Path, offset: int, message: str) -> bool:
    """Read only this process incarnation's startup output."""
    with path.open("rb") as log:
        log.seek(offset)
        return message.encode() in log.read()


def _read_log_tail(path: Path, *, limit: int = 200000) -> str:
    if limit <= 0:
        return ""
    # Four bytes cover any UTF-8 character, including a normalized CRLF.
    # Bound the read even if the child keeps appending after the seek.
    window = 4 * limit
    try:
        with path.open("rb") as log:
            end = log.seek(0, os.SEEK_END)
            log.seek(max(0, end - window))
            data = log.read(min(end, window))
    except FileNotFoundError:
        return ""
    return (
        data.decode("utf-8", errors="replace")
        .replace("\r\n", "\n")
        .replace("\r", "\n")[-limit:]
    )


def _e2e_backup_connections() -> dict:
    connections = {
        E2E_BACKUP_CONNECTION: {
            "kind": "external_io",
            "capabilities": ["backup.write", "restore.read"],
            "external_io": {"protocol": "filesystem", "root": "/"},
        }
    }
    for backend, scheme in (("S3", "s3"), ("GCS", "gs")):
        if os.environ.get(f"OBJECTSTORE_{backend}_INTEGRATION") != "1":
            continue
        bucket = os.environ.get(f"OBJECTSTORE_{backend}_TEST_BUCKET")
        if not bucket:
            continue
        external = {
            "protocol": "s3" if backend == "S3" else "gcs",
            "buckets": [bucket],
            "prefix": f"antfly-backup-e2e/{scheme}",
        }
        if backend == "S3":
            external.update(
                region=os.environ.get("AWS_REGION", "us-east-1"),
                addressing_style="path",
                credentials={"source": "default"},
            )
            if endpoint := os.environ.get("AWS_ENDPOINT_URL"):
                external.update(
                    endpoint=endpoint, use_ssl=endpoint.startswith("https:")
                )
        else:
            if endpoint := os.environ.get("GCS_JSON_API_ENDPOINT"):
                external["endpoint"] = endpoint
            if endpoint := os.environ.get("GCS_JSON_API_UPLOAD_ENDPOINT"):
                external["upload_endpoint"] = endpoint
            if project := os.environ.get("GOOGLE_CLOUD_PROJECT"):
                external["project_id"] = project
        connections[f"{E2E_BACKUP_CONNECTION}-{scheme}"] = {
            "kind": "external_io",
            "capabilities": ["backup.write", "restore.read"],
            "external_io": external,
        }
    return connections


def _write_remote_content_e2e_config(
    root: Path, *, pgwire_port: int | None = None, pgwire_options: dict | None = None
) -> Path:
    config_path = root / "antfly-e2e.json"
    config_path.write_text(
        json.dumps(
            {
                "remote_content": {"security": {"block_private_ips": False}},
                "public_inference": {"enabled": True},
                **(
                    {
                        "pgwire": {
                            **(pgwire_options or {}),
                            "enabled": True,
                            "bind_host": "127.0.0.1",
                            "bind_port": pgwire_port,
                        }
                    }
                    if pgwire_port is not None
                    else {}
                ),
                "connections": _e2e_backup_connections(),
                "inference": {
                    "models_dir": os.environ.get(
                        "ANTFLY_INFERENCE_STANDALONE_MODELS_DIR",
                        str(Path("~/.antfly/inference/models").expanduser()),
                    ),
                    "ml_dir": os.environ.get(
                        "ANTFLY_INFERENCE_STANDALONE_ML_DIR",
                        str(Path("~/.antfly/inference/ml").expanduser()),
                    ),
                },
            }
        ),
        encoding="utf-8",
    )
    return config_path


class AntflyServer:
    def __init__(
        self,
        binary: str,
        host: str,
        port: int,
        *,
        config_path: Path | None = None,
        sql_worker: bool = False,
    ):
        with ExitStack() as setup:
            self.port_reservations = LoopbackPortReservations(host)
            setup.callback(self.port_reservations.close)
            port = self.port_reservations.reserve_requested(port)
            self.url = f"http://{host}:{port}"
            self.tempdir = tempfile.TemporaryDirectory(prefix="antfly-zig-e2e-")
            setup.callback(self.tempdir.cleanup)
            root = Path(self.tempdir.name)
            self.log_path = root / "server.log"
            self.log_file = setup.enter_context(self.log_path.open("w"))
            env = os.environ.copy()
            if sql_worker:
                env["ANTFLY_SQL_QUERY_WORKERS"] = json.dumps([self.url])
            env["ANTFLY_SERVERLESS_QUERY_CACHE_DIR"] = str(root / "cache")
            command = _serverless_combined_command(
                binary, host=host, port=port, root=root
            )
            for lane in ("artifacts", "manifests", "wal", "progress", "catalog"):
                key = f"ANTFLY_SERVERLESS_{lane.upper()}_URI"
                if config_path is None:
                    env[key] = (root / lane).as_uri()
                else:
                    env.pop(key, None)
            if config_path is not None:
                command.extend(["--config", str(config_path)])
            self.proc: subprocess.Popen[str] | None = None
            setup.pop_all()
        try:
            self.proc = self.port_reservations.handoff_to(
                (port,),
                lambda: subprocess.Popen(
                    command,
                    stdout=self.log_file,
                    stderr=subprocess.STDOUT,
                    env=env,
                    cwd=REPO_ROOT,
                ),
            )
        except BaseException:
            self.stop()
            raise
        if not wait_for_server(self.url, processes=[("server", self.proc)]):
            out = _read_log_tail(self.log_path)
            self.stop()
            raise RuntimeError(f"Server failed to start at {self.url}\n{out}")

    def debug_logs(self) -> str:
        self.log_file.flush()
        return _read_log_tail(self.log_path)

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


class PublicAntflyServer:
    def __init__(self, binary: str, host: str, port: int):
        self.binary = binary
        self.host = host
        with ExitStack() as setup:
            self.port_reservations = LoopbackPortReservations(host)
            setup.callback(self.port_reservations.close)
            port = self.port_reservations.reserve_requested(port)
            self.port = port
            self.url = f"http://{host}:{port}"
            self.tempdir = tempfile.TemporaryDirectory(prefix="antfly-zig-public-e2e-")
            setup.callback(self.tempdir.cleanup)
            root = Path(self.tempdir.name)
            self.root = root
            self.replica_root = root / "replicas"
            self.log_path = root / "server.log"
            self.log_file = setup.enter_context(self.log_path.open("w"))
            command = _legacy_stateful_command(binary, host=host, port=port, root=root)
            self.proc: subprocess.Popen[str] | None = None
            setup.pop_all()
        try:
            self.proc = self.port_reservations.handoff_to(
                (port,),
                lambda: subprocess.Popen(
                    command,
                    stdout=self.log_file,
                    stderr=subprocess.STDOUT,
                    cwd=root,
                ),
            )
        except BaseException:
            self.stop()
            raise
        if not wait_for_server(self.url, processes=[("server", self.proc)]):
            self.stop()
            out = _read_log_tail(self.log_path)
            raise RuntimeError(
                f"Public API server failed to start at {self.url}\n{out}"
            )

    def debug_logs(self) -> str:
        self.log_file.flush()
        return _read_log_tail(self.log_path)

    def _stop_process(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    def pause(self) -> None:
        self._stop_process()
        self.port_reservations.ensure_reserved(self.port)

    def resume(self) -> None:
        command = _legacy_stateful_command(
            self.binary, host=self.host, port=self.port, root=self.root
        )
        self.proc = self.port_reservations.handoff_to(
            (self.port,),
            lambda: subprocess.Popen(
                command,
                stdout=self.log_file,
                stderr=subprocess.STDOUT,
                cwd=self.root,
            ),
        )
        if not wait_for_server(self.url, processes=[("server", self.proc)]):
            out = _read_log_tail(self.log_path)
            self.stop()
            raise RuntimeError(
                f"Public API server failed to resume at {self.url}\n{out}"
            )

    def stop(self, *, test_failed: bool = False) -> None:
        self._stop_process()
        self.port_reservations.close()
        self.log_file.close()
        if not maybe_preserve_tempdir(self.tempdir, failed=test_failed):
            self.tempdir.cleanup()


def _serverless_combined_command(
    binary: str, *, host: str, port: int, root: Path
) -> list[str]:
    basename = Path(binary).name
    if basename == "antfly":
        return [
            binary,
            "serverless",
            "combined",
            "--host",
            host,
            "--port",
            str(port),
            "--tick-ms",
            "5",
            "--remote-content-block-private-ips",
            "false",
        ]
    return [
        binary,
        "--host",
        host,
        "--port",
        str(port),
        "--tick-ms",
        "5",
        "--replica-root-dir",
        str(root / "replicas"),
        "--replica-catalog-path",
        str(root / "catalog.txt"),
        "--snapshot-root-dir",
        str(root / "snapshots"),
    ]


def _legacy_stateful_command(
    binary: str, *, host: str, port: int, root: Path
) -> list[str]:
    return [
        binary,
        "--host",
        host,
        "--port",
        str(port),
        "--tick-ms",
        "5",
        "--replica-root-dir",
        str(root / "replicas"),
        "--replica-catalog-path",
        str(root / "catalog.txt"),
        "--snapshot-root-dir",
        str(root / "snapshots"),
    ]


def _standalone_stateful_command(
    binary: str,
    *,
    host: str,
    port: int,
    root: Path,
    pgwire_port: int | None = None,
    health_port: int | None = None,
    config_path: Path | None = None,
) -> list[str]:
    return [
        binary,
        "standalone",
        "--config",
        str(
            config_path
            or _write_remote_content_e2e_config(root, pgwire_port=pgwire_port)
        ),
        "--host",
        host,
        "--port",
        str(port),
        "--data-dir",
        str(root),
        "--control-tick-ms",
        "5",
        "--health",
        "true" if health_port is not None else "false",
        *(["--health-port", str(health_port)] if health_port is not None else []),
        "--replica-root-dir",
        str(root / "replicas"),
        "--replica-catalog-path",
        str(root / "catalog.txt"),
        "--snapshot-root-dir",
        str(root / "snapshots"),
    ]


def _metadata_command(
    binary: str,
    *,
    host: str,
    raft_port: int,
    admin_port: int,
    root: Path,
    health_port: int | None = None,
) -> list[str]:
    return [
        binary,
        "metadata",
        "--raft-host",
        host,
        "--raft-port",
        str(raft_port),
        "--api-host",
        host,
        "--api-port",
        str(admin_port),
        "--health",
        "true" if health_port is not None else "false",
        *(["--health-port", str(health_port)] if health_port is not None else []),
        # Keep role-local auth and service state out of the data process's directory.
        "--data-dir",
        str(root / "metadata-runtime"),
        "--raft-tick-ms",
        "5",
        "--control-tick-ms",
        "5",
        "--replica-root-dir",
        str(root / "metadata-replicas"),
        "--replica-catalog-path",
        str(root / "metadata-catalog.txt"),
        "--snapshot-root-dir",
        str(root / "metadata-snapshots"),
    ]


def data_control_tick_ms():
    # Vary data maintenance independently of Raft and metadata clocks.
    value = int(os.getenv("ANTFLY_E2E_DATA_CONTROL_TICK_MS", "5"))
    if not 1 <= value <= 60_000:
        raise ValueError("data control interval must be 1..60000 ms")
    return value


def _data_command(
    binary: str,
    *,
    host: str,
    port: int,
    raft_port: int,
    metadata_admin_base_uri: str,
    root: Path,
    auth_enabled: bool = False,
    health_port: int | None = None,
) -> list[str]:
    command = [
        binary,
        "data",
        "--api-host",
        host,
        "--api-port",
        str(port),
        "--raft-host",
        host,
        "--raft-port",
        str(raft_port),
        "--health",
        "true" if health_port is not None else "false",
        *(["--health-port", str(health_port)] if health_port is not None else []),
        "--metadata-api",
        metadata_admin_base_uri,
        "--node-id",
        "2",
        "--store-id",
        "2",
        "--data-dir",
        str(root),
        "--raft-tick-ms",
        "5",
        "--control-tick-ms",
        str(data_control_tick_ms()),
        "--replica-root-dir",
        str(root / "data-replicas"),
        "--replica-catalog-path",
        str(root / "data-catalog.txt"),
    ]
    if auth_enabled:
        command.extend(["--auth", "true"])
    return command


def _stateful_health_enabled() -> bool:
    # The comparison probes maintenance debt even when per-operation
    # tracing is off. Allocate the endpoint before launching either role.
    return any(
        os.getenv(key) == "1"
        for key in (
            "ANTFLY_HOURLY_MEMORY_TRACE",
            "ANTFLY_HOURLY_DIAGNOSTICS",
            "ANTFLY_LOG_FLIGHT_RECORDER",
            "ANTFLY_COMPARISON_DEBT",
            "ANTFLY_COMPARISON_DRAIN",
        )
    )


class StatefulAntflyServer:
    def __init__(
        self,
        binary: str,
        host: str,
        port: int,
        *,
        auth_enabled: bool = False,
        metadata_auth_enabled: bool = False,
        enroll_store_root: bool = True,
        data_config: dict | None = None,
        metadata_config: dict | None = None,
        metadata_binary: str | None = None,
        root_parent: Path | None = None,
    ):
        self.binary = binary
        self.metadata_binary = metadata_binary
        self.host = host
        self.auth_enabled = auth_enabled
        # Enrollment requires an authenticated API. Use the existing data
        # admin when available, otherwise enable the private metadata admin.
        self.metadata_auth_enabled = metadata_auth_enabled or (
            enroll_store_root and not auth_enabled
        )
        self.root_enrollment_ns: int | None = None
        self._bootstrap_admin_instance = secrets.token_hex(16)
        # Both roles must recognize prepared SQL and Cypher writes across
        # restarts. Keep this test authority private to this cluster.
        self._sql_preparation_secret = secrets.token_hex(32)
        self.metadata_admin_url: str | None = None
        self.metadata_proc: subprocess.Popen[str] | None = None
        self.data_proc: subprocess.Popen[str] | None = None
        with ExitStack() as setup:
            self.port_reservations = LoopbackPortReservations(host)
            setup.callback(self.port_reservations.close)
            port = self.port_reservations.reserve_requested(port)
            self.port = port
            self.url = f"http://{host}:{port}"
            self.api_url = antfly_public_api_url(self.url, binary=binary)
            self.tempdir = tempfile.TemporaryDirectory(
                prefix="antfly-zig-stateful-e2e-", dir=root_parent
            )
            setup.callback(self.tempdir.cleanup)
            self.root = Path(self.tempdir.name)
            self.metadata_config_path = None
            if metadata_config is not None:
                self.metadata_config_path = self.root / "metadata-config.json"
                self.metadata_config_path.write_text(
                    json.dumps(metadata_config), encoding="utf-8"
                )
            self.pgwire_port = None
            self.data_config_path = None
            if data_config is not None:
                listener = data_config.get("pgwire", {})
                if listener.get("enabled") and listener.get("bind_port") == 0:
                    self.pgwire_port = self.port_reservations.reserve()
                    data_config = {
                        **data_config,
                        "pgwire": {**listener, "bind_port": self.pgwire_port},
                    }
                self.data_config_path = self.root / "data-config.json"
                self.data_config_path.write_text(
                    json.dumps(data_config), encoding="utf-8"
                )
            self.replica_root = self.root / "data-replicas"
            self.metadata_log_path = self.root / "metadata.log"
            self.data_log_path = self.root / "data.log"
            self.metadata_log_file = setup.enter_context(
                self.metadata_log_path.open("w")
            )
            self.data_log_file = setup.enter_context(self.data_log_path.open("w"))
            (
                self.metadata_port,
                self.metadata_admin_port,
                self.data_raft_port,
            ) = self.port_reservations.reserve_many(3)
            self.data_ports = (self.port, self.data_raft_port)
            self.health_port = None
            if _stateful_health_enabled():
                self.health_port = self.port_reservations.reserve()
                self.data_ports += (self.health_port,)
                self.health_url = f"http://{host}:{self.health_port}"
            if self.pgwire_port is not None:
                self.data_ports += (self.pgwire_port,)
            self.metadata_admin_url = f"http://{host}:{self.metadata_admin_port}"
            self.metadata_ports = (self.metadata_port, self.metadata_admin_port)
            self.metadata_health_port = None
            self.metadata_health_url = None
            if os.getenv("ANTFLY_COMPARISON_DEBT") == "1":
                self.metadata_health_port = self.port_reservations.reserve()
                self.metadata_ports += (self.metadata_health_port,)
                self.metadata_health_url = f"http://{host}:{self.metadata_health_port}"
            setup.pop_all()

        try:
            self._start_processes(truncate_logs=False)
            if enroll_store_root:
                self.enroll_local_root()
        except BaseException:
            # Startup failures inside wait_for_server already call stop(). A
            # direct Popen failure does not, so release every reservation and
            # close the fixture's files before propagating the original error.
            if not self.metadata_log_file.closed or not self.data_log_file.closed:
                self.stop()
            raise

    def enroll_local_root(self) -> None:
        # Only the fixture creating this disposable replica root can approve
        # it. A restart must recover the approval without a second POST.
        from store_root_fixture import enroll_local_root

        if self.root_enrollment_ns is None:
            comparison_progress("enrollment")
            started = time.monotonic_ns()
            enroll_local_root(self)
            self.root_enrollment_ns = time.monotonic_ns() - started

    def _start_processes(self, *, truncate_logs: bool) -> None:
        env = os.environ.copy()
        if self.auth_enabled and self.metadata_auth_enabled:
            # Independent role stores use the same local principal on reopen.
            env["ANTFLY_BOOTSTRAP_ADMIN_INSTANCE"] = self._bootstrap_admin_instance
        # Preserve explicit configuration, including incomplete pairs so
        # the runtime can reject them. Standalone provisions its own key.
        if not any(
            key in env
            for key in (
                "ANTFLY_SQL_PREPARATION_SECRET",
                "ANTFLY_SQL_PREPARATION_ISSUER",
                "ANTFLY_SQL_PREPARATION_AUTHORITY",
                "ANTFLY_TRUSTED_PRINCIPAL_SECRET",
                "ANTFLY_TRUSTED_PRINCIPAL_ISSUER",
            )
        ):
            env["ANTFLY_SQL_PREPARATION_SECRET"] = self._sql_preparation_secret
            env["ANTFLY_SQL_PREPARATION_ISSUER"] = "antfly-e2e-sql"
        if truncate_logs:
            self.metadata_log_file = self.metadata_log_path.open("w")
            self.data_log_file = self.data_log_path.open("w")
        metadata_command = _metadata_command(
            self.metadata_binary or self.binary,
            host=self.host,
            raft_port=self.metadata_port,
            admin_port=self.metadata_admin_port,
            root=self.root,
            health_port=self.metadata_health_port,
        )
        if self.metadata_config_path is not None:
            metadata_command.extend(["--config", str(self.metadata_config_path)])
        metadata_env = env
        if self.metadata_auth_enabled:
            metadata_command.extend(["--auth", "true"])
            metadata_env = {
                **env,
                "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
            }
        self.metadata_proc = self.port_reservations.handoff_to(
            self.metadata_ports,
            lambda: subprocess.Popen(
                metadata_command,
                env=metadata_env,
                stdout=self.metadata_log_file,
                stderr=subprocess.STDOUT,
                cwd=self.root,
            ),
        )
        if not wait_for_server(
            self.metadata_admin_url,
            path="/metadata/v1/status",
            processes=[("metadata_proc", self.metadata_proc)],
        ):
            self.metadata_log_file.flush()
            metadata_out = _read_log_tail(self.metadata_log_path)
            self.stop()
            raise RuntimeError(
                f"Metadata server failed to start at {self.metadata_admin_url}\n{metadata_out}"
            )

        data_command = _data_command(
            self.binary,
            host=self.host,
            port=self.port,
            raft_port=self.data_raft_port,
            metadata_admin_base_uri=self.metadata_admin_url,
            root=self.root,
            auth_enabled=self.auth_enabled,
            health_port=self.health_port,
        )
        if self.data_config_path is not None:
            data_command.extend(["--config", str(self.data_config_path)])
        self.data_proc = self.port_reservations.handoff_to(
            self.data_ports,
            lambda: subprocess.Popen(
                data_command,
                env=(
                    {
                        **env,
                        "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
                    }
                    if self.auth_enabled
                    else env
                ),
                stdout=self.data_log_file,
                stderr=subprocess.STDOUT,
                cwd=self.root,
            ),
        )
        if not wait_for_server(
            self.api_url,
            allow_unauthorized=self.auth_enabled,
            processes=[
                ("metadata_proc", self.metadata_proc),
                ("data_proc", self.data_proc),
            ],
        ):
            self.metadata_log_file.flush()
            self.data_log_file.flush()
            metadata_out = _read_log_tail(self.metadata_log_path)
            data_out = _read_log_tail(self.data_log_path)
            self.stop()
            raise RuntimeError(
                f"Stateful API server failed to start at {self.api_url}\n"
                f"[metadata]\n{metadata_out}\n"
                f"[data]\n{data_out}"
            )

    def debug_logs(self) -> str:
        for log in (self.metadata_log_file, self.data_log_file):
            if not log.closed:
                log.flush()
        metadata_out = _read_log_tail(self.metadata_log_path)
        data_out = _read_log_tail(self.data_log_path)
        return f"[metadata]\n{metadata_out}\n[data]\n{data_out}"

    def _stop_processes(self, *, crash: bool = False) -> None:
        for proc in (self.data_proc, self.metadata_proc):
            if proc is None or proc.poll() is not None:
                continue
            if crash:
                proc.kill()
                proc.wait(timeout=10)
                continue
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        self.data_proc = None
        self.metadata_proc = None

    def restart(self) -> None:
        self.pause()
        self.data_log_file.close()
        self.metadata_log_file.close()
        self.metadata_log_file = self.metadata_log_path.open("a")
        self.data_log_file = self.data_log_path.open("a")
        self._start_processes(truncate_logs=False)

    def pause(self, *, crash: bool = False) -> None:
        self._stop_processes(crash=crash)
        self.port_reservations.ensure_reserved(
            *self.metadata_ports,
            *self.data_ports,
        )

    def resume(self) -> None:
        self._start_processes(truncate_logs=False)

    def stop(self, *, test_failed: bool = False) -> None:
        self.port_reservations.close()
        self._stop_processes()
        self.data_log_file.close()
        self.metadata_log_file.close()
        if not maybe_preserve_tempdir(self.tempdir, failed=test_failed):
            self.tempdir.cleanup()


def require_standalone_storage_headroom(root: Path) -> None:
    """Fail before launch when production disk admission cannot run fixtures.

    Match storage/resource_manager.zig's max(1 GiB, min(capacity/20, 16 GiB))
    safety floor, plus 256 MiB for the small local fixtures. This is a test
    environment requirement, not an override of the server's disk guard.
    """
    usage = shutil.disk_usage(root)
    safety_floor = max(1024**3, min(usage.total // 20, 16 * 1024**3))
    required = safety_floor + 256 * 1024**2
    if usage.free < required:
        raise RuntimeError(
            "Insufficient E2E storage headroom: "
            f"path={root} available_bytes={usage.free} "
            f"safety_floor_bytes={safety_floor} required_bytes={required}. "
            "Repairs, schema rebuilds, and native backups would wait for disk "
            "admission. Free space or set TMPDIR to a volume with sufficient "
            "headroom; production disk safeguards have not been disabled."
        )


class StandaloneAntflyServer:
    def __init__(
        self,
        binary: str,
        host: str,
        port: int,
        *,
        pgwire: bool = False,
        pgwire_options: dict | None = None,
        metrics: bool = False,
        api_root: str | None = None,
        config_path: Path | None = None,
        storage_engine: str | None = None,
        inference_host_budget_mb: int | None = None,
        on_first_ready: Callable[[StandaloneAntflyServer], None] | None = None,
        on_process_started: Callable[[subprocess.Popen], None] | None = None,
        on_startup_failed: Callable[[StandaloneAntflyServer], None] | None = None,
    ):
        self.binary = resolve_binary_path(binary)
        self.host = host
        self.config_path = config_path
        self.storage_engine = storage_engine
        self.inference_host_budget_mb = inference_host_budget_mb
        self.on_first_ready = on_first_ready
        self.on_process_started = on_process_started
        self.on_startup_failed = on_startup_failed
        with ExitStack() as setup:
            self.port_reservations = LoopbackPortReservations(host)
            setup.callback(self.port_reservations.close)
            port = self.port_reservations.reserve_requested(port)
            self.port = port
            self.pgwire_port = (
                self.port_reservations.reserve()
                if pgwire or pgwire_options is not None
                else None
            )
            self.health_port = self.port_reservations.reserve() if metrics else None
            self.health_url = f"http://{host}:{self.health_port}" if metrics else None
            self.url = f"http://{host}:{port}"
            self.api_url = antfly_public_api_url(
                self.url, binary=self.binary, root=api_root
            )
            self.tempdir = tempfile.TemporaryDirectory(
                prefix="antfly-zig-standalone-e2e-"
            )
            setup.callback(self.tempdir.cleanup)
            self.root = Path(self.tempdir.name)
            if pgwire_options is not None:
                if config_path is not None:
                    raise ValueError(
                        "pgwire_options and config_path both supply the listener configuration"
                    )
                self.config_path = _write_remote_content_e2e_config(
                    self.root,
                    pgwire_port=self.pgwire_port,
                    pgwire_options=pgwire_options,
                )
            require_standalone_storage_headroom(self.root)
            self.replica_root = self.root / "replicas"
            self.log_path = self.root / "server.log"
            self.log_file = setup.enter_context(self.log_path.open("w"))
            self.proc: subprocess.Popen[str] | None = None
            setup.pop_all()
        self._start_process(truncate_logs=False)

    def _start_process(self, *, truncate_logs: bool) -> None:
        try:
            self._launch_process(truncate_logs=truncate_logs)
        except BaseException as primary:
            # Capture diagnostics while the root and log still exist, including
            # failures during recovery and in the process observer itself.
            observer = getattr(self, "on_startup_failed", None)
            if observer is not None:
                try:
                    observer(self)
                except BaseException as exc:  # noqa: BLE001 - preserve the startup exception even if teardown is interrupted
                    primary.add_note(f"Startup diagnostic capture failed: {exc!r}")
            try:
                self.stop(test_failed=True)
            except BaseException as exc:  # noqa: BLE001 - preserve the startup exception even if teardown is interrupted
                primary.add_note(f"Startup cleanup also failed: {exc!r}")
            raise

    def _launch_process(self, *, truncate_logs: bool) -> None:
        if truncate_logs:
            self.log_file = self.log_path.open("w")
        log_start = self.log_path.stat().st_size
        command = _standalone_stateful_command(
            self.binary,
            host=self.host,
            port=self.port,
            root=self.root,
            pgwire_port=self.pgwire_port,
            health_port=self.health_port,
            config_path=self.config_path,
        )
        if self.inference_host_budget_mb is not None:
            command.extend(
                ["--inference-host-budget-mb", str(self.inference_host_budget_mb)]
            )
        if self.storage_engine is not None:
            command.extend(["--storage-engine", self.storage_engine])
            if self.storage_engine == "lite":
                command.extend(["--storage-path", str(self.root / "db.aflite")])
        if self.pgwire_port is not None:
            command.extend(["--auth", "true"])
        self.proc = self.port_reservations.handoff_to(
            tuple(
                p
                for p in (self.port, self.pgwire_port, self.health_port)
                if p is not None
            ),
            lambda: subprocess.Popen(
                command,
                env=(
                    {
                        **os.environ,
                        "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
                    }
                    if self.pgwire_port is not None
                    else None
                ),
                stdout=self.log_file,
                stderr=subprocess.STDOUT,
                cwd=self.root,
            ),
        )
        if self.on_process_started is not None:
            self.on_process_started(self.proc)
        if not wait_for_server(
            self.api_url,
            allow_unauthorized=self.pgwire_port is not None,
            processes=[("server", self.proc)],
            required_successes=1 if self.on_first_ready else 2,
            listener_ready=None
            if self.on_first_ready
            else lambda: _log_contains_since(
                self.log_path,
                log_start,
                f"standalone public api listening on {self.url}",
            ),
        ):
            out = _read_log_tail(self.log_path)
            raise RuntimeError(
                f"Standalone API server failed to start at {self.api_url}\n{out}"
            )
        if self.on_first_ready:
            try:
                self.on_first_ready(self)
            except Exception as exc:
                exc.add_note(
                    f"First-ready probe failed (server exit code {self.proc.poll()!r}).\n"
                    + _bounded_failure_log_tail(self.debug_logs())
                )
                raise
        self.metadata_admin_url = self._poll_metadata_admin_url()

    def _poll_metadata_admin_url(self) -> str:
        """Poll log file for the metadata admin URL printed after server startup."""
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            logs = _read_log_tail(self.log_path)
            matches = re.findall(
                r"(?:standalone )?metadata admin api listening on (http://[^\s]+)", logs
            )
            if matches:
                return matches[-1].rstrip("/")
            if "standalone local metadata enabled (raft disabled)" in logs:
                return ""
            time.sleep(0.1)
        return ""

    def debug_logs(self) -> str:
        self.log_file.flush()
        return _read_log_tail(self.log_path)

    def _stop_process(self, *, crash: bool = False) -> None:
        if self.proc and self.proc.poll() is None:
            if crash:
                self.proc.kill()
                self.proc.wait()
            else:
                self.proc.send_signal(signal.SIGTERM)
                try:
                    self.proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait()
        self.proc = None

    def restart(self) -> None:
        self.pause()
        self.log_file.close()
        self.log_file = self.log_path.open("a")
        self._start_process(truncate_logs=False)

    def pause(self, *, crash: bool = False) -> None:
        """Stop and reserve endpoints; crash skips graceful worker draining."""
        if crash:
            self._stop_process(crash=True)
        else:
            self._stop_process()
        self.port_reservations.ensure_reserved(self.port)
        if self.pgwire_port is not None:
            self.port_reservations.ensure_reserved(self.pgwire_port)
        if self.health_port is not None:
            self.port_reservations.ensure_reserved(self.health_port)

    def resume(self) -> None:
        self._start_process(truncate_logs=False)

    def stop(self, *, test_failed: bool = False, cleanup_root: bool = True) -> None:
        self._stop_process()
        self.port_reservations.close()
        self.log_file.close()
        if cleanup_root and not maybe_preserve_tempdir(
            self.tempdir, failed=test_failed
        ):
            self.tempdir.cleanup()


class InferenceRerankerServer:
    def __init__(self, host: str = "127.0.0.1"):
        port = find_free_port()
        self.url = f"http://{host}:{port}"

        self.requests_received = 0
        self.before_reply = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            # Production reranker clients are process-scoped and keep
            # connections alive. Match the inference server's HTTP/1.1
            # framing so this fixture exercises that connection-reuse path.
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:
                if self.path != "/rerank":
                    self.send_error(404)
                    return

                outer.requests_received += 1
                content_length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(content_length)
                payload = json.loads(raw.decode("utf-8") or "{}")
                documents = payload.get("documents", payload.get("prompts", []))
                scores: list[float] = []
                for document in documents:
                    text = str(document).lower()
                    if "beta" in text:
                        scores.append(0.95)
                    elif "alpha" in text or "search engine architecture" in text:
                        scores.append(0.6)
                    else:
                        scores.append(0.1)

                if callback := outer.before_reply:
                    callback()
                body = json.dumps({"scores": scores}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                _ = outer
                _ = format
                _ = args

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = start_http_server(self._server)
        if not wait_for_listener(self.url):
            raise RuntimeError(
                f"Inference reranker server failed to start at {self.url}"
            )

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class InferenceGeneratorServer:
    def __init__(self, host: str = "127.0.0.1"):
        port = find_free_port()
        self.url = f"http://{host}:{port}"

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                if self.path != "/generate":
                    self.send_error(404)
                    return

                content_length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(content_length)
                payload = json.loads(raw.decode("utf-8") or "{}")
                messages = payload.get("messages", [])
                prompt = ""
                if messages:
                    prompt = str(messages[-1].get("content", ""))

                if payload.get("model") == "research-clarification":
                    content = json.dumps(
                        {
                            "clarification": {
                                "question": "Which deployment?",
                                "options": ["cloud", "self-hosted"],
                            }
                        }
                    )
                elif "tree_result(" in prompt and "doc:child" in prompt:
                    if (
                        "Selected tree branches:" in prompt
                        and "doc:root" in prompt
                        and "doc:child" in prompt
                        and "Tree hierarchy context:" in prompt
                        and "Tree roots=1, tree_hits=1" in prompt
                        and "Root doc:root" in prompt
                    ):
                        content = "Generated tree answer citing doc:child from root doc:root along path doc:root > doc:child"
                    else:
                        content = "Generated tree answer citing doc:child from parent doc:root"
                elif "doc:a" in prompt or "hello retrieval" in prompt:
                    content = "Generated answer citing doc:a"
                else:
                    content = "Generated answer"

                body = json.dumps(
                    {"choices": [{"message": {"content": content}}]}
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                _ = outer
                _ = format
                _ = args

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = start_http_server(self._server)
        if not wait_for_listener(self.url):
            raise RuntimeError(
                f"Inference generator server failed to start at {self.url}"
            )

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class PdfOcrE2EServer:
    """Serves a real PDF URL and a deterministic Antfly Reader endpoint."""

    def __init__(self, host: str = "127.0.0.1"):
        port = find_free_port()
        self.base_url = f"http://{host}:{port}"
        self.reader_api_url = f"{self.base_url}{INFERENCE_PUBLIC_API_ROOT}"
        self.pdf_url = f"{self.base_url}/fixtures/two-page.pdf"
        self.form_pdf_url = f"{self.base_url}/fixtures/form-xobject-text.pdf"
        self._pdf = (
            REPO_ROOT / "lib/pdf/testdata/two_page_text_fixture.pdf"
        ).read_bytes()
        self._form_pdf = (
            REPO_ROOT / "lib/pdf/testdata/form_xobject_text_fixture.pdf"
        ).read_bytes()
        self.truncate_reads = False
        self.read_failures: list[tuple[int, dict] | None] = []
        self.reader_release = threading.Event()
        self.generator_release = threading.Event()
        self.reader_release.set()
        self.generator_release.set()
        self.composed_reader_envelope = False
        self._lock = threading.Lock()
        self._png_page_by_hash: dict[str, int] = {}
        self.before_png: Callable[[], None] | None = None
        self._png_hashes: set[str] = set()
        self.recovery_model: str | None = None
        self.generator_model: str | None = None
        self.generator_calls = []
        self.generator_text = "FOOTER"
        self.generator_finish_reason = "stop"
        self.whole_page_text: str | None = None
        self.alternate_text: str | None = None
        self.reported_reader_model: str | None = None
        self.recovery_crop_text: str | None = None
        self.truncating_widths: set[int] = set()
        self._requests: list[dict[str, Any]] = []

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path.startswith(f"{INFERENCE_PUBLIC_API_ROOT}/models?"):
                    catalog = {
                        "readers": {
                            (
                                "antflydb/Florence-2-base@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                                if outer.recovery_crop_text is not None
                                else "antflydb/Florence-2-base"
                            ): {
                                "inputs": ["text", "image"],
                                "inference_capabilities": {
                                    "version": 4,
                                    "task": "read",
                                    "input_modalities": ["text", "image"],
                                    "accepted_mime_types": [
                                        "image/png",
                                        "image/jpeg",
                                    ],
                                    "input_granularity": "page",
                                    "output": "read_result",
                                    "result_cardinality": "one_per_item",
                                    "prompt_policy": "explicit",
                                    "borrowed_attachments": False,
                                    "task_limits": {
                                        "max_text_bytes_per_item": 65536,
                                        "max_input_tokens_per_item": 4096,
                                        "max_output_tokens_per_item": 4096,
                                        "max_candidates_per_request": None,
                                        "max_schema_bytes": None,
                                    },
                                    "batch": {
                                        "mode": "native",
                                        "preferred_items": 8,
                                        "max_items": 8,
                                        "max_encoded_media_bytes": 67108864,
                                        "max_decoded_pixels": 32000000,
                                        "max_media_parts_per_item": 1,
                                        "per_item_failures": False,
                                    },
                                },
                            }
                        }
                    }
                    if outer.generator_model:
                        reader = next(iter(catalog["readers"].values()))
                        catalog["generators"] = {
                            outer.generator_model: {
                                "inputs": reader["inputs"],
                                "inference_capabilities": {
                                    **reader["inference_capabilities"],
                                    "task": "generate",
                                    "output": "generated_text",
                                    "accepted_mime_types": ["text/plain", "image/png"],
                                },
                            }
                        }
                    if outer.recovery_model:
                        readers = catalog["readers"]
                        readers[outer.recovery_model] = next(iter(readers.values()))
                    body = json.dumps(catalog).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path == "/fixtures/two-page.pdf":
                    pdf = outer._pdf
                elif self.path == "/fixtures/form-xobject-text.pdf":
                    pdf = outer._form_pdf
                else:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/pdf")
                self.send_header("Content-Length", str(len(pdf)))
                self.end_headers()
                self.wfile.write(pdf)

            def _send_generation(self, reply: bytes) -> None:
                if not outer.generator_release.wait(60):
                    self.send_error(504)
                    return
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(reply)))
                    self.end_headers()
                    self.wfile.write(reply)
                except (BrokenPipeError, ConnectionResetError):
                    # A crash or model change can close a blocked request.
                    return

            def do_POST(self) -> None:
                if self.path == "/v1/chat/completions":
                    payload = json.loads(
                        self.rfile.read(int(self.headers["Content-Length"]))
                    )
                    outer.generator_calls.append(payload)
                    body = json.dumps(
                        {
                            "choices": [
                                {
                                    "index": 0,
                                    "message": {
                                        "role": "assistant",
                                        "content": outer.generator_text,
                                    },
                                    "finish_reason": outer.generator_finish_reason,
                                }
                            ]
                        }
                    ).encode()
                    self._send_generation(body)
                    return
                if self.path == f"{INFERENCE_PUBLIC_API_ROOT}/generate/batch":
                    payload = json.loads(
                        self.rfile.read(int(self.headers["Content-Length"]))
                    )
                    results = []
                    for index, item in enumerate(payload["requests"]):
                        with outer._lock:
                            text = outer.generator_text
                            if isinstance(text, list):
                                text = text[len(outer.generator_calls) % len(text)]
                            reason = outer.generator_finish_reason
                            if isinstance(reason, list):
                                reason = reason[
                                    len(outer.generator_calls) % len(reason)
                                ]
                            outer.generator_calls.append(item["body"])
                        results.append(
                            {
                                "index": index,
                                "response": {
                                    "choices": [
                                        {
                                            "finish_reason": reason,
                                            "message": {"content": text},
                                        }
                                    ]
                                },
                            }
                        )
                    reply = json.dumps({"data": results}).encode()
                    self._send_generation(reply)
                    return
                if self.path != f"{INFERENCE_PUBLIC_API_ROOT}/read":
                    self.send_error(404)
                    return
                content_length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(
                    self.rfile.read(content_length).decode("utf-8") or "{}"
                )
                images = payload.get("images", [])
                prompt = str(payload.get("prompt", ""))
                data: list[dict[str, object]] = []
                request_images: list[dict[str, object]] = []
                for index, image in enumerate(images):
                    status = "complete"
                    url = (
                        str(image.get("url", ""))
                        if isinstance(image, dict)
                        else str(image)
                    )
                    if url.startswith("data:image/jpeg;base64,"):
                        decoded = base64.b64decode(url.split(",", 1)[1], validate=True)
                        request_images.append({"kind": "jpeg", "bytes": len(decoded)})
                        text = (
                            "Inline JPEG caption: a compact monochrome document image supplied directly "
                            "in the source row and described by the configured Reader."
                        )
                    elif url.startswith("data:image/png;base64,"):
                        decoded = base64.b64decode(url.split(",", 1)[1], validate=True)
                        if not decoded.startswith(b"\x89PNG\r\n\x1a\n"):
                            self.send_error(400, "Reader input was not a PNG")
                            return
                        digest = hashlib.sha256(decoded).hexdigest()
                        width = int.from_bytes(decoded[16:20], "big")
                        height = int.from_bytes(decoded[20:24], "big")
                        if outer.before_png is not None:
                            outer.before_png()
                        with outer._lock:
                            outer._png_hashes.add(digest)
                            page_number = (
                                0
                                if width < 200 and height < 200
                                else outer._png_page_by_hash.setdefault(
                                    digest, len(outer._png_page_by_hash) + 1
                                )
                            )
                        request_images.append(
                            {
                                "kind": "png",
                                "bytes": len(decoded),
                                "sha256": digest,
                                "page": page_number,
                            }
                        )
                        if outer.recovery_crop_text is not None and height < 120:
                            request_images[-1]["crop"] = True
                            text = outer.recovery_crop_text
                        elif outer.recovery_crop_text is not None and (
                            width in outer.truncating_widths
                            if outer.truncating_widths
                            else page_number == 1
                        ):
                            status = "truncated"
                            text = "partial"
                        elif (
                            outer.alternate_text is not None
                            and payload.get("model") == outer.recovery_model
                        ):
                            text = outer.alternate_text
                        elif outer.whole_page_text is not None:
                            text = outer.whole_page_text
                        elif page_number == 0:
                            text = (
                                "OfficeQA scanned table transcription.\n"
                                "Office | Quarter | Revenue\nSeattle | Q1 | $410\nBoston | Q1 | $275\n"
                                "The scanned raster contains no embedded PDF text, and the layout-aware Reader "
                                "preserves its rows and columns as a searchable Markdown-style table."
                            ) + (
                                " Scanned table continuation preserves OfficeQA row and column context."
                                * 80
                            )
                        elif page_number == 1:
                            text = (
                                "Forced OCR page one contains alpha ledger entries and a preserved table row. "
                                "The page-specific raster is chunked and indexed for full text retrieval. "
                                "Account | Owner | Amount\nA-100 | Northwind | $125.00\n"
                                "The layout-aware Reader keeps headings, cell boundaries, and values together. "
                                "This deliberately extended page proves that a single rendered page produces "
                                "multiple independently searchable chunks without an intermediate JSON pipeline. "
                                "Additional ledger notes preserve the alpha account context across the chunk boundary."
                            ) + (
                                " Alpha ledger continuation preserves account row structure for retrieval."
                                * 80
                            )
                        elif page_number == 2:
                            text = (
                                "Forced OCR page two contains beta invoice entries and another preserved table row. "
                                "This distinct page raster proves page-number rendering before chunking. "
                                "Invoice | Vendor | Total\nB-200 | Contoso | $250.00\n"
                                "The layout-aware Reader emits a table-like representation suitable for retrieval. "
                                "This deliberately extended page proves that page-n rendering feeds automatic "
                                "chunking and indexing while retaining document and page provenance. Additional "
                                "invoice notes preserve the beta vendor context across the chunk boundary."
                            ) + (
                                " Beta invoice continuation preserves vendor row structure for retrieval."
                                * 80
                            )
                        else:
                            text = f"Unexpected additional rendered PDF page {page_number}."
                    else:
                        self.send_error(400, "Reader input was not inline image media")
                        return
                    data.append(
                        {
                            "object": "read_result",
                            "index": index,
                            "text": text,
                            "status": status,
                        }
                    )

                with outer._lock:
                    outer._requests.append(
                        {
                            "model": payload.get("model"),
                            "prompt": prompt,
                            "images": request_images,
                        }
                    )
                    failure = (
                        outer.read_failures.pop(0) if outer.read_failures else None
                    )
                if not outer.reader_release.wait(60):
                    self.send_error(504)
                    return
                if failure is not None:
                    code, envelope = failure
                    raw = json.dumps(envelope).encode()
                    self.send_response(code)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return
                if outer.truncate_reads:
                    for item in data:
                        item.update(status="truncated", finish_reason="length")
                document = {}
                if outer.composed_reader_envelope:
                    for item in data:
                        item.update(source_id=f"image-{item.pop('index')}", number=1)
                        del item["object"]
                    data.reverse()
                    document = {"document": {"page_count": len(data)}}
                body = json.dumps(
                    {
                        "object": "list",
                        "data": data,
                        **document,
                        "model": outer.reported_reader_model
                        or payload.get("model", "e2e-reader"),
                        "usage": {
                            "prompt_tokens": 1,
                            "completion_tokens": max(1, len(data)),
                            "total_tokens": max(2, len(data) + 1),
                        },
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                _ = format
                _ = args

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = start_http_server(self._server)
        if not wait_for_listener(self.base_url):
            raise RuntimeError(f"PDF OCR E2E server failed to start at {self.base_url}")

    def stats(self) -> dict[str, object]:
        with self._lock:
            requests_snapshot = json.loads(json.dumps(self._requests))
            return {
                "requests": requests_snapshot,
                "unique_pngs": len(self._png_hashes),
                "png_requests": sum(
                    1
                    for request in requests_snapshot
                    for image in request["images"]
                    if image["kind"] == "png"
                ),
                "jpeg_requests": sum(
                    1
                    for request in requests_snapshot
                    for image in request["images"]
                    if image["kind"] == "jpeg"
                ),
            }

    def stop(self) -> None:
        self.reader_release.set()
        self.generator_release.set()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class OpenAiEmbeddingServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        response_delay_s: float = 0.0,
        rate_limit_after_requests: int | None = None,
    ):
        self.response_delay_s = response_delay_s
        self.rate_limit_after_requests = rate_limit_after_requests
        self.rate_limit_input_substring: str | None = None
        self.before_reply = None
        self._request_count = 0
        self._request_lock = threading.Lock()
        self._accepted_requests = 0
        self._completed_requests = 0
        self._active_requests: dict[int, float] = {}
        self._allow_rate_limited_requests = threading.Event()

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                with outer._request_lock:
                    outer._accepted_requests += 1
                    request_id = outer._accepted_requests
                    outer._active_requests[request_id] = time.monotonic()
                try:
                    self._embedding_response()
                finally:
                    with outer._request_lock:
                        outer._active_requests.pop(request_id, None)
                        outer._completed_requests += 1

            def _embedding_response(self) -> None:
                if self.path != "/v1/embeddings":
                    self.send_error(404)
                    return

                content_length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(content_length)
                payload = json.loads(raw.decode("utf-8") or "{}")
                inputs = payload.get("input", [])
                if isinstance(inputs, str):
                    inputs = [inputs]

                with outer._request_lock:
                    outer._request_count += 1
                    request_number = outer._request_count
                    rate_limit_after_requests = outer.rate_limit_after_requests
                    rate_limit_input_substring = outer.rate_limit_input_substring
                should_rate_limit = (
                    rate_limit_after_requests is not None
                    and request_number > rate_limit_after_requests
                    and not outer._allow_rate_limited_requests.is_set()
                    and (
                        rate_limit_input_substring is None
                        or any(
                            rate_limit_input_substring in str(value) for value in inputs
                        )
                    )
                )
                if should_rate_limit:
                    body = json.dumps(
                        {
                            "error": {
                                "message": "rate limit exceeded in test fixture",
                                "type": "rate_limit_exceeded",
                            }
                        }
                    ).encode("utf-8")
                    self.send_response(429)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                if outer.response_delay_s > 0:
                    time.sleep(outer.response_delay_s)

                model = payload.get("model", "text-embedding-3-small")
                data = []
                for i, text in enumerate(inputs):
                    vector = outer._vector_for_text(str(text))
                    data.append(
                        {
                            "object": "embedding",
                            "index": i,
                            "embedding": vector,
                        }
                    )

                body = json.dumps(
                    {
                        "object": "list",
                        "data": data,
                        "model": model,
                        "usage": {
                            "prompt_tokens": max(1, len(inputs)),
                            "total_tokens": max(1, len(inputs)),
                        },
                    }
                ).encode("utf-8")
                # An explicit one-shot transient reply exercises the query
                # embedder's retry path after a synchronous policy change.
                callback = outer.before_reply
                if callback and callback(inputs) == 503:
                    body = b'{"error":{"message":"embedding unavailable"}}'
                    self.send_response(503)
                else:
                    self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                _ = outer
                _ = format
                _ = args

        self._server = ThreadingHTTPServer((host, 0), Handler)
        self.url = f"http://{host}:{self._server.server_port}"
        self._thread = start_http_server(self._server)
        if not wait_for_listener(self.url):
            raise RuntimeError(f"OpenAI embedding server failed to start at {self.url}")

    @staticmethod
    def _vector_for_text(text: str) -> list[float]:
        lowered = text.lower()
        # Keep named concepts distinct even when both inputs contain the
        # generic word "concept".  Returning the alpha vector for
        # "beta concept" makes ranking a nondeterministic exact tie.
        if "alpha" in lowered:
            return [1.0, 0.0, 0.0]
        if "beta" in lowered:
            return [0.0, 1.0, 0.0]
        if "concept" in lowered:
            return [1.0, 0.0, 0.0]
        if "retrieval" in lowered or "semantic" in lowered:
            return [0.8, 0.2, 0.0]
        return [0.0, 0.0, 1.0]

    def rate_limit_after_next_requests(
        self, count: int, *, input_substring: str | None = None
    ) -> None:
        with self._request_lock:
            self.rate_limit_after_requests = self._request_count + count
            self.rate_limit_input_substring = input_substring
            self._allow_rate_limited_requests.clear()

    def allow_rate_limited_requests(self) -> None:
        self._allow_rate_limited_requests.set()

    def stats(self) -> dict[str, object]:
        with self._request_lock:
            now = time.monotonic()
            return {
                "accepted_requests": self._accepted_requests,
                "decoded_requests": self._request_count,
                "completed_requests": self._completed_requests,
                "active_request_ages_s": [
                    round(now - started, 3)
                    for started in self._active_requests.values()
                ],
                "rate_limit_after_requests": self.rate_limit_after_requests,
            }

    def stop(self) -> None:
        self.allow_rate_limited_requests()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class RateLimitedOpenAiEmbeddingServer:
    def __init__(self, host: str = "127.0.0.1", *, allowed_successes: int = 1):
        port = find_free_port()
        self.url = f"http://{host}:{port}"
        self._allowed_successes = allowed_successes
        self._successful_requests = 0
        self.total_requests = 0
        self.rate_limited_requests = 0
        self._lock = threading.Lock()

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                if self.path != "/v1/embeddings":
                    self.send_error(404)
                    return

                content_length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(content_length)
                payload = json.loads(raw.decode("utf-8") or "{}")
                inputs = payload.get("input", [])
                if isinstance(inputs, str):
                    inputs = [inputs]

                model = payload.get("model", "text-embedding-3-small")
                with outer._lock:
                    outer.total_requests += 1
                    allow_success = (
                        outer._successful_requests < outer._allowed_successes
                    )
                    if allow_success:
                        outer._successful_requests += 1
                    else:
                        outer.rate_limited_requests += 1

                if not allow_success:
                    body = json.dumps(
                        {
                            "error": {
                                "message": "rate limit exceeded in test fixture",
                                "type": "rate_limit_exceeded",
                            }
                        }
                    ).encode("utf-8")
                    self.send_response(429)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                data = []
                for i, text in enumerate(inputs):
                    vector = OpenAiEmbeddingServer._vector_for_text(str(text))
                    data.append(
                        {
                            "object": "embedding",
                            "index": i,
                            "embedding": vector,
                        }
                    )

                body = json.dumps(
                    {
                        "object": "list",
                        "data": data,
                        "model": model,
                        "usage": {
                            "prompt_tokens": max(1, len(inputs)),
                            "total_tokens": max(1, len(inputs)),
                        },
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                _ = outer
                _ = format
                _ = args

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = start_http_server(self._server)
        if not wait_for_listener(self.url):
            raise RuntimeError(
                f"Rate-limited OpenAI embedding server failed to start at {self.url}"
            )

    def allow_all_requests(self) -> None:
        with self._lock:
            self._allowed_successes = 2**31 - 1

    def deny_requests(self) -> None:
        with self._lock:
            self._allowed_successes = self._successful_requests

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "total_requests": self.total_requests,
                "rate_limited_requests": self.rate_limited_requests,
                "successful_requests": self._successful_requests,
            }

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class PacingSensitiveOpenAiEmbeddingServer:
    def __init__(self, host: str = "127.0.0.1", *, min_interval_s: float = 0.01):
        port = find_free_port()
        self.url = f"http://{host}:{port}"
        self.min_interval_s = min_interval_s
        self.total_requests = 0
        self.rate_limited_requests = 0
        self.successful_requests = 0
        self._last_success_at = 0.0
        self._lock = threading.Lock()

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                if self.path != "/v1/embeddings":
                    self.send_error(404)
                    return

                content_length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(content_length)
                payload = json.loads(raw.decode("utf-8") or "{}")
                inputs = payload.get("input", [])
                if isinstance(inputs, str):
                    inputs = [inputs]

                model = payload.get("model", "text-embedding-3-small")
                now = time.monotonic()
                with outer._lock:
                    outer.total_requests += 1
                    allowed = (
                        outer._last_success_at == 0.0
                        or (now - outer._last_success_at) >= outer.min_interval_s
                    )
                    if allowed:
                        outer._last_success_at = now
                        outer.successful_requests += 1
                    else:
                        outer.rate_limited_requests += 1

                if not allowed:
                    body = json.dumps(
                        {
                            "error": {
                                "message": "request arrived before pacing interval elapsed",
                                "type": "rate_limit_exceeded",
                            }
                        }
                    ).encode("utf-8")
                    self.send_response(429)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                data = []
                for i, text in enumerate(inputs):
                    vector = OpenAiEmbeddingServer._vector_for_text(str(text))
                    data.append(
                        {
                            "object": "embedding",
                            "index": i,
                            "embedding": vector,
                        }
                    )

                body = json.dumps(
                    {
                        "object": "list",
                        "data": data,
                        "model": model,
                        "usage": {
                            "prompt_tokens": max(1, len(inputs)),
                            "total_tokens": max(1, len(inputs)),
                        },
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                _ = outer
                _ = format
                _ = args

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = start_http_server(self._server)
        if not wait_for_listener(self.url):
            raise RuntimeError(
                f"Pacing-sensitive OpenAI embedding server failed to start at {self.url}"
            )

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "total_requests": self.total_requests,
                "rate_limited_requests": self.rate_limited_requests,
                "successful_requests": self.successful_requests,
            }

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class InferenceEmbeddingServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        response_delay_s: float | None = 0.0,
        model_identity: str | int | None = None,
    ):
        port = find_free_port()
        self.base_url = f"http://{host}:{port}"
        self.url = inference_public_api_url(self.base_url)
        self.response_delay_s = response_delay_s
        self.model_identity = model_identity
        self.received_model_identities: list[str | None] = []
        self.received_corpus_model_identities: list[str | None] = []
        self._embedding_request_active = threading.Event()
        self._delay_enabled = threading.Event()
        self._delay_released = threading.Event()
        self._malformed_embedding_lock = threading.Lock()
        self._malformed_embedding_model: str | None = None
        self._transient_embedding_lock = threading.Lock()
        self._transient_embedding_model: str | None = None
        self._transient_embedding_requests = 0

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                content_length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(content_length)
                payload = json.loads(raw.decode("utf-8") or "{}")

                if self.path in (
                    "/chunk",
                    "/api/chunk",
                    f"{INFERENCE_PUBLIC_API_ROOT}/chunk",
                ):
                    model = payload.get("config", {}).get("model")
                    if model != "antfly-chunker-v1":
                        self.send_error(400)
                        return
                    input_value = payload.get("input", "")
                    text = str(input_value)
                    if "beta body" in text:
                        chunks = [
                            {
                                "id": 0,
                                "mime_type": "text/plain",
                                "text": "beta body",
                                "start_char": 0,
                                "end_char": 9,
                            },
                            {
                                "id": 1,
                                "mime_type": "text/plain",
                                "text": "chunk tail",
                                "start_char": 10,
                                "end_char": 20,
                            },
                        ]
                    else:
                        chunks = [
                            {
                                "id": 0,
                                "mime_type": "text/plain",
                                "text": "alpha body",
                                "start_char": 0,
                                "end_char": 10,
                            },
                            {
                                "id": 1,
                                "mime_type": "text/plain",
                                "text": "chunk tail",
                                "start_char": 11,
                                "end_char": 21,
                            },
                        ]

                    body = json.dumps({"object": "list", "data": chunks}).encode(
                        "utf-8"
                    )
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                if self.path in (
                    "/embed",
                    "/embeddings",
                    "/api/embed",
                    f"{INFERENCE_PUBLIC_API_ROOT}/embed",
                    f"{INFERENCE_PUBLIC_API_ROOT}/embeddings",
                ):
                    outer.received_model_identities.append(
                        payload.get("model_identity")
                    )
                    if (
                        outer.model_identity is not None
                        and self.headers.get("Accept") != "application/json"
                    ):
                        self.send_error(
                            400, "pinned embeddings require identity-bearing JSON"
                        )
                        return
                    # Match the inference API's optional, non-nullable strings.
                    # Permissive fixtures previously hid invalid database requests.
                    for field in ("task_type", "instruction"):
                        if field in payload and not isinstance(payload[field], str):
                            self.send_error(400, f"{field} must be a string")
                            return
                    model = payload.get("model", "")
                    is_dimension_probe = (
                        "antfly embedding dimension probe"
                        in json.dumps(payload.get("input", ""))
                    )
                    if not is_dimension_probe:
                        outer.received_corpus_model_identities.append(
                            payload.get("model_identity")
                        )
                    with outer._transient_embedding_lock:
                        transient = (
                            outer._transient_embedding_model is not None
                            and outer._transient_embedding_model in model
                            and not is_dimension_probe
                        )
                        if transient:
                            outer._transient_embedding_requests += 1
                    if transient:
                        self.send_error(503, "transient embedding fixture")
                        return
                    with outer._malformed_embedding_lock:
                        malformed = (
                            outer._malformed_embedding_model is not None
                            and outer._malformed_embedding_model in model
                        )
                        if malformed:
                            outer._malformed_embedding_model = None
                    if malformed:
                        body = json.dumps(
                            {
                                "object": "list",
                                "data": [
                                    {
                                        "object": "embedding",
                                        "index": 0,
                                        "embedding": [1.0, 0.0],
                                    }
                                ],
                                "model": model,
                            }
                        ).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    # Corpus work can be held to exercise lifecycle and
                    # scheduling edges without turning the control-plane
                    # dimension probe into the same long-running batch. The
                    # probe is a separate, bounded admission class.
                    if outer._delay_enabled.is_set() and not is_dimension_probe:
                        outer._embedding_request_active.set()
                        outer._delay_released.wait(outer.response_delay_s)
                    input_value = payload.get("input", [])
                    if isinstance(input_value, list):
                        values = [
                            outer._vector_for_text(json.dumps(item))
                            for item in input_value
                        ]
                    else:
                        values = [outer._vector_for_text(str(input_value))]

                    if model == "antfly-sparse-v1":
                        data = [
                            {
                                "object": "embedding",
                                "index": i,
                                "embedding": (
                                    {"indices": [7, 42], "values": [1.5, 0.5]}
                                    if vector[0] > vector[1]
                                    else {"indices": [7, 42], "values": [0.25, 1.0]}
                                ),
                            }
                            for i, vector in enumerate(values)
                        ]
                    else:
                        data = [
                            {
                                "object": "embedding",
                                "index": i,
                                "embedding": vector,
                            }
                            for i, vector in enumerate(values)
                        ]
                    body = json.dumps(
                        {
                            "object": "list",
                            "data": data,
                            "model": model or "antfly-embed-v1",
                            **(
                                {"model_identity": outer.model_identity}
                                if outer.model_identity is not None
                                else {}
                            ),
                            "usage": {
                                "prompt_tokens": max(1, len(values)),
                                "total_tokens": max(1, len(values)),
                            },
                        }
                    ).encode("utf-8")

                    try:
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                    except (BrokenPipeError, ConnectionResetError):
                        # An activation request may preempt the worker that
                        # owns this provider call.
                        pass
                    return

                self.send_error(404)

            def log_message(self, format: str, *args: object) -> None:
                _ = outer
                _ = format
                _ = args

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = start_http_server(self._server)
        if not wait_for_listener(self.url):
            raise RuntimeError(
                f"Inference embedding server failed to start at {self.url}"
            )

    @staticmethod
    def _vector_for_text(text: str) -> list[float]:
        lowered = text.lower()
        if "alpha concept" in lowered or "alpha body" in lowered:
            return [1.0, 0.0, 0.0]
        if "beta body" in lowered:
            return [0.0, 1.0, 0.0]
        if '"mime_type": "image/png"' in lowered or '"type": "media"' in lowered:
            return [1.0, 0.0, 0.0]
        return [0.0, 0.0, 1.0]

    def wait_for_embedding_request(self, timeout_s: float) -> bool:
        return self._embedding_request_active.wait(timeout_s)

    def arm_delay(self) -> None:
        self._embedding_request_active.clear()
        self._delay_released.clear()
        self._delay_enabled.set()

    def arm_malformed_embedding_response(self, model: str) -> None:
        """Give the next request for ``model`` a wrong-dimension vector."""
        with self._malformed_embedding_lock:
            self._malformed_embedding_model = model

    def arm_transient_embedding_failures(self, model: str) -> None:
        with self._transient_embedding_lock:
            self._transient_embedding_requests = 0
            self._transient_embedding_model = model

    def release_transient_embedding_failures(self) -> None:
        with self._transient_embedding_lock:
            self._transient_embedding_model = None

    @property
    def transient_embedding_requests(self) -> int:
        with self._transient_embedding_lock:
            return self._transient_embedding_requests

    @property
    def embedding_delay_blocked(self) -> bool:
        """The explicit gate still owns an admitted corpus request."""
        return (
            self.response_delay_s is None
            and self._delay_enabled.is_set()
            and self._embedding_request_active.is_set()
            and not self._delay_released.is_set()
        )

    def release_delay(self) -> None:
        self._delay_enabled.clear()
        self._delay_released.set()

    def stop(self) -> None:
        self.release_delay()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


def _models_dir() -> Path:
    home = os.environ.get("HOME")
    return (
        Path(home).expanduser() / ".antfly" / "inference" / "models"
        if home
        else Path("./models")
    )


def _embeddinggemma2_model_dir() -> Path:
    # Match registry.modelInstallDirAlloc: <models>/<owner>/<name>/<install>,
    # falling back to the pre-container `<repo>--antfly-<hash>` location.
    repo, variant = EMBEDDINGGEMMA2_MODEL.split(":", 1)
    current = _models_dir() / repo / variant.replace("/", "%2F")
    if current.exists():
        return current
    suffix = hashlib.sha256(variant.encode()).hexdigest()[:16]
    legacy = _models_dir() / f"{repo}--antfly-{suffix}"
    return legacy if legacy.exists() else current


def _embeddinggemma2_available(model_dir: Path) -> bool:
    return not (model_dir / ".antfly-download-in-progress").exists() and all(
        (model_dir / name).is_file() for name in EMBEDDINGGEMMA2_FILES
    )


def _env_truthy(name: str) -> bool:
    return os.environ.get(name, "").lower() in {"1", "true", "yes", "on"}


def _isolate_owner_workspace(monkeypatch, root):
    # Keep Python and subprocess scratch alongside the cluster data.
    monkeypatch.setenv("TMPDIR", str(root))
    monkeypatch.setattr(tempfile, "tempdir", str(root))
    for backend in ("RAFT", "QUEPAXA"):
        for role in ("PRIMARY", "WAL", "DATA", "DATA_SNAPSHOT", "METADATA"):
            monkeypatch.delenv(f"ANTFLY_{backend}_{role}_KEYRING", raising=False)


@pytest.fixture
def encrypted_owner_workspace(monkeypatch):
    from encrypted_volumes import encrypted_image

    with encrypted_image("cluster-owner", size_gib=8) as root:
        _isolate_owner_workspace(monkeypatch, root)
        yield root


@pytest.fixture
def protected_index_cluster(request, monkeypatch):
    """Use one storage policy for splits, merges, and interrupted rejoin."""
    import test_backup_restore as backups
    from encrypted_volumes import record_volume_evidence

    engine_only = _env_truthy("ANTFLY_E2E_INDEX_STORAGE_ONLY")
    if engine_only:
        if _env_truthy("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES"):
            pytest.fail("storage-only index tests cannot qualify encrypted volumes")
        root = (
            request.getfixturevalue("tmp_path").resolve(strict=True) / "protected-index"
        )
        root.mkdir(mode=0o700)
        _isolate_owner_workspace(monkeypatch, root)
    else:
        root = request.getfixturevalue("encrypted_owner_workspace")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))

    @contextmanager
    def start(backend, **options):
        cluster = backups.ThreeByThreeBackupCluster(
            binary,
            root_parent=root,
            **backups.VoterAdapter(backend).protected_options(),
            **options,
        )
        try:
            if engine_only:
                # Only this fixture can opt out of the host mount check. Never
                # infer an exception for unrelated drills from the environment.
                cluster.index_storage_workspace = root
                backups._assert_workspace_paths(root, *backups._owner_paths(cluster))
            else:
                backups._assert_owner_device(root, cluster)
            yield cluster
        finally:
            cluster.stop()
        if engine_only:
            request.node.user_properties.append(("index_storage_only", backend))
        else:
            record_volume_evidence(request)
        if recovery := getattr(cluster, "mixed_index_recovery", None):
            evidence = dict(recovery, backend=cluster.backend, case=request.node.name)
            request.node.user_properties.append(
                ("mixed_index_recovery", json.dumps(evidence, sort_keys=True))
            )

    return start


@pytest.fixture(scope="session")
def serverless_runtime():
    url = os.environ.get("ANTFLY_SERVERLESS_URL")
    if url:
        url = url.rstrip("/")
        if not wait_for_server(url, timeout=10):
            pytest.skip(f"Server at {url} is not reachable")
        yield url, None
        return

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip("Set ANTFLY_SERVERLESS_URL or ANTFLY_BIN to run E2E tests")

    port = find_free_port()
    server = AntflyServer(binary, "127.0.0.1", port)
    yield server.url, server
    server.stop()


@pytest.fixture(scope="session")
def serverless_api(serverless_runtime):
    session = requests.Session()
    session.headers["Content-Type"] = "application/json"
    session.headers["Connection"] = "close"
    base_url, server = serverless_runtime

    class Api:
        def __init__(
            self,
            session: requests.Session,
            base_url: str,
            server_ref: AntflyServer | None,
        ):
            self.s = session
            self.url = base_url.rstrip("/")
            self._server = server_ref

        def _check(self, response: requests.Response) -> dict:
            if response.status_code >= 400:
                body = response.text.strip()
                logs = ""
                if self._server is not None:
                    logs = self._server.debug_logs().strip()
                message = f"{response.status_code} {response.reason} for {response.request.method} {response.url}"
                if body:
                    message += f"\n[body]\n{body}"
                if logs:
                    message += f"\n[logs]\n{logs}"
                raise requests.HTTPError(message, response=response)
            return response.json()

        def get(self, path: str, *, timeout_s: float = 10.0) -> dict:
            return self._check(self.s.get(f"{self.url}{path}", timeout=timeout_s))

        def post(self, path: str, payload: dict, *, timeout_s: float = 10.0) -> dict:
            return self._check(
                self.s.post(f"{self.url}{path}", json=payload, timeout=timeout_s)
            )

        def put(self, path: str, payload: dict) -> dict:
            return self._check(
                self.s.put(f"{self.url}{path}", json=payload, timeout=10)
            )

        def status(self) -> dict:
            return self.get("/status")

        def ensure_table(self, table_name: str, created_at_ns: int = 100) -> dict:
            return self.put(f"/tables/{table_name}", {"created_at_ns": created_at_ns})

        def update_table(self, table_name: str, payload: dict) -> dict:
            return self.put(f"/tables/{table_name}", payload)

        def ingest_table(
            self, table_name: str, timestamp_ns: int, mutations: list[dict]
        ) -> dict:
            return self.put(
                f"/tables/{table_name}/ingest-batch",
                {"timestamp_ns": timestamp_ns, "mutations": mutations},
            )

        def list_indexes(self, table_name: str) -> dict:
            return self.get(f"/tables/{table_name}/indexes")

        def get_index(self, table_name: str, index_name: str) -> dict:
            return self.get(f"/tables/{table_name}/indexes/{index_name}")

        def create_index(self, table_name: str, index_name: str, payload: dict) -> dict:
            created = create_index_with_retry(self, table_name, index_name, payload)
            deadline = time.monotonic() + 10.0
            while True:
                try:
                    current = self.get(f"/tables/{table_name}/indexes/{index_name}")
                    config = current.get("config", {})
                    if config.get("name") == index_name:
                        return created
                except requests.RequestException:
                    pass
                if time.monotonic() >= deadline:
                    return created
                time.sleep(0.1)

        def wait_index_ready(
            self,
            table_name: str,
            index_name: str,
            *,
            timeout_s: float = 30.0,
            interval_s: float = 0.5,
            until: Literal["queryable", "complete"],
            require_query_fresh: bool = False,
        ) -> dict:
            deadline = time.monotonic() + timeout_s
            last_info: dict[str, Any] | None = None
            last_error: BaseException | None = None
            while True:
                try:
                    last_info = self.get(f"/tables/{table_name}/indexes/{index_name}")
                    ready = ready_index_status(
                        last_info,
                        until=until,
                        require_query_fresh=require_query_fresh,
                    )
                    if ready is not None:
                        return ready
                except requests.RequestException as exc:
                    last_error = exc
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        _index_ready_timeout_message(
                            table_name,
                            index_name,
                            until,
                            timeout_s,
                            last_info,
                            last_error,
                            self._server,
                        )
                    )
                time.sleep(interval_s)

        def delete_index(self, table_name: str, index_name: str) -> dict:
            return self._check(
                self.s.delete(
                    f"{self.url}/tables/{table_name}/indexes/{index_name}", timeout=10
                )
            )

        def build_table(
            self, table_name: str, *, timeout_s: float = 10.0, interval_s: float = 0.1
        ) -> dict:
            if not math.isfinite(timeout_s) or timeout_s <= 0:
                raise ValueError("publication timeout must be finite and positive")
            if not math.isfinite(interval_s) or interval_s <= 0:
                raise ValueError("publication interval must be finite and positive")
            deadline = time.monotonic() + timeout_s
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"Publication deadline expired: {table_name}")
                try:
                    return self.post(
                        antfly_internal_api_path(f"/tables/{table_name}/build"),
                        {},
                        timeout_s=min(10.0, remaining),
                    )
                except requests.HTTPError as exc:
                    delay = publication_retry_delay(exc.response, interval_s)
                    # Never retry earlier than requested or give each attempt
                    # a fresh timeout. Preserve the last HTTP error on expiry.
                    if delay is None or delay >= deadline - time.monotonic():
                        raise
                    time.sleep(delay)
                    if time.monotonic() >= deadline:
                        raise

        def table_build_status(
            self, table_name: str, *, timeout_s: float = 10.0
        ) -> dict:
            return self.get(
                antfly_internal_api_path(f"/tables/{table_name}/build-status"),
                timeout_s=timeout_s,
            )

        def batch_table(
            self,
            table_name: str,
            *,
            inserts: dict[str, dict] | None = None,
            deletes: list[str] | None = None,
            transforms: list[dict[str, object]] | None = None,
            sync_level: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {}
            if inserts:
                payload["inserts"] = inserts
            if deletes:
                payload["deletes"] = deletes
            if transforms:
                payload["transforms"] = transforms
            if sync_level is not None:
                payload["sync_level"] = sync_level
            timeout = (
                60 if sync_level in {"full_text", "enrichments", "full_index"} else 10
            )
            return self._check(
                self.s.post(
                    f"{self.url}/tables/{table_name}/batch",
                    json=payload,
                    timeout=timeout,
                )
            )

        def query_published(self, table_name: str) -> dict:
            return self.get(f"/tables/{table_name}/query/published")

        def query_latest(self, table_name: str) -> dict:
            return self.get(f"/tables/{table_name}/query/latest")

        def query_table(self, table_name: str, payload: dict) -> dict:
            return self.post(f"/tables/{table_name}/query", payload)

        def search_table(self, table_name: str, payload: dict) -> dict:
            return self.post(f"/tables/{table_name}/query/search", payload)

        def graph_neighbors(self, table_name: str, payload: dict) -> dict:
            return self.post(f"/tables/{table_name}/query/graph/neighbors", payload)

        def graph_traverse(self, table_name: str, payload: dict) -> dict:
            return self.post(f"/tables/{table_name}/query/graph/traverse", payload)

        def graph_shortest_path(self, table_name: str, payload: dict) -> dict:
            return self.post(f"/tables/{table_name}/query/graph/shortest-path", payload)

        def query_head_artifact(self, namespace: str, artifact_index: int) -> dict:
            return self.get(
                antfly_internal_api_path(
                    f"/namespaces/{namespace}/query/head/artifacts/{artifact_index}"
                )
            )

    yield Api(session, base_url, server)
    session.close()


@pytest.fixture(scope="function")
def inference_reranker_server():
    server = InferenceRerankerServer()
    yield server
    server.stop()


@pytest.fixture(scope="function")
def inference_reranker(inference_reranker_server):
    return inference_reranker_server.url


@pytest.fixture(scope="function")
def inference_generator():
    server = InferenceGeneratorServer()
    yield server.url
    server.stop()


@pytest.fixture(scope="function")
def pdf_ocr_e2e_server():
    server = PdfOcrE2EServer()
    yield server
    server.stop()


@pytest.fixture(scope="function")
def openai_embedder():
    server = OpenAiEmbeddingServer()
    yield server.url
    server.stop()


@pytest.fixture(scope="function")
def slow_openai_embedder():
    server = OpenAiEmbeddingServer(response_delay_s=2.0)
    yield server.url
    server.stop()


@pytest.fixture(scope="function")
def slow_inference_embedder():
    server = InferenceEmbeddingServer(response_delay_s=30.0)
    yield server
    server.stop()


@pytest.fixture(scope="function")
def progressive_openai_embedder():
    """Throttle the second write after its first durable page is embedded."""
    server = OpenAiEmbeddingServer()
    yield server
    server.stop()


@pytest.fixture(scope="function")
def rate_limited_openai_embedder():
    server = RateLimitedOpenAiEmbeddingServer()
    yield server
    server.stop()


@pytest.fixture(scope="function")
def single_item_enrichment_batches(monkeypatch):
    monkeypatch.setenv("ANTFLY_ENRICHMENT_EMBED_BATCH_ITEMS", "1")


@pytest.fixture(scope="function")
def pacing_sensitive_openai_embedder():
    server = PacingSensitiveOpenAiEmbeddingServer()
    yield server
    server.stop()


@pytest.fixture(scope="function")
def strict_pacing_sensitive_openai_embedder():
    server = PacingSensitiveOpenAiEmbeddingServer(min_interval_s=0.2)
    yield server
    server.stop()


@pytest.fixture(scope="function")
def inference_embedder():
    server = InferenceEmbeddingServer()
    yield server.url
    server.stop()


@pytest.fixture(scope="session")
def embeddinggemma2_model_available():
    model_dir = _embeddinggemma2_model_dir()
    if _embeddinggemma2_available(model_dir):
        return model_dir
    if not _env_truthy(ALLOW_REAL_MODEL_DOWNLOAD_ENV):
        pytest.skip(
            f"EmbeddingGemma2 bundle files are not present at {model_dir}; set {ALLOW_REAL_MODEL_DOWNLOAD_ENV}=1 to download them"
        )

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"Antfly binary not found for model download: {binary}")

    subprocess.run(
        [
            binary,
            "inference",
            "pull",
            f"hf:{EMBEDDINGGEMMA2_MODEL}",
            "--tasks",
            "embed",
        ],
        cwd=REPO_ROOT,
        check=True,
    )
    if not model_dir.exists():
        raise RuntimeError(
            f"antfly inference pull finished but did not create {model_dir}"
        )
    if not _embeddinggemma2_available(model_dir):
        raise RuntimeError(f"EmbeddingGemma2 bundle files are missing from {model_dir}")
    return model_dir


@pytest.fixture(scope="function")
def real_embeddinggemma2_backup_api(request, embeddinggemma2_model_available):
    _ = embeddinggemma2_model_available
    return request.getfixturevalue("backup_api")


@pytest.fixture(scope="module")
def _reusable_stateful_runtime():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"Public API binary not found: {binary}")
    server = _start_stateful_server_with_retry(binary, find_free_port())
    default_api_root = ANTFLY_PUBLIC_API_ROOT if Path(binary).name == "antfly" else ""
    runtime = ReusableAntflyRuntime(server, default_api_root=default_api_root)
    yield runtime
    server.stop(test_failed=runtime.test_failed)


_REPLICATED_STATUS_AUTH = pytest.StashKey[bool]()


@pytest.fixture
def replicated_api(three_by_three_backup_cluster, monkeypatch, request):
    """Use the standard API client against the first hosted data gateway."""
    monkeypatch.setenv(
        "ANTFLY_STATEFUL_URL", three_by_three_backup_cluster.data_urls[0]
    )
    monkeypatch.setenv("ANTFLY_STATEFUL_API_ROOT", "/db/v1")
    request.node.stash[_REPLICATED_STATUS_AUTH] = (
        three_by_three_backup_cluster.data_status_requires_auth
    )
    api = request.getfixturevalue("stateful_api")
    # This client uses an external URL, so the usual single-process server
    # reference is absent. Retain only the paths for failure diagnostics.
    api.cluster_logs = (
        *three_by_three_backup_cluster.metadata_log_paths,
        *three_by_three_backup_cluster.data_log_paths,
    )
    return api


@pytest.fixture(scope="function")
def stateful_api(request: pytest.FixtureRequest):
    base_url = os.environ.get("ANTFLY_STATEFUL_URL")
    server: (
        PublicAntflyServer | StandaloneAntflyServer | StatefulAntflyServer | None
    ) = None
    reusable_runtime: ReusableAntflyRuntime | None = None
    default_root = os.environ.get("ANTFLY_STATEFUL_API_ROOT")
    if not base_url:
        if _uses_reusable_antfly_process(request):
            reusable_runtime = request.getfixturevalue("_reusable_stateful_runtime")
            server = reusable_runtime.server
            binary = server.binary
            if default_root is None:
                default_root = reusable_runtime.default_api_root
        else:
            binary = resolve_binary_path(
                os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
            )
            if not Path(binary).exists():
                pytest.skip(f"Public API binary not found: {binary}")
            fresh = request.node.get_closest_marker("fresh_antfly_process")
            options = fresh.kwargs if fresh else {}
            server = _start_stateful_server_with_retry(
                binary,
                find_free_port(),
                raft_data_config=options.get("raft_data_config"),
                enroll_store_root=options.get("enroll_store_root", True),
            )
        base_url = server.url
        if default_root is None and Path(binary).name == "antfly":
            default_root = ANTFLY_PUBLIC_API_ROOT

    base = antfly_public_api_url(
        base_url, root=default_root if default_root is not None else ""
    )

    # This test owns the cluster. A protected listener returns 401 on the
    # readiness probe. A missing listener must fail the test, never skip it.
    replicated_auth = request.node.stash.get(_REPLICATED_STATUS_AUTH, None)
    if reusable_runtime is None and not wait_for_server(
        base, timeout=10, allow_unauthorized=bool(replicated_auth)
    ):
        if replicated_auth is not None:
            pytest.fail(f"Replicated API at {base} is not reachable")
        pytest.skip(f"Public API at {base} is not reachable")

    session = requests.Session()
    session.headers["Content-Type"] = "application/json"
    session.headers["Connection"] = "close"

    class PublicApi:
        def __init__(
            self,
            session: requests.Session,
            base_url: str,
            server_ref: (
                PublicAntflyServer
                | StandaloneAntflyServer
                | StatefulAntflyServer
                | None
            ),
        ):
            self.s = session
            self.url = base_url.rstrip("/")
            self._server = server_ref
            self.cluster_logs: tuple[Path, ...] = ()
            self._request_lock = threading.Lock()
            self._created_tables: set[str] = set()

        def _raise_request_error(self, err: requests.RequestException) -> None:
            if self.cluster_logs:
                limit = FAILURE_LOG_TAIL_LIMIT // len(self.cluster_logs)
                for path in self.cluster_logs:
                    try:
                        tail = _read_log_tail(path, limit=limit)
                    except OSError:
                        continue
                    if tail:
                        err.add_note(f"[{path.name}]\n{tail}")
            raise_request_error_with_logs(err, self._server)

        def debug_logs(self) -> str:
            if self._server is None:
                return ""
            return self._server.debug_logs().strip()

        def _check(self, response: requests.Response) -> Any:
            if response.status_code >= 400:
                body = response.text.strip()
                if body:
                    raise requests.HTTPError(
                        f"{response.status_code} {response.reason} for url: {response.url} body={body}",
                        response=response,
                    )
                response.raise_for_status()
            if not response.content:
                return {}
            return response.json()

        def _decode(self, response: requests.Response) -> Any:
            if not response.content:
                return {}
            return response.json()

        @property
        def uses_stateful_raft(self) -> bool:
            return isinstance(self._server, StatefulAntflyServer)

        @property
        def supports_restart(self) -> bool:
            """Whether this fixture owns a server with a restart lifecycle."""
            return self._server is not None and callable(
                getattr(self._server, "restart", None)
            )

        def restart_server(self) -> None:
            server = self._server
            if not self.supports_restart:
                raise RuntimeError(
                    "restart is only available for locally managed stateful servers"
                )
            assert server is not None
            with self._request_lock:
                self.s.close()
                server.restart()
                if not wait_for_server(self.url, timeout=20):
                    logs = server.debug_logs().strip()
                    raise RuntimeError(
                        f"stateful server failed to restart at {self.url}\n{logs}"
                    )
                new_session = requests.Session()
                new_session.headers["Content-Type"] = "application/json"
                new_session.headers["Connection"] = "close"
                self.s = new_session

        def pause_server(self) -> None:
            server = self._server
            if server is None or not hasattr(server, "pause"):
                raise AssertionError(
                    "pause is only available for locally managed stateful servers"
                )
            with self._request_lock:
                self.s.close()
                server.pause()

        def resume_server(self) -> None:
            server = self._server
            if server is None or not hasattr(server, "resume"):
                raise AssertionError(
                    "resume is only available for locally managed stateful servers"
                )
            with self._request_lock:
                server.resume()
                if not wait_for_server(self.url, timeout=20):
                    logs = server.debug_logs().strip()
                    raise AssertionError(
                        f"stateful server failed to resume at {self.url}\n{logs}"
                    )
                new_session = requests.Session()
                new_session.headers["Content-Type"] = "application/json"
                new_session.headers["Connection"] = "close"
                self.s = new_session

        def corrupt_embedding_artifact(
            self, table_name: str, doc_key: str, index_name: str
        ) -> None:
            server = self._server
            if server is None:
                raise AssertionError(
                    "artifact corruption is only available for locally managed stateful servers"
                )
            encoded_name = quote(table_name, safe="")
            internal_url = f"{server.url}{antfly_internal_api_path(f'/tables/{encoded_name}/corrupt-embedding-artifact')}"
            try:
                with self._request_lock:
                    self._check(
                        self.s.post(
                            internal_url,
                            headers=internal_service_headers(),
                            json={
                                "logical_table": True,
                                "doc_key": doc_key,
                                "index_name": index_name,
                            },
                            timeout=30,
                        )
                    )
            except requests.RequestException as err:
                self._raise_request_error(err)
            self.restart_server()

        def get(self, path: str) -> Any:
            try:
                with self._request_lock:
                    return self._check(self.s.get(f"{self.url}{path}", timeout=30))
            except requests.RequestException as err:
                self._raise_request_error(err)

        def post(self, path: str, payload: dict) -> Any:
            try:
                with self._request_lock:
                    result = self._check(
                        self.s.post(f"{self.url}{path}", json=payload, timeout=30)
                    )
                if table_name := _created_table_from_path(path):
                    self._created_tables.add(table_name)
                return result
            except requests.RequestException as err:
                self._raise_request_error(err)

        def put(self, path: str, payload: dict) -> Any:
            try:
                with self._request_lock:
                    return self._check(
                        self.s.put(f"{self.url}{path}", json=payload, timeout=30)
                    )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def _request(
            self, method: str, path: str, payload: dict | None = None
        ) -> requests.Response:
            try:
                with self._request_lock:
                    return self.s.request(
                        method, f"{self.url}{path}", json=payload, timeout=30
                    )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def delete(self, path: str) -> Any:
            try:
                with self._request_lock:
                    return self._check(self.s.delete(f"{self.url}{path}", timeout=30))
            except requests.RequestException as err:
                self._raise_request_error(err)

        def create_table(
            self,
            table_name: str,
            *,
            num_shards: int = 1,
            description: str | None = None,
            indexes: dict[str, dict] | None = None,
            storage: dict[str, str] | None = None,
        ) -> dict:
            payload: dict[str, object] = {"num_shards": num_shards}
            if storage is not None:
                payload["storage"] = storage
            if description is not None:
                payload["description"] = description
            if indexes is not None:
                payload["indexes"] = indexes
            deadline = time.monotonic() + 5.0
            while True:
                try:
                    with self._request_lock:
                        response = self.s.post(
                            f"{self.url}/tables/{table_name}", json=payload, timeout=30
                        )
                except requests.RequestException as err:
                    if time.monotonic() >= deadline:
                        self._raise_request_error(err)
                    time.sleep(0.1)
                    continue
                if response.status_code not in (404, 500):
                    return finish_create_table(self, table_name, response)
                if time.monotonic() >= deadline:
                    return self._check(response)
                time.sleep(0.1)

        def get_table(self, table_name: str) -> dict:
            return self.get(f"/tables/{table_name}")

        def delete_table(self, table_name: str) -> dict:
            return self.delete(f"/tables/{table_name}")

        def update_schema(self, table_name: str, schema: dict) -> dict:
            return self.put(f"/tables/{table_name}/schema", schema)

        def query_table(self, table_name: str, payload: dict) -> dict:
            return self.post(f"/tables/{table_name}/query", payload)

        def inference_embed(
            self, model: str, text: str, *, timeout_s: float = 120.0
        ) -> dict:
            base_url = self.url.removesuffix(ANTFLY_PUBLIC_API_ROOT)
            try:
                with self._request_lock:
                    response = self.s.post(
                        f"{base_url}{INFERENCE_PUBLIC_API_ROOT}/embed",
                        json={"model": model, "input": text},
                        timeout=timeout_s,
                    )
                return self._check(response)
            except requests.RequestException as err:
                self._raise_request_error(err)

        def batch_write(
            self,
            table_name: str,
            *,
            inserts: dict[str, dict] | None = None,
            deletes: list[str] | None = None,
            transforms: list[dict[str, object]] | None = None,
            sync_level: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {}
            if inserts:
                payload["inserts"] = inserts
            if deletes:
                payload["deletes"] = deletes
            if transforms:
                payload["transforms"] = transforms
            if sync_level is not None:
                payload["sync_level"] = sync_level
            return self.post(f"/tables/{table_name}/batch", payload)

        def linear_merge(
            self,
            table_name: str,
            *,
            records: dict[str, object],
            last_merged_id: str = "",
            dry_run: bool = False,
            sync_level: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {
                "records": records,
                "last_merged_id": last_merged_id,
                "dry_run": dry_run,
            }
            if sync_level is not None:
                payload["sync_level"] = sync_level
            return self.post(f"/tables/{table_name}/merge", payload)

        def backup_table(
            self,
            table_name: str,
            *,
            backup_id: str,
            location: str,
            backup_format: str | None = None,
        ) -> dict:
            try:
                payload: dict[str, object] = {
                    "backup_id": backup_id,
                    "location": location,
                    "connection": E2E_BACKUP_CONNECTION,
                }
                if backup_format is not None:
                    payload["format"] = backup_format
                with self._request_lock:
                    response = self.s.post(
                        f"{self.url}/tables/{table_name}/backup",
                        json=payload,
                        timeout=120,
                    )
                return self._check(response)
            except requests.RequestException as err:
                self._raise_request_error(err)

        def restore_table(
            self, table_name: str, *, backup_id: str, location: str
        ) -> dict:
            try:
                with self._request_lock:
                    response = self.s.post(
                        f"{self.url}/tables/{table_name}/restore",
                        json={
                            "backup_id": backup_id,
                            "location": location,
                            "connection": E2E_BACKUP_CONNECTION,
                        },
                        timeout=120,
                    )
                accepted = self._check(response)
                return _wait_for_restore_job(
                    self.get, accepted, debug_logs=self.debug_logs
                )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def cluster_backup(
            self,
            *,
            backup_id: str,
            location: str,
            connection: str = E2E_BACKUP_CONNECTION,
            table_names: list[str] | None = None,
            backup_format: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {
                "backup_id": backup_id,
                "location": location,
                "connection": connection,
            }
            if table_names is not None:
                payload["table_names"] = table_names
            if backup_format is not None:
                payload["format"] = backup_format
            try:
                with self._request_lock:
                    return self._check(
                        self.s.post(f"{self.url}/backup", json=payload, timeout=120)
                    )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def cluster_restore(
            self,
            *,
            backup_id: str,
            location: str,
            connection: str = E2E_BACKUP_CONNECTION,
            table_names: list[str] | None = None,
            restore_mode: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {
                "backup_id": backup_id,
                "location": location,
                "connection": connection,
            }
            if table_names is not None:
                payload["table_names"] = table_names
            if restore_mode is not None:
                payload["restore_mode"] = restore_mode
            try:
                with self._request_lock:
                    accepted = self._check(
                        self.s.post(f"{self.url}/restore", json=payload, timeout=120)
                    )
                return _wait_for_restore_job(
                    self.get, accepted, debug_logs=self.debug_logs
                )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def list_backups(
            self, *, location: str, connection: str = E2E_BACKUP_CONNECTION
        ) -> dict:
            response = self.s.get(
                f"{self.url}/backups",
                params={"location": location, "connection": connection},
                timeout=30,
            )
            return self._check(response)

        def batch_write_with_timeout(
            self,
            table_name: str,
            *,
            inserts: dict[str, dict] | None = None,
            deletes: list[str] | None = None,
            transforms: list[dict[str, object]] | None = None,
            sync_level: str | None = None,
            timeout_s: float,
        ) -> dict:
            payload: dict[str, object] = {}
            if inserts:
                payload["inserts"] = inserts
            if deletes:
                payload["deletes"] = deletes
            if transforms:
                payload["transforms"] = transforms
            if sync_level is not None:
                payload["sync_level"] = sync_level
            with self._request_lock:
                response = self.s.post(
                    f"{self.url}/tables/{table_name}/batch",
                    json=payload,
                    timeout=timeout_s,
                )
            return self._check(response)

        def multi_batch(
            self, tables: dict[str, dict], *, sync_level: str | None = None
        ) -> dict:
            payload: dict[str, object] = {"tables": tables}
            if sync_level is not None:
                payload["sync_level"] = sync_level
            response = self._request("POST", "/batch", payload)
            if response.status_code != 201:
                return self._check(response)
            return self._decode(response)

        def lookup_key(self, table_name: str, key: str) -> dict:
            return self.get(lookup_key_path(table_name, key))

        def scan_keys(self, table_name: str, payload: dict) -> list[dict]:
            response = self._request("POST", f"/tables/{table_name}/documents", payload)
            if response.status_code >= 400:
                return self._check(response)
            if not response.content:
                return []
            return [
                json.loads(line) for line in response.text.splitlines() if line.strip()
            ]

        def lookup_key_with_version(
            self, table_name: str, key: str
        ) -> tuple[dict, str | None]:
            response = self._request("GET", lookup_key_path(table_name, key))
            body = self._check(response)
            return body, response.headers.get("X-Antfly-Version")

        def commit_transaction(
            self,
            *,
            read_set: list[dict[str, object]],
            tables: dict[str, dict],
            sync_level: str | None = None,
        ) -> tuple[int, dict]:
            payload: dict[str, object] = {
                "read_set": read_set,
                "tables": tables,
            }
            if sync_level is not None:
                payload["sync_level"] = sync_level
            response = self._request("POST", "/transactions/commit", payload)
            if response.status_code not in (200, 409):
                return response.status_code, self._check(response)
            return response.status_code, self._decode(response)

        def begin_transaction_session(self, *, sync_level: str | None = None) -> dict:
            payload: dict[str, object] = {}
            if sync_level is not None:
                payload["sync_level"] = sync_level
            return self.post("/transactions/begin", payload)

        def stage_transaction_session(
            self,
            transaction_id: str,
            *,
            read_set: list[dict[str, object]] | None = None,
            tables: dict[str, dict] | None = None,
            sync_level: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {}
            if read_set:
                payload["read_set"] = read_set
            else:
                payload["read_set"] = []
            if tables:
                payload["tables"] = tables
            if sync_level is not None:
                payload["sync_level"] = sync_level
            return self.post(f"/transactions/{transaction_id}/stage", payload)

        def stage_transaction_read(
            self,
            transaction_id: str,
            *,
            table_name: str,
            key: str,
            version: str | int,
        ) -> tuple[int, dict]:
            payload = {
                "table": table_name,
                "key": key,
                "version": str(version),
            }
            response = self._request(
                "POST", f"/transactions/{transaction_id}/read", payload
            )
            if response.status_code not in (200, 409):
                response.raise_for_status()
            return response.status_code, self._decode(response)

        def stage_transaction_write(
            self,
            transaction_id: str,
            *,
            table_name: str,
            key: str,
            document: dict[str, object],
        ) -> dict:
            payload = {
                "table": table_name,
                "key": key,
                "document": document,
            }
            return self.post(f"/transactions/{transaction_id}/write", payload)

        def stage_transaction_delete(
            self, transaction_id: str, *, table_name: str, key: str
        ) -> dict:
            payload = {
                "table": table_name,
                "key": key,
            }
            return self.post(f"/transactions/{transaction_id}/delete", payload)

        def create_transaction_savepoint(self, transaction_id: str) -> dict:
            return self.post(f"/transactions/{transaction_id}/savepoints", {})

        def rollback_transaction_savepoint(
            self, transaction_id: str, savepoint_id: int
        ) -> dict:
            return self.post(
                f"/transactions/{transaction_id}/savepoints/{savepoint_id}/rollback", {}
            )

        def commit_transaction_session(
            self,
            transaction_id: str,
            *,
            read_set: list[dict[str, object]] | None = None,
            tables: dict[str, dict] | None = None,
            sync_level: str | None = None,
        ) -> tuple[int, dict]:
            payload: dict[str, object] = {}
            if read_set is not None or tables is not None or sync_level is not None:
                payload["read_set"] = read_set or []
                payload["tables"] = tables or {}
                if sync_level is not None:
                    payload["sync_level"] = sync_level
            response = self._request(
                "POST", f"/transactions/{transaction_id}/commit", payload or None
            )
            if response.status_code not in (200, 409):
                self._check(response)
            return response.status_code, self._decode(response)

        def abort_transaction_session(self, transaction_id: str) -> dict:
            return self.post(f"/transactions/{transaction_id}/abort", {})

        def list_indexes(self, table_name: str) -> dict:
            return self.get(f"/tables/{table_name}/indexes")

        def get_index(self, table_name: str, index_name: str) -> dict:
            return self.get(f"/tables/{table_name}/indexes/{index_name}")

        def create_index(self, table_name: str, index_name: str, payload: dict) -> dict:
            created = create_index_with_retry(self, table_name, index_name, payload)
            deadline = time.monotonic() + 10.0
            while True:
                try:
                    current = self.get(f"/tables/{table_name}/indexes/{index_name}")
                    config = current.get("config", {})
                    if config.get("name") == index_name:
                        return created
                except requests.RequestException:
                    pass
                if time.monotonic() >= deadline:
                    return created
                time.sleep(0.1)

        def delete_index(self, table_name: str, index_name: str) -> dict:
            return self.delete(f"/tables/{table_name}/indexes/{index_name}")

    api = PublicApi(session, base, server)
    yield api
    report = getattr(request.node, "rep_call", None)
    test_failed = bool(report and report.failed)
    cleanup_errors = (
        _cleanup_created_tables(api, api._created_tables)
        if reusable_runtime is not None
        else []
    )
    session.close()
    if reusable_runtime is not None:
        reusable_runtime.test_failed = (
            reusable_runtime.test_failed or test_failed or bool(cleanup_errors)
        )
        if cleanup_errors:
            message = "failed to clean reusable Antfly test tables:\n" + "\n".join(
                cleanup_errors
            )
            if test_failed:
                print(message)
            else:
                raise AssertionError(message)
    elif server is not None:
        server.stop(test_failed=test_failed)


@pytest.fixture(scope="module")
def _reusable_backup_runtime():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists():
        pytest.skip(f"Public API binary not found: {binary}")
    if Path(binary).name == "antfly":
        server = StandaloneAntflyServer(binary, "127.0.0.1", find_free_port())
    else:
        server = PublicAntflyServer(binary, "127.0.0.1", find_free_port())
    default_api_root = ANTFLY_PUBLIC_API_ROOT if Path(binary).name == "antfly" else ""
    runtime = ReusableAntflyRuntime(server, default_api_root=default_api_root)
    yield runtime
    server.stop(test_failed=runtime.test_failed)


@pytest.fixture(scope="function")
def backup_api(request: pytest.FixtureRequest):
    # A parametrized budget needs its own process; it must not silently reuse
    # the module server's more generous default inference envelope.
    inference_host_budget_mb = getattr(request, "param", None)
    if inference_host_budget_mb is not None:
        assert (
            isinstance(inference_host_budget_mb, int) and inference_host_budget_mb > 0
        )
    reusable_runtime: ReusableAntflyRuntime | None = None
    if inference_host_budget_mb is None and _uses_reusable_antfly_process(request):
        reusable_runtime = request.getfixturevalue("_reusable_backup_runtime")
        server = reusable_runtime.server
        binary = server.binary
    else:
        binary = resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
        )
        if not Path(binary).exists():
            pytest.skip(f"Public API binary not found: {binary}")
        if Path(binary).name == "antfly":
            if inference_host_budget_mb is None:
                server = StandaloneAntflyServer(binary, "127.0.0.1", find_free_port())
            else:
                server = StandaloneAntflyServer(
                    binary,
                    "127.0.0.1",
                    find_free_port(),
                    inference_host_budget_mb=inference_host_budget_mb,
                )
        else:
            if inference_host_budget_mb is not None:
                pytest.skip("an inference budget requires the native standalone binary")
            server = PublicAntflyServer(binary, "127.0.0.1", find_free_port())

    base = antfly_public_api_url(server.url, binary=binary)

    if reusable_runtime is None and not wait_for_server(base, timeout=10):
        server.stop()
        pytest.skip(f"Public API at {base} is not reachable")

    session = requests.Session()
    session.headers["Content-Type"] = "application/json"
    session.headers["Connection"] = "close"

    class PublicApi:
        def __init__(
            self,
            session: requests.Session,
            base_url: str,
            server_ref: (
                PublicAntflyServer
                | StandaloneAntflyServer
                | StatefulAntflyServer
                | None
            ),
        ):
            self.s = session
            self.url = base_url.rstrip("/")
            self._server = server_ref
            self._request_lock = threading.Lock()
            self._created_tables: set[str] = set()

        def debug_logs(self) -> str:
            if self._server is None:
                return ""
            return self._server.debug_logs().strip()

        def _raise_request_error(self, err: requests.RequestException) -> None:
            raise_request_error_with_logs(err, self._server)

        def _check(self, response: requests.Response) -> Any:
            if response.status_code >= 400:
                body = response.text.strip()
                if body:
                    raise requests.HTTPError(
                        f"{response.status_code} {response.reason} for url: {response.url} body={body}",
                        response=response,
                    )
                response.raise_for_status()
            if not response.content:
                return {}
            return response.json()

        def get(self, path: str) -> Any:
            try:
                with self._request_lock:
                    return self._check(self.s.get(f"{self.url}{path}", timeout=30))
            except requests.RequestException as err:
                self._raise_request_error(err)

        def post(self, path: str, payload: dict) -> Any:
            try:
                with self._request_lock:
                    result = self._check(
                        self.s.post(f"{self.url}{path}", json=payload, timeout=30)
                    )
                if table_name := _created_table_from_path(path):
                    self._created_tables.add(table_name)
                return result
            except requests.RequestException as err:
                self._raise_request_error(err)

        def put(self, path: str, payload: dict) -> Any:
            try:
                with self._request_lock:
                    return self._check(
                        self.s.put(f"{self.url}{path}", json=payload, timeout=30)
                    )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def _request(
            self, method: str, path: str, payload: dict | None = None
        ) -> requests.Response:
            try:
                with self._request_lock:
                    return self.s.request(
                        method, f"{self.url}{path}", json=payload, timeout=30
                    )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def delete(self, path: str) -> Any:
            try:
                with self._request_lock:
                    return self._check(self.s.delete(f"{self.url}{path}", timeout=30))
            except requests.RequestException as err:
                self._raise_request_error(err)

        def create_table(
            self,
            table_name: str,
            *,
            num_shards: int = 1,
            description: str | None = None,
            indexes: dict[str, dict] | None = None,
            storage: dict[str, str] | None = None,
        ) -> dict:
            # Backup qualification still requires primary ownership until
            # snapshots preserve source-vector reference closure.
            payload: dict[str, object] = {
                "num_shards": num_shards,
                "storage": (
                    storage
                    if storage is not None
                    else {"dense_embeddings": "primary_lsm"}
                ),
            }
            if description is not None:
                payload["description"] = description
            if indexes is not None:
                payload["indexes"] = indexes
            deadline = time.monotonic() + 5.0
            while True:
                try:
                    with self._request_lock:
                        response = self.s.post(
                            f"{self.url}/tables/{table_name}", json=payload, timeout=30
                        )
                except requests.RequestException as err:
                    if time.monotonic() >= deadline:
                        self._raise_request_error(err)
                    time.sleep(0.1)
                    continue
                if response.status_code not in (404, 500):
                    return finish_create_table(self, table_name, response)
                if time.monotonic() >= deadline:
                    return self._check(response)
                time.sleep(0.1)

        def get_table(self, table_name: str) -> dict:
            return self.get(f"/tables/{table_name}")

        def delete_table(self, table_name: str) -> dict:
            return self.delete(f"/tables/{table_name}")

        def update_schema(self, table_name: str, schema: dict) -> dict:
            return self.put(f"/tables/{table_name}/schema", schema)

        def query_table(self, table_name: str, payload: dict) -> dict:
            return self.post(f"/tables/{table_name}/query", payload)

        def inference_embed(
            self, model: str, text: str, *, timeout_s: float = 120.0
        ) -> dict:
            base_url = self.url.removesuffix(ANTFLY_PUBLIC_API_ROOT)
            try:
                with self._request_lock:
                    response = self.s.post(
                        f"{base_url}{INFERENCE_PUBLIC_API_ROOT}/embed",
                        json={"model": model, "input": text},
                        timeout=timeout_s,
                    )
                return self._check(response)
            except requests.RequestException as err:
                self._raise_request_error(err)

        def batch_write(
            self,
            table_name: str,
            *,
            inserts: dict[str, dict] | None = None,
            deletes: list[str] | None = None,
            transforms: list[dict[str, object]] | None = None,
            sync_level: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {}
            if inserts:
                payload["inserts"] = inserts
            if deletes:
                payload["deletes"] = deletes
            if transforms:
                payload["transforms"] = transforms
            if sync_level is not None:
                payload["sync_level"] = sync_level
            return self.post(f"/tables/{table_name}/batch", payload)

        def lookup_key(self, table_name: str, key: str) -> dict:
            return self.get(lookup_key_path(table_name, key))

        def scan_keys(self, table_name: str, payload: dict) -> list[dict]:
            response = self._request("POST", f"/tables/{table_name}/documents", payload)
            if response.status_code >= 400:
                return self._check(response)
            if not response.content:
                return []
            return [
                json.loads(line) for line in response.text.splitlines() if line.strip()
            ]

        def list_indexes(self, table_name: str) -> dict:
            return self.get(f"/tables/{table_name}/indexes")

        def get_index(self, table_name: str, index_name: str) -> dict:
            return self.get(f"/tables/{table_name}/indexes/{index_name}")

        def create_index(self, table_name: str, index_name: str, payload: dict) -> dict:
            created = create_index_with_retry(self, table_name, index_name, payload)
            deadline = time.monotonic() + 10.0
            while True:
                try:
                    current = self.get(f"/tables/{table_name}/indexes/{index_name}")
                    config = current.get("config", {})
                    if config.get("name") == index_name:
                        return created
                except requests.RequestException:
                    pass
                if time.monotonic() >= deadline:
                    return created
                time.sleep(0.1)

        def wait_index_ready(
            self,
            table_name: str,
            index_name: str,
            *,
            timeout_s: float = 30.0,
            interval_s: float = 0.5,
            until: Literal["queryable", "complete"],
            require_query_fresh: bool = False,
        ) -> dict:
            deadline = time.monotonic() + timeout_s
            last_info: dict[str, Any] | None = None
            last_error: BaseException | None = None
            while True:
                try:
                    last_info = self.get(f"/tables/{table_name}/indexes/{index_name}")
                    ready = ready_index_status(
                        last_info,
                        until=until,
                        require_query_fresh=require_query_fresh,
                    )
                    if ready is not None:
                        return ready
                except requests.RequestException as exc:
                    last_error = exc
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        _index_ready_timeout_message(
                            table_name,
                            index_name,
                            until,
                            timeout_s,
                            last_info,
                            last_error,
                            self._server,
                        )
                    )
                time.sleep(interval_s)

        def delete_index(self, table_name: str, index_name: str) -> dict:
            return self.delete(f"/tables/{table_name}/indexes/{index_name}")

        def backup_table(
            self,
            table_name: str,
            *,
            backup_id: str,
            location: str,
            backup_format: str | None = None,
        ) -> dict:
            try:
                payload: dict[str, object] = {
                    "backup_id": backup_id,
                    "location": location,
                    "connection": E2E_BACKUP_CONNECTION,
                }
                if backup_format is not None:
                    payload["format"] = backup_format
                with self._request_lock:
                    response = self.s.post(
                        f"{self.url}/tables/{table_name}/backup",
                        json=payload,
                        timeout=120,
                    )
                return self._check(response)
            except requests.RequestException as err:
                self._raise_request_error(err)

        def restore_table(
            self, table_name: str, *, backup_id: str, location: str
        ) -> dict:
            try:
                with self._request_lock:
                    response = self.s.post(
                        f"{self.url}/tables/{table_name}/restore",
                        json={
                            "backup_id": backup_id,
                            "location": location,
                            "connection": E2E_BACKUP_CONNECTION,
                        },
                        timeout=120,
                    )
                accepted = self._check(response)
                return _wait_for_restore_job(
                    self.get, accepted, debug_logs=self.debug_logs
                )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def cluster_backup(
            self,
            *,
            backup_id: str,
            location: str,
            connection: str = E2E_BACKUP_CONNECTION,
            table_names: list[str] | None = None,
            backup_format: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {
                "backup_id": backup_id,
                "location": location,
                "connection": connection,
            }
            if table_names is not None:
                payload["table_names"] = table_names
            if backup_format is not None:
                payload["format"] = backup_format
            try:
                with self._request_lock:
                    return self._check(
                        self.s.post(f"{self.url}/backup", json=payload, timeout=120)
                    )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def cluster_restore(
            self,
            *,
            backup_id: str,
            location: str,
            connection: str = E2E_BACKUP_CONNECTION,
            table_names: list[str] | None = None,
            restore_mode: str | None = None,
        ) -> dict:
            payload: dict[str, object] = {
                "backup_id": backup_id,
                "location": location,
                "connection": connection,
            }
            if table_names is not None:
                payload["table_names"] = table_names
            if restore_mode is not None:
                payload["restore_mode"] = restore_mode
            try:
                with self._request_lock:
                    accepted = self._check(
                        self.s.post(f"{self.url}/restore", json=payload, timeout=120)
                    )
                return _wait_for_restore_job(
                    self.get, accepted, debug_logs=self.debug_logs
                )
            except requests.RequestException as err:
                self._raise_request_error(err)

        def list_backups(
            self, *, location: str, connection: str = E2E_BACKUP_CONNECTION
        ) -> dict:
            response = self.s.get(
                f"{self.url}/backups",
                params={"location": location, "connection": connection},
                timeout=30,
            )
            return self._check(response)

    api = PublicApi(session, base, server)
    yield api
    report = getattr(request.node, "rep_call", None)
    test_failed = bool(report and report.failed)
    cleanup_errors = (
        _cleanup_created_tables(api, api._created_tables)
        if reusable_runtime is not None
        else []
    )
    session.close()
    if reusable_runtime is not None:
        reusable_runtime.test_failed = (
            reusable_runtime.test_failed or test_failed or bool(cleanup_errors)
        )
        if cleanup_errors:
            message = "failed to clean reusable Antfly test tables:\n" + "\n".join(
                cleanup_errors
            )
            if test_failed:
                print(message)
            else:
                raise AssertionError(message)
    else:
        server.stop(test_failed=test_failed)


@pytest.fixture(
    scope="function", params=["stateful", "serverless"], ids=["stateful", "serverless"]
)
def table_api(request):
    backend = request.param
    raw = request.getfixturevalue(f"{backend}_api")

    class TableApi:
        def __init__(self, backend_name: str, raw_api):
            self.backend = backend_name
            self.raw = raw_api

        def create_table(self, table_name: str) -> dict:
            if self.backend == "stateful":
                return self.raw.create_table(table_name, num_shards=1)
            created = self.raw.ensure_table(table_name, created_at_ns=100)
            indexes = self.raw.list_indexes(table_name)
            created["indexes"] = {
                entry["config"]["name"]: entry["config"]
                for entry in indexes
                if "config" in entry and "name" in entry["config"]
            }
            return created

        def batch_write(
            self,
            table_name: str,
            *,
            inserts: dict[str, dict] | None = None,
            deletes: list[str] | None = None,
            transforms: list[dict[str, object]] | None = None,
            sync_level: str | None = None,
        ) -> dict:
            if self.backend == "stateful":
                return self.raw.batch_write(
                    table_name,
                    inserts=inserts,
                    deletes=deletes,
                    transforms=transforms,
                    sync_level=sync_level,
                )
            return self.raw.batch_table(
                table_name,
                inserts=inserts,
                deletes=deletes,
                transforms=transforms,
                sync_level=sync_level,
            )

        def publish_table(
            self, table_name: str, *, timeout_s: float = 30.0, interval_s: float = 0.5
        ) -> dict | None:
            if self.backend == "stateful":
                return None
            deadline = time.monotonic() + timeout_s
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    self.raw.build_table(
                        table_name, timeout_s=remaining, interval_s=interval_s
                    )
                except requests.HTTPError as exc:
                    if publication_retry_delay(exc.response, interval_s) is None:
                        raise
                    # The inner retry loop has exhausted this same deadline
                    # (or Retry-After exceeds it). Do not restart its budget.
                    return None
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                status = self.raw.table_build_status(
                    table_name, timeout_s=min(10.0, remaining)
                )
                ready = ready_serverless_build_status(status)
                if ready is not None:
                    return ready
                if time.monotonic() >= deadline:
                    return None
                time.sleep(max(0.0, min(interval_s, deadline - time.monotonic())))
            return None

        def query_table(self, table_name: str, payload: dict) -> dict:
            if self.backend == "serverless":
                try:
                    return self.raw.query_table(table_name, payload)
                except requests.ConnectionError as exc:
                    logs = ""
                    server = getattr(self.raw, "_server", None)
                    if server is not None:
                        logs = server.debug_logs().strip()
                    message = str(exc)
                    if logs:
                        message += f"\n[logs]\n{logs}"
                    raise requests.ConnectionError(
                        message, request=getattr(exc, "request", None)
                    ) from exc
            return self.raw.query_table(table_name, payload)

        def list_indexes(self, table_name: str) -> dict:
            return self.raw.list_indexes(table_name)

        def get_index(self, table_name: str, index_name: str) -> dict:
            return self.raw.get_index(table_name, index_name)

        def create_index(self, table_name: str, index_name: str, payload: dict) -> dict:
            return self.raw.create_index(table_name, index_name, payload)

        def wait_index_ready(
            self,
            table_name: str,
            index_name: str,
            *,
            timeout_s: float = 30.0,
            interval_s: float = 0.5,
            until: Literal["queryable", "complete"],
            require_query_fresh: bool = False,
        ) -> dict:
            deadline = time.monotonic() + timeout_s
            last_info: dict[str, Any] | None = None
            last_error: BaseException | None = None
            while True:
                try:
                    last_info = self.get_index(table_name, index_name)
                    ready = ready_index_status(
                        last_info,
                        until=until,
                        require_query_fresh=require_query_fresh,
                    )
                    if ready is not None:
                        return ready
                except requests.RequestException as exc:
                    last_error = exc
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        _index_ready_timeout_message(
                            table_name,
                            index_name,
                            until,
                            timeout_s,
                            last_info,
                            last_error,
                            getattr(self.raw, "_server", None),
                        )
                    )
                time.sleep(interval_s)

        def delete_index(self, table_name: str, index_name: str) -> dict:
            return self.raw.delete_index(table_name, index_name)

        def post(self, path: str, payload: dict) -> dict:
            return self.raw.post(path, payload)

    return TableApi(backend, raw)
