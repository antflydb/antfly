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

"""Shared helpers for antfly-zig E2E tests."""

from __future__ import annotations

import errno
import json
import os
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable
from pathlib import Path
from socketserver import BaseServer
from typing import TypeVar

import requests

HTTP_SERVER_POLL_INTERVAL_S = 0.02
T = TypeVar("T")


def local_address_unavailable(error):
    # requests wraps the socket error inside urllib3 exceptions. Follow
    # the causal chain. A reset, a refused connection or an HTTP response
    # is not evidence that the local socket could not bind.
    seen = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if isinstance(error, requests.RequestException) and error.response is not None:
            return False
        if isinstance(error, OSError) and error.errno is not None:
            return error.errno == errno.EADDRNOTAVAIL
        error = error.__cause__ or error.__context__
    return False


def independent_batch(api, name, docs, barrier=None):
    """Return the write interval without holding PublicApi's session lock."""
    with requests.Session() as writer:
        writer.headers.update(api.s.headers)
        writer.auth = api.s.auth
        writer.cookies.update(api.s.cookies)
        batch = writer.prepare_request(
            requests.Request(
                "POST",
                f"{api.url}/tables/{name}/batch",
                json={"inserts": docs, "sync_level": "full_index"},
            )
        )
        if barrier is not None:
            barrier.wait(timeout=30)
        started = time.monotonic_ns()
        response = writer.send(batch, timeout=60)
        finished = time.monotonic_ns()
        response.raise_for_status()
        result = response.json()
        assert result["status"] in ("committed", "committed_pending"), result
        assert result["inserted"] == len(docs) and not result.get("failure"), result
        return started, finished


def read_during_write(pool, write, epoch, read):
    """Release both clients together and measure actual request overlap."""
    barrier = threading.Barrier(2)
    update = pool.submit(write, epoch, barrier)
    barrier.wait(timeout=30)
    start = time.monotonic_ns()
    result = read()
    end = time.monotonic_ns()
    sent, received = update.result(timeout=65)
    return result, start < received and sent < end


def write_private_fixture(path: Path, value: dict | str) -> None:
    """Publish a complete owner-only file, including when replacing a public inode."""
    pending = tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=path.parent,
        prefix=f".{path.name}.",
        delete=False,
    )
    staging = Path(pending.name)
    try:
        with pending:
            if isinstance(value, str):
                pending.write(value)
            else:
                json.dump(value, pending)
        staging.replace(path)
    except BaseException:
        staging.unlink(missing_ok=True)
        raise


class PhaseTimings:
    """Report sequential scenario milestones without changing wait deadlines."""

    def __init__(self, scenario: str):
        self.scenario = scenario
        self.started = self.previous = time.monotonic()
        self.enabled = os.environ.get("ANTFLY_E2E_PHASE_TIMINGS") == "1"

    def mark(self, phase: str):
        now = time.monotonic()
        if self.enabled:
            print(
                "E2E phase "
                + json.dumps(
                    {
                        "scenario": self.scenario,
                        "phase": phase,
                        "seconds": round(now - self.previous, 6),
                        "elapsed_seconds": round(now - self.started, 6),
                    }
                ),
                flush=True,
            )
        self.previous = now

    def observe(self, phase: str, **fields):
        """Record state changes without moving the sequential phase clock."""
        if self.enabled:
            print(
                "E2E observation "
                + json.dumps(
                    {
                        "scenario": self.scenario,
                        "phase": phase,
                        "elapsed_seconds": round(time.monotonic() - self.started, 6),
                        **fields,
                    }
                ),
                flush=True,
            )


def start_http_server(server: BaseServer) -> threading.Thread:
    """Start a test HTTP server without Python's 500ms shutdown latency."""
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": HTTP_SERVER_POLL_INTERVAL_S},
        daemon=True,
    )
    thread.start()
    return thread


def json_doc(**fields: object) -> dict[str, object]:
    """Construct a public JSON document without an intermediate encoding."""
    return fields


def upsert(doc_id: str, document: dict[str, object]) -> dict[str, object]:
    """Construct the canonical structural table-upsert mutation."""
    return {"kind": "upsert", "doc_id": doc_id, "document": document}


def assert_single_top_hit(payload: dict, doc_id: str) -> None:
    hits = payload["hits"]
    assert len(hits) >= 1
    assert hits[0]["doc_id"] == doc_id


def assert_created_index(created: dict, name: str, index_type: str) -> None:
    assert created["name"] == name
    assert created["type"] == index_type


def create_index_payload(payload: dict, index_name: str) -> dict:
    """Return the path-owned create payload without mutating the caller's value."""
    body = payload.copy()
    repeated_name = body.pop("name", index_name)
    assert repeated_name == index_name, "index payload name must match the path name"
    return body


def table_create_not_applied(response: requests.Response) -> bool:
    """A 503 alone cannot distinguish a refused CREATE from a lost reply."""
    if response.status_code != 503:
        return False
    outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
    if outcome in (None, "not-proposed-v1"):
        return (
            response.headers.get("X-Antfly-Metadata-Mutation-Not-Admitted", "")
            .strip()
            .lower()
            == "true"
        )
    if outcome != "not-applied-v1":
        return False
    try:
        detail = response.json()
    except ValueError:
        return False
    return (
        isinstance(detail, dict)
        and detail.get("error") == "metadata_mutation_not_applied"
        and detail.get("retryable") is True
    )


def create_index_with_retry(api, table_name: str, index_name: str, payload: dict):
    """Retry only the server's explicitly uncommitted table-definition CAS."""
    body = create_index_payload(payload, index_name)
    return retry_index_creation(
        lambda _: api.post(f"/tables/{table_name}/indexes/{index_name}", body)
    )


def retry_index_creation(submit: Callable[[float], T], *, timeout_s: float = 10.0) -> T:
    """Retry a proven CAS miss or a superseded proposal within one deadline."""
    deadline = time.monotonic() + timeout_s
    delay = 0.05
    remaining = timeout_s
    while True:
        try:
            return submit(remaining)
        except requests.HTTPError as error:
            response = error.response
            if response is None or response.status_code not in (409, 503):
                raise
            outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
            try:
                detail = response.json()
            except ValueError:
                raise error
            if not isinstance(detail, dict) or detail.get("retryable") is not True:
                raise
            proof = response.status_code, outcome, detail.get("error")
            if proof == (409, None, "table_mutation_conflict"):
                pause = delay
                delay = min(delay * 2, 0.25)
            elif proof == (503, "not-applied-v1", "metadata_mutation_not_applied"):
                # The server advertises Retry-After: 1 for superseded writes.
                pause = 1.0
            else:
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(pause, remaining))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise


def query_hits_total_value(hits: dict) -> int:
    total = hits["total"]
    assert isinstance(total, dict), (
        f"expected structured hits.total, got {type(total).__name__}"
    )
    assert total.get("relation") in {"exact", "gte"}
    return int(total["value"])


def wait_until(
    fn: Callable[[], T | None],
    *,
    timeout_s: float,
    interval_s: float = 1.0,
    ready_when: Callable[[T | None], bool] | None = None,
    retry_not_found: bool = False,
) -> T | None:
    """Poll until the result is ready, with an explicit predicate when needed.

    The default retains the historical truthiness contract. Callers whose
    domain includes valid falsey values (node index 0, empty collections, zero
    counters) must supply ``ready_when`` instead of encoding readiness into the
    value. ``retry_not_found`` is for resources published asynchronously after
    a successful create request.
    """
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        retry_delay_s = interval_s
        try:
            result = fn()
        except requests.HTTPError as err:
            response = err.response
            retryable = bool(
                retry_not_found and response is not None and response.status_code == 404
            )
            if response is not None and response.status_code == 503:
                try:
                    payload = response.json()
                except ValueError:
                    payload = None
                retryable = (
                    isinstance(payload, dict) and payload.get("retryable") is True
                )
                # Preserve compatibility with older servers that returned the
                # original transient identity response as plain text.
                retryable = retryable or "doc identity unavailable" in response.text
                if retryable:
                    try:
                        retry_delay_s = max(
                            interval_s,
                            float(response.headers.get("Retry-After", interval_s)),
                        )
                    except ValueError:
                        retry_delay_s = interval_s
            if retryable:
                result = None
            else:
                raise
        if ready_when(result) if ready_when is not None else bool(result):
            return result
        remaining_s = deadline - time.monotonic()
        if remaining_s > 0:
            time.sleep(min(retry_delay_s, remaining_s))
    return None


def run_readonly_psql_with_retry(command, *, input, timeout=45, **kwargs):
    """Replay read-only scripts only for explicit, uncommitted capacity rejection.

    Callers must supply SELECT-only scripts: partial output from failed attempts
    is discarded, and no mutation or uncertain commit is ever retried here.
    """
    deadline = time.monotonic() + timeout
    delay = 0.05
    while True:
        result = subprocess.run(
            command,
            check=False,
            input=input,
            timeout=max(0.001, deadline - time.monotonic()),
            capture_output=True,
            text=True,
            **kwargs,
        )
        if (
            result.returncode == 0
            or "53300" not in result.stderr
            or '"retryable":true' not in result.stderr.replace(" ", "")
            or time.monotonic() + delay >= deadline
        ):
            return result
        time.sleep(delay)
        delay = min(delay * 2, 0.5)


def wait_for_schema_validation(client, path, token, logs, *, failure=False):
    deadline = time.monotonic() + 45
    last_response = None
    last_progress = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(
                (
                    "Schema publication polling timed out",
                    token,
                    last_response,
                    last_progress,
                    logs(),
                )
            )
        # Re-read only the original receipt. Never repeat the ALTER on timeout.
        try:
            observed = client.get(
                path + "/schema/publication",
                headers={"X-Antfly-Schema-Validation-Token": token},
                timeout=min(10, remaining),
            )
        except (requests.ConnectionError, requests.Timeout):
            # Retain the most recent receipt and voter diagnostics when the
            # final read consumes the deadline.
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
            continue
        last_response = observed.status_code
        if observed.status_code in (503, 504) and time.monotonic() < deadline:
            time.sleep(0.1)
            continue
        assert observed.status_code == 200, (
            observed.status_code,
            observed.text,
            logs(),
        )
        progress = observed.json()
        last_progress = progress
        assert progress["schema_validation_token"] == token
        if progress["state"] == "succeeded":
            assert not failure, progress
            assert (
                0
                < progress["owner_count"]
                == progress["ready"]
                == progress["installed"]
                == progress["released"]
            ), progress
            return progress
        if progress["state"] == "failed":
            assert failure and progress["failure"] == "not_null_violation", progress
            return progress
        assert progress["state"] in ("pending", "admission_unknown"), progress
        time.sleep(0.05)


def wait_for_ddl_restore(cluster, session, statement, receipt):
    """Wait on the accepted job identity without resubmitting the statement."""
    job_id = receipt["restore_job_id"]

    last_job = None

    def published():
        nonlocal last_job
        for origin in cluster.metadata_public_urls:
            try:
                response = session.get(f"{origin}/restore/jobs/{job_id}", timeout=5)
            except (requests.ConnectionError, requests.Timeout):
                continue
            if response.status_code in (404, 503, 504):
                continue
            response.raise_for_status()
            job = response.json()
            last_job = job
            assert job["idempotency_key"] == receipt["idempotency_key"], job
            assert job["phase"] not in ("failed", "cancelled"), (
                f"{json.dumps({'receipt': receipt, 'job': job})}\n"
                f"{cluster.debug_logs()}"
            )
            if job["phase"] == "succeeded":
                return job
        return None

    assert wait_until(published, timeout_s=45), (
        f"{statement}: {json.dumps({'receipt': receipt, 'job': last_job})}\n"
        f"{cluster.debug_logs()}"
    )


def precommit_batch_retry_delay(response) -> float | None:
    """Return the server's backoff only for a definite batch refusal or abort."""
    if response.status_code not in (409, 503):
        return None
    try:
        payload = response.json()
    except ValueError:
        return None
    if not isinstance(payload, dict) or payload.get("retryable") is not True:
        return None
    code = payload.get("code")
    if response.status_code == 409:
        if code != "integrity_topology_busy":
            return None
    elif code not in (
        "transaction_precommit_read_unavailable",
        "transaction_precommit_aborted",
        "constraint_activation_pending",
    ):
        return None
    if any(
        payload.get(field) is not None
        for field in (
            "transaction_id",
            "mutation_outcome",
            "admission_outcome",
            "catalog_receipt",
            "ddl_receipt",
        )
    ):
        return None
    status = payload.get("status")
    if status is not None and not (
        code == "transaction_precommit_aborted" and status == "aborted"
    ):
        return None
    delay_ms = payload.get("retry_after_ms", 1000)
    if type(delay_ms) is not int or not 0 <= delay_ms <= 2**32 - 1:
        return None
    return max(0.1, delay_ms / 1000)


def post_dag_batch(session, url, batch, *, timeout_s=30, request_s=30):
    """Wait through recovery only on explicit, safe precommit responses."""
    deadline = time.monotonic() + timeout_s
    remaining = timeout_s
    while True:
        response = session.post(url, json=batch, timeout=min(request_s, remaining))
        delay = precommit_batch_retry_delay(response)
        if delay is None:
            if response.status_code != 503:
                return response
            try:
                outcome = response.json()
            except ValueError:
                return response
            code = "graph_constraint_not_ready"
            if (
                not isinstance(outcome, dict)
                or outcome.get("code") != code
                or outcome.get("retryable") is not True
            ):
                return response
            # The table endpoint returns a compact refusal. The multi-table
            # endpoint can certify an abort before issuing a transaction ID.
            # An identified transaction must reconcile its original outcome.
            if len(outcome) != 2 and not (
                outcome.keys() == {"status", "error", "code", "message", "retryable"}
                and outcome["status"] == "aborted"
                and outcome["error"] == code
                and isinstance(outcome["message"], str)
            ):
                return response
            delay = 1.0
        if time.monotonic() + delay >= deadline:
            return response
        time.sleep(delay)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return response


def _idle_without_sql_result(diagnostic):
    return (
        diagnostic.get("retryable") is True
        and diagnostic.get("transaction_status") == "idle"
        and "rows" not in diagnostic
        and "rows_affected" not in diagnostic
        and diagnostic.get("mutation_outcome") is None
        and diagnostic.get("admission_outcome") is None
        and diagnostic.get("status") is None
        and diagnostic.get("catalog_receipt") is None
        and diagnostic.get("ddl_receipt") is None
        and diagnostic.get("transaction_id") is None
    )


def ddl_publication_pending(diagnostic):
    return (
        _idle_without_sql_result(diagnostic)
        and diagnostic.get("code") == "53300"
        and diagnostic.get("message")
        == "The relation catalog publication is not ready to authorize this DDL. "
        "No schema change was admitted. Wait for catalog publication, "
        "then retry the complete DDL."
    )


def ddl_topology_pending(diagnostic):
    return (
        _idle_without_sql_result(diagnostic)
        and diagnostic.get("code") == "53300"
        and diagnostic.get("message")
        == "The metadata cluster is not yet ready for coordinated catalog publication. "
        "No schema change was admitted. Upgrade all metadata voters and learners, "
        "then retry the complete DDL."
    )


def ddl_statement_not_applied(diagnostic):
    """A lock error alone cannot prove that a DDL statement did not take effect."""
    message = (
        "The database was busy with competing work; the statement was not applied."
    )
    return (
        _idle_without_sql_result(diagnostic)
        and diagnostic.get("code") == "55P03"
        and diagnostic.get("message")
        in (message, message + " Retry the complete statement after a bounded delay.")
    )


def retryable_precommit_read(diagnostic):
    """Match the idle SQL precommit diagnostic without a transaction or DDL receipt."""
    message = "A consistent SQL statement read is temporarily unavailable."
    return (
        _idle_without_sql_result(diagnostic)
        and diagnostic.get("code") == "53300"
        and diagnostic.get("message")
        in (message, message + " Retry the complete statement after a bounded delay.")
    )


def retryable_catalog_rebind(diagnostic):
    """Only a refused statement without an outcome can bind a fresh catalog."""
    message = (
        "The table or policy definition changed before the statement could complete."
    )
    return (
        isinstance(diagnostic, dict)
        and _idle_without_sql_result(diagnostic)
        and diagnostic.get("code") == "40001"
        and diagnostic.get("message")
        in (
            message,
            message
            + " Prepare the statement again against the current schema and policies.",
        )
    )


def retryable_snapshot_restart(diagnostic):
    """Only a complete idle read may restart after losing its retained snapshot."""
    return (
        diagnostic.get("code") == "40001"
        and diagnostic.get("retryable") is True
        and diagnostic.get("transaction_status") == "idle"
        and diagnostic.get("transaction_id") is None
        and diagnostic.get("message", "").startswith(
            "The retained read snapshot is no longer available."
        )
    )


def assert_unknown_ddl(response):
    """Check a pending DDL receipt without storing its recovery token in reports."""
    assert response.status_code == 409, response.status_code
    result = response.json()
    receipt = result.get("catalog_receipt") or {}
    assert result.get("command_tag") == "DDL PENDING"
    assert result.get("transaction_status") == "idle"
    assert receipt.get("state") == "unknown"
    assert receipt["diagnostic"]["code"] == "40003"
    assert receipt["diagnostic"]["retryable"] is False
    token = receipt.get("recovery_token")
    assert isinstance(token, str) and token
    record = getattr(response, "_record_gateway_outcome", None)
    if record is not None:
        record("ddl_outcome_unknown")
    return result


def execute_distributed_sql(
    cluster,
    session,
    origin,
    statement,
    *,
    restart_read_snapshot=False,
    retry_precommit_read=False,
    reprepare_sequence=False,
    allow_unknown_catalog=False,
    diagnostic_label=None,
    allowed_error_code=None,
    timeout_s=30,
):
    """Retry read restarts, refused DDL and opt-in precommit read failures."""
    label = diagnostic_label or statement

    attempts = 0
    last_refusal = None

    def submit_once():
        nonlocal attempts, last_refusal
        attempts += 1
        response = session.post(
            origin + "/sql", json={"statement": statement}, timeout=20
        )
        if allow_unknown_catalog and response.status_code == 409:
            # Return a token for read-only reconciliation. Never let an
            # ambiguous mutation fall through to a resubmission branch.
            return assert_unknown_ddl(response)
        if reprepare_sequence and response.status_code == 409:
            # Only setup DDL opts in. The lost-reply mutation and receipt
            # lookup must remain single operations with their original nonce.
            assert statement.startswith("CREATE SEQUENCE ")
            diagnostic = response.json()
            if retryable_catalog_rebind(diagnostic):
                last_refusal = (409, diagnostic["code"], diagnostic["message"])
                return None
        if restart_read_snapshot and response.status_code == 409:
            # These recovery reads are whole autocommit statements without
            # effects. Follow the API's explicit snapshot restart result.
            assert statement.startswith("SELECT ")
            diagnostic = response.json()
            last_refusal = (
                response.status_code,
                diagnostic.get("code"),
                diagnostic.get("message"),
            )
            if retryable_snapshot_restart(diagnostic):
                return None
        if response.status_code == 503:
            diagnostic = response.json()
            message = diagnostic.get("message", "")
            last_refusal = (response.status_code, diagnostic.get("code"), message)
            if retry_precommit_read and retryable_precommit_read(diagnostic):
                return None
            unavailable_read = statement.startswith("SELECT ") and message.startswith(
                "A consistent SQL statement read is temporarily unavailable."
            )
            if ddl_publication_pending(diagnostic) or (
                diagnostic.get("code") == "53300"
                and diagnostic.get("retryable") is True
                and unavailable_read
            ):
                return None
        if allowed_error_code is not None and not response.ok:
            diagnostic = response.json()
            if diagnostic.get("code") == allowed_error_code:
                return diagnostic
        assert response.ok, (
            f"{label}: {response.status_code} {response.text}\n{cluster.debug_logs()}"
        )
        return response.json()

    result = wait_until(submit_once, timeout_s=timeout_s)
    assert result, (
        label,
        {"attempts": attempts, "last_refusal": last_refusal},
        cluster.debug_logs(),
    )
    return result


def read_committed_document(api, path, expected_status=200):
    # A cold process can serve catalog requests before its shard has a
    # quorum read proof. An expired read returned no observation. Never
    # retry an incorrect value or a missing row.
    def read():
        response = api._request("GET", path + "?consistency=read_index")
        if response.status_code == 503 or (
            response.status_code == 504
            and response.text.strip() == "request deadline exceeded"
        ):
            return None
        assert response.status_code == expected_status, (
            f"{path}: HTTP {response.status_code} {response.text}"
        )
        return response

    response = wait_until(
        read, timeout_s=40, ready_when=lambda result: result is not None
    )
    assert response is not None, f"quorum read unavailable for {path}"
    return response.json() if expected_status == 200 else None
