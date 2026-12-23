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

import json
import os
import subprocess
import threading
import time
from collections.abc import Callable
from socketserver import BaseServer
from typing import TypeVar

import requests

HTTP_SERVER_POLL_INTERVAL_S = 0.02
T = TypeVar("T")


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
