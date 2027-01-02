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

"""Metadata scaling and node-shutdown API tests."""

from __future__ import annotations

import json
import os
import secrets
import signal
import subprocess
import tempfile
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    REPO_ROOT,
    _read_log_tail,
    antfly_public_api_url,
    annotate_metadata_table_names,
    internal_service_headers,
    lookup_key_path,
    maybe_preserve_tempdir,
    resolve_binary_path,
    wait_for_server,
)
from helpers import wait_until
from native_debug import debuggable_command, native_stack_dumps
from port_reservations import LoopbackPortReservations
from process_lifecycle import metadata_quorum_leader_id, quepaxa_metadata_worker

MULTI_SHARD_WRITE_ROUTE_TIMEOUT_S = 120.0
DATA_NODE_REGISTRATION_TIMEOUT_S = 180.0
DATA_NODE_BIND_ATTEMPTS = 3
ADDRESS_IN_USE_LOG_MARKER = "listen address is already in use"
AMBIGUOUS_METADATA_CLIENT_STATUSES = frozenset({408})
METADATA_MUTATION_NOT_ADMITTED_HEADER = "X-Antfly-Metadata-Mutation-Not-Admitted"
METADATA_MUTATION_NOT_ADMITTED_VALUE = "true"
METADATA_MUTATION_NOT_ADMITTED_RETRY_TIMEOUT_S = 10.0
METADATA_MUTATION_NOT_ADMITTED_RETRY_INTERVAL_S = 0.1


class MetadataMutationRejected(AssertionError):
    """The metadata service definitively rejected a side-effecting request."""


class MetadataMutationNotAdmitted(requests.HTTPError):
    """The contacted replica explicitly rejected a mutation before admission."""


def _raise_for_metadata_mutation(
    response: requests.Response, *, operation: str
) -> None:
    status = response.status_code
    if (
        status == 503
        and response.headers.get(METADATA_MUTATION_NOT_ADMITTED_HEADER, "")
        .strip()
        .lower()
        == METADATA_MUTATION_NOT_ADMITTED_VALUE
    ):
        raise MetadataMutationNotAdmitted(
            f"{operation} was rejected before admission",
            response=response,
        )
    if 400 <= status < 500 and status not in AMBIGUOUS_METADATA_CLIENT_STATUSES:
        detail = response.text.strip()[:512]
        suffix = f": {detail}" if detail else ""
        raise MetadataMutationRejected(
            f"{operation} rejected with HTTP {status}{suffix}"
        )
    response.raise_for_status()


def _metadata_mutation_once(
    metadata_urls: list[str],
    method: str,
    path: str,
    *,
    operation: str,
    json_body: dict[str, Any] | None = None,
) -> None:
    """Submit at most once, routing only across explicit pre-admission rejections."""
    if not metadata_urls:
        raise AssertionError("cluster has no metadata URLs")
    last_not_admitted: MetadataMutationNotAdmitted | None = None
    for url in metadata_urls:
        response = requests.request(
            method,
            f"{url}{path}",
            headers=internal_service_headers(),
            json=json_body,
            timeout=5,
        )
        try:
            _raise_for_metadata_mutation(response, operation=operation)
        except MetadataMutationNotAdmitted as exc:
            # The header is emitted only when this replica rejected before
            # proposing. No transport error or generic 5xx is safe to reroute.
            last_not_admitted = exc
            continue
        return
    assert last_not_admitted is not None
    raise last_not_admitted


def _retry_metadata_mutation_until_admitted(
    submit: Callable[[], None],
    *,
    timeout_s: float = METADATA_MUTATION_NOT_ADMITTED_RETRY_TIMEOUT_S,
    retry_interval_s: float = METADATA_MUTATION_NOT_ADMITTED_RETRY_INTERVAL_S,
) -> None:
    """Retry only requests that every contacted replica proved it did not admit."""
    deadline = time.monotonic() + timeout_s
    last_not_admitted: MetadataMutationNotAdmitted | None = None
    while True:
        if last_not_admitted is not None and time.monotonic() >= deadline:
            raise last_not_admitted
        try:
            submit()
            return
        except MetadataMutationNotAdmitted as exc:
            last_not_admitted = exc
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise
            time.sleep(min(retry_interval_s, remaining))


def _submit_metadata_mutation_if_unobserved(
    *,
    observe: Callable[[], dict[str, Any] | None],
    submit: Callable[[], None],
    not_admitted_retry_timeout_s: float = METADATA_MUTATION_NOT_ADMITTED_RETRY_TIMEOUT_S,
    not_admitted_retry_interval_s: float = METADATA_MUTATION_NOT_ADMITTED_RETRY_INTERVAL_S,
) -> tuple[dict[str, Any] | None, str | None]:
    not_admitted_deadline: float | None = None
    last_not_admitted: MetadataMutationNotAdmitted | None = None
    while True:
        if (
            last_not_admitted is not None
            and not_admitted_deadline is not None
            and time.monotonic() >= not_admitted_deadline
        ):
            raise last_not_admitted
        observed = observe()
        if observed is not None:
            return observed, None

        try:
            submit()
        except MetadataMutationRejected:
            # A different actor may have established the desired state between
            # our preflight read and this definitive rejection. Re-read once,
            # but never hide a rejection while the state is absent.
            observed = observe()
            if observed is not None:
                return observed, None
            raise
        except MetadataMutationNotAdmitted as exc:
            # No replica admitted the request, so another observe/submit round
            # is safe. Bound the election wait so a broken cluster fails with
            # the precise non-admission error instead of polling phantom state.
            now = time.monotonic()
            if not_admitted_deadline is None:
                not_admitted_deadline = now + not_admitted_retry_timeout_s
            last_not_admitted = exc
            remaining = not_admitted_deadline - now
            if remaining <= 0.0:
                raise
            time.sleep(min(not_admitted_retry_interval_s, remaining))
            continue
        except requests.RequestException as exc:
            # The request may have committed before its response was lost.
            # Preserve the transport error and switch to read-only convergence.
            return None, repr(exc)
        return None, None


def test_metadata_mutation_response_distinguishes_rejection_from_ambiguity():
    for status in (409, 425, 429):
        rejected = requests.Response()
        rejected.status_code = status
        rejected._content = b"mutation rejected before admission"
        with pytest.raises(MetadataMutationRejected, match=f"HTTP {status}"):
            _raise_for_metadata_mutation(rejected, operation="finalize node shutdown")

    for status in (408, 503):
        ambiguous = requests.Response()
        ambiguous.status_code = status
        with pytest.raises(requests.HTTPError):
            _raise_for_metadata_mutation(ambiguous, operation="trigger reallocation")

    follower = requests.Response()
    follower.status_code = 503
    follower.headers[METADATA_MUTATION_NOT_ADMITTED_HEADER] = (
        METADATA_MUTATION_NOT_ADMITTED_VALUE
    )
    with pytest.raises(MetadataMutationNotAdmitted, match="before admission"):
        _raise_for_metadata_mutation(follower, operation="trigger reallocation")


def test_metadata_mutation_routes_only_explicit_non_admission_proof(
    monkeypatch: pytest.MonkeyPatch,
):
    attempted: list[str] = []

    def explicit_rejection_then_admission(
        method: str, url: str, **kwargs: Any
    ) -> requests.Response:
        del method, kwargs
        attempted.append(url)
        response = requests.Response()
        if len(attempted) == 1:
            response.status_code = 503
            response.headers[METADATA_MUTATION_NOT_ADMITTED_HEADER] = (
                METADATA_MUTATION_NOT_ADMITTED_VALUE
            )
        else:
            response.status_code = 202
        return response

    monkeypatch.setattr(requests, "request", explicit_rejection_then_admission)
    _metadata_mutation_once(
        ["http://follower", "http://leader"],
        "POST",
        "/internal/v1/reallocate",
        operation="trigger reallocation",
    )
    assert attempted == [
        "http://follower/internal/v1/reallocate",
        "http://leader/internal/v1/reallocate",
    ]

    attempted.clear()

    def ambiguous_failure(method: str, url: str, **kwargs: Any) -> requests.Response:
        del method, kwargs
        attempted.append(url)
        response = requests.Response()
        response.status_code = 503
        # This is only an authority-routing hint; several ambiguous failures
        # carry it, so it must not authorize a second mutation attempt.
        response.headers["X-Antfly-Metadata-Not-Leader"] = "true"
        return response

    monkeypatch.setattr(requests, "request", ambiguous_failure)
    with pytest.raises(requests.HTTPError):
        _metadata_mutation_once(
            ["http://unknown", "http://must-not-be-contacted"],
            "POST",
            "/internal/v1/reallocate",
            operation="trigger reallocation",
        )
    assert attempted == ["http://unknown/internal/v1/reallocate"]


def test_metadata_mutation_submission_is_state_driven_and_at_most_once():
    state: dict[str, Any] | None = {"ready": True}
    submissions = 0

    def observe() -> dict[str, Any] | None:
        return state

    def submit() -> None:
        nonlocal submissions
        submissions += 1

    observed, error = _submit_metadata_mutation_if_unobserved(
        observe=observe, submit=submit
    )
    assert observed == {"ready": True}
    assert error is None
    assert submissions == 0

    state = None
    observed, error = _submit_metadata_mutation_if_unobserved(
        observe=observe, submit=submit
    )
    assert observed is None
    assert error is None
    assert submissions == 1

    def reject_after_concurrent_completion() -> None:
        nonlocal state, submissions
        submissions += 1
        state = {"ready": True}
        raise MetadataMutationRejected("concurrent completion")

    observed, error = _submit_metadata_mutation_if_unobserved(
        observe=observe,
        submit=reject_after_concurrent_completion,
    )
    assert observed == {"ready": True}
    assert error is None
    assert submissions == 2

    state = None

    def reject_without_completion() -> None:
        nonlocal submissions
        submissions += 1
        raise MetadataMutationRejected("still rejected")

    with pytest.raises(MetadataMutationRejected, match="still rejected"):
        _submit_metadata_mutation_if_unobserved(
            observe=observe,
            submit=reject_without_completion,
        )
    assert submissions == 3

    non_admission_attempts = 0

    def election_then_admit() -> None:
        nonlocal non_admission_attempts, submissions
        non_admission_attempts += 1
        submissions += 1
        if non_admission_attempts == 1:
            raise MetadataMutationNotAdmitted("election in progress")

    observed, error = _submit_metadata_mutation_if_unobserved(
        observe=observe,
        submit=election_then_admit,
        not_admitted_retry_timeout_s=1.0,
        not_admitted_retry_interval_s=0.0,
    )
    assert observed is None
    assert error is None
    assert non_admission_attempts == 2
    assert submissions == 5

    def still_electing() -> None:
        raise MetadataMutationNotAdmitted("still electing")

    with pytest.raises(MetadataMutationNotAdmitted, match="still electing"):
        _submit_metadata_mutation_if_unobserved(
            observe=observe,
            submit=still_electing,
            not_admitted_retry_timeout_s=0.0,
            not_admitted_retry_interval_s=0.0,
        )

    def lose_response() -> None:
        nonlocal submissions
        submissions += 1
        raise requests.Timeout("response lost after submission")

    observed, error = _submit_metadata_mutation_if_unobserved(
        observe=observe, submit=lose_response
    )
    assert observed is None
    assert error is not None and "response lost after submission" in error
    assert submissions == 6


def test_direct_metadata_mutation_retries_only_definitive_non_admission():
    attempts = 0

    def election_then_admit() -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise MetadataMutationNotAdmitted("election in progress")

    _retry_metadata_mutation_until_admitted(
        election_then_admit,
        timeout_s=1.0,
        retry_interval_s=0.0,
    )
    assert attempts == 2

    attempts = 0

    def ambiguous_failure() -> None:
        nonlocal attempts
        attempts += 1
        raise requests.Timeout("outcome unknown")

    with pytest.raises(requests.Timeout, match="outcome unknown"):
        _retry_metadata_mutation_until_admitted(
            ambiguous_failure,
            timeout_s=1.0,
            retry_interval_s=0.0,
        )
    assert attempts == 1


def test_reallocation_wait_does_not_replace_an_observed_active_generation():
    class FakeCluster:
        def __init__(self) -> None:
            self.active_reads_remaining = 1
            self.submissions = 0

        def metadata_snapshot(self) -> dict[str, Any]:
            snapshot: dict[str, Any] = {
                "tables": [{"name": "docs", "table_id": 1}],
                "ranges": [{"table_id": 1, "group_id": 7}],
                "placement_intents": [],
            }
            if self.active_reads_remaining > 0:
                self.active_reads_remaining -= 1
                snapshot["reallocation_request"] = {"request_id": 41}
            elif self.submissions > 0:
                snapshot["placement_intents"] = [
                    {"record": {"group_id": 7, "local_node_id": 9}}
                ]
            return snapshot

        def trigger_reallocate_once(self) -> None:
            assert self.active_reads_remaining == 0
            self.submissions += 1

    cluster = FakeCluster()
    assigned, error = _wait_node_owns_group(
        cluster,  # type: ignore[arg-type]
        "docs",
        9,
        timeout_s=1.0,
        active_reallocation_poll_interval_s=0.0,
    )
    assert assigned is not None
    assert error is None
    assert cluster.submissions == 1


def test_reallocation_wait_submits_successor_after_completed_noop_generation():
    class FakeCluster:
        def __init__(self) -> None:
            self.submissions = 0

        def metadata_snapshot(self) -> dict[str, Any]:
            snapshot: dict[str, Any] = {
                "tables": [{"name": "docs", "table_id": 1}],
                "ranges": [{"table_id": 1, "group_id": 7}],
                "placement_intents": [],
            }
            if self.submissions >= 2:
                snapshot["placement_intents"] = [
                    {"record": {"group_id": 7, "local_node_id": 9}}
                ]
            return snapshot

        def trigger_reallocate_once(self) -> None:
            self.submissions += 1

    cluster = FakeCluster()
    assigned, error = _wait_node_owns_group(
        cluster,  # type: ignore[arg-type]
        "docs",
        9,
        timeout_s=1.0,
        active_reallocation_poll_interval_s=0.0,
    )
    assert assigned is not None
    assert error is None
    assert cluster.submissions == 2


def test_reallocation_wait_does_not_retry_ambiguous_submission():
    class FakeCluster:
        def __init__(self) -> None:
            self.submissions = 0

        def metadata_snapshot(self) -> dict[str, Any]:
            return {
                "tables": [{"name": "docs", "table_id": 1}],
                "ranges": [{"table_id": 1, "group_id": 7}],
                "placement_intents": [],
            }

        def trigger_reallocate_once(self) -> None:
            self.submissions += 1
            raise requests.Timeout("outcome unknown")

    cluster = FakeCluster()
    assigned, error = _wait_node_owns_group(
        cluster,  # type: ignore[arg-type]
        "docs",
        9,
        timeout_s=0.01,
        active_reallocation_poll_interval_s=0.0,
    )
    assert assigned is None
    assert error is not None and "outcome unknown" in error
    assert cluster.submissions == 1


class _ClusterStartupDeadline:
    def __init__(self, expires_at: float):
        self.expires_at = expires_at

    def remaining(self) -> float:
        return max(0.0, self.expires_at - time.monotonic())

    def timeout(self, max_timeout_s: float) -> float:
        remaining = self.remaining()
        if remaining <= 0.0:
            raise RuntimeError("multi-node cluster startup deadline expired")
        return max(0.1, min(max_timeout_s, remaining))

    def sleep(self, duration_s: float) -> None:
        remaining = self.remaining()
        if remaining <= 0.0:
            raise RuntimeError("multi-node cluster startup deadline expired")
        time.sleep(min(duration_s, remaining))


def _metadata_admin_url(stateful_api) -> str:
    server = getattr(stateful_api, "_server", None)
    admin_url = getattr(server, "metadata_admin_url", None)
    if not admin_url:
        pytest.skip(
            "node shutdown e2e requires the local stateful metadata admin server"
        )
    return str(admin_url).rstrip("/")


def _admin_snapshot(admin_url: str) -> dict:
    resp = requests.get(f"{admin_url}/metadata/v1/admin/snapshot", timeout=10)
    assert resp.status_code == 200, resp.text
    return resp.json()


def _find_store(snapshot: dict, store_id: int) -> dict:
    for store in snapshot.get("stores", []):
        if isinstance(store, dict) and store.get("store_id") == store_id:
            return store
    raise AssertionError(
        f"store {store_id} not found in metadata snapshot: {snapshot!r}"
    )


def _maybe_find_store(snapshot: dict, store_id: int) -> dict | None:
    for store in snapshot.get("stores", []):
        if isinstance(store, dict) and store.get("store_id") == store_id:
            return store
    return None


def _maybe_find_node(snapshot: dict, node_id: int) -> dict | None:
    for node in snapshot.get("nodes", []):
        if isinstance(node, dict) and node.get("node_id") == node_id:
            return node
    return None


def test_node_shutdown_preserves_drain_intent_across_healthy_status(stateful_api):
    admin_url = _metadata_admin_url(stateful_api)
    node_id = 99
    store_id = 99

    node_resp = requests.post(
        f"{admin_url}/internal/v1/nodes",
        headers=internal_service_headers(),
        json={"node_id": node_id, "role": "data"},
        timeout=10,
    )
    assert node_resp.status_code == 202, node_resp.text

    store_resp = requests.post(
        f"{admin_url}/internal/v1/nodes",
        headers=internal_service_headers(),
        json={
            "store_id": store_id,
            "node_id": node_id,
            "role": "data",
            "health_class": "healthy",
            "live": True,
            "capacity_bytes": 1024,
            "available_bytes": 900,
        },
        timeout=10,
    )
    assert store_resp.status_code == 202, store_resp.text
    assert (
        wait_until(
            lambda: _maybe_find_store(
                _admin_snapshot(admin_url),
                store_id,
            ),
            timeout_s=5,
            interval_s=0.1,
        )
        is not None
    )

    shutdown_resp = requests.put(
        f"{admin_url}/internal/v1/nodes/{node_id}/shutdown",
        headers=internal_service_headers(),
        json={"type": "remove", "reason": "e2e"},
        timeout=10,
    )
    assert shutdown_resp.status_code == 202, shutdown_resp.text
    assert (
        wait_until(
            lambda: (
                store
                if (store := _maybe_find_store(_admin_snapshot(admin_url), store_id))
                and store.get("drain_requested") is True
                else None
            ),
            timeout_s=5,
            interval_s=0.1,
        )
        is not None
    )

    status_resp = requests.get(
        f"{admin_url}/internal/v1/nodes/{node_id}/shutdown",
        headers=internal_service_headers(),
        timeout=10,
    )
    assert status_resp.status_code == 200, status_resp.text
    status = status_resp.json()
    assert status["phase"] == "complete"
    assert status["safe_to_terminate"] is True
    assert status["stores"][0]["store_id"] == store_id

    reregister_resp = requests.post(
        f"{admin_url}/internal/v1/nodes",
        headers=internal_service_headers(),
        json={
            "store_id": store_id,
            "node_id": node_id,
            "role": "data",
            "health_class": "healthy",
            "live": True,
            "capacity_bytes": 1024,
            "available_bytes": 900,
        },
        timeout=10,
    )
    assert reregister_resp.status_code == 202, reregister_resp.text
    assert (
        wait_until(
            lambda: (
                store
                if (store := _maybe_find_store(_admin_snapshot(admin_url), store_id))
                and store.get("drain_requested") is True
                else None
            ),
            timeout_s=5,
            interval_s=0.1,
        )
        is not None
    )

    healthy_resp = requests.post(
        f"{admin_url}/internal/v1/nodes/{node_id}/status",
        headers=internal_service_headers(),
        json={
            "store_id": store_id,
            "live": True,
            "health_class": "healthy",
            "capacity_bytes": 1024,
            "available_bytes": 900,
        },
        timeout=10,
    )
    assert healthy_resp.status_code == 202, healthy_resp.text

    store = _find_store(_admin_snapshot(admin_url), store_id)
    assert store["drain_requested"] is True


def test_node_shutdown_before_store_registration_is_durable(stateful_api):
    admin_url = _metadata_admin_url(stateful_api)
    node_id = 100
    store_id = 100

    shutdown_resp = requests.put(
        f"{admin_url}/internal/v1/nodes/{node_id}/shutdown",
        headers=internal_service_headers(),
        json={"type": "remove", "reason": "e2e-no-store"},
        timeout=10,
    )
    assert shutdown_resp.status_code == 202, shutdown_resp.text
    assert (
        wait_until(
            lambda: (
                node
                if (node := _maybe_find_node(_admin_snapshot(admin_url), node_id))
                and node.get("lifecycle") == "draining"
                else None
            ),
            timeout_s=5,
            interval_s=0.1,
        )
        is not None
    )

    store_resp = requests.post(
        f"{admin_url}/internal/v1/nodes",
        headers=internal_service_headers(),
        json={
            "store_id": store_id,
            "node_id": node_id,
            "role": "data",
            "health_class": "healthy",
            "live": True,
            "capacity_bytes": 1024,
            "available_bytes": 900,
        },
        timeout=10,
    )
    assert store_resp.status_code == 202, store_resp.text
    assert (
        wait_until(
            lambda: (
                store
                if (store := _maybe_find_store(_admin_snapshot(admin_url), store_id))
                and store.get("drain_requested") is True
                else None
            ),
            timeout_s=5,
            interval_s=0.1,
        )
        is not None
    )

    status_resp = requests.get(
        f"{admin_url}/internal/v1/nodes/{node_id}/shutdown",
        headers=internal_service_headers(),
        timeout=10,
    )
    assert status_resp.status_code == 200, status_resp.text
    status = status_resp.json()
    assert status["phase"] == "complete"
    assert status["safe_to_terminate"] is True


def test_node_shutdown_cancellation_clears_node_and_store_drain_intent(stateful_api):
    admin_url = _metadata_admin_url(stateful_api)
    node_id = 99
    store_id = 99

    node_resp = requests.post(
        f"{admin_url}/internal/v1/nodes",
        headers=internal_service_headers(),
        json={"node_id": node_id, "role": "data"},
        timeout=10,
    )
    assert node_resp.status_code == 202, node_resp.text

    store_body = {
        "store_id": store_id,
        "node_id": node_id,
        "role": "data",
        "health_class": "healthy",
        "live": True,
        "capacity_bytes": 1024,
        "available_bytes": 900,
    }
    store_resp = requests.post(
        f"{admin_url}/internal/v1/nodes",
        headers=internal_service_headers(),
        json=store_body,
        timeout=10,
    )
    assert store_resp.status_code == 202, store_resp.text
    assert (
        wait_until(
            lambda: _maybe_find_store(
                _admin_snapshot(admin_url),
                store_id,
            ),
            timeout_s=5,
            interval_s=0.1,
        )
        is not None
    )

    shutdown_resp = requests.put(
        f"{admin_url}/internal/v1/nodes/{node_id}/shutdown",
        headers=internal_service_headers(),
        json={"type": "remove", "reason": "e2e-cancel"},
        timeout=10,
    )
    assert shutdown_resp.status_code == 202, shutdown_resp.text
    assert (
        wait_until(
            lambda: (
                store
                if (store := _maybe_find_store(_admin_snapshot(admin_url), store_id))
                and store.get("drain_requested") is True
                else None
            ),
            timeout_s=5,
            interval_s=0.1,
        )
        is not None
    )

    cancel_resp = requests.delete(
        f"{admin_url}/internal/v1/nodes/{node_id}/shutdown",
        headers=internal_service_headers(),
        timeout=10,
    )
    assert cancel_resp.status_code == 202, cancel_resp.text
    assert (
        wait_until(
            lambda: (
                snapshot
                if (
                    (snapshot := _admin_snapshot(admin_url))
                    and (node := _maybe_find_node(snapshot, node_id))
                    and node.get("lifecycle") == "active"
                    and (store := _maybe_find_store(snapshot, store_id))
                    and store.get("drain_requested") is False
                )
                else None
            ),
            timeout_s=5,
            interval_s=0.1,
        )
        is not None
    )

    status_resp = requests.get(
        f"{admin_url}/internal/v1/nodes/{node_id}/shutdown",
        headers=internal_service_headers(),
        timeout=10,
    )
    assert status_resp.status_code == 200, status_resp.text
    status = status_resp.json()
    assert status["phase"] == "active"
    assert status["safe_to_terminate"] is False

    reregister_resp = requests.post(
        f"{admin_url}/internal/v1/nodes",
        headers=internal_service_headers(),
        json=store_body,
        timeout=10,
    )
    assert reregister_resp.status_code == 202, reregister_resp.text
    store = _find_store(_admin_snapshot(admin_url), store_id)
    assert store["drain_requested"] is False

    retry_cancel_resp = requests.delete(
        f"{admin_url}/internal/v1/nodes/{node_id}/shutdown",
        headers=internal_service_headers(),
        timeout=10,
    )
    assert retry_cancel_resp.status_code == 202, retry_cancel_resp.text


class MultiNodeScalingCluster:
    def __init__(
        self,
        binary: str,
        *,
        initial_data_node_count: int = 5,
        max_shard_size_bytes: int = 0,
        manual_merges: bool = False,
        startup_deadline_at: float | None = None,
        tick_ms: int | None = 25,
        backend: str = "raft",
        replication_factor: int = 1,
        metadata_auth: bool = False,
        root_parent: Path | None = None,
        metadata_binary: str | None = None,
        data_binary: str | None = None,
    ):
        self.binary = binary
        self.backend = backend
        self.replication_factor = replication_factor
        self.metadata_auth = metadata_auth
        self.metadata_command_prefix = (
            (metadata_binary,) if metadata_binary else (binary, "metadata")
        )
        self.data_command_prefix = (data_binary,) if data_binary else (binary, "data")
        self.process_env = dict(os.environ)
        # Raft learns its catalog incarnation from a live node. QuePaxa
        # provisions the same public UUID on every voter, including restarts.
        self._raft_incarnation: str | None = None
        self._quepaxa_id = uuid.uuid4() if backend == "quepaxa" else None
        if self._quepaxa_id is not None:
            self.process_env["ANTFLY_QUEPAXA_PEER_KEY"] = secrets.token_hex(32)
        self.host = "127.0.0.1"
        self.tempdir = tempfile.TemporaryDirectory(
            prefix="antfly-zig-scaling-e2e-", dir=root_parent
        )
        self.root = Path(self.tempdir.name)
        self.manual_merges = manual_merges
        self.max_shard_size_bytes = max_shard_size_bytes
        self.tick_ms = tick_ms
        self.startup_deadline = (
            _ClusterStartupDeadline(startup_deadline_at)
            if startup_deadline_at is not None
            else None
        )
        self.port_reservations = LoopbackPortReservations(self.host)
        self.metadata_nodes: list[dict[str, int]] = []
        self.data_nodes: list[dict[str, int]] = []
        self.config_path = self.root / "antfly.json"
        self.metadata_procs: list[subprocess.Popen[str]] = []
        self.data_procs: list[subprocess.Popen[str]] = []
        self.data_proc_by_node_id: dict[int, subprocess.Popen[str]] = {}
        self.data_start_attempts: dict[int, int] = {}
        self.data_log_handles: dict[int, Any] = {}
        self.data_log_paths: dict[int, Path] = {}
        self.log_files: list[Any] = []
        self.log_paths: list[Path] = []

        try:
            self.metadata_nodes = [
                {
                    "id": node_id,
                    "raft_port": self.port_reservations.reserve(),
                    "api_port": self.port_reservations.reserve(),
                }
                for node_id in range(1, 4)
            ]
            self.data_nodes = [
                self._new_data_node(node_id)
                for node_id in range(101, 101 + initial_data_node_count)
            ]
            self._write_config()
            self._start()
        except BaseException:
            self.stop(test_failed=True)
            raise

    @property
    def catalog_incarnation(self) -> str | None:
        if self._quepaxa_id is not None:
            return self._quepaxa_id.hex
        return self._raft_incarnation

    @property
    def metadata_urls(self) -> list[str]:
        return [
            f"http://{self.host}:{node['api_port']}" for node in self.metadata_nodes
        ]

    @property
    def data_api_urls(self) -> list[str]:
        return [
            antfly_public_api_url(
                f"http://{self.host}:{node['api_port']}", binary=self.binary
            )
            for node in self.data_nodes
        ]

    @property
    def data_base_urls(self) -> list[str]:
        return [self.data_base_url_for_node(node) for node in self.data_nodes]

    @property
    def live_data_api_urls(self) -> list[str]:
        urls: list[str] = []
        for node in self.data_nodes:
            proc = self.data_proc_by_node_id.get(int(node["id"]))
            if proc is not None and proc.poll() is None:
                urls.append(self.data_api_url_for_node(node))
        return urls

    def data_api_url_for_node(self, node: dict[str, int]) -> str:
        return antfly_public_api_url(
            self.data_base_url_for_node(node), binary=self.binary
        )

    def data_base_url_for_node(self, node: dict[str, int]) -> str:
        return f"http://{self.host}:{node['api_port']}"

    def _new_data_node(self, node_id: int) -> dict[str, int]:
        return {
            "id": node_id,
            "store_id": node_id,
            "api_port": self.port_reservations.reserve(),
            "raft_port": self.port_reservations.reserve(),
        }

    def _write_config(self) -> None:
        config = {
            "metadata": {
                "orchestration_urls": {
                    str(node["id"]): f"http://{self.host}:{node['api_port']}"
                    for node in self.metadata_nodes
                },
                "raft_urls": {
                    str(node["id"]): f"http://{self.host}:{node['raft_port']}"
                    for node in self.metadata_nodes
                },
            },
            "replication_factor": self.replication_factor,
            "max_shard_size_bytes": self.max_shard_size_bytes,
            "max_shards_per_table": 64,
            "default_shards_per_table": 1,
            "storage": {
                "engine": "local",
                "local": {"base_dir": str(self.root / "config-storage")},
            },
        }
        if self.manual_merges:
            config["disable_shard_alloc"] = True
            config["min_shard_merge_age_millis"] = 0
            # A forced scan must observe both post-split and post-merge cooldowns
            # before it acknowledges the request. Exercise both within the test.
            config["shard_cooldown_millis"] = 250
        self.config_path.write_text(json.dumps(config), encoding="utf-8")

    def _open_log(self, name: str) -> Any:
        path = self.root / name
        handle = path.open("w")
        self.log_paths.append(path)
        self.log_files.append(handle)
        return handle

    def _cadence_args(self) -> list[str]:
        if self.tick_ms is None:
            return []
        return [
            "--raft-tick-ms",
            str(self.tick_ms),
            "--control-tick-ms",
            str(self.tick_ms),
        ]

    def _start_metadata_node(
        self, index: int, *, recover: bool = False
    ) -> subprocess.Popen[str]:
        node = self.metadata_nodes[index]
        node_id = node["id"]
        log = self._open_log(f"metadata-{node_id}{'-recovered' if recover else ''}.log")
        command = [
            *self.metadata_command_prefix,
            "--config",
            str(self.config_path),
            "--id",
            str(node_id),
            "--health",
            "false",
            *self._cadence_args(),
            "--replica-root-dir",
            str(self.root / f"metadata-{node_id}-replicas"),
            "--replica-catalog-path",
            str(self.root / f"metadata-{node_id}-catalog.txt"),
            "--snapshot-root-dir",
            str(self.root / f"metadata-{node_id}-snapshots"),
        ]
        if self.metadata_auth:
            command.extend(
                ["--auth", "true", "--data-dir", str(self.root / f"metadata-{node_id}")]
            )
        if self._quepaxa_id is not None:
            profile = self.root / f"metadata-{node_id}-quepaxa.json"
            profile.write_text(
                json.dumps(
                    {
                        "group": (1 << 63) | 1,
                        "incarnation": self._quepaxa_id.hex,
                        "mode": "recover" if recover else "provision",
                        "initial_placement": True,
                        "initial_placement_backend": "quepaxa",
                        "repair_placements": True,
                    }
                ),
                encoding="utf-8",
            )
            command.extend(["--quepaxa-catalog", str(profile)])
        return self.port_reservations.handoff_to(
            (node["raft_port"], node["api_port"]),
            lambda: subprocess.Popen(
                debuggable_command(command),
                env=self.process_env,
                stdout=log,
                stderr=subprocess.STDOUT,
                cwd=REPO_ROOT,
            ),
        )

    def _wait_for_metadata_nodes(self, indices: range | tuple[int, ...]) -> None:
        for index in indices:
            url = self.metadata_urls[index]
            if not wait_for_server(
                url,
                timeout=self.startup_timeout(30.0),
                path="/readyz" if self.backend == "quepaxa" else "/metadata/v1/status",
                processes=[("metadata", self.metadata_procs[index])],
            ):
                raise RuntimeError(
                    f"Metadata node failed to start at {url}\n{self.debug_logs()}"
                )

    def recover_metadata_nodes(self, indices: tuple[int, ...]) -> None:
        for index in indices:
            assert self.metadata_procs[index].poll() is not None
            self.metadata_procs[index] = self._start_metadata_node(index, recover=True)
        self._wait_for_metadata_nodes(indices)

    def recover_data_nodes(self, node_ids: set[int]) -> None:
        nodes = [node for node in self.data_nodes if int(node["id"]) in node_ids]
        assert len(nodes) == len(node_ids)
        for node in nodes:
            assert self.data_proc_by_node_id[int(node["id"])].poll() is not None
            self._start_data_node(node)
        self._wait_for_data_nodes_http(
            nodes, public_api=True, max_timeout_s=60.0, label="Recovered data node"
        )

    def _start(self) -> None:
        metadata = range(len(self.metadata_nodes))
        for index in metadata:
            self.metadata_procs.append(self._start_metadata_node(index))
        self._wait_for_metadata_nodes(metadata)
        self.startup_sleep(1.0)

        for node in self.data_nodes:
            self._start_data_node(node)

        self._wait_for_data_nodes_http(
            self.data_nodes, max_timeout_s=60.0, label="Data node process"
        )
        if not self.wait_for_all_data_nodes_registered(
            timeout_s=self.startup_timeout(DATA_NODE_REGISTRATION_TIMEOUT_S)
        ):
            raise RuntimeError(
                "Data nodes did not register on all metadata nodes\n"
                f"metadata snapshot: {self.metadata_snapshot_diagnostic()}\n"
                f"metadata statuses: {json.dumps(self.metadata_statuses(), indent=2, sort_keys=True)}\n"
                f"{self.debug_logs()}"
            )
        self._wait_for_data_nodes_http(
            self.data_nodes,
            public_api=True,
            max_timeout_s=60.0,
            label="Data node public API",
        )

    def startup_timeout(self, max_timeout_s: float) -> float:
        if self.startup_deadline is None:
            return max_timeout_s
        return self.startup_deadline.timeout(max_timeout_s)

    def startup_sleep(self, duration_s: float) -> None:
        if self.startup_deadline is None:
            time.sleep(duration_s)
            return
        self.startup_deadline.sleep(duration_s)

    def _start_data_node(self, node: dict[str, int]) -> None:
        node_id = int(node["id"])
        attempt = self.data_start_attempts.get(node_id, 0) + 1
        self.data_start_attempts[node_id] = attempt
        log_name = (
            f"data-{node_id}.log"
            if attempt == 1
            else f"data-{node_id}-attempt-{attempt}.log"
        )
        log = self._open_log(log_name)
        self.data_log_handles[node_id] = log
        self.data_log_paths[node_id] = self.root / log_name
        command = [
            *self.data_command_prefix,
            "--config",
            str(self.config_path),
            "--api-host",
            self.host,
            "--api-port",
            str(node["api_port"]),
            "--raft-host",
            self.host,
            "--raft-port",
            str(node["raft_port"]),
            "--node-id",
            str(node["id"]),
            "--store-id",
            str(node["store_id"]),
            # The public listener provides the /healthz route used by this
            # fixture, so an additional health listener is unnecessary.
            "--health",
            "false",
            *self._cadence_args(),
            "--replica-root-dir",
            str(self.root / f"data-{node['id']}-replicas"),
            "--replica-catalog-path",
            str(self.root / f"data-{node['id']}-catalog.txt"),
            "--snapshot-root-dir",
            str(self.root / f"data-{node['id']}-snapshots"),
        ]
        if self.backend == "quepaxa":
            command.append("--quepaxa-data")
        proc = self.port_reservations.handoff_to(
            (node["api_port"], node["raft_port"]),
            lambda: subprocess.Popen(
                debuggable_command(command),
                env=self.process_env,
                stdout=log,
                stderr=subprocess.STDOUT,
                cwd=REPO_ROOT,
            ),
        )
        self.data_procs.append(proc)
        self.data_proc_by_node_id[node_id] = proc

    def _retry_data_node_after_bind_collision(self, node: dict[str, int]) -> bool:
        node_id = int(node["id"])
        attempts = self.data_start_attempts.get(node_id, 0)
        log = self.data_log_handles.get(node_id)
        log_path = self.data_log_paths.get(node_id)
        if log is None or log_path is None or attempts >= DATA_NODE_BIND_ATTEMPTS:
            return False

        log.flush()
        if ADDRESS_IN_USE_LOG_MARKER not in _read_log_tail(log_path):
            return False

        configured_ports = {
            int(configured_node[port_key])
            for configured_node in [*self.metadata_nodes, *self.data_nodes]
            for port_key in ("api_port", "raft_port")
        }
        api_port = self.port_reservations.reserve_excluding(configured_ports)
        configured_ports.add(api_port)
        try:
            raft_port = self.port_reservations.reserve_excluding(configured_ports)
        except BaseException:
            self.port_reservations.release(api_port)
            raise
        node["api_port"] = api_port
        node["raft_port"] = raft_port
        self._start_data_node(node)
        return True

    @property
    def cli_binary(self) -> str:
        configured = self.process_env.get("ANTFLY_CLI_BIN")
        return (
            resolve_binary_path(configured) if configured else _scaling_antfly_binary()
        )

    def enroll_topology_voters(self, nodes) -> None:
        from store_root_fixture import enroll_internal_store_root, volume_store_proof

        # Both statement engines require an enrolled verifier for every owner.
        # Raft assigns the catalog incarnation during bootstrap. Pin that
        # identity before signing and reuse it for subsequent scale-out.
        if self.catalog_incarnation is None:

            def read_incarnation():
                for index in range(len(self.metadata_urls)):
                    try:
                        response = self.metadata_snapshot_response(
                            index, request_timeout_s=3
                        )
                    except (requests.ConnectionError, requests.Timeout):
                        continue
                    if response.status_code == 503:
                        continue
                    response.raise_for_status()
                    value = response.json()["status"]["metadata_incarnation"]
                    if isinstance(value, str) and value.strip():
                        return value
                return None

            self._raft_incarnation = wait_until(read_incarnation, timeout_s=30)
            assert self.catalog_incarnation, self.debug_logs()

        def authorities():
            if self.backend == "quepaxa":
                return self.metadata_urls
            leader = metadata_quorum_leader_id(
                [entry.get("status") for entry in self.metadata_statuses()],
                cluster_size=len(self.metadata_urls),
            )
            return [] if leader is None else [self.metadata_urls[leader - 1]]

        cli = self.cli_binary
        for node in nodes:
            proof = volume_store_proof(
                cli, self.root, int(node["id"]), self.catalog_incarnation
            )
            enroll_internal_store_root(proof, authorities, self.debug_logs)

    def add_data_node(self) -> dict[str, int]:
        node = self._new_data_node(
            max(int(existing["id"]) for existing in self.data_nodes) + 1
        )
        self.data_nodes.append(node)
        self._start_data_node(node)
        self._wait_for_data_nodes_http(
            [node], max_timeout_s=60.0, label="Added data node process"
        )
        if not self.wait_for_data_nodes_registered({int(node["id"])}, timeout_s=60.0):
            raise RuntimeError(
                f"Added data node {node['id']} did not register on all metadata nodes\n"
                f"metadata statuses: {json.dumps(self.metadata_statuses(), indent=2, sort_keys=True)}\n"
                f"{self.debug_logs()}"
            )
        self._wait_for_data_nodes_http(
            [node],
            public_api=True,
            max_timeout_s=60.0,
            label="Added data node public API",
        )
        if self.catalog_incarnation is not None:
            self.enroll_topology_voters([node])
        return node

    def _wait_for_data_nodes_http(
        self,
        nodes: list[dict[str, int]],
        *,
        public_api: bool = False,
        max_timeout_s: float,
        label: str,
    ) -> None:
        timeout_s = self.startup_timeout(max_timeout_s)
        deadline = time.monotonic() + timeout_s
        pending = {int(node["id"]): node for node in nodes}
        consecutive_successes = {node_id: 0 for node_id in pending}
        last_probe: dict[int, str] = {}
        path = "/status" if public_api else "/healthz"

        while pending and time.monotonic() < deadline:
            request_timeout = max(0.1, min(2.0, deadline - time.monotonic()))
            for node_id, node in list(pending.items()):
                proc = self.data_proc_by_node_id.get(node_id)
                if proc is not None and proc.poll() is not None:
                    if not public_api and self._retry_data_node_after_bind_collision(
                        node
                    ):
                        consecutive_successes[node_id] = 0
                        last_probe[node_id] = (
                            f"startup attempt {self.data_start_attempts[node_id] - 1} "
                            "lost a listener-port race; retrying with new ports"
                        )
                        continue
                    raise RuntimeError(
                        f"{label} {node_id} exited before becoming ready rc={proc.returncode}\n"
                        f"{self.debug_logs()}"
                    )

                url = (
                    self.data_api_url_for_node(node)
                    if public_api
                    else self.data_base_url_for_node(node)
                )
                try:
                    response = requests.get(f"{url}{path}", timeout=request_timeout)
                    # HTTP can have answered from a foreign listener while
                    # our child lost its bind race. Never retire a pending
                    # node after its owned process exits during the request.
                    if proc is not None and proc.poll() is not None:
                        consecutive_successes[node_id] = 0
                        continue
                    if response.ok:
                        consecutive_successes[node_id] += 1
                        if consecutive_successes[node_id] >= 2:
                            del pending[node_id]
                        continue
                    consecutive_successes[node_id] = 0
                    last_probe[node_id] = (
                        f"{response.status_code}: {response.text[:500]}"
                    )
                except requests.RequestException as exc:
                    consecutive_successes[node_id] = 0
                    last_probe[node_id] = repr(exc)
            if pending:
                time.sleep(0.25)

        if pending:
            pending_urls = {
                node_id: (
                    self.data_api_url_for_node(node)
                    if public_api
                    else self.data_base_url_for_node(node)
                )
                for node_id, node in pending.items()
            }
            raise RuntimeError(
                f"{label} failed to become ready for data nodes {sorted(pending)} within {timeout_s:.1f}s\n"
                f"pending urls: {json.dumps(pending_urls, indent=2, sort_keys=True)}\n"
                f"last probes: {json.dumps(last_probe, indent=2, sort_keys=True)}\n"
                f"{self.debug_logs()}"
            )

    def _ensure_data_nodes_running(
        self, expected_node_ids: set[int], *, label: str
    ) -> None:
        for node_id in sorted(expected_node_ids):
            proc = self.data_proc_by_node_id.get(node_id)
            if proc is None:
                raise RuntimeError(
                    f"{label} {node_id} has no process\n{self.debug_logs()}"
                )
            if proc.poll() is not None:
                raise RuntimeError(
                    f"{label} {node_id} exited while waiting for registration rc={proc.returncode}\n"
                    f"{self.debug_logs()}"
                )

    def assert_processes_alive(self, *, offline_data=()) -> None:
        for index, proc in enumerate(self.metadata_procs):
            if proc.poll() is not None:
                raise AssertionError(
                    f"metadata node {index + 1} exited with {proc.returncode}\n"
                    f"{self.debug_logs()}"
                )
        # data_procs also retains the old processes killed by the test.
        # Inspect the current process for each API address after recovery.
        self._ensure_data_nodes_running(
            {
                int(node["id"])
                for index, node in enumerate(self.data_nodes)
                if index not in offline_data
            },
            label="data node",
        )

    def stop_data_node(self, node_id: int) -> None:
        proc = self.data_proc_by_node_id.get(node_id)
        if proc is None:
            raise AssertionError(f"data node {node_id} has no process")
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def metadata_snapshot(self, index: int | None = None) -> dict[str, Any]:
        if index is not None:
            return self.metadata_snapshot_from(index)

        last_error: Exception | None = None
        for peer_index in range(len(self.metadata_urls)):
            try:
                return self.metadata_snapshot_from(peer_index, timeout_s=5)
            except Exception as exc:
                last_error = exc
        if last_error is not None:
            raise last_error
        raise AssertionError("cluster has no metadata URLs")

    def metadata_snapshot_diagnostic(self) -> str:
        try:
            return json.dumps(self.metadata_snapshot(), indent=2, sort_keys=True)
        except Exception as exc:
            return f"<metadata snapshot unavailable: {exc!r}>"

    def post_metadata(
        self, path: str, *, json_body: dict[str, Any] | None = None
    ) -> requests.Response:
        last_error: Exception | None = None
        for url in self.metadata_urls:
            try:
                response = requests.post(
                    f"{url}{path}",
                    headers=internal_service_headers(),
                    json=json_body,
                    timeout=5,
                )
                if response.ok:
                    return response
                last_error = AssertionError(f"{response.status_code}: {response.text}")
            except requests.RequestException as exc:
                last_error = exc
        if last_error is not None:
            raise last_error
        raise AssertionError("cluster has no metadata URLs")

    def put_metadata(
        self, path: str, *, json_body: dict[str, Any] | None = None
    ) -> requests.Response:
        last_error: Exception | None = None
        for url in self.metadata_urls:
            try:
                response = requests.put(
                    f"{url}{path}",
                    headers=internal_service_headers(),
                    json=json_body,
                    timeout=5,
                )
                if response.ok:
                    return response
                last_error = AssertionError(f"{response.status_code}: {response.text}")
            except requests.RequestException as exc:
                last_error = exc
        if last_error is not None:
            raise last_error
        raise AssertionError("cluster has no metadata URLs")

    def delete_metadata(self, path: str) -> requests.Response:
        last_error: Exception | None = None
        for url in self.metadata_urls:
            try:
                response = requests.delete(
                    f"{url}{path}",
                    headers=internal_service_headers(),
                    timeout=5,
                )
                if response.ok:
                    return response
                last_error = AssertionError(f"{response.status_code}: {response.text}")
            except requests.RequestException as exc:
                last_error = exc
        if last_error is not None:
            raise last_error
        raise AssertionError("cluster has no metadata URLs")

    def metadata_mutation_once(
        self,
        method: str,
        path: str,
        *,
        operation: str,
        json_body: dict[str, Any] | None = None,
    ) -> None:
        """Issue one side-effecting request; callers resolve ambiguity by observing state."""
        _metadata_mutation_once(
            self.metadata_urls,
            method,
            path,
            operation=operation,
            json_body=json_body,
        )

    def metadata_snapshot_response(
        self, index: int, *, request_timeout_s: float
    ) -> requests.Response:
        url = self.metadata_urls[index]
        if self.backend == "quepaxa":
            return requests.post(
                f"{url}/internal/v1/catalog/linearizable-snapshot",
                json={},
                headers=internal_service_headers(),
                timeout=request_timeout_s,
            )
        return requests.get(
            f"{url}/metadata/v1/admin/snapshot", timeout=request_timeout_s
        )

    def metadata_snapshot_from(
        self, index: int, *, timeout_s: float = 10, annotate_names: bool = True
    ) -> dict[str, Any]:
        response = self.metadata_snapshot_response(index, request_timeout_s=timeout_s)
        response.raise_for_status()
        payload = response.json()
        assert isinstance(payload, dict)
        return (
            annotate_metadata_table_names(payload, self.live_data_api_urls)
            if annotate_names
            else payload
        )

    def wait_for_all_data_nodes_registered(
        self, *, timeout_s: float
    ) -> dict[str, Any] | None:
        return self.wait_for_data_nodes_registered(
            {int(node["id"]) for node in self.data_nodes}, timeout_s=timeout_s
        )

    def wait_for_data_nodes_registered(
        self, expected_node_ids: set[int], *, timeout_s: float
    ) -> dict[str, Any] | None:
        def registered_on_all_metadata_nodes() -> dict[str, Any] | None:
            self._ensure_data_nodes_running(
                expected_node_ids, label="Data node process"
            )
            try:
                snapshots = [
                    self.metadata_snapshot(index)
                    for index in range(len(self.metadata_urls))
                ]
            except (AssertionError, requests.RequestException):
                return None
            nodes_by_id = {int(node["id"]): node for node in self.data_nodes}
            for snapshot in snapshots:
                stores = [
                    store
                    for store in snapshot.get("stores", [])
                    if isinstance(store, dict)
                ]
                by_node = {int(store.get("node_id", 0)): store for store in stores}
                if not expected_node_ids.issubset(by_node):
                    return None
                for node_id in expected_node_ids:
                    node = nodes_by_id[node_id]
                    store = by_node[node["id"]]
                    if store.get("api_url") != f"http://{self.host}:{node['api_port']}":
                        return None
                    if (
                        store.get("raft_url")
                        != f"http://{self.host}:{node['raft_port']}"
                    ):
                        return None
            return snapshots[0]

        return wait_until(
            registered_on_all_metadata_nodes, timeout_s=timeout_s, interval_s=0.5
        )

    def create_table(
        self, table_name: str, *, num_shards: int, schema: dict[str, Any] | None = None
    ) -> None:
        body: dict[str, Any] = {"num_shards": num_shards}
        if schema is not None:
            body["schema"] = schema
        last_error: str | None = None

        def table_created_in_metadata() -> bool:
            try:
                group_ids = _table_group_ids(self, table_name)
            except (AssertionError, requests.RequestException, ValueError):
                return False
            return group_ids is not None and len(group_ids) >= num_shards

        def create_once() -> bool | None:
            nonlocal last_error
            for api_url in self.live_data_api_urls or self.data_api_urls:
                try:
                    response = requests.post(
                        f"{api_url}/tables/{table_name}",
                        json=body,
                        timeout=10,
                    )
                    if response.ok:
                        return True
                    last_error = f"{response.status_code}: {response.text}"
                except requests.RequestException as exc:
                    last_error = repr(exc)
                if table_created_in_metadata():
                    return True
            return None

        created = wait_until(create_once, timeout_s=60.0, interval_s=0.5)
        assert created is True, (
            f"failed to create table {table_name}: {last_error}\n"
            f"metadata statuses: {json.dumps(self.metadata_statuses(), indent=2, sort_keys=True)}\n"
            f"{self.debug_logs()}"
        )

    def request_node_shutdown(self, node_id: int, *, timeout_s: float = 30.0) -> None:
        last_observation_error: str | None = None

        def intent_visible_on_all_metadata_nodes() -> dict[str, Any] | None:
            nonlocal last_observation_error
            try:
                snapshots = [
                    self.metadata_snapshot(index)
                    for index in range(len(self.metadata_urls))
                ]
            except (AssertionError, requests.RequestException) as exc:
                last_observation_error = repr(exc)
                return None
            last_observation_error = None
            for snapshot in snapshots:
                nodes = [
                    node for node in snapshot.get("nodes", []) if isinstance(node, dict)
                ]
                stores = [
                    store
                    for store in snapshot.get("stores", [])
                    if isinstance(store, dict)
                ]
                node_draining = any(
                    int(node.get("node_id", 0)) == node_id
                    and node.get("lifecycle") == "draining"
                    for node in nodes
                )
                store_draining = any(
                    int(store.get("node_id", 0)) == node_id
                    and store.get("drain_requested") is True
                    for store in stores
                )
                if not node_draining and not store_draining:
                    return None
            return snapshots[0]

        visible, submission_error = _submit_metadata_mutation_if_unobserved(
            observe=intent_visible_on_all_metadata_nodes,
            submit=lambda: self.metadata_mutation_once(
                "PUT",
                f"/internal/v1/nodes/{node_id}/shutdown",
                operation=f"request shutdown for node {node_id}",
                json_body={"type": "remove", "reason": "e2e"},
            ),
        )
        if visible is None:
            visible = wait_until(
                intent_visible_on_all_metadata_nodes,
                timeout_s=timeout_s,
                interval_s=0.5,
            )

        assert visible is not None, (
            f"node shutdown intent did not become visible on all metadata nodes for {node_id}\n"
            f"submission error: {submission_error}\n"
            f"last observation error: {last_observation_error}\n"
            f"metadata statuses: {json.dumps(self.metadata_statuses(), indent=2, sort_keys=True)}\n"
            f"snapshot: {self.metadata_snapshot()}\n"
            f"{self.debug_logs()}"
        )

    def finalize_node_shutdown(self, node_id: int, *, timeout_s: float = 30.0) -> None:
        last_observation_error: str | None = None

        def finalized_visible_on_all_metadata_nodes() -> dict[str, Any] | None:
            nonlocal last_observation_error
            try:
                snapshots = [
                    self.metadata_snapshot(index)
                    for index in range(len(self.metadata_urls))
                ]
            except (AssertionError, requests.RequestException) as exc:
                last_observation_error = repr(exc)
                return None
            last_observation_error = None
            for snapshot in snapshots:
                nodes = [
                    node for node in snapshot.get("nodes", []) if isinstance(node, dict)
                ]
                stores = [
                    store
                    for store in snapshot.get("stores", [])
                    if isinstance(store, dict)
                ]
                if any(int(node.get("node_id", 0)) == node_id for node in nodes):
                    return None
                if any(int(store.get("node_id", 0)) == node_id for store in stores):
                    return None
            return snapshots[0]

        finalized, submission_error = _submit_metadata_mutation_if_unobserved(
            observe=finalized_visible_on_all_metadata_nodes,
            submit=lambda: self.metadata_mutation_once(
                "DELETE",
                f"/internal/v1/nodes/{node_id}",
                operation=f"finalize shutdown for node {node_id}",
            ),
        )
        if finalized is None:
            finalized = wait_until(
                finalized_visible_on_all_metadata_nodes,
                timeout_s=timeout_s,
                interval_s=0.5,
            )

        assert finalized is not None, (
            f"node shutdown finalization did not become visible on all metadata nodes for {node_id}\n"
            f"submission error: {submission_error}\n"
            f"last observation error: {last_observation_error}\n"
            f"metadata statuses: {json.dumps(self.metadata_statuses(), indent=2, sort_keys=True)}\n"
            f"snapshot: {self.metadata_snapshot()}\n"
            f"{self.debug_logs()}"
        )

    def trigger_reallocate_once(self) -> None:
        self.metadata_mutation_once(
            "POST",
            "/internal/v1/reallocate",
            operation="trigger reallocation",
        )

    def trigger_reallocate(self) -> None:
        # This direct form has no desired-state observer. It may retry only
        # complete sweeps that proved no replica admitted the generation.
        _retry_metadata_mutation_until_admitted(self.trigger_reallocate_once)

    def request_split(self, table_name: str, split_key: str) -> None:
        from test_backup_restore import _admit_table_split

        snapshot = self.metadata_snapshot()
        table = next(
            table
            for table in snapshot["tables"]
            if table.get("logical_name", table["name"]) == table_name
        )
        _admit_table_split(
            requests,
            self.metadata_urls,
            self.metadata_snapshot_response,
            snapshot,
            int(table["table_id"]),
            split_key,
        )

    def metadata_statuses(self) -> list[dict[str, Any]]:
        statuses: list[dict[str, Any]] = []
        for index, url in enumerate(self.metadata_urls):
            try:
                if self.backend == "quepaxa":
                    payload = self.metadata_snapshot_from(index, timeout_s=5)["status"]
                else:
                    response = requests.get(f"{url}/metadata/v1/status", timeout=5)
                    response.raise_for_status()
                    payload = response.json()
                assert isinstance(payload, dict)
                statuses.append({"index": index, "url": url, "status": payload})
            except Exception as exc:
                statuses.append({"index": index, "url": url, "error": repr(exc)})
        return statuses

    def debug_logs(self) -> str:
        for handle in self.log_files:
            handle.flush()
        return "\n".join(
            f"[{path.name}]\n{_read_log_tail(path)}" for path in self.log_paths
        )

    def native_stack_dumps(self, *, per_process_timeout_s: float = 25.0) -> str:
        """Best-effort `gdb thread apply all bt` for every live node process.

        Server-side hangs (e.g. a 30s batch-write timeout) leave no log
        evidence when the wedged thread blocks in memory; a stack snapshot
        taken at failure time is the only way to diagnose them from CI.
        """
        return native_stack_dumps(
            (
                (f"{label}-{index}", proc)
                for label, procs in (
                    ("metadata", self.metadata_procs),
                    ("data", self.data_procs),
                )
                for index, proc in enumerate(procs, start=1)
            ),
            per_process_timeout_s=per_process_timeout_s,
        )

    def preserve_failure_diagnostics(self) -> None:
        diagnostics: dict[str, Any] = {
            "metadata_snapshots": [],
            "metadata_statuses": self.metadata_statuses(),
            "node_shutdown_statuses": [],
            "processes": {
                "metadata": [
                    {"pid": proc.pid, "returncode": proc.poll()}
                    for proc in self.metadata_procs
                ],
                "data": [
                    {"pid": proc.pid, "returncode": proc.poll()}
                    for proc in self.data_procs
                ],
            },
        }
        for index, url in enumerate(self.metadata_urls):
            try:
                diagnostics["metadata_snapshots"].append(
                    {
                        "index": index,
                        "url": url,
                        "snapshot": self.metadata_snapshot(index),
                    }
                )
            except Exception as exc:
                diagnostics["metadata_snapshots"].append(
                    {"index": index, "url": url, "error": repr(exc)}
                )
        for node in self.data_nodes:
            node_id = int(node["id"])
            try:
                response = requests.get(
                    f"{self.metadata_urls[0]}/internal/v1/nodes/{node_id}/shutdown",
                    headers=internal_service_headers(),
                    timeout=5,
                )
                diagnostics["node_shutdown_statuses"].append(
                    {
                        "node_id": node_id,
                        "status_code": response.status_code,
                        "body": response.json() if response.ok else response.text,
                    }
                )
            except Exception as exc:
                diagnostics["node_shutdown_statuses"].append(
                    {"node_id": node_id, "error": repr(exc)}
                )
        try:
            (self.root / "failure-diagnostics.json").write_text(
                json.dumps(diagnostics, indent=2, sort_keys=True),
                encoding="utf-8",
            )
        except Exception as exc:
            print(f"failed to preserve scaling diagnostics: {exc!r}")

    def stop(
        self,
        *,
        timeout_s: float = 10.0,
        test_failed: bool = False,
        reject_data_crashes: bool = False,
    ) -> None:
        self.port_reservations.close()
        if test_failed:
            self.preserve_failure_diagnostics()
        procs = [
            proc
            for proc in [*self.data_procs, *self.metadata_procs]
            if proc.poll() is None
        ]
        for proc in procs:
            proc.send_signal(signal.SIGTERM)
        deadline = time.monotonic() + timeout_s
        for proc in procs:
            if proc.poll() is None:
                try:
                    proc.wait(timeout=max(0.0, deadline - time.monotonic()))
                except subprocess.TimeoutExpired:
                    proc.kill()
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
        shutdown_error = None
        if reject_data_crashes:
            # Earlier bind-collision attempts may have exited intentionally;
            # inspect the current incarnation of each serving data node.
            crashed = {
                node_id: proc.returncode
                for node_id, proc in self.data_proc_by_node_id.items()
                if proc.returncode not in (0, -signal.SIGKILL)
            }
            if crashed:
                shutdown_error = (
                    f"data processes crashed during teardown: {crashed}\n"
                    f"{self.debug_logs()}"
                )
                test_failed = True
                self.preserve_failure_diagnostics()
        for handle in self.log_files:
            if not handle.closed:
                handle.close()
        if not maybe_preserve_tempdir(self.tempdir, failed=test_failed):
            self.tempdir.cleanup()
        if shutdown_error is not None:
            raise AssertionError(shutdown_error)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_scaling_catalog_profiles_use_only_the_provisioned_public_id(
    tmp_path: Path, monkeypatch, backend
):
    # Exercise both provision and recovery without starting a process.
    class Reservations:
        ports = iter(range(41000, 41006))

        def reserve(self):
            return next(self.ports)

        def handoff_to(self, ports, start):
            pass

        def close(self):
            pass

    monkeypatch.setitem(globals(), "LoopbackPortReservations", lambda _: Reservations())
    monkeypatch.setattr(MultiNodeScalingCluster, "_start", lambda self: None)
    cluster = MultiNodeScalingCluster(
        "antfly", backend=backend, initial_data_node_count=0, root_parent=tmp_path
    )
    try:
        provisioned = cluster.catalog_incarnation
        observed = "f" * 32
        cluster._raft_incarnation = observed
        for node, recover in ((1, False), (2, False), (1, True)):
            cluster._start_metadata_node(node - 1, recover=recover)
            path = cluster.root / f"metadata-{node}-quepaxa.json"
            if backend == "raft":
                assert provisioned is None and cluster.catalog_incarnation == observed
                assert not path.exists()
                continue
            profile = json.loads(path.read_bytes())
            assert cluster.catalog_incarnation == provisioned == profile["incarnation"]
            assert uuid.UUID(hex=provisioned).version == 4
            assert profile["mode"] == ("recover" if recover else "provision")
            assert (
                cluster.process_env["ANTFLY_QUEPAXA_PEER_KEY"] not in path.read_text()
            )
    finally:
        cluster.stop()


def test_scaling_cluster_retries_data_node_after_bind_collision(tmp_path: Path):
    class StubReservations:
        def __init__(self) -> None:
            self.ports = iter((40003, 41001, 41001, 41002))
            self.released: list[int] = []

        def reserve(self) -> int:
            return next(self.ports)

        def release(self, *ports: int) -> None:
            self.released.extend(ports)

        def reserve_excluding(self, excluded: set[int]) -> int:
            while True:
                port = self.reserve()
                if port not in excluded:
                    return port
                self.release(port)

    node = {"id": 103, "store_id": 103, "api_port": 40001, "raft_port": 40002}
    log_path = tmp_path / "data-103.log"
    log_path.write_text(
        "antfly data: listen address is already in use (error.AddressInUse)\n",
        encoding="utf-8",
    )
    log = log_path.open("a", encoding="utf-8")
    cluster = object.__new__(MultiNodeScalingCluster)
    cluster.data_start_attempts = {103: 1}
    cluster.data_log_handles = {103: log}
    cluster.data_log_paths = {103: log_path}
    cluster.port_reservations = StubReservations()
    cluster.metadata_nodes = [{"id": 1, "api_port": 30001, "raft_port": 30002}]
    cluster.data_nodes = [
        node,
        {"id": 104, "store_id": 104, "api_port": 40003, "raft_port": 40004},
    ]
    restarted: list[dict[str, int]] = []
    cluster._start_data_node = lambda retry_node: restarted.append(dict(retry_node))  # type: ignore[method-assign]

    try:
        assert cluster._retry_data_node_after_bind_collision(node) is True
    finally:
        log.close()

    assert node["api_port"] == 41001
    assert node["raft_port"] == 41002
    assert cluster.port_reservations.released == [40003, 41001]
    assert restarted == [node]


@pytest.fixture
def multi_node_scaling_cluster(
    request: pytest.FixtureRequest,
) -> MultiNodeScalingCluster:
    cluster = MultiNodeScalingCluster(_scaling_antfly_binary())
    try:
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
        cluster.stop(test_failed=bool(report and report.failed))


@pytest.fixture
def compact_scaling_cluster(request: pytest.FixtureRequest) -> MultiNodeScalingCluster:
    cluster = MultiNodeScalingCluster(
        _scaling_antfly_binary(), initial_data_node_count=3
    )
    try:
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
        cluster.stop(test_failed=bool(report and report.failed))


def _replicated_scaling_cluster(
    request: pytest.FixtureRequest,
    backend: str,
    initial_data_node_count: int,
    *,
    max_shard_size_bytes: int = 0,
    manual_merges: bool = False,
) -> Iterator[MultiNodeScalingCluster]:
    if backend == "quepaxa" and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1":
        pytest.skip("set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification")
    metadata = os.environ.get("ANTFLY_E2E_METADATA_BIN")
    data = os.environ.get("ANTFLY_E2E_DATA_BIN")
    cluster = MultiNodeScalingCluster(
        "antfly" if metadata and data else _scaling_antfly_binary(),
        backend=backend,
        initial_data_node_count=initial_data_node_count,
        replication_factor=3,
        max_shard_size_bytes=max_shard_size_bytes,
        manual_merges=manual_merges,
        metadata_binary=resolve_binary_path(metadata) if metadata else None,
        data_binary=resolve_binary_path(data) if data else None,
    )
    try:
        cluster.enroll_topology_voters(cluster.data_nodes)
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
        cluster.stop(test_failed=bool(report and report.failed))


@pytest.fixture(params=["raft", "quepaxa"])
def drain_scaling_cluster(
    request: pytest.FixtureRequest,
) -> Iterator[MultiNodeScalingCluster]:
    yield from _replicated_scaling_cluster(request, request.param, 3)


@pytest.fixture(
    params=["raft", "quepaxa", "raft-cold-metadata", "quepaxa-cold-metadata"]
)
def scale_out_scaling_cluster(
    request: pytest.FixtureRequest,
) -> Iterator[tuple[MultiNodeScalingCluster, bool]]:
    backend, suffix, _ = request.param.partition("-cold-metadata")
    cold = bool(suffix)
    for cluster in _replicated_scaling_cluster(request, backend, 3):
        yield cluster, cold


@pytest.fixture(params=["raft", "quepaxa"])
def forced_scan_cluster(
    request: pytest.FixtureRequest,
) -> Iterator[MultiNodeScalingCluster]:
    yield from _replicated_scaling_cluster(
        request, request.param, 3, max_shard_size_bytes=64 * 1024 * 1024
    )


@pytest.fixture(params=["raft", "quepaxa"])
def manual_merge_cluster(
    request: pytest.FixtureRequest,
) -> Iterator[MultiNodeScalingCluster]:
    yield from _replicated_scaling_cluster(
        request,
        request.param,
        3,
        max_shard_size_bytes=64 * 1024 * 1024,
        manual_merges=True,
    )


@pytest.fixture(params=["single", "raft", "quepaxa"])
def split_scaling_cluster(
    request: pytest.FixtureRequest,
) -> Iterator[MultiNodeScalingCluster]:
    if request.param != "single":
        yield from _replicated_scaling_cluster(
            request, request.param, 3, max_shard_size_bytes=512
        )
        return
    cluster = MultiNodeScalingCluster(
        _scaling_antfly_binary(),
        initial_data_node_count=5,
        max_shard_size_bytes=512,
    )
    try:
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
        cluster.stop(test_failed=bool(report and report.failed))


def _scaling_antfly_binary() -> str:
    binary = os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
    resolved = Path(binary).expanduser().resolve()
    if resolved.name != "antfly":
        pytest.skip("multi-node scaling e2e requires the antfly binary")
    if not resolved.exists():
        pytest.skip(f"antfly binary not built: {resolved}")
    return str(resolved)


def _table_group_ids(
    cluster: MultiNodeScalingCluster, table_name: str
) -> set[int] | None:
    return _table_group_ids_from_snapshot(cluster.metadata_snapshot(), table_name)


def _table_group_ids_from_snapshot(
    snapshot: dict[str, Any], table_name: str
) -> set[int] | None:
    table_id = None
    for table in snapshot.get("tables", []):
        if (
            isinstance(table, dict)
            and table.get("logical_name", table.get("name")) == table_name
        ):
            table_id = int(table["table_id"])
            break
    if table_id is None:
        return None
    group_ids = {
        int(record["group_id"])
        for record in snapshot.get("ranges", [])
        if isinstance(record, dict) and int(record.get("table_id", 0)) == table_id
    }
    return group_ids if group_ids else None


def _oversized_table_group_ids(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    max_shard_size_bytes: int,
) -> set[int] | None:
    snapshot = cluster.metadata_snapshot()
    table_id = next(
        (
            int(table["table_id"])
            for table in snapshot.get("tables", [])
            if isinstance(table, dict)
            and table.get("logical_name", table.get("name")) == table_name
        ),
        None,
    )
    if table_id is None:
        return None

    table_group_ids = {
        int(record["group_id"])
        for record in snapshot.get("ranges", [])
        if isinstance(record, dict) and int(record.get("table_id", 0)) == table_id
    }
    oversized_group_ids = {
        int(status["group_id"])
        for status in snapshot.get("merged_group_statuses", [])
        if isinstance(status, dict)
        and int(status.get("group_id", 0)) in table_group_ids
        and (
            status.get("leader_known") is True
            if cluster.backend == "raft"
            else int(status.get("healthy_voter_reports", 0))
            >= cluster.replication_factor
        )
        and status.get("disk_bytes_known") is True
        and int(status.get("disk_bytes", 0)) > max_shard_size_bytes
    }
    return oversized_group_ids if oversized_group_ids else None


def _placed_nodes_for_groups(
    cluster: MultiNodeScalingCluster, group_ids: set[int]
) -> set[int]:
    return _placed_nodes_for_groups_from_snapshot(
        cluster.metadata_snapshot(), group_ids
    )


def _placed_nodes_for_groups_from_snapshot(
    snapshot: dict[str, Any], group_ids: set[int]
) -> set[int]:
    return {
        int(intent["record"]["local_node_id"])
        for intent in snapshot.get("placement_intents", [])
        if isinstance(intent, dict)
        and isinstance(intent.get("record"), dict)
        and int(intent["record"].get("group_id", 0)) in group_ids
    }


def _all_metadata_snapshots(
    cluster: MultiNodeScalingCluster,
    indices: tuple[int, ...] | None = None,
) -> list[dict[str, Any]] | None:
    try:
        return [
            cluster.metadata_snapshot_from(index, annotate_names=False)
            for index in (
                range(len(cluster.metadata_urls)) if indices is None else indices
            )
        ]
    except (AssertionError, requests.RequestException, ValueError):
        return None


def _table_write_route_diagnostic(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    *,
    min_group_count: int,
) -> dict[str, Any]:
    snapshot = cluster.metadata_snapshot()
    table_id: int | None = None
    for table in snapshot.get("tables", []):
        if (
            isinstance(table, dict)
            and table.get("logical_name", table.get("name")) == table_name
        ):
            table_id = int(table.get("table_id", 0))
            break
    if table_id is None:
        return {
            "table_name": table_name,
            "table_found": False,
            "min_group_count": min_group_count,
            "projected_tables": [
                table.get("name")
                for table in snapshot.get("tables", [])
                if isinstance(table, dict)
            ],
        }

    group_ids = sorted(
        int(record.get("group_id", 0))
        for record in snapshot.get("ranges", [])
        if isinstance(record, dict) and int(record.get("table_id", 0)) == table_id
    )
    leader_store_by_group: dict[int, int] = {}
    group_statuses: dict[int, dict[str, Any]] = {}
    for status in snapshot.get("merged_group_statuses", []):
        if not isinstance(status, dict):
            continue
        group_id = int(status.get("group_id", 0))
        if group_id not in group_ids:
            continue
        group_statuses[group_id] = {
            "leader_known": bool(status.get("leader_known", False)),
            "leader_store_id": int(status.get("leader_store_id", 0)),
            "voter_count_known": bool(status.get("voter_count_known", False)),
            "voter_count": int(status.get("voter_count", 0)),
            "healthy_voter_reports": int(status.get("healthy_voter_reports", 0)),
            "updated_at_millis": int(status.get("updated_at_millis", 0)),
        }
        leader_store_id = int(status.get("leader_store_id", 0))
        if leader_store_id != 0:
            leader_store_by_group[group_id] = leader_store_id

    placed_nodes_by_group: dict[int, list[int]] = {
        group_id: [] for group_id in group_ids
    }
    for intent in snapshot.get("placement_intents", []):
        if not isinstance(intent, dict) or not isinstance(intent.get("record"), dict):
            continue
        group_id = int(intent["record"].get("group_id", 0))
        if group_id not in placed_nodes_by_group:
            continue
        placed_nodes_by_group[group_id].append(
            int(intent["record"].get("local_node_id", 0))
        )
    for nodes in placed_nodes_by_group.values():
        nodes.sort()

    return {
        "table_name": table_name,
        "table_found": True,
        "table_id": table_id,
        "min_group_count": min_group_count,
        "group_count": len(group_ids),
        "group_ids": group_ids,
        "missing_group_count": max(0, min_group_count - len(group_ids)),
        "missing_leader_group_ids": [
            group_id for group_id in group_ids if group_id not in leader_store_by_group
        ],
        "leader_store_by_group": leader_store_by_group,
        "group_statuses": group_statuses,
        "placed_nodes_by_group": placed_nodes_by_group,
    }


def _lookup_from_any_data_node(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    key: str,
    expected: dict[str, Any],
    *,
    consistency: str | None = None,
) -> dict[str, Any] | None:
    for api_url in cluster.live_data_api_urls:
        try:
            response = requests.get(
                f"{api_url}{lookup_key_path(table_name, key)}",
                params={"consistency": consistency} if consistency else None,
                timeout=10,
            )
        except requests.RequestException:
            continue
        if not response.ok:
            continue
        payload = response.json()
        if payload == expected:
            return payload
    return None


def _insert_docs(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    docs: dict[str, dict[str, Any]],
    *,
    min_group_count: int = 1,
) -> None:
    last_error: str | None = None

    def route_ready() -> str | None:
        try:
            api_urls = _data_api_urls_for_table(
                cluster,
                table_name,
                require_all_group_leaders=cluster.backend == "raft",
                min_group_count=min_group_count,
            )
        except (AssertionError, requests.RequestException, ValueError):
            return None
        for api_url in api_urls:
            if wait_for_server(api_url, timeout=1.0):
                return api_url
        return None

    api_url = wait_until(
        route_ready, timeout_s=MULTI_SHARD_WRITE_ROUTE_TIMEOUT_S, interval_s=0.5
    )
    assert api_url is not None, (
        f"table {table_name} never exposed a live write endpoint before seed batch\n"
        f"route readiness: {json.dumps(_table_write_route_diagnostic(cluster, table_name, min_group_count=min_group_count), indent=2, sort_keys=True)}\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot_diagnostic()}\n"
        f"{cluster.debug_logs()}"
    )

    def post_once() -> bool | None:
        nonlocal api_url, last_error
        next_api_url = route_ready()
        if next_api_url is None:
            last_error = "no live write route"
            return None
        api_url = next_api_url
        try:
            response = requests.post(
                f"{api_url}/tables/{table_name}/batch",
                json={"inserts": docs, "sync_level": "write"},
                timeout=30,
            )
        except requests.RequestException as exc:
            last_error = repr(exc)
            return None
        if response.ok:
            return True
        last_error = f"{response.status_code}: {response.text}"
        if response.status_code in {429, 500, 503}:
            return None
        assert response.ok, f"{last_error}\n{cluster.debug_logs()}"
        return None

    inserted = wait_until(post_once, timeout_s=90.0, interval_s=0.5)
    assert inserted is True, (
        f"failed to insert seed docs for {table_name}: {last_error}\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )


def _data_api_url_for_table(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    *,
    require_all_group_leaders: bool = False,
    min_group_count: int = 1,
) -> str | None:
    urls = _data_api_urls_for_table(
        cluster,
        table_name,
        require_all_group_leaders=require_all_group_leaders,
        min_group_count=min_group_count,
    )
    return urls[0] if urls else None


def _data_api_urls_for_table(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    *,
    require_all_group_leaders: bool = False,
    min_group_count: int = 1,
) -> list[str]:
    snapshot = cluster.metadata_snapshot()
    table_id: int | None = None
    for table in snapshot.get("tables", []):
        if (
            isinstance(table, dict)
            and table.get("logical_name", table.get("name")) == table_name
        ):
            table_id = int(table.get("table_id", 0))
            break
    if table_id is None:
        return []
    group_ids: list[int] = []
    for table_range in snapshot.get("ranges", []):
        if (
            isinstance(table_range, dict)
            and int(table_range.get("table_id", 0)) == table_id
        ):
            group_ids.append(int(table_range.get("group_id", 0)))
    if len(group_ids) < min_group_count:
        return []
    group_ids.sort()

    leader_store_by_group: dict[int, int] = {}
    for status in snapshot.get("merged_group_statuses", []):
        if not isinstance(status, dict):
            continue
        group_id = int(status.get("group_id", 0))
        if group_id not in group_ids:
            continue
        raw_leader = int(status.get("leader_store_id", 0))
        if raw_leader != 0:
            leader_store_by_group[group_id] = raw_leader
    if require_all_group_leaders and any(
        group_id not in leader_store_by_group for group_id in group_ids
    ):
        return []

    urls: list[str] = []
    seen: set[str] = set()

    def append_node_url(node_id: int) -> None:
        for node in cluster.data_nodes:
            if int(node["id"]) != node_id:
                continue
            url = cluster.data_api_url_for_node(node)
            if url not in seen:
                seen.add(url)
                urls.append(url)
            return

    store_node_by_id = {
        int(store.get("store_id", 0)): int(store.get("node_id", 0))
        for store in snapshot.get("stores", [])
        if isinstance(store, dict)
    }
    for group_id in group_ids:
        leader_store_id = leader_store_by_group.get(group_id)
        if leader_store_id is not None:
            append_node_url(store_node_by_id.get(leader_store_id, 0))
    if urls:
        return urls

    group_id = group_ids[0]
    placed_node_ids = {
        int(intent.get("record", {}).get("local_node_id", 0))
        for intent in snapshot.get("placement_intents", [])
        if isinstance(intent, dict)
        and int(intent.get("record", {}).get("group_id", 0)) == group_id
    }
    for node in cluster.data_nodes:
        if int(node["id"]) in placed_node_ids:
            append_node_url(int(node["id"]))
    return urls


def _assert_docs_readable(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    docs: dict[str, dict[str, Any]],
    *,
    timeout_s: float = 60.0,
    consistency: str | None = None,
) -> None:
    for key, expected in docs.items():
        lookup = wait_until(
            lambda: _lookup_from_any_data_node(
                cluster, table_name, key, expected, consistency=consistency
            ),
            timeout_s=timeout_s,
            interval_s=0.5,
        )
        assert lookup == expected, (
            f"lookup did not converge for {key}\n"
            f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
            f"snapshot: {cluster.metadata_snapshot()}\n"
            f"{cluster.debug_logs()}"
        )


def _wait_for_group_count(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    *,
    min_count: int,
    timeout_s: float = 60.0,
) -> set[int]:
    group_ids = wait_until(
        lambda: (
            groups
            if (groups := _table_group_ids(cluster, table_name)) is not None
            and len(groups) >= min_count
            else None
        ),
        timeout_s=timeout_s,
        interval_s=0.5,
    )
    assert group_ids is not None, (
        f"table {table_name} did not reach {min_count} groups\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )
    return group_ids


def _wait_node_owns_group(
    cluster: MultiNodeScalingCluster,
    table_name: str,
    node_id: int,
    *,
    timeout_s: float = 90.0,
    active_reallocation_poll_interval_s: float = 0.5,
) -> tuple[dict[str, Any] | None, str | None]:
    deadline = time.monotonic() + timeout_s

    def snapshot_owns_group(snapshot: dict[str, Any]) -> bool:
        group_ids = _table_group_ids_from_snapshot(snapshot, table_name)
        return bool(
            group_ids
            and node_id in _placed_nodes_for_groups_from_snapshot(snapshot, group_ids)
        )

    def active_reallocation_request_id(snapshot: dict[str, Any]) -> str | None:
        request = snapshot.get("reallocation_request")
        if not isinstance(request, dict):
            return None
        request_id = request.get("request_id")
        if request_id in (None, 0, "", "0"):
            return None
        return str(request_id)

    def placement_or_active_reallocation() -> dict[str, Any] | None:
        try:
            snapshot = cluster.metadata_snapshot()
        except (AssertionError, requests.RequestException):
            return None
        if (
            snapshot_owns_group(snapshot)
            or active_reallocation_request_id(snapshot) is not None
        ):
            return snapshot
        return None

    def owns_group() -> dict[str, Any] | None:
        try:
            snapshot = cluster.metadata_snapshot()
        except (AssertionError, requests.RequestException):
            return None
        return snapshot if snapshot_owns_group(snapshot) else None

    submission_error: str | None = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return None, submission_error

        observed, error = _submit_metadata_mutation_if_unobserved(
            observe=placement_or_active_reallocation,
            # Active requests coalesce at Raft apply. Retry only proven
            # non-admissions, and avoid even proposing while another actor's
            # generation is visible.
            submit=cluster.trigger_reallocate_once,
            not_admitted_retry_timeout_s=min(
                METADATA_MUTATION_NOT_ADMITTED_RETRY_TIMEOUT_S,
                remaining,
            ),
        )
        if error is not None:
            submission_error = error
        if observed is None:
            if error is not None:
                # A lost response has an unknown outcome, so all remaining
                # work must be read-only convergence. A successful response,
                # however, proves that generation was admitted. If it already
                # completed without the desired placement, the next outer
                # observation may safely establish a successor generation.
                remaining = max(0.0, deadline - time.monotonic())
                return (
                    wait_until(owns_group, timeout_s=remaining, interval_s=0.5),
                    submission_error,
                )
            continue
        if snapshot_owns_group(observed):
            return observed, submission_error

        # Another actor already owns the current reallocation generation. Do
        # not replace it. Wait for that generation (and any successor) to
        # finish; only an observed empty slot permits the outer loop to submit.
        assert active_reallocation_request_id(observed) is not None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return None, submission_error
            time.sleep(min(active_reallocation_poll_interval_s, remaining))
            try:
                observed = cluster.metadata_snapshot()
            except (AssertionError, requests.RequestException):
                continue
            if snapshot_owns_group(observed):
                return observed, submission_error
            successor_request_id = active_reallocation_request_id(observed)
            if successor_request_id is None:
                break


def _wait_node_drained_for_groups(
    cluster: MultiNodeScalingCluster,
    node_id: int,
    group_ids: set[int],
    *,
    timeout_s: float = 90.0,
) -> dict[str, Any] | None:
    def drained_and_replaced() -> dict[str, Any] | None:
        snapshots = _all_metadata_snapshots(cluster)
        if snapshots is None:
            return None
        for snapshot in snapshots:
            stores = [
                store for store in snapshot.get("stores", []) if isinstance(store, dict)
            ]
            drained_store = next(
                (store for store in stores if int(store.get("node_id", 0)) == node_id),
                None,
            )
            if (
                drained_store is not None
                and drained_store.get("drain_requested") is not True
            ):
                return None
            for intent in snapshot.get("placement_intents", []):
                if not isinstance(intent, dict) or not isinstance(
                    intent.get("record"), dict
                ):
                    continue
                record = intent["record"]
                if int(record.get("group_id", 0)) not in group_ids:
                    continue
                if int(record.get("local_node_id", 0)) != node_id:
                    continue
                # Both states are excluded from request routing. `retiring`
                # is the later, safer phase: the survivor set is latched and
                # the local replica is completing leader transfer/removal.
                if intent.get("serving_state") in {"draining", "retiring"}:
                    continue
                return None
        return snapshots[0]

    return wait_until(drained_and_replaced, timeout_s=timeout_s, interval_s=0.5)


def _wait_node_shutdown_phase(
    cluster: MultiNodeScalingCluster,
    node_id: int,
    phase: str,
    *,
    timeout_s: float = 60.0,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    last_status: dict[str, Any] | None = None

    def status_matches() -> dict[str, Any] | None:
        nonlocal last_status
        try:
            response = requests.get(
                f"{cluster.metadata_urls[0]}/internal/v1/nodes/{node_id}/shutdown",
                headers=internal_service_headers(),
                timeout=10,
            )
            response.raise_for_status()
            payload = response.json()
        except (AssertionError, requests.RequestException, ValueError):
            return None
        if not isinstance(payload, dict):
            return None
        last_status = payload
        if payload.get("phase") != phase:
            return None
        return payload

    matched = wait_until(status_matches, timeout_s=timeout_s, interval_s=0.5)
    return matched, last_status


def test_multinode_cluster_uses_configured_multi_metadata_discovery_and_data_raft_urls(
    multi_node_scaling_cluster: MultiNodeScalingCluster,
) -> None:
    cluster = multi_node_scaling_cluster
    snapshot = cluster.wait_for_all_data_nodes_registered(timeout_s=1.0)
    assert snapshot is not None, (
        "data nodes did not register on all metadata APIs\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"{cluster.debug_logs()}"
    )

    table_name = f"split_multi_{time.time_ns()}"
    cluster.create_table(table_name, num_shards=5)

    def placed_across_data_nodes() -> dict[str, Any] | None:
        try:
            group_ids = _table_group_ids(cluster, table_name)
        except (AssertionError, requests.RequestException):
            return None
        if group_ids is None or len(group_ids) < 5:
            return None
        placed_nodes = _placed_nodes_for_groups(cluster, group_ids)
        if len(placed_nodes) < 5:
            return None
        return cluster.metadata_snapshot()

    placed = wait_until(placed_across_data_nodes, timeout_s=60.0, interval_s=0.5)
    assert placed is not None, (
        "table shards were not placed across all five data nodes\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )


def test_autoscaling_drains_data_node_and_replaces_placements(
    multi_node_scaling_cluster: MultiNodeScalingCluster,
) -> None:
    cluster = multi_node_scaling_cluster
    table_name = f"split_drain_{time.time_ns()}"
    cluster.create_table(table_name, num_shards=5)

    docs = {f"doc-{i:02d}": {"title": f"doc {i}", "rank": i} for i in range(10)}
    _insert_docs(cluster, table_name, docs, min_group_count=5)

    group_ids = wait_until(
        lambda: _table_group_ids(cluster, table_name), timeout_s=60.0, interval_s=0.5
    )
    assert group_ids is not None and len(group_ids) >= 5, (
        "table groups were not created before node drain\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )

    initial_nodes = wait_until(
        lambda: (
            nodes
            if len(nodes := _placed_nodes_for_groups(cluster, group_ids)) >= 5
            else None
        ),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert initial_nodes is not None, (
        "table groups were not placed before node drain\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )
    node_to_drain = sorted(initial_nodes)[0]
    cluster.request_node_shutdown(node_to_drain)

    drained = _wait_node_drained_for_groups(
        cluster, node_to_drain, group_ids, timeout_s=90.0
    )
    assert drained is not None, (
        "drained data node still owned table placements\n"
        f"node_to_drain: {node_to_drain}\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )

    for key, expected in docs.items():
        lookup = wait_until(
            lambda: _lookup_from_any_data_node(cluster, table_name, key, expected),
            timeout_s=60.0,
            interval_s=0.5,
        )
        assert lookup == expected, (
            f"post-drain lookup did not converge for {key}\n"
            f"node_to_drain: {node_to_drain}\n"
            f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
            f"snapshot: {cluster.metadata_snapshot()}\n"
            f"{cluster.debug_logs()}"
        )


def test_autoscaling_adds_data_node_and_assigns_placements(
    scale_out_scaling_cluster: tuple[MultiNodeScalingCluster, bool],
) -> None:
    cluster, cold_metadata = scale_out_scaling_cluster
    table_name = f"scale_add_{time.time_ns()}"
    cluster.create_table(table_name, num_shards=8)

    initial_groups = _wait_for_group_count(cluster, table_name, min_count=8)
    ranges = [
        row
        for row in cluster.metadata_snapshot()["ranges"]
        if int(row["group_id"]) in initial_groups
    ]
    docs = {
        f"{row['start_key']}0-scale-out": {"shard": row["start_key"]} for row in ranges
    }
    assert len(docs) == 8, ranges
    _insert_docs(cluster, table_name, docs, min_group_count=8)
    initial_nodes = wait_until(
        lambda: (
            nodes
            if len(nodes := _placed_nodes_for_groups(cluster, initial_groups)) >= 3
            else None
        ),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert initial_nodes is not None, (
        "initial table groups were not placed before adding a data node\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )

    new_node = cluster.add_data_node()
    live_metadata = None
    crashed_owner = None
    if cold_metadata:
        # Prevent the shard handoff from finishing before the metadata crash.
        paused = []
        owner_process = None
        try:
            metadata_indices = tuple(range(len(cluster.metadata_procs)))
            for process in cluster.data_procs:
                process.send_signal(signal.SIGSTOP)
                paused.append(process)

            if cluster.backend == "quepaxa":
                paths = [
                    cluster.root / f"metadata-{node['id']}.log"
                    for node in cluster.metadata_nodes
                ]
                crashed_owner = wait_until(
                    lambda: quepaxa_metadata_worker(paths, cluster.metadata_procs),
                    timeout_s=15,
                    ready_when=lambda owner: owner is not None,
                )
                assert crashed_owner is not None, cluster.debug_logs()
                live_metadata = tuple(
                    index for index in metadata_indices if index != crashed_owner
                )
                owner_process = cluster.metadata_procs[crashed_owner]
                owner_process.send_signal(signal.SIGSTOP)
                _metadata_mutation_once(
                    [cluster.metadata_urls[index] for index in live_metadata],
                    "POST",
                    "/internal/v1/reallocate",
                    operation="trigger reallocation with its worker paused",
                )
            else:
                # Raft admission probes the configured members for protocol
                # support before ordering the request.
                cluster.trigger_reallocate()

            def reallocation_state(indices: tuple[int, ...] | None):
                snapshots = _all_metadata_snapshots(cluster, indices)
                if not snapshots:
                    return None
                requests = [
                    snapshot.get("reallocation_request") for snapshot in snapshots
                ]
                if requests[0] and all(item == requests[0] for item in requests):
                    return "request", requests[0]
                if cluster.backend == "raft" and not any(requests):
                    # Raft can retire the request after publishing the new
                    # placements, even while the data voters are paused.
                    placements = [
                        {
                            int(intent["record"]["group_id"]): intent["record"]
                            for intent in snapshot["placement_intents"]
                            if int(intent["record"]["group_id"]) in initial_groups
                            and int(intent["record"]["local_node_id"]) == new_node["id"]
                        }
                        for snapshot in snapshots
                    ]
                    if placements[0] and all(
                        item == placements[0] for item in placements
                    ):
                        return "placements", placements[0]
                return None

            admitted = wait_until(
                lambda: reallocation_state(live_metadata), timeout_s=30, interval_s=0.25
            )
            assert admitted is not None, cluster.debug_logs()
            if cluster.backend == "raft":
                leader_id = wait_until(
                    lambda: metadata_quorum_leader_id(
                        [entry.get("status") for entry in cluster.metadata_statuses()],
                        cluster_size=len(metadata_indices),
                    ),
                    timeout_s=15,
                )
                assert leader_id is not None, cluster.debug_logs()
                crashed_owner = next(
                    index
                    for index, node in enumerate(cluster.metadata_nodes)
                    if int(node["id"]) == leader_id
                )
                live_metadata = tuple(
                    index for index in metadata_indices if index != crashed_owner
                )

            for process in cluster.metadata_procs:
                process.kill()
            for process in cluster.metadata_procs:
                process.wait(timeout=10)
            assert live_metadata is not None
            cluster.recover_metadata_nodes(live_metadata)

            def recovered_reallocation():
                recovered = reallocation_state(live_metadata)
                if recovered == admitted:
                    return recovered
                if (
                    cluster.backend == "raft"
                    and admitted[0] == "request"
                    and recovered is not None
                    and recovered[0] == "placements"
                ):
                    return recovered
                return None

            assert wait_until(recovered_reallocation, timeout_s=30, interval_s=0.25), (
                cluster.debug_logs()
            )
        finally:
            if owner_process is not None and owner_process.poll() is None:
                owner_process.send_signal(signal.SIGCONT)
            for process in paused:
                process.send_signal(signal.SIGCONT)
    else:
        assigned, reallocation_error = _wait_node_owns_group(
            cluster, table_name, int(new_node["id"])
        )
        assert assigned is not None, (
            "added data node did not receive any table placement\n"
            f"new_node: {new_node['id']}\n"
            f"reallocation submission error: {reallocation_error}\n"
            f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
            f"snapshot: {cluster.metadata_snapshot()}\n"
            f"{cluster.debug_logs()}"
        )

    def serving_after_reallocation() -> dict[int, set[int]] | None:
        snapshots = _all_metadata_snapshots(cluster, live_metadata)
        if not snapshots or any(
            snapshot.get("reallocation_request") for snapshot in snapshots
        ):
            return None
        rosters = []
        for snapshot in snapshots:
            roster: dict[int, set[int]] = {group: set() for group in initial_groups}
            for intent in snapshot["placement_intents"]:
                record = intent["record"]
                group = int(record["group_id"])
                if group in roster and intent["serving_state"] == "serving":
                    roster[group].add(int(record["local_node_id"]))
            rosters.append(roster)
        first = rosters[0]
        if any(roster != first for roster in rosters[1:]) or any(
            len(nodes) != 3 for nodes in first.values()
        ):
            return None
        counts = Counter(node for nodes in first.values() for node in nodes)
        if counts[int(new_node["id"])] == 0:
            return None
        if cluster.backend == "quepaxa" and (
            len(counts) != 4 or max(counts.values()) - min(counts.values()) > 1
        ):
            return None
        return first

    settled = wait_until(serving_after_reallocation, timeout_s=120, interval_s=0.5)
    assert settled, (cluster.metadata_snapshot_diagnostic(), cluster.debug_logs())
    _assert_docs_readable(cluster, table_name, docs, consistency="read_index")
    updates = {
        key: {**document, "after_scale_out": True} for key, document in docs.items()
    }
    _insert_docs(cluster, table_name, updates, min_group_count=8)
    _assert_docs_readable(cluster, table_name, updates, consistency="read_index")
    if crashed_owner is not None:
        assert cluster.metadata_procs[crashed_owner].poll() is not None
        cluster.recover_metadata_nodes((crashed_owner,))
        live_metadata = None
        assert wait_until(serving_after_reallocation, timeout_s=30) == settled
    if cluster.backend == "quepaxa":
        cluster.trigger_reallocate()
        assert wait_until(serving_after_reallocation, timeout_s=30) == settled


def test_autoscaling_drains_stops_and_finalizes_data_node_without_losing_reads(
    drain_scaling_cluster: MultiNodeScalingCluster,
) -> None:
    cluster = drain_scaling_cluster
    table_name = f"scale_stop_{time.time_ns()}"
    cluster.create_table(table_name, num_shards=5)
    timings = _ScalingPhaseTimings(f"{cluster.backend}_{table_name}")
    group_ids = _wait_for_group_count(cluster, table_name, min_count=5)
    ranges = [
        record
        for record in cluster.metadata_snapshot()["ranges"]
        if int(record["group_id"]) in group_ids
    ]
    assert len(ranges) == 5, ranges

    def docs_in_every_range(phase: str) -> dict[str, dict[str, Any]]:
        docs = {}
        for record in ranges:
            key = f"{record['start_key']}0-{phase}"
            assert record["end_key"] is None or key < record["end_key"], record
            docs[key] = {"phase": phase, "range": record["start_key"]}
        return docs

    docs = docs_in_every_range("before-drain")
    _insert_docs(cluster, table_name, docs, min_group_count=5)

    def serving_rosters(snapshot: dict[str, Any]) -> dict[int, set[int]]:
        rosters: dict[int, set[int]] = {group: set() for group in group_ids}
        for placement in snapshot["placement_intents"]:
            record = placement["record"]
            group = int(record["group_id"])
            if group in rosters and placement["serving_state"] == "serving":
                assert (record["bootstrap_mode"] == "quepaxa_genesis") == (
                    cluster.backend == "quepaxa"
                ), placement
                rosters[group].add(int(record["local_node_id"]))
        return rosters

    def initial_rosters() -> dict[int, set[int]] | None:
        rosters = serving_rosters(cluster.metadata_snapshot())
        return rosters if all(len(nodes) == 3 for nodes in rosters.values()) else None

    before = wait_until(initial_rosters, timeout_s=60.0, interval_s=0.5)
    assert before is not None, (
        "table groups were not placed before node stop\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )

    # Place the table before admitting a spare. Both backends start with
    # all five shards on the same three stores and replace a voter in
    # every shard with the newly admitted store.
    original_nodes = {int(node["id"]) for node in cluster.data_nodes}
    assert all(voters == original_nodes for voters in before.values()), before
    replacement = int(cluster.add_data_node()["id"])
    assert serving_rosters(cluster.metadata_snapshot()) == before
    node_to_stop = max(original_nodes)
    phase_started = time.monotonic()
    cluster.request_node_shutdown(node_to_stop)
    timings.record("drain_observed_by_all_metadata_voters", phase_started)
    drained = _wait_node_drained_for_groups(cluster, node_to_stop, group_ids)
    assert drained is not None, (
        "drained node still owned table placements before stop\n"
        f"node_to_stop: {node_to_stop}\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )
    timings.record("retiring_voter_removed_from_routes", phase_started)
    complete, complete_status = _wait_node_shutdown_phase(
        cluster, node_to_stop, "complete"
    )
    assert complete is not None and complete.get("safe_to_terminate") is True, (
        "node shutdown never became safe to terminate\n"
        f"node_to_stop: {node_to_stop}\n"
        f"last shutdown status: {complete_status}\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )
    timings.record(
        "drain_requested_to_safe_to_terminate",
        phase_started,
        affected_shards=len(group_ids),
    )

    cluster.stop_data_node(node_to_stop)
    cluster.finalize_node_shutdown(node_to_stop)
    finalized, finalized_status = _wait_node_shutdown_phase(
        cluster, node_to_stop, "not_found"
    )
    assert finalized is not None and finalized.get("safe_to_terminate") is True, (
        "finalized node still appeared as shutdown debt\n"
        f"node_to_stop: {node_to_stop}\n"
        f"last shutdown status: {finalized_status}\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )

    remaining_nodes = (original_nodes - {node_to_stop}) | {replacement}

    def replicated_after_removal(indices: tuple[int, ...] | None = None) -> bool:
        snapshots = _all_metadata_snapshots(cluster, indices)
        if snapshots is None:
            return False
        for snapshot in snapshots:
            if any(
                int(entry["node_id"]) == node_to_stop
                for entry in (*snapshot["nodes"], *snapshot["stores"])
            ):
                return False
            if any(
                int(intent["record"]["local_node_id"]) == node_to_stop
                for intent in snapshot["placement_intents"]
            ):
                return False
        rosters = [serving_rosters(snapshot) for snapshot in snapshots]
        return all(roster == rosters[0] for roster in rosters) and all(
            nodes == remaining_nodes for nodes in rosters[0].values()
        )

    assert wait_until(replicated_after_removal, timeout_s=60.0, interval_s=0.5), (
        cluster.debug_logs()
    )
    _assert_docs_readable(cluster, table_name, docs, consistency="read_index")

    # Recover the finalized removal and acknowledged data from cold quorums.
    # Keep one catalog voter and one shard voter offline during the checks.
    catalog_survivors = (0, 1)
    data_survivors = {min(original_nodes), replacement}
    processes = [
        *cluster.metadata_procs,
        *(cluster.data_proc_by_node_id[node] for node in remaining_nodes),
    ]
    for process in processes:
        process.kill()
    for process in processes:
        process.wait(timeout=10)
    recovery_started = time.monotonic()
    cluster.recover_metadata_nodes(catalog_survivors)
    cluster.recover_data_nodes(data_survivors)

    # Reconciliation can still rebalance the remaining nodes after restart.
    assert wait_until(
        lambda: replicated_after_removal(catalog_survivors),
        timeout_s=60.0,
        interval_s=0.5,
    ), cluster.debug_logs()
    _assert_docs_readable(cluster, table_name, docs, consistency="read_index")
    timings.record("cold_quorums_to_strong_reads", recovery_started)
    fresh_docs = docs_in_every_range("after-drain")
    _insert_docs(cluster, table_name, fresh_docs, min_group_count=5)
    _assert_docs_readable(cluster, table_name, fresh_docs, consistency="read_index")
    timings.record("cold_quorums_to_new_verified_writes", recovery_started)

    cluster.recover_data_nodes(remaining_nodes - data_survivors)
    cluster.recover_metadata_nodes((2,))
    assert wait_until(replicated_after_removal, timeout_s=60.0, interval_s=0.5), (
        cluster.debug_logs()
    )
    timings.finish(cluster)


def test_requested_split_preserves_rows_on_both_ranges(
    drain_scaling_cluster: MultiNodeScalingCluster,
) -> None:
    cluster = drain_scaling_cluster
    table = f"requested_split_{time.time_ns()}"
    cluster.create_table(table, num_shards=1)
    original = {"doc:a": {"rank": 1}, "doc:z": {"rank": 2}}
    _insert_docs(cluster, table, original)
    cluster.request_split(table, "doc:m")

    def final_ranges() -> set[int] | None:
        groups = _table_group_ids(cluster, table)
        return groups if groups and len(groups) == 2 else None

    assert wait_until(final_ranges, timeout_s=90, interval_s=0.5), cluster.debug_logs()
    updated = {"doc:b": {"rank": 3}, "doc:y": {"rank": 4}}
    _insert_docs(cluster, table, updated, min_group_count=2)
    _assert_docs_readable(cluster, table, original | updated, consistency="read_index")


@pytest.fixture
def quepaxa_split_cluster(
    request: pytest.FixtureRequest,
) -> Iterator[MultiNodeScalingCluster]:
    yield from _replicated_scaling_cluster(request, "quepaxa", 3)


def test_cancel_prepared_split_with_unavailable_destination(
    quepaxa_split_cluster: MultiNodeScalingCluster,
) -> None:
    from test_backup_restore import (
        _assert_constraint_rejected,
        _wait_for_constraints_enforced,
    )
    from test_relational_integrity_recovery import _schema

    cluster = quepaxa_split_cluster
    table = f"cancel_split_{time.time_ns()}"
    cluster.create_table(table, num_shards=1, schema=_schema())
    with requests.Session() as session:
        assert _wait_for_constraints_enforced(session, cluster.data_api_urls[0], table)
    docs = {"doc:a": {"id": 1}, "doc:z": {"id": 2}}
    _insert_docs(cluster, table, docs)
    (source,) = _wait_for_group_count(cluster, table, min_count=1)

    def snapshot():
        return cluster.metadata_snapshot_from(0, annotate_names=False)

    def transition(phase):
        return next(
            (
                record
                for record in snapshot()["split_transitions"]
                if record["source_group_id"] == source and record["phase"] == phase
            ),
            None,
        )

    def assert_claim_retained():
        # An attempted duplicate on the left probes an original claim whose
        # row belongs to the right-hand range after the successful retry.
        with requests.Session() as probe:
            _assert_constraint_rejected(
                cluster,
                probe,
                table,
                {"doc:c": {"id": docs["doc:z"]["id"]}},
                "UniqueConstraintViolation",
                timeout_s=30,
            )

    cluster.request_split(table, "doc:m")
    prepared = wait_until(
        lambda: transition("bootstrap_peer"), timeout_s=45, interval_s=0.1
    )
    assert prepared, cluster.metadata_snapshot_diagnostic()
    destination = prepared["destination_group_id"]

    # The source has frozen its unique claims. Stop every voter before the
    # hidden destination can finish bootstrapping and inject a fresh report.
    paused = []
    try:
        for process in cluster.data_procs:
            process.send_signal(signal.SIGSTOP)
            paused.append(process)
        store = next(
            store
            for store in snapshot()["stores"]
            if any(r["group_id"] == source for r in store["runtime_statuses"])
        )
        report = next(r for r in store["runtime_statuses"] if r["group_id"] == source)
        report["doc_identity"]["rebuild_required"] = True
        store["status_generation"] += 1
        cluster.post_metadata(
            f"/internal/v1/nodes/{store['node_id']}/status", json_body=store
        )
        rollback = wait_until(
            lambda: transition("rolling_back"), timeout_s=40, interval_s=0.25
        )
        assert rollback, snapshot()["split_transitions"]
        assert rollback["rollback_reason"] == "doc_identity_namespace_mismatch"
        assert rollback["destination_group_id"] == destination
        for process in paused:
            process.kill()
        for process in paused:
            process.wait(timeout=10)
    finally:
        for process in paused:
            if process.poll() is None:
                process.send_signal(signal.SIGCONT)

    # The old destination is no longer admitted, so recovery must unfreeze
    # claims through the source alone. A second split needs a fresh group.
    cluster.recover_data_nodes(set(cluster.data_proc_by_node_id))
    assert wait_until(
        lambda: transition("rolled_back"), timeout_s=90, interval_s=0.5
    ), cluster.debug_logs()
    assert _table_group_ids(cluster, table) == {source}
    more = {"doc:b": {"id": 3}, "doc:y": {"id": 4}}
    _insert_docs(cluster, table, more)
    assert_claim_retained()
    cluster.request_split(table, "doc:m")
    final = wait_until(lambda: transition("finalized"), timeout_s=90, interval_s=0.5)
    assert final, cluster.debug_logs()
    assert final["attempt_epoch"] == prepared["attempt_epoch"] + 1
    assert final["destination_group_id"] != destination
    assert _table_group_ids(cluster, table) == {source, final["destination_group_id"]}
    _assert_docs_readable(cluster, table, docs | more, consistency="read_index")
    assert_claim_retained()


@pytest.mark.parametrize("queued", [False, True], ids=["single", "queued-cold"])
def test_reallocation_waits_for_each_voter_to_observe_request(
    forced_scan_cluster: MultiNodeScalingCluster,
    queued: bool,
) -> None:
    cluster = forced_scan_cluster
    table = f"forced_scan_{time.time_ns()}"
    cluster.create_table(table, num_shards=1)
    docs = {"doc:a": {"rank": 1}, "doc:z": {"rank": 2}}
    _insert_docs(cluster, table, docs)
    (group,) = _wait_for_group_count(cluster, table, min_count=1)

    # There is nowhere to relocate and no need to split. The last voter
    # must still measure its shard after this request before it can retire.
    paused = cluster.data_procs[-1]
    paused.send_signal(signal.SIGSTOP)
    try:
        cluster.trigger_reallocate()

        def two_reports(previous: str | None = None) -> str | None:
            snapshots = _all_metadata_snapshots(cluster)
            if not snapshots:
                return None
            generation = None
            for snapshot in snapshots:
                request = snapshot.get("reallocation_request")
                if not request:
                    return None
                current = str(request["request_id"])
                if current == previous or generation not in (None, current):
                    return None
                generation = current
                reporters = {
                    store["store_id"]
                    for store in snapshot["stores"]
                    for status in store.get("group_statuses", [])
                    if int(status["group_id"]) == group
                    and str(status.get("observed_reallocation_request_id"))
                    == generation
                }
                if len(reporters) != 2:
                    return None
            return generation

        generation = wait_until(two_reports, timeout_s=45, interval_s=0.5)
        assert generation, cluster.metadata_snapshot_diagnostic()
        if queued:
            # The second request must remain private until every voter has
            # reported for the first, even across loss of all catalog processes.
            cluster.trigger_reallocate()
            assert two_reports() == generation
            for process in cluster.metadata_procs:
                process.kill()
            for process in cluster.metadata_procs:
                process.wait(timeout=10)
            cluster.recover_metadata_nodes(tuple(range(len(cluster.metadata_procs))))
            recovered = wait_until(two_reports, timeout_s=45, interval_s=0.5)
            assert recovered == generation, cluster.metadata_snapshot_diagnostic()

            # Hold back a different voter. Its first report must count for the
            # old request but cannot acknowledge the promoted generation.
            other = cluster.data_procs[0]
            other.send_signal(signal.SIGSTOP)
            paused.send_signal(signal.SIGCONT)
            paused = other
            generation = wait_until(
                lambda: two_reports(recovered), timeout_s=60, interval_s=0.5
            )
            assert generation, cluster.metadata_snapshot_diagnostic()
        assert two_reports() == generation
    finally:
        paused.send_signal(signal.SIGCONT)

    def completed() -> bool | None:
        snapshot = cluster.metadata_snapshot()
        if snapshot.get("reallocation_request") is not None:
            return None
        return (
            True if _table_group_ids_from_snapshot(snapshot, table) == {group} else None
        )

    assert wait_until(completed, timeout_s=90, interval_s=0.5), (
        cluster.metadata_snapshot_diagnostic()
    )
    _assert_docs_readable(cluster, table, docs, consistency="read_index")


def _merge_to_receiver(
    cluster: MultiNodeScalingCluster, table: str, receiver_group_id: int
) -> None:
    cluster.trigger_reallocate()

    def completed() -> bool:
        snapshot = cluster.metadata_snapshot()
        return (
            not snapshot.get("reallocation_request")
            and not snapshot.get("merge_transitions")
            and _table_group_ids_from_snapshot(snapshot, table) == {receiver_group_id}
        )

    assert wait_until(completed, timeout_s=120, interval_s=0.5), (
        cluster.metadata_snapshot_diagnostic()
    )


def test_vopr_topology_survives_cold_quorums(
    manual_merge_cluster: MultiNodeScalingCluster,
) -> None:
    """Run the deterministic split/merge workload on both real server stacks."""
    from test_backup_restore import _batch_cluster_docs_when_writable

    cluster = manual_merge_cluster
    table = f"vopr_topology_{time.time_ns()}"
    fixtures = REPO_ROOT / "pkg/antfly/src/vopr/fixtures"
    before = json.loads((fixtures / "before_split.json").read_text())
    after = json.loads((fixtures / "after_split.json").read_text())
    query = json.loads((fixtures / "text_search.json").read_text())
    docs = before["inserts"] | after["inserts"]
    boundary = "doc:m"
    assert boundary in before["inserts"] and len(docs) == 5

    def publish(batch: dict[str, Any], shards: int) -> None:
        endpoint = wait_until(
            lambda: _data_api_url_for_table(
                cluster,
                table,
                min_group_count=shards,
                require_all_group_leaders=cluster.backend == "raft",
            ),
            timeout_s=90,
            interval_s=0.5,
        )
        assert endpoint, cluster.metadata_snapshot_diagnostic()
        # Preserve the batch helper's admission and unknown-outcome policy.
        with requests.Session() as session:
            _batch_cluster_docs_when_writable(
                cluster, session, table, api_url=endpoint, require_ack=True, **batch
            )

    def verify(shards: int, *, voters: int = 3) -> None:
        _assert_docs_readable(cluster, table, docs, consistency="read_index")
        count = dict(
            full_text_search=query["full_text_search"],
            count=True,
            profile=True,
            limit=10,
        )
        # A healthy peer must not hide a stale gateway after cold restart.
        pending = set(cluster.live_data_api_urls)
        assert len(pending) == voters
        observed: dict[str, Any] = {}

        def searchable() -> bool:
            for url in sorted(pending):
                for body in (query, count):
                    try:
                        response = requests.post(
                            f"{url}/tables/{table}/query", json=body, timeout=5
                        )
                    except (requests.ConnectionError, requests.Timeout) as exc:
                        observed[url] = type(exc).__name__
                        break
                    if response.status_code in {404, 409, 503, 504}:
                        observed[url] = response.status_code
                        break
                    response.raise_for_status()
                    (result,) = response.json()["responses"]
                    assert result.get("status", 200) == 200
                    hits = result["hits"]
                    ids = [item["_id"] for item in hits["hits"]]
                    total = hits["total"]["value"]
                    observed[url] = (total, ids)
                    assert len(ids) == len(set(ids)) and set(ids) <= docs.keys()
                    assert total <= len(docs)
                    if total != len(docs):
                        break
                    if body is query:
                        assert set(ids) == docs.keys()
                        for hit in hits["hits"]:
                            expected = docs[hit["_id"]]
                            assert hit["_source"] == {
                                field: expected[field] for field in query["fields"]
                            }
                    else:
                        assert not ids
                        assert result["profile"]["shards"]["total"] == shards
                else:
                    pending.remove(url)
            return not pending

        assert wait_until(searchable, timeout_s=60, interval_s=0.25), observed

    cluster.create_table(table, num_shards=1)
    publish(before, 1)
    _assert_docs_readable(cluster, table, before["inserts"], consistency="read_index")
    cluster.request_split(table, boundary)
    groups = _wait_for_group_count(cluster, table, min_count=2, timeout_s=90)
    left, right = sorted(
        (
            r
            for r in cluster.metadata_snapshot()["ranges"]
            if int(r["group_id"]) in groups
        ),
        key=lambda r: r["start_key"],
    )
    assert left["end_key"] == right["start_key"] == boundary

    # Kill a data voter at the same boundary as the hosted VOPR storage crash.
    node, *others = sorted(cluster.data_proc_by_node_id)
    voter = cluster.data_proc_by_node_id[node]
    voter.kill()
    voter.wait(timeout=10)
    cluster.recover_data_nodes({node})
    _assert_docs_readable(cluster, table, before["inserts"], consistency="read_index")
    publish(after, 2)
    verify(2)
    _merge_to_receiver(cluster, table, int(left["group_id"]))
    verify(1)

    # The two surviving data voters must recover without the first restarted
    # voter. Keep a catalog voter down too until the read and search proofs pass.
    cluster.assert_processes_alive()
    processes = [*cluster.metadata_procs, *cluster.data_proc_by_node_id.values()]
    for process in processes:
        process.kill()
    for process in processes:
        process.wait(timeout=10)
    cluster.recover_metadata_nodes((0, 1))
    cluster.recover_data_nodes(set(others))
    verify(1, voters=2)
    cluster.recover_metadata_nodes((2,))
    cluster.recover_data_nodes({node})
    verify(1)
    cluster.assert_processes_alive()


def test_requested_reallocation_merges_undersized_ranges(
    manual_merge_cluster: MultiNodeScalingCluster,
) -> None:
    cluster = manual_merge_cluster
    table = f"manual_merge_{time.time_ns()}"
    cluster.create_table(table, num_shards=2)
    groups = _wait_for_group_count(cluster, table, min_count=2)
    receiver, donor = sorted(
        (
            r
            for r in cluster.metadata_snapshot()["ranges"]
            if int(r["group_id"]) in groups
        ),
        key=lambda r: r["start_key"],
    )
    donor_key = donor["start_key"] + "before"
    original = {donor_key: {"rank": 1}}
    _insert_docs(cluster, table, original, min_group_count=2)
    _assert_docs_readable(cluster, table, original, consistency="read_index")
    assert _table_group_ids(cluster, table) == groups
    _merge_to_receiver(cluster, table, int(receiver["group_id"]))
    fresh = {donor["start_key"] + "after": {"rank": 2}}
    _insert_docs(cluster, table, fresh)
    _assert_docs_readable(cluster, table, original | fresh, consistency="read_index")


def test_autoscaling_finalizes_shard_split_from_size_threshold(
    split_scaling_cluster: MultiNodeScalingCluster,
) -> None:
    cluster = split_scaling_cluster
    table_name = f"scale_split_{time.time_ns()}"
    timings = _ScalingPhaseTimings(table_name)

    phase_started = time.monotonic()
    cluster.create_table(table_name, num_shards=1)
    timings.record("create_table", phase_started)

    docs = {
        f"doc:{i:03d}": {
            "title": f"split doc {i}",
            "body": "x" * 768,
            "rank": i,
        }
        for i in range(48)
    }
    phase_started = time.monotonic()
    _insert_docs(cluster, table_name, docs, min_group_count=1)
    timings.record("insert_docs", phase_started)

    phase_started = time.monotonic()
    oversized_groups = wait_until(
        lambda: _oversized_table_group_ids(
            cluster,
            table_name,
            cluster.max_shard_size_bytes,
        ),
        timeout_s=60.0,
        interval_s=0.25,
    )
    timings.record("oversized_status_observed", phase_started)
    assert oversized_groups is not None, (
        "metadata did not observe the source shard above the configured size threshold\n"
        f"snapshot: {cluster.metadata_snapshot_diagnostic()}\n"
        f"{cluster.debug_logs()}"
    )

    phase_started = time.monotonic()
    cluster.trigger_reallocate()
    timings.record("reallocate_requested", phase_started)

    def split_completed() -> set[int] | None:
        try:
            group_ids = _table_group_ids(cluster, table_name)
        except (AssertionError, requests.RequestException):
            return None
        if group_ids is None:
            return None
        return group_ids if len(group_ids) >= 2 else None

    phase_started = time.monotonic()
    split_groups = wait_until(split_completed, timeout_s=180.0, interval_s=0.5)
    timings.record("split_finalized", phase_started)
    native_stacks = (
        cluster.native_stack_dumps(per_process_timeout_s=5.0)
        if split_groups is None and os.getenv("ANTFLY_E2E_NATIVE_STACKS") == "1"
        else "<native stack collection disabled>"
    )
    assert split_groups is not None, (
        "table did not finalize an automatic split after exceeding the configured shard size threshold\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot_diagnostic()}\n"
        f"native stacks:\n{native_stacks}\n"
        f"{cluster.debug_logs()}"
    )
    phase_started = time.monotonic()
    _assert_docs_readable(cluster, table_name, docs, timeout_s=60.0)
    timings.record("post_split_reads", phase_started)
    timings.finish(cluster)


class _ScalingPhaseTimings:
    def __init__(self, table_name: str):
        self.table_name = table_name
        self.started = time.monotonic()
        self.enabled = os.getenv("ANTFLY_E2E_PHASE_TIMINGS") == "1"

    def record(
        self, name: str, started: float, *, affected_shards: int | None = None
    ) -> None:
        elapsed = time.monotonic() - started
        if self.enabled:
            scope = (
                "" if affected_shards is None else f" affected_shards={affected_shards}"
            )
            print(
                f"E2E_PHASE table={self.table_name} phase={name} seconds={elapsed:.3f}{scope}",
                flush=True,
            )

    def finish(self, cluster: MultiNodeScalingCluster) -> None:
        total = time.monotonic() - self.started
        if not self.enabled:
            return
        print(
            f"E2E_PHASE table={self.table_name} phase=total seconds={total:.3f}",
            flush=True,
        )
        slow_threshold = float(os.getenv("ANTFLY_E2E_SLOW_LOG_THRESHOLD_S", "30"))
        if total < slow_threshold:
            return
        print(
            "E2E_SLOW_SCALING_DIAGNOSTICS\n"
            f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
            f"snapshot: {cluster.metadata_snapshot_diagnostic()}\n"
            f"{cluster.debug_logs()}",
            flush=True,
        )


def test_autoscaling_node_churn_keeps_reads_available(
    compact_scaling_cluster: MultiNodeScalingCluster,
) -> None:
    cluster = compact_scaling_cluster
    table_name = f"scale_churn_{time.time_ns()}"
    cluster.create_table(table_name, num_shards=6)

    docs = {f"doc-{i:02d}": {"title": f"churn doc {i}", "rank": i} for i in range(18)}
    _insert_docs(cluster, table_name, docs, min_group_count=6)
    _assert_docs_readable(cluster, table_name, docs)

    group_ids = _wait_for_group_count(cluster, table_name, min_count=6)
    initial_nodes = wait_until(
        lambda: (
            nodes
            if len(nodes := _placed_nodes_for_groups(cluster, group_ids)) >= 3
            else None
        ),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert initial_nodes is not None, (
        "table groups were not placed before churn\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )

    node_to_replace = sorted(initial_nodes)[0]
    cluster.request_node_shutdown(node_to_replace)
    drained = _wait_node_drained_for_groups(cluster, node_to_replace, group_ids)
    assert drained is not None, (
        "drained node still owned placements during churn\n"
        f"node_to_replace: {node_to_replace}\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )
    cluster.stop_data_node(node_to_replace)
    _assert_docs_readable(cluster, table_name, docs)

    replacement = cluster.add_data_node()
    assigned, reallocation_error = _wait_node_owns_group(
        cluster, table_name, int(replacement["id"])
    )
    assert assigned is not None, (
        "replacement data node did not receive placement during churn\n"
        f"replacement: {replacement['id']}\n"
        f"reallocation submission error: {reallocation_error}\n"
        f"metadata statuses: {json.dumps(cluster.metadata_statuses(), indent=2, sort_keys=True)}\n"
        f"snapshot: {cluster.metadata_snapshot()}\n"
        f"{cluster.debug_logs()}"
    )
    _assert_docs_readable(cluster, table_name, docs)
