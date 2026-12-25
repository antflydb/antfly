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

"""Stateful public API backup and restore tests."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path
from typing import Literal
from urllib.parse import quote

import pytest
import requests
from conftest import (
    ANTFLY_PUBLIC_API_ROOT,
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    E2E_BACKUP_CONNECTION,
    REPO_ROOT,
    _e2e_backup_connections,
    _read_log_tail,
    annotate_metadata_table_names,
    antfly_public_api_url,
    internal_service_headers,
    maybe_preserve_tempdir,
    publication_retry_delay,
    resolve_binary_path,
    setting_authority_header,
    wait_for_server,
)
from e2e_scheduler import e2e_resource
from helpers import assert_created_index, wait_until
from native_debug import debuggable_command, native_stack_dumps
from port_reservations import LoopbackPortReservations
from process_lifecycle import metadata_quorum_leader_id, quepaxa_metadata_worker
from replication_recovery_workload import (
    assert_recovery_index,
    assert_strong_scan,
    assert_workload_state,
    create_recovery_index,
)

BACKUP_CONNECTION = E2E_BACKUP_CONNECTION


def _file_location(path: str | Path) -> str:
    """Return a canonical file URI accepted by no-symlink backup traversal."""
    return Path(path).resolve().as_uri()


def _wait_for_constraints_enforced(
    session: requests.Session,
    api_url: str,
    table_name: str,
    *,
    timeout_s: float = 90.0,
) -> bool:
    """Observe setup readiness within one budget, including timed-out reads."""
    deadline = time.monotonic() + timeout_s
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            response = session.get(
                f"{api_url}/tables/{table_name}/constraints/status",
                timeout=min(5.0, remaining),
            )
        except requests.Timeout:
            # A slow metadata read must consume the existing readiness budget,
            # not abort it at the first five-second request timeout.
            pass
        else:
            if response.status_code == 200:
                if response.json().get("state") == "enforced":
                    return time.monotonic() <= deadline
            else:
                assert response.status_code in (404, 409, 503, 504), response.text
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(1.0, remaining))
    return False


def test_routed_document_reads_preserve_budget_on_every_gateway(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "routed_read_clock"
    expected = {"value": 42}
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 3})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()
        _seed_cluster_docs_when_writable(cluster, session, table, {"0:clock": expected})
        # Include the coordinator's own route and both forwarded routes.
        # Internal route fencing establishes a finite executor-clock deadline,
        # even when the public caller did not supply an explicit timeout.
        for api_url in cluster.data_api_urls:
            actual = wait_until(
                lambda api_url=api_url: _lookup_doc_from_url(
                    session, api_url, table, "0:clock"
                ),
                timeout_s=15,
                interval_s=0.1,
            )
            assert actual == expected, cluster.debug_logs()


def _enroll_store_root_once(
    client, api_url, proof, *, timeout_s=30.0, resolve_api_url=None
):
    """Retry proven non-application and confirm the exact identity through status."""
    identity = proof["identity"]
    deadline = time.monotonic() + timeout_s
    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    def current_url(remaining):
        if resolve_api_url is None:
            return api_url
        try:
            return resolve_api_url(remaining)
        except (requests.Timeout, requests.ConnectionError):
            return None

    # A missing or ambiguous reply switches to observation. Only the
    # authority's explicit non-application outcome permits another POST.
    not_applied = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if not_applied is not None:
                raise AssertionError(
                    f"store-root enrollment was not applied: {not_applied.text}"
                )
            raise AssertionError("store-root enrollment route unavailable")
        target = current_url(remaining)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            continue
        if target is None:
            time.sleep(min(0.1, remaining))
            continue
        try:
            response = client.post(
                f"{target}/store-roots/enroll",
                json=proof,
                auth=auth,
                timeout=min(5.0, remaining),
            )
        except (requests.Timeout, requests.ConnectionError):
            response = None
            break
        if (
            response.status_code != 503
            or response.headers.get("X-Antfly-Raft-Mutation-Outcome")
            != "not-applied-v1"
        ):
            break
        not_applied = response
        time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    if response is not None:
        if response.ok:
            assert response.json() == identity, response.text
            assert time.monotonic() <= deadline, (
                "store-root enrollment response exceeded deadline"
            )
        else:
            try:
                failure = response.json()
            except ValueError:
                failure = response.text.strip()
            uncertain = (
                failure == "MetadataMutationOutcomeUnknown"
                if isinstance(failure, str)
                else isinstance(failure, dict)
                and any(
                    failure.get(key) == "MetadataMutationOutcomeUnknown"
                    for key in ("code", "error")
                )
            )
            if response.status_code != 503 or not uncertain:
                _check_response(response)
    last = None
    while (remaining := deadline - time.monotonic()) > 0:
        target = current_url(remaining)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if target is None:
            time.sleep(min(0.1, remaining))
            continue
        try:
            status = client.post(
                f"{target}/store-roots/enrollment-status",
                json=identity,
                auth=auth,
                timeout=min(5.0, remaining),
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            last = repr(error)
        else:
            last = (status.status_code, status.text)
            if status.ok:
                assert status.json() == identity, status.text
                assert time.monotonic() <= deadline, (
                    "store-root enrollment observation exceeded deadline"
                )
                return
            # A conflicting identity or authorization error is permanent.
            assert status.status_code in (404, 503, 504), last
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    raise AssertionError(f"store-root enrollment was not confirmed: {last}")


def _backup_entry_public_name(entry: dict) -> str:
    target = entry.get("catalog_target")
    return target["table"] if target is not None else entry["name"]


def _wait_for_terminal_restore_job(
    backup_api, response: requests.Response, *, timeout_s: float = 30.0
) -> dict:
    assert response.status_code == 202
    accepted = response.json()
    job_id = accepted["job_id"]

    # Poll only the accepted ID. A temporarily unavailable metadata read
    # never authorizes submitting the restore mutation again.
    deadline = time.monotonic() + timeout_s
    delay = float(response.headers.get("Retry-After", "0"))
    last = "accepted"
    while time.monotonic() < deadline:
        time.sleep(min(delay, max(0.0, deadline - time.monotonic())))
        if time.monotonic() >= deadline:
            break
        try:
            job = backup_api.get(f"/restore/jobs/{job_id}")
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != 503:
                raise
            last = "HTTP 503"
            delay = max(0.1, float(exc.response.headers.get("Retry-After", "1")))
            continue
        last = job["phase"]
        if last in {"succeeded", "failed", "cancelled"}:
            return job
        delay = 0.1
    raise AssertionError(f"restore job {job_id} did not finish, last status {last}")


def test_restore_job_poll_retries_only_unavailable_reads(monkeypatch):
    accepted = requests.Response()
    accepted.status_code = 202
    accepted._content = b'{"job_id":"42"}'
    accepted.headers["Retry-After"] = "1"
    delays = []
    monkeypatch.setattr(time, "sleep", delays.append)

    class Jobs:
        def __init__(self, status):
            self.status = status
            self.calls = 0

        def get(self, path):
            assert path == "/restore/jobs/42"
            self.calls += 1
            if self.calls == 1:
                response = requests.Response()
                response.status_code = self.status
                response.headers["Retry-After"] = "2"
                response.raise_for_status()
            return {"phase": "succeeded"}

    jobs = Jobs(503)
    assert _wait_for_terminal_restore_job(jobs, accepted)["phase"] == "succeeded"
    assert delays == [1, 2]
    jobs = Jobs(500)
    with pytest.raises(requests.HTTPError):
        _wait_for_terminal_restore_job(jobs, accepted)
    assert jobs.calls == 1


def _lookup_doc(stateful_api, table_name: str, key: str) -> dict | None:
    try:
        return stateful_api.lookup_key(table_name, key)
    except requests.HTTPError:
        return None


def _lookup_doc_from_url(
    session: requests.Session,
    api_url: str,
    table_name: str,
    key: str,
    *,
    timeout_s=10.0,
    consistency: str | None = None,
) -> dict | None:
    try:
        response = session.get(
            f"{api_url}/tables/{table_name}/documents/{quote(key, safe='')}",
            params={"consistency": consistency} if consistency is not None else None,
            timeout=timeout_s,
        )
        if response.status_code >= 400:
            return None
        payload = response.json()
        return payload if isinstance(payload, dict) else None
    except (requests.RequestException, ValueError):
        return None


def _lookup_docs(
    stateful_api, table_names: tuple[str, ...], key: str
) -> dict[str, dict] | None:
    docs: dict[str, dict] = {}
    for table_name in table_names:
        doc = _lookup_doc(stateful_api, table_name, key)
        if doc is None:
            return None
        docs[table_name] = doc
    return docs


def _wait_until_absent(
    stateful_api, table_name: str, key: str, *, timeout_s: float, interval_s: float
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if _lookup_doc(stateful_api, table_name, key) is None:
            return
        time.sleep(interval_s)
    raise AssertionError(f"{table_name}:{key} remained visible after delete")


def _lookup_table(stateful_api, table_name: str) -> dict | None:
    try:
        return stateful_api.get_table(table_name)
    except requests.HTTPError:
        return None


def _wait_until_table_absent(
    stateful_api, table_name: str, *, timeout_s: float, interval_s: float
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if _lookup_table(stateful_api, table_name) is None:
            return
        time.sleep(interval_s)
    raise AssertionError(f"{table_name} remained visible after delete")


def _top_hit(
    stateful_api, table_name: str, query: str, expected_id: str
) -> dict | None:
    try:
        result = stateful_api.query_table(
            table_name,
            {
                "full_text_search": {
                    "match": {
                        "field": "content",
                        "text": query,
                    },
                },
                "limit": 5,
            },
        )
    except requests.HTTPError:
        return None

    responses = result.get("responses", [])
    if not responses:
        return None
    hits = responses[0].get("hits", {}).get("hits", [])
    if not hits:
        return None
    for hit in hits:
        if hit.get("_id") == expected_id:
            return result
    return None


def _semantic_top_hit(
    stateful_api, table_name: str, query: str, index_name: str, expected_id: str
) -> dict | None:
    try:
        result = stateful_api.query_table(
            table_name,
            {
                "semantic_search": query,
                "indexes": [index_name],
                "hierarchy": {"group_by": {"level": "source"}},
                "fields": [],
                "limit": 5,
            },
        )
    except requests.HTTPError:
        return None

    responses = result.get("responses", [])
    if not responses:
        return None
    hits = responses[0].get("hits", {}).get("hits", [])
    if not hits:
        return None
    for hit in hits:
        if hit.get("_id") == expected_id:
            return result
    return None


def _dense_top_hit(
    stateful_api,
    table_name: str,
    vector: list[float],
    index_name: str,
    expected_id: str,
) -> dict | None:
    try:
        result = stateful_api.query_table(
            table_name,
            {
                "embeddings": {index_name: vector},
                "indexes": [index_name],
                "hierarchy": {"group_by": {"level": "source"}},
                "fields": [],
                "limit": 5,
            },
        )
    except requests.HTTPError:
        return None
    responses = result.get("responses", [])
    if not responses:
        return None
    hits = responses[0].get("hits", {}).get("hits", [])
    return result if any(hit.get("_id") == expected_id for hit in hits) else None


def _chunked_doc(
    stateful_api, table_name: str, key: str, chunk_field: str
) -> list[dict] | None:
    scan = stateful_api.scan_keys(
        table_name,
        {
            "from": key,
            "to": f"{key};",
            "inclusive_from": True,
            "fields": ["title", "_chunks"],
        },
    )
    if len(scan) != 1:
        return None
    chunks = scan[0].get("_chunks", {}).get(chunk_field)
    return scan if chunks else None


def _write_single_doc(
    stateful_api, table_name: str, key: str, *, title: str, content: str
) -> None:
    batch = stateful_api.batch_write(
        table_name,
        inserts={
            key: {
                "title": title,
                "content": content,
            }
        },
        sync_level="full_text",
    )
    assert batch["inserted"] == 1


def _integration_enabled(env_name: str) -> bool:
    value = os.environ.get(env_name, "")
    return value != "" and value not in {"0", "false", "False"}


def _remote_backup_location(backend: str) -> str:
    if backend == "s3":
        enable_env = "OBJECTSTORE_S3_INTEGRATION"
        bucket_env = "OBJECTSTORE_S3_TEST_BUCKET"
        scheme = "s3"
    elif backend == "gs":
        enable_env = "OBJECTSTORE_GCS_INTEGRATION"
        bucket_env = "OBJECTSTORE_GCS_TEST_BUCKET"
        scheme = "gs"
    else:
        raise AssertionError(f"unsupported backend: {backend}")

    if not _integration_enabled(enable_env):
        pytest.skip(f"set {enable_env}=1 to enable {scheme} backup integration tests")

    bucket = os.environ.get(bucket_env)
    if not bucket:
        pytest.skip(f"missing env {bucket_env}")

    prefix = f"antfly-backup-e2e/{scheme}/{time.time_ns()}"
    return f"{scheme}://{bucket}/{prefix}"


def _check_response(response: requests.Response) -> dict:
    try:
        response.raise_for_status()
    except requests.HTTPError as exc:
        raise AssertionError(
            f"{response.request.method} {response.url} failed: {response.text}"
        ) from exc
    payload = response.json()
    assert isinstance(payload, dict)
    return payload


def _wait_for_relational_index_publication(
    session: requests.Session,
    base: str,
    table: str,
    index: str,
    columns: tuple[str, ...],
    receipt: dict,
    *,
    qualified: bool = True,
) -> bool:
    token = receipt["index_publication_token"]
    scope = "/databases/default/namespaces/public" if qualified else ""
    status_url = f"{base}{scope}/tables/{table}/indexes/{index}/publication"
    last_status = None

    def published():
        nonlocal last_status
        try:
            response = session.get(
                status_url,
                headers={"X-Antfly-Index-Publication-Token": token},
                timeout=5,
            )
        except requests.Timeout:
            return False
        if response.status_code in (503, 504):
            return False
        last_status = _check_response(response)
        assert last_status["index_name"] == index
        assert last_status["table_id"] == receipt["table_id"]
        assert last_status["state"] not in ("failed", "canceled"), last_status
        return (
            last_status["state"] == "published"
            and not last_status["replication_pending"]
        )

    assert wait_until(published, timeout_s=90), json.dumps(
        {
            key: value
            for key, value in (last_status or {}).items()
            if key != "publication_token"
        }
    )
    schema = _check_response(session.get(f"{base}/tables/{table}", timeout=5))["schema"]
    (definition,) = (
        entry
        for entry in (schema.get("relational_indexes") or [])
        if entry["name"] == index
    )
    assert tuple(key["column"] for key in definition["keys"]) == columns
    return True


def _create_cluster_table_when_admitted(
    cluster,
    session: requests.Session,
    table_name: str,
    definition: dict,
    *,
    timeout_s=30.0,
    namespace_path="",
) -> dict:
    # Leader observations do not reserve mutation authority. Replay only an
    # explicit pre-admission rejection; an unknown outcome may have committed.
    deadline = time.monotonic() + timeout_s
    attempts = 0
    last_response: requests.Response | None = None
    last_observation: requests.Response | None = None
    table_url = f"{cluster.data_api_urls[0]}{namespace_path}/tables/{table_name}"

    def remember_table(table: dict) -> dict:
        if attempts > 1:
            print(f"backup table create admitted after {attempts} attempts")
        if not namespace_path and hasattr(cluster, "table_ids"):
            cluster.table_ids[table_name] = int(table["table_id"])
        return table

    def canonical_schema(value):
        # Only backend-managed generation and documented omitted defaults are
        # normalized. Do not use a subset match: an unexpected FK, default,
        # generated expression, or document property changes the contract.
        # tables.zig installs this dynamic document schema when create omits
        # schema. Omission is not equivalent to an arbitrary empty schema.
        result = (
            dict(value)
            if value is not None
            else {
                "default_type": "doc",
                "document_schemas": {
                    "doc": {
                        "schema": {
                            "type": "object",
                            "additionalProperties": True,
                            "x-antfly-dynamic-indexing": {"mode": "infer_types"},
                        }
                    },
                },
            }
        )
        result.pop("version", None)
        mode = result.setdefault("storage_mode", "document")
        result.setdefault("enforce_types", mode == "relational")
        for field in (
            "column_defaults",
            "generated_columns",
            "checks",
            "unique_constraints",
            "foreign_keys",
            "relational_indexes",
            "dynamic_templates",
            "index_sort",
        ):
            if result.get(field) is None:
                result[field] = []
        result.setdefault("default_type", "")
        result.setdefault("document_schemas", {})
        result.setdefault("ttl", None)
        result.setdefault("ttl_field", "_timestamp")
        result.setdefault("ttl_duration_ns", 0)
        return result

    def verify_observed_definition(table):
        # An uncertain create requires a complete match against the options
        # this fixture can observe in the public table definition.
        assert set(definition) <= {
            "num_shards",
            "description",
            "schema",
            "tablespace_name",
        }, "cannot reconcile unknown table create with unsupported definition fields"
        assert table.get("name") == table_name, "observed table name mismatch"
        if "num_shards" in definition:
            assert (
                isinstance(table.get("shards"), dict)
                and len(table["shards"]) == definition["num_shards"]
            ), "observed table shard count mismatch"
        if "tablespace_name" in definition:
            assert table.get("tablespace_name") == definition["tablespace_name"], (
                "observed table placement mismatch"
            )
        assert (table.get("description") or "") == definition.get("description", ""), (
            "observed table description mismatch"
        )
        assert canonical_schema(table.get("schema")) == canonical_schema(
            definition.get("schema")
        ), "observed table schema mismatch"

    def observe_table():
        nonlocal last_observation
        cluster.assert_processes_alive()
        remaining = deadline - time.monotonic()
        assert remaining > 0, "table create observation deadline exceeded"
        last_observation = session.get(table_url, timeout=remaining)
        cluster.assert_processes_alive()
        return last_observation

    def await_observed_create(*, verify_definition, expected_table_id=None):
        while True:
            try:
                observed = observe_table()
            except (requests.Timeout, requests.ConnectionError):
                observed = None
            if observed is not None:
                if observed.status_code == 200:
                    table = _check_response(observed)
                    if verify_definition:
                        verify_observed_definition(table)
                    assert table.get("name") == table_name, (
                        "observed table name mismatch"
                    )
                    if expected_table_id is not None:
                        assert int(table["table_id"]) == expected_table_id, (
                            "observed table does not match the reserved publication"
                        )
                    if table.get("statement_ready", True) is True:
                        return remember_table(table)
                elif observed.status_code not in (404, 503):
                    _check_response(observed)
                    raise AssertionError("unexpected table create observation")
            time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))

    try:
        # Test-owned names must be absent before this mutation. An existing
        # matching table is not evidence that our uncertain create succeeded.
        # This helper requires exclusive fixture ownership of its unique name.
        while True:
            existing = observe_table()
            if existing.status_code == 404:
                break
            assert existing.status_code != 200, "table already exists before create"
            if existing.status_code != 503:
                _check_response(existing)
                raise AssertionError("unexpected table absence observation")
            time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
        while True:
            cluster.assert_processes_alive()
            remaining = deadline - time.monotonic()
            assert remaining > 0, "table create admission deadline exceeded"
            attempts += 1
            last_response = session.post(
                table_url,
                json=definition,
                timeout=remaining,
            )
            cluster.assert_processes_alive()
            if (
                last_response.status_code == 409
                and last_response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                == "unknown-v1"
                and last_response.headers.get(
                    "X-Antfly-Metadata-Mutation-Not-Admitted", ""
                ).lower()
                != "true"
            ):
                # A durable proposal may have committed. Never send another
                # POST, even when visibility is delayed or reads are shed.
                return await_observed_create(verify_definition=True)
            if last_response.status_code == 202:
                result = _check_response(last_response)
                if (
                    result.get("code") == "fk_initial_create_publication"
                    and result.get("state") == "pending"
                ):
                    return await_observed_create(
                        verify_definition=False,
                        expected_table_id=int(result["table_id"]),
                    )
                if result.get("status") in (
                    "committed_visibility_pending",
                    "committed_repair_required",
                ):
                    return await_observed_create(verify_definition=False)
                raise AssertionError(f"unexpected table create outcome: {result}")
            retryable = False
            if (
                last_response.status_code == 503
                and last_response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                == "not-applied-v1"
            ):
                retryable = True
            elif (
                last_response.status_code == 503
                and last_response.headers.get(
                    "X-Antfly-Metadata-Mutation-Not-Admitted", ""
                ).lower()
                == "true"
                and last_response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                in (None, "not-proposed-v1")
            ):
                try:
                    payload = last_response.json()
                except ValueError:
                    payload = None
                retryable = (
                    isinstance(payload, dict)
                    and payload.get("code") == "metadata_leader_unavailable"
                    and payload.get("retryable") is True
                ) or last_response.text.strip() in {
                    "metadata cluster upgrade in progress; retry later",
                    "catalog index names are being published; retry later",
                    "metadata mutation deadline exceeded before admission; retry later",
                }
            if not retryable:
                result = _check_response(last_response)
                return remember_table(result)
            # This response advertises Retry-After: 1. Keep backoff and every
            # subsequent request within the original create request budget.
            time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    except (AssertionError, requests.RequestException) as exc:
        raise AssertionError(
            f"backup table create failed after {attempts} attempts: {exc}; "
            f"last_status={last_response.status_code if last_response is not None else None}; "
            f"last_headers={dict(last_response.headers) if last_response is not None else None}; "
            f"last_response={last_response.text if last_response is not None else None}\n"
            f"last_observation_status={last_observation.status_code if last_observation is not None else None}; "
            f"last_observation={last_observation.text if last_observation is not None else None}\n"
            f"{cluster.debug_logs()}"
        ) from exc


def _seed_cluster_docs_when_writable(
    cluster,
    session: requests.Session,
    table_name: str,
    docs: dict,
    *,
    timeout_s=30.0,
    sync_level="write",
) -> dict | None:
    return _batch_cluster_docs_when_writable(
        cluster,
        session,
        table_name,
        inserts=docs,
        timeout_s=timeout_s,
        sync_level=sync_level,
    )


def _constraint_probe_outcome(response, expected_error):
    reasons = {
        "UniqueConstraintViolation": "unique_constraint_violation",
        "ForeignKeyParentMissing": "foreign_key_parent_missing",
        "ForeignKeyReferenced": "foreign_key_referenced",
    }
    reason = reasons[expected_error]
    text = response.text.strip()
    try:
        payload = response.json()
    except ValueError:
        payload = None
    if response.status_code == 409:
        if text == expected_error:
            return True
        if isinstance(payload, dict):
            # Unknown/committed outcomes never become successful constraint
            # evidence, even if an incidental message names the constraint.
            if payload.get("code") not in (None, reason) or payload.get(
                "status"
            ) not in (None, "aborted", "conflict"):
                raise AssertionError(f"uncertain constraint probe: {text}")
            if payload.get("error") == expected_error:
                return True
            conflict = payload.get("conflict")
            if isinstance(conflict, dict) and payload.get("status") in (
                "aborted",
                "conflict",
            ):
                if (
                    conflict.get("reason") == reason
                    and conflict.get("retryable") is False
                ):
                    return True
                if (
                    payload.get("status") == "aborted"
                    and conflict.get("reason") is None
                    and conflict.get("retryable") is True
                    and conflict.get("kind")
                    in (
                        "transaction_conflict",
                        "optimistic_conflict",
                        "participant_unavailable",
                    )
                ):
                    return False
        if text == "batch transaction conflicted":
            return False
    if response.status_code == 503 and text == "write unavailable":
        return False
    if _precommit_batch_retry_delay(response) is not None:
        return False
    raise AssertionError(
        f"expected {expected_error}, got {response.status_code}: {text}"
    )


def _assert_constraint_rejected(
    cluster,
    session,
    table,
    inserts,
    expected_error,
    *,
    timeout_s=90.0,
    offline_data=(),
):
    deadline = time.monotonic() + timeout_s
    observations = []
    api_url = next(
        url
        for index, url in enumerate(cluster.data_api_urls)
        if index not in offline_data
    )

    try:
        while True:
            cluster.assert_processes_alive(offline_data=offline_data)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            # A lost response might conceal a committed invalid write. Only
            # the explicit non-commit responses below authorize another probe.
            try:
                response = session.post(
                    f"{api_url}/tables/{table}/batch",
                    json={"inserts": inserts},
                    timeout=min(20.0, remaining),
                )
            except requests.RequestException as exc:
                raise AssertionError(
                    f"constraint probe transport failed: {exc}"
                ) from exc
            observations.append(f"{response.status_code}: {response.text[:1024]}")
            del observations[:-8]
            if _constraint_probe_outcome(response, expected_error):
                return
            delay = _precommit_batch_retry_delay(response)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.5 if delay is None else delay, remaining))
        raise AssertionError(f"constraint did not return {expected_error}")
    except (AssertionError, requests.RequestException) as exc:
        raise AssertionError(
            f"constraint probe failed: {exc}; observations={observations}\n"
            f"{cluster.debug_logs()}"
        ) from exc


def _assert_unique_claims_rejected(cluster, table, rows):
    """Check every claim independently, with bounded transport ownership."""

    def probe(ordinal, row):
        # A shared candidate row would add unrelated intent contention. A
        # separate session also avoids sharing requests' mutable pool state.
        with requests.Session() as session:
            session.headers["Connection"] = "close"
            _assert_constraint_rejected(
                cluster,
                session,
                table,
                {f"8:duplicate:{ordinal}": {"id": row["id"]}},
                "UniqueConstraintViolation",
            )

    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [
            executor.submit(probe, ordinal, row) for ordinal, row in enumerate(rows)
        ]
        # Join every worker before the caller starts the next mutation. A
        # failed probe propagates; combining claims in one rejected batch
        # would allow a different surviving claim to hide a missing one.
        for future in futures:
            future.result()


@pytest.mark.parametrize("fail", [False, True])
def test_unique_claim_probes_are_independent_bounded_and_joined(monkeypatch, fail):
    cluster = object()
    lock = threading.Lock()
    barrier = threading.Barrier(3)
    sessions = []
    observed = []
    active = 0
    peak = 0

    class Session:
        def __init__(self):
            self.headers = {}
            self.closed = False
            self.used = False
            with lock:
                sessions.append(self)

        def __enter__(self):
            return self

        def __exit__(self, *_):
            self.closed = True

    def rejected(owner, session, table, inserts, expected):
        nonlocal active, peak
        assert owner is cluster and table == "parents"
        assert expected == "UniqueConstraintViolation"
        assert session.headers == {"Connection": "close"}
        assert not session.closed and not session.used
        session.used = True
        key, row = next(iter(inserts.items()))
        with lock:
            observed.append((key, row["id"]))
            active += 1
            peak = max(peak, active)
        try:
            if row["id"] < 3:
                # A serial implementation cannot satisfy this barrier. Keep
                # the watchdog finite so regressions fail without hanging.
                barrier.wait(timeout=3)
            if fail and row["id"] == 1:
                raise AssertionError("claim probe failed")
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(requests, "Session", Session)
    monkeypatch.setattr(sys.modules[__name__], "_assert_constraint_rejected", rejected)
    rows = [{"id": value} for value in range(36)]
    if fail:
        with pytest.raises(AssertionError, match="claim probe failed"):
            _assert_unique_claims_rejected(cluster, "parents", rows)
    else:
        _assert_unique_claims_rejected(cluster, "parents", rows)
    assert peak == 3 and active == 0
    assert len(observed) == 36
    assert len({key for key, _ in observed}) == 36
    assert {value for _, value in observed} == set(range(36))
    assert all(session.closed and session.used for session in sessions)


def _precommit_batch_retry_delay(response) -> float | None:
    """Only the public API's definite non-commit responses allow replay."""
    if response.status_code != 503:
        return None
    try:
        payload = response.json()
    except ValueError:
        return None
    if (
        not isinstance(payload, dict)
        or not isinstance(payload.get("code"), str)
        or payload.get("code")
        not in {
            "transaction_precommit_read_unavailable",
            "transaction_precommit_aborted",
            "constraint_activation_pending",
        }
    ):
        return None
    if (
        payload.get("retryable") is not True
        or payload.get("transaction_id") is not None
    ):
        return None
    status = payload.get("status")
    if status is not None and not (
        payload["code"] == "transaction_precommit_aborted" and status == "aborted"
    ):
        return None
    delay_ms = payload.get("retry_after_ms", 1000)
    if type(delay_ms) is not int or delay_ms < 0:
        return None
    return max(0.1, delay_ms / 1000)


def _batch_cluster_docs_when_writable(
    cluster,
    session: requests.Session,
    table_name: str,
    *,
    inserts: dict | None = None,
    deletes: tuple[str, ...] = (),
    timeout_s=30.0,
    sync_level="write",
    idempotency_key: str | None = None,
    offline_data: tuple[int, ...] = (),
    offline_metadata: int | None = None,
) -> dict | None:
    # Replication status is an observation, not a lease on the data leader or
    # its routing catalog. Mutate through the write API's admission contract.
    # Only explicit pre-commit rejection permits a fresh batch attempt. An
    # uncertain transaction is never replayed: observe every expected effect
    # before returning. Callers still verify cross-table cascades separately.
    docs = inserts or {}
    assert docs or deletes, "expected a nonempty batch"
    assert not docs.keys() & set(deletes), "ambiguous insert/delete expectation"
    mutation = {"sync_level": sync_level}
    if docs:
        mutation["inserts"] = docs
    if deletes:
        mutation["deletes"] = list(deletes)
    deadline = time.monotonic() + timeout_s
    last_response: requests.Response | None = None
    health_check: dict[str, int | tuple[int, ...]] = {}
    if offline_data:
        health_check["offline_data"] = offline_data
    if offline_metadata is not None:
        health_check["offline_metadata"] = offline_metadata
    api_url = next(
        url
        for index, url in enumerate(cluster.data_api_urls)
        if index not in offline_data
    )

    def attempt() -> dict | Literal["outcome_unknown"] | None:
        nonlocal last_response
        cluster.assert_processes_alive(**health_check)
        try:
            last_response = session.post(
                f"{api_url}/tables/{table_name}/batch",
                headers={"Idempotency-Key": idempotency_key}
                if idempotency_key
                else None,
                json=mutation,
                timeout=max(0.001, deadline - time.monotonic()),
            )
        except requests.RequestException as exc:
            # A transport exception has no proven non-admission outcome.
            # In particular, adapters/hooks may raise HTTPError themselves;
            # do not let wait_until apply its broader read-only retry policy.
            raise AssertionError(f"batch transport failed: {exc}") from exc
        if (
            last_response.status_code == 503
            and last_response.text.strip() == "write unavailable"
        ) or (
            last_response.status_code == 409
            and last_response.text.strip() == "batch transaction conflicted"
        ):
            # Activation and leader/route convergence may abort a transaction
            # after admission. A reported abort is safe to retry; constraint
            # violations and unknown outcomes do not match either response.
            return None
        if (retry_delay := _precommit_batch_retry_delay(last_response)) is not None:
            time.sleep(min(retry_delay, max(0.0, deadline - time.monotonic())))
            return None
        if last_response.status_code == 409:
            if last_response.text == "write outcome unknown":
                return "outcome_unknown"
            try:
                payload = last_response.json()
            except ValueError:
                payload = None
            if (
                isinstance(payload, dict)
                and payload.get("code") == "transaction_outcome_unknown"
                and payload.get("retryable") is False
            ):
                return "outcome_unknown"
        if idempotency_key:
            assert last_response.status_code == 201, last_response.text
        return _check_response(last_response)

    try:
        batch = wait_until(
            attempt,
            timeout_s=timeout_s,
            interval_s=0.1,
            ready_when=lambda result: result is not None,
        )
        assert batch is not None, f"table {table_name} did not become writable"
        if batch == "outcome_unknown":

            def committed() -> bool:
                cluster.assert_processes_alive(**health_check)
                for key, expected in docs.items():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    actual = _lookup_doc_from_url(
                        session,
                        api_url,
                        table_name,
                        key,
                        timeout_s=min(10.0, remaining),
                        consistency="read_index",
                    )
                    if actual != expected:
                        return False
                for key in deletes:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    try:
                        response = session.get(
                            f"{api_url}/tables/{table_name}/documents/{quote(key, safe='')}",
                            params={"consistency": "read_index"},
                            timeout=min(10.0, remaining),
                        )
                    except requests.RequestException:
                        return False
                    # An unavailable read is not evidence of deletion.
                    if response.status_code != 404:
                        return False
                return True

            assert wait_until(
                committed,
                timeout_s=max(0.0, deadline - time.monotonic()),
                interval_s=0.1,
            ), "uncertain transaction did not expose every expected document mutation"
            print("batch effects confirmed by document reads; batch was not replayed")
            return None
        assert isinstance(batch, dict)
        return batch
    except (AssertionError, requests.RequestException) as exc:
        # Preserve routing and proposal diagnostics for unresolved outcomes
        # before teardown removes this six-process cluster.
        raise AssertionError(
            f"table {table_name} batch failed: {exc}; "
            f"last_status={last_response.status_code if last_response is not None else None}; "
            f"last_headers={dict(last_response.headers) if last_response is not None else None}; "
            f"last_response={last_response.text if last_response is not None else None}\n"
            f"{cluster.debug_logs()}"
        ) from exc


def _delete_cluster_table_and_observe(
    cluster,
    session: requests.Session,
    table_name: str,
    table_id: int,
    group_ids: set[int],
    *,
    timeout_s=30.0,
) -> None:
    deleted = session.delete(
        f"{cluster.data_api_urls[0]}/tables/{table_name}", timeout=timeout_s
    )
    known_commit = deleted.status_code == 204 or (
        deleted.status_code == 202
        and deleted.json().get("status")
        in {
            "committed_visibility_pending",
            "committed_repair_required",
            "committed_repair_unavailable",
        }
    )
    unknown = (
        deleted.status_code == 409
        and deleted.headers.get("X-Antfly-Raft-Mutation-Outcome") == "unknown-v1"
        and deleted.text.strip()
        == "table mutation outcome is unknown; observe table state before retrying"
    )
    assert known_commit or unknown, f"delete={deleted.text}\n{cluster.debug_logs()}"

    # Observe the original table/range identities disappearing everywhere. Never
    # replay an uncertain delete, which could otherwise delete a restored table.
    def absent() -> bool:
        cluster.assert_processes_alive()
        return cluster.table_absent_on_all_metadata_nodes(
            table_name, table_id, group_ids
        )

    assert wait_until(absent, timeout_s=timeout_s, interval_s=0.5), (
        f"table remained in metadata after delete; status={deleted.status_code}; "
        f"response={deleted.text}\n{cluster.debug_logs()}"
    )


def _restore_admission_job_id(
    response: requests.Response, key: str, previous: str | None
) -> str:
    """Only explicit unknown admission permits replay after dispatch."""
    assert response.status_code in (202, 503), response.text[:250]
    body = response.json()
    if response.status_code == 503:
        assert body.get("admission_outcome") == "unknown", response.text[:250]
        assert body["idempotency_key"] == key
    job_id = body["job_id"]
    assert isinstance(job_id, str) and job_id
    if previous is not None:
        assert job_id == previous
    return job_id


def _is_metadata_not_leader_response(response: requests.Response) -> bool:
    return response.headers.get("X-Antfly-Metadata-Not-Leader", "").lower() == "true"


def _metadata_status_observations(statuses: list[dict | None]) -> list[dict | None]:
    """Keep leader-discovery failures compact and operationally useful."""
    fields = (
        "metadata_raft_local_node_id",
        "metadata_raft_role",
        "metadata_raft_leader_id",
        "metadata_raft_term",
        "metadata_raft_commit_index",
        "metadata_raft_local_voter",
    )
    return [
        {field: status.get(field) for field in fields} if status else None
        for status in statuses
    ]


def _metadata_status(
    node_id: int,
    *,
    term: int,
    leader_id: int | None,
    role: str = "follower",
    voter: bool = True,
) -> dict:
    """Build a focused status fixture for leader-discovery contract tests."""
    return {
        "metadata_raft_local_node_id": node_id,
        "metadata_raft_term": term,
        "metadata_raft_leader_id": leader_id,
        "metadata_raft_role": role,
        "metadata_raft_local_voter": voter,
    }


def test_metadata_quorum_leader_discovery_tolerates_one_stale_follower() -> None:
    statuses = [
        _metadata_status(1, term=8, leader_id=2),
        _metadata_status(2, term=8, leader_id=2, role="leader"),
        _metadata_status(3, term=7, leader_id=1),
    ]
    assert metadata_quorum_leader_id(statuses, cluster_size=3) == 2


def test_metadata_quorum_leader_discovery_keeps_node_ids_truthy() -> None:
    statuses = [
        _metadata_status(1, term=8, leader_id=1, role="leader"),
        _metadata_status(2, term=8, leader_id=1),
        _metadata_status(3, term=8, leader_id=1),
    ]
    # Readiness polling treats falsey values as pending, so carry Raft's
    # one-based node ID and convert to a zero-based URL index only at the edge.
    assert metadata_quorum_leader_id(statuses, cluster_size=3) == 1


def test_wait_until_explicit_readiness_accepts_zero() -> None:
    assert (
        wait_until(
            lambda: 0,
            timeout_s=0.1,
            interval_s=0.01,
            ready_when=lambda value: value is not None,
        )
        == 0
    )


def test_metadata_quorum_leader_discovery_requires_a_quorum() -> None:
    statuses = [
        _metadata_status(1, term=8, leader_id=2),
        _metadata_status(2, term=8, leader_id=2, role="leader", voter=False),
        None,
    ]
    assert metadata_quorum_leader_id(statuses, cluster_size=3) is None


def test_metadata_quorum_leader_discovery_requires_self_confirmation() -> None:
    statuses = [
        _metadata_status(1, term=8, leader_id=2),
        _metadata_status(2, term=8, leader_id=2),
        _metadata_status(3, term=7, leader_id=1),
    ]
    assert metadata_quorum_leader_id(statuses, cluster_size=3) is None


def _ranked_control(c, action, epoch=None, *, node=0, expected=200, auth=True):
    body = {
        "action": action,
        "incarnation": c.catalog_incarnation,
        "generation": c.voter_generation or "",
    }
    if epoch is not None:
        body["expected_epoch"] = epoch

    def send():
        r = requests.post(
            c.metadata_admin_urls[node] + "/internal/v1/catalog/ranked-sql",
            json=body,
            headers=internal_service_headers() if auth else {},
            timeout=8,
        )
        return r

    response = send()
    if expected == 200:

        def applied():
            nonlocal response
            if response.status_code == 503:
                response = send()
            return response.status_code != 503

        assert wait_until(applied, timeout_s=15), response.text[:200]
    assert response.status_code == expected, response.text[:200]
    if expected == 200:
        ack = response.json()
        assert ack["version"] == 1 and ack["node"] == node + 1
        assert (
            ack["incarnation"] == c.catalog_incarnation
            and ack["generation"] == body["generation"]
        )
        return ack


class ThreeByThreeBackupCluster:
    voter_generation = None
    quorum_ranked_sql = False
    auth_enabled = False
    data_node_count = 3
    repair_placements = False

    @property
    def data_status_requires_auth(self) -> bool:
        return self.auth_enabled or bool(
            os.environ.get("ANTFLY_TRUSTED_PRINCIPAL_SECRET")
        )

    # Use the executable's production Raft/control cadence. A 5 ms Raft tick
    # makes real disk sync latency exceed the election budget on CI storage.
    def __init__(
        self,
        binary: str,
        *,
        online_merge_enabled: bool | None = None,
        backend="raft",
        data_backend: str | None = None,
        automatic_split_bytes: int | None = None,
        shard_limits: tuple[int, int] = (1, 2),
        automatic_merge_age_ms: int | None = None,
        metadata_binary: str | None = None,
        data_binary: str | None = None,
        cli_binary: str | None = None,
        auth_enabled: bool | None = None,
        metadata_auth_enabled: bool = True,
        shared_bootstrap_admin: bool = False,
        enroll_store_roots: bool = False,
        catalog_compact_after_entries: int | None = None,
        repair_placements: bool = False,
        default_shards_per_table: int = 3,
        data_voters: int | None = None,
        document_artifacts=None,
        inference_config=None,
        native_secret_key=None,
        quorum_ranked_sql=False,
    ):
        self.binary = binary
        self.metadata_command_prefix = (
            (metadata_binary,) if metadata_binary else (binary, "metadata")
        )
        self.data_command_prefix = (data_binary,) if data_binary else (binary, "data")
        self.cli_binary = cli_binary or binary
        self.backend = backend
        self.quorum_ranked_sql = quorum_ranked_sql
        self.data_backend = backend if data_backend is None else data_backend
        if data_voters is None:
            data_voters = self.data_node_count
        self.data_node_ids = range(4, 4 + data_voters)
        self.additional_data_ports: dict[int, tuple[int, ...]] = {}
        self.metadata_auth_enabled = metadata_auth_enabled
        self.enroll_store_roots = enroll_store_roots
        self.catalog_compact_after_entries = catalog_compact_after_entries
        self.repair_placements = repair_placements or self.repair_placements
        self.default_shards_per_table = default_shards_per_table
        self.document_artifacts = document_artifacts
        self.inference_config = inference_config
        self.native_secret_key = native_secret_key
        if auth_enabled is not None:
            self.auth_enabled = auth_enabled
        self.process_env = dict(os.environ)
        if shared_bootstrap_admin:
            self.process_env["ANTFLY_BOOTSTRAP_ADMIN_INSTANCE"] = secrets.token_hex(16)
        if self.auth_enabled:
            self.process_env["ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"] = (
                AUTH_BOOTSTRAP_PASSWORD
            )
        if backend == "quepaxa":
            self.process_env["ANTFLY_QUEPAXA_PEER_KEY"] = secrets.token_hex(32)
            self.catalog_incarnation = secrets.token_hex(16)
        self.online_merge_enabled = online_merge_enabled
        self.shard_limits = shard_limits
        self.automatic_split_bytes = automatic_split_bytes
        self.automatic_merge_age_ms = automatic_merge_age_ms
        self.host = "127.0.0.1"
        self.table_ids: dict[str, int] = {}
        with ExitStack() as setup:
            self.tempdir = tempfile.TemporaryDirectory(
                prefix="antfly-zig-metadata-backup-e2e-"
            )
            setup.callback(self.tempdir.cleanup)
            self.root = Path(self.tempdir.name)
            self.port_reservations = LoopbackPortReservations(self.host)
            setup.callback(self.port_reservations.close)

            self.metadata_raft_ports = list(self.port_reservations.reserve_many(3))
            self.metadata_admin_ports = list(self.port_reservations.reserve_many(3))
            self.metadata_admin_urls = [
                f"http://{self.host}:{port}" for port in self.metadata_admin_ports
            ]
            self.metadata_public_urls = [
                antfly_public_api_url(
                    f"http://admin:{AUTH_BOOTSTRAP_PASSWORD}@{self.host}:{port}"
                    if metadata_auth_enabled
                    else f"http://{self.host}:{port}",
                    root=ANTFLY_PUBLIC_API_ROOT,
                )
                for port in self.metadata_admin_ports
            ]
            self.data_ports = list(self.port_reservations.reserve_many(data_voters))
            self.data_raft_ports = list(
                self.port_reservations.reserve_many(data_voters)
            )
            self.data_urls = [f"http://{self.host}:{port}" for port in self.data_ports]
            self.data_api_urls = [
                antfly_public_api_url(url, root=ANTFLY_PUBLIC_API_ROOT)
                for url in self.data_urls
            ]

            self.config_path = self.root / "antfly-metadata-cluster.json"
            self._write_config()

            self.metadata_log_paths = [
                self.root / f"metadata-{node_id}.log" for node_id in range(1, 4)
            ]
            self.metadata_log_files = [
                setup.enter_context(path.open("w")) for path in self.metadata_log_paths
            ]
            self.data_log_paths = [
                self.root / f"data-{node_id}.log" for node_id in self.data_node_ids
            ]
            self.data_log_files = [
                setup.enter_context(path.open("w")) for path in self.data_log_paths
            ]

            self.metadata_procs: list[subprocess.Popen[str]] = []
            self.data_procs: list[subprocess.Popen[str]] = []
            self.last_metadata_statuses: list[dict | None] = []
            self.last_metadata_snapshots: list[dict | None] = []
            self.last_metadata_snapshot_observations: list[dict] = []
            self._metadata_probe_executor = ThreadPoolExecutor(
                max_workers=len(self.metadata_admin_urls),
                thread_name_prefix="metadata-probe",
            )
            self._metadata_probe_executor_shutdown = False
            setup.callback(
                self._metadata_probe_executor.shutdown,
                wait=True,
                cancel_futures=True,
            )
            setup.pop_all()

        try:
            self._start()
        except BaseException:
            self.stop(test_failed=True)
            raise

    def _write_config(self) -> None:
        metadata = {
            "orchestration_urls": {
                str(node_id): self.metadata_admin_urls[node_id - 1]
                for node_id in range(1, 4)
            },
            "raft_urls": {
                str(
                    node_id
                ): f"http://{self.host}:{self.metadata_raft_ports[node_id - 1]}"
                for node_id in range(1, 4)
            },
        }
        shard_allocation = (
            {
                "default_shards_per_table": 1,
                "disable_shard_alloc": False,
                "max_shard_size_bytes": self.automatic_split_bytes,
                "min_shards_per_table": self.shard_limits[0],
                "max_shards_per_table": self.shard_limits[1],
            }
            if self.automatic_split_bytes is not None
            else {}
        )
        if self.automatic_merge_age_ms is not None:
            shard_allocation["min_shard_merge_age_millis"] = self.automatic_merge_age_ms
        config = {
            "metadata": metadata,
            "remote_content": {"security": {"block_private_ips": False}},
            "connections": _e2e_backup_connections(),
            "replication_factor": 3,
            "default_shards_per_table": self.default_shards_per_table,
            **shard_allocation,
        }
        if self.inference_config is not None:
            config["connections"].update(self.inference_config["connections"])
            config["secrets"] = self.inference_config["secrets"]
            config["public_inference"] = {"enabled": True}
            config["connectors"] = {"chatgpt": {"enabled": False}}
        if self.document_artifacts is not None:
            from test_cdc import _cdc_artifact_config

            artifact_config = _cdc_artifact_config(
                self.document_artifacts,
                self.root / "artifact-io",
                deployment_mode="distributed",
            )
            config["storage"] = artifact_config["storage"]
            config["connections"].update(artifact_config["connections"])
        self.data_config_path = self.config_path
        if self.native_secret_key:
            keyring = self.root / "test-keyring.json"
            keyring.write_text(
                json.dumps(
                    {
                        "active": "one",
                        "keys": [{"id": "one", "key": os.urandom(32).hex()}],
                    }
                )
            )
            credential = self.root / "test-reader.key"
            credential.write_text(os.urandom(32).hex())
            for path in (keyring, credential):
                path.chmod(0o600)
            reader = {"name": "data", "credential_path": str(credential)}
            secrets = config.setdefault("secrets", {})
            secrets["native"] = {
                "backend": "distributed",
                "reader": {**reader, "urls": self.metadata_admin_urls},
            }
            self.data_config_path = self.root / "antfly-data-cluster.json"
            self.data_config_path.write_text(json.dumps(config), encoding="utf-8")
            secrets["native"] = {
                "backend": "distributed",
                "keyring_path": str(keyring),
                "grants": [{**reader, "keys": [self.native_secret_key]}],
            }
        self.config_path.write_text(json.dumps(config), encoding="utf-8")

    def _metadata_command(self, node_id: int, *, recover=False) -> list[str]:
        command = [
            *self.metadata_command_prefix,
            "--config",
            str(self.config_path),
            "--id",
            str(node_id),
            "--raft-host",
            self.host,
            "--raft-port",
            str(self.metadata_raft_ports[node_id - 1]),
            "--api-host",
            self.host,
            "--api-port",
            str(self.metadata_admin_ports[node_id - 1]),
            "--health",
            "false",
            "--auth",
            str(self.metadata_auth_enabled).lower(),
            "--data-dir",
            str(self.root / f"metadata-{node_id}"),
            "--replica-root-dir",
            str(self.root / f"metadata-{node_id}-replicas"),
            "--replica-catalog-path",
            str(self.root / f"metadata-{node_id}-catalog.txt"),
            "--snapshot-root-dir",
            str(self.root / f"metadata-{node_id}-snapshots"),
        ]
        if self.online_merge_enabled is not None:
            command.extend(
                ["--online-merge-enabled", str(self.online_merge_enabled).lower()]
            )
        if self.backend == "quepaxa":
            profile = self.root / f"metadata-{node_id}-quepaxa.json"
            profile.write_text(
                json.dumps(
                    {
                        "group": (1 << 63) | 1,
                        "incarnation": self.catalog_incarnation,
                        "mode": "recover" if recover else "provision",
                        "initial_placement": True,
                        **(
                            {"voter_generation": self.voter_generation}
                            if self.voter_generation is not None
                            else {}
                        ),
                        **(
                            {"quorum_ranked_sql": True}
                            if self.quorum_ranked_sql
                            else {}
                        ),
                        "initial_placement_backend": self.data_backend,
                        "repair_placements": self.repair_placements,
                        **(
                            {
                                "compact_after_entries": self.catalog_compact_after_entries
                            }
                            if self.catalog_compact_after_entries is not None
                            else {}
                        ),
                        **(
                            {"five_voter_shards": True}
                            if len(self.data_node_ids) == 5
                            else {}
                        ),
                    }
                )
            )
            command.extend(["--quepaxa-catalog", str(profile)])
        return command

    def _data_command(self, index: int) -> list[str]:
        return self._data_node_command(
            index + 4, self.data_ports[index], self.data_raft_ports[index]
        )

    def _data_node_command(
        self, node_id: int, api_port: int, peer_port: int
    ) -> list[str]:
        command = [
            *self.data_command_prefix,
            "--config",
            str(self.data_config_path),
            "--api-host",
            self.host,
            "--api-port",
            str(api_port),
            "--raft-host",
            self.host,
            "--raft-port",
            str(peer_port),
            "--node-id",
            str(node_id),
            "--store-id",
            str(node_id),
            "--store-role",
            "data",
            "--health",
            "false",
            "--data-dir",
            str(self.root / f"data-{node_id}"),
            "--replica-root-dir",
            str(self.root / f"data-{node_id}-replicas"),
            "--replica-catalog-path",
            str(self.root / f"data-{node_id}-catalog.txt"),
            "--snapshot-root-dir",
            str(self.root / f"data-{node_id}-snapshots"),
        ]
        for url in self.metadata_admin_urls:
            command.extend(["--metadata-api", url])
        if self.auth_enabled:
            command.extend(["--auth", "true"])
        if self.data_backend == "quepaxa":
            command.append("--quepaxa-data")
            if self.quorum_ranked_sql:
                command.append("--quorum-ranked-sql")
        return command

    @contextmanager
    def additional_data_frontend(self, *, offset=0):
        from process_lifecycle import stop_processes

        # Start after placement so participant RPCs leave this process even
        # when the same three voters host every shard.
        node_id = self.data_node_ids.stop + offset
        ports = self.additional_data_ports.get(node_id)
        if ports is None:
            ports = self.port_reservations.reserve_many(2)
            self.additional_data_ports[node_id] = ports
        url = antfly_public_api_url(f"http://{self.host}:{ports[0]}")
        path = self.root / f"data-{node_id}.log"
        with path.open("a") as log:
            proc = self.port_reservations.handoff_to(
                ports,
                lambda: subprocess.Popen(
                    debuggable_command(self._data_node_command(node_id, *ports)),
                    env=self.process_env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    cwd=REPO_ROOT,
                ),
            )
            try:
                assert wait_for_server(
                    url,
                    timeout=30,
                    allow_unauthorized=self.data_status_requires_auth,
                    processes=[(f"data-{node_id}", proc)],
                ), _read_log_tail(path)
                yield url, path, proc
            finally:
                stop_processes([proc])

    def _data_listener_ports(self, index):
        return (self.data_ports[index], self.data_raft_ports[index])

    def _start(self) -> None:
        for i in range(3):
            command = self._metadata_command(i + 1)
            proc = self.port_reservations.handoff_to(
                (self.metadata_raft_ports[i], self.metadata_admin_ports[i]),
                lambda command=command, log_file=self.metadata_log_files[i]: (
                    subprocess.Popen(
                        debuggable_command(command),
                        env={
                            **self.process_env,
                            "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
                        },
                        stdout=log_file,
                        stderr=subprocess.STDOUT,
                        cwd=REPO_ROOT,
                    )
                ),
            )
            self.metadata_procs.append(proc)

        metadata_processes = [
            (f"metadata-{i + 1}", proc) for i, proc in enumerate(self.metadata_procs)
        ]

        def metadata_ready(url):
            return wait_for_server(
                url,
                path=self.metadata_ready_path,
                timeout=30.0,
                processes=metadata_processes,
            )

        for url, live in zip(
            self.metadata_admin_urls,
            self._metadata_probe_executor.map(metadata_ready, self.metadata_admin_urls),
            strict=True,
        ):
            if not live:
                raise RuntimeError(
                    f"metadata server failed to start at {url}\n{self.debug_logs()}"
                )

        if (
            self.backend == "raft"
            and self.metadata_stable_leader_id(timeout_s=30.0) is None
        ):
            raise RuntimeError(
                "metadata cluster did not elect a leader; "
                "last_statuses="
                f"{_metadata_status_observations(self.last_metadata_statuses)!r}\n"
                f"{self.debug_logs()}"
            )

        for i, data_api_url in enumerate(self.data_api_urls):
            data_command = self._data_command(i)
            proc = self.port_reservations.handoff_to(
                self._data_listener_ports(i),
                lambda command=data_command, log_file=self.data_log_files[i]: (
                    subprocess.Popen(
                        debuggable_command(command),
                        env=self.process_env,
                        stdout=log_file,
                        stderr=subprocess.STDOUT,
                        cwd=REPO_ROOT,
                    )
                ),
            )
            self.data_procs.append(proc)
        # Every process starts before readiness joins. Preserve fresh roots and
        # per-node leases while overlapping independent open/listener work.
        processes = [(f"data-{i + 4}", proc) for i, proc in enumerate(self.data_procs)]
        processes.extend(
            (f"metadata-{i + 1}", proc) for i, proc in enumerate(self.metadata_procs)
        )

        def ready(url):
            return wait_for_server(
                url,
                timeout=30.0,
                processes=processes,
                allow_unauthorized=self.data_status_requires_auth,
            )

        for url, live in zip(
            self.data_api_urls,
            self._metadata_probe_executor.map(ready, self.data_api_urls),
            strict=True,
        ):
            if not live:
                raise RuntimeError(
                    f"data server failed to start at {url}\n{self.debug_logs()}"
                )

        if not wait_until(
            self.all_data_nodes_registered,
            timeout_s=60.0,
            interval_s=0.5,
        ):
            raise RuntimeError(
                "data nodes did not register on every metadata node\n"
                f"{self.debug_logs()}"
            )
        # Registration reports a live voter. Workflows that verify signed
        # storage proofs also need durable enrollment of every root.
        if self.enroll_store_roots or (
            self.backend == "raft" and self.metadata_auth_enabled
        ):
            self._enroll_store_roots()

    @property
    def metadata_ready_path(self) -> str:
        return "/readyz" if self.backend == "quepaxa" else "/metadata/v1/status"

    def _enroll_store_roots(self, node_ids: tuple[int, ...] | None = None) -> None:
        target = 0
        if self.backend == "raft":
            leader = self.metadata_stable_leader_id(timeout_s=30)
            assert leader is not None, self.debug_logs()
            target = leader - 1
        incarnation = self.metadata_snapshot(target)["status"]["metadata_incarnation"]

        def current_api_url(remaining):
            self.assert_processes_alive()
            current = self.metadata_leader_id_once(request_timeout_s=min(1, remaining))
            return None if current is None else self.metadata_public_urls[current - 1]

        for node_id in self.data_node_ids if node_ids is None else node_ids:
            proof = self._store_root_proof(node_id, incarnation)
            if (self.backend == "quepaxa" and not self.auth_enabled) or (
                self.backend == "raft" and not self.metadata_auth_enabled
            ):
                self._enroll_root_internally(proof)
            elif self.backend == "quepaxa":
                _enroll_store_root_once(requests, self.data_api_urls[0], proof)
            else:
                _enroll_store_root_once(
                    requests,
                    self.metadata_public_urls[target],
                    proof,
                    resolve_api_url=current_api_url,
                )

    def _store_root_proof(self, node_id, incarnation):
        proof = subprocess.run(
            [
                self.cli_binary,
                "internal",
                "store-root",
                "proof",
                "--replica-root-dir",
                str(self.root / f"data-{node_id}-replicas"),
                "--metadata-incarnation",
                incarnation,
                "--node-id",
                str(node_id),
                "--store-id",
                str(node_id),
            ],
            check=True,
            capture_output=True,
            text=True,
            cwd=REPO_ROOT,
        )
        return json.loads(proof.stdout)

    def _enroll_root_internally(self, proof: dict) -> None:
        identity = proof["identity"]
        identity["root_incarnation"] = int(identity["root_incarnation"])
        identity["public_key"] = list(bytes.fromhex(identity["public_key"]))
        proof["signature"] = list(bytes.fromhex(proof["signature"]))
        deadline = time.monotonic() + 45

        def call(voter, query):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise requests.Timeout("store root enrollment deadline expired")
            body = json.dumps(query).encode()
            return requests.post(
                f"{voter}/internal/v1/system-catalog",
                data=body,
                headers={
                    **internal_service_headers(),
                    **setting_authority_header(body, "admin"),
                    "Content-Type": "application/json",
                    "X-Antfly-Raft-Mutation-Remaining-Ms": str(
                        max(1, min(5000, int(remaining * 1000)))
                    ),
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                timeout=min(6, remaining),
            )

        def authorities():
            if self.backend == "quepaxa":
                return self.metadata_admin_urls
            leader = self.metadata_leader_id_once(request_timeout_s=1)
            return [] if leader is None else [self.metadata_admin_urls[leader - 1]]

        def confirmed():
            voters = authorities()
            if not voters:
                return False
            for voter in voters:
                try:
                    response = call(voter, {"store_root_enrollment_status": identity})
                except (requests.ConnectionError, requests.Timeout):
                    return False
                if response.status_code in (404, 503):
                    return False
                assert _check_response(response) == identity
            return True

        # Ordinary enrollment is idempotent for this signed root identity.
        # After an ambiguous reply, first try to confirm the exact enrollment.
        # Reuse the same proof if a fresh authority still cannot confirm it.
        assert proof.get("replaces_root") is None
        attempt = 0
        while time.monotonic() < deadline:
            voters = authorities()
            if not voters:
                time.sleep(0.2)
                continue
            voter = voters[attempt % len(voters)]
            attempt += 1
            try:
                response = call(voter, {"store_root_enroll": proof})
            except (requests.ConnectionError, requests.Timeout):
                response = None
            if response is not None:
                outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                if response.ok:
                    assert response.json() == identity
                    assert wait_until(
                        confirmed, timeout_s=max(0, deadline - time.monotonic())
                    ), self.debug_logs()
                    return
                if (
                    outcome not in ("not-applied-v1", "unknown-v1")
                    and response.status_code != 503
                ):
                    _check_response(response)
            if wait_until(
                confirmed, timeout_s=max(0, min(2, deadline - time.monotonic()))
            ):
                return
        pytest.fail(
            f"store root enrollment {identity['store_id']} did not converge\n{self.debug_logs()}"
        )

    def metadata_snapshot_response(
        self, index: int, *, request_timeout_s: float
    ) -> requests.Response:
        url = self.metadata_admin_urls[index]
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

    def metadata_snapshot(self, index: int, *, request_timeout_s: float = 1.0) -> dict:
        response = self.metadata_snapshot_response(
            index, request_timeout_s=request_timeout_s
        )
        return annotate_metadata_table_names(
            _check_response(response), self.data_api_urls, timeout_s=request_timeout_s
        )

    def metadata_snapshots(
        self, *, request_timeout_s: float = 1.0
    ) -> list[dict | None]:
        observations: list[dict] = [
            {"node_id": index + 1, "elapsed_ms": 0, "error": None}
            for index in range(len(self.metadata_admin_urls))
        ]

        def fetch(index: int) -> dict | None:
            started = time.monotonic()
            try:
                snapshot = self.metadata_snapshot(
                    index, request_timeout_s=request_timeout_s
                )
                observations[index]["elapsed_ms"] = round(
                    (time.monotonic() - started) * 1000, 1
                )
                return snapshot
            except (AssertionError, requests.RequestException, ValueError) as exc:
                observations[index]["elapsed_ms"] = round(
                    (time.monotonic() - started) * 1000, 1
                )
                observations[index]["error"] = f"{type(exc).__name__}: {exc}"
                return None

        snapshots = list(
            self._metadata_probe_executor.map(
                fetch, range(len(self.metadata_admin_urls))
            )
        )
        self.last_metadata_snapshots = snapshots
        self.last_metadata_snapshot_observations = observations
        return snapshots

    def all_data_nodes_registered(self) -> bool:
        self.assert_processes_alive()
        expected_node_ids = set(self.data_node_ids)
        snapshots = self.metadata_snapshots()
        if any(snapshot is None for snapshot in snapshots):
            return False
        for snapshot in snapshots:
            assert snapshot is not None
            registered = {
                int(store.get("node_id", 0))
                for store in snapshot.get("stores", [])
                if isinstance(store, dict)
            }
            if not expected_node_ids.issubset(registered):
                return False
        return True

    def refresh_table_identity(
        self, table_name: str, session: requests.Session | None = None
    ) -> bool:
        # Restore publishes a fresh physical owner behind the logical name.
        # Capture its authoritative public binding before topology convergence.
        for base in self.data_api_urls:
            try:
                get = requests.get if session is None else session.get
                response = get(f"{base}/tables/{table_name}", timeout=1.0)
            except requests.RequestException:
                continue
            if response.status_code in (404, 503):
                continue
            response.raise_for_status()
            self.table_ids[table_name] = int(response.json()["table_id"])
            return True
        return False

    def fully_replicated_topology(
        self,
        table_name: str,
        *,
        shard_count: int = 3,
        replica_count: int | None = None,
        node_ids=None,
    ) -> tuple[int, set[int]] | None:
        self.assert_processes_alive()
        if node_ids is None:
            node_ids = getattr(self, "data_node_ids", range(4, 7))
        expected_node_ids = set(node_ids)
        backend = getattr(self, "data_backend", getattr(self, "backend", "raft"))
        expected_count = (
            len(expected_node_ids) if replica_count is None else replica_count
        )
        snapshots = self.metadata_snapshots()
        if any(snapshot is None for snapshot in snapshots):
            return None

        topology = None
        placements = None
        for snapshot in snapshots:
            assert snapshot is not None
            table_id = self.table_ids.get(table_name) or next(
                (
                    int(table.get("table_id", 0))
                    for table in snapshot.get("tables", [])
                    if isinstance(table, dict)
                    and table.get("logical_name", table.get("name")) == table_name
                ),
                None,
            )
            if table_id is None:
                return None
            group_ids = {
                int(record.get("group_id", 0))
                for record in snapshot.get("ranges", [])
                if isinstance(record, dict)
                and int(record.get("table_id", 0)) == table_id
            }
            if len(group_ids) != shard_count:
                return None

            placed_nodes_by_group = {group_id: set() for group_id in group_ids}
            for intent in snapshot.get("placement_intents", []):
                if not isinstance(intent, dict) or not isinstance(
                    intent.get("record"), dict
                ):
                    continue
                record = intent["record"]
                group_id = int(record.get("group_id", 0))
                if group_id in placed_nodes_by_group:
                    placed_nodes_by_group[group_id].add(
                        int(record.get("local_node_id", 0))
                    )
            if any(
                len(placed_nodes) != expected_count
                or not placed_nodes.issubset(expected_node_ids)
                for placed_nodes in placed_nodes_by_group.values()
            ):
                return None
            if placements is not None and placements != placed_nodes_by_group:
                return None
            placements = placed_nodes_by_group

            statuses = {
                int(status.get("group_id", 0)): status
                for status in snapshot.get("merged_group_statuses", [])
                if isinstance(status, dict)
                and int(status.get("group_id", 0)) in group_ids
            }
            # The initial admission file survives voter retirement. When
            # moving replicas, use the current voter reports for the exact
            # placement on every catalog replica instead.
            if backend == "quepaxa" and not self.repair_placements:
                if not all(
                    (
                        self.root
                        / f"data-{node_id}-replicas"
                        / f"quepaxa-data-admitted-{group_id}"
                    ).is_file()
                    for group_id, nodes in placed_nodes_by_group.items()
                    for node_id in nodes
                ):
                    return None
            elif set(statuses) != group_ids or any(
                status.get("leader_known") is not (backend == "raft")
                or (backend == "quepaxa" and not status.get("voter_set_known"))
                or status.get("voter_count_known") is not True
                or int(status.get("voter_count", 0)) != expected_count
                or int(status.get("healthy_voter_reports", 0)) < expected_count
                for status in statuses.values()
            ):
                return None
            observed = (table_id, group_ids)
            if topology is not None and topology != observed:
                return None
            topology = observed
        # Return the exact identities whose placement/status we just checked.
        # A second HTTP probe can time out even after convergence succeeded.
        return topology

    def restore_progress_cleared(self, table_name: str) -> bool:
        self.assert_processes_alive()
        snapshots = self.metadata_snapshots()
        if any(snapshot is None for snapshot in snapshots):
            return False
        expected_table_id = self.table_ids.get(table_name)
        for snapshot in snapshots:
            assert snapshot is not None
            table_id = next(
                (
                    int(table.get("table_id", 0))
                    for table in snapshot.get("tables", [])
                    if isinstance(table, dict)
                    and (
                        int(table.get("table_id", 0)) == expected_table_id
                        if expected_table_id is not None
                        else table.get("logical_name", table.get("name")) == table_name
                    )
                ),
                None,
            )
            if table_id is None:
                return False
            if any(
                isinstance(record, dict) and int(record.get("table_id", 0)) == table_id
                for record in snapshot.get("restore_progresses", [])
            ):
                return False
        return True

    def table_absent_on_all_metadata_nodes(
        self, table_name: str, table_id: int, group_ids: set[int]
    ) -> bool:
        self.assert_processes_alive()
        snapshots = self.metadata_snapshots()
        if any(snapshot is None for snapshot in snapshots):
            return False
        return all(
            not any(
                isinstance(table, dict) and int(table.get("table_id", 0)) == table_id
                for table in snapshot.get("tables", [])
            )
            and not any(
                isinstance(record, dict)
                and (
                    int(record.get("table_id", 0)) == table_id
                    or int(record.get("group_id", 0)) in group_ids
                )
                for record in snapshot.get("ranges", [])
            )
            and (
                self.backend != "quepaxa"
                or not any(
                    int(intent["record"]["group_id"]) in group_ids
                    for intent in snapshot.get("placement_intents", [])
                )
            )
            for snapshot in snapshots
            if snapshot is not None
        )

    def assert_processes_alive(
        self, *, offline_metadata: int | None = None, offline_data: tuple[int, ...] = ()
    ) -> None:
        exited = [
            f"metadata-{index + 1}: exit={proc.poll()}"
            for index, proc in enumerate(self.metadata_procs)
            if index != offline_metadata and proc.poll() is not None
        ]
        exited.extend(
            f"data-{index + 4}: exit={proc.poll()}"
            for index, proc in enumerate(self.data_procs)
            if index not in offline_data and proc.poll() is not None
        )
        if exited:
            raise AssertionError(
                f"cluster process exited: {', '.join(exited)}\n{self.debug_logs()}"
            )

    def restart_crashed_node(
        self, *, metadata: bool, index: int, startup_timeout_s: float = 30.0
    ) -> None:
        """Reopen one killed process from its existing Raft/owner directories."""
        procs = self.metadata_procs if metadata else self.data_procs
        assert 0 <= index < len(procs)
        assert procs[index].poll() is not None, "restart requires a stopped node"
        if metadata:
            command = self._metadata_command(index + 1, recover=True)
            ports = (self.metadata_raft_ports[index], self.metadata_admin_ports[index])
            log = self.metadata_log_files[index]
            url, path = self.metadata_admin_urls[index], self.metadata_ready_path
        else:
            command = self._data_command(index)
            ports = self._data_listener_ports(index)
            log = self.data_log_files[index]
            url, path = self.data_api_urls[index], "/status"
        for port in ports:
            self.port_reservations.reserve_requested(port)
        procs[index] = self.port_reservations.handoff_to(
            ports,
            lambda: subprocess.Popen(
                debuggable_command(command),
                env=self.process_env,
                stdout=log,
                stderr=subprocess.STDOUT,
                cwd=REPO_ROOT,
            ),
        )
        assert wait_for_server(
            url,
            path=path,
            timeout=startup_timeout_s,
            allow_unauthorized=not metadata and self.data_status_requires_auth,
            processes=[(f"restarted node {index}", procs[index])],
        ), self.debug_logs()

    def restart_cold_majority(self, *, metadata: bool, voters=(1, 2)) -> None:
        """Crash one role and reopen only the selected quorum on its original disks."""
        processes = self.metadata_procs if metadata else self.data_procs
        for process in processes:
            process.kill()
        for process in processes:
            process.wait(timeout=10)
        with ThreadPoolExecutor(max_workers=len(voters)) as pool:
            restarts = [
                pool.submit(self.restart_crashed_node, metadata=metadata, index=index)
                for index in voters
            ]
            for restart in restarts:
                restart.result()

    def debug_logs(self) -> str:
        try:
            statuses = _metadata_status_observations(
                self.metadata_statuses(request_timeout_s=1.0)
            )
        except RuntimeError as exc:
            statuses = f"status probe unavailable: {exc}"
        for handle in self.metadata_log_files:
            handle.flush()
        for handle in self.data_log_files:
            handle.flush()
        parts = [
            f"[metadata-{i + 1}]\n{_read_log_tail(path)}"
            for i, path in enumerate(self.metadata_log_paths)
        ]
        parts.append(f"[live-metadata-statuses]\n{statuses!r}")
        parts.extend(
            f"[data-{i + 4}]\n{_read_log_tail(path)}"
            for i, path in enumerate(self.data_log_paths)
        )
        if self.last_metadata_snapshot_observations:
            parts.append(
                "[metadata-snapshot-observations]\n"
                f"{self.last_metadata_snapshot_observations!r}"
            )
        for index, snapshot in enumerate(self.last_metadata_snapshots, start=1):
            if snapshot is None:
                continue
            parts.append(
                f"[metadata-{index}-restore-state]\n"
                + json.dumps(
                    {
                        "ranges": snapshot.get("ranges", []),
                        "restore_progresses": snapshot.get("restore_progresses", []),
                    },
                    sort_keys=True,
                )
            )
        return "\n".join(parts)

    def metadata_statuses(self, *, request_timeout_s: float = 1.0) -> list[dict | None]:
        def fetch(url: str) -> dict | None:
            try:
                response = requests.get(
                    f"{url}/metadata/v1/status", timeout=request_timeout_s
                )
                return _check_response(response)
            except (AssertionError, requests.RequestException, ValueError):
                return None

        # Keep one bounded request per node and preserve configured ordering.
        # The cluster-owned executor avoids creating three threads on every
        # election/status poll while retaining parallel failure latency.
        statuses = list(
            self._metadata_probe_executor.map(fetch, self.metadata_admin_urls)
        )
        self.last_metadata_statuses = statuses
        return statuses

    def quepaxa_metadata_work_owner_once(self) -> int | None:
        """Identify the live worker from its last committed assignment."""
        return quepaxa_metadata_worker(self.metadata_log_paths, self.metadata_procs)

    def metadata_leader_id_once(self, *, request_timeout_s: float) -> int | None:
        statuses = self.metadata_statuses(request_timeout_s=request_timeout_s)
        return metadata_quorum_leader_id(
            statuses, cluster_size=len(self.metadata_admin_urls)
        )

    def metadata_leader_id(self, *, timeout_s: float) -> int | None:
        def current_leader() -> int | None:
            return self.metadata_leader_id_once(
                request_timeout_s=min(1.0, max(0.05, timeout_s))
            )

        return wait_until(
            current_leader,
            timeout_s=timeout_s,
            interval_s=0.25,
            ready_when=lambda value: value is not None,
        )

    def wait_for_metadata_work_owner(self, *, timeout_s: float = 30.0) -> int:
        """Return the zero-based catalog worker index, including on a live majority."""
        if self.backend == "quepaxa":
            index = wait_until(
                self.quepaxa_metadata_work_owner_once,
                timeout_s=timeout_s,
                ready_when=lambda value: value is not None,
            )
            assert index is not None, self.debug_logs()
            return index
        leader = self.metadata_stable_leader_id(timeout_s=timeout_s)
        assert leader, self.debug_logs()
        return leader - 1

    def wait_for_group_work_owner(
        self,
        session,
        table,
        group,
        *,
        snapshot=None,
        excluded=None,
        catalog=None,
        timeout_s=30.0,
    ):
        """Return a data voter index. A specified catalog may be the surviving voter."""
        if self.data_backend == "raft":
            report = self.wait_for_group_leader(
                group, timeout_s=timeout_s, catalog=catalog, excluded=excluded
            )
            return self.data_node_ids.index(int(report["leader_store_id"]))

        if snapshot is None:
            snapshot = self.metadata_snapshot(
                0 if catalog is None else catalog, request_timeout_s=10
            )

        def owner():
            for voter in range(len(self.data_procs)):
                if voter != excluded and self.acquire_quepaxa_work(
                    session, table, snapshot, group, voter
                ):
                    return voter
            return None

        found = wait_until(
            owner,
            timeout_s=timeout_s,
            ready_when=lambda v: v is not None,
        )
        assert found is not None, self.debug_logs()
        return found

    def group_work_assignment(
        self, session, table, group, snapshot, voter, *, previous=0
    ):
        if self.data_backend == "quepaxa":
            token = self.quepaxa_work_token(session, table, snapshot, group, voter)
            assert token is not None
            # Group, application, incarnation, configuration and worker.
            return token[:64], int.from_bytes(token[64:72], "big")

        node = self.data_node_ids[voter]

        def leader_term():
            observer = self.metadata_leader_id_once(request_timeout_s=1)
            if observer is None:
                return None
            current = self.metadata_snapshot(observer - 1, request_timeout_s=3)
            return next(
                (
                    int(status["raft_term"])
                    for store in current["stores"]
                    if int(store["store_id"]) == node
                    for status in store.get("group_statuses", [])
                    if int(status["group_id"]) == group
                    and status["local_leader"]
                    and int(status["raft_term"]) > previous
                ),
                None,
            )

        term = wait_until(leader_term, timeout_s=10)
        assert term, self.debug_logs()
        return (group, node), term

    def return_group_work_to(self, session, table, group, snapshot, former, successor):
        assert former != successor
        # Return ownership to the author while its work is
        # outstanding. A node-only fence would accept this result.
        for _ in range(6):
            other = self.data_procs[successor]
            other.send_signal(signal.SIGSTOP)
            try:
                # QuePaxa discovery actively attempts a takeover. Give
                # the author the first probe interval and grace period.
                # Otherwise polling in node order repeatedly hands the
                # group to the two lowest IDs when the author is last.
                reclaimed = self.data_backend == "quepaxa" and wait_until(
                    lambda: self.acquire_quepaxa_work(
                        session, table, snapshot, group, former
                    ),
                    timeout_s=5,
                    interval_s=0.25,
                )
                # A real scheduler can win first. Discover that owner
                # and pause it on the next iteration.
                successor = (
                    former
                    if reclaimed
                    else self.wait_for_group_work_owner(
                        session, table, group, snapshot=snapshot, excluded=successor
                    )
                )
            finally:
                other.send_signal(signal.SIGCONT)
            if successor == former:
                break
        assert successor == former, self.debug_logs()
        return successor

    def acquire_quepaxa_work(self, session, table, snapshot, group, voter):
        return (
            self.quepaxa_work_token(session, table, snapshot, group, voter) is not None
        )

    def quepaxa_work_token(self, session, table, snapshot, group, voter):
        node = self.data_node_ids[voter]
        placement = next(
            intent["record"]
            for intent in snapshot["placement_intents"]
            if int(intent["record"]["group_id"]) == group
            and int(intent["record"]["local_node_id"]) == node
        )
        reply = session.post(
            f"{self.data_urls[voter]}/internal/v1/groups/{group}/quepaxa/work-owner",
            headers=internal_service_headers(),
            json={
                "metadata_group": int(snapshot["status"]["metadata_group_id"]),
                "metadata_incarnation": snapshot["status"]["metadata_incarnation"],
                "table_id": self.table_ids[table],
                "node": node,
                "placement_version": int(placement["metadata_version"]),
            },
            timeout=10,
        )
        if reply.status_code == 503 and reply.text == "shard work owner unavailable":
            return None
        assert reply.status_code == 200, (reply.text, self.debug_logs())
        token = bytes(reply.json())
        assert len(token) == 104
        return token

    def wait_for_group_leader(
        self,
        group_id: int,
        *,
        timeout_s: float = 30.0,
        catalog: int | None = None,
        excluded: int | None = None,
    ) -> dict:
        """Wait for the data group's asynchronous report within one deadline."""
        deadline = time.monotonic() + timeout_s
        last = None
        while time.monotonic() < deadline:
            # During an intentional outage the caller supplies a surviving
            # voter. Do not require the killed processes to be up as well.
            if catalog is None:
                self.assert_processes_alive()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            observer = catalog
            if observer is None:
                if self.backend == "quepaxa":
                    observer = self.quepaxa_metadata_work_owner_once()
                else:
                    leader = self.metadata_leader_id_once(
                        request_timeout_s=min(1.0, remaining)
                    )
                    observer = None if leader is None else leader - 1
            remaining = deadline - time.monotonic()
            if observer is not None and remaining > 0:
                try:
                    snapshot = self.metadata_snapshot(
                        observer, request_timeout_s=min(3.0, remaining)
                    )
                except (requests.RequestException, AssertionError) as exc:
                    last = repr(exc)
                else:
                    last = next(
                        (
                            row
                            for row in snapshot["merged_group_statuses"]
                            if int(row["group_id"]) == group_id
                        ),
                        None,
                    )
                    if last is not None and last["leader_known"]:
                        assert int(last["leader_store_id"]) > 0, last
                        if (
                            excluded is None
                            or int(last["leader_store_id"])
                            != self.data_node_ids[excluded]
                        ):
                            return last
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.1, remaining))
        raise AssertionError(
            f"group {group_id} has no reported leader within {timeout_s}s; last={last!r}"
        )

    def metadata_stable_leader_id(
        self,
        *,
        timeout_s: float,
        stable_observations: int = 3,
        interval_s: float = 0.25,
    ) -> int | None:
        last_leader: int | None = None
        observed = 0

        def current_stable_leader() -> int | None:
            nonlocal last_leader, observed
            leader_id = self.metadata_leader_id_once(
                # Poll cadence and per-request latency are independent. A
                # 250ms status deadline was too aggressive under loaded CI and
                # amplified transient scheduler delay into a false outage.
                request_timeout_s=1.0
            )
            if leader_id is None:
                last_leader = None
                observed = 0
                return None
            if leader_id == last_leader:
                observed += 1
            else:
                last_leader = leader_id
                observed = 1
            return leader_id if observed >= stable_observations else None

        return wait_until(
            current_stable_leader,
            timeout_s=timeout_s,
            interval_s=interval_s,
            ready_when=lambda value: value is not None,
        )

    def metadata_leader_public_url(self, *, timeout_s: float = 30.0) -> str:
        leader_id = self.metadata_stable_leader_id(timeout_s=timeout_s)
        if leader_id is None:
            raise AssertionError(
                "metadata leader unavailable; "
                "last_statuses="
                f"{_metadata_status_observations(self.last_metadata_statuses)!r}\n"
                f"{self.debug_logs()}"
            )
        return self.metadata_public_urls[leader_id - 1]

    def restore_url(self, *, timeout_s: float) -> str:
        # Distributed restore jobs live on metadata. The data gateway can
        # produce a backup but has no durable restore job store.
        # Callers supply their own credentials, including for denial tests.
        index = self.wait_for_metadata_work_owner(timeout_s=timeout_s)
        return antfly_public_api_url(
            self.metadata_admin_urls[index], root=ANTFLY_PUBLIC_API_ROOT
        )

    def backup_url(self, *, timeout_s: float) -> str:
        if self.backend == "quepaxa":
            return self.data_api_urls[0]
        return self.metadata_leader_public_url(timeout_s=timeout_s)

    def stop(self, *, test_failed: bool = False) -> None:
        if test_failed and os.environ.get("ANTFLY_E2E_NATIVE_STACKS") == "1":
            stacks = native_stack_dumps(
                (f"{label}-{index}", proc)
                for label, procs in (
                    ("data", self.data_procs),
                    ("metadata", self.metadata_procs),
                )
                for index, proc in enumerate(procs, start=1)
            )
            try:
                (self.root / "native-stacks.log").write_text(stacks, encoding="utf-8")
            except OSError as exc:
                print(f"Unable to preserve native failure stacks: {exc}", flush=True)

        if not self._metadata_probe_executor_shutdown:
            self._metadata_probe_executor.shutdown(wait=True, cancel_futures=True)
            self._metadata_probe_executor_shutdown = True
        from process_lifecycle import stop_processes

        # Data nodes finish before metadata stops. Within each role all nodes
        # are signalled first; listener leases remain held until every exit.
        failures = []
        for attribute in ("data_procs", "metadata_procs"):
            try:
                stop_processes(list(reversed(getattr(self, attribute))))
            except Exception as error:  # noqa: BLE001 - drain both roles before reporting shutdown failures
                failures.append(error)
            else:
                setattr(self, attribute, [])
        if failures:
            # Keep ownership, logs, roots and listener leases for unreaped
            # processes. Still attempt both role stages before reporting.
            maybe_preserve_tempdir(self.tempdir, failed=True)
            raise ExceptionGroup("cluster shutdown failed", failures)
        self.port_reservations.close()

        for handle in [*self.data_log_files, *self.metadata_log_files]:
            if not handle.closed:
                handle.close()
        if not maybe_preserve_tempdir(self.tempdir, failed=test_failed):
            self.tempdir.cleanup()


def test_restore_admission_replay_requires_same_key_and_job():
    def reply(status, **body):
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        return response

    unknown = reply(503, admission_outcome="unknown", idempotency_key="k", job_id="7")
    pending = _restore_admission_job_id(unknown, "k", None)
    assert _restore_admission_job_id(unknown, "k", pending) == "7"
    assert _restore_admission_job_id(reply(202, job_id="7"), "k", pending) == "7"
    with pytest.raises(AssertionError):
        _restore_admission_job_id(unknown, "other", pending)
    with pytest.raises(AssertionError):
        _restore_admission_job_id(reply(503, job_id="7"), "k", pending)
    with pytest.raises(AssertionError):
        _restore_admission_job_id(reply(202, job_id="8"), "k", pending)


def test_work_owner_follows_data_backend_and_ignores_stale_leader_report():
    from types import SimpleNamespace

    # A QuePaxa catalog can place a Raft shard. After losing its owner, the
    # first report can still name that voter. Index zero is a valid successor.
    reports = iter([5, 4])

    def snapshot(index, *, request_timeout_s):
        assert index == 2
        return {
            "merged_group_statuses": [
                {"group_id": 9, "leader_known": True, "leader_store_id": next(reports)}
            ]
        }

    cluster = SimpleNamespace(
        backend="quepaxa",
        data_backend="raft",
        data_node_ids=range(4, 7),
        metadata_snapshot=snapshot,
    )
    cluster.wait_for_group_leader = (
        ThreeByThreeBackupCluster.wait_for_group_leader.__get__(cluster)
    )
    assert (
        ThreeByThreeBackupCluster.wait_for_group_work_owner(
            cluster, None, "example", 9, catalog=2, excluded=1, timeout_s=3
        )
        == 0
    )


def test_quepaxa_metadata_worker_discovery_ignores_stale_assignments(tmp_path):
    from types import SimpleNamespace

    logs = [tmp_path / f"node-{node}.log" for node in range(1, 4)]
    logs[0].write_text("QuePaxa metadata work assigned node=1 generation=2\n")
    logs[1].write_text("QuePaxa metadata work assigned node=2 generation=3\n")
    logs[2].write_text("")
    cluster = SimpleNamespace(
        metadata_log_paths=logs,
        metadata_procs=[SimpleNamespace(poll=lambda: None) for _ in logs],
    )
    observe = ThreeByThreeBackupCluster.quepaxa_metadata_work_owner_once
    assert observe(cluster) == 1

    with logs[1].open("a") as log:
        log.write("QuePaxa metadata work suspended generation=3\n")
    assert observe(cluster) is None

    with logs[1].open("a") as log:
        log.write("QuePaxa metadata work assigned node=2 generation=3\n")
    assert observe(cluster) == 1

    logs[2].write_text("QuePaxa metadata work assigned node=3 generation=4\n")
    assert observe(cluster) == 2
    cluster.metadata_procs[2].poll = lambda: -9
    assert observe(cluster) is None


class PgwireBackupCluster(ThreeByThreeBackupCluster):
    auth_enabled = True

    def __init__(self, binary, pgwire_options, **options):
        self.pgwire_options = pgwire_options
        super().__init__(binary, **options)

    def _write_config(self):
        super()._write_config()
        self.pgwire_ports = self.port_reservations.reserve_many(len(self.data_node_ids))
        self.data_configs = []
        for index, port in enumerate(self.pgwire_ports):
            config = json.loads(self.config_path.read_text())
            config["pgwire"] = {
                "enabled": True,
                "bind_port": port,
                **self.pgwire_options,
            }
            path = self.root / f"pgwire-data-{index}.json"
            path.write_text(json.dumps(config))
            self.data_configs.append(path)

    def _data_listener_ports(self, index):
        return (*super()._data_listener_ports(index), self.pgwire_ports[index])

    def _data_command(self, index):
        command = super()._data_command(index)
        command[command.index("--config") + 1] = str(self.data_configs[index])
        return command


@pytest.fixture
@e2e_resource("antfly_process")
def three_by_three_backup_cluster(
    request: pytest.FixtureRequest,
) -> ThreeByThreeBackupCluster:
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    binaries = {}
    for role, setting in (
        ("metadata_binary", "ANTFLY_E2E_METADATA_BIN"),
        ("data_binary", "ANTFLY_E2E_DATA_BIN"),
        ("cli_binary", "ANTFLY_CLI_BIN"),
    ):
        if configured := os.environ.get(setting):
            path = Path(resolve_binary_path(configured))
            assert path.is_file(), f"{setting} does not point to a binary: {path}"
            binaries[role] = str(path)

    if len(binaries) < 3:
        resolved = Path(binary)
        if resolved.name != "antfly":
            pytest.skip("3x3 E2E requires the antfly binary for unspecified roles")
        if not resolved.exists():
            pytest.skip(f"antfly binary not built for unspecified roles: {resolved}")

    options = getattr(request, "param", None)
    with ExitStack() as stack:
        if isinstance(options, dict):
            options = options.copy()
            if fixture := options.pop("inference_config_fixture", None):
                options["inference_config"] = request.getfixturevalue(fixture)
            if options.pop("shared_document_artifacts", False):
                from test_secrets import TableObjectStorage

                document_artifacts = TableObjectStorage()
                stack.callback(document_artifacts.close)
                options["document_artifacts"] = document_artifacts
        if isinstance(options, dict) and "pgwire" in options:
            cluster = PgwireBackupCluster(
                binary, options.pop("pgwire"), **binaries, **options
            )
        elif isinstance(options, dict) and "backend" in options:
            cluster = ThreeByThreeBackupCluster(binary, **binaries, **options)
        else:
            cluster = ThreeByThreeBackupCluster(
                binary, online_merge_enabled=options, **binaries
            )
        try:
            if cluster.quorum_ranked_sql:
                # Establish the capability while every voter is live. Recovery
                # must reopen this exact activation without a second enrollment.
                state = _ranked_control(cluster, "status")
                assert state["epoch"] == 0 and not state["active"]
                assert _ranked_control(cluster, "activate", state["epoch"])["active"]
            yield cluster
        finally:
            report = getattr(request.node, "rep_call", None)
            cluster.stop(test_failed=bool(report and report.failed))


def test_table_backup_restore_round_trip(backup_api):
    table_name = f"backup_restore_{time.time_ns()}"
    backup_id = f"backup-{time.time_ns()}"

    created = backup_api.create_table(
        table_name, num_shards=1, description="backup restore docs"
    )
    assert created["name"] == table_name
    assert "full_text_index_v0" in created["indexes"]

    docs = {
        "doc:db": {
            "title": "Distributed Databases",
            "content": "Distributed databases replicate state across nodes and coordinate writes with consensus.",
        },
        "doc:vector": {
            "title": "Vector Search",
            "content": "Vector search uses embeddings to retrieve semantically similar documents.",
        },
        "doc:raft": {
            "title": "Raft Consensus",
            "content": "Raft coordinates leaders and followers to keep replicated logs consistent.",
        },
    }
    batch = backup_api.batch_write(table_name, inserts=docs, sync_level="full_text")
    assert batch["inserted"] == len(docs)
    assert wait_until(
        lambda: _top_hit(backup_api, table_name, "distributed consensus", "doc:db"),
        timeout_s=60.0,
        interval_s=1.0,
    )

    with tempfile.TemporaryDirectory(prefix="antfly-backup-") as backup_dir:
        location = _file_location(backup_dir)

        backup = backup_api.backup_table(
            table_name, backup_id=backup_id, location=location
        )
        assert backup["backup"] == "successful"

        deleted = backup_api.delete_table(table_name)
        assert deleted == {}

        _wait_until_table_absent(backup_api, table_name, timeout_s=10.0, interval_s=0.5)
        _wait_until_absent(
            backup_api, table_name, "doc:db", timeout_s=10.0, interval_s=0.5
        )

        restore = backup_api.restore_table(
            table_name, backup_id=backup_id, location=location
        )
        assert restore == {"restore": "triggered"}

        restored_doc = wait_until(
            lambda: _lookup_doc(backup_api, table_name, "doc:db"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        assert restored_doc is not None, "restored document did not reappear"
        assert restored_doc["title"] == "Distributed Databases"
        assert "consensus" in restored_doc["content"]
        assert wait_until(
            lambda: _top_hit(backup_api, table_name, "distributed consensus", "doc:db"),
            timeout_s=60.0,
            interval_s=1.0,
        )


def test_portable_restore_reconciles_multiple_indexed_producers(backup_api, tmp_path):
    table = f"backup_indexed_producers_{time.time_ns()}"
    backup_api.create_table(table, num_shards=1)
    for name, field in (("head", "title"), ("parts", "body")):
        backup_api.put(
            f"/tables/{table}/artifacts/{name}/enrichment",
            {
                "kind": "chunk",
                "field": field,
                "chunk_size": 64,
                "full_text_index": True,
            },
        )
        index = f"{name}_ft"
        backup_api.create_index(
            table,
            index,
            {"type": "full_text", "field": "text", "sources": [{"artifact": name}]},
        )
        backup_api.wait_index_ready(
            table, index, timeout_s=30, interval_s=0.25, until="complete"
        )

    def chunks():
        return backup_api.get(
            f"/tables/{table}/documents/source?fields=_chunks&artifact_view=seed"
        )["_chunks"]

    # Deliberately split a short input the configured chunker would keep whole.
    doc = {"title": "Subject", "body": "abcdefghijklmno"}
    parts = [
        {"_chunk_id": 0, "_content": "abcdef", "_start_char": 0, "_end_char": 6},
        {"_chunk_id": 1, "_content": "ghijklmno", "_start_char": 6, "_end_char": 15},
    ]
    backup_api.batch_write(
        table,
        inserts={"source": {**doc, "_chunks": {"parts": parts}}},
        sync_level="full_index",
    )
    assert chunks()["parts"] == parts
    location = _file_location(tmp_path)
    backup_api.backup_table(
        table, backup_id="producers", location=location, backup_format="portable"
    )
    backup_api.delete_table(table)
    _wait_until_table_absent(backup_api, table, timeout_s=10, interval_s=0.5)
    backup_api.restore_table(table, backup_id="producers", location=location)
    assert wait_until(
        lambda: _lookup_doc(backup_api, table, "source"), timeout_s=30, interval_s=0.5
    ), backup_api.debug_logs()
    assert chunks()["parts"] == parts
    backup_api.batch_write(
        table, inserts={"source": {**doc, "tag": "edited"}}, sync_level="full_index"
    )
    assert chunks()["parts"] == parts


@pytest.mark.parametrize("backup_format", ["portable", "native"])
def test_table_backup_restore_round_trip_managed_chunked_semantic(
    backup_api, rate_limited_openai_embedder, backup_format: str
):
    table_name = f"backup_{backup_format}_chunked_semantic_{time.time_ns()}"
    backup_id = f"backup-{backup_format}-chunked-semantic-{time.time_ns()}"

    created = backup_api.create_table(
        table_name, num_shards=1, description="chunked semantic backup docs"
    )
    assert created["name"] == table_name
    rate_limited_openai_embedder.allow_all_requests()

    assert_created_index(
        backup_api.create_index(
            table_name,
            "semantic_chunked_idx",
            {
                "name": "semantic_chunked_idx",
                "type": "embeddings",
                "field": "content",
                "dimension": 3,
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": rate_limited_openai_embedder.url,
                },
                "chunker": {
                    "provider": "antfly",
                    "model": "fixed-bert-tokenizer",
                    "store_chunks": True,
                    "text": {
                        "target_tokens": 4,
                        "overlap_tokens": 1,
                        "separator": " ",
                    },
                },
            },
        ),
        "semantic_chunked_idx",
        "embeddings",
    )

    backup_api.wait_index_ready(
        table_name,
        "semantic_chunked_idx",
        timeout_s=30.0,
        interval_s=0.5,
        until="complete",
    )

    batch = backup_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "Alpha backup",
                "content": "alpha body alpha body alpha body alpha body alpha tail",
            },
            "doc:b": {
                "title": "Beta backup",
                "content": "beta body beta body beta body beta tail",
            },
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 2

    before_scan = wait_until(
        lambda: _chunked_doc(
            backup_api, table_name, "doc:a", "semantic_chunked_idx_chunks"
        ),
        timeout_s=60.0,
        interval_s=1.0,
    )
    assert before_scan is not None

    assert wait_until(
        lambda: _semantic_top_hit(
            backup_api, table_name, "alpha concept", "semantic_chunked_idx", "doc:a"
        ),
        timeout_s=120.0,
        interval_s=1.0,
    )

    before_chunks = before_scan[0]["_chunks"]["semantic_chunked_idx_chunks"]
    assert len(before_chunks) >= 2
    before_status = backup_api.wait_index_ready(
        table_name,
        "semantic_chunked_idx",
        timeout_s=60.0,
        interval_s=0.5,
        until="complete",
        require_query_fresh=True,
    )
    before_readiness_incarnation = before_status["incarnation"]
    before_coverage = {
        key: before_status["coverage"][key]
        for key in (
            "config_fingerprint",
            "source_total",
            "covered",
            "produced",
            "complete",
            "healthy",
        )
    }
    before_counts = {
        key: before_status[key]
        for key in ("total_indexed", "doc_count", "query_visible_doc_count")
    }

    with tempfile.TemporaryDirectory(
        prefix="antfly-backup-chunked-semantic-"
    ) as backup_dir:
        location = _file_location(backup_dir)

        backup = backup_api.backup_table(
            table_name,
            backup_id=backup_id,
            location=location,
            backup_format=backup_format,
        )
        assert backup["backup"] == "successful"
        if backup_format == "native":
            rate_limited_openai_embedder.deny_requests()
        embedder_before_restore = rate_limited_openai_embedder.stats()

        deleted = backup_api.delete_table(table_name)
        assert deleted == {}

        _wait_until_table_absent(backup_api, table_name, timeout_s=10.0, interval_s=0.5)
        _wait_until_absent(
            backup_api, table_name, "doc:a", timeout_s=10.0, interval_s=0.5
        )

        restore = backup_api.restore_table(
            table_name, backup_id=backup_id, location=location
        )
        assert restore == {"restore": "triggered"}

        restored_doc = wait_until(
            lambda: _lookup_doc(backup_api, table_name, "doc:a"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        assert restored_doc is not None
        assert restored_doc["title"] == "Alpha backup"

        after_status = backup_api.wait_index_ready(
            table_name,
            "semantic_chunked_idx",
            timeout_s=180.0,
            interval_s=1.0,
            until="complete",
            require_query_fresh=True,
        )
        if backup_format == "native":
            assert after_status["incarnation"] == before_readiness_incarnation
            assert {
                key: after_status["coverage"].get(key) for key in before_coverage
            } == before_coverage
            assert {
                key: after_status.get(key) for key in before_counts
            } == before_counts

            semantic_after = _dense_top_hit(
                backup_api,
                table_name,
                [1.0, 0.0, 0.0],
                "semantic_chunked_idx",
                "doc:a",
            )
            assert semantic_after is not None, {
                "status": after_status,
                "logs": backup_api.debug_logs(),
            }
            assert rate_limited_openai_embedder.stats() == embedder_before_restore
        else:
            semantic_after = wait_until(
                lambda: _semantic_top_hit(
                    backup_api,
                    table_name,
                    "alpha concept",
                    "semantic_chunked_idx",
                    "doc:a",
                ),
                timeout_s=120.0,
                interval_s=1.0,
            )
            if semantic_after is None:
                after_query = backup_api.query_table(
                    table_name,
                    {
                        "semantic_search": "alpha concept",
                        "indexes": ["semantic_chunked_idx"],
                        "hierarchy": {"group_by": {"level": "source"}},
                        "limit": 5,
                        "fields": ["title", "_chunks", "_embeddings"],
                    },
                )
                raise AssertionError(
                    "portable semantic restore query did not recover; "
                    f"status={after_status}, query={after_query}, "
                    f"logs={backup_api.debug_logs()}"
                )

        after_scan = wait_until(
            lambda: _chunked_doc(
                backup_api, table_name, "doc:a", "semantic_chunked_idx_chunks"
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )
        assert after_scan is not None
        assert after_scan[0]["title"] == "Alpha backup"
        after_chunks = after_scan[0]["_chunks"]["semantic_chunked_idx_chunks"]
        assert len(after_chunks) >= 2


def test_cluster_backup_restore_round_trip(backup_api):
    table_a = f"cluster_backup_a_{time.time_ns()}"
    table_b = f"cluster_backup_b_{time.time_ns()}"
    backup_id = f"cluster-backup-{time.time_ns()}"

    for table_name, title in (
        (table_a, "Cluster Backup Alpha"),
        (table_b, "Cluster Backup Beta"),
    ):
        created = backup_api.create_table(
            table_name, num_shards=1, description=f"{table_name} docs"
        )
        assert created["name"] == table_name
        batch = backup_api.batch_write(
            table_name,
            inserts={
                "doc:1": {
                    "title": title,
                    "content": f"{title} survives backup and restore.",
                }
            },
            sync_level="full_text",
        )
        assert batch["inserted"] == 1
        assert wait_until(
            lambda tn=table_name, title=title, doc_id="doc:1": _top_hit(
                backup_api, tn, title.lower(), doc_id
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )

    with tempfile.TemporaryDirectory(prefix="antfly-cluster-backup-") as backup_dir:
        location = _file_location(backup_dir)

        backup = backup_api.cluster_backup(backup_id=backup_id, location=location)
        assert backup["backup_id"] == backup_id
        assert backup["status"] == "completed"
        assert {table["name"] for table in backup["tables"]} == {table_a, table_b}

        listed = backup_api.list_backups(location=location)
        backups = listed["backups"]
        matched = [item for item in backups if item["backup_id"] == backup_id]
        assert len(matched) == 1
        assert set(matched[0]["tables"]) == {table_a, table_b}

        backup_api.delete_table(table_a)
        backup_api.delete_table(table_b)
        _wait_until_table_absent(backup_api, table_a, timeout_s=10.0, interval_s=0.5)
        _wait_until_table_absent(backup_api, table_b, timeout_s=10.0, interval_s=0.5)
        _wait_until_absent(backup_api, table_a, "doc:1", timeout_s=10.0, interval_s=0.5)
        _wait_until_absent(backup_api, table_b, "doc:1", timeout_s=10.0, interval_s=0.5)

        restore = backup_api.cluster_restore(
            backup_id=backup_id,
            location=location,
            restore_mode="fail_if_exists",
        )
        assert restore["status"] == "completed"
        assert restore["committed_table_count"] == 2
        assert restore["triggered_table_count"] == 0
        assert restore["skipped_table_count"] == 0
        assert restore["failed_table_count"] == 0

        for table_name, expected_title in (
            (table_a, "Cluster Backup Alpha"),
            (table_b, "Cluster Backup Beta"),
        ):
            restored_doc = wait_until(
                lambda tn=table_name: _lookup_doc(backup_api, tn, "doc:1"),
                timeout_s=60.0,
                interval_s=1.0,
            )
            assert restored_doc is not None
            assert restored_doc["title"] == expected_title


@pytest.mark.parametrize("three_by_three_backup_cluster", [False], indirect=True)
def test_three_by_three_online_merge_explicitly_disabled(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_online_document_merge(three_by_three_backup_cluster, expect_online=False)


def _seed_online_merge_setup_docs(cluster, session, table_name, documents):
    # Initial corpus construction is not the transaction under test. Bound
    # its per-request UNIQUE/FK planning and routed ReadIndex fanout instead of
    # repeatedly restarting one large prepare when placement is converging.
    # Faulted retained-tail writes below intentionally remain atomic batches.
    batch = {}
    for key, value in documents.items():
        batch[key] = value
        if len(batch) == 8:
            _seed_cluster_docs_when_writable(cluster, session, table_name, batch)
            batch = {}
    if batch:
        _seed_cluster_docs_when_writable(cluster, session, table_name, batch)


@pytest.mark.parametrize(
    "code,status,offline_data",
    [
        ("transaction_precommit_read_unavailable", None, ()),
        ("transaction_precommit_aborted", None, ()),
        ("transaction_precommit_aborted", "aborted", (0,)),
        ("constraint_activation_pending", None, ()),
    ],
)
def test_setup_batch_retries_explicit_precommit_rejection(
    monkeypatch, code, status, offline_data
):
    from types import SimpleNamespace

    unavailable = requests.Response()
    unavailable.status_code = 503
    unavailable._content = json.dumps(
        {"code": code, "status": status, "retryable": True, "retry_after_ms": 100}
    ).encode()
    success = requests.Response()
    success.status_code = 200
    success._content = b'{"inserted":1}'
    responses = iter((unavailable, success))
    calls = []

    def post(url, **kwargs):
        calls.append((url, kwargs["json"]))
        return next(responses)

    monkeypatch.setattr(time, "sleep", lambda _: None)
    health_checks = []
    cluster = SimpleNamespace(
        assert_processes_alive=lambda **options: health_checks.append(options),
        data_api_urls=["http://first", "http://second"],
    )
    result = _batch_cluster_docs_when_writable(
        cluster,
        SimpleNamespace(post=post),
        "rows",
        inserts={"a": {"value": 1}},
        offline_data=offline_data,
    )
    assert result == {"inserted": 1}
    assert len(calls) == 2 and calls[0] == calls[1]
    host = "second" if 0 in offline_data else "first"
    assert calls[0][0] == f"http://{host}/tables/rows/batch"
    assert health_checks == (
        [{"offline_data": offline_data}] * 2 if offline_data else [{}] * 2
    )


def test_setup_batch_preserves_identity_after_split_conflict():
    from types import SimpleNamespace

    responses = iter(
        ((409, b"batch transaction conflicted"), (201, b'{"status":"committed"}'))
    )
    calls = []

    def post(url, *, headers, json, timeout):
        calls.append((url, headers, json))
        response = requests.Response()
        response.status_code, response._content = next(responses)
        return response

    result = _batch_cluster_docs_when_writable(
        SimpleNamespace(
            assert_processes_alive=lambda: None, data_api_urls=["http://fixture"]
        ),
        SimpleNamespace(post=post),
        "rows",
        inserts={"a": {"value": 1}},
        idempotency_key="7:before-serial-drain",
    )
    assert result == {"status": "committed"}
    assert len(calls) == 2 and calls[0] == calls[1]
    assert calls[0][1] == {"Idempotency-Key": "7:before-serial-drain"}


@pytest.mark.parametrize(
    "changes",
    [
        {"code": "transaction_outcome_unknown"},
        {"code": "constraint_violation"},
        {"code": []},
        {"code": {}},
        {"retryable": False},
        {"status": "committed_pending"},
        {"transaction_id": "opaque"},
        {"retry_after_ms": True},
    ],
)
def test_setup_batch_does_not_retry_ambiguous_outcomes(changes):
    from types import SimpleNamespace

    response = requests.Response()
    response.status_code = 503
    response.request = requests.Request(
        "POST", "http://fixture/tables/rows/batch"
    ).prepare()
    response._content = json.dumps(
        {"code": "transaction_precommit_read_unavailable", "retryable": True, **changes}
    ).encode()
    calls = []

    def post(*args, **kwargs):
        calls.append(args)
        return response

    cluster = SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://fixture"],
        debug_logs=lambda: "fixture logs",
    )
    with pytest.raises(AssertionError, match="POST .* failed"):
        _batch_cluster_docs_when_writable(
            cluster,
            SimpleNamespace(post=post),
            "rows",
            inserts={"a": {}},
            timeout_s=0.05,
        )
    assert len(calls) == 1


@pytest.mark.parametrize("first_applied", [False, True])
def test_setup_root_enrollment_recovers_exact_identity(monkeypatch, first_applied):
    from types import SimpleNamespace

    proof = {
        "identity": {
            "metadata_incarnation": "e" * 32,
            "node_id": 8,
            "store_id": 8,
            "root_incarnation": "317",
            "public_key": "aa" * 32,
        },
        "signature": "bb" * 64,
    }
    applied = False
    submissions = []

    def post(url, *, data, **_):
        nonlocal applied
        request = json.loads(data)
        response = requests.Response()
        if "store_root_enroll" in request:
            submissions.append((url, request))
            if len(submissions) == 1:
                applied = first_applied
                response.status_code = 503
                response.headers["X-Antfly-Raft-Mutation-Outcome"] = "unknown-v1"
                return response
            applied = True
        response.status_code = 200 if applied else 404
        response._content = json.dumps(proof["identity"]).encode()
        return response

    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setitem(globals(), "internal_service_headers", dict)
    monkeypatch.setitem(globals(), "setting_authority_header", lambda *_: {})
    monkeypatch.setitem(globals(), "wait_until", lambda observation, **_: observation())
    cluster = SimpleNamespace(
        backend="quepaxa",
        metadata_admin_urls=["http://first", "http://second", "http://third"],
    )

    ThreeByThreeBackupCluster._enroll_root_internally(cluster, proof)

    assert len(submissions) == (1 if first_applied else 2)
    assert all(request == {"store_root_enroll": proof} for _, request in submissions)
    if not first_applied:
        assert submissions[0][0] != submissions[1][0]


@pytest.mark.parametrize(
    "body",
    [
        b"write outcome unknown",
        b'{"code":"transaction_outcome_unknown","retryable":false}',
    ],
)
def test_setup_batch_observes_unknown_outcomes_without_replaying(body):
    from types import SimpleNamespace

    calls = []

    def post(url, **_):
        calls.append(("POST", url))
        response = requests.Response()
        response.status_code = 409
        response._content = body
        return response

    def get(url, *, params, **_):
        assert params == {"consistency": "read_index"}
        calls.append(("GET", url))
        response = requests.Response()
        response.status_code = 200 if url.endswith("/inserted") else 404
        response._content = b'{"value":1}'
        return response

    cluster = SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://fixture"],
    )
    assert (
        _batch_cluster_docs_when_writable(
            cluster,
            SimpleNamespace(post=post, get=get),
            "rows",
            inserts={"inserted": {"value": 1}},
            deletes=("deleted",),
        )
        is None
    )
    assert calls == [
        ("POST", "http://fixture/tables/rows/batch"),
        ("GET", "http://fixture/tables/rows/documents/inserted"),
        ("GET", "http://fixture/tables/rows/documents/deleted"),
    ]


@pytest.mark.parametrize("count", [0, 1, 8, 9, 35, 36])
def test_online_merge_setup_batches_preserve_complete_corpus(monkeypatch, count):
    documents = {f"key:{i}": {"id": i} for i in range(count)}
    calls = []

    def seed(cluster, session, table, batch):
        assert (cluster, session, table) == ("cluster", "session", "rows")
        calls.append(batch)

    monkeypatch.setitem(globals(), "_seed_cluster_docs_when_writable", seed)
    _seed_online_merge_setup_docs("cluster", "session", "rows", documents)
    assert all(1 <= len(batch) <= 8 for batch in calls)
    assert [item for batch in calls for item in batch.items()] == list(
        documents.items()
    )
    assert len(calls) == (count + 7) // 8


def test_online_merge_setup_batches_stop_on_ambiguous_failure(monkeypatch):
    calls = []

    def seed(_cluster, _session, _table, batch):
        calls.append(batch)
        raise AssertionError("transaction outcome unknown")

    monkeypatch.setitem(globals(), "_seed_cluster_docs_when_writable", seed)
    with pytest.raises(AssertionError, match="transaction outcome unknown"):
        _seed_online_merge_setup_docs(
            None, None, "rows", {f"key:{i}": {"id": i} for i in range(36)}
        )
    assert len(calls) == 1
    assert len(calls[0]) == 8


def _admit_metadata_transition(
    submit, observe, *, timeout_s=30, clock=time.monotonic, sleep=time.sleep
):
    """After uncertain submission, observe durable identity without resubmitting."""
    deadline = clock() + timeout_s
    observation_only = False
    last = None
    while (remaining := deadline - clock()) > 0:
        if observation_only:
            try:
                if observe(remaining):
                    assert clock() <= deadline, (
                        "metadata transition observation exceeded its deadline"
                    )
                    return
            except (requests.Timeout, requests.ConnectionError) as error:
                last = str(error)
        else:
            try:
                response = submit(remaining)
            except (requests.Timeout, requests.ConnectionError) as error:
                observation_only = True
                last = str(error)
                continue
            last = (response.status_code, dict(response.headers), response.text)
            if response.status_code == 202:
                assert clock() <= deadline, (
                    "metadata transition submission exceeded its deadline"
                )
                return
            outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
            not_admitted = (
                response.headers.get(
                    "X-Antfly-Metadata-Mutation-Not-Admitted", ""
                ).lower()
                == "true"
            )
            if (
                response.status_code == 503
                and outcome == "unknown-v1"
                and not not_admitted
            ):
                observation_only = True
                continue
            assert response.status_code == 503 and (
                outcome == "not-applied-v1"
                or (outcome == "not-proposed-v1" and not_admitted)
            ), last
        sleep(min(0.1, max(0, deadline - clock())))
    raise AssertionError(f"metadata transition admission deadline exceeded: {last}")


def _exercise_online_document_merge(
    cluster,
    *,
    restore_before_merge=False,
    after_accept=None,
    before_merge=None,
    expect_online=True,
    reverse_merge=False,
    first_merge_range=0,
    table_name=None,
    schema=None,
    indexes=None,
    documents=None,
    timings=None,
    request_headers=None,
    offline_data_after_accept: tuple[int, ...] = (),
) -> str:
    table_name = table_name or f"online_merge_{time.time_ns()}"
    session = requests.Session()
    session.headers.update({"Content-Type": "application/json", "Connection": "close"})
    if request_headers is not None:
        session.headers.update(request_headers)
    table_config = {
        "num_shards": 3,
        "description": "online merge admission and receiver receipts",
    }
    if schema is not None:
        table_config["schema"] = schema
    if indexes is not None:
        table_config["indexes"] = indexes
    if restore_before_merge:
        table_name, _ = _three_by_three_cluster_backup_restore(cluster, session=session)
    else:
        _create_full_roster_table(
            cluster,
            session,
            table_name,
            table_config,
        )
    if timings:
        timings.mark("parent.create")
    assert wait_until(
        lambda: cluster.fully_replicated_topology(table_name) or None,
        timeout_s=90.0,
        interval_s=0.5,
    ), cluster.debug_logs()
    if timings:
        timings.mark("parent.replicated_topology")
    if schema and (schema.get("unique_constraints") or schema.get("foreign_keys")):
        assert _wait_for_constraints_enforced(
            session, cluster.data_api_urls[0], table_name
        ), cluster.debug_logs()
    if timings:
        timings.mark("parent.constraints_enforced")
    documents = (
        documents
        if documents is not None
        else {
            "0:large": {
                "title": "immutable source",
                "payload": "x" * (2 * 1024 * 1024),
            },
            "0:small": {"title": "source companion"},
            "8:base": {"title": "receiver base"},
            "z:untouched": {"title": "unrelated range"},
        }
    )
    # Keep the large single-owner write outside the cross-shard transaction's
    # lower aggregate prepare limit while exercising snapshot row chunks.
    _seed_cluster_docs_when_writable(
        cluster, session, table_name, {"0:large": documents["0:large"]}
    )
    _seed_online_merge_setup_docs(
        cluster,
        session,
        table_name,
        {key: value for key, value in documents.items() if key != "0:large"},
    )
    if timings:
        timings.mark("parent.seed")
    if before_merge is not None:
        before_merge(cluster, session, table_name, documents)
    metadata_count = len(cluster.metadata_admin_urls)
    next_probe = 0
    offline_data = ()

    def current_topology():
        nonlocal next_probe
        cluster.assert_processes_alive(offline_data=offline_data)
        if cluster.backend == "raft":
            leader = cluster.metadata_leader_id_once(request_timeout_s=1.0)
            if leader is None:
                return None
            index = leader - 1
        else:
            index = next_probe % metadata_count
            next_probe += 1
        try:
            response = cluster.metadata_snapshot_response(index, request_timeout_s=2.0)
        except requests.RequestException:
            return None
        if response.status_code in (503, 504):
            return None
        return index, _check_response(response)

    initial = wait_until(current_topology, timeout_s=20.0, interval_s=0.25)
    assert initial is not None, cluster.debug_logs()
    next_route, snapshot = initial
    # Creation records the authoritative identity; logical-name annotations on
    # diagnostic snapshots are best effort and can be absent during recovery.
    table_id = cluster.table_ids[table_name]
    catalog_table = next(
        value for value in snapshot["tables"] if int(value["table_id"]) == table_id
    )
    physical_name = quote(catalog_table["name"], safe="")
    ranges = sorted(
        (value for value in snapshot["ranges"] if int(value["table_id"]) == table_id),
        key=lambda value: value["start_key"],
    )
    pair = ranges[first_merge_range : first_merge_range + 2]
    if reverse_merge:
        pair.reverse()
    donor, receiver = (int(value["group_id"]) for value in pair)
    for key, expected_range in (
        ("0:large", ranges[0]),
        ("0:small", ranges[0]),
        ("8:base", ranges[1]),
        ("z:untouched", ranges[2]),
    ):
        assert expected_range["start_key"] <= key
        assert expected_range["end_key"] is None or key < expected_range["end_key"]
    if timings:
        timings.mark("merge.discover_donor_receiver")
    # This fixture exclusively owns its unique table and donor/receiver pair.
    # A lost reply converges through that durable identity, not another POST.

    def submit_merge(remaining):
        nonlocal next_route
        cluster.assert_processes_alive()
        route = next_route % len(cluster.metadata_admin_urls)
        next_route += 1
        return session.post(
            f"{cluster.metadata_admin_urls[route]}/internal/v1/tables/{physical_name}/merge",
            headers=internal_service_headers(),
            json={
                "donor_group_id": donor,
                "receiver_group_id": receiver,
                "allow_doc_identity_reassignment": True,
            },
            timeout=min(20, remaining),
        )

    def observe_merge(remaining):
        nonlocal next_route
        cluster.assert_processes_alive()
        route = next_route % len(cluster.metadata_admin_urls)
        next_route += 1
        response = cluster.metadata_snapshot_response(
            route, request_timeout_s=min(2, remaining)
        )
        if response.status_code in (503, 504):
            return False
        snapshot = _check_response(response)
        return any(
            int(value["donor_group_id"]) == donor
            and int(value["receiver_group_id"]) == receiver
            for value in snapshot.get("merge_transitions", [])
        )

    try:
        _admit_metadata_transition(submit_merge, observe_merge)
    except AssertionError as error:
        raise AssertionError(f"{error}\n{cluster.debug_logs()}") from error
    if timings:
        timings.mark("merge.admission")
    observed_online: dict | None = None
    if after_accept is not None:
        observed_online = after_accept(
            cluster, table_id, donor, receiver, table_name, documents
        )
        offline_data = offline_data_after_accept
    if timings:
        timings.mark("merge.fault_callback_complete")
    initial_scope = observed_online["scope"] if observed_online is not None else None
    last_transition: dict | None = None
    saw_completed = False
    last_observed_phase = None
    deadline = time.monotonic() + 180.0
    while time.monotonic() < deadline:
        current = current_topology()
        if current is None:
            time.sleep(0.1)
            continue
        _, snapshot = current
        transitions = [
            value
            for value in snapshot.get("merge_transitions", [])
            if int(value["donor_group_id"]) == donor
            and int(value["receiver_group_id"]) == receiver
        ]
        if transitions:
            last_transition = transitions[0]
            if initial_scope is not None:
                assert last_transition.get("online") is not None, (
                    f"online merge downgraded to ordinary: {last_transition!r}"
                )
            if not expect_online:
                assert last_transition.get("online") is None, last_transition
            if last_transition.get("online") is not None:
                observed_online = last_transition["online"]
                phase = observed_online.get("phase")
                if timings and phase != last_observed_phase:
                    timings.observe("merge.transition", merge_phase=phase)
                    last_observed_phase = phase
                if initial_scope is None:
                    initial_scope = observed_online["scope"]
                assert observed_online["scope"] == initial_scope, (
                    f"online merge replaced its admitted scope: {last_transition!r}"
                )
                if observed_online.get("phase") == "complete":
                    saw_completed = True
                    break
                assert observed_online.get("phase") != "cancelled", (
                    f"online merge canceled: {last_transition!r}\n{cluster.debug_logs()}"
                )
        elif observed_online is not None or (not expect_online and last_transition):
            # Completed transitions are retired after source release. A poll
            # can miss the brief terminal record, especially across elections;
            # require its removal AND the committed cutover, not a particular
            # observation cadence. Cancellation cannot satisfy this topology.
            live_groups = {
                int(value["group_id"])
                for value in snapshot["ranges"]
                if int(value["table_id"]) == table_id
            }
            if (
                donor not in live_groups
                and receiver in live_groups
                and len(live_groups) == 2
            ):
                saw_completed = True
                break
        time.sleep(0.1)
    if expect_online:
        assert observed_online is not None, (
            f"never admitted online: {last_transition!r}\n{cluster.debug_logs()}"
        )
    assert saw_completed, (
        f"{'online' if expect_online else 'guarded'} merge did not release source: "
        f"{last_transition!r}\n{cluster.debug_logs()}"
    )
    if timings:
        timings.mark("merge.complete_and_source_released")
    remaining = {
        int(value["group_id"])
        for value in snapshot["ranges"]
        if int(value["table_id"]) == table_id
    }
    assert donor not in remaining and receiver in remaining and len(remaining) == 2
    if len(cluster.data_node_ids) == 5:
        for group in remaining:
            assert {
                int(intent["record"]["local_node_id"])
                for intent in snapshot["placement_intents"]
                if int(intent["record"]["group_id"]) == group
            } == set(cluster.data_node_ids)
    if restore_before_merge:
        documents = {**_backup_source_docs(), **documents}
    for key, expected in documents.items():
        actual = wait_until(
            lambda key=key: _lookup_doc_from_url(
                session, cluster.data_api_urls[0], table_name, key
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        matches = actual is not None and all(
            actual.get(field) == value for field, value in expected.items()
        )
        if not matches:
            observations = []
            for api_url in cluster.data_api_urls:
                try:
                    response = session.get(
                        f"{api_url}/tables/{table_name}/documents/{key}", timeout=5
                    )
                    value = response.json() if response.status_code == 200 else None
                    observations.append(
                        {
                            "url": api_url,
                            "status": response.status_code,
                            "keys": sorted(value) if isinstance(value, dict) else None,
                            "title": value.get("title")
                            if isinstance(value, dict)
                            else None,
                            "payload_length": len(value.get("payload", ""))
                            if isinstance(value, dict)
                            else None,
                            "expected_payload_length": len(expected.get("payload", "")),
                            "id": value.get("_id") if isinstance(value, dict) else None,
                            "error": response.text[:256]
                            if response.status_code != 200
                            else None,
                        }
                    )
                except (requests.RequestException, ValueError) as exc:
                    observations.append({"url": api_url, "error": repr(exc)[:256]})
            assert matches, (
                f"restored online row mismatch {key!r}: {observations}\n{cluster.debug_logs()}"
            )
    if restore_before_merge:
        # The receiver now owns a wider range than its restore reservation.
        # Recover only a quorum, then write through both sides of that boundary.
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False, voters=(0, 1))
        for endpoint in cluster.data_api_urls[:2]:
            assert_workload_state(
                session, endpoint, table_name, table_id, rows=documents
            )
        updates = {
            key: {**documents[key], "after_merge_restart": True}
            for key in ("0:small", "8:base", "z:untouched")
        }
        counts = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table_name,
            inserts=updates,
            offline_data=(2,),
            offline_metadata=0,
        )
        assert counts is not None and counts["inserted"] == len(updates)
        documents.update(updates)
        for endpoint in cluster.data_api_urls[:2]:
            assert_workload_state(
                session, endpoint, table_name, table_id, rows=documents
            )
    if timings:
        timings.mark("verify.parent_rows")
    session.close()
    return table_name


def _quepaxa_backend(*, test_id="quepaxa", **options):
    return pytest.param(
        {"backend": "quepaxa", **options},
        id=test_id,
        marks=pytest.mark.skipif(
            os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
            reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
        ),
    )


def _replication_backends(**options):
    return pytest.mark.parametrize(
        "three_by_three_backup_cluster",
        [
            pytest.param({"backend": "raft", **options}, id="raft"),
            _quepaxa_backend(**options),
        ],
        indirect=True,
    )


both_replication_backends = _replication_backends()


@_replication_backends(auth_enabled=True, metadata_auth_enabled=False)
def test_store_root_enrollment_survives_cold_catalog(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    incarnation = cluster.metadata_snapshot(0)["status"]["metadata_incarnation"]
    proof = cluster._store_root_proof(cluster.data_node_ids[0], incarnation)
    with requests.Session() as session:
        _enroll_store_root_once(session, cluster.data_api_urls[0], proof)
        cluster.restart_cold_majority(metadata=True)
        response = session.post(
            cluster.data_api_urls[1] + "/store-roots/enrollment-status",
            json=proof["identity"],
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=15,
        )
        assert response.status_code == 200, response.text
        assert response.json() == proof["identity"]


@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [_quepaxa_backend(data_voters=6)], indirect=True
)
def test_quepaxa_initial_placement_spreads_shards(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    table = "initial_placement_spreads"
    cluster._enroll_store_roots()
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 2})

    assert wait_until(
        lambda: cluster.fully_replicated_topology(
            table, shard_count=2, replica_count=3
        ),
        timeout_s=90,
    ), cluster.debug_logs()
    snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)
    groups = {
        int(shard["group_id"])
        for shard in snapshot["ranges"]
        if int(shard["table_id"]) == cluster.table_ids[table]
    }
    rosters = {group: set() for group in groups}
    for intent in snapshot["placement_intents"]:
        record = intent["record"]
        nodes = rosters.get(int(record["group_id"]))
        if nodes is not None:
            nodes.add(int(record["local_node_id"]))
    assert sorted(map(len, rosters.values())) == [3, 3], rosters
    assert set().union(*rosters.values()) == set(cluster.data_node_ids), rosters


@both_replication_backends
def test_three_by_three_automatically_admits_online_document_merge(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_online_document_merge(three_by_three_backup_cluster)


@pytest.mark.parametrize("three_by_three_backup_cluster", [True], indirect=True)
def test_three_by_three_explicitly_enables_online_merge(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_online_document_merge(three_by_three_backup_cluster)


@_replication_backends(
    automatic_split_bytes=64 * 1024 * 1024, automatic_merge_age_ms=20_000
)
def test_three_by_three_automatically_merges_undersized_shards(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    cluster = three_by_three_backup_cluster
    table = f"automatic_merge_{time.time_ns()}"
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 2})
        initial = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=90,
        )
        assert initial, cluster.debug_logs()
        table_id, initial_groups = initial
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)
        receiver, donor = sorted(
            (
                shard
                for shard in snapshot["ranges"]
                if int(shard["group_id"]) in initial_groups
            ),
            key=lambda shard: shard["start_key"],
        )
        donor_key = donor["start_key"] + "preserved"
        donor_document = {"title": "document in the donor range"}
        _seed_cluster_docs_when_writable(
            cluster, session, table, {donor_key: donor_document}
        )
        merged = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=120,
        )
        assert merged, cluster.debug_logs()
        assert merged == (table_id, {int(receiver["group_id"])}), merged
        kept_key = donor["start_key"] + "after"
        kept_document = {"title": "write into the merged range"}
        _seed_cluster_docs_when_writable(
            cluster, session, table, {kept_key: kept_document}
        )
        for base in cluster.data_api_urls:
            for key, expected in {
                donor_key: donor_document,
                kept_key: kept_document,
            }.items():
                response = session.get(
                    f"{base}/tables/{table}/documents/{quote(key, safe='')}",
                    params={"consistency": "read_index"},
                    timeout=10,
                )
                assert _check_response(response)["title"] == expected["title"]


@_replication_backends(automatic_split_bytes=32 * 1024)
def test_three_by_three_automatically_splits_oversized_shard(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_cold_split_writes(
        three_by_three_backup_cluster, write_before_restart=True
    )


@_replication_backends(automatic_split_bytes=32 * 1024)
def test_oversized_split_accepts_first_cross_shard_write_after_cold_restart(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_cold_split_writes(
        three_by_three_backup_cluster, write_before_restart=False, cold_catalog=True
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(automatic_split_bytes=32 * 1024, data_voters=5)],
    indirect=True,
)
def test_five_voter_split_recovers_and_accepts_cross_shard_write(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _exercise_cold_split_writes(
        three_by_three_backup_cluster, write_before_restart=False
    )


def _create_full_roster_table(
    cluster: ThreeByThreeBackupCluster,
    session: requests.Session,
    table: str,
    definition: dict,
    *,
    timeout_s: float = 30.0,
) -> None:
    if len(cluster.data_node_ids) == 3:
        _create_cluster_table_when_admitted(
            cluster, session, table, definition, timeout_s=timeout_s
        )
        return
    tablespace = f"five_{time.time_ns()}"
    api_url = cluster.data_api_urls[0]
    space = session.post(
        f"{api_url}/tablespaces/{tablespace}",
        json={
            "placement_policy_json": json.dumps(
                {"desired_replica_count": len(cluster.data_node_ids)}
            )
        },
        timeout=30,
    )
    assert space.status_code == 201, (space.status_code, space.text)
    _create_cluster_table_when_admitted(
        cluster,
        session,
        table,
        {**definition, "tablespace_name": tablespace},
        timeout_s=timeout_s,
    )


def _prepare_oversized_split(
    cluster: ThreeByThreeBackupCluster,
    session: requests.Session,
    table: str,
    *,
    restored: bool = False,
    prefix: str = "doc",
) -> tuple[tuple[int, set[int]], dict]:
    if not restored:
        _create_full_roster_table(cluster, session, table, {"num_shards": 1})
    shard_count = 3 if restored else 1
    initial = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=shard_count),
        timeout_s=90.0,
        interval_s=0.5,
    )
    assert initial is not None, cluster.debug_logs()

    rows = {
        f"{prefix}:{index:03d}": {
            "rank": index,
            "payload": hashlib.shake_256(str(index).encode()).hexdigest(1024),
        }
        for index in range(96)
    }
    _batch_cluster_docs_when_writable(cluster, session, table, inserts=rows)
    split = wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=shard_count + 1),
        timeout_s=180.0,
        interval_s=0.5,
    )
    if split is None:
        snapshots = cluster.last_metadata_snapshots
        details = [
            {
                "split_transitions": snapshot.get("split_transitions", []),
                "merged_group_statuses": snapshot.get("merged_group_statuses", []),
            }
            for snapshot in snapshots
            if snapshot is not None
        ]
        pytest.fail(f"split did not publish: {details}\n{cluster.debug_logs()}")
    assert split[0] == initial[0] and initial[1] < split[1]
    return split, rows


def _exercise_cold_split_writes(
    cluster: ThreeByThreeBackupCluster,
    *,
    write_before_restart: bool,
    cold_catalog: bool = False,
    restored: bool = False,
) -> None:
    with requests.Session() as session:
        if restored:
            table, table_id = _three_by_three_cluster_backup_restore(
                cluster, session=session
            )
        else:
            table = f"size_split_{time.time_ns()}"
        split, rows = _prepare_oversized_split(
            cluster,
            session,
            table,
            restored=restored,
            prefix="8" if restored else "doc",
        )
        if restored:
            assert split[0] == table_id
            expected = {**_backup_source_docs(), **rows}
            for endpoint in cluster.data_api_urls:
                assert_workload_state(session, endpoint, table, table_id, rows=expected)
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
        ranges = {
            int(entry["group_id"]): entry
            for entry in snapshot["ranges"]
            if int(entry["table_id"]) == split[0]
        }
        assert set(ranges) == split[1]
        update_keys = []
        deletes = []
        for entry in ranges.values():
            shard_keys = [
                key
                for key in rows
                if key >= entry["start_key"]
                and (entry["end_key"] is None or key < entry["end_key"])
            ]
            if restored and not shard_keys:
                continue
            if restored:
                # Both split children must stay within the bounded middle shard.
                assert entry["start_key"] and entry["end_key"], entry
            assert len(shard_keys) >= 2, entry
            update_key, delete_key = shard_keys[:2]
            update_keys.append(update_key)
            deletes.append(delete_key)
        assert len(update_keys) == 2
        if restored:
            rows.update(_backup_source_docs())

        if write_before_restart:
            # Activate cross-shard admission while every voter is reachable
            # so this variant covers recovery of the durable protocol.
            before_restart = {
                key: {**rows[key], "updated_before_restart": True}
                for key in update_keys
            }
            _batch_cluster_docs_when_writable(
                cluster, session, table, inserts=before_restart
            )
            rows.update(before_restart)
        changes = {
            key: {**rows[key], "updated_after_restart": True} for key in update_keys
        }

        # Reopen both split ranges on a cold data majority. In the
        # first-write scenario, also reopen the catalog on a cold majority
        # whose original node is offline.
        if cold_catalog:
            cluster.restart_cold_majority(metadata=True)
        data_count = len(cluster.data_node_ids)
        quorum = data_count // 2 + 1
        cluster.restart_cold_majority(metadata=False, voters=tuple(range(quorum)))

        if cold_catalog:
            for voter in (1, 2):

                def recovered_catalog(voter=voter):
                    observed = cluster.metadata_snapshot(voter, request_timeout_s=5)
                    if observed is None:
                        return False
                    return {
                        int(entry["group_id"]): (entry["start_key"], entry["end_key"])
                        for entry in observed["ranges"]
                        if int(entry["table_id"]) == split[0]
                    } == {
                        group: (entry["start_key"], entry["end_key"])
                        for group, entry in ranges.items()
                    }

                assert wait_until(recovered_catalog, timeout_s=30), cluster.debug_logs()

        recovery_endpoints = cluster.data_api_urls[:quorum]

        def check_row(endpoint, key, expected):
            observed = None

            def row_matches(endpoint=endpoint, key=key, expected=expected):
                nonlocal observed
                try:
                    result = session.get(
                        f"{endpoint}/tables/{table}/documents/{key}",
                        params={"consistency": "read_index"},
                        timeout=5,
                    )
                except (requests.ConnectionError, requests.Timeout) as error:
                    observed = str(error)
                    return False
                observed = (result.status_code, result.text[:160])
                if result.status_code in (404, 503):
                    return result.status_code == 404 and expected is None
                result.raise_for_status()
                row = result.json()
                return expected is not None and all(
                    row.get(field) == value for field, value in expected.items()
                )

            assert wait_until(row_matches, timeout_s=30.0, interval_s=0.5), (
                f"split row {key!r} did not match at {endpoint}, "
                f"last observation {observed!r}\n{cluster.debug_logs()}"
            )

        for index, (key, expected) in enumerate(rows.items()):
            check_row(
                recovery_endpoints[index % len(recovery_endpoints)], key, expected
            )

        read_set = []
        if cold_catalog:
            for key in update_keys:
                observed = session.get(
                    f"{recovery_endpoints[0]}/tables/{table}/documents/{key}",
                    params={"consistency": "read_index"},
                    timeout=10,
                )
                assert observed.status_code == 200, observed.text
                version = observed.headers.get("X-Antfly-Version")
                assert version, observed.headers
                read_set.append({"table": table, "key": key, "version": version})

        # Update and delete one existing row in each range in a single
        # write-level batch while the minority remains offline.
        counts = _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts=changes,
            deletes=tuple(deletes),
            offline_data=tuple(range(quorum, data_count)),
            offline_metadata=0 if cold_catalog else None,
        )
        assert counts is not None, "post-split batch did not return an acknowledgement"
        assert counts["inserted"] == len(changes) and counts["deleted"] == len(deletes)
        if read_set:
            for key, expected in changes.items():
                check_row(recovery_endpoints[-1], key, expected)
            # Both recorded reads preceded the cross-range write. A later
            # transaction with these versions must leave both ranges intact.
            stale = session.post(
                f"{recovery_endpoints[-1]}/transactions/commit",
                json={
                    "sync_level": "write",
                    "read_set": read_set,
                    "tables": {
                        table: {
                            "inserts": {
                                key: {**row, "rank": -1} for key, row in changes.items()
                            }
                        }
                    },
                },
                timeout=30,
            )
            assert stale.status_code == 409, (stale.status_code, stale.text)
            outcome = stale.json()
            assert outcome["status"] == "aborted", outcome
            assert outcome["conflict"]["table"] == table, outcome
            assert outcome["conflict"]["key"] in update_keys, outcome

        for endpoint in recovery_endpoints:
            for key, expected in changes.items():
                check_row(endpoint, key, expected)
            for key in deletes:
                check_row(endpoint, key, None)


@both_replication_backends
def test_three_by_three_cluster_backup_restore_through_metadata_public_api(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, cold_restart_after_backup=True
    )


@both_replication_backends
@pytest.mark.parametrize("backup_format", ["native", "portable"])
def test_distributed_partial_backup_reuses_id_after_cold_catalog(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
    backup_format: str,
) -> None:
    cluster = three_by_three_backup_cluster
    first, second = "partial_backup_source", "partial_backup_later"
    backup_id = "partial-backup-retry"
    repository = cluster.root / "partial-backup-repository"
    repository.mkdir()
    connection = {
        "location": _file_location(repository),
        "connection": BACKUP_CONNECTION,
    }
    request = {
        **connection,
        "backup_id": backup_id,
        "table_names": [first, second],
        "format": backup_format,
    }
    aggregate_path = repository / f"{backup_id}-cluster-metadata.json"

    with requests.Session() as session:

        def create_and_seed(table, title):
            _create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": 1}
            )
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=1),
                timeout_s=90,
            )
            assert topology is not None, cluster.debug_logs()
            _seed_cluster_docs_when_writable(
                cluster, session, table, {"doc:1": {"title": title}}
            )
            return topology

        # Start on the normal coordinator, then resume the same identity
        # through a different public data gateway after catalog recovery.
        recovery_gateway = None

        def submit_backup():
            # Retry only a response proving the selected coordinator did not
            # handle the request. A lost reply may already have published it.
            def submit():
                url = recovery_gateway or cluster.backup_url(timeout_s=30)
                response = session.post(f"{url}/backup", json=request, timeout=30)
                if _is_metadata_not_leader_response(response):
                    return None
                assert response.status_code == 200, (
                    f"backup status={response.status_code} body={response.text}\n"
                    f"{cluster.debug_logs()}"
                )
                return _check_response(response)

            outcome = wait_until(
                submit, timeout_s=45, ready_when=lambda value: value is not None
            )
            assert outcome is not None, cluster.debug_logs()
            return outcome

        def published_backups():
            url = recovery_gateway or cluster.backup_url(timeout_s=30)
            response = session.get(f"{url}/backups", params=connection, timeout=30)
            return [
                entry
                for entry in _check_response(response)["backups"]
                if entry["backup_id"] == backup_id
            ]

        original = {first: create_and_seed(first, "Before the partial attempt")}
        partial = submit_backup()
        assert partial["status"] == "partial", partial
        tables = {entry["name"]: entry for entry in partial["tables"]}
        assert tables[first]["status"] == "completed", tables
        assert tables[second]["status"] == "failed", tables
        assert "not found" in tables[second]["error"], tables
        assert published_backups() == []
        assert not aggregate_path.exists()

        original[second] = create_and_seed(second, "Available for the retry")
        cluster.restart_cold_majority(metadata=True)
        recovery_gateway = cluster.data_api_urls[1]
        assert published_backups() == []
        retried = submit_backup()
        assert retried["status"] == "completed", retried
        assert {entry["name"] for entry in retried["tables"]} == {first, second}
        assert all(entry["status"] == "completed" for entry in retried["tables"])

        listed = published_backups()
        assert len(listed) == 1 and set(listed[0]["tables"]) == {first, second}, listed
        aggregate = json.loads(aggregate_path.read_text(encoding="utf-8"))
        assert {_backup_entry_public_name(entry) for entry in aggregate["tables"]} == {
            first,
            second,
        }
        for entry in aggregate["tables"]:
            table_id, groups = original[_backup_entry_public_name(entry)]
            manifest_path = repository / f"{entry['table_backup_id']}-metadata.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            assert manifest["format"] == backup_format, manifest
            assert int(manifest["table_id"]) == table_id, manifest
            (shard,) = manifest["shards"]
            assert {int(shard["group_id"])} == groups, shard
            snapshot = repository / shard["snapshot_path"]
            if backup_format == "native":
                assert snapshot.is_dir() and any(snapshot.iterdir()), shard
            else:
                assert snapshot.is_file() and snapshot.stat().st_size > 0, shard


@both_replication_backends
def test_distributed_cancel_running_restore_and_retry(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, cancel_first=True
    )


@both_replication_backends
def test_three_by_three_restore_recovers_after_coordinator_crash(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, crash_coordinator=True
    )


@both_replication_backends
def test_distributed_cluster_restore_rejects_damage_and_can_restore_healthy_selection(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, damage_sibling=True
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(data_voters=5)],
    indirect=True,
)
def test_five_voter_cluster_backup_restore_overwrites_public_table(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
) -> None:
    _three_by_three_cluster_backup_restore(
        three_by_three_backup_cluster, overwrite=True
    )


def _backup_source_docs() -> dict:
    return {
        "0:backup": {
            "title": "Three by Three Alpha",
            "content": "low range backup and restore coverage",
        },
        "8:backup": {
            "title": "Three by Three Middle",
            "content": "middle range backup and restore coverage",
        },
        "z:backup": {
            "title": "Three by Three Omega",
            "content": "high range backup and restore coverage",
        },
    }


@both_replication_backends
def test_published_restore_merges_online(three_by_three_backup_cluster):
    _exercise_online_document_merge(
        three_by_three_backup_cluster, restore_before_merge=True
    )


@_replication_backends(automatic_split_bytes=32 * 1024, shard_limits=(3, 4))
def test_published_restore_splits_under_write_load(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    with requests.Session() as session:
        table, table_id = _three_by_three_cluster_backup_restore(
            cluster, session=session
        )
        split, rows = _prepare_oversized_split(cluster, session, table, restored=True)
        assert split[0] == table_id
        expected = {**_backup_source_docs(), **rows}
        for endpoint in cluster.data_api_urls:
            assert_workload_state(session, endpoint, table, table_id, rows=expected)


@_replication_backends(automatic_split_bytes=32 * 1024, shard_limits=(3, 4))
def test_published_restore_splits_middle_range_and_recovers_cold_quorums(
    three_by_three_backup_cluster,
):
    _exercise_cold_split_writes(
        three_by_three_backup_cluster,
        write_before_restart=False,
        cold_catalog=True,
        restored=True,
    )


def _three_by_three_cluster_backup_restore(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
    *,
    damage_sibling: bool = False,
    crash_coordinator: bool = False,
    cancel_first: bool = False,
    overwrite: bool = False,
    cold_restart_after_backup: bool = False,
    session: requests.Session | None = None,
    table_name: str | None = None,
    table_config: dict | None = None,
    seed=None,
) -> tuple[str, int]:
    cluster = three_by_three_backup_cluster
    table_name = table_name or f"metadata_leader_backup_{time.time_ns()}"
    backup_id = f"metadata-leader-backup-{time.time_ns()}"
    if session is None:
        session = requests.Session()
    session.headers["Content-Type"] = "application/json"
    session.headers["Connection"] = "close"

    data_api_url = cluster.data_api_urls[0]
    _create_full_roster_table(
        cluster,
        session,
        table_name,
        table_config or {"num_shards": 3, "description": "backup and restore docs"},
    )

    original_topology = wait_until(
        lambda: cluster.fully_replicated_topology(table_name),
        timeout_s=90.0,
        interval_s=0.5,
    )
    assert original_topology is not None, (
        f"table did not reach full replication before backup\n{cluster.debug_logs()}"
    )
    original_table_id, original_group_ids = original_topology

    source_docs = _backup_source_docs()
    batch = (seed or _seed_cluster_docs_when_writable)(
        cluster, session, table_name, source_docs
    )
    if batch is not None:
        assert batch["inserted"] == len(source_docs)
    assert wait_until(
        lambda: (
            True
            if all(
                (doc := _lookup_doc_from_url(session, data_api_url, table_name, key))
                is not None
                and doc.get("title") == expected["title"]
                for key, expected in source_docs.items()
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    ), cluster.debug_logs()

    verify_checkpoint_cut = cold_restart_after_backup or overwrite
    checkpoint_hits = {
        "alpha": ["0:backup"],
        "middle": ["8:backup"],
        "omega": ["z:backup"],
        "tailupdate": [],
        "tailinsert": [],
    }
    if verify_checkpoint_cut:
        create_recovery_index(session, data_api_url, table_name)
        assert_recovery_index(
            session, data_api_url, table_name, expected=checkpoint_hits
        )

    backup_tables = [table_name]
    sibling = f"a_damaged_backup_sibling_{time.time_ns()}"
    sibling_topology = None
    if damage_sibling:
        _create_cluster_table_when_admitted(
            cluster, session, sibling, {"num_shards": 3}
        )
        sibling_topology = wait_until(
            lambda: cluster.fully_replicated_topology(sibling),
            timeout_s=90.0,
            interval_s=0.5,
        )
        assert sibling_topology is not None, cluster.debug_logs()
        backup_tables.insert(0, sibling)

    # The registered repository remains owned by the live cluster: its
    # background reclaimer can publish a cursor even after restore completes.
    # Cluster teardown stops every process before deleting this directory.
    backup_dir = tempfile.mkdtemp(prefix="backup-repository-", dir=cluster.root)
    backup = None
    last_response: requests.Response | None = None
    for _ in range(3):
        coordinator_url = cluster.backup_url(timeout_s=30.0)
        try:
            response = session.post(
                f"{coordinator_url}/backup",
                json={
                    "backup_id": backup_id,
                    "location": _file_location(backup_dir),
                    "connection": BACKUP_CONNECTION,
                    "table_names": backup_tables,
                },
                timeout=30,
            )
        except requests.RequestException as exc:
            cluster.metadata_snapshots()
            raise AssertionError(
                f"metadata backup request failed: {exc}\n{cluster.debug_logs()}"
            ) from exc
        if _is_metadata_not_leader_response(response):
            last_response = response
            continue
        assert response.status_code == 200, (
            f"backup_status={response.status_code} body={response.text}\n"
            f"{cluster.debug_logs()}"
        )
        backup = _check_response(response)
        break
    assert backup is not None, (
        f"metadata leader stayed unavailable for backup after retries; "
        f"last_response={last_response.text if last_response is not None else None}\n{cluster.debug_logs()}"
    )

    assert backup["backup_id"] == backup_id
    assert backup["status"] == "completed", f"backup={backup}\n{cluster.debug_logs()}"
    assert {table["name"] for table in backup["tables"]} == set(backup_tables)
    repository = Path(backup_dir)
    aggregate = json.loads(
        (repository / f"{backup_id}-cluster-metadata.json").read_text(encoding="utf-8")
    )
    assert [
        _backup_entry_public_name(entry) for entry in aggregate["tables"]
    ] == backup_tables
    manifests = {
        _backup_entry_public_name(entry): json.loads(
            (repository / f"{entry['table_backup_id']}-metadata.json").read_text(
                encoding="utf-8"
            )
        )
        for entry in aggregate["tables"]
    }
    table_manifest = manifests[table_name]
    assert len(table_manifest["shards"]) == 3
    assert len({int(shard["group_id"]) for shard in table_manifest["shards"]}) == 3
    routed_source_groups = set()
    for key in source_docs:
        matching_shards = [
            shard
            for shard in table_manifest["shards"]
            if key >= shard["start_key"]
            and (shard.get("end_key") is None or key < shard["end_key"])
        ]
        assert len(matching_shards) == 1, (
            f"source key {key!r} did not resolve to exactly one backup shard: "
            f"{matching_shards!r}"
        )
        routed_source_groups.add(int(matching_shards[0]["group_id"]))
    assert len(routed_source_groups) == len(source_docs), (
        "backup acceptance documents must exercise a non-empty payload in every shard"
    )
    assert all(
        (Path(backup_dir) / shard["snapshot_path"]).is_file()
        for shard in table_manifest["shards"]
    )

    assert {
        int(shard["group_id"]) for shard in table_manifest["shards"]
    } == original_group_ids

    inserted_after_cut = "z:post-checkpoint"
    if verify_checkpoint_cut:
        changes = {
            "0:backup": {"title": "tailupdate"},
            inserted_after_cut: {"title": "tailinsert"},
        }
        deleted_after_cut = ("8:backup",)
        receipt = _batch_cluster_docs_when_writable(
            cluster, session, table_name, inserts=changes, deletes=deleted_after_cut
        )
        if receipt is not None:
            assert receipt["status"] == "committed", receipt
        live_rows = {**source_docs, **changes}
        del live_rows["8:backup"]
        assert_workload_state(
            session,
            data_api_url,
            table_name,
            original_table_id,
            rows=live_rows,
            deleted_keys=deleted_after_cut,
        )
        assert_recovery_index(
            session,
            data_api_url,
            table_name,
            expected={
                **checkpoint_hits,
                "alpha": [],
                "middle": [],
                "tailupdate": ["0:backup"],
                "tailinsert": [inserted_after_cut],
            },
        )

    if not overwrite:
        _delete_cluster_table_and_observe(
            cluster, session, table_name, original_table_id, original_group_ids
        )

    if sibling_topology is not None:
        sibling_id, sibling_groups = sibling_topology
        _delete_cluster_table_and_observe(
            cluster, session, sibling, sibling_id, sibling_groups
        )
        # Keep the manifest valid while removing one pinned artifact.
        (repository / manifests[sibling]["shards"][0]["snapshot_path"]).unlink()
        head = json.loads(
            (repository / ".antfly-backup-attempt-head.json").read_text(
                encoding="utf-8"
            )
        )
        (repository / ".antfly-incomplete" / f"{head['attempt_id']}.json").unlink()

    if cold_restart_after_backup:
        # Reopen the repository after killing both service roles. The source
        # table is already gone, so only the published checkpoint can supply it.
        for metadata in (True, False):
            cluster.restart_cold_majority(metadata=metadata)
            cluster.restart_crashed_node(metadata=metadata, index=0)

    def run_restore(restore_payload: dict, attempt: str, *, cancel=False) -> dict:
        restore_coordinator_url = None
        last_response = None
        # A lost admission acknowledgement is not a rejected restore. Reuse one
        # explicit key through leader changes so recovery cannot create two jobs.
        restore_headers = {"Idempotency-Key": f"restore-{backup_id}-{attempt}"}
        unknown_job_id = None
        next_voter = 0
        if crash_coordinator and cluster.backend == "quepaxa":
            worker = wait_until(
                cluster.quepaxa_metadata_work_owner_once,
                timeout_s=30,
                ready_when=lambda index: index is not None,
            )
            assert worker is not None, cluster.debug_logs()
            # Any voter can admit the restore, independently of who runs it.
            next_voter = (worker + 1) % len(cluster.metadata_public_urls)

        def admit_restore() -> requests.Response | None:
            nonlocal last_response, restore_coordinator_url, unknown_job_id, next_voter
            if cluster.backend == "quepaxa":
                coordinator_url = cluster.metadata_public_urls[next_voter]
                next_voter = (next_voter + 1) % len(cluster.metadata_public_urls)
            else:
                coordinator_url = cluster.metadata_leader_public_url(timeout_s=30.0)
            try:
                response = session.post(
                    f"{coordinator_url}/restore",
                    json=restore_payload,
                    headers=restore_headers,
                    timeout=10,
                )
            except requests.RequestException:
                return None
            last_response = response
            if _is_metadata_not_leader_response(response):
                return None
            admitted_id = _restore_admission_job_id(
                response, restore_headers["Idempotency-Key"], unknown_job_id
            )
            if response.status_code == 503:
                unknown_job_id = admitted_id
                return None
            restore_coordinator_url = coordinator_url
            return response

        job_id = None
        last_jobs = {}
        offline_metadata = None
        previous_attempt = None

        def poll_job(api_url: str) -> dict | None:
            try:
                response = session.get(f"{api_url}/restore/jobs/{job_id}", timeout=2)
            except requests.RequestException:
                return None
            if response.status_code == 503:
                return None
            try:
                job = _check_response(response)
            except AssertionError as exc:
                cluster.metadata_snapshots()
                raise AssertionError(
                    f"restore job poll failed: {exc}; last_jobs={last_jobs!r}\n"
                    f"{cluster.debug_logs()}"
                ) from exc
            last_jobs[api_url] = job
            return job

        def started_restore() -> dict | None:
            job = poll_job(restore_coordinator_url)
            if job is None:
                return None
            assert job["phase"] not in ("succeeded", "failed", "cancelled"), job
            return job if job["attempt_id"] > 0 else None

        def recovered_restore() -> dict | None:
            cluster.assert_processes_alive(offline_metadata=offline_metadata)
            for index, api_url in enumerate(cluster.metadata_public_urls):
                if index == offline_metadata:
                    continue
                if (job := poll_job(api_url)) is not None:
                    return job
            return None

        # Pause the data endpoints before admission so the worker cannot
        # complete the restore before cancellation or coordinator loss.
        paused = []
        try:
            if crash_coordinator or cancel:
                for proc in cluster.data_procs:
                    proc.send_signal(signal.SIGSTOP)
                    paused.append(proc)
            restore_response = wait_until(admit_restore, timeout_s=60.0, interval_s=0.5)
            assert restore_response is not None, (
                "metadata owner stayed unavailable for restore after retries; "
                f"last_response={last_response.text if last_response is not None else None}\n"
                f"{cluster.debug_logs()}"
            )
            assert restore_coordinator_url is not None
            assert restore_response.status_code == 202, restore_response.text
            owner_index = cluster.metadata_public_urls.index(restore_coordinator_url)
            if cluster.backend == "quepaxa":
                anonymous = requests.get(
                    f"{cluster.metadata_admin_urls[owner_index]}/db/v1/restore/jobs",
                    timeout=5,
                )
                assert anonymous.status_code in (401, 403), anonymous.text
            job_id = _check_response(restore_response).get("job_id")
            assert isinstance(job_id, str) and job_id
            if cancel:
                running = wait_until(started_restore, timeout_s=30, interval_s=0.1)
                assert running is not None, cluster.debug_logs()
                response = session.delete(
                    f"{restore_coordinator_url}/restore/jobs/{job_id}", timeout=10
                )
                assert response.status_code == 200, response.text
                assert response.json()["job_id"] == job_id
            if crash_coordinator:
                before_crash = wait_until(started_restore, timeout_s=30, interval_s=0.1)
                assert before_crash is not None, cluster.debug_logs()
                previous_attempt = before_crash["attempt_id"]
                if cluster.backend == "quepaxa":
                    owner_index = wait_until(
                        cluster.quepaxa_metadata_work_owner_once,
                        timeout_s=30,
                        ready_when=lambda index: index is not None,
                    )
                    assert owner_index is not None, cluster.debug_logs()
                owner = cluster.metadata_procs[owner_index]
                owner.kill()
                owner.wait(timeout=10)
                offline_metadata = owner_index
                recovered = wait_until(recovered_restore, timeout_s=45, interval_s=0.25)
                assert recovered is not None, cluster.debug_logs()
                assert recovered["job_id"] == job_id, recovered
                assert recovered["phase"] not in ("succeeded", "failed", "cancelled"), (
                    recovered
                )
        finally:
            for proc in paused:
                if proc.poll() is None:
                    proc.send_signal(signal.SIGCONT)

        def terminal_restore() -> dict | None:
            cluster.assert_processes_alive(offline_metadata=offline_metadata)
            candidate_urls = [
                restore_coordinator_url,
                *(
                    url
                    for url in cluster.metadata_public_urls
                    if url != restore_coordinator_url
                ),
            ]
            for api_url in candidate_urls:
                if (
                    offline_metadata is not None
                    and api_url == cluster.metadata_public_urls[offline_metadata]
                ):
                    continue
                job = poll_job(api_url)
                if job is not None and job["phase"] in (
                    "succeeded",
                    "failed",
                    "cancelled",
                ):
                    if offline_metadata is not None:
                        # Check discovery while the original coordinator is
                        # still dead. Recovery must advance the same job.
                        page = session.get(
                            f"{api_url}/restore/jobs",
                            params={"phase": job["phase"]},
                            timeout=5,
                        )
                        if page.status_code == 503:
                            continue
                        jobs = _check_response(page)["jobs"]
                        assert [row["job_id"] for row in jobs] == [job_id], jobs
                        assert jobs[0]["attempt_id"] == job["attempt_id"], jobs
                        assert jobs[0]["phase"] == job["phase"], jobs
                    return job
            return None

        restore_job = wait_until(terminal_restore, timeout_s=120.0, interval_s=0.1)
        if restore_job is None:
            cluster.metadata_snapshots()
        assert restore_job is not None, (
            f"restore job {job_id} did not finish; last_jobs={last_jobs!r}\n"
            f"{cluster.debug_logs()}"
        )
        if offline_metadata is not None:
            assert restore_job["job_id"] == job_id, restore_job
            assert restore_job["attempt_id"] > previous_attempt, restore_job
            cluster.restart_crashed_node(metadata=True, index=offline_metadata)
        return restore_job

    restore_payload = {
        "backup_id": backup_id,
        "location": _file_location(backup_dir),
        "connection": BACKUP_CONNECTION,
        "restore_mode": "overwrite" if overwrite else "fail_if_exists",
    }
    if damage_sibling:
        damaged = run_restore(restore_payload, "damaged")
        assert damaged["phase"] == "failed", damaged
        assert damaged["error"] == "BackupIntegrityFailure", damaged
        restore_payload["table_names"] = [table_name]

    if cancel_first:
        cancelled = run_restore(restore_payload, "cancel", cancel=True)
        assert cancelled["phase"] == "cancelled", cancelled
        # Lose every in-memory attempt and retry cancellation through
        # another process before admitting a new restore for the same table.
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_crashed_node(metadata=True, index=0)

        def replay_cancellation():
            for base in cluster.metadata_public_urls:
                response = session.delete(
                    f"{base}/restore/jobs/{cancelled['job_id']}", timeout=5
                )
                if response.status_code == 503:
                    continue
                assert response.status_code == 200, response.text
                return response.json()
            return None

        replay = wait_until(replay_cancellation, timeout_s=30)
        assert replay is not None, cluster.debug_logs()
        for field in ("phase", "job_id", "attempt_id"):
            assert replay[field] == cancelled[field], replay
        absent = session.get(f"{data_api_url}/tables/{table_name}", timeout=10)
        assert absent.status_code == 404, absent.text

    restore_job = run_restore(restore_payload, "healthy")
    assert restore_job["phase"] == "succeeded", (
        f"restore={restore_job}\n{cluster.debug_logs()}"
    )
    if cancel_first:
        assert restore_job["job_id"] != cancelled["job_id"]
    restore = restore_job["result"]
    assert restore["status"] == "completed"
    assert restore["committed_table_count"] == 1
    assert restore["failed_table_count"] == 0

    assert wait_until(
        lambda: cluster.refresh_table_identity(table_name, session), timeout_s=30
    )
    restored_topology = wait_until(
        lambda: cluster.fully_replicated_topology(table_name),
        timeout_s=90.0,
        interval_s=0.5,
    )
    assert restored_topology is not None, (
        f"restored table did not reach full replication\n{cluster.debug_logs()}"
    )
    restored_table_id, restored_group_ids = restored_topology
    # The new physical owner fences cleanup from the previous table and
    # remains distinct even when restore replaces an existing binding.
    assert restored_table_id != original_table_id
    assert len(restored_group_ids) == 3
    assert restored_group_ids.isdisjoint(original_group_ids), (
        "restore reused source shard groups: "
        f"source={original_group_ids}, restored={restored_group_ids}"
    )
    if overwrite and cluster.backend == "quepaxa":
        assert wait_until(
            lambda: cluster.table_absent_on_all_metadata_nodes(
                table_name, original_table_id, original_group_ids
            ),
            timeout_s=30,
        ), cluster.debug_logs()

    for api_url in cluster.data_api_urls:
        assert_workload_state(
            session,
            api_url,
            table_name,
            restored_table_id,
            rows=source_docs,
            deleted_keys=(inserted_after_cut,) if verify_checkpoint_cut else (),
        )
        assert_strong_scan(session, api_url, table_name, source_docs)
        if verify_checkpoint_cut:
            assert_recovery_index(
                session, api_url, table_name, expected=checkpoint_hits
            )

    assert wait_until(
        lambda: cluster.restore_progress_cleared(table_name) or None,
        timeout_s=30.0,
        interval_s=0.25,
    ), f"completed restore progress was not retired\n{cluster.debug_logs()}"
    return table_name, restored_table_id


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(repair_placements=True)],
    indirect=True,
)
def test_quepaxa_drain_relocates_published_restore(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    table, table_id = _three_by_three_cluster_backup_restore(cluster)
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table), timeout_s=30
    )
    assert topology is not None, cluster.debug_logs()
    assert topology[0] == table_id
    _exercise_quepaxa_drain_and_cold_recovery(
        cluster,
        table,
        topology,
        _backup_source_docs(),
    )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(repair_placements=True, automatic_split_bytes=32 * 1024)],
    indirect=True,
)
def test_quepaxa_drain_relocates_published_split(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    table = f"relocate_split_{time.time_ns()}"
    with requests.Session() as session:
        topology, rows = _prepare_oversized_split(cluster, session, table)
    snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
    expected = {}
    for shard in snapshot["ranges"]:
        if int(shard["group_id"]) not in topology[1]:
            continue
        key = next(
            key
            for key in rows
            if key >= shard["start_key"]
            and (shard["end_key"] is None or key < shard["end_key"])
        )
        expected[key] = rows[key]
    assert len(expected) == 2, (expected, topology)
    _exercise_quepaxa_drain_and_cold_recovery(cluster, table, topology, expected)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        _quepaxa_backend(
            repair_placements=True, automatic_split_bytes=32 * 1024, shard_limits=(3, 4)
        )
    ],
    indirect=True,
)
@pytest.mark.parametrize("disjoint", [False, True], ids=["single", "disjoint"])
def test_quepaxa_drain_relocates_split_restore(three_by_three_backup_cluster, disjoint):
    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    with requests.Session() as session:
        table, table_id = _three_by_three_cluster_backup_restore(
            cluster, session=session
        )
        topology, rows = _prepare_oversized_split(
            cluster, session, table, restored=True, prefix="8"
        )
    assert topology[0] == table_id
    _exercise_quepaxa_drain_and_cold_recovery(
        cluster, table, topology, {**_backup_source_docs(), **rows}, disjoint=disjoint
    )


def _exercise_quepaxa_drain_and_cold_recovery(
    cluster: ThreeByThreeBackupCluster,
    table: str,
    topology: tuple[int, set[int]],
    expected_rows: dict[str, dict],
    *,
    disjoint: bool = False,
) -> None:
    from test_scaling import (
        _metadata_mutation_once,
        _retry_metadata_mutation_until_admitted,
    )

    table_id, groups = topology
    survivors = set(cluster.data_node_ids)
    logs = []

    def diagnostics():
        return cluster.debug_logs() + "".join(
            "\n" + _read_log_tail(path) for path in logs
        )

    def replace_voter(stack, offset, draining):
        replacement = cluster.data_node_ids.stop + offset
        shutdown = f"/internal/v1/nodes/{draining}/shutdown"

        frontend = stack.enter_context(cluster.additional_data_frontend(offset=offset))
        logs.append(frontend[1])
        survivors.remove(draining)
        survivors.add(replacement)
        assert wait_until(
            lambda: any(
                int(store["node_id"]) == replacement
                for store in cluster.metadata_snapshot(0, request_timeout_s=5)["stores"]
            ),
            timeout_s=30,
        ), diagnostics()
        cluster._enroll_store_roots((replacement,))
        _retry_metadata_mutation_until_admitted(
            lambda: _metadata_mutation_once(
                cluster.metadata_admin_urls,
                "PUT",
                shutdown,
                operation="drain a voter after a topology change",
                json_body={"type": "remove", "reason": "topology recovery e2e"},
            )
        )
        observations = {}

        def drained():
            for peer, admin in enumerate(cluster.metadata_admin_urls):
                try:
                    progress = requests.get(
                        admin + shutdown, headers=internal_service_headers(), timeout=2
                    )
                    if not progress.ok:
                        observations[peer] = (progress.status_code, progress.text[:256])
                        continue
                    shutdown_status = progress.json()
                    snapshot = cluster.metadata_snapshot(peer, request_timeout_s=5)
                except (requests.ConnectionError, requests.Timeout) as error:
                    observations[peer] = type(error).__name__
                    continue
                rosters = {group: set() for group in groups}
                for intent in snapshot["placement_intents"]:
                    record = intent["record"]
                    group = int(record["group_id"])
                    if group in groups and intent["serving_state"] == "serving":
                        rosters[group].add(int(record["local_node_id"]))
                observations[peer] = (shutdown_status, rosters)
                if shutdown_status["safe_to_terminate"] and all(
                    nodes == survivors for nodes in rosters.values()
                ):
                    assert not snapshot.get("reallocation_request"), snapshot.get(
                        "reallocation_request"
                    )
                    return True
            return False

        if not wait_until(drained, timeout_s=120, interval_s=0.5):
            pytest.fail(
                f"voter drain did not converge: {observations!r}\n{diagnostics()}"
            )
        return frontend

    if disjoint:
        # Capture the receipt before replacing any voter. A later update
        # makes replay distinguishable from returning the original outcome.
        key = "8:000"
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
        (group,) = (
            int(entry["group_id"])
            for entry in snapshot["ranges"]
            if int(entry["table_id"]) == table_id
            and entry["start_key"] <= key
            and (entry["end_key"] is None or key < entry["end_key"])
        )
        assert group in groups
        headers = {"Idempotency-Key": f"{group}:before-serial-drain"}
        original = {"sync_level": "write", "inserts": {key: {"title": "original"}}}
        # Split activation can explicitly abort a conflicting attempt.
        # Use the shared admission rules and keep the same request identity.
        with requests.Session() as session:
            receipt = _batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts=original["inserts"],
                idempotency_key=headers["Idempotency-Key"],
            )
        assert receipt is not None and receipt["status"] == "committed", receipt
        later = {key: {"title": "later update"}}
        with requests.Session() as session:
            _batch_cluster_docs_when_writable(cluster, session, table, inserts=later)
        expected_rows = {**expected_rows, **later}

    with ExitStack() as stack:
        base, _, first = replace_voter(stack, 0, max(cluster.data_node_ids))
        if disjoint:
            successors = []
            for offset, draining in enumerate(reversed(cluster.data_node_ids[:-1]), 1):
                base, _, proc = replace_voter(stack, offset, draining)
                successors.append(proc)
            assert survivors.isdisjoint(cluster.data_node_ids)
            # Remove every original process and one successor. Only the last
            # two replacements can now answer a quorum read or accept writes.
            for proc in [*cluster.data_procs, first]:
                proc.kill()
                proc.wait(timeout=10)
        else:
            cluster.restart_cold_majority(metadata=False, voters=(1,))
        with requests.Session() as client:
            try:
                assert_workload_state(client, base, table, table_id, rows=expected_rows)
            except AssertionError as error:
                raise AssertionError(f"{error}\n{diagnostics()}") from error
            if disjoint:
                endpoint = f"{base}/tables/{table}/batch"
                replay = client.post(
                    endpoint, json=original, headers=headers, timeout=30
                )
                assert replay.status_code == 201 and replay.json() == receipt, (
                    replay.text
                )
                conflict = client.post(
                    endpoint,
                    json={"deletes": list(later), "sync_level": "write"},
                    headers=headers,
                    timeout=30,
                )
                assert (
                    conflict.status_code == 409 and "already used" in conflict.text
                ), conflict.text
                assert_workload_state(client, base, table, table_id, rows=later)
                # No live copy can supply a missed handoff. Reopen just the
                # final quorum at its enrolled addresses and replay again.
                for proc in successors:
                    proc.kill()
                for proc in successors:
                    proc.wait(timeout=10)
                for offset in range(1, len(successors) + 1):
                    base, _, _ = stack.enter_context(
                        cluster.additional_data_frontend(offset=offset)
                    )
                assert_workload_state(client, base, table, table_id, rows=expected_rows)
                replay = client.post(
                    f"{base}/tables/{table}/batch",
                    json=original,
                    headers=headers,
                    timeout=30,
                )
                assert replay.status_code == 201 and replay.json() == receipt, (
                    replay.text
                )
                assert_workload_state(client, base, table, table_id, rows=later)
            response = client.post(
                f"{base}/tables/{table}/batch",
                json={
                    "inserts": {"replacement-write": {"title": "new row"}},
                    "sync_level": "write",
                },
                timeout=30,
            )
            assert response.ok, (response.text, diagnostics())
            assert_workload_state(
                client,
                base,
                table,
                table_id,
                rows={"replacement-write": {"title": "new row"}},
            )


@both_replication_backends
@pytest.mark.parametrize("backup_format", ["portable", "native"])
def test_three_by_three_mixed_relational_restore_survives_coordinator_and_owner_crash(
    three_by_three_backup_cluster: ThreeByThreeBackupCluster,
    backup_format: str,
) -> None:
    """Verify restored documents, indexed row values, and row versions after crashes."""
    cluster = three_by_three_backup_cluster
    if cluster.backend == "quepaxa":
        cluster._enroll_store_roots()
    suffix = time.time_ns()
    document_table, relational_table = f"mixed_docs_{suffix}", f"mixed_rows_{suffix}"
    tables = (document_table, relational_table)
    schema = {
        "storage_mode": "relational",
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "tenant": {"type": "integer"},
                        "id": {"type": "integer"},
                        "price": {"type": "integer"},
                        "active": {"type": "boolean"},
                    },
                    "required": ["tenant", "id", "price", "active"],
                    "additionalProperties": False,
                }
            }
        },
        "relational_indexes": [
            {
                "name": "active_price",
                "keys": [
                    {"column": "tenant"},
                    {
                        "expression": {
                            "op": "multiply",
                            "args": [
                                {"op": "column", "column": "price"},
                                {"op": "literal", "type": "integer", "value": "2"},
                            ],
                        },
                        "result_type": "integer",
                    },
                    {"column": "id"},
                ],
                "include_columns": ["price"],
                "where": [{"column": "active", "op": "eq", "value": True}],
            }
        ],
    }
    query = {
        "index": "active_price",
        "fields": ["id", "price"],
        "limit": 4096,
        "conditions": [{"column": "active", "op": "eq", "value": True}],
        "lower": {"values": [1]},
        "upper": {"values": [1]},
    }
    with requests.Session() as session:
        session.headers.update(
            {"Content-Type": "application/json", "Connection": "close"}
        )
        source_topologies = {}
        for table in tables:
            definition = {"num_shards": 3}
            if table == relational_table:
                definition["schema"] = schema
            _create_cluster_table_when_admitted(cluster, session, table, definition)
            source_topologies[table] = wait_until(
                lambda table=table: cluster.fully_replicated_topology(table),
                timeout_s=90,
                interval_s=0.5,
            )
            assert source_topologies[table] is not None, cluster.debug_logs()
        table_contract = _check_response(
            session.get(
                f"{cluster.data_api_urls[0]}/tables/{relational_table}", timeout=10
            )
        )
        query["schema_version"] = table_contract["schema"]["version"]
        relational_rows = {
            f"{prefix}:{i:03}": {
                "tenant": 1,
                "id": group * 12 + i,
                "price": 100 + group * 12 + i,
                "active": i % 3 != 0,
            }
            for group, prefix in enumerate(("0", "8", "z"))
            for i in range(12)
        }
        documents = {
            f"{prefix}:doc": {
                "title": prefix,
                "body": "ordinary document survives mixed restore",
            }
            for prefix in ("0", "8", "z")
        }
        _seed_cluster_docs_when_writable(cluster, session, document_table, documents)
        # The server assigns epoch zero to the initial schema. Exercise both
        # public typed boundaries against that actual epoch, not a fixture-made
        # schema update that would conceal zero/absence admission mistakes.
        first_key = next(iter(relational_rows))
        typed_mutation = {
            "schema_version": query["schema_version"],
            "mutations": [
                {
                    "key": first_key,
                    "expected_version": "0",
                    "row": relational_rows[first_key],
                }
            ],
            "sync_level": "write",
        }
        mismatched_mutation = session.post(
            f"{cluster.data_api_urls[0]}/tables/{relational_table}/rows/mutate",
            json={**typed_mutation, "schema_version": query["schema_version"] + 1},
            timeout=30,
        )
        assert mismatched_mutation.status_code == 409, mismatched_mutation.text
        mutation = session.post(
            f"{cluster.data_api_urls[0]}/tables/{relational_table}/rows/mutate",
            json=typed_mutation,
            timeout=30,
        )
        assert mutation.status_code == 201, mutation.text
        _seed_cluster_docs_when_writable(
            cluster,
            session,
            relational_table,
            {key: row for key, row in relational_rows.items() if key != first_key},
        )

        mismatched_query = session.post(
            f"{cluster.data_api_urls[0]}/tables/{relational_table}/rows/query",
            json={**query, "schema_version": query["schema_version"] + 1},
            timeout=10,
        )
        assert mismatched_query.status_code == 409, mismatched_query.text

        last_index_response = None

        def indexed_rows(api_url: str) -> list[dict] | None:
            nonlocal last_index_response
            try:
                response = session.post(
                    f"{api_url}/tables/{relational_table}/rows/query",
                    json=query,
                    timeout=3,
                )
            except requests.RequestException as exc:
                last_index_response = repr(exc)
                return None
            last_index_response = (response.status_code, response.text[:2000])
            if response.status_code in (404, 409, 503):
                return None
            assert response.status_code == 200, response.text
            return [json.loads(line) for line in response.text.splitlines() if line]

        expected_keys = {key for key, row in relational_rows.items() if row["active"]}

        def complete_indexed_rows(api_url: str) -> list[dict] | None:
            rows = indexed_rows(api_url)
            return (
                rows
                if rows is not None and {row["_id"] for row in rows} == expected_keys
                else None
            )

        source_rows = wait_until(
            lambda: complete_indexed_rows(cluster.data_api_urls[0]),
            timeout_s=90,
            interval_s=0.5,
        )
        assert source_rows is not None, (
            f"last_index_response={last_index_response}\n{cluster.debug_logs()}"
        )
        source_versions = {row["_id"]: row["version"] for row in source_rows}
        expected_sql_rows = [
            [str(row["id"]), str(row["price"])]
            for row in sorted(relational_rows.values(), key=lambda row: row["id"])
        ]

        def read_sql_rows(api_url: str) -> list[list[str]] | None:
            try:
                response = session.post(
                    f"{api_url}/sql",
                    json={
                        "statement": f'SELECT id, price FROM "{relational_table}" ORDER BY id'
                    },
                    timeout=5,
                )
            except (requests.ConnectionError, requests.Timeout):
                return None
            if response.status_code in (503, 504):
                return None
            return _check_response(response)["rows"]

        assert (
            wait_until(
                lambda: read_sql_rows(cluster.data_api_urls[0]),
                timeout_s=30,
                interval_s=0.25,
            )
            == expected_sql_rows
        ), cluster.debug_logs()

        backup_dir = Path(
            tempfile.mkdtemp(prefix="mixed-repository-", dir=cluster.root)
        )
        backup_id = f"mixed-{suffix}"
        repository = {
            "backup_id": backup_id,
            "location": _file_location(backup_dir),
            "connection": BACKUP_CONNECTION,
        }
        try:
            backup_response = session.post(
                f"{cluster.backup_url(timeout_s=30)}/backup",
                json={
                    **repository,
                    "table_names": list(tables),
                    "format": backup_format,
                },
                timeout=60,
            )
        except requests.RequestException as exc:
            raise AssertionError(
                f"backup transport failed: {exc}\n{cluster.debug_logs()}"
            ) from exc
        assert backup_response.status_code == 200, (
            f"backup_status={backup_response.status_code} body={backup_response.text}\n"
            f"{cluster.debug_logs()}"
        )
        backup = _check_response(backup_response)
        assert backup["status"] == "completed", backup
        assert {table["name"] for table in backup["tables"]} == set(tables)
        for table in tables:
            response = session.delete(
                f"{cluster.data_api_urls[0]}/tables/{table}", timeout=30
            )
            assert response.status_code == 204, response.text
            topology = source_topologies[table]
            assert wait_until(
                lambda table=table, topology=topology: (
                    cluster.table_absent_on_all_metadata_nodes(table, *topology)
                ),
                timeout_s=30,
                interval_s=0.25,
            ), cluster.debug_logs()

        # Stop every owner before admission to deterministically prevent the
        # restore from completing between its 202 receipt and coordinator kill.
        # Metadata keeps quorum and the API request still crosses its real route.
        if cluster.backend == "quepaxa":
            coordinator = wait_until(
                cluster.quepaxa_metadata_work_owner_once,
                timeout_s=30,
                interval_s=0.25,
                ready_when=lambda index: index is not None,
            )
            assert coordinator is not None, cluster.debug_logs()
        else:
            leader_id = cluster.metadata_stable_leader_id(timeout_s=30)
            assert leader_id is not None, cluster.debug_logs()
            coordinator = leader_id - 1
        for proc in cluster.data_procs:
            proc.send_signal(signal.SIGSTOP)
        try:
            response = session.post(
                f"{cluster.metadata_public_urls[coordinator]}/restore",
                json={**repository, "restore_mode": "fail_if_exists"},
                timeout=30,
            )
            assert response.status_code == 202, response.text
            job_id = response.json()["job_id"]
            cluster.metadata_procs[coordinator].kill()
            cluster.metadata_procs[coordinator].wait(timeout=10)
            if cluster.backend == "quepaxa":
                successors = [
                    base
                    for index, base in enumerate(cluster.metadata_public_urls)
                    if index != coordinator
                ]
            else:
                successor_id = cluster.metadata_leader_id(timeout_s=30)
                assert successor_id is not None, cluster.debug_logs()
                successor = successor_id - 1
                assert successor != coordinator, cluster.debug_logs()
                successors = [cluster.metadata_public_urls[successor]]

            def read_recovered_job() -> dict | None:
                for base in successors:
                    try:
                        result = session.get(f"{base}/restore/jobs/{job_id}", timeout=2)
                    except requests.RequestException:
                        continue
                    if result.status_code != 503:
                        return _check_response(result)
                return None

            recovered = wait_until(read_recovered_job, timeout_s=30, interval_s=0.25)
            assert recovered is not None, cluster.debug_logs()
            assert recovered["job_id"] == job_id, recovered
            assert recovered["phase"] not in ("succeeded", "failed", "cancelled"), (
                recovered
            )
            cluster.restart_crashed_node(metadata=True, index=coordinator)
        finally:
            for proc in cluster.data_procs:
                if proc.poll() is None:
                    proc.send_signal(signal.SIGCONT)

        last_restore_observations: dict[str, object] = {}

        def terminal() -> dict | None:
            cluster.assert_processes_alive()
            for base in cluster.metadata_public_urls:
                try:
                    response = session.get(f"{base}/restore/jobs/{job_id}", timeout=2)
                except requests.RequestException as exc:
                    last_restore_observations[base] = {"transport_error": str(exc)}
                    continue
                last_restore_observations[base] = {
                    "status": response.status_code,
                    "body": response.text[:16384],
                }
                if response.status_code in (404, 503):
                    continue
                result = _check_response(response)
                if result["phase"] in ("succeeded", "failed", "cancelled"):
                    return result
            return None

        completed = wait_until(terminal, timeout_s=180, interval_s=0.25)
        assert completed is not None and completed["phase"] == "succeeded", (
            f"job={completed} last_restore_observations={last_restore_observations}\n"
            f"{cluster.debug_logs()}"
        )
        assert completed["result"]["committed_table_count"] == 2, completed
        assert completed["result"]["failed_table_count"] == 0, completed
        for table in tables:
            assert wait_until(
                lambda table=table: cluster.refresh_table_identity(table), timeout_s=30
            )
            current = wait_until(
                lambda table=table: cluster.fully_replicated_topology(table),
                timeout_s=90,
                interval_s=0.5,
            )
            assert current is not None and current[1].isdisjoint(
                source_topologies[table][1]
            )

        # Crash a real storage process, retain the other two voters, and prove
        # index reads remain available before reopening its physical replicas.
        cluster.data_procs[0].kill()
        cluster.data_procs[0].wait(timeout=10)
        assert wait_until(
            lambda: complete_indexed_rows(cluster.data_api_urls[1]),
            timeout_s=45,
            interval_s=0.25,
        ), cluster.debug_logs()
        cluster.restart_crashed_node(metadata=False, index=0)

        def assert_restored_tables(base):
            restored_rows = wait_until(
                lambda base=base: complete_indexed_rows(base),
                timeout_s=60,
                interval_s=0.25,
            )
            assert restored_rows is not None
            assert {row["_id"] for row in restored_rows} == expected_keys
            assert {
                row["_id"]: row["version"] for row in restored_rows
            } == source_versions
            assert (
                wait_until(
                    lambda base=base: read_sql_rows(base),
                    timeout_s=30,
                    interval_s=0.25,
                )
                == expected_sql_rows
            ), cluster.debug_logs()
            for item in restored_rows:
                original = relational_rows[item["_id"]]
                assert item["row"] == {"id": original["id"], "price": original["price"]}
            for key, expected in documents.items():
                assert (
                    wait_until(
                        lambda base=base, key=key: _lookup_doc_from_url(
                            session, base, document_table, key
                        ),
                        timeout_s=30,
                        interval_s=0.25,
                    )
                    == expected
                )

        for base in cluster.data_api_urls:
            assert_restored_tables(base)

        # Reopen a majority of the restored owners from disk and use the
        # backed-up row version for a fresh conditional mutation.
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        survivors = cluster.data_api_urls[1:]
        for base in survivors:
            assert_restored_tables(base)

        key = next(iter(source_versions))
        updated = {
            **relational_rows[key],
            "price": relational_rows[key]["price"] + 1000,
        }
        update = {
            "schema_version": query["schema_version"],
            "mutations": [
                {"key": key, "expected_version": source_versions[key], "row": updated}
            ],
            "sync_level": "write",
        }
        mutation_path = f"/tables/{relational_table}/rows/mutate"
        response = session.post(
            f"{survivors[0]}{mutation_path}", json=update, timeout=30
        )
        assert response.status_code == 201, (response.text, cluster.debug_logs())

        stale_update = {
            **update,
            "mutations": [
                {
                    **update["mutations"][0],
                    "row": {**updated, "price": updated["price"] + 1},
                }
            ],
        }
        stale = session.post(
            f"{survivors[1]}{mutation_path}", json=stale_update, timeout=30
        )
        assert stale.status_code == 409, (stale.text, cluster.debug_logs())
        assert stale.json() == {"error": "batch transaction conflicted"}, stale.text
        updated_versions = set()
        for base in survivors:
            rows = wait_until(
                lambda base=base: complete_indexed_rows(base),
                timeout_s=60,
                interval_s=0.25,
            )
            assert rows is not None, cluster.debug_logs()
            (updated_row,) = (row for row in rows if row["_id"] == key)
            assert updated_row["row"] == {
                "id": updated["id"],
                "price": updated["price"],
            }
            updated_versions.add(updated_row["version"])
            assert {
                row["_id"]: row["version"] for row in rows if row["_id"] != key
            } == {
                row_key: version
                for row_key, version in source_versions.items()
                if row_key != key
            }
        assert (
            len(updated_versions) == 1 and source_versions[key] not in updated_versions
        )

        # Retain the cold-quorum assertions above. Bring back the remaining
        # voters before admitting a new index decoder and publication job.
        cluster.restart_crashed_node(metadata=True, index=0)
        cluster.restart_crashed_node(metadata=False, index=0)
        restored_sql_rows = wait_until(
            lambda: read_sql_rows(cluster.data_api_urls[0]),
            timeout_s=30,
            interval_s=0.25,
        )
        assert restored_sql_rows is not None, cluster.debug_logs()
        index = "restored_tenant_id_idx"
        ddl = session.post(
            f"{survivors[0]}/sql",
            json={
                "statement": f'CREATE UNIQUE INDEX {index} ON "{relational_table}" (tenant, id)'
            },
            timeout=30,
        )
        assert ddl.status_code in (200, 202), (ddl.text, cluster.debug_logs())
        assert _wait_for_relational_index_publication(
            session,
            survivors[1],
            relational_table,
            index,
            ("tenant", "id"),
            ddl.json()["ddl_receipt"],
        ), (ddl.text, cluster.debug_logs())


@pytest.mark.objectstore_integration
@pytest.mark.parametrize("backend", ["s3", "gs"])
def test_cluster_backup_restore_round_trip_remote_backend(backup_api, backend: str):
    location = _remote_backup_location(backend)
    connection = f"{BACKUP_CONNECTION}-{backend}"
    table_a = f"cluster_{backend}_a_{time.time_ns()}"
    table_b = f"cluster_{backend}_b_{time.time_ns()}"
    backup_id = f"cluster-{backend}-backup-{time.time_ns()}"

    for table_name, title in (
        (table_a, f"{backend.upper()} Backup Alpha"),
        (table_b, f"{backend.upper()} Backup Beta"),
    ):
        created = backup_api.create_table(
            table_name, num_shards=1, description=f"{table_name} docs"
        )
        assert created["name"] == table_name
        batch = backup_api.batch_write(
            table_name,
            inserts={
                "doc:1": {
                    "title": title,
                    "content": f"{title} survives remote backup and restore.",
                }
            },
            sync_level="full_text",
        )
        assert batch["inserted"] == 1
        assert wait_until(
            lambda tn=table_name, title=title, doc_id="doc:1": _top_hit(
                backup_api, tn, title.lower(), doc_id
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )

    backup = backup_api.cluster_backup(
        backup_id=backup_id, location=location, connection=connection
    )
    assert backup["backup_id"] == backup_id
    assert backup["status"] == "completed"
    assert {table["name"] for table in backup["tables"]} == {table_a, table_b}

    listed = backup_api.list_backups(location=location, connection=connection)
    backups = listed["backups"]
    matched = [item for item in backups if item["backup_id"] == backup_id]
    assert len(matched) == 1
    assert set(matched[0]["tables"]) == {table_a, table_b}
    assert matched[0]["location"] == location

    backup_api.delete_table(table_a)
    backup_api.delete_table(table_b)
    _wait_until_table_absent(backup_api, table_a, timeout_s=10.0, interval_s=0.5)
    _wait_until_table_absent(backup_api, table_b, timeout_s=10.0, interval_s=0.5)

    restore = backup_api.cluster_restore(
        backup_id=backup_id,
        location=location,
        connection=connection,
        restore_mode="fail_if_exists",
    )
    assert restore["status"] == "completed"
    assert restore["committed_table_count"] == 2
    assert restore["triggered_table_count"] == 0
    assert restore["skipped_table_count"] == 0
    assert restore["failed_table_count"] == 0

    for table_name, expected_title in (
        (table_a, f"{backend.upper()} Backup Alpha"),
        (table_b, f"{backend.upper()} Backup Beta"),
    ):
        restored_doc = wait_until(
            lambda tn=table_name: _lookup_doc(backup_api, tn, "doc:1"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        assert restored_doc is not None
        assert restored_doc["title"] == expected_title


@contextmanager
def _concurrent_restore_observers(backup_api, expected_titles):
    """Keep independent HTTP sessions active across real owner publication.

    The standalone process keeps its normal background maintenance enabled;
    the compiled-owner suite separately forces maintenance lease overlap.
    """
    stop = threading.Event()
    targets = [
        (table, suffix)
        for table in expected_titles
        for suffix in ("/documents/doc%3A1", "/indexes")
    ]
    ready = [threading.Event() for _ in targets]
    counts = [0] * len(targets)

    def observe(index, table, suffix):
        # The fixture serializes its own session, so sharing that API here
        # would accidentally serialize all reads behind the restore request.
        with requests.Session() as session:
            session.headers["Connection"] = "close"
            try:
                while not stop.is_set():
                    response = session.get(
                        f"{backup_api.url}/tables/{table}{suffix}", timeout=10
                    )
                    if response.status_code in (409, 503):
                        assert publication_retry_delay(response, 0.01) is not None, (
                            response.url,
                            response.status_code,
                            response.text,
                        )
                    else:
                        assert response.status_code == 200, (
                            response.url,
                            response.status_code,
                            response.text,
                        )
                        payload = response.json()
                        if suffix.startswith("/documents/"):
                            assert payload["title"] in expected_titles[table], payload
                        counts[index] += 1
                        ready[index].set()
                    stop.wait(0.01)
            finally:
                ready[index].set()  # Propagate a startup failure through future.result.

    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        futures = [
            pool.submit(observe, index, table, suffix)
            for index, (table, suffix) in enumerate(targets)
        ]
        try:
            for event, future in zip(ready, futures):
                assert event.wait(15), "restore observer failed to start"
                if future.done():
                    future.result()
            assert all(counts), counts
            before = counts.copy()
            yield
        finally:
            failure = sys.exception()
            stop.set()
            observer_failures = []
            for future in futures:
                try:
                    future.result(timeout=15)
                except Exception as error:  # noqa: BLE001 - retain worker errors without masking restore failure
                    observer_failures.append(error)
            print(
                f"restore concurrent observer successes: {dict(zip(targets, counts))}"
            )
            if failure is not None:
                for error in observer_failures:
                    failure.add_note(
                        f"Concurrent restore observer also failed: {error}"
                    )
            elif observer_failures:
                raise observer_failures[0]
            else:
                assert all(after > prior for after, prior in zip(counts, before)), (
                    counts
                )


def test_cluster_restore_modes(backup_api):
    _cluster_restore_modes(backup_api)


def test_cluster_restore_modes_with_concurrent_observers(backup_api):
    _cluster_restore_modes(backup_api, concurrent_observers=True)


def _cluster_restore_modes(backup_api, *, concurrent_observers=False):
    table_a = f"cluster_modes_a_{time.time_ns()}"
    table_b = f"cluster_modes_b_{time.time_ns()}"
    backup_id = f"cluster-modes-{time.time_ns()}"

    for table_name, title in (
        (table_a, "Original Alpha"),
        (table_b, "Original Beta"),
    ):
        created = backup_api.create_table(
            table_name, num_shards=1, description=f"{table_name} docs"
        )
        assert created["name"] == table_name
        _write_single_doc(
            backup_api,
            table_name,
            "doc:1",
            title=title,
            content=f"{title} backup source",
        )
        assert wait_until(
            lambda tn=table_name, title=title, doc_id="doc:1": _top_hit(
                backup_api, tn, title.lower(), doc_id
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )

    alias_path = f"/tables/{table_a}/index-aliases/live"
    alias = backup_api._request(
        "PUT",
        alias_path,
        {
            "index": "full_text_index_v0",
            "idempotency_key": "before-overwrite",
            "require": "queryable",
        },
    )
    assert alias.ok, alias.text
    observed = backup_api._request("GET", alias_path)
    assert observed.ok, observed.text
    old_etag = observed.headers["ETag"]

    with tempfile.TemporaryDirectory(prefix="antfly-cluster-modes-") as backup_dir:
        location = _file_location(backup_dir)

        backup = backup_api.cluster_backup(backup_id=backup_id, location=location)
        assert backup["status"] == "completed"

        fail_resp = backup_api._request(
            "POST",
            "/restore",
            {
                "backup_id": backup_id,
                "location": location,
                "connection": BACKUP_CONNECTION,
                "restore_mode": "fail_if_exists",
            },
        )
        failed_job = _wait_for_terminal_restore_job(backup_api, fail_resp)
        assert failed_job["phase"] == "failed"
        assert failed_job["error"] == "TableAlreadyExists"

        _write_single_doc(
            backup_api, table_a, "doc:1", title="Mutated Alpha", content="mutated alpha"
        )
        _write_single_doc(
            backup_api, table_b, "doc:1", title="Mutated Beta", content="mutated beta"
        )
        mutated_a = wait_until(
            lambda: _lookup_doc(backup_api, table_a, "doc:1"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        mutated_b = wait_until(
            lambda: _lookup_doc(backup_api, table_b, "doc:1"),
            timeout_s=30.0,
            interval_s=1.0,
        )
        assert mutated_a is not None and mutated_a["title"] == "Mutated Alpha"
        assert mutated_b is not None and mutated_b["title"] == "Mutated Beta"

        skip_restore = backup_api.cluster_restore(
            backup_id=backup_id,
            location=location,
            restore_mode="skip_if_exists",
        )
        assert skip_restore["status"] == "completed"
        assert skip_restore["committed_table_count"] == 0
        assert skip_restore["triggered_table_count"] == 0
        assert skip_restore["skipped_table_count"] == 2
        assert skip_restore["failed_table_count"] == 0

        skipped_a = _lookup_doc(backup_api, table_a, "doc:1")
        skipped_b = _lookup_doc(backup_api, table_b, "doc:1")
        assert skipped_a is not None and skipped_a["title"] == "Mutated Alpha"
        assert skipped_b is not None and skipped_b["title"] == "Mutated Beta"

        observers = (
            _concurrent_restore_observers(
                backup_api,
                {
                    table_a: {"Mutated Alpha", "Original Alpha"},
                    table_b: {"Mutated Beta", "Original Beta"},
                },
            )
            if concurrent_observers
            else nullcontext()
        )
        with observers:
            overwrite_restore = backup_api.cluster_restore(
                backup_id=backup_id,
                location=location,
                restore_mode="overwrite",
                table_names=[table_a, table_b],
            )
            assert overwrite_restore["status"] == "completed", overwrite_restore
            assert overwrite_restore["committed_table_count"] == 2, overwrite_restore
            assert overwrite_restore["triggered_table_count"] == 0, overwrite_restore
            assert overwrite_restore["skipped_table_count"] == 0, overwrite_restore
            assert overwrite_restore["failed_table_count"] == 0, overwrite_restore

        stale = backup_api.s.delete(
            backup_api.url + alias_path,
            headers={"If-Match": old_etag},
            timeout=30,
        )
        assert stale.status_code == 412, stale.text
        restored_alias = backup_api._request("GET", alias_path)
        assert restored_alias.ok, restored_alias.text
        assert restored_alias.json()["index"] == "full_text_index_v0"

        restored_docs = wait_until(
            lambda: _lookup_docs(backup_api, (table_a, table_b), "doc:1"),
            timeout_s=60.0,
            interval_s=1.0,
        )
        assert restored_docs is not None
        assert restored_docs[table_a]["title"] == "Original Alpha"
        assert restored_docs[table_b]["title"] == "Original Beta"

        repository = Path(backup_dir)
        aggregate = json.loads(
            (repository / f"{backup_id}-cluster-metadata.json").read_text()
        )
        sibling = next(
            entry
            for entry in aggregate["tables"]
            if _backup_entry_public_name(entry) == table_b
        )
        sibling_manifest = json.loads(
            (repository / f"{sibling['table_backup_id']}-metadata.json").read_text()
        )
        (repository / sibling_manifest["shards"][0]["snapshot_path"]).unlink()

        skip_damaged = backup_api.cluster_restore(
            backup_id=backup_id, location=location, restore_mode="skip_if_exists"
        )
        assert skip_damaged["skipped_table_count"] == 2, skip_damaged

        selective = backup_api.cluster_restore(
            backup_id=backup_id,
            location=location,
            table_names=[table_a],
            restore_mode="overwrite",
        )
        assert selective["status"] == "completed", selective
        assert selective["committed_table_count"] == 1, selective


@pytest.mark.parametrize("backup_format", ["native", "portable"])
def test_partial_cluster_backup_is_not_published_and_can_retry(
    backup_api, backup_format
):
    table_name = f"cluster_partial_{time.time_ns()}"
    missing_table = f"cluster_partial_missing_{time.time_ns()}"
    backup_id = f"cluster-partial-{time.time_ns()}"

    created = backup_api.create_table(
        table_name, num_shards=1, description="partial backup docs"
    )
    assert created["name"] == table_name
    _write_single_doc(
        backup_api,
        table_name,
        "doc:1",
        title="Partial Table",
        content="table survives partial backup",
    )
    assert wait_until(
        lambda: _top_hit(backup_api, table_name, "partial table", "doc:1"),
        timeout_s=60.0,
        interval_s=1.0,
    )

    with tempfile.TemporaryDirectory(prefix="antfly-cluster-partial-") as backup_dir:
        location = _file_location(backup_dir)

        # No existing owner returns per-table failures, not an invalid empty
        # cohort. Its reservation must be released before reusing the ID.
        missing = backup_api.cluster_backup(
            backup_id=backup_id,
            location=location,
            table_names=[missing_table],
            backup_format=backup_format,
        )
        assert missing["status"] == "failed"
        assert missing["tables"][0]["status"] == "failed"
        assert "not found" in missing["tables"][0]["error"]

        backup = backup_api.cluster_backup(
            backup_id=backup_id,
            location=location,
            table_names=[table_name, missing_table],
            backup_format=backup_format,
        )
        assert backup["status"] == "partial"
        by_name = {table["name"]: table for table in backup["tables"]}
        assert by_name[table_name]["status"] == "completed"
        assert by_name[missing_table]["status"] == "failed"
        assert "not found" in by_name[missing_table]["error"]

        # A partial attempt is diagnostic output, not a restorable aggregate.
        # It must remain absent from discovery, and cleanup must release the
        # reservation and all per-table artifacts so the same id is reusable.
        listed = backup_api.list_backups(location=location)
        matched = [item for item in listed["backups"] if item["backup_id"] == backup_id]
        assert matched == []

        created = backup_api.create_table(
            missing_table, num_shards=1, description="retry backup docs"
        )
        assert created["name"] == missing_table
        _write_single_doc(
            backup_api,
            missing_table,
            "doc:2",
            title="Recovered Missing Table",
            content="Recovered Missing Table retry publishes a complete aggregate",
        )
        assert wait_until(
            lambda: _top_hit(
                backup_api, missing_table, "recovered missing table", "doc:2"
            ),
            timeout_s=60.0,
            interval_s=1.0,
        )

        retried = backup_api.cluster_backup(
            backup_id=backup_id,
            location=location,
            table_names=[table_name, missing_table],
            backup_format=backup_format,
        )
        assert retried["status"] == "completed"
        assert {table["name"] for table in retried["tables"]} == {
            table_name,
            missing_table,
        }

        listed = backup_api.list_backups(location=location)
        matched = [item for item in listed["backups"] if item["backup_id"] == backup_id]
        assert len(matched) == 1
        assert set(matched[0]["tables"]) == {table_name, missing_table}

        backup_api.delete_table(table_name)
        backup_api.delete_table(missing_table)
        for deleted_table, doc_id in ((table_name, "doc:1"), (missing_table, "doc:2")):
            _wait_until_table_absent(
                backup_api, deleted_table, timeout_s=10.0, interval_s=0.5
            )
            _wait_until_absent(
                backup_api, deleted_table, doc_id, timeout_s=10.0, interval_s=0.5
            )

        restore = backup_api.cluster_restore(
            backup_id=backup_id,
            location=location,
            restore_mode="fail_if_exists",
        )
        assert restore["status"] == "completed"
        assert restore["committed_table_count"] == 2
        assert restore["triggered_table_count"] == 0
        assert restore["skipped_table_count"] == 0
        assert restore["failed_table_count"] == 0

        restored_doc = wait_until(
            lambda: _lookup_doc(backup_api, table_name, "doc:1"),
            timeout_s=60.0,
            interval_s=1.0,
        )
        assert restored_doc is not None
        assert restored_doc["title"] == "Partial Table"
        restored_missing_doc = wait_until(
            lambda: _lookup_doc(backup_api, missing_table, "doc:2"),
            timeout_s=60.0,
            interval_s=1.0,
        )
        assert restored_missing_doc is not None
        assert restored_missing_doc["title"] == "Recovered Missing Table"


def test_backup_restore_request_validation(backup_api):
    with tempfile.TemporaryDirectory(prefix="antfly-backup-validate-") as backup_dir:
        location = _file_location(backup_dir)
        table_name = f"validate_backup_case_{time.time_ns()}"

        created = backup_api.create_table(table_name, num_shards=1)
        assert created["name"] == table_name

        invalid_cases = (
            ("POST", f"/tables/{table_name}/backup", {}, "invalid backup request"),
            ("POST", f"/tables/{table_name}/restore", {}, "invalid restore request"),
            ("POST", "/backup", {}, "invalid backup request"),
            ("POST", "/restore", {}, "invalid restore request"),
            (
                "POST",
                f"/tables/{table_name}/backup",
                {
                    "backup_id": "snap",
                    "location": "ftp://bucket/path",
                    "connection": BACKUP_CONNECTION,
                },
                "unsupported backup location",
            ),
            (
                "POST",
                f"/tables/{table_name}/restore",
                {
                    "backup_id": "snap",
                    "location": "ftp://bucket/path",
                    "connection": BACKUP_CONNECTION,
                },
                "unsupported backup location",
            ),
            (
                "POST",
                "/backup",
                {
                    "backup_id": "snap",
                    "location": "ftp://bucket/path",
                    "connection": BACKUP_CONNECTION,
                },
                "unsupported backup location",
            ),
            (
                "POST",
                "/restore",
                {
                    "backup_id": "snap",
                    "location": "ftp://bucket/path",
                    "connection": BACKUP_CONNECTION,
                },
                "unsupported backup location",
            ),
            (
                "POST",
                "/restore",
                {
                    "backup_id": "snap",
                    "location": location,
                    "connection": BACKUP_CONNECTION,
                    "restore_mode": "bogus",
                },
                "invalid restore mode",
            ),
        )

        for method, path, payload, expected in invalid_cases:
            response = backup_api._request(method, path, payload)
            assert response.status_code == 400
            assert expected in response.text

        missing_location = backup_api.s.get(f"{backup_api.url}/backups", timeout=30)
        assert missing_location.status_code == 400
        assert "Missing required query parameter: location" in missing_location.text

        unsupported_location = backup_api.s.get(
            f"{backup_api.url}/backups?location=ftp://bucket/path&connection={BACKUP_CONNECTION}",
            timeout=30,
        )
        assert unsupported_location.status_code == 400
        assert "unsupported backup location" in unsupported_location.text

        encoded_location = backup_api.s.get(
            f"{backup_api.url}/backups",
            params={
                "location": "ftp://bucket/path",
                "connection": BACKUP_CONNECTION,
            },
            timeout=30,
        )
        assert encoded_location.status_code == 400
        assert "unsupported backup location" in encoded_location.text


def test_list_backups_empty_location(backup_api):
    with tempfile.TemporaryDirectory(prefix="antfly-empty-backups-") as backup_dir:
        location = _file_location(backup_dir)
        listed = backup_api.list_backups(location=location)
        assert listed == {"backups": []}


def test_restore_missing_backup_returns_bad_request(backup_api):
    table_name = f"restore_missing_{time.time_ns()}"
    missing_backup_id = f"missing-{time.time_ns()}"

    created = backup_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    with tempfile.TemporaryDirectory(prefix="antfly-missing-restore-") as backup_dir:
        location = _file_location(backup_dir)

        table_restore = backup_api._request(
            "POST",
            f"/tables/{table_name}/restore",
            {
                "backup_id": missing_backup_id,
                "location": location,
                "connection": BACKUP_CONNECTION,
            },
        )
        # Table restore must inspect the manifest before it can authorize every
        # stored destination. A missing manifest is therefore rejected at
        # admission and never consumes a durable job slot.
        assert table_restore.status_code == 400
        assert table_restore.json() == {"error": "invalid backup manifest"}

        cluster_restore = backup_api._request(
            "POST",
            "/restore",
            {
                "backup_id": missing_backup_id,
                "location": location,
                "connection": BACKUP_CONNECTION,
                "restore_mode": "fail_if_exists",
            },
        )
        # Cluster restore also validates repository admission before creating a job.
        assert cluster_restore.status_code == 400, cluster_restore.text
        assert "error" in cluster_restore.json(), cluster_restore.text
