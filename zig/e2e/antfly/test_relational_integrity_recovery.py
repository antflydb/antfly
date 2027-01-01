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

"""Distributed UNIQUE and foreign-key recovery under owner-link faults."""

import hashlib
import json
import os
import re
import secrets
import signal
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta

import pytest
import requests
import test_backup_restore as backups
import test_online_merge_recovery as merge_faults
from conftest import internal_service_headers, setting_authority_header
from helpers import (
    PhaseTimings,
    ddl_publication_pending,
    ddl_statement_not_applied,
    execute_distributed_sql,
    precommit_batch_retry_delay,
    retryable_precommit_read,
    wait_for_ddl_restore,
    wait_for_schema_validation,
    wait_until,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster
owner_link_fault = merge_faults.owner_link_fault


def test_sql_wait_exposes_last_refusal_without_replaying_unknown(monkeypatch):
    from unittest.mock import Mock

    import helpers

    cluster = Mock()
    cluster.debug_logs.return_value = ""
    session = Mock()
    response = session.post.return_value
    response.ok = False
    response.status_code = 503
    response.json.return_value = {
        "code": "53300",
        "message": "A consistent SQL statement read is temporarily unavailable.",
        "transaction_status": "idle",
        "retryable": True,
    }
    monkeypatch.setattr(helpers, "wait_until", lambda fn, **kwargs: fn() or fn())

    def execute():
        execute_distributed_sql(
            cluster,
            session,
            "http://example.invalid",
            "ALTER TABLE t DROP COLUMN c",
            retry_precommit_read=True,
        )

    with pytest.raises(AssertionError, match="53300") as failure:
        execute()
    assert failure.value.args[0][1]["attempts"] == 2
    response.status_code = 409
    response.text = '{"code":"40003","retryable":false}'
    with pytest.raises(AssertionError, match="40003"):
        execute()
    assert session.post.call_count == 3


@pytest.mark.parametrize(
    "hint",
    ["", " Retry the complete statement after a bounded delay."],
    ids=["plain", "hinted"],
)
def test_precommit_read_retry_requires_idle_statement_without_receipt(hint):
    message = "A consistent SQL statement read is temporarily unavailable." + hint
    diagnostic = {
        "code": "53300",
        "message": message,
        "transaction_status": "idle",
        "retryable": True,
    }
    assert retryable_precommit_read(diagnostic)
    for change in (
        {"rows": []},
        {"rows_affected": 1},
        {"mutation_outcome": "unknown"},
        {"admission_outcome": "admitted"},
        {"status": "committed"},
        {"catalog_receipt": {}},
        {"ddl_receipt": {}},
        {"code": "57014"},
        {"transaction_id": "recorded"},
        {"transaction_status": "active"},
        {"transaction_status": None},
        {"message": message + " Inspect transaction outcome."},
        {"retryable": False},
        {"code": "40001"},
    ):
        assert not retryable_precommit_read(diagnostic | change)


@pytest.fixture
def policy_credentials(monkeypatch):
    secret = secrets.token_hex(32)
    issuer = "antfly-policy-e2e"
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secret)
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", issuer)


@backups._replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
def test_row_policy_publishes_to_every_shard_and_survives_cold_restart(
    three_by_three_backup_cluster,
):
    _exercise_published_policy(three_by_three_backup_cluster)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        backups._protected_voter(
            "quepaxa", auth_enabled=True, data_voters=6, owner_volume=True
        )
    ],
    indirect=True,
)
@pytest.mark.usefixtures("policy_credentials")
@pytest.mark.parametrize("storage_mode", ["relational", "document"])
def test_encrypted_row_policy_streams_across_shard_rosters(
    three_by_three_backup_cluster,
    storage_mode,
):
    cluster = three_by_three_backup_cluster
    assert cluster.backend == cluster.data_backend == "quepaxa"
    assert len(cluster.data_node_ids) == 6
    _exercise_published_policy(cluster, spread=True, storage_mode=storage_mode)


def _constraints_enforced(cluster, session, table):
    # This is a read-only observation during placement, before the fault
    # schedule starts. A single transport timeout is not a terminal outcome.
    try:
        response = session.get(
            f"{cluster.data_api_urls[0]}/tables/{table}/constraints/status",
            timeout=5,
        )
    except (requests.Timeout, requests.ConnectionError):
        cluster.assert_processes_alive()
        return False
    if response.status_code == 200:
        return response.json().get("state") == "enforced"
    if response.status_code == 504:
        cluster.assert_processes_alive()
        return False
    assert response.status_code in (404, 409, 503), response.text
    return False


def test_constraint_observation_checks_liveness_after_a_timeout(monkeypatch):
    class Cluster:
        data_api_urls = ("http://unused.invalid",)
        checks = 0

        def assert_processes_alive(self):
            self.checks += 1

    cluster = Cluster()
    with requests.Session() as session:

        def stalled(*_args, **_kwargs):
            raise requests.ReadTimeout()

        monkeypatch.setattr(session, "get", stalled)
        assert not _constraints_enforced(cluster, session, "parent")
        assert cluster.checks == 1

        deadline = requests.Response()
        deadline.status_code = 504
        monkeypatch.setattr(session, "get", lambda *_args, **_kwargs: deadline)
        assert not _constraints_enforced(cluster, session, "parent")
        assert cluster.checks == 2

        bad = requests.Response()
        bad.status_code = 500
        bad._content = b"unexpected server failure"
        monkeypatch.setattr(session, "get", lambda *_args, **_kwargs: bad)
        with pytest.raises(AssertionError, match="unexpected server failure"):
            _constraints_enforced(cluster, session, "parent")


def _exercise_published_policy(cluster, *, spread=False, storage_mode="relational"):
    table = "published_policy"
    tenant = {"type": "keyword"}
    if storage_mode == "relational":
        tenant["x-antfly-sql-type"] = "text"
    schema = {
        "storage_mode": storage_mode,
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {"tenant": tenant},
                    "required": ["tenant"],
                    "additionalProperties": False,
                }
            }
        },
    }
    with requests.Session() as user:
        user.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        backups._create_cluster_table_when_admitted(
            cluster, user, table, {"num_shards": 3, "schema": schema}
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, replica_count=3),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        if spread:
            backups._restore_rosters(cluster, topology[1], 3)
        visible = {
            f"{prefix}:visible": {"tenant": "visible"} for prefix in ("0", "8", "z")
        }
        hidden = {
            f"{prefix}:hidden": {"tenant": "hidden"} for prefix in ("0", "8", "z")
        }
        backups._seed_cluster_docs_when_writable(cluster, user, table, visible | hidden)
        base = cluster.data_api_urls[0]
        for statement in (
            f"CREATE POLICY visible ON {table} USING (tenant = 'visible') WITH CHECK (tenant = 'visible')",
            f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY",
        ):
            response = user.post(
                f"{base}/sql", json={"statement": statement}, timeout=30
            )
            assert response.status_code in (200, 202), (
                statement,
                response.text,
                cluster.debug_logs(),
            )

        def require_policy(*, enabled=True, after_restart=False):
            readable = visible if enabled else visible | hidden
            deadline = time.monotonic() + 60

            def observed_policy():
                for endpoint in cluster.data_api_urls:
                    for key in (*visible, *hidden, "z:denied"):
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return False
                        response = _poll_visibility_read(
                            user,
                            f"{endpoint}/tables/{table}/documents/{key}",
                            params={"consistency": "read_index"},
                            timeout=min(5, remaining),
                        )
                        if response is None or response.status_code == 409:
                            return False
                        assert response.status_code in (200, 404), response.text
                        if key in readable:
                            if response.status_code != 200:
                                return False
                            assert response.json() == readable[key]
                        elif response.status_code != 404:
                            # Once enforcement has been observed on every
                            # shard, even one stale disclosure is a failure.
                            assert not after_restart and key != "z:denied", (
                                endpoint,
                                key,
                            )
                            return False
                    # Every gateway must forward the same principal to remote
                    # shards. Check the complete projection before accepting it.
                    relational = storage_mode == "relational"
                    route = "rows/query" if relational else "documents"
                    params = {"fields": ["tenant"], "limit": 10}
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    page = user.post(
                        f"{endpoint}/tables/{table}/{route}",
                        json=params,
                        timeout=min(10, remaining),
                    )
                    if page.status_code in (409, 503, 504):
                        return False
                    assert page.status_code == 200, page.status_code
                    documents = [
                        json.loads(line) for line in page.text.splitlines() if line
                    ]
                    if relational:
                        documents = [
                            {"_id": item["_id"], **item["row"]} for item in documents
                        ]
                    assert documents == [
                        {"_id": key, **readable[key]} for key in sorted(readable)
                    ]
                    if enabled and relational:
                        # Document scans cannot evaluate a relational policy.
                        # An unsupported projection must fail before HTTP success.
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return False
                        denied_page = user.post(
                            f"{endpoint}/tables/{table}/documents",
                            json=params,
                            timeout=min(10, remaining),
                        )
                        assert denied_page.status_code == 409, denied_page.status_code
                        assert "tenant" not in denied_page.text
                return True

            assert wait_until(observed_policy, timeout_s=60, interval_s=0.25), (
                cluster.debug_logs()
            )

        require_policy()
        created = user.post(
            f"{base}/tables/{table}/batch",
            json={"inserts": {"z:new": {"tenant": "visible"}}, "sync_level": "write"},
            timeout=15,
        )
        assert created.status_code == 201, (created.text, cluster.debug_logs())
        denied = user.post(
            f"{base}/tables/{table}/batch",
            json={"inserts": {"z:denied": {"tenant": "hidden"}}, "sync_level": "write"},
            timeout=15,
        )
        assert denied.status_code == 403, (denied.text, cluster.debug_logs())
        visible["z:new"] = {"tenant": "visible"}
        for process in cluster.data_procs:
            process.kill()
        for process in cluster.data_procs:
            process.wait(timeout=10)
        for index in range(len(cluster.data_procs)):
            cluster.restart_crashed_node(metadata=False, index=index)
        require_policy(after_restart=True)
        response = user.post(
            f"{base}/sql",
            json={"statement": f"ALTER TABLE {table} DISABLE ROW LEVEL SECURITY"},
            timeout=30,
        )
        assert response.status_code in (200, 202), (response.text, cluster.debug_logs())
        require_policy(enabled=False)


@pytest.mark.parametrize(
    "expected,reason",
    [
        ("UniqueConstraintViolation", "unique_constraint_violation"),
        ("ForeignKeyParentMissing", "foreign_key_parent_missing"),
        ("ForeignKeyReferenced", "foreign_key_referenced"),
    ],
)
@pytest.mark.parametrize("shape", ["direct", "json", "distributed"])
def test_constraint_probe_requires_exact_constraint_reason(expected, reason, shape):
    response = requests.Response()
    response.status_code = 409
    if shape == "direct":
        body = expected
    elif shape == "json":
        body = json.dumps({"error": expected})
    else:
        body = json.dumps(
            {"status": "aborted", "conflict": {"reason": reason, "retryable": False}}
        )
    response._content = body.encode()
    assert backups._constraint_probe_outcome(response, expected) is True
    wrong = (
        "ForeignKeyParentMissing"
        if expected == "UniqueConstraintViolation"
        else "UniqueConstraintViolation"
    )
    with pytest.raises(AssertionError):
        backups._constraint_probe_outcome(response, wrong)


@pytest.mark.parametrize(
    "status,body,retry",
    [
        (409, "batch transaction conflicted", True),
        (503, "write unavailable", True),
        (
            503,
            '{"code":"transaction_precommit_read_unavailable","retryable":true,"retry_after_ms":1000}',
            True,
        ),
        (
            503,
            '{"code":"transaction_precommit_aborted","retryable":true}',
            True,
        ),
        (
            503,
            '{"code":"constraint_activation_pending","retryable":true}',
            True,
        ),
        (
            409,
            '{"status":"aborted","conflict":{"kind":"participant_unavailable","retryable":true}}',
            True,
        ),
        (
            409,
            '{"status":"aborted","conflict":{"kind":"optimistic_conflict","retryable":true}}',
            True,
        ),
        (
            409,
            '{"status":"conflict","conflict":{"kind":"participant_unavailable","retryable":true}}',
            False,
        ),
        (409, '{"code":"transaction_outcome_unknown","retryable":false}', False),
        (409, "write outcome unknown", False),
        (409, "unrecognized conflict", False),
        (503, '{"error":"UniqueConstraintViolation"}', False),
        (
            503,
            "write committed locally; standby durability acknowledgment pending",
            False,
        ),
        (503, '{"retryable":true,"message":"service unavailable"}', False),
        (503, '{"code":[],"retryable":true}', False),
        (503, '{"code":{},"retryable":true}', False),
        (
            503,
            '{"code":"transaction_precommit_read_unavailable","retryable":true,"transaction_id":"opaque"}',
            False,
        ),
        (
            503,
            '{"code":"transaction_precommit_read_unavailable","retryable":true,"status":"committed_pending"}',
            False,
        ),
        (
            503,
            '{"code":"transaction_precommit_read_unavailable","retryable":false}',
            False,
        ),
        (504, "request deadline exceeded", False),
        (201, '{"inserted":1}', False),
        (202, '{"status":"committed_pending"}', False),
        (
            409,
            '{"code":"transaction_outcome_unknown","error":"UniqueConstraintViolation"}',
            False,
        ),
        (
            409,
            '{"status":"committed","conflict":{"reason":"unique_constraint_violation","retryable":false}}',
            False,
        ),
    ],
)
def test_constraint_probe_never_accepts_or_retries_uncertain_outcomes(
    status, body, retry
):
    response = requests.Response()
    response.status_code = status
    response._content = body.encode()
    if retry:
        assert (
            backups._constraint_probe_outcome(response, "UniqueConstraintViolation")
            is False
        )
    else:
        with pytest.raises(AssertionError):
            backups._constraint_probe_outcome(response, "UniqueConstraintViolation")


@pytest.mark.parametrize("retry_after_ms", [1250, 5000])
def test_constraint_probe_honors_precommit_backoff_and_original_deadline(
    monkeypatch, retry_after_ms
):
    from types import SimpleNamespace

    clock = [0.0]
    sleeps = []
    attempts = []

    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(backups.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(backups.time, "sleep", sleep)
    unavailable = requests.Response()
    unavailable.status_code = 503
    unavailable._content = json.dumps(
        {
            "code": "transaction_precommit_read_unavailable",
            "retryable": True,
            "retry_after_ms": retry_after_ms,
        }
    ).encode()
    rejected = requests.Response()
    rejected.status_code = 409
    rejected._content = b"ForeignKeyParentMissing"

    def post(url, **kwargs):
        attempts.append((url, kwargs))
        return unavailable if len(attempts) == 1 else rejected

    cluster = SimpleNamespace(
        data_api_urls=["http://fixture"],
        assert_processes_alive=lambda *, offline_data: None,
        debug_logs=lambda: "fixture logs",
    )

    def invoke():
        backups._assert_constraint_rejected(
            cluster,
            SimpleNamespace(post=post),
            "children",
            {"orphan": {"id": 999}},
            "ForeignKeyParentMissing",
            timeout_s=2.0,
        )

    if retry_after_ms == 1250:
        invoke()
        assert len(attempts) == 2
        assert attempts[0][1]["json"] == attempts[1][1]["json"]
        assert [attempt[1]["timeout"] for attempt in attempts] == [2.0, 0.75]
        assert sleeps == [1.25]
    else:
        with pytest.raises(AssertionError, match="constraint did not return"):
            invoke()
        assert len(attempts) == 1
        assert sleeps == [2.0]


@pytest.mark.parametrize(
    "failure", [requests.ConnectionError, requests.Timeout, requests.HTTPError]
)
def test_constraint_probe_does_not_replay_lost_responses(failure):
    class Cluster:
        data_api_urls = ("http://unused.invalid",)

        @staticmethod
        def assert_processes_alive(*, offline_data):
            assert not offline_data

        @staticmethod
        def debug_logs():
            return ""

    class Session:
        calls = 0

        def post(self, *_args, **_kwargs):
            self.calls += 1
            response = requests.Response()
            response.status_code = 503
            response._content = b'{"retryable":true}'
            raise failure("response lost", response=response)

    session = Session()
    with pytest.raises(AssertionError, match="response lost"):
        backups._assert_constraint_rejected(
            Cluster(), session, "rows", {"bad": {"id": 1}}, "UniqueConstraintViolation"
        )
    assert session.calls == 1


@pytest.mark.parametrize("mutation", ["insert", "delete"])
@pytest.mark.parametrize(
    "status,body,retry",
    [
        (503, "write unavailable", True),
        (409, "batch transaction conflicted", True),
        (409, "unique constraint violation", False),
        (503, "transaction outcome unknown", False),
        (503, '{"retryable":true,"message":"service unavailable"}', False),
        (503, "doc identity unavailable", False),
        (503, "write committed locally; standby acknowledgment pending", False),
        (500, "internal error", False),
    ],
)
def test_integrity_seed_only_retries_explicit_precommit_abort(
    status, body, retry, mutation
):
    class Cluster:
        data_api_urls = ("http://unused.invalid",)

        @staticmethod
        def assert_processes_alive():
            pass

        @staticmethod
        def debug_logs():
            return ""

    class Session:
        calls = 0

        def post(self, *_args, **_kwargs):
            self.calls += 1
            response = requests.Response()
            response.status_code = status if self.calls == 1 else 201
            response._content = body.encode() if self.calls == 1 else b'{"inserted":1}'
            response.url = "http://unused.invalid"
            response.request = requests.Request("POST", response.url).prepare()
            return response

    session = Session()
    batch = (
        {"inserts": {"key": {"id": 1}}}
        if mutation == "insert"
        else {"deletes": ("key",)}
    )
    if retry:
        assert backups._batch_cluster_docs_when_writable(
            Cluster(), session, "rows", **batch, timeout_s=1
        ) == {"inserted": 1}
        assert session.calls == 2
    else:
        with pytest.raises(AssertionError):
            backups._batch_cluster_docs_when_writable(
                Cluster(), session, "rows", **batch, timeout_s=1
            )
        assert session.calls == 1


@pytest.mark.parametrize("mutation", ["insert", "delete"])
@pytest.mark.parametrize(
    "failure", [requests.ConnectionError, requests.Timeout, requests.HTTPError]
)
def test_integrity_batch_does_not_replay_transport_exceptions(failure, mutation):
    class Cluster:
        data_api_urls = ("http://unused.invalid",)

        @staticmethod
        def assert_processes_alive():
            pass

        @staticmethod
        def debug_logs():
            return ""

    class Session:
        calls = 0

        def post(self, *_args, **_kwargs):
            self.calls += 1
            response = requests.Response()
            response.status_code = 503
            response._content = b'{"retryable":true}'
            raise failure("response lost", response=response)

    session = Session()
    batch = (
        {"inserts": {"key": {"id": 1}}}
        if mutation == "insert"
        else {"deletes": ("key",)}
    )
    with pytest.raises(AssertionError, match="batch transport failed: response lost"):
        backups._batch_cluster_docs_when_writable(
            Cluster(), session, "rows", **batch, timeout_s=0.1
        )
    assert session.calls == 1


@pytest.mark.parametrize("read_status", [404, 200, 503])
@pytest.mark.parametrize("timeout", [False, True])
def test_integrity_unknown_delete_is_observed_not_replayed(read_status, timeout):
    class Cluster:
        data_api_urls = ("http://unused.invalid",)

        @staticmethod
        def assert_processes_alive():
            pass

        @staticmethod
        def debug_logs():
            return ""

    class Session:
        calls = 0

        def post(self, *_args, **kwargs):
            self.calls += 1
            assert kwargs["allow_redirects"] is False
            if timeout:
                raise requests.ReadTimeout("response lost")
            assert kwargs["json"] == {"deletes": ["key"], "sync_level": "write"}
            response = requests.Response()
            response.status_code = 409
            response._content = (
                b'{"code":"transaction_outcome_unknown","retryable":false}'
            )
            return response

        def get(self, url, **kwargs):
            assert url == "http://unused.invalid/tables/rows/documents/key"
            assert kwargs["params"] == {"consistency": "read_index"}
            assert kwargs["allow_redirects"] is False
            response = requests.Response()
            response.status_code = read_status
            return response

    session = Session()
    if read_status == 404:
        assert (
            backups._batch_cluster_docs_when_writable(
                Cluster(),
                session,
                "rows",
                deletes=("key",),
                timeout_s=0.1,
                observation_timeout_s=0.1 if timeout else None,
            )
            is None
        )
    else:
        with pytest.raises(AssertionError, match="uncertain transaction"):
            backups._batch_cluster_docs_when_writable(
                Cluster(),
                session,
                "rows",
                deletes=("key",),
                timeout_s=0.1,
                observation_timeout_s=0.1 if timeout else None,
            )
    assert session.calls == 1


def test_transaction_fault_requires_observed_durable_coordinator_decision():
    fault = merge_faults.OwnerLinkFault("transaction_resolve")
    fault.require_durable_decision = True

    def control(group, phase, txn="target"):
        return {
            "txn_id": txn,
            "status": "committed",
            "_fault_path": f"/internal/v1/groups/{group}/tables/parent/txn-{phase}",
        }

    begin = control(11, "begin")
    envelope = json.dumps(["producer-begin-v1", "ordinary", {"txn_id": "target"}])
    fault.observe_request(
        merge_faults.parse_owner_control(envelope, begin["_fault_path"])
    )
    fault.observe_request(control(12, "begin"))
    assert not fault.block(0, control(11, "resolve"))
    assert not fault.block(1, control(12, "resolve"))
    rejected = requests.Response()
    rejected.status_code = 503
    fault.observe_response(0, control(11, "resolve"), rejected)
    assert not fault.block(1, control(12, "resolve"))
    accepted = requests.Response()
    accepted.status_code = 200
    fault.observe_response(0, control(11, "resolve"), accepted)
    assert not fault.block(0, control(11, "resolve"))
    assert not fault.block(1, control(12, "resolve", "unrelated"))
    assert fault.block(1, control(12, "resolve"))
    fault.clear_observed()
    fault.lose_first_committed_reply = True
    fault.drop_next_reply = True
    assert not fault.block(1, control(12, "resolve"))
    assert not fault.drop_reply(0, control(11, "resolve"))
    assert fault.drop_reply(1, control(12, "resolve"))
    assert fault.reply_dropped.is_set()
    assert fault.observed() == {1}
    assert not fault.drop_reply(1, control(12, "resolve"))


@pytest.fixture
def integrity_cluster(owner_link_fault, three_by_three_backup_cluster):
    return three_by_three_backup_cluster


def _schema(parent=None):
    result = {
        "storage_mode": "relational",
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {"id": {"type": "integer"}},
                    "required": ["id"],
                    "additionalProperties": False,
                }
            }
        },
    }
    if parent is None:
        result["unique_constraints"] = [{"name": "pk", "columns": ["id"]}]
    else:
        result["foreign_keys"] = [
            {
                "name": "parent_fk",
                "child_columns": ["id"],
                "parent_table": parent,
                "parent_columns": ["id"],
                "on_delete": "cascade",
            }
        ]
    return result


@backups._replication_backends(auth_enabled=True)
def test_mcp_initial_fk_retains_publication_identity_after_cold_quorum(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    parent, child = "mcp_parent", "mcp_child"
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        backups._create_full_roster_table(
            cluster, session, parent, {"num_shards": 3, "schema": _schema()}
        )
        assert backups._wait_for_constraints_enforced(
            session, cluster.data_api_urls[0], parent
        )
        url = cluster.data_api_urls[1].removesuffix("/db/v1") + "/mcp/v1"
        opened = session.post(
            url,
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            timeout=15,
        )
        opened.raise_for_status()
        # Submit CREATE once. A poll or a cold gateway must never resubmit it.
        created = session.post(
            url,
            headers={"Mcp-Session-Id": opened.headers["Mcp-Session-Id"]},
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "create_table",
                    "arguments": {
                        "tableName": child,
                        "fields": json.dumps(_schema(parent)),
                        "numShards": 3,
                    },
                },
            },
            timeout=60,
        )
        created.raise_for_status()
        response = created.json()
        assert "error" not in response, response
        result = response["result"]
        assert not result.get("isError"), result
        receipt = json.loads(result["content"][0]["text"])
        assert receipt["code"] == "fk_initial_create_publication", receipt
        assert receipt["state"] == "pending", receipt
        assert re.fullmatch("[0-9a-f]{32}", receipt["publication_id"])
        assert int(receipt["catalog_id"]) > 0
        assert backups._wait_for_constraints_enforced(
            session, cluster.data_api_urls[2], child
        )
        cluster.restart_cold_majority(metadata=True)
        assert wait_until(
            lambda: cluster.refresh_table_identity(child, session), timeout_s=60
        ), cluster.debug_logs()
        assert cluster.table_ids[child] == int(receipt["table_id"])
        assert backups._wait_for_constraints_enforced(
            session, cluster.data_api_urls[0], child
        )
        cluster.restart_crashed_node(metadata=True, index=0)
        assert wait_until(
            lambda: cluster.fully_replicated_topology(child), timeout_s=90
        ), cluster.debug_logs()
        backups._assert_constraint_rejected(
            cluster, session, child, {"z:orphan": {"id": 17}}, "ForeignKeyParentMissing"
        )
        backups._seed_cluster_docs_when_writable(
            cluster, session, parent, {"0:parent": {"id": 17}}
        )
        backups._seed_cluster_docs_when_writable(
            cluster, session, child, {"z:child": {"id": 17}}
        )


@backups._replication_backends(auth_enabled=True, automatic_split_bytes=32 * 1024)
@pytest.mark.parametrize(
    "with_references", [False, True], ids=["unique", "foreign-key"]
)
def test_unique_claims_follow_automatic_split_after_cold_majority(
    three_by_three_backup_cluster, with_references
):
    cluster = three_by_three_backup_cluster
    table = "unique_split"
    schema = _schema()
    schema["document_schemas"]["row"]["schema"]["properties"]["payload"] = {
        "type": "string"
    }
    rows = {
        f"row:{index:03d}": {
            "id": index,
            "payload": hashlib.shake_256(str(index).encode()).hexdigest(1024),
        }
        for index in range(64)
    }

    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "schema": schema}
        )
        initial = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert initial, cluster.debug_logs()
        assert backups._wait_for_constraints_enforced(
            session, cluster.data_api_urls[0], table
        ), cluster.debug_logs()
        child = "split_references"
        if with_references:
            child_schema = _schema(table)
            child_schema["foreign_keys"][0]["not_valid"] = True
            backups._create_cluster_table_when_admitted(
                cluster, session, child, {"num_shards": 1, "schema": child_schema}
            )
            assert wait_until(
                lambda: cluster.fully_replicated_topology(child, shard_count=1),
                timeout_s=90,
            ), cluster.debug_logs()
            assert backups._wait_for_constraints_enforced(
                session, cluster.data_api_urls[0], child
            ), cluster.debug_logs()
            backups._batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts={"row:000": {"id": 0}, "row:063": {"id": 63}},
            )
            backups._batch_cluster_docs_when_writable(
                cluster,
                session,
                child,
                inserts={"left-child": {"id": 0}, "right-child": {"id": 63}},
            )
        backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts=rows, timeout_s=90
        )
        split = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=180,
        )
        assert split, cluster.debug_logs()
        assert split[0] == initial[0] and initial[1] < split[1]
        catalog = cluster.metadata_snapshot(0, request_timeout_s=5)
        right = next(
            entry
            for entry in catalog["ranges"]
            if int(entry["group_id"]) in split[1] - initial[1]
        )
        moved = next(
            key
            for key in reversed(rows)
            if key >= right["start_key"]
            and (right["end_key"] is None or key < right["end_key"])
        )
        retained = next(key for key in rows if key < right["start_key"])

        cluster.restart_cold_majority(metadata=False, voters=(0, 1))
        for key, duplicate in ((moved, "a:duplicate"), (retained, "z:duplicate")):

            def row_visible(key=key):
                try:
                    response = session.get(
                        f"{cluster.data_api_urls[0]}/tables/{table}/documents/{key}",
                        params={"consistency": "read_index"},
                        timeout=5,
                    )
                except requests.RequestException:
                    return False
                return response.status_code == 200 and response.json() == rows[key]

            assert wait_until(row_visible, timeout_s=45), cluster.debug_logs()
            backups._assert_constraint_rejected(
                cluster,
                session,
                table,
                {duplicate: {"id": rows[key]["id"]}},
                "UniqueConstraintViolation",
                offline_data=(2,),
            )

        if with_references:
            assert moved == "row:063"
        # The earlier ReadIndex probes proved this key was present after
        # the restart. Submit to the recovered shard leader. A lost reply
        # permits observation only, including the independent cascade and
        # unique-claim reuse checks below.
        writer = cluster.wait_for_group_work_owner(
            session, table, int(right["group_id"]), excluded=2, catalog=0
        )
        backups._batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            deletes=(moved,),
            offline_data=(2,),
            api_url=cluster.data_api_urls[writer],
            observation_timeout_s=45,
        )
        if with_references:

            def child_references_match():
                try:
                    left, right = (
                        session.get(
                            f"{cluster.data_api_urls[0]}/tables/{child}/documents/{key}",
                            params={"consistency": "read_index"},
                            timeout=5,
                        )
                        for key in ("left-child", "right-child")
                    )
                except requests.RequestException:
                    return False
                return left.status_code == 200 and right.status_code == 404

            assert wait_until(child_references_match, timeout_s=45), (
                cluster.debug_logs()
            )

        backups._batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={"a:reclaimed": {"id": rows[moved]["id"]}},
            offline_data=(2,),
        )


@backups._replication_backends(auth_enabled=True, automatic_split_bytes=32 * 1024)
def test_automatically_split_initial_fk_child_keeps_references(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    parent, child = "split_parent", "initial_fk_split_child"
    child_schema = _schema(parent)
    child_schema["foreign_keys"][0]["not_valid"] = True
    child_schema["document_schemas"]["row"]["schema"]["properties"]["payload"] = {
        "type": "string"
    }
    rows = {
        f"child:{index:03d}": {
            "id": 17,
            "payload": hashlib.shake_256(str(index).encode()).hexdigest(1024),
        }
        for index in range(64)
    }

    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        for table, schema in ((parent, _schema()), (child, child_schema)):
            backups._create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": 1, "schema": schema}
            )
            assert wait_until(
                lambda table=table: cluster.fully_replicated_topology(
                    table, shard_count=1
                ),
                timeout_s=90,
            ), cluster.debug_logs()
        backups._batch_cluster_docs_when_writable(
            cluster, session, parent, inserts={"parent": {"id": 17}}
        )
        backups._batch_cluster_docs_when_writable(
            cluster, session, child, inserts=rows, timeout_s=90
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(child, shard_count=2),
            timeout_s=180,
        ), cluster.debug_logs()
        cluster.restart_cold_majority(metadata=False, voters=(0, 1))

        def child_rows_match(*, present: bool) -> bool:
            for voter in (0, 1):
                for key in ("child:000", "child:063"):
                    try:
                        response = session.get(
                            f"{cluster.data_api_urls[voter]}/tables/{child}/documents/{key}",
                            params={"consistency": "read_index"},
                            timeout=5,
                        )
                    except requests.RequestException:
                        return False
                    if present:
                        if response.status_code != 200 or response.json() != rows[key]:
                            return False
                    elif response.status_code != 404:
                        return False
            return True

        assert wait_until(lambda: child_rows_match(present=True), timeout_s=45), (
            cluster.debug_logs()
        )
        # This key addresses the new right range and must still enlist the
        # correct parent owner before it can publish a child.
        backups._assert_constraint_rejected(
            cluster,
            session,
            child,
            {"z:orphan": {"id": 999}},
            "ForeignKeyParentMissing",
            offline_data=(2,),
        )
        backups._batch_cluster_docs_when_writable(
            cluster, session, parent, deletes=("parent",), offline_data=(2,)
        )

        assert wait_until(lambda: child_rows_match(present=False), timeout_s=45), (
            cluster.debug_logs()
        )


@backups._replication_backends(auth_enabled=True)
def test_coordinated_ttl_cascades_after_cold_quorum(three_by_three_backup_cluster):
    _assert_coordinated_ttl(three_by_three_backup_cluster)


@pytest.fixture
def ttl_handoff_gate(monkeypatch, tmp_path):
    monkeypatch.setenv("ANTFLY_TEST_TTL_HANDOFF", str(tmp_path))
    return tmp_path


@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_TTL_HANDOFF") != "1" or not hasattr(signal, "SIGSTOP"),
    reason="requires a POSIX Debug server built with -Dtest-ttl-handoff=true",
)
@backups._replication_backends(auth_enabled=True)
@pytest.mark.parametrize("return_to_owner", [False, True], ids=["transfer", "return"])
def test_coordinated_ttl_rejects_resumed_owner(
    ttl_handoff_gate, three_by_three_backup_cluster, return_to_owner
):
    _assert_coordinated_ttl(
        three_by_three_backup_cluster,
        gate=ttl_handoff_gate,
        return_to_owner=return_to_owner,
    )


def _handoff_ttl(
    cluster,
    session,
    gate,
    parent,
    child,
    group,
    snapshot,
    former,
    status,
    return_to_owner,
):
    def log(voter):
        return cluster.data_log_paths[voter].read_text(errors="replace")

    def paused(voter):
        matches = re.findall(
            rf"ttl handoff paused group={group} generation=(\d+)", log(voter)
        )
        return int(matches[-1]) if matches else None

    captured = wait_until(lambda: paused(former), timeout_s=100)
    assert captured, cluster.debug_logs()
    assert (
        cluster.wait_for_group_work_owner(session, parent, group, snapshot=snapshot)
        == former
    )
    if return_to_owner:
        identity, initial = cluster.group_work_assignment(
            session, parent, group, snapshot, former
        )
        assert initial == captured
    process = cluster.data_procs[former]
    process.send_signal(signal.SIGSTOP)
    try:
        successor = cluster.wait_for_group_work_owner(
            session, parent, group, snapshot=snapshot, excluded=former
        )
        assert successor != former
    finally:
        process.send_signal(signal.SIGCONT)

    # The new worker must also have acquired authority. Hold it so that
    # deletion by the old worker cannot be hidden by a second expiration.
    current = wait_until(lambda: paused(successor), timeout_s=80)
    assert current and current > captured, cluster.debug_logs()
    assert wait_until(lambda: status(former, parent, "due-parent") == 200, timeout_s=20)
    if return_to_owner:
        successor = cluster.return_group_work_to(
            session, parent, group, snapshot, former, successor
        )
        renewed_identity, renewed = cluster.group_work_assignment(
            session, parent, group, snapshot, former, previous=current
        )
        assert renewed_identity == identity
        assert renewed > current
        current = renewed
    (gate / f"{group}-{captured}").touch()
    error = (
        "ShardWorkChanged"
        if cluster.data_backend == "quepaxa"
        else "GroupLeaderUnavailable"
    )
    failure = (
        f"ttl handoff prepare failed group={group} generation={captured} err={error}"
    )
    assert wait_until(lambda: failure in log(former), timeout_s=20), (
        cluster.debug_logs()
    )
    assert process.poll() is None
    if return_to_owner:
        # A second loss during prepare would only prove ordinary failover.
        assert cluster.group_work_assignment(
            session, parent, group, snapshot, former, previous=current - 1
        ) == (identity, current)
    for table, key in ((parent, "due-parent"), (child, "due-child")):
        assert status(successor, table, key) == 200, cluster.debug_logs()
    (gate / f"{group}-{current}").touch()


def _assert_coordinated_ttl(cluster, *, gate=None, return_to_owner=False):
    parent, child = "ttl_parent", "ttl_child"
    parent_schema = _schema()
    parent_schema["ttl"] = {"field": "expires", "duration": "30s"}
    parent_schema["document_schemas"]["row"]["schema"]["properties"]["expires"] = {
        "type": "datetime"
    }
    child_schema = _schema(parent)
    child_schema["foreign_keys"][0]["not_valid"] = True

    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        groups = {}
        for table, schema in ((parent, parent_schema), (child, child_schema)):
            backups._create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": 1, "schema": schema}
            )
            topology = wait_until(
                lambda table=table: cluster.fully_replicated_topology(
                    table, shard_count=1
                ),
                timeout_s=90,
            )
            assert topology, cluster.debug_logs()
            groups[table] = next(iter(topology[1]))
        assert groups[parent] != groups[child]

        start = time.monotonic()
        now = datetime.now(UTC)
        later = now + timedelta(days=1)
        backups._seed_cluster_docs_when_writable(
            cluster,
            session,
            parent,
            {
                "due-parent": {"id": 17, "expires": now.isoformat()},
                "live-parent": {"id": 18, "expires": later.isoformat()},
            },
        )
        backups._seed_cluster_docs_when_writable(
            cluster, session, child, {"due-child": {"id": 17}, "live-child": {"id": 18}}
        )

        def status(voter, table, key):
            try:
                response = session.get(
                    f"{cluster.data_api_urls[voter]}/tables/{table}/documents/{key}",
                    timeout=5,
                )
                return response.status_code
            except requests.RequestException:
                return None

        # The child has no TTL. Its disappearance requires an applied cascade.
        assert status(0, child, "due-child") == 200, cluster.debug_logs()
        group = groups[parent]
        catalog = cluster.wait_for_metadata_work_owner()
        snapshot = cluster.metadata_snapshot(catalog, request_timeout_s=10)
        former = cluster.wait_for_group_work_owner(
            session, parent, group, snapshot=snapshot
        )
        if cluster.data_backend == "quepaxa":
            initial = cluster.quepaxa_work_token(
                session, parent, snapshot, group, former
            )
            assert initial is not None
        voters = tuple(i for i in range(len(cluster.data_procs)) if i != former)
        assert time.monotonic() - start < 30, "parent TTL elapsed before the crash"
        if gate is None:
            cluster.restart_cold_majority(metadata=False, voters=voters)
        else:
            _handoff_ttl(
                cluster,
                session,
                gate,
                parent,
                child,
                group,
                snapshot,
                former,
                status,
                return_to_owner,
            )
            voters = tuple(range(len(cluster.data_procs)))
        assert wait_until(
            lambda: all(
                status(voter, parent, "due-parent") == 404
                and status(voter, child, "due-child") == 404
                and status(voter, child, "live-child") == 200
                and status(voter, parent, "live-parent") == 200
                for voter in voters
            ),
            timeout_s=100,
        ), cluster.debug_logs()

        if gate is not None:
            return
        # Discovery can claim work. Wait for the actual cascade first so that
        # the test cannot take over the shard on the scheduler's behalf.
        successor = cluster.wait_for_group_work_owner(
            session, parent, group, snapshot=snapshot, excluded=former, catalog=catalog
        )
        assert successor in voters
        if cluster.data_backend == "quepaxa":
            current = cluster.quepaxa_work_token(
                session, parent, snapshot, group, successor
            )
            assert current is not None
            # Same group, application, incarnation and configuration.
            assert current[:56] == initial[:56]
            assert current[56:64] != initial[56:64]
            assert int.from_bytes(current[64:72], "big") > int.from_bytes(
                initial[64:72], "big"
            )


def _poll_visibility_read(session, path, *, params=None, timeout=5):
    """One GET within a caller's existing visibility wait. Preserve a real 404."""
    try:
        response = session.get(path, params=params, timeout=timeout)
    except requests.exceptions.SSLError:
        raise
    except (requests.Timeout, requests.ConnectionError):
        return None
    if response.status_code in (503, 504):
        return None
    return response


def test_fk_visibility_timeout_never_proves_absence():
    attempts = []

    class Observer:
        @staticmethod
        def get(path, *, params, timeout):
            attempts.append((path, params, timeout))
            if len(attempts) == 1:
                raise requests.ReadTimeout()
            if len(attempts) == 2:
                raise requests.ConnectionError()
            response = requests.Response()
            response.status_code = [503, 504, 404, 403][len(attempts) - 3]
            return response

    def read():
        return _poll_visibility_read(
            Observer(), "/child", params={"consistency": "read_index"}
        )

    for _ in range(4):
        assert read() is None
    assert read().status_code == 404
    assert read().status_code == 403
    assert attempts == [("/child", {"consistency": "read_index"}, 5)] * 6


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param({"backend": "raft", "auth_enabled": True}, id="raft"),
        backups._quepaxa_backend(auth_enabled=True),
        backups._quepaxa_backend(
            test_id="quepaxa-five", auth_enabled=True, data_voters=5
        ),
    ],
    indirect=True,
)
def test_initial_not_valid_fk_enforces_new_rows_after_cold_restart(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    parent, child = "initial_fk_parent", "initial_fk_child"
    child_schema = _schema(parent)
    child_schema["foreign_keys"][0]["not_valid"] = True
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        for name, schema in ((parent, _schema()), (child, child_schema)):
            backups._create_full_roster_table(
                cluster,
                session,
                name,
                {"num_shards": 3, "schema": schema},
                timeout_s=90,
            )
            assert wait_until(
                lambda name=name: cluster.fully_replicated_topology(name), timeout_s=90
            ), cluster.debug_logs()

        backups._seed_cluster_docs_when_writable(
            cluster, session, parent, {"0:parent": {"id": 17}}
        )
        backups._seed_cluster_docs_when_writable(
            cluster, session, child, {"z:child": {"id": 17}}
        )

        voter_count = len(cluster.data_node_ids)
        restart_count = voter_count if voter_count == 3 else voter_count // 2 + 1
        offline_data = tuple(range(restart_count, voter_count))
        cluster.restart_cold_majority(
            metadata=False, voters=tuple(range(restart_count))
        )

        def child_schema_visible():
            response = _poll_visibility_read(
                session, f"{cluster.data_api_urls[0]}/tables/{child}"
            )
            if response is None or response.status_code == 404:
                return False
            schema = backups._check_response(response)["schema"]
            assert schema["foreign_keys"][0]["not_valid"] is True
            return True

        assert wait_until(child_schema_visible, timeout_s=60), cluster.debug_logs()

        def original_rows_recovered():
            for table, key in ((parent, "0:parent"), (child, "z:child")):
                observed = _poll_visibility_read(
                    session,
                    f"{cluster.data_api_urls[0]}/tables/{table}/documents/{key}",
                    params={"consistency": "read_index"},
                )
                if observed is None or observed.status_code == 404:
                    return False
                assert backups._check_response(observed) == {"id": 17}
            return True

        assert wait_until(original_rows_recovered, timeout_s=60), cluster.debug_logs()
        backups._assert_constraint_rejected(
            cluster,
            session,
            child,
            {"8:orphan": {"id": 999}},
            "ForeignKeyParentMissing",
            offline_data=offline_data,
        )
        backups._batch_cluster_docs_when_writable(
            cluster,
            session,
            child,
            inserts={"8:new-child": {"id": 17}},
            offline_data=offline_data,
        )
        validation = _submit_ddl_when_admitted(
            session,
            cluster.data_api_urls[1],
            f"ALTER TABLE {child} VALIDATE CONSTRAINT parent_fk",
        )
        assert validation is not None, cluster.debug_logs()
        # A lost admission response may still have submitted the DDL.
        # Accept only its exact recovery identity for observation. The
        # terminal proof and the public schema below are still required.
        if validation.status_code == 409:
            pending = validation.json()
            assert pending["command_tag"] == "DDL PENDING", pending
            assert pending["ddl_receipt"]["state"] == "admission_unknown", pending
        else:
            assert validation.status_code in (200, 202), (
                validation.text,
                cluster.debug_logs(),
            )
        receipt = validation.json()["ddl_receipt"]
        assert receipt["table"] == child
        assert int(receipt["table_id"]) == cluster.table_ids[child]
        assert receipt["schema_validation_token"]
        wait_for_schema_validation(
            session,
            f"{cluster.data_api_urls[0]}/tables/{child}",
            receipt["schema_validation_token"],
            cluster.debug_logs,
        )

        def validated():
            response = _poll_visibility_read(
                session, f"{cluster.data_api_urls[0]}/tables/{child}"
            )
            if response is None:
                return False
            keys = backups._check_response(response)["schema"]["foreign_keys"]
            assert len(keys) == 1 and keys[0]["name"] == "parent_fk"
            return not keys[0].get("not_valid", False)

        assert wait_until(validated, timeout_s=90), cluster.debug_logs()
        backups._batch_cluster_docs_when_writable(
            cluster, session, parent, deletes=("0:parent",), offline_data=offline_data
        )

        def children_absent():
            for key in ("z:child", "8:new-child"):
                response = _poll_visibility_read(
                    session,
                    f"{cluster.data_api_urls[0]}/tables/{child}/documents/{key}",
                    params={"consistency": "read_index"},
                )
                if response is None:
                    return False
                assert response.status_code in (200, 404), response.text
                if response.status_code != 404:
                    return False
            return True

        assert wait_until(children_absent, timeout_s=60), cluster.debug_logs()


@backups._replication_backends(auth_enabled=True)
def test_initial_partial_fk_builds_parent_support_before_publishing(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    parent, child = "initial_partial_fk_parent", "initial_partial_fk_child"
    parent_schema = _schema()
    parent_columns = parent_schema["document_schemas"]["row"]["schema"]
    parent_columns["properties"]["zone"] = {"type": "integer"}
    parent_columns["required"].append("zone")
    parent_schema["unique_constraints"] = [
        {"name": "parent_pk", "columns": ["id", "zone"]}
    ]
    child_schema = _schema(parent)
    child_schema["document_schemas"]["row"]["schema"]["properties"]["zone"] = {
        "type": "integer",
        "nullable": True,
    }
    child_schema["foreign_keys"][0].update(
        child_columns=["id", "zone"],
        parent_columns=["id", "zone"],
        match="partial",
    )

    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        backups._create_cluster_table_when_admitted(
            cluster, session, parent, {"num_shards": 3, "schema": parent_schema}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(parent), timeout_s=90
        ), cluster.debug_logs()
        backups._seed_cluster_docs_when_writable(
            cluster, session, parent, {"8:parent": {"id": 17, "zone": 4}}
        )

        backups._create_cluster_table_when_admitted(
            cluster, session, child, {"num_shards": 3, "schema": child_schema}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(child), timeout_s=90
        ), cluster.debug_logs()
        child_path = f"{cluster.data_api_urls[0]}/tables/{child}"

        def child_published():
            response = _poll_visibility_read(session, child_path)
            if response is None or response.status_code == 404:
                return False
            schema = backups._check_response(response)["schema"]
            return any(
                fk.get("match") == "partial" for fk in schema.get("foreign_keys", [])
            )

        assert wait_until(child_published, timeout_s=90), cluster.debug_logs()
        backups._seed_cluster_docs_when_writable(
            cluster, session, child, {"z:partial-child": {"id": 17}}
        )
        backups._assert_constraint_rejected(
            cluster,
            session,
            child,
            {"0:orphan": {"id": 999}},
            "ForeignKeyParentMissing",
        )


def _seed_cold_unique_owners(cluster, session, table):
    def scan():
        return execute_distributed_sql(
            cluster,
            session,
            cluster.data_api_urls[0],
            f"SELECT id, serial_number FROM {table} ORDER BY id",
            restart_read_snapshot=True,
            timeout_s=60,
        )["rows"]

    # Constraint publication and a full roster can precede the first
    # quorum read on a newly mounted range. Scan all three before BEGIN.
    # Keep the mutation outside the read retry loop even if BEGIN times out.
    assert scan() == []
    rows = {
        prefix: {"id": n, "serial_number": n + 100}
        for n, prefix in enumerate(("0:row", "8:row", "z:row"), 1)
    }
    backups._seed_cluster_docs_when_writable(cluster, session, table, rows)
    assert scan() == [
        [str(row["id"]), str(row["serial_number"])] for row in rows.values()
    ]


@backups._protected_replication_backends(auth_enabled=True, owner_volume=True)
def test_encrypted_unique_index_reads_cold_owners_from_metadata(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table, index = "cold_owners", "cold_owners_serial_idx"
    schema = _schema()
    row = schema["document_schemas"]["row"]["schema"]
    row["properties"]["serial_number"] = {"type": "integer"}
    row["required"].append("serial_number")
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        base = cluster.data_api_urls[0]
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 3, "schema": schema}
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        )
        assert topology, cluster.debug_logs()
        assert backups._wait_for_constraints_enforced(session, base, table)
        _seed_cold_unique_owners(cluster, session, table)

        def verify_owners():
            ring = cluster.process_env[
                f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"
            ]
            for node in cluster.data_node_ids:
                root = cluster.root / f"data-{node}-replicas"
                identity = (root / "root_identity.checkpoint").read_bytes()
                for group in topology[1]:
                    primary, _ = backups._table_directory_stores(
                        root, group, identity, cluster.backend
                    )
                    backups._verify_directory_key(
                        cluster.cli_binary, *primary, ring, expected_id="test"
                    )

        # Restore every voter before admitting an index decoder. Only the
        # encrypted data replicas can answer the prepare cut's owner reads.
        cluster.restart_cold_majority(metadata=True, voters=(0, 1, 2))
        cluster.restart_cold_majority(
            metadata=False, voters=(0, 1, 2), inspect_stopped=verify_owners
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table) == topology, timeout_s=90
        ), cluster.debug_logs()
        origin = (
            cluster.metadata_leader_public_url()
            if cluster.backend == "raft"
            else cluster.metadata_public_urls[0]
        )
        # Topology can converge before all owners can serve the prepare
        # cut's ReadIndex. Once begin is attempted, an unresolved admission
        # carries an index publication receipt and must never be replayed.
        ddl = execute_distributed_sql(
            cluster,
            session,
            origin,
            f"CREATE UNIQUE INDEX {index} ON {table} (serial_number)",
            retry_precommit_read=True,
            timeout_s=60,
        )
        assert backups._wait_for_relational_index_publication(
            session,
            base,
            table,
            index,
            ("serial_number",),
            ddl["ddl_receipt"],
            cluster=cluster,
        )
        # A distinct primary key must collide with an existing row only
        # through the newly backfilled index.
        backups._assert_constraint_rejected(
            cluster,
            session,
            table,
            {"z:duplicate": {"id": 4, "serial_number": 101}},
            "UniqueConstraintViolation",
        )
        for node in range(1, 4):
            root = cluster.root / f"metadata-{node}-replicas"
            assert root.is_dir() and not list(root.glob("group-*/table-db"))


@pytest.mark.parametrize("fault", [None, "existing", "unknown", "partial"])
def test_cold_unique_owner_seed_requires_both_scans(monkeypatch, fault):
    from unittest.mock import Mock

    import helpers

    def reply(status, body):
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        return response

    base = "http://fixture.invalid"
    cluster = Mock(
        data_api_urls=[base],
        debug_logs=Mock(return_value=""),
        assert_processes_alive=Mock(),
    )
    session = Mock()
    rows = [["1", "101"], ["2", "102"], ["3", "103"]]
    session.post.side_effect = [
        reply(
            503,
            {
                "code": "53300",
                "message": "A consistent SQL statement read is temporarily unavailable.",
                "retryable": True,
            },
        ),
        reply(200, {"rows": rows if fault == "existing" else []}),
        reply(409, {"code": "transaction_outcome_unknown", "retryable": False})
        if fault == "unknown"
        else reply(201, {"inserted": 3}),
        reply(200, {"rows": rows[:2] if fault == "partial" else rows}),
    ]
    session.get.return_value = reply(404, {})
    monkeypatch.setattr(helpers, "wait_until", lambda fn, **kwargs: fn() or fn())
    monkeypatch.setattr(backups, "wait_until", lambda fn, **kwargs: fn())
    if fault:
        with pytest.raises(AssertionError):
            _seed_cold_unique_owners(cluster, session, "owners")
    else:
        _seed_cold_unique_owners(cluster, session, "owners")

    expected = [base + "/sql"] * 2
    if fault != "existing":
        expected.append(base + "/tables/owners/batch")
    if fault == "unknown":
        session.get.assert_called_once()
        assert session.get.call_args.kwargs["params"] == {"consistency": "read_index"}
    elif fault != "existing":
        expected.append(base + "/sql")
    assert [call.args[0] for call in session.post.call_args_list] == expected
    for call in session.post.call_args_list:
        if call.args[0] == base + "/sql":
            assert call.kwargs["json"] == {
                "statement": "SELECT id, serial_number FROM owners ORDER BY id"
            }
        else:
            assert set(call.kwargs["json"]["inserts"]) == {"0:row", "8:row", "z:row"}


@backups._replication_backends(auth_enabled=True)
@pytest.mark.parametrize("creation", ["identity", "definition_copy"])
def test_initial_fk_publishes_sql_identity_counter(
    three_by_three_backup_cluster, creation
):
    cluster = three_by_three_backup_cluster
    base = cluster.data_api_urls[0]
    parent, child = "fk_identity_parent", "fk_identity_child"
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)

        def sql(statement):
            return execute_distributed_sql(
                cluster,
                session,
                base,
                statement,
                restart_read_snapshot=statement.startswith("SELECT "),
                retry_precommit_read=statement.startswith("INSERT INTO "),
                timeout_s=60,
            )

        sql(f"CREATE TABLE {parent} (id bigint PRIMARY KEY)")
        assert backups._wait_for_constraints_enforced(session, base, parent), (
            cluster.debug_logs()
        )
        if creation == "definition_copy":
            template = "fk_identity_template"
            sql(
                f"CREATE TABLE {template} "
                "(generated_id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
                "parent_id bigint DEFAULT 7)"
            )
            assert backups._wait_for_constraints_enforced(session, base, template), (
                cluster.debug_logs()
            )
            sql(
                f"CREATE TABLE {child} "
                f"(LIKE {template} INCLUDING ALL, FOREIGN KEY (parent_id) REFERENCES {parent} (id))"
            )
        else:
            sql(
                f"CREATE TABLE {child} "
                "(generated_id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
                f"parent_id bigint DEFAULT 7 REFERENCES {parent} (id))"
            )

        def child_published():
            response = _poll_visibility_read(session, f"{base}/tables/{child}")
            if response is None:
                return False
            assert response.status_code in (200, 404), response.text
            return response.status_code == 200

        assert wait_until(child_published, timeout_s=90), cluster.debug_logs()
        sql(f"INSERT INTO {parent} (id) VALUES (7)")
        insert = f"INSERT INTO {child} DEFAULT VALUES RETURNING generated_id, parent_id"
        assert sql(insert)["rows"] == [["1", "7"]]
        assert sql(insert)["rows"] == [["2", "7"]]

        if creation == "identity":
            index = "fk_identity_child_combined_idx"
            ddl = sql(
                f"CREATE UNIQUE INDEX {index} ON {child} (parent_id, generated_id)"
            )

            assert backups._wait_for_relational_index_publication(
                session,
                base,
                child,
                index,
                ("parent_id", "generated_id"),
                ddl["ddl_receipt"],
            ), cluster.debug_logs()

            # The same token must identify the published index through the
            # default route after the original gateway and a metadata voter go offline.
            cluster.restart_cold_majority(metadata=True)
            cluster.restart_cold_majority(metadata=False)
            base = cluster.data_api_urls[1]
            assert backups._wait_for_relational_index_publication(
                session,
                base,
                child,
                index,
                ("parent_id", "generated_id"),
                ddl["ddl_receipt"],
                qualified=False,
            ), cluster.debug_logs()
            rows = sql(
                f"SELECT generated_id, parent_id FROM {child} ORDER BY generated_id"
            )["rows"]
            assert rows == [["1", "7"], ["2", "7"]]
            generated, reference = sql(insert)["rows"][0]
            assert int(generated) > 2 and reference == "7"
            assert sql(
                f"SELECT generated_id, parent_id FROM {child} ORDER BY generated_id"
            )["rows"] == [*rows, [generated, reference]]


def test_ddl_retry_requires_explicit_nonadmission_without_receipt():
    diagnostic = {
        "code": "53300",
        "retryable": True,
        "transaction_status": "idle",
        "message": (
            "The relation catalog publication is not ready to authorize this DDL. "
            "No schema change was admitted. Wait for catalog publication, "
            "then retry the complete DDL."
        ),
    }
    assert ddl_publication_pending(diagnostic)
    for change in (
        {"transaction_status": "active"},
        {"transaction_id": "recorded"},
        {"ddl_receipt": {}},
        {"code": "57014"},
        {"message": "DDL outcome unknown."},
        {"retryable": False},
    ):
        assert not ddl_publication_pending(diagnostic | change)


def _submit_ddl_when_admitted(session, base, statement):
    def submit():
        response = session.post(
            f"{base}/sql", json={"statement": statement}, timeout=30
        )
        if response.status_code == 503:
            diagnostic = response.json()
            if (
                ddl_publication_pending(diagnostic)
                or retryable_precommit_read(diagnostic)
                or ddl_statement_not_applied(diagnostic)
            ):
                return None
        return response

    return wait_until(
        submit, timeout_s=45, ready_when=lambda response: response is not None
    )


def test_ddl_retries_only_explicit_idle_rejection_after_contention(monkeypatch):
    from unittest.mock import Mock

    statement = "CREATE TABLE child (parent_id bigint REFERENCES parent (id))"
    refusal = {
        "code": "55P03",
        "retryable": True,
        "transaction_status": "idle",
        "message": (
            "The database was busy with competing work; the statement was not applied. "
            "Retry the complete statement after a bounded delay."
        ),
    }

    def twice(fn, **kwargs):
        first = fn()
        return fn() if first is None else first

    monkeypatch.setattr(f"{__name__}.wait_until", twice)
    for change in (
        {},
        {"code": "40003"},
        {"message": "The requested SQL lock is held by another transaction."},
        {"retryable": False},
        {"transaction_status": "active"},
        {"transaction_id": "recorded"},
        {"admission_outcome": "admitted"},
        {"mutation_outcome": "unknown"},
        {"ddl_receipt": {}},
        {"catalog_receipt": {}},
        {"rows_affected": 0},
        {"rows": []},
        {"status": "committed"},
    ):
        rejected = Mock(status_code=503)
        rejected.json.return_value = refusal | change
        accepted = Mock(status_code=202)
        session = Mock()
        session.post.side_effect = [rejected, accepted]
        response = _submit_ddl_when_admitted(
            session, "http://example.invalid", statement
        )
        if change:
            assert response is rejected, change
            assert session.post.call_count == 1
        else:
            assert response is accepted
            first, second = session.post.call_args_list
            assert first == second


@backups._replication_backends(
    auth_enabled=True,
    repair_placements=True,
    default_shards_per_table=1,
    # A successor cannot seal the existing group without protected transfer.
    protect_quepaxa_replica=True,
)
@pytest.mark.usefixtures("policy_credentials")
def test_drain_relocates_published_foreign_key_shard(three_by_three_backup_cluster):
    _exercise_foreign_key_drain(three_by_three_backup_cluster)


@pytest.fixture
def without_quepaxa_transfer_keys(monkeypatch):
    monkeypatch.delenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING", raising=False)
    monkeypatch.delenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", raising=False)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        backups._quepaxa_backend(
            auth_enabled=True, repair_placements=True, default_shards_per_table=1
        )
    ],
    indirect=True,
)
@pytest.mark.usefixtures("policy_credentials", "without_quepaxa_transfer_keys")
def test_drain_rejects_unprotected_foreign_key_transfer(three_by_three_backup_cluster):
    _exercise_foreign_key_drain(three_by_three_backup_cluster, expect_refusal=True)


def _exercise_foreign_key_drain(cluster, *, expect_refusal=False):
    from test_scaling import (
        _metadata_mutation_once,
        _retry_metadata_mutation_until_admitted,
    )

    base = cluster.data_api_urls[0]
    parent, child = "relocation_parent", "relocation_child"
    original_nodes = set(cluster.data_node_ids)
    draining = max(original_nodes)
    replacement = cluster.data_node_ids.stop

    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)

        def query(url, statement, *, timeout=30):
            return session.post(
                f"{url}/sql", json={"statement": statement}, timeout=timeout
            )

        def create(table, statement):
            response = _submit_ddl_when_admitted(session, base, statement)
            assert response is not None and response.status_code in (200, 202), (
                statement,
                getattr(response, "text", None),
                cluster.debug_logs(),
            )

            def published():
                observed = session.get(f"{base}/tables/{table}", timeout=5)
                if observed.ok:
                    return int(observed.json()["table_id"])
                return None

            table_id = wait_until(published, timeout_s=90)
            assert table_id is not None, cluster.debug_logs()
            cluster.table_ids[table] = table_id

        create(parent, f"CREATE TABLE {parent} (id bigint PRIMARY KEY)")
        assert backups._wait_for_constraints_enforced(session, base, parent), (
            cluster.debug_logs()
        )
        create(
            child,
            f"CREATE TABLE {child} (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
            f"parent_id bigint DEFAULT 7 REFERENCES {parent} (id) ON DELETE CASCADE)",
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(child, shard_count=1),
            timeout_s=60,
        )
        assert topology is not None, cluster.debug_logs()
        _, groups = topology
        parent_insert = query(base, f"INSERT INTO {parent} VALUES (7)")
        assert parent_insert.ok, (parent_insert.text, cluster.debug_logs())
        insert = f"INSERT INTO {child} DEFAULT VALUES RETURNING id, parent_id"
        original = query(base, insert)
        assert original.ok and original.json()["rows"] == [["1", "7"]], original.text

        # Exercise the same cascade while every decoder is available. Raft
        # requires all applying peers to advertise support before its first
        # protocol barrier. The cold majority must retain that activation.
        for statement in (
            f"INSERT INTO {parent} VALUES (8)",
            f"INSERT INTO {child} (id, parent_id) VALUES (100, 8)",
            f"DELETE FROM {parent} WHERE id = 8",
        ):
            response = query(base, statement)
            assert response.ok, (statement, response.text, cluster.debug_logs())
        visible = query(base, f"SELECT id, parent_id FROM {child} ORDER BY id")
        assert visible.ok and visible.json()["rows"] == [["1", "7"]], visible.text

        def voters(peer=0):
            snapshot = cluster.metadata_snapshot(peer, request_timeout_s=5)
            return {
                int(p["record"]["local_node_id"])
                for p in snapshot["placement_intents"]
                if int(p["record"]["group_id"]) in groups
                and p["serving_state"] == "serving"
            }

        assert voters() == original_nodes
        with cluster.additional_data_frontend() as (new_base, new_log, new_process):
            assert wait_until(
                lambda: any(
                    int(store["node_id"]) == replacement
                    for store in cluster.metadata_snapshot(0, request_timeout_s=5)[
                        "stores"
                    ]
                ),
                timeout_s=30,
            ), cluster.debug_logs()
            cluster._enroll_store_roots((replacement,))
            shutdown = f"/internal/v1/nodes/{draining}/shutdown"
            _retry_metadata_mutation_until_admitted(
                lambda: _metadata_mutation_once(
                    cluster.metadata_admin_urls,
                    "PUT",
                    shutdown,
                    operation="drain a foreign-key voter",
                    json_body={"type": "remove", "reason": "e2e"},
                )
            )
            if expect_refusal:
                message = "QuePaxa voter replacement deferred err=ApplicationDecoderUnavailable"
                assert wait_until(
                    lambda: any(
                        message in path.read_text(errors="replace")
                        for path in cluster.metadata_log_paths
                    ),
                    timeout_s=45,
                ), cluster.debug_logs()
                assert voters() == original_nodes
                progress = requests.get(
                    cluster.metadata_admin_urls[0] + shutdown,
                    headers=internal_service_headers(),
                    timeout=5,
                )
                assert progress.ok and not progress.json()["safe_to_terminate"], (
                    progress.text
                )
                visible = query(base, f"SELECT id, parent_id FROM {child} ORDER BY id")
                assert visible.ok and visible.json()["rows"] == [["1", "7"]], (
                    visible.text
                )
                return

            survivors = original_nodes - {draining} | {replacement}

            def drained():
                assert new_process.poll() is None, backups._read_log_tail(new_log)
                for peer, admin in enumerate(cluster.metadata_admin_urls):
                    try:
                        response = requests.get(
                            admin + shutdown,
                            headers=internal_service_headers(),
                            timeout=2,
                        )
                        if response.ok and response.json()["safe_to_terminate"]:
                            return voters(peer) == survivors
                    except (requests.ConnectionError, requests.Timeout):
                        continue
                return False

            def diagnostics():
                snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
                placements = [
                    intent
                    for intent in snapshot["placement_intents"]
                    if int(intent["record"]["local_node_id"]) == replacement
                ]
                relocating = {int(p["record"]["group_id"]) for p in placements}
                reports = [
                    (store["node_id"], report)
                    for store in snapshot["stores"]
                    for report in store.get("group_statuses", [])
                    if int(report["group_id"]) in relocating
                ]
                return (
                    f"replacement placements: {placements}\nreports: {reports}\n"
                    + cluster.debug_logs()
                    + "\n"
                    + backups._read_log_tail(new_log)
                )

            assert wait_until(drained, timeout_s=90), diagnostics()
            cluster.restart_cold_majority(metadata=False, voters=(1,))

            def read_rows():
                try:
                    response = query(
                        new_base,
                        f"SELECT id, parent_id FROM {child} ORDER BY id",
                        timeout=5,
                    )
                except (requests.Timeout, requests.ConnectionError):
                    return None
                return response.json()["rows"] if response.ok else None

            assert wait_until(lambda: read_rows() == [["1", "7"]], timeout_s=45), (
                diagnostics()
            )
            # The child can serve reads before the parent can authorize
            # the FK lookup. A failed insert may already have consumed an
            # identity value, so establish both read paths before issuing it.
            parent_rows = execute_distributed_sql(
                cluster,
                session,
                new_base,
                f"SELECT id FROM {parent} WHERE id = 7",
                restart_read_snapshot=True,
                timeout_s=45,
            )
            assert parent_rows["rows"] == [["7"]], parent_rows
            new_row = query(new_base, insert)
            assert new_row.ok and new_row.json()["rows"] == [["2", "7"]], new_row.text
            orphan = execute_distributed_sql(
                cluster,
                session,
                new_base,
                f"INSERT INTO {child} (id, parent_id) VALUES (101, 99)",
                retry_precommit_read=True,
                allowed_error_code="23503",
            )
            assert orphan.get("code") == "23503", orphan

            def cascade_applied():
                if read_rows() != []:
                    return False
                try:
                    observed = query(
                        new_base, f"SELECT id FROM {parent} WHERE id = 7", timeout=5
                    )
                except (requests.Timeout, requests.ConnectionError):
                    return False
                return observed.ok and observed.json()["rows"] == []

            try:
                deleted = query(
                    new_base, f"DELETE FROM {parent} WHERE id = 7", timeout=45
                )
            except requests.Timeout as unknown:
                if not wait_until(cascade_applied, timeout_s=30):
                    unknown.add_note(diagnostics())
                    raise
            else:
                assert deleted.ok, (deleted.text, diagnostics())
                assert wait_until(cascade_applied, timeout_s=30), diagnostics()


@backups._replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
def test_initial_fk_is_enforced_through_a_new_partition(
    three_by_three_backup_cluster,
):
    _exercise_fk_partition(three_by_three_backup_cluster)


@backups._replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
@pytest.mark.parametrize("native_parent", [True, False], ids=["native", "replicated"])
def test_unlogged_partition_enforces_initial_foreign_keys(
    three_by_three_backup_cluster, native_parent
):
    _exercise_fk_partition(
        three_by_three_backup_cluster, native_parent=native_parent, native_child=True
    )


@pytest.mark.parametrize("owner_link_fault", ["partition_child_receipt"], indirect=True)
@backups._replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
@pytest.mark.parametrize("native_parent", [True, False], ids=["native", "replicated"])
def test_unlogged_partition_recovers_inflight_child(
    owner_link_fault, three_by_three_backup_cluster, native_parent
):
    _exercise_fk_partition(
        three_by_three_backup_cluster,
        native_parent=native_parent,
        native_child=True,
        interrupt=owner_link_fault,
    )


def _exercise_fk_partition(
    cluster, *, native_parent=False, native_child=False, interrupt=None
):
    target, parent, child = (
        "partition_fk_target",
        "partition_fk_parent",
        "partition_fk_child",
    )
    base = cluster.data_api_urls[0]
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)

        if native_child:
            assert wait_until(
                lambda: backups._native_relation_boot(
                    cluster, session, cluster.data_node_ids[0]
                ),
                timeout_s=40,
            ), cluster.debug_logs()

        table_ids = {}

        def sql(statement):
            return session.post(
                f"{base}/sql", json={"statement": statement}, timeout=30
            )

        def create(statement, name):
            response = _submit_ddl_when_admitted(session, base, statement)
            assert response is not None and response.status_code in (200, 202), (
                statement,
                response.text if response is not None else None,
                cluster.debug_logs(),
            )
            if native_child:
                table_ids[name] = int(response.json()["ddl_receipt"]["table_id"])
            if interrupt is not None and name == child:
                # The DDL is already admitted. Keep the provisioned image on
                # the data store while replacing the entire catalog process set.
                try:
                    assert wait_until(
                        lambda: interrupt.held(table_ids[child]), timeout_s=60
                    ), cluster.debug_logs()
                    cluster.restart_cold_majority(metadata=True)
                finally:
                    interrupt.heal()
            # The declaration has been accepted. Only poll its visibility,
            # including when a single GET times out during owner startup.
            deadline = time.monotonic() + 90
            last = None

            def visible():
                nonlocal last
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                try:
                    observed = session.get(
                        f"{base}/tables/{name}", timeout=min(5, remaining)
                    )
                except (requests.Timeout, requests.ConnectionError) as err:
                    last = type(err).__name__
                    return False
                last = (observed.status_code, observed.text[:256])
                return observed.status_code == 200

            assert wait_until(visible, timeout_s=90), (
                name,
                response.text[:512],
                last,
                cluster.debug_logs(),
            )

        parent_ddl = "CREATE UNLOGGED TABLE" if native_parent else "CREATE TABLE"
        child_ddl = "CREATE UNLOGGED TABLE" if native_child else "CREATE TABLE"
        create(f"{parent_ddl} {target} (id bigint PRIMARY KEY)", target)
        assert backups._wait_for_constraints_enforced(session, base, target), (
            cluster.debug_logs()
        )
        create(
            f"{parent_ddl} {parent} (id bigint REFERENCES {target} (id), "
            "created_at timestamptz, PRIMARY KEY (id, created_at)) PARTITION BY RANGE (created_at)",
            parent,
        )
        if interrupt is not None:
            interrupt.hold_next_child(table_ids.values())
        create(
            f"{child_ddl} {child} PARTITION OF {parent} "
            "FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
            child,
        )
        assert backups._wait_for_constraints_enforced(session, base, child), (
            cluster.debug_logs()
        )
        if native_child:
            # SQL names can differ from physical catalog keys. Verify each
            # generation through the identity returned at DDL admission.
            records = {
                int(table["table_id"]): table
                for table in cluster.metadata_snapshot(1 if interrupt else 0)["tables"]
            }
            for name, table_id in table_ids.items():
                descriptor = records[table_id].get("sql_persistence")
                if name == child or native_parent:
                    assert descriptor and descriptor["kind"] == "unlogged", name
                else:
                    assert descriptor is None, name

        for statement in (
            f"INSERT INTO {target} VALUES (17)",
            f"INSERT INTO {target} VALUES (18)",
            f"INSERT INTO {child} VALUES (17, '2026-06-01')",
        ):
            response = sql(statement)
            assert response.status_code == 200, (
                statement,
                response.text,
                cluster.debug_logs(),
            )

        cluster.restart_cold_majority(metadata=True)
        # A catalog restart must keep the active native image. Unlogged
        # rows have a different durability contract on data-owner loss.
        if not native_child:
            cluster.restart_cold_majority(metadata=False)
        base = cluster.data_api_urls[1]
        # Resolve the recovered constraint through its qualified catalog
        # address before exercising the same table via unqualified SQL.
        qualified = f"{base}/databases/default/namespaces/public"
        assert backups._wait_for_constraints_enforced(session, qualified, child), (
            cluster.debug_logs()
        )

        def sql_after_reopen(statement):
            def execute():
                response = sql(statement)
                if response.status_code == 503 and retryable_precommit_read(
                    response.json()
                ):
                    return None
                return response

            result = wait_until(
                execute, timeout_s=30, ready_when=lambda response: response is not None
            )
            assert result is not None, (statement, cluster.debug_logs())
            return result

        response = sql_after_reopen(f"INSERT INTO {child} VALUES (99, '2026-06-01')")
        assert response.status_code >= 400 and response.json()["code"] == "23503", (
            response.text,
            cluster.debug_logs(),
        )
        response = sql_after_reopen(f"INSERT INTO {child} VALUES (18, '2026-06-01')")
        assert response.status_code == 200, (response.text, cluster.debug_logs())
        response = sql_after_reopen(f"SELECT id FROM {parent} ORDER BY id")
        assert response.status_code == 200, (response.text, cluster.debug_logs())
        assert response.json()["rows"] == [["17"], ["18"]]


@backups._replication_backends(auth_enabled=True)
def test_partition_create_reports_unsupported_key(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    base = cluster.data_api_urls[0]
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        response = _submit_ddl_when_admitted(
            session,
            base,
            "CREATE TABLE invalid_partition_key (id bigint PRIMARY KEY) PARTITION BY RANGE (id)",
        )
        assert response is not None, cluster.debug_logs()
        assert response.status_code >= 400 and response.json()["code"] == "0A000", (
            response.text,
            cluster.debug_logs(),
        )
        assert (
            session.get(f"{base}/tables/invalid_partition_key", timeout=5).status_code
            == 404
        )


@backups._replication_backends(auth_enabled=True)
@pytest.mark.parametrize("ingress", ["rest", "sql"])
def test_publish_not_valid_fk_with_existing_rows(
    three_by_three_backup_cluster, ingress
):
    cluster = three_by_three_backup_cluster
    parent, child = "publication_fk_parent", "publication_fk_child"
    base = cluster.data_api_urls[0]
    child_url = f"{base}/tables/{child}"
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        for name in (parent, child):
            schema = _schema()
            schema["unique_constraints"][0]["name"] = f"{name}_pk"
            backups._create_cluster_table_when_admitted(
                cluster, session, name, {"num_shards": 3, "schema": schema}
            )
            assert wait_until(
                lambda name=name: cluster.fully_replicated_topology(name), timeout_s=90
            ), cluster.debug_logs()

        historical_orphan = {"id": 99}
        backups._seed_cluster_docs_when_writable(
            cluster, session, parent, {"0:parent": {"id": 17}, "8:spare": {"id": 18}}
        )
        backups._seed_cluster_docs_when_writable(
            cluster,
            session,
            child,
            {"z:existing-child": {"id": 17}, "0:historical-orphan": historical_orphan},
        )

        if ingress == "rest":
            foreign_keys = _schema(parent)["foreign_keys"]
            foreign_keys[0]["not_valid"] = True
            response = session.patch(
                f"{child_url}/schema", json={"foreign_keys": foreign_keys}, timeout=30
            )
            assert response.status_code == 202, (
                f"{response.text}\n{cluster.debug_logs()}"
            )
            accepted = response.json()
            assert accepted["code"] == "fk_generation_publication"
        else:
            response = session.post(
                f"{base}/sql",
                json={
                    "statement": f"ALTER TABLE {child} ADD CONSTRAINT parent_fk "
                    f"FOREIGN KEY (id) REFERENCES {parent} (id) ON DELETE CASCADE NOT VALID"
                },
                timeout=30,
            )
            assert response.status_code in (200, 202), (
                response.text,
                cluster.debug_logs(),
            )
            accepted = response.json()["ddl_receipt"]
            assert accepted["fk_generation_publication_id"]

        def published():
            observed = _poll_visibility_read(session, child_url)
            if observed is None:
                return False
            schema = backups._check_response(observed)["schema"]
            if schema.get("version", 0) != accepted["schema_version"]:
                return False
            assert schema["foreign_keys"][0]["not_valid"] is True
            return True

        status_call = json.dumps(
            {"fk_generation_publication_status": int(accepted["table_id"])},
            separators=(",", ":"),
        ).encode()
        last_publication = {}

        def complete():
            nonlocal last_publication
            headers = {
                **internal_service_headers(),
                **setting_authority_header(status_call, "read"),
                "Content-Type": "application/json",
                "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            }
            for url in cluster.metadata_admin_urls:
                observed = session.post(
                    f"{url}/internal/v1/system-catalog",
                    data=status_call,
                    headers=headers,
                    timeout=6,
                )
                if observed.status_code in (503, 504):
                    continue
                state = backups._check_response(observed)
                last_publication = {
                    "phase": state["phase"],
                    "revision": state["revision"],
                    "installed": [
                        receipt["group_id"] for receipt in state["child_installed"]
                    ],
                    "child_groups": [
                        owner["group_id"] for owner in state["plan"]["child_ranges"]
                    ],
                    "parent_coverage_acks": len(state["parent_coverage_acknowledged"]),
                }
                assert state["phase"] != "canceled", last_publication
                return state["phase"] == "published"
            return False

        if not wait_until(complete, timeout_s=90):
            diagnostics = []
            for name in (parent, child):
                try:
                    status = session.get(
                        f"{base}/tables/{name}/constraints/status", timeout=5
                    )
                    diagnostics.append(
                        f"{name}: {status.status_code} {status.text[:2000]}"
                    )
                except requests.RequestException as exc:
                    diagnostics.append(f"{name}: {exc}")
            pytest.fail(
                "\n".join([str(last_publication), *diagnostics, cluster.debug_logs()])
            )
        assert wait_until(published, timeout_s=30), cluster.debug_logs()
        backups._assert_constraint_rejected(
            cluster,
            session,
            child,
            {"8:new-orphan": {"id": 98}},
            "ForeignKeyParentMissing",
        )
        backups._seed_cluster_docs_when_writable(
            cluster, session, child, {"8:new-child": {"id": 18}}
        )
        backups._batch_cluster_docs_when_writable(
            cluster, session, parent, deletes=("0:parent", "8:spare")
        )

        def cascaded():
            for key in ("z:existing-child", "8:new-child"):
                observed = session.get(
                    f"{child_url}/documents/{key}",
                    params={"consistency": "read_index"},
                    timeout=5,
                )
                assert observed.status_code in (200, 404, 503, 504), observed.text
                if observed.status_code != 404:
                    return False
            return True

        assert wait_until(cascaded, timeout_s=60), cluster.debug_logs()
        observed = session.get(
            f"{child_url}/documents/0:historical-orphan",
            params={"consistency": "read_index"},
            timeout=5,
        )
        assert backups._check_response(observed) == historical_orphan


@pytest.mark.parametrize(
    "owner_link_fault,offline_mode",
    [
        pytest.param("initial_fk_child_provision", "lagging", id="unprovisioned"),
        pytest.param(
            "initial_fk_child_provision", "missing_root", id="missing-local-root"
        ),
        pytest.param(
            "initial_fk_child_provision", "missing_decoder", id="decoder-offline"
        ),
        pytest.param(
            "initial_fk_child_receipt", "hidden_child", id="hidden-child-receipt"
        ),
    ],
    indirect=["owner_link_fault"],
)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [backups._quepaxa_backend(auth_enabled=True)],
    indirect=True,
)
def test_canceled_initial_fk_unlinks_an_offline_quepaxa_replica(
    owner_link_fault, three_by_three_backup_cluster, offline_mode
):
    _cancel_initial_fk_with_offline_replica(
        owner_link_fault, three_by_three_backup_cluster, offline_mode
    )


@pytest.mark.parametrize(
    "owner_link_fault",
    ["initial_fk_parent_receipt", "initial_fk_child_provision"],
    indirect=True,
)
@backups._replication_backends(auth_enabled=True)
def test_cancel_initial_fk_with_offline_replica(
    owner_link_fault, three_by_three_backup_cluster
):
    _cancel_initial_fk_with_offline_replica(
        owner_link_fault, three_by_three_backup_cluster, "active_decoder"
    )


def _cancel_initial_fk_with_offline_replica(owner_link_fault, cluster, offline_mode):
    writer = cluster.data_api_urls[0]
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        backups._create_cluster_table_when_admitted(
            cluster, session, "cancel_parent", {"num_shards": 1, "schema": _schema()}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology("cancel_parent", shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        response = session.post(
            writer + "/tables/cancel_child",
            json={"schema": _schema("cancel_parent")},
            timeout=20,
        )
        assert response.status_code == 202, response.text
        child = int(response.json()["table_id"])
        assert wait_until(owner_link_fault.observed, timeout_s=60), cluster.debug_logs()

        target = 0
        if cluster.backend == "raft":
            leader = cluster.metadata_stable_leader_id(timeout_s=30)
            assert leader is not None, cluster.debug_logs()
            target = leader - 1

        def catalog_call(command, *, admin=False):
            body = json.dumps(command, separators=(",", ":")).encode()
            headers = {
                **internal_service_headers(),
                **setting_authority_header(body, "admin" if admin else "read"),
                "Content-Type": "application/json",
                "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            }
            return session.post(
                cluster.metadata_admin_urls[target] + "/internal/v1/system-catalog",
                data=body,
                headers=headers,
                timeout=6,
            )

        def publication_at(phase):
            try:
                observed = catalog_call({"fk_initial_create_status": child})
            except (requests.ConnectionError, requests.Timeout):
                return None
            if observed.status_code in (503, 504):
                return None
            publication = backups._check_response(observed)
            return publication if publication["phase"] == phase else None

        phase = (
            "staging_parents"
            if owner_link_fault.window == "initial_fk_parent_receipt"
            else "provisioning_child"
        )
        staged = wait_until(lambda: publication_at(phase), timeout_s=30)
        assert staged, cluster.debug_logs()
        (child_range,) = staged["plan"]["child_ranges"]
        group = int(child_range["group_id"])
        roots = [
            cluster.root / f"data-{node}-replicas" for node in cluster.data_node_ids
        ]
        group_dirs = [root / f"group-{group}" for root in roots]
        assert wait_until(
            lambda: all(
                (path / "table-db").is_dir()
                and (
                    cluster.backend == "raft"
                    or any(path.glob(".antfly-quepaxa-initial-fk-v1-*"))
                )
                for path in group_dirs
            ),
            timeout_s=20,
        ), cluster.debug_logs()

        offline = len(roots) - 1
        if offline_mode in ("lagging", "missing_root"):
            # Initial decoder activation needs every voter. Keep this voter
            # available for the probe while isolating its application history.
            owner_link_fault.hold_initial_fk_voter(
                group, cluster.data_node_ids[offline]
            )
        else:
            cluster.data_procs[offline].kill()
            cluster.data_procs[offline].wait(timeout=10)
        offline_metadata = len(cluster.metadata_procs) - 1
        if offline_mode == "missing_decoder":
            # Enrollment preceded child admission. A surviving catalog quorum
            # can now certify the cancellation while the parent voter is down.
            cluster.metadata_procs[offline_metadata].kill()
            cluster.metadata_procs[offline_metadata].wait(timeout=10)
        canceled = catalog_call(
            {
                "fk_initial_create_mutate": {
                    "catalog_coverage": staged["plan"]["catalog_coverage"],
                    "plan_id": staged["plan"]["id"],
                    "child_table_id": child,
                    "expected_revision": staged["revision"],
                    "action": "cancel",
                }
            },
            admin=True,
        )
        backups._check_response(canceled)
        terminal = wait_until(lambda: publication_at("canceled"), timeout_s=60)
        assert terminal, cluster.debug_logs()
        if terminal.get("unpublished_cancellation", False):
            assert phase == "provisioning_child"
            assert terminal["parent_canceled"] == terminal["child_canceled"] == []
        else:
            assert phase != "provisioning_child" or cluster.backend == "raft"
            (receipt,) = terminal["child_canceled"]
            assert int(receipt["group_id"]) == group
            assert any(receipt["digest"])
            assert terminal["parent_canceled"]
        # The catalog may become terminal while physical cleanup still owes
        # exact acknowledgements from individual store roots.
        if offline_mode in ("missing_decoder", "hidden_child"):
            assert cluster.data_procs[offline].poll() is not None
            assert not any(
                (roots[offline] / ".antfly-initial-fk-retired").glob(
                    f"group-{group}-*.done"
                )
            )
        if offline_mode in ("lagging", "missing_root"):
            cluster.data_procs[offline].kill()
            cluster.data_procs[offline].wait(timeout=10)
        assert group_dirs[offline].is_dir()
        if offline_mode == "missing_root":
            # Preserve the exact cold image outside the registered store.
            # This exercises absent local storage after terminal cancellation
            # without fabricating a decoder response for an unopened voter.
            isolated_path = cluster.root / "isolated-child-image"
            group_dirs[offline].rename(isolated_path)
        if offline_mode == "missing_decoder":
            cluster.restart_crashed_node(metadata=True, index=offline_metadata)
        cluster.restart_crashed_node(metadata=False, index=offline)
        owner_link_fault.resume_initial_fk_retirement()

        def retirement_acknowledged():
            cluster.assert_processes_alive()
            return all(
                not directory.exists()
                and any(
                    (root / ".antfly-initial-fk-retired").glob(f"group-{group}-*.done")
                )
                for directory, root in zip(group_dirs, roots, strict=True)
            )

        assert wait_until(retirement_acknowledged, timeout_s=75), cluster.debug_logs()
        if offline_mode == "missing_root":
            assert isolated_path.is_dir()
        assert (
            session.get(writer + "/tables/cancel_child", timeout=5).status_code == 404
        )
        assert session.get(writer + "/tables/cancel_parent", timeout=5).ok


@pytest.mark.parametrize(
    "owner_link_fault,crash,three_by_three_backup_cluster",
    [
        ("transaction_resolve", "owner", None),
        ("transaction_resolve", "reply_loss", None),
        *[
            pytest.param(
                "transaction_resolve",
                crash,
                {"backend": "quepaxa"},
                id=f"quepaxa-{crash}",
                marks=pytest.mark.skipif(
                    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
                ),
            )
            for crash in ("owner", "reply_loss", "frontend")
        ],
        *[
            pytest.param(
                "transaction_resolve",
                "reply_loss",
                {
                    "backend": backend,
                    "pgwire": {
                        "max_transactions": 1,
                        "max_transaction_waiters": 0,
                        "idle_transaction_timeout_ms": 180000,
                    },
                },
                id=case_id,
                marks=pytest.mark.skipif(
                    backend == "quepaxa"
                    and os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
                ),
            )
            for backend, case_id in (
                ("raft", "reply-loss-with-full-pgwire-pools"),
                ("quepaxa", "quepaxa-reply-loss-with-full-pgwire-pools"),
            )
        ],
    ],
    indirect=["owner_link_fault", "three_by_three_backup_cluster"],
)
def test_fk_cascade_recovers_claims_references_and_rows(
    integrity_cluster, owner_link_fault, crash
):
    cluster, fault = integrity_cluster, owner_link_fault
    fault.heal()  # Only the test mutation, not activation/seed, is faulted.
    parent, child = (f"integrity_{kind}_{time.time_ns()}" for kind in ("p", "c"))
    with requests.Session() as session, ExitStack() as pressure:
        holders = []
        if isinstance(cluster, backups.PgwireBackupCluster):
            session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        session.headers.update({"Connection": "close"})
        for table, schema in ((parent, _schema()), (child, _schema(parent))):
            backups._create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": 3, "schema": schema}
            )
            assert wait_until(
                lambda table=table: cluster.fully_replicated_topology(table),
                timeout_s=90,
            ), cluster.debug_logs()

            assert wait_until(
                lambda table=table: _constraints_enforced(cluster, session, table),
                timeout_s=90,
            ), cluster.debug_logs()
        backups._seed_cluster_docs_when_writable(
            cluster, session, parent, {"0:parent": {"id": 17}}
        )
        children = {f"{prefix}:child": {"id": 17} for prefix in ("0", "8", "z")}
        backups._seed_cluster_docs_when_writable(cluster, session, child, children)

        if isinstance(cluster, backups.PgwireBackupCluster):
            psycopg = pytest.importorskip("psycopg")

            def connect(port):
                return psycopg.connect(
                    host=cluster.host,
                    port=port,
                    dbname="default",
                    user="admin",
                    password=backups.AUTH_BOOTSTRAP_PASSWORD,
                    sslmode="disable",
                    autocommit=True,
                    connect_timeout=5,
                )

            for port in cluster.pgwire_ports:
                owner = pressure.enter_context(connect(port))
                peer = pressure.enter_context(connect(port))
                owner.execute("BEGIN")
                with pytest.raises(psycopg.Error) as refused:
                    peer.execute("BEGIN")
                assert refused.value.sqlstate == "53300"
                holders.append((owner, peer))

        with fault.lock:
            fault.healed = False
            fault.hits.clear()
            fault.require_durable_decision = True
            if crash == "reply_loss":
                # Deliver the first post-decision participant effect and lose
                # its successful reply directly, not a prior rejected attempt.
                fault.lose_first_committed_reply = True
                fault.drop_next_reply = True
        # Coordinate from a server that hosts no participant group. Every
        # participant resolution must cross the proxy.
        frontend_log = None
        frontend_process = None
        if cluster.backend == "quepaxa":
            mutation_api, frontend_log, frontend_process = pressure.enter_context(
                cluster.additional_data_frontend()
            )

            def frontend_ready():
                response = session.get(
                    f"{mutation_api}/tables/{parent}/documents/0:parent",
                    params={"consistency": "read_index"},
                    timeout=5,
                )
                if response.status_code == 503:
                    return False
                return backups._check_response(response).get("id") == 17

            assert wait_until(frontend_ready, timeout_s=15), (
                "frontend could not read the seeded parent through a remote voter\n"
                f"{backups._read_log_tail(frontend_log)}\n{cluster.debug_logs()}"
            )
        else:
            mutation_api = cluster.metadata_leader_public_url(timeout_s=30)

        def transaction_diagnostics():
            frontend = backups._read_log_tail(frontend_log) if frontend_log else ""
            return (
                f"transaction transport={fault.transaction_observations}\n"
                f"owner errors={fault.failed_responses()}\n{frontend}\n"
                f"{cluster.debug_logs()}"
            )

        def delete_parent():
            # Only explicit pre-commit unavailability permits a new attempt.
            # Neither transport loss nor post-decision 503 may be replayed.
            deadline = time.monotonic() + 60
            result = None
            while (remaining := deadline - time.monotonic()) > 0.1:
                result = requests.post(
                    f"{mutation_api}/tables/{parent}/batch",
                    auth=session.auth,
                    json={"deletes": ["0:parent"], "sync_level": "write"},
                    timeout=remaining,
                    headers={"Connection": "close"},
                )
                with fault.lock:
                    decision_seen = bool(fault.committed_decisions)
                if decision_seen:
                    return result
                delay = precommit_batch_retry_delay(result)
                if (
                    result.status_code == 503
                    and result.text.strip() == "write unavailable"
                ):
                    delay = 0.1
                if delay is None or delay >= deadline - time.monotonic():
                    return result
                time.sleep(delay)
            return result

        interrupted_node = None
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(delete_parent)
            wait_until(
                lambda: fault.observed() or pending.done(),
                timeout_s=60,
                interval_s=0.05,
            )
            observed = fault.observed()
            if not observed:
                try:
                    result = pending.result(timeout=65)
                except requests.RequestException as exc:
                    pytest.fail(
                        f"transaction request lost before fault: {exc}\n{transaction_diagnostics()}"
                    )
                response = (
                    f"{result.status_code} {result.text}"
                    if result is not None
                    else "no response"
                )
                pytest.fail(
                    f"never reached post-decision resolution: response={response}\n"
                    f"{transaction_diagnostics()}"
                )
            if crash == "reply_loss":
                assert fault.reply_dropped.is_set(), (
                    "no accepted resolution reply dropped"
                )
                fault.heal()
            elif crash == "frontend":
                assert frontend_process is not None
                frontend_process.kill()
                frontend_process.wait(timeout=10)
                fault.heal()
            else:
                # Kill an owner reached by the transaction protocol, then
                # reopen its existing logs. Do not synthesize storage effects.
                index = next(iter(fault.observed()))
                interrupted_node = cluster.data_node_ids[index]
                cluster.data_procs[index].kill()
                cluster.data_procs[index].wait(timeout=10)
                try:
                    fault.heal()
                finally:
                    cluster.restart_crashed_node(metadata=False, index=index)
            try:
                result = pending.result(timeout=65)
                assert result is not None
                assert result.status_code in (200, 201, 202, 503), result.text
                faulted_request_outcome = result.status_code
            except requests.RequestException as exc:
                # A crash can lose the response after a durable commit.
                # The surviving voters must finish the transaction.
                faulted_request_outcome = type(exc).__name__

        parent_keys = ["0:parent"]
        # Keep one observation per failed pass. These synthetic keys distinguish
        # parent and child routes without retaining row data or error payloads.
        blockers = Counter()

        def visibility_diagnostics():
            return (
                f"interrupted data node={interrupted_node} "
                f"faulted request={faulted_request_outcome} "
                f"first blocking read per pass (node, key, outcome)={blockers.most_common(12)}\n"
                f"{transaction_diagnostics()}"
            )

        def all_absent():
            for node, base in zip(
                cluster.data_node_ids, cluster.data_api_urls, strict=True
            ):
                for table, keys in ((parent, parent_keys), (child, children)):
                    for key in keys:
                        try:
                            response = session.get(
                                f"{base}/tables/{table}/documents/{key}", timeout=5
                            )
                        except requests.RequestException as exc:
                            # Read-only observation can race process restart
                            # and ReadIndex recovery; the write is never retried.
                            blockers[(node, key, type(exc).__name__)] += 1
                            return False
                        assert response.status_code in (200, 404, 503, 504), (
                            f"{response.status_code} {response.text}"
                        )
                        if response.status_code != 404:
                            blockers[(node, key, response.status_code)] += 1
                            return False
            return True

        assert wait_until(all_absent, timeout_s=90), visibility_diagnostics()
        # Reusing the exact logical tuple detects leaked claim/reference
        # ownership. Bad row counts alone would miss those invisible records.
        backups._seed_cluster_docs_when_writable(
            cluster, session, parent, {"z:replacement": {"id": 17}}
        )
        backups._seed_cluster_docs_when_writable(cluster, session, child, children)
        backups._assert_constraint_rejected(
            cluster,
            session,
            parent,
            {"8:duplicate": {"id": 17}},
            "UniqueConstraintViolation",
        )
        backups._assert_constraint_rejected(
            cluster,
            session,
            child,
            {"8:orphan": {"id": 999}},
            "ForeignKeyParentMissing",
        )
        backups._batch_cluster_docs_when_writable(
            cluster, session, parent, deletes=("z:replacement",)
        )
        parent_keys.append("z:replacement")
        blockers.clear()
        assert wait_until(all_absent, timeout_s=60), visibility_diagnostics()
        for owner, peer in holders:
            with pytest.raises(psycopg.Error) as refused:
                peer.execute("BEGIN")
            assert refused.value.sqlstate == "53300"
            owner.execute("ROLLBACK")
            assert peer.execute("SELECT 1").fetchone() == (1,)


def _generated_column(op, value):
    return [
        {
            "column": "g",
            "expression": {
                "op": op,
                "args": [
                    {"op": "column", "column": "x"},
                    {"op": "literal", "type": "integer", "value": value},
                ],
            },
        }
    ]


def _rewrite_source_schema():
    source = _schema()
    shape = source["document_schemas"]["row"]["schema"]
    shape["properties"].update({"x": {"type": "integer"}, "g": {"type": "integer"}})
    shape["required"].extend(["x", "g"])

    source["generated_columns"] = _generated_column("add", 1)
    return source


@backups.both_replication_backends
@pytest.mark.parametrize(
    "owner_link_fault,crash",
    [
        ("publication", "coordinator"),
        ("publication", "reply_loss"),
        ("publication", "follower_delivery"),
    ],
    indirect=["owner_link_fault"],
)
def test_schema_rewrite_recovers_dependency_cohort(
    integrity_cluster, owner_link_fault, crash
):
    """Recover an admitted online rewrite, not a synthetic staging-only restore."""
    cluster, fault = integrity_cluster, owner_link_fault
    timings = PhaseTimings(f"schema_rewrite:{cluster.backend}:{crash}")
    fault.heal()

    def coordinator_index():
        if cluster.backend == "quepaxa":
            return cluster.quepaxa_metadata_work_owner_once()
        leader_id = cluster.metadata_leader_id_once(request_timeout_s=1)
        return None if leader_id is None else leader_id - 1

    parent, child = (f"rewrite_{kind}_{time.time_ns()}" for kind in ("p", "c"))
    source = _rewrite_source_schema()
    with requests.Session() as session:
        session.headers.update({"Connection": "close"})
        for table, schema in ((parent, source), (child, _schema(parent))):
            backups._create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": 3, "schema": schema}
            )
            timings.mark(f"{'parent' if table == parent else 'child'}.create")
            assert wait_until(
                lambda table=table: cluster.fully_replicated_topology(table),
                timeout_s=90,
            ), cluster.debug_logs()

            timings.mark(
                f"{'parent' if table == parent else 'child'}.replicated_topology"
            )

            assert wait_until(
                lambda table=table: _constraints_enforced(cluster, session, table),
                timeout_s=90,
            ), cluster.debug_logs()
            timings.mark(
                f"{'parent' if table == parent else 'child'}.constraints_enforced"
            )
        rows = {
            f"{prefix}:parent": {"id": i, "x": i + 10}
            for i, prefix in enumerate(("0", "8", "z"), 1)
        }
        children = {
            key.replace("parent", "child"): {"id": value["id"]}
            for key, value in rows.items()
        }
        backups._seed_cluster_docs_when_writable(cluster, session, parent, rows)
        timings.mark("parent.seed")
        backups._seed_cluster_docs_when_writable(cluster, session, child, children)
        timings.mark("child.seed")
        with fault.lock:
            fault.healed = False
            fault.hits.clear()

        def admit_rewrite():
            coordinator = coordinator_index()
            if coordinator is None:
                return None
            try:
                response = session.patch(
                    f"{cluster.metadata_public_urls[coordinator]}/tables/{parent}/schema",
                    params={"rewrite": "true"},
                    json={"generated_columns": _generated_column("multiply", 3)},
                    headers={"Idempotency-Key": f"rewrite-{parent}"},
                    timeout=30,
                )
            except (requests.Timeout, requests.ConnectionError):
                return None
            if response.status_code in (503, 504):
                return None
            assert response.status_code == 202, (
                f"{response.status_code} {response.text}\n"
                f"owner_failures={fault.failed_responses()}\n{cluster.debug_logs()}"
            )
            return response

        admitted = wait_until(admit_rewrite, timeout_s=45)
        assert admitted is not None, cluster.debug_logs()
        timings.mark("rewrite.admission")
        job_id = admitted.json()["job_id"]
        assert wait_until(fault.observed, timeout_s=90), cluster.debug_logs()
        timings.mark("rewrite.wait_publication_blocked")
        # Writes acknowledged while the immutable cut is held must survive the
        # generation switch, and must be recomputed with the target expression.
        rows["0:parent"]["x"] = 41
        backups._seed_cluster_docs_when_writable(
            cluster, session, parent, {"0:parent": rows["0:parent"]}
        )
        timings.mark("rewrite.retained_tail_write")
        for key, row in rows.items():
            response = session.get(
                f"{cluster.data_api_urls[0]}/tables/{parent}/documents/{key}", timeout=5
            )
            assert response.status_code == 200, response.text
            assert response.json()["g"] == row["x"] + 1, response.text

        timings.mark("rewrite.verify_old_generation")
        if crash == "reply_loss":
            # Keep the proxy armed across coordinator retries. The job's
            # publication deadline also bounds the wait for an accepted reply.
            fault.heal_with_lost_reply()
        elif crash == "follower_delivery":
            fault.interrupt_restore_follower = True
            fault.heal()
        else:
            coordinator = wait_until(
                coordinator_index,
                timeout_s=30,
                ready_when=lambda index: index is not None,
            )
            assert coordinator is not None, cluster.debug_logs()
            cluster.metadata_procs[coordinator].kill()
            cluster.metadata_procs[coordinator].wait(timeout=10)
            try:
                # Wait until the successor can read the already admitted job
                # while source publication is still blocked by the proxy.
                def recovered_job():
                    successor = coordinator_index()
                    if successor is None or successor == coordinator:
                        return None
                    response = session.get(
                        f"{cluster.metadata_public_urls[successor]}/restore/jobs/{job_id}",
                        timeout=10,
                    )
                    if response.status_code == 503:
                        return None
                    assert response.status_code == 200, response.text
                    return response

                recovered = wait_until(recovered_job, timeout_s=45)
                assert recovered is not None, cluster.debug_logs()
                assert recovered.json()["phase"] not in (
                    "failed",
                    "cancelled",
                    "succeeded",
                )
            finally:
                cluster.restart_crashed_node(metadata=True, index=coordinator)
                fault.heal()

        timings.mark("rewrite.inject_reply_loss_or_restart")
        observations = {}
        last_progress = {}

        def terminal():
            cluster.assert_processes_alive()
            for base in cluster.metadata_public_urls:
                try:
                    response = session.get(f"{base}/restore/jobs/{job_id}", timeout=2)
                except requests.RequestException:
                    continue
                observations[base] = response.text[:4096]
                if response.status_code == 200:
                    job = response.json()
                    result = job.get("result") or {}
                    progress = (
                        job.get("phase"),
                        job.get("attempt_id"),
                        result.get("committed_table_count"),
                    )
                    if last_progress.get(base) != progress:
                        last_progress[base] = progress
                        timings.observe(
                            "rewrite.job_progress",
                            frontend=base,
                            job_phase=progress[0],
                            attempt_id=progress[1],
                            committed_table_count=progress[2],
                        )
                    if job.get("phase") in ("succeeded", "failed", "cancelled"):
                        return job
            return None

        completed = wait_until(terminal, timeout_s=180)
        with fault.lock:
            progress = list(fault.merge_progress)
        assert completed and completed["phase"] == "succeeded", (
            f"job={completed}, observations={observations}, "
            f"reply_dropped={fault.reply_dropped.is_set()}, progress={progress}, "
            f"owner_failures={fault.failed_responses()}\n{cluster.debug_logs()}"
        )
        if crash == "reply_loss":
            assert fault.reply_dropped.is_set(), (
                f"no accepted publication reply dropped for job={completed}, "
                f"owner_failures={fault.failed_responses()}\n{cluster.debug_logs()}"
            )
        if crash == "follower_delivery":
            assert fault.redelivered_follower.is_set(), (
                f"expected exact follower redelivery, interrupted={fault.interrupted_follower}, "
                f"decisions={fault.restore_decisions}, failures={fault.failed_responses()}"
            )
        assert completed["result"]["committed_table_count"] == 2, completed
        timings.mark("rewrite.wait_cohort_published")

        def published_rows_visible():
            for base in cluster.data_api_urls:
                for key, row in rows.items():
                    try:
                        response = session.get(
                            f"{base}/tables/{parent}/documents/{key}", timeout=5
                        )
                    except (requests.Timeout, requests.ConnectionError):
                        return False
                    if response.status_code in (503, 504):
                        return False
                    assert response.status_code == 200, (
                        f"{base} {key}: {response.status_code} {response.text}"
                    )
                    assert response.json()["g"] == row["x"] * 3, response.text
            return True

        assert wait_until(published_rows_visible, timeout_s=60), (
            f"replacement rows unavailable after job={completed}\n{cluster.debug_logs()}"
        )
        timings.mark("verify.generated_rows_all_frontends")
        backups._assert_constraint_rejected(
            cluster,
            session,
            child,
            {"8:orphan": {"id": 999}},
            "ForeignKeyParentMissing",
        )
        timings.mark("verify.orphan_rejection")
        backups._assert_constraint_rejected(
            cluster,
            session,
            parent,
            {"8:duplicate": {"id": 1, "x": 2}},
            "UniqueConstraintViolation",
        )
        timings.mark("verify.unique_rejection")
        backups._batch_cluster_docs_when_writable(
            cluster, session, parent, deletes=("0:parent",)
        )

        timings.mark("verify.post_cutover_delete")

        def cascade_visible():
            # An unknown parent-delete outcome is observed, never replayed.
            # Its dependent action must also finish on every routed frontend.
            for base in cluster.data_api_urls:
                try:
                    missing = session.get(
                        f"{base}/tables/{child}/documents/0:child", timeout=5
                    )
                except requests.RequestException:
                    return False
                assert missing.status_code in (200, 404, 503, 504), missing.text
                if missing.status_code != 404:
                    return False
            return True

        assert wait_until(cascade_visible, timeout_s=60), cluster.debug_logs()
        timings.mark("verify.cascade_all_frontends")


@backups._replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
@pytest.mark.parametrize(
    "owner_link_fault", ["truncate_parent_activation"], indirect=True
)
def test_truncate_child_retires_external_parent_references(
    owner_link_fault,
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    base = cluster.data_api_urls[0]
    parent, child = "truncate_parent", "truncate_child"
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)

        def sql(statement, *, allowed=None):
            return execute_distributed_sql(
                cluster,
                session,
                base,
                statement,
                restart_read_snapshot=statement.startswith("SELECT "),
                allowed_error_code=allowed,
                timeout_s=60,
            )

        sql(f"CREATE TABLE {parent} (id bigint PRIMARY KEY)")
        assert backups._wait_for_constraints_enforced(session, base, parent), (
            cluster.debug_logs()
        )
        sql(
            f"CREATE TABLE {child} (id bigint PRIMARY KEY, "
            f"parent_id bigint REFERENCES {parent} (id))"
        )
        assert backups._wait_for_constraints_enforced(session, base, child), (
            cluster.debug_logs()
        )
        sql(f"INSERT INTO {parent} VALUES (7)")
        sql(f"INSERT INTO {child} VALUES (1, 7)")
        delete = f"DELETE FROM {parent} WHERE id = 7"
        assert sql(delete, allowed="23503")["code"] == "23503"
        # Lose the activation receipt after the parent applies the tombstones.
        # The coordinator must recover that outcome before releasing the fence.
        owner_link_fault.heal_with_lost_reply()
        statement = f"TRUNCATE TABLE {child}"
        wait_for_ddl_restore(cluster, session, statement, sql(statement)["ddl_receipt"])
        assert owner_link_fault.reply_dropped.is_set(), cluster.debug_logs()
        assert sql(f"SELECT id FROM {child}")["rows"] == []
        assert sql(f"SELECT id FROM {parent}")["rows"] == [["7"]]
        sql(delete)
        sql(f"INSERT INTO {parent} VALUES (7)")
        sql(f"INSERT INTO {child} VALUES (2, 7)")
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        base = cluster.data_api_urls[1]
        assert sql(f"SELECT id FROM {child}")["rows"] == [["2"]]
        # The child and parent can recover their routes independently.
        # Check both before the single-shot delete. An ambiguous mutation
        # result cannot be retried as evidence of referential integrity.
        assert sql(f"SELECT id FROM {parent}")["rows"] == [["7"]]
        assert sql(delete, allowed="23503")["code"] == "23503"


def _replace_and_reopen_relation(cluster, stack, groups):
    drain = backups._VoterDrain(cluster, groups)
    base, _, _ = drain.replace_voter(stack, 0, max(cluster.data_node_ids))
    # Reopen the catalog that authorized the replacement, then force
    # the new voter to participate in every data quorum.
    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False, voters=(1,))
    return base, drain


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        backups._quepaxa_backend(
            auth_enabled=True,
            shared_bootstrap_admin=True,
            repair_placements=True,
            protect_quepaxa_replica=True,
        )
    ],
    indirect=True,
)
@pytest.mark.usefixtures("policy_credentials")
@pytest.mark.parametrize("operation", ["truncate", "ctas", "refresh"])
def test_quepaxa_drain_relocates_published_relation(
    three_by_three_backup_cluster, operation
):
    cluster = three_by_three_backup_cluster
    source = "drained_source"
    table = source
    view_id = None
    base = cluster.data_api_urls[0]
    with requests.Session() as session, ExitStack() as stack:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)

        def sql(statement):
            return execute_distributed_sql(
                cluster,
                session,
                base,
                statement,
                restart_read_snapshot=statement.startswith("SELECT "),
                timeout_s=60,
            )

        def publish(statement):
            receipt = sql(statement)["ddl_receipt"]
            wait_for_ddl_restore(cluster, session, statement, receipt)
            return int(receipt["table_id"])

        def observations():
            return [
                {
                    "table_id": cluster.table_ids.get(table),
                    "statuses": snapshot.get("merged_group_statuses"),
                    "placements": [
                        (
                            intent["record"]["group_id"],
                            intent["record"]["local_node_id"],
                            intent["serving_state"],
                        )
                        for intent in snapshot["placement_intents"]
                    ],
                }
                for snapshot in cluster.last_metadata_snapshots
                if snapshot
            ]

        def topology(previous_id=None):
            if view_id is not None:
                # A view keeps its public ID when REFRESH replaces its backing table.
                snapshot = cluster.metadata_snapshots()[0]
                if snapshot is None:
                    return None
                owners = [
                    int(record["table_id"])
                    for record in snapshot["tables"]
                    if int(record.get("sql_materialized_view_id") or 0) == view_id
                ]
                if len(owners) != 1:
                    return None
                cluster.table_ids[table] = owners[0]
            elif not cluster.refresh_table_identity(table, session):
                return None
            if cluster.table_ids[table] == previous_id:
                return None
            return cluster.fully_replicated_topology(table, shard_count=1)

        sql(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY)")
        assert backups._wait_for_constraints_enforced(session, base, table), (
            cluster.debug_logs()
        )
        sql(f"INSERT INTO {table} VALUES (1)")
        before = wait_until(topology, timeout_s=30)
        assert before, (
            observations(),
            cluster.debug_logs(),
        )
        if operation == "truncate":
            statement = f"TRUNCATE TABLE {table}"
            expected = [["2"]]
        elif operation == "ctas":
            table = "drained_copy"
            statement = f"CREATE TABLE {table} AS SELECT id FROM {source}"
            expected = [["1"], ["2"]]
        else:
            table = "drained_view"
            create = f"CREATE MATERIALIZED VIEW {table} AS SELECT id FROM {source}"
            view_id = publish(create)
            before = wait_until(topology, timeout_s=30)
            assert before, (observations(), cluster.debug_logs())
            sql(f"INSERT INTO {source} VALUES (2)")
            statement = f"REFRESH MATERIALIZED VIEW {table}"
            expected = [["1"], ["2"]]
        published_id = publish(statement)
        if operation == "refresh":
            assert published_id == view_id
        else:
            sql(f"INSERT INTO {table} VALUES (2)")
        after = wait_until(lambda: topology(before[0]), timeout_s=30)
        assert after and after[1].isdisjoint(before[1]), (
            before,
            after,
            observations(),
            cluster.debug_logs(),
        )
        base, drain = _replace_and_reopen_relation(cluster, stack, after[1])
        select = f"SELECT id FROM {table} ORDER BY id"
        assert sql(select)["rows"] == expected, drain.diagnostics()
        if operation == "refresh":
            # Updating the source cannot change the recovered view until REFRESH.
            sql(f"INSERT INTO {source} VALUES (3)")
            assert sql(f"SELECT id FROM {source} ORDER BY id")["rows"] == expected + [
                ["3"]
            ]
            assert sql(select)["rows"] == expected, drain.diagnostics()
        else:
            sql(f"INSERT INTO {table} VALUES (3)")
            assert sql(select)["rows"] == expected + [["3"]], drain.diagnostics()


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        backups._quepaxa_backend(
            repair_placements=True,
            protect_quepaxa_replica=True,
        )
    ],
    indirect=True,
)
def test_quepaxa_drain_relocates_rewritten_relation(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    table = "drained_rewrite"
    with requests.Session() as session, ExitStack() as stack:
        backups._create_cluster_table_when_admitted(
            cluster,
            session,
            table,
            {"num_shards": 1, "schema": _rewrite_source_schema()},
        )
        before = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=30,
        )
        assert before, cluster.debug_logs()
        assert backups._wait_for_constraints_enforced(
            session, cluster.data_api_urls[0], table
        ), cluster.debug_logs()
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {"original": {"id": 1, "x": 7}}
        )
        key = f"rewrite-{table}"
        owner = cluster.wait_for_metadata_work_owner(timeout_s=30)
        response = session.patch(
            f"{cluster.metadata_public_urls[owner]}/tables/{table}/schema",
            params={"rewrite": "true"},
            json={"generated_columns": _generated_column("multiply", 3)},
            headers={"Idempotency-Key": key},
            timeout=30,
        )
        assert response.status_code == 202, (response.text, cluster.debug_logs())
        wait_for_ddl_restore(
            cluster,
            session,
            key,
            {"restore_job_id": response.json()["job_id"], "idempotency_key": key},
        )

        def published():
            if (
                not cluster.refresh_table_identity(table, session)
                or cluster.table_ids[table] == before[0]
            ):
                return None
            return cluster.fully_replicated_topology(table, shard_count=1)

        after = wait_until(published, timeout_s=30)
        assert after and after[1].isdisjoint(before[1]), (
            before,
            after,
            cluster.debug_logs(),
        )
        base, drain = _replace_and_reopen_relation(cluster, stack, after[1])
        backups._batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={"later": {"id": 2, "x": 8}},
            api_url=base,
            offline_metadata=0,
            offline_data=(0, 2),
        )
        for doc, expected in (("original", 21), ("later", 24)):
            result = session.get(f"{base}/tables/{table}/documents/{doc}", timeout=10)
            assert result.ok and result.json()["g"] == expected, (
                result.text,
                drain.diagnostics(),
            )
