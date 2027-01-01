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

"""Stateful public API transaction tests."""

from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from urllib.parse import quote

import pytest
import requests
from helpers import read_committed_document, wait_until
from replication_coverage import assert_stateless_commit_outcome
from test_backup_restore import (
    _create_cluster_table_when_admitted,
    _quepaxa_backend,
    both_replication_backends,
)
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture
from test_online_merge_recovery import owner_link_fault as _owner_link_fault_fixture

# Transaction commits can return while durable propagation and recovery continue.
# Keep each test on a fresh runtime so that deferred work cannot cross a fixture
# cleanup boundary and stall the next table lifecycle operation.
pytestmark = pytest.mark.fresh_antfly_process


three_by_three_backup_cluster = _cluster_fixture
owner_link_fault = _owner_link_fault_fixture


NUM_SHARDS = 4


def _transform(
    key: str, *operations: dict[str, object], upsert: bool = False
) -> dict[str, object]:
    payload: dict[str, object] = {
        "key": key,
        "operations": list(operations),
    }
    if upsert:
        payload["upsert"] = True
    return payload


def _op(op: str, path: str, value: object | None = None) -> dict[str, object]:
    payload: dict[str, object] = {"op": op, "path": path}
    if value is not None:
        payload["value"] = value
    return payload


class StatelessTransaction:
    def __init__(self, stateful_api):
        self.stateful_api = stateful_api
        self.read_set: list[dict[str, object]] = []

    def read(self, table_name: str, key: str) -> dict:
        read_result = wait_until(
            lambda: _lookup_with_version(self.stateful_api, table_name, key),
            timeout_s=10.0,
            interval_s=0.1,
        )
        assert read_result is not None, (
            f"lookup did not converge for {table_name}/{key}"
        )
        doc, version = read_result
        assert version is not None, "lookup must return X-Antfly-Version for OCC"
        self.read_set.append(
            {
                "table": table_name,
                "key": key,
                "version": version,
            }
        )
        return doc

    def commit(
        self, tables: dict[str, dict], *, sync_level: str | None = None
    ) -> tuple[int, dict]:
        return self.stateful_api.commit_transaction(
            read_set=self.read_set,
            tables=tables,
            sync_level=sync_level,
        )


def assert_committed_response(status: int, result: dict) -> None:
    """Accept both fully propagated and durably committed 2PC outcomes."""
    assert status in (200, 202)
    if status == 200:
        assert result["status"] == "committed"
    else:
        assert result["status"] in {
            "committed_visibility_pending",
            "committed_recovery_pending",
            "committed_repair_required",
        }


def test_multi_batch_commit(stateful_api):
    table_a, table_b = _create_tables(stateful_api, "multi_batch_commit")

    _assert_multi_batch_commit(stateful_api, table_a, table_b)


def _assert_multi_batch_commit(api, table_a, table_b):
    result = api.multi_batch(
        {
            table_a: {
                "inserts": {
                    "user:1": {"name": "Alice", "email": "alice@example.com"},
                    "user:2": {"name": "Bob", "email": "bob@example.com"},
                },
                "sync_level": "write",
            },
            table_b: {
                "inserts": {
                    "order:1": {"user": "user:1", "item": "widget", "qty": 5},
                    "order:2": {"user": "user:2", "item": "gadget", "qty": 3},
                },
                "sync_level": "write",
            },
        }
    )

    assert result["tables"][table_a]["inserted"] == 2
    assert result["tables"][table_b]["inserted"] == 2

    assert api.lookup_key(table_a, "user:1")["name"] == "Alice"
    assert api.lookup_key(table_a, "user:2")["name"] == "Bob"
    assert api.lookup_key(table_b, "order:1")["item"] == "widget"
    assert api.lookup_key(table_b, "order:2")["item"] == "gadget"


@both_replication_backends
def test_replicated_multi_batch_and_query_survive_cold_majorities(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    users, orders = _create_replicated_occ_tables(cluster, api.s)
    _assert_multi_batch_commit(api, users, orders)
    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)
    gateway = cluster.data_api_urls[1]
    # Reverse the order of the participants and verify that each projection
    # still belongs to the correct table after rebuilding both routing caches.
    queries = [
        {"table": orders, "fields": ["item"], "limit": 5},
        {"table": users, "fields": ["name"], "limit": 5},
    ]

    def read_both():
        response = api.s.post(
            gateway + "/query",
            data="".join(json.dumps(query) + "\n" for query in queries),
            headers={"Content-Type": "application/x-ndjson"},
            timeout=30,
        )
        if response.status_code == 503 and response.json().get("retryable") is True:
            return None
        assert response.status_code == 200, (response.text, cluster.debug_logs())
        return response

    response = wait_until(read_both, timeout_s=60, interval_s=0.25)
    assert response is not None, cluster.debug_logs()
    order_rows, user_rows = response.json()["responses"]
    for rows, table, field, expected in (
        (order_rows, orders, "item", {"order:1": "widget", "order:2": "gadget"}),
        (user_rows, users, "name", {"user:1": "Alice", "user:2": "Bob"}),
    ):
        assert rows["table"] == table, rows
        hits = rows["hits"]["hits"]
        assert len(hits) == len(expected), hits
        assert {hit["_id"]: hit["_source"][field] for hit in hits} == expected


def test_multi_shard_batch_commit(stateful_api):
    table_name = _create_table(stateful_api, "multi_shard_batch")

    initial_docs = {
        "0_account_a": {"name": "Alice", "balance": 1000},
        "4_account_b": {"name": "Bob", "balance": 500},
        "8_account_c": {"name": "Charlie", "balance": 750},
        "c_account_d": {"name": "Diana", "balance": 250},
    }
    seeded = stateful_api.batch_write(
        table_name, inserts=initial_docs, sync_level="write"
    )
    assert seeded["inserted"] == 4

    visible_initial = wait_until(
        lambda: _lookup_many(stateful_api, table_name, list(initial_docs.keys())),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert visible_initial == initial_docs, _visibility_diagnostic(
        stateful_api, table_name, initial_docs, visible_initial
    )

    updated_docs = {
        "0_account_a": {"name": "Alice", "balance": 1100},
        "4_account_b": {"name": "Bob", "balance": 600},
        "8_account_c": {"name": "Charlie", "balance": 650},
        "c_account_d": {"name": "Diana", "balance": 150},
    }
    result = stateful_api.batch_write(
        table_name, inserts=updated_docs, sync_level="write"
    )
    assert result["inserted"] == 4

    visible_updated = wait_until(
        lambda: _lookup_many(stateful_api, table_name, list(updated_docs.keys())),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert visible_updated == updated_docs, _visibility_diagnostic(
        stateful_api, table_name, updated_docs, visible_updated
    )


def test_multi_key_batch_update_preserves_balance_sum(stateful_api):
    table_name = _create_table(stateful_api, "atomic_transfer")

    initial_docs = {
        "0_alice": {"name": "Alice", "balance": 1000},
        "8_bob": {"name": "Bob", "balance": 0},
    }
    seeded = stateful_api.batch_write(
        table_name, inserts=initial_docs, sync_level="write"
    )
    assert seeded["inserted"] == 2

    alice = stateful_api.lookup_key(table_name, "0_alice")
    bob = stateful_api.lookup_key(table_name, "8_bob")
    initial_sum = alice["balance"] + bob["balance"]
    assert initial_sum == 1000

    transferred_docs = {
        "0_alice": {"name": "Alice", "balance": 500},
        "8_bob": {"name": "Bob", "balance": 500},
    }
    result = stateful_api.batch_write(
        table_name, inserts=transferred_docs, sync_level="write"
    )
    assert result["inserted"] == 2

    updated_docs = wait_until(
        lambda: _lookup_many(stateful_api, table_name, ["0_alice", "8_bob"]),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert updated_docs is not None
    updated_alice = updated_docs["0_alice"]
    updated_bob = updated_docs["8_bob"]
    assert updated_alice == transferred_docs["0_alice"]
    assert updated_bob == transferred_docs["8_bob"]

    final_sum = updated_alice["balance"] + updated_bob["balance"]
    assert final_sum == initial_sum


def test_multi_shard_transaction_recovery_health(stateful_api):
    table_name = _create_table(stateful_api, "multi_shard_recovery")

    docs = {
        "0_recovery_a": {"name": "Alpha", "value": 100},
        "8_recovery_b": {"name": "Beta", "value": 200},
    }
    first_result = stateful_api.batch_write(
        table_name, inserts=docs, sync_level="write"
    )
    assert first_result["inserted"] == 2

    visible_first = wait_until(
        lambda: _lookup_many(stateful_api, table_name, list(docs.keys())),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert visible_first == docs

    time.sleep(2.0)

    visible_after_pause = wait_until(
        lambda: _lookup_many(stateful_api, table_name, list(docs.keys())),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert visible_after_pause == docs

    more_docs = {
        "4_recovery_c": {"name": "Gamma", "value": 300},
        "c_recovery_d": {"name": "Delta", "value": 400},
    }
    second_result = stateful_api.batch_write(
        table_name, inserts=more_docs, sync_level="write"
    )
    assert second_result["inserted"] == 2

    all_docs = {}
    all_docs.update(docs)
    all_docs.update(more_docs)
    visible_all = wait_until(
        lambda: _lookup_many(stateful_api, table_name, list(all_docs.keys())),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert visible_all == all_docs


def test_multi_shard_batch_timeout_converges_to_one_terminal_state(stateful_api):
    table_name = _create_table(stateful_api, "multi_shard_timeout")

    initial_docs = {
        "0_account_a": {"name": "Alice", "balance": 1000},
        "4_account_b": {"name": "Bob", "balance": 500},
        "8_account_c": {"name": "Charlie", "balance": 750},
        "c_account_d": {"name": "Diana", "balance": 250},
    }
    seeded = stateful_api.batch_write(
        table_name, inserts=initial_docs, sync_level="write"
    )
    assert seeded["inserted"] == 4

    updated_docs = {
        "0_account_a": {"name": "Alice_UPDATED", "balance": 9999},
        "4_account_b": {"name": "Bob_UPDATED", "balance": 9999},
        "8_account_c": {"name": "Charlie_UPDATED", "balance": 9999},
        "c_account_d": {"name": "Diana_UPDATED", "balance": 9999},
    }

    timed_out = False
    try:
        stateful_api.batch_write_with_timeout(
            table_name,
            inserts=updated_docs,
            sync_level="write",
            timeout_s=0.001,
        )
    except requests.Timeout:
        timed_out = True

    current_docs = wait_until(
        lambda: _lookup_many(stateful_api, table_name, list(initial_docs.keys())),
        timeout_s=10.0,
        interval_s=0.1,
    )
    assert current_docs is not None
    all_original = current_docs == initial_docs
    all_updated = current_docs == updated_docs

    if timed_out:
        if not (all_original or all_updated):
            converged = wait_until(
                lambda: _lookup_converged_many(
                    stateful_api, table_name, initial_docs, updated_docs
                ),
                timeout_s=10.0,
                interval_s=0.1,
            )
            assert converged is not None, (
                "timed-out multi-shard batch did not converge to one terminal state"
            )
    else:
        assert all_updated


def test_multi_batch_mixed_ops(stateful_api):
    table_a, table_b = _create_tables(stateful_api, "multi_batch_mixed")

    seeded = stateful_api.batch_write(
        table_b,
        inserts={"order:old": {"user": "user:0", "item": "legacy", "qty": 1}},
        sync_level="write",
    )
    assert seeded["inserted"] == 1

    result = stateful_api.multi_batch(
        {
            table_a: {
                "inserts": {
                    "user:3": {"name": "Charlie"},
                },
                "sync_level": "write",
            },
            table_b: {
                "deletes": ["order:old"],
                "sync_level": "write",
            },
        }
    )

    assert result["tables"][table_a]["inserted"] == 1
    assert result["tables"][table_b]["deleted"] == 1

    assert stateful_api.lookup_key(table_a, "user:3")["name"] == "Charlie"
    with pytest.raises(requests.HTTPError):
        stateful_api.lookup_key(table_b, "order:old")


def test_multi_batch_abort_on_invalid_table(stateful_api):
    table_a, _ = _create_tables(stateful_api, "multi_batch_abort")

    with pytest.raises(requests.HTTPError):
        stateful_api.multi_batch(
            {
                table_a: {
                    "inserts": {
                        "user:phantom": {"name": "Phantom"},
                    },
                    "sync_level": "write",
                },
                "nonexistent_table": {
                    "inserts": {
                        "key:1": {"data": "should fail"},
                    },
                    "sync_level": "write",
                },
            }
        )

    with pytest.raises(requests.HTTPError):
        stateful_api.lookup_key(table_a, "user:phantom")


def test_multi_batch_transforms(stateful_api):
    table_a, table_b = _create_tables(stateful_api, "multi_batch_transforms")

    stateful_api.batch_write(
        table_a,
        inserts={"user:1": {"name": "Alice", "visits": 1}},
        sync_level="write",
    )
    stateful_api.batch_write(
        table_b,
        inserts={"order:1": {"item": "widget", "version": 1}},
        sync_level="write",
    )

    result = stateful_api.multi_batch(
        {
            table_a: {
                "transforms": [
                    _transform(
                        "user:1",
                        _op("$inc", "visits", 2),
                        _op("$set", "status", "active"),
                    )
                ],
                "sync_level": "write",
            },
            table_b: {
                "transforms": [
                    _transform(
                        "order:1",
                        _op("$max", "version", 3),
                        _op("$set", "status", "rebuilt"),
                    )
                ],
                "sync_level": "write",
            },
        }
    )

    assert result["tables"][table_a]["transformed"] == 1
    assert result["tables"][table_b]["transformed"] == 1
    assert stateful_api.lookup_key(table_a, "user:1")["visits"] == 3
    assert stateful_api.lookup_key(table_a, "user:1")["status"] == "active"
    assert stateful_api.lookup_key(table_b, "order:1")["version"] == 3
    assert stateful_api.lookup_key(table_b, "order:1")["status"] == "rebuilt"


def test_occ_basic_read_modify_write(stateful_api):
    table_name = _create_table(stateful_api, "occ_basic")

    seeded = stateful_api.batch_write(
        table_name,
        inserts={"account:alice": {"name": "Alice", "balance": 1000}},
        sync_level="write",
    )
    assert seeded["inserted"] == 1

    tx = StatelessTransaction(stateful_api)
    doc = tx.read(table_name, "account:alice")
    assert doc["name"] == "Alice"

    status, result = tx.commit(
        {
            table_name: {
                "inserts": {
                    "account:alice": {"name": "Alice", "balance": doc["balance"] + 500},
                },
                "sync_level": "write",
            }
        }
    )
    assert_committed_response(status, result)

    updated = stateful_api.lookup_key(table_name, "account:alice")
    assert updated["balance"] == 1500


def test_occ_conflict_detection(stateful_api):
    table_name = _create_table(stateful_api, "occ_conflict")

    seeded = stateful_api.batch_write(
        table_name,
        inserts={"account:shared": {"name": "Shared", "balance": 1000}},
        sync_level="write",
    )
    assert seeded["inserted"] == 1

    tx1 = StatelessTransaction(stateful_api)
    tx2 = StatelessTransaction(stateful_api)

    doc1 = tx1.read(table_name, "account:shared")
    doc2 = tx2.read(table_name, "account:shared")
    assert doc1["balance"] == 1000
    assert doc2["balance"] == 1000

    commit_status, commit_result = tx1.commit(
        {
            table_name: {
                "inserts": {
                    "account:shared": {
                        "name": "Shared",
                        "balance": doc1["balance"] + 100,
                    },
                },
                "sync_level": "write",
            }
        }
    )
    assert_committed_response(commit_status, commit_result)

    abort_status, abort_result = tx2.commit(
        {
            table_name: {
                "inserts": {
                    "account:shared": {
                        "name": "Shared",
                        "balance": doc2["balance"] + 200,
                    },
                },
                "sync_level": "write",
            }
        }
    )
    assert abort_status == 409
    assert abort_result["status"] == "aborted"
    assert abort_result["conflict"]["table"] == table_name
    assert abort_result["conflict"]["key"] == "account:shared"

    final_doc = stateful_api.lookup_key(table_name, "account:shared")
    assert final_doc["balance"] == 1100


def test_occ_cross_table_read_modify_write(stateful_api):
    table_a, table_b = _create_tables(stateful_api, "occ_cross_table")
    _assert_occ_cross_table_commit(stateful_api, table_a, table_b)


def _create_replicated_occ_tables(cluster, session):
    suffix = time.time_ns()
    tables = (f"replicated_occ_{suffix}_users", f"replicated_occ_{suffix}_orders")
    shard_groups = set()
    for table in tables:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        topology = wait_until(
            lambda table=table: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
            interval_s=0.5,
        )
        assert topology is not None, cluster.debug_logs()
        shard_groups.update(topology[1])
    assert len(shard_groups) == 2, f"Expected separate groups for {tables}"
    return tables


@both_replication_backends
@pytest.mark.parametrize(
    "sync_level, frontend_only",
    [(None, False), ("write", False), ("write", True)],
    ids=["default", "write", "write-remote"],
)
def test_replicated_occ_cross_table_commit(
    three_by_three_backup_cluster, replicated_api, sync_level, frontend_only
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    tables = _create_replicated_occ_tables(cluster, api.s)
    frontend = (
        cluster.additional_data_frontend()
        if frontend_only
        else nullcontext((api.url, None, None))
    )
    with frontend as (url, path, _):
        txn_api = type(api)(api.s, url, None) if frontend_only else api
        try:
            _assert_occ_cross_table_commit(
                txn_api, *tables, sync_level=sync_level, seed_api=api
            )
        except (AssertionError, requests.RequestException) as exc:
            frontend_log = path.read_text()[-20_000:] if path else ""
            raise AssertionError(
                f"{exc}\n{frontend_log}\n{cluster.debug_logs()}"
            ) from exc


@pytest.mark.parametrize("owner_link_fault", ["history-owner-reply"], indirect=True)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [_quepaxa_backend()], indirect=True
)
def test_quepaxa_remote_occ_retries_unavailable_owner_probe(
    owner_link_fault, three_by_three_backup_cluster, replicated_api, monkeypatch
):
    cluster = three_by_three_backup_cluster
    owner_link_fault.heal()
    api = replicated_api
    tables = _create_replicated_occ_tables(cluster, api.s)

    # Each table has its own owner qualification. Their responses can
    # interleave when both transaction participants are remote.
    probes = {}
    observe = owner_link_fault.observe_response

    def lose_first_owner_reply(index, body, response):
        path = body.get("_fault_path", "")
        observe(index, body, response)
        if not path.endswith("/history/owner-v1"):
            return
        with owner_link_fault.lock:
            attempts = probes.setdefault(path, [])
            attempts.append(index)
            if len(attempts) == 1:
                raise requests.ConnectionError(
                    "drop the first owner qualification reply"
                )

    monkeypatch.setattr(owner_link_fault, "observe_response", lose_first_owner_reply)
    with cluster.additional_data_frontend() as (url, _, _):
        frontend = type(api)(api.s, url, None)
        _assert_occ_cross_table_commit(
            frontend, *tables, sync_level="write", seed_api=api
        )

    assert len(probes) == len(tables), probes
    for attempts in probes.values():
        assert len(attempts) >= 2 and attempts[0] != attempts[1], probes


@both_replication_backends
def test_replicated_stale_occ_aborts_after_cold_recovery(
    three_by_three_backup_cluster, replicated_api
):
    _assert_stale_occ_abort(three_by_three_backup_cluster, replicated_api)


@both_replication_backends
@pytest.mark.parametrize(
    "owner_link_fault", ["lost-abort-status", "lost-abort-all-status"], indirect=True
)
def test_replicated_stale_occ_recovers_lost_abort_and_status(
    owner_link_fault, three_by_three_backup_cluster, replicated_api, monkeypatch
):
    """Lose the applied abort and either one or all proofs of that decision."""
    cluster = three_by_three_backup_cluster
    fault = owner_link_fault
    withhold_decision = fault.window == "lost-abort-all-status"
    fault.heal()
    participants = set()
    aborts = []
    proofs = []
    started = threading.Event()
    resume = threading.Event()
    pending = None
    on_request = fault.observe_request
    observe = fault.observe_response

    def pause_after_preflight(body):
        nonlocal pending
        on_request(body)
        identity = fault.transaction_identity(body)
        if not identity or not body["_fault_path"].endswith("/txn-begin"):
            return
        with fault.lock:
            if pending is None:
                pending = identity[0]
            if identity[0] != pending:
                return
        # The stateless gateway has validated the read set. Hold every
        # participant of this transaction before it can acquire an intent.
        # The competing transaction must be free to use the same links.
        started.set()
        if not resume.wait(30):
            raise requests.ConnectionError("timed out waiting for winning write")

    def lose_replies(index, body, response):
        observe(index, body, response)
        identity = fault.transaction_identity(body)
        if not identity or not 200 <= response.status_code < 300:
            return
        path = body["_fault_path"]
        with fault.lock:
            if identity[0] != pending:
                return
            if path.endswith("/txn-begin"):
                participants.add(identity)
            elif path.endswith("/txn-resolve") and body.get("status") == "aborted":
                # The coordinator must confirm its decision before releasing
                # any follower. Only drop the first decision, after apply.
                aborts.append(identity)
                if len(aborts) == 1:
                    raise requests.ConnectionError("lost coordinator abort reply")
            elif path.endswith("/txn-status") and aborts and identity == aborts[0]:
                proofs.append(response.json().get("status"))
                if withhold_decision or len(proofs) == 1:
                    raise requests.ConnectionError("lost authoritative status reply")

    def reject(read_set, tables, conflict, win):
        # A frontend without voters must go through the owner link for both
        # proofs. Send the conflicting public request exactly once.
        with cluster.additional_data_frontend() as (url, _, gateway):
            with (
                monkeypatch.context() as patch,
                requests.Session() as client,
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                patch.setattr(fault, "observe_request", pause_after_preflight)
                patch.setattr(fault, "observe_response", lose_replies)
                future = pool.submit(
                    client.post,
                    f"{url}/transactions/commit",
                    json={
                        "read_set": read_set,
                        "tables": tables,
                        "sync_level": "write",
                    },
                    timeout=40,
                    allow_redirects=False,
                )
                try:
                    assert started.wait(10), "commit never reached the owner"
                    win()
                finally:
                    resume.set()
                reply = future.result(timeout=40)
            assert gateway.poll() is None
        with fault.lock:
            assert len(participants) == 2
            assert len({txn for txn, _ in participants}) == 1
            assert aborts and aborts[0] in participants and aborts.count(aborts[0]) == 1
            assert len(proofs) >= 2 and set(proofs) == {"aborted"}, proofs
        # The proxy saw the abort, but the gateway can claim it only if
        # it received proof. Never retry this stateless POST.
        assert_stateless_commit_outcome(
            reply, conflict=None if withhold_decision else conflict
        )
        if not withhold_decision:
            detail = reply.json()["conflict"]
            assert str(detail["expected_version"]) == str(read_set[0]["version"])
            assert str(detail["participant"]["group_id"]) in {
                group for _, group in participants
            }

    _assert_stale_occ_abort(cluster, replicated_api, reject)


def _assert_stale_occ_abort(cluster, api, reject_before_restart=None):
    users, orders = _create_replicated_occ_tables(cluster, api.s)
    assert (
        api.batch_write(users, inserts={"account": {"balance": 0}}, sync_level="write")[
            "inserted"
        ]
        == 1
    )

    other = type(api)(api.s, cluster.data_api_urls[2], None)
    winner, stale = StatelessTransaction(api), StatelessTransaction(other)
    assert (
        winner.read(users, "account") == stale.read(users, "account") == {"balance": 0}
    )
    assert winner.read_set == stale.read_set

    def transfer(order, balance):
        return {
            users: {"inserts": {"account": {"balance": balance}}},
            orders: {"inserts": {order: {"balance": balance}}},
        }

    def lookup(base, table, key):
        response = api.s.get(
            f"{base}/tables/{table}/documents/{key}",
            params={"consistency": "read_index"},
            timeout=10,
        )
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    def transfer_visible(base, order, balance):
        try:
            return (
                lookup(base, users, "account")
                == lookup(base, orders, order)
                == {"balance": balance}
            )
        except requests.HTTPError as exc:
            if exc.response.status_code == 503:
                return False
            raise

    def win():
        assert_committed_response(
            *winner.commit(transfer("accepted", 1), sync_level="write")
        )
        assert wait_until(
            lambda: transfer_visible(other.url, "accepted", 1), timeout_s=30
        ), cluster.debug_logs()

    rejected = transfer("rejected", 2)
    if reject_before_restart is None:
        win()
    else:
        reject_before_restart(stale.read_set, rejected, (users, "account"), win)

    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)

    for base in cluster.data_api_urls[1:]:
        assert wait_until(
            lambda base=base: transfer_visible(base, "accepted", 1), timeout_s=30
        ), cluster.debug_logs()

    if reject_before_restart is None:
        status, result = stale.commit(rejected, sync_level="write")
        assert (status, result.get("status")) == (409, "aborted"), result
        assert (result["conflict"]["table"], result["conflict"]["key"]) == (
            users,
            "account",
        ), result

    for base in cluster.data_api_urls[1:]:
        assert transfer_visible(base, "accepted", 1)
        assert lookup(base, orders, "rejected") is None

    fresh = StatelessTransaction(other)
    assert fresh.read(users, "account") == {"balance": 1}
    assert_committed_response(
        *fresh.commit(transfer("rejected", 3), sync_level="write")
    )
    assert wait_until(
        lambda: transfer_visible(cluster.data_api_urls[1], "rejected", 3),
        timeout_s=15,
        interval_s=0.2,
    ), cluster.debug_logs()


def _assert_occ_cross_table_commit(
    stateful_api, table_a, table_b, *, sync_level=None, seed_api=None
):
    seeded = (seed_api or stateful_api).batch_write(
        table_a,
        inserts={"user:1": {"name": "Alice", "order_count": 0}},
        sync_level="write",
    )
    assert seeded["inserted"] == 1

    tx = StatelessTransaction(stateful_api)
    user = tx.read(table_a, "user:1")
    assert user["order_count"] == 0

    status, result = tx.commit(
        {
            table_a: {
                "inserts": {
                    "user:1": {"name": "Alice", "order_count": user["order_count"] + 1},
                },
                "sync_level": "write",
            },
            table_b: {
                "inserts": {
                    "order:100": {"user": "user:1", "item": "widget", "qty": 3},
                },
                "sync_level": "write",
            },
        },
        sync_level=sync_level,
    )
    assert_committed_response(status, result)
    assert result["tables"][table_a]["inserted"] == 1
    assert result["tables"][table_b]["inserted"] == 1

    def lookup_committed_rows():
        return (
            stateful_api.lookup_key(table_a, "user:1"),
            stateful_api.lookup_key(table_b, "order:100"),
        )

    assert wait_until(
        lookup_committed_rows,
        timeout_s=15,
        interval_s=0.2,
        retry_not_found=True,
        ready_when=lambda rows: (
            rows is not None
            and rows[0]["order_count"] == 1
            and rows[1]["item"] == "widget"
        ),
    ), f"Committed rows did not become visible after HTTP {status}: {result}"


def test_occ_transform_commit(stateful_api):
    table_name = _create_table(stateful_api, "occ_transform")

    stateful_api.batch_write(
        table_name,
        inserts={"account:alice": {"name": "Alice", "balance": 1000, "version": 1}},
        sync_level="write",
    )

    tx = StatelessTransaction(stateful_api)
    doc = tx.read(table_name, "account:alice")
    assert doc["balance"] == 1000

    status, result = tx.commit(
        {
            table_name: {
                "transforms": [
                    _transform(
                        "account:alice",
                        _op("$inc", "balance", 250),
                        _op("$max", "version", 2),
                    )
                ],
                "sync_level": "write",
            }
        }
    )
    assert_committed_response(status, result)
    assert result["tables"][table_name]["transformed"] == 1

    updated = stateful_api.lookup_key(table_name, "account:alice")
    assert updated["balance"] == doc["balance"] + 250
    assert updated["version"] == 2


def test_occ_lost_update_protection(stateful_api):
    table_name = _create_table(stateful_api, "occ_lost_update")

    stateful_api.batch_write(
        table_name,
        inserts={"counter:bug": {"value": 0}},
        sync_level="write",
    )

    read_barrier = threading.Barrier(3)
    commit_barrier = threading.Barrier(3)
    results: list[str | None] = [None, None]
    read_values: list[int | None] = [None, None]
    errors: list[Exception] = []

    def worker(worker_id: int) -> None:
        try:
            tx = StatelessTransaction(stateful_api)
            doc = tx.read(table_name, "counter:bug")
            read_values[worker_id] = int(doc["value"])
            read_barrier.wait(timeout=5)
            commit_barrier.wait(timeout=5)
            status, result = tx.commit(
                {
                    table_name: {
                        "inserts": {
                            "counter:bug": {"value": int(doc["value"]) + 1},
                        },
                        "sync_level": "write",
                    }
                }
            )
            if status == 200:
                results[worker_id] = result["status"]
            else:
                results[worker_id] = result["status"]
        except Exception as exc:  # noqa: BLE001 - report all worker failures to the test thread
            errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=(worker_id,)) for worker_id in range(2)
    ]
    for thread in threads:
        thread.start()

    read_barrier.wait(timeout=5)
    assert read_values == [0, 0]
    commit_barrier.wait(timeout=5)

    for thread in threads:
        thread.join()

    assert not errors
    assert results.count("committed") == 1
    assert results.count("aborted") == 1

    doc = stateful_api.lookup_key(table_name, "counter:bug")
    assert doc["value"] == 1


def test_occ_concurrent_rmw_only_one_commits(stateful_api):
    table_name = _create_table(stateful_api, "occ_concurrent_rmw")

    stateful_api.batch_write(
        table_name,
        inserts={"counter:1": {"value": 0}},
        sync_level="write",
    )

    worker_count = 5
    read_barrier = threading.Barrier(worker_count + 1)
    commit_barrier = threading.Barrier(worker_count + 1)
    results: list[str | None] = [None] * worker_count
    errors: list[Exception] = []

    def worker(worker_id: int) -> None:
        try:
            tx = StatelessTransaction(stateful_api)
            doc = tx.read(table_name, "counter:1")
            assert int(doc["value"]) == 0
            read_barrier.wait(timeout=5)
            commit_barrier.wait(timeout=5)
            status, result = tx.commit(
                {
                    table_name: {
                        "inserts": {
                            "counter:1": {"value": int(doc["value"]) + 1},
                        },
                        "sync_level": "write",
                    }
                }
            )
            if status == 200:
                results[worker_id] = result["status"]
            else:
                results[worker_id] = result["status"]
        except Exception as exc:  # noqa: BLE001 - report all worker failures to the test thread
            errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=(worker_id,))
        for worker_id in range(worker_count)
    ]
    for thread in threads:
        thread.start()

    read_barrier.wait(timeout=5)
    commit_barrier.wait(timeout=5)

    for thread in threads:
        thread.join()

    assert not errors
    assert results.count("committed") == 1
    assert results.count("aborted") == worker_count - 1

    doc = stateful_api.lookup_key(table_name, "counter:1")
    assert doc["value"] == 1


def test_session_stage_transform_commit(stateful_api):
    table_name = _create_table(stateful_api, "session_transform")

    stateful_api.batch_write(
        table_name,
        inserts={
            "account:alice": {"name": "Alice", "balance": 1000, "status": "pending"}
        },
        sync_level="write",
    )

    session = stateful_api.begin_transaction_session(sync_level="write")
    txn_id = session["transaction_id"]

    staged = stateful_api.stage_transaction_session(
        txn_id,
        tables={
            table_name: {
                "transforms": [
                    _transform(
                        "account:alice",
                        _op("$inc", "balance", 250),
                        _op("$set", "status", "active"),
                    )
                ]
            }
        },
    )
    assert staged["status"] == "staged"
    assert staged["transaction_id"] == txn_id

    status, result = stateful_api.commit_transaction_session(txn_id)
    assert_committed_response(status, result)
    assert result["transaction_id"] == txn_id
    assert result["tables"][table_name]["transformed"] == 1

    updated = stateful_api.lookup_key(table_name, "account:alice")
    assert updated["balance"] == 1250
    assert updated["status"] == "active"


def test_session_transform_savepoint_rollback(stateful_api):
    table_name = _create_table(stateful_api, "session_savepoint_transform")
    _assert_transform_savepoint(stateful_api, table_name)


@both_replication_backends
def test_replicated_transform_savepoint_survives_cold_majorities(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    table = f"replicated_savepoint_{time.time_ns()}"
    _create_cluster_table_when_admitted(cluster, api.s, table, {"num_shards": 1})
    assert wait_until(
        lambda: cluster.fully_replicated_topology(table, shard_count=1), timeout_s=90
    ), cluster.debug_logs()

    def recover(txn_id, savepoint_id):
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        survivor = type(api)(api.s, cluster.data_api_urls[1], None)
        resource = f"/transactions/{txn_id}"
        if cluster.data_backend == "raft":
            # Raft sessions live on the original gateway's disk. A surviving
            # gateway must decline the mutation until that owner returns.
            for suffix in ("", "/status"):
                unavailable = api.s.get(survivor.url + resource + suffix, timeout=10)
                assert unavailable.status_code == 503, unavailable.text
                assert unavailable.headers["Retry-After"] == "1"
            assert _try_rollback(survivor, txn_id, savepoint_id) is None
            cluster.restart_crashed_node(metadata=False, index=0)

        # Inspect before any mutation can adopt the session. The status
        # route must identify the original owner without exposing staged data.
        status = survivor.get(resource + "/status")
        assert status["disposition"] == "active" and status["durable"], status
        assert status["owner_node_id"] == cluster.data_node_ids[0]
        assert status["savepoint_count"] == 1
        assert {"tables", "read_snapshots", "savepoint_ids"}.isdisjoint(status)
        details = survivor.get(resource)
        assert details["savepoint_ids"] == [savepoint_id], details
        assert details["owner_node_id"] == status["owner_node_id"]
        # A session can be read from its owner's disk before the metadata
        # quorum can admit a decision. Verify the committed row from the
        # gateway that will execute the commit before touching the savepoint.
        if cluster.backend == "raft":
            assert cluster.metadata_stable_leader_id(timeout_s=30) is not None, (
                cluster.debug_logs()
            )
        owner = api if cluster.data_backend == "raft" else survivor
        assert read_committed_document(
            owner, f"/tables/{table}/documents/account:alice"
        ) == {
            "name": "Alice",
            "balance": 1000,
        }
        return survivor

    try:
        txn_id = _assert_transform_savepoint(api, table, recover=recover)
    except requests.RequestException as exc:
        raise AssertionError(cluster.debug_logs()) from exc
    # A commit retry through a different gateway must return the original
    # outcome and must not apply the surviving increment a second time.
    other = type(api)(api.s, cluster.data_api_urls[2], None)
    status, result = other.commit_transaction_session(txn_id)
    assert_committed_response(status, result)
    assert result["tables"][table]["transformed"] == 1
    committed = other.get(f"/transactions/{txn_id}/status")
    assert committed["disposition"] == "committed", committed
    expected_owner = 1 if cluster.data_backend == "quepaxa" else 0
    assert committed["owner_node_id"] == cluster.data_node_ids[expected_owner]
    assert other.lookup_key(table, "account:alice") == {
        "name": "Alice",
        "balance": 1100,
    }


def _try_rollback(api, txn_id, savepoint_id):
    try:
        return api.rollback_transaction_savepoint(txn_id, savepoint_id)
    except requests.HTTPError as exc:
        response = exc.response
        if response is None or response.status_code != 503:
            raise
        # A live lease can outlast its gateway. Only an explicit pre-dispatch
        # rejection permits this mutation to be retried.
        assert response.text == "transaction owner unavailable before dispatch"
        assert response.headers["Retry-After"] == "1"
        return None


def _assert_transform_savepoint(stateful_api, table_name, *, recover=None):
    stateful_api.batch_write(
        table_name,
        inserts={"account:alice": {"name": "Alice", "balance": 1000}},
        sync_level="write",
    )

    session = stateful_api.begin_transaction_session(sync_level="write")
    txn_id = session["transaction_id"]

    staged_first = stateful_api.stage_transaction_session(
        txn_id,
        tables={
            table_name: {
                "transforms": [_transform("account:alice", _op("$inc", "balance", 100))]
            }
        },
    )
    assert staged_first["status"] == "staged"

    savepoint = stateful_api.create_transaction_savepoint(txn_id)
    assert savepoint["status"] == "savepoint_created"
    assert savepoint["transaction_id"] == txn_id
    savepoint_id = savepoint["savepoint_id"]

    staged_second = stateful_api.stage_transaction_session(
        txn_id,
        tables={
            table_name: {
                "transforms": [
                    _transform(
                        "account:alice",
                        _op("$inc", "balance", 50),
                        _op("$set", "rolled_back", True),
                    )
                ]
            }
        },
    )
    assert staged_second["status"] == "staged"

    if recover is not None:
        stateful_api = recover(txn_id, savepoint_id)
        rolled_back = wait_until(
            lambda: _try_rollback(stateful_api, txn_id, savepoint_id), timeout_s=40
        )
    else:
        rolled_back = stateful_api.rollback_transaction_savepoint(txn_id, savepoint_id)
    assert rolled_back is not None
    assert rolled_back["status"] == "rolled_back"
    assert rolled_back["transaction_id"] == txn_id
    assert rolled_back["savepoint_id"] == savepoint_id

    status, result = stateful_api.commit_transaction_session(txn_id)
    assert_committed_response(status, result)
    assert result["tables"][table_name]["transformed"] == 1

    updated = stateful_api.lookup_key(table_name, "account:alice")
    assert updated["balance"] == 1100
    assert "rolled_back" not in updated
    return txn_id


def test_session_explicit_read_write_commit(stateful_api):
    table_name = _create_table(stateful_api, "session_explicit_rw")

    stateful_api.batch_write(
        table_name,
        inserts={"doc:1": {"title": "alpha", "version": 1}},
        sync_level="write",
    )

    _, version = stateful_api.lookup_key_with_version(table_name, "doc:1")
    assert version is not None

    session = stateful_api.begin_transaction_session(sync_level="write")
    txn_id = session["transaction_id"]

    read_status, read_result = stateful_api.stage_transaction_read(
        txn_id,
        table_name=table_name,
        key="doc:1",
        version=version,
    )
    assert read_status == 200
    assert read_result["status"] == "staged"
    assert read_result["snapshot"]["table"] == table_name
    assert read_result["snapshot"]["key"] == "doc:1"
    assert read_result["snapshot"]["version"] == version
    assert read_result["snapshot"]["document"]["title"] == "alpha"

    staged_write = stateful_api.stage_transaction_write(
        txn_id,
        table_name=table_name,
        key="doc:2",
        document={"title": "beta", "copied_from": "doc:1"},
    )
    assert staged_write["status"] == "staged"
    assert staged_write["transaction_id"] == txn_id

    status, result = stateful_api.commit_transaction_session(txn_id)
    assert_committed_response(status, result)
    assert result["tables"][table_name]["inserted"] == 1

    inserted = stateful_api.lookup_key(table_name, "doc:2")
    assert inserted["title"] == "beta"
    assert inserted["copied_from"] == "doc:1"


def test_session_stage_read_version_conflict(stateful_api):
    table_name = _create_table(stateful_api, "session_read_conflict")

    stateful_api.batch_write(
        table_name,
        inserts={"doc:1": {"title": "alpha", "version": 1}},
        sync_level="write",
    )

    _, original_version = stateful_api.lookup_key_with_version(table_name, "doc:1")
    assert original_version is not None

    session = stateful_api.begin_transaction_session(sync_level="write")
    txn_id = session["transaction_id"]

    stateful_api.batch_write(
        table_name,
        inserts={"doc:1": {"title": "beta", "version": 2}},
        sync_level="write",
    )

    conflict_status, conflict = stateful_api.stage_transaction_read(
        txn_id,
        table_name=table_name,
        key="doc:1",
        version=original_version,
    )
    assert conflict_status == 409
    assert conflict["status"] == "conflict"
    assert conflict["transaction_id"] == txn_id
    assert conflict["conflict"]["table"] == table_name
    assert conflict["conflict"]["key"] == "doc:1"
    assert conflict["conflict"]["kind"] == "version_conflict"
    assert conflict["conflict"]["message"] == "version conflict"
    assert str(conflict["conflict"]["expected_version"]) == original_version
    assert str(conflict["conflict"]["current_version"]) != original_version


@both_replication_backends
def test_replicated_session_mutations_across_gateways(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    owner = replicated_api
    writer, finisher = (
        type(owner)(owner.s, url, None) for url in cluster.data_api_urls[1:]
    )
    first, second = _create_replicated_occ_tables(cluster, owner.s)
    _assert_session_delete_abort(owner, first, writer, finisher)
    idle = owner.begin_transaction_session(sync_level="write")
    _assert_session_mixed_commit(owner, second, writer, finisher, idle=idle)


def test_session_stage_delete_abort(stateful_api):
    table_name = _create_table(stateful_api, "session_delete_abort")

    _assert_session_delete_abort(stateful_api, table_name, stateful_api, stateful_api)


def _assert_session_delete_abort(owner, table_name, writer, finisher):
    owner.batch_write(
        table_name,
        inserts={"doc:1": {"title": "alpha"}, "doc:2": {"title": "beta"}},
        sync_level="write",
    )

    session = owner.begin_transaction_session(sync_level="write")
    txn_id = session["transaction_id"]

    staged_delete = writer.stage_transaction_delete(
        txn_id,
        table_name=table_name,
        key="doc:1",
    )
    assert staged_delete["status"] == "staged"
    assert staged_delete["transaction_id"] == txn_id

    aborted = finisher.abort_transaction_session(txn_id)
    assert aborted["status"] == "aborted"
    assert aborted["transaction_id"] == txn_id

    preserved = owner.lookup_key(table_name, "doc:1")
    assert preserved["title"] == "alpha"
    assert owner.lookup_key(table_name, "doc:2")["title"] == "beta"


def test_session_stage_delete_commit(stateful_api):
    table_name = _create_table(stateful_api, "session_delete_commit")

    stateful_api.batch_write(
        table_name,
        inserts={"doc:1": {"title": "alpha"}, "doc:2": {"title": "beta"}},
        sync_level="write",
    )

    session = stateful_api.begin_transaction_session(sync_level="write")
    txn_id = session["transaction_id"]

    staged_delete = stateful_api.stage_transaction_delete(
        txn_id,
        table_name=table_name,
        key="doc:1",
    )
    assert staged_delete["status"] == "staged"
    assert staged_delete["transaction_id"] == txn_id

    status, result = stateful_api.commit_transaction_session(txn_id)
    assert_committed_response(status, result)
    assert result["tables"][table_name]["deleted"] == 1

    with pytest.raises(requests.HTTPError):
        stateful_api.lookup_key(table_name, "doc:1")
    assert stateful_api.lookup_key(table_name, "doc:2")["title"] == "beta"


def test_session_mixed_read_write_delete_commit(stateful_api):
    table_name = _create_table(stateful_api, "session_mixed")

    _assert_session_mixed_commit(stateful_api, table_name, stateful_api, stateful_api)


def _assert_session_mixed_commit(owner, table_name, writer, finisher, *, idle=None):
    owner.batch_write(
        table_name,
        inserts={
            "doc:1": {"title": "alpha", "version": 1},
            "doc:2": {"title": "beta"},
        },
        sync_level="write",
    )

    _, version = owner.lookup_key_with_version(table_name, "doc:1")
    assert version is not None

    session = owner.begin_transaction_session(sync_level="write")
    txn_id = session["transaction_id"]

    read_status, read_result = writer.stage_transaction_read(
        txn_id,
        table_name=table_name,
        key="doc:1",
        version=version,
    )
    assert read_status == 200
    assert read_result["snapshot"]["document"]["title"] == "alpha"

    staged_write = writer.stage_transaction_write(
        txn_id,
        table_name=table_name,
        key="doc:3",
        document={"title": "gamma", "source": "doc:1"},
    )
    assert staged_write["status"] == "staged"

    staged_delete = writer.stage_transaction_delete(
        txn_id,
        table_name=table_name,
        key="doc:2",
    )
    assert staged_delete["status"] == "staged"

    if idle is not None:
        cutoff = session["begin_timestamp"] - 1
        assert idle["begin_timestamp"] < cutoff
        cleanup = owner.post(f"/transactions/cleanup?cutoff_ns={cutoff}", {})
        assert cleanup["cutoff_ns"] == cutoff and cleanup["removed"] >= 1, cleanup
        with pytest.raises(requests.HTTPError) as expired:
            owner.get(f"/transactions/{idle['transaction_id']}/status")
        assert expired.value.response.status_code == 404
        sessions = owner.get("/transactions")["sessions"]
        current = next(row for row in sessions if row["transaction_id"] == txn_id)
        assert current["disposition"] == "active"
        assert current["staged_write_count"] == current["staged_delete_count"] == 1

    status, result = finisher.commit_transaction_session(txn_id)
    assert_committed_response(status, result)
    assert result["tables"][table_name]["inserted"] == 1
    assert result["tables"][table_name]["deleted"] == 1

    preserved = owner.lookup_key(table_name, "doc:1")
    assert preserved["title"] == "alpha"
    inserted = owner.lookup_key(table_name, "doc:3")
    assert inserted["title"] == "gamma"
    assert inserted["source"] == "doc:1"
    with pytest.raises(requests.HTTPError) as deleted:
        owner.lookup_key(table_name, "doc:2")
    assert deleted.value.response.status_code == 404


def _put_enrichment(stateful_api, table: str, name: str, config: dict) -> None:
    response = stateful_api.s.put(
        f"{stateful_api.url}/tables/{table}/artifacts/{name}/enrichment",
        json=config,
        timeout=30,
    )
    assert response.ok, response.text


def _seeded_value(stateful_api, table: str, key: str, name: str):
    response = stateful_api.s.get(
        f"{stateful_api.url}/tables/{table}/documents/{quote(key, safe='')}",
        params={"fields": "_artifacts", "artifact_view": "seed"},
        timeout=30,
    )
    if response.status_code == 404:
        return None
    assert response.ok, response.text
    artifact = response.json().get("_artifacts", {}).get(name)
    return artifact.get("value") if artifact else None


def _assert_seeded(stateful_api, table: str, name: str, expected: dict) -> None:
    def current():
        return {key: _seeded_value(stateful_api, table, key, name) for key in expected}

    wait_until(lambda: current() == expected, timeout_s=15.0, interval_s=0.1)
    assert current() == expected


def test_multi_shard_batch_carries_seeds_and_seed_transforms(stateful_api):
    """Cross-shard 2PC participants prepare and resolve artifact seeds (#1791)."""
    table = _create_table(stateful_api, "multi_shard_seeds")
    # Maintained outside Antfly: only seeds write it.
    _put_enrichment(
        stateful_api, table, "notes", {"kind": "asset", "content_type": "text/plain"}
    )
    # A field mapping is the only seed source of `labels`.
    _put_enrichment(
        stateful_api,
        table,
        "labels",
        {
            "kind": "asset",
            "content_type": "text/plain",
            "seed": {"field": "legacy", "format": "text", "on_missing": "generate"},
        },
    )
    stateful_api.batch_write(
        table,
        inserts={"8_c": {"n": 3}, "c_d": {"n": 4}},
        sync_level="write",
    )

    # Four shards: explicit and mapped seeds on two, seed-only transforms of
    # an external asset (no expected_version: they bind to no input) on two.
    stateful_api.batch_write(
        table,
        inserts={
            "0_a": {
                "n": 1,
                "legacy": "old a",
                "_artifacts": {"notes": {"value": "note a"}},
            },
            "4_b": {"n": 2, "_artifacts": {"notes": {"value": "note b"}}},
        },
        transforms=[
            _transform("8_c", _op("$set", "_artifacts.notes", {"value": "note c"})),
            _transform("c_d", _op("$set", "_artifacts.notes", {"value": "note d"})),
        ],
        sync_level="write",
    )
    _assert_seeded(
        stateful_api,
        table,
        "notes",
        {"0_a": "note a", "4_b": "note b", "8_c": "note c", "c_d": "note d"},
    )
    _assert_seeded(stateful_api, table, "labels", {"0_a": "old a"})
    assert stateful_api.lookup_key(table, "8_c")["n"] == 3
    assert stateful_api.lookup_key(table, "c_d")["n"] == 4


def test_multi_batch_carries_artifact_seeds_and_seed_transforms(stateful_api):
    """A cross-table 2PC batch prepares and resolves artifact seeds (#1791)."""
    table_a, table_b = _create_tables(stateful_api, "multi_batch_seeds")
    for table in (table_a, table_b):
        _put_enrichment(
            stateful_api,
            table,
            "notes",
            {"kind": "asset", "content_type": "text/plain"},
        )
    stateful_api.batch_write(
        table_b, inserts={"order:1": {"item": "widget"}}, sync_level="write"
    )
    result = stateful_api.multi_batch(
        {
            table_a: {
                "inserts": {
                    "user:1": {
                        "name": "Alice",
                        "_artifacts": {"notes": {"value": "prefers email"}},
                    },
                    "user:2": {
                        "name": "Bob",
                        "_artifacts": {"notes": {"value": "prefers phone"}},
                    },
                },
                "sync_level": "write",
            },
            table_b: {
                "transforms": [
                    _transform(
                        "order:1",
                        _op("$set", "_artifacts.notes", {"value": "gift wrap"}),
                    )
                ],
                "sync_level": "write",
            },
        }
    )
    assert result["tables"][table_a]["inserted"] == 2
    assert result["tables"][table_b]["transformed"] == 1
    _assert_seeded(
        stateful_api,
        table_a,
        "notes",
        {"user:1": "prefers email", "user:2": "prefers phone"},
    )
    _assert_seeded(stateful_api, table_b, "notes", {"order:1": "gift wrap"})
    assert stateful_api.lookup_key(table_b, "order:1")["item"] == "widget"


@pytest.mark.parametrize("sync_level", ["write", "enrichments", "full_index"])
def test_single_shard_seed_write_reports_outcomes(stateful_api, sync_level):
    """The leader prepares explicit and mapped seeds at every sync level."""
    table = _create_table(stateful_api, "seed_outcomes")
    _put_enrichment(
        stateful_api, table, "notes", {"kind": "asset", "content_type": "text/plain"}
    )
    _put_enrichment(
        stateful_api,
        table,
        "labels",
        {
            "kind": "asset",
            "content_type": "text/plain",
            "seed": {"field": "legacy", "format": "text", "on_missing": "generate"},
        },
    )

    def outcomes(result):
        return {
            item["name"]: (item["outcome"], item.get("via"))
            for item in result.get("seeds") or []
            if item["outcome"] != "missing"
        }

    raft = os.environ.get("ANTFLY_E2E_STATEFUL_RAFT") == "1"
    # The standalone engine accepts seeds at apply and reports no outcomes. A
    # Raft leader does too while the catalog it prepares against is still
    # settling after DDL; once settled it reports every write's.
    attempts = iter(range(200))

    def settled():
        n = next(attempts)
        try:
            written = stateful_api.batch_write(
                table,
                inserts={
                    f"warm:{n}": {"n": n, "_artifacts": {"notes": {"value": "w"}}}
                },
                sync_level=sync_level,
            )
        except requests.HTTPError as err:
            # The owner's preimage read can still be unavailable after DDL.
            # Retry only this warmup rejection, never the measured writes.
            response = err.response
            if (
                response is not None
                and response.status_code == 503
                and response.text.strip() == "write unavailable"
            ):
                return False
            raise
        return bool(outcomes(written)) or not raft

    assert wait_until(settled, timeout_s=20.0, interval_s=0.2)
    reported = 0
    for n in range(5):
        explicit = stateful_api.batch_write(
            table,
            inserts={f"a:{n}": {"n": n, "_artifacts": {"notes": {"value": "note"}}}},
            sync_level=sync_level,
        )
        # No reserved field: only the table's mapping makes this a seed write.
        mapped = stateful_api.batch_write(
            table, inserts={f"b:{n}": {"legacy": "old"}}, sync_level=sync_level
        )
        # A write that lost its preparation races is still accepted, without
        # outcomes; those reported are always exact.
        for written, expected in (
            (explicit, {"notes": ("accepted", "explicit")}),
            (mapped, {"labels": ("accepted", "mapping")}),
        ):
            reported += bool(outcomes(written))
            assert outcomes(written) in ({}, expected), written
        _assert_seeded(stateful_api, table, "notes", {f"a:{n}": "note"})
        _assert_seeded(stateful_api, table, "labels", {f"b:{n}": "old"})
    if raft:
        assert reported >= 5, f"{reported} of 10 writes reported outcomes"


@pytest.mark.parametrize("sync_level", ["propose", "write"])
def test_blind_concurrent_seed_writes_never_conflict(stateful_api, sync_level):
    """A lost preparation race is retried, not reported or dropped."""
    table = _create_table(stateful_api, "seed_races")
    _put_enrichment(
        stateful_api,
        table,
        "labels",
        {
            "kind": "asset",
            "content_type": "text/plain",
            "seed": {"field": "legacy", "format": "text", "on_missing": "generate"},
        },
    )
    # A new table can reject a write with 409 or stall one for seconds in its
    # first moments, seeds or not.
    settled = iter(range(1000))
    streak = 0

    def ready():
        nonlocal streak
        n = next(settled)
        response = requests.post(
            f"{stateful_api.url}/tables/{table}/batch",
            json={
                "inserts": {f"{shard}_warm:{n}": {"legacy": "w"} for shard in "048ch"},
                "sync_level": "write",
            },
            timeout=30,
        )
        streak = streak + 1 if response.ok else 0
        return streak >= 10

    assert wait_until(ready, timeout_s=90.0, interval_s=0.1)
    writers, rounds = 8, 6

    def write(worker: int) -> None:
        # The API fixture serializes its session; use one per writer.
        with requests.Session() as session:
            for n in range(rounds):
                response = session.post(
                    f"{stateful_api.url}/tables/{table}/batch",
                    json={
                        "inserts": {
                            "hot": {"legacy": f"{worker}.{n}", "worker": worker},
                            f"cold:{worker}:{n}": {"legacy": f"{worker}.{n}"},
                        },
                        "sync_level": sync_level,
                    },
                    timeout=30,
                )
                assert response.ok, response.text

    with ThreadPoolExecutor(writers) as pool:
        for outcome in [pool.submit(write, worker) for worker in range(writers)]:
            outcome.result()
    _assert_seeded(
        stateful_api,
        table,
        "labels",
        {
            f"cold:{worker}:{n}": f"{worker}.{n}"
            for worker in range(writers)
            for n in range(rounds)
        },
    )
    hot = stateful_api.lookup_key(table, "hot")
    assert _seeded_value(stateful_api, table, "hot", "labels") == hot["legacy"]


def test_rejected_seeds_are_client_errors_and_do_not_wedge_the_shard(stateful_api):
    """A rejected seed is a 400, and the shard keeps applying writes."""
    table = _create_table(stateful_api, "seed_rejections")
    _put_enrichment(
        stateful_api, table, "notes", {"kind": "asset", "content_type": "text/plain"}
    )
    for document in (
        {"_artifacts": {"notes": {"value": "no source fields"}}},
        {"n": 1, "_artifacts": {"undeclared": {"value": "x"}}},
        {"n": 1, "_artifacts": {"notes": {"value": "x", "extra": 1}}},
    ):
        with pytest.raises(requests.HTTPError) as rejected:
            stateful_api.batch_write(
                table, inserts={"doc:bad": document}, sync_level="write"
            )
        assert rejected.value.response.status_code == 400, document
    accepted = stateful_api.batch_write(
        table,
        inserts={"doc:a": {"n": 1, "_artifacts": {"notes": {"value": "ok"}}}},
        sync_level="write",
    )
    assert accepted["inserted"] == 1
    _assert_seeded(stateful_api, table, "notes", {"doc:a": "ok"})


def _create_table(stateful_api, prefix: str) -> str:
    table_name = f"{prefix}_{time.time_ns()}"
    created = stateful_api.create_table(table_name, num_shards=NUM_SHARDS)
    assert created["name"] == table_name
    return table_name


def _create_tables(stateful_api, prefix: str) -> tuple[str, str]:
    suffix = time.time_ns()
    table_a = f"{prefix}_{suffix}_a"
    table_b = f"{prefix}_{suffix}_b"

    created_a = stateful_api.create_table(table_a, num_shards=NUM_SHARDS)
    assert created_a["name"] == table_a

    created_b = stateful_api.create_table(table_b, num_shards=NUM_SHARDS)
    assert created_b["name"] == table_b

    return table_a, table_b


def _visibility_diagnostic(
    stateful_api,
    table_name: str,
    expected: dict[str, dict],
    observed: dict[str, dict] | None,
) -> str:
    parts = [
        f"[table] {table_name}",
        f"[expected]\n{_format_json(expected)}",
        f"[observed]\n{_format_json(observed)}",
    ]
    _append_response_diagnostic(parts, stateful_api, "public status", "GET", "/status")
    _append_response_diagnostic(
        parts, stateful_api, "table status", "GET", f"/tables/{table_name}"
    )
    _append_response_diagnostic(
        parts, stateful_api, "table indexes", "GET", f"/tables/{table_name}/indexes"
    )
    for key in expected:
        escaped_key = quote(key, safe="")
        path = f"/tables/{table_name}/documents/{escaped_key}"
        _append_response_diagnostic(parts, stateful_api, f"lookup {key}", "GET", path)

    server = getattr(stateful_api, "_server", None)
    metadata_admin_url = getattr(server, "metadata_admin_url", None)
    if metadata_admin_url:
        try:
            response = requests.get(
                f"{metadata_admin_url}/metadata/v1/status", timeout=5
            )
        except requests.RequestException as exc:  # pragma: no cover
            parts.append(f"[metadata status]\nrequest error: {exc!r}")
        else:
            parts.append(
                f"[metadata status]\nGET /metadata/v1/status\n"
                f"{response.status_code} {response.reason} {response.url}\n"
                f"{_format_body(response.text)}"
            )

    if server is not None:
        try:
            logs = server.debug_logs()
        except (OSError, ValueError) as exc:  # pragma: no cover
            parts.append(f"[server logs]\nread error: {exc!r}")
        else:
            parts.append(f"[server logs]\n{_tail(logs.strip(), 12000)}")
    return "\n\n".join(parts)


def _append_response_diagnostic(
    parts: list[str],
    stateful_api,
    label: str,
    method: str,
    path: str,
) -> None:
    try:
        response = stateful_api._request(method, path)
    except requests.RequestException as exc:  # pragma: no cover
        parts.append(f"[{label}]\nrequest error: {exc!r}")
        return
    parts.append(
        f"[{label}]\n{method} {path}\n"
        f"{response.status_code} {response.reason} {response.url}\n"
        f"{_format_body(response.text)}"
    )


def _format_body(text: str, limit: int = 4000) -> str:
    stripped = text.strip()
    if not stripped:
        return "<empty>"
    try:
        decoded = json.loads(stripped)
    except json.JSONDecodeError:
        return _tail(stripped, limit)
    return _tail(_format_json(decoded), limit)


def _format_json(value: object) -> str:
    try:
        return json.dumps(value, indent=2, sort_keys=True)
    except TypeError:
        return repr(value)


def _tail(value: str, limit: int) -> str:
    if len(value) <= limit:
        return value
    return f"... truncated {len(value) - limit} chars ...\n{value[-limit:]}"


def _lookup_with_version(
    stateful_api, table_name: str, key: str
) -> tuple[dict, str | None] | None:
    try:
        return stateful_api.lookup_key_with_version(table_name, key)
    except requests.HTTPError:
        return None


def _lookup_many(
    stateful_api, table_name: str, keys: list[str]
) -> dict[str, dict] | None:
    docs: dict[str, dict] = {}
    for key in keys:
        try:
            docs[key] = stateful_api.lookup_key(table_name, key)
        except requests.HTTPError:
            return None
    return docs


def _lookup_converged_many(
    stateful_api,
    table_name: str,
    expected_original: dict[str, dict],
    expected_updated: dict[str, dict],
) -> dict[str, dict] | None:
    docs = _lookup_many(stateful_api, table_name, list(expected_original.keys()))
    if docs is None:
        return None
    if docs == expected_original or docs == expected_updated:
        return docs
    return None
