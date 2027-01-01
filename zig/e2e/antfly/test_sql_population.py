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

"""One real-process qualification of the opaque metadata/API ownership boundary."""

import json
import os
import secrets
import time
from pathlib import Path

import pytest
import requests
from conftest import DEFAULT_ANTFLY_BIN, StatefulAntflyServer, resolve_binary_path
from helpers import (
    execute_distributed_sql,
    retryable_precommit_read,
    retryable_snapshot_restart,
)
from test_backup_restore import (
    AUTH_BOOTSTRAP_PASSWORD,
    _replication_backends,
)
from test_backup_restore import (
    three_by_three_backup_cluster as replicated_cluster_fixture,
)

three_by_three_backup_cluster = replicated_cluster_fixture


def test_distributed_population_and_lock_ownership_survive_restart():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file():
        pytest.skip(f"Antfly binary not found: {binary}")
    server = StatefulAntflyServer(
        binary, "127.0.0.1", 0, auth_enabled=True, metadata_auth_enabled=True
    )
    failed = True
    try:
        with requests.Session() as session:
            session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            _population_and_lock_ownership(
                server,
                session,
                server.api_url,
                lambda: server.metadata_admin_url + "/db/v1",
                server.restart,
            )
        failed = False
    finally:
        server.stop(test_failed=failed)


@_replication_backends(auth_enabled=True, shared_bootstrap_admin=True)
def test_population_and_lock_ownership_survive_cold_majorities(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster

    def restart():
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)

    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _population_and_lock_ownership(
            cluster,
            session,
            cluster.data_api_urls[1],
            lambda: cluster.restore_url(timeout_s=15),
            restart,
        )


def _population_and_lock_ownership(server, client, api_url, restore_url, restart):
    def close_connection(identifier):
        # Retirement can contact several catalog and data owners. Use the
        # foreground SQL budget and leave transport time for its one reply.
        # An interrupted close has an unknown outcome and must not be replayed.
        closed = client.delete(
            api_url + "/sql/connections/" + identifier,
            headers={"x-antfly-timeout-ms": "30000"},
            timeout=35,
        )
        assert closed.status_code in (200, 204), closed.text

    def post_sql(body, timeout, headers=None):
        try:
            return client.post(
                api_url + "/sql", json=body, headers=headers, timeout=timeout
            )
        except requests.exceptions.Timeout as exc:
            # Preserve owner and participant diagnostics before the
            # fixture tears down. A timeout never authorizes replay.
            raise AssertionError(
                (body["statement"], "SQL transport timeout", server.debug_logs())
            ) from exc

    def sql(statement, connection=None):
        if connection is None and statement.startswith("SELECT "):
            return execute_distributed_sql(
                server, client, api_url, statement, restart_read_snapshot=True
            )
        body = {"statement": statement}
        if connection is not None:
            body["connection_id"] = connection
        deadline = time.monotonic() + 30
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                pytest.fail("SQL request budget expired before admission")
            # One-shot preparation retries share one outer budget. An active
            # transaction owns its 30s statement deadline and rejects request
            # overrides. Leave time for the single reply, including ROLLBACK.
            response = post_sql(
                body,
                timeout=remaining if connection is None else remaining + 5,
                headers=(
                    {"x-antfly-timeout-ms": str(max(1, int(remaining * 500)))}
                    if connection is None
                    else {}
                ),
            )
            result = response.json()
            # Schema publication may lag startup. A participant's routing
            # read may also fail during prepare. For DML the server can
            # report the precommit diagnostic only before commit or after
            # a proven abort. Never replay a transport or ambiguous error.
            witness = result.get("message", "")
            rejected = (
                connection is None
                and response.status_code == 503
                and result.get("code") == "53300"
                and result.get("retryable") is True
                and result.get("transaction_status") == "idle"
                and all(
                    result.get(key) is None
                    for key in (
                        "transaction_id",
                        "mutation_outcome",
                        "admission_outcome",
                        "status",
                        "ddl_receipt",
                        "catalog_receipt",
                    )
                )
                and (
                    witness.startswith(
                        "The relation catalog publication is not ready to authorize "
                        "this DDL. No schema change was admitted."
                    )
                    or (
                        statement.startswith(("INSERT ", "UPDATE ", "DELETE "))
                        and retryable_precommit_read(result)
                    )
                )
            )
            if not rejected or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        assert response.status_code in (200, 202), (
            statement,
            response.status_code,
            result,
            server.debug_logs(),
        )
        receipt = result.get("ddl_receipt") or {}
        if job := receipt.get("restore_job_id"):
            deadline = time.monotonic() + 45
            while True:
                status = client.get(
                    restore_url() + "/restore/jobs/" + job,
                    timeout=5,
                )
                assert status.status_code == 200, (status.text, server.debug_logs())
                state = status.json()
                assert state["job_id"] == job
                assert state["idempotency_key"] == receipt["idempotency_key"]
                if state["phase"] == "succeeded":
                    break
                assert state["phase"] not in ("failed", "cancelled"), (
                    statement,
                    json.dumps(receipt),
                    json.dumps(state),
                    server.debug_logs(),
                )
                assert time.monotonic() < deadline, (state, server.debug_logs())
                time.sleep(0.05)
        return result

    def rows(table, status):
        result = sql(f"SELECT id, status FROM {table} ORDER BY id")
        assert len(result["rows"]) == 2, result
        assert [int(row[0]) for row in result["rows"]] == [
            9007199254740993,
            9007199254740994,
        ], result
        assert [row[1] for row in result["rows"]] == [status, status], result

    sql("CREATE TABLE boundary_source(id BIGINT PRIMARY KEY, status TEXT)")
    assert sql("SELECT id FROM boundary_source")["rows"] == []
    sql(
        "INSERT INTO boundary_source VALUES"
        "(9007199254740993,'original'),(9007199254740994,'original')"
    )
    sql("CREATE TABLE boundary_copy AS SELECT id, status FROM boundary_source")
    sql(
        "CREATE MATERIALIZED VIEW boundary_view AS SELECT id, status FROM boundary_source"
    )
    rows("boundary_copy", "original")
    sql("UPDATE boundary_source SET status='refreshed'")
    sql("REFRESH MATERIALIZED VIEW boundary_view")
    rows("boundary_view", "refreshed")
    connection_response = client.post(api_url + "/sql/connections", json={}, timeout=10)
    assert connection_response.status_code == 200, connection_response.text
    connection = connection_response.json()["connection_id"]
    sql("BEGIN", connection)
    locked = sql("SELECT id FROM boundary_source FOR UPDATE", connection)
    assert len(locked["rows"]) == 2, locked
    sql("COMMIT", connection)
    other_response = client.post(api_url + "/sql/connections", json={}, timeout=10)
    assert other_response.status_code == 200, other_response.text
    other = other_response.json()["connection_id"]
    inventory_path = (
        Path(__file__).resolve().parents[2]
        / "pkg/antfly-embedded/src/sql/fixtures/sql_parity_inventory.json"
    )
    originals = {
        entry["id"]: entry["sql"]
        for entry in json.loads(inventory_path.read_text())["entries"]
    }

    def unavailable(statement, owner):
        # NOWAIT skips waiting for the contested lock. The session still
        # needs to record its failed transaction and return the conflict.
        # Match the session budget and never replay an interrupted probe.
        response = post_sql(
            {"statement": statement, "connection_id": owner}, timeout=35
        )
        assert response.status_code >= 400, response.text
        diagnostic = response.json()
        assert diagnostic["code"] == "55P03", (response.text, server.debug_logs())
        assert diagnostic["transaction_status"] == "failed", diagnostic

    sql("CREATE TABLE usage_records(id TEXT PRIMARY KEY, status TEXT)")
    sql("CREATE TABLE archived_records(id TEXT PRIMARY KEY, status TEXT)")
    assert sql("SELECT id FROM usage_records")["rows"] == []
    sql("INSERT INTO usage_records VALUES('a','queued'),('b','queued')")
    # All ten valid original lock statements cross the real production API
    # and storage archives, rather than builtin.is_test's direct bridge.
    for identifier in ("sql-0080", "sql-0081"):
        sql("BEGIN", connection)
        sql(originals[identifier], connection)
        sql("BEGIN", other)
        unavailable("LOCK TABLE usage_records IN ACCESS EXCLUSIVE MODE NOWAIT", other)
        sql("ROLLBACK", other)
        sql("ROLLBACK", connection)
    sql("BEGIN", connection)
    sql("SELECT id FROM usage_records WHERE id='a' FOR UPDATE", connection)
    sql("BEGIN", other)
    assert sql(originals["sql-0173"], other)["rows"] == [["b"]]
    sql("ROLLBACK", other)
    sql("ROLLBACK", connection)
    for identifier in ("sql-0433", "sql-0434", "sql-0435", "sql-0436"):
        sql("BEGIN", connection)
        assert len(sql(originals[identifier], connection)["rows"]) == 2
        sql("BEGIN", other)
        unavailable(originals["sql-0434"], other)
        sql("ROLLBACK", other)
        sql("ROLLBACK", connection)
    sql("BEGIN", connection)
    sql("LOCK TABLE usage_records IN ACCESS EXCLUSIVE MODE", connection)
    for statement, explicit in (
        ("SELECT id FROM usage_records", False),
        ("SELECT id FROM usage_records FOR UPDATE", False),
        ("SELECT id FROM usage_records", True),
        ("SELECT id FROM usage_records FOR UPDATE", True),
    ):
        for attempt in range(3):
            if explicit:
                sql("BEGIN", other)
            blocked = client.post(
                api_url + "/sql",
                json={"statement": statement, "connection_id": other},
                # Allow the session-owned statement deadline to report cleanup.
                timeout=45,
            )
            diagnostic = blocked.json()
            # Retry these side-effect-free lock probes only after known
            # cleanup. Explicit transactions keep their failed status until
            # ROLLBACK. An uncertain decision must fail this test.
            if diagnostic.get("transaction_status") != (
                "failed" if explicit else "idle"
            ):
                logs = server.debug_logs()
                cleanup = [
                    line for line in logs.splitlines() if "implicit SQL failure" in line
                ]
                pytest.fail(
                    f"{statement=} {explicit=} {blocked.text} {cleanup=}\n{logs}"
                )
            for key in (
                "transaction_id",
                "mutation_outcome",
                "admission_outcome",
                "status",
                "ddl_receipt",
                "catalog_receipt",
            ):
                assert diagnostic.get(key) is None, (
                    statement,
                    explicit,
                    blocked.text,
                    server.debug_logs(),
                )
            if explicit:
                sql("ROLLBACK", other)
            if diagnostic.get("code") == "53300" and attempt < 2:
                assert blocked.status_code == 503, blocked.text
                assert diagnostic.get("retryable") is True, blocked.text
                if not explicit:
                    assert diagnostic.get("message", "").startswith(
                        "A consistent SQL statement read is temporarily unavailable."
                    ), blocked.text
                # Give the shard time to publish a fresh read proof before
                # retrying the complete, side-effect-free lock probe.
                time.sleep(0.25 * (attempt + 1))
                continue
            assert diagnostic.get("code") == "57014", (
                statement,
                explicit,
                blocked.text,
                server.debug_logs(),
            )
            break
    sql("ROLLBACK", connection)
    assert sql("SELECT id FROM usage_records ORDER BY id", other)["rows"] == [
        ["a"],
        ["b"],
    ]
    sql(originals["sql-0089"], connection)
    sql(originals["sql-0090"], connection)
    assert sql(originals["sql-0091"], connection)["rows"] == [[True]]
    assert sql("SELECT pg_advisory_unlock(-42, 7)", connection)["rows"] == [[True]]
    prepared_response = client.post(api_url + "/sql/connections", json={}, timeout=10)
    assert prepared_response.status_code == 200, prepared_response.text
    prepared_connection = prepared_response.json()["connection_id"]
    sql("BEGIN", prepared_connection)
    sql("SELECT id FROM usage_records WHERE id='a' FOR UPDATE", prepared_connection)
    sql(
        "UPDATE usage_records SET status='prepared' WHERE id='a'",
        prepared_connection,
    )
    sql("LOCK TABLE archived_records IN SHARE MODE", prepared_connection)
    sql("PREPARE TRANSACTION 'process_lock_custody'", prepared_connection)
    close_connection(prepared_connection)
    sql("SELECT pg_advisory_lock(432109)", connection)
    assert sql("SELECT pg_try_advisory_lock(432109)", other)["rows"] == [[False]]
    restart()
    rows("boundary_copy", "original")
    rows("boundary_view", "refreshed")
    # Frozen native row/table custody survives both source connection
    # retirement and a complete process restart; resolution must not need
    # that connection or its live lock-registration lease.
    sql("BEGIN", other)
    unavailable("SELECT id FROM usage_records WHERE id='a' FOR UPDATE NOWAIT", other)
    sql("ROLLBACK", other)
    sql("BEGIN", other)
    unavailable("LOCK TABLE archived_records IN ACCESS EXCLUSIVE MODE NOWAIT", other)
    sql("ROLLBACK", other)
    sql("COMMIT PREPARED 'process_lock_custody'", other)
    assert sql("SELECT status FROM usage_records WHERE id='a'", other)["rows"] == [
        ["prepared"]
    ]
    sql("BEGIN", other)
    sql("LOCK TABLE archived_records IN ACCESS EXCLUSIVE MODE NOWAIT", other)
    sql("COMMIT", other)
    # The same public connection IDs and native session lock survive an
    # actual metadata/data process restart, without fixture-injected stores.
    assert sql("SELECT pg_try_advisory_lock(432109)", other)["rows"] == [[False]]
    assert sql("SELECT pg_advisory_unlock(432109)", connection)["rows"] == [[True]]
    assert sql("SELECT pg_try_advisory_lock(432109)", other)["rows"] == [[True]]
    sql("SELECT pg_advisory_unlock_all()", other)
    for identifier in (connection, other):
        close_connection(identifier)


@pytest.fixture
def snapshot_preparation_authority(monkeypatch):
    monkeypatch.setenv("ANTFLY_SQL_PREPARATION_SECRET", secrets.token_hex(32))
    monkeypatch.setenv("ANTFLY_SQL_PREPARATION_ISSUER", "snapshot-renewal")


@pytest.mark.usefixtures("snapshot_preparation_authority")
@_replication_backends(
    data_voters=4,
    auth_enabled=True,
    shared_bootstrap_admin=True,
)
def test_repeatable_read_renews_remote_snapshot(three_by_three_backup_cluster):
    """An idle gateway must retain the original cut beyond the owner token TTL."""
    from helpers import wait_until
    from test_online_merge_recovery import wait_for_constraint_activation

    cluster = three_by_three_backup_cluster
    table = "snapshot_renewal"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        created = execute_distributed_sql(
            cluster,
            session,
            cluster.data_api_urls[0],
            f"CREATE TABLE {table}(id BIGINT PRIMARY KEY, status TEXT)",
        )
        cluster.table_ids[table] = int(created["ddl_receipt"]["table_id"])
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(
                table, shard_count=1, replica_count=3
            ),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        (group,) = topology[1]
        if cluster.backend == "raft":
            cluster.wait_for_group_leader(group)
        wait_for_constraint_activation(cluster, session, table)
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)
        members = {
            int(record["local_node_id"])
            for intent in snapshot["placement_intents"]
            if int((record := intent["record"])["group_id"]) == group
        }
        assert len(members) == 3, members
        (gateway_id,) = set(cluster.data_node_ids) - members
        gateway = cluster.data_api_urls[cluster.data_node_ids.index(gateway_id)]
        writer = cluster.data_api_urls[cluster.data_node_ids.index(min(members))]
        execute_distributed_sql(
            cluster, session, writer, f"INSERT INTO {table} VALUES (1,'original')"
        )
        opened = session.post(gateway + "/sql/connections", json={}, timeout=10)
        assert opened.status_code == 200, opened.text
        connection = opened.json()["connection_id"]

        def statement(query, *, idle_read=False):
            response = session.post(
                gateway + "/sql",
                json={"statement": query, "connection_id": connection},
                timeout=30,
            )
            if idle_read and response.status_code in (409, 503):
                assert query == read
                diagnostic = response.json()
                if response.status_code == 409 and retryable_snapshot_restart(
                    diagnostic
                ):
                    return None
                if response.status_code == 503 and retryable_precommit_read(diagnostic):
                    return None
            assert response.status_code == 200, (response.text, cluster.debug_logs())
            return response.json()

        read = f"SELECT status FROM {table} WHERE id=1"
        statement("BEGIN")
        statement("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        assert statement(read)["rows"] == [["original"]]
        execute_distributed_sql(
            cluster, session, writer, f"UPDATE {table} SET status='later' WHERE id=1"
        )
        assert execute_distributed_sql(cluster, session, writer, read)["rows"] == [
            ["later"]
        ]
        # retained_read_rpc.max_lease_ms is 30 seconds. No foreground request
        # on this connection can extend the token during the idle interval.
        time.sleep(32)
        assert statement(read)["rows"] == [["original"]]
        statement("ROLLBACK")
        # Only this post-rollback SELECT is an independent autocommit read.
        current = wait_until(lambda: statement(read, idle_read=True), timeout_s=30)
        assert current and current["rows"] == [["later"]], cluster.debug_logs()
        # A read-committed query needs no transaction-wide snapshot, but
        # switching isolation after returning its rows must still fail.
        # A leader change can refuse initial snapshot capture. Only this
        # fresh transaction with one SELECT may restart, after a confirmed
        # rollback. Never replace the repeatable-read cut tested above.
        for attempt in range(2):
            statement("BEGIN ISOLATION LEVEL READ COMMITTED")
            result = session.post(
                gateway + "/sql",
                json={"statement": read, "connection_id": connection},
                timeout=30,
            )
            if attempt == 0 and result.status_code == 409:
                problem = result.json()
                if (
                    problem.get("code") == "40001"
                    and problem.get("transaction_status") == "failed"
                    and problem.get("retryable") is True
                    and problem.get("message", "").startswith(
                        "The retained read snapshot is no longer available."
                    )
                ):
                    statement("ROLLBACK")
                    continue
            assert result.status_code == 200, (result.text, cluster.debug_logs())
            assert result.json()["rows"] == [["later"]]
            break
        rejected = session.post(
            gateway + "/sql",
            json={
                "statement": "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
                "connection_id": connection,
            },
            timeout=30,
        )
        assert rejected.status_code == 400, rejected.text
        assert rejected.json()["code"] == "25001", rejected.text
        statement("ROLLBACK")
