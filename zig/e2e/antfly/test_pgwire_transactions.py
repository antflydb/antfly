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

"""Transaction ownership through the authenticated PostgreSQL listener."""

import json
import os
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

import conftest as harness
import pytest
import requests


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_pgwire_repeated_transaction_upserts(storage_engine):
    psycopg = pytest.importorskip("psycopg")
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(
        binary, "127.0.0.1", 0, pgwire=True, storage_engine=storage_engine
    )
    try:
        with psycopg.connect(
            host="127.0.0.1",
            port=server.pgwire_port,
            dbname="default",
            user="admin",
            password=harness.AUTH_BOOTSTRAP_PASSWORD,
            sslmode="disable",
            autocommit=True,
        ) as conn:
            conn.execute("CREATE TABLE repro (id TEXT PRIMARY KEY, v BIGINT)")
            upsert = (
                "INSERT INTO repro (id, v) VALUES (%s, %s) "
                "ON CONFLICT (id) DO UPDATE SET v = excluded.v"
            )
            # Exercise both ordinary and prepared extended-query statements on
            # the same connection; each transaction must release its budget.
            for prepare in (False, True):
                conn.execute("DELETE FROM repro")
                with conn.transaction():
                    conn.execute(upsert, ("k1", 1), prepare=prepare)
                    conn.execute(upsert, ("k2", 2), prepare=prepare)
                    conn.execute(upsert, ("k1", 3), prepare=prepare)
                assert conn.execute(
                    "SELECT id, v FROM repro ORDER BY id"
                ).fetchall() == [("k1", 3), ("k2", 2)]
                with conn.transaction():
                    conn.execute("INSERT INTO repro (id, v) VALUES ('k3', 4)")
                    conn.execute(upsert, ("k3", 5), prepare=prepare)
                    # Savepoints copy and restore staged requests. Neither view
                    # construction nor rollback can transfer scratch ownership.
                    conn.execute("SAVEPOINT before_update")
                    conn.execute(upsert, ("k3", 99), prepare=prepare)
                    conn.execute("ROLLBACK TO SAVEPOINT before_update")
                    conn.execute(upsert, ("k2", 6), prepare=prepare)
                assert conn.execute(
                    "SELECT id, v FROM repro ORDER BY id"
                ).fetchall() == [("k1", 3), ("k2", 6), ("k3", 5)]
                assert server.proc.poll() is None, harness._read_log_tail(
                    server.log_path
                )
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
@pytest.mark.parametrize("namespace", ["public", "allowed"])
def test_pgwire_scoped_filters_survive_mixed_qualified_bindings(
    storage_engine, namespace
):
    """Repeated bindings must retain one stable policy across Execute batches."""
    import requests

    psycopg = pytest.importorskip("psycopg")
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(
        binary, "127.0.0.1", 0, pgwire=True, storage_engine=storage_engine
    )
    try:
        connection = dict(
            host="127.0.0.1",
            port=server.pgwire_port,
            dbname="default",
            sslmode="disable",
            autocommit=True,
        )
        with psycopg.connect(
            **connection, user="admin", password=harness.AUTH_BOOTSTRAP_PASSWORD
        ) as admin:
            if namespace != "public":
                admin.execute(f"CREATE SCHEMA {namespace}")
            admin.execute(
                f"CREATE TABLE {namespace}.scope_docs "
                "(id TEXT PRIMARY KEY, tenant_id TEXT, status TEXT)"
            )
            admin.execute(
                f"INSERT INTO {namespace}.scope_docs (id, tenant_id, status) VALUES "
                "('own-open', 'a', 'open'), ('own-closed', 'a', 'closed'), "
                "('other-open', 'b', 'open')"
            )
        with requests.Session() as api:
            api.auth = ("admin", harness.AUTH_BOOTSTRAP_PASSWORD)
            response = api.post(
                server.url + "/auth/v1/users/scoped_reader",
                json={
                    "password": "reader-secret",
                    "initial_policies": [
                        {
                            "resource_type": "table",
                            "table_target": {
                                "database": "default",
                                "namespace": namespace,
                                "table": "scope_docs",
                            },
                            "type": "read",
                        }
                    ],
                },
                timeout=30,
            )
            response.raise_for_status()
            for scope, predicate in (
                ("*", {"term": {"tenant_id": "a"}}),
                (
                    f"scope_docs?database=default&namespace={namespace}",
                    {"term": {"status": "open"}},
                ),
            ):
                response = api.put(
                    server.url + f"/auth/v1/users/scoped_reader/row-filters/{scope}",
                    json=predicate,
                    timeout=30,
                )
                response.raise_for_status()
            if namespace != "public":
                response = api.put(
                    server.url + "/auth/v1/users/scoped_reader/row-filters/*"
                    "?database=default&namespace=public&all_tables=true",
                    json={"term": {"visibility": "public"}},
                    timeout=30,
                )
                response.raise_for_status()
        with psycopg.connect(
            **connection, user="scoped_reader", password="reader-secret"
        ) as reader:
            relation = (
                "scope_docs" if namespace == "public" else f"{namespace}.scope_docs"
            )
            query = (
                f'SELECT a.id FROM {relation} a JOIN "default"."{namespace}".scope_docs b '
                "ON a.id = b.id ORDER BY a.id"
            )
            for prepare in (False, True, True):
                assert reader.execute(query, prepare=prepare).fetchall() == [
                    ("own-open",)
                ]
            with psycopg.ClientCursor(reader) as cursor:
                cursor.execute("BEGIN")
                cursor.execute(
                    f"DECLARE held_rows CURSOR WITH HOLD FOR SELECT id FROM {relation}"
                )
                cursor.execute(
                    f"DECLARE held_count CURSOR WITH HOLD FOR SELECT count(*) FROM {relation}"
                )
                cursor.execute("COMMIT")
                # Both snapshots used the old filter. The table still exists and
                # SELECT is still granted after this change.
                requests.put(
                    server.url + "/auth/v1/users/scoped_reader/row-filters/*",
                    auth=("admin", harness.AUTH_BOOTSTRAP_PASSWORD),
                    json={"term": {"tenant_id": "b"}},
                    timeout=30,
                ).raise_for_status()
                for name in ("held_rows", "held_count"):
                    with pytest.raises(psycopg.errors.InsufficientPrivilege):
                        cursor.execute(f"FETCH ALL FROM {name}")
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_pgwire_rejections_preserve_feature_cause():
    psycopg = pytest.importorskip("psycopg")
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    try:
        with psycopg.connect(
            host="127.0.0.1",
            port=server.pgwire_port,
            dbname="default",
            user="admin",
            password=harness.AUTH_BOOTSTRAP_PASSWORD,
            sslmode="disable",
            autocommit=True,
        ) as conn:
            conn.execute("CREATE TABLE searchable (id TEXT PRIMARY KEY)")
            conn.execute("BEGIN")
            with pytest.raises(psycopg.Error) as rejected:
                conn.execute("CREATE TABLE forbidden_in_tx (id TEXT PRIMARY KEY)")
            assert rejected.value.sqlstate == "25001"
            assert "transaction block" in str(rejected.value)
            conn.execute("ROLLBACK")
            with pytest.raises(psycopg.Error) as rejected:
                conn.execute("SELECT * FROM antfly_search('searchable','alpha',10) s")
            assert rejected.value.sqlstate == "0A000"
            assert "antfly_search" in str(rejected.value)
            assert "REST" in str(rejected.value)
            assert conn.execute("SELECT 1").fetchone() == (1,)
    finally:
        server.stop()


def _pool_client(psycopg, port):
    return psycopg.connect(
        host="127.0.0.1",
        port=port,
        dbname="default",
        user="admin",
        password=harness.AUTH_BOOTSTRAP_PASSWORD,
        sslmode="disable",
        autocommit=True,
    )


def _wait_for_pool(server, **expected):
    # Health snapshots refresh every five seconds.
    deadline = time.monotonic() + 15
    while True:
        response = requests.get(f"{server.health_url}/metrics", timeout=2)
        response.raise_for_status()
        metrics = dict(
            line.split()
            for line in response.text.splitlines()
            if line.startswith("antfly_pgwire_")
        )
        if all(
            metrics.get(f"antfly_pgwire_{key}") == str(value)
            for key, value in expected.items()
        ):
            return
        assert time.monotonic() < deadline, (metrics, expected)
        time.sleep(0.1)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_pgwire_transaction_pool(storage_engine):
    psycopg = pytest.importorskip("psycopg")
    server = harness.StandaloneAntflyServer(
        harness.resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
        ),
        "127.0.0.1",
        0,
        storage_engine=storage_engine,
        metrics=True,
        pgwire_options={
            "max_transactions": 1,
            "max_transaction_waiters": 1,
            "transaction_wait_timeout_ms": 20000,
        },
    )

    try:
        with (
            _pool_client(psycopg, server.pgwire_port) as owner,
            _pool_client(psycopg, server.pgwire_port) as next_client,
            _pool_client(psycopg, server.pgwire_port) as extra,
            ThreadPoolExecutor(1) as worker,
        ):
            _wait_for_pool(
                server,
                connected_clients=3,
                transaction_capacity=1,
                transaction_slots_in_use=0,
            )
            owner.execute("SET application_name = 'owner'")
            owner.execute("PREPARE owned_plan AS SELECT 42")
            for boundary in ("COMMIT", "ROLLBACK"):
                owner.execute("BEGIN")
                owner.execute("SAVEPOINT hold")
                owner.execute("ROLLBACK TO hold")
                pending = worker.submit(next_client.execute, "BEGIN")
                _wait_for_pool(server, transaction_waiters=1, open_transactions=1)
                with pytest.raises(
                    psycopg.Error, match="wait queue is full"
                ) as rejected:
                    extra.execute("BEGIN")
                assert rejected.value.sqlstate == "53300"
                owner.execute(boundary)
                pending.result(timeout=5)
                next_client.execute("COMMIT")
                assert owner.execute("SHOW application_name").fetchone() == ("owner",)
                assert owner.execute("EXECUTE owned_plan").fetchone() == (42,)
                assert next_client.execute("SHOW application_name").fetchone() != (
                    "owner",
                )
                _wait_for_pool(
                    server, transaction_waiters=0, transaction_slots_in_use=0
                )

            owner.execute("BEGIN")
            with pytest.raises(psycopg.Error):
                owner.execute("SELECT * FROM missing_pool_test_table")
            pending = worker.submit(next_client.execute, "BEGIN")
            _wait_for_pool(server, transaction_waiters=1, open_transactions=1)
            next_client.cancel()
            with pytest.raises(psycopg.errors.QueryCanceled):
                pending.result(timeout=5)
            _wait_for_pool(server, transaction_waiters=0, transaction_slots_in_use=1)
            with pytest.raises(
                psycopg.errors.QueryCanceled, match="waiting for a pgwire listener"
            ):
                next_client.execute("BEGIN")
            pending = worker.submit(next_client.execute, "BEGIN")
            _wait_for_pool(server, transaction_waiters=1)
            owner.close()
            pending.result(timeout=5)
            next_client.execute("ROLLBACK")
            _wait_for_pool(
                server,
                connected_clients=2,
                transaction_slots_in_use=0,
                transaction_waiters=0,
                transaction_rejections_total=2,
                transaction_wait_timeouts_total=1,
            )
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_pgwire_idle_transaction_expiry_hands_off_after_rollback():
    psycopg = pytest.importorskip("psycopg")
    server = harness.StandaloneAntflyServer(
        harness.resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
        ),
        "127.0.0.1",
        0,
        pgwire_options={"max_transactions": 1, "idle_transaction_timeout_ms": 1000},
    )
    try:
        with (
            _pool_client(psycopg, server.pgwire_port) as peer,
            _pool_client(psycopg, server.pgwire_port) as idle,
        ):
            peer.execute("CREATE TABLE expiry (id TEXT PRIMARY KEY)")
            for fail in (False, True):
                with _pool_client(psycopg, server.pgwire_port) as owner:
                    owner.execute("BEGIN")
                    owner.execute("INSERT INTO expiry (id) VALUES ('pending')")
                    if fail:
                        with pytest.raises(psycopg.Error):
                            owner.execute("SELECT * FROM missing_expiry_table")
                    # This statement needs the only slot. It can return only
                    # after the idle owner's transaction has been cleaned up.
                    assert peer.execute("SELECT id FROM expiry").fetchall() == []
                    with pytest.raises(psycopg.OperationalError):
                        owner.execute("SELECT 1")
                assert idle.execute("SELECT 1").fetchone() == (1,)
    finally:
        server.stop()


def _check_no_queue_handoff(psycopg, port):
    with _pool_client(psycopg, port) as owner, _pool_client(psycopg, port) as peer:
        owner.execute("BEGIN")
        with pytest.raises(psycopg.Error, match="wait queue is full") as full:
            peer.execute("BEGIN")
        assert full.value.sqlstate == "53300"
        owner.execute("ROLLBACK")
        peer.execute("BEGIN")
        peer.execute("COMMIT")


@pytest.mark.e2e_resource("antfly_process")
def test_pgwire_transaction_pool_data_node():
    psycopg = pytest.importorskip("psycopg")
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StatefulAntflyServer(
        binary,
        "127.0.0.1",
        0,
        auth_enabled=True,
        data_config={
            "pgwire": {
                "enabled": True,
                "bind_port": 0,
                "max_transactions": 1,
                "max_transaction_waiters": 0,
            }
        },
    )
    try:
        _check_no_queue_handoff(psycopg, server.pgwire_port)
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_pgwire_transaction_pool_defaults():
    psycopg = pytest.importorskip("psycopg")
    server = harness.StandaloneAntflyServer(
        harness.resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
        ),
        "127.0.0.1",
        0,
        pgwire=True,
        metrics=True,
    )
    try:
        with ExitStack() as clients:
            sessions = [
                clients.enter_context(_pool_client(psycopg, server.pgwire_port))
                for _ in range(12)
            ]
            _wait_for_pool(
                server,
                connected_clients=12,
                transaction_capacity=8,
                transaction_slots_in_use=0,
            )
            for session in sessions[:8]:
                session.execute("BEGIN")
            with pytest.raises(
                psycopg.errors.QueryCanceled, match="waiting for a pgwire listener"
            ):
                sessions[-1].execute("BEGIN")
            _wait_for_pool(
                server, open_transactions=8, transaction_wait_timeouts_total=1
            )
            sessions[0].execute("ROLLBACK")
            sessions[-1].execute("BEGIN")
            _wait_for_pool(
                server, connected_clients=12, transaction_waiters=0, open_transactions=8
            )
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_pgwire_transaction_pool_serverless_gateway(monkeypatch, tmp_path):
    from test_secrets import TableObjectStorage

    psycopg = pytest.importorskip("psycopg")
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    monkeypatch.setenv("ANTFLY_SQL_STATE_URI", (tmp_path / "state").as_uri())
    monkeypatch.setenv("ANTFLY_SQL_EXCHANGE_URI", (tmp_path / "exchange").as_uri())
    monkeypatch.setenv("ANTFLY_SQL_SERVICE_SECRET", secrets.token_hex(32))
    monkeypatch.setenv("ANTFLY_SQL_SERVICE_ISSUER", "pooling-test")
    with ExitStack() as stack:
        artifacts = TableObjectStorage()
        stack.callback(artifacts.close)
        location = {"connection": "artifacts", "bucket": "tables"}
        config = tmp_path / "serverless.json"
        config.write_text(
            json.dumps(
                {
                    "deployment_mode": "serverless",
                    "storage": {
                        "engine": "object",
                        "object": location,
                        "artifacts": location,
                    },
                    "connections": {
                        "artifacts": {
                            "kind": "external_io",
                            "capabilities": ["storage.primary"],
                            "external_io": {
                                "protocol": "s3",
                                "addressing_style": "path",
                                "endpoint": artifacts.endpoint,
                                "use_ssl": False,
                                "region": "us-east-1",
                                "buckets": ["tables"],
                                "credentials": {
                                    "source": "static",
                                    "access_key_id": "test",
                                    "secret_access_key": "test",
                                },
                            },
                        }
                    },
                }
            )
        )
        worker = harness.AntflyServer(
            binary, "127.0.0.1", 0, config_path=config, sql_worker=True
        )
        stack.callback(worker.stop)
        monkeypatch.setenv("ANTFLY_SQL_QUERY_WORKERS", json.dumps([worker.url]))
        requests.get(f"{worker.url}/readyz/sql", timeout=5).raise_for_status()
        gateway = harness.StandaloneAntflyServer(
            binary,
            "127.0.0.1",
            0,
            pgwire_options={"max_transactions": 1, "max_transaction_waiters": 0},
        )
        stack.callback(gateway.stop)
        _check_no_queue_handoff(psycopg, gateway.pgwire_port)
