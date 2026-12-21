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

"""Kill elected processes in a private loopback Raft cluster with durable roots."""

import base64
import hashlib
import json
import os
import re
import secrets
import shutil
import socket
import struct
import subprocess
import time
from collections import Counter
from contextlib import ExitStack, contextmanager
from pathlib import Path

import pytest
import requests
from conftest import (
    ANTFLY_PUBLIC_API_ROOT,
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    antfly_public_api_url,
    internal_service_headers,
    resolve_binary_path,
)
from e2e_scheduler import e2e_resource
from encrypted_volumes import record_volume_evidence
from helpers import wait_until
from process_lifecycle import stop_processes
from tenant_capacity import (
    correlate_host_events,
    measure,
    observe_outage,
    outage_placement,
    placement_report,
    probe_outage_endpoint,
    qualify,
    retryable_snapshot_conflict,
    row_label,
    signed_headers,
)
from tenant_capacity import encode as _encode
from tenant_raft_links import raft_links
from test_backup_restore import (
    BACKUP_CONNECTION,
    PgwireBackupCluster,
    ThreeByThreeBackupCluster,
    _create_cluster_table_when_admitted,
    _file_location,
    _lookup_doc_from_url,
    _seed_cluster_docs_when_writable,
)


class TenantCluster(ThreeByThreeBackupCluster):
    auth_enabled = True

    def _data_command(self, index):
        return [*super()._data_command(index), "--auth", "true"]


class PartitionCluster(TenantCluster):
    def __init__(self, binary, stack, *, metadata):
        self.stack = stack
        self.metadata_fault = metadata
        super().__init__(binary)

    def _start(self):
        ports = (
            self.metadata_raft_ports if self.metadata_fault else self.data_raft_ports
        )
        self.links = self.stack.enter_context(
            raft_links(ports, directed=self.metadata_fault)
        )
        super()._start()

    def _metadata_command(self, node_id, *, recover=False):
        cmd = super()._metadata_command(node_id, recover=recover)
        if not self.metadata_fault:
            return cmd
        config = json.loads(self.config_path.read_text())
        config["metadata"]["raft_urls"].update(self.links.urls[node_id])
        path = self.root / f"voter-{node_id}.json"
        path.write_text(json.dumps(config))
        cmd[cmd.index("--config") + 1] = str(path)
        return cmd

    def _data_command(self, index):
        cmd = super()._data_command(index)
        if not self.metadata_fault:
            cmd.extend(["--raft-advertise-url", self.links.urls[0][str(index + 1)]])
        return cmd


@pytest.fixture
@e2e_resource("antfly_process")
def tenant_cluster(request, monkeypatch):
    with _tenant_cluster(request, monkeypatch) as cluster:
        yield cluster


@pytest.fixture
@e2e_resource("antfly_process")
def recovery_cluster(request, monkeypatch):
    # The source has to be completely gone before starting the destination.
    return lambda: _tenant_cluster(request, monkeypatch)


@contextmanager
def _tenant_cluster(request, monkeypatch, *, encrypted_root=None):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if getattr(request, "param", None) == "rolling":
        previous = os.getenv("ANTFLY_TENANT_PREVIOUS_BIN")
        if not previous:
            pytest.skip(
                "supply the preceding Antfly binary for rolling upgrade coverage"
            )
        before = resolve_binary_path(previous)
        assert Path(before).is_file() and not Path(before).samefile(binary)
        binary = before
    if not Path(binary).is_file():
        pytest.skip("build antfly for the six-process tenant test")
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secrets.token_hex(32))
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", "tenant-e2e")
    mode = getattr(request, "param", None)
    if encrypted_root is not None:
        assert mode is None
        cluster = TenantCluster(
            binary,
            root_parent=encrypted_root,
            protect_primary=True,
            protect_raft_transfer=True,
            protect_raft_wal=True,
        )
    elif mode in ("pgwire", "pgwire-rw"):
        cluster = PgwireBackupCluster(binary, {})
        cluster.writable = mode == "pgwire-rw"
    elif mode in ("metadata-partition", "data-partition"):
        stack = ExitStack()
        request.addfinalizer(stack.close)
        cluster = PartitionCluster(binary, stack, metadata=mode == "metadata-partition")
    else:
        cluster = TenantCluster(binary)
    try:
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
        if report and report.failed:
            for line in cluster.debug_logs().splitlines():
                if "SQL execution internal failure err=" in line:
                    print("SQL execution failure", line.split("err=")[-1].split()[0])
                if "pgwire statement failed internally err=" in line:
                    print("pgwire statement failure", line.split("err=")[-1].split()[0])
        cluster.stop(test_failed=bool(report and report.failed))


def _headers(tenant, table="tenant_reference"):
    return signed_headers(
        tenant,
        table,
        "tenant-e2e",
        os.environ["ANTFLY_TRUSTED_PRINCIPAL_SECRET"].encode(),
    )


def _stop(cluster, metadata, index):
    proc = (cluster.metadata_procs if metadata else cluster.data_procs)[index]
    assert proc.poll() is None
    proc.kill()
    proc.wait(timeout=10)


def test_tenant_quota_process_loss(tenant_cluster):
    c = tenant_cluster
    key = "v1/" + _encode(b"alpha") + "/" + _encode(b"trusted:tenant-e2e:reader")
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            c, admin, "tenant_grants", {"num_shards": 1}
        )
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {key: {"enabled": True, "revision": 1, "audience_id": "red"}},
        )
    table_id = c.table_ids["tenant_grants"]
    # Pin the real table identity before starting any tenant traffic.
    config = json.loads(c.config_path.read_text())
    config["enable_auth"] = True
    config["tenant_isolation"] = {
        "tables": [],
        "grants_table_id": table_id,
        "cluster_quota": {
            "concurrent": 1,
            "lease_ms": 60000,
            "requests_per_minute": 60,
        },
    }
    c.config_path.write_text(json.dumps(config))
    for metadata in (False, True):
        for index in range(3):
            _stop(c, metadata, index)
            c.restart_crashed_node(metadata=metadata, index=index)
            assert c.metadata_stable_leader_id(timeout_s=30)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    urls = [
        antfly_public_api_url(url, root=ANTFLY_PUBLIC_API_ROOT)
        for url in c.metadata_admin_urls
    ]

    observed_version = None

    def verify(index):
        nonlocal observed_version

        # No tables are classified for tenant reads. A constant SELECT
        # exercises admission and result release without exposing the ledger.
        def probe(tenant):
            return requests.post(
                urls[index] + "/sql",
                headers=_headers(tenant),
                json={"statement": "SELECT 1 AS ok"},
                timeout=15,
            )

        before = time.monotonic()
        while True:
            response = probe("alpha")
            if response.status_code == 200:
                break
            assert response.status_code == 503 and time.monotonic() - before < 30, (
                response.status_code,
                response.text[:400],
            )
            time.sleep(0.2)
        assert response.json()["rows"] == [["1"]], response.text[:400]
        hidden = probe("beta")
        assert hidden.status_code == 403 and "rows" not in hidden.json(), hidden.text[
            :400
        ]

        # Verify the reservation actually committed, and its slot was
        # released through the elected group, independently of the SQL result.
        ledger = requests.get(
            c.metadata_public_urls[index]
            + "/tables/tenant_grants/documents/q1%2F"
            + _encode(b"alpha"),
            timeout=10,
        )
        assert ledger.status_code == 200, (ledger.status_code, ledger.text[:150])
        value = ledger.json()
        version = int(ledger.headers["X-Antfly-Version"])
        assert (
            version > 0
            and version != observed_version
            and value["requests"] >= 1
            and value["slots"] == []
        )
        observed_version = version

    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    group = next(
        int(row["group_id"])
        for row in c.metadata_snapshot(leader - 1)["ranges"]
        if int(row["table_id"]) == table_id
    )
    old = int(c.wait_for_group_leader(group)["leader_store_id"])
    verify(leader - 1)
    _stop(c, False, old - 4)

    def successor():
        return next(
            (
                int(s["leader_store_id"])
                for s in c.metadata_snapshot(leader - 1)["merged_group_statuses"]
                if int(s["group_id"]) == group
                and s["leader_known"]
                and int(s["leader_store_id"]) not in (old, 0)
            ),
            None,
        )

    new = wait_until(successor, timeout_s=60)
    assert new
    verify(leader - 1)
    c.restart_crashed_node(metadata=False, index=old - 4)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    _stop(c, True, leader - 1)
    next_leader = c.metadata_leader_id(timeout_s=45)
    assert next_leader and next_leader != leader
    verify(next_leader - 1)
    c.restart_crashed_node(metadata=True, index=leader - 1)
    assert c.metadata_stable_leader_id(timeout_s=45)
    c.assert_processes_alive()


def _install_tenant_policy(c, admin, table_id, column="tenant_id", table="tenant_docs"):
    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    base = c.metadata_admin_urls[leader - 1]

    def ddl(statement, *params):
        response = admin.post(
            base + ANTFLY_PUBLIC_API_ROOT + "/sql",
            json={"statement": statement, "parameters": list(params)},
            timeout=30,
        )
        assert response.status_code in (200, 202), (
            response.status_code,
            response.text[:500],
        )

    ddl(
        f"CREATE POLICY app_access ON {table} AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)"
    )
    test = {"term": {column: {"$auth": "metadata.tenant_id"}}}
    ddl(
        "CREATE TENANT POLICY $1 ON $2",
        {
            "name": "tenant_boundary",
            "mode": "restrictive",
            "operations": ["select", "insert", "update", "delete"],
            "using": test,
            "with_check": test,
        },
        table,
    )
    ddl(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")

    def serving():
        response = requests.post(
            base + "/internal/v1/system-catalog",
            json={"policy_publication_status": table_id},
            headers={
                **internal_service_headers(),
                "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            },
            timeout=6,
        )
        # Poll only the read-only publication status within the existing
        # deadline. Never replay policy DDL or accept an unconfirmed pin.
        if response.status_code == 503 and response.text.strip() == "DeadlineExceeded":
            return None
        assert response.ok, (response.status_code, response.text[:200])
        stamp = response.json()
        if stamp and stamp["phase"] == "active" and int(stamp["table_id"]) == table_id:
            return {
                "table_id": table_id,
                "tenant_keys": True,
                "policy_generation": int(stamp["generation"]),
                "catalog_epoch": int(stamp["catalog_epoch"]),
            }

    pin = wait_until(serving, timeout_s=60)
    assert pin
    return pin


def _install_document_cluster(
    c,
    n,
    *,
    documents=False,
    indexed_writes=False,
    delegated=False,
    delivery=False,
    recovery=False,
    native=False,
    transaction_tables=(),
    transaction_limits=None,
    rows_per_tenant=1,
    seed_extra=None,
    storage_mode="document",
    shards=1,
):
    column = "account" if documents else "tenant_id"
    schema = {
        "storage_mode": storage_mode,
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {
                        k: {"type": "string"} for k in (column, "label", "embedding")
                    },
                }
            }
        },
    }
    if storage_mode == "relational":
        schema["document_schemas"]["row"]["schema"].update(
            required=[column, "label", "embedding"], additionalProperties=False
        )
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            c, admin, "tenant_grants", {"num_shards": 1}
        )
        _create_cluster_table_when_admitted(
            c, admin, "tenant_docs", {"num_shards": shards, "schema": schema}
        )
        if indexed_writes:
            _create_cluster_table_when_admitted(
                c, admin, "tenant_copy", {"num_shards": 1, "schema": schema}
            )
        page = 250 // rows_per_tenant
        for offset in range(0, n, page):
            grants = {}
            docs = {}
            for i in range(offset, min(n, offset + page)):
                tenant = f"t{i}"
                encoded = _encode(tenant.encode())
                for number in range(rows_per_tenant):
                    key = "a" if number == 0 else f"a{number}"
                    docs[_native_key(tenant, key)] = {
                        column: tenant,
                        "label": row_label(tenant, number),
                        "embedding": "[1,0]",
                    }
                grants[f"v1/{encoded}/" + _encode(b"trusted:tenant-e2e:reader")] = {
                    "enabled": True,
                    "revision": 1,
                    "audience_id": "red",
                    **({"export_rows": True} if delivery and i == 0 else {}),
                }
            for table, data in (("tenant_docs", docs), ("tenant_grants", grants)):
                _seed_cluster_docs_when_writable(c, admin, table, data, timeout_s=60)
        if seed_extra:
            seed_extra(c, admin)
        pin = _install_tenant_policy(c, admin, c.table_ids["tenant_docs"], column)
        if storage_mode == "relational":
            pin["native_sql_writes"] = True
        if documents:
            pin.update(
                tenant_column=column,
                document_api=True,
                document_writes=True,
                durable_changes=True,
                sql_writes=indexed_writes,
                sql_set_writes=indexed_writes,
                server_jobs=indexed_writes,
                search_index=indexed_writes,
                follow_policy=True,
            )
        tables = [pin]
        if delivery:
            pin.update(
                export_rows=True,
                raw_changes=True,
                wasm_jobs=True,
                server_jobs=True,
                sql_writes=True,
                sql_set_writes=True,
            )
        if recovery:
            pin.update(native_jobs=True, sql_transactions=True)
            _create_cluster_table_when_admitted(
                c, admin, "tenant_restore", {"num_shards": 1, "schema": schema}
            )
            restored = _install_tenant_policy(
                c, admin, c.table_ids["tenant_restore"], column, "tenant_restore"
            )
            tables.append({**pin, **restored, "restore_rows": True})
        for index, name in enumerate(transaction_tables, 1):
            if len(transaction_tables) > 7 and index % 8 == 0:
                print("tenant_transaction_install", index, name, flush=True)
            _create_cluster_table_when_admitted(
                c, admin, name, {"num_shards": 1, "schema": schema}, timeout_s=90
            )
            target = _install_tenant_policy(c, admin, c.table_ids[name], column, name)
            tables.append({**pin, **target})
        if native:
            for name, mode in (
                ("native_docs", "document"),
                ("native_rows", "relational"),
                ("legacy_rows", "relational"),
                ("global_unique", "relational"),
            ):
                scoped = name != "legacy_rows"
                shape = json.loads(json.dumps(schema))
                shape["storage_mode"] = mode
                if name in ("native_rows", "global_unique"):
                    fields = (
                        ["account", "label"] if name == "native_rows" else ["label"]
                    )
                    shape["unique_constraints"] = [
                        {"name": f"{name}_label", "columns": fields}
                    ]
                shape["document_schemas"]["row"]["schema"].update(
                    required=["account", "label", "embedding"],
                    additionalProperties=False,
                )
                _create_cluster_table_when_admitted(
                    c, admin, name, {"num_shards": 1, "schema": shape}
                )
                _seed_cluster_docs_when_writable(
                    c,
                    admin,
                    name,
                    {
                        (_native_key("t1", "same") if scoped else "foreign-key"): {
                            "account": "t1",
                            "label": "hidden",
                            "embedding": "[1,0]",
                        },
                        (_native_key("t0", "old") if scoped else "old-key"): {
                            "account": "t0",
                            "label": "visible",
                            "embedding": "[1,0]",
                        },
                    },
                )
                target = _install_tenant_policy(
                    c, admin, c.table_ids[name], column, name
                )
                tables.append(
                    {
                        **target,
                        "tenant_column": column,
                        "tenant_keys": scoped,
                        "allow_global_conflicts": not scoped,
                        "native_sql_writes": True,
                    }
                )
        if indexed_writes:
            target = _install_tenant_policy(
                c, admin, c.table_ids["tenant_copy"], column, "tenant_copy"
            )
            tables.append({**pin, **target, "replica_source": pin["table_id"]})
            if delegated:
                tables[-1]["replica_principal"] = "basic:profile-writer"
    return _activate_tenant_tables(
        c,
        tables,
        transaction_limits,
        max_concurrent_requests=1 if indexed_writes else 8,
    )


def _activate_tenant_tables(
    c, tables, transaction_limits=None, *, max_concurrent_requests=8
):
    config = json.loads(c.config_path.read_text())
    if isinstance(c, PgwireBackupCluster):
        config.pop("enable_auth", None)
    else:
        config["enable_auth"] = True
    config["tenant_isolation"] = {
        "tables": tables,
        "gateway_sql_writes": isinstance(c, PgwireBackupCluster)
        and any(t.get("sql_set_writes") for t in tables),
        "grants_table_id": c.table_ids["tenant_grants"],
        "max_concurrent_requests": max_concurrent_requests,
        "pgwire_reads": isinstance(c, PgwireBackupCluster),
        "pgwire_sessions": isinstance(c, PgwireBackupCluster),
        "pgwire_writes": isinstance(c, PgwireBackupCluster)
        and any(t.get("native_sql_writes") or t.get("sql_set_writes") for t in tables),
    }
    if getattr(c, "tools", False):
        config["tenant_isolation"]["tenant_tools"] = True
    if getattr(c, "writable", False):
        config["tenant_isolation"]["pgwire_transactions"] = True
        for table in tables:
            if (
                table.get("tenant_keys")
                and not table.get("replica_source")
                and (table.get("native_sql_writes") or table.get("sql_set_writes"))
            ):
                table["sql_transactions"] = True
    if transaction_limits:
        config["tenant_isolation"]["transaction_limits"] = transaction_limits
    c.config_path.write_text(json.dumps(config))
    if isinstance(c, PgwireBackupCluster):
        for path in c.data_configs:
            pgwire = json.loads(path.read_text())["pgwire"]
            path.write_text(json.dumps({**config, "pgwire": pgwire}))
    for metadata in (False, True):
        for index in range(3):
            _stop(c, metadata, index)
            c.restart_crashed_node(metadata=metadata, index=index)
            assert c.metadata_stable_leader_id(timeout_s=30)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    return [url + ANTFLY_PUBLIC_API_ROOT for url in c.metadata_admin_urls]


@pytest.mark.parametrize("tenant_cluster", ["pgwire"], indirect=True)
def test_tenant_pgwire_delivery(tenant_cluster):
    psycopg = pytest.importorskip("psycopg")
    c = tenant_cluster
    _install_document_cluster(c, 3, documents=True)
    query = "SELECT account, label FROM tenant_docs"
    with psycopg.connect(
        host="127.0.0.1",
        port=c.pgwire_ports[0],
        dbname="default",
        user="__antfly_trusted_principal__",
        password=_headers("t0", "tenant_docs")["X-Antfly-Trusted-Principal"],
        autocommit=True,
        connect_timeout=10,
    ) as conn:
        assert conn.execute(query, prepare=True).fetchall() == [("t0", "t0")]
        with pytest.raises(psycopg.Error):
            conn.execute("DELETE FROM tenant_docs")
        assert conn.execute(query, prepare=True).fetchall() == [("t0", "t0")]
        with pytest.raises(psycopg.Error):
            conn.execute("BEGIN READ WRITE")
        conn.execute("BEGIN READ ONLY")
        assert conn.execute(query, prepare=True).fetchall() == [("t0", "t0")]
        conn.execute("DECLARE scoped CURSOR FOR " + query)
        assert conn.execute("FETCH 1 FROM scoped").fetchall() == [("t0", "t0")]
        conn.execute("COMMIT")
        conn.execute("BEGIN")
        with pytest.raises(psycopg.Error):
            conn.execute("DELETE FROM tenant_docs")
        conn.execute("ROLLBACK")
        # Replacing even a still-enabled grant invalidates a live block.
        conn.execute("BEGIN READ ONLY")
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            grant = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
            _seed_cluster_docs_when_writable(
                c,
                admin,
                "tenant_grants",
                {grant: {"enabled": True, "revision": 1, "audience_id": "red"}},
            )
        with pytest.raises(psycopg.Error):
            conn.execute(query, prepare=True).fetchall()
        conn.execute("ROLLBACK")
        assert conn.execute(query, prepare=True).fetchall() == [("t0", "t0")]
        conn.execute("BEGIN READ ONLY")
        conn.execute("DECLARE pending CURSOR FOR " + query)
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            _seed_cluster_docs_when_writable(
                c,
                admin,
                "tenant_grants",
                {grant: {"enabled": False, "revision": 1, "audience_id": "red"}},
            )
        with pytest.raises(psycopg.Error):
            conn.execute("FETCH 1 FROM pending").fetchall()
        conn.execute("ROLLBACK")
        with pytest.raises(psycopg.Error):
            conn.execute(query, prepare=True).fetchall()
    c.assert_processes_alive()


@pytest.mark.parametrize("delegated", [False, True])
def test_tenant_document_write_delivery(tenant_cluster, delegated):
    c = tenant_cluster
    endpoints = _install_document_cluster(
        c, 3, documents=True, indexed_writes=True, delegated=delegated
    )
    base = endpoints[0]
    password = secrets.token_urlsafe(24)
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def provision(name, replicate):
            response = admin.post(
                c.metadata_admin_urls[0] + "/auth/v1/users/" + name,
                json={
                    "password": password,
                    "metadata": {"tenant_id": "t0", "auth_revision": 1},
                    "initial_policies": [
                        {"resource": table, "resource_type": "table", "type": op}
                        for table in ("tenant_docs", "tenant_copy")
                        for op in ("read", "write")
                    ],
                },
                timeout=15,
            )
            assert response.status_code == 201, (
                response.status_code,
                response.text[:150],
            )
            grant_key = f"v1/{_encode(b't0')}/{_encode(('basic:' + name).encode())}"
            _seed_cluster_docs_when_writable(
                c,
                admin,
                "tenant_grants",
                {
                    grant_key: {
                        "enabled": True,
                        "revision": 1,
                        "audience_id": "red",
                        "replicate": replicate,
                    }
                },
            )
            return grant_key

        grant = provision("profile-writer", not delegated)
        if delegated:
            provision("profile-other", True)

    def write(statement, params):
        response = requests.post(
            base + "/sql",
            auth=("profile-writer", password),
            json={"statement": statement, "parameters": params},
            timeout=20,
        )
        assert response.status_code == 200, (
            response.status_code,
            response.text[:250],
            [line for line in c.debug_logs().splitlines() if "tenant document" in line][
                -2:
            ],
        )
        assert response.json()["rows_affected"] == 1
        assert response.json()["mutation_outcome"] == "committed"

    def poll(endpoint, opts):
        response = requests.post(
            endpoint + "/sql",
            headers=_headers("t0", "tenant_docs"),
            json={
                "statement": "POLL TENANT CHANGES $1 ON $2",
                "parameters": [opts, "tenant_docs"],
            },
            timeout=20,
        )
        assert response.status_code == 200, (response.status_code, response.text[:250])
        return json.loads(response.json()["rows"][0][0])

    key = f"t/{_encode(b't0')}/Yg"
    write(
        "INSERT INTO tenant_docs (_id,account,label,embedding) VALUES ($1,$2,$3,$4)",
        [key, "t0", "created", "[1,0]"],
    )
    write("UPDATE tenant_docs SET label = $1 WHERE _id = $2", ["renamed", key])
    job = {"job": 1, "images": True}
    page = poll(endpoints[1], job)
    assert page["cursor"] == 2
    assert len(bytes.fromhex(page["scope"])) == 32
    assert [event["documents"][key]["label"] for event in page["events"]] == [
        "renamed",
        "renamed",
    ]
    assert (
        poll(
            endpoints[2],
            {**job, "ack": {"scope": page["scope"], "from": 0, "through": 2}},
        )["events"]
        == []
    )
    assert poll(endpoints[1], job)["events"] == []
    query = {"indexed": True, "text": "renamed", "vector": [1, 0], "fields": ["label"]}
    response = requests.post(
        endpoints[2] + "/tables/tenant_docs/query",
        headers=_headers("t0", "tenant_docs"),
        json=query,
        timeout=20,
    )
    assert response.status_code == 200, (response.status_code, response.text[:250])
    assert [hit["_id"] for hit in response.json()["responses"][0]["hits"]["hits"]] == [
        key
    ]
    write("DELETE FROM tenant_docs WHERE _id = $1", [key])
    removed = poll(endpoints[2], job)
    assert removed["cursor"] == 3
    assert removed["events"] == [
        {"sequence": 3, "keys": [], "invalidate": True, "documents": {}}
    ]
    original = f"t/{_encode(b't0')}/YQ"
    write("INDEX TENANT DOCUMENTS $1 ON $2", [{"keys": [original]}, "tenant_docs"])
    result = requests.post(
        endpoints[1] + "/tables/tenant_docs/query",
        headers=_headers("t0", "tenant_docs"),
        json={"indexed": True, "text": "t0"},
        timeout=20,
    )
    assert result.status_code == 200, (result.status_code, result.text[:250])
    assert [hit["_id"] for hit in result.json()["responses"][0]["hits"]["hits"]] == [
        original
    ]

    def sql(statement, params, expected=200, user="profile-writer"):
        response = requests.post(
            base + "/sql",
            auth=(user, password),
            json={"statement": statement, "parameters": params},
            timeout=30,
        )
        assert response.status_code == expected, (
            statement,
            response.status_code,
            response.text[:300],
            [
                line
                for line in c.debug_logs().splitlines()
                if "tenant job" in line or "tenant document" in line
            ][-4:],
        )
        return response.json()

    def work(statement, data, table="tenant_docs"):
        return json.loads(sql(statement + " $1 ON $2", [data, table])["rows"][0][0])

    def advance(cutover=False):
        return work(
            "CUTOVER TENANT REPLICA" if cutover else "SYNC TENANT REPLICA",
            {"source": "tenant_docs", "limit": 1},
            "tenant_copy",
        )

    def rows(table):
        return sorted(sql(f"SELECT label FROM {table}", [])["rows"])

    key2 = f"t/{_encode(b't0')}/Yw"
    first = sql(
        "INSERT INTO tenant_docs (_id,account,label,embedding) VALUES ($1,'t0','a','[1,0]'),($2,'t0','b','[0,1]') RETURNING label",
        [key, key2],
    )
    assert sorted(first["rows"]) == [["a"], ["b"]]
    sql("UPDATE tenant_docs SET account='t1' WHERE label='a' RETURNING label", [], 403)
    assert rows("tenant_docs") == [["a"], ["b"], ["t0"]]
    sql(
        "INSERT INTO tenant_copy (_id,account,label) VALUES ($1,'t0','forbidden')",
        [key],
        403,
    )
    sql("SYNC TENANT REPLICA $1 ON $2", [{"source": "tenant_copy"}, "tenant_copy"], 403)
    if delegated:
        # A wider grant on the same tenant cannot override a configured pin.
        assert sql("SELECT label FROM tenant_docs", [], user="profile-other")["rows"]
        sql(
            "SYNC TENANT REPLICA $1 ON $2",
            [{"source": "tenant_docs"}, "tenant_copy"],
            403,
            user="profile-other",
        )
    assert advance()["status"] == "copying"
    job_id = {"id": "change-labels"}
    task = {
        **job_id,
        "statement": "UPDATE tenant_docs SET label=upper(label) WHERE label=$1",
        "parameters": ["t0"],
    }
    assert work("SUBMIT TENANT JOB", task)["status"] == "pending"

    def done(job=job_id, expected="completed", table="tenant_docs"):
        # The worker can occupy the sole tenant admission slot.
        response = requests.post(
            base + "/sql",
            auth=("profile-writer", password),
            json={
                "statement": "TENANT JOB STATUS $1 ON $2",
                "parameters": [job, table],
            },
            timeout=20,
        )
        if response.status_code == 429:
            return None
        assert response.status_code == 200, response.text[:250]
        status = json.loads(response.json()["rows"][0][0])
        assert status["status"] in ("pending", expected), status
        return status if status["status"] == expected else None

    assert wait_until(done, timeout_s=45)["rows_affected"] == 1
    sql("SUBMIT TENANT JOB $1 ON $2", [task, "tenant_docs"], 409)
    assert work("CANCEL TENANT JOB", job_id)["status"] == "completed"
    assert rows("tenant_docs") == [["T0"], ["a"], ["b"]]
    for _ in range(12):
        if advance()["status"] == "caught_up":
            break
    else:
        raise AssertionError("replication failed to catch up")
    assert rows("tenant_copy") == rows("tenant_docs")

    def submit(name, spec, table="tenant_docs"):
        job = {"id": name}
        assert work("SUBMIT TENANT JOB", {**job, **spec}, table)["status"] == "pending"
        return job

    if not delegated:

        def changes(options):
            return work("POLL TENANT CHANGES", options)

        start = changes({})["cursor"]
        values = ",".join(
            f"('t/{_encode(b't0')}/{_encode(f'bulk{i}'.encode())}', 't0', 'bulk', '[1,0]')"
            for i in range(129)
        )
        result = sql(
            "INSERT INTO tenant_docs (_id,account,label,embedding) VALUES " + values, []
        )
        assert result["rows_affected"] == 129
        inserted = changes({"after": start, "limit": 2})
        assert inserted["cursor"] == start + 2
        assert [len(event["keys"]) for event in inserted["events"]] == [128, 1]
        assert (
            len({key for event in inserted["events"] for key in event["keys"]}) == 129
        )
        assert (
            sql("DELETE FROM tenant_docs WHERE label='bulk'", [])["rows_affected"]
            == 129
        )
        removed = changes({"after": inserted["cursor"], "limit": 2})
        assert removed["cursor"] == start + 4
        assert all(
            event["invalidate"] and not event["keys"] for event in removed["events"]
        )

    refresh = submit("refresh", {"task": "index", "keys": [original]})
    assert wait_until(lambda: done(refresh), timeout_s=45)["rows_affected"] == 1
    statement = "UPDATE tenant_docs AS d SET label = upper(s.label) FROM tenant_copy AS s WHERE d._id=s._id AND s.label='a'"
    missing = submit("undeclared", {"statement": statement})
    assert (
        wait_until(lambda: done(missing, "failed"), timeout_s=45)["rows_affected"] == 0
    )
    assert rows("tenant_docs") == [["T0"], ["a"], ["b"]]
    joined = submit("joined", {"statement": statement, "read_tables": ["tenant_copy"]})
    assert wait_until(lambda: done(joined), timeout_s=45)["rows_affected"] == 1
    assert sql(
        statement.replace("'a'", "'b'") + " RETURNING d.label",
        [],
    )["rows"] == [["B"]]

    def replica_job(task):
        return submit(task, {"task": task, "source": "tenant_docs"}, "tenant_copy")

    def copied(expected):
        # Observe only the target. Job status could itself schedule a retry.
        response = requests.post(
            base + "/sql",
            auth=("profile-writer", password),
            json={"statement": "SELECT label FROM tenant_copy"},
            timeout=20,
        )
        if response.status_code in (429, 503):
            return False
        assert response.status_code == 200, response.text[:250]
        return sorted(response.json()["rows"]) == expected

    once = replica_job("sync")
    assert wait_until(lambda: copied([["A"], ["B"], ["T0"]]), timeout_s=60), [
        line for line in c.debug_logs().splitlines() if "tenant job" in line
    ][-6:]
    assert (
        wait_until(lambda: done(once, table="tenant_copy"), timeout_s=45)[
            "rows_affected"
        ]
        >= 2
    )
    follow = replica_job("replicate")
    if delegated:
        # No status call or client resubmission after losing the submitting process.
        _stop(c, True, 0)
        c.restart_crashed_node(metadata=True, index=0)
        assert c.metadata_stable_leader_id(timeout_s=30)
        assert wait_until(c.all_data_nodes_registered, timeout_s=45)
        assert wait_until(lambda: copied([["A"], ["B"], ["T0"]]), timeout_s=45)

    def retry_busy(statement, data, table):
        response = requests.post(
            base + "/sql",
            auth=("profile-writer", password),
            json={
                "statement": statement,
                "parameters": data if table is None else [data, table],
            },
            timeout=20,
        )
        if response.status_code in (429, 409):
            return None
        assert response.status_code == 200, response.text[:250]
        return response.json()

    assert (
        wait_until(
            lambda: retry_busy("DELETE FROM tenant_docs WHERE _id=$1", [key], None),
            timeout_s=45,
        )["rows_affected"]
        == 1
    )
    assert wait_until(lambda: copied([["B"], ["T0"]]), timeout_s=60)
    canceled = wait_until(
        lambda: retry_busy("CANCEL TENANT JOB $1 ON $2", follow, "tenant_copy"),
        timeout_s=45,
    )
    assert json.loads(canceled["rows"][0][0])["status"] == "canceled"
    handoff = replica_job("cutover")
    assert (
        wait_until(lambda: done(handoff, table="tenant_copy"), timeout_s=45)["task"]
        == "cutover"
    )
    assert advance(True)["status"] == "cutover"
    assert rows("tenant_copy") == [["B"], ["T0"]]
    sql("DELETE FROM tenant_docs WHERE _id=$1", [original], 403)
    write("DELETE FROM tenant_copy WHERE _id=$1", [original])
    assert rows("tenant_copy") == [["B"]]
    assert rows("tenant_docs") == [["B"], ["T0"]]
    # A replacement grant with the same auth_revision cannot resume the
    # old job. Only the operator pin can still authorize the replica.
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {grant: {"enabled": True, "revision": 1, "audience_id": "red"}},
        )
    sql("TENANT JOB STATUS $1 ON $2", [job_id, "tenant_docs"], 403)
    if delegated:
        assert advance()["status"] == "cutover"
    else:
        sql(
            "SYNC TENANT REPLICA $1 ON $2",
            [{"source": "tenant_docs"}, "tenant_copy"],
            403,
        )
    assert rows("tenant_copy") == [["B"]]
    c.assert_processes_alive()


def _tenant_worker(
    c, base, tables, *, replication=False, password=None, metadata_index=0
):
    password = password or secrets.token_urlsafe(24)
    username = "tenant-worker"
    key = f"v1/{_encode(b't0')}/{_encode(b'basic:tenant-worker')}"
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        # Data and metadata listeners have independent local account stores.
        ingresses = [c.metadata_admin_urls[metadata_index]]
        if isinstance(c, PgwireBackupCluster) or getattr(c, "tools", False):
            ingresses.append(c.data_urls[0])
        for ingress in ingresses:
            response = admin.post(
                ingress + "/auth/v1/users/" + username,
                json={
                    "password": password,
                    "metadata": {"tenant_id": "t0", "auth_revision": 1},
                    "initial_policies": [
                        {"resource": table, "resource_type": "table", "type": op}
                        for table in tables
                        for op in (
                            ("read", "write", "replicate")
                            if replication
                            else ("read", "write")
                        )
                    ],
                },
                timeout=15,
            )
            assert response.status_code == 201, response.text[:250]

    def grant(**fields):
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            _seed_cluster_docs_when_writable(
                c,
                admin,
                "tenant_grants",
                {key: {"enabled": True, "revision": 1, "audience_id": "red", **fields}},
            )

    def sql(statement, params=None, expected=200, *, limit=None):
        body = {"statement": statement, "parameters": params or []}
        if limit is not None:
            body["limit"] = limit
        response = requests.post(
            base + "/sql",
            auth=(username, password),
            json=body,
            timeout=30,
        )
        assert response.status_code == expected, (
            statement,
            response.status_code,
            response.text[:240],
            [
                line
                for line in c.debug_logs().splitlines()
                if "tenant document request unavailable" in line
                or "tenant job request" in line
            ][-4:],
        )
        return response.json()

    def command(name, data, expected=200, *, table="tenant_docs"):
        result = sql(name + " $1 ON $2", [data, table], expected)
        if expected == 200:
            return json.loads(result["rows"][0][0])

    return grant, sql, command


def _native_key(tenant, key):
    return f"t/{_encode(tenant.encode())}/{_encode(key.encode())}"


def test_tenant_tools(tenant_cluster):
    c = tenant_cluster
    c.tools = True
    base = _install_document_cluster(c, 2, documents=True)[0]
    password = secrets.token_urlsafe(24)
    grant, sql, _ = _tenant_worker(c, base, ["tenant_docs"], password=password)
    url = c.data_urls[0] + "/mcp/v1/tenant"
    auth = ("tenant-worker", password)
    own = _native_key("t0", "a")
    foreign = _native_key("t1", "a")

    def rpc(method, params=None, expected=200):
        data = {"jsonrpc": "2.0", "method": method, "params": params or {}}
        if not method.startswith("notifications/"):
            data["id"] = 7
        response = requests.post(url, auth=auth, json=data, timeout=30)
        assert response.status_code == expected, response.text[:150]
        assert response.headers["cache-control"] == "no-store"
        if expected == 200:
            assert response.json()["id"] == 7
            return response.json()

    def call(tool, **args):
        return rpc(
            "tools/call", {"name": tool, "arguments": {"table": "tenant_docs", **args}}
        )

    grant()
    rpc("tools/list", expected=403)
    grant(tenant_tools=True)
    assert (
        rpc("initialize", {"protocolVersion": "2025-06-18"})["result"][
            "protocolVersion"
        ]
        == "2025-06-18"
    )
    rpc("notifications/initialized", expected=202)
    assert [tool["name"] for tool in rpc("tools/list")["result"]["tools"]] == [
        "tenant_lookup",
        "tenant_query",
    ]
    assert call("tenant_batch", data={"deletes": [own]})["error"]["code"] == -32602
    assert call("tenant_lookup", key=own, tenant="t1")["error"]["code"] == -32602
    assert call("tenant_lookup", key=foreign)["result"]["isError"]
    assert call("tenant_lookup", key=own, table="tenant_grants")["result"]["isError"]
    assert (
        call("tenant_query", data={"fields": ["label"]})["result"]["isError"] is False
    )
    assert (
        requests.post(
            url.removesuffix("/tenant"), auth=auth, json={}, timeout=10
        ).status_code
        == 403
    )

    grant(tenant_tools=True, tenant_tool_writes=True)
    assert call("tenant_batch", data={"deletes": [foreign]})["result"]["isError"]
    new_key = _native_key("t0", "agent")
    row = {"account": "t0", "label": "created", "embedding": "[1,0]"}
    assert not call("tenant_batch", data={"inserts": {new_key: row}})["result"][
        "isError"
    ]
    assert sql("SELECT label FROM tenant_docs WHERE _id=$1", [new_key])["rows"] == [
        ["created"]
    ]

    # Exercise the worker and per-request agent adapter over real loopback
    # HTTP. Supply the caller via stdin to keep it out of process arguments.
    probe = """
        import worker, {tenantAgentTools} from "./tenant-tools.mjs";
        import {readFileSync} from "node:fs";
        const {url, token, key, foreign} = JSON.parse(readFileSync(0, "utf8"));
        const env = {ANTFLY: {fetch: r => fetch(new Request(url, r))}};
        const agent = tenantAgentTools(new Request(url, {headers: {authorization:token}}),
          {ANTFLY: {fetch: r => worker.fetch(r, env)}}, "tenant_docs");
        const row = await agent.lookup(key);
        await agent.lookup(foreign).then(() => {throw Error("foreign row")}, () => {});
        console.log(row.label);
    """
    token = "Basic " + base64.b64encode(":".join(auth).encode()).decode()
    worker_dir = (
        Path(__file__).resolve().parents[3] / "examples" / "cloudflare-serverless"
    )
    output = subprocess.run(
        ["node", "--input-type=module", "-e", probe],
        input=json.dumps(
            {"url": url, "token": token, "key": new_key, "foreign": foreign}
        ),
        check=False,
        text=True,
        capture_output=True,
        cwd=worker_dir,
        timeout=40,
    )
    assert output.returncode == 0, output.stderr[:300]
    assert output.stdout.strip() == "created"
    grant(tenant_tools=True)
    assert call("tenant_batch", data={"deletes": [new_key]})["error"]["code"] == -32602
    grant(enabled=False)
    rpc(
        "tools/call",
        {"name": "tenant_lookup", "arguments": {"table": "tenant_docs", "key": own}},
        403,
    )
    c.assert_processes_alive()


@pytest.mark.parametrize("tenant_cluster", ["pgwire-rw"], indirect=True)
def test_tenant_pgwire_transactions(tenant_cluster):
    psycopg = pytest.importorskip("psycopg")
    c = tenant_cluster
    base = _install_document_cluster(
        c, 2, documents=True, native=True, indexed_writes=True
    )[0]
    password = secrets.token_urlsafe(24)
    tables = ("tenant_docs", "native_docs", "native_rows")
    grant, sql, command = _tenant_worker(c, base, tables, password=password)
    key = _native_key("t0", "block")

    def committed(label):
        for table in tables:
            rows = sql(f"SELECT label FROM {table} WHERE _id=$1", [key])["rows"]
            assert rows == ([] if label is None else [[label]])

    grant()
    with psycopg.connect(
        host="127.0.0.1",
        port=c.pgwire_ports[0],
        dbname="default",
        user="tenant-worker",
        password=password,
        autocommit=True,
        connect_timeout=10,
    ) as conn:
        with pytest.raises(psycopg.Error):
            conn.execute("BEGIN READ WRITE")
        grant(sql_transactions=True)
        conn.execute("BEGIN READ WRITE")
        conn.execute(
            "UPDATE tenant_docs SET label='first' WHERE _id=%s",
            (_native_key("t0", "a"),),
        )
        conn.execute("COMMIT")
        assert sql(
            "SELECT label FROM tenant_docs WHERE _id=$1", [_native_key("t0", "a")]
        )["rows"] == [["first"]]
        start = command("POLL TENANT CHANGES", {})["cursor"]
        for end in ("ROLLBACK", "COMMIT"):
            conn.execute("BEGIN READ WRITE")
            for table in tables:
                conn.execute(
                    f"INSERT INTO {table} (_id,account,label,embedding) VALUES (%s,'t0','new','[1,0]')",
                    (key,),
                    prepare=True,
                )
                assert conn.execute(
                    f"UPDATE {table} SET label='final' WHERE _id=%s RETURNING label",
                    (key,),
                    prepare=True,
                ).fetchall() == [("final",)]
                assert conn.execute(
                    f"SELECT label FROM {table} WHERE _id=%s", (key,)
                ).fetchall() == [("final",)]
            committed(None)
            conn.execute(end)
            committed(None if end == "ROLLBACK" else "final")
            events = command("POLL TENANT CHANGES", {"after": start})["events"]
            # An insert followed by an update has only one final image.
            assert [event["keys"] for event in events] == (
                [] if end == "ROLLBACK" else [[key]]
            )

        conn.execute("BEGIN READ WRITE")
        conn.execute("DELETE FROM tenant_docs WHERE _id=%s", (key,))
        with pytest.raises(psycopg.Error):
            conn.execute("UPDATE native_rows SET account='t1' WHERE _id=%s", (key,))
        conn.execute("ROLLBACK")
        committed("final")

        conn.execute("BEGIN READ WRITE")
        for table in tables:
            conn.execute(f"DELETE FROM {table} WHERE _id=%s", (key,))
        grant(sql_transactions=True, raw_changes=True)
        with pytest.raises(psycopg.Error):
            conn.execute("COMMIT")
        conn.execute("ROLLBACK")
        committed("final")

        # Even a change to a different managed row advances the head used
        # by this block. Its staged native writes must roll back with it.
        conn.execute("BEGIN READ WRITE")
        conn.execute("DELETE FROM tenant_docs WHERE _id=%s", (key,))
        conn.execute("DELETE FROM native_rows WHERE _id=%s", (key,))
        sql(
            "UPDATE tenant_docs SET label='racing' WHERE _id=$1",
            [_native_key("t0", "a")],
        )
        with pytest.raises(psycopg.Error):
            conn.execute("COMMIT")
        conn.execute("ROLLBACK")
        committed("final")
        conn.execute("BEGIN READ WRITE")
        conn.execute("DELETE FROM native_rows WHERE _id=%s", (key,))
        conn.close()
    committed("final")
    c.assert_processes_alive()


@pytest.mark.parametrize("tenant_cluster", ["pgwire"], indirect=True)
def test_tenant_pgwire_writes(tenant_cluster):
    psycopg = pytest.importorskip("psycopg")
    c = tenant_cluster
    base = _install_document_cluster(
        c, 2, documents=True, native=True, indexed_writes=True
    )[0]
    password = secrets.token_urlsafe(24)
    tables = ("tenant_docs", "native_docs", "native_rows")
    grant, sql, _ = _tenant_worker(c, base, tables, password=password)
    grant()
    with psycopg.connect(
        host="127.0.0.1",
        port=c.pgwire_ports[0],
        dbname="default",
        user="tenant-worker",
        password=password,
        autocommit=True,
        connect_timeout=10,
    ) as conn:
        own = _native_key("t0", "inserted")
        grant(sql_transactions=True)
        with pytest.raises(psycopg.Error):
            conn.execute("BEGIN READ WRITE")
        grant()
        for table in tables:
            insert = f"INSERT INTO {table} (_id,account,label,embedding) VALUES (%s,%s,%s,'[1,0]') RETURNING account,label"
            for key, owner in [(own, "t1"), (_native_key("t1", "other"), "t0")]:
                with pytest.raises(psycopg.Error):
                    conn.execute(insert, (key, owner, "bad"), prepare=True)
            assert conn.execute(
                insert, (own, "t0", "new"), prepare=True
            ).fetchall() == [("t0", "new")]
            with pytest.raises(psycopg.Error):
                conn.execute(f"UPDATE {table} SET account='t1' WHERE _id=%s", (own,))
            update = f"UPDATE {table} SET label=%s WHERE _id=%s RETURNING account,label"
            assert conn.execute(update, ("done", own), prepare=True).fetchall() == [
                ("t0", "done")
            ]
            conn.execute("BEGIN")
            with pytest.raises(psycopg.Error):
                conn.execute(f"DELETE FROM {table}")
            conn.execute("ROLLBACK")
            assert sql(f"SELECT account,label FROM {table} WHERE _id=$1", [own])[
                "rows"
            ] == [["t0", "done"]]
            assert (
                conn.execute(
                    f"DELETE FROM {table} WHERE _id=%s", (own,), prepare=True
                ).rowcount
                == 1
            )
        grant(enabled=False)
        with pytest.raises(psycopg.Error):
            conn.execute(insert, (own, "t0", "revoked"), prepare=True)
        grant()
        assert (
            sql(f"SELECT account,label FROM {table} WHERE _id=$1", [own])["rows"] == []
        )
    c.assert_processes_alive()


@pytest.mark.parametrize("tenant_cluster", ["pgwire-rw"], indirect=True)
def test_tenant_gateway_sql_writes(tenant_cluster):
    psycopg = pytest.importorskip("psycopg")
    c = tenant_cluster
    base = _install_document_cluster(
        c, 2, documents=True, indexed_writes=True, native=True
    )[0]
    grant_key = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
    table_id = c.table_ids["tenant_docs"]
    key = _native_key("t0", "a")

    def grant(enabled):
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            _seed_cluster_docs_when_writable(
                c,
                admin,
                "tenant_grants",
                {
                    grant_key: {
                        "enabled": True,
                        "revision": 1,
                        "audience_id": "red",
                        "gateway_sql_writes": enabled,
                        "sql_transactions": True,
                    }
                },
            )

    def token(target, write=True, table="tenant_docs"):
        return signed_headers(
            "t0",
            table,
            "tenant-e2e",
            os.environ["ANTFLY_TRUSTED_PRINCIPAL_SECRET"].encode(),
            write=write,
            write_table_id=target,
        )

    def update(headers, status, table="tenant_docs", row=key):
        r = requests.post(
            base + "/sql",
            headers=headers,
            json={
                "statement": f"UPDATE {table} SET label='gateway' WHERE _id=$1 RETURNING label",
                "parameters": [row],
            },
            timeout=20,
        )
        assert r.status_code == status, r.text[:180]
        if status == 200:
            assert r.json()["rows"] == [["gateway"]]

    update(token(table_id), 403)
    grant(True)
    update(token(None), 403)
    update(token(c.table_ids["tenant_copy"]), 403)
    update(token(table_id, False), 403)
    update(token(table_id), 200)
    with psycopg.connect(
        host="127.0.0.1",
        port=c.pgwire_ports[0],
        dbname="default",
        user="__antfly_trusted_principal__",
        password=token(table_id)["X-Antfly-Trusted-Principal"],
        sslmode="disable",
        autocommit=True,
        connect_timeout=10,
    ) as conn:
        stmt = "UPDATE tenant_docs SET label=%s WHERE _id=%s RETURNING label"
        assert conn.execute(stmt, ("prepared", key), prepare=True).fetchall() == [
            ("prepared",)
        ]
        conn.execute("BEGIN READ WRITE")
        assert conn.execute(stmt, ("committed", key), prepare=True).fetchall() == [
            ("committed",)
        ]
        conn.execute("COMMIT")
        conn.execute("BEGIN READ WRITE")
        conn.execute(stmt, ("discarded", key), prepare=True)
        grant(False)
        with pytest.raises(psycopg.Error):
            conn.execute("COMMIT")
        conn.execute("ROLLBACK")
        with pytest.raises(psycopg.Error):
            conn.execute(stmt, ("revoked", key), prepare=True)
        assert conn.execute("SELECT label FROM tenant_docs").fetchall() == [
            ("committed",)
        ]
        grant(True)
        conn.execute(
            "INSERT INTO tenant_docs (_id,account,label,embedding) VALUES (%s,'t0','extra','[1,0]')",
            (_native_key("t0", "extra"),),
        )
        _revoke_returning_portal(conn, grant)
        assert conn.execute("SELECT label FROM tenant_docs").fetchall() == [
            ("updated",),
            ("updated",),
        ]
    grant(True)
    for table in ("native_docs", "native_rows"):
        update(
            token(c.table_ids[table], table=table), 200, table, _native_key("t0", "old")
        )
    c.assert_processes_alive()


def _revoke_returning_portal(conn, grant):
    # libpq normally fetches every RETURNING row in one Execute. Fetch
    # exactly one and replace the grant before requesting the next page.
    from bench_pgwire_density import frame

    def responses(reader, stop):
        tags = []
        while True:
            header = reader.read(5)
            assert len(header) == 5
            length = struct.unpack("!I", header[1:])[0]
            assert 4 <= length <= 1 << 20
            assert len(reader.read(length - 4)) == length - 4
            tags.append(header[:1])
            if tags[-1] == stop:
                return tags
            assert stop != b"s" or tags[-1] not in (b"E", b"C")

    sql = b"UPDATE tenant_docs SET label='updated' RETURNING label"
    with socket.fromfd(conn.fileno(), socket.AF_INET, socket.SOCK_STREAM) as wire:
        wire.settimeout(15)
        with wire.makefile("rb") as reader:
            wire.sendall(
                frame(b"P", b"\0" + sql + b"\0\0\0")
                + frame(b"B", b"page\0\0" + struct.pack("!HHH", 0, 0, 0))
                + frame(b"E", b"page\0" + struct.pack("!I", 1))
                + frame(b"H")
            )
            assert responses(reader, b"s").count(b"D") == 1
            grant(False)
            wire.sendall(frame(b"E", b"page\0" + struct.pack("!I", 0)) + frame(b"S"))
            tags = responses(reader, b"Z")
            assert b"E" in tags and b"D" not in tags and b"C" not in tags


def test_tenant_native_sql_writes(tenant_cluster):
    c = tenant_cluster
    base = _install_document_cluster(c, 2, documents=True, native=True)[0]
    tables = ("native_docs", "native_rows", "legacy_rows")
    grant, sql, _ = _tenant_worker(c, base, (*tables, "global_unique"))
    grant()
    for label in ("hidden", "unused"):
        sql(
            "INSERT INTO global_unique (_id,account,label,embedding) VALUES ($1,'t0',$2,'[1,0]')",
            [_native_key("t0", "new"), label],
            403,
        )
    for table in tables:
        scoped = table != "legacy_rows"
        old = _native_key("t0", "old") if scoped else "old-key"
        own = _native_key("t0", "same") if scoped else "own-key"
        query = f"SELECT label FROM {table} ORDER BY label"
        assert sql(query)["rows"] == [["visible"]]
        insert = f"INSERT INTO {table} (_id,account,label,embedding) VALUES ($1,$2,'new','[1,0]')"
        sql(insert, [own, "t1"], 403)
        if scoped:
            for other in ("same", "absent"):
                sql(insert, [_native_key("t1", other), "t0"], 403)
            sql(insert, ["own-key", "t0"], 403)
        assert sql(insert, [own, "t0"])["rows_affected"] == 1
        if table == "native_rows":
            sql(insert, [_native_key("t0", "duplicate"), "t0"], 409)
        if scoped:
            # An identical logical identifier and label already belong to t1.
            sql(f"UPDATE {table} SET label='hidden' WHERE _id=$1", [own])
            sql(f"UPDATE {table} SET label='new' WHERE _id=$1", [own])
        assert (
            sql(f"UPDATE {table} SET label=upper(label) RETURNING label")[
                "rows_affected"
            ]
            == 2
        )
        assert sql(query)["rows"] == [["NEW"], ["VISIBLE"]]
        sql(f"UPDATE {table} SET account='t1' WHERE _id=$1", [old], 403)
        if scoped:
            sql(f"DELETE FROM {table} WHERE _id=$1", [_native_key("t1", "same")], 403)
        else:
            assert (
                sql(f"DELETE FROM {table} WHERE _id='foreign-key'")["rows_affected"]
                == 0
            )
        assert sql(f"DELETE FROM {table}")["rows_affected"] == 2
        assert sql(query)["rows"] == []
    grant(replicate=True)
    sql("DELETE FROM tenant_grants", [], 403)
    c.assert_processes_alive()


@pytest.mark.parametrize("tenant_cluster", ["rolling"], indirect=True)
def test_tenant_rolling_upgrade(tenant_cluster):
    """Keep both generations on the shared profile until all peers upgrade."""
    c = tenant_cluster
    endpoints = _install_document_cluster(c, 4, documents=True, delivery=True)
    grant, sql, command = _tenant_worker(
        c, endpoints[0], ["tenant_docs"], replication=True
    )
    grant(raw_changes=True)
    log = "READ TENANT LOG"
    key = _native_key("t0", "a")
    assert (
        sql("UPDATE tenant_docs SET label='before' WHERE _id=$1", [key])[
            "rows_affected"
        ]
        == 1
    )
    start = command(log, {})
    assert start["head"] == 1
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    for metadata in (False, True):
        if metadata:
            c.metadata_command_prefix = (binary, "metadata")
        else:
            c.data_command_prefix = (binary, "data")
        for i in range(3):
            _stop(c, metadata, i)
            c.restart_crashed_node(metadata=metadata, index=i)
            assert c.metadata_stable_leader_id(timeout_s=45)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
            for j, endpoint in enumerate(endpoints):

                def serving(url=endpoint, slot=j):
                    return (
                        probe_outage_endpoint(
                            url,
                            slot,
                            lambda tenant: _headers(tenant, "tenant_docs"),
                            tenant_id="t1",
                            owner="account",
                        )
                        == "ok"
                    )

                assert wait_until(serving, timeout_s=45)
            c.assert_processes_alive()
    assert sql("SELECT label FROM tenant_docs")["rows"] == [["before"]]
    assert (
        sql("UPDATE tenant_docs SET label='after' WHERE _id=$1", [key])["rows_affected"]
        == 1
    )
    resumed = command(log, {"scope": start["scope"], "after": start["head"]})
    assert resumed["head"] == 2
    assert resumed["entry"]["inserts"][key]["label"] == "after"
    grant(enabled=False)
    command(log, {}, 403)


@pytest.mark.parametrize(
    "tenant_cluster", ["metadata-partition", "data-partition"], indirect=True
)
def test_tenant_raft_partition(tenant_cluster):
    """Keep all six processes and public listeners live throughout."""
    c = tenant_cluster
    links = c.links
    endpoints = _install_document_cluster(c, 2, documents=True)
    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader

    def probe(node, tenant, expected, *, isolated=False):
        headers = _headers(tenant, "tenant_docs")
        if isolated:
            headers["X-Antfly-Timeout-Ms"] = "1500"
        response = requests.post(
            endpoints[node - 1] + "/sql",
            headers=headers,
            json={"statement": "SELECT account, label FROM tenant_docs"},
            timeout=20,
        )
        # A lost quorum can exhaust the SQL deadline before the RPC
        # reports unavailability. Require an explicit result without rows.
        unavailable = response.status_code == 503 or (
            response.status_code == 400 and response.json().get("code") == "57014"
        )
        if unavailable:
            assert "rows" not in response.json()
            return isolated
        assert response.status_code == expected, (node, response.text[:160])
        if expected == 200:
            assert response.json()["rows"] == [[tenant, tenant]]
        else:
            assert "rows" not in response.json()
        return True

    def revoke():
        key = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            _seed_cluster_docs_when_writable(
                c, admin, "tenant_grants", {key: {"enabled": False, "revision": 1}}
            )

    def majority():
        current = c.metadata_leader_id_once(request_timeout_s=1)
        return current if current != leader else None

    for node in (1, 2, 3):
        assert wait_until(lambda n=node: probe(n, "t0", 200), timeout_s=30)
    assert probe(leader, "t1", 200)
    try:
        if c.metadata_fault:
            # Separate the leader from both voters in both directions.
            links.partition(leader)
            successor = wait_until(majority, timeout_s=45)
            assert successor and successor != leader
            assert probe(successor, "t1", 200)
            revoke()
            for node in (1, 2, 3):
                assert probe(node, "t0", 403, isolated=node == leader)
            assert probe(successor, "t1", 200)
            # Only links incident on the isolated voter drop traffic.
            assert links.rejected
        else:
            # Stop all incoming data Raft messages. Even the permitted
            # tenant needs a quorum to revalidate its private grant.
            revoke()
            assert probe(leader, "t0", 403)
            links.partition(1, 2, 3)
            assert wait_until(lambda: len(links.rejected) >= 2, timeout_s=20)
            assert probe(leader, "t1", None, isolated=True)
        c.assert_processes_alive()
    finally:
        links.partition()
    assert c.metadata_stable_leader_id(timeout_s=30)
    for node in (1, 2, 3):
        assert wait_until(lambda n=node: probe(n, "t1", 200), timeout_s=45)
        assert probe(node, "t0", 403)
    c.assert_processes_alive()


_TENANT_MEASUREMENT = re.compile(
    r"\s*tenant_large_restore_test\.go:\d+: (?:"
    r"phase=large-(?:export|interrupt|resume|checkpoint|verify) "
    r"(?:peak_rss_bytes=(?:\d+|unavailable)|allocated_bytes=\d+ gc_cycles=\d+|verified_source_pin=1)"
    r"|phase=large-(?:checkpoint|verify) committed_rows=[0-9]+ log_head=[0-9]+"
    r"|phase=large-verify readback_rows=[0-9]+"
    r"|(?:export including sync bytes=\d+|verify and restore first \d+ rows"
    r"|reverify and restore remaining \d+ rows|verified \d+ destination rows) elapsed=[\d.hmsµun]+"
    r"|destination unavailable after \d+ rows, restarting readback"
    r"|restore_phase=large-(?:export|interrupt|resume|checkpoint|verify) stage=(?:"
    r"(?:start|observed) attempt=[0-9]+ stalls=[0-9]+ confirmed=[0-9]+"
    r"|(?:export|archive rows=[0-9]+|initial poll=[0-9]+ rows=[0-9]+"
    r"|(?:write|readback) attempt=[0-9]+ rows=[0-9]+"
    r"|recovery attempt=[0-9]+ poll=[0-9]+ rows=[0-9]+)"
    r" outcome=(?:ok|unavailable|inconsistent|invalid_backup|timeout|canceled|truncated|sql|other)))"
)


def _tenant_probe_metrics(output):
    # Only forward the probe's recovery counters, never its stdin.
    metrics = []
    for line in output.splitlines():
        if _TENANT_MEASUREMENT.fullmatch(line):
            metrics.append(line.split(": ", 1)[1])
            print(line, flush=True)
    return metrics


def _run_tenant_probe(name, *args, input, timeout, env=None):
    try:
        result = subprocess.run(
            [
                os.environ["ANTFLY_TENANT_SDK_PROBE"],
                "-test.v",
                f"-test.run=^{name}$",
                "--",
                *args,
            ],
            input=input,
            text=True,
            timeout=timeout,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
    except subprocess.TimeoutExpired as exc:
        # TimeoutExpired carries bytes even when text mode was requested.
        _tenant_probe_metrics((exc.stdout or b"").decode(errors="replace"))
        exc.output = None
        raise
    # The Go runner also exits successfully for a missing or skipped test.
    metrics = _tenant_probe_metrics(result.stdout)
    if result.returncode:
        # Avoid including raw server or Go runtime output in exception reports.
        raise subprocess.CalledProcessError(result.returncode, result.args)
    if not any(
        line.startswith(f"--- PASS: {name} (") for line in result.stdout.splitlines()
    ):
        pytest.fail(f"tenant SDK probe did not complete {name}")
    return metrics


def test_tenant_sdk_probe_requires_named_pass(monkeypatch, capsys):
    monkeypatch.setenv("ANTFLY_TENANT_SDK_PROBE", "probe")
    name = "TestTenantLargeRestore"

    def run(output):
        def complete(command, **options):
            assert f"-test.run=^{name}$" in command
            return subprocess.CompletedProcess(command, 0, stdout=output)

        monkeypatch.setattr(subprocess, "run", complete)
        _run_tenant_probe(name, input="private", timeout=1)

    for output in (
        "PASS",
        f"--- SKIP: {name} (0.01s)",
        f"--- PASS: {name}Other (0.01s)",
    ):
        with pytest.raises(pytest.fail.Exception, match="did not complete"):
            run(output)
    metric = "tenant_large_restore_test.go:50: phase=large-verify peak_rss_bytes=2345"
    run(f"{metric}\ntenant_large_restore_test.go:51: private\n--- PASS: {name} (0.02s)")
    assert capsys.readouterr().out.strip() == metric

    def expire(command, **options):
        raise subprocess.TimeoutExpired(
            command, options["timeout"], output=f"{metric}\nprivate".encode()
        )

    monkeypatch.setattr(subprocess, "run", expire)
    with pytest.raises(subprocess.TimeoutExpired) as caught:
        _run_tenant_probe(name, input="secret", timeout=1)
    assert caught.value.output is None
    assert capsys.readouterr().out.strip() == metric


def test_tenant_restore_progress_redaction(monkeypatch, capsys):
    monkeypatch.setenv("ANTFLY_TENANT_SDK_PROBE", "probe")
    prefix = "tenant_large_restore_test.go:250: restore_phase=large-resume stage="
    events = [
        "initial poll=1 rows=4096 outcome=ok",
        "start attempt=1 stalls=0 confirmed=4096",
        "write attempt=1 rows=4160 outcome=unavailable",
        "recovery attempt=1 poll=2 rows=4160 outcome=ok",
        "observed attempt=1 stalls=0 confirmed=4160",
        "start attempt=2 stalls=0 confirmed=4160",
        "write attempt=2 rows=4160 outcome=unavailable",
        "observed attempt=2 stalls=1 confirmed=4160",
    ]
    public = [prefix + event for event in events]
    public.append(
        "tenant_large_restore_test.go:170: phase=large-resume verified_source_pin=1"
    )
    public.extend(
        [
            "tenant_large_restore_test.go:234: phase=large-checkpoint committed_rows=4096 log_head=64",
            "tenant_large_restore_test.go:266: phase=large-verify readback_rows=8193",
        ]
    )
    private = [
        "private",
        "tenant_large_restore_test.go:234: phase=large-checkpoint committed_rows=4096 log_head=64 last=private",
        prefix + "write attempt=2 rows=4160 outcome=private",
        prefix + events[0] + " private",
        prefix + "observed attempt=2 stalls=private confirmed=4160",
    ]

    def fail(command, **options):
        assert options["stderr"] == subprocess.STDOUT
        return subprocess.CompletedProcess(
            command, 1, stdout="\n".join(public + private)
        )

    monkeypatch.setattr(subprocess, "run", fail)
    with pytest.raises(subprocess.CalledProcessError) as caught:
        _run_tenant_probe("TestTenantLargeRestore", input="private", timeout=1)
    assert caught.value.output is None
    assert capsys.readouterr().out.splitlines() == public


def test_tenant_transaction(tenant_cluster):
    _check_tenant_transaction(tenant_cluster)


def _check_tenant_transaction(c):
    base = _install_document_cluster(
        c, 3, documents=True, delivery=True, recovery=True
    )[0]
    password = secrets.token_urlsafe(24)
    tables = ("tenant_docs", "tenant_restore")
    grant, sql, command = _tenant_worker(
        c, base, tables, replication=True, password=password
    )
    commit = "COMMIT TENANT TRANSACTION"
    log = "READ TENANT LOG"
    key = _native_key("t0", "a")
    one = {
        "statement": "UPDATE tenant_docs SET label=$1 WHERE _id=$2",
        "parameters": ["first", key],
    }
    two = {
        "statement": "INSERT INTO tenant_restore (_id,account,label,embedding) VALUES ($1,$2,'copied','[1,0]')",
        "parameters": [key, "t0"],
    }
    payload = {"id": "transfer-1", "statements": [one, two]}
    grant()
    command(commit, payload, 403)
    caps = {"sql_transactions": True, "raw_changes": True}
    grant(**caps)
    oversized = [
        {**one, "parameters": ["none", _native_key("t0", f"excess{i}")]}
        for i in range(129)
    ]
    command(commit, {"id": "default-limit", "statements": oversized}, 400)
    for item, expected in (
        (one, 400),
        ({**two, "parameters": [key, "t1"]}, 403),
        ({**two, "parameters": [_native_key("t1", "a"), "t0"]}, 403),
        (
            {
                "statement": "DELETE FROM tenant_docs WHERE _id=$1",
                "parameters": [_native_key("t0", "missing")],
            },
            409,
        ),
        (
            {
                "statement": "DELETE FROM tenant_grants WHERE _id=$1",
                "parameters": [key],
            },
            403,
        ),
        ({"statement": "DELETE FROM tenant_restore"}, 403),
    ):
        command(commit, {**payload, "statements": [one, item]}, expected)
    assert sql("SELECT label FROM tenant_docs")["rows"] == [["t0"]]
    assert sql("SELECT label FROM tenant_restore")["rows"] == []
    assert command(commit, payload) == {
        "id": "transfer-1",
        "rows_affected": 2,
        "status": "committed",
    }
    assert command(commit, payload)["status"] == "recorded"
    changed = [{**one, "parameters": ["wrong", key]}, two]
    command(commit, {**payload, "statements": changed}, 409)
    # A guarded INSERT against an occupied ID fails the owner's insert
    # policy at prepare. The first table must roll back with the second.
    command(commit, {"id": "collision", "statements": changed}, 403)
    assert sql("SELECT label FROM tenant_docs")["rows"] == [["first"]]
    assert sql("SELECT label FROM tenant_restore")["rows"] == [["copied"]]
    # Lose the leader that stored both the receipt and the two stream heads.
    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    group = next(
        int(r["group_id"])
        for r in c.metadata_snapshot(leader - 1)["ranges"]
        if int(r["table_id"]) == c.table_ids["tenant_grants"]
    )
    owner = int(c.wait_for_group_leader(group)["leader_store_id"]) - 4
    _stop(c, False, owner)

    def successor():
        return any(
            int(s["group_id"]) == group
            and s["leader_known"]
            and int(s["leader_store_id"]) not in (0, owner + 4)
            for s in c.metadata_snapshot(leader - 1)["merged_group_statuses"]
        )

    assert wait_until(successor, timeout_s=60)
    assert command(commit, payload)["status"] == "recorded"
    for name in tables:
        assert command(log, {}, table=name)["head"] == 1
    c.restart_crashed_node(metadata=False, index=owner)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    grant(enabled=False)
    command(commit, payload, 403)
    grant(**caps)
    command(commit, payload, 409)
    if os.getenv("ANTFLY_TENANT_SDK_PROBE"):
        _run_tenant_probe(
            "TestTenantNativeTransaction",
            "tenant-transaction",
            base,
            input=password,
            timeout=60,
        )
        assert sql("SELECT label FROM tenant_docs")["rows"] == [["second"]]
        assert sql("SELECT label FROM tenant_restore")["rows"] == []
    c.assert_processes_alive()


def test_tenant_transaction_admission_and_fragments(tenant_cluster):
    c = tenant_cluster
    count = int(os.getenv("ANTFLY_TENANT_TRANSACTION_TABLES", "9"))
    assert 2 <= count <= 64
    extra = [f"tenant_part_{i}" for i in range(count - 2)]
    base = _install_document_cluster(
        c,
        2,
        documents=True,
        delivery=True,
        recovery=True,
        transaction_tables=extra,
        transaction_limits={"statements": 4096, "tables": count},
    )[0]
    tables = ["tenant_docs", "tenant_restore", *extra]
    grant, sql, command = _tenant_worker(c, base, tables, replication=True)
    grant(sql_transactions=True, raw_changes=True)

    def insert(table, number):
        return {
            "statement": f"INSERT INTO {table} (_id,account,label,embedding) VALUES ($1,'t0','batch','[1,0]')",
            "parameters": [_native_key("t0", f"row{number}")],
        }

    def commit(items, expected=200):
        return command(
            "COMMIT TENANT TRANSACTION",
            {"id": "wide", "statements": items},
            expected,
        )

    anchors = [insert(name, 0) for name in tables]
    commit([*anchors, insert("unclassified", 0)], 413)
    rows = [insert(tables[0], i + 1) for i in range(4096 - len(anchors))]
    items = anchors + rows
    commit([*items, insert(tables[0], 5000)], 400)
    # A late owner violation must leave every table and stream untouched.
    commit([*items[:-1], {**items[-1], "parameters": [_native_key("t1", "bad")]}], 403)
    log = "READ TENANT LOG"
    for name in tables:
        assert command(log, {}, table=name)["head"] == 0
    result = commit(items)
    assert result["rows_affected"] == 4096
    assert result["status"] == "committed"
    assert commit(items)["status"] == "recorded"
    for name in tables[1:]:
        assert command(log, {}, table=name)["head"] == 1
        assert sql(f"SELECT label FROM {name}")["rows"] == [["batch"]]
    pos = command(log, {})
    assert pos["head"] == 32
    found = set()
    for after in range(pos["head"]):
        page = command(log, {"scope": pos["scope"], "after": after})
        entry = page["entry"]
        assert (entry["first"], entry["last"], entry["sequence"]) == (1, 32, after + 1)
        assert not entry["deletes"]
        assert len(entry["inserts"]) == min(128, 1 + len(rows) - after * 128)
        assert found.isdisjoint(entry["inserts"])
        found.update(entry["inserts"])
    assert found == {s["parameters"][0] for s in [anchors[0], *rows]}
    c.assert_processes_alive()


def test_tenant_restore_and_transform(tenant_cluster):
    _check_tenant_restore_and_transform(tenant_cluster)


def _check_tenant_restore_and_transform(c):
    base = _install_document_cluster(
        c, 3, documents=True, delivery=True, recovery=True
    )[0]
    password = secrets.token_urlsafe(24)
    grant, sql, command = _tenant_worker(
        c, base, ["tenant_docs", "tenant_restore"], replication=True, password=password
    )
    transform = "TRANSFORM TENANT DOCUMENTS"
    restore = "RESTORE TENANT DOCUMENTS"
    keys = {"keys": [_native_key("t0", "a")]}
    grant()
    command(transform, keys, 403)
    command(restore, {}, 403, table="tenant_restore")
    caps = {
        "native_jobs": True,
        "restore_rows": True,
        "export_rows": True,
        "raw_changes": True,
    }
    grant(**caps)
    command(transform, {"keys": [_native_key("t1", "a")]}, 403)
    page = command(transform, keys)
    assert page["documents"][0]["account"] == "t0"

    def patch(image, value):
        return {**keys, "observation": image["observation"], "patches": [value]}

    command(transform, patch(page, {"account": "t1"}), 403)
    sql("UPDATE tenant_docs SET label='concurrent'")
    command(transform, patch(page, {"label": "old"}), 409)
    latest = command(transform, keys)
    grant(**caps)
    command(transform, patch(latest, {"label": "old"}), 409)
    assert sql("SELECT label FROM tenant_docs")["rows"] == [["concurrent"]]
    observed = command(transform, keys)
    assert (
        command(transform, patch(observed, {"label": "source"}))["rows_affected"] == 1
    )
    grant(**caps, transforms=["edit", "normalize"])
    command(transform, keys, 403)
    command(transform, {**keys, "transform": "unlisted"}, 403)
    named = command(transform, {**keys, "transform": "edit"})
    command(
        transform, {**patch(named, {"label": "wrong"}), "transform": "normalize"}, 409
    )
    options = {
        "archive": "b" * 64,
        "total": 1,
        "tenant_id": "t0",
        "tenant_column": "account",
    }
    command(restore, options, 403)
    command(restore, {**options, "tenant_id": "t1"}, 403, table="tenant_restore")
    target = command(restore, options, table="tenant_restore")
    assert target["rows"] == 0
    page = {
        **options,
        "after": 0,
        "scope": target["scope"],
        "inserts": {_native_key("t0", "a"): {"account": "t1", "label": "forbidden"}},
    }
    command(restore, page, 403, table="tenant_restore")
    assert sql("SELECT label FROM tenant_restore")["rows"] == []
    if os.getenv("ANTFLY_TENANT_SDK_PROBE"):
        values = ",".join(
            f"('{_native_key('t0', f'bulk{i}')}', 't0', 'bulk', '[1,0]')"
            for i in range(129)
        )
        sql("INSERT INTO tenant_docs (_id,account,label,embedding) VALUES " + values)
        _run_tenant_probe(
            "TestTenantNativeBackup", "tenant-backup", base, input=password, timeout=105
        )
        assert sql("SELECT count(*) FROM tenant_restore")["rows"] == [["130"]]
    else:
        page["inserts"] = {_native_key("t0", "a"): observed["documents"][0]}
        assert command(restore, page, table="tenant_restore")["rows"] == 1
        command(restore, page, 409, table="tenant_restore")
    c.assert_processes_alive()


def _assert_archived_grants_denied(endpoints, tenants):
    def denied(base, tenant):
        response = requests.post(
            base + "/sql",
            headers=_headers(tenant, "tenant_docs"),
            json={"statement": "SELECT tenant_id, label FROM tenant_docs"},
            timeout=15,
        )
        if response.status_code == 503 or retryable_snapshot_conflict(response):
            assert "rows" not in response.json()
            return False
        assert response.status_code == 403 and "rows" not in response.json(), (
            tenant,
            response.text[:200],
        )
        return True

    for base in endpoints:
        for tenant in tenants:
            assert wait_until(lambda b=base, t=tenant: denied(b, t), timeout_s=30)


def _reissue_current_grants(c, admin, tenants, epoch, issuer=None):
    import tenant_grant_recovery as recovery

    base = c.data_api_urls[0]
    table_id = c.table_ids["tenant_grants"]
    principal = "trusted:tenant-e2e:reader"
    manifest = {
        "format": recovery.FORMAT,
        "api_root": base,
        "table_id": table_id,
        "grant_epoch": epoch,
        "expires": int(time.time()) + 120,
        "grants": [],
    }
    for tenant in tenants:
        manifest["grants"].append(
            {
                "tenant": tenant,
                "principal": principal,
                "grant": {"enabled": True, "revision": 1, "audience_id": "red"},
            }
        )

    if epoch:
        # Include the withdrawn identity in the recovery request. Only the
        # independent current list can supply permissions in the new epoch.
        request = {
            **manifest,
            "grants": [
                {"tenant": tenant, "principal": principal}
                for tenant in ("t0", *tenants)
            ],
        }
        proposal = recovery.collect(admin, request, base, table_id, epoch)
        if issuer:
            import tenant_grant_authority as authority

            db, key, public, url = issuer
            target = base, table_id, epoch
            raw = authority.authorize(db, 2, proposal, target)
            signed = db.with_name("list.json")
            signature = db.with_name("list.json.sig")
            signed.write_bytes(raw)
            signature.write_bytes(key.sign(raw, context=recovery.MANIFEST_CONTEXT))
            manifest = json.loads(raw)
        else:
            manifest = recovery.issue(proposal, manifest, base, table_id, epoch)
        assert [item["tenant"] for item in manifest["grants"]] == list(tenants)
    else:
        manifest = recovery.collect(admin, manifest, base, table_id, epoch)

    def reconcile():
        if issuer:
            return recovery.apply_signed(admin, signed, signature, public, target, url)
        return recovery.reissue(admin, manifest, base, table_id, epoch)

    assert reconcile() == len(tenants)
    assert reconcile() == len(tenants)
    return reconcile


@pytest.mark.parametrize("live", [False, True], ids=["offline", "live"])
def test_tenant_operator_cluster_restore(tenant_cluster, tmp_path, monkeypatch, live):
    """Restore the entire stopped deployment to the same node and path identities."""
    c = tenant_cluster
    endpoints = _install_document_cluster(c, 2)
    image = tmp_path / "image"
    if live:
        import tenant_grant_authority as authority
        from test_tenant_grant_recovery import live_issuer

        db = tmp_path / "issuer.sqlite"
        principal = "trusted:tenant-e2e:reader"
        authority.initialize(db, 0)
        authority.update(
            db,
            0,
            decisions={
                "expires": int(time.time()) + 600,
                "grants": [
                    {
                        "tenant": t,
                        "principal": principal,
                        "grant": {"enabled": True, "revision": 1, "audience_id": "red"},
                    }
                    for t in ("t0", "t1")
                ],
            },
        )
    revoked = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
    withdrawals = {revoked: {"enabled": False, "revision": 1}}

    def verify(endpoints, *, withdrawn):
        def read(base, tenant):
            response = requests.post(
                base + "/sql",
                headers=_headers(tenant, "tenant_docs"),
                json={"statement": "SELECT tenant_id, label FROM tenant_docs"},
                timeout=15,
            )
            if response.status_code == 503 or retryable_snapshot_conflict(response):
                assert "rows" not in response.json()
                return False
            if tenant == "ungranted" or (tenant == "t0" and withdrawn):
                assert response.status_code == 403 and "rows" not in response.json()
            else:
                assert response.status_code == 200, response.text[:200]
                assert response.json()["rows"] == [[tenant, tenant]]
            return True

        for base in endpoints:
            for tenant in ("t0", "t1", "ungranted"):
                assert wait_until(lambda b=base, t=tenant: read(b, t), timeout_s=30)

    def quiesce():
        c.assert_processes_alive()
        for processes in (c.data_procs, c.metadata_procs):
            stop_processes(processes, grace_s=30)
            assert all(proc.returncode in (0, -15) for proc in processes)
            processes.clear()

    def boot():
        c.port_reservations.ensure_reserved(
            *c.metadata_raft_ports,
            *c.metadata_admin_ports,
            *c.data_ports,
            *c.data_raft_ports,
        )
        c._start()

    verify(endpoints, withdrawn=False)
    quiesce()
    # Exclude only the fixture's open stdout/stderr handles. Preserve all
    # database files, including any storage or replication logs.
    process_logs = set(c.metadata_log_paths + c.data_log_paths)
    shutil.copytree(
        c.root,
        image,
        ignore=lambda parent, names: [
            n for n in names if Path(parent) / n in process_logs
        ],
    )
    boot()
    with requests.Session() as admin, ExitStack() as stack:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        if live:
            authority.update(db, 1, revoke=("t0", principal))
        _seed_cluster_docs_when_writable(c, admin, "tenant_grants", withdrawals)
        verify(endpoints, withdrawn=True)
        previous = _headers("t0", "tenant_docs")
        quiesce()
        # Move the newer generation aside. Reopen only files in the cold image.
        retired = tmp_path / "retired"
        retired.mkdir()
        for path in list(c.root.iterdir()):
            if path in process_logs:
                continue
            shutil.move(path, retired / path.name)
        shutil.copytree(image, c.root, dirs_exist_ok=True)
        config = json.loads(c.config_path.read_text())
        epoch = secrets.randbits(62) + 1
        config["tenant_isolation"]["grant_epoch"] = epoch
        c.config_path.write_text(json.dumps(config))
        # The issuer is private during reconciliation. Previously issued
        # gateway assertions must not work with the recovered permissions.
        secret = secrets.token_hex(32)
        monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secret)
        c.process_env["ANTFLY_TRUSTED_PRINCIPAL_SECRET"] = secret
        boot()
        stale = admin.get(
            c.data_api_urls[0]
            + "/tables/tenant_grants/documents/"
            + revoked.replace("/", "%2F"),
            timeout=10,
        )
        assert stale.status_code == 200, stale.text[:200]
        assert stale.json()["enabled"] is True
        for base in endpoints:
            denied = requests.post(
                base + "/sql",
                headers=previous,
                json={"statement": "SELECT tenant_id, label FROM tenant_docs"},
                timeout=15,
            )
            assert denied.status_code in (401, 403) and "rows" not in denied.json()
        _assert_archived_grants_denied(endpoints, ("t0", "t1"))
        issuer = (db, *stack.enter_context(live_issuer(tmp_path, db))) if live else None
        reconcile = _reissue_current_grants(c, admin, ("t1",), epoch, issuer)
        verify(endpoints, withdrawn=True)
        if live:
            authority.update(db, 2, revoke=("t1", principal))
            with pytest.raises(RuntimeError, match="issuer"):
                reconcile()
        t1 = f"v1/{_encode(b't1')}/{_encode(b'trusted:tenant-e2e:reader')}"
        _seed_cluster_docs_when_writable(
            c, admin, "tenant_grants", {t1: {"enabled": False, "revision": 1}}
        )
        with pytest.raises(RuntimeError, match="issuer" if live else "grant changed"):
            reconcile()
        _assert_archived_grants_denied(endpoints, ("t0", "t1"))
        c.assert_processes_alive()


def test_tenant_online_backup_admission(tenant_cluster, tmp_path):
    c = tenant_cluster
    endpoints = _install_document_cluster(c, 2)
    repository = tmp_path / "repository"
    repository.mkdir()
    location = {
        "backup_id": "tenant-disaster-recovery",
        "connection": BACKUP_CONNECTION,
        "location": _file_location(repository),
    }
    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    base = endpoints[leader - 1]
    for route in ("backup", "restore"):
        denied = requests.post(
            base + "/" + route,
            headers=_headers("t0", "tenant_docs"),
            json=location,
            timeout=15,
        )
        assert denied.status_code == 403, (route, denied.status_code, denied.text[:200])
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        for index, (path, selection, status) in enumerate(
            (
                ("/backup", {}, 200),
                ("/backup", {"table_names": ["tenant_grants", "tenant_docs"]}, 200),
                ("/tables/tenant_docs/backup", {"format": "portable"}, 201),
            )
        ):
            result = admin.post(
                c.backup_url(timeout_s=30) + path,
                json={**location, **selection, "backup_id": f"portable-{index}"},
                timeout=60,
            )
            assert result.status_code == status, result.text[:250]
            if status == 200:
                assert result.json()["status"] == "completed"
                assert {t["name"] for t in result.json()["tables"]} == {
                    "tenant_grants",
                    "tenant_docs",
                }
        control = admin.post(
            base + "/backup",
            json={**location, "table_names": ["tenant_grants"]},
            timeout=60,
        )
        assert control.status_code == 200, control.text[:200]
        assert control.json()["status"] == "completed"
        assert [t["name"] for t in control.json()["tables"]] == ["tenant_grants"]
        single = admin.post(
            c.backup_url(timeout_s=30) + "/tables/tenant_docs/backup",
            json={**location, "backup_id": "protected-single", "format": "native"},
            timeout=60,
        )
        assert single.status_code == 201, single.text[:250]
        manifests = list(repository.rglob("native-generation.json"))
        assert len(manifests) == 1
        assert (
            len(json.loads(manifests[0].read_bytes())["primary"]["row_policy_digest"])
            == 32
        )
    c.assert_processes_alive()


@pytest.mark.parametrize("storage_mode,shards", [("document", 3), ("relational", 1)])
@pytest.mark.parametrize("backup_format", ["portable", "native"])
def test_tenant_policy_transfer(
    recovery_cluster, tmp_path, storage_mode, shards, backup_format
):
    _check_tenant_policy_transfer(
        recovery_cluster, tmp_path, storage_mode, shards, backup_format
    )


@e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_mode,shards", [("document", 3), ("relational", 1)])
@pytest.mark.parametrize("backup_format", ["portable", "native"])
def test_encrypted_tenant_policy_transfer(
    request, monkeypatch, storage_mode, shards, backup_format
):
    """Recover onto fresh Raft keys, withholding the native checkpoint key."""
    from encrypted_volumes import encrypted_disk

    from test_encrypted_volume_recovery import keyring

    with encrypted_disk("tenant-recovery") as (work, offline):
        historical = []
        replacement = work / "replacement.json"

        def allow_historical_key(enabled):
            current = json.loads(replacement.read_bytes())
            if enabled:
                current["keys"].extend(historical)
            else:
                current["keys"] = [
                    key for key in current["keys"] if key["id"] == current["active"]
                ]
                assert len(current["keys"]) == 1
            pending = replacement.with_suffix(".pending")
            pending.touch(mode=0o600)
            pending.write_text(json.dumps(current))
            pending.replace(replacement)

        roots = []

        @contextmanager
        def cluster():
            if roots:
                # All source processes and their local keyrings have gone away.
                assert not roots[0].exists()
                with offline():
                    assert not (work / "repository").exists()
                assert (work / "repository").is_dir()
            with monkeypatch.context() as env:
                env.setenv("TMPDIR", str(work))
                for role in ("PRIMARY", "DATA", "DATA_SNAPSHOT", "WAL"):
                    env.delenv(f"ANTFLY_RAFT_{role}_KEYRING", raising=False)
                if roots and backup_format == "native":
                    env.setenv(
                        "ANTFLY_RAFT_PRIMARY_KEYRING",
                        str(keyring(replacement, "replacement")),
                    )
                with _tenant_cluster(request, env, encrypted_root=work) as c:
                    if not roots and backup_format == "native":
                        ring = Path(c.process_env["ANTFLY_RAFT_PRIMARY_KEYRING"])
                        historical.extend(json.loads(ring.read_bytes())["keys"])
                    assert (
                        work.is_mount() and c.root.stat().st_dev == work.stat().st_dev
                    )
                    roots.append(c.root)
                    yield c

        _check_tenant_policy_transfer(
            cluster,
            work,
            storage_mode,
            shards,
            backup_format,
            allow_historical_key=allow_historical_key
            if backup_format == "native"
            else None,
        )
        assert len(roots) == 2
    record_volume_evidence(request)


def _verify_tenant_checkpoints(source, repository, shards, revoked):
    from recovery_files import assert_no_cleartext
    from test_backup_restore import _table_directory_stores, _verify_directory_key

    # Match each checkpoint to exactly one live owner before the source goes away.
    owners = {}
    for node in source.data_node_ids:
        replica = source.root / f"data-{node}-replicas"
        identity = (replica / "root_identity.checkpoint").read_bytes()
        for path in replica.glob("group-*/table-db/directory.key"):
            group = int(path.parent.parent.name.removeprefix("group-"))
            (primary, owner), _ = _table_directory_stores(
                replica, group, identity, "raft"
            )
            assert primary == path.parent and path.read_bytes() not in owners
            owners[path.read_bytes()] = (group, owner)

    groups = set()
    ring = source.process_env["ANTFLY_RAFT_PRIMARY_KEYRING"]
    for envelope in repository.rglob("primary-lsm/directory.key"):
        group, owner = owners[envelope.read_bytes()]
        assert group not in groups
        groups.add(group)
        _verify_directory_key(source.cli_binary, envelope.parent, owner, ring, "test")
        assert_no_cleartext(
            envelope.parent, [revoked.encode(), _native_key("t139", "a").encode()]
        )
    assert len(groups) == shards + 1


def _check_tenant_policy_transfer(
    recovery_cluster,
    tmp_path,
    storage_mode,
    shards,
    backup_format,
    *,
    allow_historical_key=None,
):
    """Restore all tables privately and reconcile later withdrawals before serving."""
    repository = tmp_path / "repository"
    repository.mkdir()
    location = {
        "backup_id": "tenant-disaster-recovery",
        "connection": BACKUP_CONNECTION,
        "location": _file_location(repository),
    }
    revoked = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
    withdrawals = {revoked: {"enabled": False, "revision": 1}}

    def verify(endpoints, *, withdrawn):
        def read(base, tenant):
            response = requests.post(
                base + "/sql",
                headers=_headers(tenant, "tenant_docs"),
                json={"statement": "SELECT tenant_id, label FROM tenant_docs"},
                timeout=15,
            )
            if response.status_code == 503:
                assert "rows" not in response.json()
                return False
            if tenant == "ungranted" or (tenant == "t0" and withdrawn):
                assert response.status_code == 403 and "rows" not in response.json()
            else:
                assert response.status_code == 200, response.text[:200]
                assert response.json()["rows"] == [[tenant, tenant]]
            return True

        for base in endpoints:
            for tenant in ("t0", "t1", "t139", "ungranted"):
                assert wait_until(lambda b=base, t=tenant: read(b, t), timeout_s=30)

    with recovery_cluster() as source, requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        # Exercise both an empty range and a multi-page import (>128 rows).
        endpoints = _install_document_cluster(
            source, 140, storage_mode=storage_mode, shards=shards
        )
        verify(endpoints, withdrawn=False)
        leader = source.metadata_stable_leader_id(timeout_s=30)
        assert leader
        for route in ("backup", "restore"):
            denied = requests.post(
                endpoints[leader - 1] + "/" + route,
                headers=_headers("t0", "tenant_docs"),
                json={**location, "format": backup_format},
                timeout=15,
            )
            assert denied.status_code == 403, (
                route,
                denied.status_code,
                denied.text[:200],
            )
        backup = admin.post(
            source.backup_url(timeout_s=30) + "/backup",
            json={**location, "format": backup_format},
            timeout=60,
        )
        assert backup.status_code == 200, (
            backup.text[:300],
            [
                line[:220]
                for line in source.debug_logs().splitlines()
                if "err=" in line or "backup failed" in line
            ][-8:],
        )
        assert backup.json()["status"] == "completed"
        assert {t["name"] for t in backup.json()["tables"]} == {
            "tenant_docs",
            "tenant_grants",
        }
        manifests = [
            json.loads(path.read_bytes())
            for path in repository.rglob("native-generation.json")
        ]
        if backup_format == "native":
            protected = [m for m in manifests if m["format_version"] == 7]
            assert len(protected) == shards and len(manifests) == shards + 1
            policies = {bytes(m["primary"]["row_policy_digest"]) for m in protected}
            assert len(policies) == 1 and len(next(iter(policies))) == 32
            if allow_historical_key:
                _verify_tenant_checkpoints(source, repository, shards, revoked)
        else:
            assert not manifests
        _seed_cluster_docs_when_writable(source, admin, "tenant_grants", withdrawals)
        verify(endpoints, withdrawn=True)

    # No source services or gateway credentials are carried into the new cluster.
    with recovery_cluster() as destination, requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            destination, admin, "existing", {"num_shards": 1}
        )
        base = destination.backup_url(timeout_s=30)
        admitted = admin.post(
            base + "/restore",
            json={**location, "restore_mode": "fail_if_exists"},
            headers={"Idempotency-Key": "tenant-recovery-1"},
            timeout=30,
        )
        assert admitted.status_code == 202, admitted.text[:250]
        job_id = admitted.json()["job_id"]

        waiting = None

        def terminal():
            nonlocal waiting
            response = admin.get(base + "/restore/jobs/" + job_id, timeout=10)
            if response.status_code == 503:
                return None
            assert response.status_code == 200, response.text[:200]
            job = response.json()
            if (
                allow_historical_key
                and waiting is None
                and job.get("error") == "NativeBackupRestoreKeyringUnavailable"
            ):
                assert job["phase"] == "running"
                for endpoint in destination.data_api_urls:
                    for table in ("tenant_docs", "tenant_grants"):
                        response = admin.get(f"{endpoint}/tables/{table}", timeout=10)
                        assert response.status_code == 404, (
                            table,
                            response.status_code,
                        )
                waiting = job["attempt_id"]
                allow_historical_key(True)
            if job["phase"] in ("succeeded", "failed", "cancelled"):
                return job

        job = wait_until(terminal, timeout_s=120)
        assert job and job["phase"] == "succeeded", (
            job,
            [
                line[:220]
                for line in destination.debug_logs().splitlines()
                if "err=" in line or "restore failed" in line
            ][-8:],
        )
        if allow_historical_key:
            assert waiting is not None and job["attempt_id"] == waiting
            assert "error" not in job
            allow_historical_key(False)
        assert job["result"]["committed_table_count"] == 2
        for name in ("tenant_docs", "tenant_grants"):
            response = admin.get(
                destination.data_api_urls[0] + "/tables/" + name, timeout=10
            )
            assert response.status_code == 200, response.text[:200]
            destination.table_ids[name] = int(response.json()["table_id"])

        def assert_quarantined():
            leader = destination.metadata_stable_leader_id(timeout_s=30)
            assert leader
            result = admin.post(
                destination.metadata_admin_urls[leader - 1]
                + ANTFLY_PUBLIC_API_ROOT
                + "/sql",
                json={"statement": "SELECT tenant_id, label FROM tenant_docs"},
                timeout=15,
            )
            assert result.status_code in (403, 409) and "rows" not in result.json(), (
                result.status_code,
                result.text[:200],
            )

        assert_quarantined()
        for index in range(3):
            _stop(destination, False, index)
            destination.restart_crashed_node(metadata=False, index=index)
            assert wait_until(destination.all_data_nodes_registered, timeout_s=45)
        assert_quarantined()
        # An empty policy set is valid for an ordinary table. This table
        # requires the actual source program, even after a full owner restart.
        leader = destination.metadata_stable_leader_id(timeout_s=30)
        assert leader
        mismatch = admin.post(
            destination.metadata_admin_urls[leader - 1]
            + ANTFLY_PUBLIC_API_ROOT
            + "/sql",
            json={"statement": "ALTER TABLE tenant_docs ENABLE ROW LEVEL SECURITY"},
            timeout=30,
        )
        assert mismatch.status_code in (403, 409), (
            mismatch.status_code,
            mismatch.text[:250],
        )
        assert_quarantined()
        pin = _install_tenant_policy(
            destination, admin, destination.table_ids["tenant_docs"]
        )
        if storage_mode == "relational":
            pin["native_sql_writes"] = True
        endpoints = _activate_tenant_tables(destination, [pin])
        _assert_archived_grants_denied(endpoints, ("t0", "t1", "t139"))
        _reissue_current_grants(destination, admin, ("t1", "t139"), 0)
        verify(endpoints, withdrawn=True)
        destination.assert_processes_alive()


@pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_SDK_PROBE"), reason="requires the Go tenant SDK probe"
)
def test_tenant_streamed_snapshot(recovery_cluster, tmp_path):
    _check_tenant_streamed_snapshot(recovery_cluster, tmp_path)


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_SDK_PROBE"), reason="requires the Go tenant SDK probe"
)
@pytest.mark.parametrize("large", [False, True], ids=["incremental", "large"])
def test_encrypted_tenant_streamed_snapshot(request, monkeypatch, large):
    from encrypted_volumes import encrypted_disk
    from recovery_files import assert_no_cleartext

    with encrypted_disk("tenant-stream", size_gib=8 if large else 4) as (work, offline):
        archive = work / "archive"
        archive.mkdir(mode=0o700)
        markers = [b"added-128", b"t0/008", _native_key("t0", "a8").encode()]

        expected = {"snapshot"} if large else {"base", "segment"}
        if large:
            markers = [
                b"tenant-large-private-",
                _native_key("t0", "bulk-8191").encode(),
            ]
        roots = []

        @contextmanager
        def cluster():
            if roots:
                assert not roots[0].exists()
                assert {p.name for p in archive.iterdir()} == expected
                assert_no_cleartext(archive, markers)
                with offline():
                    assert not archive.exists()
            with monkeypatch.context() as env:
                env.setenv("TMPDIR", str(work))
                for role in ("PRIMARY", "DATA", "DATA_SNAPSHOT", "WAL"):
                    env.delenv(f"ANTFLY_RAFT_{role}_KEYRING", raising=False)
                with _tenant_cluster(request, env, encrypted_root=work) as c:
                    assert (
                        work.is_mount() and c.root.stat().st_dev == work.stat().st_dev
                    )
                    roots.append(c.root)
                    yield c

        if large:
            _check_large_tenant_restore(cluster, archive, request.node.user_properties)
        else:
            cold = _check_tenant_streamed_snapshot(cluster, archive, offline=offline)
            request.node.user_properties.extend(
                ("tenant_cold_" + field, value) for field, value in cold.items()
            )
            expected.update(
                ("merged", "rotated", "inventory.json", "merged.json", "rotated.json")
            )
        assert len(roots) == 2
        assert {p.name for p in archive.iterdir()} == expected
        assert_no_cleartext(archive, markers)
    record_volume_evidence(request)


_RESTORE_PHASES = (
    "tenant document request unavailable operation=restore",
    "transaction begin failed",
    "transaction prepare candidate failed",
    "transaction prepare rejected phase=parse",
    "transaction prepare rejected phase=owner",
    "transaction prepare failed",
    "transaction commit decision remains unknown",
    "transaction commit visibility barrier failed",
    "transaction participant visibility deferred",
    "transaction commit propagation failed",
    "transaction participant acknowledgement deferred",
    "transaction abort delivery failed",
)


_RESTORE_ERRORS = frozenset(
    "AbortDecisionNotDurable CommitDecisionUnknown ConnectionRefused "
    "DeadlineExceeded GroupLeaderUnavailable IntentConflict InvalidArgument "
    "ReadUnavailable RetainedEffectsFull StorageReadTemporarilyUnavailable "
    "Timeout TransactionBeginFailed TransactionPrepareAbortedUnavailable "
    "UnexpectedHttpStatus VersionConflict".split()
)


def _restore_diagnostics(lines):
    # Only log fixed phase labels and Zig error names. Cluster logs can
    # contain document IDs, table names and transaction metadata.
    counts = Counter()
    for line in lines:
        for phase in _RESTORE_PHASES:
            if phase in line:
                error = re.search(
                    r"\b(?:err|class)=([A-Za-z][A-Za-z0-9_]{0,79})(?:\s|$)",
                    line.partition(phase)[2],
                )
                if error:
                    counts[
                        phase, error[1] if error[1] in _RESTORE_ERRORS else "Other"
                    ] += 1
                break
    return counts


def _restore_log_lines(paths):
    # Bound each read and stop at the original file size even if voters
    # continue logging during cleanup. Do not parse fragments as events.
    for path in paths:
        try:
            with path.open("rb") as log:
                remaining = os.fstat(log.fileno()).st_size
                skipping = False
                while remaining:
                    chunk = log.readline(min(65536, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    if chunk.endswith(b"\n"):
                        if not skipping:
                            yield chunk.decode("utf-8", errors="replace")
                        skipping = False
                    else:
                        skipping = True
        except OSError:
            # A diagnostic failure must not mask the restore failure.
            print("tenant restore log unavailable", flush=True)


def test_restore_diagnostics_history(tmp_path, capsys):
    first = tmp_path / "data.log"
    second = tmp_path / "metadata.log"
    event = b"transaction prepare failed table=private err=IntentConflict\n"
    first.write_bytes(event + b"x" * 65536 + event + b"private\n" * 8192)
    second.write_bytes(event + event.rstrip())
    counts = _restore_diagnostics(
        _restore_log_lines([first, tmp_path / "missing", second])
    )
    assert counts == {("transaction prepare failed", "IntentConflict"): 2}
    assert capsys.readouterr().out == "tenant restore log unavailable\n"


def test_restore_diagnostics():
    lines = [
        "transaction prepare failed table=private group_id=1 err=Timeout",
        "transaction prepare failed table=secret group_id=2 err=Timeout",
        "tenant document request unavailable operation=restore err=ReadUnavailable",
        "tenant document request unavailable operation=query err=Forbidden",
        "transaction commit propagation failed err=private/key",
        "transaction abort delivery failed table=private",
        "transaction prepare rejected phase=owner group_id=1 class=InvalidArgument",
        "transaction begin failed table=private err=PrivateValue",
    ]
    assert _restore_diagnostics(lines) == {
        ("transaction prepare failed", "Timeout"): 2,
        ("transaction prepare rejected phase=owner", "InvalidArgument"): 1,
        ("transaction begin failed", "Other"): 1,
        ("tenant document request unavailable operation=restore", "ReadUnavailable"): 1,
    }


def _check_large_tenant_restore(cluster, archive, properties):
    key = base64.b64encode(secrets.token_bytes(32)).decode()

    def seed(c, admin):
        topology = wait_until(
            lambda: c.fully_replicated_topology("tenant_docs", shard_count=1),
            timeout_s=90,
        )
        assert topology, c.debug_logs()
        (group,) = topology[1]
        # Keep source Raft proposals near 128 KiB. Archive frames and
        # restore transactions still contain up to 64 rows. Refresh the
        # reported leader before each batch and never replay an uncertain write.
        batch_size = 32
        for start in range(0, 8192, batch_size):
            if start and start % 1024 == 0:
                assert (
                    wait_until(
                        lambda: c.fully_replicated_topology(
                            "tenant_docs", shard_count=1
                        ),
                        timeout_s=90,
                    )
                    == topology
                )
            leader = int(c.wait_for_group_leader(group)["leader_store_id"])
            endpoint = c.data_api_urls[c.data_node_ids.index(leader)]
            if start % 1024 == 0:
                print(
                    "tenant restore fixture seeded", start, "leader", leader, flush=True
                )
            if start == 0:
                seed_row = _lookup_doc_from_url(
                    admin, endpoint, "tenant_docs", _native_key("t0", "a")
                )
                assert seed_row == {
                    "account": "t0",
                    "label": "t0",
                    "embedding": "[1,0]",
                }, seed_row
            docs = {
                _native_key("t0", f"bulk-{i}"): {
                    "account": "t0",
                    "label": f"tenant-large-private-{i:04d}-" + secrets.token_hex(2048),
                    "embedding": "[1,0]",
                }
                for i in range(start, start + batch_size)
            }
            _seed_cluster_docs_when_writable(
                c,
                admin,
                "tenant_docs",
                docs,
                timeout_s=90,
                api_url=endpoint,
            )

            # Confirm each batch is visible before scheduling another.
            # Only the read is repeated, including after a leadership change.
            last = next(reversed(docs))
            for ingress in c.data_api_urls:
                assert wait_until(
                    lambda url=ingress, key=last, expected=docs[last]: (
                        _lookup_doc_from_url(admin, url, "tenant_docs", key) == expected
                    ),
                    timeout_s=30,
                ), f"source batch at {start} did not become visible"

        # The metadata SQL read path may still be catching up to the data
        # API. Check the final row before submitting any policy DDL.
        def sql_visible():
            index = c.metadata_leader_id_once(request_timeout_s=1)
            if index is None:
                return False
            response = admin.post(
                c.metadata_admin_urls[index - 1] + ANTFLY_PUBLIC_API_ROOT + "/sql",
                json={
                    "statement": "SELECT label FROM tenant_docs WHERE _id=$1",
                    "parameters": [last],
                },
                timeout=10,
            )
            if response.status_code == 503:
                return False
            assert response.status_code == 200, response.status_code
            return response.json()["rows"] == [[docs[last]["label"]]]

        assert wait_until(sql_visible, timeout_s=60), (
            "last source row unavailable to SQL"
        )

    source_sha256 = ""

    def run(phase, base, password, *, voter=None):
        start = time.monotonic_ns()
        metrics = _run_tenant_probe(
            "TestTenantLargeRestore",
            phase,
            base,
            str(archive),
            input=json.dumps(
                {"password": password, "key": key, "SourceSHA256": source_sha256}
            ),
            # Allow the write budget plus three bounded six-minute
            # coordinator recovery windows from resumeTenantFixture.
            timeout=1200 + 3 * 360
            if phase in ("large-interrupt", "large-resume")
            else 600,
            env={**os.environ, "GOMEMLIMIT": "32MiB"},
        )
        if phase != "large-export":
            assert metrics.count(f"phase={phase} verified_source_pin=1") == 1
        if phase == "large-checkpoint":
            assert metrics.count(f"phase={phase} committed_rows=4096 log_head=64") == 1
        if phase == "large-verify":
            assert metrics.count(f"phase={phase} committed_rows=8193 log_head=129") == 1
            assert metrics.count(f"phase={phase} readback_rows=8193") == 1
        label = phase.removeprefix("large-")
        if voter is not None:
            label += f"_{voter}"
        properties.append((f"tenant_{label}_elapsed_ns", time.monotonic_ns() - start))
        for metric in metrics:
            if metric.startswith("phase="):
                reported, *values = metric.split()
                assert reported == f"phase={phase}"
                for value in values:
                    key_name, number = value.split("=")
                    properties.append((f"tenant_{label}_{key_name}", int(number)))

    with cluster() as source:
        base = _install_document_cluster(
            source, 2, documents=True, delivery=True, recovery=True, seed_extra=seed
        )[0]
        password = secrets.token_urlsafe(24)
        grant, _, _ = _tenant_worker(
            source, base, ["tenant_docs"], password=password, replication=True
        )
        grant(export_rows=True)
        run("large-export", base, password)
        assert (archive / "snapshot").stat().st_size > 32 << 20
        with (archive / "snapshot").open("rb") as stream:
            source_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
        source.assert_processes_alive()
    with cluster() as target:
        bases = _install_document_cluster(
            target, 2, documents=True, delivery=True, recovery=True
        )
        leader = target.metadata_stable_leader_id(timeout_s=45)
        assert leader is not None
        base = bases[leader - 1]
        password = secrets.token_urlsafe(24)
        grant, sql, _ = _tenant_worker(
            target,
            base,
            ["tenant_restore"],
            password=password,
            replication=True,
            metadata_index=leader - 1,
        )
        grant(restore_rows=True, export_rows=True)
        sql("SELECT label FROM tenant_docs", expected=403)

        def ready():
            # Registration alone does not confirm this table has a leader
            # and three healthy voters in every metadata replica's view.
            return target.fully_replicated_topology("tenant_restore", shard_count=1)

        installed = wait_until(ready, timeout_s=90)
        assert installed and installed[0] == target.table_ids["tenant_restore"]

        def current_endpoint():
            current = target.metadata_stable_leader_id(timeout_s=45)
            assert current is not None
            assert wait_until(ready, timeout_s=90) == installed
            return bases[current - 1]

        try:
            run("large-interrupt", current_endpoint(), password)
            for index in range(3):
                _stop(target, False, index)
                target.restart_crashed_node(metadata=False, index=index)
                assert wait_until(target.all_data_nodes_registered, timeout_s=60)
                run("large-checkpoint", current_endpoint(), password, voter=index + 1)
            run("large-resume", current_endpoint(), password)
            run("large-verify", current_endpoint(), password)
        finally:
            counts = _restore_diagnostics(
                _restore_log_lines([*target.metadata_log_paths, *target.data_log_paths])
            )
            for (phase, error), count in sorted(counts.items()):
                print("tenant restore", phase, error, count, flush=True)
        target.assert_processes_alive()


def _check_retained_tenant_backups(root, reports):
    with pytest.MonkeyPatch.context() as env:
        env.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        import verify_key_retirement_evidence as fleet
        from recovery import tenant_backups

        pins = [
            dict(
                ref="chain", base="base", segment="segment", inventory="inventory.json"
            ),
            dict(ref="merged", base="merged", inventory="merged.json"),
            dict(ref="rotated", base="rotated", inventory="rotated.json"),
        ]
        for pin in pins:
            pin["sha256"] = reports[pin["inventory"]]
        tenant_backups.validate_pins(pins, root)
        roots = tenant_backups.validate_roots(["."], root, set())
        entry = dict(tenant_backups=pins, tenant_backup_roots=roots)
        scan = fleet.FleetEvidence({"fixture"}, manifest=True)
        sources = []
        assert fleet.match_tenant_backups(entry, {"copies": []}, sources, scan) == 7
        assert fleet.current_generations(sources)
        assert [role["ref"] for key, role in scan.matches if key == "fixture"] == [
            "chain",
            "merged",
            "rotated",
        ]
        return [
            (c["role"], c["key_reference"], c["key_version"], c["member"])
            for row in scan.resources
            for c in row["components"]
        ]


def _check_tenant_streamed_snapshot(recovery_cluster, tmp_path, *, offline=None):
    def fresh_key():
        return base64.b64encode(secrets.token_bytes(32)).decode()

    def digest(name):
        with (tmp_path / name).open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    def run(op, url="offline", **payload):
        _run_tenant_probe(
            "TestTenantRotatingStream",
            op,
            url,
            str(tmp_path),
            input=json.dumps(payload),
            timeout=90,
        )

    key, segment_key = fresh_key(), fresh_key()
    with recovery_cluster() as source:
        base = _install_document_cluster(
            source,
            3,
            documents=True,
            delivery=True,
            recovery=True,
            rows_per_tenant=9,
            transaction_limits={"statements": 129, "tables": 1},
        )[0]
        password = secrets.token_urlsafe(24)
        grant, _, _ = _tenant_worker(
            source, base, ["tenant_docs"], password=password, replication=True
        )
        grant(export_rows=True, raw_changes=True, sql_transactions=True)
        run(
            "tenant-stream-export",
            base,
            password=password,
            key=key,
            SegmentKey=segment_key,
        )
        pins = {"BaseSHA256": digest("base"), "SegmentSHA256": digest("segment")}
        source.assert_processes_alive()

    # Recreate schema and permissions on a fresh cluster. The destination
    # writer has neither permission to read the source nor a log grant.
    with recovery_cluster() as target:
        base = _install_document_cluster(
            target, 2, documents=True, delivery=True, recovery=True
        )[0]
        password = secrets.token_urlsafe(24)
        grant, sql, _ = _tenant_worker(
            target, base, ["tenant_restore"], password=password
        )
        grant(restore_rows=True)
        sql("SELECT label FROM tenant_docs", expected=403)
        merged_key, replacement = fresh_key(), fresh_key()
        run(
            "tenant-stream-merge",
            key=key,
            SegmentKey=segment_key,
            DestinationKey=merged_key,
            pins=pins,
        )
        reports = {"inventory.json": digest("inventory.json")}
        merged_digest = digest("merged")
        run(
            "tenant-stream-rekey",
            key=merged_key,
            DestinationKey=replacement,
            SourceSHA256=merged_digest,
        )
        reports["merged.json"] = digest("merged.json")
        rotated_digest = digest("rotated")
        run(
            "tenant-stream-restore",
            base,
            password=password,
            key=replacement,
            SourceSHA256=rotated_digest,
        )
        reports["rotated.json"] = digest("rotated.json")
        labels = [f"added-{i:03d}" for i in range(129)]
        labels.extend(row_label("t0", i) for i in range(9))

        def verify_rows():
            denied = sql("SELECT label FROM tenant_docs", expected=403)
            assert "rows" not in denied
            assert sql("SELECT count(*) FROM tenant_restore")["rows"] == [["138"]]
            result = sql(
                "SELECT label FROM tenant_restore ORDER BY label", limit=len(labels) + 1
            )
            assert result["rows"] == [[label] for label in labels]
            target.assert_processes_alive()
            return len(result["rows"])

        def ready():
            return target.fully_replicated_topology("tenant_restore", shard_count=1)

        topology = wait_until(ready, timeout_s=90)
        assert topology and topology[0] == target.table_ids["tenant_restore"]
        verify_rows()
        # Drop every running owner and catalog at the same cut. No source
        # process, restore request or grant reissue can repair the readback.
        processes = [*target.data_procs, *target.metadata_procs]
        for process in processes:
            process.kill()
        for process in processes:
            process.wait(timeout=10)
        if offline is not None:
            target.remount_stopped_volume(offline)
        target.restart_crashed_nodes(metadata=True, indices=range(3))
        assert target.metadata_stable_leader_id(timeout_s=45)
        target.restart_crashed_nodes(metadata=False, indices=range(3))
        assert wait_until(target.all_data_nodes_registered, timeout_s=60)
        assert wait_until(ready, timeout_s=90) == topology
        # Verify all retained generations after the destination remount,
        # using report digests saved outside the volume before the crash.
        members = _check_retained_tenant_backups(tmp_path, reports)
        assert members == [
            ("base", "fixture", "1", pins["BaseSHA256"]),
            ("segment", "fixture", "2", pins["SegmentSHA256"]),
            ("base", "fixture", "3", merged_digest),
            ("base", "fixture", "4", rotated_digest),
        ]
        return dict(
            inventory_members=len(members),
            restarted_processes=len(processes),
            remounts=int(offline is not None),
            readback_rows=verify_rows(),
            source_status=403,
        )


def test_tenant_snapshot_and_log(tenant_cluster):
    _check_tenant_snapshot_and_log(tenant_cluster)


def _check_tenant_snapshot_and_log(c):
    base, peer, third = _install_document_cluster(c, 3, documents=True, delivery=True)
    password = secrets.token_urlsafe(24)
    grant, sql, command = _tenant_worker(
        c, base, ["tenant_docs"], replication=True, password=password
    )
    export = "EXPORT TENANT DOCUMENTS"
    log = "READ TENANT LOG"
    grant()
    command(export, {}, 403)
    command(log, {}, 403)
    grant(export_rows=True, raw_changes=True)
    key = f"t/{_encode(b't0')}/Yg"
    first = command(export, {"limit": 1})
    assert first["next"] == f"t/{_encode(b't0')}/YQ"
    assert first["rows"][first["next"]]["label"] == "t0"

    def resume(page):
        return {
            "after": page["next"],
            "head": page["head"],
            "scope": page["scope"],
            "limit": 1,
        }

    def read(page, expected=200):
        return command(
            log,
            {"after": page.get("cursor", page["head"]), "scope": page["scope"]},
            expected,
        )

    assert command(export, resume(first))["rows"] == {}
    command(export, {**resume(first), "after": f"t/{_encode(b't1')}/YQ"}, 403)
    sql(
        "INSERT INTO tenant_docs (_id,account,label,embedding) VALUES ($1,'t0','first','[1,0]')",
        [key],
    )
    command(export, resume(first), 409)
    one = command(export, {"limit": 1})
    two = command(export, resume(one))
    assert list(two["rows"]) == [key]
    assert command(export, resume(two))["next"] == ""
    sql("UPDATE tenant_docs SET label='second' WHERE _id=$1", [key])
    sql("DELETE FROM tenant_docs WHERE _id=$1", [key])
    for label in ("first", "second"):
        first = read(first)
        assert first["entry"]["inserts"][key]["label"] == label
        assert first["entry"]["first"] == first["entry"]["last"] == first["cursor"]
    deleted = read(first)
    assert deleted["entry"]["deletes"] == [key] and not deleted["entry"]["inserts"]
    assert read(deleted)["entry"] is None
    assert command(log, {})["head"] == deleted["cursor"]
    # A logical transaction spans multiple durable positions. Only the
    # privileged log exposes exact keys for deletes.
    keys = [f"t/{_encode(b't0')}/{_encode(f'bulk{i}'.encode())}" for i in range(129)]
    values = ",".join(f"('{k}', 't0', 'bulk', '[1,0]')" for k in keys)
    sql("INSERT INTO tenant_docs (_id,account,label,embedding) VALUES " + values)
    cursor = deleted
    for field in ("inserts", "deletes"):
        if field == "deletes":
            sql("DELETE FROM tenant_docs WHERE label='bulk'")
        start = cursor["cursor"]
        seen = set()
        for size in (128, 1):
            cursor = read(cursor)
            entry = cursor["entry"]
            assert (entry["first"], entry["last"]) == (start + 1, start + 2)
            assert len(entry[field]) == size
            seen.update(entry[field])
        assert seen == set(keys)
    public = command("POLL TENANT CHANGES", {"after": start, "limit": 2})
    assert len(public["events"]) == 2
    assert all(e["invalidate"] and not e["keys"] for e in public["events"])

    # The signed gateway reader is recognized on every ingress. A local
    # account and its replication cursor stay bound to its user instance.
    def gateway(endpoint, params, expected=200):
        response = requests.post(
            endpoint + "/sql",
            headers=_headers("t0", "tenant_docs"),
            json={
                "statement": export + " $1 ON $2",
                "parameters": [params, "tenant_docs"],
            },
            timeout=20,
        )
        assert response.status_code == expected, response.text[:190]
        if expected == 200:
            return json.loads(response.json()["rows"][0][0])

    page = gateway(base, {"limit": 1})
    assert len(page["rows"]) == 1
    current = command(export, {})
    _stop(c, True, 0)
    assert c.metadata_leader_id(timeout_s=45) in (2, 3)
    assert gateway(peer, resume(page))["rows"] == {}
    gateway(third, resume(current), 409)
    c.restart_crashed_node(metadata=True, index=0)
    assert c.metadata_stable_leader_id(timeout_s=30)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    assert command(export, resume(current))["rows"] == {}
    assert read(deleted)["entry"]["sequence"] == deleted["cursor"] + 1
    if os.getenv("ANTFLY_TENANT_SDK_PROBE"):
        _run_tenant_probe(
            "TestTenantNativeDelivery",
            "tenant-delivery",
            base,
            input=json.dumps(
                {
                    "password": password,
                    "cursor": {"scope": deleted["scope"], "after": deleted["cursor"]},
                }
            ),
            timeout=45,
        )
    grant(export_rows=True, raw_changes=True)
    command(export, resume(current), 409)
    read(first, 409)
    grant(export_rows=True)
    command(log, {}, 403)
    assert len(command(export, {})["rows"]) == 1
    c.assert_processes_alive()


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_WASMTIME_LIB"),
    reason="requires Wasmtime C library and Python wat2wasm",
)
def test_tenant_wasm_jobs(tenant_cluster):
    import base64

    import wasmtime

    c = tenant_cluster
    base = _install_document_cluster(c, 2, documents=True, delivery=True)[0]
    grant, sql, command = _tenant_worker(c, base, ["tenant_docs"])
    grant(raw_changes=True)
    command("READ TENANT LOG", {}, 403)
    key = f"t/{_encode(b't0')}/YQ"

    def task(name, field="label", body="", imports=""):
        output = json.dumps({"patches": [{field: "transformed"}]}).encode()
        text = "".join(f"\\{byte:02x}" for byte in output)
        wat = f"""(module {imports}
            (memory (export "memory") 16)
            (data (i32.const 1024) "{text}")
            (func (export "antfly_extension_alloc") (param i32) (result i32) i32.const 2048)
            (func (export "antfly_extension_free_buffer") (param i32 i32))
            (func (export "antfly_transform") (param i32 i32 i32 i32) (result i64)
              local.get 3 i32.const 13 i32.lt_u if unreachable end
              local.get 2 i32.load8_u i32.const 123 i32.ne if unreachable end
              local.get 2 i32.load8_u offset=2 i32.const 100 i32.ne if unreachable end
              {body} i64.const {(len(output) << 32) + 1024}))"""
        return {
            "id": name,
            "task": "wasm",
            "keys": [key],
            "module": base64.b64encode(wasmtime.wat2wasm(wat)).decode(),
        }

    def run(data, expected):
        assert command("SUBMIT TENANT JOB", data)["status"] == "pending"

        def status():
            result = command("TENANT JOB STATUS", {"id": data["id"]})
            assert result["status"] in ("pending", expected), result
            return result if result["status"] == expected else None

        assert wait_until(status, timeout_s=40)

    command("SUBMIT TENANT JOB", task("no_grant"), 403)
    grant(wasm_jobs=True)
    command(
        "SUBMIT TENANT JOB",
        {**task("foreign"), "keys": [f"t/{_encode(b't1')}/YQ"]},
        403,
    )
    run(task("patch"), "completed")
    assert sql("SELECT label FROM tenant_docs")["rows"] == [["transformed"]]
    run(task("owner", "account"), "failed")
    run(task("capability", imports='(import "env" "db" (func))'), "failed")
    run(task("loop", body="(loop br 0)"), "failed")
    run(task("invalid_result", body="i64.const -1 return"), "failed")
    assert sql("SELECT account,label FROM tenant_docs")["rows"] == [
        ["t0", "transformed"]
    ]
    c.assert_processes_alive()


def test_tenant_document_grant_withdrawal(tenant_cluster):
    _check_document_grant_withdrawal(tenant_cluster)


@e2e_resource("antfly_process")
def test_encrypted_tenant_document_grant_withdrawal(request, monkeypatch):
    _check_encrypted_tenant(
        request, monkeypatch, "tenant-withdrawal", _check_document_grant_withdrawal
    )


def _check_encrypted_tenant(request, monkeypatch, name, check):
    from encrypted_volumes import encrypted_image

    with encrypted_image(name) as work:
        monkeypatch.setenv("TMPDIR", str(work))
        with _tenant_cluster(request, monkeypatch, encrypted_root=work) as cluster:
            assert work.is_mount() and cluster.root.stat().st_dev == work.stat().st_dev
            check(cluster)
    record_volume_evidence(request)


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_SDK_PROBE"), reason="requires the Go tenant SDK probe"
)
@pytest.mark.parametrize("operation", ["transaction", "backup", "delivery"])
def test_encrypted_tenant_sdk(request, monkeypatch, operation):
    check = {
        "transaction": _check_tenant_transaction,
        "backup": _check_tenant_restore_and_transform,
        "delivery": _check_tenant_snapshot_and_log,
    }[operation]
    _check_encrypted_tenant(request, monkeypatch, "tenant-" + operation, check)


def _check_document_grant_withdrawal(c):
    endpoints = _install_document_cluster(c, 3, documents=True)
    key = "t/" + _encode(b"t0") + "/YQ"
    path = "/tables/tenant_docs"
    cursor = {"search_after": [key], "fields": ["label"]}
    poll = {
        "statement": "POLL TENANT CHANGES $1 ON $2",
        "parameters": [{"after": 0}, "tenant_docs"],
    }

    def read(base, route, body, expected, tenant="t0"):
        # Registration can precede routing convergence after rolling restart.
        # Only replay reads, never a mutation or an authorization decision.
        deadline = time.monotonic() + 30
        while True:
            response = requests.post(
                base + route,
                headers=_headers(tenant, "tenant_docs"),
                json=body,
                allow_redirects=False,
                timeout=15,
            )
            # Restart a whole read-only SELECT on a retryable snapshot conflict.
            retry_select = body.get("statement", "").startswith(
                "SELECT "
            ) and retryable_snapshot_conflict(response)
            if (
                (response.status_code != 503 and not retry_select)
                or route.endswith("/batch")
                or time.monotonic() >= deadline
            ):
                break
            time.sleep(0.15)
        assert response.status_code == expected, (
            route,
            response.status_code,
            response.text[:350],
            [
                line
                for line in c.debug_logs().splitlines()
                if "tenant document request unavailable" in line
                or "tenant checkpoint" in line
            ][-3:],
        )
        if expected == 403:
            assert "rows" not in response.json() and "responses" not in response.json()
            assert key not in response.text
        return response.json()

    for base in endpoints:
        result = read(
            base, "/sql", {"statement": "SELECT account, label FROM tenant_docs"}, 200
        )
        assert result["rows"] == [["t0", "t0"]]
        page = read(base, path + "/query", {"fields": ["label"]}, 200)
        hits = page["responses"][0]["hits"]
        assert hits["total"]["value"] == 1
        assert hits["hits"][0]["_source"] == {"label": "t0"}
        assert hits["hits"][0]["_sort"] == [key]
        lookup = base + path + "/documents/" + key.replace("/", "%2F")
        for who, expected in (("t0", 200), ("t1", 403)):
            image = requests.get(
                lookup,
                headers=_headers(who, "tenant_docs"),
                allow_redirects=False,
                timeout=15,
            )
            assert image.status_code == expected, (image.status_code, image.text[:300])
            if expected == 200:
                assert image.json()["account"] == "t0"
            else:
                assert "label" not in image.json()
        read(base, path + "/query", cursor, 403, "t1")
        read(base, path + "/batch", {"deletes": [key]}, 403)
        read(base, "/sql", poll, 200)
        read(
            base,
            "/sql",
            {
                "statement": "DELETE FROM tenant_docs WHERE _id = $1",
                "parameters": [key],
            },
            403,
        )
        job = {**poll, "parameters": [{"job": 3, "images": True}, "tenant_docs"]}
        assert json.loads(read(base, "/sql", job, 200)["rows"][0][0])["events"] == []

    # Model losing a colocated metadata voter and grant-shard voter. Keep
    # both down until the surviving quorum has committed a revocation.
    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    group = next(
        int(row["group_id"])
        for row in c.metadata_snapshot(leader - 1)["ranges"]
        if int(row["table_id"]) == c.table_ids["tenant_grants"]
    )
    old = int(c.wait_for_group_leader(group)["leader_store_id"])
    _stop(c, True, leader - 1)
    _stop(c, False, old - 4)
    successor = c.metadata_leader_id(timeout_s=45)
    assert successor and successor != leader

    def owner():
        return next(
            (
                int(s["leader_store_id"])
                for s in c.metadata_snapshot(successor - 1)["merged_group_statuses"]
                if int(s["group_id"]) == group
                and s["leader_known"]
                and int(s["leader_store_id"]) not in (0, old)
            ),
            None,
        )

    serving = wait_until(owner, timeout_s=60)
    assert serving
    assert read(
        endpoints[successor - 1],
        "/sql",
        {"statement": "SELECT label FROM tenant_docs"},
        200,
    )["rows"] == [["t0"]]
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        grant = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
        result = admin.post(
            c.data_api_urls[serving - 4] + "/tables/tenant_grants/batch",
            json={
                "sync_level": "write",
                "inserts": {
                    grant: {"enabled": False, "revision": 1, "audience_id": "red"}
                },
            },
            timeout=30,
        )
        assert result.status_code in (200, 201, 202), (
            result.status_code,
            result.text[:180],
        )
    read(endpoints[successor - 1], "/sql", job, 403)
    c.restart_crashed_node(metadata=False, index=old - 4)
    c.restart_crashed_node(metadata=True, index=leader - 1)
    assert c.metadata_stable_leader_id(timeout_s=45)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    for base in endpoints:
        read(base, path + "/query", cursor, 403)
        read(base, "/sql", poll, 403)
        read(base, "/sql", job, 403)
        page = read(
            base, path + "/query", {"vector": [1, 0], "fields": ["label"]}, 200, "t1"
        )
        assert page["responses"][0]["hits"]["hits"][0]["_source"] == {"label": "t1"}
    c.assert_processes_alive()


def test_tenant_outage_observation(tenant_cluster):
    c = tenant_cluster
    endpoints = _install_document_cluster(c, 3)
    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    group = next(
        int(row["group_id"])
        for row in c.metadata_snapshot(leader - 1)["ranges"]
        if int(row["table_id"]) == c.table_ids["tenant_docs"]
    )
    owner = int(c.wait_for_group_leader(group)["leader_store_id"]) - 4

    def lose():
        _stop(c, True, leader - 1)
        _stop(c, False, owner)

    def rejoin():
        c.restart_crashed_node(metadata=False, index=owner)
        c.restart_crashed_node(metadata=True, index=leader - 1)

    report = observe_outage(
        endpoints,
        leader - 1,
        lambda tenant: _headers(tenant, "tenant_docs"),
        minimum=5,
        timeout=100,
        max_interruption=45,
        on_ready=lose,
        on_confirmed=rejoin,
    )
    assert report["observed_offline_s"] >= 5
    assert all(
        count >= 2 for i, count in enumerate(report["during_checks"]) if i != leader - 1
    )
    assert c.metadata_stable_leader_id(timeout_s=30)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    c.assert_processes_alive()


def test_tenant_data_only_outage(tenant_cluster):
    c = tenant_cluster
    tenants = int(os.getenv("ANTFLY_TENANT_OUTAGE_SCALE", "24"))
    assert 3 <= tenants <= 100000
    endpoints = _install_document_cluster(c, tenants, rows_per_tenant=4)
    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    group = next(
        int(row["group_id"])
        for row in c.metadata_snapshot(leader - 1)["ranges"]
        if int(row["table_id"]) == c.table_ids["tenant_grants"]
    )
    owner = int(c.wait_for_group_leader(group)["leader_store_id"]) - 4
    report = observe_outage(
        endpoints,
        None,
        lambda tenant: _headers(tenant, "tenant_docs"),
        data_root=c.data_api_urls[owner],
        minimum=5,
        timeout=100 + tenants / 2,
        max_interruption=45,
        clients=6,
        tenants=tenants,
        min_tenants_per_ingress=tenants,
        rows_per_tenant=4,
        on_ready=lambda: _stop(c, False, owner),
        on_confirmed=lambda: c.restart_crashed_node(metadata=False, index=owner),
    )
    assert report["observed_offline_s"] >= 5
    assert report["verified_rows"] == sum(report["verified_pairs"]) * 4
    assert report["verified_tenants"] == [tenants] * len(endpoints)
    assert all(n >= tenants for n in report["verified_pairs"])
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    c.assert_processes_alive()


def _rotating_outages(c, endpoints, tenants, events):
    results = []
    for index in range(3):
        host = f"pair-{index}"

        def lose(slot=index, target=host):
            _stop(c, True, slot)
            _stop(c, False, slot)
            events.append(
                {
                    "host": target,
                    "event_id": secrets.token_hex(16),
                    "down_unix": time.time(),
                }
            )

        def rejoin(slot=index):
            events[-1]["up_unix"] = time.time()
            c.restart_crashed_node(metadata=False, index=slot)
            c.restart_crashed_node(metadata=True, index=slot)

        report = observe_outage(
            endpoints,
            index,
            lambda tenant: _headers(tenant, "tenant_docs"),
            minimum=5,
            timeout=110 + tenants,
            max_interruption=45,
            clients=6,
            tenants=tenants,
            rows_per_tenant=4,
            min_pairs_per_second=0.05,
            min_tenants_per_ingress=tenants,
            on_ready=lose,
            on_confirmed=rejoin,
        )
        assert report["verified_rows"] == sum(report["verified_pairs"]) * 4
        assert report["verified_tenants"] == [
            0 if i == index else tenants for i in range(3)
        ]
        assert all(
            v >= tenants if i != index else v == 0
            for i, v in enumerate(report["verified_pairs"])
        )
        assert c.metadata_stable_leader_id(timeout_s=30)
        assert wait_until(c.all_data_nodes_registered, timeout_s=45)
        c.assert_processes_alive()
        results.append({**report, "host": host})
    return results


def test_tenant_rotating_outages_under_load(tenant_cluster, tmp_path):
    """Exercise the evidence chain with local outages, in a separate signature domain."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey
    from tenant_capacity import outage_plan
    from tenant_controller import publish_events, publish_placement
    from tenant_evidence import ControllerRecords, kind, write_record
    from tenant_qualification import verify

    c = tenant_cluster
    tenants = int(os.getenv("ANTFLY_TENANT_QUALIFICATION_TENANTS", "24"))
    assert 6 <= tenants <= 10000
    directory = tmp_path
    if location := os.getenv("ANTFLY_TENANT_QUALIFICATION_OUTPUT"):
        directory = Path(location)
        directory.mkdir()
    placement = directory / "inventory.json"
    events = directory / "events.json"
    report = directory / "result.json"

    def signing_key(name):
        key = MLDSA87PrivateKey.generate()
        public = directory / (name + ".pem")
        public.write_bytes(
            key.public_key().public_bytes(
                serialization.Encoding.PEM,
                serialization.PublicFormat.SubjectPublicKeyInfo,
            )
        )
        return key, public

    signer, public = signing_key("controller")
    measurement, pinned = signing_key("measurement")
    with open(c.cli_binary, "rb") as binary:
        revision = hashlib.file_digest(binary, "sha256").hexdigest()
    policy = {
        "revision": revision,
        "deployment": "loopback",
        "tenants": tenants,
        "rows_per_tenant": 4,
        "clients": 6,
        "max_age_seconds": 86400,
        "rounds": 1,
        "duration_seconds": 1,
        "min_qps": 1,
        "max_p99_ms": 15000,
        "max_retries": 100,
        "max_other_p99_ratio": 50,
        "min_offline_seconds": 5,
        "max_peer_gap_seconds": 45,
        "min_outage_pairs_per_second": 0.05,
        "min_outage_tenants_per_ingress": tenants,
    }
    (directory / "policy.json").write_text(json.dumps(policy, indent=2))
    endpoints = _install_document_cluster(c, tenants, rows_per_tenant=4)
    hosts = [f"pair-{i}" for i in range(3)]
    inventory = {
        "ingress": dict(zip(endpoints, hosts, strict=True)),
        "replicas": {table: hosts for table in c.table_ids},
    }
    publish_placement(
        placement,
        signer,
        inventory,
        "loopback",
        revision,
        time.time() + 4 * (tenants + 300),
        local_processes=True,
    )
    controller = ControllerRecords(public, placement, local_processes=True)
    summary, _ = outage_plan(endpoints, controller.inventory, [], [], complete=True)
    start = time.time()
    log = []
    observations = _rotating_outages(c, endpoints, tenants, log)
    publish_events(events, signer, controller, {**controller.challenge, "events": log})
    records = controller.verify_outages(events, observations)
    passes = measure(
        endpoints,
        tenants,
        6,
        lambda tenant: _headers(tenant, "tenant_docs"),
        duration_seconds=policy["duration_seconds"],
        rows_per_tenant=4,
    )
    write_record(
        report,
        {
            "kind": kind("qualification", True),
            "started_unix": start,
            "finished_unix": time.time(),
            "endpoints": endpoints,
            "placement": {
                **summary,
                "source": "signed_controller_records",
                "records": records,
            },
            "outages": observations,
            "passes": passes,
            "objectives": policy,
        },
        measurement,
    )
    args = report, pinned, public, placement, events, policy
    with pytest.raises(ValueError, match="expected antfly-tenant-qualification-v1"):
        verify(*args)
    result = verify(*args, local_processes=True)
    assert result["process_pairs"] == 3
    print("tenant_local_qualification", json.dumps(result), flush=True)


def test_outage_requires_transport_loss_and_exact_authorization(monkeypatch):
    def check(*responses):
        sequence = iter(responses)

        def send(*args, **kwargs):
            value = next(sequence)
            if isinstance(value, Exception):
                raise value
            response = requests.Response()
            response.status_code, data = value
            response._content = json.dumps(data).encode()
            return response

        monkeypatch.setattr(requests.Session, "post", send)
        return probe_outage_endpoint("https://test.invalid/db/v1", 0, lambda _: {})

    allowed = (200, {"rows": [["t0", "t0"]]})
    assert check(allowed, (403, {})) == "ok"
    assert check(requests.ConnectionError()) == "offline"
    assert check(allowed, requests.Timeout()) == "unavailable"
    assert check((503, {})) == "unavailable"
    assert check((409, {"code": "40001", "retryable": True})) == "unavailable"
    with pytest.raises(requests.exceptions.SSLError):
        check(requests.exceptions.SSLError())
    for invalid in (
        ((200, {"rows": [["t1", "t1"]]}),),
        (allowed, allowed),
        (allowed, (403, {"rows": []})),
        ((503, {"rows": []}),),
        ((409, {"code": "40001", "retryable": True, "rows": []}),),
        ((409, {"code": "40001", "retryable": False}),),
        ((500, {"code": "XX000"}),),
    ):
        with pytest.raises(RuntimeError):
            check(*invalid)


def test_capacity_physical_inventory():
    endpoints = ["https://a/db/v1", "https://b/db/v1"]
    inventory = {
        "ingress": dict(zip(endpoints, ["m1", "m2"], strict=True)),
        "replicas": {"grants": ["a", "b"], "docs": ["b", "c"]},
    }
    assert placement_report(endpoints, inventory) == {
        "source": "operator_inventory",
        "ingress_hosts": 2,
        "data_hosts": 3,
        "replica_groups": 2,
    }
    with pytest.raises(ValueError, match="endpoints"):
        placement_report(endpoints[:1], inventory)
    for bad in (
        {"ingress": dict.fromkeys(endpoints, "m1")},
        {"replicas": {"docs": ["A", " a "]}},
    ):
        with pytest.raises(ValueError, match="colocated"):
            placement_report(endpoints, {**inventory, **bad})


def test_outage_inventory_and_event_windows():
    roots = ["a", "b", "c"]
    inv = {
        "ingress": {k: k for k in roots},
        "replicas": {"docs": roots, "grants": ["A", "b"]},
    }
    with pytest.raises(ValueError, match="quorum"):
        outage_placement(roots, inv, "a")
    assert outage_placement(roots, inv, "c") == "c"
    report = {"host": "c", "offline_unix": 12, "confirmed_unix": 19}
    event = {"event_id": "host-3", "host": "c", "down_unix": 10, "up_unix": 17}
    for events in (
        [],
        [event, event],
        [{**event, "host": "a"}],
        [{**event, "up_unix": 16}],
        [{**event, "down_unix": float("nan")}],
    ):
        with pytest.raises(ValueError):
            correlate_host_events([report], events, 5)
    correlate_host_events([report], [event], 5)
    assert report["operator_event_id"] == "host-3"


def test_capacity_report_requires_all_objectives(monkeypatch, tmp_path):
    import sys

    import tenant_capacity

    endpoints = [f"https://{host}.example.com/db/v1" for host in "abc"]
    hosts = list("abc")
    inv = tmp_path / "placement.json"
    events = tmp_path / "events.json"
    report = tmp_path / "result.json"
    inv.write_text(
        json.dumps(
            {
                "ingress": dict(zip(endpoints, hosts, strict=True)),
                "replicas": {"docs": hosts, "grants": hosts},
            }
        )
    )
    events.write_text(
        json.dumps(
            [
                {"event_id": f"event-{i}", "host": h, "down_unix": 9, "up_unix": 17}
                for i, h in enumerate(hosts)
            ]
        )
    )
    argv = [
        "tenant_capacity",
        "--tenants",
        "24",
        "--rows-per-tenant",
        "8",
        "--placement",
        str(inv),
        "--host-events",
        str(events),
        "--min-qps",
        "10",
        "--report",
        str(report),
    ]
    for url in endpoints:
        argv.extend(["--endpoint", url, "--observe-outage", url])
    secret = secrets.token_hex(32)
    monkeypatch.setenv("ANTFLY_TENANT_CAPACITY_SECRET", secret)
    monkeypatch.setattr(sys, "argv", argv)

    def observed(roots, index, headers, **kwargs):
        assert (
            roots == endpoints
            and kwargs["rows_per_tenant"] == 8
            and kwargs["tenants"] == 24
        )
        return {"endpoint": index, "offline_unix": 10, "confirmed_unix": 16}

    monkeypatch.setattr(tenant_capacity, "observe_outage", observed)
    run = {"round": 0, "hot": False, "qps": 9}
    monkeypatch.setattr(tenant_capacity, "measure", lambda *a, **kw: [run])
    with pytest.raises(RuntimeError, match="reads/s"):
        tenant_capacity.main()
    assert not report.exists()
    run["qps"] = 12
    tenant_capacity.main()
    data = json.loads(report.read_text())
    assert secret not in report.read_text()
    assert data["objectives"]["min_qps"] == 10
    assert [sample["operator_event_id"] for sample in data["outages"]] == [
        "event-0",
        "event-1",
        "event-2",
    ]


def test_capacity_objectives_check_each_endpoint_and_pass():
    sample = {
        "round": 0,
        "hot": False,
        "qps": 100,
        "retries": 0,
        "per_endpoint_p99_ms": [30, 40],
    }
    hot = {
        **sample,
        "hot": True,
        "qps": 90,
        "retries": 1,
        "per_endpoint_p99_ms": [30, 80],
        "other_p99_ratio": 1.25,
    }
    qualify([sample, hot], min_qps=90, max_p99_ms=80, max_retries=1)
    qualify([sample, hot], max_other_p99_ratio=1.25)
    for ratio in (None, 1.26, float("nan")):
        with pytest.raises(RuntimeError, match="other tenants"):
            qualify(
                [sample, {**hot, "other_p99_ratio": ratio}], max_other_p99_ratio=1.25
            )
    with pytest.raises(RuntimeError, match="endpoint 1"):
        qualify([sample, hot], max_p99_ms=75)
    with pytest.raises(RuntimeError, match="reads/s"):
        qualify([sample, hot], min_qps=95)
    with pytest.raises(RuntimeError, match="retries"):
        qualify([sample, hot], max_retries=0)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_CLUSTER_SCALE"),
    reason="opt-in replicated tenant capacity run",
)
def test_tenant_cluster_capacity(tenant_cluster):
    c = tenant_cluster
    n = int(os.environ["ANTFLY_TENANT_CLUSTER_SCALE"])
    assert 3 <= n <= 100000
    rows = int(os.getenv("ANTFLY_TENANT_CLUSTER_ROWS", "1"))
    assert 1 <= rows <= 128
    endpoints = _install_document_cluster(c, n, rows_per_tenant=rows)
    duration = float(os.getenv("ANTFLY_TENANT_CLUSTER_DURATION_SECONDS", "0"))
    report = measure(
        endpoints,
        n,
        6,
        lambda tenant: _headers(tenant, "tenant_docs"),
        duration_seconds=duration,
        rows_per_tenant=rows,
    )
    assert len(report) >= 2 and len(report) % 2 == 0
    assert [run["reads"] for run in report] == [n, 2 * n] * (len(report) // 2)
    for run in report:
        assert run["verified_rows"] == run["reads"] * rows
        assert run["other_reads"] == n - 1
        assert run["other_p99_ms"] > 0 and run["other_p99_ratio"] > 0
        assert sum(run["per_endpoint"]) == run["reads"]
        assert len(run["per_endpoint_p99_ms"]) == len(endpoints)
    c.assert_processes_alive()


def test_tenant_gateway_sdk(tenant_cluster):
    """Exercise the Go issuer, operator grant CAS and Zig verifier together."""
    _check_tenant_gateway_sdk(tenant_cluster)


@e2e_resource("antfly_process")
def test_encrypted_tenant_gateway_sdk(request, monkeypatch):
    _check_encrypted_tenant(
        request, monkeypatch, "tenant-gateway", _check_tenant_gateway_sdk
    )


def _check_tenant_gateway_sdk(c):
    bases = _install_document_cluster(c, 2, documents=True)
    leader = c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    headers = {
        **_headers("t0", "tenant_docs"),
        "X-Antfly-SQL-Probe": "12",
        "X-Antfly-SQL-Fence": "capability-probe-v12",
    }
    url = bases[leader - 1] + "/sql"
    probe = requests.post(url, headers=headers, timeout=10)
    assert probe.status_code == 204, probe.text[:160]
    assert probe.headers["X-Antfly-SQL-Capability"] == "12"
    assert probe.headers["X-Antfly-SQL-Completion"]
    for extra, body in [
        ({"X-Antfly-SQL-Settlement": "12"}, None),
        (_headers("ungranted", "tenant_docs"), None),
        ({}, b'{"statement":"SELECT 1"}'),
    ]:
        rejected = requests.post(
            url, headers={**headers, **extra}, data=body, timeout=10
        )
        assert rejected.status_code == 403
    if os.getenv("ANTFLY_TENANT_SDK_PROBE"):
        _run_tenant_probe(
            "TestTenantGatewayNative",
            "tenant-gateway",
            bases[leader - 1],
            input="",
            timeout=180,
        )
        return
    subprocess.run(
        [
            "go",
            "test",
            ".",
            "-run",
            "^TestTenantGatewayNative$",
            "-count=1",
            "-args",
            "tenant-gateway",
            bases[leader - 1],
        ],
        cwd=Path(__file__).resolve().parents[3] / "go/pkg/sdk",
        env={**os.environ, "GOWORK": "off", "GOEXPERIMENT": "simd"},
        check=True,
        timeout=180,
    )
