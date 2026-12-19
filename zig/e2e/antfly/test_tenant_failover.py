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

import json
import os
import secrets
import time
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
from helpers import wait_until
from tenant_capacity import encode as _encode
from tenant_capacity import measure, signed_headers
from test_backup_restore import (
    ThreeByThreeBackupCluster,
    _create_cluster_table_when_admitted,
    _seed_cluster_docs_when_writable,
)


class TenantCluster(ThreeByThreeBackupCluster):
    auth_enabled = True

    def _data_command(self, index):
        return [*super()._data_command(index), "--auth", "true"]


@pytest.fixture
@e2e_resource("antfly_process")
def tenant_cluster(request, monkeypatch):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file():
        pytest.skip("build antfly for the six-process tenant test")
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secrets.token_hex(32))
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", "tenant-e2e")
    cluster = TenantCluster(binary)
    try:
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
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


def _install_tenant_policy(c, admin, table_id, column="tenant_id"):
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
        "CREATE POLICY app_access ON tenant_docs AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)"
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
        "tenant_docs",
    )
    ddl("ALTER TABLE tenant_docs ENABLE ROW LEVEL SECURITY")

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


def _install_document_cluster(c, n, *, documents=False):
    column = "account" if documents else "tenant_id"
    schema = {
        "storage_mode": "document",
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
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            c, admin, "tenant_grants", {"num_shards": 1}
        )
        _create_cluster_table_when_admitted(
            c, admin, "tenant_docs", {"num_shards": 1, "schema": schema}
        )
        for offset in range(0, n, 250):
            grants = {}
            docs = {}
            for i in range(offset, min(n, offset + 250)):
                tenant = f"t{i}"
                encoded = _encode(tenant.encode())
                docs[f"t/{encoded}/YQ"] = {
                    column: tenant,
                    "label": tenant,
                    "embedding": "[1,0]",
                }
                grants[f"v1/{encoded}/" + _encode(b"trusted:tenant-e2e:reader")] = {
                    "enabled": True,
                    "revision": 1,
                    "audience_id": "red",
                }
            for table, data in (("tenant_docs", docs), ("tenant_grants", grants)):
                _seed_cluster_docs_when_writable(c, admin, table, data, timeout_s=60)
        pin = _install_tenant_policy(c, admin, c.table_ids["tenant_docs"], column)
        if documents:
            pin.update(
                tenant_column=column,
                document_api=True,
                document_writes=True,
                follow_policy=True,
            )
    config = json.loads(c.config_path.read_text())
    config["enable_auth"] = True
    config["tenant_isolation"] = {
        "tables": [pin],
        "grants_table_id": c.table_ids["tenant_grants"],
        "max_concurrent_requests": 8,
    }
    c.config_path.write_text(json.dumps(config))
    for metadata in (False, True):
        for index in range(3):
            _stop(c, metadata, index)
            c.restart_crashed_node(metadata=metadata, index=index)
            assert c.metadata_stable_leader_id(timeout_s=30)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    return [url + ANTFLY_PUBLIC_API_ROOT for url in c.metadata_admin_urls]


def test_tenant_document_grant_withdrawal(tenant_cluster):
    c = tenant_cluster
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
            retry_select = (
                response.status_code == 409
                and body.get("statement", "").startswith("SELECT ")
                and response.json().get("code") == "40001"
                and response.json().get("retryable") is True
            )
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

    # Change just one grant, then resume the page and poll via every ingress.
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        grant = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {grant: {"enabled": False, "revision": 1, "audience_id": "red"}},
        )
    for base in endpoints:
        read(base, path + "/query", cursor, 403)
        read(base, "/sql", poll, 403)
        page = read(
            base, path + "/query", {"vector": [1, 0], "fields": ["label"]}, 200, "t1"
        )
        assert page["responses"][0]["hits"]["hits"][0]["_source"] == {"label": "t1"}
    c.assert_processes_alive()


@pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_CLUSTER_SCALE"),
    reason="opt-in replicated tenant capacity run",
)
def test_tenant_cluster_capacity(tenant_cluster):
    c = tenant_cluster
    n = int(os.environ["ANTFLY_TENANT_CLUSTER_SCALE"])
    assert 3 <= n <= 10000
    endpoints = _install_document_cluster(c, n)
    report = measure(endpoints, n, 6, lambda tenant: _headers(tenant, "tenant_docs"))
    assert [run["reads"] for run in report] == [n, 2 * n]
    c.assert_processes_alive()
