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

"""Exercise tenant isolation on private loopback clusters with durable roots."""

import base64
import ctypes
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
    _read_log_tail,
    antfly_public_api_url,
    internal_service_headers,
    resolve_binary_path,
    setting_authority_header,
)
from e2e_scheduler import e2e_resource
from encrypted_volumes import record_volume_evidence
from helpers import retry_index_creation, retryable_precommit_read, wait_until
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
from tenant_evidence import _unique_object
from tenant_peer_links import peer_links
from test_backup_restore import (
    BACKUP_CONNECTION,
    PgwireBackupCluster,
    ThreeByThreeBackupCluster,
    _batch_cluster_docs_when_writable,
    _create_cluster_table_when_admitted,
    _file_location,
    _lookup_doc_from_url,
    _is_metadata_not_leader_response,
    _quepaxa_backend,
    _ranked_control,
    _restore_admission_job_id,
    _seed_cluster_docs_when_writable,
)


class TenantCluster(ThreeByThreeBackupCluster):
    tenant_data_gateway = True
    auth_enabled = True


class PartitionCluster(TenantCluster):
    peer_only_voter = None

    def __init__(self, binary, stack, *, metadata, backend="raft", data_gateway=True):
        self.tenant_data_gateway = data_gateway
        self.stack = stack
        self.metadata_fault = metadata
        super().__init__(
            binary, backend=backend, metadata_peer_stack=stack if metadata else None
        )

    def _start(self):
        self.links = self.metadata_peer_links or self.stack.enter_context(
            peer_links(self.data_raft_ports, directed=False)
        )
        super()._start()

    def _data_command(self, index):
        cmd = super()._data_command(index)
        if self.peer_only_voter is not None:
            # Keep the fault target in consensus, but never let it serve
            # the read locally and bypass the delayed incoming peer link.
            pos = cmd.index(self.metadata_admin_urls[self.peer_only_voter - 1])
            assert cmd[pos - 1] == "--metadata-api"
            del cmd[pos - 1 : pos + 1]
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
def _tenant_cluster(
    request,
    monkeypatch,
    *,
    encrypted_root=None,
    protected_work=None,
    protected_backend=None,
):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    mode = getattr(request, "param", None)
    if protected_backend is not None:
        assert protected_backend in ("raft", "quepaxa")
        mode = f"{protected_backend}-protected"
    if isinstance(mode, dict):
        mode = mode.copy()
    if mode in ("rolling", "rolling-quepaxa") or (
        isinstance(mode, dict) and mode.pop("rolling", False)
    ):
        previous = os.getenv("ANTFLY_TENANT_PREVIOUS_BIN")
        if not previous:
            pytest.skip(
                "supply the preceding Antfly binary for rolling upgrade coverage"
            )
        before = resolve_binary_path(previous)
        assert Path(before).is_file() and not Path(before).samefile(binary)
        with Path(before).open("rb") as old, Path(binary).open("rb") as new:
            assert (
                hashlib.file_digest(old, "sha256").digest()
                != hashlib.file_digest(new, "sha256").digest()
            ), "two builds are required for rolling qualification"
        for build in (before, binary):
            _check_tenant_protocol(build, "tenant-v1", True)
        binary = before
    if not Path(binary).is_file():
        pytest.skip("build antfly for the six-process tenant test")
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secrets.token_hex(32))
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", "tenant-e2e")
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
        cluster.tenant_data_gateway = False
        cluster.writable = mode == "pgwire-rw"
    elif mode in ("raft-protected", "quepaxa-protected"):
        # Always use private fixture keys, including on hosts with default rings.
        from test_backup_restore import (
            _encrypted_frozen_cluster,
            _isolate_session_auth,
            _quepaxa_session_keys,
        )

        work = protected_work or request.getfixturevalue("tmp_path").resolve()
        _isolate_session_auth(monkeypatch, work)
        if mode == "raft-protected":
            cluster, _ = _encrypted_frozen_cluster(
                binary, monkeypatch, work, cluster_type=TenantCluster
            )
        else:
            _quepaxa_session_keys(monkeypatch, work)
            cluster = TenantCluster(
                binary,
                backend="quepaxa",
                root_parent=work,
                protect_quepaxa_replica=True,
            )
    elif isinstance(mode, dict) and "pgwire" in mode:
        cluster = PgwireBackupCluster(binary, {}, backend=mode["backend"])
        cluster.writable = mode["pgwire"] == "pgwire-rw"
        cluster.tenant_data_gateway = mode.get("data_gateway", True)
    elif mode in ("quepaxa", "rolling-quepaxa"):
        cluster = TenantCluster(binary, backend="quepaxa")
    elif mode in ("pool", "quepaxa-pool"):
        cluster = TenantCluster(
            binary,
            backend="quepaxa" if mode == "quepaxa-pool" else "raft",
            data_voters=6,
            repair_placements=True,
        )
    elif mode in ("quorum-ranked", "live-ranked"):
        stack = ExitStack()
        request.addfinalizer(stack.close)
        cluster = PartitionCluster(binary, stack, metadata=True, backend="quepaxa")
        cluster.quorum_ranked_sql = mode == "quorum-ranked"
    elif isinstance(mode, dict) and "partition" in mode:
        stack = ExitStack()
        request.addfinalizer(stack.close)
        cluster = PartitionCluster(
            binary,
            stack,
            metadata=mode["partition"] == "metadata",
            backend=mode["backend"],
            data_gateway=mode.get("data_gateway", True),
        )
    else:
        cluster = TenantCluster(binary, **(mode if isinstance(mode, dict) else {}))
        cluster.tenant_data_gateway = isinstance(mode, dict)
    try:
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
        if report and report.failed:
            for line in cluster.debug_logs().splitlines():
                if "runtime boundary unclassified error=" in line:
                    print("unclassified error", line.split("error=")[-1].split()[0])
                if "SQL execution internal failure err=" in line:
                    print("SQL execution failure", line.split("err=")[-1].split()[0])
                if "pgwire statement failed internally err=" in line:
                    print("pgwire statement failure", line.split("err=")[-1].split()[0])
        cluster.stop(test_failed=bool(report and report.failed))


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("protected", [False, True], ids=["rolling", "protected"])
def test_tenant_fixture_profile(monkeypatch, tmp_path, backend, protected):
    from types import SimpleNamespace

    from port_reservations import LoopbackPortReservations

    ports = iter(range(15000, 15100))
    monkeypatch.setattr(
        LoopbackPortReservations,
        "reserve_many",
        lambda self, count: [next(ports) for _ in range(count)],
    )
    current = tmp_path / "current"
    previous = tmp_path / "previous"
    current.write_bytes(b"current")
    previous.write_bytes(b"previous")
    monkeypatch.setenv("ANTFLY_BIN", str(current))
    monkeypatch.setenv("ANTFLY_TENANT_PREVIOUS_BIN", str(previous))
    monkeypatch.setitem(globals(), "_check_tenant_protocol", lambda *_: None)
    monkeypatch.setattr(TenantCluster, "_start", lambda self: None)
    ranked = not protected and backend == "quepaxa"
    profile = (
        f"{backend}-protected"
        if protected
        else dict(backend=backend, rolling=True, quorum_ranked_sql=ranked)
    )
    request = SimpleNamespace(
        param=profile, node=SimpleNamespace(), getfixturevalue=lambda _: tmp_path
    )
    with _tenant_cluster(request, monkeypatch) as cluster:
        assert cluster.binary == str(current if protected else previous)
        assert list(cluster.data_node_ids) == [4, 5, 6]
        assert not cluster.repair_placements
        assert cluster.tenant_data_gateway
        assert cluster._data_command(0).count("--quorum-ranked-sql") == int(ranked)
        if protected:
            roles = ["PRIMARY", "WAL", "DATA", "DATA_SNAPSHOT", "METADATA"]
            auth = Path(cluster.process_env["ANTFLY_AUTH_DIRECTORY_KEYRING"])
            assert auth == tmp_path / "AUTH.json" and auth.is_file()
            assert auth.stat().st_mode & 0o077 == 0
            for role in roles:
                ring = Path(
                    cluster.process_env[f"ANTFLY_{backend.upper()}_{role}_KEYRING"]
                )
                assert ring.parent == tmp_path and ring.is_file()
                assert ring.stat().st_mode & 0o077 == 0
                assert not auth.samefile(ring)
        else:
            assert profile["rolling"]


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


def _tenant_ingress_backends(fixture, *, quorum_ranked_sql=False):
    return pytest.mark.parametrize(
        fixture,
        [
            pytest.param(None, id="raft-metadata"),
            pytest.param({"backend": "raft"}, id="raft"),
            _quepaxa_backend(quorum_ranked_sql=quorum_ranked_sql),
        ],
        indirect=True,
    )


tenant_replication_backends = _tenant_ingress_backends("tenant_cluster")


@tenant_replication_backends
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
            c.wait_for_metadata_work_owner()
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    urls = (
        c.data_api_urls
        if c.tenant_data_gateway
        else [
            antfly_public_api_url(url, root=ANTFLY_PUBLIC_API_ROOT)
            for url in c.metadata_admin_urls
        ]
    )

    def read_ledger(index):
        deadline = time.monotonic() + 30
        while True:
            ledger = requests.get(
                urls[index]
                + "/tables/tenant_grants/documents/q1%2F"
                + _encode(b"alpha"),
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=10,
            )
            if ledger.status_code == 200:
                return int(ledger.headers["X-Antfly-Version"]), ledger.json()
            assert ledger.status_code == 503 and time.monotonic() < deadline, (
                ledger.status_code,
                ledger.text[:150],
            )
            time.sleep(0.2)

    def verify(index, previous=None):
        # Check the prior committed release before a new reservation could
        # recreate a missing ledger or hide a lost update after failover.
        if previous is not None:
            assert read_ledger(index) == previous

        # No tables are classified for tenant reads. A constant SELECT
        # exercises admission and result release without exposing the ledger.
        def probe(tenant):
            return requests.post(
                urls[index] + "/sql",
                headers=_headers(tenant),
                json={"statement": "SELECT 1 AS ok"},
                timeout=15,
            )

        start_minute = int(time.time() // 60)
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
        # released through the replicated group, independently of the SQL result.
        version, value = read_ledger(index)
        assert version > (previous[0] if previous is not None else 0)
        assert value["slots"] == []
        # Release can advance the minute and reset its count.
        assert value["requests"] >= 1 or value["minute"] > start_minute
        if previous is not None:
            prior = previous[1]
            assert value["minute"] >= prior["minute"]
            if value["minute"] == prior["minute"]:
                assert value["requests"] > prior["requests"]
        return version, value

    catalog = c.wait_for_metadata_work_owner()
    group, old = _tenant_shard_assignment(c, catalog, "tenant_grants")
    first = verify(old if c.tenant_data_gateway else catalog)
    _stop(c, False, old)
    new = _grant_successor(c, catalog, group, old)
    second = verify(new if c.tenant_data_gateway else catalog, first)
    c.restart_crashed_node(metadata=False, index=old)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    _stop(c, True, catalog)
    successor = c.wait_for_metadata_work_owner(timeout_s=45)
    assert successor != catalog
    verify(new if c.tenant_data_gateway else successor, second)
    c.restart_crashed_node(metadata=True, index=catalog)
    c.wait_for_metadata_work_owner(timeout_s=45)
    c.assert_processes_alive()


def _idle_retry(diagnostic, *, standalone=False):
    # Listening can precede catalog publication. A transaction ID, receipt
    # or mutation outcome requires reconciliation instead of a blind retry.
    fields = {"code", "message", "retryable"}
    if not standalone:
        fields.add("transaction_status")
    return (
        isinstance(diagnostic, dict)
        and diagnostic.keys() == fields
        and diagnostic["code"] == "53300"
        and diagnostic["retryable"] is True
        and (standalone or diagnostic["transaction_status"] == "idle")
    )


def _retryable_consistent_read(diagnostic):
    message = "A consistent SQL statement read is temporarily unavailable."
    # A standalone SELECT can omit transaction_status. DDL still
    # requires an explicit idle status via _setup_ddl_rejected.
    return (
        _idle_retry(diagnostic) or _idle_retry(diagnostic, standalone=True)
    ) and diagnostic["message"] in (
        message,
        message + " Retry the complete statement after a bounded delay.",
    )


def _setup_ddl_rejected(diagnostic, *, policy=False):
    if not _idle_retry(diagnostic):
        return False
    if diagnostic["message"] == (
        "The relation catalog publication is not ready to authorize this DDL. "
        "No schema change was admitted. Wait for catalog publication, "
        "then retry the complete DDL."
    ):
        return True
    return policy and _retryable_consistent_read(diagnostic)


def _setup_ddl(admin, endpoint, statement, *params, policy=False):
    payload = {"statement": statement}
    if params:
        payload["parameters"] = list(params)
    deadline = time.monotonic() + 45
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(f"DDL admission timed out for {statement}")
        response = admin.post(
            endpoint + "/sql", json=payload, timeout=min(30, remaining)
        )
        if response.status_code != 503 or not _setup_ddl_rejected(
            response.json(), policy=policy
        ):
            assert response.status_code in (200, 202), (
                response.status_code,
                response.text[:500],
            )
            return response
        time.sleep(0.25)


def test_policy_precommit_read_failure():
    idle = {
        "code": "53300",
        "message": "A consistent SQL statement read is temporarily unavailable. Retry the complete statement after a bounded delay.",
        "transaction_status": "idle",
        "retryable": True,
    }
    assert _setup_ddl_rejected(idle, policy=True)
    assert _retryable_consistent_read(idle)
    standalone = idle.copy()
    del standalone["transaction_status"]
    assert _retryable_consistent_read(standalone)
    assert not _setup_ddl_rejected(standalone, policy=True)
    for changed in (
        {"transaction_id": "1"},
        {"mutation_outcome": "unknown"},
        {"transaction_status": "active"},
        {"message": "tenant capacity unavailable"},
        {"retryable": False},
    ):
        assert not _setup_ddl_rejected({**idle, **changed}, policy=True)
        assert not _retryable_consistent_read({**idle, **changed})


def _create_documents(admin, endpoint):
    return _setup_ddl(
        admin,
        endpoint,
        "CREATE TABLE documents (tenant_id TEXT NOT NULL, id TEXT NOT NULL, "
        "content TEXT, PRIMARY KEY (tenant_id,id))",
    )


def test_tenant_ddl_publication_retry(monkeypatch):
    from unittest.mock import Mock

    admin = Mock()
    idle = {
        "code": "53300",
        "message": (
            "The relation catalog publication is not ready to authorize this DDL. "
            "No schema change was admitted. Wait for catalog publication, "
            "then retry the complete DDL."
        ),
        "transaction_status": "idle",
        "retryable": True,
    }
    pending = Mock(status_code=503, ok=False, text="pending")
    pending.json.return_value = idle
    created = Mock(status_code=202)
    admin.post.side_effect = [pending, created]
    monkeypatch.setattr(time, "sleep", lambda _: None)
    assert _create_documents(admin, "http://test") is created
    first, second = admin.post.call_args_list
    assert first.kwargs["json"] == second.kwargs["json"]

    for changed in (
        {"ddl_receipt": {}},
        {"transaction_id": "1"},
        {"transaction_status": "active"},
        {"retryable": False},
        {"message": "A consistent SQL statement read is temporarily unavailable."},
    ):
        pending.json.return_value = {**idle, **changed}
        admin.post.side_effect = [pending]
        with pytest.raises(AssertionError, match="pending"):
            _create_documents(admin, "http://test")


def _install_tenant_policy(
    c,
    admin,
    table_id,
    column="tenant_id",
    table="tenant_docs",
    *,
    declarative=False,
    migrate=False,
):
    if c.backend == "quepaxa":
        # Each catalog voter can serve a linearizable status read. The
        # public SQL endpoint belongs to a data process on this backend.
        base = c.metadata_admin_urls[0]
        sql_base = c.data_api_urls[0]
    else:
        leader = c.metadata_stable_leader_id(timeout_s=30)
        assert leader
        base = c.metadata_admin_urls[leader - 1]
        sql_base = base + ANTFLY_PUBLIC_API_ROOT

    def ddl(statement, *params):
        _setup_ddl(admin, sql_base, statement, *params, policy=True)

    ddl(
        f"CREATE POLICY app_access ON {table} AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)"
    )
    if declarative:
        ddl(f'ALTER TABLE "{table}" SET TENANT KEY ("{column}")')
    else:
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

    last_publication = None

    def serving():
        nonlocal last_publication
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
        # This POST only observes the committed policy. A voter can briefly
        # lack a consistent snapshot while publication advances. Keep polling
        # under the existing deadline without reissuing any policy DDL.
        if response.status_code == 503 and response.text in (
            "MetadataSnapshotUnavailable",
            "DeadlineExceeded",
        ):
            last_publication = (response.status_code, response.text)
            return None
        assert response.ok, (response.status_code, response.text[:200])
        stamp = response.json()
        last_publication = stamp and {
            field: stamp.get(field)
            for field in ("phase", "table_id", "generation", "catalog_epoch")
        }
        if stamp and stamp["phase"] == "active" and int(stamp["table_id"]) == table_id:
            return {
                "table_id": table_id,
                "tenant_keys": True,
                "policy_generation": int(stamp["generation"]),
                "catalog_epoch": int(stamp["catalog_epoch"]),
            }

    pin = wait_until(serving, timeout_s=60)
    if not pin:
        failures = Counter(re.findall(r"row policy [^\n]*?err=(\w+)", c.debug_logs()))
        pytest.fail(
            f"tenant policy for {table_id} did not activate, "
            f"last publication {last_publication!r}, errors {failures.most_common(5)}"
        )
    if declarative:
        ddl(f"ALTER TABLE {table} SET TENANT KEY ({column})")
        assert serving() == pin
        for bad in ["label", "_id", "account, label", "auth_attribute('tenant_id')"]:
            rejected = admin.post(
                sql_base + "/sql",
                json={"statement": f"ALTER TABLE {table} SET TENANT KEY ({bad})"},
                timeout=15,
            )
            assert 400 <= rejected.status_code < 500, rejected.text[:240]
        assert serving() == pin
        if migrate:
            statement = (
                f'ALTER TABLE "{table}" SET TENANT KEY ("{column}") FOR MIGRATION'
            )
            ddl(statement)

            def upgraded():
                current = serving()
                return (
                    current
                    if current
                    and current["policy_generation"] > pin["policy_generation"]
                    else None
                )

            pin = wait_until(upgraded, timeout_s=60)
            assert pin
            ddl(statement)
            ddl(f"ALTER TABLE {table} SET TENANT KEY ({column})")
            for invalid in [
                f"DROP POLICY antfly_tenant_key ON {table}",
                f"ALTER TABLE {table} DISABLE ROW LEVEL SECURITY",
            ]:
                result = admin.post(
                    sql_base + "/sql", json={"statement": invalid}, timeout=15
                )
                assert result.status_code not in (200, 202), result.text[:200]
            assert serving() == pin
    return pin


def test_policy_status_retries_reads_without_repeating_ddl(monkeypatch):
    from unittest.mock import Mock

    cluster = Mock(backend="raft", metadata_admin_urls=["http://metadata"])
    cluster.metadata_stable_leader_id.return_value = 1
    admin = Mock()
    admin.post.return_value = Mock(status_code=202)
    active = Mock(status_code=200, ok=True)
    active.json.return_value = {
        "phase": "active",
        "table_id": 17,
        "generation": 4,
        "catalog_epoch": 25,
    }
    observe = Mock(
        side_effect=[
            Mock(status_code=503, ok=False, text="DeadlineExceeded"),
            Mock(status_code=503, ok=False, text="MetadataSnapshotUnavailable"),
            active,
        ]
    )
    monkeypatch.setattr(requests, "post", observe)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    assert _install_tenant_policy(cluster, admin, 17)["policy_generation"] == 4
    assert admin.post.call_count == 3
    assert observe.call_count == 3
    for request in observe.call_args_list:
        assert request.kwargs["json"] == {"policy_publication_status": 17}

    observe.side_effect = [Mock(status_code=503, ok=False, text="OtherFailure")]
    with pytest.raises(AssertionError, match="OtherFailure"):
        _install_tenant_policy(cluster, admin, 17)


def _install_document_cluster(
    c,
    n,
    *,
    documents=False,
    indexed_writes=False,
    partition_indexes=False,
    delegated=False,
    delivery=False,
    recovery=False,
    native=False,
    protected_writers=False,
    transaction_tables=(),
    transaction_limits=None,
    rows_per_tenant=1,
    seed_extra=None,
    ranked_vectors=False,
    label_fn=row_label,
    storage_mode="document",
    shards=1,
    staging_rule=None,
    migration_rows=0,
    gateway_writes=False,
    placement=None,
    wait_for_roster=False,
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
    if partition_indexes:
        fields = schema["document_schemas"]["row"]["schema"]["properties"]
        fields["embedding"] = {"type": "array", "items": {"type": "number"}}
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
        if wait_for_roster:
            # Start the outage workload from a healthy group. Table publication
            # can precede both voter admission and the first leader report.
            # The unkeyed seed below still takes its normal gateway route and
            # must never be replayed after an ambiguous response.
            for table, count in (("tenant_grants", 1), ("tenant_docs", shards)):
                topology = wait_until(
                    lambda table=table, count=count: c.fully_replicated_topology(
                        table, shard_count=count
                    ),
                    timeout_s=60,
                )
                assert topology and topology[0] == c.table_ids[table], c.debug_logs()
        if staging_rule is not None:
            _create_cluster_table_when_admitted(
                c, admin, "tenant_stage", {"num_shards": 1, "schema": schema}
            )
            placement = {
                "staging_table_ids": [c.table_ids["tenant_stage"]],
                "tenant_index_ranges": True,
                "overrides": [staging_rule],
            }
        if indexed_writes:
            _create_cluster_table_when_admitted(
                c, admin, "tenant_copy", {"num_shards": 1, "schema": schema}
            )
            if partition_indexes:
                indexes = {
                    "words": {"type": "full_text"},
                    "dense": {
                        "type": "embeddings",
                        "field": "embedding",
                        "coverage_policy": "strict",
                        "distance_metric": "cosine",
                        "dimension": 2,
                    },
                }
                for name, spec in indexes.items():

                    def submit(remaining, name=name, spec=spec):
                        c.assert_processes_alive()
                        response = admin.post(
                            c.data_api_urls[0] + "/tables/tenant_copy/indexes/" + name,
                            json={"name": name, **spec},
                            timeout=remaining,
                        )
                        response.raise_for_status()

                    retry_index_creation(submit, timeout_s=30)
        page = 250 // rows_per_tenant
        for offset in range(0, n, page):
            grants = {}
            docs = {}
            for i in range(offset, min(n, offset + page)):
                tenant = f"t{i}"
                encoded = _encode(tenant.encode())
                # Cross the adaptive exact-scan threshold on the hot tenant only.
                for number in range(
                    129 if migration_rows and i == 0 else rows_per_tenant
                ):
                    key = "a" if number == 0 else f"a{number}"
                    docs[_native_key(tenant, key)] = {
                        column: tenant,
                        "label": label_fn(tenant, number),
                        "embedding": ([1, 0] if number == 0 else [0, 1])
                        if partition_indexes
                        else ("[-1,0]", "[0,1]", "[1,0]")[number]
                        if ranked_vectors
                        else "[1,0]",
                    }
                grants[f"v1/{encoded}/" + _encode(b"trusted:tenant-e2e:reader")] = {
                    "enabled": True,
                    "revision": 1,
                    "audience_id": "red",
                    **({"export_rows": True} if delivery and i == 0 else {}),
                }
            for table, data in (("tenant_docs", docs), ("tenant_grants", grants)):
                # A single page can span 250 keys. If the write response is
                # lost, give the complete pass of strong point reads its own
                # budget. The observation phase cannot resubmit the batch.
                _batch_cluster_docs_when_writable(
                    c,
                    admin,
                    table,
                    inserts=data,
                    timeout_s=60,
                    observation_timeout_s=90,
                )
            if staging_rule is not None:
                _seed_cluster_docs_when_writable(c, admin, "tenant_stage", docs)
        if seed_extra:
            seed_extra(c, admin)
        pin = _install_tenant_policy(
            c,
            admin,
            c.table_ids["tenant_docs"],
            column,
            declarative=partition_indexes or protected_writers,
            migrate=protected_writers,
        )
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
        if migration_rows:
            for name in ("legacy_a", "legacy_b"):
                _create_cluster_table_when_admitted(
                    c, admin, name, {"num_shards": 1, "schema": schema}
                )
                for offset in range(0, migration_rows, 128):
                    batch = {
                        f"legacy-{i:08}": {
                            "account": "t0",
                            "label": f"row-{i}",
                            "embedding": [1, 0],
                        }
                        for i in range(offset, min(offset + 128, migration_rows))
                    }
                    _seed_cluster_docs_when_writable(
                        c, admin, name, batch, timeout_s=60
                    )
                entry = _install_tenant_policy(
                    c,
                    admin,
                    c.table_ids[name],
                    column,
                    name,
                    declarative=True,
                    migrate=True,
                )
                entry.update(
                    tenant_column=column,
                    tenant_keys=False,
                    native_sql_writes=True,
                    online_rekey=True,
                )
                tables.append(entry)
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
                protected = protected_writers and name == "native_rows"
                target = _install_tenant_policy(
                    c,
                    admin,
                    c.table_ids[name],
                    column,
                    name,
                    declarative=protected,
                    migrate=protected,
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
    if migration_rows:
        pin.update(partitioned=True, adaptive_search=True)
        tables[-1].update(
            adaptive_search=True,
            native_vector_index="dense",
            native_text_index="words",
            replica_principal="basic:tenant-worker",
            partition={"tenant_id": "t0", "name": "tenant_copy", "mode": "catalog"},
        )
        placement = {
            "automatic_slots": 1,
            "sql_management": True,
            "managed_workers": True,
            "transfers": {
                "page_rows": min(32, max(16, migration_rows // 8)),
                "target_page_ms": int(os.getenv("ANTFLY_MIGRATION_TARGET_MS", "2000")),
                "foreground_slots": 2,
                "page_quantum": int(os.getenv("ANTFLY_MIGRATION_QUANTUM", "2")),
            },
        }
    return _activate_tenant_tables(
        c,
        tables,
        transaction_limits,
        max_concurrent_requests=1 if indexed_writes and not migration_rows else 8,
        placement=placement,
        gateway_writes=gateway_writes,
    )


def _activate_tenant_tables(
    c,
    tables,
    transaction_limits=None,
    *,
    max_concurrent_requests=8,
    placement=None,
    gateway_writes=False,
    grant_epoch=None,
):
    config = json.loads(c.config_path.read_text())
    if isinstance(c, PgwireBackupCluster):
        config.pop("enable_auth", None)
    else:
        config["enable_auth"] = True
    config["tenant_isolation"] = {
        "tables": tables,
        "gateway_sql_writes": gateway_writes
        or (
            isinstance(c, PgwireBackupCluster)
            and any(t.get("sql_set_writes") for t in tables)
        ),
        "grants_table_id": c.table_ids["tenant_grants"],
        "max_concurrent_requests": max_concurrent_requests,
        "pgwire_reads": isinstance(c, PgwireBackupCluster),
        "pgwire_sessions": isinstance(c, PgwireBackupCluster),
        "pgwire_writes": isinstance(c, PgwireBackupCluster)
        and any(t.get("native_sql_writes") or t.get("sql_set_writes") for t in tables),
    }
    if grant_epoch is not None:
        config["tenant_isolation"]["grant_epoch"] = grant_epoch
    if getattr(c, "tools", False):
        config["tenant_isolation"]["tenant_tools"] = True
        # Both ceilings are one. The document call must reuse its tool
        # request's leases, and even failed calls must release them.
        config["tenant_isolation"]["max_concurrent_requests"] = 1
        config["tenant_isolation"]["cluster_quota"] = {"concurrent": 1}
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
    if placement is not None:
        config["tenant_isolation"]["placement"] = placement
    if grant_epoch is not None:
        config["tenant_isolation"]["grant_epoch"] = grant_epoch
    c.config_path.write_text(json.dumps(config))
    if isinstance(c, PgwireBackupCluster):
        for path in c.data_configs:
            pgwire = json.loads(path.read_text())["pgwire"]
            path.write_text(json.dumps({**config, "pgwire": pgwire}))
    for metadata in (False, True):
        for index in range(len(c.metadata_procs if metadata else c.data_procs)):
            _stop(c, metadata, index)
            c.restart_crashed_node(metadata=metadata, index=index)
            if c.backend == "raft":
                assert c.metadata_stable_leader_id(timeout_s=30)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    if getattr(c, "tenant_data_gateway", False):
        return c.data_api_urls
    return [url + ANTFLY_PUBLIC_API_ROOT for url in c.metadata_admin_urls]


def _quepaxa_case(mode):
    return pytest.param(
        mode,
        marks=pytest.mark.skipif(
            os.getenv("ANTFLY_E2E_QUEPAXA") != "1",
            reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
        ),
    )


def _run_tenant_sdk(name, *args, timeout=180, payload=None):
    # Both Go runners exit zero for a missing or skipped test. Require
    # the named fixture to have completed before trusting its assertions.
    if executable := os.getenv("ANTFLY_TENANT_SDK_PROBE"):
        cmd = [executable, f"-test.run=^{name}$", "-test.v", "--"]
        options = {}
    else:
        cmd = ["go", "test", ".", "-run", f"^{name}$", "-v", "-count=1", "-args"]
        options = {
            "cwd": Path(__file__).resolve().parents[3] / "go/pkg/sdk",
            "env": {**os.environ, "GOWORK": "off", "GOEXPERIMENT": "simd"},
        }
    result = subprocess.run(
        [*cmd, *args],
        input=payload,
        text=True,
        stdout=subprocess.PIPE,
        check=False,
        timeout=timeout,
        **options,
    )
    assert result.returncode == 0 and any(
        line.startswith(f"--- PASS: {name} (") for line in result.stdout.splitlines()
    ), (name, result.returncode, result.stdout[-1500:])


def test_tenant_sdk_requires_named_success(monkeypatch):
    name = "TestTenantPoolNative"
    monkeypatch.setenv("ANTFLY_TENANT_SDK_PROBE", "tenant-sdk-test")
    for output, code in [
        ("PASS", 0),
        (f"--- SKIP: {name} (0.00s)\nPASS", 0),
        (f"--- PASS: {name}Other (0.00s)\nPASS", 0),
        (f"--- PASS: {name} (0.00s)\nFAIL", 1),
    ]:
        run = subprocess.CompletedProcess([], code, output)
        monkeypatch.setattr(subprocess, "run", lambda *_, result=run, **__: result)
        with pytest.raises(AssertionError):
            _run_tenant_sdk(name)


def _placement_sql(
    base, statement="SHOW TENANT $1 PLACEMENT", params=("t0",), expected=200
):
    # Concurrent worker commits can invalidate a SHOW read set. Never
    # replay a mutation or change an explicitly expected rejection.
    deadline = time.monotonic() + 20
    while True:
        response = requests.post(
            base + "/sql",
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            json={"statement": statement, "parameters": list(params)},
            timeout=20,
        )
        if not (
            expected == 200
            and statement.startswith("SHOW TENANT ")
            and response.status_code == 409
            and time.monotonic() < deadline
            and response.json() == {"error": "tenant placement changed"}
        ):
            break
        time.sleep(0.05)
    assert response.status_code == expected, (
        statement,
        response.status_code,
        response.text[:350],
    )
    if expected == 200:
        result = response.json()
        if result["command_tag"] == "SHOW":
            return json.loads(result["rows"][0][0])
        assert result["command_tag"] == "ALTER TENANT"
        assert result["mutation_outcome"] == "committed"


@pytest.mark.parametrize(
    "tenant_cluster", ["raft", _quepaxa_case("quepaxa")], indirect=True
)
def test_tenant_placement_catalog(tenant_cluster):
    """Use one protected pool, exercise read fencing, and retire only t0."""
    c = tenant_cluster
    endpoints = _install_document_cluster(
        c, 2, documents=True, indexed_writes=True, partition_indexes=True
    )
    root, child = json.loads(c.config_path.read_text())["tenant_isolation"]["tables"]
    root.update(partitioned=True, adaptive_search=True)
    child.update(
        adaptive_search=True,
        native_text_index="words",
        native_vector_index="dense",
        partition={
            "tenant_id": "",
            "pooled": True,
            "name": "tenant_copy",
            "mode": "catalog",
        },
    )
    _activate_tenant_tables(
        c,
        [root, child],
        placement={
            "automatic_slots": 1,
            "sql_management": True,
            "document_units": 8,
            "transfers": {"page_rows": 2, "meter_reads": True},
        },
    )
    grant, sql, command = _tenant_worker(
        c, endpoints[0], ["tenant_docs", "tenant_copy"], replication=True
    )
    grant(replicate=True)
    key = _native_key("t0", "a")
    prefix = f"c1/{root['table_id']}/t/{_encode(b't0')}/"

    def desired(generation, mode, **settings):
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            _seed_cluster_docs_when_writable(
                c,
                admin,
                "tenant_grants",
                {
                    prefix + "placement": {
                        "target": child["table_id"],
                        "root": root["table_id"],
                        "generation": generation,
                        "worker": "basic:tenant-worker",
                        "mode": mode,
                        **settings,
                    }
                },
            )

    def write(label):
        sql("UPDATE tenant_docs SET label=$1 WHERE _id=$2", [label, key])

    def step(status):
        for _ in range(10):
            result = command(
                "CUTOVER TENANT REPLICA", {"source": "tenant_docs"}, table="tenant_copy"
            )
            if result["status"] == status:
                return
        raise AssertionError(result)

    def search(label, *, stale=False):
        res = requests.post(
            endpoints[0] + "/tables/tenant_docs/query",
            headers=_headers("t0", "tenant_docs"),
            json={
                "fields": ["label"],
                "full_text": "label:" + label,
                "index_stats": True,
            },
            timeout=10,
        )
        if stale:
            assert res.status_code in (409, 503), res.text[:200]
            return False
        if res.status_code in (409, 503):
            return False
        assert res.ok, res.text[:200]
        result = res.json()
        assert result["index_stats"]["secondary"]
        assert result["responses"][0]["hits"]["hits"][0]["_source"]["label"] == label
        return True

    sql("SELECT label FROM tenant_copy", expected=403)
    sql("ALTER TENANT 't0' SET PLACEMENT = 'dedicated'", expected=403)
    sql("SHOW TENANT 't0' PLACEMENT", expected=403)
    base = endpoints[0]
    _placement_sql(base, expected=403)
    write("first")
    desired(1, "indexes", text=True, vector=True)
    _placement_sql(base, params=("t1",), expected=403)
    _placement_sql(
        base, "ALTER TENANT $1 SET PLACEMENT = 'text'; SELECT 1", expected=400
    )
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'invalid'", expected=400)
    _placement_sql(
        base,
        "ALTER TENANT $1 SET PLACEMENT = 'dedicated' IF GENERATION 0",
        expected=409,
    )
    assert _placement_sql(base)[0]["generation"] == "1"
    assert sql("SELECT label FROM tenant_copy")["rows"] == []
    step("caught_up")
    assert wait_until(lambda: search("first"), timeout_s=30)
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'text' IF GENERATION 1")
    _placement_sql(base, "alter tenant 't0' set placement = 'text';", ())
    assert _placement_sql(base)[0]["generation"] == "2"
    search("first", stale=True)
    step("caught_up")
    assert wait_until(lambda: search("first"), timeout_s=30)
    write("changed")
    search("first", stale=True)
    assert sql("SELECT label FROM tenant_copy")["rows"] == [["first"]]
    step("caught_up")
    assert wait_until(lambda: search("changed"), timeout_s=30)
    _placement_sql(base, "ALTER TENANT 't0' SET PLACEMENT = 'dedicated'", ())
    pending = _placement_sql(base)[0]
    assert pending["mode"] == "dedicated" and pending["owner"] == "shared"
    step("cutover")
    assert _placement_sql(base)[0]["owner"] == "dedicated"
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'retire'", expected=409)
    write("promoted")
    assert sql("SELECT label FROM tenant_copy")["rows"] == [["promoted"]]
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'shared' IF GENERATION 3")
    step("cutover")
    write("root")
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'retire'")
    step("retired")
    assert sql("SELECT label FROM tenant_copy")["rows"] == []
    assert sql("SELECT label FROM tenant_docs")["rows"] == [["root"]]
    _placement_sql(base, "ALTER TENANT 't0' SET PLACEMENT = 'automatic'", ())
    status = _placement_sql(base)[0]
    assert status["mode"] == "automatic" and status["epoch"] == "2"
    assert status["generation"] == "6"

    # A replacement cannot resume the old worker's checkpoint. It must
    # reconcile the entire prefix and publish a new checkpoint under its grant.
    desired(7, "indexes", text=True)
    step("caught_up")
    replacement_grant, _, replacement = _tenant_worker(
        c, base, ["tenant_docs", "tenant_copy"], replication=True, username="standby"
    )
    replacement_grant(replicate=True)
    desired(8, "indexes", text=True, worker="basic:standby")
    command("SYNC TENANT REPLICA", {"source": "tenant_docs"}, 403, table="tenant_copy")
    command = replacement
    step("caught_up")
    checkpoint = _tenant_control(c, child["table_id"], "partition/2")
    assert checkpoint["principal"] == f"v1/{_encode(b't0')}/{_encode(b'basic:standby')}"
    assert wait_until(lambda: search("root"), timeout_s=30)

    # Enrolling a caught-up, idle secondary must bind the worker even if
    # there is no data page to copy. A fresh grant cannot inherit that bind.
    _activate_tenant_tables(
        c,
        [root, child],
        placement={
            "automatic_slots": 1,
            "transfers": {"page_rows": 2, "meter_reads": True},
            "sql_management": True,
            "managed_workers": True,
        },
    )
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'text' IF GENERATION 8")

    def enrolled():
        status = _placement_sql(base)[0]
        return (
            status["phase"] == "copying"
            and status["blocked_reason"] == "none"
            and status["rows_moved"] == "0"
        )

    assert wait_until(enrolled, timeout_s=30), _placement_sql(base)
    replacement_grant(replicate=True, tenant_tools=True)
    assert wait_until(
        lambda: _placement_sql(base)[0]["blocked_reason"] == "authorization",
        timeout_s=30,
    ), _placement_sql(base)
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'text' IF GENERATION 9")
    assert wait_until(enrolled, timeout_s=30), _placement_sql(base)
    assert wait_until(lambda: search("root"), timeout_s=30)
    c.assert_processes_alive()


def _tenant_control(c, table_id, name):
    path = f"c1/{table_id}/t/{_encode(b't0')}/{name}"
    row = requests.get(
        c.data_api_urls[0]
        + "/tables/tenant_grants/documents/"
        + path.replace("/", "%2F"),
        auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
        timeout=10,
    )
    if row.status_code == 404:
        return {}
    assert row.ok, row.text[:200]
    return row.json()


@pytest.mark.parametrize(
    "tenant_cluster", ["raft", _quepaxa_case("quepaxa")], indirect=True
)
def test_tenant_group_cutover(tenant_cluster):
    """A member which changed after staging must hold the entire group back."""
    c = tenant_cluster
    endpoints = _install_document_cluster(
        c,
        2,
        documents=True,
        indexed_writes=True,
        transaction_tables=("tenant_more", "tenant_more_copy"),
    )
    tables = json.loads(c.config_path.read_text())["tenant_isolation"]["tables"]
    root, more, more_copy, child = tables
    pairs = [
        (root, child, "tenant_docs", "tenant_copy"),
        (more, more_copy, "tenant_more", "tenant_more_copy"),
    ]
    members = []
    for source, target, name, replica in pairs:
        source.update(partitioned=True)
        target.update(
            replica_source=source["table_id"],
            partition={
                "tenant_id": "",
                "pooled": True,
                "mode": "catalog",
                "name": replica,
                # Allow both independent jobs to sample each window, including
                # the commit and lease renewal on a slow consensus backend.
                "window_ms": 8000,
                "windows": 2,
                "cooldown_ms": 10000,
                "promote_writes": 1,
                "demote_writes": 0,
            },
        )
        members.append(
            {"root": source["table_id"], "target": target["table_id"], "source": name}
        )
    members.sort(key=lambda member: member["root"])
    _activate_tenant_tables(
        c,
        tables,
        placement={
            "automatic_slots": 2,
            "transfers": {},
            "sql_management": True,
            "migration_interval_ms": 1000,
        },
    )
    password = secrets.token_urlsafe(24)
    grant, sql, command = _tenant_worker(
        c,
        endpoints[0],
        ["tenant_docs", "tenant_more", "tenant_copy", "tenant_more_copy"],
        replication=True,
        password=password,
    )
    grant(replicate=True)
    # t1 has an enrollment in just one pool. The other pool is a template,
    # and SQL must neither require nor create a t1 placement there.
    single = f"c1/{more['table_id']}/t/{_encode(b't1')}/placement"
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {
                single: {
                    "root": more["table_id"],
                    "target": more_copy["table_id"],
                    "generation": 1,
                    "worker": "basic:tenant-worker",
                    "mode": "observe",
                }
            },
        )
    _placement_sql(
        endpoints[0],
        "ALTER TENANT $1 SET PLACEMENT = 'shared' IF GENERATION 1",
        ("t1",),
    )
    status = _placement_sql(endpoints[0], params=("t1",))
    assert [(s["root"], s["mode"], s["generation"]) for s in status] == [
        (str(more["table_id"]), "shared", "2")
    ]

    # Independent enrollments can be inspected without treating them as
    # a group. No selector may enable a partial operator mutation.
    def inspect(source, expected=200):
        return _placement_sql(
            endpoints[0],
            f"SHOW TENANT $1 PLACEMENT AT {source['table_id']}",
            ("t1",),
            expected,
        )

    inspect(root, 403)
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {
                f"c1/{root['table_id']}/t/{_encode(b't1')}/placement": {
                    "root": root["table_id"],
                    "target": child["table_id"],
                    "generation": 3,
                    "worker": "basic:standby",
                    "mode": "observe",
                }
            },
        )
    _placement_sql(endpoints[0], params=("t1",), expected=409)
    _placement_sql(
        endpoints[0],
        "ALTER TENANT $1 SET PLACEMENT = 'dedicated'",
        ("t1",),
        expected=409,
    )
    inspect(child, 403)
    assert inspect(more) == status
    assert [s["generation"] for s in inspect(root)] == ["3"]

    plan = {
        "tenant_id": "t0",
        "grants_table_id": c.table_ids["tenant_grants"],
        "generation": 1,
        "worker": "basic:tenant-worker",
        "mode": "dedicated",
        "targets": [
            {
                "root": source["table_id"],
                "target": target["table_id"],
                "source": name,
                "destination": replica,
            }
            for source, target, name, replica in pairs
        ],
    }
    leader = 1 if c.backend == "quepaxa" else c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    _run_tenant_sdk(
        "TestTenantPlacementNative",
        "tenant-placement",
        endpoints[leader - 1],
        json.dumps(plan),
    )
    for m in members:
        assert _tenant_control(c, m["root"], "placement")["members"] == members
    for _, _, _, replica in pairs:
        assert sql(f"SELECT label FROM {replica}")["rows"] == []
    key = _native_key("t0", "a")
    sql(
        "INSERT INTO tenant_more (_id,account,label,embedding) VALUES ($1,'t0','other','[1,0]')",
        [key],
    )

    def stage(name, replica):
        for _ in range(10):
            result = command("SYNC TENANT REPLICA", {"source": name}, table=replica)
            if result["status"] == "caught_up":
                return
        raise AssertionError((name, result))

    for _, _, name, replica in pairs:
        stage(name, replica)
    sql("UPDATE tenant_more SET label='new' WHERE _id=$1", [key])
    command(
        "CUTOVER TENANT REPLICA", {"source": "tenant_docs"}, 503, table="tenant_copy"
    )
    sql("UPDATE tenant_docs SET label='staged' WHERE _id=$1", [key])
    assert sql("SELECT label FROM tenant_copy")["rows"] != [["staged"]]
    # Leave the initiating member one event behind. The final replay page
    # must be followed by a fresh, zero-write handoff across both members.
    stage("tenant_more", "tenant_more_copy")
    _run_tenant_sdk(
        "TestTenantNativeGroupHandoff",
        "tenant-group-handoff",
        endpoints[0],
        payload=json.dumps(password),
    )
    for _, _, name, replica in pairs:
        sql(f"UPDATE {name} SET label='moved' WHERE _id=$1", [key])
        assert sql(f"SELECT label FROM {replica}")["rows"] == [["moved"]]
    base = endpoints[leader - 1]
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'automatic' IF GENERATION 1")
    assert [r["generation"] for r in _placement_sql(base)] == ["2", "2"]

    def owners(epoch, owner):
        result = _placement_sql(base)
        assert len(result) == 2
        assert result[0]["owner"] == result[1]["owner"]
        return all(r["epoch"] == str(epoch) and r["owner"] == owner for r in result)

    for _, _, name, replica in pairs:
        command(
            "SUBMIT TENANT JOB",
            {"id": "balance", "task": "replicate", "source": name},
            table=replica,
        )

    def drive_until(table, ready):
        deadline = time.monotonic() + 90
        i = 0
        while time.monotonic() < deadline:
            label = f"busy{i}"
            sql(f"UPDATE {table} SET label=$1 WHERE _id=$2", [label, key])
            if ready():
                return label
            i += 1
            time.sleep(0.8)
        raise AssertionError(
            (
                table,
                _placement_sql(base),
                _tenant_control(c, members[0]["root"], "decision"),
            )
        )

    # Actually witness a cold vote while its sibling is busy. A fixed write
    # count can finish before the controller has sampled either member.
    last_more = drive_until(
        "tenant_more",
        lambda: _tenant_control(c, child["table_id"], "observation").get("moving"),
    )
    assert owners(1, "dedicated")
    assert not _tenant_control(c, members[0]["root"], "decision")
    assert wait_until(lambda: owners(2, "shared"), timeout_s=90)

    # Wait for the next durable decision, then leave the writers quiet for
    # the final checkpoint. The previous decision has the opposite direction.
    def promoting():
        d = _tenant_control(c, members[0]["root"], "decision")
        return d.get("dedicated") is False and d["epochs"][:2] == [2, 2]

    last_docs = drive_until("tenant_docs", promoting)
    assert wait_until(lambda: owners(3, "dedicated"), timeout_s=90)
    for _, _, _, replica in pairs:
        result = command("CANCEL TENANT JOB", {"id": "balance"}, table=replica)
        assert result["status"] == "canceled"
        assert command("CANCEL TENANT JOB", {"id": "balance"}, table=replica) == result
    assert sql("SELECT label FROM tenant_more")["rows"] == [[last_more]]
    assert sql("SELECT label FROM tenant_docs")["rows"] == [[last_docs]]

    # Move a staged group from external to managed dispatch. Both checkpoints
    # are current, but an incomplete enrollment must not publish either owner.
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'shared' IF GENERATION 2")
    for _, _, name, replica in pairs:
        stage(name, replica)
    _activate_tenant_tables(
        c,
        tables,
        placement={
            "automatic_slots": 2,
            "transfers": {},
            "sql_management": True,
            "managed_workers": True,
            "migration_interval_ms": 1000,
        },
    )
    base = endpoints[0]
    first = members[0]
    ticket = f"w1/{first['root']}/t/{_encode(b't0')}/state"
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {
                ticket: {**first, "worker": "basic:tenant-worker", "generation": 3},
                "jq/" + ticket: {"pending": True},
            },
        )

    def blocked():
        status = _placement_sql(base)
        assert all(member["owner"] == "dedicated" for member in status), status
        return status[0]["blocked_reason"] == "authorization"

    assert wait_until(blocked, timeout_s=30), _placement_sql(base)
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'shared' IF GENERATION 3")
    assert wait_until(lambda: owners(4, "shared"), timeout_s=65), _placement_sql(base)
    assert sql("SELECT label FROM tenant_more")["rows"] == [[last_more]]
    assert sql("SELECT label FROM tenant_docs")["rows"] == [[last_docs]]
    c.assert_processes_alive()


def test_tenant_partition_round_trip(tenant_cluster):
    """Change writers twice without changing the application's table name."""
    c = tenant_cluster
    endpoints = _install_document_cluster(
        c,
        3,
        documents=True,
        indexed_writes=True,
        partition_indexes=True,
        rows_per_tenant=129,
    )
    profile = json.loads(c.config_path.read_text())["tenant_isolation"]
    root, child = profile["tables"]
    root.update(partitioned=True)
    child.update(
        replica_principal="basic:tenant-worker",
        adaptive_search=True,
        native_text_index="words",
        native_vector_index="dense",
        partition={"tenant_id": "t0", "name": "tenant_copy", "mode": "dedicated"},
    )
    _activate_tenant_tables(c, profile["tables"], gateway_writes=True)
    grant, sql, command = _tenant_worker(
        c, endpoints[0], ["tenant_docs", "tenant_copy"]
    )
    grant()

    def advance(action):
        return command(
            action + " TENANT REPLICA",
            {"source": "tenant_docs", "limit": 64},
            table="tenant_copy",
        )["status"]

    def move():
        for _ in range(12):
            if advance("CUTOVER") == "cutover":
                return
        raise AssertionError("partition did not catch up")

    def write(label):
        assert (
            sql(
                "UPDATE tenant_docs SET label=$1 WHERE _id=$2",
                [label, _native_key("t0", "a")],
            )["rows_affected"]
            == 1
        )

    def check(label, copy):
        for table, expected in (("tenant_docs", label), ("tenant_copy", copy)):
            assert sql(
                f"SELECT label FROM {table} WHERE _id=$1", [_native_key("t0", "a")]
            )["rows"] == [[expected]]
        for table in ("tenant_docs", "tenant_copy"):
            r = requests.post(
                endpoints[1] + f"/tables/{table}/query",
                headers=_headers("t1", table),
                json={"fields": ["label"]},
                timeout=20,
            )
            if table == "tenant_copy":
                assert r.status_code == 403
            else:
                assert r.ok, r.text[:200]
                hits = r.json()["responses"][0]["hits"]["hits"]
                assert hits
                assert all(
                    hit["_source"]["label"].split("/")[0] == "t1" for hit in hits
                )

    assert advance("SYNC") == "copying"
    write("replayed")
    move()
    check("replayed", "replayed")
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        key = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {
                key: {
                    "enabled": True,
                    "revision": 1,
                    "audience_id": "red",
                    "gateway_sql_writes": True,
                }
            },
        )
    for table, expected in ((child, 403), (root, 200)):
        headers = signed_headers(
            "t0",
            "tenant_docs",
            "tenant-e2e",
            os.environ["ANTFLY_TRUSTED_PRINCIPAL_SECRET"].encode(),
            write=True,
            write_table_id=table["table_id"],
        )
        response = requests.post(
            endpoints[0] + "/sql",
            headers=headers,
            json={
                "statement": "UPDATE tenant_docs SET label='gateway' WHERE _id=$1 RETURNING label",
                "parameters": [_native_key("t0", "a")],
            },
            timeout=20,
        )
        assert response.status_code == expected, response.text[:240]
    check("gateway", "gateway")
    write("exclusive")
    check("exclusive", "exclusive")

    unavailable = []

    def search(query):
        response = requests.post(
            endpoints[0] + "/tables/tenant_docs/query",
            headers=_headers("t0", "tenant_docs"),
            json={
                "fields": ["label", "embedding"],
                "index_stats": True,
                "limit": 1,
                **query,
            },
            timeout=20,
        )
        if response.status_code in (409, 503):
            unavailable.append((response.status_code, response.text[:140]))
            return None
        assert response.ok, (
            response.text[:300],
            [
                line[-180:]
                for line in c.debug_logs().splitlines()
                if "retained read rejected" in line
            ][-2:],
        )
        body = response.json()
        hits = body["responses"][0]["hits"]["hits"]
        assert [r["_source"]["label"] for r in hits] == ["exclusive"]
        assert body["index_stats"]["vectors"] == 129, body["index_stats"]
        assert hits[0]["_source"]["embedding"] == [1, 0], hits
        return body["index_stats"]["plan"]

    assert (
        wait_until(lambda: search({"full_text": "label:exclusive"}), timeout_s=15)
        == "full_text"
    ), (
        unavailable[-2:],
        [
            line[-240:]
            for line in c.debug_logs().splitlines()
            if "retained read rejected" in line
        ][-2:],
    )
    assert wait_until(
        lambda: search({"vector": [1, 0], "indexed": True}) == "hbc", timeout_s=30
    ), unavailable[-2:]
    child["partition"].update(mode="shared", generation=2)
    _activate_tenant_tables(c, profile["tables"])
    check("exclusive", "exclusive")
    assert advance("SYNC") == "copying"
    write("back")
    move()
    check("back", "back")
    write("shared")
    check("shared", "back")
    # Exact search on the shared table now depends on the primary array
    # returned by the reverse copy, independent of the dedicated HBC index.
    shared = requests.post(
        endpoints[1] + "/tables/tenant_docs/query",
        headers=_headers("t0", "tenant_docs"),
        json={"vector": [1, 0], "fields": ["label", "embedding"], "limit": 1},
        timeout=20,
    )
    assert shared.ok, shared.text[:200]
    result = shared.json()["responses"][0]["hits"]["hits"][0]["_source"]
    assert result["label"] == "shared" and result["embedding"] == [1, 0]
    c.assert_processes_alive()


def test_tenant_placement_observe(tenant_cluster):
    """Read pressure is measurable without moving a writer or admitting a large query."""
    c = tenant_cluster
    base = _install_document_cluster(c, 2, documents=True, indexed_writes=True)[0]
    root, child = json.loads(c.config_path.read_text())["tenant_isolation"]["tables"]
    root["partitioned"] = True
    child["partition"] = {
        "mode": "catalog",
        "pooled": True,
        "tenant_id": "",
        "name": "tenant_copy",
        "window_ms": 3000,
        "windows": 2,
    }
    _activate_tenant_tables(
        c,
        [root, child],
        placement={
            "automatic_slots": 1,
            "transfers": {"meter_reads": True},
            "overrides": [{"tenant_id": "t1", "limits": {"document_units": 3}}],
        },
    )
    grant, _, command = _tenant_worker(
        c, base, ["tenant_docs", "tenant_copy"], replication=True
    )
    grant(replicate=True)
    prefix = f"c1/{root['table_id']}/t/{_encode(b't0')}/"
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {
                prefix + "placement": {
                    "root": root["table_id"],
                    "target": child["table_id"],
                    "mode": "observe",
                    "generation": 1,
                    "worker": "basic:tenant-worker",
                    "promote": {"reads": 1},
                }
            },
        )

        def control(name):
            res = admin.get(
                c.data_api_urls[0]
                + "/tables/tenant_grants/documents/"
                + (prefix + name).replace("/", "%2F"),
                timeout=10,
            )
            if res.status_code == 404:
                return {}
            assert res.ok, res.text[:160]
            return res.json()

        def query(payload, *, tenant="t0"):
            return requests.post(
                base + "/tables/tenant_docs/query",
                headers=_headers(tenant, "tenant_docs"),
                json=payload,
                timeout=10,
            )

        # One input unit and three vector units exceed t1's ceiling.
        assert (
            query({"vector": [1, 0], "fields": ["label"]}, tenant="t1").status_code
            == 429
        )
        job = {"id": "sample"}
        command(
            "SUBMIT TENANT JOB",
            {**job, "task": "replicate", "source": "tenant_docs"},
            table="tenant_copy",
        )
        assert wait_until(lambda: control("observation"), timeout_s=35)

        def hot():
            res = query({"fields": ["label"], "limit": 1})
            assert res.ok, res.text[:160]
            return control("observation").get("moving")

        assert wait_until(hot, timeout_s=35, interval_s=0.4)
        assert control("work")["reads"] >= 2
        assert not control("handoff")
        command("CANCEL TENANT JOB", job, table="tenant_copy")
    c.assert_processes_alive()


@pytest.mark.parametrize(
    "tenant_cluster", ["raft", _quepaxa_case("quepaxa")], indirect=True
)
@pytest.mark.parametrize("catalog", [False, True])
def test_tenant_partition_automatic(tenant_cluster, catalog):
    """A bounded worker promotes a busy owner and returns an idle one."""
    c = tenant_cluster
    base = _install_document_cluster(c, 2, documents=True, indexed_writes=True)[0]
    tables = json.loads(c.config_path.read_text())["tenant_isolation"]["tables"]
    root, child = tables
    root.update(partitioned=True)
    child.update(
        replica_principal="basic:tenant-worker",
        partition={
            "tenant_id": "t0",
            "name": "tenant_copy",
            "mode": "catalog" if catalog else "automatic",
            "window_ms": 2500,
            "windows": 2,
            "cooldown_ms": 8000,
            "promote_writes": 1,
            "demote_writes": 0,
        },
    )
    placement = {"automatic_slots": 1, "migration_interval_ms": 1000}
    if catalog:
        placement.update(sql_management=True, transfers={})
    _activate_tenant_tables(c, tables, placement=placement)
    if catalog:
        assert _placement_sql(base)[0]["generation"] == "0"
        _placement_sql(
            base, "ALTER TENANT $1 SET PLACEMENT = 'automatic' IF GENERATION 0"
        )
        _placement_sql(
            base,
            "ALTER TENANT $1 SET PLACEMENT = 'shared' IF GENERATION 0",
            expected=409,
        )
        _placement_sql(
            base,
            "ALTER TENANT $1 SET PLACEMENT = 'automatic'",
            params=("t1",),
            expected=403,
        )
        assert _placement_sql(base)[0]["generation"] == "1"
    else:
        _placement_sql(base, expected=403)
    grant, sql, command = _tenant_worker(c, base, ["tenant_docs", "tenant_copy"])
    grant()
    command(
        "CUTOVER TENANT REPLICA", {"source": "tenant_docs"}, 403, table="tenant_copy"
    )
    job = {"id": "move"}
    command(
        "SUBMIT TENANT JOB",
        {**job, "task": "replicate", "source": "tenant_docs"},
        table="tenant_copy",
    )

    def control(name):
        return _tenant_control(c, root["table_id"], name)

    def write(label):
        sql(
            "UPDATE tenant_docs SET label=$1 WHERE _id=$2",
            [label, _native_key("t0", "a")],
        )

    # Stop producing new work once the durable decision has committed.
    # The job must progress even without a client polling its status.
    assert wait_until(lambda: control("observation"), timeout_s=45)
    for batch in range(40):
        if control("observation").get("moving"):
            break
        write(f"active{batch}")
        time.sleep(0.8)
    else:
        raise AssertionError("automatic worker did not observe sustained writes")

    def owner(table, epoch):
        current = control("handoff")
        return (
            current.get("target") == table["table_id"] and current.get("epoch") == epoch
        )

    assert wait_until(lambda: owner(child, 1), timeout_s=60)
    write("promoted")
    assert sql("SELECT label FROM tenant_copy")["rows"] == [["promoted"]]
    assert wait_until(lambda: owner(root, 2), timeout_s=60)
    if catalog:
        status = _placement_sql(base)[0]
        assert status["mode"] == "automatic" and status["owner"] == "shared"
    write("demoted")
    assert sql("SELECT label FROM tenant_docs")["rows"] == [["demoted"]]
    assert sql("SELECT label FROM tenant_copy")["rows"] == [["promoted"]]
    command("CANCEL TENANT JOB", job, table="tenant_copy")
    c.assert_processes_alive()


@pytest.mark.parametrize(
    "tenant_cluster", ["pool", _quepaxa_case("quepaxa-pool")], indirect=True
)
def test_tenant_partition_pool(tenant_cluster):
    """Reconcile six data processes into two disjoint groups before moving."""
    c = tenant_cluster
    base = _install_document_cluster(c, 2, documents=True, indexed_writes=True)[0]
    config = json.loads(c.config_path.read_text())
    config.update(
        disable_shard_alloc=False, min_shard_size_bytes=1, shard_cooldown_millis=1000
    )
    c.config_path.write_text(json.dumps(config))
    tables = config["tenant_isolation"]["tables"]
    root, child = tables
    root.update(partitioned=True)
    child.update(
        replica_principal="basic:tenant-worker",
        partition={
            "tenant_id": "t0",
            "name": "tenant_copy",
            "mode": "dedicated",
            "isolate": True,
        },
    )
    pool = [7, 8, 9]
    if c.backend == "quepaxa":
        # Exercise routing through an ingress which has just retired its
        # local copy. The first roster depends on node registration order.
        def initial_voters():
            for snapshot in c.metadata_snapshots():
                if not snapshot:
                    continue
                groups = {
                    r["group_id"]
                    for r in snapshot["ranges"]
                    if r["table_id"] == child["table_id"]
                }
                for intent in snapshot["placement_intents"]:
                    if (
                        intent["record"]["group_id"] in groups
                        and len(intent["peer_node_ids"]) == 3
                    ):
                        return intent["peer_node_ids"]
            return None

        peers = wait_until(initial_voters, timeout_s=30)
        assert peers
        ingress = min(peers)
        base = c.data_api_urls[ingress - 4]
        if ingress in pool:
            pool[pool.index(ingress)] = 4
    shared = sorted(set(range(4, 10)) - set(pool))
    rule = {"tenant_id": "t0", "consensus_groups": "partition", "node_ids": pool}
    endpoints = _activate_tenant_tables(c, tables, placement={"overrides": [rule]})

    def converged(fixed=None):
        observations = {
            name: c.fully_replicated_topology(
                name,
                shard_count=1,
                node_ids=nodes,
                physical_only=True,
                fixed_topology=fixed[name] if fixed is not None else None,
            )
            for name, nodes in (
                ("tenant_copy", pool),
                ("tenant_grants", shared),
                ("tenant_docs", shared),
            )
        }
        return observations if all(observations.values()) else None

    initial = wait_until(converged, timeout_s=180, interval_s=0.5)
    assert initial, [
        (intent["record"]["group_id"], intent["peer_node_ids"])
        for snapshot in c.last_metadata_snapshots[:1]
        if snapshot
        for intent in snapshot["placement_intents"]
    ]
    leader = 1 if c.backend == "quepaxa" else c.metadata_stable_leader_id(timeout_s=30)
    assert leader
    _run_tenant_sdk(
        "TestTenantPoolNative",
        "tenant-pool",
        endpoints[leader - 1],
        json.dumps(
            {
                "Whole": {child["table_id"]: 3},
                "Pool": pool,
                "QuePaxa": c.backend == "quepaxa",
            }
        ),
        timeout=150,
    )
    grant, sql, command = _tenant_worker(c, base, ["tenant_docs", "tenant_copy"])
    grant()
    assert sql("SELECT label FROM tenant_copy")["rows"] == []
    sql(
        "UPDATE tenant_docs SET label=$1 WHERE _id=$2",
        ["before", _native_key("t0", "a")],
    )
    for _ in range(6):
        if (
            command(
                "CUTOVER TENANT REPLICA", {"source": "tenant_docs"}, table="tenant_copy"
            )["status"]
            == "cutover"
        ):
            break
    else:
        raise AssertionError("dedicated pool did not accept the tenant")
    # Losing a successful acknowledgement must not start a reverse copy.
    assert (
        command(
            "CUTOVER TENANT REPLICA", {"source": "tenant_docs"}, table="tenant_copy"
        )["status"]
        == "cutover"
    )
    assert sql("SELECT label FROM tenant_copy")["rows"] == [["before"]]
    sql(
        "UPDATE tenant_docs SET label=$1 WHERE _id=$2",
        ["isolated", _native_key("t0", "a")],
    )
    assert sql("SELECT label FROM tenant_copy")["rows"] == [["isolated"]]
    # A follower can report the new applied index before the leader.
    # Wait for current evidence on every replica, holding placement fixed.
    final = wait_until(lambda: converged(initial), timeout_s=10, interval_s=0.25)
    assert final == initial
    c.assert_processes_alive()


def test_tenant_dedicated_range_round_trip(tenant_cluster):
    """Split and merge a staging copy while the active policy pins its owners."""
    cluster = tenant_cluster
    config = json.loads(cluster.config_path.read_text())
    config.update(
        disable_shard_alloc=False,
        max_shard_size_bytes=128 << 20,
        min_shard_size_bytes=1,
        max_shards_per_table=4,
        shard_cooldown_millis=1000,
        min_shard_merge_age_millis=0,
    )
    cluster.config_path.write_text(json.dumps(config))
    rule = {"tenant_id": "t1", "consensus_groups": "dedicated"}
    endpoints = _install_document_cluster(cluster, 3, documents=True, staging_rule=rule)

    def converged(shards):
        topology = cluster.fully_replicated_topology("tenant_stage", shard_count=shards)
        if not topology:
            return False
        if shards == 3:
            prefix = "t/" + _encode(b"t1")
            for snapshot in cluster.last_metadata_snapshots:
                assert any(
                    int(r["table_id"]) == topology[0]
                    and r["start_key"] == prefix + "/"
                    and r["end_key"] == prefix + "0"
                    for r in snapshot["ranges"]
                )
        return cluster.fully_replicated_topology(
            "tenant_grants", shard_count=shards
        ) and cluster.fully_replicated_topology("tenant_docs", shard_count=1)

    def verify_rows(table):
        for number, base in enumerate(endpoints):
            tenant = f"t{number}"
            # The final range descriptor can precede serving leases and
            # grant-table read barriers. Retry only transient unavailability.
            deadline = time.monotonic() + 30
            while True:
                response = requests.post(
                    base + f"/tables/{table}/query",
                    headers=_headers(tenant, table),
                    json={"fields": ["label"]},
                    timeout=20,
                )
                if response.status_code != 503 or time.monotonic() >= deadline:
                    break
                time.sleep(0.25)
            assert response.status_code == 200, response.text[:250]
            hits = response.json()["responses"][0]["hits"]["hits"]
            assert [r["_id"] for r in hits] == [_native_key(tenant, "a")]
            assert hits[0]["_source"]["label"] == row_label(tenant, 0)

    def verify(shards):
        assert wait_until(lambda: converged(shards), timeout_s=180, interval_s=0.5)
        verify_rows("tenant_docs")
        for number, base in enumerate(endpoints):
            tenant = f"t{number}"
            denied = requests.post(
                base + "/tables/tenant_stage/query",
                headers=_headers(tenant, "tenant_stage"),
                json={"fields": ["label"]},
                timeout=20,
            )
            assert denied.status_code in (403, 404)

    verify(3)
    profile = json.loads(cluster.config_path.read_text())["tenant_isolation"]
    profile["placement"]["overrides"][0]["consensus_groups"] = "coalesce"
    _activate_tenant_tables(cluster, profile["tables"], placement=profile["placement"])
    verify(1)

    # Activate the prepared destination through ordinary owner publication.
    # Check all three images after both splits and merges.
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        target = _install_tenant_policy(
            cluster, admin, cluster.table_ids["tenant_stage"], "account", "tenant_stage"
        )
    target.update(tenant_column="account", document_api=True)
    _activate_tenant_tables(cluster, [*profile["tables"], target])
    verify_rows("tenant_stage")


@pytest.mark.parametrize("tenant_cluster", ["pgwire-rw"], indirect=True)
def test_tenant_pgwire_owner_change(tenant_cluster):
    """A buffered read and an uncommitted write both depend on the old owner."""
    psycopg = pytest.importorskip("psycopg")
    c = tenant_cluster
    _install_document_cluster(
        c,
        2,
        documents=True,
        indexed_writes=True,
        rows_per_tenant=3,
        transaction_tables=("tenant_other",),
    )
    root, other, child = json.loads(c.config_path.read_text())["tenant_isolation"][
        "tables"
    ]
    root.update(partitioned=True, sql_set_writes=False, sql_transactions=False)
    child.update(
        replica_principal="basic:tenant-worker",
        partition={"tenant_id": "t0", "name": "tenant_copy", "mode": "dedicated"},
    )
    base = _activate_tenant_tables(c, [root, other, child])[0]
    password = secrets.token_urlsafe(24)
    grant, sql, command = _tenant_worker(
        c,
        base,
        ["tenant_docs", "tenant_copy", "tenant_other"],
        replication=True,
        password=password,
    )
    grant(replicate=True, sql_transactions=True)
    query = "SELECT label FROM tenant_docs ORDER BY label"
    target = "SELECT label FROM tenant_other ORDER BY label"
    insert = (
        "INSERT INTO tenant_other (_id,account,label,embedding) "
        "SELECT _id,account,label,embedding FROM tenant_docs"
    )

    def connect():
        return psycopg.connect(
            host="127.0.0.1",
            port=c.pgwire_ports[0],
            dbname="default",
            user="tenant-worker",
            password=password,
            autocommit=True,
            connect_timeout=10,
        )

    with connect() as reader, connect() as writer:
        # An insert outside the original result changes only the source head.
        extra = _native_key("t0", "extra")
        writer.execute("BEGIN READ WRITE")
        assert writer.execute(insert).rowcount == 3
        sql(
            "INSERT INTO tenant_docs (_id,account,label,embedding) VALUES ($1,'t0','extra','[1,0]')",
            [extra],
        )
        with pytest.raises(psycopg.errors.SerializationFailure):
            writer.execute("COMMIT")
        # A participant conflict finishes the native transaction.
        assert writer.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        assert sql(target)["rows"] == []
        sql("DELETE FROM tenant_docs WHERE _id=$1", [extra])

        reader.execute("BEGIN READ ONLY")
        reader.execute("DECLARE watch CURSOR FOR " + query)
        assert reader.execute("FETCH 1 FROM watch").fetchall() == [("t0",)]
        assert reader.execute("FETCH 1 FROM watch").fetchall() == [("t0/001",)]
        writer.execute("BEGIN READ WRITE")
        assert writer.execute(insert).rowcount == 3
        assert len(writer.execute(target).fetchall()) == 3
        assert sql(target)["rows"] == []
        for _ in range(8):
            result = command(
                "CUTOVER TENANT REPLICA", {"source": "tenant_docs"}, table="tenant_copy"
            )
            if result["status"] == "cutover":
                break
        assert result["status"] == "cutover"
        assert (
            _tenant_control(c, root["table_id"], "handoff")["target"]
            == child["table_id"]
        )

        with pytest.raises(psycopg.errors.SerializationFailure):
            reader.execute("FETCH 1 FROM watch")
        reader.execute("ROLLBACK")
        with pytest.raises(psycopg.errors.SerializationFailure):
            writer.execute("COMMIT")
        writer.execute("ROLLBACK")
        assert sql(target)["rows"] == []
        writer.execute("BEGIN READ WRITE")
        assert writer.execute(insert).rowcount == 3
        writer.execute("COMMIT")
        assert reader.execute(target).fetchall() == reader.execute(query).fetchall()
    c.assert_processes_alive()


def _tenant_pgwire_backends(mode):
    return pytest.mark.parametrize(
        "tenant_cluster",
        [
            pytest.param(
                {"backend": "raft", "pgwire": mode, "data_gateway": False}, id=mode
            ),
            pytest.param({"backend": "raft", "pgwire": mode}, id="raft"),
            _quepaxa_backend(pgwire=mode),
        ],
        indirect=True,
    )


@_tenant_pgwire_backends("pgwire")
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


@tenant_replication_backends
@pytest.mark.parametrize("delegated", [False, True])
def test_tenant_document_write_delivery(tenant_cluster, delegated):
    c = tenant_cluster
    endpoints = _install_document_cluster(
        c, 3, documents=True, indexed_writes=True, delegated=delegated
    )
    base = endpoints[0]
    ingress = c.data_urls[0] if c.tenant_data_gateway else c.metadata_admin_urls[0]
    password = secrets.token_urlsafe(24)
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def provision(name, replicate):
            response = admin.post(
                ingress + "/auth/v1/users/" + name,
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
        # A concurrent replication commit can invalidate the SELECT snapshot.
        # Only restart this complete read, never the job or an individual page.
        if response.status_code in (429, 503) or retryable_snapshot_conflict(response):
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
        metadata = not c.tenant_data_gateway
        _stop(c, metadata, 0)
        c.restart_crashed_node(metadata=metadata, index=0)
        c.wait_for_metadata_work_owner(timeout_s=45)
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


def _cold_tenant_read(base, auth, body):
    # Registration can precede availability of the consistent SQL read.
    # Retry only the fixture's read-only probes while the roster is pinned.
    assert body.keys() <= {"statement", "parameters", "limit"}
    assert body["statement"] in {
        "SELECT label FROM tenant_docs",
        "SELECT count(*) FROM tenant_restore",
        "SELECT label FROM tenant_restore ORDER BY label",
        "SELECT label FROM tenant_docs WHERE _id=$1",
        "SELECT label FROM native_docs WHERE _id=$1",
        "SELECT label FROM native_rows WHERE _id=$1",
    }
    deadline = time.monotonic() + 45
    while True:
        remaining = deadline - time.monotonic()
        assert remaining > 0, "cold tenant SQL read timed out"
        response = requests.post(
            base + "/sql", auth=auth, json=body, timeout=min(30, remaining)
        )
        if response.status_code == 503:
            if not _retryable_consistent_read(response.json()):
                return response
        elif response.status_code == 409:
            # A leadership change invalidates the retained cut. Start a
            # fresh autocommit SELECT only when no page or receipt escaped.
            diagnostic = response.json()
            if not (
                isinstance(diagnostic, dict)
                and diagnostic.keys()
                == {"code", "message", "retryable", "transaction_status"}
                and diagnostic["code"] == "40001"
                and diagnostic["transaction_status"] == "idle"
                and diagnostic["retryable"] is True
                and isinstance(diagnostic["message"], str)
                and diagnostic["message"].startswith(
                    "The retained read snapshot is no longer available."
                )
            ):
                return response
        else:
            return response
        time.sleep(0.25)


def _tenant_source_probe(base, password):
    response = _cold_tenant_read(
        base,
        ("tenant-worker", password),
        {"statement": "SELECT label FROM tenant_docs", "parameters": []},
    )
    return response.status_code, response.json()


def test_cold_tenant_read_retries_only_consistency_diagnostic(monkeypatch):
    from unittest.mock import Mock

    body = {"statement": "SELECT label FROM tenant_docs"}
    unavailable = Mock(status_code=503)
    unavailable.json.return_value = dict(
        code="53300",
        retryable=True,
        message="A consistent SQL statement read is temporarily unavailable. Retry the complete statement after a bounded delay.",
    )
    denied = Mock(status_code=403)
    post = Mock(side_effect=[unavailable, denied])
    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    assert _cold_tenant_read("local", None, body) is denied
    assert post.call_count == 2
    assert all(call.kwargs["json"] == body for call in post.call_args_list)
    post.reset_mock()
    post.side_effect = [unavailable]
    unavailable.json.return_value["transaction_id"] = 1
    assert _cold_tenant_read("local", None, body) is unavailable
    with pytest.raises(AssertionError):
        _cold_tenant_read("local", None, {"statement": "DELETE FROM tenant_docs"})
    assert post.call_count == 1


def test_cold_tenant_read_restarts_only_an_idle_unpublished_snapshot(monkeypatch):
    from unittest.mock import Mock, call

    body = {
        "statement": "SELECT label FROM native_rows WHERE _id=$1",
        "parameters": ["k"],
    }
    expired = Mock(status_code=409)
    expired.json.return_value = {
        "code": "40001",
        "retryable": True,
        "transaction_status": "idle",
        "message": "The retained read snapshot is no longer available.",
    }
    complete = Mock(status_code=200)
    post = Mock(side_effect=[expired, complete])
    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    assert _cold_tenant_read("local", None, body) is complete
    request = call("local/sql", auth=None, json=body, timeout=30)
    assert post.call_args_list == [request, request]

    for update in (
        {"message": "Serialization failure"},
        {"code": "53300"},
        {"transaction_status": "active"},
        {"retryable": False},
        {"rows": []},
        {"transaction_id": 1},
        {"receipt": {}},
    ):
        refused = Mock(status_code=409)
        refused.json.return_value = {**expired.json.return_value, **update}
        post.reset_mock()
        post.side_effect = [refused]
        assert _cold_tenant_read("local", None, body) is refused
        assert post.call_count == 1
    for field in ("transaction_id", "cursor"):
        with pytest.raises(AssertionError):
            _cold_tenant_read("local", None, {**body, field: 1})


def _tenant_worker(
    c,
    base,
    tables,
    *,
    replication=False,
    password=None,
    username="tenant-worker",
):
    password = password or secrets.token_urlsafe(24)
    key = f"v1/{_encode(b't0')}/{_encode(('basic:' + username).encode())}"
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        # Data and metadata listeners have independent local account stores.
        ingresses = (
            [c.data_urls[c.data_api_urls.index(base)]]
            if getattr(c, "tenant_data_gateway", False)
            else [c.metadata_admin_urls[0]]
        )
        if isinstance(c, PgwireBackupCluster) or getattr(c, "tools", False):
            ingresses.append(c.data_urls[0])
        for ingress in dict.fromkeys(ingresses):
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

    def sql(
        statement,
        params=None,
        expected=200,
        *,
        limit=None,
        recover=False,
        cold_read=False,
    ):
        body = {"statement": statement, "parameters": params or []}
        if limit is not None:
            body["limit"] = limit
        if cold_read:
            assert not recover
            response = _cold_tenant_read(base, (username, password), body)
        else:
            response = requests.post(
                base + "/sql", auth=(username, password), json=body, timeout=30
            )
        # Only a tenant transaction carries a request-bound durable receipt.
        # Ask again with the exact same body after an explicit unknown result.
        # A timeout, a generic refusal, or another unknown remains a failure.
        if (
            recover
            and expected == 200
            and statement == "COMMIT TENANT TRANSACTION $1 ON $2"
            and response.status_code == 503
            and response.json() == {"error": "tenant mutation outcome unknown"}
        ):
            response = requests.post(
                base + "/sql", auth=(username, password), json=body, timeout=30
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
                or "tenant replica phase=" in line
            ][-4:],
        )
        return response.json()

    def command(name, data, expected=200, *, table="tenant_docs", recover=False):
        result = sql(name + " $1 ON $2", [data, table], expected, recover=recover)
        if expected == 200:
            return json.loads(result["rows"][0][0])

    return grant, sql, command


def _native_key(tenant, key):
    return f"t/{_encode(tenant.encode())}/{_encode(key.encode())}"


@tenant_replication_backends
def test_tenant_tools(tenant_cluster):
    c = tenant_cluster
    c.tools = True
    endpoints = _install_document_cluster(
        c,
        2,
        documents=True,
        placement={
            "overrides": [{"tenant_id": "t0", "limits": {"memory_bytes": 8 << 20}}]
        },
    )
    password = secrets.token_urlsafe(24)
    grant, sql, _ = _tenant_worker(c, endpoints[0], ["tenant_docs"], password=password)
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
    # A valid request fits within the transport envelope but its parsed
    # metadata exceeds this tenant's arena. The next request stays usable.
    rpc("ping", {"_meta": {"items": [0] * 150000}}, expected=413)
    assert rpc("ping")["result"] == {}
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
    # Each voter must serve its first document scan after recovery, before
    # a SQL query or point lookup can finish publishing its policy receipt.
    for base in endpoints:
        response = requests.post(
            base + "/tables/tenant_docs/query",
            headers=_headers("t0", "tenant_docs"),
            json={"fields": ["label"]},
            timeout=30,
        )
        assert response.status_code == 200, response.text[:180]
        hits = response.json()["responses"][0]["hits"]["hits"]
        assert [hit["_source"] for hit in hits] == [{"label": "t0"}]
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


@_tenant_pgwire_backends("pgwire-rw")
def test_tenant_managed_sql_after_writer_barrier(tenant_cluster):
    psycopg = pytest.importorskip("psycopg")
    c = tenant_cluster
    base = _install_document_cluster(
        c, 2, documents=True, indexed_writes=True, protected_writers=True
    )[0]
    writer = _placement_sql(base, "SHOW TENANT WRITER ON tenant_docs", ())
    assert writer["writer_version"] == 1
    assert int(writer["table_id"]) == c.table_ids["tenant_docs"]
    password = secrets.token_urlsafe(24)
    grant, sql, command = _tenant_worker(c, base, ("tenant_docs",), password=password)
    grant(sql_transactions=True)
    key = _native_key("t0", "a")

    def label():
        return sql("SELECT label FROM tenant_docs WHERE _id=$1", [key])["rows"]

    with psycopg.connect(
        host="127.0.0.1",
        port=c.pgwire_ports[0],
        dbname="default",
        user="tenant-worker",
        password=password,
        autocommit=True,
        connect_timeout=10,
    ) as conn:
        conn.execute("UPDATE tenant_docs SET label='point' WHERE _id=%s", (key,))
        assert label() == [["point"]]
        changed = conn.execute(
            "UPDATE tenant_docs SET label='set' WHERE label='point' RETURNING _id"
        ).fetchall()
        assert changed == [(key,)]
        payload = {
            "id": "approved-update",
            "statements": [
                {
                    "statement": "UPDATE tenant_docs SET label='receipt' WHERE _id=$1",
                    "parameters": [key],
                }
            ],
        }
        command("COMMIT TENANT TRANSACTION", payload)
        assert label() == [["receipt"]]
        start = command("POLL TENANT CHANGES", {})["cursor"]
        conn.execute("BEGIN READ WRITE")
        conn.execute("UPDATE tenant_docs SET label='block' WHERE _id=%s", (key,))
        assert label() == [["receipt"]]
        conn.execute("COMMIT")
        command("COMMIT TENANT TRANSACTION", payload)
        assert label() == [["block"]]
        conn.execute("BEGIN READ WRITE")
        conn.execute("DELETE FROM tenant_docs WHERE _id=%s", (key,))
        grant(sql_transactions=True, raw_changes=True)
        with pytest.raises(psycopg.Error):
            conn.execute("COMMIT")
        conn.execute("ROLLBACK")
    # A raw request has no SQL intent, even for a key in the caller's scope.
    denied = requests.post(
        base + "/tables/tenant_docs/batch",
        json={"deletes": [key]},
        auth=("tenant-worker", password),
        timeout=20,
    )
    assert denied.status_code == 403, denied.text[:180]
    assert label() == [["block"]]
    events = command("POLL TENANT CHANGES", {"after": start})["events"]
    assert [event["keys"] for event in events] == [[key]]


@_tenant_pgwire_backends("pgwire-rw")
def test_tenant_pgwire_transactions(tenant_cluster):
    _pgwire_transactions(tenant_cluster, protected_writers=False)


@_tenant_pgwire_backends("pgwire-rw")
def test_tenant_pgwire_transactions_after_writer_barrier(tenant_cluster):
    # The barrier outlives the migration. Mix scoped and ordinary writers
    # in the same transaction without enabling an online migration.
    _pgwire_transactions(tenant_cluster, protected_writers=True)


def _pgwire_transactions(c, *, protected_writers):
    psycopg = pytest.importorskip("psycopg")
    base = _install_document_cluster(
        c,
        2,
        documents=True,
        native=True,
        indexed_writes=True,
        protected_writers=protected_writers,
    )[0]
    if protected_writers:
        for table in ("tenant_docs", "native_rows"):
            writer = _placement_sql(base, f"SHOW TENANT WRITER ON {table}", ())
            assert int(writer["table_id"]) == c.table_ids[table]
            assert writer["writer_version"] == 1
    password = secrets.token_urlsafe(24)
    tables = ("tenant_docs", "native_docs", "native_rows")
    grant, sql, command = _tenant_worker(c, base, tables, password=password)
    key = _native_key("t0", "block")

    def committed(label, *, cold=False):
        for table in tables:
            rows = sql(
                f"SELECT label FROM {table} WHERE _id=$1", [key], cold_read=cold
            )["rows"]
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
        identifier = conn.execute(
            "INSERT INTO native_rows (account,label,embedding) VALUES ('t0','generated','[1,0]') RETURNING _id"
        ).fetchone()[0]
        assert identifier.startswith(f"t/{_encode(b't0')}/")
        conn.execute("DELETE FROM native_rows WHERE label='generated'")
        with pytest.raises(psycopg.Error):
            conn.execute("ALTER TENANT 't0' SET PLACEMENT = 'automatic'")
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

    # The gateway must recover the one mixed decision and discard the
    # disconnected transaction. No mutation is retried after process loss.
    metadata = not c.tenant_data_gateway
    _stop(c, metadata, 0)
    c.restart_crashed_node(metadata=metadata, index=0)
    c.wait_for_metadata_work_owner(timeout_s=45)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    committed("final", cold=True)
    _assert_tenant_commit_lineage(c)
    c.assert_processes_alive()


@_tenant_pgwire_backends("pgwire-rw")
def test_tenant_mixed_commit_lost_pgwire_reply(tenant_cluster):
    import select

    psycopg = pytest.importorskip("psycopg")
    c = tenant_cluster
    base = _install_document_cluster(
        c, 2, documents=True, native=True, indexed_writes=True
    )[0]
    password = secrets.token_urlsafe(24)
    tables = ("tenant_docs", "native_docs", "native_rows")
    grant, sql, command = _tenant_worker(c, base, tables, password=password)
    grant(sql_transactions=True)
    cursor = command("POLL TENANT CHANGES", {})["cursor"]
    key = _native_key("t0", "unobserved")
    metadata = not c.tenant_data_gateway
    conn = psycopg.connect(
        host="127.0.0.1",
        port=c.pgwire_ports[0],
        dbname="default",
        user="tenant-worker",
        password=password,
        autocommit=True,
        connect_timeout=10,
    )
    try:
        conn.execute("BEGIN READ WRITE")
        for table in tables:
            conn.execute(
                f"INSERT INTO {table} (_id,account,label,embedding) VALUES (%s,'t0','once','[1,0]')",
                (key,),
            )
        # Send exactly one COMMIT. Wait for the first response byte, then
        # kill the gateway without consuming the result or issuing a retry.
        wire = conn.pgconn
        wire.send_query(b"COMMIT")
        assert wait_until(lambda: wire.flush() == 0, timeout_s=10)
        assert select.select([wire.socket], [], [], 45)[0]
        _stop(c, metadata, 0)
    finally:
        conn.close()

    c.restart_crashed_node(metadata=metadata, index=0)
    c.wait_for_metadata_work_owner(timeout_s=45)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    for table in tables:
        result = sql(f"SELECT label FROM {table} WHERE _id=$1", [key], cold_read=True)
        assert result["rows"] == [["once"]]
    events = command("POLL TENANT CHANGES", {"after": cursor})["events"]
    assert [event["keys"] for event in events] == [[key]]
    _assert_tenant_commit_lineage(c)
    c.assert_processes_alive()


def _assert_tenant_commit_lineage(cluster):
    # A visible write can still leak its durable receipt if the maintainer
    # addresses the coordinator using the legacy table ID on restart.
    for path in cluster.metadata_log_paths + cluster.data_log_paths:
        with path.open(errors="replace") as lines:
            invalid = any(
                "stable transaction coordinator acknowledgement" in line
                and "err=InvalidTimelineDecision" in line
                for line in lines
            )
        assert not invalid, f"invalid coordinator acknowledgement in {path.name}"


@_tenant_pgwire_backends("pgwire")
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


@_tenant_pgwire_backends("pgwire-rw")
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

    # A trusted principal has no local SQL login. The relational row and
    # timeline grant must be prepared together under the admitted table.
    headers = token(c.table_ids["native_rows"], table="native_rows")
    with psycopg.connect(
        host="127.0.0.1",
        port=c.pgwire_ports[0],
        dbname="default",
        user="__antfly_trusted_principal__",
        password=headers["X-Antfly-Trusted-Principal"],
        sslmode="disable",
        autocommit=True,
        connect_timeout=10,
    ) as conn:
        row = _native_key("t0", "old")
        stmt = "UPDATE native_rows SET label=%s WHERE _id=%s RETURNING label"
        conn.execute("BEGIN READ WRITE")
        assert conn.execute(stmt, ("accepted", row)).fetchall() == [("accepted",)]
        conn.execute("COMMIT")
        conn.execute("BEGIN READ WRITE")
        assert conn.execute(stmt, ("revoked", row)).fetchall() == [("revoked",)]
        grant(False)
        with pytest.raises(psycopg.Error):
            conn.execute("COMMIT")
        conn.execute("ROLLBACK")
        assert conn.execute(
            "SELECT label FROM native_rows WHERE _id=%s", (row,)
        ).fetchall() == [("accepted",)]
    _assert_tenant_commit_lineage(c)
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


def test_tenant_exclusive_sql(tenant_cluster):
    c = tenant_cluster
    _install_document_cluster(c, 2, documents=True, native=True)
    tables = json.loads(c.config_path.read_text())["tenant_isolation"]["tables"]
    for entry in tables:
        if entry["table_id"] == c.table_ids["native_rows"]:
            entry["exclusive_tenant"] = "t0"
        if entry["table_id"] == c.table_ids["legacy_rows"]:
            entry["exclusive_tenant"] = "t1"
    base = _activate_tenant_tables(c, tables)[0]
    grant, sql, _ = _tenant_worker(c, base, ("native_rows", "legacy_rows"))
    grant()
    assert sql("SELECT label FROM native_rows")["rows"] == [["visible"]]
    sql("SELECT label FROM legacy_rows", expected=403)
    sql(
        "SELECT n.label FROM native_rows n JOIN legacy_rows l ON n.account=l.account",
        expected=403,
    )
    sql("DELETE FROM legacy_rows", expected=403)
    assert sql("SELECT label FROM native_rows")["rows"] == [["visible"]]


def _replace_migration_voter(c, query, parameters, expected):
    """Observe the committed checkpoint on another ingress with a voter down."""
    if c.backend == "raft":
        leader = c.metadata_stable_leader_id(timeout_s=30)
        assert leader
        index = leader - 1
    else:
        # QuePaxa has no elected Raft leader. Remove the first catalog
        # voter and require a fresh read through a second data process.
        index = 0
    _stop(c, True, index)
    try:
        if c.backend == "raft":
            successor = c.metadata_leader_id(timeout_s=45)
            assert successor and successor != leader
            endpoint = c.metadata_admin_urls[successor - 1] + ANTFLY_PUBLIC_API_ROOT
        else:
            endpoint = c.data_api_urls[1]

        def restored():
            try:
                response = requests.post(
                    endpoint + "/sql",
                    auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                    json={"statement": query, "parameters": list(parameters)},
                    timeout=10,
                )
            except requests.RequestException:
                return False
            if response.status_code == 503:
                return False
            assert response.ok, response.text[:250]
            value = json.loads(response.json()["rows"][0][0])
            for field in (
                "table_id",
                "generation",
                "phase",
                "rows_moved",
                "mapping_bytes",
                "blocked_reason",
            ):
                assert value[field] == expected[field], value
            return True

        assert wait_until(restored, timeout_s=50)
    finally:
        c.restart_crashed_node(metadata=True, index=index)
    if c.backend == "raft":
        assert c.metadata_stable_leader_id(timeout_s=45)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)


@pytest.mark.parametrize(
    "tenant_cluster", ["raft", _quepaxa_case("quepaxa")], indirect=True
)
def test_tenant_document_rekey(tenant_cluster):
    """Revocation fences the next data page. Resume retains the committed prefix."""
    c = tenant_cluster
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            c, admin, "tenant_grants", {"num_shards": 1}
        )
        schema = {
            "storage_mode": "document",
            "default_type": "row",
            "document_schemas": {
                "row": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            k: {"type": "string"} for k in ("account", "label")
                        },
                    }
                }
            },
        }
        _create_cluster_table_when_admitted(
            c, admin, "tenant_docs", {"num_shards": 1, "schema": schema}
        )
        data = {f"old-{i}": {"account": "t0", "label": f"value-{i}"} for i in range(5)}
        data["old-other"] = {"account": "t1", "label": "other"}
        taken = _native_key("t0", "old-4")
        data[taken] = {"account": "t0", "label": "already-scoped"}
        # The first scan page ends on a full-size ID which expands sixfold
        # in JSON. Both preflight and resume have to read this checkpoint.
        legacy_id = "b" + "\x1f" * 4095
        data[legacy_id] = {"account": "t0", "label": "long"}
        _seed_cluster_docs_when_writable(c, admin, "tenant_docs", data)
        entry = _install_tenant_policy(
            c,
            admin,
            c.table_ids["tenant_docs"],
            "account",
            declarative=True,
            migrate=True,
        )
    entry.update(
        tenant_column="account",
        tenant_keys=False,
        native_sql_writes=True,
        online_rekey=True,
    )
    base = _activate_tenant_tables(
        c, [entry], placement={"transfers": {"page_rows": 1}}
    )[0]
    grant, sql, _ = _tenant_worker(c, base, ["tenant_docs"], replication=True)
    grant(rekey=True)
    lookup = "SHOW TENANT $1 MIGRATION ON tenant_docs KEY $2"
    # The operator envelope must fit a fully escaped ID even before a
    # mapping exists. Enforce the decoded byte limit independently.
    assert _placement_sql(base, lookup, ("t0", legacy_id))["new_id"] is None
    _placement_sql(base, lookup, ("t0", legacy_id + "x"), expected=400)
    start = "ALTER TENANT $1 SET MIGRATION ON tenant_docs = 'running' USING 'basic:tenant-worker' IF GENERATION "

    def state():
        return _placement_sql(base, "SHOW TENANT $1 MIGRATION ON tenant_docs")

    _placement_sql(base, start + "0", expected=409)
    _placement_sql(base, start.replace("'running'", "'preflight'") + "0")
    assert wait_until(lambda: state()["phase"] == "checked", timeout_s=65), state()
    check = state()
    assert check["writer_version"] == 1 and not check["logical_primary_key"]
    assert (
        int(check["legacy_rows"]) == 6
        and int(check["rows_scanned"]) == 7
        and int(check["rows_moved"]) == 0
    )
    assert {r[0] for r in sql("SELECT _id FROM tenant_docs")["rows"]} == set(data) - {
        "old-other"
    }
    start = start.replace("'running'", "'running_mapped'")
    _placement_sql(base, start + "1")
    assert wait_until(lambda: int(state()["rows_moved"]) > 0, timeout_s=65), repr(
        state()
    )
    grant()
    assert wait_until(
        lambda: state()["blocked_reason"] == "authorization", timeout_s=25
    ), repr(state())
    moved = int(state()["rows_moved"])
    assert 0 < moved < 6
    _replace_migration_voter(
        c, "SHOW TENANT $1 MIGRATION ON tenant_docs", ("t0",), state()
    )
    assert int(state()["rows_moved"]) == moved
    assert len(sql("SELECT label FROM tenant_docs")["rows"]) == 7
    _placement_sql(
        base,
        "ALTER TENANT $1 SET MIGRATION ON tenant_docs = 'canceled' IF GENERATION 2",
    )
    assert int(state()["rows_moved"]) == moved
    grant(rekey=True)
    _placement_sql(base, start + "3")
    assert wait_until(lambda: state()["phase"] == "ready", timeout_s=145), repr(state())
    assert int(state()["rows_moved"]) == 6
    rows = sql("SELECT _id,label FROM tenant_docs ORDER BY label")["rows"]
    assert [r[1] for r in rows] == ["already-scoped", "long"] + [
        f"value-{i}" for i in range(5)
    ]
    sql(lookup, ["t0", "old-0"], 403)
    for new_id, label in rows:
        old_id = next(key for key, doc in data.items() if doc["label"] == label)
        mapping = _placement_sql(base, lookup, ("t0", old_id))
        assert mapping["new_id"] == (None if old_id == taken else new_id)
        assert _placement_sql(base, lookup, ("t1", old_id))["new_id"] is None
    assert rows[0][0] == taken
    assert len({r[0] for r in rows}) == 7
    assert all(r[0].startswith("t/dDA/") and len(r[0]) <= 1024 for r in rows)
    before = state()
    assert int(before["mapping_count"]) == 6 and int(before["mapping_bytes"]) > 16384
    table = int(before["table_id"])
    generation = int(before["generation"])

    def export(after, expected=200, tenant="t0"):
        return _placement_sql(
            base,
            f"SHOW TENANT $1 MIGRATION ON tenant_docs MAPPINGS $2 AT {table} IF GENERATION {generation}",
            (tenant, after),
            expected,
        )

    def maintain(action, gen, code=200, physical=table):
        _placement_sql(
            base,
            f"ALTER TENANT $1 SET MIGRATION ON tenant_docs = {action} AT {physical} IF GENERATION {gen}",
            expected=code,
        )

    try:
        first = export("")
    except AssertionError as exc:
        raise AssertionError(
            [
                line
                for line in c.debug_logs().splitlines()
                if "tenant placement command" in line
            ][-4:]
        ) from exc
    assert first["next"] and len(first["mappings"]) == 1
    assert export("") == first
    export(first["next"], 409, "t1")
    export(first["next"][:-1] + "!", 400)
    found = {}
    charged = 0
    page = first
    while page["next"]:
        for pair in page["mappings"]:
            assert pair["old"] not in found
            found[pair["old"]] = pair["new"]
        charged += int(page["page_bytes"])
        page = export(page["next"])
    assert not page["mappings"]
    assert found == {
        old: key
        for key, label in rows
        for old, value in data.items()
        if old != taken and value["label"] == label
    }
    assert charged == int(before["mapping_bytes"])
    ack = "'acknowledged' RETAIN 2"
    maintain("'collect'", generation, 409)
    maintain(ack, generation, 409, table + 1)
    maintain(ack, generation)
    export(first["next"], 409)
    maintain(ack, generation, 409)
    gen = generation + 1
    maintain("'collect'", gen, 409)
    current = state()
    assert int(current["retain_until_ms"]) - int(current["acknowledged_at_ms"]) == 2000
    time.sleep(2.05)
    for left in reversed(range(6)):
        maintain("'collect'", gen)
        maintain("'collect'", gen, 409)
        gen += 1
        after = state()
        assert int(after["mapping_count"]) == left
        assert int(after["mappings_removed"]) == 6 - left
        assert int(after["mapping_bytes"]) < int(current["mapping_bytes"])
        current = after
    assert int(current["mapping_bytes"]) == 0 and current["phase"] == "ready"
    maintain("'collect'", gen, 409)
    for old in found:
        assert _placement_sql(base, lookup, ("t0", old))["new_id"] is None
    assert sql("SELECT _id,label FROM tenant_docs ORDER BY label")["rows"] == rows
    c.assert_processes_alive()


@pytest.mark.parametrize(
    "tenant_cluster", ["raft", _quepaxa_case("quepaxa")], indirect=True
)
def test_tenant_online_rekey(tenant_cluster):
    """Convert an existing SQL primary key without dropping uniqueness or tenant isolation."""
    c = tenant_cluster
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            c, admin, "tenant_grants", {"num_shards": 1}
        )
        if c.backend == "quepaxa":
            endpoint = c.data_api_urls[0]
        else:
            leader = c.metadata_stable_leader_id(timeout_s=30)
            assert leader
            endpoint = c.metadata_admin_urls[leader - 1] + ANTFLY_PUBLIC_API_ROOT

        def insert(statement):
            response = admin.post(
                endpoint + "/sql", json={"statement": statement}, timeout=30
            )
            assert response.ok, response.text[:280]

        _create_documents(admin, endpoint)

        def identity():
            response = admin.get(endpoint + "/tables/documents", timeout=10)
            if response.ok:
                return int(response.json()["table_id"])

        table_id = wait_until(identity, timeout_s=30)
        assert table_id
        # Catalog admission can precede the first consistent data read.
        assert wait_until(
            lambda: (
                admin.post(
                    endpoint + "/sql",
                    json={"statement": "SELECT id FROM documents LIMIT 1"},
                    timeout=15,
                ).ok
            ),
            timeout_s=30,
        )
        seed = "INSERT INTO documents (_id,tenant_id,id,content) VALUES "
        insert(
            seed + ",".join(f"('old{i:03}','t0','n{i}','original')" for i in range(67))
        )
        insert(seed + "('foreign','t1','n0','other')")
        pin = _install_tenant_policy(
            c, admin, table_id, table="documents", declarative=True, migrate=True
        )
    pin.update(native_sql_writes=True, tenant_keys=False, online_rekey=True)
    base = _activate_tenant_tables(c, [pin])[0]
    grant, sql, _ = _tenant_worker(c, base, ["documents"], replication=True)
    grant()
    writer = _placement_sql(base, "SHOW TENANT WRITER ON documents", ())
    assert writer["writer_version"] == 1 and writer["logical_primary_key"]
    assert int(writer["table_id"]) == table_id
    status = "SHOW TENANT $1 MIGRATION ON documents"
    action = "ALTER TENANT $1 SET MIGRATION ON documents = "

    def state():
        return _placement_sql(base, status)

    def change(mode, gen, expected=200, physical=table_id):
        arg = " USING 'basic:tenant-worker'" if mode == "running" else ""
        _placement_sql(
            base,
            action + f"'{mode}'" + arg + f" AT {physical} IF GENERATION {gen}",
            expected=expected,
        )

    assert state()["phase"] == "idle"
    sql(status, ["t0"], 403)
    # A replacement relation may have the same generation, even when idle.
    other = 1 if table_id != 1 else 2
    change("running", 0, 409, other)
    assert state()["phase"] == "idle"
    change("running", 0)
    change("running", 0, 409)
    assert wait_until(
        lambda: state()["blocked_reason"] == "authorization", timeout_s=25
    ), state()
    _replace_migration_voter(c, status, ("t0",), state())
    change("canceled", 1, 409, other)
    assert state()["phase"] != "canceled"
    change("canceled", 1)
    assert state()["phase"] == "canceled"
    grant(rekey=True)
    assert sql("SELECT content FROM documents WHERE id='n0'")["rows"] == [["original"]]
    sql(seed + "('wrong','t0','bad','raw')", expected=403)
    change("running", 2)
    assert wait_until(lambda: int(state()["rows_moved"]) > 0, timeout_s=35), (
        repr(state()),
        [s for s in c.debug_logs().splitlines() if "tenant maintenance" in s][-3:],
    )
    sql("UPDATE documents SET content='changed' WHERE id='n0'")
    stmt = "INSERT INTO documents (tenant_id,id,content) VALUES ('t0','another','concurrent') RETURNING _id"
    assert sql(stmt)["rows"][0][0].startswith("t/dDA/")
    assert wait_until(lambda: state()["phase"] == "ready", timeout_s=90), state()
    assert state()["writer_version"] == 1 and state()["logical_primary_key"]
    assert int(state()["legacy_rows"]) == 67
    assert int(state()["rows_moved"]) == 67
    change("canceled", 3, 409)
    assert sql("SELECT content FROM documents WHERE id='n0'")["rows"] == [["changed"]]
    keys = sql("SELECT _id FROM documents ORDER BY id")["rows"]
    assert len(keys) == 68 and all(r[0].startswith("t/dDA/") for r in keys)
    assert len({r[0] for r in keys}) == 68
    sql(
        "INSERT INTO documents (tenant_id,id,content) VALUES ('t0','n0','duplicate')",
        expected=409,
    )
    sql(
        "INSERT INTO documents (tenant_id,id,content) VALUES ('t1','x','cross')",
        expected=403,
    )
    # A different tenant remains on mixed reads until independently enrolled.
    cfg = json.loads(c.config_path.read_text())["tenant_isolation"]
    spec = {
        "TenantID": "t1",
        "Worker": "basic:second-copy",
        "Tables": {"documents": table_id},
        "GrantsTableID": cfg["grants_table_id"],
        "Rekey": True,
    }
    _run_tenant_sdk(
        "TestTenantWorkerNative",
        "tenant-worker",
        base,
        json.dumps(spec),
    )
    c.assert_processes_alive()


def test_tenant_index_placement_requires_adaptive_source(tenant_cluster):
    c = tenant_cluster
    endpoints = _install_document_cluster(
        c, 2, documents=True, indexed_writes=True, partition_indexes=True
    )
    root, child = json.loads(c.config_path.read_text())["tenant_isolation"]["tables"]
    root.update(partitioned=True)
    child.update(
        adaptive_search=True,
        native_text_index="words",
        native_vector_index="dense",
        replica_principal="basic:tenant-worker",
        partition={"tenant_id": "t0", "name": "tenant_copy", "mode": "catalog"},
    )
    _activate_tenant_tables(
        c,
        [root, child],
        placement={"automatic_slots": 1, "sql_management": True, "transfers": {}},
    )
    base = endpoints[0]
    for mode in ("text", "vector", "indexes"):
        _placement_sql(
            base,
            f"ALTER TENANT $1 SET PLACEMENT = '{mode}' IF GENERATION 0",
            expected=400,
        )
    assert _placement_sql(base)[0]["generation"] == "0"

    # A plan already published through the SDK remains visible for repair,
    # but the worker must reject it before copying a single page.
    grant, sql, command = _tenant_worker(
        c, base, ["tenant_docs", "tenant_copy"], replication=True
    )
    grant(replicate=True)
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {
                f"c1/{root['table_id']}/t/{_encode(b't0')}/placement": {
                    "target": child["table_id"],
                    "root": root["table_id"],
                    "generation": 1,
                    "worker": "basic:tenant-worker",
                    "mode": "indexes",
                    "text": True,
                }
            },
        )
    assert _placement_sql(base)[0]["mode"] == "indexes"
    command("SYNC TENANT REPLICA", {"source": "tenant_docs"}, 403, table="tenant_copy")
    assert sql("SELECT label FROM tenant_copy")["rows"] == []
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'dedicated' IF GENERATION 1")
    assert _placement_sql(base)[0]["generation"] == "2"


def test_tenant_placement_page_memory_limit(tenant_cluster):
    """Page exhaustion must leave enough of the same budget to record why it stopped."""
    c = tenant_cluster
    _install_document_cluster(
        c, 2, documents=True, indexed_writes=True, rows_per_tenant=64
    )
    root, child = json.loads(c.config_path.read_text())["tenant_isolation"]["tables"]
    root.update(partitioned=True)
    child.update(
        replica_principal="basic:tenant-worker",
        partition={"tenant_id": "t0", "name": "tenant_copy", "mode": "catalog"},
    )
    placement = {
        "automatic_slots": 1,
        "sql_management": True,
        "managed_workers": True,
        "transfers": {"page_rows": 64},
        "overrides": [{"tenant_id": "t0", "limits": {"memory_bytes": 1 << 20}}],
    }
    endpoints = _activate_tenant_tables(c, [root, child], placement=placement)
    grant, sql, command = _tenant_worker(
        c, endpoints[0], ["tenant_docs", "tenant_copy"], replication=True
    )
    grant(replicate=True)
    # A finite SQL job must close its queue marker on a local program limit.
    job = {"id": "bounded"}
    result = command(
        "SUBMIT TENANT JOB",
        {**job, "statement": "UPDATE tenant_docs SET label=upper(label)"},
    )
    assert result["status"] == "pending"
    assert wait_until(
        lambda: command("TENANT JOB STATUS", job)["status"] == "failed", timeout_s=30
    ), command("TENANT JOB STATUS", job)
    assert command("CANCEL TENANT JOB", job)["status"] == "failed"

    base = endpoints[c.metadata_stable_leader_id(timeout_s=30) - 1]
    _placement_sql(base, "ALTER TENANT $1 SET PLACEMENT = 'dedicated' IF GENERATION 0")

    def state():
        return _placement_sql(base)[0]

    assert wait_until(lambda: state()["blocked_reason"] == "capacity", timeout_s=30), (
        state()
    )
    blocked = state()
    assert blocked["blocked_at"] != "none"
    assert blocked["owner"] == "shared"
    assert int(blocked["rows_moved"]) == 0
    # Retry the same ticket after giving the page room to finish.
    placement["overrides"][0]["limits"]["memory_bytes"] = 16 << 20
    _activate_tenant_tables(c, [root, child], placement=placement)
    base = endpoints[c.metadata_stable_leader_id(timeout_s=30) - 1]
    assert wait_until(lambda: state()["owner"] == "dedicated", timeout_s=65), state()
    assert int(state()["rows_moved"]) == 64
    assert sql("SELECT label FROM tenant_docs ORDER BY label")["rows"] == [
        [row_label("t0", i)] for i in range(64)
    ]
    c.assert_processes_alive()


@pytest.mark.parametrize(
    "tenant_cluster", ["raft", _quepaxa_case("quepaxa")], indirect=True
)
def test_tenant_managed_placement(tenant_cluster):
    """The approved runtime worker must start, move, return and retire without job SQL."""
    c = tenant_cluster
    endpoints = _install_document_cluster(c, 2, documents=True, indexed_writes=True)
    root, child = json.loads(c.config_path.read_text())["tenant_isolation"]["tables"]
    root.update(partitioned=True)
    child.update(
        replica_principal="basic:tenant-worker",
        partition={"tenant_id": "t0", "name": "tenant_copy", "mode": "catalog"},
    )
    _activate_tenant_tables(
        c,
        [root, child],
        placement={
            "automatic_slots": 1,
            "sql_management": True,
            "managed_workers": True,
            "transfers": {"page_rows": 1},
        },
    )
    grant, sql, command = _tenant_worker(
        c, endpoints[0], ["tenant_docs", "tenant_copy"], replication=True
    )
    grant()
    leader = 1 if c.backend == "quepaxa" else c.metadata_stable_leader_id(timeout_s=30)
    base = endpoints[leader - 1]

    def state():
        return _placement_sql(base)[0]

    def move(mode, gen):
        try:
            _placement_sql(
                base, f"ALTER TENANT $1 SET PLACEMENT = '{mode}' IF GENERATION {gen}"
            )
        except AssertionError as exc:
            raise AssertionError(
                [
                    s
                    for s in c.debug_logs().splitlines()
                    if "tenant placement command" in s
                ][-3:]
            ) from exc

    def finished(name):
        s = state()
        return s["phase"] == "ready" and s["owner"] == name

    move("dedicated", 0)
    assert wait_until(
        lambda: state()["blocked_reason"] == "authorization", timeout_s=30
    ), state()
    assert state()["owner"] == "shared"
    # Only the enrolled ticket can advance this pair. A manual call or an
    # older external job must respect the same authorization pause.
    for action in ("SYNC", "CUTOVER"):
        command(
            action + " TENANT REPLICA",
            {"source": "tenant_docs"},
            403,
            table="tenant_copy",
        )
    command(
        "SUBMIT TENANT JOB",
        {"id": "external", "task": "replicate", "source": "tenant_docs"},
        403,
        table="tenant_copy",
    )
    assert state()["owner"] == "shared"
    grant(replicate=True)
    assert wait_until(lambda: finished("dedicated"), timeout_s=65), (
        repr(state()),
        [
            s
            for s in c.debug_logs().splitlines()
            if "tenant maintenance" in s or "tenant replica phase" in s
        ][-4:],
    )
    key = _native_key("t0", "a")
    sql("UPDATE tenant_docs SET label='changed' WHERE _id=$1", [key])
    assert sql("SELECT label FROM tenant_copy")["rows"] == [["changed"]]
    move("shared", 1)
    assert wait_until(lambda: finished("shared"), timeout_s=65), state()
    move("retire", 2)
    assert wait_until(lambda: finished("shared"), timeout_s=65), state()
    assert sql("SELECT label FROM tenant_copy")["rows"] == []
    assert sql("SELECT label FROM tenant_docs")["rows"] == [["changed"]]
    c.assert_processes_alive()


def test_tenant_sql_primary_key(tenant_cluster):
    """A logical composite primary key needs no caller-supplied storage key."""
    c = tenant_cluster
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            c, admin, "tenant_grants", {"num_shards": 1}
        )
        leader = c.metadata_stable_leader_id(timeout_s=30)
        assert leader
        endpoint = c.metadata_admin_urls[leader - 1] + ANTFLY_PUBLIC_API_ROOT
        create = _create_documents(admin, endpoint)

        def relation():
            c.assert_processes_alive()
            try:
                response = admin.get(endpoint + "/tables/documents", timeout=10)
            except requests.ConnectionError:
                return None
            if response.ok:
                return int(response.json()["table_id"])

        table_id = wait_until(relation, timeout_s=30)
        assert table_id, create.text[:300]
        pin = _install_tenant_policy(
            c, admin, table_id, table="documents", declarative=True
        )
    pin["native_sql_writes"] = True
    base = _activate_tenant_tables(c, [pin])[0]
    grant, sql, _ = _tenant_worker(c, base, ["documents"])
    grant()
    statement = "INSERT INTO documents (tenant_id,id,content) VALUES ($1,'one','first')"
    sql(statement, ["t1"], expected=403)
    assert sql(statement, ["t0"])["rows_affected"] == 1
    sql(statement, ["t0"], expected=409)
    assert sql("SELECT id, content FROM documents")["rows"] == [["one", "first"]]
    _placement_sql(base, expected=403)


@tenant_replication_backends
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
        if scoped:
            automatic = f"INSERT INTO {table} (account,label,embedding) VALUES ($1,'generated','[1,0]') RETURNING _id"
            sql(automatic, ["t1"], 403)
            generated = sql(automatic, ["t0"])["rows"][0][0]
            assert generated.startswith(f"t/{_encode(b't0')}/")
            assert (
                sql(f"DELETE FROM {table} WHERE label='generated'")["rows_affected"]
                == 1
            )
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


def _ranked_response(session, url):
    return session.post(
        url + "/sql",
        headers=_headers("t1", "tenant_docs"),
        json={
            "statement": "SELECT label FROM tenant_docs ORDER BY cosine_similarity(embedding::jsonb, '[1,0]') DESC LIMIT 1"
        },
        timeout=10,
    )


@pytest.mark.parametrize(
    "tenant_cluster", [_quepaxa_case("quorum-ranked")], indirect=True
)
def test_tenant_ranked_activation(tenant_cluster):
    c = tenant_cluster
    endpoints = _install_document_cluster(c, 4, documents=True)

    def blocked():
        r = _ranked_response(requests, endpoints[0])
        assert r.status_code == 503 and "rows" not in r.json(), r.text[:180]
        assert r.json()["code"] == "53300" and r.json()["retryable"]
        assert "consistent SQL statement read" in r.json()["message"]

    blocked()
    _ranked_control(c, "activate", 0, expected=403, auth=False)
    _stop(c, True, 2)
    _ranked_control(c, "activate", 0, expected=503)
    assert _ranked_control(c, "status")["epoch"] == 0
    c.restart_crashed_node(metadata=True, index=2)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    enabled = _ranked_control(c, "activate", 0)
    assert enabled["active"] and enabled["epoch"] == 1
    for url in endpoints:
        assert wait_until(lambda url=url: _ranked_access(url), timeout_s=30)
    # Recover the proposer, then serve on the remaining majority.
    _stop(c, True, 0)
    c.restart_crashed_node(metadata=True, index=0)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    assert _ranked_control(c, "status") == enabled
    _stop(c, True, 2)
    assert wait_until(lambda: _ranked_access(endpoints[0]), timeout_s=25)
    disabled = _ranked_control(c, "deactivate", 1, node=1)
    assert not disabled["active"] and disabled["epoch"] == 2
    blocked()
    c.restart_crashed_node(metadata=True, index=2)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    for i in range(3):
        assert not _ranked_control(c, "drain", 2, node=i)["active"]
    _ranked_control(c, "activate", 1, expected=503)
    blocked()
    assert _ranked_control(c, "activate", 2)["epoch"] == 3
    assert wait_until(lambda: _ranked_access(endpoints[0]), timeout_s=25)
    _ranked_control(c, "drain", 2, expected=503)
    c.assert_processes_alive()


@pytest.mark.skipif(
    not os.getenv("ANTFLY_RANKED_SAMPLES"), reason="opt-in ranked SQL latency workload"
)
@pytest.mark.parametrize(
    "tenant_cluster",
    [_quepaxa_case("live-ranked"), _quepaxa_case("quorum-ranked")],
    indirect=True,
)
def test_tenant_ranked_latency(tenant_cluster):
    """Matched ranked statements including authorization and a remote cast."""
    from concurrent.futures import ThreadPoolExecutor
    from math import ceil

    c = tenant_cluster
    # The profile installation restarts every ingress with this endpoint set.
    c.peer_only_voter = 3
    url = _install_document_cluster(c, 4, documents=True)[0]
    if c.quorum_ranked_sql:
        assert _ranked_control(c, "activate", 0)["active"]
    assert wait_until(lambda: _ranked_access(url), timeout_s=30)
    samples = int(os.environ["ANTFLY_RANKED_SAMPLES"])
    workers = 4
    assert 100 <= samples <= 10000 and samples % workers == 0
    # Keep loopback port reuse out of the measured intervals on hosts
    # with a small ephemeral range. No sleeps inside a sample.
    for phase in ("healthy", "slow", "lost"):
        time.sleep(float(os.getenv("ANTFLY_RANKED_PAUSE", "0")))
        if phase == "slow":
            c.links.delay = (c.peer_only_voter, 0.025)
        elif phase == "lost":
            c.links.delay = None
            _stop(c, True, c.peer_only_voter - 1)
        success = phase != "lost" or c.quorum_ranked_sql

        def batch(n, success=success):
            times = []
            with requests.Session() as client:
                for _ in range(n):
                    start = time.perf_counter()
                    r = _ranked_response(client, url)
                    times.append((time.perf_counter() - start) * 1000)
                    if success:
                        assert r.status_code == 200 and r.json()["rows"] == [["t1"]], (
                            r.text[:180]
                        )
                    else:
                        assert r.status_code == 503 and "rows" not in r.json(), r.text[
                            :180
                        ]
            return times

        batch(5)
        delayed_before = c.links.delayed
        with ThreadPoolExecutor(max_workers=workers) as executor:
            start = time.perf_counter()
            times = sorted(
                t
                for run in executor.map(batch, [samples // workers] * workers)
                for t in run
            )
            seconds = time.perf_counter() - start
        delayed = c.links.delayed - delayed_before
        if phase == "slow":
            assert delayed > 0
            if not c.quorum_ranked_sql:
                assert delayed >= samples
        print(
            "ranked-sql",
            json.dumps(
                {
                    "quorum": c.quorum_ranked_sql,
                    "delayed_chunks": delayed,
                    "phase": phase,
                    "samples": samples,
                    "workers": workers,
                    "success": success,
                    "successful_qps": round(samples / seconds, 2) if success else 0,
                    "p95_ms": round(times[ceil(samples * 0.95) - 1], 2),
                    "p99_ms": round(times[ceil(samples * 0.99) - 1], 2),
                }
            ),
            flush=True,
        )
    c.restart_crashed_node(metadata=True, index=c.peer_only_voter - 1)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)


def _ranked_access(endpoint, slot=0):
    return (
        probe_outage_endpoint(
            endpoint,
            slot,
            lambda tenant: _headers(tenant, "tenant_docs"),
            tenant_id="t1",
            owner="account",
        )
        == "ok"
    )


@pytest.mark.parametrize(
    "tenant_cluster", ["raft", _quepaxa_case("quepaxa")], indirect=True
)
def test_tenant_ranked_read(tenant_cluster):
    # The best match sorts last by label. Ask for an extra slot so a
    # misplaced top-k boundary or a duplicate cannot pass on a tie.
    endpoints = _install_document_cluster(
        tenant_cluster, 4, documents=True, rows_per_tenant=3, ranked_vectors=True
    )
    for url in endpoints:
        for tenant in ("t1", "t2", "ungranted"):
            response = requests.post(
                url + "/sql",
                headers=_headers(tenant, "tenant_docs"),
                json={
                    "statement": "SELECT account,label FROM tenant_docs ORDER BY cosine_similarity(embedding::jsonb, '[1,0]') DESC, label LIMIT 4"
                },
                timeout=10,
            )
            if tenant == "ungranted":
                assert response.status_code == 403
                assert "rows" not in response.json()
            else:
                assert response.status_code == 200, response.text[:200]
                assert response.json()["rows"] == [
                    [tenant, row_label(tenant, n)] for n in (2, 1, 0)
                ]


@pytest.mark.parametrize(
    "tenant_cluster", [_quepaxa_case("rolling-quepaxa")], indirect=True
)
def test_tenant_ranked_catalog_readiness(tenant_cluster):
    """An upgraded ingress must see fresh proof even on a successful old reply."""
    c = tenant_cluster
    endpoints = _install_document_cluster(c, 4, documents=True)
    previous = c.metadata_command_prefix
    candidate = resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
    )

    def restart(metadata, i):
        _stop(c, metadata, i)
        c.restart_crashed_node(metadata=metadata, index=i)
        assert wait_until(c.all_data_nodes_registered, timeout_s=45)

    def check(url, ready):
        status = requests.get(
            url + "/status", auth=("admin", AUTH_BOOTSTRAP_PASSWORD), timeout=10
        )
        assert status.status_code == 200, status.text[:200]
        assert status.headers.get("X-Antfly-Tenant-Ranked-SQL") == (
            "1" if ready else "pending"
        )
        if ready:
            assert _ranked_access(url)
            return
        # The gate is scoped to the missing catalog functionality.
        for tenant, expected in (("t1", 200), ("ungranted", 403)):
            result = requests.post(
                url + "/sql",
                headers=_headers(tenant, "tenant_docs"),
                json={"statement": "SELECT label FROM tenant_docs"},
                timeout=10,
            )
            assert result.status_code == expected, result.text[:250]
            if expected == 200:
                assert result.json()["rows"] == [["t1"]]
            else:
                assert "rows" not in result.json()
        result = requests.post(
            url + "/sql",
            headers=_headers("t1", "tenant_docs"),
            json={
                "statement": "SELECT label FROM tenant_docs ORDER BY cosine_similarity(embedding::jsonb, '[1,0]') DESC LIMIT 1"
            },
            timeout=10,
        )
        assert result.status_code == 503, result.text[:250]
        assert result.json()["code"] == "53300" and result.json()["retryable"]
        assert "consistent SQL statement read" in result.json()["message"]
        assert "rows" not in result.json()

    # A predecessor with full live verification is already compatible
    # with v1. Upgrade such a deployment to v2 instead, exercising a
    # successful v1 acknowledgement that cannot satisfy the stricter floor.
    before = requests.get(
        endpoints[0] + "/status", auth=("admin", AUTH_BOOTSTRAP_PASSWORD), timeout=10
    )
    assert before.status_code == 200
    live = before.headers.get("X-Antfly-Tenant-Ranked-SQL")
    assert live in (None, "1")
    c.quorum_ranked_sql = live == "1"
    # Follow the managed rollout order. The other rolling test covers
    # catalog first with older data processes.
    c.data_command_prefix = (candidate, "data")
    for i, url in enumerate(endpoints):
        restart(False, i)
        check(url, False)
    c.metadata_command_prefix = (candidate, "metadata")
    for i in range(3):
        restart(True, i)
        if c.quorum_ranked_sql:
            if i < 2:
                _ranked_control(c, "activate", 0, expected=503)
            else:
                check(endpoints[0], False)
                assert _ranked_control(c, "activate", 0)["epoch"] == 1
        for url in endpoints:
            check(url, i == 2)

    # Live mode pauses on loss. Activated mode commits a withdrawal
    # before starting any legacy process.
    _stop(c, True, 2)
    if c.quorum_ranked_sql:
        check(endpoints[0], True)
        c.restart_crashed_node(metadata=True, index=2)
        assert wait_until(c.all_data_nodes_registered, timeout_s=45)
        assert _ranked_control(c, "deactivate", 1)["epoch"] == 2
        for i in range(3):
            _ranked_control(c, "drain", 2, node=i)
        _stop(c, True, 2)
        c.quorum_ranked_sql = False
    check(endpoints[0], False)
    c.metadata_command_prefix = previous
    c.restart_crashed_node(metadata=True, index=2)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    for url in endpoints:
        check(url, False)
    c.metadata_command_prefix = (candidate, "metadata")
    c.quorum_ranked_sql = live == "1"
    restart(True, 2)
    if c.quorum_ranked_sql:
        assert _ranked_control(c, "activate", 2)["epoch"] == 3
    for url in endpoints:
        check(url, True)
    c.assert_processes_alive()


@pytest.mark.parametrize(
    "tenant_cluster",
    [
        "rolling",
        pytest.param({"backend": "raft", "rolling": True}, id="raft"),
        _quepaxa_backend(rolling=True),
    ],
    indirect=True,
)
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
    # The first QuePaxa revision with cast projections must upgrade the
    # catalog before older data nodes can bind text::jsonb. Exercise the
    # new read through all old, mixed and new data ingresses.
    order = (True, False) if c.backend == "quepaxa" else (False, True)
    for metadata in order:
        if metadata:
            c.metadata_command_prefix = (binary, "metadata")
        else:
            c.data_command_prefix = (binary, "data")
        for i in range(3):
            _stop(c, metadata, i)
            c.restart_crashed_node(metadata=metadata, index=i)
            c.wait_for_metadata_work_owner(timeout_s=45)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
            for j, endpoint in enumerate(endpoints):

                def serving(
                    url=endpoint,
                    slot=j,
                    old_catalog=c.backend == "quepaxa" and metadata and i < 2,
                ):
                    if old_catalog:
                        for tenant in ("t1", "ungranted"):
                            response = requests.post(
                                url + "/sql",
                                headers=_headers(tenant, "tenant_docs"),
                                json={
                                    "statement": "SELECT account, label FROM tenant_docs"
                                },
                                timeout=10,
                            )
                            if response.status_code in (
                                429,
                                503,
                            ) or retryable_snapshot_conflict(response):
                                assert b'"rows"' not in response.content
                                return False
                            if tenant == "ungranted":
                                assert (
                                    response.status_code == 403
                                    and "rows" not in response.json()
                                )
                            else:
                                assert response.status_code == 200, response.text[:250]
                                assert response.json()["rows"] == [["t1", "t1"]]
                        return True
                    return _ranked_access(url, slot)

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
    "tenant_cluster",
    [
        case
        for role in ("metadata", "data")
        for case in (
            pytest.param(
                {"backend": "raft", "partition": role, "data_gateway": False},
                id=f"{role}-partition",
            ),
            pytest.param({"backend": "raft", "partition": role}, id=f"{role}-raft"),
            _quepaxa_backend(partition=role, test_id=f"{role}-quepaxa"),
        )
    ],
    indirect=True,
)
def test_tenant_peer_partition(tenant_cluster):
    """Keep all six processes and public listeners live throughout."""
    c = tenant_cluster
    links = c.links
    endpoints = _install_document_cluster(c, 2, documents=True)
    owner = c.wait_for_metadata_work_owner() + 1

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
        if c.backend == "quepaxa":
            worker = c.quepaxa_metadata_work_owner_once()
            current = None if worker is None else worker + 1
        else:
            current = c.metadata_leader_id_once(request_timeout_s=1)
        return current if current != owner else None

    for node in (1, 2, 3):
        assert wait_until(lambda n=node: probe(n, "t0", 200), timeout_s=30)
    assert probe(owner, "t1", 200)
    try:
        if c.metadata_fault:
            # Separate the owner from both voters in both directions.
            links.partition(owner)
            successor = wait_until(majority, timeout_s=45)
            assert successor and successor != owner
            assert probe(successor, "t1", 200)
            revoke()
            for node in (1, 2, 3):
                # Only the isolated metadata listener may be unavailable.
                # A data gateway at the same ordinal is a different process.
                if c.tenant_data_gateway:
                    assert wait_until(lambda n=node: probe(n, "t0", 403), timeout_s=30)
                else:
                    assert probe(node, "t0", 403, isolated=node == owner)
            assert probe(successor, "t1", 200)
            # Only links incident on the isolated voter drop traffic.
            assert links.rejected
        else:
            # Stop all incoming data consensus messages. Even the permitted
            # tenant needs a quorum to revalidate its private grant.
            revoke()
            assert probe(owner, "t0", 403)
            links.partition(1, 2, 3)
            assert probe(owner, "t1", None, isolated=True)
            assert wait_until(lambda: len(links.rejected) >= 2, timeout_s=20)
        c.assert_processes_alive()
    finally:
        links.partition()
    c.wait_for_metadata_work_owner()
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
    r" outcome=(?:ok|unavailable|uncertain|inconsistent|invalid_backup|timeout|canceled|truncated|sql|http_[1-5][0-9]{2}|network|invalid_response|other)))"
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
        # Pinpoint the failed SDK assertion without including server output,
        # credentials, document data or Go runtime diagnostics in reports.
        failure = subprocess.CalledProcessError(result.returncode, result.args)
        location = re.search(
            r"(?m)^[ \t]*tenant_backup_test\.go:([1-9][0-9]{0,5}): ", result.stdout
        )
        if location:
            failure.add_note(
                f"SDK assertion in tenant_backup_test.go line {location[1]}"
            )
            # Only emit known SQLSTATEs or stable SDK classifications. The
            # actual diagnostic and any statement parameters stay private.
            for code in (
                "0A000",
                "22023",
                "23505",
                "25001",
                "25P02",
                "28000",
                "40001",
                "42501",
                "42601",
                "42P01",
                "54000",
                "55000",
                "57014",
                "57P03",
                "58000",
                "XX000",
            ):
                if f"SQL execution failed ({code}):" in result.stdout:
                    failure.add_note(f"SDK SQLSTATE {code}")
                    break
            for reason in (
                "RowPolicyAuthenticationRequired",
                "QuorumUnavailable",
                "InvalidTimelineVote",
                "MembershipChangeFenced",
                "Unauthorized",
                "RowPolicyDenied",
                "UnsupportedTimelineEffect",
                "InvalidBatchRequest",
                "TransactionAborted",
                "Forbidden",
                "inconsistent tenant delivery result",
                "context deadline exceeded",
                "connection refused",
            ):
                if reason in result.stdout:
                    failure.add_note(f"SDK failure class {reason}")
                    break
        raise failure
    if not any(
        line.startswith(f"--- PASS: {name} (") for line in result.stdout.splitlines()
    ):
        pytest.fail(f"tenant SDK probe did not complete {name}")
    if name == "TestTenantRotatingStream" and args[0] in (
        "tenant-stream-restore",
        "tenant-stream-restore-merged",
        "tenant-stream-chain",
    ):
        admissions = re.findall(
            r"(?m)^[ \t]*tenant_backup_test\.go:[0-9]+: tenant_admission="
            r'(\{"members":\{"base":"[0-9a-f]{64}"(?:,"segment":"[0-9a-f]{64}")?\},'
            r'"end_after":[0-9]{1,20}\})$',
            result.stdout,
        )
        if len(admissions) != 1:
            pytest.fail("missing or repeated tenant restore admission")
        return json.loads(admissions[0])
    return metrics


@pytest.mark.parametrize("incremental", [False, True])
def test_tenant_sdk_admission_requires_single_pinned_result(
    monkeypatch, capsys, incremental
):
    monkeypatch.setenv("ANTFLY_TENANT_SDK_PROBE", "probe")
    name = "TestTenantRotatingStream"
    operation = "tenant-stream-chain" if incremental else "tenant-stream-restore"
    members = {"base": "ab" * 32}
    if incremental:
        members["segment"] = "cd" * 32
    expected = dict(members=members, end_after=2)
    line = "    tenant_backup_test.go:101: tenant_admission=" + json.dumps(
        expected, separators=(",", ":")
    )

    def run(lines):
        def probe(command, **options):
            return subprocess.CompletedProcess(
                command, 0, stdout=f"{lines}\nprivate\n--- PASS: {name} (0.01s)"
            )

        monkeypatch.setattr(subprocess, "run", probe)
        return _run_tenant_probe(name, operation, input="private", timeout=1)

    assert run(line) == expected
    for lines in ("", line + "\n" + line, line + " private", line.replace("ab", "XX")):
        with pytest.raises(pytest.fail.Exception, match="tenant restore admission"):
            run(lines)
    assert capsys.readouterr().out == ""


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

    def failed(command, **options):
        return subprocess.CompletedProcess(
            command,
            1,
            stdout="    tenant_backup_test.go:564: SQL execution failed (42501): private data, RowPolicyDenied",
        )

    monkeypatch.setattr(subprocess, "run", failed)
    with pytest.raises(subprocess.CalledProcessError) as failed_probe:
        _run_tenant_probe(name, input="secret", timeout=1)
    assert failed_probe.value.__notes__ == [
        "SDK assertion in tenant_backup_test.go line 564",
        "SDK SQLSTATE 42501",
        "SDK failure class RowPolicyDenied",
    ]
    assert failed_probe.value.output is None
    assert capsys.readouterr().out == ""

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
        "write attempt=3 rows=4160 outcome=uncertain",
        "write attempt=4 rows=4160 outcome=http_409",
        "write attempt=5 rows=4160 outcome=network",
        "write attempt=6 rows=4160 outcome=invalid_response",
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
        prefix + "write attempt=2 rows=4160 outcome=http_409 private",
        prefix + "write attempt=2 rows=4160 outcome=http_123456",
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


def _tenant_shard_assignment(c, catalog, table):
    snapshot = c.metadata_snapshot(catalog, request_timeout_s=10)
    group = next(
        int(r["group_id"])
        for r in snapshot["ranges"]
        if int(r["table_id"]) == c.table_ids[table]
    )
    owner = c.wait_for_group_work_owner(requests, table, group, snapshot=snapshot)
    return group, owner


def _grant_successor(c, catalog, group, previous):
    return c.wait_for_group_work_owner(
        requests,
        "tenant_grants",
        group,
        catalog=catalog,
        excluded=previous,
        timeout_s=60,
    )


@tenant_replication_backends
def test_tenant_transaction(tenant_cluster):
    _check_tenant_transaction(tenant_cluster)


def _check_tenant_transaction(c):
    endpoints = _install_document_cluster(
        c, 3, documents=True, delivery=True, recovery=True
    )
    base = endpoints[0]
    catalog = c.wait_for_metadata_work_owner(timeout_s=45)
    group, owner = _tenant_shard_assignment(c, catalog, "tenant_grants")
    if c.tenant_data_gateway:
        # Local accounts belong to the ingress. Keep that process alive
        # while the grant shard loses the voter holding its work assignment.
        base = endpoints[(owner + 1) % len(endpoints)]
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
        # Consecutive statements may share a compiled template. Arity and
        # tenant ownership still apply to each new parameter set.
        ({**one, "parameters": ["missing-key"]}, 400),
        ({**one, "parameters": ["foreign", _native_key("t1", "a")]}, 403),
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
    assert c.wait_for_group_work_owner(requests, "tenant_grants", group) == owner
    _stop(c, False, owner)
    _grant_successor(c, catalog, group, owner)
    assert command(commit, payload)["status"] == "recorded"
    for name in tables:
        assert command(log, {}, table=name)["head"] == 1
    # Replay and both log heads were checked with the old owner offline.
    # Restore the full cluster before changing grants through the batch API.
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


@tenant_replication_backends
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

    def commit(items, expected=200, *, recover=False):
        return command(
            "COMMIT TENANT TRANSACTION",
            {"id": "wide", "statements": items},
            expected,
            recover=recover,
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
    result = commit(items, recover=True)
    assert result["rows_affected"] == 4096
    assert result["status"] in ("committed", "committed_pending", "recorded"), result

    # A durable decision or recovered receipt can precede follower delivery.
    # Prove visibility without issuing another mutation that could repair it.
    def visible():
        for name, anchor in zip(tables, anchors, strict=True):
            expected_head = 32 if name == tables[0] else 1
            head = command(log, {}, table=name)["head"]
            assert head in (0, expected_head), (name, head)
            if not head:
                return False
            rows = sql(f"SELECT label FROM {name} WHERE _id=$1", anchor["parameters"])[
                "rows"
            ]
            if not rows:
                return False
            assert rows == [["batch"]], (name, rows)
        return True

    if result["status"] == "committed":
        assert visible()
    else:
        assert wait_until(visible, timeout_s=45), c.debug_logs()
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


@tenant_replication_backends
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

    # Include the withdrawn identity in the recovery request. Only the
    # independent current list can supply permissions in the new epoch.
    request = {
        **manifest,
        "grants": [
            {"tenant": tenant, "principal": principal} for tenant in ("t0", *tenants)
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

    def reconcile():
        if issuer:
            return recovery.apply_signed(admin, signed, signature, public, target, url)
        return recovery.reissue(admin, manifest, base, table_id, epoch)

    assert reconcile() == len(tenants)
    assert reconcile() == len(tenants)
    return reconcile


def _assert_restored_grant(admin, url):
    # The listener can be ready before the restored shard admits reads.
    # Only retry a transient read. A missing or disabled grant is a failure.
    def read():
        response = admin.get(url, timeout=10)
        response.raise_for_status()
        assert response.status_code == 200, response.text[:200]
        assert response.json()["enabled"] is True
        return True

    assert wait_until(read, timeout_s=30, interval_s=0.25), (
        "restored grant not readable"
    )


def test_restored_grant_waits_for_readiness(monkeypatch):
    from unittest.mock import Mock

    def reply(status, **body):
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        return response

    monkeypatch.setattr(time, "sleep", lambda _: None)
    admin = Mock()
    url = "http://test/grant"
    ready = reply(200, enabled=True)
    admin.get.side_effect = [
        reply(503, code="storage_read_temporarily_unavailable", retryable=True),
        ready,
    ]
    _assert_restored_grant(admin, url)
    assert admin.get.call_count == 2
    for failure, error in (
        (reply(404), requests.HTTPError),
        (reply(403), requests.HTTPError),
        (reply(503, retryable=False), requests.HTTPError),
        (reply(200, enabled=False), AssertionError),
    ):
        admin.reset_mock()
        admin.get.side_effect = [failure, ready]
        with pytest.raises(error):
            _assert_restored_grant(admin, url)
        assert admin.get.call_count == 1


def _tenant_replica_envelopes(
    cluster,
    groups,
    markers,
    work,
    *,
    expected_groups,
    primary_id="PRIMARY",
    verified_envelopes=None,
):
    """Authenticate stopped stores before backup, then audit the restored image."""
    from test_backup_restore import (
        QuePaxaShard,
        _assert_quepaxa_table_protection,
        _quepaxa_application,
        _raft_directory_inventory,
        _raft_wal_directories,
        _verify_directory_key,
        file_sha256,
        quepaxa_inventory,
        raft_inventory,
    )
    from recovery_files import assert_voter_no_cleartext

    def register(name, members):
        rows = {}
        for path, owner, receipt in members:
            key = path / "directory.key"
            rows[str(key)] = dict(owner=owner, use="live", sha256=receipt["sha256"])
            if verified_envelopes is not None:
                pin = (receipt["store_id"], receipt["sha256"])
                assert verified_envelopes.setdefault(key, pin) == pin
        path = work / f"approved-{name}.json"
        with path.open("x") as output:
            json.dump(dict(version=1, envelopes=rows), output)
        return path, file_sha256(path).hex()

    assert len(groups) == expected_groups
    roots = {
        node: cluster._data_volume(node) / f"data-{node}-replicas"
        for node in cluster.data_node_ids
    }
    ids = {
        node: (root / "root_identity.checkpoint").read_bytes()
        for node, root in roots.items()
    }
    audits = []
    if cluster.backend == "quepaxa":
        inventory = []
        stores = _assert_quepaxa_table_protection(
            cluster, groups, markers, inventory=inventory
        )
        pin = register(
            "quepaxa", ((path, owner, receipt) for path, owner, _, receipt in inventory)
        )
        voters = [
            (str(node), root, ids[node][12:28].hex(), "WAL", "DATA", "PRIMARY")
            for node, root in roots.items()
        ]
        first = next(iter(roots))
        shards = [
            QuePaxaShard(
                group,
                _quepaxa_application(
                    roots[first] / QuePaxaShard.wal_path(group, first, 1), group
                ),
            )
            for group in groups
        ]
        audits.append(
            (
                quepaxa_inventory.collect,
                dict(
                    incarnation=cluster.catalog_incarnation,
                    members=list(roots),
                    shards=shards,
                    voters=voters,
                    replica_envelopes_pin=pin,
                ),
            )
        )
    else:
        stores = {}
        scope = cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"]
        # The Raft collector audits one group at a time. Shared root and
        # session envelopes must match in both registrations.
        for group in groups:
            members = []
            voters = []
            for node, root in roots.items():
                identity = ids[node]
                ((wal, owner),) = _raft_wal_directories(root, node, [group], identity)
                voters.append((wal.parent.parent, owner, scope))
                for role, directories in _raft_directory_inventory(
                    root, node, [group], identity
                ):
                    ring = Path(cluster.process_env[f"ANTFLY_RAFT_{role}_KEYRING"])
                    for path, owner in directories:
                        receipt = _verify_directory_key(
                            cluster.cli_binary,
                            path,
                            owner,
                            ring,
                            primary_id if role == "PRIMARY" else role,
                        )
                        members.append((path, owner, receipt))
                        assert (
                            stores.setdefault(owner, receipt["store_id"])
                            == receipt["store_id"]
                        )
            audits.append(
                (
                    raft_inventory.collect,
                    dict(
                        voters=voters,
                        members=list(roots),
                        tables=[(root, "PRIMARY") for root, _, _ in voters],
                        voter_profiles=[
                            (root, "WAL", "DATA_SNAPSHOT") for root, _, _ in voters
                        ],
                        apply_profiles=[(root, "DATA") for root, _, _ in voters],
                        replica_envelopes_pin=register(f"raft-{group}", members),
                    ),
                )
            )
    for node in roots:
        assert_voter_no_cleartext(cluster._data_volume(node), node, markers)
    assert len(stores) == len(set(stores.values())) == 3 * (2 + 4 * len(groups))

    def check_restore():
        # Only the database directories are rolled back. Registrations,
        # wrapping keys and the authority database stay outside the image.
        for collect, options in audits:
            collect(**options)
        for node in roots:
            assert_voter_no_cleartext(cluster._data_volume(node), node, markers)
        return frozenset(stores.values())

    return check_restore


@pytest.mark.parametrize(
    "tenant_cluster",
    ["raft-protected", _quepaxa_case("quepaxa-protected")],
    indirect=True,
)
def test_protected_tenant_operator_cluster_restore(
    tenant_cluster, tmp_path, monkeypatch
):
    _operator_cluster_restore(
        tenant_cluster, tmp_path, monkeypatch, live=True, protected=True
    )


@tenant_replication_backends
@pytest.mark.parametrize("live", [False, True], ids=["offline", "live"])
def test_tenant_operator_cluster_restore(tenant_cluster, tmp_path, monkeypatch, live):
    _operator_cluster_restore(
        tenant_cluster, tmp_path, monkeypatch, live=live, protected=False
    )


def _operator_cluster_restore(c, tmp_path, monkeypatch, *, live, protected):
    """Restore the entire stopped deployment to the same node and path identities."""
    prefix = secrets.token_hex(16) if protected else ""

    def label(tenant, number):
        return prefix + row_label(tenant, number)

    endpoints = _install_document_cluster(
        c,
        2,
        documents=protected,
        rows_per_tenant=3 if protected else 1,
        ranked_vectors=protected,
        label_fn=label,
    )
    column = "account" if protected else "tenant_id"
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

    cursors = {}

    def verify_document(base, tenant, allowed):
        key = _native_key(tenant, "a")
        headers = _headers(tenant, "tenant_docs")
        table = base + "/tables/tenant_docs"

        def check(method, url, **kwargs):
            def read():
                response = requests.request(
                    method,
                    url,
                    headers=headers,
                    timeout=15,
                    allow_redirects=False,
                    **kwargs,
                )
                if response.status_code == 503 or retryable_snapshot_conflict(response):
                    assert key not in response.text and prefix not in response.text
                    return None
                assert response.status_code == (200 if allowed else 403), (
                    tenant,
                    url,
                    response.status_code,
                    response.text[:180],
                )
                if not allowed:
                    assert key not in response.text and prefix not in response.text
                    assert not {"rows", "responses", "label", "_source"}.intersection(
                        response.json()
                    )
                return response.json()

            result = wait_until(
                read, timeout_s=30, ready_when=lambda value: value is not None
            )
            assert result is not None, (tenant, url)
            return result

        row = check("GET", table + "/documents/" + key.replace("/", "%2F"))
        page = check(
            "POST",
            table + "/query",
            json={"fields": ["label"], "vector": [1, 0], "limit": 2},
        )
        ranked = check(
            "POST",
            base + "/sql",
            json={
                "statement": "SELECT account,label FROM tenant_docs ORDER BY cosine_similarity(embedding::jsonb, '[1,0]') DESC, label LIMIT 4"
            },
        )
        count = check(
            "POST",
            base + "/sql",
            json={"statement": "SELECT COUNT(*) FROM tenant_docs"},
        )
        check(
            "POST",
            base + "/sql",
            json={
                "statement": "POLL TENANT CHANGES $1 ON $2",
                "parameters": [{"after": 0}, "tenant_docs"],
            },
        )
        if allowed:
            assert row["account"] == tenant and row["label"] == label(tenant, 0)
            assert count["rows"] == [["3"]]
            assert ranked["rows"] == [[tenant, label(tenant, n)] for n in (2, 1, 0)]
            hits = page["responses"][0]["hits"]
            assert hits["total"]["value"] == 3
            assert [hit["_source"] for hit in hits["hits"]] == [
                {"label": label(tenant, n)} for n in (2, 1)
            ]
            if tenant not in cursors:
                plain = check(
                    "POST", table + "/query", json={"fields": ["label"], "limit": 1}
                )
                cursors[tenant] = plain["responses"][0]["hits"]["hits"][0]["_sort"]
                assert cursors[tenant] == [key]
        # This cursor has two more rows. An empty result cannot mask denial.
        continuation = check(
            "POST",
            table + "/query",
            json={"fields": ["label"], "search_after": cursors[tenant]},
        )
        if allowed:
            assert [
                hit["_source"] for hit in continuation["responses"][0]["hits"]["hits"]
            ] == [{"label": label(tenant, n)} for n in (1, 2)]

    def verify(endpoints, *, withdrawn, deny_all=False):
        def read(base, tenant):
            response = requests.post(
                base + "/sql",
                headers=_headers(tenant, "tenant_docs"),
                json={"statement": f"SELECT {column}, label FROM tenant_docs"},
                timeout=15,
            )
            if response.status_code == 503 or retryable_snapshot_conflict(response):
                assert "rows" not in response.json()
                return False
            if deny_all or tenant == "ungranted" or (tenant == "t0" and withdrawn):
                assert response.status_code == 403 and "rows" not in response.json()
            else:
                assert response.status_code == 200, response.text[:200]
                assert sorted(response.json()["rows"]) == [
                    [tenant, label(tenant, n)] for n in range(3 if protected else 1)
                ]
            return True

        for base in endpoints:
            for tenant in ("t0", "t1", "ungranted"):
                assert wait_until(lambda b=base, t=tenant: read(b, t), timeout_s=30)
                if protected and tenant != "ungranted":
                    verify_document(
                        base, tenant, not deny_all and (tenant == "t1" or not withdrawn)
                    )

    def quiesce():
        c.assert_processes_alive()
        for role, processes, paths in (
            ("data", c.data_procs, c.data_log_paths),
            ("metadata", c.metadata_procs, c.metadata_log_paths),
        ):
            # Let the server's 30s watchdog report a stalled shutdown stage
            # before the harness kills the process. Either failure invalidates
            # the image, even if all other voters stopped cleanly.
            stop_processes(processes, grace_s=35)
            for proc, log in zip(processes, paths, strict=True):
                assert proc.returncode in (0, -15), (
                    role,
                    proc.pid,
                    proc.returncode,
                    _read_log_tail(log),
                )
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
    if protected:
        from test_backup_restore import _placed_raft_groups

        groups = _placed_raft_groups(c)
    quiesce()
    if protected:
        from recovery_files import embedded_markers

        markers = [
            *embedded_markers(revoked.encode()),
            *embedded_markers(prefix.encode()),
        ]
        check_restore = _tenant_replica_envelopes(
            c, groups, markers, tmp_path, expected_groups=2
        )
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
        if protected:
            check_restore()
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
        _assert_restored_grant(
            admin,
            c.data_api_urls[0]
            + "/tables/tenant_grants/documents/"
            + revoked.replace("/", "%2F"),
        )
        for base in endpoints:
            denied = requests.post(
                base + "/sql",
                headers=previous,
                json={"statement": f"SELECT {column}, label FROM tenant_docs"},
                timeout=15,
            )
            assert denied.status_code in (401, 403) and "rows" not in denied.json()
        verify(endpoints, withdrawn=True, deny_all=True)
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
        verify(endpoints, withdrawn=True, deny_all=True)
        c.assert_processes_alive()


@tenant_replication_backends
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
    base = endpoints[0 if c.tenant_data_gateway else c.wait_for_metadata_work_owner()]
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


@pytest.mark.parametrize(
    "recovery_cluster",
    [pytest.param(None, id="raft"), _quepaxa_backend()],
    indirect=True,
)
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
    from tenant_grant_recovery import grant_key

    repository = tmp_path / "repository"
    repository.mkdir()
    location = {
        "backup_id": "tenant-disaster-recovery",
        "connection": BACKUP_CONNECTION,
        "location": _file_location(repository),
    }
    principal = "trusted:tenant-e2e:reader"
    revoked = grant_key("t0", principal)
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
        ingress = (
            0 if source.tenant_data_gateway else source.wait_for_metadata_work_owner()
        )
        routes = [endpoints[ingress] + "/" + route for route in ("backup", "restore")]
        if source.tenant_data_gateway:
            routes.append(source.restore_url(timeout_s=30) + "/restore")
        for route in routes:
            denied = requests.post(
                route,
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
        base = destination.restore_url(timeout_s=30)

        key = "tenant-recovery-1"
        payload = {**location, "restore_mode": "fail_if_exists"}
        unknown_job_id = None

        def admit():
            nonlocal base, unknown_job_id
            response = admin.post(
                base + "/restore",
                json=payload,
                headers={"Idempotency-Key": key},
                timeout=30,
            )
            if response.status_code == 503 and _is_metadata_not_leader_response(
                response
            ):
                base = destination.restore_url(timeout_s=30)
                return None
            admitted_id = _restore_admission_job_id(response, key, unknown_job_id)
            if response.status_code == 503:
                unknown_job_id = admitted_id
                time.sleep(1)
                return None
            return admitted_id

        job_id = wait_until(admit, timeout_s=30)
        assert job_id is not None, "no metadata worker admitted the restore"
        last_progress = {}
        unavailable = 0

        waiting = None

        def terminal():
            nonlocal waiting
            nonlocal base, unavailable, last_progress
            response = admin.get(base + "/restore/jobs/" + job_id, timeout=10)
            if response.status_code == 503:
                unavailable += 1
                if _is_metadata_not_leader_response(response):
                    base = destination.restore_url(timeout_s=30)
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
            last_progress = {
                key: job.get(key)
                for key in ("phase", "attempt_id", "status", "completed_tables")
                if key in job
            }
            if job["phase"] in ("succeeded", "failed", "cancelled"):
                return job

        job = wait_until(terminal, timeout_s=120)
        if not job or job["phase"] != "succeeded":
            details = [
                line[:220]
                for path in destination.metadata_log_paths + destination.data_log_paths
                for line in path.read_text(errors="replace").splitlines()
                if (
                    "restore" in line.lower()
                    and ("class=" in line or "err=" in line or "phase=" in line)
                )
                or "QuePaxa metadata work " in line
            ]
            pytest.fail(
                f"restore {job_id} progress={last_progress} unavailable_polls={unavailable}"
                f" logs={details[-8:]}"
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
            # Catalog publication can precede a restored shard's first read
            # quorum. Wait only for an explicit, idle precommit refusal.
            # A leaked row or any other error fails on its first response.
            def denied():
                result = admin.post(
                    destination.backup_url(timeout_s=30) + "/sql",
                    json={"statement": "SELECT tenant_id, label FROM tenant_docs"},
                    timeout=15,
                )
                diagnostic = result.json()
                assert "rows" not in diagnostic, result.status_code
                if result.status_code == 503 and retryable_precommit_read(diagnostic):
                    return False
                assert result.status_code in (403, 409), (
                    result.status_code,
                    result.text[:200],
                )
                return True

            assert wait_until(denied, timeout_s=15, interval_s=0.25), (
                "restored policy quarantine did not become observable",
                destination.debug_logs(),
            )

        assert_quarantined()
        for index in range(3):
            _stop(destination, False, index)
            destination.restart_crashed_node(metadata=False, index=index)
            assert wait_until(destination.all_data_nodes_registered, timeout_s=45)
        assert_quarantined()
        # An empty policy set is valid for an ordinary table. This table
        # requires the actual source program, even after a full owner restart.
        mismatch = admin.post(
            destination.backup_url(timeout_s=30) + "/sql",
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
        # Choose the destination epoch outside the archived state and install
        # it on every ingress before collecting versions for the issuer.
        epoch = secrets.randbits(62) + 1
        endpoints = _activate_tenant_tables(destination, [pin], grant_epoch=epoch)
        _assert_archived_grants_denied(endpoints, ("t0", "t1", "t139"))

        # A newer document version alone must not authorize an old epoch.
        # Reissue this same identity below with the same audience and revision.
        _seed_cluster_docs_when_writable(
            destination,
            admin,
            "tenant_grants",
            {
                grant_key("t1", principal): {
                    "enabled": True,
                    "revision": 1,
                    "audience_id": "red",
                    "grant_epoch": 0,
                }
            },
        )
        _assert_archived_grants_denied(endpoints, ("t1",))
        _reissue_current_grants(destination, admin, ("t1", "t139"), epoch)
        verify(endpoints, withdrawn=True)
        destination.assert_processes_alive()


@pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_SDK_PROBE"), reason="requires the Go tenant SDK probe"
)
@_tenant_ingress_backends("recovery_cluster")
def test_tenant_streamed_snapshot(recovery_cluster, tmp_path):
    _check_tenant_streamed_snapshot(recovery_cluster, tmp_path)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_SDK_PROBE"), reason="requires the Go tenant SDK probe"
)
@_tenant_ingress_backends("recovery_cluster")
def test_tenant_plaintext_snapshot_migration(recovery_cluster, tmp_path):
    """Convert the pinned in-memory plaintext base without changing consensus."""
    cold = _check_tenant_streamed_snapshot(recovery_cluster, tmp_path, migrate=True)
    assert cold["migrated_base_rows"] == 9
    assert cold["readback_rows"] == 138
    assert cold["restarted_processes"] == 6


def _tenant_catalog_stores(cluster, markers, verified_envelopes):
    from recovery_files import assert_no_cleartext
    from test_backup_restore import _verify_directory_key

    with pytest.MonkeyPatch.context() as env:
        env.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        from recovery.quepaxa import catalog_targets
        from recovery.replica_directories import raft_catalog_targets

    stores = set()
    for node in range(1, 4):
        root = cluster.root / f"metadata-{node}-replicas"
        assert_no_cleartext(root, markers)
        targets = (
            raft_catalog_targets(node)
            if cluster.backend == "raft"
            else catalog_targets(node, cluster.catalog_incarnation.encode().hex())
        )
        for target in targets:
            role = target.role.upper()
            ring = cluster.process_env[
                f"ANTFLY_{cluster.backend.upper()}_{role}_KEYRING"
            ]
            receipt = _verify_directory_key(
                cluster.cli_binary, root / target.path, target.owner, ring, role
            )
            stores.add(receipt["store_id"])
            verified_envelopes[root / target.path / "directory.key"] = (
                receipt["store_id"],
                receipt["sha256"],
            )
    assert len(stores) == 6
    return stores


def _tenant_auth_stores(cluster, verified_envelopes):
    """Authenticate each process's local account DB independently of its replicas."""
    from test_backup_restore import _catalog_account_counts, _verify_directory_key

    with pytest.MonkeyPatch.context() as env:
        env.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        from recovery.metadata_auth import AuthMount

    ring = Path(cluster.process_env["ANTFLY_AUTH_DIRECTORY_KEYRING"])
    homes = [cluster.root / f"metadata-{node}" for node in range(1, 4)]
    homes.extend(cluster.root / f"data-{node}" for node in cluster.data_node_ids)
    stores = {}
    for home in homes:
        path = home / "metadata" / "auth"
        auth = AuthMount.capture(path, path.stat(), "auth")
        receipt = _verify_directory_key(
            cluster.cli_binary, path, auth.owner, ring, "AUTH"
        )
        _catalog_account_counts(cluster.cli_binary, auth, ring, receipt)
        stores[auth.owner] = receipt["store_id"]
        verified_envelopes[path / "directory.key"] = (
            receipt["store_id"],
            receipt["sha256"],
        )
    assert len(homes) == len(stores) == len(set(stores.values())) == 6
    return set(stores.values())


_tenant_storage_routes = pytest.mark.parametrize(
    "route",
    [
        "raft-protected",
        _quepaxa_case("quepaxa-protected"),
    ],
)
_requires_tenant_probe = pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_SDK_PROBE"), reason="requires the Go tenant SDK probe"
)


@_requires_tenant_probe
@e2e_resource("antfly_process")
@_tenant_storage_routes
def test_protected_tenant_streamed_snapshot(route, tmp_path, request, monkeypatch):
    _protected_tenant_stream(route, request, monkeypatch, tmp_path)


@_requires_tenant_probe
@e2e_resource("antfly_process")
@_tenant_storage_routes
def test_protected_tenant_chain_receipt(route, tmp_path, request, monkeypatch):
    _protected_tenant_stream(route, request, monkeypatch, tmp_path, chain_restore=True)


@_requires_tenant_probe
@e2e_resource("antfly_process")
@_tenant_storage_routes
def test_mounted_tenant_streamed_snapshot(route, request, monkeypatch):
    from encrypted_volumes import encrypted_disk

    with ExitStack() as stack:
        volumes = {
            role: stack.enter_context(encrypted_disk(f"tenant-{role}"))
            for role in ("source", "archive", "target")
        }
        assert all(root.is_mount() for root, _ in volumes.values())
        assert len({root.stat().st_dev for root, _ in volumes.values()}) == 3
        remounts = dict.fromkeys(volumes, 0)

        def tracked(role, root, offline):
            @contextmanager
            def detach():
                assert root.is_mount()
                with offline():
                    assert not root.is_mount()
                    yield
                assert root.is_mount()
                remounts[role] += 1

            return root, detach

        disks = {role: tracked(role, *volume) for role, volume in volumes.items()}
        _protected_tenant_stream(
            route, request, monkeypatch, disks["archive"][0], volumes=disks, stack=stack
        )
        # The source must still be offline when the last audit completes.
        assert remounts == {"source": 0, "archive": 2, "target": 1}
        request.node.user_properties.extend(
            [
                ("tenant_cold_archive_remounts", remounts["archive"]),
                ("tenant_cold_source_detached", int(not disks["source"][0].is_mount())),
            ]
        )
    record_volume_evidence(request)


def _rotate_mounted_tenant_primary(cluster, groups):
    """Recover interrupted rewraps on every stopped destination data voter."""
    from test_backup_restore import _rewrap_stopped_groups
    from test_encrypted_volume_recovery import keyring

    assert len(groups) == 3 and not cluster.voter_primary_keyrings
    assert all(
        p.poll() is not None for p in (*cluster.data_procs, *cluster.metadata_procs)
    )
    setting = f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"
    previous = Path(cluster.process_env[setting])
    assert previous == cluster.root.parent / "PRIMARY.json"
    successor = keyring(previous.with_name("primary-recovery.json"), "PRIMARY-next")
    identities = {}
    for node in cluster.data_node_ids:
        root = cluster._data_volume(node) / f"data-{node}-replicas"
        completed, _ = _rewrap_stopped_groups(
            cluster, root, sorted(groups), previous, successor
        )
        assert len(completed) == 7
        for name, row in completed.items():
            identities[root / name / "directory.key"] = (row["store_id"], row["sha256"])
    assert len(identities) == len({store for store, _ in identities.values()}) == 21
    # Withhold this fixture-only predecessor from every restarted voter.
    previous.unlink()
    cluster.process_env[setting] = str(successor)
    return identities


def _protected_tenant_stream(
    route,
    request,
    monkeypatch,
    tmp_path,
    *,
    volumes=None,
    stack=None,
    chain_restore=False,
):
    from test_backup_restore import _placed_raft_groups
    from recovery_files import assert_no_cleartext, embedded_markers

    archive = tmp_path / "archive"
    archive.mkdir(mode=0o700)
    prefix = "private-" + secrets.token_hex(16)
    markers = [
        *embedded_markers(prefix.encode()),
        b"added-128",
        _native_key("t0", "a8").encode(),
    ]
    stores = {}
    rotated = {}
    backend = {"raft-protected": "raft", "quepaxa-protected": "quepaxa"}[route]
    stages = iter(("source", "target"))

    @contextmanager
    def protected_cluster():
        # Open the destination with fresh local keys. Only the portable
        # stream and its separately supplied key cross between deployments.
        stage = next(stages)
        work = (volumes[stage][0] if volumes else tmp_path) / stage
        work.mkdir(mode=0o700)
        with (
            monkeypatch.context() as env,
            _tenant_cluster(
                request, env, protected_work=work, protected_backend=backend
            ) as cluster,
        ):
            assert cluster.backend == backend
            if volumes:
                assert cluster.root.stat().st_dev == volumes[stage][0].stat().st_dev
                if stage == "target":
                    assert not volumes["source"][0].is_mount()
            yield cluster
            cluster.assert_processes_alive()
            groups = _placed_raft_groups(cluster)
            for group in (cluster.data_procs, cluster.metadata_procs):
                stop_processes(group, grace_s=35)
                assert all(p.returncode in (0, -15) for p in group)
            # Authenticate the two shared stores and all four stores
            # for each of grants, source documents and restored documents.
            verified_envelopes = {}
            verify = _tenant_replica_envelopes(
                cluster,
                groups,
                markers,
                work,
                expected_groups=3,
                verified_envelopes=verified_envelopes,
                primary_id="PRIMARY-next" if rotated else "PRIMARY",
            )
            data = verify()
            if volumes and stage == "target":
                # A store ID survives rewrap. Also bind the exact successor
                # envelope to its approved voter and directory after remount.
                assert len(rotated) == 21
            catalog = _tenant_catalog_stores(cluster, markers, verified_envelopes)
            auth = _tenant_auth_stores(cluster, verified_envelopes)
            stores[stage] = data | catalog | auth
            assert (
                len(verified_envelopes)
                == len(stores[stage])
                == (len(data) + len(catalog) + len(auth))
            )
            with monkeypatch.context() as env:
                env.syspath_prepend(
                    str(Path(__file__).resolve().parents[3] / "scripts")
                )
                from recovery.retained_inventory import verify_reopened_envelopes

            reopened = verify_reopened_envelopes(
                cluster.root, verified_envelopes, rotated
            )
            if volumes and stage == "target":
                request.node.user_properties.append(
                    ("tenant_cold_verified_successor_envelopes", reopened)
                )
            request.node.user_properties.extend(
                [
                    (f"tenant_cold_{stage}_{cluster.backend}_stores", len(data)),
                    (
                        f"tenant_cold_{stage}_{cluster.backend}_catalog_stores",
                        len(catalog),
                    ),
                    (f"tenant_cold_{stage}_{cluster.backend}_auth_stores", len(auth)),
                ]
            )
            assert_no_cleartext(archive, markers)
        if stage == "source" and volumes:
            # Keep the original deployment and all of its rings detached
            # throughout restore, cold reopen and the stopped-store audit.
            stack.enter_context(volumes["source"][1]())
            assert not work.exists()
            with volumes["archive"][1]():
                assert not archive.exists()
            assert archive.is_dir()
        elif stage == "source":
            # A retained path in the restore configuration must not be
            # able to open a source ring after the source has shut down.
            work.rename(tmp_path / "source-offline")

    cold = _check_tenant_streamed_snapshot(
        protected_cluster,
        archive,
        prefix=prefix,
        chain_restore=chain_restore,
        offline=volumes["target"][1] if volumes else None,
        archive_offline=volumes["archive"][1] if volumes else None,
        rotated=rotated if volumes else None,
    )
    if volumes:
        assert not volumes["source"][0].is_mount()
        cold["rewrapped_primary_stores"] = len(rotated)
    cold.setdefault("migrated_base_rows", 0)
    assert stores["source"].isdisjoint(stores["target"])
    request.node.user_properties.extend(
        ("tenant_cold_" + field, value) for field, value in cold.items()
    )
    assert cold["readback_rows"] == 138
    assert cold["restarted_processes"] == 6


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
    "statement activation scheduling deferred",
    "statement discovery owner",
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
    "InvalidBatchRequest InvalidCatalogRouteFence InvalidTimelineOwner "
    "IncompatibleTimeline InvalidTimelineDecision InvalidTimelinePosition "
    "MembershipChangeFenced MissingTimelineBaseline MissingTimelineStamp "
    "PreDispatchDecisionAdmissionUnavailable ShardWorkChanged "
    "StatementStoreRootEnrollmentRequired TableTopologyProtocolUpgradeRequired "
    "TopologyChanged UnsupportedTableCommand UnsupportedTimelineEffect "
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


def _commit_failure_class(response):
    # A failure may include a transaction ID, participant keys or a raw
    # error. Emit only fixed classifications plus redacted server counters.
    if not isinstance(response, requests.Response) or len(response.content) > 4096:
        return "unclassified"
    reason = {
        "transaction coordinator is temporarily unavailable": "coordinator",
        "transaction owner unavailable before dispatch": "undispatched",
        "transaction ownership or execution changed; reconcile this transaction id": "reconcile",
        "transaction rejection persistence unavailable; reconcile this transaction id before retrying": "rejection-persistence",
        "transaction admission requires reconciliation; retry this transaction id": "admission-reconcile",
        "transaction committed; durable response handoff is pending": "response-pending",
        "transaction committed; durable repair handoff is pending": "repair-pending",
        "transaction committed; participant recovery is pending": "propagation",
        "transaction authority unavailable; reconcile this transaction id": "authority",
        "transaction outcome is unknown; retry this transaction id": "unknown",
        "transaction outcome is unknown; reconcile this transaction id before retrying": "ambiguous",
        "transaction ownership changed; retry this transaction id": "ownership",
        "transaction preflight changed; retry this transaction id": "preflight",
        "catalog validation unavailable": "catalog",
    }.get(response.text, "other")
    try:
        body = response.json()
    except (ValueError, RecursionError):
        body = None
    if isinstance(body, dict) and body.get("code") == "transaction_precommit_aborted":
        reason = (
            "admission"
            if body.get("message") == "Metadata decision admission unavailable."
            else "precommit"
        )
    return reason


def _restore_counts(cluster):
    paths = [*cluster.metadata_log_paths, *cluster.data_log_paths]
    return dict(_restore_diagnostics(_restore_log_lines(paths)))


def _commit_failure(cluster, response):
    return (
        response.status_code,
        _commit_failure_class(response),
        _restore_counts(cluster),
    )


@pytest.mark.parametrize(
    "body,reason",
    [
        (b"transaction coordinator is temporarily unavailable", "coordinator"),
        (b"transaction outcome is unknown; retry this transaction id", "unknown"),
        (
            b'{"code":"transaction_precommit_aborted","message":"sensitive"}',
            "precommit",
        ),
        (b'{"message":"sensitive"}', "other"),
        (b"transaction coordinator is temporarily unavailable: sensitive", "other"),
        (b"x" * 4097, "unclassified"),
    ],
)
def test_tenant_restore_page_redacts_commit_errors(body, reason):
    response = requests.Response()
    response.status_code = 503
    response._content = body
    assert _commit_failure_class(response) == reason


_SEED_RETRY_SCOPES = {
    "topology_changed": "topology",
    "participant_unavailable": "participant",
    "doc_identity_unavailable": "doc_identity",
    "session_lease_lost": "session",
}


def _seed_conflict_delay(receipt):
    """Only a terminal, retryable TransactionSessionCommitResponse can be restaged."""
    conflict = receipt.get("conflict")
    if receipt.keys() != {"transaction_id", "status", "conflict"} or not isinstance(
        conflict, dict
    ):
        return None
    kind = conflict.get("kind")
    # Never log the key, participant, raw diagnostic or a server-supplied label.
    label = (
        kind
        if kind
        in (
            *_SEED_RETRY_SCOPES,
            "transaction_conflict",
            "intent_conflict",
            "version_conflict",
            "torn_state",
        )
        else "unknown"
    )
    print("tenant source conflict", label, flush=True)
    if (
        not isinstance(kind, str)
        or kind not in _SEED_RETRY_SCOPES
        or conflict.get("retry_scope") != _SEED_RETRY_SCOPES[kind]
        or conflict.get("retryable") is not True
        or conflict.get("table") not in ("", "tenant_docs")
        or not isinstance(conflict.get("key"), str)
        or not isinstance(conflict.get("message"), str)
        or conflict.keys()
        - {
            "kind",
            "retry_scope",
            "retryable",
            "retry_after_ms",
            "table",
            "key",
            "message",
            "participant",
        }
    ):
        return None
    if "participant" in conflict:
        participant = conflict["participant"]
        if (
            not isinstance(participant, dict)
            or not participant
            or participant.keys() - {"group_id", "phase"}
            or participant.get("phase", "begin") not in ("begin", "prepare", "resolve")
            or type(participant.get("group_id", 1)) is not int
            or not 0 < participant.get("group_id", 1) < 2**64
        ):
            return None
    delay = conflict.get("retry_after_ms")
    if type(delay) is not int or not 0 < delay < 2**32:
        return None
    return max(0.1, delay / 1000)


def _seed_abort_delay(reply, tx):
    """Accept only an explicit retryable abort for this exact session."""
    if reply.status_code not in (409, 503) or not isinstance(reply.content, bytes):
        return None
    if (
        len(reply.content) > 4096
        or reply.headers.get("Content-Type", "").split(";")[0] != "application/json"
    ):
        return None
    try:
        receipt = json.loads(reply.content, object_pairs_hook=_unique_object)
    except (ValueError, RecursionError):
        return None
    if (
        not isinstance(receipt, dict)
        or receipt.get("transaction_id") != tx
        or receipt.get("status") != "aborted"
    ):
        return None
    if reply.status_code == 409:
        return _seed_conflict_delay(receipt)
    code = "transaction_precommit_aborted"
    if receipt.keys() - {
        "transaction_id",
        "status",
        "code",
        "error",
        "message",
        "retryable",
        "retry_after_ms",
    }:
        return None
    delay = receipt.get("retry_after_ms", 500)
    if (
        receipt.get("code") != code
        or receipt.get("error", code) != code
        or not isinstance(receipt.get("message"), str)
        or receipt.get("retryable") is not True
        or type(delay) is not int
        or not 0 <= delay < 2**63
    ):
        return None
    return max(0.1, delay / 1000)


def _seed_tenant_restore_page(admin, endpoint, docs, *, refresh=None):
    """Share one deadline across fresh admissions and same-ID reconciliation."""
    deadline = time.monotonic() + 120

    def timeout():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            pytest.fail("tenant source page has no confirmed commit")
        return min(30, remaining)

    root = endpoint + "/transactions"
    retired = set()
    while True:
        opened = admin.post(
            root + "/begin",
            json={"sync_level": "write"},
            timeout=timeout(),
            allow_redirects=False,
        )
        assert opened.status_code == 201, opened.status_code
        tx = opened.json(object_pairs_hook=_unique_object)["transaction_id"]
        if not re.fullmatch("[0-9a-f]{32}", tx) or tx in retired:
            pytest.fail("invalid or reused tenant source session")
        session = f"{root}/{tx}"
        staged = admin.post(
            session + "/stage",
            json={"read_set": [], "tables": {"tenant_docs": {"inserts": docs}}},
            timeout=timeout(),
            allow_redirects=False,
        )
        assert staged.status_code == 200, staged.status_code
        result = staged.json(object_pairs_hook=_unique_object)
        if result["transaction_id"] != tx or result["status"] != "staged":
            pytest.fail("unexpected tenant source staging receipt")
        delay = _commit_tenant_restore_page(admin, session, tx, timeout)
        if delay is None:
            return
        # A confirmed abort can retire the session before the reply arrives.
        # Never infer this from a 404 or resubmit after an uncertain outcome.
        retired.add(tx)
        if len(retired) >= 4 or time.monotonic() + delay >= deadline:
            pytest.fail("tenant source page rejected before commit")
        print("tenant source page confirmed abort", len(retired), flush=True)
        time.sleep(delay)
        if refresh is not None:
            root = refresh(timeout()) + "/transactions"


def _commit_tenant_restore_page(admin, session, tx, timeout):
    """Return a delay only on confirmed abort. Lost replies stay on the same ID."""
    observe = False
    last_commit = None
    while True:
        remaining = timeout()
        try:
            if observe:
                reply = admin.get(
                    session + "/status", timeout=remaining, allow_redirects=False
                )
            else:
                reply = admin.post(
                    session + "/commit",
                    json={},
                    timeout=remaining,
                    allow_redirects=False,
                )
        except (requests.ConnectionError, requests.Timeout):
            if not observe:
                last_commit = "disconnected"
            observe = True
        else:
            if not observe:
                last_commit = reply.status_code
                if (delay := _seed_abort_delay(reply, tx)) is not None:
                    return delay
                if reply.status_code in (503, 504):
                    last_commit = (reply.status_code, _commit_failure_class(reply))
            if reply.status_code in (503, 504):
                observe = True
            else:
                assert reply.status_code in ((200,) if observe else (200, 202)), (
                    reply.status_code,
                    "last commit response",
                    last_commit,
                )
                result = reply.json(object_pairs_hook=_unique_object)
                if result["transaction_id"] != tx:
                    raise AssertionError("unexpected tenant source commit identity")
                if observe:
                    assert result["durable"] is True
                    state = result["disposition"]
                    if state == "committed":
                        return
                    assert state in (
                        "active",
                        "prepared",
                        "outcome_unknown",
                        "committed_pending",
                    ), state
                    # Only a still-active session may need its original commit.
                    observe = state != "active"
                else:
                    if reply.status_code == 200:
                        assert result["status"] == "committed"
                        return
                    assert result["status"] in (
                        "committed_visibility_pending",
                        "committed_recovery_pending",
                    )
                    observe = True
        time.sleep(min(timeout(), 0.5))


@pytest.mark.parametrize(
    "case",
    [
        "abort",
        "delay",
        "reused",
        "budget",
        "deadline",
        "limit",
        "duplicate",
        "conflict",
        "not_aborted",
        "status_abort",
        "wrong_id",
        "wrong_code",
        "wrong_error",
        "numeric",
        "unknown",
        "wrong_type",
        "invalid_delay",
        "missing",
        "oversize",
        "lost",
    ],
)
def test_tenant_restore_page_only_restages_a_confirmed_abort(monkeypatch, case):
    from unittest.mock import Mock

    root = "http://fixture/transactions"
    now = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        time, "sleep", lambda duration: now.__setitem__(0, now[0] + duration)
    )
    docs = {"a": {"account": "t0"}}
    attempts, pages = [], []

    def aborted():
        code = "transaction_precommit_aborted"
        receipt = dict(
            transaction_id=attempts[-1],
            code=code,
            error=code,
            message="Commit preparation temporarily unavailable.",
            status="aborted",
            retryable=True,
        )
        if case == "delay":
            del receipt["error"]
            receipt["retry_after_ms"] = 1250
        receipt.update(
            {
                "budget": {"retry_after_ms": 120_000},
                "conflict": {"mutation_outcome": "unknown"},
                "not_aborted": {"status": "committed"},
                "wrong_id": {"transaction_id": "0" * 32},
                "wrong_code": {"code": "transaction_precommit_read_unavailable"},
                "wrong_error": {"error": "unknown"},
                "numeric": {"retryable": 1},
                "invalid_delay": {"retry_after_ms": True},
                "missing": {"retryable": False},
                "oversize": {"message": "x" * 4096},
            }.get(case, {})
        )
        response = requests.Response()
        response.status_code = 504 if case == "unknown" else 503
        response.headers["Content-Type"] = (
            "text/plain" if case == "wrong_type" else "application/json; charset=utf-8"
        )
        response._content = json.dumps(receipt).encode()
        if case == "duplicate":
            response._content = b'{"status":"committed",' + response.content[1:]
        return response

    def post(url, *, json, timeout, allow_redirects):
        assert not allow_redirects and 0 < timeout <= min(30, 220 - now[0])
        if url == root + "/begin":
            tx = "a" * 32 if case == "reused" else f"{len(attempts) + 1:032x}"
            attempts.append(tx)
            return Mock(
                status_code=201, **{"json.return_value": {"transaction_id": tx}}
            )
        tx = attempts[-1]
        if url == f"{root}/{tx}/stage":
            pages.append(json)
            return Mock(
                status_code=200,
                **{"json.return_value": {"transaction_id": tx, "status": "staged"}},
            )
        assert url == f"{root}/{tx}/commit" and json == {}
        if case in ("lost", "status_abort"):
            raise requests.Timeout()
        if case == "deadline":
            now[0] = 219.75
        if len(attempts) == 1 or case == "limit":
            return aborted()
        return Mock(
            status_code=200,
            **{"json.return_value": {"transaction_id": tx, "status": "committed"}},
        )

    admin = Mock()
    admin.post.side_effect = post
    admin.get.side_effect = lambda *args, **kwargs: (
        aborted()
        if case == "status_abort" and admin.get.call_count == 1
        else Mock(status_code=404)
    )
    if case in ("abort", "delay"):
        _seed_tenant_restore_page(admin, "http://fixture", docs)
        assert len(attempts) == 2 and len(set(attempts)) == 2
        assert now[0] == (101.25 if case == "delay" else 100.5)
        admin.get.assert_not_called()
    elif case in ("reused", "deadline", "budget", "limit"):
        with pytest.raises(pytest.fail.Exception):
            _seed_tenant_restore_page(admin, "http://fixture", docs)
        assert len(attempts) == {"reused": 2, "limit": 4}.get(case, 1)
        admin.get.assert_not_called()
    else:
        with pytest.raises(AssertionError, match="404"):
            _seed_tenant_restore_page(admin, "http://fixture", docs)
        assert len(attempts) == 1
        assert all(
            call.args == (f"{root}/{attempts[0]}/status",)
            for call in admin.get.call_args_list
        )
    assert pages == [
        {"read_set": [], "tables": {"tenant_docs": {"inserts": docs}}}
    ] * len(set(attempts))


@pytest.mark.parametrize(
    "kind,scope",
    [
        ("topology_changed", "topology"),
        ("participant_unavailable", "participant"),
        ("doc_identity_unavailable", "doc_identity"),
        ("session_lease_lost", "session"),
    ],
)
def test_tenant_source_conflict_refreshes_only_confirmed_retryable_aborts(
    monkeypatch, capsys, kind, scope
):
    from unittest.mock import Mock

    first, second = "a" * 32, "b" * 32
    conflict = dict(
        kind=kind,
        table="tenant_docs",
        key="sensitive-key",
        message="sensitive-message",
        retryable=True,
        retry_after_ms=250,
        retry_scope=scope,
        participant={"group_id": 4, "phase": "prepare"},
    )
    receipt = dict(transaction_id=first, status="aborted", conflict=conflict)

    def response(code, row):
        reply = requests.Response()
        reply.status_code = code
        reply.headers["Content-Type"] = "application/json"
        reply._content = json.dumps(row).encode()
        return reply

    for change in (
        {"status": "committed"},
        {"transaction_id": second},
        {"tables": {}},
        {"conflict": None},
        *(
            {"conflict": dict(conflict, **edit)}
            for edit in (
                {"kind": "intent_conflict"},
                {"kind": "sensitive-reason"},
                {"kind": "torn_state"},
                {"retry_scope": "other"},
                {"table": "other"},
                {"retryable": False},
                {"retryable": 1},
                {"retry_after_ms": 0},
                {"retry_after_ms": True},
                {"retry_after_ms": 2**32},
                {"reason": "unique_constraint_violation"},
                {"participant": {"phase": "other"}},
                {"participant": {"group_id": False}},
            )
        ),
    ):
        assert _seed_abort_delay(response(409, dict(receipt, **change)), first) is None
    assert _seed_abort_delay(response(503, receipt), first) is None
    duplicate = response(409, receipt)
    duplicate._content = duplicate.content.replace(
        b'"retryable": true', b'"retryable": false, "retryable": true'
    )
    assert _seed_abort_delay(duplicate, first) is None

    delays = []
    monkeypatch.setattr(time, "sleep", delays.append)
    refresh = Mock(return_value="http://replacement")
    admin = Mock()
    admin.post.side_effect = [
        response(201, dict(transaction_id=first)),
        response(200, dict(transaction_id=first, status="staged")),
        response(409, receipt),
        response(201, dict(transaction_id=second)),
        response(200, dict(transaction_id=second, status="staged")),
        response(200, dict(transaction_id=second, status="committed")),
    ]
    _seed_tenant_restore_page(admin, "http://origin", {"a": {}}, refresh=refresh)
    calls = admin.post.call_args_list
    assert [call.args[0] for call in calls] == [
        f"http://{host}/transactions/{suffix}"
        for host, tx in (("origin", first), ("replacement", second))
        for suffix in ("begin", f"{tx}/stage", f"{tx}/commit")
    ]
    assert calls[1].kwargs["json"] == calls[4].kwargs["json"]
    assert delays == [0.25]
    refresh.assert_called_once()
    admin.get.assert_not_called()
    assert "sensitive" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "case",
    ["lost", "active", "pending", "denied", "aborted", "foreign", "volatile", "repair"],
)
def test_tenant_restore_page_reconciles_original_session(monkeypatch, case):
    from unittest.mock import Mock

    monkeypatch.setattr(time, "sleep", lambda _: None)
    tx = "a" * 32
    root = "http://fixture/transactions"
    session = f"{root}/{tx}"
    admin = Mock()

    def response(code, **fields):
        reply = Mock(status_code=code)
        reply.json.return_value = {"transaction_id": tx, **fields}
        return reply

    admin.post.side_effect = [
        response(201),
        response(200, status="staged"),
        {
            "pending": response(202, status="committed_visibility_pending"),
            "denied": response(403),
            "repair": response(202, status="committed_repair_required"),
        }.get(case, requests.Timeout()),
        response(200, status="committed"),
    ]
    admin.get.side_effect = [
        response(503),
        response(
            200,
            durable=case != "volatile",
            transaction_id="b" * 32 if case == "foreign" else tx,
            disposition={"active": "active", "aborted": "aborted"}.get(
                case, "committed_pending"
            ),
        ),
        response(200, durable=True, disposition="committed"),
    ]
    docs = {"a": {"account": "t0"}}
    if case in ("lost", "active", "pending"):
        _seed_tenant_restore_page(admin, "http://fixture", docs)
    else:
        with pytest.raises(AssertionError):
            _seed_tenant_restore_page(admin, "http://fixture", docs)
    calls = admin.post.call_args_list
    assert [call.args[0] for call in calls] == [
        root + "/begin",
        session + "/stage",
        *([session + "/commit"] * (2 if case == "active" else 1)),
    ]
    assert calls[1].kwargs["json"]["tables"] == {"tenant_docs": {"inserts": docs}}
    assert all(call.kwargs["json"] == {} for call in calls[2:])
    assert all(call.args[0] == session + "/status" for call in admin.get.call_args_list)


@pytest.mark.parametrize(
    "tenant_cluster",
    ["raft-protected", _quepaxa_case("quepaxa-protected")],
    indirect=True,
)
def test_protected_tenant_source_lost_commit_reply(tenant_cluster, monkeypatch):
    cluster = tenant_cluster
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(
            cluster, admin, "tenant_docs", {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology("tenant_docs", shard_count=1),
            timeout_s=90,
        )
        docs = {
            _native_key("t0", "sample"): {
                "account": "t0",
                "label": secrets.token_hex(16),
            }
        }
        post = admin.post
        get = admin.get
        writes = []
        reads = []

        def lose_reply(url, **kwargs):
            writes.append(url)
            assert len(writes) <= 3
            response = post(url, **kwargs)
            if url.endswith("/commit"):
                assert response.status_code in (200, 202), _commit_failure(
                    cluster, response
                )
                raise requests.Timeout("lost acknowledgement")
            return response

        def inspect(url, **kwargs):
            reads.append(url)
            return get(url, **kwargs)

        base = cluster.data_api_urls[0]
        with monkeypatch.context() as patch:
            patch.setattr(admin, "post", lose_reply)
            patch.setattr(admin, "get", inspect)
            _seed_tenant_restore_page(admin, base, docs)
        session = writes[1].removesuffix("/stage")
        assert writes == [
            base + "/transactions/begin",
            session + "/stage",
            session + "/commit",
        ]
        assert reads and set(reads) == {session + "/status"}
        key, expected = next(iter(docs.items()))
        for endpoint in cluster.data_api_urls:
            assert wait_until(
                lambda url=endpoint: (
                    _lookup_doc_from_url(
                        admin, url, "tenant_docs", key, consistency="read_index"
                    )
                    == expected
                ),
                timeout_s=30,
            )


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
        # reported leader before staging each independent source session.
        def refresh(timeout):
            report = c.wait_for_group_leader(group, timeout_s=timeout)
            return c.data_api_urls[
                c.data_node_ids.index(int(report["leader_store_id"]))
            ]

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
            try:
                _seed_tenant_restore_page(admin, endpoint, docs, refresh=refresh)
            except (AssertionError, pytest.fail.Exception):
                print(
                    "tenant source page failed", start, _restore_counts(c), flush=True
                )
                raise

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
        if phase != "large-export":
            status, body = _tenant_source_probe(base, password)
            assert status == 403 and isinstance(body, dict) and "rows" not in body
            properties.append((f"tenant_{label}_source_status", status))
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
        _check_large_tenant_target(target, run)


def _check_large_tenant_target(target, run):
    # The tenant account is local to one data listener. Its port and account
    # store survive restarts. Metadata elections only affect the quorum check.
    assert target.tenant_data_gateway
    base = _install_document_cluster(
        target, 2, documents=True, delivery=True, recovery=True
    )[0]
    gateway = target.data_node_ids[0]
    assert target.metadata_stable_leader_id(timeout_s=45) is not None
    password = secrets.token_urlsafe(24)
    grant, sql, _ = _tenant_worker(
        target,
        base,
        ["tenant_restore"],
        password=password,
        replication=True,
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
        assert target.metadata_stable_leader_id(timeout_s=45) is not None
        assert wait_until(ready, timeout_s=90) == installed
        assert target.data_node_ids[0] == gateway and target.data_api_urls[0] == base
        return base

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


@pytest.mark.parametrize(
    "case", ["election", "no-leader", "topology", "gateway", "url"]
)
def test_large_tenant_restore_keeps_enrolled_gateway_across_metadata_election(
    monkeypatch, case
):
    from unittest.mock import Mock, call

    target = Mock(
        tenant_data_gateway=True,
        assert_processes_alive=Mock(),
        data_node_ids=[4, 5, 6],
        data_api_urls=["first", "second", "third"],
        metadata_log_paths=[],
        data_log_paths=[],
        table_ids={"tenant_restore": 23},
    )
    target.metadata_stable_leader_id.side_effect = [2, 3, 1, 2, 3, 1, 2]
    target.fully_replicated_topology.return_value = (23, (91,))
    target.all_data_nodes_registered.return_value = True
    worker = Mock(return_value=(Mock(), Mock(), Mock()))
    monkeypatch.setitem(globals(), "_tenant_worker", worker)
    monkeypatch.setitem(
        globals(), "_install_document_cluster", Mock(return_value=target.data_api_urls)
    )
    stop = Mock()
    monkeypatch.setitem(globals(), "_stop", stop)

    def restart(*, metadata, index):
        if index != 0:
            return
        if case == "no-leader":
            target.metadata_stable_leader_id.side_effect = [None]
        elif case == "topology":
            target.fully_replicated_topology.return_value = (23, (92,))
        elif case == "gateway":
            target.data_node_ids[0] = 7
        elif case == "url":
            target.data_api_urls[0] = "different"

    target.restart_crashed_node.side_effect = restart
    run = Mock()
    if case != "election":
        with pytest.raises(AssertionError):
            _check_large_tenant_target(target, run)
        run.assert_called_once()
        assert run.call_args.args[:2] == ("large-interrupt", "first")
        return
    _check_large_tenant_target(target, run)
    worker.assert_called_once()
    assert worker.call_args.args[:2] == (target, "first")
    password = worker.call_args.kwargs["password"]
    assert run.call_args_list == [
        call("large-interrupt", "first", password),
        *(call("large-checkpoint", "first", password, voter=i + 1) for i in range(3)),
        call("large-resume", "first", password),
        call("large-verify", "first", password),
    ]
    assert stop.call_args_list == [call(target, False, i) for i in range(3)]
    assert target.restart_crashed_node.call_args_list == [
        call(metadata=False, index=i) for i in range(3)
    ]
    assert target.all_data_nodes_registered.call_count == 3
    assert target.metadata_stable_leader_id.call_count == 7
    assert target.fully_replicated_topology.call_count == 7
    target.assert_processes_alive.assert_called_once()


@_requires_tenant_probe
@e2e_resource("antfly_process")
@pytest.mark.parametrize("backend", ["raft", _quepaxa_case("quepaxa")])
def test_retained_tenant_fleet_recovery(request, monkeypatch, tmp_path, backend):
    # Recover each generation into a freshly keyed deployment of the same backend.
    stages = iter(("source", "chain", "merged", "rotated"))
    incarnations = set()

    @contextmanager
    def cluster():
        name = next(stages)
        work = tmp_path / name
        work.mkdir(mode=0o700)
        with (
            monkeypatch.context() as env,
            _tenant_cluster(
                request, env, protected_work=work, protected_backend=backend
            ) as c,
        ):
            assert c.backend == c.data_backend == backend
            assert c.catalog_incarnation and c.catalog_incarnation not in incarnations
            incarnations.add(c.catalog_incarnation)
            yield c
        work.rename(tmp_path / (name + "-offline"))

    archive = tmp_path / "archive"
    archive.mkdir(mode=0o700)
    observations = _check_tenant_streamed_snapshot(
        cluster, archive, all_generations=True
    )
    assert len(incarnations) == 4
    for ref, cold in observations.items():
        request.node.user_properties.extend(
            (f"tenant_cold_{ref}_{field}", value) for field, value in cold.items()
        )


def _check_tenant_fleet_receipts(fleet, entry, scan, evidence):
    from datetime import UTC, datetime

    inventory, completed, probes, receipts = evidence
    entry.update(audit=fleet.LOCAL, inventory_sha256=inventory)
    audit = dict(copies=[], completed_at=completed)
    now = datetime.now(UTC)

    def reconcile(rows):
        raw = json.dumps(
            dict(version=2, recovery_identity="fixture", copies=rows)
        ).encode()
        recovery = dict(
            recovery_identity="fixture",
            sha256=hashlib.sha256(raw).hexdigest(),
            tenant_probes={"local": probes},
        )
        return fleet.match_backup_recovery(
            recovery, raw, {"local": (entry, audit, scan)}, now, rolling=True
        )

    assert len(receipts) == 3
    for index in range(3):
        with pytest.raises(ValueError, match="coverage differs"):
            reconcile(receipts[:index] + receipts[index + 1 :])
        receipt = receipts[index]
        proof = receipt["tenant_restore"]
        others = receipts[:index] + receipts[index + 1 :]
        for phase in ("before", "after"):
            changed = {**proof, phase: dict(proof[phase], source_status=200)}
            with pytest.raises(ValueError, match="tenant recovery read mismatch"):
                reconcile([dict(receipt, tenant_restore=changed), *others])
    assert reconcile(receipts) == {"status": "verified", "copy_count": 3}
    scan.receipts.require_complete("backup_recovery")
    assert {
        row["resource"]["ref"]: row["backup_recovery"]["tenant_restore"]["member_count"]
        for row in scan.resources
    } == {"chain": 2, "merged": 1, "rotated": 1}


def _check_retained_tenant_backups(root, reports, *, evidence=None):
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
        if evidence is not None:
            _check_tenant_fleet_receipts(fleet, entry, scan, evidence)
            assert fleet.current_generations(sources)
        return (
            [
                (c["role"], c["key_reference"], c["key_version"], c["member"])
                for row in scan.resources
                for c in row["components"]
            ],
            scan.tenant_chains,
            scan.tenant_chains["chain"]["base_rows"],
        )


def _check_tenant_streamed_snapshot(
    recovery_cluster,
    tmp_path,
    *,
    offline=None,
    prefix="",
    migrate=False,
    chain_restore=False,
    all_generations=False,
    archive_offline=None,
    rotated=None,
):
    def fresh_key():
        return base64.b64encode(secrets.token_bytes(32)).decode()

    def digest(name):
        with (tmp_path / name).open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    def run(op, url="offline", **payload):
        return _run_tenant_probe(
            "TestTenantRotatingStream",
            op,
            url,
            str(tmp_path),
            input=json.dumps(payload),
            timeout=90,
        )

    key, segment_key = fresh_key(), fresh_key()
    with recovery_cluster() as source:
        source_backend = source.backend
        assert source.data_backend == source_backend
        base = _install_document_cluster(
            source,
            3,
            documents=True,
            delivery=True,
            recovery=True,
            rows_per_tenant=9,
            label_fn=lambda tenant, i: prefix + row_label(tenant, i),
            transaction_limits={"statements": 129, "tables": 1},
        )[0]
        password = secrets.token_urlsafe(24)
        grant, _, _ = _tenant_worker(
            source, base, ["tenant_docs"], password=password, replication=True
        )
        grant(export_rows=True, raw_changes=True, sql_transactions=True)
        run(
            "tenant-stream-migrate" if migrate else "tenant-stream-export",
            base,
            password=password,
            key=key,
            SegmentKey=segment_key,
        )
        pins = {"BaseSHA256": digest("base"), "SegmentSHA256": digest("segment")}
        source.assert_processes_alive()

    def prepare():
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
        reports["rotated.json"] = digest("rotated.json")
        return merged_key, replacement, reports, merged_digest, rotated_digest

    receipts, probes = [], {}

    def recover(target, ref):
        assert target.backend == target.data_backend == source_backend
        chain_restore = ref == "chain"
        base = _install_document_cluster(
            target, 2, documents=True, delivery=True, recovery=True
        )[0]
        password = secrets.token_urlsafe(24)
        grant, sql, _ = _tenant_worker(
            target, base, ["tenant_restore"], password=password
        )
        grant(restore_rows=True)
        sql("SELECT label FROM tenant_docs", expected=403)
        labels = [f"added-{i:03d}" for i in range(129)]
        labels.extend(prefix + row_label("t0", i) for i in range(9))

        def probe_source(tenant, table):
            assert (tenant, table) == ("t0", "tenant_docs")
            return _tenant_source_probe(base, password)

        def verify_rows():
            assert sql("SELECT count(*) FROM tenant_restore", cold_read=True)[
                "rows"
            ] == [["138"]]
            result = sql(
                "SELECT label FROM tenant_restore ORDER BY label",
                limit=len(labels) + 1,
                cold_read=True,
            )
            assert result["rows"] == [[label] for label in labels]
            target.assert_processes_alive()
            return result["rows"]

        with pytest.MonkeyPatch.context() as env:
            env.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
            from recovery import tenant_backups, tenant_restore
            from recovery.evidence import canonical_json_sha256

        def voters():
            return {
                f"{role}-{i}": str(proc.pid)
                for role, group in (
                    ("data", target.data_procs),
                    ("metadata", target.metadata_procs),
                )
                for i, proc in enumerate(group)
            }

        probe = dict(
            voters=sorted(voters()),
            **tenant_restore.row_summary([[label] for label in labels]),
        )

        def ready():
            return target.fully_replicated_topology("tenant_restore", shard_count=1)

        topology = None

        if chain_restore:
            selected = dict(
                ref="chain", base="base", segment="segment", inventory="inventory.json"
            )
        else:
            selected = dict(ref=ref, base=ref, inventory=ref + ".json")
        selected["sha256"] = reports[selected["inventory"]]

        def restore():
            nonlocal topology
            if chain_restore:
                admission = run(
                    "tenant-stream-chain",
                    base,
                    password=password,
                    key=key,
                    SegmentKey=segment_key,
                    DestinationKey=merged_key,
                    SourceSHA256=merged_digest,
                    pins=pins,
                )
            elif ref == "merged":
                admission = run(
                    "tenant-stream-restore-merged",
                    base,
                    password=password,
                    key=merged_key,
                    SourceSHA256=merged_digest,
                )
            else:
                admission = run(
                    "tenant-stream-restore",
                    base,
                    password=password,
                    key=replacement,
                    SourceSHA256=rotated_digest,
                )
            topology = wait_until(ready, timeout_s=90)
            assert topology and topology[0] == target.table_ids["tenant_restore"]
            return admission

        def restart():
            if rotated is not None:
                from test_backup_restore import _placed_raft_groups

                groups = _placed_raft_groups(target)
            # Stop every owner and catalog at the same cut. No second
            # restore or grant reissue can repair the ordered cold read.
            processes = [*target.data_procs, *target.metadata_procs]
            for process in processes:
                process.kill()
            for process in processes:
                process.wait(timeout=10)
            if rotated is not None:
                rotated.update(_rotate_mounted_tenant_primary(target, groups))
            if offline is not None:
                target.remount_stopped_volume(offline)
            target.restart_crashed_nodes(metadata=True, indices=range(3))
            if target.backend == "quepaxa":
                # Check the recovered catalog through each ingress. QuePaxa
                # does not expose the stable Raft leader used below.
                def recovered(index):
                    snapshot = _recovery_snapshot(target, index)
                    return snapshot and any(
                        int(table["table_id"]) == int(topology[0])
                        for table in snapshot["tables"]
                    )

                for index in range(3):
                    assert wait_until(lambda: recovered(index), timeout_s=45)
            else:
                assert target.metadata_stable_leader_id(timeout_s=45)
            target.restart_crashed_nodes(metadata=False, indices=range(3))
            assert wait_until(target.all_data_nodes_registered, timeout_s=60)
            assert wait_until(ready, timeout_s=90) == topology

        receipt = tenant_backups.drill(
            scope_id="local",
            inventory_sha256=canonical_json_sha256(reports),
            base=tmp_path,
            pin=selected,
            expected=probe,
            restore=restore,
            processes=voters,
            probe_source=probe_source,
            read=verify_rows,
            restart=restart,
            archive_offline=archive_offline,
        )
        receipts.append(receipt)
        probes[ref] = probe
        # Verify all retained generations after the destination remount,
        # using report digests saved outside the volume before the crash.
        members, chains, base_rows = _check_retained_tenant_backups(tmp_path, reports)
        assert members == [
            ("base", "fixture", "1", pins["BaseSHA256"]),
            ("segment", "fixture", "2", pins["SegmentSHA256"]),
            ("base", "fixture", "3", merged_digest),
            ("base", "fixture", "4", rotated_digest),
        ]
        assert receipt["sha256"] == selected["sha256"]
        assert receipt["source"] == {"ref": selected["ref"]}
        summary = tenant_restore.verify_restore(
            receipt["tenant_restore"], chains[selected["ref"]], probe
        )
        assert summary["member_count"] == (2 if chain_restore else 1)
        cold = dict(
            inventory_members=len(members),
            admitted_members=summary["member_count"],
            admitted_end_after=receipt["tenant_restore"]["end_after"],
            restarted_processes=summary["restarted_processes"],
            remounts=int(offline is not None),
            readback_rows=summary["row_count"],
            source_status=summary["source_status"],
        )
        if all_generations:
            cold.update(source_backend=source_backend, target_backend=target.backend)
        if migrate:
            cold["migrated_base_rows"] = base_rows
        return cold

    with recovery_cluster() as target:
        merged_key, replacement, reports, merged_digest, rotated_digest = prepare()
        if not all_generations:
            return recover(target, "chain" if chain_restore else "rotated")

        with pytest.MonkeyPatch.context() as env:
            env.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
            from recovery.evidence import audit_timestamp, canonical_json_sha256

        _check_retained_tenant_backups(tmp_path, reports)
        evidence = (canonical_json_sha256(reports), audit_timestamp(), probes, receipts)
        observations = {"chain": recover(target, "chain")}
    for ref in ("merged", "rotated"):
        with recovery_cluster() as target:
            observations[ref] = recover(target, ref)
    _check_retained_tenant_backups(tmp_path, reports, evidence=evidence)
    return observations


@tenant_replication_backends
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
    catalog = c.wait_for_metadata_work_owner() if c.tenant_data_gateway else 0
    _stop(c, True, catalog)
    assert c.wait_for_metadata_work_owner(timeout_s=45) != catalog
    assert gateway(peer, resume(page))["rows"] == {}
    gateway(third, resume(current), 409)
    c.restart_crashed_node(metadata=True, index=catalog)
    c.wait_for_metadata_work_owner(timeout_s=30)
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


def _tenant_wat2wasm(wat):
    # Use the same C API as the server so the matrix needs only one Wasmtime.
    class ByteVec(ctypes.Structure):
        _fields_ = [("size", ctypes.c_size_t), ("data", ctypes.c_void_p)]

    lib = ctypes.CDLL(os.environ["ANTFLY_WASMTIME_LIB"])
    lib.wasmtime_wat2wasm.argtypes = [
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.POINTER(ByteVec),
    ]
    lib.wasmtime_wat2wasm.restype = ctypes.c_void_p
    lib.wasmtime_error_delete.argtypes = [ctypes.c_void_p]
    lib.wasmtime_error_delete.restype = None
    lib.wasm_byte_vec_delete.argtypes = [ctypes.POINTER(ByteVec)]
    lib.wasm_byte_vec_delete.restype = None
    source = wat.encode()
    output = ByteVec()
    error = lib.wasmtime_wat2wasm(source, len(source), ctypes.byref(output))
    if error:
        lib.wasmtime_error_delete(error)
        raise ValueError("Could not compile tenant job fixture")
    try:
        return ctypes.string_at(output.data, output.size)
    finally:
        lib.wasm_byte_vec_delete(ctypes.byref(output))


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_WASMTIME_LIB"),
    reason="requires the full Wasmtime C library",
)
@tenant_replication_backends
def test_tenant_wasm_jobs(tenant_cluster):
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
            "module": base64.b64encode(_tenant_wat2wasm(wat)).decode(),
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


@tenant_replication_backends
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


@pytest.mark.parametrize(
    "tenant_cluster",
    ["raft-protected", _quepaxa_case("quepaxa-protected")],
    indirect=True,
)
def test_protected_tenant_document_grant_withdrawal(tenant_cluster, tmp_path):
    from recovery_files import embedded_markers
    from test_backup_restore import _placed_raft_groups

    cluster = tenant_cluster
    marker = _check_document_grant_withdrawal(cluster)
    groups = _placed_raft_groups(cluster)
    for processes in (cluster.data_procs, cluster.metadata_procs):
        stop_processes(processes, grace_s=35)
        assert all(p.returncode in (0, -15) for p in processes)
    verify = _tenant_replica_envelopes(
        cluster,
        groups,
        list(embedded_markers(marker.encode())),
        tmp_path,
        expected_groups=2,
    )
    assert len(verify()) == 30


def _check_document_grant_withdrawal(c):
    marker = "withdrawn-" + secrets.token_hex(16)
    endpoints = _install_document_cluster(
        c,
        3,
        documents=True,
        label_fn=lambda tenant, number: (
            marker if tenant == "t0" else row_label(tenant, number)
        ),
    )
    key = "t/" + _encode(b"t0") + "/YQ"
    path = "/tables/tenant_docs"
    cursor = {"search_after": [key], "fields": ["label"]}
    poll = {
        "statement": "POLL TENANT CHANGES $1 ON $2",
        "parameters": [{"after": 0}, "tenant_docs"],
    }
    job = {**poll, "parameters": [{"job": 3, "images": True}, "tenant_docs"]}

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
        if route == "/sql" and response.status_code == 500:
            # The encrypted workspace is unmounted before pytest reports the
            # failure. Retain error classes only, never tenant rows or keys.
            errors = re.findall(
                r"(?:SQL execution internal failure err|runtime boundary unclassified error)=([A-Za-z0-9_]+)",
                c.debug_logs(),
            )
            pytest.fail(f"tenant SQL returned HTTP 500 after {errors[-5:]}")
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
            assert key not in response.text and marker not in response.text
        return response.json()

    def document(base, who, expected):
        lookup = base + path + "/documents/" + key.replace("/", "%2F")
        image = requests.get(
            lookup,
            headers=_headers(who, "tenant_docs"),
            allow_redirects=False,
            timeout=15,
        )
        assert image.status_code == expected, (image.status_code, image.text[:300])
        if expected == 200:
            assert image.json()["account"] == "t0" and image.json()["label"] == marker
        else:
            assert (
                "label" not in image.json()
                and marker not in image.text
                and key not in image.text
            )

    vector = {"vector": [1, 0], "fields": ["label"]}

    def denied(base):
        read(base, "/sql", {"statement": "SELECT label FROM tenant_docs"}, 403)
        document(base, "t0", 403)
        read(base, path + "/query", vector, 403)
        read(base, path + "/query", cursor, 403)
        read(base, "/sql", poll, 403)
        read(base, "/sql", job, 403)

    for base in endpoints:
        result = read(
            base, "/sql", {"statement": "SELECT account, label FROM tenant_docs"}, 200
        )
        assert result["rows"] == [["t0", marker]]
        page = read(base, path + "/query", {"fields": ["label"]}, 200)
        hits = page["responses"][0]["hits"]
        assert hits["total"]["value"] == 1
        assert hits["hits"][0]["_source"] == {"label": marker}
        assert hits["hits"][0]["_sort"] == [key]
        document(base, "t0", 200)
        document(base, "t1", 403)
        ranked = read(base, path + "/query", vector, 200)
        assert ranked["responses"][0]["hits"]["hits"][0]["_source"] == {"label": marker}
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
        assert json.loads(read(base, "/sql", job, 200)["rows"][0][0])["events"] == []

    # Lose both owners and keep them down through committed withdrawal.
    catalog = c.wait_for_metadata_work_owner(timeout_s=45)
    group, old = _tenant_shard_assignment(c, catalog, "tenant_grants")
    _stop(c, True, catalog)
    _stop(c, False, old)
    successor = c.wait_for_metadata_work_owner(timeout_s=45)
    assert successor != catalog
    serving = _grant_successor(c, successor, group, old)
    live = endpoints[serving if c.tenant_data_gateway else successor]
    assert read(
        live,
        "/sql",
        {"statement": "SELECT label FROM tenant_docs"},
        200,
    )["rows"] == [[marker]]
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        grant = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
        result = admin.post(
            c.data_api_urls[serving] + "/tables/tenant_grants/batch",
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
    denied(live)
    c.restart_crashed_node(metadata=False, index=old)
    c.restart_crashed_node(metadata=True, index=catalog)
    c.wait_for_metadata_work_owner(timeout_s=45)
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    for base in endpoints:
        denied(base)
        page = read(base, path + "/query", vector, 200, "t1")
        assert page["responses"][0]["hits"]["hits"][0]["_source"] == {"label": "t1"}
    c.assert_processes_alive()
    return marker


@_tenant_ingress_backends("tenant_cluster", quorum_ranked_sql=True)
def test_tenant_outage_observation(tenant_cluster):
    c = tenant_cluster
    endpoints = _install_document_cluster(c, 3, wait_for_roster=True)
    # The probe orders by cosine similarity. Live compatibility mode needs
    # every catalog voter for ranked SQL, so commit quorum activation while
    # all voters are present, before timing the simultaneous owner loss.
    if c.backend == "quepaxa":
        activation = _ranked_control(c, "activate", 0)
        assert activation["active"] and activation["epoch"] == 1
    catalog = c.wait_for_metadata_work_owner()
    _, owner = _tenant_shard_assignment(c, catalog, "tenant_docs")
    offline = owner if c.tenant_data_gateway else catalog

    def lose():
        _stop(c, True, catalog)
        _stop(c, False, owner)

    def rejoin():
        c.restart_crashed_node(metadata=False, index=owner)
        c.restart_crashed_node(metadata=True, index=catalog)

    report = observe_outage(
        endpoints,
        offline,
        lambda tenant: _headers(tenant, "tenant_docs"),
        minimum=5,
        timeout=100,
        max_interruption=45,
        on_ready=lose,
        on_confirmed=rejoin,
    )
    assert report["observed_offline_s"] >= 5
    assert all(
        count >= 2 for i, count in enumerate(report["during_checks"]) if i != offline
    )
    c.wait_for_metadata_work_owner()
    assert wait_until(c.all_data_nodes_registered, timeout_s=45)
    if c.backend == "quepaxa":
        assert _ranked_control(c, "status") == activation
    c.assert_processes_alive()


@tenant_replication_backends
def test_tenant_data_only_outage(tenant_cluster):
    c = tenant_cluster
    tenants = int(os.getenv("ANTFLY_TENANT_OUTAGE_SCALE", "24"))
    assert 3 <= tenants <= 100000
    endpoints = _install_document_cluster(c, tenants, rows_per_tenant=4)
    catalog = c.wait_for_metadata_work_owner()
    _, owner = _tenant_shard_assignment(c, catalog, "tenant_grants")
    # On data ingress the failed process also hosts one of the SQL listeners.
    offline = owner if c.tenant_data_gateway else None
    report = observe_outage(
        endpoints,
        offline,
        lambda tenant: _headers(tenant, "tenant_docs"),
        data_root=c.data_api_urls[owner] if offline is None else None,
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
    for index in range(len(endpoints)):
        if index == offline:
            assert report["verified_pairs"][index] == 0
            continue
        assert report["verified_tenants"][index] == tenants
        assert report["verified_pairs"][index] >= tenants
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


def _check_tenant_protocol(binary, name, supported):
    result = subprocess.run(
        [binary, "metadata", "--check-tenant-upgrade", name],
        capture_output=True,
        timeout=45,
        check=False,
    )
    # A signal, missing dynamic library or timeout is not a protocol rejection.
    if supported:
        assert result.returncode == 0, result.stderr[-300:]
    else:
        assert result.returncode > 0
        assert (
            b"InvalidArguments" in result.stderr
            or b"UnsupportedTenantProtocol" in result.stderr
        ), result.stderr[-300:]


def test_tenant_preflight():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file():
        pytest.skip("build the Antfly CLI for tenant preflight")
    for name in (
        "tenant-v1",
        "quepaxa-recovery-v1",
        "quepaxa-ranked-sql-v1",
        "unknown-v99",
    ):
        _check_tenant_protocol(binary, name, name != "unknown-v99")


def test_tenant_incompatible_release():
    previous = os.getenv("ANTFLY_TENANT_INCOMPATIBLE_BIN")
    if not previous:
        pytest.skip("supply an earlier release without the tenant protocol")
    for name in ("tenant-v1", "quepaxa-recovery-v1", "quepaxa-ranked-sql-v1"):
        _check_tenant_protocol(resolve_binary_path(previous), name, False)


def test_tenant_migration_capacity(tenant_cluster):
    """Small live regression by default. Increase the registry and move set independently."""
    from concurrent.futures import ThreadPoolExecutor
    from math import gcd

    from tenant_migration_capacity import (
        MigrationSample,
        check_limits,
        counter_delta,
        process_reader,
    )

    c = tenant_cluster
    n = int(os.getenv("ANTFLY_MIGRATION_TENANTS", "8"))
    size = int(os.getenv("ANTFLY_MIGRATION_ROWS", "48"))
    legacy = os.getenv("ANTFLY_MIGRATION_LEGACY_COUNTERS") == "1"
    control = os.getenv("ANTFLY_MIGRATION_CONTROL", "combined")
    assert control in ("combined", "conversion", "placement", "read_only")
    minimum = int(os.getenv("ANTFLY_MIGRATION_SECONDS", "0"))
    assert 0 <= minimum <= 3600
    convert = control in ("combined", "conversion")
    placement = control in ("combined", "placement")
    assert 3 <= n <= 100000 and 8 <= size <= 100000
    stride = 7919
    while gcd(stride, n - 1) != 1:
        stride += 1
    endpoints = _install_document_cluster(
        c,
        n,
        documents=True,
        indexed_writes=True,
        partition_indexes=True,
        rows_per_tenant=3,
        migration_rows=size,
    )
    tables = ["legacy_a", "legacy_b"]
    grant, sql, _ = _tenant_worker(
        c, endpoints[0], ["tenant_docs", "tenant_copy", *tables], replication=True
    )
    grant(replicate=True, rekey=True)
    base = endpoints[0]
    readers = [process_reader(p.pid) for p in c.metadata_procs + c.data_procs]
    phases = {}
    requests_done = 0

    def search(session, tenant, url):
        start = time.monotonic()
        retries = 0
        while True:
            response = session.post(
                url + "/tables/tenant_docs/query",
                headers=_headers(tenant, "tenant_docs"),
                json={
                    "fields": ["label"],
                    "vector": [1, 0],
                    "indexed": True,
                    "index_stats": True,
                    "audit_recall": True,
                    "limit": 1,
                },
                timeout=20,
            )
            if response.ok:
                break
            if (
                response.status_code not in (409, 429, 503)
                or time.monotonic() - start > 30
            ):
                raise AssertionError(
                    (tenant, response.status_code, response.text[:200])
                )
            assert "responses" not in response.json()
            retries += 1
            time.sleep(0.05)
        return tenant, response.json(), 1000 * (time.monotonic() - start), retries

    with (
        ThreadPoolExecutor(max_workers=3) as pool,
        requests.Session() as hot,
        requests.Session() as other,
    ):

        def snapshot():
            nodes = list(dict.fromkeys([*endpoints, *c.data_api_urls]))
            return dict(
                zip(
                    nodes,
                    pool.map(
                        lambda url: _placement_sql(url, "SHOW TENANT MAINTENANCE", ()),
                        nodes,
                    ),
                    strict=True,
                )
            )

        def phase(name, done, budget):
            nonlocal requests_done
            start_counters = snapshot()
            stats = MigrationSample(readers)
            budget += minimum
            started = time.monotonic()
            poll = started
            check = None
            i = 0
            while True:
                # Alternate the hot tenant with a bounded, spread-out sample.
                pos = requests_done
                neighbour = 1 + (pos * stride) % (n - 1)
                pending = [
                    pool.submit(search, hot, "t0", endpoints[pos % len(endpoints)]),
                    pool.submit(
                        search,
                        other,
                        f"t{neighbour}",
                        endpoints[(pos + 1) % len(endpoints)],
                    ),
                ]
                for result in pending:
                    tenant, response, ms, retries = result.result()
                    stats.record(tenant, response, ms)
                    stats.retry += retries
                stats.sample()
                requests_done += 1
                i += 1
                now = time.monotonic()
                if now - started > budget:
                    raise AssertionError("capacity phase timed out " + name)
                if check is not None and check.done():
                    if check.result() and now - started >= minimum:
                        break
                    check = None
                if now >= poll and check is None:
                    # Keep serving application requests during control-plane I/O.
                    check = pool.submit(done, i)
                    poll = now + 0.5
            phases[name] = stats.finish(
                time.monotonic() - started, phases.get("baseline")
            )

            phases[name]["counters"] = counter_delta(
                start_counters, snapshot(), legacy=legacy
            )

        phase("baseline", lambda count: count >= 12, 60)
        original = snapshot()
        baseline = MigrationSample(readers)
        first = time.monotonic()
        for name in tables if convert else []:
            _placement_sql(
                base,
                f"ALTER TENANT $1 SET MIGRATION ON {name} = 'running_mapped' USING 'basic:tenant-worker' IF GENERATION 0",
            )

        def progress():
            return [
                _placement_sql(base, f"SHOW TENANT $1 MIGRATION ON {name}")
                for name in tables
            ]

        def copying(_):
            checkpoints = progress()
            return all(int(row["rows_moved"]) > 0 for row in checkpoints)

        if convert:
            phase("converting", copying, 120 + size)
            for name in tables:
                sql(f"INSERT INTO {name} (account,label) VALUES ('t0','concurrent')")

        def move(mode, generation):
            _placement_sql(
                base,
                f"ALTER TENANT $1 SET PLACEMENT = '{mode}' IF GENERATION {generation}",
            )

            previous = None

            def ready(_):
                nonlocal previous
                s = _placement_sql(base)[0]
                if s != previous:
                    print("placement progress", s, flush=True)
                    previous = s
                return (
                    s["phase"] == "ready"
                    and s["owner"] == mode
                    and int(s["generation"]) == generation + 1
                )

            phase(mode, ready, 160 + (size if convert else 0))

        if placement:
            move("dedicated", 0)
            phase("indexed", lambda i: i >= 12, 60)
            assert phases["indexed"]["hot_indexed_reads"] > 0, phases
            move("shared", 1)
        if convert:
            phase(
                "validation",
                lambda _: all(s["phase"] == "ready" for s in progress()),
                180 + size,
            )
        elif not placement:
            phase("read_only", lambda i: i >= 12, 60)
        elapsed = time.monotonic() - first
        _, written = baseline.sample()
        statuses = progress() if convert else []
        for name, s in zip(tables if convert else [], statuses, strict=True):
            assert int(s["mapping_count"]) == int(s["rows_moved"]) == size
            assert sql(f"SELECT label FROM {name} WHERE label='concurrent'")[
                "rows"
            ] == [["concurrent"]]
        # Denominator is canonical UTF-8 source ID and JSON bytes, twice
        # because the fixture moves two independent identical relations.
        source_bytes = 2 * sum(
            len(f"legacy-{i:08}")
            + len(
                json.dumps(
                    {"account": "t0", "label": f"row-{i}", "embedding": [1, 0]},
                    separators=(",", ":"),
                )
            )
            for i in range(size)
        )
        delta = counter_delta(original, snapshot(), legacy=legacy)
        print("migration counters", delta, flush=True)
        if delta["raft_checkpoint_bytes"] and not legacy:
            assert (
                sum(
                    delta["raft_checkpoint_" + reason]
                    for reason in ("records", "size", "time", "snapshot", "flush")
                )
                > 0
            ), delta
        if convert:
            assert delta["pages"] and delta["mapped_bytes"] and delta["ticket_bytes"], (
                delta
            )
            assert delta["rows"] >= 2 * size
        if c.backend == "raft" and (convert or placement):
            assert delta["raft_bytes"], delta
        report = {
            "control": control,
            "minimum_seconds": minimum,
            "rows_per_relation": size,
            "transfers": json.loads(c.config_path.read_text())["tenant_isolation"][
                "placement"
            ]["transfers"],
            "counters": delta,
            "tenants": n,
            "moved": 2 * size if convert else 0,
            "moves_per_second": 2 * size / elapsed if convert else 0,
            "mapping_bytes": sum(int(s["mapping_bytes"]) for s in statuses),
            "source_bytes": source_bytes if convert else 0,
            "written_bytes": written - baseline.start_writes,
            "write_amplification": (written - baseline.start_writes) / source_bytes
            if convert
            else None,
            "phases": phases,
        }
        print(
            "tenant_migration_capacity", json.dumps(report, sort_keys=True), flush=True
        )
        if output := os.getenv("ANTFLY_MIGRATION_REPORT"):
            Path(output).write_text(json.dumps(report, indent=2) + "\n")
        check_limits(report, json.loads(os.getenv("ANTFLY_MIGRATION_LIMITS", "{}")))
        c.assert_processes_alive()


@pytest.mark.skipif(
    not os.getenv("ANTFLY_TENANT_CLUSTER_SCALE"),
    reason="opt-in replicated tenant capacity run",
)
def test_tenant_cluster_capacity(tenant_cluster):
    c = tenant_cluster
    n = int(os.environ["ANTFLY_TENANT_CLUSTER_SCALE"])
    assert 3 <= n <= 100000
    sample = int(os.getenv("ANTFLY_TENANT_CLUSTER_SAMPLE", str(n)))
    assert 3 <= sample <= n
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
        sample_tenants=sample,
    )
    assert len(report) >= 2 and len(report) % 2 == 0
    assert [run["reads"] for run in report] == [sample, 2 * sample] * (len(report) // 2)
    assert all(
        run["sample_tenants"] == sample and run["tenants"] == n for run in report
    )
    for run in report:
        assert run["verified_rows"] == run["reads"] * rows
        assert run["other_reads"] == sample - 1
        assert run["other_p99_ms"] > 0 and run["other_p99_ratio"] > 0
        assert sum(run["per_endpoint"]) == run["reads"]
        assert len(run["per_endpoint_p99_ms"]) == len(endpoints)
    c.assert_processes_alive()


@pytest.mark.parametrize(
    "tenant_cluster",
    ["raft", _quepaxa_case("quepaxa"), "rolling", _quepaxa_case("rolling-quepaxa")],
    indirect=True,
)
def test_tenant_managed_completion(tenant_cluster):
    c = tenant_cluster
    bases = _install_document_cluster(
        c, 2, documents=True, indexed_writes=True, gateway_writes=True
    )
    token = signed_headers(
        "t0",
        "tenant_docs",
        "tenant-e2e",
        os.environ["ANTFLY_TRUSTED_PRINCIPAL_SECRET"].encode(),
        write=True,
        write_table_id=c.table_ids["tenant_docs"],
    )
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _seed_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            {
                f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}": {
                    "enabled": True,
                    "revision": 1,
                    "audience_id": "red",
                    "gateway_sql_writes": True,
                }
            },
        )
        response = requests.post(
            bases[0] + "/sql",
            headers={**token, "X-Antfly-SQL-Fence": secrets.token_hex(16)},
            json={
                "statement": "UPDATE tenant_docs SET label='settled' WHERE _id=$1 RETURNING label",
                "parameters": [_native_key("t0", "a")],
            },
            timeout=30,
        )
        assert response.status_code == 200, response.text[:200]
        assert response.json()["rows"] == [["settled"]]
        receipt = json.loads(
            base64.urlsafe_b64decode(
                response.headers["X-Antfly-SQL-Completion"] + "==="
            )
        )
        assert receipt["version"] == 12 and not receipt["unknown"]
        stages = [
            _placement_sql(node, "SHOW TENANT MAINTENANCE", ())
            for node in c.data_api_urls
        ]
        counter = "quepaxa_bytes" if c.backend == "quepaxa" else "raft_bytes"
        assert sum(int(s[counter]) for s in stages) > 0, stages
        assert sum(int(s["wal_payload_bytes"]) for s in stages) > 0, stages
        _placement_sql(bases[0], "SHOW TENANT MAINTENANCE", ("t0",), expected=400)
        # A synchronous write may be terminal already. Exercise a real,
        # outstanding managed registration independently of response timing.
        ref = list(secrets.token_bytes(15) + b"\x01")
        owner = {
            "kind": "table",
            "table_id": c.table_ids["tenant_docs"],
            "schema_version": 1,
        }

        def catalog(action, voter=0):
            index = (
                voter
                if c.backend == "quepaxa"
                else c.metadata_stable_leader_id(timeout_s=30) - 1
            )
            body = (
                {"sql_completion_reference": ref}
                if action is None
                else {
                    "sql_completion_reference_mutate": {
                        "reference_id": ref,
                        "owner": owner,
                        "action": action,
                        "managed": True,
                    }
                }
            )
            data = json.dumps(body, separators=(",", ":")).encode()
            r = requests.post(
                c.metadata_admin_urls[index] + "/internal/v1/system-catalog",
                data=data,
                headers={
                    "Content-Type": "application/json",
                    **setting_authority_header(
                        data, "read" if action is None else "admin"
                    ),
                    **internal_service_headers(),
                    "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                timeout=15,
            )
            assert r.ok, (action, r.status_code, r.text[:200])
            return r.json()

        assert catalog("prepare")
        assert not catalog(None, 1)["record"]["complete"]
        candidate = resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
        )
        previous = c.metadata_command_prefix
        mixed = not Path(candidate).samefile(previous[0])
        if mixed:
            # Upgrade a witness with the reference still outstanding. Make
            # both generations necessary for the next successful quorum.
            c.metadata_command_prefix = (candidate, "metadata")
            _stop(c, True, 2)
            c.restart_crashed_node(metadata=True, index=2)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
            assert not catalog(None, 2)["record"]["complete"]
        victim = (
            0
            if c.backend == "quepaxa"
            else c.metadata_stable_leader_id(timeout_s=30) - 1
        )
        if mixed and victim == 2:
            victim = 0
        _stop(c, True, victim)
        try:
            assert catalog("pin", 1)
            assert catalog("complete", 1)
            assert catalog(None, 2)["record"]["complete"]
        finally:
            c.restart_crashed_node(metadata=True, index=victim)
        assert wait_until(c.all_data_nodes_registered, timeout_s=45)
        assert catalog(None)["record"]["complete"]
        if mixed:
            c.metadata_command_prefix = previous
            _stop(c, True, 2)
            c.restart_crashed_node(metadata=True, index=2)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
            assert catalog(None, 2)["record"]["complete"]
            c.data_command_prefix = (candidate, "data")
        assert catalog("acknowledge")
        assert catalog("acknowledge", 1)
        assert catalog(None, 2)["record"] is None
        _stop(c, False, 0)
        c.restart_crashed_node(metadata=False, index=0)
        assert wait_until(c.all_data_nodes_registered, timeout_s=45)

        def settle(action):
            result = admin.post(
                bases[1] + "/sql",
                headers={"X-Antfly-SQL-Settlement": action},
                json=receipt,
                timeout=20,
            )
            assert result.status_code == 200, result.text[:200]
            return result.json()["complete"]

        if mixed:
            _stop(c, False, 1)
            c.restart_crashed_node(metadata=False, index=1)
            assert wait_until(c.all_data_nodes_registered, timeout_s=45)
        assert settle("12")
        assert settle("ack-v12")
        assert settle("ack-v12")


@tenant_replication_backends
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
    base = bases[0 if c.tenant_data_gateway else c.wait_for_metadata_work_owner()]
    headers = {
        **_headers("t0", "tenant_docs"),
        "X-Antfly-SQL-Probe": "12",
        "X-Antfly-SQL-Fence": "capability-probe-v12",
    }
    url = base + "/sql"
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
    args = ("TestTenantGatewayNative", "tenant-gateway", base)
    if os.getenv("ANTFLY_TENANT_SDK_PROBE"):
        _run_tenant_probe(*args, input="", timeout=180)
    else:
        _run_tenant_sdk(*args)


def _recovery_snapshot(cluster, voter):
    # A catalog read can lose its authority while the worker changes
    # quorum. Only retry the read, never the preceding mutation.
    response = cluster.metadata_snapshot_response(voter, request_timeout_s=10)
    if (
        response.status_code == 503
        and "metadata authority unavailable" in response.text
    ):
        return None
    response.raise_for_status()
    return response.json()


def _replacement_grant_probe(endpoint, cursor=None, *, tenant="t0"):
    revoked = cursor is not None
    key = _native_key(tenant, "a")
    headers = _headers(tenant, "tenant_docs")
    route = "/tables/tenant_docs/query"
    # A successful empty page would hide an obsolete grant. Replay the
    # actual cursor obtained before withdrawal and require an explicit denial.
    page = {"fields": ["label"]}
    if revoked:
        page["search_after"] = cursor
    for path, payload in (
        ("/sql", {"statement": "SELECT account, label FROM tenant_docs"}),
        (route, {"vector": [1, 0], "fields": ["label"]}),
        (route, page),
    ):
        response = requests.post(
            endpoint + path,
            headers=_headers(tenant, "tenant_docs"),
            json=payload,
            allow_redirects=False,
            timeout=15,
        )
        if response.status_code == 503:
            return None
        assert response.status_code == (403 if revoked else 200), (
            path,
            response.status_code,
            response.text[:180],
        )
        result = response.json()
        if revoked:
            assert "rows" not in result and "responses" not in result
            assert key not in response.text
        elif path == "/sql":
            assert result["rows"] == [[tenant, tenant]]
        else:
            hits = result["responses"][0]["hits"]["hits"]
            assert len(hits) == 1 and hits[0]["_source"] == {"label": tenant}
            if payload is page:
                cursor = hits[0]["_sort"]
                assert cursor == [key]
    image = requests.get(
        endpoint + "/tables/tenant_docs/documents/" + key.replace("/", "%2F"),
        headers=headers,
        allow_redirects=False,
        timeout=15,
    )
    if image.status_code == 503:
        return None
    assert image.status_code == (403 if revoked else 200)
    if revoked:
        assert "label" not in image.json() and key not in image.text
    else:
        assert image.json()["account"] == tenant
    return cursor


def _withdraw_replacement_grant(
    c, endpoints, *, metadata, tenant="t0", offline=2, writer=0
):
    cursor = wait_until(
        lambda: _replacement_grant_probe(endpoints[2], tenant=tenant), timeout_s=30
    )
    assert cursor
    # Keep a stale disk out of the write quorum so only the surviving
    # quorum can supply the replacement with the current authorization cut.
    _stop(c, metadata, offline)
    grant = f"v1/{_encode(tenant.encode())}/{_encode(b'trusted:tenant-e2e:reader')}"
    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _batch_cluster_docs_when_writable(
            c,
            admin,
            "tenant_grants",
            api_url=c.data_api_urls[writer],
            inserts={grant: {"enabled": False, "revision": 1, "audience_id": "red"}},
            offline_metadata=offline if metadata else None,
            offline_data=() if metadata else (offline,),
        )
    for index in (0, 1, 2):
        if index != offline:
            assert wait_until(
                lambda: _replacement_grant_probe(
                    endpoints[index], cursor, tenant=tenant
                ),
                timeout_s=30,
            )
    return cursor


def _audit_tenant_replacement(c, roots, groups, retired_pins):
    from recovery_files import assert_voter_no_cleartext, embedded_markers
    from test_backup_restore import (
        QuePaxaShard,
        _audit_quepaxa_archives,
        _pin_quepaxa_archives,
        _quepaxa_application,
        _verify_directory_key,
        file_sha256,
        quepaxa_inventory,
    )

    original, successors = {4, 5, 6}, {4, 5, 7}
    roots.update(c._replacement_roots([7]))
    assert len(groups) == 2 and len(set(roots.values())) == 4
    histories = []
    for group in groups:
        ready = c._assert_activation(group, original, successors, roots)

        def sealed(group_ready=ready):
            pins = _pin_quepaxa_archives(c, original, group_ready)
            return pins if pins.keys() == original & successors else None

        pins = wait_until(sealed, timeout_s=30)
        assert pins, group
        histories.append((original, ready, pins))

    c.assert_processes_alive()
    stop_processes(c.data_procs, grace_s=30)
    assert all(proc.returncode in (0, -15) for proc in c.data_procs)
    wal_ring = c.process_env["ANTFLY_QUEPAXA_WAL_KEYRING"]
    archives = _audit_quepaxa_archives(c, histories, wal_ring)
    assert len(archives) == 4
    assert all(file_sha256(path) == digest for path, digest in retired_pins.items())
    voters, placements = {}, []
    marker = f"v1/{_encode(b't0')}/{_encode(b'trusted:tenant-e2e:reader')}"
    for node, identity in roots.items():
        volume = c._data_volume(node)
        assert_voter_no_cleartext(
            volume, node, tuple(embedded_markers(marker.encode()))
        )
        root = volume / f"data-{node}-replicas"
        voters[node] = (
            str(node),
            root,
            identity.to_bytes(16, "little").hex(),
            "WAL",
            "DATA",
            "PRIMARY",
        )
        epoch = 2 if node in successors else 1
        for group in groups:
            wal = root / QuePaxaShard.wal_path(group, node, epoch)
            placements.append(
                (root, QuePaxaShard(group, _quepaxa_application(wal, group), epoch))
            )

    inventory = quepaxa_inventory.collect(
        c.catalog_incarnation,
        sorted(successors),
        [],
        [voters[node] for node in sorted(successors)],
        [voters[6]],
        disk_shards=placements,
        retired_members=[6],
        histories=archives,
    )
    stores = {}
    for entry in inventory["copies"]:
        if entry["format"] != "directory_key":
            continue
        path = Path(entry["path"])
        role = entry["recovery_profile"]
        receipt = _verify_directory_key(
            c.cli_binary,
            path.parent,
            entry["owner"],
            c.process_env[f"ANTFLY_QUEPAXA_{role}_KEYRING"],
            role,
        )
        assert receipt["sha256"] == entry["sha256"]
        stores[path] = receipt["store_id"]
    assert retired_pins.keys() <= stores.keys()
    assert len(stores) == len(set(stores.values())) == 44


@pytest.mark.parametrize(
    "tenant_cluster",
    [_quepaxa_case("quepaxa"), _quepaxa_case("quepaxa-protected")],
    indirect=True,
)
def test_tenant_data_replacement(tenant_cluster, monkeypatch):
    """A fresh root at a reused address needs its own node and store ID."""
    c = tenant_cluster
    c.repair_placements = True
    endpoints = _install_document_cluster(c, 2, documents=True)
    # Enrollment binds the original signer set before losing a voter.
    c._enroll_store_roots()
    old = c._data_node_command

    def successor(node, api, peer):
        return old(7 if node == 6 else node, api, peer)

    protected = "ANTFLY_QUEPAXA_PRIMARY_KEYRING" in c.process_env
    if protected:
        from test_backup_restore import file_sha256

        roots = c._replacement_roots([4, 5, 6])
    cursor = _withdraw_replacement_grant(c, endpoints, metadata=False)
    if protected:
        retired = c._data_volume(6) / "data-6-replicas"
        retired_pins = {
            path: file_sha256(path) for path in retired.rglob("directory.key")
        }
        assert len(retired_pins) == 10
    monkeypatch.setattr(c, "_data_node_command", successor)
    c.restart_crashed_node(metadata=False, index=2)

    def registered():
        snapshot = _recovery_snapshot(c, 0)
        if snapshot is None:
            return False
        return any(
            store["node_id"] == 7
            and store["store_id"] == 7
            and store["live"]
            and store["replica_root_incarnation"]
            and store["status_generation"]
            for store in snapshot["stores"]
        )

    assert wait_until(registered, timeout_s=45)
    # The successor uses a new root even though it reuses the same ports.
    c._enroll_store_roots(nodes=[7])
    response = requests.put(
        c.metadata_admin_urls[0] + "/internal/v1/nodes/6/shutdown",
        headers=internal_service_headers(),
        json={"type": "remove"},
        timeout=15,
    )
    assert response.status_code == 202, response.text[:250]
    latest = {}

    def active():
        snapshot = _recovery_snapshot(c, 0)
        if snapshot is None:
            return False
        reports = next(s for s in snapshot["stores"] if s["node_id"] == 7).get(
            "group_statuses", []
        )
        groups = {
            item["group_id"]
            for item in reports
            if item["local_voter"] and item["voter_count"] == 3
        }
        placed = snapshot["placement_intents"]
        latest["groups"] = groups
        latest["placements"] = [
            (p["record"]["group_id"], p["peer_node_ids"]) for p in placed
        ]
        expected = {item["group_id"] for item in snapshot["ranges"]}
        if not expected or not expected <= groups:
            return False
        # The voter fingerprint is independent of ordering, while a cold
        # mount looks up the local member by its one-based genesis ordinal.
        rosters = {}
        seen = set()
        for intent in placed:
            record = intent["record"]
            group = record["group_id"]
            node = record["local_node_id"]
            peers = intent["peer_node_ids"]
            if set(peers) != {4, 5, 7} or group not in groups:
                return False
            assert len(peers) == 3 and rosters.setdefault(group, peers) == peers
            assert node == intent["store_id"]
            assert record["metadata_version"] > 1
            assert 1 <= record["replica_id"] <= len(peers)
            assert peers[record["replica_id"] - 1] == node
            assert (group, node) not in seen
            seen.add((group, node))
        return seen == {(group, node) for group in expected for node in (4, 5, 7)}

    assert wait_until(active, timeout_s=150, interval_s=0.5), latest
    assert wait_until(lambda: _ranked_access(endpoints[2], 2), timeout_s=45)
    for base in endpoints:
        assert wait_until(
            lambda url=base: _replacement_grant_probe(url, cursor), timeout_s=30
        )
    for tenant, status in (("t1", 200), ("ungranted", 403)):
        response = requests.post(
            endpoints[2] + "/sql",
            headers=_headers(tenant, "tenant_docs"),
            json={"statement": "SELECT account, label FROM tenant_docs"},
            timeout=15,
        )
        assert response.status_code == status, response.text[:200]
        if status == 200:
            assert response.json()["rows"] == [["t1", "t1"]]
        else:
            assert "rows" not in response.json()
    if protected:
        _audit_tenant_replacement(c, roots, latest["groups"], retired_pins)
        # Force the successor to participate. No pair of predecessor voters
        # is online to serve the reads from the original membership.
        c.restart_crashed_nodes(metadata=False, indices=(0, 2))
        for index in (0, 2, 1):
            if index == 1:
                c.restart_crashed_node(metadata=False, index=index)
            base = endpoints[index]
            assert wait_until(lambda: _ranked_access(base, index), timeout_s=45)
            assert wait_until(
                lambda: _replacement_grant_probe(base, cursor), timeout_s=30
            )
        # Commit a second withdrawal through the successor with voter 5
        # offline. Then reopen with 5 and 7, excluding the original writer's
        # other replica. The first cold reads alone cannot prove persistence.
        survivor_cursor = _withdraw_replacement_grant(
            c, endpoints, metadata=False, tenant="t1", offline=1, writer=2
        )
        _stop(c, False, 0)
        _stop(c, False, 2)
        c.restart_crashed_nodes(metadata=False, indices=(1, 2))
        for index in (2, 1, 0):
            if index == 0:
                c.restart_crashed_node(metadata=False, index=index)
            for tenant, saved in (("t0", cursor), ("t1", survivor_cursor)):
                assert wait_until(
                    lambda: _replacement_grant_probe(
                        endpoints[index], saved, tenant=tenant
                    ),
                    timeout_s=30,
                )
        assert wait_until(active, timeout_s=45), latest
        assert c._replacement_roots([4, 5, 6, 7]) == roots
        assert all(file_sha256(path) == digest for path, digest in retired_pins.items())
        c.assert_processes_alive()
        return

    def check_replacement_access():
        assert wait_until(lambda: _ranked_access(endpoints[2], 2), timeout_s=45)
        for tenant, status in (("t1", 200), ("ungranted", 403)):
            response = requests.post(
                endpoints[2] + "/sql",
                headers=_headers(tenant, "tenant_docs"),
                json={"statement": "SELECT account, label FROM tenant_docs"},
                timeout=15,
            )
            assert response.status_code == status, response.text[:200]
            if status == 200:
                assert response.json()["rows"] == [["t1", "t1"]]
            else:
                assert "rows" not in response.json()

    check_replacement_access()
    # Neither an in-memory owner nor the two surviving predecessor disks
    # can satisfy a quorum here. Node 7 must reopen its successor epoch at
    # node 6's address and serve the original policy and rows with node 5.
    c.restart_cold_majority(metadata=False, voters=(1, 2))
    check_replacement_access()
    c.restart_crashed_node(metadata=False, index=0)
    assert wait_until(active, timeout_s=90, interval_s=0.5), latest
    c.assert_processes_alive()


def _verify_tenant_fleet(c, catalog_scopes):
    """Require independent reads and key receipts across both process roles."""
    import sys
    from datetime import UTC, datetime
    from test_backup_restore import (
        REPO_ROOT,
        _assert_group_local_rows,
        _verify_directory_key,
        file_sha256,
    )

    work = c.root
    # Tenant rows require a grant even on the internal document route.
    # Exercise those via the authorized and revoked clients above. Use
    # the independent post-rebuild probe for direct per-voter reads.
    topology = wait_until(
        lambda: c.fully_replicated_topology("after_rebuild", shard_count=1),
        timeout_s=45,
    )
    assert topology
    _assert_group_local_rows(c, topology, {"probe": {"value": "committed"}})

    settings = json.loads((work / "data-inventory-plan.json").read_bytes())
    settings["scopes"].extend(catalog_scopes)
    settings["fleet_retiring_keys"].append("METADATA")
    roster, observations, retained = [], [], []
    auth_proofs = {}
    for scope in settings["scopes"]:
        report = json.loads((work / scope["report"]).read_bytes())
        settings["not_before"] = min(settings["not_before"], report["started_at"])
        items = json.loads((work / scope["inventory"]).read_bytes())["copies"]
        keys = {
            Path(row["path"]): row for row in items if row["format"] == "directory_key"
        }
        if scope["id"] == "retained":
            retained.extend(row["ref"] for row in keys.values())
            continue
        for pin in scope["voter_rotations"]:
            root = Path(pin["root"])
            plan = json.loads((work / pin["plan"]).read_bytes())
            member = dict(
                cluster=c.catalog_incarnation,
                voter=str(plan["node"]),
                rollout=c.voter_generation,
                scope_id=scope["id"],
            )
            stores = {}
            account = None
            if scope["id"] == "catalog":
                # The accounts are under --data-dir, outside --replica-root-dir.
                account = (
                    work
                    / f"metadata-{plan['node']}"
                    / "metadata"
                    / "auth"
                    / "directory.key"
                )
                assert Path(plan["auth"]["root"]) == account.parent
                assert account in keys
            for path in tuple(keys):
                if path != account and not path.is_relative_to(root):
                    continue
                item = keys.pop(path)
                key = item["recovery_profile"]
                if path == account:
                    assert key == "AUTH" and item["owner"] == plan["auth"]["owner"]
                    assert item["sha256"] == plan["independent_auth_sha256"]
                    ring = c.process_env["ANTFLY_AUTH_DIRECTORY_KEYRING"]
                else:
                    role = key.removesuffix("-next")
                    ring = c.process_env[f"ANTFLY_QUEPAXA_{role}_KEYRING"]
                receipt = _verify_directory_key(
                    c.cli_binary, path.parent, item["owner"], ring, key
                )
                assert receipt["sha256"] == item["sha256"]
                if path == account:
                    auth_proofs[item["ref"]] = (
                        member["voter"],
                        receipt["store_id"],
                        receipt["sha256"],
                    )
                stores[item["ref"]] = dict(
                    store_id=receipt["store_id"],
                    wrapping_key_id=key,
                    envelope_sha256=receipt["sha256"],
                )
            row = dict(
                **member,
                stores={ref: store["wrapping_key_id"] for ref, store in stores.items()},
            )
            if "root_id" in plan:
                row["data_root_id"] = plan["root_id"]
            roster.append(row)
            observations.append(
                dict(
                    **member,
                    stores=stores,
                    inventory_sha256=scope["inventory_sha256"],
                    cold_reopen=True,
                    local_read=True,
                    quorum_healthy=True,
                    recovered_at=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                )
            )
        assert not keys
    assert len(retained) == 2 and len(roster) == 6
    assert len(auth_proofs) == 3
    evidence = work / "tenant-recovery.json"
    evidence.write_text(json.dumps(dict(version=1, voters=observations)))
    settings.update(
        version=4,
        voter_recovery=dict(
            roster=roster,
            path=evidence.name,
            sha256=file_sha256(evidence).hex(),
            retained_directories={"retained": retained},
        ),
    )
    plan_path = work / "tenant-retirement.json"

    def verify():
        plan_path.write_text(json.dumps(settings))
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                REPO_ROOT.parent / "scripts/verify_key_retirement_evidence.py",
                plan_path,
                "--dependency-manifest",
            ],
            capture_output=True,
            timeout=45,
        )
        return result.returncode, json.loads(result.stdout)

    code, result = verify()
    assert code == 0, (
        result.get("fleet", {}).get("voter_recovery"),
        result.get("scopes"),
    )
    assert result["fleet"]["voter_recovery"]["store_count"] == 51
    assert result["fleet"]["voter_recovery"]["retained_directory_count"] == 2
    live = [
        r
        for scope in result["dependency_manifest"]["scopes"]
        for r in scope["resources"]
        if "voter_recovery" in r
    ]
    assert len(live) == 51
    assert sum("rotation_plan_sha256" in r["voter_recovery"] for r in live) == 27
    assert {
        r["resource"]["ref"]: (
            r["voter_recovery"]["voter"],
            r["voter_recovery"]["store_id"],
            r["sha256"],
        )
        for r in live
        if r["resource"]["ref"] in auth_proofs
        and "rotation_plan_sha256" not in r["voter_recovery"]
    } == auth_proofs
    catalog = next(row for row in observations if row["scope_id"] == "catalog")
    (ref,) = catalog["stores"].keys() & auth_proofs.keys()
    account = catalog["stores"].pop(ref)
    evidence.write_text(json.dumps(dict(version=1, voters=observations)))
    settings["voter_recovery"]["sha256"] = file_sha256(evidence).hex()
    code, rejected = verify()
    assert code == 2 and "dependency_manifest" not in rejected
    catalog["stores"][ref] = account
    observations.pop()
    evidence.write_text(json.dumps(dict(version=1, voters=observations)))
    settings["voter_recovery"]["sha256"] = file_sha256(evidence).hex()
    code, rejected = verify()
    assert code == 2 and "dependency_manifest" not in rejected


def _rotate_tenant_consensus(c, groups, original):
    """Use the catalog WAL successor on every data voter before cold recovery."""
    import sys
    from test_backup_restore import (
        REPO_ROOT,
        QuePaxaShard,
        _check_voter_fleet,
        _quepaxa_application,
        _verify_directory_key,
        file_sha256,
        quepaxa_inventory,
    )
    from test_encrypted_volume_recovery import keyring

    assert len(groups) == 3 and all(p.poll() is not None for p in c.data_procs)
    work = c.root
    roots = {n: c._data_volume(n) / f"data-{n}-replicas" for n in c.data_node_ids}
    identities = c._replacement_roots(roots)
    current = dict(
        WAL=original["WAL"], DATA=Path(c.process_env["ANTFLY_QUEPAXA_DATA_KEYRING"])
    )
    successor = dict(
        WAL=Path(c.process_env["ANTFLY_QUEPAXA_WAL_KEYRING"]),
        DATA=keyring(work / "DATA-next.json", "DATA-next"),
    )
    scripts = REPO_ROOT.parent / "scripts"
    shards = []
    for group in sorted(groups):
        applications = {
            _quepaxa_application(root / QuePaxaShard.wal_path(group, node, 1), group)
            for node, root in roots.items()
        }
        (application,) = applications
        shards.append(QuePaxaShard(group, application))
    profiles = work / "data-profiles.json"
    pins = []
    manifest = work / "data-inventory.json"

    def audit(rotated):
        suffix = "-next" if rotated else ""
        profiles.write_text(
            json.dumps(
                {
                    name + suffix: {"keyring": str(path)}
                    for name, path in (successor if rotated else current).items()
                }
                | {
                    "PRIMARY": {
                        "keyring": c.process_env["ANTFLY_QUEPAXA_PRIMARY_KEYRING"]
                    }
                }
            )
        )
        voters = [
            (
                str(n),
                root,
                identities[n].to_bytes(16, "little").hex(),
                "WAL" + suffix,
                "DATA" + suffix,
                "PRIMARY",
            )
            for n, root in roots.items()
        ]
        inventory = quepaxa_inventory.collect(
            c.catalog_incarnation, sorted(roots), shards, voters
        )
        manifest.write_text(json.dumps(inventory))
        envelopes = [
            item for item in inventory["copies"] if item["format"] == "directory_key"
        ]
        assert len(envelopes) == 3 * (2 + 4 * len(groups))
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                scripts / "verify_retained_backup_keys.py",
                manifest,
                "--antfly",
                c.cli_binary,
                "--require-key-descriptors",
                "--keyring-profiles",
                profiles,
                "--retiring-key",
                "WAL",
                "--retiring-key",
                "DATA",
                *[
                    arg
                    for root in roots.values()
                    for arg in ("--directory-envelope-root", root)
                ],
            ],
            capture_output=True,
            timeout=90,
        )
        assert result.returncode == (0 if rotated else 1), (
            result.stderr[:500],
            result.stdout[:600],
        )
        report = json.loads(result.stdout)
        if not rotated:
            for key, count in (("WAL", 9), ("DATA", 12)):
                assert (
                    sum(
                        row["format"] == "directory_key"
                        and row["status"] == "requires_key"
                        and row["wrapping_key_id"] == key
                        for row in report["copies"]
                    )
                    == count
                )
        _check_voter_fleet(
            manifest,
            list(roots.values()),
            report,
            ["WAL", "DATA"],
            2 if rotated else 1,
            rotation_pins=pins,
        )
        return {
            row["ref"]: row["object_id"]
            for row in report["copies"]
            if row["format"] == "directory_key"
        }

    before = audit(False)
    completed = {}
    for node, root in roots.items():
        cmd = [
            sys.executable,
            "-B",
            scripts / "rewrap_stopped_consensus.py",
            "--antfly",
            c.cli_binary,
            "--root",
            root,
            "--node",
            str(node),
            "--root-id",
            identities[node].to_bytes(16, "little").hex(),
            "--incarnation",
            c.catalog_incarnation,
        ]
        for shard in shards:
            cmd.extend(
                ("--shard", str(shard.group), str(shard.application), str(shard.epoch))
            )
        for role in ("WAL", "DATA"):
            cmd.extend(("--" + role.lower(), current[role], successor[role]))
        plan = work / f"consensus-{node}.json"
        plan.write_bytes(subprocess.check_output(cmd, timeout=60))
        digest = file_sha256(plan).hex()
        cmd.extend(("--plan", plan, "--expect-plan-sha256", digest))
        pending = set(json.loads(plan.read_bytes())["stores"])
        assert len(pending) == 7
        while pending:
            raw = subprocess.check_output([*cmd, "--advance"], timeout=60)
            result = json.loads(raw)
            assert (
                set(result["pending"]) < pending
                and len(result["pending"]) == len(pending) - 1
            )
            pending = set(result["pending"])
            if len(pending) == 6 or not pending:
                assert json.loads(subprocess.check_output(cmd, timeout=60)) == result
        completion = work / f"consensus-{node}-completed.json"
        completion.write_bytes(raw)
        completed[node] = result["stores"]
        pins.append(
            dict(
                root=str(root),
                plan=plan.name,
                plan_sha256=digest,
                completion=completion.name,
                completion_sha256=file_sha256(completion).hex(),
            )
        )
    assert audit(True) == before
    for role, ring in successor.items():
        c.process_env[f"ANTFLY_QUEPAXA_{role}_KEYRING"] = str(ring)

    def verify():
        assert c._replacement_roots(roots) == identities
        for node, stores in completed.items():
            for name, receipt in stores.items():
                role = "WAL" if name.endswith("/wal") else "DATA"
                assert (
                    _verify_directory_key(
                        c.cli_binary,
                        roots[node] / name,
                        receipt["key_dependency"]["member"],
                        successor[role],
                        role + "-next",
                    )
                    == receipt
                )

    return verify


@pytest.mark.parametrize(
    "tenant_cluster",
    [_quepaxa_case("quepaxa"), _quepaxa_case("quepaxa-protected")],
    indirect=True,
)
def test_tenant_catalog_replacement(tenant_cluster, monkeypatch):
    """The old disk cannot rejoin and a stale catalog cannot be re-enrolled."""
    from concurrent.futures import ThreadPoolExecutor

    c = tenant_cluster
    endpoints = _install_document_cluster(c, 2, documents=True)
    cursor = _withdraw_replacement_grant(c, endpoints, metadata=True)
    for i in range(3):
        _stop(c, False, i)
    for i in (0, 1):
        _stop(c, True, i)
    dst = c.root / "metadata-3-replicas"
    parked = c.root / "retired"
    dst.rename(parked)
    c.voter_generation = secrets.token_hex(16)
    plan = c.root / "replacement.json"
    donors = [
        {"node": i, "root": str(c.root / f"metadata-{i}-replicas")} for i in (1, 2)
    ]
    cmd = c._metadata_command(3, recover=True)

    def repair(sources, *, env=None):
        plan.write_text(json.dumps({"sources": sources}))
        return subprocess.run(
            [*cmd, "--quepaxa-rebuild", str(plan)],
            check=False,
            timeout=90,
            env=c.process_env if env is None else env,
            capture_output=True,
            text=True,
        )

    protected = "ANTFLY_QUEPAXA_METADATA_KEYRING" in c.process_env
    if protected:
        from test_backup_restore import REPO_ROOT, _verify_directory_key

        monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
        from recovery.quepaxa import catalog_targets

        def identities(root):
            result = {}
            for target in catalog_targets(3, c.catalog_incarnation.encode().hex()):
                role = target.role.upper()
                ring = c.process_env[f"ANTFLY_QUEPAXA_{role}_KEYRING"]
                receipt = _verify_directory_key(
                    c.cli_binary, root / target.path, target.owner, ring, role
                )
                result[role] = receipt["store_id"]
            return result

        previous = identities(parked)
        installed = None
        for role, other in (("METADATA", "WAL"), ("WAL", "METADATA")):
            setting = f"ANTFLY_QUEPAXA_{role}_KEYRING"
            env = c.process_env.copy()
            del env[setting]
            for replacement in (None, c.process_env[f"ANTFLY_QUEPAXA_{other}_KEYRING"]):
                if replacement is not None:
                    env[setting] = replacement
                assert repair(donors, env=env).returncode != 0
                assert not dst.exists()
                assert not dst.with_name(
                    dst.name + ".staging-" + c.voter_generation
                ).exists()
    assert repair([donors[0], donors[0]]).returncode != 0
    assert not dst.exists()
    # Model a crash after staging and another between generation
    # publications. Both retries must converge to the original cut.
    for attempt in range(4):
        result = repair(donors)
        assert result.returncode == 0, result.stderr[-900:]
        if protected:
            fresh = identities(dst)
            assert fresh.keys() == previous.keys() == {"WAL", "METADATA"}
            assert set(fresh.values()).isdisjoint(previous.values())
            if installed is None:
                installed = fresh
            assert fresh == installed
            assert not (dst / "snapshot.pending").exists()
        marker = "quepaxa-generation.v1"
        assert (dst / marker).read_text() == c.voter_generation
        for donor in donors:
            assert (Path(donor["root"]) / marker).read_text() == c.voter_generation
        if attempt == 0:
            for donor in donors:
                (Path(donor["root"]) / marker).unlink()
            dst.rename(dst.with_name(dst.name + ".staging-" + c.voter_generation))
        if attempt == 1:
            (Path(donors[1]["root"]) / marker).unlink()
    stale = cmd.copy()
    stale[stale.index("--replica-root-dir") + 1] = str(parked)
    rejected = subprocess.run(
        stale,
        env=c.process_env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert rejected.returncode != 0 and "WrongVoterGeneration" in rejected.stderr, (
        rejected.stderr[-600:]
    )
    with ThreadPoolExecutor(max_workers=3) as pool:
        list(
            pool.map(lambda i: c.restart_crashed_node(metadata=True, index=i), range(3))
        )
    for i in range(3):
        c.restart_crashed_node(metadata=False, index=i)
    assert wait_until(c.all_data_nodes_registered, timeout_s=50)
    for slot, endpoint in enumerate(endpoints):
        assert wait_until(
            lambda url=endpoint, i=slot: _ranked_access(url, i), timeout_s=45
        )
        assert wait_until(
            lambda url=endpoint: _replacement_grant_probe(url, cursor), timeout_s=30
        )
    _stop(c, True, 0)
    try:
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            # The normal creation helper requires every process alive.
            # Observe a fresh committed mutation on the replacement itself
            # while the other donor is deliberately down.
            url = c.data_api_urls[1] + "/tables/after_rebuild"
            deadline = time.monotonic() + 30
            while True:
                created = admin.post(url, json={"num_shards": 1}, timeout=30)
                if (
                    created.status_code == 503
                    and created.headers.get("X-Antfly-Raft-Mutation-Outcome")
                    == "not-applied-v1"
                    and time.monotonic() < deadline
                ):
                    time.sleep(0.1)
                    continue
                created.raise_for_status()
                break
            snapshot = wait_until(lambda: _recovery_snapshot(c, 2), timeout_s=45)
            assert snapshot and any(
                int(table["table_id"]) == int(created.json()["table_id"])
                for table in snapshot["tables"]
            )
            if protected:
                c.table_ids["after_rebuild"] = int(created.json()["table_id"])
                _batch_cluster_docs_when_writable(
                    c,
                    admin,
                    "after_rebuild",
                    inserts={"probe": {"value": "committed"}},
                    offline_metadata=0,
                    timeout_s=45,
                )
                # A committed write needs a majority. The stopped inventory
                # also needs the new apply store and primary on every voter.
                from test_backup_restore import _assert_local_rows_at

                current = wait_until(lambda: _recovery_snapshot(c, 2), timeout_s=45)
                assert current is not None
                table_id = c.table_ids["after_rebuild"]
                probe_groups = {
                    record["group_id"]
                    for record in current["ranges"]
                    if record["table_id"] == table_id
                }
                _assert_local_rows_at(
                    c,
                    current,
                    c.data_urls,
                    (table_id, probe_groups),
                    {"probe": {"value": "committed"}},
                )
                groups = {record["group_id"] for record in current["ranges"]}
    finally:
        if not protected:
            c.restart_crashed_node(metadata=True, index=0)
    if protected:
        from test_backup_restore import _rotate_stopped_metadata, _session_auth_roots

        # Only the replacement can carry the new commit to the cold quorum.
        stop_processes(c.data_procs, grace_s=30)
        stop_processes(c.metadata_procs[1:], grace_s=30)
        rings = {
            role: Path(c.process_env[f"ANTFLY_QUEPAXA_{role}_KEYRING"])
            for role in ("WAL", "METADATA")
        }
        fleet_scopes = []
        check = _rotate_stopped_metadata(
            c.cli_binary,
            c.root,
            c.catalog_incarnation,
            {node: c.root / f"metadata-{node}-replicas" for node in (1, 2, 3)},
            c.metadata_procs,
            c.process_env,
            rings,
            3,
            [b"after_rebuild"],
            prior_root=parked,
            fleet_scopes=fleet_scopes,
            voter_generation=c.voter_generation,
            auth_roots=_session_auth_roots(c),
            auth_urls=c.metadata_admin_urls,
        )
        check_data = _rotate_tenant_consensus(c, groups, rings)
        rejected = subprocess.run(
            stale,
            env=c.process_env,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        assert rejected.returncode != 0 and "WrongVoterGeneration" in rejected.stderr
        c.restart_crashed_nodes(metadata=True, indices=(0, 2))
        check((1, 3))

        def committed(index):
            snapshot = _recovery_snapshot(c, index)
            return snapshot and any(
                int(table["table_id"]) == int(created.json()["table_id"])
                for table in snapshot["tables"]
            )

        for index in (0, 2, 1):
            if index == 1:
                c.restart_crashed_node(metadata=True, index=1)
                check((2,))
            assert wait_until(lambda: committed(index), timeout_s=45)
        c.restart_crashed_nodes(metadata=False, indices=(0, 1, 2))
        assert wait_until(c.all_data_nodes_registered, timeout_s=50)
        for index, endpoint in enumerate(endpoints):
            assert wait_until(lambda: _ranked_access(endpoint, index), timeout_s=45)
            assert wait_until(
                lambda: _replacement_grant_probe(endpoint, cursor), timeout_s=30
            )
        check_data()
        c.assert_processes_alive()
        _verify_tenant_fleet(c, fleet_scopes)
