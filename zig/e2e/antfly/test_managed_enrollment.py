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

"""Managed encryption enrollment over the production metadata pgwire listener.

Run with psycopg from the lake extra.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import struct
import time
from pathlib import Path

import pytest
import requests
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    internal_service_headers,
    resolve_binary_path,
)
from e2e_scheduler import e2e_resource
from helpers import wait_until
from test_backup_restore import ThreeByThreeBackupCluster


def _binary_hex(value: str | list[int]) -> str:
    return (value.encode() if isinstance(value, str) else bytes(value)).hex()


def _write_keyring(path: Path) -> None:
    pending = path.with_suffix(".tmp")
    pending.touch(mode=0o600, exist_ok=False)
    pending.write_text(
        json.dumps(
            {"active": "test", "keys": [{"id": "test", "key": secrets.token_hex(32)}]}
        ),
        encoding="utf-8",
    )
    pending.replace(path)


class ManagedEnrollmentCluster(ThreeByThreeBackupCluster):
    def _write_config(self):
        super()._write_config()
        self.primary_keyrings = self.root / "primary-keyrings"
        self.primary_keyrings.mkdir(mode=0o700)
        field_keyring = self.root / "managed-fields.json"
        _write_keyring(field_keyring)
        operator_secret = self.root / "managed-operator.secret"
        grant_secret = self.root / "managed-grant.secret"
        for path in (operator_secret, grant_secret):
            path.touch(mode=0o600)
            path.write_bytes(secrets.token_bytes(32))
        config = json.loads(self.config_path.read_text())
        grant_file = {"managed_grant_secret_file": str(grant_secret.resolve())}
        data_storage = {
            "engine": "local",
            "local": {
                **grant_file,
                "primary_keyring_dir": str(self.primary_keyrings.resolve()),
                "managed_field_keyring": str(field_keyring.resolve()),
                "managed_operator_secret_file": str(operator_secret.resolve()),
            },
        }
        self.config_path.write_text(json.dumps({**config, "storage": data_storage}))
        self.pgwire_ports = self.port_reservations.reserve_many(3)
        self.metadata_configs = []
        for node_id, port in enumerate(self.pgwire_ports, start=1):
            path = self.root / f"pgwire-metadata-{node_id}.json"
            path.write_text(
                json.dumps(
                    {
                        **config,
                        "storage": {"engine": "local", "local": grant_file},
                        "pgwire": {
                            "enabled": True,
                            "bind_host": self.host,
                            "bind_port": port,
                        },
                    }
                )
            )
            self.metadata_configs.append(path)

    def _metadata_listener_ports(self, index):
        return (*super()._metadata_listener_ports(index), self.pgwire_ports[index])

    def _metadata_command(self, node_id):
        command = super()._metadata_command(node_id)
        command[command.index("--config") + 1] = str(self.metadata_configs[node_id - 1])
        return command

    def catalog_read(self, call: dict) -> dict | None:
        leader = self.metadata_leader_id_once(request_timeout_s=2)
        if leader is None:
            return None
        body = json.dumps(call).encode()
        expires = int(time.time()) + 60
        key = hmac.digest(
            os.environ["ANTFLY_SETTING_AUTHORITY_SECRET"].encode(),
            b"antfly/sql-setting-authority/key/v1",
            "sha256",
        )
        mac = hmac.digest(
            key,
            b"sql-setting-catalog-v1"
            + os.environ["ANTFLY_SETTING_AUTHORITY_ISSUER"].encode()
            + b"\0admin"
            + struct.pack("<q", expires)
            + hashlib.sha256(body).digest(),
            "sha256",
        ).hex()
        try:
            response = requests.post(
                self.metadata_admin_urls[leader - 1] + "/internal/v1/system-catalog",
                data=body,
                headers={
                    **internal_service_headers(),
                    "Content-Type": "application/json",
                    "x-antfly-setting-grant": f"v1:{expires}:{mac}",
                    "X-Antfly-Raft-Mutation-Remaining-Ms": "3000",
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                timeout=4,
            )
        except (requests.ConnectionError, requests.Timeout):
            return None
        if response.status_code in (409, 503, 504):
            return None
        response.raise_for_status()
        return response.json()


@pytest.fixture
@e2e_resource("antfly_process")
def managed_enrollment_cluster(request, tmp_path):
    pytest.importorskip("psycopg")
    binary = Path(
        resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    )
    if binary.name != "antfly" or not binary.exists():
        pytest.skip(f"managed enrollment e2e requires the antfly binary: {binary}")
    cluster = ManagedEnrollmentCluster(str(binary), root_parent=tmp_path)
    try:
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
        cluster.stop(test_failed=bool(report and report.failed))


@pytest.mark.parametrize(
    ("storage_mode", "failover"),
    [
        pytest.param("protected_document", False, id="document"),
        pytest.param("protected_document", True, id="document-leader-failover"),
        pytest.param("protected_relational", False, id="relational"),
    ],
)
def test_managed_enrollment_publishes_after_pgwire_client_disconnect(
    managed_enrollment_cluster,
    storage_mode,
    failover,
):
    psycopg = pytest.importorskip("psycopg")
    cluster = managed_enrollment_cluster
    primary_policy = secrets.token_hex(16)
    enrollment_id = secrets.token_hex(16)

    def connect(node_id):
        return psycopg.connect(
            host=cluster.host,
            port=cluster.pgwire_ports[node_id - 1],
            dbname="default",
            user="admin",
            password=AUTH_BOOTSTRAP_PASSWORD,
            autocommit=True,
            connect_timeout=10,
        )

    origin = cluster.metadata_stable_leader_id(timeout_s=30)
    assert origin is not None, cluster.debug_logs()

    # Crossing the four-range work page exercises the successor's sweep.
    ranges = 5 if failover else 1
    if failover:
        api = cluster.metadata_public_urls[origin - 1]
        response = requests.post(
            api + "/tablespaces/managed_enrollment",
            json={
                "placement_policy_json": json.dumps(
                    {"min_ranges": ranges, "desired_replica_count": 3}
                )
            },
            timeout=15,
        )
        response.raise_for_status()
        response = requests.put(
            api + "/databases/default/namespaces/public/tablespace",
            json={"tablespace_name": "managed_enrollment"},
            timeout=15,
        )
        response.raise_for_status()

    role_names = ("enrollment_reader", "enrollment_writer", "enrollment_clinician")
    role_ids = role_names
    columns = ""
    if storage_mode == "protected_relational":
        with connect(origin) as conn:
            for role in role_names:
                conn.execute(f"CREATE ROLE {role}")
        authorization = wait_until(
            lambda: cluster.catalog_read(
                {"sql_authorization_read": {"role_names": role_names}}
            ),
            timeout_s=30,
        )
        assert authorization, cluster.debug_logs()
        assert [role["name"] for role in authorization["roles"]] == list(role_names)
        role_ids = tuple(
            _binary_hex(role["instance"]) for role in authorization["roles"]
        )
        columns = "visits BIGINT NOT NULL, notes BYTEA NOT NULL"

    read_role, write_role, decrypt_role = role_ids
    grants = json.dumps(
        {
            "field": "notes",
            "read_role": read_role,
            "write_role": write_role,
            "decrypt_role": decrypt_role,
        }
    )
    sql = (
        f"CREATE TABLE enrolled_records ({columns}) WITH ("
        f"antfly.storage_mode='{storage_mode}', "
        f"antfly.managed_encryption='{grants}', "
        f"antfly.primary_key_policy='{primary_policy}', "
        f"antfly.enrollment_id='{enrollment_id}')"
    )
    enrollment_read = {
        "managed_table_enrollment_status": {
            "target": {"table": "enrolled_records"},
            "policy_id": list(bytes.fromhex(enrollment_id)),
        }
    }

    with connect(origin) as conn, pytest.raises(psycopg.Error) as pending:
        conn.execute(sql)
    assert pending.value.sqlstate == "55000", str(pending.value)
    receipt = json.loads(pending.value.diag.message_detail)
    assert receipt["state"] == "pending"
    assert receipt["idempotency_key"] == enrollment_id

    def status_in(state):
        return wait_until(
            lambda: cluster.catalog_read(enrollment_read),
            ready_when=lambda status: status is not None and status["state"] == state,
            timeout_s=120,
        )

    reserved = status_in("reserved")
    assert reserved, cluster.debug_logs()
    assert str(reserved["table_id"]) == receipt["table_id"]

    if failover:
        assert cluster.metadata_stable_leader_id(timeout_s=30) == origin
        old_leader = cluster.metadata_procs[origin - 1]
        old_leader.kill()
        old_leader.wait(timeout=10)
        successor = cluster.metadata_leader_id(timeout_s=30)
        assert successor is not None and successor != origin, cluster.debug_logs()
        assert status_in("reserved") == reserved, cluster.debug_logs()

    # The owner key becomes available with no SQL session connected. Only
    # metadata's background supervisor can advance this reservation.
    _write_keyring(cluster.primary_keyrings / f"{primary_policy}.json")
    published = status_in("published")
    assert published, cluster.debug_logs()
    assert published["table_id"] == reserved["table_id"]
    installation = _binary_hex(published["installation"])
    assert len(installation) == 64 and int(installation, 16) != 0

    if failover:
        assert cluster.metadata_leader_id(timeout_s=30) == successor
        with (
            connect(successor) as conn,
            pytest.raises(psycopg.errors.InsufficientPrivilege),
        ):
            conn.execute(sql)
        cluster.restart_crashed_node(metadata=True, index=origin - 1)
        assert status_in("published") == published, cluster.debug_logs()

    else:
        details = []
        with connect(origin) as conn:
            conn.add_notice_handler(
                lambda notice: details.append(notice.message_detail)
            )
            assert conn.execute(sql).statusmessage == "CREATE TABLE"
        receipts = [
            json.loads(detail)
            for detail in details
            if detail and detail.startswith("{")
        ]
        ready = next((item for item in receipts if item.get("state") == "ready"), None)
        assert ready is not None, details
        assert ready["table_id"] == receipt["table_id"]
        assert ready["managed_installation_digest"] == installation

    cluster.assert_processes_alive()
    for node_id in range(4, 7):
        primary_files = list(
            (cluster.root / f"data-{node_id}-replicas").glob(
                "managed-tables/group-*/primary.aflite"
            )
        )
        assert len(primary_files) == ranges, cluster.debug_logs()
        assert all(path.stat().st_size > 0 for path in primary_files)
