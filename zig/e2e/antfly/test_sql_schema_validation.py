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

"""Production runtime archives must share native schema publication authority."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    REPO_ROOT,
    StandaloneAntflyServer,
    resolve_binary_path,
)
from helpers import execute_distributed_sql, wait_until
from test_backup_restore import _replication_backends
from test_backup_restore import (
    three_by_three_backup_cluster as replicated_cluster_fixture,
)
from test_online_merge_recovery import wait_for_constraint_activation

three_by_three_backup_cluster = replicated_cluster_fixture


def _wait_validation(client, path, token, logs, *, failure=False):
    deadline = time.monotonic() + 45
    last_response = None
    last_progress = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(
                (
                    "Schema publication polling timed out",
                    token,
                    last_response,
                    last_progress,
                    logs(),
                )
            )
        # Re-read only the original receipt. Never repeat the ALTER on timeout.
        try:
            observed = client.get(
                path + "/schema/publication",
                headers={"X-Antfly-Schema-Validation-Token": token},
                timeout=min(10, remaining),
            )
        except (requests.ConnectionError, requests.Timeout):
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.1)
            continue
        last_response = observed.status_code
        if observed.status_code in (503, 504) and time.monotonic() < deadline:
            time.sleep(0.1)
            continue
        assert observed.status_code == 200, (
            observed.status_code,
            observed.text,
            logs(),
        )
        progress = observed.json()
        last_progress = progress
        assert progress["schema_validation_token"] == token
        if progress["state"] == "succeeded":
            assert not failure, progress
            assert (
                0
                < progress["owner_count"]
                == progress["ready"]
                == progress["installed"]
                == progress["released"]
            ), progress
            return progress
        if progress["state"] == "failed":
            assert failure and progress["failure"] == "not_null_violation", progress
            return progress
        assert progress["state"] in ("pending", "admission_unknown"), progress
        time.sleep(0.05)


def test_native_sql_validation_preserves_uuid_rows_through_failure_and_restart():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    assert Path(binary).is_file(), f"Build the production Antfly binary first: {binary}"
    original = next(
        entry["sql"]
        for entry in json.loads(
            (
                REPO_ROOT
                / "pkg/antfly-embedded/src/sql/fixtures/sql_parity_inventory.json"
            ).read_text()
        )["entries"]
        if entry["id"] == "sql-0744"
    )
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0)
    failed = True
    try:

        def sql(statement, expected_error=None):
            response = requests.post(
                server.api_url + "/sql", json={"statement": statement}, timeout=30
            )
            result = response.json()
            if response.status_code >= 400:
                assert expected_error is not None, (
                    statement,
                    response.status_code,
                    result,
                    server.debug_logs(),
                )
                assert result.get("code") == expected_error, (
                    result,
                    server.debug_logs(),
                )
                return None
            token = result.get("ddl_receipt", {}).get("schema_validation_token")
            if token:
                _wait_validation(
                    requests,
                    server.api_url + "/tables/usage_records",
                    token,
                    server.debug_logs,
                    failure=expected_error == "23502",
                )
                if expected_error == "23502":
                    return None
            assert expected_error is None, (statement, expected_error, result)
            return result

        sql(
            "CREATE TABLE usage_records(id UUID PRIMARY KEY DEFAULT uuidv7(),status TEXT DEFAULT 'open',status_upper TEXT GENERATED ALWAYS AS (upper(status)) STORED,amount NUMERIC CHECK(amount >= 0))"
        )
        sql(
            "INSERT INTO usage_records(id,status,amount) VALUES ('00000000-0000-0000-0000-000000000001',NULL,1),('00000000-0000-0000-0000-000000000002','open',2)"
        )
        read = "SELECT id::text,status,status_upper,amount::text FROM usage_records ORDER BY id"
        before = sql(read)["rows"]
        sql(original, "23502")
        assert sql(read)["rows"] == before
        sql(
            "UPDATE usage_records SET status='ready' WHERE id='00000000-0000-0000-0000-000000000001'"
        )
        repaired = sql(read)["rows"]
        first = sql(original)
        assert sql(read)["rows"] == repaired

        def schema_version():
            response = requests.get(
                server.api_url + "/tables/usage_records", timeout=10
            )
            assert response.status_code == 200, (response.status_code, response.text)
            return response.json()["schema"]["version"]

        committed_version = schema_version()
        assert committed_version == first["ddl_receipt"]["schema_version"]
        again = sql(original)
        assert again["command_tag"] == "ALTER TABLE"
        # A no-op need not create a new recovery receipt. Inspect the actual
        # public catalog epoch rather than assuming another job was admitted.
        assert schema_version() == committed_version
        # The generated UUID is materialized once and survives schema publication
        # and cold reopen; defaults/generated/CHECK/PK enforcement all remain live.
        inserted = sql(
            "INSERT INTO usage_records(amount) VALUES(3) RETURNING id::text,status,status_upper"
        )["rows"][0]
        assert inserted[0][14] == "7" and inserted[1:] == ["open", "OPEN"]
        sql("INSERT INTO usage_records(amount) VALUES(4)")
        sql("INSERT INTO usage_records(status,amount) VALUES(NULL,3)", "23502")
        sql("INSERT INTO usage_records(amount) VALUES(-1)", "23514")
        sql(
            "INSERT INTO usage_records(id) VALUES('00000000-0000-0000-0000-000000000001')",
            "23505",
        )
        committed = sql(read)["rows"]
        for _ in range(2):
            server.restart()
            assert sql(read)["rows"] == committed
            sql("INSERT INTO usage_records(status) VALUES(NULL)", "23502")
        sql("ALTER TABLE usage_records ALTER COLUMN status DROP NOT NULL")
        sql(
            "UPDATE usage_records SET status=NULL WHERE id='00000000-0000-0000-0000-000000000002'"
        )
        nullable = sql(read)["rows"]
        sql(original, "23502")
        assert sql(read)["rows"] == nullable
        failed = False
    finally:
        server.stop(test_failed=failed)


@_replication_backends(enroll_store_roots=True)
def test_distributed_sql_validation_receipts_survive_cold_majorities(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer, reader, observer = cluster.data_api_urls
    table = "usage_records"
    statement = "ALTER TABLE usage_records ALTER COLUMN status SET NOT NULL"
    scoped = "/databases/default/namespaces/public/tables/usage_records"
    with requests.Session() as session:

        def sql(origin, query):
            return execute_distributed_sql(cluster, session, origin, query)

        def validate(*, allowed_error_code=None):
            # Both attempts scan the current rows before admission. Only
            # retry an explicit idle precommit read failure without a receipt.
            return execute_distributed_sql(
                cluster,
                session,
                reader,
                statement,
                retry_precommit_read=True,
                allowed_error_code=allowed_error_code,
            )

        created = sql(
            writer, "CREATE TABLE usage_records(id BIGINT PRIMARY KEY, status TEXT)"
        )
        cluster.table_ids[table] = int(created["ddl_receipt"]["table_id"])
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        if cluster.backend == "raft":
            for group in topology[1]:
                cluster.wait_for_group_leader(group)
        wait_for_constraint_activation(cluster, session, table)
        sql(writer, "INSERT INTO usage_records VALUES (1,NULL),(2,'open')")
        read = "SELECT status FROM usage_records ORDER BY id"
        before = sql(reader, read)["rows"]
        assert before == [[None], ["open"]]
        validation = validate(allowed_error_code="23502")
        if validation.get("code") != "23502":
            rejected = validation["ddl_receipt"]["schema_validation_token"]
            _wait_validation(
                session, observer + scoped, rejected, cluster.debug_logs, failure=True
            )
        assert sql(observer, read)["rows"] == before
        sql(writer, "UPDATE usage_records SET status='ready' WHERE id=1")
        accepted = validate()["ddl_receipt"]
        token = accepted["schema_validation_token"]
        progress = _wait_validation(
            session, observer + scoped, token, cluster.debug_logs
        )
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        restored = _wait_validation(
            session, reader + "/tables/usage_records", token, cluster.debug_logs
        )
        assert restored["owner_count"] == progress["owner_count"]
        invalid = session.post(
            observer + "/sql",
            json={"statement": "INSERT INTO usage_records VALUES (3,NULL)"},
            timeout=30,
        )
        assert not invalid.ok and invalid.json().get("code") == "23502", invalid.text
        assert sql(reader, read)["rows"] == [["ready"], ["open"]]
