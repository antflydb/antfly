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

"""System catalog identity, placement, and qualified restore regressions."""

import hashlib
import json
import os
import shutil
import signal
import subprocess
import tempfile
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote, urljoin

import pytest
import requests
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    E2E_BACKUP_CONNECTION,
    internal_service_headers,
    setting_authority_header,
)
from helpers import execute_distributed_sql as _execute_distributed_sql
from helpers import (
    precommit_batch_retry_delay,
    read_committed_document,
    retryable_precommit_read,
    wait_for_ddl_restore,
    wait_until,
)
from test_backup_restore import (
    _create_cluster_table_when_admitted,
    _is_metadata_not_leader_response,
    _lifecycle_catalog_reads,
    _native_relation_boot,
    _quepaxa_backend,
    _replication_backends,
    _seed_cluster_docs_when_writable,
    _wait_for_terminal_restore_job,
    both_replication_backends,
)
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture
from test_cdc import pg_cdc_source as _pg_cdc_source
from test_online_merge_recovery import wait_for_constraint_activation
from test_relational_integrity_recovery import policy_credentials as _policy_credentials

three_by_three_backup_cluster = _cluster_fixture
policy_credentials = _policy_credentials
pg_cdc_source = _pg_cdc_source


def _committed_sql_catalog_receipt(cluster, session, origin, token):
    observations = Counter()
    deadline = time.monotonic() + 45

    def outcome():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        try:
            response = session.post(
                origin + "/sql/operations/status",
                json={"recovery_token": token},
                timeout=min(5, remaining),
            )
        except requests.Timeout:
            # An interrupted status response permits another lookup of
            # this exact operation. Never send the SQL statement again.
            observations["timeout"] += 1
            return None
        if response.status_code in (404, 503, 504):
            observations[response.status_code] += 1
            return None
        response.raise_for_status()
        result = response.json()
        observations[result["state"]] += 1
        assert result["state"] != "rejected", result
        return result if result["state"] == "committed" else None

    result = wait_until(outcome, timeout_s=deadline - time.monotonic())
    if not result:
        raise AssertionError(
            f"catalog receipt observations {dict(observations)}\n{cluster.debug_logs()}"
        )
    return result


def test_catalog_receipt_lookup_keeps_token_and_deadline_after_lost_reply(monkeypatch):
    now = 0.0
    lookups = []
    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(time, "sleep", lambda seconds: None)

    class Session:
        @staticmethod
        def post(url, *, json, timeout):
            nonlocal now
            assert url == "http://observer/sql/operations/status"
            assert json == {"recovery_token": "original"}
            lookups.append(timeout)
            if len(lookups) <= 9:
                now += 5 if len(lookups) < 9 else 4
                raise requests.ReadTimeout()
            response = requests.Response()
            response.status_code = 200
            response._content = b'{"state":"committed","name":"retirement_phase"}'
            return response

    receipt = _committed_sql_catalog_receipt(
        None, Session(), "http://observer", "original"
    )
    assert receipt == {"state": "committed", "name": "retirement_phase"}
    assert lookups == [5] * 9 + [1]


@both_replication_backends
def test_distributed_catalog_renames_preserve_table_identity(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    db = f"catalog_{uuid.uuid4().hex[:12]}"
    database = f"/databases/{db}"
    namespace = f"{database}/namespaces/serving"
    source = f"{namespace}/tables/events"
    renamed_database = f"{database}_renamed"
    renamed_namespace = f"{renamed_database}/namespaces/reports"
    target = f"{renamed_namespace}/tables/archive"
    writer = cluster.data_api_urls[0]
    rows = {"0:event": {"title": "hello"}, "z:event": {"title": "world"}}

    with requests.Session() as session:

        def post(path, body):
            response = session.post(writer + path, json=body, timeout=15)
            assert response.ok, (
                f"{path}: {response.status_code} {response.text}\n{cluster.debug_logs()}"
            )
            return response

        database_id = post(database, {}).json()["database_id"]
        namespace_id = post(namespace, {}).json()["namespace_id"]
        created = _create_cluster_table_when_admitted(
            cluster, session, "events", {"num_shards": 2}, namespace_path=namespace
        )
        assert len(created["shards"]) == 2

        def write_row(path, key, row):
            deadline = time.monotonic() + 30
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    pytest.fail(
                        f"Batch admission deadline expired for {key}\n{cluster.debug_logs()}"
                    )
                # Never send an anonymous write again after a transport failure
                # or an ambiguous reply. Only retry proven non-admission.
                response = session.post(
                    writer + path + "/batch",
                    json={"inserts": {key: row}, "sync_level": "full_index"},
                    timeout=min(10, remaining),
                )
                if response.ok:
                    return
                delay = precommit_batch_retry_delay(response)
                if (
                    response.status_code == 503
                    and response.text.strip() == "write unavailable"
                ):
                    delay = 0.25
                if delay is None or delay >= deadline - time.monotonic():
                    break
                time.sleep(delay)
            pytest.fail(
                f"{response.status_code} {response.text}\n{cluster.debug_logs()}"
            )

        for key, row in rows.items():
            write_row(source, key, row)
        post(source + "/rename", {"name": "logs"})
        for statement in (
            "ALTER TABLE serving.logs RENAME TO archive",
            f"COMMENT ON DATABASE {db} IS 'catalog database'",
            "COMMENT ON SCHEMA serving IS 'catalog namespace'",
        ):
            sql = post("/sql", {"database": db, "statement": statement})
            assert sql.status_code == 200, sql.text
        post(namespace + "/rename", {"name": "reports"})
        post(database + "/rename", {"name": db + "_renamed"})

        def get(base, path, **kwargs):
            try:
                return session.get(base + path, timeout=5, **kwargs)
            except (requests.ConnectionError, requests.Timeout):
                return None

        def renamed_row_visible(base):
            table = get(base, target)
            if table is None or table.status_code in (404, 503):
                return False
            table.raise_for_status()
            current = table.json()
            assert current["table_id"] == created["table_id"]
            assert {
                group: shard["byte_range"] for group, shard in current["shards"].items()
            } == {
                group: shard["byte_range"] for group, shard in created["shards"].items()
            }
            for key, row in rows.items():
                document = get(
                    base,
                    target + f"/documents/{key}",
                    params={"consistency": "read_index"},
                )
                if document is None or document.status_code in (404, 503):
                    return False
                document.raise_for_status()
                assert document.json() == row
            old = get(base, source)
            return old is not None and old.status_code == 404

        assert wait_until(lambda: renamed_row_visible(writer), timeout_s=30), (
            cluster.debug_logs()
        )
        for metadata, processes in (
            (True, cluster.metadata_procs),
            (False, cluster.data_procs),
        ):
            for process in processes[:2]:
                process.kill()
            for index, process in enumerate(processes[:2]):
                process.wait(timeout=10)
                cluster.restart_crashed_node(metadata=metadata, index=index)

        # Require the restarted replicas to serve after losing the warm voters.
        for process in (cluster.metadata_procs[2], cluster.data_procs[2]):
            process.kill()
            process.wait(timeout=10)
        for base in cluster.data_api_urls[:2]:
            assert wait_until(
                lambda base=base: renamed_row_visible(base), timeout_s=30
            ), cluster.debug_logs()
            database_status = session.get(base + renamed_database, timeout=5)
            database_status.raise_for_status()
            assert database_status.json()["database_id"] == database_id
            assert database_status.json()["description"] == "catalog database"
            namespaces = session.get(base + renamed_database + "/namespaces", timeout=5)
            namespaces.raise_for_status()
            reports = next(
                entry for entry in namespaces.json() if entry["name"] == "reports"
            )
            assert reports["namespace_id"] == namespace_id
            assert reports["description"] == "catalog namespace"
        queried = post(
            target + "/query", {"full_text_search": {"match_all": {}}, "limit": 10}
        ).json()
        result = queried["responses"][0]
        assert result["table"] == f"{db}_renamed.reports.archive"
        assert {hit["_id"] for hit in result["hits"]["hits"]} == rows.keys()
        rows["0:event"] = {"title": "after rename"}
        write_row(target, "0:event", rows["0:event"])
        assert wait_until(
            lambda: renamed_row_visible(cluster.data_api_urls[1]), timeout_s=30
        ), cluster.debug_logs()


@both_replication_backends
def test_distributed_graph_and_saved_source_survive_cold_catalog(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer, reader = cluster.data_api_urls[:2]
    graph_path = "/graphs/catalog_graph"
    source_path = "/sources/catalog_source"
    table = "catalog_graph_rows"
    archive = "catalog_archive_rows"
    source = {"union": [{"table": table}, {"table": archive}]}
    definition = {"labels": [{"name": "Document", "table": table}], "relationships": []}
    replacement = {"labels": [{"name": "Article", "table": table}], "relationships": []}

    with requests.Session() as session:

        def call(origin, method, path, body=None, *, accepted):
            response = session.request(method, origin + path, json=body, timeout=20)
            assert response.status_code in accepted, (
                f"{method} {path}: {response.status_code} {response.text}\n"
                f"{cluster.debug_logs()}"
            )
            return response.json() if response.content else None

        for name in (table, archive):
            _create_cluster_table_when_admitted(
                cluster, session, name, {"num_shards": 1}
            )
        call(writer, "POST", graph_path, definition, accepted=(201,))
        original = call(reader, "GET", graph_path, accepted=(200,))
        assert original["revision"] == "1"
        saved = call(writer, "POST", source_path, {"source": source}, accepted=(201,))
        assert saved["source"] == source
        update = {"expected_revision": original["revision"], "definition": replacement}
        updated = call(writer, "PUT", graph_path, update, accepted=(200,))
        assert updated["graph_id"] == original["graph_id"]
        assert updated["revision"] == "2"
        assert call(reader, "PUT", graph_path, update, accepted=(409,))["code"] == (
            "CatalogGenerationChanged"
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=60,
        )
        assert topology, cluster.debug_logs()
        if cluster.backend == "raft":
            cluster.wait_for_group_leader(next(iter(topology[1])))
        call(
            writer,
            "POST",
            f"/tables/{table}/batch",
            {"inserts": {"shared:one": {"title": "preserved"}}},
            accepted=(200, 201),
        )

        for process in cluster.metadata_procs[:2]:
            process.kill()
        for index, process in enumerate(cluster.metadata_procs[:2]):
            process.wait(timeout=10)
            cluster.restart_crashed_node(metadata=True, index=index)
        cluster.metadata_procs[2].kill()
        cluster.metadata_procs[2].wait(timeout=10)

        recovered = call(reader, "GET", graph_path, accepted=(200,))
        assert recovered["graph_id"] == original["graph_id"]
        assert recovered["revision"] == "2"
        assert recovered["definition"]["labels"] == replacement["labels"]
        assert call(reader, "GET", source_path, accepted=(200,)) == saved

        def listed(origin, collection, key, resource):
            return [
                row
                for row in call(origin, "GET", collection, accepted=(200,))
                if row[key] == resource[key]
            ]

        assert listed(reader, "/graphs", "graph_id", original) == [recovered]
        assert listed(reader, "/sources", "source_id", saved) == [saved]
        queried = call(
            reader,
            "POST",
            graph_path + "/query",
            {"query": "MATCH (n:Article) RETURN n.title"},
            accepted=(200,),
        )
        assert queried["rows"] == [[{"type": "string", "value": "preserved"}]]
        call(reader, "DELETE", graph_path, accepted=(204,))
        call(reader, "DELETE", source_path, accepted=(204,))
        call(writer, "GET", graph_path, accepted=(404,))
        call(writer, "GET", source_path, accepted=(404,))
        assert not listed(writer, "/graphs", "graph_id", original)
        assert not listed(writer, "/sources", "source_id", saved)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [_quepaxa_backend()], indirect=True
)
def test_sql_cast_requires_all_voters_without_quorum_activation(
    three_by_three_backup_cluster,
):
    # The absence of a user-defined cast also needs a capability proof.
    # An ordinary majority cannot substitute for the missing voter's proof.
    cluster = three_by_three_backup_cluster
    with requests.Session() as session:

        def cast():
            return session.post(
                cluster.data_api_urls[1] + "/sql",
                json={"statement": """SELECT ('{"kind":"custom"}'::jsonb)::text"""},
                timeout=20,
            )

        def converted():
            response = cast()
            assert response.status_code == 200, response.text
            assert json.loads(response.json()["rows"][0][0]) == {"kind": "custom"}

        converted()
        cluster.restart_cold_majority(metadata=True)
        denied = cast()
        assert denied.status_code == 503, denied.text
        result = denied.json()
        assert result["code"] == "53300" and result["retryable"] is True
        assert "rows" not in result
        cluster.restart_crashed_node(metadata=True, index=0)
        converted()
        cluster.assert_processes_alive()


# Both workloads resolve SQL routines while one catalog voter stays offline.
_cold_routine_backends = pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param({"backend": "raft"}, id="raft"),
        _quepaxa_backend(quorum_ranked_sql=True),
    ],
    indirect=True,
)


@_cold_routine_backends
def test_distributed_sql_type_catalog_survives_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer = cluster.data_api_urls[0]
    with requests.Session() as session:

        def sql(origin, statement):
            response = session.post(
                origin + "/sql", json={"statement": statement}, timeout=20
            )
            assert response.ok, (
                f"{statement}: {response.status_code} {response.text}\n"
                f"{cluster.debug_logs()}"
            )
            return response.json()

        def committed_receipt(origin, token):
            return _committed_sql_catalog_receipt(cluster, session, origin, token)

        def created_identity(origin, token):
            receipt = committed_receipt(origin, token)
            return (
                receipt["object_id"],
                receipt.get("generation"),
                receipt["catalog_revision"],
            )

        def ddl(origin, statement):
            return sql(origin, statement)["catalog_receipt"]["recovery_token"]

        create_cast = (
            "CREATE CAST (jsonb AS text) WITH FUNCTION type_catalog_jsonb_text(jsonb) "
            "AS ASSIGNMENT"
        )
        receipts = {}
        for statement in (
            "CREATE TYPE task_phase AS ENUM ('queued','done')",
            "CREATE DOMAIN task_label AS text DEFAULT 'queued' NOT NULL",
            (
                "CREATE FUNCTION type_catalog_jsonb_text(jsonb) RETURNS text "
                "LANGUAGE sql AS $$SELECT coalesce($1->>'kind','unlabeled')$$"
            ),
            create_cast,
        ):
            token = ddl(writer, statement)
            receipts[token] = created_identity(writer, token)

        def observe(origin):
            result = sql(
                origin,
                """SELECT 'done'::task_phase AS phase, 'label'::task_label AS label,
                   ('{"kind":"custom"}'::jsonb)::text AS converted""",
            )
            assert result["rows"] == [["done", "label", "custom"]], result
            return tuple(
                (
                    result["columns"][index]["named_type"]["id"],
                    result["columns"][index]["named_type"]["generation"],
                )
                for index in range(2)
            )

        original = observe(writer)
        assert original[0][0] != original[1][0]
        cluster.restart_cold_majority(metadata=True)
        for origin in cluster.data_api_urls[1:]:
            assert observe(origin) == original
            for token, receipt in receipts.items():
                assert created_identity(origin, token) == receipt

        origin = cluster.data_api_urls[2]
        token = ddl(origin, "ALTER TYPE task_phase ADD VALUE 'verified'")
        committed_receipt(cluster.data_api_urls[1], token)
        assert sql(origin, "SELECT 'verified'::task_phase")["rows"] == [["verified"]]

        token = ddl(origin, "DROP CAST (jsonb AS text)")
        committed_receipt(cluster.data_api_urls[1], token)
        result = sql(
            cluster.data_api_urls[1], """SELECT ('{"kind":"custom"}'::jsonb)::text"""
        )
        assert json.loads(result["rows"][0][0]) == {"kind": "custom"}, result
        # Resolve old receipts after changing a type and reusing the exact
        # cast name. The current definition cannot identify the command that
        # returned a particular recovery token.
        fresh = ddl(origin, create_cast)
        recreated = created_identity(cluster.data_api_urls[1], fresh)
        assert fresh not in receipts and recreated not in receipts.values()
        for saved, original_receipt in receipts.items():
            assert created_identity(cluster.data_api_urls[1], saved) == original_receipt
        assert cluster.metadata_procs[0].poll() is not None


@_replication_backends(auth_enabled=True)
@pytest.mark.parametrize(
    "foreign_key", [False, True], ids=["independent", "foreign-key"]
)
def test_distributed_sql_type_cascade_preserves_rows_and_identity_sequence(
    three_by_three_backup_cluster,
    foreign_key,
):
    cluster = three_by_three_backup_cluster
    writer, observer, _ = cluster.data_api_urls

    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def sql(origin, statement):
            return _execute_distributed_sql(cluster, session, origin, statement)

        sql(writer, "CREATE TYPE retirement_phase AS ENUM ('queued','done')")
        child_constraint = (
            "REFERENCES retirement_parent(phase)" if foreign_key else "UNIQUE"
        )
        for name, definition in (
            (
                "retirement_parent",
                (
                    "id BIGINT PRIMARY KEY, phase retirement_phase UNIQUE, "
                    "payload TEXT, seq BIGINT GENERATED ALWAYS AS IDENTITY"
                ),
            ),
            (
                "retirement_child",
                f"id BIGINT PRIMARY KEY, phase retirement_phase {child_constraint}, payload TEXT",
            ),
        ):
            created = sql(writer, f"CREATE TABLE {name} ({definition})")
            cluster.table_ids[name] = int(created["ddl_receipt"]["table_id"])
            topology = wait_until(
                lambda name=name: cluster.fully_replicated_topology(
                    name, shard_count=1
                ),
                timeout_s=90,
            )
            assert topology, cluster.debug_logs()
            if cluster.backend == "raft":
                for group in sorted(topology[1]):
                    cluster.wait_for_group_leader(group)
            if foreign_key and name == "retirement_child":
                wait_for_constraint_activation(cluster, session, name)
            sql(
                writer,
                f"INSERT INTO {name}(id,phase,payload) VALUES (1,'queued','retained')",
            )

        if foreign_key:
            rejected = session.post(
                writer + "/sql",
                json={
                    "statement": "INSERT INTO retirement_child(id,phase,payload) "
                    "VALUES (2,'done','orphan')"
                },
                timeout=20,
            )
            assert rejected.json().get("code") == "23503", rejected.text

        def coordinator():
            if cluster.backend == "quepaxa":
                return cluster.quepaxa_metadata_work_owner_once()
            leader = cluster.metadata_leader_id_once(request_timeout_s=1)
            return None if leader is None else leader - 1

        owner = wait_until(
            coordinator, timeout_s=45, ready_when=lambda index: index is not None
        )
        assert owner is not None, cluster.debug_logs()
        result = sql(
            cluster.metadata_public_urls[owner], "DROP TYPE retirement_phase CASCADE"
        )
        receipt = result["catalog_receipt"]
        token = receipt["recovery_token"]
        committed = _committed_sql_catalog_receipt(cluster, session, observer, token)
        assert committed["name"] == "retirement_phase", committed

        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        assert (
            _committed_sql_catalog_receipt(cluster, session, observer, token)
            == committed
        )
        for name, columns, row in (
            ("retirement_parent", ["id", "payload", "seq"], ["1", "retained", "1"]),
            ("retirement_child", ["id", "payload"], ["1", "retained"]),
        ):
            rows = _execute_distributed_sql(
                cluster,
                session,
                observer,
                f"SELECT * FROM {name}",
                restart_read_snapshot=True,
            )
            assert [column["name"] for column in rows["columns"]] == columns, rows
            assert rows["rows"] == [row], rows

        # nextval has effects even in a SELECT. Issue it exactly once and
        # verify the recovered counter before any retryable insert can use it.
        def next_identity():
            response = session.post(
                observer + "/sql",
                json={"statement": "SELECT nextval('retirement_parent_seq_seq')"},
                timeout=20,
            )
            assert response.ok, response.text
            return int(response.json()["rows"][0][0])

        assert next_identity() == 2
        attempts = 0

        def insert_once():
            nonlocal attempts
            attempts += 1
            response = session.post(
                observer + "/sql",
                json={
                    "statement": "INSERT INTO retirement_parent(id,payload) VALUES (2,'new') RETURNING seq"
                },
                timeout=20,
            )
            if response.status_code == 503 and retryable_precommit_read(
                response.json()
            ):
                return None
            assert response.ok, response.text
            return int(response.json()["rows"][0][0])

        # An aborted statement can consume its one nontransactional value.
        assigned = wait_until(
            insert_once, timeout_s=30, ready_when=lambda value: value is not None
        )
        assert assigned is not None and 3 <= assigned <= 2 + attempts, (
            assigned,
            attempts,
        )
        rows = _execute_distributed_sql(
            cluster,
            session,
            observer,
            "SELECT id, seq FROM retirement_parent ORDER BY id",
            restart_read_snapshot=True,
        )
        assert rows["rows"] == [["1", "1"], ["2", str(assigned)]], rows
        assert next_identity() == assigned + 1


@_replication_backends(auth_enabled=True)
def test_credential_filtered_documents_survive_cold_owners(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "filtered_docs"
    path = f"/tables/{table}/documents/"
    user = f"{cluster.data_urls[0]}/auth/v1/users/scoped_reader"
    password = uuid.uuid4().hex
    with requests.Session() as admin, requests.Session() as reader:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        reader.auth = ("scoped_reader", password)
        _create_cluster_table_when_admitted(cluster, admin, table, {"num_shards": 1})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        docs = {
            key: {"tenant": key, "title": f"{key} only"} for key in ("east", "west")
        }
        _seed_cluster_docs_when_writable(cluster, admin, table, docs)
        created = admin.post(
            user,
            json={
                "password": password,
                "initial_policies": [
                    {"resource": table, "resource_type": "table", "type": "read"}
                ],
            },
            timeout=10,
        )
        assert created.ok, created.text

        def grant(tenant):
            response = admin.put(
                f"{user}/row-filters/{table}",
                json={"term": {"tenant": tenant}},
                timeout=10,
            )
            assert response.ok, response.text

        def lookup(key, expected_status):
            def read():
                response = reader.get(
                    cluster.data_api_urls[0] + path + key,
                    params={"consistency": "read_index", "fields": "title"},
                    timeout=30,
                )
                if response.status_code == 503:
                    return None
                assert response.status_code == expected_status, response.text
                return response

            response = wait_until(
                read, timeout_s=40, ready_when=lambda r: r is not None
            )
            assert response is not None, cluster.debug_logs()
            return response

        def check(visible, hidden):
            assert docs[hidden]["title"] not in lookup(hidden, 404).text
            assert lookup(visible, 200).json() == {"title": docs[visible]["title"]}

        grant("east")
        check("east", "west")
        grant("west")
        check("west", "east")
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False, voters=(0, 2))
        check("west", "east")


@_replication_backends(auth_enabled=True)
def test_distributed_sql_role_grants_and_revocation_survive_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    origin = cluster.data_api_urls[0]
    username = "catalog_reader"
    password = uuid.uuid4().hex
    with requests.Session() as admin, requests.Session() as reader:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        reader.auth = (username, password)
        created = admin.post(
            f"{cluster.data_urls[0]}/auth/v1/users/{username}",
            json={
                "password": password,
                "initial_policies": [
                    {"resource": "*", "resource_type": "namespace", "type": "read"}
                ],
            },
            timeout=10,
        )
        assert created.ok, (created.status_code, created.text, cluster.debug_logs())

        def sql(session, statement):
            return session.post(
                origin + "/sql", json={"statement": statement}, timeout=20
            )

        def execute(statement):
            return _execute_distributed_sql(cluster, admin, origin, statement)

        def submit(statement):
            receipt = execute(statement)["catalog_receipt"]
            assert receipt["kind"] == "authorization", receipt
            token = receipt["recovery_token"]
            return token, _committed_sql_catalog_receipt(cluster, admin, origin, token)

        def assert_denied():
            response = sql(reader, "SELECT amount FROM acl_rows WHERE id = 1")
            assert response.status_code == 403, (response.status_code, response.text)
            assert response.json()["code"] == "42501", response.text

        def assert_granted():
            response = sql(reader, "SELECT amount FROM acl_rows WHERE id = 1")
            assert response.ok, (
                response.status_code,
                response.text,
                cluster.debug_logs(),
            )
            assert response.json()["rows"] == [["17"]], response.text

        table = execute("CREATE TABLE acl_rows (id BIGINT PRIMARY KEY, amount BIGINT)")
        cluster.table_ids["acl_rows"] = int(table["ddl_receipt"]["table_id"])
        topology = wait_until(
            lambda: cluster.fully_replicated_topology("acl_rows", shard_count=1),
            timeout_s=90,
        )
        assert topology is not None, cluster.debug_logs()
        if cluster.backend == "raft":
            for group in sorted(topology[1]):
                cluster.wait_for_group_leader(group)
        execute("INSERT INTO acl_rows VALUES (1,17)")
        assert_denied()

        receipts = dict(
            submit(statement)
            for statement in (
                "CREATE ROLE acl_select",
                "GRANT SELECT ON acl_rows TO acl_select",
                f"GRANT acl_select TO {username}",
            )
        )
        assert_granted()

        cluster.restart_cold_majority(metadata=True)
        assert_granted()
        for token, receipt in receipts.items():
            assert (
                _committed_sql_catalog_receipt(cluster, admin, origin, token) == receipt
            )
        foreign = reader.post(
            origin + "/sql/operations/status",
            json={"recovery_token": next(iter(receipts))},
            timeout=10,
        )
        assert foreign.status_code == 403, (foreign.status_code, foreign.text)

        token, revocation = submit(f"REVOKE acl_select FROM {username}")
        assert_denied()
        cluster.restart_cold_majority(metadata=True)
        assert_denied()
        assert (
            _committed_sql_catalog_receipt(cluster, admin, origin, token) == revocation
        )
        assert cluster.metadata_procs[0].poll() is not None


def _wait_for_native_index(cluster, session, origins, table_path, name, kind):
    def read_index(origin, name):
        try:
            response = session.get(f"{origin}{table_path}/indexes/{name}", timeout=5)
        except (requests.ConnectionError, requests.Timeout):
            return None
        if response.status_code in (404, 409, 503, 504):
            return None
        response.raise_for_status()
        return response.json()

    latest = {}

    def completed():
        for origin in origins:
            details = read_index(origin, name)
            if details is None:
                continue
            assert details["config"]["type"] == kind, details
            status = details.get("status") or {}
            complete = (status.get("milestones") or {}).get("complete", {})
            latest[origin] = {
                "complete": complete,
                "backfill_state": status.get("backfill_state"),
                "target_revision": status.get("target_revision"),
                "published_revision": status.get("published_revision"),
            }
            if complete.get("reached"):
                assert not status.get("error"), status
                assert not complete.get("blockers"), status
                return status
        return None

    assert wait_until(completed, timeout_s=45), (
        name,
        latest,
        cluster.debug_logs(),
    )


def _expect_native_text(
    cluster, session, origin, table_path, text_index, field, word, expected
):
    def search():
        try:
            response = session.post(
                origin + table_path + "/query",
                json={
                    "full_text_index": text_index,
                    "full_text_search": {"match": word, "field": field},
                    "fields": [field.split(".")[0]],
                    "limit": 5,
                },
                timeout=5,
            )
        except (requests.ConnectionError, requests.Timeout):
            # A missing read response supplies no evidence about
            # visibility. Keep polling within the original budget.
            return None
        if response.status_code in (404, 409, 503, 504):
            return None
        response.raise_for_status()
        hits = response.json()["responses"][0]["hits"]
        return hits if hits["total"]["value"] else None

    hits = wait_until(search, timeout_s=30)
    assert hits, cluster.debug_logs()
    assert hits["total"]["value"] == 1, hits
    (hit,) = hits["hits"]
    value = hit["_source"]
    for key in field.split("."):
        value = value[key]
    assert value == expected, hits


@both_replication_backends
def test_distributed_sql_document_index_update_survives_cold_majority(
    three_by_three_backup_cluster,
):
    """SQL document updates carry a schema fence even without a row policy."""
    cluster = three_by_three_backup_cluster
    writer, reader, observer = cluster.data_api_urls
    table = "sql_index_docs"
    table_path = f"/tables/{table}"
    index = "sql_index_state"
    schema = {
        "storage_mode": "document",
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "metadata": {
                            "type": "object",
                            "properties": {
                                "state": {
                                    "type": "keyword",
                                    "x-antfly-column-name": "status",
                                }
                            },
                        },
                    },
                    "additionalProperties": True,
                }
            }
        },
    }

    with requests.Session() as session:

        def expect_state(origin, word, value):
            _expect_native_text(
                cluster,
                session,
                origin,
                table_path,
                index,
                "metadata.state",
                word,
                value,
            )
            rows = _execute_distributed_sql(
                cluster,
                session,
                origin,
                f"SELECT _id, status FROM {table} WHERE _id='doc-a'",
                retry_precommit_read=True,
            )
            assert rows["rows"] == [["doc-a", value]], rows

        _create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "schema": schema}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        _seed_cluster_docs_when_writable(
            cluster,
            session,
            table,
            {"doc-a": {"metadata": {"state": "Pending Changes"}}},
            sync_level="full_text",
        )
        created = _execute_distributed_sql(
            cluster,
            session,
            writer,
            f"CREATE INDEX {index} ON {table} USING antfly_full_text(status)",
        )
        token = created["catalog_receipt"]["recovery_token"]
        receipt = _committed_sql_catalog_receipt(cluster, session, reader, token)
        _wait_for_native_index(
            cluster, session, (reader, observer), table_path, index, "full_text"
        )
        expect_state(reader, "changes", "Pending Changes")
        updated = _execute_distributed_sql(
            cluster,
            session,
            writer,
            f"UPDATE {table} SET status='Ready Again' WHERE _id='doc-a'",
        )
        assert updated["rows_affected"] == 1, updated
        expect_state(observer, "ready", "Ready Again")

        def expect_row(origin, key, expected):
            result = _execute_distributed_sql(
                cluster,
                session,
                origin,
                f"SELECT status FROM {table} WHERE _id='{key}'",
                retry_precommit_read=True,
            )
            assert result["rows"] == expected, result

        inserted = _execute_distributed_sql(
            cluster,
            session,
            writer,
            f"INSERT INTO {table} (_id, status) VALUES ('doc-b', 'Pending Removal')",
        )
        assert inserted["rows_affected"] == 1, inserted
        duplicate = _execute_distributed_sql(
            cluster,
            session,
            reader,
            f"INSERT INTO {table} (_id, status) VALUES ('doc-b', 'Rejected')",
            allowed_error_code="23505",
        )
        assert duplicate.get("code") == "23505", duplicate
        expect_row(observer, "doc-b", [["Pending Removal"]])
        deleted = _execute_distributed_sql(
            cluster, session, observer, f"DELETE FROM {table} WHERE _id='doc-b'"
        )
        assert deleted["rows_affected"] == 1, deleted
        expect_row(reader, "doc-b", [])

        # Two gateways can both observe an absent key before either prepares.
        # The loser may hit a serialization conflict or see the winning row.
        ready = threading.Barrier(2, timeout=10)

        def contend(origin, value):
            statement = f"INSERT INTO {table} (_id, status) VALUES ('doc-c', '{value}')"
            ready.wait()
            reply = requests.post(
                origin + "/sql", json={"statement": statement}, timeout=30
            )
            return value, reply.status_code, reply.json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            left = pool.submit(contend, writer, "Left")
            right = pool.submit(contend, reader, "Right")
            replies = [left.result(), right.result()]
        winners = [value for value, status, _ in replies if status == 200]
        assert len(winners) == 1, replies
        (winner,) = winners
        for _, status, body in replies:
            if status == 200:
                assert body["rows_affected"] == 1, replies
            elif body.get("code") == "40001":
                assert status == 409 and body.get("retryable") is True, replies
            else:
                assert status == 400 and body.get("code") == "23505", replies
        expect_row(observer, "doc-c", [[winner]])
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        assert (
            _committed_sql_catalog_receipt(cluster, session, observer, token) == receipt
        )
        _wait_for_native_index(
            cluster, session, (reader, observer), table_path, index, "full_text"
        )
        expect_state(reader, "ready", "Ready Again")
        expect_row(observer, "doc-b", [])
        expect_row(reader, "doc-c", [[winner]])
        assert cluster.metadata_procs[0].poll() is not None
        assert cluster.data_procs[0].poll() is not None


@both_replication_backends
def test_distributed_sql_native_indexes_survive_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer, reader, observer = cluster.data_api_urls
    table_path = "/tables/sql_index_rows"
    text_index = "sql_index_title"
    gin_index = "sql_index_details"

    with requests.Session() as session:

        def sql(origin, statement):
            return _execute_distributed_sql(cluster, session, origin, statement)

        def ddl(origin, statement):
            result = sql(origin, statement)
            token = result["catalog_receipt"]["recovery_token"]
            return token, _committed_sql_catalog_receipt(
                cluster, session, origin, token
            )

        def wait_for_backfill(origins, name, kind):
            _wait_for_native_index(cluster, session, origins, table_path, name, kind)

        def expect_text(origin, word, title):
            _expect_native_text(
                cluster, session, origin, table_path, text_index, "title", word, title
            )

        created = sql(
            writer,
            "CREATE TABLE sql_index_rows (id BIGINT PRIMARY KEY, title TEXT, details JSONB)",
        )
        cluster.table_ids["sql_index_rows"] = int(created["ddl_receipt"]["table_id"])
        topology = wait_until(
            lambda: cluster.fully_replicated_topology("sql_index_rows", shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        if cluster.backend == "raft":
            for group in sorted(topology[1]):
                cluster.wait_for_group_leader(group)
        sql(
            writer,
            """INSERT INTO sql_index_rows VALUES
               (1,'amber notebook','{"kind":"paper"}'::jsonb),
               (2,'green pen','{"kind":"ink"}'::jsonb)""",
        )

        receipts = dict(
            ddl(writer, statement)
            for statement in (
                f"CREATE INDEX {text_index} ON sql_index_rows USING antfly_full_text (title)",
                f"CREATE INDEX {gin_index} ON sql_index_rows USING gin (details jsonb_path_ops)",
            )
        )
        for name, kind in ((text_index, "full_text"), (gin_index, "algebraic")):
            wait_for_backfill((reader, observer, writer), name, kind)
        expect_text(reader, "notebook", "amber notebook")

        sql(writer, "UPDATE sql_index_rows SET title='amber journal' WHERE id=1")
        expect_text(reader, "journal", "amber journal")

        # An unrelated column does not change either logical binding. The
        # live owner must report both indexes complete on the new schema.
        altered = sql(writer, "ALTER TABLE sql_index_rows ADD COLUMN unrelated BIGINT")
        assert altered["command_tag"] == "ALTER TABLE", altered
        sql(writer, "UPDATE sql_index_rows SET unrelated=7 WHERE id=1")
        observed = sql(reader, "SELECT unrelated FROM sql_index_rows WHERE id=1")
        assert observed["rows"] == [["7"]], observed
        for name, kind in ((text_index, "full_text"), (gin_index, "algebraic")):
            wait_for_backfill((reader, observer, writer), name, kind)
        expect_text(observer, "journal", "amber journal")

        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        for token, receipt in receipts.items():
            assert (
                _committed_sql_catalog_receipt(cluster, session, reader, token)
                == receipt
            )
        for name, kind in ((text_index, "full_text"), (gin_index, "algebraic")):
            wait_for_backfill((reader, observer), name, kind)
        expect_text(observer, "journal", "amber journal")
        result = sql(
            observer,
            """SELECT title, unrelated FROM sql_index_rows WHERE details @> '{"kind":"paper"}'::jsonb""",
        )
        assert result["rows"] == [["amber journal", "7"]], result

        for name in (text_index, gin_index):
            ddl(reader, f"DROP INDEX {name}")

            def removed(name=name):
                response = session.get(
                    f"{observer}{table_path}/indexes/{name}", timeout=5
                )
                if response.status_code == 404:
                    return True
                if response.status_code not in (409, 503, 504):
                    response.raise_for_status()
                return False

            assert wait_until(removed, timeout_s=30), cluster.debug_logs()
        assert cluster.metadata_procs[0].poll() is not None
        assert cluster.data_procs[0].poll() is not None


@pytest.fixture
def sql_extension_store(tmp_path, monkeypatch):
    if not os.environ.get("ANTFLY_WASMTIME_LIB"):
        pytest.skip("set ANTFLY_WASMTIME_LIB to run SQL extension lifecycle tests")
    path = tmp_path / "extensions"
    name = "catalog_marker"
    # A core module with one memory page. The three ABI exports allocate at
    # 4096, free as a no-op, and return a 31-byte SQL result at address zero.
    module = bytes.fromhex(
        "0061736d0100000001130360017f017f60027f7f0060047f7f7f7f017e030403000102"
        "050401010101075f04066d656d6f7279020016616e74666c795f657874656e73696f6e5f"
        "616c6c6f6300001c616e74666c795f657874656e73696f6e5f667265655f627566666572"
        "00011a616e74666c795f657874656e73696f6e5f63616c6c5f746f6f6c00020a140305"
        "004180200b02000b09004280808080f0030b0b25010041000b1f7b2273716c5f6e756c"
        "6c223a66616c73652c2274657874223a22313031227d"
    )

    def publish_package(version, marker, updates_from=()):
        assert len(marker) == 3 and module.count(b'"101"') == 1
        wasm = module.replace(b'"101"', f'"{marker}"'.encode())
        artifact_digest = hashlib.sha256(wasm).hexdigest()
        digest = hashlib.sha256(f"{name}:{version}:{artifact_digest}".encode()).digest()
        package = path / "sha256" / digest.hex()
        package.mkdir(parents=True)
        (package / "marker.wasm").write_bytes(wasm)
        (package / "extension.json").write_text(
            json.dumps(
                {
                    "name": name,
                    "version": version,
                    "digest": f"sha256:{digest.hex()}",
                    "artifacts": [
                        {
                            "kind": "wasm",
                            "path": "marker.wasm",
                            "digest": f"sha256:{artifact_digest}",
                        }
                    ],
                    "install": {
                        "scopes_supported": ["embedded_db"],
                        "runtimes": [
                            {"name": "sql", "mode": "wasm", "artifact": "marker.wasm"}
                        ],
                    },
                    "sql": {
                        "default_version": "1.0.0",
                        "updates_from": list(updates_from),
                        "exports": [
                            {
                                "name": "extension_marker",
                                "runtime": "sql",
                                "export_name": "extension_marker",
                                "result": {"scalar": "int64"},
                                "volatility": "immutable",
                            }
                        ],
                    },
                }
            )
        )
        return digest

    def publish_update():
        digest = publish_package("2.0.0", "202", updates_from=("1.0.0",))
        identity = hashlib.sha256(
            f"antfly:sql-extension-package-control:v1:{name}".encode()
        ).digest()
        path.with_suffix(".sql-controls.json").write_text(
            json.dumps(
                [
                    {
                        "name": name,
                        "identity": list(identity),
                        "expected_generation": 1,
                        "version": "2.0.0",
                        "package_digest": list(digest),
                        "nonce": list(uuid.uuid4().bytes),
                    }
                ]
            )
        )

    publish_package("1.0.0", "101")
    monkeypatch.setenv("ANTFLY_EXTENSION_PACKAGE_STORE", str(path))
    return publish_update


@_cold_routine_backends
def test_distributed_sql_extension_package_lifecycle(
    sql_extension_store, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    writer, reader, observer = cluster.data_api_urls
    with requests.Session() as session:

        def sql(origin, statement):
            return _execute_distributed_sql(cluster, session, origin, statement)

        def ddl(origin, statement):
            token = sql(origin, statement)["catalog_receipt"]["recovery_token"]
            return token, _committed_sql_catalog_receipt(
                cluster, session, origin, token
            )

        def assert_marker(origin, expected):
            result = sql(origin, "SELECT extension_marker()")
            assert result["rows"] == [[expected]], result

        def package_sync_count(package_count):
            return sum(
                path.read_text().count(f" packages={package_count}\n")
                for path in cluster.metadata_log_paths
            )

        def wait_for_package_sync(package_count, previous=0):
            assert wait_until(
                lambda: package_sync_count(package_count) > previous, timeout_s=30
            ), (package_count, cluster.debug_logs())

        wait_for_package_sync(1)
        created, create_receipt = ddl(writer, "CREATE EXTENSION catalog_marker")
        assert_marker(reader, "101")

        sql_extension_store()
        cluster.restart_cold_majority(metadata=True)
        wait_for_package_sync(2)
        assert_marker(reader, "101")
        assert (
            _committed_sql_catalog_receipt(cluster, session, observer, created)
            == create_receipt
        )
        updated, update_receipt = ddl(reader, "ALTER EXTENSION catalog_marker UPDATE")
        assert_marker(observer, "202")

        previous = package_sync_count(2)
        cluster.restart_cold_majority(metadata=True)
        wait_for_package_sync(2, previous)
        assert (
            _committed_sql_catalog_receipt(cluster, session, observer, updated)
            == update_receipt
        )
        assert_marker(observer, "202")
        ddl(observer, "DROP EXTENSION catalog_marker")
        missing = session.post(
            reader + "/sql", json={"statement": "SELECT extension_marker()"}, timeout=20
        )
        assert missing.json()["code"] == "42883", missing.text
        _, recreated = ddl(reader, "CREATE EXTENSION catalog_marker")
        assert recreated["object_id"] != create_receipt["object_id"]
        assert_marker(writer, "202")
        assert cluster.metadata_procs[0].poll() is not None


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param({"backend": "raft"}, id="raft"),
        _quepaxa_backend(data_backend="raft", test_id="quepaxa-metadata-raft-data"),
        _quepaxa_backend(),
    ],
    indirect=True,
)
def test_distributed_sql_schema_evolution_survives_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer, reader, observer = cluster.data_api_urls
    name = "schema_evolution_rows"
    table_path = "/tables/" + name
    description = "title description retained through schema evolution"
    with requests.Session() as session:

        def sql(origin, statement):
            return _execute_distributed_sql(cluster, session, origin, statement)

        def column_state(voters, *, finalized_version=None):
            def lookup():
                for voter in voters:
                    try:
                        response = session.post(
                            cluster.metadata_admin_urls[voter]
                            + "/internal/v1/system-catalog",
                            json={
                                "resolve_many": {
                                    "sql_sources": [{"name": {"table": name}}],
                                    "include_query_definitions": True,
                                }
                            },
                            headers={
                                **internal_service_headers(),
                                "X-Antfly-Raft-Mutation-Remaining-Ms": "4000",
                                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                            },
                            timeout=5,
                        )
                    except (requests.ConnectionError, requests.Timeout):
                        continue
                    if response.status_code in (503, 504):
                        continue
                    assert response.ok, (response.status_code, response.text)
                    source = response.json()["sql_sources"][0]
                    if source is None:
                        continue
                    table = source["value"]["table"]
                    encoded = table.get("column_identities_json")
                    if encoded is None:
                        continue
                    state = json.loads(encoded)
                    if finalized_version is not None:
                        definition = table["binding"]["query_definition"]
                        if (
                            state["epoch"]["version"] != finalized_version
                            or definition["read_schema_json"]
                        ):
                            continue
                    return state
                return None

            state = wait_until(lookup, timeout_s=30)
            if not state:
                progress = [
                    snapshot.get("schema_progresses")
                    for snapshot in cluster.metadata_snapshots()
                    if snapshot is not None
                ]
                pytest.fail(
                    f"schema progress by voter: {progress!r}\n{cluster.debug_logs()}"
                )
            return state

        def expect_rows(origin, expected):
            result = sql(origin, f"SELECT id, title, note FROM {name} ORDER BY id")
            assert result["rows"] == expected, result

        created = sql(
            writer,
            f"CREATE TABLE {name} (id BIGINT PRIMARY KEY, title TEXT, obsolete TEXT)",
        )
        table_id = int(created["ddl_receipt"]["table_id"])
        cluster.table_ids[name] = table_id
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(name, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        if cluster.backend == "raft":
            for group in sorted(topology[1]):
                cluster.wait_for_group_leader(group)

        sql(writer, f"INSERT INTO {name} VALUES (1,'original','old')")
        receipts = {}

        def mutate(origin, statement, tag):
            result = sql(origin, statement)
            assert result["command_tag"] == tag, result
            token = result["catalog_receipt"]["recovery_token"]
            receipts[token] = _committed_sql_catalog_receipt(
                cluster, session, origin, token
            )

        mutate(
            writer, f"COMMENT ON TABLE {name} IS 'schema evolution table'", "COMMENT"
        )
        mutate(writer, f"COMMENT ON COLUMN {name}.title IS '{description}'", "COMMENT")
        before = column_state((0, 1, 2))
        original = next(
            column for column in before["columns"] if column["name"] == "title"
        )
        assert original["description"] == description
        assert sql(writer, f"SELECT title FROM {name}")["rows"] == [["original"]]

        mutate(writer, f"ALTER TABLE {name} ADD COLUMN note TEXT", "ALTER TABLE")
        postimage = column_state((0, 1, 2))
        columns = {column["name"]: column for column in postimage["columns"]}
        assert postimage["table_id"] == before["table_id"] == table_id
        assert postimage["epoch"]["version"] > before["epoch"]["version"]
        assert set(columns) == {column["name"] for column in before["columns"]} | {
            "note"
        }
        assert columns["title"]["id"] == original["id"]
        assert columns["title"]["description"] == description
        assert columns["note"]["id"] >= before["next_id"]

        sql(writer, f"INSERT INTO {name} (id,title,note) VALUES (2,'new','added')")
        column_state((0, 1, 2), finalized_version=postimage["epoch"]["version"])
        mutate(writer, f"ALTER TABLE {name} DROP COLUMN obsolete", "ALTER TABLE")
        postdrop = column_state((0, 1, 2))
        assert postdrop["epoch"]["version"] > postimage["epoch"]["version"]
        remaining = {column["name"]: column for column in postdrop["columns"]}
        assert remaining == {
            key: value for key, value in columns.items() if key != "obsolete"
        }
        expected = [["1", "original", None], ["2", "new", "added"]]
        expect_rows(reader, expected)

        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        assert column_state((1, 2)) == postdrop
        response = session.get(observer + table_path, timeout=10)
        response.raise_for_status()
        assert int(response.json()["table_id"]) == table_id
        assert response.json()["description"] == "schema evolution table"
        expect_rows(observer, expected)
        for token, receipt in receipts.items():
            assert (
                _committed_sql_catalog_receipt(cluster, session, observer, token)
                == receipt
            )

        sql(reader, f"COMMENT ON COLUMN {name}.title IS NULL")
        cleared = column_state((1, 2))
        title = next(
            column for column in cleared["columns"] if column["name"] == "title"
        )
        assert title["id"] == original["id"]
        assert title.get("description") is None
        assert cleared["epoch"] == postdrop["epoch"]
        assert cluster.metadata_procs[0].poll() is not None
        assert cluster.data_procs[0].poll() is not None


@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [_quepaxa_backend()], indirect=True
)
def test_distributed_sql_rewrite_donor_requires_current_work_and_quorum(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    origin = cluster.data_api_urls[0]
    name = "rewrite_donor_rows"

    with requests.Session() as session:
        created = _execute_distributed_sql(
            cluster,
            session,
            origin,
            f"CREATE TABLE {name} (id BIGINT PRIMARY KEY, title TEXT)",
        )
        table_id = int(created["ddl_receipt"]["table_id"])
        cluster.table_ids[name] = table_id
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(name, shard_count=1), timeout_s=90
        )
        assert topology, cluster.debug_logs()
        group = next(iter(topology[1]))
        _execute_distributed_sql(
            cluster, session, origin, f"INSERT INTO {name} VALUES (1, 'retained')"
        )

        snapshot = cluster.metadata_snapshot(0)
        status = snapshot["status"]
        table = next(
            row for row in snapshot["tables"] if int(row["table_id"]) == table_id
        )
        source_range = next(
            row for row in snapshot["ranges"] if int(row["group_id"]) == group
        )
        placements = {
            int(row["record"]["local_node_id"]): row["record"]
            for row in snapshot["placement_intents"]
            if int(row["record"]["group_id"]) == group
        }
        namespace = {
            "table_id": table_id,
            "shard_id": int(source_range.get("doc_identity_shard_id") or group),
            "range_id": int(
                source_range.get("doc_identity_range_id") or source_range["range_id"]
            ),
        }
        target_group = 1 if group != 1 else 2
        scope = {
            "fence": {
                "role": "rewrite_source",
                "transition_id": 1,
                "attempt": 0,
                "admission_epoch": 0,
                "owner_group_id": group,
                "peer_group_id": target_group,
                "namespace": namespace,
                "catalog_digest": [0] * 32,
            },
            "receiver_namespace": {
                "table_id": 1 if table_id != 1 else 2,
                "shard_id": target_group,
                "range_id": target_group,
            },
            "consumer_epoch": 0,
            "copy_attempt": {"donor_term": 0, "sequence": 0},
        }

        def fetch(
            index, placement, token, operation, source=scope, *, authenticate=True
        ):
            headers = internal_service_headers() if authenticate else {}
            headers["X-Antfly-Online-Merge-Remaining-Ms"] = "5000"
            if token is not None:
                headers["X-Antfly-Shard-Work"] = json.dumps(
                    {"placement": placement, "token": list(token)}
                )
            return session.post(
                cluster.data_urls[index]
                + f"/internal/v1/groups/{group}/tables/{quote(table['name'], safe='')}/online-merge-io",
                headers=headers,
                json={"scope": source, "operation": operation},
                timeout=8,
            )

        def observe(voters):
            def current():
                for index in voters:
                    node = cluster.data_node_ids[index]
                    placement = {
                        "metadata_group": int(status["metadata_group_id"]),
                        "metadata_incarnation": status["metadata_incarnation"],
                        "table_id": table_id,
                        "node": node,
                        "placement_version": int(placements[node]["metadata_version"]),
                    }
                    owner = session.post(
                        cluster.data_urls[index]
                        + f"/internal/v1/groups/{group}/quepaxa/work-owner",
                        headers=internal_service_headers(),
                        json=placement,
                        timeout=5,
                    )
                    if owner.status_code in (503, 504):
                        continue
                    assert owner.ok, owner.text
                    encoded = owner.json()
                    token = (
                        encoded.encode() if isinstance(encoded, str) else bytes(encoded)
                    )
                    assert len(token) == 104, token
                    facts = fetch(index, placement, token, {"admission": "donor"})
                    if facts.status_code in (503, 504):
                        continue
                    assert facts.ok, facts.text
                    result = facts.json()
                    if result["eligible"]:
                        return index, placement, token, result
                return None

            result = wait_until(current, timeout_s=45)
            assert result, cluster.debug_logs()
            return result

        owner_index, placement, token, facts = observe(range(3))
        assert facts["namespace"] == namespace
        assert facts["donor_term"] == int.from_bytes(token[48:56], "big")
        assert facts["generation_handoff"]["namespace"] == namespace
        assert any(
            "title" in document["schema"]["properties"]
            for schema in facts["source_schemas"]
            for document in json.loads(schema)["document_schemas"].values()
        )

        bound = {
            **scope,
            "fence": {
                **scope["fence"],
                "attempt": 1,
                "admission_epoch": facts["next_topology_epoch"],
                "catalog_digest": facts["catalog_digest"],
            },
            "consumer_epoch": facts["next_consumer_epoch"],
            "copy_attempt": {
                "donor_term": facts["donor_term"],
                "sequence": facts["next_copy_sequence"],
            },
        }
        donor_status = {"status": "donor"}
        unsigned = fetch(
            owner_index, placement, token, donor_status, bound, authenticate=False
        )
        assert unsigned.status_code in (401, 403), unsigned.text
        unassigned = fetch(owner_index, placement, None, donor_status, bound)
        assert unassigned.status_code == 409, unassigned.text
        forged = token[:-1] + bytes([token[-1] ^ 1])
        invalid = fetch(owner_index, placement, forged, donor_status, bound)
        assert invalid.status_code == 409, invalid.text

        worker = {
            "group": placement["metadata_group"],
            "node": 1,
            "generation": 1,
            "incarnation": placement["metadata_incarnation"],
            "engine": "quepaxa",
        }

        def admit(index, placement, token, *, authenticate=True, sync_level="write"):
            headers = internal_service_headers() if authenticate else {}
            headers["X-Antfly-Online-Merge-Remaining-Ms"] = "5000"
            return session.post(
                cluster.data_urls[index]
                + f"/internal/v1/groups/{group}/tables/{quote(table['name'], safe='')}/quepaxa/online-merge-write",
                headers=headers,
                json={
                    "owner": {"placement": placement, "token": list(token)},
                    "rewrite": {
                        "scope": bound,
                        "worker": worker,
                    },
                    "batch_json": json.dumps(
                        {
                            "sync_level": sync_level,
                            "_merge_checkpoint": {"kind": "online_source_v4"},
                            "_online_source": {"admit": {"scope": bound}},
                        }
                    ),
                },
                timeout=8,
            )

        unsigned_write = admit(owner_index, placement, token, authenticate=False)
        assert unsigned_write.status_code in (401, 403), unsigned_write.text
        # Check the metadata denial separately from the data server's
        # retryable response when it cannot obtain a current authority proof.
        plan_id = bound["fence"]["transition_id"].to_bytes(8, "little") + bound[
            "fence"
        ]["attempt"].to_bytes(8, "little")
        denied = session.post(
            cluster.metadata_admin_urls[0]
            + "/internal/v1/catalog/restore-staging-authority",
            headers=internal_service_headers(),
            json={
                "node_id": placement["node"],
                "plan_id": list(plan_id),
                "owner_group": group,
                "rewrite_donor": {
                    "scope": bound,
                    "worker": worker,
                    "placement_version": placement["placement_version"],
                    "action": "admit",
                },
            },
            timeout=8,
        )
        assert denied.status_code == 403, denied.text
        # Proposal acceptance alone cannot authorize a donor mutation.
        proposal = admit(owner_index, placement, token, sync_level="propose")
        assert proposal.status_code == 400, proposal.text
        unplanned = admit(owner_index, placement, token)
        assert unplanned.status_code in (409, 503, 504), unplanned.text

        observed = fetch(owner_index, placement, token, donor_status, bound)
        assert observed.ok, observed.text
        assert observed.json().get("progress") is None, observed.text

        survivors = tuple(index for index in range(3) if index != owner_index)
        for index in survivors:
            cluster.data_procs[index].kill()
        for index in survivors:
            cluster.data_procs[index].wait(timeout=10)
        unavailable = fetch(owner_index, placement, token, donor_status, bound)
        assert unavailable.status_code in (503, 504), unavailable.text

        cluster.restart_cold_majority(metadata=False, voters=survivors)
        replacement, new_placement, new_token, recovered = observe(survivors)
        assert int.from_bytes(new_token[64:72], "big") > int.from_bytes(
            token[64:72], "big"
        )
        for field in (
            "namespace",
            "catalog_digest",
            "source_schemas",
            "generation_handoff",
            "next_topology_epoch",
            "next_consumer_epoch",
            "next_copy_sequence",
        ):
            assert recovered[field] == facts[field], field
        current = fetch(replacement, new_placement, new_token, donor_status, bound)
        assert current.ok, current.text
        assert current.json().get("progress") is None, current.text
        stale_generation = token[:56] + new_token[56:64] + token[64:]
        stale = fetch(replacement, new_placement, stale_generation, donor_status, bound)
        assert stale.status_code == 409, stale.text

        cluster.restart_crashed_node(metadata=False, index=owner_index)
        stale = fetch(owner_index, placement, token, donor_status, bound)
        assert stale.status_code == 409, stale.text


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param({"backend": "raft"}, id="raft"),
        _quepaxa_backend(data_backend="raft", test_id="quepaxa-metadata-raft-data"),
        _quepaxa_backend(),
    ],
    indirect=True,
)
def test_distributed_sql_schema_rewrite_survives_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer, _, observer = cluster.data_api_urls
    name = "schema_rewrite_rows"

    def owner_index():
        if cluster.backend == "quepaxa":
            return cluster.quepaxa_metadata_work_owner_once()
        leader = cluster.metadata_leader_id_once(request_timeout_s=1)
        return None if leader is None else leader - 1

    with requests.Session() as session:

        def sql(origin, statement):
            return _execute_distributed_sql(
                cluster,
                session,
                origin,
                statement,
                restart_read_snapshot=statement.startswith("SELECT "),
            )

        def post_to_owner(statement, *, admin=False):
            # Discovery cannot reserve a worker. A non-owner can refuse
            # before the SQL handler checks credentials. Only that explicit
            # refusal permits another POST, even for the anonymous probe.
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                owner = owner_index()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if owner is not None:
                    url = (
                        cluster.metadata_admin_urls[owner] + "/db/v1"
                        if admin
                        else cluster.metadata_public_urls[owner]
                    )
                    response = session.post(
                        url + "/sql",
                        json={"statement": statement},
                        timeout=min(10 if admin else 20, remaining),
                    )
                    if (
                        response.status_code != 503
                        or not _is_metadata_not_leader_response(response)
                    ):
                        return response
                cluster.assert_processes_alive()
                time.sleep(min(0.5, max(0, deadline - time.monotonic())))
            pytest.fail(
                f"SQL worker unavailable for {statement}\n{cluster.debug_logs()}"
            )

        def rewrite(statement):
            response = post_to_owner(statement)
            assert response.ok, (
                f"{statement}: {response.status_code} {response.text}\n"
                f"{cluster.debug_logs()}"
            )
            result = response.json()
            assert result["command_tag"] == "DDL PENDING", result
            job_id = result["ddl_receipt"]["restore_job_id"]
            assert job_id, result
            return job_id

        def job_succeeded(job_id):
            def lookup():
                owner = owner_index()
                if owner is None:
                    return None
                response = session.get(
                    cluster.metadata_public_urls[owner] + "/restore/jobs/" + job_id,
                    timeout=5,
                )
                if response.status_code == 503:
                    return None
                assert response.ok, (response.status_code, response.text)
                job = response.json()
                assert job["job_id"] == job_id, job
                assert job["phase"] not in ("failed", "cancelled"), job
                return job if job["phase"] == "succeeded" else None

            result = wait_until(lookup, timeout_s=90)
            assert result, cluster.debug_logs()
            return result

        created = sql(
            writer,
            f"CREATE TABLE {name} (id BIGINT PRIMARY KEY, title TEXT, obsolete TEXT)",
        )
        cluster.table_ids[name] = int(created["ddl_receipt"]["table_id"])
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(name, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        if cluster.backend == "raft":
            for group in sorted(topology[1]):
                cluster.wait_for_group_leader(group)
        sql(writer, f"INSERT INTO {name} VALUES (1,'original','remove me')")

        rename = f"ALTER TABLE {name} RENAME COLUMN title TO headline"
        anonymous = post_to_owner(rename, admin=True)
        assert anonymous.status_code in (401, 403), anonymous.text

        rename_job = rewrite(rename)
        job_succeeded(rename_job)
        del cluster.table_ids[name]
        replacement = wait_until(
            lambda: cluster.fully_replicated_topology(name, shard_count=1),
            timeout_s=90,
        )
        assert replacement, cluster.debug_logs()
        assert replacement[0] != topology[0]
        assert replacement[1].isdisjoint(topology[1])
        cluster.table_ids[name] = replacement[0]
        assert sql(writer, f"SELECT id, headline FROM {name}")["rows"] == [
            ["1", "original"]
        ]
        sql(writer, f"UPDATE {name} SET headline = 'updated' WHERE id = 1")
        drop = sql(writer, f"ALTER TABLE {name} DROP COLUMN obsolete")
        drop_token = drop["catalog_receipt"]["recovery_token"]
        drop_receipt = _committed_sql_catalog_receipt(
            cluster, session, writer, drop_token
        )

        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        job_succeeded(rename_job)
        assert (
            _committed_sql_catalog_receipt(cluster, session, observer, drop_token)
            == drop_receipt
        )
        assert sql(observer, f"SELECT id, headline FROM {name}")["rows"] == [
            ["1", "updated"]
        ]
        absent = session.post(
            observer + "/sql",
            json={"statement": f"SELECT obsolete FROM {name}"},
            timeout=10,
        )
        assert absent.json().get("code") == "42703", absent.text


@_replication_backends(metadata_auth_enabled=False)
def test_distributed_materialized_view_lifecycle(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    writer = cluster.data_api_urls[0]
    survivors = (1, 2)

    with requests.Session() as session:

        def sql(origin, statement):
            return _execute_distributed_sql(
                cluster,
                session,
                origin,
                statement,
                restart_read_snapshot=statement.startswith("SELECT "),
            )

        def population(statement):
            def submit():
                response = session.post(
                    writer + "/sql",
                    json={"statement": statement},
                    headers={"X-Antfly-Timeout-Ms": "45000"},
                    timeout=50,
                )
                result = response.json()
                if (
                    response.status_code == 503
                    and result.get("code") == "53300"
                    and result.get("retryable") is True
                    and result.get("transaction_status") == "idle"
                    and (
                        "No schema change was admitted." in result.get("message", "")
                        or result.get("message", "").startswith(
                            "A consistent SQL statement read is temporarily unavailable."
                        )
                    )
                    and all(
                        result.get(key) is None
                        for key in (
                            "transaction_id",
                            "mutation_outcome",
                            "admission_outcome",
                            "ddl_receipt",
                            "catalog_receipt",
                        )
                    )
                ):
                    return None
                assert response.ok, (
                    f"{statement}: {response.status_code} {response.text}\n"
                    f"{cluster.debug_logs()}"
                )
                return result

            result = wait_until(submit, timeout_s=15)
            assert result, cluster.debug_logs()
            receipt = result["ddl_receipt"]
            wait_for_ddl_restore(cluster, session, statement, receipt)
            return receipt

        created = sql(
            writer,
            "CREATE TABLE materialized_source(id BIGINT PRIMARY KEY, label TEXT)",
        )
        cluster.table_ids["materialized_source"] = int(
            created["ddl_receipt"]["table_id"]
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(
                "materialized_source", shard_count=1
            ),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        if cluster.backend == "raft":
            for group in sorted(topology[1]):
                cluster.wait_for_group_leader(group)

        sql(writer, "INSERT INTO materialized_source VALUES (1, 'original')")
        original = population(
            "CREATE MATERIALIZED VIEW materialized_report AS "
            "SELECT id, label FROM materialized_source",
        )
        assert sql(writer, "SELECT label FROM materialized_report")["rows"] == [
            ["original"]
        ]

        sql(writer, "UPDATE materialized_source SET label = 'refreshed' WHERE id = 1")
        assert sql(writer, "SELECT label FROM materialized_report")["rows"] == [
            ["original"]
        ]
        refreshed = population("REFRESH MATERIALIZED VIEW materialized_report")
        assert refreshed["table_id"] == original["table_id"]

        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.restart_cold_majority(metadata=False, voters=survivors)
        for voter in survivors:
            assert sql(
                cluster.data_api_urls[voter], "SELECT label FROM materialized_report"
            )["rows"] == [["refreshed"]]

        observer = cluster.data_api_urls[survivors[0]]
        sql(observer, "DROP MATERIALIZED VIEW materialized_report")
        assert sql(observer, "SELECT label FROM materialized_source")["rows"] == [
            ["refreshed"]
        ]
        not_found = session.post(
            observer + "/sql",
            json={"statement": "SELECT label FROM materialized_report"},
            timeout=15,
        )
        assert not_found.json().get("code") == "42P01", not_found.text


@_replication_backends(auth_enabled=True)
def test_distributed_memory_worker_recovers_on_cold_data_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    space = "worker_recovery"
    collection = "/memory/v1/spaces"
    path = f"{collection}/{space}"
    survivors = (1, 2)
    # Each process bootstraps its own salted verifier. Seed a common synthetic
    # credential so the durable grants can be checked after changing workers.
    for proc in cluster.data_procs:
        proc.kill()
    for proc in cluster.data_procs:
        proc.wait(timeout=10)
    auth_roots = [
        cluster.root / f"data-{node_id}" / "metadata" / "auth"
        for node_id in cluster.data_node_ids
    ]
    source, *destinations = auth_roots
    for destination in destinations:
        shutil.rmtree(destination)
        shutil.copytree(source, destination, ignore=shutil.ignore_patterns("*.lock"))
    with ThreadPoolExecutor(max_workers=len(auth_roots)) as pool:
        restarts = [
            pool.submit(cluster.restart_crashed_node, metadata=False, index=index)
            for index in range(len(auth_roots))
        ]
        for restart in restarts:
            restart.result()

    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def create():
            # Provisioning the table and writing its control row can span
            # placement readiness. Retry with the identical operation key.
            response = session.post(
                cluster.data_urls[0] + collection,
                json={"space": space},
                headers={"Idempotency-Key": "create-memory-space"},
                timeout=15,
            )
            if response.status_code in (503, 504):
                return None
            assert response.ok, (
                response.status_code,
                response.text,
                cluster.debug_logs(),
            )
            return response.json()

        created = wait_until(create, timeout_s=45)
        assert created, cluster.debug_logs()

        def state(voter):
            response = session.get(cluster.data_urls[voter] + path, timeout=10)
            if response.status_code in (503, 504) or (
                response.status_code == 409
                and response.json().get("code") == "MemoryRevisionConflict"
            ):
                return None
            assert response.ok, (
                response.status_code,
                response.text,
                cluster.debug_logs(),
            )
            return response.json()["state"]

        def advanced(voter, after):
            observed = state(voter)
            return observed if observed and observed["revision"] > after else None

        def schedule_retention(voter, retention_ms):
            revision = None

            def attempt():
                nonlocal revision
                if revision is None:
                    observed = state(voter)
                    if not observed:
                        return None
                    revision = observed["revision"]
                response = session.patch(
                    cluster.data_urls[voter] + path,
                    json={
                        "expected_revision": revision,
                        "config": {"retention_ms": retention_ms},
                    },
                    headers={"Idempotency-Key": f"memory-retention-{revision}"},
                    timeout=15,
                )
                if response.status_code in (503, 504):
                    return None
                if (
                    response.status_code == 409
                    and response.json().get("code") == "MemoryRevisionConflict"
                ):
                    revision = None
                    return None
                assert response.ok, (
                    response.status_code,
                    response.text,
                    cluster.debug_logs(),
                )
                return response.json()

            return wait_until(attempt, timeout_s=30)

        initial_config = schedule_retention(0, 90000)
        assert initial_config, cluster.debug_logs()
        assert initial_config["revision"] > created["revision"]
        warmed = wait_until(
            lambda: advanced(0, initial_config["revision"]), timeout_s=45
        )
        assert warmed, cluster.debug_logs()

        # Exercise a real peer scan from a server that has no replica yet.
        with cluster.additional_data_frontend() as (frontend, log, _):

            def read_changes():
                response = session.get(
                    urljoin(frontend, f"{path}/changes"),
                    params={"start": "beginning", "limit": 16},
                    timeout=10,
                )
                if response.status_code in (503, 504):
                    return None
                assert response.ok, (response.status_code, response.text, log)
                return response.json()

            feed = wait_until(read_changes, timeout_s=30)
            assert feed, cluster.debug_logs()
            assert any(
                event["kind"] == "configuration_changed"
                and event["revision"] == initial_config["revision"]
                for event in feed["items"]
            ), feed

        cluster.restart_cold_majority(metadata=False, voters=survivors)
        configured = schedule_retention(survivors[0], 60000)
        assert configured, cluster.debug_logs()
        for voter in survivors:
            progressed = wait_until(
                lambda voter=voter: advanced(voter, configured["revision"]),
                timeout_s=45,
            )
            assert progressed, cluster.debug_logs()
            assert progressed["table_id"] == warmed["table_id"]
            assert progressed["config"]["retention_ms"] == 60000

        current = wait_until(lambda: state(survivors[0]), timeout_s=30)
        assert current, cluster.debug_logs()
        stale = session.delete(
            cluster.data_urls[survivors[0]] + path,
            json={
                "expected_revision": current["revision"],
                "table_id": current["table_id"] + 1,
            },
            headers={"Idempotency-Key": "delete-memory-stale-table"},
            timeout=15,
        )
        assert stale.status_code == 409, stale.text
        assert stale.json()["code"] == "MemorySpaceBindingChanged"

        def delete_space():
            observed = state(survivors[0])
            if not observed:
                return None
            response = session.delete(
                cluster.data_urls[survivors[0]] + path,
                json={
                    "expected_revision": observed["revision"],
                    "table_id": current["table_id"],
                },
                headers={"Idempotency-Key": f"delete-memory-{observed['revision']}"},
                timeout=15,
            )
            if (
                response.status_code == 409
                and response.json().get("code") == "MemoryRevisionConflict"
            ):
                return None
            assert response.ok, (response.text, cluster.debug_logs())
            return response.json()

        assert wait_until(delete_space, timeout_s=30) == {"deleted": True}
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        for voter in survivors:
            missing = session.get(cluster.data_urls[voter] + path, timeout=10)
            assert missing.status_code == 404, (missing.text, cluster.debug_logs())


@both_replication_backends
def test_distributed_enrichment_removal_survives_cold_catalog(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "enrichment_removal"
    path = f"/tables/{table}/artifacts/turns/enrichment"
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        definition = {
            "kind": "group",
            "source": {
                "group_by": "thread",
                "order_by": "ordinal",
                "segment_by": "turn",
                "field": "text",
                "max_bytes": 8192,
                "max_members": 16,
            },
        }
        created = session.put(
            cluster.data_api_urls[0] + path, json=definition, timeout=20
        )
        assert created.ok, (created.text, cluster.debug_logs())
        removed = session.delete(cluster.data_api_urls[1] + path, timeout=20)
        assert removed.status_code == 201, (removed.text, cluster.debug_logs())
        cluster.restart_cold_majority(metadata=True)
        missing = session.delete(cluster.data_api_urls[1] + path, timeout=20)
        assert missing.status_code == 404, (missing.text, cluster.debug_logs())


@_replication_backends(auth_enabled=True)
def test_distributed_sql_login_defaults_survive_cold_catalog(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    initial, reader = cluster.data_api_urls[:2]
    database = "default_recovery"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def connect(origin):
            response = session.post(
                origin + "/sql/connections", json={"database": database}, timeout=10
            )
            assert response.ok, (response.text, cluster.debug_logs())
            return response.json()["connection_id"]

        def timeout(origin, connection):
            response = session.post(
                origin + "/sql",
                json={
                    "statement": "SELECT current_setting('statement_timeout')",
                    "connection_id": connection,
                },
                timeout=10,
            )
            assert response.ok, (response.text, cluster.debug_logs())
            return response.json()["rows"][0][0]

        def sql(origin, statement):
            return _execute_distributed_sql(cluster, session, origin, statement)

        def setting(origin, mutation):
            response = session.post(origin + "/settings", json=mutation, timeout=20)
            assert response.status_code == 200, (response.text, cluster.debug_logs())
            return response.json()

        definition = {
            "name": "app.region",
            "kind": "string",
            "default": {"string": "west"},
        }
        setting(initial, {"put": definition})
        read_setting = "SELECT current_setting('app.region')"
        assert sql(reader, read_setting)["rows"] == [["west"]]
        sql(initial, f"CREATE DATABASE {database}")
        sql(initial, f"ALTER DATABASE {database} SET statement_timeout TO '0ms'")
        old = connect(initial)
        assert timeout(initial, old) == "0"
        sql(initial, f"ALTER DATABASE {database} SET statement_timeout TO '10000ms'")
        assert timeout(initial, old) == "0"
        inherited = timeout(reader, connect(reader))
        assert inherited == "10s"

        sql(
            initial,
            f"ALTER ROLE admin IN DATABASE {database} SET statement_timeout TO '15000ms'",
        )
        cluster.restart_cold_majority(metadata=True)
        assert sql(reader, read_setting)["rows"] == [["west"]]
        setting(reader, {"drop": "app.region"})
        missing = session.post(
            initial + "/sql", json={"statement": read_setting}, timeout=20
        )
        assert missing.status_code == 400 and missing.json()["code"] == "42704", (
            missing.text
        )
        assert timeout(initial, connect(initial)) == "15s"
        sql(initial, f"ALTER ROLE admin IN DATABASE {database} RESET statement_timeout")
        assert timeout(reader, connect(reader)) == inherited
        sql(reader, f"ALTER DATABASE {database} RESET statement_timeout")
        assert timeout(reader, connect(reader)) == "0"


def _schema_catalog_ddl(cluster, session, origin, statement, tag, name, operation):
    result = _execute_distributed_sql(
        cluster, session, origin, statement, allow_unknown_catalog=True
    )
    receipt = result["catalog_receipt"]
    assert receipt["kind"] == "namespace"
    assert receipt["operation"] == operation
    assert receipt["name"] == name
    if result["command_tag"] == "DDL PENDING":
        assert receipt["state"] == "unknown"
        token = receipt["recovery_token"]
        observed = _committed_sql_catalog_receipt(cluster, session, origin, token)
        for key in (
            "kind",
            "operation",
            "database",
            "namespace",
            "name",
            "recovery_token",
        ):
            assert observed[key] == receipt[key], key
        receipt = observed
    else:
        assert result["command_tag"] == tag
    assert receipt["state"] == "committed"
    assert int(receipt["object_id"]) > 0
    return receipt


@pytest.mark.parametrize(
    "outcome", ["committed", "rejected", "foreign", "malformed", "wrong_type"]
)
def test_schema_catalog_ddl_never_resubmits_unknown_security_label(outcome):
    origin = "http://gateway"
    statement = "SECURITY LABEL FOR antfly ON SCHEMA reports IS 'internal'"
    calls = []
    outcomes = []
    receipt = {
        "kind": "namespace",
        "operation": "alter",
        "database": "default",
        "namespace": "",
        "name": "reports",
        "recovery_token": "original",
    }

    class Session:
        @staticmethod
        def post(url, **kwargs):
            calls.append((url, kwargs["json"]))
            response = requests.Response()
            if len(calls) == 1:
                response.status_code = 409
                response._record_gateway_outcome = outcomes.append
                payload = {
                    "command_tag": "DDL PENDING",
                    "transaction_status": "idle",
                    "catalog_receipt": {
                        **receipt,
                        "state": "unknown",
                        "diagnostic": {"code": "40003", "retryable": False},
                    },
                }
                if outcome == "malformed":
                    payload["catalog_receipt"]["recovery_token"] = ""
                elif outcome == "wrong_type":
                    payload["catalog_receipt"]["recovery_token"] = 7
            else:
                assert len(calls) == 2
                response.status_code = 200
                payload = {**receipt, "state": "committed", "object_id": 7}
                if outcome == "rejected":
                    payload["state"] = "rejected"
                if outcome == "foreign":
                    payload["recovery_token"] = "other"
            response._content = json.dumps(payload).encode()
            return response

    def submit():
        return _schema_catalog_ddl(
            None, Session(), origin, statement, "SECURITY LABEL", "reports", "alter"
        )

    if outcome == "committed":
        assert submit()["object_id"] == 7
    else:
        with pytest.raises(AssertionError):
            submit()
    expected = [(origin + "/sql", {"statement": statement})]
    valid = outcome not in ("malformed", "wrong_type")
    assert outcomes == (["ddl_outcome_unknown"] if valid else [])
    if valid:
        expected.append(
            (origin + "/sql/operations/status", {"recovery_token": "original"})
        )
    assert calls == expected


@_replication_backends(auth_enabled=True)
def test_distributed_sql_security_labels_survive_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    name = f"label_scope_{uuid.uuid4().hex[:12]}"
    renamed = f"{name}_renamed"
    survivors = (1, 2)
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        origin = cluster.data_api_urls[0]

        def sql(statement, tag, schema, operation):
            return _schema_catalog_ddl(
                cluster, session, origin, statement, tag, schema, operation
            )

        def schema_record(voters, schema):
            body = b'{"snapshot":{}}'
            headers = {
                **internal_service_headers(),
                **setting_authority_header(body, "admin"),
                "Content-Type": "application/json",
                "X-Antfly-Raft-Mutation-Remaining-Ms": "4000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "1",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            }
            for voter in voters:
                try:
                    response = session.post(
                        cluster.metadata_admin_urls[voter]
                        + "/internal/v1/system-catalog",
                        data=body,
                        headers=headers,
                        timeout=5,
                    )
                except (requests.ConnectionError, requests.Timeout):
                    continue
                if response.status_code in (409, 503, 504):
                    continue
                assert response.ok, response.text
                for resource in response.json()["resources"]:
                    if resource["kind"] == "namespace" and resource["name"] == schema:
                        return resource
            return None

        # Schema creation and rename use the ordinary namespace route.
        # Only the journaled label operation has a recovery token.
        created = _execute_distributed_sql(
            cluster, session, origin, f"CREATE SCHEMA {name}"
        )
        assert created["command_tag"] == "CREATE SCHEMA", created
        initial = wait_until(lambda: schema_record(range(3), name), timeout_s=30)
        assert initial, cluster.debug_logs()
        schema_id = str(initial["id"])
        applied = sql(
            f"SECURITY LABEL FOR antfly ON SCHEMA {name} IS 'internal'",
            "SECURITY LABEL",
            name,
            "alter",
        )
        assert str(applied["object_id"]) == schema_id
        moved = _execute_distributed_sql(
            cluster, session, origin, f"ALTER SCHEMA {name} RENAME TO {renamed}"
        )
        assert moved["command_tag"] == "ALTER SCHEMA", moved
        renamed_record = wait_until(
            lambda: schema_record(range(3), renamed), timeout_s=30
        )
        assert renamed_record and str(renamed_record["id"]) == schema_id
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        origin = cluster.data_api_urls[survivors[0]]
        recovered = _committed_sql_catalog_receipt(
            cluster, session, origin, applied["recovery_token"]
        )
        assert recovered == applied
        record = wait_until(lambda: schema_record(survivors, renamed), timeout_s=45)
        assert record, cluster.debug_logs()
        (label,) = record["sql_security_labels"]
        assert (label["provider"], label["label"]) == ("antfly", "internal")
        assert str(record["id"]) == str(recovered["object_id"])

        removed = sql(
            f"SECURITY LABEL FOR antfly ON SCHEMA {renamed} IS NULL",
            "SECURITY LABEL",
            renamed,
            "alter",
        )
        assert removed["object_id"] == recovered["object_id"]
        cleared = schema_record(survivors, renamed)
        assert cleared and not cleared.get("sql_security_labels"), cleared


@_replication_backends(auth_enabled=True)
def test_distributed_sql_collation_catalog_survives_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer = cluster.data_api_urls[0]
    survivors = (1, 2)
    create = (
        "CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2')"
    )
    rename = "ALTER COLLATION case_insensitive RENAME TO ci_text"
    drop = "DROP COLLATION ci_text"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def sql(origin, statement, command_tag):
            result = _execute_distributed_sql(cluster, session, origin, statement)
            assert result["command_tag"] == command_tag, result
            receipt = result["catalog_receipt"]
            assert receipt["state"] == "committed", receipt
            return receipt

        created = sql(writer, create, "CREATE COLLATION")
        renamed = sql(writer, rename, "ALTER COLLATION")
        assert created["object_id"] == renamed["object_id"]
        assert int(renamed["catalog_revision"]) > int(created["catalog_revision"])

        cluster.restart_cold_majority(metadata=True, voters=survivors)
        for index in survivors:
            origin = cluster.data_api_urls[index]
            for receipt in (created, renamed):
                recovered = _committed_sql_catalog_receipt(
                    cluster, session, origin, receipt["recovery_token"]
                )
                assert recovered["catalog_revision"] == receipt["catalog_revision"]
                assert recovered["object_id"] == created["object_id"]

        origin = cluster.data_api_urls[survivors[0]]

        def assert_absent(name):
            skipped = _execute_distributed_sql(
                cluster, session, origin, f"DROP COLLATION IF EXISTS {name}"
            )
            assert skipped["command_tag"] == "DROP COLLATION", skipped
            assert skipped["notices"] == [
                {
                    "code": "00000",
                    "message": f'collation "{name}" does not exist, skipping',
                }
            ]

        assert_absent("case_insensitive")
        dropped = sql(origin, drop, "DROP COLLATION")
        assert int(dropped["catalog_revision"]) > int(renamed["catalog_revision"])
        assert_absent("ci_text")


@_replication_backends(auth_enabled=True)
def test_distributed_empty_publication_survives_cold_catalog_owner(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer = cluster.data_api_urls[0]
    publication = "qualification_publication"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        created = _execute_distributed_sql(
            cluster, session, writer, f"CREATE PUBLICATION {publication} FOR ALL TABLES"
        )["catalog_receipt"]
        assert created["kind"] == "publication", created
        committed = _committed_sql_catalog_receipt(
            cluster, session, writer, created["recovery_token"]
        )

        cluster.restart_cold_majority(metadata=True, voters=(1, 2))
        survivor = cluster.data_api_urls[1]
        recovered = _committed_sql_catalog_receipt(
            cluster, session, survivor, created["recovery_token"]
        )
        assert recovered["object_id"] == committed["object_id"]
        assert recovered["catalog_revision"] == committed["catalog_revision"]

        dropped = _execute_distributed_sql(
            cluster, session, survivor, f"DROP PUBLICATION {publication}"
        )["catalog_receipt"]
        retired = _committed_sql_catalog_receipt(
            cluster, session, survivor, dropped["recovery_token"]
        )
        assert int(retired["catalog_revision"]) > int(committed["catalog_revision"])


@_replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
def test_distributed_table_publication_captures_writes_after_cold_catalog(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer = cluster.data_api_urls[0]
    table = "qualification_publication_rows"
    publication = "qualification_table_publication"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _execute_distributed_sql(
            cluster,
            session,
            writer,
            f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload TEXT)",
        )
        created = _execute_distributed_sql(
            cluster,
            session,
            writer,
            f"CREATE PUBLICATION {publication} FOR TABLE {table}",
        )["catalog_receipt"]
        committed = _committed_sql_catalog_receipt(
            cluster, session, writer, created["recovery_token"]
        )
        _execute_distributed_sql(
            cluster,
            session,
            writer,
            f"INSERT INTO {table} VALUES (1, 'before recovery')",
        )

        cluster.restart_cold_majority(metadata=True, voters=(1, 2))
        survivor = cluster.data_api_urls[1]
        recovered = _committed_sql_catalog_receipt(
            cluster, session, survivor, created["recovery_token"]
        )
        assert recovered["object_id"] == committed["object_id"]
        _execute_distributed_sql(
            cluster,
            session,
            survivor,
            f"UPDATE {table} SET payload = 'after recovery' WHERE id = 1",
        )
        rows = _execute_distributed_sql(
            cluster,
            session,
            survivor,
            f"SELECT payload FROM {table} WHERE id = 1",
            restart_read_snapshot=True,
        )
        assert rows["rows"] == [["after recovery"]]
        _execute_distributed_sql(
            cluster, session, survivor, f"DELETE FROM {table} WHERE id = 1"
        )
        deleted_rows = _execute_distributed_sql(
            cluster,
            session,
            survivor,
            f"SELECT payload FROM {table} WHERE id = 1",
            restart_read_snapshot=True,
        )
        assert deleted_rows["rows"] == []
        dropped = _execute_distributed_sql(
            cluster, session, survivor, f"DROP PUBLICATION {publication}"
        )["catalog_receipt"]
        retired = _committed_sql_catalog_receipt(
            cluster, session, survivor, dropped["recovery_token"]
        )
        assert int(retired["catalog_revision"]) > int(committed["catalog_revision"])


@_replication_backends(metadata_auth_enabled=False, shared_document_artifacts=True)
@pytest.mark.postgres_integration
def test_distributed_connected_subscription_resumes_after_cold_majorities(
    pg_cdc_source,
    three_by_three_backup_cluster,
):
    _exercise_connected_subscription(three_by_three_backup_cluster, pg_cdc_source)


@_replication_backends(auth_enabled=True, shared_document_artifacts=True)
@pytest.mark.usefixtures("policy_credentials")
@pytest.mark.postgres_integration
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_PG_PASSWORD_AUTH") != "1",
    reason="requires a PostgreSQL test DSN with password authentication",
)
def test_distributed_connected_subscription_recovers_with_credential_issuer(
    pg_cdc_source,
    three_by_three_backup_cluster,
):
    _exercise_connected_subscription(three_by_three_backup_cluster, pg_cdc_source)


@_replication_backends(metadata_auth_enabled=False, shared_document_artifacts=True)
@pytest.mark.postgres_integration
def test_distributed_disabled_subscription_survives_cold_majorities(
    pg_cdc_source,
    three_by_three_backup_cluster,
):
    _exercise_connected_subscription(
        three_by_three_backup_cluster, pg_cdc_source, pause=True
    )


def _exercise_connected_subscription(cluster, pg_cdc_source, *, pause=False):
    from test_cdc import _pg_dsn, _psql_scalar_best_effort, _run_psql

    writer = cluster.data_api_urls[0]
    table = pg_cdc_source["table_name"]
    publication = pg_cdc_source["publication_name"]
    subscription = pg_cdc_source["slot_name"]
    connection = _pg_dsn().replace("'", "''")
    _run_psql(f"CREATE PUBLICATION {publication} FOR TABLE {table}")

    with requests.Session() as session:
        if cluster.auth_enabled:
            session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def ddl(origin, statement, *, diagnostic_label=None):
            result = _execute_distributed_sql(
                cluster, session, origin, statement, diagnostic_label=diagnostic_label
            )
            if receipt := result.get("catalog_receipt"):
                _committed_sql_catalog_receipt(
                    cluster, session, origin, receipt["recovery_token"]
                )

        ddl(writer, f"CREATE TABLE {table} (id TEXT PRIMARY KEY, name TEXT, tier TEXT)")
        subscription_options = (
            "" if cluster.auth_enabled else " WITH (password_required = false)"
        )
        ddl(
            writer,
            f"CREATE SUBSCRIPTION {subscription} CONNECTION '{connection}' "
            f"PUBLICATION {publication}{subscription_options}",
            diagnostic_label=f"CREATE SUBSCRIPTION {subscription}",
        )

        def rows_match(origin, expected):
            result = _execute_distributed_sql(
                cluster,
                session,
                origin,
                f"SELECT name FROM {table} ORDER BY id",
                restart_read_snapshot=True,
            )
            return result["rows"] == expected

        def expect_rows(origin, expected):
            assert wait_until(lambda: rows_match(origin, expected), timeout_s=60), (
                cluster.debug_logs()
            )

        expect_rows(writer, [["Alice"]])
        _run_psql(
            f"UPDATE {table} SET name = 'streamed' WHERE id = 'user-1'; "
            f"INSERT INTO {table} VALUES ('user-2', 'second', 'gold')"
        )
        expect_rows(writer, [["streamed"], ["second"]])

        if pause:
            ddl(writer, f"ALTER SUBSCRIPTION {subscription} DISABLE")
            assert wait_until(
                lambda: (
                    _psql_scalar_best_effort(
                        "SELECT active FROM pg_replication_slots "
                        f"WHERE slot_name = '{subscription}'"
                    )
                    == "f"
                ),
                timeout_s=30,
            ), cluster.debug_logs()

        cluster.restart_cold_majority(metadata=True, voters=(1, 2))
        cluster.restart_cold_majority(metadata=False, voters=(1, 2))
        survivor = cluster.data_api_urls[1]
        _run_psql(f"DELETE FROM {table} WHERE id = 'user-2'")
        if pause:
            expect_rows(survivor, [["streamed"], ["second"]])
            assert not wait_until(
                lambda: rows_match(survivor, [["streamed"]]), timeout_s=5
            ), "disabled subscription applied WAL after restart"
            ddl(survivor, f"ALTER SUBSCRIPTION {subscription} ENABLE")
        if cluster.auth_enabled:
            expect_rows(survivor, [["streamed"], ["second"]])
            assert not wait_until(
                lambda: rows_match(survivor, [["streamed"]]), timeout_s=5
            ), "subscription applied WAL without its credential issuer"
            cluster.restart_crashed_node(metadata=False, index=0)

        expect_rows(survivor, [["streamed"]])
        drop_origin = writer if cluster.auth_enabled else survivor
        ddl(drop_origin, f"DROP SUBSCRIPTION {subscription}")
        assert wait_until(
            lambda: (
                _psql_scalar_best_effort(
                    "SELECT count(*) FROM pg_replication_slots "
                    f"WHERE slot_name = '{subscription}'"
                )
                == "0"
            ),
            timeout_s=30,
        ), cluster.debug_logs()


@both_replication_backends
def test_distributed_sql_view_cascade_survives_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer = cluster.data_api_urls[0]
    survivors = (1, 2)
    with requests.Session() as session:

        def sql(origin, statement):
            return _execute_distributed_sql(
                cluster,
                session,
                origin,
                statement,
                restart_read_snapshot=statement.startswith("SELECT "),
            )

        created = sql(
            writer, "CREATE TABLE view_source(id BIGINT PRIMARY KEY, label TEXT)"
        )
        cluster.table_ids["view_source"] = int(created["ddl_receipt"]["table_id"])
        topology = wait_until(
            lambda: cluster.fully_replicated_topology("view_source", shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        if cluster.backend == "raft":
            for group in sorted(topology[1]):
                cluster.wait_for_group_leader(group)
        sql(writer, "INSERT INTO view_source VALUES (1, 'preserved')")
        sql(writer, "CREATE VIEW view_root AS SELECT id, label FROM view_source")
        sql(writer, "CREATE VIEW view_leaf AS SELECT id, label FROM view_root")
        sql(writer, "CREATE VIEW view_tip AS SELECT label FROM view_leaf")
        sql(writer, "CREATE VIEW view_sibling AS SELECT label FROM view_source")
        assert sql(writer, "SELECT label FROM view_tip")["rows"] == [["preserved"]]

        restricted = session.post(
            writer + "/sql",
            json={"statement": "DROP VIEW view_root RESTRICT"},
            timeout=15,
        )
        assert restricted.json().get("code") == "2BP01", restricted.text
        assert sql(writer, "SELECT label FROM view_tip")["rows"] == [["preserved"]]

        dropped = sql(writer, "DROP VIEW view_root CASCADE")
        receipt = dropped["catalog_receipt"]
        assert receipt["state"] == "committed", receipt
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.restart_cold_majority(metadata=False, voters=survivors)
        for voter in survivors:
            origin = cluster.data_api_urls[voter]
            assert sql(origin, "SELECT label FROM view_source")["rows"] == [
                ["preserved"]
            ]
            assert sql(origin, "SELECT label FROM view_sibling")["rows"] == [
                ["preserved"]
            ]
            recovered = _committed_sql_catalog_receipt(
                cluster, session, origin, receipt["recovery_token"]
            )
            assert recovered["catalog_revision"] == receipt["catalog_revision"]
            for view in ("view_root", "view_leaf", "view_tip"):
                missing = session.post(
                    origin + "/sql",
                    json={"statement": f"SELECT label FROM {view}"},
                    timeout=15,
                )
                assert missing.json().get("code") == "42P01", missing.text

        # Reuse both names to exercise removal of the original dependency edges.
        origin = cluster.data_api_urls[survivors[0]]
        sql(origin, "CREATE VIEW view_root AS SELECT id FROM view_source")
        sql(origin, "CREATE VIEW view_leaf AS SELECT id FROM view_source")
        sql(origin, "DROP VIEW view_root RESTRICT")
        assert sql(origin, "SELECT label FROM view_source")["rows"] == [["preserved"]]


@_replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
def test_distributed_guarded_document_view_survives_cold_majority(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    writer = cluster.data_api_urls[0]
    table = "view_docs"
    path = f"/databases/default/namespaces/public/tables/{table}"
    index_path = path + "/indexes/support_fts"
    survivors = (1, 2)
    create_view = (
        "CREATE VIEW support_view WITH(security_invoker=true) AS "
        "SELECT _id,plan FROM view_docs"
    )
    query = "SELECT _id, plan FROM support_view WHERE plan = 'pro' LIMIT 10"
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def post(relative_path, body):
            response = session.post(writer + relative_path, json=body, timeout=20)
            assert response.ok, (
                f"{relative_path}: {response.status_code} {response.text}\n"
                f"{cluster.debug_logs()}"
            )
            return response.json()

        created = post(
            path,
            {
                "schema": {
                    "storage_mode": "document",
                    "default_type": "doc",
                    "document_schemas": {
                        "doc": {
                            "schema": {
                                "type": "object",
                                "properties": {"metadata": {}},
                                "additionalProperties": True,
                            }
                        }
                    },
                    "document_sql_columns": [
                        {
                            "name": "plan",
                            "path": ["metadata", "plan"],
                            "type": "keyword",
                        }
                    ],
                    "sql_view_requirements": [
                        {
                            "view_name": "support_view",
                            "required_indexes": ["support_fts"],
                        }
                    ],
                }
            },
        )

        def observed_table():
            response = session.get(writer + path, timeout=5)
            if response.status_code in (404, 503, 504):
                return None
            response.raise_for_status()
            return response.json()

        observed = wait_until(observed_table, timeout_s=30)
        assert observed, (created, cluster.debug_logs())
        assert observed["schema"]["sql_view_requirements"] == [
            {"view_name": "support_view", "required_indexes": ["support_fts"]}
        ]
        cluster.table_ids[table] = int(observed["table_id"])
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        if cluster.backend == "raft":
            for group in sorted(topology[1]):
                cluster.wait_for_group_leader(group)
        post(
            path + "/batch",
            {
                "inserts": {
                    "doc:a": {"title": "alpha", "metadata": {"plan": "pro"}},
                    "doc:b": {"title": "17", "metadata": {"plan": "free"}},
                },
                "sync_level": "full_text",
            },
        )

        missing_index = session.post(
            writer + "/sql", json={"statement": create_view}, timeout=20
        )
        assert missing_index.json().get("code") == "42704", missing_index.text

        post(index_path, {"name": "support_fts", "type": "full_text"})

        def completed_index():
            response = session.get(writer + index_path, timeout=5)
            if response.status_code in (404, 409, 503, 504):
                return False
            response.raise_for_status()
            status = response.json().get("status") or {}
            return (status.get("milestones") or {}).get("complete", {}).get("reached")

        assert wait_until(completed_index, timeout_s=60), cluster.debug_logs()
        committed = _execute_distributed_sql(cluster, session, writer, create_view)
        receipt = committed["catalog_receipt"]
        assert receipt["state"] == "committed", receipt
        assert _execute_distributed_sql(
            cluster, session, writer, query, restart_read_snapshot=True
        )["rows"] == [["doc:a", "pro"]]

        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.restart_cold_majority(metadata=False, voters=survivors)
        for voter in survivors:
            origin = cluster.data_api_urls[voter]
            recovered = _committed_sql_catalog_receipt(
                cluster, session, origin, receipt["recovery_token"]
            )
            assert recovered["catalog_revision"] == receipt["catalog_revision"]
            assert _execute_distributed_sql(
                cluster, session, origin, query, restart_read_snapshot=True
            )["rows"] == [["doc:a", "pro"]]


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [_quepaxa_backend(catalog_compact_after_entries=1, metadata_peer_faults=True)],
    indirect=True,
)
@pytest.mark.parametrize("recovery", ["restart", "live"])
def test_quepaxa_catalog_compacts_and_recovers_a_lagging_voter(
    three_by_three_backup_cluster, recovery
):
    cluster = three_by_three_backup_cluster
    original = f"before_checkpoint_{uuid.uuid4().hex[:8]}"
    latest = f"after_checkpoint_{uuid.uuid4().hex[:8]}"
    base = cluster.data_api_urls[0]
    source_root = cluster.root / "metadata-1-replicas"
    source_selector = source_root / "quepaxa-voter-wal.v1"

    def checkpoint_index(selection):
        # QWG1 encodes the catalog snapshot index at bytes 60 through 67.
        assert selection[:4] == b"QWG1"
        return int.from_bytes(selection[60:68], "little")

    with requests.Session() as session:

        def create_table(name):
            url = f"{base}/tables/{name}"
            response = session.post(url, json={"num_shards": 1}, timeout=15)
            if response.status_code == 202:
                assert response.json()["status"] in (
                    "committed_visibility_pending",
                    "committed_repair_required",
                ), response.text

                def observe_committed_table():
                    observed = session.get(url, timeout=5)
                    if observed.status_code in (404, 503):
                        return None
                    assert observed.status_code == 200, observed.text
                    return int(observed.json()["table_id"])

                table_id = wait_until(observe_committed_table, timeout_s=30)
                assert table_id is not None, cluster.debug_logs()
                return table_id
            assert response.status_code in (200, 201), response.text
            return int(response.json()["table_id"])

        first = create_table(original)

        def live_checkpoint():
            cluster.assert_processes_alive()
            snapshots = cluster.metadata_snapshots(request_timeout_s=3)
            if any(
                snapshot is None
                or not any(int(row["table_id"]) == first for row in snapshot["tables"])
                for snapshot in snapshots
            ):
                return None
            try:
                selection = source_selector.read_bytes()
            except FileNotFoundError:
                return None
            if (
                checkpoint_index(selection) < first_observed_index
                or (source_root / "wal").exists()
            ):
                return None
            return selection

        first_observed_index = int(
            cluster.metadata_snapshot(0, request_timeout_s=5)["status"][
                "metadata_epoch"
            ]
        )
        original_pid = cluster.metadata_procs[0].pid
        live_selection = wait_until(live_checkpoint, timeout_s=45)
        assert live_selection is not None, cluster.debug_logs()
        assert cluster.metadata_procs[0].pid == original_pid
        recipient = cluster.metadata_procs[2]
        receiver_selector = cluster.root / "metadata-3-replicas/quepaxa-voter-wal.v1"
        paused = recovery == "live"
        if paused:
            # SIGSTOP alone leaves TCP accepting the decision. On resume
            # that queued entry can close the gap without a snapshot.
            cluster.metadata_peer_links.partition(3)
            recipient.send_signal(signal.SIGSTOP)
        else:
            recipient.kill()
            recipient.wait(timeout=10)
        try:
            recent = create_table(latest)
            recent_snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
            assert any(
                int(row["table_id"]) == recent for row in recent_snapshot["tables"]
            )
            recent_index = int(recent_snapshot["status"]["metadata_epoch"])
            # A compacted voter keeps the command at the checkpoint boundary.
            # If the only missed commit were that command, the live recipient
            # could learn it and its suffix without installing any snapshot.
            # Force a distinct, later cut before reopening the donor.
            boundary = create_table(f"checkpoint_boundary_{uuid.uuid4().hex[:8]}")
            boundary_snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
            assert any(
                int(row["table_id"]) == boundary for row in boundary_snapshot["tables"]
            )
            boundary_index = int(boundary_snapshot["status"]["metadata_epoch"])
            assert boundary_index > recent_index
            assert checkpoint_index(source_selector.read_bytes()) < recent_index
            cluster.metadata_procs[0].kill()
            cluster.metadata_procs[0].wait(timeout=10)
            cluster.restart_crashed_node(metadata=True, index=0, startup_timeout_s=45)
            cold_selection = source_selector.read_bytes()
            assert checkpoint_index(cold_selection) >= boundary_index

            # The recipient has only the compacted donor to fill its gap.
            cluster.metadata_procs[1].kill()
            cluster.metadata_procs[1].wait(timeout=10)
            # Simulate a previous transfer interrupted before a valid marker
            # reached disk. Neither the extra tail nor a torn offset can be
            # trusted when the same voter resumes or reopens its replica.
            partial = receiver_selector.with_name("quepaxa-voter-snapshot.partial")
            progress = partial.with_name(partial.name + ".progress")
            partial.touch(mode=0o600, exist_ok=False)
            with partial.open("r+b") as spool:
                spool.write(b"unverified catalog bytes")
                spool.truncate(64 * 1024 * 1024)
            if not paused:
                progress.touch(mode=0o600, exist_ok=False)
                progress.write_bytes(b"QPSPOOL1" + bytes(73))
            if paused:
                # Allow the recipient to fetch the donor's checkpoint before
                # accepting proposals above that checkpoint. A live voter
                # must preserve any such promises made during the transfer.
                cluster.metadata_peer_links.partition(3, inbound_only=True)
                recipient.send_signal(signal.SIGCONT)
                paused = False

                def donor_checkpoint_installed():
                    assert recipient.poll() is None, cluster.debug_logs()
                    try:
                        selection = receiver_selector.read_bytes()
                    except FileNotFoundError:
                        return False
                    return (
                        selection[:4] == b"QWG2"
                        and int.from_bytes(selection[60:68], "little") >= boundary_index
                    )

                assert wait_until(donor_checkpoint_installed, timeout_s=45), (
                    cluster.debug_logs()
                )
                cluster.metadata_peer_links.partition()
                assert cluster.metadata_procs[2] is recipient
            else:
                cluster.restart_crashed_node(
                    metadata=True, index=2, startup_timeout_s=45
                )
                selection = receiver_selector.read_bytes()
                assert selection[:4] == b"QWG2"
                assert int.from_bytes(selection[60:68], "little") >= boundary_index
            assert not partial.exists()
            assert not progress.exists()
        finally:
            if paused and recipient.poll() is None:
                recipient.send_signal(signal.SIGCONT)

        def recovered_snapshot():
            # Publication selects the installation for crash recovery. The
            # voter must still install the projection and learn any tail
            # committed after the checkpoint before serving a strong read.
            response = cluster.metadata_snapshot_response(2, request_timeout_s=10)
            if response.status_code == 503 and response.text.strip() == (
                "metadata authority unavailable"
            ):
                return None
            assert response.status_code == 200, response.text
            tables = {int(row["table_id"]) for row in response.json()["tables"]}
            # A successful linearizable read may never omit any of the commits.
            assert {first, recent, boundary} <= tables
            return True

        assert wait_until(recovered_snapshot, timeout_s=30), cluster.debug_logs()

        later = create_table(f"recovered_catalog_{uuid.uuid4().hex[:8]}")
        assert any(
            int(row["table_id"]) == later
            for row in cluster.metadata_snapshot(2, request_timeout_s=5)["tables"]
        )


@_replication_backends(auth_enabled=True)
def test_distributed_document_truncate(three_by_three_backup_cluster):
    """Publication replaces the owner and its timeline without copying old rows."""
    cluster = three_by_three_backup_cluster
    table = f"truncated_{uuid.uuid4().hex[:12]}"
    schema = {
        "storage_mode": "document",
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {"title": {"type": "text"}},
                    "additionalProperties": True,
                }
            }
        },
    }
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def topology():
            return cluster.fully_replicated_topology(table, shard_count=1)

        def replacement():
            if not cluster.refresh_table_identity(table, session):
                return None
            if cluster.table_ids[table] == before[0]:
                return None
            return topology()

        def rows(origin):
            return _execute_distributed_sql(
                cluster,
                session,
                origin,
                f"SELECT _id, title FROM {table} ORDER BY _id",
                retry_precommit_read=True,
            )["rows"]

        _create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "schema": schema}
        )
        before = wait_until(topology, timeout_s=60)
        assert before, cluster.debug_logs()
        _seed_cluster_docs_when_writable(
            cluster,
            session,
            table,
            {"a": {"title": "before"}, "b": {"title": "discarded"}},
            sync_level="full_index",
        )
        assert rows(cluster.data_api_urls[1]) == [["a", "before"], ["b", "discarded"]]

        # Both pending and admission_unknown carry a durable job identity.
        # Resolve that job rather than submitting a second TRUNCATE.
        statement = f"TRUNCATE TABLE {table}"
        response = session.post(
            cluster.data_api_urls[0] + "/sql", json={"statement": statement}, timeout=30
        )
        assert response.status_code in (202, 409), response.text
        result = response.json()
        assert result["command_tag"] == "DDL PENDING", result
        receipt = result["ddl_receipt"]
        assert receipt["state"] == (
            "pending" if response.status_code == 202 else "admission_unknown"
        ), receipt
        wait_for_ddl_restore(cluster, session, statement, receipt)
        after = wait_until(replacement, timeout_s=60)
        assert after and before[1].isdisjoint(after[1]), (
            before,
            after,
            cluster.debug_logs(),
        )
        assert rows(cluster.data_api_urls[2]) == []
        _seed_cluster_docs_when_writable(
            cluster,
            session,
            table,
            {"a": {"title": "after"}},
            sync_level="full_index",
            api_url=cluster.data_api_urls[2],
        )
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        # Recover the replacement with the original ingress and metadata
        # voter offline. Then require the lagging voters to catch up too.
        cluster.assert_processes_alive(offline_metadata=0, offline_data=(0,))
        for origin in cluster.data_api_urls[1:]:
            assert rows(origin) == [["a", "after"]]
        cluster.restart_crashed_node(metadata=True, index=0)
        cluster.restart_crashed_node(metadata=False, index=0)
        assert wait_until(replacement, timeout_s=60) == after, cluster.debug_logs()
        for origin in cluster.data_api_urls:
            assert rows(origin) == [["a", "after"]]


@both_replication_backends
def test_distributed_sql_scope_retirement(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    database = f"retire_{uuid.uuid4().hex[:12]}"
    namespace = "retired"
    db_path = f"/databases/{database}"
    retired_table = f"{db_path}/namespaces/{namespace}/tables/events"
    preserved_table = f"{db_path}/namespaces/public/tables/sentinel"
    writer = cluster.data_api_urls[0]
    row_key = "doc:one"
    document = {"title": "before retirement"}

    with requests.Session() as session:

        def post(path, body):
            response = session.post(writer + path, json=body, timeout=15)
            assert response.ok, (
                f"{path}: {response.status_code} {response.text}\n{cluster.debug_logs()}"
            )
            return response.json()

        last_receipt = None

        def retired(token, origins):
            nonlocal last_receipt
            for base in origins:
                try:
                    response = session.post(
                        base + "/sql/operations/status",
                        json={"recovery_token": token},
                        timeout=5,
                    )
                except (requests.ConnectionError, requests.Timeout):
                    continue
                last_receipt = {"status": response.status_code}
                if response.status_code in (404, 503):
                    continue
                response.raise_for_status()
                result = response.json()
                last_receipt["state"] = result.get("state")
                last_receipt["diagnostic"] = result.get("diagnostic")
                assert result["state"] != "rejected", result
                if result["state"] == "committed":
                    assert int(result["catalog_revision"]) > 0, result
                    return result
            return None

        def retire(statement, target_database):
            result = post("/sql", {"database": target_database, "statement": statement})
            token = result["catalog_receipt"]["recovery_token"]
            assert wait_until(
                lambda: retired(token, cluster.data_api_urls),
                timeout_s=90,
                interval_s=0.5,
            ), (
                f"{statement} did not commit, last observation {last_receipt}\n"
                f"{cluster.debug_logs()}"
            )
            return token

        original = post(db_path, {})
        post(f"{db_path}/namespaces/{namespace}", {})
        for table in (retired_table, preserved_table):
            post(table, {"num_shards": 1})

            def seed(table=table):
                response = session.post(
                    writer + table + "/batch",
                    json={"inserts": {row_key: document}, "sync_level": "write"},
                    timeout=10,
                )
                if (
                    response.status_code == 503
                    and response.text.strip() == "write unavailable"
                ):
                    return False
                response.raise_for_status()
                return True

            assert wait_until(seed, timeout_s=30, interval_s=0.25), cluster.debug_logs()

        schema_receipt = retire(f"DROP SCHEMA {namespace} CASCADE", database)
        reader = cluster.data_api_urls[1]

        def namespace_retired():
            response = session.get(reader + retired_table, timeout=5)
            if response.status_code != 404:
                if response.status_code != 503:
                    response.raise_for_status()
                return False
            survivor = session.get(
                reader + preserved_table + "/documents/" + row_key,
                params={"consistency": "read_index"},
                timeout=5,
            )
            if survivor.status_code in (404, 503):
                return False
            survivor.raise_for_status()
            assert survivor.json() == document, survivor.text
            return True

        assert wait_until(namespace_retired, timeout_s=30, interval_s=0.5), (
            cluster.debug_logs()
        )
        database_receipt = retire(f"DROP DATABASE {database} WITH (FORCE)", "default")
        replacement = post(db_path, {})
        assert replacement["database_id"] != original["database_id"]
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        survivors = cluster.data_api_urls[1:]
        for base in survivors:
            for token in (schema_receipt, database_receipt):
                assert wait_until(
                    lambda token=token, base=base: retired(token, (base,)),
                    timeout_s=30,
                    interval_s=0.25,
                ), cluster.debug_logs()

            fresh = session.get(base + db_path, timeout=5)
            fresh.raise_for_status()
            assert fresh.json()["database_id"] == replacement["database_id"]
            for table in (retired_table, preserved_table):
                missing = session.get(base + table, timeout=5)
                assert missing.status_code == 404, missing.text

        assert cluster.metadata_procs[0].poll() is not None
        assert cluster.data_procs[0].poll() is not None


def test_catalog_rename_restart_and_placement(stateful_api):
    api = stateful_api
    suffix = uuid.uuid4().hex[:12]
    database = "catalog_" + suffix
    renamed = database + "_renamed"
    tablespace = "policy_" + suffix
    api.post(f"/databases/{database}", {})
    api.post(f"/databases/{database}/namespaces/serving", {})
    api.post(
        f"/tablespaces/{tablespace}",
        {
            "placement_policy_json": json.dumps(
                {"min_ranges": 2, "desired_replica_count": 1}
            ),
        },
    )
    api.put(f"/databases/{database}/tablespace", {"tablespace_name": tablespace})
    path = f"/databases/{database}/namespaces/serving/tables/events"
    created = api.post(path, {})
    assert len(created["shards"]) == 2
    assert isinstance(created["table_id"], str)
    api.post(
        path + "/batch",
        {"inserts": {"doc1": {"title": "hello"}}, "sync_level": "full_index"},
    )
    api.post(path + "/rename", {"name": "logs"})
    api.post(f"/databases/{database}/namespaces/serving/rename", {"name": "reports"})
    api.post(f"/databases/{database}/rename", {"name": renamed})
    target = f"{renamed}.reports.logs"
    target_path = f"/databases/{renamed}/namespaces/reports/tables/logs"
    assert api.get(f"{target_path}")["table_id"] == created["table_id"]
    assert api.get(f"{target_path}/documents/doc1") == {"title": "hello"}
    result = api.post(
        f"{target_path}/query", {"full_text_search": {"match_all": {}}, "limit": 10}
    )
    assert result["responses"][0]["table"] == target
    mcp_url = api.url.removesuffix("/db/v1") + "/mcp/v1"
    initialized = api.s.post(
        mcp_url,
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        timeout=10,
    )
    initialized.raise_for_status()
    described = api.s.post(
        mcp_url,
        headers={"Mcp-Session-Id": initialized.headers["Mcp-Session-Id"]},
        json={
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "describe_table",
                "arguments": {
                    "database": renamed,
                    "namespace": "reports",
                    "tableName": "logs",
                },
            },
        },
        timeout=10,
    )
    described.raise_for_status()
    content = described.json()["result"]
    assert not content.get("isError", False), content
    assert json.loads(content["content"][0]["text"])["name"] == target
    assert api._request("GET", path).status_code == 404
    assert api._request("DELETE", f"/databases/{renamed}").status_code == 409
    assert api._request("DELETE", f"/tablespaces/{tablespace}").status_code == 409
    assert all(item["table_id"] != created["table_id"] for item in api.get("/tables"))
    api.restart_server()
    assert api.get(f"{target_path}")["table_id"] == created["table_id"]
    assert api.get(f"{target_path}/documents/doc1") == {"title": "hello"}
    api.delete(f"{target_path}")
    api.delete(f"/databases/{renamed}")
    api.delete(f"/tablespaces/{tablespace}")


@pytest.mark.parametrize("long_names", [False, True])
def test_catalog_restore_to_qualified_destination(backup_api, long_names):
    _assert_table_restore(backup_api, long_names=long_names)


# Backup freezes require every voter to support protected snapshots.
@_replication_backends()
@pytest.mark.parametrize("scoped", [False, True])
def test_distributed_table_restore_preserves_destination_identity(
    three_by_three_backup_cluster, replicated_api, scoped
):
    _assert_table_restore(
        replicated_api, cluster=three_by_three_backup_cluster, scoped=scoped
    )


def _assert_table_restore(api, *, cluster=None, scoped=True, long_names=False):
    database = "restore_" + uuid.uuid4().hex[:12]
    if long_names:
        database = database.ljust(128, "a")
    destination = "destination".ljust(255, "a") if long_names else "destination"
    if scoped:
        api.post(f"/databases/{database}", {})
    namespace = f"/databases/{database}/namespaces/public" if scoped else ""
    path = namespace + "/tables"
    definition = {"num_shards": 1, "storage": {"dense_embeddings": "primary_lsm"}}
    if cluster is None:
        api.post(path + "/source", definition)
    else:
        _create_cluster_table_when_admitted(
            cluster, api.s, "source", definition, namespace_path=namespace
        )
        read_committed_document(api, path + "/source/documents/probe", 404)
    api.post(
        path + "/source/batch",
        {"inserts": {"doc1": {"title": "restored"}}, "sync_level": "full_index"},
    )
    # The distributed reclaimer can write a cursor until the cluster stops.
    repository = (
        nullcontext(tempfile.mkdtemp(prefix="catalog-backup-", dir=cluster.root))
        if cluster is not None
        else tempfile.TemporaryDirectory(prefix="antfly-catalog-backup-")
    )
    with repository as directory:
        body = {
            "backup_id": "catalog",
            "location": Path(directory).resolve().as_uri(),
            "connection": "e2e-backups",
        }
        try:
            api.post(path + "/source/backup", body)
        except requests.HTTPError as exc:
            # The public response deliberately omits the internal error.
            # Preserve the server's failure class before fixture teardown.
            if cluster is not None and exc.response.status_code == 500:
                raise AssertionError(cluster.debug_logs()) from exc
            raise
        control = api
        if cluster is not None:
            if cluster.backend == "raft":
                url = cluster.metadata_leader_public_url()
            else:
                owner = wait_until(
                    cluster.quepaxa_metadata_work_owner_once,
                    timeout_s=30,
                    ready_when=lambda value: value is not None,
                )
                assert owner is not None, cluster.debug_logs()
                url = cluster.metadata_public_urls[owner]
            control = type(api)(api.s, url, None)
        response = api.s.post(
            control.url + path + f"/{destination}/restore",
            json=body,
            headers={"Idempotency-Key": "catalog-restore"},
            timeout=30,
        )
        assert response.status_code == 202, response.text
        accepted = response.json()
        assert accepted["table_name"] == (
            f"{database}.public.{destination}" if scoped else destination
        )

        completed = _wait_for_terminal_restore_job(control, response, timeout_s=60)
        assert completed["phase"] == "succeeded", (
            json.dumps(completed) + (cluster or api).debug_logs()
        )
        assert read_committed_document(
            api, path + f"/{destination}/documents/doc1"
        ) == {"title": "restored"}
        assert api.get(path + "/source/documents/doc1") == {"title": "restored"}
        assert (
            api.get(path + "/source")["table_id"]
            != api.get(path + f"/{destination}")["table_id"]
        )
        replay = api.s.post(
            control.url + path + f"/{destination}/restore",
            json=body,
            headers={"Idempotency-Key": "catalog-restore"},
            timeout=30,
        )
        assert replay.status_code == 202, replay.text
        assert replay.json()["job_id"] == accepted["job_id"]
        api.post(
            path + f"/{destination}/batch",
            {"inserts": {"doc2": {"title": "new"}}, "sync_level": "full_index"},
        )
        result = api.post(
            path + f"/{destination}/query",
            {"full_text_search": {"match_all": {}}, "limit": 10},
        )
        assert result["responses"][0]["hits"]["total"]["value"] == 2
    if cluster is not None:
        return
    api.delete(path + "/source")
    api.delete(path + f"/{destination}")
    api.delete(f"/databases/{database}")


def test_catalog_scope_indexes_and_placement_overrides(stateful_api):
    _assert_scoped_placement(stateful_api, replicas=1)


@both_replication_backends
def test_distributed_scope_indexes_and_placement_overrides(
    three_by_three_backup_cluster, replicated_api
):
    _assert_scoped_placement(
        replicated_api, replicas=len(three_by_three_backup_cluster.data_urls)
    )


def _create_scoped_table(api, path, options, *, success=(200, 201)):
    response = api._request("POST", path, options)
    if response.status_code != 202:
        assert response.status_code in success, response.text
        return response.json()
    assert response.json()["status"] in (
        "committed_visibility_pending",
        "committed_repair_required",
    ), response.text

    # A committed create must not be replayed. Observe the original path
    # so a pending create cannot be satisfied by its sibling.
    def observe():
        observed = api._request("GET", path)
        if observed.status_code in (404, 503):
            return None
        assert observed.status_code == 200, observed.text
        return observed.json()

    table = wait_until(observe, timeout_s=30)
    assert table is not None, f"committed table not visible at {path}"
    return table


def _assert_scoped_placement(api, *, replicas):
    database = "scopes_" + uuid.uuid4().hex[:12]
    root = f"/databases/{database}"
    assert (
        api._request(
            "GET", "/tables/table:00000000000000000000000000000000"
        ).status_code
        == 404
    )
    api.post(root, {})
    for namespace in ("left", "right"):
        api.post(root + f"/namespaces/{namespace}", {})
    policies = {database + "_db": 2, database + "_ns": 3, database + "_table": 1}
    for name, ranges in policies.items():
        api.post(
            f"/tablespaces/{name}",
            {
                "placement_policy_json": json.dumps(
                    {"min_ranges": ranges, "desired_replica_count": replicas}
                )
            },
        )
    api.put(root + "/tablespace", {"tablespace_name": database + "_db"})
    bound = api.get(root)
    assert bound["tablespace_name"] == database + "_db"
    assert bound in api.get("/databases")
    original = api.get("/tablespaces/" + database + "_ns")
    assert json.loads(original["placement_policy_json"])["min_ranges"] == 3
    left = root + "/namespaces/left"
    right = root + "/namespaces/right"
    api.put(left + "/tablespace", {"tablespace_name": database + "_ns"})
    left_table = left + "/tables/events"
    right_table = right + "/tables/events"

    left_created = _create_scoped_table(api, left_table, {})
    right_created = _create_scoped_table(api, right_table, {})
    assert len(left_created["shards"]) == 3
    assert len(right_created["shards"]) == 2
    assert left_created["table_id"] != right_created["table_id"]
    nonempty = api._request("DELETE", left)
    assert nonempty.status_code == 409, nonempty.text
    assert nonempty.json()["code"] == "NamespaceNotEmpty", nonempty.text
    override = _create_scoped_table(
        api, left + "/tables/override", {"tablespace_name": database + "_table"}
    )
    assert len(override["shards"]) == 1
    for path, scope in ((left_table, "left"), (right_table, "right")):
        if replicas > 1:
            read_committed_document(api, path + "/documents/same_key", 404)
        api.post(
            path + "/batch",
            {"inserts": {"same_key": {"scope": scope}}, "sync_level": "full_index"},
        )
        assert api.get(path + "/documents/same_key") == {"scope": scope}
    for path, expected in ((left, {"events", "override"}), (right, {"events"})):
        assert {
            table["name"].split(".")[-1] for table in api.get(path + "/tables")
        } == expected
    api.post(
        left_table + "/indexes/vectors",
        {
            "type": "embeddings",
            "external": True,
            "dimension": 8,
            "distance_metric": "cosine",
        },
    )
    assert api.get(left_table + "/indexes/vectors")["config"]["name"] == "vectors"
    assert api._request("GET", right_table + "/indexes/vectors").status_code == 404
    api.delete(left_table + "/indexes/vectors")
    assert api._request("GET", left_table + "/indexes/vectors").status_code == 404
    renamed_policy = database + "_renamed"
    api.post("/tablespaces/" + database + "_ns/rename", {"name": renamed_policy})
    renamed = api.get("/tablespaces/" + renamed_policy)
    assert renamed == {**original, "name": renamed_policy}
    policies_after = api.get("/tablespaces")
    assert [
        p for p in policies_after if p["tablespace_id"] == original["tablespace_id"]
    ] == [renamed]
    assert api._request("GET", "/tablespaces/" + database + "_ns").status_code == 404
    assert (
        next(ns for ns in api.get(root + "/namespaces") if ns["name"] == "left")[
            "tablespace_name"
        ]
        == renamed_policy
    )
    in_use = api._request("DELETE", "/tablespaces/" + renamed_policy)
    assert in_use.status_code == 409, in_use.text
    assert in_use.json()["code"] == "TablespaceInUse", in_use.text
    api.delete(left + "/tablespace")
    inherited = _create_scoped_table(api, left + "/tables/inherited", {})
    assert len(inherited["shards"]) == 2
    # Parent changes are defaults for future creation, not implicit resharding.
    assert len(api.get(left_table)["shards"]) == 3
    api.put(left_table + "/tablespace", {"tablespace_name": database + "_table"})
    api.delete(left_table + "/tablespace")
    api.delete(root + "/tablespace")
    unbound = api.get(root)
    assert unbound["database_id"] == bound["database_id"]
    assert unbound.get("tablespace_name") is None
    assert unbound in api.get("/databases")
    assert len(api.get(right_table)["shards"]) == 2
    for path in (
        left_table,
        right_table,
        left + "/tables/override",
        left + "/tables/inherited",
    ):
        api.delete(path)
    api.delete(root)
    for name in (database + "_db", renamed_policy, database + "_table"):
        api.delete("/tablespaces/" + name)


@pytest.mark.reuse_antfly_process
@pytest.mark.parametrize(
    "name",
    [
        "tenant.public.events",
        "sales/archive",
        "sales archive",
        "*",
        "table:legacy",
        "9events",
        "x" * 255,
    ],
)
def test_catalog_literal_table_names(stateful_api, name):
    api = stateful_api
    path = "/tables/" + quote(name, safe="")
    created = api.post(path, {"num_shards": 1})
    try:
        api.post(
            path + "/batch",
            {"inserts": {"row": {"name": name}}, "sync_level": "full_index"},
        )
        assert api.get(path + "/documents/row") == {"name": name}
        result = api.post(
            path + "/query", {"full_text_search": {"match_all": {}}, "limit": 10}
        )
        assert result["responses"][0]["table"] == name
        assert result["responses"][0]["hits"]["hits"][0]["_id"] == "row"
        assert any(
            item["name"] == name and item["table_id"] == created["table_id"]
            for item in api.get("/tables")
        )
    finally:
        api.delete(path)


@pytest.mark.parametrize("num_shards", [1, 8])
def test_catalog_scoped_join_keeps_literal_lookalikes_separate(
    stateful_api, num_shards
):
    _assert_scoped_joins(stateful_api, num_shards)


@both_replication_backends
@pytest.mark.parametrize("num_shards", [1, 8])
def test_distributed_scoped_join_keeps_literal_lookalikes_separate(
    three_by_three_backup_cluster, replicated_api, num_shards
):
    _assert_scoped_joins(
        replicated_api, num_shards, cluster=three_by_three_backup_cluster
    )


def _assert_scoped_joins(api, num_shards, *, cluster=None):
    database = "joins_" + uuid.uuid4().hex[:12]
    root = f"/databases/{database}"
    api.post(root, {})
    scoped = root + "/namespaces/public/tables/customers"
    literal = f"{database}.public.customers"
    literal_path = "/tables/" + literal
    docs = root + "/namespaces/public/tables/docs"
    # One replica forces broadcast joins to contact other owners in a cluster.
    # A replica on every node would hide a coordinator doing local admission.
    tablespace = database + "_single_replica"
    api.post(
        "/tablespaces/" + tablespace,
        {"placement_policy_json": json.dumps({"desired_replica_count": 1})},
    )
    groups = set()
    for path in (scoped, literal_path, docs):
        created = _create_scoped_table(
            api, path, {"num_shards": num_shards, "tablespace_name": tablespace}
        )
        assert len(created["shards"]) == num_shards
        groups.update(map(int, created["shards"]))
    assert len(groups) == 3 * num_shards
    try:
        for path, name in ((scoped, "scoped"), (literal_path, "literal")):
            api.post(
                path + "/batch",
                {"inserts": {"customer": {"name": name}}, "sync_level": "full_index"},
            )
        api.post(
            docs + "/batch",
            {
                "inserts": {"doc": {"customer_id": "customer"}},
                "sync_level": "full_index",
            },
        )
        if cluster is not None:
            # The tablespace asks for one actual voter per range. Restart
            # every store because no other replica can serve these rows.
            def single_voters():
                for view in cluster.metadata_snapshots(annotate_names=False):
                    if not view:
                        continue
                    voters = [
                        (
                            int(row["record"]["group_id"]),
                            int(row["record"]["local_node_id"]),
                        )
                        for row in view["placement_intents"]
                        if int(row["record"]["group_id"]) in groups
                    ]
                    if {group for group, _ in voters} == groups:
                        assert len(voters) == len(groups), voters
                        return sorted(voters)
                return None

            before = wait_until(single_voters, timeout_s=30)
            assert before, cluster.debug_logs()
            cluster.restart_cold_majority(
                metadata=False, voters=range(len(cluster.data_procs))
            )
            for path, name in ((scoped, "scoped"), (literal_path, "literal")):
                assert read_committed_document(api, path + "/documents/customer") == {
                    "name": name
                }
            assert read_committed_document(api, docs + "/documents/doc") == {
                "customer_id": "customer"
            }
            assert wait_until(single_voters, timeout_s=30) == before

        def check_plan(response):
            assert response["table"] == f"{database}.public.docs"
            assert response["profile"]["plan"][0] == {
                "source": {"table": response["table"]}
            }
            assert "table:" not in json.dumps(response)

        plain = {"full_text_search": {"match_all": {}}, "profile": True}
        check_plan(api.post(docs + "/query", plain)["responses"][0])

        for target, expected in (
            ({"right_table": literal}, "literal"),
            ({"right_target": {"database": database, "table": "customers"}}, "scoped"),
        ):
            for strategy in ("index_lookup", "broadcast", "shuffle"):
                body = {
                    "full_text_search": {"match_all": {}},
                    "limit": 10,
                    "profile": True,
                    "join": {
                        "strategy_hint": strategy,
                        **target,
                        "on": {"left_field": "customer_id", "right_field": "_id"},
                        "right_fields": ["name"],
                    },
                }
                response = api.post(docs + "/query", body)["responses"][0]
                check_plan(response)
                profile = response["profile"]["join"]
                assert profile["strategy_used"] == strategy, profile
                assert profile["planner_used_stats"] is True
                assert profile["rows_matched"] == 1
                assert not profile.get("forced_broadcast_fallback", False)
                if strategy == "shuffle":
                    assert profile["shuffle_partitions"] > 0
                    assert profile["worker_attempts"]
                hits = response["hits"]["hits"]
                assert len(hits) == 1, response
                assert hits[0]["_source"][literal + ".name"] == expected
        both = {
            "full_text_search": {"match_all": {}},
            "join": {
                "right_table": literal,
                "right_target": {"database": database, "table": "customers"},
                "on": {"left_field": "customer_id", "right_field": "_id"},
            },
        }
        assert (
            api.s.post(api.url + docs + "/query", json=both, timeout=30).status_code
            == 400
        )
    finally:
        for path in (scoped, literal_path, docs):
            api.delete(path)
        api.delete(root)
        api.delete("/tablespaces/" + tablespace)


def test_catalog_cluster_backup_retains_scope_and_literal_names(backup_api):
    api = backup_api
    database = "archive_" + uuid.uuid4().hex[:12]
    api.post(f"/databases/{database}", {})
    literal = " sales/archive.v1, west "
    display_collision = f"{database}.public.{literal}"
    paths = [
        "/tables/" + quote(literal, safe=""),
        f"/databases/{database}/namespaces/public/tables/" + quote(literal, safe=""),
        "/tables/" + quote(display_collision, safe=""),
    ]
    for index, path in enumerate(paths):
        # Snapshot qualification requires primary ownership, including scoped
        # tables now covered by the standalone vector-storage creation policy.
        api.post(path, {"storage": {"dense_embeddings": "primary_lsm"}})
        api.post(
            path + "/batch",
            {"inserts": {"doc": {"scope": index}}, "sync_level": "full_index"},
        )
    with tempfile.TemporaryDirectory(prefix="antfly-catalog-cluster-") as directory:
        location = Path(directory).as_uri()
        backup = api.cluster_backup(backup_id="catalog-cluster", location=location)
        assert {table["name"] for table in backup["tables"]} == {
            literal,
            f"{database}.public.{literal}",
        }
        listed = next(
            item
            for item in api.list_backups(location=location)["backups"]
            if item["backup_id"] == "catalog-cluster"
        )
        selectors = listed["table_selectors"]
        assert [item["name"] for item in selectors] == listed["tables"]
        collisions = [
            item["selector"] for item in selectors if item["name"] == display_collision
        ]
        assert len(set(collisions)) == 2
        other_location = (Path(directory) / "other").as_uri()
        api.cluster_backup(backup_id="catalog-cluster", location=other_location)
        rejected = api.s.post(
            f"{api.url}/restore",
            json={
                "backup_id": "catalog-cluster",
                "location": other_location,
                "connection": E2E_BACKUP_CONNECTION,
                "restore_mode": "overwrite",
                "table_names": [collisions[0]],
            },
            timeout=30,
        )
        assert rejected.status_code == 400, rejected.text
        assert "backup table selection" in rejected.text
        # The API assertions below exercise the durable manifest after names
        # have disappeared from the live catalog; they cannot pass through a
        # cache of existing bindings.
        for path in paths:
            api.delete(path)
        command = subprocess.run(
            [
                api._server.binary,
                "--no-agent",
                "--output",
                "json",
                "restore",
                "--backup-id",
                "catalog-cluster",
                "--connection",
                E2E_BACKUP_CONNECTION,
                "--location",
                location,
                "--url",
                api._server.url,
                "--mode",
                "fail_if_exists",
                "--tables",
                ",".join(item["selector"] for item in selectors),
                "--wait",
            ],
            capture_output=True,
            check=False,
            text=True,
            timeout=120,
        )
        assert command.returncode == 0, command.stderr + api.debug_logs()
        assert json.loads(command.stdout)["result"]["committed_table_count"] == 3
        for index, path in enumerate(paths):
            assert api.get(path + "/documents/doc") == {"scope": index}
        request = {
            "backup_id": "catalog-cluster",
            "location": other_location,
            "connection": E2E_BACKUP_CONNECTION,
            "restore_mode": "skip_if_exists",
        }
        headers = {"Idempotency-Key": f"{database}-archive-replay"}
        accepted = api.s.post(
            f"{api.url}/restore", json=request, headers=headers, timeout=30
        )
        assert accepted.status_code == 202, accepted.text
        job_id = accepted.json()["job_id"]

        def terminal():
            job = api.get(f"/restore/jobs/{job_id}")
            return job if job["phase"] in {"succeeded", "failed", "cancelled"} else None

        completed = wait_until(terminal, timeout_s=60, interval_s=0.1)
        assert completed["phase"] == "succeeded", json.dumps(completed)
        (Path(directory) / "other").rename(Path(directory) / "moved")
        replay = api.s.post(
            f"{api.url}/restore", json=request, headers=headers, timeout=30
        )
        assert replay.status_code == 202, replay.text
        assert replay.json()["job_id"] == job_id
        assert replay.json()["phase"] == "succeeded"
    for path in paths:
        api.delete(path)
    api.delete(f"/databases/{database}")


def test_catalog_ddl_burst_recovers_exact_resource_identities(stateful_api):
    """Tenant provisioning, rename, and offboarding survive one restart."""
    api = stateful_api
    prefix = "catalog_burst_" + uuid.uuid4().hex[:10]
    survivors = {}
    retired = []
    for i in range(12):
        name = f"{prefix}_{i}"
        created = api.post(f"/databases/{name}", {})
        renamed = name + "_renamed"
        api.post(f"/databases/{name}/rename", {"name": renamed})
        assert api._request("GET", f"/databases/{name}").status_code == 404
        if i % 3 == 0:
            api.delete(f"/databases/{renamed}")
            retired.append(renamed)
        else:
            survivors[renamed] = created["database_id"]
            api.post(f"/databases/{renamed}/namespaces/temporary", {})
            api.delete(f"/databases/{renamed}/namespaces/temporary")
    api.restart_server()
    for name in retired:
        assert api._request("GET", f"/databases/{name}").status_code == 404
    for name, identity in survivors.items():
        assert api.get(f"/databases/{name}")["database_id"] == identity
        namespaces = api.get(f"/databases/{name}/namespaces")
        assert {row["name"] for row in namespaces} == {"public"}
        api.delete(f"/databases/{name}")


def test_concurrent_catalog_drop_never_reclassifies_private_tables(stateful_api):
    api = stateful_api
    database = "private_" + uuid.uuid4().hex[:12]
    api.post(f"/databases/{database}", {})
    marker = "private listing " + database
    stopped = threading.Event()
    ready = threading.Barrier(5, timeout=30)

    def list_default():
        with requests.Session() as client:
            client.headers.update(api.s.headers)
            ready.wait()
            while not stopped.is_set():
                response = client.get(api.url + "/tables", timeout=30)
                response.raise_for_status()
                assert all(row.get("description") != marker for row in response.json())

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            readers = [pool.submit(list_default) for _ in range(4)]
            try:
                ready.wait()
                for i in range(40):
                    path = f"/databases/{database}/namespaces/public/tables/t{i}"
                    api.post(path, {"description": marker})
                    api.delete(path)
            finally:
                stopped.set()
                for reader in readers:
                    reader.result()
    finally:
        api.delete(f"/databases/{database}")


def test_catalog_pagination_preserves_scope_order_and_detects_ddl(stateful_api):
    _assert_catalog_pagination(stateful_api, [stateful_api.url])


def _assert_catalog_pagination(api, gateways):
    database = "pages_" + uuid.uuid4().hex[:12]
    api.post(f"/databases/{database}", {})
    path = f"/databases/{database}/namespaces/public/tables"
    names = [
        "item_" + name for name in ("z", "a/b", "a*", "a.b", "one", "two", "three")
    ]
    try:
        for name in names:
            api.post(path + "/" + quote(name, safe=""), {"num_shards": 1})
        rejected = api._request("DELETE", f"/databases/{database}")
        assert rejected.status_code == 409, rejected.text
        assert rejected.json()["code"] == "DatabaseNotEmpty", rejected.text
        seen = []
        cursor = None
        first_cursor = None
        for page in range(len(names) + 1):
            params = {"limit": 2, "prefix": "item_"}
            if cursor:
                params["cursor"] = cursor
            response = api.s.get(
                gateways[page % len(gateways)] + path, params=params, timeout=30
            )
            assert response.status_code == 200, response.text
            rows = response.json()
            assert len(rows) <= 2
            seen.extend(row["name"] for row in rows)
            cursor = response.headers.get("X-Antfly-Next-Cursor")
            first_cursor = first_cursor or cursor
            if not cursor:
                break
        else:
            pytest.fail("pagination failed to terminate")
        assert seen == sorted(names)
        assert len({row["table_id"] for row in api.get(path)}) == len(names)
        assert first_cursor
        for params in (
            {"limit": 0},
            {"limit": 1001},
            {"limit": "bad"},
            {"cursor": "!!!"},
            {"cursor": first_cursor, "prefix": "other"},
        ):
            response = api.s.get(api.url + path, params=params, timeout=30)
            assert response.status_code == 400, response.text
        api.post(path + "/new", {"num_shards": 1})
        response = api.s.get(
            gateways[-1] + path,
            params={"cursor": first_cursor, "prefix": "item_"},
            timeout=30,
        )
        assert response.status_code == 409, response.text
        assert response.headers["Content-Type"].startswith("application/json")
        assert "restart pagination" in response.json()["error"]
        assert len(api.get(path)) == len(names) + 1
    finally:
        for row in api.get(path):
            api.delete(path + "/" + quote(row["name"], safe=""))
        api.delete(f"/databases/{database}")


def test_catalog_failures_use_shared_error_contract(stateful_api):
    _assert_catalog_errors(stateful_api)


def _assert_catalog_errors(api):
    name = "catalog_errors_" + uuid.uuid4().hex[:10]
    response = api._request("GET", f"/databases/{name}")
    assert response.status_code == 404
    assert response.json() == {"error": "CatalogNotFound", "code": "CatalogNotFound"}
    api.post(f"/databases/{name}", {})
    try:
        response = api._request("POST", f"/databases/{name}", payload={})
        assert response.status_code == 409
        assert response.json() == {
            "error": "CatalogAlreadyExists",
            "code": "CatalogAlreadyExists",
        }
    finally:
        api.delete(f"/databases/{name}")


def test_catalog_relational_rows_keep_scope_and_identity_after_rename(stateful_api):
    _assert_scoped_relational_rows(stateful_api)


@both_replication_backends
def test_distributed_relational_rows_keep_scope_and_identity_after_rename(
    three_by_three_backup_cluster, replicated_api
):
    _assert_scoped_relational_rows(
        replicated_api, cluster=three_by_three_backup_cluster
    )


def _assert_scoped_relational_rows(api, *, cluster=None):
    database = "relational_" + uuid.uuid4().hex[:10]
    renamed = database + "_renamed"
    api.post(f"/databases/{database}", {})
    path = f"/databases/{database}/namespaces/public/tables/rows"
    schema = {
        "storage_mode": "relational",
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "string", "x-antfly-types": ["keyword"]},
                        "count": {"type": "integer"},
                    },
                    "required": ["id", "count"],
                    "additionalProperties": False,
                }
            }
        },
    }
    created = _create_scoped_table(api, path, {"schema": schema}, success=(201,))
    literal = f"{database}.public.rows"
    api.post(f"/tables/{literal}", {})
    if cluster is not None:
        read_committed_document(api, path + "/documents/row1", 404)
        read_committed_document(api, f"/tables/{literal}/documents/row1", 404)
    api.post(
        f"/tables/{literal}/batch",
        {"inserts": {"row1": {"scope": "literal"}}, "sync_level": "full_index"},
    )
    row = {"id": "row1", "count": 42}
    api.post(path + "/batch", {"inserts": {"row1": row}, "sync_level": "full_index"})
    assert api.get(path + "/documents/row1") == row

    def project_row():
        # This POST only reads the row version. Never replay the conditional
        # mutation below, or retry an empty or incorrect projection.
        response = api._request(
            "POST", path + "/rows/query", payload={"fields": ["id", "count"]}
        )
        if (
            cluster is not None
            and response.status_code == 503
            and response.json() == {"error": "relational read unavailable"}
        ):
            return None
        assert response.status_code == 200, response.text
        return response

    projected = wait_until(project_row, timeout_s=40)
    assert projected is not None, f"relational read unavailable for {path}"
    typed_row = json.loads(projected.text.strip())
    assert typed_row["row"] == row
    row = {"id": "row1", "count": 43}
    api.post(
        path + "/rows/mutate",
        {
            "schema_version": typed_row["schema_version"],
            "mutations": [
                {"key": "row1", "expected_version": typed_row["version"], "row": row}
            ],
            "sync_level": "full_index",
        },
    )
    assert api.get(path + "/documents/row1") == row
    assert api.get(f"/tables/{literal}/documents/row1") == {"scope": "literal"}
    result = api.post(
        path + "/query", {"full_text_search": {"match_all": {}}, "limit": 10}
    )
    assert result["responses"][0]["table"] == literal
    api.post(path + "/rename", {"name": "events"})
    api.post(f"/databases/{database}/rename", {"name": renamed})
    destination = f"/databases/{renamed}/namespaces/public/tables/events"
    assert api.get(destination)["table_id"] == created["table_id"]
    if cluster is None:
        api.restart_server()
    else:
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        api = type(api)(api.s, cluster.data_api_urls[1], None)
    assert api.get(destination)["table_id"] == created["table_id"]
    assert read_committed_document(api, destination + "/documents/row1") == row
    assert read_committed_document(api, f"/tables/{literal}/documents/row1") == {
        "scope": "literal"
    }
    if cluster is None:
        api.delete(destination)
        api.delete(f"/databases/{renamed}")
        api.delete(f"/tables/{literal}")


@pytest.mark.parametrize("scoped", [False, True])
def test_catalog_constraint_drop_rejection_preserves_durable_identity(
    stateful_api, scoped
):
    _assert_constraint_drop_rejection(stateful_api, scoped)


@_replication_backends()
@pytest.mark.parametrize("scoped", [False, True])
def test_distributed_constraint_drop_rejection_preserves_durable_identity(
    three_by_three_backup_cluster, replicated_api, scoped
):
    _assert_constraint_drop_rejection(
        replicated_api, scoped, cluster=three_by_three_backup_cluster
    )


def _assert_constraint_drop_rejection(api, scoped, *, cluster=None):
    suffix = uuid.uuid4().hex[:10]
    database = "guarded_" + suffix
    if scoped:
        api.post(f"/databases/{database}", {})
    root = f"/databases/{database}/namespaces/public/tables" if scoped else "/tables"
    parent, child = "parent_" + suffix, "child_" + suffix

    def definition(parent_name=None):
        schema = {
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
        if parent_name is None:
            schema["unique_constraints"] = [{"name": "pk", "columns": ["id"]}]
        else:
            schema["foreign_keys"] = [
                {
                    "name": "parent_fk",
                    "child_columns": ["id"],
                    "parent_table": parent_name,
                    "parent_columns": ["id"],
                }
            ]
        return schema

    identities = {}
    for name, schema in ((parent, definition()), (child, definition(parent))):
        path = root + "/" + name
        created = api.post(path, {"schema": schema, "num_shards": 1})
        if cluster is None:
            identities[name] = created["table_id"]
            assert wait_until(
                lambda path=path: (
                    api.get(path + "/constraints/status").get("state") == "enforced"
                ),
                timeout_s=30,
                retry_not_found=True,
            )
        else:
            wait_for_constraint_activation(cluster, api.s, name, tables_path=root)
            identities[name] = api.get(path)["table_id"]
        api.post(
            path + "/batch", {"inserts": {"row": {"id": 1}}, "sync_level": "full_index"}
        )

    # Table endpoints encode uint64 IDs as decimal strings, cluster ranges as numbers.
    table_ids = sorted(map(int, identities.values()))

    def range_identities():
        ranges = api.get("/cluster")["data"]["ranges"]
        return sorted(
            (row["table_id"], row["range_id"], row["group_id"])
            for row in ranges
            if row["table_id"] in table_ids
        )

    original_ranges = range_identities()
    assert [row[0] for row in original_ranges] == table_ids
    for name in (parent, child):
        rejected = api._request("DELETE", root + "/" + name)
        assert rejected.status_code == 409, rejected.text
        assert "constraint retirement" in rejected.text
    # Rollback must include the logical binding and range rows, both live and
    # after reopen; a refusal is not an ambiguous or partially committed drop.
    for restart in (False, True):
        if restart:
            if cluster is None:
                api.restart_server()
            else:
                cluster.restart_cold_majority(metadata=True)
                cluster.restart_cold_majority(metadata=False)
                api = type(api)(api.s, cluster.data_api_urls[1], None)
        for name in (parent, child):
            path = root + "/" + name
            assert api.get(path)["table_id"] == identities[name]
            assert read_committed_document(api, path + "/documents/row") == {"id": 1}
        assert range_identities() == original_ranges
    ordinary = root + "/ordinary_" + suffix
    if cluster is not None:
        # The two relational tables did not enroll a document decoder. A
        # fresh document timeline needs the missing voter to vote as well.
        # Prove a failed admission leaves the name free before retrying it.
        blocked = api._request("POST", ordinary, {})
        assert blocked.status_code == 503, blocked.text
        assert (
            blocked.headers.get("X-Antfly-Metadata-Mutation-Not-Admitted") == "true"
            or blocked.headers.get("X-Antfly-Raft-Mutation-Outcome") == "not-applied-v1"
        ), (blocked.headers, blocked.text)
        assert api._request("GET", ordinary).status_code == 404
        cluster.restart_crashed_node(metadata=True, index=0)
        cluster.restart_crashed_node(metadata=False, index=0)
        cluster.assert_processes_alive()
    api.post(ordinary, {})
    api.delete(ordinary)
    assert api._request("GET", ordinary).status_code == 404


def test_catalog_mutation_results_keep_resource_and_binding_identities(stateful_api):
    _assert_catalog_identities(stateful_api)


@both_replication_backends
def test_sql_connection_directory_across_gateways(three_by_three_backup_cluster):
    """Unrelated SQL connections can share one replicated directory."""
    cluster = three_by_three_backup_cluster
    gateways = cluster.data_api_urls
    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    def together(pool, action):
        ready = threading.Barrier(len(gateways), timeout=10)

        def run(index):
            ready.wait()
            return action(index)

        return list(pool.map(run, range(len(gateways))))

    def connect(index):
        response = requests.post(
            gateways[index] + "/sql/connections", auth=auth, json={}, timeout=20
        )
        assert response.ok, (response.status_code, response.text, cluster.debug_logs())
        result = response.json()
        assert int(result["owner_node_id"]) == cluster.data_node_ids[index]
        return result["connection_id"]

    def query(index):
        return requests.post(
            gateways[(index + 1) % len(gateways)] + "/sql",
            auth=auth,
            json={"connection_id": connections[index], "statement": "SELECT 1"},
            timeout=20,
        )

    def close(index):
        response = requests.delete(
            gateways[index] + "/sql/connections/" + connections[index],
            auth=auth,
            timeout=35,
        )
        assert response.status_code in (200, 204), (response.text, cluster.debug_logs())

    # No client retries. Each gateway must preserve other gateways' entries
    # while claiming and releasing its own connection.
    with ThreadPoolExecutor(max_workers=len(gateways)) as pool:
        connections = together(pool, connect)
        assert len(set(connections)) == len(gateways)
        for response in together(pool, query):
            assert response.ok, (response.text, cluster.debug_logs())
            assert response.json()["rows"] == [["1"]]
        together(pool, close)
        for response in together(pool, query):
            assert not response.ok and response.json()["code"] == "08003", response.text


@both_replication_backends
def test_distributed_catalog_receipts_and_pagination(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    _assert_catalog_errors(api)
    _assert_catalog_identities(api)
    _assert_catalog_pagination(api, cluster.data_api_urls)


def _assert_catalog_identities(api):
    suffix = uuid.uuid4().hex[:12]
    database, space = "receipt_" + suffix, "space_" + suffix
    first = api.post(f"/databases/{database}", {})
    namespace = api.post(f"/databases/{database}/namespaces/reports", {})
    tablespace = api.post(f"/tablespaces/{space}", {})
    bound = api.put(
        f"/databases/{database}/namespaces/reports/tablespace",
        {"tablespace_name": space},
    )
    assert bound["namespace_id"] == namespace["namespace_id"]
    assert bound["database_id"] == first["database_id"]
    assert bound["database_name"] == database
    assert bound["tablespace_name"] == tablespace["name"]
    api.delete(f"/databases/{database}/namespaces/reports")
    replacement_namespace = api.post(f"/databases/{database}/namespaces/reports", {})
    assert replacement_namespace["namespace_id"] != namespace["namespace_id"]
    api.delete(f"/databases/{database}")
    replacement = api.post(f"/databases/{database}", {})
    assert replacement["database_id"] != first["database_id"]
    api.delete(f"/databases/{database}")
    api.delete(f"/tablespaces/{space}")


def test_catalog_graph_metric_actions_follow_identity_after_rename(stateful_api):
    _assert_graph_metric_identity(stateful_api)


@both_replication_backends
def test_distributed_graph_metric_actions_follow_identity_after_rename(
    three_by_three_backup_cluster, replicated_api
):
    try:
        _assert_graph_metric_identity(
            replicated_api, cluster=three_by_three_backup_cluster
        )
    except Exception:
        print(three_by_three_backup_cluster.debug_logs())
        raise


def _assert_graph_metric_identity(api, *, cluster=None):
    database = "graph_catalog_" + uuid.uuid4().hex[:12]
    api.post(f"/databases/{database}", {})
    tables = f"/databases/{database}/namespaces/public/tables"
    path = tables + "/documents"
    api.post(path, {"num_shards": 1})
    if cluster is not None:
        read_committed_document(api, path + "/documents/probe", 404)
    # Asynchronous creation may return an admission receipt. Capture
    # identity from the same catalog representation used after recovery.
    original_id = api.get(path)["table_id"]
    api.post(
        path + "/indexes/graph_idx",
        {"type": "graph", "metrics": {"rank": {"kind": "pagerank"}}},
    )
    metric = "/indexes/graph_idx/graph-metrics/rank"
    query = {
        "limit": 0,
        "graph_metric": {"index": "graph_idx", "metric": "rank", "top_k": 10},
    }

    def require_replica_publications(table_id, voters, *, paused, previous=None):
        # Pause replicates the scheduling decision. The scores themselves
        # are replica-local. Confirm that each member of the next cold
        # majority has published its generation before stopping maintenance.
        snapshot = cluster.metadata_snapshot(voters[0], request_timeout_s=5)
        (physical,) = [
            row["name"]
            for row in snapshot["tables"]
            if int(row["table_id"]) == int(table_id)
        ]
        (group,) = [
            row["group_id"]
            for row in snapshot["ranges"]
            if int(row["table_id"]) == int(table_id)
        ]
        pending = set(voters)
        last = {}
        generations = {}

        def ready():
            for voter in tuple(pending):
                url = (
                    f"{cluster.data_urls[voter]}/internal/v1/groups/{group}"
                    f"/tables/{quote(physical, safe='')}/query"
                )
                response = api.s.post(
                    url, headers=internal_service_headers(), json=query, timeout=5
                )
                if response.status_code in (503, 504):
                    last[voter] = (response.status_code, response.text[:160])
                    continue
                assert response.status_code == 200, (voter, response.text[:160])
                (result,) = response.json()["responses"]
                rank = result["graph_metric_results"]["rank"]
                status = rank["status"]
                last[voter] = (status["state"], status["maintenance_paused"])
                if last[voter] != ("fresh", paused):
                    continue
                nodes = {score["node"] for score in rank["scores"]}
                if nodes != ({"a", "b"} if table_id == default_id else set()):
                    last[voter] = (status["state"], nodes)
                    continue
                generations[voter] = int(status["published_generation"])
                # The public generation names the edge snapshot. An empty
                # graph has a real, queryable publication at generation zero.
                assert (generations[voter] > 0) == bool(nodes)
                if previous is not None:
                    assert generations[voter] == previous[voter]
                pending.remove(voter)
            return not pending

        assert wait_until(ready, timeout_s=30), (pending, last)
        return generations

    def await_publication(table_path):
        last = None

        def published():
            nonlocal last
            response = api._request("POST", table_path + "/query", query)
            if response.status_code == 503:
                last = (503, response.text[:512])
                return None
            assert response.status_code == 200, response.text
            result = response.json()["responses"][0]["graph_metric_results"]["rank"]
            last = result["status"]
            expected = {"a", "b"} if table_path == default_path else set()
            if {score["node"] for score in result["scores"]} != expected:
                return None
            return last if last["state"] == "fresh" else None

        status = wait_until(published, timeout_s=30)
        assert status is not None, (table_path, last)
        return status

    # Give the short route a different table with the same leaf name and
    # metric as the renamed table in the explicitly selected database.
    leaf = "renamed_" + uuid.uuid4().hex[:12]
    default_path = "/tables/" + leaf
    initial = await_publication(path)
    assert initial and not initial["maintenance_paused"], initial
    api.post(default_path, {"num_shards": 1})
    if cluster is not None:
        read_committed_document(api, default_path + "/documents/probe", 404)
    default_id = api.get(default_path)["table_id"]
    assert default_id != original_id
    api.post(
        default_path + "/indexes/graph_idx",
        {"type": "graph", "metrics": {"rank": {"kind": "pagerank"}}},
    )
    api.post(
        default_path + "/batch",
        {
            "sync_level": "full_index",
            "inserts": {
                key: {"_edges": {"graph_idx": {"cites": [{"target": other}]}}}
                for key, other in (("a", "b"), ("b", "a"))
            },
        },
    )
    default_initial = await_publication(default_path)
    assert default_initial and not default_initial["maintenance_paused"]
    if cluster is not None:
        original_generations = require_replica_publications(
            original_id, (0, 1, 2), paused=False
        )
        default_generations = require_replica_publications(
            default_id, (0, 1, 2), paused=False
        )
    paused = api.post(path + metric + ":pause", {})
    assert paused["status"]["maintenance_paused"] is True
    api.post(path + "/rename", {"name": leaf})
    renamed = tables + "/" + leaf
    if cluster is not None:
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        api = type(api)(api.s, cluster.data_api_urls[1], None)
        read_committed_document(api, renamed + "/documents/probe", 404)
    assert api.get(renamed)["table_id"] == original_id
    assert api._request("POST", path + metric + ":resume", {}).status_code == 404
    recovered = await_publication(renamed)
    assert recovered and recovered["maintenance_paused"], recovered
    if cluster is not None:
        require_replica_publications(
            original_id, (1, 2), paused=True, previous=original_generations
        )
    for resource in (renamed, renamed + "/indexes", renamed + "/indexes/graph_idx"):
        assert "_graph_metric_controls" not in json.dumps(api.get(resource))
    other = await_publication(default_path)
    assert other and not other["maintenance_paused"], other
    other_paused = api.post(default_path + metric + ":pause", {})
    assert other_paused["status"]["maintenance_paused"] is True, other_paused
    resumed = api.post(renamed + metric + ":resume", {})
    assert resumed["status"]["maintenance_paused"] is False
    if cluster is not None:
        # Bring the original voter back after it missed resume and
        # exclude the gateway that just acknowledged resume.
        cluster.restart_cold_majority(metadata=True, voters=(0, 2))
        cluster.restart_cold_majority(metadata=False, voters=(0, 2))
        api = type(api)(api.s, cluster.data_api_urls[0], None)
        read_committed_document(api, renamed + "/documents/probe", 404)
        reopened = await_publication(renamed)
        assert reopened and not reopened["maintenance_paused"], reopened
        require_replica_publications(original_id, (0, 2), paused=False)
        require_replica_publications(
            default_id, (0, 2), paused=True, previous=default_generations
        )
    assert api.get(default_path)["table_id"] == default_id
    other = await_publication(default_path)
    assert other and other["maintenance_paused"], other
    other_resumed = api.post(default_path + metric + ":resume", {})
    assert other_resumed["status"]["maintenance_paused"] is False, other_resumed
    api.delete(default_path)
    api.delete(renamed)
    api.delete(f"/databases/{database}")


def test_catalog_transaction_session_keeps_bound_identity_through_rename(stateful_api):
    _assert_session_binding(stateful_api, stateful_api.restart_server)


@both_replication_backends
@pytest.mark.parametrize("first_use", [False, True], ids=["activated", "first-use"])
def test_distributed_session_binding_survives_name_reuse(
    three_by_three_backup_cluster, replicated_api, first_use
):
    cluster = three_by_three_backup_cluster
    api = replicated_api

    def reopen():
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False, voters=(0, 1))

    _assert_session_binding(api, reopen, cluster=cluster, first_use=first_use)


def _assert_session_binding(api, reopen, *, cluster=None, first_use=False):
    def create(name, marker):
        if cluster is None:
            api.post(f"/tables/{name}", {})
            return
        _create_cluster_table_when_admitted(cluster, api.s, name, {"num_shards": 1})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(name, shard_count=1), timeout_s=90
        ), cluster.debug_logs()

        if first_use:
            _seed_cluster_docs_when_writable(
                cluster, api.s, name, {"marker": {"id": marker}}
            )
            return

        # Exercise the transaction protocol while every voter can attest
        # support. A cold Raft quorum cannot activate a new wire version.
        seed = api.begin_transaction_session(sync_level="write")["transaction_id"]
        status, result = api.commit_transaction_session(
            seed, tables={name: {"inserts": {"marker": {"id": marker}}}}
        )
        assert status == 200, result

    original = "txn_catalog_" + uuid.uuid4().hex[:12]
    renamed = original + "_renamed"
    create(original, "bound")
    session = api.begin_transaction_session(sync_level="write")
    txn_id = session["transaction_id"]
    api.stage_transaction_session(
        txn_id, tables={original: {"inserts": {"doc:1": {"value": "bound"}}}}
    )
    api.post(
        f"/databases/default/namespaces/public/tables/{original}/rename",
        {"name": renamed},
    )
    create(original, "replacement")
    conflicting_stage = api._request(
        "POST",
        f"/transactions/{txn_id}/stage",
        {
            "read_set": [],
            "tables": {original: {"inserts": {"doc:2": {"value": "replacement"}}}},
        },
    )
    assert conflicting_stage.status_code == 409, conflicting_stage.text
    # Reopen exercises durable bindings, not an in-memory name lookup cache.
    reopen()

    if cluster is not None:

        def visible(name, marker):
            # A cold voter may not have a read proof within this attempt.
            # Retry only the GET within the existing shared 40-second budget.
            try:
                response = api.s.get(
                    api.url + f"/tables/{name}/documents/marker",
                    params={"consistency": "read_index"},
                    timeout=5,
                )
            except (requests.ConnectionError, requests.Timeout):
                return False
            if response.status_code in (404, 503):
                return False
            response.raise_for_status()
            assert response.json() == {"id": marker}
            return True

        assert wait_until(
            lambda: visible(renamed, "bound") and visible(original, "replacement"),
            timeout_s=40,
        ), cluster.debug_logs()

    if first_use and cluster.data_backend == "raft":

        def commit():
            try:
                return api.commit_transaction_session(txn_id)
            except requests.HTTPError as exc:
                response = exc.response
                if (
                    response is None
                    or response.status_code != 503
                    or response.text
                    != "transaction outcome is unknown; retry this transaction id"
                ):
                    raise
                return None

        outcome = commit()
        if outcome is None:
            assert (
                api.get(f"/transactions/{txn_id}/status")["disposition"]
                == "outcome_unknown"
            )
            cluster.restart_crashed_node(metadata=False, index=2)
            outcome = wait_until(commit, timeout_s=45)
            assert outcome is not None, cluster.debug_logs()
        status, result = outcome
    else:
        status, result = api.commit_transaction_session(txn_id)
    assert status == 200, result
    assert original in result["tables"]
    assert api.get(f"/tables/{renamed}/documents/doc:1") == {"value": "bound"}
    assert api._request("GET", f"/tables/{original}/documents/doc:1").status_code == 404
    retry_status, retry_result = api.commit_transaction_session(txn_id)
    assert retry_status == 200, retry_result
    assert original in retry_result["tables"]
    if cluster is None:
        api.delete(f"/tables/{original}")
        api.delete(f"/tables/{renamed}")


def test_catalog_write_validation_refreshes_after_schema_change(stateful_api):
    _assert_schema_validation(stateful_api, stateful_api, stateful_api)


@both_replication_backends
def test_distributed_schema_validation_across_gateways(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    editor, reader = (type(api)(api.s, url, None) for url in cluster.data_api_urls[1:])
    _assert_schema_validation(api, editor, reader, cluster=cluster)


def _assert_schema_validation(api, editor, reader, *, cluster=None):
    database = "validation_" + uuid.uuid4().hex[:10]
    api.post(f"/databases/{database}", {})
    path = f"/databases/{database}/namespaces/public/tables/events"

    def schema(value_type):
        return {
            "default_type": "doc",
            "enforce_types": True,
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "properties": {"value": {"type": value_type}},
                        "additionalProperties": False,
                    }
                }
            },
        }

    def reject_stale_batch(gateway):
        invalid = gateway._request(
            "POST",
            path + "/batch",
            payload={"inserts": {"partial": {"value": "valid"}, "bad": {"value": 2}}},
        )
        assert invalid.status_code == 400, invalid.text

    def assert_contents(gateway):
        assert read_committed_document(gateway, path + "/documents/good") == {
            "value": "current"
        }
        for key in ("bad", "partial"):
            read_committed_document(gateway, path + f"/documents/{key}", 404)

    api.post(path, {"schema": schema("integer"), "num_shards": 1})
    try:
        if cluster is not None:
            read_committed_document(api, path + "/documents/warm", 404)
        api.post(
            path + "/batch",
            {"inserts": {"warm": {"value": 1}}, "sync_level": "full_index"},
        )
        api.post(path + "/batch", {"deletes": ["warm"], "sync_level": "full_index"})
        updated = editor.put(path + "/schema", schema("string"))
        version = updated["schema"]["version"]

        def stable():
            current = reader.get(path)
            return (
                current["schema"]["version"] == version
                and current.get("migration") is None
            )

        assert wait_until(stable, timeout_s=120, interval_s=0.1)
        patched = editor._request(
            "PATCH", path + "/schema", payload={"description": "validated events"}
        )
        assert patched.status_code == 200, patched.text
        assert patched.json()["schema"]["version"] == version + 1
        version += 1
        assert wait_until(stable, timeout_s=120, interval_s=0.1)
        reject_stale_batch(api)
        api.post(
            path + "/batch",
            {"inserts": {"good": {"value": "current"}}, "sync_level": "full_index"},
        )
        assert_contents(reader)
        if cluster is not None:
            cluster.restart_cold_majority(metadata=True)
            cluster.restart_cold_majority(metadata=False)
            assert wait_until(stable, timeout_s=40), cluster.debug_logs()
            reject_stale_batch(reader)
            assert_contents(editor)
    finally:
        if cluster is None:
            api.delete(path)
            api.delete(f"/databases/{database}")


def test_catalog_concurrent_reads_follow_rename_and_deletion(stateful_api):
    _assert_concurrent_catalog_reads(stateful_api)


@both_replication_backends
def test_distributed_concurrent_reads_follow_rename_and_deletion(
    three_by_three_backup_cluster, replicated_api
):
    _assert_concurrent_catalog_reads(
        replicated_api, cluster=three_by_three_backup_cluster
    )


def _assert_concurrent_catalog_reads(api, *, cluster=None):
    database = "peer_reads_" + uuid.uuid4().hex[:10]
    api.post(f"/databases/{database}", {})
    scope = f"/databases/{database}/namespaces/public/tables"
    path = scope + "/events"
    api.post(path, {})
    try:
        if cluster is not None:
            read_committed_document(api, path + "/documents/doc", 404)
        api.post(
            path + "/batch",
            {"inserts": {"doc": {"value": "retained"}}, "sync_level": "full_index"},
        )

        def read_wave(path, present):
            barrier = threading.Barrier(8, timeout=30)

            def reader(index):
                with requests.Session() as session:
                    gateway = None
                    if cluster is not None:
                        urls = cluster.data_api_urls
                        gateway = type(api)(session, urls[index % len(urls)], None)

                    def read(key, status):
                        url = f"{path}/documents/{key}"
                        if gateway is not None:
                            return read_committed_document(gateway, url, status)
                        response = session.get(api.url + url, timeout=30)
                        assert response.status_code == status, response.text
                        return response.json() if status == 200 else None

                    barrier.wait()
                    for _ in range(5):
                        row = read("doc", 200 if present else 404)
                        if present:
                            assert row == {"value": "retained"}
                            read("missing", 404)

            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(reader, range(8)))

        read_wave(path, True)
        api.post(path + "/rename", {"name": "renamed"})
        old_path = path
        path = scope + "/renamed"
        read_wave(path, True)
        read_wave(old_path, False)
        api.delete(path)
        read_wave(path, False)
    finally:
        if cluster is None:
            cleanup = api._request("DELETE", path)
            assert cleanup.status_code in (204, 404), cleanup.text
            api.delete(f"/databases/{database}")


@_replication_backends(auth_enabled=True)
def test_distributed_unlogged_relation_reinitializes_after_owner_crash(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "native_unlogged_crash"

    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

        def sql(statement):
            return _execute_distributed_sql(
                cluster, session, cluster.data_api_urls[0], statement
            )

        def native_boot(node, *, previous_generation=0):
            return _native_relation_boot(
                cluster, session, node, previous_generation=previous_generation
            )

        initial = wait_until(
            lambda: native_boot(cluster.data_node_ids[0]), timeout_s=40
        )
        assert initial, cluster.debug_logs()
        created = sql(f"CREATE UNLOGGED TABLE {table} (n INTEGER)")
        table_id = int(created["ddl_receipt"]["table_id"])

        def binding():
            for record in cluster.metadata_snapshot(0)["tables"]:
                if int(record["table_id"]) == table_id:
                    return record.get("sql_persistence")
            return None

        descriptor = wait_until(binding, timeout_s=30)
        assert descriptor, cluster.debug_logs()
        assert descriptor["kind"] == "unlogged", descriptor
        owner_node = descriptor["owner_node_id"]
        owner_index = list(cluster.data_node_ids).index(owner_node)
        before_crash = wait_until(lambda: native_boot(owner_node), timeout_s=40)
        assert before_crash, cluster.debug_logs()

        def rows(statement):
            response = session.post(
                cluster.data_api_urls[0] + "/sql",
                json={"statement": statement},
                timeout=10,
            )
            result = response.json()
            if (
                response.status_code == 503
                and result.get("code") in ("55000", "53300")
                and result.get("retryable") is True
            ):
                return None
            assert response.ok, (result, cluster.debug_logs())
            return result["rows"]

        assert wait_until(
            lambda: rows(f"SELECT count(*) FROM {table}"), timeout_s=30
        ) == [["0"]]
        assert sql(f"INSERT INTO {table} VALUES (17)")["rows_affected"] == 1
        assert sql(f"SELECT n FROM {table}")["rows"] == [["17"]]

        owner = cluster.data_procs[owner_index]
        owner.kill()
        owner.wait(timeout=15)
        cluster.restart_crashed_node(metadata=False, index=owner_index)
        recovered = wait_until(
            lambda: native_boot(
                owner_node, previous_generation=before_crash["generation"]
            ),
            timeout_s=45,
        )
        assert recovered, cluster.debug_logs()

        assert wait_until(
            lambda: rows(f"SELECT count(*) FROM {table}"), timeout_s=30
        ) == [["0"]]
        assert sql(f"INSERT INTO {table} VALUES (23)")["rows_affected"] == 1
        assert sql(f"SELECT n FROM {table}")["rows"] == [["23"]]


@_replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
def test_distributed_temporary_relation_is_private_and_expires_after_owner_crash(
    three_by_three_backup_cluster,
):
    _temporary_owner_recovery(three_by_three_backup_cluster, lose_catalog_owner=False)


@_replication_backends(auth_enabled=True)
@pytest.mark.usefixtures("policy_credentials")
def test_distributed_temporary_close_survives_catalog_owner_loss(
    three_by_three_backup_cluster,
):
    _temporary_owner_recovery(three_by_three_backup_cluster, lose_catalog_owner=True)


def _temporary_owner_recovery(cluster, *, lose_catalog_owner):
    writer = cluster.data_api_urls[0]
    node = cluster.data_node_ids[0]
    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        initial = wait_until(
            lambda: _native_relation_boot(cluster, session, node), timeout_s=40
        )
        assert initial, cluster.debug_logs()

        def connect():
            response = session.post(writer + "/sql/connections", json={}, timeout=10)
            assert response.ok, (response.text, cluster.debug_logs())
            return response.json()["connection_id"]

        completed = []

        def execute(connection, statement, *, expected_errors=()):
            response = session.post(
                writer + "/sql",
                json={"statement": statement, "connection_id": connection},
                timeout=20,
            )
            result = response.json()
            if not expected_errors:
                assert response.ok, (
                    f"{statement}: {response.status_code} {response.text}\n"
                    f"Prior responses: {completed[-3:]}\n"
                    f"{cluster.debug_logs()}"
                )
            else:
                assert (
                    response.status_code >= 400
                    and result.get("code") in expected_errors
                ), (
                    statement,
                    result,
                    cluster.debug_logs(),
                )
            completed.append(
                (
                    statement,
                    response.status_code,
                    result.get("mutation_outcome"),
                    result.get("transaction_id"),
                )
            )
            return result

        def retirement_state():
            def read(query):
                return next(_lifecycle_catalog_reads(origins, session, query), None)

            state = {}
            try:
                work = read({"scope_retirement_work": 0})
                if not work:
                    return "no active scope observed"
                head = work["head"]
                state["scope"] = head["progress"]["phase"]
                state["revision"] = head["progress"]["revision"]
                state["namespace"] = head["lookup"]["reference"]["root"]
                child = work.get("child")
                if child:
                    lookup = {
                        "group": child["lookup"]["group"],
                        "table": child["table"],
                        "id": child["id"],
                    }
                    state["table"] = child["table"]
                    task = read({"table_retirement_owner_work": lookup})
                    if task:
                        state["phase"] = task["head"]["phase"]
                        physical = task["head"].get("physical") or {}
                        state["physical"] = physical.get("phase")
                        state["counts"] = physical.get("counts")
            except (
                requests.RequestException,
                AssertionError,
                KeyError,
                TypeError,
                ValueError,
            ) as exc:
                state["observation_error"] = type(exc).__name__
            return state

        def close(connection):
            # Closing the successor also drives durable namespace retirement.
            # Native.foregroundContext allows 30s for retirement. Allow the
            # server to return its deadline error before the transport expires.
            try:
                response = session.delete(
                    writer + "/sql/connections/" + connection, timeout=(5, 35)
                )
            except requests.Timeout as exc:
                raise AssertionError(
                    (
                        "TEMP close exceeded the transport deadline",
                        retirement_state(),
                        cluster.debug_logs(),
                    )
                ) from exc
            assert response.status_code in (200, 204), (
                response.text,
                retirement_state(),
                cluster.debug_logs(),
            )

        origins = list(cluster.metadata_admin_urls)

        def namespaces():
            query = {"temporary_namespaces": {"issuer": node}}
            page = next(
                _lifecycle_catalog_reads(
                    origins, session, {"sql_relation_boot_read": query}
                ),
                None,
            )
            if page is None:
                return None
            assert page.get("next") is None, page
            return {item["reference"]["namespace_id"] for item in page["entries"]}

        owner, other = connect(), connect()
        table = "private_native_session"
        select = f"SELECT n FROM {table}"
        created = execute(owner, f"CREATE TEMP TABLE {table} (n INTEGER)")
        inserted = execute(owner, f"INSERT INTO {table} VALUES (17)")
        assert inserted["rows_affected"] == 1, (created, inserted)
        assert execute(owner, select)["rows"] == [["17"]]
        execute(other, select, expected_errors=("42P01",))
        close(other)
        original = wait_until(namespaces, timeout_s=20)
        assert original and len(original) == 1, cluster.debug_logs()

        process = cluster.data_procs[0]
        process.kill()
        process.wait(timeout=15)
        cluster.restart_crashed_node(metadata=False, index=0)
        assert wait_until(
            lambda: _native_relation_boot(
                cluster, session, node, previous_generation=initial["generation"]
            ),
            timeout_s=45,
        ), cluster.debug_logs()

        successor = connect()
        stale = execute(owner, select, expected_errors=("08003", "40001"))
        if stale["code"] == "40001":
            assert stale["message"].startswith(
                "The SQL connection scope or setting overlay changed during this request."
            )
            assert stale.get("transaction_id") is None
        # The old namespace can retire between resolution and execution.
        # Never allow the successor to read it, even during that transition.
        probe = execute(successor, select, expected_errors=("42P01", "40001"))
        if probe["code"] == "40001":
            assert probe["message"].startswith(
                "The table or policy definition changed before the statement"
            )
            assert probe.get("retryable") is True
            assert probe.get("transaction_status") == "idle"
            assert probe.get("transaction_id") is None
        assert wait_until(lambda: namespaces() == set(), timeout_s=45), (
            cluster.debug_logs()
        )
        # Require definitive absence after retirement on this same connection.
        execute(successor, select, expected_errors=("42P01",))
        execute(successor, f"CREATE TEMP TABLE {table} (n INTEGER)")
        replacement = wait_until(namespaces, timeout_s=20)
        assert (
            replacement and len(replacement) == 1 and original.isdisjoint(replacement)
        )
        execute(successor, f"INSERT INTO {table} VALUES (23)")
        assert execute(successor, select)["rows"] == [["23"]]
        if lose_catalog_owner:
            worker = cluster.wait_for_metadata_work_owner()
            owner_origin = origins.pop(worker)
            with (
                requests.Session() as observer,
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                observer.auth = session.auth
                closing = pool.submit(close, successor)

                def reserved():
                    if closing.done():
                        closing.result()
                        pytest.fail("TEMP close finished before the owner fault")
                    job = next(
                        _lifecycle_catalog_reads(
                            [owner_origin], observer, {"scope_retirement_work": 0}
                        ),
                        None,
                    )
                    if not job:
                        return False
                    head = job["head"]
                    return (
                        head.get("temporary_owner") is not None
                        and head["lookup"]["reference"]["root"] in replacement
                    )

                assert wait_until(reserved, timeout_s=15, interval_s=0.05), (
                    cluster.debug_logs()
                )
                assert not closing.done(), "TEMP close finished before the owner fault"
                cluster.metadata_procs[worker].kill()
                cluster.metadata_procs[worker].wait(timeout=10)
                closing.result()
            assert cluster.wait_for_metadata_work_owner() != worker
            cluster.assert_processes_alive(offline_metadata=worker)
        else:
            close(successor)
        assert wait_until(lambda: namespaces() == set(), timeout_s=30), (
            cluster.debug_logs()
        )
