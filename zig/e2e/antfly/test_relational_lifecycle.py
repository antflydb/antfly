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

"""Public lifecycle, exact schema values and catalog-bound cascade regressions."""

import json

import pytest
import requests
import test_auth as auth
from conftest import internal_service_headers
from helpers import read_committed_document, wait_until
from test_auth import AUTH_BOOTSTRAP_PASSWORD, _basic_auth
from test_backup_restore import (
    _create_cluster_table_when_admitted,
    both_replication_backends,
)
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture
from test_relational_sessions import _schema

auth_api = auth.auth_api
three_by_three_backup_cluster = _cluster_fixture


def _create_lifecycle_table(cluster, api, path, definition):
    if cluster is None:
        api.post(path, definition)
        return
    namespace, separator, name = path.rpartition("/tables/")
    assert separator and name and "/" not in name
    _create_cluster_table_when_admitted(
        cluster, api.s, name, definition, namespace_path=namespace
    )


def _constraint_status(api, table, prefix="/tables"):
    path = f"{prefix}/{table}/constraints/status"
    # AuthApi exposes raw HTTP through request_raw; the stateful fixture's
    # existing helper is named _request.
    response = (
        api.request_raw("GET", path, timeout=30)
        if hasattr(api, "request_raw")
        else api._request("GET", path)
    )
    # A gateway can lose its read proof during schema installation. Only
    # poll this read within the caller's deadline. Never repeat the DDL.
    if response.status_code in (404, 503, 504) or (
        response.status_code == 409
        and "constraint schema or ownership changed; refresh and retry" in response.text
    ):
        return None
    response.raise_for_status()
    return response.json()


def _enforced(api, table, prefix="/tables"):
    assert wait_until(
        lambda: (
            (_constraint_status(api, table, prefix) or {}).get("state") == "enforced"
        ),
        timeout_s=30,
        retry_not_found=True,
    )


@pytest.mark.fresh_antfly_process
def test_standalone_publishes_two_children_of_one_parent(stateful_api):
    # Schema provisioning may submit the next child as soon as the first
    # child's constraints are live. Each DDL is sent exactly once.
    api = stateful_api
    api.post(
        "/sql",
        {
            "statement": 'CREATE TABLE "user" ("id" TEXT PRIMARY KEY, "email" TEXT UNIQUE)'
        },
    )
    for table in ("session", "account"):
        api.post(
            "/sql",
            {
                "statement": (
                    f'CREATE TABLE "{table}" ("id" TEXT PRIMARY KEY, '
                    '"userId" TEXT NOT NULL REFERENCES "user" ("id") ON DELETE CASCADE)'
                )
            },
        )
        _enforced(api, table)
        api.get(f"/tables/{table}/indexes")
    api.restart_server()
    for table in ("session", "account"):
        _enforced(api, table)


def test_standalone_initial_self_fk_publishes_two_ranges_and_survives_restart(
    stateful_api,
):
    api = stateful_api
    schema = _schema()
    schema["document_schemas"]["row"]["schema"]["properties"]["parent_id"] = {
        "type": "integer",
        "nullable": True,
    }
    schema["foreign_keys"] = [
        {
            "name": "self_fk",
            "child_columns": ["parent_id"],
            "parent_table": "nodes",
            "parent_columns": ["id"],
            "on_delete": "cascade",
        }
    ]
    api.post("/tables/nodes", {"num_shards": 2, "schema": schema})

    def enforced():
        response = api._request("GET", "/tables/nodes/constraints/status")
        if response.status_code == 200:
            return response.json().get("state") == "enforced"
        assert response.status_code in (404, 409, 503), (
            f"{response.text}\n{api.debug_logs()}"
        )
        return False

    assert wait_until(enforced, timeout_s=30), api.debug_logs()
    api.post("/tables/nodes/batch", {"inserts": {"root": {"id": 1, "parent_id": None}}})
    api.post("/tables/nodes/batch", {"inserts": {"child": {"id": 2, "parent_id": 1}}})
    api.restart_server()
    assert wait_until(enforced, timeout_s=30), api.debug_logs()
    assert api.lookup_key("nodes", "child") == {"id": 2, "parent_id": 1}
    rejected = api._request(
        "POST",
        "/tables/nodes/batch",
        {"inserts": {"orphan": {"id": 3, "parent_id": 999}}},
    )
    assert rejected.status_code == 409, rejected.text
    assert api._request("GET", "/tables/nodes/documents/orphan").status_code == 404


@pytest.mark.parametrize("permissions", ["admin", "both", "parent_only"])
def test_cascade_session_keeps_logical_authorization(auth_api, permissions):
    api = auth_api
    api.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
    for table, schema in [("parent", _schema()), ("child", _schema("parent"))]:
        api.post(f"/tables/{table}", {"schema": schema})
        _enforced(api, table)
        api.post(f"/tables/{table}/batch", {"inserts": {"row": {"id": 1}}})
    api.post(
        "/auth/v1/users/writer",
        {
            "password": "writer",
            "initial_policies": [
                {"resource": table, "resource_type": "table", "type": mode}
                for table in (
                    ["parent"] if permissions == "parent_only" else ["parent", "child"]
                )
                for mode in ["read", "write"]
            ],
        },
    )
    if permissions != "admin":
        api.s.headers["Authorization"] = _basic_auth("writer", "writer")
    tx = api.post("/transactions/begin", {"sync_level": "write"})["transaction_id"]
    resource = f"/transactions/{tx}"
    savepoint = api.post(resource + "/savepoints", {})["savepoint_id"]

    def stage():
        return api.request_raw(
            "POST",
            resource + "/write",
            json={"table": "parent", "key": "row", "document": {"id": 2}},
            timeout=30,
        )

    response = stage()
    if permissions == "parent_only":
        assert response.status_code == 403, response.text
        # Rejected expansion must not poison the session or grant child access.
        api.get(resource)
        api.post(resource + "/abort", {})
        return
    assert response.status_code == 200, response.text
    api.get(resource)
    api.post(resource + f"/savepoints/{savepoint}/rollback", {})
    response = stage()
    assert response.status_code == 200, response.text
    api.get(resource)
    response = api.request_raw("POST", resource + "/commit", json={}, timeout=30)
    assert response.status_code == 200, response.text
    assert api.lookup_key("parent", "row") == {"id": 2}
    assert api.lookup_key("child", "row") == {"id": 2}


@pytest.mark.parametrize("drop", [False, True])
def test_constraint_retirement_completes_and_survives_restart(stateful_api, drop):
    _assert_constraint_retirement(stateful_api, drop)


@both_replication_backends
@pytest.mark.parametrize("scoped", [False, True])
def test_distributed_constraint_retirement(
    three_by_three_backup_cluster, replicated_api, scoped
):
    prefix = "/tables"
    if scoped:
        replicated_api.post("/databases/retire_test", {})
        prefix = "/databases/retire_test/namespaces/public/tables"
    _assert_constraint_retirement(
        replicated_api, False, prefix, three_by_three_backup_cluster
    )


@both_replication_backends
def test_distributed_retirement_retry_after_owner_loss(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    path = "/tables/retry_retirement"
    _create_lifecycle_table(cluster, api, path, {"num_shards": 1, "schema": _schema()})
    read_committed_document(api, f"{path}/documents/row", 404)
    _enforced(api, "retry_retirement")
    api.post(f"{path}/batch", {"inserts": {"row": {"id": 1}}, "sync_level": "write"})
    target = _schema()
    target.pop("unique_constraints")
    worker = cluster.wait_for_metadata_work_owner()
    response = api._request(
        "POST",
        f"{path}/constraints/retire",
        {"schema_version": 0, "target_schema": target},
    )
    assert response.status_code == 202, response.text

    def replace(index, before, after):
        return requests.put(
            f"{cluster.metadata_admin_urls[index]}/internal/v1/tables/{before['name']}/definition",
            json={"expected": before, "definition": after},
            headers=internal_service_headers(),
            timeout=15,
        )

    # Publish the worker's singleton page failure against the actual job.
    # If progress won the comparison, use the new cursor only for setup.
    def fail_page():
        snapshot = cluster.metadata_snapshot_response(worker, request_timeout_s=5)
        # This poll has not submitted the page failure. A busy quorum may
        # decline the snapshot while the actual worker advances its cursor.
        if snapshot.status_code == 503:
            return None
        snapshot.raise_for_status()
        (started,) = snapshot.json()["tables"]
        if not started.get("relational_retirement_json"):
            return None
        job = json.loads(started["relational_retirement_json"])
        assert job["phase"] not in ("ready", "published"), job
        job["failure"] = "TransactionTooLarge"
        failed = {**started, "relational_retirement_json": json.dumps(job)}
        result = replace(worker, started, failed)
        if result.status_code == 409:
            return None
        assert result.status_code == 202, result.text
        return started, failed

    pair = wait_until(fail_page, timeout_s=15, interval_s=0.05)
    assert pair is not None, cluster.debug_logs()
    started, failed = pair
    cluster.metadata_procs[worker].kill()
    cluster.metadata_procs[worker].wait(timeout=10)
    successor = cluster.wait_for_metadata_work_owner()
    assert successor != worker
    cluster.restart_crashed_node(metadata=True, index=worker)

    def paused():
        status = _constraint_status(api, "retry_retirement") or {}
        return (status.get("retirement") or {}).get("failure") == "TransactionTooLarge"

    assert wait_until(paused, timeout_s=30)
    # Replay the old gateway's unversioned clear against the exact failed job.
    rejected = replace(cluster.wait_for_metadata_work_owner(), failed, started)
    assert rejected.status_code == 400, rejected.text
    assert rejected.headers["X-Antfly-Raft-Mutation-Outcome"] == "not-proposed-v1"
    assert paused()
    response = api._request("POST", f"{path}/constraints/retry", {"schema_version": 0})
    assert response.status_code == 202, response.text
    stale = replace(cluster.wait_for_metadata_work_owner(), started, failed)
    assert stale.status_code == 409, stale.text

    def finished():
        status = _constraint_status(api, "retry_retirement") or {}
        return (
            status.get("schema_version") == 1
            and status.get("state") == "enforced"
            and status.get("retirement") is None
        )

    assert wait_until(finished, timeout_s=60), cluster.debug_logs()[-5000:]
    assert read_committed_document(api, f"{path}/documents/row") == {"id": 1}


def _assert_constraint_retirement(api, drop, prefix="/tables", cluster=None):
    path = f"{prefix}/retiring"

    def restart(client):
        if cluster is None:
            client.restart_server()
            return client
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        recovered = type(client)(client.s, cluster.data_api_urls[1], None)
        assert read_committed_document(recovered, f"{path}/documents/row") == {"id": 1}
        return recovered

    _create_lifecycle_table(cluster, api, path, {"schema": _schema()})
    if cluster is not None:
        read_committed_document(api, f"{path}/documents/row", 404)
    _enforced(api, "retiring", prefix)
    api.post(f"{path}/batch", {"inserts": {"row": {"id": 1}}, "sync_level": "write"})
    assert read_committed_document(api, f"{path}/documents/row") == {"id": 1}
    target = _schema()
    target.pop("unique_constraints")
    body = {
        "schema_version": 0,
        **({"drop": True} if drop else {"target_schema": target}),
    }
    response = api._request("POST", f"{path}/constraints/retire", body)
    if response.status_code != 202:
        pytest.fail(
            f"Retirement returned {response.status_code} {response.text} "
            f"{dict(response.headers)}\n{(cluster or api).debug_logs()}"
        )
    if drop:
        # Retirement prepares a durable drop proof; deletion still requires
        # the explicit DELETE authorized by the public lifecycle contract.
        def ready_to_drop():
            status = _constraint_status(api, "retiring", prefix) or {}
            return (status.get("retirement") or {}).get("phase") == "ready_to_drop"

        assert wait_until(ready_to_drop, timeout_s=60), (cluster or api).debug_logs()[
            -5000:
        ]
        api = restart(api)
        assert ready_to_drop()
        api.delete(path)

    def published():
        response = api._request("GET", path)
        if drop:
            return response.status_code == 404
        assert response.status_code == 200, response.text
        return response.json()["schema"]["version"] == 1

    assert wait_until(published, timeout_s=60), (cluster or api).debug_logs()[-5000:]
    api = restart(api)
    assert published()
    if not drop:
        # Claims were drained and policy published, not merely hidden in status.
        api.post(
            f"{path}/batch",
            {"inserts": {"duplicate": {"id": 1}}, "sync_level": "write"},
        )
        assert read_committed_document(api, f"{path}/documents/row") == {"id": 1}
        assert read_committed_document(api, f"{path}/documents/duplicate") == {"id": 1}

        if cluster is not None:
            # The quorum must accept writes before the offline voter returns.
            # Removing the old layout requires every host's schema report.
            cluster.restart_crashed_node(metadata=False, index=0)

        # Schema publication precedes removal of the old read layout. After
        # cold recovery the owner must finish both cleanup steps.
        def finalized():
            status = _constraint_status(api, "retiring", prefix)
            return (
                status is not None
                and status.get("schema_version") == 1
                and status.get("state") == "enforced"
                and status.get("retirement") is None
            )

        assert wait_until(finalized, timeout_s=60), (
            _constraint_status(api, "retiring", prefix),
            [
                snapshot.get("schema_progresses")
                for snapshot in cluster.metadata_snapshots()
                if snapshot is not None
            ]
            if cluster is not None
            else None,
            (cluster or api).debug_logs()[-5000:],
        )


@pytest.mark.parametrize(
    "original,replacement,accepted",
    [
        ("1.0", "1.0", True),
        ("1.0", "1", True),
        ("9007199254740993.0", "90071992547409930e-1", True),
        ("9007199254740993.0", "9007199254740992.0", False),
    ],
)
def test_retirement_preserves_exact_schema_numbers(
    stateful_api, original, replacement, accepted
):
    api = stateful_api
    schema = _schema()
    schema["document_schemas"]["row"]["schema"]["properties"]["extra"] = {
        "type": "number",
        "default": "EXACT_DEFAULT",
    }

    def exact(value, token):
        return json.dumps(value).replace('"EXACT_DEFAULT"', token)

    response = api.s.post(
        api.url + "/tables/exact", data=exact({"schema": schema}, original), timeout=30
    )
    assert response.status_code in (200, 201), response.text
    _enforced(api, "exact")
    schema.pop("unique_constraints")
    response = api.s.post(
        api.url + "/tables/exact/constraints/retire",
        data=exact({"schema_version": 0, "target_schema": schema}, replacement),
        timeout=30,
    )
    assert response.status_code == (202 if accepted else 409), response.text
    if not accepted:
        assert api.get("/tables/exact")["schema"]["version"] == 0


def test_check_only_activation_repair_and_retry(stateful_api):
    _assert_check_repair(stateful_api)


@both_replication_backends
@pytest.mark.parametrize("scoped", [False, True])
def test_distributed_check_repair(
    three_by_three_backup_cluster, replicated_api, scoped
):
    prefix = "/tables"
    if scoped:
        replicated_api.post("/databases/repair_test", {})
        prefix = "/databases/repair_test/namespaces/public/tables"
    _assert_check_repair(replicated_api, prefix, cluster=three_by_three_backup_cluster)


def _assert_check_repair(api, prefix="/tables", *, cluster=None):
    schema = _schema()
    schema.pop("unique_constraints")
    _create_lifecycle_table(cluster, api, f"{prefix}/checks", {"schema": schema})
    if cluster is not None:
        read_committed_document(api, f"{prefix}/checks/documents/old", 404)
    # Keep the DDL gateway free to lag the writer. Reading every replica
    # before the PUT would mask a schema install overtaking row replay.
    writer = type(api)(api.s, cluster.data_api_urls[1], None) if cluster else api
    writer.post(
        f"{prefix}/checks/batch",
        {"inserts": {"old": {"id": -1}}, "sync_level": "write"},
    )
    assert read_committed_document(writer, f"{prefix}/checks/documents/old") == {
        "id": -1
    }
    schema["checks"] = [{"name": "positive", "column": "id", "op": "gt", "value": 0}]
    try:
        api.put(f"{prefix}/checks/schema", schema)
    except requests.HTTPError as exc:
        # A lost schema response may follow a committed transition. Preserve
        # the first failure and the voters' observations without resubmitting.
        if cluster is not None:
            exc.add_note(cluster.debug_logs()[-24000:])
        raise

    def constraint_invalid(client):
        status = _constraint_status(client, "checks", prefix)
        if not status or status.get("schema_version") != 1:
            return False
        assert status["state"] != "enforced", (
            status,
            (cluster or api).debug_logs()[-18000:],
        )
        return status["state"] == "invalid"

    observers = (
        [type(api)(api.s, base, None) for base in cluster.data_api_urls]
        if cluster
        else [api]
    )
    for observer in observers:
        assert wait_until(
            lambda observer=observer: constraint_invalid(observer), timeout_s=30
        ), (
            _constraint_status(observer, "checks", prefix),
            api.get(f"{prefix}/checks")["schema"],
            (cluster or api).debug_logs()[-12000:],
        )
        assert read_committed_document(observer, f"{prefix}/checks/documents/old") == {
            "id": -1
        }
    # Repair and retry retain the caller's exact schema fence.
    stale = api._request(
        "POST", f"{prefix}/checks/constraints/retry", {"schema_version": 0}
    )
    assert stale.status_code == 409, stale.text
    rows = api._request("POST", f"{prefix}/checks/rows/query", {"fields": ["id"]})
    assert rows.status_code == 200, rows.text
    old = json.loads(rows.text.strip())
    assert old["row"] == {"id": -1}
    repaired = api._request(
        "POST",
        f"{prefix}/checks/constraints/repair",
        {
            "schema_version": 1,
            "mutations": [
                {"key": "old", "expected_version": old["version"], "row": {"id": 1}}
            ],
            "sync_level": "write",
        },
    )
    assert repaired.status_code in (200, 201), repaired.text
    assert read_committed_document(api, f"{prefix}/checks/documents/old") == {"id": 1}
    response = api._request(
        "POST", f"{prefix}/checks/constraints/retry", {"schema_version": 1}
    )
    assert response.status_code == 202, response.text
    if cluster is None:
        _enforced(api, "checks", prefix)
    else:
        from test_online_merge_recovery import wait_for_constraint_activation

        wait_for_constraint_activation(cluster, api.s, "checks", tables_path=prefix)
    invalid = api._request(
        "POST", f"{prefix}/checks/batch", {"inserts": {"bad": {"id": -1}}}
    )
    assert invalid.status_code in (400, 409), invalid.text
    read_committed_document(api, f"{prefix}/checks/documents/bad", 404)
    assert read_committed_document(api, f"{prefix}/checks/documents/old") == {"id": 1}


@both_replication_backends
def test_distributed_index_repair_proof_survives_restart(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    schema = _schema()
    schema.pop("unique_constraints")
    schema["relational_indexes"] = [{"name": "by_id", "keys": [{"column": "id"}]}]
    table = "/tables/repair_rows"
    path = table + "/indexes/by_id"
    scoped = "/databases/default/namespaces/public" + path
    _create_lifecycle_table(cluster, api, table, {"num_shards": 1, "schema": schema})
    read_committed_document(api, table + "/documents/doc", 404)
    api.post(table + "/batch", {"inserts": {"doc": {"id": 1}}, "sync_level": "write"})
    assert read_committed_document(api, table + "/documents/doc") == {"id": 1}

    def ready(client, address):
        def poll():
            response = client._request("GET", address)
            if response.status_code in (404, 409, 503, 504):
                return None
            response.raise_for_status()
            status = response.json()["status"]["relational_index"]
            assert status["state"] != "failed", status
            return status if status["state"] == "ready" else None

        result = wait_until(poll, timeout_s=45)
        assert result is not None, cluster.debug_logs()
        assert len(result["ranges"]) == 1, result
        return result

    initial = ready(api, path)
    owner = initial["ranges"][0]
    proof = _index_proof(initial)
    # Only a failed owner may be retried. Repair may rebuild a healthy owner.
    assert api._request("POST", path + "/retry", proof).status_code == 409
    accepted = api.post(path + "/repair", proof)
    assert accepted["acknowledged_groups"] == [owner["group_id"]]
    rebuilt = ready(api, scoped)["ranges"][0]
    assert int(rebuilt["maintenance_epoch"]) == int(owner["maintenance_epoch"]) + 1
    assert rebuilt["last_maintenance_request"]

    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)
    recovered = type(api)(api.s, cluster.data_api_urls[1], None)
    assert read_committed_document(recovered, table + "/documents/doc") == {"id": 1}
    assert recovered.post(scoped + "/repair", proof) == accepted
    assert recovered._request("POST", scoped + "/retry", proof).status_code == 409
    current = ready(recovered, path)["ranges"][0]
    assert current["maintenance_epoch"] == rebuilt["maintenance_epoch"]
    assert current["last_maintenance_request"] == rebuilt["last_maintenance_request"]


def _index_proof(initial):
    owner = initial["ranges"][0]
    fields = (
        "group_id",
        "generation",
        "slot",
        "owner",
        "comparison",
        "progress_digest",
        "maintenance_epoch",
    )
    return {
        "table_id": initial["table_id"],
        "schema_version": initial["schema_version"],
        "owners": [{key: owner[key] for key in fields}],
    }


@both_replication_backends
def test_distributed_failed_index_retry(three_by_three_backup_cluster, replicated_api):
    api = replicated_api
    cluster = three_by_three_backup_cluster
    schema = _schema()
    schema.pop("unique_constraints")
    schema["document_schemas"]["row"]["schema"]["properties"]["s"] = {"type": "string"}
    table = "/tables/retry_rows"
    _create_lifecycle_table(cluster, api, table, {"num_shards": 1, "schema": schema})
    read_committed_document(api, table + "/documents/doc", 404)
    # Backfill adds framing to the 1 MiB column, exceeding the stored key limit.
    row = {"id": 1, "s": "x" * (1024 * 1024)}
    # The default only acknowledges proposal. Require commit before the
    # immediate read-index check and the schema backfill.
    api.post(table + "/batch", {"inserts": {"doc": row}, "sync_level": "write"})
    assert read_committed_document(api, table + "/documents/doc") == row
    schema["relational_indexes"] = [{"name": "by_s", "keys": [{"column": "s"}]}]
    api.put(table + "/schema", schema)
    path = table + "/indexes/by_s"
    scoped = "/databases/default/namespaces/public" + path

    def failed():
        response = api._request("GET", path)
        if response.status_code in (404, 409, 503, 504):
            return None
        response.raise_for_status()
        status = response.json()["status"]["relational_index"]
        return status if status["state"] == "failed" else None

    status = wait_until(failed, timeout_s=45)
    assert status, (api.get(path), cluster.debug_logs())
    owner = status["ranges"][0]
    assert owner["failure"] == "key_too_large"
    proof = _index_proof(status)
    # A gateway timeout can follow durable admission. The exact owner proof
    # identifies the maintenance transaction. Never refresh it on replay.
    alternate = type(api)(api.s, cluster.data_api_urls[1], None)
    reply = api._request("POST", path + "/retry", proof)
    if reply.status_code == 504:
        reply = alternate._request("POST", path + "/retry", proof)
    assert reply.status_code == 200, (reply.text, cluster.debug_logs())
    accepted = reply.json()
    assert accepted["acknowledged_groups"] == [owner["group_id"]]
    assert alternate.post(scoped + "/retry", proof) == accepted
    again = wait_until(failed, timeout_s=45)
    assert again is not None, cluster.debug_logs()
    observed = again["ranges"][0]
    assert observed["failure"] == "key_too_large"
    assert int(observed["maintenance_epoch"]) == int(owner["maintenance_epoch"]) + 1
    assert observed["last_maintenance_request"]
