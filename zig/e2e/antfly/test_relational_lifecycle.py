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
import test_auth as auth
from helpers import read_committed_document, wait_until
from test_backup_restore import both_replication_backends
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture
from test_auth import AUTH_BOOTSTRAP_PASSWORD, _basic_auth
from test_relational_sessions import _schema

auth_api = auth.auth_api
three_by_three_backup_cluster = _cluster_fixture


def _constraint_status(api, table, prefix="/tables"):
    path = f"{prefix}/{table}/constraints/status"
    # AuthApi exposes raw HTTP through request_raw; the stateful fixture's
    # existing helper is named _request.
    response = (
        api.request_raw("GET", path, timeout=30)
        if hasattr(api, "request_raw")
        else api._request("GET", path)
    )
    if response.status_code == 404 or (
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

    api.post(path, {"schema": _schema()})
    if cluster is not None:
        read_committed_document(api, f"{path}/documents/row", 404)
    _enforced(api, "retiring", prefix)
    api.post(f"{path}/batch", {"inserts": {"row": {"id": 1}}})
    assert read_committed_document(api, f"{path}/documents/row") == {"id": 1}
    target = _schema()
    target.pop("unique_constraints")
    body = {
        "schema_version": 0,
        **({"drop": True} if drop else {"target_schema": target}),
    }
    response = api._request("POST", f"{path}/constraints/retire", body)
    assert response.status_code == 202, response.text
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
        api.post(f"{path}/batch", {"inserts": {"duplicate": {"id": 1}}})
        assert read_committed_document(api, f"{path}/documents/row") == {"id": 1}
        assert read_committed_document(api, f"{path}/documents/duplicate") == {"id": 1}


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
    api.post(f"{prefix}/checks", {"schema": schema})
    if cluster is not None:
        read_committed_document(api, f"{prefix}/checks/documents/old", 404)
    api.post(f"{prefix}/checks/batch", {"inserts": {"old": {"id": -1}}})
    assert read_committed_document(api, f"{prefix}/checks/documents/old") == {"id": -1}
    schema["checks"] = [{"name": "positive", "column": "id", "op": "gt", "value": 0}]
    api.put(f"{prefix}/checks/schema", schema)
    assert wait_until(
        lambda: (
            (_constraint_status(api, "checks", prefix) or {}).get("state") == "invalid"
        ),
        timeout_s=30,
    ), (
        _constraint_status(api, "checks", prefix),
        api.get(f"{prefix}/checks")["schema"],
        (cluster or api).debug_logs()[-12000:],
    )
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
