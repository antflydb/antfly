# SPDX-License-Identifier: Apache-2.0
"""Exercise catalog provisioning and recovery in the production metadata executable."""

import argparse
import base64
import hashlib
import hmac
import json
import math
import os
import secrets
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from hosted_agent_recovery import MetadataCluster


def service_token(credentials):
    def encode(blob):
        return base64.urlsafe_b64encode(blob).rstrip(b"=")

    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "iss": credentials["ANTFLY_INTERNAL_SERVICE_ISSUER"],
        "sub": "antfly-node",
        "aud": "antfly-internal-v1",
        "principal_kind": "service",
        "admin": True,
        "iat": now,
        "exp": now + 60,
    }
    message = b".".join(encode(json.dumps(part).encode()) for part in (header, payload))
    key = credentials["ANTFLY_INTERNAL_SERVICE_SECRET"].encode()
    signature = hmac.new(key, message, hashlib.sha256).digest()
    return (message + b"." + encode(signature)).decode()


def setting_grant(credentials, query, purpose):
    expiry = int(time.time()) + 60
    key = hmac.digest(
        credentials["ANTFLY_SETTING_AUTHORITY_SECRET"].encode(),
        b"antfly/sql-setting-authority/key/v1",
        "sha256",
    )
    payload = (
        b"sql-setting-catalog-v1"
        + credentials["ANTFLY_SETTING_AUTHORITY_ISSUER"].encode()
        + b"\x00"
        + purpose.encode()
        + expiry.to_bytes(8, "little", signed=True)
        + hashlib.sha256(json.dumps(query).encode()).digest()
    )
    mac = hmac.new(key, payload, hashlib.sha256).hexdigest()
    return f"v1:{expiry}:{mac}"


def request(cluster, node, method, path, body=None, *, signed=True, headers=None):
    uri = cluster.cluster[str(node)]["orchestration_url"] + path
    headers = {"Content-Type": "application/json", **(headers or {})}
    if signed:
        headers["X-Antfly-Trusted-Principal"] = service_token(cluster.credentials)
    # A background catalog transition can win the exact-prefix race.
    # Retry only when the server proves this mutation had no effect.
    deadline = time.monotonic() + 10
    while True:
        status, payload, response_headers = json_response(
            uri, method, body, headers=headers
        )
        if (
            status != 503
            or response_headers.get("X-Antfly-Raft-Mutation-Outcome")
            != "not-applied-v1"
            or time.monotonic() >= deadline
        ):
            return status, payload
        time.sleep(0.1)


def json_request(uri, method, body=None, *, headers=None, timeout=8):
    status, payload, _ = json_response(
        uri, method, body, headers=headers, timeout=timeout
    )
    return status, payload


def json_response(uri, method, body=None, *, headers=None, timeout=8):
    data = json.dumps(body).encode() if body is not None else None
    outgoing = urllib.request.Request(
        uri,
        data=data,
        headers=headers or {"Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(outgoing, timeout=timeout) as res:
            return res.status, res.read(), res.headers
    except urllib.error.HTTPError as err:
        return err.code, err.read(), err.headers


def measure_public_mixed_rows(writer, reader, protocol, clients, iterations):
    table_path = "/db/v1/tables/placed"
    batch_url = writer + table_path + "/batch"
    keys = [f"mixed-{index:06d}" for index in range(clients)]

    def write(payload):
        status, body = json_request(
            batch_url, "POST", {"sync_level": "write", **payload}, timeout=35
        )
        assert status == 201, (status, body)
        result = json.loads(body)
        assert result["status"] == "committed", result
        return result

    def read(key, count):
        deadline = time.monotonic() + 8
        retries = 0
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, (key, count, retries)
            status, body = json_request(
                reader + table_path + f"/documents/{key}?consistency=read_index",
                "GET",
                timeout=remaining,
            )
            if status != 503:
                assert status == 200 and json.loads(body)["count"] == count, (
                    status,
                    body,
                )
                return retries
            problem = json.loads(body)
            assert (
                problem.get("code") == "storage_read_temporarily_unavailable"
                and problem.get("retryable") is True
            ), (status, problem)
            retries += 1
            time.sleep(0.01)

    for key in keys:
        result = write({"inserts": {key: {"count": 0}}})
        assert result["inserted"] == 1, result
        read(key, 0)

    ready = Barrier(clients + 1)

    def run_client(key):
        increment = {
            "transforms": [
                {
                    "key": key,
                    "operations": [{"op": "$inc", "path": "count", "value": 1}],
                }
            ]
        }
        writes = []
        reads = []
        read_retries = 0
        ready.wait()
        for count in range(1, iterations + 1):
            begin = time.monotonic_ns()
            result = write(increment)
            writes.append(time.monotonic_ns() - begin)
            assert result["transformed"] == 1, result
            begin = time.monotonic_ns()
            read_retries += read(key, count)
            reads.append(time.monotonic_ns() - begin)
        return writes, reads, read_retries

    with ThreadPoolExecutor(max_workers=clients) as pool:
        futures = [pool.submit(run_client, key) for key in keys]
        begin = time.monotonic_ns()
        ready.wait()
        results = [future.result() for future in futures]
        elapsed = time.monotonic_ns() - begin

    def summarize(samples):
        samples = sorted(samples)
        return {
            "count": len(samples),
            "p50_ms": round(samples[math.ceil(len(samples) * 0.50) - 1] / 1e6, 3),
            "p99_ms": round(samples[math.ceil(len(samples) * 0.99) - 1] / 1e6, 3),
        }

    for key in keys:
        read(key, iterations)
        result = write({"deletes": [key]})
        assert result["deleted"] == 1, result
    print(
        json.dumps(
            {
                "data_backend": protocol,
                "metadata_backend": "quepaxa",
                "clients": clients,
                "pairs_per_client": iterations,
                "operations_per_s": round(2 * clients * iterations * 1e9 / elapsed, 2),
                "updates": summarize(
                    sample for writes, _, _ in results for sample in writes
                ),
                "strong_reads": summarize(
                    sample for _, reads, _ in results for sample in reads
                ),
                "strong_read_retries": sum(retries for _, _, retries in results),
            }
        ),
        flush=True,
    )


def await_ready(cluster, nodes, expected=200):
    pending = set(nodes)
    deadline = time.monotonic() + 90
    while pending and time.monotonic() < deadline:
        for node in list(pending):
            if cluster.processes[node].poll() is not None:
                raise AssertionError(
                    f"Node {node} exited\n{cluster.logs[node].read_text()}"
                )
            try:
                if (
                    request(cluster, node, "GET", "/readyz", signed=False)[0]
                    == expected
                ):
                    pending.remove(node)
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                pass
        if pending:
            time.sleep(0.1)
    assert not pending, {node: cluster.logs[node].read_text() for node in pending}


def assert_definition_changes(cluster, node, table, admin_route, head, other_node=None):
    def current():
        status, body = request(cluster, node, "POST", admin_route, {})
        assert status == 200, (status, body)
        return next(
            record
            for record in json.loads(body)["tables"]
            if record["name"] == table.rsplit("/", 1)[-1]
        )

    before = current()
    version = json.loads(before["schema_json"] or "{}").get("version", 0)
    headers = {
        "X-Antfly-Schema-Mutation-Mode": "replace",
        "X-Antfly-Expected-Schema-Version": str(version),
    }
    schema_route = table + "/schema:mutate"

    def schema(field):
        return {
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "properties": {field: {"type": "string"}},
                    }
                }
            },
        }

    status, body = request(
        cluster,
        node,
        "POST",
        schema_route,
        schema("category"),
        signed=False,
        headers=headers,
    )
    assert status in (401, 403), (status, body)
    with ThreadPoolExecutor(max_workers=2) as submit:
        writes = [
            submit.submit(
                request,
                cluster,
                voter,
                "POST",
                schema_route,
                schema(field),
                headers=headers,
            )
            for voter, field in ((node, "category"), (other_node or node, "title"))
        ]
        responses = [write.result() for write in writes]
    assert sorted(status for status, _ in responses) == [200, 409], responses
    applied = next(json.loads(body) for status, body in responses if status == 200)
    assert applied["version"] == version + 1, applied
    updated = current()
    assert updated["schema_json"] == applied["schema_json"], updated

    replacement = {**updated, "description": "qualified catalog definition"}
    definition_route = table + "/definition:stamped"
    status, body = request(
        cluster,
        node,
        "PUT",
        definition_route,
        {"expected": updated, "definition": replacement},
    )
    assert status == 202, (status, body)
    stamp = json.loads(body)
    for field in ("metadata_group_id", "metadata_incarnation"):
        assert stamp[field] == head[field], stamp
    assert stamp["index"] > 0 and stamp["term"] > 0, stamp
    status, body = request(
        cluster,
        node,
        "PUT",
        definition_route,
        {
            "expected": updated,
            "definition": {**replacement, "description": "stale edit"},
        },
    )
    assert status == 409, (status, body)
    final = current()
    assert final["description"] == replacement["description"], final
    index = table + "/indexes/metadata_text"
    status, body = request(cluster, node, "PUT", index, {"type": "full_text"})
    assert status == 202, (status, body)
    indexed = current()
    authored_index = json.loads(indexed["indexes_json"])["metadata_text"]
    for name in ("table-routing-snapshot", "linearizable-table-routing-snapshot"):
        status, body = request(
            cluster,
            node,
            "POST",
            "/internal/v2/catalog/" + name,
            {"table_name": indexed["name"]},
        )
        assert status == 200, (status, body)
        owner = json.loads(body)["tables"][0]
        assert owner["table_id"] == indexed["table_id"], owner
        assert json.loads(owner["schema_json"]) == json.loads(indexed["schema_json"]), (
            owner
        )
        assert json.loads(owner["indexes_json"])["metadata_text"] == authored_index, (
            owner
        )
    progress = {
        "table_id": indexed["table_id"],
        "node_id": 99,
        "schema_version": json.loads(indexed["schema_json"])["version"],
    }
    status, body = request(
        cluster, node, "POST", "/internal/v1/schema-progress/batch", [progress]
    )
    assert status == 200, (status, body)
    status, body = request(cluster, node, "POST", admin_route, {})
    assert status == 200, (status, body)
    assert progress in json.loads(body)["schema_progresses"], body

    status, body = request(cluster, node, "DELETE", index)
    assert status == 204, (status, body)
    final = current()
    assert "metadata_text" not in json.loads(final["indexes_json"])
    return final


def catalog_call(cluster, voter, query, *, retryable=False):
    headers = {}
    purpose = None
    if "fk_initial_create_status" in query:
        purpose = "read"
    elif any(
        call in query
        for call in (
            "store_root_enroll",
            "store_root_enrollment_status",
            "sql_sequence_snapshot",
            "sql_sequence_counter_mutate",
            "sql_sequence_counter_outcome",
            "table_retirement_queue",
            "table_retirement_owner_work",
        )
    ):
        purpose = "admin"
    if purpose:
        headers["X-Antfly-Setting-Grant"] = setting_grant(
            cluster.credentials, query, purpose
        )
    deadline = time.monotonic() + 10
    while True:
        status, body = request(
            cluster,
            voter,
            "POST",
            "/internal/v1/system-catalog",
            query,
            headers={
                "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                **headers,
            },
        )
        if not (
            "store_root_enroll" in query
            and status == 500
            and body == b"MetadataMutationNotApplied"
            and time.monotonic() < deadline
        ):
            break
        time.sleep(0.1)
    if retryable and status == 503:
        return None
    assert status == 200, (voter, status, body)
    return json.loads(body)


def restart_catalog_majority(cluster, placement_backend="quepaxa"):
    for voter in (2, 3):
        cluster.stop(voter)
    for voter in (2, 3):
        cluster.start(
            voter,
            "recover",
            catalog=True,
            initial_placement=True,
            placement_backend=placement_backend,
        )
    await_ready(cluster, (2, 3))


def assert_public_sql_sequence_recovery(cluster, apis):
    api, survivor, peer = (apis[node] + "/db/v1/sql" for node in (100, 101, 102))

    def mutate(endpoint, statement):
        status, body = json_request(
            endpoint, "POST", {"statement": statement}, timeout=25
        )
        return status, json.loads(body)

    sequence = "qualification_counter"

    def sequence_ddl(endpoint, statement):
        status, reply = mutate(endpoint, statement)
        assert status == 200 and reply["catalog_receipt"]["state"] == "committed", (
            status,
            reply,
        )

    def next_value(endpoint):
        status, reply = mutate(endpoint, f"SELECT nextval('{sequence}')")
        assert status == 200 and len(reply["rows"]) == 1, (status, reply)
        return int(reply["rows"][0][0])

    sequence_ddl(api, f"CREATE SEQUENCE {sequence} START 100 INCREMENT 3 CACHE 1")
    assert next_value(peer) == 100
    assert next_value(survivor) == 103
    snapshot = catalog_call(
        cluster,
        2,
        {
            "sql_sequence_snapshot": {
                "targets": [{"table": sequence}],
                "include_counters": True,
            }
        },
    )
    entry = snapshot["entries"][0]
    counter = {
        "target": entry["target"],
        "namespace_id": entry["namespace_id"],
        "sequence_id": entry["value"]["sequence"]["id"],
        "incarnation": snapshot["incarnation"],
        "request": {
            "expected": entry["counter"],
            "request_id": list(secrets.token_bytes(16)),
            "operation": {"set": {"value": 103, "called": True}},
        },
    }
    receipt = catalog_call(cluster, 2, {"sql_sequence_counter_mutate": counter})
    assert receipt["success"]["state"]["revision"] == entry["counter"]["revision"] + 1
    cluster.stop(1)
    restart_catalog_majority(cluster)
    assert (
        catalog_call(cluster, 3, {"sql_sequence_counter_outcome": counter}) == receipt
    )
    assert next_value(survivor) == 106

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(next_value, (peer, survivor))) == [109, 112]
    assert (
        catalog_call(cluster, 2, {"sql_sequence_counter_outcome": counter}) == receipt
    )

    sequence_ddl(peer, f"ALTER SEQUENCE {sequence} RESTART WITH 200")
    assert next_value(survivor) == 200
    sequence_ddl(survivor, f"DROP SEQUENCE {sequence}")
    restart_catalog_majority(cluster)
    status, reply = mutate(peer, f"SELECT nextval('{sequence}')")
    assert status != 200 and reply.get("code") == "42P01", (status, reply)


def assert_public_sql_session_recovery(cluster, api):
    status, body = json_request(api + "/connections", "POST", {}, timeout=20)
    assert status == 200, (status, body)
    connection = json.loads(body)["connection_id"]

    def execute(statement):
        return json_request(
            api,
            "POST",
            {"statement": statement, "connection_id": connection},
            timeout=20,
        )

    status, body = execute("SELECT 1")
    assert status == 200 and json.loads(body)["rows"] == [["1"]], (status, body)
    cluster.stop(1)
    restart_catalog_majority(cluster)
    status, body = execute("SELECT 2")
    assert status == 200 and json.loads(body)["rows"] == [["2"]], (status, body)
    status, body = json_request(
        api + "/connections/" + connection, "DELETE", timeout=20
    )
    assert status == 200, (status, body)
    status, body = execute("SELECT 3")
    assert status != 200 and json.loads(body)["code"] == "08003", (status, body)


def assert_public_sql_recovery(
    cluster,
    processes,
    apis,
    start_data,
    *,
    sql_drop=False,
    sql_fk=False,
    sql_validation_cli=None,
):
    name = "sql_qualification"
    api = apis[100] + "/db/v1/sql"
    placement_backend = "raft" if sql_validation_cli else "quepaxa"

    def observe_operation(endpoint, receipt):
        status, body = json_request(
            endpoint + "/operations/status",
            "POST",
            {"recovery_token": receipt["recovery_token"]},
            timeout=25,
        )
        recovered = json.loads(body)
        assert status == 200, (status, recovered)
        assert recovered["recovery_token"] == receipt["recovery_token"], recovered
        return recovered

    def recover_create(endpoint, receipt):
        deadline = time.monotonic() + 25
        while True:
            recovered = observe_operation(endpoint, receipt)
            if recovered["state"] == "committed":
                return recovered
            assert recovered["state"] in ("unknown", "pending"), recovered
            assert time.monotonic() < deadline, recovered
            time.sleep(0.5)

    score_type = "BIGINT" if sql_validation_cli else "BIGINT NOT NULL"
    statement = f"CREATE TABLE {name} (id TEXT PRIMARY KEY, score {score_type})"
    deadline = time.monotonic() + 25
    while True:
        status, body = json_request(api, "POST", {"statement": statement}, timeout=20)
        reply = json.loads(body)
        if status == 200:
            break
        receipt = reply.get("catalog_receipt") or {}
        if status == 409 and receipt.get("state") == "unknown":
            reply["catalog_receipt"] = recover_create(api, receipt)
            break
        # Only retry the explicit refusal to admit the DDL while the relation
        # name and constraint occupancy index is still being published.
        assert (
            status == 503
            and reply.get("code") == "53300"
            and "No schema change was admitted." in reply.get("message", "")
            and time.monotonic() < deadline
        ), (status, reply)
        time.sleep(0.5)
    assert reply["catalog_receipt"]["state"] == "committed", reply
    table_id = int(reply["ddl_receipt"]["table_id"])

    def resolve(voter, table=name):
        return catalog_call(cluster, voter, {"resolve": {"table": table}})

    original = resolve(2)
    assert original is not None and original["table_id"] == table_id, original
    assert resolve(3) == original
    if sql_drop:
        cluster.stop(1)
    restart_catalog_majority(cluster, placement_backend)
    assert resolve(2) == original == resolve(3)

    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        status, body = request(
            cluster, 2, "POST", "/internal/v1/catalog/linearizable-snapshot", {}
        )
        if status == 503 and sql_validation_cli:
            time.sleep(0.25)
            continue
        assert status == 200, (status, body)
        snapshot = json.loads(body)
        groups = {
            row["group_id"] for row in snapshot["ranges"] if row["table_id"] == table_id
        }
        if len(groups) == 1:
            group = next(iter(groups))
            if sql_validation_cli:
                replicas = {
                    store["store_id"]: replica
                    for store in snapshot["stores"]
                    for replica in store.get("group_statuses", [])
                    if replica["group_id"] == group
                }
                if (
                    replicas.keys() == apis.keys()
                    and sum(replica["local_leader"] for replica in replicas.values())
                    == 1
                ):
                    break
            else:
                marker = f"quepaxa-data-admitted-{group}"
                if all(
                    any((cluster.root / f"data-{node}").rglob(marker)) for node in apis
                ):
                    break
        time.sleep(0.25)
    else:
        raise AssertionError("SQL table did not enroll on every data voter")

    def mutate(endpoint, statement, *, await_visibility=False):
        deadline = time.monotonic() + 30
        while True:
            status, body = json_request(
                endpoint, "POST", {"statement": statement}, timeout=25
            )
            reply = json.loads(body)
            read_unavailable = (
                status == 503
                and reply.get("code") == "53300"
                and reply.get("message", "").startswith(
                    "A consistent SQL statement read"
                )
                and reply.get("retryable")
            )
            not_yet_visible = (
                await_visibility and status == 400 and reply.get("code") == "42P01"
            )
            busy_not_applied = (
                status == 503
                and reply.get("code") == "55P03"
                and reply.get("retryable")
                and reply.get("transaction_status") == "idle"
            )
            if not (
                (sql_fk or sql_validation_cli)
                and (read_unavailable or not_yet_visible or busy_not_applied)
                and time.monotonic() < deadline
            ):
                return status, reply
            time.sleep(0.4)

    def write(endpoint, statement, *, await_visibility=False):
        status, reply = mutate(endpoint, statement, await_visibility=await_visibility)
        assert status == 200 and reply["rows_affected"] == 1, (status, reply)

    write(api, f"INSERT INTO {name} (id, score) VALUES ('a', 10)")
    if not (sql_drop or sql_fk or sql_validation_cli):
        processes[100].kill()
        processes[100].wait(timeout=15)
    survivor = apis[101] + "/db/v1/sql"

    def read(expected):
        deadline = time.monotonic() + 25
        while True:
            status, body = json_request(
                survivor,
                "POST",
                {"statement": f"SELECT id, score FROM {name} WHERE id = 'a'"},
                timeout=20,
            )
            reply = json.loads(body)
            if status == 200:
                assert reply["rows"] == expected, reply
                return
            assert (
                status == 503 and reply.get("retryable") and time.monotonic() < deadline
            ), (
                status,
                reply,
            )
            time.sleep(0.4)

    read([["a", "10"]])
    root_cli = sql_fk or sql_validation_cli
    if root_cli:
        status, body = request(
            cluster, 2, "POST", "/internal/v1/catalog/linearizable-snapshot", {}
        )
        assert status == 200, (status, body)
        metadata_incarnation = json.loads(body)["status"]["metadata_incarnation"]
        for node in apis:
            root = cluster.root / f"data-{node}" / "data" / "replicas"
            proof = json.loads(
                subprocess.check_output(
                    [
                        str(root_cli),
                        "internal",
                        "store-root",
                        "proof",
                        "--replica-root-dir",
                        str(root),
                        "--metadata-incarnation",
                        metadata_incarnation,
                        "--node-id",
                        str(node),
                        "--store-id",
                        str(node),
                    ],
                    timeout=20,
                )
            )
            identity = proof["identity"]
            identity["root_incarnation"] = int(identity["root_incarnation"])
            identity["public_key"] = list(bytes.fromhex(identity["public_key"]))
            proof["signature"] = list(bytes.fromhex(proof["signature"]))
            assert catalog_call(cluster, 2, {"store_root_enroll": proof}) == identity
            assert (
                catalog_call(cluster, 3, {"store_root_enrollment_status": identity})
                == identity
            )

    if sql_validation_cli:
        statement = f"ALTER TABLE {name} ALTER COLUMN score SET NOT NULL"
        deadline = time.monotonic() + 30
        while True:
            status, reply = mutate(api, statement)
            if not (
                status == 503
                and reply.get("code") == "53300"
                and "No schema change was admitted." in reply.get("message", "")
                and time.monotonic() < deadline
            ):
                break
            time.sleep(0.4)
        assert status in (200, 202, 409) and reply.get("ddl_receipt"), (status, reply)
        token = reply["ddl_receipt"]["schema_validation_token"]
        assert token
        publication = apis[101] + f"/db/v1/tables/{name}/schema/publication"

        def wait_for_publication():
            deadline = time.monotonic() + 60
            while True:
                status, body = json_request(
                    publication,
                    "GET",
                    headers={"X-Antfly-Schema-Validation-Token": token},
                    timeout=12,
                )
                if status == 200:
                    result = json.loads(body)
                    assert result["schema_validation_token"] == token
                    if result["state"] == "succeeded":
                        assert result["owner_count"] == result["installed"] == 1, result
                        return result
                    assert result["state"] == "pending", result
                else:
                    assert status == 503, (status, body)
                assert time.monotonic() < deadline, (status, body)
                time.sleep(0.4)

        # Recover the admitted job before waiting for a terminal result.
        cluster.stop(1)
        restart_catalog_majority(cluster, placement_backend)
        published = wait_for_publication()
        restart_catalog_majority(cluster, placement_backend)
        recovered = wait_for_publication()
        assert recovered["active_schema_version"] == published["active_schema_version"]
        read([["a", "10"]])
        status, reply = mutate(
            survivor, f"INSERT INTO {name} (id, score) VALUES ('null-score', NULL)"
        )
        assert status != 200 and reply.get("code") == "23502", (status, reply)
        return

    if sql_fk:
        child = "sql_fk_qualification"
        statement = (
            f"CREATE TABLE {child} (id TEXT PRIMARY KEY, parent_id TEXT NOT NULL, "
            f"CONSTRAINT qualification_parent FOREIGN KEY (parent_id) REFERENCES {name}(id))"
        )
        status, body = json_request(api, "POST", {"statement": statement}, timeout=25)
        reply = json.loads(body)
        assert status in (200, 202), (status, reply)
        receipt = reply["ddl_receipt"]
        assert receipt["fk_generation_publication_id"], receipt
        child_id = int(receipt["table_id"])
        publication_query = {"fk_initial_create_status": child_id}
        deadline = time.monotonic() + 105
        while True:
            try:
                published = catalog_call(
                    cluster, 2, {"resolve": {"table": child}}, retryable=True
                )
            except urllib.error.URLError:
                if (
                    cluster.processes[2].poll() is not None
                    or time.monotonic() >= deadline
                ):
                    raise
                time.sleep(0.4)
                continue
            if published is not None:
                assert published["table_id"] == child_id, published
                break
            if time.monotonic() >= deadline:
                publication = catalog_call(cluster, 2, publication_query)
                raise AssertionError(
                    (receipt, publication["phase"], publication["revision"])
                )
            time.sleep(0.4)
        assert resolve(3, child) == published
        peer = apis[102] + "/db/v1/sql"

        def read_rows(endpoint, statement, expected, *, await_visibility=False):
            deadline = time.monotonic() + 25
            while True:
                status, body = json_request(
                    endpoint,
                    "POST",
                    {"statement": statement},
                    timeout=20,
                )
                reply = json.loads(body)
                if status == 200:
                    assert reply["rows"] == expected, reply
                    return
                temporary = status == 503 and reply.get("retryable")
                not_yet_visible = await_visibility and reply.get("code") == "42P01"
                assert (temporary or not_yet_visible) and time.monotonic() < deadline, (
                    status,
                    reply,
                )
                time.sleep(0.4)

        def read_child(endpoint, expected, *, await_visibility=False):
            read_rows(
                endpoint,
                f"SELECT id, parent_id FROM {child} ORDER BY id",
                expected,
                await_visibility=await_visibility,
            )

        def reject_fk(endpoint, statement, *, await_visibility=False):
            status, reply = mutate(
                endpoint, statement, await_visibility=await_visibility
            )
            assert status != 200 and reply.get("code") == "23503", (status, reply)

        read_child(api, [], await_visibility=True)
        read_child(peer, [], await_visibility=True)
        read_child(survivor, [], await_visibility=True)
        write(
            api,
            f"INSERT INTO {child} (id, parent_id) VALUES ('child', 'a')",
            await_visibility=True,
        )
        reject_fk(
            peer,
            f"INSERT INTO {child} (id, parent_id) VALUES ('orphan', 'missing')",
            await_visibility=True,
        )
        reject_fk(survivor, f"DELETE FROM {name} WHERE id = 'a'", await_visibility=True)
        cluster.stop(1)
        restart_catalog_majority(cluster)
        assert resolve(2, child) == published == resolve(3, child)
        publication = catalog_call(cluster, 2, publication_query)
        assert publication["phase"] == "published", publication
        assert publication["child_provisioned"] and publication["child_released"], (
            publication
        )
        assert publication["parent_staged"] and publication["parent_activated"], (
            publication
        )
        assert publication["parent_acknowledged"], publication
        assert catalog_call(cluster, 3, publication_query) == publication

        read_child(survivor, [["child", "a"]])

        reject_fk(peer, f"UPDATE {child} SET parent_id = 'missing' WHERE id = 'child'")
        write(peer, f"INSERT INTO {name} (id, score) VALUES ('b', 20)")
        write(survivor, f"UPDATE {child} SET parent_id = 'b' WHERE id = 'child'")
        write(api, f"DELETE FROM {name} WHERE id = 'a'")
        reject_fk(api, f"DELETE FROM {name} WHERE id = 'b'")
        read_child(api, [["child", "b"]])

        def data_stores():
            status, body = request(
                cluster, 2, "POST", "/internal/v1/catalog/linearizable-snapshot", {}
            )
            assert status == 200, (status, body)
            return {store["store_id"]: store for store in json.loads(body)["stores"]}

        previous = data_stores()
        for process in processes.values():
            process.kill()
            process.wait(timeout=15)
        surviving_voters = (101, 102)
        for node in surviving_voters:
            start_data(node)
        deadline = time.monotonic() + 45
        while True:
            current = data_stores()
            if all(
                current[node]["live"]
                and current[node]["reporter_incarnation"]
                != previous[node]["reporter_incarnation"]
                for node in surviving_voters
            ):
                break
            assert time.monotonic() < deadline and all(
                processes[node].poll() is None for node in surviving_voters
            ), "Cold data majority did not register"
            time.sleep(0.4)
        survivor, peer = (
            current[node]["api_url"] + "/db/v1/sql" for node in surviving_voters
        )
        read_child(survivor, [["child", "b"]], await_visibility=True)
        read_child(peer, [["child", "b"]], await_visibility=True)
        reject_fk(survivor, f"DELETE FROM {name} WHERE id = 'b'")
        write(peer, f"DELETE FROM {child} WHERE id = 'child'")
        write(survivor, f"DELETE FROM {name} WHERE id = 'b'")
        read_child(peer, [])

        # Race an insert and a delete through separate ingress voters. A
        # serialization failure can be replayed after the competing statement
        # returns. An ambiguous commit is a test failure.
        for attempt in range(4):
            key = f"race-{attempt}"
            insert = f"INSERT INTO {child} (id, parent_id) VALUES ('{key}', '{key}')"
            delete = f"DELETE FROM {name} WHERE id = '{key}'"
            writer, deleter = (survivor, peer) if attempt % 2 == 0 else (peer, survivor)
            write(writer, f"INSERT INTO {name} (id, score) VALUES ('{key}', 30)")
            start = Barrier(2, timeout=5)

            def contest(endpoint, statement):
                start.wait()
                return mutate(endpoint, statement)

            with ThreadPoolExecutor(max_workers=2) as pool:
                inserting = pool.submit(contest, writer, insert)
                deleting = pool.submit(contest, deleter, delete)
                inserted, deleted = inserting.result(), deleting.result()
            assert not (inserted[0] == 200 and deleted[0] == 200), (inserted, deleted)

            def settle(endpoint, statement, outcome):
                deadline = time.monotonic() + 15
                status, reply = outcome
                while reply.get("code") == "40001" and reply.get("retryable"):
                    assert reply["transaction_status"] == "idle", reply
                    assert time.monotonic() < deadline, (statement, reply)
                    status, reply = mutate(endpoint, statement)
                if status == 200:
                    assert reply["rows_affected"] == 1, (statement, reply)
                    return True
                assert reply.get("code") == "23503", (statement, status, reply)
                return False

            won_insert = settle(writer, insert, inserted)
            won_delete = settle(deleter, delete, deleted)
            assert won_insert != won_delete, (inserted, deleted)
            read_child(peer, [[key, key]] if won_insert else [])
            read_rows(
                survivor,
                f"SELECT id FROM {name} WHERE id = '{key}'",
                [[key]] if won_insert else [],
            )
            if won_insert:
                write(peer, f"DELETE FROM {child} WHERE id = '{key}'")
                write(survivor, delete)
        read_child(survivor, [])
        return
    if sql_drop:
        views = ()

        def retirement_sources(voter):
            names = (name, *views)
            result = catalog_call(
                cluster,
                voter,
                {
                    "resolve_many": {
                        "sql_sources": [{"name": {"table": source}} for source in names]
                    }
                },
            )
            assert result["sql_sources_resolved"] and len(result["sql_sources"]) == len(
                names
            ), result
            return result["sql_sources"]

        if sql_drop == "cascade-views":
            views = (f"{name}_view", f"{name}_nested")
            for view, source in zip(views, (name, views[0])):
                status, reply = mutate(
                    api, f"CREATE VIEW {view} AS SELECT id FROM {source}"
                )
                receipt = reply.get("catalog_receipt") or {}
                if status == 409 and receipt.get("state") == "unknown":
                    reply["catalog_receipt"] = recover_create(api, receipt)
                else:
                    assert status == 200, (status, reply)
                assert reply["catalog_receipt"]["state"] == "committed", reply
            sources = retirement_sources(2)
            assert "table" in sources[0]["value"], sources
            assert all("view" in source["value"] for source in sources[1:]), sources
            assert retirement_sources(3) == sources
            status, reply = mutate(survivor, f"SELECT id FROM {views[-1]}")
            assert status == 200 and reply["rows"] == [["a"]], (status, reply)
            status, reply = mutate(api, f"DROP TABLE {name} RESTRICT")
            assert status == 400 and reply.get("code") == "2BP01", (status, reply)
        cascade = sql_drop in ("cascade", "cascade-views")
        statement = f"DROP TABLE {name}"
        if cascade:
            statement += " CASCADE"
        status, body = json_request(api, "POST", {"statement": statement}, timeout=25)
        reply = json.loads(body)
        assert status in (200, 202), (status, reply)
        assert reply["mutation_outcome"] in ("committed", "committed_pending"), reply
        if cascade:
            receipt = reply["catalog_receipt"]
            assert receipt["kind"] == "table" and receipt["recovery_token"], receipt
        else:
            receipt = reply["ddl_receipt"]
            assert int(receipt["table_id"]) == table_id, receipt
            if status == 202:
                assert receipt["fk_generation_publication_id"], receipt

        deadline = time.monotonic() + 40
        removed = [None] * (1 + len(views))
        while True:
            if views:
                remaining = (retirement_sources(2), retirement_sources(3))
                assert all(all(cut) or cut == removed for cut in remaining), remaining
                if remaining == (removed, removed):
                    break
            else:
                remaining = (resolve(2), resolve(3))
                if remaining == (None, None):
                    break
            if time.monotonic() >= deadline:
                queue = catalog_call(cluster, 2, {"table_retirement_queue": 0})
                work = None
                if queue["lookup"]:
                    work = catalog_call(
                        cluster, 2, {"table_retirement_owner_work": queue["lookup"]}
                    )["head"]
                raise AssertionError((remaining, queue, work))
            time.sleep(0.5)
        restart_catalog_majority(cluster)
        assert resolve(2) is None and resolve(3) is None
        if views:
            assert retirement_sources(2) == removed == retirement_sources(3)
        if cascade:
            recovered = observe_operation(survivor, receipt)
            assert recovered["state"] == "committed", recovered
        for view in views:
            for node in (100, 101):
                status, reply = mutate(
                    apis[node] + "/db/v1/sql", f"SELECT id FROM {view}"
                )
                assert status == 400 and reply.get("code") == "42P01", (status, reply)
        return

    write(survivor, f"UPDATE {name} SET score = 11 WHERE id = 'a'")
    read([["a", "11"]])
    write(survivor, f"DELETE FROM {name} WHERE id = 'a'")
    read([])


def assert_initial_placement(
    cluster,
    binary,
    node,
    admin_route,
    quepaxa_data,
    worker_probe=None,
    *,
    sql_ddl=False,
    sql_drop=False,
    sql_fk=False,
    sql_sequence=False,
    sql_session=False,
    sql_validation_cli=None,
    mixed_rows=None,
):
    processes = {}
    logs = {}
    ids = (100, 101, 102)
    scan_path = "/db/v1/tables/placed/documents"
    scan = {"fields": ["count"]}
    query_path = "/db/v1/tables/placed/query"
    query = {
        "query": {"match_all": {}},
        "fields": ["count"],
        "limit": 10,
    }

    def assert_scan_and_query(scan_node, query_node, count):
        status, body = json_request(scan_node + scan_path, "POST", scan)
        assert status == 200, (status, body)
        assert [json.loads(line) for line in body.splitlines()] == [
            {"_id": "first", "count": count}
        ], body
        deadline = time.monotonic() + 8
        while True:
            status, body = json_request(query_node + query_path, "POST", query)
            if not (
                status == 503
                and b'"code":"storage_read_temporarily_unavailable"' in body
                and time.monotonic() < deadline
            ):
                break
            time.sleep(0.1)
        assert status == 200, (status, body)
        result = json.loads(body)["responses"][0]
        assert result["status"] == 200, result
        hits = result["hits"]["hits"]
        assert [hit["_id"] for hit in hits] == ["first"], result
        assert hits[0]["_source"]["count"] == count, result

    def assert_public_schema_update(api_url):
        status, body = request(cluster, node, "POST", admin_route, {})
        assert status == 200, (status, body)
        catalog = json.loads(body)
        table = next(table for table in catalog["tables"] if table["name"] == "placed")
        contract = {
            field: catalog["status"][field]
            for field in ("metadata_group_id", "metadata_incarnation")
        }
        contract.update(
            table_id=table["table_id"],
            table_name=table["name"],
            schema_json=table["schema_json"],
            indexes_json=table["indexes_json"],
            range=next(
                r for r in catalog["ranges"] if r["table_id"] == table["table_id"]
            ),
        )
        check_path = "/internal/v1/catalog/publication-check"
        status, body = request(cluster, node, "POST", check_path, contract)
        assert status == 204, (status, body)

        table_url = api_url + "/db/v1/tables/placed"
        patch = {
            "document_schemas": {
                "doc": {"schema": {"properties": {"label": {"type": "string"}}}}
            }
        }
        status, body = json_request(
            table_url + "/schema",
            "PATCH",
            patch,
            headers={"Content-Type": "application/merge-patch+json"},
            timeout=35,
        )
        assert status == 200, (status, body)
        status, error_body = request(cluster, node, "POST", check_path, contract)
        assert status == 409, (status, error_body)
        applied = json.loads(body)["schema"]
        assert applied["version"] == 1, applied
        properties = applied["document_schemas"]["doc"]["schema"]["properties"]
        assert properties == {
            "count": {"type": "integer"},
            "label": {"type": "string"},
        }, applied
        status, body = json_request(table_url, "GET")
        assert status == 200 and json.loads(body)["schema"] == applied, (status, body)
        status, body = json_request(api_url + "/db/v1/tables?prefix=placed", "GET")
        assert status == 200 and [table["name"] for table in json.loads(body)] == [
            "placed"
        ], (status, body)

    def authoritative_indexes():
        status, body = request(
            cluster,
            node,
            "POST",
            "/internal/v2/catalog/linearizable-table-routing-snapshot",
            {"table_name": "placed"},
        )
        assert status == 200, (status, body)
        tables = json.loads(body)["tables"]
        assert len(tables) == 1 and tables[0]["name"] == "placed", tables
        return json.loads(tables[0]["indexes_json"])

    def assert_sql_read(api, count):
        deadline = time.monotonic() + 15
        while True:
            status, body = json_request(
                api + "/db/v1/sql",
                "POST",
                {"statement": 'SELECT "count" FROM placed'},
                timeout=5,
            )
            if status != 503 or time.monotonic() >= deadline:
                break
            time.sleep(0.2)
        assert status == 200, (status, body)
        assert json.loads(body)["rows"] == [[str(count)]], body

    def assert_public_index_lifecycle(writer, reader, count):
        index_name = "qualified_text"
        table_url = writer + "/db/v1/tables/placed"
        index_url = table_url + "/indexes/" + index_name

        def search(label):
            return json_request(
                reader + query_path,
                "POST",
                {
                    "full_text_index": index_name,
                    "full_text_search": {"match": label, "field": "label"},
                    "fields": ["label"],
                    "limit": 10,
                },
            )

        def catalog_indexes():
            status, body = request(cluster, node, "POST", admin_route, {})
            assert status == 200, (status, body)
            table = next(
                table
                for table in json.loads(body)["tables"]
                if table["name"] == "placed"
            )
            return json.loads(table["indexes_json"])

        previous_incarnation = None
        previous_label = None
        for label in ("quorumneedle", "replacementneedle"):
            status, body = json_request(
                table_url + "/batch",
                "POST",
                {
                    "inserts": {"first": {"count": count, "label": label}},
                    "sync_level": "write",
                },
                timeout=35,
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
            status, body = json_request(
                index_url, "POST", {"type": "full_text", "field": "label"}, timeout=35
            )
            assert status == 201, (status, body)
            incarnation = catalog_indexes()[index_name]["_index_incarnation"]
            assert incarnation and incarnation != previous_incarnation, incarnation
            previous_incarnation = incarnation

            deadline = time.monotonic() + 35
            while True:
                status, body = search(label)
                if status == 200:
                    result = json.loads(body)["responses"][0]
                    if result["status"] == 200:
                        hits = (result.get("hits") or {}).get("hits", [])
                        if hits:
                            assert [
                                (hit["_id"], hit["_source"]["label"]) for hit in hits
                            ] == [("first", label)], result
                            break
                assert time.monotonic() < deadline, (status, body)
                time.sleep(0.2)
            if previous_label is not None:
                status, body = search(previous_label)
                assert status == 200, (status, body)
                result = json.loads(body)["responses"][0]
                assert result["status"] == 200 and not (result.get("hits") or {}).get(
                    "hits"
                ), result
            previous_label = label

            # This test is the only writer of the named index. Check its
            # incarnation before retrying an explicitly unapplied deletion.
            deadline = time.monotonic() + 35
            while True:
                remaining = deadline - time.monotonic()
                assert remaining > 0, (status, body)
                status, body = json_request(index_url, "DELETE", timeout=remaining)
                if status != 503:
                    break
                outcome = json.loads(body)
                if outcome.get("error") != "metadata_mutation_not_applied" or (
                    outcome.get("retryable") is not True
                ):
                    break
                assert (
                    catalog_indexes()[index_name]["_index_incarnation"] == incarnation
                )
                time.sleep(0.2)
            assert status == 201, (status, body)
            assert index_name not in catalog_indexes()
        status, body = json_request(index_url, "DELETE", timeout=35)
        assert status == 404, (status, body)

    def assert_identified_batch_from_unplaced_node(group, voter, read_path):
        ingress = 103
        start_data(ingress)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and processes[ingress].poll() is None:
            status, body = request(cluster, node, "POST", admin_route, {})
            assert status == 200, (status, body)
            snapshot = json.loads(body)
            store = next(
                (store for store in snapshot["stores"] if store["store_id"] == ingress),
                None,
            )
            if store and store["live"] and store["status_generation"]:
                intents = [
                    intent
                    for intent in snapshot["placement_intents"]
                    if intent["record"]["group_id"] == group
                ]
                assert {intent["record"]["local_node_id"] for intent in intents} == set(
                    ids
                ), intents
                assert all(
                    report["group_id"] != group
                    for report in (store.get("group_statuses") or [])
                ), store
                break
            time.sleep(0.2)
        else:
            raise AssertionError("The unplaced API node did not register")

        batch_path = "/db/v1/tables/placed/batch"
        headers = {"Idempotency-Key": f"{group}:unplaced-ingress"}
        increment = {
            "transforms": [
                {
                    "key": "first",
                    "operations": [{"op": "$inc", "path": "count", "value": 1}],
                }
            ],
            "sync_level": "write",
        }
        ingress_url = store["api_url"]
        for target in (ingress_url, voter, ingress_url):
            status, body = json_request(
                target + batch_path, "POST", increment, headers=headers
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
        status, body = json_request(
            ingress_url + batch_path,
            "POST",
            {"deletes": ["first"], "sync_level": "write"},
            headers=headers,
        )
        assert status == 409 and b"already used" in body, (status, body)
        status, body = json_request(voter + read_path, "GET")
        assert status == 200 and json.loads(body)["count"] == 3, (status, body)
        processes[ingress].kill()
        processes[ingress].wait(timeout=15)
        print(
            "Verified identified writes through a data node outside shard placement",
            flush=True,
        )

    def start_data(node_id):
        home = cluster.root / f"data-{node_id}"
        home.mkdir(exist_ok=True)
        logs[node_id] = home / "process.log"
        args = [
            str(binary),
            "--data-dir",
            str(home),
            "--node-id",
            str(node_id),
            "--store-id",
            str(node_id),
            "--metadata-api",
            cluster.cluster[str(node)]["orchestration_url"],
            "--health",
            "false",
            "--auth",
            "false",
        ]
        if quepaxa_data:
            args.append("--quepaxa-data")
        environment = {**os.environ, **cluster.credentials}
        if worker_probe is not None:
            environment.update(worker_probe.environment(node_id))
        with logs[node_id].open("ab") as log:
            processes[node_id] = subprocess.Popen(
                args,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=environment,
            )

    try:
        for node_id in ids:
            start_data(node_id)

        route = "/internal/v1/tables/placed"
        table_created = False
        deadline = time.monotonic() + 90
        last = None
        while time.monotonic() < deadline and all(
            proc.poll() is None for proc in processes.values()
        ):
            status, body = request(cluster, node, "POST", admin_route, {})
            assert status == 200, (status, body)
            last = json.loads(body)
            stores = {store["store_id"]: store for store in last["stores"]}
            if not all(i in stores and stores[i]["status_generation"] for i in ids):
                time.sleep(0.2)
                continue
            for i in ids:
                store = stores[i]
                assert store["node_id"] == i and store["live"], store
                assert (
                    store["reporter_incarnation"] and store["replica_root_incarnation"]
                ), store
                key = store["replica_root_public_key"]
                if isinstance(key, str):
                    key = key.encode()
                assert len(key) == 32 and any(key), store
            if not table_created:
                schema = {
                    "version": 0,
                    "default_type": "doc",
                    "document_schemas": {
                        "doc": {
                            "schema": {
                                "type": "object",
                                "properties": {"count": {"type": "integer"}},
                                "required": ["count"],
                            }
                        }
                    },
                }
                status, body = request(cluster, node, "POST", route, {"schema": schema})
                assert status == 201, (status, body)
                table_created = True
                continue
            intents = last["placement_intents"]
            if intents:
                assert len(intents) == 3, intents
                assert {intent["record"]["local_node_id"] for intent in intents} == set(
                    ids
                )
                assert all(
                    set(intent["peer_node_ids"]) == set(ids) for intent in intents
                )
                groups = {intent["record"]["group_id"] for intent in intents}
                assert len(groups) == 1, intents
                if quepaxa_data:
                    assert all(
                        intent["record"]["bootstrap_mode"] == "quepaxa_genesis"
                        for intent in intents
                    ), intents
                    marker = f"quepaxa-data-admitted-{next(iter(groups))}"
                    if all(
                        any((cluster.root / f"data-{i}").rglob(marker)) for i in ids
                    ):
                        if sql_session:
                            assert_public_sql_session_recovery(
                                cluster, stores[100]["api_url"] + "/db/v1/sql"
                            )
                            return intents
                        if sql_sequence:
                            assert_public_sql_sequence_recovery(
                                cluster, {i: stores[i]["api_url"] for i in ids}
                            )
                            return intents
                        if sql_ddl or sql_drop or sql_fk:
                            assert_public_sql_recovery(
                                cluster,
                                processes,
                                {i: stores[i]["api_url"] for i in ids},
                                start_data,
                                sql_drop=sql_drop,
                                sql_fk=sql_fk,
                            )
                            return intents
                        if worker_probe is not None:
                            worker_probe.run(
                                processes,
                                {i: stores[i]["api_url"] for i in ids},
                                authoritative_indexes,
                            )
                            return intents
                        writer = stores[100]["api_url"]
                        status, body = json_request(
                            writer + "/db/v1/tables/placed/batch",
                            "POST",
                            {"inserts": {"first": {"count": 1}}, "sync_level": "write"},
                            timeout=35,
                        )
                        assert (
                            status == 201 and json.loads(body)["status"] == "committed"
                        ), (status, body)
                        peer = stores[101]["api_url"]
                        if mixed_rows is not None:
                            measure_public_mixed_rows(
                                writer, peer, "quepaxa", *mixed_rows
                            )
                        read_path = "/db/v1/tables/placed/documents/first?consistency=read_index"
                        status, body = json_request(peer + read_path, "GET")
                        assert status == 200 and json.loads(body)["count"] == 1, (
                            status,
                            body,
                        )
                        # Cold reopen with only the two voters that did not
                        # originate the write.
                        for proc in processes.values():
                            proc.kill()
                            proc.wait(timeout=15)
                        for voter in (101, 102):
                            start_data(voter)
                        previous = stores
                        restart_deadline = time.monotonic() + 60
                        while time.monotonic() < restart_deadline:
                            status, body = request(
                                cluster, node, "POST", admin_route, {}
                            )
                            assert status == 200, (status, body)
                            restarted = {
                                store["store_id"]: store
                                for store in json.loads(body)["stores"]
                            }
                            if all(
                                restarted[i]["reporter_incarnation"]
                                != previous[i]["reporter_incarnation"]
                                for i in (101, 102)
                            ):
                                try:
                                    status, body = json_request(
                                        restarted[101]["api_url"] + read_path, "GET"
                                    )
                                    if status == 200:
                                        assert json.loads(body)["count"] == 1, body
                                        break
                                except (
                                    urllib.error.URLError,
                                    TimeoutError,
                                    ConnectionError,
                                ):
                                    pass
                            time.sleep(0.2)
                        else:
                            raise AssertionError(
                                "Cold QuePaxa data quorum did not recover the committed row"
                            )
                        left = restarted[101]["api_url"]
                        right = restarted[102]["api_url"]
                        batch_path = "/db/v1/tables/placed/batch"
                        status, body = json_request(
                            right + batch_path,
                            "POST",
                            {"inserts": {"first": {"count": 2}}, "sync_level": "write"},
                            timeout=35,
                        )
                        assert (
                            status == 201 and json.loads(body)["status"] == "committed"
                        ), (status, body)
                        status, body = json_request(left + read_path, "GET")
                        assert status == 200 and json.loads(body)["count"] == 2, (
                            status,
                            body,
                        )
                        assert_scan_and_query(left, right, 2)
                        assert_public_schema_update(left)
                        assert_sql_read(right, 2)
                        assert_identified_batch_from_unplaced_node(
                            next(iter(groups)), right, read_path
                        )
                        assert_public_index_lifecycle(left, right, 3)
                        status, body = json_request(
                            left + batch_path,
                            "POST",
                            {"deletes": ["first"], "sync_level": "write"},
                            timeout=35,
                        )
                        assert status == 201 and json.loads(body)["deleted"] == 1, (
                            status,
                            body,
                        )
                        status, body = json_request(right + read_path, "GET")
                        assert status == 404, (status, body)
                        processes[102].kill()
                        processes[102].wait(timeout=15)
                        status, body = json_request(left + read_path, "GET")
                        assert status == 503, (status, body)
                        status, body = json_request(
                            left + "/db/v1/sql",
                            "POST",
                            {"statement": 'SELECT "count" FROM placed'},
                        )
                        assert status == 503 and json.loads(body)["retryable"], (
                            status,
                            body,
                        )
                        status, body = json_request(left + scan_path, "POST", scan)
                        assert status == 503, (status, body)
                        status, body = json_request(left + query_path, "POST", query)
                        assert status == 503 or (
                            status == 200
                            and json.loads(body)["responses"][0]["status"] == 503
                        ), (status, body)
                        return intents
                    time.sleep(0.2)
                    continue
                members = {
                    i: next(
                        (
                            report
                            for report in stores[i]["group_statuses"]
                            if report["group_id"] in groups
                            and report["local_voter"]
                            and report["voter_count"] == len(ids)
                        ),
                        None,
                    )
                    for i in ids
                }
                leaders = [
                    i
                    for i, report in members.items()
                    if report and report["local_leader"]
                ]
                if all(members.values()) and len(leaders) == 1:
                    if sql_validation_cli:
                        assert_public_sql_recovery(
                            cluster,
                            processes,
                            {i: stores[i]["api_url"] for i in ids},
                            start_data,
                            sql_validation_cli=sql_validation_cli,
                        )
                        return intents
                    leader = leaders[0]
                    status, body = json_request(
                        stores[leader]["api_url"] + "/db/v1/tables/placed/batch",
                        "POST",
                        {"inserts": {"first": {"count": 1}}, "sync_level": "write"},
                        timeout=35,
                    )
                    assert status == 201, (status, body)
                    result = json.loads(body)
                    assert (
                        result["status"] == "committed" and result["inserted"] == 1
                    ), (
                        status,
                        body,
                    )
                    follower = next(i for i in ids if i != leader)
                    if mixed_rows is not None:
                        measure_public_mixed_rows(
                            stores[leader]["api_url"],
                            stores[follower]["api_url"],
                            "raft",
                            *mixed_rows,
                        )
                    status, body = json_request(
                        stores[follower]["api_url"]
                        + "/db/v1/tables/placed/documents/first?consistency=read_index",
                        "GET",
                    )
                    assert status == 200 and json.loads(body)["count"] == 1, (
                        status,
                        body,
                    )
                    status, body = json_request(
                        stores[follower]["api_url"] + "/db/v1/tables/placed/batch",
                        "POST",
                        {"deletes": ["first"], "sync_level": "write"},
                        headers={
                            "Idempotency-Key": f"{next(iter(groups))}:ordinary-raft"
                        },
                    )
                    assert status == 400 and b"Idempotency-Key" in body, (status, body)
                    assert_scan_and_query(
                        stores[follower]["api_url"], stores[follower]["api_url"], 1
                    )
                    assert_public_schema_update(stores[leader]["api_url"])
                    assert_sql_read(stores[follower]["api_url"], 1)
                    assert_public_index_lifecycle(
                        stores[leader]["api_url"], stores[follower]["api_url"], 1
                    )
                    return intents
            time.sleep(0.2)
        observed = None if last is None else last["placement_intents"]
        raise AssertionError(f"Data nodes did not report the placed shard: {observed}")
    except Exception as err:
        output = {
            i: path.read_text(errors="replace")[-3500:] for i, path in logs.items()
        }
        metadata_logs = {
            i: (proc.poll(), cluster.logs[i].read_text(errors="replace")[-3500:])
            for i, proc in cluster.processes.items()
        }
        raise AssertionError(
            f"Shard exercise failed: {err}. Metadata voters: {metadata_logs}. Data logs: {output}"
        ) from err
    finally:
        for proc in processes.values():
            if proc.poll() is None:
                proc.kill()
        for proc in processes.values():
            proc.wait(timeout=15)


def exercise(
    binary,
    root,
    data_binary=None,
    quepaxa_data=False,
    worker_probe=None,
    *,
    sql_ddl=False,
    sql_drop=False,
    sql_fk=False,
    sql_sequence=False,
    sql_session=False,
    sql_validation_cli=None,
    mixed_rows=None,
):
    with MetadataCluster(str(binary), root) as cluster:
        cluster.credentials.update(
            ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE="enforce",
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="quepaxa-qualification-settings",
        )

        qualify_placement = bool(
            sql_drop or sql_fk or sql_sequence or sql_session or sql_validation_cli
        )

        def provision(node):
            cluster.start(
                node,
                "provision",
                catalog=True,
                initial_placement=qualify_placement,
                placement_backend="quepaxa"
                if qualify_placement and quepaxa_data
                else "raft",
            )

        provision(1)
        await_ready(cluster, (1,), expected=503)
        for node in (2, 3):
            provision(node)
        await_ready(cluster, (1, 2, 3))
        if qualify_placement:
            assert_initial_placement(
                cluster,
                data_binary,
                2,
                "/internal/v1/catalog/linearizable-snapshot",
                quepaxa_data,
                sql_drop=sql_drop,
                sql_fk=sql_fk,
                sql_sequence=sql_sequence,
                sql_session=sql_session,
                sql_validation_cli=sql_validation_cli,
            )
            return

        head_route = "/metadata/v1/head"
        status, body = request(cluster, 1, "GET", head_route)
        assert status == 200, (status, body)
        original_head = json.loads(body)
        status, body = request(cluster, 1, "GET", "/metadata/v1/runtime-topology")
        assert status == 200, (status, body)
        topology = json.loads(body)
        for field in ("metadata_group_id", "metadata_incarnation"):
            assert topology[field] == original_head[field], topology
        assert topology["metadata_raft_role"] == "absent", topology
        assert topology.get("metadata_raft_leader_id") is None, topology

        status_route = "/metadata/v1/status"
        status, body = request(cluster, 1, "GET", status_route, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "GET", status_route)
        assert status == 200, (status, body)
        initial_status = json.loads(body)
        for field in ("metadata_group_id", "metadata_incarnation"):
            assert initial_status[field] == topology[field], initial_status
        assert initial_status["metadata_raft_role"] == "absent", initial_status
        assert initial_status["metadata_epoch"] > 0, initial_status

        table = "/internal/v1/tables/qualified"
        status, body = request(cluster, 1, "POST", table, {}, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "POST", table, {})
        assert status == 201, (status, body)
        status, body = request(cluster, 1, "GET", status_route)
        assert status == 200, (status, body)
        assert json.loads(body)["metadata_epoch"] > initial_status["metadata_epoch"], (
            body
        )
        readiness_route = "/internal/v1/catalog/store-root-readiness"
        status, body = request(cluster, 1, "POST", readiness_route, {})
        assert status == 200, (status, body)
        activated = json.loads(body)["activated_version"]
        assert activated > 0
        registration = {
            "node_id": 99,
            "store_id": 99,
            "reporter_incarnation": 10,
            "replica_root_incarnation": 17,
            "api_url": "http://data.local:8080",
        }
        status, body = request(
            cluster, 1, "POST", "/internal/v1/nodes", registration, signed=False
        )
        assert status == 403, (status, body)
        status, body = request(
            cluster, 1, "POST", "/internal/v1/nodes", {**registration, "store_id": 98}
        )
        assert status == 400, (status, body)
        status, body = request(cluster, 1, "POST", "/internal/v1/nodes", registration)
        assert status == 202, (status, body)
        update_route = "/internal/v1/nodes/99/status/update"
        report = {
            "store_id": 99,
            "reporter_incarnation": 10,
            "status_generation": 1,
            "group_statuses": [{"group_id": 700, "raft_term": 1}],
        }
        update = {"sequence": 1, "report": report}
        status, body = request(cluster, 1, "POST", update_route, update, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "POST", update_route, update)
        assert status == 200, (status, body)
        cursor = json.loads(body)
        admin_route = "/internal/v1/catalog/linearizable-snapshot"
        definition = assert_definition_changes(
            cluster, 1, table, admin_route, original_head, other_node=2
        )
        route = "/internal/v2/catalog/linearizable-table-routing-snapshot"
        lookup = {"table_name": "qualified"}
        status, body = request(cluster, 1, "POST", route, lookup)
        assert status == 200, (status, body)
        original = json.loads(body)["tables"]
        assert len(original) == 1, original
        status, body = request(cluster, 1, "POST", admin_route, {}, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "POST", admin_route, {})
        assert status == 200, (status, body)
        admin_original = json.loads(body)
        assert len(admin_original["tables"]) == 1, admin_original
        assert len(admin_original["nodes"]) == 1, admin_original
        assert len(admin_original["stores"]) == 1, admin_original
        for node in (1, 2, 3):
            cluster.stop(node)

        cluster.start(1)
        assert cluster.processes[1].wait(timeout=15) != 0
        assert "QuePaxaCatalogRoot" in cluster.logs[1].read_text()
        del cluster.processes[1]
        for node in (2, 3):
            cluster.start(
                node,
                "recover",
                catalog=True,
                initial_placement=data_binary is not None,
                placement_backend="quepaxa" if quepaxa_data else "raft",
            )
        await_ready(cluster, (2, 3))
        status, body = request(cluster, 2, "GET", head_route)
        assert status == 200, (status, body)
        recovered_head = json.loads(body)
        for field in ("metadata_group_id", "metadata_incarnation"):
            assert recovered_head[field] == original_head[field], recovered_head
        status, body = request(cluster, 2, "POST", route, lookup)
        assert status == 200 and json.loads(body)["tables"] == original, (status, body)
        status, body = request(cluster, 2, "POST", admin_route, {})
        assert status == 200, (status, body)
        recovered = json.loads(body)
        for collection in ("tables", "nodes", "stores", "schema_progresses"):
            assert recovered[collection] == admin_original[collection], recovered
        assert recovered["tables"] == [definition], recovered
        status, body = request(cluster, 2, "POST", readiness_route, {})
        assert status == 200 and json.loads(body)["activated_version"] == activated
        for voter in (2, 3):
            retirement_queue = catalog_call(
                cluster, voter, {"table_retirement_queue": 0}
            )
            assert retirement_queue == {"next": 0, "lookup": None}, retirement_queue
        status, body = request(cluster, 2, "POST", update_route, update)
        assert status == 200 and json.loads(body) == cursor, (status, body)
        newer_report = {
            **report,
            "status_generation": 2,
            "group_statuses": [{"group_id": 700, "raft_term": 2}],
        }
        next_update = {"sequence": 2, "base": cursor, "report": newer_report}
        status, body = request(cluster, 2, "POST", update_route, next_update)
        assert status == 200 and json.loads(body)["sequence"] == 2, (status, body)
        status, body = request(cluster, 3, "POST", update_route, update)
        assert status == 409, (status, body)
        status, body = request(cluster, 3, "DELETE", table)
        assert status == 200, (status, body)
        status, body = request(cluster, 2, "POST", route, lookup)
        assert status == 200 and json.loads(body)["tables"] == [], (status, body)
        if data_binary is not None:
            placement = assert_initial_placement(
                cluster,
                data_binary,
                2,
                admin_route,
                quepaxa_data,
                worker_probe,
                sql_ddl=sql_ddl,
                mixed_rows=mixed_rows,
            )
            if sql_ddl:
                return
            for node in (2, 3):
                cluster.stop(node)
            for node in (2, 3):
                cluster.start(
                    node,
                    "recover",
                    catalog=True,
                    initial_placement=True,
                    placement_backend="quepaxa" if quepaxa_data else "raft",
                )
            await_ready(cluster, (2, 3))
            status, body = request(cluster, 3, "POST", admin_route, {})
            assert status == 200, (status, body)
            recovered_placement = {
                intent["record"]["local_node_id"]: intent
                for intent in json.loads(body)["placement_intents"]
            }
            assert recovered_placement == {
                intent["record"]["local_node_id"]: intent for intent in placement
            }, recovered_placement
        cluster.stop(3)
        status, body = request(cluster, 2, "GET", status_route)
        assert status == 200, (status, body)
        local_status = json.loads(body)
        assert (
            local_status["metadata_epoch"] >= admin_original["status"]["metadata_epoch"]
        )
        assert local_status["metadata_raft_role"] == "absent", local_status
        status, body = request(cluster, 2, "POST", route, lookup)
        assert status == 503, (status, body)
        status, body = request(cluster, 2, "POST", admin_route, {})
        assert status == 503, (status, body)
        status, body = request(cluster, 2, "POST", readiness_route, {})
        assert status == 503, (status, body)
        status, body = request(cluster, 2, "POST", "/internal/v1/nodes", registration)
        assert status == 503, (status, body)
        status, body = request(cluster, 2, "POST", update_route, next_update)
        assert status == 503, (status, body)
        status, body = request(
            cluster,
            2,
            "POST",
            table + "/schema:mutate",
            {},
            headers={"X-Antfly-Schema-Mutation-Mode": "replace"},
        )
        assert status == 503, (status, body)


def exercise_raft_definitions(binary, root):
    root.mkdir()
    with MetadataCluster(str(binary), root) as cluster:
        cluster.credentials["ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE"] = "enforce"
        for node in (1, 2, 3):
            cluster.start(node)
        await_ready(cluster, (1, 2, 3))
        table = "/internal/v1/tables/qualified"
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            status, body = request(cluster, 1, "GET", "/metadata/v1/status")
            assert status == 200, (status, body)
            leader = json.loads(body)["metadata_raft_leader_id"]
            if leader in (1, 2, 3):
                status, body = request(cluster, leader, "POST", table, {})
                if status != 426:
                    assert status == 201, (status, body)
                    break
            time.sleep(0.1)
        else:
            raise AssertionError("Raft metadata did not admit table creation")
        status, body = request(cluster, leader, "GET", "/metadata/v1/head")
        assert status == 200, (status, body)
        assert_definition_changes(
            cluster,
            leader,
            table,
            "/internal/v1/catalog/linearizable-snapshot",
            json.loads(body),
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--data-binary", type=Path)
    parser.add_argument("--quepaxa-data", action="store_true")
    qualification = parser.add_mutually_exclusive_group()
    qualification.add_argument(
        "--sql-ddl",
        action="store_true",
        help="Verify SQL table creation, cold metadata recovery and row writes after voter loss",
    )
    qualification.add_argument(
        "--sql-drop",
        action="store_const",
        const="restrict",
        help="Verify SQL table retirement across cold metadata restarts",
    )
    qualification.add_argument(
        "--sql-drop-cascade",
        dest="sql_drop",
        action="store_const",
        const="cascade",
        help="Verify queued SQL CASCADE retirement across cold metadata restarts",
    )
    qualification.add_argument(
        "--sql-drop-cascade-views",
        dest="sql_drop",
        action="store_const",
        const="cascade-views",
        help="Verify SQL CASCADE removes dependent views across cold metadata restarts",
    )
    qualification.add_argument(
        "--sql-fk",
        type=Path,
        metavar="ANTFLY_CLI",
        help="Enroll local roots using this CLI, then verify foreign-key publication, enforcement and cold recovery",
    )
    qualification.add_argument(
        "--sql-sequence",
        action="store_true",
        help="Verify public SQL sequence lifecycle and allocations across cold metadata recovery",
    )
    qualification.add_argument(
        "--sql-session",
        action="store_true",
        help="Open, recover and retire a public SQL connection on QuePaxa metadata",
    )
    qualification.add_argument(
        "--sql-schema-validation",
        type=Path,
        metavar="ANTFLY_CLI",
        help="Enroll signed Raft data roots and verify SQL SET NOT NULL through QuePaxa metadata",
    )
    qualification.add_argument(
        "--mixed-rows",
        type=int,
        nargs=2,
        metavar=("CLIENTS", "PAIRS_PER_CLIENT"),
        help="Measure concurrent durable updates and strong point reads on the placed shard",
    )
    args = parser.parse_args()
    if (
        args.sql_ddl
        or args.sql_drop
        or args.sql_fk
        or args.sql_sequence
        or args.sql_session
    ) and not args.quepaxa_data:
        parser.error("The SQL qualification options require --quepaxa-data")
    if args.quepaxa_data and args.data_binary is None:
        parser.error("--quepaxa-data requires --data-binary")
    if args.sql_schema_validation and (args.data_binary is None or args.quepaxa_data):
        parser.error("--sql-schema-validation requires --data-binary with Raft data")
    if args.mixed_rows and (args.data_binary is None or min(args.mixed_rows) < 1):
        parser.error("--mixed-rows requires --data-binary and two positive counts")
    with tempfile.TemporaryDirectory(prefix="quepaxa-catalog-") as root:
        exercise(
            args.binary.resolve(),
            Path(root),
            args.data_binary.resolve() if args.data_binary else None,
            args.quepaxa_data,
            sql_ddl=args.sql_ddl,
            sql_drop=args.sql_drop,
            sql_fk=args.sql_fk.resolve() if args.sql_fk else False,
            sql_sequence=args.sql_sequence,
            sql_session=args.sql_session,
            sql_validation_cli=args.sql_schema_validation.resolve()
            if args.sql_schema_validation
            else None,
            mixed_rows=args.mixed_rows,
        )
        if not (
            args.sql_drop
            or args.sql_fk
            or args.sql_sequence
            or args.sql_session
            or args.sql_schema_validation
        ):
            exercise_raft_definitions(args.binary.resolve(), Path(root) / "raft")
    if args.sql_session:
        print(
            "A public SQL connection executed commands before and after a cold "
            "QuePaxa metadata majority restart, then closed and rejected reuse."
        )
        raise SystemExit(0)
    if args.sql_schema_validation:
        print(
            "SQL SET NOT NULL published through QuePaxa metadata with Raft data. "
            "Cold metadata majorities recovered the admitted job and published schema, "
            "and the data tier rejected NULL."
        )
        raise SystemExit(0)
    if args.sql_sequence:
        print(
            "SQL sequence allocations and retirement survived cold metadata majority restarts."
        )
        raise SystemExit(0)
    if args.sql_fk:
        print(
            "Foreign-key enforcement survived cold metadata and data majority restarts and concurrent parent deletes."
        )
        raise SystemExit(0)
    if args.sql_drop:
        operation = (
            "DROP TABLE" if args.sql_drop == "restrict" else "DROP TABLE CASCADE"
        )
        print(
            f"Public SQL {operation} retired the populated table and the deletion "
            "survived a cold metadata majority restart."
        )
        raise SystemExit(0)
    print(
        "Both metadata engines verified schema admission, stamped replacements and named index mutations. QuePaxa also verified signed requests, store report replay, engine exclusion and cold quorum recovery."
    )
    if args.sql_ddl:
        print(
            "Public SQL CREATE TABLE recovered on a cold metadata majority. "
            "The surviving data quorum recovered an acknowledged insert and committed an update and delete."
        )
    elif args.quepaxa_data:
        print(
            "Production QuePaxa data voters verified cold quorum recovery, row and schema mutations, full-text index search and recreation, point reads, scans, queries, SQL reads, and rejection of strong reads after quorum loss."
        )
    elif args.data_binary:
        print(
            "Production Raft data voters verified row and schema mutations, follower point reads, scans, queries, SQL reads, and full-text index search and recreation on a shard placed by QuePaxa metadata."
        )
