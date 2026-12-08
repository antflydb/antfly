# SPDX-License-Identifier: Apache-2.0
"""Exercise catalog provisioning and recovery in the production metadata executable."""

import argparse
import base64
import hashlib
import hmac
import json
import os
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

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


def request(cluster, node, method, path, body=None, *, signed=True):
    uri = cluster.cluster[str(node)]["orchestration_url"] + path
    headers = {"Content-Type": "application/json"}
    if signed:
        headers["X-Antfly-Trusted-Principal"] = service_token(cluster.credentials)
    data = json.dumps(body).encode() if body is not None else None
    outgoing = urllib.request.Request(uri, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(outgoing, timeout=8) as res:
            return res.status, res.read()
    except urllib.error.HTTPError as err:
        return err.code, err.read()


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


def assert_data_startup(cluster, binary, node, admin_route):
    home = cluster.root / "data"
    home.mkdir()
    log_path = home / "process.log"
    args = [
        str(binary),
        "--data-dir",
        str(home),
        "--node-id",
        "100",
        "--store-id",
        "100",
        "--metadata-api",
        cluster.cluster[str(node)]["orchestration_url"],
        "--health",
        "false",
        "--auth",
        "false",
    ]
    with log_path.open("wb") as log:
        data = subprocess.Popen(
            args,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            env={**os.environ, **cluster.credentials},
        )
    try:
        deadline = time.monotonic() + 90
        while data.poll() is None and time.monotonic() < deadline:
            status, body = request(cluster, node, "POST", admin_route, {})
            assert status == 200, (status, body)
            for store in json.loads(body)["stores"]:
                if store["store_id"] != 100 or store["status_generation"] == 0:
                    continue
                assert store["node_id"] == 100 and store["live"], store
                assert (
                    store["reporter_incarnation"] and store["replica_root_incarnation"]
                ), store
                public_key = store["replica_root_public_key"]
                if isinstance(public_key, str):
                    public_key = public_key.encode()
                assert len(public_key) == 32 and any(public_key), store
                return
            time.sleep(0.2)
        raise AssertionError(
            f"Data process did not register and publish status (exit={data.poll()})\n"
            f"{log_path.read_text(errors='replace')[-8000:]}"
        )
    finally:
        if data.poll() is None:
            data.kill()
        data.wait(timeout=15)


def exercise(binary, root, data_binary=None):
    with MetadataCluster(str(binary), root) as cluster:
        cluster.credentials["ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE"] = "enforce"
        cluster.start(1, "provision", catalog=True)
        await_ready(cluster, (1,), expected=503)
        for node in (2, 3):
            cluster.start(node, "provision", catalog=True)
        await_ready(cluster, (1, 2, 3))
        head_route = "/metadata/v1/head"
        status, body = request(cluster, 1, "GET", head_route)
        assert status == 200, (status, body)
        original_head = json.loads(body)

        table = "/internal/v1/tables/qualified"
        status, body = request(cluster, 1, "POST", table, {}, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "POST", table, {})
        assert status == 201, (status, body)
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
        route = "/internal/v2/catalog/linearizable-table-routing-snapshot"
        lookup = {"table_name": "qualified"}
        status, body = request(cluster, 1, "POST", route, lookup)
        assert status == 200, (status, body)
        original = json.loads(body)["tables"]
        assert len(original) == 1, original
        admin_route = "/internal/v1/catalog/linearizable-snapshot"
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
            cluster.start(node, "recover", catalog=True)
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
        for collection in ("tables", "nodes", "stores"):
            assert recovered[collection] == admin_original[collection], recovered
        status, body = request(cluster, 2, "POST", readiness_route, {})
        assert status == 200 and json.loads(body)["activated_version"] == activated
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
            assert_data_startup(cluster, data_binary, 2, admin_route)
        cluster.stop(3)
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--data-binary", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="quepaxa-catalog-") as root:
        exercise(
            args.binary.resolve(),
            Path(root),
            args.data_binary.resolve() if args.data_binary else None,
        )
    print(
        "Metadata catalog signed requests, store report replay, engine exclusion and cold quorum recovery passed."
    )
    if args.data_binary:
        print("Data process registered and published its first store report.")
