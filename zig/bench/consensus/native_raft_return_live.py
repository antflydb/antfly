# SPDX-License-Identifier: Apache-2.0
"""Qualify a sealed native QuePaxa image on production metadata and data processes."""

import argparse
import base64
import contextlib
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
from pathlib import Path

from hosted_agent_recovery import MetadataCluster
from hosted_catalog_recovery import (
    await_ready,
    enroll_store_roots,
    json_request,
    request,
    service_token,
    setting_grant,
)


SOURCE = (11, 12, 13)
TARGET = (14, 15, 16)
ADMIN = "/internal/v1/catalog/linearizable-snapshot"
TEST = "QuePaxa shard work transfers between voters"


def await_value(action, description, timeout=60):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = action()
            if value is not None:
                return value
        except (TimeoutError, ConnectionError, urllib.error.URLError) as exc:
            last = exc
        time.sleep(0.2)
    raise AssertionError((description, last))


def snapshot(cluster, node):
    status, body = request(cluster, node, "POST", ADMIN, {})
    if status == 503:
        return None
    assert status == 200, (status, body)
    return json.loads(body)


def placement(cluster, node, voters, mode):
    view = snapshot(cluster, node)
    if view is None:
        return None
    intents = view["placement_intents"]
    if {row["record"]["local_node_id"] for row in intents} == set(voters) and all(
        row["record"]["bootstrap_mode"] == mode for row in intents
    ):
        return view
    return None


def cutover(cluster, node, command):
    payload = {"native_raft_return_cutover": command}
    status, body = request(
        cluster,
        node,
        "POST",
        "/internal/v1/system-catalog",
        payload,
        headers={
            "X-Antfly-Setting-Grant": setting_grant(
                cluster.credentials, payload, "admin"
            ),
            "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
            "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
            "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
        },
    )
    assert status == 200, (status, body)
    return json.loads(body)["applied"]


def return_test(metadata, data, fixture, root):
    with (
        MetadataCluster(str(metadata), root) as cluster,
        contextlib.ExitStack() as stack,
    ):
        cluster.credentials.update(
            ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE="enforce",
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="native-return-qualification",
            ANTFLY_TEST_NATIVE_RETURN_FIXTURE=str(root),
        )
        env = {**os.environ, **cluster.credentials, "PYTHONDONTWRITEBYTECODE": "1"}
        fixture_command = [str(fixture), "--suite-filter", TEST, "--require-no-skips"]
        subprocess.run(fixture_command, env=env, check=True, timeout=60)
        roots = json.loads((root / "roots.json").read_text())
        ports = {}
        for node in SOURCE + TARGET:
            sockets = [stack.enter_context(socket.socket()) for _ in range(2)]
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            ports[node] = sockets

        for node in (1, 2, 3):
            cluster.start(
                node,
                "provision",
                catalog=True,
                initial_placement=True,
                placement_backend="quepaxa",
            )
        await_ready(cluster, (1, 2, 3))
        status, body = request(
            cluster, 1, "POST", "/internal/v1/catalog/store-root-signing-readiness", {}
        )
        assert status == 200, (status, body)

        def port(node, index):
            return ports[node][index].getsockname()[1]

        api_ports = {node: port(node, 0) for node in ports}
        raft_ports = {node: port(node, 1) for node in ports}
        apis = {node: f"http://127.0.0.1:{value}" for node, value in api_ports.items()}

        def register(voters):
            for root_identity in roots:
                node = root_identity["node"]
                if node not in voters:
                    continue
                result = request(
                    cluster,
                    1,
                    "POST",
                    "/internal/v1/nodes",
                    {
                        "node_id": node,
                        "store_id": node,
                        "reporter_incarnation": node,
                        "replica_root_incarnation": root_identity["incarnation"],
                        "replica_root_public_key": root_identity["public_key"],
                        "api_url": apis[node],
                        "raft_url": f"http://127.0.0.1:{raft_ports[node]}",
                    },
                )
                assert result[0] == 202, (node, result)

        register(SOURCE)
        status, body = request(
            cluster,
            1,
            "POST",
            "/internal/v1/tables/docs",
            {
                "indexes": {},
                "schema": {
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
                },
            },
        )
        assert status == 201, (status, body)
        await_value(
            lambda: placement(cluster, 1, SOURCE, "quepaxa_genesis"), "source placement"
        )
        register(TARGET)
        source = await_value(
            lambda: placement(cluster, 1, SOURCE, "quepaxa_genesis"),
            "source and enrolled destinations",
        )
        assert {store["node_id"] for store in source["stores"]} == set(SOURCE + TARGET)
        enroll_store_roots(
            cluster,
            metadata.with_name("antfly"),
            source["status"]["metadata_incarnation"],
            {node: root / f"voter-{node}" for node in TARGET},
            (1, 2, 3),
        )
        shard = source["ranges"][0]["group_id"]
        data_processes = {}

        def data_args(node, returned):
            args = [
                str(data),
                "--node-id",
                str(node),
                "--store-id",
                str(node),
                "--data-dir",
                str(root / f"data-{node}"),
                "--replica-root-dir",
                str(root / f"voter-{node}"),
                "--replica-catalog-path",
                str(root / f"voter-{node}" / "catalog"),
                "--api-host",
                "127.0.0.1",
                "--api-port",
                str(api_ports[node]),
                "--raft-host",
                "127.0.0.1",
                "--raft-port",
                str(raft_ports[node]),
                "--auth",
                "false",
                "--health",
                "false",
                *[
                    part
                    for metadata_node in (1, 2, 3)
                    for part in (
                        "--metadata-api",
                        cluster.cluster[str(metadata_node)]["orchestration_url"],
                    )
                ],
            ]
            if returned:
                args.extend(
                    ("--raft-return-authorizations", str(root / "approved.json"))
                )
            return args

        def stop_data(node):
            process = data_processes.pop(node, None)
            if process is not None:
                process.kill()
                process.wait(timeout=20)

        def start_data(node, returned=True):
            for sock in ports[node]:
                sock.close()
            with (root / f"data-{node}.log").open("ab") as log:
                data_processes[node] = subprocess.Popen(
                    data_args(node, returned) + ["--quepaxa-data"],
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
            stack.callback(stop_data, node)

        doc_path = "/db/v1/tables/docs/documents/doc?consistency=read_index"
        advanced_path = (
            "/db/v1/tables/docs/documents/advanced-cut?consistency=read_index"
        )
        batch_path = "/db/v1/tables/docs/batch"

        def await_count(node, count, path=doc_path):
            def read():
                process = data_processes[node]
                if process.poll() is not None:
                    raise AssertionError(
                        (node, (root / f"data-{node}.log").read_text())
                    )
                status, body = json_request(apis[node] + path, "GET")
                return (
                    True
                    if status == 200 and json.loads(body)["count"] == count
                    else None
                )

            await_value(read, f"count {count} on data node {node}")

        for node in SOURCE:
            start_data(node, returned=False)

        def publish_schema():
            status, body = json_request(
                apis[SOURCE[0]] + "/db/v1/tables/docs/schema",
                "PATCH",
                {
                    "document_schemas": {
                        "doc": {"schema": {"properties": {"label": {"type": "string"}}}}
                    }
                },
                headers={"Content-Type": "application/merge-patch+json"},
            )
            if status in (404, 503, 504):
                return None
            assert status == 200 and json.loads(body)["schema"]["version"] == 1, (
                status,
                body,
            )
            return True

        await_value(publish_schema, "published source schema and column identities")
        historical = {"inserts": {"doc": {"count": 2}}, "sync_level": "write"}
        historical_headers = {
            "Content-Type": "application/json",
            "Idempotency-Key": f"{shard}:written-before-return",
        }

        def write_source(payload, headers):
            last = None

            def attempt():
                nonlocal last
                status, body = json_request(
                    apis[SOURCE[0]] + batch_path, "POST", payload, headers=headers
                )
                last = (status, body)
                if status in (404, 503, 504) or (
                    status == 500 and b'"error":"ReadUnavailable"' in body
                ):
                    return None
                assert status == 201, last
                return True

            try:
                await_value(attempt, "source write")
            except AssertionError as exc:
                raise AssertionError(("source write", last)) from exc

        write_source(
            {"inserts": {"ready": {"count": 0}}, "sync_level": "write"},
            {"Content-Type": "application/json"},
        )
        for node in SOURCE:
            await_count(
                node, 0, "/db/v1/tables/docs/documents/ready?consistency=read_index"
            )
        write_source(historical, historical_headers)
        for node in SOURCE:
            await_count(node, 2)

        control_path = f"/internal/v1/groups/{shard}/tables/docs/native-return-source"

        def control(node, command, *, grant=True):
            headers = {
                "Content-Type": "application/json",
                "X-Antfly-Trusted-Principal": service_token(cluster.credentials),
            }
            if grant:
                headers["X-Antfly-Setting-Grant"] = setting_grant(
                    cluster.credentials, command, "admin"
                )
            return json_request(
                apis[node] + control_path, "POST", command, headers=headers, timeout=25
            )

        draft_request = {
            "draft": {
                "destination": {
                    "migration": 1,
                    "group": shard,
                    "incarnation": "f" * 32,
                    "voters": TARGET,
                    "image_source": SOURCE[0],
                    "identified_rows": True,
                },
                "entries": 64,
                "snapshot_bytes": 8 * 1024 * 1024,
            }
        }

        def draft():
            status, body = control(SOURCE[0], draft_request)
            assert status == 200, (status, body)
            return json.loads(body)

        status, body = control(SOURCE[0], draft_request, grant=False)
        assert status == 403, (status, body)
        first = draft()
        write_source(
            {"inserts": {"advanced-cut": {"count": 1}}, "sync_level": "write"},
            {**historical_headers, "Idempotency-Key": f"{shard}:advanced-cut"},
        )
        await_count(SOURCE[0], 1, advanced_path)
        obsolete = {
            "plan": first["plan"],
            "approved": list(bytes.fromhex(first["plan_digest"])),
        }
        status, body = control(SOURCE[0], {"seal": obsolete})
        assert status == 409 and body == b"PrefixChanged", (status, body)
        image = draft()
        plan = image["plan"]
        approval = {"plan": plan, "approved": list(bytes.fromhex(image["plan_digest"]))}
        approved = {"plan": plan, "authorized": image["plan_digest"]}
        (root / "approved.json").write_text(json.dumps([approved]))
        (root / "snapshot.bin").write_bytes(
            base64.b64decode(image["snapshot_base64"], validate=True)
        )
        if image["manifest_base64"]:
            (root / "snapshot-manifest.bin").write_bytes(
                base64.b64decode(image["manifest_base64"], validate=True)
            )
        bundle = {"target_group": shard, "seals": [], "receipts": image["receipts"]}
        bundle_path = root / "return.json"
        bundle_path.write_text(json.dumps(bundle))

        for _ in range(2):
            status, body = control(SOURCE[0], {"seal": approval})
            assert status == 200 and json.loads(body)["cut"] == plan["cut"], (
                status,
                body,
            )

        status, body = control(SOURCE[0], draft_request)
        assert status == 409 and body == b"ConfigurationSealed", (status, body)

        def attest(node):
            last = None

            def attempt():
                nonlocal last
                if data_processes[node].poll() is not None:
                    raise AssertionError(
                        (node, (root / f"data-{node}.log").read_text())
                    )
                status, body = control(
                    node,
                    {"attest": {"approval": approval, "receipts": image["receipts"]}},
                )
                last = (status, body)
                if status in (409, 503):
                    return None
                assert status == 200, (node, status, body)
                return json.loads(body)

            try:
                return await_value(attempt, f"source attestation from {node}")
            except AssertionError as exc:
                raise AssertionError(("source attestation", node, last)) from exc

        stop_data(SOURCE[0])
        start_data(SOURCE[0], returned=False)
        bundle["seals"] = [attest(node) for node in SOURCE[:2]]
        bundle_path.write_text(json.dumps(bundle))
        for node in SOURCE:
            stop_data(node)
        print(
            "Production QuePaxa sources exported and sealed an approved native image.",
            flush=True,
        )

        ready = []
        for node in TARGET:
            for sock in ports[node]:
                sock.close()
            result = subprocess.run(
                data_args(node, True) + ["--stage-raft-return", str(root)],
                env=env,
                capture_output=True,
                timeout=60,
                check=False,
            )
            assert result.returncode == 0, (node, result.stdout, result.stderr)
            ready.append(json.loads(result.stdout))
        assert placement(cluster, 1, SOURCE, "quepaxa_genesis")
        command = {"plan": approved["plan"], "scope": ready[0]["scope"], "ready": ready}
        status, body = request(
            cluster,
            1,
            "POST",
            "/internal/v1/system-catalog",
            {"native_raft_return_cutover": command},
        )
        assert status == 403, (status, body)
        proof = ready[0]["proof"]
        classical = proof["signature"]
        altered = list(classical.encode() if isinstance(classical, str) else classical)
        altered[0] ^= 1
        signature = proof["mldsa87"]
        assert len(signature) == 6170
        changed = ("A" if signature[0] != "A" else "B") + signature[1:]
        for forged in (
            {**proof, "signature": altered},
            {**proof, "mldsa87": changed},
            ready[1]["proof"],
        ):
            assert not cutover(
                cluster,
                1,
                {**command, "ready": [{**ready[0], "proof": forged}, *ready[1:]]},
            )
            assert placement(cluster, 1, SOURCE, "quepaxa_genesis")
        assert cutover(cluster, 1, command)
        assert cutover(cluster, 2, command)
        assert placement(cluster, 3, TARGET, "native_raft_return")
        print("Live metadata atomically published the staged Raft targets.", flush=True)

        for node in TARGET:
            start_data(node)

        for node in TARGET:
            await_count(node, 2)
            await_count(node, 1, advanced_path)
        status, body = json_request(
            apis[TARGET[1]] + batch_path, "POST", historical, headers=historical_headers
        )
        assert status == 201, (status, body)
        changed = {**historical, "inserts": {"doc": {"count": 99}}}
        status, body = json_request(
            apis[TARGET[1]] + batch_path, "POST", changed, headers=historical_headers
        )
        assert status == 409, (status, body)
        await_count(TARGET[0], 2)

        increment = {
            "transforms": [
                {
                    "key": "doc",
                    "operations": [{"op": "$inc", "path": "count", "value": 1}],
                }
            ],
            "sync_level": "write",
        }
        headers = {
            "Content-Type": "application/json",
            "Idempotency-Key": f"{shard}:after-return",
        }
        for node in (TARGET[0], TARGET[1]):
            status, body = json_request(
                apis[node] + batch_path, "POST", increment, headers=headers
            )
            assert status == 201, (status, body)
        await_count(TARGET[2], 3)

        for node in (1, 2, 3):
            cluster.stop(node)
        for node in (2, 3):
            cluster.start(
                node,
                "recover",
                catalog=True,
                initial_placement=True,
                placement_backend="quepaxa",
            )
        await_ready(cluster, (2, 3))
        assert placement(cluster, 2, TARGET, "native_raft_return")
        assert cutover(cluster, 3, command)
        for node in TARGET:
            stop_data(node)
        for node in TARGET[1:]:
            start_data(node)
        for node in TARGET[1:]:
            await_count(node, 3)
        status, body = json_request(
            apis[TARGET[2]] + batch_path, "POST", increment, headers=headers
        )
        assert status == 201, (status, body)
        await_count(TARGET[1], 3)
        fresh_headers = {**headers, "Idempotency-Key": f"{shard}:after-restart"}
        status, body = json_request(
            apis[TARGET[2]] + batch_path, "POST", increment, headers=fresh_headers
        )
        assert status == 201, (status, body)
        await_count(TARGET[1], 4)
        print(
            "Production Raft processes recovered rows and replay receipts and committed a fresh write after cold majority restarts.",
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("metadata", type=Path)
    parser.add_argument("data", type=Path)
    parser.add_argument("fixture", type=Path)
    args = parser.parse_args()
    temp = Path(".zig-cache/tmp").resolve()
    temp.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix="native-return-live-", dir=temp
    ) as directory:
        root = Path(directory)
        try:
            return_test(
                args.metadata.resolve(),
                args.data.resolve(),
                args.fixture.resolve(),
                root,
            )
        except Exception:
            for log in sorted((*root.glob("*/process.log"), *root.glob("data-*.log"))):
                print(
                    f"{log.relative_to(root)}\n{log.read_text(errors='replace')[-4000:]}",
                    file=sys.stderr,
                )
            raise
