# SPDX-License-Identifier: Apache-2.0
"""Drive the installed data executable from a signed linked-test export."""

import argparse
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import sys
import threading


class MetadataFixture(ThreadingHTTPServer):
    """Serve the fixed catalog cut used by the native return fixture."""

    def __init__(self, snapshot):
        super().__init__(("127.0.0.1", 0), SnapshotHandler)
        self.snapshot = snapshot
        self.strong_reads = 0


class SnapshotHandler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_GET(self):
        if self.path != "/metadata/v1/head":
            self.send_error(404)
            return
        status = self.server.snapshot["status"]
        body = json.dumps(
            {
                field: status[field]
                for field in (
                    "metadata_group_id",
                    "metadata_incarnation",
                    "metadata_epoch",
                )
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/internal/v1/catalog/publication-check":
            snapshot = self.server.snapshot
            status = snapshot["status"]
            unchanged = (
                request["metadata_group_id"] == status["metadata_group_id"]
                and request["metadata_incarnation"] == status["metadata_incarnation"]
                and request["range"] in snapshot["ranges"]
                and any(
                    table["table_id"] == request["table_id"]
                    and table["name"] == request["table_name"]
                    and table["schema_json"] == request["schema_json"]
                    and table["indexes_json"] == request["indexes_json"]
                    for table in snapshot["tables"]
                )
            )
            self.send_response(204 if unchanged else 409)
            self.end_headers()
            return
        if self.path != "/internal/v1/snapshots/read":
            self.send_error(404)
            return
        if request.get("release"):
            self.send_response(204)
            self.end_headers()
            return
        if request.get("offset", 0) != 0:
            self.send_error(400)
            return
        if request.get("linearizable"):
            self.server.strong_reads += 1
        body = json.dumps(self.server.snapshot, separators=(",", ":")).encode()
        assert len(body) <= 512 * 1024
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Antfly-Snapshot-Token", "1")
        self.send_header("X-Antfly-Snapshot-Bytes", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def stage(binary, root, key, phase):
    bundle = root / "return-cli"
    catalog_name = (
        "source-catalog.json" if phase in ("stage", "stale") else "catalog.json"
    )
    snapshot = json.loads((bundle / catalog_name).read_text())
    approved = bundle / "approved.json"
    plan = json.loads(approved.read_text())[0]["plan"]
    voters = plan["target_voters"]
    env = {
        **os.environ,
        "ANTFLY_QUEPAXA_PEER_KEY": key,
        "ANTFLY_INTERNAL_SERVICE_SECRET": "offline-return-fixture-service-key",
        "ANTFLY_INTERNAL_SERVICE_ISSUER": "offline-return-fixture",
    }
    with MetadataFixture(snapshot) as metadata:
        thread = threading.Thread(target=metadata.serve_forever, daemon=True)
        thread.start()
        try:

            def run(node, expected_error=None):
                replica = root / f"returned-{node}"
                result = subprocess.run(
                    [
                        str(binary),
                        "--stage-raft-return",
                        str(bundle),
                        "--raft-return-authorizations",
                        str(approved),
                        "--metadata-api",
                        f"http://127.0.0.1:{metadata.server_port}",
                        "--node-id",
                        str(node),
                        "--store-id",
                        str(node + 100),
                        "--data-dir",
                        str(bundle / f"data-{node}"),
                        "--replica-root-dir",
                        str(replica),
                        "--replica-catalog-path",
                        str(replica / "catalog"),
                        "--auth",
                        "false",
                    ],
                    env=env,
                    text=True,
                    capture_output=True,
                    timeout=45,
                    check=False,
                )
                output = result.stdout + result.stderr
                assert "data api listening" not in output, output
                if expected_error:
                    assert result.returncode != 0 and expected_error in output, output
                    assert not result.stdout, output
                    return None
                else:
                    assert result.returncode == 0, f"{phase} node {node}: {output}"
                    assert (
                        f"native Raft return ready for group {plan['target_group']} on node {node}"
                        in output
                    ), output
                    if phase == "stage":
                        return json.loads(result.stdout)
                    assert not result.stdout, output
                    return None

            if phase == "stale":
                run(voters[0], "ConflictingReturnReadiness")
                print(
                    "Advanced Raft history refused a new readiness receipt.",
                    file=sys.stderr,
                )
                return
            if phase == "stage":
                metadata.snapshot = {**snapshot, "placement_intents": []}
                run(voters[0], "WrongReplicaPlacement")
                metadata.snapshot = {
                    **snapshot,
                    "placement_intents": snapshot["placement_intents"][1:],
                }
                run(voters[0], "WrongReplicaPlacement")
                first_store = snapshot["stores"][0]
                metadata.snapshot = {
                    **snapshot,
                    "stores": [
                        {
                            **first_store,
                            "replica_root_incarnation": first_store[
                                "replica_root_incarnation"
                            ]
                            ^ 1,
                        },
                        *snapshot["stores"][1:],
                    ],
                }
                run(voters[0], "WrongReplicaRoot")
                rejected = root / f"returned-{voters[0]}"
                assert not list(rejected.rglob("quepaxa-replica.lock"))
                metadata.snapshot = snapshot
            if phase == "locked":
                catalog = root / f"returned-{voters[0]}" / "catalog"
                before = catalog.read_bytes()
                run(voters[0], "LsmRootWriterAlreadyOpen")
                assert catalog.read_bytes() == before
                print("Offline staging refused a live replica owner.", file=sys.stderr)
                return
            readiness = []
            for voter in voters:
                catalog = root / f"returned-{voter}" / "catalog"
                before = catalog.read_bytes() if phase == "resume" else None
                receipt = run(voter)
                if before is not None:
                    assert catalog.read_bytes() == before
                if phase == "stage":
                    assert not catalog.exists()
                    assert receipt == run(voter), (
                        "retry changed the signed readiness receipt"
                    )
                    readiness.append(receipt)
            if phase == "stage":
                (bundle / "readiness.json").write_text(json.dumps(readiness))
            assert metadata.strong_reads >= len(voters), metadata.strong_reads
            print(
                f"Offline native return {phase} verified on nodes {voters}.",
                file=sys.stderr,
            )
        finally:
            metadata.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data_binary", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("verification_key")
    parser.add_argument("phase", choices=("stage", "locked", "resume", "stale"))
    args = parser.parse_args()
    stage(
        args.data_binary.resolve(),
        args.root.resolve(),
        args.verification_key,
        args.phase,
    )


if __name__ == "__main__":
    main()
