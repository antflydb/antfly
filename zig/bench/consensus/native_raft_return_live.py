# SPDX-License-Identifier: Apache-2.0
"""Qualify a native QuePaxa return using only prebuilt local processes.

From zig/, run python3 bench/consensus/native_raft_return_live.py
zig-out/bin/antfly zig-out/bin/antfly <quepaxa-mounted-table> [--protected [--replace-source]].
The first process hosts metadata and the second hosts data.
The protected profile uses disposable local keyrings, never a hosted KMS.
"""

import argparse
import base64
import contextlib
import hashlib
import json
import os
import re
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
from pathlib import Path
from urllib.parse import quote

from hosted_agent_recovery import MetadataCluster, server_command
from native_raft_return_bundle import verify_bundle_inventory
from hosted_catalog_recovery import (
    Shard,
    await_ready,
    data_directories,
    enroll_store_roots,
    json_request,
    request,
    require_encrypted_contents,
    service_token,
    setting_grant,
    verify_directories,
)
from recovery.key_dependency import MAX_NATIVE_RETURN_RECEIPTS
from recovery.replica_directories import (
    Directory,
    group_projection,
    root_directories,
    table_directories,
)


SOURCE = (11, 12, 13)
TARGET = (14, 15, 16)
ADMIN = "/internal/v1/catalog/linearizable-snapshot"
TEST = "QuePaxa shard work transfers between voters"


def private_ring(root, name):
    path = root / f"{name}.json"
    with open(
        path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)
    ) as stream:
        json.dump(
            {"active": name, "keys": [{"id": name, "key": secrets.token_hex(32)}]},
            stream,
        )
    return path


class ProtectedReturn:
    """Exercise independent local authorities and one portable transfer scope."""

    def __init__(self, root, cli, roots, *, source_nodes=SOURCE):
        self.root = root
        self.cli = cli
        self.identities = {row["node"]: row["incarnation"] for row in roots}
        self.source_nodes = source_nodes
        assert set(self.identities) == set(source_nodes + TARGET)
        assert len(set(self.identities.values())) == len(self.identities)
        self.rings = {
            node: {
                role: private_ring(root, f"voter-{node}-{role.lower()}")
                for role in ("PRIMARY", "DATA", "WAL")
            }
            for node in source_nodes + TARGET
        }
        self.transfer = private_ring(root, "return-transfer")
        self.scope = secrets.token_hex(16)
        self.label = secrets.token_hex(28)
        self.stores = {}
        self.checkpoints = {}
        self.compacted = {}
        self.imported = None
        self.denials = {}

    def environment(self, env, node):
        backend = "QUEPAXA" if node in self.source_nodes else "RAFT"
        prefix = f"ANTFLY_{backend}_"
        local = {
            name: value
            for name, value in env.items()
            if not (
                name.startswith(("ANTFLY_RAFT_", "ANTFLY_QUEPAXA_"))
                and name.endswith(
                    ("_KEYRING", "_SNAPSHOT_SCOPE", "_CHECKPOINT_ENTRIES")
                )
            )
        }
        for role, path in self.rings[node].items():
            local[f"{prefix}{role}_KEYRING"] = str(path)
        local[prefix + "DATA_SNAPSHOT_KEYRING"] = str(self.transfer)
        local[prefix + "DATA_SNAPSHOT_SCOPE"] = self.scope
        if node in TARGET:
            local["ANTFLY_RAFT_CHECKPOINT_ENTRIES"] = "12"
        local["TMPDIR"] = str(self.root)
        return local

    def require_draft(self, image, roster=SOURCE):
        plan = image["plan"]
        assert plan["protected_native"] is True
        pin = plan["capture_pin"]
        assert isinstance(pin, list) and len(pin) == 32 and any(pin)
        assert all(type(value) is int and 0 <= value <= 255 for value in pin)
        assert tuple(plan["source_voters"]) == roster
        assert tuple(plan["target_voters"]) == TARGET
        assert plan["image_source"] == SOURCE[0] and plan["identified_rows"] is True
        payload = base64.b64decode(image["snapshot_base64"], validate=True)
        witness = base64.b64decode(image["manifest_base64"], validate=True)
        assert payload.startswith(b"ANTFLYE\n\x02\x00")
        assert witness.startswith(b"AFSE\x02\x00\x02\x00")
        assert self.label.encode() not in payload and self.label.encode() not in witness

    def require_denial(self, result, case, expected):
        """A crash, outage, timeout or unsupported flag is not a key denial."""
        assert result.returncode == 1 and not result.stdout
        # runtime_process emits the terminal reason after any diagnostic trace.
        failure = re.search(rb"\berror(?:\.|: )([A-Za-z]+)\)?$", result.stderr.rstrip())
        assert failure and failure[1].decode() in expected
        self.denials[case] = failure[1].decode()

    def root_id(self, node):
        identity = (
            self.root / f"voter-{node}" / "root_identity.checkpoint"
        ).read_bytes()
        assert len(identity) == 32 and identity.startswith(b"AFROOTI1")
        assert int.from_bytes(identity[12:28], "little") == self.identities[node]
        return identity[12:28].hex()

    def raft_wal(self, node, group):
        return Directory(
            "wal",
            f"group-{group}/node-{node}/raft-log/state-wal",
            f"antfly/data-raft/wal/v1/{self.root_id(node)}/{group}/{node}",
        )

    def target_directories(self, node, group):
        root = self.root_id(node)
        return [
            *root_directories(root),
            group_projection(root, group),
            self.raft_wal(node, group),
            *table_directories("raft", root, group),
        ]

    def verify_stopped(
        self, nodes, plan, incarnation, *, ledger=None, predecessor_cut=None
    ):
        """Verify mounted owners and exclude another voter's keys on every role."""
        group = plan["source_group"]
        assert group == plan["target_group"]
        identities = self.stores if ledger is None else ledger
        reopened = {}
        for node in nodes:
            replica = self.root / f"voter-{node}"
            root = self.root_id(node)
            assert (replica / f"group-{group}/table-directory-key.enrolled").is_file()
            if node in plan["source_voters"]:
                shard = Shard(group, plan["source_application"], plan["source_epoch"])
                targets = data_directories(
                    node, incarnation.encode().hex(), root, [shard]
                )
                if predecessor_cut is not None:
                    from native_raft_return_repair import predecessor_directories

                    targets = predecessor_directories(
                        replica,
                        node,
                        shard,
                        incarnation.encode().hex(),
                        targets,
                        predecessor_cut,
                    )
                peers = tuple(plan["source_voters"])
            else:
                targets = self.target_directories(node, group)
                peers = TARGET
            stores = [(replica / t.path, t.owner, t.role.upper()) for t in targets]
            other = peers[(peers.index(node) + 1) % len(peers)]
            reports = verify_directories(
                self.cli, stores, self.rings[node], self.rings[other]
            )
            assert len(reports) == len(targets)
            assert len(reports) == 6 or (
                predecessor_cut is not None and len(reports) == 7
            )
            reopened.update(reports)
            for path, report in reports.items():
                current = (report["store_id"], report["sha256"])
                assert identities.setdefault(path, current) == current
            require_encrypted_contents(
                [replica, self.root / f"data-{node}"], self.label
            )
        assert len({s[0] for s in identities.values()}) == len(identities)
        return reopened

    def verify_bundle(self, directory, approved):
        """The retained source transfer and the staged Raft copy use distinct owners."""
        plan = approved["plan"]
        group, index = plan["source_group"], plan["cut"] - 1
        image = bytes(plan["snapshot_sha256"]).hex()

        def verify(ring, digest):
            return subprocess.run(
                [
                    self.cli,
                    "storage",
                    "verify-native-return-bundle",
                    directory,
                    ring,
                    str(group),
                    str(index),
                    str(plan["source_epoch"]),
                    self.scope,
                    digest,
                ],
                capture_output=True,
                timeout=60,
                check=False,
            )

        report, self.retained_bundle = verify_bundle_inventory(
            self, directory, approved
        )
        assert report["format"] == "native_return_bundle"
        assert report["group"] == group and report["index"] == index
        assert report["source_epoch"] == plan["source_epoch"]
        if plan["source_epoch"] == 2:
            self.retained_bundle["source_seals_sha256"] = report["source_seals_sha256"]
        assert report["plan_sha256"] == approved["authorized"]
        assert report["image_sha256"] == image
        assert report["receipts_sha256"] == bytes(plan["receipts_sha256"]).hex()
        assert report["transfer_scope"] == self.scope
        transfer = report["transfer"]
        assert transfer["index"] == index and transfer["transfer_scope"] == self.scope
        for role in ("payload", "primary", "witness"):
            assert transfer[f"{role}_key_id"] == "return-transfer"
            dep = transfer["transfer_dependencies"][role]
            assert dep["key_reference"] == "return-transfer"
            assert dep["role"] == f"raft_transfer_{role}"
        assert transfer["transfer_dependencies"]["primary"]["member"] == (
            f"quepaxa/native/{self.scope}/group-{group}/index-{index}/primary"
        )
        assert transfer["transfer_ciphers"]["payload"]["cipher"] == "aes256-gcm"
        wrong_image = ("f" if image[0] != "f" else "e") + image[1:]
        for rejected in (
            verify(self.transfer, wrong_image),
            verify(self.rings[SOURCE[0]]["PRIMARY"], image),
        ):
            assert rejected.returncode == 1 and not rejected.stdout
        require_encrypted_contents([directory], self.label)

    def active_snapshot(self, node, group):
        directory = self.root / f"voter-{node}/group-{group}/node-{node}/snapshots"
        active = []
        for path in directory.glob("state-*.snap"):
            match = re.fullmatch(r"state-([1-9][0-9]*)-([1-9][0-9]*)\.snap", path.name)
            assert match and not path.is_symlink(), path.name
            active.append((int(match[1]), int(match[2]), path))
        return max(active) if active else None

    def verify_snapshot(self, node, approved, count, *, after_compaction=False):
        """Authenticate the WAL envelope and the nested Raft transfer, including runs."""
        plan = approved["plan"]
        group, cut = plan["target_group"], plan["cut"]
        wal = self.raft_wal(node, group)
        index, _, snapshot = self.active_snapshot(node, group)
        if after_compaction:
            assert index > cut
        else:
            assert index == cut
        with snapshot.open("rb") as stream:
            header = stream.read(48)
        assert header[:12] == b"AFRSPAY\0\x03\x00\x00\x00"
        term = int.from_bytes(header[24:32], "little")
        assert term > 0 and snapshot.name == f"state-{index}-{term}.snap"
        result = subprocess.run(
            [
                self.cli,
                "storage",
                "verify-raft-snapshot",
                snapshot,
                wal.owner,
                self.rings[node]["WAL"],
                str(index),
                str(term),
                "--transfer-keyring",
                self.transfer,
                "--transfer-scope",
                self.scope,
            ],
            check=True,
            capture_output=True,
            timeout=30,
        )
        report = json.loads(result.stdout)
        assert report["owner"] == wal.owner and report["index"] == index
        assert report["term"] == term and report["transfer_scope"] == self.scope
        assert report["size_bytes"] == snapshot.stat().st_size
        origin = report["native_return"]
        assert origin["plan_sha256"] == approved["authorized"]
        assert origin["cut"] == cut
        assert type(origin["receipt_count"]) is int and origin["receipt_count"] == count
        assert 0 <= count < cut and count <= MAX_NATIVE_RETURN_RECEIPTS
        receipt_set = origin["receipt_set_sha256"]
        assert re.fullmatch("[0-9a-f]{64}", receipt_set) and int(receipt_set, 16)
        assert receipt_set == bytes(plan["receipts_sha256"]).hex()
        if self.imported is not None:
            assert self.imported == origin
        with snapshot.open("rb") as stream:
            assert report["sha256"] == hashlib.file_digest(stream, "sha256").hexdigest()
        for role in ("payload", "witness", "primary"):
            assert report[f"{role}_key_id"] == "return-transfer"
            dep = report["transfer_dependencies"][role]
            assert dep["role"] == f"raft_transfer_{role}"
            assert dep["key_reference"] == "return-transfer"
        assert report["transfer_dependencies"]["primary"]["member"] == (
            f"raft/native/{self.scope}/group-{group}/index-{index}/primary"
        )
        suites = report["transfer_ciphers"]
        assert suites["payload"]["cipher"] == "aes256-gcm"
        assert suites["primary"]["runs"] == suites["primary"]["aes256_gcm_runs"] > 0
        if after_compaction:
            assert self.imported is not None
            assert report["sha256"] not in self.checkpoints.values()
            assert self.compacted.setdefault(node, (index, report["sha256"])) == (
                index,
                report["sha256"],
            )
            assert len(set(self.compacted.values())) == len(self.compacted)
        else:
            assert (
                self.checkpoints.setdefault(node, report["sha256"]) == report["sha256"]
            )
            assert len(set(self.checkpoints.values())) == len(self.checkpoints)
        self.imported = origin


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


def checkpoint_write(url, headers, batch):
    """A lost acknowledgement must replay exactly the same operation."""
    assert headers["Idempotency-Key"]
    retries = 0

    def commit():
        nonlocal retries
        status, _ = json_request(url, "POST", batch, headers=headers)
        if status in (503, 504):
            retries += 1
            return None
        if status != 201:
            raise AssertionError(status)
        return retries

    return await_value(commit, "checkpoint write")


def installed_checkpoint(port):
    # Only the local owner increments this counter, after both the
    # projection and primary have published. Routed reads can run earlier.
    status, body = json_request(f"http://127.0.0.1:{port}/metrics", "GET")
    if status == 503:
        return None
    assert status == 200
    (value,) = [
        line.split()[1]
        for line in body.splitlines()
        if line.startswith(b"antfly_raft_directory_checkpoint_installs_total ")
    ]
    return int(value) or None


def snapshot(cluster, node):
    status, body = request(cluster, node, "POST", ADMIN, {})
    if status == 503:
        return None
    assert status == 200, (status, body)
    return json.loads(body)


def source_roster(view, voters):
    """The catalog assigns replica IDs in placement order, independent of node ID."""
    intents = view["placement_intents"]
    assert len(intents) == len(voters) and voters
    roster = tuple(intents[0]["peer_node_ids"])
    assert len(roster) == len(voters) and set(roster) == set(voters)
    assert {intent["record"]["local_node_id"] for intent in intents} == set(voters)
    for intent in intents:
        assert tuple(intent["peer_node_ids"]) == roster
        record = intent["record"]
        assert roster.index(record["local_node_id"]) + 1 == record["replica_id"]
    return roster


def matches_placement(view, voters, mode):
    records = [row["record"] for row in view["placement_intents"]]
    return (
        len(records) == len(voters)
        and {row["local_node_id"] for row in records} == set(voters)
        and all(row["bootstrap_mode"] == mode for row in records)
    )


def placement(cluster, node, voters, mode):
    view = snapshot(cluster, node)
    return view if view and matches_placement(view, voters, mode) else None


def await_published(cluster, node, previous):
    # A quorum has acknowledged publication. The observer can still be at
    # the previous cut. It must see either complete roster on every read.
    def observed():
        view = snapshot(cluster, node)
        if view is None or matches_placement(view, previous, "quepaxa_genesis"):
            return None
        assert matches_placement(view, TARGET, "native_raft_return")
        return view

    return await_value(observed, "observer applied the complete returned roster")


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


def return_test(
    metadata,
    data,
    fixture,
    root,
    *,
    protected=False,
    replace_source=False,
    evidence_dir=None,
):
    if replace_source and (not protected or evidence_dir is None):
        raise ValueError(
            "source replacement requires a protected run and evidence directory"
        )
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
        subprocess.run(
            fixture_command, env=env, check=True, timeout=60, capture_output=protected
        )
        roots = json.loads((root / "roots.json").read_text())
        cli = metadata.with_name("antfly")
        extra = ()
        if replace_source:
            import native_raft_return_repair as repair

            roots.append(repair.extra_root(root, fixture_command, env))
            extra = (repair.REPLACEMENT,)
        source_nodes = SOURCE + extra
        protection = (
            ProtectedReturn(root, cli, roots, source_nodes=source_nodes)
            if protected
            else None
        )
        ports = {}
        for node in source_nodes + TARGET:
            sockets = [stack.enter_context(socket.socket()) for _ in range(3)]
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
        health_ports = {node: port(node, 2) for node in ports}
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
        register(TARGET + extra)
        source = await_value(
            lambda: placement(cluster, 1, SOURCE, "quepaxa_genesis"),
            "source and enrolled destinations",
        )
        assert {store["node_id"] for store in source["stores"]} == set(
            source_nodes + TARGET
        )
        roster = source_roster(source, SOURCE)
        incarnation = source["status"]["metadata_incarnation"]
        enrolled = enroll_store_roots(
            cluster,
            cli,
            incarnation,
            {
                node: root / f"voter-{node}"
                for node in (source_nodes + TARGET if replace_source else TARGET)
            },
            (1, 2, 3),
        )
        shard = source["ranges"][0]["group_id"]
        data_processes = {}

        def data_args(node, returned, authorization="approved.json"):
            args = [
                *server_command(str(data), "data"),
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
                "true" if protected and returned else "false",
                "--health-port",
                str(health_ports[node]),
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
                args.extend(("--raft-return-authorizations", str(root / authorization)))
            return args

        def data_env(node):
            return protection.environment(env, node) if protection else env

        def stop_data(node):
            process = data_processes.pop(node, None)
            if process is not None:
                process.kill()
                process.wait(timeout=20)

        def start_data(node, returned=True):
            for sock in ports[node]:
                sock.close()
            with (root / f"data-{node}.log").open("ab") as log:
                args = data_args(node, returned)
                if not protected or node in source_nodes:
                    args.append("--quepaxa-data")
                data_processes[node] = subprocess.Popen(
                    args,
                    env=data_env(node),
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
                if status != 200:
                    return None
                value = json.loads(body)
                if value["count"] != count:
                    return None
                if protection and path == doc_path:
                    assert value["label"] == protection.label
                return value["count"]

            return await_value(read, f"count {count} on data node {node}")

        for node in source_nodes:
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
        if protection:
            historical["inserts"]["doc"]["label"] = protection.label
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
            image = json.loads(body)
            assert tuple(image["plan"]["source_voters"]) == roster
            if protection:
                protection.require_draft(image, roster)
            return image

        status, body = control(SOURCE[0], draft_request, grant=False)
        assert status == 403, (status, body)
        prepare = {
            "prepare_protected_compaction": {
                "group": shard,
                "table": "docs",
                "incarnation": incarnation,
                "epoch": 1,
                "voters": roster,
            }
        }
        status, body = control(SOURCE[0], prepare, grant=False)
        assert status == 403
        if protection:
            # A draft cannot activate a new protocol as a side effect. Prove
            # that every source voter must support the checkpoint decoder.
            status, body = control(SOURCE[0], draft_request)
            assert (status, body) == (503, b"HandoffSnapshotUnavailable")
            wrong = {**prepare["prepare_protected_compaction"], "epoch": 2}
            status, body = control(SOURCE[0], {"prepare_protected_compaction": wrong})
            assert (status, body) == (409, b"WrongReplicaPlacement")
            isolated = data_processes[SOURCE[-1]]
            isolated.send_signal(signal.SIGSTOP)
            try:
                status, body = control(SOURCE[0], prepare)
                assert (status, body) == (426, b"ApplicationDecoderUnavailable")
            finally:
                isolated.send_signal(signal.SIGCONT)

            def activate():
                status, body = control(SOURCE[0], prepare)
                if status in (503, 504) or (status, body) == (
                    426,
                    b"ApplicationDecoderUnavailable",
                ):
                    return None
                assert status == 200, (status, body)
                activated = json.loads(body)
                assert activated["applied_index"] > 1
                return activated

            activation = await_value(
                activate, "all source voters activated the protected decoder"
            )
            assert await_value(activate, "idempotent source activation") == activation
        else:
            status, body = control(SOURCE[0], prepare)
            assert (status, body) == (409, b"WrongHandoffApplication")
        first = draft()
        evidence = {}
        if replace_source:
            predecessor = first
            roster, parent_cut, activation_pin = repair.activate_repair(
                cluster,
                predecessor,
                enrolled,
                view=lambda voters: placement(cluster, 1, voters, "quepaxa_genesis"),
                control=control,
                draft_request=draft_request,
                wait=await_value,
                evidence_dir=evidence_dir,
            )
            evidence["activation_sha256"] = activation_pin
            assert (
                source_roster(placement(cluster, 1, roster, "quepaxa_genesis"), roster)
                == roster
            )
            assert control(repair.RETIRED, draft_request) == (
                409,
                b"WrongReplicaPlacement",
            )
            for node in roster:
                await_count(node, 2)
            prepare["prepare_protected_compaction"].update(epoch=2, voters=roster)
            activated = await_value(activate, "successor checkpoint decoder")
            assert activated["applied_index"] >= parent_cut["index"]
            assert await_value(activate, "idempotent successor activation") == activated
            first = draft()
            repair.require_history(predecessor, first, parent_cut)

        def authorize(capture):
            return {
                "plan": capture["plan"],
                "approved": list(bytes.fromhex(capture["plan_digest"])),
            }

        def reservation(capture):
            return {
                "action": "reserve",
                "plan": capture["plan"],
                "scope": {
                    "metadata_group": source["status"]["metadata_group_id"],
                    "metadata_incarnation": incarnation,
                    "table_id": source["ranges"][0]["table_id"],
                    "target_group": shard,
                    "plan_digest": list(bytes.fromhex(capture["plan_digest"])),
                },
                "ready": [],
            }

        if protection:
            # No read or draft should prevent repairing a still-live group.
            # Only this explicit catalog write selects return over repair.
            assert control(SOURCE[0], {"seal": authorize(first)}) == (
                409,
                b"SuccessorPlanNotApplied",
            )
            intent = reservation(first)
            assert cutover(cluster, 1, intent)
            assert cutover(cluster, 2, intent)
            competing = json.loads(json.dumps(draft_request))
            competing["draft"]["destination"]["migration"] += 1
            status, body = control(SOURCE[0], competing)
            assert status == 200, (status, body)
            other = json.loads(body)
            assert not cutover(cluster, 1, reservation(other))
            assert control(SOURCE[0], {"seal": authorize(other)}) == (
                409,
                b"ConflictingSuccessorPlan",
            )
            assert placement(cluster, 1, roster, "quepaxa_genesis")
        write_source(
            {"inserts": {"advanced-cut": {"count": 1}}, "sync_level": "write"},
            {**historical_headers, "Idempotency-Key": f"{shard}:advanced-cut"},
        )
        await_count(SOURCE[0], 1, advanced_path)
        obsolete = authorize(first)
        status, body = control(SOURCE[0], {"seal": obsolete})
        assert status == 409 and body == b"PrefixChanged", (status, body)
        image = draft()
        if replace_source:
            repair.require_history(predecessor, image, parent_cut)
        plan = image["plan"]
        approval = authorize(image)
        if protection:
            # Recover with a new approved capture at the new cut, without
            # releasing the catalog fence or changing the voter sets.
            assert plan["cut"] > first["plan"]["cut"]
            assert cutover(cluster, 3, reservation(image))
        approved = {"plan": plan, "authorized": image["plan_digest"]}
        (root / "approved.json").write_text(json.dumps([approved]))
        bundle_dir = root / "source-bundle"
        bundle_dir.mkdir(mode=0o700)
        (bundle_dir / "snapshot.bin").write_bytes(
            base64.b64decode(image["snapshot_base64"], validate=True)
        )
        if image["manifest_base64"]:
            (bundle_dir / "snapshot-manifest.bin").write_bytes(
                base64.b64decode(image["manifest_base64"], validate=True)
            )
        bundle = {"target_group": shard, "seals": [], "receipts": image["receipts"]}
        bundle_path = bundle_dir / "return.json"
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

        if replace_source:
            repair.restart_interrupted_reclamation(
                protection,
                predecessor["plan"],
                parent_cut,
                SOURCE[0],
                stop=stop_data,
                start=lambda node: start_data(node, returned=False),
                wait=await_value,
            )
        else:
            stop_data(SOURCE[0])
            start_data(SOURCE[0], returned=False)
        attesters = roster if replace_source else SOURCE[:2]
        bundle["seals"] = [attest(node) for node in attesters]
        assert tuple(row["node"] for row in bundle["seals"]) == attesters
        bundle_path.write_text(json.dumps(bundle))
        if replace_source:
            repair.wait_for_archives(protection, predecessor["plan"], await_value)
        for node in source_nodes:
            stop_data(node)
        if protection:
            from native_raft_return_donors import verify_donors

            def verify_repair_disks():
                protection.verify_stopped(
                    SOURCE, predecessor["plan"], incarnation, predecessor_cut=parent_cut
                )
                protection.verify_stopped(roster, plan, incarnation)

            audit_options = {}
            if replace_source:
                verify_repair_disks()
            else:
                protection.verify_stopped(SOURCE, plan, incarnation)
                retained_donors = verify_donors(protection, approved, incarnation)
            protection.verify_bundle(bundle_dir, approved)
        print(
            "Production QuePaxa sources exported and sealed an approved native image.",
            flush=True,
        )

        def stage(node, environment, authorization="approved.json"):
            return subprocess.run(
                data_args(node, True, authorization)
                + ["--stage-raft-return", str(bundle_dir)],
                env=environment,
                capture_output=True,
                timeout=60,
                check=False,
            )

        def ready_receipt(node):
            result = stage(node, data_env(node))
            assert result.returncode == 0, (node, result.stdout, result.stderr)
            receipt = json.loads(result.stdout)
            if protection:
                assert receipt["node_id"] == receipt["store_id"] == node
                assert receipt["root_incarnation"] == enrolled[node]["root_incarnation"]
                assert receipt["scope"]["target_group"] == shard
                assert receipt["scope"]["plan_digest"] == approval["approved"]
                protection.verify_snapshot(node, approved, len(image["receipts"]))
            return receipt

        def reject_before_staging(node):
            assert first["plan_digest"] != approved["authorized"]
            stale = {**approved, "authorized": first["plan_digest"]}
            (root / "stale.json").write_text(json.dumps([stale]))
            partial = data_env(node)
            del partial["ANTFLY_RAFT_WAL_KEYRING"]
            crossed = data_env(node)
            crossed["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"] = (
                "1" if protection.scope[0] != "1" else "2"
            ) + protection.scope[1:]
            for case, local, authorization, expected in (
                (
                    "authorization",
                    data_env(node),
                    "stale.json",
                    {"ConflictingHandoff", "InvalidHandoff", "InvalidHandoffPlan"},
                ),
                (
                    "missing-wal",
                    partial,
                    "approved.json",
                    {
                        "InvalidConfiguration",
                        "UnsupportedRaftReturnHost",
                        "LsmDirectoryKeyRequired",
                    },
                ),
                (
                    "transfer-scope",
                    crossed,
                    "approved.json",
                    {
                        "IncompleteHandoff",
                        "InvalidHandoff",
                        "InvalidManifest",
                        "InvalidSnapshot",
                        "AuthenticationFailed",
                        "CorruptInput",
                        "InvalidManagedApplyIdentity",
                        "SnapshotPayloadIdentityMismatch",
                    },
                ),
            ):
                protection.require_denial(
                    stage(node, local, authorization), case, expected
                )
                group = root / f"voter-{node}/group-{shard}"
                assert not (group / "table-db").exists()
                assert not (group / "table-directory-key.enrolled").exists()
                assert not (
                    group / f"node-{node}/raft-log/state-wal/directory.key"
                ).exists()
                assert not any(group.rglob("state-*.snap"))
                assert placement(cluster, 1, roster, "quepaxa_genesis")

        ready = []
        for node in TARGET:
            for sock in ports[node]:
                sock.close()
            if protection and node == TARGET[0]:
                reject_before_staging(node)
            receipt = ready_receipt(node)
            if protection and node == TARGET[0]:
                # Simulate a lost receipt. A foreign voter cannot claim this
                # local journal. Retrying with the original keys must reopen
                # the same staged ciphertext and issue valid readiness.
                wrong = data_env(node)
                wrong["ANTFLY_RAFT_WAL_KEYRING"] = str(
                    protection.rings[TARGET[1]]["WAL"]
                )
                protection.require_denial(
                    stage(node, wrong),
                    "local-wal",
                    {
                        "Unavailable",
                        "AuthenticationFailed",
                        "CorruptInput",
                        "LsmDirectoryKeyUnavailable",
                    },
                )
                retried = ready_receipt(node)
                assert retried["scope"] == receipt["scope"]
                receipt = retried
            ready.append(receipt)
        assert placement(cluster, 1, roster, "quepaxa_genesis")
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
            assert placement(cluster, 1, roster, "quepaxa_genesis")
        assert cutover(cluster, 1, command)
        assert cutover(cluster, 2, command)
        if protection:
            assert not cutover(cluster, 1, reservation(image))
        await_published(cluster, 3, approved["plan"]["source_voters"])
        if replace_source:
            evidence["cutover_sha256"] = repair.persist(
                evidence_dir,
                "cutover",
                activation_sha256=activation_pin,
                approved_digest=approved["authorized"],
                command=command,
                source_seals=bundle["seals"],
            )
            audit_options = {
                "ceremony": repair.RepairEvidence(evidence_dir.resolve(), **evidence),
                "peer_key": cluster.credentials["ANTFLY_QUEPAXA_PEER_KEY"],
            }
            retained_donors = verify_donors(
                protection, approved, incarnation, **audit_options
            )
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
        if protection:
            protection.verify_stopped(TARGET, plan, incarnation)
            # A cold service boot must use this replica's primary ring too.
            # The other voter has valid credentials, but for different data.
            wrong = data_env(TARGET[1])
            wrong["ANTFLY_RAFT_PRIMARY_KEYRING"] = str(
                protection.rings[TARGET[0]]["PRIMARY"]
            )
            denied = subprocess.run(
                data_args(TARGET[1], True),
                env=wrong,
                timeout=30,
                check=False,
                capture_output=True,
            )
            assert b"data api listening" not in denied.stderr
            protection.require_denial(
                denied,
                "cold-primary",
                {
                    "Unavailable",
                    "AuthenticationFailed",
                    "CorruptInput",
                    "LsmDirectoryKeyUnavailable",
                },
            )
        for node in TARGET[1:]:
            start_data(node)
        recovered = {}
        for node in TARGET[1:]:
            recovered[node] = await_count(node, 3)
            if protection:
                await_count(node, 1, advanced_path)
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
        if protection:
            fresh = {node: await_count(node, 4) for node in TARGET[1:]}
            # A directory grant belongs to this leader, term and exact roster.
            # Bring the third voter back for the decoder and enrollment probes.
            start_data(TARGET[0])
            await_count(TARGET[0], 4)

            retries = 0

            def fill_checkpoint(prefix, count, writer):
                nonlocal retries
                for i in range(count):
                    extra = {
                        "inserts": {f"{prefix}-{i}": {"count": i + 1}},
                        "sync_level": "write",
                    }
                    retries += checkpoint_write(
                        apis[writer] + batch_path,
                        {**headers, "Idempotency-Key": f"{shard}:{prefix}-{i}"},
                        extra,
                    )

            def published(node, floor):
                current = protection.active_snapshot(node, shard)
                return current[0] if current and current[0] > floor else None

            def publishing():
                for node in TARGET[1:]:
                    index = published(node, plan["cut"])
                    if index:
                        return node, index
                return None

            fill_checkpoint("admission", 22, TARGET[2])
            leader, floor = await_value(publishing, "admitted leader compaction")
            (follower,) = set(TARGET[1:]) - {leader}
            # A follower must install the leader's checkpoint after falling
            # behind the retained log. Followers cannot compact by themselves.
            stop_data(follower)
            fill_checkpoint("first-install", 32, leader)
            floor = await_value(
                lambda: published(leader, floor), "first lagged checkpoint"
            )
            start_data(follower)
            await_value(
                lambda: published(follower, plan["cut"]),
                "first checkpoint installation",
            )
            await_value(
                lambda: installed_checkpoint(health_ports[follower]),
                "first checkpoint applied by the local owner",
            )
            await_count(follower, 32, doc_path.replace("/doc?", "/first-install-31?"))
            stop_data(TARGET[0])
            fill_checkpoint("compaction", 32, leader)
            await_value(lambda: published(leader, floor), "second lagged checkpoint")
            tail_path = doc_path.replace("/doc?", "/compaction-31?")
            for node in TARGET[1:]:
                await_count(node, 32, tail_path)
            for node in TARGET[1:]:
                stop_data(node)
            for node in TARGET[1:]:
                protection.verify_snapshot(
                    node, approved, len(image["receipts"]), after_compaction=True
                )
            from native_raft_return_fleet import installed_generation

            protection.stores, first_install = installed_generation(
                protection, plan, follower
            )
            assert first_install["replaced_stores"] == 3
            wrong = data_env(TARGET[1])
            wrong["ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING"] = str(
                protection.rings[TARGET[1]]["WAL"]
            )
            denied = subprocess.run(
                data_args(TARGET[1], True),
                env=wrong,
                timeout=30,
                check=False,
                capture_output=True,
            )
            assert b"data api listening" not in denied.stderr
            protection.require_denial(
                denied,
                "compacted-transfer",
                {
                    "Unavailable",
                    "AuthenticationFailed",
                    "InvalidSnapshot",
                    "CorruptInput",
                    "LsmDirectoryKeyUnavailable",
                    "UnknownKey",
                },
            )
            for node in TARGET[1:]:
                start_data(node)
            for node in TARGET[1:]:
                await_count(node, 32, tail_path)
                await_count(node, 4)
                await_count(node, 1, advanced_path)
            # Both the QuePaxa receipt and the first post-cut operation must
            # remain idempotent across the rewrite and the new cold majority.
            for request_body, request_headers in (
                (historical, historical_headers),
                (increment, headers),
            ):
                status, body = json_request(
                    apis[TARGET[1]] + batch_path,
                    "POST",
                    request_body,
                    headers=request_headers,
                )
                assert status == 201, (status, body)
            for node in TARGET[1:]:
                await_count(node, 4)
            for node in TARGET[1:]:
                stop_data(node)
            protection.verify_stopped(TARGET[1:], plan, incarnation)
            # Reconcile the original retained cut after the interrupted
            # transfer and cold majority restart. This cannot clear retirement.
            from native_raft_return_fleet import qualify_all_targets

            if replace_source:
                verify_repair_disks()
            donor_report = root / "retained-donors.audit.json"
            donor_evidence = verify_donors(
                protection,
                approved,
                incarnation,
                previous=retained_donors,
                blocked_report=donor_report,
                **audit_options,
            )
            (physical,) = [
                quote(row["name"], safe="")
                for row in source["tables"]
                if row["table_id"] == source["ranges"][0]["table_id"]
            ]

            def stop_serving(node):
                assert data_processes[node].poll() is None
                stop_data(node)

            fleet = qualify_all_targets(
                protection,
                approved,
                donor_evidence,
                donor_report,
                start=start_data,
                stop=stop_serving,
                read_index=lambda node: await_count(node, 4),
                local=lambda node, key: json_request(
                    apis[node]
                    + f"/internal/v1/groups/{shard}/tables/{physical}/documents/{key}"
                    + "?read_consistency=stale",
                    "GET",
                    headers={
                        "X-Antfly-Trusted-Principal": service_token(cluster.credentials)
                    },
                ),
                placement=lambda: placement(cluster, 2, TARGET, "native_raft_return"),
                wait=await_value,
                sender=leader,
                installed=lambda node: installed_checkpoint(health_ports[node]),
            )
            assert fleet["generations"]["replaced_stores"] == 3
            print(
                json.dumps(
                    {
                        "profile": (
                            "protected-repaired-native-raft-return-v1"
                            if replace_source
                            else "protected-native-raft-return-v1"
                        ),
                        **evidence,
                        "plan_digest": approved["authorized"],
                        "cut": plan["cut"],
                        "verified_directory_count": len(protection.stores),
                        "retained_donors": retained_donors,
                        "donors_rechecked_after_restart": True,
                        "all_target_recovery": fleet,
                        "retained_bundle": protection.retained_bundle,
                        "verified_snapshot_sha256": protection.checkpoints,
                        "post_cut_checkpoints": protection.compacted,
                        "first_install": first_install,
                        "checkpoint_write_retries": retries,
                        "imported_receipts": protection.imported,
                        "rejected": protection.denials,
                        "cold_majority": TARGET[1:],
                        "recovered_counts": recovered,
                        "fresh_counts": fresh,
                    },
                    sort_keys=True,
                ),
                flush=True,
            )
        print(
            "Production Raft processes recovered rows and replay receipts and committed a fresh write after cold majority restarts.",
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("metadata", type=Path)
    parser.add_argument("data", type=Path)
    parser.add_argument("fixture", type=Path)
    parser.add_argument(
        "--protected",
        action="store_true",
        help="exercise independent voter keys and authenticate the managed return",
    )
    parser.add_argument(
        "--replace-source",
        action="store_true",
        help="replace one QuePaxa voter before the protected native return",
    )
    parser.add_argument(
        "--evidence-dir",
        type=Path,
        default=Path("zig-out/return-repair-evidence"),
        help="retain signed activation and cutover evidence for --replace-source",
    )
    args = parser.parse_args()
    if args.replace_source and not args.protected:
        parser.error("--replace-source requires --protected")
    if args.protected and not __debug__:
        parser.error("protected qualification requires Python assertions")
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
                protected=args.protected,
                replace_source=args.replace_source,
                evidence_dir=args.evidence_dir,
            )
        except Exception as exc:
            if args.protected:
                # Never emit request bodies, process logs, captured credentials
                # or tracebacks containing subprocess output for this profile.
                frame = exc.__traceback__
                while frame.tb_next:
                    frame = frame.tb_next
                site = Path(frame.tb_frame.f_code.co_filename).name
                status = frame.tb_frame.f_locals.get("status")
                detail = (
                    f" HTTP {status}"
                    if type(status) is int and 100 <= status <= 599
                    else ""
                )
                raise SystemExit(
                    f"Protected return failed at {site}:{frame.tb_lineno} ({type(exc).__name__}){detail}"
                ) from None
            for log in sorted((*root.glob("*/process.log"), *root.glob("data-*.log"))):
                print(
                    f"{log.relative_to(root)}\n{log.read_text(errors='replace')[-4000:]}",
                    file=sys.stderr,
                )
            raise
