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

"""Exercise rolling key changes on local QuePaxa voters."""

import base64
import json
import os
import secrets
import socket
import stat
import subprocess
import sys
import time
import urllib.error
from contextlib import ExitStack
from http.client import HTTPConnection
from pathlib import Path

from . import local_rotation
from .authority import digest_pinned, pin_file, read_bytes
from .envelope_rotation import verification_command
from .evidence import canonical_json_sha256, data_root_id, unique_fields
from .generations import current_generations, path_absent
from .local_receipts import (
    AUTH_ROOT,
    auth_receipt,
    distinct_identities,
    voter_identities,
)
from .local_fleet import restart_digest
from .local_wal import initial_wal_digest
from .quepaxa import CATALOG_GROUP, CATALOG_STORES, catalog_targets

BENCH = Path(__file__).resolve().parents[2] / "zig/bench/consensus"
if str(BENCH) not in sys.path:
    sys.path.insert(0, str(BENCH))
from hosted_catalog_recovery import MetadataCluster, request  # noqa: E402

NODES = (1, 2, 3)
DATA = (4, 5, 6)
ROLES = ("wal", "primary", "data")


def write_file(path, data):
    with path.open("x", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(data)


def run(command):
    return subprocess.run(
        command, capture_output=True, stdin=subprocess.DEVNULL, check=True, timeout=30
    ).stdout


def keyring(key_id):
    return json.dumps(
        {"active": key_id, "keys": [{"id": key_id, "key": secrets.token_hex(32)}]}
    )


def verify_account(address, password):
    # Use the voter's loopback listener directly. Do not send credentials to
    # an environment proxy or follow a redirect to a different voter.
    if not address.startswith("127.0.0.1:"):
        raise RuntimeError("unexpected auth probe address")
    auth = base64.b64encode(f"admin:{password}".encode()).decode()
    for headers in ({}, {"Authorization": "Basic " + auth}):
        conn = HTTPConnection(address, timeout=8)
        try:
            conn.request("GET", "/auth/v1/me", headers=headers)
            response = conn.getresponse()
            if not headers:
                if response.status not in (401, 403):
                    raise RuntimeError("expected an anonymous auth rejection")
            elif (
                response.status != 200
                or json.loads(response.read()).get("username") != "admin"
            ):
                raise RuntimeError("could not reopen the original admin account")
        finally:
            conn.close()


class LocalRoots:
    """Unprivileged mode keeps one physical directory per process."""

    def __init__(self, workspace, voters):
        self.paths = {node: workspace / f"voter-{node}" for node in voters}
        for path in self.paths.values():
            path.mkdir(mode=0o700)
        self.identities = self._observe()

    def __enter__(self):
        # Keep each inode allocated even if the path is removed mid-drill.
        with ExitStack() as stack:
            for path in self.paths.values():
                fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                stack.callback(os.close, fd)
            self.check()
            self._handles = stack.pop_all()
        return self

    def __exit__(self, *_):
        self._handles.close()

    def _observe(self):
        identities = {}
        for node, path in self.paths.items():
            info = path.lstat()
            if not stat.S_ISDIR(info.st_mode) or path.resolve(strict=True) != path:
                raise ValueError("expected physical voter directory")
            identities[node] = canonical_json_sha256(
                ["antfly/local-voter-directory/v1", str(path), info.st_dev, info.st_ino]
            )
        return identities

    def check(self):
        if self._observe() != self.identities:
            raise ValueError("voter directory changed")


class CatalogDrill:
    voters = NODES

    def __init__(self, binary, workspace, storage):
        self.cli = binary
        self.cli_pins = pin_file(binary)
        self.binary = digest_pinned(self.cli_pins)
        self.workspace = workspace
        self.storage = storage
        self.sources = storage.identities.copy()
        self.api = MetadataCluster(
            binary, workspace, voters=len(self.voters), log_dir=workspace
        )
        self.incarnation = secrets.token_hex(16)
        self.api.credentials.update(
            ANTFLY_BOOTSTRAP_ADMIN_PASSWORD=secrets.token_hex(32),
            ANTFLY_BOOTSTRAP_ADMIN_INSTANCE=secrets.token_hex(16),
        )
        self.receipts = {}
        self.auth = {}
        self.evidence = []
        self.restarts = []
        self.checkpoints = []
        self.saved_checkpoints = {}

    def rings(self, node):
        return self.workspace / f"keys-{node}"

    def provision(self):
        self.peers = {str(n): self.api.cluster[str(n)] for n in NODES}
        for node in NODES:
            self.create_rings(node, CATALOG_STORES)
            for generation, mode in enumerate(("provision", "recover"), 1):
                profile = dict(
                    group=CATALOG_GROUP, incarnation=self.incarnation, mode=mode
                )
                if DATA[0] in self.voters:
                    profile.update(
                        initial_placement=True, initial_placement_backend="quepaxa"
                    )
                write_file(
                    self.rings(node) / str(generation) / "profile", json.dumps(profile)
                )
        for node in NODES:
            self.launch(node, 1)
        for node in NODES:
            self.connect(node)
        self.check()

    def create_rings(self, node, roles):
        rings = self.rings(node)
        rings.mkdir(mode=0o700)
        write_file(rings / "auth", keyring(f"{node}-auth"))
        for generation in (1, 2):
            current = rings / str(generation)
            current.mkdir(mode=0o700)
            for role in roles:
                write_file(current / role, keyring(f"{node}-{role}-{generation}"))

    def command(self, node, generation):
        home = self.storage.paths[node]
        rings = self.rings(node)
        current = rings / str(generation)
        ports = self.api.cluster[str(node)]
        env = {k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_")}
        env.update(self.api.credentials)
        if generation != 1:
            # A replacement store cannot silently bootstrap a new admin.
            del env["ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"]
        env["ANTFLY_AUTH_DIRECTORY_KEYRING"] = str(rings / "auth")
        for role in CATALOG_STORES if node in NODES else ROLES:
            env[f"ANTFLY_QUEPAXA_{role.upper()}_KEYRING"] = str(current / role)
        args = [
            "--raft-host",
            "127.0.0.1",
            "--raft-port",
            ports["raft_url"].rsplit(":", 1)[1],
            "--api-host",
            "127.0.0.1",
            "--api-port",
            ports["orchestration_url"].rsplit(":", 1)[1],
            "--auth",
            "true",
            "--health",
            "false",
            "--data-dir",
            home / "data",
            "--replica-root-dir",
            home / "replicas",
            "--replica-catalog-path",
            home / "catalog.txt",
            "--snapshot-root-dir",
            home / "snapshots",
        ]
        if node in NODES:
            command = [
                self.cli,
                "metadata",
                "--id",
                str(node),
                "--cluster",
                json.dumps(self.peers),
                *args,
                "--quepaxa-catalog",
                current / "profile",
            ]
        else:
            env.update(
                ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING=str(rings / "data_snapshot"),
                ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE=self.scope,
            )
            command = [
                self.cli,
                "data",
                "--node-id",
                str(node),
                "--store-id",
                str(node),
                "--store-role",
                "data",
                "--config",
                rings / "config",
                *args,
                "--api-advertise-url",
                ports["orchestration_url"],
                "--raft-advertise-url",
                ports["raft_url"],
                "--quepaxa-data",
            ]
            for peer in self.peers.values():
                command.extend(["--metadata-api", peer["orchestration_url"]])
        return command, env

    def launch(self, node, generation):
        self.storage.check()
        if generation not in (1, 2) or (
            generation == 2 and not path_absent(self.rings(node) / "1")
        ):
            raise ValueError(
                "invalid voter generation or predecessor keys still present"
            )
        if not current_generations(self.cli_pins):
            raise ValueError("voter executable changed")
        command, env = self.command(node, generation)
        self.api.start_process(node, command, self.storage.paths[node], env)

    def connect(self, node):
        endpoint = self.api.cluster[str(node)]["orchestration_url"].removeprefix(
            "http://"
        )
        deadline = time.monotonic() + 90
        proc = self.api.processes[node]
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(
                    f"voter {node} stopped during recovery ({proc.returncode})"
                )
            try:
                with socket.create_connection(
                    ("127.0.0.1", int(endpoint.rsplit(":", 1)[1])), timeout=1
                ):
                    break
            except (ConnectionError, TimeoutError):
                time.sleep(0.2)
        else:
            raise TimeoutError(f"waiting for voter {node}")
        self.verify_auth(node, endpoint)

    def verify_auth(self, node, address):
        auth = self.storage.paths[node] / AUTH_ROOT
        pins = pin_file(auth / "root_identity.checkpoint")
        if len(pins) != 1:
            raise ValueError("unexpected auth mount")
        identity = data_root_id(read_bytes(pins, limit=32))
        owner = "antfly/auth-store/v1/" + identity.hex()
        verify = verification_command(self.cli, auth, owner, self.rings(node) / "auth")
        observed = json.loads(run(verify), object_pairs_hook=unique_fields)
        receipt = auth_receipt(node, owner, observed)
        if node in self.auth and self.auth[node] != receipt:
            raise RuntimeError(f"auth enrollment changed on voter {node}")
        verify_account(address, self.api.credentials["ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"])
        self.auth[node] = receipt

    def catalog_stores(self, node):
        return catalog_targets(node, self.incarnation.encode().hex())

    def snapshot(self, node):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                status, body = request(
                    self.api,
                    node,
                    "POST",
                    "/internal/v1/catalog/linearizable-snapshot",
                    {},
                )
                if status == 200:
                    return {
                        row["name"]: row["table_id"]
                        for row in json.loads(body)["tables"]
                    }
                if status not in (409, 503):
                    raise RuntimeError(
                        f"catalog snapshot failed on voter {node} with HTTP {status}"
                    )
            except (TimeoutError, urllib.error.URLError, ConnectionError):
                pass
            time.sleep(0.4)
        raise TimeoutError(f"catalog snapshot on {node}")

    def check(self, *, offline=None):
        for node in NODES:
            if node == offline:
                continue
            if node not in self.api.processes or self.snapshot(node) != self.receipts:
                raise RuntimeError(f"catalog mismatch on {node}")

    def commit(self, node, *, offline=None):
        table = "roll_" + secrets.token_hex(6)
        status, body = request(
            self.api, node, "POST", "/internal/v1/tables/" + table, {}
        )
        if status != 201:
            raise RuntimeError(f"catalog write failed with HTTP {status}")
        self.receipts[table] = self.snapshot(node)[table]
        self.check(offline=offline)

    def verify_fleet(self):
        self.check()
        self.storage.check()
        if self.storage.identities != self.sources:
            raise ValueError("voter storage changed during rotation")
        return dict(
            storage={str(n): pin for n, pin in self.sources.items()},
            tables=len(self.receipts),
        )

    def verify_envelopes(self, node, targets):
        self.storage.check()
        local_rotation.verify_live_envelopes(
            self.storage.paths[node],
            node,
            targets,
            self.evidence,
            self.auth[node]["sha256"],
        )
        self.storage.check()

    def launch_cold(self, node, targets):
        # Observe the entire control set with the writer stopped. Do not
        # accept a second sample if one of the pinned files changes.
        if node in self.api.processes:
            raise ValueError("expected a stopped voter")
        self.storage.check()
        local_rotation.verify_controls(
            self.cli,
            self.storage.paths[node],
            self.rings(node),
            node,
            targets,
            self.evidence,
        )
        self.launch(node, 2)

    def restart_rotation(self, node, targets, *, wal_pins=None):
        if node in self.api.processes or node in self.saved_checkpoints:
            raise ValueError("expected an offline, unrotated voter")
        self.storage.check()
        checkpoint = self.workspace / f"rewrap-{node}.json"
        reserved = distinct_identities(
            voter_identities(
                self.evidence,
                accounts=self.auth.values(),
                predecessors=(
                    item["progress"]["predecessors"] for item in self.restarts
                ),
            )
        )
        rows, progress = local_rotation.rotate(
            self.cli,
            self.storage.paths[node],
            self.rings(node),
            node,
            targets,
            checkpoint,
            wal_pins=wal_pins,
            reserved=reserved,
        )
        # Do not revoke the old keys or launch a conflicting successor.
        distinct_identities(
            voter_identities(rows, predecessors=(progress["predecessors"],)),
            reserved=reserved,
        )
        self.saved_checkpoints[node] = pin_file(checkpoint)
        restart = dict(
            voter=node,
            storage_sha256=self.sources[node],
            progress=progress,
            auth=self.auth[node],
        )
        if wal_pins is not None:
            restart["initial_wals_sha256"] = initial_wal_digest(wal_pins.encoded())
        restart["restart_sha256"] = restart_digest(restart, self.binary)
        self.evidence.extend(rows)
        self.restarts.append(restart)
        # Restart, including catch-up, must have no access to the old keys.
        old = self.rings(node) / "1"
        roles = (*CATALOG_STORES, "profile") if node in NODES else ROLES
        if not stat.S_ISDIR(old.lstat().st_mode) or {
            p.name for p in old.iterdir()
        } != set(roles):
            raise ValueError("unexpected predecessor key inventory")
        for role in roles:
            (old / role).unlink()
        old.rmdir()
        self.launch(node, 2)
        self.connect(node)

    def complete_rotation(self, node):
        verified = self.verify_fleet()
        # Catch-up and quorum writes can outlive a pinned checkpoint.
        for restart in self.restarts:
            voter = restart["voter"]
            pins = self.saved_checkpoints[voter]
            if (
                not current_generations(pins)
                or digest_pinned(pins) != restart["progress"]["checkpoint_sha256"]
            ):
                raise ValueError("stopped rotation checkpoint changed")
        self.checkpoints.append(dict(voter=node, **verified))

    def rotate_catalog(self, *, write_during_rotation):
        for node in NODES:
            print(f"Rotating catalog voter {node}", file=sys.stderr, flush=True)
            self.api.stop(node)
            self.check(offline=node)
            if write_during_rotation:
                self.commit(next(n for n in NODES if n != node), offline=node)
            self.restart_rotation(node, self.catalog_stores(node))
            self.check()
            if write_during_rotation:
                self.commit(node)
            self.complete_rotation(node)

    def recover_catalog(self):
        for node in NODES:
            self.api.stop(node)
        if self.api.processes:
            raise RuntimeError("expected a complete cluster outage")
        for node in NODES:
            self.launch_cold(node, self.catalog_stores(node))
        for node in NODES:
            self.connect(node)
            self.verify_envelopes(node, self.catalog_stores(node))
        self.check()
        return {
            "storage": [self.sources[n] for n in NODES],
            "tables": len(self.receipts),
            "auth_sha256": [self.auth[n]["sha256"] for n in NODES],
        }

    def exercise(self):
        self.provision()
        self.commit(1)
        self.verify_fleet()
        self.rotate_catalog(write_during_rotation=True)
        recovery = self.recover_catalog()
        self.commit(1)
        return {
            "audit": "local-catalog-rotation",
            "binary_sha256": self.binary,
            "offline_writes": len(NODES),
            "backend": "quepaxa-catalog",
            "rotations": self.evidence,
            "rolling_checks": self.checkpoints,
            "rotation_restarts": self.restarts,
            "catalog_writes": len(self.receipts),
            "cold_catalog": recovery,
        }
