#!/usr/bin/env python3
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

"""Rotate journal and projection wrapping keys on three local QuePaxa voters.

Use a kind cluster with three schedulable nodes (including its control plane),
local-path storage, and a preloaded Antfly image with a POSIX shell. Each voter
has a dedicated PVC. The drill removes its own namespace on exit.
"""

import base64
import json
import secrets
import selectors
import subprocess
import sys
import time
import urllib.error
from http.client import HTTPConnection
from pathlib import Path
from types import SimpleNamespace

from recovery.envelope_rotation import verification_command
from recovery.evidence import data_root_id, unique_fields
from recovery.kind import (
    binary_digest,
    control_digest,
    main,
    pinned_rotation_script,
    rotation_evidence,
    rotation_receipt_digest,
    rotation_scripts,
)
from recovery.kind_receipts import AUTH_ROOT, auth_receipt, verify_reopened
from recovery.kind_rotation import ResumedVoter, Rotation
from recovery.kind_wal import initial_wal_digest
from recovery.quepaxa import CATALOG_GROUP, CATALOG_STORES, catalog_targets

ZIG = Path(__file__).resolve().parents[1] / "zig"
sys.path.insert(0, str(ZIG / "bench/consensus"))
from hosted_catalog_recovery import request  # noqa: E402

NODES = (1, 2, 3)
CLI = "/usr/local/bin/antfly"


def run(args, payload=None):
    return subprocess.run(
        args,
        input=json.dumps(payload) if payload else None,
        capture_output=True,
        text=True,
        check=True,
        timeout=100,
    ).stdout


def keyring(key_id):
    return json.dumps(
        {"active": key_id, "keys": [{"id": key_id, "key": secrets.token_hex(32)}]}
    )


def voter_env(roles):
    return [
        {"name": "ANTFLY_AUTH_DIRECTORY_KEYRING", "value": "/current/auth"},
        *(
            {
                "name": f"ANTFLY_QUEPAXA_{role.upper()}_KEYRING",
                "value": f"/current/{role}",
            }
            for role in roles
        ),
    ]


def verify_account(address, password):
    # Use this pod's loopback forward directly. Do not send credentials to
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


def voter_scheduling(role):
    # Local-path PVCs bind to the first pod that mounts them. Restore pods
    # must use the same topology as the voters that will inherit the PVCs.
    return {
        "tolerations": [
            {
                "key": "node-role.kubernetes.io/control-plane",
                "operator": "Exists",
                "effect": "NoSchedule",
            }
        ],
        "affinity": {
            "podAntiAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": [
                    {
                        "labelSelector": {"matchLabels": {"app": role}},
                        "topologyKey": "kubernetes.io/hostname",
                    }
                ]
            }
        },
    }


class Drill:
    diagnostic_nodes = NODES

    def __init__(self, kubeconfig, cluster, image):
        self.base = [
            "kubectl",
            "--kubeconfig",
            str(kubeconfig),
            "--context",
            "kind-" + cluster,
        ]
        self.image = image
        self.namespace = "voter-rotation-" + secrets.token_hex(6)
        self.kube = self.base + ["-n", self.namespace]
        self.incarnation = secrets.token_hex(16)
        self.api = SimpleNamespace(
            cluster={},
            credentials={
                "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD": secrets.token_hex(32),
                "ANTFLY_BOOTSTRAP_ADMIN_INSTANCE": secrets.token_hex(16),
                "ANTFLY_QUEPAXA_PEER_KEY": secrets.token_hex(32),
                "ANTFLY_INTERNAL_SERVICE_SECRET": secrets.token_hex(32),
                "ANTFLY_INTERNAL_SERVICE_ISSUER": "kind-qualification",
            },
        )
        self.forwards = {}
        self.receipts = {}
        self.auth = {}
        self.peers = {}
        self.evidence = []
        self._resumed = {}
        self.checkpoints = []
        self.binary = None

    def create(self, kind, name, **fields):
        run(
            self.kube + ["create", "-f", "-"],
            {
                "apiVersion": "v1",
                "kind": kind,
                "metadata": {"name": name, **fields.pop("metadata", {})},
                **fields,
            },
        )

    def provision(self):
        # An empty replacement auth store cannot recreate the admin. Only
        # the initial pods receive the bootstrap password.
        peers = self.api.credentials.copy()
        password = "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"
        self.create("Secret", "bootstrap", stringData={password: peers.pop(password)})
        self.create("Secret", "peers", stringData=peers)
        for node in NODES:
            name = f"voter-{node}"
            self.create(
                "Service",
                name,
                spec={
                    "selector": {"voter": name},
                    "publishNotReadyAddresses": True,
                    "ports": [
                        {"name": "peer", "port": 9010},
                        {"name": "admin", "port": 9011},
                    ],
                },
            )
            ip = run(
                self.kube + ["get", "service", name, "-o", "jsonpath={.spec.clusterIP}"]
            )
            self.peers[str(node)] = {
                "raft_url": f"http://{ip}:9010",
                "orchestration_url": f"http://{ip}:9011",
            }
            self.create(
                "PersistentVolumeClaim",
                name,
                spec={
                    "storageClassName": "standard",
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": "1Gi"}},
                },
            )
            auth = keyring(f"{node}-auth")
            for generation, mode in enumerate(("provision", "recover"), 1):
                keys = {
                    role: keyring(f"{node}-{role}-{generation}")
                    for role in CATALOG_STORES
                }
                keys["auth"] = auth
                keys["profile"] = json.dumps(
                    {
                        "group": CATALOG_GROUP,
                        "incarnation": self.incarnation,
                        "mode": mode,
                    }
                )
                self.create("Secret", f"{name}-{generation}", stringData=keys)
        for node in NODES:
            self.launch(node, 1)

    def catalog_stores(self, node):
        return catalog_targets(node, self.incarnation.encode().hex())

    def rotation(self, node):
        return rotation_scripts(CLI, self.catalog_stores(node))

    def launch(self, node, generation, *, rotation_step=None):
        fields = self.voter_pod(node, generation, rotation_step=rotation_step)
        self.create("Pod", f"voter-{node}", **fields)

    def voter_pod(self, node, generation, *, rotation_step=None):
        name = f"voter-{node}"
        mounts = [
            {"name": "disk", "mountPath": "/disk"},
            {"name": "current", "mountPath": "/current", "readOnly": True},
        ]
        volumes = [
            {"name": "disk", "persistentVolumeClaim": {"claimName": name}},
            {
                "name": "current",
                "secret": {"secretName": f"{name}-{generation}", "defaultMode": 0o400},
            },
        ]
        container = {
            "image": self.image,
            "imagePullPolicy": "Never",
            "volumeMounts": mounts,
        }
        command = [
            CLI,
            "metadata",
            "--id",
            str(node),
            "--cluster",
            json.dumps(self.peers),
            "--raft-host",
            "0.0.0.0",
            "--raft-port",
            "9010",
            "--api-host",
            "0.0.0.0",
            "--api-port",
            "9011",
            "--health",
            "false",
            "--auth",
            "true",
            "--data-dir",
            "/disk/data",
            "--replica-root-dir",
            "/disk/replicas",
            "--replica-catalog-path",
            "/disk/catalog.txt",
            "--snapshot-root-dir",
            "/disk/snapshots",
            "--quepaxa-catalog",
            "/current/profile",
        ]
        role = "catalog" if node in NODES else "data"
        spec = {
            "restartPolicy": "Never",
            "automountServiceAccountToken": False,
            "terminationGracePeriodSeconds": 5,
            "volumes": volumes,
            **voter_scheduling(role),
            "containers": [
                {
                    **container,
                    "name": "catalog",
                    "command": command,
                    "readinessProbe": {"tcpSocket": {"port": 9011}, "periodSeconds": 1},
                    "envFrom": [{"secretRef": {"name": "peers"}}],
                    "env": voter_env(CATALOG_STORES),
                }
            ],
        }
        if generation == 1:
            spec["containers"][0]["envFrom"].append(
                {"secretRef": {"name": "bootstrap"}}
            )
        if rotation_step is not None:
            if generation != 2 or rotation_step not in (
                "prepare-rotation",
                "interrupt-rotation",
                "rotate",
            ):
                raise ValueError("invalid rotation step")
            volumes.append(
                {
                    "name": "old",
                    "secret": {"secretName": f"{name}-1", "defaultMode": 0o400},
                }
            )
            prepare, first, resume = self.rotation(node)
            script = {
                "prepare-rotation": prepare + "\necho inventory-ready\nexit 77",
                "interrupt-rotation": first + "\necho rotation-interrupted\nexit 78",
                "rotate": resume,
            }[rotation_step]
            spec["initContainers"] = [
                {
                    **container,
                    "name": rotation_step,
                    "command": [
                        "sh",
                        "-c",
                        pinned_rotation_script(CLI, self.binary, script),
                    ],
                    "volumeMounts": mounts
                    + [{"name": "old", "mountPath": "/old", "readOnly": True}],
                }
            ]
        return dict(metadata={"labels": {"voter": name, "app": role}}, spec=spec)

    def connect(self, node):
        name = f"voter-{node}"
        deadline = time.monotonic() + 75
        while True:
            try:
                status = json.loads(
                    run(self.kube + ["get", "pod", name, "-o", "json"])
                )["status"]
            except subprocess.CalledProcessError as exc:
                # A busy local port-forward workload can exhaust loopback sockets.
                # Only retry this read, within the existing readiness deadline.
                if (
                    "can't assign requested address" not in (exc.stderr or "")
                    or time.monotonic() >= deadline
                ):
                    raise
                time.sleep(1)
                continue
            if any(c.get("ready") for c in status.get("containerStatuses", [])):
                break
            if (
                status.get("phase") in ("Failed", "Succeeded")
                or time.monotonic() > deadline
            ):
                raise RuntimeError(f"{name} failed to start: {status.get('phase')}")
            time.sleep(1)
        digest = run(
            self.kube + ["exec", name, "-c", "catalog", "--", "sha256sum", CLI]
        ).split()[0]
        if self.binary is not None and digest != self.binary:
            raise RuntimeError(f"binary changed on {name}")
        self.binary = binary_digest(digest)
        forward = subprocess.Popen(
            self.kube
            + ["port-forward", f"pod/{name}", ":9011", "--address", "127.0.0.1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self.forwards[node] = forward
        with selectors.DefaultSelector() as poll:
            poll.register(forward.stdout, selectors.EVENT_READ)
            if not poll.select(15):
                raise TimeoutError(name)
            address = forward.stdout.readline().split()
            if not address or address[0] != "Forwarding":
                raise RuntimeError(f"port-forward failed for {name}")
        self.api.cluster[str(node)] = {"orchestration_url": "http://" + address[2]}
        self.verify_auth(node, address[2])

    def verify_auth(self, node, address):
        # Both catalog and data voters open a local account database beside
        # the replica tree. Re-derive its owner on every new pod, including
        # the first boot and the replacement PVC.
        command = self.kube + ["exec", f"voter-{node}", "--"]
        encoded = run(command + ["base64", AUTH_ROOT + "/root_identity.checkpoint"])
        identity = data_root_id(base64.b64decode(encoded.strip(), validate=True))
        owner = "antfly/auth-store/v1/" + identity.hex()
        verify = verification_command(CLI, AUTH_ROOT, owner, "/current/auth")
        observed = json.loads(
            run(command + list(map(str, verify))), object_pairs_hook=unique_fields
        )
        receipt = auth_receipt(node, owner, observed)
        if node in self.auth and self.auth[node] != receipt:
            raise RuntimeError(f"auth enrollment changed on voter {node}")
        verify_account(address, self.api.credentials["ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"])
        self.auth[node] = receipt

    def disconnect(self, node):
        proc = self.forwards.pop(node)
        proc.terminate()
        proc.wait(timeout=10)
        proc.stdout.close()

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
                    raise RuntimeError((node, status, body))
            except (TimeoutError, urllib.error.URLError, ConnectionError):
                pass
            time.sleep(0.4)
        raise TimeoutError(f"catalog snapshot on {node}")

    def check(self, *, offline=None):
        for node in NODES:
            if node == offline:
                continue
            if node not in self.forwards or self.snapshot(node) != self.receipts:
                raise RuntimeError(f"catalog mismatch on {node}")

    def commit(self, node, *, offline=None):
        table = "roll_" + secrets.token_hex(6)
        status, body = request(
            self.api, node, "POST", "/internal/v1/tables/" + table, {}
        )
        if status != 201:
            raise RuntimeError((status, body))
        self.receipts[table] = self.snapshot(node)[table]
        self.check(offline=offline)

    def pvc_uid(self, node):
        uid = run(
            self.kube
            + ["get", "pvc", f"voter-{node}", "-o", "jsonpath={.metadata.uid}"]
        ).strip()
        if not uid:
            raise RuntimeError("missing PVC identity")
        return uid

    def verify_fleet(self):
        self.check()
        claims = {}
        for node in self.diagnostic_nodes:
            uid = self.pvc_uid(node)
            if uid != self.claims[node] or uid in claims.values():
                raise RuntimeError(f"unexpected PVC identity on voter {node}")
            claims[node] = uid
        return dict(pvc_uids=claims, tables=len(self.receipts))

    def verify_envelopes(self, node, targets):
        expected = {f"/disk/replicas/{path}/directory.key" for _, path, _ in targets}
        rows = [row for row in self.evidence if row["voter"] == node]
        digests = {
            "/disk/replicas/" + row["store"] + "/directory.key": row["envelope_sha256"]
            for row in rows
        }
        if not expected or len(rows) != len(targets) or digests.keys() != expected:
            raise RuntimeError("incomplete envelope inventory")
        verify_reopened(rows, node, targets)
        digests[AUTH_ROOT + "/directory.key"] = self.auth[node]["sha256"]
        output = run(
            self.kube
            + [
                "exec",
                f"voter-{node}",
                "--",
                "find",
                "/disk/replicas",
                AUTH_ROOT,
                "-name",
                "directory.key",
                "-exec",
                "sha256sum",
                "{}",
                "+",
            ]
        )
        if sorted(output.splitlines()) != sorted(
            f"{digest}  {path}" for path, digest in digests.items()
        ):
            raise RuntimeError(f"reopened envelope mismatch on voter {node}")
        return len(digests)

    @property
    def restarts(self):
        return [voter.restart for voter in self._resumed.values()]

    def complete_rotation(self, node, resumed):
        if node in self._resumed or resumed.rotation.voter != node:
            raise RuntimeError("unexpected resumed voter")
        stores = [item["store_id"] for item in [*self.evidence, *resumed.receipts]]
        if len(stores) != len(set(stores)):
            raise RuntimeError("expected a distinct store for each voter and role")
        verified = self.verify_fleet()
        # Catch-up and quorum writes can outlive a pod or its pinned checkpoint.
        # Recheck the full restarted prefix before advancing to another voter.
        for voter in (*self._resumed.values(), resumed):
            voter.confirm()
        self._resumed[node] = resumed
        self.evidence.extend(resumed.receipts)
        self.checkpoints.append(dict(voter=node, **verified))

    def restart_rotation(self, node, targets, *, wal_pins=None):
        name = f"voter-{node}"
        self.launch(node, 2, rotation_step="prepare-rotation")
        run(
            self.kube
            + [
                "wait",
                "--for=jsonpath={.status.phase}=Failed",
                "pod/" + name,
                "--timeout=75s",
            ]
        )

        def manifest(step):
            fields = self.voter_pod(node, 2, rotation_step=step)
            fields["metadata"]["name"] = name
            return dict(apiVersion="v1", kind="Pod", **fields)

        rotation = Rotation(
            run,
            self.kube,
            node,
            self.claims[node],
            self.binary,
            targets,
            manifest("prepare-rotation"),
            manifest("interrupt-rotation"),
            manifest("rotate"),
        )
        interrupted, prepared, before, binding, pod, stops = rotation.exercise()
        self.connect(node)
        rotation.check_binding(binding)
        current = rotation.get("pod", name)
        rotation.check_manifest(current, rotation.replacement, binding)
        resumed = rotation.check_pod(current, "rotate", 0)
        if (
            len({prepared, interrupted, resumed}) != 3
            or resumed != pod["metadata"]["uid"]
        ):
            raise RuntimeError("unexpected replacement pod")
        after = rotation.checked_logs("rotate", resumed, 0, binding=binding)
        rotation.check_binding(binding)
        receipts = rotation_evidence(before, after, node, targets, checkpoint=True)
        restart = dict(
            voter=node,
            pvc_uid=self.claims[node],
            inventory_pod_uid=prepared,
            interrupted_pod_uid=interrupted,
            worker_stops=stops,
            resumed_pod_uid=resumed,
            checkpoint_sha256=binding,
            wal_controls_sha256=control_digest(receipts, node),
            auth=self.auth[node],
        )
        if wal_pins is not None:
            restart["initial_wals_sha256"] = initial_wal_digest(wal_pins.encoded())
        restart["rotation_receipts_sha256"] = rotation_receipt_digest(
            receipts, restart, self.binary
        )
        return ResumedVoter(rotation, restart, receipts)

    def rotate_catalog(self, *, write_during_rotation):
        for node in NODES:
            name = f"voter-{node}"
            print(f"Rotating {name}", file=sys.stderr, flush=True)
            # The old pod is fully removed before the quorum-only write.
            # The successor mounts its PVC and must catch up before we advance.
            self.disconnect(node)
            run(self.kube + ["delete", "pod", name, "--wait=true"])
            self.check(offline=node)
            if write_during_rotation:
                self.commit(next(n for n in NODES if n in self.forwards), offline=node)
            resumed = self.restart_rotation(node, self.catalog_stores(node))
            self.check()
            if write_during_rotation:
                self.commit(node)
            self.complete_rotation(node, resumed)

        expected = len(NODES) * len(CATALOG_STORES)
        catalog = [item for item in self.evidence if item["voter"] in NODES]
        if len(catalog) != expected:
            raise RuntimeError("incomplete catalog rotation")

    def recover_catalog(self, claims):
        # All data pods (if configured) must already have stopped. Keep the
        # recovered catalog isolated from data processes until verified.
        for node in NODES:
            self.disconnect(node)
        names = [f"voter-{node}" for node in NODES]
        run(self.kube + ["delete", "pod", *names, "--wait=true"])
        if json.loads(run(self.kube + ["get", "pods", "-o", "json"]))["items"]:
            raise RuntimeError("expected a complete cluster outage")
        run(
            self.kube
            + ["delete", "secret", *(name + "-1" for name in names), "--wait=true"]
        )
        for node in NODES:
            self.launch(node, 2)
        for node in NODES:
            self.connect(node)
            if self.pvc_uid(node) != claims[node]:
                raise RuntimeError("catalog PVC replaced")
            self.verify_envelopes(node, self.catalog_stores(node))
        self.check()
        return {
            "pvc_uids": [claims[n] for n in NODES],
            "tables": len(self.receipts),
            "auth_sha256": [self.auth[n]["sha256"] for n in NODES],
        }

    def exercise(self):
        self.provision()
        for node in NODES:
            self.connect(node)
        self.check()
        self.commit(1)
        self.claims = {node: self.pvc_uid(node) for node in NODES}
        self.verify_fleet()
        self.rotate_catalog(write_during_rotation=True)
        recovery = self.recover_catalog(self.claims)
        self.commit(1)
        return {
            "audit": "kind-catalog-rotation",
            "status": "verified",
            "binary_sha256": self.binary,
            "offline_writes": len(NODES),
            "backend": "quepaxa-catalog",
            "rotations": self.evidence,
            "rolling_checks": self.checkpoints,
            "rotation_restarts": self.restarts,
            "catalog_writes": len(self.receipts),
            "cold_catalog": recovery,
        }

    def execute(self):
        run(self.base + ["create", "namespace", self.namespace])
        print(self.namespace, file=sys.stderr, flush=True)
        try:
            return self.exercise()
        except Exception:
            subprocess.run(
                self.kube + ["get", "pods", "-o", "wide"],
                check=False,
                timeout=10,
                stdout=sys.stderr,
            )
            for node in self.diagnostic_nodes:
                subprocess.run(
                    self.kube
                    + ["logs", f"voter-{node}", "--all-containers", "--tail=10"],
                    check=False,
                    stdout=sys.stderr,
                    timeout=10,
                )
            raise
        finally:
            try:
                for node in list(self.forwards):
                    self.disconnect(node)
            finally:
                run(
                    self.base
                    + [
                        "delete",
                        "namespace",
                        self.namespace,
                        "--wait=true",
                        "--timeout=90s",
                    ]
                )


def drill(kubeconfig, cluster, image, *, expected_binary=None):
    """Rotate wrapping keys on three separate QuePaxa catalog voters in local kind."""
    scenario = Drill(kubeconfig, cluster, image)
    scenario.binary = expected_binary
    return scenario.execute()


if __name__ == "__main__":
    main(drill)
