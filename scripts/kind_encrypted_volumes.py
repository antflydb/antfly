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

"""Recover an offline QuePaxa cluster from encrypted physical copies in kind."""

import hashlib
import json
import secrets
import subprocess
import sys
import tempfile
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from kind_encrypted_data import DATA, DataDrill
from kind_encrypted_voters import NODES, run, voter_scheduling
from recovery.kind import main

# This is a small synthetic fixture, never a general-purpose backup format.
LIMIT = 128 * 1024 * 1024


def binding(incarnation, node, uid):
    return json.dumps(["kind-voter-v1", incarnation, node, uid]).encode()


def seal(cipher, path, data, identity):
    if not data or len(data) > LIMIT:
        raise ValueError("invalid fixture size")
    nonce = secrets.token_bytes(12)
    with path.open("xb") as out:
        out.write(nonce)
        out.write(cipher.encrypt(nonce, data, identity))


def unseal(cipher, path, identity):
    with path.open("rb") as source:
        blob = source.read(LIMIT + 29)
    if not 28 < len(blob) <= LIMIT + 28:
        raise ValueError("invalid sealed fixture size")
    return cipher.decrypt(blob[:12], blob[12:], identity)


class VolumeDrill(DataDrill):
    def helpers(self, *, capture):
        names = []
        for node in self.diagnostic_nodes:
            name = f"copy-{node}"
            role = "catalog" if node in NODES else "data"
            names.append(name)
            self.create(
                "Pod",
                name,
                metadata={"labels": {"app": role}},
                spec={
                    "automountServiceAccountToken": False,
                    "restartPolicy": "Never",
                    "terminationGracePeriodSeconds": 1,
                    **voter_scheduling(role),
                    "containers": [
                        {
                            "name": "copy",
                            "image": self.image,
                            "imagePullPolicy": "Never",
                            "command": ["sleep", "infinity"],
                            "volumeMounts": [
                                {
                                    "name": "disk",
                                    "mountPath": "/disk",
                                    "readOnly": capture,
                                }
                            ],
                        }
                    ],
                    "volumes": [
                        {
                            "name": "disk",
                            "persistentVolumeClaim": {
                                "claimName": f"voter-{node}",
                                "readOnly": capture,
                            },
                        }
                    ],
                },
            )
        run(
            self.kube
            + [
                "wait",
                "--for=condition=Ready",
                "--timeout=90s",
                *("pod/" + name for name in names),
            ]
        )
        return names

    def bound_volumes(self):
        claims = json.loads(run(self.kube + ["get", "pvc", "-o", "json"]))["items"]
        result = {
            item["metadata"]["uid"]: item["spec"]["volumeName"] for item in claims
        }
        if (
            len(result) != len(self.diagnostic_nodes)
            or not all(result.values())
            or len(set(result.values())) != len(result)
        ):
            raise RuntimeError("expected six distinct bound volumes")
        return result

    def archive(self, node):
        # Limit bytes on the producer as well as when opening a retained copy.
        command = self.kube + [
            "exec",
            f"copy-{node}",
            "--",
            "tar",
            "-C",
            "/disk",
            "-czSf",
            "-",
            ".",
        ]
        with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
            try:
                data = process.stdout.read(LIMIT + 1)
                if len(data) > LIMIT:
                    raise ValueError("physical fixture exceeds size limit")
                if process.wait(timeout=30):
                    raise RuntimeError(f"capture failed for voter {node}")
                return data
            finally:
                if process.poll() is None:
                    process.kill()

    def replace_volumes(self, directory):
        cipher = AESGCM(AESGCM.generate_key(bit_length=256))
        nodes = self.diagnostic_nodes
        names = [f"voter-{node}" for node in nodes]
        for node in nodes:
            self.disconnect(node)
        run(self.kube + ["delete", "pod", *names, "--wait=true"])
        if json.loads(run(self.kube + ["get", "pods", "-o", "json"]))["items"]:
            raise RuntimeError("cluster not stopped")
        copies = self.helpers(capture=True)
        sources = self.bound_volumes()
        evidence = []
        for node in nodes:
            print(f"Backing up voter {node}", file=sys.stderr, flush=True)
            uid = self.pvc_uid(node)
            if uid != self.claims[node]:
                raise RuntimeError("unexpected source PVC")
            identity = binding(self.incarnation, node, uid)
            path = directory / str(node)
            data = self.archive(node)
            seal(cipher, path, data, identity)
            if unseal(cipher, path, identity) != data:
                raise RuntimeError("backup verification failed")
            del data
            evidence.append(
                dict(
                    voter=node,
                    source_uid=uid,
                    source_volume=sources[uid],
                    archive_bytes=path.stat().st_size,
                    sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                )
            )
        run(self.kube + ["delete", "pod", *copies, "--wait=true"])
        # Only these six synthetic claims in the drill's own namespace.
        run(self.kube + ["delete", "pvc", *names, "--wait=true"])
        for node in nodes:
            self.create(
                "PersistentVolumeClaim",
                f"voter-{node}",
                spec={
                    "storageClassName": "standard",
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {
                        "requests": {"storage": "1Gi" if node in NODES else "2Gi"}
                    },
                },
            )
        copies = self.helpers(capture=False)
        restored = self.bound_volumes()
        if set(sources.values()).intersection(restored.values()):
            raise RuntimeError("reused source volume")
        for item in evidence:
            node = item["voter"]
            print(f"Restoring voter {node}", file=sys.stderr, flush=True)
            uid = self.pvc_uid(node)
            if uid in self.claims.values():
                raise RuntimeError("reused original PVC")
            item["restored_uid"] = uid
            item["restored_volume"] = restored[uid]
            data = unseal(
                cipher,
                directory / str(node),
                binding(self.incarnation, node, self.claims[node]),
            )
            for mode in ("-xzf", "-dzf"):
                subprocess.run(
                    self.kube
                    + [
                        "exec",
                        "-i",
                        f"copy-{node}",
                        "--",
                        "tar",
                        "-C",
                        "/disk",
                        mode,
                        "-",
                    ],
                    input=data,
                    check=True,
                    timeout=90,
                )
            del data
        run(self.kube + ["delete", "pod", *copies, "--wait=true"])
        return evidence

    def exercise(self):
        report = super().exercise()
        with tempfile.TemporaryDirectory() as directory:
            volumes = self.replace_volumes(Path(directory))
        for node in NODES:
            self.launch(node, 2)
        verified = 0
        for node in NODES:
            self.connect(node)
            verified += self.verify_envelopes(node, self.catalog_stores(node))
        self.check()
        if self.placement() != self.group:
            raise RuntimeError("restored catalog placement mismatch")
        for node in DATA:
            self.launch(node, 2)
        for node in DATA:
            self.connect(node)
            verified += self.verify_envelopes(node, self.stores(node))
            self.check_rows(node, local=True)
        self.write(DATA[0])
        for node in DATA:
            self.check_rows(node, local=True)
        if self.placement() != self.group:
            raise RuntimeError("placement changed after volume restore")
        report.update(
            audit="kind-volume-recovery",
            volumes=volumes,
            restored_envelopes=verified,
            post_restore_writes=1,
            writes=len(self.docs),
        )
        return report


def drill(kubeconfig, cluster, image):
    """Replace all six synthetic PVCs from authenticated offline archives."""
    return VolumeDrill(kubeconfig, cluster, image).execute()


if __name__ == "__main__":
    main(drill)
