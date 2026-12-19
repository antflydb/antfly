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
import os
import secrets
import selectors
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from kind_encrypted_data import DATA, DataDrill
from kind_encrypted_voters import NODES, run, voter_scheduling
from recovery.kind import VOLUME_LIMIT as LIMIT, VOLUME_OVERHEAD, delete_resource, main


def binding(incarnation, node, uid):
    return json.dumps(["kind-voter-v1", incarnation, node, uid]).encode()


def seal(cipher, path, data, identity):
    if not data or len(data) > LIMIT:
        raise ValueError("invalid fixture size")
    nonce = secrets.token_bytes(12)
    ciphertext = cipher.encrypt(nonce, data, identity)
    digest = hashlib.sha256(nonce)
    digest.update(ciphertext)
    with path.open("xb") as out:
        out.write(nonce)
        out.write(ciphertext)
    return len(nonce) + len(ciphertext), digest.hexdigest()


def unseal(cipher, path, identity, receipt=None):
    with path.open("rb") as source:
        # BufferedReader.read reserves the requested length up front. Size
        # against the open descriptor so a tiny archive never reserves LIMIT.
        size = os.fstat(source.fileno()).st_size
        if not VOLUME_OVERHEAD < size <= LIMIT + VOLUME_OVERHEAD:
            raise ValueError("invalid sealed fixture size")
        blob = source.read(size + 1)
        if len(blob) != size:
            raise RuntimeError("physical archive changed")
    if receipt is not None and (
        len(blob) != receipt["archive_bytes"]
        or hashlib.sha256(blob).hexdigest() != receipt["sha256"]
    ):
        raise RuntimeError("physical archive changed")
    return cipher.decrypt(blob[:12], memoryview(blob)[12:], identity)


def capture_archive(command, timeout=90):
    # A timeout on wait alone cannot stop a blocked read from kubectl.
    deadline = time.monotonic() + timeout
    data = bytearray()
    with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not selector.select(remaining):
                        raise subprocess.TimeoutExpired(command, timeout)
                    chunk = process.stdout.read1(
                        min(1024 * 1024, LIMIT + 1 - len(data))
                    )
                    if not chunk:
                        break
                    data.extend(chunk)
                    if len(data) > LIMIT:
                        raise ValueError("physical fixture exceeds size limit")
            process.wait(timeout=max(0, deadline - time.monotonic()))
            if process.returncode:
                raise RuntimeError("physical volume capture failed")
            return data
        finally:
            if process.poll() is None:
                process.kill()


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
        names = {f"voter-{node}": node for node in self.diagnostic_nodes}
        bindings = {}
        for item in claims:
            meta = item["metadata"]
            node = names.get(meta.get("name"))
            if node is None or node in bindings or meta.get("deletionTimestamp"):
                raise RuntimeError("unexpected or deleting voter PVC")
            bindings[node] = (meta["uid"], item["spec"]["volumeName"])
        for values in zip(*bindings.values()):
            if not all(values) or len(set(values)) != len(names):
                raise RuntimeError("expected six distinct bound volumes")
        if bindings.keys() != set(self.diagnostic_nodes):
            raise RuntimeError("incomplete voter PVC inventory")
        return bindings

    def check_bindings(self, evidence, phase):
        expected = {
            item["voter"]: (item[phase + "_uid"], item[phase + "_volume"])
            for item in evidence
        }
        if self.bound_volumes() != expected:
            raise RuntimeError(f"{phase} volume bindings changed")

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
        return capture_archive(command)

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
            uid, volume = sources[node]
            if uid != self.claims[node]:
                raise RuntimeError("unexpected source PVC")
            identity = binding(self.incarnation, node, uid)
            path = directory / str(node)
            data = self.archive(node)
            original = hashlib.sha256(data).digest()
            size, digest = seal(cipher, path, data, identity)
            del data
            if hashlib.sha256(unseal(cipher, path, identity)).digest() != original:
                raise RuntimeError("backup verification failed")
            evidence.append(
                dict(
                    voter=node,
                    source_uid=uid,
                    source_volume=volume,
                    archive_bytes=size,
                    sha256=digest,
                )
            )
        run(self.kube + ["delete", "pod", *copies, "--wait=true"])
        # Only these six synthetic claims in the drill's own namespace.
        # Recheck the complete set after the last capture and before deleting
        # even one claim. The API also checks the UID on each deletion.
        for item in evidence:
            path = directory / str(item["voter"])
            with path.open("rb") as source:
                if (
                    path.stat().st_size != item["archive_bytes"]
                    or hashlib.file_digest(source, "sha256").hexdigest()
                    != item["sha256"]
                ):
                    raise RuntimeError("physical archive changed")
        self.check_bindings(evidence, "source")
        for node in nodes:
            delete_resource(
                run,
                self.kube,
                "persistentvolumeclaims",
                f"voter-{node}",
                self.claims[node],
            )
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
        if {pv for _, pv in sources.values()}.intersection(
            pv for _, pv in restored.values()
        ):
            raise RuntimeError("reused source volume")
        if set(self.claims.values()).intersection(uid for uid, _ in restored.values()):
            raise RuntimeError("reused original PVC")
        for item in evidence:
            node = item["voter"]
            print(f"Restoring voter {node}", file=sys.stderr, flush=True)
            uid, volume = restored[node]
            item["restored_uid"] = uid
            item["restored_volume"] = volume
            data = unseal(
                cipher,
                directory / str(node),
                binding(self.incarnation, node, self.claims[node]),
                item,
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
        self.check_bindings(volumes, "restored")
        self.write(DATA[0])
        for node in DATA:
            self.check_rows(node, local=True)
        if self.placement() != self.group:
            raise RuntimeError("placement changed after volume restore")
        self.check_bindings(volumes, "restored")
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
