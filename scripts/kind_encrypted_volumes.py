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
from contextlib import closing, contextmanager
from pathlib import Path

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from kind_encrypted_data import DATA, DataDrill
from kind_encrypted_voters import NODES, run, voter_scheduling
from recovery.spool import BLOCK, encrypted_spool
from recovery.kind import VOLUME_LIMIT as LIMIT, VOLUME_OVERHEAD, delete_resource, main


def binding(incarnation, node, uid):
    return json.dumps(["kind-voter-v1", incarnation, node, uid]).encode()


def seal(key, path, chunks, identity):
    nonce = secrets.token_bytes(12)
    encryptor = Cipher(algorithms.AES(key), modes.GCM(nonce)).encryptor()
    encryptor.authenticate_additional_data(identity)
    digest = hashlib.sha256()
    original = hashlib.sha256()
    size = 0
    with path.open("xb") as out:

        def write(data):
            if out.write(data) != len(data):
                raise OSError("short physical backup write")
            digest.update(data)

        write(nonce)
        for chunk in chunks:
            size += len(chunk)
            if size > LIMIT:
                raise ValueError("invalid fixture size")
            original.update(chunk)
            write(encryptor.update(chunk))
        if not size:
            raise ValueError("invalid fixture size")
        write(encryptor.finalize())
        write(encryptor.tag)
    return size + VOLUME_OVERHEAD, digest.hexdigest(), original.digest()


def _decrypt(source, key, identity, size, receipt):
    nonce = source.read(12)
    if len(nonce) != 12:
        raise RuntimeError("physical archive changed")
    decryptor = Cipher(algorithms.AES(key), modes.GCM(nonce)).decryptor()
    decryptor.authenticate_additional_data(identity)
    digest = hashlib.sha256(nonce)
    remaining = size - VOLUME_OVERHEAD
    while remaining:
        chunk = source.read(min(BLOCK, remaining))
        if not chunk:
            raise RuntimeError("physical archive changed")
        remaining -= len(chunk)
        digest.update(chunk)
        yield decryptor.update(chunk)
    tag = source.read(17)
    if len(tag) != 16:
        raise RuntimeError("physical archive changed")
    digest.update(tag)
    if receipt is not None and (
        size != receipt["archive_bytes"] or digest.hexdigest() != receipt["sha256"]
    ):
        raise RuntimeError("physical archive changed")
    decryptor.finalize_with_tag(tag)


@contextmanager
def unseal(key, path, identity, receipt=None):
    # Do not expose provisional GCM plaintext to tar. The spool encrypts
    # every block with a fresh temporary key and exhausts _decrypt, including
    # the final tag and receipt checks, before it exposes a reader.
    with path.open("rb") as source:
        size = os.fstat(source.fileno()).st_size
        if not VOLUME_OVERHEAD < size <= LIMIT + VOLUME_OVERHEAD:
            raise ValueError("invalid sealed fixture size")
        chunks = _decrypt(source, key, identity, size, receipt)
        with encrypted_spool(path.parent, size - VOLUME_OVERHEAD, chunks) as reader:
            yield reader


def feed_archive(command, reader, timeout=90):
    deadline = time.monotonic() + timeout
    reader.seek(0)
    with subprocess.Popen(command, stdin=subprocess.PIPE, bufsize=0) as process:
        try:
            os.set_blocking(process.stdin.fileno(), False)
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdin, selectors.EVENT_WRITE)
                while chunk := reader.read(BLOCK):
                    pending = memoryview(chunk)
                    while pending:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0 or not selector.select(remaining):
                            raise subprocess.TimeoutExpired(command, timeout)
                        count = process.stdin.write(pending)
                        if count:
                            pending = pending[count:]
            process.stdin.close()
            if process.wait(timeout=max(0, deadline - time.monotonic())):
                raise RuntimeError("physical volume transfer failed")
        finally:
            if process.poll() is None:
                process.kill()


def capture_archive(command, timeout=90):
    # A timeout on wait alone cannot stop a blocked read from kubectl.
    deadline = time.monotonic() + timeout
    size = 0
    with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not selector.select(remaining):
                        raise subprocess.TimeoutExpired(command, timeout)
                    chunk = process.stdout.read1(min(BLOCK, LIMIT + 1 - size))
                    if not chunk:
                        break
                    size += len(chunk)
                    if size > LIMIT:
                        raise ValueError("physical fixture exceeds size limit")
                    yield chunk
            process.wait(timeout=max(0, deadline - time.monotonic()))
            if process.returncode:
                raise RuntimeError("physical volume capture failed")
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
        key = secrets.token_bytes(32)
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
            with closing(self.archive(node)) as chunks:
                size, digest, original = seal(key, path, chunks, identity)
            with unseal(key, path, identity) as verified:
                if hashlib.file_digest(verified, "sha256").digest() != original:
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
            with unseal(
                key,
                directory / str(node),
                binding(self.incarnation, node, self.claims[node]),
                item,
            ) as verified:
                for mode in ("-xzf", "-dzf"):
                    feed_archive(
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
                        verified,
                    )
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
        if self.placement() != self.groups:
            raise RuntimeError("restored catalog placement mismatch")
        for node in DATA:
            self.launch(node, 2)
        for node in DATA:
            self.connect(node)
            verified += self.verify_envelopes(node, self.stores(node))
            self.check_rows(node, local=True)
        self.check_bindings(volumes, "restored")
        restored = self.capture_data_checkpoints()
        before = len(self.docs)
        self.write(DATA[0])
        restored_writes = len(self.docs) - before
        if restored_writes != self.shards:
            raise RuntimeError("incomplete post-restore write")
        for node in DATA:
            self.check_rows(node, local=True)
        if self.placement() != self.groups:
            raise RuntimeError("placement changed after volume restore")
        self.check_bindings(volumes, "restored")
        report.update(
            audit="kind-volume-recovery",
            volumes=volumes,
            restored_envelopes=verified,
            post_restore_placement=self.observe_placement(),
            restored_checkpoints=restored,
            post_restore_checkpoints=self.capture_data_checkpoints(),
            post_restore_writes=restored_writes,
            writes=len(self.docs),
        )
        return report


def drill(kubeconfig, cluster, image, *, shards=1):
    """Replace all six synthetic PVCs from authenticated offline archives."""
    scenario = VolumeDrill(kubeconfig, cluster, image)
    scenario.shards = shards
    return scenario.execute()


if __name__ == "__main__":
    main(drill, data=True)
