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
from dataclasses import dataclass
from pathlib import Path

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from kind_encrypted_data import DATA, DataDrill
from kind_encrypted_voters import NODES, run, voter_scheduling
from recovery.kind_receipts import data_targets
from recovery.spool import BLOCK, encrypted_spool
from recovery.kind import (
    VOLUME_LIMIT as LIMIT,
    VOLUME_OVERHEAD,
    delete_resource,
    main,
    qualify_report,
    volume_binding,
    volume_capture_digest,
    volume_reopen,
    volume_restore_digest,
)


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
        out.flush()
        os.fsync(out.fileno())
    return size + VOLUME_OVERHEAD, digest.hexdigest(), original.digest()


def _decrypt(source, key, identity, size, receipt):
    nonce = source.read(12)
    if len(nonce) != 12:
        raise RuntimeError("physical archive changed")
    decryptor = Cipher(algorithms.AES(key), modes.GCM(nonce)).decryptor()
    decryptor.authenticate_additional_data(identity)
    digest = hashlib.sha256(nonce)
    remaining = size - VOLUME_OVERHEAD
    buffer = memoryview(bytearray(min(BLOCK, remaining)))
    while remaining:
        count = source.readinto(buffer[:remaining])
        if not count:
            raise RuntimeError("physical archive changed")
        remaining -= count
        digest.update(buffer[:count])
        yield decryptor.update(buffer[:count])
    tag = source.read(17)
    if len(tag) != 16:
        raise RuntimeError("physical archive changed")
    digest.update(tag)
    if receipt is not None and (
        size != receipt["archive_bytes"] or digest.hexdigest() != receipt["sha256"]
    ):
        raise RuntimeError("physical archive changed")
    decryptor.finalize_with_tag(tag)


def verify_capture(key, path, identity, receipt, expected_digest):
    # Only a local digest sees provisional bytes. Exhaust the decoder to
    # validate the receipt and GCM tag before accepting the stream. Restore
    # requires a rewindable, fully authenticated reader and uses unseal.
    observed = hashlib.sha256()
    with path.open("rb") as source:
        size = os.fstat(source.fileno()).st_size
        if size != receipt["archive_bytes"] or not (
            VOLUME_OVERHEAD < size <= LIMIT + VOLUME_OVERHEAD
        ):
            raise RuntimeError("physical archive changed")
        for chunk in _decrypt(source, key, identity, size, receipt):
            observed.update(chunk)
            del chunk  # Release the plaintext before decrypting the next block.
    if observed.digest() != expected_digest:
        raise RuntimeError("backup verification failed")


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


@dataclass(frozen=True)
class VolumeIdentity:
    voter: int
    claim_uid: str
    volume_uid: str
    path: str


class VolumeDrill(DataDrill):
    def __init__(self, kubeconfig, cluster, image):
        super().__init__(kubeconfig, cluster, image)
        self.volume_history: dict[str, VolumeIdentity] = {}

    def verify_backing_volumes(self, bindings):
        # Kubernetes can reuse a PV name. Require both directions of the
        # binding and preserve physical identities across source deletion.
        expected = {name: (node, uid) for node, (uid, name) in bindings.items()}
        rows = json.loads(
            run(self.base + ["get", "pv", *sorted(expected), "-o", "json"])
        )["items"]
        observed = {}
        for row in rows:
            meta, spec = row["metadata"], row["spec"]
            name = meta["name"]
            if name not in expected or name in observed:
                raise RuntimeError("unexpected voter volume")
            node, uid = expected[name]
            ref = spec.get("claimRef", {})
            if (
                meta.get("deletionTimestamp")
                or row["status"]["phase"] != "Bound"
                or spec.get("storageClassName") != "standard"
                or ref.get("kind") != "PersistentVolumeClaim"
                or ref.get("namespace") != self.namespace
                or ref.get("name") != f"voter-{node}"
                or ref.get("uid") != uid
                or not meta.get("uid")
            ):
                raise RuntimeError("unexpected voter volume claim binding")
            # The disposable kind cluster uses local-path storage. Reject
            # reused paths even when new PV and PVC objects were allocated.
            paths = [spec[k]["path"] for k in ("hostPath", "local") if k in spec]
            if len(paths) != 1 or not Path(paths[0]).is_absolute():
                raise RuntimeError("expected a local kind volume path")
            observed[name] = VolumeIdentity(
                node, uid, meta["uid"], os.path.normpath(paths[0])
            )
        if observed.keys() != expected.keys():
            raise RuntimeError("missing voter volume")
        for name, identity in observed.items():
            if self.volume_history.get(name, identity) != identity:
                raise RuntimeError("voter volume identity changed")
        history = self.volume_history | observed
        if len({item.volume_uid for item in history.values()}) != len(history) or len(
            {item.path for item in history.values()}
        ) != len(history):
            raise RuntimeError("reused backing volume")
        self.volume_history = history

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
        if any(
            item["metadata"].get("namespace") != self.namespace
            or item["spec"].get("storageClassName") != "standard"
            or item["status"]["phase"] != "Bound"
            for item in claims
        ):
            raise RuntimeError("expected bound standard voter claims")
        self.verify_backing_volumes(bindings)
        return bindings

    def check_bindings(self, evidence, phase):
        expected = {
            item["voter"]: (item[phase + "_uid"], item[phase + "_volume"])
            for item in evidence
        }
        if len(expected) != len(evidence) or self.bound_volumes() != expected:
            raise RuntimeError(f"{phase} volume bindings changed")
        # Reconcile the receipt itself with the physical PV and path just
        # observed, even when the PVC and PV names still agree.
        for item in evidence:
            observed = dict(item)
            self.record_backing_volume(observed, phase)
            if observed != item:
                raise RuntimeError(f"{phase} volume bindings changed")

    def record_backing_volume(self, item, phase):
        # Replay needs to distinguish a new PVC and PV name from a new
        # backing directory. Do not export host paths in the report.
        identity = self.volume_history[item[phase + "_volume"]]
        if (identity.voter, identity.claim_uid) != (
            item["voter"],
            item[phase + "_uid"],
        ):
            raise RuntimeError("volume receipt differs from observed binding")
        item[phase + "_volume_uid"] = identity.volume_uid
        item[phase + "_path_sha256"] = hashlib.sha256(
            os.fsencode(identity.path)
        ).hexdigest()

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

    def verify_copy_wals(self, report):
        # Both helper phases run with all voters stopped. A copy that has
        # selected a snapshot, or lost the last checked cut, must fail before
        # deleting the original claims or booting the replacement fleet.
        for node in DATA:
            pins = self.wal_pins[node]
            if pins.encoded() != report["post_recovery_checkpoints"][str(node)]:
                raise RuntimeError("physical copy differs from recovery checkpoints")
            targets = data_targets(
                node,
                self.incarnation.encode().hex(),
                self.applications,
                self.data_roots[node],
            )
            script = pins.stopped_guard(targets) + "\nkind_check_pins"
            run(self.kube + ["exec", f"copy-{node}", "--", "sh", "-ec", script])

    def replace_volumes(self, directory, report):
        # Verify every successor receipt before taking the fleet offline.
        qualify_report(report, self.binary, shards=self.shards)
        if report["audit"] != "kind-data-rotation" or self.claims != {
            row["voter"]: row["pvc_uid"] for row in report["rotation_restarts"]
        }:
            raise RuntimeError("volume sources differ from rotation")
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
            item = dict(voter=node, source_uid=uid, source_volume=volume)
            self.record_backing_volume(item, "source")
            identity = volume_binding(self.incarnation, report, item)
            path = directory / str(node)
            with closing(self.archive(node)) as chunks:
                size, digest, original = seal(key, path, chunks, identity)
            item.update(archive_bytes=size, sha256=digest)
            verify_capture(key, path, identity, item, original)
            item["capture_sha256"] = volume_capture_digest(identity, item)
            evidence.append(item)
        # Only these six synthetic claims in the drill's own namespace.
        # Recheck the complete set after the last capture and before deleting
        # even one claim. The API also checks the UID on each deletion.
        for item in evidence:
            path = directory / str(item["voter"])
            identity = volume_binding(self.incarnation, report, item)
            if item["capture_sha256"] != volume_capture_digest(identity, item):
                raise RuntimeError("physical archive binding changed")
            with path.open("rb") as source:
                if (
                    path.stat().st_size != item["archive_bytes"]
                    or hashlib.file_digest(source, "sha256").hexdigest()
                    != item["sha256"]
                ):
                    raise RuntimeError("physical archive changed")
        self.verify_copy_wals(report)
        run(self.kube + ["delete", "pod", *copies, "--wait=true"])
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
            self.record_backing_volume(item, "restored")
            if item["source_uid"] != self.claims[node]:
                raise RuntimeError("unexpected source PVC")
            with unseal(
                key,
                directory / str(node),
                volume_binding(self.incarnation, report, item),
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
        self.verify_copy_wals(report)
        run(self.kube + ["delete", "pod", *copies, "--wait=true"])
        self.check_bindings(evidence, "restored")
        return evidence

    def exercise(self):
        report = super().exercise()
        with tempfile.TemporaryDirectory() as directory:
            volumes = self.replace_volumes(Path(directory), report)
        reopened = {}

        def verify(node, targets):
            # verify_envelopes compares the complete find/sha256sum output,
            # including auth. Pin that exact checked set before the next pod.
            count = self.verify_envelopes(node, targets)
            auth = self.auth[node]["sha256"]
            receipt = volume_reopen(node, self.evidence, auth)
            if count != receipt["envelopes"] or node in reopened:
                raise RuntimeError("incomplete or duplicate volume reopen")
            reopened[node] = auth, receipt

        for node in NODES:
            self.launch(node, 2)
        for node in NODES:
            self.connect(node)
            verify(node, self.catalog_stores(node))
        self.check()
        if self.placement() != self.groups:
            raise RuntimeError("restored catalog placement mismatch")
        for node in DATA:
            self.launch(node, 2)
        for node in DATA:
            self.connect(node)
            verify(node, self.stores(node))
            self.check_rows(node, local=True)
        self.check_bindings(volumes, "restored")
        for item in volumes:
            item["restored_auth_sha256"], item["reopened"] = reopened.pop(item["voter"])
        if reopened:
            raise RuntimeError("missing restored volume")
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
            restored_envelopes=sum(row["reopened"]["envelopes"] for row in volumes),
            post_restore_placement=self.observe_placement(),
            restored_checkpoints=restored,
            post_restore_checkpoints=self.wait_for_write(restored),
            post_restore_writes=restored_writes,
            writes=len(self.docs),
        )
        self.check_bindings(volumes, "restored")
        for item in volumes:
            item["restore_sha256"] = volume_restore_digest(report, item)
        return report


def drill(kubeconfig, cluster, image, *, shards=1, expected_binary=None):
    """Replace all six synthetic PVCs from authenticated offline archives."""
    scenario = VolumeDrill(kubeconfig, cluster, image)
    scenario.binary = expected_binary
    scenario.shards = shards
    return scenario.execute()


if __name__ == "__main__":
    main(drill, data=True)
