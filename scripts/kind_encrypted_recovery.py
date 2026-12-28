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

"""Run a disposable cold backup, rekey and PVC recovery drill in a local kind cluster."""

import json
import secrets
import subprocess
import time
from pathlib import Path

from recovery.drills import (
    document_digest,
    inspect_destination,
    lite_archive_evidence,
    lite_restore_evidence,
    verify_lite_document,
    verify_denial_diagnostic,
)
from recovery.evidence import unique_fields
from recovery.key_dependency import EnvelopeDependency
from recovery.kind import LITE_REJECTIONS, binary_digest, main


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def drill(kubeconfig, cluster, image, *, expected_binary=None):
    """Time AES-256-GCM rekey through archive verification and a cold PVC restore."""
    cli = "/usr/local/bin/antfly"
    namespace = "antfly-cold-" + secrets.token_hex(6)
    kube = ["kubectl", "--kubeconfig", str(kubeconfig), "--context", "kind-" + cluster]

    def kubectl(*args, data=None):
        # Never echo input. Secret manifests and synthetic data travel over stdin.
        return subprocess.run(
            [*kube, *args],
            input=data,
            text=True,
            check=True,
            stdout=subprocess.PIPE,
            timeout=210,
        ).stdout

    def create(kind, name, **spec):
        manifest = dict(
            apiVersion="v1",
            kind=kind,
            metadata=dict(name=name, namespace=namespace),
            **spec,
        )
        kubectl("create", "-f", "-", data=json.dumps(manifest))

    def checksum(output, path):
        fields = output.split()
        require(len(fields) == 2 and fields[1] == path, "unexpected checksum output")
        return binary_digest(fields[0])

    def mounted_file(role, path):
        # sha256sum follows symlinks. Require the private regular file that
        # the local recovery drill expects, including on the receiving pod.
        lines = kubectl(
            "exec",
            role,
            "--",
            "sh",
            "-ec",
            'test -f "$1"; test ! -L "$1"; stat -c "%h %s" "$1"; sha256sum "$1"',
            "sh",
            path,
        ).splitlines()
        require(len(lines) == 2, "invalid mounted file evidence")
        links, _, size = lines[0].partition(" ")
        require(
            links == "1" and size.isascii() and size.isdigit() and int(size) > 0,
            "expected a private nonempty mounted file",
        )
        return checksum(lines[1], path), int(size)

    def start(role, claims, keys):
        volumes = [dict(name="scratch", emptyDir=dict(medium="Memory"))]
        mounts = [dict(name="scratch", mountPath="/scratch")]
        for name, readonly in claims.items():
            volumes.append(
                dict(
                    name=name,
                    persistentVolumeClaim=dict(claimName=name, readOnly=readonly),
                )
            )
            mounts.append(dict(name=name, mountPath="/" + name, readOnly=readonly))
        for name in keys:
            volumes.append(
                dict(name=name, secret=dict(secretName=name, defaultMode=0o400))
            )
            mounts.append(dict(name=name, mountPath="/keys/" + name, readOnly=True))
        create(
            "Pod",
            role,
            spec=dict(
                automountServiceAccountToken=False,
                restartPolicy="Never",
                terminationGracePeriodSeconds=1,
                containers=[
                    dict(
                        name="cli",
                        image=image,
                        imagePullPolicy="Never",
                        command=["sleep", "infinity"],
                        workingDir="/scratch",
                        volumeMounts=mounts,
                    )
                ],
                volumes=volumes,
            ),
        )
        kubectl("wait", "--for=condition=Ready", "pod/" + role, "--timeout=150s")
        return checksum(kubectl("exec", role, "--", "sha256sum", cli), cli)

    def run(role, *args):
        return kubectl("exec", role, "--", cli, *args)

    def unpublished(role, path):
        # A dangling symlink is a published directory entry too.
        check = 'test ! -e "$1"; test ! -L "$1"'
        kubectl("exec", role, "--", "sh", "-ec", check, "sh", path)

    rejections = {}

    def denied(role, control, *args):
        # kubectl must succeed independently. Only an Antfly exit code of
        # one with the expected diagnostic counts as a negative control.
        result = subprocess.run(
            [
                *kube,
                "exec",
                role,
                "--",
                "sh",
                "-ec",
                'if "$@"; then exit 1; else test "$?" -eq 1; fi',
                "sh",
                cli,
                *args,
            ],
            capture_output=True,
            check=True,
            timeout=210,
        )
        reason = LITE_REJECTIONS[control]
        verify_denial_diagnostic(
            result.stdout, result.stderr, "lite" if args[0] == "lite" else "cli", reason
        )
        rejections[control] = reason

    def key(name):
        return "/keys/" + name + "/ring"

    def verify(role, file, ring):
        result = json.loads(
            run(
                role,
                "--no-agent",
                "backup",
                "verify",
                "--input",
                file,
                "--keyring",
                key(ring),
            ),
            object_pairs_hook=unique_fields,
        )
        EnvelopeDependency.read(result, "afe", required=True)
        require(
            result["format"] == "afe"
            and result["wrapping_key_id"] == ring
            and type(result["payload_bytes"]) is int
            and result["payload_bytes"] > 0,
            "invalid archive protection",
        )
        require(
            (result["sha256"], result["size_bytes"]) == mounted_file(role, file)
            and result["payload_bytes"] < result["size_bytes"],
            "archive digest or size mismatch",
        )
        return lite_archive_evidence(result), result["payload_bytes"]

    kubectl("create", "namespace", namespace)
    kube.extend(["--namespace", namespace])
    try:
        for name in ("writer", "original", "replacement", "destination"):
            ring = dict(active=name, keys=[dict(id=name, key=secrets.token_hex(32))])
            create("Secret", name, stringData={"ring": json.dumps(ring)})
        for name in ("vault", "recovered"):
            create(
                "PersistentVolumeClaim",
                name,
                spec=dict(
                    storageClassName="standard",
                    accessModes=["ReadWriteOnce"],
                    resources=dict(requests=dict(storage="1Gi")),
                ),
            )
        binary = start("exporter", {"vault": False}, ["writer", "original"])
        require(expected_binary is None or binary == expected_binary, "binary changed")
        marker = secrets.token_hex(32)
        kubectl(
            "exec",
            "-i",
            "exporter",
            "--",
            "sh",
            "-ec",
            "cat >batch.json",
            data=json.dumps({"inserts": {"record": {"value": marker}}}),
        )
        source = ("lite", "--file-keyring", key("writer"))
        original = "/vault/original.afe"
        rotated = "/vault/new.afe"
        target = "/recovered/database.aflite"
        run("exporter", *source, "init", "db.aflite")
        run("exporter", *source, "batch", "db.aflite", "--file", "batch.json")
        run(
            "exporter",
            *source,
            "backup",
            "db.aflite",
            "--out",
            original,
            "--keyring",
            key("original"),
        )
        before, payload_bytes = verify("exporter", original, "original")
        kubectl("delete", "pod", "exporter", "--wait=true")
        kubectl("delete", "secret", "writer")
        require(
            start("rotate", {"vault": False}, ["original", "replacement"]) == binary,
            "binary changed",
        )
        rekey = (
            "--no-agent",
            "backup",
            "rekey",
            "--input",
            original,
            "--out",
            rotated,
            "--keyring",
            key("original"),
            "--new-keyring",
            key("replacement"),
        )
        for control, options in (
            ("wrong_rekey_pin", ("--source-sha256", "0" * 64)),
            (
                "unsupported_rekey_cipher",
                ("--source-sha256", before["sha256"], "--cipher", "unsupported"),
            ),
        ):
            denied("rotate", control, *rekey, *options)
            unpublished("rotate", rotated)

        # Both intervals start at the first valid rekey. The second includes
        # credential removal, pod replacement, negative controls and cold reads.
        rekey_started = time.monotonic()
        run("rotate", *rekey, "--source-sha256", before["sha256"])
        after, rotated_bytes = verify("rotate", rotated, "replacement")
        require(rotated_bytes == payload_bytes, "rekey changed payload size")
        require(
            before["stream_id"] != after["stream_id"]
            and before["sha256"] != after["sha256"],
            "expected a new data key stream",
        )
        archive_elapsed = time.monotonic() - rekey_started
        denied(
            "rotate",
            "old_key_on_successor",
            "--no-agent",
            "backup",
            "verify",
            "--input",
            rotated,
            "--keyring",
            key("original"),
        )
        kubectl("delete", "pod", "rotate", "--wait=true")
        kubectl("delete", "secret", "original")
        require(
            start(
                "restore",
                {"vault": True, "recovered": False},
                ["replacement", "destination"],
            )
            == binary,
            "binary changed",
        )
        require(
            verify("restore", rotated, "replacement") == (after, payload_bytes),
            "archive replaced",
        )
        # The retiring key is gone. An unrelated archive rejected by the new
        # key would otherwise satisfy the original's denial check.
        require(
            mounted_file("restore", original)
            == (before["sha256"], before["size_bytes"]),
            "original archive replaced",
        )
        dest = ("lite", "--file-keyring", key("destination"))
        kubectl("exec", "restore", "--", "mkdir", "staging")

        def restore_args(archive):
            return (
                *dest,
                "restore",
                archive,
                "--out",
                target,
                "--keyring",
                key("replacement"),
                "--staging-dir",
                "staging",
            )

        # The original wrapping key is gone. Also try a torn copy of the
        # successor stream before publishing to the same destination.
        kubectl(
            "exec",
            "restore",
            "--",
            "sh",
            "-ec",
            'head -c -1 "$1" > torn.afe',
            "sh",
            rotated,
        )
        for invalid, control, flags in (
            (original, "new_key_on_original", ()),
            ("torn.afe", "torn_successor", ()),
            (rotated, "stale_restore_pin", ("--source-sha256", before["sha256"])),
        ):
            denied("restore", control, *restore_args(invalid), *flags)
            unpublished("restore", target)
            require(
                not kubectl("exec", "restore", "--", "ls", "-A", "staging"),
                "failed restore left staged content",
            )
        run("restore", *restore_args(rotated), "--source-sha256", after["sha256"])
        # Pin the published file before negative tests and the pod handoff.
        # The cold scan must certify these bytes, even if the row copied over.
        published = mounted_file("restore", target)
        restored_sha256 = published[0]
        kubectl("exec", "restore", "--", "rmdir", "staging")
        denied(
            "restore",
            "archive_key_on_destination",
            "lite",
            "--file-keyring",
            key("replacement"),
            "status",
            target,
        )
        kubectl("delete", "pod", "restore", "--wait=true")
        kubectl("delete", "secret", "replacement")
        require(
            start("reader", {"recovered": False}, ["destination"]) == binary,
            "binary changed",
        )
        require(mounted_file("reader", target) == published, "destination replaced")
        denied("reader", "no_destination_key", "lite", "status", target)
        digest = document_digest({"value": marker})
        probe = verify_lite_document(
            run("reader", *dest, "lookup", target, "--key", "record", "--readonly"),
            "record",
            digest,
        )

        def inspect(*args):
            return subprocess.run(
                [*kube, "exec", "reader", "--", cli, *args],
                capture_output=True,
                timeout=120,
            )

        protection = inspect_destination(inspect, Path(target), key("destination"))
        require(
            protection["wrapping_key_id"] == "destination"
            and protection["documents"] == 1,
            "unexpected destination inventory",
        )
        require(
            protection["sha256"] == restored_sha256
            and mounted_file("reader", target) == published,
            "destination replaced",
        )
        recovery_elapsed = time.monotonic() - rekey_started
        return dict(
            archive=after,
            lite_restore=lite_restore_evidence(protection, probe),
            file_protection=protection,
            audit="kind-lite-recovery",
            original_archive=before,
            rekey_to_verified_archive_seconds=archive_elapsed,
            rekey_to_verified_restore_seconds=recovery_elapsed,
            rejections=rejections,
            status="verified",
            binary_sha256=binary,
            archive_sha256=after["sha256"],
            restored_sha256=restored_sha256,
            document_sha256=digest,
        )
    finally:
        del kube[-2:]  # Namespace deletion is cluster scoped.
        kubectl("delete", "namespace", namespace, "--wait=true", "--timeout=180s")


if __name__ == "__main__":
    main(drill)
