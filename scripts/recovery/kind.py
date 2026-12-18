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

"""Run a local drill using only the kubeconfig issued by the named kind cluster."""

import argparse
import json
import re
import shlex
import subprocess
import tempfile
from pathlib import Path

from recovery.key_dependency import EnvelopeDependency
from verify_retained_backup_keys import audit_timestamp, unique_fields


def rotation_scripts(cli, targets, *, require_marker):
    """Exercise a process boundary after the first durable envelope change.

    Preserve the entire predecessor inventory separately. The replacement
    pod can resume after any additional prefix, including publication
    of an envelope before the command returns its receipt.
    """
    if not targets:
        raise ValueError("empty rotation")
    prepare = ["set -eu"]
    resume = ["set -eu"]
    for i, (role, suffix, owner) in enumerate(targets):
        path = "/disk/replicas/" + suffix
        before, after = "/old/" + role, "/current/" + role
        verify = [
            cli,
            "storage",
            "verify-directory-key",
            path + "/directory.key",
            owner,
        ]
        old = shlex.join([*verify, before])
        new = shlex.join([*verify, after])
        rewrap = (
            shlex.join(
                [cli, "storage", "rewrap-directory-primary", path, owner, before, after]
            )
            + " >/dev/null"
        )
        if require_marker:
            marker = shlex.join(["test", "-f", path + "/wal.protection"])
            prepare.append(marker)
            resume.append(marker)
        prepare.append(old)
        if i == 0:
            first = rewrap
        resume.append(shlex.join(["test", "-s", before]))
        rejected = [
            'test "$?" -eq 1',
            """case "$rejection" in *'(error.Unavailable)'*) ;; *) exit 43 ;; esac""",
        ]
        # Never treat a missing keyring, an I/O error or a damaged
        # envelope as evidence that the operation already finished.
        resume.extend(
            [
                f"if rejection=$({old} 2>&1); then",
                rewrap,
                "else",
                *rejected,
                "fi",
            ]
        )
        resume.extend(
            [
                f"if rejection=$({old} 2>&1); then exit 42; else",
                *rejected,
                "fi",
                new,
            ]
        )
    return "\n".join(prepare), "set -eu\n" + first, "\n".join(resume)


def rotation_inventory(log, node, targets, generation):
    """Check receipt bindings before discarding the pod that emitted them."""
    reports = [
        json.loads(line, object_pairs_hook=unique_fields)
        for line in log.splitlines()
        if line.startswith("{")
    ]
    if not targets or len(reports) != len(targets):
        raise ValueError("missing rotation reports")
    seen = set()
    for (role, _, owner), row in zip(targets, reports, strict=True):
        dependency = EnvelopeDependency.read(
            row, "directory_key", owner=owner, required=True
        )
        if (
            row["format"] != "directory_key"
            or dependency.key_reference != f"{node}-{role}-{generation}"
            or not isinstance(row.get("store_id"), str)
            or not re.fullmatch("[0-9a-f]{32}", row["store_id"])
            or row["store_id"] in seen
            or not isinstance(row.get("sha256"), str)
            or not re.fullmatch("[0-9a-f]{64}", row["sha256"])
        ):
            raise ValueError("invalid directory rotation receipt")
        seen.add(row["store_id"])
    return reports


def rotation_evidence(before_log, after_log, node, targets):
    """Match independent pod logs to the expected key and owner."""
    original = rotation_inventory(before_log, node, targets, 1)
    replacement = rotation_inventory(after_log, node, targets, 2)
    result = []
    for (_, path, _), old, new in zip(targets, original, replacement, strict=True):
        if old["sha256"] == new["sha256"] or any(
            old[k] != new[k]
            for k in ("store_id", "index_format", "required_wal_cipher")
        ):
            raise ValueError("directory rotation did not preserve enrollment")
        result.append(
            dict(
                voter=node,
                store=path,
                store_id=new["store_id"],
                envelope_sha256=new["sha256"],
                wrapping_key_id=new["wrapping_key_id"],
                old_key_rejected=True,
                key_dependency=new["key_dependency"],
            )
        )
    return result


def verify_restarts(report, voters):
    """Bind every interrupted rotation to the subsequent fleet observation."""
    restarts = report.get("rotation_restarts", [])
    checks = report.get("rolling_checks", [])
    if len(restarts) != len(voters) or len(checks) != len(voters):
        raise ValueError("incomplete restart inventory")
    pods = set()
    bindings = set()
    claims = {}
    for restart, check in zip(restarts, checks, strict=True):
        voter = restart["voter"]
        if (
            type(voter) is not int
            or voter not in voters
            or voter in claims
            or type(check["voter"]) is not int
            or voter != check["voter"]
        ):
            raise ValueError("unexpected restarted voter")
        claim = restart["pvc_uid"]
        if not isinstance(claim, str) or not claim or claim in claims.values():
            raise ValueError("invalid restart PVC inventory")
        claims[voter] = claim
        binding = restart.get("checkpoint_sha256")
        if (
            not isinstance(binding, str)
            or not re.fullmatch("[0-9a-f]{64}", binding)
            or binding in bindings
        ):
            raise ValueError("invalid rotation checkpoint binding")
        bindings.add(binding)
        for field in ("inventory_pod_uid", "interrupted_pod_uid", "resumed_pod_uid"):
            uid = restart[field]
            if not isinstance(uid, str) or not uid or uid in pods:
                raise ValueError("invalid restart pod UID")
            pods.add(uid)
    # JSON serialization converts the integer voter keys to strings.
    expected = {str(k): v for k, v in claims.items()}
    for check in checks:
        observed = check["pvc_uids"]
        if (
            len(observed) != len(expected)
            or {str(k): v for k, v in observed.items()} != expected
        ):
            raise ValueError("restart PVC inventory changed")


def binary_digest(value):
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("expected a lowercase SHA-256 binary digest")
    return value


def qualify_report(report, expected):
    """Require the observed pod binary to match the external build pin."""
    if report.get("status") != "verified":
        raise ValueError("incomplete kind recovery drill")
    audit = report.get("audit")
    if audit == "kind-catalog-rotation":
        verify_restarts(report, range(1, 4))
    elif audit in ("kind-data-rotation", "kind-volume-recovery"):
        verify_restarts(report, range(1, 7))
    observed = binary_digest(report.get("binary_sha256"))
    if expected is not None and observed != binary_digest(expected):
        raise ValueError("kind recovery ran against a different Antfly binary")


def main(drill):
    parser = argparse.ArgumentParser(description=drill.__doc__)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument(
        "--binary-sha256",
        type=binary_digest,
        help="reject evidence unless the pod binary matches the candidate build",
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        config = Path(directory) / "config"
        with config.open("x") as file:
            subprocess.run(
                ["kind", "get", "kubeconfig", "--name", args.cluster],
                stdout=file,
                check=True,
                timeout=30,
            )
        started = audit_timestamp()
        report = drill(config, args.cluster, args.image)
        qualify_report(report, args.binary_sha256)
        report.update(
            started_at=started, completed_at=audit_timestamp(), environment="kind"
        )
        print(json.dumps(report, sort_keys=True))
