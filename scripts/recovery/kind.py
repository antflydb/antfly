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

    Preserve the entire predecessor inventory separately. The second init
    container can restart after any additional prefix, including publication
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
        if i:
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
    prepare.append(first)
    return "\n".join(prepare), "\n".join(resume)


def rotation_evidence(before_log, after_log, node, targets):
    """Match independent init container logs to the expected key and owner."""

    def receipts(log):
        reports = [
            json.loads(line, object_pairs_hook=unique_fields)
            for line in log.splitlines()
            if line.startswith("{")
        ]
        if not targets or len(reports) != len(targets):
            raise ValueError("missing rotation reports")
        return reports

    original = receipts(before_log)
    replacement = receipts(after_log)
    result = []
    for (role, path, owner), old, new in zip(
        targets, original, replacement, strict=True
    ):
        for generation, row in enumerate((old, new), 1):
            dependency = EnvelopeDependency.read(
                row, "directory_key", owner=owner, required=True
            )
            if (
                row["format"] != "directory_key"
                or dependency.key_reference != f"{node}-{role}-{generation}"
                or not re.fullmatch("[0-9a-f]{32}", row["store_id"])
                or not isinstance(row.get("sha256"), str)
                or not re.fullmatch("[0-9a-f]{64}", row["sha256"])
            ):
                raise ValueError("invalid directory rotation receipt")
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


def binary_digest(value):
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("expected a lowercase SHA-256 binary digest")
    return value


def qualify_report(report, expected):
    """Require the observed pod binary to match the external build pin."""
    if report.get("status") != "verified":
        raise ValueError("incomplete kind recovery drill")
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
