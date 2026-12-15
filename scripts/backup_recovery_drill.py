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

"""Shared Antfly archive authentication and encrypted Lite recovery checks."""

import hashlib
import json
import os
import re
import subprocess
from pathlib import Path

from recovery.key_dependency import EnvelopeDependency, descriptor_fields
from verify_retained_backup_keys import (
    archive_ciphers,
    PLAIN_AFE_PAYLOADS,
    recovery_generation,
    unique_fields,
    valid_lite_recovery,
)


class VerificationError(Exception):
    pass


def recovery_cli(args, work):
    cli = Path(args.antfly).resolve()

    def antfly(*command):
        return subprocess.run(
            [str(cli), *map(str, command)],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            cwd=work,
            env={
                **os.environ,
                "TMPDIR": str(work),
                "TMP": str(work),
                "TEMP": str(work),
            },
            timeout=args.timeout_seconds,
            check=False,
        )

    return antfly


def verify_recovery_archive(antfly, archive, archive_keyring, size, digest):
    verified = antfly(
        "backup",
        "verify",
        "--input",
        archive,
        "--keyring",
        archive_keyring,
        "--max-input-bytes",
        size,
    )
    if verified.returncode:
        raise VerificationError("Antfly could not authenticate the retained archive")
    protection = json.loads(verified.stdout, object_pairs_hook=unique_fields)
    if (
        protection["format"] != "afe"
        or protection["size_bytes"] != size
        or protection["sha256"] != digest
    ):
        raise VerificationError(
            "authenticated archive differs from the retained inventory"
        )
    try:
        EnvelopeDependency.read(protection, "afe")
    except (ValueError, TypeError, KeyError) as exc:
        raise VerificationError("invalid authenticated archive dependency") from exc
    return protection


def restore_lite_document(
    antfly,
    archive,
    archive_keyring,
    destination,
    file_keyring,
    document_key,
    document_sha256,
):
    lite = ("lite", "--file-keyring", file_keyring)
    restored = antfly(
        *lite,
        "restore",
        archive,
        "--out",
        destination,
        "--keyring",
        archive_keyring,
    )
    if restored.returncode:
        raise VerificationError("Antfly could not restore the retained archive to Lite")
    if not antfly("lite", "status", destination).returncode:
        raise VerificationError(
            "restored Lite database opened without its file keyring"
        )
    found = antfly(*lite, "lookup", destination, "--key", document_key, "--readonly")
    if found.returncode:
        raise VerificationError("Antfly could not read the recovery document")
    row = json.loads(found.stdout, object_pairs_hook=unique_fields)
    if row.get("found") is not True or row.get("_id") != document_key:
        raise VerificationError("recovery document was not found")
    document = json.dumps(
        row["_source"], sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )
    if hashlib.sha256(document.encode("utf-8")).hexdigest() != document_sha256:
        raise VerificationError("restored document differs from the expected digest")


def inspect_destination(antfly, destination, file_keyring):
    # A point lookup alone exercises only the pages needed for the canary.
    # Reopen the closed file in a separate process for the full inventory.
    inspected = antfly(
        "--no-agent",
        "backup",
        "inspect",
        "--input",
        destination,
        "--file-keyring",
        file_keyring,
        "--staging-dir",
        destination.parent,
    )
    if inspected.returncode:
        raise VerificationError("Antfly could not inspect the recovered Lite file")
    report = json.loads(inspected.stdout, object_pairs_hook=unique_fields)
    source = report["source"]
    protection = source["file_protection"]
    proof = {
        "sha256": source["sha256"],
        "file_id": protection["file_id"],
        **descriptor_fields(protection),
        "envelope_cipher": protection.get("envelope_cipher"),
        "cipher": protection["cipher"],
        "wrapping_key_id": protection["wrapping_key_id"],
        "documents": report["inventory"]["documents"],
    }
    if (
        report["completeness"]["scan_complete"] is not True
        or source["format"] != "lite"
        or not valid_lite_recovery(proof)
    ):
        raise VerificationError("incomplete encrypted Lite recovery inventory")
    return proof


def lite_archive_evidence(protection):
    suites = archive_ciphers(protection)
    # Lite backups can be classified as "other" by the archive reader.
    # Require the actual encrypted Lite restore and known document read
    # below before attesting any such payload.
    if (
        protection.get("payload_format") not in PLAIN_AFE_PAYLOADS
        or suites is None
        or not isinstance(protection.get("wrapping_key_id"), str)
        or not protection["wrapping_key_id"].strip()
        or not isinstance(protection.get("stream_id"), str)
        or not re.fullmatch("[0-9a-f]{32}", protection["stream_id"])
        or type(protection["size_bytes"]) is not int
    ):
        raise VerificationError("expected an authenticated plain AFE archive")
    return {
        "sha256": protection["sha256"],
        "size_bytes": protection["size_bytes"],
        **suites,
        **descriptor_fields(protection),
        "stream_id": protection["stream_id"],
        "payload_format": protection["payload_format"],
        "wrapping_key_id": protection["wrapping_key_id"],
    }


def recovery_keyrings(archive, destination):
    # Observe both configured mounts and targets across symlink rotations.
    paths = [Path(archive).absolute(), Path(destination).absolute()]
    observed = [recovery_generation(path) for path in paths]
    source, target = [path.resolve(strict=True) for path in paths]
    if source.samefile(target):
        raise VerificationError(
            "archive and destination require separate keyring files"
        )
    observed.extend((recovery_generation(source), recovery_generation(target)))
    return source, target, observed
