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
import subprocess
from pathlib import Path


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
    protection = json.loads(verified.stdout)
    if (
        protection["format"] != "afe"
        or protection["size_bytes"] != size
        or protection["sha256"] != digest
    ):
        raise VerificationError(
            "authenticated archive differs from the retained inventory"
        )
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
    row = json.loads(found.stdout)
    if row.get("found") is not True or row.get("_id") != document_key:
        raise VerificationError("recovery document was not found")
    document = json.dumps(
        row["_source"], sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )
    if hashlib.sha256(document.encode("utf-8")).hexdigest() != document_sha256:
        raise VerificationError("restored document differs from the expected digest")
