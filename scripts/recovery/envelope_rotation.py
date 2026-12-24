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

"""Shared offline envelope checks for metadata and data replicas."""

import hashlib
import json
from pathlib import Path
import re
import stat
import subprocess

from .authority import read_bytes
from .drills import verify_denial_diagnostic
from .evidence import file_generation, unique_fields
from .key_dependency import EnvelopeDependency, valid_name


class InvalidRotation(ValueError):
    """Diagnostics safe for operator logs."""


def require(test, message):
    if not test:
        raise InvalidRotation(message)


def read_ring(path, pins, *, historical=False):
    info = path.lstat()
    require(
        stat.S_ISREG(info.st_mode)
        and not info.st_mode & 0o077
        and info.st_size <= 65536,
        "expected a private local keyring",
    )
    pins[path] = file_generation(info)
    raw = read_bytes(((path, pins[path]),), limit=65536)
    ring = json.loads(raw, object_pairs_hook=unique_fields)
    entries = ring["keys"]
    active = ring["active"]
    require(
        isinstance(entries, list) and entries and (historical or len(entries) == 1),
        "expected one active local key for live rotation",
    )
    keys = {}
    for entry in entries:
        key_id = entry["id"]
        require(
            valid_name(key_id)
            and key_id not in keys
            and re.fullmatch("[0-9a-fA-F]{64}", entry["key"]),
            "invalid or repeated local key",
        )
        keys[key_id] = bytes.fromhex(entry["key"])
    require(
        valid_name(active) and active in keys and len(set(keys.values())) == len(keys),
        "invalid active key or repeated key material",
    )
    pin = dict(id=active, sha256=hashlib.sha256(raw).hexdigest())
    if len(keys) > 1:
        pin["ids"] = sorted(keys)
    return pin, keys


def verification_command(binary, path, owner, keyring):
    return [
        binary,
        "storage",
        "verify-directory-key",
        Path(path) / "directory.key",
        owner,
        keyring,
    ]


def rewrap_command(binary, path, owner, current, successor):
    return [
        binary,
        "storage",
        "rewrap-directory-primary",
        path,
        owner,
        current,
        successor,
    ]


def verify(binary, path, owner, keyring, allowed_ids):
    result = subprocess.run(
        verification_command(binary, path, owner, keyring),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=30,
        check=True,
    )
    row = json.loads(result.stdout, object_pairs_hook=unique_fields)
    receipt = EnvelopeDependency.directory_receipt(row, owner=owner, path=path)
    require(receipt.key_reference in allowed_ids, "unexpected wrapping key")
    return row


def verified_successor(binary, path, owner, current, successor, old, new, before):
    row = verify(binary, path, owner, successor, (new["id"],))
    EnvelopeDependency.directory_rotation(
        before,
        row,
        owner=owner,
        path=path,
        predecessor=old["id"],
        successor=new["id"],
    )
    denied = subprocess.run(
        verification_command(binary, path, owner, current),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=30,
        check=False,
    )
    require(denied.returncode == 1, "predecessor rejection unverified")
    verify_denial_diagnostic(denied.stdout, denied.stderr, "storage", "Unavailable")
    return row


def rewrap(binary, path, owner, current, successor):
    subprocess.run(
        rewrap_command(binary, path, owner, current, successor),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=60,
        check=True,
    )
