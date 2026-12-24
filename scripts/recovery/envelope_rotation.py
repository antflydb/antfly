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
import os
from pathlib import Path
import re
import stat
import subprocess

from .authority import read_bytes
from .drills import verify_denial_diagnostic
from .evidence import file_generation, unique_fields, pin_inventory_file
from .generations import recovery_generation
from .index_controls import WAL_CONTROLS, WAL_RECEIPTS, wal_store
from .native import verify_directory_control
from .quepaxa import metadata_role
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


def storage_controls(path, pins, *, require_logged=False, metadata=False):
    marker_path = path / "wal.protection"
    try:
        pins[marker_path] = recovery_generation(marker_path)[1]
    except FileNotFoundError:
        raise InvalidRotation("missing active WAL enrollment") from None
    require(pins[marker_path][2] == 64, "missing active WAL enrollment")
    # The authenticated mode is invariant under rewrap. A missing index can
    # select the UNLOGGED verifier but cannot establish the mode on its own.
    wal = path / "wal"
    try:
        info = wal.lstat()
    except FileNotFoundError:
        pins[wal] = None
        logged = False
    else:
        require(stat.S_ISDIR(info.st_mode), "invalid WAL directory")
        pins[wal] = file_generation(info)
        with os.scandir(wal) as entries:
            logged = next(entries, None) is not None
    if not logged:
        require(not require_logged, "missing required WAL")
        pins[path / "wal.log"] = None
    marker = "wal_protection" if logged else "unlogged_protection"
    controls = {marker: path / "wal.protection"}
    if logged:
        current = wal / "index"
        try:
            pins[current] = recovery_generation(current)[1]
        except FileNotFoundError:
            raise InvalidRotation("unexpected WAL without current index") from None
        require(
            pins[current][2] == WAL_RECEIPTS["wal_current"][1],
            "invalid current WAL control",
        )
        controls["wal_current"] = current
        if metadata:
            for name, spec in WAL_CONTROLS.items():
                source = wal / name
                if source == current:
                    continue
                try:
                    pins[source] = recovery_generation(source)[1]
                except FileNotFoundError:
                    continue
                require(spec is not None, "unexpected plaintext WAL seek list")
                kind, size = spec
                require(pins[source][2] == size, "invalid metadata WAL control")
                controls[kind] = source
    return {
        kind: (source, pin_inventory_file(source, pins[source], {})[1])
        for kind, source in controls.items()
    }


def authenticate_controls(binary, path, owner, ring, envelope_digest, controls):
    for kind, (source, digest) in controls.items():
        verify_directory_control(
            binary,
            source,
            path / "directory.key",
            owner,
            ring,
            kind,
            digest,
            envelope_digest,
        )


def inspect_rotation(
    binary,
    path,
    owner,
    generation,
    controls,
    current,
    successor,
    old,
    new,
    before,
    *,
    after_write=False,
):
    """Recover progress from an authenticated predecessor or successor on disk."""
    _, digest = pin_inventory_file(path / "directory.key", generation, {})
    pending = before is None or before["sha256"] == digest
    if pending:
        require(not after_write, "rewrap left predecessor in place")
        ring = current
        row = verify(binary, path, owner, current, (old["id"],))
        require(before is None or row == before, "predecessor receipt changed")
    else:
        ring = successor
        row = verified_successor(
            binary, path, owner, current, successor, old, new, before
        )
    require(row["sha256"] == digest, "directory receipt differs from disk")
    authenticate_controls(binary, path, owner, ring, digest, controls)
    return row, pending


def control_inventory(envelope, controls):
    """Keep each authenticated control linked to its physical wrapping envelope."""
    directory = Path(envelope["path"]).parent
    for kind, (source, digest) in controls.items():
        yield dict(
            ref=envelope["ref"] + "/" + str(source.relative_to(directory)),
            format="directory_manifest_artifact",
            path=str(source),
            sha256=digest,
            owner=envelope["owner"],
            recovery_profile=envelope["recovery_profile"],
            envelope=envelope["path"],
            envelope_sha256=envelope["sha256"],
            kind=kind,
            manifest_id=0,
            sequence=0,
        )


def check_store_controls(store, kind, key, members, receipts, *, metadata=False):
    if kind not in ("wal_protection", "unlogged_protection"):
        raise ValueError("invalid voter storage mode")
    expected = {store / "wal.protection": kind}
    if kind == "wal_protection":
        expected[store / "wal/index"] = "wal_current"
        if metadata:
            for name, spec in WAL_CONTROLS.items():
                path = store / "wal" / name
                if path in members:
                    require(spec is not None, "unexpected plaintext WAL seek list")
                    expected[path] = spec[0]
    elif store.name == "api-transaction-sessions" or store / "wal/index" in members:
        raise ValueError("unexpected unlogged voter store")
    for path, control in expected.items():
        if path not in members:
            raise ValueError("missing voter WAL control")
        item = members[path]
        row = receipts[item["ref"]]
        if (
            item["format"] != "directory_manifest_artifact"
            or row.get("status") == "unverified"
            or item["kind"] != control
            or "lsm_scope" in item
            or item["envelope"] != key["path"]
            or item["envelope_sha256"] != key["sha256"]
            or item["owner"] != key["owner"]
            or row["object_id"] != receipts[key["ref"]]["object_id"]
            or row["wrapping_key_id"] != receipts[key["ref"]]["wrapping_key_id"]
            or item.get("recovery_profile") != key.get("recovery_profile")
        ):
            raise ValueError("voter control differs from approved store")
    return members[store / "wal.protection"]["sha256"]


def check_metadata_controls(base, items, receipts, *, generations=None):
    """Require an authenticated marker and WAL head for each covered metadata key."""
    keys = [
        item
        for item in items
        if item["format"] == "directory_key"
        and metadata_role(item["owner"]) is not None
    ]
    if not keys:
        return []
    stores = {Path(os.path.abspath(base / key["path"])).parent for key in keys}
    controls = {}
    for item in items:
        if (
            item["format"] != "directory_manifest_artifact"
            or item["kind"] not in WAL_RECEIPTS
        ):
            continue
        path = Path(os.path.abspath(base / item["path"]))
        store = wal_store(path, item["kind"])
        if store not in stores:
            continue
        if path in controls:
            raise ValueError("duplicate metadata WAL control")
        controls[path] = item
    for key in keys:
        store = Path(os.path.abspath(base / key["path"])).parent
        check_store_controls(
            store, "wal_protection", key, controls, receipts, metadata=True
        )
        if generations is not None:
            for name in WAL_CONTROLS:
                path = store / "wal" / name
                if (path in generations) != (path in controls):
                    raise ValueError("metadata WAL controls differ from disk")
    if generations is not None:
        for path, item in controls.items():
            if pin_inventory_file(path, generations[path], {})[1] != item["sha256"]:
                raise ValueError("metadata WAL control changed")
    return sorted(item["ref"] for item in controls.values())
