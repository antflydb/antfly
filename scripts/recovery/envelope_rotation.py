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
from .checkpoint_archive import checkpoint_archive_dependencies
from .drills import verify_denial_diagnostic
from .evidence import (
    check_catalog_generation,
    file_generation,
    mutable_table_primary,
    unique_fields,
    pin_inventory_file,
)
from .generations import recovery_generation
from .index_controls import WAL_CONTROLS, WAL_RECEIPTS, wal_store
from .managed_generations import JOURNAL_LOCKS, require_idle
from .native import run_command, verify_directory_control
from .staging import sync_directory
from .quepaxa import (
    CATALOG_GROUP,
    CATALOG_STORES,
    catalog_directory,
    catalog_snapshot_owner,
    metadata_role,
    parse_consensus_owner,
)
from .replica_directories import (
    ISSUER_JOBS,
    STANDALONE_METADATA_OWNER,
    WORKFLOW_ROLES,
    managed_wal_path,
    raft_catalog_location,
    replica_wal_path,
    voter_walk_root,
)
from .key_dependency import (
    DIRECTORY_POLICY_FIELDS,
    EnvelopeDependency,
    quepaxa_generation,
    valid_name,
    valid_nonempty_pin,
)


def keyring_ids(ring, fingerprints, *, retained=False):
    if (
        not isinstance(ring, dict)
        or not valid_name(ring.get("id"))
        or not valid_nonempty_pin(ring.get("sha256"))
    ):
        raise ValueError("invalid rotation keyring pin")
    if retained and ring.keys() == {"id", "sha256", "ids"}:
        ids = ring["ids"]
        if (
            not isinstance(ids, list)
            or len(ids) < 2
            or any(not valid_name(key) for key in ids)
            or sorted(set(ids)) != ids
            or ring["id"] not in ids
        ):
            raise ValueError("invalid retained keyring identities")
    elif ring.keys() == {"id", "sha256"}:
        ids = [ring["id"]]
    else:
        raise ValueError("invalid rotation keyring fields")
    # A file reused by another voter must describe the same active key
    # and complete set of identities everywhere in this fleet scope.
    if fingerprints.setdefault(ring["sha256"], ring) != ring:
        raise ValueError("inconsistent rotation keyring pin")
    return frozenset(ids)


def audit_envelope(key, row, owner, receipt, reference):
    if (
        key["format"] != "directory_key"
        or row.get("ref") != key["ref"]
        or row.get("expected_sha256", key["sha256"]) != key["sha256"]
        or (
            "status" in row
            and row["status"]
            not in (
                "verified",
                "verified_other_key",
                "requires_key",
                "uses_retiring_archive_cipher",
            )
        )
        or key["owner"] != owner
        or key["sha256"] != receipt["sha256"]
        or row["object_id"] != receipt["store_id"]
        or row["wrapping_key_id"] != reference
        or row["key_dependency"] != receipt["key_dependency"]
        or (
            any(field in row for field in DIRECTORY_POLICY_FIELDS)
            and any(
                row.get(field) != receipt[field] for field in DIRECTORY_POLICY_FIELDS
            )
        )
    ):
        raise ValueError("voter rotation differs from audited envelope")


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


def raft_snapshot_command(
    binary, path, item, keyring, transfer, limit, *, successor=None
):
    """Keep nested transfer verification identical during rotation and retirement."""
    require(
        ("transfer_scope" in item) == (transfer is not None),
        "incomplete transfer identity",
    )
    require(
        successor is None or transfer is not None,
        "rotation requires transfer verification",
    )
    command = [
        binary,
        "storage",
        "verify-raft-snapshot" if successor is None else "rewrap-raft-snapshot",
        path,
        item["owner"],
        keyring,
    ]
    if successor is not None:
        command.append(successor)
    command.extend((str(item["index"]), str(item["term"])))
    if transfer is not None:
        command.extend(
            ("--transfer-keyring", transfer, "--transfer-scope", item["transfer_scope"])
        )
    if limit is not None:
        command.extend(("--max-input-bytes", str(limit)))
    return command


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


def verify(
    binary, path, owner, keyring, allowed_ids, *, deadline=None, memory_bytes=None
):
    result = run_command(
        verification_command(binary, path, owner, keyring),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL if memory_bytes is not None else subprocess.PIPE,
        deadline=deadline,
        memory_bytes=memory_bytes,
        timeout=30,
        check=True,
    )
    row = json.loads(result.stdout, object_pairs_hook=unique_fields)
    receipt = EnvelopeDependency.directory_receipt(row, owner=owner, path=path)
    require(receipt.key_reference in allowed_ids, "unexpected wrapping key")
    return row


def verified_successor(
    binary,
    path,
    owner,
    current,
    successor,
    old,
    new,
    before,
    *,
    deadline=None,
    memory_bytes=None,
):
    row = verify(
        binary,
        path,
        owner,
        successor,
        (new["id"],),
        deadline=deadline,
        memory_bytes=memory_bytes,
    )
    EnvelopeDependency.directory_rotation(
        before,
        row,
        owner=owner,
        path=path,
        predecessor=old["id"],
        successor=new["id"],
    )
    denied = run_command(
        verification_command(binary, path, owner, current),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        deadline=deadline,
        memory_bytes=memory_bytes,
        timeout=30,
        check=False,
    )
    require(denied.returncode == 1, "predecessor rejection unverified")
    verify_denial_diagnostic(denied.stdout, denied.stderr, "storage", "Unavailable")
    return row


def rewrap(binary, path, owner, current, successor, *, deadline=None):
    run_command(
        rewrap_command(binary, path, owner, current, successor),
        stdin=subprocess.DEVNULL,
        # Only the subsequent authenticated reopen is evidence.
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        deadline=deadline,
        timeout=60,
        check=True,
    )


def require_paired_wal_modes(controls):
    for path in controls:
        if path.name == "change_journal":
            require(
                path.parent in controls
                and ("wal_current" in controls[path.parent])
                == ("wal_current" in controls[path]),
                "inconsistent table and journal WAL modes",
            )


def storage_controls(path, pins, *, require_logged=False):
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
        for name, spec in WAL_CONTROLS.items():
            source = wal / name
            try:
                info = source.lstat()
            except FileNotFoundError:
                continue
            require(spec is not None, "unexpected plaintext WAL seek list")
            kind, size = spec
            require(
                stat.S_ISREG(info.st_mode) and info.st_size == size,
                "invalid WAL control",
            )
            pins[source] = file_generation(info)
            controls[kind] = source
        require("wal_current" in controls, "unexpected WAL without current index")
    return {
        kind: (source, pin_inventory_file(source, pins[source], {})[1])
        for kind, source in controls.items()
    }


def authenticate_controls(
    binary,
    path,
    owner,
    ring,
    envelope_digest,
    controls,
    *,
    deadline=None,
    memory_bytes=None,
):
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
            deadline=deadline,
            memory_bytes=memory_bytes,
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
    deadline=None,
    memory_bytes=None,
):
    """Recover progress from an authenticated predecessor or successor on disk."""
    _, digest = pin_inventory_file(path / "directory.key", generation, {})
    pending = before is None or before["sha256"] == digest
    if pending:
        require(not after_write, "rewrap left predecessor in place")
        ring = current
        row = verify(
            binary,
            path,
            owner,
            current,
            (old["id"],),
            deadline=deadline,
            memory_bytes=memory_bytes,
        )
        require(before is None or row == before, "predecessor receipt changed")
    else:
        ring = successor
        row = verified_successor(
            binary,
            path,
            owner,
            current,
            successor,
            old,
            new,
            before,
            deadline=deadline,
            memory_bytes=memory_bytes,
        )
    require(row["sha256"] == digest, "directory receipt differs from disk")
    authenticate_controls(
        binary,
        path,
        owner,
        ring,
        digest,
        controls,
        deadline=deadline,
        memory_bytes=memory_bytes,
    )
    if not pending and not after_write:
        # The previous native writer may have exited between rename and
        # directory sync. Resume skips that writer, so repeat its publication
        # barrier before the coordinator accepts the successor as progress.
        sync_directory(path)
    return row, pending


def control_inventory(envelope, controls):
    """Keep each authenticated control linked to its physical wrapping envelope."""
    directory = Path(envelope["path"]).parent
    for kind, (source, digest) in controls.items():
        row = dict(
            ref=envelope["ref"] + "/" + str(source.relative_to(directory)),
            format="directory_manifest_artifact",
            path=str(source),
            sha256=digest,
            owner=envelope["owner"],
            envelope=envelope["path"],
            envelope_sha256=envelope["sha256"],
            kind=kind,
            manifest_id=0,
            sequence=0,
        )
        if "recovery_profile" in envelope:
            row["recovery_profile"] = envelope["recovery_profile"]
        yield row


def replica_table_store(directory):
    """Mutable imports and staged stores have WALs. Sealed images do not."""
    return (
        mutable_table_primary(directory)
        and re.fullmatch(r"group-[1-9][0-9]*", directory.parent.name) is not None
    )


def table_control_inventory(envelope, authenticated_controls=None):
    """Discover mutable table controls independently of consensus or rotation history."""
    directory = Path(envelope["path"]).parent
    if not replica_table_store(directory):
        return
    if authenticated_controls is not None:
        controls = authenticated_controls[directory]
    else:
        controls = storage_controls(directory, {})
        try:
            recovery_generation(directory / "change_journal/wal/index")
        except FileNotFoundError:
            journal_logged = False
        else:
            journal_logged = True
        require(
            ("wal_current" in controls) == journal_logged,
            "inconsistent table and journal WAL modes",
        )
    # Secondary discovery verifies and exports both UNLOGGED markers together.
    if "wal_current" in controls:
        yield from control_inventory(envelope, controls)


def store_control_members(store, kind, key, members):
    """Select the complete WAL control set bound to one physical envelope."""
    if kind not in ("wal_protection", "unlogged_protection"):
        raise ValueError("invalid voter storage mode")
    expected = {store / "wal.protection": kind}
    if kind == "wal_protection":
        expected[store / "wal/index"] = "wal_current"
        for name, spec in WAL_CONTROLS.items():
            path = store / "wal" / name
            if path in members:
                require(spec is not None, "unexpected plaintext WAL seek list")
                expected[path] = spec[0]
    elif (
        store.name in WORKFLOW_ROLES
        or store.name in ISSUER_JOBS
        or any(store / "wal" / name in members for name in WAL_CONTROLS)
    ):
        raise ValueError("unexpected unlogged voter store")
    for path, control in expected.items():
        if path not in members:
            raise ValueError("missing voter WAL control")
        item = members[path]
        if (
            item["format"] != "directory_manifest_artifact"
            or item["kind"] != control
            or not valid_nonempty_pin(item.get("sha256"))
            or "lsm_scope" in item
            or item["envelope"] != key["path"]
            or item["envelope_sha256"] != key["sha256"]
            or item["owner"] != key["owner"]
            or item.get("recovery_profile") != key.get("recovery_profile")
        ):
            raise ValueError("voter control differs from approved store")
        yield path, item


def check_store_controls(store, kind, key, members, receipts, *, pins=None):
    for _, item in store_control_members(store, kind, key, members):
        row = receipts[item["ref"]]
        if (
            row.get("status") == "unverified"
            or row["object_id"] != receipts[key["ref"]]["object_id"]
            or row["wrapping_key_id"] != receipts[key["ref"]]["wrapping_key_id"]
        ):
            raise ValueError("voter control differs from approved store")
        if pins is not None:
            pins[item["kind"]] = item["sha256"]
    return members[store / "wal.protection"]["sha256"]


VOTER_CONTROL_FAMILIES = ("metadata", "primary", "replica", "operator")


def validate_checkpoint_journal(item, *, key_descriptors):
    """Use the approved inventory owner, never an identity supplied by the receipt."""
    receipt = item.get("managed_checkpoint_journal")
    path = Path(item["path"])
    require(
        key_descriptors is not False
        and item["format"] == "directory_key"
        and "disposition" not in item
        and "inherited_journal_marker_sha256" not in item
        and "secondary_index_version" not in item
        and valid_name(item.get("owner"))
        and path.name == "directory.key"
        and ".." not in path.parts
        and voter_control_family(Path(), item) == "operator"
        and isinstance(receipt, dict)
        and receipt.get("index_format") == "primary"
        and receipt.get("sha256") == item["sha256"]
        and type(receipt.get("size_bytes")) is int
        and receipt["size_bytes"] > 0
        and valid_name(receipt.get("wrapping_key_id")),
        "invalid managed checkpoint journal pin",
    )
    approved = EnvelopeDependency.directory_receipt(
        receipt, owner=item["owner"], path=path.parent
    )
    checkpoint_archive_dependencies(
        item.get("managed_checkpoint_verification"), journal=receipt
    )
    return approved


def _check_journal_file(path, generation, receipt):
    require(
        generation[2] == receipt["size_bytes"]
        and pin_inventory_file(path, generation, {})[1] == receipt["sha256"],
        "managed checkpoint journal differs from retained envelope",
    )
    for name in JOURNAL_LOCKS:
        lock = path.parent / name
        try:
            info = lock.lstat()
        except FileNotFoundError:
            continue
        require_idle(lock, file_generation(info))


def checkpoint_journal_inventory(
    directory, owner, journal, *, verification, ref, recovery_profile=None
):
    """Return ordinary inventory rows for one stopped operator journal.

    Pass the approved --journal and --owner arguments, the journal receipt
    and the successful verify report. Include the directory in --directory-envelope-root
    and require key descriptors. Keep the binding and cursor generation
    separately for authenticated workflow recovery.
    """
    store = Path(directory).absolute()
    require(store.resolve(strict=True) == store, "expected a physical operator journal")
    key = store / "directory.key"
    item = dict(
        ref=ref,
        path=str(key),
        format="directory_key",
        owner=owner,
        sha256=journal.get("sha256") if isinstance(journal, dict) else None,
        managed_checkpoint_journal=journal,
        managed_checkpoint_verification=verification,
    )
    if recovery_profile is not None:
        item["recovery_profile"] = recovery_profile
    validate_checkpoint_journal(item, key_descriptors=True)
    _check_journal_file(key, file_generation(key.lstat()), journal)
    return [item, *standalone_control_inventory(item)]


def standalone_control_inventory(envelope, authenticated_controls=None):
    """Inherit the same family rules during collection and independent replay.

    Table controls join their index inventory, including the paired UNLOGGED
    journals. Sessions and all consensus, catalog and apply stores are logged.
    """
    family = voter_control_family(Path(), envelope)
    directory = Path(envelope["path"]).parent
    if family is None or replica_table_store(directory):
        return
    controls = (
        authenticated_controls[directory]
        if authenticated_controls is not None
        else storage_controls(directory, {}, require_logged=True)
    )
    require("wal_current" in controls, "missing required WAL")
    yield from control_inventory(envelope, controls)


def voter_control_family(base, item):
    if item["format"] != "directory_key" or "disposition" in item:
        return None
    owner = item["owner"]
    if (
        owner == STANDALONE_METADATA_OWNER
        or metadata_role(owner) is not None
        or owner.startswith("antfly/metadata-raft/")
    ):
        return "metadata"
    store = Path(os.path.abspath(base / item["path"])).parent
    if store.name in ISSUER_JOBS:
        return ISSUER_JOBS[store.name]
    if (
        owner.startswith(("antfly/data-sessions/", "antfly/auth-store/"))
        or store.name in WORKFLOW_ROLES
        or replica_table_store(store)
    ):
        return "primary"
    if (
        owner.startswith(
            ("antfly/data-raft/apply/v1/", "antfly/data-raft/wal/v1/", "quepaxa-wal/")
        )
        or replica_wal_path(store)
        or managed_wal_path(store)
        or store.name == "data-apply-store"
        or (
            store.parent.name == "data-apply-groups"
            and re.fullmatch(r"group-[1-9][0-9]*", store.name)
        )
    ):
        return "replica"
    if "managed_checkpoint_journal" in item:
        return "operator"
    return None


def require_voter_roots(items, base, roots):
    """A standalone envelope receipt cannot establish the absence of WAL controls."""
    roots = set(roots)
    for item in items:
        if voter_control_family(base, item) is None:
            continue
        store = Path(os.path.abspath(base / item["path"])).parent
        required = voter_walk_root(store, item["owner"])
        if required not in roots and roots.isdisjoint(required.parents):
            raise ValueError("voter WAL inventory requires a covering directory root")


def _check_metadata_pairs(base, items, generations):
    """Reconcile native catalog and agent stores per physical root on replay."""
    directories = {}
    raft_pairs = {}
    for key in items:
        if key["format"] != "directory_key" or "disposition" in key:
            continue
        store = Path(os.path.abspath(base / key["path"])).parent
        raft = raft_catalog_location(store, key["owner"])
        if raft is not None:
            root, role, node = raft
            pair = raft_pairs.setdefault(root, {})
            if role in pair:
                raise ValueError("duplicate Raft catalog directory")
            pair[role] = node
            continue
        # Detached archives may use arbitrary names. Only canonical WAL
        # and projection locations form a native physical voter layout.
        if (
            store.name != CATALOG_STORES["wal"]
            and store.parts[-2:] != Path(CATALOG_STORES["metadata"]).parts
        ):
            continue
        if store in directories:
            raise ValueError("duplicate QuePaxa store directory")
        directories[store] = key

    for pair in raft_pairs.values():
        if pair.keys() != {"wal", "apply"} or len(set(pair.values())) != 1:
            raise ValueError("incomplete or inconsistent Raft catalog pair")

    pairs = {}
    for store, key in directories.items():
        owner = key["owner"]
        location = catalog_directory(store, owner, directories)
        if location is None:
            continue
        if replica_wal_path(store):
            raise ValueError("QuePaxa metadata WAL in data voter directory")
        root, role = location
        identity = parse_consensus_owner(owner)[:-1]
        incarnation, _, group, _, node = identity
        if role == "wal" and group == CATALOG_GROUP:
            # Each disk keeps its original signer enrollment even when it is
            # no longer a live voter. A selected WAL cannot stand in for the
            # initial journal, or vice versa, under the same consensus owner.
            pin = quepaxa_generation(key)
            if (store.parent != root) != (pin is not None) or (
                pin is not None
                and (
                    pin.get("catalog_owner") != catalog_snapshot_owner(incarnation)
                    or pin["catalog_node"] != node
                    or store.parent.name != "quepaxa-wal-" + pin["id"]
                )
            ):
                raise ValueError("QuePaxa catalog WAL differs from selection")
            if generations is not None:
                enrollment = (
                    pin["voter_generation"]
                    if pin
                    else key.get("quepaxa_voter_generation")
                )
                check_catalog_generation(root, generations, enrollment)
        # Retained images can share all consensus identifiers with the live
        # voter. Never join a projection to the WAL on a different disk.
        pair = pairs.setdefault(root, {})
        if role in pair:
            raise ValueError("duplicate QuePaxa metadata role on one disk")
        pair[role] = identity
    for pair in pairs.values():
        if pair.keys() != CATALOG_STORES.keys() or len(set(pair.values())) != 1:
            raise ValueError("incomplete or inconsistent QuePaxa metadata pair")


def check_voter_controls(base, items, receipts, *, family, generations=None):
    """Bind each live control to its physical store, key and audited generation."""
    require(family in VOTER_CONTROL_FAMILIES, "invalid voter control family")
    keys = [
        item
        for item in items
        if (family != "operator" or "managed_checkpoint_journal" in item)
        and voter_control_family(base, item) == family
    ]
    if family == "metadata":
        _check_metadata_pairs(base, items, generations)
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
            raise ValueError(f"duplicate {family} WAL control")
        controls[path] = item
    for key in keys:
        store = Path(os.path.abspath(base / key["path"])).parent
        if "managed_checkpoint_journal" in key:
            require(family == "operator", "operator journal overlaps a voter store")
            receipt = key["managed_checkpoint_journal"]
            approved = validate_checkpoint_journal(key, key_descriptors=True)
            audit_envelope(
                key, receipts[key["ref"]], key["owner"], receipt, approved.key_reference
            )
            if generations is not None:
                path = store / "directory.key"
                _check_journal_file(path, generations[path], receipt)
        kind = "wal_protection"
        if (
            family == "primary"
            and replica_table_store(store)
            and not key["owner"].startswith("antfly/data-sessions/")
        ):
            kind = controls.get(store / "wal.protection", {}).get("kind", kind)
        check_store_controls(store, kind, key, controls, receipts)
        if generations is not None:
            for name in WAL_CONTROLS:
                path = store / "wal" / name
                if (path in generations) != (path in controls):
                    raise ValueError(f"{family} WAL controls differ from disk")
    if generations is not None:
        for path, item in controls.items():
            if pin_inventory_file(path, generations[path], {})[1] != item["sha256"]:
                raise ValueError(f"{family} WAL control changed")
    return sorted(item["ref"] for item in controls.values())
