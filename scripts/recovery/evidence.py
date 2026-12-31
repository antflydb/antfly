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

"""Shared recovery evidence validation and manifest receipt attribution."""

import errno
import hashlib
import json
import os
import re
import secrets
import stat
import sys
import time
import zlib
from contextlib import suppress
from datetime import UTC, datetime

from .key_dependency import (
    BACKUP_FORMATS,
    ROOT_MEMBERS,
    TENANT_SNAPSHOT,
    quepaxa_transfer,
    raft_transfer_roles,
    validate_wal_owner,
)
from .quepaxa import CATALOG_BINDING_FIELDS
from .replica_directories import (
    ISSUER_JOBS,
    WORKFLOW_ROLES,
    table_owners as table_owners,
)


class VerificationError(Exception):
    """Provider or recovery evidence could not be verified."""


class RecoveryDeadlineExceeded(VerificationError):
    """An expired recovery budget, distinct from invalid evidence."""


def remaining_seconds(deadline):
    """Never start a new step or accept evidence after the monotonic deadline."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise RecoveryDeadlineExceeded("recovery deadline exceeded")
    return remaining


def _read_guard(deadline):
    """Inherit cancellation and the earliest deadline even in nested inventory scans."""
    from . import operation_control

    if budget := operation_control.current():
        deadline = budget.limit("deadline", deadline)

    def check():
        operation_control.check_interrupted()
        if deadline is not None:
            remaining_seconds(deadline)

    return check


def bounded_recovery_chunks(reader, size, deadline, *, block_size=1024 * 1024):
    """Consume exactly one pinned payload, including the final EOF check."""
    if (
        type(size) is not int
        or size < 0
        or type(block_size) is not int
        or block_size <= 0
    ):
        raise VerificationError("invalid recovery stream bounds")
    check = _read_guard(deadline)
    remaining = size
    while remaining:
        limit = min(remaining, block_size)
        # read1 makes at most one raw read. Reject late data before handing
        # it to the archive writer, hash function or encrypted ZIP spool.
        check()
        chunk = reader.read1(limit)
        check()
        if not chunk or len(chunk) > limit:
            raise VerificationError("recovery stream differs from pinned size")
        remaining -= len(chunk)
        yield chunk
    check()
    trailing = reader.read(1)
    check()
    if trailing != b"":
        raise VerificationError("recovery stream exceeds pinned size")


def audit_timestamp():
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


_JSON_ENCODER = json.JSONEncoder(
    sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
)
_STRING_CHARS = 16 * 1024


def _hash_json_string(update, text):
    # ASCII JSON escapes each code point independently. Keep the enclosing
    # quotes only once, even for surrogate pairs split across chunks.
    if len(text) <= _STRING_CHARS:
        update(_JSON_ENCODER.encode(text).encode("ascii"))
        return
    update(b'"')
    for start in range(0, len(text), _STRING_CHARS):
        quoted = _JSON_ENCODER.encode(text[start : start + _STRING_CHARS])
        update(memoryview(quoted.encode("ascii"))[1:-1])
    update(b'"')


def _hash_json(update, value, active):
    if isinstance(value, str):
        _hash_json_string(update, value)
        return
    if not isinstance(value, (dict, list, tuple)):
        update(_JSON_ENCODER.encode(value).encode("ascii"))
        return
    identity = id(value)
    if identity in active:
        raise ValueError("Circular reference detected")
    active.add(identity)
    if isinstance(value, dict):
        update(b"{")
        for index, (key, child) in enumerate(sorted(value.items())):
            if index:
                update(b",")
            if not isinstance(key, str):
                if key is not None and not isinstance(key, (int, float)):
                    raise TypeError("invalid JSON object key")
                key = _JSON_ENCODER.encode(key)
            _hash_json_string(update, key)
            update(b":")
            _hash_json(update, child, active)
        update(b"}")
    else:
        update(b"[")
        for index, child in enumerate(value):
            if index:
                update(b",")
            _hash_json(update, child, active)
        update(b"]")
    active.remove(identity)


def canonical_json_sha256(value):
    """Hash sorted ASCII JSON with bounded string escaping and per-object sorting."""
    digest = hashlib.sha256()
    _hash_json(digest.update, value, set())
    return digest.hexdigest()


def validate_data_root(root, generations, cache, root_id, *_profiles):
    # Match storage/db/root_identity.zig. Compare against independent placement
    # information before assigning owners to the envelopes on this disk.
    path = root / "root_identity.checkpoint"
    generation = generations.get(path)
    if generation is None or generation[2] != 32:
        raise ValueError("missing or invalid data root checkpoint")
    raw, _ = pin_inventory_file(path, generation, cache)
    if data_root_id(raw).hex() != root_id:
        raise ValueError("data root checkpoint disagrees with enrollment")


def auth_root_id(owner):
    if not isinstance(owner, str) or not owner.startswith("antfly/auth-store/"):
        return None
    if not re.fullmatch(r"antfly/auth-store/v1/[0-9a-f]{32}", owner) or owner.endswith(
        "0" * 32
    ):
        raise ValueError("invalid auth directory owner")
    return owner.rsplit("/", 1)[1]


def root_checkpoint_digest(root_id):
    """Match the fixed AFROOTI1 encoding used by the storage owner."""
    prefix = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(root_id)
    return hashlib.sha256(prefix + zlib.crc32(prefix).to_bytes(4, "little")).hexdigest()


def data_root_id(raw):
    """Decode a checked root identity in its on-disk byte order."""
    if (
        len(raw) != 32
        or raw[:8] != b"AFROOTI1"
        or int.from_bytes(raw[8:12], "little") != 1
        or not any(raw[12:28])
        or zlib.crc32(raw[:28]) != int.from_bytes(raw[28:], "little")
    ):
        raise ValueError("data root checkpoint disagrees with enrollment")
    return raw[12:28]


def inherited_journal_marker(envelope):
    if envelope.name != "directory.key":
        raise ValueError("inherited journal requires its physical primary envelope")
    return envelope.parent / "change_journal" / "wal.protection"


def mutable_table_primary(directory):
    """Recognize a live, frozen or staged table independently of its inventory."""
    return (
        re.fullmatch(
            r"table-db(?:\.frozen-import-[0-9a-f]{64})?(?:\.restore-stage-[a-fA-F0-9]+-[a-fA-F0-9]+)?",
            directory.name,
        )
        is not None
    )


def frozen_checkpoint(directory):
    """A sealed generation or installed copy owns its own secondary files."""
    if directory.name.startswith("frozen-archive-"):
        return bool(
            re.fullmatch(r"frozen-archive-[0-9a-f]{64}", directory.name)
            and mutable_table_primary(directory.parent)
        )
    return bool(
        len(directory.name) == 64
        and re.fullmatch(r"[0-9a-f]{64}", directory.name)
        and re.fullmatch(
            r"table-db\.frozen-import-[0-9a-f]{64}\.generation-images",
            directory.parent.name,
        )
    )


def table_primary(directory):
    return mutable_table_primary(directory) or frozen_checkpoint(directory)


def split_shadow_primary(directory):
    """DB.createShadowIndexManager uses the decimal u64 monotonic timestamp."""
    if not directory.name.startswith(".shadow-") or not table_primary(directory.parent):
        return directory
    suffix = directory.name.removeprefix(".shadow-")
    if not re.fullmatch(r"0|[1-9][0-9]{0,19}", suffix) or int(suffix) >= 1 << 64:
        raise ValueError("invalid split shadow directory")
    return directory.parent


def enrollment_envelopes(marker):
    """Return independent keys required by a physical enrollment marker."""
    if marker.name == "table-directory-key.enrolled":
        primary = marker.parent / "table-db"
        return (primary / "directory.key", primary / "change_journal" / "directory.key")
    if marker.name.startswith("table-db.frozen-import-") and marker.name.endswith(
        ".enrolled"
    ):
        if not re.fullmatch(
            r"table-db\.frozen-import-[0-9a-f]{64}\.enrolled", marker.name
        ):
            raise ValueError("invalid frozen table enrollment")
        primary = marker.with_suffix("")
        return (primary / "directory.key", primary / "change_journal" / "directory.key")
    # Sealed and transported frozen cuts are standalone checkpoints.
    # They have no mutable WAL marker to reveal a missing envelope.
    if marker.name in ("generation-image.json", "manifest.bin"):
        image = marker.parent
        if frozen_checkpoint(image):
            return (image / "directory.key",)
    if marker.name != "wal.protection":
        return ()
    # Secondary index WALs may inherit their parent key. Only stores with
    # independent wrapping keys require a local envelope.
    directory = marker.parent
    # Generation exchange keeps both staged and retained stores under
    # <live-name>.restore-stage-<hex>-<hex>. Require the key at the
    # physical path, never substitute the current generation's envelope.
    name = re.sub(r"\.restore-stage-[a-fA-F0-9]+-[a-fA-F0-9]+\Z", "", directory.name)
    # A table index uses the physical generation's primary key. Require
    # that exact envelope even when the table enrollment marker is missing.
    # Other directories named wal (including archived journals) own keys.
    # Sparse and text stores can mark the index root itself. Graph
    # directions, the full-text catalog and its WAL each mark their own subdirectory.
    index = directory
    if (
        name in ("index", "wal", "forward", "reverse")
        and directory.parent.parent.name == "indexes"
    ):
        index = directory.parent
    if index.parent.name == "indexes":
        table = index.parent.parent
        # A published repair can keep its physical generation directory.
        # Only the generation names emitted by the storage engine inherit
        # the enclosing table's envelope. Unknown layouts still need a key.
        if re.fullmatch(
            r"\.repair-shadow-(?:[0-9a-f]{1,32}|[0-9]{1,20}-[0-9a-f]{1,16}|fresh-[0-9a-f]{1,16}-[0-9a-f]{1,16})",
            table.name,
        ):
            table = table.parent
        elif table.name.startswith(".repair-shadow-"):
            return (directory / "directory.key",)
        else:
            table = split_shadow_primary(table)
        if table_primary(table):
            return (table / "directory.key",)
    independent = {
        *WORKFLOW_ROLES,
        *ISSUER_JOBS,
        "data-apply-store",
        "metadata-apply-store",
        "table-db",
        "change_journal",
        "wal",
    }
    if (
        name in independent
        or re.fullmatch(r"table-db\.frozen-import-[0-9a-f]{64}", name)
        or re.fullmatch(r"frozen-archive-[0-9a-f]{64}", name)
        or directory.parent.name == "data-apply-groups"
        or (name == "state-wal" and directory.parent.name == "raft-log")
    ):
        return (directory / "directory.key",)
    return ()


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("repeated JSON field")
    return fields


def timestamp(value):
    # Some receipts select the earliest observation by sorting UTC strings.
    # Accept only the canonical ASCII spelling so that order is chronological.
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", value, re.ASCII
    ):
        raise ValueError("expected a UTC audit timestamp")
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def audit_interval(report, *, not_after, not_before=None, error):
    """Require the entire run inside the inclusive evidence window."""
    if not isinstance(report, dict):
        raise ValueError(error)
    start = timestamp(report.get("started_at"))
    end = timestamp(report.get("completed_at"))
    if not start <= end <= not_after or (not_before is not None and start < not_before):
        raise ValueError(error)
    return start, end


def fresh_observation(observed, now, max_age_seconds):
    """Age the earliest observation against the verifier's current clock."""
    return (
        type(max_age_seconds) is int
        and max_age_seconds > 0
        and 0 <= (now - observed).total_seconds() <= max_age_seconds
    )


def string_set(values):
    if not isinstance(values, list) or any(
        not isinstance(v, str) or not v.strip() for v in values
    ):
        raise ValueError("expected a list of nonempty strings")
    result = set(values)
    if len(result) != len(values):
        raise ValueError("duplicate list entry")
    return result


def process_ids(processes, roster=None):
    """Require distinct process incarnations for every expected voter."""
    if not isinstance(processes, dict) or not processes:
        raise ValueError("missing recovery roster")
    if roster is not None and processes.keys() != roster:
        raise ValueError("incomplete recovery roster")
    string_set(list(processes))
    return string_set(list(processes.values()))


def file_generation(info):
    """Identify the file generation through verification, ignoring access time."""
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _publish_new_checkpoint(directory, staged, target):
    """Install a single-link checkpoint atomically without replacing a prior cut."""
    # A link followed by unlink leaves two names if the worker exits between
    # calls. Such a receipt cannot pass private-file validation on restart.
    import ctypes

    staged, target = os.fsencode(staged), os.fsencode(target)
    if b"\0" in staged or b"\0" in target:
        raise ValueError("embedded null byte in checkpoint name")
    if sys.platform == "darwin":
        symbol, flags = "renameatx_np", 4  # RENAME_EXCL
    elif sys.platform == "linux":
        symbol, flags = "renameat2", 1  # RENAME_NOREPLACE
    else:
        raise OSError(errno.ENOTSUP, "exclusive checkpoint rename unavailable")
    rename = getattr(ctypes.CDLL(None, use_errno=True), symbol, None)
    if rename is None:
        raise OSError(errno.ENOTSUP, "exclusive checkpoint rename unavailable")
    rename.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    rename.restype = ctypes.c_int
    if rename(directory, staged, directory, target, flags):
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), target)


def publish_checkpoint_bytes(
    directory, path, expected, *, replace_if=None, resume_from=None, check_current=None
):
    """Sync private progress, then publish once or replace a locked cursor."""
    prefix = ".rotation-" if replace_if is None else ".lifecycle-"
    name = prefix + secrets.token_hex(16)
    fd = os.open(name, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
    with os.fdopen(fd, "w+b") as stream:
        try:
            stream.write(expected)
            stream.flush()
            staged = os.fstat(fd)
            os.fsync(fd)
            if check_current is not None:
                check_current()
            if replace_if is not None:
                replace_if()
            # Do not replace a usable cursor with a different staging file
            # or publish to a directory detached during sync.
            named = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if (
                not os.path.samestat(os.fstat(directory), path.parent.stat())
                or file_generation(staged) != file_generation(named)
                or named.st_nlink != 1
                or named.st_mode & 0o077
                or named.st_size != len(expected)
            ):
                raise ValueError("checkpoint changed during staging")
            if replace_if is None:
                _publish_new_checkpoint(directory, name, path.name)
            else:
                os.replace(name, path.name, src_dir_fd=directory, dst_dir_fd=directory)
        except BaseException:
            with suppress(FileNotFoundError):
                if os.path.samestat(
                    os.fstat(fd), os.stat(name, dir_fd=directory, follow_symlinks=False)
                ):
                    os.unlink(name, dir_fd=directory)
            raise
        return verify_checkpoint_publication(
            directory, path, stream, expected, resume_from, check_current=check_current
        )


def verify_checkpoint_publication(
    directory,
    path,
    stream,
    expected,
    resume_from=None,
    *,
    retry=False,
    check_current=None,
):
    """Confirm the open file is still the private checkpoint at the requested path."""
    info = os.fstat(stream.fileno())
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_mode & 0o077
        or info.st_uid != os.geteuid()
        or info.st_nlink != 1
        or info.st_size != len(expected)
        or (resume_from is not None and os.path.samestat(info, resume_from.stat()))
    ):
        raise ValueError("expected distinct private checkpoint")
    generation = file_generation(info)
    stream.seek(0)
    if stream.read(len(expected) + 1) != expected:
        raise ValueError("checkpoint differs from verified progress")
    if retry:
        os.fsync(stream.fileno())
    os.fsync(directory)
    # Sync may outlast the approved evidence window or a mounted generation.
    try:
        if check_current is not None:
            check_current()
    finally:
        # The open directory can outlive its name. Always check the caller's
        # path so a retryable cursor race cannot mask a replaced checkpoint.
        if (
            file_generation(os.fstat(stream.fileno())) != generation
            or file_generation(path.lstat()) != generation
        ):
            raise ValueError("checkpoint changed during sync")
    return generation


def hash_generation(stream, size, *, prefix=b"", deadline=None):
    """Hash a file of exactly the observed size, including any header already read."""
    if len(prefix) > size:
        raise ValueError("pinned recovery file grew")
    check = _read_guard(deadline)
    digest = hashlib.sha256(prefix)
    remaining = size - len(prefix)
    buffer = memoryview(bytearray(min(remaining, 256 * 1024)))
    while remaining:
        check()
        window = buffer[:remaining]
        count = stream.readinto1(window)
        check()
        if not count or not 0 < count <= len(window):
            raise ValueError("short pinned recovery file")
        digest.update(window[:count])
        remaining -= count
    check()
    if stream.read(1) != b"":
        raise ValueError("pinned recovery file grew")
    check()
    return digest


def pin_inventory_file(path, generation, cache):
    """Hash hard-linked artifacts once while keeping each pathname in the inventory."""
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or file_generation(info) != generation:
        raise ValueError("expected an unchanged physical file")
    if generation not in cache:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            current = os.fstat(fd)
            if (
                not stat.S_ISREG(current.st_mode)
                or file_generation(current) != generation
            ):
                raise ValueError("file changed before collection")
            header = stream.read(min(48, current.st_size))
            digest = hash_generation(stream, current.st_size, prefix=header)
            # An ancestor directory may have been remounted while reading.
            # The descriptor alone still names the original file in that case.
            if (
                file_generation(os.fstat(fd)) != generation
                or file_generation(path.lstat()) != generation
            ):
                raise ValueError("file changed during collection")
            cache[generation] = header, digest.hexdigest()
    return cache[generation]


def validate_voter_generation(value):
    """Match metadata.incarnation.isValid for a replacement generation."""
    if (
        not isinstance(value, str)
        or not re.fullmatch("[0-9a-f]{32}", value)
        or not int(value, 16)
    ):
        raise ValueError("invalid QuePaxa voter generation")


def check_catalog_generation(
    root, generations, expected, *, retained=False, agent_group=None
):
    """Match peerKey's enrollment before treating a stopped catalog as live."""
    if expected is not None:
        validate_voter_generation(expected)
    marker = root / "quepaxa-generation.v1"
    if root / "quepaxa-generation.pending" in generations:
        raise ValueError("unfinished QuePaxa voter generation publication")
    observed = None
    if marker in generations:
        generation = generations[marker]
        if generation[2] != 32:
            raise ValueError("invalid QuePaxa voter generation size")
        observed = pin_inventory_file(marker, generation, {})[0].decode("ascii")
        validate_voter_generation(observed)
    if agent_group is not None and (expected is not None or observed is not None):
        raise ValueError("catalog voter generation supplied for an agent group")
    if not retained and observed != expected:
        raise ValueError("QuePaxa voter generation differs from approved catalog")
    return observed


def key_reference_index(scopes):
    """Map every observed key version to its manifest resources and exact roles.

    References are fleet-wide as in the retirement plan. A null version means
    no version observed, never a wildcard. Indices are zero-based within this
    manifest only, so retained copies with equal digests stay distinct and
    multiple roles on the same resource share one inventory entry.
    """
    uses = {}
    for scope in scopes:
        for position, resource in enumerate(scope["resources"]):
            members = {}
            for index, component in enumerate(resource["components"]):
                key = component["key_reference"], component["key_version"]
                members.setdefault(key, []).append(index)
            for key, indices in members.items():
                uses.setdefault(key, []).append(
                    {
                        "scope_id": scope["id"],
                        "resource_index": position,
                        "component_indices": indices,
                    }
                )
    return [
        {"key_reference": ref, "key_version": version, "resources": resources}
        for (ref, version), resources in sorted(
            uses.items(), key=lambda item: (item[0][0], item[0][1] or "")
        )
    ]


def archive_cipher_index(scopes):
    """Locate observed suites without assigning directory totals to a key."""
    uses = {}
    for scope in scopes:
        for position, resource in enumerate(scope["resources"]):
            directory = resource.get("directory_ciphers", ())
            members = {cipher: [] for cipher in directory}
            for index, component in enumerate(resource["components"]):
                for cipher in component["ciphers"]:
                    members.setdefault(cipher, []).append(index)
            for cipher, indices in members.items():
                uses.setdefault(cipher, []).append(
                    {
                        "scope_id": scope["id"],
                        "resource_index": position,
                        "component_indices": indices,
                        "directory": cipher in directory,
                    }
                )
    return [
        {"cipher": cipher, "resources": resources}
        for cipher, resources in sorted(uses.items())
    ]


def voter_snapshot_keys(copy):
    """Map selected snapshot roles to the keys needed for a voter restart."""
    if "quepaxa_generation" not in copy:
        return {}
    descriptors, _ = quepaxa_transfer(copy)
    return {role: descriptor.key_reference for role, descriptor in descriptors.items()}


def _snapshot_uses(
    roles, *, backend, group, transfer_scope, snapshot_index, package_sha256, **identity
):
    """Preserve the approved recovery cut for every use, including shared keys."""
    for role, key in roles:
        yield (
            key,
            dict(
                backend=backend,
                group=group,
                transfer_scope=transfer_scope,
                snapshot_index=snapshot_index,
                package_sha256=package_sha256,
                transfer_role=role,
                **identity,
            ),
        )


def raft_snapshot_uses(snapshots):
    """Attribute the outer envelope and each nested key to the same WAL snapshot."""
    for row in snapshots:
        owner = validate_wal_owner(row["owner"])
        if owner is None:
            raise ValueError("rolling Raft snapshot requires a structured WAL owner")
        yield from _snapshot_uses(
            (("envelope", row["wrapping_key_id"]), *raft_transfer_roles(row)),
            backend="raft",
            group=int(owner[2]),
            transfer_scope=row["transfer_scope"],
            snapshot_index=row["index"],
            snapshot_term=row["term"],
            snapshot_ref=row["ref"],
            package_sha256=row["expected_sha256"],
        )


def _quepaxa_snapshot_uses(copy):
    roles = voter_snapshot_keys(copy)
    if not roles:
        return
    pin = copy["quepaxa_generation"]
    if "catalog_owner" in pin:
        yield (
            roles["catalog_snapshot"],
            dict(
                backend="quepaxa",
                group=pin["group"],
                snapshot_index=pin["snapshot_index"],
                generation_id=pin["id"],
                selector_sha256=pin["selector_sha256"],
                package_sha256=copy["quepaxa_package_sha256"],
                transfer_role="catalog_snapshot",
                **{name: pin[name] for name in sorted(CATALOG_BINDING_FIELDS)},
            ),
        )
        return
    yield from _snapshot_uses(
        sorted(roles.items()),
        backend="quepaxa",
        group=pin["group"],
        transfer_scope=pin["transfer_scope"],
        snapshot_index=pin["snapshot_index"],
        generation_id=pin["id"],
        selector_sha256=pin["selector_sha256"],
        package_sha256=copy["quepaxa_package_sha256"],
    )


def nested_voter_use(use):
    """A transfer or restore spool depends on its parent voter envelope."""
    return "transfer_role" in use or "restore_scope" in use


def voter_key_index(
    pins,
    planned,
    audited,
    *,
    history=None,
    raft_packages=None,
    snapshot_pins=None,
    decoder_pins=None,
    data_owners=None,
    data_floors=None,
):
    """Link live and retained on-disk wrapping keys to each restart.

    Call after reconciling all voter stores with audited envelopes. Check the
    roster before assigning positions. The index stays fixed across progress cuts.
    A restart_index inside the cluster's completed prefix points to the same
    position in receipt_sha256. Later positions still require recovery.
    """
    clusters = {}
    for cluster, voter in planned:
        clusters.setdefault(cluster, set()).add(voter)
    if not isinstance(pins, dict) or pins.keys() != clusters.keys():
        raise ValueError("incomplete rolling recovery coverage")
    if history and not history.keys() <= planned.keys():
        raise ValueError("historical keys lack a live voter")
    for cluster, voters in clusters.items():
        pin = pins[cluster]
        if not isinstance(pin, dict) or string_set(pin.get("order")) != voters:
            raise ValueError("invalid rolling cluster plan")
    # Each scoped envelope has exactly one restart owner. Auxiliary evidence
    # is a claim on a live store, never a free-standing historical dependency.
    pending = set()
    for claims in (snapshot_pins, raft_packages, decoder_pins, data_owners):
        if claims:
            pending.update(claims)
    assigned = set()
    uses = {}
    for cluster in sorted(pins):
        for position, voter in enumerate(pins[cluster]["order"]):
            member = planned[cluster, voter]

            def record(scope, ref, copy, *, retained=False):
                identity = scope, ref
                if identity in assigned:
                    raise ValueError("duplicate voter restart store")
                assigned.add(identity)
                if retained:
                    if identity in pending:
                        raise ValueError(
                            "live restart evidence targets a retained store"
                        )
                else:
                    if member["stores"][ref] != copy["wrapping_key_id"]:
                        raise ValueError("restart key differs from audited envelope")
                    if identity in pending:
                        packages = (raft_packages or {}).get(identity)
                        if identity in (snapshot_pins or {}) and not packages:
                            raise ValueError(
                                "Raft rotation lacks snapshot dependencies"
                            )
                        if packages and identity in (data_owners or {}):
                            raise ValueError("mixed consensus evidence for one WAL")
                        pending.remove(identity)
                use = {
                    "cluster": cluster,
                    "voter": voter,
                    "restart_index": position,
                    "scope_id": scope,
                    "ref": ref,
                    "store_id": copy["object_id"],
                    "envelope_sha256": copy["expected_sha256"],
                }
                if retained:
                    use["retained"] = True
                if decoders := (decoder_pins or {}).get((scope, ref)):
                    use["decoder_pins"] = decoders
                for scope_id, proof in sorted(copy.get("restore_spools", {}).items()):
                    uses.setdefault(proof["wrapping_key_id"], []).append(
                        dict(use, restore_scope=scope_id, spool_sha256=proof["sha256"])
                    )
                # Attach rotation authority once to the WAL use. Nested key
                # uses already identify that WAL by scope and reference.
                pin = (snapshot_pins or {}).get((scope, ref))
                primary = dict(use, raft_snapshot_rotation=pin) if pin else use
                if "quepaxa_voter_generation" in copy:
                    generation = copy["quepaxa_voter_generation"]
                    validate_voter_generation(generation)
                    primary = dict(primary, quepaxa_voter_generation=generation)
                if not retained and (owner := (data_owners or {}).get((scope, ref))):
                    primary = dict(primary, quepaxa_data_owner=owner)
                    # A separate retained volume can prove a later position
                    # even when this WAL has never been compacted.
                    identity = tuple(owner.split("/")[1:4])
                    if floor := (data_floors or {}).get(identity):
                        primary["quepaxa_recovery_floor"] = floor
                    if generation := copy.get("quepaxa_generation"):
                        primary["quepaxa_anchors"] = {
                            name: generation[name]
                            for name in (
                                "snapshot_index",
                                "snapshot_hash",
                                "cut_index",
                                "cut_hash",
                                "install_tag",
                            )
                            if name in generation
                        }
                uses.setdefault(copy["wrapping_key_id"], []).append(primary)
                for key, detail in (raft_packages or {}).get((scope, ref), ()):
                    uses.setdefault(key, []).append(dict(use, **detail))
                # The selected snapshot survives WAL rewrap and is opened by
                # this voter on restart. It has no independent directory row.
                for key, detail in _quepaxa_snapshot_uses(copy):
                    uses.setdefault(key, []).append(dict(use, **detail))

            scope = member["scope_id"]
            for ref in sorted(member["stores"]):
                record(scope, ref, audited[scope][ref])
            if history:
                for (source, ref), copy in sorted(
                    history.get((cluster, voter), {}).items()
                ):
                    record(source, ref, copy, retained=True)
    if pending:
        raise ValueError("restart evidence lacks a live voter store")
    return uses


class RecoveryReceiptIndex:
    """Link verified recovery to the exact retained copy within one scope."""

    def __init__(self):
        self.pending = {}
        # Dependency-only plans may audit multiple identical revisions with
        # one mirror. A restore drill needs one receipt per revision.
        self.azure_revisions = {}

    @staticmethod
    def identity(source):
        # The plan identifies the repository or bucket. Equal ciphertext
        # can be retained in different versions and recovery locations.
        if "ref" in source:
            return ("local", source["ref"])
        if "object_key" in source:
            return ("s3", source["object_key"], source["version_id"])
        return ("gcs", source["name"], source["generation"])

    @staticmethod
    def recovery_kind(source):
        """Classify an audited resource before requiring or consuming a receipt."""
        fmt = source.get("format")
        if fmt == "directory_key":
            return "voter_recovery"
        if fmt in ROOT_MEMBERS:
            return "artifact_recovery"
        if fmt == TENANT_SNAPSHOT or fmt in BACKUP_FORMATS or "object_key" in source:
            return "backup_recovery"
        return None

    def register(self, row):
        source = row["resource"]
        if "mirror_ref" in source:
            self.azure_revisions.setdefault(source["mirror_ref"], []).append(row)
            return
        kind = self.recovery_kind(source)
        if kind is None:
            return
        key = self.identity(source)
        required = self.pending.setdefault(kind, {})
        if key in required:
            raise ValueError(f"duplicate {kind} manifest resource")
        required[key] = row

    def require_complete(self, kind):
        # An older plan need only cover its explicitly requested drills.
        if self.pending.get(kind) or (
            kind == "backup_recovery" and self.azure_revisions
        ):
            raise ValueError(f"unverified {kind} manifest resources")

    def _take(self, kind, source, digest, *, expected_format=None):
        key = self.identity(source)
        required = self.pending.get(kind, {})
        row = required.get(key)
        if row is None or row["sha256"] != digest:
            raise ValueError(f"recovery differs from {kind} manifest resource")
        if expected_format is not None and row["resource"]["format"] != expected_format:
            raise ValueError("recovery differs from artifact format")
        del required[key]
        return row

    def retained(self, copy):
        row = self._take("voter_recovery", copy, copy["expected_sha256"])
        # Classification is not evidence of a successful cold reopen.
        row["directory_use"] = "retained"

    def voter(
        self,
        ref,
        receipt,
        report_sha256,
        final,
        *,
        node_id=None,
        rotation_plan_sha256=None,
        snapshot_pin=None,
        transition_sha256=None,
    ):
        store = receipt["stores"][ref]
        row = self._take("voter_recovery", {"ref": ref}, store["envelope_sha256"])
        row["directory_use"] = "live_voter"
        proof = {
            "report_sha256": report_sha256,
            "recovered_at": receipt["recovered_at"],
            "cluster": receipt["cluster"],
            "voter": receipt["voter"],
            "rollout": receipt["rollout"],
            "store_id": store["store_id"],
        }
        if node_id is not None:
            proof["node_id"] = node_id
        if rotation_plan_sha256 is not None:
            proof["rotation_plan_sha256"] = rotation_plan_sha256
        if snapshot_pin is not None:
            proof["raft_snapshot_rotation"] = snapshot_pin
        if transition_sha256 is not None:
            proof["transition_sha256"] = transition_sha256
        if final is not None:
            proof["membership_sha256"] = final["membership_sha256"]
            restart_membership = receipt["restart"]["membership_sha256"]
            if restart_membership != final["membership_sha256"]:
                proof["restart_membership_sha256"] = restart_membership
            proof["verified_at"] = final["verified_at"]
            proof["before_process"] = receipt["restart"]["before_process"]
            proof["after_process"] = final["processes"][receipt["voter"]]
        row["voter_recovery"] = proof

    def artifact(self, receipt, report_sha256):
        proof = receipt["verification"]
        row = self._take(
            "artifact_recovery",
            receipt,
            proof["sha256"],
            expected_format=proof["format"],
        )
        row["artifact_recovery"] = {
            "report_sha256": report_sha256,
            "recovered_at": receipt["recovered_at"],
        }

    def verified_archive(self, pin, receipt):
        self.backup(
            pin,
            receipt["archive"]["sha256"],
            receipt["audit"],
            pin["report_sha256"],
            receipt["completed_at"],
            managed_restore=receipt.get("managed_restore"),
            lite_scan=receipt.get("lite_restore", {}).get("file_protection"),
        )

    def backup(
        self,
        source,
        digest,
        method,
        report_sha256,
        recovered_at,
        *,
        native_restore=None,
        native_primary_restore=None,
        tenant_restore=None,
        managed_restore=None,
        lite_scan=None,
    ):
        ref = source.get("ref")
        revisions = self.azure_revisions.get(ref, ())
        if revisions and (len(revisions) != 1 or revisions[0]["sha256"] != digest):
            raise ValueError("Azure revision requires a distinct matching restore")
        row = self._take("backup_recovery", source, digest)
        row["backup_recovery"] = {
            "method": method,
            "report_sha256": report_sha256,
            "recovered_at": recovered_at,
        }
        if native_restore is not None:
            row["backup_recovery"]["native_restore"] = native_restore
        if tenant_restore is not None:
            row["backup_recovery"]["tenant_restore"] = tenant_restore
        if native_primary_restore is not None:
            row["backup_recovery"]["native_primary_restore"] = native_primary_restore
        # Keep temporary wrapping keys and probe contents out of the manifest.
        if managed_restore is not None:
            row["backup_recovery"]["managed_restore"] = {
                "directory_key_required": managed_restore["directory_key_required"],
                "wrong_directory_owner_rejected": managed_restore[
                    "wrong_directory_owner_rejected"
                ],
                "checks_sha256": managed_restore["checks_sha256"],
                "verified_probe_count": managed_restore["verified_probe_count"],
                "managed_table_count": len(managed_restore["tables"]),
                "ordinary_table_count": len(managed_restore["ordinary_tables"]),
            }
        if lite_scan is not None:
            row["backup_recovery"]["lite_restore"] = {
                "documents": lite_scan["documents"]
            }
        if revisions:
            # Only propagate the sanitized local observation after consuming
            # its exact receipt. This is one restore of the downloaded copy.
            revisions[0]["backup_recovery"] = row["backup_recovery"]
            del self.azure_revisions[ref]
        return row["backup_recovery"]
