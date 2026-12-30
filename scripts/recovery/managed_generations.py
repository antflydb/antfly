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

"""Reconcile stopped managed Raft owners with their independent key receipts."""

import hashlib
import os
import re
import stat
import struct
from pathlib import Path
from typing import NamedTuple

from recovery.evidence import file_generation, hash_generation, validate_data_root
from recovery.key_dependency import (
    MANAGED_PRIMARY_FORMAT,
    ORDINARY_STATE_FORMAT,
    ORDINARY_STATE_TREES,
    PHYSICAL_FORMAT,
    RAFT_DIRECTORY_ROLES,
    physical_descriptors,
)
from recovery.replica_directories import MANAGED_GENERATION_DIRS as GENERATION_DIRS
from recovery.replica_directories import standalone_metadata_store


CHECKPOINT_STAGING = "managed-checkpoint-staging"
# Reserved private names from StagedFile, PrivateRestoreFile,
# NativeFile.prepareCompactImage and the portable generation writer.
LITE_STAGE = re.compile(
    r"\.(?:antfly-protected|antfly-lite-restore|aflite-compact)-[0-9a-f]{32}"
    r"|\.lite-[0-9a-f]{32}\.portable-restore-[0-9a-f]{32}\.aflite(?:\.resize)?"
)


class ManagedCoverageError(ValueError):
    """Stable refusal reason shared by local collection and mounted replay."""


class SelectorCut(NamedTuple):
    index: int
    term: int
    manifest_sha256: str
    rotation_sequence: int | None


class _SelectorTarget(NamedTuple):
    voter: Path
    cohort: str
    file_id: str
    cut: SelectorCut


GROUP = re.compile(r"group-([1-9][0-9]{0,19})")
NODE = re.compile(r"node-[1-9][0-9]{0,19}")
PREVIOUS = re.compile(r"cohort-previous-([a-f0-9]{64})\.afse")
SUCCESSOR = re.compile(r"group-([1-9][0-9]{0,19})-([a-f0-9]{64})-([a-f0-9]{32})")
LOCK_SUFFIXES = (".antfly-generation.lock", ".antfly-generation-prepare.lock")
# Shared Raft and QuePaxa root lock. Unlike a Lite sidecar, it must be empty.
REPLICA_ROOT_LOCK = "quepaxa-replica.lock"
JOURNAL_LOCKS = ("writer.lock", "wal.lock")
OWNER_LOCKS = {
    *JOURNAL_LOCKS,
    "primary.aflite.lock",
    "primary.aflite.aflite-lock",
    ".aflite-lease-publication.lock",
}
SELECTOR = "raft_cohort_selection"
CAPTURE = "raft_rotation_capture"
SELECTOR_FIELDS = SelectorCut._fields
CURRENT_SELECTOR = "cohort-selection.afse"
VERIFIED_STATUSES = {
    "verified",
    "requires_key",
    "verified_other_key",
    "uses_retiring_archive_cipher",
}


def node_group(path):
    if NODE.fullmatch(path.name) and (match := GROUP.fullmatch(path.parent.name)):
        return int(match[1])
    return None


def check_voter_binding(item, path):
    """Recreate primary_key_policy.Binding for the canonical stopped voter."""
    pin = item["managed_raft_binding"]
    group = node_group(path)
    if (
        item["format"] != ORDINARY_STATE_FORMAT
        or "disposition" in item
        or not group
        or ".." in Path(item["path"]).parts
        or not isinstance(pin, dict)
        or pin.keys()
        != {
            "metadata_incarnation",
            "metadata_group_id",
            "primary_policy",
            "root_id",
            "table_id",
            "shard_id",
            "range_id",
        }
    ):
        raise ManagedCoverageError("invalid_managed_raft_binding")
    for key in ("metadata_incarnation", "primary_policy", "root_id"):
        value = pin[key]
        if (
            not isinstance(value, str)
            or not re.fullmatch("[a-f0-9]{32}", value)
            or not int(value, 16)
        ):
            raise ManagedCoverageError("invalid_managed_raft_binding")
    node = int(path.name.removeprefix("node-"))
    namespace = (pin["table_id"], pin["shard_id"], pin["range_id"])
    metadata = pin["metadata_group_id"]
    if group == metadata or any(
        type(value) is not int or not 0 < value < 2**64
        for value in (group, metadata, node, *namespace)
    ):
        raise ManagedCoverageError("invalid_managed_raft_binding")
    desc = item["descriptor"]
    cluster = pin["metadata_incarnation"].encode("ascii")
    policy = bytes.fromhex(pin["primary_policy"])
    physical = b"physical-namespace/v1" + struct.pack(">QQQ", *namespace)
    # The checkpoint stores a little-endian u128. Binding.addInt uses big endian.
    prefix = (
        b"antfly/node-primary-key-policy/v1"
        + policy
        + cluster
        + bytes.fromhex(pin["root_id"])[::-1]
        + struct.pack(">Q", group)
    )
    suffix = struct.pack(">Q", node) + physical
    wal = hashlib.sha256(prefix + b"consensus-wal" + suffix).hexdigest()
    apply = hashlib.sha256(prefix + b"data-apply" + suffix).hexdigest()[:32]
    if (
        desc["group"] != group
        or desc.get("wal_owner") != wal
        or desc.get("apply_scope") != apply
    ):
        raise ManagedCoverageError("managed_raft_owner_mismatch")
    if desc["snapshots"]:
        portable = hashlib.sha256(
            b"antfly/portable-raft-snapshot-key-policy/v1"
            + cluster
            + policy
            + struct.pack(">QQ", metadata, group)
            + physical
        ).hexdigest()[:32]
        if desc.get("scope") != portable:
            raise ManagedCoverageError("managed_raft_transfer_scope_mismatch")


def managed_snapshot_owners(root, items, base, receipts, snapshot_files):
    """Only a verified ordinary-state aggregate can own managed snapshots."""
    # A fleet replay has the independent inventory and native receipts, but
    # need not have access to the volume. Reconcile its selectors there too.
    if snapshot_files is None:
        _check_recorded_selectors(root, items, base, receipts)
    covered = set()
    envelopes = {}
    directories = set()
    expected = set()
    for item in items:
        if "managed_raft_binding" not in item:
            continue
        voter = Path(os.path.abspath(base / item["path"]))
        if not voter.is_relative_to(root):
            continue
        check_voter_binding(item, voter)
        state = receipts.get(item["ref"], {}) if receipts is not None else {}
        desc = {"cohort": None, "scope": None, **item["descriptor"]}
        if (
            state.get("status") not in VERIFIED_STATUSES
            or state.get("format") != ORDINARY_STATE_FORMAT
            or state.get("expected_sha256") != item["sha256"]
            or state.get("descriptor") != desc
            or voter in covered
        ):
            raise ManagedCoverageError("unverified_managed_ordinary_state")
        physical_descriptors(state, required=True)
        covered.add(voter)
        for wrapper in state["wrappers"]:
            if wrapper["role"] in RAFT_DIRECTORY_ROLES:
                envelopes[voter / wrapper["path"]] = (
                    wrapper["key_dependency"]["member"],
                    wrapper["envelope_sha256"],
                )
        directories.add(voter / "snapshots")
        expected.update(voter / member["path"] for member in desc["snapshots"])
    if not covered:
        return covered
    # All directory controls must independently pin the same three envelopes
    # authenticated by the native ordinary-state verifier.
    pending = set(envelopes)
    for item in items:
        if item["format"] != "directory_key" or "disposition" in item:
            continue
        path = Path(os.path.abspath(base / item["path"]))
        if path not in envelopes:
            continue
        if path not in pending or envelopes[path] != (item["owner"], item["sha256"]):
            raise ManagedCoverageError("managed_raft_directory_pin_mismatch")
        pending.remove(path)
    if pending:
        raise ManagedCoverageError("missing_managed_raft_directory_pin")
    if snapshot_files is not None and expected != {
        path
        for path in snapshot_files
        if path.parent in directories or path.parent.parent in directories
    }:
        raise ManagedCoverageError("incomplete_managed_raft_snapshots")
    return covered


def selector_name(name):
    return name == CURRENT_SELECTOR or name.startswith("cohort-previous-")


def selector_cut(row, *, required):
    """Detached copies can omit a cut. A canonical selector must bind it all."""
    if not required and not any(key in row for key in SELECTOR_FIELDS):
        return None
    if any(key not in row for key in SELECTOR_FIELDS):
        raise ManagedCoverageError("managed_selector_identity_mismatch")
    cut = SelectorCut(*(row[key] for key in SELECTOR_FIELDS))
    numbers = (cut.index, cut.term)
    if cut.rotation_sequence is not None:
        numbers += (cut.rotation_sequence,)
    if (
        any(type(n) is not int or not 0 < n < 2**64 for n in numbers)
        or not isinstance(cut.manifest_sha256, str)
        or not re.fullmatch("[0-9a-f]{64}", cut.manifest_sha256)
    ):
        raise ManagedCoverageError("managed_selector_identity_mismatch")
    return cut


def _managed_table_file(path):
    # Retained copies can keep the serving basename in a different
    # directory or move to a new name beside the serving primary.
    return path.name.endswith(".aflite") and "managed-tables" in path.parts


def track_managed_member(path):
    """Pin controls even when the generic envelope walk skips regular files."""
    return (
        path.name in GENERATION_DIRS
        or LITE_STAGE.fullmatch(path.name) is not None
        or path.name == CHECKPOINT_STAGING
        or path.parent.name == CHECKPOINT_STAGING
        or path.parent.name in GENERATION_DIRS
        or _managed_table_file(path)
        or path.name
        in (
            "primary.aflite",
            "cohort.manifest",
            "root_identity.checkpoint",
            REPLICA_ROOT_LOCK,
        )
        or selector_name(path.name)
        or path.name.startswith(".cohort-selection")
        or path.name.endswith(".managed-bootstrap.lock")
        or owner_lock(path)
    )


def owner_lock(path):
    return path.name in OWNER_LOCKS and (
        not GENERATION_DIRS.isdisjoint(path.parts)
        or standalone_metadata_store(path.parent)
        or "managed-apply" in path.parts
        or "managed-tables" in path.parts
        or "state-wal" in path.parts
    )


def require_idle(path, generation, *, allow_payload=False):
    """Probe an existing lock without creating a file or waiting for an owner."""
    try:
        import fcntl
    except ImportError:
        raise ManagedCoverageError("managed_generation_lock_unavailable") from None
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or file_generation(info) != generation:
            raise ManagedCoverageError("managed_generation_lock_changed")
        if path.name not in OWNER_LOCKS and (
            (info.st_size and not allow_payload) or info.st_nlink != 1
        ):
            raise ManagedCoverageError("invalid_managed_generation_lock")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ManagedCoverageError("managed_generation_in_use") from None
    finally:
        os.close(fd)


def physical_generations(source, *, ordinary=False, visit_file=None):
    """Pin one stopped tree and verify the owner locks throughout its walk."""
    root_lock = source / REPLICA_ROOT_LOCK
    pending = [source]
    observed = []
    if ordinary:
        root = source.lstat()
        if not stat.S_ISDIR(root.st_mode):
            raise ValueError("expected an ordinary Raft node directory")
        observed.append((source, file_generation(root)))
        if source.parent.name in GENERATION_DIRS or os.path.lexists(
            source / "cohort.manifest"
        ):
            raise ManagedCoverageError("managed_physical_generation_required")
        pending = [source / name for name in ORDINARY_STATE_TREES]
        if os.path.lexists(root_lock):
            pending.append(root_lock)
    while pending:
        path = pending.pop()
        info = path.lstat()
        if path == root_lock:
            require_idle(path, file_generation(info))
        elif stat.S_ISDIR(info.st_mode):
            for child in path.iterdir():
                if len(observed) + len(pending) >= 65_536:
                    raise ValueError("too many physical generation members")
                pending.append(child)
        elif path == source or not stat.S_ISREG(info.st_mode):
            raise ValueError("unexpected physical generation file type")
        elif path.name in OWNER_LOCKS:
            require_idle(path, file_generation(info))
        if visit_file is not None and stat.S_ISREG(info.st_mode):
            visit_file(path, info.st_size)
        observed.append((path, file_generation(info)))
    return observed


def register(receipts, path, item, audit):
    """Only authenticated, non-destroyed rows can cover a present artifact."""
    fmt = item["format"]
    if "disposition" in item or audit.get("status") not in VERIFIED_STATUSES:
        return
    if fmt == "directory_key" and "managed_checkpoint_journal" in item:
        # The operator chooses its own directory. Bind lock ownership to
        # the approved envelope rather than a directory naming convention.
        binding = (item["owner"], item["sha256"])
    elif fmt == CAPTURE:
        if path.parent.name != "cohort-rotation-input":
            return
        binding = {key: item[key] for key in ("group", "sequence")}
    elif fmt == SELECTOR:
        if not selector_name(path.name) or not node_group(path.parent):
            return
        binding = {key: item[key] for key in ("group", "cohort", "file_id")}
        binding.update(phase=audit.get("phase"), cut=selector_cut(audit, required=True))
    elif fmt in (ORDINARY_STATE_FORMAT, PHYSICAL_FORMAT, MANAGED_PRIMARY_FORMAT):
        binding = item.get("descriptor", {})
    else:
        return
    receipt = (fmt, binding)
    if receipts.setdefault(path, receipt) != receipt:
        raise ManagedCoverageError("conflicting_managed_generation")


def _required(receipts, path, expected, reason):
    if path not in receipts or receipts[path][0] != expected:
        raise ManagedCoverageError(reason)
    return receipts[path][1]


def _manifest(path, generations, expected):
    source = path / "cohort.manifest"
    if source not in generations or path / "primary.aflite" not in generations:
        raise ManagedCoverageError("incomplete_managed_generation")
    if expected is None:
        return
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or file_generation(info) != generations[source]
        ):
            raise ManagedCoverageError("managed_generation_manifest_changed")
        if (
            hash_generation(stream, info.st_size).hexdigest() != expected
            or file_generation(os.fstat(fd)) != generations[source]
        ):
            raise ManagedCoverageError("managed_generation_manifest_changed")


def _generation(path, descriptor, generations):
    """An independently authenticated cut must describe this physical owner."""
    parent = path.parent
    group = descriptor["group"]
    if parent.name == "managed-incoming":
        if path.name != f"group-{group}":
            raise ManagedCoverageError("managed_generation_identity_mismatch")
        _manifest(path, generations, None)
        return None
    if parent.name == "managed-successors":
        match = SUCCESSOR.fullmatch(path.name)
        if not match or int(match[1]) != group or match[3] != descriptor["file_id"]:
            raise ManagedCoverageError("managed_generation_identity_mismatch")
        _manifest(path, generations, match[2])
        return None
    target = _selection_target(path, descriptor)
    _manifest(path, generations, target.cut.manifest_sha256)
    return target


def _selection_target(path, descriptor):
    """Join a selector to the physical path implied by its authenticated cut."""
    parent = path.parent
    if descriptor["group"] != node_group(parent.parent):
        raise ManagedCoverageError("managed_generation_identity_mismatch")
    cut = descriptor["base_cut"]
    index, term, donor = cut["index"], cut["term"], cut["donor"]
    prefix = (
        r"rotation-([1-9][0-9]{0,19})" if parent.name == "cohort-rotation" else "cut"
    )
    match = re.fullmatch(
        rf"{prefix}-{index}-{term}-{donor}-([a-f0-9]{{64}})", path.name
    )
    if not match:
        raise ManagedCoverageError("managed_generation_identity_mismatch")
    rotation = int(match[1]) if match.lastindex == 2 else None
    return _SelectorTarget(
        parent.parent,
        descriptor["cohort"],
        descriptor["file_id"],
        SelectorCut(index, term, match[match.lastindex], rotation),
    )


def _check_recorded_selectors(root, items, base, receipts):
    records = {}
    for item in items:
        fmt = item["format"]
        if fmt not in (SELECTOR, PHYSICAL_FORMAT) or "disposition" in item:
            continue
        path = Path(os.path.abspath(base / item["path"]))
        if not path.is_relative_to(root):
            continue
        if fmt == SELECTOR:
            if not selector_name(path.name) or not node_group(path.parent):
                continue
        elif path.parent.name not in ("cohort-recovery", "cohort-rotation"):
            continue
        audit = (receipts or {}).get(item["ref"], {})
        if audit.get("status") not in VERIFIED_STATUSES:
            raise ManagedCoverageError("unverified_managed_generation")
        register(records, path, item, audit)
    selectors, selected = {}, set()
    for path, (fmt, binding) in records.items():
        if fmt == SELECTOR:
            selectors[path] = binding
        else:
            selected.add(_selection_target(path, binding))
    _check_selectors(selectors, selected)


def _check_selectors(selectors, selected):
    for path, pin in selectors.items():
        old = PREVIOUS.fullmatch(path.name)
        if pin["group"] != node_group(path.parent) or (
            path.name != CURRENT_SELECTOR and (not old or old[1] != pin["cohort"])
        ):
            raise ManagedCoverageError("managed_selector_identity_mismatch")
        if pin["phase"] != "selected":
            raise ManagedCoverageError("managed_selector_fenced")
        target = _SelectorTarget(path.parent, pin["cohort"], pin["file_id"], pin["cut"])
        if target not in selected:
            raise ManagedCoverageError("missing_managed_selector_target")

    # A crash between retainSelector and publication leaves the same valid
    # old marker at both names. Only an advancing successor proves cutover.
    for path, pin in selectors.items():
        if path.name == CURRENT_SELECTOR:
            continue
        current = selectors.get(path.with_name(CURRENT_SELECTOR))
        if (
            not current
            or current["cohort"] == pin["cohort"]
            or current["file_id"] == pin["file_id"]
            or current["cut"].index <= pin["cut"].index
            or current["cut"].term < pin["cut"].term
        ):
            raise ManagedCoverageError("managed_selector_publication_incomplete")


def check_managed_generations(generations, receipts):
    """Apply identical coverage rules to a stopped source and a mounted restore."""
    selected = set()
    selectors = {}
    idle_locks = set()

    def check_idle(path, version):
        require_idle(path, version)
        idle_locks.add(path)

    for path, version in generations.items():
        parent = path.parent
        name = path.name
        # A private Lite copy can survive a crash before it is installed.
        # Its wrapping keys are absent from the serving generation's receipt.
        if LITE_STAGE.fullmatch(name):
            raise ManagedCoverageError("managed_generation_staging_incomplete")
        # Donor receipts and incoming partials wrap transfer keys independently
        # of the selected generation. No existing ordinary-state or envelope
        # receipt can discharge those dependencies. Pin the empty directory,
        # and refuse even a lone partial until the owner finishes cleanup.
        if parent.name == CHECKPOINT_STAGING:
            raise ManagedCoverageError("managed_checkpoint_staging_incomplete")
        if name == CHECKPOINT_STAGING or name in GENERATION_DIRS:
            info = path.lstat()
            if not stat.S_ISDIR(info.st_mode) or file_generation(info) != version:
                raise ManagedCoverageError("invalid_managed_generation_layout")
        elif parent.name in GENERATION_DIRS:
            if (
                name.endswith(LOCK_SUFFIXES)
                or name == ".antfly-generation-cleanup.lock"
            ):
                check_idle(path, version)
                continue
            if ".restore-stage-" in name:
                raise ManagedCoverageError("managed_generation_staging_incomplete")
            if parent.name == "cohort-rotation-input":
                capture = _required(
                    receipts, path, CAPTURE, "unverified_managed_rotation_input"
                )
                if (
                    capture["group"] != node_group(parent.parent)
                    or name != f"capture-{capture['sequence']}"
                ):
                    raise ManagedCoverageError("managed_generation_identity_mismatch")
                continue
            desc = _required(
                receipts, path, PHYSICAL_FORMAT, "unverified_managed_generation"
            )
            if target := _generation(path, desc, generations):
                selected.add(target)
        elif name == "managed-apply" and (group := node_group(parent)):
            desc = _required(
                receipts,
                parent,
                ORDINARY_STATE_FORMAT,
                "unverified_managed_ordinary_state",
            )
            if desc["group"] != group:
                raise ManagedCoverageError("managed_generation_identity_mismatch")
        elif _managed_table_file(path):
            _required(
                receipts, path, MANAGED_PRIMARY_FORMAT, "unverified_managed_primary"
            )
        elif selector_name(name) and node_group(parent):
            selectors[path] = _required(
                receipts, path, SELECTOR, "unverified_managed_selector"
            )
        elif name.startswith(".cohort-selection") and node_group(parent):
            if name != ".cohort-selection.lock":
                raise ManagedCoverageError("managed_selector_publication_incomplete")
            check_idle(path, version)
        elif name.endswith(".managed-bootstrap.lock") and GROUP.fullmatch(parent.name):
            check_idle(path, version)
        elif name == REPLICA_ROOT_LOCK and parent in receipts:
            if receipts[parent][0] in (ORDINARY_STATE_FORMAT, PHYSICAL_FORMAT):
                check_idle(path, version)
        elif owner_lock(path) or (
            name in JOURNAL_LOCKS and parent / "directory.key" in receipts
        ):
            check_idle(path, version)
    _check_selectors(selectors, selected)
    return idle_locks


def check_directory(generations, base, members, by_ref):
    receipts = {}
    for item in members:
        source = base / item["path"]
        path = Path(os.path.abspath(source))
        register(receipts, path, item, by_ref[item["ref"]])
        if "managed_raft_binding" in item and path.parent.parent in generations:
            validate_data_root(
                path.parent.parent,
                generations,
                {},
                item["managed_raft_binding"]["root_id"],
            )
        if (
            path in receipts
            and path in generations
            and source.resolve(strict=True) != path
        ):
            raise ManagedCoverageError("managed_generation_path_mismatch")
    check_managed_generations(generations, receipts)


def _replica_root(path, fmt):
    # Private handoff directories are siblings of group-N, not children
    # of an ordinary node or selected generation. A narrower walk can
    # never establish their absence.
    if fmt == ORDINARY_STATE_FORMAT and node_group(path):
        return path.parent.parent
    for member in path.parents:
        if member.name in ("managed-incoming", "managed-successors", "managed-tables"):
            return member.parent
        if member.name in (
            "cohort-recovery",
            "cohort-rotation",
            "cohort-rotation-input",
            "managed-apply",
        ) and node_group(member.parent):
            return member.parent.parent.parent
    if fmt == SELECTOR and selector_name(path.name) and node_group(path.parent):
        return path.parent.parent.parent
    return None


def scope_claims(base, items, roots, *, members=None):
    """Bind managed receipts to the same stopped root across fleet replay."""
    roots = set(roots)
    claims, missing = {}, set()
    for item in items:
        fmt = item["format"]
        if "disposition" in item or fmt not in (
            PHYSICAL_FORMAT,
            ORDINARY_STATE_FORMAT,
            MANAGED_PRIMARY_FORMAT,
            SELECTOR,
            CAPTURE,
            "directory_key",
        ):
            continue
        path = Path(os.path.abspath(base / item["path"]))
        base_root = _replica_root(path, fmt)
        if base_root is None:
            continue
        if members is not None:
            members[item["ref"]] = path, base_root, fmt, item["sha256"]
        covered = False
        for root in (base_root, *base_root.parents):
            if root in roots:
                claims.setdefault(root, []).append(item["ref"])
                covered = True
        if not covered:
            missing.add(base_root)
    return {root: sorted(refs) for root, refs in claims.items()}, missing


def record_coverage(base, items, rows):
    indexed = {Path(row["path"]): row for row in rows}
    claims, missing = scope_claims(base, items, indexed)
    for root, refs in claims.items():
        if indexed[root]["status"] == "verified":
            indexed[root]["managed_generation_refs"] = refs
    for root in sorted(missing):
        rows.append(
            dict(
                path=str(root),
                status="unverified",
                reason="managed_generation_scope_required",
            )
        )


def require_coverage(base, items, rows):
    """Validate local references and bind the physical members for fleet replay."""
    indexed = {Path(row["path"]): row for row in rows}
    members = {}
    claims, missing = scope_claims(base, items, indexed, members=members)
    if missing or any(
        row.get("managed_generation_refs", []) != claims.get(root, [])
        for root, row in indexed.items()
    ):
        raise ManagedCoverageError("incomplete_managed_generation_coverage")

    # A rewrap can replace a capture or selector without changing a single
    # directory.key. References are local to each inventory, so compare paths
    # and authenticated bytes, including complete walks with no managed members.
    bindings = [
        (("managed_member", path), (owner, fmt, digest))
        for path, owner, fmt, digest in members.values()
    ]
    for root in indexed:
        paths = frozenset(members[ref][0] for ref in claims.get(root, ()))
        bindings.append((("managed_walk", root), paths))
    return bindings
