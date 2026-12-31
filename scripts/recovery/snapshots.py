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

"""Provider-specific identities for fleet snapshot recovery."""

import hashlib
import os
import stat
import struct
from collections import Counter, OrderedDict
from itertools import chain
from pathlib import Path

from recovery import (
    managed_generations,
    operation_control,
    quepaxa_siblings,
    raft_transfer,
)
from recovery.generations import DirectoryListing, current_generations, path_absent
from recovery.standby_inventory import (
    PLAINTEXT_METADATA,
    SEED_NAMES,
    TOPOLOGY,
    conflicting_metadata,
    credential_member,
    standby_generation_scope,
    verify_mounted_standby,
)
from recovery.standby_seed import SEEDS
from recovery.archives import repository_member_digest
from recovery.index_controls import (
    WAL_CONTROLS,
    SecondaryInventory,
    VectorInventory,
    native_member,
    posting_authority,
    secondary_envelopes,
)
from recovery.native_return import (
    RETURN_FILES,
    require_return_coverage,
    validate_members as validate_return_members,
)
from recovery.key_dependency import (
    DIRECTORY_REPORTS,
    MANAGED_PRIMARY_FORMAT,
    NATIVE_PRIMARY_AFE_FORMAT,
    NATIVE_RETURN_BUNDLE_FORMAT,
    ORDINARY_STATE_FORMAT,
    ORDINARY_STATE_TREES,
    RAFT_CAPTURE_FILES,
    PHYSICAL_FORMAT,
    RAFT_STATE_LOCAL_ROLES,
    RAFT_DIRECTORY_ROLES,
    RAFT_TRANSFER_FORMAT,
    ROOT_MEMBERS,
    apply_group_key_path,
    checkpoint_run_ids,
    quepaxa_package_digest,
    restore_decoder_owner,
    restore_spool_paths,
)
from recovery.quepaxa import CATALOG_STORES, initial_catalog_root
from recovery.quepaxa_journals import (
    REBUILD_PENDING,
    HISTORY_PACKAGE,
    SELECTOR_NAME,
    SNAPSHOT_NAME,
    resolve_generation,
    resolve_catalog_generation,
    transfer_member,
)
from recovery.replica_directories import (
    CATALOG_JOBS,
    live_table_root,
    standby_activation_root,
)
from recovery.retained_inventory import (
    RESTORE_DECODER_STAGE,
    RESTORE_SOURCE,
    check_detached_raft_snapshot,
    match_history_pin,
    primary_spool_member,
    require_settled_raft_transport,
    reserved_raft_snapshot_root,
    restore_primary_envelopes,
    restore_source_envelopes,
    restore_spool_inventory,
    rewrite_frame_owners,
)
from recovery.evidence import (
    check_catalog_generation,
    auth_root_id,
    root_checkpoint_digest,
    canonical_json_sha256,
    enrollment_envelopes,
    file_generation,
    hash_generation,
    inherited_journal_marker,
    string_set,
    timestamp,
)

GCP_DISK = "gcp-disk-retirement"
EBS = "ebs-retirement"
VAULTS = "backup-vault-retirement"

HISTORY_ROOT = "quepaxa-history-archives"
HISTORY_MANIFEST = "archive.v1.json"


def backup_point_identity(owner, arn):
    """Use the same physical identity for vault topology, keys and restores."""
    # EC2 snapshot ARNs can omit the account. In an owning vault the
    # audit account identifies that snapshot owner.
    _, _, service, region, account, resource = arn.split(":", 5)
    if service == "ec2" and resource.startswith("snapshot/"):
        return EBS, region, account or owner, resource.removeprefix("snapshot/")
    return VAULTS, arn


def _compute_collection(copy):
    # A region name can itself be "disks" or "snapshots".
    return copy["resource"].rpartition("/")[0].rpartition("/")[2]


def snapshot_identities(report, source):
    """Bind immutable provider identities across independent restore audits."""
    if report["audit"] == GCP_DISK:
        if _compute_collection(source) != "snapshots":
            raise ValueError(
                "a Compute Engine disk cannot attest an immutable snapshot"
            )
        yield GCP_DISK, report["project"], source["resource"], source["id"]
        return
    if report["audit"] == EBS:
        if "volume_id" in source:
            raise ValueError("an EBS volume cannot attest an immutable snapshot")
        yield EBS, report["region"], report["account_id"], source["snapshot_id"]
        return
    yield backup_point_identity(report["account_id"], source["recovery_point_arn"])


def snapshot_entries(reports):
    """Yield immutable recovery points, excluding live volumes and disks."""
    for scope, (entry, audit, _) in reports.items():
        if entry["audit"] == EBS:
            for snapshot in audit["snapshots"]:
                yield (
                    (scope, snapshot["snapshot_id"]),
                    (
                        snapshot["kms_key_arn"],
                        sorted(snapshot["associated_kms_key_arns"]),
                    ),
                )
        elif entry["audit"] == VAULTS:
            for vault in audit["vaults"]:
                for point in vault["recovery_points"]:
                    yield (
                        (scope, vault["vault_arn"], point["recovery_point_arn"]),
                        (
                            point["kms_key_arn"],
                            [],
                        ),
                    )
        elif entry["audit"] == GCP_DISK:
            for copy in audit["copies"]:
                if _compute_collection(copy) == "snapshots":
                    yield (
                        (scope, audit["project"], copy["resource"], copy["id"]),
                        (
                            copy["kms_key_name"],
                            [],
                        ),
                    )


def snapshot_inventory(reports):
    return dict(snapshot_entries(reports))


def _volume_entries(reports):
    for scope, (entry, audit, _) in reports.items():
        if entry["audit"] == EBS:
            for volume in audit["volumes"]:
                identity = scope, "volume_id", volume["volume_id"]
                yield identity, (volume["kms_key_arn"], [])
        elif entry["audit"] == GCP_DISK:
            for disk in audit["copies"]:
                if _compute_collection(disk) == "disks":
                    identity = scope, audit["project"], disk["resource"], disk["id"]
                    yield identity, (disk["kms_key_name"], [])


def _recovery_source(mode, row):
    """Use the same provider identity in the approved plan and the cold-read receipt."""
    scope, source = row["scope_id"], row["source"]
    if not isinstance(source, dict):
        raise ValueError("invalid snapshot or volume source")
    if mode == GCP_DISK and source.keys() == {"project", "resource", "id"}:
        return scope, source["project"], source["resource"], source["id"]
    if mode == EBS and source.keys() == {"snapshot_id"}:
        return scope, source["snapshot_id"]
    if mode == EBS and source.keys() == {"volume_id"}:
        return scope, "volume_id", source["volume_id"]
    if mode == VAULTS and source.keys() == {"vault_arn", "recovery_point_arn"}:
        return scope, source["vault_arn"], source["recovery_point_arn"]
    raise ValueError("invalid snapshot or volume source")


def match_volume_uses(reports, recovery):
    """Join every audited disk to live voter stores or one isolated cold restore.

    The trusted voter plan supplies the attachment map. Provider KMS metadata
    alone cannot distinguish a detached generation from a serving volume.
    """
    remaining = dict(_volume_entries(reports))
    if not remaining and "volume_uses" not in recovery:
        return {}, {}
    uses = recovery.get("volume_uses")
    if not isinstance(uses, list) or not uses or len(uses) != len(remaining):
        raise ValueError("volume_uses must cover every audited disk and volume")
    unclaimed = {
        (voter["scope_id"], ref)
        for voter in recovery["roster"]
        for ref in voter["stores"]
    }
    live = {}
    retained = recovery.get("retained_directories", {})
    destinations = set()
    restores = {}
    for row in uses:
        fields = {"scope_id", "source", "use", "local_scope_id"}
        if not isinstance(row, dict) or row.keys() - {"stores"} != fields:
            raise ValueError("invalid volume use")
        local = row["local_scope_id"]
        entry, audit, _ = reports[row["scope_id"]]
        identity = _recovery_source(entry["audit"], row)
        if identity not in remaining:
            raise ValueError("duplicate or unaudited disk or volume")
        keys = remaining.pop(identity)
        if row["use"] == "live":
            stores = {(local, ref) for ref in string_set(row.get("stores"))}
            if not stores or not stores <= unclaimed:
                raise ValueError("missing or reused live voter store for volume")
            unclaimed.difference_update(stores)
            live.update(dict.fromkeys(stores, timestamp(audit["completed_at"])))
        elif (
            row["use"] == "retained"
            and "stores" not in row
            and local in retained
            and local not in destinations
        ):
            destinations.add(local)
            restores[identity] = (keys, local)
        else:
            raise ValueError("invalid volume use or reused retained volume scope")
    return live, restores


def snapshot_observation(mode, row, fields):
    """Parse the provider-specific fields of a pinned restore receipt."""
    identity = _recovery_source(mode, row)
    if mode == GCP_DISK:
        if row.keys() != fields | {"kms_key_name"}:
            raise ValueError("invalid Compute Engine snapshot observation")
        return identity, (row["kms_key_name"], [])
    if row.keys() != fields | {"kms_key_arn", "associated_kms_key_arns"}:
        raise ValueError("invalid snapshot recovery observation")
    return identity, (
        row["kms_key_arn"],
        sorted(string_set(row["associated_kms_key_arns"])),
    )


def retained_copy_identity(copy):
    """Bind independently changing sidecars to one physical copy."""
    # A replacement or interrupted restore can change its transfer package,
    # selector or spool keys while preserving the live directory.key.
    return (
        copy["format"],
        copy["expected_sha256"],
        copy.get("envelope_sha256"),
        copy.get("authority_sha256"),
        copy.get("inherited_journal_marker_sha256"),
        copy.get("quepaxa_history", {}).get("manifest_sha256"),
        canonical_json_sha256(copy["quepaxa_generation"])
        if "quepaxa_generation" in copy
        else None,
        copy.get("quepaxa_package_sha256"),
        tuple(
            sorted(
                (scope, proof["sha256"])
                for scope, proof in copy.get("restore_spools", {}).items()
            )
        ),
    )


def restored_contents(copies):
    """An immutable restore preserves each payload and its envelope together."""
    return Counter(
        retained_copy_identity(copy)
        for copy in copies
        if copy["status"] != "destruction_confirmed"
    )


def check_shared_contents(mounts):
    """Only materialize a comparison index for a shared recovery point."""
    if len(mounts) < 2:
        return
    expected = restored_contents(mounts[0])
    if any(restored_contents(copies) != expected for copies in mounts[1:]):
        raise ValueError("conflicting envelope or payload coverage for one snapshot")


# Only these digests cover an individual file. Checkpoints, repositories
# and generation roots have aggregate digests and need their own verifiers.
PAYLOAD_FILES = (
    DIRECTORY_REPORTS
    - {"directory_key", "directory_primary_checkpoint", "directory_index_checkpoint"}
) | {
    "afe",
    *SEEDS,
    "managed_afe",
    NATIVE_PRIMARY_AFE_FORMAT,
    "aflite",
    "raft_snapshot",
    RAFT_TRANSFER_FORMAT,
    MANAGED_PRIMARY_FORMAT,
    "raft_cohort_snapshot",
    "raft_cohort_selection",
}


class MountedCheckpoints:
    """Reproduce the native checkpoint commitment without loading keys or run bodies."""

    def __init__(self, checkpoints, max_entries, reserve):
        self.cuts = checkpoints
        self.members = {}
        self.remaining_runs = {}
        for root, (envelope, item, audit) in self.cuts.items():
            ids = checkpoint_run_ids(
                audit.get("run_ids"), audit.get("run_cipher_counts")
            )
            runs = root / "runs"
            reserve(envelope)
            reserve(root / "manifest.bin")
            self.remaining_runs[runs] = len(ids)
            self.members[envelope] = None
            self.members[root / "manifest.bin"] = None
            for run in ids:
                if len(self.members) >= max_entries:
                    raise ValueError("mounted snapshot scan limit exceeded")
                member = runs / f"{run}.tbl"
                reserve(member)
                self.members[member] = None

    def check_layout(self, path, directory):
        if path in self.cuts and not directory:
            raise ValueError("expected mounted checkpoint directory")
        if path.parent in self.remaining_runs:
            if (
                directory
                or path not in self.members
                or not self.remaining_runs[path.parent]
            ):
                raise ValueError("unexpected mounted checkpoint run")
            self.remaining_runs[path.parent] -= 1
        if path.parent in self.cuts:
            _, item, _ = self.cuts[path.parent]
            if directory:
                allowed = path.name == "runs"
            else:
                allowed = path.name in {"manifest.bin", "writer.lock", "wal.lock"} or (
                    path.name == "directory.key"
                    and item["format"] == "directory_primary_checkpoint"
                )
            if not allowed:
                raise ValueError("unexpected mounted checkpoint member")

    def verify(self):
        if any(self.remaining_runs.values()) or any(
            digest is None for digest in self.members.values()
        ):
            raise ValueError("missing mounted checkpoint member")
        for root, (envelope, item, audit) in self.cuts.items():
            # Keep byte order and domain separators synchronized with
            # managed_primary_transfer.verifyCheckpointWithAnchor.
            digest = hashlib.sha256()
            manifest = self.members[root / "manifest.bin"]
            pin = manifest.hex()
            if (
                audit.get("manifest_sha256") != pin
                or item.get("manifest_sha256", pin) != pin
            ):
                raise ValueError("mounted checkpoint manifest differs from audit")
            if item["format"] == "directory_index_checkpoint":
                digest.update(b"antfly/directory-index-checkpoint/digest/v1\0")
                digest.update(item["lsm_scope"].encode() + b"\0")
                digest.update(hashlib.sha256(item["index_name"].encode()).digest())
            else:
                digest.update(b"antfly/directory-primary-checkpoint/digest/v1\0")
            wrapped = self.members[envelope]
            if wrapped.hex() != audit["envelope_sha256"]:
                raise ValueError("mounted checkpoint envelope differs from audit")
            digest.update(wrapped)
            digest.update(manifest)
            for run in audit["run_ids"]:
                operation_control.check()
                digest.update(run.to_bytes(8, "little"))
                digest.update(self.members[root / "runs" / f"{run}.tbl"])
            if digest.hexdigest() != item["sha256"]:
                raise ValueError("mounted checkpoint differs from inventory")


class MountedArtifact:
    """Replay root_audit.zig using only path-bound digests from the mount walk."""

    counter = "verified_artifact_roots"

    def __init__(self, root, item, audit):
        self.root = root
        self.trees = (root,)
        self.expected = item["sha256"]
        self.envelope = item["envelope_sha256"]
        self.count = audit["file_count"]
        self.remaining = audit["physical_bytes"]
        self.leaves = []
        self.key_seen = self.lock_seen = False

    def observe(self, path, size, digest):
        self.remaining -= size
        if self.remaining < 0 or len(self.leaves) >= self.count:
            raise ValueError("mounted artifact exceeds audited inventory")
        name = os.fsencode(path.relative_to(self.root))
        if name == b"artifact.key":
            if digest.hex() != self.envelope:
                raise ValueError("mounted artifact envelope differs from audit")
            self.key_seen = True
        elif name == b"artifact.key.lock":
            if size:
                raise ValueError("invalid mounted artifact lock")
            self.lock_seen = True
        leaf = hashlib.sha256(name)
        leaf.update(digest)
        self.leaves.append(leaf.digest())

    def verify(self):
        if (
            not (self.key_seen and self.lock_seen)
            or self.remaining
            or len(self.leaves) != self.count
        ):
            raise ValueError("incomplete mounted artifact inventory")
        self.leaves.sort()
        tree = hashlib.sha256(b"antfly/artifact-inventory/v1\0")
        for leaf in self.leaves:
            tree.update(leaf)
        if tree.hexdigest() != self.expected:
            raise ValueError("mounted artifact inventory differs from audit")


class MountedCapture:
    """Rotation input commits the intent, manifest and two streams in wire order."""

    counter = "verified_rotation_captures"

    def __init__(self, root, item, audit):
        self.root = root
        self.trees = (root,)
        self.expected = item["sha256"]
        self.members = {}

    def observe(self, path, size, digest):
        if path.parent != self.root or path.name not in RAFT_CAPTURE_FILES:
            raise ValueError("unexpected mounted rotation capture member")
        self.members[path.name] = digest

    def verify(self):
        tree = hashlib.sha256(b"antfly/raft/retained-rotation-capture/v1\0")
        for name in RAFT_CAPTURE_FILES:
            if name not in self.members:
                raise ValueError("incomplete mounted rotation capture")
            tree.update(self.members[name])
        if tree.hexdigest() != self.expected:
            raise ValueError("mounted rotation capture differs from audit")


class MountedReturnBundle:
    """Compare every restored member with the retained return inventory."""

    counter = "verified_native_return_bundles"

    def __init__(self, root, item, audit):
        self.root = root
        self.trees = (root,)
        self.expected = item["sha256"]
        self.members = {}

    def observe(self, path, size, digest):
        if (
            path.parent != self.root
            or path.name not in RETURN_FILES
            or path.name in self.members
        ):
            raise ValueError("unexpected mounted native return member")
        self.members[path.name] = {"size_bytes": size, "sha256": digest.hex()}

    def verify(self):
        validate_return_members(self.members, self.expected)


class MountedRaft:
    """Replay retained_physical_generation.zig's scoped, byte-sorted inventory."""

    counter = "verified_raft_generations"

    def __init__(self, root, item, audit):
        self.root = root
        self.expected = item["sha256"]
        self.count = audit["files"]
        self.members = []
        group = item["descriptor"]["group"]
        locations = dict(
            RAFT_STATE_LOCAL_ROLES, apply_group=apply_group_key_path(group)
        )
        owners = {root / name for name in locations.values()}
        self.envelopes = {}
        for row in audit.get("wrappers", []):
            role = row["role"]
            if role in RAFT_DIRECTORY_ROLES and "envelope_sha256" in row:
                path = root / locations[role]
                if row["path"] != locations[role] or path in self.envelopes:
                    raise ValueError("invalid mounted Raft envelope location")
                self.envelopes[path] = row["envelope_sha256"]
        if self.envelopes and self.envelopes.keys() != owners:
            raise ValueError("incomplete mounted Raft envelope evidence")
        self.locks = {
            key.with_name(name)
            for key in owners
            for name in ("wal.lock", "writer.lock")
        }
        if item["format"] == ORDINARY_STATE_FORMAT:
            self.domain = b"antfly/raft/retained-ordinary-state/v1\0"
            self.trees = [root / name for name in ORDINARY_STATE_TREES]
        else:
            self.domain = b"antfly/raft/retained-physical-generation/v1\0"
            self.trees = [root]
            self.locks.update(
                root / name
                for name in (
                    managed_generations.REPLICA_ROOT_LOCK,
                    ".aflite-lease-publication.lock",
                    "primary.aflite.aflite-lock",
                    "primary.aflite.lock",
                )
            )

    def observe(self, path, size, digest):
        if path in self.envelopes and self.envelopes.pop(path) != digest.hex():
            raise ValueError("mounted Raft envelope differs from audit")
        if len(self.members) >= self.count:
            raise ValueError("unexpected mounted Raft member")
        self.members.append((os.fsencode(path.relative_to(self.root)), size, digest))

    def verify(self):
        if self.envelopes or len(self.members) != self.count:
            raise ValueError("incomplete mounted Raft generation")
        tree = hashlib.sha256(self.domain)
        self.members.sort()
        for name, size, digest in self.members:
            tree.update(struct.pack(">IQ", len(name), size))
            tree.update(name)
            tree.update(digest)
        if tree.hexdigest() != self.expected:
            raise ValueError("mounted Raft generation differs from audit")


# Each scan creates fresh state even when a caller reuses a validated inventory.
MOUNTED_TREES = {
    **dict.fromkeys(ROOT_MEMBERS, MountedArtifact),
    PHYSICAL_FORMAT: MountedRaft,
    ORDINARY_STATE_FORMAT: MountedRaft,
    "raft_rotation_capture": MountedCapture,
    NATIVE_RETURN_BUNDLE_FORMAT: MountedReturnBundle,
}


def _retained_copy_path(base, item):
    path = base / item["path"]
    # The unit of destruction is a single immutable manifest. Other
    # backup versions and orphaned blobs may still share this repository.
    if item["format"] == "native_repository":
        return path / "manifests" / item["sha256"]
    return path


def retained_path_bindings(base, item, audit, inventory_sha256):
    """Bind each approved local location to one generation on this audit cut.

    Use the same absolute mount namespace as directory walks. No filesystem
    probing here. A detached copy under another root is independent, even
    when the two inventories use the same relative name.
    """
    fmt = item["format"]
    if fmt == "lake_cache_key":
        # Disposable per-node caches can have identical absolute paths
        # across different hosts. Their marker digest still binds the key.
        return
    path = Path(os.path.abspath(_retained_copy_path(base, item)))
    if item.get("disposition") == "destroyed":
        yield ("retained_absence", path), None
        return
    if (fmt == "directory_key" or fmt in PAYLOAD_FILES) and (
        path.parent.name == "manifests" or path.parent.parts[-2:] == ("blobs", "sha256")
    ):
        yield ("repository_member", path), item["sha256"]
    if fmt in DIRECTORY_REPORTS:
        # Payload audits can refer to the same path on either side of a
        # rewrap. One pinned inventory must still agree on the envelope
        # used for every read. Its digest binds the key and owner across
        # inventories independently of that path (directory_bindings).
        if fmt == "directory_key":
            envelope, digest = path, item["sha256"]
        else:
            envelope = (
                path / "directory.key"
                if fmt == "directory_primary_checkpoint"
                else Path(os.path.abspath(base / item["envelope"]))
            )
            digest = audit["envelope_sha256"]
        yield ("retained_envelope", envelope, inventory_sha256), digest
        # A checkpoint retains its envelope as part of the immutable cut.
        # A standalone directory.key is itself pinned by retained_path below.
        if fmt in ("directory_primary_checkpoint", "directory_index_checkpoint"):
            yield ("retained_path", envelope), digest
    elif fmt in ROOT_MEMBERS:
        yield ("retained_path", path / "artifact.key"), item["envelope_sha256"]
    elif fmt in SEEDS and "topology_sha256" in item:
        topology = SEEDS[fmt].content(path) / TOPOLOGY
        yield ("retained_path", topology), item["topology_sha256"]
    yield ("retained_path", path), item["sha256"]


class SnapshotPaths:
    """Collect mount ownership and exact file pins from one validated inventory."""

    def __init__(self):
        self.paths = set()
        self.absences = set()
        self.envelopes = {}
        self.payloads = {}
        self.namespaces = {}
        self.standby_seeds = {}
        self.standby_roots = {}
        self.voter_wals = {}
        self.raft_snapshots = {}
        self.raft_images = set()
        self.vectors = VectorInventory()
        self.secondary = SecondaryInventory()
        self.secondary_scopes = []
        self.inherited_journals = {}
        self.history_packages = {}
        self.generation_selectors = {}
        self.initial_catalogs = {}
        self.managed_receipts = {}
        self.restore_spools = {}
        self.restore_owners = {}
        self.checkpoints = {}
        self.trees = {}

    def include(self, inventory):
        # Non-restored scopes may overlap. A later scope must never
        # silently replace a commitment from an earlier audit.
        inventory.vectors.validate()
        # Overlapping scopes cannot complete each other's index inventories.
        if inventory.secondary.primaries:
            self.secondary_scopes.append(inventory.secondary)
        self.secondary_scopes.extend(inventory.secondary_scopes)
        self.vectors.members.update(inventory.vectors.members)
        self.vectors.empty_active.update(inventory.vectors.empty_active)
        self.raft_images.update(inventory.raft_images)
        self.absences.update(inventory.absences)
        for target, pins in (
            (self.vectors.authorities, inventory.vectors.authorities),
            (self.inherited_journals, inventory.inherited_journals),
            (self.history_packages, inventory.history_packages),
            (self.generation_selectors, inventory.generation_selectors),
            (self.initial_catalogs, inventory.initial_catalogs),
            (self.managed_receipts, inventory.managed_receipts),
            (self.restore_spools, inventory.restore_spools),
            (self.restore_owners, inventory.restore_owners),
            (self.envelopes, inventory.envelopes),
            (self.payloads, inventory.payloads),
            (self.checkpoints, inventory.checkpoints),
            (self.trees, inventory.trees),
            (self.standby_seeds, inventory.standby_seeds),
            (self.standby_roots, inventory.standby_roots),
            (self.voter_wals, inventory.voter_wals),
            (self.raft_snapshots, inventory.raft_snapshots),
            (self.namespaces, inventory.namespaces),
        ):
            for path, pin in pins.items():
                if target.setdefault(path, pin) != pin:
                    raise ValueError("conflicting mounted inventory commitments")

    def register_standby(self, root, activation):
        # Every captured and installed generation shares a namespace with its
        # siblings. Reopen that namespace even if only one seed was listed.
        if self.standby_roots.setdefault(root, activation) != activation:
            raise ValueError("conflicting mounted standby roles")
        self.paths.add(root)

    def register_repository(self, root, manifests, blobs):
        # Bind both namespaces even after the last manifest was destroyed.
        # An independent scope's payload pin cannot expand this audit.
        self.paths.add(root)
        for directory, names in (
            (root / "manifests", manifests),
            (root / "blobs" / "sha256", blobs),
        ):
            members = self.namespaces.setdefault(directory, set())
            for digest in names:
                if self.payloads.setdefault(directory / digest, digest) != digest:
                    raise ValueError("conflicting snapshot payload digests")
                members.add(digest)

    def register_voter_wals(self, base, members, refs):
        """Bind each voter WAL to its own audited control set across overlapping scopes."""
        selected = set(refs)
        cuts = {}
        for item in members:
            if item["ref"] in selected and item["kind"] == "unlogged_protection":
                cuts.setdefault(
                    Path(os.path.abspath(base / item["path"])).parent / "wal", set()
                )
            elif item["ref"] in selected and item["kind"] != "wal_protection":
                path = Path(os.path.abspath(base / item["path"]))
                cuts.setdefault(path.parent, set()).add(path.name)
        for wal, names in cuts.items():
            if self.voter_wals.setdefault(wal, names) != names:
                raise ValueError("conflicting mounted voter WAL commitments")

    def register_raft_snapshots(self, voters, payloads):
        """Keep the exact audited names, including a voter's empty snapshot set."""
        cuts = {root: set() for root in voters}
        for path in payloads:
            root = path.parent
            if root.name == "retained":
                root = root.parent
            if root in cuts:
                cuts[root].add(path)
        for root, paths in cuts.items():
            if self.raft_snapshots.setdefault(root, paths) != paths:
                raise ValueError("conflicting mounted Raft snapshot coverage")
            # Transfer-only copies need a tree walk even when there is no
            # enclosing voter WAL in the inventory. Empty voter roots can
            # still be absent until the first checkpoint is published.
            if paths:
                self.paths.add(root)

    def check_raft_snapshot(self, path, directory, *, managed=False):
        if path in self.raft_snapshots:
            if not directory:
                raise ValueError("invalid mounted Raft snapshot directory")
            return
        root = path.parent
        if root.name == "retained":
            root = root.parent
        elif path.name == "retained" and directory:
            return
        # Each retained hard link has its own key dependency after rewrap.
        if root in self.raft_snapshots and (
            directory or path not in self.raft_snapshots[root]
        ):
            raise ValueError("unlisted mounted Raft snapshot")
        if (
            root not in self.raft_snapshots
            and not managed
            and (directory or path not in self.raft_images)
            and reserved_raft_snapshot_root(path, directory=directory) is not None
        ):
            raise ValueError("unlisted mounted Raft snapshot without voter WAL")

    def check_history_member(self, path, directory):
        # The publisher can leave a package in a pending archive before
        # creating wal/directory.key. Inspect the reserved names on the
        # mount, even if discovery found no envelope for this history.
        if self.generation_selectors and path.name == "directory.key":
            for parent in path.parents:
                pin = self.generation_selectors.get(parent / SELECTOR_NAME)
                if not pin:
                    continue
                base = (
                    parent
                    if pin["id"] is None
                    else parent / ("quepaxa-wal-" + pin["id"])
                )
                if (
                    "catalog_owner" in pin
                    and path in self.envelopes
                    and path.parent
                    in (
                        parent / CATALOG_STORES["metadata"],
                        parent / CATALOG_JOBS,
                    )
                ):
                    continue
                if path != base / "wal/directory.key":
                    raise ValueError("unexpected mounted QuePaxa WAL envelope")
        elif path.name in REBUILD_PENDING:
            raise ValueError("unfinished mounted QuePaxa catalog rebuild")
        elif path.name in (SELECTOR_NAME, SELECTOR_NAME + ".partial"):
            if (
                directory
                or path not in self.generation_selectors
                or self.generation_selectors[path]["id"] is None
            ):
                raise ValueError("unlisted mounted QuePaxa selector")
        elif path.name == HISTORY_MANIFEST:
            if HISTORY_ROOT in path.parts and (
                directory
                or path.with_name(HISTORY_PACKAGE) not in self.history_packages
            ):
                raise ValueError("unlisted mounted QuePaxa history manifest")
        elif transfer_member(path.name) and (
            directory or self.history_packages.get(path) is None
        ):
            # A live compaction, learner or handoff image has a transfer key
            # independent of the WAL. Do not clear retirement on WAL evidence.
            raise ValueError("unlisted mounted QuePaxa history or transfer image")

    def register_restore_sources(self, path, item, audit):
        # Include the empty set. A second scope for this live primary
        # cannot supply a missing spool dependency to an earlier audit.
        table = path.parent
        source = table.parent if table.name == "files" else table
        if RESTORE_SOURCE.fullmatch(source.name) or RESTORE_DECODER_STAGE.fullmatch(
            source.name
        ):
            # Include the outer work tree when auditing files/directory.key.
            self.paths.add(source)
        if live_table_root(table) or source.name.startswith("table-db.restore-source-"):
            owner = item.get("owner")
            if self.restore_owners.setdefault(path, owner) != owner:
                raise ValueError("conflicting mounted decoder owner")
        if path.name != "directory.key" or not live_table_root(table):
            if "restore_spools" in audit:
                raise ValueError("invalid mounted restore spool owner")
            return
        scopes = {}
        for slot, proof in audit.get("restore_spools", {}).items():
            root, key = restore_spool_paths(table, slot)
            self.paths.add(root)
            if self.payloads.setdefault(key, proof["sha256"]) != proof["sha256"]:
                raise ValueError("conflicting mounted restore spool digest")
            scopes[slot] = key
        if self.restore_spools.setdefault(table, scopes) != scopes:
            raise ValueError("conflicting mounted restore spool inventory")

    def register_generation(self, path, item, audit):
        match_history_pin(item, audit)
        pin = item["quepaxa_generation"]
        selector = path.parents[1 if pin["id"] is None else 2] / SELECTOR_NAME
        package = path.parents[1] / SNAPSHOT_NAME
        digest = item["quepaxa_package_sha256"]
        if (
            self.generation_selectors.setdefault(selector, pin) != pin
            or self.history_packages.setdefault(package, digest) != digest
            or self.payloads.setdefault(package, digest) != digest
            or (
                pin["id"] is not None
                and self.payloads.setdefault(selector, pin["selector_sha256"])
                != pin["selector_sha256"]
            )
        ):
            raise ValueError("conflicting mounted QuePaxa generation")
        # Scan the voter root, including abandoned transfers and generations,
        # even when the inventory only lists the selected WAL envelope.
        self.paths.update((selector.parent, package))
        if pin["id"] is not None:
            self.paths.add(selector)

    def verify_generations(self, observed):
        for root, generation in self.initial_catalogs.items():
            if resolve_catalog_generation(root, observed).snapshot is not None:
                raise ValueError("unexpected mounted QuePaxa catalog snapshot")
            check_catalog_generation(root, observed, generation)
        for selector, pin in self.generation_selectors.items():
            if "catalog_owner" in pin:
                selected = resolve_catalog_generation(selector.parent, observed)
                check_catalog_generation(
                    selector.parent, observed, pin["voter_generation"]
                )
            else:
                selected = resolve_generation(selector.parent, observed)
            if not selected.matches_pin(pin):
                raise ValueError("mounted QuePaxa selector differs from audit")

    def register(self, base, item, audit):
        if item.get("disposition") == "destroyed":
            self.absences.add(_retained_copy_path(base, item))
            return
        path = base / item["path"]
        managed_generations.register(self.managed_receipts, path, item, audit)
        if "managed_raft_binding" in item:
            identity = path.parent.parent / "root_identity.checkpoint"
            digest = root_checkpoint_digest(item["managed_raft_binding"]["root_id"])
            if self.payloads.setdefault(identity, digest) != digest:
                raise ValueError("conflicting mounted managed root identity")
            self.paths.add(identity)
        if identity := native_member(path):
            self.vectors.register(path, identity, item, audit)
            if "authority_sha256" in item:
                marker = path.with_name("AUTHORITY")
                pin = item["authority_sha256"]
                if self.payloads.setdefault(marker, pin) != pin:
                    raise ValueError("conflicting mounted posting authority")
                self.paths.add(marker)
        # Reject a mismatched vector identity before reserving its physical
        # path in this scope's secondary inventory.
        self.secondary.register(base, item, audit)
        self.paths.add(path)
        if item["format"] in DIRECTORY_REPORTS and "envelope" in item:
            self.paths.add(base / item["envelope"])
        if item["format"] in {
            "directory_primary_checkpoint",
            "directory_index_checkpoint",
        }:
            envelope = (
                base / item["envelope"]
                if item["format"] == "directory_index_checkpoint"
                else path / "directory.key"
            )
            if path in self.checkpoints:
                raise ValueError("duplicate snapshot checkpoint path")
            self.checkpoints[path] = (envelope, item, audit)
        elif item["format"] in MOUNTED_TREES:
            if path in self.trees:
                raise ValueError("duplicate snapshot generation root")
            self.trees[path] = (MOUNTED_TREES[item["format"]], item, audit)
        elif item["format"] == "native_repository":
            self.register_repository(
                path,
                [item["sha256"]],
                (wrapper["content_sha256"] for wrapper in audit["wrappers"]),
            )
        elif item["format"] in PAYLOAD_FILES or item["format"] == "lake_cache_key":
            if item["format"] == "raft_snapshot":
                check_detached_raft_snapshot(path, item)
                self.raft_images.add(path)
            if item["format"] in SEEDS:
                identity = item["format"], item["generation"]
                if self.standby_seeds.setdefault(path, identity) != identity:
                    raise ValueError("conflicting mounted standby generations")
                if "topology_sha256" in item:
                    topology = SEEDS[item["format"]].content(path) / TOPOLOGY
                    digest = item["topology_sha256"]
                    if self.payloads.setdefault(topology, digest) != digest:
                        raise ValueError("conflicting mounted standby topology")
                    self.paths.add(topology)
                    self.register_standby(
                        *standby_generation_scope(topology.parent, item["generation"])
                    )
            if item["format"] == "lake_cache_key":
                path = path / "encrypted-v1" / "lake-range.key"
            digest = item["sha256"]
            if self.payloads.setdefault(path, digest) != digest:
                raise ValueError("conflicting snapshot payload digests")
        elif item["format"] == "directory_key":
            if target := standby_activation_root(path.parent):
                self.register_standby(target, True)
            if root_id := auth_root_id(item.get("owner")):
                identity = path.with_name("root_identity.checkpoint")
                digest = root_checkpoint_digest(root_id)
                if self.payloads.setdefault(identity, digest) != digest:
                    raise ValueError("conflicting mounted auth identity")
                self.paths.add(identity)
            self.register_restore_sources(path, item, audit)
            if root := initial_catalog_root(path, item):
                generation = item.get("quepaxa_voter_generation")
                if (
                    generation != audit.get("quepaxa_voter_generation")
                    or self.initial_catalogs.setdefault(root, generation) != generation
                ):
                    raise ValueError("conflicting mounted QuePaxa voter generation")
                self.paths.add(root)
            if "quepaxa_generation" in item or "quepaxa_generation" in audit:
                self.register_generation(path, item, audit)
            elif path.parent.name == "wal" and path.parent.parent.name.startswith(
                "quepaxa-wal-"
            ):
                raise ValueError("missing mounted QuePaxa generation pin")
            elif path.parent.name == "wal" and path.parent.parent.name.startswith(
                "node-"
            ):
                self.paths.add(path.parent.parent)
            if HISTORY_ROOT in path.parts:
                # require_history_pin already bound the ready cut to the
                # owner. The native archive layout must name the same cut.
                if "quepaxa_history" not in item:
                    raise ValueError("missing mounted QuePaxa history pin")
                _, catalog, _, group, epoch, _ = item["owner"].split("/")
                member = (f"{group}-{epoch}", "wal", "directory.key")
                suffix = path.parts[path.parts.index(HISTORY_ROOT) + 1 :]
                if suffix not in (member, (catalog, *member)):
                    raise ValueError("mounted QuePaxa history path differs from owner")
            if "quepaxa_history" in item:
                # A retained history cut has its own manifest alongside wal/.
                # Include it in path ownership, hashing and the final recheck.
                manifest = path.parent.parent / HISTORY_MANIFEST
                digest = item["quepaxa_history"]["manifest_sha256"]
                if (
                    audit.get("quepaxa_history") != item["quepaxa_history"]
                    or self.payloads.setdefault(manifest, digest) != digest
                ):
                    raise ValueError("conflicting QuePaxa history manifest")
                self.paths.update((manifest.parent, manifest))
                # Scan the root even for full journals. A transfer introduced
                # after replay can carry independent key dependencies.
                package = manifest.with_name(HISTORY_PACKAGE)
                digest = quepaxa_package_digest(audit)
                if self.history_packages.setdefault(package, digest) != digest:
                    raise ValueError("conflicting QuePaxa history package")
                if digest is not None:
                    if self.payloads.setdefault(package, digest) != digest:
                        raise ValueError("conflicting QuePaxa package digest")
                    self.paths.add(package)
            if "inherited_journal_marker_sha256" in item:
                marker = inherited_journal_marker(path)
                digest = item["inherited_journal_marker_sha256"]
                if (
                    audit.get("inherited_journal_marker_sha256") != digest
                    or self.payloads.setdefault(marker, digest) != digest
                ):
                    raise ValueError("conflicting inherited journal evidence")
                self.inherited_journals[marker] = path
                self.paths.add(marker)
            if self.envelopes.setdefault(path, item["sha256"]) != item["sha256"]:
                raise ValueError("conflicting mounted directory envelope audits")
        else:
            raise ValueError("missing mounted verification for retained format")


def check_mounts(local_scopes, restored, *, absences=None):
    """Check lexical path ownership offline without touching the operator's mounts."""
    owners = {}
    absent = {}
    directory_roots = set()

    def claim(index, path, scope):
        operation_control.check()
        if path.anchor != "/" or ".." in path.parts or "\x00" in str(path):
            raise ValueError("ambiguous snapshot audit path")
        owner = index.setdefault(path, scope)
        # Non-restored scopes can overlap. One representative suffices.
        if owner != scope and (owner in restored or scope in restored):
            raise ValueError("reused restored audit path")

    for scope, policy, paths in local_scopes:
        roots = tuple(map(Path, policy["directory_envelope_roots"]))
        directory_roots.update(roots)
        for path in chain(paths, roots, map(Path, policy["repository_roots"])):
            claim(owners, path, scope)
        if absences:
            for path in absences.get(scope, ()):
                claim(absent, path, scope)

    # A scope may contain many files under one coverage root. Compare paths
    # across scopes, including individual files outside any directory root.
    # A negative observation also belongs to its restore, but must never
    # be opened as a live mount or supply a root for another payload.
    if not owners.keys().isdisjoint(absent):
        raise ValueError("mounted path claimed both present and destroyed")
    for path, scope in chain(owners.items(), absent.items()):
        operation_control.check()
        for parent in path.parents:
            if parent in absent and path in owners:
                raise ValueError("mounted path inside a destroyed root")
            owner = owners.get(parent, absent.get(parent))
            if owner is None or (scope not in restored and owner not in restored):
                continue
            if scope != owner or (
                path in directory_roots and parent in directory_roots
            ):
                raise ValueError("overlapping restored audit paths")
    return owners


class _MountWorkspace:
    """Bound discovery itself, including names with no inventory payload."""

    def __init__(self):
        operation_control.check()
        budget = operation_control.current()
        # Leave room for decoded controls, digest buffers and the final report.
        self.remaining = budget.memory_bytes // 4 if budget else None

    def reserve(self, path, *, extra_names=0):
        operation_control.check()
        if self.remaining is None:
            return
        # Charge before queueing a child. The fixed allowance covers the
        # generation, identity and digest indexes and listing references.
        # Include a wide-character path and its component pointers. Extra
        # names in a pinned Raft listing reuse existing Path.name strings.
        self.remaining -= (
            2048 + 4 * len(str(path)) + 16 * len(path.parts) + 128 * extra_names
        )
        if self.remaining < 0:
            raise ValueError("mounted snapshot scan exceeds memory budget")


class MountedGenerations:
    """Keep one scan's metadata until the fleet decision, without copying it."""

    def __init__(self):
        self.roots = frozenset()
        self.absences = frozenset()
        self.observed = {}
        self.idle_locks = set()
        self.directory_listings = []

    def check_absences(self):
        for path in self.absences:
            operation_control.check()
            # lstat detects even dangling leaf links. The directory may
            # itself be gone, but no surviving ancestor can be an alias.
            try:
                parent = path.parent
                if parent.resolve(strict=False) == parent and path_absent(path):
                    continue
            except InterruptedError:
                raise
            except (OSError, RuntimeError) as error:
                raise ValueError("invalid mounted payload location") from error
            raise ValueError("mounted payload claimed destroyed is present or aliased")

    def check(self):
        try:
            for path in self.roots:
                operation_control.check()
                if path.resolve(strict=True) != path:
                    raise ValueError("mounted snapshot changed during verification")
            for path, generation in self.observed.items():
                operation_control.check()
                if file_generation(path.lstat()) != generation:
                    raise ValueError("mounted snapshot changed during verification")
            if not current_generations(
                self.directory_listings, check=operation_control.check
            ):
                raise ValueError("mounted snapshot changed during verification")
            # Reacquiring an existing owner lock need not change its metadata.
            for path in self.idle_locks:
                operation_control.check()
                managed_generations.require_idle(path, self.observed[path])
            self.check_absences()
            operation_control.check()
        except InterruptedError:
            raise
        except (OSError, RuntimeError) as error:
            raise ValueError("mounted snapshot changed during verification") from error


def _discover_table_siblings(pending, max_entries, reserve):
    # Match table_sibling_snapshot's narrow audit. Staged exchanges, frozen
    # images and restore sources can each retain the last predecessor key.
    # Pin the listing without walking independently inventoried voter WALs.
    listings = {}
    roots = {
        path: owner
        for path, owner, _ in pending
        if live_table_root(path) or path.name.startswith("table-db.")
    }
    for table, owner in roots.items():
        if not live_table_root(table):
            continue
        group = table.parent
        if len(listings) + len(pending) >= max_entries:
            raise ValueError("mounted snapshot scan limit exceeded")
        reserve(group)
        fd = os.open(group, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            listings[group] = file_generation(os.fstat(fd))
            with os.scandir(fd) as entries:
                for child in entries:
                    operation_control.check()
                    if not child.name.startswith("table-db."):
                        continue
                    path = group / child.name
                    if path in roots:
                        match = RESTORE_SOURCE.fullmatch(child.name)
                        if match and match[2] and roots[path] != owner:
                            raise ValueError("conflicting mounted restore spool owner")
                        continue
                    if len(listings) + len(pending) >= max_entries:
                        raise ValueError("mounted snapshot scan limit exceeded")
                    reserve(path)
                    pending.append((path, owner, None))
        finally:
            os.close(fd)
    return listings


def verify_mounted_files(
    owners, restored, envelopes, *, inventory=None, max_entries=2**21, generations=None
):
    """Verify quiescent local copies on one host, including unlisted children."""
    workspace = _MountWorkspace()
    inventory = inventory or SnapshotPaths()
    if len(inventory.absences) > max_entries:
        raise ValueError("mounted snapshot scan limit exceeded")
    max_entries -= len(inventory.absences)
    for path in inventory.absences:
        workspace.reserve(path)
    pending = []
    for path, owner in owners.items():
        operation_control.check()
        if any(parent in owners for parent in path.parents):
            continue
        if len(pending) >= max_entries:
            raise ValueError("mounted snapshot scan limit exceeded")
        workspace.reserve(path)
        pending.append((path, owner, None))
    for path, _, _ in pending:
        operation_control.check()
        try:
            resolved = path.resolve(strict=True)
        except RuntimeError as error:
            raise ValueError("invalid snapshot path") from error
        if resolved != path:
            raise ValueError("snapshot path must be physical")
    scan = MountedGenerations() if generations is None else generations
    if scan.roots or scan.observed or scan.absences:
        raise ValueError("mounted snapshot generations already in use")
    scan.absences = frozenset(inventory.absences)
    scan.check_absences()
    scan.roots = frozenset(path for path, _, _ in pending)
    observed = scan.observed
    listings = _discover_table_siblings(pending, max_entries, workspace.reserve)
    max_entries -= len(listings)
    restore_sources = {}
    identities = {}
    links = Counter()
    # Retained snapshots and immutable index runs can have many names.
    # Bound digest reuse to this scan and retain no file data or descriptors.
    linked_digests = OrderedDict()
    historical_metadata = []
    inventory.vectors.validate()
    # Recheck publication names at the final decision even on filesystems
    # where a new entry need not advance the directory timestamps.
    if len(inventory.raft_snapshots) > max_entries:
        raise ValueError("mounted snapshot scan limit exceeded")
    voters = {
        root
        for path in envelopes
        if (root := quepaxa_siblings.voter(path)) in scan.roots
    }
    for group in {root.parent for root in voters}:
        pins, max_entries = quepaxa_siblings.observe(
            group, voters, max_entries, reserve=workspace.reserve
        )
        scan.directory_listings.extend(pins)
    for root, paths in inventory.raft_snapshots.items():
        workspace.reserve(root, extra_names=len(paths))
        scan.directory_listings.extend(raft_transfer.directory_pins(root, paths))
    listed = {
        path
        for path, pin in scan.directory_listings
        if isinstance(pin, DirectoryListing)
    }
    payloads = inventory.payloads
    checkpoints = MountedCheckpoints(
        inventory.checkpoints, max_entries, workspace.reserve
    )
    aggregates = []
    trees = {}
    for path, (verifier, item, audit) in inventory.trees.items():
        aggregate = verifier(path, item, audit)
        aggregates.append(aggregate)
        for root in aggregate.trees:
            if root in trees:
                raise ValueError("duplicate mounted inventory tree")
            trees[root] = aggregate
    aggregate_only = object()
    checked = checked_local = checked_payloads = local_payloads = 0
    while pending:
        operation_control.check()
        path, scope, aggregate = pending.pop()
        if len(observed) >= max_entries:
            raise ValueError("mounted snapshot scan limit exceeded")
        if path in scan.absences:
            raise ValueError("mounted payload claimed destroyed is present")
        info = path.lstat()
        parent = path.parent
        generation = file_generation(info)
        # A mounted restore cannot prove recovery of a subtree or file
        # supplied by another filesystem. Compare each parent edge, allowing
        # separate top-level mounts and ordinary live multi-volume scopes.
        if (
            scope in restored
            and path not in scan.roots
            and parent in observed
            and observed[parent][0] != generation[0]
        ):
            raise ValueError("restored snapshot crosses filesystem boundary")
        if path.name.casefold() == PLAINTEXT_METADATA:
            historical_metadata.append(path)
        if (
            conflicting_metadata(path, inventory.standby_seeds)
            or credential_member(path)
            and (
                path not in inventory.standby_seeds
                or inventory.standby_seeds[path][0] != SEED_NAMES.get(path.name)
                or info.st_nlink != 1
            )
        ):
            raise ValueError("unlisted mounted standby credentials")
        if parent in inventory.namespaces:
            digest = repository_member_digest(path, info)
            if digest and digest not in inventory.namespaces[parent]:
                raise ValueError("unlisted mounted repository member")
        directory = stat.S_ISDIR(info.st_mode)
        inventory.check_history_member(path, directory)
        if path in inventory.namespaces and not directory:
            raise ValueError("invalid mounted repository directory")
        if not directory and not stat.S_ISREG(info.st_mode):
            raise ValueError("unexpected mounted snapshot member")
        require_settled_raft_transport(path, None if directory else generation)
        if not isinstance(aggregate, MountedArtifact) and path.name in {
            "artifact.key",
            "artifact.key.lock",
        }:
            raise ValueError("unlisted mounted artifact key")
        if isinstance(aggregate, MountedReturnBundle) and directory:
            raise ValueError("unexpected directory in mounted native return")
        if path in trees:
            if aggregate is not None or not directory:
                raise ValueError("invalid mounted inventory root")
            aggregate = trees[path]
        if (
            aggregate is None
            and posting_authority(path)
            and inventory.vectors.authorities.get(path) is None
        ):
            raise ValueError("unlisted mounted posting authority")
        if aggregate is None and (member := native_member(path)):
            inventory.vectors.check_file(path, member, info.st_size, directory)
        if (
            parent in inventory.voter_wals
            and path.name in WAL_CONTROLS
            and (directory or path.name not in inventory.voter_wals[parent])
        ):
            raise ValueError("unlisted mounted voter WAL control")
        if inventory.raft_snapshots or parent.name in ("snapshots", "retained"):
            inventory.check_raft_snapshot(
                path, directory, managed=isinstance(aggregate, MountedRaft)
            )
        if checkpoints.cuts:
            checkpoints.check_layout(path, directory)
        dependencies = enrollment_envelopes(path)
        if not directory and aggregate is None:
            dependencies += secondary_envelopes(path)
        if path in inventory.inherited_journals:
            if path.with_name("directory.key") in envelopes or info.st_size != 64:
                raise ValueError("conflicting journal enrollment")
            dependencies = (inventory.inherited_journals[path],)
        if dependencies and (
            directory or any(key not in envelopes for key in dependencies)
        ):
            raise ValueError("incomplete mounted enrollment")
        observed[path] = generation
        if (
            path.name.startswith(
                ("table-db.restore-source-", "source.spool.key", "rewrite-frame.")
            )
            or primary_spool_member(path)
            or (
                path.name == "files"
                and parent.name.startswith("table-db.restore-source-")
            )
        ):
            restore_sources[path] = generation
        identity = generation[:2]
        previous = identities.get(identity)
        if not info.st_ino or not info.st_nlink:
            raise ValueError("unknown mounted snapshot identity")
        if previous is not None:
            # Never descend back into an already visited tree. A file
            # visible twice through a bind mount has no extra hard link.
            if directory:
                raise ValueError("repeated mounted directory")
            if previous != scope and (scope in restored or previous in restored):
                raise ValueError("shared mounted snapshot identity")
            if scope in restored and info.st_nlink == 1:
                raise ValueError("repeated mounted file")
        identities[identity] = scope
        if directory:
            # A partial transfer can appear inside a voter, generation or
            # detached archive without changing coarse directory metadata.
            # Pin exactly the names we classify, including empty directories.
            # Reuse stronger audited listings and the existing child charges.
            names = None if path in listed else set()
            fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                if file_generation(os.fstat(fd)) != generation:
                    raise ValueError("mounted directory changed before traversal")
                with os.scandir(fd) as entries:
                    for entry in entries:
                        child = path / entry.name
                        # A newly discovered sibling can contain a separately
                        # pinned root, e.g. one sealed generation. Its own
                        # pending entry preserves the approved mount and owner.
                        if child in scan.roots:
                            operation_control.check()
                        else:
                            if len(observed) + len(pending) >= max_entries:
                                raise ValueError("mounted snapshot scan limit exceeded")
                            workspace.reserve(child)
                            pending.append((child, scope, aggregate))
                        if names is not None:
                            names.add(child.name)
            finally:
                os.close(fd)
            if names is not None:
                scan.directory_listings.append(
                    (path, DirectoryListing(frozenset(names)))
                )
            continue
        # Raft may hard-link snapshots within one restore. All names of
        # each restored inode must be accounted for by that same restore.
        if scope in restored and info.st_nlink > 1:
            links.setdefault(identity, info.st_nlink)
            links[identity] -= 1
        # Native Raft commitments exclude only these specific operational locks.
        if isinstance(aggregate, MountedRaft) and path in aggregate.locks:
            aggregate = None
        if path.name == "directory.key" or path in envelopes:
            if path not in envelopes:
                raise ValueError("unlisted mounted directory key")
            expected = envelopes[path]
            if scope in restored:
                checked += 1
            else:
                checked_local += 1
        elif (
            path.name == "lake-range.key"
            and path.parent.name == "encrypted-v1"
            and path not in payloads
        ):
            raise ValueError("unlisted mounted lake cache key")
        elif path in payloads:
            expected = payloads[path]
            if scope in restored:
                checked_payloads += 1
            else:
                local_payloads += 1
        elif path in checkpoints.members or aggregate is not None:
            expected = aggregate_only
        else:
            continue
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            if file_generation(os.fstat(fd)) != generation:
                raise ValueError("mounted file differs from audit")
            # Open and stat every name, even on a hit. A replacement, a
            # different scope or a changed inode generation needs its own read.
            cache_key = (scope, generation) if info.st_nlink > 1 else None
            digest = linked_digests.get(cache_key)
            if digest is None:
                digest = hash_generation(stream, info.st_size).digest()
                if cache_key is not None:
                    if len(linked_digests) >= 4096:
                        linked_digests.popitem(last=False)
                    linked_digests[cache_key] = digest
            if file_generation(os.fstat(fd)) != generation:
                raise ValueError("mounted snapshot changed during verification")
            if expected is not aggregate_only and digest.hex() != expected:
                raise ValueError("mounted file differs from audit")
            if path in checkpoints.members:
                checkpoints.members[path] = digest
            if aggregate is not None:
                aggregate.observe(path, info.st_size, digest)
    operation_control.check()
    require_return_coverage(
        observed, {a.root for a in aggregates if isinstance(a, MountedReturnBundle)}
    )
    checkpoints.verify()
    verify_mounted_standby(inventory, observed, envelopes, historical_metadata)
    inventory.verify_generations(observed)
    scan.idle_locks = managed_generations.check_managed_generations(
        observed, inventory.managed_receipts
    )
    if any(
        key not in envelopes for key in restore_source_envelopes(None, restore_sources)
    ):
        raise ValueError("unlisted mounted restore decoder")
    for group, scope, key in restore_primary_envelopes(restore_sources):
        primary = group / "table-db/directory.key"
        owner = inventory.restore_owners.get(primary)
        if (
            key not in envelopes
            or primary not in envelopes
            or not owner
            or inventory.restore_owners.get(key) != restore_decoder_owner(scope, owner)
        ):
            raise ValueError("unlisted or mismatched mounted primary spool owner")
    if any(key not in envelopes for key in rewrite_frame_owners(restore_sources)):
        raise ValueError("unlisted mounted rewrite frame owner")
    if restore_spool_inventory(restore_sources) != {
        table: scopes for table, scopes in inventory.restore_spools.items() if scopes
    }:
        raise ValueError("mounted restore spool coverage differs from audit")
    for index_scope in (inventory.secondary, *inventory.secondary_scopes):
        index_scope.verify(observed)
    if not trees.keys() <= observed.keys():
        raise ValueError("incomplete mounted inventory trees")
    for aggregate in aggregates:
        aggregate.verify()
    if (
        checked_payloads + local_payloads != len(payloads)
        or not inventory.namespaces.keys() <= observed.keys()
    ):
        raise ValueError("incomplete mounted payload coverage")
    if any(links.values()):
        raise ValueError("unaccounted hard link in mounted snapshot")
    if (
        checked + checked_local != len(envelopes)
        or not owners.keys() <= observed.keys()
    ):
        raise ValueError("incomplete mounted snapshot coverage")
    # Parent listings guard against newly created siblings, but are
    # outside the pinned restore and may be on a different filesystem.
    observed.update(listings)
    # Standalone callers finish here. Fleet callers perform the same
    # metadata pass after assembling all receipts and key indices.
    if generations is None:
        scan.check()
    operation_control.check()
    return {
        "checked_entries": len(observed),
        "verified_envelopes": checked,
        **({"verified_local_envelopes": checked_local} if checked_local else {}),
        "verified_payloads": checked_payloads,
        **({"verified_local_payloads": local_payloads} if local_payloads else {}),
        **Counter(aggregate.counter for aggregate in aggregates),
        **({"verified_checkpoints": len(checkpoints.cuts)} if checkpoints.cuts else {}),
    }
