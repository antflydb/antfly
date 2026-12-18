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
from collections import Counter
from itertools import chain
from pathlib import Path

from recovery.archives import repository_member_digest
from recovery.key_dependency import (
    DIRECTORY_REPORTS,
    NATIVE_PRIMARY_AFE_FORMAT,
    checkpoint_run_ids,
)
from recovery.evidence import enrollment_envelopes, file_generation, string_set

GCP_DISK = "gcp-disk-retirement"
EBS = "ebs-retirement"
VAULTS = "backup-vault-retirement"


def snapshot_identities(report, source):
    """Bind immutable provider identities across independent restore audits."""
    if report["audit"] == GCP_DISK:
        yield GCP_DISK, report["project"], source["resource"], source["id"]
        return
    if report["audit"] == EBS:
        yield EBS, report["region"], report["account_id"], source["snapshot_id"]
        return
    arn = source["recovery_point_arn"]
    yield VAULTS, arn
    # EC2 snapshot ARNs can omit the account. In an owning vault the
    # audit account identifies that snapshot owner.
    _, _, service, region, account, resource = arn.split(":", 5)
    if service == "ec2" and resource.startswith("snapshot/"):
        yield (
            EBS,
            region,
            account or report["account_id"],
            resource.removeprefix("snapshot/"),
        )


def snapshot_inventory(reports):
    """Index immutable recovery points, excluding live volumes and disks."""
    required = {}
    for scope, (entry, audit, _) in reports.items():
        if entry["audit"] == EBS:
            for snapshot in audit["snapshots"]:
                required[scope, snapshot["snapshot_id"]] = (
                    snapshot["kms_key_arn"],
                    sorted(snapshot["associated_kms_key_arns"]),
                )
        elif entry["audit"] == VAULTS:
            for vault in audit["vaults"]:
                for point in vault["recovery_points"]:
                    required[scope, vault["vault_arn"], point["recovery_point_arn"]] = (
                        point["kms_key_arn"],
                        [],
                    )
        elif entry["audit"] == GCP_DISK:
            for copy in audit["copies"]:
                if "/snapshots/" in copy["resource"]:
                    required[scope, audit["project"], copy["resource"], copy["id"]] = (
                        copy["kms_key_name"],
                        [],
                    )
    return required


def snapshot_observation(mode, row, fields):
    """Parse the provider-specific fields of a pinned restore receipt."""
    source = row["source"]
    scope = row["scope_id"]
    if not isinstance(source, dict):
        raise ValueError("invalid snapshot recovery observation")
    if mode == GCP_DISK:
        if row.keys() != fields | {"kms_key_name"} or source.keys() != {
            "project",
            "resource",
            "id",
        }:
            raise ValueError("invalid Compute Engine snapshot observation")
        return (scope, source["project"], source["resource"], source["id"]), (
            row["kms_key_name"],
            [],
        )
    if row.keys() != fields | {"kms_key_arn", "associated_kms_key_arns"}:
        raise ValueError("invalid snapshot recovery observation")
    if mode == EBS and source.keys() == {"snapshot_id"}:
        identity = scope, source["snapshot_id"]
    elif mode == VAULTS and source.keys() == {"vault_arn", "recovery_point_arn"}:
        identity = scope, source["vault_arn"], source["recovery_point_arn"]
    else:
        raise ValueError("invalid snapshot source")
    return identity, (
        row["kms_key_arn"],
        sorted(string_set(row["associated_kms_key_arns"])),
    )


def restored_contents(copies):
    """An immutable restore preserves each payload and its envelope together."""
    return Counter(
        (copy["format"], copy["expected_sha256"], copy.get("envelope_sha256"))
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
) | {"afe", "managed_afe", NATIVE_PRIMARY_AFE_FORMAT, "aflite", "raft_snapshot"}


class MountedCheckpoints:
    """Reproduce the native checkpoint commitment without loading keys or run bodies."""

    def __init__(self, checkpoints, max_entries):
        self.cuts = checkpoints
        self.members = {}
        self.remaining_runs = {}
        for root, (envelope, item, audit) in self.cuts.items():
            ids = checkpoint_run_ids(
                audit.get("run_ids"), audit.get("run_cipher_counts")
            )
            runs = root / "runs"
            self.remaining_runs[runs] = len(ids)
            self.members[envelope] = None
            self.members[root / "manifest.bin"] = None
            for run in ids:
                if len(self.members) >= max_entries:
                    raise ValueError("mounted snapshot scan limit exceeded")
                self.members[runs / f"{run}.tbl"] = None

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
            digest.update(self.members[root / "manifest.bin"])
            for run in audit["run_ids"]:
                digest.update(run.to_bytes(8, "little"))
                digest.update(self.members[root / "runs" / f"{run}.tbl"])
            if digest.hexdigest() != item["sha256"]:
                raise ValueError("mounted checkpoint differs from inventory")


class SnapshotPaths:
    """Collect mount ownership and exact file pins from one validated inventory."""

    def __init__(self):
        self.paths = set()
        self.payloads = {}
        self.namespaces = set()
        self.checkpoints = {}

    def include(self, inventory):
        # check_mounts rejects shared paths before reading any mounted file.
        self.payloads.update(inventory.payloads)
        self.namespaces.update(inventory.namespaces)
        self.checkpoints.update(inventory.checkpoints)

    def register(self, base, item, audit):
        path = base / item["path"]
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
        elif item["format"] == "native_repository":
            manifests = path / "manifests"
            blobs = path / "blobs" / "sha256"
            self.namespaces.update((manifests, blobs))
            self.payloads[manifests / item["sha256"]] = item["sha256"]
            for wrapper in audit["wrappers"]:
                digest = wrapper["content_sha256"]
                self.payloads[blobs / digest] = digest
        elif item["format"] in PAYLOAD_FILES:
            digest = item["sha256"]
            if self.payloads.setdefault(path, digest) != digest:
                raise ValueError("conflicting snapshot payload digests")


def check_mounts(local_scopes, restored):
    """Check lexical path ownership offline without touching the operator's mounts."""
    owners = {}
    directory_roots = set()
    for scope, policy, paths in local_scopes:
        roots = tuple(map(Path, policy["directory_envelope_roots"]))
        directory_roots.update(roots)
        for path in chain(paths, roots, map(Path, policy["repository_roots"])):
            if path.anchor != "/" or ".." in path.parts or "\x00" in str(path):
                raise ValueError("ambiguous snapshot audit path")
            owner = owners.setdefault(path, scope)
            # Non-restored scopes can overlap. One representative suffices.
            if owner != scope and (owner in restored or scope in restored):
                raise ValueError("reused restored audit path")

    # A scope may contain many files under one coverage root. Compare paths
    # across scopes, including individual files outside any directory root.
    for path, scope in owners.items():
        for parent in path.parents:
            owner = owners.get(parent)
            if owner is None or (scope not in restored and owner not in restored):
                continue
            if scope != owner or (
                path in directory_roots and parent in directory_roots
            ):
                raise ValueError("overlapping restored audit paths")
    return owners


def verify_mounted_files(
    owners, restored, envelopes, *, inventory=None, max_entries=2**21
):
    """Verify quiescent local copies on one host, including unlisted children."""
    pending = [
        (path, owner)
        for path, owner in owners.items()
        if not any(parent in owners for parent in path.parents)
    ]
    if len(pending) > max_entries:
        raise ValueError("mounted snapshot scan limit exceeded")
    for path, _ in pending:
        try:
            resolved = path.resolve(strict=True)
        except RuntimeError as error:
            raise ValueError("invalid snapshot path") from error
        if resolved != path:
            raise ValueError("snapshot path must be physical")
    observed = {}
    identities = {}
    links = Counter()
    inventory = inventory or SnapshotPaths()
    payloads = inventory.payloads
    checkpoints = MountedCheckpoints(inventory.checkpoints, max_entries)
    aggregate_only = object()
    checked = checked_payloads = 0
    while pending:
        path, scope = pending.pop()
        if len(observed) >= max_entries:
            raise ValueError("mounted snapshot scan limit exceeded")
        info = path.lstat()
        if path.parent in inventory.namespaces:
            if repository_member_digest(path, info) and path not in payloads:
                raise ValueError("unlisted mounted repository member")
        directory = stat.S_ISDIR(info.st_mode)
        if not directory and not stat.S_ISREG(info.st_mode):
            raise ValueError("unexpected mounted snapshot member")
        if checkpoints.cuts:
            checkpoints.check_layout(path, directory)
        dependencies = enrollment_envelopes(path)
        if dependencies and (
            directory or any(key not in envelopes for key in dependencies)
        ):
            raise ValueError("incomplete mounted enrollment")
        generation = observed[path] = file_generation(info)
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
            fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                if file_generation(os.fstat(fd)) != generation:
                    raise ValueError("mounted directory changed before traversal")
                with os.scandir(fd) as entries:
                    for entry in entries:
                        if len(observed) + len(pending) >= max_entries:
                            raise ValueError("mounted snapshot scan limit exceeded")
                        pending.append((path / entry.name, scope))
            finally:
                os.close(fd)
            continue
        if scope not in restored:
            continue
        # Raft may hard-link snapshots within one restore. All names of
        # each restored inode must be accounted for by that same restore.
        if info.st_nlink > 1:
            links.setdefault(identity, info.st_nlink)
            links[identity] -= 1
        if path.name == "directory.key":
            if path not in envelopes:
                raise ValueError("unlisted mounted directory key")
            expected = envelopes[path]
            checked += 1
        elif path in payloads:
            expected = payloads[path]
            checked_payloads += 1
        elif path in checkpoints.members:
            expected = aggregate_only
        else:
            continue
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            if file_generation(os.fstat(fd)) != generation:
                raise ValueError("mounted file differs from audit")
            digest = hashlib.file_digest(stream, "sha256")
            if expected is not aggregate_only and digest.hexdigest() != expected:
                raise ValueError("mounted file differs from audit")
            if path in checkpoints.members:
                checkpoints.members[path] = digest.digest()
    checkpoints.verify()
    if checked_payloads != len(payloads) or not inventory.namespaces <= observed.keys():
        raise ValueError("incomplete mounted payload coverage")
    if any(links.values()):
        raise ValueError("unaccounted hard link in mounted snapshot")
    if checked != len(envelopes) or not owners.keys() <= observed.keys():
        raise ValueError("incomplete mounted snapshot coverage")
    for path, generation in observed.items():
        if file_generation(path.lstat()) != generation:
            raise ValueError("mounted snapshot changed during verification")
    return {
        "checked_entries": len(observed),
        "verified_envelopes": checked,
        "verified_payloads": checked_payloads,
        **({"verified_checkpoints": len(checkpoints.cuts)} if checkpoints.cuts else {}),
    }
