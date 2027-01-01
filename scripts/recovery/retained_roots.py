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

"""Independent physical location approvals for a local retirement scope.

The approval is a second input, never synthesized by the reconciler from
the observed copies. Bind operator references to exact roots, then let the
existing family-specific decoders verify generations, content and recovery.
"""

import os
from pathlib import Path

from . import operation_control, raft_transfer
from .authority import digest_pinned
from .evidence import file_generation, string_set
from .generations import root_generation
from .key_dependency import (
    BACKUP_FORMATS,
    DIRECTORY_REPORTS,
    NATIVE_RETURN_BUNDLE_FORMAT,
    RAFT_TRANSFER_FORMAT,
    RETAINED_FORMATS,
)
from .replica_directories import standby_activation_root
from .standby_inventory import standby_generation_scope
from .standby_seed import SEEDS


def validate(approved):
    if not isinstance(approved, dict):
        raise ValueError("expected retained root approvals")
    seen = set()
    archives = set()
    for name, pin in approved.items():
        path = Path(name)
        if (
            path.anchor != "/"
            or path.parent == path
            or ".." in path.parts
            or str(path) != name
            or not name.isprintable()
            or not isinstance(pin, dict)
            or pin.keys() != {"kind", "refs"}
            or not isinstance(pin["kind"], str)
        ):
            raise ValueError("invalid retained root approval")
        refs = string_set(pin["refs"])
        if (
            not refs and pin["kind"] not in ("activation", "archives")
        ) or seen.intersection(refs):
            raise ValueError("missing or repeated retained root references")
        seen.update(refs)
        if pin["kind"] == "archives":
            archives.add(path)
        elif pin["kind"] in ("capture", "activation", "raft_transfers"):
            continue
        elif (
            pin["kind"] == "native_repository"
            or pin["kind"] not in RETAINED_FORMATS
            or len(refs) != 1
        ):
            raise ValueError("invalid retained root kind or member count")
    if any(parent in archives for root in approved for parent in Path(root).parents):
        raise ValueError("overlapping retained archive roots")


class ArchiveScan:
    """One admission and byte allowance for all of a fleet's archive walks."""

    def __init__(self, admit, mounted, limit):
        self.admit = admit
        self.mounted = mounted
        budget = operation_control.current()
        self.remaining = budget.max_bytes if budget else operation_control.MAX_BYTES
        if limit is not None:
            self.remaining = min(self.remaining, limit)


def _archives(root, expected, sources, scan):
    """Keep the whole declared directory pinned until the fleet decision."""
    if sources is None or scan is None or root.resolve(strict=True) != root:
        raise ValueError("expected a physical retained archive directory")

    def account(path, info):
        if path not in expected:
            raise ValueError("unlisted retained archive")
        digest = expected.pop(path)
        # A failed member still consumed the allowance. Another scope may
        # proceed to record its own blockers before reconciliation ends.
        scan.remaining -= info.st_size
        # Mounted evidence already streams these bytes in the shared walk.
        # Detached archive roots still require a current physical digest.
        if not scan.mounted:
            deadline = scan.admit()
            pin = (Path(os.fsdecode(path)), file_generation(info))
            if digest_pinned([pin], deadline=deadline) != digest:
                raise ValueError("retained archive changed after audit")

    def check_member(_path, _info):
        if budget := operation_control.current():
            budget.check()

    generation = root_generation(
        root,
        scan.remaining,
        independent=True,
        single_filesystem=True,
        visit_file=account,
        check_member=check_member,
    )
    if expected:
        raise ValueError("missing retained archive")
    sources.append((root, generation))


def requires_approval(row):
    """Older diagnostic plans cannot opt out by omitting the descriptor flag."""
    return (
        "key_dependency" in row
        or row["format"] in (NATIVE_RETURN_BUNDLE_FORMAT, RAFT_TRANSFER_FORMAT)
        or "topology_sha256" in row
        or "transfer_dependencies" in row
        or "restore_spools" in row
        or any("key_dependency" in member for member in row.get("wrappers", ()))
        or any("key_dependencies" in table for table in row.get("tables", ()))
    )


def match(entry, copies, base, report, sources, *, archive_scan=None):
    """Derive physical ownership separately from each root's approved refs."""
    approved = entry.get("retained_roots")
    if (
        approved is None
        and entry.get("key_dependency_version") != 1
        and not any(map(requires_approval, report["copies"]))
    ):
        return
    approved = approved or {}
    policy = entry["scope"]
    directories = set(map(Path, policy["directory_envelope_roots"]))
    repositories = set(map(Path, policy["repository_roots"]))
    # match_local_inventory recomputes both rosters independently and rejects
    # any reference outside its approved WAL or managed replica root.
    members = {
        ref
        for row in report.get("directory_envelope_coverage", ())
        for field in ("raft_snapshot_refs", "managed_generation_refs")
        for ref in row.get(field, ())
    }
    archives = {
        Path(root): {} for root, pin in approved.items() if pin["kind"] == "archives"
    }
    # Archive directories are themselves mounted evidence. Keep an approved
    # empty root in the physical walk even after its last copy is retired.
    # Other kinds require an independently observed owner or file.
    observed = {root: ("archives", set()) for root in archives}

    def claim(root, kind, ref=None):
        actual, refs = observed.setdefault(root, (kind, set()))
        if actual != kind:
            raise ValueError("conflicting retained root roles")
        if ref is not None:
            refs.add(ref)

    for item in copies:
        fmt, ref = item["format"], item["ref"]
        path = base / item["path"]
        if ".." in path.parts:
            raise ValueError("ambiguous retained copy path")
        path = path.absolute()
        # A seedless activation still has to declare its namespace. Its
        # installed envelopes already belong to directory_envelope_roots.
        if (
            fmt == "directory_key"
            and "disposition" not in item
            and path.name == "directory.key"
            and (target := standby_activation_root(path.parent)) is not None
        ):
            claim(target, "activation")
        if fmt in SEEDS and "topology_sha256" in item:
            root, active = standby_generation_scope(
                SEEDS[fmt].content(path), item["generation"]
            )
            claim(root, "activation" if active else "capture", ref)
        elif fmt == RAFT_TRANSFER_FORMAT and (root := raft_transfer.tree_root(path)):
            claim(root, "raft_transfers", ref)
        elif (
            fmt == "native_repository"
            or ref in members
            or (fmt in DIRECTORY_REPORTS and not directories.isdisjoint(path.parents))
            or (
                fmt == "afe"
                and path.name == item["sha256"]
                and path.parent.parts[-2:] == ("blobs", "sha256")
                and path.parent.parent.parent in repositories
            )
        ):
            # The native repository and envelope audits already require
            # independently approved roots and reconcile all their members.
            continue
        elif fmt in BACKUP_FORMATS and (
            root := next((p for p in path.parents if p in archives), None)
        ):
            claim(root, "archives", ref)
            if "disposition" not in item:
                encoded = os.fsencode(path)
                if encoded in archives[root]:
                    raise ValueError("duplicate retained archive location")
                archives[root][encoded] = item["sha256"]
        else:
            # A detached file, encrypted tree or historical generation
            # cannot borrow the approval of another copy with the same hash.
            claim(path, fmt, ref)
    if len(observed) != len(approved) or any(
        (pin := approved.get(str(root))) is None
        or pin["kind"] != kind
        or set(pin["refs"]) != refs
        for root, (kind, refs) in observed.items()
    ):
        raise ValueError("retained roots differ from retirement plan")
    for root, (kind, _) in observed.items():
        if kind in ("activation", "capture", "archives", "raft_transfers"):
            # Two independently approved scopes may cover different rows
            # of one generation, but cannot disagree on its physical role.
            yield ("retained_root_role", root), kind
    for root, paths in archives.items():
        yield ("archive_walk", root), frozenset(Path(os.fsdecode(p)) for p in paths)
        _archives(root, paths, sources, archive_scan)
