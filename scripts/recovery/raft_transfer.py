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

"""Account for every cold Raft transfer in an independently inventoried v2 tree."""

import os
from pathlib import Path
import stat

from .evidence import file_generation
from .generations import DirectoryListing, current_generations, path_absent
from .key_dependency import RAFT_TRANSFER_FORMAT
from .replica_directories import replica_wal_path
from .retained_inventory import valid_raft_snapshot_name

FIELD = "raft_transfer_coverage"


def tree_root(path):
    parent = path.parent
    root = parent.parent if parent.name == "retained" else parent
    return root if root.name == "snapshots" else None


def physical_path(path):
    """Keep the reserved components visible to the physical directory checks."""
    root = tree_root(path)
    if root is None:
        return path.parent.resolve(strict=True) / path.name
    return root.parent.resolve(strict=True) / path.relative_to(root.parent)


def trees(copies, base):
    """A detached file covers only itself. A canonical path commits the tree."""
    roots = {}
    for item in copies:
        if item["format"] != RAFT_TRANSFER_FORMAT:
            continue
        source = base / item["path"]
        path = Path(os.path.abspath(source))
        root = tree_root(path)
        if root is None:
            continue
        if ".." in source.parts or (
            "disposition" not in item and not valid_raft_snapshot_name(path, item)
        ):
            raise ValueError("invalid Raft transfer path")
        if (
            "disposition" not in item
            and replica_wal_path(root.parent / "raft-log/state-wal")
            and root.parent.parent.name != f"group-{item['group']}"
        ):
            raise ValueError("Raft transfer differs from voter group")
        members = roots.setdefault(root, {})
        if path in members:
            raise ValueError("duplicate Raft transfer path")
        members[path] = item
    for members in roots.values():
        if (
            len({row["group"] for row in members.values() if "disposition" not in row})
            > 1
        ):
            raise ValueError("conflicting groups in one Raft transfer tree")
    return roots


def _live(members):
    return {
        path: row["sha256"] for path, row in members.items() if "disposition" not in row
    }


def directory_pins(root, live):
    """Anchor both directories and their exact names, including absent roots."""
    observed = []
    retained = root / "retained"
    for directory in (root, retained):
        names = {p.name for p in live if p.parent == directory}
        if directory == root and not path_absent(retained):
            names.add("retained")
        if not names and path_absent(directory):
            observed.append((directory, None))
            continue
        info = directory.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or directory.resolve(strict=True) != directory
        ):
            raise ValueError("expected a physical Raft transfer directory")
        observed.append((directory, file_generation(info)))
        observed.append((directory, DirectoryListing(frozenset(names))))
    return observed


def pin(root, members):
    """Check names, including links and staging files, before opening any transfer."""
    live = _live(members)
    observed = directory_pins(root, live)
    for path in live:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("expected a physical Raft transfer")
        observed.append((path, file_generation(info)))
    if not current_generations(observed):
        raise ValueError("incomplete Raft transfer tree")
    return observed


def observe(trees):
    """Keep known key blockers visible if one inventory root is incomplete."""
    observations = {}
    for root, members in trees.items():
        try:
            observations[root] = pin(root, members)
        except (OSError, ValueError, RuntimeError):
            observations[root] = None
    return observations


def _rosters(trees):
    # The pinned inventory binds each reference to its exact path and digest.
    return sorted(
        (sorted(item["ref"] for item in members.values()), root)
        for root, members in trees.items()
    )


def coverage(trees, observations, failed):
    rows = []
    for refs, root in _rosters(trees):
        pins = observations[root]
        try:
            valid = pins and failed.isdisjoint(refs) and current_generations(pins)
        except OSError:
            valid = False
        rows.append({"refs": refs, "status": "verified" if valid else "unverified"})
    return rows


def voter_bindings(voters, payloads):
    """A complete WAL walk owns the active and retained names, even if empty."""
    trees = {root: set() for root in voters}
    for path, item in payloads.items():
        root = tree_root(path)
        if root in trees:
            trees[root].add((path, item["sha256"]))
    for root, files in trees.items():
        yield ("raft_transfer_tree", root), frozenset(files)


def match(copies, base, report, mounted):
    """Reconcile pinned rosters offline and enforce them again at mount time."""
    roots = trees(copies, base)
    expected = [{"refs": refs, "status": "verified"} for refs, _ in _rosters(roots)]
    if (expected and report.get(FIELD) != expected) or (
        not expected and FIELD in report
    ):
        raise ValueError("Raft transfer coverage differs from inventory")
    for root, members in roots.items():
        files = _live(members)
        if mounted is not None:
            mounted.register_raft_snapshots([root], files)
        yield ("raft_transfer_tree", root), frozenset(files.items())
    # A narrower inventory can pin a single nested snapshot without
    # claiming its siblings. A destruction receipt pins absence at that path.
    for item in copies:
        if item["format"] not in ("raft_snapshot", RAFT_TRANSFER_FORMAT):
            continue
        path = Path(os.path.abspath(base / item["path"]))
        if (root := tree_root(path)) is not None:
            digest = None if "disposition" in item else item["sha256"]
            yield ("raft_snapshot_member", root, path), digest
