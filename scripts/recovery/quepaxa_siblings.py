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

"""Close a narrow QuePaxa voter walk without assuming ownership of sibling tables."""

import os
from pathlib import Path
import stat

from .evidence import canonical_json_sha256, file_generation
from .generations import DirectoryListing, MAX_ROOT_FILES
from .quepaxa_journals import (
    HISTORY_PACKAGE,
    SELECTOR_NAME,
    SNAPSHOT_NAME,
    transfer_member,
)
from .replica_directories import replica_wal_path, voter_walk_root

FIELD = "quepaxa_siblings_sha256"


def control_name(name):
    return transfer_member(name) or name in (SELECTOR_NAME, SELECTOR_NAME + ".partial")


def controls(path):
    """An envelope, transfer file or selector cannot contain detached copies."""
    for depth, name in enumerate(reversed(path.parts)):
        if name == "directory.key" or control_name(name):
            yield path.parents[depth - 1] if depth else path


def control_group(path):
    """Trace the same reserved sibling directories that observe() visits."""
    if path.name == "directory.key":
        # A directory walk owns every envelope. A sibling walk only owns
        # canonical voter WAL envelopes, exactly as in observe().
        root = voter(path)
        return root.parent if root is not None else None
    directory = path.parent
    while replica_wal_path(directory) or replica_wal_path(directory / "wal"):
        directory = directory.parent
    return directory


def control_files(envelope, audit):
    """Physical image and selector pins from an already matched WAL receipt."""
    root = envelope.parent.parent
    if "quepaxa_generation" in audit:
        yield root / SNAPSHOT_NAME, audit["quepaxa_package_sha256"]
        pin = audit["quepaxa_generation"]
        if pin["id"] is not None:
            yield root.parent / SELECTOR_NAME, pin["selector_sha256"]
    elif "snapshot_index" in audit.get("quepaxa_history", {}):
        yield root / HISTORY_PACKAGE, audit["quepaxa_package_sha256"]


def covered_files(envelopes, controls):
    if not controls:
        return frozenset(envelopes)
    return frozenset(envelopes).union(
        member for path in envelopes for member in controls.get(path, ())
    )


def voter(path):
    if (
        path.name == "directory.key"
        and path.parent.name == "wal"
        and replica_wal_path(path.parent)
    ):
        return voter_walk_root(path.parent)
    return None


def walks(base, copies, roots):
    """All physical epochs of one group belong to one local WAL audit."""
    roots = set(roots)
    groups = {}
    for item in copies:
        if item["format"] != "directory_key" or "disposition" in item:
            continue
        path = Path(os.path.abspath(base / item["path"]))
        root = voter(path)
        if root is None:
            continue
        group = root.parent
        if group in roots or not roots.isdisjoint(group.parents):
            continue  # The existing walk sees every member of this group.
        groups.setdefault(group, {})[path] = (
            item["sha256"],
            item.get("quepaxa_package_sha256"),
            item.get("quepaxa_generation", {}).get("selector_sha256"),
        )
    claims = {}
    for group, members in groups.items():
        voters = {voter(path) for path in members}
        if voters.isdisjoint(roots):
            continue
        if not voters <= roots:
            raise ValueError("incomplete QuePaxa voter root walks")
        digest = canonical_json_sha256(
            {str(path.relative_to(group)): pin for path, pin in members.items()}
        )
        claim = (digest, frozenset(members))
        for root in voters:
            claims[root] = claim
    return claims


def observe(group, voters, limit=MAX_ROOT_FILES, *, reserve=None):
    """Pin names outside the covered voters, including a pre-WAL incoming epoch."""
    if reserve is not None:
        reserve(group)
    pending = [group]
    pins = []
    while pending:
        directory = pending.pop()
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("invalid QuePaxa sibling directory")
        names = set()
        with os.scandir(directory) as entries:
            for entry in entries:
                if limit <= 0:
                    raise ValueError("QuePaxa sibling scan limit exceeded")
                limit -= 1
                name = entry.name
                child = directory / name
                if reserve is not None:
                    reserve(child)
                names.add(name)
                if control_name(name) or voter(child):
                    raise ValueError("unlisted QuePaxa transfer or WAL")
                if directory == group:
                    if child not in voters and replica_wal_path(child / "wal"):
                        pending.append(child)
                elif replica_wal_path(child) or replica_wal_path(child / "wal"):
                    pending.append(child)
        pins.extend(
            (
                (directory, file_generation(info)),
                (directory, DirectoryListing(frozenset(names))),
            )
        )
    return pins, limit


def capture(base, copies, roots):
    claims = walks(base, copies, roots)
    pins = {}
    for group in {root.parent for root in claims}:
        try:
            pins[group], _ = observe(group, claims)
        except (OSError, ValueError, RuntimeError):
            pins[group] = None
    return pins
