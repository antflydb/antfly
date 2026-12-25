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

"""Recheck the physical inputs of a verified rolling checkpoint before stopping a voter."""

import hashlib
import stat
from pathlib import Path

from .authority import pin_file, read_bytes
from .evidence import file_generation, pin_inventory_file
from .generations import current_generations, path_absent
from .key_dependency import validate_wal_owner
from .quepaxa_journals import (
    SELECTOR_NAME,
    SNAPSHOT_NAME,
    TRANSFER_NAMES,
    transfer_member,
)
from .replica_directories import replica_wal_path
from .retained_inventory import inventory


def _check_raft_directory(directory, files, observed, *, retained=False):
    """An empty audited set also rules out newly published snapshots."""
    try:
        info = directory.lstat()
    except FileNotFoundError:
        observed.add((directory, None))
        return
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("invalid Raft restart snapshot directory")
    observed.add((directory, file_generation(info)))
    for path in directory.iterdir():
        if not retained and path.name == "retained":
            _check_raft_directory(path, files, observed, retained=True)
        elif path not in files:
            raise ValueError("unlisted Raft restart snapshot")


def _check_quepaxa_group(directory, observed):
    """Successor control spools learner images beside the genesis replica."""
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("invalid QuePaxa restart group directory")
    # Include the listing generation even when the group has no spool yet.
    # Ordinary voter writes below the WAL do not change this directory.
    observed.add((directory, file_generation(info)))
    if any(transfer_member(item.name) for item in directory.iterdir()):
        raise ValueError("unlisted QuePaxa restart transfer")


class RestartFiles:
    """Resolve refs only through the operator's pinned local inventories.

    Reuse hashes of unchanged generations across restart boundaries. A changed
    selector, package or envelope requires fresh evidence, even on a peer.
    """

    def __init__(self, directory, scopes):
        self.scopes = {}
        self.loaded = {}
        self.cache = {}
        for entry in scopes:
            if entry["audit"] != "retained-backup-keys":
                continue
            scope = entry["id"]
            if scope in self.scopes:
                raise ValueError("duplicate restart inventory")
            self.scopes[scope] = entry

        self.directory = Path(directory)

    def _scope(self, scope):
        if scope not in self.loaded:
            entry = self.scopes.get(scope)
            if not entry or not entry.get("inventory"):
                raise ValueError("missing restart inventory")
            path = self.directory / entry["inventory"]
            observations = pin_file(path)
            raw = read_bytes(observations)
            if hashlib.sha256(raw).hexdigest() != entry["inventory_sha256"]:
                raise ValueError("restart inventory differs from plan")
            copies = {item["ref"]: item for item in inventory(raw)}
            self.loaded[scope] = path.parent, copies, observations
        return self.loaded[scope]

    def check(self, cluster, voters, key_index):
        """Check all peers before acting on a single cluster's next step."""
        return self.check_fleet({cluster: voters}, key_index)

    def check_fleet(self, roster, key_index):
        """Walk a freshly verified index once across all requested clusters."""
        files = {}
        raft_directories = set()
        quepaxa_directories = set()
        quepaxa_groups = set()
        observed = set()
        covered = set()

        def expect(path, digest):
            if files.setdefault(path, digest) != digest:
                raise ValueError("conflicting restart file digests")

        for uses in key_index.values():
            for use in uses:
                if use["cluster"] not in roster:
                    continue
                base, copies, pins = self._scope(use["scope_id"])
                observed.update(pins)
                item = copies.get(use["ref"])
                if (
                    not item
                    or item["format"] != "directory_key"
                    or item["sha256"] != use["envelope_sha256"]
                ):
                    raise ValueError("restart envelope differs from audit")
                path = base / item["path"]
                expect(path, item["sha256"])
                if not use.get("retained") and "transfer_role" not in use:
                    covered.add((use["cluster"], use["voter"]))
                if path.parts[-3:] == (
                    "raft-log",
                    "state-wal",
                    "directory.key",
                ) and validate_wal_owner(item["owner"]):
                    raft_directories.add(path.parents[2] / "snapshots")
                if "snapshot_ref" in use:
                    image = copies.get(use["snapshot_ref"])
                    if (
                        not image
                        or image["format"] != "raft_snapshot"
                        or image["owner"] != item["owner"]
                        or image["sha256"] != use["package_sha256"]
                    ):
                        raise ValueError("restart snapshot differs from audit")
                    expect(base / image["path"], image["sha256"])
                if pin := item.get("quepaxa_generation"):
                    selected = path.parents[1]
                    root = selected if pin["id"] is None else selected.parent
                    quepaxa_directories.update((root, selected))
                    expect(root / SELECTOR_NAME, pin["selector_sha256"])
                    expect(selected / SNAPSHOT_NAME, item["quepaxa_package_sha256"])
                elif (
                    item["owner"].startswith("quepaxa-wal/")
                    and path.parent.name == "wal"
                ):
                    # A newly installed selector can redirect an unchanged WAL.
                    root = path.parents[1]
                    quepaxa_directories.add(root)
                else:
                    continue
                if replica_wal_path(path.parent):
                    quepaxa_groups.add(root.parent)

        expected_voters = {
            (cluster, voter) for cluster, voters in roster.items() for voter in voters
        }
        if not covered or covered != expected_voters:
            raise ValueError("incomplete live restart inventory")

        for directory in raft_directories:
            _check_raft_directory(directory, files, observed)

        for directory in quepaxa_groups:
            _check_quepaxa_group(directory, observed)

        # Check reserved names without observing changing journal segments.
        # Partial images can carry their own recoverable transfer keys.
        for directory in quepaxa_directories:
            for name in (*TRANSFER_NAMES, SELECTOR_NAME, SELECTOR_NAME + ".partial"):
                files.setdefault(directory / name, None)

        active = set()
        for path, expected in files.items():
            if expected is None:
                if not path_absent(path):
                    raise ValueError("unexpected restart selector or snapshot")
                observed.add((path, None))
                continue
            generation = file_generation(path.lstat())
            _, actual = pin_inventory_file(path, generation, self.cache)
            if actual != expected:
                raise ValueError("restart file differs from audit")
            active.add(generation)
            observed.add((path, generation))
        if not current_generations(observed):
            raise ValueError("restart inputs changed during verification")
        self.cache = {key: (b"", self.cache[key][1]) for key in active}
        return observed
