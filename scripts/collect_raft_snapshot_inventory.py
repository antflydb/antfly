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

"""Collect a candidate inventory for verify_retained_backup_keys.py from stopped Raft voters."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import sys

from recovery.evidence import file_generation
from recovery.key_dependency import valid_transfer_scope, validate_wal_owner
from verify_retained_backup_keys import (
    directory_envelope_members,
    inventory,
    raft_snapshot_members,
)


def _pin(path, generation, cache):
    """Hash hard-linked snapshots once while keeping each pathname in the inventory."""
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
            header = stream.read(48)
            digest = hashlib.sha256(header)
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
            if file_generation(os.fstat(stream.fileno())) != generation:
                raise ValueError("file changed during collection")
            cache[generation] = header, digest.hexdigest()
    return cache[generation]


def collect(voters):
    """Collect envelopes and all live and retained snapshots under the supplied node roots."""
    roots = {}
    for path, owner, scope in voters:
        root = Path(path).absolute()
        parts = validate_wal_owner(owner)
        if not parts or not valid_transfer_scope(scope):
            raise ValueError("expected a data WAL owner and transfer scope")
        if root.parts[-2:] != (f"group-{parts[2]}", f"node-{parts[3]}"):
            raise ValueError("voter path differs from WAL group or node")
        if root in roots:
            raise ValueError("duplicate voter root")
        roots[root] = (owner, scope, directory_envelope_members(root))

    copies = []
    cache = {}
    for position, (root, (owner, scope, snapshot)) in enumerate(roots.items()):
        envelopes, required, generations, files = snapshot
        envelope = root / "raft-log/state-wal/directory.key"
        if envelopes != {envelope} or not required <= envelopes:
            raise ValueError("expected exactly one enrolled voter WAL")
        rows = []
        for path in [envelope, *sorted(files)]:
            if path != envelope and path.parent not in (
                root / "snapshots",
                root / "snapshots/retained",
            ):
                raise ValueError("snapshot outside voter snapshot directory")
            header, digest = _pin(path, generations[path], cache)
            ref = str(path.relative_to(root))
            row = dict(
                # Retained disk images can have the same owner as a live voter.
                ref=f"voter-{position}/{ref}" if len(roots) > 1 else ref,
                path=str(path),
                owner=owner,
                format="directory_key",
                sha256=digest,
            )
            if path != envelope:
                if len(header) != 48 or header[:12] != b"AFRSPAY\0" + (3).to_bytes(
                    4, "little"
                ):
                    raise ValueError("expected a protected Raft snapshot")
                row.update(
                    format="raft_snapshot",
                    transfer_scope=scope,
                    index=int.from_bytes(header[16:24], "little"),
                    term=int.from_bytes(header[24:32], "little"),
                )
            rows.append(row)
        _, declared = raft_snapshot_members(root, rows, root)
        if set(declared) != files:
            raise ValueError("unaccounted snapshot files")
        copies.extend(rows)

    manifest = {"version": 1, "copies": copies}
    inventory(json.dumps(manifest))
    for root, (_, _, snapshot) in roots.items():
        if directory_envelope_members(root) != snapshot:
            raise ValueError("voter layout changed during collection")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--voter",
        action="append",
        nargs=3,
        required=True,
        metavar=("NODE_ROOT", "WAL_OWNER", "TRANSFER_SCOPE"),
    )
    args = parser.parse_args()
    try:
        result = collect(args.voter)
    except (OSError, ValueError, RuntimeError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
