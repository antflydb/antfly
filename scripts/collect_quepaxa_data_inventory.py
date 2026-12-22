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

"""Collect candidate key dependencies from stopped QuePaxa data voters."""

import argparse
import json
from pathlib import Path
import sys
import zlib

from recovery.evidence import pin_inventory_file, unique_fields
from recovery.quepaxa import Shard, data_directories
from recovery.quepaxa_history import history_targets
from recovery.quepaxa_inventory import collect_replicas


def validate_identity(root, generations, cache, root_id, *_profiles):
    # Match storage/db/root_identity.zig. Compare against independent placement
    # information before assigning owners to the envelopes on this disk.
    path = root / "root_identity.checkpoint"
    generation = generations.get(path)
    if generation is None or generation[2] != 32:
        raise ValueError("missing or invalid data root checkpoint")
    raw, _ = pin_inventory_file(path, generation, cache)
    if (
        raw[:8] != b"AFROOTI1"
        or int.from_bytes(raw[8:12], "little") != 1
        or raw[12:28].hex() != root_id
        or zlib.crc32(raw[:28]) != int.from_bytes(raw[28:], "little")
    ):
        raise ValueError("data root checkpoint disagrees with enrollment")


def collect(
    incarnation,
    members,
    shards,
    voters,
    retained=(),
    *,
    disk_shards=(),
    retired_members=(),
    histories=(),
):
    """Use either a shared placement or an exhaustive per-disk placement list."""
    shards = tuple(shards)
    placements = {}
    for path, shard in disk_shards:
        placements.setdefault(Path(path).absolute(), []).append(shard)
    if bool(shards) == bool(placements):
        raise ValueError("choose either shared or per-disk QuePaxa placements")
    voters, retained = tuple(voters), tuple(retained)
    disks = {Path(entry[1]).absolute() for entry in (*voters, *retained)}
    if placements and placements.keys() != disks:
        raise ValueError("expected placements for exactly the declared disks")
    # Historical copies can precede a membership change. Live replicas of
    # one group must agree on both the application and the active epoch.
    live = {}
    for _, path, *_ in voters:
        for shard in shards or placements[Path(path).absolute()]:
            if live.setdefault(shard.group, shard) != shard:
                raise ValueError("inconsistent live QuePaxa placements")
    archives = {}
    for path, application, profile, pin in histories:
        root = Path(path).absolute()
        if root not in disks:
            raise ValueError("history references an undeclared disk")
        archives.setdefault(root, []).append((application, profile, pin))
    retained_roots = {Path(entry[1]).absolute() for entry in retained}
    root_nodes = {}

    def targets(node, scope, root, root_id, wal, data, primary):
        if root_nodes.setdefault(root_id, node) != node:
            raise ValueError("same data root claimed by multiple voters")
        profiles = {"wal": wal, "data": data, "primary": primary}
        history = list(history_targets(node, scope, archives.get(root, ())))
        # A drained voter replaces its original WAL with a sealed archive.
        # An outage leaves that WAL intact. Require exact owner agreement
        # and account for every envelope in either case.
        sealed = {target.predecessor_owner for _, target, _ in history}
        for target in data_directories(
            node, scope, root_id, shards or placements[root]
        ):
            if target.role == "wal" and target.owner in sealed:
                if root not in retained_roots:
                    raise ValueError(
                        "active QuePaxa WAL cannot be a sealed predecessor"
                    )
                continue
            yield target.path, target, profiles[target.role]
        yield from history

    return collect_replicas(
        incarnation,
        members,
        voters,
        retained,
        targets,
        validate_root=validate_identity,
        retired_members=retired_members,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--incarnation", required=True)
    parser.add_argument("--members", type=int, nargs="+", required=True)
    parser.add_argument("--retired-members", type=int, nargs="+", default=[])
    parser.add_argument(
        "--history",
        nargs=4,
        action="append",
        default=[],
        metavar=("ROOT", "APPLICATION", "PROFILE", "PIN_FILE"),
    )
    assignment = parser.add_mutually_exclusive_group(required=True)
    assignment.add_argument(
        "--disk-shard",
        nargs=4,
        action="append",
        default=[],
        metavar=("ROOT", "GROUP", "APPLICATION", "EPOCH"),
    )
    assignment.add_argument(
        "--shard",
        type=int,
        nargs=3,
        action="append",
        default=[],
        metavar=("GROUP", "APPLICATION", "EPOCH"),
    )
    for flag in ("--voter", "--retained"):
        parser.add_argument(
            flag,
            action="append",
            nargs=6,
            required=flag == "--voter",
            default=[],
            metavar=("NODE", "ROOT", "ROOT_ID", "WAL", "DATA", "PRIMARY"),
        )
    args = parser.parse_args()
    try:
        result = collect(
            args.incarnation,
            args.members,
            [Shard(*fields) for fields in args.shard],
            args.voter,
            args.retained,
            disk_shards=[
                (path, Shard(*map(int, fields))) for path, *fields in args.disk_shard
            ],
            retired_members=args.retired_members,
            histories=[
                (
                    root,
                    int(app),
                    profile,
                    json.loads(Path(pin).read_text(), object_pairs_hook=unique_fields),
                )
                for root, app, profile, pin in args.history
            ],
        )
    except (OSError, ValueError, RuntimeError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
