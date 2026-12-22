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

"""Collect candidate key dependencies from stopped fixed-roster QuePaxa data voters."""

import argparse
import json
import sys
import zlib

from collect_quepaxa_catalog_inventory import collect_replicas
from recovery.evidence import pin_inventory_file
from recovery.quepaxa import Shard, data_directories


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


def collect(incarnation, members, shards, voters, retained=()):
    """Each supplied disk must have the same shard placements and epochs."""
    shards = tuple(shards)
    root_nodes = {}

    def targets(node, scope, root_id, wal, data, primary):
        if root_nodes.setdefault(root_id, node) != node:
            raise ValueError("same data root claimed by multiple voters")
        profiles = {"wal": wal, "data": data, "primary": primary}
        for target in data_directories(node, scope, root_id, shards):
            yield target.path, target, profiles[target.role]

    return collect_replicas(
        incarnation, members, voters, retained, targets, validate_root=validate_identity
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--incarnation", required=True)
    parser.add_argument("--members", type=int, nargs="+", required=True)
    parser.add_argument(
        "--shard",
        type=int,
        nargs=3,
        action="append",
        required=True,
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
        )
    except (OSError, ValueError, RuntimeError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
