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
import os
from pathlib import Path
import sys
import subprocess

from collect_vector_inventory import ReplicaIndexes
from recovery import metadata_auth, retained_return, return_lineage
from recovery import replica_envelopes
from recovery.evidence import validate_data_root, unique_fields
from recovery.quepaxa import DataLineage, Shard, data_directories
from recovery.quepaxa_history import history_targets
from recovery.quepaxa_inventory import collect_replicas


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
    antfly=None,
    keyring_profiles=None,
    retained_wals=(),
    retained_checkpoints=(),
    replica_envelopes_pin=None,
    auth_roots=(),
    retained_only=False,
    approved_returns=(),
):
    """Use either a shared placement or an exhaustive per-disk placement list."""
    shards = tuple(shards)
    placements = {}
    for path, shard in disk_shards:
        placements.setdefault(Path(path).absolute(), []).append(shard)
    if bool(shards) == bool(placements):
        raise ValueError("choose either shared or per-disk QuePaxa placements")
    voters, retained = tuple(voters), tuple(retained)
    if retained_only != bool(approved_returns):
        raise ValueError("--retained-only and --approved-return must be used together")
    if retained_only and (voters or members or not replica_envelopes_pin):
        raise ValueError(
            "retained-only donors require --replica-envelopes and no live voters"
        )
    disks = {Path(entry[1]).absolute() for entry in (*voters, *retained)}
    if placements and placements.keys() != disks:
        raise ValueError("expected placements for exactly the declared disks")
    plans = retained_return.approvals(
        approved_returns,
        incarnation,
        retired_members,
        disk_shards=(
            (int(node), shard)
            for node, root, *_ in retained
            for shard in placements.get(Path(root).absolute(), ())
        ),
    )
    # Historical copies can precede a membership change. Live replicas of
    # one group must agree on both the application and the active epoch.
    lineage = DataLineage()
    for _, path, *_ in voters:
        for shard in shards or placements[Path(path).absolute()]:
            lineage.live(incarnation, shard.group, shard.application, shard.epoch)
    for _, path, *_ in retained:
        for shard in shards or placements[Path(path).absolute()]:
            lineage.retained(incarnation, shard.group, shard.application, shard.epoch)
    archives = {}
    for path, application, profile, pin in histories:
        root = Path(path).absolute()
        if root not in disks:
            raise ValueError("history references an undeclared disk")
        archives.setdefault(root, []).append((application, profile, pin))

    repairs = {p["source_group"]: p for p in plans.values() if p["source_epoch"] == 2}

    def targets(node, scope, root, root_id, wal, data, primary, *, generations=None):
        profiles = {"wal": wal, "data": data, "primary": primary}
        pins = archives.get(root, ())
        history = list(history_targets(node, scope, pins))
        for application, _, pin in pins:
            ready = pin["ready"]
            lineage.retained(
                incarnation,
                ready["group"],
                application,
                ready["predecessor_epoch"],
                sealed=True,
            )
        assigned = shards or placements[root]
        originals = ()
        retained_originals = set()
        if repairs:
            return_lineage.require_settled_wals(generations)
            if placements:
                assigned, originals = return_lineage.paired_placements(
                    node, scope, assigned, repairs
                )
                retained_originals = {
                    shard.wal_owner(node, scope)
                    for shard in assigned
                    if shard.epoch == 1 and shard.group in repairs
                }
        # A drained voter's archive normally replaces its old WAL. Before
        # the rename both can be intact. Each needs its own registered key.
        sealed = {target.predecessor_owner for _, target, _ in history}
        for target in data_directories(node, scope, root_id, assigned):
            if (
                target.role == "wal"
                and target.owner in sealed
                and (
                    target.owner not in retained_originals
                    or root / target.path not in generations
                )
            ):
                continue
            yield target.path, target, profiles[target.role]
        for original in originals:
            yield original.path, original, wal
        yield from history

    return collect_replicas(
        incarnation,
        members,
        voters,
        retained,
        targets,
        validate_root=validate_data_root,
        data_snapshot_scope=os.environ.get("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"),
        indexes=ReplicaIndexes(
            antfly, keyring_profiles, retained_wals, retained_checkpoints
        ),
        retired_members=retired_members,
        replica_envelopes_pin=replica_envelopes_pin,
        auth_roots=auth_roots,
        retained_returns=plans or None,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--incarnation", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--members", type=int, nargs="+", default=[])
    mode.add_argument(
        "--retained-only",
        action="store_true",
        help="collect registered donors after a protected native return to Raft",
    )
    parser.add_argument(
        "--approved-return",
        action="append",
        nargs=3,
        default=[],
        metavar=("APPROVALS", "GROUP", "DIGEST"),
        help="repeat for each protected group in the retained donor roster",
    )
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
        help=(
            "declare both epochs for a stopped repaired voter retaining its "
            "original and successor WALs on the same registered disk"
        ),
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
            default=[],
            metavar=("NODE", "ROOT", "ROOT_ID", "WAL", "DATA", "PRIMARY"),
        )
    ReplicaIndexes.add_arguments(parser)
    replica_envelopes.add_arguments(parser)
    metadata_auth.add_arguments(parser)
    args = parser.parse_args()
    if not args.retained_only and not args.voter:
        parser.error("expected at least one live --voter")
    try:
        result = collect(
            args.incarnation,
            args.members,
            [Shard(*fields) for fields in args.shard],
            args.voter,
            args.retained,
            antfly=args.antfly,
            keyring_profiles=args.keyring_profiles,
            retained_wals=args.retained_vector_wal,
            retained_checkpoints=args.retained_index_checkpoint,
            disk_shards=[
                (path, Shard(*map(int, fields))) for path, *fields in args.disk_shard
            ],
            retired_members=args.retired_members,
            retained_only=args.retained_only,
            approved_returns=args.approved_return,
            replica_envelopes_pin=args.replica_envelopes,
            auth_roots=args.auth_root,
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
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
