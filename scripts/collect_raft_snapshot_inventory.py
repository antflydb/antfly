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

"""Collect a candidate retained-key inventory from stopped Raft voters or operator journals."""

import argparse
import json
from pathlib import Path
import sys
import subprocess

from collect_vector_inventory import ReplicaIndexes
from recovery import metadata_auth
from recovery import replica_envelopes
from recovery.authority import pin_file, read_bytes
from recovery.envelope_rotation import (
    checkpoint_journal_inventory,
    standalone_control_inventory,
)
from recovery.evidence import (
    pin_inventory_file as _pin,
    unique_fields,
    validate_data_root,
    enrollment_envelopes,
)
from recovery.generations import recovery_generation, current_generations
from recovery.key_dependency import valid_transfer_scope, validate_wal_owner
from recovery.replica_directories import (
    DATA_JOBS,
    job_directory,
    jobs_present,
    transaction_sessions,
    group_projection,
    root_directories,
    table_directories,
)
from recovery.replica_roster import ReplicaRoster
from recovery.retained_inventory import (
    directory_envelope_members,
    retained_table_envelopes,
    inventory,
    raft_snapshot_members,
)


def _table(root, owner, profile, position, cache, tables, inputs, indexes, copies):
    group = root.parent
    disk = group.parent
    if group in tables:
        raise ValueError("duplicate Raft table root")
    marker = group / "table-directory-key.enrolled"
    checkpoint = disk / "root_identity.checkpoint"
    for path in (checkpoint, marker):
        if path.is_symlink():
            raise ValueError("expected physical Raft enrollment files")
        inputs.append(recovery_generation(path))
    parts = validate_wal_owner(owner)
    validate_data_root(disk, dict(inputs[-2:]), cache, parts[1])
    targets = {
        disk / item.path / "directory.key": item.owner
        for item in table_directories("raft", parts[1], int(parts[2]))
    }
    if targets.keys() != set(enrollment_envelopes(marker)):
        raise ValueError("Raft enrollment differs from WAL group")
    snapshot = directory_envelope_members(group, track_payloads=True, table_group=True)
    envelopes, required, generations, snapshots = snapshot
    targets.update(retained_table_envelopes("raft", parts[1], {group}, generations))
    if envelopes != set(targets) or not required <= envelopes or snapshots:
        raise ValueError("expected Raft primary, change journal and enrolled history")
    tables[group] = snapshot
    start = len(copies)
    primaries = {}
    for path, identity in targets.items():
        _, digest = _pin(path, generations[path], cache)
        copies.append(
            dict(
                ref=f"voter-{position}/{path.relative_to(group)}",
                path=str(path),
                format="directory_key",
                owner=identity,
                sha256=digest,
                recovery_profile=profile,
            )
        )
        if path.parent.name != "change_journal":
            primaries[path.parent] = copies[-1]
    indexes.extend(copies, generations, primaries, envelopes=copies[start:])


def _projections(root, owner, data, primary, position, cache, layouts, copies):
    # _table has checked the WAL owner against the physical root checkpoint.
    parts = validate_wal_owner(owner)
    disk = root.parent.parent
    targets = root_directories(parts[1])
    if jobs_present(disk, DATA_JOBS):
        targets.append(job_directory(DATA_JOBS, transaction_sessions(parts[1]).owner))
    targets.append(group_projection(parts[1], int(parts[2])))
    for target in targets:
        directory = disk / target.path
        if directory in layouts:
            raise ValueError("duplicate Raft replica directory")
        path = directory / "directory.key"
        snapshot = directory_envelope_members(directory, track_payloads=True)
        envelopes, required, generations, files = snapshot
        if envelopes != {path} or not required <= envelopes or files:
            raise ValueError("expected exactly one Raft replica envelope")
        layouts[directory] = snapshot
        _, digest = _pin(path, generations[path], cache)
        copies.append(
            dict(
                ref=f"voter-{position}/{target.path}/directory.key",
                path=str(path),
                format="directory_key",
                owner=target.owner,
                sha256=digest,
                recovery_profile=data if target.role == "data" else primary,
            )
        )

        copies.extend(standalone_control_inventory(copies[-1]))


def _profiles(entries, roots, label):
    profiles = {}
    for path, *names in entries:
        root = Path(path).absolute()
        if (
            len(names) != (2 if label == "snapshot" else 1)
            or root in profiles
            or root not in roots
            or any(not name.strip() for name in names)
        ):
            raise ValueError(f"invalid or duplicate Raft {label} profile")
        profiles[root] = names
    if profiles and profiles.keys() != roots.keys():
        raise ValueError(f"expected a {label} profile for every voter")
    return profiles


def _journal(entry, position, inputs, layouts):
    """Only import the envelope from a successful local recovery preview.

    This is candidate inventory. The separate retained verifier still opens
    the envelope and all WAL controls with the independently approved owner.
    """
    directory, owner, filename = entry
    root = Path(directory).absolute()
    if root in layouts:
        raise ValueError("duplicate operator journal")
    pins = pin_file(filename)
    inputs.extend(pins)
    report = json.loads(read_bytes(pins, limit=65536), object_pairs_hook=unique_fields)
    if (
        not isinstance(report, dict)
        or report.get("failure", True) is not None
        or report.get("confirmed", True) is not None
        or not isinstance(report.get("binding"), dict)
        or not isinstance(report["binding"].get("ref"), dict)
        or not isinstance(report.get("next"), dict)
        or report["next"].get("ref") != report["binding"]["ref"]
        or type(report.get("generation")) is not int
        or not 0 < report["generation"] < 2**64
        or type(report["next"].get("generation")) is not int
        or report["next"]["generation"] != report["generation"]
    ):
        raise ValueError("expected a recovered managed-checkpoint preview")
    snapshot = directory_envelope_members(root, track_payloads=True)
    envelopes, _, _, snapshots = snapshot
    if envelopes != {root / "directory.key"} or snapshots:
        raise ValueError("expected a dedicated operator journal")
    layouts[root] = snapshot
    return checkpoint_journal_inventory(
        root, owner, report.get("journal"), ref=f"operator-{position}"
    )


def collect(
    voters,
    *,
    members=None,
    retired_members=(),
    retained=(),
    tables=(),
    checkpoint_journals=(),
    voter_profiles=(),
    apply_profiles=(),
    antfly=None,
    keyring_profiles=None,
    retained_wals=(),
    retained_checkpoints=(),
    replica_envelopes_pin=None,
    auth_roots=(),
    digest_cache=None,
):
    """Collect voter snapshots and independently retained operator directories."""
    register = replica_envelopes.EnvelopeRegister.load(replica_envelopes_pin)
    if members is None and (retired_members or retained or (register and voters)):
        raise ValueError("retained disks require an independent --members roster")
    roster = ReplicaRoster(members, retired_members) if members is not None else None
    group = None
    live_scope = None
    roots = {}
    for archived, entries in ((False, voters), (True, retained)):
        for path, owner, scope in entries:
            root = Path(path).absolute()
            parts = validate_wal_owner(owner)
            if not parts or not valid_transfer_scope(scope):
                raise ValueError("expected a data WAL owner and transfer scope")
            if root.parts[-2:] != (f"group-{parts[2]}", f"node-{parts[3]}"):
                raise ValueError("voter path differs from WAL group or node")
            if roster is not None:
                # The root incarnation is local to each disk. Historical
                # transfer scopes may differ after a deployment cutover.
                if group is None:
                    group = parts[2]
                if group != parts[2]:
                    raise ValueError("Raft roster spans multiple groups")
                if not archived:
                    if live_scope is None:
                        live_scope = scope
                    if live_scope != scope:
                        raise ValueError("live Raft transfer scopes disagree")
                roster.record(int(parts[3]), retained=archived, root_id=parts[1])
            if root in roots:
                raise ValueError("duplicate voter root")
            roots[root] = (owner, scope, directory_envelope_members(root), archived)

    if roster is not None:
        roster.finish()

    profiles = _profiles(tables, roots, "table")
    recovery = _profiles(voter_profiles, roots, "snapshot")
    projections = _profiles(apply_profiles, roots, "apply")
    if projections and not (profiles and recovery and roster):
        raise ValueError(
            "apply inventory requires --members, --table and --voter-profiles"
        )
    if not profiles and (antfly is not None or keyring_profiles is not None):
        raise ValueError("vector verification requires --table")
    indexes = ReplicaIndexes(
        antfly, keyring_profiles, retained_wals, retained_checkpoints
    )
    layouts = {}
    table_groups = {}
    auth = metadata_auth.catalog_auth_roots(auth_roots)
    auth_pins = {}
    mounts = {}
    auth_nodes = {}
    disks = {root.parent.parent for root in profiles}
    if not auth.keys() <= disks:
        raise ValueError("auth root without a declared Raft primary disk")
    inputs = []
    copies = []
    # A locked rotation can re-scan immediately after a batch. The cache is
    # process-local and keyed by the complete file generation. _pin still
    # checks each physical name even when its bytes were already hashed.
    cache = {} if digest_cache is None else digest_cache
    for position, (root, (owner, scope, snapshot, archived)) in enumerate(
        roots.items()
    ):
        start = len(copies)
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
            if recovery:
                wal, transfer = recovery[root]
                row["recovery_profile"] = wal
                if path != envelope:
                    row["transfer_recovery_profile"] = transfer
            rows.append(row)
        _, declared = raft_snapshot_members(root, rows, root)
        if set(declared) != files:
            raise ValueError("unaccounted snapshot files")
        copies.extend(rows)
        copies.extend(standalone_control_inventory(rows[0]))
        if profiles:
            _table(
                root,
                owner,
                profiles[root][0],
                position,
                cache,
                table_groups,
                inputs,
                indexes,
                copies,
            )

        if projections:
            _projections(
                root,
                owner,
                projections[root][0],
                profiles[root][0],
                position,
                cache,
                layouts,
                copies,
            )

        disk = root.parent.parent
        if profiles:
            sibling = metadata_auth.default_data_auth(disk, auth_pins)
            configured = auth.pop(disk, None)
            if configured:
                path, profile = configured
                if (sibling and sibling != path) or any(
                    path.is_relative_to(d) or d.is_relative_to(path)
                    for d in (*disks, *mounts)
                ):
                    raise ValueError("misplaced or overlapping Raft auth root")
                mount, extra = metadata_auth.collect_mount(path)
                node = validate_wal_owner(owner)[3]
                if auth_nodes.setdefault(mount.owner, node) != node:
                    raise ValueError("auth identity claimed by multiple voters")
                mounts[path] = mount
                layouts[path] = extra
                key = path / "directory.key"
                _, digest = _pin(key, extra[2][key], cache)
                row = dict(
                    ref=f"voter-{position}/auth/directory.key",
                    path=str(key),
                    owner=mount.owner,
                    format="directory_key",
                    sha256=digest,
                    recovery_profile=profile,
                )
                copies.append(row)
                copies.extend(standalone_control_inventory(row))
        if register is not None:
            register.disk(copies[start:], retained=archived)

    for position, entry in enumerate(checkpoint_journals):
        journal = _journal(entry, position, inputs, layouts)
        if register is not None:
            register.disk(journal, retained=True)
        copies.extend(journal)

    manifest = {"version": 1, "copies": copies}
    inventory(json.dumps(manifest), mount_pins=auth_pins)
    metadata_auth.require_data_auth(copies, Path(), auth_pins)
    inputs.extend(auth_pins.items())
    for root, (_, _, snapshot, _) in roots.items():
        if directory_envelope_members(root) != snapshot:
            raise ValueError("voter layout changed during collection")
    for group_path, snapshot in table_groups.items():
        if (
            directory_envelope_members(
                group_path, track_payloads=True, table_group=True
            )
            != snapshot
        ):
            raise ValueError("Raft replica directory changed during collection")
    for directory, snapshot in layouts.items():
        if directory_envelope_members(directory, track_payloads=True) != snapshot:
            raise ValueError("Raft replica directory changed during collection")
    if any(path.is_symlink() for path, _ in inputs) or not current_generations(inputs):
        raise ValueError("Raft enrollment changed during collection")
    for mount in mounts.values():
        mount.check_publication()
    indexes.finish()
    if register is not None:
        register.finish()
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--voter",
        action="append",
        nargs=3,
        default=[],
        metavar=("NODE_ROOT", "WAL_OWNER", "TRANSFER_SCOPE"),
    )
    parser.add_argument(
        "--checkpoint-journal",
        action="append",
        nargs=3,
        default=[],
        metavar=("DIRECTORY", "OWNER", "PREVIEW_JSON"),
        help=(
            "stopped operator directory and successful antfly storage managed-checkpoint "
            "preview output. Audit each directory with --directory-envelope-root, "
            "--directory-keyring and --require-key-descriptors"
        ),
    )
    parser.add_argument(
        "--members",
        type=int,
        nargs="+",
        help="expected live voter IDs for one Raft group",
    )
    parser.add_argument("--retired-members", type=int, nargs="+", default=[])
    parser.add_argument(
        "--retained",
        action="append",
        nargs=3,
        default=[],
        metavar=("NODE_ROOT", "WAL_OWNER", "TRANSFER_SCOPE"),
        help="separate disk copy of a live or removed member, requires --members",
    )
    parser.add_argument(
        "--table",
        action="append",
        nargs=2,
        default=[],
        metavar=("NODE_ROOT", "PRIMARY_PROFILE"),
        help="include the sibling table and change journal for every voter",
    )
    parser.add_argument(
        "--voter-profiles",
        action="append",
        nargs=3,
        default=[],
        metavar=("NODE_ROOT", "WAL_PROFILE", "TRANSFER_PROFILE"),
        help="select independent WAL and snapshot transfer keyrings for each disk",
    )
    parser.add_argument(
        "--apply-profile",
        action="append",
        nargs=2,
        default=[],
        metavar=("NODE_ROOT", "DATA_PROFILE"),
        help="include both apply stores and transaction sessions for every voter",
    )
    ReplicaIndexes.add_arguments(parser)
    replica_envelopes.add_arguments(parser)
    metadata_auth.add_arguments(parser)
    args = parser.parse_args(argv)
    if not args.voter and not args.checkpoint_journal:
        parser.error("expected --voter or --checkpoint-journal")
    try:
        result = collect(
            args.voter,
            checkpoint_journals=args.checkpoint_journal,
            members=args.members,
            retired_members=args.retired_members,
            replica_envelopes_pin=args.replica_envelopes,
            auth_roots=args.auth_root,
            retained=args.retained,
            tables=args.table,
            voter_profiles=args.voter_profiles,
            apply_profiles=args.apply_profile,
            antfly=args.antfly,
            keyring_profiles=args.keyring_profiles,
            retained_wals=args.retained_vector_wal,
            retained_checkpoints=args.retained_index_checkpoint,
        )
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
