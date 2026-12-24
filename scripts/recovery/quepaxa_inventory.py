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

"""Collect and pin stopped QuePaxa catalog and data replica dependencies."""

import json
from pathlib import Path
import re

from recovery.evidence import pin_inventory_file
from recovery.envelope_rotation import standalone_control_inventory
from recovery.quepaxa_journals import (
    HISTORY_PACKAGE,
    check_result_journals,
    require_transfer_coverage,
    resolve_generation,
)
from recovery.quepaxa import parse_consensus_owner
from recovery.quepaxa_history import HistoryDirectory, history_fields
from recovery.replica_directories import Directory
from recovery.replica_roster import ReplicaRoster
from recovery.replica_envelopes import EnvelopeRegister
from recovery.retained_inventory import (
    directory_envelope_members,
    retained_table_envelopes,
    predecessor_binding,
    predecessor_conflicts,
    inventory,
)


def select_data_wals(root, targets, generations, scope):
    """Preserve logical store references while following each physical selector."""
    selected = {}
    for position, (label, target, profile) in enumerate(targets):
        if target.role != "wal":
            continue
        generation = resolve_generation((root / target.path).parent, generations)
        if generation.snapshot is None:
            continue
        if not re.fullmatch(r"[0-9a-f]{32}", scope or "") or not int(scope, 16):
            raise ValueError("expected nonzero ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE")
        path = str(generation.wal.relative_to(root))
        targets[position] = label, target._replace(path=path), profile
        selected[path] = generation
    return selected


def generation_fields(target, generation, scope, generations, cache):
    """Pin the independently wrapped snapshot to the same cut as its selected WAL."""
    _, _, group, _, _, _ = parse_consensus_owner(target.owner)
    package = generation.snapshot
    _, digest = pin_inventory_file(package, generations[package], cache)
    return {
        "quepaxa_generation": {
            "id": generation.generation_id.hex()
            if generation.generation_id is not None
            else None,
            "selector_sha256": generation.selector_sha256,
            "snapshot_index": generation.snapshot_index,
            "snapshot_hash": generation.snapshot_hash.hex(),
            "cut_index": generation.cut_index,
            "cut_hash": generation.cut_hash.hex()
            if generation.cut_hash is not None
            else None,
            "transfer_scope": scope,
            "group": group,
        },
        "quepaxa_package_sha256": digest,
    }


def collect_replicas(
    incarnation,
    members,
    voters,
    retained,
    derive_targets,
    *,
    validate_root=None,
    data_snapshot_scope=None,
    validate_catalog=None,
    indexes=None,
    retired_members=(),
    replica_envelopes_pin=None,
):
    """Collect the exact directory set for live and explicitly retired QuePaxa voters."""
    if not re.fullmatch(r"[0-9a-f]{32}", incarnation):
        raise ValueError("expected the 32-character catalog incarnation")
    scope = incarnation.encode().hex()
    register = EnvelopeRegister.load(replica_envelopes_pin)
    roster = ReplicaRoster(members, retired_members)
    roots = {}
    copies = []
    cache = {}
    for kind, entries in (("voter", voters), ("retained", retained)):
        for position, (node, path, *options) in enumerate(entries):
            if not re.fullmatch(r"[1-9][0-9]{0,19}", node):
                raise ValueError("unexpected QuePaxa voter")
            roster.record(
                int(node),
                retained=kind == "retained",
                root_id=options[0] if validate_root is not None else None,
            )
            root = Path(path).absolute()
            if any(root.is_relative_to(r) or r.is_relative_to(root) for r in roots):
                raise ValueError("overlapping QuePaxa roots")
            targets = list(derive_targets(int(node), scope, root, *options))
            snapshot = directory_envelope_members(root, track_payloads=True)
            envelopes, required, generations, snapshots = snapshot
            manifests = {
                (root / target.path).parent / "archive.v1.json"
                for _, target, _ in targets
                if isinstance(target, HistoryDirectory)
            }
            if manifests != {
                path
                for path in generations
                if path.name == "archive.v1.json"
                and path.is_relative_to(root / "quepaxa-history-archives")
            }:
                raise ValueError("incomplete QuePaxa history manifest inventory")
            selected = {}
            if validate_root is not None:
                selected = select_data_wals(
                    root, targets, generations, data_snapshot_scope
                )
            packages = {
                (root / t.path).parent / HISTORY_PACKAGE
                for _, t, _ in targets
                if isinstance(t, HistoryDirectory)
                and "snapshot_index" in t.quepaxa_history
            }
            packages.update(g.snapshot for g in selected.values())
            require_transfer_coverage(generations, packages)
            if validate_root is not None:
                check_result_journals(root, generations, (t for _, t, _ in targets))
            if validate_catalog is not None:
                validate_catalog(root, generations, retained=kind == "retained")
            history = {}
            if validate_root is not None:
                validate_root(root, generations, cache, *options)
                profiles = {
                    (root / t.path).parent: profile
                    for _, t, profile in targets
                    if Path(t.path).name == "table-db"
                }
                history = retained_table_envelopes(
                    "quepaxa", options[0], profiles, generations
                )
                for path, owner in history.items():
                    relative = path.parent.relative_to(root)
                    profile = profiles[root / relative.parts[0]]
                    targets.append(
                        (
                            str(relative),
                            Directory("primary", str(relative), owner),
                            profile,
                        )
                    )
            expected = {root / t.path / "directory.key" for _, t, _ in targets}
            if envelopes != expected or not required <= envelopes or snapshots:
                difference = (expected ^ envelopes) | (required - envelopes) | snapshots
                first = min(difference).relative_to(root)
                raise ValueError(
                    f"expected exactly the declared QuePaxa directory envelopes, "
                    f"{len(difference)} mismatches starting at {first}"
                )
            primaries = {}
            start = len(copies)
            roots[root] = snapshot
            for label, target, profile in targets:
                envelope = root / target.path / "directory.key"
                _, digest = pin_inventory_file(envelope, generations[envelope], cache)
                copies.append(
                    dict(
                        ref=f"{kind}-{position}/node-{node}/{label}",
                        path=str(envelope),
                        format="directory_key",
                        owner=target.owner,
                        sha256=digest,
                        recovery_profile=profile,
                    )
                )
                if envelope.parent.name == "table-db" or (
                    envelope in history and envelope.parent.name != "change_journal"
                ):
                    primaries[envelope.parent] = copies[-1]
                if isinstance(target, HistoryDirectory):
                    copies[-1].update(history_fields(root, target, generations, cache))
                elif target.path in selected:
                    copies[-1].update(
                        generation_fields(
                            target,
                            selected[target.path],
                            data_snapshot_scope,
                            generations,
                            cache,
                        )
                    )
                copies.extend(standalone_control_inventory(copies[-1]))
            if indexes is not None:
                indexes.extend(copies, generations, primaries, envelopes=copies[start:])
            if register is not None:
                register.disk(copies[start:], retained=kind == "retained")
    roster.finish()
    manifest = {"version": 1, "copies": copies}
    validate_collection(manifest)
    for root, snapshot in roots.items():
        if directory_envelope_members(root, track_payloads=True) != snapshot:
            raise ValueError("QuePaxa replica changed during collection")
    if indexes is not None:
        indexes.finish()
    if register is not None:
        register.finish()
    return manifest


def validate_collection(manifest):
    """Reject divergent catalog pins before publishing a new disk inventory."""
    inventory(json.dumps(manifest))
    predecessors = {}
    for copy in manifest["copies"]:
        if "quepaxa_history" in copy:
            key, cut = predecessor_binding(copy)
            if predecessors.setdefault(key, cut) != cut:
                raise ValueError("conflicting QuePaxa predecessor cuts")
    if any(predecessor_conflicts(predecessors)):
        raise ValueError("inconsistent QuePaxa predecessor sequence")
