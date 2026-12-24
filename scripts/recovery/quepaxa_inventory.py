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
from recovery.envelope_rotation import (
    control_inventory,
    primary_control_inventory,
    storage_controls,
)
from recovery.quepaxa import CATALOG_STORES, metadata_role
from recovery.quepaxa_history import HistoryDirectory, history_fields
from recovery.replica_directories import Directory
from recovery.replica_roster import ReplicaRoster
from recovery.retained_inventory import (
    directory_envelope_members,
    retained_table_envelopes,
    predecessor_binding,
    predecessor_conflicts,
    inventory,
)


def collect_replicas(
    incarnation,
    members,
    voters,
    retained,
    derive_targets,
    *,
    validate_root=None,
    indexes=None,
    retired_members=(),
):
    """Collect the exact directory set for live and explicitly retired QuePaxa voters."""
    if not re.fullmatch(r"[0-9a-f]{32}", incarnation):
        raise ValueError("expected the 32-character catalog incarnation")
    scope = incarnation.encode().hex()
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
                if CATALOG_STORES.get(metadata_role(target.owner)) == target.path:
                    controls = storage_controls(
                        envelope.parent, {}, require_logged=True
                    )
                    copies.extend(control_inventory(copies[-1], controls))
                elif target.path == "api-transaction-sessions":
                    copies.extend(primary_control_inventory(copies[-1]))
            if indexes is not None:
                indexes.extend(copies, generations, primaries, envelopes=copies[start:])
    roster.finish()
    manifest = {"version": 1, "copies": copies}
    validate_collection(manifest)
    for root, snapshot in roots.items():
        if directory_envelope_members(root, track_payloads=True) != snapshot:
            raise ValueError("QuePaxa replica changed during collection")
    if indexes is not None:
        indexes.finish()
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
