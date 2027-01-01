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
from recovery.quepaxa_journals import (
    HISTORY_PACKAGE,
    check_result_journals,
    require_transfer_coverage,
    resolve_catalog_generation,
    resolve_generation,
)
from recovery.quepaxa import (
    CATALOG_GROUP,
    CheckpointPrefixes,
    Shard,
    parse_consensus_owner,
)
from recovery.quepaxa_history import HistoryDirectory, history_fields
from recovery.replica_directories import Directory
from recovery.replica_inventory import collect_stopped
from recovery.retained_inventory import (
    retained_table_envelopes,
    quepaxa_cut_bindings,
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
        "quepaxa_generation": generation.pin(group, scope),
        "quepaxa_package_sha256": digest,
    }


def catalog_fields(target, generation, voters, voter_generation, generations, cache):
    """Pin the encrypted projection and the exact roster for the metadata MAC."""
    package = generation.snapshot
    _, digest = pin_inventory_file(package, generations[package], cache)
    return {
        "quepaxa_generation": generation.catalog_pin(
            target.owner, voters, voter_generation
        ),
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
    retained_catalog_voters=(),
    catalog_snapshot_profiles=(),
    indexes=None,
    retired_members=(),
    replica_envelopes_pin=None,
    auth_roots=(),
    retained_returns=None,
):
    """Collect the exact directory set for live and explicitly retired QuePaxa voters."""
    if not re.fullmatch(r"[0-9a-f]{32}", incarnation):
        raise ValueError("expected the 32-character catalog incarnation")
    scope = incarnation.encode().hex()
    prefixes = CheckpointPrefixes()
    historical = {}
    for path, roster in retained_catalog_voters:
        root = Path(path).absolute()
        if root in historical:
            raise ValueError("duplicate retained catalog roster")
        historical[root] = roster

    snapshot_profiles = {}
    for path, profile in catalog_snapshot_profiles:
        root = Path(path).absolute()
        if root in snapshot_profiles:
            raise ValueError("duplicate catalog snapshot profile")
        snapshot_profiles[root] = profile

    def prepare(node, root, options, generations, cache, retained):
        # Only registered, stopped donors can simultaneously retain a sealed
        # archive and its old WAL. Decide from the same pinned disk walk.
        extra = {"generations": generations} if retained_returns else {}
        targets = list(derive_targets(node, scope, root, *options, **extra))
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
            selected = select_data_wals(root, targets, generations, data_snapshot_scope)
        fields = {}
        if validate_catalog is not None:
            rebuilt = validate_catalog(root, generations, retained=retained)
            catalog = resolve_catalog_generation(root, generations)
            if rebuilt is not None and catalog.snapshot is None:
                fields["wal"] = {"quepaxa_voter_generation": rebuilt}
            if catalog.snapshot is not None:
                (position,) = (
                    i for i, (_, t, _) in enumerate(targets) if t.role == "wal"
                )
                label, target, profile = targets[position]
                if parse_consensus_owner(target.owner)[2] != CATALOG_GROUP:
                    raise ValueError("agent cannot select a catalog snapshot")
                path = str(catalog.wal.relative_to(root))
                targets[position] = label, target._replace(path=path), profile
                roster = historical.pop(root, None) if retained else None
                fields[path] = catalog_fields(
                    target,
                    catalog,
                    sorted(members) if roster is None else roster,
                    rebuilt,
                    generations,
                    cache,
                )
                fields[path]["catalog_recovery_profile"] = snapshot_profiles.pop(
                    root, options[1]
                )
        packages = {
            (root / t.path).parent / HISTORY_PACKAGE
            for _, t, _ in targets
            if isinstance(t, HistoryDirectory) and "snapshot_index" in t.quepaxa_history
        }
        packages.update(g.snapshot for g in selected.values())
        if validate_catalog is not None and catalog.snapshot is not None:
            packages.add(catalog.snapshot)
        require_transfer_coverage(generations, packages)
        if validate_root is not None:
            check_result_journals(
                root, generations, (t for _, t, _ in targets), prefixes=prefixes
            )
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
        for _, target, _ in targets:
            if isinstance(target, HistoryDirectory):
                fields[target.path] = history_fields(root, target, generations, cache)
                # An uncompacted live WAL may have no generation pin. Still
                # compare its cursor and archive header with each earlier seal.
                _, app, group, epoch, _, _ = parse_consensus_owner(
                    target.predecessor_owner
                )
                cut = target.quepaxa_history["ready"]["cut"]
                prefixes.observe(
                    Shard(group, app, epoch), cut["index"], bytes(cut["hash"])
                )
            elif target.path in selected:
                fields[target.path] = generation_fields(
                    target,
                    selected[target.path],
                    data_snapshot_scope,
                    generations,
                    cache,
                )
        return targets, history, fields

    manifest = collect_stopped(
        "QuePaxa",
        members,
        voters,
        retained,
        prepare,
        validate_collection,
        pin_inventory_file,
        retired_members=retired_members,
        replica_envelopes_pin=replica_envelopes_pin,
        auth_roots=auth_roots,
        indexes=indexes,
        data_roots=validate_root is not None,
        retained_returns=retained_returns,
    )
    if snapshot_profiles:
        raise ValueError("recovery profile without a matching selected catalog")
    if historical:
        raise ValueError("retained roster without a matching selected catalog")
    return manifest


def validate_collection(manifest):
    """Reject divergent catalog pins before publishing a new disk inventory."""
    inventory(json.dumps(manifest))
    predecessors = {}
    for copy in manifest["copies"]:
        for key, cut in quepaxa_cut_bindings(copy):
            if predecessors.setdefault(key, cut) != cut:
                raise ValueError("conflicting QuePaxa predecessor cuts")
    if any(predecessor_conflicts(predecessors)):
        raise ValueError("inconsistent QuePaxa predecessor sequence")
