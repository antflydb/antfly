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
from recovery.quepaxa_history import HistoryDirectory, history_fields
from verify_retained_backup_keys import directory_envelope_members, inventory


def collect_replicas(
    incarnation,
    members,
    voters,
    retained,
    derive_targets,
    *,
    validate_root=None,
    vectors=None,
    retired_members=(),
):
    """Collect the exact directory set for live and explicitly retired QuePaxa voters."""
    if not re.fullmatch(r"[0-9a-f]{32}", incarnation):
        raise ValueError("expected the 32-character catalog incarnation")
    scope = incarnation.encode().hex()
    if any(type(node) is not int or not 0 < node < 2**64 for node in members):
        raise ValueError("invalid roster member")
    roster = set(members)
    if not roster or len(roster) != len(members):
        raise ValueError("expected distinct QuePaxa members")
    retired = set(retired_members)
    if (
        any(type(node) is not int or not 0 < node < 2**64 for node in retired_members)
        or len(retired) != len(retired_members)
        or retired & roster
    ):
        raise ValueError(
            "expected distinct retired QuePaxa members outside the live roster"
        )
    retained_nodes = set()
    live = set()
    roots = {}
    copies = []
    cache = {}
    for kind, entries in (("voter", voters), ("retained", retained)):
        allowed = roster if kind == "voter" else roster | retired
        for position, (node, path, *options) in enumerate(entries):
            if not re.fullmatch(r"[1-9][0-9]{0,19}", node) or int(node) not in allowed:
                raise ValueError("unexpected QuePaxa voter")
            if kind == "voter":
                if int(node) in live:
                    raise ValueError("duplicate live QuePaxa voter")
                live.add(int(node))
            else:
                retained_nodes.add(int(node))
            root = Path(path).absolute()
            if any(root.is_relative_to(r) or r.is_relative_to(root) for r in roots):
                raise ValueError("overlapping QuePaxa roots")
            targets = list(derive_targets(int(node), scope, root, *options))
            expected = {root / t.path / "directory.key" for _, t, _ in targets}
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
            if validate_root is not None:
                validate_root(root, generations, cache, *options)
            if envelopes != expected or not required <= envelopes or snapshots:
                raise ValueError(
                    "expected exactly the declared QuePaxa directory envelopes"
                )
            primaries = {}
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
                if envelope.parent.name == "table-db":
                    primaries[envelope.parent] = copies[-1]
                if isinstance(target, HistoryDirectory):
                    copies[-1].update(history_fields(root, target, generations, cache))
            if vectors is not None:
                vectors.extend(copies, generations, primaries)
    if not retired <= retained_nodes:
        raise ValueError("missing retained disk for retired QuePaxa member")
    if live != roster:
        raise ValueError("incomplete live QuePaxa roster")
    manifest = {"version": 1, "copies": copies}
    inventory(json.dumps(manifest))
    for root, snapshot in roots.items():
        if directory_envelope_members(root, track_payloads=True) != snapshot:
            raise ValueError("QuePaxa replica changed during collection")
    if vectors is not None:
        vectors.finish()
    return manifest
