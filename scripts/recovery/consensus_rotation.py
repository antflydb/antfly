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

"""Replay detached QuePaxa data WAL and projection rotation evidence."""

from collections import ChainMap
from dataclasses import dataclass, field
import json
from pathlib import Path
import re

from .envelope_rotation import DIGEST, audit_envelope, check_store_controls, keyring_ids
from .key_dependency import EnvelopeDependency, quepaxa_generation
from .quepaxa import Shard, data_directories
from .retained_inventory import match_history_pin

COMPACTION_FIELDS = frozenset(
    {"quepaxa_generation", "quepaxa_package_sha256", "quepaxa_transfer"}
)


@dataclass(frozen=True)
class RotatedConsensus:
    predecessors: frozenset[str]
    successors: dict[str, str]
    plan_sha256: str
    root: Path
    identity: tuple[int, int]
    mount_sha256: str
    directories: tuple[str, ...]
    node: int
    unchanged: dict[str, str] = field(default_factory=dict)

    @property
    def refs(self):
        return self.successors.keys()


def _targets(plan):
    rows = plan["shards"]
    if not isinstance(rows, list) or any(
        not isinstance(row, dict) or row.keys() != {"group", "application", "epoch"}
        for row in rows
    ):
        raise ValueError("invalid consensus rotation shards")
    shards = [Shard(**row) for row in rows]
    if [s.group for s in shards] != sorted({s.group for s in shards}):
        raise ValueError("expected sorted unique consensus rotation shards")
    # The primary, change journal and transaction sessions rotate separately.
    targets = {
        target.path: target
        for target in data_directories(
            plan["node"], plan["incarnation"].encode().hex(), plan["root_id"], shards
        )
        if target.role in ("wal", "data")
    }
    if "compactions" in plan:
        packages = plan["compactions"]
        if not isinstance(packages, dict) or not packages:
            raise ValueError("invalid compaction roster")
        # The stopped collector resolves a single physical WAL for each
        # logical voter and uses one mounted snapshot scope for this disk.
        selected = {}
        scope = None
        for name, audit in packages.items():
            if not isinstance(audit, dict) or audit.keys() != COMPACTION_FIELDS:
                raise ValueError("invalid compaction evidence")
            pin = quepaxa_generation(audit)
            if scope is not None and pin["transfer_scope"] != scope:
                raise ValueError("inconsistent consensus transfer scope")
            scope = pin["transfer_scope"]
            if not isinstance(name, str) or name != str(Path(name)):
                raise ValueError("invalid compacted WAL path")
            original = (
                name if pin["id"] is None else str(Path(name).parent.parent / "wal")
            )
            target = targets.pop(original, None)
            if (
                target is None
                or target.role != "wal"
                or name in targets
                or name in selected
            ):
                raise ValueError("unexpected compacted WAL")
            match_history_pin(
                dict(audit, owner=target.owner, path=str(Path(name) / "directory.key")),
                audit,
            )
            # Reinsert even a bare successor WAL only after all original
            # paths were consumed, so package order cannot mask duplicates.
            selected[name] = target._replace(path=name)
        targets.update(selected)
    return targets


def validate(pin, plan, final, members, receipts, keys, stores, fingerprints):
    """Join the approved transition to the independent post-rotation audit."""
    root = Path(pin["root"])
    if (
        not isinstance(plan, dict)
        or plan.keys() - {"compactions", "retained_primary", "retained_wal_controls"}
        != {
            "version",
            "root",
            "device",
            "inode",
            "incarnation",
            "node",
            "root_id",
            "shards",
            "rings",
            "payload_generation_sha256",
            "mount_sha256",
            "wal_protection",
            "stores",
        }
        or type(plan["version"]) is not int
        or plan["version"] != 1
        or not root.is_absolute()
        or ".." in root.parts
        or plan["root"] != str(root)
        or any(type(plan[k]) is not int or plan[k] < 0 for k in ("device", "inode"))
        or not plan["inode"]
        or not isinstance(plan["incarnation"], str)
        or not re.fullmatch("[0-9a-f]{32}", plan["incarnation"])
        or any(
            not isinstance(digest, str) or not DIGEST.fullmatch(digest)
            for digest in (
                pin["plan_sha256"],
                plan["payload_generation_sha256"],
                plan["mount_sha256"],
            )
        )
        or not isinstance(plan["rings"], dict)
        or plan["rings"].keys() != {"wal", "data"}
        or not isinstance(final, dict)
    ):
        raise ValueError("invalid consensus rotation plan")
    targets = _targets(plan)
    if any(
        not isinstance(rows, dict) or rows.keys() != targets.keys()
        for rows in (plan["stores"], plan["wal_protection"], final.get("stores"))
    ):
        raise ValueError("incomplete consensus rotation stores")
    expected = dict(
        plan, stores=final["stores"], pending=[], plan_sha256=pin["plan_sha256"]
    )
    if json.dumps(final, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError("consensus completion differs from plan")

    # Stage each voter's contributions locally. A failed audit must leave
    # earlier voters intact and permit the same voter to be retried.
    new_fingerprints = {}
    rings_seen = ChainMap(new_fingerprints, fingerprints)
    new_keys = set()
    new_stores = set()
    key_pairs = {}
    for role, rings in plan["rings"].items():
        if not isinstance(rings, list) or len(rings) != 2:
            raise ValueError("invalid consensus keyring pair")
        for ring in rings:
            keyring_ids(ring, rings_seen)
        key_pairs[role] = tuple(ring["id"] for ring in rings)
    if len({key for pair in key_pairs.values() for key in pair}) != 4:
        raise ValueError("repeated consensus rotation key")

    successors = {}
    for name, target in targets.items():
        old, new = key_pairs[target.role]
        store = root / name
        path = store / "directory.key"
        before, after = plan["stores"][name], final["stores"][name]
        if not isinstance(before, dict) or not isinstance(after, dict):
            raise ValueError("invalid consensus rotation receipt")
        EnvelopeDependency.directory_rotation(
            before,
            after,
            owner=target.owner,
            path=store,
            predecessor=old,
            successor=new,
        )
        key = members.get(path)
        if key is None or key["ref"] not in receipts:
            raise ValueError("missing consensus rotation audit")
        row = receipts[key["ref"]]
        if "quepaxa_history" in key or "quepaxa_history" in row:
            raise ValueError("invalid active consensus rotation audit")
        audit_envelope(key, row, target.owner, after, new)
        package = plan.get("compactions", {}).get(name)
        if package is not None:
            match_history_pin(key, package)
            actual = {field: row.get(field) for field in package}
            if json.dumps(actual, sort_keys=True) != json.dumps(
                package, sort_keys=True
            ):
                raise ValueError("compaction evidence changed after rotation")
        elif not COMPACTION_FIELDS.isdisjoint(key) or not COMPACTION_FIELDS.isdisjoint(
            row
        ):
            raise ValueError("unplanned compaction")
        marker = plan["wal_protection"][name]
        if (
            not isinstance(marker, str)
            or not DIGEST.fullmatch(marker)
            or check_store_controls(store, "wal_protection", key, members, receipts)
            != marker
        ):
            raise ValueError("consensus WAL protection differs from plan")
        if (
            row["object_id"] in stores
            or row["object_id"] in new_stores
            or path in keys
            or path in new_keys
            or key["ref"] in successors
        ):
            raise ValueError("duplicate consensus rotation store")
        new_stores.add(row["object_id"])
        new_keys.add(path)
        successors[key["ref"]] = new
    fingerprints.update(new_fingerprints)
    keys.update(new_keys)
    stores.update(new_stores)
    return RotatedConsensus(
        frozenset(old for old, _ in key_pairs.values()),
        successors,
        pin["plan_sha256"],
        root,
        (plan["device"], plan["inode"]),
        plan["mount_sha256"],
        tuple(plan["stores"]),
        plan["node"],
    )
