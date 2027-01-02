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

"""Join approved per-name Raft snapshot rotations to audited successor copies."""

from pathlib import Path

from .envelope_rotation import keyring_ids, require
from .key_dependency import (
    EnvelopeDependency,
    raft_return_binding,
    transfer_descriptors,
    valid_nonempty_pin,
    validate_wal_owner,
)
from .replica_roster import planned_node
from .retained_bindings import match_raft_snapshot


def snapshot_receipt(receipt):
    """Absent and null are equivalent for an ordinary snapshot."""
    return dict(receipt, native_return=raft_return_binding(receipt))


def commitment(receipt):
    # The outer envelope and its length can change when the key ID changes.
    wrapper = {"changed", "size_bytes", "sha256", "wrapping_key_id", "key_dependency"}
    return {k: v for k, v in snapshot_receipt(receipt).items() if k not in wrapper}


def _receipt(row, item, keys, transfers):
    require(
        row["changed"] is False
        and row["format"] == "raft_snapshot"
        and valid_nonempty_pin(row["sha256"])
        and row["wrapping_key_id"] in keys
        and set(match_raft_snapshot(item, row)) <= transfers
        and transfer_descriptors(row, required=True),
        "incomplete snapshot rotation evidence",
    )


def reconcile(entry, copies, report, document, fingerprints):
    base = entry["inventory"].parent
    receipts = {row["ref"]: row for row in report["copies"]}
    snapshots = {}
    wals = {}
    for item in copies:
        if "disposition" in item:
            continue
        path = base / item["path"]
        if item["format"] == "raft_snapshot":
            require(
                path not in snapshots and ".." not in path.parts,
                "ambiguous snapshot path",
            )
            snapshots[path] = item
        if item["format"] == "directory_key" and path.parts[-3:] == (
            "raft-log",
            "state-wal",
            "directory.key",
        ):
            require(path not in wals, "duplicate voter WAL")
            wals[path] = item
    results = []
    for pin in entry["raft_snapshot_rotations"]:
        root = Path(pin["root"])
        plan = document(pin, "plan")
        completion = document(pin, "completion")
        before = plan.pop("snapshots")
        after = completion.pop("snapshots")
        require(
            isinstance(before, dict)
            and before
            and isinstance(after, dict)
            and before.keys() == after.keys()
            and type(plan["version"]) is int
            and plan["version"] == 1
            and valid_nonempty_pin(plan["mount_sha256"])
            and all(type(plan[k]) is int and plan[k] >= 0 for k in ("device", "inode"))
            and plan["root"] == str(root)
            and plan["pending"] == sorted(before)
            and plan["plan_sha256"] is None
            and completion == dict(plan, pending=[], plan_sha256=pin["plan_sha256"])
            and plan["transfer_scope"] in entry["raft_snapshot_transfer_scopes"],
            "incomplete Raft snapshot rotation",
        )
        rings = plan["rings"]
        old = keyring_ids(rings["current"], fingerprints, retained=True)
        new = keyring_ids(rings["successor"], fingerprints)
        transfer = keyring_ids(rings["transfer"], fingerprints, retained=True)
        require(
            len(old | new | transfer) == len(old) + len(new) + len(transfer),
            "overlapping snapshot key roles",
        )
        owner = validate_wal_owner(plan["owner"])
        wal = wals[root / "raft-log/state-wal/directory.key"]
        source = plan["wal_receipt"]
        require(isinstance(source, dict), "invalid WAL rotation source")
        (initial,) = (
            item
            for item in plan["wal"]
            if isinstance(item, dict) and item["format"] == "directory_key"
        )
        require(
            initial["owner"] == plan["owner"]
            and initial["path"] == str(root / "raft-log/state-wal/directory.key")
            and initial["sha256"] == source["sha256"],
            "wrong WAL rotation source",
        )
        prior = EnvelopeDependency.directory_receipt(
            source, owner=plan["owner"], path=Path(wal["path"]).parent
        )
        require(
            owner
            and prior.key_reference in old
            and valid_nonempty_pin(wal["sha256"])
            and source["sha256"] != wal["sha256"]
            and source["store_id"] == receipts[wal["ref"]]["object_id"]
            and root.parts[-2:] == (f"group-{owner[2]}", f"node-{owner[3]}")
            and wal["owner"] == plan["owner"]
            and receipts[wal["ref"]]["wrapping_key_id"] in new,
            "snapshot rotation differs from voter WAL",
        )
        refs = []
        predecessors = {prior.key_reference}
        for name, receipt in before.items():
            path = root / name
            require(
                path.is_relative_to(root / "snapshots")
                and str(path.relative_to(root)) == name,
                "unexpected snapshot rotation name",
            )
            item = snapshots.pop(path)
            require(
                item["owner"] == plan["owner"]
                and item["transfer_scope"] == plan["transfer_scope"],
                "wrong snapshot owner or scope",
            )
            final = after[name]
            _receipt(receipt, item, old, transfer)
            _receipt(final, item, new, transfer)
            audit = snapshot_receipt(receipts[item["ref"]])
            require(
                commitment(receipt) == commitment(final)
                and receipt["sha256"] != final["sha256"] == item["sha256"]
                and all(
                    k in audit and audit[k] == v
                    for k, v in snapshot_receipt(final).items()
                    if k not in ("changed", "sha256")
                ),
                "audited snapshot differs from approved rotation",
            )
            predecessors.add(receipt["wrapping_key_id"])
            refs.append(item["ref"])
        results.append(
            dict(
                plan_sha256=pin["plan_sha256"],
                completion_sha256=pin["completion_sha256"],
                root=str(root),
                device=plan["device"],
                inode=plan["inode"],
                store_id=source["store_id"],
                wal=wal["ref"],
                owner=wal["owner"],
                successor=rings["successor"]["id"],
                predecessors=sorted(predecessors),
                snapshots=sorted(refs),
            )
        )
    require(not snapshots, "snapshot outside approved rotations")
    return results


def require_live_roster(rotations, members, rolling):
    by_wal = {}
    for member in members:
        for ref in member["stores"]:
            require(ref not in by_wal, "duplicate live voter store")
            by_wal[ref] = member
    for rotation in rotations:
        owner = validate_wal_owner(rotation["owner"])
        member = by_wal.get(rotation["wal"])
        require(
            rolling
            and member is not None
            and member.get("data_root_id") == owner[1]
            and planned_node(member) == int(owner[3])
            and member["stores"][rotation["wal"]] == rotation["successor"],
            "snapshot rotation requires rolling recovery of the same voter",
        )


def check_mounts(rotations, observed):
    """Only the approved node directory can supply a mounted recovery proof."""
    for rotation in rotations:
        root = Path(rotation["root"])
        if observed.get(root, ())[:2] != (rotation["device"], rotation["inode"]):
            raise ValueError("mounted Raft voter differs from snapshot rotation")


def restart_pin(rotation):
    """Keep one compact pin per WAL even when it has many retained names."""
    return {
        key: rotation[key]
        for key in ("plan_sha256", "completion_sha256", "device", "inode")
    }
