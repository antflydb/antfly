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

"""Reconcile local rotation receipts against the drill's QuePaxa topology."""

import re

from recovery.evidence import auth_root_id
from recovery.index_controls import WAL_CONTROLS
from recovery.replica_roster import (
    check_placement_sample,
    check_restart_cut,
    placement_digest,
)
from recovery.key_dependency import (
    EnvelopeDependency,
    evidence_rows,
    valid_nonempty_pin,
)
from recovery.quepaxa import (
    DataProgress as CheckpointProgress,
    RestartCheckpointCapture,
    Shard,
    catalog_targets,
    data_directories,
    data_store_count,
    parse_consensus_owner,
)


AUTH_ROOT = "data/metadata/auth"


def auth_receipt(node, owner, row):
    """Require the independent local auth key and retain only public evidence."""
    if not isinstance(row, dict) or not auth_root_id(owner):
        raise ValueError("missing or invalid local auth receipt")
    dependency = EnvelopeDependency.directory_receipt(row, owner=owner, path=AUTH_ROOT)
    if (
        dependency.key_reference != f"{node}-auth"
        or dependency.cipher != "aes256-gcm"
        or not int(row["store_id"], 16)
    ):
        raise ValueError("unexpected local auth key or enrollment")
    return {
        field: row[field]
        for field in (
            "format",
            "store_id",
            "sha256",
            "index_format",
            "required_wal_cipher",
            "envelope_cipher",
            "wrapping_key_id",
            "key_dependency",
        )
    }


def data_groups(report):
    """Preserve range order so a restored catalog cannot exchange two shards."""
    if "groups" in report:
        groups = report["groups"]
        if "group" in report or not isinstance(groups, list) or len(groups) != 3:
            raise ValueError("invalid local shard roster")
    else:
        groups = [report.get("group")]
    return checked_groups(groups)


def checked_groups(groups):
    if len(groups) not in (1, 3):
        raise ValueError("invalid local shard roster")
    if any(type(g) is not int or not 0 < g < 2**63 for g in groups):
        raise ValueError("invalid local data group")
    if len(set(groups)) != len(groups):
        raise ValueError("duplicate local data group")
    return tuple(groups)


def data_targets(node, incarnation, applications, root):
    return data_directories(
        node,
        incarnation,
        root,
        (Shard(group, app) for group, app in applications.items()),
    )


def checked_controls(controls):
    required = {"wal_protection", "wal_current"}
    allowed = required | {spec[0] for spec in WAL_CONTROLS.values() if spec}
    if (
        not isinstance(controls, dict)
        or not required <= controls.keys() <= allowed
        or not all(valid_nonempty_pin(pin) for pin in controls.values())
    ):
        raise ValueError("invalid local rotation WAL controls")
    return controls


def _index(rows, voters, per_voter, stores, envelopes):
    indexed = {}
    if len(evidence_rows(rows)) != len(voters) * per_voter:
        raise ValueError("incomplete local rotation inventory")
    for row in rows:
        node, path = row.get("voter"), row.get("store")
        store, envelope = row.get("store_id"), row.get("envelope_sha256")
        if (
            type(node) is not int
            or node not in voters
            or not isinstance(path, str)
            or (node, path) in indexed
            or not isinstance(store, str)
            or not re.fullmatch("[0-9a-f]{32}", store)
            or not int(store, 16)
            or store in stores
            or not valid_nonempty_pin(envelope)
            or envelope in envelopes
            or row.get("old_key_rejected") is not True
            or not isinstance(row.get("key_dependency"), dict)
        ):
            raise ValueError("invalid or duplicate local rotation receipt")
        checked_controls(row.get("wal_controls"))
        indexed[node, path] = row
        stores.add(store)
        envelopes.add(envelope)
    return indexed


def _identity(index, node, path, pattern):
    member = index.get((node, path), {}).get("key_dependency", {}).get("member")
    match = re.fullmatch(pattern, member) if isinstance(member, str) else None
    if not match:
        raise ValueError("missing or invalid rotation owner")
    return match[1]


def _verify_targets(index, node, targets):
    for role, path, owner in targets:
        row = index.get((node, path))
        if (
            not row
            or row.get("wrapping_key_id") != f"{node}-{role}-2"
            or row.get("envelope_cipher") != "aes256-gcm"
        ):
            raise ValueError("missing store or wrong successor key")
        EnvelopeDependency.check_replica_policy(row, path, owner=owner)
        # The local fixtures provision the default directory envelope suite.
        EnvelopeDependency.read(
            row,
            "directory_key",
            owner=owner,
            required=True,
        )


def verify_reopened(rows, node, targets):
    """Re-derive store owners from the recovered disk before accepting hashes."""
    index = _index(rows, [node], len(targets), set(), set())
    _verify_targets(index, node, targets)


def verify_receipts(report):
    """Check every successor owner, including shared WAL and per-replica identities."""
    audit = report.get("audit")
    data = audit in ("local-data-rotation", "local-volume-recovery")
    if not data and (
        audit != "local-catalog-rotation" or "catalog_rotations" in report
    ):
        raise ValueError("unexpected local rotation inventory")
    stores, envelopes = set(), set()
    catalog = _index(
        report.get("catalog_rotations" if data else "rotations"),
        range(1, 4),
        2,
        stores,
        envelopes,
    )
    # The incarnation is a hex-encoded 32-character lowercase hex token.
    incarnation = _identity(
        catalog, 1, "wal", r"quepaxa-wal/((?:3[0-9]|6[1-6]){32})/.*"
    )
    for node in range(1, 4):
        _verify_targets(catalog, node, catalog_targets(node, incarnation))
    if not data:
        return
    groups = data_groups(report)
    index = _index(
        report.get("rotations"),
        range(4, 7),
        data_store_count(len(groups)),
        stores,
        envelopes,
    )
    applications = {}
    for group in groups:
        application = int(
            _identity(
                index,
                4,
                f"group-{group}/node-4/wal",
                r"quepaxa-wal/[^/]+/([1-9][0-9]{0,19})/.*",
            )
        )
        if application >= 2**64:
            raise ValueError("invalid local data application")
        applications[group] = application
    roots = set()
    for node in range(4, 7):
        root = _identity(
            index,
            node,
            "data-apply-store",
            r"antfly/data-raft/apply/v1/([0-9a-f]{32})/root",
        )
        if not int(root, 16) or root in roots:
            raise ValueError("invalid or duplicate local data root")
        roots.add(root)
        _verify_targets(
            index, node, data_targets(node, incarnation, applications, root)
        )

    return bytes.fromhex(incarnation).decode("ascii"), applications


def _store_identities(store, row, envelope):
    yield "store", row["store_id"]
    yield "envelope", envelope
    if store == "data-apply-store":
        yield "data root", row["key_dependency"]["member"]


def predecessor_identities(inventory):
    for store, item in inventory.items():
        key = item["key"]
        yield from _store_identities(store, key, key["sha256"])


def voter_identities(rows, *, accounts=(), predecessors=()):
    """Share the same identity namespaces between rolling admission and replay."""
    # Rewrap preserves the store and data root. Only the old envelope
    # adds another independent identity to the successor inventory.
    for inventory in predecessors:
        for item in inventory.values():
            yield "envelope", item["key"]["sha256"]
    for auth in accounts:
        yield "auth root", auth["key_dependency"]["member"]
        yield from _store_identities(AUTH_ROOT, auth, auth["sha256"])
    for row in rows:
        yield from _store_identities(row["store"], row, row["envelope_sha256"])


def distinct_identities(identities, *, reserved=()):
    seen = set(reserved)
    for identity in identities:
        if identity in seen:
            raise ValueError("reused " + identity[0])
        seen.add(identity)
    return frozenset(seen)


def drill_identities(report):
    """Yield independently created identities from one verified local drill."""
    if report["audit"] == "local-lite-recovery":
        return
    # A volume drill includes every data-rotation step. Separate files and
    # audit names alone cannot establish that both workloads actually ran.
    # verify_receipts already checked every catalog owner against this cut.
    catalog = report.get("catalog_rotations", report["rotations"])
    yield (
        "incarnation",
        parse_consensus_owner(catalog[0]["key_dependency"]["member"])[0],
    )
    for restart in report["rotation_restarts"]:
        yield "storage", restart["storage_sha256"]
        yield "checkpoint", restart["progress"]["checkpoint_sha256"]
    for volume in report.get("volumes", ()):
        yield "storage", volume["restored_sha256"]
    yield from voter_identities(
        report["rotations"] + report.get("catalog_rotations", []),
        accounts=(restart["auth"] for restart in report["rotation_restarts"]),
        predecessors=(
            restart["progress"]["predecessors"]
            for restart in report["rotation_restarts"]
        ),
    )


class DataProgress:
    """The local fixture uses epoch one and writes to every shard during each outage."""

    def __init__(self, applications):
        self.progress = CheckpointProgress(
            {str(group): Shard(group, app) for group, app in applications.items()},
            allow_restored=False,
        )

    def members(self, nodes):
        return {group: [str(n) for n in nodes] for group in self.progress.shards}

    def sample(self, reports, nodes):
        return self.progress.sample(reports, self.members(nodes))

    def write_observer(self):
        # Pin the target once. A faster shard need not advance a second time
        # while another shard is catching up.
        # A lagging replica can advance by replaying old writes. Every node
        # must pass the highest position already observed for that shard.
        prior = {
            group: max(self.progress.positions[node, group] for node in nodes)
            for group, nodes in self.members((4, 5, 6)).items()
        }

        def observe(reports):
            current = self.sample(reports, (4, 5, 6))
            if any(index <= prior[group] for (_, group), index in current.items()):
                return None
            return reports

        return observe

    def after_write(self, reports):
        if self.write_observer()(reports) is None:
            raise ValueError("local shard did not advance after recovery write")

    def after_isolation(self, rows):
        # These are independent cold reads of one unchanged configuration.
        # Combine them before checking the write following the last rotation.
        isolated = {}
        for row, voter in zip(rows, ("4", "5", "6"), strict=True):
            sample = row.get("data_checkpoints")
            if not isinstance(sample, dict) or sample.keys() != {voter}:
                raise ValueError("wrong isolated QuePaxa checkpoint voter")
            isolated.update(sample)
        self.after_write(isolated)

    def prepare_restart(self, before, voter):
        if self.progress.positions:
            # The fixture writes once more after each voter rejoins.
            self.after_write(before)
        else:
            self.sample(before, (4, 5, 6))
        return RestartCheckpointCapture(self.progress, str(voter), require_write=True)

    def restart(self, captures, voter):
        if not isinstance(captures, dict) or captures.keys() != {
            "before",
            "during",
            "after",
        }:
            raise ValueError("missing local restart checkpoints")
        capture = self.prepare_restart(captures["before"], voter)
        if capture.during(captures["during"]) is None:
            raise ValueError("local survivors missed the outage write")
        if capture.after(captures["after"]) is None:
            raise ValueError("local voter missed the outage cut")


def data_roster(groups):
    return {str(group): dict(voters=["4", "5", "6"], quorum=2) for group in groups}


def verify_data_placement(report, groups, incarnation):
    """Bind all the rotation samples to a single QuePaxa membership."""
    placement = report["data_placement"]
    roster = data_roster(groups)
    digest = placement_digest(incarnation, roster, placement)
    if placement["backend"] != "quepaxa" or digest != report["placement_sha256"]:
        raise ValueError("unexpected local placement")
    stage = dict(groups=roster, placement=placement)
    for row in report["rolling_checks"]:
        reports = row.get("placement_reports")
        if row["voter"] in (4, 5, 6):
            if not isinstance(reports, dict) or reports.keys() != {
                "before",
                "during",
                "after",
            }:
                raise ValueError("missing local placement samples")
            before = check_placement_sample(reports["before"], stage)
            after = check_placement_sample(reports["after"], stage, before)
            check_restart_cut(
                before, reports["during"], after, stage, str(row["voter"])
            )
        else:
            check_placement_sample(reports, stage)
    check_placement_sample(report["post_recovery_placement"], stage)
    if report["audit"] == "local-volume-recovery":
        check_placement_sample(report["post_restore_placement"], stage)
