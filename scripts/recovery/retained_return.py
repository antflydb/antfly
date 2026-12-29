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

"""Reconcile stopped QuePaxa donors with separately recovered Raft voters."""

from . import return_lineage
from .evidence import string_set
from .key_dependency import (
    raft_return_binding,
    raft_transfer_roles,
    valid_nonempty_pin,
    validate_wal_owner,
)
from .native_return import approved_return, normalize_plan, plan_digest
from .quepaxa import parse_consensus_owner
from .replica_directories import group_projection, root_directories, table_directories
from .replica_roster import PLACEMENT_FORMAT, planned_node


FIELD = "retained_quepaxa_returns"
PENDING = "voter_recovery_required"


def approvals(options, incarnation, retired, *, disk_shards=()):
    plans = {}
    for path, group, digest in options:
        if digest in plans:
            raise ValueError("duplicate approved native return")
        plan = approved_return(path, int(group), digest)
        if plan["source_incarnation"] != incarnation:
            raise ValueError("approved donor incarnation differs from inventory")
        plans[digest] = plan
    if not plans:
        return plans
    sources = {node for plan in plans.values() for node in plan["source_voters"]}
    if set(retired) == sources:
        return plans

    # A single replacement before return can leave the departing voter's
    # epoch-one WAL or sealed archive on a separately registered disk.
    # Its envelope remains a dependency. It cannot satisfy a source vote.
    groups = {plan["source_group"]: plan for plan in plans.values()}
    targets = {node for plan in plans.values() for node in plan["target_voters"]}
    departing = {}
    for node, shard in disk_shards:
        if node in sources:
            continue
        plan = groups.get(shard.group)
        if (
            not plan
            or plan["source_epoch"] != 2
            or shard.epoch != 1
            or shard.application != plan["source_application"]
            or node in targets
            or departing.setdefault(shard.group, node) != node
        ):
            raise ValueError("invalid retired QuePaxa predecessor placement")
    if set(retired) != sources | set(departing.values()):
        raise ValueError("retired members differ from approved donor roster")
    return plans


def require_donors(plans, copies):
    """Require a retained, registered source WAL for every approved group voter."""
    if not isinstance(plans, dict) or not plans:
        raise ValueError("missing approved native returns")
    groups = {}
    for digest, raw in plans.items():
        plan = normalize_plan(raw)
        group = plan["source_group"]
        if plan != raw or digest != plan_digest(plan) or group in groups:
            raise ValueError("conflicting approved native return")
        groups[group] = plan
    observed = set()
    for copy in copies:
        if copy["format"] != "directory_key":
            continue
        if "disposition" in copy:
            raise ValueError("destroyed envelope in retained donor roster")
        owner = copy["owner"]
        if not owner.startswith("quepaxa-wal/"):
            continue
        scope, app, group, epoch, node, _ = parse_consensus_owner(owner)
        plan = groups.get(group)
        if (
            plan is None
            or scope != plan["source_incarnation"].encode().hex()
            or app != plan["source_application"]
            or epoch > plan["source_epoch"]
        ):
            raise ValueError("retained WAL differs from approved donor lineage")
        if epoch == plan["source_epoch"]:
            observed.add((group, node))
    expected = {
        (group, node)
        for group, plan in groups.items()
        for node in plan["source_voters"]
    }
    if observed != expected:
        raise ValueError("retained WALs differ from approved donor roster")


def validate_pins(recovery, entries):
    """Verify independent roster, envelope and audit pins before reading reports."""
    pins = recovery[FIELD]
    retained = recovery.get("retained_directories")
    if not isinstance(pins, dict) or not pins or not isinstance(retained, dict):
        raise ValueError("expected pinned retained donor scopes and directories")
    scopes = {entry["id"]: entry for entry in entries}
    seen = set()
    for scope, digests in pins.items():
        entry = scopes.get(scope, {})
        approved = string_set(digests)
        if (
            not approved
            or not all(valid_nonempty_pin(digest) for digest in approved)
            or approved & seen
            or not string_set(retained.get(scope, []))
            or entry.get("key_dependency_version") != 1
            or "replica_envelopes" not in entry
            or "report_sha256" not in entry
        ):
            raise ValueError(
                "missing or conflicting retained donor register or audit pins"
            )
        seen.update(approved)
    if return_lineage.FIELD in recovery:
        return_lineage.validate_pins(recovery[return_lineage.FIELD], seen)


def _require_target(member, report, digest, plan, lineage=None):
    group, cut = plan["target_group"], plan["cut"]
    entry, _, scan = report
    if entry.get("key_dependency_version") != 1 or not entry.get(
        "raft_snapshot_transfer_scopes"
    ):
        raise ValueError("returned Raft recovery requires audited transfer scopes")
    stores = {scan.directory_owners[ref]: ref for ref in member["stores"]}
    for owner, ref in stores.items():
        wal = validate_wal_owner(owner)
        if wal is None or int(wal[2]) != group:
            continue
        root = wal[1]
        if lineage is not None and root != lineage.roots.get(planned_node(member)):
            raise ValueError("returned Raft voter differs from enrolled root")
        required = [
            *root_directories(root),
            group_projection(root, group),
            *table_directories("raft", root, group),
        ]
        if not all(directory.owner in stores for directory in required):
            raise ValueError("missing returned Raft primary, journal or projection")
        # A retained .snap under the same WAL cannot establish a live restart.
        # The installed checkpoint is at cut, one beyond the donor image.
        packages = scan.raft_packages
        evidence = set()
        for row in packages.by_wal.get(ref, ()):
            if row["ref"] not in packages.active_refs:
                continue
            if row["index"] < cut:
                raise ValueError("missing live returned Raft checkpoint")
            binding = raft_return_binding(row)
            if (
                binding is None
                or binding["plan_sha256"] != digest
                or binding["cut"] != cut
            ):
                raise ValueError("Raft checkpoint differs from approved native return")
            if binding["receipt_set_sha256"] != plan["receipts_sha256"]:
                raise ValueError(
                    "returned Raft imported receipt sets disagree with approved return"
                )
            if (
                row["owner"] != owner
                or row["transfer_scope"] not in entry["raft_snapshot_transfer_scopes"]
                or not {"payload", "primary", "witness"}
                <= dict(raft_transfer_roles(row)).keys()
            ):
                raise ValueError("incomplete returned Raft transfer evidence")
            evidence.add(
                (
                    row["transfer_scope"],
                    binding["receipt_set_sha256"],
                    binding["receipt_count"],
                )
            )
        if not evidence:
            raise ValueError("missing live returned Raft checkpoint")
        return evidence
    raise ValueError("missing returned Raft WAL")


def _require_fixed_membership(recovery, cluster, group, voters):
    # Native return admission rejects both Raft configuration entry types.
    # The ordinary rolling verifier covers the *union* of each group's voters,
    # which alone would miss an addition or removal within the approved set.
    if "rolling" not in recovery:
        return
    pin = recovery["rolling"][cluster]
    if pin.get("membership_format") not in ("catalog-groups-v1", PLACEMENT_FORMAT):
        raise ValueError("returned Raft membership requires a catalog group roster")
    name = str(group)
    for stage in (pin, *pin.get("membership_transitions", ())):
        config = stage["groups"].get(name)
        if (
            config is None
            or "outgoing" in config
            or string_set(config["voters"]) != voters
        ):
            raise ValueError("returned Raft voter changes are fenced")
        if pin["membership_format"] == PLACEMENT_FORMAT:
            placement = stage["placement"]
            if placement["backend"] != "raft" or placement["generations"][
                name
            ] != dict.fromkeys(voters, 0):
                raise ValueError("returned Raft placement changed")


def require_recovery(recovery, reports, planned, observed, owners):
    """Run after binding live physical owners and validating cold restart receipts."""
    donors = {
        scope: scan.retained_returns
        for scope, (_, report, scan) in reports.items()
        if FIELD in report
    }
    ceremonies = return_lineage.require_pins(recovery, donors)
    if not donors and FIELD not in recovery:
        return
    pins = recovery.get(FIELD)
    if not isinstance(pins, dict) or not pins or pins.keys() != donors.keys():
        raise ValueError("retained donor scopes differ from recovery plan")
    targets = set()
    for scope, plans in donors.items():
        _, _, scan = reports[scope]
        if (
            not plans
            or string_set(pins[scope]) != plans.keys()
            or string_set(recovery.get("retained_directories", {}).get(scope, []))
            != scan.directory_paths.keys()
        ):
            raise ValueError("retained donor approvals or directory roster differ")
        lineages = (
            return_lineage.require_donors(reports[scope], plans, ceremonies)
            if any(digest in ceremonies for digest in plans)
            else {}
        )
        for digest, plan in plans.items():
            # metadata/native_return_cutover.Command keeps the source catalog
            # incarnation. The fresh handoff identity is pinned in the plan.
            cluster, group = plan["source_incarnation"], plan["target_group"]
            if (plan["source_epoch"] != 1 and digest not in lineages) or set(
                plan["source_voters"]
            ).intersection(plan["target_voters"]):
                raise ValueError("inadmissible native return cutover roster")
            if (cluster, group) in targets:
                raise ValueError("duplicate returned Raft destination")
            targets.add((cluster, group))
            voters = owners.group_voters.get(cluster, {}).get(str(group), set())
            members = [(cluster, voter) for voter in voters]
            if (
                owners.backends.get((cluster, group)) != "raft"
                or len(members) != len(plan["target_voters"])
                or any(identity not in observed for identity in members)
                or {planned_node(planned[identity]) for identity in members}
                != set(plan["target_voters"])
            ):
                raise ValueError("missing independently recovered Raft destination")
            _require_fixed_membership(recovery, cluster, group, voters)
            evidence = set()
            for identity in members:
                member = planned[identity]
                target = reports[member["scope_id"]]
                evidence.update(
                    _require_target(member, target, digest, plan, lineages.get(digest))
                )
            if len({scope for scope, _, _ in evidence}) != 1:
                raise ValueError("returned Raft transfer scopes disagree")
            if len(evidence) != 1:
                raise ValueError("returned Raft imported receipt sets disagree")
            if digest in lineages:
                transfer, _, _ = next(iter(evidence))
                return_lineage.require_bundle(
                    reports, digest, plan, transfer, lineages[digest]
                )
