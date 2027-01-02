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

"""Membership accounting for live consensus reports and stopped replica inventories."""

from collections import Counter
from dataclasses import dataclass
import hashlib
import re
import struct
from pathlib import Path

from .evidence import (
    auth_root_id,
    canonical_json_sha256,
    enrollment_envelopes,
    string_set,
)
from .key_dependency import validate_wal_owner
from .metadata_auth import catalog_auth_path
from .replica_directories import (
    DATA_JOBS,
    ISSUER_JOBS,
    job_sibling,
    data_auth_path,
    RAFT_CATALOG_GROUP,
    physical_table_role,
    raft_catalog_identity,
    raft_catalog_location,
    replica_table_path,
    replica_wal_path,
    table_owners,
)
from .quepaxa import (
    AGENT_APP,
    CATALOG_GROUP,
    catalog_directory,
    catalog_wal_root,
    parse_consensus_owner,
    CATALOG_STORES,
    DataLineage,
    Shard,
    metadata_role,
)


class VoterReportsPending(ValueError):
    """A complete placement snapshot is missing at least one voter report."""


def _require_catalog_identity(snapshot, cluster):
    status = snapshot.get("status")
    if not isinstance(status, dict) or status.get("metadata_incarnation") != cluster:
        raise ValueError("catalog incarnation differs from approved cluster")


def raft_bootstrap_placement(
    records, voters, *, cluster, group, predecessor, successor
):
    """Pin a one-for-one bootstrap across catalog replicas. Never authorizes removal."""

    def valid_id(value):
        return type(value) is int and 0 < value < 2**64

    def roster(values):
        if (
            not isinstance(values, (list, tuple, set))
            or not values
            or not all(map(valid_id, values))
            or len(set(values)) != len(values)
        ):
            raise ValueError("invalid Raft handoff voter list")
        return set(values)

    _require_cluster(cluster)
    old, new = roster(predecessor), roster(successor)
    if (
        not valid_id(group)
        or len(old - new) != 1
        or len(new - old) != 1
        or not isinstance(records, dict)
        or set(records) != {str(v) for v in roster(voters)}
    ):
        raise ValueError("expected one Raft replacement and all catalog voters")
    (incoming,) = new - old
    (outgoing,) = old - new
    required = {n: "serving" for n in old & new}
    required.update({incoming: "bootstrapping", outgoing: "draining"})
    first = None
    for snapshot in records.values():
        if not isinstance(snapshot, dict) or not isinstance(
            snapshot.get("placement_intents"), list
        ):
            raise ValueError("missing Raft placements")
        _require_catalog_identity(snapshot, cluster)
        generations = {}
        for intent in snapshot["placement_intents"]:
            if not isinstance(intent, dict) or not isinstance(
                intent.get("record"), dict
            ):
                raise ValueError("invalid Raft placement")
            record = intent["record"]
            if not valid_id(record.get("group_id")):
                raise ValueError("invalid Raft placement group")
            if record["group_id"] != group:
                continue
            node = record.get("local_node_id")
            generation = intent.get("relocation_generation")
            if (
                not valid_id(node)
                or node not in required
                or node in generations
                or not valid_id(intent.get("store_id"))
                or intent["store_id"] != node
                or intent.get("serving_state") != required[node]
                or type(generation) is not int
                or not 0 <= generation < 2**64
                or (node == incoming and not generation)
                or intent.get("learner_node_ids") != []
                or roster(intent.get("peer_node_ids")) != old | new
            ):
                raise ValueError("unexpected Raft bootstrap assignment")
            generations[node] = generation
        if generations.keys() != required.keys() or (
            first is not None and first != generations
        ):
            raise ValueError("missing or inconsistent Raft bootstrap generations")
        first = generations
    return first


def voter_set_fingerprint(voters):
    return hashlib.sha256(
        b"antfly-raft-voter-set-v1\0"
        + struct.pack(f">{len(voters) + 1}Q", len(voters), *sorted(voters))
    ).digest()


def raft_catalog_caught_up(statuses, voters, incarnation, cut, *, offline=None):
    """Require one stable term, the exact approved membership and local apply on every available voter."""

    try:
        available = catalog_observers(voters, incarnation, "", offline)
    except ValueError:
        return False
    if (
        not _catalog_id(cut)
        or not isinstance(statuses, (list, tuple))
        or len(statuses) != len(available)
    ):
        return False
    fingerprint = voter_set_fingerprint(voters).hex()
    leadership = set()
    for expected, status in zip(available, statuses, strict=True):
        if not isinstance(status, dict):
            return False
        node = status.get("metadata_raft_local_node_id")
        term = status.get("metadata_raft_term")
        leader = status.get("metadata_raft_leader_id")
        applied = status.get("metadata_raft_applied_index")
        committed = status.get("metadata_raft_commit_index")
        count = status.get("metadata_raft_voter_count")
        learners = status.get("metadata_raft_learner_count")
        if (
            not all(map(_catalog_id, (node, term, leader, applied, committed, count)))
            or node != expected
            or leader not in available
            or type(status.get("metadata_group_id")) is not int
            or status.get("metadata_group_id") != RAFT_CATALOG_GROUP
            or status.get("metadata_incarnation") != incarnation
            or status.get("metadata_raft_role")
            != ("leader" if node == leader else "follower")
            or status.get("metadata_raft_local_voter") is not True
            or count != len(voters)
            or status.get("metadata_raft_voter_set_fingerprint") != fingerprint
            or status.get("metadata_raft_joint_consensus") is not False
            or type(learners) is not int
            or learners != 0
            or not cut <= applied <= committed
        ):
            return False
        leadership.add((term, leader))
    return len(leadership) == 1


def _catalog_id(n):
    return type(n) is int and 0 < n < 2**64


def catalog_observers(voters, incarnation, generation, offline=None):
    """Validate enrollment before permitting an outage or accepting observations."""
    if (
        not isinstance(voters, (list, tuple))
        or len(voters) < 3
        or not all(map(_catalog_id, voters))
        or len(set(voters)) != len(voters)
        or (offline is not None and (not _catalog_id(offline) or offline not in voters))
        or not isinstance(incarnation, str)
        or not re.fullmatch("[0-9a-f]{32}", incarnation)
        or not int(incarnation, 16)
        or (
            generation != ""
            and (
                not isinstance(generation, str)
                or not re.fullmatch("[0-9a-f]{32}", generation)
                or not int(generation, 16)
            )
        )
        or list(voters) != sorted(voters)
    ):
        raise ValueError("invalid catalog roster")
    return [n for n in voters if n != offline]


def _catalog_sample(row, node, voters, incarnation, generation):
    if (
        not isinstance(row, dict)
        or row.keys()
        != {
            "version",
            "node",
            "group",
            "epoch",
            "members",
            "incarnation",
            "generation",
            "index",
            "prefix",
        }
        or not all(
            _catalog_id(row[key])
            for key in ("version", "node", "group", "epoch", "index")
        )
        or row["version"] != 1
        or row["node"] != node
        or row["group"] != CATALOG_GROUP
        or row["epoch"] != 1
        or row["incarnation"] != incarnation
        or row["generation"] != generation
        or not isinstance(row["members"], list)
        or not all(map(_catalog_id, row["members"]))
        or sorted(row["members"]) != sorted(voters)
        or not isinstance(row["prefix"], str)
        or not re.fullmatch("[0-9a-f]{64}", row["prefix"])
        or not int(row["prefix"], 16)
    ):
        raise ValueError("invalid QuePaxa catalog observation")
    return row["index"], row["prefix"]


def collect_quepaxa_catalog_cut(
    fetch, voters, incarnation, generation, *, offline=None, index=None
):
    """Fetch one ordered sample per available voter using a trusted service transport.

    The caller supplies fetch(node, body) and owns endpoint selection, service
    authentication and bounded retries. Validate the first reply before using
    its position in another request.
    """
    nodes = catalog_observers(voters, incarnation, generation, offline)
    if index is not None and not _catalog_id(index):
        raise ValueError("invalid requested QuePaxa catalog index")
    samples = []
    prefix = None
    for node in nodes:
        body = dict(node=node, incarnation=incarnation, generation=generation)
        if index is not None:
            body["index"] = index
        row = fetch(node, body)
        observed, digest = _catalog_sample(row, node, voters, incarnation, generation)
        if (index is not None and index != observed) or (
            prefix is not None and prefix != digest
        ):
            raise ValueError("inconsistent QuePaxa catalog prefix")
        index, prefix = observed, digest
        samples.append(row)
    return samples


def quepaxa_catalog_cut(samples, voters, incarnation, generation, *, offline=None):
    """Match a quorum read on each available voter to one committed prefix."""

    expected = catalog_observers(voters, incarnation, generation, offline)
    if not isinstance(samples, list) or len(samples) != len(expected):
        raise ValueError("incomplete QuePaxa catalog observations")
    cuts = {
        _catalog_sample(row, node, voters, incarnation, generation)
        for node, row in zip(expected, samples, strict=True)
    }
    if len(cuts) != 1:
        raise ValueError("inconsistent QuePaxa catalog prefix")
    return cuts.pop()


def stable_voter_reports(snapshot, expected, *, backend):
    return _stable_voter_reports(snapshot, expected, backend=backend) is True


def _stable_voter_reports(
    snapshot, expected, *, backend, incarnations=None, samples=None, offline=None
):
    """Check stable consensus membership on each expected store in a metadata snapshot.

    Both engines report a fingerprint over the public voter IDs. Raft
    additionally reports durable apply progress. QuePaxa supplies public
    voters only for an admitted placement version. Retired stores may
    still have old reports.
    """
    if (
        backend not in ("raft", "quepaxa")
        or not isinstance(snapshot, dict)
        or not expected
        or not isinstance(snapshot.get("stores"), list)
    ):
        return False
    reports = {}
    seen = set()
    selected = {v for ids in expected.values() for v in ids}
    for store in snapshot["stores"]:
        if not isinstance(store, dict) or type(store.get("store_id")) is not int:
            return False
        store_id = store["store_id"]
        if store_id == offline or store_id not in selected:
            continue
        if store_id in seen or (
            "node_id" in store
            and (type(store["node_id"]) is not int or store["node_id"] != store_id)
        ):
            return False
        seen.add(store_id)
        statuses = store.get("group_statuses", [])
        if not isinstance(statuses, list):
            return False
        for report in statuses:
            if not isinstance(report, dict) or type(report.get("group_id")) is not int:
                return False
            key = (store_id, report["group_id"])
            if key in reports:
                return False
            reports[key] = report

    pending = False
    for group, voters in expected.items():
        if (
            type(group) is not int
            or not 0 < group < 2**64
            or not voters
            or any(type(v) is not int or not 0 < v < 2**64 for v in voters)
            or len(set(voters)) != len(voters)
        ):
            return False
        fingerprint = voter_set_fingerprint(voters)
        for voter in voters:
            if voter == offline:
                continue
            report = reports.get((voter, group))
            if report is None:
                pending = True
                continue
            if incarnations is not None:
                generation = report.get("relocation_generation")
                if (
                    type(generation) is not int
                    or generation != incarnations[voter, group]
                ):
                    return False
            membership = report.get("raft_membership_index")
            applied = report.get("raft_applied_index")
            if (
                report.get("local_voter") is not True
                or report.get("voter_set_known") is not True
                or report.get("joint_consensus") is not False
                or report.get("transition_pending") is not False
                or type(report.get("voter_count")) is not int
                or report["voter_count"] != len(voters)
                or type(membership) is not int
                or type(applied) is not int
            ):
                return False
            if backend == "raft":
                if not 0 < membership <= applied < 2**64:
                    return False
            elif (
                applied != 0
                or membership != 0
                or type(report.get("raft_term")) is not int
                or report["raft_term"] != 0
                or report.get("local_leader") is not False
            ):
                return False
            value = report.get("voter_set_fingerprint")
            if isinstance(value, str):
                value = value.encode()
            elif (
                isinstance(value, list)
                and len(value) == 32
                and all(type(byte) is int and 0 <= byte <= 255 for byte in value)
            ):
                value = bytes(value)
            if value != fingerprint:
                return False
            if samples is not None:
                # Preserve one actual observation from the least advanced
                # endpoint. Discard the whole batch on any missing report.
                rows = samples[str(group)]
                old = rows.get(str(voter))
                if old is None or applied < old["raft_applied_index"]:
                    rows[str(voter)] = {
                        key: report[key] for key in _report_fields(backend)
                    }
                    rows[str(voter)]["voter_set_fingerprint"] = list(value)
    return None if pending else True


def stable_catalog_membership(cluster, groups, snapshots, *, backend):
    """Check a group-only digest against current stable catalog observations."""
    stable_catalog_placements(cluster, groups, snapshots, backend=backend)
    return canonical_json_sha256([cluster, groups])


PLACEMENT_FORMAT = "catalog-placements-v1"


def _catalog_voters(config):
    if (
        not isinstance(config, dict)
        or config.keys() != {"voters", "quorum"}
        or not isinstance(config["voters"], list)
        or not config["voters"]
        or any(
            not isinstance(v, str)
            or not re.fullmatch(r"[1-9][0-9]{0,19}", v)
            or int(v) >= 2**64
            for v in config["voters"]
        )
        or len(set(config["voters"])) != len(config["voters"])
        or type(config["quorum"]) is not int
        or config["quorum"] != len(config["voters"]) // 2 + 1
    ):
        raise ValueError("expected numeric consensus voters and majority quorum")
    return config["voters"]


def _require_cluster(cluster):
    if not isinstance(cluster, str) or not cluster.strip():
        raise ValueError("missing catalog cluster")


def _catalog_groups(groups, *, joint=False):
    if not isinstance(groups, dict) or not groups:
        raise ValueError("missing catalog groups")
    expected = {}
    for name, group in groups.items():
        if (
            not isinstance(name, str)
            or not re.fullmatch(r"[1-9][0-9]{0,19}", name)
            or int(name) >= 2**64
            or not isinstance(group, dict)
        ):
            raise ValueError("invalid numeric consensus group")
        if joint and "outgoing" in group:
            incoming = _catalog_voters(
                {k: v for k, v in group.items() if k != "outgoing"}
            )
            outgoing = _catalog_voters(group["outgoing"])
            if set(incoming) == set(outgoing):
                raise ValueError("unchanged joint consensus voters")
            expected[name] = set(incoming) | set(outgoing)
        else:
            expected[name] = set(_catalog_voters(group))
    return expected


def _validate_placement(groups, placement):
    expected = _catalog_groups(groups, joint=True)
    if (
        not isinstance(placement, dict)
        or placement.keys() != {"backend", "generations"}
        or placement["backend"] not in ("raft", "quepaxa")
        or not isinstance(placement["generations"], dict)
        or placement["generations"].keys() != groups.keys()
    ):
        raise ValueError("invalid catalog placement inventory")
    for group, voters in expected.items():
        generations = placement["generations"][group]
        if (
            not isinstance(generations, dict)
            or generations.keys() != voters
            or any(
                type(generation) is not int or not 0 <= generation < 2**64
                for generation in generations.values()
            )
        ):
            raise ValueError("invalid catalog placement")


def placement_digest(cluster, groups, placement):
    """Bind each active voter to its placement, including outgoing voters."""
    _require_cluster(cluster)
    _validate_placement(groups, placement)
    return canonical_json_sha256([PLACEMENT_FORMAT, cluster, groups, placement])


def check_committed_placements(observed, stage, prior_views=None):
    """Compare independent committed voter views with the approved placement.

    Catalog intent alone cannot prove the outgoing side of a joint cut.
    Require reports from the entire union, including outgoing-only voters.
    """
    _check_committed_reports(observed, stage, prior_views, offline=None)


def _check_committed_reports(observed, stage, prior_views, *, offline):
    placement = stage["placement"]
    groups = stage["groups"]
    if not isinstance(observed, dict) or observed.keys() != groups.keys():
        raise ValueError("incomplete committed group inventory")
    raft = placement["backend"] == "raft"
    fields = {"backend", "generation", "voters", "outgoing"}
    if raft:
        fields.update(("membership_index", "applied_index"))
    for name, config in groups.items():
        incoming = set(config["voters"])
        outgoing = set(config.get("outgoing", {}).get("voters", ()))
        reports = observed[name]
        required = incoming | outgoing
        if offline is not None:
            required.discard(offline)
        if not isinstance(reports, dict) or reports.keys() != required:
            raise ValueError("incomplete committed voter inventory")
        for voter, report in reports.items():
            if (
                not isinstance(report, dict)
                or report.keys() != fields
                or report["backend"] != placement["backend"]
                or type(report["generation"]) is not int
                or report["generation"] != placement["generations"][name][voter]
                or string_set(report["voters"]) != incoming
                or string_set(report["outgoing"]) != outgoing
            ):
                raise ValueError("committed voter placement differs from handoff")
        if raft:
            _check_raft_progress(
                reports, config, prior_views[name] if prior_views is not None else None
            )


def _check_raft_position(report, incoming, outgoing, index):
    membership = report["membership_index"]
    applied = report["applied_index"]
    if (
        type(membership) is not int
        or type(applied) is not int
        or not 0 < membership <= applied < 2**64
        or (index is not None and membership != index)
        or report["voters"] != incoming
        or report["outgoing"] != outgoing
    ):
        raise ValueError("invalid Raft membership order or applied progress")
    return membership


def _check_raft_progress(reports, config, previous):
    """Compare log positions only within the same Raft group."""
    incoming = config["voters"]
    outgoing = config.get("outgoing", {}).get("voters", [])
    index = None
    for report in reports.values():
        index = _check_raft_position(report, incoming, outgoing, index)
    if previous is None:
        return
    for voter, old in previous.items():
        # A voter still observing the old configuration cannot have applied
        # the entry that changes it. This includes a departing voter.
        changed = old["voters"] != incoming or old["outgoing"] != outgoing
        if changed or index != old["membership_index"]:
            if index <= old["applied_index"]:
                raise ValueError(
                    "Raft membership did not advance past prior observation"
                )
        elif reports[voter]["applied_index"] < old["applied_index"]:
            raise ValueError("Raft applied progress regressed")


def _decode_raft_report(row):
    def valid_id(value):
        return type(value) is int and 0 < value < 2**64

    if not isinstance(row, dict) or row.keys() != {
        "group_id",
        "node_id",
        "relocation_generation",
        "voters",
        "outgoing",
        "membership_index",
        "applied_index",
    }:
        raise ValueError("invalid Raft membership report")
    if not valid_id(row["group_id"]) or not valid_id(row["node_id"]):
        raise ValueError("invalid Raft identity")
    group, node = str(row["group_id"]), str(row["node_id"])
    report = {
        "backend": "raft",
        "generation": row["relocation_generation"],
        "membership_index": row["membership_index"],
        "applied_index": row["applied_index"],
    }
    for field in ("voters", "outgoing"):
        values = row[field]
        if not isinstance(values, list) or not all(map(valid_id, values)):
            raise ValueError("invalid Raft voter IDs")
        report[field] = list(map(str, values))
    return group, node, report


def validate_raft_stage(approved):
    if not isinstance(approved, dict) or approved.keys() != {"groups", "placement"}:
        raise ValueError("expected Raft groups and approved placement")
    placement = approved["placement"]
    _validate_placement(approved["groups"], placement)
    if placement["backend"] != "raft":
        raise ValueError("expected an approved Raft placement")


def validate_raft_exit(stages):
    if not isinstance(stages, list) or len(stages) != 2:
        raise ValueError("expected joint and stable Raft stages")
    joint, stable = stages
    validate_raft_stage(joint)
    validate_raft_stage(stable)
    changed = [g for g, config in joint["groups"].items() if "outgoing" in config]
    if len(changed) != 1 or joint["groups"].keys() != stable["groups"].keys():
        raise ValueError("expected one joint exit with the same group roster")
    for group, config in joint["groups"].items():
        if stable["groups"][group] != {
            k: v for k, v in config.items() if k != "outgoing"
        }:
            raise ValueError("Raft exit differs from incoming configuration")
        previous = joint["placement"]["generations"][group]
        for node, generation in stable["placement"]["generations"][group].items():
            if previous[node] != generation:
                raise ValueError("placement changed during Raft exit")
    return int(changed[0])


def raft_committed_placements(reports, stage):
    """Adapt directly captured Raft membership views to a rolling transition.

    The caller pins the capture and approved stage independently. Every member,
    including outgoing-only voters, must have applied the same configuration
    entry for its group. A heartbeat or catalog intent cannot establish this.
    """
    validate_raft_stage(stage)
    return _raft_reports(reports, stage, offline=None)


def raft_joint_voter(stage, voter):
    return stage["placement"]["backend"] == "raft" and any(
        "outgoing" in group
        and (voter in group["voters"] or voter in group["outgoing"]["voters"])
        for group in stage["groups"].values()
    )


def validate_raft_outage(stage, node):
    validate_raft_stage(stage)
    if not _catalog_id(node) or not raft_joint_voter(stage, str(node)):
        raise ValueError("expected a restarting joint Raft voter")
    _require_survivors(stage["groups"], str(node))


def _require_survivors(groups, voter, *, ready=None):
    for config in groups.values():
        for side in (config, config.get("outgoing")):
            if not side:
                continue
            survivors = set(side["voters"]) - {voter}
            if ready is not None:
                survivors.intersection_update(ready)
            if len(survivors) < side["quorum"]:
                raise ValueError("outage loses a placement majority")


def raft_outage_placements(reports, stage, *, offline):
    """Require the exact surviving roster without changing either voter set."""
    validate_raft_outage(stage, offline)
    return _raft_reports(reports, stage, offline=str(offline))


def _raft_reports(reports, stage, *, offline):
    if not isinstance(reports, list):
        raise ValueError("expected direct Raft membership reports")

    observed = {}
    for row in reports:
        group, node, report = _decode_raft_report(row)
        members = observed.setdefault(group, {})
        if node in members:
            raise ValueError("duplicate Raft membership report")
        members[node] = report
    _check_committed_reports(observed, stage, None, offline=offline)
    return observed


def raft_restart_placements(captures, stage, *, offline):
    """Produce the three placement fields for a joint Raft restart receipt."""
    if not isinstance(captures, dict) or captures.keys() != {
        "before",
        "during",
        "after",
    }:
        raise ValueError("expected before, during and after Raft captures")
    validate_raft_outage(stage, offline)
    before = _raft_reports(captures["before"], stage, offline=None)
    during = _raft_reports(captures["during"], stage, offline=str(offline))
    after = _raft_reports(captures["after"], stage, offline=None)
    check_raft_restart_cut(
        committed_positions(before),
        during,
        committed_positions(after),
        stage,
        str(offline),
    )
    return dict(placement_before=before, placement_during=during, placement_after=after)


def raft_handoff_placements(captures, stages):
    """Validate one joint entry and its stable exit as a single evidence unit."""
    validate_raft_exit(stages)
    if not isinstance(captures, list) or len(captures) != 2:
        raise ValueError("expected joint and stable Raft stages and captures")
    joint, stable = stages
    before = raft_committed_placements(captures[0], joint)
    after = raft_committed_placements(captures[1], stable)
    check_committed_placements(after, stable, before)
    return before, after


def stable_catalog_placements(cluster, groups, snapshots, *, backend):
    return stable_catalog_sample(cluster, groups, snapshots, backend=backend)[0]


def stable_catalog_sample(cluster, groups, snapshots, *, backend, offline=None):
    """Bind a stable placement inventory to placement and voter reports.

    Use one fresh snapshot per metadata endpoint. This adapter is for
    numeric rosters with matching local node, store and voter IDs.
    The catalog order fixes the digest, independent of report order.
    During a restart, ignore the stopped store's cached heartbeat only.
    Every placement intent and the full voter fingerprint remain mandatory.
    """
    if not isinstance(snapshots, list) or not snapshots:
        raise ValueError("missing membership observations")
    _require_cluster(cluster)
    expected = {
        int(g): list(map(int, ids)) for g, ids in _catalog_groups(groups).items()
    }
    if offline is not None:
        if not _catalog_id(offline) or not any(
            offline in ids for ids in expected.values()
        ):
            raise ValueError("expected a stopped placement voter")
        _require_survivors(groups, str(offline))
    pending = False
    reports = {name: {} for name in groups}
    first = None
    planned = {gid: set(voters) for gid, voters in expected.items()}
    for snapshot in snapshots:
        if not isinstance(snapshot, dict):
            raise ValueError("missing consensus snapshot")
        _require_catalog_identity(snapshot, cluster)
        incarnations = {}
        intents = snapshot.get("placement_intents")
        if not isinstance(intents, list):
            raise ValueError("missing consensus placements")
        for intent in intents:
            if not isinstance(intent, dict) or not isinstance(
                intent.get("record"), dict
            ):
                raise ValueError("invalid consensus placement")
            record = intent["record"]
            gid = record.get("group_id")
            if type(gid) is not int:
                raise ValueError("invalid consensus placement group")
            if gid not in planned:
                continue
            node = record.get("local_node_id")
            generation = intent.get("relocation_generation")
            peers = intent.get("peer_node_ids")
            if (
                type(node) is not int
                or node not in planned[gid]
                or (node, gid) in incarnations
                or type(intent.get("store_id")) is not int
                or intent["store_id"] != node
                or intent.get("serving_state") != "serving"
                or intent.get("learner_node_ids") != []
                or not isinstance(peers, list)
                or len(peers) != len(planned[gid])
                or any(type(v) is not int for v in peers)
                or set(peers) != planned[gid]
                or type(generation) is not int
                or not 0 <= generation < 2**64
            ):
                raise ValueError("unstable or inconsistent consensus placement")
            incarnations[node, gid] = generation
        if len(incarnations) != sum(map(len, planned.values())):
            raise ValueError("consensus placement differs from planned membership")
        # A group can contain voters admitted in different generations. Compare
        # each placement with the same voter on every catalog replica.
        if first is None:
            first = incarnations
        elif first != incarnations:
            raise ValueError("catalogs disagree on placement generations")
        status = _stable_voter_reports(
            snapshot,
            expected,
            backend=backend,
            incarnations=incarnations,
            samples=reports,
            offline=offline,
        )
        if status is None:
            pending = True
        elif not status:
            raise ValueError("voter reports differ from planned membership")
    if pending:
        raise VoterReportsPending("incomplete voter reports for stable membership")
    placement = {
        "backend": backend,
        "generations": {
            str(group): {str(node): first[node, group] for node in nodes}
            for group, nodes in expected.items()
        },
    }
    return placement, reports


_STABLE_FIELDS = frozenset(
    {
        "group_id",
        "relocation_generation",
        "local_voter",
        "voter_set_known",
        "voter_set_fingerprint",
        "joint_consensus",
        "transition_pending",
        "voter_count",
        "raft_membership_index",
        "raft_applied_index",
    }
)


def _report_fields(backend):
    return (
        _STABLE_FIELDS
        if backend == "raft"
        else _STABLE_FIELDS | {"raft_term", "local_leader"}
    )


@dataclass(frozen=True)
class PlacementProgress:
    applied: dict[tuple[str, str], int]
    # Only direct Raft observations carry the actual configuration entry.
    # Stable heartbeat membership indexes may track the local applied cut.
    entries: dict[str, int]


def committed_positions(reports):
    """Extract positions after check_committed_placements verifies agreement."""
    applied, entries = {}, {}
    for group, rows in reports.items():
        for node, report in rows.items():
            applied[group, node] = report.get("applied_index", 0)
            if "membership_index" in report:
                entries[group] = report["membership_index"]
    return PlacementProgress(applied, entries)


def handoff_positions(reports, previous, prior_groups, stage):
    """Check each committed cut against the last observed local apply."""
    current = committed_positions(reports)
    for group, entry in current.entries.items():
        if prior_groups[group] == stage["groups"][group]:
            continue
        last = max(
            index for (name, _), index in previous.applied.items() if name == group
        )
        if entry <= last:
            raise ValueError("Raft handoff did not follow observed placement")
    return _advance_positions(previous, current)


def _advance_positions(previous, current):
    if previous is not None and any(
        index < previous.applied.get(identity, 0)
        for identity, index in current.applied.items()
    ):
        raise ValueError("Raft placement applied progress regressed")
    return current


def check_raft_restart_cut(before, during, after, stage, voter):
    """Check survivor apply during one joint restart and catch-up after rejoin.

    The caller has validated the full before and after observations.
    """
    if not raft_joint_voter(stage, voter):
        raise ValueError("unexpected joint Raft placement outage")
    return check_restart_cut(before, during, after, stage, voter)


def check_restart_cut(before, during, after, stage, voter, *, ready=None):
    """Verify the complete surviving roster and any reported Raft apply positions."""
    _require_survivors(stage["groups"], voter, ready=ready)
    survivors = _placement_sample(during, stage, None, offline=voter)
    if stage["placement"]["backend"] != "raft":
        return {}
    if before.entries != survivors.entries or after.entries != survivors.entries:
        raise ValueError("Raft placement entry changed during voter outage")
    _advance_positions(before, after)
    _advance_positions(before, survivors)
    _advance_positions(survivors, after)
    cuts = {}
    for group, config in stage["groups"].items():
        if (group, voter) not in before.applied:
            continue
        nodes = stage["placement"]["generations"][group]
        prior = max(before.applied[group, node] for node in nodes)
        # A single fast survivor cannot establish that a serving quorum
        # reached the pre-stop cut. Count the same ready voters on each side
        # of joint consensus, even when the stopped voter belongs to only one.
        caught_up = {
            node
            for node in nodes
            if node != voter
            and (ready is None or node in ready)
            and survivors.applied[group, node] >= prior
        }
        for side in (config, config.get("outgoing")):
            if side and len(caught_up.intersection(side["voters"])) < side["quorum"]:
                raise ValueError("Raft survivors missed the pre-restart placement cut")
        # Rejoin still has to cover the highest observed apply position,
        # including a peer that was not continuously ready.
        cuts[group] = max(
            survivors.applied[group, node] for node in nodes if node != voter
        )
        if after.applied[group, voter] < cuts[group]:
            raise ValueError("returning Raft voter missed the outage placement cut")
    return cuts


def check_placement_sample(reports, stage, previous=None):
    """Replay a stable heartbeat sample or direct joint-consensus reports."""
    return _placement_sample(reports, stage, previous, offline=None)


def _placement_sample(reports, stage, previous, *, offline):
    groups = stage["groups"]
    placement = stage["placement"]
    backend = placement["backend"]
    if any("outgoing" in group for group in groups.values()):
        _check_committed_reports(reports, stage, None, offline=offline)
        current = committed_positions(reports)
        if previous is not None and previous.entries != current.entries:
            raise ValueError("Raft placement entry changed inside joint stage")
    else:
        if not isinstance(reports, dict) or reports.keys() != groups.keys():
            raise ValueError("incomplete placement report groups")
        expected = {}
        generations = {}
        stores = {}
        positions = {}
        for group, config in groups.items():
            rows = reports[group]
            if not isinstance(rows, dict) or rows.keys() != set(config["voters"]) - {
                offline
            }:
                raise ValueError("incomplete placement report voters")
            expected[int(group)] = list(map(int, config["voters"]))
            for node, report in rows.items():
                if (
                    not isinstance(report, dict)
                    or report.keys() != _report_fields(backend)
                    or report["group_id"] != int(group)
                ):
                    raise ValueError("invalid stable placement report")
                stores.setdefault(int(node), []).append(report)
                generations[int(node), int(group)] = placement["generations"][group][
                    node
                ]
                positions[group, node] = report["raft_applied_index"]
        snapshot = {
            "stores": [
                dict(store_id=node, group_statuses=rows)
                for node, rows in stores.items()
            ]
        }
        if (
            _stable_voter_reports(
                snapshot,
                expected,
                backend=backend,
                incarnations=generations,
                offline=int(offline) if offline is not None else None,
            )
            is not True
        ):
            raise ValueError("stable reports differ from approved placement")
        current = PlacementProgress(positions, {})
    return _advance_positions(previous, current)


def planned_node(member):
    """Operator labels may differ from consensus IDs only by explicit mapping."""
    label = member["voter"]
    numeric = re.fullmatch(r"[1-9][0-9]{0,19}", label)
    if "node_id" in member:
        node = member["node_id"]
        if (
            type(node) is not int
            or not 0 < node < 2**64
            or (numeric and int(label) != node)
        ):
            raise ValueError("invalid voter consensus ID")
        return node
    return int(label) if numeric else None


def _quepaxa_node(directory):
    """A compacted generation moves the WAL, never the voter identity."""
    parent = directory.parent
    if directory.name == "wal" and parent.name.startswith("quepaxa-wal-"):
        if not replica_wal_path(directory):
            raise ValueError("invalid QuePaxa WAL generation path")
        return parent.parent
    return parent


def _require_data_owner(directory, owner):
    """Native data locations must retain their roles during voter changes."""
    if directory.parts[-2:] == ("raft-log", "state-wal"):
        if not owner.startswith("antfly/data-raft/wal/"):
            raise ValueError("expected Raft data WAL owner")
    elif (
        directory.name == "wal"
        and (
            voter := catalog_wal_root(directory)
            if metadata_role(owner) == "wal"
            else _quepaxa_node(directory)
        ).name.startswith("node-")
        and voter.parent.name.startswith("group-")
    ):
        if (
            not owner.startswith("quepaxa-wal/")
            or int(owner.split("/")[-3]) >= 2**63
            or metadata_role(owner) is not None
        ):
            raise ValueError("expected QuePaxa data WAL owner")
    elif directory.name == "data-apply-store" or (
        directory.parent.name == "data-apply-groups"
        and directory.name.startswith("group-")
    ):
        if not owner.startswith("antfly/data-raft/apply/"):
            raise ValueError("expected data apply owner")
    elif directory.name == "api-transaction-sessions" and not owner.startswith(
        "antfly/data-sessions/"
    ):
        raise ValueError("expected data session owner")


def _live_siblings(disk, groups):
    """Only the active generation of each currently served group is live."""
    yield disk / "data-apply-store"
    yield disk / "api-transaction-sessions"
    yield disk / DATA_JOBS
    for group in groups:
        name = f"group-{group}"
        yield disk / "data-apply-groups" / name
        primary = disk / name / "table-db"
        yield primary
        yield primary / "change_journal"


def _retained_table_role(directory):
    """Return the physical group, frozen flag and journal flag for a retained cut."""
    _, match = replica_table_path(directory)
    if match:
        group, retained = physical_table_role(directory, match)
        if retained:
            return group, bool(match["frozen"]), bool(match["journal"])
    return None


class LiveReplicaOwners:
    """Join the approved rollout to the pinned directory owners across scopes."""

    def __init__(self):
        self.roles = set()
        self.groups = {}
        self._lineage = DataLineage()
        self.roots = set()
        self.replica_directories = set()
        self.backends = {}
        self.group_voters = {}
        self.raft_catalogs = {}
        self.quepaxa_catalogs = {}
        self._directories = {}
        self._catalog_wals = Counter()
        self._wals = {}
        self._history = {}
        self.history_refs = {}
        self._indexed_scopes = set()

    def index_scope(self, scope, paths, inventory_dir, owners):
        """Index local inventories before classifying any copy as retained."""
        if scope in self._indexed_scopes:
            raise ValueError("duplicate voter inventory scope")
        self._indexed_scopes.add(scope)
        self._index(self._directories, self._wals, scope, paths, inventory_dir, owners)

    def _index(self, directories, wals, scope, paths, inventory_dir, owners):
        for ref, path in paths.items():
            location = inventory_dir / path
            if location.name == "directory.key":
                directory = location.parent.absolute()
                wal = replica_wal_path(directory)
                if not wal and directory.name == "wal" and self._indexed_scopes:
                    self._catalog_wals[catalog_wal_root(directory)] += 1
                if wal:
                    backend = "raft" if wal["raft"] else "quepaxa"
                    group = directory.parents[
                        2 if wal["raft"] or wal["generation"] else 1
                    ]
                    epoch = wal["epoch"] or "1"
                    # Keep only the highest numbered candidate on this physical
                    # disk. A newer candidate blocks clearance until reconciled.
                    key = (group, backend)
                    rank = (len(epoch), epoch)
                    prior = wals.get(key)
                    if prior is None or rank > prior[0]:
                        wals[key] = (rank, directory)
                    elif rank == prior[0] and directory != prior[1]:
                        wals[key] = (rank, None)
                role = _retained_table_role(directory)
                if role is not None:
                    group_path, frozen, journal = role
                    self._history.setdefault(group_path, []).append(
                        (frozen, journal, owners.get(ref), directory, scope, ref)
                    )
                # A duplicate path cannot establish a unique live role.
                directories[directory] = (
                    None if directory in directories else (scope, ref)
                )

    def _check_siblings(
        self, member, paths, owners, inventory_dir, disk, groups, backends
    ):
        scope = member.get("scope_id")
        directories, wals = self._directories, self._wals
        if not self._indexed_scopes:
            # A standalone physical roster check has just one inventory.
            directories, wals = {}, {}
            self._index(directories, wals, scope, paths, inventory_dir, owners)
        elif scope not in self._indexed_scopes:
            raise ValueError("missing voter inventory scope")

        def require_live(directory):
            owner = directories[directory]
            if owner is None or owner[0] != scope or owner[1] not in member["stores"]:
                raise ValueError("live voter directory missing from member recovery")

        disk = disk.absolute()
        for sibling in _live_siblings(disk, groups):
            if sibling in directories:
                require_live(sibling)
        # A separately mounted account directory must not be reclassified
        # as retained while its voter is serving the active primary.
        auth = data_auth_path(disk)
        if auth in directories and (
            disk / "api-transaction-sessions" in directories
            or any(
                disk / f"group-{group}" / "table-db" in directories for group in groups
            )
        ):
            require_live(auth)
            if auth_root_id(owners[directories[auth][1]]) is None:
                raise ValueError("expected data auth owner")
        for group in groups:
            for backend in ("raft", "quepaxa"):
                if group in backends and backend != backends[group]:
                    continue
                candidate = wals.get((disk / f"group-{group}", backend))
                if candidate is not None:
                    if candidate[1] is None:
                        raise ValueError("ambiguous live voter WAL")
                    # bind_member checks the planned consensus node and the
                    # epoch in the authenticated owner for each live WAL.
                    require_live(candidate[1])

    def check_quepaxa_history(self, bindings):
        for key, value in bindings:
            self._lineage.observe_audit(key, value)

    @property
    def quepaxa_recovery_floors(self):
        return self._lineage.recovery_floors

    def check_retained_wal(self, owner):
        if not owner.startswith("quepaxa-wal/"):
            return
        catalog, application, group, epoch, _, _ = parse_consensus_owner(owner)
        if group < 2**63 and application != AGENT_APP:
            self._lineage.retained(catalog, group, application, epoch)

    def _bind_backend(self, cluster, group, backend):
        if self.backends.setdefault((cluster, group), backend) != backend:
            raise ValueError("mixed consensus backends for live group")

    def _record_group(self, member, group):
        groups = self.group_voters.setdefault(member["cluster"], {})
        groups.setdefault(str(group), set()).add(member["voter"])

    def check_catalog_membership(self, pins):
        """Compare native membership exports with independently audited owners."""
        for cluster, pin in pins.items():
            if (
                cluster in self.quepaxa_catalogs
                and self.groups[cluster, CATALOG_GROUP][0] != cluster.encode().hex()
            ):
                raise ValueError(
                    "QuePaxa catalog incarnation differs from audited owners"
                )
            if pin.get("membership_format") == PLACEMENT_FORMAT:
                for name in pin["groups"]:
                    if (
                        self.backends.get((cluster, int(name)))
                        != pin["placement"]["backend"]
                    ):
                        raise ValueError(
                            "catalog backend differs from audited replica group"
                        )
            elif pin.get("membership_format") != "catalog-groups-v1":
                continue
            expected = {}
            # A planned transfer keeps both departing and incoming replicas
            # in the audited inventory until the whole rotation completes.
            for stage in (pin, *pin.get("membership_transitions", ())):
                for name, group in stage["groups"].items():
                    voters = expected.setdefault(name, set())
                    voters.update(group["voters"])
                    if "outgoing" in group:
                        voters.update(group["outgoing"]["voters"])
            if self.group_voters.get(cluster) != expected:
                raise ValueError(
                    "catalog membership differs from audited replica groups"
                )

    def bind_member(self, member, paths, owners, inventory_dir=Path(".")):
        """Bind the active data directories independent of inventory order."""
        node = planned_node(member)
        root_id = member.get("data_root_id")
        disk = None
        metadata_roots = {}
        metadata_roles = {}
        jobs = {}
        expected_jobs = {}
        account_stores = {}
        directories = self._directories
        catalog_wals = self._catalog_wals
        if not self._indexed_scopes:
            directories = Counter(
                path.parent.absolute()
                for path in (inventory_dir / value for value in paths.values())
                if path.name == "directory.key"
            )
            catalog_wals = Counter(
                catalog_wal_root(path)
                for path in directories
                if path.name == "wal" and not replica_wal_path(path)
            )
        tables = {}
        table_backends = {}
        groups = set()
        bound = {}
        roles = set()

        def bind_root(root, physical):
            nonlocal root_id, disk
            if root is not None:
                if not re.fullmatch("[0-9a-f]{32}", root) or not int(root, 16):
                    raise ValueError("invalid data root identity")
                if root_id is not None and root_id != root:
                    raise ValueError("mixed data roots on one voter")
                root_id = root
            if physical is None:
                return
            if disk is not None and disk != physical:
                raise ValueError("mixed replica directories on one voter")
            disk = physical

        for ref in member["stores"]:
            owner = owners[ref]
            directory = (inventory_dir / paths[ref]).parent
            expected = (member.get("scope_id"), ref) if self._indexed_scopes else 1
            if directory.name == "auth" and auth_root_id(owner) is not None:
                account_stores[directory.absolute()] = expected
            # Restore staging directories and sealed generation images have
            # valid keys of their own but cannot establish a live cold reopen.
            if re.search(
                r"\.restore-stage-[a-fA-F0-9]+-[a-fA-F0-9]+$", directory.name
            ) or enrollment_envelopes(directory / "manifest.bin"):
                raise ValueError("historical directory in live voter roster")
            # Require jobs with their physical parent on the same voter and
            # in the same scope, independent of the supplied store order.
            if directory.name in ISSUER_JOBS:
                if directories.get(directory.absolute()) != expected:
                    raise ValueError("ambiguous artifact reprocess directory")
                jobs[directory.absolute()] = owner
                bound[ref] = node
                continue
            issuer = job_sibling(directory.absolute(), owner)
            if issuer is not None:
                root, target = issuer
                if root / target.path in directories:
                    expected_jobs[root / target.path] = target.owner
            verified = self.record(member, owner)
            raft_location = raft_catalog_location(directory.absolute(), owner)
            if raft_location is not None:
                root, role, _ = raft_location
                if metadata_roots.setdefault(RAFT_CATALOG_GROUP, root) != root:
                    raise ValueError("mixed Raft catalog roots")
                metadata_roles.setdefault(RAFT_CATALOG_GROUP, set()).add(role)
                self.raft_catalogs.setdefault(member["cluster"], set()).add(
                    member["voter"]
                )
                if directories.get(directory.absolute()) != expected:
                    raise ValueError("ambiguous Raft catalog directory")
                bound[ref] = verified
                continue
            if owner.startswith("antfly/metadata-raft/"):
                raise ValueError("unrecognized live Raft catalog directory")
            _require_data_owner(directory, owner)
            location = catalog_directory(directory, owner, directories)
            if location is not None:
                root, role = location
                group = int(owner.split("/")[3])
                if group == CATALOG_GROUP:
                    self.quepaxa_catalogs.setdefault(member["cluster"], set()).add(
                        member["voter"]
                    )
                if metadata_roots.setdefault(group, root) != root:
                    raise ValueError("mixed QuePaxa catalog roots")
                metadata_roles.setdefault(group, set()).add(role)
                if directories.get(directory.absolute()) != expected:
                    raise ValueError("ambiguous QuePaxa catalog directory")
            if verified is not None:
                bound[ref] = verified
            if location is not None:
                continue
            journal = directory.name == "change_journal"
            primary = directory.parent if journal else directory
            if primary.parent.name.startswith("group-") and primary.name.startswith(
                "table-db"
            ):
                match = re.fullmatch("group-([1-9][0-9]{0,19})", primary.parent.name)
                if not match or int(match[1]) >= 2**64 or primary.name != "table-db":
                    raise ValueError("invalid or historical live table path")
                group = int(match[1])
                groups.add(group)
                bind_root(None, primary.parent.parent)
                pair = tables.setdefault(group, {})
                if journal in pair:
                    raise ValueError("duplicate table directory")
                pair[journal] = owner
                bound[ref] = node
            elif owner.startswith("antfly/data-raft/wal/"):
                root, group, _ = owner.split("/")[-3:]
                if directory.parts[-2:] == ("raft-log", "state-wal"):
                    if directory.parts[-4:-2] != (f"group-{group}", f"node-{node}"):
                        raise ValueError("Raft WAL path differs from owner")
                    groups.add(int(group))
                    table_backends[int(group)] = "raft"
                    bind_root(root, directory.parents[3])
                else:
                    bind_root(root, None)
            elif owner.startswith("quepaxa-wal/"):
                group, epoch, _ = map(int, owner.split("/")[-3:])
                if group < 2**63:
                    if directory.name == "wal" and (
                        voter := _quepaxa_node(directory)
                    ).name.startswith("node-"):
                        if (
                            voter.parts[-2:]
                            != Path(Shard.wal_path(group, node, epoch)).parent.parts
                        ):
                            raise ValueError("QuePaxa WAL path differs from owner")
                        groups.add(group)
                        table_backends[group] = "quepaxa"
                        bind_root(None, voter.parent.parent)
            elif owner.startswith(("antfly/data-raft/apply/", "antfly/data-sessions/")):
                match = re.fullmatch(
                    r"antfly/data-raft/apply/v1/([0-9a-f]{32})/(root|group-[1-9][0-9]{0,19})",
                    owner,
                )
                if match:
                    root, role = match.groups()
                    if role == "root":
                        relative = ("data-apply-store",)
                    else:
                        if int(role[6:]) >= 2**64:
                            raise ValueError("invalid apply group")
                        groups.add(int(role[6:]))
                        relative = ("data-apply-groups", role)
                else:
                    session = re.fullmatch(
                        r"antfly/data-sessions/v1/([0-9a-f]{32})", owner
                    )
                    if not session:
                        raise ValueError("invalid voter directory owner")
                    root = session[1]
                    relative = ("api-transaction-sessions",)
                if relative in roles or directory.parts[-len(relative) :] != relative:
                    raise ValueError("duplicate or misplaced data directory")
                roles.add(relative)
                bind_root(root, directory.parents[len(relative) - 1])
                bound[ref] = node

        if jobs != expected_jobs:
            raise ValueError(
                "incomplete or mismatched live artifact reprocess recovery"
            )
        for group, pair_roles in metadata_roles.items():
            if self.backends[(member["cluster"], group)] == "raft":
                if pair_roles != {"wal", "apply"}:
                    raise ValueError("incomplete live Raft catalog recovery")
            elif pair_roles != CATALOG_STORES.keys():
                raise ValueError("incomplete live QuePaxa catalog recovery")
        if root := metadata_roots.get(CATALOG_GROUP):
            if (
                self.backends[(member["cluster"], CATALOG_GROUP)] == "quepaxa"
                and catalog_wals[root] != 1
            ):
                raise ValueError("ambiguous live QuePaxa catalog WAL")
            # A retained disk can share the same owner and key, but cannot
            # stand in for the account store mounted by this catalog.
            auth = catalog_auth_path(root)
            if auth in directories and (
                auth not in account_stores or directories[auth] != account_stores[auth]
            ):
                raise ValueError("live catalog auth missing from member recovery")
        if root_id is not None:
            key = (member["cluster"], root_id)
            if key in self.roots:
                raise ValueError("data root claimed by multiple voters")
            self.roots.add(key)
        for group, pair in tables.items():
            if root_id is None or len(pair) != 2:
                raise ValueError("incomplete live table identity")
            for backend in ("raft", "quepaxa"):
                if table_owners(backend, root_id, group) == (pair[False], pair[True]):
                    self._bind_backend(member["cluster"], group, backend)
                    table_backends[group] = backend
                    break
            else:
                raise ValueError("table and journal owners differ from voter")
        if disk is not None:
            self._check_siblings(
                member, paths, owners, inventory_dir, disk, groups, table_backends
            )
        # Check retained copies against the physical voter's root and backend,
        # independently of the owner supplied by the archive inventory.
        for group in groups:
            history = self._history.get(disk.absolute() / f"group-{group}")
            if not history:
                continue
            backend = table_backends.get(group)
            if root_id is None or backend is None:
                raise ValueError("unbound retained table identity")
            expected = (
                table_owners(backend, root_id, group),
                table_owners(backend, root_id, group, frozen=True),
            )
            for frozen, journal, owner, directory, scope, ref in history:
                if owner != expected[frozen][journal]:
                    raise ValueError("retained table owner differs from voter")
                if self._indexed_scopes and self._directories[directory] != (
                    scope,
                    ref,
                ):
                    raise ValueError("ambiguous retained table directory")
                identity = member["cluster"], member["voter"]
                self.history_refs.setdefault(identity, set()).add((scope, ref))
        # Each native root belongs to one voter even when its groups,
        # envelope IDs and recovery scopes are all distinct.
        for root in (*metadata_roots.values(), disk):
            if root is None:
                continue
            key = (member["cluster"], root.absolute())
            if key in self.replica_directories:
                raise ValueError("replica directory claimed by multiple voters")
            self.replica_directories.add(key)
        for group in groups:
            self._record_group(member, group)
        return bound

    def record(self, member, owner):
        cluster = member["cluster"]
        raft = validate_wal_owner(owner)
        catalog = raft_catalog_identity(owner)
        if catalog is not None:
            role, node = catalog
            group = RAFT_CATALOG_GROUP
        elif raft is not None:
            group, node = int(raft[2]), int(raft[3])
            role = "wal"
        elif owner.startswith(("quepaxa-wal/", "quepaxa-metadata/")):
            incarnation, application, group, epoch, node, role = parse_consensus_owner(
                owner
            )
            # Agent groups have their own incarnation. Compare live members
            # within a group, and bind each projection to its local WAL epoch.
            config = (incarnation, application, epoch)
            if self.groups.setdefault((cluster, group), config) != config:
                raise ValueError("mixed live QuePaxa group configurations")
            if group < 2**63 and application != AGENT_APP:
                self._lineage.live(incarnation, group, application, epoch)
        else:
            if owner.startswith("antfly/data-raft/wal/"):
                raise ValueError("unsupported Raft WAL owner version")
            # Opaque owners still require exact envelope, store and receipt checks.
            return
        if planned_node(member) != node:
            raise ValueError("consensus owner differs from planned voter")
        self._bind_backend(
            cluster,
            group,
            "raft" if raft is not None or catalog is not None else "quepaxa",
        )
        identity = (cluster, group, node, role)
        if identity in self.roles:
            raise ValueError("duplicate live consensus directory")
        self.roles.add(identity)
        self._record_group(member, group)
        return node


class ReplicaRoster:
    def __init__(self, members, retired_members, *, retained_only=False):
        self.members = self._nodes(members)
        self.retired = self._nodes(retired_members)
        if retained_only:
            if self.members or not self.retired:
                raise ValueError("expected only a nonempty retired donor roster")
        elif not self.members or self.members & self.retired:
            raise ValueError(
                "expected a nonempty live roster disjoint from retired members"
            )
        self.live = set()
        self.retained = set()
        self.root_nodes = {}

    @staticmethod
    def _nodes(nodes):
        if any(type(node) is not int or not 0 < node < 2**64 for node in nodes):
            raise ValueError("invalid roster member")
        if len(set(nodes)) != len(nodes):
            raise ValueError("duplicate roster member")
        return set(nodes)

    def record(self, node, *, retained, root_id=None):
        # A historical image may share its own voter's incarnation. It
        # cannot establish the physical identity of a different voter.
        if root_id is not None and self.root_nodes.setdefault(root_id, node) != node:
            raise ValueError("same data root claimed by multiple voters")
        if retained:
            if node not in self.members and node not in self.retired:
                raise ValueError("unexpected retained replica")
            self.retained.add(node)
        else:
            if node not in self.members or node in self.live:
                raise ValueError("unexpected or duplicate live voter")
            self.live.add(node)

    def finish(self):
        if self.live != self.members:
            raise ValueError("incomplete live roster")
        if not self.retired <= self.retained:
            raise ValueError("missing retained disk for retired member")
