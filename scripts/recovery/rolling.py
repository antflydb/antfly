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

"""Validate rolling recovery receipts and derive the next evidence boundary."""

import json
import os
import re
import stat
from copy import copy, deepcopy
from itertools import chain

from recovery.evidence import canonical_json_sha256 as digest
from recovery.evidence import (
    file_generation,
    nested_voter_use,
    publish_checkpoint_bytes,
    string_set,
    timestamp,
    verify_checkpoint_publication,
)
from recovery.generations import current_generations
from recovery.key_dependency import (
    catalog_restart_pin,
    valid_nonempty_pin,
    valid_transfer_scope,
)
from recovery.quepaxa import (
    CATALOG_BINDING_FIELDS,
    CATALOG_GROUP,
    catalog_snapshot_owner,
    DataProgress,
    RestartCheckpointCapture,
    Shard,
    parse_consensus_owner,
)
from recovery.replica_roster import (
    PLACEMENT_FORMAT,
    RAFT_CATALOG_GROUP,
    catalog_observers,
    raft_catalog_caught_up,
    quepaxa_catalog_cut,
    check_committed_placements,
    check_placement_sample,
    check_restart_cut,
    committed_positions,
    handoff_positions,
    placement_digest,
    planned_node,
)
from recovery.retirement_targets import RetirementTargets


_REJOIN_CHECKS = ("cold_reopen", "local_read", "quorum_healthy")


def _confirm_checkpoint(directory, path, expected, resume_from, check_current):
    """Retry an uncertain publication only after reconciling the original evidence."""
    try:
        info = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("expected regular rotation checkpoint")
    fd = os.open(
        path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
    )
    with os.fdopen(fd, "rb") as existing:
        if file_generation(os.fstat(fd)) != file_generation(info):
            raise ValueError("checkpoint changed before sync")
        verify_checkpoint_publication(
            directory,
            path,
            existing,
            expected,
            resume_from,
            retry=True,
            check_current=check_current,
        )
    return True


def publish_checkpoint(
    path, progress, *, retry=False, resume_from=None, check_current=None
):
    """Durably publish one complete progress record without replacing a prior cut."""
    if progress["status"] != "rotation_progress":
        raise ValueError("only verified progress can be checkpointed")
    if not hasattr(os, "O_DIRECTORY"):
        raise OSError("checkpoint publication requires directory sync support")
    expected = (json.dumps(progress, sort_keys=True, allow_nan=False) + "\n").encode()
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        if retry and _confirm_checkpoint(
            directory, path, expected, resume_from, check_current
        ):
            return
        publish_checkpoint_bytes(
            directory,
            path,
            expected,
            resume_from=resume_from,
            check_current=check_current,
        )
    finally:
        os.close(directory)


def rotation_digest(plan, results):
    """Only the pinned voter report can advance between progress checks."""
    recovery = dict(plan["voter_recovery"])
    del recovery["sha256"]
    return digest(
        {
            "plan": dict(plan, voter_recovery=recovery),
            "audits": {name: row["report_sha256"] for name, row in results.items()},
        }
    )


def rotation_blockers(keys, reports):
    """Identify blockers without publishing any clearance on a partial cut."""
    by_cipher = {}
    for scope, (_, _, scan) in reports.items():
        for cipher, resource in scan.cipher_matches:
            by_cipher.setdefault(cipher, []).append({"scope_id": scope, **resource})
    return {
        "keys": {
            row["key"]: row["dependencies"] for row in keys if row["dependencies"]
        },
        "archive_ciphers": by_cipher,
    }


def group_quorums(stage, voters):
    groups = []
    covered = set()
    for name, group in stage["groups"].items():
        if (
            not name.strip()
            or not isinstance(group, dict)
            or group.keys() - {"outgoing"} != {"voters", "quorum"}
        ):
            raise ValueError("invalid consensus group")
        # During joint consensus the outgoing majority is independent.
        # A union majority can be healthy while one side has lost quorum.
        configurations = [group]
        if "outgoing" in group:
            outgoing = group["outgoing"]
            if not isinstance(outgoing, dict) or outgoing.keys() != {
                "voters",
                "quorum",
            }:
                raise ValueError("invalid outgoing consensus group")
            configurations.append(outgoing)
        for config in configurations:
            members = string_set(config["voters"])
            quorum = config["quorum"]
            if type(quorum) is not int or not len(members) // 2 < quorum < len(members):
                raise ValueError("invalid quorum for one-at-a-time rotation")
            groups.append((members, quorum))
            covered.update(members)
    # A retained or pre-positioned replica is still a live recovery
    # participant. It cannot count towards either side of a quorum.
    if "nonvoting" in stage:
        inactive = string_set(stage["nonvoting"])
        if not inactive or covered & inactive:
            raise ValueError("invalid nonvoting replica roster")
        covered.update(inactive)
    if covered != voters:
        raise ValueError("consensus membership differs from voter roster")
    return groups


def membership_schedule(pin, voters, *, cluster):
    """Admit the complete quorum and placement schedule before any restart."""
    stages = _quorum_schedule(pin, voters)
    if pin.get("membership_format") == PLACEMENT_FORMAT:
        if any("outgoing" in group for group in pin["groups"].values()):
            raise ValueError("placement schedule requires stable initial membership")
        _check_placement_schedule(cluster, pin)
    elif "placement" in pin:
        raise ValueError("unexpected placement without catalog format")
    elif "membership_format" in pin:
        if pin["membership_format"] != "catalog-groups-v1":
            raise ValueError("unsupported membership format")
        # An external operator may pin opaque membership exports. The
        # native drill records the catalog incarnation and exact group
        # map, so verify even future joint stages before the first step.
        for stage in (pin, *pin.get("membership_transitions", ())):
            if stage["membership_sha256"] != digest([cluster, stage["groups"]]):
                raise ValueError("membership export differs from rolling plan")
    return stages


def _quorum_schedule(pin, voters):
    stages = {0: [(pin, group_quorums(pin, voters))]}
    if "membership_transitions" not in pin:
        if "nonvoting" in pin:
            raise ValueError("nonvoting replicas require an audited handoff")
        return stages
    changes = pin["membership_transitions"]
    optional = {"nonvoting"}
    if pin.get("membership_format") == PLACEMENT_FORMAT:
        optional.add("placement")
    if (
        not isinstance(changes, list)
        or not changes
        or not {"initial_processes", "keyrings"} <= pin.keys()
        or any("outgoing" in g for g in pin["groups"].values())
    ):
        raise ValueError("expected stable membership and pinned rotation inventories")

    fingerprints = {pin["membership_sha256"]}
    prior = pin["groups"]
    joint = None
    for change in changes:
        if (
            not isinstance(change, dict)
            or change.keys() - optional
            != {"membership_sha256", "groups", "after_restarts"}
            or type(change["after_restarts"]) is not int
            or not next(reversed(stages)) <= change["after_restarts"] < len(voters)
            # Only a matching exit from joint consensus may share the
            # preceding boundary. Never coalesce independent replacements.
            or (change["after_restarts"] in stages and joint is None)
            or not isinstance(change["membership_sha256"], str)
            or not re.fullmatch("[0-9a-f]{64}", change["membership_sha256"])
            or change["membership_sha256"] in fingerprints
            or not isinstance(change["groups"], dict)
            or change["groups"].keys() != prior.keys()
        ):
            raise ValueError("invalid membership transition")
        groups = change["groups"]
        quorums = group_quorums(change, voters)
        changed = [name for name in prior if prior[name] != groups[name]]
        if len(changed) != 1:
            raise ValueError("expected one group membership change")
        name = changed[0]
        before, after = prior[name], groups[name]
        if joint is None:
            if after.get("outgoing") != before or set(after["voters"]) == set(
                before["voters"]
            ):
                raise ValueError("expected joint membership with prior outgoing voters")
            joint = name
        else:
            if name != joint or after != {
                "voters": before["voters"],
                "quorum": before["quorum"],
            }:
                raise ValueError("expected stable incoming membership")
            joint = None
        stages.setdefault(change["after_restarts"], []).append((change, quorums))
        fingerprints.add(change["membership_sha256"])
        prior = groups
    if joint is not None:
        raise ValueError("unfinished joint membership")
    if any("nonvoting" in stage for stage in (pin, *changes)):
        if pin.get("membership_format") not in ("catalog-groups-v1", PLACEMENT_FORMAT):
            raise ValueError("nonvoting replicas require catalog membership")
        # The physical inventory must cover the union of the actual
        # memberships. A permanent observer cannot stand in for a voter.
        assigned = set().union(
            *(
                members
                for batch in stages.values()
                for _, groups in batch
                for members, _ in groups
            )
        )
        if assigned != voters:
            raise ValueError("unassigned replica in membership schedule")
    return stages


def _check_placement_schedule(cluster, pin):
    """Verify all stages before authorizing a restart, including a joint cut
    completed between two restarts. The schedule already checks both quorums
    and exactly one changing group per transition.
    """
    previous = None
    latest = {}
    for stage in (pin, *pin.get("membership_transitions", ())):
        placement = stage.get("placement")
        if stage["membership_sha256"] != placement_digest(
            cluster, stage["groups"], placement
        ):
            raise ValueError("placements differ from rolling plan")
        if previous is not None and placement["backend"] != previous["backend"]:
            raise ValueError("backend changed during membership handoff")
        for group, members in placement["generations"].items():
            old = previous["generations"][group] if previous else {}
            incoming = set(stage["groups"][group]["voters"])
            for voter, generation in members.items():
                if voter in old:
                    # The reconciler assigns a previously unset generation
                    # when a departing placement starts draining.
                    draining = voter not in incoming and old[voter] == 0
                    if not draining and generation != old[voter]:
                        raise ValueError("placement changed for continuing voter")
                elif generation <= latest.get((group, voter), -1):
                    raise ValueError("returning voter reused a retired placement")
                latest[group, voter] = generation
        previous = placement


def check_live_inputs(observed, expected, rings):
    """Reconcile a fresh read of every store, including pending voters."""
    if not isinstance(observed, dict) or observed.keys() != rings.keys():
        raise ValueError("incomplete live voter inventory")
    for voter, row in observed.items():
        if (
            not isinstance(row, dict)
            or row.keys() != {"stores", "available_keys"}
            or row["stores"] != expected[voter]
            or string_set(row["available_keys"]) != set(rings[voter])
        ):
            raise ValueError("live voter stores or keyring changed")


def handoff_time(value):
    """Joint and stable observations can occur in the same UTC second."""
    if isinstance(value, str) and (
        match := re.fullmatch(r"(.{19})\.([0-9]{1,6})Z", value)
    ):
        whole, fraction = match.groups()
        return timestamp(whole + "Z").replace(microsecond=int(fraction.ljust(6, "0")))
    return timestamp(value)


def check_transition(
    proof,
    prior,
    target,
    processes,
    previous,
    now,
    *,
    started=None,
    placement_stage=None,
    prior_views=None,
):
    if (
        not isinstance(proof, dict)
        or proof.keys()
        != ({"committed_placements"} if placement_stage is not None else set())
        | {
            "live_inputs",
            "from_membership_sha256",
            "membership_sha256",
            "verified_at",
            "ready",
            "local_reads",
            "processes",
        }
        or proof["from_membership_sha256"] != prior
        or proof["membership_sha256"] != target
        or proof["processes"] != processes
        or string_set(proof["ready"]) != processes.keys()
        or string_set(proof["local_reads"]) != processes.keys()
    ):
        raise ValueError("incomplete or stale membership handoff")
    if placement_stage is not None:
        check_committed_placements(
            proof["committed_placements"], placement_stage, prior_views
        )
    verified = handoff_time(proof["verified_at"])
    if not previous < verified <= now or (started is not None and verified >= started):
        raise ValueError("incomplete or stale membership handoff")
    return verified


def verify_handoff(
    proof,
    prior,
    stages,
    processes,
    previous,
    now,
    live,
    rings,
    *,
    prior_views,
    positions,
    prior_groups,
    started=None,
):
    """Reconcile every committed stage before admitting the next restart."""
    if len(stages) == 1:
        proofs = [proof]
    elif isinstance(proof, list) and len(proof) == len(stages):
        proofs = proof
    else:
        raise ValueError("missing joint or stable membership handoff")
    for observation, (target, _) in zip(proofs, stages, strict=True):
        previous = check_transition(
            observation,
            prior,
            target["membership_sha256"],
            processes,
            previous,
            now,
            started=started,
            prior_views=prior_views,
            placement_stage=target if "placement" in target else None,
        )
        check_live_inputs(observation["live_inputs"], live, rings)
        prior = target["membership_sha256"]
        prior_views = observation.get("committed_placements")
        if prior_views is not None:
            positions = handoff_positions(prior_views, positions, prior_groups, target)
            prior_groups = target["groups"]
    return digest(proof), prior_views, positions


def restart_inputs_digest(cluster, pin, key_index_sha256):
    """Bind a restart decision to the exact operator plan and audited dependencies."""
    return digest(
        {"cluster": cluster, "rolling": pin, "voter_key_index_sha256": key_index_sha256}
    )


def rotation_step(
    cluster,
    pin,
    planned,
    receipts,
    final_sha256,
    *,
    processes,
    required_keys,
    key_index_sha256,
    transitions=None,
):
    """Project one verified receipt prefix onto the pinned restart plan."""
    order = pin["order"]
    count = len(receipts)
    stage = pin
    handoff = []
    for change in pin.get("membership_transitions", []):
        if change["after_restarts"] > count:
            break
        if change["after_restarts"] == count:
            handoff.append(stage["membership_sha256"])
        stage = change
    step = {
        "rollout": planned[cluster, order[0]]["rollout"],
        "membership_sha256": stage["membership_sha256"],
        "completed": order[:count],
        "receipt_sha256": receipts,
        "expected_processes": processes.copy(),
        "final_sha256": final_sha256,
        "voter_count": len(order),
    }
    if transitions:
        step["transition_sha256"] = transitions.copy()
    if count < len(order):
        if final_sha256 is not None:
            raise ValueError("premature final verification")
        voter = order[count]
        member = planned[cluster, voter]
        step.update(
            next_check="before_restart",
            restart_inputs_sha256=restart_inputs_digest(cluster, pin, key_index_sha256),
            voter=voter,
            scope_id=member["scope_id"],
            required_keys=sorted(required_keys[cluster, voter]),
            required_ready=sorted(order),
            group_quorums={
                name: group["quorum"] for name, group in stage["groups"].items()
            },
        )
        if handoff and voter not in (transitions or {}):
            if len(handoff) == 2:
                step["joint_membership_sha256"] = handoff[1]
            step.update(
                next_check="membership_transition",
                from_membership_sha256=handoff[0],
            )
        if "nonvoting" in stage:
            step["nonvoting"] = sorted(stage["nonvoting"])
        joint = {
            name: group
            for name, group in stage["groups"].items()
            if "outgoing" in group
        }
        if joint:
            step["joint_groups"] = deepcopy(joint)
        if "placement" in stage:
            step["required_placement_survivors"] = _survivors(stage, voter)
        step["expected_before_process"] = pin["initial_processes"][voter]
        step["expected_available_keys"] = sorted(pin["keyrings"][voter])
    elif final_sha256 is None:
        step.update(next_check="final_local_reads", required_ready=sorted(order))
    else:
        step["next_check"] = "verify_retirement"
    if step["next_check"] == "before_restart":
        step["required_rejoin_checks"] = list(_REJOIN_CHECKS)
    elif step["next_check"] in {"membership_transition", "final_local_reads"}:
        step["required_local_reads"] = sorted(order)
        step["required_live_inputs"] = sorted(order)
    return step


def _survivors(stage, voter):
    return {
        group: sorted(set(members) - {voter}, key=int)
        for group, members in stage["placement"]["generations"].items()
    }


def _data_progress(pin, cluster, key_index):
    """Derive the complete data roster from independently audited live WALs."""
    if (
        pin.get("membership_format") != PLACEMENT_FORMAT
        or pin["placement"]["backend"] != "quepaxa"
    ):
        return None
    expected = set()
    for stage in (pin, *pin.get("membership_transitions", ())):
        for group, nodes in stage["placement"]["generations"].items():
            expected.update((group, node) for node in nodes)
    shards = {}
    checkpoints = []
    installations = {}
    for uses in key_index.values():
        for use in uses:
            owner = use.get("quepaxa_data_owner")
            if use["cluster"] != cluster or owner is None:
                continue
            _, app, group, epoch, node, role = parse_consensus_owner(owner)
            shard = Shard(group, app, epoch)
            name = str(group)
            if (
                role != "wal"
                or use.get("retained")
                or use["voter"] != str(node)
                or (name, str(node)) not in expected
                or shards.setdefault(name, shard) != shard
            ):
                raise ValueError("unexpected QuePaxa data WAL")
            expected.remove((name, str(node)))
            if floor := use.get("quepaxa_recovery_floor"):
                checkpoints.append(
                    (name, floor["index"], bytes.fromhex(floor["prefix"]))
                )
            if "quepaxa_anchors" in use:
                anchors = use["quepaxa_anchors"]
                if "install_tag" in anchors:
                    installations[str(node), name] = (
                        anchors["snapshot_index"],
                        anchors["install_tag"],
                    )
                for anchor in ("snapshot", "cut"):
                    if (index := anchors[anchor + "_index"]) is not None:
                        checkpoints.append(
                            (name, index, bytes.fromhex(anchors[anchor + "_hash"]))
                        )
    if expected:
        raise ValueError("missing QuePaxa data WAL")
    progress = DataProgress(shards, installations=installations)
    for name, index, prefix in checkpoints:
        progress.anchor(name, index, prefix)
    return progress


class MountedCheckpoints:
    """Replay trusted mounted observations between their surrounding receipts."""

    def __init__(self, read, previous=None):
        self.read = read
        self.previous = previous
        self.latest = {}

    def prior(self, cluster, stages, order):
        if self.previous is None:
            return None
        step = self.previous["clusters"][cluster]
        if not isinstance(step, dict) or not isinstance(step.get("completed"), list):
            raise ValueError("invalid mounted checkpoint step")
        completed = step["completed"]
        count = len(completed)
        if completed != order[:count] or "mounted_data_checkpoints" not in step:
            raise ValueError("missing mounted checkpoint boundary")
        # A pending transition names the target membership, but until approval
        # the mounted sample still describes the preceding serving roster.
        boundary = count
        if step.get("next_check") == "membership_transition":
            if count == 0 or count not in stages:
                raise ValueError("invalid mounted handoff boundary")
            boundary -= 1
        stage = stages[max(n for n in stages if n <= boundary)][-1][0]
        if step.get("final_sha256") is not None:
            if count != len(order):
                raise ValueError("premature mounted final verification")
            count += 1
        return (
            count,
            step["mounted_data_checkpoints"],
            stage["placement"]["generations"],
            step.get("mounted_data_prefixes"),
        )

    def sample(self, cluster, key_index, members, data):
        current = self.read(cluster, key_index, members)
        positions = data.sample(current, members)
        self.latest[cluster] = current, data.prefixes.between(data.shards, positions)

    def receipt_history(self):
        # Only independently replayed samples can advance without changing
        # the operator's immutable report. Retain every other field verbatim.
        if not self.latest:
            return self.previous
        clusters = self.previous["clusters"].copy()
        for cluster in self.latest:
            step = clusters[cluster].copy()
            del step["mounted_data_checkpoints"]
            del step["mounted_data_prefixes"]
            clusters[cluster] = step
        return dict(self.previous, clusters=clusters)

    def attach(self, progress):
        for cluster, (sample, prefixes) in self.latest.items():
            progress["clusters"][cluster].update(
                mounted_data_checkpoints=sample, mounted_data_prefixes=prefixes
            )


def _restart_history(step, order, schedule, index):
    """Require exactly the receipt and handoff history for this stop boundary."""
    receipts = step.get("receipt_sha256")
    transitions = step.get("transition_sha256", {})
    # A joint entry and exit at one boundary share a single proof digest.
    # Earlier handoffs remain part of the cut after their voters restart.
    expected = {order[n] for n in schedule if 0 < n <= index}
    if (
        not isinstance(receipts, list)
        or len(receipts) != index
        or not isinstance(transitions, dict)
        or transitions.keys() != expected
        or "final_sha256" not in step
        or step["final_sha256"] is not None
        or step.get("required_rejoin_checks") != list(_REJOIN_CHECKS)
        or not step.keys().isdisjoint(
            {
                "from_membership_sha256",
                "joint_membership_sha256",
                "required_local_reads",
                "required_live_inputs",
            }
        )
    ):
        raise ValueError("inconsistent restart receipt or membership history")
    seen = set()
    for value in chain(receipts, transitions.values()):
        if (
            not isinstance(value, str)
            or not re.fullmatch("[0-9a-f]{64}", value)
            or value in seen
        ):
            raise ValueError("invalid or repeated restart evidence digest")
        seen.add(value)


def _restart_stage(step, pin, voter, cluster):
    """Reconstruct the restart boundary for every consensus and placement mode."""
    order = pin["order"]
    voters = string_set(order)
    schedule = membership_schedule(pin, voters, cluster=cluster)
    index = order.index(voter)
    _restart_history(step, order, schedule, index)
    stage = schedule[max(n for n in schedule if n <= index)][-1][0]
    initial = pin["initial_processes"]
    processes = step["expected_processes"]
    joint = {
        name: group for name, group in stage["groups"].items() if "outgoing" in group
    }
    if (
        stage["membership_sha256"] != step["membership_sha256"]
        or step["completed"] != order[:index]
        or step["required_ready"] != sorted(voters)
        or type(step.get("voter_count")) is not int
        or step["voter_count"] != len(voters)
        or digest(step.get("group_quorums"))
        != digest({name: group["quorum"] for name, group in stage["groups"].items()})
        or digest(step.get("joint_groups", {})) != digest(joint)
        or step.get("nonvoting", []) != sorted(stage.get("nonvoting", []))
        or initial.keys() != voters
        or processes.keys() != voters
        or step["expected_before_process"] != initial[voter]
        or any(processes[node] != initial[node] for node in order[index:])
    ):
        raise ValueError("wrong restart placement stage")
    original = string_set(list(initial.values()))
    current = string_set(list(processes.values()))
    if current & original != {initial[node] for node in order[index:]}:
        raise ValueError("restart process identities do not match completed voters")
    return stage, schedule, index


class _RestartPackages:
    """Keep one cut and one set of roles per physical snapshot at the stop gate."""

    def __init__(self):
        self.wals = {}
        self.packages = {}

    def add(self, ref, use):
        backend = use.get("backend")
        group = use.get("group")
        position = use.get("snapshot_index")
        scope = use.get("transfer_scope")
        package = use.get("package_sha256")
        catalog = backend == "quepaxa" and group == CATALOG_GROUP
        if catalog:
            catalog_restart_pin(use)
        elif CATALOG_BINDING_FIELDS.intersection(use) or not valid_transfer_scope(
            scope
        ):
            raise ValueError("invalid restart snapshot binding")
        if (
            backend not in ("raft", "quepaxa")
            or "restore_scope" in use
            or "spool_sha256" in use
            or any(type(n) is not int or not 0 < n < 2**64 for n in (group, position))
            or not valid_nonempty_pin(package)
            or self.wals.setdefault(ref, (backend, group)) != (backend, group)
        ):
            raise ValueError("invalid restart snapshot binding")
        if backend == "raft":
            # Many snapshots may share a WAL. Each file has a unique
            # inventory reference within its scope and a single WAL owner.
            name = use.get("snapshot_ref")
            generation = use.get("snapshot_term")
            if (
                not isinstance(name, str)
                or not name.strip()
                or type(generation) is not int
                or not 0 < generation < 2**64
                or "generation_id" in use
                or "selector_sha256" in use
            ):
                raise ValueError("invalid Raft restart snapshot")
            identity = backend, ref[0], name
        else:
            # One QuePaxa selector (or a bare successor) per WAL.
            selector = use.get("selector_sha256")
            identifier = use.get("generation_id")
            if (
                "snapshot_ref" in use
                or "snapshot_term" in use
                or "generation_id" not in use
                or "selector_sha256" not in use
                or (identifier is None) != (selector is None)
                or (
                    identifier is not None
                    and (
                        not isinstance(identifier, str)
                        or not re.fullmatch("[0-9a-f]{32}", identifier)
                        or not valid_nonempty_pin(selector)
                    )
                )
            ):
                raise ValueError("invalid QuePaxa restart snapshot")
            generation = identifier, selector
            identity = backend, *ref
        cut = ref, position, generation, scope, package
        prior, roles = self.packages.setdefault(identity, (cut, set()))
        role = use["transfer_role"]
        if (
            prior != cut
            or role
            not in (
                ("catalog_snapshot",)
                if catalog
                else ("primary", "frozen", "payload", "witness", "envelope")
            )
            or role in roles
        ):
            raise ValueError("conflicting restart snapshot roles")
        roles.add(role)

    def check(self):
        for (backend, _, _), (cut, roles) in self.packages.items():
            if backend == "raft":
                if not {"envelope", "payload"} <= roles or (
                    roles & {"frozen", "witness"} and "primary" not in roles
                ):
                    raise ValueError("incomplete Raft restart snapshot roles")
            elif self.wals[cut[0]][1] == CATALOG_GROUP:
                if roles != {"catalog_snapshot"}:
                    raise ValueError("incomplete QuePaxa catalog restart roles")
            elif not {"primary", "payload", "witness"} <= roles or "envelope" in roles:
                raise ValueError("incomplete QuePaxa restart snapshot roles")


def _restart_dependencies(step, pin, cluster, key_index):
    """Rebuild the next voter's exact key set and recheck every peer's ring."""
    order = {node: index for index, node in enumerate(pin["order"])}
    rings = {node: string_set(ring) for node, ring in pin["keyrings"].items()}
    if rings.keys() != order.keys():
        raise ValueError("incomplete voter keyring coverage")
    live = {}
    envelopes = {}
    live_stores = set()
    packages = _RestartPackages()
    nested = set()
    required = set()
    for key, uses in key_index.items():
        for use in uses:
            if use["cluster"] != cluster:
                continue
            node = use["voter"]
            if (
                node not in order
                or type(use.get("restart_index")) is not int
                or use["restart_index"] != order[node]
                or key not in rings[node]
            ):
                raise ValueError("restart key use differs from approved voter or ring")
            if node == step["voter"]:
                required.add(key)
            scope = use["scope_id"]
            ref = scope, use["ref"]
            store = use["store_id"]
            retained = use.get("retained", False)
            if type(retained) is not bool:
                raise ValueError("invalid restart envelope role")
            owner = node, store, use["envelope_sha256"], retained
            if nested_voter_use(use):
                if "transfer_role" in use:
                    packages.add(ref, use)
                nested.add((ref, owner))
                continue
            if ref in envelopes:
                raise ValueError("duplicate restart envelope")
            envelopes[ref] = owner
            if not retained:
                if store in live_stores or live.setdefault(node, scope) != scope:
                    raise ValueError("inconsistent live voter scope or store")
                live_stores.add(store)
    packages.check()
    if (
        live.keys() != order.keys()
        or live[step["voter"]] != step["scope_id"]
        or not nested <= envelopes.items()
        or step["required_keys"] != sorted(required)
        or step["expected_available_keys"] != sorted(rings[step["voter"]])
    ):
        raise ValueError("restart decision differs from audited voter dependencies")


def _restart_placement_floor(step, stage, schedule, index, voter, evidence, cluster):
    """Recover progress from the last verified receipt or approved handoff."""
    if step.get("required_placement_survivors") != _survivors(stage, voter):
        raise ValueError("wrong restart placement survivors")
    if not index:
        if evidence is not None:
            raise ValueError("unexpected prior placement evidence")
        return None, None
    previous, groups = schedule[max(n for n in schedule if n < index)][-1]
    processes = step["expected_processes"]
    if index in schedule:
        expected = step.get("transition_sha256", {}).get(voter)
        if not expected or digest(evidence) != expected:
            raise ValueError("missing or changed prior placement handoff")
        last = evidence[-1] if isinstance(evidence, list) else evidence
        if (
            not isinstance(last, dict)
            or last.get("membership_sha256") != stage["membership_sha256"]
            or last.get("processes") != processes
            or string_set(last.get("ready")) != processes.keys()
            or string_set(last.get("local_reads")) != processes.keys()
        ):
            raise ValueError("prior placement handoff differs from confirmed processes")
        reports = last["committed_placements"]
        check_committed_placements(reports, stage)
        return committed_positions(reports), previous
    if digest(evidence) != step["receipt_sha256"][-1]:
        raise ValueError("missing or changed prior placement receipt")
    # Readiness can recover after an interrupted rejoin. The currently
    # observed process must be the one that actually confirmed a cold read.
    returning = step["completed"][-1]
    _require_rejoin(evidence, cluster, returning, processes.keys(), groups)
    restart = evidence["restart"]
    if (
        evidence.get("rollout") != step["rollout"]
        or restart.get("membership_sha256") != stage["membership_sha256"]
        or restart.get("after_process") != processes[returning]
        or restart.get("processes_after_sha256") != digest(processes)
    ):
        raise ValueError("prior placement receipt differs from confirmed processes")
    return check_placement_sample(restart["placement_after"], stage), previous


def require_restart_ready(step, pin, **kwargs):
    """Validate the live boundary for callers that only need the sample."""
    sample, _ = prepare_restart(step, pin, **kwargs)
    return sample


def prepare_restart(
    step,
    pin,
    *,
    voter,
    observe,
    cluster,
    key_index,
    restart_files,
    prior_evidence=None,
    prior_data_receipt=None,
    check_current=None,
):
    """Collect a live restart sample between the file audit and its final recheck.

    The first scan can hash large snapshots. After that scan, call observe
    at least twice for fresh process, readiness, membership and keyring
    observations surrounding the mounted inventory and approval checks.
    Reconfirm up to twice if an active QuePaxa cursor advances before
    the last approval check. Immutable file pins span all observations.
    As for checkpoint publication, check_current must raise if the operator
    cancelled the rollout or its approval expired. Retry from the verified
    step with fresh file and quorum observations.
    """
    if (
        step["next_check"] != "before_restart"
        or step.get("restart_inputs_sha256")
        != restart_inputs_digest(cluster, pin, digest(key_index))
        or step["voter"] != voter
    ):
        raise ValueError("restart decision no longer matches the live roster")
    decision = digest(step)
    stage, schedule, index = _restart_stage(step, pin, voter, cluster)
    _restart_dependencies(step, pin, cluster, key_index)
    placement = pin.get("membership_format") == PLACEMENT_FORMAT
    if placement:
        floor, previous = _restart_placement_floor(
            step, stage, schedule, index, voter, prior_evidence, cluster
        )
    data = _data_progress(pin, cluster, key_index)
    if data and step["completed"]:
        # Handoff evidence already occupies prior_evidence at a transition.
        prior = (
            prior_data_receipt
            if voter in step.get("transition_sha256", {})
            else prior_evidence
        )
        if digest(prior) != step["receipt_sha256"][-1]:
            raise ValueError("missing or changed prior data receipt")
        data.sample(
            prior["restart"]["data_checkpoints"]["after"],
            previous["placement"]["generations"],
        )
    if data and ("mounted_data_checkpoints" in step or "mounted_data_prefixes" in step):
        data.resume_mounted(
            step.get("mounted_data_checkpoints"),
            stage["placement"]["generations"],
            step.get("mounted_data_prefixes"),
        )
    if data:
        # The controller can lag the physical cursor. Track the two readers'
        # positions independently, sharing the same witnessed log prefixes.
        controller = copy(data)
        controller.positions = data.positions.copy()
        members = stage["placement"]["generations"]
    if check_current is not None:
        check_current()
    files = list(restart_files.check(cluster, step["expected_processes"], key_index))
    if check_current is not None:
        check_current()
    # A controller normally returns a detached snapshot. Its first response
    # can still look valid after the mounted reads or a lease renewal outlast
    # a peer. Sample again before returning and keep the same inventory pins
    # across all calls. Allow up to two new confirmations if a serving
    # checkpoint advances during the final inventory walk. Keep every
    # witnessed prefix and position, including in a discarded observation.
    for attempt in range(4):
        confirming = attempt > 0
        cursors = []
        sample = observe()
        # Any observation can wait on quorum. Check for withdrawn approval
        # before using even an incomplete reply or reading mounted cursors.
        observed = digest(sample) if isinstance(sample, dict) else None
        if check_current is not None:
            check_current()
        if (
            not isinstance(sample, dict)
            or sample.keys()
            != {"membership_sha256", "processes", "ready", "keyrings"}
            | ({"placement_reports"} if placement else set())
            | ({"data_checkpoints"} if data and "data_checkpoints" in sample else set())
            or step["membership_sha256"] != sample["membership_sha256"]
            or step["expected_processes"] != sample["processes"]
            or string_set(sample["ready"]) != string_set(step["required_ready"])
        ):
            raise ValueError("restart decision no longer matches the live roster")
        processes = sample["processes"]
        keyrings = sample["keyrings"]
        if (
            not isinstance(keyrings, dict)
            or keyrings.keys() != processes.keys()
            or keyrings.keys() != pin["keyrings"].keys()
            or any(
                string_set(keys) != string_set(pin["keyrings"][node])
                for node, keys in keyrings.items()
            )
        ):
            raise ValueError("live voter keyrings differ from restart plan")
        if placement:
            floor = check_placement_sample(sample["placement_reports"], stage, floor)
        if data:
            positions = {}
            if "data_checkpoints" in sample:
                positions = controller.sample(sample["data_checkpoints"], members)
            # Never release inventory or WAL selector pins on a retry. Only
            # the active application cursor may be replaced by a later cut.
            mounted = restart_files.data_checkpoints(
                cluster,
                key_index,
                members,
                sources=files,
                cursor_sources=cursors,
            )
            if confirming:
                mounted = deepcopy(mounted)
            physical = data.sample(mounted, members)
            if any(physical[key] < index for key, index in positions.items()):
                raise ValueError("mounted QuePaxa checkpoint trails live progress")
        if not current_generations(files):
            raise ValueError("restart files changed during live observation")
        confirm_cursors = confirming and bool(cursors)
        cursor_changed = confirm_cursors and not current_generations(cursors)
        if check_current is not None:
            check_current()
            # The operator may have refreshed mounts while checking its lease.
            if not current_generations(files) or (
                confirm_cursors
                and not cursor_changed
                and not current_generations(cursors)
            ):
                raise ValueError("restart files changed during approval")
        # Keep the receipt independent of mutable controller caches, including
        # nested process and keyring observations.
        receipt = deepcopy(sample)
        if (
            digest(step) != decision
            or restart_inputs_digest(cluster, pin, digest(key_index))
            != step["restart_inputs_sha256"]
            or digest(receipt) != observed
        ):
            raise ValueError("restart inputs changed during live observation")
        if confirming and not cursor_changed:
            break
    else:
        raise ValueError("QuePaxa application checkpoint changed during confirmation")
    capture = None
    if data:
        receipt["data_checkpoints"] = mounted
        capture = RestartCheckpointCapture(
            data, voter, nonvoting=stage.get("nonvoting", ())
        )
    return receipt, capture


def restart_keys(planned, key_index):
    """Use every audited dependency, including nested and retained keys."""
    required = {
        identity: set(member["stores"].values()) for identity, member in planned.items()
    }
    for key, uses in key_index.items():
        for use in uses:
            identity = use["cluster"], use["voter"]
            if identity not in required:
                raise ValueError("key dependency lacks a live voter")
            required[identity].add(key)
    return required


def require_continuation(previous, current, recovery):
    """The operator supplies its trusted previous output, never a voter claim."""
    key_index_sha256 = digest(current["voter_key_index"])
    if (
        not isinstance(previous, dict)
        or previous.keys() != current.keys()
        or type(previous["version"]) is not int
        or previous["version"] != current["version"]
        or previous["status"] != current["status"]
        or previous["rotation_sha256"] != current["rotation_sha256"]
        or digest(previous["voter_key_index"]) != key_index_sha256
        or digest(previous["retirement_blockers"])
        != digest(current["retirement_blockers"])
        or previous["retained_dependency"] is not current["retained_dependency"]
        or any(
            not isinstance(previous[key], str)
            or not re.fullmatch("[0-9a-f]{64}", previous[key])
            for key in ("plan_sha256", "report_sha256")
        )
        or not isinstance(previous["clusters"], dict)
        or previous["clusters"].keys() != current["clusters"].keys()
    ):
        raise ValueError("rotation plan, audit or checkpoint changed")
    planned = voter_rows(recovery["roster"], observed=False, rolling=True)
    # The current index was reconstructed from the pinned physical audits.
    # Do not use the previous step's own key requirements to verify it.
    required = restart_keys(planned, current["voter_key_index"])
    for cluster, row in previous["clusters"].items():
        step = current["clusters"][cluster]
        if not isinstance(row, dict) or not isinstance(row.get("completed"), list):
            raise ValueError("invalid rolling checkpoint")
        count = len(row["completed"])
        # Reconstruct the earlier decision even when multiple restarts have
        # since completed. Every field, including key requirements, scope and
        # quorum, must match the verified prefix and the approved roster.
        pin = recovery["rolling"][cluster]
        processes = pin["initial_processes"].copy()
        for voter in pin["order"][:count]:
            processes[voter] = step["expected_processes"][voter]
        # Retain a preflight digest at the prior boundary even after its
        # proof has moved into a completed restart receipt.
        verified = step.get("transition_sha256", {})
        prefix = pin["order"][:count]
        if row.get("next_check") == "before_restart":
            prefix = pin["order"][: count + 1]
        expected = rotation_step(
            cluster,
            pin,
            planned,
            step["receipt_sha256"][:count],
            step["final_sha256"] if row.get("final_sha256") is not None else None,
            processes=processes,
            transitions={v: verified[v] for v in prefix if v in verified},
            required_keys=required,
            key_index_sha256=key_index_sha256,
        )
        if digest(row) != digest(expected):
            raise ValueError("rolling checkpoint history changed")
        for voter in step["completed"][count:]:
            if voter in verified and voter not in row.get("transition_sha256", {}):
                raise ValueError("rolling checkpoint skipped membership preflight")

    # The trusted plan pins the exact voter report, which in turn fixes all
    # receipts and final reads. Reusing either digest cannot advance a cut,
    # even if the substituted checkpoint describes an otherwise valid prefix.
    # Re-encoding a plan or report can change its digest without advancing.
    same_plan = previous["plan_sha256"] == current["plan_sha256"]
    same_report = previous["report_sha256"] == current["report_sha256"]
    if same_plan and not same_report:
        raise ValueError("rolling checkpoint report changed under the same plan")
    if same_report and digest(previous["clusters"]) != digest(current["clusters"]):
        raise ValueError("rolling checkpoint history changed under the same report")


def voter_rows(rows, *, observed, rolling=False):
    """Index a trusted plan roster or the operator's cold recovery results."""
    fields = {"cluster", "voter", "rollout", "scope_id", "stores"}
    if observed:
        if rolling:
            fields.add("restart")
        fields |= {
            "inventory_sha256",
            "recovered_at",
            *_REJOIN_CHECKS,
        }
    if not isinstance(rows, list) or not rows:
        raise ValueError("expected a nonempty voter roster")
    members = {}
    rollouts = {}
    nodes = set()
    optional = set() if observed else {"node_id", "data_root_id"}
    for row in rows:
        if (
            not isinstance(row, dict)
            or row.keys() - optional != fields
            or (
                "data_root_id" in row
                and (
                    not isinstance(row["data_root_id"], str)
                    or not re.fullmatch("[0-9a-f]{32}", row["data_root_id"])
                    or not int(row["data_root_id"], 16)
                )
            )
            or any(
                not isinstance(row[k], str) or not row[k].strip()
                for k in ("cluster", "voter", "rollout", "scope_id")
            )
            or not isinstance(row["stores"], dict)
            or not row["stores"]
        ):
            raise ValueError("invalid voter recovery member")
        if rollouts.setdefault(row["cluster"], row["rollout"]) != row["rollout"]:
            raise ValueError("mixed rollout IDs in one cluster")
        identity = (row["cluster"], row["voter"])
        if identity in members:
            raise ValueError("duplicate voter recovery member")
        if not observed and (node := planned_node(row)) is not None:
            key = (row["cluster"], node)
            if key in nodes:
                raise ValueError("duplicate voter consensus ID")
            nodes.add(key)
        members[identity] = row
    return members


def require_quepaxa_catalog_restart(
    evidence, incarnation, generation, nodes, node, previous=None
):
    """Bind the returning catalog to a prefix read while it was offline."""
    if not isinstance(evidence, dict) or evidence.keys() != {
        "before",
        "during",
        "after",
    }:
        raise ValueError("missing QuePaxa catalog restart observations")
    if node is None:
        raise ValueError("missing restarting QuePaxa voter")
    before = quepaxa_catalog_cut(evidence["before"], nodes, incarnation, generation)
    during = quepaxa_catalog_cut(
        evidence["during"], nodes, incarnation, generation, offline=node
    )
    after = quepaxa_catalog_cut(evidence["after"], nodes, incarnation, generation)
    if during != after:
        raise ValueError("returning QuePaxa catalog differs from surviving quorum")
    for earlier, later in ((previous, before), (before, during)):
        if earlier is not None and (
            later[0] < earlier[0] or (later[0] == earlier[0] and later != earlier)
        ):
            raise ValueError(
                "QuePaxa catalog restart changed or regressed a committed prefix"
            )
    return after


def _catalog_progress(previous, current):
    # Both samples have already established a common term and leader.
    term = current[0]["metadata_raft_term"]
    old_term = previous[0]["metadata_raft_term"]
    return (
        term >= old_term
        and (
            term != old_term
            or current[0]["metadata_raft_leader_id"]
            == previous[0]["metadata_raft_leader_id"]
        )
        and all(
            new[field] >= old[field]
            for old, new in zip(previous, current, strict=True)
            for field in ("metadata_raft_applied_index", "metadata_raft_commit_index")
        )
    )


def raft_catalog_outage_cut(before, during, incarnation, nodes, node):
    """Cover every commit observed under the surviving leadership."""
    if node is None or not raft_catalog_caught_up(
        during,
        nodes,
        incarnation,
        max(row["metadata_raft_commit_index"] for row in before),
        offline=node,
    ):
        raise ValueError("missing Raft catalog quorum during restart")
    survivors = [row for row in before if row["metadata_raft_local_node_id"] != node]
    if not _catalog_progress(survivors, during):
        raise ValueError("Raft catalog regressed during restart")
    # A follower sampled later can already report a newer commit. Require
    # every rejoined voter to cover it too, regardless of response order.
    return max(row["metadata_raft_commit_index"] for row in during)


def require_raft_catalog_restart(
    evidence, incarnation, nodes, node, previous_cut, previous_after=None
):
    """Replay the stable metadata membership and applied progress around a restart."""
    if not isinstance(evidence, dict) or evidence.keys() != {
        "before",
        "during",
        "after",
    }:
        raise ValueError("missing Raft catalog restart observations")
    before, during, after = evidence["before"], evidence["during"], evidence["after"]
    if not raft_catalog_caught_up(before, nodes, incarnation, previous_cut) or (
        previous_after is not None and not _catalog_progress(previous_after, before)
    ):
        raise ValueError("Raft catalog was not caught up before restart")
    cut = raft_catalog_outage_cut(before, during, incarnation, nodes, node)
    if (
        not raft_catalog_caught_up(after, nodes, incarnation, cut)
        or not _catalog_progress(before, after)
        or not _catalog_progress(
            during, [row for row in after if row["metadata_raft_local_node_id"] != node]
        )
    ):
        raise ValueError("Raft catalog did not apply the restart cut")
    return cut


def _require_rejoin(row, cluster, voter, voters, groups):
    """Only a cold read on this voter and a surviving quorum finish a restart."""
    if (
        row.get("cluster") != cluster
        or row.get("voter") != voter
        or any(row.get(field) is not True for field in _REJOIN_CHECKS)
    ):
        raise ValueError("missing voter cold reopen, local read or quorum confirmation")
    restart = row["restart"]
    during = string_set(restart["ready_during"])
    # A global majority can hide an unavailable shard. Use the voters
    # continuously ready during the whole outage for each group.
    if (
        string_set(restart["ready_before"]) != voters
        or string_set(restart["ready_after"]) != voters
        or not during <= voters - {voter}
        or any(len(during & members) < quorum for members, quorum in groups)
    ):
        raise ValueError("incomplete readiness or lost group quorum")
    return during


def _catalog_restart_uses(key_index):
    """Retained voters keep their original signer roster across membership changes."""
    live = {}
    for uses in key_index.values():
        for use in uses:
            if (
                (use.get("backend") != "quepaxa" or use.get("group") != CATALOG_GROUP)
                and use.get("transfer_role") != "catalog_snapshot"
                and not CATALOG_BINDING_FIELDS.intersection(use)
            ):
                continue
            catalog_restart_pin(use)
            if not use.get("retained", False):
                live.setdefault(use["cluster"], []).append(use)
    return live


def check_rolling_recovery(
    pins,
    final,
    planned,
    observed,
    reports,
    targets,
    now,
    *,
    audited_stores,
    key_index,
    raft_catalogs=None,
    quepaxa_catalogs=None,
    catalog_generations=None,
    pending_transitions=None,
    progress=False,
    record_steps=False,
    mounted_checkpoints=None,
):
    """Verify serial restarts against every pinned consensus group in each cluster."""
    if pending_transitions is None:
        pending_transitions = {}
    if not isinstance(pending_transitions, dict) or (
        pending_transitions and not progress
    ):
        raise ValueError("handoff preflight requires rotation progress")
    clusters = {}
    for cluster, voter in planned:
        clusters.setdefault(cluster, set()).add(voter)
    if (
        not isinstance(pins, dict)
        or pins.keys() != clusters.keys()
        or not isinstance(final, dict)
        or not final.keys() <= clusters.keys()
        or not pending_transitions.keys() <= clusters.keys() - final.keys()
        or (not progress and final.keys() != clusters.keys())
        or not observed.keys() <= planned.keys()
    ):
        raise ValueError("incomplete rolling recovery coverage")

    # Fleet reconciliation supplies the audited store index for the entire
    # rollout. The first restart must follow every voter audit, even for a
    # fixed membership or a cluster whose restart sequence has not yet begun.
    scopes = {member["scope_id"] for member in planned.values()}
    required = restart_keys(planned, key_index)
    live_snapshots = _catalog_restart_uses(key_index)
    key_index_sha256 = digest(key_index) if progress or record_steps else None
    scopes.update(use["scope_id"] for uses in key_index.values() for use in uses)
    if (
        not isinstance(audited_stores, dict)
        or audited_stores.keys() != planned.keys()
        or not scopes <= reports.keys()
    ):
        raise ValueError("incomplete fleet audit")
    audited = max(timestamp(reports[scope][1]["completed_at"]) for scope in scopes)
    if audited > now:
        raise ValueError("future fleet audit")
    retiring = RetirementTargets(targets)
    group_count = 0
    steps = {}
    for cluster, voters in clusters.items():
        pin = pins[cluster]
        if (
            not isinstance(pin, dict)
            or pin.keys()
            - {
                "membership_transitions",
                "membership_format",
                "placement",
                "nonvoting",
            }
            != {"membership_sha256", "order", "groups", "initial_processes", "keyrings"}
            or not isinstance(pin["membership_sha256"], str)
            or not re.fullmatch("[0-9a-f]{64}", pin["membership_sha256"])
            or string_set(pin["order"]) != voters
            or not isinstance(pin["groups"], dict)
            or not pin["groups"]
        ):
            raise ValueError("invalid rolling cluster plan")
        # Bind the process seen before each restart to the trusted roster.
        # A successor must be fresh even relative to pending voters.
        initial = pin["initial_processes"]
        if not isinstance(initial, dict) or initial.keys() != voters:
            raise ValueError("incomplete initial process inventory")
        seen = string_set(list(initial.values()))
        processes = initial.copy()
        process_digest = digest(processes)
        # A pinned ring describes the entire approved set, including KMS
        # versions and any shared keys. Check pending voters before advising
        # the first restart, not only when their receipts eventually arrive.
        rings = pin["keyrings"]
        if not isinstance(rings, dict) or rings.keys() != voters:
            raise ValueError("incomplete voter keyring coverage")
        for voter, ring in rings.items():
            approved = string_set(ring)
            used, unknown = retiring.application(approved)
            if used or unknown or not required[cluster, voter] <= approved:
                raise ValueError("invalid successor keyring for voter")
        stages = membership_schedule(pin, voters, cluster=cluster)
        raft = (raft_catalogs or {}).get(cluster, set())
        quepaxa = (quepaxa_catalogs or {}).get(cluster, set())
        if raft and quepaxa:
            raise ValueError("mixed live catalog backends")
        catalog = raft or quepaxa
        catalog_kind = "raft_catalog" if raft else "quepaxa_catalog"
        catalog_name = "Raft" if raft else "QuePaxa"
        catalog_nodes = []
        catalog_cut = 1
        catalog_after = None
        if catalog:
            if (
                pin.get("membership_format") != "catalog-groups-v1"
                or not catalog <= voters
            ):
                raise ValueError(
                    f"rolling {catalog_name} catalog requires its audited voter set"
                )
            for stage in (pin, *pin.get("membership_transitions", ())):
                group = stage["groups"].get(str(RAFT_CATALOG_GROUP))
                if (
                    not group
                    or "outgoing" in group
                    or string_set(group["voters"]) != catalog
                ):
                    raise ValueError(
                        f"rolling {catalog_name} catalog requires stable membership"
                    )
            catalog_nodes = [planned_node(planned[cluster, v]) for v in catalog]
            if None in catalog_nodes:
                raise ValueError(
                    f"{catalog_name} catalog requires numeric voter identities"
                )
            catalog_nodes.sort()
            generation = ""
            if quepaxa:
                if not catalog_generations or cluster not in catalog_generations:
                    raise ValueError("missing QuePaxa generation binding")
                generation = catalog_generations[cluster]
            # Empty restart prefixes still authorize the next outage. Reject
            # impossible observations before the operator stops a voter.
            catalog_observers(catalog_nodes, cluster, generation)
        anchors = {}
        for use in live_snapshots.get(cluster, ()):
            voter = use["voter"]
            if (
                voter not in quepaxa
                or use["catalog_node"] != planned_node(planned[cluster, voter])
                or use["catalog_voters"] != catalog_nodes
                or use["catalog_owner"]
                != catalog_snapshot_owner(cluster.encode().hex())
                or use["voter_generation"] != (generation or None)
            ):
                raise ValueError("QuePaxa snapshot differs from approved live catalog")
            for kind in ("snapshot", "cut"):
                index, prefix = use[f"{kind}_index"], use[f"{kind}_hash"]
                if anchors.setdefault(index, prefix) != prefix:
                    raise ValueError("conflicting QuePaxa catalog restart prefixes")
        # A compacted WAL can include committed decisions beyond its snapshot.
        # All live audits precede the first restart. Its quorum read must cover
        # the highest such decision, including its exact prefix at equality.
        previous_prefix = max(anchors.items(), default=None)
        live = {v: audited_stores[cluster, v] for v in voters}
        stage, groups = stages[0][0]
        group_count += len(pin["groups"])

        previous = None
        transitions = {}
        prior_views = None
        positions = None
        placement = pin.get("membership_format") == PLACEMENT_FORMAT
        data = _data_progress(pin, cluster, key_index)
        prior_mount = (
            mounted_checkpoints.prior(cluster, stages, pin["order"])
            if data and mounted_checkpoints is not None
            else None
        )
        completed_count = 0
        for voter in pin["order"]:
            if (cluster, voter) not in observed:
                if not progress:
                    raise ValueError("missing voter recovery")
                break
            handoff = stages.get(completed_count) if completed_count else None
            if handoff:
                prior = stage["membership_sha256"]
                prior_groups = stage["groups"]
                stage, groups = handoff[-1]
            completed_count += 1
            row = observed[cluster, voter]
            restart = row["restart"]
            if (
                not isinstance(restart, dict)
                or restart.keys()
                != ({"transition"} if handoff else set())
                | (
                    {"placement_before", "placement_during", "placement_after"}
                    if placement
                    else set()
                )
                | ({"data_checkpoints"} if data else set())
                | ({catalog_kind} if voter in catalog else set())
                | {
                    "before_process",
                    "after_process",
                    "processes_before_sha256",
                    "processes_after_sha256",
                    "membership_sha256",
                    "started_at",
                    "ready_before",
                    "ready_during",
                    "ready_after",
                    "available_keys",
                }
                or restart["membership_sha256"] != stage["membership_sha256"]
                or row.get("scope_id") != planned[cluster, voter]["scope_id"]
            ):
                raise ValueError("missing restart evidence or changed membership")
            ready_during = _require_rejoin(row, cluster, voter, voters, groups)
            if voter in quepaxa:
                previous_prefix = require_quepaxa_catalog_restart(
                    restart[catalog_kind],
                    cluster,
                    generation,
                    catalog_nodes,
                    planned_node(planned[cluster, voter]),
                    previous_prefix,
                )
            elif voter in raft:
                catalog_cut = require_raft_catalog_restart(
                    restart["raft_catalog"],
                    cluster,
                    catalog_nodes,
                    planned_node(planned[cluster, voter]),
                    catalog_cut,
                    catalog_after,
                )
                catalog_after = restart["raft_catalog"]["after"]
            started = timestamp(restart["started_at"])
            if handoff:
                transitions[voter], prior_views, positions = verify_handoff(
                    restart["transition"],
                    prior,
                    handoff,
                    processes,
                    previous,
                    now,
                    live,
                    rings,
                    prior_views=prior_views,
                    positions=positions,
                    prior_groups=prior_groups,
                    started=started,
                )
            if placement:
                restart_floor = check_placement_sample(
                    restart["placement_before"], stage, positions
                )
                positions = check_placement_sample(
                    restart["placement_after"], stage, restart_floor
                )
                check_restart_cut(
                    restart_floor,
                    restart["placement_during"],
                    positions,
                    stage,
                    voter,
                    ready=ready_during,
                )
            if data:
                if prior_mount and prior_mount[0] == completed_count - 1:
                    data.resume_mounted(*prior_mount[1:])
                    prior_mount = None
                data.restart(
                    restart["data_checkpoints"],
                    voter,
                    stage["placement"]["generations"],
                )
            successor = restart["after_process"]
            if (
                restart["before_process"] != initial[voter]
                or not isinstance(successor, str)
                or not successor.strip()
                or successor in seen
            ):
                raise ValueError("unexpected predecessor or reused voter process")
            seen.add(successor)
            # Readiness can recover after an unplanned peer restart. Require
            # the entire roster at both boundaries before advancing the cut.
            if restart["processes_before_sha256"] != process_digest:
                raise ValueError("process roster changed before voter restart")
            processes[voter] = successor
            process_digest = digest(processes)
            if restart["processes_after_sha256"] != process_digest:
                raise ValueError("process roster changed during voter restart")
            recovered = timestamp(row["recovered_at"])
            completed = timestamp(reports[row["scope_id"]][1]["completed_at"])
            if started < audited:
                raise ValueError("restart predates the fleet audit")
            if not completed <= started < recovered <= now or (
                previous is not None and started <= previous
            ):
                raise ValueError("stale, overlapping or out-of-order voter restart")
            previous = recovered
            available = string_set(restart["available_keys"])
            if available != set(rings[voter]):
                raise ValueError("observed voter keyring differs from approved keys")
            used, unknown = retiring.application(available)
            if (
                used
                or unknown
                or not set(planned[cluster, voter]["stores"].values()) <= available
            ):
                raise ValueError("incomplete successor-only recovery key set")

        if prior_mount and prior_mount[0] == completed_count:
            data.resume_mounted(*prior_mount[1:])
            prior_mount = None
        mounted_stage = stage
        if progress or record_steps:
            order = pin["order"]
            if any((cluster, v) in observed for v in order[completed_count:]):
                raise ValueError("recovery observations skip a planned voter")
            if cluster in pending_transitions:
                if not completed_count or completed_count not in stages:
                    raise ValueError("unexpected membership preflight")
                transitions[order[completed_count]], _, _ = verify_handoff(
                    pending_transitions[cluster],
                    stage["membership_sha256"],
                    stages[completed_count],
                    processes,
                    previous,
                    now,
                    live,
                    rings,
                    prior_views=prior_views,
                    positions=positions,
                    prior_groups=stage["groups"],
                )
                # The incoming roster serves only after a verified handoff.
                mounted_stage = stages[completed_count][-1][0]
            steps[cluster] = rotation_step(
                cluster,
                pin,
                planned,
                [digest(observed[cluster, v]) for v in order[:completed_count]],
                digest(final[cluster]) if cluster in final else None,
                processes=processes,
                transitions=transitions,
                required_keys=required,
                key_index_sha256=key_index_sha256,
            )
            if cluster not in final:
                if data and mounted_checkpoints is not None:
                    members = mounted_stage["placement"]["generations"]
                    if prior_mount:
                        raise ValueError(
                            "missing restart or final receipt for mounted checkpoint"
                        )
                    mounted_checkpoints.sample(cluster, key_index, members, data)
                continue

        result = final[cluster]
        if (
            not isinstance(result, dict)
            or result.keys()
            != ({"placement_reports"} if placement else set())
            | ({"data_checkpoints"} if data else set())
            | {
                "processes",
                "live_inputs",
                "membership_sha256",
                "rollout",
                "verified_at",
                "ready",
                "local_reads",
            }
            or result["processes"] != processes
            or result["membership_sha256"] != stage["membership_sha256"]
            or result["rollout"] != planned[cluster, pin["order"][0]]["rollout"]
            or not previous < timestamp(result["verified_at"]) <= now
            or string_set(result["ready"]) != voters
            or string_set(result["local_reads"]) != voters
        ):
            raise ValueError("incomplete or stale final cluster verification")
        if placement:
            check_placement_sample(result["placement_reports"], stage, positions)
        if data:
            members = stage["placement"]["generations"]
            data.sample(result["data_checkpoints"], members)
            if mounted_checkpoints is not None:
                if prior_mount:
                    data.resume_mounted(*prior_mount[1:])
                mounted_checkpoints.sample(cluster, key_index, members, data)
        check_live_inputs(result["live_inputs"], live, rings)
    summary = {"cluster_count": len(clusters), "group_count": group_count}
    if progress or record_steps:
        summary["steps"] = steps
    return summary
