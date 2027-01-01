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

"""Bounded primary-key rewrap of one stopped data voter. Never restart a host.

The spec names absolute paths for antfly, root, current, successor and plan
(the output of rewrap_stopped_voter), its plan_sha256, the numeric voter,
groups (the rolling roster), and before from capture_voters before shutdown.
Optional retained_keyring, auth_root or independent_auth_root/auth_keyring/
auth_profile have the stopped-voter CLI semantics. observer_dir is a separate
private directory. observer_secret is a private file with 32 random bytes,
pinned by observer_sha256. Use independent observation and checkpoint keys.

In the local recovery harness, use capture_voters(cluster, groups,
quepaxa_samples=_quepaxa_catalog_samples) and then, once the operator stops
the named process and approves the stopped plan, run encryption_operation.py
inside 'with serve_voter_observer(cluster, plan, quepaxa_samples=...)'.
Raft needs no quepaxa_samples. For cancelled QuePaxa owners, pass a
cancelled_authority callback to both readers to reload the terminal catalog
receipts for this voter. Private owners never count toward a live quorum.
A new nonce solicits a new live observation
before every write. Neither the plan nor a previous receipt grants admission.

Publication leaves the operation in retire with requires_cold_rejoin. Restart
only that voter with the approved successor, wait for read readiness and
advance the same operation again. Completion requires new observations on
both sides of a read-only check of the exact published envelopes. No phase
starts or stops a server, changes membership, or authorizes key destruction.
"""

import hashlib
import json
import re
import stat
import time
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path

import rewrap_stopped_voter

from . import operation_control, operations
from . import replica_roster as roster
from .authority import digest_pinned, pin_executable, pin_file, read_bytes
from .evidence import (
    canonical_json_sha256 as digest,
    data_root_id,
    unique_fields,
)
from .generations import current_generations
from .key_dependency import valid_nonempty_pin
from .envelope_rotation import keyring_ids
from .operations import Step, require
from .operation_observer import Observer, plan_digest
from .operation_observer import SAMPLE_NS as _SAMPLE_NS, mailbox as _mailbox  # noqa: F401
from .quepaxa import DataProgress, Shard, applied_checkpoint
from .quepaxa_journals import live_checkpoint
from .rolling import group_quorums
from .replica_directories import data_auth_path

_MAX_INPUT = 16 * 1024**2
_TAG = b"antfly/maintenance/voter-observation/v1/"
_OBSERVER = Observer(_TAG)
_sealed = _OBSERVER.seal
_open = _OBSERVER.open
_mac = _OBSERVER.mac
_receive = _OBSERVER.receive


def _id(number):
    return type(number) is int and 0 < number < 2**64


def _root(path):
    st = path.lstat()
    require(stat.S_ISDIR(st.st_mode), "expected a physical replica root")
    raw = read_bytes(pin_file(path / "root_identity.checkpoint"), limit=32)
    return dict(root_id=data_root_id(raw).hex(), device=st.st_dev, inode=st.st_ino)


def _processes(cluster, offline):
    processes = {}
    for node, process in zip(cluster.data_node_ids, cluster.data_procs, strict=True):
        require(
            _id(node)
            and _id(process.pid)
            and str(node) not in processes
            and (process.poll() is not None) == (node == offline),
            "incorrect stopped voter or unavailable survivor",
        )
        processes[str(node)] = process.pid
    catalog = {}
    for node, process in enumerate(cluster.metadata_procs, 1):
        require(
            process.poll() is None and _id(process.pid), "unavailable catalog voter"
        )
        catalog[str(node)] = process.pid
    require(
        len(set((*catalog.values(), *processes.values())))
        == len(catalog) + len(processes),
        "duplicate voter process",
    )
    return dict(data=processes, catalog=catalog)


def _live(stores, groups, roots, offline, backend):
    """Correlate catalog heartbeats with local process and root observations."""
    available = roots.keys() - {str(offline)}
    heartbeats = {}
    leaders = {}
    for store in stores:
        node = str(store["store_id"])
        if node not in available:
            continue
        generation = store.get("status_generation")
        reporter = store.get("reporter_incarnation")
        require(
            node not in heartbeats
            and store.get("live") is True
            and _id(generation)
            and type(reporter) in (str, int)
            and str(reporter).isdigit()
            and _id(int(reporter))
            and str(reporter) == str(int(reporter))
            and str(store.get("replica_root_incarnation"))
            == str(int.from_bytes(bytes.fromhex(roots[node]["root_id"]), "little")),
            "voter heartbeat does not match the live root",
        )
        heartbeats[node] = [str(reporter), generation]
        if backend == "raft":
            for row in store["group_statuses"]:
                group = str(row["group_id"])
                if group not in groups or node not in groups[group]["voters"]:
                    continue
                term = row["raft_term"]
                role = row["local_leader"]
                require(_id(term) and type(role) is bool, "missing Raft leadership")
                leader = leaders.setdefault(group, [term, None])
                require(
                    leader[0] == term and not (role and leader[1]), "mixed Raft leaders"
                )
                if role:
                    leader[1] = node
    require(heartbeats.keys() == available, "missing voter heartbeat")
    if backend == "raft":
        require(
            leaders.keys() == groups.keys() and all(v[1] for v in leaders.values()),
            "missing Raft leader",
        )
    return heartbeats, leaders


def capture_voters(
    cluster,
    groups,
    *,
    offline=None,
    quepaxa_samples=None,
    epochs=None,
    cancelled_authority=None,
    timeout=5,
):
    """Observe only via the recovery harness's enrolled, ordered clients and mounts."""
    backend = cluster.data_backend
    require(
        cluster.backend == backend and backend in ("raft", "quepaxa"),
        "unsupported replication backend",
    )
    processes = _processes(cluster, offline)
    group_quorums(dict(groups=groups), set(processes["data"]))
    roots = {}
    checkpoints = {}
    selections = {}
    if epochs is None:
        epochs = {group: 1 for group in groups} if backend == "quepaxa" else {}
    for node in cluster.data_node_ids:
        path = cluster._data_volume(node) / f"data-{node}-replicas"
        roots[str(node)] = _root(path)
        if backend == "quepaxa" and node != offline:
            rows = {}
            for group, config in groups.items():
                if str(node) in config["voters"]:
                    wal = path / Shard.wal_path(int(group), node, epochs[group])
                    rows[group] = live_checkpoint(
                        wal.parent, int(group), selections
                    ).hex()
            checkpoints[str(node)] = rows

    operation_control.check()
    cancelled = cancelled_authority() if cancelled_authority else None
    snapshots = cluster.metadata_snapshots(
        request_timeout_s=operation_control.request_timeout(timeout),
        annotate_names=False,
    )
    nodes = list(map(int, processes["catalog"]))
    require(
        len(snapshots) == len(nodes) and all(snapshots), "incomplete catalog sample"
    )
    incarnation = cluster.catalog_incarnation
    if cancelled is not None:
        require(
            backend == "quepaxa"
            and cancelled["cluster"] == incarnation
            and all(
                str(p["record"]["group_id"]) not in cancelled["owners"]
                for snap in snapshots
                for p in snap["placement_intents"]
            ),
            "cancelled owner has an active placement",
        )
    generation = cluster.voter_generation or ""
    placement, reports = roster.stable_catalog_sample(
        incarnation,
        groups,
        snapshots,
        backend=backend,
        offline=offline,
    )
    heartbeat, leaders = _live(snapshots[0]["stores"], groups, roots, offline, backend)
    for snapshot in snapshots[1:]:
        sample, election = _live(snapshot["stores"], groups, roots, offline, backend)
        require(election == leaders, "catalogs disagree on leadership")
        for node, (reporter, counter) in sample.items():
            require(heartbeat[node][0] == reporter, "mixed reporter incarnations")
            heartbeat[node][1] = min(heartbeat[node][1], counter)

    if backend == "raft":
        statuses = cluster.metadata_statuses(
            request_timeout_s=operation_control.request_timeout(timeout)
        )
        require(
            roster.raft_catalog_caught_up(statuses, nodes, incarnation, 1),
            "Raft catalog quorum unavailable",
        )
        row = statuses[0]
        leaders["catalog"] = [
            row["metadata_raft_term"],
            str(row["metadata_raft_leader_id"]),
        ]
        catalog = [r["metadata_raft_applied_index"] for r in statuses]
    else:
        require(callable(quepaxa_samples), "missing QuePaxa catalog observer")
        operation_control.check()
        catalog = list(
            roster.quepaxa_catalog_cut(
                quepaxa_samples(cluster, incarnation),
                nodes,
                incarnation,
                generation,
            )
        )
        operation_control.check()
        require(
            current_generations(selections.items()),
            "changed QuePaxa checkpoint generation during observation",
        )
    require(
        _processes(cluster, offline) == processes, "voter changed during observation"
    )
    return dict(
        cluster=incarnation,
        generation=generation,
        placement=placement,
        processes=processes,
        roots=roots,
        epochs=epochs,
        reports=reports,
        heartbeat=heartbeat,
        leaders=leaders,
        catalog=catalog,
        checkpoints=checkpoints,
        cancelled=cancelled,
        offline=offline,
    )


def serve_voter_observer(
    cluster, plan, *, quepaxa_samples=None, cancelled_authority=None
):
    """Answer fresh challenges locally using an existing recovery controller."""
    spec = deepcopy(plan["spec"])

    def capture(challenge):
        return capture_voters(
            cluster,
            spec["groups"],
            offline=None if challenge["phase"] == "retire" else spec["voter"],
            epochs=spec["before"]["epochs"],
            quepaxa_samples=quepaxa_samples,
            cancelled_authority=cancelled_authority,
            timeout=min(5, (challenge["deadline"] - time.monotonic_ns()) / 1e9),
        )

    return _OBSERVER.serve(plan, capture, seal=_sealed)


def _advance_leaders(old, new, *, allow_change):
    require(new.keys() == old.keys(), "changed leader roster")
    for group, (term, node) in new.items():
        require(
            _id(term)
            and ((allow_change and term > old[group][0]) or [term, node] == old[group]),
            "changed leader or stale term",
        )


_BATCH_SAMPLES = 6


@dataclass(frozen=True)
class _RecoveryBudget:
    cut: int
    observation: int
    pending: int
    per_sample: int

    def batch(self, requested, cut):
        if not requested or not self.per_sample:
            return requested
        free = self.pending - len(operations._json(cut["pending"]))
        # Sample on both sides of dispatch and before its journal rename,
        # before every write, at helper exit and through receipt publication.
        # Reserve room even if each observation advances the survivor cut.
        writes = free // self.per_sample - _BATCH_SAMPLES
        require(writes > 0, "await QuePaxa survivor catch-up before rewrap")
        return min(requested, writes)


def _recovery_budget(spec, description):
    """Reserve the largest settled cut before writing even the first envelope.

    Only the description, survivor roster and pending QuePaxa prefixes are
    variable size. Leave 8 KiB for the fixed cursor, counters, hashes, and
    three public receipts. Calls recheck actual cuts against this budget so
    a growing backlog of intermediate prefixes can only defer admission.
    """
    budget = operations.MAX_CHECKPOINT - len(operations._json(description)) - 8192
    voter, before = str(spec["voter"]), spec["before"]
    maximum = 2**64 - 1
    raft = before["placement"]["backend"] == "raft"
    largest = dict(
        heartbeat={
            peer: [reporter, maximum]
            for peer, (reporter, _) in before["heartbeat"].items()
            if peer != voter
        },
        leaders={g: [maximum, str(maximum)] for g in before["leaders"]},
        positions={},
        checkpoints={},
        pending={},
        catalog=([maximum] * len(before["catalog"]) if raft else [maximum, "f" * 64]),
    )
    for group, rows in before["reports"].items():
        for peer in rows.keys() - {voter}:
            if raft:
                largest["positions"].setdefault(group, {})[peer] = [maximum, maximum]
            else:
                # A settled snapshot cursor may grow from 92 to 132 bytes.
                largest["checkpoints"].setdefault(peer, {})[group] = "f" * 264
    # No peer may regress. At least the smallest index of each survivor
    # set falls outside the next open interval. Reserve an intermediate
    # witness for every other cursor and every possible group name.
    pending = budget - len(operations._json(largest))
    per_sample = 0
    if not raft:
        names = {group: [] for group in before["reports"]}
        pending -= len(operations._json(names))
        width = len(operations._json([maximum, "f" * 64])) + 1
        per_sample = sum(
            max(0, len(rows) - 2) * width for rows in before["reports"].values()
        )
    require(
        pending >= (_BATCH_SAMPLES + 1) * per_sample + (2 if per_sample else 0),
        "voter recovery exceeds checkpoint budget",
    )

    # The live rejoin response includes the returning voter. Stopped
    # observations fitting the mailbox alone do not establish this bound.
    full = dict(
        before,
        offline=spec["voter"] if len(voter) > 4 else None,
        leaders=largest["leaders"],
        catalog=largest["catalog"],
        processes=dict(
            before["processes"], data={**before["processes"]["data"], voter: maximum}
        ),
        heartbeat={**largest["heartbeat"], voter: [str(maximum), maximum]},
    )
    if raft:
        full["reports"] = {
            group: {
                peer: dict(
                    row, raft_applied_index=maximum, raft_membership_index=maximum
                )
                for peer, row in rows.items()
            }
            for group, rows in before["reports"].items()
        }
    else:
        full["checkpoints"] = {
            **largest["checkpoints"],
            voter: {group: "f" * 264 for group in before["reports"]},
        }
    observation = len(operations._json([["f" * 64, full], "f" * 64]))
    return _RecoveryBudget(budget, observation, pending, per_sample)


def _outage(spec, cut):
    """Replay the stable roster with only the signed mutable columns."""
    voter, before = str(spec["voter"]), spec["before"]
    reports = {}
    for group, rows in before["reports"].items():
        surviving = reports[group] = {k: dict(r) for k, r in rows.items() if k != voter}
        if cut["positions"]:
            for peer, row in surviving.items():
                row["raft_applied_index"], row["raft_membership_index"] = cut[
                    "positions"
                ][group][peer]
    return dict(
        before,
        offline=spec["voter"],
        reports=reports,
        **{k: cut[k] for k in ("heartbeat", "leaders", "catalog", "checkpoints")},
    )


def _admission(spec, sample, previous, *, first):
    """Accept a new election only on reacquisition. Never lower an observed cut."""
    before, groups = spec["before"], spec["groups"]
    voter = str(spec["voter"])
    require(
        isinstance(sample, dict)
        and sample.keys() == before.keys()
        and _id(sample["offline"])
        and sample["offline"] == spec["voter"]
        and all(
            digest(sample[k]) == digest(before[k])
            for k in (
                "cluster",
                "generation",
                "placement",
                "roots",
                "processes",
                "epochs",
                "cancelled",
            )
        ),
        "changed backend, placement, processes, stopped voter or roots",
    )
    survivors = before["roots"].keys() - {voter}
    require(sample["heartbeat"].keys() == survivors, "missing survivor")
    for node, (reporter, generation) in sample["heartbeat"].items():
        original = before["heartbeat"][node]
        require(
            _id(generation)
            and reporter == original[0]
            and generation > original[1]
            and generation >= previous["heartbeat"][node][1],
            "stale voter heartbeat",
        )
    stage = dict(groups=groups, placement=before["placement"])
    roster._placement_sample(sample["reports"], stage, None, offline=voter)
    members = stage["placement"]["generations"]
    catalog = sample["catalog"]
    prior = previous["catalog"]
    heads = sample["leaders"]
    _advance_leaders(previous["leaders"], heads, allow_change=first)
    reports = sample["reports"]
    positions = {}
    pending = {}
    if stage["placement"]["backend"] == "raft":
        require(
            not sample["checkpoints"]
            and heads["catalog"][1] in before["processes"]["catalog"]
            and len(catalog) == len(prior)
            and all(_id(n) and n >= p for n, p in zip(catalog, prior, strict=True)),
            "regressed Raft catalog cut",
        )
        for group, rows in reports.items():
            cut = max(
                row["raft_applied_index"] for row in before["reports"][group].values()
            )
            positions[group] = {
                node: [r["raft_applied_index"], r["raft_membership_index"]]
                for node, r in rows.items()
            }
            require(
                heads[group][1] in rows
                and all(
                    value
                    >= max(
                        cut,
                        previous.get("positions", {})
                        .get(group, {})
                        .get(node, (0, 0))[0],
                    )
                    for node, (value, _) in positions[group].items()
                ),
                "Raft survivor missed the cut",
            )
    else:
        require(
            not heads
            and len(catalog) == 2
            and _id(catalog[0])
            and re.fullmatch("[0-9a-f]{64}", catalog[1])
            and int(catalog[1], 16) != 0
            and (catalog[0] > prior[0] or catalog == prior),
            "stale or inconsistent QuePaxa catalog cut",
        )
        shards = {
            g: Shard(
                int(g),
                applied_checkpoint(
                    bytes.fromhex(before["checkpoints"][voter][g]), int(g)
                )[0],
                before["epochs"][g],
            )
            for g in groups
        }
        progress = DataProgress(shards)
        baseline = progress.sample(before["checkpoints"], members)
        if previous is not before:
            active = {group: rows.keys() - {voter} for group, rows in members.items()}
            progress.resume_mounted(
                previous["checkpoints"], active, previous["pending"]
            )
        during = progress.sample(sample["checkpoints"], members, offline=voter)
        pending = progress.prefixes.between(shards, during)
        require(
            progress.outage_cuts(baseline, during, voter, members) is not None,
            "QuePaxa survivor missed the cut",
        )
    return dict(
        heartbeat=sample["heartbeat"],
        leaders=heads,
        positions=positions,
        checkpoints=sample["checkpoints"],
        pending=pending,
        catalog=catalog,
    )


def verify_rejoin(groups, voter, before, during, after, *, previous=None, pending=None):
    """Verify the same stopped voter recovered every group on its original root."""
    node = str(voter)
    floor = _admission(
        dict(before=before, groups=groups, voter=voter), during, before, first=True
    )
    require(
        type(after) is dict
        and after.keys() == before.keys()
        and after["offline"] is None
        and after["heartbeat"].keys() == before["roots"].keys(),
        "missing rejoined voter sample",
    )
    expected = deepcopy(before["processes"])
    restarted = after["processes"]["data"][node]
    require(
        _id(restarted)
        and restarted != expected["data"][node]
        and after["heartbeat"][node][0] != before["heartbeat"][node][0],
        "voter has not rejoined with a new process",
    )
    expected["data"][node] = restarted
    processes = [*expected["data"].values(), *expected["catalog"].values()]
    require(
        digest(after["processes"]) == digest(expected)
        and len(set(processes)) == len(processes)
        and all(
            digest(after[key]) == digest(before[key])
            for key in (
                "cluster",
                "generation",
                "placement",
                "roots",
                "epochs",
                "cancelled",
            )
        )
        and all(
            _id(generation)
            and type(reporter) is str
            and reporter.isascii()
            and reporter.isdigit()
            and _id(int(reporter))
            and reporter == str(int(reporter))
            for reporter, generation in after["heartbeat"].values()
        )
        and all(
            after["heartbeat"][peer][0] == reporter
            and after["heartbeat"][peer][1] >= generation
            for peer, (reporter, generation) in floor["heartbeat"].items()
        ),
        "voter rejoined a different roster or stale survivor",
    )
    if previous is not None:
        require(
            digest(previous["processes"]) == digest(expected)
            and all(
                after["heartbeat"][peer][0] == reporter
                and after["heartbeat"][peer][1] >= generation
                for peer, (reporter, generation) in previous["heartbeat"].items()
            ),
            "rejoin process changed during verification",
        )
    anchor = previous if previous is not None else floor
    _advance_leaders(anchor["leaders"], after["leaders"], allow_change=previous is None)
    placement = before["placement"]
    stage = dict(groups=groups, placement=placement)
    prior = roster.check_placement_sample(before["reports"], stage)
    current = roster.check_placement_sample(after["reports"], stage, prior)
    roster.check_restart_cut(prior, during["reports"], current, stage, node)
    if previous is not None:
        sample = roster.check_placement_sample(previous["reports"], stage)
        roster.check_placement_sample(after["reports"], stage, sample)
    catalog = after["catalog"]
    if placement["backend"] == "raft":
        require(
            not after["checkpoints"]
            and after["leaders"]["catalog"][1] in expected["catalog"]
            and all(
                after["leaders"][group][1] in rows
                for group, rows in after["reports"].items()
            )
            and len(catalog) == len(anchor["catalog"])
            and all(
                _id(a) and a >= b
                for a, b in zip(catalog, anchor["catalog"], strict=True)
            ),
            "catalog regressed during rejoin",
        )
    else:
        require(
            len(catalog) == 2
            and _id(catalog[0])
            and type(catalog[1]) is str
            and re.fullmatch("[0-9a-f]{64}", catalog[1])
            and int(catalog[1], 16) != 0
            and (catalog == anchor["catalog"] or catalog[0] > anchor["catalog"][0]),
            "QuePaxa catalog regressed during rejoin",
        )
        shards = {
            g: Shard(
                int(g),
                applied_checkpoint(
                    bytes.fromhex(before["checkpoints"][node][g]), int(g)
                )[0],
                before["epochs"][g],
            )
            for g in groups
        }
        progress = DataProgress(shards)
        # Preserve commitments witnessed while faster peers advanced past a
        # slower replica. The terminal outage snapshot alone can omit them.
        if pending is not None:
            active = {
                group: rows.keys() - {node}
                for group, rows in placement["generations"].items()
            }
            witnesses = DataProgress(shards)
            witnesses.resume_mounted(during["checkpoints"], active, pending)
            progress.prefixes = witnesses.prefixes
        progress.restart(
            dict(
                before=before["checkpoints"],
                during=during["checkpoints"],
                after=(previous if previous is not None else after)["checkpoints"],
            ),
            node,
            placement["generations"],
        )
        if previous is not None:
            progress.sample(after["checkpoints"], placement["generations"])


class _Admission:
    def __init__(self, adapter, ctx, data):
        self.adapter = adapter
        self.ctx = ctx
        executable = pin_executable(adapter.spec["antfly"])
        identity = digest([[str(path), generation] for path, generation in executable])
        require(data.setdefault("binary", identity) == identity, "voter binary changed")
        self.pins = executable + tuple(
            pin
            for key in (
                "plan",
                "observer_secret",
                "current",
                "successor",
                "retained_keyring",
                "auth_keyring",
            )
            if key in adapter.spec
            for pin in pin_file(adapter.spec[key])
        )
        self.first = True
        self.floor = data.get("cut", adapter.spec["before"])
        self.sample = None
        self.expires_ns = 0
        self.data = data
        if ctx.phase == "retire":
            # Reconstruct the final stopped observation from the signed
            # publication turn. Immutable roster and root identity are
            # already committed by the plan.
            self.during = _outage(adapter.spec, self.floor)
            require(
                digest(self.during) == data["outage_sha256"],
                "rejoin differs from published outage cut",
            )
            self.pins += adapter.rejoin_pins(ctx)
        self.plan = plan_digest(adapter, ctx)

    def check(self):
        ctx, spec = self.ctx, self.adapter.spec
        self.expires_ns = 0
        deadline = min(int(ctx.deadline * 1e9), time.monotonic_ns() + _SAMPLE_NS)
        sample = _OBSERVER.sample(
            self.adapter,
            ctx,
            min(_MAX_INPUT, ctx.memory_bytes // 32),
            observe=self.adapter.observe,
            approved=self.plan,
            deadline=deadline,
        )
        if ctx.phase == "retire":
            verify_rejoin(
                spec["groups"],
                spec["voter"],
                spec["before"],
                self.during,
                sample,
                previous=self.sample,
                pending=self.floor["pending"],
            )
            if self.first:
                self.data["rejoined"] = dict(
                    stopped_cut_sha256=digest(self.during),
                    rejoin_sha256=digest(sample),
                    live_groups=len(spec["groups"]),
                )
        else:
            self.floor = _admission(spec, sample, self.floor, first=self.first)
            require(
                len(operations._json(self.floor)) <= self.adapter.budget.cut
                and digest(_outage(spec, self.floor)) == digest(sample),
                "voter recovery cut is too large or cannot be replayed",
            )
            self.data["cut"] = self.floor
            if ctx.phase == "publish":
                # Freeze the digest and its anti-regression floor together.
                # A fresh pre-replacement check may veto that exact cut.
                self.data["outage_sha256"] = digest(sample)
        self.sample = sample
        self.first = False
        require(
            _root(Path(spec["root"])) == spec["before"]["roots"][str(spec["voter"])]
            and current_generations(self.pins),
            "voter root or admission input changed",
        )
        ctx.check()
        self.expires_ns = deadline
        self.require_fresh()

    def require_fresh(self):
        if time.monotonic_ns() >= self.expires_ns:
            raise TimeoutError("expired voter observation")


def _prefix(entries, pending, progress):
    names = list(entries)
    count = len(names) - len(pending)
    require(
        count >= progress["files"]
        and pending == names[count:]
        and digest([[n, entries[n]] for n in names[: progress["files"]]])
        == progress["prefix"],
        "regressed or mixed voter rewrap receipts",
    )
    return count, digest([[n, entries[n]] for n in names[:count]])


class StoppedPlan:
    """Read and execute a pinned envelope plan under its caller's authority.

    Live callers certify admission against surviving voters. Detached callers
    certify a different physical copy and never receive a rejoin receipt.
    """

    def __init__(self, backend, spec, *, limit=None):
        self.backend = backend
        self.spec = spec
        raw = read_bytes(
            pin_file(spec["plan"]),
            limit=_MAX_INPUT if limit is None else min(limit, _MAX_INPUT),
        )
        self.size = len(raw)
        require(
            hashlib.sha256(raw).hexdigest() == spec["plan_sha256"],
            "unapproved voter plan",
        )
        plan = json.loads(raw, object_pairs_hook=unique_fields)
        self.root_id = plan["root_id"]
        self.groups = plan["groups"]
        require(
            type(plan["version"]) is int
            and plan["version"] == 2
            and plan["backend"] == backend
            and backend in ("raft", "quepaxa")
            and re.fullmatch("[0-9a-f]{32}", self.root_id)
            and int(self.root_id, 16)
            and type(self.groups) is list
            and self.groups
            and all(map(_id, self.groups))
            and self.groups == sorted(set(self.groups))
            and type(plan["stores"]) is dict
            and plan["stores"],
            "stopped plan differs from approved voter",
        )
        self.approved = plan
        self.total = len(plan["stores"])
        rings = {}
        dependencies = keyring_ids(plan["current"], rings) | keyring_ids(
            plan["successor"], rings
        )
        if "retained_keyring" in plan:
            dependencies |= keyring_ids(plan["retained_keyring"], rings, retained=True)
        if "independent_auth" in plan:
            dependencies |= keyring_ids(plan["independent_auth"]["keyring"], rings)
        self.dependencies = sorted(dependencies)

    def inspect(
        self, ctx, data, *, permit, extra=(), locked_root=None, before_rewrap=None
    ):
        """Reconcile a lost reply before admitting another bounded batch."""
        s = self.spec
        data.setdefault("files", 0)
        data.setdefault("prefix", digest([]))
        data.setdefault("batches", 0)
        batch = min(ctx.max_rows, 128)
        if ctx.dispatched():
            batch = min(batch, ctx.dispatch_rows)
        writing = ctx.phase == "execute"
        limit = batch if writing else 0

        def admit_batch(entries, pending):
            complete, _ = _prefix(entries, pending, data)
            delta = complete - data["files"]
            require(
                len(entries) == self.total
                and (
                    delta == 0
                    or (
                        delta <= batch
                        and ctx.dispatched()
                        and (writing or ctx.phase == "cancel")
                    )
                ),
                "unacknowledged voter progress outside claimed batch",
            )
            # A crash may have committed part or all of this batch. Return
            # that progress before authorizing another envelope.
            allowed = permit(0 if delta else min(len(pending), limit), pending)
            if allowed:
                ctx.before_dispatch(rows=allowed)
            return allowed

        arguments = [
            "--antfly",
            s["antfly"],
            "--root",
            s["root"],
            "--root-id",
            self.root_id,
            "--backend",
            self.backend,
            *[item for g in self.groups for item in ("--group", str(g))],
            "--current",
            s["current"],
            "--successor",
            s["successor"],
            "--plan",
            s["plan"],
            "--expect-plan-sha256",
            s["plan_sha256"],
            "--max-envelopes",
            str(limit),
            *extra,
        ]
        # Only the verifiers emit reports. An in-flight envelope writer
        # discards its output and keeps the lease until exit or deadline.
        with operation_control.offline(
            ctx, deadline=ctx.deadline, disposable_readers=True
        ):
            result = rewrap_stopped_voter.run(
                arguments,
                check_current=ctx.check,
                admit_batch=admit_batch,
                before_rewrap=before_rewrap,
                deadline=ctx.deadline,
                memory_bytes=ctx.memory_bytes,
                plan_limit=self.size,
                locked_root=locked_root,
            )
        files, prefix = _prefix(result["stores"], result["pending"], data)
        require(
            result["plan_sha256"] == s["plan_sha256"]
            and files <= data["files"] + batch
            and len(result["stores"]) == self.total,
            "invalid voter receipt",
        )
        if files > data["files"]:
            data["batches"] += 1
        data.update(files=files, prefix=prefix)
        receipt = dict(
            plan_sha256=s["plan_sha256"],
            envelopes_sha256=prefix,
            stores_sha256=digest(result["stores"]),
            directory_keys_sha256=digest(
                {name: row["sha256"] for name, row in result["stores"].items()}
            ),
            pending=self.total - files,
            files=files,
        )
        return receipt, result["stores"]


class VoterRewrapAdapter:
    """One authenticated batch per exclusive operation turn."""

    operation = "rewrap"

    def __init__(self, backend, spec, *, observe=None, limits=None):
        required = {
            "antfly",
            "root",
            "current",
            "successor",
            "plan",
            "plan_sha256",
            "groups",
            "voter",
            "before",
            "observer_dir",
            "observer_secret",
            "observer_sha256",
        }
        optional = {
            "auth_root",
            "independent_auth_root",
            "auth_profile",
            "auth_keyring",
            "retained_keyring",
        }
        require(
            backend in ("raft", "quepaxa")
            and type(spec) is dict
            and required <= spec.keys() <= required | optional
            and (spec.keys() & (optional - {"retained_keyring"}))
            in (
                set(),
                {"auth_root"},
                {"independent_auth_root", "auth_profile", "auth_keyring"},
            )
            and _id(spec["voter"]),
            "invalid voter rewrap spec",
        )
        self.backend = backend
        self.spec = spec = deepcopy(spec)
        self.authority_fingerprints = (spec["observer_sha256"],)
        self.observe = observe
        for field in spec.keys() - {
            "groups",
            "before",
            "voter",
            "observer_sha256",
            "plan_sha256",
            "auth_profile",
        }:
            require(
                type(spec[field]) is str and Path(spec[field]).is_absolute(),
                "expected an absolute rotation path",
            )
        if "auth_profile" in spec:
            profile = spec["auth_profile"]
            require(
                type(profile) is str
                and profile.strip()
                and not profile.startswith("-"),
                "invalid account recovery profile",
            )
        for field in ("root", "independent_auth_root", "auth_root"):
            if field in spec:
                root = Path(spec[field]).resolve(strict=True)
                require(
                    all(
                        not Path(spec[name]).resolve(strict=True).is_relative_to(root)
                        for name in ("observer_dir", "observer_secret")
                    ),
                    "keep observer files outside replicated storage",
                )
        self.extra = [
            s
            for field in sorted(spec.keys() & optional)
            for s in ("--" + field.replace("_", "-"), spec[field])
        ]
        before = spec["before"]
        groups = spec["groups"]
        voter = str(spec["voter"])
        placement = before["placement"]
        self.membership = roster.placement_digest(before["cluster"], groups, placement)
        require(
            placement["backend"] == backend
            and before["offline"] is None
            and before["roots"].keys()
            == before["processes"]["data"].keys()
            == before["heartbeat"].keys()
            and len({r["root_id"] for r in before["roots"].values()})
            == len(before["roots"])
            and all(
                voter in g["voters"] and "outgoing" not in g for g in groups.values()
            ),
            "incorrect voter roster, pre-stop state or backend",
        )
        catalog_nodes = sorted(map(int, before["processes"]["catalog"]))
        roster.catalog_observers(catalog_nodes, before["cluster"], before["generation"])
        stage = dict(groups=groups, placement=placement)
        group_quorums(stage, set(before["roots"]))
        roster.check_placement_sample(before["reports"], stage)
        if backend == "raft":
            require(
                before["leaders"].keys() == groups.keys() | {"catalog"}
                and not before["epochs"]
                and not before["checkpoints"]
                and len(before["catalog"]) == len(catalog_nodes)
                and all(map(_id, before["catalog"])),
                "invalid pre-stop Raft authority",
            )
        else:
            require(
                not before["leaders"]
                and before["epochs"].keys() == groups.keys()
                and len(before["catalog"]) == 2
                and _id(before["catalog"][0])
                and re.fullmatch("[0-9a-f]{64}", before["catalog"][1]),
                "invalid pre-stop QuePaxa authority",
            )
        self.root_id = before["roots"][voter]["root_id"]
        private = before["cancelled"]
        if private is not None:
            require(
                backend == "quepaxa"
                and private["cluster"] == before["cluster"]
                and _id(private["voter"])
                and private["voter"] == spec["voter"]
                and _id(private["revision"])
                and all(
                    valid_nonempty_pin(private[k])
                    for k in ("plan_blake3", "cohort_blake3", "projection_sha256")
                )
                and private["owners"]
                and private["owners"].keys().isdisjoint(groups)
                and all(
                    re.fullmatch("[1-9][0-9]{0,18}", group)
                    and int(group) < 2**63
                    and valid_nonempty_pin(receipt)
                    for group, receipt in private["owners"].items()
                ),
                "invalid terminal QuePaxa owners",
            )
        self.groups = sorted(
            map(int, groups.keys() | (private["owners"].keys() if private else set()))
        )
        # The CLI constructs the adapter before describing the operation.
        # Bound the pinned plan before reading or decoding its store list.
        limit = None if limits is None else self._plan_limit(**limits)
        self.stopped = StoppedPlan(backend, spec, limit=limit)
        require(
            self.stopped.root_id == self.root_id and self.stopped.groups == self.groups,
            "stopped plan differs from approved voter",
        )
        self.budget = _recovery_budget(spec, self.describe())

    def describe(self):
        s = self.spec
        return dict(
            scope=f"{self.backend}/{s['before']['cluster']}/data/{s['voter']}/{self.root_id}",
            dependencies=self.stopped.dependencies,
            prerequisites=[
                "exclusive stopped data root",
                "fresh catalog and survivor quorum",
                "approved predecessor inventory",
                "retain both keyrings through rejoin",
            ],
            estimated=dict(
                files=self.stopped.total,
                groups=len(self.groups),
                plan_bytes=self.stopped.size,
            ),
        )

    @staticmethod
    def _plan_limit(*, max_bytes, memory_bytes, **_):
        require(_id(max_bytes) and _id(memory_bytes), "invalid voter inventory limit")
        return min(max_bytes, memory_bytes // 32)

    def check_limits(self, *, max_bytes, memory_bytes, **_):
        require(
            self.stopped.size
            <= self._plan_limit(max_bytes=max_bytes, memory_bytes=memory_bytes)
            and self.budget.observation <= min(_MAX_INPUT, memory_bytes // 32),
            "voter inventory exceeds budget",
        )

    @contextmanager
    def admit(self, ctx, data):
        self.check_limits(max_bytes=ctx.max_bytes, memory_bytes=ctx.memory_bytes)
        self._guard = _Admission(self, ctx, data)
        try:
            yield self._guard
        finally:
            self._guard = None

    def _rejoin_inputs(self):
        """Yield every immutable control needed after the cold restart."""
        spec, plan = self.spec, self.stopped.approved
        root = Path(spec["root"])
        yield Path(spec["plan"]), spec["plan_sha256"], None
        for role in ("current", "successor", "retained_keyring"):
            if role in plan:
                yield Path(spec[role]), plan[role]["sha256"], None
        for name in plan["stores"]:
            if name == "auth":
                member = (
                    Path(spec["auth_root"])
                    if "auth_root" in spec
                    else data_auth_path(root)
                )
                require(member is not None, "missing live auth mount")
            else:
                member = root / name
                require(
                    member.is_relative_to(root) and ".." not in member.parts,
                    "invalid live voter member",
                )
            yield member / "directory.key", None, name
            yield member / "wal.protection", plan["storage_modes"][name]["sha256"], None
        if "independent_auth" in plan:
            auth = plan["independent_auth"]
            member = Path(spec["independent_auth_root"])
            yield Path(spec["auth_keyring"]), auth["keyring"]["sha256"], None
            yield member / "directory.key", auth["receipt"]["sha256"], None
            yield member / "wal.protection", auth["wal_protection"], None

    @staticmethod
    def _pin_control(path):
        require(
            path.resolve(strict=True) == path and path.lstat().st_nlink == 1,
            "unexpected voter input",
        )
        return pin_file(path)

    def _check_rejoin_budget(self, ctx, pending):
        # The approved local keyring provider wraps a fixed-size payload. The
        # only envelope field whose size can change is the UTF-8 wrapping ID.
        growth = len(self.stopped.approved["successor"]["id"].encode()) - len(
            self.stopped.approved["current"]["id"].encode()
        )
        left = ctx.max_bytes - max(0, growth) * len(pending)
        for path, _, _ in self._rejoin_inputs():
            left -= self._pin_control(path)[-1][1][2]
            require(left >= 0, "rejoin verification exceeds input budget")

    def rejoin_pins(self, ctx):
        """Recheck immutable controls only. Never request the live writer lease."""
        pins = []
        left = ctx.max_bytes
        controls = {}
        for path, expected, envelope in self._rejoin_inputs():
            ctx.check()
            control = self._pin_control(path)
            left -= control[-1][1][2]
            require(left >= 0, "rejoin verification exceeds input budget")
            pins.extend(control)
            observed = digest_pinned(control, deadline=ctx.deadline)
            if envelope is None:
                require(observed == expected, "voter input changed after publication")
            else:
                controls[envelope] = observed
        require(
            digest(controls) == ctx.evidence["publish"]["directory_keys_sha256"],
            "voter did not rejoin with the published envelopes",
        )
        return tuple(pins)

    def _inspect(self, ctx, data):
        def permit(limit, pending):
            if ctx.phase in ("validate", "execute"):
                self._check_rejoin_budget(ctx, pending)
            return self.budget.batch(limit, data["cut"])

        receipt, _ = self.stopped.inspect(
            ctx,
            data,
            permit=permit,
            extra=self.extra,
            before_rewrap=self._guard.require_fresh,
        )
        return dict(receipt, placement_sha256=self.membership, voter=self.spec["voter"])

    def validate(self, ctx, data):
        self._inspect(ctx, data)
        return Step(data)

    prepare = validate

    def execute(self, ctx, data):
        receipt = self._inspect(ctx, data)
        return Step(data, done=not receipt["pending"])

    def verify(self, ctx, data):
        receipt = self._inspect(ctx, data)
        require(not receipt["pending"], "unfinished voter rewrap")
        return Step(data, evidence=dict(receipt, requires_cold_rejoin=True))

    def publish(self, ctx, data):
        receipt = dict(self._inspect(ctx, data), requires_cold_rejoin=True)
        require(
            receipt == ctx.evidence["verify"] and not receipt["pending"],
            "voter differs from verified envelopes",
        )
        return Step(data, evidence=receipt)

    def retire(self, ctx, data):
        # The operator has restarted this voter. Admission reopens only
        # immutable controls and requires independent live progress.
        receipt = ctx.evidence["publish"]
        require(
            receipt == ctx.evidence["verify"]
            and receipt["requires_cold_rejoin"] is True
            and receipt["pending"] == 0
            and receipt["files"] == self.stopped.total == data["files"]
            and receipt["envelopes_sha256"] == data["prefix"]
            and receipt["plan_sha256"] == self.spec["plan_sha256"]
            and receipt["placement_sha256"] == self.membership
            and receipt["voter"] == self.spec["voter"],
            "rejoin lacks a complete verified rotation",
        )
        return Step(
            data,
            evidence=dict(
                receipt,
                **data["rejoined"],
                keys_destroyed=False,
                requires_cold_rejoin=False,
                requires_fleet_reconciliation=True,
            ),
        )

    def cancel(self, ctx, data):
        receipt = self._inspect(ctx, data)
        return Step(
            data,
            evidence=dict(**receipt, keys_destroyed=False, retain_both_keyrings=True),
        )
