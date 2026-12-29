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

"""Recover an activated write after losing an unresolved participant's leader."""

import json
import os
import re
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
import test_backup_restore as backup
import test_hourly_split as split
from helpers import wait_until
from test_hourly_failover import activation_errors, hourly_fixture
from test_hourly_statement import (
    recovery_evidence,
    fresh_roster,
    cluster_terminal_events,
    admission_wait_counts,
    failure_category,
    histogram_errors,
    print_admission_failure,
    slow_operation_summary,
)

owner_link_fault = split.owner_link_fault
split_cluster = split.split_cluster
debt_cluster = split.debt_cluster
three_by_three_backup_cluster = backup.three_by_three_backup_cluster


def participant_read(response, shards, cluster, node, *, mode="published"):
    # Diagnose the original failure before teardown discards the logs.
    # Never print the response body.
    try:
        return fresh_roster(response, shards, mode=mode)
    except AssertionError:
        report_participant_failure(response, cluster, node)
        raise


def published_operations(fault):
    with fault.lock:
        return {
            label: fault.owner_timings.get("retained-read:" + label, (0,))[0]
            for label in (
                "admit",
                "ranked_fence",
                "ranked_pin:local",
                "ranked_temporal",
            )
        }


def require_published_operations(before, after, groups):
    delta = {label: after[label] - n for label, n in before.items()}
    # A frontend hosting no participants has to reach every pinned owner.
    # Count actual owner operations, independently of the public mode label.
    assert delta["admit"] == delta["ranked_fence"] == 0, delta
    assert delta["ranked_pin:local"] >= groups, delta
    assert delta["ranked_temporal"] >= groups, delta


def test_published_operations_exclude_preexisting_evidence():
    before = dict.fromkeys(
        ("admit", "ranked_fence", "ranked_pin:local", "ranked_temporal"), 12
    )
    after = dict(before, **{"ranked_pin:local": 14, "ranked_temporal": 14})
    require_published_operations(before, after, 2)
    for key in after:
        wrong = dict(after)
        wrong[key] = 13
        with pytest.raises(AssertionError):
            require_published_operations(before, wrong, 2)


def require_indexed_seed(response, cluster):
    # A pending decision is durable but does not satisfy the indexed barrier.
    # Do not retry a replacement or proceed to fault injection in that state.
    if response.status_code in (200, 201):
        try:
            payload = response.json()
        except (ValueError, RecursionError):
            payload = None
        if isinstance(payload, dict) and payload.get("status") == "committed":
            return
    report_participant_failure(response, cluster, 0, seed=True)
    pytest.fail(f"full_index seed unconfirmed (HTTP {response.status_code})")


def report_participant_failure(response, cluster, node, *, seed=False):
    try:
        free = shutil.disk_usage(cluster.data_log_paths[node].parent).free
    except OSError:
        free = None
    print(
        "indexed seed failed" if seed else "participant read failed",
        {
            "http": response.status_code,
            "category": failure_category(response),
            "node": node,
            "elapsed_ms": int(response.elapsed.total_seconds() * 1000),
            "free_bytes": free,
            "admission": activation_errors(cluster),
        },
        flush=True,
    )
    report_recovery_work(cluster)


def replica_coverage(snapshot, groups):
    for store in snapshot.get("stores", []):
        for status in store.get("runtime_statuses", []):
            group = int(status["group_id"])
            if group not in groups:
                continue
            indexes = {}
            for index in status.get("indexes", []):
                if index.get("name") in ("counts", "replacement_counts"):
                    if index["name"] in indexes:
                        # Two generation reports cannot prove which one serves.
                        indexes[index["name"]] = {}
                        continue
                    indexes[index["name"]] = {
                        key: value
                        for key, value in index.items()
                        if isinstance(value, (int, bool))
                        and (
                            key.startswith(("index_repair_", "replay_"))
                            or key in ("doc_count", "backfill_active", "complete")
                        )
                    }
            yield (int(store["node_id"]), group), indexes


def report_replica_coverage(cluster, groups):
    for snapshot in cluster.metadata_snapshots():
        if snapshot:
            for owner, indexes in replica_coverage(snapshot, groups):
                print("replica histogram coverage", owner, indexes, flush=True)
            return
    print("replica histogram coverage unavailable", flush=True)


def replacements_ready(snapshot, voters, floors):
    # Different frontends can read the same owner. Check every voter in
    # one observation. Replay can reach its target on an empty namespace
    # while the serving replacement is still being built.
    expected = {(node, group) for group, nodes in voters.items() for node in nodes}
    seen = set()
    if (
        not expected
        or floors.keys() != voters.keys()
        or any(not nodes for nodes in voters.values())
        or any(type(floor) is not int or floor < 0 for floor in floors.values())
    ):
        return False
    for key, entries in replica_coverage(snapshot, voters):
        if key not in expected:
            continue
        if key in seen or entries.keys() != {"replacement_counts"}:
            return False
        seen.add(key)
        state = entries["replacement_counts"]
        applied = state.get("replay_applied_sequence")
        if (
            state.get("backfill_active") is not False
            or state.get("replay_catch_up_required") is not False
            or state.get("complete", True) is not True
            or type(applied) is not int
            or type(state.get("replay_target_sequence")) is not int
            or applied < floors[key[1]]
            or applied != state.get("replay_target_sequence")
        ):
            return False
    return seen == expected


def test_replacement_requires_all_voters_and_their_own_statement_floor():
    def store(node, group, sequence, **changes):
        index = dict(
            name="replacement_counts",
            backfill_active=False,
            replay_catch_up_required=False,
            replay_applied_sequence=sequence,
            replay_target_sequence=sequence,
        )
        index.update(changes)
        return dict(
            node_id=node, runtime_statuses=[dict(group_id=group, indexes=[index])]
        )

    def ready(*extra):
        return replacements_ready(
            dict(stores=[store(4, 31, 2), store(5, 42, 8), *extra]),
            {31: {4}, 42: {5, 6}},
            {31: 2, 42: 8},
        )

    assert ready(store(6, 42, 8))
    assert not ready()
    assert not ready(store(5, 42, 8))
    assert not ready(store(6, 42, 8, name="counts"))
    assert not ready(store(6, 42, 8, backfill_active=True))
    assert not ready(store(6, 42, 7))
    assert not ready(store(6, 42, 8, replay_target_sequence=9))
    assert not ready(store(6, 42, 8, replay_catch_up_required=True))
    assert not ready(store(6, 42, 8, complete=False))
    duplicate = store(6, 42, 8)
    duplicate["runtime_statuses"][0]["indexes"] *= 2
    assert not ready(duplicate)
    one = dict(stores=[store(6, 42, 1, replay_target_sequence=True)])
    assert not replacements_ready(one, {42: {6}}, {42: 1})
    one = dict(stores=[store(6, 42, 1)])
    assert not replacements_ready(one, {42: {6}}, {42: True})
    assert not replacements_ready(one, {42: {6}, 43: set()}, {42: 1, 43: 1})


def report_recovery_work(cluster):
    for index, path in enumerate(cluster.data_log_paths):
        try:
            with path.open("rb") as stream:
                stream.seek(max(0, path.stat().st_size - 65536))
                tail = stream.read(65536).decode(errors="replace")
        except OSError:
            print("participant log unavailable", index, flush=True)
            continue
        events = tail.splitlines()
        timings = slow_operation_summary(events, pair_commit=True)
        if timings:
            print("participant slow operations", index, timings, flush=True)
        work = recovery_evidence(events)
        if work:
            print("participant recovery work", index, work, flush=True)
        waits = admission_wait_counts(events)
        if waits:
            print("participant wait counts", index, dict(waits), flush=True)
        print_admission_failure(tail)


def test_pending_indexed_seed_preserves_delivery_evidence(tmp_path, capsys):
    from types import SimpleNamespace

    path = tmp_path / "owner.log"
    path.write_text(
        "transaction resolution failed group_id=19011 sync_level=full_index status=committed "
        "err=CatalogRoutingSnapshotTimeout mapped=DeadlineExceeded\n"
        "transaction resolution failed group_id=19011 sync_level=write status=committed "
        "err=RaftBatchWriteOutcomeUnknown mapped=RaftBatchWriteOutcomeUnknown\n"
        '{"event":"slow_operation","operation":"transaction_commit",'
        '"wall_ns":600,"commit":{"delivery_projection_ns":513},'
        '"body":"private-body"}\n'
    )
    cluster = SimpleNamespace(data_log_paths=[path], metadata_log_paths=[])
    reply = requests.Response()
    reply.status_code = 202
    reply._content = b'{"status":"committed_pending","detail":"private-body"}'
    with pytest.raises(pytest.fail.Exception, match="full_index seed unconfirmed"):
        require_indexed_seed(reply, cluster)
    output = capsys.readouterr().out
    assert "indexed seed failed" in output
    assert "commit_delivery_projection_ns': 513" in output
    assert "resolution_CatalogRoutingSnapshotTimeout" in output
    assert "resolution_outcome_unknown" in output
    assert "group_id=19011" not in output
    assert "private-body" not in output
    reply.status_code = 201
    reply._content = b'{"status":"committed"}'
    require_indexed_seed(reply, cluster)


def test_participant_timeout_preserves_diagnostics(tmp_path, capsys):
    from types import SimpleNamespace

    path = tmp_path / "owner.log"
    path.write_text(
        "public table query read failed err=Timeout private-body\n"
        "statement_recovery phase=committed stage=read_retire error=ReadUnavailable\n"
    )
    cluster = SimpleNamespace(
        data_log_paths=[path, tmp_path / "missing"], metadata_log_paths=[]
    )
    reply = requests.Response()
    reply.status_code = 504
    reply._content = b"request deadline exceeded"
    with pytest.raises(AssertionError, match="activation HTTP error"):
        participant_read(reply, 2, cluster, 0)
    output = capsys.readouterr().out
    for expected in (
        "participant log unavailable 1",
        "504",
        "deadline_exceeded",
        "Timeout",
        "recovery_stage_read_retire",
    ):
        assert expected in output
    assert "private-body" not in output
    assert "request deadline exceeded" not in output


class ParticipantGate(split.DebtGate):
    def __init__(self, cluster, fault, table):
        self.blocked_resolutions = set()
        # No split source is exempt. Hold every non-coordinator resolution.
        super().__init__(cluster, fault, table, source=None)

    def block(self, index, body):
        if not self.block_original(index, body):
            return False
        with self.lock:
            self.blocked_resolutions.add(self.fault.transaction_identity(body))
        return True

    def seed_retired(self):
        # Topology changes can abort earlier attempts. Every decision
        # must retire before we inject loss into the next transaction.
        events = self.terminals()
        commits = {key for key, phase in events if phase == b"commit"}
        aborts = {key for key, phase in events if phase == b"abort"}
        retired = {key for key, phase in events if phase == b"retire"}
        return len(commits) == 1 and retired == commits | aborts

    def missing_commit(self, voters):
        applied = set()
        for node_id, log in zip(
            self.cluster.data_node_ids, self.cluster.data_log_paths, strict=True
        ):
            if node_id in voters and (self.debt, b"commit") in cluster_terminal_events(
                [log]
            ):
                applied.add(node_id)
        return voters - applied

    def participant(self):
        with self.fault.lock:
            (decision,) = self.fault.committed_decisions
            coordinator = self.fault.transaction_coordinators[decision]
        with self.lock:
            assert {txn for txn, _ in self.blocked_resolutions} == {decision}
            groups = {group for _, group in self.blocked_resolutions}
            assert coordinator not in groups
            return min(map(int, groups))


def handoff_stages(paths, group):
    # A failed enqueue and a missed reply after enqueue may both be HTTP 503.
    # This fixture submits one proposal. Its indexed seed has no handoff.
    pattern = re.compile(
        r"statement_handoff side=(owner|coordinator) "
        r"stage=(observation|validation|enqueue|receipt|submit) group=(\d+) "
        r"(?:elapsed_ns=(\d{1,20}) )?cause=([A-Za-z0-9_]{1,80})\s*$",
        re.MULTILINE,
    )
    for node, path in enumerate(paths):
        try:
            with path.open("rb") as stream:
                stream.seek(max(0, path.stat().st_size - 65536))
                tail = stream.read(65536).decode(errors="replace")
        except OSError:
            continue
        for match in pattern.finditer(tail):
            side, stage, target, elapsed, cause = match.groups()
            if target == group:
                yield dict(
                    node=node,
                    side=side,
                    stage=stage,
                    elapsed_ns=int(elapsed) if elapsed else None,
                    cause=cause,
                )


def handoff_evidence(fault, frontend, voters, dropped, paths=()):
    # drop_reply is called only after a 2xx response. Correlate the actual
    # wire attempt with the current decision, excluding the indexed seed.
    # Reuse the proxy's bounded, redacted evidence without adding RPCs.
    result = {"frontend": frontend - 4, "dropped": list(dropped)}
    with fault.lock:
        if len(fault.committed_decisions) != 1:
            return dict(result, phase="decision_unconfirmed")
        (decision,) = fault.committed_decisions
        group = fault.transaction_coordinators[decision]
    trace = fault.resolution_evidence
    with trace.lock:
        txn = trace.alias("txn", json.loads(decision))
        coordinator = trace.alias("group", group)
    if txn is None or coordinator is None:
        return dict(result, phase="identity_unavailable")
    peers = sorted(node - 4 for node in voters.get(int(group), ()))
    rows = [row for row in trace.snapshot() if row["txn"] == txn]
    handoffs = [row for row in rows if row.get("probe") == "handoff"]
    result.update(
        txn=txn,
        coordinator=coordinator,
        coordinator_peers=peers,
        resolutions=[row for row in rows if row["op"] == "txn-resolve"][:4],
        observations=[row for row in rows if row.get("probe") == "participant"][-4:],
        handoffs=handoffs[:4],
        requests=len(handoffs),
        stages=list(handoff_stages(paths, group))[-6:],
    )
    if not handoffs:
        return dict(result, phase="handoff_unobserved")
    if len(handoffs) != 1:
        return dict(result, phase="handoff_redispatched")
    (event,) = handoffs
    if event["group"] != coordinator or event["owner"] not in peers:
        return dict(result, phase="wrong_coordinator")
    # Rejection and a lost reply are different observations. A 503 does
    # not by itself establish whether a recovery job was enqueued.
    if "owner_http" not in event:
        return dict(result, phase="no_owner_response")
    if event["owner_http"] != 200:
        return dict(result, phase="owner_non_200")
    if dropped != [event["owner"]] or event["transport"] != "reply_dropped":
        return dict(result, phase="receipt_not_dropped")
    return dict(result, phase="receipt_dropped")


def test_handoff_evidence_separates_owner_failure_from_lost_receipt(tmp_path):
    fault = split.recovery.OwnerLinkFault("transaction_resolve")
    trace = fault.resolution_evidence
    decision = "a" * 32
    fault.committed_decisions.add(json.dumps(decision))
    fault.transaction_coordinators[json.dumps(decision)] = "73"
    voters = {73: {5, 6, 8}, 81: {4, 7, 10}}
    path = "/internal/v1/groups/73/tables/private/txn-status"
    headers = {"X-Antfly-Statement-Participant": "handoff-1"}

    def request(txn, peer=1):
        body = {"coordinator": {"participant_id_hex": list(txn.encode())}}
        return trace.begin(peer, path, headers, body)

    request("b" * 32)
    assert handoff_evidence(fault, 9, voters, [])["phase"] == "handoff_unobserved"
    event = request(decision)
    assert handoff_evidence(fault, 9, voters, [])["phase"] == "no_owner_response"
    reply = requests.Response()
    reply.status_code = 503
    reply._content = b"decision delivery unavailable"
    trace.mark(event, "reply_sent", reply)
    log = tmp_path / "owner.log"
    log.write_text(
        "statement_handoff side=owner stage=enqueue group=73 elapsed_ns=100 cause=TimelineHintActive\n"
        "statement_handoff side=owner stage=receipt group=81 cause=Timeout\n"
        "statement_handoff side=coordinator stage=submit group=73 cause=Timeout private\n"
    )
    evidence = handoff_evidence(fault, 9, voters, [], [log])
    assert evidence["phase"] == "owner_non_200" and evidence["requests"] == 1
    (failed,) = evidence["stages"]
    assert failed["stage"] == "enqueue" and failed["cause"] == "TimelineHintActive"
    assert failed["elapsed_ns"] == 100
    assert evidence["handoffs"][0]["cause"] == "delivery_unavailable"
    assert "private" not in repr(evidence) and decision not in repr(evidence)
    request(decision)
    assert handoff_evidence(fault, 9, voters, [1])["phase"] == "handoff_redispatched"

    for peer, phase in ((0, "wrong_coordinator"), (1, "receipt_dropped")):
        trace = fault.resolution_evidence = split.recovery.ResolutionEvidence()
        event = request(decision, peer)
        trace.mark(event, "reply_dropped", owner_http=200)
        assert handoff_evidence(fault, 9, voters, [peer])["phase"] == phase


def test_disjoint_commit_requires_current_decision_on_each_coordinator_voter(tmp_path):
    from types import SimpleNamespace

    paths = [tmp_path / str(i) for i in (8, 5, 9)]
    gate = ParticipantGate.__new__(ParticipantGate)
    gate.cluster = SimpleNamespace(data_node_ids=[8, 5, 9], data_log_paths=paths)
    gate.debt = b"b" * 32
    marker = b"statement_terminal id=" + gate.debt + b" event=commit\n"
    paths[0].write_bytes(marker)
    paths[1].write_bytes(marker)
    paths[2].write_bytes(marker.replace(gate.debt, b"a" * 32))
    assert gate.missing_commit({5, 9}) == {9}
    paths[2].write_bytes(marker)
    assert not gate.missing_commit({5, 9})


def test_seed_retirement_tracks_aborted_attempts(tmp_path):
    from types import SimpleNamespace

    log = tmp_path / "owner.log"
    gate = ParticipantGate.__new__(ParticipantGate)
    gate.cluster = SimpleNamespace(data_log_paths=[log])

    def record(tag, event):
        with log.open("a") as out:
            print(f"statement_terminal id={tag * 32} event={event}", file=out)

    record("a", "abort")
    record("b", "commit")
    record("b", "retire")
    assert not gate.seed_retired()
    record("a", "retire")
    assert gate.seed_retired()
    record("c", "retire")
    assert not gate.seed_retired()
    record("c", "commit")
    assert not gate.seed_retired()
    record("a", "commit")
    with pytest.raises(AssertionError):
        gate.seed_retired()


@pytest.fixture
def cross_table_hold(owner_link_fault, tmp_path, monkeypatch):
    # Both the original processes and cold replacements inherit this barrier.
    owner_link_fault.heal()
    marker = tmp_path / "hold-cross-table-recovery"
    monkeypatch.setenv("ANTFLY_HOURLY_RETIREMENT", "1")
    monkeypatch.setenv("ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY", str(marker))
    return marker


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
def test_cross_table_batch_survives_coordinator_loss(
    request, owner_link_fault, cross_table_hold
):
    exercise_cross_table_loss(
        request.getfixturevalue("debt_cluster"), owner_link_fault, cross_table_hold
    )


@pytest.mark.skipif(
    os.getenv("ANTFLY_E2E_QUEPAXA") != "1"
    or not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated QuePaxa qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [{"backend": "quepaxa", "data_voters": 7}],
    indirect=True,
)
def test_quepaxa_cross_table_batch_survives_coordinator_loss(
    cross_table_hold, owner_link_fault, three_by_three_backup_cluster
):
    assert three_by_three_backup_cluster.data_backend == "quepaxa"
    exercise_cross_table_loss(
        three_by_three_backup_cluster, owner_link_fault, cross_table_hold, disjoint=True
    )


def exercise_cross_table_loss(cluster, owner_link_fault, marker, *, disjoint=False):
    from test_pinned_joins import PAIRS, orders, sellers

    left = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", left)
    right = left + "_sellers"
    assert cluster.host == "127.0.0.1"
    tables = {}
    with requests.Session() as session:
        for table in (left, right):
            backup._create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": 1}
            )
            topology = wait_until(
                lambda name=table: cluster.fully_replicated_topology(
                    name, shard_count=1, replica_count=3
                ),
                timeout_s=90,
            )
            assert topology, activation_errors(cluster)
            (group,) = topology[1]
            tables[group] = table
    groups = set(tables)
    assert len(groups) == 2
    snapshot = cluster.last_metadata_snapshots[0]
    voters = backup._placement_rosters(snapshot, groups)
    assert all(len(nodes) == 3 for nodes in voters.values()), voters
    if disjoint:
        first, second = voters.values()
        assert first.isdisjoint(second), voters
        (gateway,) = set(cluster.data_node_ids) - first - second
        submitter = cluster.data_node_ids.index(gateway)
        frontend = cluster.data_api_urls[submitter]
    else:
        for group in groups:
            cluster.wait_for_group_leader(group)
        # A metadata-only frontend cannot bypass the owner proxy locally.
        frontend = cluster.metadata_leader_public_url()

    def replace(version, code, status):
        inserts = {left: orders(version), right: sellers(version)}
        response = requests.post(
            frontend + "/batch",
            json={
                "sync_level": "write",
                "tables": {name: {"inserts": rows} for name, rows in inserts.items()},
            },
            timeout=60,
        )
        if response.status_code != code:
            try:
                parsed = response.json()
            except ValueError:
                parsed = {}
            pytest.fail(
                f"version={version} HTTP {response.status_code} "
                f"code={parsed.get('code')} status={parsed.get('status')} "
                f"owner_rpcs={len(owner_link_fault.transaction_observations)}"
            )
        body = response.json()
        assert body["status"] == status, body
        assert all(body["tables"][name]["inserted"] == len(PAIRS) for name in inserts)

    def joined(base):
        # One primary statement. Two independent GETs could straddle recovery.
        response = requests.post(
            f"{base}/tables/{left}/query",
            json={
                "filter_query": {"doc_id": {"ids": list(PAIRS)}},
                "fields": ["version"],
                "join": {
                    "right_table": right,
                    "join_type": "inner",
                    "strategy_hint": "index_lookup",
                    "on": {
                        "left_field": "seller",
                        "right_field": "_id",
                        "operator": "eq",
                    },
                    "right_fields": ["label", "generation"],
                },
            },
            timeout=30,
        )
        assert response.status_code == 200, response.status_code
        body = response.json()
        result = body.get("responses", [body])[0]
        assert result["status"] == 200
        hits = result["hits"]["hits"]
        assert len(hits) == len(PAIRS) and {h["_id"] for h in hits} == PAIRS.keys()
        versions = set()
        for hit in hits:
            row = hit["_source"]
            assert row[f"{right}.label"] == PAIRS[hit["_id"]]
            versions.update((row["version"], row[f"{right}.generation"]))
        assert len(versions) == 1, hits
        return versions.pop()

    replace(0, 201, "committed")
    assert joined(frontend) == 0
    gate = ParticipantGate(cluster, owner_link_fault, cluster.table_ids[left])
    assert wait_until(gate.seed_retired, timeout_s=30)
    before = gate.terminals()
    marker.touch()
    try:
        replace(1, 202, "committed_recovery_pending")
        participant = gate.participant()
        (coordinator,) = groups - {participant}
        with owner_link_fault.lock:
            (decision,) = owner_link_fault.committed_decisions
            assert (
                int(owner_link_fault.transaction_coordinators[decision]) == coordinator
            )
        observed = wait_until(lambda: gate.terminals() - before, timeout_s=10)
        assert observed, gate.terminals()
        ((gate.debt, phase),) = observed
        assert phase == b"commit"
        owners = voters[coordinator]
        assert wait_until(lambda: not gate.missing_commit(owners), timeout_s=15), (
            gate.missing_commit(owners)
        )
        assert (gate.debt, b"retire") not in gate.terminals()
        if disjoint:
            # Eliminate every process that could retain the commit in memory.
            # Keep the submitter down until the recovered owners retire it.
            cold = [cluster.data_node_ids.index(node) for node in sorted(owners)]
            stopped = [cluster.data_procs[i] for i in [submitter, *cold]]
            assert all(proc.poll() is None for proc in stopped)
            for proc in stopped:
                proc.kill()
            for proc in stopped:
                proc.wait(timeout=10)
            assert (gate.debt, b"retire") not in gate.terminals()
            cluster.restart_crashed_nodes(metadata=False, indices=cold)
            # A ready HTTP listener alone does not prove that this precise
            # coordinator roster has mounted its original application.
            with requests.Session() as session:
                assert wait_until(
                    lambda: any(
                        cluster.acquire_quepaxa_work(
                            session, tables[coordinator], snapshot, coordinator, i
                        )
                        for i in cold
                    ),
                    timeout_s=30,
                    interval_s=0.25,
                )
            observer = cluster.data_node_ids.index(min(voters[participant]))
            reader = cluster.data_api_urls[observer]
            victim = submitter
        else:
            leader = cluster.wait_for_group_leader(coordinator)
            victim = cluster.data_node_ids.index(int(leader["leader_store_id"]))
            proc = cluster.data_procs[victim]
            proc.kill()
            proc.wait(timeout=10)
            for group in groups:
                cluster.wait_for_group_leader(group, catalog=0, excluded=victim)
            reader = frontend
        assert (gate.debt, b"retire") not in gate.terminals()

        def acquisitions():
            with owner_link_fault.lock:
                return sum(
                    count
                    for op, (count, _, _) in owner_link_fault.owner_timings.items()
                    if op.startswith("retained-read:") and op != "retained-read:close"
                )

        # Start a joined read while only the coordinator has applied. Heal
        # within its original deadline, without retrying the query or batch.
        baseline = acquisitions()
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(joined, reader)
            try:
                assert wait_until(
                    lambda: pending.done() or acquisitions() > baseline,
                    timeout_s=3,
                    interval_s=0.01,
                )
                if pending.done():
                    assert pending.result() == 0
                assert (gate.debt, b"retire") not in gate.terminals()
            finally:
                marker.unlink()
                owner_link_fault.heal()
            assert pending.result(timeout=30) in (0, 1)
        assert wait_until(
            lambda: (gate.debt, b"retire") in gate.terminals(), timeout_s=90
        )
        if disjoint:
            assert cluster.data_procs[submitter].poll() is not None
            assert (gate.debt, b"retire") in cluster_terminal_events(
                [cluster.data_log_paths[i] for i in cold]
            )
        assert joined(reader) == 1
        cluster.restart_crashed_node(metadata=False, index=victim)
        assert joined(cluster.data_api_urls[victim]) == 1
        assert gate.terminals() - before == {
            (gate.debt, b"commit"),
            (gate.debt, b"retire"),
        }
    finally:
        marker.unlink(missing_ok=True)
        owner_link_fault.heal()


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
def test_hourly_committed_participant_loss(
    request, owner_link_fault, tmp_path, monkeypatch
):
    # Set the marker path before any of the disposable voters start. The
    # proxy covers foreground delivery, while a co-located recovery worker
    # can deliver directly after the coordinator's durable commit.
    marker = tmp_path / "hold-participant-recovery"
    monkeypatch.setenv("ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY", str(marker))
    cluster = request.getfixturevalue("debt_cluster")
    try:
        exercise_participant_loss(cluster, owner_link_fault, marker=marker)
    finally:
        marker.unlink(missing_ok=True)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
def test_hourly_remote_proposal(request, owner_link_fault, tmp_path, monkeypatch):
    pending_decision(request, owner_link_fault, tmp_path, monkeypatch, "remote")


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
def test_hourly_lost_receipt_proposal(request, owner_link_fault, tmp_path, monkeypatch):
    pending_decision(request, owner_link_fault, tmp_path, monkeypatch, "lost_receipt")


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
@pytest.mark.parametrize("transition", ["unchanged", "index_ddl"])
def test_hourly_index_ddl_during_resolution(
    request, owner_link_fault, tmp_path, monkeypatch, transition
):
    pending_decision(request, owner_link_fault, tmp_path, monkeypatch, transition)


def pending_decision(request, owner_link_fault, tmp_path, monkeypatch, cut):
    marker = tmp_path / "hold-remote-proposal"
    monkeypatch.setenv("ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY", str(marker))
    cluster = request.getfixturevalue("debt_cluster")
    try:
        exercise_participant_loss(cluster, owner_link_fault, cut=cut, marker=marker)
    finally:
        marker.unlink(missing_ok=True)


@pytest.fixture
def terminal_events(monkeypatch, tmp_path, cut):
    # Enable the same durable-apply observations as debt_cluster before
    # starting any of the disjoint group's voter processes.
    monkeypatch.setenv("ANTFLY_HOURLY_RETIREMENT", "1")
    # Configure the co-located recovery barrier before launching any
    # voter. Ordinary failover cases rely on unattended recovery.
    if cut not in ("unchanged", "index_ddl"):
        yield None
        return
    marker = tmp_path / "hold-mounted-recovery"
    monkeypatch.setenv("ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY", str(marker))
    try:
        yield marker
    finally:
        marker.unlink(missing_ok=True)


@pytest.mark.skipif(
    os.getenv("ANTFLY_E2E_QUEPAXA") != "1"
    or not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated QuePaxa qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [{"backend": "quepaxa", "data_voters": 7}],
    indirect=True,
)
@pytest.mark.parametrize(
    "cut", ["commit", "prepare", "proposal", "lost_ack", "unchanged", "index_ddl"]
)
def test_disjoint_completion(
    terminal_events, owner_link_fault, three_by_three_backup_cluster, cut
):
    # Install proxies before creating the cluster. Six voters host two
    # disjoint groups. A seventh frontend owns neither participant.
    cluster = three_by_three_backup_cluster
    owner_link_fault.heal()
    exercise_participant_loss(
        cluster, owner_link_fault, disjoint=True, cut=cut, marker=terminal_events
    )


def orphan_prepare(cluster, fault, url, docs, voters, frontend, verify_seed):
    """Lose the submitter before any commit decision reaches the coordinator."""
    reached = threading.Event()
    release = threading.Event()
    coordinator = set()

    def block(index, body):
        identity = fault.transaction_identity(body)
        if (
            identity
            and body.get("_fault_path", "").endswith("/txn-resolve")
            and body.get("status") == "committed"
        ):
            with fault.lock:
                assert fault.transaction_coordinators[identity[0]] == identity[1]
                coordinator.add(int(identity[1]))
            reached.set()
            release.wait(timeout=30)
            return True
        return False

    def phases():
        return {
            (tag, phase)
            for path in cluster.data_log_paths
            for tag, phase in re.findall(
                rb"statement_terminal id=([a-f0-9]{32}) event=(prepare|commit|abort|seal|retire)",
                path.read_bytes(),
            )
        }

    prior = {tag for tag, _ in phases()}
    original = fault.block
    fault.block = block
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(
            requests.post,
            url + "/batch",
            json={"inserts": docs, "sync_level": "write"},
            timeout=45,
        )
        try:
            assert reached.wait(20), fault.transaction_observations
            (group,) = coordinator
            stopped = [node - 4 for node in voters[group] | {frontend}]
            for index in stopped:
                cluster.data_procs[index].kill()
            for index in stopped:
                cluster.data_procs[index].wait(timeout=10)
        finally:
            release.set()
            fault.heal()
            fault.block = original
        with pytest.raises(requests.ConnectionError):
            pending.result(timeout=10)
    ((debt, phase),) = {(tag, phase) for tag, phase in phases() if tag not in prior}
    assert phase == b"prepare"
    for node in sorted(voters[group]):
        cluster.restart_crashed_node(metadata=False, index=node - 4)
    (participant,) = set(voters) - {group}
    deadline = time.monotonic() + 390
    samples = 0
    while True:
        seen = {event for tag, event in phases() if tag == debt}
        assert b"commit" not in seen
        if b"retire" in seen:
            assert {b"abort", b"seal"} <= seen and samples > 0
            break
        assert time.monotonic() < deadline, (seen, cluster.debug_logs())
        verify_seed(min(voters[participant]) - 4)
        samples += 1
        time.sleep(5)
    cluster.restart_crashed_node(metadata=False, index=frontend - 4)
    print(f"disjoint orphan aborted and retired after {samples} exact reads")


def exercise_participant_loss(
    cluster, owner_link_fault, *, disjoint=False, cut="commit", marker=None
):
    name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", name)
    assert cluster.host == "127.0.0.1"
    config, table, query = hourly_fixture(name)
    if disjoint or cut in ("remote", "lost_receipt"):
        config["num_shards"] = 2
    urls = [url + table for url in cluster.data_api_urls]
    keys = ["a", "m", "z", "愛", "\x07", "ѐ"]
    first, second = "2026-12-01T08:00:00Z", "2026-12-01T09:00:00Z"

    with requests.Session() as session:
        session.headers["Connection"] = "close"
        backup._create_cluster_table_when_admitted(cluster, session, name, config)
        table_id, groups = wait_until(
            lambda: cluster.fully_replicated_topology(
                name, shard_count=config["num_shards"], replica_count=3
            ),
            timeout_s=180,
            interval_s=0.5,
        )

        frontend = None
        voters = backup._placement_rosters(cluster.last_metadata_snapshots[0], groups)
        assert all(len(nodes) == 3 for nodes in voters.values()), voters
        if disjoint:
            left, right = voters.values()
            assert left.isdisjoint(right), voters
            (frontend,) = set(cluster.data_node_ids) - left - right

        response = session.post(urls[0] + "/query", json=query, timeout=10)
        assert participant_read(response, len(groups), cluster, 0) == groups

        # A fallback can be exact yet never resume acceleration. Keep a
        # bounded record for each observer, without probing index status or
        # otherwise changing the state of the owners during the assertion.
        routes = {}

        def verify(node, hour, minimum=None, *, route=None, floors=None):
            request = dict(query)
            if minimum is not None:
                request["consistency"] = {
                    "mode": "at_least",
                    "minimum_revision_token": minimum,
                }
            response = session.post(urls[node] + "/query", json=request, timeout=30)
            mode = "at_least" if minimum is not None else "published"
            assert (
                participant_read(response, len(groups), cluster, node, mode=mode)
                == groups
            )
            body = response.json()
            result = body.get("responses", [body])[0]
            total = result["hits"]["total"]
            assert total["relation"] == "exact" and total["value"] == len(keys)
            buckets = result["aggregations"]["h"]["buckets"]
            assert not list(histogram_errors("h", buckets, {hour: len(keys)})), buckets
            if cut in ("unchanged", "index_ddl"):
                if floors is not None:
                    for row in result["shard_reads"]:
                        floors[int(row["group_id"])] = row["consistency"][
                            "read_revision"
                        ]
                actual = result["profile"]["aggregation_execution"]
                assert actual in (
                    "materialized_temporal",
                    "scan_missing_temporal_index",
                    "scan_stale_temporal_index",
                    "scan_temporal_index_not_ready",
                    "scan_temporal_schema_changed",
                    "scan_temporal_materialization_declined",
                ), actual
                # Poll only for physical coverage. Every observation must
                # have already returned the right hour at one complete cut.
                if route and actual != route:
                    key = (node, route, actual)
                    versions = {
                        int(row["group_id"]): (
                            row["consistency"]["read_revision"],
                            row["freshness"]["target_revision"],
                        )
                        for row in result["shard_reads"]
                    }
                    previous = routes.get(key)
                    if previous is None:
                        print("waiting for histogram route", key, versions, flush=True)
                    routes[key] = (1 if previous is None else previous[0] + 1, versions)
                    return None
            return int(result["profile"]["statement_read_time"])

        docs = {key: {"at": first} for key in keys}
        seed = session.post(
            urls[0] + "/batch",
            json={"inserts": docs, "sync_level": "full_index"},
            timeout=60,
        )
        require_indexed_seed(seed, cluster)
        baseline = verify(1, first, route="materialized_temporal")
        assert baseline is not None

        gate = ParticipantGate(cluster, owner_link_fault, table_id)
        try:
            # Establish the retired seed before the second decision so a
            # lagging seed cannot be mistaken for the pending transaction.
            assert wait_until(gate.seed_retired, timeout_s=30, interval_s=0.25), (
                gate.terminals()
            )
            if cut == "prepare":
                orphan_prepare(
                    cluster,
                    owner_link_fault,
                    urls[frontend - 4],
                    {key: {"at": second} for key in keys},
                    voters,
                    frontend,
                    lambda node: verify(node, first),
                )
                for index in range(len(urls)):
                    assert verify(index, first) >= baseline
                return
            if cut in ("remote", "lost_receipt"):
                leaders = {
                    int(cluster.wait_for_group_leader(group)["leader_store_id"])
                    for group in groups
                }
                # This frontend cannot accept the decision locally. Observe
                # the actual coordinator RPC even if leadership later changes.
                origin = next(
                    index
                    for index, node in enumerate(cluster.data_node_ids)
                    if node not in leaders
                )
                observed = []
                original = owner_link_fault.observe_request

                def observe(body):
                    if (
                        body.get("_fault_path", "").endswith("/txn-status")
                        and "coordinator" in body
                    ):
                        observed.append(body["groups"])
                    original(body)

                original_block = owner_link_fault.block
                original_drop = owner_link_fault.drop_reply
                dropped = []

                def lose_receipt(index, body):
                    if (
                        body.get("_fault_path", "").endswith("/txn-status")
                        and "coordinator" in body
                    ):
                        dropped.append(index)
                        return True
                    return original_drop(index, body)

                if cut == "lost_receipt":
                    # Lose only the receipt. Leave foreground resolution healthy
                    # and decline background follower delivery through verification.
                    owner_link_fault.block = lambda index, body: False
                    owner_link_fault.drop_reply = lose_receipt
                owner_link_fault.observe_request = observe
                marker.touch(exist_ok=False)
                try:
                    reply = session.post(
                        urls[origin] + "/batch",
                        json={
                            "inserts": {key: {"at": second} for key in keys},
                            "sync_level": "propose",
                        },
                        timeout=30,
                    )
                    if cut == "lost_receipt":
                        assert len(dropped) == len(observed) == 1, (dropped, observed)
                        assert set(observed[0]) == groups
                        assert reply.status_code == 201, reply.text[:512]
                        receipt = reply.json()
                        assert receipt["status"] == "committed"
                        token = receipt["revision_token"]
                        assert token.startswith("rev3_")
                        for index in range(len(urls)):
                            assert verify(index, second, token) > baseline
                        events = gate.terminals()
                        commits = {tag for tag, phase in events if phase == b"commit"}
                        assert len(commits) == 2
                        assert wait_until(
                            lambda: all(
                                (tag, b"retire") in gate.terminals() for tag in commits
                            ),
                            timeout_s=30,
                            interval_s=0.25,
                        ), gate.terminals()
                        return
                    assert reply.status_code == 202, (reply.status_code, observed)
                    assert len(observed) == 1 and set(observed[0]) == groups, observed
                    receipt = reply.json()
                    assert receipt["status"] == "committed_pending"
                    token = receipt["revision_token"]
                    assert token.startswith("rev3_")
                    events = gate.terminals()
                    decisions = {tag for tag, phase in events if phase == b"commit"}
                    assert len(decisions) == 2
                    assert (
                        len(
                            {tag for tag, phase in events if phase == b"retire"}
                            & decisions
                        )
                        == 1
                    )
                    cluster.data_procs[origin].kill()
                    cluster.data_procs[origin].wait(timeout=10)
                finally:
                    owner_link_fault.observe_request = original
                    owner_link_fault.drop_reply = original_drop
                    owner_link_fault.block = original_block
                    owner_link_fault.heal()
                    marker.unlink(missing_ok=True)
                assert wait_until(
                    lambda: all(
                        (tag, b"retire") in gate.terminals() for tag in decisions
                    ),
                    timeout_s=90,
                    interval_s=0.25,
                ), gate.terminals()
                cluster.restart_crashed_node(metadata=False, index=origin)
                for index in range(len(urls)):
                    assert verify(index, second, token) > baseline
                return
            if cut == "index_ddl":
                # Establish missing-index behavior before any participant
                # has applied the new rows. The next change must be ordered
                # while a durable commit is still waiting for delivery.
                drop = session.delete(urls[0] + "/indexes/counts", timeout=30)
                assert drop.status_code in (200, 201, 204), drop.status_code
                assert wait_until(
                    lambda: verify(0, first, route="scan_missing_temporal_index"),
                    timeout_s=30,
                    interval_s=0.25,
                )
            if marker is not None:
                marker.touch(exist_ok=False)
            original_drop = owner_link_fault.drop_reply
            attempts = []

            def drop_handoff(index, body):
                if (
                    body.get("_fault_path", "").endswith("/txn-status")
                    and "coordinator" in body
                ):
                    attempts.append(index)
                    return True
                return original_drop(index, body)

            if cut == "lost_ack":
                owner_link_fault.drop_reply = drop_handoff
            try:
                token = gate.hold_commit(
                    name,
                    {key: {"at": second} for key in keys},
                    base=cluster.data_api_urls[frontend - 4] if disjoint else None,
                    proposal=cut in ("proposal", "lost_ack"),
                    lost_ack=cut == "lost_ack",
                )
            finally:
                owner_link_fault.drop_reply = original_drop
                if cut == "lost_ack":
                    evidence = handoff_evidence(
                        owner_link_fault,
                        frontend,
                        voters,
                        attempts,
                        cluster.data_log_paths,
                    )
                    print("proposal handoff", evidence, flush=True)
            if cut == "lost_ack":
                # A successful enqueue with an ambiguous response still owns
                # the original decision. Never redispatch the handoff.
                assert len(attempts) == 1, evidence
                assert evidence["phase"] == "receipt_dropped", evidence
            if cut in ("proposal", "lost_ack"):
                # The blocked follower keeps the coordinator decision live.
                # A lost reply must recover its floor by readback alone.
                assert token and token.startswith("rev3_")
            else:
                assert token is None
            participant = gate.participant()
            assert participant in groups
            if cut in ("unchanged", "index_ddl"):
                # The proxy observed a refused follower resolution after the
                # durable commit. The marker also holds co-located recovery.
                assert (gate.debt, b"retire") not in gate.terminals()
                if cut == "index_ddl":
                    # A different name prevents the old accelerator from
                    # satisfying the final materialization check.
                    add = session.post(
                        urls[0] + "/indexes/replacement_counts",
                        json=config["indexes"]["counts"],
                        timeout=30,
                    )
                    assert add.status_code == 201, add.status_code
                assert (gate.debt, b"retire") not in gate.terminals()

                if disjoint:
                    # A published reader may legitimately return the previous
                    # version if both owners still expose it. Establish the
                    # split visibility window independently of voter choice
                    # without probing the database or advancing a read fence.
                    (coordinator,) = groups - {participant}
                    owners = voters[coordinator]
                    assert wait_until(
                        lambda: not gate.missing_commit(owners),
                        timeout_s=15,
                        interval_s=0.05,
                    ), gate.missing_commit(owners)
                    assert (gate.debt, b"retire") not in gate.terminals()

                # The new rows already exist on the coordinator, while a
                # blocked participant cannot advance through the commit.
                # Restore delivery inside the original query deadline.
                # The same request must complete without a client retry.
                logs = [(path, path.stat().st_size) for path in cluster.data_log_paths]

                def admitted():
                    if blocked.done():
                        blocked.result()
                        pytest.fail("query completed while delivery was still blocked")
                    for path, offset in logs:
                        with path.open("rb") as stream:
                            stream.seek(offset)
                            if (
                                b"statement_alignment waiting_for_visibility disjoint"
                                in stream.read()
                            ):
                                return True
                    return False

                with ThreadPoolExecutor(max_workers=1) as pool:
                    floors = {}
                    blocked = pool.submit(verify, 1, second, floors=floors)
                    try:
                        assert wait_until(admitted, timeout_s=3, interval_s=0.01), (
                            "query did not reach visibility alignment"
                        )
                        assert (gate.debt, b"retire") not in gate.terminals()
                    finally:
                        owner_link_fault.heal()
                        marker.unlink()
                    healed = time.monotonic()
                    retired = wait_until(
                        lambda: (gate.debt, b"retire") in gate.terminals(),
                        timeout_s=45,
                        interval_s=0.1,
                    )
                    print(
                        "participant recovery",
                        {
                            "transition": cut,
                            "retired": bool(retired),
                            "elapsed_ms": round((time.monotonic() - healed) * 1000),
                        },
                        flush=True,
                    )
                    try:
                        assert blocked.result(timeout=30) > baseline
                        assert retired, gate.terminals()
                    except (AssertionError, TimeoutError):
                        # Work timing is published when a recovery job exits.
                        # The worker can finish after the failing HTTP call.
                        print("participant recovery after wait", flush=True)
                        report_recovery_work(cluster)
                        raise
                assert (
                    len({key for key, event in gate.terminals() if event == b"commit"})
                    == 2
                )
                if cut == "index_ddl":
                    # No read or write to an owner between the original
                    # response and convergence. Recovery must drive itself.
                    def every_voter_ready():
                        return any(
                            replacements_ready(snapshot, voters, floors)
                            for snapshot in cluster.metadata_snapshots()
                            if snapshot
                        )

                    if not wait_until(every_voter_ready, timeout_s=60, interval_s=0.5):
                        report_replica_coverage(cluster, groups)
                        pytest.fail(f"replica coverage did not converge at {floors}")
                for voter in range(len(urls)):
                    instant = wait_until(
                        lambda voter=voter: verify(
                            voter, second, route="materialized_temporal"
                        ),
                        timeout_s=60,
                        interval_s=0.25,
                    )
                    if not instant:
                        report_replica_coverage(cluster, groups)
                    assert instant and instant > baseline, (voter, instant, routes)
                if disjoint:
                    before = published_operations(owner_link_fault)
                    assert (
                        verify(frontend - 4, second, route="materialized_temporal")
                        > baseline
                    )
                    require_published_operations(
                        before, published_operations(owner_link_fault), len(groups)
                    )
                return
            if disjoint:
                # Kill the submitting process and every coordinator replica
                # while completion is blocked. Recover from durable state.
                (coordinator,) = groups - {participant}
                stopped = [node - 4 for node in voters[coordinator] | {frontend}]
                assert (gate.debt, b"retire") not in gate.terminals()
                for index in stopped:
                    cluster.data_procs[index].kill()
                for index in stopped:
                    cluster.data_procs[index].wait(timeout=10)
                assert (gate.debt, b"retire") not in gate.terminals()
                owner_link_fault.heal()
                for node in sorted(voters[coordinator]):
                    cluster.restart_crashed_node(metadata=False, index=node - 4)
                assert wait_until(
                    lambda: (gate.debt, b"retire") in gate.terminals(),
                    timeout_s=90,
                    interval_s=0.25,
                ), (gate.terminals(), cluster.debug_logs())
                cluster.restart_crashed_node(metadata=False, index=frontend - 4)
                assert (
                    len({key for key, phase in gate.terminals() if phase == b"commit"})
                    == 2
                )
                for index in range(len(urls)):
                    assert verify(index, second, token) > baseline
                return
            old = int(cluster.wait_for_group_leader(participant)["leader_store_id"])
            assert old in (4, 5, 6)
            victim = old - 4
            process = cluster.data_procs[victim]
            assert process.poll() is None
            assert (gate.debt, b"retire") not in gate.terminals()
            process.kill()
            process.wait(timeout=10)
            try:

                def replaced():
                    leader = cluster.metadata_leader_id_once(request_timeout_s=1)
                    if leader is None:
                        return False
                    snapshot = cluster.metadata_snapshot(
                        leader - 1, request_timeout_s=3
                    )
                    return groups <= {
                        int(row["group_id"])
                        for row in snapshot["merged_group_statuses"]
                        if row["leader_known"]
                        and int(row["leader_store_id"]) in {4, 5, 6} - {old}
                    }

                assert wait_until(replaced, timeout_s=60, interval_s=0.25)
                assert (gate.debt, b"retire") not in gate.terminals()
                owner_link_fault.heal()
                marker.unlink()
                # Never resubmit the batch. The original terminal identity must
                # retire on the surviving quorum before the old owner returns.
                assert wait_until(
                    lambda: (gate.debt, b"retire") in gate.terminals(),
                    timeout_s=90,
                    interval_s=0.25,
                ), gate.terminals()
                assert (
                    len({key for key, phase in gate.terminals() if phase == b"commit"})
                    == 2
                )
                assert verify((victim + 1) % 3, second) > baseline
            finally:
                cluster.restart_crashed_node(metadata=False, index=victim)
        finally:
            owner_link_fault.heal()
        assert verify(victim, second) > baseline
