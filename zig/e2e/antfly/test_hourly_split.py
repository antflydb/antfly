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

"""Qualify an explicit Raft range split on an already activated hourly table."""

import json
import os
import re
import threading
from collections import Counter
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backup
import test_online_merge_recovery as recovery
from conftest import DEFAULT_ANTFLY_BIN, resolve_binary_path
from e2e_scheduler import e2e_resource
from helpers import wait_until
from test_hourly_failover import activation_errors
from test_hourly_statement import (
    fresh_roster,
    cluster_terminal_events,
    histogram_errors,
    record_tag_time,
)
from test_scaling import _metadata_mutation_once


def split_errors(cluster):
    """Keep only process, stage and error classes from the local cluster."""
    counts = Counter()
    for path in cluster.metadata_log_paths + cluster.data_log_paths:
        if not path.exists():
            continue
        with path.open("rb") as stream:
            stream.seek(max(0, path.stat().st_size - 131072))
            for line in stream:
                if (
                    b"statement" not in line
                    and b"split" not in line
                    and b"startup failed" not in line
                ):
                    continue
                error = re.search(rb"(?:err=|error\.)([A-Za-z0-9_]+)", line)
                if not error:
                    continue
                stage = re.search(rb"(?:action|phase|kind)=([A-Za-z0-9_]+)", line)
                label = stage[1].decode() if stage else "unspecified"
                counts[(path.name, label, error[1].decode())] += 1
    return counts.most_common(16)


@pytest.fixture
@e2e_resource("antfly_process")
def split_cluster(request):
    # Use the production-cadence Raft fixture with all three owner roots
    # enrolled. A missing qualification executable must fail this opt-in run.
    binary = resolve_binary_path(os.getenv("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    assert Path(binary).is_file(), binary
    cluster = backup.ThreeByThreeBackupCluster(binary, backend="raft")
    try:
        yield cluster
    finally:
        report = getattr(request.node, "rep_call", None)
        failed = bool(report and report.failed)
        try:
            if failed:
                # Capture exit status before teardown sends any signals.
                # Keep only local ports and status, never request data.
                print(
                    "split node status",
                    {
                        "data": [
                            (port, proc.poll())
                            for port, proc in zip(
                                cluster.data_ports, cluster.data_procs
                            )
                        ],
                        "metadata": [proc.poll() for proc in cluster.metadata_procs],
                    },
                    flush=True,
                )
                print("split diagnostics", split_errors(cluster), flush=True)
        finally:
            cluster.stop(test_failed=failed)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("seed", ["distributed", "individual"])
def test_hourly_activated_raft_split(split_cluster, seed):
    run_split(split_cluster, seed)


owner_link_fault = recovery.owner_link_fault


@pytest.fixture
@e2e_resource("antfly_process")
def rollback_cluster(owner_link_fault, request):
    # Resolve the local cluster only after the owner-link fixture installs
    # the advertised loopback proxies. Real Raft links remain untouched.
    return request.getfixturevalue("split_cluster")


def _install_action(body):
    # StatementInstallRequest.action is a tagged union. A void payload is
    # an empty object, so checking its truth value misses every split step.
    action = body.get("action")
    if isinstance(action, dict) and len(action) == 1:
        name, payload = next(iter(action.items()))
        if payload == {}:
            return name
    return None


def _install_digest(body):
    # Zig serializes a byte array as a string when it is valid UTF-8.
    digest = body["digest"]
    return digest.encode("utf-8") if isinstance(digest, str) else bytes(digest)


class FreezeGate:
    """Hold only the source freeze, then observe the real signed reversal."""

    def __init__(self, fault, table, source):
        self.table = table
        self.source = source
        self.lock = threading.Lock()
        self.blocked = threading.Event()
        self.release = threading.Event()
        self.moved = threading.Event()
        self.advanced = threading.Event()
        self.copied_sequence = None
        self.advanced_sequence = None
        self.successor = threading.Event()
        self.copied_by = None
        self.retired = set()
        self.observe_original = fault.observe_response
        fault.observe_response = self.observe
        fault.block = self.block

    def matches(self, body):
        return (
            body.get("_fault_path", "").endswith("/statement-install")
            and int(body.get("table_id", 0)) == self.table
        )

    def block(self, index, body):
        if not self.matches(body):
            return False
        action = _install_action(body)
        if action == "successor":
            self.successor.set()
        if (
            action == "freeze"
            and int(body["group"]) == self.source
            and not self.release.is_set()
        ):
            self.blocked.set()
            return True
        return False

    def observe(self, index, body, response):
        self.observe_original(index, body, response)
        if not self.matches(body) or response.status_code != 200:
            return
        group = int(body["group"])
        reply = response.json()
        action = _install_action(body)
        with self.lock:
            if action == "copy" and group == self.source and "copy" in reply:
                self.copied_by = index
                self.copied_sequence = int(reply["copy"]["sequence"])
            if action == "freeze" and group == self.source and "advanced" in reply:
                self.advanced_sequence = int(reply["advanced"]["sequence"])
                self.advanced.set()
            if action == "freeze" and "moved" in reply:
                self.moved.set()
            if action == "retire" and "retired" in reply:
                self.retired.add(group)

    def receipts(self):
        with self.lock:
            return self.retired.copy()


def interrupt_freeze(cluster, gate, groups):
    # The source RPC cannot succeed on any advertised route before release.
    # Stop the actual copy signer, even if another parent is already sealed.
    assert gate.blocked.wait(180), split_errors(cluster)
    victim = gate.copied_by
    assert victim in (0, 1, 2)
    owner = cluster.data_procs[victim]
    assert owner.poll() is None

    def elected():
        # Raw metadata only. The old owner cannot serve a catalog lookup.
        leader = cluster.metadata_leader_id_once(request_timeout_s=1)
        if leader is None:
            return False
        try:
            response = cluster.metadata_snapshot_response(
                leader - 1, request_timeout_s=3
            )
        except (requests.ConnectionError, requests.Timeout):
            # Only poll for election within the existing deadline. No
            # workload request is retried during or after replacement.
            return False
        response.raise_for_status()
        snapshot = response.json()
        # A data process can own several ranges. A neighbor can already
        # have reported movement while only the source freeze is blocked.
        # Require the real signed response even if cleanup has begun.
        if gate.moved.is_set():
            return True
        assert any(
            int(row["source_group_id"]) == gate.source
            and row["phase"] == "cutover_pending"
            for row in snapshot["split_transitions"]
        ), snapshot["split_transitions"]
        live = {
            int(status["group_id"])
            for status in snapshot["merged_group_statuses"]
            if status["leader_known"]
            and int(status["leader_store_id"]) in {4, 5, 6} - {victim + 4}
        }
        return groups <= live

    # Use a real exit so the remaining peers get a transport failure
    # instead of retaining stalled sockets to a suspended process.
    owner.kill()
    owner.wait(timeout=10)
    try:
        assert wait_until(elected, timeout_s=60, interval_s=0.25), "no new owners"
        gate.release.set()
        assert gate.moved.wait(60), split_errors(cluster)
    finally:
        gate.release.set()
        cluster.restart_crashed_node(metadata=False, index=victim)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["split_freeze"], indirect=True)
def test_hourly_signed_split_rollback(rollback_cluster, owner_link_fault):
    run_split(rollback_cluster, "distributed", owner_link_fault)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["split_advance"], indirect=True)
@pytest.mark.parametrize("replace_leader", [False, True], ids=["same", "election"])
def test_hourly_split_copy_overtaken(
    rollback_cluster, owner_link_fault, replace_leader
):
    run_split(
        rollback_cluster,
        "distributed",
        owner_link_fault,
        advance=True,
        replace_leader=replace_leader,
    )


def replace_before_seal(cluster, gate, original, cover):
    # The copy is durable but a late source write has overtaken it. Only
    # the elected replacement may observe the signed cursor and abort.
    leader = cluster.metadata_leader_id(timeout_s=30)
    assert leader is not None
    victim = cluster.metadata_procs[leader - 1]
    assert victim.poll() is None
    victim.kill()
    victim.wait(timeout=10)
    try:
        successor = cluster.metadata_leader_id(timeout_s=60)
        assert successor is not None and successor != leader
        gate.blocked.clear()
        assert gate.blocked.wait(60), split_errors(cluster)
        assert not gate.advanced.is_set() and not gate.moved.is_set()
        assert not gate.successor.is_set()
        gate.release.set()

        def retired():
            assert not gate.successor.is_set() and not gate.moved.is_set()
            return gate.advanced.is_set() and gate.receipts() == set(original)

        assert wait_until(retired, timeout_s=90, interval_s=0.25), (
            gate.receipts(),
            split_errors(cluster),
        )
        current = cluster.metadata_leader_id(timeout_s=30)
        assert current is not None and current != leader
        snapshot = cluster.metadata_snapshot(current - 1, request_timeout_s=5)
        assert cover(snapshot) == original
    finally:
        gate.release.set()
        cluster.restart_crashed_node(metadata=True, index=leader - 1)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["split_lost_successor"], indirect=True)
def test_hourly_split_successor_reply_loss(rollback_cluster, owner_link_fault):
    run_split(rollback_cluster, "distributed", lost_replies=owner_link_fault)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["split_ack"], indirect=True)
def test_hourly_split_completion_rediscovery(rollback_cluster, owner_link_fault):
    run_split(rollback_cluster, "distributed", completion_fault=owner_link_fault)


class CompletionGate:
    """Reject the first roster retirement after successful certification."""

    def __init__(self, fault):
        self.lock = threading.Lock()
        self.calls = []
        self.begins = []
        self.seal_statuses = []
        self.rejected = None
        self.events = []
        self.transactions = {}
        self.observe_original = fault.observe_response
        fault.observe_response = self.observe
        fault.block = self.block

    def record(self, index, body, status):
        path = body.get("_fault_path", "")
        identity = recovery.OwnerLinkFault.transaction_identity(body)
        if "/txn-" not in path or identity is None:
            return
        # Report ordering across retries without printing IDs or row payloads.
        key, group = identity
        txn = self.transactions.setdefault(key, len(self.transactions))
        roster = tuple(p.rsplit(":", 1)[-1] for p in body.get("participants") or ())
        self.events.append((txn, path.rsplit("/", 1)[-1], index, group, roster, status))

    def observe(self, index, body, response):
        self.observe_original(index, body, response)
        with self.lock:
            self.record(index, body, response.status_code)
            if (
                body.get("_fault_path", "").endswith("/txn-acknowledge-many")
                and len(body["participants"]) == 1
                and any(txn == body["txn_id"] for _, txn, _ in self.begins)
            ):
                self.seal_statuses.append(response.status_code)

    def block(self, index, body):
        path = body.get("_fault_path", "")
        with self.lock:
            self.record(index, body, "sent")
            if path.endswith("/txn-begin"):
                self.begins.append((path, body["txn_id"], tuple(body["participants"])))
            if not path.endswith("/txn-acknowledge-many"):
                return False
            # Recovery can still deliver ACKs from earlier writes after
            # this gate is armed. Target only a transaction whose BEGIN we
            # witnessed. Keep every BEGIN, including any replay, for verify().
            if not any(txn == body["txn_id"] for _, txn, _ in self.begins):
                return False
            roster = tuple(body["participants"])
            self.calls.append((path, body["txn_id"], roster))
            # A transient seal rejection can consume the second call.
            # Inject exactly once on the first full-roster retirement.
            if len(roster) > 1 and self.rejected is None:
                self.rejected = len(self.calls) - 1
                return True
            return False

    def verify(self):
        with self.lock:
            print("split completion sequence", self.events, flush=True)
            assert self.seal_statuses in ([200], [503, 200])
            assert self.rejected == len(self.seal_statuses)
            first = self.calls[0]
            assert self.calls[: self.rejected] == [first] * self.rejected
            failed, *retired = self.calls[self.rejected :]
            # BEGIN fans out once per participant. A second BEGIN on any
            # group, even with the same transaction ID, is a write replay.
            roster = failed[2]
            groups = {member.rsplit(":", 1)[-1] for member in roster}
            assert len(groups) == len(roster)
            assert all(call[1:] == failed[1:] for call in self.begins)

            def targets(calls):
                return Counter(
                    path.split("/groups/", 1)[1].split("/", 1)[0]
                    for path, _, _ in calls
                )

            assert targets(self.begins) == Counter(groups)
            # Followers retire concurrently. Match the rejected request by
            # identity and require one completion per group, coordinator last.
            assert len(roster) > 1 and first[2] == roster[:1]
            assert targets([first]) == Counter([roster[0].rsplit(":", 1)[-1]])
            assert targets(retired) == Counter(groups)
            assert retired[-1][0] == first[0]
            assert retired[:-1].count(failed) == 1
            assert failed[1] == first[1]
            assert all(call[1:] == failed[1:] for call in retired)


@pytest.mark.parametrize("seal_retry", [False, True])
def test_split_ack_fault_tracks_the_observed_write(seal_retry):
    class Fault:
        def observe_response(self, index, body, response):
            pass

    fault = Fault()
    gate = CompletionGate(fault)
    roster = ["docs:11", "docs:22", "docs:33"]

    def send(group, method, txn, members):
        return fault.block(
            0,
            {
                "_fault_path": f"/internal/v1/groups/{group}/tables/docs/txn-{method}",
                "txn_id": txn,
                "participants": members,
            },
        )

    ack = "acknowledge-many"
    assert not send(11, ack, "prior", roster)
    assert not send(11, "begin", "current", roster)
    assert not send(22, "begin", "current", roster)

    assert not send(33, "begin", "current", roster)

    def seal(status):
        body = {
            "_fault_path": "/internal/v1/groups/11/tables/docs/txn-acknowledge-many",
            "txn_id": "current",
            "participants": roster[:1],
        }
        assert not fault.block(0, body)
        response = requests.Response()
        response.status_code = status
        fault.observe_response(0, body, response)

    if seal_retry:
        seal(503)
    seal(200)
    assert not send(22, ack, "prior", roster)
    assert send(22, ack, "current", roster)
    # A sibling can finish while the rejected follower is rediscovered.
    assert not send(33, ack, "current", roster)
    assert not send(22, ack, "current", roster)
    assert not send(11, ack, "current", roster)
    gate.verify()
    valid = gate.calls.copy()
    for invalid in (
        valid[:-2] + [valid[-1]],  # missing retry
        valid[:-2] + [valid[-3], valid[-1]],  # retried the wrong follower
        valid[:-2] + [valid[-1], valid[-2]],  # coordinator retired early
        valid[:-2] + [(valid[-2][0], "current", tuple(reversed(roster))), valid[-1]],
    ):
        gate.calls = invalid
        with pytest.raises(AssertionError):
            gate.verify()
    gate.calls = valid
    # Neither a repeated BEGIN nor a new transaction can go unnoticed.
    for txn in ("current", "replacement"):
        assert not send(11, "begin", txn, roster)
        with pytest.raises(AssertionError):
            gate.verify()
        gate.begins.pop()


class DecisionGate:
    """Interrupt SSD1 delivery before installation or after owner apply."""

    def __init__(self, fault, table, *, lose_first_reply=False):
        self.table = table
        self.lock = threading.Lock()
        self.blocked = threading.Event()
        self.release = threading.Event()
        self.digests = set()
        self.installed = set()
        self.deliveries = Counter()
        if lose_first_reply:
            self.release.set()
            fault.drop_reply = self.drop
        self.observe_original = fault.observe_response
        fault.observe_response = self.observe
        fault.block = self.block

    def matches(self, body):
        return (
            body.get("_fault_path", "").endswith("/statement-install")
            and _install_action(body) == "successor"
            and int(body.get("table_id", 0)) == self.table
        )

    def block(self, index, body):
        if not self.matches(body):
            return False
        with self.lock:
            self.digests.add(_install_digest(body))
            if not self.release.is_set():
                self.blocked.set()
                return True
        return False

    def observe(self, index, body, response):
        self.observe_original(index, body, response)
        if (
            self.matches(body)
            and response.status_code == 200
            and "successor" in response.json()
        ):
            with self.lock:
                group = int(body["group"])
                self.installed.add(group)
                self.deliveries[group] += 1
                # The proxy passes the same request-local dictionary to
                # drop_reply after observe_response. Wire bytes are intact.
                body["_drop_successor"] = self.deliveries[group] == 1

    def drop(self, index, body):
        return body.get("_drop_successor", False)

    def verify(self, groups):
        with self.lock:
            (decision,) = self.digests
            assert len(decision) == 32 and any(decision)
            assert self.installed == groups, self.deliveries
            assert min(self.deliveries.values()) >= 2, self.deliveries

    def state(self):
        with self.lock:
            return self.digests.copy(), self.installed.copy()


class ElectionFreezeGate(FreezeGate):
    """Hold the source seal while tracking the persisted freeze across terms."""

    def __init__(self, fault, table, source):
        self.decision = DecisionGate(fault, table)
        self.digests = set()
        super().__init__(fault, table, source)

    def block(self, index, body):
        if self.decision.matches(body):
            return self.decision.block(index, body)
        if (
            self.matches(body)
            and _install_action(body) == "freeze"
            and int(body["group"]) == self.source
        ):
            with self.lock:
                self.digests.add(_install_digest(body))
        return super().block(index, body)

    def check_pending(self, snapshot, original, cover):
        assert cover(snapshot) == original
        assert any(
            int(row["source_group_id"]) == self.source
            and row["phase"] == "cutover_pending"
            for row in snapshot["split_transitions"]
        ), snapshot["split_transitions"]
        assert self.copied_sequence is not None
        assert not self.advanced.is_set() and not self.moved.is_set()
        assert not self.receipts()
        assert self.decision.state() == (set(), set())
        with self.lock:
            (freeze,) = self.digests
            assert len(freeze) == 32 and any(freeze)


def interrupt_decision(cluster, gate, original, cover, *, freeze=None):
    blocked = freeze or gate
    assert blocked.blocked.wait(180), split_errors(cluster)
    initial = gate.state()

    leader = cluster.metadata_leader_id(timeout_s=30)
    assert leader is not None
    if freeze:
        snapshot = cluster.metadata_snapshot(leader - 1, request_timeout_s=5)
        freeze.check_pending(snapshot, original, cover)
    victim = cluster.metadata_procs[leader - 1]
    assert victim.poll() is None
    victim.kill()
    victim.wait(timeout=10)
    try:
        successor = cluster.metadata_leader_id(timeout_s=60)
        assert successor is not None and successor != leader
        # A new attempt must occur after the election while delivery is
        # still blocked. A completed split before the crash cannot pass.
        blocked.blocked.clear()
        assert blocked.blocked.wait(60), split_errors(cluster)
        assert gate.state() == initial
        response = cluster.metadata_snapshot_response(
            successor - 1, request_timeout_s=5
        )
        response.raise_for_status()
        assert cover(response.json()) == original
        if freeze:
            # No intervening write. The elected leader must seal the same
            # copy and commit SSD1 while successor delivery is still held.
            freeze.check_pending(response.json(), original, cover)
            freeze.release.set()
            assert gate.blocked.wait(180), split_errors(cluster)
            assert not freeze.advanced.is_set() and not freeze.moved.is_set()
            assert not freeze.receipts()
            snapshot = cluster.metadata_snapshot(successor - 1, request_timeout_s=5)
            assert cover(snapshot) == original
        # resumeStatementSplit only sends successor=true after a linearizable
        # read of the committed decision. Its digest is Publication.identity(SSD1).
        digests, installed = gate.state()
        assert not installed
        (decision,) = digests
        assert len(decision) == 32 and any(decision)
        gate.release.set()

        def published():
            # Keep the failed leader offline until its peers have published
            # the new routing map on the same committed decision.
            current = cluster.metadata_leader_id_once(request_timeout_s=1)
            if current is None:
                return False
            assert current != leader
            try:
                response = cluster.metadata_snapshot_response(
                    current - 1, request_timeout_s=3
                )
            except (requests.ConnectionError, requests.Timeout):
                return False
            response.raise_for_status()
            groups = set(cover(response.json()))
            if groups == set(original):
                assert cover(response.json()) == original
                return False
            assert set(original) < groups and len(groups) == len(original) + 1
            assert gate.state() == ({decision}, groups)
            return True

        assert wait_until(published, timeout_s=180, interval_s=0.5), (
            gate.state(),
            split_errors(cluster),
        )
    finally:
        if freeze:
            freeze.release.set()
        gate.release.set()
        cluster.restart_crashed_node(metadata=True, index=leader - 1)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["split_decision"], indirect=True)
def test_hourly_split_metadata_decision_recovery(rollback_cluster, owner_link_fault):
    run_split(rollback_cluster, "distributed", decision_fault=owner_link_fault)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["split_freeze_election"], indirect=True)
def test_hourly_split_metadata_freeze_recovery(rollback_cluster, owner_link_fault):
    run_split(rollback_cluster, "distributed", freeze_fault=owner_link_fault)


@pytest.fixture
@e2e_resource("antfly_process")
def debt_cluster(owner_link_fault, monkeypatch, request):
    # Seed normally. Enable the confirmed-coordinator log before spawning.
    owner_link_fault.heal()
    monkeypatch.setenv("ANTFLY_HOURLY_RETIREMENT", "1")
    return request.getfixturevalue("split_cluster")


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the isolated Raft qualification cluster",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
def test_hourly_split_outstanding_commit(debt_cluster, owner_link_fault):
    try:
        run_split(debt_cluster, "distributed", debt_fault=owner_link_fault)
    finally:
        owner_link_fault.heal()


class DebtGate(FreezeGate):
    """Keep a neighboring participant unresolved after the first group's COMMIT."""

    def __init__(self, cluster, fault, table, source):
        self.cluster = cluster
        self.fault = fault
        self.block_original = fault.block
        self.barriers = set()
        self.retirement_responses = Counter()
        super().__init__(fault, table, source)
        with fault.lock:
            fault.require_durable_decision = True
            fault.healed = False
            fault.hits.clear()

    def block(self, index, body):
        if self.matches(body):
            action = _install_action(body)
            if action in ("successor", "copy", "freeze"):
                self.successor.set()
            if action == "barrier":
                with self.lock:
                    self.barriers.add(int(body["group"]))
            return False
        # Let the split source update before its copy. This isolates the
        # table-wide drain from a source delta racing a frozen copy.
        identity = self.fault.transaction_identity(body)
        if identity and int(identity[1]) == self.source:
            return False
        # OwnerLinkFault matches /txn-resolve status=committed only for
        # followers of a txn with a successful coordinator resolution.
        return self.block_original(index, body)

    def observe(self, index, body, response):
        super().observe(index, body, response)
        if self.matches(body) and _install_action(body) == "retire":
            key = (int(body["group"]), index, response.status_code)
            with self.lock:
                self.retirement_responses[key] += 1

    def response_counts(self):
        with self.lock:
            return self.retirement_responses.most_common(18)

    def terminals(self):
        return cluster_terminal_events(self.cluster.data_log_paths)

    def hold_commit(self, name, docs, *, base=None, proposal=False, lost_ack=False):
        # A data frontend can serve a local participant without an RPC.
        # Use a metadata-only frontend so even BEGIN crosses the proxy.
        if base is None:
            base = self.cluster.metadata_leader_public_url(timeout_s=30)
        response = requests.post(
            f"{base}/tables/{name}/batch",
            json={"inserts": docs, "sync_level": "propose" if proposal else "write"},
            headers={"Connection": "close"},
            timeout=60,
        )
        if proposal and not lost_ack:
            assert response.status_code == 202, response.text[:256]
            assert response.json()["revision_token"].startswith("rev3_")
            # Delivery starts asynchronously on a different process.
            assert wait_until(self.fault.observed, timeout_s=30, interval_s=0.1)
        assert self.fault.observed(), self.fault.transaction_observations
        with self.fault.lock:
            assert len(self.fault.committed_decisions) == 1
        assert response.status_code == 202, (response.status_code, response.text[:512])
        body = response.json()
        assert body["status"] == "committed_pending" and body["inserted"] == len(docs)

        # The only other distributed commit is the seed. Compare hashed
        # identities across owner logs, including duplicate replica traces.
        def outstanding():
            events = self.terminals()
            commits = {key for key, phase in events if phase == b"commit"}
            pending = commits - {key for key, phase in events if phase == b"retire"}
            return pending if len(commits) == 2 and len(pending) == 1 else None

        pending = wait_until(outstanding, timeout_s=10, interval_s=0.1)
        assert pending, self.terminals()
        (self.debt,) = pending
        return body.get("revision_token")

    def require_rollback(self, original, cover):
        def rolled_back():
            assert not self.successor.is_set(), "advanced to copy with outstanding debt"
            assert (self.debt, b"retire") not in self.terminals()
            if self.receipts() != set(original):
                return False
            leader = self.cluster.metadata_leader_id_once(request_timeout_s=1)
            if leader is None:
                return False
            snapshot = self.cluster.metadata_snapshot(leader - 1, request_timeout_s=3)
            assert cover(snapshot) == original
            return all(
                int(row["source_group_id"]) != self.source
                or row["phase"] == "rolled_back"
                for row in snapshot["split_transitions"]
            )

        assert wait_until(rolled_back, timeout_s=60, interval_s=0.25), (
            self.barriers,
            self.receipts(),
            self.response_counts(),
            split_errors(self.cluster),
        )
        assert self.barriers == set(original)
        self.fault.heal()
        assert not self.successor.is_set()
        assert wait_until(
            lambda: (self.debt, b"retire") in self.terminals(),
            timeout_s=90,
            interval_s=0.25,
        ), (self.terminals(), split_errors(self.cluster))


def test_split_faults_recognize_tagged_statement_install_actions():
    def request(action, group=11, digest=None):
        path = f"/internal/v1/groups/{group}/tables/docs/statement-install"
        body = {
            "group": group,
            "table": "docs",
            "table_id": 7,
            "digest": [255] * 32 if digest is None else digest,
            "action": {action: {}},
        }
        return recovery.parse_owner_control(json.dumps(body).encode(), path)

    def reply(payload, status=200):
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(payload).encode()
        return response

    fault = recovery.OwnerLinkFault("split_freeze_election")
    gate = ElectionFreezeGate(fault, 7, 11)
    freeze = request("freeze")
    assert not fault.block(0, request("freeze", group=22))
    assert not fault.block(0, {**freeze, "table_id": 8})
    assert not fault.block(0, {**freeze, "action": {"freeze": {}, "retire": {}}})
    assert not gate.blocked.is_set()

    copy = request("copy")
    assert not fault.block(1, copy)
    fault.observe_response(1, copy, reply({"copy": {"sequence": 4}}))
    assert fault.block(0, freeze)
    assert gate.blocked.is_set() and gate.digests == {bytes([255] * 32)}
    assert (gate.copied_by, gate.copied_sequence) == (1, 4)
    gate.release.set()
    assert not fault.block(2, freeze)
    fault.observe_response(2, freeze, reply({"advanced": {"sequence": 5}}))
    assert gate.advanced.is_set() and gate.advanced_sequence == 5
    assert not gate.moved.is_set()
    fault.observe_response(2, request("retire"), reply({"retired": {}}, 503))
    assert not gate.receipts()
    fault.observe_response(2, request("retire"), reply({"retired": {}}))
    assert gate.receipts() == {11}

    successor = request("successor", group=22, digest="d" * 32)
    assert fault.block(2, successor)
    gate.decision.release.set()
    assert not fault.block(2, successor)
    fault.observe_response(2, successor, reply({"successor": {}}))
    assert gate.decision.state() == ({b"d" * 32}, {22})

    rollback = recovery.OwnerLinkFault("split_freeze")
    source = FreezeGate(rollback, 7, 11)
    assert rollback.block(0, freeze)
    source.release.set()
    assert not rollback.block(2, freeze)
    rollback.observe_response(2, freeze, reply({"moved": {}}))
    assert source.moved.is_set() and not source.advanced.is_set()
    assert not rollback.block(2, successor)
    assert source.successor.is_set()

    debt = recovery.OwnerLinkFault("transaction_resolve")
    pending = DebtGate(None, debt, 7, 11)
    assert not debt.block(0, request("barrier"))
    assert pending.barriers == {11} and not pending.successor.is_set()
    assert not debt.block(2, copy)
    assert pending.successor.is_set()


def run_split(
    cluster,
    seed,
    fault=None,
    *,
    advance=False,
    replace_leader=False,
    decision_fault=None,
    freeze_fault=None,
    debt_fault=None,
    lost_replies=None,
    completion_fault=None,
):
    name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", name)
    assert cluster.host == "127.0.0.1"
    urls = [f"{url}/tables/{name}" for url in cluster.data_api_urls]
    field = {"type": "string", "x-antfly-field": {"type": "date", "sortable": True}}
    schema = {"type": "object", "properties": {"at": field, "other": field}}
    config = {
        "num_shards": 3,
        "schema": {
            "default_type": "trip",
            "document_schemas": {"trip": {"schema": schema}},
        },
        "indexes": {
            "counts": {
                "type": "algebraic",
                "derive_from_schema": True,
                "aggregates": [
                    {"name": "h", "op": "count", "time": "at", "bucket": "hour"}
                ],
            }
        },
    }
    hours = [f"2026-12-01T{hour:02}:00:00Z" for hour in range(24)]
    bounds = {
        "field": "at",
        "start": hours[0],
        "end": "2026-12-02T00:00:00Z",
        "inclusive_start": True,
        "inclusive_end": False,
    }
    query = {
        "limit": 0,
        "count": True,
        "profile": True,
        "query": {"bool": {"filter": [bounds]}},
        "aggregations": {
            "h": {
                "type": "date_histogram",
                "field": "at",
                "calendar_interval": "hour",
                "min_doc_count": 1,
            }
        },
    }
    # Force both a retained and a transferred key on the split range.
    boundary = "doc:024"
    keys = [f"doc:{i:03d}" for i in range(48)] + ["0:low", "z:high", "愛"]
    windows = {}

    with requests.Session() as s:
        s.headers["Connection"] = "close"
        backup._create_cluster_table_when_admitted(cluster, s, name, config)

        def topology(count):
            observed = wait_until(
                lambda: cluster.fully_replicated_topology(name, shard_count=count),
                timeout_s=180,
                interval_s=0.5,
            )
            if observed is None:
                # A terminal split can disappear from the transition list
                # before every replica reports the new cover. Distinguish
                # rollback, missing placements and stale health reports.
                for node, snap in enumerate(cluster.last_metadata_snapshots, 1):
                    if not snap:
                        print("missing metadata snapshot", node, flush=True)
                        continue
                    groups = {row["group_id"] for row in snap.get("ranges", [])}
                    placements = Counter(
                        intent["record"]["group_id"]
                        for intent in snap.get("placement_intents", [])
                        if intent.get("record")
                    )
                    health = {
                        row["group_id"]: (
                            row.get("leader_known"),
                            row.get("voter_count_known"),
                            row.get("voter_count"),
                            row.get("healthy_voter_reports"),
                        )
                        for row in snap.get("merged_group_statuses", [])
                    }
                    print(
                        "split topology",
                        node,
                        [(g, placements[g], health.get(g)) for g in sorted(groups)],
                        [row.get("phase") for row in snap.get("split_transitions", [])],
                        flush=True,
                    )
                raise AssertionError((count, activation_errors(cluster)))
            return observed

        table_id, before = topology(3)
        # A pending CREATE has already been resolved. The first query
        # must see the installed timeline without warming any owner.
        response = s.post(urls[0] + "/query", json=query, timeout=10)
        assert fresh_roster(response, len(before)) == before

        def write(tag, batch_keys=keys):
            docs = {
                key: {"at": hours[2 * tag], "other": hours[2 * tag + 1]}
                for key in batch_keys
            }
            endpoint = urls[tag % 3]
            completion = None
            if completion_fault and tag == 3:
                # Every participant must be observed on the wire. The
                # metadata frontend cannot short-circuit a local owner.
                endpoint = (
                    cluster.metadata_leader_public_url(timeout_s=30) + f"/tables/{name}"
                )
                completion = CompletionGate(completion_fault)
            response = s.post(
                endpoint + "/batch",
                json={"inserts": docs, "sync_level": "full_index"},
                timeout=60,
            )
            assert response.status_code in (200, 201), (
                response.status_code,
                response.text[:512],
            )
            body = response.json()
            assert body["status"] == "committed" and body["inserted"] == len(
                batch_keys
            ), body
            assert not body.get("failure") and not body.get("failed"), body
            if completion:
                completion.verify()

        def verify(tag, groups, *, unchanged=0):
            # Check the indexed histogram alone, then the matching odd
            # hour from primary rows in a compound statement.
            for offset, compound in enumerate((False, True), start=1):
                aggs = query["aggregations"].copy()
                if compound:
                    aggs["x"] = dict(aggs["h"], field="other")
                response = s.post(
                    urls[(tag + offset) % 3] + "/query",
                    json=dict(query, aggregations=aggs),
                    timeout=30,
                )
                assert response.status_code == 200, (
                    tag,
                    response.status_code,
                    response.text[:512],
                    activation_errors(cluster),
                )
                assert fresh_roster(response, len(groups)) == groups
                body = response.json()
                row = body.get("responses", [body])[0]
                record_tag_time(
                    windows, tag, int(row["profile"]["statement_read_time"])
                )
                total = row["hits"]["total"]
                assert total["relation"] == "exact" and total["value"] == len(keys), (
                    total
                )
                for key in aggs:
                    buckets = row["aggregations"][key]["buckets"]
                    shift = int(key == "x")
                    expected = {hours[2 * tag + shift]: len(keys) - unchanged}
                    if unchanged:
                        expected[hours[shift]] = unchanged
                    assert not list(histogram_errors(key, buckets, expected)), (
                        tag,
                        key,
                        buckets,
                        expected,
                    )

        print("split activated", flush=True)
        if seed == "distributed":
            write(0)
        else:
            write(0, keys[:48])
            for key in keys[48:]:
                write(0, [key])
        verify(0, before)
        leader = cluster.metadata_leader_id(timeout_s=30)
        assert leader is not None
        snapshot = cluster.metadata_snapshot(leader - 1, request_timeout_s=5)
        physical = next(
            table["name"]
            for table in snapshot["tables"]
            if int(table["table_id"]) == table_id
        )
        parent = next(
            row
            for row in snapshot["ranges"]
            if int(row["table_id"]) == table_id
            and row["start_key"] <= "doc:000"
            and (row["end_key"] is None or row["end_key"] > "doc:047")
        )
        assert int(parent["group_id"]) in before

        def cover(snap):
            return {
                int(row["group_id"]): (row["start_key"], row["end_key"])
                for row in snap["ranges"]
                if int(row["table_id"]) == table_id
            }

        source = int(parent["group_id"])
        original = cover(snapshot)
        if fault:
            gate = FreezeGate(fault, table_id, source)
        if freeze_fault:
            freeze = ElectionFreezeGate(freeze_fault, table_id, source)
        if lost_replies:
            reply_gate = DecisionGate(lost_replies, table_id, lose_first_reply=True)
        if decision_fault:
            decision_gate = DecisionGate(decision_fault, table_id)
        if debt_fault:
            debt_gate = DebtGate(cluster, debt_fault, table_id, source)
            debt_gate.hold_commit(
                name, {key: {"at": hours[2], "other": hours[3]} for key in keys}
            )
        admin = cluster.metadata_admin_urls
        _metadata_mutation_once(
            [admin[leader - 1], *[url for url in admin if url != admin[leader - 1]]],
            "POST",
            f"/internal/v1/tables/{quote(physical, safe='')}/split",
            operation="hourly split",
            json_body={"split_key": boundary},
        )
        print("split requested", flush=True)
        if fault:
            if advance:
                # Keep the parent writable after the copy has been attested.
                # A multi-shard BEGIN would hit the topology fence instead.
                changed = (boundary, "doc:025", "doc:047")
                try:
                    assert gate.blocked.wait(180), split_errors(cluster)
                    assert gate.copied_by in (0, 1, 2)
                    baseline = gate.copied_sequence
                    assert baseline is not None
                    assert not gate.advanced.is_set() and not gate.moved.is_set()
                    write(1, changed)
                    assert not gate.successor.is_set()
                    if replace_leader:
                        replace_before_seal(cluster, gate, original, cover)
                finally:
                    gate.release.set()

                def observed_advance():
                    assert not gate.moved.is_set(), "owner changed before cursor proof"
                    assert not gate.successor.is_set(), "published an overtaken copy"
                    return gate.advanced.is_set()

                assert wait_until(observed_advance, timeout_s=60, interval_s=0.2), (
                    baseline,
                    gate.receipts(),
                    split_errors(cluster),
                )
                assert gate.advanced_sequence > baseline
            else:
                interrupt_freeze(cluster, gate, before)

            def recovered():
                assert not gate.successor.is_set()
                if gate.receipts() != before:
                    return False
                if cluster.fully_replicated_topology(name, shard_count=3) != (
                    table_id,
                    before,
                ):
                    return False
                for snap in cluster.last_metadata_snapshots:
                    assert cover(snap) == original
                    if any(
                        int(row["source_group_id"]) == source
                        and row["phase"] != "rolled_back"
                        for row in snap["split_transitions"]
                    ):
                        return False
                return True

            assert wait_until(recovered, timeout_s=180, interval_s=0.5), (
                gate.receipts(),
                split_errors(cluster),
            )
            if advance:
                # Require the boundary and later updates to survive rollback
                # before overwriting all original groups in one transaction.
                assert not gate.moved.is_set()
                verify(1, before, unchanged=len(keys) - len(changed))
                write(2)
                verify(2, before)
            else:
                verify(0, before)
                write(1)
                verify(1, before)
            assert not gate.successor.is_set()
            return
        if freeze_fault:
            interrupt_decision(cluster, freeze.decision, original, cover, freeze=freeze)
        if decision_fault:
            interrupt_decision(cluster, decision_gate, original, cover)
        if debt_fault:
            debt_gate.require_rollback(original, cover)
            verify(1, before)
            write(2)
            verify(2, before)
            return
        successor_id, after = topology(4)
        assert successor_id == table_id and before < after
        if freeze_fault:
            assert freeze.decision.state()[1] == after
            assert not freeze.receipts()
        if lost_replies:
            reply_gate.verify(after)
        # The new placement must cover exactly the requested suffix.
        (daughter,) = after - before
        for snap in cluster.last_metadata_snapshots:
            ranges = cover(snap)
            assert ranges[source] == (parent["start_key"], boundary)
            assert ranges[daughter] == (boundary, parent["end_key"])
        # Missing migrated rows must fail before the first overwrite.
        print("split published", flush=True)
        verify(0, after)
        for tag in range(1, 4):
            write(tag)
            verify(tag, after)
