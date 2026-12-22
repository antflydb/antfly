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

import os
import re

import pytest
import requests
import test_backup_restore as backup
import test_hourly_split as split
from helpers import wait_until
from test_hourly_failover import activation_errors, hourly_fixture
from test_hourly_statement import activated_read, histogram_errors

owner_link_fault = split.owner_link_fault
split_cluster = split.split_cluster
debt_cluster = split.debt_cluster
three_by_three_backup_cluster = backup.three_by_three_backup_cluster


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

    def participant(self):
        with self.fault.lock:
            (decision,) = self.fault.committed_decisions
            coordinator = self.fault.transaction_coordinators[decision]
        with self.lock:
            assert {txn for txn, _ in self.blocked_resolutions} == {decision}
            groups = {group for _, group in self.blocked_resolutions}
            assert coordinator not in groups
            return min(map(int, groups))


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


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the opt-in timeline qualification binary",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
def test_hourly_committed_participant_loss(debt_cluster, owner_link_fault):
    exercise_participant_loss(debt_cluster, owner_link_fault)


@pytest.mark.skipif(
    os.getenv("ANTFLY_E2E_QUEPAXA") != "1"
    or not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the opt-in mounted timeline qualification binary",
)
@pytest.mark.parametrize("owner_link_fault", ["transaction_resolve"], indirect=True)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [{"backend": "quepaxa", "data_node_count": 7}],
    indirect=True,
)
def test_disjoint_completion(owner_link_fault, three_by_three_backup_cluster):
    # Install proxies before creating the cluster. Six voters host two
    # disjoint groups. A seventh frontend owns neither participant.
    cluster = three_by_three_backup_cluster
    owner_link_fault.heal()
    cluster._enroll_store_roots()
    exercise_participant_loss(cluster, owner_link_fault, disjoint=True)


def exercise_participant_loss(cluster, owner_link_fault, *, disjoint=False):
    name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", name)
    assert cluster.host == "127.0.0.1"
    config, table, query = hourly_fixture(name)
    if disjoint:
        config["num_shards"] = 2
    urls = [url + table for url in cluster.data_api_urls]
    keys = ["a", "m", "z", "愛", "\x07", "ѐ"]
    first, second = "2026-12-01T08:00:00Z", "2026-12-01T09:00:00Z"

    with requests.Session() as session:
        session.headers["Connection"] = "close"
        backup._create_cluster_table_when_admitted(cluster, session, name, config)
        table_id, groups = wait_until(
            lambda: cluster.fully_replicated_topology(
                name, shard_count=config["num_shards"]
            ),
            timeout_s=180,
            interval_s=0.5,
        )

        frontend = None
        if disjoint:
            voters = {group: set() for group in groups}
            for intent in cluster.last_metadata_snapshots[0]["placement_intents"]:
                record = intent["record"]
                group = int(record["group_id"])
                if group in voters:
                    voters[group].add(int(record["local_node_id"]))
            left, right = voters.values()
            assert left.isdisjoint(right), voters
            (frontend,) = set(cluster.data_node_ids) - left - right

        def active():
            response = session.post(urls[0] + "/query", json=query, timeout=10)
            state = activated_read(response, len(groups))
            assert state in ("legacy", "active"), state
            return state == "active"

        assert wait_until(active, timeout_s=90, interval_s=0.25), activation_errors(
            cluster
        )

        def verify(node, hour):
            response = session.post(urls[node] + "/query", json=query, timeout=30)
            assert activated_read(response, len(groups)) == "active"
            body = response.json()
            result = body.get("responses", [body])[0]
            assert {int(row["group_id"]) for row in result["shard_reads"]} == groups
            total = result["hits"]["total"]
            assert total["relation"] == "exact" and total["value"] == len(keys)
            buckets = result["aggregations"]["h"]["buckets"]
            assert not list(histogram_errors("h", buckets, {hour: len(keys)})), buckets
            return int(result["profile"]["statement_read_time"])

        docs = {key: {"at": first} for key in keys}
        seed = session.post(
            urls[0] + "/batch",
            json={"inserts": docs, "sync_level": "full_index"},
            timeout=60,
        )
        assert seed.status_code in (200, 201), seed.text[:512]
        assert seed.json()["status"] == "committed"
        baseline = verify(1, first)

        gate = ParticipantGate(cluster, owner_link_fault, table_id)
        try:
            # Establish the retired seed before the second decision so a
            # lagging seed cannot be mistaken for the pending transaction.
            assert wait_until(gate.seed_retired, timeout_s=30, interval_s=0.25), (
                gate.terminals()
            )
            gate.hold_commit(
                name,
                {key: {"at": second} for key in keys},
                base=cluster.data_api_urls[frontend - 4] if disjoint else None,
            )
            participant = gate.participant()
            assert participant in groups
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
                    assert verify(index, second) > baseline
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
                owner_link_fault.heal()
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
