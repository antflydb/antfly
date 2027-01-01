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

"""Run identical client operations on four real, isolated server deployments.

The standalone catalog supports ordinary graphs but rejects DAG constraints.
Table-scoped HA rejects online index DDL, and a promoted standby without a
replacement can recover existing receipts but cannot accept fresh mutations.
"""

import json
import os
import secrets
import shutil
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, replace
from functools import partial
from pathlib import Path

import conftest as harness
import pytest
import requests
import test_backup_restore as distributed
import test_standby as ha
from helpers import wait_until
from replication_recovery_workload import RECOVERY_SCHEMA, withhold_batch_reply

pytestmark = pytest.mark.e2e_resource("antfly_process")
all_backends = pytest.mark.parametrize(
    "replication_backend",
    [
        "standalone",
        pytest.param("hot_standby", marks=pytest.mark.ha_standby),
        "raft",
        "quepaxa",
    ],
    indirect=True,
)


def _get(session, url, **params):
    """Wait through election or mount delays, never through a stale 200."""

    def read():
        try:
            response = session.get(url, params=params, timeout=5)
        except (requests.ConnectionError, requests.Timeout):
            return None
        if response.status_code in (503, 504):
            return None
        assert response.status_code == 200, (url, response.status_code, response.text)
        return response

    response = wait_until(read, timeout_s=45, interval_s=0.2)
    assert response is not None, f"no authoritative read from {url}"
    return response


@dataclass
class ReplicationBackend:
    name: str
    owner: (
        harness.StandaloneAntflyServer
        | ha.HACluster
        | distributed.ThreeByThreeBackupCluster
    )
    session: requests.Session
    api_url: str
    table: str
    group: int

    @property
    def supports_dag(self):
        return self.name in ("raft", "quepaxa")

    @property
    def confirm_write(self):
        if self.name == "hot_standby":
            return partial(ha._wait_for_batch_durability, self.owner)
        return None

    def batch(self, payload, *, key=None, lose_reply=False):
        if key and not key.startswith("windowed-v1."):
            key = f"{self.group}:{key}"
        headers = {"Idempotency-Key": key} if key else None
        if lose_reply:
            return withhold_batch_reply(
                self.session, self.api_url, self.table, payload, headers=headers
            )
        return self.session.post(
            f"{self.api_url}/tables/{self.table}/batch",
            headers=headers,
            json=payload,
            timeout=30,
        )

    def lookup(self, key, *, mounting=False):
        url = self.api_url + harness.lookup_key_path(self.table, key)
        if mounting:
            response = _get(self.session, url, consistency="read_index")
        else:
            response = self.session.get(
                url, params={"consistency": "read_index"}, timeout=10
            )
            assert response.status_code == 200, (response.status_code, response.text)
        return response.json(), response.headers["X-Antfly-Version"]

    def seed(self, rows):
        if self.name == "hot_standby":
            ha._write_and_wait_for_standby_durability(self.owner, self.table, rows)
        elif self.name == "standalone":
            response = self.batch({"sync_level": "write", "inserts": rows})
            assert response.status_code == 201, response.text
        else:
            distributed._seed_cluster_docs_when_writable(
                self.owner, self.session, self.table, rows
            )
        for key, row in rows.items():
            assert self.lookup(key)[0] == row

    def restart(self):
        if self.name == "standalone":
            self.owner.pause(crash=True)
            self.owner.resume()
        elif self.name == "hot_standby":
            self.api_url = _promote_applied_standby(self.owner, self.table)
        else:
            # Neither the original gateway nor its in-memory decisions survive.
            self.owner.restart_cold_majority(metadata=True, voters=(1, 2))
            self.owner.restart_cold_majority(metadata=False, voters=(1, 2))
            self.api_url = self.owner.data_api_urls[1]
        assert _public_group(self.session, self.api_url, self.table) == self.group

    def activate_graph(self):
        url = f"{self.api_url}/tables/{self.table}/indexes/taxonomy"
        edge = {"name": "parent", "field": "parents"}
        graph = {"type": "graph", "edge_types": [{**edge, "topology": "dag"}]}
        response = self.session.post(url, json=graph, timeout=30)
        if self.name == "hot_standby":
            assert response.status_code == 503, response.text
            assert response.json()["code"] == "ha_mutation_not_replicated"
            assert response.json()["surface"] == "table_index"
            assert self.session.get(url, timeout=10).status_code == 404
            return
        if self.name == "standalone":
            assert response.status_code == 400, response.text
            assert self.session.get(url, timeout=10).status_code == 404
            graph = {"type": "graph", "edge_types": [edge]}
            response = self.session.post(url, json=graph, timeout=30)
        assert response.status_code == 201, response.text

        def ready():
            status = self.session.get(url, timeout=10)
            if status.status_code in (404, 503):
                return None
            assert status.status_code == 200, status.text
            return harness.ready_index_status(status.json(), until="queryable")

        assert wait_until(ready, timeout_s=120), self.owner.debug_logs()


def _public_group(session, api_url, table):
    (group,) = _get(session, f"{api_url}/tables/{table}").json()["shards"]
    return int(group)


def _assert_remote_apply(cluster, lsn):
    ha._wait_for_primary_slot_applied(cluster, cluster.standby.node_id, lsn)
    policy = ha._sync_policy("remote_apply", standby_name=cluster.standby.node_id)
    gate = cluster.primary.admin_post(
        "/commit/check",
        {"target_lsn": lsn, "sync_policy": policy},
    )["gate"]
    assert gate["action"] == "acknowledge", gate
    durability = gate["durability"]
    assert gate["target_lsn"] == durability["target_lsn"] == lsn
    assert durability["status"] == "satisfied" and durability["mode"] == "remote_apply"
    assert durability["satisfied_count"] == durability["required_count"] == 1
    assert durability["progress_lsn"] >= lsn


def _assert_promotion_fence(record, request):
    parent = request["identity"]
    assert record["identity"] == {
        **parent,
        "timeline_id": request["new_timeline_id"],
        "epoch": request["new_epoch"],
    }
    assert record["parent_timeline_id"] == parent["timeline_id"]
    assert record["parent_epoch"] == parent["epoch"]
    for field in (
        "old_primary_id",
        "promoted_node_id",
        "generation",
        "new_timeline_id",
        "new_epoch",
        "required_lsn",
        "observed_lsn",
    ):
        assert record[field] == request[field], field
    assert record["forced"] is False and record["token"]


def _promote_applied_writer(cluster, *, acknowledged_lsn=0):
    """Verify the frozen RemoteApply prefix before testing any public listener."""
    primary, standby = cluster.primary, cluster.standby
    lsn = ha._primary_lsn(cluster)
    assert lsn >= acknowledged_lsn
    ha._wait_for_standby_applied(cluster, lsn)
    _assert_remote_apply(cluster, lsn)
    standby.restart()
    ha._wait_for_standby_applied(cluster, lsn, require_live_replication=True)
    fence = ha._promotion_fence_request(cluster, lsn)
    # Primary fence acquisition serializes with WAL append and acknowledgement.
    # A delayed write during restart can advance the tail beyond our observation.
    receipt = primary.admin_post("/fence", fence)["receipt"]
    tail = receipt["required_lsn"]
    assert tail >= lsn and tail == ha._primary_lsn(cluster)
    fence = ha._promotion_fence_request(cluster, tail)
    _assert_promotion_fence(receipt, fence)
    ha._wait_for_standby_applied(cluster, tail)
    _assert_remote_apply(cluster, tail)
    assert standby.admin_post("/fence", fence)["receipt"] == receipt
    result = standby.admin_post("/promotion/current-fence", {})
    assert result["fence_generation"] == receipt["generation"]
    assert result["fence_token"] == receipt["token"] and result["forced"] is False
    assessment = result["assessment"]
    assert assessment["required_lsn"] == tail
    assert assessment["received_lsn"] == assessment["applied_lsn"] == tail
    assert assessment["fencing_confirmed"] is True and assessment["safe"] is True
    assert assessment["force"] is False and assessment["data_loss_possible"] is False
    promotion = result["promotion"]
    assert promotion["node_id"] == standby.node_id
    assert promotion["old_identity"] == fence["identity"]
    assert promotion["new_identity"] == receipt["identity"]
    assert promotion["forced"] is False and promotion["data_loss_possible"] is False
    assert promotion["switch_lsn"] == tail + 1
    rejected = primary.admin_post(
        "/write/check", {"role": "primary", "expected_identity": ha._identity(cluster)}
    )
    assert rejected["decision"]["action"] == "reject_fenced_primary"
    return receipt


def _promote_applied_standby(cluster, table, *, acknowledged_lsn=0):
    _promote_applied_writer(cluster, acknowledged_lsn=acknowledged_lsn)
    ha._wait_for_promoted_primary_missing_lookup(cluster, table, "absent")
    return cluster.standby.url + ha.DB_API_ROOT


def _assert_recovered_writer(cluster, identity, tail):
    decision = ha._wait_for_promoted_write_check(
        cluster, {"role": "standby", "expected_identity": identity}
    )["decision"]
    assert decision["action"] == "open_promoted_primary"
    assert decision["role"] == "promoted_standby"
    assert decision["identity"] == identity
    assert decision["durable_lsn"] == tail + 1
    assert decision["next_lsn"] == tail + 2


def _binary():
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    assert Path(binary).is_file() and Path(binary).name == "antfly", binary
    return binary


@contextmanager
def _serving_backend(name, owner):
    table = "replication_conformance"
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        if name == "standalone":
            api_url = owner.api_url
            url = f"{api_url}/tables/{table}"
            created = session.post(url, json={"num_shards": 1}, timeout=30)
            created.raise_for_status()
            harness.observe_committed_create(
                table,
                created.json(),
                lambda: session.get(url, timeout=10),
                lambda response: response.json(),
                http_status=created.status_code,
            )
        elif name == "hot_standby":
            ha._bootstrap_table_standby(owner, table)
            api_url = owner.primary.url + ha.DB_API_ROOT
        else:
            distributed._create_cluster_table_when_admitted(
                owner, session, table, {"num_shards": 1}
            )
            assert wait_until(
                lambda: owner.fully_replicated_topology(table, shard_count=1),
                timeout_s=90,
            ), owner.debug_logs()
            api_url = owner.data_api_urls[0]
        group = _public_group(session, api_url, table)
        yield ReplicationBackend(name, owner, session, api_url, table, group)


@pytest.fixture
def replication_backend(request):
    name = request.param
    binary = _binary()
    if name == "standalone":
        owner = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0)
    elif name == "hot_standby":
        owner = ha.HACluster(binary)
    else:
        assert name in ("raft", "quepaxa")
        owner = distributed.ThreeByThreeBackupCluster(binary, backend=name)
    try:
        with _serving_backend(name, owner) as backend:
            yield backend
    finally:
        report = getattr(request.node, "rep_call", None)
        failed = report is None or report.failed
        close = owner.close if name == "hot_standby" else owner.stop
        close(test_failed=failed)


@pytest.fixture
def encrypted_replication_backend(request, monkeypatch):
    name = request.param
    if name in ("raft", "quepaxa"):
        start = request.getfixturevalue("protected_index_cluster")
        if name == "raft":
            monkeypatch.setenv("ANTFLY_RAFT_CHECKPOINT_ENTRIES", "12")
        with (
            start(
                name, data_health=name == "raft", transfer_key_id="statement-transfer"
            ) as owner,
            _serving_backend(name, owner) as backend,
        ):
            yield backend
        return

    assert name == "hot_standby"
    # HA relies on the mounted encrypted filesystem for its WAL files.
    mount = request.getfixturevalue("encrypted_owner_workspace")
    owner = ha.HACluster(_binary(), workspace=mount)
    try:
        ring = ha._auth_ring(owner.root, "metadata")
        monkeypatch.setenv("ANTFLY_STANDALONE_METADATA_KEYRING", str(ring))
        with _serving_backend(name, owner) as backend:
            yield backend
    finally:
        report = getattr(request.node, "rep_call", None)
        owner.close(test_failed=report is None or report.failed)
    if report and report.passed:
        from encrypted_volumes import record_volume_evidence

        record_volume_evidence(request)


def _increment(amount=1):
    return {
        "sync_level": "write",
        "transforms": [
            {
                "key": "source",
                "operations": [{"op": "$inc", "path": "$.counter", "value": amount}],
            }
        ],
    }


def _committed(response, *, ordinary=False):
    assert response.status_code == 201, response.text
    body = response.json()
    if ordinary:
        # A gateway can relay the owner's empty seed report.
        assert body.pop("seeds", []) == []
    assert body == {
        "status": "committed",
        "inserted": 0,
        "deleted": 0,
        "transformed": 1,
    }
    return response.json()


def _assert_payload_conflict(response):
    assert response.status_code == 409, response.text
    assert response.text == "Idempotency-Key was already used for a different batch"


def _assert_replay(backend, key, receipt, expected):
    before = backend.lookup("source")
    assert before[0] == expected
    assert _committed(backend.batch(_increment(), key=key)) == receipt
    assert backend.lookup("source") == before
    _assert_payload_conflict(backend.batch(_increment(8), key=key))
    assert backend.lookup("source") == before


@all_backends
def test_identified_increment_survives_lost_reply_and_restart(replication_backend):
    backend = replication_backend
    backend.seed({"source": {"counter": 0}})
    first = _committed(backend.batch(_increment(), key="acknowledged"))
    _assert_replay(backend, "acknowledged", first, {"counter": 1})

    # Same transform, distinct key. Only the harness observes its response.
    # The first client retry occurs after a cold restart or safe promotion.
    lost = _committed(backend.batch(_increment(), key="lost", lose_reply=True))
    before_restart = backend.lookup("source")
    assert before_restart[0] == {"counter": 2}
    backend.restart()
    assert backend.lookup("source", mounting=True) == before_restart
    _assert_replay(backend, "lost", lost, {"counter": 2})
    _assert_replay(backend, "acknowledged", first, {"counter": 2})


# The hot standby fixture does not support online schema changes.
@pytest.mark.parametrize(
    "replication_backend,windowed",
    [
        ("standalone", False),
        ("raft", False),
        ("quepaxa", False),
        ("quepaxa", True),
    ],
    indirect=["replication_backend"],
)
def test_identified_insert_replays_after_schema_change(replication_backend, windowed):
    backend = replication_backend
    original = {"sync_level": "write", "inserts": {"source": {"title": 1}}}

    def identity(name):
        if not windowed:
            return name
        issued = backend.session.post(
            f"{backend.api_url}/tables/{backend.table}/batch",
            headers={"Idempotency-Key": f"issue:{backend.group}"},
            json=original,
            timeout=30,
        )
        assert issued.status_code == 200, issued.text
        token = issued.json()["idempotency_key"]
        assert token.startswith("windowed-v1.")
        return token

    first_key = identity("before")
    fresh_key = identity("fresh")
    assert fresh_key != first_key
    lost = backend.batch(original, key=first_key, lose_reply=True)
    assert lost.status_code == 201, lost.text
    assert backend.lookup("source")[0] == {"title": 1}

    # Only the historical request violates the new schema.
    current = {"title": "current"}
    backend.seed({"source": current})
    url = f"{backend.api_url}/tables/{backend.table}"
    schema = {**RECOVERY_SCHEMA, "enforce_types": True}
    updated = backend.session.put(url + "/schema", json=schema, timeout=30)
    assert updated.status_code == 200, updated.text
    version = updated.json()["schema"]["version"]

    def migrated():
        info = _get(backend.session, url).json()
        return info["schema"]["version"] == version and not info.get("migration")

    assert wait_until(migrated, timeout_s=120, interval_s=0.2)
    if backend.supports_dag:
        # Retry through a different ingress, including the forwarded check.
        backend.api_url = backend.owner.data_api_urls[1]
    before = backend.lookup("source")
    assert before[0] == current
    replay = backend.batch(original, key=first_key)
    assert replay.status_code == 201, replay.text
    assert replay.content == lost.content
    assert backend.lookup("source") == before

    changed = {"sync_level": "write", "inserts": {"source": {"title": 2}}}
    _assert_payload_conflict(backend.batch(changed, key=first_key))
    fresh = backend.batch(original, key=fresh_key)
    assert fresh.status_code == 400, fresh.text
    assert fresh.text == "invalid batch request"
    assert backend.lookup("source") == before
    # A schema rejection must not consume an id or reserve an authority.
    valid = {"sync_level": "write", "inserts": {"source": {"title": "ok"}}}
    accepted = backend.batch(valid, key=fresh_key)
    assert accepted.status_code == 201, accepted.text
    assert backend.lookup("source")[0] == {"title": "ok"}


class _ConcurrentBatch:
    """Keep both HTTP requests in flight before either body can complete."""

    def __init__(self, payload, barrier):
        self.body = json.dumps(payload).encode()
        self.barrier = barrier

    def __len__(self):
        # Preserve normal Content-Length framing despite streaming the body.
        return len(self.body)

    def __iter__(self):
        yield self.body[:-1]
        self.barrier.wait(timeout=15)
        yield self.body[-1:]


def _submit_concurrently(backend, url, payload, barrier, key=None):
    headers = {"Content-Type": "application/json"}
    if key is not None:
        headers["Idempotency-Key"] = f"{backend.group}:{key}"
    with requests.Session() as client:
        client.headers.update(backend.session.headers)
        client.auth = backend.session.auth
        client.cookies.update(backend.session.cookies)
        return client.post(
            f"{url}/tables/{backend.table}/batch",
            headers=headers,
            data=_ConcurrentBatch(payload, barrier),
            allow_redirects=False,
            timeout=30,
        )


def _race_increments(backend, key, other_amount):
    peer = backend.api_url
    if backend.name in ("raft", "quepaxa"):
        peer = backend.owner.data_api_urls[2]
        assert peer != backend.api_url
        assert _public_group(backend.session, peer, backend.table) == backend.group
    barrier = threading.Barrier(2)

    def submit(url, amount):
        return _submit_concurrently(backend, url, _increment(amount), barrier, key)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(submit, backend.api_url, 1)
        second = pool.submit(submit, peer, other_amount)
        return first.result(), second.result()


@all_backends
def test_concurrent_ordinary_increments_survive_recovery(replication_backend):
    """Every caller submits once, even when contenders advance the same shard."""
    backend = replication_backend
    clients = 16
    backend.seed({"source": {"counter": 0, "sum": 0}})
    gateways = [backend.api_url]
    if backend.name in ("raft", "quepaxa"):
        gateways = backend.owner.data_api_urls
        for gateway in gateways:
            assert (
                _public_group(backend.session, gateway, backend.table) == backend.group
            )

    def burst(urls, offset):
        barrier = threading.Barrier(clients)

        def submit(i):
            payload = _increment()
            # Together with the count, distinct powers of two detect a lost
            # increment even when another caller's increment was duplicated.
            payload["transforms"][0]["operations"].append(
                {"op": "$inc", "path": "$.sum", "value": 1 << (offset + i)}
            )
            return _submit_concurrently(backend, urls[i % len(urls)], payload, barrier)

        with ThreadPoolExecutor(max_workers=clients) as pool:
            responses = list(pool.map(submit, range(clients)))
        for response in responses:
            if response.status_code == 503 and backend.confirm_write is not None:
                backend.confirm_write(response)
            else:
                _committed(response, ordinary=True)
        count = offset + clients
        result = backend.lookup("source")
        assert result[0] == {"counter": count, "sum": (1 << count) - 1}
        return result

    burst([backend.api_url], 0)
    committed = burst(gateways, clients)
    backend.restart()
    assert backend.lookup("source", mounting=True) == committed


@all_backends
def test_concurrent_identified_increment_survives_recovery(replication_backend):
    backend = replication_backend
    backend.seed({"source": {"counter": 0}})
    _, seed_version = backend.lookup("source")
    key = "concurrent-increment"
    first, duplicate = _race_increments(backend, key, 1)
    receipt = _committed(first)
    assert _committed(duplicate) == receipt
    committed = backend.lookup("source")
    assert committed[0] == {"counter": 1}
    assert committed[1] != seed_version

    replay, collision = _race_increments(backend, key, 8)
    assert _committed(replay) == receipt
    _assert_payload_conflict(collision)
    assert backend.lookup("source") == committed

    # Compare the exact row and version before any recovery request can
    # reconstruct a receipt or accidentally apply another increment.
    backend.restart()
    assert backend.lookup("source", mounting=True) == committed
    _assert_replay(backend, key, receipt, committed[0])


@all_backends
def test_identified_increment_across_graph_admission(replication_backend):
    backend = replication_backend
    backend.seed({"source": {"counter": 0, "parents": ["target"]}, "target": {}})
    lost = _committed(backend.batch(_increment(), key="before", lose_reply=True))
    prior = backend.lookup("source")
    backend.activate_graph()
    empty = backend.batch({"sync_level": "write", "inserts": {}})
    assert empty.status_code == 201, empty.text
    assert empty.json() == {
        "status": "committed",
        "inserted": 0,
        "deleted": 0,
        "transformed": 0,
    }
    assert backend.lookup("source") == prior
    _assert_replay(backend, "before", lost, {"counter": 1, "parents": ["target"]})
    after = _committed(backend.batch(_increment(), key="after"))
    _assert_replay(backend, "after", after, {"counter": 2, "parents": ["target"]})
    if backend.supports_dag:
        cycle = {"sync_level": "write", "inserts": {"target": {"parents": ["source"]}}}
        rejected = backend.batch(cycle, key="cycle")
        assert rejected.status_code == 409, rejected.text
        assert rejected.json()["code"] == "graph_cycle"
        retry = backend.batch(cycle, key="cycle")
        assert retry.status_code == 409 and retry.json() == rejected.json()
        assert backend.lookup("target")[0] == {}

    # Cold recovery must distinguish the two decisions from each other
    # and from the current graph policy. Neither retry rewinds the row.
    current = backend.lookup("source")
    backend.restart()
    assert backend.lookup("source", mounting=True) == current
    _assert_replay(backend, "before", lost, current[0])
    _assert_replay(backend, "after", after, current[0])
    if backend.supports_dag:
        again = backend.batch(cycle, key="cycle")
        assert again.status_code == 409 and again.json() == rejected.json()
        assert backend.lookup("target")[0] == {}


@all_backends
def test_concurrent_statement_consistency(replication_backend):
    from statement_conformance import assert_concurrent_statement_consistency

    backend = replication_backend
    assert_concurrent_statement_consistency(
        backend.session,
        backend.api_url,
        backend.table,
        confirm_write=backend.confirm_write,
    )


def _force_raft_statement_snapshots(backend, first):
    """Force a voter in the recovery majority to install the identified prefix."""
    cluster = backend.owner
    leader = int(cluster.wait_for_group_leader(backend.group)["leader_store_id"]) - 4
    follower = next(i for i in (1, 2) if i != leader)
    counter = partial(distributed._raft_counter, cluster, backend.session)

    def stop(index):
        process = cluster.data_procs[index]
        process.kill()
        process.wait(timeout=10)

    def local_term(index, previous=0):
        # Require the voter's own leader report, not just a routing hint.
        _, term = cluster.group_work_assignment(
            backend.session,
            backend.table,
            backend.group,
            None,
            index,
            previous=previous,
        )
        return term

    before_term = local_term(leader)
    stop(follower)
    published = "snapshot_compaction_completions"
    before = counter(leader, published)
    # Leave all four identified rows untouched across the install.
    extra = "checkpoint-advance"
    row = next(iter(first.values()))
    mutate = partial(
        distributed._batch_cluster_docs_when_writable,
        cluster,
        backend.session,
        backend.table,
    )
    for i in range(40):
        mutate(inserts={extra: dict(row, checkpoint_round=i)}, offline_data=(follower,))
    assert wait_until(lambda: counter(leader, published) >= before + 2, timeout_s=60), (
        cluster.debug_logs()
    )
    cluster.restart_crashed_node(metadata=False, index=follower)
    mutate(deletes=(extra,), sync_level="full_index")
    assert wait_until(
        lambda: counter(follower, "directory_checkpoint_installs") > 0, timeout_s=90
    ), cluster.debug_logs()
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(backend.table, shard_count=1),
        timeout_s=90,
    )
    assert topology and topology[1] == {backend.group}
    distributed._assert_group_local_rows(
        cluster, topology, {**first, extra: None}, voters={follower}
    )

    # Leave the third voter one committed suffix behind. After the donor
    # stops, the warm receiver is the only voter eligible to lead. Opening
    # it again first would lose the process-local generation transition.
    (other,) = set(range(3)) - {leader, follower}
    stop(other)
    suffix = {extra: dict(row, checkpoint_round=40)}
    mutate(
        inserts=suffix,
        api_url=cluster.data_api_urls[leader],
        offline_data=(other,),
    )
    distributed._assert_group_local_rows(cluster, topology, suffix, voters={follower})
    stop(leader)
    cluster.restart_crashed_node(metadata=False, index=other)
    elected = cluster.wait_for_group_leader(backend.group, catalog=0, excluded=leader)
    assert int(elected["leader_store_id"]) == cluster.data_node_ids[follower]
    term = local_term(follower, before_term)

    backend.api_url = cluster.data_api_urls[follower]
    key = "warm-receiver"
    update = {extra: dict(row, checkpoint_round=41)}
    receipt = mutate(
        inserts=update,
        idempotency_key=f"{backend.group}:{key}",
        api_url=backend.api_url,
        offline_data=(leader,),
    )
    assert receipt and receipt["status"] == "committed" and receipt["inserted"] == 1
    before_replay = backend.lookup(extra, mounting=True)
    assert before_replay[0] == update[extra]
    replay = backend.batch({"sync_level": "write", "inserts": update}, key=key)
    assert replay.status_code == 201 and replay.json() == receipt
    assert backend.lookup(extra) == before_replay
    assert local_term(follower, before_term) == term
    distributed._assert_group_local_rows(
        cluster, topology, update, voters={follower, other}
    )

    cluster.restart_crashed_node(metadata=False, index=leader)
    mutate(deletes=(extra,), sync_level="full_index", api_url=backend.api_url)
    distributed._assert_group_local_rows(cluster, topology, {**first, extra: None})


def _raft_statement_snapshots(backend, inventory):
    if backend.name != "raft":
        return {}
    cluster = backend.owner
    snapshots = {}
    for wal, owner, ring, _ in inventory:
        if wal.parts[-2:] != ("raft-log", "state-wal"):
            continue
        for path in (wal.parent.parent / "snapshots").rglob("*.snap"):
            report = distributed._raft_snapshot_command(
                cluster.cli_binary,
                path,
                owner,
                ring,
                transfer=Path(cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING"]),
                scope=cluster.process_env["ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE"],
            )
            snapshots[path] = report, distributed._raft_snapshot_frames(path)
    assert any(path.name.startswith("state-") for path in snapshots)
    return snapshots


def _rotate_quepaxa_statements(backend, current, markers, monkeypatch):
    """Retain the old cut and require a lagging voter to install a rotated donor cut."""
    from recovery_files import assert_no_cleartext, assert_voter_no_cleartext

    cluster, group = backend.owner, backend.group

    def replica(index):
        node = cluster.data_node_ids[index]
        return cluster._data_volume(node) / f"data-{node}-replicas"

    def voter(index):
        wal = distributed.QuePaxaShard.wal_path(group, cluster.data_node_ids[index], 1)
        return (replica(index) / wal).parent

    # The first recovery quorum left voter zero stopped. Save its rewrapped
    # root before admitting either new decision. Both donors need all three
    # voters online during the subsequent compactions.
    assert cluster.data_procs[0].poll() is not None
    receiver = voter(0)
    saved = cluster.root / "statement-receiver"
    distributed._assert_workspace_paths(cluster.root.parent, replica(0))
    shutil.copytree(replica(0), saved, symlinks=True)
    selector = "quepaxa-voter-wal.v1"
    assert not any((voter(i) / selector).exists() for i in range(3))
    cluster.restart_crashed_node(metadata=False, index=0)
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(backend.table, shard_count=1),
        timeout_s=90,
    )
    assert topology and set(topology[1]) == {group}, cluster.debug_logs()
    distributed._assert_group_local_rows(cluster, topology, current)

    application = distributed._quepaxa_application(voter(1) / "wal", group)
    setting = "ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"
    transfer = Path(cluster.process_env[setting])
    assert transfer == cluster.root / "data_snapshot-keyring.json"
    old = cluster.root / "statement-old-transfer.json"
    shutil.copy2(transfer, old)

    def compact(index, previous=None):
        path = voter(index) / selector
        process = cluster.data_procs[index]
        process.kill()
        process.wait(timeout=10)
        command = cluster._data_command
        with monkeypatch.context() as patch:
            patch.setattr(
                cluster,
                "_data_command",
                lambda i: [*command(i), "--quepaxa-compact-group", str(group)],
            )
            cluster.restart_crashed_node(metadata=False, index=index)

        def selected():
            if path.is_file():
                raw = path.read_bytes()
                if raw != previous:
                    return raw
            return None

        raw = wait_until(selected, timeout_s=60)
        # Local compaction copies the checkpoint and the detached results.
        # QWG2 instead describes an install from another voter.
        assert raw and len(raw) == 132 and raw[:4] == b"QWG3", cluster.debug_logs()
        distributed._assert_group_local_rows(cluster, topology, current, voters={index})
        return raw

    first = compact(1)
    retained = cluster.root / "statement-predecessor"
    package = (
        Path(f"quepaxa-wal-{first[4:20].hex()}") / "quepaxa-compaction-snapshot.v1"
    )
    (retained / package).parent.mkdir(parents=True)
    shutil.copy2(voter(1) / selector, retained / selector)
    shutil.copy2(voter(1) / package, retained / package)
    assert (voter(1) / selector).read_bytes() == first

    # Advance the committed prefix without modifying any of the four versions.
    extra = "checkpoint-advance"
    mutate = partial(
        distributed._batch_cluster_docs_when_writable,
        cluster,
        backend.session,
        backend.table,
    )
    live = "checkpoint-live"
    row = next(iter(current.values()))
    transient = {extra: row, live: row}
    key = "before-transfer"
    receipt = mutate(inserts=transient, idempotency_key=f"{group}:{key}")
    assert receipt and receipt["status"] == "committed" and receipt["inserted"] == 2
    distributed._assert_group_local_rows(cluster, topology, transient)
    mutate(deletes=(extra,), sync_level="full_index")
    distributed._assert_group_local_rows(cluster, topology, {extra: None, live: row})
    version = backend.lookup(live)
    successor = distributed._rotate_transfer_ring(cluster.root, transfer)
    second = compact(1, first)
    other = compact(2)
    assert first[4:20] != second[4:20]
    for node in cluster.data_node_ids:
        cluster.voter_consensus_keyrings.setdefault(node, {})[setting] = str(successor)

    # Only the receiver rolls back. A local checkpoint copy or ordinary
    # suffix replay cannot count as a successful snapshot transfer.
    cluster.data_procs[0].kill()
    cluster.data_procs[0].wait(timeout=10)
    displaced = cluster.root / "statement-displaced"
    replica(0).rename(displaced)
    saved.rename(replica(0))
    cluster.restart_crashed_node(metadata=False, index=0)
    assert wait_until((receiver / selector).is_file, timeout_s=60), cluster.debug_logs()
    installed = (receiver / selector).read_bytes()
    assert len(installed) == 132 and installed[:4] == b"QWG2"
    assert installed[60:100] in (second[60:100], other[60:100])
    distributed._assert_group_local_rows(
        cluster, topology, {extra: None, live: row}, voters={0}
    )
    backend.api_url = cluster.data_api_urls[0]
    assert backend.lookup(live, mounting=True) == version
    mutate(deletes=(live,), sync_level="full_index")
    deleted = {extra: None, live: None}
    distributed._assert_group_local_rows(cluster, topology, deleted)

    def verify(root, selected, ring, rejected):
        command = [
            cluster.cli_binary,
            "storage",
            "verify-quepaxa-compaction",
            root,
            cluster.catalog_incarnation.encode().hex(),
            str(application),
            str(group),
            "1",
        ]
        audit = json.loads(
            subprocess.check_output(
                command, env={**cluster.process_env, setting: str(ring)}, timeout=30
            )
        )
        assert audit["id"] == selected[4:20].hex()
        assert audit["cut_index"] == int.from_bytes(selected[20:28], "little")
        assert audit["snapshot_index"] == int.from_bytes(selected[60:68], "little")
        assert 0 < audit["snapshot_index"] <= audit["cut_index"]
        evidence = audit["transfer"]
        assert (
            evidence["transfer_scope"]
            == cluster.process_env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"]
        )
        assert evidence["index"] == audit["snapshot_index"]
        key_id = json.loads(ring.read_text())["active"]
        for role in ("payload", "witness", "primary"):
            dep = evidence["transfer_dependencies"][role]
            assert evidence[f"{role}_key_id"] == dep["key_reference"] == key_id
            assert dep["cipher"] == "aes256-gcm"
        denied = subprocess.run(
            command,
            env={**cluster.process_env, setting: str(rejected)},
            capture_output=True,
            timeout=30,
        )
        assert denied.returncode > 0 and not denied.stdout
        return evidence

    def check_cuts():
        assert_no_cleartext(retained, markers)
        assert_no_cleartext(displaced, markers)
        for voter_id in cluster.data_node_ids:
            assert_voter_no_cleartext(cluster._data_volume(voter_id), voter_id, markers)
        before = verify(retained, first, old, successor)
        after = verify(voter(1), second, successor, old)
        verify(voter(2), other, successor, old)
        transfer_evidence = verify(receiver, installed, successor, old)
        generation = receiver / f"quepaxa-wal-{installed[4:20].hex()}"
        cursor = (generation / "quepaxa-applied.v1").read_bytes()
        app, index = distributed.applied_checkpoint(cursor, group)
        assert app == application and index > transfer_evidence["index"]
        with (generation / "quepaxa-compaction-snapshot.v1").open("rb") as stream:
            stream.seek(-32, os.SEEK_END)
            assert cursor[68:100] == stream.read(32)
        assert before["index"] < after["index"]
        assert before["transfer_materialization"] != after["transfer_materialization"]

    cluster.restart_cold_majority(
        metadata=False, voters=(0, 1), inspect_stopped=check_cuts
    )
    assert _public_group(backend.session, backend.api_url, backend.table) == group
    distributed._assert_group_local_rows(cluster, topology, current, voters={0, 1})
    assert (voter(1) / selector).read_bytes() == second
    assert (receiver / selector).read_bytes() == installed
    # This receipt did not exist on the saved disk. Replaying through the
    # recovered quorum must not recreate either deleted document.
    replay = backend.batch({"sync_level": "write", "inserts": transient}, key=key)
    assert replay.status_code == 201 and replay.json() == receipt
    distributed._assert_group_local_rows(
        cluster, topology, deleted, voters={0, 1}, consistency="read_index"
    )


def _rotate_standby_metadata(backend, monkeypatch):
    """Retain the encrypted seed but reopen the applied standby on a new key."""
    from recovery_files import file_sha256

    cluster = backend.owner
    primary, standby = cluster.primary, cluster.standby
    setting = "ANTFLY_STANDALONE_METADATA_KEYRING"
    old = Path(os.environ[setting])
    successor = ha._auth_ring(cluster.root, "metadata-next")
    capture, generation, _ = primary.capture_seed()
    content = Path(capture["content_root"])
    topology = json.loads((content / "TOPOLOGY.json").read_bytes())
    artifact = topology["standalone_metadata"]
    assert artifact["path"] == "standalone-metadata.afe"
    seed = content / artifact["path"]
    assert not (content / "standalone-metadata.bin").exists()
    assert seed.stat().st_size == artifact["size_bytes"]

    lsn = ha._primary_lsn(cluster)
    ha._wait_for_standby_applied(cluster, lsn)
    standby.stop()
    store = (standby.node_root / "metadata/local-state/metadata-apply-store").resolve(
        strict=True
    )
    distributed._assert_archive_device(cluster.root.parent, seed, store)
    owner = "antfly/standalone/metadata/v1"
    rotation = distributed.envelope_rotation
    before = rotation.verify(primary.binary, store, owner, old, ("metadata",))
    rotation.rewrap(primary.binary, store, owner, old, successor)
    rotation.verified_successor(
        primary.binary,
        store,
        owner,
        old,
        successor,
        {"id": "metadata"},
        {"id": "metadata-next"},
        before,
    )

    # The predecessor remains necessary for the independent retained seed.
    audit = [primary.binary, "storage", "verify-metadata-seed", seed, generation]
    report = json.loads(subprocess.check_output([*audit, old], timeout=30))
    assert report["metadata_validated"] is True and report["generation"] == generation
    assert report["sha256"] == artifact["sha256"] == file_sha256(seed).hex()
    assert report["key_dependency"]["key_reference"] == "metadata"
    denied = subprocess.run([*audit, successor], capture_output=True, timeout=30)
    assert denied.returncode > 0 and not denied.stdout
    monkeypatch.setenv(setting, str(successor))
    standby.restart()
    ha._wait_for_standby_applied(cluster, lsn, require_live_replication=True)
    return old, lsn


def _restart_promoted_receipt(
    backend,
    monkeypatch,
    lsn,
    key,
    batch,
    receipt,
    *,
    writer_lsn=None,
    primary_ring=None,
    volume_offline=None,
):
    """Recover the promotion with no upstream and neither role's in-memory state."""
    cluster = backend.owner
    primary, standby = cluster.primary, cluster.standby
    request = ha._promotion_fence_request(cluster, lsn)
    parent = request["identity"]
    promoted = {
        **parent,
        "timeline_id": request["new_timeline_id"],
        "epoch": request["new_epoch"],
    }

    def fence(node):
        return check_receipt(node.admin_get("/fence/current"))

    def check_receipt(held):
        assert held["held"] is True
        record = held["receipt"]
        _assert_promotion_fence(record, request)
        return ha._canonical_json_sha256(record)

    distributed._assert_archive_device(
        cluster.root.parent,
        primary.ha_root / "fence.wal",
        standby.ha_root / "fence.wal",
    )
    agreed = fence(primary)
    authority = standby.admin_get("/fence/current")
    assert check_receipt(authority) == agreed
    cut = authority["receipt"]
    initial_writer = writer_lsn is None
    if initial_writer:
        writer_lsn = lsn + 1
    assert ha._promoted_writer_lsn(standby, cut) == writer_lsn
    # Check the former primary while its listener still accepts requests.
    # Recover the same fence from disk again below, without that listener.
    fresh = f"fresh-{key}"
    denied = primary.admin_post(
        "/write/check", {"role": "primary", "expected_identity": parent}
    )
    assert denied["decision"]["action"] == "reject_fenced_primary"
    former = replace(backend, api_url=primary.url + ha.DB_API_ROOT)
    for identity in (key, fresh):
        rejected = former.batch(batch, key=identity)
        assert rejected.status_code == 409, rejected.text
        assert rejected.text == "fenced primary rejects writes"
    assert ha._primary_lsn(cluster) == lsn
    for node in (primary, standby):
        assert node.proc.poll() is None
        node.proc.kill()
    for node in (primary, standby):
        node.proc.wait(timeout=10)
        node.stop()  # Reserve the ports, keeping the upstream offline.

    if volume_offline is not None:
        cluster.remount_stopped_volume(volume_offline)
    standby.start()
    _assert_recovered_writer(cluster, promoted, lsn)
    assert ha._promoted_writer_lsn(standby, cut) == writer_lsn
    assert fence(standby) == agreed
    # A public lookup can establish the first statement on a cold timeline.
    # Pin the recovered writer before the lookup, then measure both mutation
    # attempts against the same ready writer without interleaved queries.
    ha._wait_for_promoted_primary_missing_lookup(cluster, backend.table, "absent")
    ready_lsn = ha._promoted_writer_lsn(standby, cut)
    if initial_writer:
        assert ready_lsn == writer_lsn
    else:
        assert ready_lsn in (writer_lsn, writer_lsn + 1)
    replay = backend.batch(batch, key=key)
    assert replay.status_code == 201, replay.text
    assert replay.json() == receipt
    assert ha._promoted_writer_lsn(standby, cut) == ready_lsn

    # A recovered receipt needs no new mutation. A fresh ID still requires a
    # replacement synchronous standby and must not advance the promoted log.
    blocked = backend.batch(batch, key=fresh)
    assert blocked.status_code == 503, blocked.text
    assert blocked.json()["code"] == "ha_mutation_not_replicated"
    assert blocked.json()["surface"] == "document_batch"
    assert ha._promoted_writer_lsn(standby, cut) == ready_lsn

    with monkeypatch.context() as original:
        # Only the standby directory was rewrapped.
        if primary_ring is not None:
            original.setenv("ANTFLY_STANDALONE_METADATA_KEYRING", str(primary_ring))
        # The old role cannot reach readyz after recovering the fence.
        # Restrict the diagnostic to this launch, never a previous refusal.
        offset = primary.log_path.stat().st_size
        with pytest.raises(RuntimeError, match="HA primary node failed to start"):
            primary.start()
        with primary.log_path.open("rb") as log:
            log.seek(offset)
            assert b"(error.HAFencedPrimary)" in log.read()
        assert primary.proc is None
        # A WAL reopen can roll segments or publish a new manifest. Read
        # back the durable authority and the exact LSN through local handles.
        original.delenv("ANTFLY_STANDBY_ADMIN_URL", raising=False)

        def local(*args):
            cmd = [
                primary.binary,
                "standby",
                "--data-dir",
                primary.node_root,
                "--primary-node-id",
                primary.node_id,
                "--json",
            ]
            return json.loads(subprocess.check_output([*cmd, *args], timeout=20))

        assert check_receipt(local("fence", "current")) == agreed
        assert local("status", "primary")["snapshot"]["current_lsn"] == lsn
    assert fence(standby) == agreed


def _rotate_statement_replicas(backend, markers):
    """The enclosing crash stopped all data voters. Rewrap before reopening any."""
    from recovery_files import assert_voter_no_cleartext

    cluster = backend.owner
    inventory = []
    before = distributed._assert_table_protection(
        cluster, [backend.group], markers, inventory=inventory
    )
    for node in cluster.data_node_ids:
        assert_voter_no_cleartext(cluster.data_volumes[node - 4], node, markers)
    snapshots = _raft_statement_snapshots(backend, inventory)
    # This also stops the catalog, verifies old-key rejection and reopens
    # metadata using only the replacement directory keys.
    _, key_ids, _ = distributed._rotate_stopped_replica_stores(
        cluster, inventory, before
    )
    new_inventory = []
    after = distributed._assert_table_protection(
        cluster, [backend.group], markers, raft_key_ids=key_ids, inventory=new_inventory
    )
    assert before and after == before
    rewrapped = _raft_statement_snapshots(backend, new_inventory)
    assert rewrapped.keys() == snapshots.keys()
    for path, (old, frames) in snapshots.items():
        new, current_frames = rewrapped[path]
        ring = Path(cluster.process_env["ANTFLY_RAFT_WAL_KEYRING"])
        assert (
            old["wrapping_key_id"] == "test" != new["wrapping_key_id"] == key_ids[ring]
        )
        assert old["sha256"] != new["sha256"] and frames == current_frames
        for field in (
            "index",
            "term",
            "owner",
            "digest",
            "transfer_materialization",
            "transfer_dependencies",
            "transfer_ciphers",
            "transfer_scope",
        ):
            assert old[field] == new[field]


@pytest.mark.parametrize(
    "encrypted_replication_backend",
    [pytest.param("hot_standby", marks=pytest.mark.ha_standby)],
    indirect=True,
)
def test_encrypted_pending_increment_retains_original_acknowledgement(
    encrypted_replication_backend, monkeypatch, request
):
    """Recover one committed increment under the original standby policy."""
    backend = encrypted_replication_backend
    backend.seed({"source": {"counter": 0}})
    key = "pending-increment"
    batch = _increment()
    lsn, committed, response = _recover_pending_standby_batch(
        backend, monkeypatch, key, batch, "source", {"counter": 1}
    )
    receipt = _committed(response)
    backend.restart()
    assert backend.lookup("source", mounting=True) == committed
    _assert_replay(backend, key, receipt, committed[0])
    _restart_promoted_receipt(backend, monkeypatch, lsn, key, batch, receipt)
    assert backend.lookup("source") == committed
    request.node.user_properties.append(
        (
            "statement_recovery",
            "hot_standby:original-electorate-retry-promotion-restart",
        )
    )


def _recover_pending_standby_batch(backend, monkeypatch, key, batch, row_key, expected):
    """A changed electorate must never acknowledge the original commitment."""
    cluster = backend.owner
    primary, standby = cluster.primary, cluster.standby
    initial = ha._primary_lsn(cluster)

    def require_pending():
        response = backend.batch(batch, key=key)
        assert response.status_code == 503, response.text
        assert response.text == (
            "write committed locally; standby durability acknowledgment pending"
        )

    standby.stop()
    require_pending()
    committed = backend.lookup(row_key)
    assert committed[0] == expected
    lsn = ha._primary_lsn(cluster)
    assert lsn > initial
    distributed._assert_archive_device(
        cluster.root.parent,
        primary.ha_root / "primary.wal",
        primary.ha_root / "slots",
        standby.ha_root / "log.wal",
        standby.ha_root / "progress.wal",
        standby.ha_root / "fence.wal",
    )

    def reopen():
        primary.restart()
        assert backend.lookup(row_key, mounting=True) == committed
        standby.restart()
        ha._wait_for_standby_applied(cluster, lsn, require_live_replication=True)
        ha._wait_for_primary_slot_applied(cluster, "standby-a", lsn)
        assert (
            ha._wait_for_standby_lookup(cluster, backend.table, row_key) == committed[0]
        )
        assert ha._primary_lsn(cluster) == lsn

    # FIRST 1 is satisfied by standby-a under both lists. Show that the
    # policy change alone keeps the cold receipt pending, even after the
    # original voter applied the mutation and the primary recorded its ACK.
    with monkeypatch.context() as changed:
        changed.setattr(
            primary,
            "extra_runtime_args",
            [*primary.extra_runtime_args, "--hot-standby-sync-standby", "standby-b"],
        )
        reopen()
        for names in (["standby-a"], ["standby-a", "standby-b"]):
            policy = {**ha._sync_policy("remote_apply"), "standby_names": names}
            gate = primary.admin_post(
                "/commit/check", {"target_lsn": lsn, "sync_policy": policy}
            )["gate"]
            assert gate["action"] == "acknowledge", gate
            assert gate["durability"]["progress_lsn"] >= lsn
        require_pending()
        assert backend.lookup(row_key) == committed
        assert ha._primary_lsn(cluster) == lsn

    standby.stop()
    reopen()
    response = backend.batch(batch, key=key)
    assert backend.lookup(row_key) == committed
    assert ha._primary_lsn(cluster) == lsn
    return lsn, committed, response


@pytest.mark.parametrize(
    "encrypted_replication_backend",
    ["raft", "quepaxa", pytest.param("hot_standby", marks=pytest.mark.ha_standby)],
    indirect=True,
)
def test_encrypted_statement_recovery_preserves_superseded_receipt(
    encrypted_replication_backend,
    monkeypatch,
    request,
):
    """Resolve the older decision without rolling back a newer four-row image."""
    from recovery_files import embedded_markers
    from statement_conformance import _QUERY, _observed_epoch, _replacement

    backend = encrypted_replication_backend
    backend.seed(_replacement(0))
    markers = []

    def image(epoch):
        rows = _replacement(epoch)
        marker = secrets.token_hex(32)
        markers.extend(embedded_markers(marker.encode()))
        for row in rows.values():
            row["recovery_probe"] = marker
        return rows

    def committed(response, rows):
        if confirm := backend.confirm_write:
            confirm(response)
            if response.status_code == 503:
                # The original reply missed its ACK deadline. The standby
                # applied that exact write before we issue any new operation.
                return
        assert response.status_code == 201, response.text
        assert response.json()["status"] == "committed"
        assert response.json()["inserted"] == len(rows)

    first, current = image(1), image(2)
    key = "superseded"
    batch = {"sync_level": "write", "inserts": first}
    lost = backend.batch(batch, key=key, lose_reply=True)
    committed(lost, first)
    previous = {k: backend.lookup(k) for k in first}
    assert {k: value for k, (value, _) in previous.items()} == first
    if backend.name == "raft":
        _force_raft_statement_snapshots(backend, first)
    elif backend.name == "hot_standby":
        # Require the rewrapped standby to apply a later image over the live
        # stream while retaining the earlier receipt and independent seed.
        primary_ring, rotated_lsn = _rotate_standby_metadata(backend, monkeypatch)
    published = backend.batch({"sync_level": "full_index", "inserts": current})
    committed(published, current)

    def read_image(*, publishing=False):
        rows = {k: backend.lookup(k, mounting=True) for k in current}
        assert {k: value for k, (value, _) in rows.items()} == current
        assert all(version != previous[k][1] for k, (_, version) in rows.items())

        # Both visible fields and the full-domain and page-only reductions
        # must come from the same successor, including both off-page rows.
        def ready():
            try:
                response = backend.session.post(
                    f"{backend.api_url}/tables/{backend.table}/query",
                    json=_QUERY,
                    timeout=10,
                )
            except (requests.ConnectionError, requests.Timeout):
                return False
            if response.status_code in (503, 504):
                return False
            epoch = _observed_epoch(response)
            if publishing and epoch == 1:
                return False
            assert epoch == 2
            return True

        assert wait_until(ready, timeout_s=45)
        return rows

    expected = read_image(publishing=True)
    cluster = backend.owner
    if backend.name == "hot_standby":
        lsn = ha._primary_lsn(cluster)
        assert lsn > rotated_lsn
        ha._wait_for_standby_applied(cluster, lsn, require_live_replication=True)
        for name, row in current.items():
            assert ha._wait_for_standby_lookup(cluster, backend.table, name) == row
        backend.restart()
        distributed._assert_archive_device(
            cluster.root.parent,
            cluster.primary.ha_root / "primary.wal",
            cluster.standby.ha_root / "log.wal",
            cluster.standby.ha_root / "progress.wal",
            cluster.standby.ha_root / "fence.wal",
        )
    else:
        cluster.restart_cold_majority(
            metadata=False,
            voters=(1, 2),
            inspect_stopped=partial(_rotate_statement_replicas, backend, markers),
        )
        backend.api_url = cluster.data_api_urls[1]
        assert (
            _public_group(backend.session, backend.api_url, backend.table)
            == backend.group
        )

    assert read_image() == expected
    if backend.name == "quepaxa":
        _rotate_quepaxa_statements(backend, current, markers, monkeypatch)
        assert read_image() == expected
    replay = backend.batch(batch, key=key)
    assert replay.status_code == 201, replay.text
    assert replay.json() == {
        "status": "committed",
        "inserted": len(first),
        "deleted": 0,
        "transformed": 0,
    }
    if lost.status_code == 201:
        assert replay.json() == lost.json()
    _assert_payload_conflict(backend.batch({**batch, "inserts": current}, key=key))
    assert read_image() == expected
    if backend.name == "hot_standby":
        _restart_promoted_receipt(
            backend,
            monkeypatch,
            lsn,
            key,
            batch,
            replay.json(),
            primary_ring=primary_ring,
        )
        assert read_image() == expected
    completed = {
        "raft": "checkpoint-install-warm-leader-directory-rewrap",
        "quepaxa": "compaction-donor-install-transfer-rotation",
        "hot_standby": "seed-metadata-rewrap-catchup-promotion-restart",
    }[backend.name]
    request.node.user_properties.append(
        ("statement_recovery", f"{backend.name}:{completed}")
    )
