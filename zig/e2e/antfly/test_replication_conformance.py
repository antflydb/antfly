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
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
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


def _promote_applied_standby(cluster, table):
    primary, standby = cluster.primary, cluster.standby
    lsn = ha._primary_lsn(cluster)
    ha._wait_for_standby_applied(cluster, lsn)
    ha._wait_for_primary_slot_applied(cluster, "standby-a", lsn)
    gate = primary.admin_post(
        "/commit/check",
        {"target_lsn": lsn, "sync_policy": ha._sync_policy("remote_apply")},
    )["gate"]
    assert gate["action"] == "acknowledge", gate
    assert gate["durability"]["mode"] == "remote_apply"
    assert gate["durability"]["progress_lsn"] >= lsn
    standby.restart()
    ha._wait_for_standby_applied(cluster, lsn, require_live_replication=True)
    fence = ha._promotion_fence_request(cluster, lsn)
    primary.admin_post("/fence", fence)
    standby.admin_post("/fence", fence)
    promotion = standby.admin_post("/promotion/current-fence", {})["promotion"]
    assert promotion["forced"] is False and promotion["data_loss_possible"] is False
    assert promotion["switch_lsn"] == lsn + 1
    ha._wait_for_promoted_primary_missing_lookup(cluster, table, "absent")
    rejected = primary.admin_post(
        "/write/check", {"role": "primary", "expected_identity": ha._identity(cluster)}
    )
    assert rejected["decision"]["action"] == "reject_fenced_primary"
    return standby.url + ha.DB_API_ROOT


@pytest.fixture
def replication_backend(request):
    name = request.param
    table = "replication_conformance"
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    assert Path(binary).is_file() and Path(binary).name == "antfly", binary
    if name == "standalone":
        owner = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0)
    elif name == "hot_standby":
        owner = ha.HACluster(binary)
    else:
        assert name in ("raft", "quepaxa")
        owner = distributed.ThreeByThreeBackupCluster(binary, backend=name)
    try:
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
    finally:
        report = getattr(request.node, "rep_call", None)
        failed = report is None or report.failed
        close = owner.close if name == "hot_standby" else owner.stop
        close(test_failed=failed)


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
