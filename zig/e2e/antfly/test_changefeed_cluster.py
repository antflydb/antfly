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

import json
import secrets
import time

import pytest
import requests
import test_backup_restore as backups
from conftest import internal_service_headers
from helpers import wait_until
from test_cdc import (
    _changefeed_call,
    _exercise_changefeed_pressure,
    _exercise_partitioned_changefeed,
)
from test_standalone_trusted_principal import _token

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


@pytest.fixture
def distributed_feed_principal(monkeypatch):
    secret = secrets.token_hex(32)
    issuer = "antfly-e2e-changefeed"
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secret)
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", issuer)
    return _token(secret, admin=True, issuer=issuer, subject="user:changefeed-reader")


def _restart_data_voters(cluster):
    for process in cluster.data_procs:
        process.kill()
    for process in cluster.data_procs:
        process.wait(timeout=10)
    for index in range(len(cluster.data_procs)):
        cluster.restart_crashed_node(metadata=False, index=index)


@backups.both_replication_backends
def test_distributed_changefeed_replays_snapshot_after_cold_voters(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"multi_partition_feed_{time.time_ns()}"
    with requests.Session() as client:
        client.headers["X-Antfly-Trusted-Principal"] = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 3}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()

        def cold_restart():
            _restart_data_voters(cluster)
            return cluster.data_api_urls[1]

        _exercise_partitioned_changefeed(
            client, cluster.data_api_urls[0], table, cluster.debug_logs, cold_restart
        )


@backups.both_replication_backends
def test_changefeed_expiry_survives_metadata_owner_loss(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster

    def expiry_worker():
        if cluster.backend == "raft":
            leader = cluster.metadata_leader_id_once(request_timeout_s=1)
            return None if leader is None else leader - 1
        for index, path in enumerate(cluster.metadata_log_paths):
            if "QuePaxa metadata work assigned" in path.read_text():
                return index
        return None

    owner = wait_until(
        expiry_worker, timeout_s=30, ready_when=lambda index: index is not None
    )
    assert owner is not None, cluster.debug_logs()
    survivor = (owner + 1) % len(cluster.metadata_procs)
    admin = cluster.metadata_admin_urls[survivor]
    table = f"expiry_feed_{time.time_ns()}"
    with requests.Session() as client:
        client.headers["X-Antfly-Trusted-Principal"] = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        admission = _changefeed_call(
            client,
            "POST",
            f"{cluster.data_api_urls[0]}/changefeeds",
            headers={"Idempotency-Key": table},
            json={"tables": [table], "lease_seconds": 12},
        ).json()

    read_state = _changefeed_state_reader(admin)

    def persisted_state():
        return read_state(admission["id"])

    assert persisted_state()["phase"] == "streaming"
    assert time.time() < admission["expires_at"] - 3
    cluster.metadata_procs[owner].kill()
    cluster.metadata_procs[owner].wait(timeout=10)

    state = wait_until(
        persisted_state,
        timeout_s=40,
        ready_when=lambda observed: observed.get("phase") == "reset_required",
    )
    assert state, cluster.debug_logs()
    assert state["reset_reason"] == "lease_expired"
    cluster.assert_processes_alive(offline_metadata=owner)


def _changefeed_state_reader(admin):
    headers = {**internal_service_headers(), "X-Antfly-Routing-Remaining-Ms": "1000"}
    response = requests.get(f"{admin}/metadata/v1/head", headers=headers, timeout=2)
    response.raise_for_status()
    head = response.json()
    feed_request = {
        "action": "read",
        "metadata_group_id": head["metadata_group_id"],
        "metadata_incarnation": head["metadata_incarnation"],
    }

    def read(feed_id):
        # Inspect private state directly. A public request could itself drive expiry.
        response = requests.post(
            f"{admin}/internal/v1/catalog/changefeed-state-v1",
            headers={
                **internal_service_headers(),
                "X-Antfly-Routing-Remaining-Ms": "1000",
            },
            json={**feed_request, "id": list(bytes.fromhex(feed_id))},
            timeout=2,
        )
        if response.status_code in (408, 503, 504):
            return {}
        response.raise_for_status()
        return json.loads(response.json()["state"])["state"]

    return read


@backups.both_replication_backends
def test_distributed_changefeed_releases_history_pressure(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"history_pressure_{time.time_ns()}"
    with requests.Session() as client:
        client.headers["X-Antfly-Trusted-Principal"] = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 1, "indexes": {}}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        _exercise_changefeed_pressure(
            client,
            cluster.data_api_urls[0],
            table,
            cluster.debug_logs,
            _changefeed_state_reader(cluster.metadata_admin_urls[1]),
        )


@backups.both_replication_backends
def test_changefeed_replays_one_cross_shard_transaction_after_cold_restart(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"completion_feed_{time.time_ns()}"
    with requests.Session() as client:
        client.headers["X-Antfly-Trusted-Principal"] = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 3}
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        )
        assert topology, cluster.debug_logs()
        table_id, groups = topology
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
        ranges = {
            int(item["group_id"]): item
            for item in snapshot["ranges"]
            if int(item["table_id"]) == table_id
        }
        assert set(ranges) == groups
        documents = {}
        for ordinal, shard in enumerate(ranges.values()):
            start = shard["start_key"]
            end = shard.get("end_key")
            key = start or "0"
            assert key >= start and (not end or key < end), shard
            documents[key] = {"participant": ordinal}
        assert len(documents) == 3

        origin = cluster.data_api_urls[0]
        created = _changefeed_call(
            client,
            "POST",
            f"{origin}/changefeeds",
            headers={"Idempotency-Key": table},
            json={"tables": [table], "include": "rows"},
        ).json()
        response = client.post(
            f"{origin}/tables/{table}/batch",
            json={"inserts": documents, "sync_level": "write"},
            timeout=20,
        )
        assert response.ok, f"{response.text}\n{cluster.debug_logs()}"

        def fetch(base, cursor):
            return _changefeed_call(
                client,
                "GET",
                f"{base}/changefeeds/{created['id']}/events",
                params={"after": cursor, "limit": 10},
            )

        def next_page(base, cursor):
            reply = wait_until(
                lambda: fetch(base, cursor),
                timeout_s=25,
                ready_when=lambda reply: bool(reply.json()["events"]),
            )
            assert reply, cluster.debug_logs()
            return reply

        cursor = created["cursor"]
        page = next_page(origin, cursor)
        transaction_id = page.json()["transaction"]["transaction_id"]
        _restart_data_voters(cluster)

        successor = cluster.data_api_urls[1]
        replay = fetch(successor, cursor)
        assert replay.content == page.content
        assert (
            replay.headers["Antfly-Changefeed-Cursor"]
            == page.headers["Antfly-Changefeed-Cursor"]
        )

        seen = {}
        for _ in range(len(documents)):
            payload = replay.json()
            transaction = payload["transaction"]
            assert transaction["transaction_id"] == transaction_id
            for event in payload["events"]:
                assert event["kind"] == "document_committed"
                assert event["transaction_id"] == transaction_id
                key = event["key"]["value"]
                assert key not in seen
                seen[key] = event["after"]
            cursor = replay.headers["Antfly-Changefeed-Cursor"]
            _changefeed_call(
                client,
                "POST",
                f"{successor}/changefeeds/{created['id']}/ack",
                json={"cursor": cursor},
            )
            if transaction["complete"]:
                break
            replay = next_page(successor, cursor)
        else:
            pytest.fail(cluster.debug_logs())
        assert seen == documents
