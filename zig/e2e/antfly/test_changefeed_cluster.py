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
import signal
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backups
import test_context_sources as enrichment_fixture
import test_online_merge_recovery as faults
from conftest import internal_service_headers
from helpers import precommit_batch_retry_delay, wait_until
from test_cdc import (
    _changefeed_call,
    _exercise_changefeed_pressure,
    _exercise_partitioned_changefeed,
    _published_feed_roster,
    _reconcile_pressure_write,
)
from test_graph import _add_taxonomy_to_hosted_table
from test_relational_integrity_recovery import _schema
from test_standalone_trusted_principal import _token

three_by_three_backup_cluster = backups.three_by_three_backup_cluster
owner_link_fault = faults.owner_link_fault
echo_generator = enrichment_fixture.echo_generator


@pytest.fixture
def distributed_feed_principal(monkeypatch):
    secret = secrets.token_hex(32)
    issuer = "antfly-e2e-changefeed"
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secret)
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", issuer)

    # Large history transfers and cold restarts can outlive one credential.
    # Sign each request for the same reader without extending token lifetime.
    def authorize(request):
        # Requests runs session auth after merging per-request headers. Split
        # and merge use the same header for an explicit service identity.
        if "X-Antfly-Trusted-Principal" in request.headers:
            return request
        request.headers["X-Antfly-Trusted-Principal"] = _token(
            secret, admin=True, issuer=issuer, subject="user:changefeed-reader"
        )
        return request

    return authorize


def test_changefeed_reader_preserves_explicit_service_identity(
    distributed_feed_principal,
):
    header = "X-Antfly-Trusted-Principal"
    with requests.Session() as reader:
        reader.auth = distributed_feed_principal
        public = requests.Request("GET", "http://fixture/db/v1/changefeeds")
        assert reader.prepare_request(public).headers[header]
        service = requests.Request(
            "POST",
            "http://fixture/internal/v1/tables/t/split",
            headers={header.lower(): "explicit-service"},
        )
        assert reader.prepare_request(service).headers[header] == "explicit-service"


def _restart_data_voters(cluster, *, elect_without=None):
    previous = catalog = None
    if elect_without is not None and cluster.data_backend == "raft":
        report = cluster.wait_for_group_leader(elect_without)
        previous = cluster.data_node_ids.index(int(report["leader_store_id"]))
        catalog = cluster.wait_for_metadata_work_owner()
    for process in cluster.data_procs:
        process.kill()
    for process in cluster.data_procs:
        process.wait(timeout=10)
    for index in range(len(cluster.data_procs)):
        if index != previous:
            cluster.restart_crashed_node(metadata=False, index=index)
    if previous is not None:
        # Force the merge's original signer to return as a follower.
        cluster.wait_for_group_leader(elect_without, catalog=catalog, excluded=previous)
        cluster.restart_crashed_node(metadata=False, index=previous)


@backups._replication_backends()
def test_changefeed_starts_on_published_restore(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    base = cluster.data_api_urls[0]
    with requests.Session() as client:
        client.auth = distributed_feed_principal
        table, table_id = backups._three_by_three_cluster_backup_restore(
            cluster, session=client
        )
        groups = _published_feed_roster(client, base, table)
        admitted = _changefeed_call(
            client,
            "POST",
            f"{base}/changefeeds",
            headers={"Idempotency-Key": "post-restore-changefeed"},
            json={"tables": [table], "include": "rows"},
        ).json()
        feed = f"{base}/changefeeds/{admitted['id']}"
        row = {"value": 947}
        _changefeed_call(
            client,
            "POST",
            f"{base}/tables/{table}/batch",
            json={"inserts": {"after-restore": row}, "sync_level": "write"},
        )
        page = _next_feed_page(cluster, client, feed, admitted["cursor"])
        (event,) = page.json()["events"]
        assert event["key"]["value"] == "after-restore"
        assert event["after"] == row
        assert int(event["table_id"]) == table_id
        _changefeed_call(
            client,
            "POST",
            f"{feed}/ack",
            json={"cursor": page.headers["Antfly-Changefeed-Cursor"]},
        )
        _changefeed_call(client, "DELETE", feed)
        assert _published_feed_roster(client, base, table) == groups


@backups._replication_backends()
def test_distributed_changefeed_replays_snapshot_after_cold_voters(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"multi_partition_feed_{time.time_ns()}"
    with requests.Session() as client:
        client.auth = distributed_feed_principal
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
def test_artifact_changefeed_keeps_its_start_after_cold_data_restart(
    distributed_feed_principal, three_by_three_backup_cluster, echo_generator
):
    cluster = three_by_three_backup_cluster
    table = f"artifact_feed_{time.time_ns()}"
    base = cluster.data_api_urls[0]
    with requests.Session() as client:
        client.auth = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        _changefeed_call(
            client,
            "POST",
            f"{base}/tables/{table}/batch",
            json={"inserts": {"initial": {"value": "seed"}}, "sync_level": "write"},
        )
        create = {
            "headers": {"Idempotency-Key": table},
            "json": {"tables": [table], "events": ["artifact_published"]},
        }
        admitted = _changefeed_call(
            client, "POST", f"{base}/changefeeds", **create
        ).json()
        _restart_data_voters(cluster)
        recovered_base = cluster.data_api_urls[1]
        recovered = _changefeed_call(
            client, "POST", f"{recovered_base}/changefeeds", **create
        ).json()
        assert recovered == admitted
        feed = f"{recovered_base}/changefeeds/{admitted['id']}"
        page = _changefeed_call(
            client, "GET", f"{feed}/events", params={"after": admitted["cursor"]}
        )
        assert page.json()["events"] == []

        enrichment = enrichment_fixture._enrichment(echo_generator, {})
        del enrichment["context_sources"]
        registered = client.put(
            f"{recovered_base}/tables/{table}/artifacts/brief/enrichment",
            json=enrichment,
            timeout=30,
        )
        assert registered.ok, registered.text
        backups._batch_cluster_docs_when_writable(
            cluster, client, table, inserts={"generated": {"body": "after restart"}}
        )
        initial_cursor = page.headers["Antfly-Changefeed-Cursor"]
        published = _next_feed_page(cluster, client, feed, initial_cursor)
        (event,) = published.json()["events"]
        assert event["kind"] == "artifact_published"
        assert int(event["table_id"]) == cluster.table_ids[table]
        assert echo_generator.calls_for("after restart")
        replay = _feed_page(client, feed, initial_cursor)
        assert replay.content == published.content
        assert (
            replay.headers["Antfly-Changefeed-Cursor"]
            == published.headers["Antfly-Changefeed-Cursor"]
        )
        _changefeed_call(client, "DELETE", feed)


@backups._replication_backends(auth_enabled=True)
@pytest.mark.parametrize("restart_voters", [False, True], ids=["live", "cold"])
def test_dag_changefeed_replays_snapshot(
    distributed_feed_principal, three_by_three_backup_cluster, restart_voters
):
    cluster = three_by_three_backup_cluster
    table = "dag_snapshot_feed"
    base = cluster.data_api_urls[0]
    with requests.Session() as client, requests.Session() as reader:
        client.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        reader.auth = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 3}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()
        _add_taxonomy_to_hosted_table(cluster, client, base, table)

        def cold_restart():
            _restart_data_voters(cluster)
            return cluster.data_api_urls[1]

        try:
            _exercise_partitioned_changefeed(
                client,
                base,
                table,
                cluster.debug_logs,
                cold_restart if restart_voters else None,
                feed_client=reader,
                stream_row={"phase": "stream", "parents": ["a-seed"]},
                rejected_cycle=(
                    {
                        "11-cycle": {"parents": ["z-cycle"]},
                        "z-cycle": {"parents": ["11-cycle"]},
                    }
                    if restart_voters
                    else None
                ),
            )
        except (TimeoutError, requests.RequestException) as error:
            error.add_note(cluster.debug_logs())
            raise


def _changefeed_expiry_worker(cluster):
    if cluster.backend == "raft":
        leader = cluster.metadata_leader_id_once(request_timeout_s=1)
        return None if leader is None else leader - 1
    return cluster.quepaxa_metadata_work_owner_once()


@backups.both_replication_backends
def test_changefeed_expiry_survives_metadata_owner_loss(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    owner = wait_until(
        lambda: _changefeed_expiry_worker(cluster),
        timeout_s=30,
        ready_when=lambda index: index is not None,
    )
    assert owner is not None, cluster.debug_logs()
    survivor = (owner + 1) % len(cluster.metadata_procs)
    admin = cluster.metadata_admin_urls[survivor]
    table = f"expiry_feed_{time.time_ns()}"
    with requests.Session() as client:
        client.auth = distributed_feed_principal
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


@backups.both_replication_backends
def test_changefeed_renewal_survives_worker_handoff_and_cold_majority(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"handoff_feed_{time.time_ns()}"
    origin = cluster.data_api_urls[0]
    with requests.Session() as client:
        client.auth = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        readers = [
            _changefeed_state_reader(admin) for admin in cluster.metadata_admin_urls
        ]

        def admit_feed(kind, lease_seconds):
            return _changefeed_call(
                client,
                "POST",
                origin + "/changefeeds",
                headers={"Idempotency-Key": f"{table}-{kind}"},
                json={
                    "tables": [table],
                    "include": "rows",
                    "lease_seconds": lease_seconds,
                },
            ).json()

        renews = admit_feed("renew", 90)
        feed_path = f"/changefeeds/{renews['id']}"
        backups._batch_cluster_docs_when_writable(
            cluster,
            client,
            table,
            inserts={"before_handoff": {"count": 0}},
        )
        first = _next_feed_page(cluster, client, origin + feed_path, renews["cursor"])
        (event,) = first.json()["events"]
        assert event["key"]["value"] == "before_handoff", event
        cursor = first.headers["Antfly-Changefeed-Cursor"]
        assert cursor != renews["cursor"], first.text
        _changefeed_call(
            client, "POST", origin + feed_path + "/ack", json={"cursor": cursor}
        )
        acknowledged = list(bytes.fromhex(cursor))

        # Set up the short lease after advancing the durable cursor so
        # readiness and the initial delivery do not consume the expiry window.
        expires = admit_feed("expire", 36)
        feeds = (expires, renews)
        assert expires["id"] != renews["id"]
        owner = wait_until(
            lambda: _changefeed_expiry_worker(cluster),
            timeout_s=30,
            ready_when=lambda index: index is not None,
        )
        assert owner is not None, cluster.debug_logs()
        before = [readers[owner](feed["id"]) for feed in feeds]
        assert all(state.get("phase") == "streaming" for state in before), before
        assert before[1]["acknowledged_cursor"] == acknowledged, before[1]
        assert time.time() < min(feed["expires_at"] for feed in feeds) - 5

        renewed_until = renews["expires_at"] + 120

        def leases_at(voter):
            try:
                expired, renewed = [readers[voter](feed["id"]) for feed in feeds]
            except (requests.ConnectionError, requests.Timeout):
                return None
            if not expired or not renewed:
                return None
            assert expired["epoch"] == before[0]["epoch"], expired
            assert renewed["epoch"] == before[1]["epoch"], renewed
            assert renewed["phase"] == "streaming", renewed
            assert renewed["expires_at"] == renewed_until, renewed
            assert renewed["acknowledged_cursor"] == acknowledged, renewed
            # A successful renewal must already have settled the owner's
            # grant in metadata, even while the other feed is still live.
            through = [root["renewed_through"] for root in renewed["roots"]]
            assert through and all(value == renewed_until for value in through), (
                voter,
                renewed_until,
                through,
                renewed["renewal_pending"],
            )
            assert not renewed["renewal_pending"], (voter, through)
            if expired["phase"] == "streaming":
                return None
            assert expired["phase"] == "reset_required", expired
            assert expired["reset_reason"] == "lease_expired", expired
            assert expired["revision"] > before[0]["revision"], expired
            assert expired["expires_at"] == expires["expires_at"], expired
            # Release of expired roots can advance its revision independently.
            # Compare the lease decisions and the renewed feed's cursor.
            return (
                expired["epoch"],
                expired["expires_at"],
                expired["reset_reason"],
                renewed["epoch"],
                renewed["expires_at"],
                renewed["acknowledged_cursor"],
            )

        assert _changefeed_expiry_worker(cluster) == owner, cluster.debug_logs()
        previous = cluster.metadata_procs[owner]
        previous.send_signal(signal.SIGSTOP)
        try:
            successor = wait_until(
                lambda: _changefeed_expiry_worker(cluster),
                timeout_s=20,
                interval_s=0.1,
                ready_when=lambda index: index is not None and index != owner,
            )
            assert successor is not None, cluster.debug_logs()
            assert time.time() < renews["expires_at"] - 2
            # An absolute expiry can resume after a lost reply, including
            # when catalog renewal committed before the root lease advanced.
            attempt = 0
            while True:
                remaining = renews["expires_at"] - time.time()
                assert remaining > 0, cluster.debug_logs()
                gateway = cluster.data_api_urls[attempt % len(cluster.data_api_urls)]
                attempt += 1
                try:
                    response = client.post(
                        gateway + feed_path + "/renew",
                        json={"expires_at": renewed_until},
                        timeout=min(5, remaining),
                    )
                except (requests.ConnectionError, requests.Timeout):
                    pass
                else:
                    if response.status_code == 200:
                        assert response.json() == {"expires_at": renewed_until}, (
                            response.text
                        )
                        break
                    assert response.status_code in (408, 503, 504) or (
                        response.status_code == 409
                        and response.json().get("error") == "changefeed_retry_required"
                    ), response.text
                time.sleep(0.1)
            observed = wait_until(
                lambda: leases_at(successor),
                timeout_s=40,
                interval_s=0.2,
            )
            assert observed is not None, cluster.debug_logs()
        finally:
            if previous.poll() is None:
                previous.send_signal(signal.SIGCONT)

        caught_up = wait_until(lambda: leases_at(owner), timeout_s=30, interval_s=0.2)
        assert caught_up == observed, cluster.debug_logs()
        cluster.assert_processes_alive()

        # Reopen just the former owner and its successor. Both must recover the
        # lease decisions from their existing durable state.
        for process in cluster.metadata_procs:
            process.kill()
        for process in cluster.metadata_procs:
            process.wait(timeout=10)
        with ThreadPoolExecutor(max_workers=2) as executor:
            restarts = [
                executor.submit(
                    cluster.restart_crashed_node, metadata=True, index=voter
                )
                for voter in (owner, successor)
            ]
            for restart in restarts:
                restart.result()
        for voter in (owner, successor):
            state = wait_until(lambda: leases_at(voter), timeout_s=30, interval_s=0.2)
            assert state == observed, cluster.debug_logs()

        offline = next(
            voter
            for voter in range(len(cluster.metadata_procs))
            if voter not in (owner, successor)
        )
        backups._batch_cluster_docs_when_writable(
            cluster,
            client,
            table,
            inserts={"after_handoff": {"count": 1}},
            offline_metadata=offline,
        )

        recovered_url = cluster.data_api_urls[1] + feed_path
        progress = _changefeed_call(client, "GET", recovered_url).json()
        assert progress["acknowledged_cursor"] == cursor, progress
        next_page = _next_feed_page(cluster, client, recovered_url, cursor)
        (event,) = next_page.json()["events"]
        assert event["operation"] == "insert", event
        assert event["key"]["value"] == "after_handoff", event
        assert event["after"]["count"] == 1, event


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
def test_changefeed_rejects_unconfirmed_pressure_at_current_revision(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"pressure_report_{time.time_ns()}"
    with requests.Session() as client:
        client.auth = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 1, "indexes": {}}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        feed = _changefeed_call(
            client,
            "POST",
            f"{cluster.data_api_urls[0]}/changefeeds",
            headers={"Idempotency-Key": table},
            json={"tables": [table], "include": "keys_and_versions"},
        ).json()

    owner = wait_until(
        lambda: _changefeed_expiry_worker(cluster),
        timeout_s=30,
        ready_when=lambda index: index is not None,
    )
    assert owner is not None, cluster.debug_logs()
    admin = cluster.metadata_admin_urls[owner]
    read = _changefeed_state_reader(admin)
    state = wait_until(lambda: read(feed["id"]), timeout_s=10)
    assert state["phase"] == "streaming"
    # Model a delayed report after storage pressure cleared. The original
    # revision, consumer identity and epoch still match the live catalog.
    write = {
        "id": state["id"],
        "authority": state["authority"],
        "owner": state["definition"]["owner"],
        "authorization": state["definition"]["authorization"],
        "expected_revision": state["revision"],
        "expected_epoch": state["epoch"],
        "mutation": {"reset": "quota"},
    }
    head = requests.get(
        f"{admin}/metadata/v1/head",
        headers={**internal_service_headers(), "X-Antfly-Routing-Remaining-Ms": "5000"},
        timeout=5,
    )
    head.raise_for_status()
    reply = requests.post(
        f"{admin}/internal/v1/catalog/changefeed-state-v1",
        headers={**internal_service_headers(), "X-Antfly-Routing-Remaining-Ms": "5000"},
        json={
            "action": "mutate",
            "metadata_group_id": head.json()["metadata_group_id"],
            "metadata_incarnation": head.json()["metadata_incarnation"],
            "write": json.dumps(write),
        },
        timeout=10,
    )
    # The private transport reports delegated failures as uncertain. A
    # linearizable read resolves the outcome without retrying the mutation.
    assert reply.status_code == 503, reply.text
    assert "changefeed mutation outcome unknown" in reply.text
    observed = wait_until(lambda: read(feed["id"]), timeout_s=10)
    assert observed["phase"] == "streaming"
    assert observed["revision"] == state["revision"]


def test_changefeed_pressure_reconciles_with_strong_reads_only():
    client = Mock(spec_set=["get"])
    tables = ("http://original/table", "http://second/table", "http://third/table")
    found = Mock(status_code=200)
    found.json.return_value = {"ordinal": 15}
    client.get.side_effect = [requests.ReadTimeout(), Mock(status_code=404), found]
    assert _reconcile_pressure_write(client, tables, 15, "unknown", str)
    assert [call.args[0] for call in client.get.call_args_list] == [
        f"{table}/documents/row-15" for table in tables
    ]
    for call in client.get.call_args_list:
        assert call.kwargs["params"] == {
            "consistency": "read_index",
            "fields": "ordinal",
        }
        assert 0 < call.kwargs["timeout"] <= 5

    client.get.reset_mock()
    client.get.side_effect = [found]
    with pytest.raises(AssertionError, match="Wrong marker"):
        _reconcile_pressure_write(client, tables, 16, "unknown", str)
    assert client.get.call_count == 1
    found.json.return_value = {"ordinal": False}
    client.get.side_effect = [found]
    with pytest.raises(AssertionError, match="Wrong marker"):
        _reconcile_pressure_write(client, tables, 0, "unknown", str)


@pytest.fixture
def pressure_transport(monkeypatch):
    client = Mock(spec_set=["get", "post", "request"])
    now = 0.0

    def advance(seconds):
        nonlocal now
        now += seconds

    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(time, "sleep", advance)

    def reply(status, value):
        response = requests.Response()
        response.status_code = status
        response._content = (
            value.encode() if isinstance(value, str) else json.dumps(value).encode()
        )
        return response

    client.request.side_effect = [
        reply(201, {"id": "feed", "cursor": "cursor"}),
        reply(409, {"error": "changefeed_resynchronization_required"}),
    ]
    return client, reply


@pytest.mark.parametrize(
    "outcome",
    ["observed", "absent", "disconnect", "mixed", "redirect", "throttle", "late"],
)
def test_changefeed_pressure_routes_only_fresh_raft_writes(pressure_transport, outcome):
    apis = ("http://a", "http://b", "http://c")
    client, reply = pressure_transport
    budgets = []

    def owner(remaining):
        budgets.append(remaining)
        time.sleep(remaining if outcome == "late" and len(budgets) == 15 else 0.25)
        return (len(budgets) - 1) % len(apis)

    refusal = {
        "code": "transaction_precommit_read_unavailable",
        "retryable": True,
        "retry_after_ms": 1250,
    }
    uncertain = reply(409, "write outcome unknown")
    if outcome == "disconnect":
        uncertain = requests.ReadTimeout()
    if outcome == "mixed":
        uncertain = reply(503, refusal | {"mutation_outcome": "unknown"})
    if outcome == "redirect":
        uncertain = reply(307, "different leader")
    backpressure = {"code": "table_backpressured", "retryable": True}
    if outcome == "throttle":
        backpressure["mutation_outcome"] = "unknown"
    throttled = reply(429, backpressure)
    throttled.headers["Retry-After"] = "1"
    accepted = reply(201, {"status": "committed"})
    client.post.side_effect = (
        [accepted] * 13
        + [reply(503, refusal), uncertain]
        + [accepted] * 8
        + [throttled]
        + [accepted] * 7
    )
    missing = reply(404, {})
    client.get.side_effect = [missing, missing, reply(200, {"ordinal": 13})] + [
        reply(200, {"ordinal": i}) for i in range(29)
    ]
    if outcome == "absent":
        client.get.side_effect = None
        client.get.return_value = missing

    def run():
        _exercise_changefeed_pressure(
            client,
            apis[0],
            "docs",
            str,
            read_state=lambda _: {"phase": "reset_required", "reset_reason": "quota"},
            cold_restart=lambda: apis,
            observation_apis=apis[1:],
            raft_writer=owner,
        )

    if outcome == "late":
        with pytest.raises(AssertionError, match="Write 13 routing timed out"):
            run()
        assert client.post.call_count == 14
        assert budgets[13:15] == [60, 58.5]
        return
    if outcome == "absent":
        with pytest.raises(pytest.fail.Exception, match="Write 13 remained uncertain"):
            run()
        assert len(budgets) == client.post.call_count == 15
        assert client.get.call_count >= 3
        assert time.monotonic() == pytest.approx(15 * 0.25 + 1.25 + 30)
    elif outcome in ("redirect", "throttle"):
        with pytest.raises(
            AssertionError, match="HTTP 307|Unrecognized write backpressure"
        ):
            run()
        assert client.post.call_count == (15 if outcome == "redirect" else 24)
    else:
        run()
        assert len(budgets) == client.post.call_count == 31
        writers = {
            next(iter(call.kwargs["json"]["inserts"])): call.args[0].removesuffix(
                "/batch"
            )
            for call in client.post.call_args_list
        }
        for i, call in enumerate(client.get.call_args_list[3:]):
            assert call.args[0].endswith(f"/documents/row-{i}")
            assert not call.args[0].startswith(writers[f"row-{i}"])
        assert client.get.call_count == 3 + 29
    assert budgets[13:15] == [60, 58.5]
    before, after = client.post.call_args_list[13:15]
    assert before.args[0] == f"{apis[1]}/tables/docs/batch"
    assert after.args[0] == f"{apis[2]}/tables/docs/batch"
    assert before.kwargs["json"] == after.kwargs["json"]
    assert after.kwargs["allow_redirects"] is False
    assert after.kwargs["timeout"] == 58.25
    assert after.kwargs["headers"] is None


@pytest.mark.parametrize("outcome", ["rejected", "lost", "absent", "mixed"])
def test_changefeed_pressure_changes_identity_only_on_fresh_rejection(
    pressure_transport, outcome
):
    client, reply = pressure_transport
    refusal = {"code": "table_backpressured", "retryable": True}
    if outcome == "mixed":
        refusal["mutation_outcome"] = "unknown"
    throttled = reply(429, refusal)
    throttled.headers["Retry-After"] = "1"
    accepted = reply(201, {"status": "committed"})
    missing = reply(404, {})
    client.get.return_value = missing
    if outcome == "lost":
        client.get.side_effect = [missing, missing, reply(200, {"ordinal": 22})]
    first = requests.ReadTimeout() if outcome in ("lost", "absent") else throttled
    client.post.side_effect = [accepted] * 22 + [first, throttled] + [accepted] * 7

    def run():
        _exercise_changefeed_pressure(
            client,
            "http://a",
            "docs",
            str,
            read_state=lambda _: {"phase": "reset_required", "reset_reason": "quota"},
            write_group=71,
        )

    if outcome == "mixed":
        with pytest.raises(AssertionError, match="Unrecognized write backpressure"):
            run()
        assert client.post.call_count == 23
        return
    if outcome == "absent":
        with pytest.raises(pytest.fail.Exception, match="Write 22 remained uncertain"):
            run()
        assert client.post.call_count == 24
    else:
        run()
        assert client.post.call_count == (31 if outcome == "rejected" else 30)

    calls = [
        call
        for call in client.post.call_args_list
        if "row-22" in call.kwargs["json"]["inserts"]
    ]
    keys = [call.kwargs["headers"]["Idempotency-Key"] for call in calls]
    assert all(call.kwargs["json"] == calls[0].kwargs["json"] for call in calls)
    assert all(key.startswith("71:") for key in keys)
    if outcome == "rejected":
        assert len(set(keys)) == len(keys) == 3
        client.get.assert_not_called()
    else:
        assert len(keys) == 2 and keys[0] == keys[1]
        assert client.get.call_count >= 3


@backups.both_replication_backends
def test_distributed_changefeed_releases_history_pressure(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"history_pressure_{time.time_ns()}"
    with requests.Session() as client:
        client.auth = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 1, "indexes": {}}
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        (group,) = topology[1]

        def raft_writer(remaining):
            return cluster.wait_for_group_work_owner(
                client, table, group, timeout_s=remaining
            )

        def cold_restart():
            cluster.assert_processes_alive()
            _restart_data_voters(cluster)
            return cluster.data_api_urls

        def debug_logs():
            # Diagnostic reports can explain lag or an election. They do
            # not establish either acceptance or rejection of this row.
            try:
                reports = backups._membership_observation(
                    cluster.metadata_snapshots(annotate_names=False),
                    group,
                    cluster.data_node_ids,
                )
            except (AssertionError, ValueError, requests.RequestException) as exc:
                reports = type(exc).__name__
            return f"data group {group}: {reports}\n{cluster.debug_logs()}"

        _exercise_changefeed_pressure(
            client,
            cluster.data_api_urls[0],
            table,
            debug_logs,
            _changefeed_state_reader(cluster.metadata_admin_urls[1]),
            cold_restart=cold_restart,
            write_group=group if cluster.supports_identified_document_batches else None,
            observation_apis=cluster.data_api_urls[1:],
            raft_writer=raft_writer if cluster.data_backend == "raft" else None,
        )


def _cross_shard_feed(cluster, client):
    table = f"completion_feed_{time.time_ns()}"
    backups._create_cluster_table_when_admitted(
        cluster, client, table, {"num_shards": 3}
    )
    topology = wait_until(
        lambda: cluster.fully_replicated_topology(table), timeout_s=90
    )
    assert topology, cluster.debug_logs()
    table_id, groups = topology
    if cluster.backend == "raft":
        # Strong reads can succeed before the completion coordinator can
        # resolve every Raft participant's leader from metadata.
        for group in sorted(groups):
            cluster.wait_for_group_leader(group)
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
    created = _changefeed_call(
        client,
        "POST",
        f"{cluster.data_api_urls[0]}/changefeeds",
        headers={"Idempotency-Key": table},
        json={"tables": [table], "include": "rows"},
    ).json()
    return table, documents, created


def _feed_page(client, url, cursor):
    return _changefeed_call(
        client,
        "GET",
        f"{url}/events",
        params={"after": cursor, "limit": 10},
    )


def _next_feed_page(cluster, client, url, cursor):
    reply = wait_until(
        lambda: _feed_page(client, url, cursor),
        timeout_s=45,
        ready_when=lambda reply: bool(reply.json()["events"]),
    )
    assert reply, cluster.debug_logs()
    return reply


def _assert_completion_transaction(
    cluster, client, url, cursor, reply, documents, transaction_id
):
    seen = {}
    for _ in range(len(documents)):
        payload = reply.json()
        transaction = payload["transaction"]
        assert transaction["transaction_id"] == transaction_id
        for event in payload["events"]:
            assert event["kind"] == "document_committed"
            assert event["transaction_id"] == transaction_id
            key = event["key"]["value"]
            assert key not in seen
            seen[key] = event["after"]
        cursor = reply.headers["Antfly-Changefeed-Cursor"]
        _changefeed_call(client, "POST", f"{url}/ack", json={"cursor": cursor})
        if transaction["complete"]:
            break
        reply = _next_feed_page(cluster, client, url, cursor)
    else:
        pytest.fail(cluster.debug_logs())
    assert seen == documents
    tail = _feed_page(client, url, cursor)
    assert tail.json()["events"] == [], tail.text


@backups._replication_backends(auth_enabled=True)
@pytest.mark.parametrize("include_parent", [False, True], ids=["child", "family"])
def test_initial_fk_child_changefeed_streams_cascade(
    distributed_feed_principal, three_by_three_backup_cluster, include_parent
):
    cluster = three_by_three_backup_cluster
    parent, child = "feed_parent", "feed_initial_child"
    schema = _schema(parent)
    schema["foreign_keys"][0]["not_valid"] = True
    base = cluster.data_api_urls[0]
    with requests.Session() as writer, requests.Session() as reader:
        writer.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        reader.auth = distributed_feed_principal
        for table, definition in ((parent, _schema()), (child, schema)):
            backups._create_cluster_table_when_admitted(
                cluster, writer, table, {"num_shards": 1, "schema": definition}
            )
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(table, shard_count=1),
                timeout_s=90,
            )
            assert topology, cluster.debug_logs()
            if cluster.backend == "raft":
                cluster.wait_for_group_leader(next(iter(topology[1])))
            assert backups._wait_for_constraints_enforced(writer, base, table), (
                cluster.debug_logs()
            )
        backups._batch_cluster_docs_when_writable(
            cluster, writer, parent, inserts={"parent": {"id": 17}}
        )
        admission = _changefeed_call(
            reader,
            "POST",
            f"{base}/changefeeds",
            headers={"Idempotency-Key": child},
            json={
                "tables": [parent, child] if include_parent else [child],
                "start": "now",
                "include": "rows",
            },
        ).json()
        url = f"{base}/changefeeds/{admission['id']}"
        backups._batch_cluster_docs_when_writable(
            cluster, writer, child, inserts={"child": {"id": 17}}
        )
        inserted = _next_feed_page(cluster, reader, url, admission["cursor"])
        assert [
            (event["key"]["value"], event["after"])
            for event in inserted.json()["events"]
        ] == [("child", {"id": 17})]
        cursor = inserted.headers["Antfly-Changefeed-Cursor"]
        _changefeed_call(reader, "POST", f"{url}/ack", json={"cursor": cursor})

        backups._batch_cluster_docs_when_writable(
            cluster, writer, parent, deletes=("parent",)
        )
        removed = {}
        expected = (
            {"parent": None, "child": None} if include_parent else {"child": None}
        )
        for _ in expected:
            page = _next_feed_page(cluster, reader, url, cursor)
            removed.update(
                (event["key"]["value"], event["after"])
                for event in page.json()["events"]
            )
            cursor = page.headers["Antfly-Changefeed-Cursor"]
            _changefeed_call(reader, "POST", f"{url}/ack", json={"cursor": cursor})
            if removed == expected:
                break
        assert removed == expected
        _changefeed_call(reader, "DELETE", url)


@backups._replication_backends()
def test_changefeed_continues_after_manual_shard_split(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"split_feed_{time.time_ns()}"
    base = cluster.data_api_urls[0]
    with requests.Session() as client:
        client.auth = distributed_feed_principal
        backups._create_cluster_table_when_admitted(
            cluster, client, table, {"num_shards": 1}
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        table_id, _ = topology
        admitted = _changefeed_call(
            client,
            "POST",
            f"{base}/changefeeds",
            headers={"Idempotency-Key": table},
            json={"tables": [table], "include": "rows"},
        ).json()
        feed = f"{base}/changefeeds/{admitted['id']}"
        before = {"doc:z": {"rank": 1}}
        backups._batch_cluster_docs_when_writable(
            cluster, client, table, inserts=before
        )
        page = _next_feed_page(cluster, client, feed, admitted["cursor"])
        assert {
            event["key"]["value"]: event["after"] for event in page.json()["events"]
        } == before
        cursor = page.headers["Antfly-Changefeed-Cursor"]
        _changefeed_call(client, "POST", f"{feed}/ack", json={"cursor": cursor})

        coordinator = (
            1
            if cluster.backend == "quepaxa"
            else cluster.metadata_stable_leader_id(timeout_s=20)
        )
        assert coordinator is not None, cluster.debug_logs()
        snapshot = cluster.metadata_snapshot(coordinator - 1, request_timeout_s=5)
        backups._admit_table_split(
            client,
            cluster.metadata_admin_urls,
            cluster.metadata_snapshot_response,
            snapshot,
            table_id,
            "doc:m",
            route=coordinator - 1,
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=90,
        ), cluster.debug_logs()

        groups = _published_feed_roster(client, base, table, 2)
        after = {"doc:b": {"rank": 2}, "doc:y": {"rank": 3}}
        for key, value in after.items():
            backups._batch_cluster_docs_when_writable(
                cluster, client, table, inserts={key: value}
            )
        observed = {}
        for _ in after:
            page = _next_feed_page(cluster, client, feed, cursor)
            for event in page.json()["events"]:
                key = event["key"]["value"]
                assert key not in observed
                observed[key] = event["after"]
            cursor = page.headers["Antfly-Changefeed-Cursor"]
            _changefeed_call(client, "POST", f"{feed}/ack", json={"cursor": cursor})
            if len(observed) >= len(after):
                break
        assert observed == after
        assert _feed_page(client, feed, cursor).json()["events"] == []
        _changefeed_call(client, "DELETE", feed)
        assert _published_feed_roster(client, base, table, 2) == groups


@backups.both_replication_backends
def test_changefeed_drains_donor_before_online_merge_publishes(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    base = cluster.data_api_urls[0]
    feed = cursor = None
    pending = {"0:feed": {"title": "last donor event"}}

    with requests.Session() as reader:
        reader.auth = distributed_feed_principal

        def create_feed(owner, writer, table, documents):
            nonlocal feed, cursor
            created = _changefeed_call(
                reader,
                "POST",
                f"{base}/changefeeds",
                headers={"Idempotency-Key": table},
                json={"tables": [table], "include": "rows"},
            ).json()
            feed = f"{base}/changefeeds/{created['id']}"
            cursor = created["cursor"]
            backups._batch_cluster_docs_when_writable(
                owner, writer, table, inserts=pending
            )
            documents.update(pending)

        def drain_donor(owner, table_id, donor, receiver, table, _documents):
            nonlocal cursor

            def cutover():
                for snapshot in owner.metadata_snapshots(request_timeout_s=2):
                    if snapshot is None:
                        continue
                    ranges = {
                        int(row["group_id"])
                        for row in snapshot["ranges"]
                        if int(row["table_id"]) == table_id
                    }
                    assert {donor, receiver} <= ranges, (
                        "donor retired before its final event was acknowledged",
                        ranges,
                    )
                    for record in snapshot["merge_transitions"]:
                        if int(record["donor_group_id"]) != donor:
                            continue
                        assert record.get("online") is None, record
                        assert int(record["receiver_group_id"]) == receiver
                        assert record.get("rollback_reason") is None, record
                        if record["phase"] == "cutover_pending":
                            return record
                return None

            state = wait_until(cutover, timeout_s=90)
            assert state, owner.debug_logs()
            assert feed and cursor
            page = _next_feed_page(owner, reader, feed, cursor)
            assert {
                event["key"]["value"]: event["after"] for event in page.json()["events"]
            } == pending
            _restart_data_voters(owner, elect_without=donor)
            replay = _feed_page(reader, feed, cursor)
            assert replay.content == page.content
            assert (
                replay.headers["Antfly-Changefeed-Cursor"]
                == page.headers["Antfly-Changefeed-Cursor"]
            )
            # A replayable response alone is insufficient. The old range must
            # remain installed after the cold restart until this cursor is acked.
            assert wait_until(cutover, timeout_s=30), owner.debug_logs()
            cursor = page.headers["Antfly-Changefeed-Cursor"]
            _changefeed_call(reader, "POST", f"{feed}/ack", json={"cursor": cursor})

            # A feed read advances the donor's durable retirement receipt.
            def drained_cutover():
                assert _feed_page(reader, feed, cursor).json()["events"] == []
                return owner.fully_replicated_topology(table, shard_count=2)

            assert wait_until(drained_cutover, timeout_s=90), owner.debug_logs()

        table = backups._exercise_online_document_merge(
            cluster,
            expect_statement=True,
            before_merge=create_feed,
            after_accept=drain_donor,
            request_auth=distributed_feed_principal,
            documents={
                "0:large": {"title": "donor"},
                "0:small": {"title": "donor companion"},
                "8:base": {"title": "receiver"},
                "z:untouched": {"title": "remaining shard"},
            },
        )
        written = {"0:after": {"title": "now on the receiver"}}
        backups._batch_cluster_docs_when_writable(
            cluster, reader, table, inserts=written
        )
        page = _next_feed_page(cluster, reader, feed, cursor)
        assert {
            event["key"]["value"]: event["after"] for event in page.json()["events"]
        } == written
        _changefeed_call(reader, "DELETE", feed)


@backups.both_replication_backends
def test_changefeed_replays_one_cross_shard_transaction_after_cold_restart(
    distributed_feed_principal, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    with requests.Session() as client:
        client.auth = distributed_feed_principal
        table, documents, created = _cross_shard_feed(cluster, client)
        origin = cluster.data_api_urls[0]
        response = client.post(
            f"{origin}/tables/{table}/batch",
            json={"inserts": documents, "sync_level": "write"},
            timeout=20,
        )
        assert response.ok, f"{response.text}\n{cluster.debug_logs()}"

        cursor = created["cursor"]
        suffix = f"/changefeeds/{created['id']}"
        page = _next_feed_page(cluster, client, origin + suffix, cursor)
        _restart_data_voters(cluster)

        url = cluster.data_api_urls[1] + suffix
        replay = _feed_page(client, url, cursor)
        assert replay.content == page.content
        assert (
            replay.headers["Antfly-Changefeed-Cursor"]
            == page.headers["Antfly-Changefeed-Cursor"]
        )
        _assert_completion_transaction(
            cluster,
            client,
            url,
            cursor,
            replay,
            documents,
            page.json()["transaction"]["transaction_id"],
        )


@pytest.mark.parametrize("owner_link_fault", ["completion_commit_reply"], indirect=True)
@backups.both_replication_backends
def test_changefeed_recovers_after_losing_durable_commit_reply(
    distributed_feed_principal, owner_link_fault, three_by_three_backup_cluster
):
    cluster, fault = three_by_three_backup_cluster, owner_link_fault
    with requests.Session() as client:
        client.auth = distributed_feed_principal
        table, documents, created = _cross_shard_feed(cluster, client)

        # Route every completion phase through the proxy. Dropping the first
        # successful COMMIT response interrupts the frontend before it starts
        # resolving followers or publishing the certificate.
        with (
            cluster.additional_data_frontend() as (origin, frontend_log, frontend),
            ThreadPoolExecutor(max_workers=1) as executor,
        ):

            def routes_ready():
                for key in documents:
                    reply = client.get(
                        f"{origin}/tables/{table}/documents/{quote(key, safe='')}",
                        params={"consistency": "read_index"},
                        timeout=5,
                    )
                    if reply.status_code in (503, 504):
                        return False
                    assert reply.status_code == 404, reply.text
                return True

            assert wait_until(routes_ready, timeout_s=30), (
                f"{backups._read_log_tail(frontend_log)}\n{cluster.debug_logs()}"
            )

            def submit_until_commit():
                deadline = time.monotonic() + 40
                response = None
                while (remaining := deadline - time.monotonic()) > 0:
                    response = requests.post(
                        f"{origin}/tables/{table}/batch",
                        auth=distributed_feed_principal,
                        json={"inserts": documents, "sync_level": "write"},
                        timeout=remaining,
                    )
                    if fault.reply_dropped.is_set():
                        return response
                    # The routed table API can reject the write before
                    # participant dispatch while the leader view converges.
                    delay = (
                        0.1
                        if response.status_code == 503
                        and response.text.strip() == "write unavailable"
                        else precommit_batch_retry_delay(response)
                    )
                    if delay is None or delay >= deadline - time.monotonic():
                        break
                    time.sleep(delay)
                return response

            fault.reject_first_completion = cluster.backend == "quepaxa"
            fault.heal_with_lost_reply()
            pending = executor.submit(submit_until_commit)
            wait_until(
                lambda: fault.reply_dropped.is_set() or pending.done(),
                timeout_s=40,
                interval_s=0.02,
            )
            if not fault.reply_dropped.is_set():
                result = pending.result() if pending.done() else None
                pytest.fail(
                    f"commit reply not observed, public response: "
                    f"{result.status_code if result is not None else None} "
                    f"{result.text if result is not None else ''}\n"
                    f"transaction phases: {fault.transaction_observations}\n"
                    f"owner failures: {fault.failed_responses()}\n"
                    f"{backups._read_log_tail(frontend_log)}\n{cluster.debug_logs()}"
                )
            coordinator, committed = fault.accepted_request
            if cluster.backend == "quepaxa":
                rejected_voter, rejected = fault.rejected_completion
                assert coordinator != rejected_voter
                assert rejected == committed
                # The accepted proposal lost its reply. The ingress must
                # return an unknown outcome once it can no longer prove that
                # the decision was rejected before proposal.
                response = pending.result(timeout=25)
                assert response.status_code == 409, response.text
                assert response.json()["code"] == "transaction_outcome_unknown"
            interrupted = [frontend, *cluster.data_procs]
            for process in interrupted:
                process.kill()
            for process in interrupted:
                process.wait(timeout=10)
            try:
                response = pending.result(timeout=25)
                assert not response.ok, response.text
            except requests.RequestException:
                pass

        # Every participant must have accepted exactly one BEGIN and one
        # PREPARE for this transaction before the lost COMMIT reply.
        def accepted_paths(phase):
            return [
                path
                for _, path, observed, status, _, txn_id in fault.transaction_observations
                if observed == phase
                and status == 201
                and txn_id == committed["_transaction"]["txn_id"]
            ]

        begun = accepted_paths("begin_ordinary_completion_v1")
        prepared = accepted_paths("prepare_ordinary_completion_v1")
        assert len(begun) == len(set(begun)) == len(documents), (
            fault.transaction_observations
        )
        assert sorted(prepared) == sorted(begun), fault.transaction_observations

        # Leave the voter that accepted the COMMIT offline and reopen only
        # the surviving majority. A retry of the original write could hide
        # missing recovery, so the rest of the test only reads and acks.
        survivors = [index for index in range(3) if index != coordinator]
        for index in survivors:
            cluster.restart_crashed_node(metadata=False, index=index)
        url = f"{cluster.data_api_urls[survivors[0]]}/changefeeds/{created['id']}"
        cursor = created["cursor"]
        page = _next_feed_page(cluster, client, url, cursor)
        _assert_completion_transaction(
            cluster,
            client,
            url,
            cursor,
            page,
            documents,
            page.json()["transaction"]["transaction_id"],
        )
        assert cluster.data_procs[coordinator].poll() is not None
