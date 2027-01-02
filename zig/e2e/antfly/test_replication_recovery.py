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

"""Run document and catalog recovery workloads against both distributed engines."""

import hashlib
import json
import os
import secrets
import socket
import subprocess
import time
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backups
from helpers import execute_distributed_sql, wait_until
from recovery_files import embedded_markers
from replication_matrix import CATALOG_CAPABILITY_FIELDS, supports_hosted_catalog
from replication_recovery_workload import (
    DELETED_KEYS,
    INITIAL_ROWS,
    RECOVERY_INDEX,
    RECOVERY_SCHEMA,
    UPDATED_ROWS,
    assert_recovered_workload,
    assert_recovery_index,
    assert_recovery_sql_rows,
    assert_strong_document_reads_unavailable,
    assert_workload_state,
    create_recovery_index,
    establish_recovery_prefix,
    read_recovery_sql,
    withhold_batch_reply,
    withhold_recovery_batch_reply,
)
from test_catalog_resilience import read_pages
from test_system_catalog import _committed_sql_catalog_receipt

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


def _assert_restore_report_routes(cluster, table_id, group_id):
    """Send a late report to an ordinary range. It cannot start a restore."""
    identity = {
        "table_id": int(table_id),
        "node_id": cluster.data_node_ids[0],
        "group_id": group_id,
    }
    report = {**identity, "backup_id": "prior-attempt"}
    for path, payload, status in (
        ("restore-progress", report, 202),
        ("restore-progress/sync", {"upserts": [report, report]}, 400),
        ("restore-progress/sync", {"upserts": [report]}, 202),
        ("restore-progress/remove", identity, 202),
        ("tables/catalog_dispatch/restore", {}, 400),
    ):
        owner = cluster.wait_for_metadata_work_owner()
        response = requests.post(
            f"{cluster.metadata_admin_urls[owner]}/internal/v1/{path}",
            headers=backups.internal_service_headers(),
            json=payload,
            timeout=10,
        )
        assert response.status_code == status, (path, response.text)


@backups.both_replication_backends
def test_public_metadata_catalog_dispatch(
    three_by_three_backup_cluster, record_property
):
    """Drive DDL through metadata's public listener and read it on a data server."""
    cluster = three_by_three_backup_cluster
    # Every voter must expose the same application contract, even when
    # only one of them currently owns background maintenance.
    contracts = []
    for base in cluster.metadata_admin_urls:
        response = requests.get(
            base + "/metadata/v1/capabilities",
            headers=backups.internal_service_headers(),
            timeout=10,
            allow_redirects=False,
        )
        assert response.status_code == 200, response.status_code
        payload = response.json()
        contract = {name: payload[name] for name in CATALOG_CAPABILITY_FIELDS}
        assert supports_hosted_catalog(contract), contract
        contracts.append(contract)
    assert len(contracts) == 3 and contracts == [contracts[0]] * 3, contracts
    for name, value in contracts[0].items():
        record_property(name, value)
    table = "catalog_dispatch"
    path = f"/tables/{table}"
    data_url = cluster.data_api_urls[0] + path

    def catalog():
        owner = cluster.wait_for_metadata_work_owner()
        return cluster.metadata_admin_urls[owner] + "/db/v1"

    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        created = session.post(catalog() + path, json={"num_shards": 1}, timeout=30)
        assert created.status_code == 200, created.text
        table_id = created.json()["table_id"]
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        catalog_id, (group,) = topology
        assert catalog_id == int(table_id)
        _assert_restore_report_routes(cluster, catalog_id, group)
        updated = session.put(
            catalog() + path + "/schema", json=RECOVERY_SCHEMA, timeout=30
        )
        assert updated.status_code == 200, updated.text
        version = updated.json()["schema"]["version"]

        def migrated():
            observed = session.get(data_url, timeout=10)
            observed.raise_for_status()
            info = observed.json()
            assert info["table_id"] == table_id
            return not info.get("migration") and info["schema"]["version"] == version

        assert wait_until(migrated, timeout_s=90), cluster.debug_logs()
        create_recovery_index(session, catalog(), table)
        index_path = f"/indexes/{RECOVERY_INDEX}"

        # Metadata is authoritative. A different process may still be
        # serving the previous projection while its routing watch advances.
        def observe(path, expected_status):
            observed = session.get(data_url + path, timeout=15)
            assert observed.status_code in (200, 404), observed.text
            return observed.status_code == expected_status

        assert wait_until(lambda: observe(index_path, 200), timeout_s=30), (
            cluster.debug_logs()
        )
        dropped = session.delete(catalog() + path + index_path, timeout=30)
        assert dropped.status_code == 201, dropped.text
        assert wait_until(lambda: observe(index_path, 404), timeout_s=30), (
            cluster.debug_logs()
        )

        # Exercise both the forwarding client and the internal response
        # independently. A successful DELETE may not be delivered twice.
        for name in ("gateway", "position"):
            suffix = f"/indexes/{name}"
            created = session.post(
                data_url + suffix, json={"type": "full_text"}, timeout=30
            )
            assert created.status_code == 201, created.text
            assert wait_until(
                lambda suffix=suffix: observe(suffix, 200), timeout_s=30
            ), cluster.debug_logs()
            if name == "gateway":
                deleted = session.delete(data_url + suffix, timeout=30)
                assert deleted.status_code == 201, deleted.text
            else:
                owner = cluster.wait_for_metadata_work_owner()
                # Internal mutations use the catalog's physical name. The
                # application resolves a public name in its database scope.
                snapshot = cluster.metadata_snapshot(owner, request_timeout_s=5)
                (physical,) = [
                    entry["name"]
                    for entry in snapshot["tables"]
                    if int(entry["table_id"]) == catalog_id
                ]
                deleted = requests.delete(
                    cluster.metadata_admin_urls[owner]
                    + "/internal/v1/tables/"
                    + quote(physical, safe=":")
                    + suffix,
                    headers=backups.internal_service_headers(),
                    timeout=30,
                )
                assert deleted.status_code == 204, deleted.text
                stamp = json.loads(deleted.headers["X-Antfly-Catalog-Mutation-Stamp"])
                assert stamp["metadata_group_id"] > 0
                assert len(stamp["metadata_incarnation"]) == 32
                assert any(stamp["metadata_incarnation"])
                assert stamp["term"] > 0 and stamp["index"] > 0
            assert wait_until(
                lambda suffix=suffix: observe(suffix, 404), timeout_s=30
            ), cluster.debug_logs()

        def enrichment_present():
            current = session.get(data_url, timeout=10)
            current.raise_for_status()
            return any(
                item.get("name") == "head" and item.get("kind") == "chunk"
                for item in current.json().get("artifact_enrichments", [])
            )

        recipe = path + "/artifacts/head/enrichment"
        added = session.put(
            catalog() + recipe,
            json={"kind": "chunk", "field": "title", "chunk_size": 64},
            timeout=30,
        )
        assert added.ok, added.text
        assert wait_until(enrichment_present, timeout_s=30), cluster.debug_logs()
        removed = session.delete(catalog() + recipe, timeout=30)
        assert removed.ok, removed.text
        assert wait_until(lambda: not enrichment_present(), timeout_s=30), (
            cluster.debug_logs()
        )
        retired = session.delete(catalog() + path, timeout=30)
        assert wait_until(lambda: observe("", 404), timeout_s=30), cluster.debug_logs()
        assert retired.status_code == 204, (retired.text, cluster.debug_logs())
    cluster.assert_processes_alive()


@backups.both_replication_backends
def test_catalog_reopens_after_admin_listener_conflict(three_by_three_backup_cluster):
    """A failed public bind must leave the same peer, roots and journal usable."""
    cluster = three_by_three_backup_cluster
    with requests.Session() as session:
        before = backups._create_cluster_table_when_admitted(
            cluster, session, "before_bind_failure", {"num_shards": 1}
        )
        owner = cluster.wait_for_metadata_work_owner()
        process = cluster.metadata_procs[owner]
        process.kill()
        process.wait(timeout=10)
        peer, admin = cluster._metadata_listener_ports(owner)
        ports = cluster.port_reservations
        # Keep the sibling peer port available. Fail the later admin bind
        # when recovery has already opened the original catalog directory.
        with ports.handoff_to(
            (admin,), lambda: socket.create_server((cluster.host, admin))
        ):
            command = cluster._metadata_command(owner + 1, recover=True)
            rejected = ports.handoff_to(
                (peer,),
                lambda: subprocess.run(
                    backups.debuggable_command(command),
                    env=cluster.process_env,
                    cwd=backups.REPO_ROOT,
                    capture_output=True,
                    timeout=45,
                    check=False,
                ),
            )
        assert rejected.returncode == 1, rejected.stderr[-2000:]
        assert b"error.AddressInUse" in rejected.stderr, rejected.stderr[-2000:]

        # Neither a surviving warm voter nor the two other disks alone can
        # satisfy the next write. The failed owner must reopen for a quorum.
        cluster.restart_cold_majority(metadata=True, voters=(owner, (owner + 1) % 3))
        # Exercise the cold quorum with a catalog write that does not start
        # a new document timeline. Raft requires live decoder votes from
        # every member for that additional step, even after a prior CREATE.
        offline = (owner + 2) % 3
        quorum = backups._create_cluster_table_when_admitted(
            cluster,
            session,
            "quorum_after_bind_failure",
            {"num_shards": 1, "schema": backups._indexed_body_schema()},
            offline_metadata=offline,
        )
        required = {int(before["table_id"]), int(quorum["table_id"])}
        assert len(required) == 2

        def has_tables():
            snapshot = cluster.metadata_snapshot(owner, request_timeout_s=5)
            return required <= {int(row["table_id"]) for row in snapshot["ranges"]}

        assert wait_until(has_tables, timeout_s=45), cluster.debug_logs()
        cluster.restart_crashed_node(metadata=True, index=offline)
        after = backups._create_cluster_table_when_admitted(
            cluster, session, "after_bind_failure", {"num_shards": 1}
        )
        required.add(int(after["table_id"]))
        assert len(required) == 3
        assert wait_until(has_tables, timeout_s=45), cluster.debug_logs()


@pytest.fixture
def records_extension_store(monkeypatch):
    from test_extensions import RECORDS_PACKAGE_STORE

    monkeypatch.setenv("ANTFLY_EXTENSION_PACKAGE_STORE", str(RECORDS_PACKAGE_STORE))


@backups.both_replication_backends
def test_extension_lifecycle_survives_cold_catalog_quorum(
    records_extension_store, three_by_three_backup_cluster
):
    from test_extensions import (
        RECORDS_VERSION,
        _check_response,
        _exercise_extension_package_routes,
    )

    cluster = three_by_three_backup_cluster
    _exercise_extension_package_routes(
        cluster.data_urls[0],
        cluster.data_api_urls[0],
        cluster.backend,
        cluster.debug_logs,
    )
    path = "/extensions/v1/installed/records"
    with requests.Session() as session:

        def change(index, action, body=None):
            response = session.request(
                "PUT" if action == "config" else "POST",
                cluster.data_urls[index] + path + "/" + action,
                json=body or {},
                timeout=15,
            )
            if response.status_code >= 400:
                raise AssertionError(
                    (action, response.status_code, response.text, cluster.debug_logs())
                )
            return _check_response(response)

        config = '{"retention_days":7}'
        assert change(1, "config", {"config_json": config})["config_json"] == config
        assert change(2, "disable")["status"] == "disabled"
        cluster.restart_cold_majority(metadata=True)
        enabled = change(0, "enable")
        assert enabled["status"] == "ready" and enabled["config_json"] == config
        updated = change(1, "update", {"target_version": RECORDS_VERSION})
        assert updated["scope"] == enabled["scope"]
        assert change(2, "drop", {"mode": "cascade"})["dropped"] == "records"

        def removed():
            installed = _check_response(
                session.get(
                    cluster.data_urls[0] + "/extensions/v1/installed", timeout=10
                )
            )
            return all(item["name"] != "records" for item in installed)

        assert wait_until(removed, timeout_s=30), cluster.debug_logs()
    cluster.restart_crashed_node(metadata=True, index=0)
    cluster.assert_processes_alive()


@backups._replication_backends(auth_enabled=True, shared_bootstrap_admin=True)
def test_catalog_agent_job_survives_cold_worker_handoff(three_by_three_backup_cluster):
    _agent_job_handoff(three_by_three_backup_cluster, same_principal=True)


@backups._replication_backends(auth_enabled=True, shared_bootstrap_admin=False)
def test_catalog_agent_job_rejects_distinct_admin_after_handoff(
    three_by_three_backup_cluster,
):
    _agent_job_handoff(three_by_three_backup_cluster, same_principal=False)


def _agent_job_handoff(cluster, *, same_principal):
    jobs = "/db/v1/agents/research/jobs"
    missing = f"{jobs}/rsj_0123456789abcdef0123456789abcdef"

    current_owner = cluster.metadata_work_owner_once

    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)

        def ready_owner(path, status):
            def ready():
                voter = current_owner()
                if voter is None:
                    return None
                try:
                    response = session.get(
                        cluster.metadata_admin_urls[voter] + path, timeout=4
                    )
                except (requests.ConnectionError, requests.Timeout):
                    return None
                if response.status_code in (503, 504):
                    return None
                assert response.status_code == status, response.text
                return voter

            voter = wait_until(
                ready, timeout_s=40, ready_when=lambda owner: owner is not None
            )
            assert voter is not None, cluster.debug_logs()
            return voter

        first = ready_owner(missing, 404)
        accepted = session.post(
            cluster.metadata_admin_urls[first] + jobs,
            json={
                "request": {
                    "query": "recover the admitted agent job",
                    "queries": [{"table": "docs"}],
                    "generator": {
                        "provider": "ollama",
                        "model": "qualification",
                        "url": "http://127.0.0.1:1",
                    },
                },
                "advance": 0,
            },
            timeout=15,
        )
        assert accepted.status_code == 202, accepted.text
        original = accepted.json()
        location = accepted.headers["Location"]
        assert location == f"{jobs}/{original['job_id']}"
        assert ready_owner(location, 200) == first

        survivors = tuple(voter for voter in range(3) if voter != first)
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        second = ready_owner(location, 200 if same_principal else 404)
        assert second in survivors
        origin = cluster.metadata_admin_urls[second]
        if not same_principal:
            # The new worker has the job, but an independently created admin
            # with the same name and password cannot read or mutate it.
            for action, payload in (("cancel", None), ("advance", {"max_phases": 1})):
                denied = session.post(
                    f"{origin}{location}/{action}", json=payload, timeout=15
                )
                assert denied.status_code == 404, denied.text
            return
        recovered = session.get(origin + location, timeout=10)
        assert recovered.status_code == 200, recovered.text
        recovered_row = recovered.json()
        for field in ("job_id", "created_at_ms", "query"):
            assert recovered_row[field] == original[field]

        cancelled = session.post(origin + location + "/cancel", timeout=15)
        assert cancelled.status_code == 200, cancelled.text
        assert cancelled.json()["cancel_requested"] is True
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        third = ready_owner(location, 200)
        persisted = session.get(
            cluster.metadata_admin_urls[third] + location, timeout=10
        )
        assert persisted.status_code == 200, persisted.text
        assert persisted.json()["cancel_requested"] is True
        advanced = session.post(
            cluster.metadata_admin_urls[third] + location + "/advance",
            json={"max_phases": 1},
            timeout=15,
        )
        assert advanced.status_code == 200, advanced.text
        assert advanced.json()["job_id"] == original["job_id"]
        assert advanced.json()["state"] == "cancelled", advanced.text
        assert advanced.json()["cancel_requested"] is True


def _withhold_identified_reply(session, cluster, table, table_id):
    catalog = cluster.metadata_snapshot(0, request_timeout_s=5)
    (group_id,) = (
        shard["group_id"]
        for shard in catalog["ranges"]
        if int(shard["table_id"]) == table_id
    )
    headers = {"Idempotency-Key": f"{group_id}:lost-document-reply"}
    identified_batch = {
        "sync_level": "write",
        "inserts": {"doc:first": {"title": "first intermediate"}},
    }
    response = withhold_batch_reply(
        session, cluster.data_api_urls[0], table, identified_batch, headers=headers
    )
    assert response.status_code == 201, (response.text, cluster.debug_logs())
    receipt = response.json()
    assert receipt["status"] == "committed", receipt
    return headers, identified_batch, receipt


def _assert_identified_replay(session, cluster, voter, table, identified_reply):
    headers, identified_batch, original_receipt = identified_reply
    batch_url = f"{cluster.data_api_urls[voter]}/tables/{table}/batch"
    replay = session.post(batch_url, headers=headers, json=identified_batch, timeout=30)
    assert replay.status_code == 201, (replay.text, cluster.debug_logs())
    assert replay.json() == original_receipt, (replay.text, original_receipt)

    conflict = session.post(
        batch_url,
        headers=headers,
        json={
            **identified_batch,
            "inserts": {"doc:first": {"title": "conflict"}},
        },
        timeout=30,
    )
    assert conflict.status_code == 409, (conflict.text, cluster.debug_logs())
    assert conflict.text == "Idempotency-Key was already used for a different batch"


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [backups._quepaxa_backend(data_voters=4)],
    indirect=True,
)
def test_windowed_batch_replays_through_nonvoter_after_cold_quorums(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "windowed_batch_recovery"
    with requests.Session() as session:
        definition = backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "schema": RECOVERY_SCHEMA}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(
                table, shard_count=1, replica_count=3
            ),
            timeout_s=90,
        ), cluster.debug_logs()
        table_id = int(definition["table_id"])
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)
        (group,) = (
            int(shard["group_id"])
            for shard in snapshot["ranges"]
            if int(shard["table_id"]) == table_id
        )
        placed_nodes = {
            int(record["local_node_id"])
            for intent in snapshot["placement_intents"]
            if int((record := intent["record"])["group_id"]) == group
        }
        assert len(placed_nodes) == 3, placed_nodes
        (gateway_node,) = set(cluster.data_node_ids) - placed_nodes
        gateway = cluster.data_node_ids.index(gateway_node)
        members = sorted(cluster.data_node_ids.index(node) for node in placed_nodes)
        gateway_url = cluster.data_api_urls[gateway]
        batch_url = f"{gateway_url}/tables/{table}/batch"
        receipt = backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts=INITIAL_ROWS
        )
        assert receipt is not None and receipt["status"] == "committed", receipt

        old_batch = {
            "sync_level": "write",
            "inserts": {"doc:first": {"title": "first windowed intermediate"}},
        }
        issued = session.post(
            batch_url,
            json=old_batch,
            headers={"Idempotency-Key": f"issue:{group}"},
            timeout=30,
        )
        assert issued.status_code == 200, (issued.text, cluster.debug_logs())
        key = issued.json()["idempotency_key"]
        assert key.startswith("windowed-v1."), issued.json()
        assert_workload_state(session, gateway_url, table, table_id, rows=INITIAL_ROWS)
        tampered = key[:-1] + ("0" if key[-1] != "0" else "1")
        rejected = session.post(
            batch_url, json=old_batch, headers={"Idempotency-Key": tampered}, timeout=30
        )
        assert rejected.status_code == 400, rejected.text
        headers = {"Idempotency-Key": key}
        first = withhold_batch_reply(
            session, gateway_url, table, old_batch, headers=headers
        )
        assert first.status_code == 201, (first.text, cluster.debug_logs())
        assert first.json()["status"] == "committed", first.text
        newer = withhold_recovery_batch_reply(session, gateway_url, table)
        assert newer.status_code == 201, (newer.text, cluster.debug_logs())
        assert newer.json()["status"] == "committed", newer.text

        # Lose one original voter and cold-start the remaining majority and
        # the gateway on their original disks. The gateway still has no shard.
        survivors = members[1:]
        cluster.restart_cold_majority(metadata=True, voters=(1, 2))
        cluster.restart_cold_majority(metadata=False, voters=(*survivors, gateway))
        assert_workload_state(
            session,
            gateway_url,
            table,
            table_id,
            rows=UPDATED_ROWS,
            deleted_keys=DELETED_KEYS,
        )
        for node in (gateway, *survivors):
            _assert_identified_replay(
                session, cluster, node, table, (headers, old_batch, first.json())
            )
        assert_workload_state(
            session,
            gateway_url,
            table,
            table_id,
            rows=UPDATED_ROWS,
            deleted_keys=DELETED_KEYS,
        )


@backups.both_replication_backends
def test_large_batch_repairs_a_lagging_cold_voter(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    table = "large_batch_recovery"
    with requests.Session() as session:
        definition = backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1}
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        seed = {"before": {"payload": "ready"}}
        backups._batch_cluster_docs_when_writable(cluster, session, table, inserts=seed)
        lagging = 2
        if cluster.backend == "raft":
            leader = cluster.wait_for_group_leader(next(iter(topology[1])))
            if cluster.data_node_ids[lagging] == int(leader["leader_store_id"]):
                lagging = 1
        donor = 3 - lagging
        cluster.data_procs[lagging].kill()
        cluster.data_procs[lagging].wait(timeout=10)
        # One proposal exceeds the generic HTTP client's 4 MiB response
        # budget. Keep individual document lookups well below that limit.
        rows = {
            f"row-{i}": {"payload": hashlib.shake_256(bytes([i])).hexdigest(448 * 1024)}
            for i in range(5)
        }
        receipt = backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts=rows, offline_data=(lagging,), timeout_s=60
        )
        assert receipt is not None and receipt["status"] == "committed", receipt
        rows.update(seed)
        # Commit a marker on the first surviving pair. The lagging voter
        # must supply that marker when its donor is subsequently offline.
        for survivor in (donor, 0):
            cluster.restart_cold_majority(metadata=False, voters=(survivor, lagging))
            try:
                assert_workload_state(
                    session,
                    cluster.data_api_urls[lagging],
                    table,
                    int(definition["table_id"]),
                    rows=rows,
                    timeout_s=60,
                )
            except AssertionError as exc:
                # Preserve the first response. A second read could hide a
                # barrier failure as the cold voter finishes applying.
                exc.add_note(
                    f"{cluster.backend} survivor={survivor} lagging={lagging} "
                    f"marker_committed={'after' in rows}"
                )
                exc.add_note(cluster.debug_logs())
                raise
            if survivor == donor:
                marker = {"after": {"payload": "repaired"}}
                receipt = backups._batch_cluster_docs_when_writable(
                    cluster,
                    session,
                    table,
                    inserts=marker,
                    offline_data=(0,),
                    timeout_s=60,
                )
                assert receipt is not None and receipt["status"] == "committed", receipt
                rows.update(marker)


def _assert_routing_authority(cluster, voter, planned, group_id):
    """A live table and group stay owned, including after a cold restart."""
    base = cluster.metadata_admin_urls[voter]
    table_id = int(planned["table_id"])

    def get(path):
        response = requests.get(
            base + "/metadata/v1/" + path,
            headers=backups.internal_service_headers(),
            timeout=10,
        )
        assert response.status_code == 200, (path, response.text)
        return response.json()

    assert get("transitions/active") == {"split": [], "merge": []}
    assert [int(r["group_id"]) for r in get(f"tables/{table_id}/ranges")] == [group_id]
    placement = get(f"groups/{group_id}/placement")
    assert {int(r["store_id"]) for r in placement} == set(cluster.data_node_ids)

    def post(path, body):
        response = requests.post(
            base + "/internal/" + path,
            headers={
                **backups.internal_service_headers(),
                "X-Antfly-Routing-Remaining-Ms": "5000",
            },
            json=body,
            timeout=8,
        )
        assert response.status_code == 200, (path, response.text)
        return response.json()

    token = post("v1/catalog/routing-token", {})
    assert token["revision"] > 0
    ready = post("v1/catalog/graph-publication-journal-readiness", {})
    assert ready["activated_version"] >= 334
    assert ready["metadata_group_id"] == token["metadata_group_id"]
    assert ready["metadata_incarnation"] == token["metadata_incarnation"]
    prior = {**token, "revision": token["revision"] - 1}
    change = post("v2/catalog/routing-authority", {"observed_token": prior})
    assert change["disposition"] == "advanced" and change["changed"]
    found = post(
        "v2/catalog/await-route",
        {"query": {"table_name": planned["name"], "selector": "all_ranges"}},
    )
    assert found["disposition"] == "found", found
    assert found["plan"]["table_id"] == table_id
    assert [r["group_id"] for r in found["plan"]["groups"]] == [group_id]
    contract = {
        "metadata_group_id": token["metadata_group_id"],
        "metadata_incarnation": token["metadata_incarnation"],
        "table_name": planned["name"],
        "group_ids": [group_id],
    }
    assert post("v1/catalog/group-retirement-check", contract) == {
        "group_ids_unowned": False,
        "table_name_absent": False,
    }


def _assert_catalog_views(cluster, table, table_id):
    """Check the compact routes and reject managed access to ordinary tables."""
    if cluster.backend == "raft":
        leader = cluster.metadata_leader_id(timeout_s=30)
        assert leader is not None, cluster.debug_logs()
        voter = leader - 1
    else:
        voter = 1  # This voter survives both cold quorum restarts.
    catalog = cluster.metadata_snapshot(voter, request_timeout_s=5)
    (group_id,) = (
        int(shard["group_id"])
        for shard in catalog["ranges"]
        if int(shard["table_id"]) == table_id
    )
    # Explicitly request the compact endpoints. A warm gateway cache or
    # administrative snapshot fallback can otherwise hide a missing route.
    peers, _ = read_pages(cluster, voter, control=True, view="peers")
    assert peers["peer_view"] and not peers.get("planning_view")
    assert any(peers["peer_view_revision"])
    assert not peers["tables"] and not peers["ranges"]

    def addresses(snapshot):
        return {
            (store["node_id"], store["store_id"]): store["api_url"]
            for store in snapshot["stores"]
            if store["role"] == "data"
        }

    assert len(addresses(peers)) == len(cluster.data_procs)
    assert addresses(peers) == addresses(catalog)
    plan, _ = read_pages(cluster, voter, control=True, view="planning")
    assert plan["planning_view"] and not plan.get("peer_view")
    assert not plan["stores"] and not plan["placement_intents"]
    (planned,) = (t for t in plan["tables"] if int(t["table_id"]) == table_id)
    assert not planned["schema_json"] and planned["indexes_json"] == "{}"
    assert [
        int(r["group_id"]) for r in plan["ranges"] if int(r["table_id"]) == table_id
    ] == [group_id]
    _assert_routing_authority(cluster, voter, planned, group_id)
    target = {"table": table}
    policy = [1] * 16
    reclaim = {
        "data_group": group_id,
        "target": {"node_id": 4, "store_id": 4, "root_incarnation": 1},
    }
    queries = {
        "native_primary_reclaim_cut": reclaim,
        "native_primary_canceled_restore_reclaim_cut": reclaim,
        "native_primary_point_route": {"table": table, "key_hex": b"doc:first".hex()},
        "native_primary_drop_target": table,
        "native_primary_retirement_route": group_id,
        "native_primary_canceled_restore_range": group_id,
        "native_primary_canceled_restore_mount": group_id,
        "native_primary_preparation_cut": group_id,
        "native_primary_writer_cut": group_id,
        "native_primary_writer_resume_cut": group_id,
        "native_primary_backup_plan": table,
        "managed_table_point_route": {
            "target": target,
            "key_hex": b"doc:first".hex(),
            "include_grant_authority": True,
            "require_serving": True,
        },
        "managed_table_range_plan": {
            "target": target,
            "sql_principal": {"kind": "user", "instance": [4] * 16},
        },
        "managed_table_enrollment_status": {"target": target, "policy_id": policy},
        "managed_table_readiness": {"table_id": table_id, "policy_id": policy},
    }
    for name, query in queries.items():
        response = cluster._admin_catalog(
            cluster.metadata_admin_urls[voter], {name: query}
        )
        assert response.status_code == 200, (name, response.text)
        assert response.json() is None, (name, response.text)


@backups.both_replication_backends
def test_document_mutations_survive_cold_catalog_and_data_quorums(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "replication_recovery"
    survivors = (1, 2)
    with requests.Session() as session:
        definition = backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "schema": RECOVERY_SCHEMA}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        table_id = int(definition["table_id"])
        _assert_catalog_views(cluster, table, table_id)
        receipt = backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts=INITIAL_ROWS
        )
        assert receipt is not None and receipt["status"] == "committed", receipt
        assert_workload_state(
            session, cluster.data_api_urls[0], table, table_id, rows=INITIAL_ROWS
        )
        assert_recovery_sql_rows(session, cluster.data_api_urls[0], table, INITIAL_ROWS)
        identified_reply = None
        if cluster.supports_identified_document_batches:
            identified_reply = _withhold_identified_reply(
                session, cluster, table, table_id
            )

        create_recovery_index(session, cluster.data_api_urls[0], table)
        assert_recovery_index(
            session,
            cluster.data_api_urls[0],
            table,
            expected={"first": ["doc:first"], "delete": ["doc:deleted"]},
        )

        # Prepared resources belong to a specific API node. Restart that
        # owner, then execute the old binding against the recovered rows.
        owner = survivors[0]
        prepared_url = cluster.data_api_urls[owner] + "/sql/prepared"
        prepare = session.post(
            prepared_url,
            json={"statement": f'SELECT "title" FROM "{table}" WHERE _id = $1'},
            timeout=10,
        )
        assert prepare.status_code == 200, prepare.text
        resource = prepare.json()
        assert int(resource["owner_node_id"]) == cluster.data_node_ids[owner], resource
        prepared_url += "/" + resource["prepared_id"]

        def execute(key):
            return session.post(
                prepared_url + "/execute", json={"parameters": [key]}, timeout=10
            )

        initial = execute("doc:first")
        assert initial.status_code == 200, initial.text
        before = (
            INITIAL_ROWS if identified_reply is None else identified_reply[1]["inserts"]
        )
        assert initial.json()["rows"] == [[before["doc:first"]["title"]]], initial.text

        def confirm_commit(response):
            assert response.status_code == 201, (response.text, cluster.debug_logs())
            assert response.json()["status"] == "committed", response.text

        establish_recovery_prefix(
            session, cluster.data_api_urls[0], table, table_id, confirm_commit
        )

        # Ordinary ranked reads can serve a completed local prefix. Exercise
        # the distributed admission barrier using a real minimum floor and
        # prove this same query works on the survivor before removing quorum.
        survivor = cluster.data_api_urls[2]
        expected = {"updated": ["doc:first"]}
        floor = assert_recovery_index(session, survivor, table, expected=expected)
        assert floor
        assert_recovery_index(
            session, survivor, table, expected=expected, minimum_revision_token=floor
        )

        # Keep the metadata quorum running while removing the data quorum.
        # A reachable data voter must reject strong reads on the retained rows.
        for process in cluster.data_procs[:2]:
            process.kill()
        for process in cluster.data_procs[:2]:
            process.wait(timeout=10)
        assert_strong_document_reads_unavailable(
            session, survivor, table, "doc:first", minimum_revision_token=floor
        )

        sql_unavailable = read_recovery_sql(session, cluster.data_api_urls[2], table)
        error = sql_unavailable.json()
        # A caller deadline may expire while admission waits for quorum.
        assert sql_unavailable.status_code in (503, 504) or (
            sql_unavailable.status_code == 400 and error.get("code") == "57014"
        ), sql_unavailable.text
        assert "rows" not in error, sql_unavailable.text

        cluster.restart_cold_majority(metadata=True, voters=survivors)
        cluster.restart_cold_majority(metadata=False, voters=survivors)
        _assert_catalog_views(cluster, table, table_id)
        for voter in survivors:
            if identified_reply is not None:
                _assert_identified_replay(
                    session, cluster, voter, table, identified_reply
                )
            assert_recovered_workload(
                session, cluster.data_api_urls[voter], table, table_id
            )
            assert_recovery_sql_rows(
                session, cluster.data_api_urls[voter], table, UPDATED_ROWS
            )

        for key, rows in (
            ("doc:first", [["first updated"]]),
            ("doc:second", [["second"]]),
            ("doc:deleted", []),
        ):
            current = execute(key)
            assert current.status_code == 200, current.text
            assert current.json()["rows"] == rows, current.text
        closed = session.delete(prepared_url, timeout=10)
        assert closed.status_code == 200, closed.text
        expired = execute("doc:first")
        assert expired.status_code == 400 and expired.json()["code"] == "26000", (
            expired.text
        )


@backups._replication_backends()
def test_rolling_restarts_preserve_live_writes_and_catalog_receipts(
    three_by_three_backup_cluster, record_property
):
    _rolling_restarts(three_by_three_backup_cluster, record_property, backlog=0)


@backups._replication_backends()
def test_rolling_restarts_replay_index_backlog(
    three_by_three_backup_cluster, record_property
):
    _rolling_restarts(three_by_three_backup_cluster, record_property, backlog=8)


@pytest.mark.skipif(
    os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") != "1",
    reason="requires a disposable encrypted owner volume",
)
@backups._protected_replication_backends(owner_volume=True, transfer_key_id="transfer")
def test_rolling_restarts_protect_index_backlog(
    three_by_three_backup_cluster, record_property
):
    _rolling_restarts(
        three_by_three_backup_cluster, record_property, backlog=8, protected=True
    )


def _rolling_restarts(cluster, record_property, *, backlog, protected=False):
    table = "rolling_recovery"
    rows = dict(INITIAL_ROWS)
    if protected:
        canary = secrets.token_hex(24)
        rows["doc:retained"] = {"title": f"checkpoint {canary}"}
        markers = tuple(embedded_markers(canary.encode()))
        original_stores = {}
    deleted = DELETED_KEYS
    catalog_receipts = {}

    with requests.Session() as session:
        definition = backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "schema": RECOVERY_SCHEMA}
        )
        table_id = int(definition["table_id"])
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology and topology[0] == table_id, cluster.debug_logs()
        receipt = backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts=rows
        )
        assert receipt is not None and receipt["status"] == "committed", receipt
        create_recovery_index(session, cluster.data_api_urls[0], table)
        assert_recovery_index(
            session,
            cluster.data_api_urls[0],
            table,
            expected={"first": ["doc:first"], "delete": ["doc:deleted"]},
        )
        identified_reply = (
            _withhold_identified_reply(session, cluster, table, table_id)
            if cluster.supports_identified_document_batches
            else None
        )

        if cluster.backend == "quepaxa":
            first_metadata = wait_until(
                cluster.quepaxa_metadata_work_owner_once,
                timeout_s=30,
                ready_when=lambda owner: owner is not None,
            )
        else:
            leader = cluster.metadata_leader_id(timeout_s=30)
            first_metadata = None if leader is None else leader - 1
        assert first_metadata is not None, cluster.debug_logs()

        # The existing processes keep running the source executable. Each
        # restarted voter opens its original disk using the target executable.
        if configured := os.environ.get("ANTFLY_E2E_ROLLING_TARGET_BIN"):
            target = Path(configured).resolve(strict=True)
            assert target.name == "antfly" and target.is_file(), target

            def digest(path):
                with Path(path).open("rb") as stream:
                    return hashlib.file_digest(stream, "sha256").hexdigest()

            target_hash = digest(target)
            record_property("rolling_target_sha256", target_hash)
            for role in ("metadata", "data"):
                prefix = getattr(cluster, f"{role}_command_prefix")
                source_hash = digest(prefix[0])
                assert source_hash != target_hash, (
                    "rolling upgrade requires distinct builds"
                )
                record_property(f"rolling_{role}_source_sha256", source_hash)
                setattr(cluster, f"{role}_command_prefix", (str(target), role))

        stage = 0
        for metadata, processes, first in (
            (True, cluster.metadata_procs, first_metadata),
            (False, cluster.data_procs, 0),
        ):
            for offset in range(len(processes)):
                index = (first + offset) % len(processes)
                stopped_at = time.monotonic()
                processes[index].kill()
                processes[index].wait(timeout=10)
                offline_data = () if metadata else (index,)
                offline_metadata = index if metadata else None
                writer, reader = [
                    voter
                    for voter in range(len(cluster.data_procs))
                    if voter not in offline_data
                ][:2]
                origin = cluster.data_api_urls[writer]

                inserted = {
                    "doc:first": {"title": f"checkpoint stage {stage}"},
                    f"doc:roll-{stage}": {"title": f"checkpoint write {stage}"},
                }
                receipt = backups._batch_cluster_docs_when_writable(
                    cluster,
                    session,
                    table,
                    inserts=inserted,
                    deletes=deleted if stage == 0 else (),
                    offline_data=offline_data,
                    offline_metadata=offline_metadata,
                )
                assert receipt is not None and receipt["status"] == "committed", receipt
                role = "metadata" if metadata else "data"
                record_property(
                    f"{role}_{index + 1}_first_write_ack_ms",
                    round((time.monotonic() - stopped_at) * 1000, 1),
                )
                # Each missed record has a unique key and an overwrite. A
                # coalesced replay must keep all the unique keys and only
                # the last version of the shared key.
                if not metadata:
                    for step in range(backlog):
                        term = "current" if step + 1 == backlog else "superseded"
                        batch = {
                            "doc:first": {"title": f"checkpoint {term} {stage} {step}"},
                            f"doc:lag-{stage}-{step}": {
                                "title": f"checkpoint backlog {stage} {step}"
                            },
                        }
                        committed = backups._batch_cluster_docs_when_writable(
                            cluster,
                            session,
                            table,
                            inserts=batch,
                            offline_data=offline_data,
                        )
                        assert committed and committed["status"] == "committed", (
                            committed
                        )
                        inserted.update(batch)
                ddl = execute_distributed_sql(
                    cluster,
                    session,
                    origin,
                    f"CREATE TYPE rolling_catalog_{stage} AS ENUM ('ready')",
                )
                token = ddl["catalog_receipt"]["recovery_token"]
                catalog_receipts[token] = _committed_sql_catalog_receipt(
                    cluster, session, origin, token
                )
                rows.pop(deleted[0], None)
                rows.update(inserted)
                assert_workload_state(
                    session,
                    cluster.data_api_urls[reader],
                    table,
                    table_id,
                    rows=inserted,
                    deleted_keys=deleted,
                )

                if protected and not metadata:
                    # The target has never opened this voter's disk. Read
                    # the source inventory while its process is still down.
                    node = cluster.data_node_ids[index]
                    stores = backups._assert_table_protection(
                        cluster, topology[1], markers, selected_nodes=(node,)
                    )
                    assert stores and not original_stores.keys() & stores.keys()
                    original_stores.update(stores)
                cluster.restart_crashed_node(metadata=metadata, index=index)
                assert wait_until(
                    lambda: cluster.fully_replicated_topology(table, shard_count=1),
                    timeout_s=90,
                ), cluster.debug_logs()
                if not metadata:
                    assert_workload_state(
                        session,
                        cluster.data_api_urls[index],
                        table,
                        table_id,
                        rows=rows,
                        deleted_keys=deleted,
                    )
                stage += 1

        # Recover without the initial metadata owner or the last data ingress.
        metadata_survivors = tuple(
            voter
            for voter in range(len(cluster.metadata_procs))
            if voter != first_metadata
        )
        data_survivors = tuple(
            voter for voter in range(len(cluster.data_procs)) if voter != writer
        )

        def verify_reopened_stores():
            inventory = []
            observed = backups._assert_table_protection(
                cluster,
                topology[1],
                (*markers, *embedded_markers(b"checkpoint superseded")),
                inventory=inventory,
            )
            assert observed == original_stores
            primaries = [entry for entry in inventory if entry[0].name == "table-db"]
            assert len(primaries) == len(cluster.data_node_ids)
            for primary, owner, ring, _ in primaries:
                backups.verify_text_segments(
                    cluster.cli_binary, primary, owner, ring, name=RECOVERY_INDEX
                )
            record_property("rolling_protected_stores", len(observed))
            record_property("rolling_protected_text_indexes", len(primaries))

        if protected:
            backups._wait_for_index_publication(
                cluster, topology[1], f"indexes/{RECOVERY_INDEX}/segments/*.seg"
            )
        cluster.restart_cold_majority(metadata=True, voters=metadata_survivors)
        cluster.restart_cold_majority(
            metadata=False,
            voters=data_survivors,
            inspect_stopped=verify_reopened_stores if protected else None,
        )
        if configured:
            assert digest(target) == target_hash, (
                "rolling target changed during restart"
            )
        assert len(catalog_receipts) == stage
        enum_casts = ", ".join(
            f"'ready'::rolling_catalog_{number}" for number in range(stage)
        )
        for voter in data_survivors:
            origin = cluster.data_api_urls[voter]
            if identified_reply is not None:
                _assert_identified_replay(
                    session, cluster, voter, table, identified_reply
                )
            for token, expected in catalog_receipts.items():
                assert (
                    _committed_sql_catalog_receipt(cluster, session, origin, token)
                    == expected
                )
            types = execute_distributed_sql(
                cluster, session, origin, f"SELECT {enum_casts}"
            )
            assert types["rows"] == [["ready"] * stage], types
            assert_workload_state(
                session, origin, table, table_id, rows=rows, deleted_keys=deleted
            )
            assert_recovery_sql_rows(session, origin, table, rows)
            expected_hits = {"checkpoint": list(rows), "delete": []}
            if backlog:
                expected_hits.update(current=["doc:first"], superseded=[])
            try:
                assert_recovery_index(
                    session,
                    origin,
                    table,
                    expected=expected_hits,
                )
            except AssertionError as exc:
                raise AssertionError((voter, origin, cluster.debug_logs())) from exc


@backups._replication_backends(auth_enabled=True)
def test_sql_notification_cursor_survives_cold_quorums(three_by_three_backup_cluster):
    """Move the catalog during a savepoint, then recover a lost page reply."""
    cluster = three_by_three_backup_cluster
    listener, sender = cluster.data_api_urls[1:]
    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)

        def connect(url):
            response = session.post(url + "/sql/connections", json={}, timeout=10)
            assert response.status_code == 200, response.text
            return response.json()["connection_id"]

        def execute(url, connection, statement):
            response = session.post(
                url + "/sql",
                json={"connection_id": connection, "statement": statement},
                timeout=20,
            )
            assert response.status_code == 200, (statement, response.text)

        reader = connect(listener)
        writer = connect(sender)
        url = f"{listener}/sql/connections/{reader}/notifications"

        def page(**args):
            response = session.post(url, json={"limit": 1, **args}, timeout=10)
            assert response.status_code == 200, response.text
            return response.json()

        execute(listener, reader, "LISTEN usage_events")
        for statement in (
            "BEGIN",
            "NOTIFY usage_events, 'first'",
            "SAVEPOINT child",
            "NOTIFY usage_events, 'removed'",
        ):
            execute(sender, writer, statement)
        # Keep the SQL issuer running while the current catalog owner
        # disappears. Reopen only its two peers. The rollback through a
        # different gateway has to use the original transaction and savepoint.
        owner = cluster.wait_for_metadata_work_owner()
        survivors = tuple(index for index in range(3) if index != owner)
        cluster.restart_cold_majority(metadata=True, voters=survivors)
        assert cluster.wait_for_metadata_work_owner() in survivors
        execute(listener, writer, "ROLLBACK TO child")
        for statement in (
            "NOTIFY usage_events, 'first'",
            "NOTIFY usage_events, 'second'",
            "RELEASE child",
            "COMMIT",
        ):
            execute(sender, writer, statement)
        first = page()
        (event,) = first["notifications"]
        assert event["channel"] == "usage_events" and event["payload"] == "first"
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        assert page() == first
        second = page(acknowledge=first["cursor"])
        (event,) = second["notifications"]
        assert event["channel"] == "usage_events" and event["payload"] == "second"
        assert second["cursor"] != first["cursor"]
        assert page(acknowledge=second["cursor"])["notifications"] == []
        for origin, connection in ((listener, reader), (sender, writer)):
            closed = session.delete(
                f"{origin}/sql/connections/{connection}", timeout=10
            )
            assert closed.status_code == 200, closed.text
