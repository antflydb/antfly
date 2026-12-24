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

"""Bootstrap an empty instance through the production portable seed pipeline."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import requests
from replication_recovery_workload import (
    DELETED_KEYS,
    INITIAL_ROWS,
    RECOVERY_SCHEMA,
    UPDATED_ROWS,
    assert_recovered_workload,
    assert_recovery_index,
    create_recovery_index,
)
from test_standby import (
    DB_API_ROOT,
    HACluster,
    _primary_lsn,
    _promotion_fence_request,
    _submit_recovery_batch,
    _wait_for_standby_applied,
    _wait_for_standby_lookup,
    _write_and_wait_for_standby_durability,
)
from test_standby import (
    ha_cluster as standby_cluster_fixture,
)

# Register the shared fixture in this module without shadowing an import in
# every test's fixture parameter.
ha_cluster = standby_cluster_fixture

pytestmark = pytest.mark.ha_standby


def _bootstrap_seed(cluster: HACluster, *, seed_table: str | None = None) -> int:
    if seed_table is not None:
        cluster.primary.start()
        cluster.primary.create_table(seed_table, schema=RECOVERY_SCHEMA)
        seed_write = cluster.primary.submit_batch_response(
            seed_table, {"inserts": INITIAL_ROWS, "sync_level": "write"}
        )
        seed_write.raise_for_status()
        assert seed_write.json()["status"] == "committed", seed_write.text
        with requests.Session() as session:
            api_url = f"{cluster.primary.url}{DB_API_ROOT}"
            create_recovery_index(session, api_url, seed_table)
            assert_recovery_index(
                session,
                api_url,
                seed_table,
                expected={"first": ["doc:first"], "delete": ["doc:deleted"]},
            )
        cluster.primary.reset_ha_state()

    # Explicit zero identities select the whole-instance stream and engage
    # the continuous mutation guard. The fixture also enables RemoteApply
    # with one required standby and a blocking failure policy.
    cluster.configure_table_identity(shard_id=0, table_id=0)
    # Match the operator, which preloads the sync policy on the standby for
    # promotion. Standby create rejection must not depend on an async policy.
    cluster.standby.extra_runtime_args = [
        "--hot-standby-sync-mode",
        "remote_apply",
        "--hot-standby-sync-selection",
        "first",
        "--hot-standby-sync-required",
        "1",
        "--hot-standby-sync-standby",
        "standby-a",
        "--hot-standby-sync-failure",
        "block",
    ]
    capture_root = cluster.primary.ha_root / "seed-captures"
    cluster.primary.extra_runtime_args = [
        "--hot-standby-seed-capture-root",
        str(capture_root),
    ]
    cluster.primary.start()
    binding = {
        "topology_id": "seeded-cloud-instance",
        "topology_generation": 1,
        "node_id": cluster.standby.node_id,
        "target_pvc_name": "standby-data",
        "target_pvc_uid": "standby-data-incarnation-1",
    }
    generation = "seed-1"
    capture = cluster.primary.admin_post(
        "/base-backups/capture",
        {"slot_name": "standby-a", "generation": generation, **binding},
    )
    topology = json.loads((Path(capture["content_root"]) / "TOPOLOGY.json").read_text())
    assert topology["catalog"]["epoch"] > 0
    if seed_table is None:
        assert topology["catalog"]["tables"] == []
        assert topology["catalog"]["ranges"] == []
        assert topology["replicas"] == []
    else:
        (table,) = topology["catalog"]["tables"]
        (shard,) = topology["catalog"]["ranges"]
        assert int(shard["table_id"]) == int(table["table_id"])
        assert len(topology["replicas"]) == 1

    activated, target = cluster.materialize_captured_seed(
        capture, generation, "standby-a", binding
    )
    # Repeating activation must reuse the exact published generation.
    repeated = cluster.activate_captured_seed(
        capture, generation, "standby-a", binding, target
    )
    assert repeated["generation_path"] == activated["generation_path"]

    startup = {
        "target_root": target,
        "generation": generation,
        "slot_name": "standby-a",
        "timeline_id": 1,
        "epoch": 1,
        **{key: value for key, value in binding.items() if key != "node_id"},
        **{
            key: activated[key]
            for key in (
                "capture_receipt_sha256",
                "materialized_receipt_sha256",
                "materialized_aggregate_sha256",
                "target_local_node_id",
                "target_replica_id",
            )
        },
    }
    cluster.standby.extra_runtime_args += cluster.cli_flags(
        {"hot_standby_startup_" + key: value for key, value in startup.items()}
    )
    cluster.primary.admin_post(
        "/base-backups/activate",
        {
            key: activated[key]
            for key in (
                "slot_name",
                "generation",
                "manifest_id",
                "timeline_id",
                "checkpoint_lsn",
                "seed_receipt_sha256",
                "capture_receipt_sha256",
                "manifest_sha256",
                "aggregate_sha256",
            )
        },
    )
    stream_enabled = seed_table is None
    cluster.standby.start(enable_replication=stream_enabled)
    checkpoint_lsn = int(activated["checkpoint_lsn"])
    _wait_for_standby_applied(
        cluster, checkpoint_lsn, require_live_replication=stream_enabled
    )
    return checkpoint_lsn


def test_empty_seed_artifact_bootstrap_and_restart(ha_cluster: HACluster):
    cluster = ha_cluster
    _bootstrap_seed(cluster)
    cluster.standby.restart()
    snapshot = _wait_for_standby_applied(
        cluster, _primary_lsn(cluster), require_live_replication=True
    )
    assert snapshot["last_error"] in (None, "")


def test_populated_seed_recovers_catalog_and_rows_after_promotion(
    ha_cluster: HACluster,
):
    cluster = ha_cluster
    table = "checkpoint_documents"
    checkpoint_lsn = _bootstrap_seed(cluster, seed_table=table)
    source = cluster.primary._request(
        "GET", f"{cluster.primary.url}{DB_API_ROOT}/tables/{table}", timeout=10
    )
    source.raise_for_status()
    table_id = int(source.json()["table_id"])
    # The standby has never connected upstream. These rows came from the seed.
    for key, row in INITIAL_ROWS.items():
        assert _wait_for_standby_lookup(cluster, table, key) == row

    cluster.standby.restart()
    _wait_for_standby_applied(
        cluster, _primary_lsn(cluster), require_live_replication=True
    )
    applied_lsn, _ = _submit_recovery_batch(
        cluster, table, UPDATED_ROWS, deletes=DELETED_KEYS
    )
    assert applied_lsn > checkpoint_lsn
    fence = _promotion_fence_request(cluster, applied_lsn)
    cluster.primary.admin_post("/fence", fence)
    cluster.primary.stop()
    cluster.standby.restart()
    replay = _wait_for_standby_applied(cluster, applied_lsn)
    assert replay["received_lsn"] == replay["applied_lsn"] == applied_lsn

    cluster.standby.admin_post("/fence", fence)
    promotion = cluster.standby.admin_post("/promotion/current-fence", {})
    assert promotion["promotion"]["data_loss_possible"] is False
    with requests.Session() as session:
        api_url = f"{cluster.standby.url}{DB_API_ROOT}"
        assert_recovered_workload(session, api_url, table, table_id)


def test_empty_seed_then_first_table_replication_and_fenced_promotion(
    ha_cluster: HACluster,
):
    # Table catalog and document effects must survive the same stream.
    cluster = ha_cluster
    _bootstrap_seed(cluster)
    cluster.primary.create_table("first_table")
    cluster.primary.batch_write(
        "first_table", {"first": {"title": "created after empty bootstrap"}}
    )
    cluster.primary.create_table("second_table")
    cluster.primary.batch_write(
        "second_table", {"second": {"title": "independent table"}}
    )
    lsn = _primary_lsn(cluster)
    _wait_for_standby_applied(cluster, lsn)
    _wait_for_standby_lookup(cluster, "second_table", "second")
    cluster.primary.restart()
    assert (
        cluster.primary.lookup_key("second_table", "second")["title"]
        == "independent table"
    )
    _wait_for_standby_lookup(cluster, "first_table", "first")
    cluster.standby.restart()
    _wait_for_standby_applied(cluster, lsn, require_live_replication=True)
    _wait_for_standby_lookup(cluster, "first_table", "first")

    _wait_for_standby_lookup(cluster, "second_table", "second")
    fence = _promotion_fence_request(cluster, lsn)
    # Fence the old primary before authorizing the standby to write.
    cluster.primary.admin_post("/fence", fence)
    cluster.standby.admin_post("/fence", fence)
    promotion = cluster.standby.admin_post("/promotion/current-fence", {})
    assert promotion["promotion"]["data_loss_possible"] is False
    stale = cluster.primary.batch_write_response(
        "first_table", {"stale": {"title": "must fail"}}
    )
    assert stale.status_code >= 400
    assert (
        cluster.standby.lookup_key("first_table", "first")["title"]
        == "created after empty bootstrap"
    )
    # Authority transfer alone must not acknowledge writes without a new
    # synchronous replica, even with the future-primary policy preconfigured.
    promoted_write = cluster.standby.batch_write_response(
        "first_table", {"unprotected": {"title": "must not acknowledge"}}
    )
    assert promoted_write.status_code == 503
    assert promoted_write.text == (
        "write committed locally; standby durability acknowledgment pending"
    )


def test_catalog_remote_apply_outage_recovers_without_primary_restart(
    ha_cluster: HACluster,
):
    cluster = ha_cluster
    _bootstrap_seed(cluster)
    primary_pid = cluster.primary.proc.pid
    cluster.standby.stop()
    response = cluster.primary._request(
        "POST",
        f"{cluster.primary.url}{DB_API_ROOT}/tables/pending_table",
        json={"num_shards": 1},
        timeout=30,
    )
    assert response.status_code >= 400, response.text
    assert "outcome is unknown" in response.text, response.text
    assert response.headers.get("X-Antfly-Raft-Mutation-Outcome") == "unknown-v1"
    # A different proposal blocked by the previous durable outbox has not
    # committed. Preserve the stronger safe-retry contract for that request.
    rejected = cluster.primary._request(
        "POST",
        f"{cluster.primary.url}{DB_API_ROOT}/tables/not_admitted",
        json={"num_shards": 1},
        timeout=30,
    )
    assert rejected.status_code == 503, rejected.text
    assert rejected.headers.get("X-Antfly-Metadata-Mutation-Not-Admitted") == "true"
    assert rejected.headers.get("X-Antfly-Raft-Mutation-Outcome") is None
    # The table is visible locally, but neither a retry nor a primary restart
    # may turn that visibility into an acknowledged AlreadyExists response.
    for restart in (False, True):
        if restart:
            cluster.primary.restart()
            primary_pid = cluster.primary.proc.pid
        retry = cluster.primary._request(
            "POST",
            f"{cluster.primary.url}{DB_API_ROOT}/tables/pending_table",
            json={"num_shards": 1},
            timeout=30,
        )
        assert retry.status_code == 409, retry.text
        assert retry.headers.get("X-Antfly-Raft-Mutation-Outcome") == "unknown-v1", (
            retry.text
        )
        assert "outcome is unknown" in retry.text, retry.text
    # Creation is durable but unacknowledged. Replication catches up without
    # restarting the primary when its required standby becomes available.
    cluster.standby.start()
    _wait_for_standby_applied(
        cluster, _primary_lsn(cluster), require_live_replication=True
    )
    retry = cluster.primary._request(
        "POST",
        f"{cluster.primary.url}{DB_API_ROOT}/tables/pending_table",
        json={"num_shards": 1},
        timeout=30,
    )
    assert retry.status_code == 409, retry.text
    assert retry.text == "table already exists"
    assert retry.headers.get("X-Antfly-Raft-Mutation-Outcome") is None
    _write_and_wait_for_standby_durability(
        cluster, "pending_table", {"recovered": {"title": "replayed catalog"}}
    )
    _wait_for_standby_lookup(cluster, "pending_table", "recovered")
    cluster.primary.create_table("after_outage")
    cluster.primary.create_table("not_admitted")
    assert cluster.primary.proc.pid == primary_pid
    cluster.primary.restart()
    assert (
        cluster.primary.lookup_key("pending_table", "recovered")["title"]
        == "replayed catalog"
    )


def test_catalog_authority_survives_crash_and_obsolete_json(ha_cluster: HACluster):
    cluster = ha_cluster
    _bootstrap_seed(cluster)
    authority = cluster.primary.catalog_path.parent / "local-state"
    assert authority.is_dir()
    cluster.primary.create_table("replay_table")
    _write_and_wait_for_standby_durability(
        cluster, "replay_table", {"saved": {"title": "durable data"}}
    )
    # Catalog publication and its outbox now share a durable transaction; the
    # former JSON/WAL split cannot occur. Crash without a graceful checkpoint
    # and leave a stale legacy JSON catalog to prove it cannot replace the
    # recovered authority or discard an acknowledged table.
    assert cluster.primary.proc is not None
    cluster.primary.proc.kill()
    cluster.primary.proc.wait(timeout=10)
    cluster.primary.stop()
    cluster.primary.catalog_path.write_text(
        json.dumps({"epoch": 1, "tables": [], "ranges": []})
    )
    cluster.primary.start()
    assert (
        cluster.primary.lookup_key("replay_table", "saved")["title"] == "durable data"
    )
    _wait_for_standby_lookup(cluster, "replay_table", "saved")
    for method, suffix in (("DELETE", ""), ("PUT", "/schema"), ("POST", "/unknown")):
        response = cluster.primary._request(
            method,
            f"{cluster.primary.url}{DB_API_ROOT}/tables/replay_table{suffix}",
            json={},
            timeout=10,
        )
        assert response.status_code >= 400, response.text
    response = cluster.standby._request(
        "POST",
        f"{cluster.standby.url}{DB_API_ROOT}/tables/standby_local",
        json={"num_shards": 1},
        timeout=10,
    )
    assert response.status_code >= 400, response.text
