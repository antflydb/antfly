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

"""A local applied-decision proof must never travel with a projection RPC."""

import os
import time
from types import SimpleNamespace

import pytest
import requests
import test_backup_restore as backups
from test_hourly_comparison import debt_sample
from test_hourly_statement import (
    fresh_roster,
    histogram_errors,
    hourly_config,
    hourly_fields,
    hourly_query,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster
_COUNTERS = (
    "antfly_statement_delivered_projection_checks_total",
    "antfly_statement_delivered_projection_bound_total",
    "antfly_statement_visibility_waits_total",
    "antfly_statement_delivered_projection_local_prefix_total",
)


def _after_receipt(server, before, acknowledged_ns):
    # Metrics render asynchronously every five seconds. Even a new generation
    # can have started rendering before the receipt. Use the conservative
    # client-clock lower bound from the Age-Ms header, including rounding.
    until = acknowledged_ns + 25_000_000_000
    while time.monotonic_ns() < until:
        after = debt_sample(server)
        assert after["metrics_generation"] >= before["metrics_generation"]
        if (
            after["metrics_generation"] > before["metrics_generation"]
            and after["published_earliest_ns"] >= acknowledged_ns
        ):
            delta = tuple(after[key] - before[key] for key in _COUNTERS)
            checks, bound, waits, local = delta
            assert 0 <= local <= bound <= checks and waits >= 0, delta
            return after, delta
        time.sleep(0.25)
    pytest.fail(f"no post-commit metrics from {server.health_url}")


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires isolated timeline voters",
)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param({"backend": "raft", "data_health": True}, id="raft"),
        pytest.param(
            {"backend": "quepaxa", "data_health": True},
            id="quepaxa",
            marks=pytest.mark.skipif(
                os.getenv("ANTFLY_E2E_QUEPAXA") != "1",
                reason="requires a disposable QuePaxa cluster",
            ),
        ),
    ],
    indirect=True,
)
def test_statement_delivery(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    assert cluster.host == "127.0.0.1"
    if cluster.backend == "quepaxa":
        cluster._enroll_store_roots()
    name = "hourly_delivery"
    config, _ = hourly_config(2, "distributed")
    hours, prefixes = hourly_fields()
    keys = [f"{prefix}:doc" for prefix in prefixes]
    query = hourly_query(hours, ["h"], 0, False, False)
    urls = [f"{base}/tables/{name}" for base in cluster.data_api_urls]
    servers = [
        SimpleNamespace(health_url=f"http://{cluster.host}:{port}")
        for port in cluster.data_health_ports
    ]
    assert len(servers) == len(urls) == 3
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        backups._create_cluster_table_when_admitted(cluster, session, name, config)
        topology = backups.wait_until(
            lambda: cluster.fully_replicated_topology(
                name, shard_count=2, replica_count=3
            ),
            timeout_s=90,
            interval_s=0.5,
        )
        assert topology, cluster.debug_logs()
        _, groups = topology
        routes = cluster.last_metadata_snapshots[0]["ranges"]
        for group in groups:
            (route,) = (r for r in routes if int(r["group_id"]) == group)
            start = bytes.fromhex(route["start_key"])
            end = bytes.fromhex(route["end_key"] or "")
            assert any(
                start <= k.encode() and (not end or k.encode() < end) for k in keys
            )
        empty = session.post(urls[0] + "/query", json=query, timeout=15)
        assert fresh_roster(empty, 2) == groups

        # Visit every coordinator so leader and projection-owner placement do
        # not decide whether the run ever exercises local or remote delivery.
        baseline = [debt_sample(server) for server in servers]
        for sample in baseline:
            assert not (missing := set(_COUNTERS).difference(sample)), sorted(missing)
        local_bound = remote_waits = local_prefixes = 0
        for version, coordinator in enumerate((0, 0, 1, 2)):
            level = "write" if version == 0 else "full_index"
            hour = hours[version]
            docs = {key: {"at": hour, "other": hour} for key in keys}
            batch = session.post(
                urls[coordinator] + "/batch",
                json={"sync_level": level, "inserts": docs},
                timeout=30,
                allow_redirects=False,
            )
            acknowledged_ns = time.monotonic_ns()
            assert batch.status_code == 201, (
                level,
                batch.status_code,
                batch.text[:400],
            )
            receipt = batch.json()
            assert receipt["status"] == "committed" and not receipt.get("failure")
            assert receipt["inserted"] == len(docs)
            # No application-side retries, no index-status polls and no wait
            # for a metrics refresh before the cross-node correctness check.
            read = session.post(
                urls[(coordinator + 1) % 3] + "/query",
                json=query,
                timeout=15,
                allow_redirects=False,
            )
            assert fresh_roster(read, 2) == groups
            payload = read.json()
            result = payload.get("responses", [payload])[0]
            assert result["hits"]["total"] == {"relation": "exact", "value": len(keys)}
            buckets = result["aggregations"]["h"]["buckets"]
            assert not list(histogram_errors("h", buckets, {hour: len(keys)})), buckets

            total_waits = 0
            for i, server in enumerate(servers):
                baseline[i], delta = _after_receipt(
                    server, baseline[i], acknowledged_ns
                )
                checks, bound, waits, local = delta
                if level == "write" or i != coordinator:
                    assert checks == bound == 0, (level, coordinator, i, delta)
                if level == "full_index":
                    total_waits += waits
                    if i == coordinator:
                        local_bound += bound
                        local_prefixes += local
                    else:
                        remote_waits += waits
            if level == "full_index":
                assert total_waits >= len(groups), (coordinator, total_waits)
        assert local_bound > 0, "every local projection took the ordinary recovery path"
        assert local_prefixes > 0, "no successful delivery reused a local prefix"
        assert remote_waits > 0, "no off-coordinator index barrier exercised"
