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

"""Native statement activation across mounted catalog and data voters."""

import os
from collections import Counter

import pytest
import requests
import test_backup_restore as backups
from test_hourly_statement import (
    activated_read,
    check_statement_admission,
    cluster_terminal_events,
    fresh_roster,
    histogram_errors,
    hourly_config,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


@pytest.mark.skipif(
    os.getenv("ANTFLY_E2E_QUEPAXA") != "1"
    or not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires a disposable QuePaxa cluster and a fresh timeline build",
)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [{"backend": "quepaxa"}], indirect=True
)
def test_mounted_hourly_activation(three_by_three_backup_cluster):
    three_by_three_backup_cluster._enroll_store_roots()
    _exercise_hourly_activation(three_by_three_backup_cluster)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires a disposable Raft cluster and a fresh timeline build",
)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster", [{"backend": "raft"}], indirect=True
)
def test_raft_hourly_activation(three_by_three_backup_cluster):
    # Raft automatically enrolls each store root at fixture startup.
    _exercise_hourly_activation(three_by_three_backup_cluster)


@pytest.mark.skipif(
    os.getenv("ANTFLY_E2E_QUEPAXA") != "1"
    or not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires a disposable QuePaxa cluster and a fresh timeline build",
)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [{"backend": "quepaxa", "data_voters": 6}],
    indirect=True,
)
def test_disjoint_hourly_activation(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    cluster._enroll_store_roots()
    _exercise_hourly_activation(cluster, shards=2, disjoint=True)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires a disposable replicated cluster",
)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param({"backend": "raft"}, id="raft"),
        pytest.param(
            {"backend": "quepaxa"},
            id="quepaxa",
            marks=pytest.mark.skipif(
                os.getenv("ANTFLY_E2E_QUEPAXA") != "1",
                reason="requires a disposable QuePaxa cluster",
            ),
        ),
    ],
    indirect=True,
)
def test_single_range_hourly_activation(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    if cluster.backend == "quepaxa":
        cluster._enroll_store_roots()
    _exercise_hourly_activation(cluster, shards=1)


def _exercise_hourly_activation(cluster, *, shards=3, disjoint=False):
    """Catalog and data voters must agree on a single cut, even for one range."""
    name = "hourly_mounted"
    config, _ = hourly_config(shards, "distributed")
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        backups._create_cluster_table_when_admitted(cluster, session, name, config)
        topology = backups.wait_until(
            lambda: cluster.fully_replicated_topology(
                name, shard_count=shards, replica_count=3
            ),
            timeout_s=90,
            interval_s=0.5,
        )
        assert topology, cluster.debug_logs()
        _, groups = topology
        if disjoint:
            voters = {group: set() for group in groups}
            for intent in cluster.last_metadata_snapshots[0]["placement_intents"]:
                record = intent["record"]
                group = int(record["group_id"])
                if group in voters:
                    voters[group].add(int(record["local_node_id"]))
            left, right = voters.values()
            assert left.isdisjoint(right), voters
        url = f"{cluster.data_api_urls[0]}/tables/{name}/query"
        query = {
            "limit": 0,
            "count": True,
            "profile": True,
            "aggregations": {
                "h": {
                    "type": "date_histogram",
                    "field": "at",
                    "calendar_interval": "hour",
                    "min_doc_count": 1,
                }
            },
        }
        response = session.post(url, json=query, timeout=15)
        assert fresh_roster(response, len(groups)) == groups
        # Exercise every group and require the preceding token on a different
        # data coordinator. No retries are permitted for the measured reads.
        prefixes = "*7KTyÖѐ愛𐌰"
        # Prove the workload changes every shard from its actual routing
        # bounds, independent of the replica selected for the next read.
        routes = cluster.last_metadata_snapshots[0]["ranges"]
        keys = [f"{prefix}:doc".encode() for prefix in prefixes]
        for group in groups:
            (route,) = (r for r in routes if int(r["group_id"]) == group)
            start = bytes.fromhex(route["start_key"])
            end = bytes.fromhex(route["end_key"] or "")
            assert any(start <= key and (not end or key < end) for key in keys)
        token, instant = None, 0
        if shards == 1:
            payload = response.json()
            empty = payload.get("responses", [payload])[0]
            assert empty["hits"]["total"] == {"relation": "exact", "value": 0}
            # The public serializer omits an empty bucket array.
            assert empty["aggregations"]["h"].get("buckets", []) == []
            token = empty["revision_token"]
            instant = int(empty["profile"]["statement_read_time"])
        observations = []

        def check_read(coordinator, hour, *, fresh=False):
            nonlocal token, instant
            if token:
                query["consistency"] = {
                    "mode": "at_least",
                    "minimum_revision_token": token,
                }
            host = cluster.data_api_urls[coordinator]
            response = session.post(
                f"{host}/tables/{name}/query", json=query, timeout=15
            )
            if response.status_code != 200:
                pytest.fail(
                    f"read {response.status_code} {response.text[:300]} prior={observations}\n{cluster.debug_logs()}"
                )
            state = activated_read(
                response, len(groups), mode="at_least" if token else "published"
            )
            if state != "active":
                pytest.fail(f"{state} {response.text[:500]}\n{cluster.debug_logs()}")
            payload = response.json()
            result = payload.get("responses", [payload])[0]
            cut = {
                int(item["group_id"]): int(item["consistency"]["read_revision"])
                for item in result["shard_reads"]
            }
            assert set(cut) == groups
            if shards == 1:
                assert all(revision > 0 for revision in cut.values()), result
            observed = int(result["profile"]["statement_read_time"])
            observations.append((hour, coordinator, observed, cut))
            assert observed >= instant, observations
            if fresh:
                assert observed > instant, observations
            instant = int(result["profile"]["statement_read_time"])
            token = result["revision_token"]
            assert result["hits"]["total"] == {
                "relation": "exact",
                "value": len(prefixes),
            }
            assert not list(
                histogram_errors(
                    "h", result["aggregations"]["h"]["buckets"], {hour: len(prefixes)}
                )
            ), observations
            # Physical sequences belong to the chosen replica, which
            # can change even through one coordinator. Every coordinator
            # must honor the logical floor and the exact batch contents.

        def replace(version):
            hour = f"2026-12-01T{version:02}:00:00Z"
            docs = {f"{prefix}:doc": {"at": hour, "other": hour} for prefix in prefixes}
            # Exactly one request. Neither explicit aborts nor ambiguous
            # outcomes confirmed later by point reads pass this gate.
            batch = session.post(
                f"{cluster.data_api_urls[0]}/tables/{name}/batch",
                json={
                    "sync_level": "full_index" if shards == 1 else "write",
                    "inserts": docs,
                },
                timeout=30,
                allow_redirects=False,
            )
            if batch.status_code != 201:
                pytest.fail(
                    f"batch {version} HTTP {batch.status_code} {batch.text[:400]}\n"
                    f"{cluster.debug_logs()}"
                )
            committed = backups._check_response(batch)
            assert committed["status"] == "committed", committed
            assert committed["inserted"] == len(docs), committed
            for offset in range(len(cluster.data_api_urls)):
                check_read(
                    (offset + version) % len(cluster.data_api_urls),
                    hour,
                    fresh=offset == 0,
                )
            return hour

        for version in range(4):
            last_hour = replace(version)

        # Restart catalog members with a live quorum, then erase every
        # data coordinator's memory before reopening any data voter.
        for index, process in enumerate(cluster.metadata_procs):
            process.kill()
            process.wait(timeout=10)
            cluster.restart_crashed_node(metadata=True, index=index)
        for process in cluster.data_procs:
            process.kill()
        for process in cluster.data_procs:
            process.wait(timeout=10)
        for index in range(len(cluster.data_procs)):
            cluster.restart_crashed_node(metadata=False, index=index)
        # Registration is durable. It does not prove remount readiness.
        # Issue the first read without warming a shard or polling queries.
        assert backups.wait_until(
            cluster.all_data_nodes_registered, timeout_s=60, interval_s=0.5
        ), cluster.debug_logs()

        # A fresh mutation must not be needed to make the old cut visible.
        check_read(2, last_hour)
        replace(4)
        for hour in {row[0] for row in observations}:
            cuts = [row[3] for row in observations if row[0] == hour]
            if any(cut != cuts[0] for cut in cuts[1:]):
                print("replica-local sequences", hour, cuts)

        # Only multi-range decisions have coordinator retirement records.
        if shards > 1 and os.getenv("ANTFLY_HOURLY_RETIREMENT"):

            def settled():
                events = cluster_terminal_events(cluster.data_log_paths)
                commits = {key for key, phase in events if phase == b"commit"}
                aborts = {key for key, phase in events if phase == b"abort"}
                retired = {key for key, phase in events if phase == b"retire"}
                return len(commits) == 5 and retired == commits | aborts

            assert backups.wait_until(settled, timeout_s=30, interval_s=0.25), (
                Counter(
                    phase
                    for _, phase in cluster_terminal_events(cluster.data_log_paths)
                ),
                cluster.debug_logs(),
            )

        # Both process incarnations append to the same fixture logs.
        # A successful HTTP response cannot excuse an ambiguous proposal,
        # an internal ReadIndex timeout or a lost callback on another voter.
        for handle, path in zip(
            cluster.data_log_files, cluster.data_log_paths, strict=True
        ):
            handle.flush()
            check_statement_admission(path, [])
