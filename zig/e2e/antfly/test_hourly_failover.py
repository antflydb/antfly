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

"""Run the activated histogram through a real Raft owner replacement."""

from collections import Counter

import os
import re
import time

import pytest
import requests
import test_backup_restore as backup
from test_hourly_statement import histogram_errors

replicated_cluster = backup.three_by_three_backup_cluster


def activation_errors(cluster):
    # A pending migration and a completed migration with unavailable
    # readers need different investigations. Keep only error classes.
    counts = Counter()
    for path in cluster.metadata_log_paths + cluster.data_log_paths:
        with path.open("rb") as stream:
            stream.seek(max(0, path.stat().st_size - 65536))
            for line in stream:
                rejection = re.search(
                    rb"retained read rejected operation=(\w+) status=(\d+) catalog_ack=(true|false) reason=(\w+)",
                    line,
                )
                if rejection:
                    counts[
                        ("retained", *[x.decode("ascii") for x in rejection.groups()])
                    ] += 1
                for stage, marker in (
                    ("activation", b"statement activation deferred"),
                    ("read", b"public table query read failed"),
                    ("execution", b"public table query execution failed"),
                ):
                    if marker in line:
                        match = re.search(rb"\berr=(?:error\.)?([A-Za-z0-9_]+)", line)
                        if match:
                            counts[(stage, match[1].decode("ascii"))] += 1
    return counts.most_common(12)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the opt-in timeline qualification binary",
)
def test_hourly_owner_replacement(replicated_cluster):
    cluster = replicated_cluster
    name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", name)
    assert cluster.host == "127.0.0.1"
    field = {"type": "string", "x-antfly-field": {"type": "date", "sortable": True}}
    config = {
        "num_shards": 3,
        "schema": {
            "default_type": "trip",
            "document_schemas": {
                "trip": {"schema": {"type": "object", "properties": {"at": field}}}
            },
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
    table = f"/tables/{name}"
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
        "query": {
            "bool": {
                "filter": [
                    {
                        "field": "at",
                        "start": "2026-12-01T00:00:00Z",
                        "end": "2026-12-02T00:00:00Z",
                        "inclusive_start": True,
                        "inclusive_end": False,
                    }
                ]
            }
        },
    }
    with requests.Session() as s:
        s.headers["Connection"] = "close"
        backup._create_cluster_table_when_admitted(cluster, s, name, config)
        deadline = time.monotonic() + 90
        while not (topology := cluster.fully_replicated_topology(name)):
            assert time.monotonic() < deadline, "replication did not converge"
            time.sleep(0.5)
        _, groups = topology
        print("hourly replicated", flush=True)
        urls = [u + table for u in cluster.data_api_urls]
        activation_started = time.monotonic()
        deadline = activation_started + 90
        while True:
            response = s.post(urls[0] + "/query", json=query, timeout=10)
            payload = response.json() if response.ok else {}
            result = payload.get("responses", [payload])[0]
            # A transient internal failure must not be hidden by setup polling.
            assert (
                response.status_code in (200, 409, 503)
                and result.get("status", 200) in (200, 409, 503)
                and time.monotonic() < deadline
            ), (
                "activation",
                response.status_code,
                result.get("status"),
                activation_errors(cluster),
            )
            if result.get("profile", {}).get("statement_read_time"):
                assert result["status"] == 200
                break
            time.sleep(0.5)
        print(
            f"hourly activated elapsed_s={time.monotonic() - activation_started:.3f}",
            flush=True,
        )
        keys = ["a", "m", "z", "愛", "\x07", "ѐ"]

        def write(node, hour):
            docs = {key: {"at": hour} for key in keys}
            reply = s.post(
                urls[node] + "/batch",
                json={"inserts": docs, "sync_level": "full_index"},
                timeout=60,
            )
            assert reply.ok, (reply.status_code, reply.text[:256])
            assert not reply.json().get("failed")

        issued = {}

        def verify(node, hour, floor=None):
            payload = dict(query)
            if floor:
                payload["consistency"] = {
                    "mode": "at_least",
                    "minimum_revision_token": floor,
                }
            r = s.post(urls[node] + "/query", json=payload, timeout=30)
            assert r.ok, (r.status_code, r.text[:256])
            body = r.json()
            result = body.get("responses", [body])[0]
            assert result["status"] == 200
            instant = int(result["profile"]["statement_read_time"])
            assert instant > 0
            token = result["revision_token"]
            assert token.startswith("rev3_")
            if floor:
                assert instant >= issued[floor]
            assert issued.setdefault(token, instant) == instant
            assert {int(item["group_id"]) for item in result["shard_reads"]} == groups
            assert not list(
                histogram_errors(
                    "h", result["aggregations"]["h"]["buckets"], {hour: len(keys)}
                )
            )
            return token

        first = "2026-12-01T08:00:00Z"
        second = "2026-12-01T09:00:00Z"
        write(0, first)
        floor = verify(1, first)
        group = min(groups)
        old = int(cluster.wait_for_group_leader(group)["leader_store_id"])
        assert old in (4, 5, 6)
        victim = old - 4
        proc = cluster.data_procs[victim]
        proc.kill()
        proc.wait(timeout=10)
        try:
            until = time.monotonic() + 60
            while True:
                leader = cluster.metadata_leader_id_once(request_timeout_s=1)
                if leader:
                    snap = cluster.metadata_snapshot(leader - 1)
                    # The failed store can lead multiple ranges. Wait for
                    # election on each, without retrying any query or write.
                    elected = {
                        int(row["group_id"])
                        for row in snap["merged_group_statuses"]
                        if row["leader_known"]
                        and int(row["leader_store_id"]) in {4, 5, 6} - {old}
                    }
                    if groups <= elected:
                        break
                assert time.monotonic() < until, "no replacement leader"
                time.sleep(0.25)
            survivor = verify((victim + 1) % 3, first, floor)
            write((victim + 1) % 3, second)
            updated = verify((victim + 2) % 3, second, survivor)
            assert issued[updated] > issued[survivor]
        finally:
            cluster.restart_crashed_node(metadata=False, index=victim)
        reopened = verify(victim, second, updated)

        # Replace the catalog authority too. The replacement must serve
        # the same timeline without recording another activation or
        # consulting the old coordinator for a witnessed combination.
        metadata_id = cluster.metadata_leader_id(timeout_s=30)
        assert metadata_id in (1, 2, 3)
        coordinator = cluster.metadata_procs[metadata_id - 1]
        coordinator.kill()
        coordinator.wait(timeout=10)
        try:
            successor = cluster.metadata_leader_id(timeout_s=60)
            assert successor in {1, 2, 3} - {metadata_id}
            after_election = verify((victim + 1) % 3, second, reopened)
            third = "2026-12-01T10:00:00Z"
            write((victim + 2) % 3, third)
            newest = verify(victim, third, after_election)
            assert issued[newest] > issued[after_election]
        finally:
            cluster.restart_crashed_node(metadata=True, index=metadata_id - 1)
        verify((victim + 2) % 3, third, newest)
