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

"""Qualify retained graph membership on an activated local Raft cluster."""

import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
import requests
import test_backup_restore as backup
from helpers import wait_until
from test_hourly_failover import activation_errors
from test_hourly_statement import activated_read, record_tag_time

replicated_cluster = backup.three_by_three_backup_cluster
ROUNDS = 8
ROOT = "00:root"
DENIED = "ff:denied"
DECOY = "80:decoy"


def documents(version):
    # Each side selects a different row. A stale include or a stale exclusion
    # disagrees with the stored tag even when the two-hit total is preserved.
    selected = [f"ff:selected:{i}" for i in range(ROUNDS + 1)]
    candidates = [f"80:candidate:{i}" for i in range(ROUNDS + 1)]
    rows = {
        ROOT: {"allows": [selected[version], DECOY, *candidates]},
        DENIED: {"body": "needle"},
        DECOY: {"body": "unrelated", "allows": [DENIED]},
    }
    for i, key in enumerate(candidates):
        rows[key] = {"body": "needle", "version": version}
        if i != version:
            rows[key]["blocks"] = [DENIED]
    for key in selected:
        rows[key] = {"body": "needle", "version": version}
    return rows


def membership(start, direction, kind):
    return {
        "reachable": {
            "index": "links",
            "start": {"keys": [start]},
            "edge_types": [kind],
            "direction": direction,
            "max_depth": 1,
        }
    }


@pytest.mark.skipif(
    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
    reason="requires the opt-in hourly timeline qualification binary",
)
def test_hourly_ranked_reachable_replacements(replicated_cluster):
    cluster = replicated_cluster
    name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert re.fullmatch(r"hourly_[a-z0-9_]+", name)
    assert cluster.host == "127.0.0.1"
    urls = [f"{url}/tables/{name}" for url in cluster.data_api_urls]
    config = {
        "num_shards": 3,
        # The public create API installs the default full-text index and
        # reserves its name. Only the graph index is caller-defined.
        "indexes": {
            "links": {
                "type": "graph",
                "edge_types": [
                    {"name": "allow", "field": "allows"},
                    {"name": "block", "field": "blocks"},
                ],
            },
        },
    }
    text = {
        "full_text_search": {"match": "needle", "field": "body"},
        "fields": ["version"],
        "limit": 32,
        "profile": True,
    }
    query = dict(
        text,
        filter_query=membership(ROOT, "out", "allow"),
        exclusion_query=membership(DENIED, "in", "block"),
    )
    windows = {}

    with requests.Session() as reads, requests.Session() as writes:
        for session in (reads, writes):
            session.trust_env = False
            session.headers["Connection"] = "close"
        backup._create_cluster_table_when_admitted(cluster, writes, name, config)
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(name),
            timeout_s=90,
            interval_s=0.5,
        )
        assert topology, activation_errors(cluster)
        _, groups = topology
        backup._batch_cluster_docs_when_writable(
            cluster,
            writes,
            name,
            inserts=documents(0),
            sync_level="full_index",
            timeout_s=60,
        )

        # Probe plain text until activation. Every graph read below must
        # succeed on its first attempt, including reads racing a writer.
        deadline = time.monotonic() + 90
        while True:
            response = reads.post(urls[1] + "/query", json=text, timeout=15)
            if activated_read(response, len(groups)) == "active":
                break
            assert time.monotonic() < deadline, activation_errors(cluster)
            time.sleep(0.25)

        def read(node, floor=None):
            payload = query.copy()
            if floor is not None:
                payload["consistency"] = {
                    "mode": "at_least",
                    "minimum_revision_token": floor[0],
                }
            response = reads.post(urls[node] + "/query", json=payload, timeout=60)
            assert activated_read(response, len(groups)) == "active", (
                response.text[:512],
                activation_errors(cluster),
            )
            body = response.json()
            result = body.get("responses", [body])[0]
            proofs = result["shard_reads"]
            assert {int(proof["group_id"]) for proof in proofs} == groups, proofs
            instant = int(result["profile"]["statement_read_time"])
            if floor is not None:
                assert instant >= floor[1]
            hits = result["hits"]["hits"]
            assert len(hits) == result["hits"]["total"]["value"] == 2, result
            version = hits[0]["_source"]["version"]
            assert all(hit["_source"]["version"] == version for hit in hits), result
            assert {hit["_id"] for hit in hits} == {
                f"ff:selected:{version}",
                f"80:candidate:{version}",
            }, result
            record_tag_time(windows, version, instant)
            return version, (result["revision_token"], instant)

        def replace(version, start):
            rows = documents(version)
            start.wait()
            response = writes.post(
                urls[0] + "/batch",
                json={"inserts": rows, "sync_level": "full_index"},
                timeout=60,
            )
            assert response.ok, response.text[:512]
            result = response.json()
            assert not result.get("failed") and result["inserted"] == len(rows), result

        first, floor = read(1)
        assert first == 0
        with ThreadPoolExecutor(max_workers=1) as pool:
            for version in range(1, ROUNDS + 1):
                start = Barrier(2, timeout=15)
                writing = pool.submit(replace, version, start)
                start.wait()
                observed, bound = read(2, floor)
                assert observed in (version - 1, version)
                writing.result(timeout=65)
                # Replay the racing statement's token through another node.
                committed, floor = read(1, bound)
                assert committed == version, (version, committed, windows)

        # The only two-hop path to DENIED crosses a non-matching member.
        # Applying the exclusion only to final hits would leak that target.
        traversal = membership(ROOT, "out", "allow")
        traversal["reachable"]["max_depth"] = 2
        direct = {f"80:candidate:{i}" for i in range(ROUNDS + 1)}
        direct.add(f"ff:selected:{ROUNDS}")
        for node, excluded, expected in (
            (1, [], direct | {DENIED}),
            (2, [DECOY], direct),
            (1, [ROOT], set()),
        ):
            payload = dict(text, filter_query=traversal)
            payload["consistency"] = {
                "mode": "at_least",
                "minimum_revision_token": floor[0],
            }
            if excluded:
                payload["exclusion_query"] = {"doc_id": {"ids": excluded}}
            response = reads.post(urls[node] + "/query", json=payload, timeout=60)
            assert activated_read(response, len(groups)) == "active", response.text[
                :512
            ]
            body = response.json()
            result = body.get("responses", [body])[0]
            assert int(result["profile"]["statement_read_time"]) >= floor[1]
            assert result["hits"]["total"]["value"] == len(expected), result
            assert {hit["_id"] for hit in result["hits"]["hits"]} == expected, result
