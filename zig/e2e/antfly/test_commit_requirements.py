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

"""Native HTTP, coordinator and storage prepared-effect contracts."""

from __future__ import annotations

import time

import requests
import test_backup_restore as backups
from helpers import PhaseTimings, wait_until

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


def test_direct_gate_commits_extraction_transforms_deletes_and_transactions(
    stateful_api,
):
    def create_table(name):
        stateful_api.create_table(name, num_shards=1)

    _exercise_direct_enrichment_gate(stateful_api.s, stateful_api.url, create_table)


@backups.both_replication_backends
def test_distributed_direct_enrichment_gate(three_by_three_backup_cluster):
    cluster = three_by_three_backup_cluster
    timings = PhaseTimings(f"direct_enrichment:{cluster.backend}")
    with requests.Session() as client:

        def create_table(name):
            backups._create_cluster_table_when_admitted(
                cluster, client, name, {"num_shards": 1}
            )
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(name, shard_count=1),
                timeout_s=90,
            )
            assert topology, cluster.debug_logs()
            if cluster.backend == "raft":
                for group in topology[1]:
                    cluster.wait_for_group_leader(group)
                return None
            (group,) = topology[1]
            return group

        def reopen_data_majority():
            for process in cluster.data_procs:
                process.kill()
            for process in cluster.data_procs:
                process.wait(timeout=10)
            timings.mark("cold.voters_stopped")
            for index in range(len(cluster.data_procs) // 2 + 1):
                cluster.restart_crashed_node(metadata=False, index=index)
            timings.mark("cold.majority_listening")
            return cluster.data_api_urls[1]

        try:
            _exercise_direct_enrichment_gate(
                client,
                cluster.data_api_urls[0],
                create_table,
                reopen_data_majority,
                timings,
            )
        except (AssertionError, requests.RequestException) as error:
            error.add_note(cluster.debug_logs())
            raise


def _exercise_direct_enrichment_gate(
    client, url, create_table, reopen_data=None, timings=None
):
    def call(method, path, body=None, headers=None):
        response = client.request(
            method, url + path, json=body, headers=headers, timeout=30
        )
        assert response.ok, f"{method} {path}: {response.status_code} {response.text}"
        return response.json()

    def lookup(table, key):
        return call("GET", f"/tables/{table}/documents/{key}?consistency=read_index")

    table = f"commit_requirements_{time.time_ns()}"
    audit = f"{table}_audit"
    identified_group = create_table(table)
    create_table(audit)
    if timings:
        timings.mark("tables.placed")
    call(
        "PUT",
        f"/tables/{table}/artifacts/extraction/enrichment",
        {
            "kind": "asset",
            "field": "url",
            "content_type": "application/json",
            "producer": {
                "type": "document_extraction",
                "config": {
                    "source": {
                        "filename_field": "filename",
                        "content_type_field": "mime_type",
                    }
                },
            },
        },
    )

    def configured():
        metadata = call("GET", f"/tables/{table}")
        return any(
            item.get("name") == "extraction"
            for item in metadata.get("artifact_enrichments", [])
        )

    def source(text):
        return {
            "url": f"data:text/plain,{text}",
            "filename": "doc.txt",
            "mime_type": "text/plain",
            "counter": 1,
        }

    def assert_extracted(key):
        artifacts = call("GET", f"/tables/{table}/documents/{key}/artifacts?detail=raw")
        assert any(
            item["artifact_name"] == "extraction" for item in artifacts["artifacts"]
        ), artifacts

    assert wait_until(configured, timeout_s=30, interval_s=0.1)
    # Catalog publication precedes validation of the producer on the owner.
    # The owner can reject admission while producer validation catches up.
    deadline = time.monotonic() + 30
    while True:
        reply = client.post(
            f"{url}/tables/{table}/batch",
            json={
                "commit_requires": "direct_enrichments",
                "sync_level": "write",
                "inserts": {"doc": source("alpha%20beta"), "victim": source("retire")},
            },
            timeout=15,
        )
        retry = reply.status_code == 503 and reply.text.strip() == "write unavailable"
        if not retry or time.monotonic() >= deadline:
            assert reply.ok, f"first prepared write: {reply.status_code} {reply.text}"
            break
        time.sleep(0.1)
    first = reply.json()
    assert first["status"].startswith("committed"), first
    assert_extracted("doc")
    if timings:
        timings.mark("producer.first_prepared_write")

    changed = call(
        "POST",
        f"/tables/{table}/batch",
        {
            "commit_requires": "direct_enrichments",
            "sync_level": "write",
            "transforms": [
                {
                    "key": "doc",
                    "operations": [{"op": "$inc", "path": "$.counter", "value": 1}],
                }
            ],
            "deletes": ["victim"],
        },
    )
    assert changed["status"].startswith("committed"), changed
    assert lookup(table, "doc")["counter"] == 2
    response = client.get(
        f"{url}/tables/{table}/documents/victim?consistency=read_index", timeout=30
    )
    assert response.status_code == 404, response.text
    assert_extracted("doc")

    committed = call(
        "POST",
        "/batch",
        {
            "commit_requires": "direct_enrichments",
            "sync_level": "write",
            "tables": {
                table: {"inserts": {"transactional": source("prepared%20vote")}},
                audit: {"inserts": {"accepted": {"counter": 1}}},
            },
        },
    )
    assert committed["tables"][table]["inserted"] == 1, committed
    assert committed["tables"][audit]["inserted"] == 1, committed
    assert_extracted("transactional")
    assert lookup(audit, "accepted")["counter"] == 1

    # A direct producer failure must abort every participant, including deletes.
    rejected = client.post(
        f"{url}/batch",
        json={
            "commit_requires": "direct_enrichments",
            "sync_level": "write",
            "tables": {
                table: {
                    "inserts": {
                        "invalid": {
                            "url": "data:application/pdf;base64,bm90IGEgcGRm",
                            "filename": "broken.pdf",
                            "mime_type": "application/pdf",
                        }
                    },
                    "deletes": ["doc"],
                },
                audit: {"deletes": ["accepted"]},
            },
        },
    )
    assert rejected.status_code >= 400, rejected.text
    assert lookup(table, "doc")["counter"] == 2
    assert lookup(audit, "accepted")["counter"] == 1
    absent = client.get(
        f"{url}/tables/{table}/documents/invalid?consistency=read_index", timeout=30
    )
    assert absent.status_code == 404, absent.text

    if identified_group is not None:
        headers = {"Idempotency-Key": f"{identified_group}:prepared-increment"}
        route = f"/tables/{table}/batch"
        mutation = {
            "commit_requires": "direct_enrichments",
            "sync_level": "write",
            "transforms": [
                {
                    "key": "doc",
                    "operations": [{"op": "$inc", "path": "$.counter", "value": 1}],
                }
            ],
        }
        for _ in range(2):
            outcome = call("POST", route, mutation, headers)
            assert outcome["status"].startswith("committed"), outcome
        assert lookup(table, "doc")["counter"] == 3

    if reopen_data is None:
        return
    artifact_path = (
        f"/tables/{table}/documents/transactional/artifacts/extraction?detail=raw"
    )
    original = call("GET", artifact_path)
    assert original["manifest_json"], original
    if timings:
        timings.mark("warm.workload_verified")
    url = reopen_data()

    last_read = None

    def recovered_document():
        nonlocal last_read
        path = f"/tables/{table}/documents/doc?consistency=read_index"
        try:
            reply = client.get(url + path, timeout=5)
        except (requests.ConnectionError, requests.Timeout) as err:
            last_read = str(err)
            return None
        last_read = (reply.status_code, reply.text)
        if reply.status_code in (404, 503):
            return None
        reply.raise_for_status()
        return reply.json()

    recovered = wait_until(recovered_document, timeout_s=45, interval_s=0.2)
    expected_counter = 3 if identified_group is not None else 2
    assert recovered and recovered["counter"] == expected_counter, last_read
    if timings:
        timings.mark("cold.strong_read")
    assert lookup(audit, "accepted")["counter"] == 1
    assert lookup(table, "transactional")["counter"] == 1
    assert call("GET", artifact_path)["manifest_json"] == original["manifest_json"]
    for key in ("invalid", "victim"):
        reply = client.get(
            f"{url}/tables/{table}/documents/{key}?consistency=read_index",
            timeout=30,
        )
        assert reply.status_code == 404, reply.text

    if identified_group is not None:
        replay = call("POST", route, mutation, headers)
        assert replay == outcome, replay
        mutation["transforms"][0]["operations"][0]["value"] = 10
        conflict = client.post(url + route, json=mutation, headers=headers, timeout=30)
        assert conflict.status_code == 409, conflict.text
        assert lookup(table, "doc")["counter"] == 3
    if timings:
        timings.mark("cold.workload_verified")
