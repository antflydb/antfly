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

import os
import time

import requests
import test_backup_restore as backups
from helpers import PhaseTimings, wait_until
from test_artifacts import DOCUMENT_UNITS_ARTIFACT, _provision_artifact_full_text

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


def _commit_direct_when_ready(client, url, table, inserts):
    # Catalog publication precedes validation of the physical producer on
    # each Raft owner. A definite pre-admission rejection can be retried.
    deadline = time.monotonic() + 30
    while True:
        reply = client.post(
            f"{url}/tables/{table}/batch",
            json={
                "commit_requires": "direct_enrichments",
                "sync_level": "write",
                "inserts": inserts,
            },
            timeout=15,
        )
        if (
            reply.status_code != 503
            or reply.text.strip() != "write unavailable"
            or time.monotonic() >= deadline
        ):
            assert reply.ok, reply.text
            return reply.json()
        time.sleep(0.1)


def test_direct_seed_write_commits_mapped_and_explicit_external_assets(stateful_api):
    """The prepared packet can introduce effects absent from the request."""
    table = f"direct_seed_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=1)
    stateful_api.put(
        f"/tables/{table}/artifacts/notes/enrichment",
        {
            "kind": "asset",
            "content_type": "text/plain",
            "seed": {"field": "legacy", "format": "text", "on_missing": "generate"},
        },
    )
    for source, expected in (
        ({"legacy": "mapped"}, "mapped"),
        ({"_artifacts": {"notes": {"value": "explicit"}}}, "explicit"),
        ({"_artifacts": {"notes": None}}, None),
    ):
        result = _commit_direct_when_ready(
            stateful_api.s,
            stateful_api.url,
            table,
            {"doc": {"body": "source", **source}},
        )
        assert result["status"].startswith("committed"), result
        row = stateful_api.get(
            f"/tables/{table}/documents/doc?fields=_artifacts&artifact_view=seed"
        )
        if expected is None:
            assert "notes" not in (row.get("_artifacts") or {}), row
        else:
            assert row["_artifacts"]["notes"]["value"] == expected, row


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
                gateways=cluster.data_api_urls,
            )
        except (AssertionError, requests.RequestException) as error:
            error.add_note(cluster.debug_logs())
            raise


def _exercise_direct_enrichment_gate(
    client, url, create_table, reopen_data=None, timings=None, *, gateways=()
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

    # A partial seed leaves extraction to replay. Admitting it would commit
    # the other changes before this required producer had succeeded.
    invalid_batch = {
        "commit_requires": "direct_enrichments",
        "sync_level": "write",
        "inserts": {
            "deferred": {
                "url": "gs://bucket/report.pdf",
                "_artifacts": {
                    "extraction": {
                        "value": {
                            "partial": True,
                            "units": [{"page_number": 2, "text": "seeded"}],
                        }
                    }
                },
            }
        },
        "deletes": ["victim"],
    }
    # Exercise both owner and forwarded admission. Only a definite rejection
    # permits sending the same deliberately invalid batch to another gateway.
    for gateway in gateways or (url,):
        partial = client.post(
            f"{gateway}/tables/{table}/batch", json=invalid_batch, timeout=15
        )
        assert partial.status_code == 400, (gateway, partial.status_code, partial.text)
    assert lookup(table, "victim")["counter"] == 1
    absent = client.get(f"{url}/tables/{table}/documents/deferred", timeout=15)
    assert absent.status_code == 404, absent.text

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
        changed_requirement = dict(mutation)
        del changed_requirement["commit_requires"]
        conflict = client.post(
            url + route, json=changed_requirement, headers=headers, timeout=30
        )
        assert conflict.status_code == 409, conflict.text
        mutation["transforms"][0]["operations"][0]["value"] = 10
        conflict = client.post(url + route, json=mutation, headers=headers, timeout=30)
        assert conflict.status_code == 409, conflict.text
        assert lookup(table, "doc")["counter"] == 3
    if timings:
        timings.mark("cold.workload_verified")


def test_page_chunk_seeds_survive_replica_apply_and_reject_direct_replay(stateful_api):
    table = f"page_seeds_{time.time_ns()}"
    api = stateful_api
    api.create_table(table, num_shards=1)
    _provision_artifact_full_text(api, table, chunk_size=64)
    page = {"text": "Quarterly revenue grew.", "page_number": 1}
    row = {
        "url": "data:text/plain,origin",
        "mime_type": "text/plain",
        "filename": "report.txt",
        "version": "1",
        "_artifacts": {DOCUMENT_UNITS_ARTIFACT: {"value": {"units": [page]}}},
    }
    batch = f"{api.url}/tables/{table}/batch"
    raft = os.environ.get("ANTFLY_E2E_STATEFUL_RAFT") == "1"

    def prepared():
        # Early writes after DDL can still use apply-time acceptance.
        reply = api.s.post(
            batch, json={"inserts": {"warm": row}, "sync_level": "write"}, timeout=15
        )
        if reply.status_code == 503 and reply.text.strip() == "write unavailable":
            return False
        assert reply.ok, reply.text
        return not raft or bool(reply.json().get("seeds"))

    assert wait_until(prepared, timeout_s=30, interval_s=0.2)
    chunks = [
        {
            "_chunk_id": i,
            "_content": page["text"][start:end],
            "_start_char": start,
            "_end_char": end,
            "_parent_unit_id": "page:000001",
        }
        for i, (start, end) in enumerate([(0, 17), (18, 23)])
    ]
    row["_chunks"] = {"document_chunks_v1": chunks}
    payload = {"inserts": {"doc": row}, "sync_level": "write"}
    rejected = api.s.post(
        batch, json={**payload, "commit_requires": "direct_enrichments"}, timeout=15
    )
    assert rejected.status_code == 400, rejected.text
    absent = api.s.get(f"{api.url}/tables/{table}/documents/doc", timeout=15)
    assert absent.status_code == 404, absent.text

    reply = api.s.post(batch, json=payload, timeout=15)
    assert reply.ok, reply.text
    stored = api.get(f"/tables/{table}/documents/doc?fields=_chunks&artifact_view=seed")
    assert stored["_chunks"] == row["_chunks"], stored
