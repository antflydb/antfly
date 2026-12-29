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

"""Coordinator-side result transforms on distributed tables.

A one-shard table on a metadata + data cluster takes a single-group fast path.
Reranking and pruning must still apply there, exactly as they do when the
coordinator merges two shards.
"""

from __future__ import annotations

import time

import pytest
import requests
from helpers import wait_until
from test_backup_restore import (
    _batch_cluster_docs_when_writable,
    _create_cluster_table_when_admitted,
    _replication_backends,
)
from test_backup_restore import three_by_three_backup_cluster as backup_cluster_fixture

three_by_three_backup_cluster = backup_cluster_fixture
shared_snapshot_backends = _replication_backends(shared_document_artifacts=True)

QUERY = {"full_text_search": {"query": "text:Lovelace"}, "limit": 2, "fields": ["text"]}


def _query(api_url: str, table: str, body: dict) -> dict:
    response = requests.post(f"{api_url}/tables/{table}/query", json=body, timeout=30)
    response.raise_for_status()
    return response.json()["responses"][0]


def _hits(api_url: str, table: str, body: dict) -> list[dict]:
    return _query(api_url, table, body)["hits"]["hits"]


def _table_with_two_hits(cluster, num_shards: int) -> str:
    table = f"finalize_{num_shards}_{time.time_ns()}"
    with requests.Session() as session:
        _create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": num_shards}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=num_shards),
            timeout_s=90,
        ), cluster.debug_logs()
        _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={
                "doc-alpha": {"text": "alpha Ada Lovelace"},
                "doc-beta": {"text": "beta Ada Lovelace"},
            },
        )
    assert wait_until(
        lambda: len(_hits(cluster.data_api_urls[0], table, QUERY)) == 2, timeout_s=30
    ), cluster.debug_logs()
    return table


@shared_snapshot_backends
def test_distributed_member_sort_cursor_keeps_both_identities(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    api = cluster.data_api_urls[0]
    table = f"member_sort_{time.time_ns()}"
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 3})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=3),
            timeout_s=90,
        ), cluster.debug_logs()
    url = f"{api}/tables/{table}"
    requests.put(
        url + "/artifacts/body_chunks/enrichment",
        json={
            "kind": "chunk",
            "field": "body",
            "chunk_size": 64,
            "full_text_index": True,
        },
        timeout=30,
    ).raise_for_status()
    # The literal key is also the public ID of the generated body chunk.
    alias = "af1:chunk:ZG9j:Ym9keV9jaHVua3M:0"
    tags = [{"name": "first"}, {"name": "second", "rank": 2}, {"name": "third"}]
    docs = {
        "doc": {"body": "triangularkey", "tags": tags},
        alias: {"title": "triangularkey"},
    }
    with requests.Session() as session:
        _batch_cluster_docs_when_writable(
            cluster, session, table, inserts=docs, sync_level="full_index", timeout_s=60
        )
    query = {
        "full_text_index": "full_text_index_v0",
        "full_text_search": {"field": "_all", "match": "triangularkey"},
        "hierarchy": {},
        "fields": ["body", "title"],
        "limit": 3,
    }
    assert wait_until(lambda: len(_hits(api, table, query)) == 3, timeout_s=30)
    # An owner can reject the grouping locally or across the group RPC.
    # Either route must preserve the typed capability error.
    unsupported = {
        **query,
        "fields": [],
        "hierarchy": {"group_by": {"level": "unit"}},
    }
    response = requests.post(url + "/query", json=unsupported, timeout=30)
    assert response.status_code == 422, response.text
    assert response.json()["error"] == "unsupported_hierarchy_grouping"

    # The shard returns an already projected source. Applying either
    # selector to that compacted array again would change its positions.
    for fields, visible in (
        (["tags.1.name"], [{"name": "second"}]),
        (["tags", "-tags.0"], tags[1:]),
    ):
        projected = {
            **query,
            "fields": [],
            "hierarchy": {"ancestors": {"source": {"fields": fields}}},
        }
        response = wait_until(
            lambda body=projected: _query(api, table, body), timeout_s=30
        )
        assert response is not None
        (chunk,) = (
            h["hierarchy"]
            for h in response["hits"]["hits"]
            if h.get("hierarchy", {}).get("parent_doc_key") == "doc"
        )
        assert chunk["ancestors"]["source"] == {
            "id": "doc",
            "document": {"tags": visible},
        }

        grouped = {
            **query,
            "full_text_search": {"field": "body", "match": "triangularkey"},
            "fields": fields,
            "hierarchy": {
                "group_by": {
                    "level": "source",
                    "matches": {"limit": 1, "fields": ["body"]},
                }
            },
        }
        response = wait_until(
            lambda body=grouped: _query(api, table, body), timeout_s=30
        )
        assert response is not None
        (parent,) = response["hits"]["hits"]
        assert parent["_id"] == "doc"
        assert parent["_source"] == {"tags": visible}

    ordered = {**query, "order_by": [{"field": "_id"}]}
    # Snapshot capture can report a retryable index_rebuilding while the
    # last replica catches up. Replay every page on the first ready snapshot.
    response = wait_until(lambda: _query(api, table, ordered), timeout_s=30)
    assert response is not None
    expected = response["hits"]["hits"]
    assert [h["_id"] for h in expected] == [alias, alias, "doc"]
    assert expected[0]["_source"] == docs[alias]
    assert expected[1]["hierarchy"]["parent_doc_key"] == "doc"
    assert expected[1]["_source"] == {"body": "triangularkey"}
    assert expected[2]["_source"] == {"body": "triangularkey"}
    assert expected[0]["_sort"] != expected[1]["_sort"]
    token = response["remote_snapshot"]
    # A retained owner can return its response directly. Exercise local and
    # remote routing with a mask that cannot be applied twice.
    replay = {**ordered, "remote_snapshot": token, "fields": ["tags.1.name"]}
    for endpoint in cluster.data_api_urls:
        result = _query(endpoint, table, replay)
        assert result["remote_snapshot"] == token
        assert result["hits"]["hits"][2]["_source"] == {"tags": [{"name": "second"}]}

    for direction in ("search_after", "search_before"):
        for i, hit in enumerate(expected):
            page = _query(
                api,
                table,
                {
                    **ordered,
                    "remote_snapshot": token,
                    direction: hit["_sort"],
                    "limit": 1,
                },
            )
            assert page["remote_snapshot"] == token
            assert page["hits"]["total"] == {"value": 3, "relation": "exact"}
            neighbor = (
                expected[i + 1 : i + 2]
                if direction == "search_after"
                else expected[max(0, i - 1) : i]
            )
            assert page["hits"]["hits"] == neighbor


@shared_snapshot_backends
@pytest.mark.parametrize("num_shards", [1, 2])
def test_distributed_query_applies_reranker(
    three_by_three_backup_cluster, inference_reranker, num_shards
):
    cluster = three_by_three_backup_cluster
    distributed_api_url = cluster.data_api_urls[0]
    table = _table_with_two_hits(cluster, num_shards)
    hits = _hits(
        distributed_api_url,
        table,
        {
            **QUERY,
            "limit": 2,
            "reranker": {
                "provider": "antfly",
                "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
                "url": inference_reranker,
                "field": "text",
            },
        },
    )
    assert [hit["_id"] for hit in hits] == ["doc-beta", "doc-alpha"]
    assert hits[0]["_score"] == pytest.approx(0.95)
    assert hits[1]["_score"] == pytest.approx(0.6)


@shared_snapshot_backends
@pytest.mark.parametrize("num_shards", [1, 2])
def test_distributed_query_applies_pruner(three_by_three_backup_cluster, num_shards):
    cluster = three_by_three_backup_cluster
    distributed_api_url = cluster.data_api_urls[0]
    table = _table_with_two_hits(cluster, num_shards)
    hits = _hits(
        distributed_api_url, table, {**QUERY, "pruner": {"min_absolute_score": 1.0}}
    )
    assert hits == []


@shared_snapshot_backends
@pytest.mark.parametrize("num_shards", [1, 2])
def test_retained_query_finalizes_capture_replay_and_cursor_windows(
    three_by_three_backup_cluster, inference_reranker, num_shards
):
    cluster = three_by_three_backup_cluster
    distributed_api_url = cluster.data_api_urls[0]
    table = _table_with_two_hits(cluster, num_shards)
    # Stable retrieval order makes the cursor independent of provider scores.
    body = {**QUERY, "order_by": [{"field": "_id"}], "profile": True}
    initial = _query(distributed_api_url, table, body)
    assert initial["profile"]["shards"]["total"] == num_shards
    token = initial["remote_snapshot"]
    assert token.startswith("native2:")
    reranker = {
        "provider": "antfly",
        "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
        "url": inference_reranker,
        "field": "text",
    }
    for snapshot in ({}, {"remote_snapshot": token}):
        result = _query(
            distributed_api_url,
            table,
            {**body, **snapshot, "limit": 2, "reranker": reranker},
        )
        assert result["profile"]["shards"]["total"] == num_shards
        reranked = result["hits"]["hits"]
        assert [hit["_id"] for hit in reranked] == ["doc-beta", "doc-alpha"]
        assert [hit["_score"] for hit in reranked] == pytest.approx([0.95, 0.6])
        assert (
            _hits(
                distributed_api_url,
                table,
                {**body, **snapshot, "pruner": {"min_absolute_score": 1.0}},
            )
            == []
        )

        reranked_and_pruned = _hits(
            distributed_api_url,
            table,
            {
                **body,
                **snapshot,
                "reranker": reranker,
                "pruner": {"min_absolute_score": 0.8},
            },
        )
        assert [hit["_id"] for hit in reranked_and_pruned] == ["doc-beta"]

    # Retrieval totals count the whole corpus, not just the remaining window.
    # The carrier's one-hit tail and empty tail must both finalize successfully.
    for cursor, expected in ((["doc-alpha"], ["doc-beta"]), (["doc-beta"], [])):
        retained = {
            **body,
            "remote_snapshot": token,
            "search_after": cursor,
            "reranker": reranker,
        }
        result = _query(distributed_api_url, table, retained)
        hits = result["hits"]["hits"]
        assert [hit["_id"] for hit in hits] == expected
        assert result["hits"]["total"]["value"] == 2
        if hits:
            assert hits[0]["_score"] == pytest.approx(0.95)
        assert (
            _hits(
                distributed_api_url,
                table,
                {**retained, "pruner": {"min_absolute_score": 1.0}},
            )
            == []
        )
