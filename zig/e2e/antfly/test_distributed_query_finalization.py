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

One and two shard tables use the same statement owner. Capture one proof per
shard and finish scoring before applying the caller's field mask and offset.
"""

from __future__ import annotations

import time

import pytest
import requests
from helpers import wait_until
from test_hourly_statement import statement_read_time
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
@pytest.mark.parametrize("num_shards", [1, 2])
def test_distributed_query_applies_reranker(
    three_by_three_backup_cluster, inference_reranker, num_shards
):
    cluster = three_by_three_backup_cluster
    distributed_api_url = cluster.data_api_urls[0]
    table = _table_with_two_hits(cluster, num_shards)
    request = {
        **QUERY,
        "profile": True,
        "limit": 2,
        "reranker": {
            "provider": "antfly",
            "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
            "url": inference_reranker,
            "field": "text",
        },
    }
    page = _query(distributed_api_url, table, request)
    statement_read_time(page, num_shards, "published")
    hits = page["hits"]["hits"]
    assert [hit["_id"] for hit in hits] == ["doc-beta", "doc-alpha"]
    assert hits[0]["_score"] == pytest.approx(0.95)
    assert hits[1]["_score"] == pytest.approx(0.6)

    # Scoring still needs text. The caller only receives identity and score.
    hidden = _query(
        distributed_api_url,
        table,
        {**request, "fields": [], "offset": 1, "limit": 1},
    )
    statement_read_time(hidden, num_shards, "published")
    (hit,) = hidden["hits"]["hits"]
    assert hit["_id"] == "doc-alpha"
    assert hit["_score"] == pytest.approx(0.6)
    assert not hit.get("_source")


@shared_snapshot_backends
@pytest.mark.parametrize("num_shards", [1, 2])
def test_distributed_query_applies_pruner(three_by_three_backup_cluster, num_shards):
    cluster = three_by_three_backup_cluster
    distributed_api_url = cluster.data_api_urls[0]
    table = _table_with_two_hits(cluster, num_shards)
    page = _query(
        distributed_api_url,
        table,
        {**QUERY, "profile": True, "pruner": {"min_absolute_score": 1.0}},
    )
    statement_read_time(page, num_shards, "published")
    assert page["hits"]["hits"] == []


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

    # A finalized result must hydrate from the same cut that supplied its
    # candidates. Make both an old and a new version match the text query.
    def rows(hits):
        return [(hit["_id"], hit["_source"]["text"]) for hit in hits]

    original = [
        ("doc-alpha", "alpha Ada Lovelace"),
        ("doc-beta", "beta Ada Lovelace"),
    ]
    updated = [
        ("doc-alpha", "changed Ada Lovelace"),
        ("doc-gamma", "new Ada Lovelace"),
    ]
    assert rows(initial["hits"]["hits"]) == original
    response = requests.post(
        f"{distributed_api_url}/tables/{table}/batch",
        json={
            "inserts": {key: {"text": value} for key, value in updated},
            "deletes": ["doc-beta"],
        },
        timeout=30,
    )
    assert response.status_code == 201, response.text

    # wait_until retries some 503s. After first publication only a whole
    # older version is allowed while we wait for the new batch to appear.
    deadline = time.monotonic() + 30
    while True:
        current = rows(_hits(distributed_api_url, table, body))
        if current == updated:
            break
        assert current == original, current
        assert time.monotonic() < deadline, "Committed batch never became visible"
        time.sleep(0.05)

    replay = {**body, "remote_snapshot": token, "reranker": reranker}
    assert rows(_hits(distributed_api_url, table, replay)) == original[::-1]
    assert (
        rows(
            _hits(distributed_api_url, table, {**replay, "search_after": ["doc-alpha"]})
        )
        == original[1:]
    )
