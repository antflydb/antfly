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

import os
import time
from pathlib import Path

import pytest
import requests
from conftest import DEFAULT_ANTFLY_BIN, StatefulAntflyServer, resolve_binary_path
from e2e_scheduler import e2e_resource
from helpers import wait_until
from port_reservations import find_free_port
from test_secrets import TableObjectStorage

QUERY = {"full_text_search": {"query": "text:Lovelace"}, "limit": 2, "fields": ["text"]}


@pytest.fixture(scope="module")
@e2e_resource("antfly_process")
def distributed_api_url():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).exists() or Path(binary).name != "antfly":
        pytest.skip(f"antfly binary not found: {binary}")
    # Distributed retained snapshots require shared S3/GCS artifact storage.
    objects = TableObjectStorage()
    try:
        server = StatefulAntflyServer(
            binary,
            "127.0.0.1",
            find_free_port(),
            data_config={
                "storage": {
                    "engine": "local",
                    "local": {},
                    "artifacts": {"connection": "snapshots", "bucket": "snapshots"},
                },
                "connections": {
                    "snapshots": {
                        "kind": "external_io",
                        "capabilities": ["storage.primary"],
                        "external_io": {
                            "protocol": "s3",
                            "endpoint": objects.endpoint,
                            "use_ssl": False,
                            "addressing_style": "path",
                            "region": "us-east-1",
                            "buckets": ["snapshots"],
                            "credentials": {
                                "source": "static",
                                "access_key_id": "fixture",
                                "secret_access_key": "fixture",
                            },
                        },
                    }
                },
            },
        )
        try:
            yield server.api_url
        finally:
            server.stop()
    finally:
        objects.close()


def _query(api_url: str, table: str, body: dict) -> dict:
    response = requests.post(f"{api_url}/tables/{table}/query", json=body, timeout=30)
    response.raise_for_status()
    return response.json()["responses"][0]


def _hits(api_url: str, table: str, body: dict) -> list[dict]:
    return _query(api_url, table, body)["hits"]["hits"]


def _table_with_two_hits(api_url: str, num_shards: int) -> str:
    table = f"finalize_{num_shards}_{time.time_ns()}"
    created = requests.post(
        f"{api_url}/tables/{table}", json={"num_shards": num_shards}, timeout=30
    )
    assert created.status_code == 200, created.text
    inserted = requests.post(
        f"{api_url}/tables/{table}/batch",
        json={
            "inserts": {
                "doc-alpha": {"text": "alpha Ada Lovelace"},
                "doc-beta": {"text": "beta Ada Lovelace"},
            }
        },
        timeout=30,
    )
    assert inserted.status_code == 201, inserted.text
    assert wait_until(lambda: len(_hits(api_url, table, QUERY)) == 2, timeout_s=30.0)
    return table


def test_distributed_member_cursor_preserves_matching_parent(distributed_api_url):
    # v0.3.x publishes text chunks through Raft. Use a real replicated
    # producer and the shared object store required by retained snapshots.
    api = distributed_api_url
    table = f"members_{time.time_ns()}"
    url = f"{api}/tables/{table}"
    requests.post(url, json={"num_shards": 1}, timeout=30).raise_for_status()
    requests.put(
        url + "/artifacts/parts/enrichment",
        json={
            "kind": "chunk",
            "field": "body",
            "chunk_size": 64,
            "chunk_overlap": 0,
            "full_text_index": True,
        },
        timeout=30,
    ).raise_for_status()
    doc = {"filename": "two.txt", "body": " ".join(f"reading{i}" for i in range(64))}
    requests.post(
        url + "/batch",
        json={"inserts": {"parent": doc}, "sync_level": "full_index"},
        timeout=30,
    ).raise_for_status()
    children = {
        "parent": {"level": "source", "id": "parent"},
        "level": "member",
        "artifact": "parts",
    }
    request = {
        "fields": ["text"],
        "hierarchy": {"children": children},
        "order_by": [{"field": "_hierarchy.position"}],
        "limit": 2,
    }

    def published():
        page = _query(api, table, request)
        if len(page["hits"]["hits"]) == 2:
            return page

    published_page = wait_until(published, timeout_s=30)
    assert published_page is not None
    expected = published_page["hits"]["hits"]
    assert expected[0]["_id"] != expected[1]["_id"]

    def check_cursor(snapshot, **options):
        body = {**request, "remote_snapshot": snapshot, "limit": 1, **options}
        for member in expected:
            page = _query(api, table, body)
            assert page["remote_snapshot"] == snapshot
            assert page["hits"]["hits"] == [member]
            body["search_after"] = member["_sort"]

    check_cursor(published_page["remote_snapshot"])
    # A plain member snapshot pins the publication. Capture the full
    # source snapshot before comparing multiple parent predicates.
    parent = wait_until(
        lambda: _query(
            api,
            table,
            {
                "query": {"match_all": {}},
                "fields": ["filename"],
                "order_by": [{"field": "_id"}],
                "limit": 1,
            },
        ),
        timeout_s=30,
    )
    assert parent is not None
    snapshot = parent["remote_snapshot"]
    check_cursor(snapshot, filter_query={"field": "filename", "equals": "two.txt"})
    excluded = _query(
        api,
        table,
        {
            **request,
            "remote_snapshot": snapshot,
            "filter_query": {"field": "filename", "equals": "other.txt"},
        },
    )
    assert excluded["remote_snapshot"] == snapshot
    assert excluded["hits"]["hits"] == []


def test_distributed_member_sort_cursor_keeps_both_identities(distributed_api_url):
    api = distributed_api_url
    table = f"member_sort_{time.time_ns()}"
    url = f"{api}/tables/{table}"
    requests.post(url, json={"num_shards": 3}, timeout=30).raise_for_status()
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
    requests.post(
        url + "/batch", json={"inserts": docs, "sync_level": "full_index"}, timeout=60
    ).raise_for_status()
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
    replay = {**ordered, "remote_snapshot": token, "fields": ["tags.1.name"]}
    result = _query(api, table, replay)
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


@pytest.mark.parametrize("num_shards", [1, 2])
def test_distributed_query_applies_reranker(
    distributed_api_url, inference_reranker, num_shards
):
    table = _table_with_two_hits(distributed_api_url, num_shards)
    hits = _hits(
        distributed_api_url,
        table,
        {
            **QUERY,
            "reranker": {
                "provider": "antfly",
                "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
                "url": inference_reranker,
                "field": "text",
                "top_n": 2,
            },
        },
    )
    assert [hit["_id"] for hit in hits] == ["doc-beta", "doc-alpha"]
    assert hits[0]["_score"] == pytest.approx(0.95)
    assert hits[1]["_score"] == pytest.approx(0.6)


@pytest.mark.parametrize("num_shards", [1, 2])
def test_distributed_query_applies_pruner(distributed_api_url, num_shards):
    table = _table_with_two_hits(distributed_api_url, num_shards)
    hits = _hits(
        distributed_api_url, table, {**QUERY, "pruner": {"min_absolute_score": 1.0}}
    )
    assert hits == []


@pytest.mark.parametrize("num_shards", [1, 2])
def test_retained_query_finalizes_capture_replay_and_cursor_windows(
    distributed_api_url, inference_reranker, num_shards
):
    table = _table_with_two_hits(distributed_api_url, num_shards)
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
        "top_n": 2,
    }
    for snapshot in ({}, {"remote_snapshot": token}):
        result = _query(
            distributed_api_url, table, {**body, **snapshot, "reranker": reranker}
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
