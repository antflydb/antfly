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
from conftest import AUTH_BOOTSTRAP_PASSWORD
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


def _query(
    api_url: str,
    table: str,
    body: dict,
    *,
    retain: bool = False,
    allow_rebuilding: bool = False,
    auth: tuple[str, str] | None = None,
) -> dict:
    response = requests.post(
        f"{api_url}/tables/{table}/query",
        json=body,
        auth=auth,
        headers={"Prefer": "retained-snapshot"} if retain else {},
        timeout=30,
    )
    if allow_rebuilding and response.status_code == 503:
        pending = response.json()
        if (
            isinstance(pending, dict)
            and pending.get("code") == "index_rebuilding"
            and pending.get("retryable") is True
        ):
            # Only the two readiness probes use wait_until's HTTP retry policy.
            response.raise_for_status()
    assert response.status_code == 200, response.text[:512]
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
                "doc-alpha": {"text": "alpha Ada Lovelace", "amount": 2},
                "doc-beta": {"text": "beta Ada Lovelace", "amount": 5},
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
        receipt = _batch_cluster_docs_when_writable(
            cluster, session, table, inserts=docs, sync_level="full_index", timeout_s=60
        )
    if receipt is not None:
        assert receipt["status"] in ("committed", "committed_pending"), receipt
        assert receipt["inserted"] == len(docs) and not receipt.get("failure"), receipt
    query = {
        "full_text_index": "full_text_index_v0",
        "full_text_search": {"field": "_all", "match": "triangularkey"},
        "hierarchy": {},
        "fields": ["body", "title"],
        "limit": 3,
    }
    if receipt is not None and receipt["status"] == "committed":
        assert len(_hits(api, table, query)) == 3
    else:
        # A 202 or an uncertain commit reconciled by primary reads has no
        # full_index visibility receipt. Observe publication without rewriting.
        def members_ready():
            page = _query(api, table, query, allow_rebuilding=True)
            return len(page["hits"]["hits"]) == 3

        assert wait_until(members_ready, timeout_s=30), cluster.debug_logs()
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

    # A source-only match can have the same external ID as another
    # document's generated passage. Nested evidence keeps its typed key.
    source_only = {
        **query,
        "full_text_search": {"field": "title", "match": "triangularkey"},
        "fields": ["title"],
        "hierarchy": {
            "group_by": {
                "level": "source",
                "matches": {"limit": 1, "fields": ["title"]},
            }
        },
    }
    literal = _query(api, table, source_only)
    (parent,) = literal["hits"]["hits"]
    assert parent["_id"] == alias
    (child,) = parent["hierarchy"]["matches"]
    assert child["_id"] == alias
    assert child["_source"] == docs[alias]
    assert not child.get("hierarchy", {}).get("parent_doc_key")

    ordered = {**query, "order_by": [{"field": "_id"}]}
    live = _query(api, table, {**ordered, "profile": True})
    statement_read_time(live, 3, "published")
    assert live["live_read"] and not live.get("remote_snapshot")
    # Snapshot capture can report a retryable index_rebuilding while the
    # last replica catches up. Replay every page on the first ready snapshot.
    response = wait_until(
        lambda: _query(api, table, ordered, retain=True, allow_rebuilding=True),
        timeout_s=30,
    )
    assert response is not None, cluster.debug_logs()
    expected = response["hits"]["hits"]
    assert [h["_sort"] for h in live["hits"]["hits"]] == [h["_sort"] for h in expected]
    assert [h["_source"] for h in live["hits"]["hits"]] == [
        h["_source"] for h in expected
    ]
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
    live = _query(distributed_api_url, table, body)
    statement_read_time(live, num_shards, "published")
    assert live["live_read"] and not live.get("remote_snapshot")
    assert [hit["_sort"] for hit in live["hits"]["hits"]] == [
        ["doc-alpha"],
        ["doc-beta"],
    ]
    for cursor in ("search_after", "search_before"):
        rejected = requests.post(
            f"{distributed_api_url}/tables/{table}/query",
            json={**body, cursor: ["doc-alpha"]},
            timeout=30,
        )
        assert rejected.status_code == 409, rejected.text
        assert rejected.json()["error"] == "retained_query_snapshot_unavailable"

    initial = _query(
        distributed_api_url,
        table,
        {
            **body,
            "aggregations": {
                "page": {"type": "sum", "field": "amount", "from": "$hits"}
            },
        },
        retain=True,
    )
    assert initial["aggregations"]["page"]["value"] == 7
    assert all("amount" not in hit["_source"] for hit in initial["hits"]["hits"])
    assert not initial.get("live_read")
    assert initial["profile"]["shards"]["total"] == num_shards
    token = initial["remote_snapshot"]
    assert token.startswith("native2:")
    reranker = {
        "provider": "antfly",
        "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
        "url": inference_reranker,
        "field": "text",
    }
    # Full-match statistics and the returned page are different domains.
    # A reranker's explicit candidate bound applies only to the latter.
    metrics = {
        "total": {"type": "sum", "field": "amount"},
        "page": {"type": "sum", "field": "amount", "from": "$hits"},
    }
    narrow_request = {
        **body,
        "limit": 1,
        "fields": [],
        "reranker": {**reranker, "candidate_count": 1},
        "aggregations": metrics,
    }
    for retain, snapshot in (
        (False, {}),
        (True, {}),
        (False, {"remote_snapshot": token}),
    ):
        narrow = _query(
            distributed_api_url,
            table,
            {**narrow_request, **snapshot},
            retain=retain,
        )
        if retain or snapshot:
            assert narrow["remote_snapshot"].startswith("native2:")
            if snapshot:
                assert narrow["remote_snapshot"] == token
        else:
            statement_read_time(narrow, num_shards, "published")
            assert narrow["live_read"] and not narrow.get("remote_snapshot")
        assert narrow["aggregations"]["total"]["value"] == 7
        assert narrow["aggregations"]["page"]["value"] == 2
        assert [hit["_id"] for hit in narrow["hits"]["hits"]] == ["doc-alpha"]
        assert not narrow["hits"]["hits"][0].get("_source")
    for snapshot in ({}, {"remote_snapshot": token}):
        result = _query(
            distributed_api_url,
            table,
            {**body, **snapshot, "limit": 2, "reranker": reranker},
        )
        assert result["profile"]["shards"]["total"] == num_shards
        if not snapshot:
            statement_read_time(result, num_shards, "published")
            assert result["live_read"] and not result.get("remote_snapshot")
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
    assert rows(live["hits"]["hits"]) == rows(initial["hits"]["hits"]) == original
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
        fresh = _query(distributed_api_url, table, body)
        instant = statement_read_time(fresh, num_shards, "published")
        assert fresh["live_read"] and not fresh.get("remote_snapshot")
        current = rows(fresh["hits"]["hits"])
        if current == updated:
            break
        assert current == original, current
        assert time.monotonic() < deadline, "Committed batch never became visible"
        time.sleep(0.05)

    floor = {
        "mode": "at_least",
        "minimum_revision_token": fresh["revision_token"],
    }
    bounded = _query(distributed_api_url, table, {**body, "consistency": floor})
    statement_read_time(bounded, num_shards, "at_least", minimum=instant)
    assert bounded["live_read"] and not bounded.get("remote_snapshot")
    assert rows(bounded["hits"]["hits"]) == updated

    snapshot = {**body, "remote_snapshot": token}
    restored = _query(
        distributed_api_url, table, {**snapshot, "consistency": {"mode": "snapshot"}}
    )
    assert restored["remote_snapshot"] == token and not restored.get("live_read")
    assert rows(restored["hits"]["hits"]) == original
    assert (
        rows(
            _hits(
                distributed_api_url, table, {**snapshot, "search_before": ["doc-beta"]}
            )
        )
        == original[:1]
    )
    replay = {**snapshot, "reranker": reranker}
    assert rows(_hits(distributed_api_url, table, replay)) == original[::-1]
    # A remote carrier must keep text for coordinator reranking without
    # including the hidden field in the final public projection.
    for endpoint in cluster.data_api_urls:
        # The original sum spans both documents. The current population
        # no longer has amounts and the single returned row contributes 5.
        page = _query(
            endpoint,
            table,
            {
                **snapshot,
                "reranker": {**reranker, "candidate_count": 2},
                "fields": [],
                "limit": 1,
                "aggregations": {
                    "total": {"type": "sum", "field": "amount"},
                    "page": {"type": "sum", "field": "amount", "from": "$hits"},
                    "window": {"type": "sum", "field": "amount", "from": "$candidates"},
                    "fused": {"type": "sum", "field": "amount", "from": "$fused"},
                },
            },
        )
        assert page["remote_snapshot"] == token
        assert len(page["hits"]["hits"]) == 1
        assert not page["hits"]["hits"][0].get("_source")
        assert page["hits"]["hits"][0]["_id"] == "doc-beta"
        assert page["aggregations"]["total"]["value"] == 7
        assert page["aggregations"]["page"]["value"] == 5
        assert page["aggregations"]["window"]["value"] == 7
        assert page["aggregations"]["fused"]["value"] == 7
        first = _query(
            endpoint,
            table,
            {**snapshot, "limit": 1, "fields": [], "aggregations": metrics},
        )
        assert first["remote_snapshot"] == token
        assert first["aggregations"]["total"]["value"] == 7
        assert first["aggregations"]["page"]["value"] == 2
        assert not first["hits"]["hits"][0].get("_source")
        # A page-only metric also needs the private source without a model.
        tail = _query(
            endpoint,
            table,
            {
                **snapshot,
                "fields": [],
                "search_after": ["doc-alpha"],
                "aggregations": {
                    "page": {"type": "sum", "field": "amount", "from": "$hits"}
                },
            },
        )
        assert tail["remote_snapshot"] == token
        assert tail["aggregations"]["page"]["value"] == 5
        assert not tail["hits"]["hits"][0].get("_source")
        # The page itself is a complete population here. Private aggregate
        # inputs are needed even when no reranker asks for the documents.
        plain = _query(
            endpoint,
            table,
            {
                **snapshot,
                "fields": [],
                "limit": 2,
                "aggregations": {"total": {"type": "sum", "field": "amount"}},
            },
        )
        assert plain["remote_snapshot"] == token
        assert plain["aggregations"]["total"]["value"] == 7
        assert len(plain["hits"]["hits"]) == 2
        assert all(not hit.get("_source") for hit in plain["hits"]["hits"])
        hidden = _hits(endpoint, table, {**replay, "fields": []})
        assert [hit["_id"] for hit in hidden] == ["doc-beta", "doc-alpha"]
        assert [hit["_score"] for hit in hidden] == pytest.approx([0.95, 0.6])
        assert all(not hit.get("_source") for hit in hidden)
        masked = _hits(endpoint, table, {**replay, "fields": ["nonexistent"]})
        assert [hit["_score"] for hit in masked] == pytest.approx([0.95, 0.6])
        assert all(not hit.get("_source") for hit in masked)
    assert (
        rows(
            _hits(distributed_api_url, table, {**replay, "search_after": ["doc-alpha"]})
        )
        == original[1:]
    )


@shared_snapshot_backends
def test_distributed_sorted_first_page_uses_typed_statement_window(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = f"ordered_{time.time_ns()}"
    api = cluster.data_api_urls[0]
    schema = {
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "text": {"type": "string", "x-antfly-field": {"type": "text"}},
                        "rank": {
                            "type": "number",
                            "x-antfly-field": {"type": "number", "sortable": True},
                        },
                    },
                }
            }
        },
    }
    # The two ranges tie on rank. Each must contribute its offset + limit
    # prefix, including the implicit ID tiebreaker, before applying the offset.
    with requests.Session() as session:
        _create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 2, "schema": schema}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=90,
        ), cluster.debug_logs()
        _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={
                "a": {"text": "alpha Lovelace", "rank": 10},
                "b": {"text": "beta Lovelace", "rank": 2},
                "Ö": {"text": "omega Lovelace", "rank": 2},
                "愛": {"text": "delta Lovelace", "rank": 20},
            },
            sync_level="full_index",
        )

    window = {
        "order_by": [{"field": "rank"}],
        "fields": ["text"],
        "offset": 1,
        "limit": 2,
        "profile": True,
    }

    def rows(result):
        return [
            (hit["_id"], hit["_sort"], hit["_source"]) for hit in result["hits"]["hits"]
        ]

    original = [
        ("b", [2, "b"], {"text": "beta Lovelace"}),
        ("Ö", [2, "Ö"], {"text": "omega Lovelace"}),
        ("a", [10, "a"], {"text": "alpha Lovelace"}),
        ("愛", [20, "愛"], {"text": "delta Lovelace"}),
    ]
    for predicate in ({"query": {"match_all": {}}}, QUERY):
        page = _query(api, table, {**predicate, **window})
        statement_read_time(page, 2, "published")
        assert page["live_read"] and not page.get("remote_snapshot")
        assert rows(page) == original[1:3]

    # Both complete-domain and page metrics must see private rank values.
    # A hidden field must not force a second read or a retained cursor.
    for predicate, field, prefix, subtotal in (
        ({"query": {"match_all": {}}}, "_id", ["a", "b"], 12),
        (QUERY, "rank", ["b", "Ö"], 4),
    ):
        reduced = _query(
            api,
            table,
            {
                **predicate,
                "order_by": [{"field": field}],
                "profile": True,
                "limit": 2,
                "fields": [],
                "aggregations": {
                    "total": {"type": "sum", "field": "rank"},
                    "page": {"type": "sum", "field": "rank", "from": "$hits"},
                },
            },
        )
        statement_read_time(reduced, 2, "published")
        assert reduced["live_read"] and not reduced.get("remote_snapshot")
        hits = reduced["hits"]["hits"]
        assert [hit["_id"] for hit in hits] == prefix
        assert all(not hit.get("_source") for hit in hits)
        assert reduced["aggregations"]["total"]["value"] == 34
        assert reduced["aggregations"]["page"]["value"] == subtotal

    by_id = {"query": {"doc_id": {"ids": ["a", "b", "missing"]}}}
    page = _query(api, table, {**window, **by_id, "offset": 0})
    statement_read_time(page, 2, "published")
    assert rows(page) == [original[0], original[2]]

    # Split the tie across shards. A default first page must work even when
    # the shared object store cannot publish a new retained snapshot.
    first_page = {**QUERY, **window, "offset": 0, "limit": 1}
    artifacts = cluster.document_artifacts
    artifacts.reject_artifact_uploads.set()
    try:
        live = _query(api, table, first_page)
    finally:
        artifacts.reject_artifact_uploads.clear()
    statement_read_time(live, 2, "published")
    assert live["live_read"] and not live.get("remote_snapshot")
    assert rows(live) == original[:1]

    first = _query(
        api, table, {**first_page, "consistency": {"mode": "published"}}, retain=True
    )
    token = first["remote_snapshot"]
    assert token.startswith("native2:") and not first.get("live_read")
    assert rows(first) == original[:1]
    cursor = first["hits"]["hits"][0]["_sort"]

    # Move both tied rows, delete the next one and add a new match between
    # the old boundaries. Verify the other coordinator sees the new data.
    with requests.Session() as session:
        _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={
                "Ö": {"text": "replacement Lovelace", "rank": 1},
                "b": {"text": "moved Lovelace", "rank": 4},
                "c": {"text": "new Lovelace", "rank": 3},
            },
            deletes=("a",),
            sync_level="full_index",
        )
    peer = cluster.data_api_urls[1]
    updated = [
        ("Ö", [1, "Ö"], {"text": "replacement Lovelace"}),
        ("c", [3, "c"], {"text": "new Lovelace"}),
        ("b", [4, "b"], {"text": "moved Lovelace"}),
        original[-1],
    ]
    deadline = time.monotonic() + 30
    while True:
        fresh = _query(peer, table, {**first_page, "limit": 4})
        statement_read_time(fresh, 2, "published")
        assert fresh["live_read"] and not fresh.get("remote_snapshot")
        if rows(fresh) == updated:
            break
        assert rows(fresh) == original
        assert time.monotonic() < deadline, "Committed batch never became visible"
        time.sleep(0.05)

    pinned = {
        **first_page,
        "remote_snapshot": token,
        "consistency": {"mode": "snapshot"},
    }

    # Hide only this descriptor in the fixture. A missing snapshot must
    # fail closed even though the coordinator has a valid live page.
    digest = token.split(":", 3)[2]
    with artifacts.lock:
        (key,) = [k for k in artifacts.objects if k.endswith(f"/{digest}")]
        descriptor = artifacts.objects.pop(key)
    try:
        lost = requests.post(
            f"{peer}/tables/{table}/query",
            json={**pinned, "search_after": cursor, "limit": 2},
            timeout=30,
        )
        assert lost.status_code == 409, lost.text
        assert lost.json()["error"] == "retained_query_snapshot_unavailable"
    finally:
        with artifacts.lock:
            artifacts.objects[key] = descriptor

    def replay(**window_options):
        result = _query(peer, table, {**pinned, **window_options})
        assert result["remote_snapshot"] == token and not result.get("live_read")
        assert result["hits"]["total"]["value"] == len(original)
        return result

    middle = replay(search_after=cursor, limit=2)
    assert rows(middle) == original[1:3]
    hits = middle["hits"]["hits"]
    assert rows(replay(search_before=hits[0]["_sort"])) == original[:1]
    tail = replay(search_after=hits[-1]["_sort"], limit=2)
    assert rows(tail) == original[3:]
    assert rows(replay(search_after=tail["hits"]["hits"][0]["_sort"])) == []
    assert rows(replay(limit=4)) == original


@_replication_backends(auth_enabled=True, shared_document_artifacts=True)
def test_distributed_sorted_snapshot_rechecks_reader_grant(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    api, peer = cluster.data_api_urls[:2]
    table = f"sorted_scope_{time.time_ns()}"
    reader = ("sorted_reader", "reader")
    # The test cluster uses process-local Basic accounts. Provision the
    # same principal at both entry points before moving the request.
    users = [f"{base}/auth/v1/users/{reader[0]}" for base in cluster.data_urls[:2]]
    query = {**QUERY, "order_by": [{"field": "_id"}], "profile": True}

    def ids(page):
        return [hit["_id"] for hit in page["hits"]["hits"]]

    with requests.Session() as admin:
        admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_cluster_table_when_admitted(cluster, admin, table, {"num_shards": 2})
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=90,
        ), cluster.debug_logs()
        _batch_cluster_docs_when_writable(
            cluster,
            admin,
            table,
            inserts={
                "a": {"text": "first Lovelace", "tier": "gold"},
                "b": {"text": "hidden Lovelace", "tier": "silver"},
                "Ö": {"text": "old Lovelace", "tier": "gold"},
            },
            sync_level="full_index",
        )
        permission = {"resource": table, "resource_type": "table", "type": "read"}
        for user in users:
            admin.post(
                user,
                json={"password": reader[1], "initial_policies": [permission]},
                timeout=30,
            ).raise_for_status()
            admin.put(
                f"{user}/row-filters/{table}",
                json={"term": {"tier": "gold"}},
                timeout=30,
            ).raise_for_status()

        live = _query(api, table, query, auth=reader)
        statement_read_time(live, 2, "published")
        assert live["live_read"] and not live.get("remote_snapshot")
        assert ids(live) == ["a", "Ö"]
        first = _query(api, table, {**query, "limit": 1}, retain=True, auth=reader)
        token = first["remote_snapshot"]
        assert token.startswith("native2:") and not first.get("live_read")
        assert ids(first) == ["a"] and first["hits"]["total"]["value"] == 2
        replay = {
            **query,
            "remote_snapshot": token,
            "consistency": {"mode": "snapshot"},
            "search_after": first["hits"]["hits"][0]["_sort"],
        }

        # A newly visible row sorts between the captured rows. The peer
        # must use the old values and apply the same reader's current grant.
        _batch_cluster_docs_when_writable(
            cluster,
            admin,
            table,
            inserts={"b": {"text": "new Lovelace", "tier": "gold"}},
            deletes=("Ö",),
            sync_level="full_index",
        )

        def current():
            page = _query(peer, table, query, auth=reader)
            statement_read_time(page, 2, "published")
            assert page["live_read"] and not page.get("remote_snapshot")
            assert page["hits"]["total"]["value"] == 2
            if ids(page) == ["a", "Ö"]:
                return False
            assert ids(page) == ["a", "b"]
            assert page["hits"]["hits"][1]["_source"] == {"text": "new Lovelace"}
            return True

        assert wait_until(current, timeout_s=30), cluster.debug_logs()
        pinned = _query(peer, table, replay, auth=reader)
        assert pinned["remote_snapshot"] == token and not pinned.get("live_read")
        assert ids(pinned) == ["Ö"] and pinned["hits"]["total"]["value"] == 2
        assert pinned["hits"]["hits"][0]["_source"] == {"text": "old Lovelace"}

        for user, endpoint in zip(users, (api, peer), strict=True):
            removed = admin.delete(
                f"{user}/permissions",
                params={"resource": table, "resourceType": "table"},
                timeout=30,
            )
            assert removed.status_code == 204, removed.status_code
            for body in (query, replay):
                denied = requests.post(
                    f"{endpoint}/tables/{table}/query",
                    json=body,
                    auth=reader,
                    timeout=30,
                )
                assert denied.status_code == 403, denied.status_code
                assert "Lovelace" not in denied.text and token not in denied.text
