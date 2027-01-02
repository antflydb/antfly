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

"""Boolean membership and verification work must survive query composition."""

import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
import requests
from conftest import finish_create_table
from helpers import wait_until

pytestmark = pytest.mark.reuse_antfly_process


@pytest.mark.parametrize("num_shards", [1, 2])
def test_multiword_match_preserves_child_membership(stateful_api, num_shards):
    name = f"match_membership_{time.time_ns()}"
    stateful_api.create_table(name, num_shards=num_shards)
    stateful_api.batch_write(
        name,
        inserts={
            "both": {"text": "red blue", "tag": "keep"},
            "red": {"text": "red", "tag": "keep"},
            "blue": {"text": "blue", "tag": "keep"},
            "green": {"text": "green", "tag": "keep"},
            "excluded": {"text": "red blue", "tag": "keep"},
        },
        sync_level="full_index",
    )
    red = {"term": "red", "field": "text"}
    blue = {"term": "blue", "field": "text"}
    match = {"match": "red blue red", "field": "text"}
    cases = [
        (match, {"both", "red", "blue"}),
        ({"conjuncts": [match, red]}, {"both", "red"}),
        ({"bool": {"must": [match], "must_not": [blue]}}, {"red"}),
        # One match is one should-clause, even when it produces two terms.
        (
            {"bool": {"should": [match, red], "minimum_should_match": 2}},
            {"both", "red"},
        ),
        ({"bool": {"must_not": [match]}}, {"green"}),
    ]
    for scoped in (False, True):
        for predicate, expected in cases:
            if not scoped and "both" in expected:
                expected = expected | {"excluded"}
            for logical in (False, True):
                for reverse in (False, True):
                    parts = [{"contains": "keep", "field": "tag"}, predicate]
                    request = {
                        "fields": [],
                        "limit": 20,
                        "order_by": [{"field": "_id"}],
                        "execution": {
                            "value_verification": {
                                "allow_scan": True,
                                "max_documents": 20,
                            }
                        },
                    }
                    if scoped:
                        request["filter_query"] = {
                            "doc_id": {"ids": ["both", "red", "blue", "green"]}
                        }
                    if logical:
                        request["query"] = {
                            "conjuncts": parts[::-1] if reverse else parts
                        }
                    else:
                        request["full_text_search"] = predicate
                    result = stateful_api.query_table(name, request)["responses"][0]
                    assert result["status"] == 200, result
                    assert {hit["_id"] for hit in result["hits"]["hits"]} == expected, (
                        request,
                        result,
                    )


def test_scoped_ranked_replay_with_one_busy_range(stateful_api):
    # All keys sort into the last range. The two empty owners still have to
    # participate in the same physical statement while both indexes replay.
    name = f"scoped_replay_{time.time_ns()}"
    stateful_api.create_table(
        name,
        num_shards=3,
        indexes={"rank": {"type": "full_text", "field": "content.text"}},
    )

    def rows(version):
        return {
            f"r{i}": {
                "source_id": "team" if (i + version) % 2 == 0 else "outside",
                "doc_type": "source_item",
                "batch": version,
                "content": {"text": f"scopeprobe version {version} key {i}"},
            }
            for i in range(194)
        }

    seed = stateful_api.batch_write(name, inserts=rows(0), sync_level="full_index")
    assert seed["inserted"] == 194, seed
    stateful_api.put(
        f"/tables/{name}/index-aliases/live",
        {"index": "rank", "idempotency_key": "scoped-alias"},
    )
    query = {
        "full_text_index": "live",
        "full_text_search": {"query": "scopeprobe"},
        "filter_query": {
            "bool": {
                "filter": [
                    {"term": {"path": "/source_id", "value": "team"}},
                    {"term": {"path": "/doc_type", "value": "source_item"}},
                ]
            }
        },
        "consistency": {"mode": "published"},
        "fields": ["source_id", "batch"],
        "limit": 98,
        "hierarchy": {
            "group_by": {
                "level": "source",
                "matches": {"limit": 1, "fields": ["content.text"]},
            }
        },
    }
    stop = Event()
    wrote = Event()

    def write():
        # The fixture serializes its session. Use an independent connection
        # and only acknowledge primary writes so replay can lag.
        with requests.Session() as client:
            client.headers.update(stateful_api.s.headers)
            client.auth = stateful_api.s.auth
            client.cookies.update(stateful_api.s.cookies)
            version = 0
            while not stop.is_set():
                version += 1
                response = client.post(
                    f"{stateful_api.url}/tables/{name}/batch",
                    json={"inserts": rows(version), "sync_level": "write"},
                    headers={"Connection": "close"},
                    timeout=30,
                )
                response.raise_for_status()
                batch = response.json()
                assert batch["status"] == "committed", batch
                assert batch["inserted"] == 194 and not batch.get("errors"), batch
                wrote.set()

    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(write)
        writer.add_done_callback(lambda _: wrote.set())
        try:
            floor = {}
            for _ in range(10):
                wrote.clear()
                if not writer.done():
                    assert wrote.wait(30), "writer stopped progressing"
                # Surface writer failures before checking another page.
                if writer.done():
                    writer.result()
                    pytest.fail("writer stopped before the last read")
                [page] = stateful_api.query_table(name, query)["responses"]
                assert page["status"] == 200 and page["revision_token"]
                mode = query["consistency"]["mode"]
                proofs = page["shard_reads"]
                assert len(proofs) == len({p["group_id"] for p in proofs}) == 3
                for proof in proofs:
                    assert proof["consistency"]["index"] == "rank"
                    assert proof["consistency"]["mode"] == mode
                    read = proof["consistency"]["read_revision"]
                    if mode == "at_least":
                        assert read >= floor[proof["group_id"]]
                    fresh = proof["freshness"]
                    assert read <= fresh["target_revision"]
                    assert fresh["caught_up"] == (read == fresh["target_revision"])
                # Reuse each published token once while the same range stays busy.
                if mode == "published":
                    floor = {
                        p["group_id"]: p["consistency"]["read_revision"] for p in proofs
                    }
                    query["consistency"] = {
                        "mode": "at_least",
                        "minimum_revision_token": page["revision_token"],
                    }
                else:
                    query["consistency"] = {"mode": "published"}
                hits = page["hits"]["hits"]
                assert len(hits) == 97
                [version] = {hit["_source"]["batch"] for hit in hits}
                expected = {f"r{i}" for i in range(version % 2, 194, 2)}
                assert {hit["_id"] for hit in hits} == expected
                for hit in hits:
                    assert hit["_source"]["source_id"] == "team"
                    [match] = hit["hierarchy"]["matches"]
                    assert match["_id"] == hit["_id"]
                    assert match["_source"]["content"]["text"] == (
                        f"scopeprobe version {version} key {hit['_id'][1:]}"
                    )
        finally:
            stop.set()
            writer.result()


@pytest.mark.parametrize("num_shards", [1, 2])
def test_nested_indexed_bound_limits_original_value_reads(stateful_api, num_shards):
    name = f"nested_bounds_{time.time_ns()}"
    schema = {
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "additionalProperties": True,
                    "properties": {
                        "certificate": {"type": "string", "x-antfly-types": ["keyword"]}
                    },
                }
            }
        },
    }
    finish_create_table(
        stateful_api,
        name,
        stateful_api.s.post(
            f"{stateful_api.url}/tables/{name}",
            json={"num_shards": num_shards, "schema": schema},
            timeout=30,
        ),
    )
    stateful_api.batch_write(
        name,
        inserts={
            str(i): {
                "text": "needle" if i == 29 else "other",
                "kind": "doc",
                "certificate": "selected" if i == 29 else "other",
            }
            for i in range(30)
        },
        sync_level="full_index",
    )
    metadata = {"equals": "doc", "field": "kind"}
    indexed = {"term": "selected", "field": "certificate"}
    # Retained shards can reuse verified predicates across requests, even
    # when their order or nesting changes. Use a fresh substring in each
    # case so the profile must account for a real original-value read.
    for nested, terms in ((False, ("needle", "need")), (True, ("eedle", "eedl"))):
        for reverse, term in zip((False, True), terms, strict=True):
            content = {"contains": term, "field": "text"}
            inner = {"conjuncts": [content, {"conjuncts": [indexed]}]}
            parts = [metadata, inner] if nested else [metadata, content, indexed]
            request = {
                "query": {"conjuncts": parts[::-1] if reverse else parts},
                "fields": [],
                "limit": 10,
                "profile": True,
                "order_by": [{"field": "_id"}],
                "execution": {
                    "value_verification": {"allow_scan": True, "max_documents": 2}
                },
            }
            result = stateful_api.query_table(name, request)["responses"][0]
            assert result["status"] == 200, result
            assert [hit["_id"] for hit in result["hits"]["hits"]] == ["29"], result
            assert result["profile"]["value_verification"]["documents"] == 1, result


@pytest.mark.parametrize("num_shards", [1, 3])
def test_reachable_membership_predicate(stateful_api, num_shards):
    # One shard resolves `reachable` locally; on three shards the edges live
    # with their source documents on different shards, so the coordinator
    # resolves the traversal before fanout.
    name = f"reachable_membership_{num_shards}_{time.time_ns()}"
    stateful_api.create_table(name, num_shards=num_shards)
    stateful_api.post(
        f"/tables/{name}/indexes/cites", {"name": "cites", "type": "graph"}
    )
    stateful_api.batch_write(
        name,
        inserts={
            "a": {"name": "a", "_edges": {"cites": {"cites": [{"target": "b"}]}}},
            "b": {"name": "b", "_edges": {"cites": {"cites": [{"target": "c"}]}}},
            "c": {"name": "c"},
            "d": {"name": "d"},
        },
        sync_level="full_index",
    )

    def reachable_ids(spec):
        request = {
            "fields": [],
            "limit": 10,
            "order_by": [{"field": "_id"}],
            "query": {"bool": {"filter": [{"reachable": spec}]}},
        }
        result = stateful_api.query_table(name, request)["responses"][0]
        assert result["status"] == 200, result
        return {hit["_id"] for hit in result["hits"]["hits"]}

    assert reachable_ids(
        {
            "index": "cites",
            "start": {"keys": ["a"]},
            "edge_types": ["cites"],
            "max_depth": 1,
        }
    ) == {"b"}
    assert reachable_ids(
        {
            "index": "cites",
            "start": {"keys": ["a"]},
            "edge_types": ["cites"],
            "max_depth": 2,
        }
    ) == {"b", "c"}
    assert reachable_ids(
        {
            "index": "cites",
            "start": {"keys": ["a"]},
            "edge_types": ["cites"],
            "max_depth": 1,
            "include_start": True,
        }
    ) == {"a", "b"}
    assert reachable_ids(
        {
            "index": "cites",
            "start": {"keys": ["c"]},
            "direction": "in",
            "max_depth": 2,
        }
    ) == {"a", "b"}
    assert (
        reachable_ids(
            {
                "index": "cites",
                "start": {"keys": ["d"]},
                "edge_types": ["cites"],
                "max_depth": 2,
            }
        )
        == set()
    )


@pytest.mark.parametrize("num_shards", [1, 3])
def test_similar_membership_predicate(stateful_api, num_shards):
    name = f"similar_membership_{num_shards}_{time.time_ns()}"
    stateful_api.create_table(name, num_shards=num_shards)
    stateful_api.post(
        f"/tables/{name}/indexes/emb",
        {
            "name": "emb",
            "type": "embeddings",
            "external": True,
            "dimension": 2,
            "distance_metric": "l2_squared",
        },
    )
    stateful_api.batch_write(
        name,
        inserts={
            "a": {"name": "a", "_embeddings": {"emb": [1.0, 0.0]}},
            "b": {"name": "b", "_embeddings": {"emb": [1.0, 0.1]}},
            "c": {"name": "c", "_embeddings": {"emb": [1.0, 0.0]}},
            "d": {"name": "d", "_embeddings": {"emb": [5.0, 5.0]}},
        },
        sync_level="full_index",
    )

    def similar_ids(spec):
        request = {
            "fields": [],
            "limit": 10,
            "order_by": [{"field": "_id"}],
            "query": {"bool": {"filter": [{"similar": spec}]}},
        }

        # A new multi-shard dense index answers 503 index_rebuilding until
        # every shard has built it; that response is retryable.
        def attempt():
            response = stateful_api._request("POST", f"/tables/{name}/query", request)
            if response.status_code == 503 and response.json().get("retryable"):
                return None
            response.raise_for_status()
            return response.json()["responses"][0]

        result = wait_until(attempt, timeout_s=60, interval_s=0.25)
        assert result is not None and result["status"] == 200, result
        return {hit["_id"] for hit in result["hits"]["hits"]}

    assert similar_ids(
        {"index": "emb", "vector": [1.0, 0.0], "max_distance": 0.05}
    ) == {"a", "b", "c"}
    assert similar_ids(
        {"index": "emb", "vector": [1.0, 0.0], "max_distance": 0.005}
    ) == {"a", "c"}
    assert (
        similar_ids({"index": "emb", "vector": [100.0, 100.0], "max_distance": 0.0001})
        == set()
    )

    # A declared, vector-only index has no query embedder. The public
    # planner distinguishes that dependency from a missing catalog entry.
    for index, status, code in (
        ("emb", 422, "embedding_index_not_found"),
        ("absent", 404, "index_not_found"),
    ):
        spec = {"index": index, "text": "irrelevant", "max_distance": 0.5}
        response = stateful_api._request(
            "POST",
            f"/tables/{name}/query",
            {
                "fields": [],
                "limit": 10,
                "query": {"bool": {"filter": [{"similar": spec}]}},
            },
        )
        assert response.status_code == status, response.text
        error = response.json()
        assert error["code"] == code, error
        assert error["retryable"] is False, error
        if status == 404:
            assert error["index"] == index, error
