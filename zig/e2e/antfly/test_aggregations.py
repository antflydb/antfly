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

"""Exact aggregation results while unrelated documents are inserted (issue #788)."""

import math
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
from conftest import StatefulAntflyServer, finish_create_table
from helpers import independent_batch, read_during_write, wait_until
from test_hourly_statement import (
    confirm_batch,
    enroll_local_owner,
    hourly_config,
    hourly_fields,
    shard_proof_error,
    statement_read_time,
)


def _check_age_aggregation(payload, kind):
    responses = payload["responses"]
    assert len(responses) == 1, payload
    response = responses[0]
    assert response.get("status", 200) == 200, payload
    assert response["hits"]["hits"] == [], payload
    age = response["aggregations"]["age"]
    if kind == "terms":
        buckets = age["buckets"]
        assert len(buckets) == 73, payload
        # 11,000 = 73 * 150 + 50: the extra occurrence ends at age 67.
        assert {int(b["key"]): b["doc_count"] for b in buckets} == {
            age: 151 if age <= 67 else 150 for age in range(18, 91)
        }, payload
    else:
        for field, expected in {
            "count": 11000,
            "min": 18,
            "max": 90,
            "sum": 593425,
        }.items():
            assert age[field] == expected, payload
        assert age["avg"] == pytest.approx(593425 / 11000), payload


def test_aggregations_remain_exact_during_concurrent_inserts(stateful_api):
    name = f"aggregation_concurrency_{time.time_ns()}"
    stateful_api.create_table(name, num_shards=1)
    for start in range(0, 11000, 100):
        result = stateful_api.batch_write(
            name,
            inserts={
                f"User:{i}:": {"id": i, "node_type": "User", "age": 18 + i % 73}
                for i in range(start, start + 100)
            },
            sync_level="full_index" if start == 10900 else "write",
        )
        assert result["inserted"] == 100, result

    def phase(trial, writers):
        barrier = threading.Barrier(10 + writers)

        def worker(index):
            # The fixture serializes its shared session. Each worker needs its
            # own connection to actually overlap reads and writes.
            with requests.Session() as session:
                session.headers.update(stateful_api.s.headers)
                session.auth = stateful_api.s.auth
                session.cookies.update(stateful_api.s.cookies)
                completed = 0
                try:
                    # Exercise both aggregation kinds per reader in every
                    # phase. A five-second loop made correctness depend on
                    # shared-runner throughput and could execute only one kind.
                    # Release readers and writers together in each round.
                    for _ in range(2):
                        barrier.wait(timeout=45)
                        if index < 10:
                            kind = "terms" if (index + completed) % 2 == 0 else "stats"
                            aggregation = {"type": kind, "field": "age"}
                            if kind == "terms":
                                aggregation["size"] = 256
                            route = "query"
                            body = {"aggregations": {"age": aggregation}, "limit": 0}
                        else:
                            key = f"new-{trial}-{index}-{completed}"
                            route = "batch"
                            body = {
                                "inserts": {
                                    key: {
                                        "id": key,
                                        "node_type": "NewDocument",
                                        "counter": completed,
                                    }
                                },
                                "sync_level": "write",
                            }
                        response = session.post(
                            f"{stateful_api.url}/tables/{name}/{route}",
                            json=body,
                            # Match PublicApi's ordinary request timeout;
                            # this is a deadlock bound, not a latency assertion.
                            timeout=30,
                        )
                        expected_statuses = (200,) if index < 10 else (200, 201)
                        assert response.status_code in expected_statuses, (
                            trial,
                            index,
                            route,
                            response.status_code,
                            response.text,
                        )
                        payload = response.json()
                        if index < 10:
                            _check_age_aggregation(payload, kind)
                        else:
                            assert payload["inserted"] == 1, payload
                        completed += 1
                    return completed
                except BaseException:
                    barrier.abort()
                    raise

        with ThreadPoolExecutor(max_workers=10 + writers) as pool:
            futures = [pool.submit(worker, index) for index in range(10 + writers)]
            errors = [
                repr(error)
                for future in futures
                if (error := future.exception()) is not None
            ]
        assert not errors, f"trial={trial}: {errors}\n{stateful_api.debug_logs()}"
        results = [future.result() for future in futures]
        print(
            f"aggregation trial={trial}: readers={results[:10]} writers={results[10:]}"
        )

    phase("read-only", 0)
    for trial in range(3):
        phase(trial, 2)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("num_shards", [1, 3])
def test_aggregation_pages_cover_all_matches(stateful_api, num_shards):
    name = f"aggregation_pages_{num_shards}_{time.time_ns()}"
    stateful_api.create_table(name, num_shards=num_shards)
    stateful_api.batch_write(
        name,
        inserts={f"doc-{age}": {"age": age} for age in (18, 20, 22, 24)},
        sync_level="full_index",
    )
    for limit in (0, 1):
        for kind in ("stats", "terms"):
            response = stateful_api.query_table(
                name,
                {
                    "limit": limit,
                    "aggregations": {"age": {"type": kind, "field": "age"}},
                },
            )["responses"][0]
            assert response["status"] == 200, response
            assert len(response["hits"]["hits"]) == limit, response
            age = response["aggregations"]["age"]
            if kind == "stats":
                assert age["count"] == 4 and age["sum"] == 84, response
            else:
                assert {int(b["key"]): b["doc_count"] for b in age["buckets"]} == {
                    value: 1 for value in (18, 20, 22, 24)
                }, response


@pytest.mark.e2e_resource("antfly_process")
def test_aggregation_full_result_budget(monkeypatch, request):
    if os.environ.get("ANTFLY_STATEFUL_URL"):
        pytest.skip("Changing the server budget requires a locally started process")
    monkeypatch.setenv("ANTFLY_AGGREGATION_FULL_RESULT_BUDGET", "1")
    api = request.getfixturevalue("stateful_api")
    name = f"aggregation_budget_{time.time_ns()}"
    api.create_table(name, num_shards=1)
    result = api.batch_write(name, inserts={"a": {"age": 18}}, sync_level="full_index")
    assert result["inserted"] == 1, result
    queries = [
        {"aggregations": {"age": {"type": kind, "field": "age"}}, "limit": 0}
        for kind in ("terms", "stats")
    ]
    for query in queries:
        response = api.query_table(name, query)["responses"][0]
        assert response["status"] == 200, response
        age = response["aggregations"]["age"]
        if query["aggregations"]["age"]["type"] == "terms":
            assert [(int(b["key"]), b["doc_count"]) for b in age["buckets"]] == [
                (18, 1)
            ]
        else:
            assert age["count"] == 1 and age["sum"] == 18, response

    result = api.batch_write(name, inserts={"b": {"age": 20}}, sync_level="full_index")
    assert result["inserted"] == 1, result
    for query in queries:
        with pytest.raises(requests.HTTPError) as failure:
            api.query_table(name, query)
        response = failure.value.response
        assert response.status_code == 422, response.text
        assert response.json()["error"] == "query_candidate_budget_exceeded", (
            response.text
        )


# Hybrid aggregation domain.
#
# A full-text query has a matching set; a vector query only has the ranked
# window the caller asked for. Aggregations over a hybrid query therefore count
# every text match plus each vector index's global top window. The corpus below
# makes that domain differ from every wrong answer: the whole index, the page,
# the text matches alone, and a per-shard union of vector windows.

_DOMAIN_DOCS = 3000
_DOMAIN_LIMIT = 10
_DOMAIN_NEAR = 24
_QUERY_A = [1.0, 0.0, 0.0]
_QUERY_B = [0.0, 1.0, 0.0]
_NEAR_A = [i * (_DOMAIN_DOCS // _DOMAIN_NEAR) + 7 for i in range(_DOMAIN_NEAR)]
_NEAR_B = [i * (_DOMAIN_DOCS // _DOMAIN_NEAR) + 131 for i in range(_DOMAIN_NEAR)]
_TEXT_IDS = set(range(1000, 1037)) | {_NEAR_A[0], _NEAR_A[1], _NEAR_B[3]}


def _unit(vector):
    norm = math.sqrt(sum(x * x for x in vector))
    return [x / norm for x in vector]


def _domain_key(i):
    return f"doc:{i:05d}"


def _domain_vectors(i):
    # Far vectors sit in the negative octant: similarity <= 0 to both queries.
    va = _unit([-0.3 - (i % 17) * 0.01, -0.3 - (i % 13) * 0.01, 1.0])
    vb = _unit([-0.3 - ((i + 5) % 17) * 0.01, -0.3 - ((i + 5) % 13) * 0.01, 1.0])
    if i in _NEAR_A:
        angle = 0.02 * (_NEAR_A.index(i) + 1)  # strictly graded ranks
        va = [math.cos(angle), 0.0, math.sin(angle)]
    if i in _NEAR_B:
        angle = 0.02 * (_NEAR_B.index(i) + 1)
        vb = [0.0, math.cos(angle), math.sin(angle)]
    return va, vb


def _domain_top(pick, query, n, predicate=lambda _i: True):
    scored = sorted(
        (-sum(x * y for x, y in zip(_domain_vectors(i)[pick], query)), _domain_key(i))
        for i in range(_DOMAIN_DOCS)
        if predicate(i)
    )
    return [key for _, key in scored[:n]]


def _spread_key(i):
    return f"{('0', 'm', '愛')[i % 3]}:{i:05d}"


def _create_domain_table(api, name, num_shards, key_for=_domain_key):
    schema = {
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "body": {"type": "string", "x-antfly-types": ["text"]},
                        "key": {"type": "string", "x-antfly-types": ["keyword"]},
                        "status": {"type": "string", "x-antfly-types": ["keyword"]},
                        "price": {"type": "number"},
                    },
                }
            }
        },
    }
    response = api._request(
        "POST", f"/tables/{name}", {"num_shards": num_shards, "schema": schema}
    )
    finish_create_table(api, name, response)
    for index in ("va", "vb"):
        api.post(
            f"/tables/{name}/indexes/{index}",
            {"name": index, "type": "embeddings", "external": True, "dimension": 3},
        )
    for start in range(0, _DOMAIN_DOCS, 500):
        inserts = {}
        for i in range(start, min(start + 500, _DOMAIN_DOCS)):
            va, vb = _domain_vectors(i)
            inserts[key_for(i)] = {
                "body": (
                    ("needle " if i in _TEXT_IDS else "")
                    + ("boundary " if i < 100 else "")
                    + "filler words here"
                ),
                "key": key_for(i),
                "price": i,
                "status": "active" if i % 2 == 0 else "inactive",
                "_embeddings": {"va": va, "vb": vb},
            }
        result = api.batch_write(name, inserts=inserts, sync_level="full_index")
        assert result["inserted"] == len(inserts), result

    def indexes_ready():
        statuses = {
            index["config"]["name"]: index.get("status", {})
            for index in api.get(f"/tables/{name}/indexes")
        }
        return all(
            statuses.get(index, {}).get("total_indexed", 0) >= _DOMAIN_DOCS
            for index in ("va", "vb")
        )

    assert wait_until(indexes_ready, timeout_s=120.0, interval_s=0.5)


def _domain_query(api, name, shape, aggregations=None):
    payload = dict(shape, limit=_DOMAIN_LIMIT, fields=["key"])
    if aggregations is not None:
        payload["aggregations"] = aggregations
    response = api.query_table(name, payload)["responses"][0]
    assert response.get("status", 200) == 200, response
    return response


_DOMAIN_TERMS = {"keys": {"type": "terms", "field": "key", "size": 5000}}
_DOMAIN_MERGE = {"strategy": "rrf", "rank_constant": 60}


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("num_shards", [1, 3])
def test_hybrid_aggregation_domain(stateful_api, num_shards):
    name = f"aggregation_domain_{num_shards}_{time.time_ns()}"
    _create_domain_table(stateful_api, name, num_shards)
    top_a = _domain_top(0, _QUERY_A, _DOMAIN_LIMIT)
    top_b = _domain_top(1, _QUERY_B, _DOMAIN_LIMIT)
    active_a = _domain_top(0, _QUERY_A, _DOMAIN_LIMIT, lambda i: i % 2 == 0)
    active_b = _domain_top(1, _QUERY_B, _DOMAIN_LIMIT, lambda i: i % 2 == 0)
    text_keys = {_domain_key(i) for i in _TEXT_IDS}

    # The fixture itself: single-index retrieval matches brute force.
    for index, query, want in (("va", _QUERY_A, top_a), ("vb", _QUERY_B, top_b)):
        single = _domain_query(
            stateful_api, name, {"embeddings": {index: query}, "indexes": [index]}
        )
        assert [hit["_id"] for hit in single["hits"]["hits"]] == want, single

    shapes = {
        "hybrid": (
            {
                "full_text_search": {"match": "needle", "field": "body"},
                "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
                "indexes": ["va", "vb"],
                "merge_config": _DOMAIN_MERGE,
            },
            text_keys | set(top_a) | set(top_b),
        ),
        "semantic": (
            {"embeddings": {"va": _QUERY_A}, "indexes": ["va"]},
            set(top_a),
        ),
        "semantic_multi": (
            {
                "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
                "indexes": ["va", "vb"],
                "merge_config": _DOMAIN_MERGE,
            },
            set(top_a) | set(top_b),
        ),
        "semantic_multi_default": (
            {"embeddings": {"va": _QUERY_A, "vb": _QUERY_B}, "indexes": ["va", "vb"]},
            set(top_a) | set(top_b),
        ),
        "semantic_multi_filtered": (
            {
                "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
                "indexes": ["va", "vb"],
                "merge_config": _DOMAIN_MERGE,
                "filter_query": {"term": {"path": "/status", "value": "active"}},
            },
            set(active_a) | set(active_b),
        ),
        "keyword": (
            {"full_text_search": {"match": "needle", "field": "body"}},
            text_keys,
        ),
        "explicit_match_all": (
            {
                "full_text_search": {"match_all": {}},
                "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
                "indexes": ["va", "vb"],
                "merge_config": _DOMAIN_MERGE,
            },
            {_domain_key(i) for i in range(_DOMAIN_DOCS)},
        ),
    }
    for label, (shape, expected) in shapes.items():
        page = _domain_query(stateful_api, name, shape)
        counted = _domain_query(stateful_api, name, shape, _DOMAIN_TERMS)
        if label != "keyword" and num_shards > 1:
            for result in (page, counted):
                observations = result.get("shard_reads") or []
                assert len(observations) == num_shards, (label, observations)
                assert len({s["group_id"] for s in observations}) == num_shards
                for shard in observations:
                    read = shard["consistency"]
                    fresh = shard["freshness"]
                    assert read["mode"] == "published"
                    assert read["read_revision"] <= fresh["target_revision"]
                    assert fresh["caught_up"] == (
                        read["read_revision"] == fresh["target_revision"]
                    )
        assert {hit["_id"] for hit in page["hits"]["hits"]} <= expected, label
        keys = {bucket["key"] for bucket in counted["aggregations"]["keys"]["buckets"]}
        assert keys == expected, (label, sorted(keys ^ expected)[:20])
        assert all(
            bucket["doc_count"] == 1
            for bucket in counted["aggregations"]["keys"]["buckets"]
        ), label
        # Aggregations never change the ranked page.
        assert [hit["_id"] for hit in counted["hits"]["hits"]] == [
            hit["_id"] for hit in page["hits"]["hits"]
        ], label


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("named", [False, True])
def test_hybrid_statement_versions(stateful_api, named):
    """Three owner ranges must agree on the batch in both buckets and hits."""
    api = stateful_api
    name = f"hybrid_versions_{time.time_ns()}"
    table = f"/tables/{name}"
    schema = {
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "body": {"type": "string", "x-antfly-types": ["text"]},
                        "epoch": {"type": "string", "x-antfly-types": ["keyword"]},
                    },
                }
            }
        },
    }
    finish_create_table(
        api, name, api._request("POST", table, {"num_shards": 3, "schema": schema})
    )
    api.post(
        f"{table}/indexes/va",
        {"name": "va", "type": "embeddings", "external": True, "dimension": 3},
    )
    prefixes = ("0", "m", "愛")
    size = 60

    def write(epoch, barrier=None):
        docs = {
            f"{prefixes[i % 3]}:{i}": {
                "body": f"needle version {epoch}",
                "epoch": str(epoch),
                "_embeddings": {"va": _domain_vectors(i)[0]},
            }
            for i in range(size)
        }
        return independent_batch(api, name, docs, barrier)

    def read():
        payload = {
            "full_text_search": {"match": "needle", "field": "body"},
            "embeddings": {"va": _QUERY_A},
            "indexes": ["va"],
            "merge_config": _DOMAIN_MERGE,
            "fields": ["body"],
            "limit": 5,
            "aggregations": {"versions": {"type": "terms", "field": "epoch"}},
        }
        if named:
            payload = {
                "retrievers": {
                    "text": {
                        "text": {
                            "query": {"match": {"field": "body", "text": "needle"}}
                        }
                    },
                    "a": {"semantic": {"index": "va", "vector": _QUERY_A}},
                },
                "fusion": {"method": "rrf"},
                "limit": 5,
                "fields": ["body"],
                "aggregations": {
                    label: {"type": "terms", "field": "epoch", "from": relation}
                    for label, relation in {
                        "versions": "$hits",
                        "vectors": "$retrievers.a",
                        "texts": "$retrievers.text",
                        "fused": "$fused",
                    }.items()
                },
            }
        result = api.query_table(name, payload)["responses"][0]
        assert result.get("status", 200) == 200, result
        shards = result.get("shard_reads", [])
        assert len(shards) == len({s["group_id"] for s in shards}) == 3
        buckets = result["aggregations"]["versions"]["buckets"]
        assert len(buckets) == 1 and buckets[0]["doc_count"] == (
            5 if named else size
        ), buckets
        if named:
            for label in ("texts", "vectors", "fused"):
                assert result["aggregations"][label]["buckets"] == buckets, result
        epoch = int(buckets[0]["key"])
        hits = result["hits"]["hits"]
        assert len(hits) == 5
        for hit in hits:
            assert hit["_source"] == {"body": f"needle version {epoch}"}, hit
        return epoch

    write(0)
    assert read() == 0
    overlaps = 0
    with ThreadPoolExecutor(max_workers=1) as pool:
        for epoch in range(1, 13):
            observed, overlap = read_during_write(pool, write, epoch, read)
            assert observed in (epoch - 1, epoch)
            overlaps += int(overlap)
            deadline = time.monotonic() + 15
            while (observed := read()) != epoch:
                assert observed == epoch - 1 and time.monotonic() < deadline, observed
                time.sleep(0.02)
    assert overlaps > 0, "reader and writer never overlapped"


@pytest.mark.e2e_resource("antfly_process")
def test_vector_aggregation_budget_counts_windows_not_index(monkeypatch, request):
    if os.environ.get("ANTFLY_STATEFUL_URL"):
        pytest.skip("Changing the server budget requires a locally started process")
    monkeypatch.setenv("ANTFLY_AGGREGATION_FULL_RESULT_BUDGET", "100")
    api = request.getfixturevalue("stateful_api")
    name = f"aggregation_vector_budget_{time.time_ns()}"
    _create_domain_table(api, name, 1)

    # Vector windows are the matching set, so a budget far below the index size
    # still admits them.
    semantic = _domain_query(
        api,
        name,
        {
            "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
            "indexes": ["va", "vb"],
            "merge_config": _DOMAIN_MERGE,
        },
        _DOMAIN_TERMS,
    )
    keys = {bucket["key"] for bucket in semantic["aggregations"]["keys"]["buckets"]}
    assert keys == set(_domain_top(0, _QUERY_A, _DOMAIN_LIMIT)) | set(
        _domain_top(1, _QUERY_B, _DOMAIN_LIMIT)
    )

    # The index is much larger than the budget, but only 40 documents match.
    # Block-Max scoring must prove this underfilled collection window exact.
    text_keys = {_domain_key(i) for i in _TEXT_IDS}
    keyword = _domain_query(
        api,
        name,
        {"full_text_search": {"match": "needle", "field": "body"}},
        _DOMAIN_TERMS,
    )
    assert {
        bucket["key"] for bucket in keyword["aggregations"]["keys"]["buckets"]
    } == text_keys
    # A complete Block-Max window that exactly fills the budget is still exact.
    boundary = _domain_query(
        api,
        name,
        {"full_text_search": {"match": "boundary", "field": "body"}},
        _DOMAIN_TERMS,
    )
    assert {
        bucket["key"] for bucket in boundary["aggregations"]["keys"]["buckets"]
    } == {_domain_key(i) for i in range(100)}
    hybrid = _domain_query(
        api,
        name,
        {
            "full_text_search": {"match": "needle", "field": "body"},
            "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
            "indexes": ["va", "vb"],
            "merge_config": _DOMAIN_MERGE,
        },
        _DOMAIN_TERMS,
    )
    assert {bucket["key"] for bucket in hybrid["aggregations"]["keys"]["buckets"]} == (
        text_keys | keys
    )

    # Text matches still count against the budget.
    with pytest.raises(requests.HTTPError) as failure:
        api.query_table(
            name,
            {
                "full_text_search": {"match": "filler", "field": "body"},
                "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
                "indexes": ["va", "vb"],
                "merge_config": _DOMAIN_MERGE,
                "limit": _DOMAIN_LIMIT,
                "aggregations": _DOMAIN_TERMS,
            },
        )
    assert failure.value.response.status_code == 422, failure.value.response.text
    assert (
        failure.value.response.json()["error"] == "query_candidate_budget_exceeded"
    ), failure.value.response.text


@pytest.mark.e2e_resource("antfly_process")
def test_multi_list_fusion_matches_one_shard(stateful_api):
    # Shards return their fused unions with per-list scores and the
    # coordinator fuses once, so ranks are those of one node holding every
    # document, not a merge of per-shard fusions.
    stamp = time.time_ns()
    one, three = f"fusion_one_{stamp}", f"fusion_three_{stamp}"
    _create_domain_table(stateful_api, one, 1, _spread_key)
    _create_domain_table(stateful_api, three, 3, _spread_key)

    # A single list has no rank transformation. Compare its original
    # scores with the one-owner plan, including the reduction path.
    single = {"embeddings": {"va": _QUERY_A}, "indexes": ["va"]}
    baseline = _domain_query(stateful_api, one, single)["hits"]["hits"]
    for reduction in (None, _DOMAIN_TERMS):
        result = _domain_query(stateful_api, three, single, reduction)
        assert len(result.get("shard_reads", [])) == 3
        actual = result["hits"]["hits"]
        assert [h["_id"] for h in actual] == [h["_id"] for h in baseline]
        assert [h["_score"] for h in actual] == pytest.approx(
            [h["_score"] for h in baseline]
        )

    def ids(name, shape):
        return [
            hit["_id"]
            for hit in _domain_query(stateful_api, name, shape)["hits"]["hits"]
        ]

    for shape in (
        {
            "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
            "indexes": ["va", "vb"],
            "merge_config": _DOMAIN_MERGE,
        },
        {"embeddings": {"va": _QUERY_A, "vb": _QUERY_B}, "indexes": ["va", "vb"]},
        {
            "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
            "indexes": ["va", "vb"],
            "merge_config": _DOMAIN_MERGE,
            "filter_query": {"term": {"path": "/status", "value": "active"}},
        },
    ):
        assert ids(three, shape) == ids(one, shape), shape

    hybrid = {
        "full_text_search": {"match": "needle", "field": "body"},
        "embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
        "indexes": ["va", "vb"],
        "merge_config": _DOMAIN_MERGE,
    }
    assert set(ids(three, hybrid)) == set(ids(one, hybrid))


def _bucket_keys(response, name):
    return {bucket["key"] for bucket in response["aggregations"][name]["buckets"]}


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("num_shards", [1, 3])
def test_aggregations_read_named_relations(stateful_api, num_shards):
    # `aggregations.<name>.from` reads one relation of the request: the
    # returned page, one retriever's list, the fused window, or every match.
    name = f"relation_aggs_{num_shards}_{time.time_ns()}"
    _create_domain_table(stateful_api, name, num_shards)
    top_a = _domain_top(0, _QUERY_A, _DOMAIN_LIMIT)
    top_b = _domain_top(1, _QUERY_B, _DOMAIN_LIMIT)
    terms = {"type": "terms", "field": "key", "size": 5000}
    response = stateful_api.query_table(
        name,
        {
            "retrievers": {
                "a": {"semantic": {"index": "va", "vector": _QUERY_A}},
                "b": {"semantic": {"index": "vb", "vector": _QUERY_B}},
            },
            "fusion": {"method": "rrf"},
            "aggregations": {
                "page": dict(terms, **{"from": "$hits"}),
                "list_a": dict(terms, **{"from": "$retrievers.a"}),
                "list_b": dict(terms, **{"from": "$retrievers.b"}),
                "fused": dict(terms, **{"from": "$fused"}),
                "statuses": {"type": "terms", "field": "status", "from": "$hits"},
            },
            "fields": ["key"],
            "limit": _DOMAIN_LIMIT,
        },
    )["responses"][0]
    assert response.get("status", 200) == 200, response
    page = [hit["_id"] for hit in response["hits"]["hits"]]
    assert len(response.get("shard_reads", [])) == num_shards, response
    assert len(page) == _DOMAIN_LIMIT
    assert _bucket_keys(response, "page") == set(page), response["aggregations"]
    assert _bucket_keys(response, "list_a") == set(top_a), response["aggregations"]
    assert _bucket_keys(response, "list_b") == set(top_b), response["aggregations"]
    assert _bucket_keys(response, "fused") == set(page), response["aggregations"]
    statuses = {
        bucket["key"]: bucket["doc_count"]
        for bucket in response["aggregations"]["statuses"]["buckets"]
    }
    assert sum(statuses.values()) == _DOMAIN_LIMIT, statuses
    ranged = stateful_api.query_table(
        name,
        {
            "query": {"match_all": {}},
            "limit": 2,
            "aggregations": {
                "range": {
                    "from": "$hits",
                    "type": "range",
                    "field": "price",
                    "ranges": [{"name": "page_range", "from": 0, "to": 1000}],
                },
            },
        },
    )["responses"][0]
    assert ranged.get("status", 200) == 200, ranged
    assert len(ranged.get("shard_reads", [])) == num_shards, ranged
    bucket = ranged["aggregations"]["range"]["buckets"][0]
    assert bucket["key"] == "page_range"
    assert bucket["from"] == 0
    assert bucket["to"] == 1000

    # A query filter narrows every relation; `$matches` is the default.
    filtered = stateful_api.query_table(
        name,
        {
            "query": {"term": {"path": "/status", "value": "active"}},
            "retrievers": {
                "text": {
                    "text": {"query": {"match": {"field": "body", "text": "needle"}}}
                }
            },
            "aggregations": {
                "all": {"type": "terms", "field": "status"},
                "page": {"type": "terms", "field": "status", "from": "$hits"},
            },
            "fields": ["key"],
            "limit": 3,
        },
    )["responses"][0]
    assert filtered.get("status", 200) == 200, filtered
    assert len(filtered.get("shard_reads", [])) == num_shards, filtered
    expected = sum(i % 2 == 0 for i in _TEXT_IDS)
    assert filtered["aggregations"]["all"]["buckets"][0]["doc_count"] == expected
    assert filtered["hits"]["total"] == {"value": expected, "relation": "exact"}
    assert _bucket_keys(filtered, "all") == {"active"}
    page_counts = filtered["aggregations"]["page"]["buckets"]
    assert page_counts == [{"key": "active", "doc_count": 3}], page_counts


@pytest.mark.e2e_resource("antfly_process")
def test_highlighted_and_text_filtered_fusion_matches_one_shard(stateful_api):
    # Highlighting and text filters no longer fall back to per-shard fusion.
    stamp = time.time_ns()
    one, three = f"hl_one_{stamp}", f"hl_three_{stamp}"
    _create_domain_table(stateful_api, one, 1, _spread_key)
    _create_domain_table(stateful_api, three, 3, _spread_key)
    body = {
        "retrievers": {
            "text": {"text": {"query": {"match": {"field": "body", "text": "needle"}}}},
            "a": {"semantic": {"index": "va", "vector": _QUERY_A}},
        },
        "fusion": {"method": "rrf"},
        "highlight": {"fields": ["body"]},
        "fields": ["key"],
        "limit": _DOMAIN_LIMIT,
    }

    def run(name):
        response = stateful_api.query_table(name, body)["responses"][0]
        assert response.get("status", 200) == 200, response
        return response["hits"]["hits"]

    single, sharded = run(one), run(three)
    assert [h["_id"] for h in sharded] == [h["_id"] for h in single]
    for hit in sharded:
        if int(hit["_id"].split(":")[1]) in _TEXT_IDS:
            assert hit.get("_highlights", {}).get("body"), hit


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("num_shards", [1, 3])
def test_relation_aggregations_preserve_a_single_retriever_page(
    stateful_api, num_shards
):
    name = f"relation_single_{num_shards}_{time.time_ns()}"
    _create_domain_table(stateful_api, name, num_shards)
    query = {
        "retrievers": {
            "text": {"text": {"query": {"match": {"field": "body", "text": "needle"}}}}
        },
        "fields": ["key"],
        "offset": 1,
        "limit": 2,
    }

    def run(body):
        response = stateful_api.query_table(name, body)["responses"][0]
        assert response.get("status", 200) == 200, response
        return response

    baseline = run(query)
    observed = run(
        dict(
            query,
            aggregations={
                key: {"type": "terms", "field": "key", "from": relation}
                for key, relation in {
                    "list": "$retrievers.text",
                    "fused": "$fused",
                    "candidates": "$candidates",
                    "page": "$hits",
                }.items()
            },
        )
    )

    assert len(observed.get("shard_reads", [])) == num_shards, observed
    assert observed["hits"] == baseline["hits"]
    page = {hit["_id"] for hit in baseline["hits"]["hits"]}
    first_three = {
        hit["_id"] for hit in run(dict(query, offset=0, limit=3))["hits"]["hits"]
    }
    assert _bucket_keys(observed, "page") == page
    for name in ("list", "fused", "candidates"):
        assert _bucket_keys(observed, name) == first_three


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("shards", [1, 3])
def test_distributed_minimum_revisions(stateful_api, shards):
    """Reuse one opaque bound across ranking, hybrid and aggregate requests."""
    api = stateful_api
    name = f"minimum_{time.time_ns()}"
    isolated_raft = (
        isinstance(api._server, StatefulAntflyServer)
        and api._server.metadata_auth_enabled
    )
    if isolated_raft:
        enroll_local_owner(api)
    _create_domain_table(api, name, shards, _spread_key)
    timeline = api.get_table(name).get("statement_ready") is True
    if isolated_raft:
        assert timeline, "replicated CREATE did not activate its statement timeline"
    issued_times = {}
    search = {
        "full_text_search": {"match": "needle", "field": "body"},
        "fields": ["key"],
        "limit": 5,
    }

    def read(body, floors=None, timeout_ms=5000):
        data = dict(body, timeout_ms=timeout_ms)
        if timeline:
            data["profile"] = True
        if floors is not None:
            data["consistency"] = {
                "mode": "at_least",
                "minimum_revision_token": floors,
            }
        response = api.s.post(f"{api.url}/tables/{name}/query", json=data, timeout=12)
        if not response.ok:
            return response.status_code, {"error": response.text[:512]}
        result = response.json()
        result = result.get("responses", [result])[0]
        status = result.get("status", response.status_code)
        if timeline and status == 200:
            mode = "published" if floors is None else "at_least"
            instant = statement_read_time(
                result, shards, mode, minimum=issued_times.get(floors, 0)
            )
            assert issued_times.setdefault(result["revision_token"], instant) == instant
        return status, result

    def revisions(result, mode):
        proofs = result.get("shard_reads", [])
        if shards == 1 and not timeline:
            assert not proofs and result["consistency"]["mode"] == mode, result
            return {0: result["consistency"]["read_revision"]}
        assert len(proofs) == shards, result
        assert all(p["consistency"]["mode"] == mode for p in proofs), result
        return {p["group_id"]: p["consistency"]["read_revision"] for p in proofs}

    status, baseline = read(search)
    assert status == 200, baseline
    current = revisions(baseline, "published")
    floors = baseline["revision_token"]
    assert isinstance(floors, str) and floors
    for invalid in ("", floors[:-1], "bad" + floors):
        status, error = read(search, invalid)
        assert status in (400, 422), error
        assert "hits" not in error

    status, exact = read(search, floors)
    assert status == 200 and exact["hits"] == baseline["hits"], exact
    assert revisions(exact, "at_least") == current
    rows = {
        _spread_key(i): {
            "key": _spread_key(i),
            "body": "needle updated",
            "status": "active",
            "_embeddings": {"va": _QUERY_A, "vb": _QUERY_B},
        }
        for i in range(3)
    }
    independent_batch(api, name, rows)
    status, resumed = read(search, floors)
    assert status == 200, resumed
    future = resumed["revision_token"]
    observed = revisions(resumed, "at_least")
    # The routing split can leave a group empty. Require progress on
    # every populated range and a valid proof for the untouched one.
    assert sum(rev > 0 for rev in current.values()) >= min(2, shards)
    assert all(observed[group] >= rev + int(rev > 0) for group, rev in current.items())
    assert resumed["hits"]["total"]["value"] == len(_TEXT_IDS) + 3
    hybrid = dict(
        search, embeddings={"va": _QUERY_A}, indexes=["va"], merge_config=_DOMAIN_MERGE
    )
    status, fused = read(hybrid, future)
    assert status == 200 and revisions(fused, "at_least") == observed, fused
    if timeline:
        # The same profile that proves the statement time must describe
        # the vector votes on this page, even when several shards voted.
        profile = fused["profile"]["dense_indexes"]["va"]
        votes = sum(
            "va" in (hit.get("_index_scores") or {}) for hit in fused["hits"]["hits"]
        )
        assert 0 < votes == profile["page_hits"]
    aggregate = dict(
        search,
        limit=0,
        fields=[],
        aggregations={"states": {"type": "terms", "field": "status"}},
    )
    # Implicit and explicit reads cross the same local storage ABI as
    # normal search. A legacy reduction can return correct counts while
    # silently discarding the revision that established their visibility.
    for options in ({}, {"consistency": {"mode": "published"}}):
        status, page = read(dict(aggregate, **options))
        assert status == 200 and revisions(page, "published") == observed, page
        # Idle closures may advance logical time without changing any
        # physical versions. Standalone tokens must remain byte-identical.
        if timeline:
            assert issued_times[page["revision_token"]] >= issued_times[future]
        else:
            assert page["revision_token"] == future
    status, reduced = read(aggregate, future)
    assert status == 200 and revisions(reduced, "at_least") == observed, reduced
    assert (
        sum(b["doc_count"] for b in reduced["aggregations"]["states"]["buckets"])
        == len(_TEXT_IDS) + 3
    )

    # Two identically named children operate on the exact same foreground.
    # The second background is restricted to matching documents. Superseded
    # versions of rows 0..2 no longer contribute to either count.
    def nested(background):
        child = {"type": "significant_terms", "field": "body"}
        if background:
            child["background_filter"] = {"match": {"body": "needle"}}
        return {
            "type": "terms",
            "field": "status",
            "sub_aggregations": {"sig": child},
        }

    grouped = dict(
        aggregate, aggregations={"all": nested(False), "subset": nested(True)}
    )
    status, counts = read(grouped, future)
    assert status == 200 and revisions(counts, "at_least") == observed, counts
    for key, expected in (("all", _DOMAIN_DOCS - 3), ("subset", len(_TEXT_IDS))):
        parents = counts["aggregations"][key]["buckets"]
        assert len(parents) == 2, counts
        for parent in parents:
            buckets = parent["sub_aggregations"]["sig"]["buckets"]
            frequencies = {item["key"]: item["bg_count"] for item in buckets}
            assert frequencies["filler"] == expected, counts

    # Equal names, cardinalities and revision counters must not make an old
    # floor usable after a new physical incarnation replaces the table.
    if api.supports_restart:
        assert floors.startswith("rev3_" if timeline else "rev2_")
        if shards == 1:
            api.restart_server()
            status, reopened = read(search, future)
            assert status == 200 and revisions(reopened, "at_least") == observed, (
                reopened
            )
            if not timeline:
                assert reopened["revision_token"] == future, reopened
        api.delete_table(name)
        _create_domain_table(api, name, shards, _spread_key)
        status, replacement = read(search)
        assert status == 200, replacement
        assert replacement["revision_token"] != floors
        for shape in (search, hybrid, aggregate):
            status, rejected = read(shape, floors)
            assert status in (400, 422), rejected
            assert not {"hits", "shard_reads", "aggregations"} & rejected.keys()
            status, accepted = read(shape, replacement["revision_token"])
            assert status == 200, accepted


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("shards", [1, 3])
def test_grouped_hourly_statement(stateful_api, shards):
    """Rank the merged series and count every matching row at one revision."""
    api = stateful_api
    isolated_raft = (
        isinstance(api._server, StatefulAntflyServer)
        and api._server.metadata_auth_enabled
    )
    if isolated_raft:
        enroll_local_owner(api)
    name = f"grouped_hourly_{shards}_{time.time_ns()}"
    config, recipe = hourly_config(shards, "indexed")
    properties = config["schema"]["document_schemas"]["trip"]["schema"]["properties"]
    for field in ("device", "region"):
        properties[field] = {
            "type": "string",
            "x-antfly-field": {"type": "keyword", "sortable": True},
        }
    # The filtered total also covers a row with no device.
    count = recipe["aggregates"][0]
    config["indexes"]["counts"]["aggregates"] = [
        dict(count, name="devices", group_by=["device", "region"]),
        dict(count, name="regions", group_by=["region"]),
    ]
    finish_create_table(api, name, api._request("POST", f"/tables/{name}", config))
    timeline = api.get_table(name).get("statement_ready") is True
    if isolated_raft:
        assert timeline, "replicated CREATE did not activate its statement timeline"

    hours, _ = hourly_fields()
    bounds = {"start": hours[0], "end": hours[3]}
    query = {
        "limit": 0,
        "count": True,
        "profile": True,
        "query": {
            "bool": {
                "filter": [
                    dict(bounds, field="at", inclusive_start=True, inclusive_end=False),
                    {"field": "region", "equals": "west"},
                ]
            }
        },
        "aggregations": {
            "series": {
                "type": "terms",
                "fields": ["device"],
                "exclude_null": True,
                "size": 1,
                "sub_aggregations": {
                    "points": {
                        "type": "date_histogram",
                        "field": "at",
                        "calendar_interval": "hour",
                        "date_bounds": bounds,
                        "min_doc_count": 0,
                    }
                },
            }
        },
    }
    token = None
    instant = 0

    def read(scan):
        nonlocal token, instant
        mode = "published" if token is None else "at_least"
        body = dict(query, consistency={"mode": mode})
        if token is not None:
            body["consistency"]["minimum_revision_token"] = token
        if scan:
            # Every match is already west. An exclusion forces the row scan.
            body["exclusion_query"] = {"term": {"path": "/region", "value": "east"}}
        payload = api.query_table(name, body)
        result = payload.get("responses", [payload])[0]
        assert result.get("status", 200) == 200 and not result.get("error"), payload
        route = result["profile"]["aggregation_execution"]
        if scan:
            assert route == "scan" or route.startswith("scan_"), result
        else:
            assert route == "materialized_temporal", result
        token = result["revision_token"]
        assert isinstance(token, str) and token
        if timeline:
            instant = statement_read_time(result, shards, mode, minimum=instant)
        if shards == 1 and not timeline:
            assert result["consistency"]["mode"] == mode, result
            revisions = {0: result["consistency"]["read_revision"]}
        else:
            proofs = result["shard_reads"]
            assert shard_proof_error(proofs, shards, mode, quiet=True) is None, result
            revisions = {
                p["group_id"]: p["consistency"]["read_revision"] for p in proofs
            }
        return result, revisions

    def compare(total, winner, counts):
        indexed, revisions = read(scan=False)
        exact, observed = read(scan=True)
        assert observed == revisions
        assert indexed["aggregations"] == exact["aggregations"]
        for result in (indexed, exact):
            hits = result["hits"]
            assert not hits.get("hits")
            assert (
                hits["total"]["relation"] == "exact" and hits["total"]["value"] == total
            ), hits
        (series,) = indexed["aggregations"]["series"]["buckets"]
        assert (series["key"], series["doc_count"]) == (winner, sum(counts))
        points = series["sub_aggregations"]["points"]["buckets"]
        assert [(b["key"], b["doc_count"]) for b in points] == list(
            zip(hours[:3], counts, strict=True)
        )
        return revisions

    def row(device, hour, region="west"):
        return {"device": device, "region": region, "at": hours[hour]}

    def key(i):
        # The initial three-range split points are "5555" and "aaaa".
        return f"{('0', 'Z', '愛')[i % 3]}:{i:05d}"

    # Each prefix has a local leader with three rows. The shared series
    # contributes only two there and wins with six after the global merge.
    docs = {
        key(3 * slot + lane): row("shared" if slot < 2 else f"local{lane}", hour)
        for lane in range(3)
        for slot, hour in enumerate((0, 1, 0, 1, 1))
    }
    docs[key(15)] = {"region": "west", "at": hours[1]}
    docs[key(16)] = row("shared", 0, "east")
    docs[key(17)] = row("shared", 3)
    confirm_batch(api, name, docs, indexed=True)
    before = compare(16, "shared", [3, 3, 0])

    api.batch_write(
        name,
        inserts={key(i): row("local0", 2) for i in (1, 2)},
        deletes=[key(3)],
        sync_level="full_index",
    )
    after = compare(15, "local0", [1, 2, 2])
    assert after.keys() == before.keys()
    assert all(after[g] > before[g] for g in before)

    # Removing just the ungrouped row changes only the hit count.
    api.batch_write(name, deletes=[key(15)], sync_level="full_index")
    final = compare(14, "local0", [1, 2, 2])
    assert final.keys() == after.keys()
    assert all(final[g] >= after[g] for g in after)
    assert sum(final[g] > after[g] for g in after) == 1
