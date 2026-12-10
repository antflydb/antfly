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

"""The one-line text retriever, traverse scores, and across-source fusion weights."""

import time

import pytest

from conftest import ready_index_status
from helpers import wait_until

pytestmark = pytest.mark.reuse_antfly_process


def _query(api, table, body):
    return api._request("POST", f"/tables/{table}/query", body)


@pytest.mark.parametrize("num_shards", [1, 3])
def test_text_shorthand_and_traverse_scores(stateful_api, num_shards):
    table = f"shorthand_{num_shards}_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=num_shards)
    stateful_api._request(
        "POST",
        f"/tables/{table}/indexes/g",
        {
            "name": "g",
            "type": "graph",
            "edge_types": [{"name": "cites", "field": "cites"}],
        },
    ).raise_for_status()
    assert wait_until(
        lambda: ready_index_status(
            stateful_api.get_index(table, "g"), until="queryable"
        ),
        timeout_s=120,
        interval_s=0.5,
        retry_not_found=True,
    )
    stateful_api.batch_write(
        table,
        inserts={
            "a": {"body": "needle", "title": "first", "cites": "c"},
            "b": {"body": "needle needle", "title": "second", "cites": "d"},
            "c": {"body": "plain", "title": "needle"},
            "d": {"body": "plain", "title": "other"},
        },
        sync_level="full_index",
    )

    # `text` matches every text field.
    every = _query(stateful_api, table, {"text": "needle", "limit": 10})
    assert every.status_code == 200, every.text
    assert {hit["_id"] for hit in every.json()["responses"][0]["hits"]["hits"]} == {
        "a",
        "b",
        "c",
    }
    # Qualifiers belong to the `retrievers` form, not the shorthand.
    qualified = _query(stateful_api, table, {"text": "needle", "text_field": "body"})
    assert qualified.status_code == 400, qualified.text
    # The shorthand's list is `$retrievers.text`.
    seeded = _query(
        stateful_api,
        table,
        {
            "text": "needle",
            "graph": {
                "next": {
                    "index": "g",
                    "traverse": {
                        "start": {"result_ref": "$retrievers.text"},
                        "edge_types": ["cites"],
                        "max_depth": 1,
                    },
                }
            },
            "limit": 10,
        },
    )
    assert seeded.status_code == 200, seeded.text
    reached = {
        node["key"]
        for node in seeded.json()["responses"][0]["graph_results"]["next"]["nodes"]
    }
    # `c` matches by title, so it is a start node rather than a reached one.
    assert reached == {"d"}
    mixed = _query(
        stateful_api,
        table,
        {"text": "needle", "retrievers": {"t": {"text": {"query": {"match_all": {}}}}}},
    )
    assert mixed.status_code == 400, mixed.text

    def traverse_with(score):
        return {
            "retrievers": {
                "text": {
                    "text": {"query": {"match": {"field": "body", "text": "needle"}}}
                },
                "near": {
                    "traverse": {
                        "index": "g",
                        "start": {"result_ref": "$retrievers.text"},
                        "edge_types": ["cites"],
                        "max_depth": 1,
                        "score": score,
                    }
                },
            },
            "limit": 10,
        }

    for score in (
        "inverse_depth",
        "path_cost",
        {
            "expression": {
                "divide": [
                    {"literal": 1},
                    {"add": [{"literal": 1}, {"field": "_traverse.depth"}]},
                ]
            }
        },
    ):
        response = _query(stateful_api, table, traverse_with(score))
        assert response.status_code == 200, (score, response.text)
        ids = {hit["_id"] for hit in response.json()["responses"][0]["hits"]["hits"]}
        assert {"c", "d"} <= ids, (score, ids)
    # Expressions read the traversal only, never document fields.
    refused = _query(
        stateful_api, table, traverse_with({"expression": {"field": "body"}})
    )
    assert refused.status_code == 400, refused.text


def test_fusion_sources_weight_composed_tables(stateful_api):
    suffix = time.time_ns()
    left, right = f"left_{suffix}", f"right_{suffix}"
    for table in (left, right):
        stateful_api.create_table(table, num_shards=1)
        stateful_api.batch_write(
            table,
            inserts={
                f"{table[:1]}{i}": {"body": "needle " * (3 - i)} for i in range(3)
            },
            sync_level="full_index",
        )

    def composed(weights):
        return stateful_api._request(
            "POST",
            "/query",
            {
                "source": {"union": [{"table": left}, {"table": right}]},
                "fusion": {"sources": {"method": "rrf", "weights": weights}},
                "retrievers": {
                    "text": {
                        "text": {
                            "query": {"match": {"field": "body", "text": "needle"}}
                        }
                    }
                },
                "limit": 4,
            },
        )

    favored = composed({right: 3})
    assert favored.status_code == 200, favored.text
    hits = favored.json()["responses"][0]["hits"]["hits"]
    # 3/61, 3/62 and 3/63 outrank the other table's best, 1/61.
    assert [hit["_table"] for hit in hits[:3]] == [right] * 3, hits
    assert hits[3]["_table"] == left, hits
    unknown = composed({"elsewhere": 2})
    assert unknown.status_code == 400, unknown.text


def test_semantic_retrievers_bind_the_only_eligible_index(stateful_api):
    table = f"auto_index_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=1)

    def add(name):
        stateful_api._request(
            "POST",
            f"/tables/{table}/indexes/{name}",
            {"name": name, "type": "embeddings", "external": True, "dimension": 3},
        ).raise_for_status()

    add("_first")
    stateful_api.batch_write(
        table, inserts={"a": {"body": "x"}}, sync_level="full_index"
    )
    # One index of the vector's dimension: bound without naming it.
    bound = _query(stateful_api, table, {"vector": [1, 0, 0], "limit": 5})
    assert bound.status_code == 200, bound.text
    # External indexes cannot embed query text, so none is eligible.
    required = _query(
        stateful_api,
        table,
        {"retrievers": {"m": {"semantic": {"text": "durable storage"}}}},
    )
    assert required.status_code == 400, required.text
    assert required.json()["code"] == "semantic_index_required", required.text
    literal = _query(stateful_api, table, {"text": "$auto", "fields": ["prefix.$auto"]})
    assert literal.status_code == 200, literal.text
    collision = _query(
        stateful_api,
        table,
        {
            "retrievers": {
                "automatic": {"semantic": {"vector": [1, 0, 0]}},
                "named": {"semantic": {"index": "_first", "vector": [0, 1, 0]}},
            }
        },
    )
    assert collision.status_code == 400, collision.text
    # Two candidates: Antfly names them instead of guessing.
    add("second")
    ambiguous = _query(stateful_api, table, {"vector": [1, 0, 0]})
    assert ambiguous.status_code == 400, ambiguous.text
    error = ambiguous.json()
    assert error["code"] == "ambiguous_semantic_index", error
    assert sorted(error["candidates"]) == ["_first", "second"], error
    named = _query(
        stateful_api,
        table,
        {"retrievers": {"v": {"semantic": {"index": "second", "vector": [1, 0, 0]}}}},
    )
    assert named.status_code == 200, named.text


def test_text_shorthand_searches_declared_text_fields(stateful_api):
    table = f"declared_text_{time.time_ns()}"
    schema = {
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "body": {"type": "string", "x-antfly-field": {"type": "text"}},
                        "title": {"type": "string", "x-antfly-field": {"type": "text"}},
                    },
                }
            }
        },
    }
    stateful_api._request(
        "POST", f"/tables/{table}", {"num_shards": 1, "schema": schema}
    ).raise_for_status()
    stateful_api.batch_write(
        table,
        inserts={
            "a": {"body": "a computer laptop", "title": "x"},
            "b": {"body": "y", "title": "computer"},
            "c": {"body": "z", "title": "z"},
        },
        sync_level="full_index",
    )
    # The schema puts nothing in `_all`; text still searches every declared text field.
    found = _query(stateful_api, table, {"text": "computer", "limit": 10})
    assert found.status_code == 200, found.text
    assert {hit["_id"] for hit in found.json()["responses"][0]["hits"]["hits"]} == {
        "a",
        "b",
    }


def test_join_right_filters_take_the_structured_query(stateful_api):
    suffix = time.time_ns()
    orders, customers = f"orders_{suffix}", f"customers_{suffix}"
    for table in (orders, customers):
        stateful_api.create_table(table, num_shards=1)
    stateful_api.batch_write(
        customers,
        inserts={
            "c1": {"id": "c1", "tier": "premium", "region": "north"},
            "c3": {"id": "c3", "tier": "premium", "region": "south"},
            "c2": {"id": "c2", "tier": "free"},
        },
        sync_level="full_index",
    )
    stateful_api.batch_write(
        orders,
        inserts={
            "o1": {"customer_id": "c1", "amount": 5},
            "o2": {"customer_id": "c2", "amount": 7},
            "o3": {"customer_id": "c3", "amount": 9},
        },
        sync_level="full_index",
    )
    response = _query(
        stateful_api,
        orders,
        {
            "join": {
                "right_table": customers,
                "join_type": "inner",
                "on": {"left_field": "customer_id", "right_field": "id"},
                "right_filters": {
                    "query": {
                        "bool": {
                            "must": [{"match": "north", "field": "region"}],
                            "filter": [{"term": {"field": "tier", "value": "premium"}}],
                        }
                    }
                },
            },
            "limit": 10,
        },
    )
    assert response.status_code == 200, response.text
    assert [hit["_id"] for hit in response.json()["responses"][0]["hits"]["hits"]] == [
        "o1"
    ]


def test_missing_foreign_source_secret_is_named(stateful_api):
    table = f"foreign_secret_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=1)
    response = _query(
        stateful_api,
        table,
        {
            "join": {
                "right_table": "pg_customers",
                "on": {"left_field": "customer_id", "right_field": "id"},
            },
            "foreign_sources": {
                "pg_customers": {
                    "type": "postgres",
                    "dsn": "${secret:antfly_e2e_missing_dsn}",
                    "postgres_table": "customers",
                }
            },
        },
    )
    assert response.status_code == 404, response.text
    assert response.json()["code"] == "secret_not_found", response.text


def test_aggregations_read_declared_columns_like_stored_documents(stateful_api):
    """Declared doc-value columns answer the aggregation rerun; the buckets and
    metrics equal those computed from stored documents on a schemaless twin."""
    suffix = time.time_ns()
    typed, untyped = f"agg_typed_{suffix}", f"agg_untyped_{suffix}"
    schema = {
        "default_type": "doc",
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "body": {"type": "string", "x-antfly-field": {"type": "text"}},
                        "tag": {
                            "type": "string",
                            "x-antfly-field": {"type": "keyword", "sortable": True},
                        },
                        "n": {
                            "type": "number",
                            "x-antfly-field": {"type": "numeric", "sortable": True},
                        },
                        "attrs": {
                            "type": "object",
                            "properties": {
                                "amount": {
                                    "type": "number",
                                    "x-antfly-field": {
                                        "type": "numeric",
                                        "sortable": True,
                                    },
                                },
                            },
                        },
                        "at": {
                            "type": "string",
                            "x-antfly-field": {"type": "date", "sortable": True},
                        },
                    },
                }
            }
        },
    }
    stateful_api._request(
        "POST", f"/tables/{typed}", {"num_shards": 1, "schema": schema}
    ).raise_for_status()
    stateful_api.create_table(untyped, num_shards=1)
    docs = {
        f"d{i}": {
            "body": "needle haystack" if i % 3 else "haystack",
            "tag": f"t{i % 4}",
            "n": i * 1.5,
            **({"attrs.amount": 999} if i == 1 else {"attrs": {"amount": 1}}),
            "at": "2026-11-05" if i == 1 else f"2026-11-06T12:{i % 60:02d}:00Z",
        }
        for i in range(40)
    }
    for table in (typed, untyped):
        stateful_api.batch_write(table, inserts=docs, sync_level="full_index")
    body = {
        "retrievers": {
            "t": {"text": {"query": {"match": {"field": "body", "text": "needle"}}}}
        },
        "aggregations": {
            "tags": {
                "type": "terms",
                "field": "tag",
                "exclude_null": True,
                "size": 10,
                "sub_aggregations": {"avg_n": {"type": "avg", "field": "n"}},
            },
            "spread": {"type": "stats", "field": "n"},
            "minutes": {
                "type": "date_histogram",
                "field": "at",
                "fixed_interval": "10m",
            },
        },
        "limit": 1,
    }
    results = []
    for table in (typed, untyped):
        response = _query(stateful_api, table, body)
        assert response.status_code == 200, response.text
        results.append(response.json()["responses"][0]["aggregations"])
    assert results[0] == results[1]
    assert sum(bucket["doc_count"] for bucket in results[0]["tags"]["buckets"]) == 26

    nested = {
        **body,
        "aggregations": {"s": {"type": "sum", "field": "attrs.amount"}},
    }
    for table in (typed, untyped):
        response = _query(stateful_api, table, nested)
        assert response.status_code == 200, response.text
        assert response.json()["responses"][0]["aggregations"]["s"]["value"] == 25
