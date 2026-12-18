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

"""Graph operations start from any relation a request produces, on any shard count."""

import time

import pytest
from conftest import ready_index_status
from helpers import wait_until

pytestmark = pytest.mark.reuse_antfly_process


@pytest.mark.parametrize("num_shards", [1, 3])
def test_graph_operations_start_from_named_relations(stateful_api, num_shards):
    table = f"graph_relations_{num_shards}_{time.time_ns()}"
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
            "a": {"body": "needle", "tag": "seed", "cites": "c"},
            "b": {"body": "needle", "tag": "seed", "cites": "d"},
            "c": {"body": "plain", "tag": "cited"},
            "d": {"body": "plain", "tag": "cited"},
            "e": {"body": "other", "tag": "seed", "cites": "f"},
            "f": {"body": "plain", "tag": "cited"},
        },
        sync_level="full_index",
    )

    def traverse(ref):
        return {
            "index": "g",
            "traverse": {
                "start": {"result_ref": ref, "limit": 10},
                "edge_types": ["cites"],
                "max_depth": 1,
            },
        }

    body = {
        "retrievers": {
            "text": {"text": {"query": {"match": {"field": "body", "text": "needle"}}}}
        },
        "graph": {
            "hits": traverse("$hits"),
            "list": traverse("$retrievers.text"),
            "fused": traverse("$fused"),
            "candidates": traverse("$candidates"),
        },
        "aggregations": {
            "cited": {"type": "terms", "field": "tag", "from": "$graph.list"}
        },
        "fields": ["body"],
        "limit": 1,
        "offset": 1,
    }
    response = stateful_api.query_table(table, body)["responses"][0]
    assert response.get("status", 200) == 200, response
    graph = response["graph_results"]
    hits = response["hits"]["hits"]
    assert len(hits) == 1
    expected_target = {"a": "c", "b": "d"}[hits[0]["_id"]]
    assert {node["key"] for node in graph["hits"]["nodes"]} == {expected_target}
    for name in ("list", "fused", "candidates"):
        reached = {node["key"] for node in graph[name]["nodes"]}
        assert reached == {"c", "d"}, (name, graph[name])
    buckets = response["aggregations"]["cited"]["buckets"]
    assert buckets == [{"key": "cited", "doc_count": 2}], buckets


@pytest.mark.parametrize("num_shards", [1, 3])
def test_incoming_direct_edges_keep_target_table(stateful_api, num_shards):
    suffix = time.time_ns()
    tasks, people = f"tasks_{suffix}", f"people_{suffix}"
    stateful_api.create_table(people, num_shards=1)
    stateful_api.create_table(
        tasks,
        num_shards=num_shards,
        indexes={"links": {"type": "graph", "edge_types": [{"name": "assigned"}]}},
    )
    assert wait_until(
        lambda: ready_index_status(
            stateful_api.get_index(tasks, "links"), until="queryable"
        ),
        timeout_s=120,
        interval_s=0.5,
        retry_not_found=True,
    )
    key = "person/ada"
    invalid = {"target": key, "target_tabl": people}
    rejected = stateful_api._request(
        "POST",
        f"/tables/{tasks}/batch",
        {"inserts": {"bad": {"_edges": {"links": {"assigned": [invalid]}}}}},
    )
    assert rejected.status_code == 400, rejected.text
    stateful_api.batch_write(people, inserts={key: {"name": "Ada"}})
    edges = {
        "local": {"target": key},
        "qualified": {"target": {"table": people, "key": key}},
        "tagged": {"target": key, "target_table": people},
        "legacy": {"target": key, "metadata": {"target_table": people}},
    }
    stateful_api.batch_write(
        tasks,
        inserts={
            name: {"title": name, "_edges": {"links": {"assigned": [edge]}}}
            for name, edge in edges.items()
        },
        sync_level="full_index",
    )
    for table, expected in (
        (None, {"local"}),
        (tasks, {"local"}),
        (people, {"qualified", "tagged", "legacy"}),
    ):
        walk = {
            "start": {"identities": [{"key": key, "table": table}]}
            if table
            else {"keys": [key]},
            "direction": "in",
            "max_depth": 1,
        }
        response = stateful_api.query_table(
            tasks,
            {"limit": 0, "graph_queries": {"n": {"index": "links", "traverse": walk}}},
        )
        nodes = response["responses"][0]["graph_results"]["n"]["nodes"]
        assert {node["key"] for node in nodes} == expected
