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

"""A query that names an index the table lacks says which one, and never asks for a retry."""

import time

import pytest

pytestmark = pytest.mark.reuse_antfly_process

_TEXT = {"text": {"query": {"match": {"field": "body", "text": "database"}}}}


@pytest.mark.parametrize("num_shards", [1, 3])
def test_missing_index_is_a_named_not_found(stateful_api, num_shards):
    name = f"missing_index_{num_shards}_{time.time_ns()}"
    stateful_api.create_table(name, num_shards=num_shards)
    stateful_api.batch_write(
        name, inserts={"a": {"body": "database"}}, sync_level="full_index"
    )
    cases = {
        "semantic": {
            "retrievers": {"m": {"semantic": {"index": "nope", "vector": [1, 0, 0]}}}
        },
        "semantic text": {
            "retrievers": {"m": {"semantic": {"index": "nope", "text": "database"}}}
        },
        "text index": {
            "retrievers": {"m": {"text": {"index": "nope", **_TEXT["text"]}}}
        },
        "graph": {
            "graph": {"g": {"index": "nope", "traverse": {"start": {"keys": ["a"]}}}}
        },
        "graph from hits": {
            "retrievers": {"t": _TEXT},
            "graph": {
                "g": {"index": "nope", "traverse": {"start": {"result_ref": "$hits"}}}
            },
        },
        "traverse retriever": {
            "retrievers": {
                "t": _TEXT,
                "n": {
                    "traverse": {
                        "index": "nope",
                        "start": {"result_ref": "$retrievers.t"},
                    }
                },
            }
        },
        "graph metric retriever": {
            "retrievers": {
                "r": {"graph_metric": {"index": "nope", "metric": "pagerank"}}
            }
        },
    }
    for label, body in cases.items():
        response = stateful_api._request("POST", f"/tables/{name}/query", body)
        assert response.status_code == 404, (label, response.status_code, response.text)
        error = response.json()
        assert error["code"] == "index_not_found", (label, error)
        assert error["index"] == "nope", (label, error)
        assert error["retryable"] is False, (label, error)


def test_multi_shard_metric_scoring_is_refused_by_name(stateful_api):
    """A metric retriever on an existing graph index needs a global snapshot
    on several shards; the refusal crosses the runtime boundary intact."""
    name = f"metric_refusal_{time.time_ns()}"
    stateful_api.create_table(name, num_shards=3)
    stateful_api._request(
        "POST",
        f"/tables/{name}/indexes/g",
        {
            "name": "g",
            "type": "graph",
            "edge_types": [{"name": "cites", "field": "cites"}],
        },
    ).raise_for_status()
    stateful_api.batch_write(
        name, inserts={"a": {"body": "database", "cites": "b"}}, sync_level="full_index"
    )
    response = stateful_api._request(
        "POST",
        f"/tables/{name}/query",
        {"retrievers": {"r": {"graph_metric": {"index": "g", "metric": "pagerank"}}}},
    )
    assert response.status_code == 422, (response.status_code, response.text)
    assert response.json()["code"] == "graph_metric_global_materialization_required", (
        response.text
    )
