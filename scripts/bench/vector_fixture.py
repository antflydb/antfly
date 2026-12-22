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

"""Deterministic external vectors shared by directory and restore benchmarks."""

import json
import random


def vector_value(name, index, dimensions):
    if name == "profiles":
        # Row-local deterministic data allows random probes without a vector cache.
        return list(random.Random(2011 + index).randbytes(dimensions))
    if name == "terms":
        # A shared posting plus a row-specific posting gives a unique top hit.
        return {"indices": [0, index + 1], "values": [1, 4]}
    raise ValueError(f"unknown vector index {name}")


def vector_request(name, dimensions, *, exact=False):
    def request(index):
        return {
            "embeddings": {name: vector_value(name, index, dimensions)},
            "indexes": [name],
            "limit": 1,
            **({"search_effort": 1.0} if exact and name == "profiles" else {}),
        }

    return request


def vector_indexes(dimensions, *, primary_dense=False, primary_sparse=False):
    return {
        "profiles": (
            "dense_vector",
            {
                "field": "embedding",
                "dims": dimensions,
                "metric": "l2_squared",
                "external": not primary_dense,
            },
        ),
        "terms": (
            "sparse_vector",
            {"field": "sparse_embedding", "external": not primary_sparse},
        ),
    }


def verify_vectors(
    table, rows, dimensions, *, primary_dense=False, primary_sparse=False
):
    indexes = table.status()["stats"]["indexes"]
    expected = vector_indexes(
        dimensions, primary_dense=primary_dense, primary_sparse=primary_sparse
    )
    for name, (kind, _) in expected.items():
        matches = [index for index in indexes if index["name"] == name]
        if (
            len(matches) != 1
            or matches[0]["kind"] != kind
            or matches[0]["doc_count"] != rows
            or matches[0]["repair_degraded"]
            or matches[0].get("index_repair_id")
            or matches[0].get("load_error")
        ):
            raise ValueError(f"incomplete {name} index: {matches}")

    # Runtime counts alone do not establish the field, metric, dimensions,
    # or whether restored writes consume external or document vectors.
    catalog = table.list_indexes()
    for name, (kind, config) in expected.items():
        matches = [index for index in catalog if index["name"] == name]
        if (
            len(matches) != 1
            or matches[0]["kind"] != kind
            or json.loads(matches[0]["config_json"]) != config
        ):
            raise ValueError(f"missing or changed {name} projection")
