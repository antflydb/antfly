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

"""Stateful distributed join E2E coverage."""

from __future__ import annotations

import time
from typing import Any

import pytest

from helpers import read_committed_document, wait_until
from test_backup_restore import (
    _create_cluster_table_when_admitted,
    _seed_cluster_docs_when_writable,
    both_replication_backends,
)
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture

three_by_three_backup_cluster = _cluster_fixture


NUM_SHARDS = 4


def _create_join_table(
    stateful_api, prefix: str, *, num_shards: int = NUM_SHARDS, cluster=None
) -> str:
    table_name = f"{prefix}_{time.time_ns()}"
    if cluster is None:
        created = stateful_api.create_table(table_name, num_shards=num_shards)
    else:
        created = _create_cluster_table_when_admitted(
            cluster,
            stateful_api.s,
            table_name,
            {"num_shards": num_shards, "storage": {"dense_embeddings": "primary_lsm"}},
        )
    assert (created.get("name") or created.get("table_name")) == table_name
    return table_name


def _result_response(payload: dict[str, Any]) -> dict[str, Any]:
    responses = payload.get("responses")
    assert isinstance(responses, list) and responses
    response = responses[0]
    assert isinstance(response, dict)
    return response


def _result_hits(payload: dict[str, Any]) -> list[dict[str, Any]]:
    response = _result_response(payload)
    hits = response.get("hits")
    assert isinstance(hits, dict)
    items = hits.get("hits")
    assert isinstance(items, list)
    return items


def _join_profile(payload: dict[str, Any]) -> dict[str, Any]:
    response = _result_response(payload)
    profile = response.get("profile")
    assert isinstance(profile, dict)
    join_profile = profile.get("join")
    assert isinstance(join_profile, dict)
    return join_profile


def _joined_field(table_name: str, field_name: str) -> str:
    return f"{table_name}.{field_name}"


def _seed_join_tables(stateful_api, prefix: str, *, cluster=None) -> tuple[str, str]:
    docs_table = _create_join_table(stateful_api, f"{prefix}_docs", cluster=cluster)
    customers_table = _create_join_table(
        stateful_api, f"{prefix}_customers", cluster=cluster
    )

    def seed(table, *, inserts, sync_level):
        if cluster is None:
            batch = stateful_api.batch_write(
                table, inserts=inserts, sync_level=sync_level
            )
        else:
            batch = _seed_cluster_docs_when_writable(
                cluster, stateful_api.s, table, inserts, sync_level=sync_level
            )
            if batch is None:
                # The recovery helper already reconciled every document
                # after an ambiguous response. Do not replay the batch.
                return
        assert batch["inserted"] == len(inserts)

    seed(
        customers_table,
        inserts={
            "cust:a": {"name": "Alice", "tier": "gold", "tenant": "owned"},
            "cust:b": {"name": "Bob", "tier": "silver", "tenant": "owned"},
            "cust:z": {"name": "Zoe", "tier": "gold", "tenant": "other"},
        },
        sync_level="write",
    )

    docs = {
        f"{i:02x}_doc_{i:03d}": {
            "customer_id": "cust:a" if i % 2 == 0 else "cust:b",
            "title": f"Doc {i}",
            "body": "distributed join coverage",
        }
        for i in range(80)
    }
    docs["ff_doc_unmatched"] = {
        "customer_id": "cust:missing",
        "title": "Unmatched left",
        "body": "distributed join coverage",
    }

    seed(
        docs_table,
        inserts=docs,
        sync_level="full_text",
    )

    return docs_table, customers_table


def _joined_query_result(
    stateful_api,
    docs_table: str,
    customers_table: str,
    *,
    join_type: str,
    strategy_hint: str | None = None,
    right_fields: list[str] | None = None,
    right_filters: dict[str, Any] | None = None,
) -> dict[str, Any]:
    join_payload: dict[str, Any] = {
        "right_table": customers_table,
        "join_type": join_type,
        "on": {
            "left_field": "customer_id",
            "right_field": "_id",
            "operator": "eq",
        },
        "right_fields": right_fields or ["name", "tier"],
    }
    if strategy_hint is not None:
        join_payload["strategy_hint"] = strategy_hint
    if right_filters is not None:
        join_payload["right_filters"] = right_filters

    return stateful_api.query_table(
        docs_table,
        {
            "full_text_search": {"query": "body:distributed AND body:join"},
            "fields": ["title"],
            "limit": 128,
            "profile": True,
            "join": join_payload,
        },
    )


def test_distributed_shuffle_join_uses_antfly_to_antfly_execution(stateful_api):
    docs_table, customers_table = _seed_join_tables(
        stateful_api, "distributed_shuffle_join"
    )
    _assert_shuffle_join(stateful_api, docs_table, customers_table)


def _assert_matches(hits, joined_name):
    expected = {f"Doc {i}": "Alice" if i % 2 == 0 else "Bob" for i in range(80)}
    assert len(hits) == len(expected)
    assert {
        hit["_source"]["title"]: hit["_source"][joined_name] for hit in hits
    } == expected


def _assert_shuffle_join(stateful_api, docs_table, customers_table):
    joined_name = _joined_field(customers_table, "name")

    def query_result() -> dict[str, Any] | None:
        result = _joined_query_result(
            stateful_api,
            docs_table,
            customers_table,
            join_type="inner",
            strategy_hint="shuffle",
        )
        hits = _result_hits(result)
        if len(hits) < 40:
            return None
        profile = _join_profile(result)
        if profile.get("strategy_used") != "shuffle":
            return None
        if profile.get("distributed_execution") is not True:
            return None
        if int(profile.get("rows_matched", 0)) < 40:
            return None
        worker_attempts = profile.get("worker_attempts")
        if not isinstance(worker_attempts, list) or not worker_attempts:
            return None
        return result

    result = wait_until(query_result, timeout_s=30.0, interval_s=0.25)
    assert result is not None

    profile = _join_profile(result)
    assert profile["strategy_used"] == "shuffle"
    assert profile["distributed_execution"] is True
    assert profile["execution_mode"] in {"distributed_transient", "distributed_durable"}
    assert int(profile["shuffle_partitions"]) > 0
    assert int(profile["rows_matched"]) == 80
    worker_attempts = profile.get("worker_attempts")
    assert isinstance(worker_attempts, list) and worker_attempts
    assert all(
        isinstance(attempt.get("worker_group_id"), int) for attempt in worker_attempts
    )

    _assert_matches(_result_hits(result), joined_name)


def test_distributed_right_join_returns_unmatched_right_rows(stateful_api):
    docs_table, customers_table = _seed_join_tables(
        stateful_api, "distributed_right_join"
    )
    _assert_right_join(stateful_api, docs_table, customers_table)


def _assert_right_join(stateful_api, docs_table, customers_table):
    joined_name = _joined_field(customers_table, "name")
    joined_tier = _joined_field(customers_table, "tier")

    def query_result() -> dict[str, Any] | None:
        result = _joined_query_result(
            stateful_api,
            docs_table,
            customers_table,
            join_type="right",
        )
        hits = _result_hits(result)
        if len(hits) < 3:
            return None
        if not any(hit["_source"].get(joined_name) == "Zoe" for hit in hits):
            return None
        return result

    result = wait_until(query_result, timeout_s=30.0, interval_s=0.25)
    assert result is not None

    profile = _join_profile(result)
    assert profile["strategy_used"] == "broadcast"
    # The coordinated scan includes empty owners. Counting matching rows
    # would give three instead of the captured four-way fanout.
    assert int(profile["groups_queried"]) == NUM_SHARDS
    assert int(profile["rows_unmatched_right"]) == 1

    hits = _result_hits(result)
    zoe_hits = [hit for hit in hits if hit["_source"].get(joined_name) == "Zoe"]
    assert len(zoe_hits) == 1
    zoe_source = zoe_hits[0]["_source"]
    assert zoe_source["title"] is None
    assert zoe_source[joined_tier] == "gold"
    _assert_matches(
        [hit for hit in hits if hit["_source"][joined_name] != "Zoe"], joined_name
    )

    # Membership must be evaluated on the pinned text and document views,
    # including owners with no matching documents. Zoe remains unmatched.
    filtered = _joined_query_result(
        stateful_api,
        docs_table,
        customers_table,
        join_type="right",
        right_filters={"filter_query": {"query": "tier:gold"}},
    )
    assert _join_profile(filtered)["rows_unmatched_right"] == 1
    selected = [hit["_source"] for hit in _result_hits(filtered)]
    assert len(selected) == 41
    assert all(row[joined_tier] == "gold" for row in selected)
    assert {(row["title"], row[joined_name]) for row in selected} == {
        (None, "Zoe"),
        *((f"Doc {i}", "Alice") for i in range(0, 80, 2)),
    }

    # Use the same conjunction as a mandatory row grant. The stored
    # tenant field is deliberately absent from the projected columns.
    restricted = _joined_query_result(
        stateful_api,
        docs_table,
        customers_table,
        join_type="right",
        right_filters={
            "filter_query": {
                "conjuncts": [
                    {"query": "tier:gold"},
                    {"term": {"path": "tenant", "term": "owned"}},
                ]
            }
        },
    )
    rows = [hit["_source"] for hit in _result_hits(restricted)]
    assert len(rows) == 40
    assert {(row["title"], row[joined_name]) for row in rows} == {
        (f"Doc {i}", "Alice") for i in range(0, 80, 2)
    }

    # Primary IDs have no text posting. The index admits Alice and Zoe,
    # the key predicate admits Bob and Zoe. Only Zoe satisfies both.
    by_key = _joined_query_result(
        stateful_api,
        docs_table,
        customers_table,
        join_type="right",
        right_filters={
            "filter_query": {
                "conjuncts": [
                    {"query": "tier:gold"},
                    {"ids": ["cust:b", "cust:z"]},
                ]
            }
        },
    )
    unmatched = [hit["_source"] for hit in _result_hits(by_key)]
    assert [(row["title"], row[joined_name]) for row in unmatched] == [(None, "Zoe")]


def _assert_ranked_source_filters(api, docs):
    # Both IDs match the text query. Excluding Doc 1 leaves the second
    # candidate, even with a one-row page and a cold owner.
    result = api.query_table(
        docs,
        {
            "full_text_search": {"query": "body:distributed AND body:join"},
            "filter_query": {"ids": ["01_doc_001", "4f_doc_079", "missing"]},
            "exclusion_query": {"term": "Doc 1", "field": "title"},
            "fields": ["title"],
            "limit": 1,
        },
    )
    assert [hit["_source"]["title"] for hit in _result_hits(result)] == ["Doc 79"]
    assert _result_response(result)["hits"]["total"] == {
        "value": 1,
        "relation": "exact",
    }


@both_replication_backends
def test_replicated_joins_preserve_multiplicity_after_cold_quorum(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    docs, customers = _seed_join_tables(replicated_api, "cold_join", cluster=cluster)
    _assert_shuffle_join(replicated_api, docs, customers)
    _assert_right_join(replicated_api, docs, customers)
    _assert_ranked_source_filters(replicated_api, docs)

    # The writing gateway and original catalog voter stay offline. A
    # successful result must include every match on a cold majority.
    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)
    api = type(replicated_api)(replicated_api.s, cluster.data_api_urls[1], None)
    read_committed_document(api, f"/tables/{docs}/documents/ff_doc_unmatched")
    read_committed_document(api, f"/tables/{customers}/documents/cust:z")
    _assert_shuffle_join(api, docs, customers)
    _assert_right_join(api, docs, customers)
    _assert_ranked_source_filters(api, docs)


def test_distributed_join_still_works_after_standalone_restart(stateful_api):
    if not stateful_api.supports_restart:
        pytest.skip("restart is only available for locally managed stateful servers")

    docs_table, customers_table = _seed_join_tables(
        stateful_api, "distributed_join_restart"
    )

    _assert_shuffle_join(stateful_api, docs_table, customers_table)
    stateful_api.restart_server()
    _assert_shuffle_join(stateful_api, docs_table, customers_table)
