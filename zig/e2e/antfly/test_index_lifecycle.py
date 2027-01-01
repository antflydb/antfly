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

"""Public table index lifecycle tests."""

from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import json
import struct
import threading
import time
from urllib.parse import quote

import pytest
import requests
from conftest import IndexReadinessProtocolError, ready_index_status
from helpers import assert_created_index, json_doc, upsert, wait_until
from test_backup_restore import (
    _batch_cluster_docs_when_writable,
    _create_cluster_table_when_admitted,
    both_replication_backends,
    three_by_three_backup_cluster as _cluster_fixture,
)

pytestmark = pytest.mark.reuse_antfly_process

three_by_three_backup_cluster = _cluster_fixture


def _table_name(created: dict) -> str:
    return created.get("name") or created.get("table_name") or ""


def _response_hit_ids(result: dict) -> list[str]:
    responses = result.get("responses", [])
    if not responses:
        return []
    return [hit.get("_id") for hit in responses[0].get("hits", {}).get("hits", [])]


def test_missing_table_index_list_fails_without_status_retry_delay(stateful_api):
    started = time.monotonic()
    response = stateful_api.s.get(
        f"{stateful_api.url}/tables/missing-{time.time_ns()}/indexes",
        timeout=5,
    )
    elapsed = time.monotonic() - started

    assert response.status_code == 404
    assert elapsed < 2.0


def _index_names(index_list: list[dict]) -> set[str]:
    return {entry["config"]["name"] for entry in index_list}


def _full_text_entry(status: dict, index_name: str) -> dict | None:
    for entry in status.get("full_text_index_actions", []):
        if entry["name"] == index_name:
            return entry
    return None


def _full_text_action(status: dict, field: str, index_name: str) -> str | None:
    for entry in status.get(field, []):
        if entry["name"] == index_name:
            return entry["action"]
    return None


def _named_action(status: dict, field: str, index_name: str) -> str | None:
    for entry in status.get(field, []):
        if entry["name"] == index_name:
            return entry["action"]
    return None


def _maybe_serverless_build(serverless_api, table_name: str) -> dict | None:
    try:
        return serverless_api.build_table(table_name)
    except requests.HTTPError as exc:
        assert exc.response is not None
        if exc.response.status_code == 409:
            return serverless_api.table_build_status(table_name)
        raise


def _serverless_build_or_wait_for_publish(
    serverless_api,
    table_name: str,
    *,
    min_head_version: int,
    published_wal_end_lsn: int,
    timeout_s: float = 60.0,
) -> dict:
    assert _maybe_serverless_build(serverless_api, table_name) is not None

    return _wait_for_serverless_build_status(
        serverless_api,
        table_name,
        lambda current: (
            current.get("head_version", 0) >= min_head_version
            and current.get("published_wal_end_lsn") == published_wal_end_lsn
            and current.get("publish_recommended") is False
            and current.get("head_republish_recommended") is False
        ),
        timeout_s=timeout_s,
        reason=f"serverless publish did not complete for head version >= {min_head_version}",
    )


def _wait_for_serverless_build_status(
    serverless_api,
    table_name: str,
    predicate,
    *,
    timeout_s: float = 30.0,
    interval_s: float = 0.5,
    reason: str,
) -> dict:
    last_status = None

    def probe():
        nonlocal last_status
        last_status = serverless_api.table_build_status(table_name)
        return last_status if predicate(last_status) else None

    status = wait_until(probe, timeout_s=timeout_s, interval_s=interval_s)
    assert status is not None, f"{reason}; last_status={last_status}"
    return status


def _index_exists(stateful_api, table_name: str, index_name: str) -> dict | None:
    try:
        names = _index_names(stateful_api.list_indexes(table_name))
    except Exception:
        return None
    if index_name not in names:
        return None
    return {"present": True}


def _index_missing(stateful_api, table_name: str, index_name: str) -> dict | None:
    try:
        names = _index_names(stateful_api.list_indexes(table_name))
    except Exception:
        return None
    if index_name in names:
        return None
    return {"missing": True}


def _index_stats(index_status: dict) -> dict:
    return index_status["status"]


def _pack_f32_le(values: list[float]) -> str:
    return base64.b64encode(struct.pack(f"<{len(values)}f", *values)).decode("ascii")


def _ready_index(
    stateful_api,
    table_name: str,
    index_name: str,
    *,
    expected_docs: int,
    not_incarnation: str | None = None,
) -> dict | None:
    try:
        index_info = stateful_api.get_index(table_name, index_name)
    except Exception:
        return None
    stats = ready_index_status(index_info, until="complete", require_query_fresh=True)
    if stats is None:
        return None
    if not_incarnation is not None and stats.get("incarnation") == not_incarnation:
        return None
    total_indexed = stats.get("total_indexed", stats.get("doc_count", 0))
    if total_indexed < expected_docs:
        return None
    return stats


def _ready_algebraic_index(
    stateful_api, table_name: str, index_name: str
) -> dict | None:
    try:
        index_info = stateful_api.get_index(table_name, index_name)
    except Exception:
        return None
    return ready_index_status(index_info, until="complete", require_query_fresh=True)


def _algebraic_aggregations(stateful_api, table_name: str) -> dict:
    result = stateful_api.query_table(
        table_name,
        {
            "limit": 1,
            "aggregations": {
                "amount_sum": {"type": "sum", "field": "amount"},
                "category_terms": {"type": "terms", "field": "category", "size": 10},
            },
        },
    )
    responses = result.get("responses", [result])
    assert responses
    return responses[0].get("aggregations", {})


def test_ready_index_status_uses_current_milestones_and_v03_observations():
    ready_status = {
        "status": {
            "rebuilding": False,
            "dense_publish_pending": False,
            "replay_catch_up_required": False,
            "catch_up_active": False,
            "readiness": {
                "state": "queryable_partial",
                "queryable": True,
                "complete": False,
                "pending_reasons": ["coverage"],
            },
            "milestones": {
                "queryable": {"reached": True, "blockers": []},
                "complete": {"reached": False, "blockers": ["source_coverage"]},
            },
            "coverage": {
                "observation_complete": True,
                "config_mismatch_group_count": 0,
            },
        }
    }
    # Current queryability remains authoritative while later work is active.
    ready_status["status"]["rebuilding"] = True
    ready_status["status"]["dense_publish_pending"] = True
    ready_status["status"]["replay_catch_up_required"] = True
    ready_status["status"]["catch_up_active"] = True
    assert ready_index_status(ready_status, until="queryable") is ready_status["status"]
    assert ready_index_status(ready_status, until="complete") is None

    serviceable_repair = json.loads(json.dumps(ready_status))
    serviceable_repair["status"]["repair"] = {
        "state": "rebuilding",
        "action_required": False,
        "blocks_queryable": False,
        "blocks_complete": True,
    }
    assert (
        ready_index_status(serviceable_repair, until="queryable")
        is serviceable_repair["status"]
    )

    failed_current = json.loads(json.dumps(ready_status))
    failed_current["status"]["readiness"]["state"] = "failed"
    assert ready_index_status(failed_current, until="queryable") is None

    complete_status = json.loads(json.dumps(ready_status))
    complete_status["status"]["rebuilding"] = False
    complete_status["status"]["dense_publish_pending"] = False
    complete_status["status"]["replay_catch_up_required"] = False
    complete_status["status"]["catch_up_active"] = False
    complete_status["status"]["readiness"]["state"] = "ready"
    complete_status["status"]["readiness"]["complete"] = True
    complete_status["status"]["milestones"]["complete"] = {
        "reached": True,
        "blockers": [],
    }
    assert (
        ready_index_status(complete_status, until="complete")
        is complete_status["status"]
    )

    current = json.loads(json.dumps(complete_status))
    observation = current["status"].pop("readiness")
    current["status"].update(readiness_state=observation["state"], pending_reasons=[])
    assert ready_index_status(current, until="complete") is current["status"]
    current["status"].update(published_revision=10, target_revision=11)
    assert ready_index_status(current, until="complete") is None

    canonical_without_receipt = json.loads(json.dumps(complete_status))
    assert (
        ready_index_status(canonical_without_receipt, until="complete")
        is canonical_without_receipt["status"]
    )

    canonical_with_receipt = json.loads(json.dumps(complete_status))
    canonical_with_receipt["status"]["readiness"].update(
        incarnation="g-0000000000000001",
        published_revision=12,
        target_revision=12,
        pending_reasons=[],
    )
    assert (
        ready_index_status(canonical_with_receipt, until="complete")
        is canonical_with_receipt["status"]
    )

    stale_receipt = json.loads(json.dumps(canonical_with_receipt))
    stale_receipt["status"]["readiness"]["published_revision"] = 11
    assert ready_index_status(stale_receipt, until="complete") is None

    for malformed in (None, "ready", [], True):
        invalid = json.loads(json.dumps(complete_status))
        invalid["status"]["readiness"] = malformed
        with pytest.raises(IndexReadinessProtocolError, match="status.readiness"):
            ready_index_status(invalid, until="complete")

    for field, value in (
        ("state", "future_state"),
        ("queryable", 1),
        ("complete", None),
        ("pending_reasons", "none"),
        ("published_revision", True),
        ("target_revision", "12"),
    ):
        invalid = json.loads(json.dumps(canonical_with_receipt))
        invalid["status"]["readiness"][field] = value
        with pytest.raises(IndexReadinessProtocolError, match=field):
            ready_index_status(invalid, until="complete")

    for missing_field in ("published_revision", "target_revision"):
        invalid = json.loads(json.dumps(canonical_with_receipt))
        invalid["status"]["readiness"].pop(missing_field)
        with pytest.raises(IndexReadinessProtocolError, match="provided together"):
            ready_index_status(invalid, until="complete")

    legacy_ready = json.loads(json.dumps(complete_status))
    del legacy_ready["status"]["milestones"]
    assert ready_index_status(legacy_ready, until="complete") is legacy_ready["status"]
    assert ready_index_status(legacy_ready, until="queryable") is legacy_ready["status"]
    missing_observation = json.loads(json.dumps(legacy_ready))
    del missing_observation["status"]["readiness"]
    missing_observation["status"]["backfill_state"] = "ready"
    assert ready_index_status(missing_observation, until="complete") is None
    assert ready_index_status(missing_observation, until="queryable") is None
    legacy_not_queryable = json.loads(json.dumps(legacy_ready))
    legacy_not_queryable["status"]["readiness"]["queryable"] = False
    assert ready_index_status(legacy_not_queryable, until="queryable") is None

    stale_incarnation = json.loads(json.dumps(legacy_ready))
    stale_incarnation["status"]["coverage"]["observation_complete"] = False
    stale_incarnation["status"]["coverage"]["config_mismatch_group_count"] = 1
    assert ready_index_status(stale_incarnation, until="complete") is None

    rebuilding = json.loads(json.dumps(legacy_ready))
    rebuilding["status"]["repair"] = {"state": "rebuilding", "action_required": False}
    assert ready_index_status(rebuilding, until="complete") is None

    for backfill_state in ("running", "retrying", "degraded", "failed"):
        incomplete = json.loads(json.dumps(legacy_ready))
        incomplete["status"]["backfill_state"] = backfill_state
        assert ready_index_status(incomplete, until="complete") is None

    complete = json.loads(json.dumps(legacy_ready))
    complete["status"]["backfill_state"] = "ready"
    assert ready_index_status(complete, until="complete") is complete["status"]

    for field, value in (
        ("error", "load failed: UnsupportedVersion"),
        ("backfill_state", "failed"),
        ("backfill_state", "running"),
        ("backfill_state", "retrying"),
        ("repair_degraded", True),
        ("repair_summary_ready", False),
        ("repair_issue_count", 1),
    ):
        terminal = json.loads(json.dumps(legacy_ready))
        terminal["status"][field] = value
        assert ready_index_status(terminal, until="complete") is None


def _retrying_partial_index(
    stateful_api, table_name: str, index_name: str, *, expected_docs: int
) -> dict | None:
    try:
        stats = _index_stats(stateful_api.get_index(table_name, index_name))
    except Exception:
        return None
    enrichment = stats.get("enrichment_runtime")
    if not isinstance(enrichment, dict):
        return None
    total_indexed = int(stats.get("total_indexed", stats.get("doc_count", 0)))
    if not stats.get("backfill_active", False):
        return None
    if stats.get("backfill_state") != "retrying":
        return None
    if float(stats.get("backfill_progress", 1.0)) >= 1.0:
        return None
    if total_indexed >= expected_docs:
        return None
    if int(enrichment.get("error_count", 0)) == 0:
        return None
    if int(enrichment.get("retryable_error_count", 0)) == 0:
        return None
    if not enrichment.get("retrying", False):
        return None
    if enrichment.get("worker_failed", False):
        return None
    return stats


def test_table_index_lifecycle(table_api):
    table_name = f"index_lifecycle_{time.time_ns()}"
    created = table_api.create_table(table_name)
    assert _table_name(created) == table_name
    assert "full_text_index_v0" in created["indexes"]
    _assert_table_index_lifecycle(table_api, table_api, table_name)


@both_replication_backends
def test_distributed_table_index_lifecycle(
    three_by_three_backup_cluster, monkeypatch, request
):
    cluster = three_by_three_backup_cluster
    monkeypatch.setenv("ANTFLY_STATEFUL_URL", cluster.data_urls[0])
    monkeypatch.setenv("ANTFLY_STATEFUL_API_ROOT", "/db/v1")
    writer = request.getfixturevalue("stateful_api")
    observer = type(writer)(writer.s, cluster.data_api_urls[1], None)
    table_name = f"distributed_index_lifecycle_{time.time_ns()}"

    created = _create_cluster_table_when_admitted(
        cluster, writer.s, table_name, {"num_shards": 1}
    )
    assert _table_name(created) == table_name
    assert "full_text_index_v0" in created["indexes"]
    assert wait_until(
        lambda: cluster.fully_replicated_topology(table_name, shard_count=1),
        timeout_s=90,
        interval_s=0.5,
    ), cluster.debug_logs()

    try:
        assert wait_until(
            lambda: _index_exists(observer, table_name, "full_text_index_v0"),
            timeout_s=30,
            interval_s=0.5,
        ), "the observer never listed the built-in index"
        _assert_table_index_lifecycle(writer, observer, table_name)
    except (AssertionError, requests.RequestException) as exc:
        raise AssertionError(f"{exc}\n{cluster.debug_logs()}") from exc


def _assert_table_index_lifecycle(writer, observer, table_name):
    index_name = "embed_idx"
    indexes = observer.list_indexes(table_name)
    assert "full_text_index_v0" in _index_names(indexes)

    full_text = observer.get_index(table_name, "full_text_index_v0")
    assert full_text["config"]["name"] == "full_text_index_v0"

    created_index = writer.create_index(
        table_name,
        index_name,
        {
            "name": index_name,
            "type": "embeddings",
            "external": True,
            "dimension": 384,
        },
    )
    assert_created_index(created_index, index_name, "embeddings")

    assert (
        wait_until(
            lambda: _index_exists(observer, table_name, index_name),
            timeout_s=30.0,
            interval_s=0.5,
        )
        is not None
    )

    embed_index = observer.get_index(table_name, index_name)
    assert embed_index["config"]["name"] == index_name
    assert embed_index["config"]["type"] == "embeddings"

    deleted = writer.delete_index(table_name, index_name)
    assert deleted == {}

    assert (
        wait_until(
            lambda: _index_missing(observer, table_name, index_name),
            timeout_s=30.0,
            interval_s=0.5,
        )
        is not None
    )

    try:
        observer.get_index(table_name, index_name)
    except requests.HTTPError as exc:
        assert exc.response is not None
        assert exc.response.status_code == 404
    else:
        raise AssertionError("expected deleted index lookup to return 404")


def test_stateful_table_accepts_public_full_text_create_index(stateful_api):
    table_name = f"public_full_text_{time.time_ns()}"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert _table_name(created) == table_name

    assert_created_index(
        stateful_api.create_index(
            table_name,
            "search_idx",
            {
                "name": "search_idx",
                "type": "full_text",
            },
        ),
        "search_idx",
        "full_text",
    )

    detail = stateful_api.get_index(table_name, "search_idx")
    assert detail["config"]["name"] == "search_idx"
    assert detail["config"]["type"] == "full_text"


@pytest.mark.fresh_antfly_process
def test_stateful_managed_algebraic_generation_rebuild_catches_up_and_reopens(
    stateful_api,
):
    table_name = f"managed_algebraic_generation_{time.time_ns()}"
    index_name = "analytics_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert _table_name(created) == table_name
    stateful_api.update_schema(
        table_name,
        {
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            "category": {"type": "keyword"},
                            "amount": {"type": "number"},
                        },
                    }
                }
            },
        },
    )
    initial = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {"category": "tools", "amount": 3},
            "doc:b": {"category": "books", "amount": 5},
        },
        sync_level="write",
    )
    assert initial["inserted"] == 2

    assert_created_index(
        stateful_api.create_index(
            table_name,
            index_name,
            {
                "name": index_name,
                "type": "algebraic",
                "derive_from_schema": True,
            },
        ),
        index_name,
        "algebraic",
    )
    # This write lands after admission while the snapshot generation may still
    # be building. Durable replay must carry it into the activated generation.
    concurrent = stateful_api.batch_write(
        table_name,
        inserts={"doc:c": {"category": "tools", "amount": 7}},
        sync_level="write",
    )
    assert concurrent["inserted"] == 1

    ready = wait_until(
        lambda: _ready_algebraic_index(stateful_api, table_name, index_name),
        timeout_s=60.0,
        interval_s=0.25,
    )
    assert ready is not None, (
        json.dumps(
            stateful_api.get_index(table_name, index_name),
            indent=2,
            sort_keys=True,
        )
        + "\nserver logs:\n"
        + stateful_api.debug_logs()
    )
    aggregations = _algebraic_aggregations(stateful_api, table_name)
    assert aggregations["amount_sum"]["value"] == 15
    assert {
        bucket["key"]: bucket["doc_count"]
        for bucket in aggregations["category_terms"]["buckets"]
    } == {"books": 1, "tools": 2}

    assert stateful_api.supports_restart
    stateful_api.restart_server()
    reopened = wait_until(
        lambda: _ready_algebraic_index(stateful_api, table_name, index_name),
        timeout_s=60.0,
        interval_s=0.25,
    )
    assert reopened is not None, json.dumps(
        stateful_api.get_index(table_name, index_name),
        indent=2,
        sort_keys=True,
    )
    reopened_aggregations = _algebraic_aggregations(stateful_api, table_name)
    assert reopened_aggregations == aggregations


def test_stateful_table_registers_public_artifact_enrichment_for_default_full_text(
    stateful_api,
):
    table_name = f"artifact_enrichment_{time.time_ns()}"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert _table_name(created) == table_name

    with pytest.raises(requests.HTTPError) as exc_info:
        stateful_api.put(
            f"/tables/{table_name}/artifacts/invalid_chunks_v1/enrichment",
            {
                "kind": "chunk",
                "chunk_size": 512,
                "full_text_index": True,
            },
        )
    assert exc_info.value.response.status_code == 400

    with pytest.raises(requests.HTTPError) as exc_info:
        stateful_api.put(
            f"/tables/{table_name}/artifacts/orphan_chunks_v1/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": "missing_units_v1",
                "field": "text",
                "chunk_size": 512,
                "full_text_index": True,
            },
        )
    assert exc_info.value.response.status_code == 400

    assert (
        stateful_api.put(
            f"/tables/{table_name}/artifacts/document_units_v1/enrichment",
            {
                "kind": "asset",
                "field": "url",
                "content_type": "application/json",
                "producer": {"type": "document_extraction", "config": {}},
            },
        )
        == {}
    )
    assert (
        stateful_api.put(
            f"/tables/{table_name}/artifacts/document_chunks_v1/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": "document_units_v1",
                "field": "text",
                "chunk_size": 512,
                "chunk_overlap": 50,
                "full_text_index": True,
            },
        )
        == {}
    )

    detail = stateful_api.get_index(table_name, "full_text_index_v0")
    assert detail["config"]["name"] == "full_text_index_v0"
    assert detail["config"]["type"] == "full_text"

    table = stateful_api.get_table(table_name)
    encoded_detail = json.dumps(table, sort_keys=True)
    assert "document_units_v1" in encoded_detail
    assert "document_chunks_v1" in encoded_detail
    assert "full_text_index" in encoded_detail

    path = f"/tables/{table_name}/artifacts/document_chunks_v1/enrichment"
    replacement = {
        "kind": "chunk",
        "source_artifact_name": "document_units_v1",
        "field": "text",
        "chunk_size": 256,
        "chunk_overlap": 25,
        "full_text_index": True,
    }
    assert stateful_api.put(path, replacement) == {}
    replaced = stateful_api.get_table(table_name)
    replaced_detail = json.dumps(replaced, sort_keys=True)
    assert '"chunk_size": 256' in replaced_detail
    assert '"chunk_overlap": 25' in replaced_detail

    with pytest.raises(requests.HTTPError) as exc_info:
        stateful_api.delete(
            f"/tables/{table_name}/artifacts/document_units_v1/enrichment"
        )
    assert exc_info.value.response.status_code == 409

    decoded_name = "document chunks v2"
    assert (
        stateful_api.put(
            f"/tables/{table_name}/artifacts/{quote(decoded_name, safe='')}/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": "document_units_v1",
                "field": "text",
                "chunk_size": 128,
                "chunk_overlap": 10,
            },
        )
        == {}
    )
    decoded_table = stateful_api.get_table(table_name)
    decoded_detail = json.dumps(decoded_table, sort_keys=True)
    assert decoded_name in decoded_detail
    assert quote(decoded_name, safe="") not in decoded_detail

    # The default index still consumes this producer. Neither turning off
    # publication nor deleting the producer may leave orphaned postings.
    disabled = stateful_api._request(
        "PUT", path, {**replacement, "full_text_index": False}
    )
    assert disabled.status_code == 409, disabled.text
    assert disabled.json()["error"] == "artifact_producer_in_use"
    assert disabled.json()["retryable"] is False
    removed = stateful_api._request("DELETE", path)
    assert removed.status_code == 409, removed.text
    assert "artifact dependency" in removed.text
    stateful_api.delete_index(table_name, "full_text_index_v0")
    assert stateful_api.delete(path) == {}
    assert (
        stateful_api.delete(
            f"/tables/{table_name}/artifacts/{quote(decoded_name, safe='')}/enrichment"
        )
        == {}
    )
    assert (
        stateful_api.delete(
            f"/tables/{table_name}/artifacts/document_units_v1/enrichment"
        )
        == {}
    )


def test_stateful_table_cleans_document_full_text_inline_enrichments_on_index_delete(
    stateful_api,
):
    table_name = f"document_full_text_inline_{time.time_ns()}"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert _table_name(created) == table_name

    assert_created_index(
        stateful_api.create_index(
            table_name,
            "document_text",
            {
                "name": "document_text",
                "type": "full_text",
                "artifact_name": "document_chunks_v1",
                "enrichments": [
                    {
                        "name": "document_units_v1",
                        "kind": "asset",
                        "field": "url",
                        "content_type": "application/json",
                        "producer": {"type": "document_extraction", "config": {}},
                    },
                    {
                        "name": "document_chunks_v1",
                        "kind": "chunk",
                        "source_artifact_name": "document_units_v1",
                        "field": "text",
                        "chunk_size": 512,
                        "chunk_overlap": 50,
                    },
                ],
            },
        ),
        "document_text",
        "full_text",
    )

    index = stateful_api.get_index(table_name, "document_text")
    detail = json.dumps(index, sort_keys=True)
    assert "document_units_v1" in detail
    assert "document_chunks_v1" in detail

    assert stateful_api.delete_index(table_name, "document_text") == {}
    table = stateful_api.get_table(table_name)
    enrichment_names = {
        enrichment["name"] for enrichment in table.get("artifact_enrichments", [])
    }
    assert "document_units_v1" not in enrichment_names
    assert "document_chunks_v1" not in enrichment_names

    # Exercise the first post-delete write through the same resident writer.
    # A dangling generated-enrichment target must not retain full-index debt.
    batch = stateful_api.batch_write(
        table_name,
        inserts={"doc:after-delete": {"body": "index and inline producers are gone"}},
        sync_level="full_index",
    )
    assert batch["status"] == "committed"
    assert batch["inserted"] == 1


def test_stateful_external_embeddings_index_detail_supports_packed_ingest_and_query(
    stateful_api,
):
    table_name = f"stateful_external_embeddings_{time.time_ns()}"
    index_name = "semantic_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        stateful_api.create_index(
            table_name,
            index_name,
            {
                "name": index_name,
                "type": "embeddings",
                "external": True,
                "dimension": 3,
            },
        ),
        index_name,
        "embeddings",
    )

    detail = wait_until(
        lambda: (
            current
            if (current := stateful_api.get_index(table_name, index_name))
            .get("config", {})
            .get("name")
            == index_name
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert detail is not None
    assert detail["config"]["name"] == index_name

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "alpha",
                "_embeddings": {
                    index_name: _pack_f32_le([1.0, 0.0, 0.0]),
                },
            },
            "doc:b": {
                "title": "beta",
                "_embeddings": {
                    index_name: _pack_f32_le([0.0, 1.0, 0.0]),
                },
            },
            "doc:c": {
                "title": "gamma",
                "_embeddings": {
                    index_name: _pack_f32_le([0.0, 0.0, 1.0]),
                },
            },
        },
        sync_level="write",
    )
    assert batch["inserted"] == 3

    ready = wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=3),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert ready is not None, json.dumps(
        stateful_api.get_index(table_name, index_name), indent=2, sort_keys=True
    )

    result = wait_until(
        lambda: (
            current
            if (
                (
                    current := stateful_api.query_table(
                        table_name,
                        {
                            "embeddings": {
                                index_name: _pack_f32_le([1.0, 0.0, 0.0]),
                            },
                            "indexes": [index_name],
                            "limit": 3,
                        },
                    )
                )
                .get("responses", [{}])[0]
                .get("hits", {})
                .get("hits")
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert result is not None

    hits = result["responses"][0]["hits"]["hits"]
    assert hits[0]["_id"] == "doc:a"

    # Serving counts are monotonic only without reducing source mutations.
    # Poll during async deletion, then require exact lower counts and matching
    # query results in the same incarnation, including the valid empty index.
    incarnation = ready["incarnation"]
    for deleted, remaining in ((["doc:a", "doc:b"], {"doc:c"}), (["doc:c"], set())):
        stateful_api.batch_write(table_name, deletes=deleted, sync_level="write")
        latest = {}

        def deletion_published():
            nonlocal latest
            latest = stateful_api.get_index(table_name, index_name)
            status = ready_index_status(
                latest, until="complete", require_query_fresh=True
            )
            if status is None or status.get("searchable_vectors") != len(remaining):
                return None
            assert status["incarnation"] == incarnation
            return status

        assert wait_until(deletion_published, timeout_s=30.0, interval_s=0.05), (
            json.dumps(latest, indent=2, sort_keys=True)
        )
        after_delete = stateful_api.query_table(
            table_name,
            {
                "embeddings": {index_name: _pack_f32_le([1.0, 0.0, 0.0])},
                "indexes": [index_name],
                "limit": 3,
            },
        )
        assert {
            hit["_id"] for hit in after_delete["responses"][0]["hits"]["hits"]
        } == remaining


def test_concurrent_insert_delete_publications_match_search_results(stateful_api):
    """Status must report reductions, not the maximum count ever observed."""
    table = f"publication_ordering_{time.time_ns()}"
    dense = "semantic"
    text = "full_text_index_v0"
    stateful_api.create_table(table, num_shards=1)
    stateful_api.create_index(
        table, dense, {"type": "embeddings", "external": True, "dimension": 3}
    )
    packed = _pack_f32_le([1.0, 0.0, 0.0])

    def document():
        return {"body": "publication regression", "_embeddings": {dense: packed}}

    expected = {f"initial:{i}" for i in range(12)}
    stateful_api.batch_write(
        table, inserts={key: document() for key in expected}, sync_level="write"
    )
    incarnations = {}
    last_details = {}

    def exact_publication():
        statuses = {}
        for name in (dense, text):
            before = time.monotonic()
            detail = stateful_api.get_index(table, name)
            last_details[name] = detail
            assert time.monotonic() - before < 5.0, detail
            status = ready_index_status(
                detail, until="complete", require_query_fresh=True
            )
            if status is None:
                return None
            if name in incarnations:
                assert status["incarnation"] == incarnations[name]
            count = status.get("total_indexed", status.get("doc_count"))
            if count != len(expected):
                return None
            statuses[name] = status
        return statuses

    initial = wait_until(exact_publication, timeout_s=30, interval_s=0.05)
    if initial is None:
        raise AssertionError(
            json.dumps(
                {"indexes": last_details, "logs": stateful_api.debug_logs()}, indent=2
            )
        )
    incarnations = {name: status["incarnation"] for name, status in initial.items()}
    for iteration in range(3):
        deleted = sorted(expected)[:3]
        added = f"added:{iteration}"
        barrier = threading.Barrier(2)

        def commit(payload):
            # Independent HTTP connections: the shared fixture intentionally
            # serializes its Session and would hide concurrent commit delivery.
            barrier.wait(timeout=10)
            response = requests.post(
                f"{stateful_api.url}/tables/{table}/batch",
                json={**payload, "sync_level": "write"},
                timeout=30,
            )
            assert response.ok, response.text

        with ThreadPoolExecutor(max_workers=2) as pool:
            writes = [
                pool.submit(commit, {"deletes": deleted}),
                pool.submit(commit, {"inserts": {added: document()}}),
            ]
            for write in writes:
                write.result(timeout=35)
        expected.difference_update(deleted)
        expected.add(added)
        assert wait_until(exact_publication, timeout_s=30, interval_s=0.05), {
            name: stateful_api.get_index(table, name) for name in (dense, text)
        }
        for payload in (
            {"indexes": [dense], "embeddings": {dense: packed}, "limit": 100},
            {
                "indexes": [text],
                "full_text_search": {"field": "body", "match": "publication"},
                "limit": 100,
            },
        ):
            assert (
                set(_response_hit_ids(stateful_api.query_table(table, payload)))
                == expected
            )


def test_stateful_back_to_back_external_embedding_indexes_admit_immediate_batch(
    stateful_api,
):
    table_name = f"stateful_external_embeddings_online_admission_{time.time_ns()}"
    index_names = ("vectors_one", "vectors_two")
    vector = [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7]

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    for index_name in index_names:
        # Do not wait for runtime readiness between creates. The regression
        # requires each short write-capability admission to complete while the
        # prior index can still have background lifecycle work queued.
        assert_created_index(
            stateful_api.post(
                f"/tables/{table_name}/indexes/{index_name}",
                {
                    "type": "embeddings",
                    "external": True,
                    "dimension": len(vector),
                    "distance_metric": "cosine",
                },
            ),
            index_name,
            "embeddings",
        )

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "content": "one document, two vectors",
                "_embeddings": {index_name: vector for index_name in index_names},
            }
        },
        sync_level="full_index",
    )
    assert batch["status"] == "committed"
    assert batch["inserted"] == 1

    for index_name in index_names:
        ready = wait_until(
            lambda index_name=index_name: _ready_index(
                stateful_api,
                table_name,
                index_name,
                expected_docs=1,
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        assert ready is not None, json.dumps(
            stateful_api.get_index(table_name, index_name),
            indent=2,
            sort_keys=True,
        )
        assert int(ready.get("total_indexed", ready.get("doc_count", 0))) == 1

        result = stateful_api.query_table(
            table_name,
            {
                "embeddings": {index_name: vector},
                "indexes": [index_name],
                "limit": 5,
            },
        )
        assert _response_hit_ids(result) == ["doc:a"]


@pytest.mark.parametrize("chunked", [False, True], ids=["document", "chunked"])
def test_field_embeddings_ready_with_missing_source(
    backup_api, openai_embedder, chunked
):
    table = f"optional_field_{time.time_ns()}"
    index = "body_vectors"
    backup_api.create_table(table, num_shards=1)
    config = {
        "type": "embeddings",
        "field": "body",
        "dimension": 3,
        "embedder": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": openai_embedder,
        },
    }
    if chunked:
        config["chunker"] = {
            "provider": "antfly",
            "model": "fixed",
            "text": {"target_tokens": 64, "overlap_tokens": 0},
        }
    backup_api.create_index(table, index, config)
    backup_api.batch_write(
        table,
        inserts={
            "a": {"body": "alpha"},
            "b": {"body": "beta"},
            "c": {"title": "no body"},
        },
        sync_level="write",
    )
    ready = wait_until(
        lambda: _ready_index(backup_api, table, index, expected_docs=2),
        timeout_s=30.0,
        interval_s=0.25,
    )
    assert ready is not None, backup_api.get_index(table, index)
    assert ready["readiness_state"] == "ready"
    assert ready["pending_reasons"] == []
    coverage = ready["source_coverage"]
    assert coverage["policy"] == "partial"
    assert coverage["total"] == 3
    assert coverage["covered"] == 2
    assert coverage["skipped"] == 1
    assert coverage["failed"] == 0
    assert coverage["healthy"] is True
    result = backup_api.query_table(
        table, {"semantic_search": "alpha", "indexes": [index], "limit": 3}
    )
    hits = result["responses"][0]["hits"]["hits"]
    source_ids = {
        hit.get("hierarchy", {}).get("parent_doc_key") or hit["_id"] for hit in hits
    }
    assert source_ids == {"a", "b"}, hits


def test_stateful_managed_embeddings_replay_tail_converges_without_probe_write(
    stateful_api,
    openai_embedder,
):
    """A field-less write tail must not leave public replay status idle-behind."""
    table_name = f"stateful_managed_embeddings_replay_tail_{time.time_ns()}"
    index_name = "semantic_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        stateful_api.create_index(
            table_name,
            index_name,
            {
                "name": index_name,
                "type": "embeddings",
                "field": "semantic_content",
                "coverage_policy": "strict",
                "dimension": 3,
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": openai_embedder,
                },
            },
        ),
        index_name,
        "embeddings",
    )
    assert wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=0),
        timeout_s=10.0,
        interval_s=0.1,
    )

    semantic_batch = stateful_api.batch_write(
        table_name,
        inserts={
            f"doc:{i}": {
                "content": f"semantic document {i}",
                "semantic_content": f"unique semantic payload {i}",
            }
            for i in range(6)
        },
        sync_level="write",
    )
    assert semantic_batch["inserted"] == 6

    # End the burst with committed records that have no work for this index.
    # The test intentionally issues no later write or explicit catch-up request.
    plain_batch = stateful_api.batch_write(
        table_name,
        inserts={
            f"plain:{i}": {"content": f"plain trailing document {i}"} for i in range(3)
        },
        sync_level="write",
    )
    assert plain_batch["inserted"] == 3

    latest_status: dict | None = None

    def converged_replay_status() -> dict | None:
        nonlocal latest_status
        latest_status = _index_stats(stateful_api.get_index(table_name, index_name))
        applied = int(latest_status.get("replay_applied_sequence", 0))
        target = int(latest_status.get("replay_target_sequence", 0))
        indexed = int(
            latest_status.get("total_indexed", latest_status.get("doc_count", 0))
        )
        source_coverage = latest_status.get("source_coverage") or {}
        if (
            indexed < 6
            or applied < target
            or latest_status.get("replay_catch_up_required") is not False
            or latest_status.get("catch_up_active") is not False
            or latest_status.get("catch_up_phase") != "idle"
            # Replay can settle just before the native exact-vector
            # generation publishes. That short finalization window is real
            # readiness work and correctly keeps backfill_active true; wait
            # for the complete public lifecycle edge instead of asserting on
            # the first replay-only snapshot.
            or latest_status.get("backfill_active") is not False
            or source_coverage.get("observation_complete") is not True
        ):
            return None
        return latest_status

    converged = wait_until(converged_replay_status, timeout_s=12.0, interval_s=0.1)
    assert converged is not None, json.dumps(latest_status, indent=2, sort_keys=True)

    # The strict policy reports the three field-less documents as
    # settled but uncovered. It must not rewrite the authoritative replay
    # ledger into fake pending work or imply that a worker is still active.
    source_coverage = converged["source_coverage"]
    assert source_coverage["policy"] == "strict"
    assert source_coverage["observation_complete"] is True
    assert source_coverage["complete"] is False
    assert source_coverage["total"] == 9
    assert source_coverage["covered"] == 6
    assert source_coverage["skipped"] == 3
    assert source_coverage["failed"] == 0
    assert source_coverage["pending"] == 0
    assert source_coverage["healthy"] is False
    assert source_coverage["degraded"] is True
    assert converged["backfill_active"] is False
    assert converged["rebuilding"] is False
    assert converged["backfill_progress"] == pytest.approx(1.0)
    assert converged["backfill_state"] == "degraded"


def test_stateful_managed_embeddings_delete_recreate_recovers_after_rate_limited_enrichment(
    single_item_enrichment_batches,
    stateful_api,
    rate_limited_openai_embedder,
):
    table_name = f"stateful_rate_limited_managed_embeddings_{time.time_ns()}"
    index_name = "semantic_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    index_payload = {
        "name": index_name,
        "type": "embeddings",
        "field": "body",
        "dimension": 3,
        "embedder": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": rate_limited_openai_embedder.url,
        },
    }

    assert_created_index(
        stateful_api.create_index(table_name, index_name, index_payload),
        index_name,
        "embeddings",
    )
    initial = wait_until(
        # A metadata snapshot can expose the index config before the table's
        # shard topology and runtime observation arrive. Do not begin the
        # rate-limit scenario from that config-only response: it has an empty
        # shard_status and cannot prove that the managed worker is running.
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=0),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert initial is not None
    initial_incarnation = initial["incarnation"]

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "alpha",
                "body": "alpha concept overview",
            },
            "doc:b": {
                "title": "beta",
                "body": "beta architecture notes",
            },
            "doc:c": {
                "title": "gamma",
                "body": "gamma implementation details",
            },
        },
        sync_level="write",
    )
    assert batch["inserted"] == 3

    partial = wait_until(
        lambda: (
            stats
            if (stats := rate_limited_openai_embedder.stats())["rate_limited_requests"]
            > 0
            and stats["successful_requests"] >= 1
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert partial is not None

    rate_limited_openai_embedder.allow_all_requests()

    # Make the dangerous predecessor state deterministic: the deleted
    # incarnation is fully complete and therefore attractive to a status
    # waiter if a late same-name publication is allowed to cross the recreate
    # fence. Recovery must prove the newly created incarnation explicitly.
    assert (
        wait_until(
            lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=3),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )

    assert stateful_api.delete_index(table_name, index_name) == {}
    assert (
        wait_until(
            lambda: _index_missing(stateful_api, table_name, index_name),
            timeout_s=30.0,
            interval_s=0.5,
        )
        is not None
    )

    assert_created_index(
        stateful_api.create_index(table_name, index_name, index_payload),
        index_name,
        "embeddings",
    )

    recovered = wait_until(
        lambda: _ready_index(
            stateful_api,
            table_name,
            index_name,
            expected_docs=3,
            not_incarnation=initial_incarnation,
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    recovery_debug = {
        "index": stateful_api.get_index(table_name, index_name),
        "embedder": rate_limited_openai_embedder.stats(),
    }
    assert recovered is not None, json.dumps(recovery_debug, indent=2, sort_keys=True)

    def semantic_query(query: str) -> dict:
        return stateful_api.query_table(
            table_name,
            {
                "semantic_search": query,
                "indexes": [index_name],
                "limit": 3,
            },
        )

    # Runtime readiness and query-serving publication are adjacent but
    # deliberately distinct snapshots. Honor the API's structured retryable
    # 503 contract at this final boundary. The first successful response is
    # still asserted immediately so polling cannot hide missing or misranked
    # results.
    alpha_query = wait_until(
        lambda: semantic_query("alpha concept"),
        timeout_s=30.0,
        interval_s=0.25,
    )
    assert alpha_query is not None
    alpha_hits = alpha_query["responses"][0]["hits"]["hits"]
    assert alpha_hits[0]["_id"] == "doc:a"

    beta_query = wait_until(
        lambda: semantic_query("beta architecture"),
        timeout_s=30.0,
        interval_s=0.25,
    )
    assert beta_query is not None
    beta_hits = beta_query["responses"][0]["hits"]["hits"]
    assert beta_hits[0]["_id"] == "doc:b"


def test_stateful_drop_tables_with_pending_enrichment_preserves_unrelated_owner(
    single_item_enrichment_batches,
    stateful_api,
    rate_limited_openai_embedder,
):
    hot_tables = [f"stateful_drop_pending_{time.time_ns()}_{i}" for i in range(3)]
    survivor = f"stateful_drop_survivor_{time.time_ns()}"
    created_tables = {*hot_tables, survivor}
    index_name = "semantic_idx"
    index_payload = {
        "name": index_name,
        "type": "embeddings",
        "field": "body",
        "dimension": 3,
        "embedder": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": rate_limited_openai_embedder.url,
        },
    }

    try:
        for table_name in [*hot_tables, survivor]:
            created = stateful_api.create_table(table_name, num_shards=1)
            assert created["name"] == table_name
        rate_limited_openai_embedder.allow_all_requests()
        for table_name in hot_tables:
            assert_created_index(
                stateful_api.create_index(table_name, index_name, index_payload),
                index_name,
                "embeddings",
            )
            assert wait_until(
                lambda table_name=table_name: _ready_index(
                    stateful_api, table_name, index_name, expected_docs=0
                ),
                timeout_s=30.0,
                interval_s=0.1,
            )
        rate_limited_openai_embedder.deny_requests()

        docs = {
            f"doc:{i:02d}": {
                "title": f"pending document {i}",
                "body": f"rate limited semantic payload {i}",
            }
            for i in range(24)
        }
        for table_name in hot_tables:
            batch = stateful_api.batch_write(
                table_name,
                inserts=docs,
                sync_level="write",
            )
            assert batch["inserted"] == len(docs)

        pending_statuses: dict[str, dict] = {}

        def pending_work_observed() -> dict | None:
            stats = rate_limited_openai_embedder.stats()
            for table_name in hot_tables:
                try:
                    detail = stateful_api.get_index(table_name, index_name)
                except requests.RequestException:
                    continue
                pending_statuses[table_name] = detail
            if stats["rate_limited_requests"] == 0 or len(pending_statuses) != len(
                hot_tables
            ):
                return None
            # Coverage counters are nullable until the runtime has published
            # convergence authority. Treat that transitional state as "keep
            # waiting"; it is not a zero count and must not abort the poll.
            pending_counts = [
                detail.get("status", {}).get("coverage", {}).get("pending")
                for detail in pending_statuses.values()
            ]
            if not all(
                isinstance(pending, int)
                and not isinstance(pending, bool)
                and pending > 0
                for pending in pending_counts
            ):
                return None
            return {"embedder": stats, "indexes": pending_statuses.copy()}

        observed = wait_until(
            pending_work_observed,
            timeout_s=30.0,
            interval_s=0.1,
        )
        assert observed is not None, json.dumps(
            {
                "embedder": rate_limited_openai_embedder.stats(),
                "indexes": pending_statuses,
            },
            indent=2,
            sort_keys=True,
        )

        for table_name in hot_tables:
            stateful_api.delete_table(table_name)

        def dropped_tables_are_absent() -> dict | None:
            try:
                names = {table["name"] for table in stateful_api.get("/tables")}
            except requests.RequestException:
                return None
            return {"tables": names} if not names.intersection(hot_tables) else None

        assert wait_until(
            dropped_tables_are_absent,
            timeout_s=30.0,
            interval_s=0.1,
        )

        survivor_batch = stateful_api.batch_write(
            survivor,
            inserts={"doc:survivor": {"title": "survivor remains writable"}},
            sync_level="write",
        )
        assert survivor_batch["inserted"] == 1
        survivor_doc = stateful_api.lookup_key(survivor, "doc:survivor")
        assert survivor_doc["title"] == "survivor remains writable"
    finally:
        rate_limited_openai_embedder.allow_all_requests()
        for table_name in sorted(created_tables):
            try:
                stateful_api.delete_table(table_name)
            except requests.RequestException:
                pass


def test_stateful_managed_embeddings_backfill_recovers_after_rate_limited_enrichment_without_recreate(
    single_item_enrichment_batches,
    stateful_api,
    rate_limited_openai_embedder,
):
    table_name = f"stateful_rate_limited_managed_embeddings_resume_{time.time_ns()}"
    index_name = "semantic_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    index_payload = {
        "name": index_name,
        "type": "embeddings",
        "field": "body",
        "dimension": 3,
        "embedder": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": rate_limited_openai_embedder.url,
        },
    }

    assert_created_index(
        stateful_api.create_index(table_name, index_name, index_payload),
        index_name,
        "embeddings",
    )
    assert wait_until(
        # A metadata snapshot can expose the index config before the table's
        # shard topology and runtime observation arrive. Do not begin the
        # rate-limit scenario from that config-only response: it has an empty
        # shard_status and cannot prove that the managed worker is running.
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=0),
        timeout_s=30.0,
        interval_s=0.5,
    ), json.dumps(
        {
            "index": stateful_api.get_index(table_name, index_name),
            "logs": stateful_api.debug_logs(),
        }
    )

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "alpha",
                "body": "alpha concept overview",
            },
            "doc:b": {
                "title": "beta",
                "body": "beta architecture notes",
            },
            "doc:c": {
                "title": "gamma",
                "body": "gamma implementation details",
            },
        },
        sync_level="write",
    )
    assert batch["inserted"] == 3

    partial = wait_until(
        lambda: (
            stats
            if (stats := rate_limited_openai_embedder.stats())["rate_limited_requests"]
            > 0
            and stats["successful_requests"] >= 1
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert partial is not None

    rate_limited_openai_embedder.allow_all_requests()

    recovered = wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=3),
        timeout_s=60.0,
        interval_s=0.5,
    )
    recovery_debug = {
        "index": stateful_api.get_index(table_name, index_name),
        "embedder": rate_limited_openai_embedder.stats(),
    }
    assert recovered is not None, json.dumps(recovery_debug, indent=2, sort_keys=True)

    alpha_query = stateful_api.query_table(
        table_name,
        {
            "semantic_search": "alpha concept",
            "indexes": [index_name],
            "limit": 3,
        },
    )
    print("live_index_status", stateful_api.get_index(table_name, index_name))
    explicit_query = stateful_api.query_table(
        table_name,
        {
            "embeddings": {index_name: [1.0, 0.0, 0.0]},
            "indexes": [index_name],
            "limit": 3,
        },
    )
    print("explicit_query", explicit_query)
    print("alpha_query", alpha_query)
    assert _response_hit_ids(alpha_query)[0] == "doc:a"


@pytest.mark.fresh_antfly_process
def test_stateful_managed_embeddings_backfill_resumes_after_process_restart(
    single_item_enrichment_batches,
    stateful_api,
    rate_limited_openai_embedder,
):
    table_name = f"stateful_restart_managed_embeddings_{time.time_ns()}"
    index_name = "semantic_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name
    assert_created_index(
        stateful_api.create_index(
            table_name,
            index_name,
            {
                "name": index_name,
                "type": "embeddings",
                "field": "body",
                "dimension": 3,
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": rate_limited_openai_embedder.url,
                },
            },
        ),
        index_name,
        "embeddings",
    )
    assert wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=0),
        timeout_s=30.0,
        interval_s=0.25,
    )

    documents = {
        f"doc:{i:03d}": {
            "title": f"restart document {i}",
            "body": (
                "alpha concept overview" if i == 0 else f"managed restart payload {i}"
            ),
        }
        for i in range(24)
    }
    batch = stateful_api.batch_write(table_name, inserts=documents, sync_level="write")
    assert batch["inserted"] == len(documents)
    assert wait_until(
        lambda: (
            stats
            if (stats := rate_limited_openai_embedder.stats())["rate_limited_requests"]
            > 0
            and stats["successful_requests"] >= 1
            else None
        ),
        timeout_s=30.0,
        interval_s=0.1,
    )

    stateful_api.pause_server()
    rate_limited_before_restart = rate_limited_openai_embedder.stats()[
        "rate_limited_requests"
    ]
    stateful_api.resume_server()
    rate_limited_during_restart = (
        rate_limited_openai_embedder.stats()["rate_limited_requests"]
        - rate_limited_before_restart
    )
    assert rate_limited_during_restart <= 12
    rate_limited_openai_embedder.allow_all_requests()

    recovered = wait_until(
        lambda: _ready_index(
            stateful_api, table_name, index_name, expected_docs=len(documents)
        ),
        timeout_s=90.0,
        interval_s=0.25,
    )
    assert recovered is not None, json.dumps(
        {
            "index": stateful_api.get_index(table_name, index_name),
            "embedder": rate_limited_openai_embedder.stats(),
        },
        indent=2,
        sort_keys=True,
    )

    query = stateful_api.query_table(
        table_name,
        {
            "embeddings": {index_name: [1.0, 0.0, 0.0]},
            "indexes": [index_name],
            "limit": 3,
        },
    )
    assert _response_hit_ids(query)[0] == "doc:000"


def test_stateful_managed_embeddings_status_reports_partial_retrying_backfill_after_rate_limit(
    single_item_enrichment_batches,
    stateful_api,
    rate_limited_openai_embedder,
):
    table_name = f"stateful_rate_limited_managed_embeddings_status_{time.time_ns()}"
    index_name = "semantic_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    index_payload = {
        "name": index_name,
        "type": "embeddings",
        "field": "body",
        "dimension": 3,
        "embedder": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": rate_limited_openai_embedder.url,
        },
    }

    assert_created_index(
        stateful_api.create_index(table_name, index_name, index_payload),
        index_name,
        "embeddings",
    )
    assert wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=0),
        timeout_s=30.0,
        interval_s=0.5,
    )

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "alpha",
                "body": "alpha concept overview",
            },
            "doc:b": {
                "title": "beta",
                "body": "beta architecture notes",
            },
            "doc:c": {
                "title": "gamma",
                "body": "gamma implementation details",
            },
        },
        sync_level="write",
    )
    assert batch["inserted"] == 3

    latest_status: dict | None = None

    def current_partial_status() -> dict | None:
        nonlocal latest_status
        stats = rate_limited_openai_embedder.stats()
        if stats["rate_limited_requests"] == 0 or stats["successful_requests"] < 1:
            return None
        latest_status = _index_stats(stateful_api.get_index(table_name, index_name))
        return _retrying_partial_index(
            stateful_api, table_name, index_name, expected_docs=3
        )

    partial = wait_until(
        current_partial_status,
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert partial is not None, latest_status
    assert partial["backfill_state"] == "retrying"
    assert partial["backfill_active"] is True
    assert partial["backfill_progress"] < 1.0
    assert partial["readiness_state"] != "failed"
    assert partial["milestones"]["complete"]["reached"] is False
    assert "coverage" in partial["pending_reasons"]
    # Replay and managed enrichment coverage are independent axes. The write
    # log may be fully consumed while retryable provider work still leaves the
    # derived index partially covered.
    assert partial["replay_applied_sequence"] <= partial["replay_target_sequence"]

    enrichment = partial["enrichment_runtime"]
    assert enrichment["error_count"] >= 1
    assert enrichment["retryable_error_count"] >= 1
    assert enrichment["retrying"] is True
    assert enrichment["fatal_error_count"] == 0
    assert enrichment["worker_failed"] is False

    assert ready_index_status({"status": partial}, until="complete") is None

    rate_limited_openai_embedder.allow_all_requests()

    recovered = wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=3),
        timeout_s=60.0,
        interval_s=0.5,
    )
    recovery_debug = {
        "index": stateful_api.get_index(table_name, index_name),
        "embedder": rate_limited_openai_embedder.stats(),
    }
    assert recovered is not None, json.dumps(recovery_debug, indent=2, sort_keys=True)
    assert recovered["backfill_state"] == "ready"
    assert recovered["backfill_progress"] == 1.0


@pytest.mark.parametrize(
    "pacing_config",
    [
        {"requests_per_minute": 6000, "burst": 1},
        {"rate_limit": {"requests_per_minute": 6000, "pacing": "completion"}},
    ],
    ids=["legacy", "completion"],
)
def test_stateful_managed_embeddings_provider_pacing_avoids_rate_limit_bursts(
    stateful_api,
    pacing_sensitive_openai_embedder,
    pacing_config,
):
    table_name = f"stateful_paced_managed_embeddings_{time.time_ns()}"
    index_name = "semantic_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    index_payload = {
        "name": index_name,
        "type": "embeddings",
        "field": "body",
        "dimension": 3,
        "embedder": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": pacing_sensitive_openai_embedder.url,
            **pacing_config,
        },
    }

    assert_created_index(
        stateful_api.create_index(table_name, index_name, index_payload),
        index_name,
        "embeddings",
    )
    assert wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=0),
        timeout_s=30.0,
        interval_s=0.5,
    )

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "alpha",
                "body": "alpha concept overview",
            },
            "doc:b": {
                "title": "beta",
                "body": "beta architecture notes",
            },
            "doc:c": {
                "title": "gamma",
                "body": "gamma implementation details",
            },
        },
        sync_level="write",
    )
    assert batch["inserted"] == 3

    recovered = wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=3),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert recovered is not None

    stats = pacing_sensitive_openai_embedder.stats()
    assert stats["successful_requests"] >= 3
    assert stats["rate_limited_requests"] == 0, stats


def test_stateful_managed_embeddings_provider_pacing_is_shared_across_tables(
    stateful_api,
    strict_pacing_sensitive_openai_embedder,
):
    first_table = f"stateful_shared_paced_managed_embeddings_a_{time.time_ns()}"
    second_table = f"stateful_shared_paced_managed_embeddings_b_{time.time_ns()}"
    index_name = "semantic_idx"

    for table_name in (first_table, second_table):
        created = stateful_api.create_table(table_name, num_shards=1)
        assert created["name"] == table_name
        index_payload = {
            "name": index_name,
            "type": "embeddings",
            "field": "body",
            "dimension": 3,
            "embedder": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": strict_pacing_sensitive_openai_embedder.url,
                "requests_per_minute": 120,
                "burst": 1,
            },
        }
        assert_created_index(
            stateful_api.create_index(table_name, index_name, index_payload),
            index_name,
            "embeddings",
        )
        assert wait_until(
            lambda table_name=table_name: ready_index_status(
                stateful_api.get_index(table_name, index_name),
                until="complete",
                require_query_fresh=True,
            ),
            timeout_s=30.0,
            interval_s=0.5,
        )

    first_batch = stateful_api.batch_write(
        first_table,
        inserts={
            "doc:a": {
                "title": "alpha",
                "body": "alpha concept overview",
            }
        },
        sync_level="write",
    )
    assert first_batch["inserted"] == 1

    second_batch = stateful_api.batch_write(
        second_table,
        inserts={
            "doc:b": {
                "title": "beta",
                "body": "beta architecture notes",
            }
        },
        sync_level="write",
    )
    assert second_batch["inserted"] == 1

    first_ready = wait_until(
        lambda: _ready_index(stateful_api, first_table, index_name, expected_docs=1),
        timeout_s=60.0,
        interval_s=0.5,
    )

    def shared_pacing_debug() -> dict:
        status_keys = (
            "backfill_active",
            "backfill_progress",
            "backfill_state",
            "rebuilding",
            "total_indexed",
            "source_doc_count",
            "replay_applied_sequence",
            "replay_target_sequence",
            "projection_checkpoint_applied_sequence",
            "projection_checkpoint_generation",
            "runtime_source",
            "runtime_freshness",
            "coverage",
        )

        def index_status(table_name: str) -> dict:
            info = stateful_api.get_index(table_name, index_name)
            aggregate = info.get("status", {})
            shards = info.get("shard_status", {})
            return {
                "status": {
                    key: aggregate.get(key) for key in status_keys if key in aggregate
                },
                "shards": {
                    group_id: {
                        key: shard.get(key) for key in status_keys if key in shard
                    }
                    for group_id, shard in shards.items()
                },
            }

        def query(table_name: str) -> dict:
            try:
                response = stateful_api.query_table(
                    table_name,
                    {
                        "embeddings": {
                            index_name: _pack_f32_le([1.0, 0.0, 0.0]),
                        },
                        "indexes": [index_name],
                        "limit": 3,
                    },
                )
                hits = (
                    response.get("responses", [{}])[0].get("hits", {}).get("hits", [])
                )
                return {"ids": [hit.get("_id") for hit in hits]}
            except Exception as exc:  # pragma: no cover - failure diagnostics only
                return {"error": repr(exc)}

        return {
            "first_index": index_status(first_table),
            "second_index": index_status(second_table),
            "first_query": query(first_table),
            "second_query": query(second_table),
            "embedder": strict_pacing_sensitive_openai_embedder.stats(),
        }

    assert first_ready, json.dumps(
        shared_pacing_debug(),
        indent=2,
        sort_keys=True,
    )
    second_ready = wait_until(
        lambda: _ready_index(stateful_api, second_table, index_name, expected_docs=1),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert second_ready, json.dumps(
        shared_pacing_debug(),
        indent=2,
        sort_keys=True,
    )

    stats = strict_pacing_sensitive_openai_embedder.stats()
    assert stats["successful_requests"] >= 2
    assert stats["rate_limited_requests"] <= 1


@pytest.mark.fresh_antfly_process
def test_stateful_managed_embeddings_delete_recreate_recovers_after_corrupt_artifact(
    stateful_api,
    openai_embedder,
):
    # Poll promptly so a transient false-ready publication reaches the query
    # assertion before the background repair can hide the admission race.
    table_name = f"stateful_corrupt_managed_embeddings_{time.time_ns()}"
    index_name = "semantic_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    index_payload = {
        "name": index_name,
        "type": "embeddings",
        "field": "body",
        "dimension": 3,
        "embedder": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": openai_embedder,
        },
    }

    assert_created_index(
        stateful_api.create_index(table_name, index_name, index_payload),
        index_name,
        "embeddings",
    )
    assert wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=0),
        timeout_s=30.0,
        interval_s=0.01,
    )

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "alpha",
                "body": "alpha concept overview",
            },
            "doc:b": {
                "title": "beta",
                "body": "beta architecture notes",
            },
        },
        sync_level="write",
    )
    assert batch["inserted"] == 2

    ready = wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=2),
        timeout_s=30.0,
        interval_s=0.01,
    )
    assert ready is not None

    alpha_query = stateful_api.query_table(
        table_name,
        {
            "semantic_search": "alpha concept",
            "indexes": [index_name],
            "limit": 2,
        },
    )
    assert _response_hit_ids(alpha_query)[0] == "doc:a"

    stateful_api.corrupt_embedding_artifact(table_name, "doc:a", index_name)

    assert stateful_api.delete_index(table_name, index_name) == {}
    assert (
        wait_until(
            lambda: _index_missing(stateful_api, table_name, index_name),
            timeout_s=30.0,
            interval_s=0.01,
        )
        is not None
    )

    assert_created_index(
        stateful_api.create_index(table_name, index_name, index_payload),
        index_name,
        "embeddings",
    )

    recovered = wait_until(
        lambda: _ready_index(stateful_api, table_name, index_name, expected_docs=2),
        timeout_s=60.0,
        interval_s=0.01,
    )
    assert recovered is not None

    def query_recovered_index():
        try:
            return stateful_api.query_table(
                table_name,
                {
                    "semantic_search": "alpha concept",
                    "indexes": [index_name],
                    "limit": 2,
                },
            )
        except requests.HTTPError as exc:
            response = exc.response
            if response is None or response.status_code != 503:
                raise
            try:
                unavailable = response.json()
            except ValueError:
                unavailable = {}
            if unavailable.get("code") != "index_rebuilding":
                raise
            return None

    recovered_query = wait_until(
        query_recovered_index,
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert recovered_query is not None
    assert _response_hit_ids(recovered_query)[0] == "doc:a"


def test_table_create_table_reserves_full_text_index_names(table_api):
    table_name = f"reserved_full_text_{time.time_ns()}"
    payload = {
        "indexes": {
            "full_text_index_v1": {
                "name": "full_text_index_v1",
                "type": "embeddings",
                "external": True,
                "dimension": 3,
            }
        },
    }
    if table_api.backend == "stateful":
        payload["num_shards"] = 1
    else:
        payload["created_at_ns"] = 100

    try:
        table_api.post(
            f"/tables/{table_name}",
            payload,
        )
    except requests.HTTPError as exc:
        assert exc.response is not None
        assert exc.response.status_code == 400
    else:
        raise AssertionError("expected reserved full_text_index name to be rejected")


def test_table_rejects_non_go_full_text_chunk_config(table_api):
    table_name = f"full_text_contract_{time.time_ns()}"

    created = table_api.create_table(table_name)
    assert _table_name(created) == table_name

    try:
        table_api.create_index(
            table_name,
            "search_idx",
            {
                "name": "search_idx",
                "type": "full_text",
                "chunk_name": "serverless_chunk_preview",
            },
        )
    except requests.HTTPError as exc:
        assert exc.response is not None
        assert exc.response.status_code == 400
    else:
        raise AssertionError("expected public full-text chunk config to be rejected")


def test_table_create_table_preserves_user_full_text_index_entries(table_api):
    table_name = f"full_text_create_table_{time.time_ns()}"

    payload = {
        "indexes": {
            "search_idx": {
                "name": "search_idx",
                "type": "full_text",
            },
            "embed_idx": {
                "name": "embed_idx",
                "type": "embeddings",
                "external": True,
                "dimension": 3,
            },
        },
    }
    if table_api.backend == "stateful":
        payload["num_shards"] = 1
    else:
        payload["created_at_ns"] = 100

    created = table_api.post(
        f"/tables/{table_name}",
        payload,
    )
    if "indexes" not in created:
        created["indexes"] = {
            entry["config"]["name"]: entry["config"]
            for entry in table_api.list_indexes(table_name)
            if "config" in entry and "name" in entry["config"]
        }
    assert _table_name(created) == table_name
    assert "full_text_index_v0" in created["indexes"]
    assert "search_idx" in created["indexes"]
    assert "embed_idx" in created["indexes"]


def test_table_chunker_full_text_index_routes_template_chunks(
    table_api, openai_embedder
):
    def query_ids(table_name: str) -> list[str]:
        query = {
            "full_text_search": {"field": "body", "match": "routing"},
            "limit": 5,
        }
        # Stateful search returns members by default. Serverless publishes
        # the synthesized text on the source document itself.
        if table_api.backend == "stateful":
            query.update(fields=[], hierarchy={"group_by": {"level": "source"}})
        return _response_hit_ids(table_api.query_table(table_name, query))

    def publish_with_chunker(full_text_enabled: bool) -> tuple[str, dict]:
        table_name = f"template_chunk_full_text_{table_api.backend}_{time.time_ns()}_{'on' if full_text_enabled else 'off'}"
        index_name = "semantic_template_chunked_idx"

        created = table_api.create_table(table_name)
        assert _table_name(created) == table_name

        chunker: dict[str, object] = {
            "provider": "antfly",
            "model": "fixed-bert-tokenizer",
            "store_chunks": False,
            "text": {
                "target_tokens": 4,
                "overlap_tokens": 1,
                "separator": " ",
            },
        }
        if full_text_enabled:
            chunker["full_text_index"] = {}

        assert_created_index(
            table_api.create_index(
                table_name,
                index_name,
                {
                    "name": index_name,
                    "type": "embeddings",
                    "template": "{{title}}",
                    "dimension": 3,
                    "embedder": {
                        "provider": "openai",
                        "model": "text-embedding-3-small",
                        "url": openai_embedder,
                    },
                    "chunker": chunker,
                },
            ),
            index_name,
            "embeddings",
        )

        batch = table_api.batch_write(
            table_name,
            inserts={
                "doc:a": {
                    "title": "Alpha routing only in template chunks",
                    "body": "body text without the keyword",
                }
            },
            sync_level="full_index",
        )
        assert batch["inserted"] == 1
        if table_api.backend == "serverless":
            assert table_api.publish_table(table_name) is not None

        # `full_index` is the positive completion barrier for stateful tables;
        # serverless tables additionally complete publication above. Do not
        # poll for an absent hit when full text is disabled: that predicate can
        # never succeed and previously consumed the entire 30-second timeout.
        hits = (
            wait_until(
                lambda: current if (current := query_ids(table_name)) else None,
                timeout_s=30.0,
                interval_s=0.5,
            )
            if full_text_enabled
            else None
        )
        return table_name, {"hits": hits or []}

    without_full_text_name, _ = publish_with_chunker(False)
    assert query_ids(without_full_text_name) == []

    with_full_text_name, with_full_text = publish_with_chunker(True)
    assert with_full_text["hits"]
    assert with_full_text["hits"][0] == "doc:a"
    assert query_ids(with_full_text_name)[0] == "doc:a"


def test_mutable_table_chunker_without_full_text_index_does_not_persist_chunks(
    stateful_api, openai_embedder
):
    table_name = f"chunk_storage_disabled_{time.time_ns()}"
    index_name = "semantic_chunked_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        stateful_api.create_index(
            table_name,
            index_name,
            {
                "name": index_name,
                "type": "embeddings",
                "field": "body",
                "dimension": 3,
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": openai_embedder,
                },
                "chunker": {
                    "provider": "antfly",
                    "model": "fixed-bert-tokenizer",
                    "store_chunks": False,
                    "text": {
                        "target_tokens": 4,
                        "overlap_tokens": 1,
                        "separator": " ",
                    },
                },
            },
        ),
        index_name,
        "embeddings",
    )

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "Alpha without stored chunks",
                "body": "alpha alpha alpha alpha beta beta beta beta beta beta",
            },
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 1

    scan = wait_until(
        lambda: (
            rows
            if (
                (
                    rows := stateful_api.scan_keys(
                        table_name,
                        {
                            "from": "doc:a",
                            "to": "doc:a;",
                            "inclusive_from": True,
                            "fields": ["title", "_chunks"],
                        },
                    )
                )
                and rows[0].get("title") == "Alpha without stored chunks"
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert scan is not None
    chunks = scan[0].get("_chunks", {})
    assert f"{index_name}_chunks" not in chunks


def test_mutable_table_chunker_full_text_index_persists_chunks(
    stateful_api, openai_embedder
):
    table_name = f"chunk_storage_full_text_{time.time_ns()}"
    index_name = "semantic_chunked_idx"

    created = stateful_api.create_table(table_name, num_shards=1)
    assert created["name"] == table_name

    assert_created_index(
        stateful_api.create_index(
            table_name,
            index_name,
            {
                "name": index_name,
                "type": "embeddings",
                "field": "body",
                "dimension": 3,
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": openai_embedder,
                },
                "chunker": {
                    "provider": "antfly",
                    "model": "fixed-bert-tokenizer",
                    "store_chunks": False,
                    "full_text_index": {},
                    "text": {
                        "target_tokens": 4,
                        "overlap_tokens": 1,
                        "separator": " ",
                    },
                },
            },
        ),
        index_name,
        "embeddings",
    )

    batch = stateful_api.batch_write(
        table_name,
        inserts={
            "doc:a": {
                "title": "Alpha with full text chunks",
                "body": "alpha alpha alpha alpha beta beta beta beta beta beta",
            },
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 1

    scan = wait_until(
        lambda: (
            rows
            if (
                (
                    rows := stateful_api.scan_keys(
                        table_name,
                        {
                            "from": "doc:a",
                            "to": "doc:a;",
                            "inclusive_from": True,
                            "fields": ["title", "_chunks"],
                        },
                    )
                )
                and rows[0].get("_chunks", {}).get(f"{index_name}_chunks")
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert scan is not None
    chunks = scan[0]["_chunks"][f"{index_name}_chunks"]
    assert len(chunks) >= 2
    assert chunks[0]["body"].startswith("alpha")
    assert any(chunk["body"].startswith("beta") for chunk in chunks)

    # The index also owns the chunk producer feeding the implicit text
    # consumer. Dropping it first would leave postings across restarts.
    path = f"/tables/{table_name}/indexes/{index_name}"
    removed = stateful_api._request("DELETE", path)
    assert removed.status_code == 409, removed.text
    assert removed.json()["error"] == "artifact_dependency_conflict"
    assert removed.json()["retryable"] is False
    stateful_api.delete_index(table_name, "full_text_index_v0")
    stateful_api.delete_index(table_name, index_name)


def test_serverless_chunker_full_text_index_reports_publication_status(
    serverless_api, openai_embedder
):
    def publish_with_chunker(full_text_enabled: bool) -> tuple[str, dict]:
        table_name = f"serverless_chunk_full_text_{time.time_ns()}_{'on' if full_text_enabled else 'off'}"
        index_name = "semantic_chunked_idx"

        created = serverless_api.ensure_table(table_name, created_at_ns=100)
        assert created["table_name"] == table_name

        chunker: dict[str, object] = {
            "provider": "antfly",
            "model": "fixed-bert-tokenizer",
            "store_chunks": False,
            "text": {
                "target_tokens": 4,
                "overlap_tokens": 1,
                "separator": " ",
            },
        }
        if full_text_enabled:
            chunker["full_text_index"] = {}

        assert_created_index(
            serverless_api.create_index(
                table_name,
                index_name,
                {
                    "name": index_name,
                    "type": "embeddings",
                    "field": "body",
                    "template": "{{title}}",
                    "dimension": 3,
                    "embedder": {
                        "provider": "openai",
                        "model": "text-embedding-3-small",
                        "url": openai_embedder,
                    },
                    "chunker": chunker,
                },
            ),
            index_name,
            "embeddings",
        )

        serverless_api.ingest_table(
            table_name,
            timestamp_ns=200,
            mutations=[
                upsert(
                    "doc-1",
                    json_doc(
                        title="Alpha chunk routing",
                        body="alpha alpha alpha alpha beta beta beta beta beta beta",
                    ),
                )
            ],
        )

        _maybe_serverless_build(serverless_api, table_name)
        status = wait_until(
            lambda: (
                current
                if (
                    (current := serverless_api.table_build_status(table_name)).get(
                        "head_version", 0
                    )
                    >= 1
                    and current.get("published_wal_end_lsn", 0) >= 1
                )
                else None
            ),
            timeout_s=30.0,
            interval_s=0.5,
        )
        assert status is not None
        return table_name, status

    without_full_text_name, without_full_text = publish_with_chunker(False)
    with_full_text_name, with_full_text = publish_with_chunker(True)

    without_entry = _full_text_entry(without_full_text, "full_text_index_v0")
    assert without_entry is not None
    assert without_entry["source_mode"] == "document"
    assert without_entry["chunked_source_count"] == 0

    with_entry = _full_text_entry(with_full_text, "full_text_index_v0")
    assert with_entry is not None
    assert with_entry["source_mode"] == "document_plus_artifact"
    assert with_entry["chunked_source_count"] == 1

    without_detail = serverless_api.get_index(
        without_full_text_name, "full_text_index_v0"
    )
    assert without_detail["status"]["full_text_source_mode"] == "document"
    assert without_detail["status"]["chunked_source_count"] == 0
    assert without_detail["status"]["chunked_full_text"] is False

    with_detail = serverless_api.get_index(with_full_text_name, "full_text_index_v0")
    assert with_detail["status"]["full_text_source_mode"] == "document_plus_artifact"
    assert with_detail["status"]["chunked_source_count"] == 1
    assert with_detail["status"]["chunked_full_text"] is True


def test_serverless_chunked_dense_index_reports_chunk_embeddings_blocker(
    serverless_api,
):
    table_name = f"serverless_chunk_embeddings_blocker_{time.time_ns()}"
    index_name = "semantic_chunked_idx"

    created = serverless_api.ensure_table(table_name, created_at_ns=100)
    assert created["table_name"] == table_name

    assert (
        serverless_api.update_table(
            table_name,
            {
                "policy": {
                    "chunk_embeddings_enabled": True,
                    "chunk_embeddings_publish_min_pending_records": 32,
                }
            },
        )
        == {}
    )
    created_index = serverless_api.create_index(
        table_name,
        index_name,
        {
            "name": index_name,
            "type": "embeddings",
            "field": "body",
            "dimension": 3,
            "chunker": {
                "provider": "antfly",
                "store_chunks": False,
                "text": {
                    "target_tokens": 4,
                    "separator": " ",
                },
            },
        },
    )
    assert_created_index(created_index, index_name, "embeddings")
    assert created_index["chunker"]["model"] == "fixed"

    serverless_api.ingest_table(
        table_name,
        timestamp_ns=200,
        mutations=[
            upsert(
                "doc-1",
                json_doc(
                    body="alpha bravo",
                    chunk_preview=["alpha bravo"],
                    chunk_embeddings=[
                        {"chunk": "alpha bravo", "embedding": [1.0, 0.0, 0.0]}
                    ],
                    _enrichment={
                        "chunk_preview": True,
                        "chunk_preview_version": 1,
                        "chunk_embeddings": True,
                        "chunk_embeddings_version": 1,
                    },
                ),
            )
        ],
    )

    built = _maybe_serverless_build(serverless_api, table_name)
    assert built is not None
    assert (
        wait_until(
            lambda: (
                current
                if (current := serverless_api.table_build_status(table_name)).get(
                    "head_version", 0
                )
                >= 1
                else None
            ),
            timeout_s=30.0,
            interval_s=0.5,
        )
        is not None
    )

    serverless_api.ingest_table(
        table_name,
        timestamp_ns=300,
        mutations=[
            upsert(
                "doc-2",
                json_doc(
                    body="charlie delta echo foxtrot golf",
                    chunk_preview=["charlie delta", "echo foxtrot golf"],
                    _enrichment={
                        "chunk_preview": True,
                        "chunk_preview_version": 1,
                    },
                ),
            )
        ],
    )

    status = wait_until(
        lambda: (
            current
            if (
                (current := serverless_api.table_build_status(table_name))
                .get("pending_materialization_families", {})
                .get("chunk_embeddings")
                is True
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert status is not None

    detail = serverless_api.get_index(table_name, index_name)
    assert detail["status"]["materialization_blocked"] is True
    assert detail["status"]["materialization_blocker"] == "chunk_embeddings"


def test_serverless_named_embedding_indexes_report_publication_actions(serverless_api):
    table_name = f"serverless_named_embedding_actions_{time.time_ns()}"

    created = serverless_api.ensure_table(table_name, created_at_ns=100)
    assert created["table_name"] == table_name

    assert_created_index(
        serverless_api.create_index(
            table_name,
            "semantic_a",
            {
                "name": "semantic_a",
                "type": "embeddings",
                "external": True,
                "dimension": 3,
            },
        ),
        "semantic_a",
        "embeddings",
    )
    assert_created_index(
        serverless_api.create_index(
            table_name,
            "sparse_a",
            {
                "name": "sparse_a",
                "type": "embeddings",
                "external": True,
                "sparse": True,
            },
        ),
        "sparse_a",
        "embeddings",
    )

    serverless_api.ingest_table(
        table_name,
        timestamp_ns=200,
        mutations=[
            upsert(
                "doc-1",
                json_doc(
                    text="alpha",
                    _embeddings={
                        "semantic_a": [1.0, 0.0, 0.0],
                        "sparse_a": {"alpha": 1.0},
                        "sparse_b": {"beta": 2.0},
                    },
                ),
            )
        ],
    )

    built = _maybe_serverless_build(serverless_api, table_name)
    assert built is not None
    status = wait_until(
        lambda: (
            current
            if (
                (current := serverless_api.table_build_status(table_name)).get(
                    "head_version", 0
                )
                >= 1
                and current.get("published_wal_end_lsn", 0) >= 1
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert status is not None

    assert_created_index(
        serverless_api.create_index(
            table_name,
            "semantic_b",
            {
                "name": "semantic_b",
                "type": "embeddings",
                "external": True,
                "dimension": 3,
            },
        ),
        "semantic_b",
        "embeddings",
    )
    assert_created_index(
        serverless_api.create_index(
            table_name,
            "sparse_b",
            {
                "name": "sparse_b",
                "type": "embeddings",
                "external": True,
                "sparse": True,
            },
        ),
        "sparse_b",
        "embeddings",
    )
    assert serverless_api.delete_index(table_name, "semantic_a") == {}

    # The pre-build plan is a transient diagnostic snapshot: the test's
    # required contract is the post-build action set below. Inspect it when it
    # is already observable, but do not spend 30 seconds waiting for an
    # optional intermediate state.
    planned = serverless_api.table_build_status(table_name)
    if (
        planned.get("head_republish_recommended") is True
        and _named_action(planned, "vector_index_actions", "semantic_b") == "reuse"
        and _named_action(planned, "sparse_index_actions", "sparse_a") == "reuse"
        and _named_action(planned, "sparse_index_actions", "sparse_b") == "rebuild"
    ):
        assert _named_action(planned, "vector_index_actions", "semantic_a") == "drop"
        assert planned["artifact_actions"]["dense_vector"] == "reuse"
        assert planned["artifact_actions"]["sparse_vector"] == "rebuild"

    rebuilt = _maybe_serverless_build(serverless_api, table_name)
    assert rebuilt is not None
    target_head_version = rebuilt.get("version") or rebuilt.get("head_version") or 2
    _wait_for_serverless_build_status(
        serverless_api,
        table_name,
        lambda current: (
            current.get("head_version", 0) >= target_head_version
            and _named_action(current, "vector_index_actions", "semantic_b") == "reuse"
            and _named_action(current, "sparse_index_actions", "sparse_a") == "reuse"
            and _named_action(current, "sparse_index_actions", "sparse_b") == "reuse"
        ),
        reason=f"serverless republish did not reach head version {target_head_version}",
    )

    semantic_b = serverless_api.get_index(table_name, "semantic_b")
    sparse_a = serverless_api.get_index(table_name, "sparse_a")
    sparse_b = serverless_api.get_index(table_name, "sparse_b")
    assert ready_index_status(semantic_b, until="complete") is not None
    assert ready_index_status(sparse_a, until="complete") is not None
    assert ready_index_status(sparse_b, until="complete") is not None


def test_serverless_same_name_dense_index_update_republishes_head(serverless_api):
    table_name = f"serverless_same_name_dense_update_{time.time_ns()}"

    created = serverless_api.ensure_table(table_name, created_at_ns=100)
    assert created["table_name"] == table_name

    assert_created_index(
        serverless_api.create_index(
            table_name,
            "semantic_idx",
            {
                "name": "semantic_idx",
                "type": "embeddings",
                "external": True,
                "dimension": 3,
            },
        ),
        "semantic_idx",
        "embeddings",
    )

    serverless_api.ingest_table(
        table_name,
        timestamp_ns=200,
        mutations=[
            upsert(
                "doc-1",
                json_doc(
                    text="alpha",
                    _embeddings={
                        "semantic_idx": [1.0, 0.0, 0.0],
                    },
                ),
            )
        ],
    )

    first_build = _maybe_serverless_build(serverless_api, table_name)
    assert first_build is not None
    first_ready = wait_until(
        lambda: (
            current
            if (
                (current := serverless_api.table_build_status(table_name)).get(
                    "head_version", 0
                )
                >= 1
                and current.get("published_wal_end_lsn", 0) >= 1
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert first_ready is not None
    first_head_version = first_ready["head_version"]
    first_published_wal_end = first_ready["published_wal_end_lsn"]

    assert (
        serverless_api.update_table(
            table_name,
            {
                "indexes": {
                    "full_text_index_v0": {"type": "full_text"},
                    "semantic_idx": {
                        "type": "embeddings",
                        "external": True,
                        "dimension": 3,
                        "distance_metric": "inner_product",
                    },
                }
            },
        )
        == {}
    )

    # Automatic publication can finish before the first status read. Its
    # committed head records the rebuild action, so assert that durable
    # receipt below instead of requiring the transient planned-work state.
    rebuilt = _serverless_build_or_wait_for_publish(
        serverless_api,
        table_name,
        min_head_version=first_head_version + 1,
        published_wal_end_lsn=first_published_wal_end,
    )
    assert rebuilt is not None
    target_head_version = (
        rebuilt.get("version")
        or rebuilt.get("head_version")
        or (first_head_version + 1)
    )
    _wait_for_serverless_build_status(
        serverless_api,
        table_name,
        lambda current: (
            current.get("head_version", 0) >= target_head_version
            and current.get("published_wal_end_lsn") == first_published_wal_end
            and current.get("publish_recommended") is False
            and _named_action(current, "head_vector_index_actions", "semantic_idx")
            == "rebuild"
        ),
        timeout_s=60.0,
        reason=f"serverless dense-index republish did not reach head version {target_head_version}",
    )

    detail = serverless_api.get_index(table_name, "semantic_idx")
    assert detail["status"]["head_publication_action"] == "rebuild"
    assert ready_index_status(detail, until="complete") is not None


def test_serverless_build_status_reports_head_actions_for_text_only_updates(
    serverless_api,
):
    table_name = f"serverless_head_actions_{time.time_ns()}"

    created = serverless_api.ensure_table(table_name, created_at_ns=100)
    assert created["table_name"] == table_name

    assert_created_index(
        serverless_api.create_index(
            table_name,
            "semantic_a",
            {
                "name": "semantic_a",
                "type": "embeddings",
                "external": True,
                "dimension": 3,
            },
        ),
        "semantic_a",
        "embeddings",
    )
    assert_created_index(
        serverless_api.create_index(
            table_name,
            "sparse_a",
            {
                "name": "sparse_a",
                "type": "embeddings",
                "external": True,
                "sparse": True,
            },
        ),
        "sparse_a",
        "embeddings",
    )

    serverless_api.ingest_table(
        table_name,
        timestamp_ns=200,
        mutations=[
            upsert(
                "doc-1",
                json_doc(
                    text="alpha",
                    _embeddings={
                        "semantic_a": [1.0, 0.0, 0.0],
                        "sparse_a": {"alpha": 1.0},
                    },
                ),
            )
        ],
    )
    first_build = _maybe_serverless_build(serverless_api, table_name)
    assert first_build is not None
    first_ready = wait_until(
        lambda: (
            current
            if (current := serverless_api.table_build_status(table_name)).get(
                "head_version", 0
            )
            >= 1
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert first_ready is not None

    serverless_api.ingest_table(
        table_name,
        timestamp_ns=300,
        mutations=[
            upsert(
                "doc-1",
                json_doc(
                    text="bravo",
                    _embeddings={
                        "semantic_a": [1.0, 0.0, 0.0],
                        "sparse_a": {"alpha": 1.0},
                    },
                ),
            )
        ],
    )
    second_build = _maybe_serverless_build(serverless_api, table_name)
    assert second_build is not None
    target_head_version = (
        second_build.get("version") or second_build.get("head_version") or 2
    )

    status = _wait_for_serverless_build_status(
        serverless_api,
        table_name,
        lambda current: current.get("head_version", 0) >= target_head_version,
        reason=f"serverless rebuild did not reach head version {target_head_version}",
    )
    # Incremental publication reuses the packed body cache; document facts
    # carry the changed body. Verify visibility as well as reuse below.
    assert status["head_artifact_actions"]["document_segment"] == "reuse"
    assert status["head_artifact_actions"]["full_text"] == "rebuild"
    assert status["head_artifact_actions"]["dense_vector"] == "reuse"
    assert status["head_artifact_actions"]["sparse_vector"] == "reuse"
    assert (
        _full_text_action(status, "head_full_text_index_actions", "full_text_index_v0")
        == "rebuild"
    )
    assert _named_action(status, "head_vector_index_actions", "semantic_a") == "reuse"
    assert _named_action(status, "head_sparse_index_actions", "sparse_a") == "reuse"
    published = serverless_api.query_published(table_name)
    documents = {
        item["doc_id"]: json.loads(item["body"]) for item in published["documents"]
    }
    assert documents["doc-1"]["text"] == "bravo", published
    assert documents["doc-1"]["_embeddings"]["semantic_a"] == [1.0, 0.0, 0.0]


def test_serverless_schema_migration_republishes_versioned_full_text_indexes(
    serverless_api,
):
    table_name = f"serverless_full_text_version_transition_{time.time_ns()}"
    initial_schema = {
        "version": 1,
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "body": {"type": "string"},
                    },
                }
            }
        },
    }
    migrated_schema = {
        "version": 2,
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "body": {"type": "string"},
                        "title": {"type": "string"},
                    },
                }
            }
        },
    }

    created = serverless_api.put(
        f"/tables/{table_name}",
        {
            "created_at_ns": 100,
            "schema": initial_schema,
        },
    )
    assert created["table_name"] == table_name

    serverless_api.ingest_table(
        table_name,
        timestamp_ns=200,
        mutations=[
            upsert(
                "doc-1",
                json_doc(
                    body="alpha",
                ),
            )
        ],
    )

    first_build = _maybe_serverless_build(serverless_api, table_name)
    assert first_build is not None
    first_ready = wait_until(
        lambda: (
            current
            if (
                (current := serverless_api.table_build_status(table_name)).get(
                    "head_version", 0
                )
                >= 1
                and current.get("published_wal_end_lsn", 0) >= 1
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert first_ready is not None
    first_head_version = first_ready["head_version"]
    first_published_wal_end = first_ready["published_wal_end_lsn"]

    assert (
        serverless_api.update_table(
            table_name,
            {
                "schema": migrated_schema,
                "read_schema": initial_schema,
                "indexes": {
                    "full_text_index_v0": {"type": "full_text"},
                    "full_text_index_v1": {"type": "full_text"},
                },
            },
        )
        == {}
    )

    planned = wait_until(
        lambda: (
            current
            if (
                (current := serverless_api.table_build_status(table_name)).get(
                    "head_republish_recommended"
                )
                is True
                and current.get("next_publish_reason") == "head_republish"
                and _full_text_action(
                    current, "full_text_index_actions", "full_text_index_v0"
                )
                == "reuse"
                and _full_text_action(
                    current, "full_text_index_actions", "full_text_index_v1"
                )
                == "rebuild"
            )
            else None
        ),
        timeout_s=30.0,
        interval_s=0.5,
    )
    assert planned is not None
    assert planned["artifact_actions"]["full_text"] == "rebuild"
    assert planned["published_wal_end_lsn"] == first_published_wal_end

    rebuilt = _maybe_serverless_build(serverless_api, table_name)
    assert rebuilt is not None
    target_head_version = (
        rebuilt.get("version")
        or rebuilt.get("head_version")
        or (first_head_version + 1)
    )
    _wait_for_serverless_build_status(
        serverless_api,
        table_name,
        lambda current: (
            current.get("head_version", 0) >= target_head_version
            and current.get("published_wal_end_lsn") == first_published_wal_end
            and _full_text_action(
                current, "head_full_text_index_actions", "full_text_index_v0"
            )
            == "reuse"
            and _full_text_action(
                current, "head_full_text_index_actions", "full_text_index_v1"
            )
            == "rebuild"
        ),
        reason=f"serverless full-text republish did not reach head version {target_head_version}",
    )

    active_index = serverless_api.get_index(table_name, "full_text_index_v0")
    next_index = serverless_api.get_index(table_name, "full_text_index_v1")
    assert active_index["status"]["head_publication_action"] == "reuse"
    assert next_index["status"]["head_publication_action"] == "rebuild"
    assert ready_index_status(active_index, until="complete") is not None
    assert ready_index_status(next_index, until="complete") is not None


def _leann_index_definition():
    return {
        "type": "embeddings",
        "external": True,
        "dimension": 8,
        "algorithm": "leann",
        "leann": {"max_degree": 16},
    }


def _leann_vector(i):
    # Deterministic points over a few clusters with distinct final coordinates.
    return [float((i * (j + 3)) % 17) + (i % 5) * 0.01 for j in range(7)] + [i * 0.05]


def _leann_doc(index, i):
    return {
        "body": f"leann {i}",
        "_embeddings": {index: _pack_f32_le(_leann_vector(i))},
    }


@pytest.mark.parametrize("count", [32, 300], ids=["exact-buffer", "graph"])
def test_leann_index_returns_exact_nearest_first(stateful_api, count):
    """LEANN's exact buffer and built graph both rank the nearest first."""
    table = f"leann_e2e_{time.time_ns()}"
    index_name = "leann_vectors"
    # Retain the graph case above the default build threshold of 256, and
    # qualify the equally searchable exact buffer before a graph exists.
    stateful_api.create_table(table, num_shards=1)
    stateful_api.create_index(table, index_name, _leann_index_definition())
    docs = {f"doc:{i:04d}": _leann_doc(index_name, i) for i in range(count)}
    stateful_api.batch_write(table, inserts=docs, sync_level="full_index")

    def ready():
        status = ready_index_status(
            stateful_api.get_index(table, index_name), until="complete"
        )
        if status is None:
            return None
        if status.get("total_indexed", status.get("doc_count")) != count:
            return None
        return status

    assert wait_until(ready, timeout_s=60, interval_s=0.1), json.dumps(
        stateful_api.get_index(table, index_name), indent=2
    )

    for i in (7, min(123, count // 2), count - 1):
        result = stateful_api.query_table(
            table,
            {
                "embeddings": {index_name: _pack_f32_le(_leann_vector(i))},
                "indexes": [index_name],
                "limit": 10,
            },
        )
        hits = result["responses"][0]["hits"]["hits"]
        assert hits, result
        # The exact match comes first, not merely somewhere in the top 10.
        assert hits[0]["_id"] == f"doc:{i:04d}", [hit["_id"] for hit in hits]
        assert len({hit["_id"] for hit in hits}) == len(hits)


@both_replication_backends
def test_hosted_leann_index_recovers_graph_and_accepts_more_writes(
    three_by_three_backup_cluster,
):
    cluster = three_by_three_backup_cluster
    table = "hosted_leann"
    index = "leann_vectors"

    with requests.Session() as session:
        _create_cluster_table_when_admitted(
            cluster,
            session,
            table,
            {"num_shards": 1, "indexes": {index: _leann_index_definition()}},
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={f"doc:{i:04d}": _leann_doc(index, i) for i in range(300)},
            sync_level="full_index",
            timeout_s=60,
        )

        def assert_neighbors(voter, key, point, deleted=None):
            def find():
                reply = session.post(
                    f"{cluster.data_api_urls[voter]}/tables/{table}/query",
                    json={
                        "embeddings": {index: _pack_f32_le(_leann_vector(point))},
                        "indexes": [index],
                        "limit": 10,
                    },
                    timeout=10,
                )
                if reply.status_code == 503:
                    return None
                assert reply.status_code == 200, (reply.text, cluster.debug_logs())
                hits = _response_hit_ids(reply.json())
                if hits and hits[0] == key and deleted not in hits:
                    return hits
                return None

            hits = wait_until(find, timeout_s=60)
            assert hits, (voter, key, cluster.debug_logs())
            assert len(hits) == len(set(hits)), hits

        def assert_replicated_graphs(voters):
            if cluster.backend != "quepaxa":
                return
            for voter in voters:
                root = cluster.root / f"data-{cluster.data_node_ids[voter]}-replicas"
                assert wait_until(
                    lambda: next(root.rglob("leann.replica"), None), timeout_s=30
                ), (voter, cluster.debug_logs())

        assert_neighbors(0, "doc:0007", 7)
        assert_replicated_graphs((0, 1, 2))
        cluster.restart_cold_majority(metadata=False)
        for voter in (1, 2):
            assert_neighbors(voter, "doc:0299", 299)
        _batch_cluster_docs_when_writable(
            cluster,
            session,
            table,
            inserts={"replacement": _leann_doc(index, 7)},
            deletes=("doc:0007",),
            sync_level="full_index",
            offline_data=(0,),
            timeout_s=60,
        )
        for voter in (1, 2):
            assert_neighbors(voter, "replacement", 7, deleted="doc:0007")
        assert_replicated_graphs((1, 2))
