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

"""Stateful public API schema migration tests."""

from __future__ import annotations

import base64
import json
import os
import time

from helpers import read_committed_document, wait_until
from test_backup_restore import both_replication_backends
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture

three_by_three_backup_cluster = _cluster_fixture


SCHEMA_MIGRATION_REBUILD_TIMEOUT_S = float(
    os.getenv("ANTFLY_E2E_SCHEMA_MIGRATION_TIMEOUT_S", "240")
)


def _index_stats(index_status: dict) -> dict:
    return index_status["status"]


def _index_names(index_list: list[dict]) -> set[str]:
    return {entry["config"]["name"] for entry in index_list}


def test_schema_migration_full_text_rebuild(stateful_api):
    _assert_schema_rebuild(stateful_api)


@both_replication_backends
def test_distributed_schema_rebuild_across_gateways(
    three_by_three_backup_cluster, replicated_api
):
    try:
        _assert_schema_rebuild(replicated_api, cluster=three_by_three_backup_cluster)
    except Exception:
        print(three_by_three_backup_cluster.debug_logs())
        raise


def _assert_schema_rebuild(stateful_api, *, cluster=None):
    table_name = f"schema_migration_{time.time_ns()}"
    num_docs = 1000
    timings = _PhaseTimings(table_name)

    phase_started = time.monotonic()
    created = stateful_api.create_table(table_name, num_shards=1)
    timings.record("create_table", phase_started)
    assert created["name"] == table_name
    assert "full_text_index_v0" in created["indexes"]

    path = f"/tables/{table_name}"
    if cluster is not None:
        read_committed_document(stateful_api, path + "/documents/probe", 404)
    inserts = {
        f"doc-{i:04d}": {
            "title": f"Document {i}",
            "content": f"This is the content of document number {i} with some searchable text.",
        }
        for i in range(num_docs)
    }
    phase_started = time.monotonic()
    batch = stateful_api.batch_write(
        table_name, inserts=inserts, sync_level="full_text"
    )
    timings.record("batch_write_full_text", phase_started)
    assert batch["inserted"] == num_docs

    phase_started = time.monotonic()
    initial_index = wait_until(
        lambda: _ready_index(
            stateful_api, table_name, "full_text_index_v0", expected_docs=num_docs
        ),
        timeout_s=SCHEMA_MIGRATION_REBUILD_TIMEOUT_S,
    )
    timings.record("initial_index_ready", phase_started)
    assert initial_index is not None, (
        "full_text_index_v0 did not finish rebuilding in time\n"
        + _schema_migration_diagnostics(stateful_api, table_name, "full_text_index_v0")
    )

    phase_started = time.monotonic()
    updated = stateful_api.update_schema(
        table_name,
        {
            "document_schemas": {
                "default": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            "title": {
                                "type": "string",
                                "x-antfly-types": ["text"],
                                "x-antfly-include-in-all": True,
                            },
                            "content": {
                                "type": "string",
                                "x-antfly-types": ["text"],
                                "x-antfly-include-in-all": True,
                            },
                        },
                    }
                }
            }
        },
    )
    timings.record("update_schema", phase_started)
    assert updated["schema"]["version"] == 1
    updated_migration = updated.get("migration")
    if updated_migration is not None:
        assert updated_migration["state"] == "rebuilding"
        assert updated_migration["read_schema"]["version"] == 0

    table_status = stateful_api.get_table(table_name)
    migration = table_status.get("migration")
    if migration is not None:
        # Migration may already be complete if the reconciler is fast.
        assert migration["state"] == "rebuilding"
        assert migration["read_schema"]["version"] == 0
    assert table_status["schema"]["version"] == 1

    index_names = _index_names(stateful_api.list_indexes(table_name))
    assert "full_text_index_v1" in index_names

    phase_started = time.monotonic()
    rebuilt_index = wait_until(
        lambda: _ready_index(
            stateful_api, table_name, "full_text_index_v1", expected_docs=num_docs
        ),
        timeout_s=SCHEMA_MIGRATION_REBUILD_TIMEOUT_S,
    )
    timings.record("target_index_ready", phase_started)
    assert rebuilt_index is not None, (
        "full_text_index_v1 did not finish rebuilding in time\n"
        + _schema_migration_diagnostics(stateful_api, table_name, "full_text_index_v1")
    )

    phase_started = time.monotonic()
    stable_table = wait_until(
        lambda: _stable_table(stateful_api, table_name, expected_version=1),
        timeout_s=SCHEMA_MIGRATION_REBUILD_TIMEOUT_S,
        interval_s=2.0,
    )
    timings.record("schema_cutover", phase_started)
    assert stable_table is not None, (
        "schema migration did not reach a stable table state\n"
        + _schema_migration_diagnostics(stateful_api, table_name, "full_text_index_v1")
    )

    def retired():
        names = _index_names(stateful_api.list_indexes(table_name))
        assert "full_text_index_v1" in names
        return "full_text_index_v0" not in names

    # Catalog cutover precedes the old index's physical retirement.
    assert wait_until(retired, timeout_s=40, interval_s=0.25)

    assert stable_table["schema"]["version"] == 1

    doc = stateful_api.lookup_key(table_name, "doc-0500")
    assert doc["title"] == "Document 500"
    assert "searchable text" in doc["content"]
    patched = stateful_api._request(
        "PATCH",
        path + "/schema",
        payload={"default_type": "default", "enforce_types": True},
    )
    assert patched.status_code == 200, patched.text
    assert patched.json()["schema"]["version"] == 2
    assert wait_until(
        lambda: _stable_table(stateful_api, table_name, expected_version=2),
        timeout_s=SCHEMA_MIGRATION_REBUILD_TIMEOUT_S,
    )
    if cluster is not None:
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        stateful_api = type(stateful_api)(
            stateful_api.s, cluster.data_api_urls[1], None
        )
        assert (
            read_committed_document(stateful_api, path + "/documents/doc-0500") == doc
        )

    recovered = stateful_api.get_table(table_name)
    assert recovered["schema"]["version"] == 2
    assert recovered["schema"]["default_type"] == "default"
    assert recovered["schema"]["enforce_types"] is True
    rejected = stateful_api._request(
        "POST", path + "/batch", payload={"inserts": {"invalid": {"title": 42}}}
    )
    assert rejected.status_code == 400, rejected.text
    read_committed_document(stateful_api, path + "/documents/invalid", 404)
    assert recovered.get("migration") is None

    def search():
        response = stateful_api._request(
            "POST",
            path + "/query",
            {
                "full_text_search": {"match": "searchable", "field": "content"},
                "limit": num_docs,
            },
        )
        if response.status_code == 503:
            return None
        assert response.status_code == 200, response.text
        return response.json()["responses"][0]["hits"]

    hits = wait_until(search, timeout_s=40)
    assert hits and len(hits["hits"]) == num_docs, hits and hits["total"]
    assert {row["_id"] for row in hits["hits"]} == set(inserts)
    timings.finish(stateful_api)


def _document_extraction_units_enrichment() -> dict:
    """Asset enrichment extracting the plain-text ``src`` data: URI field."""

    producer = {
        "type": "document_extraction",
        "config": {
            "routes": [
                {
                    "match": {"content_type": "text/plain"},
                    "extractor": {"type": "text", "unit": "text"},
                }
            ],
            "source": {
                "filename_field": "name",
                "content_type_field": "ctype",
                "etag_field": "sha",
                "version_field": "sha",
            },
        },
    }
    return {
        "kind": "asset",
        "field": "src",
        "content_type": "application/json",
        "producer": producer,
    }


def _table_has_artifact_enrichment(
    api, table_name: str, artifact_name: str, kind: str
) -> dict | None:
    try:
        table = api.get_table(table_name)
    except Exception:
        return None
    for enrichment in table.get("artifact_enrichments", []):
        if enrichment.get("name") == artifact_name and enrichment.get("kind") == kind:
            return table
    return None


def _chunk_row_text(doc_index: int, word_count: int = 300) -> str:
    return " ".join(f"word{doc_index}x{j} alpha river stone" for j in range(word_count))


def test_schema_migration_full_text_rebuild_with_chunk_enrichment(stateful_api):
    """Regression test for #925.

    A chunk enrichment with ``full_text_index: true`` routes its chunk member
    documents into the same versioned full-text index as the table's primary
    rows, so the target generation's ``doc_count`` is rows plus chunks and can
    never equal the primary document identity count. That must not prevent
    the schema migration from finalizing without a restart.
    """

    table_name = f"schema_migration_chunks_{time.time_ns()}"
    num_docs = 50

    keyword = {"type": "string", "x-antfly-types": ["keyword"]}
    schema = {
        "document_schemas": {
            "doc": {
                "schema": {
                    "type": "object",
                    "additionalProperties": True,
                    "properties": {
                        "name": keyword,
                        "sha": keyword,
                        "ctype": keyword,
                        "title": {"type": "string", "x-antfly-types": ["text"]},
                    },
                }
            }
        },
        "dynamic_templates": [
            {
                "name": "src_unindexed",
                "path_match": "src",
                "mapping": {"type": "keyword", "index": False},
            }
        ],
        "default_type": "doc",
    }
    created = stateful_api.post(
        f"/tables/{table_name}", {"schema": schema, "num_shards": 1}
    )
    assert created["name"] == table_name
    assert "full_text_index_v0" in created["indexes"]

    assert (
        stateful_api.put(
            f"/tables/{table_name}/artifacts/units/enrichment",
            _document_extraction_units_enrichment(),
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, "units", "asset"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )

    assert (
        stateful_api.put(
            f"/tables/{table_name}/artifacts/chunks/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": "units",
                "field": "text",
                "chunk_size": 300,
                "chunk_overlap": 40,
                "full_text_index": True,
            },
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, "chunks", "chunk"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )

    inserts = {
        f"doc-{i:04d}": {
            "src": "data:text/plain;base64,"
            + base64.b64encode(_chunk_row_text(i).encode()).decode(),
            "name": f"f{i}.txt",
            "sha": f"h{i}",
            "ctype": "text/plain",
            "title": f"row {i}",
        }
        for i in range(num_docs)
    }
    batch = stateful_api.batch_write(table_name, inserts=inserts, sync_level="write")
    assert batch["inserted"] == num_docs

    def artifacts_and_index_settled() -> dict | None:
        for i in range(num_docs):
            try:
                artifacts = stateful_api.get(
                    f"/tables/{table_name}/documents/doc-{i:04d}/artifacts"
                )
            except Exception:
                return None
            names = {
                entry.get("artifact_name") for entry in artifacts.get("artifacts", [])
            }
            if "units" not in names:
                return None
        return _ready_index(
            stateful_api, table_name, "full_text_index_v0", expected_docs=num_docs
        )

    initial_index = wait_until(
        artifacts_and_index_settled,
        timeout_s=SCHEMA_MIGRATION_REBUILD_TIMEOUT_S,
    )
    assert initial_index is not None, (
        "chunk-enriched full_text_index_v0 did not finish its initial build in time\n"
        + _schema_migration_diagnostics(stateful_api, table_name, "full_text_index_v0")
    )
    assert initial_index["doc_count"] > num_docs, (
        "expected chunk members to inflate full_text_index_v0 doc_count above the row count"
    )

    current_schema = stateful_api.get_table(table_name)["schema"]
    current_schema.pop("version", None)
    current_schema["document_schemas"]["doc"]["schema"]["properties"]["extra"] = keyword
    updated = stateful_api.update_schema(table_name, current_schema)
    assert updated["schema"]["version"] == 1

    stable_table = wait_until(
        lambda: _stable_table(stateful_api, table_name, expected_version=1),
        timeout_s=SCHEMA_MIGRATION_REBUILD_TIMEOUT_S,
        interval_s=1.0,
    )
    assert stable_table is not None, (
        "schema migration with a chunk-routed full-text index did not finalize\n"
        + _schema_migration_diagnostics(stateful_api, table_name, "full_text_index_v1")
    )

    stable_indexes = _index_names(stateful_api.list_indexes(table_name))
    assert "full_text_index_v0" not in stable_indexes
    assert "full_text_index_v1" in stable_indexes

    rebuilt_index = _index_stats(
        stateful_api.get_index(table_name, "full_text_index_v1")
    )
    assert rebuilt_index["doc_count"] > num_docs


class _PhaseTimings:
    def __init__(self, table_name: str):
        self.table_name = table_name
        self.started = time.monotonic()
        self.phases: dict[str, float] = {}
        self.enabled = os.getenv("ANTFLY_E2E_PHASE_TIMINGS") == "1"

    def record(self, name: str, started: float) -> None:
        elapsed = time.monotonic() - started
        self.phases[name] = elapsed
        if self.enabled:
            print(
                f"E2E_PHASE table={self.table_name} phase={name} seconds={elapsed:.3f}",
                flush=True,
            )

    def finish(self, stateful_api) -> None:
        total = time.monotonic() - self.started
        if not self.enabled:
            return
        print(
            f"E2E_PHASE table={self.table_name} phase=total seconds={total:.3f}",
            flush=True,
        )
        slow_threshold = float(os.getenv("ANTFLY_E2E_SLOW_LOG_THRESHOLD_S", "60"))
        if total < slow_threshold:
            return
        relevant = [
            line
            for line in stateful_api.debug_logs().splitlines()
            if self.table_name in line
            or "structural reconcile" in line
            or "index repair" in line
        ]
        if relevant:
            print("E2E_SLOW_LOGS\n" + "\n".join(relevant[-200:]), flush=True)


def _ready_index(
    stateful_api, table_name: str, index_name: str, *, expected_docs: int
) -> dict | None:
    try:
        stats = _index_stats(stateful_api.get_index(table_name, index_name))
    except Exception:
        return None
    if stats.get("backfill_active", False):
        return None
    total_indexed = stats.get("doc_count", 0)
    if total_indexed < expected_docs:
        return None
    return stats


def _stable_table(
    stateful_api, table_name: str, *, expected_version: int
) -> dict | None:
    try:
        table = stateful_api.get_table(table_name)
    except Exception:
        return None
    if table.get("migration") is not None:
        return None
    if table["schema"]["version"] != expected_version:
        return None
    return table


def _schema_migration_diagnostics(
    stateful_api, table_name: str, index_name: str
) -> str:
    status = json.dumps(
        {
            "index": _safe_api_call(
                lambda: stateful_api.get_index(table_name, index_name)
            ),
            "indexes": _safe_api_call(lambda: stateful_api.list_indexes(table_name)),
            "table": _safe_api_call(lambda: stateful_api.get_table(table_name)),
        },
        indent=2,
        sort_keys=True,
    )
    logs = stateful_api.debug_logs()
    if not logs:
        return status
    return f"{status}\n[server logs]\n{logs}"


def _safe_api_call(fn) -> dict:
    try:
        return fn()
    except Exception as exc:
        message = f"{type(exc).__name__}: {exc}"
        return {"error": message[:4000]}
