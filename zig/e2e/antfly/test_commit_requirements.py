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

"""Native HTTP, coordinator, Raft and storage prepared-effect contracts."""

from __future__ import annotations

import os
import time

from helpers import wait_until
from test_artifacts import DOCUMENT_UNITS_ARTIFACT, _provision_artifact_full_text


def _commit_direct_when_ready(api, table, inserts):
    # Catalog publication precedes validation of the physical producer on
    # each Raft owner. A definite pre-admission rejection can be retried.
    deadline = time.monotonic() + 30
    while True:
        reply = api.s.post(
            f"{api.url}/tables/{table}/batch",
            json={
                "commit_requires": "direct_enrichments",
                "sync_level": "write",
                "inserts": inserts,
            },
            timeout=15,
        )
        if (
            reply.status_code != 503
            or reply.text != "write unavailable"
            or time.monotonic() >= deadline
        ):
            assert reply.ok, reply.text
            return reply.json()
        time.sleep(0.1)


def test_direct_seed_write_commits_mapped_and_explicit_external_assets(stateful_api):
    """The prepared packet can introduce effects absent from the request."""
    table = f"direct_seed_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=1)
    stateful_api.put(
        f"/tables/{table}/artifacts/notes/enrichment",
        {
            "kind": "asset",
            "content_type": "text/plain",
            "seed": {"field": "legacy", "format": "text", "on_missing": "generate"},
        },
    )
    for source, expected in (
        ({"legacy": "mapped"}, "mapped"),
        ({"_artifacts": {"notes": {"value": "explicit"}}}, "explicit"),
        ({"_artifacts": {"notes": None}}, None),
    ):
        result = _commit_direct_when_ready(
            stateful_api, table, {"doc": {"body": "source", **source}}
        )
        assert result["status"].startswith("committed"), result
        row = stateful_api.get(
            f"/tables/{table}/documents/doc?fields=_artifacts&artifact_view=seed"
        )
        if expected is None:
            assert "notes" not in (row.get("_artifacts") or {}), row
        else:
            assert row["_artifacts"]["notes"]["value"] == expected, row


def test_direct_gate_commits_extraction_transforms_deletes_and_transactions(
    stateful_api,
):
    table = f"commit_requirements_{time.time_ns()}"
    audit = f"{table}_audit"
    stateful_api.create_table(table, num_shards=1)
    stateful_api.create_table(audit, num_shards=1)
    stateful_api.put(
        f"/tables/{table}/artifacts/extraction/enrichment",
        {
            "kind": "asset",
            "field": "url",
            "content_type": "application/json",
            "producer": {
                "type": "document_extraction",
                "config": {
                    "source": {
                        "filename_field": "filename",
                        "content_type_field": "mime_type",
                    }
                },
            },
        },
    )

    def configured():
        metadata = stateful_api.get(f"/tables/{table}")
        return any(
            item.get("name") == "extraction"
            for item in metadata.get("artifact_enrichments", [])
        )

    def source(text):
        return {
            "url": f"data:text/plain,{text}",
            "filename": "doc.txt",
            "mime_type": "text/plain",
            "counter": 1,
        }

    def assert_extracted(key):
        artifacts = stateful_api.get(
            f"/tables/{table}/documents/{key}/artifacts?detail=raw"
        )
        assert any(
            item["artifact_name"] == "extraction" for item in artifacts["artifacts"]
        ), artifacts

    assert wait_until(configured, timeout_s=30, interval_s=0.1)
    first = _commit_direct_when_ready(
        stateful_api, table, {"doc": source("alpha%20beta"), "victim": source("retire")}
    )
    assert first["status"].startswith("committed"), first
    assert_extracted("doc")

    # A partial seed leaves extraction to replay. Admitting it would commit
    # the other changes before this required producer had succeeded.
    partial = stateful_api.s.post(
        f"{stateful_api.url}/tables/{table}/batch",
        json={
            "commit_requires": "direct_enrichments",
            "sync_level": "write",
            "inserts": {
                "deferred": {
                    "url": "gs://bucket/report.pdf",
                    "_artifacts": {
                        "extraction": {
                            "value": {
                                "partial": True,
                                "units": [{"page_number": 2, "text": "seeded"}],
                            }
                        }
                    },
                }
            },
            "deletes": ["victim"],
        },
        timeout=15,
    )
    assert partial.status_code == 400, partial.text
    assert stateful_api.lookup_key(table, "victim")["counter"] == 1
    absent = stateful_api.s.get(
        f"{stateful_api.url}/tables/{table}/documents/deferred", timeout=15
    )
    assert absent.status_code == 404, absent.text

    changed = stateful_api.post(
        f"/tables/{table}/batch",
        {
            "commit_requires": "direct_enrichments",
            "sync_level": "write",
            "transforms": [
                {
                    "key": "doc",
                    "operations": [{"op": "$inc", "path": "$.counter", "value": 1}],
                }
            ],
            "deletes": ["victim"],
        },
    )
    assert changed["status"].startswith("committed"), changed
    assert stateful_api.lookup_key(table, "doc")["counter"] == 2
    response = stateful_api.s.get(
        f"{stateful_api.url}/tables/{table}/documents/victim", timeout=30
    )
    assert response.status_code == 404, response.text
    assert_extracted("doc")

    committed = stateful_api.post(
        "/batch",
        {
            "commit_requires": "direct_enrichments",
            "sync_level": "write",
            "tables": {
                table: {"inserts": {"transactional": source("prepared%20vote")}},
                audit: {"inserts": {"accepted": {"counter": 1}}},
            },
        },
    )
    assert committed["tables"][table]["inserted"] == 1, committed
    assert committed["tables"][audit]["inserted"] == 1, committed
    assert_extracted("transactional")
    assert stateful_api.lookup_key(audit, "accepted")["counter"] == 1

    # A direct producer failure must abort every participant, including deletes.
    rejected = stateful_api.s.post(
        f"{stateful_api.url}/batch",
        json={
            "commit_requires": "direct_enrichments",
            "sync_level": "write",
            "tables": {
                table: {
                    "inserts": {
                        "invalid": {
                            "url": "data:application/pdf;base64,bm90IGEgcGRm",
                            "filename": "broken.pdf",
                            "mime_type": "application/pdf",
                        }
                    },
                    "deletes": ["doc"],
                },
                audit: {"deletes": ["accepted"]},
            },
        },
    )
    assert rejected.status_code >= 400, rejected.text
    assert stateful_api.lookup_key(table, "doc")["counter"] == 2
    assert stateful_api.lookup_key(audit, "accepted")["counter"] == 1
    absent = stateful_api.s.get(
        f"{stateful_api.url}/tables/{table}/documents/invalid", timeout=30
    )
    assert absent.status_code == 404, absent.text


def test_page_chunk_seeds_survive_replica_apply_and_reject_direct_replay(stateful_api):
    table = f"page_seeds_{time.time_ns()}"
    api = stateful_api
    api.create_table(table, num_shards=1)
    _provision_artifact_full_text(api, table, chunk_size=64)
    page = {"text": "Quarterly revenue grew.", "page_number": 1}
    row = {
        "url": "data:text/plain,origin",
        "mime_type": "text/plain",
        "filename": "report.txt",
        "version": "1",
        "_artifacts": {DOCUMENT_UNITS_ARTIFACT: {"value": {"units": [page]}}},
    }
    batch = f"{api.url}/tables/{table}/batch"
    raft = os.environ.get("ANTFLY_E2E_STATEFUL_RAFT") == "1"

    def prepared():
        # Early writes after DDL can still use apply-time acceptance.
        reply = api.s.post(
            batch, json={"inserts": {"warm": row}, "sync_level": "write"}, timeout=15
        )
        if reply.status_code == 503 and reply.text.strip() == "write unavailable":
            return False
        assert reply.ok, reply.text
        return not raft or bool(reply.json().get("seeds"))

    assert wait_until(prepared, timeout_s=30, interval_s=0.2)
    chunks = [
        {
            "_chunk_id": i,
            "_content": page["text"][start:end],
            "_start_char": start,
            "_end_char": end,
            "_parent_unit_id": "page:000001",
        }
        for i, (start, end) in enumerate([(0, 17), (18, 23)])
    ]
    row["_chunks"] = {"document_chunks_v1": chunks}
    payload = {"inserts": {"doc": row}, "sync_level": "write"}
    rejected = api.s.post(
        batch, json={**payload, "commit_requires": "direct_enrichments"}, timeout=15
    )
    assert rejected.status_code == 400, rejected.text
    absent = api.s.get(f"{api.url}/tables/{table}/documents/doc", timeout=15)
    assert absent.status_code == 404, absent.text

    reply = api.s.post(batch, json=payload, timeout=15)
    assert reply.ok, reply.text
    stored = api.get(f"/tables/{table}/documents/doc?fields=_chunks&artifact_view=seed")
    assert stored["_chunks"] == row["_chunks"], stored
