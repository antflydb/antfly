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

"""Equivalent cross-reference layouts must publish the same searchable page."""

import base64
import json
import subprocess
import time
from pathlib import Path

import pytest
from helpers import wait_until
from test_grep_indexed import grep_binary


@pytest.mark.reuse_antfly_process
def test_pdf_xref_layouts_publish_current_searchable_text(stateful_api, tmp_path):
    api = stateful_api
    table = f"xref_{time.time_ns()}"
    prefix = f"/tables/{table}"
    artifact = "document_units_v1"
    index = "document_units_text"
    layouts = {"table", "stream", "hybrid", "incremental"}
    fixtures = Path(__file__).resolve().parents[2] / "lib/pdf/testdata"
    api.post(prefix, {"num_shards": 1})
    api.put(
        f"{prefix}/artifacts/{artifact}/enrichment",
        {
            "kind": "asset",
            "field": "url",
            "content_type": "application/json",
            "producer_json": json.dumps(
                {
                    "type": "document_extraction",
                    # The complete expected page is the single seven-letter fixture word.
                    "config": {"native_text": {"quality": {"min_chars": 7}}},
                }
            ),
        },
    )
    api.post(
        f"{prefix}/indexes/{index}",
        {
            "type": "full_text",
            "sources": [{"artifact": artifact, "field": "text"}],
        },
    )
    docs = {}
    for layout in layouts:
        filename = f"xref-{layout}.pdf"
        pdf = (fixtures / filename).read_bytes()
        docs[layout] = {
            "url": "data:application/pdf;base64," + base64.b64encode(pdf).decode(),
            "filename": filename,
            "original_url": f"gs://fixture/{filename}",
            "version": "1",
            "indexed_at": 1700000000,
            "metadata": {},
            "permissions": {"public": False, "readers": ["user:test"]},
        }
    api.batch_write(table, inserts=docs, sync_level="write")

    def hits(word):
        result = api.post(
            f"{prefix}/query",
            {
                "full_text_index": index,
                "full_text_search": {"match": word, "field": "text"},
                "limit": len(layouts),
            },
        )
        return {hit["_id"] for hit in result["responses"][0]["hits"]["hits"]}

    assert wait_until(lambda: hits("CURRENT") == layouts, timeout_s=60)
    assert hits("OBSOLETE") == set()
    for layout in layouts:
        units = api.post(
            f"{prefix}/query",
            {
                "fields": ["text", "provenance"],
                "hierarchy": {
                    "children": {
                        "parent": {"level": "source", "id": layout},
                        "level": "unit",
                    }
                },
                "order_by": [{"field": "_hierarchy.position"}, {"field": "_id"}],
                "limit": 2,
            },
        )["responses"][0]["hits"]["hits"]
        [page] = [hit["_source"] for hit in units]
        assert page["text"].strip() == "CURRENT"
        assert page["provenance"]["native_text_diagnostics"]["glyph_mappings"] == {
            "direct": 0,
            "fallback": 7,
            "unresolved": 0,
        }
    config = tmp_path / "grep.json"
    config.write_text(
        json.dumps(
            {
                "version": 1,
                "endpoint": api.url,
                "principals": ["user:test"],
                "tables": [
                    {
                        "name": table,
                        "table": table,
                        "fields": {
                            "uri": "original_url",
                            "path": "filename",
                            "revision": "version",
                            "permissions": "permissions",
                            "indexed_at": "indexed_at",
                            "metadata": "metadata",
                        },
                        "streams": [
                            {
                                "name": "extracted",
                                "artifact": artifact,
                                "index": index,
                                "field": "text",
                                "purpose": "extraction",
                                "default": True,
                                "boundary": "unit",
                                "location_field": "provenance",
                            }
                        ],
                    }
                ],
            }
        )
    )
    for word, status, count in (("CURRENT", 0, len(layouts)), ("OBSOLETE", 1, 0)):
        result = subprocess.run(
            [
                grep_binary(),
                "--no-config",
                "--table-config",
                str(config),
                "--json",
                "-F",
                word,
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == status, (result.stdout, result.stderr)
        events = [json.loads(line) for line in result.stdout.splitlines()]
        assert sum(event["type"] == "match" for event in events) == count
        assert (
            events[-1]["stats"]["scan_complete"]
            and events[-1]["stats"]["coverage_complete"]
        )
