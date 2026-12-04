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

"""PDF extraction, OCR routing, repair and searchable coverage through the public APIs."""

import base64
import json
import subprocess
import time
from pathlib import Path

import pytest
from helpers import wait_until
from test_artifacts import _pdf_from_objects
from test_grep_indexed import grep_binary


def create_pdf_table(api, table):
    prefix = f"/tables/{table}"
    artifact = "document_units_v1"
    index = "document_units_text"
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


def grep_config(api, table, tmp_path):
    artifact = "document_units_v1"
    index = "document_units_text"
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
    return config


@pytest.mark.reuse_antfly_process
def test_pdf_xref_layouts_publish_current_searchable_text(stateful_api, tmp_path):
    api = stateful_api
    table = f"xref_{time.time_ns()}"
    prefix = f"/tables/{table}"
    index = "document_units_text"
    layouts = {"table", "stream", "hybrid", "incremental"}
    fixtures = Path(__file__).resolve().parents[2] / "lib/pdf/testdata"
    create_pdf_table(api, table)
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
    config = grep_config(api, table, tmp_path)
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
            check=False,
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


@pytest.mark.reuse_antfly_process
def test_failed_middle_page_retains_last_page_and_repair_converges(
    stateful_api, tmp_path
):
    api = stateful_api
    table = f"pdfrepair_{time.time_ns()}"
    create_pdf_table(api, table)
    config = grep_config(api, table, tmp_path)

    def publish(broken):
        objects = [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [4 0 R 6 0 R 8 0 R] /Count 3 >>",
            b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        ]
        for n, text in enumerate(
            (
                "First checkpoint",
                "Repaired middle checkpoint",
                "Final marigold checkpoint",
            )
        ):
            objects.append(
                b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 300 200] /Resources << /Font << /F1 3 0 R >> >> /Contents %d 0 R >>"
                % (5 + 2 * n)
            )
            data = b"BT /F1 12 Tf 10 80 Td (%s) Tj ET" % text.encode()
            objects.append(
                b"<< /Length %d >>\nstream\n%s\nendstream" % (len(data), data)
                if n != 1 or not broken
                else b"42"
            )
        api.batch_write(
            table,
            inserts={
                "sample": {
                    "url": "data:application/pdf;base64,"
                    + base64.b64encode(_pdf_from_objects(objects)).decode(),
                    "filename": "sample.pdf",
                    "original_url": "gs://fixture/sample.pdf",
                    "metadata": {},
                    "permissions": {"public": False, "readers": ["user:test"]},
                    "indexed_at": 1700000000,
                    "version": "1" if broken else "2",
                }
            },
            sync_level="write",
        )

    def grep(word):
        proc = subprocess.run(
            [
                grep_binary(),
                "--no-config",
                "--table-config",
                str(config),
                "--json",
                "-F",
                word,
            ],
            text=True,
            check=False,
            capture_output=True,
            timeout=30,
        )
        events = [json.loads(line) for line in proc.stdout.splitlines()]
        assert events and events[-1]["type"] == "summary", (proc.stdout, proc.stderr)
        return (
            proc.returncode,
            [
                e["source"]["location"]["page_number"]
                for e in events
                if e["type"] == "match"
            ],
            events[-1]["stats"],
        )

    def page_ids():
        hits = api.post(
            f"/tables/{table}/query",
            {
                "fields": ["provenance"],
                "hierarchy": {
                    "children": {
                        "parent": {"level": "source", "id": "sample"},
                        "level": "unit",
                    }
                },
                "order_by": [{"field": "_hierarchy.position"}, {"field": "_id"}],
                "limit": 8,
            },
        )["responses"][0]["hits"]["hits"]
        return [(h["_id"], h["_source"]["provenance"]["page_number"]) for h in hits]

    publish(True)
    assert wait_until(lambda: grep("marigold")[1] == [3], timeout_s=60)
    rc, matches, stats = grep("marigold")
    assert (rc, matches, stats["scan_complete"], stats["coverage_complete"]) == (
        2,
        [3],
        True,
        False,
    )
    before = page_ids()
    assert [n for _, n in before] == [1, 2, 3]
    rc, matches, stats = grep("absent-token")
    assert (rc, matches, stats["scan_complete"], stats["coverage_complete"]) == (
        2,
        [],
        True,
        False,
    )
    publish(False)
    assert wait_until(lambda: grep("Repaired")[:2] == (0, [2]), timeout_s=60)
    assert page_ids() == before
    assert grep("marigold")[:2] == (0, [3])
    rc, matches, stats = grep("absent-token")
    assert (rc, matches, stats["scan_complete"], stats["coverage_complete"]) == (
        1,
        [],
        True,
        True,
    )


@pytest.mark.reuse_antfly_process
def test_mixed_page_auto_ocr_baseline(stateful_api, pdf_ocr_e2e_server):
    """Measure current auto routing independently of the offline candidate."""
    from test_artifacts import _document_units_asset_enrichment, _manifest_ready

    api = stateful_api
    table = f"mixed_ocr_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    recipe = _document_units_asset_enrichment()
    recipe["producer_json"]["config"]["ocr"] = {
        "mode": "auto",
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base",
            "api_url": pdf_ocr_e2e_server.reader_api_url,
        },
    }
    recipe["producer_json"] = json.dumps(recipe["producer_json"])
    api.put(f"/tables/{table}/artifacts/document_units_v1/enrichment", recipe)
    cases = {
        "title": 1,
        "glyph-loss": 1,
        "masked-loss": 0,
        "hidden": 0,
        "mixed": 0,
        "decoration": 0,
        "replacement": 0,
        "digital": 0,
    }
    directory = Path(__file__).resolve().parents[2] / "lib/pdf/testdata/page-quality"
    docs = {}
    for key in cases:
        data = (directory / (key + ".pdf")).read_bytes()
        docs[key] = {
            "filename": key + ".pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": "data:application/pdf;base64," + base64.b64encode(data).decode(),
        }
    api.batch_write(table, inserts=docs, sync_level="write")
    observed = {}
    for key in cases:
        manifest = wait_until(
            lambda key=key: _manifest_ready(api, table, key), timeout_s=60
        )
        assert manifest is not None, key
        observed[key] = manifest["ocr_attempted_count"]
    assert observed == cases
