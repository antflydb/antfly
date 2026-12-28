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

"""Partial extraction seeds replace their pages of a real PDF extraction (#1791).

PDF reading is compiled out of the Zig DB tests, which cover the seed record
and the page overlay separately; this drives both through the binary.
"""

import base64
import json
import os
import re
import subprocess
from pathlib import Path
from urllib.parse import quote

import conftest as harness
import pytest
import requests
from helpers import wait_until

SEEDED_PAGE_TWO = "Seeded text of the second page."


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_partial_extraction_seed_replaces_its_page_of_a_real_pdf(storage_engine):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(
        binary, "127.0.0.1", 0, storage_engine=storage_engine
    )
    failed = True
    try:
        with requests.Session() as session:
            session.headers["Connection"] = "close"

            def request(method, path, body=None):
                return session.request(
                    method, server.api_url + path, json=body, timeout=30
                )

            def checked(method, path, body=None):
                response = request(method, path, body)
                assert response.ok, response.text
                return response.json()

            checked("POST", "/tables/docs", {"num_shards": 1})
            checked(
                "PUT",
                "/tables/docs/artifacts/document_units_v1/enrichment",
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
                            },
                        },
                    },
                },
            )
            pdf = (
                Path(__file__).resolve().parents[2]
                / "lib/pdf/testdata/two_page_text_fixture.pdf"
            ).read_bytes()
            source_id = "doc:partial"
            document = {
                "filename": "two-pages.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64,"
                + base64.b64encode(pdf).decode("ascii"),
                "_artifacts": {
                    "document_units_v1": {
                        "value": {
                            "partial": True,
                            "units": [{"text": SEEDED_PAGE_TWO, "page_number": 2}],
                        }
                    }
                },
            }
            written = checked(
                "POST",
                "/tables/docs/batch",
                {"inserts": {source_id: document}, "sync_level": "write"},
            )
            # Outcomes are reported where the write's seeds were prepared
            # (see BatchResponse.seeds); when present, the seed is accepted.
            if "seeds" in written:
                assert any(
                    item.get("name") == "document_units_v1"
                    and item.get("outcome") == "accepted"
                    for item in written["seeds"]
                ), written

            manifest_path = (
                f"/tables/docs/documents/{quote(source_id, safe='')}"
                "/artifacts/document_units_v1?detail=raw"
            )

            def ready_manifest():
                response = request("GET", manifest_path)
                if response.status_code == 404:
                    return None
                assert response.ok, response.text
                current = response.json()
                if (
                    current.get("unit_count") == 2
                    and current.get("merge_status") == "converged"
                ):
                    return current
                return None

            manifest = wait_until(ready_manifest, timeout_s=60, interval_s=0.1)
            assert manifest is not None
            assert manifest["route_type"] == "pdf"

            hits = checked(
                "POST",
                "/tables/docs/query",
                {
                    "fields": ["unit_id", "text", "provenance.page_number"],
                    "hierarchy": {
                        "children": {
                            "parent": {"level": "source", "id": source_id},
                            "level": "unit",
                        }
                    },
                    "order_by": [{"field": "_hierarchy.position"}],
                    "limit": 10,
                },
            )["responses"][0]["hits"]["hits"]
            pages = {
                hit["_source"]["provenance"]["page_number"]: hit["_source"]["text"]
                for hit in hits
            }
            assert sorted(pages) == [1, 2]
            # The PDF supplies page one; the seed supplies page two.
            assert pages[1].strip()
            assert SEEDED_PAGE_TWO not in pages[1]
            assert pages[2] == SEEDED_PAGE_TWO
        failed = False
    finally:
        server.stop(test_failed=failed)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_page_repair_republishes_only_selected_ocr(
    tmp_path, storage_engine, pdf_ocr_e2e_server
):
    from test_grep_indexed import grep_binary

    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(
        binary, "127.0.0.1", 0, storage_engine=storage_engine
    )
    failed = True
    try:
        with requests.Session() as session:

            def call(method, path, **kwargs):
                return session.request(
                    method, server.api_url + path, timeout=30, **kwargs
                )

            def put(method, path, body):
                response = call(method, path, json=body)
                assert response.ok, response.text
                return response.json()

            pdf_ocr_e2e_server.truncate_reads = True
            artifact = "document_units_v1"
            put("POST", "/tables/docs", {"num_shards": 1})
            put(
                "PUT",
                f"/tables/docs/artifacts/{artifact}/enrichment",
                {
                    "kind": "asset",
                    "field": "url",
                    "content_type": "application/json",
                    "producer": {
                        "type": "document_extraction",
                        "config": {
                            "ocr": {
                                "mode": "always",
                                "reader": {
                                    "provider": "antfly",
                                    "model": "antflydb/Florence-2-base",
                                    "api_url": pdf_ocr_e2e_server.reader_api_url,
                                },
                            }
                        },
                    },
                },
            )
            put(
                "POST",
                "/tables/docs/indexes/document_units_text",
                {
                    "type": "full_text",
                    "sources": [{"artifact": artifact, "field": "text"}],
                },
            )
            pdf = (
                Path(__file__).resolve().parents[2]
                / "lib/pdf/testdata/two_page_text_fixture.pdf"
            ).read_bytes()
            # Preserve the original PDF object offsets while removing both pages' text.
            blank, count = re.subn(
                rb"\(([^()]*)\)\s*Tj", lambda m: b" " * len(m[0]), pdf
            )
            assert count >= 2
            put(
                "POST",
                "/tables/docs/batch",
                {
                    "inserts": {
                        "scan": {
                            "url": "data:application/pdf;base64,"
                            + base64.b64encode(blank).decode(),
                            "filename": "scan.pdf",
                            "permissions": {"public": False, "readers": ["user:test"]},
                            "indexed_at": 1700000000,
                            "metadata": {"page_start": 1, "page_end": 2},
                            "version": "1",
                            "original_url": "gs://fixture/scan.pdf",
                        }
                    },
                    "sync_level": "write",
                },
            )
            path = f"/tables/docs/documents/scan/artifacts/{artifact}?detail=raw"

            def published(after):
                res = call("GET", path)
                if res.status_code == 404:
                    return None
                res.raise_for_status()
                value = res.json()
                return (
                    value
                    if value.get("merge_status") == "converged"
                    and value.get("generation", 0) > after
                    else None
                )

            def pages():
                hits = put(
                    "POST",
                    "/tables/docs/query",
                    {
                        "fields": ["text", "provenance"],
                        "hierarchy": {
                            "children": {
                                "parent": {"level": "source", "id": "scan"},
                                "level": "unit",
                            }
                        },
                        "order_by": [
                            {"field": "_hierarchy.position"},
                            {"field": "_id"},
                        ],
                        "limit": 3,
                    },
                )["responses"][0]["hits"]["hits"]
                return {
                    h["_source"]["provenance"]["page_number"]: h["_source"]
                    for h in hits
                }

            original = wait_until(lambda: published(0), timeout_s=60, interval_s=0.2)
            before = pages()
            assert original["ocr_failed_count"] == 2, original
            reads = pdf_ocr_e2e_server.stats()["requests"]
            assert reads
            assert before[2]["provenance"]["extraction_status"] == "failed_ocr"
            version = call("GET", "/tables/docs/documents/scan").headers[
                "X-Antfly-Version"
            ]
            repair = {
                "generation": original["generation"],
                "source_fingerprint": original["source_fingerprint"],
            }
            unit = {
                "page_number": 1,
                "text": "needle-from-repair",
                "reader_model": "fixture-reader",
                "reader_revision": "revision-a",
            }

            page_box = before[1]["provenance"]["page_bbox"]
            unit["page_bbox"] = page_box
            x0, y0, x1, y1 = page_box
            crop = [x0, y0, (x0 + x1) / 2, (y0 + y1) / 2]
            unit["text_regions"] = [{"span": [0, len(unit["text"])], "bbox": crop}]

            def batch():
                return {
                    "transforms": [
                        {
                            "key": "scan",
                            "expected_version": version,
                            "operations": [
                                {
                                    "op": "$set",
                                    "path": f"_artifacts.{artifact}",
                                    "value": {
                                        "value": {"repair": repair, "units": [unit]}
                                    },
                                }
                            ],
                        }
                    ],
                    "sync_level": "write",
                }

            def expect_rejected(payload):
                response = call("POST", "/tables/docs/batch", json=payload)
                assert response.status_code in (400, 409), response.text

            # Mixing source and seed operations bypasses the ordinary
            # seed-only binding rule. A repair still needs the observed row.
            unbound = batch()
            transform = unbound["transforms"][0]
            del transform["expected_version"]
            transform["operations"].append(
                {"op": "$set", "path": "version", "value": "2"}
            )
            expect_rejected(unbound)
            direct = batch()
            direct["commit_requires"] = "direct_enrichments"
            expect_rejected(direct)
            repair["source_fingerprint"] = "other-source"
            expect_rejected(batch())
            repair["source_fingerprint"] = original["source_fingerprint"]
            unit["page_number"] = 3
            expect_rejected(batch())
            unit["page_number"] = 1
            put("POST", "/tables/docs/batch", batch())
            updated = wait_until(
                lambda: published(original["generation"]), timeout_s=60, interval_s=0.2
            )
            assert updated is not None, (
                "page repair did not publish the next generation"
            )
            assert updated["source_fingerprint"] == repair["source_fingerprint"]
            found = pages()
            assert found[1]["text"] == unit["text"]
            assert found[1]["provenance"]["reader_revision"] == "revision-a"
            assert found[1]["provenance"]["text_regions"][0]["bbox"] == crop
            assert (
                found[2]["provenance"]["extraction_status"]
                == before[2]["provenance"]["extraction_status"]
            )
            assert found[2]["text"] == before[2]["text"]
            assert updated["ocr_failed_page_numbers"] == [2]
            assert pdf_ocr_e2e_server.stats()["requests"] == reads
            assert json.loads(updated["manifest_json"])["incomplete_unit_count"] == 1
            expect_rejected(batch())

            def indexed():
                result = put(
                    "POST",
                    "/tables/docs/query",
                    {
                        "full_text_index": "document_units_text",
                        "full_text_search": {"match": "needle", "field": "text"},
                        "fields": ["text"],
                        "limit": 4,
                    },
                )
                return any(
                    hit["hierarchy"]["parent_doc_key"] == "scan"
                    and hit["hierarchy"]["artifact"]["name"] == artifact
                    and hit["hierarchy"]["artifact"]["unit_id"] == "page:000001"
                    and hit["_source"]["text"] == unit["text"]
                    for hit in result["responses"][0]["hits"]["hits"]
                )

            assert wait_until(indexed, timeout_s=30, interval_s=0.25)

            def repair_second_page():
                repair["generation"] = updated["generation"]
                unit.clear()
                unit.update(
                    page_number=2,
                    text="second repair",
                    reader_model="other-reader",
                    reader_revision="revision-b",
                )
                put("POST", "/tables/docs/batch", batch())
                final = wait_until(
                    lambda: published(updated["generation"]),
                    timeout_s=60,
                    interval_s=0.2,
                )
                assert final is not None
                manifest = json.loads(final["manifest_json"])
                assert manifest["incomplete_unit_count"] == 0
                assert (
                    manifest["reprocess_sequence"]
                    > json.loads(updated["manifest_json"])["reprocess_sequence"]
                    > 0
                )
                after = pages()
                assert after[1] == found[1]
                assert after[2]["text"] == "second repair"
                assert after[2]["provenance"]["reader_revision"] == "revision-b"
                assert pdf_ocr_e2e_server.stats()["requests"] == reads

            # Lite serves live reads. The cross-request snapshot used by the
            # grep CLI is available on the native engine used by Grepstein.
            if storage_engine == "lite":
                repair_second_page()
                failed = False
                return

            config = tmp_path / "grep.json"
            config.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "endpoint": server.api_url,
                        "principals": ["user:test"],
                        "tables": [
                            {
                                "name": "docs",
                                "table": "docs",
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
                                        "index": "document_units_text",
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

            def grep():
                result = subprocess.run(
                    [
                        grep_binary(),
                        "--no-config",
                        "--table-config",
                        str(config),
                        unit["text"],
                    ],
                    check=False,
                    capture_output=True,
                    timeout=20,
                )
                if result.returncode == 2:
                    diagnostics = result.stderr.decode().splitlines()
                    # grep samples readiness on both sides of its scan.
                    # An index publication between them invalidates that
                    # observation, even if the repaired text was visible.
                    changed = "incomplete extraction coverage (observation_changed)"
                    incomplete = "incomplete extraction coverage (source_incomplete)"
                    assert diagnostics and all(
                        incomplete in line or changed in line for line in diagnostics
                    ), diagnostics
                    if any(changed in line for line in diagnostics):
                        return None
                else:
                    assert result.returncode in (0, 1), result.stderr
                return result if unit["text"].encode() in result.stdout else None

            result = wait_until(grep, timeout_s=30, interval_s=0.25)
            assert result is not None, "indexed grep did not find the repaired PDF page"
            assert (
                b"incomplete extraction coverage (source_incomplete)" in result.stderr
            )
            assert unit["text"].encode() in result.stdout
            repair_second_page()
        failed = False
    finally:
        server.stop(test_failed=failed)
