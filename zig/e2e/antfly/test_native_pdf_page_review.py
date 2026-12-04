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

"""Search retained incomplete pages with reviewed PDF evidence."""

import base64
import hashlib
import json
import os
import re
from pathlib import Path

import conftest as harness
import pytest
import requests
from helpers import wait_until


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_native_partial_review_search_correction_withdrawal(
    storage_engine, pdf_ocr_e2e_server
):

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
                    "execution": {"accept_page_reviews": True},
                    "content_type": "application/json",
                    "producer_json": json.dumps(
                        {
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
                        }
                    ),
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

            def submit(generation, word):
                version = call("GET", "/tables/docs/documents/scan").headers[
                    "X-Antfly-Version"
                ]
                review = {
                    "artifact": artifact,
                    "generation": generation,
                    "pdf_sha256": hashlib.sha256(blank).hexdigest(),
                    "source_fingerprint": original["source_fingerprint"],
                    "page": 1,
                    "reviewer": "fixture-reviewer",
                    "fragments": [{"text": word, "bbox": [0.1, 0.2, 0.3, 0.4]}]
                    if word
                    else [],
                }
                put(
                    "POST",
                    "/transactions/commit",
                    {
                        "tables": {
                            "docs": {
                                "transforms": [
                                    {
                                        "key": "scan",
                                        "upsert": False,
                                        "operations": [
                                            {
                                                "op": "$set",
                                                "path": "antfly_pdf_page_review",
                                                "value": review,
                                            }
                                        ],
                                    }
                                ]
                            }
                        },
                        "read_set": [
                            {"table": "docs", "key": "scan", "version": version}
                        ],
                        "sync_level": "write",
                    },
                )
                # A metadata-only write may not schedule this producer. The existing
                # reprocess endpoint can drive a still-pending observation.
                updated = wait_until(
                    lambda: published(generation), timeout_s=3, interval_s=0.2
                )
                if updated is None:
                    put("POST", path.split("?")[0] + "/reprocess", {})
                    updated = wait_until(
                        lambda: published(generation), timeout_s=45, interval_s=0.2
                    )
                assert updated and updated["ocr_failed_count"] == 2, updated
                assert updated["source_fingerprint"] == original["source_fingerprint"]
                assert pdf_ocr_e2e_server.stats()["requests"] == reads
                return updated["generation"]

            def indexed(word):
                result = put(
                    "POST",
                    "/tables/docs/query",
                    {
                        "full_text_index": "document_units_text",
                        "full_text_search": {"match": word, "field": "text"},
                        "limit": 4,
                    },
                )
                return any(
                    hit["_id"] == "scan"
                    for hit in result["responses"][0]["hits"]["hits"]
                )

            g = submit(original["generation"], "heliotrope")
            after = pages()
            assert after[1]["text"].endswith("heliotrope")
            assert after[1]["provenance"]["page_review"]["coverage"] == "partial"
            assert (
                after[1]["provenance"]["page_review"]["reviewer"] == "fixture-reviewer"
            )
            assert after[1]["provenance"]["extraction_status"] == "failed_ocr"
            assert after[2]["text"] == before[2]["text"]
            assert wait_until(lambda: indexed("heliotrope"), timeout_s=30)
            g = submit(g, "amethyst")
            assert wait_until(
                lambda: indexed("amethyst") and not indexed("heliotrope"), timeout_s=30
            )
            submit(g, "")
            assert pages()[1]["text"] == before[1]["text"]
            assert wait_until(lambda: not indexed("amethyst"), timeout_s=30)
        failed = False
    finally:
        server.stop(test_failed=failed)
