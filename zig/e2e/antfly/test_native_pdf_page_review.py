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
import subprocess

import conftest as harness
import pytest
import requests
from helpers import wait_until
from test_artifacts import _pdf_from_objects
from test_grep_indexed import grep_binary


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_native_partial_review_search_correction_withdrawal(
    tmp_path, storage_engine, pdf_ocr_e2e_server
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

            pdf_ocr_e2e_server.recovery_crop_text = "unverified crop"
            pdf_ocr_e2e_server.truncating_widths = {201}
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
                                "render": {"dpi": 72},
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
            # A solid plate with a native footer has visible material that a
            # truncated reader cannot certify. Page two is a healthy control.
            objects = [
                b"<< /Type /Catalog /Pages 2 0 R >>",
                b"<< /Type /Pages /Kids [4 0 R 6 0 R] /Count 2 >>",
                b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
            ]
            for page in (1, 2):
                stream = b"q 0.1 0.6 0.2 rg 0 80 201 100 re f Q BT /F1 18 Tf 20 50 Td (FOOTER) Tj ET"
                objects.extend(
                    [
                        (
                            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {200 + page} 180] "
                            f"/Resources << /Font << /F1 3 0 R >> >> /Contents {2 * page + 3} 0 R >>"
                        ).encode(),
                        f"<< /Length {len(stream)} >>\nstream\n".encode()
                        + stream
                        + b"\nendstream",
                    ]
                )
            pdf = _pdf_from_objects(objects)
            put(
                "POST",
                "/tables/docs/batch",
                {
                    "inserts": {
                        "scan": {
                            "url": "data:application/pdf;base64,"
                            + base64.b64encode(pdf).decode(),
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
            assert original["ocr_failed_count"] == 1, original
            reads = pdf_ocr_e2e_server.stats()["requests"]
            assert reads
            assert before[2]["provenance"]["extraction_status"] != "failed_ocr"

            def submit(generation, word, target=1):
                version = call("GET", "/tables/docs/documents/scan").headers[
                    "X-Antfly-Version"
                ]
                review = {
                    "pdf_sha256": hashlib.sha256(pdf).hexdigest(),
                    "reviewer": "fixture-reviewer",
                    "fragments": [{"text": word, "bbox": [0.1, 0.2, 0.3, 0.4]}]
                    if word
                    else [],
                }

                def batch(page, gen):
                    seed = {
                        "repair": {
                            "generation": gen,
                            "source_fingerprint": original["source_fingerprint"],
                        },
                        "units": [{"page_number": page, "review": review}],
                    }
                    return {
                        "sync_level": "write",
                        "transforms": [
                            {
                                "key": "scan",
                                "expected_version": version,
                                "operations": [
                                    {
                                        "op": "$set",
                                        "path": f"_artifacts.{artifact}",
                                        "value": {"value": seed},
                                    }
                                ],
                            }
                        ],
                    }

                if target == 1 and generation == original["generation"]:
                    assert call(
                        "POST", "/tables/docs/batch", json=batch(2, generation)
                    ).status_code in (400, 409)
                if word:
                    review["fragments"][0]["bbox"][0] = "0.1"
                    assert call(
                        "POST", "/tables/docs/batch", json=batch(target, generation)
                    ).status_code in (400, 409)
                    review["fragments"][0]["bbox"][0] = 0.1
                review["pdf_sha256"] = "0" * 64
                assert call(
                    "POST", "/tables/docs/batch", json=batch(target, generation)
                ).status_code in (400, 409)
                review["pdf_sha256"] = hashlib.sha256(pdf).hexdigest()
                put("POST", "/tables/docs/batch", batch(target, generation))
                updated = wait_until(
                    lambda: published(generation), timeout_s=45, interval_s=0.2
                )
                assert call(
                    "POST", "/tables/docs/batch", json=batch(target, generation)
                ).status_code in (400, 409)
                assert updated and updated["ocr_failed_count"] == 1, updated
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
                        "fields": [],
                        "hierarchy": {
                            "group_by": {
                                "level": "source",
                                "matches": {"limit": 1, "fields": []},
                            }
                        },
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

            if storage_engine == "local":
                result = subprocess.run(
                    [
                        grep_binary(),
                        "--no-config",
                        "--table-config",
                        str(config),
                        "--json",
                        "-F",
                        "heliotrope",
                    ],
                    check=False,
                    capture_output=True,
                    timeout=30,
                    text=True,
                )
                assert result.returncode == 2, (result.stdout, result.stderr)
                events = [json.loads(line) for line in result.stdout.splitlines()]
                matches = [event for event in events if event["type"] == "match"]
                assert len(matches) == 1, events
                assert (
                    matches[0]["source"]["location"]["page_review"]["coverage"]
                    == "partial"
                )
                assert (
                    events[-1]["stats"]["scan_complete"]
                    and not events[-1]["stats"]["coverage_complete"]
                )
            pdf_ocr_e2e_server.whole_page_text = (
                "Equipment label serial number A12345678"
            )
            accepted = put("POST", path.split("?")[0] + "/reprocess", {})
            refreshed = wait_until(lambda: published(g), timeout_s=45)
            assert refreshed
            assert (
                json.loads(refreshed["manifest_json"])["reprocess_sequence"]
                == accepted["accepted_sequence"]
            )
            g = refreshed["generation"]
            current = pages()
            assert current[1]["text"].count("heliotrope") == 1
            assert (
                current[1]["provenance"]["page_review"]
                == after[1]["provenance"]["page_review"]
            )
            assert pdf_ocr_e2e_server.whole_page_text in current[2]["text"]
            reads = pdf_ocr_e2e_server.stats()["requests"]
            second = current[2]["provenance"]
            assert second["extraction_status"] != "failed_ocr"
            assert second["quality"]["status"] == "needs_review"
            g = submit(g, "alabaster", target=2)
            assert "heliotrope" in pages()[1]["text"]
            assert "alabaster" in pages()[2]["text"]
            g = submit(g, "amethyst")
            assert wait_until(
                lambda: indexed("amethyst") and not indexed("heliotrope"), timeout_s=30
            )
            g = submit(g, "")
            retained = pages()
            assert "alabaster" in retained[2]["text"]
            assert retained[1]["text"] == before[1]["text"]
            assert wait_until(lambda: not indexed("amethyst"), timeout_s=30)

            # New machine text may refresh a sibling. A new OCR failure
            # must still leave the complete reviewed generation in place.
            pdf_ocr_e2e_server.truncating_widths = {201, 202}
            attempt = put("POST", path.split("?")[0] + "/reprocess", {})

            def rejected():
                response = call("GET", path)
                response.raise_for_status()
                value = response.json()
                assert value["generation"] == g
                replay = value["reprocess"]
                assert replay["accepted_sequence"] == attempt["accepted_sequence"]
                worker = replay.get("worker") or {}
                return (
                    worker.get("applied_sequence", 0) >= attempt["accepted_sequence"]
                    and worker.get("last_error_code") == "OcrEvidenceRegression"
                )

            assert wait_until(rejected, timeout_s=45)
            assert pages() == retained
        failed = False
    finally:
        server.stop(test_failed=failed)
