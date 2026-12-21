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

"""Documented page browsing uses durable source cursors on both storage engines."""

import base64
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import quote

import conftest as harness
import pytest
import requests
from helpers import wait_until


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_page_unit_cursor_survives_reopen_and_fences_source_changes(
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
            recipe = {
                "kind": "asset",
                "field": "url",
                "content_type": "application/json",
                "producer_json": json.dumps(
                    {
                        "type": "document_extraction",
                        "config": {
                            "source": {
                                "filename_field": "filename",
                                "content_type_field": "mime_type",
                                "version_field": "version",
                            },
                        },
                    }
                ),
            }
            if storage_engine == "local":
                producer = json.loads(recipe["producer_json"])
                producer["config"]["ocr"] = {
                    "mode": "always",
                    "render": {"dpi": 72, "resolution": "model_input"},
                    "reader": {
                        "provider": "antfly",
                        "model": "antflydb/Florence-2-base@" + "a" * 40,
                        "api_url": pdf_ocr_e2e_server.reader_api_url,
                    },
                }
                recipe["producer_json"] = json.dumps(producer)
            checked(
                "PUT", "/tables/docs/artifacts/document_units_v1/enrichment", recipe
            )
            pdf = (
                Path(__file__).resolve().parents[2]
                / "lib/pdf/testdata/two_page_text_fixture.pdf"
            ).read_bytes()
            source_id = "doc:a/with/slash"
            document = {
                "filename": "two-pages.pdf",
                "mime_type": "application/pdf",
                "version": "1",
                "url": "data:application/pdf;base64,"
                + base64.b64encode(pdf).decode("ascii"),
            }

            def write_source():
                checked(
                    "POST",
                    "/tables/docs/batch",
                    {"inserts": {source_id: document}, "sync_level": "write"},
                )

            manifest_path = (
                f"/tables/docs/documents/{quote(source_id, safe='')}"
                "/artifacts/document_units_v1?detail=raw"
            )

            def ready_manifest(previous=None):
                response = request("GET", manifest_path)
                if response.status_code == 404:
                    return None
                assert response.ok, response.text
                current = response.json()
                if (
                    current.get("unit_count") == 2
                    and current.get("merge_status") == "converged"
                    and (
                        previous is None
                        or current["generation"] > previous["generation"]
                    )
                ):
                    return current
                return None

            write_source()
            manifest = wait_until(ready_manifest, timeout_s=30, interval_s=0.1)
            assert manifest is not None
            assert manifest["route_type"] == "pdf"
            browse = {
                "fields": [
                    "unit_id",
                    "unit_type",
                    "text",
                    "provenance.page_number",
                    "provenance.page_label",
                ],
                "hierarchy": {
                    "children": {
                        "parent": {"level": "source", "id": source_id},
                        "level": "unit",
                    }
                },
                "order_by": [{"field": "_hierarchy.position"}],
                "limit": 1,
            }

            def page(body):
                result = checked("POST", "/tables/docs/query", body)["responses"][0]
                assert result.get("remote_snapshot") is None
                return result["hits"]["hits"]

            first = page(browse)
            assert len(first) == 1
            assert first[0]["_source"]["text"]
            assert first[0]["_source"]["unit_type"] == "page"
            assert first[0]["_source"]["provenance"]["page_number"] == 1
            assert len(first[0]["_sort"]) == 2
            assert all(isinstance(value, str) for value in first[0]["_sort"])
            continuation = {**browse, "search_after": first[0]["_sort"]}
            second = page(continuation)
            assert len(second) == 1
            assert second[0]["_id"] != first[0]["_id"]
            assert second[0]["_source"]["text"]
            assert second[0]["_source"]["provenance"]["page_number"] == 2
            assert page({**browse, "search_after": second[0]["_sort"]}) == []

            # No in-memory or directory-backup token is needed after reopen.
            server.restart()
            reopened = page(continuation)
            assert [hit["_id"] for hit in reopened] == [second[0]["_id"]]
            assert reopened[0]["_sort"] == second[0]["_sort"]

            def scoped(name, selector="artifact"):
                return {
                    **browse,
                    "hierarchy": {
                        "children": {**browse["hierarchy"]["children"], selector: name}
                    },
                }

            assert page(scoped("document_units_v1"))[0]["_id"] == first[0]["_id"]
            assert page(scoped("unpublished")) == []
            if storage_engine == "local":
                # Rebind only against a sealed manifest, without rerunning
                # OCR or changing the literal projection or page identities.
                before = pdf_ocr_e2e_server.stats()["requests"]
                accepted = checked(
                    "POST",
                    "/tables/docs/artifacts/document_units_v1/reprocess",
                    {"selection": "page_digests", "exact_key": source_id},
                )
                assert accepted["reprocessed"] == 1, accepted
                updated = wait_until(
                    lambda: ready_manifest(manifest), timeout_s=30, interval_s=0.1
                )
                assert updated is not None
                assert updated["generation"] == manifest["generation"] + 1
                manifest = updated
                repaired = page(
                    {
                        **scoped("document_units_v1"),
                        "fields": ["text", "provenance.source_sha256"],
                        "limit": 2,
                    }
                )
                assert len(repaired) == 2
                for actual, prior in zip(repaired, [first[0], second[0]], strict=True):
                    assert actual["_id"] == prior["_id"]
                    assert actual["_source"]["text"] == prior["_source"]["text"]
                    assert actual["_source"]["provenance"]["source_sha256"] == (
                        hashlib.sha256(pdf).hexdigest()
                    )
                assert pdf_ocr_e2e_server.stats()["requests"] == before
                candidate = (
                    server.api_url
                    + "/tables/docs/artifacts/document_units_v2/enrichment"
                )
                created = session.put(
                    candidate, headers={"If-None-Match": "*"}, json=recipe, timeout=30
                )
                assert created.status_code == 201, created.text
                duplicate = session.put(
                    candidate,
                    headers={"If-None-Match": "*"},
                    json={**recipe, "field": "wrong"},
                    timeout=30,
                )
                assert duplicate.status_code == 412, duplicate.text
                assert duplicate.json()["error"] == "artifact_already_exists"
                jobs = "/tables/docs/artifacts/document_units_v2/reprocess-jobs"
                job = checked(
                    "POST",
                    jobs,
                    {"advance": False, "selection": "incomplete", "limit": 1},
                )
                assert page(scoped("document_units_v2")) == []
                for _ in range(4):
                    job = checked("POST", f"{jobs}/{job['job_id']}/advance", {})
                    if job["phase"] == "succeeded":
                        break
                assert job["phase"] == "succeeded"
                assert wait_until(
                    lambda: page(scoped("document_units_v2")),
                    timeout_s=30,
                    interval_s=0.2,
                )
                second_version = page(scoped("document_units_v2"))[0]
                refreshed = page(scoped("document_units_v1"))[0]
                assert refreshed["_id"] == first[0]["_id"]
                manifest = ready_manifest()
                assert manifest is not None
                assert second_version["_id"] != first[0]["_id"]
                assert (
                    page(
                        {
                            **scoped("document_units_v1"),
                            "search_after": refreshed["_sort"],
                        }
                    )[0]["_id"]
                    == second[0]["_id"]
                )
                reads = pdf_ocr_e2e_server.stats()["png_requests"]
                for version in ("v1", "v2"):
                    checked(
                        "PUT",
                        f"/tables/docs/artifacts/chunks_{version}/enrichment",
                        {
                            "kind": "chunk",
                            "field": "text",
                            "source_artifact_name": f"document_units_{version}",
                            "chunk_size": 512,
                            "chunk_overlap": 50,
                        },
                    )
                    checked(
                        "POST",
                        f"/tables/docs/indexes/text_{version}",
                        {
                            "type": "full_text",
                            "field": "text",
                            **(
                                {"artifact_name": "chunks_v1"}
                                if version == "v1"
                                else {"sources": [{"artifact": "chunks_v2"}]}
                            ),
                        },
                    )

                def promote(target, expected=None):
                    body = {
                        "index": target,
                        "require": "complete",
                        "idempotency_key": f"{expected}-to-{target}",
                    }
                    if expected:
                        body["expected_index"] = expected
                    response = request("PUT", "/tables/docs/index-aliases/live", body)
                    if response.status_code == 409:
                        return False
                    assert response.ok, response.text
                    return True

                live = scoped("live", "index_alias")
                assert wait_until(
                    lambda: promote("text_v1"), timeout_s=30, interval_s=0.2
                )
                old = page(live)[0]
                assert old["_id"] == first[0]["_id"]
                assert wait_until(
                    lambda: promote("text_v2", "text_v1"), timeout_s=30, interval_s=0.2
                )
                assert page(live)[0]["_id"] == second_version["_id"]
                stale = request(
                    "POST", "/tables/docs/query", {**live, "search_after": old["_sort"]}
                )
                assert stale.status_code == 409, stale.text
                assert promote("text_v1", "text_v2")
                assert page(live)[0]["_id"] == old["_id"]
                assert pdf_ocr_e2e_server.stats()["png_requests"] == reads > 0
                conflict = request(
                    "PUT",
                    "/tables/docs/artifacts/document_units_v1/enrichment",
                    {**recipe, "field": "different_url"},
                )
                assert conflict.status_code == 409, conflict.text
                assert conflict.json()["error"] == "artifact_producer_in_use"
                assert conflict.json()["retryable"] is False
                continuation = {
                    **scoped("document_units_v1"),
                    "search_after": refreshed["_sort"],
                }

            # A traversal is source-fenced, rather than pinned to a stale copy.
            document["version"] = "2"
            write_source()
            assert (
                wait_until(
                    lambda: ready_manifest(manifest), timeout_s=30, interval_s=0.1
                )
                is not None
            )
            stale = request("POST", "/tables/docs/query", continuation)
            assert stale.status_code == 409, stale.text
            assert stale.json()["error"] == "hierarchy_cursor_stale"
            assert stale.json()["action"] == "restart_hierarchy_traversal"
            assert len(page(browse)) == 1
        failed = False
    finally:
        server.stop(test_failed=failed)


@pytest.mark.real_model
@pytest.mark.e2e_resource("antfly_process")
def test_published_pdf_page_image_hits(embeddinggemma2_model_available):
    binary = os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    server = harness.StandaloneAntflyServer(
        binary, "127.0.0.1", 0, storage_engine="lite", inference_host_budget_mb=6144
    )
    failed = True
    try:
        root = server.api_url + "/tables/pages"

        def api(method, path, body=None):
            response = requests.request(method, root + path, json=body, timeout=180)
            assert response.ok, response.text
            return response.json()

        api("POST", "", {"num_shards": 1})
        api(
            "POST",
            "/indexes/images",
            {
                "type": "embeddings",
                "dimension": 768,
                "embedding_name": "visual",
                "field": "url",
                "embedder": {
                    "provider": "antfly",
                    "model": harness.EMBEDDINGGEMMA2_MODEL,
                },
                "enrichments": [
                    {
                        "name": "visual",
                        "kind": "embedding",
                        "field": "url",
                        "embedding_input": "pdf_page_images",
                        "expected_dims": 768,
                    }
                ],
            },
        )
        api(
            "POST",
            "/indexes/image_sources",
            {
                "type": "embeddings",
                "dimension": 768,
                "sources": [{"artifact": "visual"}],
            },
        )
        cardinality_change = requests.put(
            root + "/artifacts/visual/enrichment",
            json={
                "kind": "embedding",
                "field": "url",
                "embedding_input": "text",
                "expected_dims": 768,
            },
            timeout=30,
        )
        assert cardinality_change.status_code == 409, cardinality_change.text

        indexes = ("images", "image_sources")

        def published(expected):
            for index in indexes:
                status = api("GET", "/indexes/" + index)["status"]
                if (
                    not status.get("publication", {}).get("complete")
                    or status.get("searchable_vectors", 0) != expected
                ):
                    return False
            return True

        fixtures = Path(__file__).resolve().parents[2] / "lib/pdf/testdata"
        for filename, pages in (
            ("simple_text_fixture.pdf", 1),
            ("two_page_text_fixture.pdf", 2),
            ("simple_text_fixture.pdf", 1),
        ):
            pdf = (fixtures / filename).read_bytes()
            url = "data:application/pdf;base64," + base64.b64encode(pdf).decode()
            api(
                "POST",
                "/batch",
                {
                    "inserts": {"one": {"url": url, "filename": filename}},
                    "sync_level": "write",
                },
            )

            assert wait_until(
                lambda expected=pages: published(expected),
                timeout_s=180,
                interval_s=0.25,
            ), server.debug_logs()
            page_ids = {f"page:{page:06d}" for page in range(1, pages + 1)}
            for extra in (
                {},
                {
                    "hierarchy": {
                        "ancestors": {
                            "source": {"fields": ["filename"]},
                            "unit": {"fields": ["unit_id"]},
                        }
                    }
                },
            ):
                result = api(
                    "POST",
                    "/query",
                    {
                        "indexes": ["images"],
                        "semantic_search": "brass lantern",
                        "fields": [],
                        "limit": pages,
                        "profile": True,
                        **extra,
                    },
                )["responses"][0]
                assert result["status"] == 200, result
                assert result["profile"]["dense_search"]["raw_hit_count"] == pages
                hits = result["hits"]["hits"]
                if extra:
                    assert len(hits) == pages, result
                    for hit in hits:
                        ancestors = hit["hierarchy"]["ancestors"]
                        assert ancestors["source"]["document"] == {"filename": filename}
                        assert ancestors["unit"]["document"] == {
                            "unit_id": hit["hierarchy"]["artifact"]["unit_id"]
                        }
                    assert {hit["hierarchy"]["parent_doc_key"] for hit in hits} == {
                        "one"
                    }
                    assert {
                        hit["hierarchy"]["artifact"]["unit_id"] for hit in hits
                    } == page_ids
                else:
                    assert [hit["_id"] for hit in hits] == ["one"], result
                    assert (
                        hits[0]["hierarchy"]["matched_artifact"]["unit_id"] in page_ids
                    )

            for index in indexes:
                grouped = api(
                    "POST",
                    "/query",
                    {
                        "indexes": [index],
                        "embeddings": {index: [1.0] + [0.0] * 767},
                        "limit": pages,
                        "fields": ["unit_id", "provenance.page_number"],
                        "hierarchy": {"group_by": {"level": "unit"}},
                    },
                )["responses"][0]
                assert grouped["status"] == 200, grouped
                documents = [hit["_source"] for hit in grouped["hits"]["hits"]]
                assert {row["unit_id"] for row in documents} == page_ids, grouped
                assert {row["provenance"]["page_number"] for row in documents} == set(
                    range(1, pages + 1)
                )

        api(
            "POST",
            "/batch",
            {"inserts": {"one": {"filename": "no-url"}}, "sync_level": "write"},
        )

        assert wait_until(lambda: published(0), timeout_s=90, interval_s=0.25), (
            server.debug_logs()
        )
        for extra in ({}, {"hierarchy": {}}):
            result = api(
                "POST",
                "/query",
                {
                    "indexes": ["images"],
                    "semantic_search": "brass lantern",
                    "fields": [],
                    **extra,
                },
            )["responses"][0]
            assert result["status"] == 200 and result["hits"]["hits"] == [], result
        failed = False
    finally:
        server.stop(test_failed=failed)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("phase", ["loading_model", "executing", "gateway", "startup"])
def test_pdf_reader_deadline_retry_ownership(phase, pdf_ocr_e2e_server):
    """Two refusals are recoverable unless the provider already executed twice."""
    reader = pdf_ocr_e2e_server
    failure = (504, {"error": "INFERENCE_TIMEOUT", "phase": phase, "retryable": True})
    if phase == "gateway":
        failure = (504, {"error": "upstream timeout"})
    elif phase == "startup":
        failure = (
            503,
            {
                "error": "SERVICE_UNAVAILABLE",
                "reason": "inference_capacity",
                "retryable": True,
            },
        )
    reader.read_failures = [failure, failure]
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(
        binary, "127.0.0.1", 0, storage_engine="local"
    )
    failed = True
    try:

        def call(method, path, body=None):
            resp = requests.request(
                method, server.api_url + path, json=body, timeout=30
            )
            assert resp.ok, resp.text
            return resp.json()

        call("POST", "/tables/docs", {"num_shards": 1})
        producer = {
            "type": "document_extraction",
            "config": {
                "source": {
                    "filename_field": "filename",
                    "content_type_field": "mime_type",
                    "version_field": "version",
                },
                "ocr": {
                    "mode": "always",
                    "render": {"dpi": 72, "resolution": "model_input"},
                    "reader": {
                        "provider": "antfly",
                        "model": "antflydb/Florence-2-base@" + "a" * 40,
                        "api_url": reader.reader_api_url,
                    },
                },
            },
        }
        call(
            "PUT",
            "/tables/docs/artifacts/pages/enrichment",
            {
                "kind": "asset",
                "field": "url",
                "content_type": "application/json",
                "producer_json": json.dumps(producer),
            },
        )
        pdf = (
            Path(__file__).resolve().parents[2]
            / "lib/pdf/testdata/form_xobject_text_fixture.pdf"
        ).read_bytes()
        doc = {
            "filename": "page.pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": "data:application/pdf;base64,"
            + base64.b64encode(pdf).decode("ascii"),
        }
        call(
            "POST",
            "/tables/docs/batch",
            {"inserts": {"page": doc}, "sync_level": "write"},
        )

        def ready():
            response = requests.get(
                server.api_url
                + "/tables/docs/documents/page/artifacts/pages?detail=raw",
                timeout=10,
            )
            if response.status_code == 404:
                return None
            assert response.ok, response.text
            manifest = response.json()
            if (
                manifest.get("unit_count") == 1
                and manifest.get("merge_status") == "converged"
            ):
                return manifest
            return None

        published = wait_until(ready, timeout_s=40, interval_s=0.15)
        assert published is not None, reader.stats()
        executed = phase == "executing"
        assert len(reader.stats()["requests"]) == (2 if executed else 3), published
        assert published.get("ocr_failed_count", 0) == int(executed), published
        if executed:
            # This page remains available to search and an operator can
            # explicitly retry it without renewing the automatic budget.
            def failed_page():
                response = call(
                    "POST",
                    "/tables/docs/query",
                    {
                        "fields": [
                            "text",
                            "provenance.extraction_warning",
                            "provenance.extraction_status",
                        ],
                        "hierarchy": {
                            "children": {
                                "parent": {"level": "source", "id": "page"},
                                "level": "unit",
                                "artifact": "pages",
                            }
                        },
                        "order_by": [{"field": "_hierarchy.position"}],
                        "limit": 1,
                    },
                )["responses"][0]
                hits = response["hits"]["hits"]
                return hits[0]["_source"] if hits else None

            saved = wait_until(failed_page, timeout_s=10, interval_s=0.1)
            assert saved and saved["text"]
            assert saved["provenance"]["extraction_status"] == "failed_ocr"
            assert "ReadExecutionTimeout" in saved["provenance"]["extraction_warning"]
            assert len(reader.stats()["requests"]) == 2
            retry = call(
                "POST",
                "/tables/docs/artifacts/pages/reprocess",
                {"selection": "incomplete", "exact_key": "page"},
            )
            assert retry["reprocessed"] == 1, retry

            def republished():
                value = ready()
                if value and value["generation"] > published["generation"]:
                    return value
                return None

            recovered = wait_until(republished, timeout_s=30, interval_s=0.15)
            assert (
                recovered is not None and recovered.get("ocr_failed_count", 0) == 0
            ), recovered
            assert len(reader.stats()["requests"]) == 3
        failed = False
    finally:
        server.stop(test_failed=failed)
