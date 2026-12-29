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

"""E2E coverage for derived document artifact APIs."""

from __future__ import annotations

import base64
import json
import os
import sys
import time
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
from conftest import ready_index_status
from helpers import assert_created_index, wait_until

DOCUMENT_UNITS_ARTIFACT = "document_units_v1"
DEFAULT_FULL_TEXT_INDEX = "full_text_index_v0"


def _document_artifact_path(table_name: str, doc_key: str, artifact_name: str) -> str:
    return (
        f"/tables/{table_name}/documents/{quote(doc_key, safe='')}"
        f"/artifacts/{quote(artifact_name, safe='')}"
    )


def _artifact_list_path(table_name: str, doc_key: str) -> str:
    return f"/tables/{table_name}/documents/{quote(doc_key, safe='')}/artifacts"


def _table_artifact_path(table_name: str, artifact_name: str) -> str:
    return f"/tables/{table_name}/artifacts/{quote(artifact_name, safe='')}"


def _query_hit_ids(result: dict) -> list[str]:
    responses = result.get("responses", [])
    if not responses:
        return []
    hits = responses[0].get("hits", {}).get("hits", [])
    return [hit.get("_id") for hit in hits]


def _first_query_hit_id(result: dict) -> str | None:
    ids = _query_hit_ids(result)
    return ids[0] if ids else None


def _document_units_asset_enrichment() -> dict:
    """Return the table artifact-enrichment request shape."""

    return {
        "kind": "asset",
        "field": "url",
        "content_type": "application/json",
        "producer_json": {
            "type": "document_extraction",
            "config": {
                "source": {
                    "filename_field": "filename",
                    "content_type_field": "mime_type",
                    "version_field": "version",
                }
            },
        },
    }


def _document_units_index_config() -> dict:
    artifact = _document_units_asset_enrichment()
    source_field = artifact.pop("field")
    artifact["name"] = DOCUMENT_UNITS_ARTIFACT
    artifact["source"] = {"type": "field", "value": source_field}
    return {
        "type": "graph",
        "source": {
            "artifact": DOCUMENT_UNITS_ARTIFACT,
            "path": "$.edges[*]",
            "format": "extraction_relation",
        },
        "artifact": artifact,
        "edge_types": [{"name": "mentions"}],
    }


def _semantic_embedding_producer(*, model: str, endpoint: str) -> dict:
    """Return the durable, credential-free embedding producer identity."""

    return {
        "version": 2,
        "provider": "openai",
        "model": model,
        "endpoint": endpoint,
        "region": "",
        "request_format": "",
        "sparse": False,
        "input_type": "",
        "truncate": "",
    }


def _read_manifest(api, table_name: str, doc_key: str) -> dict:
    path = _document_artifact_path(table_name, doc_key, DOCUMENT_UNITS_ARTIFACT)
    return api.get(f"{path}?detail=raw")


def _converged(manifest: dict) -> bool:
    return (
        manifest.get("artifact_name") == DOCUMENT_UNITS_ARTIFACT
        and manifest.get("unit_count", 0) >= 1
        and manifest.get("merge_status") == "converged"
    )


def _manifest_ready(api, table_name: str, doc_key: str) -> dict | None:
    try:
        manifest = _read_manifest(api, table_name, doc_key)
    except requests.RequestException:
        return None
    return manifest if _converged(manifest) else None


def _published_manifest(api, table_name: str, doc_key: str) -> dict:
    # Once published, the first observation must still be converged.
    # wait_until retries a transient 503 but propagates a missing row.
    def read():
        manifest = _read_manifest(api, table_name, doc_key)
        assert _converged(manifest), manifest
        return manifest

    observed = wait_until(read, timeout_s=30)
    assert observed is not None, f"manifest read unavailable for {table_name}/{doc_key}"
    return observed


def _table_has_artifact_enrichment(
    api, table_name: str, artifact_name: str, kind: str
) -> dict | None:
    try:
        table = api.get_table(table_name)
    except requests.RequestException:
        return None
    for enrichment in table.get("artifact_enrichments", []):
        if enrichment.get("name") == artifact_name and enrichment.get("kind") == kind:
            return table
    return None


def _provision_artifact_full_text(api, table_name: str, *, chunk_size: int) -> dict:
    """Use the public enrichment UX to provision exactly one default text index."""

    asset_enrichment = _document_units_asset_enrichment()
    asset_enrichment["producer_json"] = json.dumps(
        asset_enrichment["producer_json"], separators=(",", ":")
    )
    assert (
        api.put(
            f"{_table_artifact_path(table_name, DOCUMENT_UNITS_ARTIFACT)}/enrichment",
            asset_enrichment,
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                api, table_name, DOCUMENT_UNITS_ARTIFACT, "asset"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )

    assert (
        api.put(
            f"{_table_artifact_path(table_name, 'document_chunks_v1')}/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": DOCUMENT_UNITS_ARTIFACT,
                "field": "text",
                "chunk_size": chunk_size,
                "chunk_overlap": 0,
                "full_text_index": True,
            },
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                api, table_name, "document_chunks_v1", "chunk"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )

    def default_index_ready() -> dict | None:
        try:
            current = api.get_index(table_name, DEFAULT_FULL_TEXT_INDEX)
        except requests.RequestException:
            return None
        if current.get("config", {}).get("type") != "full_text":
            return None
        return current

    detail = wait_until(
        default_index_ready,
        timeout_s=30.0,
        interval_s=0.25,
    )
    assert detail is not None
    return detail


@pytest.mark.fresh_antfly_process
def test_default_text_index_tracks_chunks_without_a_named_consumer(stateful_api):
    api = stateful_api
    if not api.supports_restart:
        pytest.skip("requires an owned restartable server")
    table = f"default_chunks_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    name = "body_chunks"
    path = _table_artifact_path(table, name) + "/enrichment"
    config = {
        "kind": "chunk",
        "field": "body",
        "chunk_size": 64,
        "full_text_index": True,
    }
    assert api.put(path, config) == {}
    assert wait_until(
        lambda: _table_has_artifact_enrichment(api, table, name, "chunk"),
        timeout_s=30,
        interval_s=0.1,
    )
    # Physical names need not be valid alias names. Wait for the writer's
    # backfill before testing full-index writes on the Raft fixture.
    index = "_implicit"
    api.create_index(table, index, {"type": "full_text"})
    assert wait_until(
        lambda: ready_index_status(api.get_index(table, index), until="complete"),
        timeout_s=30,
        interval_s=0.1,
        retry_not_found=True,
    )

    def write(term):
        api.batch_write(table, inserts={"doc": {"body": term}}, sync_level="full_index")

    def hits(term):
        result = api.query_table(
            table,
            {
                "full_text_index": index,
                "full_text_search": {"field": "body", "match": term},
                "hierarchy": {"ancestors": {"source": {"fields": ["body"]}}},
                "limit": 10,
            },
        )
        return result["responses"][0]["hits"].get("hits", [])

    def check(term):
        assert wait_until(
            lambda: (
                api.get_index(table, index)["status"]["doc_count"] == 2
                and len(hits(term)) == 2
            ),
            timeout_s=30,
            interval_s=0.25,
        )
        primary, member = sorted(hits(term), key=lambda hit: hit["_id"] != "doc")
        assert primary["_id"] == "doc"
        assert member["hierarchy"]["artifact"]["name"] == name
        assert member["hierarchy"]["parent_doc_key"] == "doc"
        assert member["hierarchy"]["ancestors"]["source"]["document"]["body"] == term

    write("firstterm")
    check("firstterm")

    # This index mixes primary documents with chunks. The primary rows
    # have no unit identity, so unit grouping must fail at the query boundary.
    grouped = api._request(
        "POST",
        f"/tables/{table}/query",
        {
            "full_text_index": index,
            "full_text_search": {"field": "body", "match": "firstterm"},
            "fields": [],
            "hierarchy": {"group_by": {"level": "unit"}},
        },
    )
    assert grouped.status_code == 422, grouped.text
    assert grouped.json()["error"] == "unsupported_hierarchy_grouping"
    api.restart_server()
    check("firstterm")

    # Neither source withdrawal may leave old postings that would outlive
    # the next primary update. Retaining the route still permits rechunking.
    assert api.put(path, {**config, "chunk_size": 96}) == {}
    disabled = api._request("PUT", path, {**config, "full_text_index": False})
    assert disabled.status_code == 409, disabled.text
    assert disabled.json()["error"] == "artifact_producer_in_use"
    assert disabled.json()["retryable"] is False
    removed = api._request("DELETE", path)
    assert removed.status_code == 409, removed.text
    check("firstterm")
    write("secondterm")
    check("secondterm")
    assert not hits("firstterm")
    api.batch_write(table, deletes=["doc"], sync_level="full_index")
    assert wait_until(
        lambda: (
            api.get_index(table, index)["status"]["doc_count"] == 0
            and not hits("secondterm")
        ),
        timeout_s=30,
        interval_s=0.25,
    )

    api.delete_index(table, DEFAULT_FULL_TEXT_INDEX)
    # The second consumer still owns the route.
    removed = api._request("DELETE", path)
    assert removed.status_code == 409, removed.text
    api.delete_index(table, index)
    removed = api._request("DELETE", path)
    assert removed.status_code == 201, removed.text


def _pdf_from_objects(objects):
    pdf = bytearray(b"%PDF-1.4\n")
    offsets = []
    for number, contents in enumerate(objects, 1):
        offsets.append(len(pdf))
        pdf += f"{number} 0 obj\n".encode() + contents + b"\nendobj\n"
    xref = len(pdf)
    pdf += f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode()
    for offset in offsets:
        pdf += f"{offset:010d} 00000 n \n".encode()
    root = " /Root 1 0 R" if objects else ""
    pdf += f"trailer\n<< /Size {len(objects) + 1}{root} >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return bytes(pdf)


@pytest.mark.parametrize(
    ("objects", "error_code"),
    [
        ((), "MissingRoot"),
        ((b"<< /Type /Catalog >>",), "MissingPages"),
        (
            (
                b"<< /Type /Catalog /Pages 2 0 R >>",
                b"<< /Type /Pages /Kids [] /Count 0 >>",
            ),
            "EmptyPdfPageTree",
        ),
    ],
)
def test_malformed_pdf_reprocess_publishes_terminal_manifest(
    stateful_api, objects, error_code
):
    table_name = f"malformed_pdf_{time.time_ns()}"
    stateful_api.post(
        f"/tables/{table_name}",
        {
            "num_shards": 1,
            "indexes": {"document_units_graph": _document_units_index_config()},
        },
    )
    pdf = _pdf_from_objects(objects)
    stateful_api.batch_write(
        table_name,
        inserts={
            "doc": {
                "filename": "broken.pdf",
                "mime_type": "application/pdf",
                "version": "1",
                "url": "data:application/pdf;base64,"
                + base64.b64encode(pdf).decode("ascii"),
            }
        },
        sync_level="write",
    )
    path = _document_artifact_path(table_name, "doc", DOCUMENT_UNITS_ARTIFACT)
    response = stateful_api.post(f"{path}/reprocess", {})
    assert response["reprocess"] == "triggered"
    # Reprocessing acknowledges durable submission. A fresh artifact can still
    # be absent while the worker publishes its terminal failure manifest.
    manifest = wait_until(
        lambda: stateful_api.get(f"{path}?detail=raw"),
        timeout_s=60,
        ready_when=lambda value: (
            value is not None and value.get("merge_status") == "failed"
        ),
        retry_not_found=True,
    )
    assert manifest["merge_status"] == "failed"
    assert manifest["unit_count"] == 0
    failure = json.loads(manifest["manifest_json"])["last_error"]
    assert failure["code"] == error_code
    assert failure["stage"] == "pdf_structure"
    response = stateful_api._request(
        "POST",
        f"/tables/{table_name}/query",
        {
            "fields": ["unit_id"],
            "hierarchy": {
                "children": {
                    "level": "unit",
                    "parent": {"level": "source", "id": "doc"},
                }
            },
            "order_by": [{"field": "_hierarchy.position"}],
            "limit": 1,
        },
    )
    assert response.status_code == 409, response.text + (
        "\n" + stateful_api._server.debug_logs() if stateful_api._server else ""
    )
    assert response.json()["error"] == "document_artifact_publication_failed"
    assert response.json()["retryable"] is False
    assert "Retry-After" not in response.headers


def test_document_artifact_manifest_and_reprocess_job_e2e(stateful_api):
    table_name = f"document_artifacts_{time.time_ns()}"
    created = stateful_api.post(
        f"/tables/{table_name}",
        {
            "num_shards": 1,
            "indexes": {
                "document_units_graph": _document_units_index_config(),
            },
        },
    )
    assert created.get("name") == table_name or created.get("table_name") == table_name

    first_doc = "doc:a/with/slash"
    second_doc = "doc:b"
    batch = stateful_api.batch_write(
        table_name,
        inserts={
            first_doc: {
                "filename": "alpha.txt",
                "mime_type": "text/plain",
                "version": "1",
                "url": "data:text/plain;base64,YWxwaGEgYmV0YSBnYW1tYQ==",
            },
            second_doc: {
                "filename": "delta.txt",
                "mime_type": "text/plain",
                "version": "1",
                "url": "data:text/plain;base64,ZGVsdGEgZXBzaWxvbg==",
            },
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 2

    first_manifest = wait_until(
        lambda: _manifest_ready(stateful_api, table_name, first_doc),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert first_manifest is not None
    assert first_manifest["document_id"] == first_doc
    assert first_manifest["artifact_name"] == DOCUMENT_UNITS_ARTIFACT
    assert first_manifest["content_type"] == "text/plain"
    assert first_manifest["route_type"] == "text"
    assert first_manifest["unit_count"] == 1
    assert first_manifest["child_range_count"] >= 1
    assert first_manifest["source_url"].startswith("data:text/plain")
    assert len(first_manifest["source_fingerprint"]) == 64
    assert first_manifest["manifest_json"] is not None
    assert first_manifest["state_json"] is not None
    assert "document_extraction_state_v1" in first_manifest["state_json"]

    artifact_list = stateful_api.get(
        f"{_artifact_list_path(table_name, first_doc)}?detail=raw"
    )
    assert artifact_list["document_id"] == first_doc
    artifact_names = {
        artifact["artifact_name"] for artifact in artifact_list["artifacts"]
    }
    assert DOCUMENT_UNITS_ARTIFACT in artifact_names

    lookup = stateful_api.lookup_key(table_name, first_doc)
    assert lookup.get("filename") == "alpha.txt"
    assert lookup.get("version") == "1"

    reprocess = stateful_api.post(
        f"{_document_artifact_path(table_name, first_doc, DOCUMENT_UNITS_ARTIFACT)}/reprocess",
        {},
    )
    assert reprocess["reprocess"] == "triggered"

    reprocessed_manifest = wait_until(
        lambda: (
            current
            if (
                (current := _manifest_ready(stateful_api, table_name, first_doc))
                is not None
                and current.get("generation", 0) > first_manifest["generation"]
            )
            else None
        ),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert reprocessed_manifest is not None
    assert reprocessed_manifest["generation"] > first_manifest["generation"]

    started = stateful_api.post(
        f"{_table_artifact_path(table_name, DOCUMENT_UNITS_ARTIFACT)}/reprocess-jobs",
        {
            "limit": 1,
            "advance": False,
        },
    )
    assert started["phase"] == "queued"
    assert started["artifact_name"] == DOCUMENT_UNITS_ARTIFACT
    assert started["table_name"] == table_name
    assert started["limit"] == 1

    job_id = str(started["job_id"])
    current = started
    for _ in range(6):
        current = stateful_api.post(
            f"{_table_artifact_path(table_name, DOCUMENT_UNITS_ARTIFACT)}/reprocess-jobs/{job_id}/advance",
            {},
        )
        assert current["job_id"] == started["job_id"]
        assert current["scanned"] >= started["scanned"]
        if current["phase"] == "succeeded":
            break
        assert current["phase"] in {"queued", "running"}
        assert current["reprocess_status"] == "in_progress"
    assert current["phase"] == "succeeded"
    assert current["reprocess_status"] == "complete"
    assert current["scanned"] >= 2
    assert current["reprocessed"] >= 2
    assert current["failed"] == 0

    polled = stateful_api.get(
        f"{_table_artifact_path(table_name, DOCUMENT_UNITS_ARTIFACT)}/reprocess-jobs/{job_id}"
    )
    assert polled["phase"] == "succeeded"
    assert polled["reprocess_status"] == "complete"
    assert polled["scanned"] == current["scanned"]

    terminal_advance = stateful_api.post(
        f"{_table_artifact_path(table_name, DOCUMENT_UNITS_ARTIFACT)}/reprocess-jobs/{job_id}/advance",
        {},
    )
    assert terminal_advance["phase"] == "succeeded"
    assert terminal_advance["scanned"] == current["scanned"]


def _region_window_pdf(
    pages,
    inline_image=False,
    *,
    hidden_layer=False,
    labeled_plate=False,
    footer="FOOTER",
):
    kids = " ".join(f"{4 + n * 2} 0 R" for n in range(pages))
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        f"<< /Type /Pages /Kids [{kids}] /Count {pages} >>".encode(),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    images = []
    for n in range(1, pages + 1):
        resources = "/Font << /F1 3 0 R >>"
        text = {9: "MATCH", 17: "OMITTED TOKEN"}.get(n, f"CONTROL {n}")
        grid = ""
        if pages == 1:
            # A dense color plate, a genuinely blank gutter, and one native footer.
            grid = "q 0.1 0.6 0.2 rg 0 80 201 100 re f Q "
            if labeled_plate:
                grid += "BT /F1 18 Tf 20 140 Td (FOOTER) Tj ET "
            text = footer
        if n in (9, 17):
            # Source-sampled grayscale ruling, as in a scanned PDF. Keep the
            # line ends square and aligned at the outer grid intersections.
            width, height = 200 + n, 180
            image = bytearray([255]) * (width * height)
            for y in range(10, 161):
                for x in (10, 100, 190):
                    image[y * width + x] = 128
            for y in range(10, 161, 25):
                image[y * width + 10 : y * width + 191] = bytes([128]) * 181
            if inline_image:
                grid = (
                    f"q {width} 0 0 {height} 0 0 cm BI /W {width} /H {height} "
                    f"/CS /G /BPC 8 /F /AHx /I false ID {image.hex()}> EI Q "
                )
            else:
                image_ref = 4 + 2 * pages + len(images)
                resources += f" /XObject << /Grid {image_ref} 0 R >>"
                images.append(
                    (
                        f"<< /Type /XObject /Subtype /Image /Width {width} /Height {height} "
                        f"/ColorSpace /DeviceGray /BitsPerComponent 8 /Interpolate false "
                        f"/Length {len(image)} >>\nstream\n"
                    ).encode()
                    + image
                    + b"\nendstream"
                )
                grid = f"q {width} 0 0 {height} 0 0 cm /Grid Do Q "
        if hidden_layer:
            # The PDF carries an invisible searchable layer over a scan.
            # Native extraction succeeds without verifying its transcription.
            # Use a native-renderable scan. A compatibility renderer warning
            # would prevent even a valid independent reading from qualifying.
            image_ref = 4 + 2 * pages + len(images)
            resources += f" /XObject << /Scan {image_ref} 0 R >>"
            images.append(
                b"<< /Type /XObject /Subtype /Image /Width 2 /Height 2 "
                b"/ColorSpace /DeviceGray /BitsPerComponent 8 /Length 4 >>\n"
                b"stream\n\xff\xcc\xee\xff\nendstream"
            )
            grid = (
                "q 201 0 0 180 0 0 cm /Scan Do Q "
                "BT /F1 7 Tf 3 Tr 10 164 Td "
                "(Message about the annual business meeting) Tj 0 -12 Td "
                "(Please confirm the conference room reservation) Tj 0 -12 Td "
                "(before sending invitations to the team.) Tj 0 Tr ET "
            )
        stream = f"{grid}BT /F1 18 Tf 20 50 Td ({text}) Tj ET".encode()
        objects.extend(
            [
                (
                    f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {200 + n} 180] "
                    f"/Resources << {resources} >> /Contents {2 * n + 3} 0 R >>"
                ).encode(),
                f"<< /Length {len(stream)} >>\nstream\n".encode()
                + stream
                + b"\nendstream",
            ]
        )
    return _pdf_from_objects(objects + images)


@pytest.fixture
def _local_extraction_publication(stateful_api):
    # v0.3.x publishes extracted units locally. Its ordered asset worker
    # accepts document-scoped producers only, including on the first PUT.
    if stateful_api.uses_stateful_raft:
        pytest.skip("requires the v0.3.x standalone document extraction publisher")


@pytest.mark.usefixtures("_local_extraction_publication")
@pytest.mark.parametrize(
    "hidden_layer,corroborate,disposition",
    [
        (False, False, None),
        (True, False, None),
        (True, True, None),
        (False, False, "corrected"),
        (False, False, "obscured"),
        (False, False, "complete"),
        (False, False, "redacted"),
    ],
)
def test_pdf_transcript_edit_republishes_without_reader(
    stateful_api, pdf_ocr_e2e_server, hidden_layer, corroborate, disposition
):
    from hashlib import sha256

    server = pdf_ocr_e2e_server
    # Retain an adjacent failed page without retrying or clearing it.
    count = 2 if disposition else 1
    server.truncate_reads = bool(disposition)
    server.whole_page_text = "![text](10,10,990,990) AB12345678"
    table = f"pdf_quality_{time.time_ns()}"
    artifact = _document_units_asset_enrichment()
    artifact["producer_json"]["config"]["ocr"] = {
        "mode": "auto",
        "content_aware": True,
        "prompt": "grounding",
        "recovery_model": "antflydb/Florence-2-large@" + "b" * 40,
        "recovery_render": {"dpi": 120, "max_dimension": 2048},
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base@" + "a" * 40,
            "api_url": server.reader_api_url,
        },
    }
    artifact["producer_json"] = json.dumps(artifact["producer_json"])
    artifact["name"] = DOCUMENT_UNITS_ARTIFACT
    index = {
        "type": "full_text",
        "field": "text",
        "sources": [{"artifact": DOCUMENT_UNITS_ARTIFACT}],
    }
    stateful_api.create_table(
        table,
        indexes={
            "primary_text": {**index, "enrichments": [artifact]},
            "other_text": index,
        },
    )
    pdf = _region_window_pdf(count, footer="AB12345678", hidden_layer=hidden_layer)
    if disposition:
        # Keep the PDF byte offsets intact and give only the target a searchable token.
        pdf = pdf.replace(b"CONTROL 1", b"AB1234567")
    if hidden_layer and not corroborate:
        # An out-of-bounds run makes the native scan ineligible for
        # corroboration. Keep PDF offsets intact for both fixtures.
        pdf = pdf.replace(b"3 Tr 10 164 Td", b"3 Tr 10 182 Td")
    data = base64.b64encode(pdf).decode()
    stateful_api.batch_write(
        table,
        inserts={
            "pdf": {
                "filename": "test.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64," + data,
                "version": "1",
            }
        },
        sync_level="write",
    )
    path = _document_artifact_path(table, "pdf", DOCUMENT_UNITS_ARTIFACT)

    def published():
        try:
            return stateful_api.get(path)
        except requests.HTTPError:
            return {}

    def page(index=0):
        response = stateful_api.post(
            f"/tables/{table}/query",
            {
                "fields": ["text", "provenance"],
                "order_by": [{"field": "_hierarchy.position", "desc": False}],
                "hierarchy": {
                    "children": {
                        "parent": {"level": "source", "id": "pdf"},
                        "level": "unit",
                        "artifact": DOCUMENT_UNITS_ARTIFACT,
                    }
                },
                "limit": count,
            },
        )
        return response["responses"][0]["hits"]["hits"][index]["_source"]

    assert wait_until(lambda: published().get("unit_count") == count, timeout_s=60)
    old = page()
    generation = published()["generation"]
    reads = server.stats()["png_requests"]
    attempted = not hidden_layer or corroborate
    if disposition:
        assert published().get("ocr_failed_count") == 2, old
        assert old["provenance"]["extraction_status"] == "failed_ocr"
        sibling = page(1)
    elif hidden_layer:
        assert reads == int(corroborate), old
        assert old["provenance"]["quality"]["reasons"] == ["unverified_text_layer"], old
        assert old["provenance"]["tasks"]["ocr"] == (
            "partial" if corroborate else "not_applicable"
        )
        assert old["provenance"]["ocr_attempted"] is corroborate
    else:
        assert reads and old["provenance"]["ocr_attempted"]
        assert old["provenance"]["extraction_status"] != "failed_ocr", old
    source_path = f"/tables/{table}/documents/pdf"
    source = stateful_api._request("GET", source_path)
    version = source.headers["X-Antfly-Version"]
    journal = table + "_journal"
    stateful_api.create_table(journal)
    edit = {
        "pdf_sha256": sha256(pdf).hexdigest(),
        "text_sha256": sha256(old["text"].encode()).hexdigest(),
        "event": "a" * 64,
        "text": "reviewedlabel\n" + old["text"],
    }
    if disposition:
        edit["disposition"] = disposition
        if disposition != "corrected":
            edit["text"] = old["text"]
    guard = {
        "generation": generation,
        "source_fingerprint": published()["source_fingerprint"],
    }
    seed = {"repair": guard, "units": [{"page_number": 1, "transcript": edit}]}
    transform = {
        "key": "pdf",
        "upsert": False,
        "operations": [
            {
                "op": "$set",
                "path": f"_artifacts.{DOCUMENT_UNITS_ARTIFACT}",
                "value": {"value": seed},
            }
        ],
    }
    batch = f"/tables/{table}/batch"

    # v0.3.x binds the row through the transaction read set. A standalone
    # public batch has no per-transform version predicate on this branch.
    unguarded = stateful_api._request(
        "POST", batch, {"transforms": [transform], "sync_level": "write"}
    )
    assert unguarded.status_code in (400, 409) or (
        unguarded.ok and unguarded.json().get("errors")
    ), unguarded.text[:300]

    def submit_repair(key):
        return stateful_api._request(
            "POST",
            "/transactions/commit",
            {
                "tables": {
                    table: {"transforms": [transform]},
                    journal: {"inserts": {key: {"id": edit["event"]}}},
                },
                "sync_level": "write",
                "read_set": [
                    {"table": table, "key": "pdf", "version": version},
                    {"table": journal, "key": key, "version": "0"},
                ],
            },
        )

    def rejected():
        result = submit_repair("rejected")
        assert result.status_code in (400, 409) or (
            result.ok and result.json().get("status") == "aborted"
        ), result.text[:300]
        assert (
            stateful_api._request(
                "GET", f"/tables/{journal}/documents/rejected"
            ).status_code
            == 404
        )

    if disposition:
        del edit["disposition"]
        rejected()
        edit["disposition"] = "obscured" if disposition == "corrected" else "corrected"
        rejected()
        edit["disposition"] = disposition
    prior_hash = edit["text_sha256"]
    edit["text_sha256"] = "b" * 64
    rejected()
    edit["text_sha256"] = prior_hash

    def check_decision(response, decision, proposal):
        # A 202 can be a durable decision awaiting propagation. Never replay
        # the write. Require the exact journal event and, below, its page
        # generation and both search projections. Repair-required is a failure.
        pending = response.status_code == 202
        if pending:
            assert response.json()["status"] in {
                "committed_visibility_pending",
                "committed_recovery_pending",
            }, response.text[:300]
        else:
            assert (
                response.status_code == 200 and response.json()["status"] == "committed"
            ), response.text[:300]

        def visible():
            row = stateful_api._request(
                "GET", f"/tables/{journal}/documents/{decision}"
            )
            if pending and row.status_code in (404, 503):
                return False
            assert row.status_code == 200, row.text[:300]
            assert row.json()["id"] == proposal["event"]
            return True

        assert wait_until(visible, timeout_s=40, interval_s=0.25), (
            stateful_api.debug_logs()[-4000:]
        )

    check_decision(submit_repair("event"), "event", edit)
    rejected()
    assert wait_until(
        lambda: published().get("generation") == generation + 1, timeout_s=60
    ), stateful_api.debug_logs()[-4000:]
    assert wait_until(
        lambda: (
            page()["provenance"]["method"] == "reviewed_transcript"
            and page()["text"] == edit["text"]
        ),
        timeout_s=30,
    )
    proof = page()["provenance"]
    assert proof["method"] == "reviewed_transcript"
    assert proof["tasks"]["ocr"] == ("partial" if attempted else "not_applicable")
    assert proof["ocr_attempted"] is attempted
    assert published()["ocr_attempted_count"] == count * int(attempted)
    if disposition:
        assert published()["ocr_failed_count"] == 1
        assert not proof.get("ocr_failure_stage") and not proof.get(
            "ocr_failure_retryable"
        )
        delta = len(edit["text"].encode()) - len(old["text"].encode())
        for offset in ("char_start", "char_end"):
            sibling["provenance"][offset] += delta
        assert page(1) == sibling
    assert proof["quality"]["human_verified"] is False
    assert json.loads(proof["ocr_output_quality"])["correction"] == {
        "generation": generation,
        "event": edit["event"],
        "text_sha256": edit["text_sha256"],
    }
    assert server.stats()["png_requests"] == reads
    after = stateful_api._request("GET", source_path)
    assert after.headers["X-Antfly-Version"] == version

    def searchable():
        response = stateful_api.post(
            f"/tables/{table}/query",
            {
                "full_text_index": "primary_text",
                "full_text_search": {
                    "field": "text",
                    "match": "reviewedlabel"
                    if disposition in (None, "corrected")
                    else "AB1234567",
                },
                "limit": 2,
            },
        )
        return bool(response["responses"][0]["hits"]["hits"])

    assert wait_until(searchable, timeout_s=30)
    if disposition:
        if disposition != "corrected":
            return
        # Resolve the last failure against its new offsets. The earlier
        # correction and receipt must survive without another reader call.
        prior_page = page()
        guard["generation"] = generation + 1
        seed["units"][0]["page_number"] = 2
        edit.update(
            disposition="obscured",
            text=sibling["text"],
            text_sha256=sha256(sibling["text"].encode()).hexdigest(),
            event="c" * 64,
        )
        check_decision(submit_repair("second"), "second", edit)
        assert wait_until(
            lambda: published().get("generation") == generation + 2, timeout_s=45
        )
        assert published()["ocr_failed_count"] == 0
        assert wait_until(
            lambda: page(1)["provenance"]["method"] == "reviewed_transcript",
            timeout_s=30,
        )
        assert page() == prior_page
        assert page(1)["text"] == sibling["text"]
        assert (
            json.loads(page(1)["provenance"]["ocr_output_quality"])["correction"][
                "event"
            ]
            == edit["event"]
        )
        assert server.stats()["png_requests"] == reads
        return
    # A rerun under the same producer cannot replace the reviewer with a
    # fresh reader guess. The changed reader must not even be invoked.
    server.whole_page_text = "![text](10,10,990,990) wrong AB12345678"
    endpoint = _table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT) + "/reprocess"
    result = stateful_api.post(endpoint, {"selection": "all", "exact_key": "pdf"})
    assert result["reprocessed"] == 1, result
    assert wait_until(
        lambda: published().get("generation") == generation + 2, timeout_s=60
    ), stateful_api.debug_logs()[-4000:]
    assert page()["text"] == edit["text"]
    assert page()["provenance"]["ocr_output_quality"] == proof["ocr_output_quality"]
    assert server.stats()["png_requests"] == reads
    assert wait_until(searchable, timeout_s=30)
    assert after.json() == source.json()
    rerun = stateful_api._request("GET", source_path)
    # A full reprocess can assign a fresh source version. Each reviewer
    # must bind the version actually observed after that operation.
    version = rerun.headers["X-Antfly-Version"]
    assert rerun.json() == source.json()
    assert published()["source_fingerprint"] == guard["source_fingerprint"]
    rejected()

    # Two independent reviewers, with different journal keys, can race on
    # the same generation. The source version alone cannot arbitrate them.
    from concurrent.futures import ThreadPoolExecutor
    from copy import deepcopy
    from threading import Barrier

    guard["generation"] = generation + 2
    edit["text_sha256"] = sha256(edit["text"].encode()).hexdigest()
    ready = Barrier(2)

    def submit(letter):
        op = deepcopy(transform)
        candidate = op["operations"][0]["value"]["value"]["units"][0]["transcript"]
        candidate.update(
            event=letter * 64, text="second" + letter + "\n" + edit["text"]
        )
        body = {
            "tables": {
                table: {"transforms": [op]},
                journal: {"inserts": {letter: {"id": candidate["event"]}}},
            },
            "sync_level": "write",
            "read_set": [
                {"table": table, "key": "pdf", "version": version},
                {"table": journal, "key": letter, "version": "0"},
            ],
        }
        # The fixture's shared session serializes requests.
        ready.wait(timeout=10)
        reply = requests.post(
            stateful_api.url + "/transactions/commit",
            headers=dict(stateful_api.s.headers),
            json=body,
            timeout=30,
        )
        return letter, candidate, reply

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(submit, ("c", "d")))
    winners = [r for r in results if r[2].status_code in (200, 202)]
    assert len(winners) == 1, [response.text[:300] for _, _, response in results]
    winner, accepted, reply = winners[0]
    check_decision(reply, winner, accepted)
    for key, _, response in results:
        if key != winner:
            decision = stateful_api._request(
                "GET", f"/tables/{journal}/documents/{key}"
            )
            assert decision.status_code == 404
            assert response.status_code < 500, response.text[:300]
    assert wait_until(
        lambda: published().get("generation") == generation + 3, timeout_s=60
    ), stateful_api.debug_logs()[-4000:]
    assert page()["text"] == accepted["text"]
    assert (
        stateful_api._request("GET", source_path).headers["X-Antfly-Version"] == version
    )
    assert server.stats()["png_requests"] == reads


@pytest.mark.usefixtures("_local_extraction_publication")
@pytest.mark.parametrize(
    "alternate_result", ["matching", "stamp", "transcript", "compare"]
)
def test_pdf_grounded_review_resumes_with_frozen_literal(
    stateful_api, pdf_ocr_e2e_server, alternate_result
):
    api, server = stateful_api, pdf_ocr_e2e_server
    table = f"pdf_preserve_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    candidate = "units_grounded"
    primary = "antflydb/Florence-2-base@" + "a" * 40
    alternate = "antflydb/Florence-2-large@" + "b" * 40

    def install(name, **options):
        artifact = _document_units_asset_enrichment()
        artifact["producer_json"]["config"]["ocr"] = {
            "mode": "auto",
            "render": {"dpi": 72},
            "reader": {
                "provider": "antfly",
                "model": primary,
                "api_url": server.reader_api_url,
            },
            **options,
        }
        artifact["producer_json"] = json.dumps(artifact["producer_json"])
        if options:
            artifact["execution"] = {"max_ocr_recovery_regions": 2}
        api.put(f"{_table_artifact_path(table, name)}/enrichment", artifact)

    stamp = "AB12345678"
    original = "Open weekdays from nine until five\n" + stamp
    server.whole_page_text = original
    install(DOCUMENT_UNITS_ARTIFACT)
    data = base64.b64encode(_region_window_pdf(1, footer=stamp)).decode()
    api.batch_write(
        table,
        inserts={
            "pdf": {
                "filename": "page.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64," + data,
                "version": "1",
            }
        },
        sync_level="write",
    )
    before = wait_until(lambda: _manifest_ready(api, table, "pdf"), timeout_s=60)
    assert before
    initial_calls = server.stats()["png_requests"]
    assert initial_calls == 1
    if alternate_result == "compare":
        # A plausible but incorrect superset must never supply candidate text.
        extra = "units_unqualified"
        server.whole_page_text = original + " SN9999"
        install(extra)
        result = api.post(
            _table_artifact_path(table, extra) + "/reprocess",
            {"selection": "incomplete", "exact_key": "pdf", "limit": 1},
        )
        assert result["reprocessed"] == 1

        def frozen_ready():
            try:
                record = api.get(
                    _document_artifact_path(table, "pdf", extra) + "?detail=raw"
                )
            except requests.HTTPError:
                return False
            return record.get("merge_status") == "converged"

        assert wait_until(frozen_ready, timeout_s=60)
        assert server.stats()["png_requests"] == 2
        initial_calls += 1
    server.whole_page_text = f"![text](10,10,990,990) {stamp}"
    server.recovery_model = alternate
    # One successful primary, then two interrupted attempts at the same slot.
    # A capacity refusal can resume automatically. An execution timeout
    # is ambiguous and must still require an explicit review selection.
    automatic = alternate_result in ("matching", "compare")
    refusal = (
        (503, {"error": "INFERENCE_STARTING", "retryable": True})
        if automatic
        else (
            504,
            {"error": "INFERENCE_TIMEOUT", "phase": "executing", "retryable": True},
        )
    )
    server.read_failures = [None, refusal, refusal]
    server.alternate_text = {
        "compare": "Office schedule AB12345679",
        "matching": "Open  weekdays from nine until five\n← →\n" + stamp,
        "stamp": "Office schedule AB12345679",
        "transcript": "Open weekends from noon until six\n" + stamp,
    }[alternate_result]
    install(
        candidate,
        content_aware=True,
        prompt="grounding",
        **(
            {"compare_with": [extra, DOCUMENT_UNITS_ARTIFACT]}
            if alternate_result == "compare"
            else {"preserve_from": DOCUMENT_UNITS_ARTIFACT}
        ),
        recovery_model=alternate,
    )
    endpoint = _table_artifact_path(table, candidate) + "/reprocess"
    selection = {"selection": "incomplete", "exact_key": "pdf", "limit": 1}
    path = _document_artifact_path(table, "pdf", candidate)

    def published():
        try:
            record = api.get(path + "?detail=raw")
        except requests.HTTPError:
            return None
        if (
            record.get("merge_status") == "converged"
            and record["generation"] > previous
        ):
            return record
        return None

    previous = 0
    attempts = 1 if automatic else 3
    for attempt in range(attempts):
        result = api.post(endpoint, selection)
        assert result["reprocessed"] == 1, result
        current = wait_until(published, timeout_s=60)
        assert current, api.debug_logs()[-2000:]
        previous = current["generation"]
        quality = json.loads(current["manifest_json"])["quality_counts"]
        assert quality["retryable_pages"] == int(attempt + 1 < attempts)
        selection.update(selection="needs_review", reasons=["footer_only"])
    response = api.post(
        f"/tables/{table}/query",
        {
            "fields": ["text", "provenance"],
            "order_by": [{"field": "_hierarchy.position", "desc": False}],
            "hierarchy": {
                "children": {
                    "parent": {"level": "source", "id": "pdf"},
                    "level": "unit",
                    "artifact": candidate,
                }
            },
            "limit": 1,
        },
    )
    page = response["responses"][0]["hits"]["hits"][0]["_source"]
    if alternate_result == "compare":
        assert page["text"].strip() == stamp
        proof = page["provenance"]
        assert proof["method"] != "ocr_retained"
        assert proof["quality"]["status"] == "needs_review"
        detail = json.loads(proof["ocr_output_quality"])
        assert detail["comparison_disagreement"]
        checks = detail["literal_comparisons"]
        assert [r["artifact"] for r in checks] == [extra, DOCUMENT_UNITS_ARTIFACT]
        assert all(r["result"] == "differs" and r["unit_fingerprint"] for r in checks)
        assert "SN9999" not in json.dumps(page)
        assert server.stats()["png_requests"] == initial_calls + 4
        return
    assert page["text"] == original
    provenance = page["provenance"]
    assert provenance["method"] == "ocr_retained"
    if alternate_result == "stamp":
        assert provenance["ocr_recovery"]["outcome"] == "rejected"
        assert "reference_mismatch" in provenance["extraction_warning"]
    else:
        assert provenance["ocr_recovery"]["outcome"] == "review"
        suggestions = json.loads(provenance["grounded_page_json"])["candidates"]
        assert [item["text"] for item in suggestions] == [server.alternate_text]
    if alternate_result != "matching":
        assert provenance["quality"]["status"] == "needs_review"
        assert provenance["quality"]["reasons"] == ["literal_disagreement"]
        assert provenance["tasks"]["ocr"] == "partial"
    else:
        assert provenance["quality"]["status"] == "accepted"
    assert not provenance["quality"]["human_verified"]
    assert provenance["ocr_recovery"]["calls"] == 1
    assert api.post(endpoint, selection)["skipped"] == 1
    assert _published_manifest(api, table, "pdf")["generation"] == before["generation"]
    calls = server.stats()["requests"][initial_calls:]
    assert [call["model"] for call in calls] == [primary] + [alternate] * 3
    assert len({call["images"][0]["sha256"] for call in calls[1:]}) == 1


def _advance_generator_job(api, endpoint):
    def advance():
        job = api.post(endpoint, {})
        if api.uses_stateful_raft and job["phase"] == "queued":
            return None
        return job

    job = wait_until(advance, timeout_s=20, interval_s=0.2)
    assert job and job["phase"] == "succeeded", (job, api.debug_logs())
    return job


def _activate_ordered_generator(api, path, rotate, revision):
    # A metadata commit can precede ordered activation. A no-work scan
    # proves the shard has installed this binding and invocation receipts.
    response = rotate(revision, reprocess={"selection": "incomplete"})
    assert response.status_code == 202, response.text
    endpoint = path + f"/reprocess-jobs/{response.json()['job_id']}/advance"
    job = _advance_generator_job(api, endpoint)
    assert job["reprocessed"] == 0 and job["failed"] == 0, job


@pytest.mark.parametrize(
    "decider,original,replacement,invalid",
    [
        ({"provider": "jev"}, None, "jev-v2", ["connections/other/models/jev"]),
        (
            {},
            "org/old@" + "a" * 40,
            "org/new@" + "b" * 40,
            ["org/not-pinned", "org/new@fake", "org/../bad"],
        ),
        (
            {"provider": "cloudflare", "account_id": "account"},
            "@cf/cloudflare/clef",
            "@cf/cloudflare/clef-flash",
            ["@cf/cloudflare/clairic", "@cf/cloudflare/bogus", "clef"],
        ),
    ],
)
def test_classifier_rotation_respects_provider_and_model_contract(
    stateful_api, decider, original, replacement, invalid
):
    api = stateful_api
    table = f"classifier_rotation_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    path = _table_artifact_path(table, "suggestion") + "/enrichment"
    producer = {
        "type": "decision",
        "config": {
            "version": "v1",
            "decider": decider if original is None else {**decider, "model": original},
            "questions": [
                {
                    "name": "answer",
                    "type": "choice",
                    "instructions": "Choose.",
                    "choices": [{"value": "a"}, {"value": "b"}],
                }
            ],
        },
    }
    api.put(
        path,
        {
            "kind": "asset",
            "field": "body",
            "content_type": "application/json",
            "producer_json": json.dumps(producer),
        },
    )

    def rotate(model):
        return api._request(
            "PATCH",
            path,
            {
                "role": "classifier",
                "provider": decider.get("provider", "antfly"),
                "model": model,
                "reprocess": {"selection": "previous_model"},
            },
        )

    # Empty table. Check admission, persistence and idempotence without a provider.
    for model in invalid:
        response = rotate(model)
        assert response.status_code == 400, (model, response.text)
    assert rotate(original or "jev-latest").status_code == 200
    response = rotate(replacement)
    assert response.status_code == 202, response.text
    assert response.json()["selection"] == "previous_model"
    assert rotate(replacement).status_code == 200


def _rotation_generator_config(server, model):
    return {
        "kind": "asset",
        "field": "body",
        "content_type": "text/plain",
        "producer": {
            "type": "generator",
            "config": {
                "provider": "antfly",
                "model": model,
                "api_url": server.reader_api_url,
                "api_key": "test-key",
            },
        },
    }


def _rotation_generator(
    stateful_api, pdf_ocr_e2e_server, table=None, *, create=True, num_shards=1
):
    api = stateful_api
    table = table or f"generator_rotation_{time.time_ns()}"
    if create:
        api.create_table(table, num_shards=num_shards)
    path = _table_artifact_path(table, "advice")

    def model(revision):
        return "acme/rotate@" + revision * 40

    server = pdf_ocr_e2e_server
    server.generator_model = model("a")
    server.generator_text = [
        "First suggestion",
        "Second suggestion",
        "Updated suggestion",
    ]

    def calls():
        return [entry["model"] for entry in server.generator_calls]

    ordered = api.uses_stateful_raft and create
    initial = model("f" if ordered else "a")
    api.put(path + "/enrichment", _rotation_generator_config(server, initial))

    def rotate(revision, **options):
        return api._request(
            "PATCH",
            path + "/enrichment",
            {
                "provider": "antfly",
                "model": model(revision),
                "role": "generator",
                **options,
            },
        )

    if ordered:
        _activate_ordered_generator(api, path, rotate, "a")

    def wait_for(revision):
        assert wait_until(lambda: model(revision) in calls(), timeout_s=20), calls()

    def insert(key, revision):
        api.batch_write(
            table, inserts={key: {"body": "sample " + key}}, sync_level="full_index"
        )
        wait_for(revision)
        if ordered:
            raw = _document_artifact_path(table, key, "advice") + "?detail=raw"
            assert wait_until(lambda: api._request("GET", raw).ok, timeout_s=20)

    return api, server, table, path, model, calls, rotate, wait_for, insert


@pytest.mark.parametrize("during", ["none", "rotate", "put", "recreate", "same_recipe"])
def test_generator_rotation_admits_without_waiting_for_inference(
    stateful_api, pdf_ocr_e2e_server, during
):
    from concurrent.futures import ThreadPoolExecutor

    api, server, table, path, model, calls, rotate, wait_for, insert = (
        _rotation_generator(stateful_api, pdf_ocr_e2e_server)
    )
    insert("one", "a")
    doc = f"/tables/{table}/documents/one"
    raw = _document_artifact_path(table, "one", "advice") + "?detail=raw"

    def current():
        return api.get(raw)["manifest_json"]

    version = api._request("GET", doc).headers["X-Antfly-Version"]
    assert current() == "First suggestion"
    server.generator_model = model("b")
    server.generator_text = "replacement"
    queued = rotate("b", reprocess={"selection": "previous_model"})
    assert queued.status_code == 202, queued.text
    advance = path + f"/reprocess-jobs/{queued.json()['job_id']}/advance"
    with ThreadPoolExecutor(max_workers=1) as pool:
        server.generator_release.clear()
        try:
            submitted = pool.submit(_advance_generator_job, api, advance)
            wait_for("b")
            job = submitted.result(timeout=5)
            assert job["phase"] == "succeeded" and job["reprocessed"] == 1, job
            assert api._request("GET", doc).headers["X-Antfly-Version"] == version
            assert current() == "First suggestion"
            if during in {"rotate", "put", "recreate", "same_recipe"}:
                server.generator_model = model("f" if during == "same_recipe" else "c")
                server.generator_text = "new recipe"
                if during in {"recreate", "same_recipe"}:
                    api._request("DELETE", path + "/enrichment").raise_for_status()
                if during != "rotate":
                    if during == "same_recipe":
                        initial = model("f" if api.uses_stateful_raft else "a")
                    else:
                        initial = model("e" if api.uses_stateful_raft else "c")
                    api.put(
                        path + "/enrichment",
                        _rotation_generator_config(server, initial),
                    )
                if during == "same_recipe":
                    if not api.uses_stateful_raft:
                        assert rotate("f").status_code == 200
                elif api.uses_stateful_raft:
                    _activate_ordered_generator(api, path, rotate, "c")
                elif during == "rotate":
                    assert rotate("c").status_code == 200
        finally:
            server.generator_release.set()

    if during == "none":
        assert wait_until(lambda: current() == "replacement", timeout_s=20)
        assert api._request("GET", doc).headers["X-Antfly-Version"] == version
    else:
        # Drain the same shard past the blocked invocation.
        if during == "same_recipe":
            # Delete/recreate can coalesce to the same ordered recipe.
            # The override has reset to zero even when the epoch survives.
            if api.uses_stateful_raft:
                # The metadata PUT can precede the owner's catalog refresh.
                # Check the original row through a read barrier before
                # issuing the next write. Never retry an ambiguous batch.
                def source_ready():
                    response = api._request("GET", doc + "?consistency=read_index")
                    if response.status_code == 503:
                        return False
                    response.raise_for_status()
                    assert response.headers["X-Antfly-Version"] == version
                    return True

                assert wait_until(source_ready, timeout_s=20, interval_s=0.2)
            insert("later", "f")
            later = _document_artifact_path(table, "later", "advice") + "?detail=raw"
            assert api.get(later)["manifest_json"] == "new recipe"
            assert calls()[:2] == [model("a"), model("b")]
            assert set(calls()[2:]) == {model("f")}
            assert current() in {"First suggestion", "new recipe"}
            assert api._request("GET", doc).headers["X-Antfly-Version"] == version
            return
        revision = "c"
        insert("later", revision)
        if api.uses_stateful_raft and during in {"put", "recreate"}:
            # A different recipe creates a new ordered catalog epoch. Its
            # baseline and the later source write can run in either order.
            # Neither may publish the response from the blocked replay.
            def rebuilt():
                value = current()
                assert value != "replacement"
                return value == "new recipe"

            assert wait_until(rebuilt, timeout_s=30), calls()
            assert calls() == [model("a"), model("b"), model("c"), model("c")]
            inputs = [
                call["messages"][-1]["content"] for call in server.generator_calls[2:]
            ]
            assert sorted(inputs) == ["sample later", "sample one"]
            assert api._request("GET", doc).headers["X-Antfly-Version"] == version
            return
        assert calls() == [model("a"), model("b"), model(revision)]
        assert current() == "First suggestion"


@pytest.mark.fresh_antfly_process
@pytest.mark.parametrize("stage", ["queued", "in_flight"])
def test_generator_rotation_job_resumes_after_restart(
    stateful_api, pdf_ocr_e2e_server, stage
):
    if not stateful_api.supports_restart:
        pytest.skip("requires a locally managed API server")
    if stage == "in_flight" and stateful_api.uses_stateful_raft:
        pytest.skip("requires the standalone replay journal")
    api, server, table, path, model, calls, rotate, wait_for, insert = (
        _rotation_generator(stateful_api, pdf_ocr_e2e_server)
    )
    insert("one", "a")
    doc = f"/tables/{table}/documents/one"
    version = api._request("GET", doc).headers["X-Antfly-Version"]
    raw = _document_artifact_path(table, "one", "advice") + "?detail=raw"
    server.generator_model = model("b")
    server.generator_text = "after restart"
    queued = rotate("b", reprocess={"selection": "previous_model"})
    assert queued.status_code == 202, queued.text
    url = path + f"/reprocess-jobs/{queued.json()['job_id']}"
    if stage == "queued":
        api.restart_server()
        restored = api.get(url)
        assert restored["phase"] == "queued" and "model_binding" not in restored
        job = _advance_generator_job(api, url + "/advance")
    else:
        # Once admission succeeds the journal owns the work, even if the
        # provider hasn't responded. Recovery must not require a new advance.
        server.generator_text = "before crash"
        server.generator_release.clear()
        try:
            admitted = api.post(url + "/advance", {})
            assert admitted["phase"] == "succeeded", admitted
            wait_for("b")
            assert api.get(raw)["manifest_json"] == "First suggestion"
            api._server.pause(crash=True)
        finally:
            server.generator_text = "after restart"
            server.generator_release.set()
        api.resume_server()
        job = api.get(url)
        assert job == admitted
    assert job["phase"] == "succeeded" and job["reprocessed"] == 1, job
    assert "model_binding" not in job
    assert wait_until(
        lambda: api.get(raw)["manifest_json"] == "after restart", timeout_s=20
    )
    assert api._request("GET", doc).headers["X-Antfly-Version"] == version
    attempts = 2 if stage == "in_flight" else 1
    assert calls() == [model("a")] + [model("b")] * attempts


def test_generator_rotation_job_rejects_recreated_table(
    stateful_api, pdf_ocr_e2e_server
):
    api, server, table, path, model, calls, rotate, _, _ = _rotation_generator(
        stateful_api, pdf_ocr_e2e_server
    )
    switch = rotate("b", reprocess={"selection": "previous_model"})
    assert switch.status_code == 202, switch.text
    job = switch.json()
    job_path = path + f"/reprocess-jobs/{job['job_id']}"
    for visible in (job, api.get(job_path)):
        assert "model_binding" not in visible and "owner_table_id" not in visible
    # A range job carries no model binding. It still belongs to the
    # original table, including if the next server runs a newer release.
    marker = "original-table-private-cursor"
    queued = api.post(path + "/reprocess-jobs", {"advance": False, "from_key": marker})
    assert "owner_table_id" not in queued
    range_path = path + f"/reprocess-jobs/{queued['job_id']}"
    visible = api.get(range_path)
    assert visible["from_key"] == marker and "owner_table_id" not in visible
    api.delete_table(table)
    _, _, _, _, _, _, rotate, _, insert = _rotation_generator(api, server, table)
    insert("new", "a")
    server.generator_model = model("b")
    assert rotate("b").status_code == 200
    for status in (job_path, range_path):
        for method, action in (("GET", ""), ("POST", "/advance"), ("POST", "/cancel")):
            stale = api._request(method, status + action, {} if action else None)
            assert stale.status_code == 404, stale.text
            assert marker not in stale.text and '"job_id"' not in stale.text
    assert calls() == [model("a")]


def test_generator_rotation_does_not_revive_a_job_after_rollback(
    stateful_api, pdf_ocr_e2e_server
):
    api, server, _, path, model, calls, rotate, _, insert = _rotation_generator(
        stateful_api, pdf_ocr_e2e_server
    )
    insert("one", "a")
    server.generator_model = model("b")
    queued = rotate("b", reprocess={"selection": "previous_model"})
    assert queued.status_code == 202, queued.text
    for revision in ("a", "b"):
        server.generator_model = model(revision)
        assert rotate(revision).status_code == 200
    endpoint = path + f"/reprocess-jobs/{queued.json()['job_id']}"
    stale = api._request("POST", endpoint + "/advance", {})
    assert stale.status_code == 400, stale.text
    assert api.get(endpoint)["phase"] == "failed"
    assert calls() == [model("a")]


@pytest.mark.parametrize("recreate", [False, True])
def test_generator_rotation_superseded_by_explicit_producer(
    stateful_api, pdf_ocr_e2e_server, recreate
):
    api, server, table, path, _, _, rotate, _, _ = _rotation_generator(
        stateful_api, pdf_ocr_e2e_server
    )
    queued = rotate("b", reprocess={"selection": "all"})
    assert queued.status_code == 202, queued.text
    if recreate:
        api._request("DELETE", path + "/enrichment").raise_for_status()
    _rotation_generator(api, server, table, create=False)
    assert rotate("b").status_code == 200
    endpoint = path + f"/reprocess-jobs/{queued.json()['job_id']}"
    stale = api._request("POST", endpoint + "/advance", {})
    assert stale.status_code == 400, stale.text
    assert api.get(endpoint)["phase"] == "failed"


@pytest.mark.parametrize(
    "provider,budget_field",
    [("antfly", "max_tokens"), ("openai", "max_completion_tokens")],
)
def test_generator_rotation_preserves_nested_adapter_budget(
    stateful_api, pdf_ocr_e2e_server, provider, budget_field
):
    api = stateful_api
    server = pdf_ocr_e2e_server
    table = f"nested_rotation_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    path = _table_artifact_path(table, "advice")
    config = _rotation_generator_config(server, "acme/rotate@" + "a" * 40)
    adapter = config["producer"]["config"]
    adapter[budget_field] = 9
    if provider == "openai":
        adapter.update(provider=provider, model="old", api_url=server.base_url + "/v1")
    config["producer"]["config"] = {"generator": adapter}
    config["execution"] = {"max_output_tokens_per_item": 73}
    api.put(path + "/enrichment", config)
    server.generator_model = (
        "acme/rotate@" + "b" * 40 if provider == "antfly" else "new"
    )
    response = api._request(
        "PATCH",
        path + "/enrichment",
        {
            "role": "generator",
            "model": server.generator_model,
            "provider": provider,
            "reprocess": {"selection": "incomplete"},
        },
    )
    assert response.status_code == 202, response.text
    endpoint = path + f"/reprocess-jobs/{response.json()['job_id']}/advance"
    assert _advance_generator_job(api, endpoint)["scanned"] == 0
    api.batch_write(
        table,
        inserts={"one": {"body": "one"}, "two": {"body": "two"}},
        sync_level="full_index",
    )
    assert wait_until(lambda: len(server.generator_calls) >= 2, timeout_s=20)
    assert [(c["model"], c.get(budget_field)) for c in server.generator_calls] == [
        (server.generator_model, 73),
        (server.generator_model, 73),
    ]


def test_transcriber_rotation_validates_the_dispatch_model(stateful_api):
    api = stateful_api
    table = f"speech_rotation_{time.time_ns()}"
    api.create_table(table, num_shards=1)

    def install(name, config):
        path = _table_artifact_path(table, name) + "/enrichment"
        api.put(
            path,
            {
                "kind": "asset",
                "field": "audio",
                "content_type": "text/plain",
                "producer": {"type": "transcriber", "config": config},
            },
        )

        def rotate(model):
            return api._request(
                "PATCH",
                path,
                {
                    "role": "transcriber",
                    "provider": config["provider"],
                    "model": model,
                    "reprocess": {"selection": "incomplete"},
                },
            )

        return rotate

    current = "@cf/openai/whisper-large-v3-turbo"
    cloudflare = install(
        "speech",
        {"provider": "cloudflare", "account_id": "account", "model": current},
    )
    unsupported = cloudflare("@cf/cloudflare/clef")
    assert unsupported.status_code == 400, unsupported.text
    assert cloudflare(current).status_code == 200
    openai = install("speech2", {"provider": "openai", "model": None})
    assert openai("whisper-1").status_code == 200
    assert openai("gpt-4o-transcribe").status_code == 202


def test_reader_rotation_uses_provider_default(stateful_api, pdf_ocr_e2e_server):
    api = stateful_api
    server = pdf_ocr_e2e_server
    table = f"default_reader_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    path = _table_artifact_path(table, "word")
    api.put(
        path + "/enrichment",
        {
            "kind": "asset",
            "field": "media",
            "content_type": "text/plain",
            "producer": {
                "type": "reader",
                "config": {
                    "provider": "openai",
                    "base_url": server.base_url + "/v1",
                    "api_key": "test",
                },
            },
        },
    )
    image = (
        "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwC"
        "AAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    )

    def read(key):
        url = _document_artifact_path(table, key, "word") + "?detail=raw"
        response = api._request("GET", url)
        return response.json()["manifest_json"] if response.ok else None

    def rotate(model):
        return api._request(
            "PATCH",
            path + "/enrichment",
            {
                "role": "reader",
                "provider": "openai",
                "model": model,
                "reprocess": {"selection": "previous_model"},
            },
        )

    server.generator_text = "original"
    api.batch_write(table, inserts={"one": {"media": image}}, sync_level="write")
    assert wait_until(lambda: read("one") == "original", timeout_s=30)
    default = "gpt-4.1-mini"
    assert [c["model"] for c in server.generator_calls] == [default]
    unchanged = rotate(default)
    assert unchanged.status_code == 200, unchanged.text
    server.generator_text = "updated"
    response = rotate("replacement")
    assert response.status_code == 202, response.text
    endpoint = path + f"/reprocess-jobs/{response.json()['job_id']}/advance"
    job = _advance_generator_job(api, endpoint)
    # A first ordered publication predates the attribution protocol.
    selected = 0 if api.uses_stateful_raft else 1
    assert job["reprocessed"] == selected and job["skipped"] == 1 - selected, job
    api.batch_write(table, inserts={"two": {"media": image}}, sync_level="write")
    assert wait_until(lambda: read("two") == "updated", timeout_s=30)
    assert read("one") == ("updated" if selected else "original")
    assert [c["model"] for c in server.generator_calls] == [default] + [
        "replacement"
    ] * (1 + selected)


def test_generator_rotation_preserves_the_initial_baseline(
    stateful_api, pdf_ocr_e2e_server
):
    api = stateful_api
    table = f"first_rotation_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    # No warm-up PATCH. The first PUT uses an ordered catalog that
    # predates invocation receipts, even on a newly created cluster.
    _, server, _, path, model, _, rotate, _, _ = _rotation_generator(
        api, pdf_ocr_e2e_server, table, create=False
    )
    original = {f"row-{i}": {"body": f"old {i}"} for i in range(11)}

    def read(key):
        url = _document_artifact_path(table, key, "advice") + "?detail=raw"
        response = api._request("GET", url)
        return response.json()["manifest_json"] if response.ok else None

    server.generator_text = "initial"
    api.batch_write(table, inserts=original, sync_level="write")
    for key in original:
        assert wait_until(lambda k=key: read(k) == "initial", timeout_s=30)

    server.generator_model = model("b")
    server.generator_text = "updated"
    response = rotate("b", reprocess={"selection": "previous_model"})
    assert response.status_code == 202, response.text
    endpoint = path + f"/reprocess-jobs/{response.json()['job_id']}/advance"
    job = _advance_generator_job(api, endpoint)
    # Local receipts already identify the outgoing model. Ordered
    # results remain unattributed and must survive later journal work.
    selected = 0 if api.uses_stateful_raft else len(original)
    assert job["reprocessed"] == selected and job["failed"] == 0, job
    assert job["skipped"] == len(original) - selected, job
    api.batch_write(
        table, inserts={"later": {"body": "later"}}, sync_level="full_index"
    )
    assert wait_until(lambda: read("later") == "updated", timeout_s=30)
    expected = [(model("b"), "later")]
    for key, doc in original.items():
        expected.append((model("a"), doc["body"]))
        if selected:
            expected.append((model("b"), doc["body"]))
            assert wait_until(lambda k=key: read(k) == "updated", timeout_s=30)
        else:
            assert read(key) == "initial"
    actual = [
        (call["model"], call["messages"][-1]["content"])
        for call in server.generator_calls
    ]
    assert sorted(actual) == sorted(expected)


def test_generator_rotation_reuses_results_under_publication_pressure(
    stateful_api, pdf_ocr_e2e_server
):
    # Two provider batches and a tail exceed the ordered producer queue.
    # Queue admission can retry independently of the provider invocation.
    api, server, table, path, model, _, rotate, _, _ = _rotation_generator(
        stateful_api, pdf_ocr_e2e_server
    )
    docs = {f"row-{i}": {"body": f"body {i}"} for i in range(17)}

    def published(text):
        pending = set(docs)

        def ready():
            for key in tuple(pending):
                url = _document_artifact_path(table, key, "advice")
                response = api._request("GET", url + "?detail=raw")
                if response.ok and response.json()["manifest_json"] == text:
                    pending.remove(key)
            return not pending

        assert wait_until(ready, timeout_s=60), (pending, api.debug_logs())

    server.generator_text = "initial"
    api.batch_write(table, inserts=docs, sync_level="write")
    published("initial")
    server.generator_model = model("b")
    server.generator_text = "replacement"
    queued = rotate("b", reprocess={"selection": "previous_model"})
    assert queued.status_code == 202, queued.text
    endpoint = path + f"/reprocess-jobs/{queued.json()['job_id']}/advance"
    job = _advance_generator_job(api, endpoint)
    assert job["reprocessed"] == len(docs) and job["failed"] == 0, job
    published("replacement")
    actual = [
        (call["model"], call["messages"][-1]["content"])
        for call in server.generator_calls
    ]
    assert sorted(actual) == sorted(
        (model(rev), doc["body"]) for rev in ("a", "b") for doc in docs.values()
    )


def test_generator_rotation_replays_attributed_outputs_only(
    stateful_api, pdf_ocr_e2e_server
):
    api, server, table, path, model, calls, rotate, wait_for, insert = (
        _rotation_generator(stateful_api, pdf_ocr_e2e_server)
    )
    insert("first", "a")
    assert rotate("b", provider="other").status_code == 400
    assert rotate("b", role="embedder").status_code == 400
    assert rotate("b", reprocess={"selection": "needs_review"}).status_code == 400
    server.generator_model = model("b")
    switched = rotate("b")
    assert switched.status_code == 200, switched.text
    insert("second", "b")
    assert calls() == [model("a"), model("b")]
    server.generator_model = model("c")
    switch = rotate("c", reprocess={"selection": "previous_model", "limit": 1})
    assert switch.status_code == 202, switch.text
    job = switch.json()
    # A budget change keeps the private binding and its queued selection.
    budget = {
        "kind": "asset",
        "field": "body",
        "content_type": "text/plain",
        "execution": {"batch_items": 2},
    }
    forged = {**budget, "execution": {"model_generation": 1}}
    assert api._request("PUT", path + "/enrichment", forged).status_code == 400
    api.put(path + "/enrichment", budget)
    for projection in (api.get_table(table), api.get(f"/tables/{table}/artifacts")):
        visible = json.dumps(projection)
        assert "model_generation" not in visible and "invocation_model" not in visible
    for _ in range(4):
        job = api.post(path + f"/reprocess-jobs/{job['job_id']}/advance", {})
        if job["phase"] == "succeeded":
            break
    assert job["phase"] == "succeeded" and job["skipped"] == job["reprocessed"] == 1, (
        job
    )
    wait_for("c")
    assert calls() == [model("a"), model("b"), model("c")]


@pytest.mark.usefixtures("_local_extraction_publication")
@pytest.mark.parametrize("contact_sheet", [True, False])
def test_pdf_failed_grounding_keeps_plain_alternate_private(
    stateful_api, pdf_ocr_e2e_server, contact_sheet
):
    api, server = stateful_api, pdf_ocr_e2e_server
    table = f"pdf_failed_grounding_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    primary = "antflydb/Florence-2-base@" + "a" * 40
    alternate = "antflydb/Florence-2-large@" + "b" * 40
    artifact = _document_units_asset_enrichment()
    artifact["producer_json"]["config"]["ocr"] = {
        "mode": "auto",
        "content_aware": True,
        "prompt": "grounding",
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": primary,
            "api_url": server.reader_api_url,
        },
        "recovery_model": alternate,
    }
    artifact["producer_json"] = json.dumps(artifact["producer_json"])
    artifact["execution"] = {"max_ocr_recovery_regions": 1}
    api.put(
        _table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT) + "/enrichment", artifact
    )
    stamp = "AB12345678"
    labels = "A001.JPG A002.JPG A003.JPG A004.JPG"
    pdf = _region_window_pdf(1, footer=stamp, hidden_layer=contact_sheet)
    if contact_sheet:
        # Preserve stream lengths and xref offsets in the hidden OCR layer.
        for old, new in [
            (b"Message about the annual business meeting", labels.encode()),
            (b"Please confirm the conference room reservation", b"+ + + + + + + + + +"),
            (b"before sending invitations to the team.", b"+ + + + + + + + + +"),
        ]:
            pdf = pdf.replace(old, new.ljust(len(old)))
    server.whole_page_text = (
        "privateproposal " + (labels if contact_sheet else "sign") + " " + stamp
    )
    server.read_failures = [
        (
            200,
            {
                "object": "list",
                "model": primary,
                "data": [
                    {
                        "object": "read_result",
                        "index": 0,
                        "text": "partial"
                        if contact_sheet
                        else "![image](bad) untrusted",
                        "status": "truncated" if contact_sheet else "complete",
                    }
                ],
                "usage": {
                    "prompt_tokens": 1,
                    "completion_tokens": 1,
                    "total_tokens": 2,
                },
            },
        )
    ]
    api.batch_write(
        table,
        inserts={
            "pdf": {
                "filename": "page.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64," + base64.b64encode(pdf).decode(),
                "version": "1",
            }
        },
        sync_level="write",
    )
    assert wait_until(lambda: _manifest_ready(api, table, "pdf"), timeout_s=45)
    response = api.post(
        f"/tables/{table}/query",
        {
            "fields": ["text", "provenance"],
            "order_by": [{"field": "_hierarchy.position", "desc": False}],
            "hierarchy": {
                "children": {
                    "parent": {"level": "source", "id": "pdf"},
                    "level": "unit",
                    "artifact": DOCUMENT_UNITS_ARTIFACT,
                }
            },
            "limit": 1,
        },
    )
    page = response["responses"][0]["hits"]["hits"][0]["_source"]
    proof = page["provenance"]
    assert proof["extraction_status"] == "failed_ocr", proof
    assert stamp in page["text"] and "privateproposal" not in page["text"]
    assert "untrusted" not in page["text"]
    assert [(r["model"], r["prompt"]) for r in server.stats()["requests"]] == [
        (primary, "grounding"),
        (alternate, ""),
    ], (proof["ocr_trigger_reasons"], proof["extraction_warning"])
    assert proof["ocr_recovery"]["outcome"] == "review", proof["extraction_warning"]
    frame = json.loads(proof["grounded_page_json"])
    assert [c["text"] for c in frame["candidates"]] == [server.whole_page_text]


def _rotation_reader_config(server, *, grounding=False):
    artifact = _document_units_asset_enrichment()
    model = "antflydb/Florence-2-base"
    server.whole_page_text = "Open weekdays from nine until five\nAB12345678"
    artifact["producer_json"]["config"]["ocr"] = {
        "mode": "auto",
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": model + "@" + "a" * 40,
            "api_url": server.reader_api_url,
        },
    }
    if grounding:
        artifact["producer_json"]["config"]["ocr"].update(
            content_aware=True, prompt="grounding"
        )
    artifact["producer_json"] = json.dumps(artifact["producer_json"])
    return artifact, model


@pytest.mark.usefixtures("_local_extraction_publication")
@pytest.mark.parametrize("reading", ["pinned", "wrong_model", "caption_gap"])
def test_pdf_corroboration_requires_the_requested_reader(
    stateful_api, pdf_ocr_e2e_server, reading
):
    api, server = stateful_api, pdf_ocr_e2e_server
    artifact, model = _rotation_reader_config(server, grounding=True)
    table = f"pdf_corroboration_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    api.put(
        _table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT) + "/enrichment", artifact
    )
    lines = [
        "Message about the annual business meeting",
        "Please confirm the conference room reservation",
        "before sending invitations to the team.",
        "AB12345678",
    ]
    server.whole_page_text = "\n".join(
        f"![text](0,{i * 180},990,{i * 180 + 160}) {line}"
        for i, line in enumerate(lines)
    )
    if reading == "caption_gap":
        # A literal match can still leave visible lettering uncovered.
        server.whole_page_text += "\n![image](10,720,980,940) Large letter K"
    elif reading == "wrong_model":
        server.reported_reader_model = model + "@" + "b" * 40
    pdf = _region_window_pdf(1, footer=lines[-1], hidden_layer=True)
    api.batch_write(
        table,
        inserts={
            "pdf": {
                "filename": "scan.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64," + base64.b64encode(pdf).decode(),
                "version": "1",
            }
        },
        sync_level="write",
    )
    assert wait_until(lambda: _manifest_ready(api, table, "pdf"), timeout_s=60)
    response = api.post(
        f"/tables/{table}/query",
        {
            "order_by": [{"field": "_hierarchy.position", "desc": False}],
            "fields": ["text", "provenance"],
            "hierarchy": {
                "children": {
                    "level": "unit",
                    "artifact": DOCUMENT_UNITS_ARTIFACT,
                    "parent": {"level": "source", "id": "pdf"},
                }
            },
            "limit": 1,
        },
    )
    page = response["responses"][0]["hits"]["hits"][0]["_source"]
    p = page["provenance"]
    assert page["text"].splitlines() == lines and not p["ocr_used"]
    assert server.stats()["png_requests"] == 1
    proof = json.loads(p["ocr_output_quality"]).get("embedded_text_proof")
    if reading != "pinned":
        assert proof is None
        if reading == "caption_gap":
            assert "uncovered_text_regions" in p["quality"]["reasons"]
            assert json.loads(p["grounded_page_json"])["missing"]
        assert "unverified_text_layer" in p["quality"]["reasons"]
        assert p["tasks"]["ocr"] == "partial"
    else:
        assert proof["reader"] == model + "@" + "a" * 40
        assert p["quality"]["status"] == "accepted"
        assert p["tasks"]["ocr"] == "completed"


def _rotation_reader(stateful_api, pdf_ocr_e2e_server):
    api, server = stateful_api, pdf_ocr_e2e_server
    table = f"pdf_rotation_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    path = _table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT)
    artifact, model = _rotation_reader_config(server)
    api.put(path + "/enrichment", artifact)
    data = base64.b64encode(_region_window_pdf(1, footer="AB12345678")).decode()

    def insert(key, **fields):
        api.batch_write(
            table,
            inserts={
                key: {
                    "filename": key + ".pdf",
                    "mime_type": "application/pdf",
                    "url": "data:application/pdf;base64," + data,
                    "version": "1",
                    **fields,
                }
            },
            sync_level="write",
        )
        return wait_until(lambda: _manifest_ready(api, table, key), timeout_s=60)

    def change(revision, **options):
        return api._request(
            "PATCH",
            path + "/enrichment",
            {
                "provider": "antfly",
                "model": model,
                "revision": revision * 40,
                **options,
            },
        )

    return api, server, table, path, model, insert, change


@pytest.mark.usefixtures("_local_extraction_publication")
@pytest.mark.parametrize("mode", ["metadata", "pdf", "recreate"])
def test_pdf_reader_rotation_superseded_by_source_or_producer(
    stateful_api, pdf_ocr_e2e_server, mode
):
    replace_pdf = mode == "pdf"
    api, server, table, path, model, insert, change = _rotation_reader(
        stateful_api, pdf_ocr_e2e_server
    )
    first = insert("first")
    assert first and server.stats()["png_requests"] == 1
    response = change("b", reprocess={"selection": "previous_model"})
    assert response.status_code == 202, response.text
    job = response.json()
    server.reader_release.clear()
    try:
        job = api.post(path + f"/reprocess-jobs/{job['job_id']}/advance", {})
        assert job["reprocessed"] == 1, job
        assert wait_until(lambda: server.stats()["png_requests"] == 2, timeout_s=60)
        accepted = _published_manifest(api, table, "first")["reprocess"]
        assert accepted["status"] == "pending"
        # Even a metadata-only write can retire the selected source without
        # producing a new extraction. A new PDF must run under the active model.
        update = {"author": "next"}
        if replace_pdf:
            assert change("c").status_code == 200
            pdf = _region_window_pdf(1, footer="AB87654321")
            update.update(
                version="2",
                url="data:application/pdf;base64," + base64.b64encode(pdf).decode(),
            )
        if mode == "recreate":
            api._request("DELETE", path + "/enrichment").raise_for_status()
            config, _ = _rotation_reader_config(server)
            api.put(path + "/enrichment", config)
        else:
            insert("first", **update)
    finally:
        server.reader_release.set()

    def settled():
        current = _manifest_ready(api, table, "first")
        if not current or (
            replace_pdf and current["generation"] <= first["generation"]
        ):
            return None
        result = current.get("reprocess", {})
        if result.get("status") != "superseded":
            return None
        return current

    current = wait_until(settled, timeout_s=60)
    assert current, _manifest_ready(api, table, "first")
    assert current["reprocess"]["accepted_sequence"] == accepted["accepted_sequence"]
    if not replace_pdf:
        assert current["generation"] == first["generation"]
    if mode == "recreate":
        # A stranded retry on the old deployment cannot block new work.
        assert insert("later")
    expected = {"metadata": "ab", "pdf": "abc", "recreate": "aba"}
    assert [r["model"] for r in server.stats()["requests"]] == [
        model + "@" + letter * 40 for letter in expected[mode]
    ]


def test_pdf_generator_rotation_uses_dispatched_adapter_for_replay(
    stateful_api, pdf_ocr_e2e_server
):
    api, server = stateful_api, pdf_ocr_e2e_server
    table = f"pdf_generator_rotation_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    path = _table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT)
    server.generator_text = "Open weekdays from nine until five\nAB12345678"
    artifact = _document_units_asset_enrichment()
    # The generator runtime dispatches the nested provider when a legacy
    # envelope also has model fields of its own.
    recipe = artifact["producer_json"]
    recipe["config"]["ocr"] = {
        "mode": "always",
        "render": {"dpi": 72},
        "generator": {
            "provider": "openai",
            "model": "envelope",
            "generator": {
                "provider": "openai",
                "model": "outgoing",
                "url": server.base_url + "/v1",
                "api_key": "fixture",
                "max_tokens": 11,
            },
        },
    }
    artifact["producer_json"] = json.dumps(recipe)
    artifact["execution"] = {"max_output_tokens_per_item": 73}
    api.put(path + "/enrichment", artifact)

    def replace():
        return api._request(
            "PATCH",
            path + "/enrichment",
            {
                "role": "generator",
                "provider": "openai",
                "model": "replacement",
                "reprocess": {"selection": "previous_model"},
            },
        )

    if api.uses_stateful_raft:
        # v0.3 has no replicated extraction worker. Reject before
        # installation so a retry cannot observe a changed model.
        for _ in range(2):
            reply = replace()
            assert reply.status_code == 405, reply.text
        assert not server.generator_calls
        return

    pdf = base64.b64encode(_region_window_pdf(1, footer="AB12345678")).decode()
    api.batch_write(
        table,
        inserts={
            "one": {
                "filename": "one.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64," + pdf,
                "version": "1",
            }
        },
        sync_level="write",
    )
    first = wait_until(lambda: _manifest_ready(api, table, "one"), timeout_s=60)
    assert first
    reply = replace()
    assert reply.status_code == 202, reply.text
    job = _advance_generator_job(
        api, path + f"/reprocess-jobs/{reply.json()['job_id']}/advance"
    )
    assert job["reprocessed"] == 1

    def published():
        current = _manifest_ready(api, table, "one")
        return current and current["generation"] > first["generation"]

    assert wait_until(published, timeout_s=60)
    assert [(call["model"], call["max_tokens"]) for call in server.generator_calls] == [
        ("outgoing", 73),
        ("replacement", 73),
    ]


def test_pdf_reader_rotation_preserves_results_and_selects_previous_model(
    stateful_api, pdf_ocr_e2e_server
):
    api, server, table, path, model, insert, change = _rotation_reader(
        stateful_api, pdf_ocr_e2e_server
    )
    if api.uses_stateful_raft:
        # Replaying the active binding is a no-op. A rejected change must
        # leave it active and must not install the proposed reader.
        replay = {"selection": "previous_model", "limit": 1}
        for request in (
            {"selection": "incomplete"},
            {"selection": "needs_review", "reasons": ["footer_only"]},
            {"selection": "all"},
            replay,
        ):
            denied = change("b", reprocess=request)
            assert denied.status_code == 405, denied.text
            assert "document extraction replay unavailable" in denied.text
            assert change("a", reprocess=request).status_code == 200
        assert change("b", reprocess=replay).status_code == 405
        assert change("b").status_code == 200
        assert change("b", reprocess=replay).status_code == 200
        assert server.stats()["png_requests"] == 0
        return
    first = insert("first")
    assert first and server.stats()["png_requests"] == 1
    assert (
        change(
            "b", reprocess={"selection": "none", "reasons": ["footer_only"]}
        ).status_code
        == 400
    )
    res = change("b")
    assert res.status_code == 200, res.text
    assert res.json() == {}
    second = insert("second")
    assert (
        second
        and _published_manifest(api, table, "first")["generation"]
        == first["generation"]
    )
    assert [r["model"] for r in server.stats()["requests"]] == [
        model + "@" + letter * 40 for letter in "ab"
    ]
    replay = {"selection": "previous_model", "limit": 1}
    res = change("c", reprocess=replay)
    assert res.status_code == 202, res.text
    job = res.json()
    assert "model_binding" not in job
    assert job["phase"] == "queued" and job["selection"] == "previous_model"
    assert change("c", reprocess=replay).status_code == 200
    for _ in range(4):
        job = api.post(path + f"/reprocess-jobs/{job['job_id']}/advance", {})
        if job["phase"] == "succeeded":
            break
    assert job["phase"] == "succeeded" and job["skipped"] == job["reprocessed"] == 1, (
        job
    )

    def finished():
        current = _manifest_ready(api, table, "second")
        if current and current["generation"] > second["generation"]:
            return current

    replayed = wait_until(finished, timeout_s=60)
    assert replayed
    assert _published_manifest(api, table, "first")["generation"] == first["generation"]
    assert [r["model"] for r in server.stats()["requests"]] == [
        model + "@" + letter * 40 for letter in "abc"
    ]

    # Advancing a queued replacement after a second rotation must fail
    # before sending a single image to the wrong reader.
    stale = change("d", reprocess=replay)
    assert stale.status_code == 202, stale.text
    assert change("e").status_code == 200
    response = api._request(
        "POST", path + f"/reprocess-jobs/{stale.json()['job_id']}/advance", {}
    )
    assert response.status_code == 400, response.text
    assert len(server.stats()["requests"]) == 3

    # The same ticket was already fulfilled before these later changes.
    before = _published_manifest(api, table, "second")
    assert before["generation"] == replayed["generation"]
    published = before["reprocess"]
    assert published["status"] == "published"
    pdf = _region_window_pdf(1, footer="AB87654321")
    insert(
        "second",
        version="2",
        url="data:application/pdf;base64," + base64.b64encode(pdf).decode(),
    )

    def next_publication():
        current = _manifest_ready(api, table, "second")
        return (
            current
            if current and current["generation"] > before["generation"]
            else None
        )

    updated = wait_until(next_publication, timeout_s=60)
    assert updated and updated["reprocess"]["status"] == "published"
    assert updated["reprocess"]["accepted_sequence"] == published["accepted_sequence"]
    assert server.stats()["requests"][-1]["model"] == model + "@" + "e" * 40


def test_pdf_review_preview_and_preserve(stateful_api, pdf_ocr_e2e_server):
    server = pdf_ocr_e2e_server
    server.whole_page_text = "AB12345678"
    table = f"pdf_quality_{time.time_ns()}"
    artifact = _document_units_asset_enrichment()
    artifact["producer_json"]["config"]["ocr"] = {
        "mode": "always",
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base@" + "a" * 40,
            "api_url": server.reader_api_url,
        },
    }
    artifact["producer_json"] = json.dumps(artifact["producer_json"])
    artifact["name"] = DOCUMENT_UNITS_ARTIFACT
    index = {
        "type": "full_text",
        "field": "text",
        "sources": [{"artifact": DOCUMENT_UNITS_ARTIFACT}],
    }
    stateful_api.create_table(
        table,
        indexes={
            "primary_text": {**index, "enrichments": [artifact]},
            "other_text": index,
        },
    )
    data = base64.b64encode(
        _region_window_pdf(1, footer=server.whole_page_text)
    ).decode()
    stateful_api.batch_write(
        table,
        inserts={
            "pdf": {
                "filename": "test.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64," + data,
                "version": "1",
            }
        },
        sync_level="write",
    )
    path = _document_artifact_path(table, "pdf", DOCUMENT_UNITS_ARTIFACT)
    endpoint = _table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT) + "/reprocess"

    def published():
        try:
            return stateful_api.get(path)
        except requests.HTTPError:
            return {}

    assert wait_until(lambda: published().get("unit_count") == 1, timeout_s=60)
    before = published()
    assert before["quality_counts"]["needs_review"] == 1, before
    assert not before["ocr_failed_page_numbers"]
    invalid = stateful_api.s.post(
        stateful_api.url + endpoint,
        json={"selection": "preview_review"},
        timeout=10,
    )
    assert invalid.status_code == 400
    params = {"selection": "needs_review", "dry_run": True}
    preview = stateful_api.post(endpoint, {**params, "reasons": ["garbled_text"]})
    assert preview["review_preview"]["pages"] == 0
    preview = stateful_api.post(endpoint, {**params, "reasons": ["footer_only"]})
    assert preview["review_preview"]["pages"] == 1
    assert preview["reprocessed"] == 0
    assert published()["generation"] == before["generation"]
    assert server.stats()["png_requests"] == 1
    server.whole_page_text = "Incorrect serial number AB99999999"
    result = stateful_api.post(
        endpoint, {"selection": "needs_review", "reasons": ["footer_only"]}
    )
    assert result["reprocessed"] == 1, result
    assert wait_until(
        lambda: published().get("generation", 0) > before["generation"], timeout_s=60
    ), published()
    assert published()["quality_counts"]["needs_review"] == 1
    assert server.stats()["png_requests"] == 2
    response = stateful_api.post(
        f"/tables/{table}/query",
        {
            "fields": ["text", "provenance"],
            "order_by": [{"field": "_hierarchy.position"}],
            "hierarchy": {
                "children": {
                    "parent": {"level": "source", "id": "pdf"},
                    "level": "unit",
                }
            },
            "limit": 1,
        },
    )
    unit = response["responses"][0]["hits"]["hits"][0]["_source"]
    assert unit["text"].strip() == "AB12345678"
    quality = unit["provenance"]["quality"]
    assert quality["status"] == "needs_review"
    assert quality["human_verified"] is False


@pytest.mark.usefixtures("_local_extraction_publication")
@pytest.mark.parametrize(
    ("retry_text", "preserved"),
    [("CONTROL 2 restored", True), ("CONTROL", False)],
    ids=["preserve-native-text", "lose-native-text"],
)
def test_managed_pdf_repair_only_reads_failed_page(
    stateful_api, pdf_ocr_e2e_server, retry_text, preserved
):
    server = pdf_ocr_e2e_server
    server.recovery_crop_text = "unused"
    server.truncating_widths = {202}
    table = f"pdf_managed_repair_{time.time_ns()}"
    artifact = _document_units_asset_enrichment()
    artifact["producer_json"]["config"]["ocr"] = {
        "mode": "always",
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base@" + "a" * 40,
            "api_url": server.reader_api_url,
        },
    }
    artifact["producer_json"] = json.dumps(artifact["producer_json"])
    artifact["name"] = DOCUMENT_UNITS_ARTIFACT
    index = {
        "type": "full_text",
        "field": "text",
        "sources": [{"artifact": DOCUMENT_UNITS_ARTIFACT}],
    }
    stateful_api.create_table(
        table,
        indexes={
            "primary_text": {**index, "enrichments": [artifact]},
            "other_text": index,
        },
    )
    data = base64.b64encode(_region_window_pdf(3)).decode()
    stateful_api.batch_write(
        table,
        inserts={
            "pdf": {
                "filename": "test.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64," + data,
                "version": "1",
            }
        },
        sync_level="write",
    )
    path = _document_artifact_path(table, "pdf", DOCUMENT_UNITS_ARTIFACT)
    repair = f"/tables/{table}/repair"

    def debt():
        result = stateful_api.post(f"{repair}/issues", {"target": "artifact"})
        return {issue["index_name"] for issue in result["issues"]}

    assert wait_until(
        lambda: debt() == {"primary_text", "other_text"}, timeout_s=60, interval_s=0.25
    )

    def published_failure():
        try:
            result = stateful_api.get(path)
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != 404:
                raise
            return None
        return result if result.get("ocr_failed_page_numbers") == [2] else None

    before = wait_until(published_failure, timeout_s=60, interval_s=0.25)
    assert before, server.stats()
    assert before["ocr_failed_page_numbers"] == [2]
    initial = server.stats()["png_requests"]
    assert initial == 3
    # Only page two can succeed on retry. Its native fallback reads
    # "CONTROL 2", so a replacement must preserve both tokens.
    server.truncating_widths = {201, 203}
    server.whole_page_text = retry_text
    job = stateful_api.post(
        f"{repair}/jobs",
        {
            "target": "artifact",
            "kind": "asset",
            "index": "primary_text",
            "limit": 1,
            "advance": False,
        },
    )
    advance = f"{repair}/jobs/{job['job_id']}/advance"
    finished = wait_until(
        lambda: stateful_api.post(advance, {}),
        ready_when=lambda job: (
            job is not None and job["phase"] not in ("queued", "running")
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert finished, server.stats()
    assert server.stats()["png_requests"] == initial + 1
    if not preserved:
        assert finished["phase"] == "completed_with_failures", finished
        assert {f["error_code"] for f in finished["remaining_failures"]} == {
            "OcrEvidenceRegression"
        }
        assert debt() == {"primary_text", "other_text"}
        retained = stateful_api.get(path)
        assert retained["generation"] == before["generation"]
        assert retained["ocr_failed_page_numbers"] == [2]
        return

    assert finished["phase"] == "succeeded", finished
    assert wait_until(lambda: not debt(), timeout_s=60, interval_s=0.25)
    after = stateful_api.get(path)
    assert after["generation"] == before["generation"] + 1
    assert after["reprocess"]["status"] == "published"
    assert after["reprocess"]["accepted_sequence"] > 0
    assert after["ocr_failed_page_numbers"] == []
    assert after["ocr_attempted_count"] == 3


@pytest.mark.parametrize(
    ("pages", "limit", "crop_text", "failed", "inline_image"),
    [
        (1, 5, "FOOTER", [1], False),
        (1, 5, "FOOTER", [], False),
        (2, None, "FIRST PAGE", [1], False),
        (2, 2, "FIRST PAGE", [], False),
        (2, 2, "FIRST", [1], False),
        (25, 5, "MATCH", [17], False),
        pytest.param(
            25,
            5,
            "MATCH",
            [17],
            True,
            marks=pytest.mark.skipif(
                sys.platform != "darwin", reason="CoreGraphics renderer"
            ),
        ),
    ],
)
def test_pdf_region_recovery_after_reader_truncation(
    stateful_api, pdf_ocr_e2e_server, pages, limit, crop_text, failed, inline_image
):
    server = pdf_ocr_e2e_server
    server.recovery_crop_text = crop_text
    if pages == 2 and crop_text == "FIRST PAGE" and limit == 2:
        server.recovery_model = "example/region-reader@" + "b" * 40
    source = server.pdf_url
    if pages in (1, 25):
        # Pages 9 and 17 correspond to original pages 84 and 92 in a 76–100 window.
        server.truncating_widths = {201} if pages == 1 else {209, 217}
        pdf = _region_window_pdf(
            pages, inline_image, labeled_plate=pages == 1 and not failed
        )
        source = "data:application/pdf;base64," + base64.b64encode(pdf).decode()
    table = f"pdf_region_recovery_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=1)
    artifact = _document_units_asset_enrichment()
    artifact["producer_json"]["config"]["ocr"] = {
        "mode": "always",
        "render": {"dpi": 150 if pages == 2 else 72},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "api_url": server.reader_api_url,
        },
    }
    if server.recovery_model:
        artifact["producer_json"]["config"]["ocr"]["recovery_model"] = (
            server.recovery_model
        )
    artifact["producer_json"] = json.dumps(artifact["producer_json"])
    if limit is not None:
        artifact["execution"] = {"max_ocr_recovery_regions": limit}
    stateful_api.put(
        f"{_table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT)}/enrichment", artifact
    )
    result = stateful_api.batch_write(
        table,
        inserts={
            "pdf": {
                "filename": "two-page.pdf",
                "mime_type": "application/pdf",
                "url": source,
            }
        },
        sync_level="write",
    )
    assert result["inserted"] == 1
    path = (
        f"{_document_artifact_path(table, 'pdf', DOCUMENT_UNITS_ARTIFACT)}?detail=raw"
    )

    def published():
        try:
            manifest = stateful_api.get(path)
        except requests.HTTPError:
            return None
        return manifest if manifest.get("unit_count") == pages else None

    manifest = wait_until(published, timeout_s=90.0, interval_s=0.25)
    assert manifest is not None, server.stats()
    assert manifest["ocr_failed_page_numbers"] == failed
    if server.recovery_model:
        observations = server.stats()["requests"]
        assert any(
            image.get("crop") for request in observations for image in request["images"]
        )
        for request in observations:
            for image in request["images"]:
                assert (request["model"] == server.recovery_model) == bool(
                    image.get("crop")
                )
    assert manifest["ocr_attempted_count"] == pages
    if pages == 25 or not failed:
        response = stateful_api.post(
            f"/tables/{table}/query",
            {
                "fields": ["provenance"],
                "hierarchy": {
                    "children": {
                        "parent": {"level": "source", "id": "pdf"},
                        "level": "unit",
                    }
                },
                "order_by": [{"field": "_hierarchy.position"}],
                "limit": 9 if pages == 25 else 2,
            },
        )
        units = [
            hit["_source"]["provenance"]
            for hit in response["responses"][0]["hits"]["hits"]
        ]
        recovered = units[8] if pages == 25 else units[0]
        assert recovered["method"] == "ocr_text_regions"
        assert recovered["ocr_render_policy"]["sampling"] == "pdf"
        assert recovered["ocr_rendered_bytes"] == (
            recovered["ocr_rendered_width"] * recovered["ocr_rendered_height"] * 4
        )
        regions = recovered["text_regions"]
        if pages == 1:
            # Both bands contain the same stamp. Publishing only one loses a
            # source occurrence even though the text strings are identical.
            assert [r["span"] for r in regions] == [[0, 6], [7, 13]]
        else:
            assert len(regions) == 1
        region = regions[0]
        assert region["span"] == [0, len(crop_text.encode())]
        x0, y0, x1, y1 = region["bbox"]
        left, bottom, right, top = recovered["page_bbox"]
        assert left <= x0 < x1 <= right and bottom <= y0 < y1 <= top
        if pages == 25:
            # The visible label begins at (20, 50) in PDF page coordinates.
            assert x0 <= 22 < x1 and y0 <= 52 < y1
            warning = recovered["extraction_warning"] or ""
            assert (
                "pdf_render_quality:compatibility_backend:" in warning
            ) == inline_image
        if pages > 1:
            ordinary = units[0] if pages == 25 else units[1]
            assert ordinary["ocr_render_policy"]["sampling"] == "auto"
    if pages == 2:
        assert manifest["ocr_selected_count"] == pages - len(failed)
    if failed:
        [detail] = json.loads(manifest["manifest_json"])["ocr_failure_details"]
        assert detail["page_number"] == failed[0]
        assert detail["error_code"] == "ReadOutputTruncated"
        if limit is None:
            assert "region_recovery=" not in detail["error_message"]
        elif pages == 1:
            assert (
                "region_recovery=insufficient_band_reference; region_calls=0"
                in detail["error_message"]
            )
        else:
            assert (
                "region_recovery=reference_mismatch; region_calls=1"
                in detail["error_message"]
            )
    images = [img for call in server.stats()["requests"] for img in call["images"]]
    assert sum(bool(img.get("crop")) for img in images) == (
        2
        if pages == 25 or (pages == 1 and not failed)
        else int(pages == 2 and limit is not None)
    )
    # The ordinary reader may isolate a truncated batch into singleton reads.
    assert len({img["sha256"] for img in images if not img.get("crop")}) == pages


def test_pdf_ocr_inline_url_paged_chunks_and_inline_jpeg_e2e(
    stateful_api, pdf_ocr_e2e_server
):
    """Raw inline/URL PDFs render every page, OCR, chunk, and index server-side."""

    table_name = f"document_pdf_ocr_{time.time_ns()}"
    asset_enrichment = _document_units_asset_enrichment()
    extraction_config = asset_enrichment["producer_json"]["config"]
    extraction_config["ocr"] = {
        "mode": "always",
        "render": {"dpi": 150, "max_pixels": 4_000_000, "max_dimension": 2048},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base",
            "api_url": pdf_ocr_e2e_server.reader_api_url,
        },
    }
    asset_enrichment["producer_json"] = json.dumps(asset_enrichment["producer_json"])
    created = stateful_api.create_table(table_name, num_shards=1)
    assert created.get("name") == table_name or created.get("table_name") == table_name
    assert (
        stateful_api.put(
            f"{_table_artifact_path(table_name, DOCUMENT_UNITS_ARTIFACT)}/enrichment",
            asset_enrichment,
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, DOCUMENT_UNITS_ARTIFACT, "asset"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )

    assert (
        stateful_api.put(
            f"{_table_artifact_path(table_name, 'document_chunks_v1')}/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": DOCUMENT_UNITS_ARTIFACT,
                "field": "text",
                "chunk_size": 256,
                "chunk_overlap": 0,
                "full_text_index": True,
            },
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, "document_chunks_v1", "chunk"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )

    zig_root = Path(__file__).resolve().parents[2]
    pdf_bytes = (zig_root / "lib/pdf/testdata/two_page_text_fixture.pdf").read_bytes()
    scanned_table_pdf = (
        zig_root / "lib/pdf/testdata/scanned_table_fixture.pdf"
    ).read_bytes()
    jpeg_bytes = (zig_root / "testdata/image/jpeg/baseline/white-2x1.jpg").read_bytes()
    inline_pdf = "data:application/pdf;base64," + base64.b64encode(pdf_bytes).decode(
        "ascii"
    )
    inline_jpeg = "data:image/jpeg;base64," + base64.b64encode(jpeg_bytes).decode(
        "ascii"
    )
    inline_scanned_table = "data:application/pdf;base64," + base64.b64encode(
        scanned_table_pdf
    ).decode("ascii")
    docs = {
        "pdf-inline": {
            "filename": "inline-two-page.pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": inline_pdf,
        },
        "pdf-url": {
            "filename": "url-two-page.pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": pdf_ocr_e2e_server.pdf_url,
        },
        "pdf-scanned-table": {
            "filename": "officeqa-scanned-table.pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": inline_scanned_table,
        },
        "jpeg-inline": {
            "filename": "inline-caption.jpg",
            "mime_type": "image/jpeg",
            "version": "1",
            "url": inline_jpeg,
        },
    }
    batch = stateful_api.batch_write(
        table_name,
        inserts=docs,
        sync_level="full_index",
    )
    assert batch["inserted"] == len(docs)

    manifests: dict[str, dict] = {}
    for doc_key in docs:
        manifest = wait_until(
            lambda doc_key=doc_key: (
                current
                if (
                    (current := _manifest_ready(stateful_api, table_name, doc_key))
                    is not None
                    and current.get("ocr_failed_count", 0) == 0
                    and current.get("chunk_count", 0)
                    >= (
                        4
                        if doc_key in {"pdf-inline", "pdf-url"}
                        else 2
                        if doc_key == "pdf-scanned-table"
                        else 1
                    )
                )
                else None
            ),
            timeout_s=90.0,
            interval_s=0.5,
        )
        debug_manifest = _manifest_ready(stateful_api, table_name, doc_key)
        reader_stats = pdf_ocr_e2e_server.stats()
        table_enrichments = stateful_api.get_table(table_name).get(
            "artifact_enrichments", []
        )
        configured_asset = next(
            (
                enrichment
                for enrichment in table_enrichments
                if enrichment.get("name") == DOCUMENT_UNITS_ARTIFACT
            ),
            {},
        )
        debug = {
            "document": doc_key,
            "unit_count": (debug_manifest or {}).get("unit_count"),
            "chunk_count": (debug_manifest or {}).get("chunk_count"),
            "ocr_attempted_count": (debug_manifest or {}).get("ocr_attempted_count"),
            "ocr_selected_count": (debug_manifest or {}).get("ocr_selected_count"),
            "ocr_failed_count": (debug_manifest or {}).get("ocr_failed_count"),
            "failed_pages": (debug_manifest or {}).get("ocr_failed_page_numbers"),
            "reader_png_requests": reader_stats["png_requests"],
            "reader_jpeg_requests": reader_stats["jpeg_requests"],
            "producer_json": configured_asset.get("producer_json"),
        }
        assert manifest is not None, json.dumps(debug, sort_keys=True)
        manifests[doc_key] = manifest

    for doc_key in ("pdf-inline", "pdf-url"):
        manifest = manifests[doc_key]
        assert manifest["content_type"] == "application/pdf"
        assert manifest["route_type"] == "pdf"
        assert manifest["unit_count"] == 2
        assert manifest["ocr_attempted_count"] == 2
        assert manifest["ocr_selected_count"] == 2
        assert manifest["ocr_retained_embedded_count"] == 0
        assert manifest["ocr_failed_count"] == 0
        assert manifest["ocr_failed_page_numbers"] == []
        assert manifest["chunk_count"] >= 4
    assert manifests["pdf-inline"]["source_url"].startswith("data:application/pdf")
    assert manifests["pdf-url"]["source_url"] == pdf_ocr_e2e_server.pdf_url

    scanned_manifest = manifests["pdf-scanned-table"]
    assert scanned_manifest["content_type"] == "application/pdf"
    assert scanned_manifest["route_type"] == "pdf"
    assert scanned_manifest["unit_count"] == 1
    assert scanned_manifest["ocr_attempted_count"] == 1
    assert scanned_manifest["ocr_selected_count"] == 1
    assert scanned_manifest["ocr_failed_count"] == 0
    assert scanned_manifest["chunk_count"] >= 2

    jpeg_manifest = manifests["jpeg-inline"]
    assert jpeg_manifest["content_type"] == "image/jpeg"
    assert jpeg_manifest["route_type"] == "image"
    assert jpeg_manifest["unit_count"] == 1
    assert jpeg_manifest["ocr_attempted_count"] == 1
    assert jpeg_manifest["ocr_selected_count"] == 1
    assert jpeg_manifest["ocr_failed_count"] == 0

    for term, expected_ids in (
        ("alpha ledger", {"pdf-inline", "pdf-url"}),
        ("beta invoice", {"pdf-inline", "pdf-url"}),
        ("OfficeQA scanned table", {"pdf-scanned-table"}),
        ("Inline JPEG caption", {"jpeg-inline"}),
    ):
        result = wait_until(
            lambda term=term, expected_ids=expected_ids: (
                response
                if expected_ids.issubset(
                    set(
                        _query_hit_ids(
                            response := stateful_api.query_table(
                                table_name,
                                {
                                    "full_text_search": {
                                        "field": "text",
                                        "match": term,
                                    },
                                    "limit": 10,
                                },
                            )
                        )
                    )
                )
                else None
            ),
            timeout_s=60.0,
            interval_s=0.5,
        )
        assert result is not None, {"term": term, "manifests": manifests}

    reader_stats = pdf_ocr_e2e_server.stats()
    assert reader_stats["unique_pngs"] == 3, reader_stats
    assert reader_stats["png_requests"] >= 5, reader_stats
    assert reader_stats["jpeg_requests"] >= 1, reader_stats
    requests = reader_stats["requests"]
    png_requests = [
        request
        for request in requests
        if any(image["kind"] == "png" for image in request["images"])
    ]
    assert png_requests
    assert any(
        sum(image["kind"] == "png" for image in request["images"]) > 1
        for request in png_requests
    ), reader_stats
    # A local reader runs its own OCR task, so extraction sends no prompt.
    assert all(request["prompt"] == "" for request in png_requests)
    assert all(
        "Render tables as Markdown" not in request["prompt"] for request in png_requests
    )
    png_hashes = {
        image["sha256"]
        for request in requests
        for image in request["images"]
        if image["kind"] == "png"
    }
    assert len(png_hashes) == 3


def test_pdf_auto_ocr_only_renders_pages_without_usable_embedded_text_e2e(
    stateful_api, pdf_ocr_e2e_server
):
    """Auto OCR keeps Form-XObject text and renders only the scanned page."""

    table_name = f"document_pdf_auto_ocr_{time.time_ns()}"
    asset_enrichment = _document_units_asset_enrichment()
    extraction_config = asset_enrichment["producer_json"]["config"]
    extraction_config["ocr"] = {
        "mode": "auto",
        "render": {"dpi": 150, "max_pixels": 4_000_000, "max_dimension": 2048},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base",
            "api_url": pdf_ocr_e2e_server.reader_api_url,
        },
    }
    asset_enrichment["producer_json"] = json.dumps(asset_enrichment["producer_json"])
    created = stateful_api.create_table(table_name, num_shards=1)
    assert created.get("name") == table_name or created.get("table_name") == table_name
    assert (
        stateful_api.put(
            f"{_table_artifact_path(table_name, DOCUMENT_UNITS_ARTIFACT)}/enrichment",
            asset_enrichment,
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, DOCUMENT_UNITS_ARTIFACT, "asset"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )
    assert (
        stateful_api.put(
            f"{_table_artifact_path(table_name, 'document_chunks_v1')}/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": DOCUMENT_UNITS_ARTIFACT,
                "field": "text",
                "chunk_size": 256,
                "chunk_overlap": 0,
                "full_text_index": True,
            },
        )
        == {}
    )

    zig_root = Path(__file__).resolve().parents[2]
    scanned_table_pdf = (
        zig_root / "lib/pdf/testdata/scanned_table_fixture.pdf"
    ).read_bytes()
    inline_scanned_table = "data:application/pdf;base64," + base64.b64encode(
        scanned_table_pdf
    ).decode("ascii")
    docs = {
        "form-text-url": {
            "filename": "form-xobject-text.pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": pdf_ocr_e2e_server.form_pdf_url,
        },
        "scanned-table-inline": {
            "filename": "scanned-table.pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": inline_scanned_table,
        },
    }
    batch = stateful_api.batch_write(
        table_name,
        inserts=docs,
        sync_level="full_index",
    )
    assert batch["inserted"] == len(docs)

    manifests: dict[str, dict] = {}
    for doc_key in docs:
        manifest = wait_until(
            lambda doc_key=doc_key: (
                current
                if (
                    (current := _manifest_ready(stateful_api, table_name, doc_key))
                    is not None
                    and current.get("chunk_count", 0) >= 1
                )
                else None
            ),
            timeout_s=90.0,
            interval_s=0.5,
        )
        assert manifest is not None, {
            "document": doc_key,
            "manifest": _manifest_ready(stateful_api, table_name, doc_key),
            "reader": pdf_ocr_e2e_server.stats(),
        }
        manifests[doc_key] = manifest

    embedded = manifests["form-text-url"]
    assert embedded["source_url"] == pdf_ocr_e2e_server.form_pdf_url
    assert embedded["unit_count"] == 1
    assert embedded["ocr_attempted_count"] == 0
    assert embedded["ocr_selected_count"] == 0
    assert embedded["ocr_failed_count"] == 0

    scanned = manifests["scanned-table-inline"]
    assert scanned["unit_count"] == 1
    assert scanned["ocr_attempted_count"] == 1
    assert scanned["ocr_selected_count"] == 1
    assert scanned["ocr_failed_count"] == 0

    for term, expected_id in (
        ("CONSOLIDATED FINANCIAL HIGHLIGHTS", "form-text-url"),
        ("OfficeQA scanned table", "scanned-table-inline"),
    ):
        result = wait_until(
            lambda term=term, expected_id=expected_id: (
                response
                if expected_id
                in _query_hit_ids(
                    response := stateful_api.query_table(
                        table_name,
                        {
                            "full_text_search": {"field": "text", "match": term},
                            "limit": 10,
                        },
                    )
                )
                else None
            ),
            timeout_s=60.0,
            interval_s=0.5,
        )
        assert result is not None, {"term": term, "manifests": manifests}

    reader_stats = pdf_ocr_e2e_server.stats()
    assert reader_stats["png_requests"] == 1, reader_stats
    assert reader_stats["jpeg_requests"] == 0, reader_stats


# The distributed case exercises the replicated chunk producer in
# test_distributed_query_finalization instead of waiting for a PDF worker.
@pytest.mark.usefixtures("_local_extraction_publication")
@pytest.mark.parametrize("migrate", [False, True], ids=["fresh", "schema-rebuild"])
def test_selected_artifact_field_logical_queries_find_published_pdf_pages(
    stateful_api, migrate
):
    table = f"selected_page_values_{time.time_ns()}"
    path = f"/tables/{table}"

    def schema(substring):
        mapping = {
            "type": "string",
            "x-antfly-types": ["text", "substring", "keyword"]
            if substring
            else ["text", "keyword"],
        }
        return {
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "properties": {"text": mapping, "unit_id": mapping},
                    }
                }
            },
        }

    stateful_api.post(path, {"num_shards": 1, "schema": schema(not migrate)})
    producer = _document_units_asset_enrichment()
    producer["producer_json"] = json.dumps(producer["producer_json"])
    stateful_api.put(
        f"{_table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT)}/enrichment", producer
    )
    stateful_api.post(
        f"{path}/indexes/pages",
        {
            "type": "full_text",
            "sources": [{"artifact": DOCUMENT_UNITS_ARTIFACT, "field": "text"}],
        },
    )
    pdf = (
        Path(__file__).resolve().parents[2]
        / "lib/pdf/testdata/two_page_text_fixture.pdf"
    ).read_bytes()
    stateful_api.batch_write(
        table,
        inserts={
            "parent": {
                "filename": "two.pdf",
                "mime_type": "application/pdf",
                "version": "1",
                "url": "data:application/pdf;base64," + base64.b64encode(pdf).decode(),
            }
        },
        sync_level="full_index",
    )

    def query(predicate, allow_scan=False):
        return stateful_api.post(
            f"{path}/query",
            {
                "full_text_index": "pages",
                "full_text_search": predicate,
                "execution": {"value_verification": {"allow_scan": allow_scan}},
                "hierarchy": {"ancestors": {"source": {"fields": ["filename"]}}},
                "fields": ["unit_id", "text"],
                "limit": 4,
            },
        )["responses"][0]

    def pages(predicate, allow_scan=False):
        response = query(predicate, allow_scan)
        assert response["status"] == 200, response
        return {hit["_source"]["unit_id"] for hit in response["hits"]["hits"]}

    assert wait_until(
        lambda: len(pages({"match": "PAGE", "field": "text"})) == 2, timeout_s=30
    )
    if migrate:
        generation = _published_manifest(stateful_api, table, "parent")["generation"]
        before = query({"match": "PAGE", "field": "text"})
        original = sorted(
            (h["_id"], h["_source"]["text"]) for h in before["hits"]["hits"]
        )
        current = stateful_api.get(path)["schema"]["version"]
        response = requests.put(
            stateful_api.url + path + "/schema",
            json=schema(True),
            headers={"If-Match": f'"schema-{current}"'},
            timeout=60,
        )
        response.raise_for_status()

        def rebuilt():
            status = stateful_api.get(path + "/indexes/pages")["status"]["readiness"]
            return status["complete"] and status["queryable"]

        assert wait_until(rebuilt, timeout_s=90), stateful_api.get(
            path + "/indexes/pages"
        )["status"]
        assert (
            _published_manifest(stateful_api, table, "parent")["generation"]
            == generation
        )
        after = query({"match": "PAGE", "field": "text"})
        assert (
            sorted((h["_id"], h["_source"]["text"]) for h in after["hits"]["hits"])
            == original
        )

    parent = stateful_api.post(
        path + "/query",
        {
            "query": {"match_all": {}},
            "fields": ["filename"],
            "limit": 1,
            "order_by": [{"field": "_id"}],
        },
    )["responses"][0]
    snapshot = parent["remote_snapshot"]

    def members(hint=None, predicate=None):
        children = {
            "parent": {"level": "source", "id": "parent"},
            "level": "member",
            "artifact": DOCUMENT_UNITS_ARTIFACT,
        }
        if hint:
            children["literal_hint"] = {
                "index": "pages",
                "field": "text",
                "contains": hint,
            }
        body = {
            "hierarchy": {"children": children},
            "fields": ["unit_id", "text"],
            "order_by": [{"field": "_hierarchy.position"}],
            "limit": 1,
            "remote_snapshot": snapshot,
        }
        if predicate:
            body["filter_query"] = predicate
        out = []
        for _ in range(4):
            page = stateful_api.post(path + "/query", body)["responses"][0]
            assert page["status"] == 200 and page["remote_snapshot"] == snapshot, page
            hits = page["hits"]["hits"]
            if not hits:
                return out
            out.append(hits[0]["_source"])
            body["search_after"] = hits[0]["_sort"]
        pytest.fail("member pagination did not terminate")

    canonical = members()
    assert len(canonical) == 2
    for literal in ["IRS", "SECOND", "PAGE", "MISSING", "first"]:
        candidates = members(literal)
        assert [h for h in candidates if literal in h["text"]] == [
            h for h in canonical if literal in h["text"]
        ]
    assert members("MISSING") == []
    # Filters qualify the parent. A matching parent must retain both pages
    # on the same cursor, even when the literal hint also restricts members.
    visible = {"equals": "two.pdf", "field": "filename"}
    hidden = {"equals": "other.pdf", "field": "filename"}
    assert members(predicate=visible) == canonical
    assert members(predicate=hidden) == []
    assert members("PAGE", visible) == members("PAGE")
    assert members("PAGE", hidden) == []
    assert (
        members(predicate={"equals": canonical[0]["unit_id"], "field": "unit_id"}) == []
    )
    assert members("PAGE", {"equals": "hidden", "field": "source_id"}) == []
    for predicate in [
        {"contains": "IRS", "field": "text"},
        {"matches": "IRS.*PAGE", "field": "text"},
    ]:
        assert pages(predicate) == {"page:000001"}
    first = query({"match": "FIRST", "field": "text"})["hits"]["hits"][0]["_source"]
    assert pages({"equals": first["text"], "field": "text"}) == {"page:000001"}
    assert pages({"contains": "MISSING", "field": "text"}) == set()
    # The retained artifact contains unit_id, but only text was projected.
    # Even with a substring declaration on unit_id, it needs verification.
    with pytest.raises(requests.HTTPError, match="value_verification_requires_scan"):
        query({"contains": "000002", "field": "unit_id"})
    assert pages({"contains": "000002", "field": "unit_id"}, allow_scan=True) == {
        "page:000002"
    }


def test_artifact_full_text_chunks_remain_with_parents_across_three_shards(
    stateful_api,
):
    """Parent range routing, not the shared ``af1:chunk`` display prefix, owns chunks."""

    table_name = f"artifact_full_text_three_shards_{time.time_ns()}"
    created = stateful_api.create_table(
        table_name,
        num_shards=3,
    )
    assert created.get("name") == table_name or created.get("table_name") == table_name
    _provision_artifact_full_text(stateful_api, table_name, chunk_size=16)

    # Three-shard tables start with lexical ranges. These parent keys
    # deliberately land below, between, and above the two initial boundaries.
    # Their generated artifact keys must stay in the selected parent group.
    parent_markers = {
        "0/parent-left": "leftartifactmarker",
        "8/parent-middle": "middleartifactmarker",
        "z/parent-right": "rightartifactmarker",
    }
    inserts = {}
    for parent_key, marker in parent_markers.items():
        source = ((marker + " common ") * 96).encode()
        inserts[parent_key] = {
            "filename": f"{marker}.txt",
            "mime_type": "text/plain",
            "version": "1",
            "url": "data:text/plain;base64," + base64.b64encode(source).decode(),
        }

    written = stateful_api.batch_write(
        table_name,
        inserts=inserts,
        sync_level="full_index",
    )
    assert written["inserted"] == len(inserts)

    manifests = {}
    for parent_key in parent_markers:
        manifest = wait_until(
            lambda parent_key=parent_key: (
                current
                if (
                    (current := _manifest_ready(stateful_api, table_name, parent_key))
                    is not None
                    and current.get("chunk_count", 0) > 1
                )
                else None
            ),
            timeout_s=90.0,
            interval_s=0.5,
        )
        assert manifest is not None
        assert manifest["child_ranges"]
        assert all(
            child_range.get("placement") == "parent"
            for child_range in manifest["child_ranges"]
        )
        manifests[parent_key] = manifest

    def distributed_index_status() -> dict | None:
        detail = stateful_api.get_index(table_name, DEFAULT_FULL_TEXT_INDEX)
        shards = detail.get("shard_status", {})
        counts = [int(status.get("total_indexed", 0)) for status in shards.values()]
        if len(counts) != 3 or not all(count > 0 for count in counts):
            return None
        return detail

    detail = wait_until(
        distributed_index_status,
        timeout_s=90.0,
        interval_s=0.5,
    )
    assert detail is not None, json.dumps(
        stateful_api.get_index(table_name, DEFAULT_FULL_TEXT_INDEX),
        indent=2,
        sort_keys=True,
    )

    result = stateful_api.query_table(
        table_name,
        {
            "full_text_search": {"field": "text", "match": "common"},
            "limit": 10,
        },
    )
    assert set(parent_markers).issubset(_query_hit_ids(result)), {
        "manifests": manifests,
        "result": result,
    }


@pytest.mark.slow
@pytest.mark.scale
def test_artifact_full_text_scale_exceeds_one_million_chunks_on_three_shards(
    stateful_api,
):
    """Opt-in live qualification for the artifact-specific merge/backpressure path."""

    if os.environ.get("ANTFLY_ARTIFACT_FULL_TEXT_SCALE") != "1":
        pytest.skip("set ANTFLY_ARTIFACT_FULL_TEXT_SCALE=1 to run the >1M chunk gate")

    target_chunks = 1_000_001
    table_name = f"artifact_full_text_scale_{time.time_ns()}"
    created = stateful_api.create_table(
        table_name,
        num_shards=3,
    )
    assert created.get("name") == table_name or created.get("table_name") == table_name
    _provision_artifact_full_text(stateful_api, table_name, chunk_size=8)

    # Keep each source close to the reported PG-19 reproduction's ~829 chunks
    # per book. Giant inline sources are not representative: the source field
    # remains part of each derived indexing input until segment publication.
    source = ("artifactscaletoken " * 340).encode()
    source_url = "data:text/plain;base64," + base64.b64encode(source).decode()
    lane_prefixes = ("0/", "8/", "z/")
    hot_shard_floor = 750_000
    generated_chunks = 0
    parent_number = 0
    sample_manifests: dict[str, dict] = {}

    # Keep source requests bounded and wait for each batch's generated chunks,
    # matching the live PG-19 reproduction instead of measuring accepted rows.
    # Five of every six parents deliberately share one range, so this gate
    # crosses the old ~746k per-shard ceiling while still exercising all three
    # shards. Submit one source at a time so merge backpressure throttles the
    # producer instead of accumulating a multi-thousand-chunk HTTP burst.
    while generated_chunks < target_chunks:
        batch_slot = parent_number % 6
        cycle = parent_number // 6
        prefix = lane_prefixes[0] if batch_slot < 5 else lane_prefixes[1 + cycle % 2]
        parent_key = f"{prefix}scale-{parent_number:08d}"

        def ready_parent(parent_key=parent_key) -> dict | None:
            manifest = _manifest_ready(stateful_api, table_name, parent_key)
            if manifest is None or manifest.get("chunk_count", 0) == 0:
                return None
            return manifest

        manifest = None
        for attempt in range(3):
            try:
                inserted = stateful_api.batch_write_with_timeout(
                    table_name,
                    inserts={
                        parent_key: {
                            "filename": f"scale-{parent_number:08d}.txt",
                            "mime_type": "text/plain",
                            "version": "1",
                            "url": source_url,
                        }
                    },
                    sync_level="write",
                    timeout_s=300.0,
                )
                assert inserted["inserted"] == 1
                break
            except requests.RequestException:
                # The write may commit before a busy shard can return its HTTP
                # response. Confirm the deterministic parent before retrying;
                # a dead or permanently stalled server still exhausts this
                # strict attempt bound and fails the qualification.
                manifest = wait_until(
                    ready_parent,
                    timeout_s=30.0,
                    interval_s=1.0,
                )
                if manifest is not None:
                    break
                if attempt == 2:
                    raise

        if manifest is None:
            manifest = wait_until(
                ready_parent,
                timeout_s=300.0,
                interval_s=1.0,
            )
        assert manifest is not None
        generated_chunks += manifest["chunk_count"]
        sample_manifests.setdefault(prefix, manifest)
        parent_number += 1

    assert generated_chunks >= target_chunks
    assert set(sample_manifests) == set(lane_prefixes)
    assert all(
        child_range.get("placement") == "parent"
        for manifest in sample_manifests.values()
        for child_range in manifest["child_ranges"]
    )

    def million_chunks_visible_on_every_shard() -> dict | None:
        detail = stateful_api.get_index(table_name, DEFAULT_FULL_TEXT_INDEX)
        shards = detail.get("shard_status", {})
        counts = [int(status.get("total_indexed", 0)) for status in shards.values()]
        if len(counts) != 3 or not all(count > 0 for count in counts):
            return None
        if sum(counts) < target_chunks:
            return None
        if max(counts) < hot_shard_floor:
            return None
        return detail

    detail = wait_until(
        million_chunks_visible_on_every_shard,
        timeout_s=600.0,
        interval_s=2.0,
    )
    assert detail is not None, json.dumps(
        stateful_api.get_index(table_name, DEFAULT_FULL_TEXT_INDEX),
        indent=2,
        sort_keys=True,
    )


def test_artifact_backed_embedding_table_provisions_atomically(
    stateful_api, openai_embedder
):
    """Cross-index artifact dependencies must be valid during create-table."""

    table_name = f"artifact_backed_embedding_create_{time.time_ns()}"
    created = stateful_api.post(
        f"/tables/{table_name}",
        {
            "num_shards": 1,
            "indexes": {
                "document_units": _document_units_index_config(),
                "document_text": {
                    "type": "full_text",
                    "field": "text",
                    "artifact_name": "document_chunks_v1",
                    "enrichments": [
                        {
                            "name": "document_units_v1",
                            "kind": "asset",
                            "field": "url",
                            "content_type": "application/json",
                            "producer_json": json.dumps(
                                _document_units_index_config()["artifact"][
                                    "producer_json"
                                ],
                                separators=(",", ":"),
                            ),
                        },
                        {
                            "name": "document_chunks_v1",
                            "kind": "chunk",
                            "field": "text",
                            "source_artifact_name": "document_units_v1",
                            "chunk_size": 256,
                            "chunk_overlap": 0,
                            "full_text_index": True,
                        },
                    ],
                },
                "document_vectors": {
                    "type": "embeddings",
                    "field": "embedding",
                    "dimension": 3,
                    "distance_metric": "cosine",
                    "embedding_name": "document_chunk_dense_v1",
                    "source_artifact_name": "document_chunks_v1",
                    "embedder": {
                        "provider": "openai",
                        "model": "text-embedding-3-small",
                        "url": openai_embedder,
                        "dimensions": 3,
                    },
                    "enrichments": [
                        {
                            "name": "document_chunk_dense_v1",
                            "kind": "embedding",
                            "field": "text",
                            "source_artifact_name": "document_chunks_v1",
                            "expected_dims": 3,
                        }
                    ],
                },
            },
        },
    )
    assert created.get("name") == table_name or created.get("table_name") == table_name

    assert (
        stateful_api.get_index(table_name, "document_text")["config"]["type"]
        == "full_text"
    )
    assert (
        stateful_api.get_index(table_name, "document_vectors")["config"]["type"]
        == "embeddings"
    )
    table_status = stateful_api.get_table(table_name)
    assert all(
        isinstance(enrichment, dict)
        for index_name in ("document_text", "document_vectors")
        for enrichment in table_status["indexes"][index_name]["enrichments"]
    )

    doc_key = "atomic-doc-a"
    second_doc_key = "atomic-doc-b"
    first_merged = stateful_api.linear_merge(
        table_name,
        records={
            doc_key: {
                "filename": "atomic.txt",
                "mime_type": "text/plain",
                "version": "1",
                "url": "data:text/plain;base64,YXRvbWljIHF1YWxpZmljYXRpb24gZ2FtbWE=",
            }
        },
        sync_level="full_index",
    )
    assert first_merged["upserted"] == 1
    merged = stateful_api.linear_merge(
        table_name,
        records={
            second_doc_key: {
                "filename": "secondary.txt",
                "mime_type": "text/plain",
                "version": "1",
                "url": "data:text/plain;base64,c2Vjb25kYXJ5IGNvdmVyYWdlIGRlbHRh",
            },
        },
        last_merged_id=first_merged["next_cursor"],
        sync_level="full_index",
    )
    assert merged["upserted"] == 1
    assert (
        wait_until(
            lambda: _manifest_ready(stateful_api, table_name, doc_key),
            timeout_s=60.0,
            interval_s=0.5,
        )
        is not None
    )
    assert (
        wait_until(
            lambda: _manifest_ready(stateful_api, table_name, second_doc_key),
            timeout_s=60.0,
            interval_s=0.5,
        )
        is not None
    )
    assert (
        wait_until(
            lambda: (
                response
                if doc_key
                in _query_hit_ids(
                    response := stateful_api.query_table(
                        table_name,
                        {
                            "full_text_search": {
                                "field": "text",
                                "match": "qualification",
                            },
                            "limit": 5,
                        },
                    )
                )
                else None
            ),
            timeout_s=60.0,
            interval_s=0.5,
        )
        is not None
    )

    def ready_embedding_status():
        current = stateful_api.get_index(table_name, "document_vectors")
        status = current.get("status", {})
        index_coverage = status.get("coverage", {})
        enrichment_runtime = status.get("enrichment_runtime", {})
        if (
            index_coverage.get("source_total") == 2
            and index_coverage.get("produced") == 2
            and index_coverage.get("covered") == 2
            and index_coverage.get("observation_complete") is True
            and index_coverage.get("complete") is True
            and index_coverage.get("healthy") is True
            and enrichment_runtime.get("enabled") is True
            and enrichment_runtime.get("worker_started") is True
            and enrichment_runtime.get("embed_batches_completed", 0) > 0
        ):
            return current
        return None

    coverage = wait_until(
        ready_embedding_status,
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert coverage is not None, json.dumps(
        stateful_api.get_index(table_name, "document_vectors"), sort_keys=True
    )
    enrichment_runtime = coverage["status"]["enrichment_runtime"]
    assert enrichment_runtime["enabled"] is True
    assert enrichment_runtime["worker_started"] is True
    assert enrichment_runtime.get("embed_batches_completed", 0) > 0

    # Match paged public /merge clients: close the final key range with an
    # empty full-index merge before the process restart. This used to leave a
    # persisted live-writer report whose derived counts survived restart while
    # its primary source denominator collapsed to zero.
    cleanup = stateful_api.linear_merge(
        table_name,
        records={},
        last_merged_id=merged["next_cursor"],
        sync_level="full_index",
    )
    assert cleanup["upserted"] == 0
    assert cleanup["deleted"] == 0
    assert (
        wait_until(
            lambda: (
                response
                if doc_key
                in _query_hit_ids(
                    response := stateful_api.query_table(
                        table_name,
                        {
                            "semantic_search": "atomic qualification",
                            "indexes": ["document_vectors"],
                            "limit": 5,
                        },
                    )
                )
                else None
            ),
            timeout_s=120.0,
            interval_s=1.0,
        )
        is not None
    )

    # Runtime-group coverage is propagated through persisted status reports;
    # restarting must not collapse the exact primary-document count to zero.
    stateful_api.restart_server()
    coverage_after_restart = wait_until(
        lambda: (
            status
            if (
                (status := stateful_api.get_index(table_name, "document_vectors"))
                .get("status", {})
                .get("coverage", {})
                .get("source_total")
                == 2
                and status["status"]["coverage"].get("produced") == 2
                and status["status"]["coverage"].get("covered") == 2
                and status["status"]["coverage"].get("observation_complete") is True
                and status["status"]["coverage"].get("complete") is True
                and status["status"]["coverage"].get("healthy") is True
            )
            else None
        ),
        timeout_s=90.0,
        interval_s=1.0,
    )
    assert coverage_after_restart is not None, json.dumps(
        stateful_api.get_index(table_name, "document_vectors"), sort_keys=True
    )


@pytest.mark.fresh_antfly_process
def test_artifact_index_migration_keeps_serving_and_isolates_replay(stateful_api):
    """Exercise a populated table through both new consumers and an alias rollback."""
    api = stateful_api
    if not api.supports_restart:
        pytest.skip("requires an owned restartable server")
    table = f"artifact_migration_{time.time_ns()}"
    alias = f"/tables/{table}/index-aliases/document_search"
    old, pages, new = "document_text", "document_units_text_v3", "document_text_v3"
    sibling = "document_units_captions_v1"
    api.create_table(table, num_shards=1)

    def stage(name, config):
        api.put(_table_artifact_path(table, name) + "/enrichment", config)
        assert wait_until(
            lambda: _table_has_artifact_enrichment(api, table, name, config["kind"]),
            timeout_s=30,
            interval_s=0.1,
        )

    def attach(index, artifact):
        api.create_index(
            table,
            index,
            {"type": "full_text", "field": "text", "sources": [{"artifact": artifact}]},
        )

    def bind(index, key, expected=None):
        body = {"index": index, "idempotency_key": key, "require": "complete"}
        if expected:
            body["expected_index"] = expected
        assert api.put(alias, body)["index"] == index
        assert api.get(alias)["index"] == index

    def search(index="document_search", term="migrationcanary", limit=5):
        return _query_hit_ids(
            api.query_table(
                table,
                {
                    "full_text_index": index,
                    "full_text_search": {"field": "text", "match": term},
                    "limit": limit,
                },
            )
        )

    def ready(index):
        status = api.get_index(table, index)["status"]
        return status["readiness"].get("complete") and status.get("doc_count", 0) > 0

    def document(text):
        return {
            "url": "data:text/plain;base64," + base64.b64encode(text.encode()).decode(),
            "filename": "sample.txt",
            "mime_type": "text/plain",
            "version": "1",
        }

    units = _document_units_asset_enrichment()
    units["producer_json"] = json.dumps(units["producer_json"])
    chunk = {
        "kind": "chunk",
        "source_artifact_name": DOCUMENT_UNITS_ARTIFACT,
        "field": "text",
        "chunk_size": 256,
        "full_text_index": True,
    }
    stage(DOCUMENT_UNITS_ARTIFACT, units)
    stage("document_chunks_v1", chunk)
    attach(old, "document_chunks_v1")
    docs = {f"row{i}": document(f"word {i}") for i in range(129)}
    docs["original"] = document("migrationcanary")
    api.batch_write(table, inserts=docs, sync_level="full_index")
    assert wait_until(lambda: ready(old), timeout_s=60, interval_s=0.25)
    bind(old, "initial")
    assert search() == ["original"]
    baseline = _manifest_ready(api, table, "original")
    assert baseline
    stage(sibling, units)
    stage("document_units_v3", units)
    # Producer registration is not atomic. This write already has a page
    # when the new chunk producer arrives and must still be searchable.
    api.batch_write(
        table, inserts={"pilot": document("pilotcanary")}, sync_level="full_index"
    )
    stage("document_chunks_v3", {**chunk, "source_artifact_name": "document_units_v3"})
    attach(pages, "document_units_v3")
    assert search() == ["original"]
    attach(new, "document_chunks_v3")
    assert search() == ["original"]
    api.batch_write(
        table, inserts={"late": document("concurrentcanary")}, sync_level="write"
    )
    api.restart_server()

    def migrated():
        assert search() == ["original"]
        return ready(pages) and ready(new) and ready(old)

    assert wait_until(migrated, timeout_s=90, interval_s=0.25)
    assert (
        _published_manifest(api, table, "original")["generation"]
        == baseline["generation"]
    )
    # The historical document must not acquire an unrelated extraction.
    # The concurrent source write must still receive the full producer plan.
    for key, expected in (("original", 404), ("late", 200)):
        response = api._request("GET", _document_artifact_path(table, key, sibling))
        assert response.status_code == expected, response.text[:500]
    # One pre-admission chunk can be missing even with complete producer
    # receipts and a clean replay cursor. Check every source before cutover.
    for index in (old, pages, new):
        assert search(index) == ["original"]
        assert search(index, "pilotcanary") == ["pilot"]
        assert search(index, "concurrentcanary") == ["late"]
        assert set(search(index, "word", len(docs))) == set(docs) - {"original"}
    bind(new, "promote", old)
    assert search() == ["original"]
    assert search(term="concurrentcanary") == ["late"]
    api.restart_server()
    assert api.get(alias)["index"] == new
    assert search() == ["original"]
    assert search(term="pilotcanary") == ["pilot"]
    bind(old, "rollback", new)
    assert search() == ["original"]
    assert search(term="concurrentcanary") == ["late"]


def test_adding_artifact_embedding_index_preserves_populated_full_text_across_restarts(
    stateful_api, openai_embedder
):
    """A vector backfill must not publish chunk deletes to a sibling text index."""

    table_name = f"artifact_embedding_add_preserves_text_{time.time_ns()}"
    doc_key = "existing-artifact-document"
    canary = "artifactcollapsecanary"

    stateful_api.create_table(table_name, num_shards=1)
    stateful_api.create_index(
        table_name,
        "document_text",
        {
            "name": "document_text",
            "type": "full_text",
            "field": "text",
            "artifact_name": "document_chunks_v1",
            "enrichments": [
                {
                    "name": DOCUMENT_UNITS_ARTIFACT,
                    "kind": "asset",
                    "field": "url",
                    "content_type": "application/json",
                    "producer_json": json.dumps(
                        {
                            "type": "document_extraction",
                            "config": {},
                        },
                        separators=(",", ":"),
                    ),
                },
                {
                    "name": "document_chunks_v1",
                    "kind": "chunk",
                    "source_artifact_name": DOCUMENT_UNITS_ARTIFACT,
                    "field": "text",
                    "chunk_size": 512,
                    "chunk_overlap": 0,
                    "full_text_index": True,
                },
            ],
        },
    )

    source = f"A stable document containing {canary}.".encode()
    merged = stateful_api.batch_write(
        table_name,
        inserts={
            doc_key: {
                "filename": "canary.txt",
                "mime_type": "text/plain",
                "version": "1",
                "url": "data:text/plain;base64," + base64.b64encode(source).decode(),
            }
        },
        sync_level="full_index",
    )
    assert merged["inserted"] == 1

    text_observation: dict = {}

    def text_projection_intact() -> dict | None:
        detail = stateful_api.get_index(table_name, "document_text")
        text_observation["detail"] = detail
        # Probe the data plane: conservative source-observation status can
        # remain pending even while the existing text projection is serving.
        try:
            result = stateful_api.query_table(
                table_name,
                {
                    "full_text_index": "document_text",
                    "full_text_search": {"field": "text", "match": canary},
                    "limit": 5,
                },
            )
        except requests.HTTPError as err:
            # A status read and query are not atomic with reconciliation.
            # Retry only this explicit admission fence; unrelated failures
            # must still fail the test immediately.
            response = err.response
            if response is not None and response.status_code == 503:
                body = response.json()
                if body.get("code") == "index_rebuilding" and body.get("retryable"):
                    text_observation["query_error"] = body
                    return None
            raise
        text_observation["result"] = result
        if detail.get("status", {}).get("doc_count") != 1:
            return None
        if doc_key not in _query_hit_ids(result):
            return None
        return {"detail": detail, "result": result}

    before_restart = wait_until(
        text_projection_intact,
        timeout_s=60.0,
        interval_s=0.25,
    )
    assert before_restart is not None, json.dumps(text_observation, indent=2)
    text_incarnation = before_restart["detail"]["status"]["readiness"]["incarnation"]

    stateful_api.restart_server()
    baseline_restart = wait_until(
        text_projection_intact,
        timeout_s=60.0,
        interval_s=0.25,
    )
    assert baseline_restart is not None, json.dumps(text_observation, indent=2)
    assert (
        baseline_restart["detail"]["status"]["readiness"]["incarnation"]
        == text_incarnation
    )

    stateful_api.create_index(
        table_name,
        "document_vectors",
        {
            "name": "document_vectors",
            "type": "embeddings",
            "field": "embedding",
            "dimension": 3,
            "distance_metric": "cosine",
            "embedding_name": "document_chunk_dense_v1",
            "source_artifact_name": "document_chunks_v1",
            "embedder": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": openai_embedder,
            },
            "enrichments": [
                {
                    "name": "document_chunk_dense_v1",
                    "kind": "embedding",
                    "field": "text",
                    "source_artifact_name": "document_chunks_v1",
                    "expected_dims": 3,
                }
            ],
        },
    )
    vector_ready = wait_until(
        lambda: (
            detail
            if (detail := stateful_api.get_index(table_name, "document_vectors"))
            .get("status", {})
            .get("readiness", {})
            .get("queryable")
            is True
            and detail["status"].get("doc_count") == 1
            else None
        ),
        timeout_s=120.0,
        interval_s=0.5,
    )
    assert vector_ready is not None, json.dumps(
        stateful_api.get_index(table_name, "document_vectors"),
        indent=2,
        sort_keys=True,
    )
    assert (
        wait_until(
            lambda: (
                result
                if doc_key
                in _query_hit_ids(
                    result := stateful_api.query_table(
                        table_name,
                        {
                            "semantic_search": canary,
                            "indexes": ["document_vectors"],
                            "limit": 5,
                        },
                    )
                )
                else None
            ),
            timeout_s=60.0,
            interval_s=0.5,
        )
        is not None
    )

    # Vector readiness does not prove the sibling text projection has finished
    # reconciliation. Require its own query-visible result, without changing
    # the original incarnation/cardinality/content invariants.
    after_embedding_add = wait_until(
        text_projection_intact,
        timeout_s=60.0,
        interval_s=0.25,
    )
    assert after_embedding_add is not None, json.dumps(text_observation, indent=2)
    assert (
        after_embedding_add["detail"]["status"]["readiness"]["incarnation"]
        == text_incarnation
    )

    stateful_api.restart_server()
    after_final_restart = wait_until(
        text_projection_intact,
        timeout_s=60.0,
        interval_s=0.25,
    )
    assert after_final_restart is not None, json.dumps(text_observation, indent=2)
    assert (
        after_final_restart["detail"]["status"]["readiness"]["incarnation"]
        == text_incarnation
    )


def test_embedding_producer_registry_rejects_orphans_and_owner_mismatches(
    stateful_api, openai_embedder
):
    """Semantic provenance must resolve to exactly one executable owner."""

    orphan_table = f"embedding_orphan_producer_{time.time_ns()}"
    stateful_api.create_table(orphan_table, num_shards=1)
    with pytest.raises(requests.HTTPError) as orphan_error:
        stateful_api.put(
            f"{_table_artifact_path(orphan_table, 'orphan_dense_v1')}/enrichment",
            {
                "kind": "embedding",
                "field": "body",
                "expected_dims": 3,
                "producer_json": _semantic_embedding_producer(
                    model="text-embedding-3-small",
                    endpoint=f"{openai_embedder}/v1",
                ),
            },
        )
    assert orphan_error.value.response.status_code == 400
    assert (
        "embedding enrichment producer is not runnable"
        in orphan_error.value.response.text
    )

    owner_table = f"embedding_owned_producer_{time.time_ns()}"
    stateful_api.post(
        f"/tables/{owner_table}",
        {
            "num_shards": 1,
            "indexes": {
                "document_vectors": {
                    "type": "embeddings",
                    "field": "body",
                    "dimension": 3,
                    "embedding_name": "document_dense_v1",
                    "embedder": {
                        "provider": "openai",
                        "model": "text-embedding-3-small",
                        "url": openai_embedder,
                        "dimensions": 3,
                    },
                    "enrichments": [
                        {
                            "name": "document_dense_v1",
                            "kind": "embedding",
                            "field": "body",
                            "expected_dims": 3,
                        }
                    ],
                }
            },
        },
    )

    # A second artifact-backed index may reuse the executable owner without
    # duplicating credentials or producer metadata into the enrichment. The
    # merged catalog must also retain that owner while this consumer exists.
    assert_created_index(
        stateful_api.create_index(
            owner_table,
            "document_artifact_vectors",
            {
                "type": "embeddings",
                "dimension": 3,
                "sources": [{"artifact": "document_dense_v1"}],
            },
        ),
        "document_artifact_vectors",
        "embeddings",
    )
    with pytest.raises(requests.HTTPError) as producerless_owner_delete_error:
        stateful_api.delete_index(owner_table, "document_vectors")
    assert producerless_owner_delete_error.value.response.status_code == 409
    assert (
        stateful_api.get_index(owner_table, "document_vectors")["config"]["type"]
        == "embeddings"
    )

    with pytest.raises(requests.HTTPError) as mismatch_error:
        stateful_api.put(
            f"{_table_artifact_path(owner_table, 'document_dense_v1')}/enrichment",
            {
                "kind": "embedding",
                "field": "body",
                "expected_dims": 3,
                "producer_json": _semantic_embedding_producer(
                    model="different-model",
                    endpoint=f"{openai_embedder}/v1",
                ),
            },
        )
    assert mismatch_error.value.response.status_code == 400
    assert (
        "embedding enrichment producer is not runnable"
        in mismatch_error.value.response.text
    )

    # A matching durable identity may be registered at table scope, but doing
    # so makes the executable index an authoritative owner that cannot be
    # deleted while the identity remains in the catalog.
    stateful_api.put(
        f"{_table_artifact_path(owner_table, 'document_dense_v1')}/enrichment",
        {
            "kind": "embedding",
            "field": "body",
            "expected_dims": 3,
            "producer_json": _semantic_embedding_producer(
                model="text-embedding-3-small",
                endpoint=f"{openai_embedder}/v1",
            ),
        },
    )
    with pytest.raises(requests.HTTPError) as owner_delete_error:
        stateful_api.delete_index(owner_table, "document_vectors")
    assert owner_delete_error.value.response.status_code == 409
    assert (
        stateful_api.get_index(owner_table, "document_vectors")["config"]["type"]
        == "embeddings"
    )

    # Failed replacement is atomic: the original owner and its artifact remain.
    detail = stateful_api.get_index(owner_table, "document_vectors")
    assert detail["config"]["type"] == "embeddings"
    doc_key = "original-producer-still-runnable"
    written = stateful_api.batch_write(
        owner_table,
        inserts={doc_key: {"body": "durable artifact producer remains runnable"}},
        sync_level="full_index",
    )
    assert written["inserted"] == 1

    def assert_published_and_queryable():
        for index_name in ("document_vectors", "document_artifact_vectors"):

            def published(index_name=index_name):
                detail = stateful_api.get_index(owner_table, index_name)
                status = detail.get("status", {})
                readiness = status.get("readiness", {})
                sources = readiness.get("sources", [])
                if (
                    status.get("total_indexed") == 1
                    and status.get("query_visible_doc_count") == 1
                    and readiness.get("complete") is True
                    and len(sources) == 1
                    and sources[0].get("artifact") == "document_dense_v1"
                    and sources[0].get("complete") is True
                ):
                    return detail
                return None

            detail = wait_until(published, timeout_s=60.0, interval_s=0.5)
            assert detail is not None, json.dumps(
                stateful_api.get_index(owner_table, index_name), sort_keys=True
            )
            for status in (detail["status"], *detail["shard_status"].values()):
                enrichment = status["enrichment_runtime"]
                for label in (
                    "active_phase",
                    "stall_reason",
                    "projection_checkpoint_status",
                ):
                    assert isinstance(enrichment[label], str), enrichment
            # The per-group and aggregate projections must retain the same
            # source publication proof through owner and cache snapshot copies.
            for shard in detail["shard_status"].values():
                shard_readiness = shard["readiness"]
                assert shard_readiness["complete"] is True, shard
                assert (
                    shard_readiness["sources"]
                    == detail["status"]["readiness"]["sources"]
                )
            response = stateful_api.query_table(
                owner_table,
                {
                    "semantic_search": "durable artifact producer",
                    "indexes": [index_name],
                    "limit": 5,
                },
            )
            assert doc_key in _query_hit_ids(response)

    # Runtime batch counters reset when the owner is reopened. Prove the
    # durable producer output and both consumers' publication instead.
    assert_published_and_queryable()
    stateful_api.restart_server()
    assert_published_and_queryable()


@pytest.mark.parametrize("dense_embeddings", ["primary_lsm", "vector_store"])
def test_executable_embedding_artifact_producer_survives_restart(
    stateful_api, openai_embedder, dense_embeddings
):
    """Exercise a public chunk/embedding chain without an embedding-index owner."""

    table_name = f"embedding_artifact_registry_{time.time_ns()}"
    chunk_name = "document_chunks_v1"
    embedding_name = "document_chunk_dense_v1"
    index_name = "document_artifact_vectors"
    doc_key = "artifact-registry-doc"
    restarted_doc_key = "artifact-registry-doc-after-restart"

    stateful_api.create_table(
        table_name, num_shards=1, storage={"dense_embeddings": dense_embeddings}
    )
    assert (
        stateful_api.get_table(table_name)["storage"]["dense_embeddings"]
        == dense_embeddings
    )
    stateful_api.put(
        f"{_table_artifact_path(table_name, chunk_name)}/enrichment",
        {
            "kind": "chunk",
            "field": "body",
            "chunk_size": 128,
            "chunk_overlap": 16,
            "chunker": {
                "provider": "antfly",
                "model": "fixed-bert-tokenizer",
                "store_chunks": False,
                "text": {"target_tokens": 64, "overlap_tokens": 8},
            },
        },
    )
    stateful_api.put(
        f"{_table_artifact_path(table_name, embedding_name)}/enrichment",
        {
            "kind": "embedding",
            # `text` is the canonical chunk-artifact payload selector even
            # though the producer retains its original `body` source field.
            "field": "text",
            "source_artifact_name": chunk_name,
            "expected_dims": 3,
            # This legacy producer document is intentionally executable. Unlike
            # a v2 semantic identity, it does not require an embedding-index
            # owner to supply credentials and runtime configuration.
            "producer_json": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": openai_embedder,
            },
        },
    )
    created = stateful_api.create_index(
        table_name,
        index_name,
        {
            "type": "embeddings",
            # Omit dimension to exercise catalog-derived artifact shape.
            "sources": [{"artifact": embedding_name}],
        },
    )
    assert_created_index(created, index_name, "embeddings")
    assert created["dimension"] == 3

    written = stateful_api.batch_write(
        table_name,
        inserts={
            doc_key: {
                "body": "standalone executable artifact producer restart coverage"
            }
        },
        sync_level="full_index",
    )
    assert written["inserted"] == 1

    def ready_status(expected_docs: int, require_new_work: bool):
        current = stateful_api.get_index(table_name, index_name)
        status = current.get("status", {})
        enrichment_runtime = status.get("enrichment_runtime", {})
        if (
            status.get("total_indexed") == expected_docs
            and status.get("query_visible_doc_count") == expected_docs
            and enrichment_runtime.get("enabled") is True
            and (
                not require_new_work
                or (
                    enrichment_runtime.get("worker_started") is True
                    and enrichment_runtime.get("embed_batches_completed", 0) > 0
                )
            )
        ):
            return current
        return None

    ready = wait_until(lambda: ready_status(1, True), timeout_s=60.0, interval_s=0.5)
    assert ready is not None, json.dumps(
        stateful_api.get_index(table_name, index_name), sort_keys=True
    )

    def semantic_result(query: str, expected_key: str):
        response = stateful_api.query_table(
            table_name,
            {
                "semantic_search": query,
                "indexes": [index_name],
                "limit": 5,
            },
        )
        return response if expected_key in _query_hit_ids(response) else None

    assert (
        wait_until(
            lambda: semantic_result("executable artifact producer", doc_key),
            timeout_s=60.0,
            interval_s=0.5,
        )
        is not None
    )

    stateful_api.restart_server()
    # Runtime counters are process-local. Existing durable vectors can be ready
    # before an idle enrichment worker has any reason to start.
    ready_after_restart = wait_until(
        lambda: ready_status(1, False), timeout_s=90.0, interval_s=1.0
    )
    assert ready_after_restart is not None, json.dumps(
        stateful_api.get_index(table_name, index_name), sort_keys=True
    )
    assert (
        wait_until(
            lambda: semantic_result("executable artifact producer", doc_key),
            timeout_s=60.0,
            interval_s=1.0,
        )
        is not None
    )

    written_after_restart = stateful_api.batch_write(
        table_name,
        inserts={
            restarted_doc_key: {
                "body": "fresh chained artifact production after process restart"
            }
        },
        sync_level="full_index",
    )
    assert written_after_restart["inserted"] == 1
    produced_after_restart = wait_until(
        lambda: ready_status(2, True), timeout_s=60.0, interval_s=0.5
    )
    assert produced_after_restart is not None, json.dumps(
        stateful_api.get_index(table_name, index_name), sort_keys=True
    )
    assert (
        wait_until(
            lambda: semantic_result("fresh chained production", restarted_doc_key),
            timeout_s=60.0,
            interval_s=0.5,
        )
        is not None
    )


def test_artifact_coverage_terminal_outcomes_by_policy_after_restart(
    stateful_api, openai_embedder
):
    """Produced, omitted, unsupported, and corrupt sources settle every policy."""

    def indexes_for_policy(policy: str) -> dict:
        units = _document_units_index_config()
        return {
            "document_units": units,
            "document_text": {
                "type": "full_text",
                "field": "text",
                "artifact_name": "document_chunks_v1",
                "enrichments": [
                    {
                        "name": "document_units_v1",
                        "kind": "asset",
                        "field": "url",
                        "content_type": "application/json",
                        "producer_json": json.dumps(
                            units["artifact"]["producer_json"], separators=(",", ":")
                        ),
                    },
                    {
                        "name": "document_chunks_v1",
                        "kind": "chunk",
                        "field": "text",
                        "source_artifact_name": "document_units_v1",
                        "chunk_size": 256,
                        "chunk_overlap": 0,
                        "full_text_index": True,
                    },
                ],
            },
            "document_vectors": {
                "type": "embeddings",
                "coverage_policy": policy,
                "field": "embedding",
                "dimension": 3,
                "distance_metric": "cosine",
                "embedding_name": "document_chunk_dense_v1",
                "source_artifact_name": "document_chunks_v1",
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": openai_embedder,
                    "dimensions": 3,
                },
                "enrichments": [
                    {
                        "name": "document_chunk_dense_v1",
                        "kind": "embedding",
                        "field": "text",
                        "source_artifact_name": "document_chunks_v1",
                        "expected_dims": 3,
                    }
                ],
            },
        }

    tables: dict[str, str] = {}

    def expected_status(policy: str) -> dict | None:
        current = stateful_api.get_index(tables[policy], "document_vectors")
        status = current.get("status", {})
        coverage = status.get("coverage", {})
        expected_covered = {"strict": 1, "partial": 2, "best_effort": 4}[policy]
        expected_complete = policy == "best_effort"
        if not (
            coverage.get("source_total") == 4
            and coverage.get("produced") == 1
            and coverage.get("skipped") == 1
            and coverage.get("terminal_failed") == 2
            and coverage.get("covered") == expected_covered
            # Pending is unsettled work, not policy-specific uncovered work.
            # All four source documents have reached terminal outcomes.
            and coverage.get("pending") == 0
            and coverage.get("observation_complete") is True
            and coverage.get("complete") is expected_complete
            and coverage.get("healthy") is False
            and status.get("backfill_active") is False
        ):
            return None
        if expected_complete:
            if coverage.get("degraded") is not True:
                return None
        elif status.get("backfill_state") != "degraded":
            return None
        return current

    bad_pdf = "data:application/pdf;base64," + base64.b64encode(
        b"%PDF-1.7\nnot a complete pdf"
    ).decode("ascii")
    records = {
        "produced": {
            "filename": "produced.txt",
            "mime_type": "text/plain",
            "version": "1",
            "url": "data:text/plain;base64,cHJvZHVjZWQgY292ZXJhZ2UgZG9jdW1lbnQ=",
        },
        # Omitted source input is intentionally skipped. An unsupported
        # supplied document is a terminal extraction failure, not coverage.
        "skipped": {
            "filename": "omitted.txt",
            "mime_type": "text/plain",
            "version": "1",
            "url": "",
        },
        "unsupported": {
            "filename": "unsupported.skip",
            "mime_type": "application/x-antfly-intentional-skip",
            "version": "1",
            "url": "data:application/octet-stream;base64,c2tpcA==",
        },
        "failed": {
            "filename": "failed.pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": bad_pdf,
        },
    }

    for policy in ("strict", "partial", "best_effort"):
        table_name = f"artifact_terminal_{policy}_{time.time_ns()}"
        tables[policy] = table_name
        created = stateful_api.post(
            f"/tables/{table_name}",
            {"num_shards": 1, "indexes": indexes_for_policy(policy)},
        )
        assert (
            created.get("name") == table_name or created.get("table_name") == table_name
        )
        merged = stateful_api.linear_merge(
            table_name, records=records, sync_level="full_index"
        )
        assert merged["upserted"] == 4
        cleanup = stateful_api.linear_merge(
            table_name,
            records={},
            last_merged_id=merged["next_cursor"],
            sync_level="full_index",
        )
        assert cleanup["upserted"] == 0

        settled = wait_until(
            lambda policy=policy: expected_status(policy),
            timeout_s=90.0,
            interval_s=0.5,
        )
        assert settled is not None, json.dumps(
            stateful_api.get_index(tables[policy], "document_vectors"), sort_keys=True
        )

    failed_manifest = stateful_api.get(
        f"{_document_artifact_path(tables['strict'], 'failed', DOCUMENT_UNITS_ARTIFACT)}?detail=raw"
    )
    assert failed_manifest["merge_status"] == "failed"
    assert (
        json.loads(failed_manifest["manifest_json"])["last_error"]["stage"]
        == "pdf_structure"
    )
    skipped = stateful_api._request(
        "GET",
        f"{_document_artifact_path(tables['strict'], 'skipped', DOCUMENT_UNITS_ARTIFACT)}?detail=raw",
    )
    assert skipped.status_code == 404, skipped.text
    unsupported_manifest = stateful_api.get(
        f"{_document_artifact_path(tables['strict'], 'unsupported', DOCUMENT_UNITS_ARTIFACT)}?detail=raw"
    )
    # Publication convergence and coverage success are separate contracts.
    assert unsupported_manifest["merge_status"] == "converged"
    assert unsupported_manifest["route_type"] == "unsupported"
    assert unsupported_manifest["unit_count"] == 0

    stateful_api.restart_server()
    for policy, table_name in tables.items():
        settled = wait_until(
            lambda policy=policy: expected_status(policy),
            timeout_s=90.0,
            interval_s=1.0,
        )
        assert settled is not None, json.dumps(
            stateful_api.get_index(table_name, "document_vectors"), sort_keys=True
        )


@pytest.mark.parametrize(
    "index_after_chunks", [False, True], ids=["before_rows", "after_chunks"]
)
def test_artifact_chunk_embeddings_complete_background_publication(
    stateful_api, openai_embedder, index_after_chunks
):
    """#934: searchable chunk vectors must autonomously settle complete readiness."""
    table_name = f"artifact_chunk_publication_{time.time_ns()}"
    index_name = "document_vectors"
    embedding_name = "document_chunk_dense_v1"
    stateful_api.create_table(table_name, num_shards=1)
    _provision_artifact_full_text(stateful_api, table_name, chunk_size=128)

    rows = {}
    for i in range(8):
        text = "\n\n".join(
            f"Document {i} paragraph {p}. "
            + "garden ledger harbor copper meadow lantern invoice railway violin compost "
            * 6
            for p in range(4)
        )
        rows[f"doc-{i}"] = {
            "filename": f"document-{i}.txt",
            "mime_type": "text/plain",
            "version": "1",
            "url": "data:text/plain;base64," + base64.b64encode(text.encode()).decode(),
        }

    def write_rows():
        # Ordinary asynchronous ingestion is essential: full_index or an idle
        # drain can perform the final publication that the background path owes.
        written = stateful_api.batch_write(table_name, inserts=rows, sync_level="write")
        assert written["inserted"] == len(rows)

    def chunk_manifests():
        manifests = {
            key: _manifest_ready(stateful_api, table_name, key) for key in rows
        }
        if any(
            manifest is None or manifest.get("chunk_count", 0) <= 1
            for manifest in manifests.values()
        ):
            return None
        return manifests

    if index_after_chunks:
        write_rows()
        assert wait_until(chunk_manifests, timeout_s=90.0, interval_s=0.5) is not None

    stateful_api.put(
        f"{_table_artifact_path(table_name, embedding_name)}/enrichment",
        {
            "kind": "embedding",
            "field": "text",
            "source_artifact_name": "document_chunks_v1",
            "expected_dims": 3,
            "producer_json": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "url": openai_embedder,
            },
        },
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, embedding_name, "embedding"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )
    assert_created_index(
        stateful_api.create_index(
            table_name,
            index_name,
            {
                "type": "embeddings",
                "dimension": 3,
                "sources": [{"artifact": embedding_name}],
            },
        ),
        index_name,
        "embeddings",
    )
    if not index_after_chunks:
        write_rows()

    manifests = wait_until(chunk_manifests, timeout_s=90.0, interval_s=0.5)
    assert manifests is not None
    expected_vectors = sum(manifest["chunk_count"] for manifest in manifests.values())
    assert expected_vectors > len(rows)
    last_observation = {}

    def complete_publication():
        detail = stateful_api.get_index(table_name, index_name)
        last_observation["detail"] = detail
        status = detail.get("status", {})
        if (
            status.get("backfill_state") == "ready"
            and status.get("readiness", {}).get("state") == "ready"
            and status.get("searchable_vectors") == expected_vectors
        ):
            return detail
        return None

    detail = wait_until(complete_publication, timeout_s=120.0, interval_s=0.5)
    assert detail is not None, json.dumps(last_observation, indent=2, sort_keys=True)
    status = detail["status"]
    assert status["backfill_active"] is False
    assert status["rebuilding"] is False
    assert status["backfill_progress"] == 1.0
    assert status["dense_publish_pending"] is False
    assert status["publication"] == {
        "target_vectors": expected_vectors,
        "searchable_vectors": expected_vectors,
        "complete": True,
    }
    assert (
        status["dense_replay_applied_sequence"]
        >= status["dense_replay_target_sequence"]
    )
    assert status["coverage"]["complete"] is True
    assert status["coverage"]["healthy"] is True
    assert status["coverage"]["source_total"] == len(rows)
    assert status["coverage"]["covered"] == len(rows)
    assert status["readiness"]["pending_reasons"] == []
    assert status["milestones"]["complete"]["reached"] is True
    sources = status["readiness"]["sources"]
    assert len(sources) == 1
    assert sources[0]["artifact"] == embedding_name
    assert sources[0]["state"] == "ready"
    assert sources[0]["pending_reasons"] == []

    result = stateful_api.query_table(
        table_name,
        {
            "semantic_search": "garden harbor",
            "indexes": [index_name],
            "limit": expected_vectors,
        },
    )
    assert set(_query_hit_ids(result)) == set(rows)


@pytest.mark.usefixtures("_local_extraction_publication")
def test_grouped_unit_ancestor_selects_array_positions_once(stateful_api):
    api = stateful_api
    table = f"source_array_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    _provision_artifact_full_text(api, table, chunk_size=16)
    api.create_index(
        table,
        "passages",
        {
            "type": "full_text",
            "sources": [{"artifact": "document_chunks_v1", "field": "text"}],
        },
    )
    assert wait_until(
        lambda: ready_index_status(api.get_index(table, "passages"), until="complete"),
        timeout_s=30,
        retry_not_found=True,
    )
    text = b"leftmark common " * 8
    tags = [{"name": "first"}, {"name": "second", "rank": 2}]
    doc = {
        "filename": "source.txt",
        "mime_type": "text/plain",
        "version": "1",
        "tags": tags,
        "url": "data:text/plain;base64," + base64.b64encode(text).decode(),
    }
    api.batch_write(table, inserts={"doc": doc}, sync_level="full_index")
    manifest = wait_until(lambda: _manifest_ready(api, table, "doc"), timeout_s=45)
    assert manifest and manifest["chunk_count"] > 1
    # The manifest can be visible before the consuming index has applied
    # its postings. Wait for all passages before checking the grouped hit.
    assert wait_until(
        lambda: (
            (
                ready_index_status(api.get_index(table, "passages"), until="complete")
                or {}
            ).get("doc_count")
            == manifest["chunk_count"]
        ),
        timeout_s=45,
    )
    for fields, expected in (
        (["tags.1.name"], [{"name": "second"}]),
        (["tags", "-tags.0"], [tags[1]]),
    ):
        response = api.query_table(
            table,
            {
                "full_text_index": "passages",
                "full_text_search": {"match": "leftmark", "field": "text"},
                "hierarchy": {
                    "group_by": {"level": "unit"},
                    "ancestors": {"source": {"fields": fields}},
                },
                "fields": [],
                "limit": 2,
            },
        )["responses"][0]
        (hit,) = response["hits"]["hits"]
        ancestor = hit["hierarchy"]["ancestors"]["source"]
        assert ancestor == {"id": "doc", "document": {"tags": expected}}

    # A source predicate and a selected unit constrain different records.
    # In particular the source document has no private parent-unit key.
    for filename in (None, "source.txt", "missing.txt"):
        query = {
            "full_text_index": "passages",
            "full_text_search": {"match": "leftmark", "field": "text"},
            "hierarchy": {
                "group_by": {
                    "level": "unit",
                    "matches": {"limit": 3, "fields": ["text"]},
                }
            },
            "fields": [],
            "limit": 2,
        }
        if filename is not None:
            query["filter_query"] = {"term": {"path": "/filename", "value": filename}}
        hits = api.query_table(table, query)["responses"][0]["hits"]["hits"]
        if filename == "missing.txt":
            assert not hits
            continue
        (unit,) = hits
        assert "_source" not in unit
        matches = unit["hierarchy"]["matches"]
        assert len(matches) == 3
        assert len({match["_id"] for match in matches}) == 3
        for match in matches:
            assert "leftmark" in match["_source"]["text"]
            assert (
                match["hierarchy"]["parent_unit_id"]
                == unit["hierarchy"]["parent_unit_id"]
            )


def test_embedding_source_projection_is_independent_of_hit_fields(
    stateful_api, openai_embedder
):
    api = stateful_api
    table = f"embedding_source_{time.time_ns()}"
    api.create_table(table, num_shards=1)

    def declare(name, **config):
        api.put(_table_artifact_path(table, name) + "/enrichment", config)
        assert wait_until(
            lambda: _table_has_artifact_enrichment(api, table, name, config["kind"]),
            timeout_s=30,
        )

    declare("chunks", kind="chunk", field="body", chunk_size=128, chunk_overlap=0)
    base = {
        "kind": "embedding",
        "expected_dims": 3,
        "producer": {
            "provider": "openai",
            "model": "text-embedding-3-small",
            "url": openai_embedder,
        },
    }
    declare("direct", field="title", **base)
    declare("derived", field="text", source_artifact_name="chunks", **base)
    indexes = {"titles": ["direct"], "mixed": ["direct", "derived"]}
    for index, sources in indexes.items():
        api.create_index(
            table,
            index,
            {
                "type": "embeddings",
                "dimension": 3,
                "sources": [{"artifact": name} for name in sources],
            },
        )
        assert wait_until(
            lambda name=index: ready_index_status(
                api.get_index(table, name), until="complete"
            ),
            timeout_s=30,
            retry_not_found=True,
        )
    api.batch_write(
        table,
        inserts={"doc": {"body": "garden", "title": "harbor", "tags": ["a", "b"]}},
        sync_level="full_index",
    )
    for index, sources in indexes.items():
        assert wait_until(
            lambda name=index, expected=sources: (
                api.get_index(table, name)["status"].get("searchable_vectors")
                == len(expected)
            ),
            timeout_s=60,
        )
        chunks = api.get(f"/tables/{table}/documents/doc?fields=_chunks")["_chunks"]
        assert chunks["chunks"]
        for fields in ([], ["title"]):
            source_fields = ["body", "tags.1", "_chunks"] if fields else ["body"]
            expected = (
                {"body": "garden", "tags": ["b"], "_chunks": chunks}
                if fields
                else {"body": "garden"}
            )
            query = {
                "indexes": [index],
                "semantic_search": "harbor",
                "hierarchy": {"ancestors": {"source": {"fields": source_fields}}},
                "fields": fields,
                "limit": 5,
            }
            result = api.query_table(table, query)
            hits = result["responses"][0]["hits"]["hits"]
            assert len(hits) == len(sources)
            direct = next(hit for hit in hits if hit["_id"] == "doc")
            assert direct.get("_source", {}) == ({"title": "harbor"} if fields else {})
            for hit in hits:
                source = hit["hierarchy"]["ancestors"]["source"]
                assert source == {"id": "doc", "document": expected}


def test_artifact_backed_chunk_embeddings_are_semantic_searchable(
    stateful_api, openai_embedder
):
    table_name = f"artifact_backed_chunk_embeddings_{time.time_ns()}"
    created = stateful_api.create_table(table_name, num_shards=1)
    assert created.get("name") == table_name or created.get("table_name") == table_name

    assert (
        stateful_api.put(
            f"{_table_artifact_path(table_name, 'document_units_v1')}/enrichment",
            {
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
                            }
                        },
                    }
                ),
            },
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, "document_units_v1", "asset"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )
    assert (
        stateful_api.put(
            f"{_table_artifact_path(table_name, 'document_chunks_v1')}/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": "document_units_v1",
                "field": "text",
                "chunk_size": 256,
                "chunk_overlap": 0,
                "full_text_index": True,
            },
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, "document_chunks_v1", "chunk"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )
    assert (
        stateful_api.put(
            f"{_table_artifact_path(table_name, 'document_chunk_dense_v1')}/enrichment",
            {
                "kind": "embedding",
                "source_artifact_name": "document_chunks_v1",
                "field": "text",
                "expected_dims": 3,
            },
        )
        == {}
    )
    assert (
        wait_until(
            lambda: _table_has_artifact_enrichment(
                stateful_api, table_name, "document_chunk_dense_v1", "embedding"
            ),
            timeout_s=30.0,
            interval_s=0.25,
        )
        is not None
    )
    assert_created_index(
        stateful_api.create_index(
            table_name,
            "document_vectors",
            {
                "name": "document_vectors",
                "type": "embeddings",
                "field": "embedding",
                "dimension": 3,
                "source_artifact_name": "document_chunks_v1",
                "embedding_name": "document_chunk_dense_v1",
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": openai_embedder,
                },
            },
        ),
        "document_vectors",
        "embeddings",
    )
    index_detail = stateful_api.get_index(table_name, "document_vectors")
    assert index_detail["config"]["name"] == "document_vectors"
    assert index_detail["config"]["type"] == "embeddings"

    doc_key = "doc-a"
    batch = stateful_api.batch_write(
        table_name,
        inserts={
            doc_key: {
                "filename": "alpha.txt",
                "mime_type": "text/plain",
                "version": "1",
                "url": "data:text/plain;base64,YWxwaGEgYm9keSBnYW1tYSByZXRyaWV2YWw=",
                "text": "source document decoy text that must not feed chunk embeddings",
            },
        },
        sync_level="full_index",
    )
    assert batch["inserted"] == 1

    manifest = wait_until(
        lambda: _manifest_ready(stateful_api, table_name, doc_key),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert manifest is not None

    full_text = wait_until(
        lambda: (
            response
            if doc_key
            in _query_hit_ids(
                response := stateful_api.query_table(
                    table_name,
                    {
                        "full_text_search": {"field": "text", "match": "gamma"},
                        "limit": 5,
                    },
                )
            )
            else None
        ),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert full_text is not None, {
        "manifest": manifest,
        "index": stateful_api.get_index(table_name, "document_vectors"),
    }

    semantic = wait_until(
        lambda: (
            response
            if doc_key
            in _query_hit_ids(
                response := stateful_api.query_table(
                    table_name,
                    {
                        "semantic_search": "alpha concept",
                        "indexes": ["document_vectors"],
                        "limit": 5,
                    },
                )
            )
            else None
        ),
        timeout_s=120.0,
        interval_s=1.0,
    )
    assert semantic is not None, {
        "manifest": manifest,
        "full_text": full_text,
        "index": stateful_api.get_index(table_name, "document_vectors"),
        "semantic_attempt": stateful_api.query_table(
            table_name,
            {
                "semantic_search": "alpha concept",
                "indexes": ["document_vectors"],
                "limit": 5,
            },
        ),
    }

    # Both indexes report the same chunk. Fusion must preserve the member
    # projection and its unit provenance even if a primary shares the ID.
    def hybrid_member(fields):
        hybrid = stateful_api.query_table(
            table_name,
            {
                "full_text_search": {"field": "text", "match": "gamma"},
                "semantic_search": "alpha concept",
                "indexes": ["document_vectors"],
                "limit": 5,
                "fields": fields,
                "hierarchy": {"ancestors": {"source": {"fields": ["filename"]}}},
            },
        )["responses"][0]["hits"]
        assert hybrid["total"]["value"] == 1, hybrid
        (member,) = hybrid["hits"]
        assert set(member["_index_scores"]) == {"full_text", "document_vectors"}
        ancestors = member["hierarchy"]["ancestors"]
        assert ancestors["source"]["document"] == {"filename": "alpha.txt"}
        return member

    identity = hybrid_member([])
    assert "_source" not in identity
    alias = identity["_id"]
    assert alias.startswith("af1:chunk:")
    stateful_api.batch_write(
        table_name,
        inserts={alias: {"text": "unrelated primary", "filename": "other.txt"}},
        sync_level="full_index",
    )
    projected = hybrid_member(["text"])
    assert projected["_id"] == alias
    assert projected["_source"] == {"text": "alpha body gamma retrieval"}
    unit_metadata = projected["hierarchy"]["ancestors"]["unit"]
    assert unit_metadata["artifact_name"] == "document_units_v1"

    # A vector's physical presence row is the embedding. Its owning unit
    # comes from the corresponding chunk, including for identity-only hits.
    for fields in (["text"], []):
        response = stateful_api.query_table(
            table_name,
            {
                "semantic_search": "alpha concept",
                "indexes": ["document_vectors"],
                "hierarchy": {
                    "group_by": {
                        "level": "unit",
                        "matches": {"limit": 3, "fields": fields},
                    }
                },
                "limit": 3,
                "fields": [],
            },
        )
        (unit,) = response["responses"][0]["hits"]["hits"]
        (match,) = unit["hierarchy"]["matches"]
        assert match["hierarchy"]["parent_doc_key"] == doc_key
        assert (
            match["hierarchy"]["parent_unit_id"] == unit["hierarchy"]["parent_unit_id"]
        )
        if fields:
            assert match["_source"] == {"text": "alpha body gamma retrieval"}
        else:
            assert "_source" not in match

    updated = stateful_api.batch_write(
        table_name,
        deletes=[alias],
        inserts={
            doc_key: {
                "filename": "beta.txt",
                "mime_type": "text/plain",
                "version": "2",
                "url": "data:text/plain;base64,YmV0YSBhcmNoaXRlY3R1cmUgZGVsdGE=",
                "text": "alpha concept source decoy for the updated document",
            },
            "doc-b": {
                "filename": "alpha-control.txt",
                "mime_type": "text/plain",
                "version": "1",
                "url": "data:text/plain;base64,YWxwaGEgY29uY2VwdCBjb250cm9s",
                "text": "beta architecture source decoy for the control document",
            },
        },
        sync_level="full_index",
    )
    assert updated["inserted"] >= 1

    reprocess = stateful_api.post(
        f"{_document_artifact_path(table_name, doc_key, 'document_units_v1')}/reprocess",
        {},
    )
    assert reprocess["reprocess"] == "triggered"

    refreshed_manifest = wait_until(
        lambda: (
            current
            if (
                (current := _manifest_ready(stateful_api, table_name, doc_key))
                is not None
                and current.get("generation", 0) > manifest.get("generation", 0)
            )
            else None
        ),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert refreshed_manifest is not None
    assert (
        wait_until(
            lambda: _manifest_ready(stateful_api, table_name, "doc-b"),
            timeout_s=60.0,
            interval_s=0.5,
        )
        is not None
    )

    refreshed_full_text = wait_until(
        lambda: (
            response
            if (
                doc_key
                in _query_hit_ids(
                    response := stateful_api.query_table(
                        table_name,
                        {
                            "full_text_search": {"field": "text", "match": "delta"},
                            "limit": 5,
                        },
                    )
                )
                and doc_key
                not in _query_hit_ids(
                    stateful_api.query_table(
                        table_name,
                        {
                            "full_text_search": {"field": "text", "match": "gamma"},
                            "limit": 5,
                        },
                    )
                )
            )
            else None
        ),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert refreshed_full_text is not None, {
        "manifest": refreshed_manifest,
        "gamma_attempt": stateful_api.query_table(
            table_name,
            {
                "full_text_search": {"field": "text", "match": "gamma"},
                "limit": 5,
            },
        ),
    }

    beta_semantic = wait_until(
        lambda: (
            response
            if _first_query_hit_id(
                response := stateful_api.query_table(
                    table_name,
                    {
                        "semantic_search": "beta architecture",
                        "indexes": ["document_vectors"],
                        "limit": 2,
                    },
                )
            )
            == doc_key
            else None
        ),
        timeout_s=120.0,
        interval_s=1.0,
    )
    assert beta_semantic is not None, {
        "manifest": refreshed_manifest,
        "semantic_attempt": stateful_api.query_table(
            table_name,
            {
                "semantic_search": "beta architecture",
                "indexes": ["document_vectors"],
                "limit": 2,
            },
        ),
    }

    final_index = wait_until(
        lambda: (
            index
            if (
                (index := stateful_api.get_index(table_name, "document_vectors"))
                .get("status", {})
                .get("total_indexed")
                == 2
                and index.get("status", {}).get("query_visible_doc_count") == 2
                and index.get("status", {}).get("coverage", {}).get("source_total") == 2
                and index.get("status", {}).get("coverage", {}).get("produced") == 2
                and index.get("status", {})
                .get("coverage", {})
                .get("observation_complete")
                is True
                and index.get("status", {}).get("coverage", {}).get("complete") is True
                and index.get("status", {}).get("coverage", {}).get("healthy") is True
                and index.get("status", {})
                .get("enrichment_runtime", {})
                .get("embed_batches_completed", 0)
                > 0
                and index.get("status", {})
                .get("enrichment_runtime", {})
                .get("total_embed_ns", 0)
                > 0
            )
            else None
        ),
        timeout_s=60.0,
        interval_s=0.5,
    )
    assert final_index is not None, json.dumps(
        stateful_api.get_index(table_name, "document_vectors"),
        indent=2,
        sort_keys=True,
    )
    assert final_index["status"]["coverage"]["source_total"] == 2
    assert final_index["status"]["coverage"]["produced"] == 2
    assert final_index["status"]["coverage"]["healthy"] is True
    assert final_index["status"]["enrichment_runtime"]["total_embed_ns"] > 0

    alpha_semantic = wait_until(
        lambda: (
            response
            if "doc-b"
            in _query_hit_ids(
                response := stateful_api.query_table(
                    table_name,
                    {
                        "semantic_search": "alpha concept",
                        "indexes": ["document_vectors"],
                        "limit": 2,
                    },
                )
            )
            else None
        ),
        timeout_s=60.0,
        interval_s=1.0,
    )
    assert alpha_semantic is not None, json.dumps(
        {
            "manifest": refreshed_manifest,
            "beta_ids": _query_hit_ids(beta_semantic),
            "index": final_index,
            "alpha_full_text": _query_hit_ids(
                stateful_api.query_table(
                    table_name,
                    {
                        "full_text_search": {"field": "text", "match": "alpha"},
                        "limit": 5,
                    },
                )
            ),
            "alpha_attempt": stateful_api.query_table(
                table_name,
                {
                    "semantic_search": "alpha concept",
                    "indexes": ["document_vectors"],
                    "limit": 2,
                },
            ),
        },
        indent=2,
        sort_keys=True,
    )


def test_unreachable_pdf_error_identity_and_successful_repair_clear_debt(stateful_api):
    """Exercise the released server's fetch/error/publication boundaries."""
    import socket

    # Close the reservation before connecting. On Darwin, a bound socket
    # without listen() silently drops SYNs instead of refusing connections.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        closed_port = listener.getsockname()[1]
    table = f"document_fetch_error_{time.time_ns()}"
    stateful_api.post(
        f"/tables/{table}",
        {"num_shards": 1, "indexes": {"units": _document_units_index_config()}},
    )
    document = {
        "filename": "unreachable.pdf",
        "mime_type": "application/pdf",
        "version": "1",
        "url": f"http://127.0.0.1:{closed_port}/sources/unreachable.pdf",
    }
    stateful_api.batch_write(table, inserts={"broken": document}, sync_level="write")
    artifact_path = _document_artifact_path(table, "broken", DOCUMENT_UNITS_ARTIFACT)

    last_manifest = None

    def failed_manifest():
        nonlocal last_manifest
        response = stateful_api._request("GET", artifact_path + "?detail=raw")
        last_manifest = {"status": response.status_code, "body": response.text[:12000]}
        assert response.status_code in (200, 404, 503), response.text
        if response.status_code != 200:
            return None
        manifest = response.json()
        return manifest if manifest.get("route_type") == "error" else None

    failed = wait_until(failed_manifest, timeout_s=90, interval_s=0.5)
    assert failed is not None, {
        "manifest": last_manifest,
        "index": stateful_api.get_index(table, "units"),
    }
    raw_manifest = failed["manifest_json"]
    if isinstance(raw_manifest, str):
        raw_manifest = json.loads(raw_manifest)
    assert raw_manifest["last_error"]["code"] == "ConnectionRefused", raw_manifest[
        "last_error"
    ]
    issues_path = f"/tables/{table}/repair/issues"
    asset_issues = stateful_api.post(issues_path, {"kind": "asset", "limit": 100})
    assert asset_issues["issues"], asset_issues
    assert (
        stateful_api.post(issues_path, {"kind": "embedding", "limit": 100})["issues"]
        == []
    )
    wrong_filter = stateful_api._request(
        "POST", issues_path, {"artifact_kind": "embedding"}
    )
    assert wrong_filter.status_code == 400, wrong_filter.text

    document.update(
        filename="recovered.txt",
        mime_type="text/plain",
        version="2",
        url="data:text/plain;base64,YWxwaGEgYmV0YQ==",
    )
    stateful_api.batch_write(
        table, inserts={"broken": document}, sync_level="full_index"
    )
    recovered = wait_until(
        lambda: _manifest_ready(stateful_api, table, "broken"),
        timeout_s=60,
        interval_s=0.5,
    )
    assert recovered is not None
    assert recovered["route_type"] == "text"

    def cleared():
        result = stateful_api.post(issues_path, {"kind": "asset", "limit": 100})
        return result if not result["issues"] else None

    assert wait_until(cleared, timeout_s=60, interval_s=0.5) is not None, {
        "manifest": recovered,
        "issues": stateful_api.post(issues_path, {"kind": "asset", "limit": 100}),
    }


@pytest.mark.parametrize(
    ("executor", "case"),
    [
        ("reader", "ok"),
        ("reader", "page"),
        ("generator", "page"),
        ("generator", "external"),
        ("reader", "transcription"),
        ("generator", "ok"),
        ("reader", "text"),
        ("reader", "truncated"),
        ("generator", "truncated"),
        ("reader", "malformed"),
        ("generator", "abstain"),
    ],
)
def test_pdf_visual_descriptions(stateful_api, pdf_ocr_e2e_server, executor, case):
    server = pdf_ocr_e2e_server
    caption = (
        "![image](10,10,900,900) Green rectangle\n![footer](0,950,1000,1000) FOOTER"
    )
    page = case in ("page", "transcription", "external")
    success = case in ("ok", "page", "external")
    if page:
        caption = "CAPTION: Green rectangle" if success else "Printed text only"
    if case == "truncated":
        server.truncate_reads = True
        server.generator_finish_reason = "length"
    if case == "malformed":
        caption = "![image](100,200,10,400) Invalid"
    if case == "abstain":
        caption = "NONE"
    if executor == "reader":
        model = "example/unlisted-reader@" + "a" * 40
        server.recovery_model = model
        server.whole_page_text = caption
    else:
        model = "example/unlisted-vlm@" + "b" * 40
        server.generator_model = model
        server.generator_text = caption
    table = f"visual_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=1)
    artifact = _document_units_asset_enrichment()
    artifact["producer_json"]["config"].update(
        route_preset="explicit_only",
        routes=[{"extractor": {"type": "pdf", "unit": "page"}}],
        ocr={
            "mode": "visual_descriptions",
            "render": {"dpi": 72, "resolution": "model_input"},
            executor: {
                "provider": "antfly",
                "model": model,
                "api_url": server.reader_api_url,
            },
        },
    )
    if case == "external":
        model = "openai/vision-2026@" + "b" * 40
        ocr = artifact["producer_json"]["config"]["ocr"]
        ocr["caption_revision"] = model.split("@")[1]
        ocr["generator"] = {
            "provider": "openai",
            "model": "vision-2026",
            "url": server.base_url + "/v1",
            "api_key": "fixture",
        }
    if page:
        artifact["producer_json"]["config"]["ocr"]["caption_format"] = "page"
    artifact["producer_json"] = json.dumps(artifact["producer_json"])
    artifact["execution"] = {"batch_items": 1, "max_output_tokens_per_item": 512}
    name = "document_units_captions_v1"
    path = _table_artifact_path(table, name)
    stateful_api.put(path + "/enrichment", artifact)

    def change_captioner():
        target = (
            {"model": "vision-next", "provider": "openai", "revision": "c" * 40}
            if case == "external"
            else {"model": "example/next@" + "c" * 40, "provider": "antfly"}
        )
        return stateful_api._request(
            "PATCH",
            path + "/enrichment",
            {
                **target,
                "role": "captioner",
                "reprocess": {"selection": "previous_model"},
            },
        )

    if stateful_api.uses_stateful_raft:
        # This release has no distributed PDF publisher. Every configured
        # caption adapter must reject replay before installing the change.
        for _ in range(2):
            denied = change_captioner()
            assert denied.status_code == 405, denied.text
            assert "document extraction replay unavailable" in denied.text
        assert not server.generator_calls and not server.stats()["requests"]
        return
    if success:
        chunks = "document_chunks_captions_v1"
        stateful_api.put(
            f"{_table_artifact_path(table, chunks)}/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": name,
                "field": "text",
                "chunk_size": 512,
                "chunk_overlap": 0,
                "full_text_index": True,
            },
        )
        stateful_api.post(
            f"/tables/{table}/indexes/caption_text",
            {"type": "full_text", "sources": [{"artifact": chunks, "field": "text"}]},
        )
    raw = (
        _region_window_pdf(3)
        if case == "text"
        else _region_window_pdf(1, labeled_plate=True)
    )
    stateful_api.batch_write(
        table,
        inserts={
            "pdf": {
                "filename": "test.pdf",
                "mime_type": "application/pdf",
                "url": "data:application/pdf;base64," + base64.b64encode(raw).decode(),
                "version": "1",
            }
        },
        sync_level="write",
    )

    def published():
        try:
            result = stateful_api.get(
                _document_artifact_path(table, "pdf", name) + "?detail=raw"
            )
        except requests.HTTPError as exc:
            if exc.response.status_code != 404:
                raise
            return None
        return result if result.get("unit_count") else None

    manifest = wait_until(published, timeout_s=40, interval_s=0.25)
    assert manifest, server.stats()
    failed = case in ("truncated", "malformed", "transcription")
    assert manifest["ocr_failed_count"] == int(failed), (manifest, server.stats())
    if case == "text":
        assert manifest["unit_count"] == 3
        assert not server.stats()["requests"]

    response = stateful_api.post(
        f"/tables/{table}/query",
        {
            "fields": ["text", "provenance"],
            "limit": 1,
            "order_by": [{"field": "_hierarchy.position"}],
            "hierarchy": {
                "children": {
                    "parent": {"level": "source", "id": "pdf"},
                    "level": "unit",
                    "artifact": name,
                }
            },
        },
    )
    unit = response["responses"][0]["hits"]["hits"][0]["_source"]
    if not failed:
        assert unit["provenance"]["ocr_attempted"] is (case != "text")
        assert unit["provenance"]["ocr_used"] is success
    if case == "malformed":
        assert len(server.stats()["requests"]) == 1
    if not success:
        assert not unit["text"]
        if failed:
            assert json.loads(manifest["manifest_json"])["incomplete_unit_count"] == 1
        else:
            assert unit["provenance"]["method"] == (
                "visual_skipped" if case == "text" else "visual_abstained"
            )
        return
    assert unit["text"] == "Green rectangle", unit
    provenance = unit["provenance"]
    method = "visual_page_description" if page else "visual_description"
    assert provenance["method"] == method
    assert provenance["reader_revision"] == model.split("@")[1]
    assert len(provenance["text_regions"]) == 1
    assert provenance["text_regions"][0]["span"] == [0, 15]
    assert provenance["reader_model"] == model.split("@")[0]

    def matches(term):
        result = stateful_api.post(
            f"/tables/{table}/query",
            {
                "full_text_index": "caption_text",
                "full_text_search": {"field": "text", "match": term},
                "hierarchy": {
                    "group_by": {
                        "level": "source",
                        "matches": {
                            "limit": 3,
                            "fields": ["text", "provenance.page_bbox.2"],
                        },
                    },
                    "ancestors": {
                        "unit": {
                            "fields": [
                                "provenance.method",
                                "provenance.page_number",
                                "provenance.reader_model",
                                "provenance.reader_revision",
                                "provenance.text_regions.0.span.1",
                            ]
                        }
                    },
                },
                "fields": ["text"],
                "limit": 4,
            },
        )["responses"][0]
        assert result["status"] == 200, result
        return result["hits"]["hits"]

    def matched_page(term):
        records = wait_until(lambda: matches(term), timeout_s=30)
        assert records and len(records) == 1, records
        hit = records[0]["hierarchy"]["matches"][0]
        ancestor = hit["hierarchy"]["ancestors"]["unit"]
        assert ancestor["artifact_name"] == name, ancestor
        page = ancestor.get("document", ancestor)["provenance"]
        assert page["method"] == method, ancestor
        if term == "rectangle":
            assert hit["_source"]["provenance"]["page_bbox"] == [201]
            assert page["text_regions"] == [{"span": [15]}]
        return page

    assert matched_page("rectangle")["reader_revision"] == provenance["reader_revision"]
    assert not matches("footer")
    if case == "external":
        request = server.generator_calls[0]
        assert request["model"] == "vision-2026"
        assert "data:image/png;base64," in json.dumps(request["messages"])
        assert "CAPTION:" in json.dumps(request["messages"])

        # Replace the hosted captioner independently. The revision belongs
        # to artifact provenance, never the provider's invocation name.
        server.generator_text = "CAPTION: Emerald shape"
        change = change_captioner()
        assert change.status_code == 202, change.text
        job = _advance_generator_job(
            stateful_api, path + f"/reprocess-jobs/{change.json()['job_id']}/advance"
        )
        assert job["reprocessed"] == 1 and job["failed"] == 0, job

        def updated():
            latest = published()
            return latest and latest["generation"] > manifest["generation"]

        assert wait_until(updated, timeout_s=35), (published(), server.generator_calls)
        assert server.generator_calls[-1]["model"] == "vision-next"
        replacement = matched_page("emerald")
        assert replacement["reader_model"] == "openai/vision-next"
        assert replacement["reader_revision"] == "c" * 40
        assert not matches("green")
        return
    if executor == "generator":
        assert server.generator_calls[0]["max_tokens"] == 512
    elif page:
        assert "CAPTION:" in server.stats()["requests"][0]["prompt"]
    else:
        assert server.stats()["requests"][0]["prompt"] == "grounding"
