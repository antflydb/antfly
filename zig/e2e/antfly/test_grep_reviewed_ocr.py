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

"""Reviewed evidence remains searchable while the native page stays incomplete."""

import base64
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import time

import pytest
import requests

from helpers import wait_until
from test_artifacts import (
    DOCUMENT_UNITS_ARTIFACT,
    _document_artifact_path,
    _document_units_asset_enrichment,
    _region_window_pdf,
    _table_artifact_path,
)
from test_grep_indexed import grep_binary

review_tool = runpy.run_path(
    str(
        Path(__file__).resolve().parents[3]
        / "examples/grepstein/review_ocr_fragments.py"
    )
)


@pytest.mark.parametrize("composed", [False, True], ids=["reader", "composed"])
def test_reviewed_fragments_preserve_failed_page_and_source_revision(
    stateful_api, pdf_ocr_e2e_server, tmp_path, composed
):
    table = f"ocr_review_{time.time_ns()}"
    api, server = stateful_api, pdf_ocr_e2e_server
    server.composed_reader_envelope = composed
    api.create_table(table, num_shards=1)
    server.recovery_crop_text = "unexpected crop"
    server.truncating_widths = {201}
    art = _document_units_asset_enrichment()
    art["producer_json"]["config"]["ocr"] = {
        "mode": "always",
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base@" + "a" * 40,
            "api_url": server.reader_api_url,
        },
    }
    art["producer_json"] = json.dumps(art["producer_json"])
    api.put(_table_artifact_path(table, DOCUMENT_UNITS_ARTIFACT) + "/enrichment", art)
    api.post(
        f"/tables/{table}/indexes/pages_text",
        {
            "type": "full_text",
            "sources": [{"artifact": DOCUMENT_UNITS_ARTIFACT, "field": "text"}],
        },
    )
    pdf = _region_window_pdf(1)
    file = tmp_path / "window.pdf"
    file.write_bytes(pdf)
    version = hashlib.sha256(pdf).hexdigest() + ":123"
    key = "original"
    row = {
        "mime_type": "application/pdf",
        "filename": "fixture.pdf",
        "original_url": "gs://test/fixture.pdf",
        "url": "data:application/pdf;base64," + base64.b64encode(pdf).decode(),
        "version": version,
        "metadata": {"page_start": 26, "page_end": 26, "original_pages": 50},
        "indexed_at": 1700000000,
        "permissions": {"public": False, "readers": ["user:self"]},
    }
    api.batch_write(table, inserts={key: row}, sync_level="write")
    manifest_url = (
        _document_artifact_path(table, key, DOCUMENT_UNITS_ARTIFACT) + "?detail=raw"
    )

    def failed_manifest():
        try:
            m = api.get(manifest_url)
        except requests.HTTPError:
            return None
        return m if m.get("ocr_failed_page_numbers") == [1] else None

    before = wait_until(failed_manifest, timeout_s=60, interval_s=0.25)
    assert before, server.stats()
    current, row_version = api.lookup_key_with_version(table, key)
    record = {
        "id": key,
        "table": table,
        "document": current,
        "row_version": row_version,
    }
    review = {
        "document": key,
        "source_version": version,
        "reviewer": "fixture",
        "page": 26,
        "fragments": [{"text": "café label", "bbox": [0.1, 0.2, 0.3, 0.4]}],
    }
    commit, path = review_tool["prepare"](record, review, file)
    with pytest.raises(ValueError):
        review_tool["prepare"](record, {**review, "page": 1}, file)
    file.write_bytes(pdf + b" ")
    with pytest.raises(ValueError):
        review_tool["prepare"](record, review, file)
    status, outcome = api.commit_transaction(**commit)
    assert status == 200, outcome
    cfg = {
        "version": 1,
        "endpoint": api.url,
        "principals": ["user:self"],
        "tables": [
            {
                "name": "grepstein",
                "streams": [
                    {
                        "name": "extracted",
                        "artifact": DOCUMENT_UNITS_ARTIFACT,
                        "field": "text",
                        "index": "pages_text",
                        "default": True,
                        "boundary": "unit",
                    }
                ],
                "table": table,
                "fields": {
                    "uri": "original_url",
                    "path": "filename",
                    "revision": "version",
                    "indexed_at": "indexed_at",
                    "permissions": "permissions",
                    "metadata": "metadata",
                },
            }
        ],
    }
    binding = review_tool["with_review_binding"](cfg, record, review, path)
    config = tmp_path / "grep.json"

    def search(*selection):
        config.write_text(json.dumps(binding))
        return subprocess.run(
            [
                grep_binary(),
                "--no-config",
                "--table-config",
                str(config),
                *selection,
                "--json",
                "café",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )

    match = search("--artifact", "reviewed")
    assert match.returncode == 0, (match.stdout, match.stderr)
    event = next(
        e for e in map(json.loads, match.stdout.splitlines()) if e["type"] == "match"
    )
    assert "café label" in str(event)
    location = event["source"]["location"]
    assert location["coverage"] == "partial"
    assert (location["original_page"], location["page_number"]) == (26, 1)
    assert location["regions"] == [
        {"bbox": [0.1, 0.2, 0.3, 0.4], "span": [0, len("café label".encode())]}
    ]
    combined = search()
    assert combined.returncode == 2, (combined.stdout, combined.stderr)
    events = list(map(json.loads, combined.stdout.splitlines()))
    assert any(e["type"] == "match" for e in events)
    assert (
        events[-1]["stats"]["scan_complete"]
        and not events[-1]["stats"]["coverage_complete"]
    ), events
    assert failed_manifest()["generation"] == before["generation"]
    # A deliberate retry remains available after preserving the terminal receipt.
    server.recovery_crop_text = None
    api.post(
        _document_artifact_path(table, key, DOCUMENT_UNITS_ARTIFACT) + "/reprocess", {}
    )

    def recovered():
        m = api.get(manifest_url)
        return (
            m
            if m.get("generation", 0) > before["generation"]
            and not m.get("ocr_failed_count")
            else None
        )

    assert wait_until(recovered, timeout_s=60, interval_s=0.25), server.stats()
    binding["principals"] = ["other"]
    hidden = search("--artifact", "reviewed")
    assert hidden.returncode == 1 and "café label" not in hidden.stdout
    binding["principals"] = ["user:self"]
    api.batch_write(
        table,
        transforms=[
            {
                "key": key,
                "operations": [
                    {"op": "$set", "path": "version", "value": "replacement"}
                ],
            }
        ],
        sync_level="write",
    )
    status, _ = api.commit_transaction(**commit)
    assert status == 409
    changed = search("--artifact", "reviewed")
    assert changed.returncode == 2 and "café label" not in changed.stdout
    assert "SourceRevisionChanged" in changed.stdout + changed.stderr

    # Full-row replacement can remove both the pinned version and the review.
    # Only authorized rows should contribute revision diagnostics.
    replacement = {k: v for k, v in row.items() if k != "version"}
    api.batch_write(table, inserts={key: replacement}, sync_level="write")
    missing = search("--artifact", "reviewed")
    assert missing.returncode == 2
    assert "SourceRevisionChanged" in missing.stdout + missing.stderr
    binding["principals"] = ["other"]
    hidden = search("--artifact", "reviewed")
    assert hidden.returncode == 1, (hidden.stdout, hidden.stderr)
