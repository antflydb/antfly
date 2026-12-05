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
import os
import subprocess
import time
from pathlib import Path

import pytest
from helpers import wait_until
from test_artifacts import _pdf_from_objects, _query_source_ids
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
            "producer": {
                "type": "document_extraction",
                # The complete expected page is the single seven-letter fixture word.
                "config": {"native_text": {"quality": {"min_chars": 7}}},
            },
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


def corrected_xref(data):
    body, footer = data.rsplit(b"startxref\n", 1)
    offset = int(footer.splitlines()[0])
    return body + f"startxref\n{offset + 1}\n%%EOF\n".encode()


@pytest.mark.reuse_antfly_process
def test_pdf_xref_layouts_publish_current_searchable_text(stateful_api, tmp_path):
    api = stateful_api
    table = f"xref_{time.time_ns()}"
    prefix = f"/tables/{table}"
    index = "document_units_text"
    layouts = {"table", "stream", "hybrid", "incremental", "corrected"}
    fixtures = Path(__file__).resolve().parents[2] / "lib/pdf/testdata"
    create_pdf_table(api, table)
    docs = {}
    for layout in layouts:
        filename = f"xref-{layout}.pdf"
        if layout == "corrected":
            pdf = corrected_xref((fixtures / "xref-incremental.pdf").read_bytes())
        else:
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
        return set(_query_source_ids(result))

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
        assert page["provenance"]["native_text_diagnostics"].get(
            "startxref_corrected", False
        ) == (layout == "corrected")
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
        pdf = _pdf_from_objects(objects)
        if broken:
            pdf = corrected_xref(pdf)
        api.batch_write(
            table,
            inserts={
                "sample": {
                    "url": "data:application/pdf;base64,"
                    + base64.b64encode(pdf).decode(),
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

    def page_ids(*, corrected):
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
        for hit in hits:
            diagnostics = hit["_source"]["provenance"]["native_text_diagnostics"]
            assert diagnostics.get("startxref_corrected", False) == corrected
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
    before = page_ids(corrected=True)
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
    assert page_ids(corrected=False) == before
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
    recipe["producer"]["config"]["ocr"] = {
        "mode": "auto",
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base",
            "api_url": pdf_ocr_e2e_server.reader_api_url,
        },
    }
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


@pytest.mark.reuse_antfly_process
def test_multilingual_page_through_index_and_grep(stateful_api, tmp_path, monkeypatch):
    api = stateful_api
    table = f"multilingual_{time.time_ns()}"
    create_pdf_table(api, table)
    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[3] / "scripts/bench/pdf")
    )
    from page_fixtures import multilingual_page

    pdf = multilingual_page(untagged=True)
    api.batch_write(
        table,
        inserts={
            "logical": {
                "url": "data:application/pdf;base64," + base64.b64encode(pdf).decode(),
                "filename": "logical.pdf",
                "original_url": "gs://fixture/logical.pdf",
                "version": "1",
                "indexed_at": 1700000000,
                "metadata": {},
                "permissions": {"public": False, "readers": ["user:test"]},
            }
        },
        sync_level="write",
    )
    config = grep_config(api, table, tmp_path)

    def indexed(term):
        response = api.query_table(
            table,
            {
                "full_text_index": "document_units_text",
                "full_text_search": {"match": term, "field": "text"},
                "limit": 2,
            },
        )
        return _query_source_ids(response)

    for term in ("עברית", "العربية", "Invoice"):
        assert wait_until(
            lambda term=term: indexed(term) == ["logical"], timeout_s=60
        ), term
    for literal in (
        "עברית (A12) العربية 𐐷 cafe\u0301",
        "Invoice 391.62",
        "café",
        "TOTAL",
        "cafe\u0301",
        "TOTAL TOTAL",
    ):
        proc = subprocess.run(
            [
                grep_binary(),
                "--no-config",
                "--table-config",
                str(config),
                "--json",
                "-Fx",
                literal,
            ],
            capture_output=True,
            check=False,
            text=True,
            timeout=30,
        )
        assert proc.returncode == 0, (proc.stdout, proc.stderr)
        events = [json.loads(line) for line in proc.stdout.splitlines()]
        [match] = [event for event in events if event["type"] == "match"]
        assert match["source"]["location"]["page_number"] == 1
        assert events[-1]["stats"]["coverage_complete"]


@pytest.mark.skipif(
    not os.getenv("ANTFLY_PDF_BENCH_BIN"), reason="requires lib-pdf-bench and pypdf"
)
@pytest.mark.reuse_antfly_process
def test_tagged_order_retrieves_heading_and_amount_in_same_chunk(
    stateful_api, tmp_path, monkeypatch
):
    binary = os.environ["ANTFLY_PDF_BENCH_BIN"]
    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[3] / "scripts/bench/pdf")
    )
    from page_fixtures import tagged_page
    from qualify_pages import analyze
    from tagged_order_trial import tagged_order

    reader, native = analyze(binary, tmp_path, "accounts", tagged_page("complete"))
    candidate, status = tagged_order(reader, reader.pages[0], native)
    assert status == "accepted"
    docs = {}
    for name, analysis in (("page", native), ("tagged", candidate)):
        # Same two-run chunker on both arms. The only variable is run order.
        runs = sorted(analysis["runs"], key=lambda r: r["span"]["start"])
        for n in range(0, len(runs), 2):
            chunk = runs[n : n + 2]
            docs[f"{name}-{n}"] = {
                "body": " ".join(r["text"] for r in chunk),
                "page_number": 1,
                "regions": [r["bbox"] for r in chunk],
            }
            for r in chunk:
                span = r["span"]
                assert (
                    analysis["text"].encode()[span["start"] : span["end"]]
                    == r["text"].encode()
                )
    table = f"tagged_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=1)
    stateful_api.batch_write(table, inserts=docs, sync_level="full_text")
    for term, other_term, number, key in (
        ("West", "East", "1042.75", "tagged-0"),
        ("East", "West", "391.62", "tagged-2"),
    ):
        result = stateful_api.query_table(
            table,
            {
                "full_text_search": {
                    "query": f'body:"{term} account" AND body:"{term} balance"'
                },
                "fields": ["body", "regions", "page_number"],
                "limit": 8,
            },
        )
        [hit] = result["responses"][0]["hits"]["hits"]
        assert hit["_id"] == key
        assert hit["_source"]["page_number"] == 1
        assert len(hit["_source"]["regions"]) == 2
        assert (
            number in hit["_source"]["body"]
            and other_term not in hit["_source"]["body"]
        )


@pytest.mark.skipif(
    not os.getenv("ANTFLY_PDF_ROUTE_MANIFEST"),
    reason="requires local labeled corpus pages",
)
@pytest.mark.reuse_antfly_process
def test_labeled_corpus_auto_routing(stateful_api, pdf_ocr_e2e_server):
    """Capture actual selection without sending the private images to a remote reader."""
    from test_artifacts import _document_units_asset_enrichment, _manifest_ready

    path = Path(os.environ["ANTFLY_PDF_ROUTE_MANIFEST"])
    pages = json.loads(path.read_text())["pages"]
    table = f"reader_trial_{time.time_ns()}"
    api = stateful_api
    api.create_table(table, num_shards=1)
    recipe = _document_units_asset_enrichment()
    recipe["producer"]["config"]["ocr"] = {
        "mode": "auto",
        "render": {"dpi": 72},
        "reader": {
            "provider": "antfly",
            "model": "antflydb/Florence-2-base",
            "api_url": pdf_ocr_e2e_server.reader_api_url,
        },
    }
    api.put(f"/tables/{table}/artifacts/document_units_v1/enrichment", recipe)
    for page in pages:
        data = (path.parent / page["pdf"]).read_bytes()
        doc = {
            "filename": "input.pdf",
            "mime_type": "application/pdf",
            "version": "1",
            "url": "data:application/pdf;base64," + base64.b64encode(data).decode(),
        }
        api.batch_write(table, inserts={page["id"]: doc}, sync_level="write")
        result = wait_until(
            lambda key=page["id"]: _manifest_ready(api, table, key), timeout_s=90
        )
        assert result and result["ocr_attempted_count"] == int(
            page["observed_auto_route"] == "full"
        ), (page["id"], result)


@pytest.mark.skipif(
    not (os.getenv("ANTFLY_PDF_TAGGED_1040") and os.getenv("ANTFLY_PDF_BENCH_BIN")),
    reason="requires the pinned 2024 Form 1040, lib-pdf-bench and pypdf",
)
@pytest.mark.reuse_antfly_process
def test_tagged_form_fallback_keeps_search_and_citations(
    stateful_api, tmp_path, monkeypatch
):
    import hashlib

    binary = os.environ["ANTFLY_PDF_BENCH_BIN"]
    path = Path(os.environ["ANTFLY_PDF_TAGGED_1040"])
    assert (
        hashlib.sha256(path.read_bytes()).hexdigest()
        == "0a7a54354283044cb41373c6faabfa50955d44bdf91b4b76fa1ca2bf13f6d718"
    )
    from pypdf import PdfReader

    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[3] / "scripts/bench/pdf")
    )
    from tagged_order_trial import tagged_order

    reader = PdfReader(path)
    report = tmp_path / "analysis.json"
    subprocess.run(
        [binary, "dump-analysis", path, report, "page"], check=True, timeout=30
    )
    native = json.loads(report.read_text())["pages"]
    docs = {}
    for n, (page, original) in enumerate(zip(reader.pages, native, strict=True), 1):
        candidate, reason = tagged_order(reader, page, original)
        assert reason != "accepted" and candidate is original
        for order, result in (("native", original), ("trial", candidate)):
            docs[f"{order}-{n}"] = {"body": result["text"], "page_number": n}
    table = f"tax_form_{time.time_ns()}"
    stateful_api.create_table(table, num_shards=1)
    stateful_api.batch_write(table, inserts=docs, sync_level="full_text")
    for phrase, page_no in (
        ("Individual Income Tax Return", 1),
        ("Under penalties of perjury", 2),
    ):
        hits = stateful_api.query_table(
            table,
            {
                "full_text_search": {"query": f'body:"{phrase}"'},
                "fields": ["page_number"],
                "limit": 4,
            },
        )["responses"][0]["hits"]["hits"]
        assert {hit["_id"] for hit in hits} == {f"native-{page_no}", f"trial-{page_no}"}
        assert all(hit["_source"]["page_number"] == page_no for hit in hits)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_PDF_TAGGED_WORD") or not os.getenv("ANTFLY_PDF_BENCH_BIN"),
    reason="requires pinned W3C PDF and native benchmark",
)
@pytest.mark.reuse_antfly_process
def test_tagged_page_seed_reaches_native_chunks_and_search(
    stateful_api, tmp_path, monkeypatch
):
    import hashlib

    from test_artifacts import _manifest_ready, _provision_artifact_full_text

    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[3] / "scripts/bench/pdf")
    )
    from page_fixtures import tagged_page
    from qualify_pages import analyze
    from tagged_order_trial import tagged_order

    api = stateful_api
    table = f"tagged_chunks_{time.time_ns()}"
    api.create_table(table, num_shards=1)
    _provision_artifact_full_text(api, table, chunk_size=40)
    word = Path(os.environ["ANTFLY_PDF_TAGGED_WORD"]).read_bytes()
    assert (
        hashlib.sha256(word).hexdigest()
        == "9a3a38c444fa165d2b33af41fb2c90502c52def5c560f5d543afe01d937d6e80"
    )
    for key, data, literal in (
        ("word", word, "2. Nulla malesuada"),
        ("accounts", tagged_page("complete"), "1042.75"),
        ("native", tagged_page("complete"), "1042.75"),
        ("fallback", tagged_page("loose"), "Loose footnote 17"),
    ):
        r, native = analyze(os.environ["ANTFLY_PDF_BENCH_BIN"], tmp_path, key, data)
        candidate, status = tagged_order(r, r.pages[0], native)
        if key == "fallback":
            assert candidate is native
        else:
            assert status == "accepted"
        if key == "native":
            candidate = native
        text = candidate["text"]
        start = text.encode().index(literal.encode())
        end = start + len(literal.encode())
        spans = [r for r in candidate["runs"] if r["span"]]
        regions = [
            {"span": [s["span"]["start"], s["span"]["end"]], "bbox": s["bbox"]}
            for s in spans
        ]
        hits = [s for s in regions if s["span"][0] < end and s["span"][1] > start]
        assert hits
        if key == "accounts":
            assert text.index("West account") < start < text.index("East account")
        if key == "word":
            assert all(s["bbox"][0] > 300 for s in hits)
        unit = {
            "page_number": 1,
            "text": text,
            "page_bbox": list(map(float, r.pages[0].mediabox)),
            "text_regions": regions,
        }
        doc = {
            "filename": key + ".pdf",
            "version": "1",
            "mime_type": "application/pdf",
            "url": "data:application/pdf;base64," + base64.b64encode(data).decode(),
            "_artifacts": {
                "document_units_v1": {"value": {"partial": True, "units": [unit]}}
            },
        }
        written = api.batch_write(table, inserts={key: doc}, sync_level="write")
        assert all(
            item.get("outcome") == "accepted" for item in written.get("seeds", [])
        ), written
        manifest = wait_until(
            lambda key=key: _manifest_ready(api, table, key), timeout_s=20
        )
        assert manifest, written
        term = {
            "word": "malesuada",
            "accounts": "West",
            "native": "West",
            "fallback": "Loose",
        }[key]

        def matching_chunks(key=key, term=term):
            response = api.query_table(
                table,
                {
                    "full_text_search": {"field": "text", "match": term},
                    "fields": ["text"],
                    "limit": 20,
                },
            )
            return [
                hit["_source"]["text"]
                for hit in response["responses"][0]["hits"]["hits"]
                if hit.get("hierarchy", {}).get("parent_doc_key") == key
            ]

        chunks = wait_until(matching_chunks, timeout_s=30)
        assert chunks, manifest
        query = {
            "fields": ["text", "provenance"],
            "hierarchy": {
                "children": {"parent": {"level": "source", "id": key}, "level": "unit"}
            },
            "order_by": [{"field": "_hierarchy.position"}, {"field": "_id"}],
            "limit": 2,
        }
        [published] = [
            hit["_source"]
            for hit in api.query_table(table, query)["responses"][0]["hits"]["hits"]
        ]
        assert published["provenance"]["page_number"] == 1
        assert published["text"] == text
        by_span = {
            tuple(s["span"]): s["bbox"] for s in published["provenance"]["text_regions"]
        }
        for region in hits:
            assert by_span[tuple(region["span"])] == pytest.approx(region["bbox"])
        if key == "word":
            assert any(literal in c for c in chunks), chunks
            owners = r.trailer["/Root"]["/StructTreeRoot"]["/ParentTree"]["/Nums"][
                1
            ].get_object()
            # A reverse binding in an otherwise empty MCID slot also
            # contradicts the leaf tree, even when every painted leaf matches.
            from pypdf.generic import NullObject

            hole = next(
                i for i, owner in enumerate(owners) if isinstance(owner, NullObject)
            )
            empty = owners[hole]
            owners[hole] = owners[0]
            declined, reason = tagged_order(r, r.pages[0], native)
            assert reason != "accepted" and declined is native
            owners[hole] = empty
            owners[0] = owners[1]
            declined, reason = tagged_order(r, r.pages[0], native)
            assert reason != "accepted" and declined is native
        if key == "fallback":
            assert any("Loose" in c for c in chunks), chunks
        if key == "native":
            assert not any("West account" in c and "1042.75" in c for c in chunks)
        if key == "accounts":
            assert any("West account" in c and "1042.75" in c for c in chunks)
