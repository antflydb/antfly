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

"""Native ordinary-table catalog contracts; no Cloud or ingestion service needed."""

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BINARY = str(Path(sys.argv.pop(1)).resolve())


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.mode = "complete"
        self.content_uri = "s3://docs/manual.txt"
        self.pages = []
        self.content_requests = []
        self.content_source_ids = []
        self.file_catalog = None
        self.records = []
        for i in range(70):
            identity = str(uuid.UUID(int=i + 1))
            self.records.append(
                {
                    "_id": identity,
                    "_source": {
                        "version": 1,
                        "doc_type": "source_catalog",
                        "document_version": 1,
                        "published_revision": "inventory-1",
                        "source": {
                            "id": identity,
                            "alias": "manuals" if i == 0 else f"other-{i}",
                            "table": "documents",
                            "document_field": "grep",
                            "filter": {"equals": identity, "field": "source_id"},
                            "status": "searchable",
                            "valid_until": int(time.time()) + 900,
                        },
                    },
                }
            )
        test = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def reply(self, status, value):
                raw = json.dumps(value).encode()
                self.send_response(status)
                if test.mode == "changed_protocol" and len(test.pages) == 2:
                    self.send_header("X-Antfly-Subject", "reader")
                    self.send_header("X-Antfly-Catalog-Access", "proof")
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                if self.path.startswith("/sources/v1/search/catalog?"):
                    if self.headers.get("Authorization") != "Bearer source-token":
                        return self.reply(403, {})
                    return self.reply(
                        200,
                        {
                            "revision": "r1",
                            "data": [
                                {
                                    "id": test.service_id,
                                    "name": "engineering",
                                    "mode": "indexed",
                                    "status": "searchable",
                                    "provider": "local",
                                }
                            ],
                        },
                    )
                if self.path != "/db/v1/tables/documents/indexes/full_text_index_v0":
                    return self.reply(404, {})
                self.reply(
                    200,
                    {
                        "status": {
                            "replay_applied_sequence": 3,
                            "replay_target_sequence": 9,
                        }
                    },
                )

            def do_POST(self):
                if self.headers.get("Authorization") != "Bearer table-token":
                    self.reply(403, {})
                    return
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path == "/db/v1/tables/antfly_sources/query":
                    test.pages.append(body)
                    if test.mode == "unauthorized":
                        self.reply(403, {})
                        return
                    if body.get("remote_snapshot") and test.mode == "failed":
                        self.reply(503, {})
                        return
                    after = body.get("search_after", [""])[0]
                    rows = test.records
                    selected = body.get("query", {}).get("doc_id", {}).get("ids")
                    if selected:
                        selected_id = selected[0]
                        rows = [row for row in rows if row["_id"] == selected_id]
                    hits = [row for row in rows if row["_id"] > after][: body["limit"]]
                    snapshot = (
                        "changed" if after and test.mode == "changed" else "catalog-1"
                    )
                    self.reply(
                        200,
                        {
                            "responses": [
                                {
                                    "status": 200,
                                    "remote_snapshot": snapshot,
                                    "hits": {"hits": hits},
                                }
                            ]
                        },
                    )
                    return
                if self.path != "/db/v1/tables/documents/query":
                    self.reply(404, {})
                    return
                if (
                    test.mode == "direct_helper"
                    and self.headers.get("X-Antfly-Source-Access") != "local-proof"
                ):
                    return self.reply(409, {})
                test.content_requests.append(body)
                test.content_source_ids.append(self.headers.get("X-Antfly-Source-ID"))
                if not body.get("remote_snapshot"):
                    if test.mode == "syncing_before_snapshot":
                        test.records[0]["_source"]["source"]["status"] = "syncing"
                    elif test.mode in (
                        "file_principals",
                        "file_duplicate",
                        "file_empty_revision",
                    ):
                        value = json.loads(test.file_catalog.read_text())
                        value["sources"][0]["valid_until"] += 900
                        if test.mode == "file_principals":
                            value["principals"] = ["user:other"]
                        elif test.mode == "file_duplicate":
                            value["sources"].append(dict(value["sources"][0]))
                        test.file_catalog.write_text(json.dumps(value))
                    elif test.mode == "file_syncing_before_snapshot":
                        value = json.loads(test.file_catalog.read_text())
                        value["sources"][0]["status"] = "syncing"
                        test.file_catalog.write_text(json.dumps(value))
                    elif test.mode == "renewed_before_snapshot":
                        test.records[0]["_source"]["source"]["valid_until"] += 900
                    elif test.mode == "shortened_before_snapshot":
                        test.records[0]["_source"]["source"]["valid_until"] -= 60
                    elif test.mode == "republished_before_snapshot":
                        test.records[0]["_source"]["published_revision"] = "inventory-2"
                identity = test.records[0]["_id"]
                hits = (
                    []
                    if body.get("search_after")
                    else [
                        {
                            "_id": "item-1",
                            "_sort": ["item-1"],
                            "_source": {
                                "grep": {
                                    "version": 1,
                                    "uri": test.content_uri,
                                    "path": "manual.txt",
                                    "content": "retry budget\n",
                                    "revision": "content-1",
                                    "indexed_at": 1,
                                    "permissions": {"public": True, "readers": []},
                                    "metadata": {"source_id": identity},
                                }
                            },
                        }
                    ]
                )
                self.reply(
                    200,
                    {
                        "responses": [
                            {
                                "status": 200,
                                "remote_snapshot": "content-1",
                                "hits": {"hits": hits},
                            }
                        ]
                    },
                )

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.stop_server)
        self.endpoint = f"http://127.0.0.1:{self.server.server_port}/db/v1"

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def search(self, *flags):
        return self.invoke("--source", "manuals", *flags, "retry budget")

    def invoke(self, *flags):
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("GREPAF_") and key != "RIPGREP_CONFIG_PATH"
        }
        env.update(
            GREPAF_CONFIG_PATH="",
            RIPGREP_CONFIG_PATH="",
            GREPAF_TABLE_TOKEN="table-token",
            PATH=self.temp.name,
        )
        return subprocess.run(
            [
                BINARY,
                *(
                    ["--catalog", str(self.file_catalog)]
                    if self.file_catalog
                    else ["--url", self.endpoint]
                ),
                *flags,
            ],
            env=env,
            check=False,
            capture_output=True,
            timeout=15,
        )

    def test_exact_selection_uses_service_ids_only(self):
        self.service_id = self.records[0]["_id"]
        env = {
            "HOME": self.temp.name,
            "ANTFLY_URL": self.endpoint,
            "ANTFLY_TOKEN": "table-token",
            "ANTFLY_SOURCES_URL": self.endpoint.replace("/db/v1", "/sources/v1"),
            "ANTFLY_SOURCES_TOKEN": "source-token",
        }

        def search(selector):
            return subprocess.run(
                [BINARY, "--source", selector, "retry budget"],
                check=False,
                env=env,
                capture_output=True,
                timeout=15,
            )

        for selector in ("engineering", "all"):
            self.pages.clear()
            self.content_requests.clear()
            result = search(selector)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(self.content_requests)
            self.assertTrue(
                all(
                    self.service_id in json.dumps(q["filter_query"])
                    for q in self.content_requests
                )
            )
        self.service_id = "manuals"
        self.pages.clear()
        self.content_requests.clear()
        result = search("engineering")
        self.assertEqual(result.returncode, 2)
        self.assertIn(b"DiscoveryChanged", result.stderr)
        self.assertFalse(self.content_requests)

    def test_listing_reads_the_self_hosted_catalog_snapshot_only(self):
        result = self.invoke("sources", "--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            [row["id"] for row in json.loads(result.stdout)],
            [row["_id"] for row in self.records],
        )
        self.assertEqual(len(self.pages), 2)
        self.assertFalse(self.content_requests)

    def test_legacy_media_identity_participates_in_listing_and_all_selection(self):
        self.records = self.records[:2]
        media = self.records[-1]["_source"]
        media["document_version"] = 2
        media["source"].update(document_version=2, publication="media", alias="all")
        path = Path(self.temp.name) / "catalog.json"
        path.write_text(
            json.dumps(
                {
                    "version": 2,
                    "endpoint": self.endpoint,
                    "sources": [
                        row["_source"]["source"] for row in reversed(self.records)
                    ],
                }
            )
        )
        for self.file_catalog in (None, path):
            with self.subTest(catalog=self.file_catalog):
                listing = self.invoke("sources", "--json")
                self.assertEqual(listing.returncode, 0, listing.stderr)
                self.assertEqual(
                    [row["id"] for row in json.loads(listing.stdout)],
                    [row["_id"] for row in self.records],
                )
                result = self.invoke("--source", "all", "--files")
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(b"sources", result.stderr)
                self.assertFalse(self.content_requests)

    def test_catalog_output_limit_is_atomic_and_includes_delimiters(self):
        for flags in ([], ["--json"]):
            with self.subTest(flags=flags):
                args = ["sources", *flags]
                full = self.invoke(*args)
                self.assertEqual(full.returncode, 0, full.stderr)
                size = len(full.stdout)
                exact = self.invoke(*args, "--max-output-bytes", str(size))
                self.assertEqual(exact.returncode, 0, exact.stderr)
                self.assertEqual(exact.stdout, full.stdout)
                limited = self.invoke(*args, "--max-output-bytes", str(size - 1))
                self.assertEqual(limited.returncode, 2, limited.stderr)
                self.assertIn(b"OutputBudgetExceeded", limited.stderr)
                self.assertEqual(limited.stdout, b"")
                self.assertFalse(self.content_requests)

    def test_doctor_checks_every_page_and_reports_lag(self):
        env = {
            "HOME": self.temp.name,
            "ANTFLY_URL": self.endpoint,
            "ANTFLY_TOKEN": "table-token",
        }
        for status, code in (("searchable", 0), ("syncing", 2)):
            self.records[-1]["_source"]["source"]["status"] = status
            result = subprocess.run(
                [BINARY, "doctor"],
                env=env,
                check=False,
                capture_output=True,
                timeout=15,
            )
            self.assertEqual(result.returncode, code, result.stderr)
            if code:
                self.assertIn(b"SourceNotSearchable", result.stderr)
                self.assertIn(b"full-text replay behind at 3/9", result.stderr)
            else:
                self.assertIn(b"70 searchable sources", result.stderr)
        self.assertFalse(self.content_requests)

    def test_direct_snapshot_cannot_switch_to_managed_discovery(self):
        self.mode = "changed_protocol"
        result = subprocess.run(
            [BINARY, "sources"],
            env={
                "HOME": self.temp.name,
                "ANTFLY_URL": self.endpoint,
                "ANTFLY_TOKEN": "table-token",
            },
            check=False,
            capture_output=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn(b"DiscoveryChanged", result.stderr)
        self.assertFalse(result.stdout)

    def test_standard_connection_and_current_profile(self):
        home = Path(self.temp.name)
        env = {
            "HOME": str(home),
            "ANTFLY_URL": self.endpoint,
            "ANTFLY_TOKEN": "table-token",
        }
        result = subprocess.run(
            [BINARY, "sources", "--json"],
            env=env,
            check=False,
            capture_output=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(json.loads(result.stdout)), len(self.records))
        root = home / ".config" / "antfly"
        (root / "profiles").mkdir(parents=True)
        (root / "sources").mkdir()
        (root / "sources" / "sources.json").write_text(
            json.dumps({"endpoint": self.endpoint, "principals": ["local:reader"]})
        )
        self.mode = "direct_helper"
        self.records[0]["_source"]["source"]["access_id"] = "local-proof"
        (root / "current").write_text("demo\n")
        (root / "profiles" / "demo.json").write_text(
            json.dumps(
                {
                    "url": self.endpoint,
                    "credential_command": [
                        sys.executable,
                        "-c",
                        'print(\'{"token":"table-token"}\')',
                    ],
                }
            )
        )
        result = subprocess.run(
            [BINARY, "--source", "manuals", "retry budget"],
            env={"HOME": str(home)},
            check=False,
            capture_output=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(b"retry budget", result.stdout)

    def test_discovers_complete_snapshot_without_cloud_or_file(self):
        result = self.search()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(b"retry budget", result.stdout)
        self.assertEqual(len(self.pages), 3)
        for page in self.pages[:2]:
            policy = page["execution"]["value_verification"]
            self.assertTrue(policy["allow_scan"])
            self.assertEqual(policy["max_documents"], 10000)
            self.assertEqual(policy["max_bytes"], 32 * 1024 * 1024)
        selected = self.pages[2]
        self.assertEqual(
            selected["query"], {"doc_id": {"ids": [self.records[0]["_id"]]}}
        )
        self.assertFalse(selected["execution"]["value_verification"]["allow_scan"])
        self.assertEqual(self.pages[1]["remote_snapshot"], "catalog-1")
        self.assertEqual(self.pages[1]["search_after"], [self.records[63]["_id"]])
        self.assertIn(
            self.records[0]["_id"], json.dumps(self.content_requests[0]["filter_query"])
        )

    def test_original_pdf_citation_keeps_generation_and_page(self):
        self.content_uri = "gs://original/manual.pdf?generation=42#page=12"
        result = self.search("--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(self.content_uri.encode(), result.stdout)

    def test_physical_row_scope_in_file_and_table_catalogs(self):
        source = self.records[0]["_source"]["source"]
        logical_id = source["id"]
        row_source_id = str(uuid.UUID(int=100))
        source["row_source_id"] = row_source_id
        source["filter"] = {
            "conjuncts": [
                {"field": "source_id", "equals": row_source_id},
                {"field": "doc_type", "equals": "source_item"},
            ]
        }
        self.file_catalog = Path(self.temp.name) / "catalog.json"
        self.file_catalog.write_text(
            json.dumps(
                {
                    "version": 2,
                    "endpoint": self.endpoint,
                    "sources": [dict(source, published_revision="inventory-1")],
                }
            )
        )
        for catalog in (self.file_catalog, None):
            with self.subTest(catalog=catalog):
                self.file_catalog = catalog
                self.content_requests.clear()
                self.content_source_ids.clear()
                result = self.search()
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(b"retry budget", result.stdout)
                self.assertTrue(self.content_source_ids)
                self.assertTrue(
                    all(value == logical_id for value in self.content_source_ids)
                )
                self.assertIn(
                    row_source_id,
                    json.dumps(self.content_requests[0]["filter_query"]),
                )
        source["filter"]["conjuncts"][0]["equals"] = logical_id
        result = self.search()
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn(b"InvalidSourceCatalog", result.stderr)

    def test_lease_extension_preserves_unchanged_publication(self):
        self.mode = "renewed_before_snapshot"
        result = self.search()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(result.stdout)

    def test_publication_changes_before_snapshot_fail_without_output(self):
        for mode, error in (
            ("syncing_before_snapshot", b"SourceNotSearchable"),
            ("republished_before_snapshot", b"SourcePublicationChanged"),
            ("shortened_before_snapshot", b"SourcePublicationChanged"),
        ):
            with self.subTest(mode=mode):
                self.mode = mode
                self.records[0]["_source"]["source"]["status"] = "searchable"
                self.records[0]["_source"]["published_revision"] = "inventory-1"
                result = self.search()
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(error, result.stderr)
                self.assertEqual(result.stdout, b"")

    def test_extension_requires_the_same_authority_and_unique_revision(self):
        self.file_catalog = Path(self.temp.name) / "catalog.json"
        for mode, reason in (
            ("file_principals", b"SourceAccessChanged"),
            ("file_duplicate", b"DuplicateSourceID"),
            ("file_empty_revision", b"SourcePublicationChanged"),
        ):
            with self.subTest(mode=mode):
                self.mode = mode
                source = dict(self.records[0]["_source"]["source"])
                source["published_revision"] = (
                    "" if mode == "file_empty_revision" else "v1"
                )
                value = {
                    "version": 2,
                    "endpoint": self.endpoint,
                    "sources": [source],
                    "principals": [],
                }
                self.file_catalog.write_text(json.dumps(value))
                result = self.search()
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(reason, result.stderr)
                self.assertEqual(result.stdout, b"")

    def test_file_catalog_is_checked_after_content_snapshot(self):
        self.file_catalog = Path(self.temp.name) / "catalog.json"
        source = dict(self.records[0]["_source"]["source"])
        source["published_revision"] = "publication-1"
        value = {
            "version": 2,
            "endpoint": self.endpoint,
            "sources": [source],
            "principals": [],
        }
        self.file_catalog.write_text(json.dumps(value))
        result = self.search()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.mode = "file_syncing_before_snapshot"
        result = self.search()
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn(b"SourceNotSearchable", result.stderr)
        self.assertEqual(result.stdout, b"")

    def test_partial_changed_or_unauthorized_discovery_never_searches(self):
        for mode in ("changed", "failed", "unauthorized"):
            with self.subTest(mode=mode):
                self.mode = mode
                result = self.search()
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertFalse(self.content_requests)

    def test_invalid_publication_and_expired_lease_never_search(self):
        record = self.records[0]["_source"]
        for mutation, error in (
            ("version", b"InvalidSourceCatalog"),
            ("revision", b"InvalidSourceCatalog"),
            ("lease", b"SourceNotSearchable"),
        ):
            with self.subTest(mutation=mutation):
                record["version"] = 2 if mutation == "version" else 1
                record["published_revision"] = (
                    "" if mutation == "revision" else "inventory-1"
                )
                record["source"]["valid_until"] = (
                    1 if mutation == "lease" else int(time.time()) + 900
                )
                result = self.search()
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(error, result.stderr)
                self.assertFalse(self.content_requests)


if __name__ == "__main__":
    unittest.main()
