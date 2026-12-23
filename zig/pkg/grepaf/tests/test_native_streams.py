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

"""Black-box stream contracts; real native extraction lives in sources' E2E test."""

import io
import json
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BINARY = str(Path(sys.argv.pop(1)).resolve())


class NativeStreams(unittest.TestCase):
    def setUp(self):
        self.complete = True
        self.complete_by_artifact = {}
        self.queryable = True
        self.incarnation = "index-1"
        self.binary = False
        self.revision = 1
        self.lag = 0
        self.index_timestamp = {"indexed_at": 1793740000}
        self.wrong_field = False
        self.requests = []
        self.member_hint_status = 200
        self.hint_status = 200
        self.hint_parent = None
        self.parent_filter_status = 200
        self.ignore_parent_filter = False
        self.filtered_snapshot = "retained-1"
        self.parent_ids = ["recording"]
        self.readers = ["user:self"]
        owner = self

        def project(records, body):
            if "fields" not in body:
                return
            for row in records:
                projected = {}
                for path in body["fields"]:
                    value = row["_source"]
                    parts = path.split(".")
                    for part in parts:
                        if not isinstance(value, dict) or part not in value:
                            break
                        value = value[part]
                    else:
                        target = projected
                        for part in parts[:-1]:
                            target = target.setdefault(part, {})
                        target[parts[-1]] = value
                row["_source"] = projected

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def reply(self, body, status=200):
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                owner.requests.append(("GET", self.path))
                artifact = "summary" if self.path.endswith("summary_text") else "speech"
                config = {
                    "type": "full_text",
                    "sources": [
                        {
                            "artifact": artifact,
                            **({"field": "text"} if artifact == "speech" else {}),
                        }
                    ],
                }
                if owner.wrong_field:
                    config["sources"][0]["field"] = "different_text"
                self.reply(
                    {
                        "config": config,
                        "status": {
                            "milestones": {"queryable": {"reached": owner.queryable}},
                            "readiness_state": "ready"
                            if owner.queryable
                            else "pending",
                            "incarnation": owner.incarnation,
                            "target_revision": owner.revision,
                            "published_revision": owner.revision - owner.lag,
                            "sources": [
                                {
                                    "artifact": artifact,
                                    "complete": owner.complete_by_artifact.get(
                                        artifact, owner.complete
                                    ),
                                }
                            ],
                        },
                    }
                )

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.requests.append(("POST", body))
                parent = {
                    "source": {
                        "uri": "gs://originals/interview.wav",
                        "path": "interview.wav",
                        "revision": "recording-7",
                        **owner.index_timestamp,
                    },
                    "permissions": {"public": False, "readers": owner.readers},
                    "metadata": {},
                }
                if owner.binary:
                    parent["content"] = {"resource": {"type": "source"}}
                children = body.get("hierarchy", {}).get("children")
                if "full_text_search" in body:
                    if owner.hint_status != 200:
                        self.reply({"error": "index unavailable"}, owner.hint_status)
                        return
                    hits = []
                    if owner.hint_parent:
                        # Stale lexical text must never satisfy the exact matcher.
                        hits.append(
                            {
                                "hierarchy": {"parent_doc_key": owner.hint_parent},
                                "_source": {"text": "fabricated"},
                            }
                        )
                    self.reply({"responses": [{"status": 200, "hits": {"hits": hits}}]})
                    return
                if children is None:
                    if "filter_query" in body and owner.parent_filter_status != 200:
                        self.reply(
                            {"error": "filtered lookup failed"},
                            owner.parent_filter_status,
                        )
                        return
                    after = (body.get("search_after") or [""])[0]
                    ids = body.get("filter_query", {}).get("ids")
                    records = [
                        {"_id": key, "_sort": [key], "_source": parent}
                        for key in owner.parent_ids
                        if key > after
                        and (ids is None or owner.ignore_parent_filter or key in ids)
                    ][: body["limit"]]
                    query = json.dumps(body.get("query"))
                    if (
                        owner.binary
                        and "content.text" in query
                        and "content.resource.type" not in query
                    ):
                        records = []
                    project(records, body)
                    self.reply(
                        {
                            "responses": [
                                {
                                    "status": 200,
                                    "remote_snapshot": (
                                        owner.filtered_snapshot
                                        if ids is not None
                                        else "retained-1"
                                    ),
                                    "hits": {"hits": records},
                                }
                            ]
                        }
                    )
                    return
                if children.get("literal_hint") and owner.member_hint_status != 200:
                    self.reply(
                        {"error": "unsupported literal hint"}, owner.member_hint_status
                    )
                    return
                artifact = children["artifact"]
                records = [
                    {
                        "_id": f"segment-{i}",
                        "_sort": [f"position-{i}", f"segment-{i}"],
                        "_source": {
                            "text": text,
                            "provenance": {
                                "start_time_ms": i * 1000,
                                "end_time_ms": (i + 1) * 1000,
                            },
                        },
                        "hierarchy": {
                            "parent_doc_key": "recording",
                            "revision": "artifact-4",
                            "artifact": {
                                "name": artifact,
                                "kind": "asset",
                                "revision": "member-revision-4",
                                "derivation_revision": "producer-input-3",
                                "unit_id": f"segment-{i}",
                            },
                            "ancestors": {
                                "source": {"id": "recording", "document": parent}
                            },
                        },
                    }
                    for i, text in enumerate(
                        ["Tuesday arrived", "meeting started", "Tuesday ended"]
                    )
                ]
                if "recording" not in children["parent"]["ids"]:
                    records = []
                if artifact == "summary" and records:
                    records = records[:1]
                    records[0]["_source"] = {"$": "Tuesday summary"}
                project(records, body)
                cursor = body.get("search_after")
                start = int(cursor[1].split("-")[-1]) + 1 if cursor else 0
                self.reply(
                    {
                        "responses": [
                            {
                                "status": 200,
                                "remote_snapshot": "retained-1",
                                "hits": {
                                    "hits": records[start : start + body["limit"]]
                                },
                            }
                        ]
                    }
                )

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()
        self.tmp = tempfile.TemporaryDirectory()
        self.config = Path(self.tmp.name) / "tables.json"
        self.config.write_text(
            json.dumps(
                {
                    "version": 1,
                    "endpoint": f"http://127.0.0.1:{self.server.server_port}/db/v1",
                    "principals": ["user:self"],
                    "page_size": 1,
                    "tables": [
                        {
                            "name": "recordings",
                            "fields": {
                                "uri": "source.uri",
                                "path": "source.path",
                                "revision": "source.revision",
                                "indexed_at": "source.indexed_at",
                                "permissions": "permissions",
                                "metadata": "metadata",
                            },
                            "streams": [
                                {
                                    "name": "transcript",
                                    "artifact": "speech",
                                    "index": "speech_text",
                                    "field": "text",
                                    "default": True,
                                    "boundary": "unit",
                                    "purpose": "transcription",
                                },
                                {
                                    "name": "summary",
                                    "artifact": "summary",
                                    "index": "summary_text",
                                    "field": "$",
                                    "default": False,
                                    "generated": True,
                                    "boundary": "record",
                                    "purpose": "summary",
                                },
                            ],
                        }
                    ],
                }
            )
        )

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.tmp.cleanup()

    def cli(self, pattern, *flags):
        return subprocess.run(
            [BINARY, "--table-config", str(self.config), *flags, pattern],
            check=False,
            capture_output=True,
            text=True,
            timeout=20,
        )

    def run_grep(self, pattern, *flags):
        return self.cli(pattern, "--json", *flags)

    def quiet(self, pattern, *flags):
        return self.cli(pattern, "-q", *flags)

    def test_fixed_member_hint_retries_older_server_at_same_authorized_cut(self):
        self.member_hint_status = 422
        self.complete = False
        result = self.cli("Tuesday", "-F")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("Tuesday arrived", result.stdout)
        self.assertIn("Tuesday ended", result.stdout)
        self.assertNotIn("meeting started", result.stdout)
        pages = [
            b
            for method, b in self.requests
            if method == "POST" and b.get("hierarchy", {}).get("children")
        ]
        self.assertGreaterEqual(len(pages), 2)
        self.assertTrue(
            all(
                "literal_hint" not in page["hierarchy"]["children"]
                for page in pages[1:]
            )
        )
        first = pages[0]["hierarchy"]["children"]
        self.assertEqual(first["literal_hint"]["contains"], "Tuesday")
        self.assertNotIn("literal_hint", pages[1]["hierarchy"]["children"])
        self.assertEqual(first["parent"], pages[1]["hierarchy"]["children"]["parent"])
        self.assertEqual(pages[0]["remote_snapshot"], pages[1]["remote_snapshot"])

    def test_fixed_member_hint_respects_request_budget_and_unicode_length(self):
        for pattern, flags in [("Tuesday", ["--max-requests", "10"]), ("水", [])]:
            self.requests.clear()
            result = self.cli(pattern, "-F", *flags)
            self.assertEqual(
                result.returncode, 0 if pattern == "Tuesday" else 1, result.stderr
            )
            children = [
                b["hierarchy"]["children"]
                for method, b in self.requests
                if method == "POST" and b.get("hierarchy", {}).get("children")
            ]
            self.assertTrue(children)
            self.assertFalse(any("literal_hint" in child for child in children))

    def test_fixed_literal_miss_keeps_document_validation_errors(self):
        for flags, failure in [
            (["--max-file-size", "1"], "FileTooBig"),
            (["--sort", "modified"], "IndexedTimestampUnavailable"),
        ]:
            with self.subTest(flags=flags):
                self.requests.clear()
                result = self.cli("absent", "-F", *flags)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(failure, result.stderr)
                children = [
                    body["hierarchy"]["children"]
                    for method, body in self.requests
                    if method == "POST" and body.get("hierarchy", {}).get("children")
                ]
                self.assertTrue(children)
                self.assertFalse(any("literal_hint" in child for child in children))

    def test_scan_only_matches_artifact_text_without_index_hints(self):
        config = json.loads(self.config.read_text())
        config["tables"][0]["scan_only"] = True
        self.config.write_text(json.dumps(config))
        result = self.quiet("Tuesday", "-F")
        self.assertEqual(result.returncode, 0, result.stderr)
        posts = [body for method, body in self.requests if method == "POST"]
        self.assertFalse(any("full_text_search" in body for body in posts))
        children = [
            body["hierarchy"]["children"]
            for body in posts
            if body.get("hierarchy", {}).get("children")
        ]
        self.assertTrue(children)
        self.assertFalse(any("literal_hint" in child for child in children))

    def test_quiet_lexical_hit_verifies_canonical_members_and_coverage(self):
        self.parent_ids = ["earlier", "recording"]
        self.hint_parent = "recording"
        self.complete = False
        for flags in ((), ("--json",)):
            with self.subTest(flags=flags):
                self.requests.clear()
                result = self.quiet("Tuesday", *flags)
                self.assertEqual(result.returncode, 2, result.stderr)
                posts = [b for method, b in self.requests if method == "POST"]
                self.assertEqual(
                    posts[0]["full_text_search"], {"match": "Tuesday", "field": "text"}
                )
                self.assertEqual(posts[0]["limit"], 1)
                self.assertEqual(posts[0]["hierarchy"], {})
                self.assertEqual(posts[0]["fields"], [])
                self.assertEqual(posts[1]["filter_query"]["ids"], ["recording"])
                self.assertEqual(
                    posts[2]["hierarchy"]["children"]["parent"]["ids"], ["recording"]
                )
                self.assertEqual(posts[2]["remote_snapshot"], "retained-1")
                self.assertEqual(len(posts), 3)

    def test_quiet_phrase_candidate_still_checks_the_entire_pattern(self):
        self.hint_parent = "recording"
        for phrase, code in [("TUESDAY ARRIVED", 0), ("TUESDAY FAKE", 1)]:
            with self.subTest(phrase=phrase):
                self.requests.clear()
                result = self.quiet(phrase, "-Fi")
                self.assertEqual(result.returncode, code, result.stderr)
                hint = next(b for method, b in self.requests if method == "POST")
                self.assertEqual(
                    hint["full_text_search"], {"match": "TUESDAY", "field": "text"}
                )

        self.requests.clear()
        result = self.quiet("Tuesday.*arrived")
        self.assertEqual(result.returncode, 0, result.stderr)
        hint = next(b for method, b in self.requests if method == "POST")
        self.assertIn(hint["full_text_search"]["match"], ("Tuesday", "arrived"))

    def test_quiet_lexical_fallback_and_access(self):
        self.parent_ids = ["earlier", "recording"]
        for hint, query, code in [
            (None, "Tuesday", 0),
            ("earlier", "Tuesday", 0),
            ("recording", "fabricated", 1),
            ("missing", "Tuesday", 0),
        ]:
            with self.subTest(hint=hint, query=query):
                self.requests.clear()
                self.hint_parent = hint
                result = self.quiet(query)
                self.assertEqual(result.returncode, code, result.stderr)
                posts = [b for method, b in self.requests if method == "POST"]
                self.assertIn("full_text_search", posts[0])
                parents = [b for b in posts[1:] if "hierarchy" not in b]
                self.assertTrue(any("filter_query" not in b for b in parents))
                if hint:
                    self.assertEqual(parents[1]["remote_snapshot"], "retained-1")
        self.hint_parent = "recording"
        self.readers = ["someone-else"]
        self.requests.clear()
        self.assertEqual(self.quiet("Tuesday").returncode, 1)
        self.assertFalse(
            any(
                "children" in b.get("hierarchy", {})
                for m, b in self.requests
                if m == "POST"
            )
        )

    def test_quiet_index_probe_is_optional_and_preserves_query_scope(self):
        self.hint_status = 422
        self.assertEqual(self.quiet("Tuesday").returncode, 0)
        self.hint_status = 403
        self.requests.clear()
        denied = self.quiet("Tuesday")
        self.assertEqual(denied.returncode, 2)
        self.assertIn("IndexAuthorizationFailed", denied.stderr)
        self.assertEqual(sum(m == "POST" for m, _ in self.requests), 1)
        for flags in [
            ("--table-filter", '{"ids":["recording"]}'),
            ("--max-requests", "7"),
        ]:
            self.requests.clear()
            result = self.quiet("Tuesday", *flags)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(
                any("full_text_search" in b for m, b in self.requests if m == "POST")
            )

    def test_quiet_parent_lookup_capability_and_authorization(self):
        self.hint_parent = "recording"
        for status, expected in [(422, 0), (403, 2)]:
            with self.subTest(status=status):
                self.requests.clear()
                self.parent_filter_status = status
                result = self.quiet("Tuesday")
                self.assertEqual(result.returncode, expected, result.stderr)
                posts = [b for m, b in self.requests if m == "POST"]
                self.assertEqual(posts[1]["filter_query"], {"ids": ["recording"]})
                if status == 403:
                    self.assertIn("IndexAuthorizationFailed", result.stderr)
                    self.assertEqual(len(posts), 2)
                else:
                    self.assertNotIn("filter_query", posts[2])

    def test_quiet_unusable_filtered_parent_page_resumes_from_the_start(self):
        self.parent_ids = ["earlier", "recording"]
        self.hint_parent = "recording"
        for ignore, snapshot in [(True, "retained-1"), (False, None)]:
            with self.subTest(ignore=ignore, snapshot=snapshot):
                self.requests.clear()
                self.ignore_parent_filter = ignore
                self.filtered_snapshot = snapshot
                result = self.quiet("Tuesday")
                self.assertEqual(result.returncode, 0, result.stderr)
                posts = [b for m, b in self.requests if m == "POST"]
                self.assertEqual(posts[1]["filter_query"], {"ids": ["recording"]})
                self.assertNotIn("filter_query", posts[2])
                self.assertNotIn("search_after", posts[2])
                self.assertEqual(posts[2].get("remote_snapshot"), snapshot)

    def test_quiet_parent_request_exceeding_page_memory_falls_back(self):
        config = json.loads(self.config.read_text())
        config["max_page_memory"] = 64 * 1024
        self.config.write_text(json.dumps(config))
        # The borrowed key fits in a response. Encoding it into a filtered
        # query can still exhaust the bounded request allocator.
        self.hint_parent = "k" * (48 * 1024)
        result = self.quiet("Tuesday")
        self.assertEqual(result.returncode, 0, result.stderr)
        posts = [b for m, b in self.requests if m == "POST"]
        self.assertIn("full_text_search", posts[0])
        self.assertTrue(
            any("hierarchy" not in b and "filter_query" not in b for b in posts)
        )

    def test_quiet_explicit_request_budget_preserves_exhaustive_miss(self):
        # One readiness check at each end, three parent pages and five member pages.
        self.parent_ids = ["earlier", "recording"]
        result = self.quiet("absent", "--max-requests", "10")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(len(self.requests), 10)

    def test_pagination_identity_and_boundaries(self):
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 0, result.stderr)
        matches = [
            json.loads(row)
            for row in result.stdout.splitlines()
            if json.loads(row)["type"] == "match"
        ]
        self.assertEqual(len(matches), 2, result.stdout)
        self.assertIn('"artifact_key"', result.stdout)
        self.assertIn('"start_time_ms"', result.stdout)
        self.assertIn("recording-7", result.stdout)
        self.assertEqual(self.run_grep("arrived.*meeting", "-U").returncode, 1)
        posts = [body for method, body in self.requests if method == "POST"]
        self.assertTrue(any(body.get("search_after") for body in posts))
        self.assertTrue(
            all(
                body["hierarchy"]["children"]["parent"]["ids"] == ["recording"]
                for body in posts
                if body.get("hierarchy")
            )
        )

    def test_member_query_errors_stop_without_recapturing(self):
        handler = self.server.RequestHandlerClass
        original = handler.do_POST
        requests = []

        def post(request):
            raw = request.rfile.read(int(request.headers["Content-Length"]))
            body = json.loads(raw)
            requests.append(body)
            if body.get("hierarchy", {}).get("children"):
                self.assertEqual(body["remote_snapshot"], "retained-1")
                if enveloped:
                    request.reply({"responses": [{"status": status, "error": code}]})
                else:
                    request.reply({"error": code}, status)
                return
            request.rfile = io.BytesIO(raw)
            return original(request)

        handler.do_POST = post
        for enveloped in (True, False):
            for status, code, expected in (
                (409, "retained_query_snapshot_unavailable", "IndexSnapshotExpired"),
                (409, "document_artifact_publication_failed", "IndexQueryFailed"),
                (403, "forbidden", "IndexAuthorizationFailed"),
            ):
                with self.subTest(enveloped=enveloped, code=code):
                    requests.clear()
                    result = self.run_grep("absent")
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertIn(expected, result.stderr)
                    self.assertFalse(
                        json.loads(result.stdout.splitlines()[-1])["stats"][
                            "scan_complete"
                        ]
                    )
                    self.assertEqual(len(requests), 2)

    def test_location_projection_preserves_member_location(self):
        cfg = json.loads(self.config.read_text())
        cfg["tables"][0]["streams"][0]["location_projection"] = [
            "start_time_ms",
        ]
        self.config.write_text(json.dumps(cfg))
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 0, result.stderr)
        children = [
            body
            for method, body in self.requests
            if method == "POST" and body.get("hierarchy", {}).get("children")
        ]
        self.assertTrue(children)
        for body in children:
            self.assertEqual(
                body["fields"],
                ["text", "provenance.start_time_ms"],
            )
        locations = [
            row["source"]["location"]
            for row in map(json.loads, result.stdout.splitlines())
            if row["type"] == "match"
        ]
        self.assertEqual(locations, [{"start_time_ms": 0}, {"start_time_ms": 2000}])

    def test_member_cursor_keeps_negotiated_page_size(self):
        cfg = json.loads(self.config.read_text())
        self.parent_ids = [f"recording-{n}" for n in range(9)]
        cfg.update(page_size=8, max_response_bytes=4096)
        self.config.write_text(json.dumps(cfg))
        handler = self.server.RequestHandlerClass
        original = handler.do_POST
        sizes = []

        def post(request):
            raw = request.rfile.read(int(request.headers["Content-Length"]))
            body = json.loads(raw)
            if not body.get("hierarchy", {}).get("children"):
                request.rfile = io.BytesIO(raw)
                return original(request)
            parent_id = body["hierarchy"]["children"]["parent"]["ids"][0]
            size = body["limit"]
            sizes.append(size)
            start = (
                int(body["search_after"][0].split(":")[-1]) + 1
                if "search_after" in body
                else 0
            )
            hits = []
            for i in range(start, min(start + size, 16)):
                key = f"{parent_id}:{i:03}"
                hits.append(
                    {
                        "_id": key,
                        "_sort": [key, key],
                        "_source": {"text": "x" * 1050},
                        "hierarchy": {
                            "parent_doc_key": parent_id,
                            "artifact": {"name": "speech", "revision": "1"},
                        },
                    }
                )
            request.reply(
                {
                    "responses": [
                        {
                            "status": 200,
                            "remote_snapshot": "retained-1",
                            "hits": {"hits": hits},
                        }
                    ]
                }
            )

        handler.do_POST = post
        result = self.run_grep("absent")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(
            json.loads(result.stdout.splitlines()[-1])["stats"]["files"], 32
        )
        self.assertEqual(sizes[:3], [8, 4, 2])
        self.assertTrue(all(size == 2 for size in sizes[3:]), sizes)

    def test_native_stream_accepts_unknown_index_timestamp(self):
        self.index_timestamp = {}
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 0, result.stderr)
        match = next(
            row
            for line in result.stdout.splitlines()
            if (row := json.loads(line))["type"] == "match"
        )
        self.assertIsNone(match["source"].get("indexed_at"))

        self.index_timestamp = {"indexed_at": "yesterday"}
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 2, result.stdout)

    def test_binary_inline_eligibility_survives_projection_and_pruning(self):
        self.binary = True
        config = json.loads(self.config.read_text())
        config["tables"][0]["streams"].insert(
            0, {"name": "source", "field": "content.text", "default": True}
        )
        self.config.write_text(json.dumps(config))
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"complete":true', result.stdout)
        self.assertNotIn('"type":"error"', result.stdout)
        source = config["tables"][0]["streams"][0]
        for extra in [
            [],
            [{"name": "title", "field": "metadata.title", "default": False}],
            [
                {
                    "name": "summary",
                    "artifact": "summary",
                    "index": "summary_text",
                    "field": "$",
                    "default": False,
                }
            ],
        ]:
            config["tables"][0]["streams"] = [source] + extra
            self.config.write_text(json.dumps(config))
            for flags in [[], ["--json"]]:
                result = self.cli("Tuesday", *flags)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("NativeArtifactStreamRequired", result.stderr)
        queries = [
            body.get("query") for method, body in self.requests if method == "POST"
        ]
        self.assertIn("content.resource.type", json.dumps(queries))

    def test_search_v2_preserves_exact_streams_and_rejects_semantic_only_selection(
        self,
    ):
        config = json.loads(self.config.read_text())
        table = config["tables"][0]
        table["search_version"] = 2
        for stream in table["streams"]:
            stream["retrieval"] = {
                "exact": {"default": stream.pop("default", False)},
                "full_text": {"index": stream.pop("index")},
            }
        table["streams"].append(
            {
                "name": "original",
                "resource_field": "content.resource",
                "retrieval": {"semantic": {"index": "images"}},
            }
        )
        self.config.write_text(json.dumps(config))
        exact = self.run_grep("Tuesday")
        self.assertEqual(exact.returncode, 0, exact.stderr)
        semantic = self.run_grep("Tuesday", "--artifact", "original")
        self.assertEqual(semantic.returncode, 2, semantic.stderr)
        self.assertIn(
            "RepresentationDoesNotSupportExactSearch", semantic.stderr + semantic.stdout
        )

    def test_generated_selection_and_authorization_narrowing(self):
        result = self.run_grep("Tuesday", "--artifact", "summary")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("[generated]", result.stdout)
        self.assertIn('"generated":true', result.stdout)
        for flags in [
            ("--all-artifacts",),
            ("--artifact", "transcript", "--artifact", "summary"),
        ]:
            both = self.run_grep("Tuesday", *flags)
            self.assertEqual(both.returncode, 0, both.stderr)
            self.assertEqual(
                sum(
                    json.loads(row)["type"] == "match"
                    for row in both.stdout.splitlines()
                ),
                3,
                both.stdout,
            )
        self.readers = ["group:other"]
        self.assertEqual(self.run_grep("Tuesday").returncode, 1)

    def test_streams_require_identity_and_permission_fields(self):
        config = json.loads(self.config.read_text())
        del config["tables"][0]["fields"]
        self.config.write_text(json.dumps(config))
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertFalse(self.requests)

    def test_data_revision_progress_preserves_scan_but_not_coverage_certificate(self):
        handler = self.server.RequestHandlerClass
        original = handler.do_POST
        owner = self

        def changing_post(request):
            original(request)
            owner.revision += 1

        handler.do_POST = changing_post
        result = self.run_grep("absent")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn('"complete":false', result.stdout)
        summary = json.loads(result.stdout.splitlines()[-1])["stats"]
        self.assertTrue(summary["scan_complete"])
        self.assertFalse(summary["coverage_complete"])
        self.assertNotIn("ArtifactDefinitionChanged", result.stdout)
        self.assertIn("observation_changed", result.stdout)
        result = self.run_grep("Tuesday", "--require-complete")
        self.assertEqual(result.returncode, 2, result.stderr)
        stats = json.loads(result.stdout.splitlines()[-1])["stats"]
        self.assertTrue(stats["scan_complete"])
        self.assertFalse(stats["coverage_complete"])
        self.assertEqual(stats["errors"], 0)

    def test_native_paths_honor_globs_and_types_before_member_fetch(self):
        for flags in [("--glob", "!**"), ("--type", "py")]:
            self.requests.clear()
            result = self.run_grep("Tuesday", *flags)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertFalse(
                any(
                    method == "POST" and body.get("hierarchy", {}).get("children")
                    for method, body in self.requests
                )
            )

    def test_source_candidate_index_does_not_prune_artifact_text(self):
        config = json.loads(self.config.read_text())
        config["tables"][0]["candidate_index"] = {
            "version": 1,
            "field": "grep_trigrams",
        }
        self.config.write_text(json.dumps(config))
        # Plain output enables candidate pruning; JSON mode deliberately does not.
        result = self.cli("Tuesday")
        self.assertEqual(result.returncode, 0, result.stderr)
        parents = [
            body
            for method, body in self.requests
            if method == "POST" and not body.get("hierarchy", {}).get("children")
        ]
        self.assertTrue(parents)
        self.assertNotIn("grep_trigrams", json.dumps(parents))

    def test_thousand_one_unit_sources_fit_default_request_budget(self):
        config = json.loads(self.config.read_text())
        config["page_size"] = 100
        self.config.write_text(json.dumps(config))
        owner = self

        def batch_post(request):
            body = json.loads(
                request.rfile.read(int(request.headers["Content-Length"]))
            )
            owner.requests.append(("POST", body))
            children = body.get("hierarchy", {}).get("children")
            hits = []
            if children is None:
                start = (
                    int(body["search_after"][0][4:]) + 1
                    if body.get("search_after")
                    else 0
                )
                for i in range(start, min(1000, start + body["limit"])):
                    parent = f"doc-{i:04d}"
                    hits.append(
                        {
                            "_id": parent,
                            "_sort": [parent],
                            "_source": {
                                "source": {
                                    "uri": f"gs://fixture/{parent}.wav",
                                    "path": f"{parent}.wav",
                                    "revision": "1",
                                    "indexed_at": 1,
                                },
                                "permissions": {"public": True, "readers": []},
                                "metadata": {},
                            },
                        }
                    )
            elif not body.get("search_after"):
                self.assertLessEqual(len(children["parent"]["ids"]), 100)
                for parent in children["parent"]["ids"]:
                    key = parent + "-unit"
                    hits.append(
                        {
                            "_id": key,
                            "_sort": [parent, key],
                            "_source": {"text": "haystack"},
                            "hierarchy": {
                                "parent_doc_key": parent,
                                "artifact": {
                                    "name": "speech",
                                    "kind": "asset",
                                    "revision": "1",
                                    "unit_id": "1",
                                },
                            },
                        }
                    )
            request.reply(
                {
                    "responses": [
                        {
                            "status": 200,
                            "remote_snapshot": "retained-1",
                            "hits": {"hits": hits},
                        }
                    ]
                }
            )

        self.server.RequestHandlerClass.do_POST = batch_post
        result = self.run_grep("absent")
        self.assertEqual(result.returncode, 1, result.stderr)
        summary = json.loads(result.stdout.splitlines()[-1])
        self.assertTrue(summary["stats"]["complete"])
        self.assertEqual(summary["stats"]["files"], 1000)
        self.assertLessEqual(summary["stats"]["index_requests"], 40)

    def test_complete_no_match_carries_its_coverage_revision(self):
        result = self.run_grep("absent")
        self.assertEqual(result.returncode, 1, result.stderr)
        events = [json.loads(line) for line in result.stdout.splitlines()]
        coverage = next(e for e in events if e["type"] == "coverage")
        self.assertTrue(coverage["complete"])
        self.assertEqual(coverage["observation"]["target_revision"], 1)
        self.assertEqual(coverage["observation"]["published_revision"], 1)
        self.assertEqual(coverage["observation"]["incarnation"], "index-1")
        self.assertEqual(coverage["observation"]["table"], "recordings")
        self.assertEqual(coverage["observation"]["index"], "speech_text")
        self.assertEqual(coverage["observation"]["field"], "text")
        self.assertTrue(events[-1]["stats"]["complete"])
        self.assertNotIn("incomplete extraction coverage", result.stderr)

    def test_allow_incomplete_detects_source_change_while_index_lags(self):
        self.revision = 2
        self.lag = 1
        self.complete = False
        handler = self.server.RequestHandlerClass
        post = handler.do_POST

        def change(request):
            post(request)
            self.complete = True

        handler.do_POST = change
        result = self.run_grep("Tuesday", "--allow-incomplete")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("observation_changed", result.stdout)

    def test_allow_incomplete_preserves_coverage_and_rejects_drift(self):
        self.complete = False
        for pattern, code in [("Tuesday", 0), ("absent", 1)]:
            result = self.run_grep(pattern, "--allow-incomplete")
            self.assertEqual(result.returncode, code, result.stderr)
            stats = json.loads(result.stdout.splitlines()[-1])["stats"]
            self.assertTrue(stats["scan_complete"])
            self.assertFalse(stats["coverage_complete"])
            self.assertFalse(stats["complete"])
        self.assertEqual(
            self.run_grep(
                "Tuesday", "--allow-incomplete", "--require-complete"
            ).returncode,
            2,
        )
        handler = self.server.RequestHandlerClass
        post = handler.do_POST

        def change(request):
            post(request)
            self.revision += 1

        handler.do_POST = change
        result = self.run_grep("Tuesday", "--allow-incomplete")
        self.assertEqual(result.returncode, 2)
        self.assertIn("observation_changed", result.stdout)

    def test_available_content_is_searched_with_incomplete_coverage(self):
        self.complete = False
        for pattern, expected_matches in [("Tuesday", 2), ("absent", 0)]:
            result = self.run_grep(pattern)
            self.assertEqual(result.returncode, 2, result.stderr)
            events = [json.loads(line) for line in result.stdout.splitlines()]
            self.assertEqual(
                sum(e["type"] == "match" for e in events), expected_matches
            )
            summary = events[-1]["stats"]
            self.assertTrue(summary["scan_complete"])
            self.assertFalse(summary["coverage_complete"])
            self.assertFalse(summary["complete"])
            self.assertEqual(summary["errors"], 0)
            coverage = next(e for e in events if e["type"] == "coverage")
            self.assertEqual(coverage["observation"]["target_revision"], 1)
            self.assertEqual(coverage["artifact"], "speech")
        self.assertIn("incomplete extraction coverage", result.stderr)
        self.assertEqual(self.run_grep("Tuesday", "-q").returncode, 2)

    def test_quiet_checks_remaining_selected_coverage_without_scanning_it(self):
        for split_tables in [False, True]:
            config = json.loads(self.config.read_text())
            table = config["tables"][0]
            if split_tables:
                other = json.loads(json.dumps(table))
                other["name"] = "other"
                other["streams"] = [other["streams"][1]]
                table["streams"] = [table["streams"][0]]
                config["tables"].append(other)
            self.config.write_text(json.dumps(config))
            for complete, expected in [(False, 2), (None, 2), (True, 0)]:
                for strict in [[], ["--require-complete"]]:
                    self.requests.clear()
                    self.complete_by_artifact["summary"] = complete
                    result = self.run_grep("Tuesday", "-q", "--all-artifacts", *strict)
                    self.assertEqual(result.returncode, expected, result.stderr)
                    self.assertTrue(
                        any(
                            method == "GET" and path.endswith("summary_text")
                            for method, path in self.requests
                        )
                    )
                    self.assertFalse(
                        any(
                            method == "POST"
                            and body.get("hierarchy", {})
                            .get("children", {})
                            .get("artifact")
                            == "summary"
                            for method, body in self.requests
                        )
                    )
            self.requests.clear()
            self.complete_by_artifact["summary"] = True
            limited = self.run_grep(
                "Tuesday", "-q", "--all-artifacts", "--max-requests", "4"
            )
            self.assertEqual(limited.returncode, 2, limited.stderr)
            self.assertLessEqual(len(self.requests), 4)

    def test_quiet_does_not_ignore_unsearchable_selected_sources(self):
        config = json.loads(self.config.read_text())
        other = json.loads(json.dumps(config["tables"][0]))
        other["name"] = "unavailable"
        other["status"] = "paused"
        config["tables"].append(other)
        self.config.write_text(json.dumps(config))
        result = self.run_grep("Tuesday", "-q")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("SourceNotSearchable", result.stderr)
        self.assertFalse(
            any(
                method == "GET" and "/unavailable/" in path
                for method, path in self.requests
            )
        )

    def test_unqueryable_index_does_not_dispatch_queries(self):
        self.queryable = False
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("ArtifactStreamNotQueryable", result.stderr)
        self.assertFalse(any(method == "POST" for method, _ in self.requests))

    def test_coverage_watermarks_preserve_uint64_range(self):
        self.revision = (1 << 64) - 1
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_unknown_coverage_and_failed_scan_are_distinct(self):
        self.complete = None
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertFalse(any(method == "POST" for method, _ in self.requests))
        self.assertFalse(
            json.loads(result.stdout.splitlines()[-1])["stats"]["coverage_complete"]
        )
        self.complete = False
        result = self.run_grep("Tuesday", "--max-requests", "2")
        self.assertEqual(result.returncode, 2, result.stderr)
        stats = json.loads(result.stdout.splitlines()[-1])["stats"]
        self.assertFalse(stats["scan_complete"])
        self.assertFalse(stats["coverage_complete"])
        self.assertGreater(stats["errors"], 0)

        self.complete = True
        result = self.run_grep("Tuesday", "--max-requests", "2")
        self.assertEqual(result.returncode, 2, result.stderr)
        stats = json.loads(result.stdout.splitlines()[-1])["stats"]
        self.assertFalse(stats["scan_complete"])
        self.assertFalse(stats["coverage_complete"])

    def test_definition_change_still_invalidates_the_scan(self):
        handler = self.server.RequestHandlerClass
        original = handler.do_POST
        owner = self

        def changing_post(request):
            original(request)
            owner.incarnation = "index-2"

        handler.do_POST = changing_post
        result = self.run_grep("Tuesday")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("ArtifactDefinitionChanged", result.stderr)
        self.assertFalse(
            json.loads(result.stdout.splitlines()[-1])["stats"]["scan_complete"]
        )

    def test_pending_unknown_and_budget_are_errors(self):
        self.complete = False
        result = self.run_grep("absent", "--require-complete")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertFalse(any(method == "POST" for method, _ in self.requests))
        self.complete = True
        self.wrong_field = True
        self.assertEqual(self.run_grep("Tuesday").returncode, 2)
        self.assertFalse(any(method == "POST" for method, _ in self.requests))
        self.wrong_field = False
        self.assertEqual(
            self.run_grep("Tuesday", "--artifact", "missing").returncode, 2
        )
        self.assertEqual(
            self.run_grep("Tuesday", "--max-index-documents", "1").returncode, 2
        )
        self.assertEqual(self.run_grep("Tuesday", "--max-requests", "1").returncode, 2)


if __name__ == "__main__":
    unittest.main()
