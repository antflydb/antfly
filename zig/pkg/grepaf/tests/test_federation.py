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

"""Native grepaf client against a bounded, provider-independent source service."""

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BINARY = str(Path(sys.argv.pop(1)).resolve())


class FederationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.requests = []
        self.catalog_status = 200
        self.search_status = 200
        self.search_failure = None
        self.search_result = None
        self.docs_failure = None
        self.changed = False
        self.partial = False
        self.fallback = False
        self.live_only = False
        self.healthy_docs = False
        self.evidence = {
            "consistency": "published",
            "freshness": {
                "read_revision": 103,
                "target_revision": 105,
                "caught_up": False,
            },
        }
        self.chat_status = "connected"
        self.mode = "live"
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def reply(
                self,
                payload,
                status=200,
                retry_after=None,
                oversized=False,
                stall=False,
            ):
                assert self.headers["Authorization"] == "Bearer search-only"
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                if isinstance(retry_after, tuple):
                    for value in retry_after:
                        self.send_header("Retry-After", value)
                elif retry_after is not None:
                    self.send_header("Retry-After", retry_after)
                body = (
                    payload
                    if isinstance(payload, bytes)
                    else json.dumps(payload).encode()
                )
                if oversized:
                    body += b" " * (1 << 20)
                    self.send_header("Content-Length", str(len(body)))
                if stall:
                    self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                if stall:
                    # No first chunk. A status-only caller must close without
                    # waiting for the upstream to finish writing diagnostics.
                    self.connection.settimeout(2)
                    try:
                        if self.connection.recv(1) == b"":
                            owner.client_closed.set()
                    except ConnectionResetError:
                        owner.client_closed.set()
                    except TimeoutError:
                        pass
                    return
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    # The client can close as soon as it sees the error size.
                    if not oversized:
                        raise

            def do_GET(self):
                owner.requests.append(self.path)
                second = self.path.endswith("cursor=more")
                assert self.path.startswith("/sources/v1/search/catalog?")
                row = {
                    "id": "b",
                    "name": "chat",
                    "mode": owner.mode,
                    "provider": "example",
                    "status": owner.chat_status,
                }
                if not second and not owner.live_only:
                    row = {
                        "id": "a",
                        "name": "docs",
                        "mode": "indexed",
                        "provider": "files",
                        "status": "searchable",
                        "sync_state": "refreshing",
                        "unavailable_files": 3,
                    }
                    if owner.healthy_docs:
                        row.update(methods=["full_text"], unavailable_files=0)
                self.reply(
                    {
                        "data": [row],
                        "revision": "rev2" if second and owner.changed else "rev1",
                        "next_cursor": "" if second or owner.live_only else "more",
                    },
                    owner.catalog_status,
                )

            def do_POST(self):
                assert self.path == "/sources/v1/search"
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.requests.append(data)
                if owner.search_result is not None:
                    return self.reply(owner.search_result)
                if owner.search_failure:
                    return self.reply({"error": "private-body"}, *owner.search_failure)
                if owner.docs_failure:
                    status, delay = owner.docs_failure
                    return self.reply(
                        {
                            "hits": [
                                {"item_id": "ok", "source_id": "b", "title": "Live hit"}
                            ],
                            "outcomes": [
                                {
                                    "source_id": "a",
                                    "status": status,
                                    "observed_at": 1,
                                    "retry_after": delay,
                                },
                                {
                                    "source_id": "b",
                                    "status": "ok",
                                    "observed_at": 1,
                                    "retry_after": 42,
                                },
                            ],
                            "partial": True,
                            "truncated": False,
                        }
                    )
                self.reply(
                    {
                        "hits": [
                            {
                                "probability": 0.9 if data.get("task") else None,
                                "item_id": "1",
                                "source_id": "a",
                                "title": "Decision\u001b",
                                "uri": "https://example.org/doc",
                            }
                        ],
                        "outcomes": [
                            {
                                "source_id": "a",
                                "status": "ok",
                                "observed_at": 1,
                                **owner.evidence,
                            },
                            {
                                "source_id": "b",
                                "status": "throttled" if owner.partial else "ok",
                                "observed_at": 1,
                                "truncated": owner.partial,
                            },
                        ][: len(data["sources"])],
                        "answer": "Supported [1]"
                        if data.get("task") == "answer" and not owner.fallback
                        else "",
                        "answer_status": "generation_unavailable"
                        if owner.fallback
                        else "generated"
                        if data.get("task") == "answer"
                        else "",
                        "partial": owner.partial,
                        "truncated": True,
                    },
                    owner.search_status,
                )

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{server.server_port}/sources/v1"

    def cli(self, *args):
        env = {
            "PATH": os.environ["PATH"],
            "HOME": self.temp.name,
            "ANTFLY_SOURCES_URL": self.url,
            "ANTFLY_SOURCES_TOKEN": "search-only",
            "ANTFLY_TOKEN": "database-only",
        }
        if "doctor" in args:
            # Catch accidental database probes in the same request log.
            env["ANTFLY_URL"] = self.url.replace("/sources/v1", "/db/v1")
        return subprocess.run(
            [BINARY, *args],
            check=False,
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_explicit_service_overrides_current_profile(self):
        config = Path(self.temp.name) / ".config" / "antfly"
        config.mkdir(parents=True)
        (config / "current").write_text("unrelated")
        result = self.cli("sources", "--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout))

    def test_publication_and_refresh_are_independent(self):
        result = self.cli("sources")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("searchable\trefreshing\t3\tno ranked method", result.stdout)

    def test_doctor_uses_only_the_authorized_service_catalog(self):
        self.healthy_docs = True
        result = self.cli("doctor", "--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([row["id"] for row in json.loads(result.stdout)], ["a", "b"])
        self.assertIn("2 authorized sources", result.stderr)
        self.assertEqual(len(self.requests), 2)

    def test_doctor_reports_all_failures_across_pages(self):
        self.chat_status = "failed"
        result = self.cli("doctor", "--json")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual([row["id"] for row in json.loads(result.stdout)], ["a", "b"])
        self.assertIn("unavailable files=3", result.stderr)
        self.assertIn("docs: configure a ranked search index", result.stderr)
        self.assertIn("chat: status=failed", result.stderr)
        self.assertEqual(len(self.requests), 2)

    def test_catalog_and_ranked(self):
        result = self.cli("sources", "--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            [x["mode"] for x in json.loads(result.stdout)], ["indexed", "live"]
        )
        result = self.cli("--source", "all", "--search", "why?", "--allow-live")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Decision", result.stdout)
        self.assertNotIn("\x1b", result.stdout)
        self.assertIn("revision 103 of 105", result.stderr)
        self.assertIn("Combined ranked results truncated", result.stderr)
        self.assertEqual(
            self.requests[-1],
            {
                "sources": ["a", "b"],
                "revision": "rev1",
                "text": "why?",
                "allow_live": True,
            },
        )
        self.partial = True
        result = self.cli("--allow-live", "--search=why?", "--source=all", "--json")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertTrue(json.loads(result.stdout)["partial"])

    def test_matches_outcomes_by_identity_before_disclosing_hits(self):
        args = ["--source=all", "--allow-live", "--search=question"]
        healthy = {"source_id": "b", "status": "ok", "observed_at": 1}
        busy = {
            "source_id": "a",
            "status": "throttled",
            "observed_at": 1,
            "retry_after": 5,
        }
        self.search_result = {
            "hits": [{"item_id": "item", "source_id": "b", "title": "Live hit"}],
            "outcomes": [healthy, busy],
            "partial": True,
            "truncated": False,
        }
        result = self.cli(*args)
        self.assertIn("Live hit", result.stdout)
        self.assertIn("Retry docs in 5s", result.stderr)
        self.search_result["hits"] = []
        for outcomes in (
            [healthy, healthy],
            [healthy, dict(busy, source_id="unknown")],
            [busy, dict(busy, source_id="b")],
        ):
            self.search_result["outcomes"] = outcomes
            result = self.cli(*args, "--json")
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stdout, "")
            self.assertIn("InvalidSourceResponse", result.stderr)

    def test_rejects_invalid_observations_and_extra_hits_before_output(self):
        args = ["--source=all", "--allow-live", "--search=question", "--json"]
        good = {"source_id": "a", "status": "ok", "observed_at": 1}
        live = {"source_id": "b", "status": "ok", "observed_at": 1}
        hit = {"item_id": "item", "source_id": "a", "title": "Private title"}
        for observation in [
            {},
            {"observed_at": 0},
            {"observed_at": -1},
            {"observed_at": "1"},
            {"observed_at": 1.5},
            {"observed_at": 1},
        ]:
            with self.subTest(observation=observation):
                many = observation == {"observed_at": 1}
                self.search_result = {
                    "hits": [
                        dict(hit, item_id=str(i)) for i in range(11 if many else 1)
                    ],
                    "outcomes": [
                        good,
                        {"source_id": "b", "status": "ok", **observation},
                    ],
                    "partial": False,
                    "truncated": False,
                }
                result = self.cli(*args)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, "")
                self.assertNotIn("Private title", result.stderr)
        self.search_result["hits"].pop()
        self.search_result["outcomes"] = [good, live]
        self.assertEqual(len(json.loads(self.cli(*args).stdout)["hits"]), 10)

    def test_duplicate_retry_hints_only_discard_the_advisory(self):
        args = ["--source=all", "--allow-live", "--search=question"]
        raw = (
            b'{"hits":[{"item_id":"item","source_id":"b","title":"Live hit"}],'
            b'"outcomes":[{"source_id":"a","status":"throttled","observed_at":1,"retry_after":86401,"retry_after":7},'
            b'{"source_id":"b","status":"ok","observed_at":1}],"partial":true,"truncated":false}'
        )
        self.search_result = raw
        result = self.cli(*args)
        self.assertIn("Live hit", result.stdout)
        self.assertNotIn("Retry ", result.stderr)
        result = self.cli(*args, "--json")
        self.assertEqual(result.stdout.rstrip().encode(), raw)
        self.search_result = raw.replace(
            b'"status":"ok"', b'"status":"throttled","status":"ok"'
        )
        result = self.cli(*args, "--json")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")

    def test_mixed_indexed_failure_preserves_live_hit(self):
        args = ["--source=all", "--allow-live", "--search=question"]
        for status, delay, advisory in (
            ("throttled", 7, True),
            ("unavailable", 8, True),
            ("unavailable", 86401, False),
            ("unavailable", -1, False),
            ("throttled", 1 << 40, False),
            ("throttled", "12", False),
            ("unavailable", 0.5, False),
            ("unavailable", None, False),
            ("needs_consent", 9, False),
        ):
            with self.subTest(status=status, delay=delay):
                self.docs_failure = status, delay
                self.requests.clear()
                result = self.cli(*args)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("Live hit", result.stdout)
                self.assertEqual("Retry docs in " in result.stderr, advisory)
                self.assertNotIn("Retry chat", result.stderr)
                if advisory:
                    self.assertIn(f"Retry docs in {delay}s", result.stderr)
                self.assertEqual(len(self.requests), 3)
                result = self.cli(*args, "--json")
                self.assertEqual(result.returncode, 2, result.stderr)
                body = json.loads(result.stdout)
                self.assertTrue(body["partial"])
                self.assertEqual(body["hits"][0]["source_id"], "b")
                self.assertEqual(body["outcomes"][0]["status"], status)
                self.assertEqual(body["outcomes"][0]["retry_after"], delay)
                self.assertNotIn("Retry ", result.stderr)

    def test_incomplete_catalog_or_search_is_not_a_result(self):
        for phase in ("catalog", "search"):
            for status in (202, 206):
                with self.subTest(phase=phase, status=status):
                    self.requests.clear()
                    self.catalog_status = status if phase == "catalog" else 200
                    self.search_status = status if phase == "search" else 200
                    result = self.cli("--source=docs", "--search=question", "--json")
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertEqual(result.stdout, "")
                    self.assertIn(f"HTTP {status}", result.stderr)
                    self.assertEqual(len(self.requests), 1 if phase == "catalog" else 3)

    def test_ranked_retry_after_is_advisory(self):
        future = formatdate(time.time() + 3600, usegmt=True)
        wrong_day = ("Mon" if future.startswith("Sun") else "Sun") + future[3:]
        for status, header, expected in (
            (503, "7", "Retry in 7s"),
            (429, "86400", "Retry in 86400s"),
            (503, future, "Retry in "),
            (503, wrong_day, None),
            (503, future.replace(":", "-"), None),
            (429, ("1", "60"), None),
            (503, ("7", "7"), None),
            (503, "Sun, 06 Nov 1994 08:49:37 GMT", None),
            (503, None, None),
            (503, "0", None),
            (503, "86401", None),
            (503, "private-header", None),
            (429, "1_2", None),
            (429, "+7", None),
            (503, "1e3", None),
            (502, "7", None),
        ):
            with self.subTest(status=status, header=header):
                self.requests.clear()
                self.search_failure = status, header
                result = self.cli(
                    "--source", "docs", "--search", "private-query", "--json"
                )
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertIn(f"HTTP {status}", result.stderr)
                error = (
                    "SourceRateLimited" if status == 429 else "SourceServiceUnavailable"
                )
                self.assertIn(error, result.stderr)
                self.assertNotIn("private-", result.stderr)
                if expected:
                    self.assertIn(expected, result.stderr)
                else:
                    self.assertNotIn("Retry in ", result.stderr)
                # Two catalog pages followed by exactly one search.
                self.assertEqual(len(self.requests), 3)
                self.assertEqual(self.requests[-1]["sources"], ["a"])

    def test_oversized_error_keeps_retry_after_without_replaying_live_search(self):
        for status, error in (
            (429, "SourceRateLimited"),
            (503, "SourceServiceUnavailable"),
        ):
            with self.subTest(status=status):
                self.requests.clear()
                self.search_failure = status, "7", True
                result = self.cli(
                    "--source=chat", "--allow-live", "--search=private-query", "--json"
                )
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertIn(f"HTTP {status}", result.stderr)
                self.assertIn(error, result.stderr)
                self.assertIn("Retry in 7s", result.stderr)
                self.assertNotIn("private-", result.stderr)
                self.assertEqual(len(self.requests), 3)
                self.assertEqual(self.requests[-1]["sources"], ["b"])

    def test_stalled_error_keeps_status_and_closes_without_replaying(self):
        self.client_closed = threading.Event()
        self.search_failure = 429, "7", False, True
        result = self.cli(
            "--source=chat", "--allow-live", "--search=private-query", "--json"
        )
        self.assertTrue(self.client_closed.wait(1), result.stderr)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertIn("HTTP 429", result.stderr)
        self.assertIn("SourceRateLimited", result.stderr)
        self.assertIn("Retry in 7s", result.stderr)
        self.assertNotIn("private-", result.stderr)
        self.assertEqual(len(self.requests), 3)
        self.assertEqual(self.requests[-1]["sources"], ["b"])

    def test_published_freshness_required_before_output(self):
        scalar = self.evidence["freshness"]
        one = dict(scalar, group_id=17)
        two = dict(scalar, group_id=3, read_revision=105, caught_up=True)
        args = ("--source", "all", "--search", "why?", "--allow-live")
        self.evidence = {"consistency": "published", "shard_freshness": [one, two]}
        r = self.cli(*args)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("1 of 2 shards", r.stderr)
        for evidence in (
            {},
            {"shard_freshness": []},
            {"shard_freshness": [one, one]},
            {"freshness": scalar, "shard_freshness": [one]},
        ):
            self.evidence = {"consistency": "published", **evidence}
            for output in ((), ("--json",)):
                with self.subTest(keys=list(evidence), output=output):
                    r = self.cli(*args, *output)
                    self.assertNotEqual(r.returncode, 0)
                    self.assertEqual(r.stdout, "")
                    self.assertNotIn("Decision", r.stderr)
        for legacy in ({}, {"consistency": "live_read"}):
            self.evidence = legacy
            r = self.cli(*args)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertIn("Decision", r.stdout)

    def test_named_inference(self):
        r = self.cli(
            "--source",
            "all",
            "--allow-live",
            "--answer",
            "--ask",
            "why?",
            "--decider",
            "triage",
            "--generator",
            "fast",
        )
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertNotIn("threshold", self.requests[-1])
        self.assertEqual(self.requests[-1]["decider"], "triage")
        self.assertEqual(self.requests[-1]["generator"], "fast")
        r = self.cli(
            "--source", "all", "--allow-live", "--search", "why?", "--generator", "fast"
        )
        self.assertEqual(r.returncode, 2)

    def test_decisions_and_answers(self):
        for task in ("ask", "answer"):
            r = self.cli(
                "--source",
                "all",
                "--ask",
                "why?",
                *(["--answer"] if task == "answer" else []),
                "--allow-live",
                "--threshold",
                "0.7",
            )
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertEqual(self.requests[-1]["task"], task)
            self.assertEqual(self.requests[-1]["threshold"], 0.7)
            self.assertIn("0.900", r.stdout)
            self.assertEqual("Supported [1]" in r.stdout, task == "answer")
        self.fallback = True
        r = self.cli("--source", "all", "--ask", "why?", "--answer", "--allow-live")
        self.assertEqual(r.returncode, 2)
        self.assertIn("Decision", r.stdout)
        self.assertIn("generation_unavailable", r.stderr)
        r = self.cli("--source", "all", "--ask", "private", "--answer")
        self.assertEqual(r.returncode, 2)
        self.assertIsInstance(self.requests[-1], str)

    def test_indexed_question_modifiers(self):
        for args, task in [
            (["--ask=why?", "--answer"], "answer"),
            (["--answer", "--ask", "why?"], "answer"),
            (["ask", "why?", "--answer"], "answer"),
            (["--ask", "why?", "--decider", "triage"], "ask"),
        ]:
            with self.subTest(args=args):
                result = self.cli(*args, "--source", "docs", "--json")
                self.assertEqual(result.returncode, 0, result.stderr)
                payload = self.requests[-1]
                self.assertEqual(payload["text"], "why?")
                self.assertEqual(payload["task"], task)
                self.assertEqual(payload["sources"], ["a"])
                self.assertFalse(payload["allow_live"])
                self.assertEqual(
                    bool(json.loads(result.stdout)["answer"]), task == "answer"
                )

    def test_invalid_answer_flags_fail_before_discovery(self):
        for args in [
            ["--answer"],
            ["--answer", "old question"],
            ["--answer=why?"],
            ["--ask", "why?", "--answer", "--answer"],
            ["--ask", "why?", "--answer", "extra"],
            ["--ask", "why?", "--answer", "--search", "terms"],
            ["--ask", "why?", "--generator", "fast"],
            ["--ask", "why?", "--answer", "--model", "local"],
            ["--search", "terms", "--answer"],
        ]:
            with self.subTest(args=args):
                result = self.cli("--source", "docs", *args)
                self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.requests, [])

    def test_no_disclosure(self):
        for args in [
            ("--source", "all", "--search", "private"),
            ("--source", "chat", "exact"),
            ("--source", "chat", "--search", "private", "-i", "--allow-live"),
        ]:
            result = self.cli(*args)
            self.assertEqual(result.returncode, 2, result.stderr)
        self.changed = True
        result = self.cli("--source", "all", "--search", "private", "--allow-live")
        self.assertIn("DiscoveryChanged", result.stderr)
        self.assertTrue(
            all(isinstance(x, str) and "private" not in x for x in self.requests)
        )

    def test_hybrid_requires_consent(self):
        self.mode = "hybrid"
        result = self.cli("--source", "all", "--search", "private")
        self.assertIn("LiveSearchRequiresAllowLive", result.stderr)
        self.assertTrue(all(isinstance(x, str) for x in self.requests))
        result = self.cli("--source", "all", "--search", "why?", "--allow-live")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_exact_all_live(self):
        self.live_only = True
        result = self.cli("--source", "all", "exact")
        self.assertEqual(result.returncode, 2)
        self.assertIn("excludes live source chat", result.stderr)
        self.assertEqual(len(self.requests), 1)


if __name__ == "__main__":
    unittest.main()
