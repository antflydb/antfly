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
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BINARY = str(Path(sys.argv.pop(1)).resolve())


class FederationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.requests = []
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

            def reply(self, payload):
                assert self.headers["Authorization"] == "Bearer search-only"
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(payload).encode())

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
                    }
                )

            def do_POST(self):
                assert self.path == "/sources/v1/search"
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.requests.append(data)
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
                                **owner.evidence,
                            },
                            {
                                "source_id": "b",
                                "status": "throttled" if owner.partial else "ok",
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
                    }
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
