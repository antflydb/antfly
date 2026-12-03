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

"""Compare real grep traversals and the disk cost of indexing units and chunks.

Pass a JSON array of private, previously extracted UTF-8 member texts. Rewrap
each in a text/plain source to exercise native publication without rerunning OCR.
Only aggregate measurements are printed. Each trial owns a temporary local DB.
"""

import argparse
import base64
from collections import Counter
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import re
import statistics
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "zig/e2e/antfly"))
from conftest import StandaloneAntflyServer


def sizes(root):
    groups = {"total": {}, "units_text": {}, "chunks_text": {}}
    for path in root.rglob("*"):
        try:
            if not path.is_file():
                continue
            stat = path.stat()
        except FileNotFoundError:
            continue
        inode = (stat.st_dev, stat.st_ino)
        groups["total"][inode] = stat.st_size
        for name in ("units_text", "chunks_text"):
            if name in path.parts:
                groups[name][inode] = stat.st_size
    return {key: sum(files.values()) for key, files in groups.items()}


class TrafficMeter:
    """Loopback forwarding proxy counting all CLI HTTP bodies, including readiness."""

    def __init__(self, upstream):
        self.requests = self.sent = self.received = 0
        self.lock = threading.Lock()
        meter = self

        class Handler(BaseHTTPRequestHandler):
            def forward(self):
                data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                response = requests.request(
                    self.command,
                    upstream + self.path,
                    data=data,
                    headers={
                        "Content-Type": "application/json",
                        "Accept-Encoding": "identity",
                    },
                    timeout=60,
                )
                body = response.content
                with meter.lock:
                    meter.requests += 1
                    meter.sent += len(data)
                    meter.received += len(body)
                self.send_response(response.status_code)
                content_type = response.headers.get("Content-Type", "application/json")
                if "\r" not in content_type and "\n" not in content_type:
                    self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = forward

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()

    def totals(self):
        with self.lock:
            return self.requests, self.sent, self.received

    def close(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()


def trial(binary, grep, texts, substring, previous_server=None):
    server = StandaloneAntflyServer(
        str(previous_server or binary), "127.0.0.1", 0, storage_engine="local"
    )
    session = requests.Session()
    meter = None
    table = "documents"
    url = f"{server.api_url}/tables/{table}"
    fields = {
        "uri": "original_url",
        "path": "filename",
        "revision": "version",
        "indexed_at": "indexed_at",
        "permissions": "permissions",
        "metadata": "metadata",
    }

    def api(method, path, body=None, **kwargs):
        response = session.request(method, url + path, json=body, timeout=30, **kwargs)
        response.raise_for_status()
        return response.json() if response.content else None

    def schema(enabled):
        types = ["text", "substring"] if enabled else ["text"]
        prop = {
            "type": "string",
            "x-antfly-types": types,
            "x-antfly-analyzer": "simple",
        }
        return {
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "additionalProperties": True,
                        "properties": {"text": prop},
                    }
                }
            },
        }

    stop = threading.Event()
    peak = [0]

    def sample():
        while not stop.wait(0.05):
            peak[0] = max(peak[0], sizes(server.root)["total"])

    sampler = threading.Thread(target=sample)
    try:
        producer = {
            "type": "document_extraction",
            "config": {
                "source": {
                    "filename_field": "filename",
                    "version_field": "version",
                    "content_type_field": "mime_type",
                }
            },
        }
        indexes = {
            "units_text": {
                "type": "full_text",
                "sources": [{"artifact": "units", "field": "text"}],
            },
            "chunks_text": {
                "type": "full_text",
                "field": "text",
                "artifact_name": "chunks",
                "enrichments": [
                    {
                        "name": "units",
                        "kind": "asset",
                        "field": "url",
                        "content_type": "application/json",
                        "producer_json": json.dumps(producer),
                    },
                    {
                        "name": "chunks",
                        "kind": "chunk",
                        "field": "text",
                        "source_artifact_name": "units",
                        "chunk_size": 512,
                        "chunk_overlap": 50,
                    },
                ],
            },
        }
        api("POST", "", {"num_shards": 1, "schema": schema(False), "indexes": indexes})
        docs = {}
        for i, text in enumerate(texts):
            filename = f"sample-{i:04}.txt"
            docs[filename] = {
                "url": "data:text/plain;base64,"
                + base64.b64encode(text.encode()).decode(),
                "original_url": f"https://corpus.example/{filename}",
                "filename": filename,
                "mime_type": "text/plain",
                "version": "sample",
                "indexed_at": 1,
                "permissions": {"public": False, "readers": ["user:self"]},
                "metadata": {},
            }
        api("POST", "/batch", {"inserts": docs, "sync_level": "write"})

        def wait_for_index():
            end = time.monotonic() + 120
            last = {}
            while time.monotonic() < end:
                for name in indexes:
                    result = api(
                        "POST",
                        "/query",
                        {
                            "full_text_index": name,
                            "full_text_search": {"match_all": {}},
                            "fields": ["_id"],
                            "limit": 1,
                        },
                    )
                    result = (result.get("responses") or [result])[0]
                    hits = result.get("hits", {})
                    total = hits.get("total", 0)
                    last[name] = (
                        total.get("value", 0) if isinstance(total, dict) else total
                    )
                if all(n >= len(texts) for n in last.values()):
                    return last
                time.sleep(0.2)
            raise RuntimeError(f"published inventory did not converge: {last}")

        inventory = wait_for_index()
        before = sizes(server.root)
        sampler.start()
        if substring:
            live = api("GET", "")
            # Use the same optimistic schema precondition as plan-search.
            version = live.get("schema", {}).get(
                "version", live.get("schema_version", 0)
            )
            api(
                "PUT",
                "/schema",
                schema(True),
                headers={"If-Match": f'"schema-{version}"'},
            )
            if previous_server:
                # Exercise the upgrade from an already-failed populated database.
                # No repair call or source replay is issued between the binaries.
                end = time.monotonic() + 30
                while time.monotonic() < end:
                    status = api("GET", "/indexes/units_text")["status"]
                    if "TextProjectionProvenanceMismatch" in json.dumps(status):
                        break
                    time.sleep(0.1)
                else:
                    raise RuntimeError(
                        "previous server did not reproduce the known load failure"
                    )
                server.binary = str(binary)
                server.restart()
            for name in indexes:
                end = time.monotonic() + 120
                while time.monotonic() < end:
                    info = api("GET", "/indexes/" + name)
                    ready = info.get("status", {}).get("readiness", {})
                    if ready.get("complete"):
                        break
                    time.sleep(0.1)
                else:
                    raise RuntimeError(
                        f"schema rebuild still pending for {name}: {ready}"
                    )
            inventory = wait_for_index()
            for name in indexes:
                observed = api(
                    "POST",
                    "/query",
                    {
                        "full_text_index": name,
                        "full_text_search": {
                            "contains": "AbsentMarkerQzx5558113",
                            "field": "text",
                        },
                        "fields": ["_id"],
                        "limit": 1,
                        "profile": True,
                        "execution": {"value_verification": {"allow_scan": False}},
                    },
                )["responses"][0]
                assert (
                    observed["status"] == 200
                    and observed["profile"]["value_verification"]["plans"][0][
                        "candidate_field"
                    ]
                ), (name, observed.get("error"))
        stop.set()
        sampler.join()
        after = sizes(server.root)
        # Lexical inventory groups hits by source. Count physical, published
        # members separately so overlapping chunks are not counted as one hit.
        cut = api(
            "POST",
            "/query",
            {
                "query": {"match_all": {}},
                "fields": ["_id"],
                "order_by": [{"field": "_id"}],
                "limit": 1,
            },
        )["responses"][0]["remote_snapshot"]
        members = {}
        for artifact in ("units", "chunks"):
            count = text_bytes = 0
            ids = list(docs)
            for start in range(0, len(ids), 100):
                request = {
                    "hierarchy": {
                        "children": {
                            "parent": {
                                "level": "source",
                                "ids": ids[start : start + 100],
                            },
                            "level": "member",
                            "artifact": artifact,
                        }
                    },
                    "order_by": [{"field": "_hierarchy.position"}],
                    "fields": ["text"],
                    "limit": 100,
                    "remote_snapshot": cut,
                }
                while True:
                    page = api("POST", "/query", request)["responses"][0]
                    assert page["remote_snapshot"] == cut
                    rows = page["hits"]["hits"]
                    count += len(rows)
                    text_bytes += sum(
                        len(row["_source"]["text"].encode()) for row in rows
                    )
                    if len(rows) < request["limit"]:
                        break
                    cursor = rows[-1]["_sort"]
                    assert cursor != request.get("search_after"), (
                        "member cursor did not advance"
                    )
                    request["search_after"] = cursor
            members[artifact] = {"count": count, "text_bytes": text_bytes}
        meter = TrafficMeter(server.url)
        endpoint = (
            f"http://127.0.0.1:{meter.server.server_port}"
            + urlsplit(server.api_url).path
        )
        config = server.root / "grep.json"
        config.write_text(
            json.dumps(
                {
                    "version": 1,
                    "endpoint": endpoint,
                    "principals": ["user:self"],
                    "tables": [
                        {
                            "name": "sample",
                            "table": table,
                            "fields": fields,
                            "streams": [
                                {
                                    "name": "extracted",
                                    "artifact": "units",
                                    "index": "units_text",
                                    "field": "text",
                                    "purpose": "extraction",
                                    "boundary": "unit",
                                    "default": True,
                                    "location_field": "provenance",
                                }
                            ],
                        }
                    ],
                }
            )
        )
        counts = Counter(
            word for text in texts for word in set(re.findall(r"[A-Za-z0-9]{3,}", text))
        )
        if not counts:
            raise ValueError(
                "the comparison needs at least one three-character ASCII word"
            )
        miss = "AbsentMarkerQzx5558113"
        while any(miss in text for text in texts):
            miss += "x"
        stats = {}
        for label, literal in [
            ("rare", min(counts, key=lambda w: (counts[w], w))),
            ("common", max(counts, key=lambda w: (counts[w], w))),
            ("miss", miss),
        ]:
            oracle = None
            stats[label] = {}
            for flag in ("-e", "-F"):
                times = []
                for _ in range(3):
                    previous = meter.totals()
                    start = time.monotonic()
                    args = [
                        str(grep),
                        "--trace",
                        "--table-config",
                        str(config),
                        flag,
                        literal,
                    ]
                    p = subprocess.run(args, capture_output=True, timeout=60)
                    times.append(1000 * (time.monotonic() - start))
                    if p.returncode not in (0, 1):
                        raise RuntimeError(p.stderr.decode()[-1600:])
                    actual = (p.returncode, p.stdout)
                    if oracle is None:
                        oracle = actual
                    assert actual == oracle, f"{label} output differs"
                    assert p.returncode == (1 if label == "miss" else 0), label
                    responses = re.findall(
                        rb"indexed query requests_total=(\d+).*?http=\d+ bytes=(\d+)",
                        p.stderr,
                    )
                    if not responses:
                        raise RuntimeError("missing grep query trace")
                count, sent, received = (
                    b - a for a, b in zip(previous, meter.totals())
                )
                stats[label][flag] = {
                    "http_requests": count,
                    "request_body_bytes": sent,
                    "response_body_bytes": received,
                    "query_response_bytes": sum(int(x[1]) for x in responses),
                    "query_responses": len(responses),
                    "median_cli_ms": round(statistics.median(times), 1),
                }
        return {
            "substring": substring,
            "source_count": len(texts),
            "indexed_parents": inventory,
            "members": members,
            "before_bytes": before,
            "after_bytes": after,
            "peak_sampled_database_bytes": max(
                before["total"], peak[0], after["total"]
            ),
            "grep": stats,
        }
    finally:
        stop.set()
        if sampler.is_alive():
            sampler.join()
        if meter is not None:
            meter.close()
        session.close()
        server.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("server", "grep", "texts"):
        parser.add_argument(arg, type=Path)
    parser.add_argument(
        "--join-members",
        type=int,
        default=1,
        help="Group adjacent sample texts to exercise overlapping chunks",
    )
    parser.add_argument(
        "--previous-server",
        type=Path,
        help="Reproduce the schema load failure with an affected binary, then reopen with the supplied server",
    )
    args = parser.parse_args()
    texts = json.loads(args.texts.read_text())
    if (
        not isinstance(texts, list)
        or not texts
        or not all(isinstance(t, str) and t for t in texts)
    ):
        parser.error("expected an array of nonempty member texts")
    if args.join_members < 1:
        parser.error("--join-members must be positive")
    if args.join_members > 1:
        texts = [
            " ".join(texts[i : i + args.join_members])
            for i in range(0, len(texts), args.join_members)
        ]
    for enabled in (True,) if args.previous_server else (False, True):
        print(
            json.dumps(
                trial(
                    args.server.resolve(),
                    args.grep.resolve(),
                    texts,
                    enabled,
                    args.previous_server.resolve() if args.previous_server else None,
                )
            ),
            flush=True,
        )
