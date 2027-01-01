#!/usr/bin/env python3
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

"""Black-box CLI contracts, including an actual HTTP decision round trip."""

import base64
from contextlib import contextmanager
import hashlib
import json
import math
import struct
import os
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BINARY = str(Path(sys.argv.pop(1)).resolve())
NATIVE_LIBRARY = str(Path(sys.argv.pop(1)).resolve())


def read_batch(path):
    data = path.read_bytes()
    if path.name.startswith("source-v5-"):
        assert data[:8] == b"AGSRC005"
        prefix, page_size = struct.unpack_from("<II", data, 8)
        records = []
        for header in range(64, 64 + 512 * 84, 84):
            h = data[header : header + 80]
            slot = struct.unpack_from("<I", data, header + 80)[0]
            if h[76:80] != b"AGB1" or not 1 <= slot <= 512 * page_size:
                continue
            size = struct.unpack_from("<I", h, 64)[0]
            offset = prefix + slot - 1 + 80
            body = data[offset : offset + size]
            if hashlib.sha256(h[:32] + h[64:] + body).digest() == h[32:64]:
                records.append((header, offset, 0, 0))
        return {"version": 5, "scores": [], "written": [], "_records": records}
    if path.suffix == ".bin":
        slot_size, ways = (
            (4096, 8)
            if path.name.startswith("source-v4-")
            else (256, 16)
            if "small" in path.name
            else (1024, 8)
            if "medium" in path.name
            else (4096, 8)
        )
        scores, written, records = [], [], []
        if path.name.startswith(("batch-v10-", "source-v4-")):
            assert data[:8] == b"AGSHD001"
            page_size, count = struct.unpack_from("<II", data, 8)
            pages = [
                4096 + (index - 1) * page_size
                for index in struct.unpack_from(f"<{count}I", data, 64)
                if index
            ]
        else:
            pages = [0]
        for page in pages:
            for way in range(ways):
                header = page + way * 80
                h = data[header : header + 80]
                if len(h) != 80 or h[76:80] not in (b"AGB1", b"AGP1"):
                    continue
                size = struct.unpack_from("<I", h, 64)[0]
                offset = (
                    page
                    + ways * 80
                    + (
                        sum(
                            struct.unpack_from("<I", data, page + prior * 80 + 64)[0]
                            for prior in range(way)
                        )
                        if h[76:80] == b"AGP1"
                        else way * (slot_size - 80)
                    )
                )
                body = data[offset : offset + size]
                if hashlib.sha256(h[:32] + h[64:] + body).digest() != h[32:64]:
                    continue
                if path.name.startswith("source-v4-"):
                    records.append((header, offset, 0, 0))
                    continue
                count = struct.unpack_from("<I", body)[0]
                values = [
                    struct.unpack_from("<dq", body, 4 + i * 16) for i in range(count)
                ]
                records.append((header, offset, len(scores), count))
                scores.extend(
                    score if math.isfinite(score) else None for score, _ in values
                )
                written.extend(
                    stamp if math.isfinite(score) else None for score, stamp in values
                )
        return {
            "version": 10 if path.name.startswith("batch-v10-") else 9,
            "scores": scores,
            "written": written,
            "_records": records,
        }
    count = struct.unpack_from("<I", data, 64)[0]
    values = [struct.unpack_from("<dq", data, 68 + i * 16) for i in range(count)]
    return {
        "key": data[:32].hex(),
        "version": 8,
        "scores": [score if math.isfinite(score) else None for score, _ in values],
        "written": [stamp if math.isfinite(score) else None for score, stamp in values],
    }


def write_batch(path, record):
    def payload(start, count):
        body = struct.pack("<I", count)
        for score, stamp in zip(
            record["scores"][start : start + count],
            record["written"][start : start + count],
        ):
            body += struct.pack(
                "<dq", score if score is not None else math.nan, stamp or 0
            )
        return body

    if "_records" in record:
        data = bytearray(path.read_bytes())
        for way, offset, start, count in record["_records"]:
            body = payload(start, count)
            h = way
            data[offset : offset + len(body)] = body
            data[h + 32 : h + 64] = hashlib.sha256(
                data[h : h + 32] + data[h + 64 : h + 80] + body
            ).digest()
        path.write_bytes(data)
    else:
        body = payload(0, len(record["scores"]))
        path.write_bytes(
            bytes.fromhex(record["key"]) + hashlib.sha256(body).digest() + body
        )


class DecisionHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            pass

    def log_message(self, *_args):
        pass

    def do_POST(self):
        # Ordered asset projection can overlap inference. A provider-only
        # measurement excludes the independently admitted index requests.
        provider_only = getattr(self.server, "measure_provider_work", False)
        self.request_active = not (provider_only and "/tables/" in self.path)
        self.request_gate = (
            getattr(self.server, "provider_lanes", None)
            if self.request_active
            else None
        )
        if self.request_gate is not None:
            self.request_gate.acquire()
        if self.request_active:
            with self.server.lock:
                self.server.active += 1
                self.server.peak = max(self.server.peak, self.server.active)
        try:
            if self.server.barrier and not self.path.startswith("/api/v1/tables/"):
                try:
                    self.server.barrier.wait(timeout=3)
                except threading.BrokenBarrierError:
                    pass
            if self.server.delay:
                time.sleep(self.server.delay)
            self.decision()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            self.finish_provider_work()

    def finish_provider_work(self):
        with self.server.lock:
            if not self.request_active:
                return
            self.request_active = False
            self.server.active -= 1
        if self.request_gate is not None:
            self.request_gate.release()

    def index_query(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.index_requests.append(
            (self.path, self.headers.get("Authorization"), body)
        )
        asset_read = bool(body.get("select")) or any(
            field.startswith("payloads.") for field in body.get("fields", [])
        )
        if body.get("select") and getattr(self.server, "select_mode", None) in (
            "reject",
            "reject422",
        ):
            self.send_response(422 if self.server.select_mode == "reject422" else 400)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if (
            not asset_read and body.get("order_by") != [{"field": "_id", "desc": False}]
        ) or (
            asset_read
            and not getattr(self.server, "allow_asset_order", False)
            and (
                "order_by" in body
                or "search_after" in body
                or "remote_snapshot" in body
            )
        ):
            self.send_response(400)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if (
            asset_read
            and getattr(self.server, "asset_mode", None) == "blocked_later"
            and len(self.server.index_requests) > 2
        ):
            self.server.asset_blocked.set()
            self.server.asset_release.wait(10)
        if asset_read and (
            (
                getattr(self.server, "asset_mode", None) == "oversized_fields"
                and sum(f.startswith("payloads.") for f in body.get("fields", [])) > 1
            )
            or (
                getattr(self.server, "asset_mode", None) == "oversized_parent_group"
                and body["limit"] > 1
            )
        ):
            self.send_response(413)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if asset_read and getattr(self.server, "asset_mode", None):
            mode = self.server.asset_mode
            if mode == "revoked":
                self.send_response(403)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if mode == "revision":
                self.server.index_documents[0]["_source"]["grep"]["revision"] = (
                    "changed"
                )
        mode = self.server.index_mode
        if body.get("search_after"):
            self.server.index_next.set()
            if mode == "blocked-prefetch":
                self.server.index_release.wait(5)
        if mode == "retry" and len(self.server.index_requests) == 1:
            self.send_response(429)
            self.send_header("Retry-After", "Sun, 06 Nov 1994 08:49:37 GMT")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if mode == "unavailable":
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if mode.startswith("embedded-retry-") and len(self.server.index_requests) == 2:
            encoded = json.dumps(
                {
                    "responses": [
                        {"status": int(mode.rsplit("-", 1)[1]), "error": "transient"}
                    ]
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)
            return
        if (
            mode == "oversized"
            or (mode == "temporary-size-limit" and len(self.server.index_requests) <= 6)
        ) and body["limit"] > 1:
            self.send_response(413)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if mode == "expired" and body.get("search_after"):
            self.send_response(409)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        after = (body.get("search_after") or [""])[0]
        docs = [doc for doc in self.server.index_documents if doc["_id"] > after]

        def candidate_matches(query, doc):
            if not query:
                return True
            if "ids" in query:
                return doc["_id"] in query["ids"]
            if "bool" in query:
                b = query["bool"]
                required = b.get("must", []) + (
                    [b["filter"]]
                    if isinstance(b.get("filter"), dict)
                    else b.get("filter", [])
                )
                return (
                    all(candidate_matches(q, doc) for q in required)
                    and not any(
                        candidate_matches(q, doc) for q in b.get("must_not", [])
                    )
                    and sum(candidate_matches(q, doc) for q in b.get("should", []))
                    >= b.get(
                        "minimum_should_match",
                        int(bool(b.get("should")) and not required),
                    )
                )
            if "disjuncts" in query:
                return any(candidate_matches(q, doc) for q in query["disjuncts"])
            if "must_not" in query:
                return not candidate_matches(query["must_not"], doc)
            if query.get("field") == "grep_trigrams_version":
                return doc["_source"].get("grep_trigrams_version") == query.get(
                    "term", query.get("equals")
                )
            if "conjuncts" in query:
                return all(candidate_matches(q, doc) for q in query["conjuncts"])
            if "contains" in query:
                value = doc.get("_source", {})
                for segment in query["field"].split("."):
                    value = value.get(segment) if isinstance(value, dict) else None
                return isinstance(value, str) and query["contains"] in value
            if query.get("field", "").endswith("._substring"):
                content = doc["_source"]["grep"]["content"]
                normalized = "".join(re.findall(r"[a-z0-9]+", content.lower()))
                term = query.get("match", query.get("regexp", "").removesuffix(".*"))
                return term in normalized
            if query.get("field") == "grep_trigrams":
                return (
                    query.get("term", query.get("equals"))
                    in doc["_source"]["grep_trigrams"]
                )
            return True

        docs = [doc for doc in docs if candidate_matches(body.get("filter_query"), doc)]
        docs = [
            doc
            for doc in docs
            if candidate_matches(body.get("query", body.get("full_text_search")), doc)
        ]
        hits = docs[: body["limit"]]
        projected = []
        for hit in hits:
            selected = {}
            for field in body["fields"]:
                parts = field.split(".")
                value = hit["_source"]
                for part in parts:
                    if not isinstance(value, dict) or part not in value:
                        break
                    value = value[part]
                else:
                    parent = selected
                    for part in parts[:-1]:
                        parent = parent.setdefault(part, {})
                    parent[parts[-1]] = value
            returned = {**hit, "_source": selected}
            if body.get("select") and getattr(self.server, "select_mode", None) in (
                "enabled",
                "partial",
            ):
                computed = {}
                missing = object()

                def evaluate(expr):
                    if "literal" in expr:
                        return expr["literal"]
                    if "field" in expr:
                        if expr["field"] == "_id":
                            return hit["_id"]
                        value = hit["_source"]
                        for part in expr["field"].split("."):
                            value = (
                                value.get(part, missing)
                                if isinstance(value, dict)
                                else missing
                            )
                        return value
                    if "ref" in expr:
                        return binding(expr["ref"])
                    if "case" in expr:
                        for branch in expr["case"]:
                            if evaluate(branch["when"]) is True:
                                return evaluate(branch["then"])
                        return evaluate(expr.get("else", {"literal": None}))
                    if "is_distinct_from" in expr:
                        return evaluate(expr["is_distinct_from"][0]) != evaluate(
                            expr["is_distinct_from"][1]
                        )
                    args = [evaluate(x) for x in expr["args"]]
                    if expr["call"] == "is_missing":
                        return args[0] is missing
                    if expr["call"] == "jsonb_extract_path_text":
                        value = args[0]
                        for part in args[1:]:
                            value = value.get(part) if isinstance(value, dict) else None
                        return value
                    if expr["call"] == "value_identity":
                        if args[0] is missing:
                            return None
                        canonical = json.dumps(
                            args[0], ensure_ascii=False, separators=(",", ":")
                        ).encode()
                        return (
                            "sv1-"
                            + hashlib.sha256(
                                b"antfly.source.value.v1\0" + canonical
                            ).hexdigest()
                        )
                    raise AssertionError(expr)

                def binding(name):
                    if name not in computed:
                        computed[name] = evaluate(body["select"][name])
                    return computed[name]

                for name in body["select"]:
                    binding(name)
                returned["_computed"] = {
                    key: None if value is missing else value
                    for key, value in computed.items()
                }
                if self.server.select_mode == "partial":
                    returned["_computed"] = {
                        name: value
                        for name, value in returned["_computed"].items()
                        if not name.endswith("_value")
                    }
                self.server.projected_asset_bytes = getattr(
                    self.server, "projected_asset_bytes", 0
                ) + sum(
                    len(value)
                    for name, value in computed.items()
                    if name.endswith("_value") and isinstance(value, str)
                )
            if asset_read:
                for field in body["fields"]:
                    if not field.startswith("payloads."):
                        continue
                    value = selected
                    for part in field.split("."):
                        value = value.get(part) if isinstance(value, dict) else None
                    if isinstance(value, str):
                        self.server.projected_asset_bytes = getattr(
                            self.server, "projected_asset_bytes", 0
                        ) + len(value)
            projected.append(returned)
        hits = projected
        if mode == "cursor" and after:
            hits = self.server.index_documents[:1]
        snapshot = "changed" if mode == "changed" and after else "fixture-snapshot-v1"
        encoded = json.dumps(
            {
                "responses": [
                    {
                        "status": (
                            409
                            if mode == "embedded-expired"
                            else 403
                            if mode == "embedded-denied"
                            else 200
                        )
                        if after
                        else 200,
                        "took": 1,
                        "remote_snapshot": snapshot,
                        "hits": {"hits": hits},
                    }
                ]
            }
        ).encode()
        self.server.index_response_bytes = getattr(
            self.server, "index_response_bytes", 0
        ) + len(encoded)
        self.send_response(200)
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    @staticmethod
    def assert_image_evidence(part):
        source = part.get("source")
        if source is None:
            assert part["image_url"].startswith("data:image/")
            return
        assert "image_url" not in part
        assert source["table"] and source["document_id"] and source["field"]
        assert source["revision"] and source["revision_field"]
        assert source["identity"].startswith("sv1-")
        assert re.fullmatch(r"[0-9a-f]{64}", source["sha256"])
        assert source["mime_type"].startswith("image/")
        assert source["byte_length"] > 0

    def decision(self):
        if "/tables/" in self.path:
            return self.index_query()
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if (
            getattr(self.server, "strict_decisions", False)
            and self.path != "/decisions"
        ):
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if getattr(self.server, "observe_provider", None):
            self.server.observe_provider(body)
        slow = getattr(self.server, "slow_first_ms", 0)
        if slow and (
            "file-0000.slides" in json.dumps(body)
            or "image-0000.png" in json.dumps(body)
        ):
            time.sleep(slow / 1000)
        if getattr(self.server, "stagger_scores", False) and any(
            "STOP(slow)" in item["input"] for item in body.get("inputs", [])
        ):
            time.sleep(2.2)
        self.server.requests.append(
            (self.path, self.headers.get("Authorization"), body)
        )
        self.server.client_ports.append(self.client_address[1])
        with self.server.lock:
            hook = getattr(self.server, "on_provider", None)
            self.server.on_provider = None
        if hook:
            hook()
        single = "input" in body
        visual = single and isinstance(body["input"], list)
        if single:
            assert "inputs" not in body and "context_version" not in body
            text = body["input"]
            if visual:
                parts = [p for message in body["input"] for p in message["content"]]
                assert [p["type"] for p in parts] == ["input_text", "input_image"]
                self.assert_image_evidence(parts[1])
                text = "TARGET 1: STOP\n" + parts[0]["text"]
            body = {**body, "inputs": [{"id": "single", "input": text}]}
        if any(isinstance(item["input"], list) for item in body.get("inputs", [])):
            body = json.loads(json.dumps(body))
            for item in body["inputs"]:
                if isinstance(item["input"], list):
                    parts = [p for message in item["input"] for p in message["content"]]
                    assert [p["type"] for p in parts] == ["input_text", "input_image"]
                    self.assert_image_evidence(parts[1])
                    item["input"] = "TARGET 1: STOP\n" + parts[0]["text"]
        if body.get("context_version") == 1:
            body = json.loads(json.dumps(body))
            for item in body["inputs"]:
                if "context_index" in item:
                    item["input"] = (
                        body["contexts"][item["context_index"]] + "\n" + item["input"]
                    )
        if self.server.mode == "reject_visual_first" and any(
            item["id"] == "slide-1" for item in body.get("inputs", [])
        ):
            self.send_response(413)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.server.mode == "split_partial":
            text = body["inputs"][0]["input"]
            status = (
                413
                if "LEFT" in text and "RIGHT" in text
                else 503
                if "RIGHT" in text
                else 0
            )
            if status:
                self.send_response(status)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
        if self.server.mode == "prefetch" and len(self.server.requests) == 1:
            self.server.prefetch_seen = self.server.index_next.wait(2)
        if getattr(self.server, "hold_directory", False) and any(
            item["id"] == "directory" and "blocked" in item["input"]
            for item in body.get("inputs", [])
        ):
            self.server.directory_blocked.set()
            self.server.directory_release.wait(5)
        if self.server.mode == "http_error" or (
            self.server.mode == "fail_second" and len(self.server.requests) == 2
        ):
            self.send_response(429)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if (
            self.server.mode in ("transient", "retry_date")
            and len(self.server.requests) == 1
        ) or (self.server.mode == "split" and len(body["inputs"]) > 1):
            self.send_response(429 if self.server.mode != "split" else 413)
            if self.server.mode == "retry_date":
                self.send_header("Retry-After", "Sun, 06 Nov 1994 08:49:37 GMT")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        data = []
        for i, item in enumerate(body["inputs"]):
            # A deterministic protocol fixture; this is not a model quality test.
            target = "\n".join(
                line
                for line in item["input"].splitlines()
                if line.startswith("TARGET ") and ":" in line
            )
            data.append(
                {
                    "input_index": i,
                    "id": item["id"],
                    "answers": [
                        {
                            "name": "relevant",
                            "type": "predicate",
                            "decision_method": "typed",
                            "probability": (
                                0.95
                                if "STOP HIGH" in target
                                else (
                                    0.7
                                    if "STOP LOW" in target
                                    else 0.9
                                    if "STOP" in target
                                    else 0.1
                                )
                            ),
                        }
                    ],
                }
            )
        if self.server.mode in ("reject_lines", "accept_lines", "reject_line_policy"):
            for row in data:
                refined = body["inputs"][row["input_index"]]["id"].startswith("refine-")
                row["answers"][0]["probability"] = (
                    (0.9 if refined else 0.1)
                    if self.server.mode == "accept_lines"
                    else (0.1 if refined else 0.9)
                )
        if self.server.mode == "reject_blocks":
            for row in data:
                if body["inputs"][row["input_index"]]["id"].startswith("region-"):
                    row["answers"][0]["probability"] = 0.1
        if self.server.mode == "exploration":
            for row in data:
                if body["inputs"][row["input_index"]]["id"].split("@")[0] in (
                    "directory",
                    "file-preview",
                ):
                    row["answers"][0]["probability"] = 0.9
        for row in data:
            prototype = row["answers"][0]
            row["answers"] = [
                {**prototype, "name": q["name"]} for q in body["questions"]
            ]
        if self.server.mode == "reject_line_policy":
            for row in data:
                for answer in row["answers"]:
                    answer["probability"] = (
                        0.1
                        if answer["name"].startswith("include_")
                        and body["inputs"][row["input_index"]]["id"].startswith(
                            "refine-"
                        )
                        else 0.9
                    )
        if self.server.mode == "duplicate":
            data[-1]["input_index"] = 0
        if self.server.mode == "similarity":
            data[0]["answers"][0]["decision_method"] = "embedding_similarity"
        if self.server.mode == "out_of_range":
            data[0]["answers"][0]["probability"] = 1.1
        if getattr(self.server, "after_decision", None):
            self.server.after_decision()
        if single:
            for answer in data[0]["answers"]:
                if answer.get("decision_method") == "typed":
                    answer.pop("decision_method", None)
        if self.server.mode == "refusal":
            data[0]["answers"][0] = {
                "name": "relevant",
                "type": "refusal",
                "refusal": "fixture",
            }
        if self.server.mode == "abstained":
            data[0]["answers"][0]["abstained"] = True
        if self.server.mode == "duplicate_question":
            data[0]["answers"].append(data[0]["answers"][0])
        response = (
            {"answers": data[0]["answers"]}
            if single
            else {"data": list(reversed(data))}
        )
        response["usage"] = {"input_tokens": 10, "output_tokens": 2}
        encoded = json.dumps(response).encode()
        if getattr(self.server, "measure_provider_work", False):
            # Account decision work before exposing the completed response.
            # Otherwise a client can read the body and release its lane before
            # this Python handler reaches finally(), inflating peak by one.
            self.finish_provider_work()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


class CliTests(unittest.TestCase):
    def table_config(self, documents, page_size=1, **options):
        self.server.index_documents = [
            {"_id": str(i), "_sort": [str(i)], "_score": 0, "_source": {"grep": doc}}
            for i, doc in enumerate(documents)
        ]
        for row in self.server.index_documents:
            content = row["_source"]["grep"]["content"].encode()
            row["_source"]["grep_trigrams_version"] = "raw-byte-trigrams-v1"
            row["_source"]["grep_trigrams"] = sorted(
                {content[i : i + 3].hex() for i in range(len(content) - 2)}
            )
        config = {
            "version": 1,
            "endpoint": f"http://127.0.0.1:{self.server.server_port}/api/v1",
            "page_size": page_size,
            "tables": [{"name": "source files", "alias": "sources"}],
            **options,
        }
        self.env["GREPAF_TABLE_TOKEN"] = "independent-table-token"
        return str(self.write("tables.json", json.dumps(config)))

    def indexed_doc(self, path="retry.py", content="STOP retry enforcement\n"):
        return {
            "version": 1,
            "path": path,
            "uri": "s3://example/" + path,
            "content": content,
            "revision": "version-42",
            "indexed_at": 1700000000,
            "permissions": {"public": True, "readers": []},
            "metadata": {"provider": "s3"},
            "regions": [{"start_line": 1, "end_line": 1}],
        }

    def test_positive_globs_override_types_in_local_and_indexed_discovery(self):
        documents = [
            self.indexed_doc(path) for path in ("x.py", "x.txt", ".x.py", ".x.txt")
        ]
        config = self.table_config(documents, page_size=8)
        for doc in documents:
            self.write(doc["path"], doc["content"])
        for flags, expected in (
            (["-tpy", "-g", "*.txt"], {"x.txt", ".x.txt"}),
            (["-Tpy", "-g", "*.py"], {"x.py", ".x.py"}),
            (["-tpy", "-g", "*"], {"x.py", "x.txt", ".x.py", ".x.txt", "tables.json"}),
        ):
            local = self.raw_cli("--files", *flags)
            self.assertEqual(
                {p.removeprefix("./") for p in local.stdout.decode().splitlines()},
                expected,
            )
            indexed = self.raw_cli("--files", "--table-config", config, *flags)
            self.assertEqual(
                set(indexed.stdout.decode().splitlines()), expected - {"tables.json"}
            )

    def test_trim_and_color_output_combinations_match_ripgrep(self):
        oracle = shutil.which("rg")
        if not oracle:
            self.skipTest("ripgrep unavailable")
        for pattern in ("k", "k+", " +", "^", "^|k", "k|$", "a*"):
            for source in (b"  kk kk\n", b"\tkk\n", b"kk", b"\n"):
                for flags in (
                    ["--color=always", "--trim"],
                    ["--color=always", "-o", "-b"],
                    ["--color=always", "-o", "-b", "--colors=column:fg:blue"],
                    ["--color=always", "--max-columns=2"],
                    ["--color=always", "--trim", "-o"],
                ):
                    expected = subprocess.run(
                        [oracle, *flags, pattern],
                        input=source,
                        capture_output=True,
                        env=self.env,
                        timeout=5,
                    )
                    actual = self.raw_cli(
                        *flags, pattern, input=source, code=expected.returncode
                    )
                    self.assertEqual(
                        actual.stdout, expected.stdout, (flags, pattern, source)
                    )

    def test_finite_width_preserves_vimgrep_repetitions(self):
        oracle = shutil.which("rg")
        if not oracle:
            self.skipTest("ripgrep unavailable")
        for source in (b"aa aa\n", b"  aa aa\n"):
            flags = ["--vimgrep", "--max-columns=100", "a+"]
            expected = subprocess.run(
                [oracle, *flags], input=source, capture_output=True, env=self.env
            )
            self.assertEqual(self.raw_cli(*flags, input=source).stdout, expected.stdout)

    def test_dense_literal_output_at_batch_boundaries(self):
        for count in (4095, 4096, 4097, 32768, 262144):
            self.write("dense", "k " * count + "\n")
            for flags in ([], ["--no-mmap"], ["--block-buffered"]):
                with self.subTest(count=count, flags=flags):
                    self.assertEqual(
                        self.raw_cli("-o", *flags, "k", "dense").stdout, b"k\n" * count
                    )

    def test_replay_width_and_null_delimiters_match_rg(self):
        oracle = shutil.which("rg")
        if not oracle:
            self.skipTest("ripgrep unavailable")
        for source in (b"aa\n", b"  aa a\n\taa\n", b"aa\x00", b"aa\r\n"):
            for pattern in ("a", "a+", "[ a]+", "a|$"):
                for flags in (
                    ["-o", "--max-columns=1"],
                    ["-o", "--max-columns=1", "--max-columns-preview"],
                    ["--color=always", "--max-columns=1", "--null-data"],
                    [
                        "--color=always",
                        "--max-columns=1",
                        "--null-data",
                        "--max-columns-preview",
                    ],
                    ["-o", "--color=always", "--max-columns=1"],
                    ["-o", "--trim", "--max-columns=1"],
                ):
                    with self.subTest(source=source, pattern=pattern, flags=flags):
                        expected = subprocess.run(
                            [oracle, *flags, pattern],
                            input=source,
                            capture_output=True,
                            env=self.env,
                        )
                        actual = self.raw_cli(
                            *flags, pattern, input=source, code=expected.returncode
                        )
                        self.assertEqual(actual.stdout, expected.stdout)

    def test_cached_only_reports_misses_and_never_calls_provider(self):
        self.write("a.py", "STOP\nnoise\n")
        args = [
            *self.decision_args(),
            "--json",
            "--unit",
            "line",
            "--context-lines=0",
            "a.py",
        ]
        cold = self.raw_cli(*args, "--cached-only", code=2)
        self.assertIn(b"DecisionCacheMiss", cold.stderr)
        self.assertEqual(self.server.requests, [])
        first = self.raw_cli(*args)
        count = len(self.server.requests)
        warm = self.raw_cli(*args, "--cached-only", "--max-requests=0")
        summary = json.loads(warm.stdout.splitlines()[-1])
        self.assertEqual(summary["requests"], 0)
        self.assertTrue(summary["stats"]["complete"])
        self.assertEqual(summary["stats"]["source_cache_hits"], 1)
        self.assertEqual(len(self.server.requests), count)
        self.write("a.py", "STOP changed\nnoise\n")
        partial = self.raw_cli(*args, "--cached-only", code=2)
        self.assertIn(b"DecisionCacheMiss", partial.stderr)
        self.assertEqual(len(self.server.requests), count)
        self.assertIn(b"STOP", first.stdout)
        for extra in (
            ["--no-cache"],
            ["--cache-ttl=0"],
            ["--pre=cat"],
            ["--table-config=missing"],
        ):
            self.raw_cli(*args, "--cached-only", *extra, code=2)
        self.assertEqual(len(self.server.requests), count)

    def test_native_warm_cache_does_not_open_inference_library(self):
        if b"linux-musl static" in self.raw_cli("--version").stdout:
            self.skipTest("static musl cannot load fixture")
        library = self.root / Path(NATIVE_LIBRARY).name
        shutil.copyfile(NATIVE_LIBRARY, library)
        self.write("a.py", "STOP\nnoise\n" * 16)
        args = [
            "--ask",
            "retry",
            "--model",
            "fixture",
            "--backend=local",
            "--library",
            str(library),
            "--unit=line",
            "--context-lines=0",
            "--threads=4",
            "a.py",
        ]
        first = self.raw_cli(*args)
        library.unlink()
        self.assertEqual(self.raw_cli(*args).stdout, first.stdout)
        self.assertEqual(self.raw_cli(*args, "--cached-only").stdout, first.stdout)
        self.assertEqual(self.server.requests, [])
        self.write("a.py", "STOP changed\n")
        self.raw_cli(*args, code=2)

    def test_score_cache_reuses_changed_batch_shapes_and_model_revision(self):
        self.write("a.txt", "STOP\nnoise\n" * 20)
        args = [
            *self.decision_args(),
            "--unit=line",
            "--context-lines=0",
            "--threads=1",
            "a.txt",
        ]
        first = self.raw_cli(*args, "--batch-size=8", "--model-revision=v1")
        count = len(self.server.requests)
        second = self.raw_cli(
            *args, "--batch-size=3", "--model-revision=v1", "--cached-only"
        )
        self.assertEqual(second.stdout, first.stdout)
        self.assertEqual(len(self.server.requests), count)
        self.raw_cli(*args, "--model-revision=v2", "--cached-only", code=2)
        self.assertEqual(len(self.server.requests), count)
        self.assertLessEqual(
            (self.root / ".cache/grepaf/decisions/scores-v2.bin").stat().st_size,
            4 * 1024 * 1024,
        )

    def test_parallel_score_creation_times_survive_slow_siblings(self):
        self.write("a.py", "STOP(slow)\n" + "".join(f"STOP({i})\n" for i in range(7)))
        self.server.stagger_scores = True
        self.raw_cli(
            *self.decision_args(),
            "--cache-dir=scores",
            "--unit=line",
            "--context-lines=0",
            "--no-refine",
            "--threads=4",
            "--batch-size=2",
            "a.py",
        )
        directory = self.root / "scores"
        batches = [
            timestamp
            for path in directory.glob("batch-v10-*")
            for timestamp in read_batch(path)["written"]
            if timestamp is not None
        ]
        data = (directory / "scores-v2.bin").read_bytes()
        scalars = [
            struct.unpack_from("<q", data, offset + 32)[0]
            for offset in range(0, len(data) - 63, 64)
            if any(data[offset : offset + 32])
            and data[offset + 48 : offset + 64]
            == hashlib.sha256(data[offset : offset + 48]).digest()[:16]
        ]
        self.assertEqual(len(batches), 8)
        # Concurrent disposable-cache collisions may evict individual records.
        self.assertGreaterEqual(len(scalars), 2)
        self.assertGreaterEqual(max(scalars) - min(scalars), 2)
        self.assertLessEqual(min(batches), min(scalars))
        self.assertGreaterEqual(max(batches), max(scalars))

    def test_parallel_mixed_cache_wave_only_budgets_unresolved_inputs(self):
        self.write("a.py", "".join(f"STOP({i})\n" for i in range(40)))
        args = [
            *self.decision_args(),
            "--json",
            "--unit=line",
            "--context-lines=0",
            "--threads=4",
            "--batch-size=2",
            "--no-refine",
            "a.py",
        ]
        self.raw_cli(*args)
        before = len(self.server.requests)
        self.write(
            "a.py", "".join(f"STOP({i})\n" for i in range(39)) + "STOP(changed)\n"
        )
        repaired = self.raw_cli(*args, "--max-requests=1")
        summary = json.loads(repaired.stdout.splitlines()[-1])
        self.assertEqual(summary["requests"], 1)
        self.assertEqual(summary["cache_hits"], 39)
        self.assertTrue(summary["stats"]["complete"])
        learned = self.server.requests[before:]
        self.assertEqual(sum(len(body["inputs"]) for _, _, body in learned), 1)
        before = len(self.server.requests)
        self.write(
            "a.py",
            "STOP(another)\n"
            + "".join(f"STOP({i})\n" for i in range(1, 39))
            + "STOP(changed)\n",
        )
        partial = self.raw_cli(*args, "--cached-only", "--max-requests=0", code=2)
        summary = json.loads(partial.stdout.splitlines()[-1])
        self.assertEqual(summary["requests"], 0)
        # The failed first wave contains eight inputs; its seven cached rows
        # survive, while later waves are not visited after the explicit miss.
        self.assertEqual(summary["cache_hits"], 7)
        self.assertEqual(summary["stats"]["matches"], 7)
        self.assertFalse(summary["stats"]["complete"])
        self.assertEqual(len(self.server.requests), before)

    def test_parallel_scalar_hits_are_promoted_and_clean_batches_stay_untouched(self):
        self.write("a.txt", "".join(f"STOP({i})\n" for i in range(8)))
        args = [
            *self.decision_args(),
            "--unit=line",
            "--context-lines=0",
            "--threads=4",
            "--batch-size=2",
            "--no-refine",
            "--cache-dir=scores",
            "a.txt",
        ]
        expected = self.raw_cli(*args).stdout
        directory = self.root / "scores"
        for path in directory.glob("batch-v10-*"):
            path.unlink()
        calls = len(self.server.requests)
        self.assertEqual(expected, self.raw_cli(*args, "--max-requests=1").stdout)
        self.assertEqual(calls, len(self.server.requests))
        paths = list(directory.glob("batch-v10-*"))
        self.assertTrue(paths, "scalar-only waves must create batch records")
        (directory / "scores-v2.bin").unlink()
        self.assertEqual(expected, self.raw_cli(*args, "--cached-only").stdout)

        def headers():
            result = {}
            for path in directory.glob("batch-v10-*"):
                raw = path.read_bytes()
                for way, _, _, _ in read_batch(path)["_records"]:
                    header = raw[way : way + 80]
                    result[header[:32]] = header
            return result

        before = headers()
        self.write(
            "a.txt", "".join(f"STOP({i})\n" for i in range(7)) + "STOP(changed)\n"
        )
        self.raw_cli(*args, "--max-requests=1")
        after = headers()
        self.assertGreaterEqual(
            sum(after.get(key) == value for key, value in before.items()),
            3,
            "unaffected batch headers must not be rewritten",
        )

    def test_source_preparation_cache_reuse_revision_and_corruption(self):
        self.write("a.py", "def retry():\n    STOP()\n")
        args = [*self.decision_args(), "--json", "a.py"]
        self.raw_cli(*args)
        warm = self.raw_cli(*args)
        self.assertEqual(
            json.loads(warm.stdout.splitlines()[-1])["stats"]["source_cache_hits"], 1
        )
        records = list((self.root / ".cache/grepaf/decisions").glob("source-v5-*"))
        self.assertEqual(len(records), 1)
        if os.name != "nt":
            self.assertEqual(records[0].stat().st_mode & 0o777, 0o600)
        records[0].write_bytes(b"corrupt")
        repaired = self.raw_cli(*args)
        self.assertEqual(
            json.loads(repaired.stdout.splitlines()[-1])["stats"]["source_cache_hits"],
            0,
        )
        self.assertGreater(records[0].stat().st_size, 64)
        self.write("a.py", "def retry():\n    STOP_changed()\n")
        changed = self.raw_cli(*args)
        self.assertEqual(
            json.loads(changed.stdout.splitlines()[-1])["stats"]["source_cache_hits"], 0
        )

    def test_source_v4_migration_preserves_readonly_and_validates_before_promotion(
        self,
    ):
        self.write("a.py", "def retry():\n    STOP()\n")
        args = [*self.decision_args(), "--json", "--threads=1", "a.py"]
        self.raw_cli(*args)
        directory = self.root / ".cache/grepaf/decisions"
        shard = next(directory.glob("source-v5-*"))
        data = shard.read_bytes()
        header, offset, _, _ = read_batch(shard)["_records"][0]
        h = bytearray(data[header : header + 80])
        size = struct.unpack_from("<I", h, 64)[0]
        body = data[offset : offset + size]
        h[76:80] = b"AGP1"
        h[32:64] = hashlib.sha256(h[:32] + h[64:] + body).digest()
        bucket = int.from_bytes(h[:2], "little") % 1024
        old = directory / f"source-v4-prepared-{bucket % 16:02x}.bin"
        prefix = bytearray(4096)
        prefix[:8] = b"AGSHD001"
        struct.pack_into("<II", prefix, 8, 32768, 64)
        struct.pack_into("<I", prefix, 64 + (bucket // 16) * 4, 1)
        artifact = bytes(prefix) + h + bytes(7 * 80) + body
        old.write_bytes(artifact)
        shard.unlink()
        readonly = self.raw_cli(*args, "--cached-only", "--max-requests=0")
        self.assertEqual(
            json.loads(readonly.stdout.splitlines()[-1])["stats"]["source_cache_hits"],
            1,
        )
        self.assertFalse(list(directory.glob("source-v5-*")))
        normal = self.raw_cli(*args)
        self.assertEqual(
            json.loads(normal.stdout.splitlines()[-1])["stats"]["source_parses"], 0
        )
        self.assertTrue(list(directory.glob("source-v5-*")))
        self.assertEqual(old.read_bytes(), artifact)
        next(directory.glob("source-v5-*")).unlink()
        old.write_bytes(artifact[:-1] + bytes([artifact[-1] ^ 1]))
        corrupt = self.raw_cli(*args)
        self.assertEqual(
            json.loads(corrupt.stdout.splitlines()[-1])["stats"]["source_cache_hits"], 0
        )

    def test_source_v3_promotes_only_after_validated_normal_reads(self):
        self.write("a.py", "def retry():\n    STOP()\n")
        args = [*self.decision_args(), "--json", "--threads=1", "a.py"]
        self.raw_cli(*args)
        directory = self.root / ".cache/grepaf/decisions"
        shard = next(directory.glob("source-v5-*"))
        data = shard.read_bytes()
        header, offset, _, _ = read_batch(shard)["_records"][0]
        h = bytearray(data[header : header + 80])
        size = struct.unpack_from("<I", h, 64)[0]
        body = data[offset : offset + size]
        h[76:80] = b"AGP1"
        h[32:64] = hashlib.sha256(h[:32] + h[64:] + body).digest()
        old = directory / f"source-v3-{int.from_bytes(h[:2], 'little') % 1024:03x}.bin"
        old.write_bytes(h + bytes(3 * 80) + body)
        shard.unlink()
        warm = self.raw_cli(*args, "--cached-only", "--max-requests=0")
        self.assertEqual(
            json.loads(warm.stdout.splitlines()[-1])["stats"]["source_cache_hits"], 1
        )
        self.assertFalse(list(directory.glob("source-v5-*")))
        normal = self.raw_cli(*args)
        self.assertEqual(
            json.loads(normal.stdout.splitlines()[-1])["stats"]["source_parses"], 0
        )
        self.assertTrue(list(directory.glob("source-v5-*")))
        self.assertEqual(old.read_bytes(), h + bytes(3 * 80) + body)
        self.write("large.txt", "STOP\n" * 600)
        large_args = [
            *self.decision_args(),
            "--json",
            "--no-refine",
            "--threads=1",
            "large.txt",
        ]
        self.raw_cli(*large_args)
        large_cache = max(directory.glob("source-v3-*"), key=lambda p: p.stat().st_size)
        before_bytes = large_cache.read_bytes()
        before_mtime = large_cache.stat().st_mtime_ns
        warm_large = self.raw_cli(*large_args)
        self.assertEqual(
            json.loads(warm_large.stdout.splitlines()[-1])["stats"][
                "source_cache_hits"
            ],
            1,
        )
        self.assertEqual(large_cache.read_bytes(), before_bytes)
        self.assertEqual(large_cache.stat().st_mtime_ns, before_mtime)

    def test_rebatching_preserves_each_scores_original_expiry(self):
        self.write("a", "STOP\nnoise\n" * 8)
        args = [
            *self.decision_args(),
            "--unit=line",
            "--context-lines=0",
            "--threads=1",
            "--cache-dir=scores",
            "a",
        ]
        self.raw_cli(*args, "--batch-size=8")
        directory = self.root / "scores"
        self.raw_cli(*args, "--batch-size=3")
        for path in directory.glob("batch-v10-*"):
            data = read_batch(path)
            self.assertEqual(data["version"], 10)
            data["written"] = [
                1 if score is not None else None for score in data["scores"]
            ]
            write_batch(path, data)
        # The file itself is fresh; only the individual evidence is expired.
        table = directory / "scores-v2.bin"
        data = bytearray(table.read_bytes())
        for offset in range(0, len(data), 64):
            record = data[offset : offset + 64]
            if len(record) == 64 and any(record[:32]):
                record[32:40] = (1).to_bytes(8, "little", signed=True)
                record[48:64] = hashlib.sha256(record[:48]).digest()[:16]
                data[offset : offset + 64] = record
        table.write_bytes(data)
        before = len(self.server.requests)
        expired = self.raw_cli(*args, "--cached-only", "--batch-size=3", code=2)
        self.assertIn(b"DecisionCacheMiss", expired.stderr)
        self.assertEqual(len(self.server.requests), before)

    def test_v6_batches_migrate_without_refreshing_original_evidence_age(self):
        self.write("a", "STOP\nnoise\n")
        args = [
            *self.decision_args(),
            "--unit=line",
            "--threads=1",
            "--cache-dir=scores",
            "a",
        ]
        first = self.raw_cli(*args)
        directory = self.root / "scores"
        for path in directory.glob("batch-v10-*"):
            record = read_batch(path)
            raw = path.read_bytes()
            for way, _, start, count in record["_records"]:
                key = raw[way : way + 32].hex()
                old = path.with_name("batch-v6-" + key)
                old.write_text(
                    json.dumps(
                        {
                            "version": 6,
                            "scores": record["scores"][start : start + count],
                        }
                    )
                )
            path.unlink()
        (directory / "scores-v2.bin").unlink(missing_ok=True)
        count = len(self.server.requests)
        self.assertEqual(self.raw_cli(*args, "--cached-only").stdout, first.stdout)
        self.assertEqual(len(self.server.requests), count)
        for path in directory.glob("batch-v6-*"):
            os.utime(path, (1, 1))
        self.raw_cli(*args, "--cached-only", code=2)
        self.assertEqual(len(self.server.requests), count)

    def test_previous_artifact_layout_migrates_without_provider_calls(self):
        self.write("a.py", "def retry():\n    STOP()\n")
        args = [
            *self.decision_args(),
            "--json",
            "--threads=1",
            "--cache-dir=scores",
            "a.py",
        ]
        self.raw_cli(*args)
        directory = self.root / "scores"
        old_times = []
        for path in list(directory.glob("*.bin")):
            if path.name == "scores-v2.bin":
                path.unlink()
                continue
            data = path.read_bytes()
            is_source = path.name.startswith(("source-v3-", "source-v5-"))
            size, ways, buckets = (
                (262144, 4, 1024)
                if is_source
                else (256, 16, 4096)
                if "small" in path.name
                else (1024, 8, 2048)
                if "medium" in path.name
                else (4096, 8, 512)
            )
            entries = (
                [(way * 80, None) for way in range(ways)]
                if path.name.startswith("source-v3-")
                else [
                    (header, offset)
                    for header, offset, _, _ in read_batch(path)["_records"]
                ]
            )
            for header, body_offset in entries:
                h = data[header : header + 80]
                if len(h) != 80 or h[76:] not in (b"AGB1", b"AGP1"):
                    continue
                length = struct.unpack_from("<I", h, 64)[0]
                offset = (
                    body_offset
                    if body_offset is not None
                    else ways * 80
                    + (
                        sum(
                            struct.unpack_from("<I", data, prior * 80 + 64)[0]
                            for prior in range(header // 80)
                        )
                        if h[76:] == b"AGP1"
                        else (header // 80) * (size - 80)
                    )
                )
                body = data[offset : offset + length]
                key = h[:32]
                # All tested score shapes fit the same old size class.
                namespace = (
                    "source-v2"
                    if is_source
                    else path.name.rsplit("-", 1)[0].replace("v10", "v8")
                )
                bucket = int.from_bytes(key[:2], "little") % buckets
                old_way = 0
                while (directory / f"{namespace}-{bucket:03x}-{old_way}").exists():
                    old_way += 1
                old = directory / f"{namespace}-{bucket:03x}-{old_way}"
                old.write_bytes(key + hashlib.sha256(body).digest() + body)
                if not is_source:
                    old_times.extend(read_batch(old)["written"])
            path.unlink()
        calls = len(self.server.requests)
        result = self.raw_cli(*args, "--max-requests=1")
        self.assertEqual(calls, len(self.server.requests))
        self.assertEqual(
            json.loads(result.stdout.splitlines()[-1])["stats"]["source_cache_hits"], 1
        )
        self.assertTrue(list(directory.glob("source-v5-*")))
        new_times = [
            stamp
            for path in directory.glob("batch-v10-*")
            for stamp in read_batch(path)["written"]
        ]
        self.assertEqual(sorted(old_times), sorted(new_times))

    def test_indexed_projection_avoids_unused_content_and_metadata(self):
        document = self.indexed_doc("large.py", "STOP\n" + "x" * 262144)
        document["metadata"] = {"unused": "z" * 262144}
        config = self.table_config([document], max_response_bytes=2048)
        listing = self.raw_cli("--table-config", config, "--files")
        self.assertEqual(listing.stdout, b"large.py\n")
        fields = self.server.index_requests[0][2]["fields"]
        self.assertNotIn("grep", fields)
        self.assertNotIn("grep.content", fields)
        self.assertIn("grep.permissions", fields)
        document["content"] = "STOP\n"
        config = self.table_config([document], max_response_bytes=2048)
        self.server.index_requests.clear()
        self.assertIn(b"STOP", self.raw_cli("--table-config", config, "STOP").stdout)
        self.assertIn("grep.content", self.server.index_requests[0][2]["fields"])
        self.assertNotIn("grep.metadata", self.server.index_requests[0][2]["fields"])

    def test_indexed_decision_lexical_candidates_preserve_results(self):
        docs = [
            self.indexed_doc("a.py", "STOP target\n"),
            self.indexed_doc("b.py", "irrelevant\n"),
            self.indexed_doc("c.py", "other\n"),
        ]
        config = self.table_config(docs)
        args = [*self.decision_args(), "--unit=line", "--no-cache", "-F", "-e", "STOP"]
        first = self.raw_cli("--table-config", config, *args)
        before = len(self.server.index_requests)
        config = self.table_config(
            docs,
            tables=[
                {
                    "name": "source files",
                    "candidate_index": {"version": 1, "field": "grep_trigrams"},
                }
            ],
        )
        self.server.index_requests.clear()
        second = self.raw_cli("--table-config", config, *args)
        self.assertEqual(second.stdout, first.stdout)
        self.assertLessEqual(len(self.server.index_requests), before)
        self.assertIn(
            "grep_trigrams", json.dumps(self.server.index_requests[0][2]["query"])
        )

    def test_indexed_source_scope_survives_disabled_score_caching(self):
        config = self.table_config([self.indexed_doc()])
        args = [
            "--table-config",
            config,
            *self.decision_args(),
            "--cache-ttl=0",
            "--json",
        ]
        self.raw_cli(*args)
        warm = self.raw_cli(*args)
        self.assertEqual(
            json.loads(warm.stdout.splitlines()[-1])["stats"]["source_cache_hits"], 1
        )
        self.server.index_documents[0]["_source"]["grep"]["permissions"]["readers"] = [
            "new-reader"
        ]
        changed = self.raw_cli(*args)
        self.assertEqual(
            json.loads(changed.stdout.splitlines()[-1])["stats"]["source_cache_hits"], 0
        )

    def test_indexed_cache_scope_tracks_permissions_revision_and_principals(self):
        docs = [self.indexed_doc()]
        config = self.table_config(docs)
        args = ["--table-config", config, *self.decision_args()]
        self.raw_cli(*args)
        requests = len(self.server.requests)
        self.raw_cli(*args)
        self.assertEqual(len(self.server.requests), requests)
        self.server.index_documents[0]["_source"]["grep"]["revision"] = "new-version"
        self.raw_cli(*args)
        self.assertGreater(len(self.server.requests), requests)
        requests = len(self.server.requests)
        self.server.index_documents[0]["_source"]["grep"]["permissions"]["readers"] = [
            "new-reader"
        ]
        self.raw_cli(*args)
        self.assertGreater(len(self.server.requests), requests)
        requests = len(self.server.requests)
        self.server.index_documents[0]["_source"]["grep"]["permissions"]["public"] = (
            False
        )
        self.raw_cli(*args, code=1)
        self.assertEqual(len(self.server.requests), requests)

    def test_torn_score_table_records_are_cache_misses(self):
        self.write("a", "STOP\nnoise\n")
        args = [
            *self.decision_args(),
            "--unit=line",
            "--context-lines=0",
            "--cache-dir=scores",
            "a",
        ]
        self.raw_cli(*args, "--batch-size=8")
        table = self.root / "scores/scores-v2.bin"
        table.write_bytes(b"torn record")
        # Changed batching avoids the exact-batch tier, forcing table validation.
        self.raw_cli(*args, "--batch-size=1", "--cached-only", code=2)
        requests = len(self.server.requests)
        self.raw_cli(*args, "--batch-size=1")
        self.assertGreater(len(self.server.requests), requests)

    def test_portable_catalog_uses_normal_tables_without_cloud_login(self):
        self.table_config([self.indexed_doc(content="needle\n")])
        source = {
            "id": "source-one",
            "alias": "manuals",
            "table": "source files",
            "document_field": "grep",
            "status": "searchable",
            "filter": {"equals": "source-one", "field": "source_id"},
        }
        catalog = {
            "version": 2,
            "endpoint": f"http://127.0.0.1:{self.server.server_port}/api/v1",
            "sources": [source],
            "principals": [],
        }
        path = str(self.write("catalog.json", json.dumps(catalog)))
        result = self.raw_cli(
            "--catalog",
            path,
            "--source",
            "manuals",
            "--source",
            "source-one",
            "needle",
        )
        self.assertIn(b"needle", result.stdout)
        self.assertEqual(len(self.server.index_requests), 1)
        for request_path, token, body in self.server.index_requests:
            self.assertEqual(request_path, "/api/v1/tables/source%20files/query")
            self.assertEqual(token, "Bearer independent-table-token")
            self.assertIn("source-one", json.dumps(body["filter_query"]))
        self.raw_cli("doctor", "--catalog", path, code=2)
        listed = self.raw_cli("sources", "--json", "--catalog", path)
        self.assertEqual(
            json.loads(listed.stdout),
            [{"id": "source-one", "alias": "manuals", "status": "searchable"}],
        )
        self.assertEqual(len(self.server.index_requests), 1)
        result = self.raw_cli("--catalog", path, "--source", "all", "needle")
        self.assertIn(b"needle", result.stdout)
        for state in ("stale", "syncing", "pending"):
            source["status"] = state
            self.write("catalog.json", json.dumps(catalog))
            before = len(self.server.index_requests)
            result = self.raw_cli("--catalog", path, "needle", code=2)
            self.assertIn(b"SourceNotSearchable", result.stderr)
            self.assertEqual(len(self.server.index_requests), before)
        source["status"] = "searchable"
        source["valid_until"] = 1
        self.write("catalog.json", json.dumps(catalog))
        result = self.raw_cli("--catalog", path, "needle", code=2)
        self.assertIn(b"SourceNotSearchable", result.stderr)
        result = self.raw_cli(
            "--catalog", path, "--url", "http://localhost:8080", "needle", code=2
        )
        self.assertIn(b"ConflictingSourceOptions", result.stderr)
        self.raw_cli("--catalog", "missing.json", "--help")
        source.pop("valid_until")
        for missing in ("filter", "status"):
            incomplete = dict(source)
            incomplete.pop(missing)
            catalog["sources"] = [incomplete]
            self.write("catalog.json", json.dumps(catalog))
            before = len(self.server.index_requests)
            self.raw_cli("--catalog", path, "needle", code=2)
            self.assertEqual(len(self.server.index_requests), before)

    def test_indexed_manual_selectors_preserve_configured_alias_namespace(self):
        tables = [
            {"name": "physical-a", "alias": "physical-b"},
            {"name": "physical-b", "alias": "other"},
            {"name": "unaliased"},
        ]
        config = self.table_config(
            [self.indexed_doc(content="needle\n")], tables=tables
        )
        for selector, physical in (
            ("physical-b", "physical-a"),
            ("other", "physical-b"),
            ("unaliased", "unaliased"),
        ):
            with self.subTest(selector=selector):
                self.server.index_requests.clear()
                self.raw_cli(
                    "--table-config",
                    config,
                    "--table",
                    selector,
                    "--table",
                    selector,
                    "needle",
                )
                self.assertEqual(len(self.server.index_requests), 2)
                self.assertTrue(
                    all(
                        path == f"/api/v1/tables/{physical}/query"
                        for path, _, _ in self.server.index_requests
                    )
                )
        self.server.index_requests.clear()
        result = self.raw_cli(
            "--table-config", config, "--table", "physical-a", "needle", code=2
        )
        self.assertIn(b"UnknownTable", result.stderr)
        self.assertEqual(self.server.index_requests, [])

    def test_indexed_exact_scan_cursor_provenance_and_lexical_parity(self):
        documents = [
            self.indexed_doc("a.py", "before\nhit twice hit\n"),
            self.indexed_doc("b.go", "hit once\n"),
        ]
        config = self.table_config(documents)
        result = self.raw_cli(
            "--table-config", config, "--table", "sources", "--json", "hit"
        )
        events = [json.loads(row) for row in result.stdout.splitlines()]
        matches = [row for row in events if row["type"] == "match"]
        self.assertEqual(
            [(row["path"], row["line_number"]) for row in matches],
            [("a.py", 2), ("b.go", 1)],
        )
        self.assertEqual(matches[0]["source"]["revision"], "version-42")
        self.assertEqual(matches[0]["source"]["freshness"], "indexed")
        self.assertEqual(matches[0]["source"]["snapshot"], "fixture-snapshot-v1")
        self.assertEqual(events[-1]["stats"]["index_requests"], 3)
        self.assertEqual(len(self.server.index_requests), 3)
        for path, token, body in self.server.index_requests:
            self.assertEqual(path, "/api/v1/tables/source%20files/query")
            self.assertEqual(token, "Bearer independent-table-token")
            self.assertNotIn("grep", body["fields"])
            self.assertIn("grep.content", body["fields"])
            self.assertIn("grep.metadata", body["fields"])
            self.assertIn("grep.regions", body["fields"])
        self.assertEqual(
            self.server.index_requests[1][2]["remote_snapshot"], "fixture-snapshot-v1"
        )
        self.assertEqual(self.server.index_requests[1][2]["search_after"], ["0"])
        self.write("a.py", documents[0]["content"])
        local = [
            json.loads(row)
            for row in self.raw_cli("--json", "hit", "a.py").stdout.splitlines()
        ]
        local_match = next(row for row in local if row["type"] == "match")
        for field in ("line_number", "byte_offset", "text", "data"):
            self.assertEqual(local_match[field], matches[0][field])
        self.assertEqual(local_match["source"]["backend"], "local")

    def test_indexed_json_projects_contract_without_unrelated_payloads(self):
        doc = self.indexed_doc("a.txt", "STOP\n")
        doc["unused_payload"] = "x" * 100000
        doc["metadata"] = {"owner": "雪"}
        doc["regions"] = [{"start_line": 1, "end_line": 1}]
        config = self.table_config([doc], max_response_bytes=8192)
        result = self.raw_cli("--table-config", config, "--json", "STOP")
        rows = [json.loads(row) for row in result.stdout.splitlines()]
        match = next(row for row in rows if row["type"] == "match")
        self.assertEqual(match["source"]["metadata"], doc["metadata"])
        self.assertEqual(match["source"]["source_regions"], doc["regions"])
        self.assertTrue(rows[-1]["stats"]["complete"])
        self.assertNotIn(
            "grep.unused_payload", self.server.index_requests[0][2]["fields"]
        )

    def test_indexed_logical_contains_query_pushdown(self):
        docs = [
            self.indexed_doc("a.py", "TARGET xyz\n"),
            self.indexed_doc("b.py", "irrelevant\n"),
            self.indexed_doc("c.py", "TAR-GET xyz\n"),
            self.indexed_doc("d.py", "target xyz\n"),
        ]
        config = self.table_config(docs)
        for flags in (
            ["-F", "TARGET"],
            ["TAR.*xyz"],
            ["-F", "-e", "TARGET", "-e", "irrelevant"],
        ):
            self.server.index_requests.clear()
            actual = self.raw_cli("--table-config", config, *flags)
            body = self.server.index_requests[0][2]
            self.assertIn("disjuncts", body["query"])
            for leaf in body["query"]["disjuncts"]:
                self.assertIn("contains", leaf)
                self.assertEqual(leaf["field"], "grep.content")
                self.assertTrue(leaf["case_sensitive"])
            self.assertTrue(body["execution"]["value_verification"]["allow_scan"])
            self.assertNotIn("full_text_search", body)
            self.assertNotIn("full_text_index", body)
            self.assertNotIn("grep_scan", body)
            self.assertEqual(body["order_by"], [{"field": "_id", "desc": False}])
            if flags == ["-F", "TARGET"]:
                self.assertIn(b"a.py", actual.stdout)
                self.assertNotIn(b"c.py", actual.stdout)
                self.assertNotIn(b"d.py", actual.stdout)
        for flags in (
            ["--json", "TARGET"],
            ["--stats", "TARGET"],
            ["-v", "TARGET"],
            ["--files-without-match", "TARGET"],
            ["--include-zero", "-c", "TARGET"],
            ["-Fi", "TARGET"],
            ["-P", "(?<=T)ARGET"],
            ["--encoding", "latin1", "TARGET"],
        ):
            self.server.index_requests.clear()
            self.raw_cli("--table-config", config, *flags)
            self.assertIn("match_all", self.server.index_requests[0][2]["query"], flags)
        self.server.index_requests.clear()
        self.raw_cli(
            "--table-config",
            config,
            "--table-filter",
            '{"term":"active","field":"status"}',
            "TARGET",
        )
        self.assertEqual(
            self.server.index_requests[0][2]["filter_query"],
            {"term": "active", "field": "status"},
        )

    def test_indexed_conservative_candidates_preserve_exact_results(self):
        documents = [
            self.indexed_doc("a.py", "TARGET xyz\n"),
            self.indexed_doc("b.py", "irrelevant\n"),
            self.indexed_doc("c.py", "TAR GET xyz\n"),
        ]
        args = ["-F", "TARGET"]
        baseline = self.raw_cli(
            "--table-config", self.table_config(documents), *args
        ).stdout
        config = self.table_config(
            documents,
            tables=[
                {
                    "name": "source files",
                    "candidate_index": {"version": 1, "field": "grep_trigrams"},
                }
            ],
        )
        self.server.index_requests = []
        result = self.raw_cli("--table-config", config, *args)
        self.assertEqual(result.stdout, baseline)
        self.assertEqual(len(self.server.index_requests), 2)
        filters = self.server.index_requests[0][2]["query"]["conjuncts"][1][
            "disjuncts"
        ][0]["conjuncts"][1]["disjuncts"][0]["conjuncts"]
        self.assertTrue(
            all(term["field"] == "grep_trigrams" and "term" in term for term in filters)
        )
        self.server.index_documents[1]["_source"].pop("grep_trigrams_version")
        self.server.index_requests = []
        self.assertEqual(self.raw_cli("--table-config", config, *args).stdout, baseline)
        self.assertEqual(len(self.server.index_requests), 2)
        for flags in (
            ["--files"],
            ["-F", "-v", "TARGET"],
            ["-F", "--files-without-match", "TARGET"],
            ["-F", "--include-zero", "-c", "TARGET"],
            ["-Fi", "TARGET"],
            ["-F", "-e", "TARGET", "-e", "TA"],
            ["-F", "TA"],
            ["--json", "-F", "TARGET"],
            ["--stats", "-F", "TARGET"],
        ):
            self.server.index_requests = []
            self.raw_cli("--table-config", config, *flags)
            self.assertNotIn(
                "grep_trigrams",
                json.dumps(self.server.index_requests[0][2].get("query")),
                flags,
            )
        self.server.index_requests = []
        self.raw_cli(
            "--table-config",
            config,
            "--table-filter",
            '{"term":"active","field":"state"}',
            *args,
        )
        self.assertEqual(
            self.server.index_requests[0][2]["filter_query"],
            {"term": "active", "field": "state"},
        )

    def test_indexed_globs_types_permissions_and_server_filter(self):
        denied = self.indexed_doc("secret.py")
        denied["permissions"] = {"public": False, "readers": ["alice"]}
        config = self.table_config(
            [denied, self.indexed_doc("b.go"), self.indexed_doc("c.py")]
        )
        output = self.raw_cli(
            "--table-config",
            config,
            "--files",
            "-tpy",
            "--table-filter",
            '{"term":"active","field":"state"}',
        ).stdout
        self.assertEqual(output, b"c.py\n")
        self.assertEqual(
            self.server.index_requests[0][2]["filter_query"],
            {"term": "active", "field": "state"},
        )
        config = self.table_config([denied], principals=["alice"])
        self.assertEqual(
            self.raw_cli("--table-config", config, "--files").stdout, b"secret.py\n"
        )
        self.raw_cli("--table-config", config, "-g!*.py", "STOP", code=1)

    def test_indexed_failures_budgets_and_retry_preserve_partial_results(self):
        for mode, message in [
            ("expired", "IndexSnapshotExpired"),
            ("embedded-expired", "IndexSnapshotExpired"),
            ("embedded-denied", "IndexAuthorizationFailed"),
            ("changed", "IndexSnapshotChanged"),
            ("cursor", "InvalidIndexCursor"),
        ]:
            with self.subTest(mode=mode):
                config = self.table_config(
                    [self.indexed_doc("a.py"), self.indexed_doc("b.py")]
                )
                self.server.index_mode = mode
                self.server.index_requests = []
                result = self.raw_cli(
                    "--table-config", config, "--json", "STOP", code=2
                )
                rows = [json.loads(row) for row in result.stdout.splitlines()]
                self.assertTrue(any(row["type"] == "match" for row in rows))
                self.assertTrue(any(row.get("message") == message for row in rows))
                self.assertFalse(rows[-1]["stats"]["complete"])
        self.server.index_mode = "ok"
        config = self.table_config([self.indexed_doc("a.py"), self.indexed_doc("b.py")])
        self.raw_cli(
            "--table-config", config, "--max-index-documents", "1", "STOP", code=2
        )
        self.server.index_mode = "retry"
        self.server.index_requests = []
        self.assertEqual(
            self.raw_cli("--table-config", config, "-l", "STOP").stdout, b"a.py\nb.py\n"
        )
        self.assertEqual(len(self.server.index_requests), 4)
        self.raw_cli("--table-config", config, "--table", "unknown", "STOP", code=2)

    def test_indexed_embedded_transients_retry_same_snapshot_and_cursor(self):
        for status in (408, 429, 500, 503):
            with self.subTest(status=status):
                config = self.table_config(
                    [self.indexed_doc("a.py"), self.indexed_doc("b.py")]
                )
                self.server.index_mode = f"embedded-retry-{status}"
                self.server.index_requests = []
                result = self.raw_cli(
                    "--table-config", config, "--retries", "2", "-l", "STOP"
                )
                self.assertEqual(result.stdout, b"a.py\nb.py\n")
                self.assertEqual(len(self.server.index_requests), 4)
                self.assertEqual(
                    self.server.index_requests[1][2], self.server.index_requests[2][2]
                )
        self.server.index_mode = "embedded-retry-503"
        self.server.index_requests = []
        result = self.raw_cli(
            "--table-config", config, "--retries", "0", "-l", "STOP", code=2
        )
        self.assertEqual(result.stdout, b"a.py\n")
        self.assertIn(b"IndexTemporarilyUnavailable", result.stderr)
        self.assertEqual(len(self.server.index_requests), 2)

        self.server.index_mode = "unavailable"
        self.server.index_requests = []
        result = self.raw_cli(
            "--table-config", config, "--retries", "0", "-l", "STOP", code=2
        )
        self.assertEqual(result.stdout, b"")
        self.assertIn(b"IndexTemporarilyUnavailable", result.stderr)
        self.assertEqual(len(self.server.index_requests), 1)

        config = self.table_config(
            [self.indexed_doc(f"{i}.py") for i in range(4)], page_size=2
        )
        self.server.index_mode = "embedded-retry-413"
        self.server.index_requests = []
        result = self.raw_cli("--table-config", config, "-l", "STOP")
        self.assertEqual(result.stdout, b"0.py\n1.py\n2.py\n3.py\n")
        failed, retried = [r[2] for r in self.server.index_requests[1:3]]
        self.assertEqual(failed["search_after"], retried["search_after"])
        self.assertEqual(failed["remote_snapshot"], retried["remote_snapshot"])
        self.assertEqual((failed["limit"], retried["limit"]), (2, 1))

    def test_indexed_regex_and_union_candidates_are_conservative(self):
        documents = [
            self.indexed_doc("a", "TARGET 42\n"),
            self.indexed_doc("b", "other value\n"),
            self.indexed_doc("c", "irrelevant\n"),
        ]
        config = self.table_config(
            documents,
            tables=[
                {
                    "name": "source files",
                    "candidate_index": {"version": 1, "field": "grep_trigrams"},
                }
            ],
        )
        for args in (
            [r"TARGET \d+"],
            ["-F", "-e", "TARGET", "-e", "other"],
            ["-e", r"TARGET \d+", "-e", "other.*value"],
        ):
            with self.subTest(args=args):
                self.server.index_requests = []
                optimized = self.raw_cli("--table-config", config, *args).stdout
                self.assertIn(
                    "grep_trigrams",
                    json.dumps(self.server.index_requests[0][2]["query"]),
                )
                self.assertEqual(
                    len(self.server.index_requests), 2 if len(args) == 1 else 3
                )
                for d in self.server.index_documents:
                    d["_source"].pop("grep_trigrams_version", None)
                self.server.index_requests = []
                self.assertEqual(
                    self.raw_cli("--table-config", config, *args).stdout, optimized
                )
                self.assertEqual(
                    len(self.server.index_requests), 2 if len(args) == 1 else 3
                )
                config = self.table_config(
                    documents,
                    tables=[
                        {
                            "name": "source files",
                            "candidate_index": {"version": 1, "field": "grep_trigrams"},
                        }
                    ],
                )

    def test_indexed_and_local_decision_results_share_ranking_and_evidence(self):
        self.server.mode = "exploration"
        config = self.table_config(
            [self.indexed_doc("indexed.py", "def retry():\n    STOP()\n")]
        )
        self.write("local.py", "def retry():\n    STOP()\n")
        result = self.raw_cli(
            "ask",
            "retry enforcement",
            "--table-config",
            config,
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--no-cache",
            "--broad",
            "--json",
            "local.py",
        )
        rows = [json.loads(row) for row in result.stdout.splitlines()]
        files = [row for row in rows if row["type"] == "file"]
        self.assertEqual({row["path"] for row in files}, {"local.py", "indexed.py"})
        self.assertEqual(
            {row["source"]["backend"] for row in files}, {"local", "antfly"}
        )
        for row in files:
            self.assertTrue(row["parse_complete"])
            self.assertEqual(row["selection"]["query"], "retry enforcement")
            self.assertIn("retry", {lead["name"] for lead in row["reading_leads"]})
        self.assertEqual(rows[-1]["stats"]["files"], 2)
        self.assertTrue(
            all(
                token != "Bearer independent-table-token"
                for _, token, _ in self.server.requests
            )
        )

    def test_indexed_json_expansion_has_a_separate_memory_budget(self):
        config = self.table_config(
            [self.indexed_doc(content="STOP " + "x" * 262144)], max_page_memory=16384
        )
        result = self.raw_cli("--table-config", config, "--json", "STOP", code=2)
        events = [json.loads(row) for row in result.stdout.splitlines()]
        self.assertTrue(
            any(row.get("message") == "IndexPageMemoryExceeded" for row in events)
        )
        self.assertFalse(events[-1]["stats"]["complete"])

    def test_indexed_multiline_source_budget_counts_each_byte_once(self):
        content = "hit\nagain\n"
        config = self.table_config([self.indexed_doc(content=content)])
        self.raw_cli(
            "--table-config",
            config,
            "-UF",
            "hit\nagain",
            "--max-source-bytes",
            str(len(content)),
        )
        self.raw_cli(
            "--table-config",
            config,
            "-UF",
            "hit\nagain",
            "--max-source-bytes",
            str(len(content) - 1),
            code=2,
        )

    def test_indexed_adaptive_pages_preserve_snapshot_and_do_not_duplicate(self):
        config = self.table_config(
            [self.indexed_doc("a.py"), self.indexed_doc("b.py")], page_size=4
        )
        self.server.index_mode = "oversized"
        output = self.raw_cli("--table-config", config, "-l", "STOP").stdout
        self.assertEqual(output, b"a.py\nb.py\n")
        self.assertEqual(
            [row[2]["limit"] for row in self.server.index_requests[:3]], [4, 2, 1]
        )
        self.assertTrue(
            all(
                row[2].get("remote_snapshot") == "fixture-snapshot-v1"
                for row in self.server.index_requests
                if row[2].get("search_after")
            )
        )

    def test_indexed_page_growth_backs_off_on_repeated_server_limit(self):
        documents = [self.indexed_doc(f"doc-{i}.txt") for i in range(24)]
        config = self.table_config(documents, page_size=4)
        self.server.index_documents.sort(key=lambda row: row["_id"])
        self.server.index_mode = "oversized"
        result = self.raw_cli(
            "--table-config", config, "--max-requests", "32", "-l", "STOP"
        )
        self.assertCountEqual(
            result.stdout.decode().splitlines(), [d["path"] for d in documents]
        )
        sizes = [body["limit"] for _, _, body in self.server.index_requests]
        self.assertEqual(sizes[:3], [4, 2, 1])
        self.assertIn(2, sizes[3:])

        self.server.index_mode = "temporary-size-limit"
        self.server.index_requests.clear()
        result = self.raw_cli(
            "--table-config", config, "--max-requests", "22", "-l", "STOP"
        )
        self.assertCountEqual(
            result.stdout.decode().splitlines(), [d["path"] for d in documents]
        )
        self.assertEqual(self.server.index_requests[-1][2]["limit"], 4)

    def test_indexed_search_accepts_unknown_index_timestamp(self):
        doc = self.indexed_doc("a.py")
        del doc["indexed_at"]
        config = self.table_config([doc])
        result = self.raw_cli("--table-config", config, "-l", "STOP")
        self.assertEqual(result.stdout, b"a.py\n")
        self.server.mode = "exploration"
        rendered = self.raw_cli(
            "ask",
            "retry enforcement",
            "--table-config",
            config,
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--broad",
            "--no-cache",
        ).stdout
        self.assertIn(b" (indexed snapshot)", rendered)
        self.assertNotIn(b"indexed_at=", rendered)

    def test_indexed_nested_contract_and_timestamp_sorting(self):
        docs = [self.indexed_doc("a.py"), self.indexed_doc("b.py")]
        docs[0]["modified_at"] = 200
        docs[1]["modified_at"] = 100
        config = self.table_config(
            docs, tables=[{"name": "nested", "document_field": "source.grep"}]
        )
        for hit, doc in zip(self.server.index_documents, docs):
            hit["_source"] = {"source": {"grep": doc}}
        output = self.raw_cli(
            "--table-config", config, "--sort", "modified", "-l", "STOP"
        ).stdout
        self.assertEqual(output, b"b.py\na.py\n")
        self.assertIn("source.grep.content", self.server.index_requests[0][2]["fields"])
        self.raw_cli("--table-config", config, "--sort", "created", "STOP", code=2)

    def test_indexed_decision_discovery_respects_dependency_directories(self):
        self.server.mode = "exploration"
        config = self.table_config(
            [self.indexed_doc("node_modules/a.py"), self.indexed_doc("src/b.py")]
        )
        args = [
            "ask",
            "retry enforcement",
            "--table-config",
            config,
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--json",
            "--broad",
            "--no-cache",
        ]
        rows = [json.loads(row) for row in self.raw_cli(*args).stdout.splitlines()]
        self.assertEqual(
            [row["path"] for row in rows if row["type"] == "file"], ["src/b.py"]
        )
        rows = [
            json.loads(row)
            for row in self.raw_cli(*args, "--include-dependencies").stdout.splitlines()
        ]
        self.assertEqual(
            {row["path"] for row in rows if row["type"] == "file"},
            {"src/b.py", "node_modules/a.py"},
        )

    def test_indexed_contract_rejects_unknown_version_and_missing_permissions(self):
        for key, value in [
            ("version", 99),
            ("permissions", None),
            ("indexed_at", "yesterday"),
        ]:
            doc = self.indexed_doc()
            doc[key] = value
            config = self.table_config([doc])
            self.raw_cli("--table-config", config, "STOP", code=2)
        self.raw_cli("--table", "sources", "STOP", code=2)

    @unittest.skipIf(os.name == "nt", "POSIX cooperative signal contract")
    def test_interrupt_cancels_provider_and_emits_partial_summary(self):
        self.write("retry.py", "STOP retry\n")
        self.server.delay = 2
        process = subprocess.Popen(
            [BINARY, *self.decision_args(), "--json", "--no-cache", "retry.py"],
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 5
            while self.server.active == 0 and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertGreater(self.server.active, 0)
            process.send_signal(signal.SIGINT)
            stdout, stderr = process.communicate(timeout=3)
            self.assertEqual(process.returncode, 2, stderr.decode())
            rows = [json.loads(row) for row in stdout.splitlines()]
            self.assertFalse(rows[-1]["stats"]["complete"])
            self.assertTrue(any(row.get("message") == "Canceled" for row in rows))
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()
            self.server.delay = 0
            deadline = time.monotonic() + 3
            while self.server.active and time.monotonic() < deadline:
                time.sleep(0.01)

    @unittest.skipIf(os.name == "nt", "POSIX stdin cancellation contract")
    def test_interrupt_does_not_wait_for_stdin_eof(self):
        process = subprocess.Popen(
            [BINARY, "--json", "hit"],
            cwd=self.root,
            env=self.env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            process.stdin.write(b"hit first\n")
            process.stdin.flush()
            ready, _, _ = select.select([process.stdout], [], [], 5)
            self.assertTrue(ready)
            # Leave the pipe open and its producer idle.
            process.send_signal(signal.SIGINT)
            process.wait(timeout=3)
            stdout = process.stdout.read()
            stderr = process.stderr.read()
            self.assertEqual(process.returncode, 2, stderr.decode())
            rows = [json.loads(row) for row in stdout.splitlines()]
            self.assertFalse(rows[-1]["stats"]["complete"])
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            process.stdin.close()
            process.stdout.close()
            process.stderr.close()

    def test_indexed_sorting_and_pending_output_budget(self):
        config = self.table_config([self.indexed_doc("z.py"), self.indexed_doc("a.py")])
        self.assertEqual(
            self.raw_cli(
                "--table-config", config, "--sort", "path", "-l", "STOP"
            ).stdout,
            b"a.py\nz.py\n",
        )
        self.server.mode = "exploration"
        result = self.raw_cli(
            "ask",
            "retry enforcement",
            "--table-config",
            config,
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--json",
            "--broad",
            "--no-cache",
            "--max-pending-output",
            "64",
            code=2,
        )
        rows = [json.loads(row) for row in result.stdout.splitlines()]
        self.assertFalse(rows[-1]["stats"]["complete"])
        self.assertTrue(
            any(row.get("message") == "PendingOutputBudgetExceeded" for row in rows)
        )

    def test_decision_cache_expiry_and_explicit_bypass(self):
        self.write("a", "STOP retry\n")
        args = [*self.decision_args(), "--cache-dir", "scores", "a"]
        self.raw_cli(*args)
        requests = len(self.server.requests)
        self.raw_cli(*args)
        self.assertEqual(len(self.server.requests), requests)
        for cache in (self.root / "scores").iterdir():
            if cache.name.startswith("batch-v10-"):
                record = read_batch(cache)
                record["written"] = [
                    1 if score is not None else None for score in record["scores"]
                ]
                write_batch(cache, record)
            os.utime(cache, (1, 1))
        table = self.root / "scores/scores-v2.bin"
        data = bytearray(table.read_bytes())
        for offset in range(0, len(data), 64):
            record = data[offset : offset + 64]
            if len(record) == 64 and any(record[:32]):
                record[32:40] = (1).to_bytes(8, "little", signed=True)
                record[48:64] = hashlib.sha256(record[:48]).digest()[:16]
                data[offset : offset + 64] = record
        table.write_bytes(data)
        self.raw_cli(*args)
        self.assertGreater(len(self.server.requests), requests)
        requests = len(self.server.requests)
        self.raw_cli(*args, "--cache-ttl", "0")
        self.assertGreater(len(self.server.requests), requests)

    @unittest.skipIf(os.name == "nt", "POSIX preprocessor executable contract")
    def test_completed_file_output_does_not_wait_for_other_files(self):
        self.write("a.txt", "unused\n")
        self.write("b.txt", "unused\n")
        pre = self.write(
            "pre.py",
            "#!/usr/bin/env python3\nimport pathlib, sys, time\nif pathlib.Path(sys.argv[1]).name == 'a.txt':\n    print('hit')\nelse:\n    while not pathlib.Path('release').exists(): time.sleep(0.01)\n    print('miss')\n",
        )
        pre.chmod(0o755)
        process = subprocess.Popen(
            [BINARY, "--pre", str(pre), "-j2", "-l", "hit", "a.txt", "b.txt"],
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            ready, _, _ = select.select([process.stdout], [], [], 5)
            self.assertTrue(
                ready, "completed file was retained until the other preprocessor exited"
            )
            first = process.stdout.readline()
            self.assertEqual(first, b"a.txt\n")
            self.assertIsNone(process.poll())
        finally:
            self.write("release", "")
            stdout, stderr = process.communicate(timeout=5)
        self.assertEqual(process.returncode, 0, stderr.decode())
        self.assertEqual(stdout, b"")

    def test_pinned_local_differential_fixtures(self):
        fixtures = json.loads(
            Path(__file__).with_name("local_fixtures.json").read_text()
        )
        for case in fixtures["cases"]:
            with self.subTest(args=case["args"], subject=case["input"][:50]):
                actual = self.raw_cli(
                    *case["args"],
                    input=base64.b64decode(case["input"]),
                    code=case["code"],
                )
                self.assertEqual(actual.stdout, base64.b64decode(case["stdout"]))

    def test_labeled_coding_search_pipeline(self):
        result = subprocess.run(
            [
                sys.executable,
                str(Path(__file__).parents[1] / "bench/evaluate.py"),
                BINARY,
                "--fixture",
                "--min-recall",
                "1",
                "--min-precision",
                "1",
            ],
            capture_output=True,
            check=False,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        report = json.loads(result.stdout)
        self.assertEqual(report["evaluation"], "fixture_pipeline")
        self.assertEqual(
            len(report["questions"]),
            len(
                json.loads(Path(__file__).with_name("relevance.json").read_text())[
                    "questions"
                ]
            ),
        )

    def test_generated_differential_goldens(self):
        import differential

        manifest = json.loads(
            Path(__file__).with_name("generated_fixtures.json").read_text()
        )
        for index, case in enumerate(manifest["cases"]):
            source = base64.b64decode(case["input"])
            with self.subTest(index=index, args=case["args"]):
                result = self.raw_cli(*case["args"], input=source, code=case["code"])
                actual = (
                    differential.normalized_output(case["args"], result.stdout)
                    if case["code"] in (0, 1)
                    else b""
                )
                self.assertEqual(actual, base64.b64decode(case["stdout"]))

    def test_pinned_pcre2_dialect_fixtures(self):
        fixtures = json.loads(
            Path(__file__).with_name("pcre2_dialect_fixtures.json").read_text()
        )
        for case in fixtures["cases"]:
            with self.subTest(args=case["args"]):
                actual = self.raw_cli(
                    *case["args"],
                    input=base64.b64decode(case["input"]),
                    code=case["code"],
                )
                self.assertEqual(actual.stdout, base64.b64decode(case["stdout"]))

    @classmethod
    def setUpClass(cls):
        # The fixture must not turn an eight-lane client into a five-connection
        # SYN-backlog benchmark. Real provider work is bounded separately.
        ThreadingHTTPServer.request_queue_size = 256
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), DecisionHandler)
        cls.server.daemon_threads = True
        cls.server.lock = threading.Lock()
        cls.server.active = cls.server.peak = 0
        cls.server.delay = 0
        cls.server.barrier = None
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="grepaf-test-")
        self.root = Path(self.temp.name)
        (self.root / ".git").mkdir()
        self.env = {
            k: v
            for k, v in os.environ.items()
            # The CLI also accepts this shared model-directory fallback. Keep
            # host model caches out of fixture paths and cache transcripts.
            if k != "ANTFLY_INFERENCE_MODELS_DIR"
            and not k.startswith(("GREPAF_", "RIPGREP_", "JG_", "GIT_CONFIG"))
        }
        self.env["HOME"] = str(self.root)
        self.env["XDG_CONFIG_HOME"] = str(self.root / "config")
        # A host XDG override must not merge independent fixture caches.
        self.env["XDG_CACHE_HOME"] = str(self.root / ".cache")
        self.server.asset_mode = None
        self.server.select_mode = None
        self.server.projected_asset_bytes = 0
        self.server.index_response_bytes = 0
        self.server.asset_blocked = threading.Event()
        self.server.asset_release = threading.Event()
        self.server.observe_provider = None
        self.server.slow_first_ms = 0
        self.server.on_provider = None
        self.server.allow_asset_order = False
        self.server.requests = []
        self.server.client_ports = []
        self.server.index_requests = []
        self.server.index_next = threading.Event()
        self.server.index_release = threading.Event()
        self.server.prefetch_seen = False
        self.server.index_documents = []
        self.server.index_mode = "ok"
        self.server.mode = "ok"
        self.server.peak = 0
        self.server.strict_decisions = False
        self.server.stagger_scores = False
        self.server.measure_provider_work = False
        self.server.after_decision = None
        self.server.delay = 0
        self.server.barrier = None

    def tearDown(self):
        self.temp.cleanup()

    def write(self, name, text):
        p = self.root / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(text.encode() if isinstance(text, str) else text)
        return p

    def run_cli(self, *args, input=None, code=0):
        result = subprocess.run(
            [BINARY, "-nH", "--no-cache", "--no-refine", "--retries=0", "-j1", *args],
            check=False,
            cwd=self.root,
            env=self.env,
            input=input,
            capture_output=True,
            timeout=15,
        )
        self.assertEqual(
            result.returncode, code, result.stderr.decode(errors="replace")
        )
        self.assertNotIn(b"leaked", result.stderr)
        return result

    def ask(self, *args, code=0):
        return self.run_cli(
            "--ask",
            "enforces retry budget",
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            *args,
            code=code,
        )

    def test_pcre2_lookaround_backreferences_captures_and_auto_engine(self):
        self.write("pcre", "name=abc abc\nname=abc xyz\nÉÉ\n")
        self.assertEqual(
            self.raw_cli("-Po", r"(?<=name=)(\w+) \1", "pcre").stdout, b"abc abc\n"
        )
        self.assertEqual(
            self.raw_cli("--engine=auto", "-o", r"(?<=name=)\w+", "pcre").stdout,
            b"abc\nabc\n",
        )
        self.assertEqual(
            self.raw_cli(
                "-Po", "-r", "${word}", r"(?<word>\w+) (?=abc)", "pcre"
            ).stdout,
            b"abc\n",
        )
        self.raw_cli("-P", "(", "pcre", code=2)

    def test_compressed_native_formats_and_concatenated_gzip(self):
        import bz2
        import gzip
        import lzma

        data = b"first\nhit compressed\nlast\n"
        for ext, encoded in [
            ("gz", gzip.compress(data)),
            ("xz", lzma.compress(data)),
            ("bz2", bz2.compress(data)),
            ("lzma", lzma.compress(data, format=lzma.FORMAT_ALONE)),
        ]:
            self.write("a." + ext, encoded)
            self.assertEqual(
                self.raw_cli("-z", "hit", "a." + ext).stdout, b"hit compressed\n"
            )
        self.write(
            "multi.gz", gzip.compress(b"hit one\n") + gzip.compress(b"hit two\n")
        )
        self.assertEqual(
            self.raw_cli("-z", "hit", "multi.gz").stdout, b"hit one\nhit two\n"
        )
        self.write("bad.gz", b"not gzip")
        self.raw_cli("-z", "hit", "bad.gz", code=2)

    def test_multiquery_shares_source_and_request(self):
        self.write("a", "STOP\n")
        self.raw_cli(
            *self.decision_args(),
            "--query",
            "another question",
            "--unit",
            "line",
            "--no-cache",
            "a",
        )
        self.assertEqual(len(self.server.requests), 1)
        body = self.server.requests[0][2]
        self.assertEqual(len(body["questions"]), 2)
        self.assertEqual(len(body["inputs"]), 1)

    def test_failed_single_input_split_never_caches_partial_score(self):
        self.write("a.txt", "LEFT noise " * 80 + "\n" + "RIGHT STOP retry " * 40 + "\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--chunk-lines=1000",
            "--retries=0",
            "--threads=1",
            "--cache-dir=scores",
            "a.txt",
        ]
        self.server.mode = "split_partial"
        self.raw_cli(*args, code=2)
        self.assertEqual(len(self.server.requests), 3)
        # Old cache generations could publish the low left-half score under
        # the whole input. Such records must not reenter through migration.
        body = self.server.requests[0][2]
        old_key = hashlib.sha256()
        for part in [
            b"grepaf-decisions-v5",
            self.decision_args()[-1].encode(),
            b"fixture",
            b"",
            b"http",
            b"",
            b"",
            b"find retry enforcement",
            b"region",
            b"direct",
            hashlib.sha256(b"").digest(),
            body["inputs"][0]["input"].encode(),
        ]:
            old_key.update(len(part).to_bytes(8, "little"))
            old_key.update(part)
        for field in (b"filters", b"only", b"not"):
            old_key.update(field)
        (self.root / "scores" / old_key.hexdigest()).write_text("0.1")
        self.server.mode = "ok"
        self.server.requests.clear()
        result = self.raw_cli(*args)
        self.assertTrue(
            self.server.requests,
            "whole input must be reevaluated after an incomplete subdivision",
        )
        self.assertIn(b"STOP", result.stdout)
        calls = len(self.server.requests)
        self.assertEqual(result.stdout, self.raw_cli(*args).stdout)
        self.assertEqual(len(self.server.requests), calls)

    def test_compact_json_preserves_matches_and_references_file_provenance(self):
        for name in ("a", "b"):
            self.write(name, "STOP retry\n" * 64)
        for extra in ([], [*self.decision_args(), "--no-cache", "--no-refine"]):
            regular = self.raw_cli(
                "--json",
                *extra,
                "STOP" if not extra else "a",
                *(["a", "b"] if not extra else []),
            )
            compact = self.raw_cli(
                "--json-compact",
                *extra,
                "STOP" if not extra else "a",
                *(["a", "b"] if not extra else []),
            )
            rows = [json.loads(line) for line in compact.stdout.splitlines()]
            legacy = [json.loads(line) for line in regular.stdout.splitlines()]
            files = {}
            matches = []
            for row in rows:
                self.assertEqual(row["result_schema_version"], 2)
                if row["type"] == "begin":
                    self.assertNotIn(row["file_id"], files)
                    files[row["file_id"]] = row
                    self.assertIn("source", row)
                elif row["type"] in ("match", "context", "end"):
                    self.assertIn(row["file_id"], files)
                    self.assertNotIn("source", row)
                if row["type"] == "match":
                    data = dict(row["data"], path=files[row["file_id"]]["data"]["path"])
                    matches.append(data)

            def canonical(rows):
                return sorted(json.dumps(row, sort_keys=True) for row in rows)

            self.assertEqual(
                canonical(matches),
                canonical(row["data"] for row in legacy if row["type"] == "match"),
            )
            self.assertLess(len(compact.stdout), len(regular.stdout) * 0.7)
        repeated = self.raw_cli("--json-compact", "STOP", "a", "a")
        observations = [
            json.loads(line)["file_id"]
            for line in repeated.stdout.splitlines()
            if json.loads(line)["type"] == "begin"
        ]
        self.assertEqual(len(observations), 2)
        self.assertEqual(len(set(observations)), 2)
        # Last output mode wins; finite budgets still emit complete JSON records.
        standard = self.raw_cli("--json-compact", "--json", "STOP", "a")
        self.assertEqual(
            json.loads(standard.stdout.splitlines()[0])["result_schema_version"], 1
        )
        limited = self.raw_cli(
            "--json-compact", "--max-output-bytes=1500", "STOP", "a", code=2
        )
        for line in limited.stdout.splitlines():
            json.loads(line)
        self.write("bytes", b"\xff STOP\x00")
        binary = self.raw_cli(
            "--json-compact", "--no-unicode", "-a", "--null-data", "STOP", "bytes"
        )
        row = next(
            json.loads(line)
            for line in binary.stdout.splitlines()
            if json.loads(line)["type"] == "match"
        )
        self.assertIn("bytes", row["data"]["lines"])

    def test_compact_indexed_json_disambiguates_revisions_and_file_overviews(self):
        docs = [
            self.indexed_doc("same.py", "def retry():\n    STOP()\n") for _ in range(2)
        ]
        docs[1]["revision"] = "other-revision"
        config = self.table_config(docs)
        result = self.raw_cli("--json-compact", "--table-config", config, "STOP")
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        begins = [row for row in rows if row["type"] == "begin"]
        self.assertEqual(len(begins), 2)
        self.assertEqual(len({row["file_id"] for row in begins}), 2)
        files = {row["file_id"]: row["source"] for row in begins}
        self.assertEqual(
            {source["revision"] for source in files.values()},
            {docs[0]["revision"], docs[1]["revision"]},
        )
        self.assertTrue(
            all(row["file_id"] in files for row in rows if row["type"] == "match")
        )
        self.assertNotIn("file_id", rows[-1])
        self.server.mode = "exploration"
        overview = self.raw_cli(
            "ask",
            "retry",
            "--model=fixture",
            "--endpoint",
            self.decision_args()[-1],
            "--json-compact",
            "--no-cache",
            "--table-config",
            config,
        )
        overview_rows = [json.loads(line) for line in overview.stdout.splitlines()]
        overview_files = {
            row["file_id"] for row in overview_rows if row["type"] == "begin"
        }
        self.assertTrue(any(row["type"] == "file" for row in overview_rows))
        for row in overview_rows:
            if row["type"] == "file":
                self.assertIn(row["file_id"], overview_files)
                self.assertNotIn("source", row)

    def test_retry_split_and_independent_line_discovery(self):
        self.write("a", "def retry():\n    STOP\n    noise\n")
        self.server.mode = "reject_blocks"
        result = self.raw_cli(*self.decision_args(), "--no-cache", "-n", "a")
        self.assertIn(b"2:0.900:    STOP", result.stdout)
        self.assertNotIn(b"3:0.900:", result.stdout)
        self.server.mode = "transient"
        self.server.requests.clear()
        self.raw_cli(*self.decision_args(), "--no-cache", "--unit", "line", "a")
        self.assertEqual(len(self.server.requests), 2)
        self.server.mode = "split"
        self.server.requests.clear()
        self.raw_cli(*self.decision_args(), "--no-cache", "--unit", "line", "a")
        self.assertEqual(len(self.server.requests), 5)

    def test_native_bzip2_rle_large_blocks_and_lz4(self):
        import bz2
        import random

        rng = random.Random(42)
        data = (
            b"a" * 120000
            + bytes(rng.randrange(256) for _ in range(120000))
            + b"\nhit end\n"
        )
        self.write("large.bz2", bz2.compress(data, compresslevel=1))
        self.assertEqual(
            self.raw_cli("-az", "-o", "hit end", "large.bz2").stdout, b"hit end\n"
        )
        plain = b"hit lz4\n"
        frame = (
            bytes.fromhex("04224d18604082")
            + (len(plain) | 0x80000000).to_bytes(4, "little")
            + plain
            + b"\0" * 4
        )
        self.write("a.lz4", frame)
        self.assertEqual(self.raw_cli("-z", "hit", "a.lz4").stdout, plain)
        damaged = bytearray(bz2.compress(b"hit\n"))
        damaged[-5] ^= 1
        self.write("damaged.bz2", damaged)
        self.raw_cli("-z", "hit", "damaged.bz2", code=2)

    def test_bzip2_bulk_checksum_and_huffman_roundtrips(self):
        import bz2
        import hashlib
        import random

        source = (
            bytes(range(256)) * 600
            + random.Random(131).randbytes(80000)
            + b"q" * 10000
            + b"\n"
        )
        expected = hashlib.sha256(source).digest()
        for level in [1, 5, 9]:
            with self.subTest(level=level):
                self.write("mixed.bz2", bz2.compress(source, compresslevel=level))
                output = self.raw_cli(
                    "-az", "--passthru", "absent-pattern", "mixed.bz2", code=1
                ).stdout
                self.assertEqual(hashlib.sha256(output).digest(), expected)

    def test_randomized_bzip2_and_legacy_lz4(self):
        import bz2

        plain = bytes(range(32, 127)) * 30 + b"\nhit randomized\n"
        # Construct the obsolete randomized bitstream explicitly: contemporary
        # encoders no longer produce it. Python's libbz2 is an independent oracle.
        shuffled = bytearray(plain)
        left = 0
        index = 0
        for i in range(len(shuffled)):
            if left == 0:
                left = [619, 720, 127, 481, 931, 816][index]
                index += 1
            left -= 1
            if left == 1:
                shuffled[i] ^= 1
        rotations = sorted(
            range(len(shuffled)), key=lambda i: shuffled[i:] + shuffled[:i]
        )
        origin = rotations.index(0)
        last = [shuffled[(i - 1) % len(shuffled)] for i in rotations]
        alphabet = list(range(256))
        symbols = []
        zeros = 0

        def flush():
            nonlocal zeros
            if zeros:
                n = zeros - 1
                while True:
                    symbols.append(n & 1)
                    if n < 2:
                        break
                    n = (n - 2) // 2
                zeros = 0

        for ch in last:
            at = alphabet.index(ch)
            alphabet.insert(0, alphabet.pop(at))
            if at == 0:
                zeros += 1
            else:
                flush()
                symbols.append(at + 1)
        flush()
        symbols.append(257)
        crc = 0xFFFFFFFF
        for ch in plain:
            crc ^= ch << 24
            for _ in range(8):
                crc = (
                    (crc << 1) ^ (0x04C11DB7 if crc & 0x80000000 else 0)
                ) & 0xFFFFFFFF
        crc ^= 0xFFFFFFFF
        bits = []

        def put(value, width):
            bits.append(format(value, f"0{width}b"))

        put(0x314159265359, 48)
        put(crc, 32)
        put(1, 1)
        put(origin, 24)
        put(0xFFFF, 16)
        for _ in range(16):
            put(0xFFFF, 16)
        put(2, 3)
        put((len(symbols) + 49) // 50, 15)
        for _ in range((len(symbols) + 49) // 50):
            put(0, 1)
        for _ in range(2):
            put(9, 5)
            for _ in range(258):
                put(0, 1)
        for symbol in symbols:
            put(symbol, 9)
        put(0x177245385090, 48)
        put(crc, 32)
        encoded = "".join(bits)
        encoded += "0" * ((-len(encoded)) % 8)
        member = b"BZh1" + int(encoded, 2).to_bytes(len(encoded) // 8, "big")
        self.assertEqual(bz2.decompress(member), plain)
        self.write("random.bz2", member)
        self.assertEqual(
            self.raw_cli("-z", "hit", "random.bz2").stdout, b"hit randomized\n"
        )
        plain = b"hit legacy\n"
        block = bytes([len(plain) << 4]) + plain
        self.write(
            "legacy.lz4",
            bytes.fromhex("02214c18") + len(block).to_bytes(4, "little") + block,
        )
        self.assertEqual(self.raw_cli("-z", "hit", "legacy.lz4").stdout, plain)

    def test_empty_config_environment_is_ignored(self):
        self.env["RIPGREP_CONFIG_PATH"] = ""
        self.assertEqual(self.raw_cli("-P", "-o", "-e", "a", input=b"a").stdout, b"a\n")
        self.env["GREPAF_CONFIG_PATH"] = ""
        self.assertEqual(self.raw_cli("-o", "-e", "a", input=b"a").stdout, b"a\n")

    @unittest.skipUnless(shutil.which("rg"), "optional multiline JSON oracle")
    def test_multiline_json_counts_and_limits(self):
        self.write("a", "foo\nbar\nfoo\nbar\nx\n")
        for pattern in [r"foo\nbar", r"foo|bar", r"foo\n", "$", ""]:
            for flags in [
                ["-U", "--json"],
                ["-Uc"],
                ["-U", "--count-matches"],
                ["-Um1"],
            ]:
                with self.subTest(pattern=pattern, flags=flags):
                    expected = subprocess.run(
                        ["rg", *flags, pattern, "a"],
                        check=False,
                        cwd=self.root,
                        capture_output=True,
                        timeout=5,
                    )
                    actual = self.raw_cli(
                        *flags, pattern, "a", code=expected.returncode
                    )
                    if "--json" in flags:
                        e = [
                            x["data"]
                            for line in expected.stdout.splitlines()
                            if (x := json.loads(line))["type"] == "match"
                        ]
                        r = [
                            x["data"]
                            for line in actual.stdout.splitlines()
                            if (x := json.loads(line))["type"] == "match"
                        ]
                        self.assertEqual(r, e)
                    else:
                        self.assertEqual(actual.stdout, expected.stdout)

    @unittest.skipUnless(shutil.which("rg"), "optional extended regex oracle")
    def test_extended_regex_differential_matrix(self):
        self.write("a", "aaa ab abc aaab\nfoo bar\nÉé Été Σίσυφος Kk\n  \n\nlast")
        patterns = [
            "",
            "a*",
            "a*?",
            "a+",
            r"(?:a|ab)+",
            r"(?:ab|a)+",
            r"(?i)[^a]+",
            r"[^a]*",
            r"[a-z]{1,3}?",
            r"[a-z&&[^aeiou]]+",
            r"\b\w+\b",
            r"\B",
            r"^|$",
            r"(?m)^.*$",
            r"\p{Greek}+",
            r"(?i)é",
            r"(?i)k",
            r"[[:alpha:]]+",
            r"(?:foo|bar)",
            r"(?P<x>a)(b)?",
            r"[\s\S]+",
            r"\p{L}{2,4}",
            r"a{0,2}",
            r"\w*?",
            r"(?i)[A-Z]+",
            r"[a-z--[aeiou]]+",
            r"(?i)\p{Lu}+",
            r"(?-u)\w+",
        ]
        for pattern in patterns:
            for flags in [[], ["-o"], ["-c"], ["-nC1"], ["-o", "-r", "<$0>"]]:
                with self.subTest(pattern=pattern, flags=flags):
                    expected = subprocess.run(
                        ["rg", "--color=never", *flags, pattern, "a"],
                        check=False,
                        cwd=self.root,
                        env=self.env,
                        capture_output=True,
                        timeout=5,
                    )
                    self.assertEqual(
                        self.raw_cli(
                            *flags, pattern, "a", code=expected.returncode
                        ).stdout,
                        expected.stdout,
                    )

    def test_native_brotli_reference_fixtures_and_bounds(self):
        import base64

        data = json.loads(Path(__file__).with_name("brotli_fixtures.json").read_text())
        fixtures = data["fixtures"]
        for fixture in fixtures:
            with self.subTest(quality=fixture["quality"], corpus=fixture["corpus"]):
                compressed = base64.b64decode(fixture["compressed"])
                expected = base64.b64decode(data["sources"][fixture["corpus"]])
                self.write("a.br", compressed)
                actual = self.raw_cli("-az", "--passthru", "-F", "hit Brotli", "a.br")
                self.assertEqual(actual.stdout, expected)
        self.write(
            "a.br",
            base64.b64decode(
                next(
                    f["compressed"]
                    for f in fixtures
                    if f["corpus"] == 1 and f["quality"] == 5
                )
            ),
        )
        self.raw_cli("-az", "--max-file-size", "128", "hit", "a.br", code=2)
        self.write("a.br", base64.b64decode(fixtures[0]["compressed"])[:-1])
        self.raw_cli("-az", "hit", "a.br", code=2)

    def test_zstd_raw_and_trained_dictionary_reference_fixtures(self):
        import base64

        data = json.loads(
            (Path(__file__).parent / "zstd_dictionary_fixtures.json").read_text()
        )
        source = base64.b64decode(data["source"])
        expected = b"".join(
            line + b"\n" for line in source.splitlines() if b"hit" in line
        )
        for fixture in data["fixtures"]:
            with self.subTest(dictionary=fixture["dictionary"], level=fixture["level"]):
                self.write(
                    "dictionary",
                    base64.b64decode(data["dictionaries"][fixture["dictionary"]]),
                )
                self.write("a.zst", base64.b64decode(fixture["compressed"]))
                for flags in [[], ["-U"]]:
                    self.assertEqual(
                        self.raw_cli(
                            "-z", "--dictionary", "dictionary", *flags, "hit", "a.zst"
                        ).stdout,
                        expected,
                    )
                if fixture["dictionary"] == "trained":
                    self.raw_cli("-z", "hit", "a.zst", code=2)

    def test_lz4_dictionary_reference_fixtures(self):
        import base64

        data = json.loads(
            Path(__file__).with_name("lz4_dictionary_fixtures.json").read_text()
        )
        self.write("dictionary", base64.b64decode(data["dictionary"]))
        source = base64.b64decode(data["source"])
        expected = b"".join(
            line + b"\n" for line in source.splitlines() if b"hit" in line
        )
        for fixture in data["fixtures"]:
            with self.subTest(flags=fixture["flags"]):
                self.write("a.lz4", base64.b64decode(fixture["compressed"]))
                for flags in [[], ["-U"]]:
                    result = self.raw_cli(
                        "-z", "--dictionary", "dictionary", *flags, "hit", "a.lz4"
                    )
                    self.assertEqual(result.stdout, expected)

    def test_xz_delta_filter_chains_stream_and_check_original_bytes(self):
        import lzma

        source = b"noise across delta histories\n" * 12000 + b"hit end\n"
        for distances in [[1], [2], [256], [1, 17, 256]]:
            filters = [{"id": lzma.FILTER_DELTA, "dist": d} for d in distances]
            filters.append({"id": lzma.FILTER_LZMA2, "dict_size": 1 << 20})
            for check in [lzma.CHECK_CRC32, lzma.CHECK_CRC64, lzma.CHECK_SHA256]:
                with self.subTest(distances=distances, check=check):
                    self.write(
                        "delta.xz", lzma.compress(source, filters=filters, check=check)
                    )
                    self.assertEqual(
                        self.raw_cli("-z", "hit", "delta.xz").stdout, b"hit end\n"
                    )

    def test_xz_branch_filters_preserve_bytes_across_stream_boundaries(self):
        import hashlib
        import lzma
        import random

        rng = random.Random(87531)
        # Relative calls, long instructions, and random encodings exercise both
        # converted instructions and bytes that must pass through unchanged.
        seeds = bytes.fromhex(
            "e800000000e9ffffff00000000eb00000094000000900100004840000000f000f800"
        )
        source = rng.randbytes(70000) + seeds * 3000 + b"\nhit end\n"
        for name in [
            "X86",
            "POWERPC",
            "IA64",
            "ARM",
            "ARMTHUMB",
            "SPARC",
            "ARM64",
            "RISCV",
        ]:
            kind = getattr(lzma, "FILTER_" + name, None)
            if kind is None:
                continue
            for start in [0, 4096, 0xFFFFF000]:
                for with_delta in [False, True]:
                    with self.subTest(name=name, start=start, delta=with_delta):
                        filters = [{"id": kind, "start_offset": start}]
                        if with_delta:
                            filters.append({"id": lzma.FILTER_DELTA, "dist": 17})
                        filters.append({"id": lzma.FILTER_LZMA2, "dict_size": 1 << 20})
                        self.write(
                            "branches.xz", lzma.compress(source, filters=filters)
                        )
                        output = self.raw_cli(
                            "-az", "--passthru", "absent-pattern", "branches.xz", code=1
                        ).stdout
                        self.assertEqual(
                            hashlib.sha256(output).digest(),
                            hashlib.sha256(source).digest(),
                        )

    def test_xz_arm64_and_riscv_reference_fixtures(self):
        import base64
        import hashlib

        data = json.loads(Path(__file__).with_name("bcj_fixtures.json").read_text())
        source = (
            bytes.fromhex(data["seed"]) * data["repetitions"] + data["suffix"].encode()
        )
        for fixture in data["fixtures"]:
            with self.subTest(
                filter=fixture["filter"], start=fixture["start"], delta=fixture["delta"]
            ):
                self.write("branches.xz", base64.b64decode(fixture["compressed"]))
                output = self.raw_cli(
                    "-az", "--passthru", "absent-pattern", "branches.xz", code=1
                ).stdout
                self.assertEqual(
                    hashlib.sha256(output).digest(), hashlib.sha256(source).digest()
                )

    def test_xz_checks_indexes_and_lzma_window_limits(self):
        import lzma

        source = b"noise across decoder buffers\n" * 12000 + b"hit end\n"
        for check in [
            lzma.CHECK_NONE,
            lzma.CHECK_CRC32,
            lzma.CHECK_CRC64,
            lzma.CHECK_SHA256,
        ]:
            with self.subTest(check=check):
                encoded = lzma.compress(source, check=check)
                self.write("a.xz", encoded)
                self.assertEqual(self.raw_cli("-z", "hit", "a.xz").stdout, b"hit end\n")
                for offset in [-1, -12, -16, 8]:
                    corrupted = bytearray(encoded)
                    corrupted[offset] ^= 1
                    self.write("bad.xz", corrupted)
                    self.raw_cli("-z", "hit", "bad.xz", code=2)
                self.write("a.xz", encoded + b"\0" * 8 + encoded)
                self.assertEqual(
                    self.raw_cli("-z", "hit", "a.xz").stdout, b"hit end\nhit end\n"
                )
        for ext, format in [("xz", lzma.FORMAT_XZ), ("lzma", lzma.FORMAT_ALONE)]:
            self.write("a." + ext, lzma.compress(source, format=format))
            self.raw_cli(
                "-z", "--max-decompression-window", "1M", "hit", "a." + ext, code=2
            )

    @unittest.skipIf(os.name == "nt", "POSIX unlinked snapshot contract")
    def test_large_decoded_random_access_snapshots_and_cleanup(self):
        import bz2
        import gzip
        import lzma

        temporary = self.root / "temporary"
        temporary.mkdir()
        self.env["TMPDIR"] = str(temporary)
        source = (
            b"noise through bounded decode buffers\n" * 40000 + b"hit\nacross records\n"
        )
        for ext, encode in [
            ("gz", gzip.compress),
            ("bz2", bz2.compress),
            ("xz", lzma.compress),
        ]:
            with self.subTest(codec=ext):
                self.write("a." + ext, encode(source))
                self.assertEqual(
                    self.raw_cli("-zU", r"hit\nacross records", "a." + ext).stdout,
                    b"hit\nacross records\n",
                )
                self.assertEqual(list(temporary.iterdir()), [])
        self.write("input", source)
        if shutil.which("cat"):
            self.assertEqual(
                self.raw_cli(
                    "-U", "--pre", shutil.which("cat"), r"hit\nacross records", "input"
                ).stdout,
                b"hit\nacross records\n",
            )
            self.assertEqual(list(temporary.iterdir()), [])
        self.env["TMPDIR"] = str(temporary / "missing")
        self.raw_cli("-zU", "hit", "a.gz", code=2)
        self.write("small.gz", gzip.compress(b"hit\n"))
        self.assertEqual(self.raw_cli("-zU", "hit", "small.gz").stdout, b"hit\n")

    def test_http_date_retry_after_round_trip(self):
        self.write("a", "STOP\n")
        self.server.mode = "retry_date"
        self.raw_cli(*self.decision_args(), "--no-cache", "--unit", "line", "a")
        self.assertEqual(len(self.server.requests), 2)

    def test_brotli_large_windows_and_raw_dictionary_reference_fixtures(self):
        import base64

        data = json.loads(
            (Path(__file__).parent / "brotli_extended_fixtures.json").read_text()
        )
        for fixture in data["fixtures"]:
            with self.subTest(
                quality=fixture["quality"],
                window=fixture["window"],
                dictionary=fixture.get("dictionary"),
            ):
                source = base64.b64decode(data["sources"][fixture["source"]])
                self.write("extended.br", base64.b64decode(fixture["compressed"]))
                flags = ["--max-decompression-window", "1G"]
                if "dictionary" in fixture:
                    self.write(
                        "dictionary",
                        base64.b64decode(data["dictionaries"][fixture["dictionary"]]),
                    )
                    flags += ["--dictionary", "dictionary"]
                expected = b"".join(
                    line + b"\n" for line in source.splitlines() if b"hit" in line
                )
                self.assertEqual(
                    self.raw_cli("-z", *flags, "hit", "extended.br").stdout, expected
                )

    def test_brotli_serialized_dictionaries_stream_snapshot_and_workers(self):
        import base64

        data = json.loads(
            Path(__file__).with_name("brotli_serialized_fixtures.json").read_text()
        )
        for fixture in data["fixtures"]:
            source = base64.b64decode(fixture["plain"])
            self.write("a.br", base64.b64decode(fixture["compressed"]))
            for field, fmt in [
                ("dictionary", "auto"),
                ("dictionary", "brotli"),
                ("google_dictionary", "brotli-google"),
            ]:
                self.write("dictionary", base64.b64decode(fixture[field]))
                for flags in [[], ["-U"]]:
                    with self.subTest(name=fixture["name"], format=fmt, flags=flags):
                        result = self.raw_cli(
                            "-z",
                            "-a",
                            "--dictionary",
                            "dictionary",
                            "--dictionary-format",
                            fmt,
                            *flags,
                            "--passthru",
                            "antfly",
                            "a.br",
                            code=0,
                        )
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(result.stdout, source)
            self.write("dictionary", base64.b64decode(fixture["dictionary"]))
            self.write("copies/a.br", base64.b64decode(fixture["compressed"]))
            self.write("copies/b.br", base64.b64decode(fixture["compressed"]))
            result = self.raw_cli(
                "-z", "--dictionary", "dictionary", "-j4", "-c", "antfly", "copies"
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(len(result.stdout.splitlines()), 2)
            limited = self.raw_cli(
                "-z",
                "--dictionary",
                "dictionary",
                "--max-dictionary-size",
                "1",
                "antfly",
                "a.br",
                code=2,
            )
            self.assertEqual(limited.returncode, 2)
        self.write("dictionary", b"\x91\x00\x00\x41")
        malformed = self.raw_cli(
            "-z", "--dictionary", "dictionary", "antfly", "a.br", code=2
        )
        self.assertEqual(malformed.returncode, 2)
        self.assertIn(b"InvalidDictionary", malformed.stderr)

    def test_native_encoding_bom_legacy_and_preprocessors(self):
        for codec, label, text in [
            ("utf-16", "auto", "hit É\n"),
            ("utf-16-be", "utf-16be", "hit É\n"),
            ("cp1252", "windows-1252", "hit É\n"),
            ("shift_jis", "shift_jis", "hit 日本\n"),
            ("gb18030", "gb18030", "hit 中文😀\n"),
            ("euc_kr", "euc-kr", "hit 한국\n"),
            ("iso2022_jp", "iso-2022-jp", "hit 日本\n"),
        ]:
            with self.subTest(codec=codec):
                self.write("encoded", text.encode(codec))
                self.assertEqual(
                    self.raw_cli("--encoding", label, "hit", "encoded").stdout,
                    text.encode(),
                )
        self.write("a", "hit pre\n")
        self.assertEqual(self.raw_cli("--pre", "cat", "hit", "a").stdout, b"hit pre\n")
        self.raw_cli("--pre", "false", "hit", "a", code=2)
        self.assertEqual(
            self.raw_cli("--pre", "false", "--pre-glob", "*.py", "hit", "a").stdout,
            b"hit pre\n",
        )

    def test_native_mmap_smart_case_and_custom_output(self):
        self.write("a", "é É\nhit hit\n")
        self.assertEqual(
            self.raw_cli("--mmap", "-S", "É", "a").stdout, "é É\n".encode()
        )
        self.assertEqual(self.raw_cli("-So", "É", "a").stdout, "É\n".encode())
        self.assertEqual(
            self.raw_cli("-So", r"\p{L}+", "a").stdout, "é\nÉ\nhit\nhit\n".encode()
        )
        self.assertEqual(
            self.raw_cli("-Hn", "--field-match-separator", "|", "hit", "a").stdout,
            b"a|2|hit hit\n",
        )
        self.assertEqual(
            self.raw_cli("--include-zero", "-c", "absent", "a", code=1).stdout, b"0\n"
        )
        output = self.raw_cli(
            "--color=always", "--colors", "match:fg:blue", "hit", "a"
        ).stdout
        self.assertIn(b"\x1b[34m", output)
        self.assertIn(
            b"\x1b]8;;file://",
            self.raw_cli("-H", "--hyperlink-format=file", "hit", "a").stdout,
        )
        self.assertEqual(
            self.raw_cli("--files", "-tpy", "--type-clear", "py", ".", code=1).stdout,
            b"",
        )

    def test_semantic_excerpts_include_marked_context(self):
        self.server.mode = "exploration"
        self.write("a.py", "before()\nSTOP()\nafter()\n")
        args = [
            "ask",
            "stop behavior",
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--no-cache",
            "--unit",
            "line",
            "-C1",
            "--json",
            "a.py",
        ]
        events = [json.loads(line) for line in self.raw_cli(*args).stdout.splitlines()]
        file = next(event for event in events if event["type"] == "file")
        self.assertEqual(
            [row["matched"] for row in file["lines"]], [False, True, False]
        )
        self.assertEqual(
            [row["text"] for row in file["lines"]], ["before()", "STOP()", "after()"]
        )
        summary = next(event for event in events if event["type"] == "summary")
        self.assertEqual(summary["stats"]["matches"], 1)

    @unittest.skipUnless(shutil.which("rg"), "optional multi-file heading oracle")
    def test_multi_file_headings_and_mapped_binary_detection(self):
        self.write("a", "hit\n")
        self.write("b", "hit\n")
        flags = ["--heading", "--sort", "path", "-Hn", "hit", "."]
        expected = subprocess.run(
            ["rg", *flags], check=False, cwd=self.root, capture_output=True, timeout=5
        )
        self.assertEqual(self.raw_cli(*flags).stdout, expected.stdout)
        self.write("binary", b"hit\n" + b"none\n" * 5000 + b"x\0hit\n")
        for flags in [["hit", "binary"], ["--binary", "hit", "."], ["hit", "."]]:
            expected = subprocess.run(
                ["rg", "--sort", "path", *flags],
                check=False,
                cwd=self.root,
                capture_output=True,
                timeout=5,
            )
            self.assertEqual(
                self.raw_cli("--sort", "path", *flags, code=expected.returncode).stdout,
                expected.stdout,
            )

    def test_repository_exploration_reports_declarations_calls_and_omissions(self):
        self.server.mode = "exploration"
        self.write(
            "src/retry.py",
            "class Worker:\n    def retry(\n        self, count\n    ):\n        STOP(count)\n        noise()\n",
        )
        args = [
            "ask",
            "retry enforcement",
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--no-cache",
        ]
        events = [
            json.loads(row)
            for row in self.raw_cli(
                *args, "--json", "--max-source-bytes", "1", "."
            ).stdout.splitlines()
        ]
        file = next(row for row in events if row["type"] == "file")
        self.assertEqual(file["relevance"], 0.9)
        self.assertIn("retry", [decl["name"] for decl in file["reading_leads"]])
        self.assertIn("STOP", [call["name"] for call in file["calls"]])
        self.assertGreater(file["omitted"]["lines"], 0)
        ids = [
            item["id"]
            for _, _, body in self.server.requests
            for item in body.get("inputs", [])
        ]
        self.assertIn("directory", ids)
        self.assertIn("file-preview", ids)
        self.assertTrue(any(id.startswith("refine-") for id in ids))
        self.server.requests.clear()
        result = self.raw_cli(*args, "-l", "-n1", ".")
        self.assertIn(b"Reading leads", result.stdout)
        ids = [
            item["id"]
            for _, _, body in self.server.requests
            for item in body.get("inputs", [])
        ]
        self.assertFalse(any(id.startswith("region-") for id in ids))

    def test_nul_record_anchors_and_counts_across_read_paths(self):
        # Frozen v16 expectations also run when ripgrep is not installed.
        for engine in ("default", "pcre2", "auto"):
            for data, pattern, count in (
                (b"aa\r\n", "a|$", 3 if engine == "pcre2" else 2),
                (b"aa\r\n\0", "a|$", 4 if engine == "pcre2" else 3),
                (b"axb", "a|$", 1),
                (b"axb", "$", 1),
                (b"a\nb\0", "^b", 1 if engine == "pcre2" else 0),
                (b"a\0b\0", "^b", 1),
            ):
                self.write("records", data)
                for path in ("-", "records"):
                    for mapping in ("--mmap", "--no-mmap"):
                        with self.subTest(
                            engine=engine, data=data, path=path, mapping=mapping
                        ):
                            result = self.raw_cli(
                                "--engine",
                                engine,
                                "--null-data",
                                mapping,
                                "--count-matches",
                                "--include-zero",
                                pattern,
                                path,
                                input=data if path == "-" else None,
                                code=0 if count else 1,
                            )
                            self.assertEqual(result.stdout, str(count).encode() + b"\0")
        # A NUL record separator changes anchors, not the regex dot's LF policy.
        self.assertEqual(
            self.raw_cli("--null-data", "-o", ".", input=b"\n", code=1).stdout, b""
        )

    def test_nul_multiline_anchors_keep_engine_semantics(self):
        for engine in ("default", "pcre2", "auto"):
            for data, expected in (
                (b"a\nb\0", 1),
                (b"a\0b\0", 0 if engine == "pcre2" else 1),
            ):
                with self.subTest(engine=engine, data=data):
                    r = self.raw_cli(
                        "--engine",
                        engine,
                        "--null-data",
                        "-U",
                        "--count-matches",
                        "--include-zero",
                        "^b",
                        input=data,
                        code=0 if expected else 1,
                    )
                    self.assertEqual(r.stdout, str(expected).encode() + b"\0")
        for data in (b"b\n", b"b\0"):
            r = self.raw_cli("-P", "--null-data", "-o", r"b\Z", input=data)
            self.assertEqual(r.stdout, b"b\0")

    def test_nul_multiline_regular_subject_boundaries(self):
        for engine in ("default", "auto", "pcre2"):
            for pattern, count in (
                ("a|$", 1),
                ("$", 0),
                ("^b", 0 if engine == "pcre2" else 1),
            ):
                with self.subTest(engine=engine, pattern=pattern):
                    r = self.raw_cli(
                        "--engine",
                        engine,
                        "--null-data",
                        "-U",
                        "--count-matches",
                        "--include-zero",
                        pattern,
                        input=b"a\0b\0",
                        code=0 if count else 1,
                    )
                    self.assertEqual(r.stdout, str(count).encode() + b"\0")
        # Captures are translated back into the full source's byte coordinates.
        r = self.raw_cli(
            "--null-data",
            "-U",
            "-o",
            "-r",
            "[${id}]",
            r"^(?P<id>b)",
            input=b"a\0b\0b\0",
        )
        self.assertEqual(r.stdout, b"[b]\0[b]\0")
        r = self.raw_cli("--null-data", "-U", "--json", r"^b", input=b"a\0b\0b\0")
        matches = [
            json.loads(line)["data"]
            for line in r.stdout.splitlines()
            if json.loads(line)["type"] == "match"
        ]
        self.assertEqual([m["absolute_offset"] for m in matches], [2, 4])
        self.assertEqual([m["submatches"][0]["start"] for m in matches], [0, 0])

    def test_nul_records_isolate_capture_context(self):
        for pattern in ("^b", r"(?-m)^b", r"\Ab"):
            for flags, expected in (
                (["-o"], b"b\0"),
                (["--count-matches"], b"1\0"),
                (["-r", "[$0]"], b"[b]\0"),
            ):
                with self.subTest(pattern=pattern, flags=flags):
                    r = self.raw_cli(
                        "-P", "--null-data", *flags, pattern, input=b"a\0b\0"
                    )
                    self.assertEqual(r.stdout, expected)
        for pattern in (r"(?<=\x00)b", r"(?<=a\x00)b"):
            self.assertEqual(
                self.raw_cli(
                    "-P", "--null-data", "-o", pattern, input=b"a\0b\0", code=1
                ).stdout,
                b"",
            )

    def test_empty_matches_advance_one_byte_in_every_utf_mode(self):
        # Some builds of rg 16 advance by a Unicode scalar in PCRE mode.
        # COMPATIBILITY.md pins the byte offsets, including inside UTF-8.
        text = "éΣ\naéa\n"
        self.write("utf", text)
        lines = text.encode().splitlines()
        count = f"{sum(len(line) + 1 for line in lines)}\n".encode()
        replaced = b"".join(re.sub(b"", b"R", line) + b"\n" for line in lines)
        for flags, patterns in [
            ([], ["", "(?:)"]),
            (["--no-unicode"], ["", "(?:)"]),
            (["-P"], ["", "(?=)"]),
            (["-P", "--no-pcre2-unicode"], ["", "(?=)"]),
            (["--engine=auto"], ["(?=)"]),
        ]:
            for pattern in patterns:
                for output, expected in [
                    (["--count-matches"], count),
                    (["-r", "R"], replaced),
                ]:
                    with self.subTest(flags=flags, pattern=pattern, output=output):
                        self.assertEqual(
                            self.raw_cli(*flags, *output, pattern, "utf").stdout,
                            expected,
                        )

    @unittest.skipUnless(shutil.which("rg"), "optional empty-match boundary oracle")
    def test_empty_match_iteration_at_unterminated_line_boundaries(self):
        for source in ["a", "a\n"]:
            self.write("source", source)
            for pattern in ["", "$", "a|$", "a*"]:
                for backend in ["--mmap", "--no-mmap", "-U"]:
                    for output in [["--count-matches"], ["-r", "R"], ["--json"]]:
                        with self.subTest(
                            source=source,
                            pattern=pattern,
                            backend=backend,
                            output=output,
                        ):
                            args = [backend, *output, pattern, "source"]
                            ref = subprocess.run(
                                ["rg", *args],
                                cwd=self.root,
                                env=self.env,
                                capture_output=True,
                                check=False,
                                timeout=5,
                            )
                            actual = self.raw_cli(*args, code=ref.returncode).stdout
                            if output == ["--json"]:

                                def normalize(data):
                                    rows = [
                                        json.loads(row) for row in data.splitlines()
                                    ]
                                    return (
                                        [
                                            row["data"]["submatches"]
                                            for row in rows
                                            if row["type"] == "match"
                                        ],
                                        next(
                                            row["data"]["stats"]["matches"]
                                            for row in rows
                                            if row["type"] == "summary"
                                        ),
                                    )

                                self.assertEqual(
                                    normalize(actual), normalize(ref.stdout)
                                )
                            else:
                                self.assertEqual(actual, ref.stdout)

    def test_mmap_counts_suppress_duplicate_empty_matches(self):
        self.write("source", "a\n")
        for flags in [["--mmap"], ["--no-mmap"], ["-U"]]:
            self.assertEqual(
                self.raw_cli(*flags, "--count-matches", "a*", "source").stdout, b"1\n"
            )

    def test_mmap_count_limits_and_json_statistics_count_occurrences(self):
        self.write("source", "aaa\nbbb\n")
        for flags in [["--mmap"], ["--no-mmap"]]:
            self.assertEqual(
                self.raw_cli(
                    *flags, "--count-matches", "-m", "1", "a|b", "source"
                ).stdout,
                b"3\n",
            )
        rows = [
            json.loads(row)
            for row in self.raw_cli(
                "--mmap", "--json", "a", "source"
            ).stdout.splitlines()
        ]
        summary = next(row for row in rows if row["type"] == "summary")
        self.assertEqual(summary["data"]["stats"]["matches"], 3)

    def test_multiline_match_limit_propagates_as_search_error(self):
        self.write("source", "a\n")
        result = self.raw_cli(
            "-UP", "--pcre2-match-limit", "1", "(?=a)a", "source", code=2
        )
        self.assertIn(b"MatchLimitExceeded", result.stderr)

    def test_dense_counts_need_no_match_output_or_capture_storage(self):
        self.write("dense", b"k " * 131072 + "K ſ S\n".encode())
        for flags in [
            ["--count-matches"],
            ["-c", "-o"],
            ["--count-matches", "-r", "$0"],
            ["-U", "--count-matches"],
            ["--mmap", "--count-matches"],
            ["-U", "-c", "-o"],
        ]:
            self.assertEqual(
                self.raw_cli("-i", *flags, "k", "dense").stdout, b"131073\n"
            )
        self.assertEqual(
            self.raw_cli("-i", "--count-matches", "s", "dense").stdout, b"2\n"
        )
        self.assertEqual(
            self.raw_cli("--count-matches", "k+", "dense").stdout, b"131072\n"
        )

    def test_auto_selects_one_engine_for_the_pattern_set(self):
        self.write("utf", "éΣ\n")
        for first, second in [("", "(?=)"), ("(?=)", ""), ("(?:)", "(?=)")]:
            with self.subTest(first=first, second=second):
                args = ["--engine=auto", "-e", first, "-e", second]
                self.assertEqual(
                    self.raw_cli(*args, "--count-matches", "utf").stdout, b"5\n"
                )
                self.assertEqual(
                    self.raw_cli(*args, "-r", "R", "utf").stdout,
                    b"R\xc3R\xa9R\xceR\xa3R\n",
                )

    def test_typescript_grammar_reaches_decision_evidence(self):
        self.server.mode = "exploration"
        self.write(
            "worker.tsx",
            "interface Box<T> { value: T }\nclass Worker<T> {\n  retry<U extends T>(value: U): U {\n    STOP(value);\n    return value;\n  }\n}\nconst view = <T,>(value: T) => <div>{show(value)}</div>;\n",
        )
        args = [
            "ask",
            "retry enforcement",
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--no-cache",
            "--json",
            "--broad",
            "worker.tsx",
        ]
        events = [json.loads(row) for row in self.raw_cli(*args).stdout.splitlines()]
        file = next(row for row in events if row["type"] == "file")
        self.assertTrue(file["parse_complete"])
        self.assertTrue(
            {"Box", "Worker", "retry", "view"}.issubset(
                {decl["name"] for decl in file["reading_leads"]}
            )
        )
        self.assertIn("STOP", {call["name"] for call in file["calls"]})

    def test_python_go_rust_grammars_reach_decision_evidence(self):
        self.server.mode = "exploration"
        sources = {
            "worker.py": "class Worker[T]:\n    def retry[U](self, value: U) -> U:\n        match value:\n            case [first, *rest]:\n                STOP(first)\n        return value\n",
            "worker.go": "package worker\ntype Worker[T any] struct { Value T }\nfunc (w *Worker[T]) retry(value T) T { _ = new(int32(3)); STOP(value); return value }\n",
            "worker.rs": 'struct Worker<T> { value: T }\nimpl<T> Worker<T> { fn retry(&self, value: T) -> T { STOP(value); value } }\nunsafe extern "C" { fn foreign(); }\n',
        }
        for path, source in sources.items():
            self.write(path, source)
            with self.subTest(path=path):
                result = self.raw_cli(
                    "ask",
                    "retry enforcement",
                    "--model",
                    "fixture",
                    "--endpoint",
                    f"http://127.0.0.1:{self.server.server_port}/decisions",
                    "--no-cache",
                    "--json",
                    "--broad",
                    path,
                )
                file = next(
                    json.loads(row)
                    for row in result.stdout.splitlines()
                    if json.loads(row)["type"] == "file"
                )
                self.assertTrue(file["parse_complete"])
                self.assertTrue(
                    {"Worker", "retry"}.issubset(
                        {decl["name"] for decl in file["reading_leads"]}
                    )
                )
                self.assertIn("STOP", {call["name"] for call in file["calls"]})

    def test_auto_falls_back_after_default_engine_size_limit(self):
        self.write("source", "abc123\n")
        self.raw_cli("--regex-size-limit", "1", "[a-z]+[0-9]+", "source", code=2)
        result = self.raw_cli(
            "--engine=auto", "--regex-size-limit", "1", "[a-z]+[0-9]+", "source"
        )
        self.assertEqual(result.stdout, b"abc123\n")

    def test_auth_help_does_not_read_credentials(self):
        result = self.raw_cli("auth", "--help")
        self.assertIn(b"Usage: grepaf auth", result.stdout)
        self.assertIn(b"--provider", result.stdout)

    def test_native_setup_doctor_and_skill_installation(self):
        result = self.raw_cli(
            "auth",
            "--provider",
            "antfly",
            "--model",
            "fixture",
            "--base-url",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
        )
        self.assertNotIn(b"owned-secret", result.stdout + result.stderr)
        self.env["ANTFLY_API_KEY"] = "owned-secret"
        result = self.raw_cli("decision-doctor")
        self.assertIn(b"valid response", result.stdout)
        self.assertEqual(self.server.requests[-1][1], "Bearer owned-secret")
        self.raw_cli("skill", "--agent", "codex", "--agent", "claude", "--yes")
        self.assertTrue((self.root / ".agents/skills/grepaf/SKILL.md").is_file())
        self.assertTrue((self.root / ".claude/skills/grepaf/SKILL.md").is_file())

    def test_provider_tuning_configuration_and_cli_override(self):
        self.raw_cli(
            "auth",
            "--provider",
            "antfly",
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--decision-context",
            "shared-v1",
            "--decision-concurrency",
            "1",
            "--batch-size",
            "16",
            "--decision-batch-wait-ms",
            "0",
            input=b"fixture\n",
        )
        data = json.loads((self.root / "config/grepaf/credentials.json").read_text())
        self.assertEqual(
            (
                data["decision_context"],
                data["decision_concurrency"],
                data["batch_size"],
                data["decision_batch_wait_ms"],
            ),
            ("shared_v1", 1, 16, 0),
        )
        self.write("a.py", "def retry():\n    # STOP\n    return 1\n")
        self.raw_cli("--ask", "retry", "--no-cache", "--refine", "a.py")
        self.assertTrue(
            all(body.get("context_version") == 1 for _, _, body in self.server.requests)
        )
        self.server.requests.clear()
        self.raw_cli(
            "--ask",
            "retry",
            "--no-cache",
            "--refine",
            "--decision-context=legacy",
            "a.py",
        )
        self.assertTrue(
            all("context_version" not in body for _, _, body in self.server.requests)
        )
        for flag, value in (
            ("--decision-concurrency", "257"),
            ("--batch-size", "0"),
            ("--decision-batch-wait-ms", "1001"),
            ("--decision-context", "bad"),
        ):
            self.raw_cli(
                "auth",
                "--provider",
                "antfly",
                flag,
                value,
                input=b"fixture\n",
                code=2,
            )

    def test_provider_presets_custom_routes_and_credentials(self):
        credentials = self.root / "config/grepaf/credentials.json"
        self.raw_cli("auth", "--provider", "openai")
        data = json.loads(credentials.read_text())
        self.assertEqual(data["endpoint"], "https://api.openai.com/v1/decisions")
        self.assertEqual(data["model"], "gpt-6-luna")
        self.assertNotIn("token", data)
        if os.name != "nt":
            self.assertEqual(credentials.stat().st_mode & 0o777, 0o600)
        endpoint = f"http://127.0.0.1:{self.server.server_port}/v1"
        self.raw_cli(
            "auth", "--provider", "custom", "--base-url", endpoint, "--model", "fixture"
        )
        self.env["OPENAI_API_KEY"] = "wrong-provider-secret"
        self.env["ANTFLY_API_KEY"] = "wrong-antfly-secret"
        self.raw_cli("decision-doctor")
        self.assertEqual(self.server.requests[-1][:2], ("/v1/decisions", None))
        self.assertIn("input", self.server.requests[-1][2])
        for endpoint in [
            "http://example.com/v1",
            "https://user:secret@example.com",
            "https://example.com?token=secret",
        ]:
            self.raw_cli(
                "auth",
                "--provider",
                "custom",
                "--endpoint",
                endpoint,
                "--model",
                "fixture",
                code=2,
            )
        for provider in ["typesafe", "vercel", "openrouter", "opencode"]:
            result = self.raw_cli("auth", "--provider", provider, code=2)
            self.assertIn(b"JevRequiresAntflyGateway", result.stderr)
        result = self.raw_cli(
            "auth",
            "--provider",
            "openai",
            "--stdin",
            input=b"never-persist-this",
            code=2,
        )
        self.assertIn(b"UseEnvironmentCredential", result.stderr)
        self.assertNotIn("never-persist-this", credentials.read_text())

    def test_destination_override_clears_legacy_saved_credentials(self):
        credentials = self.root / "config/grepaf/credentials.json"
        credentials.parent.mkdir(parents=True)
        credentials.write_text(
            json.dumps(
                {
                    "provider": "antfly",
                    "endpoint": "https://old.example/decisions",
                    "model": "fixture",
                    "token": "old-secret",
                }
            )
        )
        self.raw_cli(
            "decision-doctor",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
        )
        self.assertIsNone(self.server.requests[-1][1])

    @unittest.skipUnless(shutil.which("rg"), "optional ripgrep differential oracle")
    def test_buffered_regex_proof_preserves_boundaries_and_late_binary(self):
        for position in (65530, 65535, 65536, 131070):
            for suffix in (b"\n", b"\n" + b"x" * 65536 + b"\0late\n"):
                self.write("proof", b"x\n" * (position // 2) + b"TARGET42\n" + suffix)
                for flags in (
                    ["--no-mmap", "-a", "-n"],
                    ["--no-mmap", "-I"],
                    ["--no-mmap", "-c"],
                ):
                    args = [*flags, r"TARGET\d+", "proof"]
                    expected = subprocess.run(
                        ["rg", *args], cwd=self.root, env=self.env, capture_output=True
                    )
                    result = self.raw_cli(*args, code=expected.returncode)
                    self.assertEqual(
                        result.stdout, expected.stdout, (position, suffix[-8:], flags)
                    )

    def test_refinement_batches_lines_across_rejected_regions(self):
        self.server.mode = "reject_blocks"
        self.write(
            "a.txt",
            "STOP one\nnoise\nSTOP two\nnoise\nSTOP three\nnoise\nSTOP four\nnoise\n",
        )
        result = self.raw_cli(
            *self.decision_args(),
            "--no-cache",
            "--refine",
            "--chunk-lines",
            "2",
            "--batch-size",
            "8",
            "-j1",
            "a.txt",
        )
        self.assertIn(b"STOP one", result.stdout)
        self.assertIn(b"STOP four", result.stdout)
        refined = [
            body
            for _, _, body in self.server.requests
            if any(i["id"].startswith("refine-") for i in body.get("inputs", []))
        ]
        self.assertEqual(len(refined), 1)
        self.assertEqual(len(refined[0]["inputs"]), 8)
        self.assertEqual(len({i["id"] for i in refined[0]["inputs"]}), 8)
        self.assertTrue(
            all("CONTEXT region lines" in i["input"] for i in refined[0]["inputs"])
        )
        self.assertTrue(all(set(i) == {"id", "input"} for i in refined[0]["inputs"]))

    def test_escaped_decision_payload_splits_before_exceeding_body_budget(self):
        line = "STOP " + '\\"' * 65536 + "\n"
        self.write("large.txt", line * 64)
        self.raw_cli(
            *self.decision_args(),
            "--no-cache",
            "--unit",
            "line",
            "--context-lines",
            "0",
            "--batch-size",
            "64",
            "-j1",
            "-l",
            "large.txt",
        )
        bodies = [body for _, _, body in self.server.requests]
        self.assertGreater(len(bodies), 1)
        self.assertEqual(sum(len(body["inputs"]) for body in bodies), 64)
        self.assertTrue(
            all(
                item["input"].endswith(line)
                for body in bodies
                for item in body["inputs"]
            )
        )
        self.assertTrue(
            all(len(json.dumps(body).encode()) <= 16 * 1024 * 1024 for body in bodies)
        )

    def test_refinement_partial_budget_keeps_independent_evidence(self):
        self.server.mode = "reject_blocks"
        self.write(
            "a.txt",
            "STOP one\nnoise\nSTOP two\nnoise\nSTOP three\nnoise\nSTOP four\nnoise\n",
        )
        result = self.raw_cli(
            *self.decision_args(),
            "--no-cache",
            "--refine",
            "--chunk-lines",
            "2",
            "--batch-size",
            "8",
            "--max-regions",
            "7",
            "-j1",
            "a.txt",
            code=2,
        )
        self.assertIn(b"STOP one", result.stdout)
        self.assertIn(b"STOP two", result.stdout)
        self.assertNotIn(b"STOP four", result.stdout)
        self.assertIn(b"RegionBudgetExceeded", result.stderr)
        refined = [
            body
            for _, _, body in self.server.requests
            if any(i["id"].startswith("refine-") for i in body.get("inputs", []))
        ]
        self.assertEqual(sum(len(b["inputs"]) for b in refined), 3)

    def image_fixture(self, width=2, height=3):
        # Valid image bytes, not a live visual-model relevance fixture.
        import zlib

        def chunk(kind, payload):
            return (
                struct.pack(">I", len(payload))
                + kind
                + payload
                + struct.pack(">I", zlib.crc32(kind + payload))
            )

        return (
            b"\x89PNG\r\n\x1a\n"
            + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress((b"\0" + b"\xff\0\0" * width) * height))
            + chunk(b"IEND", b"")
        )

    def visual_document(self, *, units=1):
        image = self.image_fixture()
        digest = hashlib.sha256(image).hexdigest()
        evidence = [
            {
                "id": f"slide-{i + 1}",
                "kind": "slide",
                "location": {"slide": i + 1},
                "asset": {
                    "field": "payloads.preview",
                    "mime_type": "image/png",
                    "sha256": digest,
                    "recipe": "slide-render-v1",
                    "byte_length": len(image),
                },
            }
            for i in range(units)
        ]
        doc = {
            "version": 2,
            "path": "Drive/pricing.slides",
            "uri": "https://drive.google.com/file/d/stable/view",
            "content": "",
            "revision": "drive-7:export-sha",
            "indexed_at": 100,
            "permissions": {"public": True, "readers": []},
            "evidence": evidence,
        }
        config = self.table_config([doc], page_size=8)
        self.server.index_documents[0]["_source"]["payloads"] = {
            "preview": "data:image/png;base64," + base64.b64encode(image).decode()
        }
        return config

    def test_media_local_images_send_ordered_evidence_and_cache_scores(self):
        image = self.image_fixture()
        self.write("checkout.png", image)
        args = [*self.decision_args(), "--media", "images", "--json", "checkout.png"]
        result = self.raw_cli(*args)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        match = next(row for row in rows if row["type"] == "evidence")
        self.assertEqual(match["data"]["kind"], "image")
        self.assertEqual((match["data"]["width"], match["data"]["height"]), (2, 3))
        self.assertNotIn("line_number", match["data"])
        self.assertEqual(match["source"]["revision"], hashlib.sha256(image).hexdigest())
        self.assertIsInstance(self.server.requests[0][2]["inputs"][0]["input"], list)
        self.assertEqual(len(self.server.requests), 1)
        self.server.requests.clear()
        self.raw_cli(*args)
        self.assertEqual(self.server.requests, [])
        self.write("checkout.png", self.image_fixture(3, 2))
        self.raw_cli(*args)
        self.assertEqual(len(self.server.requests), 1)

    def test_media_indexed_assets_are_projected_authorized_and_digest_checked(self):
        config = self.visual_document()
        args = [
            *self.decision_args(),
            "--media=images",
            "--table-config",
            config,
            "--json",
            "--table-filter",
            '{"ids":["0"]}',
        ]
        result = self.raw_cli(*args)
        record = next(
            json.loads(line)
            for line in result.stdout.splitlines()
            if json.loads(line)["type"] == "evidence"
        )
        self.assertEqual(record["data"]["location"], {"slide": 1})
        self.assertEqual(record["source"]["revision"], "drive-7:export-sha")
        self.assertEqual(
            record["source"]["uri"], "https://drive.google.com/file/d/stable/view"
        )
        fields = [body["fields"] for _, _, body in self.server.index_requests]
        self.assertNotIn("payloads.preview", fields[0])
        self.assertNotIn("grep.content", fields[0])
        self.assertNotIn("payloads.preview", fields[1])
        self.assertIn("select", self.server.index_requests[1][2])
        self.assertIn("payloads.preview", fields[-1])
        for _, authorization, body in self.server.index_requests:
            self.assertEqual(authorization, "Bearer independent-table-token")
            self.assertEqual(body["filter_query"], {"ids": ["0"]})
        self.assertEqual(len(self.server.requests), 1)
        self.server.requests.clear()
        self.server.index_requests.clear()
        self.raw_cli(*args)
        self.assertEqual(self.server.requests, [])
        self.assertTrue(
            any(
                "payloads.preview" in body["fields"]
                for _, _, body in self.server.index_requests
            )
        )
        self.server.asset_mode = "revoked"
        result = self.raw_cli(*args, code=2)
        self.assertIn(b"IndexAuthorizationFailed", result.stderr)
        self.assertEqual(self.server.requests, [])

    def test_media_revision_and_corruption_fail_before_provider(self):
        for mode in ["revision", "digest", "field", "duplicate", "oversize"]:
            with self.subTest(mode=mode):
                config = self.visual_document()
                self.server.asset_mode = None
                doc = self.server.index_documents[0]["_source"]["grep"]
                if mode == "revision":
                    self.server.asset_mode = "revision"
                if mode == "digest":
                    doc["evidence"][0]["asset"]["sha256"] = "0" * 64
                if mode == "field":
                    doc["evidence"][0]["asset"]["field"] = (
                        "https://private.invalid/file"
                    )
                if mode == "duplicate":
                    doc["evidence"].append(doc["evidence"][0])
                if mode == "oversize":
                    doc["evidence"][0]["asset"]["byte_length"] = 2**30
                self.server.requests.clear()
                self.raw_cli(
                    *self.decision_args(),
                    "--media=images",
                    "--table-config",
                    config,
                    code=2,
                )
                self.assertEqual(self.server.requests, [])

    def test_media_limits_and_rejected_combinations(self):
        self.write("a.png", self.image_fixture())
        for flags in [
            ["--max-image-pixels", "5"],
            ["--max-image-bytes", "4"],
            ["--backend", "local"],
            ["--triage"],
            ["-e", "STOP"],
        ]:
            with self.subTest(flags=flags):
                self.raw_cli(
                    *self.decision_args(), "--media=images", *flags, "a.png", code=2
                )
        self.assertEqual(self.server.requests, [])

    def test_media_ranking_multiquestion_and_partial_records(self):
        for name in ["c.png", "b.png", "a.png"]:
            self.write(name, self.image_fixture())
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--query",
            "second visual question",
            "--max-result-files=2",
            "--json",
            "--no-cache",
            "-j1",
            ".",
        )
        records = [json.loads(line) for line in result.stdout.splitlines()]
        evidence = [row for row in records if row["type"] == "evidence"]
        self.assertEqual(len(evidence), 2)
        self.assertEqual(
            [row["data"]["path"] for row in evidence], ["./a.png", "./b.png"]
        )
        self.assertEqual(len(self.server.requests), 3)
        for _, _, body in self.server.requests:
            self.assertEqual(len(body["questions"]), 2)
            evidence = body["inputs"][0]["input"] if "inputs" in body else body["input"]
            self.assertEqual(len(evidence[0]["content"]), 2)
        self.server.requests.clear()
        config = self.visual_document(units=2)
        self.server.index_documents[0]["_source"]["grep"]["evidence"][1]["asset"][
            "sha256"
        ] = "0" * 64
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--no-cache",
            "--json",
            "--table-config",
            config,
            code=2,
        )
        records = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(
            [r["data"]["unit"] for r in records if r["type"] == "evidence"], ["slide-1"]
        )
        self.assertIn(b"EvidenceDigestMismatch", result.stderr)
        self.assertEqual(len(self.server.requests), 1)

    def test_media_refusal_is_incomplete_and_stdin_is_rejected(self):
        self.write("a.png", self.image_fixture())
        self.server.mode = "refusal"
        result = self.raw_cli(
            *self.decision_args(), "--media=images", "--no-cache", "a.png", code=2
        )
        self.assertNotIn(b"unit=image", result.stdout)
        self.server.requests.clear()
        result = self.raw_cli(*self.decision_args(), "--media=images", "-", code=2)
        self.assertIn(b"MediaStdinUnsupported", result.stderr)
        self.assertEqual(self.server.requests, [])

    def test_media_unit_counts_and_request_budget(self):
        config = self.visual_document(units=2)
        args = [
            *self.decision_args(),
            "--media=images",
            "--no-cache",
            "--table-config",
            config,
        ]
        result = self.raw_cli(*args, "--count")
        self.assertIn(b"Drive/pricing.slides:2", result.stdout)
        self.server.requests.clear()
        result = self.raw_cli(*args, "--json", "--max-requests=2", code=2)
        records = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertFalse(any(row["type"] == "evidence" for row in records))
        self.assertEqual(self.server.requests, [])

    def test_quiet_files_without_match_respects_file_selection(self):
        self.write("a.txt", "STOP\n")
        self.write("b.txt", "noise\n")
        for flags in ([], ["-U"], ["--no-mmap"]):
            for paths, expected in [
                (["a.txt"], 1),
                (["b.txt"], 0),
                (["a.txt", "b.txt"], 0),
            ]:
                result = self.raw_cli(
                    *flags,
                    "--quiet",
                    "--files-without-match",
                    "STOP",
                    *paths,
                    code=expected,
                )
                self.assertEqual(result.stdout, b"")
        for name in ["a.png", "b.png"]:
            self.write(name, self.image_fixture())
        self.server.after_decision = lambda: setattr(
            self.server, "mode", "accept_lines"
        )
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--no-cache",
            "--quiet",
            "--files-without-match",
            "-j1",
            "a.png",
            "b.png",
        )
        self.assertEqual(result.stdout, b"")

    def test_media_file_size_admission_happens_before_inference(self):
        self.write("a.png", self.image_fixture())
        self.raw_cli(
            *self.decision_args(), "--media=images", "--max-filesize=4", "a.png", code=1
        )
        self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--max-file-size=4",
            "a.png",
            code=2,
        )
        self.assertEqual(self.server.requests, [])

    def test_media_batches_asset_projection_and_provider_evaluation(self):
        config = self.visual_document(units=8)
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--no-cache",
            "--table-config",
            config,
            "--json",
            "--decision-concurrency=4",
        )
        self.assertEqual(
            sum(
                json.loads(line)["type"] == "evidence"
                for line in result.stdout.splitlines()
            ),
            8,
        )
        self.assertEqual(len(self.server.requests), 1)
        self.assertEqual(len(self.server.requests[0][2]["inputs"]), 8)
        self.assertEqual(len(self.server.index_requests), 2)
        self.assertNotIn("order_by", self.server.index_requests[1][2])
        self.server.requests.clear()
        self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--decision-context=shared-v1",
            "--no-cache",
            "--table-config",
            config,
        )
        self.assertEqual(len(self.server.requests), 1)
        self.assertEqual(self.server.requests[0][2]["context_version"], 1)
        self.assertIsInstance(self.server.requests[0][2]["inputs"][0]["input"], list)
        # Explicit common transport remains interoperable and concurrent.
        self.server.requests.clear()
        self.server.index_requests.clear()
        self.server.delay = 0.02
        try:
            self.raw_cli(
                *self.decision_args(),
                "--media=images",
                "--decision-transport=single",
                "--decision-concurrency=4",
                "--no-cache",
                "--table-config",
                config,
            )
        finally:
            self.server.delay = 0
        self.assertEqual(len(self.server.requests), 8)
        self.assertGreater(self.server.peak, 1)
        self.assertLessEqual(self.server.peak, 4)

    def test_media_asset_projection_splits_response_and_server_limits(self):
        import zlib

        config = Path(self.visual_document(units=2))
        row = self.server.index_documents[0]["_source"]
        png = self.image_fixture()
        payload = b"padding\0" + b"x" * 180000
        chunk = (
            struct.pack(">I", len(payload))
            + b"tEXt"
            + payload
            + struct.pack(">I", zlib.crc32(b"tEXt" + payload))
        )
        png = png[:-12] + chunk + png[-12:]
        row["payloads"] = {}
        for i, unit in enumerate(row["grep"]["evidence"]):
            field = f"preview{i}"
            row["payloads"][field] = (
                "data:image/png;base64," + base64.b64encode(png).decode()
            )
            unit["asset"].update(
                field="payloads." + field,
                sha256=hashlib.sha256(png).hexdigest(),
                byte_length=len(png),
            )
        settings = json.loads(config.read_text())
        for mode in ("response_limit", "oversized_fields"):
            with self.subTest(mode=mode):
                self.server.index_requests.clear()
                self.server.requests.clear()
                self.server.asset_mode = None if mode == "response_limit" else mode
                settings["max_response_bytes"] = (
                    350000 if mode == "response_limit" else 32 * 1024 * 1024
                )
                config.write_text(json.dumps(settings))
                result = self.raw_cli(
                    *self.decision_args(),
                    "--media=images",
                    "--json",
                    "--no-cache",
                    "--table-config",
                    str(config),
                    "--batch-size=8",
                    "--decision-concurrency=1",
                )
                self.assertEqual(
                    sum(
                        json.loads(line)["type"] == "evidence"
                        for line in result.stdout.splitlines()
                    ),
                    2,
                )
                self.assertEqual(len(self.server.index_requests), 4)
                self.assertEqual(len(self.server.requests), 1)
                for _, _, point in self.server.index_requests[1:]:
                    self.assertNotIn("remote_snapshot", point)
                    self.assertNotIn("order_by", point)

    def visual_parents(self, count=8, page_size=16, units=1):
        import copy

        self.visual_document(units=units)
        original = copy.deepcopy(self.server.index_documents[0]["_source"])
        docs = []
        for i in range(count):
            doc = copy.deepcopy(original["grep"])
            doc["path"] = f"Drive/image-{i:04}.png"
            docs.append(doc)
        config = self.table_config(docs, page_size=page_size)
        for i, row in enumerate(self.server.index_documents):
            row["_id"] = f"{i:04}"
            row["_sort"] = [row["_id"]]
            row["_source"]["payloads"] = copy.deepcopy(original["payloads"])
            for j, unit in enumerate(row["_source"]["grep"]["evidence"]):
                image = self.image_fixture(width=i * 17 + j + 2, height=3)
                field = "preview" if units == 1 else f"preview{j}"
                row["_source"]["payloads"][field] = (
                    "data:image/png;base64," + base64.b64encode(image).decode()
                )
                unit["asset"].update(
                    field="payloads." + field,
                    sha256=hashlib.sha256(image).hexdigest(),
                    byte_length=len(image),
                )
        return config

    def test_media_cross_parent_projection_coalescing_and_stable_delivery(self):
        config = self.visual_parents(count=20)
        self.server.measure_provider_work = True
        args = [
            *self.decision_args(),
            "--media=images",
            "--json",
            "--no-cache",
            "--table-config",
            config,
            "--decision-concurrency=8",
            "--decision-batch-wait-ms=20",
        ]
        result = self.raw_cli(*args)
        evidence = [
            json.loads(line)
            for line in result.stdout.splitlines()
            if json.loads(line)["type"] == "evidence"
        ]
        self.assertEqual(len(evidence), 20)
        self.assertEqual(
            [r["data"]["path"] for r in evidence],
            sorted(r["data"]["path"] for r in evidence),
        )
        self.assertEqual(
            len(self.server.index_requests), 5
        )  # two manifest pages, three parent groups
        self.assertLess(len(self.server.requests), 20)
        self.assertEqual(
            sum(len(body["inputs"]) for _, _, body in self.server.requests), 20
        )
        self.server.requests.clear()
        self.server.index_requests.clear()
        self.server.peak = 0
        self.server.delay = 0.02
        try:
            streamed = self.raw_cli(*args, "--decision-transport=single", "--no-rank")
        finally:
            self.server.delay = 0
        streamed_paths = [
            json.loads(line)["data"]["path"]
            for line in streamed.stdout.splitlines()
            if json.loads(line)["type"] == "evidence"
        ]
        self.assertEqual(streamed_paths, sorted(streamed_paths))
        self.assertGreater(self.server.peak, 1)
        self.assertLessEqual(self.server.peak, 8)

    def test_media_adaptive_parent_windows_cover_the_complete_first_wave(self):
        config = self.visual_parents(units=16)
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--json",
            "--no-cache",
            "--table-config",
            config,
            "--decision-concurrency=8",
        )
        self.assertEqual(
            sum(
                json.loads(line)["type"] == "evidence"
                for line in result.stdout.splitlines()
            ),
            128,
        )
        # Transfer admission is independent of decoded/provider scratch. All
        # eight tiny-image parents fit one response; the shared 64 MiB working
        # set gate still bounds processing. Cover all 16 fields in that read.
        self.assertEqual(len(self.server.index_requests), 2)
        projection = self.server.index_requests[1][2]
        self.assertEqual(projection["limit"], 8)
        self.assertEqual(
            set(projection["fields"]),
            {"grep.revision", "grep.permissions"}
            | {f"payloads.preview{i}" for i in range(16)},
        )

    def test_media_shared_provider_pool_honors_requested_concurrency(self):
        config = self.visual_parents()
        self.server.barrier = threading.Barrier(8)
        self.server.measure_provider_work = True
        try:
            self.raw_cli(
                *self.decision_args(),
                "--media=images",
                "--no-cache",
                "--table-config",
                config,
                "--decision-concurrency=8",
                "--decision-transport=single",
            )
        finally:
            self.server.barrier = None
        self.assertEqual(self.server.peak, 8)

    def test_media_unranked_output_arrives_before_the_next_parent_completes(self):
        config = self.visual_parents(count=2, page_size=1)
        blocked = threading.Event()
        release = threading.Event()

        def observe(body):
            # Provider arrival order can differ from discovery order once jobs
            # cross page boundaries. Block the actual later parent explicitly.
            if "image-0001.png" in json.dumps(body):
                blocked.set()
                release.wait(10)

        self.server.observe_provider = observe
        process = subprocess.Popen(
            [
                BINARY,
                *self.decision_args(),
                "--media=images",
                "--json",
                "--no-cache",
                "--table-config",
                config,
                "--decision-concurrency=8",
                "--decision-transport=single",
                "--no-rank",
            ],
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            self.assertTrue(blocked.wait(10))
            self.assertTrue(
                select.select([process.stdout], [], [], 1)[0],
                "first parent stayed buffered while the second provider call was blocked",
            )
            record = json.loads(process.stdout.readline())
            self.assertEqual(record["type"], "evidence")
            self.assertEqual(record["data"]["path"], "Drive/image-0000.png")
        finally:
            release.set()
            out, err = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 0, err)
        self.assertNotIn(b"leaked", err)

    def test_media_parent_group_respects_document_and_pending_output_budgets(self):
        config = self.visual_parents()
        args = [
            *self.decision_args(),
            "--media=images",
            "--json",
            "--no-cache",
            "--table-config",
            config,
            "--decision-concurrency=8",
        ]
        result = self.raw_cli(*args, "--max-index-documents=2", code=2)
        records = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(sum(row["type"] == "evidence" for row in records), 2)
        self.assertEqual(
            self.server.index_requests[1][2]["query"],
            {"bool": {"filter": {"ids": ["0000", "0001"]}}},
        )
        self.assertIn(b"IndexDocumentBudgetExceeded", result.stderr)
        self.server.requests.clear()
        self.server.index_requests.clear()
        result = self.raw_cli(*args, "--max-pending-output=1", code=2)
        self.assertIn(b"partial", result.stderr)
        for line in result.stdout.splitlines():
            json.loads(line)

    def test_media_group_authority_is_not_reused_for_a_later_wave(self):
        import copy

        config = self.visual_parents()
        row = self.server.index_documents[0]["_source"]["grep"]
        first = row["evidence"][0]
        row["evidence"] = []
        for i in range(17):
            unit = copy.deepcopy(first)
            unit["id"] = f"unit-{i:02}"
            row["evidence"].append(unit)
        self.server.on_provider = lambda: row.update(
            permissions={"public": False, "readers": []}
        )
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--json",
            "--no-cache",
            "--table-config",
            config,
            "--decision-concurrency=8",
            code=2,
        )
        evidence = [
            json.loads(line)
            for line in result.stdout.splitlines()
            if json.loads(line)["type"] == "evidence"
        ]
        self.assertEqual(len(evidence), 23)
        self.assertNotIn("unit-16", json.dumps(self.server.requests))
        self.assertIn(b"IndexAuthorizationFailed", result.stderr)

    def test_media_parent_group_size_failure_falls_back_and_explicit_budget_is_ordered(
        self,
    ):
        config = self.visual_parents()
        self.server.asset_mode = "oversized_parent_group"
        args = [
            *self.decision_args(),
            "--media=images",
            "--json",
            "--no-cache",
            "--table-config",
            config,
            "--decision-concurrency=8",
        ]
        result = self.raw_cli(*args)
        self.assertEqual(
            sum(
                json.loads(line)["type"] == "evidence"
                for line in result.stdout.splitlines()
            ),
            8,
        )
        self.server.index_requests.clear()
        self.server.requests.clear()
        self.server.asset_mode = None
        result = self.raw_cli(*args, "--max-requests=4", code=2)
        evidence = [
            json.loads(line)
            for line in result.stdout.splitlines()
            if json.loads(line)["type"] == "evidence"
        ]
        self.assertEqual(
            [r["data"]["path"] for r in evidence], ["Drive/image-0000.png"]
        )
        self.assertEqual(len(self.server.index_requests) + len(self.server.requests), 4)

    def test_media_parallel_later_waves_share_default_request_budget(self):
        import copy

        config = self.visual_parents(count=2)
        for row in self.server.index_documents:
            doc = row["_source"]["grep"]
            first = doc["evidence"][0]
            doc["evidence"] = [
                dict(copy.deepcopy(first), id=f"unit-{i:04}") for i in range(4096)
            ]
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--json",
            "--no-cache",
            "--table-config",
            config,
            "--decision-concurrency=8",
            "--batch-size=16",
            "--decision-batch-wait-ms=0",
            code=2,
            timeout=30,
        )
        summary = next(
            row
            for line in result.stdout.splitlines()
            if (row := json.loads(line))["type"] == "summary"
        )
        # The budget charges admission before transport. Exhaustion cancels
        # other lanes, so an admitted request may never reach this server.
        admitted = summary["stats"]["index_requests"] + summary["requests"]
        self.assertEqual(admitted, 1000)
        self.assertGreater(len(self.server.index_requests), 0)
        self.assertGreater(len(self.server.requests), 0)
        self.assertLessEqual(
            len(self.server.index_requests) + len(self.server.requests), admitted
        )
        self.assertFalse(summary["stats"]["complete"])
        self.assertIn(b"RequestBudgetExceeded", result.stderr)
        self.assertIn(b"partial", result.stderr)

    def test_media_parallel_later_asset_request_observes_sigint(self):
        config = self.visual_parents(count=2, units=17)
        self.server.asset_mode = "blocked_later"
        process = subprocess.Popen(
            [
                BINARY,
                *self.decision_args(),
                "--media=images",
                "--json",
                "--no-cache",
                "--table-config",
                str(config),
                "--decision-concurrency=8",
            ],
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            self.assertTrue(self.server.asset_blocked.wait(5))
            process.send_signal(signal.SIGINT)
            out, err = process.communicate(timeout=2)
            self.assertEqual(process.returncode, 2, err)
            self.assertIn(b"partial", err)
            for line in out.splitlines():
                json.loads(line)
        finally:
            self.server.asset_release.set()
            if process.poll() is None:
                process.kill()
                process.communicate()

    def test_media_completed_lanes_refill_across_manifest_pages(self):
        self.media_refill_behind_slow_head(page_size=1)

    def test_media_completed_lanes_refill_behind_slow_ordered_head(self):
        self.media_refill_behind_slow_head(page_size=32)

    def media_refill_behind_slow_head(self, page_size):
        config = self.visual_parents(count=24, page_size=page_size)
        blocked, release, refilled = (
            threading.Event(),
            threading.Event(),
            threading.Event(),
        )
        paths = []
        lock = threading.Lock()

        def observe(body):
            text = json.dumps(body)
            with lock:
                paths.append(text)
            if "image-0000.png" in text:
                blocked.set()
                release.wait(10)
            if "image-0008.png" in text:
                refilled.set()

        self.server.observe_provider = observe
        process = subprocess.Popen(
            [
                BINARY,
                *self.decision_args(),
                "--media=images",
                "--json",
                "--no-cache",
                "--table-config",
                str(config),
                "--decision-concurrency=8",
                "--decision-transport=single",
                "--no-rank",
            ],
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            self.assertTrue(blocked.wait(5))
            self.assertTrue(
                refilled.wait(2), "idle lanes waited for the whole parent window"
            )
            self.assertFalse(
                select.select([process.stdout], [], [], 0.05)[0],
                "ordered output overtook its head",
            )
            with lock:
                self.assertLessEqual(len(paths), 17, "unbounded out-of-order admission")
        finally:
            release.set()
            out, err = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 0, err)
        records = [json.loads(line) for line in out.splitlines()]
        actual = [row["data"]["path"] for row in records if row["type"] == "evidence"]
        self.assertEqual(actual, [f"Drive/image-{i:04}.png" for i in range(24)])
        self.assertNotIn(b"leaked", err)

    def test_media_output_failure_joins_blocked_borrowers_before_page_retirement(self):
        config = self.visual_parents(count=8, page_size=16)
        # A malformed later manifest forces the page-scope deferred drain.
        # Its first output then fails while other lanes still borrow the page.
        self.server.index_documents[-1]["_source"].pop("grep")
        blocked, release = threading.Event(), threading.Event()

        def observe(body):
            if "image-0000.png" not in json.dumps(body):
                blocked.set()
                release.wait(10)

        self.server.observe_provider = observe
        self.server.barrier = threading.Barrier(7)
        process = subprocess.Popen(
            [
                BINARY,
                *self.decision_args(),
                "--media=images",
                "--json",
                "--no-cache",
                "--table-config",
                str(config),
                "--decision-concurrency=8",
                "--decision-transport=single",
                "--no-rank",
                "--max-output-bytes=1",
            ],
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            self.assertTrue(blocked.wait(5))
            out, err = process.communicate(timeout=3)
            self.assertEqual(process.returncode, 2, err)
            self.assertIn(b"OutputBudgetExceeded", err)
            self.assertNotIn(b"leaked", err)
            for line in out.splitlines():
                json.loads(line)
        finally:
            release.set()
            self.server.barrier = None
            if process.poll() is None:
                process.kill()
                process.communicate()

    def test_media_memory_admission_preserves_large_transport_waves(self):
        import zlib

        config = self.visual_parents(count=8, units=16)
        for row in self.server.index_documents:
            for unit in row["_source"]["grep"]["evidence"]:
                field = unit["asset"]["field"].split(".", 1)[1]
                url = row["_source"]["payloads"][field]
                image = base64.b64decode(url.split(",", 1)[1])
                payload = b"padding\0" + b"x" * (262144 - len(image) - 20)
                chunk = (
                    struct.pack(">I", len(payload))
                    + b"tEXt"
                    + payload
                    + struct.pack(">I", zlib.crc32(b"tEXt" + payload))
                )
                image = image[:-12] + chunk + image[-12:]
                row["_source"]["payloads"][field] = (
                    "data:image/png;base64," + base64.b64encode(image).decode()
                )
                unit["asset"].update(
                    sha256=hashlib.sha256(image).hexdigest(), byte_length=len(image)
                )
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--json",
            "--no-cache",
            "--table-config",
            config,
            "--decision-concurrency=8",
            timeout=30,
        )
        self.assertEqual(
            sum(
                json.loads(line)["type"] == "evidence"
                for line in result.stdout.splitlines()
            ),
            128,
        )
        self.assertEqual(len(self.server.index_requests), 17)
        self.assertLessEqual(len(self.server.requests), 32)

    def test_media_shape_buckets_preserve_order_without_unioning_unrelated_fields(self):
        for shapes, point_count in ((1, 1), (2, 2), (8, 8)):
            with self.subTest(shapes=shapes):
                config = self.visual_parents(count=8, page_size=8)
                for i, row in enumerate(self.server.index_documents):
                    payloads = row["_source"]["payloads"]
                    field = f"shape{i % shapes}"
                    payloads[field] = payloads.pop("preview")
                    row["_source"]["grep"]["evidence"][0]["asset"]["field"] = (
                        "payloads." + field
                    )
                self.server.index_requests.clear()
                result = self.raw_cli(
                    *self.decision_args(),
                    "--media=images",
                    "--json",
                    "--no-cache",
                    "--no-rank",
                    "--table-config",
                    config,
                    "--decision-concurrency=8",
                )
                evidence = [
                    json.loads(line)["data"]
                    for line in result.stdout.splitlines()
                    if json.loads(line)["type"] == "evidence"
                ]
                self.assertEqual(len(evidence), 8)
                self.assertEqual(
                    [e["path"] for e in evidence],
                    [f"Drive/image-{i:04}.png" for i in range(8)],
                )
                points = [
                    body
                    for _, _, body in self.server.index_requests
                    if "order_by" not in body
                ]
                self.assertEqual(len(points), point_count)
                for point in points:
                    assets = [f for f in point["fields"] if f.startswith("payloads.")]
                    self.assertEqual(len(assets), 1)
                if shapes == 2:
                    # Both independent fetch jobs must retire safely when
                    # oversized groups fall back or authorization fails.
                    args = [
                        *self.decision_args(),
                        "--media=images",
                        "--json",
                        "--no-cache",
                        "--no-rank",
                        "--table-config",
                        config,
                        "--decision-concurrency=8",
                    ]
                    self.server.asset_mode = "oversized_parent_group"
                    fallback = self.raw_cli(*args)
                    fallback_paths = [
                        json.loads(line)["data"]["path"]
                        for line in fallback.stdout.splitlines()
                        if json.loads(line)["type"] == "evidence"
                    ]
                    self.assertEqual(fallback_paths, [e["path"] for e in evidence])
                    before = len(self.server.requests)
                    self.server.asset_mode = "revoked"
                    denied = self.raw_cli(*args, code=2)
                    self.assertIn(b"IndexAuthorizationFailed", denied.stderr)
                    self.assertEqual(len(self.server.requests), before)
                    self.server.asset_mode = None

    def test_media_gateway_sources_preserve_fresh_identity_checks_without_payload_transfer(
        self,
    ):
        config = self.visual_parents(count=4, page_size=4, units=2)
        self.server.select_mode = "enabled"
        args = [
            *self.decision_args(),
            "--media=images",
            "--indexed-media-transport=source",
            "--json",
            "--table-config",
            config,
            "--no-rank",
        ]
        cold = self.raw_cli(*args)
        self.assertEqual(cold.returncode, 0, cold.stderr)
        self.assertEqual(self.server.projected_asset_bytes, 0)
        requests = [request for _, _, request in self.server.requests]
        self.assertTrue(requests)
        images = [
            part
            for request in requests
            for item in request["inputs"]
            for message in item["input"]
            for part in message["content"]
            if part["type"] == "input_image"
        ]
        self.assertTrue(images)
        self.assertTrue(
            all("source" in image and "image_url" not in image for image in images)
        )
        self.assertTrue(
            all(image["source"]["identity"].startswith("sv1-") for image in images)
        )
        self.assertTrue(
            all(
                image["source"]["permissions_field"] == "grep.permissions"
                for image in images
            )
        )
        warm = self.raw_cli(*args)
        self.assertEqual(warm.returncode, 0, warm.stderr)
        self.assertEqual(len(self.server.requests), len(requests))
        self.assertEqual(self.server.projected_asset_bytes, 0)
        # Caller metadata is not authority: changing only stored bytes must
        # change the current identity and invalidate the cached decision.
        row = self.server.index_documents[0]
        row["_source"]["payloads"]["preview0"] = (
            "data:image/png;base64,"
            + base64.b64encode(self.image_fixture(width=999, height=3)).decode()
        )
        changed = self.raw_cli(*args)
        self.assertEqual(changed.returncode, 0, changed.stderr)
        self.assertGreater(len(self.server.requests), len(requests))
        self.assertEqual(self.server.projected_asset_bytes, 0)
        self.assertTrue(
            any(
                bool(query.get("select"))
                and not any(name.endswith("_value") for name in query["select"])
                for _, _, query in self.server.index_requests
            )
        )

    def test_media_conditional_projection_avoids_warm_images_and_materializes_score_misses(
        self,
    ):
        config = self.visual_parents(count=8, page_size=4, units=2)
        self.server.select_mode = "enabled"
        args = [
            *self.decision_args(),
            "--media=images",
            "--json",
            "--table-config",
            config,
            "--no-rank",
            "--decision-concurrency=8",
        ]
        cold = self.raw_cli(*args)
        self.assertEqual(cold.returncode, 0, cold.stderr)
        self.assertGreater(self.server.projected_asset_bytes, 0)
        provider_count = len(self.server.requests)
        self.server.projected_asset_bytes = 0
        self.server.index_requests.clear()
        warm = self.raw_cli(*args)
        self.assertEqual(warm.returncode, 0, warm.stderr)
        self.assertEqual(self.server.projected_asset_bytes, 0)
        self.assertEqual(len(self.server.requests), provider_count)

        def evidence(result):
            records = [
                json.loads(line)
                for line in result.stdout.splitlines()
                if json.loads(line)["type"] == "evidence"
            ]

            # Every read reports its current observation time, including hits.
            # Compare result content independently of crossing a clock second.
            for record in records:
                record["source"].pop("observed_at", None)
            return records

        self.assertEqual(evidence(cold), evidence(warm))
        self.assertTrue(
            any(
                "sv1-" in json.dumps(request.get("select", {}))
                for _, _, request in self.server.index_requests
            )
        )
        descriptors = list(self.root.rglob("verified-image-v1-*.bin"))
        self.assertTrue(descriptors)
        descriptors[0].write_bytes(b"corrupt")
        self.server.projected_asset_bytes = 0
        repaired = self.raw_cli(*args)
        self.assertEqual(evidence(cold), evidence(repaired))
        self.assertGreater(self.server.projected_asset_bytes, 0)
        self.assertEqual(len(self.server.requests), provider_count)
        # A new question retains validated bytes' identities, but lacks scores.
        self.server.projected_asset_bytes = 0
        changed_args = list(args)
        changed_args[changed_args.index("--ask") + 1] = "find visual error messages"
        changed_before = len(self.server.index_requests)
        changed = self.raw_cli(*changed_args)
        self.assertEqual(changed.returncode, 0, changed.stderr)
        self.assertGreater(self.server.projected_asset_bytes, 0)
        self.assertGreater(len(self.server.requests), provider_count)
        # Cache planning must preserve grouped full reads for a new question.
        # Three manifest requests and two grouped asset reads serve eight parents.
        changed_requests = self.server.index_requests[changed_before:]
        self.assertEqual(len(changed_requests), 5)
        self.assertEqual(
            sum("order_by" not in body for _, _, body in changed_requests), 2
        )
        self.assertFalse(
            any(
                "sv1-" in json.dumps(body.get("select", {}))
                for _, _, body in changed_requests
            )
        )
        # An unchanged caller manifest cannot hide a changed stored payload.
        row = self.server.index_documents[0]
        row["_source"]["payloads"]["preview0"] = row["_source"]["payloads"]["preview1"]
        bad = self.raw_cli(*args, code=2)
        self.assertIn(b"Evidence", bad.stderr)
        # Current authorization remains mandatory with hot descriptors/scores.
        self.server.asset_mode = "revoked"
        before = len(self.server.requests)
        denied = self.raw_cli(*args, code=2)
        self.assertIn(b"IndexAuthorizationFailed", denied.stderr)
        self.assertEqual(len(self.server.requests), before)

    def test_media_conditional_projection_falls_back_to_older_servers(self):
        config = self.visual_parents(count=2)
        self.server.select_mode = "reject"
        result = self.raw_cli(
            *self.decision_args(), "--media=images", "--json", "--table-config", config
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            sum("select" in body for _, _, body in self.server.index_requests),
            1,
        )
        self.assertNotIn(b"leaked", result.stderr)
        self.server.index_requests.clear()
        self.server.requests.clear()
        limited = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--json",
            "--table-config",
            config,
            "--max-requests=2",
            code=2,
        )
        self.assertIn(b"RequestBudgetExceeded", limited.stderr)
        self.assertEqual(len(self.server.index_requests), 2)
        self.assertEqual(len(self.server.requests), 0)

    def test_media_projection_falls_back_on_partial_and_unsupported_output(self):
        for mode in ("partial", "reject422"):
            with self.subTest(mode=mode):
                config = self.visual_parents(count=2)
                self.server.select_mode = mode
                self.server.index_requests.clear()
                result = self.raw_cli(
                    *self.decision_args(),
                    "--media=images",
                    "--json",
                    "--table-config",
                    config,
                    "--cache-dir",
                    self.root / mode,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(
                    sum("select" in body for _, _, body in self.server.index_requests),
                    1,
                )
                self.assertTrue(
                    any(
                        "payloads.preview" in body["fields"]
                        for _, _, body in self.server.index_requests
                    )
                )

    def test_media_default_budget_overlaps_manifest_with_foreground(self):
        config = self.visual_parents(count=2, page_size=1)
        self.server.mode = "prefetch"
        self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--no-cache",
            "--table-config",
            config,
            "--decision-concurrency=8",
        )
        self.assertTrue(self.server.prefetch_seen)

    def test_media_batch_refusal_preserves_and_caches_valid_siblings(self):
        config = self.visual_document(units=3)
        self.server.mode = "refusal"
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--json",
            "--table-config",
            config,
            code=2,
        )
        units = [
            json.loads(line)["data"]["unit"]
            for line in result.stdout.splitlines()
            if json.loads(line)["type"] == "evidence"
        ]
        self.assertEqual(units, ["slide-2", "slide-3"])
        self.assertEqual(len(self.server.requests), 1)
        self.server.requests.clear()
        self.server.mode = "ok"
        self.raw_cli(
            *self.decision_args(), "--media=images", "--json", "--table-config", config
        )
        self.assertEqual(
            sum(len(body["inputs"]) for _, _, body in self.server.requests), 1
        )

    def test_media_rejected_batch_keeps_other_partition(self):
        config = self.visual_document(units=3)
        self.server.mode = "reject_visual_first"
        result = self.raw_cli(
            *self.decision_args(),
            "--media=images",
            "--json",
            "--table-config",
            config,
            "--no-cache",
            code=2,
        )
        units = [
            json.loads(line)["data"]["unit"]
            for line in result.stdout.splitlines()
            if json.loads(line)["type"] == "evidence"
        ]
        self.assertEqual(units, ["slide-2", "slide-3"])
        self.assertIn(b"DecisionImageTooLarge", result.stderr)

    def test_shared_refinement_retains_all_targets(self):
        self.write("a.txt", "STOP one\nnoise\nSTOP two\nnoise\n")
        self.raw_cli(
            *self.decision_args(),
            "--decision-context",
            "shared-v1",
            "--no-cache",
            "--refine",
            "--chunk-lines",
            "2",
            "--batch-size",
            "8",
            "-j1",
            "a.txt",
        )
        refined = [
            body
            for _, _, body in self.server.requests
            if "contexts" in body and len(body["inputs"]) == 4
        ]
        self.assertEqual(len(refined), 1)
        self.assertEqual(len(refined[0]["contexts"]), 2)
        self.assertEqual(len(refined[0]["questions"]), 1)

    def test_decisions_single_shares_multiquery_source(self):
        self.write("a", "STOP\n")
        self.raw_cli(
            *self.decision_args(),
            "--decision-transport",
            "single",
            "--query",
            "second question",
            "--no-cache",
            "--unit",
            "line",
            "a",
        )
        self.assertEqual(len(self.server.requests), 1)
        body = self.server.requests[0][2]
        self.assertIn("input", body)
        self.assertEqual(len(body["questions"]), 2)
        self.assertEqual(body["input"].count("TARGET 1: STOP"), 1)

    def test_decisions_single_bounded_concurrency_and_cache(self):
        self.write("a", "STOP\n" * 16)
        self.server.delay = 0.02
        args = [
            *self.decision_args(),
            "--decision-transport",
            "single",
            "--unit",
            "line",
            "--decision-concurrency",
            "2",
            "-j4",
            "a",
        ]
        self.raw_cli(*args)
        self.assertEqual(len(self.server.requests), 16)
        self.assertLessEqual(self.server.peak, 2)
        self.assertTrue(
            all("inputs" not in body for _, _, body in self.server.requests)
        )
        self.server.requests.clear()
        self.raw_cli(*args)
        self.assertEqual(self.server.requests, [])

    def test_common_decisions_retries_respect_actual_request_budget(self):
        self.write("a", "STOP\n")
        for budget, expected in [(1, 2), (2, 0)]:
            with self.subTest(budget=budget):
                self.server.requests.clear()
                self.server.mode = "transient"
                self.raw_cli(
                    *self.decision_args(),
                    "--decision-transport",
                    "single",
                    "--no-cache",
                    "--max-requests",
                    str(budget),
                    "a",
                    code=expected,
                )
                self.assertEqual(len(self.server.requests), budget)

    def test_provider_defaults_do_not_depend_on_option_order(self):
        self.write("a", "STOP\n")
        endpoint = f"http://127.0.0.1:{self.server.server_port}/decisions"
        flags = [
            "--endpoint",
            endpoint,
            "--model",
            "fixture",
            "--decision-transport",
            "antfly-batch",
            "--decision-context",
            "shared-v1",
        ]
        for before in [True, False]:
            self.raw_cli(
                "--ask",
                "retry",
                "--no-cache",
                *(
                    ["--provider", "custom", *flags]
                    if before
                    else [*flags, "--provider", "custom"]
                ),
                "a",
            )
            body = self.server.requests[-1][2]
            self.assertEqual(body["model"], "fixture")
            self.assertEqual(body["context_version"], 1)

    def test_common_decisions_question_limit_is_explicit(self):
        self.write("a", "STOP\n")
        questions = [arg for i in range(63) for arg in ["--query", f"question-{i}"]]
        args = [
            *self.decision_args(),
            "--decision-transport",
            "single",
            "--no-cache",
            *questions,
        ]
        self.raw_cli(*args, "a")
        self.assertEqual(len(self.server.requests[-1][2]["questions"]), 64)
        before = len(self.server.requests)
        result = self.raw_cli(*args, "--query", "one-too-many", "a", code=2)
        self.assertIn(b"TooManyDecisionQuestions", result.stderr)
        self.assertEqual(len(self.server.requests), before)

    def test_decisions_incomplete_evidence_is_never_cached_as_negative(self):
        self.write("a", "STOP\n")
        for transport in ["single", "antfly-batch"]:
            for mode in [
                "refusal",
                "abstained",
                "similarity",
                "out_of_range",
                "duplicate_question",
            ]:
                with self.subTest(transport=transport, mode=mode):
                    args = [
                        *self.decision_args(),
                        "--model",
                        f"fixture-{mode}-{transport}",
                        "--decision-transport",
                        transport,
                        "a",
                    ]
                    self.server.mode = mode
                    self.raw_cli(*args, code=2)
                    self.server.mode = "normal"
                    before = len(self.server.requests)
                    self.raw_cli(*args)
                    self.assertGreater(len(self.server.requests), before)
                    self.server.requests.clear()
                    self.raw_cli(*args)
                    self.assertEqual(self.server.requests, [])

    @unittest.skipUnless(shutil.which("rg"), "optional byte-folding oracle")
    def test_byte_mode_folds_ascii_only(self):
        self.write("bytes", b"A a\n\xc0 \xe0\nK k\n")
        for pattern in [r"\xC0", r"[\xC0]", r"[^\xC0]", r"[A-Z]", r"k"]:
            for flags in [["--no-unicode"], ["-P", "--no-pcre2-unicode"]]:
                with self.subTest(pattern=pattern, flags=flags):
                    args = ["-ai", "-o", *flags, pattern, "bytes"]
                    expected = subprocess.run(
                        ["rg", *args],
                        cwd=self.root,
                        env=self.env,
                        capture_output=True,
                        timeout=5,
                        check=False,
                    )
                    self.assertEqual(
                        self.raw_cli(*args, code=expected.returncode).stdout,
                        expected.stdout,
                    )

    @unittest.skipUnless(shutil.which("rg"), "optional PCRE2 condition oracle")
    def test_pcre_assertion_and_relative_conditions(self):
        self.write("conditions", "abc\nabb\nbbc\ncc\nab\nb\naac\nname=abc\n")
        for pattern in [
            r"(?(?=a)a|b)b",
            r"(?(?!a)b|a)b",
            r"(a)?(?(-1)b|c)",
            r"(?(+1)a|b)(a)?",
            r"(?<n>a)?(?(<n>)b|c)",
            r"(?<n>a)?(?('n')b|c)",
            r"(?(?=(a))\1b|cc)",
            r"(?(?<=a)b|c)",
            r"(?(?<!a)b|a)",
        ]:
            for flags in [[], ["-r", "$1-R"]]:
                with self.subTest(pattern=pattern, flags=flags):
                    args = ["-P", "-n", *flags, pattern, "conditions"]
                    expected = subprocess.run(
                        ["rg", *args],
                        cwd=self.root,
                        env=self.env,
                        capture_output=True,
                        timeout=5,
                        check=False,
                    )
                    self.assertEqual(
                        self.raw_cli(*args, code=expected.returncode).stdout,
                        expected.stdout,
                    )

    @unittest.skipUnless(shutil.which("rg"), "optional PCRE2 oracle")
    def test_native_nonregular_engine_differential(self):
        self.write("a", "abc abc\nname=abc\naaab\nabab\n<abc>\n((x))\n")
        for pattern in [
            r"(?<=name=)\w+",
            r"(\w+) \1",
            r"a++a",
            r"(?>a+)a",
            r"a+?",
            r"a*",
            r"(a)?b(?(1)c|b)",
            r"(?<x>a)b(?&x)",
            r"<(?<x>\w+)>\k<x>",
            r"\((?:[^()]|(?R))*\)",
        ]:
            with self.subTest(pattern=pattern):
                expected = subprocess.run(
                    ["rg", "-Po", pattern, "a"],
                    check=False,
                    cwd=self.root,
                    capture_output=True,
                    timeout=5,
                )
                actual = self.raw_cli("-Po", pattern, "a", code=expected.returncode)
                self.assertEqual(actual.stdout, expected.stdout)

    @unittest.skipUnless(shutil.which("rg"), "optional output/discovery oracle")
    def test_expanded_output_and_binary_differential(self):
        self.write("a", "hit hit\nnoise\nhit\n")
        cases = [
            ["--vimgrep"],
            ["-M0"],
            ["--count-matches", "-v"],
            ["-Hc0"],
            ["--include-zero", "-c"],
            ["-o", "--color=always"],
            ["-Hn", "--color=always"],
            ["--field-match-separator=|", "-Hn"],
            ["--mmap", "-nC1"],
        ]
        for flags in cases:
            with self.subTest(flags=flags):
                expected = subprocess.run(
                    ["rg", *flags, "hit", "a"],
                    check=False,
                    cwd=self.root,
                    capture_output=True,
                    timeout=5,
                )
                actual = self.raw_cli(*flags, "hit", "a", code=expected.returncode)
                self.assertEqual(actual.stdout, expected.stdout)
        for data in [b"hit\0tail\n", b"hit\nnoise\0\n", b"noise\0\nhit\n"]:
            self.write("binary", data)
            for flags in [[], ["--binary"], ["-a"], ["-l"], ["-c"], ["-q"]]:
                with self.subTest(data=data, flags=flags):
                    expected = subprocess.run(
                        ["rg", *flags, "hit", "binary"],
                        check=False,
                        cwd=self.root,
                        capture_output=True,
                        timeout=5,
                    )
                    actual = self.raw_cli(
                        *flags, "hit", "binary", code=expected.returncode
                    )
                    self.assertEqual(actual.stdout, expected.stdout)

    def test_git_config_includes_and_generation(self):
        self.write("global-ignore", "ignored.txt\n")
        config = self.root / "included.cfg"
        config.write_text(
            "[core]\n excludesFile = " + str(self.root / "global-ignore") + "\n"
        )
        self.write(".gitconfig", "[include]\n path = " + str(config) + "\n")
        self.write("ignored.txt", "hit\n")
        self.write("kept.py", "hit\n")
        self.assertNotIn(b"ignored.txt", self.raw_cli("--files", ".").stdout)
        self.assertIn(
            b"kept.py", self.raw_cli("--files", "--iglob", "*.PY", ".").stdout
        )
        for kind in [
            "man",
            "complete-bash",
            "complete-zsh",
            "complete-fish",
            "complete-powershell",
        ]:
            self.assertIn(b"grepaf", self.raw_cli("--generate", kind).stdout)
        self.assertIn(b"engine=", self.raw_cli("--debug", "hit", "kept.py").stderr)

    @unittest.skipUnless(shutil.which("rg"), "optional late binary stream oracle")
    def test_late_binary_stream_boundaries(self):
        for offset in [65535, 65536, 65537, 131071, 300007]:
            self.write(
                "binary/a", b"hit\n" + b"x" * (offset - 5) + b"\n\0hit\nendhit\n"
            )
            for target in ["binary/a", "binary"]:
                for flags in [[], ["-n"], ["-c"], ["-l"], ["-L"], ["--binary"]]:
                    with self.subTest(offset=offset, target=target, flags=flags):
                        args = ["--no-mmap", *flags, "hit", target]
                        expected = subprocess.run(
                            ["rg", *args],
                            cwd=self.root,
                            env=self.env,
                            capture_output=True,
                            timeout=10,
                            check=False,
                        )
                        self.assertEqual(
                            self.raw_cli(*args, code=expected.returncode).stdout,
                            expected.stdout,
                        )

    def test_git_config_forward_remote_condition_and_continuations(self):
        self.write(".git/HEAD", "ref: refs/heads/main\n")
        self.write(
            ".git/config",
            '[remote "origin"]\n url = https://example.com/team/project\n',
        )
        self.write("remote-ignore", "ignored.txt\n")
        self.write(
            "conditional.cfg",
            '[core]\n excludesFile = "' + str(self.root) + '/remote-\\\nignore"\n',
        )
        self.write(
            ".gitconfig",
            '[includeIf "hasconfig:remote.*.url:https://example.com/**"]\n path = '
            + str(self.root / "conditional.cfg")
            + "\n",
        )
        self.write("ignored.txt", "hit\n")
        self.write("kept.txt", "hit\n")
        paths = self.raw_cli("--files", ".").stdout
        self.assertNotIn(b"ignored.txt", paths)
        self.assertIn(b"kept.txt", paths)
        self.write(
            ".git/config",
            '[remote "origin"]\n url = https://elsewhere.example/project\n',
        )
        self.assertIn(b"ignored.txt", self.raw_cli("--files", ".").stdout)

    @unittest.skipUnless(shutil.which("rg"), "optional Unicode namespace oracle")
    def test_unicode_property_namespaces_extensions_and_binary_aliases(self):
        self.write("unicode", "A a ー ぁ カ α Σ ∑ ≤ 😀 𝛂 \u0301 \u0378\n")
        for pattern in [
            r"\p{scx=Hira}",
            r"\p{sc=Hiragana}",
            r"\p{scx:Kana}",
            r"\p{gc=Letter}",
            r"\p{gc!=Letter}",
            r"\P{gc!=Letter}",
            r"\p{sc:Greek}",
            r"\p{Age=1.1}",
            r"\p{Age=6.0}",
            r"\p{Age=V6_0}",
            r"\p{Grapheme_Cluster_Break=Extend}",
            r"\p{Word_Break=ALetter}",
            r"\p{Sentence_Break=Upper}",
            r"\p{Emoji}",
            r"\p{Emoji_Presentation}",
            r"\p{Alpha}",
            r"\p{Lower}",
            r"\p{Upper}",
            r"\p{Bidi_Mirrored}",
            r"\p{WSpace}",
            r"\p{gc=Greek}",
            r"\p{sc=Letter}",
            r"\p{Alphabetic=Yes}",
            r"\p{InCB}",
        ]:
            with self.subTest(pattern=pattern):
                args = ["-o", pattern, "unicode"]
                expected = subprocess.run(
                    ["rg", *args],
                    cwd=self.root,
                    env=self.env,
                    capture_output=True,
                    timeout=10,
                    check=False,
                )
                self.assertEqual(
                    self.raw_cli(*args, code=expected.returncode).stdout,
                    expected.stdout,
                )

    def test_pipeline_large_inventory_and_literal_unicode_modes(self):
        for i in range(600):
            self.write(f"many/{i:04}.txt", "noise\nK kelvin K long ſ\n")
        for flags, expected in [
            (["-Fi", "k"], 600),
            (["-Fi", "s"], 600),
            (["-F", "K"], 600),
        ]:
            result = self.raw_cli("--threads", "3", "-l", *flags, "many")
            self.assertEqual(len(result.stdout.splitlines()), expected)
        self.assertEqual(
            len(self.raw_cli("--threads", "1", "--files", "many").stdout.splitlines()),
            600,
        )

    def test_streamed_concatenated_members_and_corrupt_gzip_footer(self):
        import gzip
        import lzma

        for ext, encode in [("gz", gzip.compress), ("xz", lzma.compress)]:
            self.write("joined." + ext, encode(b"hi") + encode(b"t across members\n"))
            self.assertEqual(
                self.raw_cli("-z", "hit", "joined." + ext).stdout,
                b"hit across members\n",
            )
        broken = bytearray(gzip.compress(b"hit\n"))
        broken[-8] ^= 1
        self.write("bad.gz", broken)
        self.raw_cli("-z", "hit", "bad.gz", code=2)

    @unittest.skipUnless(
        shutil.which("rg"), "optional absolute-anchor replacement oracle"
    )
    def test_absolute_anchor_replacement_buffer_context(self):
        for data in [
            b"foo1\nfoo2\nnoise\nfoo3\nfoo4\n",
            b"foo1\nfoo2\nnoise\nfoo3\nfoo4",
            b"foo1\n" + b"x\n" * 32760 + b"foo2\nfoo3\nfoo4",
        ]:
            self.write("a", data)
            for pattern in [r"\Afoo", r"\A(foo)(\d+)", r"\Afoo|o\d", r"foo\z"]:
                for flags in [
                    ["-r", "R"],
                    ["-or", "$2-$1"],
                    ["-nbr", "R"],
                    ["--color=always", "-r", "R"],
                    ["-P", "-r", "R"],
                ]:
                    with self.subTest(pattern=pattern, flags=flags, size=len(data)):
                        args = [*flags, pattern, "a"]
                        expected = subprocess.run(
                            ["rg", *args],
                            cwd=self.root,
                            env=self.env,
                            capture_output=True,
                            timeout=10,
                            check=False,
                        )
                        self.assertEqual(
                            self.raw_cli(*args, code=expected.returncode).stdout,
                            expected.stdout,
                        )

    @unittest.skipUnless(shutil.which("rg"), "optional replacement backend oracle")
    def test_absolute_anchor_replacement_explicit_backends(self):
        self.write("a", "foo1\nfoo2\nfoo3")
        for backend in ["--mmap", "--no-mmap"]:
            for pattern in [r"\Afoo", r"\Afoo|o\d"]:
                args = [backend, "-r", "R", pattern, "a"]
                expected = subprocess.run(
                    ["rg", *args],
                    cwd=self.root,
                    env=self.env,
                    capture_output=True,
                    timeout=5,
                    check=False,
                )
                self.assertEqual(
                    self.raw_cli(*args, code=expected.returncode).stdout,
                    expected.stdout,
                )

    @unittest.skipUnless(shutil.which("rg"), "optional multiline oracle")
    def test_multiline_whole_line_replacement_differential(self):
        for data in ["xfoo\nbarx\nfoo\nbar\n", "xfoo\nbarx\nnoise\nfoo\nbar\n"]:
            self.write("a", data)
            for flags in [[], ["-n"], ["-nb"], ["-nC1"], ["--color=always"]]:
                for replacement in ["R", "A\nB", "$2-$1"]:
                    args = [*flags, "-U", r"(foo)\n(bar)", "-r", replacement, "a"]
                    expected = subprocess.run(
                        ["rg", *args],
                        check=False,
                        cwd=self.root,
                        capture_output=True,
                        timeout=5,
                    )
                    self.assertEqual(
                        self.raw_cli(*args, code=expected.returncode).stdout,
                        expected.stdout,
                    )

    def test_native_lzip_and_unix_compress(self):
        import lzma
        import zlib

        plain = b"hit lzip\n" * 100
        compressed = lzma.compress(
            plain,
            format=lzma.FORMAT_RAW,
            filters=[
                {
                    "id": lzma.FILTER_LZMA1,
                    "dict_size": 1 << 22,
                    "lc": 3,
                    "lp": 0,
                    "pb": 2,
                }
            ],
        )
        size = 6 + len(compressed) + 20
        member = (
            b"LZIP\x01\x16"
            + compressed
            + zlib.crc32(plain).to_bytes(4, "little")
            + len(plain).to_bytes(8, "little")
            + size.to_bytes(8, "little")
        )
        self.write("a.lz", member)
        self.assertEqual(self.raw_cli("-z", "-m1", "hit", "a.lz").stdout, b"hit lzip\n")
        plain = b"hit Z\n"
        bits = sum(byte << (9 * i) for i, byte in enumerate(plain))
        self.write(
            "a.Z", b"\x1f\x9d\x90" + bits.to_bytes((9 * len(plain) + 7) // 8, "little")
        )
        self.assertEqual(self.raw_cli("-z", "hit", "a.Z").stdout, plain)
        if shutil.which("compress"):
            data = (b"abcdefghijklmno0123456789\n" * 20000) + b"hit wide dictionary\n"
            compressed = subprocess.run(
                ["compress", "-c"], input=data, capture_output=True, check=True
            ).stdout
            self.write("large.Z", compressed)
            self.assertEqual(
                self.raw_cli("-z", "hit", "large.Z").stdout, b"hit wide dictionary\n"
            )

    @unittest.skipUnless(shutil.which("rg"), "optional Unicode/PCRE oracle")
    def test_native_graphemes_and_extended_pcre_escapes(self):
        self.write("a", "é 👩‍💻 🇺🇸\na\tb\n\n")
        for flags, pattern in [
            (["-Po"], r"\X"),
            (["-Po"], r"\h+"),
            (["-Po"], r"\v+"),
            (["-Po"], r"(?n)(a)(?<word>b)"),
            (["-UPo"], r"\R"),
            (["-Po"], r"\Qé\E"),
            (["-Po"], r"(?<word>a)\g{word}"),
            (["-Po"], r"\G\w"),
        ]:
            expected = subprocess.run(
                ["rg", *flags, pattern, "a"],
                check=False,
                cwd=self.root,
                capture_output=True,
                timeout=5,
            )
            self.assertEqual(
                self.raw_cli(*flags, pattern, "a", code=expected.returncode).stdout,
                expected.stdout,
            )

    @unittest.skipUnless(shutil.which("rg"), "optional native backtracking oracle")
    def test_native_branch_reset_and_control_verbs(self):
        self.write("a", 'ab cd ef\nword "quoted" tail\naaab\naaa\n')
        for pattern in [
            r"(?|(a)(b)|(c)(d))\2",
            r"(?|(a)|(c)(d))",
            r'"[^"\n]*"(*SKIP)(*F)|\w+',
            r"a(*PRUNE)b|a",
            r"a(*COMMIT)b|c",
            r"a(*ACCEPT)b",
            r"(?|(a)|(b))\1",
            r"a(*THEN)b|a",
            r"(a(*THEN)b|ac)d|ac",
            r"(a+(*THEN)b|a+)c",
            r"a(*MARK:x)b(*SKIP:x)(*F)|b",
            r"a(*SKIP:missing)b|a",
            r"(*:name)a",
            r"(*MARK:x)a(?C1)b",
            r"(?J)(?:(?<n>a)|(?<n>b))\k<n>",
            r"(?J)(?:(?<n>a)|(?<n>b))(?(n)c|d)",
            r"a(?C{some }} text})b",
        ]:
            with self.subTest(pattern=pattern):
                expected = subprocess.run(
                    ["rg", "-Po", pattern, "a"],
                    check=False,
                    cwd=self.root,
                    capture_output=True,
                    timeout=5,
                )
                self.assertEqual(
                    self.raw_cli("-Po", pattern, "a", code=expected.returncode).stdout,
                    expected.stdout,
                )
        # Deep ordinary captures must not compile every nested body again.
        self.raw_cli("-P", "(" * 100 + "word" + ")" * 100, "a")

    @unittest.skipUnless(shutil.which("rg"), "optional CLI interaction oracle")
    def test_glob_order_zero_dfa_and_encoded_size_limits(self):
        self.write("A.TXT", "hit\n")
        self.write("a.txt", "hit\n")
        self.write("nested/a.txt", "hit\n")
        for flags in [
            ["--iglob", "*.txt", "-g", "!A.TXT"],
            ["-g", "!A.TXT", "--iglob", "*.txt"],
            ["-g", "/a.txt"],
            ["-g", "!nested/"],
            ["--dfa-size-limit", "0"],
        ]:
            with self.subTest(flags=flags):
                expected = subprocess.run(
                    ["rg", "--sort", "path", *flags, "hit", "."],
                    check=False,
                    cwd=self.root,
                    env=self.env,
                    capture_output=True,
                    timeout=5,
                )
                self.assertEqual(
                    self.raw_cli(
                        "--sort", "path", *flags, "hit", ".", code=expected.returncode
                    ).stdout,
                    expected.stdout,
                )
        self.write("encoded", "É\n".encode("cp1252"))
        self.raw_cli("--max-filesize", "2", "--encoding", "cp1252", "É", "encoded")
        self.raw_cli("--max-filesize", "0", "hit", "a.txt", code=1)

    @unittest.skipIf(os.name == "nt", "Unix filenames may contain arbitrary bytes")
    def test_json_non_utf8_paths_and_file_statistics(self):
        import base64

        path = os.fsencode(self.root) + b"/invalid-\xff"
        try:
            with open(path, "wb") as output:
                output.write(b"hit\n")
        except OSError as error:
            if error.errno == 92:
                self.skipTest("filesystem rejects non-UTF8 names")
            raise
        self.write("valid", "hit\n")
        result = self.raw_cli("--json", "--sort", "path", "hit", ".")
        events = [json.loads(line) for line in result.stdout.splitlines()]
        ends = [x["data"] for x in events if x["type"] == "end"]
        self.assertEqual(len(ends), 2)
        self.assertEqual(base64.b64decode(ends[0]["path"]["bytes"]), b"./invalid-\xff")
        for end in ends:
            self.assertEqual(end["stats"]["matched_lines"], 1)
            self.assertGreater(end["stats"]["bytes_printed"], 0)
            self.assertGreater(end["stats"]["elapsed"]["nanos"], 0)

    def test_policy_questions_share_request_and_do_not_invert_exclusions(self):
        self.write("a", "STOP\n")
        self.raw_cli(
            *self.decision_args(), "--unit", "line", "--only", "code", "--no-cache", "a"
        )
        self.assertEqual(len(self.server.requests), 1)
        self.assertEqual(len(self.server.requests[0][2]["questions"]), 2)
        self.server.requests.clear()
        self.raw_cli(
            *self.decision_args(),
            "--unit",
            "line",
            "--not",
            "code",
            "--no-cache",
            "-v",
            "a",
            code=1,
        )
        self.assertEqual(len(self.server.requests), 1)

    def test_transcoded_stdin_streams_before_eof(self):
        for flag, payload in [
            ("auto", "hit É\n".encode("utf-16")),
            ("utf-16be", "hit É\n".encode("utf-16-be")),
            ("windows-1252", "hit É\n".encode("cp1252")),
        ]:
            with self.subTest(encoding=flag):
                proc = subprocess.Popen(
                    [BINARY, "--encoding", flag, "hit"],
                    cwd=self.root,
                    env=self.env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                try:
                    proc.stdin.write(payload)
                    proc.stdin.flush()
                    ready, _, _ = select.select([proc.stdout], [], [], 3)
                    self.assertTrue(ready, "transcoded output waited for EOF")
                    self.assertEqual(proc.stdout.readline(), "hit É\n".encode())
                    proc.stdin.close()
                    proc.stdin = None
                    self.assertEqual(proc.wait(timeout=5), 0)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()
                    if proc.stdin:
                        proc.stdin.close()
                    proc.stdout.close()
                    proc.stderr.close()

    def test_inventory_and_natural_mode_flag_budgets(self):
        self.write("src/a.py", "STOP\n")
        self.write("node_modules/a.js", "STOP\n")
        self.write("credentials.json", "STOP\n")
        result = json.loads(self.raw_cli("files", "--json", ".").stdout)
        self.assertEqual(result["type"], "inventory")
        self.assertEqual(result["files"], 1)
        self.assertEqual(result["groups"][0]["name"], "src")
        result = json.loads(
            self.raw_cli(
                "files", "--include-dependencies", "--include-sensitive", "--json", "."
            ).stdout
        )
        self.assertEqual(result["files"], 3)
        self.server.mode = "exploration"
        self.write("src/b.py", "STOP\n")
        result = self.raw_cli(
            "ask",
            "retry enforcement",
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
            "--no-cache",
            "-n1",
            "-T0.6",
            "-m1",
            "--max-regions=1",
            "--json",
            ".",
        )
        events = [json.loads(row) for row in result.stdout.splitlines()]
        self.assertEqual(sum(row["type"] == "file" for row in events), 1)
        self.assertTrue(any(row["type"] == "omitted_files" for row in events))

    @unittest.skipUnless(shutil.which("rg"), "optional precedence oracle")
    def test_flag_precedence_differential(self):
        self.write("a", "hit hit\nnoise\nhit\n")
        for flags in [
            ["-c", "-l"],
            ["-l", "-c"],
            ["--json", "-c"],
            ["-c", "--json"],
            ["--count-matches", "--count"],
            ["--count", "--count-matches"],
            ["-c", "-o"],
            ["--json", "-l"],
            ["-i", "--no-ignore-case"],
            ["-F", "--no-fixed-strings"],
            ["--stop-on-nonmatch"],
            ["--sort-files"],
        ]:
            with self.subTest(flags=flags):
                expected = subprocess.run(
                    ["rg", *flags, "hit", "a"],
                    check=False,
                    cwd=self.root,
                    capture_output=True,
                    timeout=5,
                )
                actual = self.raw_cli(*flags, "hit", "a", code=expected.returncode)
                if "--json" in flags and flags[-1] == "--json":
                    self.assertEqual(
                        [json.loads(row)["type"] for row in actual.stdout.splitlines()],
                        [
                            json.loads(row)["type"]
                            for row in expected.stdout.splitlines()
                        ],
                    )
                else:
                    self.assertEqual(actual.stdout, expected.stdout)

    @unittest.skipUnless(shutil.which("rg"), "optional gitwildmatch oracle")
    def test_gitwildmatch_differential_matrix(self):
        paths = [
            "a.txt",
            "b.txt",
            "1.txt",
            "a/b.txt",
            "a/x/b.txt",
            "a/x/z.go",
            "src/main.go",
            "src/deep/main.go",
            "#lit",
            "!lit",
            "space ",
            "space",
            "{a,b}.txt",
            "a1.txt",
            "ab.txt",
            "nested/file",
            "[abc",
            "[]",
            "[x]",
            "dir/b",
            "dir/c/d/b",
        ]
        for path in paths:
            self.write(path, "hit\n")
        cases = [
            "*.txt\n!a.txt\n",
            "/a.txt\n",
            "a/**/b.txt\n",
            "**/main.go\n",
            "src/**\n",
            "src/\n!src/deep/main.go\n",
            "[[:digit:]].txt\n",
            "[ab].txt\n",
            "[!a].txt\n",
            "a**.txt\n",
            "[abc\n",
            "[]\n",
            "[***\n",
            "***/[!ab]\n",
            "[!ab]??[!ab]*\n",
            "**/[!ab]\n",
            "[]a]\n",
            "{a,b}.txt\n",
            r"\#lit" + "\n",
            r"\!lit" + "\n",
            r"space\ " + "\n",
            "space \n",
            "a/\n!a/\n!a/b.txt\n",
        ]
        # Deterministic generated combinations exercise classes adjacent to
        # path separators/stars and malformed-bracket literal fallbacks.
        import random

        rng = random.Random(4321)
        atoms = [
            "a",
            "b",
            "src",
            "/",
            "*",
            "**",
            "***",
            "?",
            "[ab]",
            "[!ab]",
            "[a-z]",
            "[",
            r"\[",
            "{a,b}",
        ]
        cases += [
            "".join(rng.choices(atoms, k=rng.randint(1, 6))) + "\n" for _ in range(100)
        ]
        for rules in cases:
            with self.subTest(rules=rules):
                self.write(".gitignore", rules)
                expected = subprocess.run(
                    ["rg", "--files", "--sort=path", "."],
                    check=False,
                    cwd=self.root,
                    env=self.env,
                    capture_output=True,
                    timeout=5,
                )
                actual = self.raw_cli(
                    "--files", "--sort=path", ".", code=expected.returncode
                )
                self.assertEqual(actual.stdout, expected.stdout)

    def test_source_commands_after_option_terminator_are_patterns(self):
        for word in ("sources", "doctor"):
            result = self.raw_cli("--", word, input=b"sources\ndoctor\n")
            self.assertEqual(result.stdout, word.encode() + b"\n")

    def test_packaged_tooling_matches_cli(self):
        generated = Path(__file__).resolve().parents[1] / "generated"
        for name, kind in [
            ("grepaf.bash", "complete-bash"),
            ("grepaf.zsh", "complete-zsh"),
            ("grepaf.fish", "complete-fish"),
            ("grepaf.ps1", "complete-powershell"),
            ("grepaf.1", "man"),
        ]:
            self.assertEqual(
                self.run_cli("--generate", kind).stdout,
                (generated / name).read_bytes(),
                name,
            )

    def test_help_and_version(self):
        self.assertIn(b"--ask", self.run_cli("--help").stdout)
        self.assertIn(b"grepaf", self.run_cli("--version").stdout)

    def test_regex_shorthands_case_anchors_and_crlf(self):
        self.write("source.txt", b"Retry_budget:OK42\r\nno\nRETRY_budget:ok43")
        r = self.run_cli("--crlf", "-i", r"^retry\w+:[a-z]+\d{2}$", "source.txt")
        self.assertEqual(
            r.stdout,
            b"source.txt:1:Retry_budget:OK42\nsource.txt:3:RETRY_budget:ok43\n",
        )

    def test_literal_word_whole_line_and_multiple_patterns(self):
        self.write("a", "a.b\nxa.b\na_b\nother\n")
        self.assertEqual(self.run_cli("-Fw", "a.b", "a").stdout, b"a:1:a.b\n")
        self.assertEqual(self.run_cli("-Fx", "a.b", "a").stdout, b"a:1:a.b\n")
        self.assertEqual(
            self.run_cli("-c", "-e", "other", "-e", r"a\.b", "a").stdout, b"a:3\n"
        )

    def test_escapes_and_class_case_folding(self):
        self.write("a", "a\tZ\nAZ\nzZ\n")
        self.assertEqual(self.run_cli("-i", r"a\t[A-Z]", "a").stdout, b"a:1:a\tZ\n")
        self.assertEqual(self.run_cli("-i", "^[^a-y]Z", "a").stdout, b"a:3:zZ\n")
        self.run_cli(r"\bfoo", "a", code=1)
        self.run_cli("(?=a)", "a", code=2)

    def test_context_invert_counts_and_limits(self):
        self.write("a", "before\nhit\nafter\ngap\nlast\nhit\n")
        r = self.run_cli("-C1", "hit", "a")
        self.assertEqual(
            r.stdout, b"a-1-before\na:2:hit\na-3-after\n--\na-5-last\na:6:hit\n"
        )
        self.assertEqual(self.run_cli("-vc", "hit", "a").stdout, b"a:4\n")
        self.assertEqual(self.run_cli("-m1", "hit", "a").stdout, b"a:2:hit\n")
        self.assertEqual(self.run_cli("-l", "hit", "a").stdout, b"a\n")
        self.assertEqual(self.run_cli("-q", "hit", "a").stdout, b"")

    def test_stdin_dash_and_exit_codes(self):
        self.assertEqual(self.run_cli("hi", input=b"hi\nbye").stdout, b"<stdin>:1:hi\n")
        self.assertEqual(self.run_cli("hi", "-", input=b"hi").stdout, b"<stdin>:1:hi\n")
        self.run_cli("absent", input=b"hi", code=1)
        self.run_cli("x", "missing", code=2)
        self.write("a", "hit\n")
        self.run_cli("hit", "missing", "a", code=2)

    def test_nested_ignore_negation_hidden_symlinks_and_globs(self):
        self.write(".gitignore", "*.log\nignored/\n!keep.log\n")
        self.write(".git/info/exclude", "private.txt\n")
        for name in [
            "a.txt",
            "skip.log",
            "keep.log",
            "ignored/a.txt",
            "private.txt",
            ".hidden",
            "nested/a.txt",
            "nested/keep.log",
            "nested/skip.txt",
        ]:
            self.write(name, "hit\n")
        self.write("nested/.ignore", "!*.log\nskip.txt\n")
        (self.root / "link").symlink_to(self.root / "nested", target_is_directory=True)
        lines = set(self.run_cli("-l", "hit", ".").stdout.decode().splitlines())
        self.assertEqual(
            lines, {"./a.txt", "./keep.log", "./nested/a.txt", "./nested/keep.log"}
        )
        self.assertIn(b".hidden", self.run_cli("--hidden", "-l", "hit", ".").stdout)
        self.assertIn(b"skip.log", self.run_cli("--no-ignore", "-l", "hit", ".").stdout)
        self.assertEqual(
            set(
                self.run_cli(
                    "-g", "**/*.txt", "-g", "!nested/**", "-l", "hit", "."
                ).stdout.splitlines()
            ),
            {b"./a.txt", b"./private.txt"},
        )

    def test_literal_alternation_shortcut_matches_grouped_vm(self):
        self.write(
            "alternatives.txt",
            "a aa baa aA A\nfoo foobar bar\nα Σ σ\na\naa\nab\nba\nα\nΣ\nfoo\nfoobar\nbar\n",
        )
        for pattern in ("a|aa", "aa|a", "α|Σ", "a|b|A", "foo|foobar|bar", "ab|ba"):
            for flags in ([], ["-i"], ["-S"], ["-w"], ["-x"], ["-i", "-w"]):
                for mode in (["-o"], ["-c"], ["-r", "<$0:$1>"]):
                    with self.subTest(pattern=pattern, flags=flags, mode=mode):
                        fast = self.raw_cli(
                            *flags, *mode, "-e", pattern, "alternatives.txt"
                        )
                        reference = self.raw_cli(
                            *flags, *mode, "-e", f"(?:{pattern})", "alternatives.txt"
                        )
                        self.assertEqual(fast.stdout, reference.stdout)

    def test_automatic_literal_file_concurrency_honors_explicit_threads(self):
        self.write("threads/file.txt", "hit\n")
        auto = self.raw_cli("--debug", "-l", "hit", "threads")
        workers = int(auto.stderr.split(b"threads=", 1)[1].split()[0])
        self.assertGreaterEqual(workers, 1)
        self.assertLessEqual(workers, 8)
        for jobs in (1, 12):
            explicit = self.raw_cli("--debug", f"-j{jobs}", "-l", "hit", "threads")
            self.assertIn(f"threads={jobs} ".encode(), explicit.stderr)
            self.assertEqual(explicit.stdout, auto.stdout)

    def test_fused_binary_literal_proof_keeps_cross_window_matches(self):
        needle = b"unfindable-literal"
        for offset in (65520, 65535, 65536, 131066):
            with self.subTest(offset=offset):
                self.write("boundary.txt", b"x" * offset + needle + b" tail\nsuffix\n")
                expected = str(offset).encode() + b":" + needle + b"\n"
                self.assertEqual(
                    self.raw_cli("-Fbo", needle.decode(), "boundary.txt").stdout,
                    expected,
                )
                self.assertEqual(
                    self.raw_cli(
                        "--no-mmap", "-Fbo", needle.decode(), "boundary.txt"
                    ).stdout,
                    expected,
                )

    def test_literal_prefix_skipping_preserves_records_and_output(self):
        self.write(
            "prefix.txt",
            "miss first\n" * 500
            + "noise needle\nnoise xneedleSuffix\nnoise K\nlast NEEDLE\n",
        )
        for flags in (
            [],
            ["-i"],
            ["-w"],
            ["-x"],
            ["-i", "-w"],
            ["-A1"],
            ["-B1"],
            ["-m1"],
        ):
            for mode in (["-nH"], ["-l"], ["-c"], ["-o"], ["-r", "<$0>"]):
                with self.subTest(flags=flags, mode=mode):
                    expected_code = 1 if "-x" in flags else 0
                    fast = self.raw_cli(
                        *flags,
                        *mode,
                        "-e",
                        "needle|NEEDLE|K",
                        "prefix.txt",
                        code=expected_code,
                    )
                    reference = self.raw_cli(
                        *flags,
                        *mode,
                        "-e",
                        "(?:needle|NEEDLE|K)",
                        "prefix.txt",
                        code=expected_code,
                    )
                    self.assertEqual(fast.stdout, reference.stdout)

    def test_directory_lookahead_preserves_ignore_precedence_and_overflow(self):
        # Exercise both cache limits and streaming fallback. Ignore files are
        # created after entries so their rules must apply to earlier entries.
        self.write(".git/config", "")
        for label, count, width in [
            ("small", 12, 8),
            ("entries", 140, 8),
            ("names", 90, 120),
        ]:
            for i in range(count):
                self.write(f"{label}/{i:04}-{'x' * width}.txt", "hit\n")
            self.write(f"{label}/.gitignore", "*.txt\n!keep.txt\n")
            self.write(f"{label}/.ignore", "!*.txt\nblocked.txt\n")
            self.write(f"{label}/keep.txt", "hit\n")
            self.write(f"{label}/blocked.txt", "hit\n")
            paths = set(self.raw_cli("--files", label).stdout.splitlines())
            self.assertEqual(len(paths), count + 1)
            self.assertIn(f"{label}/keep.txt".encode(), paths)
            self.assertNotIn(f"{label}/blocked.txt".encode(), paths)
            self.assertEqual(
                paths, set(self.raw_cli("-l", "hit", label).stdout.splitlines())
            )
            self.assertEqual(
                len(self.raw_cli("--files", "--no-ignore", label).stdout.splitlines()),
                count + 2,
            )

    def test_parallel_discovery_matches_serial_with_nested_scopes_and_wide_frontier(
        self,
    ):
        self.write(".ignore", "*.log\n")
        for i in range(150):
            prefix = f"tree/{i:03}"
            self.write(f"{prefix}/.ignore", "*.txt\n!keep.txt\n")
            self.write(f"{prefix}/keep.txt", "hit\n")
            self.write(f"{prefix}/blocked.txt", "hit\n")
            self.write(f"{prefix}/blocked.log", "hit\n")
            self.write(f"{prefix}/child/.ignore", "!blocked.txt\n")
            self.write(f"{prefix}/child/blocked.txt", "hit\n")
        serial = set(self.raw_cli("--files", "-j1", "tree").stdout.splitlines())
        self.assertEqual(len(serial), 300)
        nul = self.raw_cli("--files", "-0", "-j4", "tree").stdout
        self.assertTrue(nul.endswith(b"\0"))
        self.assertEqual(set(nul[:-1].split(b"\0")), serial)
        bounded = self.raw_cli(
            "--files", "-j4", "--max-output-bytes=64", "tree", code=2
        )
        self.assertLessEqual(len(bounded.stdout), 64)
        self.assertIn(b"OutputBudgetExceeded", bounded.stderr)
        self.assertEqual(
            set(
                self.raw_cli(
                    "--files", "-j4", "--line-buffered", "tree"
                ).stdout.splitlines()
            ),
            serial,
        )
        for jobs in (None, 2, 4, 12):
            with self.subTest(jobs=jobs):
                parallel = self.raw_cli(
                    "--files", *([] if jobs is None else [f"-j{jobs}"]), "tree"
                ).stdout.splitlines()
                self.assertEqual(len(parallel), len(serial))
                self.assertEqual(set(parallel), serial)
                self.assertEqual(
                    set(
                        self.raw_cli(
                            "-l",
                            *([] if jobs is None else [f"-j{jobs}"]),
                            "hit",
                            "tree",
                        ).stdout.splitlines()
                    ),
                    serial,
                )
        self.assertEqual(
            self.raw_cli("--files", "--sort=path", "tree").stdout.splitlines(),
            sorted(serial),
        )
        self.assertEqual(
            set(
                self.raw_cli(
                    "--files", "-j4", "--max-depth=2", "tree"
                ).stdout.splitlines()
            ),
            {p for p in serial if b"/child/" not in p},
        )

    def test_subtree_keeps_ancestor_ignores(self):
        self.write(".gitignore", "*.log\n")
        self.write("sub/a.log", "hit\n")
        self.write("sub/a.txt", "hit\n")
        self.assertEqual(self.run_cli("--files", "sub").stdout, b"sub/a.txt\n")

    def test_global_ignore(self):
        self.write("config/git/ignore", "*.log\n")
        self.write("a.log", "hit\n")
        self.write("a.txt", "hit\n")
        self.assertEqual(self.run_cli("-l", "hit", ".").stdout, b"./a.txt\n")

    def test_binary_skip_json_offsets_and_invalid_utf8(self):
        self.write("binary", b"hit\0\n")
        self.assertIn(b"binary file matches", self.run_cli("hit", "binary").stdout)
        self.assertIn(b"hit\0", self.run_cli("-a", "hit", "binary").stdout)
        self.write("a", b"no\r\nhit\xff\n")
        events = [
            json.loads(x)
            for x in self.run_cli("--json", "hit", "a").stdout.splitlines()
        ]
        self.assertEqual(
            [e["type"] for e in events], ["begin", "match", "end", "summary"]
        )
        self.assertEqual(events[1]["byte_offset"], 4)
        self.assertEqual(events[1]["line_number"], 2)
        self.assertIsNone(events[1]["text"])
        self.assertEqual(events[1]["bytes_base64"], "aGl0/w==")

    def test_invalid_flags_regex_and_size_ceiling(self):
        self.write("a", "hit\n")
        for args in [
            ("--unknown", "x"),
            ("[", "a"),
            ("*x", "a"),
            ("a**", "a"),
            ("--threshold", "nan", "hit", "a"),
            ("--batch-size", "129", "hit", "a"),
            ("--ask", "q", "a"),
            ("--max-file-size", "2", "hit", "a"),
        ]:
            with self.subTest(args=args):
                self.run_cli(*args, code=2)

    def test_decision_batch_real_http_target_context_and_auth(self):
        self.write("a", "noise\nSTOP retrying\nnoise\nSTOP budget\n")
        self.env["GREPAF_TOKEN"] = "fixture-secret"
        r = self.ask("--chunk-lines", "1", "--batch-size", "2", "--json", "a")
        events = [json.loads(x) for x in r.stdout.splitlines()]
        hits = [e for e in events if e["type"] == "match"]
        self.assertEqual([h["line_number"] for h in hits], [2, 4])
        self.assertTrue(
            all(h["scope"] == "line" and h["probability"] == 0.9 for h in hits)
        )
        self.assertEqual(len(self.server.requests), 2)
        path, auth, request = self.server.requests[0]
        self.assertEqual((path, auth), ("/decisions", "Bearer fixture-secret"))
        self.assertEqual(request["model"], "fixture")
        self.assertEqual(request["questions"][0]["type"], "predicate")
        self.assertIn("CONTEXT", request["inputs"][0]["input"])
        self.assertEqual(events[-1]["stats"]["regions_evaluated"], 4)
        self.assertEqual(events[-1]["input_tokens"], 20)

    def test_decision_prefilter_threshold_and_inversion(self):
        self.write("a", "noise\nSTOP retry\nSTOP budget\n")
        self.assertIn(b"a:2:", self.ask("--unit", "line", "-e", "retry", "a").stdout)
        self.assertEqual(len(self.server.requests), 1)
        self.assertEqual(len(self.server.requests[0][2]["inputs"]), 1)
        self.ask("--unit", "line", "--threshold", "0.99", "a", code=1)
        r = self.ask("--unit", "line", "-v", "a")
        self.assertIn(b"a:1:", r.stdout)
        self.assertNotIn(b"a:2:", r.stdout)

    def test_budget_is_partial_and_keeps_evaluated_matches(self):
        self.write("a", "STOP\nnoise\nSTOP\n")
        events = [
            json.loads(x)
            for x in self.ask(
                "--unit", "line", "--max-regions", "1", "--json", "a", code=2
            ).stdout.splitlines()
        ]
        self.assertTrue(any(e["type"] == "match" for e in events))
        self.assertFalse(events[-1]["stats"]["complete"])
        self.assertEqual(events[-1]["stats"]["regions_evaluated"], 1)

    def test_failed_later_batch_keeps_successful_results(self):
        self.write("a", "STOP\nnoise\n")
        self.server.mode = "fail_second"
        events = [
            json.loads(x)
            for x in self.ask(
                "--unit", "line", "--batch-size", "1", "--json", "a", code=2
            ).stdout.splitlines()
        ]
        self.assertEqual(
            [e["line_number"] for e in events if e["type"] == "match"], [1]
        )
        self.assertFalse(events[-1]["stats"]["complete"])

    @unittest.skipUnless(shutil.which("rg"), "optional ripgrep differential oracle")
    def test_supported_regex_differential_against_ripgrep(self):
        self.write(
            "a",
            "alpha\nAlpha42\nretry_budget:OK42\na.b\nword wordy\n\n42\ntab\tvalue\nlast",
        )
        cases = [
            ([], "alpha"),
            (["-i"], "alpha"),
            ([], r"\w+:\w+\d{2}"),
            ([], "^$"),
            (["-w"], "word"),
            (["-x"], "42"),
            (["-F"], "a.b"),
            (["-v"], "alpha"),
            ([], "alpha|last"),
            ([], "[a-z]{3,5}"),
            ([], r"tab\svalue"),
        ]
        for flags, pattern in cases:
            with self.subTest(flags=flags, pattern=pattern):
                expected = subprocess.run(
                    [
                        "rg",
                        "--color=never",
                        "--no-heading",
                        "--with-filename",
                        "-n",
                        *flags,
                        pattern,
                        "a",
                    ],
                    check=False,
                    cwd=self.root,
                    capture_output=True,
                    timeout=5,
                )
                actual = self.run_cli(*flags, pattern, "a", code=expected.returncode)
                self.assertEqual(actual.stdout, expected.stdout)

    def raw_cli(self, *args, input=None, code=0, timeout=20):
        result = subprocess.run(
            [BINARY, *args],
            check=False,
            cwd=self.root,
            env=self.env,
            input=input,
            capture_output=True,
            timeout=timeout,
        )
        self.assertEqual(
            result.returncode, code, result.stderr.decode(errors="replace")
        )
        self.assertNotIn(b"leaked", result.stderr)
        return result

    def decision_args(self):
        return [
            "--ask",
            "find retry enforcement",
            "--model",
            "fixture",
            "--endpoint",
            f"http://127.0.0.1:{self.server.server_port}/decisions",
        ]

    @unittest.skipUnless(shutil.which("rg"), "optional ripgrep differential oracle")
    def test_native_unicode_spans_replacements_and_output_options(self):
        self.write("a", "éé Σίσυφος\nword=42 aaaa ab\nfoo\nbar\nlast\n")
        cases = [
            ([], r"\b\w+\b"),
            (["-o"], r"\p{Greek}+"),
            (["-i", "-o"], "é+"),
            (["-o"], "a+?"),
            (["-o"], "a|aa"),
            (["-r", "$2-$1"], r"(\w+)=(\d+)"),
            (["-r", "${name}:$2:$$"], r"(?P<name>\w+)=(\d+)"),
            (["-n", "--column", "-o"], r"\d+"),
            (["-U", "-o"], r"foo\nbar"),
            (["-U", "--multiline-dotall", "-o"], "foo.*bar"),
            (["-w", "-o"], "a|ab"),
            (["-b", "-o"], r"\p{L}+"),
            (["-o"], "[[:alpha:]]+"),
            (["-o"], "[a-z&&[^aeiou]]+"),
            (["-nC", "1"], "foo"),
            (["-Hn"], "foo"),
            (["--heading", "-Hn"], "foo"),
            (["--count-matches"], r"\w+"),
            (["-c"], "absent"),
            (["-S"], "FOO"),
            (["-iS"], "FOO"),
            (["-Si"], "FOO"),
            (["--null", "-l"], "foo"),
            (["-f", "patterns"], None),
        ]
        self.write("patterns", "foo\nbar\n")
        for flags, pattern in cases:
            with self.subTest(flags=flags, pattern=pattern):
                args = [*flags, *([] if pattern is None else [pattern]), "a"]
                expected = subprocess.run(
                    ["rg", *args],
                    check=False,
                    cwd=self.root,
                    env=self.env,
                    capture_output=True,
                    timeout=10,
                )
                actual = self.raw_cli(*args, code=expected.returncode)
                self.assertEqual(actual.stdout, expected.stdout)

    @unittest.skipUnless(shutil.which("rg"), "optional ripgrep differential oracle")
    def test_ordered_vm_greedy_empty_and_capture_regressions(self):
        self.write("a", "aaa ab aaab abc\né Σ\n\n")
        for pattern in [
            "a*",
            "a*?",
            "(a|aa)+",
            "(aa|a)+",
            "(a?)*",
            "(?:ab|a)b?",
            "(a+)(b?)",
            "a{0,2}",
            "a{0,2}?",
            r"\b\w+\b",
            "(?i)[^a]+",
            "(?i)é",
            "(?U)a+",
            "(?x) a + # comment",
            "[a-z--[aeiou]]+",
        ]:
            for output in [["-o"], ["-r", "$1-$2"]]:
                with self.subTest(pattern=pattern, output=output):
                    args = [*output, pattern, "a"]
                    expected = subprocess.run(
                        ["rg", *args],
                        check=False,
                        cwd=self.root,
                        env=self.env,
                        capture_output=True,
                        timeout=10,
                    )
                    actual = self.raw_cli(*args, code=expected.returncode)
                    self.assertEqual(actual.stdout, expected.stdout)

    def test_stdin_emits_before_eof_for_regex_and_decisions(self):
        for args in [
            ["-n", "hit"],
            [*self.decision_args(), "--unit", "line", "--no-cache", "-n"],
        ]:
            with self.subTest(args=args):
                proc = subprocess.Popen(
                    [BINARY, *args],
                    cwd=self.root,
                    env=self.env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                try:
                    proc.stdin.write(b"hit STOP\n")
                    proc.stdin.flush()
                    self.assertTrue(
                        select.select([proc.stdout], [], [], 5)[0],
                        "no output before EOF",
                    )
                    line = proc.stdout.readline()
                    self.assertIn(b"hit STOP", line)
                    proc.stdin.close()
                    self.assertEqual(proc.wait(timeout=5), 0, proc.stderr.read())
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()
                    proc.stdout.close()
                    proc.stderr.close()

    def test_files_larger_than_old_ceiling_stream_successfully(self):
        self.write("large", b"noise\n" * (3 * 1024 * 1024) + b"hit\n")
        self.assertEqual(self.raw_cli("hit", "large").stdout, b"hit\n")

    def test_static_musl_local_inference_reports_loader_requirement(self):
        if b"linux-musl static" not in self.raw_cli("--version").stdout:
            self.skipTest("static musl loader regression")
        self.write("a", "STOP\n")
        result = self.raw_cli(
            "--ask",
            "retry",
            "--model",
            "fixture",
            "--backend",
            "local",
            "--library",
            NATIVE_LIBRARY,
            "a",
            code=2,
        )
        self.assertIn(b"DynamicInferenceRequiresDynamicLibc", result.stderr)

    def test_native_in_process_decisions_require_no_http_endpoint(self):
        if b"linux-musl static" in self.raw_cli("--version").stdout:
            self.skipTest("static musl cannot relocate inference shared libraries")
        self.write("a", "noise\nSTOP\n")
        result = self.raw_cli(
            "--ask",
            "find retry enforcement",
            "--model",
            "fixture",
            "--backend",
            "local",
            "--library",
            NATIVE_LIBRARY,
            "--unit",
            "line",
            "--context-lines",
            "0",
            "--no-cache",
            "a",
        )
        self.assertIn(b"STOP", result.stdout)
        self.assertNotIn(b"noise", result.stdout)
        self.assertEqual(len(self.server.requests), 0)

    def test_decision_cache_scope_and_no_cache(self):
        self.write("a", "STOP\nnoise\n")
        args = [*self.decision_args(), "--unit", "line", "a"]
        first = self.raw_cli(*args)
        n = len(self.server.requests)
        self.assertGreater(n, 0)
        self.assertEqual(self.raw_cli(*args).stdout, first.stdout)
        self.assertEqual(len(self.server.requests), n)
        self.raw_cli(*args, "--no-cache")
        self.assertGreater(len(self.server.requests), n)
        self.raw_cli("cache", "clear")
        self.assertFalse((self.root / ".cache/grepaf/decisions").exists())

    def test_compact_provenance_obeys_atomic_output_budget(self):
        doc = self.indexed_doc()
        doc["metadata"] = {"escaped": "\x01" * (2 * 1024 * 1024)}
        config = self.table_config([doc], max_response_bytes=16 * 1024 * 1024)
        for flag in ("--json", "--json-compact"):
            result = self.raw_cli(
                flag,
                "--max-output-bytes=1024",
                "--table-config",
                config,
                "STOP",
                code=2,
            )
            self.assertLessEqual(len(result.stdout), 1024)
            for row in result.stdout.splitlines():
                json.loads(row)  # No partial JSON record may escape the writer.

    def test_top_k_matches_full_ranking_with_bounded_evidence(self):
        for i in range(48):
            self.write(
                f"src/f{i:03}.py",
                f"def retry_{i}():\n    STOP {'HIGH' if i > 40 else 'LOW'}\n    tail\n",
            )
        common = [
            *self.decision_args(),
            "--no-refine",
            "--threads=4",
            "--chunk-lines=100",
            "--max-files=0",
            "src",
        ]
        full = [
            json.loads(line)
            for line in self.raw_cli(*common, "--json").stdout.splitlines()
        ]
        expected = [
            (r["data"]["path"], r["data"]["lines"], r["probability"], r["scope"])
            for r in full
            if r["type"] == "match"
        ]
        paths = []
        for path, *_ in expected:
            if path not in paths:
                paths.append(path)
        expected = [row for row in expected if row[0] in paths[:2]]
        calls = len(self.server.requests)
        for flag in ("--json", "--json-compact"):
            for jobs in (1, 4):
                result = self.raw_cli(
                    *common,
                    flag,
                    f"--threads={jobs}",
                    "--max-result-files=2",
                    "--max-pending-output=20000",
                )
                rows = [json.loads(line) for line in result.stdout.splitlines()]
                identities = {
                    r["file_id"]: r["data"]["path"]
                    for r in rows
                    if r["type"] == "begin" and "file_id" in r
                }
                actual = [
                    (
                        r["data"].get("path", identities.get(r.get("file_id"))),
                        r["data"]["lines"],
                        r["probability"],
                        r["scope"],
                    )
                    for r in rows
                    if r["type"] == "match"
                ]
                self.assertEqual(actual, expected)
                self.assertEqual(rows[-1]["stats"]["files"], 48)
                self.assertTrue(rows[-1]["stats"]["complete"])
                self.assertEqual(
                    next(r["count"] for r in rows if r["type"] == "omitted_files"), 46
                )
        self.assertEqual(
            calls, len(self.server.requests), "ranking must reuse cached evaluation"
        )

    @unittest.skipUnless(hasattr(os, "openpty"), "POSIX terminal fixture")
    def test_implicit_terminal_directory_uses_bounded_ranking(self):
        for i in range(48):
            self.write(f"f{i:03}.py", "STOP()\n")
        master, slave = os.openpty()
        try:
            result = subprocess.run(
                [
                    BINARY,
                    *self.decision_args(),
                    "--json",
                    "--no-cache",
                    "--no-refine",
                    "--threads=2",
                    "--max-files=0",
                    "--max-result-files=2",
                    "--max-pending-output=20000",
                ],
                stdin=slave,
                cwd=self.root,
                env=self.env,
                capture_output=True,
                timeout=15,
            )
        finally:
            os.close(master)
            os.close(slave)
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(sum(row["type"] == "begin" for row in rows), 2)
        self.assertEqual(rows[-1]["stats"]["files"], 48)
        self.assertTrue(rows[-1]["stats"]["complete"])

    def test_deferred_file_timing_excludes_other_files(self):
        self.write("fast.py", "STOP(fast)\n")
        self.write("slow.py", "STOP(slow)\n")
        self.server.stagger_scores = True
        result = self.raw_cli(
            *self.decision_args(),
            "--json",
            "--no-cache",
            "--no-refine",
            "--unit=line",
            "--threads=1",
            "--max-result-files=1",
            "fast.py",
            "slow.py",
        )
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        end = next(row for row in rows if row["type"] == "end")
        elapsed = end["data"]["stats"]["elapsed"]
        self.assertLess(elapsed["secs"] + elapsed["nanos"] / 1e9, 1.1)
        self.assertGreater(rows[-1]["data"]["elapsed_total"]["secs"], 1)

    def test_indexed_ranked_output_preserves_completed_prefix(self):
        content = "STOP small\nSTOP " + "x" * 20000 + "\n"
        config = self.table_config([self.indexed_doc("large.py", content)])
        for flag in ("--json", "--json-compact"):
            for sort in ([], ["--sort=path"]):
                result = self.raw_cli(
                    *self.decision_args(),
                    flag,
                    "--no-refine",
                    "--unit=line",
                    "--threads=1",
                    "--max-result-files=0",
                    "--max-output-bytes=1500",
                    *sort,
                    "--table-config",
                    config,
                    code=2,
                )
                rows = [json.loads(line) for line in result.stdout.splitlines()]
                self.assertTrue(any(r["type"] == "begin" for r in rows))
                self.assertTrue(
                    any(
                        r["type"] == "match"
                        and r["data"]["lines"]["text"] == "STOP small\n"
                        for r in rows
                    )
                )
                self.assertLessEqual(len(result.stdout), 1500)

    def test_ranked_headings_separate_files(self):
        self.write("a.py", "STOP a\n")
        self.write("b.py", "STOP b\n")
        for k in (0, 2):
            for indexed in (False, True):
                paths = (
                    [
                        "--table-config",
                        self.table_config(
                            [
                                self.indexed_doc("a.py", "STOP a\n"),
                                self.indexed_doc("b.py", "STOP b\n"),
                            ]
                        ),
                    ]
                    if indexed
                    else ["a.py", "b.py"]
                )
                result = self.raw_cli(
                    *self.decision_args(),
                    "--no-refine",
                    "--heading",
                    f"--max-result-files={k}",
                    *paths,
                )
                self.assertIn(b"STOP a\n\nb.py\n", result.stdout)
                no_names = self.raw_cli(
                    *self.decision_args(),
                    "--no-refine",
                    "--heading",
                    "--no-filename",
                    f"--max-result-files={k}",
                    *paths,
                )
                self.assertNotIn(b"\n\n", no_names.stdout)

    def test_directory_decisions_do_not_block_file_publication(self):
        for i in range(12):
            self.write(f"src/STOP_{i}.txt", "STOP ready\n")
        self.write("blocked/STOP.txt", "STOP last\n")
        self.server.hold_directory = True
        self.server.directory_blocked = threading.Event()
        self.server.directory_release = threading.Event()
        self.server.delay = 0.02
        command = [
            BINARY,
            *self.decision_args(),
            "--json",
            "--triage",
            "--no-cache",
            "--no-refine",
            "--threads=2",
            "src",
            "blocked",
        ]
        process = subprocess.Popen(
            command,
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            self.assertTrue(self.server.directory_blocked.wait(3))
            deadline = time.monotonic() + 2

            def regions():
                return sum(
                    item["id"].startswith("region-")
                    for _, _, body in self.server.requests
                    for item in body.get("inputs", [])
                )

            while regions() < 8 and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertGreaterEqual(
                regions(),
                8,
                "file workers must publish and drain while discovery waits",
            )
        finally:
            self.server.directory_release.set()
            stdout, stderr = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 0, stderr.decode())
        summary = json.loads(stdout.splitlines()[-1])
        self.assertTrue(summary["stats"]["complete"])
        self.assertEqual(summary["stats"]["files"], 13)
        self.assertEqual(summary["requests"], len(self.server.requests))

    def test_cross_file_microbatches_route_results_and_reuse_cache(self):
        for i in range(64):
            self.write(f"src/f{i:03}.txt", "STOP HIGH\n" if i % 2 else "STOP LOW\n")
        args = [
            *self.decision_args(),
            "--json",
            "--no-refine",
            "--threads=8",
            "--max-files=0",
            "--batch-size=8",
            "--max-requests=unlimited",
            "src",
        ]
        self.server.delay = 0.01
        baseline = self.raw_cli(*args, "--no-cache", "--decision-batch-wait-ms=0")
        calls = len(self.server.requests)
        self.server.requests.clear()
        batched = self.raw_cli(*args, "--decision-batch-wait-ms=10")
        self.assertLess(len(self.server.requests), calls)
        self.assertTrue(
            any(len(body["inputs"]) > 1 for _, _, body in self.server.requests)
        )

        def matches(result):
            return [
                (r["data"]["path"], r["data"]["lines"], r["probability"])
                for r in map(json.loads, result.stdout.splitlines())
                if r["type"] == "match"
            ]

        self.assertEqual(matches(baseline), matches(batched))
        summary = json.loads(batched.stdout.splitlines()[-1])
        self.assertEqual(summary["requests"], len(self.server.requests))
        self.server.requests.clear()
        warm = self.raw_cli(
            *args, "--decision-batch-wait-ms=0", "--cached-only", "--max-requests=0"
        )
        self.assertEqual(matches(batched), matches(warm))
        self.assertEqual(len(self.server.requests), 0)
        # Finite budgets count merged provider attempts, never queued jobs.
        result = self.raw_cli(*args, "--no-cache", "--max-requests=1", code=2)
        self.assertLessEqual(len(self.server.requests), 1)
        if self.server.requests:
            self.assertLessEqual(len(self.server.requests[0][2]["inputs"]), 8)
        self.assertFalse(
            json.loads(result.stdout.splitlines()[-1])["stats"]["complete"]
        )
        # Oversized groups split through the existing retry path.
        self.server.requests.clear()
        self.server.mode = "split"
        split = self.raw_cli(*args, "--no-cache", "--decision-batch-wait-ms=10")
        self.assertEqual(matches(split), matches(baseline))
        self.assertEqual(
            json.loads(split.stdout.splitlines()[-1])["requests"],
            len(self.server.requests),
        )
        self.server.mode = "ok"
        canceled = self.raw_cli(
            *args,
            "--no-cache",
            "--decision-batch-wait-ms=10",
            "--max-source-bytes=100",
            code=2,
        )
        self.assertFalse(
            json.loads(canceled.stdout.splitlines()[-1])["stats"]["complete"]
        )

    def test_prepared_source_is_not_reparsed_on_warm_block_search(self):
        self.write("a.py", "class Retry:\n    def run(self):\n        STOP()\n")
        args = [*self.decision_args(), "--no-refine", "--json", "--threads=1", "a.py"]
        cold = json.loads(self.raw_cli(*args).stdout.splitlines()[-1])
        warm = json.loads(self.raw_cli(*args).stdout.splitlines()[-1])
        self.assertEqual(cold["stats"]["source_parses"], 1)
        self.assertEqual(warm["stats"]["source_parses"], 0)
        self.assertEqual(warm["stats"]["source_cache_hits"], 1)
        self.assertEqual(warm["requests"], 0)

    def test_unlimited_ranking_spills_with_equivalent_results_and_cleanup(self):
        for i in range(48):
            self.write(
                f"src/f{i:03}.py",
                f"def retry_{i}():\n    STOP {'HIGH' if i > 40 else 'LOW'}\n",
            )
        scratch = self.root / "scratch"
        scratch.mkdir()
        self.env["TMPDIR"] = str(scratch)
        args = [*self.decision_args(), "--no-refine", "--max-files=0", "src"]

        def signature(result):
            rows = [json.loads(line) for line in result.stdout.splitlines()]
            identities = {
                r["file_id"]: r["data"]["path"]
                for r in rows
                if r["type"] == "begin" and "file_id" in r
            }
            return [
                (
                    r["data"].get("path", identities.get(r.get("file_id"))),
                    r["data"]["lines"],
                    r["probability"],
                    r["scope"],
                )
                for r in rows
                if r["type"] == "match"
            ], rows[-1]

        expected, _ = signature(self.raw_cli(*args, "--json", "--max-result-files=48"))
        for flag in ("--json", "--json-compact"):
            for jobs in (1, 4):
                result = self.raw_cli(
                    *args,
                    flag,
                    f"--threads={jobs}",
                    "--max-result-files=0",
                    "--max-pending-output=32768",
                )
                actual, summary = signature(result)
                self.assertEqual(actual, expected)
                self.assertTrue(summary["stats"]["complete"])
                self.assertEqual(summary["stats"]["files"], 48)
                self.assertEqual(list(scratch.iterdir()), [])
        limited = self.raw_cli(
            *args, "--json", "--threads=1", "--max-output-bytes=8192", code=2
        )
        self.assertGreater(len(limited.stdout), 0)
        self.assertLessEqual(len(limited.stdout), 8192)
        self.assertNotEqual(
            json.loads(limited.stdout.splitlines()[-1])["type"], "summary"
        )
        for line in limited.stdout.splitlines():
            json.loads(line)
        self.assertEqual(list(scratch.iterdir()), [])
        self.write("large.py", "STOP " + "x" * 20000 + "\n")
        prefix = self.raw_cli(
            *self.decision_args(),
            "--json",
            "--no-refine",
            "--threads=1",
            "--max-result-files=0",
            "--max-output-bytes=500",
            "large.py",
            code=2,
        )
        self.assertGreater(len(prefix.stdout), 0)
        self.assertLessEqual(len(prefix.stdout), 500)
        for line in prefix.stdout.splitlines():
            json.loads(line)
        self.assertEqual(list(scratch.iterdir()), [])
        # Inventory failure must also clean its private scratch and owned paths.
        self.raw_cli(
            *args, "--threads=1", "--max-files=1500", "--max-spill-bytes=1", code=2
        )
        self.assertEqual(list(scratch.iterdir()), [])
        # Exhausting scratch space preserves earlier complete results and stops discovery.
        result = self.raw_cli(
            *args, "--json", "--threads=1", "--max-spill-bytes=4096", code=2
        )
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertTrue(any(r["type"] == "match" for r in rows))
        self.assertTrue(any(r.get("message") == "SpillBudgetExceeded" for r in rows))
        self.assertFalse(rows[-1]["stats"]["complete"])
        self.assertEqual(list(scratch.iterdir()), [])

    def test_streamed_discovery_preserves_count_triggered_path_triage(self):
        paths = [f"STOP_{i}.py" for i in range(6)]
        for path in paths:
            self.write(path, "STOP()\n")
        for limit, expected in ((6, 0), (3, 6), (0, 0)):
            self.server.requests.clear()
            result = self.raw_cli(
                *self.decision_args(),
                "--json",
                "--no-cache",
                "--no-refine",
                "--threads=2",
                f"--max-files={limit}",
                "--max-result-files=2",
                *paths,
            )
            ids = [
                item["id"]
                for _, _, body in self.server.requests
                for item in body.get("inputs", [])
            ]
            self.assertEqual(
                sum(id.split("@")[0] == "file-path" for id in ids), expected
            )
            self.assertEqual(
                json.loads(result.stdout.splitlines()[-1])["stats"]["files"], 6
            )

    def test_top_k_output_budgets_preserve_complete_records_and_text_options(self):
        for i in range(6):
            self.write(f"f{i}.py", "before\nSTOP HIGH\ntail\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--unit=line",
            "--context-lines=0",
            "--threads=1",
            *[f"f{i}.py" for i in range(6)],
        ]
        for flags in (
            ["--heading", "-n", "-C1"],
            ["--no-heading", "--trim", "-b", "--color=always"],
        ):
            full = self.raw_cli(*args, *flags).stdout
            self.assertEqual(
                full, self.raw_cli(*args, *flags, "--max-result-files=6").stdout
            )
        for flag in ("--json", "--json-compact"):
            for limit in (2048, 4096):
                result = self.raw_cli(
                    *args,
                    flag,
                    "--max-result-files=5",
                    f"--max-output-bytes={limit}",
                    code=2,
                )
                self.assertGreater(
                    len(result.stdout),
                    0,
                    "completed records must survive budget exhaustion",
                )
                self.assertLessEqual(len(result.stdout), limit)
                rows = [json.loads(row) for row in result.stdout.splitlines()]
                self.assertNotEqual(
                    rows[-1]["type"],
                    "summary",
                    "a stopped output stream cannot claim completion",
                )
                self.assertIn(b"OutputBudgetExceeded", result.stderr)

    def test_top_k_owns_searched_bytes_and_indexed_provenance(self):
        original = "def retry():\n    STOP HIGH\n"
        path = self.write("local.py", original)
        self.server.after_decision = lambda: path.write_text(
            "changed after evaluation\n"
        )
        result = self.raw_cli(
            *self.decision_args(),
            "--json",
            "--no-refine",
            "--max-result-files=1",
            "local.py",
        )
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertTrue(any("STOP HIGH" in row.get("text", "") for row in rows))
        self.assertNotIn(b"changed after evaluation", result.stdout)
        self.server.after_decision = None
        docs = [self.indexed_doc(f"index{i}.py", original) for i in range(12)]
        config = self.table_config(docs, page_size=1)
        self.server.mode = "exploration"
        result = self.raw_cli(
            "ask",
            "retry",
            "--model=fixture",
            "--endpoint",
            self.decision_args()[-1],
            "--no-cache",
            "--no-refine",
            "--json-compact",
            "--max-result-files=2",
            "--table-config",
            config,
        )
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        sources = {
            row["file_id"]: row["source"] for row in rows if row["type"] == "begin"
        }
        files = [row for row in rows if row["type"] == "file"]
        self.assertEqual(len(files), 2)
        for row in files:
            self.assertEqual(sources[row["file_id"]]["revision"], "version-42")
            self.assertEqual(sources[row["file_id"]]["metadata"], {"provider": "s3"})
            self.assertTrue(any("STOP HIGH" in line["text"] for line in row["lines"]))
        self.assertTrue(rows[-1]["stats"]["complete"])

    def test_v9_bucket_migration_preserves_score_age(self):
        self.write("a.py", "STOP\nnoise\n")
        args = [
            *self.decision_args(),
            "--unit=line",
            "--threads=1",
            "--no-refine",
            "--cache-dir=scores",
            "a.py",
        ]
        expected = self.raw_cli(*args).stdout
        directory = self.root / "scores"
        stamps = []
        for path in list(directory.glob("batch-v10-*")):
            raw = path.read_bytes()
            record = read_batch(path)
            size, ways, buckets = (
                (256, 16, 4096)
                if "small" in path.name
                else (1024, 8, 2048)
                if "medium" in path.name
                else (4096, 8, 512)
            )
            for header, offset, start, count in record["_records"]:
                h = raw[header : header + 80]
                length = struct.unpack_from("<I", h, 64)[0]
                bucket = int.from_bytes(h[:2], "little") % buckets
                old = (
                    directory
                    / f"{path.name.rsplit('-', 1)[0].replace('v10', 'v9')}-{bucket:03x}.bin"
                )
                page = (
                    bytearray(old.read_bytes())
                    if old.exists()
                    else bytearray(size * ways)
                )
                way = next(
                    i for i in range(ways) if not any(page[i * 80 : (i + 1) * 80])
                )
                page[way * 80 : (way + 1) * 80] = h
                body_offset = ways * 80 + way * (size - 80)
                page[body_offset : body_offset + length] = raw[offset : offset + length]
                old.write_bytes(page)
                stamps.extend(record["written"][start : start + count])
            path.unlink()
        (directory / "scores-v2.bin").unlink()
        calls = len(self.server.requests)
        self.assertEqual(self.raw_cli(*args, "--cached-only").stdout, expected)
        self.assertEqual(len(self.server.requests), calls)
        self.assertFalse(
            list(directory.glob("batch-v10-*")), "cached-only must stay read-only"
        )
        self.assertEqual(self.raw_cli(*args, "--max-requests=1").stdout, expected)
        self.assertEqual(len(self.server.requests), calls)
        self.assertEqual(
            sorted(stamps),
            sorted(
                stamp
                for path in directory.glob("batch-v10-*")
                for stamp in read_batch(path)["written"]
            ),
        )

    def test_decision_batches_and_files_are_concurrent_and_ranked(self):
        self.server.delay = 0.05
        self.server.barrier = threading.Barrier(2)
        self.write("a", "STOP LOW\n")
        self.write("b", "STOP HIGH\n")
        r = self.raw_cli(
            *self.decision_args(),
            "--unit",
            "line",
            "--no-cache",
            "-j2",
            "--decision-batch-wait-ms=0",
            "a",
            "b",
        )
        self.assertGreaterEqual(self.server.peak, 2)
        self.assertTrue(r.stdout.startswith(b"b:"), r.stdout)
        self.server.peak = 0
        self.server.requests = []
        self.write("big", "STOP\n" * 8)
        self.raw_cli(
            *self.decision_args(),
            "--unit",
            "line",
            "--batch-size",
            "1",
            "--no-cache",
            "-j4",
            "big",
        )
        self.assertGreaterEqual(self.server.peak, 2)
        self.assertLessEqual(self.server.peak, 4)

    def test_completed_negative_refinement_does_not_restore_region(self):
        self.write(
            "negative.py", "def retry():\n    unrelated = 1\n    return unrelated\n"
        )
        for mode, extra in (
            ("reject_lines", []),
            ("accept_lines", ["-v"]),
            ("reject_line_policy", ["--only", "allowed"]),
        ):
            with self.subTest(mode=mode):
                self.server.mode = mode
                result = self.raw_cli(
                    *self.decision_args(),
                    "--no-cache",
                    "--refine",
                    "--json",
                    *extra,
                    "negative.py",
                    code=1,
                )
                self.assertFalse(
                    any(
                        json.loads(line)["type"] == "match"
                        for line in result.stdout.splitlines()
                    )
                )

    def test_default_request_budget_keeps_foreground_evidence(self):
        docs = [
            self.indexed_doc(f"f{i:04}.txt", "STOP retry\n" * 100) for i in range(501)
        ]
        outputs = []
        for prefetch in (False, True):
            self.server.requests.clear()
            self.server.index_requests.clear()
            config = self.table_config(docs, prefetch=prefetch)
            self.server.index_documents.sort(key=lambda doc: doc["_id"])
            result = self.raw_cli(
                *self.decision_args(),
                "--no-cache",
                "--no-refine",
                "--chunk-lines=2000",
                "--table-config",
                config,
                code=2,
                timeout=120,
            )
            self.assertEqual(len(self.server.requests), 500)
            self.assertEqual(len(self.server.index_requests), 500)
            self.assertEqual(len(result.stdout.splitlines()), 50000)
            outputs.append(result.stdout)
        self.assertEqual(*outputs)

    def test_types_include_hidden_files_and_keep_directory_and_ignore_rules(self):
        self.write("visible.py", "hit\n")
        self.write(".hidden.py", "hit\n")
        self.write(".hidden-dir/inside.py", "hit\n")
        self.write("ignored.py", "hit\n")
        self.write(".gitignore", "ignored.py\n")
        for threads in ("-j1", "-j4"):
            result = self.raw_cli("--files", "--type=py", threads, ".")
            self.assertEqual(
                set(result.stdout.splitlines()), {b"./visible.py", b"./.hidden.py"}
            )
            result = self.raw_cli("--type=py", threads, "hit", ".")
            self.assertEqual(
                set(result.stdout.splitlines()),
                {b"./visible.py:hit", b"./.hidden.py:hit"},
            )
            self.assertEqual(
                self.raw_cli("--files", "--type=all", threads, ".").stdout.count(
                    b".hidden.py"
                ),
                1,
            )
        config = self.table_config(
            [self.indexed_doc(".hidden.py"), self.indexed_doc(".hidden-dir/inside.py")]
        )
        result = self.raw_cli("--table-config", config, "--type=py", "STOP")
        self.assertIn(b".hidden.py", result.stdout)
        self.assertNotIn(b"inside.py", result.stdout)

    def test_decision_workers_and_connections_survive_batch_waves(self):
        self.server.delay = 0.003
        self.write("a", "STOP retry\n" * 64)
        result = self.raw_cli(
            *self.decision_args(),
            "--no-cache",
            "--unit=line",
            "--no-refine",
            "--batch-size=1",
            "-j4",
            "a",
        )
        self.assertEqual(len(result.stdout.splitlines()), 64)
        self.assertEqual(len(self.server.requests), 64)
        self.assertLessEqual(len(set(self.server.client_ports)), 4)
        self.assertGreaterEqual(self.server.peak, 2)

    def test_persistent_decision_workers_release_after_partial_budget_failure(self):
        self.write("a", "STOP retry\n" * 64)
        result = self.raw_cli(
            *self.decision_args(),
            "--no-cache",
            "--unit=line",
            "--no-refine",
            "--batch-size=1",
            "--max-requests=2",
            "-j4",
            "--json",
            "a",
            code=2,
        )
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(sum(row["type"] == "match" for row in rows), 2)
        self.assertEqual(len(self.server.requests), 2)
        self.assertFalse(rows[-1]["stats"]["complete"])

    def test_span_replay_preserves_json_color_and_zero_width_output(self):
        self.write("a", "ab aaaa\n\nlast ab")
        for pattern in ("a", "a*", "^|$", "a|ab", "[ab]+"):
            for flags in (
                ["--json"],
                ["--color=always"],
                ["-o", "--color=never"],
                ["-o", "--column", "--color=always"],
            ):
                with self.subTest(pattern=pattern, flags=flags):
                    result = self.raw_cli(*flags, pattern, "a")
                    if "--json" in flags:
                        records = [
                            json.loads(line) for line in result.stdout.splitlines()
                        ]
                        matches = [r for r in records if r["type"] == "match"]
                        self.assertTrue(matches)
                        self.assertTrue(all("source" in r for r in matches))
                    if shutil.which("rg") and "--json" not in flags:
                        expected = subprocess.run(
                            ["rg", *flags, pattern, "a"],
                            cwd=self.root,
                            capture_output=True,
                            check=False,
                        )
                        self.assertEqual(result.stdout, expected.stdout)
        # A bare final CR becomes an empty unterminated record under CRLF.
        # Suppressed terminal-empty spans must not inflate occurrence counters.
        self.write("bare-cr", b"\r")
        result = self.raw_cli("--json", "--crlf", "-F", "", "bare-cr")
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        end = next(row for row in rows if row["type"] == "end")
        self.assertEqual(end["data"]["stats"]["matches"], 0)
        # Binary submatches and finite budgets retain valid JSON framing.
        self.write("bytes", b"\xff\xff\n")
        result = self.raw_cli("--json", "--no-unicode", "-o", ".", "bytes")
        matches = [
            json.loads(line)
            for line in result.stdout.splitlines()
            if json.loads(line)["type"] == "match"
        ]
        self.assertEqual(
            matches[0]["data"]["submatches"][0]["match"], {"bytes": "/w=="}
        )
        self.write("dense", "k " * 262144 + "\n")
        result = self.raw_cli("--json", "--max-output-bytes=1000", "k", "dense", code=2)
        for line in result.stdout.splitlines():
            json.loads(line)

    def test_explicit_request_budget_prioritizes_decisions_over_prefetch(self):
        docs = [self.indexed_doc(f"f{i}.txt", "STOP retry\n" * 1000) for i in range(2)]
        outputs = []
        for prefetch in (False, True):
            self.server.requests.clear()
            self.server.index_requests.clear()
            config = self.table_config(docs, prefetch=prefetch)
            result = self.raw_cli(
                *self.decision_args(),
                "--no-cache",
                "--no-refine",
                "--chunk-lines=2000",
                "--max-requests=2",
                "--table-config",
                config,
                code=2,
            )
            self.assertEqual(len(self.server.requests), 1)
            self.assertEqual(len(self.server.index_requests), 1)
            self.assertEqual(len(result.stdout.splitlines()), 1000)
            outputs.append(result.stdout)
        self.assertEqual(*outputs)
        # An explicit default still expresses a budget and must keep ordering.
        self.server.mode = "prefetch"
        self.server.requests.clear()
        self.server.prefetch_seen = False
        self.server.index_next.clear()
        config = self.table_config(docs, prefetch=True)
        self.raw_cli(
            *self.decision_args(),
            "--no-cache",
            "--no-refine",
            "--max-requests=1000",
            "--table-config",
            config,
        )
        self.assertFalse(self.server.prefetch_seen)

    def test_batched_cache_validates_records_and_retains_partial_scores(self):
        self.write("a", "STOP retry\nnoise\n" * 16)
        args = [
            *self.decision_args(),
            "--unit=line",
            "--no-refine",
            "--cache-dir=scores",
            "a",
        ]
        first = self.raw_cli(*args)
        records = list((self.root / "scores").glob("batch-v10-*"))
        self.assertTrue(records)
        self.assertLess(len(records), 32)
        requests = len(self.server.requests)
        mtimes = [p.stat().st_mtime_ns for p in records]
        self.assertEqual(first.stdout, self.raw_cli(*args).stdout)
        self.assertEqual(len(self.server.requests), requests)
        self.assertEqual(mtimes, [p.stat().st_mtime_ns for p in records])
        # Sequential partial batches resolved entirely by scalar hits are
        # repaired too, so subsequent searches need no scalar fallback.
        for path in records:
            data = read_batch(path)
            data["scores"][0] = None
            write_batch(path, data)
        self.assertEqual(first.stdout, self.raw_cli(*args, "--threads=1").stdout)
        self.assertEqual(len(self.server.requests), requests)
        self.assertTrue(
            all(
                score is not None
                for path in records
                for score in read_batch(path)["scores"]
            )
        )
        # Missing entries are reevaluated; valid zero scores remain cache hits.
        for path in records:
            data = read_batch(path)
            data["scores"][0] = None
            write_batch(path, data)
        (self.root / "scores/scores-v2.bin").unlink(missing_ok=True)
        self.assertEqual(first.stdout, self.raw_cli(*args).stdout)
        self.assertGreater(len(self.server.requests), requests)
        requests = len(self.server.requests)
        # Malformed/version-mismatched records must never supply evidence.
        for path in records:
            path.write_text('{"version":6,"scores":[2]}')
        (self.root / "scores/scores-v2.bin").unlink(missing_ok=True)
        self.assertEqual(first.stdout, self.raw_cli(*args).stdout)
        self.assertGreater(len(self.server.requests), requests)
        self.assertFalse(list((self.root / "scores").glob("*.tmp")))

    def test_legacy_cache_migrates_to_atomic_batch_records(self):
        self.write("a", "STOP retry\nSTOP retry\n")
        args = [
            *self.decision_args(),
            "--unit=line",
            "--no-refine",
            "--cache-dir=scores",
            "a",
        ]
        expected = self.raw_cli(*args).stdout
        requests = list(self.server.requests)
        directory = self.root / "scores"
        for path in directory.iterdir():
            path.unlink()
        # Legacy scalar storage remains readable under the current transport-bound
        # transcript. The separate incomplete-subdivision test rejects v5 keys.
        legacy = []
        for _, _, body in requests:
            for item in body["inputs"]:
                digest = hashlib.sha256()
                parts = [
                    b"grepaf-decisions-v6",
                    self.decision_args()[-1].encode(),
                    b"fixture",
                    b"",
                    b"http",
                    b"antfly_batch",
                    b"",
                    b"",
                    b"find retry enforcement",
                    b"line",
                    b"direct",
                    hashlib.sha256(b"").digest(),
                    item["input"].encode(),
                ]
                for part in parts:
                    digest.update(len(part).to_bytes(8, "little"))
                    digest.update(part)
                for tag in (b"filters", b"only", b"not"):
                    digest.update(tag)
                path = directory / digest.hexdigest()
                path.write_text("0.9")
                legacy.append(path)
        self.server.requests.clear()
        self.assertEqual(expected, self.raw_cli(*args).stdout)
        self.assertEqual(len(self.server.requests), 0)
        self.assertTrue(list(directory.glob("batch-v10-*")))
        for path in set(legacy):
            path.unlink()
        self.assertEqual(expected, self.raw_cli(*args).stdout)
        self.assertEqual(len(self.server.requests), 0)
        self.env["GREPAF_TOKEN"] = "different-credential"
        self.raw_cli(*args)
        self.assertGreater(len(self.server.requests), 0)

    def test_dense_column_needs_only_first_span(self):
        self.write("dense", "  k " * 65536 + "\n")
        for io_mode in ("--mmap", "--no-mmap"):
            result = self.raw_cli(
                "--color=never", "-n", "--column", io_mode, "k", "dense"
            )
            self.assertEqual(result.stdout, b"1:3:" + ("  k " * 65536).encode() + b"\n")
            stats = self.raw_cli(
                "--color=never", "--column", "--stats", io_mode, "k", "dense"
            )
            self.assertIn(b"65536 matches", stats.stderr)
        self.write("a", "xx kk\nlast\n")
        self.assertEqual(
            self.raw_cli("--column", "-o", "k", "a").stdout, b"1:4:k\n1:5:k\n"
        )
        self.assertEqual(
            self.raw_cli("--column", "-r", "X", "k", "a").stdout, b"1:4:xx XX\n"
        )

    def test_indexed_prefetch_overlaps_decisions_and_preserves_output(self):
        docs = [self.indexed_doc(f"f{i}.txt", "STOP retry\n") for i in range(3)]
        config = self.table_config(docs, prefetch=True)
        self.server.mode = "prefetch"
        parallel = self.raw_cli(
            *self.decision_args(),
            "--no-cache",
            "--max-requests=unlimited",
            "--table-config",
            config,
        )
        self.assertTrue(self.server.prefetch_seen)
        self.server.mode = "ok"
        config = self.table_config(docs, prefetch=False)
        sequential = self.raw_cli(
            *self.decision_args(), "--no-cache", "--table-config", config
        )
        self.assertEqual(parallel.stdout, sequential.stdout)

    def test_indexed_prefetch_cancels_blocked_request_on_output_limit(self):
        config = self.table_config([self.indexed_doc(f"f{i}.txt") for i in range(3)])
        self.server.mode = "prefetch"
        self.server.index_mode = "blocked-prefetch"
        start = time.monotonic()
        try:
            self.raw_cli(
                *self.decision_args(),
                "--no-cache",
                "--max-requests=unlimited",
                "--table-config",
                config,
                "--max-output-bytes=1",
                "--timeout-ms=10000",
                code=2,
            )
            self.assertTrue(self.server.index_next.is_set())
            self.assertLess(time.monotonic() - start, 3)
        finally:
            self.server.index_release.set()

    def test_indexed_quiet_does_not_prefetch(self):
        config = self.table_config([self.indexed_doc(f"f{i}.txt") for i in range(3)])
        self.raw_cli("--table-config", config, "-q", "STOP")
        self.assertEqual(len(self.server.index_requests), 1)

    def test_unranked_file_workers_share_microbatches_and_stream_equivalent_evidence(
        self,
    ):
        for i in range(64):
            self.write(f"src/f{i:03}.txt", "STOP HIGH\n" if i % 2 else "STOP LOW\n")
        self.server.delay = 0.01
        args = [
            *self.decision_args(),
            "--json",
            "--no-rank",
            "--no-cache",
            "--no-refine",
            "--threads=8",
            "--decision-concurrency=2",
            "--max-files=0",
            "--max-requests=unlimited",
            "src",
        ]
        signatures = []
        counts = []
        for wait in (0, 20):
            self.server.requests.clear()
            result = self.raw_cli(*args, f"--decision-batch-wait-ms={wait}")
            rows = [json.loads(row) for row in result.stdout.splitlines()]
            signatures.append(
                sorted(
                    json.dumps(
                        {
                            k: row.get(k)
                            for k in ("data", "probability", "scope", "line_number")
                        },
                        sort_keys=True,
                    )
                    for row in rows
                    if row["type"] == "match"
                )
            )
            counts.append(len(self.server.requests))
            self.assertEqual(rows[-1]["requests"], counts[-1])
            self.assertEqual(rows[-1]["request_inputs"], 64)
            self.assertEqual(
                sum(len(body["inputs"]) for _, _, body in self.server.requests), 64
            )
            self.assertTrue(rows[-1]["stats"]["complete"])
        self.assertEqual(signatures[0], signatures[1])
        self.assertLess(counts[1], counts[0])

    def test_default_budget_and_file_previews_share_batches(self):
        for i in range(32):
            self.write(f"src/f{i:03}.py", "def retry():\n    STOP()\n")
        self.server.mode = "exploration"
        self.server.delay = 0.01
        args = [
            "ask",
            "retry",
            "--model=fixture",
            f"--endpoint=http://127.0.0.1:{self.server.server_port}/decisions",
            "--json",
            "--no-cache",
            "--no-refine",
            "--max-files=0",
            "--threads=8",
            "--decision-concurrency=2",
            "src",
        ]
        signatures = []
        counts = []
        for wait in (0, 30):
            self.server.requests.clear()
            result = self.raw_cli(*args, f"--decision-batch-wait-ms={wait}")
            rows = [json.loads(line) for line in result.stdout.splitlines()]
            signatures.append(
                sorted(
                    (
                        json.dumps(row["data"]["path"], sort_keys=True),
                        row["line_number"],
                        row["probability"],
                    )
                    for row in rows
                    if row["type"] == "match"
                )
            )
            counts.append(len(self.server.requests))
            self.assertTrue(rows[-1]["stats"]["complete"])
            self.assertEqual(rows[-1]["requests"], counts[-1])
        self.assertEqual(signatures[0], signatures[1])
        self.assertLess(counts[1], counts[0])
        self.assertTrue(
            any(
                len(body["inputs"]) > 1
                and all(
                    item["id"].startswith("file-preview") for item in body["inputs"]
                )
                for _, _, body in self.server.requests
            )
        )

    def test_merged_single_request_budget_and_retry_accounting(self):
        for i in range(8):
            self.write(f"src/f{i}.txt", "STOP\n")
        args = [
            *self.decision_args(),
            "--json",
            "--no-cache",
            "--no-refine",
            "--no-rank",
            "--threads=8",
            "--max-files=0",
            "--batch-size=8",
            "--decision-batch-wait-ms=200",
            "--max-requests=1",
            "src",
        ]
        result = self.raw_cli(*args)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(len(self.server.requests), 1)
        self.assertEqual(rows[-1]["request_inputs"], 8)
        self.assertEqual(rows[-1]["stats"]["matches"], 8)
        self.assertTrue(rows[-1]["stats"]["complete"])
        self.server.requests.clear()
        self.server.mode = "transient"
        result = self.raw_cli(*args, "--retries=2", code=2)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(len(self.server.requests), 1)
        self.assertEqual(rows[-1]["requests"], 1)
        self.assertFalse(rows[-1]["stats"]["complete"])

    @contextmanager
    def workspace(self, *args, descriptor_limit=None):
        command = [BINARY, "workspace", "serve", *args]
        if descriptor_limit is not None:
            # A fresh interpreter avoids unsafe preexec_fn after HTTP threads.
            command = [
                sys.executable,
                "-c",
                "import os, resource, sys; limit=int(sys.argv[1]); hard=resource.getrlimit(resource.RLIMIT_NOFILE)[1]; resource.setrlimit(resource.RLIMIT_NOFILE, (limit, hard)); os.execv(sys.argv[2], sys.argv[2:])",
                str(descriptor_limit),
                *command,
            ]
        proc = subprocess.Popen(
            command,
            cwd=self.root,
            env=self.env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )

        def read():
            if not select.select([proc.stdout], [], [], 15)[0]:
                self.fail("workspace response timed out")
            line = proc.stdout.readline()
            if not line:
                self.fail(proc.stderr.read().decode(errors="replace"))
            return json.loads(line)

        def request(op, **fields):
            proc.stdin.write(
                json.dumps({"version": 1, "id": 1, "op": op, **fields}).encode() + b"\n"
            )
            rows = []
            begun = False
            while True:
                row = read()
                rows.append(row)
                begun = begun or row["type"] == "workspace_begin"
                if row["type"] == "workspace_error" and begun:
                    continue
                if row["type"] in (
                    "workspace_end",
                    "workspace_not_modified",
                    "workspace_error",
                    "workspace_ready",
                    "workspace_invalidated",
                    "workspace_closed",
                    "workspace_trimmed",
                    "query_registered",
                    "query_forgotten",
                ):
                    return rows

        try:
            ready = read()
            self.assertEqual(ready["type"], "workspace_ready")
            yield ready, request
        finally:
            proc.stdin.close()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            proc.stdout.close()
            stderr = proc.stderr.read()
            proc.stderr.close()
            self.assertNotIn(b"leaked", stderr)
            self.assertNotIn(b"panic", stderr)

    def test_workspace_registered_index_cannot_adopt_unapplied_cached_revision(self):
        a = self.write("src/a.txt", "STOP HIGH original\n")
        b = self.write("src/b.txt", "STOP LOW original\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--max-result-files=2",
            "--max-requests=unlimited",
            "--threads=1",
            "--json-compact",
        ]

        def matches(rows):
            return [r["data"]["lines"]["text"] for r in rows if r["type"] == "match"]

        with self.workspace("src") as (ready, request):
            handle = request("register", args=args)[0]["query_handle"]
            request("search", revision=ready["revision"], query_handle=handle)
            a.write_text("STOP HIGH updated\n")
            ready = request("refresh")[0]
            ordinary = request("search", revision=ready["revision"], args=args)
            registered = request(
                "search", revision=ready["revision"], query_handle=handle
            )
            self.assertEqual(matches(registered), matches(ordinary))
            b.write_text("STOP LOW updated\n")
            ready = request("refresh")[0]
            registered = request(
                "search", revision=ready["revision"], query_handle=handle
            )
            self.assertEqual(
                matches(registered), ["STOP HIGH updated\n", "STOP LOW updated\n"]
            )
            summary = next(r for r in registered if r["type"] == "summary")
            self.assertTrue(summary["stats"]["complete"])
            self.assertEqual(summary["stats"]["matches"], len(matches(registered)))

    def test_workspace_rebinds_missing_ignore_ancestors(self):
        self.write("src/a.txt", "initial\n")
        (self.root / "config").mkdir()
        with self.workspace("--workspace-watch", "src") as (_, request):
            can_reuse = request("refresh")[0]["discovery_reused"]
        for parent in ("config/sub", "missing"):
            rule = f"{parent}/rules"
            with (
                self.subTest(rule=rule),
                self.workspace("--workspace-watch", "--ignore-file", rule, "src") as (
                    ready,
                    request,
                ),
            ):
                self.assertEqual(ready["files"], 1)
                if can_reuse:
                    self.assertTrue(request("refresh")[0]["discovery_reused"])
                (self.root / parent).mkdir()
                self.assertEqual(request("refresh")[0]["files"], 1)
                self.write(rule, "*.txt\n")
                changed = request("refresh")[0]
                self.assertEqual(changed["files"], 0)
                self.assertEqual(
                    changed["revision"],
                    request("refresh", force_rescan=True)[0]["revision"],
                )

    @unittest.skipUnless(os.name == "posix", "POSIX symlink path resolution")
    def test_workspace_missing_ignore_inputs_follow_physical_paths(self):
        self.write("src/a.txt", "initial\n")
        (self.root / "external/child").mkdir(parents=True)
        (self.root / "link").symlink_to("external/child")
        (self.root / "dangling").symlink_to("external/rules")
        for rule in ["link/../rules", "dangling"]:
            with (
                self.subTest(rule=rule),
                self.workspace("--workspace-watch", "--ignore-file", rule, "src") as (
                    ready,
                    request,
                ),
            ):
                self.assertEqual(ready["files"], 1)
                rules = self.write("external/rules", "*.txt\n")
                changed = request("refresh")[0]
                self.assertEqual(changed["files"], 0)
                self.assertEqual(
                    changed["revision"],
                    request("refresh", force_rescan=True)[0]["revision"],
                )
                rules.unlink()

    @unittest.skipUnless(os.name == "posix", "POSIX symlink path resolution")
    def test_workspace_revalidates_indirect_ignore_parent_replacements(self):
        self.write("src/a.txt", "initial\n")
        for mode in ["moved", "redirected", "existing"]:
            with self.subTest(mode=mode):
                root = self.root / mode
                (root / "aliases").mkdir(parents=True)
                original = root / "data/deep/child"
                original.mkdir(parents=True)
                if mode == "existing":
                    (original / "rules").write_text("*.md\n")
                current = root / "aliases/current"
                current.symlink_to(original)
                (self.root / f"link-{mode}").symlink_to(current)
                with self.workspace(
                    "--workspace-watch", "--ignore-file", f"link-{mode}/rules", "src"
                ) as (ready, request):
                    self.assertEqual(ready["files"], 1)
                    self.assertEqual(request("refresh")[0]["files"], 1)
                    if mode == "moved":
                        original.parent.rename(root / "data/retired")
                        original.mkdir(parents=True)
                        (original / "rules").write_text("*.txt\n")
                    else:
                        other = root / "other"
                        other.mkdir()
                        (other / "rules").write_text("*.txt\n")
                        current.unlink()
                        current.symlink_to(other)
                    changed = request("refresh")[0]
                    self.assertEqual(changed["files"], 0)
                    self.assertEqual(
                        changed["revision"],
                        request("refresh", force_rescan=True)[0]["revision"],
                    )

    def test_workspace_dirty_refresh_visits_only_changed_entries_and_matches_rescan(
        self,
    ):
        paths = [self.write(f"src/f{i:03}.txt", "original\n") for i in range(96)]
        with self.workspace("--workspace-watch", "src") as (ready, request):
            stable = request("refresh")[0]
            if not stable["discovery_reused"]:
                self.skipTest("kernel witness coverage unavailable")
            self.assertEqual(stable["refresh_entries_visited"], 0)
            for iteration in range(4):
                paths[17].write_text(f"updated {iteration}\n")
                ready = request("refresh")[0]
                self.assertEqual(ready["sources_opened"], 1)
                self.assertEqual(ready["refresh_entries_visited"], 1, ready)
                self.assertTrue(ready["discovery_reused"])
                revision = ready["revision"]
                forced = request("refresh", force_rescan=True)[0]
                self.assertEqual(forced["revision"], revision)
                self.assertEqual(forced["refresh_entries_visited"], len(paths))
            self.write("src/new.txt", "membership change\n")
            changed = request("refresh")[0]
            self.assertEqual(changed["files"], len(paths) + 1)
            # Membership staging can lose its witness cut to a delayed or
            # coalesced directory event. A conservative full discovery is then
            # correct; content-only work bounds above still require one entry.
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(changed["revision"], forced["revision"])
            self.assertEqual(changed["files"], forced["files"])

    def test_workspace_watched_refresh_scales_and_mutates_every_file(self):
        count = 4352 if sys.platform.startswith("linux") else 512
        paths = [self.write(f"src/f{i:04}.txt", "original\n") for i in range(count)]
        with self.workspace("--workspace-watch", "src") as (ready, request):
            if sys.platform not in ("darwin", "linux"):
                self.skipTest("native directory events require macOS or Linux")
            self.assertFalse(ready["watch_fallback"], ready)
            stable = request("refresh")[0]
            self.assertEqual(stable["sources_opened"], 0, stable)
            self.assertEqual(stable["refresh_entries_visited"], 0, stable)
            revision = stable["revision"]
            targets = paths if sys.platform == "darwin" else paths[::17]
            for i, target in enumerate(targets):
                target.write_text(f"file changed {i}\n")
                changed = request("refresh")[0]
                self.assertNotEqual(changed["revision"], revision, changed)
                self.assertEqual(changed["sources_opened"], 1, changed)
                self.assertEqual(changed["refresh_entries_visited"], 1, changed)
                revision = changed["revision"]
            replacement = self.write("src/.history-save", "after edit history\n")
            os.replace(replacement, paths[17])
            saved = request("refresh")[0]
            self.assertEqual(saved["sources_opened"], 1, saved)
            revision = saved["revision"]
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(forced["revision"], revision)

    @unittest.skipUnless(sys.platform == "darwin", "kqueue admission is macOS specific")
    def test_workspace_witness_limit_uses_explicit_conservative_source_reads(self):
        import resource

        descriptor_limit = 8192
        hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
        if hard != resource.RLIM_INFINITY and hard < descriptor_limit:
            self.skipTest(
                "witness admission requires an inherited limit of at least 8192"
            )
        # Admit more sources than the 4096-witness budget without requesting
        # a hard-limit change; 8192 provides sufficient descriptor headroom.
        paths = [self.write(f"src/f{i:04}.txt", "before\n") for i in range(4352)]
        with self.workspace(
            "--workspace-watch", "src", descriptor_limit=descriptor_limit
        ) as (
            ready,
            request,
        ):
            self.assertTrue(ready["watch_fallback"], ready)
            for i, path in enumerate(paths):
                path.write_text(f"updated {i}\n")
            changed = request("refresh")[0]
            self.assertTrue(changed["watch_fallback"], changed)
            self.assertNotEqual(changed["revision"], ready["revision"])
            stable = request("refresh")[0]
            self.assertTrue(stable["watch_fallback"], stable)
            self.assertGreater(stable["source_bytes_read"], 0, stable)
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(forced["revision"], changed["revision"])

    def test_workspace_atomic_save_updates_one_entry_with_directory_events(self):
        paths = [self.write(f"src/f{i:03}.txt", "original\n") for i in range(64)]
        with self.workspace("--workspace-watch", "src") as (ready, request):
            if sys.platform not in ("darwin", "linux"):
                self.skipTest("native directory events require macOS or Linux")
            self.assertFalse(ready["watch_fallback"], ready)
            replacement = self.write("src/.save-temp", "atomic replacement\n")
            os.replace(replacement, paths[17])
            changed = request("refresh")[0]
            self.assertEqual(changed["sources_opened"], 1, changed)
            self.assertEqual(changed["refresh_entries_visited"], 1, changed)
            self.assertTrue(changed["discovery_reused"], changed)
            self.assertEqual(request("refresh")[0]["sources_opened"], 0)
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(forced["revision"], changed["revision"])

    def test_workspace_prepares_sources_only_for_decision_queries(self):
        self.write("src/a.py", "def retry():\n" + "    STOP()\n" * 32)
        with self.workspace("src") as (ready, request):
            self.assertEqual(ready["preparations_built"], 0)
            lexical = request("search", revision=ready["revision"], args=["STOP"])
            self.assertEqual(lexical[-1]["exit_code"], 0)
            self.assertEqual(request("refresh")[0]["preparations_reused"], 0)
            args = [*self.decision_args(), "--no-refine", "--no-rank", "--threads=1"]
            cold = request("search", revision=ready["revision"], args=args)
            self.assertEqual(
                next(r for r in cold if r["type"] == "summary")["stats"][
                    "source_parses"
                ],
                1,
            )
            warm = request("search", revision=ready["revision"], args=args)
            self.assertEqual(
                next(r for r in warm if r["type"] == "summary")["stats"][
                    "source_parses"
                ],
                0,
            )
            self.assertEqual(request("refresh")[0]["preparations_reused"], 1)

    def test_workspace_registered_queries_bind_options_and_compact_delivery(self):
        self.write("src/a.txt", "STOP HIGH\n")
        args = [*self.decision_args(), "--no-refine", "--max-result-files=1"]
        with self.workspace("src") as (ready, request):
            registered = request("register", args=args)[0]
            self.assertEqual(registered["type"], "query_registered", registered)
            self.assertEqual(registered["result_schema_version"], 2)
            handle = registered["query_handle"]
            rows = request("search", revision=ready["revision"], query_handle=handle)
            self.assertEqual(rows[-1]["exit_code"], 0, rows)
            self.assertTrue(any(r["type"] == "match" and "file_id" in r for r in rows))
            token = next(r["result_token"] for r in rows if r["type"] == "result_token")
            warm = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
            )
            self.assertTrue(any(r["type"] == "workspace_unchanged" for r in warm), warm)
            self.assertEqual(
                next(r for r in warm if r["type"] == "summary")["requests"], 0
            )
            self.assertEqual(
                request(
                    "search",
                    revision=ready["revision"],
                    query_handle=handle,
                    args=["--only=other"],
                )[0]["message"],
                "InvalidQueryHandleOperation",
            )
            self.assertEqual(
                request("register", args=["-P", "("])[0]["type"], "workspace_error"
            )
            self.assertEqual(
                request("search", revision=ready["revision"], query_handle=handle)[-1][
                    "exit_code"
                ],
                0,
            )
            self.assertEqual(
                request("forget", query_handle=handle)[0]["type"], "query_forgotten"
            )
            self.assertEqual(
                request("search", revision=ready["revision"], query_handle=handle)[0][
                    "message"
                ],
                "UnknownQueryHandle",
            )

    def test_workspace_registered_incremental_ranking_and_delta_promote_losers(self):
        winner = self.write("src/a.txt", "STOP HIGH\n")
        self.write("src/b.txt", "STOP LOW\n")
        noise = self.write("src/c.txt", "nothing relevant\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--max-result-files=1",
            "--max-requests=unlimited",
            "--threads=2",
        ]
        with self.workspace("src") as (ready, request):
            handle = request("register", args=args)[0]["query_handle"]

            def run(token=None):
                extra = {"delta": True, "if_result_token": token} if token else {}
                rows = request(
                    "search", revision=ready["revision"], query_handle=handle, **extra
                )
                self.assertEqual(rows[-1]["exit_code"], 0, rows)
                return rows

            initial = run()
            token = next(
                r["result_token"] for r in initial if r["type"] == "result_token"
            )
            winner.unlink()
            ready = request("refresh")[0]
            promoted = run(token)
            delta = next(r for r in promoted if r["type"] == "workspace_delta")
            self.assertEqual(delta["order"], ["src/b.txt"])
            self.assertEqual(delta["removed"], ["src/a.txt"])
            self.assertEqual(
                next(r for r in promoted if r["type"] == "begin")["data"]["path"][
                    "text"
                ],
                "src/b.txt",
            )
            summary = next(r for r in promoted if r["type"] == "summary")
            self.assertEqual(summary["requests"], 0)
            self.assertEqual(summary["stats"]["incremental_cache_hits"], 1)
            self.assertEqual(summary["stats"]["incremental_files_evaluated"], 0)
            token = next(
                r["result_token"] for r in promoted if r["type"] == "result_token"
            )
            noise.write_text("new irrelevant text\n")
            ready = request("refresh")[0]
            changed = run(token)
            self.assertTrue(
                any(r["type"] == "workspace_delta" for r in changed), changed
            )
            self.assertFalse(
                any(r["type"] in ("begin", "match", "file") for r in changed), changed
            )
            self.assertEqual(
                next(r for r in changed if r["type"] == "summary")["stats"][
                    "incremental_files_evaluated"
                ],
                1,
            )
            # A missing baseline always produces an ordinary complete response.
            full = run("0" * 64)
            self.assertTrue(any(r["type"] == "match" for r in full), full)
            self.assertFalse(any(r["type"] == "workspace_delta" for r in full))
            # An empty result is a successful complete delta with grep exit 1.
            token = next(r["result_token"] for r in full if r["type"] == "result_token")
            (self.root / "src/b.txt").unlink()
            ready = request("refresh")[0]
            empty = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
                delta=True,
            )
            self.assertEqual(empty[-1]["exit_code"], 1, empty)
            self.assertEqual(
                next(r for r in empty if r["type"] == "workspace_delta")["order"], []
            )
            self.assertTrue(
                next(r for r in empty if r["type"] == "summary")["stats"]["complete"]
            )

    def test_workspace_registered_handles_expire_on_trim_and_lru_eviction(self):
        self.write("a.txt", "STOP\n")
        with self.workspace("a.txt") as (ready, request):
            handles = [
                request("register", args=["STOP", "--json"])[0]["query_handle"]
                for _ in range(9)
            ]
            self.assertEqual(
                request("search", revision=ready["revision"], query_handle=handles[0])[
                    0
                ]["message"],
                "UnknownQueryHandle",
            )
            self.assertEqual(
                request("search", revision=ready["revision"], query_handle=handles[-1])[
                    -1
                ]["exit_code"],
                0,
            )
            request("trim")
            self.assertEqual(
                request("search", revision=ready["revision"], query_handle=handles[-1])[
                    0
                ]["message"],
                "UnknownQueryHandle",
            )

    def test_workspace_journal_tracks_configuration_and_avoids_unchanged_opens(self):
        self.write("src/a.txt", "STOP HIGH\n")
        other = self.write("src/b.txt", "STOP LOW\n")
        config = self.write(
            "global.gitconfig",
            "[core]\n excludesFile = " + str(self.root / "exclude") + "\n",
        )
        self.write("exclude", "\n")
        self.env["GIT_CONFIG_GLOBAL"] = str(config)
        self.write("src/.git/HEAD", "ref: refs/heads/main\n")
        with self.workspace("--workspace-watch", "src") as (ready, request):
            request("refresh")
            stable = request("refresh")[0]
            if not stable["discovery_reused"]:
                self.skipTest(
                    "kernel discovery coverage unavailable; conservative fallback is active"
                )
            self.assertEqual(stable["sources_opened"], 0)
            other.write_text("STOP new contents\n")
            changed = request("refresh")[0]
            self.assertEqual(changed["sources_opened"], 1, changed)
            self.assertTrue(changed["discovery_reused"])
            self.write("exclude", "b.txt\n")
            filtered = request("refresh")[0]
            self.assertEqual(filtered["files"], 1, filtered)
            self.assertFalse(filtered["discovery_reused"])
            self.write("src/new.txt", "new member\n")
            self.assertEqual(request("refresh")[0]["files"], 2)
            forced = request("refresh", force_rescan=True)[0]
            self.assertFalse(forced["discovery_reused"])
            self.assertEqual(forced["sources_opened"], 2)

    def test_workspace_registered_expiry_and_output_failure_never_acknowledge_stale_results(
        self,
    ):
        self.write("src/a.txt", "STOP HIGH\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--max-result-files=1",
            "--cache-ttl=1",
        ]
        with self.workspace("src") as (ready, request):
            handle = request("register", args=args)[0]["query_handle"]
            first = request("search", revision=ready["revision"], query_handle=handle)
            token = next(
                r["result_token"] for r in first if r["type"] == "result_token"
            )
            time.sleep(1.1)
            expired = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
            )
            self.assertEqual(expired[-1]["exit_code"], 0, expired)
            self.assertFalse(any(r["type"] == "workspace_unchanged" for r in expired))
            self.assertGreater(
                next(r for r in expired if r["type"] == "summary")["requests"], 0
            )
            limited = request("register", args=[*args, "--max-output-bytes=300"])[0][
                "query_handle"
            ]
            partial = request(
                "search", revision=ready["revision"], query_handle=limited
            )
            self.assertEqual(partial[-1]["exit_code"], 2, partial)
            self.assertFalse(
                any(
                    r["type"] in ("workspace_unchanged", "result_token")
                    for r in partial
                )
            )

    def test_workspace_membership_updates_match_forced_rebuilds(self):
        for i in range(32):
            self.write(f"src/dir-{i}/a.txt", "needle original\n")
        with self.workspace("--workspace-watch", "src") as (ready, request):
            fast_paths = 0
            for i in range(6):
                self.write(f"src/dir-{i}/added.txt", "needle added\n")
                self.write(f"src/dir-{31 - i}/a.txt", f"needle changed {i}\n")
                if i:
                    (self.root / f"src/dir-{i - 1}/added.txt").rename(
                        self.root / f"src/dir-{i - 1}/renamed.txt"
                    )
                changed = request("refresh")[0]
                # A delayed event from the preceding forced capture can
                # reject one certificate. Its conservative rebuild must still
                # agree exactly; require bounded work whenever reuse succeeds
                # and prove that the healthy incremental path is exercised.
                if changed["discovery_reused"]:
                    fast_paths += 1
                    self.assertLessEqual(changed["refresh_entries_visited"], 8, changed)
                rows = request(
                    "search",
                    revision=changed["revision"],
                    args=["--threads=1", "needle"],
                )
                forced = request("refresh", force_rescan=True)[0]
                self.assertEqual(changed["revision"], forced["revision"])
                rebuilt = request(
                    "search",
                    revision=forced["revision"],
                    args=["--threads=1", "needle"],
                )

                def matches(values):
                    return [
                        (r["data"]["path"], r["data"]["lines"])
                        for r in values
                        if r["type"] == "match"
                    ]

                self.assertEqual(matches(rows), matches(rebuilt))

            self.assertGreater(fast_paths, 0, changed)

    def test_workspace_membership_rename_burst_matches_rebuild(self):
        for i in range(32):
            self.write(f"src/dir-{i}/a.txt", f"hit {i}\n")
        with self.workspace("--workspace-watch", "src") as (ready, request):
            for i in range(32):
                (self.root / f"src/dir-{i}/a.txt").rename(
                    self.root / f"src/dir-{i}/b.txt"
                )
            changed = request("refresh")[0]
            self.assertTrue(changed["discovery_reused"], changed)
            self.assertEqual(changed["files"], 32)
            self.assertLessEqual(changed["refresh_entries_visited"], 64, changed)
            if sys.platform.startswith("linux"):
                self.assertEqual(changed["namespace_directories_scanned"], 0, changed)
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(changed["revision"], forced["revision"])

    def test_workspace_membership_handles_empty_and_trailing_slash_roots(self):
        path = self.write("src/a.txt", "hit\n")
        with self.workspace("--workspace-watch", "src/") as (ready, request):
            path.unlink()
            empty = request("refresh")[0]
            self.assertEqual(empty["files"], 0, empty)
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(empty["revision"], forced["revision"])
            # A delayed event from the forced empty capture can conservatively
            # reject the first namespace certificate. Verify every result, then
            # require a healthy changed-membership fast path within a bounded
            # number of fresh additions, rather than requiring kernel timing.
            for attempt in range(5):
                self.write(f"src/b{attempt}.txt", "hit\n")
                changed = request("refresh")[0]
                self.assertEqual(changed["files"], attempt + 1, changed)
                forced = request("refresh", force_rescan=True)[0]
                self.assertEqual(changed["revision"], forced["revision"])
                if changed["discovery_reused"]:
                    break
                time.sleep(0.01)
            self.assertTrue(changed["discovery_reused"], changed)

    def test_workspace_new_excluded_file_is_watched_for_size_eligibility(self):
        self.write("src/a.txt", "hit\n")
        with self.workspace("--workspace-watch", "--max-filesize=4", "src") as (
            ready,
            request,
        ):
            excluded = self.write("src/new.txt", "initially too large\n")
            first = request("refresh")[0]
            self.assertEqual(first["files"], 1)
            excluded.write_text("hit\n")
            changed = request("refresh")[0]
            self.assertEqual(changed["files"], 2, changed)
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(changed["revision"], forced["revision"])

    def test_workspace_membership_preserves_ignore_depth_and_symlink_policies(self):
        self.write("src/.ignore", "ignored*\n")
        self.write("src/sub/a.txt", "hit\n")
        self.write("src/sub/deep/outside.txt", "hit\n")
        with self.workspace(
            "--workspace-watch", "--no-ignore-parent", "--max-depth=2", "src"
        ) as (ready, request):
            self.write("src/sub/ignored-new.txt", "hit\n")
            self.write("src/sub/allowed.txt", "hit\n")
            (self.root / "src/sub/link.txt").symlink_to(self.root / "src/sub/a.txt")
            # Symlink topology requires conservative rediscovery on macOS;
            # Linux's named queue must preserve no-follow eligibility as well.
            changed = request("refresh")[0]
            self.assertEqual(changed["files"], 2, changed)
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(changed["revision"], forced["revision"])
            self.write("src/sub/another.txt", "hit\n")
            changed = request("refresh")[0]
            self.assertTrue(changed["discovery_reused"], changed)
            self.assertEqual(changed["files"], 3)
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(changed["revision"], forced["revision"])

    def test_workspace_journal_detects_symlink_target_ancestor_replacement(self):
        external = self.write("external/deep/a.txt", "old target\n")
        link = self.root / "link.txt"
        link.symlink_to(external)
        with self.workspace("--workspace-watch", "link.txt") as (ready, request):
            request("refresh")
            os.rename(self.root / "external", self.root / "retired")
            self.write("external/deep/a.txt", "new target\n")
            changed = request("refresh")[0]
            rows = request("search", revision=changed["revision"], args=["new target"])
            self.assertEqual(rows[-1]["exit_code"], 0, rows)
            self.assertEqual(
                next(r for r in rows if r["type"] == "match")["data"]["lines"]["text"],
                "new target\n",
            )

    def test_workspace_registered_transcoded_files_use_complete_fallback(self):
        a = self.write("src/a.txt", "STOP HIGH\n".encode("utf-16"))
        args = [
            *self.decision_args(),
            "--no-refine",
            "--max-result-files=1",
            "--max-requests=unlimited",
        ]
        with self.workspace("src") as (ready, request):
            handle = request("register", args=args)[0]["query_handle"]
            first = request("search", revision=ready["revision"], query_handle=handle)
            self.assertEqual(first[-1]["exit_code"], 0, first)
            a.write_bytes("STOP HIGH changed\n".encode("utf-16"))
            ready = request("refresh")[0]
            changed = request("search", revision=ready["revision"], query_handle=handle)
            self.assertEqual(changed[-1]["exit_code"], 0, changed)
            self.assertTrue(any(r["type"] == "match" for r in changed), changed)
            self.assertEqual(
                next(r for r in changed if r["type"] == "summary")["stats"][
                    "incremental_cache_hits"
                ],
                0,
            )

    def test_workspace_explicit_invalidation_forces_journal_recertification(self):
        self.write("src/a.txt", "first\n")
        self.write("src/b.txt", "second\n")
        with self.workspace("--workspace-watch", "src") as (ready, request):
            request("refresh")
            request("invalidate")
            recaptured = request("refresh")[0]
            self.assertEqual(recaptured["source_bytes_read"], ready["bytes"])
            self.assertEqual(recaptured["sources_opened"], 2)
            self.assertFalse(recaptured["discovery_reused"])

    def test_workspace_pins_bytes_and_invalidates_before_transactional_refresh(self):
        path = self.write("src/a.txt", "STOP old\n")
        with self.workspace("src") as (ready, request):
            revision = ready["revision"]
            path.write_text("new content\n")
            rows = request("search", revision=revision, args=["STOP"])
            self.assertEqual(rows[-1]["exit_code"], 0)
            match = next(row for row in rows if row["type"] == "match")
            self.assertEqual(match["source"]["snapshot"], revision)
            self.assertEqual(match["source"]["freshness"], "snapshot")
            self.assertEqual(
                request("search", revision="wrong", args=["STOP"])[0]["message"],
                "WorkspaceRevisionMismatch",
            )
            request("invalidate")
            self.assertEqual(
                request("search", revision=revision, args=["STOP"])[0]["message"],
                "WorkspaceInvalidated",
            )
            next_ready = request("refresh")[0]
            self.assertNotEqual(next_ready["revision"], revision)
            self.assertEqual(
                request("search", revision=next_ready["revision"], args=["STOP"])[-1][
                    "exit_code"
                ],
                1,
            )
            shutil.rmtree(self.root / "src")
            self.assertEqual(
                request("search", revision=next_ready["revision"], args=["new"])[-1][
                    "exit_code"
                ],
                0,
            )
            self.assertEqual(request("refresh")[0]["type"], "workspace_error")
            self.assertEqual(
                request("search", revision=next_ready["revision"], args=["new"])[0][
                    "message"
                ],
                "WorkspaceInvalidated",
            )

    def test_workspace_bounded_lexical_conditional_preserves_complete_misses(self):
        self.write("src/a.txt", "STOP\n")
        with self.workspace("src") as (ready, request):
            tested = 0
            for budget in range(1000, 1501, 50):
                handle = request(
                    "register", args=["absent", f"--max-output-bytes={budget}"]
                )[0]["query_handle"]
                first = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                tokens = [
                    r["result_token"] for r in first if r["type"] == "result_token"
                ]
                if not tokens:
                    continue
                tested += 1
                second = request(
                    "search",
                    revision=ready["revision"],
                    query_handle=handle,
                    if_result_token=tokens[0],
                )
                self.assertEqual(first[-1]["exit_code"], 1, first)
                self.assertEqual(second[-1]["exit_code"], 1, second)
                self.assertFalse(
                    any(r["type"] == "workspace_error" for r in second), second
                )
            self.assertGreater(tested, 0)

        # A cached completed file must not evade a global input allowance on a
        # later request after the original query exhausted that allowance.
        content = "x" * 4096 + "\nSTOP\n"
        self.write("src/a.txt", content)
        self.write("src/b.txt", content)
        with self.workspace("src") as (ready, request):
            handle = request(
                "register", args=["STOP", "--threads=1", "--max-source-bytes=5000"]
            )[0]["query_handle"]
            for _ in range(2):
                rows = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                self.assertEqual(rows[-1]["exit_code"], 2, rows)
                self.assertFalse(any(r["type"] == "result_token" for r in rows))
                self.assertEqual(
                    next(
                        r["stats"]["lexical_cache_hits"]
                        for r in rows
                        if r["type"] == "summary"
                    ),
                    0,
                )
        # Growing one file beyond the complete query's global allowance must
        # also retain ordinary budget behavior when delta delivery is requested.
        with self.workspace("src") as (ready, request):
            handle = request(
                "register", args=["STOP", "--threads=1", "--max-source-bytes=9000"]
            )[0]["query_handle"]
            rows = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token="0" * 64,
                delta=True,
            )
            self.assertEqual(rows[-1]["exit_code"], 0, rows)
            token = next(r["result_token"] for r in rows if r["type"] == "result_token")
            acknowledged = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
            )
            self.assertEqual(acknowledged[-1]["exit_code"], 0, acknowledged)
            self.assertTrue(
                any(r["type"] == "workspace_unchanged" for r in acknowledged)
            )
            self.write("src/b.txt", "y" * 6000 + "\nSTOP\n")
            ready = request("refresh")[0]
            rows = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
                delta=True,
            )
            self.assertEqual(rows[-1]["exit_code"], 2, rows)
            self.assertFalse(
                any(
                    r["type"] in ("workspace_lexical_delta", "result_token")
                    for r in rows
                )
            )

    def test_workspace_oversized_lexical_index_backs_off_until_inventory_shrinks(self):
        if os.name == "nt":
            self.skipTest("long path fixture requires POSIX paths")
        # Linux permits 4 KiB paths; use that space to exercise the same real
        # 16 MiB admission boundary with one quarter as many inodes, watches,
        # opens and deletes. Darwin's 1 KiB path limit needs shorter prefixes.
        components = 12 if sys.platform.startswith("linux") else 3
        source = "src/" + "/".join(chr(97 + n) * 240 for n in range(components))
        directory = self.root / source
        directory.mkdir(parents=True)
        count = 72000 // components
        # Shared directory prefixes exceed the production path budget; no
        # test-only memory limit or relaxed response deadline is involved.
        paths = [directory / f"f{i:05}.txt" for i in range(count)]
        for path in paths:
            path.write_text("negative\n")
        with self.workspace(source) as (ready, request):
            handle = request("register", args=["STOP", "--threads=2"])[0][
                "query_handle"
            ]

            def run(ready):
                rows = request(
                    "search",
                    revision=ready["revision"],
                    query_handle=handle,
                    if_result_token="0" * 64,
                    delta=True,
                )
                self.assertEqual(rows[-1]["exit_code"], 1, rows[-1])
                stats = next(r["stats"] for r in rows if r["type"] == "summary")
                self.assertTrue(stats["complete"])
                return stats, rows

            failed, _ = run(ready)
            self.assertEqual(failed["lexical_index_admissions"], 1)
            self.assertEqual(failed["lexical_index_admission_failures"], 1)
            skipped, _ = run(ready)
            self.assertEqual(skipped["lexical_index_admissions"], 0)
            self.assertEqual(skipped["lexical_index_admission_skips"], 1)
            paths[0].write_text("still negative with a new revision\n")
            ready = request("refresh")[0]
            skipped, _ = run(ready)
            self.assertEqual(skipped["lexical_index_admission_skips"], 1)
            for path in paths[count // 4 :]:
                path.unlink()
            ready = request("refresh")[0]
            admitted, rows = run(ready)
            self.assertEqual(admitted["files"], count // 4)
            self.assertEqual(admitted["lexical_index_admissions"], 1)
            self.assertEqual(admitted["lexical_index_admission_failures"], 0)
            token = next(r["result_token"] for r in rows if r["type"] == "result_token")
            paths[0].write_text("STOP now positive\n")
            ready = request("refresh")[0]
            patch = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
                delta=True,
            )
            self.assertTrue(any(r["type"] == "workspace_lexical_delta" for r in patch))
            stats = next(r["stats"] for r in patch if r["type"] == "summary")
            self.assertEqual(stats["lexical_entries_visited"], 1)
            self.assertEqual(stats["matches"], 1)

    def test_workspace_lexical_growth_rebuilds_before_persistent_rejection(self):
        if os.name == "nt":
            self.skipTest("long path fixture requires POSIX paths")
        source = "src/" + "/".join(ch * 240 for ch in "ab")
        directory = self.root / source
        directory.mkdir(parents=True)
        # 80% of 32768 slots: one addition crosses a table growth boundary.
        # The final table + keys fit 16 MiB, but old + new tables do not.
        count = 26214
        for n in range(count):
            (directory / f"f{n:05}.txt").write_text("negative\n")
        with self.workspace(source) as (ready, request):
            handle = request("register", args=["STOP", "--threads=2"])[0][
                "query_handle"
            ]

            def search(ready, token):
                rows = request(
                    "search",
                    revision=ready["revision"],
                    query_handle=handle,
                    if_result_token=token,
                    delta=True,
                )
                stats = next(r["stats"] for r in rows if r["type"] == "summary")
                self.assertTrue(stats["complete"])
                self.assertEqual(stats["lexical_index_admission_failures"], 0)
                token = next(
                    r["result_token"] for r in rows if r["type"] == "result_token"
                )
                return rows, stats, token

            _, stats, token = search(ready, "0" * 64)
            self.assertEqual(stats["files"], count)
            added = directory / f"f{count:05}.txt"
            added.write_text("STOP added\n")
            ready = request("refresh", force_rescan=True)[0]
            rows, stats, token = search(ready, token)
            self.assertEqual(stats["lexical_index_admissions"], 1)
            self.assertFalse(any(r["type"] == "workspace_lexical_delta" for r in rows))
            self.assertEqual(stats["matches"], 1)
            added.write_text("STOP edited\n")
            ready = request("refresh", force_rescan=True)[0]
            rows, stats, _ = search(ready, token)
            self.assertTrue(any(r["type"] == "workspace_lexical_delta" for r in rows))
            self.assertEqual(stats["lexical_entries_visited"], 1)
            self.assertEqual(stats["lexical_index_admission_skips"], 0)
            self.assertEqual(stats["matches"], 1)

    def test_workspace_minimal_acknowledgement_is_terminal_bound_and_budgeted(self):
        path = self.write("src/a.txt", "STOP old\n")
        with self.workspace("src") as (ready, request):
            for args, expected in ((["STOP"], 0), (["missing"], 1)):
                handle = request("register", args=args)[0]["query_handle"]
                fields = dict(revision=ready["revision"], query_handle=handle)
                full = request("search", **fields)
                token = next(
                    r["result_token"] for r in full if r["type"] == "result_token"
                )
                compact = request(
                    "search", **fields, if_result_token=token, acknowledgement="minimal"
                )
                self.assertEqual(len(compact), 1, compact)
                self.assertEqual(compact[0]["type"], "workspace_not_modified")
                self.assertTrue(compact[0]["complete"])
                self.assertEqual(compact[0]["exit_code"], expected)
                self.assertEqual(compact[0]["result_token"], token)
                self.assertEqual(compact[0]["revision"], ready["revision"])
                self.assertLess(len(json.dumps(compact[0])), 512)
                unknown = request(
                    "search",
                    **fields,
                    if_result_token="0" * 64,
                    acknowledgement="minimal",
                )
                self.assertEqual(unknown[0]["type"], "workspace_begin")
                self.assertEqual(unknown[-1]["exit_code"], expected)
            # A finite allowance remains valid on the minimal path.
            handle = request("register", args=["missing", "--max-output-bytes=2000"])[
                0
            ]["query_handle"]
            fields = dict(revision=ready["revision"], query_handle=handle)
            full = request("search", **fields)
            token = next(r["result_token"] for r in full if r["type"] == "result_token")
            fallback = request(
                "search", **fields, if_result_token=token, acknowledgement="minimal"
            )
            self.assertEqual(fallback[0]["type"], "workspace_not_modified")
            self.assertEqual(fallback[-1]["exit_code"], 1)
            # Existing handles/tokens cannot acknowledge changed or invalidated sources.
            handle = request("register", args=["STOP"])[0]["query_handle"]
            full = request("search", revision=ready["revision"], query_handle=handle)
            token = next(r["result_token"] for r in full if r["type"] == "result_token")
            path.write_text("STOP new\n")
            ready = request("refresh")[0]
            changed = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
                acknowledgement="minimal",
            )
            self.assertEqual(changed[0]["type"], "workspace_begin")
            request("invalidate")
            self.assertEqual(
                request(
                    "search",
                    revision=ready["revision"],
                    query_handle=handle,
                    if_result_token=token,
                    acknowledgement="minimal",
                )[0]["message"],
                "WorkspaceInvalidated",
            )
            self.assertEqual(
                request("refresh", acknowledgement="minimal")[0]["message"],
                "InvalidAcknowledgementOperation",
            )

    def test_retained_workspace_consumer_omits_requests_and_commits_exact_deltas(self):
        bench = Path(__file__).resolve().parents[1] / "bench"
        sys.path.insert(0, str(bench))
        try:
            from retained import RetainedClient
            from lexical_reuse import signature

            path = self.write("src/a.txt", "STOP old\n")
            self.write("src/b.txt", "STOP unchanged\n")
            client = RetainedClient(Path(BINARY), self.root, "src", [], self.env)
            try:
                _, rows = client.exchange("register", args=["STOP"])
                handle = rows[0]["query_handle"]
                view, first = client.search_view(handle)
                self.assertEqual(first["requests"], 1)
                before = client.wire_bytes
                again, skipped = client.search_view(handle)
                self.assertIs(again, view)
                self.assertEqual(skipped["requests"], 0)
                self.assertEqual(client.wire_bytes, before)
                _, ack = client.search_view(handle, revalidate=True)
                self.assertLess(ack["response_bytes"], 512)
                original = view.files[b"src/b.txt"]
                path.write_text("now negative\n")
                self.write("src/c.txt", "STOP added\n")
                client.exchange("refresh")
                updated, delta = client.search_view(handle)
                self.assertIs(updated, view)
                self.assertEqual(delta["requests"], 1)
                self.assertIs(updated.files[b"src/b.txt"], original)
                self.assertNotIn(b"src/a.txt", updated.files)
                self.assertIn(b"src/c.txt", updated.files)
                _, full = client.exchange(
                    "search", revision=client.ready["revision"], query_handle=handle
                )
                self.assertEqual(signature(updated.materialize()), signature(full))
                client.exchange("invalidate")
                before = client.wire_bytes
                with self.assertRaisesRegex(RuntimeError, "refresh required"):
                    client.search_view(handle)
                self.assertEqual(client.wire_bytes, before)
                client.exchange("refresh")
                client.search_view(handle)
                # Caller-owned completed views survive failed transactions.
                old = (view.revision, view.token, dict(view.files))
                with self.assertRaises(RuntimeError):
                    view.apply([{"type": "workspace_end", "exit_code": 2}], "bad", 0)
                self.assertEqual(old, (view.revision, view.token, view.files))
                client.max_retained_payload = 1
                client.view = None
                delivered, _ = client.search_view(handle)
                self.assertTrue(delivered.files)
                self.assertIsNone(client.view)
                _, missing = client.exchange("register", args=["absent"])
                empty, result = client.search_view(missing[0]["query_handle"])
                self.assertEqual(empty.exit_code, 1)
                self.assertFalse(empty.files)
                _, result = client.search_view(missing[0]["query_handle"])
                self.assertEqual(result["requests"], 0)
                client.exchange("trim")
                with self.assertRaises(ValueError):
                    client.search_view(handle)
            finally:
                client.close()
            legacy = RetainedClient(
                Path(BINARY), self.root, "src", [], self.env, max_response_bytes=8192
            )
            try:
                _, registration = legacy.exchange("register", args=["STOP"])
                legacy.search_view(registration[0]["query_handle"])
                # Legacy unregistered searches share the same bounded reader;
                # prior control/results must not consume this response's budget.
                result, _ = legacy.search(query=["STOP"])
                self.assertTrue(result["summary"]["stats"]["complete"])
            finally:
                legacy.close()
            bounded = RetainedClient(
                Path(BINARY), self.root, "src", [], self.env, max_response_bytes=1024
            )
            try:
                _, registration = bounded.exchange("register", args=["STOP"])
                with self.assertRaisesRegex(RuntimeError, "response budget exceeded"):
                    bounded.search_view(registration[0]["query_handle"])
                self.assertFalse(bounded.valid)
                self.assertIsNone(bounded.view)
                self.assertIsNotNone(bounded.process.poll())
            finally:
                bounded.close()
        finally:
            sys.path.pop(0)

    def test_workspace_lexical_tokens_survive_full_delivery_and_count_tiny_scans(self):
        self.write("src/a.txt", "STOP\n")
        self.write("src/b.txt", "STOP\n")
        with self.workspace("src") as (ready, request):
            handle = request("register", args=["STOP"])[0]["query_handle"]
            fields = dict(revision=ready["revision"], query_handle=handle)
            first = request("search", **fields)
            token = next(
                r["result_token"] for r in first if r["type"] == "result_token"
            )
            second = request("search", **fields)
            self.assertEqual(
                token,
                next(r["result_token"] for r in second if r["type"] == "result_token"),
            )
            stats = next(r["stats"] for r in second if r["type"] == "summary")
            self.assertEqual(stats["lexical_files_evaluated"], 2)
            self.assertEqual(stats["lexical_entries_visited"], 2)
            third = request("search", **fields, if_result_token=token)
            self.assertTrue(any(r["type"] == "workspace_unchanged" for r in third))
            stats = next(r["stats"] for r in third if r["type"] == "summary")
            self.assertEqual(stats["lexical_files_evaluated"], 0)
            self.assertEqual(stats["lexical_entries_visited"], 0)

    def test_workspace_lexical_deltas_reconcile_changes_without_visiting_other_files(
        self,
    ):
        a = self.write("src/a.txt", "STOP old\n")
        b = self.write("src/b.txt", "negative\n")
        self.write("src/c.txt", "STOP unchanged\n")
        d = self.write("src/d.txt", "STOP deleted\n")
        with self.workspace("src") as (ready, request):
            handle = request("register", args=["STOP"])[0]["query_handle"]
            first = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token="0" * 64,
                delta=True,
            )
            token = next(
                r["result_token"] for r in first if r["type"] == "result_token"
            )
            self.assertFalse(any(r["type"] == "workspace_lexical_delta" for r in first))
            a.write_text("now negative\n")
            b.write_text("STOP newly positive\n")
            d.unlink()
            self.write("src/e.txt", "STOP added\n")
            ready = request("refresh")[0]
            changed = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
                delta=True,
            )
            patch = next(r for r in changed if r["type"] == "workspace_lexical_delta")
            self.assertEqual(
                {p["text"] for p in patch["removed"]}, {"src/a.txt", "src/d.txt"}
            )
            self.assertEqual(
                {r["data"]["path"]["text"] for r in changed if r["type"] == "begin"},
                {"src/b.txt", "src/e.txt"},
            )
            stats = next(r["stats"] for r in changed if r["type"] == "summary")
            self.assertEqual(stats["lexical_entries_visited"], 4)
            self.assertEqual(stats["lexical_files_evaluated"], 3)
            self.assertEqual(stats["matches"], 3)
            self.assertEqual(stats["files"], 4)
            token = next(
                r["result_token"] for r in changed if r["type"] == "result_token"
            )
            full = request("search", revision=ready["revision"], query_handle=handle)
            self.assertEqual(
                token,
                next(r["result_token"] for r in full if r["type"] == "result_token"),
            )
            a.write_text("still negative but changed length\n")
            ready = request("refresh")[0]
            negative = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
                delta=True,
            )
            self.assertTrue(
                any(r["type"] == "workspace_lexical_delta" for r in negative)
            )
            self.assertFalse(any(r["type"] == "begin" for r in negative))
            stats = next(r["stats"] for r in negative if r["type"] == "summary")
            self.assertEqual(stats["lexical_entries_visited"], 1)
            self.assertEqual(stats["matches"], 3)
            token = next(
                r["result_token"] for r in negative if r["type"] == "result_token"
            )
            a.write_text("STOP intermediate\n")
            request("refresh")
            a.write_text("STOP later\n")
            ready = request("refresh")[0]
            fallback = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
                delta=True,
            )
            self.assertFalse(
                any(r["type"] == "workspace_lexical_delta" for r in fallback)
            )
            self.assertEqual(
                next(r["stats"] for r in fallback if r["type"] == "summary")[
                    "lexical_entries_visited"
                ],
                4,
            )

            # APFS rejects non-UTF8 names; Linux preserves them byte-for-byte.
            raw_path = os.fsencode(self.root / "src") + b"/invalid-\xff.txt"
            try:
                fd = os.open(raw_path, os.O_CREAT | os.O_WRONLY, 0o600)
            except (OSError, UnicodeError):
                if sys.platform != "darwin":
                    raise
                return
            with os.fdopen(fd, "wb") as stream:
                stream.write(b"STOP bytes path\n")
            ready = request("refresh")[0]
            full = request("search", revision=ready["revision"], query_handle=handle)
            token = next(r["result_token"] for r in full if r["type"] == "result_token")
            os.unlink(raw_path)
            ready = request("refresh")[0]
            removed = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                if_result_token=token,
                delta=True,
            )
            patch = next(r for r in removed if r["type"] == "workspace_lexical_delta")
            self.assertEqual(
                patch["removed"],
                [{"bytes": base64.b64encode(b"src/invalid-\xff.txt").decode()}],
            )

    def test_workspace_lexical_deltas_remove_passthru_context_without_matches(self):
        a = self.write("src/a.txt", "x" * 4096 + "\n")
        b = self.write("src/b.txt", "STOP\n")
        with self.workspace("src") as (ready, request):
            handle = request("register", args=["STOP", "--passthru", "--threads=1"])[0][
                "query_handle"
            ]
            request("search", revision=ready["revision"], query_handle=handle)
            first = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                delta=True,
                if_result_token="0" * 64,
            )
            self.assertEqual(
                next(
                    r["stats"]["lexical_cache_hits"]
                    for r in first
                    if r["type"] == "summary"
                ),
                1,
            )
            token = next(
                r["result_token"] for r in first if r["type"] == "result_token"
            )
            a.unlink()
            ready = request("refresh")[0]
            changed = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                delta=True,
                if_result_token=token,
            )
            self.assertEqual(
                next(
                    r["removed"]
                    for r in changed
                    if r["type"] == "workspace_lexical_delta"
                ),
                [{"text": "src/a.txt"}],
            )
            token = next(
                r["result_token"] for r in changed if r["type"] == "result_token"
            )
            b.write_text("negative again\n")
            self.write("src/c.txt", "also negative\n")
            ready = request("refresh")[0]
            changed = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                delta=True,
                if_result_token=token,
            )
            self.assertEqual(changed[-1]["exit_code"], 1, changed)
            self.assertEqual(
                {r["data"]["path"]["text"] for r in changed if r["type"] == "begin"},
                {"src/b.txt", "src/c.txt"},
            )
            self.assertEqual(len([r for r in changed if r["type"] == "context"]), 2)
            token = next(
                r["result_token"] for r in changed if r["type"] == "result_token"
            )
            b.unlink()
            ready = request("refresh")[0]
            changed = request(
                "search",
                revision=ready["revision"],
                query_handle=handle,
                delta=True,
                if_result_token=token,
            )
            self.assertEqual(changed[-1]["exit_code"], 1, changed)
            self.assertEqual(
                next(
                    r["removed"]
                    for r in changed
                    if r["type"] == "workspace_lexical_delta"
                ),
                [{"text": "src/b.txt"}],
            )
            stats = next(r["stats"] for r in changed if r["type"] == "summary")
            self.assertEqual(stats["files"], 1)
            self.assertEqual(stats["matches"], 0)
            self.assertEqual(stats["lexical_entries_visited"], 1)
            self.assertEqual(stats["lexical_files_evaluated"], 0)

    def test_lexical_benchmark_signature_detects_wrong_file_bindings(self):
        import importlib.util

        bench = Path(__file__).resolve().parents[1] / "bench"
        sys.path.insert(0, str(bench))
        try:
            spec = importlib.util.spec_from_file_location(
                "lexical_benchmark_oracle", bench / "lexical_reuse.py"
            )
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            rows = [
                {
                    "type": "begin",
                    "file_id": "a",
                    "data": {"path": {"text": "a"}},
                    "source": {"uri": "file:///a", "revision": "1"},
                },
                {
                    "type": "begin",
                    "file_id": "b",
                    "data": {"path": {"text": "b"}},
                    "source": {"uri": "file:///b", "revision": "2"},
                },
                {"type": "match", "file_id": "a", "data": {"lines": {"text": "STOP"}}},
            ]
            wrong = json.loads(json.dumps(rows))
            wrong[-1]["file_id"] = "b"
            self.assertNotEqual(module.signature(rows), module.signature(wrong))
        finally:
            sys.path.pop(0)

    def test_workspace_lexical_certificates_include_misses_and_bind_handles(self):
        self.write("src/a.txt", "STOP here\n")
        with self.workspace("src") as (ready, request):
            for pattern, code in (("STOP", 0), ("missing", 1), ("S.*P", 0)):
                handle = request("register", args=[pattern])[0]["query_handle"]
                first = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                self.assertEqual(first[-1]["exit_code"], code)
                token = next(
                    r["result_token"] for r in first if r["type"] == "result_token"
                )
                warm = request(
                    "search",
                    revision=ready["revision"],
                    query_handle=handle,
                    if_result_token=token,
                )
                self.assertEqual(warm[-1]["exit_code"], code)
                self.assertTrue(
                    any(r["type"] == "workspace_unchanged" for r in warm), warm
                )
                stats = next(r["stats"] for r in warm if r["type"] == "summary")
                self.assertEqual(stats["query_cache_hits"], 1)
                self.assertEqual(stats["lexical_files_evaluated"], 0)
                self.assertFalse(any(r["type"] == "match" for r in warm), warm)
                wrong = request(
                    "search",
                    revision=ready["revision"],
                    query_handle=handle,
                    if_result_token="0" * 64,
                )
                self.assertFalse(any(r["type"] == "workspace_unchanged" for r in wrong))
                if code == 0:
                    self.assertTrue(any(r["type"] == "match" for r in wrong), wrong)

    def test_workspace_lexical_reuse_refreshes_provenance_and_negative_outcomes(self):
        self.write("src/a.txt", "before\nSTOP one\nafter\n" + "padding\n" * 600)
        b = self.write("src/b.txt", "negative\n" + "padding\n" * 600)
        self.write("src/c.txt", "STOP three\n" + "padding\n" * 600)
        for compact in (False, True):
            with self.workspace("src") as (ready, request):
                args = ["-C1", "S.*P", "--threads=2"] + (
                    ["--json-compact"] if compact else []
                )
                handle = request("register", args=args, compact=compact)[0][
                    "query_handle"
                ]
                first = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                old_token = next(
                    r["result_token"] for r in first if r["type"] == "result_token"
                )
                full = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                stats = next(r["stats"] for r in full if r["type"] == "summary")
                self.assertEqual(stats["lexical_cache_hits"], 3, full)
                self.assertEqual(stats["lexical_files_evaluated"], 0, full)
                b.write_text("STOP changed\n" + "padding\n" * 600)
                changed = request("refresh")[0]
                rows = request(
                    "search",
                    revision=changed["revision"],
                    query_handle=handle,
                    if_result_token=old_token,
                )
                self.assertFalse(any(r["type"] == "workspace_unchanged" for r in rows))
                stats = next(r["stats"] for r in rows if r["type"] == "summary")
                self.assertEqual(stats["lexical_cache_hits"], 2, rows)
                self.assertEqual(stats["lexical_files_evaluated"], 1, rows)
                self.assertEqual(stats["matches"], 3)
                begins = [r for r in rows if r["type"] == "begin"]
                self.assertEqual(len(begins), 3)
                self.assertTrue(
                    all(r["source"]["snapshot"] == changed["revision"] for r in begins)
                )
                if compact:
                    self.assertTrue(
                        {r["file_id"] for r in begins}.isdisjoint(
                            {r["file_id"] for r in first if r["type"] == "begin"}
                        )
                    )
                cold = request(
                    "search", revision=changed["revision"], args=[*args, "--no-cache"]
                )

                def signature(records):
                    return sorted(
                        json.dumps(r["data"], sort_keys=True)
                        for r in records
                        if r["type"] in ("match", "context")
                    )

                self.assertEqual(signature(rows), signature(cold))
                b.write_text("negative\n" + "padding\n" * 600)

    def test_workspace_lexical_reuse_has_bounded_dense_fallback_and_trim(self):
        self.write("src/dense.txt", "STOP\n" * 12000)
        self.write("src/tiny.txt", "STOP\n" + "padding\n" * 600)
        with self.workspace("src") as (ready, request):
            handle = request("register", args=["STOP"])[0]["query_handle"]
            for _ in range(2):
                rows = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                self.assertEqual(rows[-1]["exit_code"], 0)
            stats = next(r["stats"] for r in rows if r["type"] == "summary")
            self.assertEqual(stats["lexical_cache_hits"], 1)
            self.assertEqual(stats["lexical_files_evaluated"], 1)
            request("trim")
            self.assertEqual(
                request("search", revision=ready["revision"], query_handle=handle)[0][
                    "message"
                ],
                "UnknownQueryHandle",
            )

    def test_workspace_lexical_reuse_preserves_binary_transcoding_and_multiline(self):
        cases = [
            ("STOP\n" + "padding\n" * 700 + "\x00late", ["STOP"]),
            (("STOP\n" + "padding\n" * 700).encode("utf-16"), ["STOP"]),
            ("STOP\nagain\n" + "padding\n" * 700, ["-U", "STOP\\nagain"]),
            ("STOP\x00next\x00" + "padding\x00" * 700, ["--null-data", "STOP"]),
        ]
        for content, args in cases:
            self.write("src/a.txt", content)
            with self.workspace("src") as (ready, request):
                handle = request("register", args=args, compact=False)[0][
                    "query_handle"
                ]
                first = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                warm = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                self.assertEqual(first[-1]["exit_code"], warm[-1]["exit_code"])
                self.assertEqual(
                    next(r["stats"] for r in warm if r["type"] == "summary")[
                        "lexical_cache_hits"
                    ],
                    1,
                    warm,
                )

                def signature(records):
                    return [
                        (r["type"], r.get("data"), r.get("text"))
                        for r in records
                        if r["type"] in ("match", "context", "binary")
                    ]

                self.assertEqual(signature(first), signature(warm))

    def test_workspace_lexical_certificates_respect_no_cache_and_partial_output(self):
        self.write("src/a.txt", "STOP\n")
        with self.workspace("src") as (ready, request):
            for args in (["STOP", "--no-cache"], ["STOP", "--max-output-bytes=32"]):
                handle = request("register", args=args)[0]["query_handle"]
                rows = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                self.assertFalse(any(r["type"] == "result_token" for r in rows), rows)

    @unittest.skipUnless(os.name == "posix", "POSIX descriptor quotas")
    def test_workspace_v3_batches_are_opt_in_bounded_and_exact(self):
        self.write("src/dense.txt", "STOP é\n" * 200)
        with self.workspace("src") as (ready, request):
            results = []
            for batches in (False, True):
                registration = request(
                    "register", args=["STOP", "--threads=1"], batches=batches
                )[0]
                self.assertEqual(
                    registration["result_schema_version"], 3 if batches else 2
                )
                rows = request(
                    "search",
                    revision=ready["revision"],
                    query_handle=registration["query_handle"],
                )
                expanded = []
                for row in rows:
                    if row["type"] == "batch":
                        self.assertLessEqual(len(row["events"]), 64)
                        self.assertLessEqual(len(json.dumps(row).encode()), 40000)
                        expanded.extend(row["events"])
                    else:
                        expanded.append(row)
                matches = [r["data"] for r in expanded if r["type"] == "match"]
                self.assertEqual(len(matches), 200)
                results.append(matches)
                if batches:
                    self.assertTrue(any(r["type"] == "batch" for r in rows))
                    self.assertEqual(rows[2]["type"], "match")
                else:
                    self.assertFalse(any(r["type"] == "batch" for r in rows))
            self.assertEqual(*results)
            for args, compact in (
                (["STOP", "--max-output-bytes=1024"], True),
                (["STOP", "--line-buffered"], True),
                (["STOP"], False),
            ):
                error = request("register", args=args, compact=compact, batches=True)[0]
                self.assertEqual(error["type"], "workspace_error")
                self.assertEqual(error["message"], "InvalidBatchRegistration")

    def test_workspace_v3_batches_preserve_context_and_oversized_rows(self):
        self.write(
            "src/a.txt",
            "before\nSTOP small\nSTOP second\nSTOP " + "é" * 40000 + "\nafter\n",
        )
        with self.workspace("src") as (ready, request):
            expected = None
            for batches in (False, True):
                handle = request(
                    "register",
                    args=["STOP", "--context=1", "--threads=1"],
                    batches=batches,
                )[0]["query_handle"]
                rows = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                expanded = []
                for row in rows:
                    expanded.extend(row["events"] if row["type"] == "batch" else [row])
                values = [
                    (row["type"], row["data"])
                    for row in expanded
                    if row["type"] in ("match", "context")
                ]
                if expected is None:
                    expected = values
                self.assertEqual(values, expected)
                self.assertEqual(len(values), 5)

    def test_workspace_v3_direct_encoding_preserves_full_and_failed_suffixes(self):
        # Cross the fixed body boundary both with escaping expansion and with
        # ordinary rows that need a flush-and-retry or oversized fallback.
        text = "".join(
            "STOP " + char * width + "\n"
            for _ in range(3)
            for char in ("x", '"', "\\", "é")
            for width in (8, 16200, 32600, 32768)
        )
        self.write("src/a.txt", text)
        with self.workspace("src") as (ready, request):
            expected = None
            for batches in (False, True):
                handle = request(
                    "register", args=["STOP", "--threads=1"], batches=batches
                )[0]["query_handle"]
                rows = request(
                    "search", revision=ready["revision"], query_handle=handle
                )
                values = []
                for row in rows:
                    if row["type"] == "batch":
                        body = json.dumps(
                            row["events"], ensure_ascii=False, separators=(",", ":")
                        ).encode()
                        self.assertLessEqual(len(body) - 2, 32768)
                        values.extend(event["data"] for event in row["events"])
                    elif row["type"] == "match":
                        values.append(row["data"])
                self.assertEqual(len(values), 48)
                if expected is None:
                    expected = values
                self.assertEqual(values, expected)

    def test_workspace_tuple_batches_and_retry_capture_preserve_warm_spans(self):
        # Several batch boundaries while the entire source still fits lexical
        # retention. A retry must not append a second copy of the row's spans.
        self.write("src/file.txt", "STOP é STOP\r\n" * 500)
        with self.workspace("src") as (ready, request):
            expected = None
            for tuples in (False, True):
                registered = request(
                    "register",
                    args=["STOP", "--threads=1"],
                    batches=True,
                    row_format="tuples" if tuples else "objects",
                )[0]
                self.assertEqual(
                    registered["result_schema_version"], 4 if tuples else 3
                )
                for _ in range(2):
                    rows = request(
                        "search",
                        revision=ready["revision"],
                        query_handle=registered["query_handle"],
                    )
                    values = []
                    for row in rows:
                        if row["type"] == "batch":
                            if tuples:
                                values.extend(
                                    {
                                        "line_number": line,
                                        "absolute_offset": offset,
                                        "lines": text,
                                        "submatches": spans,
                                    }
                                    for kind, line, offset, text, spans in row["rows"]
                                )
                            else:
                                values.extend(event["data"] for event in row["events"])
                        elif row["type"] == "match":
                            values.append(row["data"])
                    self.assertEqual(len(values), 500)
                    self.assertTrue(
                        all(len(value["submatches"]) == 2 for value in values)
                    )
                    if expected is None:
                        expected = values
                    self.assertEqual(values, expected)
            rejected = request("register", args=["STOP"], row_format="tuples")[0]
            self.assertEqual(rejected["type"], "workspace_error")

    def test_workspace_source_route_growth_preserves_later_dirty_updates(self):
        for i in range(250):
            self.write(f"src/f{i:04}.txt", "original\n")
        with self.workspace("--workspace-watch", "src") as (ready, request):
            for i in range(250, 270):
                self.write(f"src/f{i:04}.txt", "added\n")
            added = request("refresh")[0]
            self.assertEqual(added["files"], 270)
            path = self.root / "src/f0269.txt"
            path.write_text("changed after route growth\n")
            changed = request("refresh")[0]
            self.assertEqual(changed["source_bytes_read"], len(path.read_bytes()))
            self.assertEqual(changed["refresh_entries_visited"], 1)
            self.assertEqual(
                request("refresh", force_rescan=True)[0]["revision"],
                changed["revision"],
            )

    def test_workspace_namespace_coverage_extends_beyond_4096_directories(self):
        import resource

        if sys.platform not in ("darwin", "linux"):
            self.skipTest("native namespace events require macOS or Linux")
        if (
            sys.platform == "darwin"
            and resource.getrlimit(resource.RLIMIT_NOFILE)[0] < 40000
        ):
            self.skipTest("requires descriptor headroom for a wide repository")
        for i in range(4200):
            self.write(f"src/d{i:05}/file.txt", "STOP old\n")
        if sys.platform == "linux":
            # These three queues share the kernel's per-UID watch allowance
            # with other processes. Verify that allowance before requiring the
            # optimization; exact fallback is covered separately below.
            import ctypes
            import errno

            libc = ctypes.CDLL(None, use_errno=True)
            libc.inotify_add_watch.argtypes = [
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_uint32,
            ]
            queues = []
            try:
                for _ in range(3):
                    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
                    if fd < 0:
                        error = ctypes.get_errno()
                        if error in (errno.EMFILE, errno.ENFILE, errno.ENOSPC):
                            self.skipTest(
                                f"insufficient inotify queue capacity: {os.strerror(error)}"
                            )
                        raise OSError(error, os.strerror(error))
                    queues.append(fd)
                directories = list((self.root / "src").iterdir())
                directories.extend((self.root / "src", self.root, *self.root.parents))
                for fd, paths in (
                    (queues[0], directories),
                    (queues[1], directories),
                    (
                        queues[2],
                        [self.root / f"src/d{i:05}/file.txt" for i in range(4096)],
                    ),
                ):
                    for path in paths:
                        if (
                            libc.inotify_add_watch(fd, os.fsencode(path), 0x00000004)
                            >= 0
                        ):
                            continue
                        error = ctypes.get_errno()
                        if error in (errno.EMFILE, errno.ENFILE, errno.ENOSPC):
                            self.skipTest(
                                f"insufficient per-UID inotify watch capacity: {os.strerror(error)}"
                            )
                        raise OSError(error, os.strerror(error), path)
            finally:
                for fd in queues:
                    os.close(fd)
        # Linux subscriptions do not need one FD per directory. Exercise a
        # low descriptor limit independently of the kernel's watch allowance.
        with self.workspace(
            "--workspace-watch",
            "src",
            descriptor_limit=256 if sys.platform == "linux" else None,
        ) as (ready, request):
            self.assertFalse(ready["watch_fallback"], ready)
            stable = request("refresh")[0]
            self.assertTrue(stable["discovery_reused"], stable)
            self.assertEqual(stable["refresh_entries_visited"], 0)
            target = self.root / "src/d04199/file.txt"
            target.write_text("STOP changed\n")
            changed = request("refresh")[0]
            self.assertEqual(changed["sources_opened"], 1, changed)
            self.assertEqual(changed["refresh_entries_visited"], 1, changed)
            self.assertEqual(
                request("refresh", force_rescan=True)[0]["revision"],
                changed["revision"],
            )
            self.write("src/d04199/added.txt", "STOP added\n")
            added = request("refresh")[0]
            self.assertEqual(added["files"], 4201)
            self.assertEqual(
                request("refresh", force_rescan=True)[0]["revision"], added["revision"]
            )
            (self.root / "src/d04199/added.txt").unlink()
            (self.root / "src/d04199").rename(self.root / "src/renamed")
            renamed = request("refresh")[0]
            self.assertEqual(renamed["files"], 4200)
            self.assertEqual(
                request("refresh", force_rescan=True)[0]["revision"],
                renamed["revision"],
            )
            self.write("src/.ignore", "d00000/\n")
            ignored = request("refresh")[0]
            self.assertEqual(ignored["files"], 4199)
            self.assertEqual(
                request("refresh", force_rescan=True)[0]["revision"],
                ignored["revision"],
            )

    def test_workspace_namespace_budget_exhaustion_falls_back_exactly(self):
        target = self.write("src/file.txt", "STOP old\n")
        for args in (
            ("--workspace-watch-memory-limit=0",),
            ("--workspace-watch-limit=0",),
            ("--workspace-watch-memory-limit=512", "--workspace-watch-limit=1"),
        ):
            with (
                self.subTest(args=args),
                self.workspace("--workspace-watch", *args, "src") as (ready, request),
            ):
                self.assertTrue(ready["watch_fallback"], ready)
                target.write_text("STOP " + str(args) + "\n")
                changed = request("refresh")[0]
                self.assertNotEqual(changed["revision"], ready["revision"])
                self.assertTrue(changed["watch_fallback"], changed)
                self.assertEqual(
                    request("refresh", force_rescan=True)[0]["revision"],
                    changed["revision"],
                )

    def test_workspace_strict_source_witnesses_extend_beyond_4096(self):
        import resource

        if (
            sys.platform != "darwin"
            or resource.getrlimit(resource.RLIMIT_NOFILE)[0] < 20000
        ):
            self.skipTest(
                "requires macOS with descriptor headroom for >4096 strict witnesses"
            )
        for i in range(4200):
            self.write(f"src/f{i:05}.txt", "STOP old\n")
        with self.workspace("--workspace-watch", "src") as (ready, request):
            # Bulk fixture creation can leave delayed/coalesced namespace
            # notifications at startup. Permit bounded metadata reconciliation,
            # but require strict source witnesses throughout and a zero-visit
            # steady-state refresh before exercising the changed source.
            for _ in range(3):
                refreshed = request("refresh")[0]
                self.assertFalse(refreshed["watch_fallback"], refreshed)
                self.assertEqual(refreshed["source_bytes_read"], 0, refreshed)
                if refreshed["refresh_entries_visited"] == 0:
                    break
            self.assertEqual(refreshed["refresh_entries_visited"], 0, refreshed)
            target = self.root / "src/f04199.txt"
            target.write_text("STOP changed\n")
            changed = request("refresh")[0]
            self.assertEqual(changed["source_bytes_read"], len(target.read_bytes()))
            token = changed["revision"]
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(forced["revision"], token)
            self.assertEqual(forced["source_bytes_read"], forced["bytes"])

    def test_workspace_parallel_capture_respects_descriptor_headroom(self):
        for i in range(100):
            self.write(f"src/f{i}.txt", "STOP original\n")
        close = b'{"version":1,"id":1,"op":"close"}\n'
        serial = self.raw_cli("workspace", "serve", "--threads=1", "src", input=close)

        # Exec from a fresh interpreter: preexec_fn is unsafe while the
        # fixture's HTTP server thread is running in the parent.
        parallel = subprocess.run(
            [
                sys.executable,
                "-c",
                "import os, resource, sys; resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64)); os.execv(sys.argv[1], sys.argv[1:])",
                BINARY,
                "workspace",
                "serve",
                "--threads=8",
                "--workspace-parallel-open",
                "src",
            ],
            cwd=self.root,
            env=self.env,
            input=close,
            capture_output=True,
            timeout=15,
        )
        self.assertEqual(parallel.returncode, 0, parallel.stderr)
        ready = json.loads(parallel.stdout.splitlines()[0])
        self.assertEqual(ready["files"], 100)
        self.assertEqual(
            ready["revision"], json.loads(serial.stdout.splitlines()[0])["revision"]
        )
        # The shared eight-descriptor allowance is split between open/stat
        # and read/hash batches; each stage can run four workers.
        self.assertEqual(ready["capture_workers"], 4)
        self.assertEqual(ready["parallel_sources_opened"], 100)
        self.assertEqual(ready["parallel_sources_read"], 100)

    def test_workspace_loads_preparations_across_restarts_and_respects_no_cache(self):
        self.write("src/a.py", "def retry():\n    STOP()\n")
        args = [
            *self.decision_args(),
            "--json",
            "--no-refine",
            "--no-rank",
            "--threads=1",
        ]
        self.raw_cli(*args, "src/a.py")
        calls = len(self.server.requests)
        for _ in range(2):
            with self.workspace("src") as (ready, request):
                rows = request(
                    "search",
                    revision=ready["revision"],
                    args=[*args, "--cached-only", "--max-requests=0"],
                )
                self.assertEqual(rows[-1]["exit_code"], 0)
                summary = next(row for row in rows if row["type"] == "summary")
                self.assertEqual(summary["stats"]["source_parses"], 0)
                self.assertEqual(summary["stats"]["source_cache_hits"], 1)
                self.assertEqual(len(self.server.requests), calls)
        with self.workspace("--no-cache", "src") as (ready, request):
            rows = request("search", revision=ready["revision"], args=args)
            self.assertEqual(rows[-1]["exit_code"], 0)
            summary = next(row for row in rows if row["type"] == "summary")
            self.assertEqual(summary["stats"]["source_parses"], 1)
            self.assertEqual(summary["stats"]["source_cache_hits"], 0)
        self.write("src/a.py", "def another():\n    STOP()\n")
        with self.workspace("src") as (ready, request):
            rows = request("search", revision=ready["revision"], args=args)
            self.assertEqual(rows[-1]["exit_code"], 0)
            summary = next(row for row in rows if row["type"] == "summary")
            self.assertEqual(summary["stats"]["source_parses"], 1)
            self.assertEqual(summary["stats"]["source_cache_hits"], 0)

    def test_workspace_reuses_preparations_and_rejects_live_input_options(self):
        self.write("src/a.py", "def retry():\n    STOP()\n")
        with self.workspace("src") as (ready, request):
            args = [*self.decision_args(), "--no-refine", "--no-rank", "--threads=2"]
            refreshed = request("refresh")[0]
            self.assertEqual(refreshed["preparations_reused"], 0)
            shutil.rmtree(self.root / "src")
            for iteration in range(2):
                rows = request("search", revision=ready["revision"], args=args)
                self.assertEqual(rows[-1]["exit_code"], 0)
                summary = next(row for row in rows if row["type"] == "summary")
                self.assertEqual(summary["stats"]["source_parses"], int(iteration == 0))
                self.assertEqual(
                    summary["stats"]["source_cache_hits"], int(iteration != 0)
                )
            for flags in (
                ["STOP", "src"],
                ["--pre=cat", "STOP"],
                ["--table-config=x", "STOP"],
                ["--glob=*.py", "STOP"],
            ):
                rows = request("search", revision=ready["revision"], args=flags)
                self.assertEqual(rows[-1]["exit_code"], 2)
                self.assertTrue(any(row["type"] == "workspace_error" for row in rows))
            request("close")

    def test_workspace_protocol_errors_are_bounded_and_recoverable(self):
        self.write("src/a.txt", "STOP\n")
        result = self.raw_cli(
            "workspace",
            "serve",
            "src",
            input=b'invalid\n{}\n{"version":2,"id":1,"op":"refresh"}\n{"version":1,"id":2,"op":"refresh"}\n{"version":1,"id":3,"op":"close"}\n',
        )
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(sum(row["type"] == "workspace_error" for row in rows), 3)
        self.assertEqual(sum(row["type"] == "workspace_ready" for row in rows), 2)
        self.assertEqual(rows[-1]["type"], "workspace_closed")
        result = self.raw_cli(
            "workspace", "serve", "src", input=b"x" * 100000 + b"\n", code=2
        )
        self.assertEqual(len(result.stdout.splitlines()), 1)
        self.assertIn(b"StreamTooLong", result.stderr)

    def test_workspace_explicit_dot_preserves_ordinary_decision_identity(self):
        self.write("src/a.py", "def retry():\n    STOP()\n")
        args = [*self.decision_args(), "--json", "--no-refine", "--threads=1"]
        ordinary = [
            json.loads(line) for line in self.raw_cli(*args, ".").stdout.splitlines()
        ]
        calls = len(self.server.requests)
        with self.workspace(".") as (ready, request):
            rows = request(
                "search",
                revision=ready["revision"],
                args=[*args, "--cached-only", "--max-requests=0"],
            )
            self.assertEqual(rows[-1]["exit_code"], 0)

            def paths(events):
                return [row["data"]["path"] for row in events if row["type"] == "match"]

            self.assertEqual(paths(rows), paths(ordinary))
            self.assertEqual(len(self.server.requests), calls)
            summary = next(row for row in rows if row["type"] == "summary")
            self.assertEqual(summary["requests"], 0)
            self.assertTrue(summary["stats"]["complete"])

    def test_workspace_inherits_saved_provider_tuning_and_query_overrides(self):
        self.write("src/a.txt", "STOP\n" * 4)
        self.write(
            "config/grepaf/credentials.json",
            json.dumps(
                {
                    "provider": "antfly",
                    "model": "fixture",
                    "endpoint": f"http://127.0.0.1:{self.server.server_port}/decisions",
                    "batch_size": 1,
                    "decision_batch_wait_ms": 0,
                    "decision_concurrency": 1,
                }
            ),
        )
        with self.workspace("--no-cache", "src") as (ready, request):
            for extra, expected in (([], 4), (["--batch-size=2"], 2)):
                self.server.requests.clear()
                rows = request(
                    "search",
                    revision=ready["revision"],
                    args=[
                        "--ask=retry",
                        "--no-refine",
                        "--unit=line",
                        "--threads=1",
                        *extra,
                    ],
                )
                self.assertEqual(rows[-1]["exit_code"], 0)
                self.assertEqual(len(self.server.requests), expected)
                summary = next(row for row in rows if row["type"] == "summary")
                self.assertEqual(summary["requests"], expected)

    def test_workspace_normalizes_startup_and_query_provider_endpoints(self):
        self.write("a.txt", "STOP\n")
        self.server.strict_decisions = True
        endpoint = f"http://127.0.0.1:{self.server.server_port}"
        common = [
            "--ask=retry",
            "--model=fixture",
            "--no-cache",
            "--no-refine",
            "--no-rank",
            "--threads=1",
        ]
        self.raw_cli(*common, "--endpoint", endpoint, "a.txt")
        for startup in (False, True):
            with self.workspace(
                *(["--endpoint", endpoint] if startup else []), "a.txt"
            ) as (ready, request):
                rows = request(
                    "search",
                    revision=ready["revision"],
                    args=[*common, *([] if startup else ["--endpoint", endpoint])],
                )
                self.assertEqual(rows[-1]["exit_code"], 0)
        self.assertTrue(all(row[0] == "/decisions" for row in self.server.requests))

    def test_workspace_reuses_http_connections_and_keeps_request_budgets_local(self):
        self.write("a.txt", "STOP\n")
        args = [
            *self.decision_args(),
            "--no-cache",
            "--no-refine",
            "--no-rank",
            "--threads=1",
            "--max-requests=1",
        ]
        with self.workspace("a.txt") as (ready, request):
            for _ in range(3):
                rows = request("search", revision=ready["revision"], args=args)
                self.assertEqual(rows[-1]["exit_code"], 0)
                summary = next(row for row in rows if row["type"] == "summary")
                self.assertEqual(summary["requests"], 1)
        self.assertEqual(len(self.server.requests), 3)
        self.assertEqual(len(set(self.server.client_ports)), 1)

    def test_workspace_local_runtime_survives_queries_and_refresh(self):
        if not NATIVE_LIBRARY:
            self.skipTest("native inference fixture unavailable")
        self.write("a.txt", "STOP\n" * 8)
        library = self.root / Path(NATIVE_LIBRARY).name
        shutil.copyfile(NATIVE_LIBRARY, library)
        args = [
            "--ask=retry",
            "--model=fixture",
            "--backend=local",
            f"--library={library}",
            "--no-cache",
            "--no-refine",
            "--threads=2",
            "--unit=line",
            "--batch-size=1",
        ]
        with self.workspace("a.txt") as (ready, request):
            first = request("search", revision=ready["revision"], args=args)
            if any(
                row.get("message") == "DynamicInferenceRequiresDynamicLibc"
                for row in first
            ):
                self.skipTest("static musl cannot load fixture")
            self.assertEqual(first[-1]["exit_code"], 0)
            library.unlink()
            ready = request("refresh")[0]
            for _ in range(3):
                rows = request("search", revision=ready["revision"], args=args)
                self.assertEqual(rows[-1]["exit_code"], 0)
                self.assertEqual(
                    next(row for row in rows if row["type"] == "summary")["requests"], 8
                )

    def test_workspace_reuses_file_and_provider_workers_across_queries(self):
        for i in range(16):
            self.write(f"src/f{i}.txt", "STOP\n" * 3)
        args = [
            *self.decision_args(),
            "--no-cache",
            "--no-refine",
            "--no-rank",
            "--threads=4",
            "--batch-size=8",
            "--max-requests=unlimited",
        ]
        with self.workspace("src") as (ready, request):
            for _ in range(3):
                self.server.requests.clear()
                rows = request("search", revision=ready["revision"], args=args)
                self.assertEqual(rows[-1]["exit_code"], 0, rows)
                summary = next(row for row in rows if row["type"] == "summary")
                self.assertTrue(summary["stats"]["complete"])
                self.assertEqual(summary["stats"]["matches"], 48)
                self.assertEqual(summary["requests"], len(self.server.requests))

    def test_workspace_plan_keys_preserve_query_policy_and_cache_controls(self):
        self.write("a.py", "def retry():\n    STOP()\n")
        args = [*self.decision_args(), "--no-refine", "--threads=1"]
        with self.workspace("a.py") as (ready, request):

            def run(extra):
                query_args = args.copy()
                if extra and extra[0].startswith("--ask="):
                    query_args[1] = extra[0].split("=", 1)[1]
                    extra = extra[1:]
                rows = request(
                    "search", revision=ready["revision"], args=[*query_args, *extra]
                )
                self.assertEqual(rows[-1]["exit_code"], 0, rows)
                return next(row for row in rows if row["type"] == "summary")

            self.assertGreater(run([])["requests"], 0)
            self.assertEqual(run([])["requests"], 0)
            self.assertGreater(run(["--ask=different"])["requests"], 0)
            self.assertGreater(run(["--only=STOP"])["requests"], 0)
            self.assertGreater(run(["--no-cache"])["requests"], 0)
            self.assertEqual(run(["--cached-only"])["requests"], 0)

    def test_workspace_typed_query_and_file_reuse_refresh_and_rerank(self):
        first = self.write("src/a.txt", "STOP HIGH\n")
        second = self.write("src/b.txt", "STOP LOW\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--threads=2",
            "--max-result-files=1",
            "--max-requests=unlimited",
        ]

        def summary(rows):
            self.assertEqual(rows[-1]["exit_code"], 0, rows)
            return next(row for row in rows if row["type"] == "summary")

        def paths(rows):
            return [
                row["data"]["path"]["text"] for row in rows if row["type"] == "match"
            ]

        with self.workspace("src") as (ready, request):

            def run(revision, extra=()):
                return request("search", revision=revision, args=[*args, *extra])

            initial = run(ready["revision"])
            self.assertGreater(summary(initial)["requests"], 0)
            warm = run(ready["revision"])
            self.assertEqual(summary(warm)["stats"]["query_cache_hits"], 1)
            self.assertEqual(summary(warm)["requests"], 0)
            self.assertEqual(paths(initial), paths(warm))
            # Previously rejected/losing files must be reconsidered after the
            # old winner changes. No rendered top-k-only per-file cache suffices.
            first.write_text("no relevant source\n")
            second.write_text("STOP HIGH\n")
            refreshed = request("refresh")[0]
            changed = run(refreshed["revision"])
            self.assertEqual(summary(changed)["stats"]["query_cache_hits"], 0)
            self.assertIn("src/b.txt", paths(changed))
            # Next refresh changes one file; the unchanged outcome is reused,
            # but provenance describes the newly published snapshot.
            first.write_text("new irrelevant source\n")
            refreshed = request("refresh")[0]
            changed = run(refreshed["revision"])
            self.assertEqual(summary(changed)["stats"]["file_evaluation_cache_hits"], 1)
            self.assertTrue(
                all(
                    row["source"]["snapshot"] == refreshed["revision"]
                    for row in changed
                    if row["type"] == "match"
                )
            )
            # Auth, policy, output, budget, and explicit bypass changes cannot
            # retrieve an incompatible complete-result entry.
            for flags in (
                ["--only=STOP"],
                ["--before-context=1"],
                ["--max-regions=1"],
                ["--no-cache"],
            ):
                rows = run(refreshed["revision"], flags)
                self.assertFalse(
                    any(row["type"] == "workspace_error" for row in rows), (flags, rows)
                )
                stats = next(row["stats"] for row in rows if row["type"] == "summary")
                self.assertEqual(stats["query_cache_hits"], 0)

    def test_workspace_trim_releases_optional_state_preserves_snapshot_and_invalidation(
        self,
    ):
        path = self.write("src/a.txt", "STOP HIGH\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--max-result-files=1",
            "--threads=2",
        ]
        with self.workspace("src") as (ready, request):

            def run():
                rows = request("search", revision=ready["revision"], args=args)
                self.assertEqual(rows[-1]["exit_code"], 0, rows)
                return next(row for row in rows if row["type"] == "summary")

            run()
            self.assertEqual(run()["stats"]["query_cache_hits"], 1)
            path.unlink()
            trimmed = request("trim")[0]
            self.assertEqual(trimmed["type"], "workspace_trimmed")
            self.assertEqual(trimmed["retained_cache_bytes"], 0)
            self.assertGreater(trimmed["released_cache_bytes"], 0)
            self.assertEqual(trimmed["revision"], ready["revision"])
            after = run()
            self.assertEqual(after["stats"]["query_cache_hits"], 0)
            self.assertEqual(after["requests"], 0)
            self.assertEqual(run()["stats"]["query_cache_hits"], 1)
            request("invalidate")
            request("trim")
            self.assertEqual(
                request("search", revision=ready["revision"], args=args)[0]["message"],
                "WorkspaceInvalidated",
            )

    def test_workspace_partial_results_are_never_complete_cache_hits(self):
        self.write("src/a.txt", "STOP\n" * 8)
        args = [
            *self.decision_args(),
            "--no-refine",
            "--unit=line",
            "--max-regions=1",
            "--max-result-files=1",
            "--threads=1",
        ]
        with self.workspace("src") as (ready, request):
            for _ in range(2):
                rows = request("search", revision=ready["revision"], args=args)
                self.assertEqual(rows[-1]["exit_code"], 2)
                summary = next(row for row in rows if row["type"] == "summary")
                self.assertFalse(summary["stats"]["complete"])
                self.assertEqual(summary["stats"]["query_cache_hits"], 0)

    def test_workspace_complete_result_expires_with_older_rejected_evidence(self):
        self.write("src/a.txt", "STOP HIGH\n")
        self.write("src/b.txt", "irrelevant\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--unit=line",
            "--threads=1",
            "--cache-dir=scores",
            "--cache-ttl=10",
            "--max-result-files=1",
        ]
        self.raw_cli(*args, "src")
        now = int(time.time())
        rejected = 0
        for path in (self.root / "scores").glob("batch-v10-*"):
            data = read_batch(path)
            for i, score in enumerate(data["scores"]):
                if score is not None and score < 0.5:
                    data["written"][i] = now - 8
                    rejected += 1
            write_batch(path, data)
        self.assertGreater(rejected, 0)
        with self.workspace("src") as (ready, request):

            def run():
                rows = request("search", revision=ready["revision"], args=args)
                self.assertEqual(rows[-1]["exit_code"], 0, rows)
                return next(row for row in rows if row["type"] == "summary")

            first = run()
            self.assertEqual(first["requests"], 0)
            self.assertEqual(run()["stats"]["query_cache_hits"], 1)
            time.sleep(2.1)
            # The selected file is fresh. The rejected file's earlier expiry
            # must invalidate the complete result and force reconsideration.
            self.assertEqual(run()["stats"]["query_cache_hits"], 0)

    def test_workspace_removed_expired_evidence_preserves_fresh_survivor_index(self):
        rejected = self.write("src/a.txt", "irrelevant\n")
        self.write("src/z.txt", "STOP HIGH\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--unit=line",
            "--threads=1",
            "--cache-dir=scores",
            "--cache-ttl=10",
            "--max-result-files=1",
        ]
        self.raw_cli(*args, "src")
        aged = 0
        for path in (self.root / "scores").glob("batch-v10-*"):
            data = read_batch(path)
            for i, score in enumerate(data["scores"]):
                if score is not None and score < 0.5:
                    data["written"][i] = int(time.time()) - 8
                    aged += 1
            write_batch(path, data)
        self.assertGreater(aged, 0)
        with self.workspace("src") as (ready, request):
            handle = request("register", args=args)[0]["query_handle"]
            first = request("search", revision=ready["revision"], query_handle=handle)
            token = next(
                r["result_token"] for r in first if r["type"] == "result_token"
            )
            time.sleep(2.1)
            rejected.unlink()
            changed = request("refresh")[0]
            rows = request(
                "search",
                revision=changed["revision"],
                query_handle=handle,
                if_result_token=token,
                delta=True,
            )
            self.assertEqual(rows[-1]["exit_code"], 0, rows)
            summary = next(r for r in rows if r["type"] == "summary")
            self.assertEqual(summary["requests"], 0, summary)
            self.assertEqual(summary["stats"]["incremental_cache_hits"], 1, summary)
            self.assertEqual(
                summary["stats"]["incremental_files_evaluated"], 0, summary
            )
            self.assertTrue(any(r["type"] == "workspace_delta" for r in rows), rows)
            self.assertFalse(any(r["type"] == "match" for r in rows), rows)

    def test_workspace_live_cached_outcomes_and_no_cache_bypasses(self):
        self.write("src/a.txt", "STOP HIGH\n")
        self.write("src/b.txt", "irrelevant\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--max-result-files=1",
            # A cache-hit contract must not depend on requests finishing in
            # the same wall-clock second on a loaded CI worker.
            "--cache-ttl=3600",
            "--threads=1",
        ]
        with self.workspace("src") as (ready, request):

            def run(extra=()):
                rows = request(
                    "search", revision=ready["revision"], args=[*args, *extra]
                )
                return next(row for row in rows if row["type"] == "summary")

            self.assertGreater(run()["requests"], 0)
            warm = run()
            self.assertEqual(warm["stats"]["query_cache_hits"], 1, warm)
            self.assertEqual(warm["requests"], 0, warm)
            for _ in range(2):
                bypass = run(["--no-cache"])
                self.assertGreater(bypass["requests"], 0, bypass)
                self.assertEqual(bypass["stats"]["query_cache_hits"], 0, bypass)
                self.assertEqual(
                    bypass["stats"]["file_evaluation_cache_hits"], 0, bypass
                )

    def test_workspace_cached_outcomes_expire(self):
        self.write("src/a.txt", "STOP HIGH\n")
        self.write("src/b.txt", "irrelevant\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--max-result-files=1",
            "--cache-ttl=1",
            "--threads=1",
        ]
        with self.workspace("src") as (ready, request):

            def run(extra=()):
                rows = request(
                    "search", revision=ready["revision"], args=[*args, *extra]
                )
                return rows, next(row for row in rows if row["type"] == "summary")

            run()
            # Expiration is a minimum-age assertion. Unlike a warm-hit
            # assertion, extra scheduler delay cannot invalidate it.
            time.sleep(1.1)
            rows, summary = run(["--cached-only"])
            self.assertEqual(rows[-1]["exit_code"], 2)
            self.assertEqual(summary["requests"], 0)
            self.assertEqual(summary["stats"]["query_cache_hits"], 0)
            self.assertGreater(run()[1]["requests"], 0)

    def test_workspace_conditional_results_are_scoped_and_replayed_ids_are_fresh(self):
        path = self.write("src/a.txt", "STOP HIGH\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--max-result-files=1",
            "--json-compact",
        ]
        with self.workspace("src") as (ready, request):

            def run(**extra):
                rows = request("search", revision=ready["revision"], args=args, **extra)
                self.assertEqual(rows[-1]["exit_code"], 0, rows)
                return rows

            first = run()
            token = next(
                row["result_token"] for row in first if row["type"] == "result_token"
            )
            second = run()
            self.assertNotEqual(
                next(row["file_id"] for row in first if row["type"] == "begin"),
                next(row["file_id"] for row in second if row["type"] == "begin"),
            )
            unchanged = run(if_result_token=token)
            self.assertTrue(
                any(row["type"] == "workspace_unchanged" for row in unchanged)
            )
            self.assertFalse(
                any(
                    row["type"] in ("begin", "match", "file", "result_token")
                    for row in unchanged
                )
            )
            summary = next(row for row in unchanged if row["type"] == "summary")
            self.assertEqual(summary["requests"], 0)
            self.assertEqual(summary["stats"]["query_cache_hits"], 1)
            self.assertTrue(
                any(row["type"] == "match" for row in run(if_result_token="0" * 64))
            )
            self.assertEqual(
                request(
                    "search",
                    revision=ready["revision"],
                    args=args,
                    if_result_token="bad",
                )[0]["message"],
                "InvalidResultToken",
            )
            path.write_text("STOP HIGH new\n")
            ready = request("refresh")[0]
            changed = run(if_result_token=token)
            self.assertFalse(
                any(row["type"] == "workspace_unchanged" for row in changed)
            )
            self.assertTrue(any(row["type"] == "match" for row in changed))
            request("trim")
            self.assertFalse(
                any(
                    row["type"] == "workspace_unchanged"
                    for row in run(if_result_token=token)
                )
            )

    def test_workspace_presentation_changes_reuse_file_evidence(self):
        self.write("src/a.txt", "prefix\nSTOP HIGH\nsuffix\n")
        self.write("src/b.txt", "noise\n")
        args = [
            *self.decision_args(),
            "--no-refine",
            "--unit=line",
            "--max-result-files=1",
            "--threads=2",
        ]
        with self.workspace("src") as (ready, request):

            def run(extra=()):
                rows = request(
                    "search", revision=ready["revision"], args=[*args, *extra]
                )
                self.assertEqual(rows[-1]["exit_code"], 0, rows)
                return rows, next(row for row in rows if row["type"] == "summary")

            run()
            for extra in (
                ["--before-context=1"],
                ["--max-result-files=2"],
                ["--json-compact"],
            ):
                rows, summary = run(extra)
                self.assertEqual(summary["requests"], 0)
                self.assertEqual(summary["stats"]["query_cache_hits"], 0)
                self.assertEqual(summary["stats"]["file_evaluation_cache_hits"], 2)
            rows, summary = run(["--only=STOP"])
            self.assertEqual(summary["stats"]["file_evaluation_cache_hits"], 0)

    def test_workspace_watched_refresh_changes_discovery_replacements_and_forced_rescan(
        self,
    ):
        a = self.write("src/a.txt", "old source\n")
        self.write("src/b.txt", "unchanged\n")
        with self.workspace("--workspace-watch", "src") as (ready, request):
            refreshed = request("refresh")[0]
            if refreshed["source_bytes_reused"] == 0:
                self.skipTest(
                    "native watcher unavailable; conservative fallback remains active"
                )
            self.assertEqual(refreshed["source_bytes_read"], 0)
            self.assertEqual(refreshed["source_bytes_reused"], ready["bytes"])
            a.write_text("new source contents\n")
            changed = request("refresh")[0]
            self.assertEqual(changed["source_bytes_read"], len(a.read_bytes()))
            self.assertGreater(changed["source_bytes_reused"], 0)
            forced = request("refresh", force_rescan=True)[0]
            self.assertEqual(forced["source_bytes_read"], forced["bytes"])
            self.assertEqual(forced["source_bytes_reused"], 0)
            self.assertEqual(request("refresh")[0]["source_bytes_read"], 0)
            replacement = self.write("src/.replacement", "replacement source\n")
            os.replace(replacement, a)
            self.assertEqual(
                request("refresh")[0]["source_bytes_read"], len(a.read_bytes())
            )
            self.write("src/.ignore", "b.txt\n")
            self.write("src/c.txt", "new eligible file\n")
            discovery = request("refresh")[0]
            self.assertEqual(discovery["files"], 2)
            self.assertEqual(
                discovery["source_bytes_read"], len(b"new eligible file\n")
            )
            request("trim")
            after_trim = request("refresh")[0]
            self.assertEqual(after_trim["source_bytes_read"], after_trim["bytes"])

    def test_workspace_explicit_binary_file_uses_native_input_semantics(self):
        self.write("binary.txt", b"STOP\0tail\n")
        args = [
            *self.decision_args(),
            "--json",
            "--no-cache",
            "--no-refine",
            "--threads=1",
        ]
        ordinary = [
            json.loads(line)
            for line in self.raw_cli(*args, "binary.txt").stdout.splitlines()
        ]
        with self.workspace("binary.txt") as (ready, request):
            rows = request("search", revision=ready["revision"], args=args)
            self.assertEqual(rows[-1]["exit_code"], 0)

            def matches(events):
                return [
                    (row["data"], row["probability"])
                    for row in events
                    if row["type"] == "match"
                ]

            self.assertEqual(matches(rows), matches(ordinary))
            summary = next(row for row in rows if row["type"] == "summary")
            self.assertEqual(
                summary["stats"]["matches"], ordinary[-1]["stats"]["matches"]
            )

    def test_workspace_encoding_and_anchor_replacements_match_native_files(self):
        cases = [
            (b"foo\nfoo\n", ["-P", "--replace=bar", r"\Afoo"]),
            (b"foo\nfoo\n", ["-P", "--multiline", "--replace=bar", r"\Afoo"]),
            (b"foo\r\nfoo\r\n", ["--crlf", "foo"]),
            ("foo\nfoo\n".encode("utf-16"), ["foo"]),
        ]
        for data, flags in cases:
            with self.subTest(flags=flags, data=data):
                self.write("a.txt", data)
                ordinary = [
                    json.loads(line)
                    for line in self.raw_cli(
                        "--json", *flags, "a.txt"
                    ).stdout.splitlines()
                ]
                with self.workspace("a.txt") as (ready, request):
                    rows = request("search", revision=ready["revision"], args=flags)
                    self.assertEqual(rows[-1]["exit_code"], 0)

                    def matches(events):
                        return [
                            (row["data"], row["line_number"], row["text"])
                            for row in events
                            if row["type"] == "match"
                        ]

                    self.assertEqual(matches(rows), matches(ordinary))

    def test_workspace_capture_limits_and_ignore_contract(self):
        self.write("src/.ignore", "ignored.txt\n")
        self.write("src/ignored.txt", "STOP\n")
        self.write("src/keep.txt", "STOP\n")
        with self.workspace("src") as (ready, request):
            self.assertEqual(ready["files"], 1)
            refreshed = request("refresh")[0]
            self.assertEqual(refreshed["revision"], ready["revision"])
            self.assertEqual(refreshed["preparations_built"], 0)
            self.assertEqual(refreshed["preparations_reused"], 0)
        self.raw_cli("workspace", "serve", "--workspace-max-files=0", "src", code=2)
        self.raw_cli("workspace", "serve", "--workspace-memory-limit=1K", "src", code=2)

    def test_provider_concurrency_is_independent_and_reports_transport_cost(self):
        self.server.measure_provider_work = True
        self.server.delay = 0.02
        for i in range(16):
            self.write(f"src/f{i:02}.txt", "STOP HIGH\n")
        args = [
            *self.decision_args(),
            "--json",
            "--no-cache",
            "--no-refine",
            "--max-files=0",
            "--max-requests=unlimited",
            "--threads=8",
            "--decision-batch-wait-ms=0",
            "src",
        ]
        signatures = []
        for lanes in (1, 3):
            self.server.peak = 0
            self.server.requests.clear()
            result = self.raw_cli(*args, f"--decision-concurrency={lanes}")
            rows = [json.loads(row) for row in result.stdout.splitlines()]
            summary = rows[-1]
            self.assertLessEqual(self.server.peak, lanes)
            self.assertEqual(self.server.peak, lanes)
            signatures.append(
                sorted(
                    (
                        json.dumps(r["data"]["path"], sort_keys=True),
                        r["line_number"],
                        r["probability"],
                    )
                    for r in rows
                    if r["type"] == "match"
                )
            )
            bodies = [
                json.dumps(body, separators=(",", ":")).encode()
                for _, _, body in self.server.requests
            ]
            self.assertEqual(summary["requests"], len(bodies))
            self.assertEqual(summary["request_inputs"], 16)
            self.assertEqual(summary["request_bytes"], sum(map(len, bodies)))
            self.assertEqual(summary["peak_request_bytes"], max(map(len, bodies)))
        self.assertEqual(signatures[0], signatures[1])
        self.server.requests.clear()
        self.raw_cli(
            *self.decision_args(),
            "--json",
            "--no-refine",
            "--threads=1",
            "--decision-concurrency=3",
            "src/f00.txt",
        )
        cached = self.raw_cli(
            *self.decision_args(),
            "--json",
            "--no-refine",
            "--threads=1",
            "--decision-concurrency=1",
            "--cached-only",
            "--max-requests=0",
            "src/f00.txt",
        )
        summary = json.loads(cached.stdout.splitlines()[-1])
        self.assertEqual(
            (summary["requests"], summary["request_bytes"], summary["request_inputs"]),
            (0, 0, 0),
        )
        self.raw_cli("--decision-concurrency=257", "STOP", "src", code=2)

    def test_shared_decision_context_matches_legacy(self):
        self.write(
            "context.py",
            "def retry():\n    unrelated = 1\n    # STOP retries\n    return unrelated\n",
        )
        args = [*self.decision_args(), "--no-cache", "--refine", "context.py"]
        legacy = self.raw_cli(*args)
        self.server.requests.clear()
        shared = self.raw_cli(*args, "--decision-context=shared-v1")
        self.assertEqual(shared.stdout, legacy.stdout)
        batches = [
            body
            for _, _, body in self.server.requests
            if any(x["id"].startswith("refine-") for x in body.get("inputs", []))
        ]
        self.assertTrue(batches)
        body = batches[0]
        self.assertEqual(body["context_version"], 1)
        self.assertEqual(len(body["contexts"]), 1)
        self.assertEqual({x["context_index"] for x in body["inputs"]}, {0})
        self.assertTrue(all("CONTEXT region" not in x["input"] for x in body["inputs"]))

    def test_declaration_regions_refine_to_independently_scored_lines(self):
        self.write(
            "retry.py",
            "def retry():\n    unrelated = 1\n    # STOP retries\n    return unrelated\n",
        )
        result = self.raw_cli(*self.decision_args(), "--no-cache", "--json", "retry.py")
        events = [json.loads(x) for x in result.stdout.splitlines()]
        self.assertEqual(
            [e["line_number"] for e in events if e["type"] == "match"], [3]
        )
        self.assertGreater(len(self.server.requests), 1)
        self.assertTrue(
            any(
                "refine-" in item["id"]
                for _, _, body in self.server.requests
                for item in body["inputs"]
            )
        )

    def test_discovery_git_config_types_follow_and_sort(self):
        self.write("a.py", "hit\n")
        self.write("b.go", "hit\n")
        self.write("sub/c.py", "hit\n")
        self.write("custom.ignore", "b.go\n")
        self.write(
            ".gitconfig",
            '[core]\nexcludesFile = "' + str(self.root / "custom.ignore") + '"\n',
        )
        self.assertNotIn(b"b.go", self.raw_cli("--files", "--sort", "path", ".").stdout)
        self.assertEqual(
            self.raw_cli("--files", "--sort", "path", "-tpy", ".").stdout,
            b"./a.py\n./sub/c.py\n",
        )
        (self.root / "link.py").symlink_to(self.root / "a.py")
        self.assertIn(b"link.py", self.raw_cli("--files", "-L", ".").stdout)
        self.assertNotIn(
            b"sub/c.py", self.raw_cli("--files", "--max-depth", "1", ".").stdout
        )
        self.assertIn(
            b"sub/c.py", self.raw_cli("--files", "--max-depth", "2", ".").stdout
        )

    def test_nul_paths_counts_buffering_and_json_contract(self):
        self.write("a", "hit hit\nnoise\nhit\n")
        self.assertEqual(self.raw_cli("--files", "-0", "a").stdout, b"a\0")
        self.assertEqual(self.raw_cli("-l0", "hit", "a").stdout, b"a\0")
        self.assertEqual(
            self.raw_cli("--block-buffered", "-c", "hit", "a").stdout, b"2\n"
        )
        self.assertEqual(self.raw_cli("--count-matches", "hit", "a").stdout, b"3\n")
        events = [
            json.loads(row)
            for row in self.raw_cli("--json", "hit", "a").stdout.splitlines()
        ]
        self.assertEqual(
            [row["type"] for row in events],
            ["begin", "match", "match", "end", "summary"],
        )
        self.assertEqual(events[1]["data"]["lines"], {"text": "hit hit\n"})
        self.assertEqual(events[1]["data"]["submatches"][1]["start"], 4)
        self.assertEqual(events[-1]["data"]["stats"]["matches"], 3)
        events = [
            json.loads(row)
            for row in self.raw_cli("--json", "absent", "a", code=1).stdout.splitlines()
        ]
        self.assertEqual([row["type"] for row in events], ["summary"])

    def test_color_contains_native_match_highlighting(self):
        self.write("a", "before hit after\n")
        result = self.raw_cli("--color", "always", "hit", "a")
        self.assertIn(b"\x1b[", result.stdout)
        self.assertIn(b"hit\x1b[0m", result.stdout)

    def test_malformed_and_failed_decisions_are_not_negative_searches(self):
        self.write("a", "STOP\nnoise\n")
        for mode in ["duplicate", "similarity", "out_of_range", "http_error"]:
            with self.subTest(mode=mode):
                self.server.mode = mode
                self.ask("--unit", "line", "a", code=2)


if __name__ == "__main__":
    unittest.main()
