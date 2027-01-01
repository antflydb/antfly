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

"""Grouped producers advance through the public embedded API without waiting writes."""

from __future__ import annotations

import base64
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import antfly_embedded as af


@pytest.mark.parametrize("storage", [af.Storage.LITE, af.Storage.DIRECTORY])
@pytest.mark.parametrize("child", [False, True], ids=["root", "table"])
@pytest.mark.parametrize("completion", ["background", "idle", "visibility", "overlap"])
def test_grouped_sources_drive_downstream_graph(
    require_native, tmp_path, storage, child, completion, background_progress_deadline
):
    inputs = []
    errors = []
    provider_started = threading.Event()
    provider_release = threading.Event()
    if completion != "overlap":
        provider_release.set()

    class Generator(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                prompt = json.loads(request["messages"][1]["content"])
                items = []
                for item in prompt["items"]:
                    text = item["input"]
                    inputs.append(text)
                    name = "Carol" if "turn-two" in text else "Ada"
                    items.append(
                        {
                            "item": item["id"],
                            "value": {
                                "entities": [{"id": "person", "text": name, "label": "concept"}],
                                "relations": [],
                            },
                        }
                    )
                provider_started.set()
                if not provider_release.wait(10):
                    raise TimeoutError("review regression did not release the grouped provider")
                response = {
                    "choices": [
                        {
                            "message": {
                                "tool_calls": [
                                    {
                                        "id": "group-output",
                                        "type": "function",
                                        "function": {
                                            "name": "antfly_output",
                                            "arguments": json.dumps({"items": items}),
                                        },
                                    }
                                ]
                            },
                            "finish_reason": "tool_calls",
                        }
                    ],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 10},
                }
                raw = json.dumps(response).encode()
                self.send_response(200)
            except Exception as exc:
                errors.append(exc)
                raw = json.dumps({"error": repr(exc)}).encode()
                self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Generator)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        options = af.OpenOptions(storage=storage, profile=af.Profile.NATIVE, generated_enrichment_replay=True)
        path = tmp_path / ("groups.aflite" if storage == af.Storage.LITE else "groups")
        opener = af.create_with_options if storage == af.Storage.LITE else af.open_with_options
        with opener(path, options) as db:
            db.create_table("concepts", {})
            if child:
                db.create_table("history", {})
            table = db.open_table("history") if child else db
            try:
                table.add_enrichment(
                    {
                        "name": "turns",
                        "kind": "group",
                        "source": {
                            "group_by": "thread_id",
                            "order_by": "ordinal",
                            "segment_by": "turn_id",
                            "field": "text",
                            "filter": {"term": {"speaker": ["user", "assistant"]}},
                        },
                    }
                )
                table.add_enrichment(
                    {
                        "name": "turn_concepts",
                        "kind": "asset",
                        "source_artifact_name": "turns",
                        "content_type": "application/json",
                        "producer": {
                            "type": "generator",
                            "config": {
                                "generator": {
                                    "provider": "openai",
                                    "api_key": "fixture",
                                    "model": "gpt-4.1",
                                    "url": f"http://127.0.0.1:{server.server_port}/v1",
                                },
                                "output_schema": {
                                    "type": "object",
                                    "properties": {
                                        "entities": {
                                            "type": "array",
                                            "items": {
                                                "type": "object",
                                                "properties": {
                                                    "id": {"type": "string"},
                                                    "text": {"type": "string"},
                                                    "label": {"type": "string"},
                                                },
                                                "required": ["id", "text", "label"],
                                                "additionalProperties": False,
                                            },
                                        },
                                        "relations": {
                                            "type": "array",
                                            "items": {
                                                "type": "object",
                                                "properties": {
                                                    "source": {"type": "string"},
                                                    "target": {"type": "string"},
                                                    "type": {"type": "string"},
                                                },
                                                "required": ["source", "target", "type"],
                                                "additionalProperties": False,
                                            },
                                        },
                                    },
                                    "required": ["entities", "relations"],
                                    "additionalProperties": False,
                                },
                            },
                        },
                    }
                )
                table.add_index(
                    {
                        "name": "turn_graph",
                        "kind": "graph",
                        "source": {
                            "artifact": "turn_concepts",
                            "format": "extraction_relation",
                            "path": "$.relations[*]",
                            "mention_edge_type": "about",
                            "nodes": {"source": "thread/{{_doc.value._group_key}}", "target": "{{_item.target}}"},
                            "edge": {"type": "{{ _item.type }}", "edge_id": "{{_doc.key}}:{{_item.type}}"},
                            "context": {"doc_fields": ["_group_key", "_segment_key"]},
                        },
                        "edge_types": [{"name": "about"}],
                        "resolvers": [
                            {
                                "name": "concepts",
                                "table": "concepts",
                                "promote": True,
                                "source_artifact": "turn_concepts",
                                "resolution_artifact": "resolved",
                                "key_template": "concept/{{ uslug _entity.text }}",
                                "config_generation": 1,
                            }
                        ],
                    }
                )
                rows = {
                    "one": {"thread_id": "t1", "turn_id": "u1", "ordinal": 1, "speaker": "user", "text": "turn-one"},
                    "two": {"thread_id": "t1", "turn_id": "u1", "ordinal": 2, "speaker": "assistant", "text": "answer"},
                    "tool": {
                        "thread_id": "t1",
                        "turn_id": "u1",
                        "ordinal": 3,
                        "speaker": "tool",
                        "text": "excluded-tool",
                    },
                    "three": {"thread_id": "t1", "turn_id": "u2", "ordinal": 4, "speaker": "user", "text": "turn-two"},
                }
                table.batch_json(
                    {"inserts": rows, "sync_level": "enrichments" if completion == "visibility" else "write"}
                )
                if completion == "overlap":
                    # The connection's background owner has claimed a group
                    # and published producer rows. Hold its provider response
                    # until the foreground starts waiting on that same debt.
                    assert provider_started.wait(10), table.pending_work_stats()
                    release = threading.Timer(0.5, provider_release.set)
                    started = time.monotonic()
                    release.start()
                    try:
                        table.batch_json(
                            {
                                "inserts": {"tool": {**rows["tool"], "text": "updated-tool"}},
                                "sync_level": "enrichments",
                            }
                        )
                    finally:
                        provider_release.set()
                        release.join()
                    # A different worker identity waits for the old owner's
                    # 30-second lease, even though inference takes 0.5 seconds.
                    assert time.monotonic() - started < 10
                if completion == "idle":
                    table.run_until_idle()
                deadline = background_progress_deadline()
                while True:
                    try:
                        edges = table.edges("turn_graph", "thread/t1", "about", 0)
                    except af.BusyError as exc:
                        # A background producer may still own the apply lock
                        # or be proving the source coverage for this graph.
                        # After an explicit drain the very first read must work.
                        if completion == "idle" or not str(exc).endswith(("ReadUnavailable", "IndexRebuilding")):
                            raise
                        if deadline.expired(table.pending_work_stats(), completed=0):
                            raise
                    else:
                        if completion == "idle" or len(edges) == 2:
                            break
                        if deadline.expired(table.pending_work_stats(), completed=len(edges)):
                            break
                    time.sleep(0.1)
                assert not errors, errors
                assert len(edges) == 2, (edges, inputs, table.pending_work_stats())
                assert {base64.b64decode(edge["target_b64"]).decode() for edge in edges} == {
                    "concept/ada",
                    "concept/carol",
                }
                if completion == "idle":
                    with db.open_table("concepts") as concepts:
                        assert concepts.get_raw("concept/ada")
                        assert concepts.get_raw("concept/carol")
                    assert not table.pending_work_stats()["promotion"]["blocked"]
                assert any("turn-one" in text and "answer" in text for text in inputs), inputs
                assert any("turn-two" in text for text in inputs), inputs
                assert all("excluded-tool" not in text for text in inputs), inputs
            finally:
                if child:
                    table.close()
        # A reopened native handle must restore the producer before consuming
        # a new group revision, including a directory-backed child namespace.
        with af.open_with_options(path, options) as reopened:
            table = reopened.open_table("history") if child else reopened
            try:
                table.batch_json(
                    {"inserts": {"three": {**rows["three"], "text": "turn-two after-reopen"}}, "sync_level": "write"}
                )
                table.run_until_idle()
                edges = table.edges("turn_graph", "thread/t1", "about", 0)
                assert len(edges) == 2, (edges, inputs, table.pending_work_stats())
                with reopened.open_table("concepts") as concepts:
                    assert concepts.get_raw("concept/ada")
                    assert concepts.get_raw("concept/carol")
                assert not table.pending_work_stats()["promotion"]["blocked"]
                assert any("after-reopen" in text for text in inputs), inputs
                assert not errors, errors
            finally:
                if child:
                    table.close()
    finally:
        provider_release.set()
        server.shutdown()
        server.server_close()
        thread.join()
