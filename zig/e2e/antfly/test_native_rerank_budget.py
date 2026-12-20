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

"""Implicit cut lifetime when a first page fails during reranking."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    InferenceRerankerServer,
    StandaloneAntflyServer,
    resolve_binary_path,
)

pytestmark = pytest.mark.e2e_resource("antfly_process")


@pytest.mark.parametrize("multi", [False, True], ids=["single", "ndjson"])
def test_failed_first_page_releases_native_capacity(tmp_path, multi):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    config = tmp_path / "retention.json"
    ttl_ms = 300_000
    config.write_text(
        json.dumps(
            {
                "lake_indexes": {
                    "query_cursors": {
                        "background_warming": False,
                        "retention_ms": ttl_ms,
                        "max_native_cuts": 1,
                        "max_durable_native_cuts": 1,
                    }
                }
            }
        )
    )
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, config_path=config)
    failed = True
    table = server.api_url + "/tables/retention"

    def write(rows):
        response = requests.post(
            table + "/batch",
            json={"sync_level": "full_index", "inserts": rows},
            timeout=60,
        )
        assert response.status_code in (200, 201), response.text
        assert response.json()["status"] == "committed", response.text

    def query(payload, *rest):
        if multi:
            return requests.post(
                table + "/query",
                headers={"Content-Type": "application/x-ndjson"},
                data="".join(json.dumps(line) + "\n" for line in (payload, *rest)),
                timeout=60,
            )
        assert not rest
        return requests.post(table + "/query", json=payload, timeout=60)

    def ordered_body(field, **extra):
        return {
            "query": {"match_all": {}},
            "limit": 1,
            "order_by": [{"field": field}],
            **extra,
        }

    def ordered(field, **extra):
        return query(ordered_body(field, **extra))

    def bindings():
        return [
            path
            for path in server.root.rglob("query-cut.json")
            if "native-query-links" in path.parts
        ]

    try:
        response = requests.post(table, json={"num_shards": 1}, timeout=60)
        assert response.ok, response.text

        write(
            {
                "a": {"rank": 1, "text": "alpha Ada Lovelace"},
                "b": {"rank": 2, "text": "beta Ada Lovelace"},
            }
        )
        inference = InferenceRerankerServer()
        try:
            seen = []
            entered = Event()
            release = Event()
            stalled = Event()

            def fail(self):
                self.rfile.read(int(self.headers.get("Content-Length", "0")))
                seen.append(len(bindings()))
                entered.set()
                if not release.wait(20):
                    stalled.set()
                self.send_error(500)

            inference._server.RequestHandlerClass.do_POST = fail
            reranked = {
                "full_text_search": {"query": "text:Lovelace"},
                "limit": 2,
                "fields": ["text"],
                "reranker": {
                    "provider": "antfly",
                    "model": "cross-encoder/ms-marco-MiniLM-L-6-v2",
                    "url": inference.url,
                    "field": "text",
                },
            }
            # One server, a single generation slot and no time for TTL expiry.
            for cycle in range(8):
                seen.clear()
                entered.clear()
                release.clear()
                # Stop the reader after it owns the only allowed generation.
                # Full-index acknowledgments must arrive before we release it.
                with ThreadPoolExecutor(max_workers=1) as pool:
                    if multi:
                        # The failed second line discards the first line's cursor.
                        future = pool.submit(query, ordered_body("_id"), reranked)
                    else:
                        future = pool.submit(
                            query, {**reranked, "order_by": [{"field": "_id"}]}
                        )
                    try:
                        assert entered.wait(10), (
                            "reranker never received the pinned page"
                        )
                        for version in range(cycle * 4, cycle * 4 + 4):
                            write(
                                {
                                    "b": {
                                        "rank": 2,
                                        "text": f"beta {version} Ada Lovelace",
                                    }
                                }
                            )
                            assert len(bindings()) == 1
                            assert not future.done()
                        assert not stalled.is_set(), "held reader blocked publication"
                    finally:
                        release.set()
                    r = future.result(timeout=30)
                assert not stalled.is_set()
                assert seen == [1]
                assert r.status_code == 503
                assert r.json()["code"] == "reranker_temporarily_unavailable"
                assert "remote_snapshot" not in r.text
                assert not bindings(), (
                    "failed first page still owns a linked generation"
                )
        finally:
            inference.stop()
        write({"c": {"rank": 3, "text": "gamma Ada Lovelace"}})
        r = ordered("_id")
        # No TTL wait or retry. The failed page returned no cursor.
        assert r.ok, r.text
        first = r.json()["responses"][0]
        cursor = first["remote_snapshot"]
        assert cursor.startswith("native2:")
        after = first["hits"]["hits"][0]["_sort"]
        write({"d": {"rank": 4, "text": "fourth document"}})

        def retention_markers():
            return {
                path
                for path in server.root.rglob("*")
                if "native-query-links" in path.parts
                and path.suffix in {".pending", ".abandoned", ".retired"}
            }

        previous = retention_markers()
        assert not any(path.suffix == ".retired" for path in previous)
        for _ in range(3):
            exhausted = ordered("_id")
            assert exhausted.status_code == 422, exhausted.text
            assert exhausted.json()["error"] == "query_candidate_budget_exceeded"
            assert retention_markers() <= previous
            assert len(bindings()) == 1
        resumed = ordered("_id", remote_snapshot=cursor, search_after=after, limit=10)
        assert resumed.ok, resumed.text
        assert [h["_id"] for h in resumed.json()["responses"][0]["hits"]["hits"]] == [
            "b",
            "c",
        ]
        failed = False
    finally:
        server.stop(test_failed=failed)
