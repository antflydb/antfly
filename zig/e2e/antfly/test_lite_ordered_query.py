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

"""Standalone ordered pages and explicit snapshot retention on local and Lite."""

import json
import os

import conftest as harness
import pytest
import requests

ORDER = [{"field": "_id", "desc": False}]
IDS = ["doc/a", "doc/b", "doc/c", "other/d"]


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("storage_engine", ["local", "lite"])
def test_ordered_first_page_on_every_engine(storage_engine, tmp_path):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(
        binary, "127.0.0.1", 0, storage_engine=storage_engine
    )
    failed = True
    try:
        with requests.Session() as session:
            session.headers["Connection"] = "close"

            def post(path, body):
                return session.post(server.api_url + path, json=body, timeout=30)

            def query(body):
                response = post("/tables/docs/query", body)
                assert response.ok, response.text
                result = response.json()["responses"][0]
                if storage_engine == "lite":
                    assert result.get("live_read") is True
                    assert result.get("remote_snapshot") is None
                else:
                    assert result.get("live_read") is None
                    assert result["remote_snapshot"]
                return result

            assert post("/tables/docs", {"num_shards": 1}).ok
            batch = post(
                "/tables/docs/batch",
                {
                    "inserts": {
                        doc_id: {"title": doc_id, "n": index}
                        for index, doc_id in enumerate(reversed(IDS))
                    },
                    # The writer chooses visibility; Lite indexes lag at "write".
                    "sync_level": "full_index",
                },
            )
            assert batch.ok, batch.text

            scan = query({"order_by": ORDER, "limit": 10, "fields": ["title"]})
            hits = scan["hits"]["hits"]
            assert [hit["_id"] for hit in hits] == IDS
            assert [hit["_source"]["title"] for hit in hits] == IDS
            assert hits[0]["_sort"] == ["doc/a"]

            lookup = query(
                {
                    "query": {"doc_id": {"ids": ["doc/c", "doc/a", "missing"]}},
                    "order_by": ORDER,
                    "limit": 3,
                }
            )
            assert [hit["_id"] for hit in lookup["hits"]["hits"]] == ["doc/a", "doc/c"]

            prefix = query(
                {
                    "filter_prefix": "doc/",
                    "query": {
                        "bool": {"must_not": [{"doc_id": {"ids": ["doc/a", "doc/b"]}}]}
                    },
                    "order_by": ORDER,
                    "limit": 1,
                }
            )
            assert [hit["_id"] for hit in prefix["hits"]["hits"]] == ["doc/c"]

            # Grep opts into a stable view and can page across a replacement.
            ordered = {"order_by": ORDER, "limit": 1, "fields": ["title"]}

            def retained_page(**options):
                pinned = session.post(
                    server.api_url + "/tables/docs/query",
                    json={**ordered, **options},
                    headers={"Prefer": "retained-snapshot"},
                    timeout=30,
                )
                assert pinned.ok, pinned.text
                page = pinned.json()["responses"][0]
                assert page["remote_snapshot"] and not page.get("live_read")
                return page

            first = retained_page()
            if storage_engine == "lite":
                images = "**/*.query-pins/*/snapshot.aflite"
                (image,) = server.root.glob(images)
                retained_page()
                (sibling,) = set(server.root.glob(images)) - {image}
                # Each copy-on-write image needs its own redo lock identity.
                assert not image.samefile(sibling)

            assert post(
                "/tables/docs/batch",
                {
                    "inserts": {"doc/b": {"title": "replacement"}},
                    "sync_level": "full_index",
                },
            ).ok
            next_page = dict(
                ordered,
                search_after=first["hits"]["hits"][0]["_sort"],
                remote_snapshot=first["remote_snapshot"],
            )
            continuation = post("/tables/docs/query", next_page)
            assert continuation.ok, continuation.text
            second = continuation.json()["responses"][0]
            assert second["hits"]["hits"][0]["_source"]["title"] == "doc/b"
            fresh = query({"query": {"doc_id": {"ids": ["doc/b"]}}, **ordered})
            assert fresh["hits"]["hits"][0]["_source"]["title"] == "replacement"

            if storage_engine == "lite":
                # Loss of the retained image must never switch the cursor to
                # the replacement row or signal a retryable live storage read.
                hidden = image.with_suffix(".unavailable")
                image.rename(hidden)
                try:
                    lost = post("/tables/docs/query", next_page)
                    assert lost.status_code == 409, lost.text
                    assert lost.json()["error"] == "retained_query_snapshot_unavailable"
                finally:
                    hidden.rename(image)

                updated = retained_page(query={"doc_id": {"ids": ["doc/b"]}})
                assert updated["hits"]["hits"][0]["_source"]["title"] == "replacement"
                (changed,) = set(server.root.glob(images)) - {image, sibling}
                assert not changed.samefile(image)

                # Age one binding while stopped, avoiding a five-minute sleep.
                # Opening the writer must retire only the expired binding.
                server.pause()
                manifest = sibling.with_name("query-cut.json")
                metadata = json.loads(manifest.read_bytes())
                metadata["request"]["expires_ms"] = 1
                manifest.write_text(json.dumps(metadata))
                server.resume()
                query(ordered)
                assert not sibling.parent.exists()
                assert image.exists() and changed.exists()
                # The surviving pin must still be readable after its sibling's
                # image and mutable reader sidecars have been collected.
                resumed = post("/tables/docs/query", next_page)
                assert resumed.ok, resumed.text
                row = resumed.json()["responses"][0]["hits"]["hits"][0]
                assert row["_source"]["title"] == "doc/b"

                from types import SimpleNamespace
                from test_grep_indexed import document, forwarded_scan

                assert post("/tables/grep_files", {"num_shards": 1}).ok

                def publish(b_text, revision):
                    replacement = document("b.txt", b_text)
                    replacement["grep"]["revision"] = revision
                    batch = post(
                        "/tables/grep_files/batch",
                        {
                            "inserts": {
                                "a": document("a.txt", "needle first"),
                                "b": replacement,
                            },
                            "sync_level": "full_index",
                        },
                    )
                    assert batch.ok, batch.text

                publish("needle original", "first-revision")
                result, pages = forwarded_scan(
                    tmp_path,
                    SimpleNamespace(url=server.api_url),
                    "grep_files",
                    lambda: publish("needle replacement", "second-revision"),
                )
                assert result.returncode == 0, result.stderr.decode()
                assert (
                    b"original" in result.stdout and b"replacement" not in result.stdout
                )
                assert pages[1]["search_after"] == ["a"] and pages[1]["remote_snapshot"]

            # A live page has nothing to pin a continuation to.
            cursor = post(
                "/tables/docs/query",
                {"order_by": ORDER, "limit": 1, "search_after": hits[0]["_sort"]},
            )
            assert cursor.status_code == 409, cursor.text

            # The read annotation is selected by the coordinator, never by a
            # caller attempting to turn an ordinary response into a proof.
            spoofed = post(
                "/tables/docs/query",
                {"order_by": ORDER, "_response_live_read": True},
            )
            assert spoofed.status_code == 400, spoofed.text

            # A committed insert can still be absent from Lite's live index.
            # Source cleanup must reconcile primary rows and wait for indexing,
            # rather than treating an empty live query as proof of absence.
            pending = post(
                "/tables/docs/batch",
                {
                    "inserts": {"doc/pending": {"title": "pending"}},
                    "sync_level": "write",
                },
            )
            assert pending.ok, pending.text
            cleanup = session.post(
                server.api_url + "/tables/docs/merge",
                json={
                    "scoped_merge": {
                        "key_range": {"from": "doc/", "to": "doc0"},
                        "records": {},
                        "retain_ids": ["doc/a"],
                        "last_merged_id": "doc/",
                        "delete_missing": True,
                        "sync_level": "full_index",
                    }
                },
                headers={"Content-Type": "application/vnd.antfly.scoped-merge.v1+json"},
                timeout=30,
            )
            assert cleanup.ok, cleanup.text
            assert cleanup.json()["deleted"] == 3
            remaining = query({"order_by": ORDER, "limit": 10})
            assert [hit["_id"] for hit in remaining["hits"]["hits"]] == [
                "doc/a",
                "other/d",
            ]
        failed = False
    finally:
        server.stop(test_failed=failed)
