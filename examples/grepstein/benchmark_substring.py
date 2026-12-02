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

"""Compare two local member-text indexes. Input is a JSON array of published strings.

Use the zig/e2e/antfly Python environment. Each mode gets a fresh server.
Only aggregate measurements are printed.
"""

import argparse
import json
import re
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "zig/e2e/antfly"))
from conftest import StandaloneAntflyServer  # noqa: E402


def trial(binary, texts, literals, substring):
    server = StandaloneAntflyServer(str(binary), "127.0.0.1", 0, storage_engine="local")
    session = requests.Session()
    url = server.api_url + "/tables/bench"
    ordered = {"order_by": [{"field": "_id"}], "limit": len(texts)}

    def post(path, body):
        r = session.post(url + path, json=body, timeout=120)
        r.raise_for_status()
        return r.json()

    def query(body):
        return post("/query", dict(ordered, **body))["responses"][0]

    def sample_memory():
        while not stopped.is_set():
            rss.append(
                int(
                    subprocess.check_output(
                        ["ps", "-o", "rss=", "-p", str(server.proc.pid)]
                    )
                )
            )
            stopped.wait(0.025)

    try:
        mapping = {
            "type": "string",
            "x-antfly-types": ["text", "substring"] if substring else ["text"],
            "x-antfly-analyzer": "simple",
        }
        schema = {
            "default_type": "doc",
            "document_schemas": {
                "doc": {"schema": {"type": "object", "properties": {"text": mapping}}}
            },
        }
        post("", {"num_shards": 1, "schema": schema})
        post(
            "/batch",
            {
                "inserts": {str(i): {"text": v} for i, v in enumerate(texts)},
                "sync_level": "full_index",
            },
        )
        rss = []
        stopped = threading.Event()
        sampler = threading.Thread(target=sample_memory)
        sampler.start()
        start = time.monotonic()
        try:
            post("/indexes/member_text", {"type": "full_text", "field": "text"})
            while True:
                try:
                    r = query(
                        {
                            "full_text_index": "member_text",
                            "full_text_search": {"match_all": {}},
                            "fields": ["_id"],
                        }
                    )
                    if len(r["hits"]["hits"]) == len(texts):
                        break
                except requests.HTTPError as e:
                    if e.response.status_code != 503:
                        raise
                if time.monotonic() - start > 90:
                    raise TimeoutError(
                        "selected index did not publish all sample members"
                    )
                time.sleep(0.05)
        finally:
            stopped.set()
            sampler.join()
        elapsed = time.monotonic() - start
        stats = (
            f.stat()
            for p in server.root.rglob("member_text")
            if p.is_dir()
            for f in p.rglob("*")
            if f.is_file()
        )
        # Snapshots and a staged generation can hard-link the same file.
        size = sum({(st.st_dev, st.st_ino): st.st_size for st in stats}.values())
        token = query({"query": {"match_all": {}}, "fields": ["_id"]})[
            "remote_snapshot"
        ]
        inventory = query(
            {"query": {"match_all": {}}, "fields": ["text"], "remote_snapshot": token}
        )["hits"]["hits"]
        assert len(inventory) == len(texts)
        results = {}
        for label, literal in literals.items():
            expected = {
                hit["_id"] for hit in inventory if literal in hit["_source"]["text"]
            }
            times = []
            for _ in range(7):
                start = time.monotonic()
                response = query(
                    {
                        "full_text_index": "member_text",
                        "full_text_search": {"contains": literal, "field": "text"},
                        "execution": {
                            "value_verification": {
                                "allow_scan": not substring,
                                "max_documents": 4096,
                                "max_bytes": 16777216,
                            }
                        },
                        "remote_snapshot": token,
                        "profile": True,
                        "fields": ["_id"],
                    }
                )
                times.append((time.monotonic() - start) * 1000)
                assert response["remote_snapshot"] == token
                hits = response["hits"]["hits"]
                assert (
                    len(hits) == len(expected) and {h["_id"] for h in hits} == expected
                )
                metrics = response["profile"]["value_verification"]
                assert bool(metrics["plans"][0]["candidate_field"]) == substring
                if len(times) == 1:
                    verified = metrics["documents"]
            results[label] = {
                "matches": len(expected),
                "first_verified": verified,
                "first_ms": round(times[0], 2),
                "warm_ms": round(statistics.median(times[1:]), 2),
            }
        return {
            "mode": "substring" if substring else "lexical",
            "members": len(texts),
            "index_bytes": size,
            "build_ms": round(1000 * elapsed),
            "peak_process_rss_kib": max(rss),
            "queries": results,
        }
    finally:
        session.close()
        server.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("texts", type=Path)
    args = parser.parse_args()
    texts = json.loads(args.texts.read_text())
    if (
        not isinstance(texts, list)
        or not 1 <= len(texts) <= 100
        or not all(isinstance(t, str) and t for t in texts)
    ):
        parser.error("supply 1–100 nonempty published strings")
    # Rank tokens by member frequency in one pass. The independent snapshot
    # oracle below measures actual substring matches for the selected probes.
    counts = Counter(
        word for text in texts for word in set(re.findall(r"[A-Za-z0-9]{3,}", text))
    )
    if not counts:
        parser.error("sample needs an indexable ASCII literal")
    rare = min(counts, key=lambda w: (counts[w], not any(c.isdigit() for c in w), w))
    common = max(counts, key=lambda w: (counts[w], w))
    miss = "AbsentMarkerQzx5558113"
    suffix = 0
    while any(miss in text for text in texts):
        miss = f"AbsentMarkerQzx5558113_{suffix}"
        suffix += 1
    literals = {"rare": rare, "common": common, "miss": miss}
    for substring in (False, True, True, False):
        print(
            json.dumps(trial(args.binary.resolve(), texts, literals, substring)),
            flush=True,
        )
