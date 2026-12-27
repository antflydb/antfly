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

"""Measure full-text handoff under concurrent search using a disposable Docker instance.

    python3 scripts/bench/text_repair.py ghcr.io/antflydb/antfly:v0.3.12
    python3 scripts/bench/text_repair.py IMAGE --binary zig/zig-out/bin/antfly --vectors

The optional binary must be a Linux executable matching the image architecture.
Uses synthetic rows only. Exit nonzero for search failures or hidden merge timeouts.
"""

import argparse
import concurrent.futures
import json
import math
import pathlib
import subprocess
import threading
import time
import urllib.request


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def schema(sorted_index):
    number = {"type": "integer", "x-antfly-field": {"type": "number", "sortable": True}}
    keyword = {"type": "string", "x-antfly-field": {"type": "keyword"}}
    fields = {
        "body": {"type": "string", "x-antfly-field": {"type": "text"}},
        "tenant": keyword,
        "collection_code": keyword,
        "review_band": number,
    }
    result = {
        "default_type": "default",
        "document_schemas": {
            "default": {
                "schema": {
                    "type": "object",
                    "additionalProperties": True,
                    "properties": fields,
                }
            }
        },
    }
    if sorted_index:
        fields["retention_years"] = {
            "type": "integer",
            "x-antfly-field": {
                **number["x-antfly-field"],
                "missing_null_policy": "nulls_ordered",
            },
        }
        result["index_sort"] = [
            {"field": "retention_years", "order": "asc"},
            {"field": "_id", "order": "asc"},
        ]
    return result


def latencies(seconds):
    values = sorted(seconds)
    if not values:
        return {"count": 0}
    return {
        "count": len(values),
        **{
            f"p{p}_ms": round(1000 * values[math.ceil(p * len(values) / 100) - 1], 2)
            for p in (50, 95, 99, 100)
        },
    }


def measure(url, rows, vectors):
    def request(method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            url + "/db/v1/" + path,
            data,
            {"Content-Type": "application/json"},
            method=method,
        )
        with urllib.request.urlopen(req, timeout=180) as response:
            return json.loads(response.read() or b"{}")

    for _ in range(120):
        try:
            request("GET", "tables")
            break
        except OSError:
            time.sleep(0.25)
    else:
        raise TimeoutError("server did not start")
    name = "textpressure"
    table = "tables/" + name
    original = request("POST", table, {"num_shards": 1, "schema": schema(False)})
    if vectors:
        request(
            "POST",
            table + "/indexes/vec",
            {
                "type": "embeddings",
                "dimension": 64,
                "external": True,
                "distance_metric": "cosine",
            },
        )

    def batch(offset, update):
        docs = {}
        for j in range(offset, offset + 128):
            terms = " ".join(str((j * 3137 + i * 17) % 234567) for i in range(200))
            doc = dict(
                extra="",
                tenant="archive",
                page=str(j),
                collection_code="C0",
                body="federal debt " + terms,
            )
            if vectors:
                doc["_embeddings"] = {
                    "vec": [(1 + ((j + 1) * (k + 1)) % 101) / 101 for k in range(64)]
                }
            if update:
                doc["retention_years"] = 5
            docs[str(j)] = doc
        result = request(
            "POST", table + "/batch", {"inserts": docs, "sync_level": "full_index"}
        )
        if result.get("status") != "committed":
            raise RuntimeError(result.get("status"))

    def search(dense):
        start = time.monotonic()
        query = {
            "table": name,
            "limit": 100,
            "fields": ["page"],
            "filter_query": {
                "conjuncts": [
                    {"term": {"tenant": "archive"}},
                    {"term": {"collection_code": "C0"}},
                ]
            },
        }
        if dense:
            query["embeddings"] = {"vec": [0.5] * 64}
        else:
            query["full_text_search"] = {"match": "quarterly debt", "field": "body"}
        response = request("POST", "query", query)["responses"][0]
        if response["status"] != 200:
            raise RuntimeError("search failed")
        hits = response["hits"]["hits"]
        if not hits or any(str(hit["_source"]["page"]) != hit["_id"] for hit in hits):
            raise RuntimeError("missing or mismatched search results")
        return time.monotonic() - start

    load_start = time.monotonic()
    for offset in range(0, rows, 128):
        batch(offset, False)
    load_s = time.monotonic() - load_start
    print(json.dumps({"rows": rows, "vectors": vectors, "load_s": load_s}), flush=True)
    stop = threading.Event()
    samples = []
    skipped = 0

    def read_pair():
        return [search(False)] + ([search(True)] if vectors else [])

    def traffic():
        nonlocal skipped
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            pending = set()
            while not stop.wait(0.5):
                pending = {f for f in pending if not f.done()}
                if len(pending) >= 8:
                    skipped += 1
                    continue
                future = pool.submit(read_pair)
                pending.add(future)
                samples.append(future)

    updates = []
    reader = threading.Thread(target=traffic)
    reader.start()
    try:
        start = time.monotonic()
        target = request("PUT", table + "/schema", schema(True))
        if target["schema"]["version"] == original["schema"]["version"]:
            raise RuntimeError("expected a new full-text generation")
        current = target
        while (
            current.get("migration")
            or current["schema"]["version"] != target["schema"]["version"]
        ):
            if time.monotonic() - start > 3600:
                raise TimeoutError("schema did not publish")
            time.sleep(1)
            current = request("GET", table)
        schema_s = time.monotonic() - start
        print(json.dumps({"schema_s": schema_s}), flush=True)
        for offset in range(0, min(rows, 2048), 128):
            start = time.monotonic()
            batch(offset, True)
            updates.append(time.monotonic() - start)
    finally:
        stop.set()
        reader.join()
    search(False)
    if vectors:
        search(True)
    good = [f.result() for f in samples if f.exception() is None]
    errors = len(samples) - len(good)
    report = {
        "first_update_ms": updates[0] * 1000,
        "updates": latencies(updates),
        "lexical": latencies(s[0] for s in good),
        "search_errors": errors,
        "skipped": skipped,
    }
    if vectors:
        report["dense"] = latencies(s[1] for s in good)
    print(json.dumps(report), flush=True)
    if errors:
        print(
            "First search error", next(f.exception() for f in samples if f.exception())
        )
    return errors == 0 and skipped == 0 and bool(good)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("--binary", type=pathlib.Path)
    parser.add_argument("--vectors", action="store_true")
    parser.add_argument("--rows", type=int, default=49152)
    args = parser.parse_args()
    if args.rows <= 0 or args.rows % 128:
        parser.error("--rows must be a positive multiple of 128")
    options = []
    if args.binary:
        path = args.binary.resolve(strict=True)
        if not path.is_file():
            parser.error("--binary must be a file")
        options = [
            "--mount",
            f"type=bind,source={path},target=/antfly,readonly",
            "--entrypoint",
            "/antfly",
        ]
    cid = docker(
        "run",
        "-d",
        "--cpus",
        "4",
        "--memory",
        "8g",
        "-p",
        "127.0.0.1::8080",
        *options,
        args.image,
        "standalone",
        "--host",
        "0.0.0.0",
        "--health",
        "true",
        "--auth",
        "false",
        "--data-dir",
        "/antflydb",
    )
    try:
        ok = measure(
            "http://" + docker("port", cid, "8080/tcp"), args.rows, args.vectors
        )
    finally:
        try:
            docker("stop", "-t", "35", cid)
            logs = subprocess.check_output(
                ["docker", "logs", cid], stderr=subprocess.STDOUT
            )
            counts = {
                key: logs.count(key.encode())
                for key in ("TextMergeBackpressureTimeout", "shutdown watchdog")
            }
            print(json.dumps(counts), flush=True)
        finally:
            docker("rm", "-fv", cid)
    if not ok or any(counts.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
