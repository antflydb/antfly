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

"""Compare embedded directory primary I/O and optionally verify a stopped key rotation."""

import argparse
import hashlib
import json
import random
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import antfly_embedded as af


def write_keyring(path, key_id):
    path.write_text(
        json.dumps(
            {"active": key_id, "keys": [{"id": key_id, "key": secrets.token_hex(32)}]}
        )
    )
    path.chmod(0o600)
    return path


def inventory(root):
    files = {}
    for path in root.rglob("*"):
        if path.is_file():
            with path.open("rb") as stream:
                files[path.relative_to(root)] = hashlib.file_digest(
                    stream, "sha256"
                ).digest()
    return files


def verify_lookups(db, probes):
    for key, expected in probes:
        if db.lookup(key)["value"] != expected:
            raise ValueError(f"lookup failed for {key}")


def verify_searches(db, probes):
    for key, term in probes:
        result = db.search(
            {"full_text_search": {"match": term, "field": "term"}, "limit": 2}
        )
        hits = result["responses"][0]["hits"]["hits"]
        if [hit["_id"] for hit in hits] != [key]:
            raise ValueError(f"full-text search failed for {key}")


def trial(root, managed, batches, probes, binary, repeat_reads, search_probes):
    db_path = root / "db"
    options = {"storage": af.Storage.DIRECTORY}
    owner = "perf-fixture-1"
    if managed:
        options.update(
            directory_keyring=write_keyring(root / "writer.json", "writer"),
            directory_owner=owner,
        )
    start = time.monotonic_ns()
    with af.open(db_path, **options) as db:
        opened = time.monotonic_ns()
        if search_probes:
            db.add_index(
                {
                    "name": "full_text_index_v0",
                    "type": "full_text",
                    "config_json": {"field": "term"},
                }
            )
        for batch in batches:
            db.batch_json({"inserts": batch})
    closed = time.monotonic_ns()
    size = sum(p.stat().st_size for p in db_path.rglob("*") if p.is_file())
    read_start = time.monotonic_ns()
    with af.open(db_path, mode=af.OpenMode.READONLY, **options) as db:
        reader_ready = time.monotonic_ns()
        verify_lookups(db, probes)
        read_end = time.monotonic_ns()
        if repeat_reads:
            for _ in range(repeat_reads):
                verify_lookups(db, probes)
            repeat_end = time.monotonic_ns()
        if search_probes:
            search_start = time.monotonic_ns()
            verify_searches(db, search_probes)
            search_end = time.monotonic_ns()
            verify_searches(db, search_probes)
            search_repeat_end = time.monotonic_ns()
    result = {
        "create_ms": (opened - start) / 1e6,
        "write_close_ms": (closed - opened) / 1e6,
        "reopen_ms": (reader_ready - read_start) / 1e6,
        "lookup_ms": (read_end - reader_ready) / 1e6,
        "bytes": size,
    }
    if search_probes:
        result["first_searches_ms"] = (search_end - search_start) / 1e6
        result["repeat_searches_ms"] = (search_repeat_end - search_end) / 1e6
    if repeat_reads:
        result["repeat_lookup_ms_per_pass"] = (
            (repeat_end - read_end) / 1e6 / repeat_reads
        )
    if binary and managed:
        before = inventory(db_path)
        recovery = write_keyring(root / "recovery.json", "recovery")
        rotation_start = time.monotonic_ns()
        subprocess.run(
            [
                binary,
                "storage",
                "rewrap-directory-primary",
                db_path,
                owner,
                options["directory_keyring"],
                recovery,
            ],
            check=True,
            stdout=sys.stderr,
        )
        result["rewrap_ms"] = (time.monotonic_ns() - rotation_start) / 1e6
        after = inventory(db_path)
        changed = {
            p for p in before.keys() | after.keys() if before.get(p) != after.get(p)
        }
        if changed != {Path("directory.key")}:
            raise ValueError(f"unexpected rotation inventory changes: {changed}")
        options["directory_keyring"].unlink()
        options["directory_keyring"] = recovery
        with af.open(db_path, mode=af.OpenMode.READONLY, **options) as db:
            verify_lookups(db, probes)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--value-bytes", type=int, default=512)
    parser.add_argument("--lookups", type=int, default=128)
    parser.add_argument(
        "--searches",
        type=int,
        default=0,
        help="verify this many unique full-text queries twice after reopen",
    )
    parser.add_argument("--trials", type=int, default=6)
    parser.add_argument(
        "--repeat-reads",
        type=int,
        default=0,
        help="additional passes over the same keys after reopen",
    )
    parser.add_argument(
        "--binary", type=Path, help="also time and verify a CLI wrapping-key rotation"
    )
    parser.add_argument(
        "--work-dir", type=Path, help="parent filesystem for disposable databases"
    )
    args = parser.parse_args()
    if args.repeat_reads < 0:
        parser.error("--repeat-reads must be nonnegative")
    if (
        min(args.rows, args.value_bytes, args.trials, args.lookups) < 1
        or args.lookups > args.rows
    ):
        parser.error("sizes must be positive and lookups must fit the row count")
    if not 0 <= args.searches <= args.rows:
        parser.error("searches must be between zero and the row count")
    rng = random.Random(2008)
    items = [
        (f"key-{i:05}", {"value": rng.randbytes(args.value_bytes).hex()})
        for i in range(args.rows)
    ]
    search_probes = []
    if args.searches:
        for i, (_, doc) in enumerate(items):
            doc["term"] = f"uniquesearchterm{i:06d}"
        search_probes = [
            (key, doc["term"]) for key, doc in rng.sample(items, args.searches)
        ]
    batches = [dict(items[i : i + 32]) for i in range(0, len(items), 32)]
    probes = [(key, doc["value"]) for key, doc in rng.sample(items, args.lookups)]
    results = {"plain": [], "managed": []}
    for repetition in range(args.trials):
        for mode in (
            ("plain", "managed") if repetition % 2 == 0 else ("managed", "plain")
        ):
            with tempfile.TemporaryDirectory(dir=args.work_dir) as directory:
                results[mode].append(
                    trial(
                        Path(directory).resolve(),
                        mode == "managed",
                        batches,
                        probes,
                        args.binary,
                        args.repeat_reads,
                        search_probes,
                    )
                )
    for mode, trials in results.items():
        print(
            json.dumps(
                {
                    "mode": mode,
                    "trials": trials,
                    "median": {
                        key: statistics.median(row[key] for row in trials)
                        for key in trials[0]
                    },
                }
            )
        )


if __name__ == "__main__":
    main()
