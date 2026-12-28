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
import base64
import hashlib
import json
import math
import multiprocessing
import os
import random
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from lite_backup_encryption import archive_sha256, generation_guard
from vector_fixture import vector_indexes, vector_request, vector_value, verify_vectors


def create_keyring(path, content):
    # Publish fixture secrets with private permissions from the first write.
    with open(
        path, "xb", opener=lambda name, flags: os.open(name, flags, 0o600)
    ) as ring:
        ring.write(content)
    return path


def write_keyring(path, key_id):
    return create_keyring(
        path,
        json.dumps(
            {"active": key_id, "keys": [{"id": key_id, "key": secrets.token_hex(32)}]}
        ).encode(),
    )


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


def verify_searches(db, probes, latencies=None):
    for key, term in probes:
        if latencies is not None:
            start = time.monotonic_ns()
        result = db.search(
            {"full_text_search": {"match": term, "field": "term"}, "limit": 2}
        )
        if latencies is not None:
            latencies.append(time.monotonic_ns() - start)
        hits = result["responses"][0]["hits"]["hits"]
        if [hit["_id"] for hit in hits] != [key]:
            raise ValueError(f"full-text search failed for {key}")


def storage_options(root, managed, *, create):
    import antfly_embedded as af

    options = {"storage": af.Storage.DIRECTORY}
    if managed:
        ring = root / "writer.json"
        options.update(
            directory_keyring=write_keyring(ring, "writer") if create else ring,
            directory_owner="perf-fixture-1",
        )
    return options


def build(db_path, options, batches, indexed, dimensions=0):
    import antfly_embedded as af

    start = time.monotonic_ns()
    with af.open(db_path, **options) as db:
        opened = time.monotonic_ns()
        if indexed:
            db.add_index(
                {
                    "name": "full_text_index_v0",
                    "type": "full_text",
                    "config_json": {"field": "term"},
                }
            )
        if dimensions:
            for name, (kind, config) in vector_indexes(dimensions).items():
                db.add_index(
                    {"name": name, "kind": kind, "config_json": json.dumps(config)}
                )
            db.add_index({"name": "links", "kind": "graph", "config_json": "{}"})
        for batch in batches:
            db.batch_json({"inserts": batch})
        if indexed or dimensions:
            db.run_until_idle()
    closed = time.monotonic_ns()
    size = sum(p.stat().st_size for p in db_path.rglob("*") if p.is_file())
    return {
        "create_ms": (opened - start) / 1e6,
        "write_close_ms": (closed - opened) / 1e6,
        "bytes": size,
    }


def verified_segments(db, rows):
    # SDK status omits null fields. A complete count alone is insufficient
    # while replay is pending or the index has entered repair.
    indexes = db.status()["stats"]["indexes"]
    (index,) = (item for item in indexes if item["name"] == "full_text_index_v0")
    if (
        index["kind"] != "full_text"
        or index["doc_count"] != rows
        or index["replay_catch_up_required"]
        or index["catch_up_active"]
        or index["replay_applied_sequence"] != index["replay_target_sequence"]
        or index["repair_degraded"]
        or index.get("load_error") is not None
        or index.get("index_repair_id") is not None
        or index["text_active_segments"] < 1
    ):
        raise ValueError(f"incomplete reopened text index: {index}")
    return index["text_active_segments"]


def verify_secondary(db, rows, dimensions):
    verify_vectors(db, rows, dimensions)
    verify_replay(db, rows, ("profiles", "terms", "links"))


def verify_replay(db, rows, names):
    indexes = db.status()["stats"]["indexes"]
    for name in names:
        matches = [item for item in indexes if item["name"] == name]
        if len(matches) != 1:
            raise ValueError(f"incomplete or duplicate secondary index: {name}")
        index = matches[0]
        if (
            index["replay_catch_up_required"]
            or index["catch_up_active"]
            or index["replay_applied_sequence"] != index["replay_target_sequence"]
            or index["repair_degraded"]
            or index.get("load_error") is not None
            or index.get("index_repair_id") is not None
            or (
                name == "links"
                and (
                    index["kind"] != "graph"
                    or index["edge_count"] != rows
                    or index["doc_count"] != rows
                )
            )
        ):
            raise ValueError(f"incomplete reopened secondary index: {index}")


def latency_metrics(prefix, samples):
    samples.sort()
    result = {}
    for percentile in (50, 95, 99):
        rank = math.ceil(len(samples) * percentile / 100)
        result[f"{prefix}_p{percentile}_ms"] = samples[rank - 1] / 1e6
    return result


def directory_key(index):
    return f"key-{index:05}"


def verify_ring_edge(edges, key, i, rows, name, row_key):
    origin = i if name == "outgoing" else (i - 1) % rows
    pair = (row_key(origin).encode(), row_key((origin + 1) % rows).encode())
    if (
        len(edges) != 1
        or edges[0].get("edge_type") != "next"
        or tuple(
            base64.b64decode(edges[0][field], validate=True)
            for field in ("source_b64", "target_b64")
        )
        != pair
    ):
        raise ValueError(f"{name} edge failed for {key}")


def secondary_pass(db, ids, rows, dimensions, name, direction=None, *, exact=False):
    samples = []
    request = (
        vector_request(name, dimensions, exact=exact) if direction is None else None
    )
    for i in ids:
        key = directory_key(i)
        if request:
            query = request(i)
            start = time.monotonic_ns()
            response = db.search(query)
            samples.append(time.monotonic_ns() - start)
            hits = response["responses"][0]["hits"]["hits"]
            if [hit["_id"] for hit in hits] != [key]:
                raise ValueError(f"{name} search failed for {key}")
        else:
            start = time.monotonic_ns()
            edges = db.edges("links", key, "next", direction)
            samples.append(time.monotonic_ns() - start)
            verify_ring_edge(edges, key, i, rows, name, directory_key)
    return samples


def default_dense_self_hits(db, ids, rows, dimensions):
    request = vector_request("profiles", dimensions)
    matches = 0
    for i in ids:
        (hit,) = db.search(request(i))["responses"][0]["hits"]["hits"]
        key = hit["_id"]
        suffix = key.removeprefix("key-") if isinstance(key, str) else ""
        if (
            not suffix.isascii()
            or not suffix.isdecimal()
            or int(suffix) >= rows
            or directory_key(int(suffix)) != key
        ):
            raise ValueError("invalid dense result identity")
        matches += key == directory_key(i)
    return matches


def measure_secondary(db, rows, searches, dimensions):
    import antfly_embedded as af

    ids = random.Random(2011).sample(range(rows), searches)
    result = {}
    for name, direction in (
        ("profiles", None),
        ("terms", None),
        ("outgoing", af.GraphDirection.OUT),
        ("incoming", af.GraphDirection.IN),
    ):
        for phase in ("first", "repeat"):
            samples = secondary_pass(
                db, ids, rows, dimensions, name, direction, exact=True
            )
            result[f"{phase}_{name}_ms"] = sum(samples) / 1e6
            result.update(latency_metrics(f"{phase}_{name}", samples))
    # Require exact self hits on both passes. Measure approximate recall
    # separately after all timed reads, using the very same probes.
    result["dense_search_effort"] = 1.0
    result["default_dense_probes"] = len(ids)
    result["default_dense_self_hits"] = default_dense_self_hits(
        db, ids, rows, dimensions
    )
    return result


def read(
    db_path,
    options,
    probes,
    repeat_reads,
    search_probes,
    *,
    profile_rows=None,
    secondary_searches=0,
    dimensions=0,
):
    import antfly_embedded as af

    profile = profile_rows is not None
    first = [] if profile else None
    repeat = [] if profile else None
    read_start = time.monotonic_ns()
    with af.open(db_path, mode=af.OpenMode.READONLY, **options) as db:
        reader_ready = time.monotonic_ns()
        if profile and search_probes:
            segments = verified_segments(db, profile_rows)
        if secondary_searches:
            verify_secondary(db, profile_rows, dimensions)
        lookup_start = time.monotonic_ns()
        verify_lookups(db, probes)
        read_end = time.monotonic_ns()
        if repeat_reads:
            for _ in range(repeat_reads):
                verify_lookups(db, probes)
            repeat_end = time.monotonic_ns()
        if search_probes:
            search_start = time.monotonic_ns()
            verify_searches(db, search_probes, first)
            search_end = time.monotonic_ns()
            verify_searches(db, search_probes, repeat)
            search_repeat_end = time.monotonic_ns()
        if secondary_searches:
            secondary = measure_secondary(
                db, profile_rows, secondary_searches, dimensions
            )
    result = {
        "reopen_ms": (reader_ready - read_start) / 1e6,
        "lookup_ms": (read_end - lookup_start) / 1e6,
    }
    if search_probes:
        result["first_searches_ms"] = (search_end - search_start) / 1e6
        result["repeat_searches_ms"] = (search_repeat_end - search_end) / 1e6
    if repeat_reads:
        result["repeat_lookup_ms_per_pass"] = (
            (repeat_end - read_end) / 1e6 / repeat_reads
        )
    if secondary_searches:
        result.update(secondary)
    if search_probes and profile:
        result["reopened_segments"] = segments
        for phase, values in (("first", first), ("repeat", repeat)):
            result.update(latency_metrics(f"{phase}_search", values))
    return result


def rewrap(root, binary, *, successor=None):
    db_path = root / "db"
    options = storage_options(root, True, create=False)
    before = inventory(db_path)
    recovery = root / "recovery.json"
    if successor is None:
        write_keyring(recovery, "recovery")
    else:
        # A staged replacement of a retained copy uses the same successor
        # as the live fixture. Never overwrite an existing keyring.
        create_keyring(recovery, successor.read_bytes())
    rotation_start = time.monotonic_ns()
    subprocess.run(
        [
            binary,
            "storage",
            "rewrap-directory-primary",
            db_path,
            options["directory_owner"],
            options["directory_keyring"],
            recovery,
        ],
        check=True,
        stdout=sys.stderr,
    )
    elapsed_ms = (time.monotonic_ns() - rotation_start) / 1e6
    after = inventory(db_path)
    changed = {p for p in before.keys() | after.keys() if before.get(p) != after.get(p)}
    if changed != {Path("directory.key")}:
        raise ValueError(f"unexpected rotation inventory changes: {changed}")
    options["directory_keyring"].unlink()
    return elapsed_ms


def recovery_options(root):
    if (root / "writer.json").exists():
        raise ValueError("writer key still available during recovery")
    options = storage_options(root, True, create=False)
    options["directory_keyring"] = root / "recovery.json"
    return options


def recovery_metrics(before, after):
    if before.get("reopened_segments") != after.get("reopened_segments"):
        raise ValueError("text segment count changed after envelope rotation")
    return {"recovery_" + key: value for key, value in after.items()}


def trial(root, managed, batches, probes, binary, repeat_reads, search_probes):
    options = storage_options(root, managed, create=True)
    db_path = root / "db"
    result = build(db_path, options, batches, bool(search_probes))
    rows = sum(map(len, batches)) if binary and managed else None
    result.update(
        read(db_path, options, probes, repeat_reads, search_probes, profile_rows=rows)
    )
    if binary and managed:
        result["rewrap_ms"] = rewrap(root, binary)
        after = read(
            db_path,
            recovery_options(root),
            probes,
            repeat_reads,
            search_probes,
            profile_rows=rows,
        )
        result.update(recovery_metrics(result, after))
    return result


def isolated_worker(root, managed, args, phase):
    # Each worker has its own RSS high-water mark. Stream batches and
    # reconstruct sampled values in the reader.
    import resource

    options = (
        recovery_options(root)
        if phase == "recovery"
        else storage_options(root, managed, create=phase == "build")
    )
    if phase == "build":
        result = build(
            root / "db",
            options,
            stream_batches(args),
            bool(args.searches),
            args.vector_dimensions if args.secondary_searches else 0,
        )
    else:
        probes, searches = sample_probes(args)
        result = read(
            root / "db",
            options,
            probes,
            args.repeat_reads,
            searches,
            profile_rows=args.rows,
            secondary_searches=args.secondary_searches,
            dimensions=args.vector_dimensions,
        )
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    result[f"{phase}_peak_rss_bytes"] = rss if sys.platform == "darwin" else rss * 1024
    return result


def fixture_value(index, size):
    return random.Random(2008 + index).randbytes(size).hex()


def stream_batches(args):
    for offset in range(0, args.rows, 32):
        batch = {}
        for i in range(offset, min(offset + 32, args.rows)):
            doc = {"value": fixture_value(i, args.value_bytes)}
            if args.searches:
                doc["term"] = f"uniquesearchterm{i:06d}"
            if args.secondary_searches:
                doc["_embeddings"] = {
                    name: vector_value(name, i, args.vector_dimensions)
                    for name in vector_indexes(args.vector_dimensions)
                }
                doc["_edges"] = {
                    "links": {"next": [{"target": f"key-{(i + 1) % args.rows:05}"}]}
                }
            batch[f"key-{i:05}"] = doc
        yield batch


def sample_probes(args):
    rng = random.Random(2008)
    return (
        [
            (f"key-{i:05}", fixture_value(i, args.value_bytes))
            for i in rng.sample(range(args.rows), args.lookups)
        ],
        [
            (f"key-{i:05}", f"uniquesearchterm{i:06d}")
            for i in rng.sample(range(args.rows), args.searches)
        ],
    )


def isolated_trial(root, managed, args, check_inputs):
    result = {}
    phases = ["build", "read"]
    if args.binary and managed:
        phases.append("recovery")
    for phase in phases:
        check_inputs()
        if phase == "recovery":
            result["rewrap_ms"] = rewrap(root, args.binary)
            check_inputs()
        with ProcessPoolExecutor(
            max_workers=1, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            metrics = pool.submit(isolated_worker, root, managed, args, phase).result()
        check_inputs()
        if phase == "recovery":
            result["recovery_peak_rss_bytes"] = metrics.pop("recovery_peak_rss_bytes")
            metrics = recovery_metrics(result, metrics)
        result.update(metrics)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--isolate",
        action="store_true",
        help="stream input during writes, reopen in a fresh process, and report peak RSS and search latency percentiles (macOS/Linux)",
    )
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--value-bytes", type=int, default=512)
    parser.add_argument("--lookups", type=int, default=128)
    parser.add_argument(
        "--searches",
        type=int,
        default=0,
        help="verify this many unique full-text queries twice after reopen",
    )
    parser.add_argument(
        "--secondary-searches",
        type=int,
        default=0,
        help="isolated exact dense, sparse and bidirectional graph probes per pass, followed by default dense recall",
    )
    parser.add_argument("--vector-dimensions", type=int, default=128)
    parser.add_argument("--trials", type=int, default=6)
    parser.add_argument(
        "--repeat-reads",
        type=int,
        default=0,
        help="additional passes over the same keys after reopen",
    )
    parser.add_argument(
        "--binary",
        type=Path,
        help="rotate the managed wrapping key with the CLI and repeat all reads with only its successor",
    )
    parser.add_argument(
        "--work-dir", type=Path, help="parent filesystem for disposable databases"
    )
    args = parser.parse_args()
    if args.secondary_searches and (
        not args.isolate
        or args.rows < 2
        or not 1 <= args.secondary_searches <= args.rows
        or args.vector_dimensions < 8
    ):
        parser.error(
            "secondary probes require --isolate, at least two rows, 1..rows searches and at least 8 dimensions"
        )
    if args.repeat_reads < 0:
        parser.error("--repeat-reads must be nonnegative")
    if (
        min(args.rows, args.value_bytes, args.trials, args.lookups) < 1
        or args.lookups > args.rows
    ):
        parser.error("sizes must be positive and lookups must fit the row count")
    if not 0 <= args.searches <= args.rows:
        parser.error("searches must be between zero and the row count")
    if args.isolate and not (
        sys.platform == "darwin" or sys.platform.startswith("linux")
    ):
        parser.error("--isolate requires macOS or Linux")
    if not args.isolate:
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
    from antfly_embedded._library import find_library

    library = find_library()
    if library is None:
        parser.error("cannot identify the embedded library")
    # Spawned writers and readers must use the same resolved SDK library.
    library = library.resolve(strict=True)
    os.environ["ANTFLY_LIBRARY"] = str(library)
    artifacts = {"library_sha256": library}
    if args.binary:
        args.binary = args.binary.resolve(strict=True)
        artifacts["binary_sha256"] = args.binary

    def fingerprints():
        return {name: archive_sha256(path) for name, path in artifacts.items()}

    check_inputs = generation_guard(
        artifacts.values(), "benchmark executable or library"
    )
    pins = fingerprints()
    check_inputs()
    results = {"plain": [], "managed": []}
    for repetition in range(args.trials):
        for mode in (
            ("plain", "managed") if repetition % 2 == 0 else ("managed", "plain")
        ):
            with tempfile.TemporaryDirectory(dir=args.work_dir) as directory:
                if args.isolate:
                    results[mode].append(
                        isolated_trial(
                            Path(directory).resolve(),
                            mode == "managed",
                            args,
                            check_inputs,
                        )
                    )
                    continue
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
                check_inputs()
    if fingerprints() != pins:
        raise ValueError("benchmark executable or library changed during comparison")
    check_inputs()
    for mode, trials in results.items():
        print(
            json.dumps(
                {
                    "mode": mode,
                    **pins,
                    "workload": {
                        "rows": args.rows,
                        "value_bytes": args.value_bytes,
                        "lookups": args.lookups,
                        "repeat_reads": args.repeat_reads,
                        "searches": args.searches,
                        "secondary_searches": args.secondary_searches,
                        "vector_dimensions": args.vector_dimensions
                        if args.secondary_searches
                        else 0,
                        "isolated": args.isolate,
                        "rotated": bool(args.binary and mode == "managed"),
                    },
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
