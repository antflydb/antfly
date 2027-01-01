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

"""Prepare an AFE or measure verified cold SDK restores.

Keep the JSON from prepare --encrypted-source separately from the archive.
Use its archive_sha256 as compare --source-sha256 to pin both sides of a
build or allocator comparison. Use --pinned-candidate alone to measure the
cost of checking the digest. The latter derives the pin from the fixture.

The encrypted-source report identifies the SDK shared by the writer and
exporter. Pass --max-export-rss-bytes to bound the fresh export process
through close, excluding seeding and archive hashing. Seed timings separate
streaming the generated input from batch_json calls, and record explicit
graph/vector run_until_idle work where requested.
These are wall times. Indexing may overlap input generation. Schema setup,
source validation and writer close fall outside the seed timers.

Use --min-archive-bytes to require a measured archive size. Standalone
restore --profile records archive, fixture and SDK digests outside the timed
worker. Match fixture_sha256 and archive_sha256 against the prepare report.
The trial retry count includes the independent cold reader. Its contribution
is recorded separately in cold_reopen.worker_retry_warnings.
The candidate limits apply independently through close (--max-peak-rss-bytes),
through the integrity walk (--max-verification-rss-bytes), and to the separate
reader (--cold-reopen --max-cold-reopen-rss-bytes). These are high-water marks
within each process. The harness checks them after the workers finish.
After timing and verifying the restored file, require two failed read-only
opens, one without credentials and one with only the archive keyring.

Each restore reports raw input and encrypted archive bytes per second through
close. Raw values count random input before hex or base64 encoding. Compare
computes the rates for each trial before taking medians. peak_rss_bytes is
the cumulative process high-water mark through close. restore_new_peak_bytes
is its growth over the pre-restore mark and can be zero even when the restore
allocated memory. Neither metric isolates live allocations.
max_peak_rss_bytes records the worst import, close, verification and optional
independent reader peaks for each build. Do not sum these high-water marks.
"""

import argparse
import base64
import json
import math
import multiprocessing
import os
import random
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack, contextmanager
from itertools import islice
from pathlib import Path

from directory_primary_encryption import verify_ring_edge, verify_replay, write_keyring
from vector_fixture import vector_indexes, vector_request, vector_value, verify_vectors
from lite_backup_encryption import (
    DEFAULT_TEXT_INDEX,
    archive_size_check,
    generation_guard,
    index_term,
    index_probes,
    measure_index_reads,
    verified_search_metrics,
    verified_segments,
)


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from recovery.authority import open_pinned  # noqa: E402
from recovery.evidence import file_generation, pin_inventory_file, unique_fields  # noqa: E402


def document(index, size):
    return {"payload": random.Random(index).randbytes(size).hex()}


def peak_rss_bytes():
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


def require_loaded_library(library):
    from antfly_embedded import _ffi

    if not os.path.samefile(_ffi.get_lib()._name, library):
        raise ValueError("source writer and exporter must use the pinned library")


def measure_export(source, source_key, archive, archive_key, library):
    import antfly_embedded as af

    started = time.monotonic()
    with af.open_readonly(source, file_keyring=source_key) as db:
        db.backup_to_file(archive, keyring=archive_key)
    elapsed = time.monotonic() - started
    peak = peak_rss_bytes()
    # Keep loader checks and hashing outside the measured read and export.
    require_loaded_library(library)
    generation = file_generation(archive.lstat())
    return {
        "archive_bytes": generation[2],
        "archive_sha256": pin_inventory_file(archive, generation, {})[1],
        "export_seconds": elapsed,
        "archive_export_bytes_per_second": generation[2] / elapsed,
        "peak_rss_bytes": peak,
    }


def indexed_rows(
    rows, size, dimensions=0, *, primary_dense=False, primary_sparse=False, graph=False
):
    rng = random.Random(1977)
    for i in range(rows):
        doc = {
            "payload": base64.b64encode(rng.randbytes(size)).decode(),
            "term": index_term(i),
        }
        if dimensions:
            doc["_embeddings"] = {
                name: vector_value(name, i, dimensions)
                for name in vector_indexes(dimensions)
            }
            if primary_dense:
                doc["embedding"] = doc["_embeddings"].pop("profiles")
            if primary_sparse:
                doc["sparse_embedding"] = doc["_embeddings"].pop("terms")
            if not doc["_embeddings"]:
                del doc["_embeddings"]
        if graph:
            doc["_edges"] = {"links": {"next": [{"target": str((i + 1) % rows)}]}}
        yield str(i), doc


def seed_table(table, entries, size, *, indexed, dimensions=0):
    # Cap the encoded payload of a write before the SDK creates JSON and
    # native copies. One larger document still has to fit by itself.
    encoded_size = 4 * ((size + 2) // 3) if indexed else size * 2
    if dimensions:
        encoded_size += dimensions * 5 + 256
    count = min(64 if indexed else 32, max(1, (4 << 20) // encoded_size))
    entries = iter(entries)
    start = time.monotonic_ns()
    submit_ns = 0
    while batch := dict(islice(entries, count)):
        ready = time.monotonic_ns()
        table.batch_json({"inserts": batch})
        submit_ns += time.monotonic_ns() - ready
        del batch
    return time.monotonic_ns() - start - submit_ns, submit_ns


def verify_term_projection(table):
    indexes = [
        index for index in table.list_indexes() if index["name"] == DEFAULT_TEXT_INDEX
    ]
    if (
        len(indexes) != 1
        or indexes[0]["kind"] != "full_text"
        or json.loads(indexes[0]["config_json"]) != {"field": "term"}
    ):
        raise ValueError("missing or changed term-only text projection")


def validate_preparation(info):
    """Use the same supported workload shapes when issuing or rechecking reports."""
    rows = info["rows"]
    searches = info.get("index_searches", 0)
    dimensions = info.get("vector_dimensions", 0)
    if rows < 2 or info["value_bytes"] < 1:
        raise ValueError("prepare requires at least two rows and one byte per value")
    if not 0 <= searches <= rows or (
        searches and info["without_text"] and not dimensions
    ):
        raise ValueError(
            "index searches require text or vector indexing and a count between zero and rows"
        )
    if info.get("term_only") and (info["without_text"] or not searches):
        raise ValueError("--term-only requires --index-searches and text indexing")
    if info.get("graph") and not searches:
        raise ValueError("--graph requires --index-searches")
    if info.get("primary_sparse") and not dimensions:
        raise ValueError("--primary-sparse requires --vector-dimensions")
    if info.get("primary_dense") and not dimensions:
        raise ValueError("--primary-dense requires --vector-dimensions")
    if dimensions and (
        not searches or not 8 <= dimensions <= 65535 or rows > 0xFFFFFFFF
    ):
        raise ValueError(
            "vectors require --index-searches, 8 to 65535 dimensions and 32-bit row IDs"
        )


def _validate_export_limit(encrypted_source, limit):
    if limit is not None and (
        not encrypted_source or type(limit) is not int or limit <= 0
    ):
        raise ValueError(
            "--max-export-rss-bytes requires a positive value and --encrypted-source"
        )


def prepare(
    root,
    rows,
    size,
    *,
    encrypted_source=False,
    max_export_rss_bytes=None,
    without_text=False,
    term_only=False,
    index_searches=0,
    vector_dimensions=0,
    primary_dense=False,
    primary_sparse=False,
    graph=False,
):
    _validate_export_limit(encrypted_source, max_export_rss_bytes)
    import antfly_embedded as af

    if graph and not index_searches:
        raise ValueError("graph verification requires index searches")
    if term_only and (without_text or not index_searches):
        raise ValueError("term-only text requires index searches and text indexing")
    if encrypted_source:
        from antfly_embedded._library import find_library

        library = find_library()
        if library is None:
            raise ValueError("cannot identify the source library")
        library = library.resolve(strict=True)
        check_library = generation_guard([library], "source library")
    root.mkdir(mode=0o700, parents=True)
    info = {"rows": rows, "value_bytes": size, "without_text": without_text}
    if term_only:
        info["term_only"] = True
    if graph:
        info["graph"] = True
    if primary_dense:
        info["primary_dense"] = True
    if primary_sparse:
        info["primary_sparse"] = True
    if vector_dimensions:
        info["vector_dimensions"] = vector_dimensions
    if index_searches:
        info["index_searches"] = index_searches
    archive_key = write_keyring(root / "archive-key.json", "archive")
    write_keyring(root / "restore-key.json", "destination")
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        source = Path(tmp) / "source.aflite"
        source_key = (
            write_keyring(Path(tmp) / "source.json", "source")
            if encrypted_source
            else None
        )
        input_ns = submit_ns = 0
        drain_ns = None
        with af.create(source, file_keyring=source_key) as db:
            if encrypted_source:
                require_loaded_library(library)
            if index_searches:
                if (without_text or term_only) and not db.delete_index(
                    DEFAULT_TEXT_INDEX
                ):
                    raise ValueError("expected the default text index")
                if term_only:
                    db.add_index(
                        {
                            "name": DEFAULT_TEXT_INDEX,
                            "kind": "full_text",
                            "config_json": json.dumps({"field": "term"}),
                        }
                    )
                    verify_term_projection(db)
                if vector_dimensions:
                    for name, (kind, config) in vector_indexes(
                        vector_dimensions,
                        primary_dense=primary_dense,
                        primary_sparse=primary_sparse,
                    ).items():
                        db.add_index(
                            {
                                "name": name,
                                "kind": kind,
                                "config_json": json.dumps(config),
                            }
                        )
                if graph:
                    db.add_index(
                        {"name": "links", "kind": "graph", "config_json": "{}"}
                    )
                input_ns, submit_ns = seed_table(
                    db,
                    indexed_rows(
                        rows,
                        size,
                        vector_dimensions,
                        primary_dense=primary_dense,
                        primary_sparse=primary_sparse,
                        graph=graph,
                    ),
                    size,
                    indexed=True,
                    dimensions=vector_dimensions,
                )
                if vector_dimensions or graph:
                    start = time.monotonic_ns()
                    db.run_until_idle()
                    drain_ns = time.monotonic_ns() - start
                if graph:
                    verify_graph(db, rows)
                if vector_dimensions:
                    verify_vectors(
                        db,
                        rows,
                        vector_dimensions,
                        primary_dense=primary_dense,
                        primary_sparse=primary_sparse,
                    )
                    verify_replay(db, rows, ("profiles", "terms"))
                    if primary_dense or primary_sparse:
                        # Indexed vector fields move to artifacts. Check the
                        # same visible document before backup and after restore.
                        for key, value in indexed_rows(rows, size):
                            if db.lookup(key) != value:
                                raise ValueError(f"source mismatch at row {key}")
            else:
                db.create_table("named", {})
                with db.open_table("named") as named:
                    for parity, table in enumerate((db, named)):
                        if without_text and not table.delete_index(
                            "full_text_index_v0"
                        ):
                            raise ValueError(
                                "expected the default text index on both tables"
                            )
                        entries = (
                            (str(i), document(i, size)) for i in range(parity, rows, 2)
                        )
                        feed, submit = seed_table(table, entries, size, indexed=False)
                        input_ns += feed
                        submit_ns += submit
            if not encrypted_source:
                db.backup_to_file(root / "backup.afe", keyring=archive_key)
        if graph and vector_dimensions:
            with af.open_readonly(source, file_keyring=source_key) as reader:
                info["source_dense_recall"] = dense_recall(reader, info)
        if encrypted_source:
            check_library()
            check_source = generation_guard(
                [source, source_key, archive_key], "export source or keyring"
            )
            # Start fresh after closing the writer. The export high-water
            # mark excludes seeding, and restore never gets the source key.
            with ProcessPoolExecutor(
                max_workers=1, mp_context=multiprocessing.get_context("spawn")
            ) as pool:
                cost = pool.submit(
                    measure_export,
                    source,
                    source_key,
                    root / "backup.afe",
                    archive_key,
                    library,
                ).result()
            check_source()
            check_library()
            digest = _digest(library)
            check_library()
    fixture = root / "fixture.json"
    fixture.write_text(json.dumps(info))
    if encrypted_source:
        report = {
            **info,
            **cost,
            "library_sha256": digest,
            "fixture_sha256": _digest(fixture),
            "seed_input_ns": input_ns,
            "seed_batch_json_ns": submit_ns,
            "seed_run_until_idle_ns": drain_ns,
            **input_rates(info, cost["export_seconds"], "export"),
        }
        if max_export_rss_bytes is not None:
            report["export_memory_check"] = export_memory_check(
                report, max_export_rss_bytes
            )
        print(json.dumps(report))
        if (
            max_export_rss_bytes is not None
            and not report["export_memory_check"]["passed"]
        ):
            raise SystemExit("export exceeded --max-export-rss-bytes")


def verify_index(table, expected):
    if expected is not None:
        return verified_segments(table, expected)
    if any(
        index["name"] == DEFAULT_TEXT_INDEX or index["kind"] == "full_text"
        for index in table.status()["stats"]["indexes"]
    ):
        raise ValueError("unexpected restored text index")
    return 0


def verify_graph(table, rows):
    import antfly_embedded as af

    verify_replay(table, rows, ("links",))
    # Cover every cross-batch edge, including the wraparound, without
    # retaining a per-row result or latency array for the entire graph.
    for name, direction in (
        ("outgoing", af.GraphDirection.OUT),
        ("incoming", af.GraphDirection.IN),
    ):
        for i in range(rows):
            edges = table.edges("links", str(i), "next", direction)
            verify_ring_edge(edges, str(i), i, rows, name, str)
    return {"outgoing": rows, "incoming": rows}


def dense_recall(db, info):
    """Compare default approximate self hits separately from exact recovery."""
    query = vector_request("profiles", info["vector_dimensions"])
    rows, searches = info["rows"], info["index_searches"]
    misses = 0
    examples = []
    for i in index_probes(rows, searches):
        (hit,) = db.search(query(i))["responses"][0]["hits"]["hits"]
        key = hit["_id"]
        if (
            not isinstance(key, str)
            or not key.isascii()
            or not key.isdecimal()
            or not 0 <= int(key) < rows
            or str(int(key)) != key
        ):
            raise ValueError("invalid dense result identity")
        if key != str(i):
            misses += 1
            if len(examples) < 8:
                examples.append([i, int(key)])
    return {
        "probes": searches,
        "self_hits": searches - misses,
        "miss_examples": examples,
    }


def fixture_table_keys(info):
    rows = info["rows"]
    if info.get("index_searches"):
        return {"default": range(rows)}
    return {"default": range(0, rows, 2), "named": range(1, rows, 2)}


def verify_table_rows(table, expected):
    # A strictly increasing scan of N canonical IDs in the expected range
    # proves membership without retaining a second copy of the key set.
    # Operational status can use index counts, so page the primary instead.
    start = b""
    count = 0
    digits = len(str(expected.stop))
    while True:
        limit = min(512, len(expected) - count + 1)
        page = table.scan(
            {
                "from_key_b64": base64.b64encode(start).decode(),
                "inclusive_from": False,
                "include_documents": False,
                "limit": limit,
            }
        )["hashes"]
        if (
            not isinstance(page, list)
            or len(page) > limit
            or count + len(page) > len(expected)
        ):
            raise ValueError("unexpected restored key inventory")
        for item in page:
            key = base64.b64decode(item["id_b64"], validate=True)
            if (
                key <= start
                or len(key) > digits
                or not key.isdigit()
                or (len(key) > 1 and key.startswith(b"0"))
                or int(key) not in expected
            ):
                raise ValueError("invalid or unordered restored key inventory")
            start = key
        count += len(page)
        if len(page) < limit:
            if count != len(expected):
                raise ValueError("incomplete restored key inventory")
            return count


def verify_restored(path, recovery, info):
    import antfly_embedded as af

    verification = {}
    if searches := info.get("index_searches"):
        if not info.get("without_text"):
            verification["search"] = measure_index_reads(
                path, info["rows"], searches, recovery
            )
        if dimensions := info.get("vector_dimensions"):
            for name in vector_indexes(dimensions):
                verification[f"{name}_search"] = measure_index_reads(
                    path,
                    info["rows"],
                    searches,
                    recovery,
                    request_for=vector_request(
                        name, dimensions, exact=info.get("graph", False)
                    ),
                )
        verification["peak_through_search_bytes"] = peak_rss_bytes()
    with af.open_readonly(path, file_keyring=recovery) as db:
        expected = fixture_table_keys(info)
        counts = {}
        if searches:
            if info.get("term_only"):
                verify_term_projection(db)
            if dimensions := info.get("vector_dimensions"):
                verify_vectors(
                    db,
                    info["rows"],
                    dimensions,
                    primary_dense=info.get("primary_dense", False),
                    primary_sparse=info.get("primary_sparse", False),
                )
                verify_replay(db, info["rows"], ("profiles", "terms"))
            if info.get("graph"):
                if dimensions:
                    verification["dense_search_effort"] = 1.0
                    verification["default_dense_recall"] = dense_recall(db, info)
                started = time.monotonic()
                verification["graph_verified"] = verify_graph(db, info["rows"])
                verification["graph_verify_seconds"] = time.monotonic() - started
            verification["segments"] = [
                verify_index(db, None if info.get("without_text") else info["rows"])
            ]
            for key, value in indexed_rows(info["rows"], info["value_bytes"]):
                if db.lookup(key) != value:
                    raise ValueError(f"restore mismatch at row {key}")
        else:
            with db.open_table("named") as named:
                if "without_text" in info:
                    verification["segments"] = [
                        verify_index(
                            table,
                            None
                            if info["without_text"]
                            else (info["rows"] + 1 - parity) // 2,
                        )
                        for parity, table in enumerate((db, named))
                    ]
                for i in range(info["rows"]):
                    table = named if i % 2 else db
                    if table.lookup(str(i)) != document(i, info["value_bytes"]):
                        raise ValueError(f"restore mismatch at row {i}")
                counts["named"] = verify_table_rows(named, expected["named"])
        # Keep the integrity walk out of the timed import and search passes.
        if sorted(db.list_tables()) != sorted(expected):
            raise ValueError("unexpected restored table inventory")
        counts["default"] = verify_table_rows(db, expected["default"])
        if db.check()["valid"] is not True:
            raise ValueError("restored Lite file failed integrity checks")
        verification["verified_table_rows"] = counts
        verification["integrity_verified"] = True
    verification["peak_through_verification_bytes"] = peak_rss_bytes()
    return verification


DESTINATION_DENIALS = {
    "without_key": "LiteFileKeyRequired",
    "archive_key": "InvalidLiteFileCredentials",
}


def verify_destination_keys(path, archive_key):
    """A successful keyed read alone cannot prove independent file protection."""
    import antfly_embedded as af

    observed = {}
    for label, keyring in (("without_key", None), ("archive_key", archive_key)):
        try:
            opened = af.open_readonly(path, file_keyring=keyring)
        except af.errors.InvalidArgumentError as exc:
            # The C ABI may prefix the native error name with diagnostic text.
            name = exc.message.rsplit(": ", 1)[-1]
            if name != DESTINATION_DENIALS[label]:
                raise ValueError(
                    f"unexpected destination key rejection: {label}"
                ) from None
            observed[label] = name
        else:
            opened.close()
            raise ValueError(f"restored destination unexpectedly opened: {label}")
    return observed


@contextmanager
def restore_directory(root, destination):
    if destination is None:
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            yield Path(tmp)
    else:
        # Never overwrite an earlier run. Keep even a failed trial confined
        # to the new private directory for inspection.
        destination.mkdir(mode=0o700)
        yield destination


def read_workload(path):
    info = json.loads(path.read_text(), object_pairs_hook=unique_fields)
    if not isinstance(info, dict) or any(
        type(info.get(key)) is not int or info[key] <= 0
        for key in ("rows", "value_bytes")
    ):
        raise ValueError("invalid restore fixture dimensions")
    return info


def input_rates(info, seconds, operation="restore"):
    return {
        f"{operation}_rows_per_second": info["rows"] / seconds,
        f"raw_value_{operation}_bytes_per_second": info["rows"]
        * info["value_bytes"]
        / seconds,
    }


def restore_peak_growth(before, imported, closed):
    if not all(type(value) is int for value in (before, imported, closed)) or not (
        0 < before <= imported <= closed
    ):
        raise ValueError("invalid restore process high-water marks")
    return closed - before


def restore(root, destination=None, file_keyring=None, *, source_sha256=None):
    import antfly_embedded as af

    info = read_workload(root / "fixture.json")
    archive = root / "backup.afe"
    source_generation = file_generation(archive.stat())
    recovery = file_keyring or root / "restore-key.json"
    pin = {} if source_sha256 is None else {"source_sha256": source_sha256}
    with restore_directory(root, destination) as tmp:
        path = tmp / "target.aflite"
        before = peak_rss_bytes()
        usage_start = resource.getrusage(resource.RUSAGE_SELF)
        cpu_start = time.process_time()
        start = time.monotonic()
        with af.create(path, file_keyring=recovery) as db:
            ready = time.monotonic()
            db.import_encrypted_file(
                archive, keyring=root / "archive-key.json", staging_dir=tmp, **pin
            )
            imported = time.monotonic()
            import_peak = peak_rss_bytes()
        closed = time.monotonic()
        cpu_seconds = time.process_time() - cpu_start
        # Sample before verification touches the source documents or indexes.
        # RSS alone cannot show repeated allocation and release of fresh pages.
        usage_end = resource.getrusage(resource.RUSAGE_SELF)
        peak = peak_rss_bytes()
        generation = file_generation(path.lstat())
        verification = verify_restored(path, recovery, info)
        # Keep expected failures outside the timed work and first-search pass.
        denials = verify_destination_keys(path, root / "archive-key.json")
        if file_generation(path.lstat()) != generation:
            raise ValueError("restored database changed during verification")
        if file_generation(archive.stat()) != source_generation:
            raise ValueError("restore archive changed during measurement")
        return {
            **info,
            **verification,
            **input_rates(info, closed - start),
            "destination_denials": denials,
            "verified_source_sha256": source_sha256,
            "archive_bytes": source_generation[2],
            "restore_seconds": closed - start,
            "restore_cpu_seconds": cpu_seconds,
            "restore_user_seconds": usage_end.ru_utime - usage_start.ru_utime,
            "restore_system_seconds": usage_end.ru_stime - usage_start.ru_stime,
            "restore_minor_faults": usage_end.ru_minflt - usage_start.ru_minflt,
            "restore_major_faults": usage_end.ru_majflt - usage_start.ru_majflt,
            "archive_restore_bytes_per_second": source_generation[2] / (closed - start),
            "create_seconds": ready - start,
            "import_seconds": imported - ready,
            "close_seconds": closed - imported,
            "peak_before_restore_bytes": before,
            "peak_through_import_bytes": import_peak,
            "restore_new_peak_bytes": restore_peak_growth(before, import_peak, peak),
            "restored_file_bytes": generation[2],
            "restored_generation": generation,
            "peak_rss_bytes": peak,
        }


RESERVATIONS = (
    "reserved",
    "lite_native_page_cache",
    "lite_native_link_cache",
    "lite_docstore_snapshot_cache",
    "hbc_node_metadata_cache",
    "dense_apply_working_set",
    "dense_repair_working_set",
    "dense_source_payload_state",
    "dense_vector_block_build_working_set",
    "sparse_apply_working_set",
    "full_text_pending_segments",
    "full_text_build_working_set",
    "text_merge_buffers",
)
MERGE_COUNTERS = (
    "completed_merges",
    "failed_merges",
    "merge_input_bytes",
    "merge_output_bytes",
    "merge_peak_task_alloc_bytes",
)
MERGE_SCHEDULING = (
    "skipped_stale_merges",
    "deferred_for_pressure",
    "pending_segments",
)


def _read_counter(fields, name, kind):
    value = fields.get(name, "")
    if not value.isdecimal():
        raise ValueError(f"invalid restore {kind} counter {name}")
    return int(value)


def parse_profile(stderr, *, initial_peak=0):
    """Keep nested index measurements in execution order, including retries."""
    events = []
    for line in stderr.splitlines():
        if not line.startswith("antfly_lite_restore "):
            print(line, file=sys.stderr)
            continue
        pairs = line.split()[1:]
        fields = dict(item.split("=", 1) for item in pairs)
        if len(fields) != len(pairs):
            raise ValueError("duplicate restore profile field")
        event = {"phase": fields.get("phase")}
        if "low_memory" in fields:
            if fields["low_memory"] not in ("0", "1"):
                raise ValueError("invalid restore allocator mode")
            event["low_memory"] = fields["low_memory"] == "1"
        for key in ("ns", "rss_bytes", "peak_rss_bytes", "file_bytes"):
            if key == "file_bytes" and fields.get(key) == "null":
                continue
            event[key] = _read_counter(fields, key, "profile")
        if any(key in fields or key + "_peak" in fields for key in RESERVATIONS):
            event["reservations"] = {
                key: {
                    "used_bytes": _read_counter(fields, key, "reservation"),
                    "peak_bytes": _read_counter(fields, key + "_peak", "reservation"),
                }
                for key in RESERVATIONS
            }
        for key in MERGE_COUNTERS + MERGE_SCHEDULING:
            if key in fields:
                event[key] = _read_counter(fields, key, "merge")
        events.append(event)

    return validate_profile(events, initial_peak=initial_peak)


def _valid_count(value, minimum=0):
    return type(value) is int and value >= minimum


def _validate_resources(event):
    if "low_memory" in event and (
        event["phase"] != "open_generation" or type(event["low_memory"]) is not bool
    ):
        raise ValueError("invalid restore allocator mode")
    # A snapshot belongs to the shared manager. Its high-water marks are
    # independent of the resident process peak. Every counter is a pair.
    if "reservations" in event:
        snapshot = event["reservations"]
        if not isinstance(snapshot, dict) or snapshot.keys() != set(RESERVATIONS):
            raise ValueError("incomplete restore reservation counters")
        for key, pair in snapshot.items():
            if (
                not isinstance(pair, dict)
                or pair.keys() != {"used_bytes", "peak_bytes"}
                or not _valid_count(pair["used_bytes"])
                or not _valid_count(pair["peak_bytes"], pair["used_bytes"])
            ):
                raise ValueError(f"invalid restore reservation counter {key}")
    # An older library can omit the entire merge or scheduling group. A
    # partial group cannot establish how much work the drain performed.
    counters = MERGE_COUNTERS
    if event.keys() & MERGE_SCHEDULING:
        counters += MERGE_SCHEDULING
    if event.keys() & counters:
        for key in counters:
            if event["phase"] != "runUntilIdle" or not _valid_count(event.get(key)):
                raise ValueError(f"invalid restore merge counter {key}")


def validate_profile(events, *, initial_peak=0):
    """Check the ordered phase evidence shared by fresh and saved profiles."""
    if not _valid_count(initial_peak):
        raise ValueError("invalid restore RSS before import")
    peak = max(1, initial_peak)
    for event in events:
        if not isinstance(event, dict) or not isinstance(event.get("phase"), str):
            raise ValueError("invalid restore phase")
        if not _valid_count(event.get("ns")) or (
            "file_bytes" in event and not _valid_count(event["file_bytes"])
        ):
            raise ValueError("invalid restore profile counter")
        # Native pressure snapshots return zero when unavailable. A process
        # high-water mark spans every phase, including retries.
        if not _valid_count(event.get("rss_bytes"), 1) or not _valid_count(
            event.get("peak_rss_bytes"), peak
        ):
            raise ValueError("missing or decreasing native restore RSS")
        peak = event["peak_rss_bytes"]
        _validate_resources(event)
    labels = [event["phase"] for event in events]
    # The current library splits file adoption from live runtime activation.
    # Compare their sum with the single publication phase on older builds.
    tail = ["populate_generation", "close_generation", "publish_generation"]
    if "adopt_file" in labels:
        tail.insert(2, "adopt_file")
    if (
        labels[:2] != ["prepare_generation", "stage_primary"]
        or labels[-len(tail) :] != tail
        or any(labels.count(label) != 1 for label in tail)
        or "open_generation" not in labels
        or "activate_image" not in labels
        or "runUntilIdle" not in labels
    ):
        raise ValueError("incomplete native restore profile, check ANTFLY_LIBRARY")
    if any(
        "file_bytes" not in events[i] for i in (1, labels.index("close_generation"))
    ):
        raise ValueError("missing staged generation file size")
    return events


def native_errors(stderr):
    """Keep only the phase and error class, never raw log lines in JSON."""
    previous = None
    failures = []
    for line in stderr.splitlines():
        if line.startswith("antfly_lite_restore phase="):
            previous = line.split()[1].removeprefix("phase=")
        elif line.lstrip().startswith(("error:", "error(")):
            failures.append(
                {
                    "after_phase": previous,
                    "outcome_unknown": "OutcomeUnknown" in line,
                }
            )
    return failures


# Nested timings overlap. Aggregate repeated invocations of the same
# operation within one trial before computing medians across processes.
RESTORE_TIMINGS = {
    "populate_generation_ns": "populate_generation",
    "activate_image_ns": "activate_image",
    "dense_rebuild_ns": "rebuildDenseIndexesForTargetCoverage",
    "sparse_rebuild_ns": "rebuildSparseIndexesForTargetCoverage",
    "drain_ns": "runUntilIdle",
}


def activation_memory(phases):
    """Measure only the increments sampled at image activation across tables."""
    peak = 0
    new_peak = 0
    rss_change = 0
    for i, phase in enumerate(phases):
        if phase["phase"] == "activate_image":
            if i == 0:
                raise ValueError("missing memory sample before image activation")
            # A preceding table's merges or vector rebuilds may have raised
            # the process high-water mark. Never charge those bytes again.
            new_peak += max(0, phase["peak_rss_bytes"] - peak)
            rss_change += phase["rss_bytes"] - phases[i - 1]["rss_bytes"]
        peak = max(peak, phase["peak_rss_bytes"])
    return {
        "activation_new_peak_bytes": new_peak,
        "activation_rss_change_bytes": rss_change,
    }


def profile_metrics(phases):
    report = activation_memory(phases)
    primary = phases[1]  # parse_profile requires stage_primary here.
    report["stage_primary_ns"] = primary["ns"]
    for key, label in RESTORE_TIMINGS.items():
        report[key] = sum(event["ns"] for event in phases if event["phase"] == label)
    report["peak_through_primary_bytes"] = primary["peak_rss_bytes"]
    report["staged_primary_file_bytes"] = primary["file_bytes"]
    publication = phases[-2:] if phases[-2]["phase"] == "adopt_file" else phases[-1:]
    closed = phases[-1 - len(publication)]
    report["publication_ns"] = sum(event["ns"] for event in publication)
    report["publication_rss_change_bytes"] = (
        phases[-1]["rss_bytes"] - closed["rss_bytes"]
    )
    report["publication_new_peak_bytes"] = max(
        0, phases[-1]["peak_rss_bytes"] - closed["peak_rss_bytes"]
    )
    return report


def copy_for_cold_reader(source, destination, report):
    generation = file_generation(source.lstat())
    if report.get("restored_generation") != list(generation):
        raise ValueError("restored database changed before cold reopen")
    with open_pinned(((source, generation),)) as (stream, remaining):
        with destination.open("xb") as output:
            while remaining:
                block = stream.read(min(remaining, 256 * 1024))
                if not block:
                    raise ValueError("short restored database")
                output.write(block)
                remaining -= len(block)
            if stream.read(1):
                raise ValueError("restored database grew")


def profiled_restore(
    root,
    destination=None,
    file_keyring=None,
    *,
    library=None,
    timeout=None,
    cold_reopen=False,
    low_memory=None,
    source_sha256=None,
):
    # Use a separate process so native diagnostics and RSS belong to one
    # restore. Its internal timer still excludes startup and verification.
    command = [sys.executable, __file__, "restore", str(root)]
    if source_sha256 is not None:
        command.extend(["--source-sha256", source_sha256])
    if destination is not None:
        command.extend(["--destination-dir", str(destination)])
    if file_keyring is not None:
        command.extend(["--file-keyring", str(file_keyring)])
    env = {**os.environ, "ANTFLY_LITE_RESTORE_PROFILE": "1"}
    if low_memory is not None:
        env["ANTFLY_LITE_RESTORE_LOW_MEMORY"] = "1" if low_memory else "0"
    if library is not None:
        env.update(ANTFLY_LIBRARY=str(library), ANTFLY_LITE_REQUIRE_LIBRARY="1")
    with ExitStack() as cleanup:
        if destination is None:
            # The parent must own cleanup even if a timed-out worker is killed.
            tmp = cleanup.enter_context(tempfile.TemporaryDirectory(dir=root))
            destination = Path(tmp) / "restore"
            command.extend(["--destination-dir", str(destination)])
        try:
            result = subprocess.run(
                command,
                check=False,
                capture_output=True,
                text=True,
                env=env,
                timeout=timeout,
            )
            if result.returncode:
                print(result.stderr, file=sys.stderr, end="")
                result.check_returncode()
            report = json.loads(result.stdout, object_pairs_hook=unique_fields)
            cold = None
            if cold_reopen:
                # Keep the encrypted copy on the destination volume. No
                # sidecars, writer process or archive are part of the copy.
                with tempfile.TemporaryDirectory(dir=destination) as directory:
                    isolated = Path(directory) / "copy.aflite"
                    source = destination / "target.aflite"
                    copy_for_cold_reader(source, isolated, report)
                    copied = file_generation(isolated.lstat())
                    cold = subprocess.run(
                        [
                            sys.executable,
                            __file__,
                            "reopen",
                            str(isolated),
                            "--fixture",
                            str(root / "fixture.json"),
                            "--file-keyring",
                            str(file_keyring or root / "restore-key.json"),
                        ],
                        check=False,
                        capture_output=True,
                        text=True,
                        env=env,
                        timeout=timeout,
                    )
                    if not cold.returncode and (
                        file_generation(isolated.lstat()) != copied
                        or list(file_generation(source.lstat()))
                        != report["restored_generation"]
                    ):
                        raise ValueError("database changed during cold reopen")
        except subprocess.TimeoutExpired as exc:
            if exc.stderr:
                sys.stderr.buffer.write(exc.stderr[-4096:])
            raise TimeoutError(f"restore worker exceeded {timeout}s") from exc
    if report.get("verified_source_sha256") != source_sha256:
        raise ValueError("restore source digest missing or unexpected")
    phases = parse_profile(
        result.stderr, initial_peak=report.get("peak_before_restore_bytes", 0)
    )
    if low_memory is not None:
        modes = [p.get("low_memory") for p in phases if p["phase"] == "open_generation"]
        if not modes or any(mode is not low_memory for mode in modes):
            raise ValueError("restore allocator mode missing or unexpected")
    report["restore_phases"] = phases
    report.update(profile_metrics(phases))
    retry_message = "derived worker retrying recoverable failure"
    report["worker_retry_warnings"] = result.stderr.count(retry_message)
    report["native_errors"] = native_errors(result.stderr)
    if cold is not None:
        if cold.stderr:
            print(cold.stderr, file=sys.stderr, end="")
        cold.check_returncode()
        report["cold_reopen"] = json.loads(cold.stdout, object_pairs_hook=unique_fields)
        report["native_errors"].extend(native_errors(cold.stderr))
        cold_retries = cold.stderr.count(retry_message)
        report["cold_reopen"]["worker_retry_warnings"] = cold_retries
        report["worker_retry_warnings"] += cold_retries
    return report


def _digest(path):
    return pin_inventory_file(path, file_generation(path.lstat()), {})[1]


def recall_hits(recall, searches, stage):
    if (
        not isinstance(recall, dict)
        or type(recall.get("probes")) is not int
        or recall["probes"] != searches
        or type(recall.get("self_hits")) is not int
        or not 0 <= recall["self_hits"] <= searches
    ):
        raise ValueError(f"incomplete {stage} dense recall")
    return recall["self_hits"]


def graph_trial_metrics(info, reader, stage):
    """Every graph trial checks both directions, including text-only fixtures."""
    edges = reader.get("graph_verified")
    if (
        reader.get("integrity_verified") is not True
        or not isinstance(edges, dict)
        or set(edges) != {"incoming", "outgoing"}
        or any(type(n) is not int or n != info["rows"] for n in edges.values())
    ):
        raise ValueError(f"incomplete {stage} integrity or graph verification")
    seconds = reader.get("graph_verify_seconds")
    if type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds <= 0:
        raise ValueError(f"invalid {stage} graph verification time")
    metrics = {f"{stage}_graph_verify_seconds": seconds}
    if info.get("vector_dimensions"):
        effort = reader.get("dense_search_effort")
        if type(effort) not in (int, float) or effort != 1.0:
            raise ValueError(f"missing {stage} exact dense search")
        searches = info["index_searches"]
        source = recall_hits(info.get("source_dense_recall"), searches, "source")
        hits = recall_hits(reader.get("default_dense_recall"), searches, stage)
        metrics[f"{stage}_default_dense_self_hits"] = hits
        metrics[f"{stage}_default_dense_hit_delta"] = hits - source
    return metrics


def mixed_index_metrics(info, report):
    """Check both independent readers before including a trial in the medians."""
    if any(report.get(key) != value for key, value in info.items()):
        raise ValueError("mixed-index restore differs from prepared fixture")
    searches = info["index_searches"]
    metrics = {}
    for stage, reader in (("restore", report), ("cold", report.get("cold_reopen", {}))):
        metrics.update(graph_trial_metrics(info, reader, stage))
        segments = reader.get("segments")
        if (
            not isinstance(segments, list)
            or len(segments) != 1
            or type(segments[0]) is not int
            or segments[0] < 1
            or segments != report["segments"]
        ):
            raise ValueError(f"inconsistent {stage} text segments")
        for name in ("search", "profiles_search", "terms_search"):
            metrics.update(
                verified_search_metrics(reader.get(name), searches, f"{stage}_{name}")
            )
    peak = report["cold_reopen"].get("peak_rss_bytes")
    if type(peak) is not int or peak <= 0:
        raise ValueError("invalid mixed-index measurement cold_peak_rss_bytes")
    metrics["cold_peak_rss_bytes"] = peak
    return metrics


class RestoreInputs:
    """Keep the measured workers tied to one fixture and SDK generation."""

    def __init__(self, root, libraries, file_keyring=None):
        self.fixture = root / "fixture.json"
        self.files = (
            root / "backup.afe",
            self.fixture,
            root / "archive-key.json",
            file_keyring or root / "restore-key.json",
        )
        self.libraries = libraries
        self.generations = {
            path: file_generation(path.lstat())
            for path in (*self.files, *libraries.values())
        }
        self.archive_bytes = self.generations[self.files[0]][2]

    def workload(self):
        return read_workload(self.fixture)

    def fingerprints(self):
        cache = {}

        def digest(path):
            return pin_inventory_file(path, self.generations[path], cache)[1]

        return [digest(path) for path in self.files], {
            name: digest(path) for name, path in self.libraries.items()
        }

    def check(self, report=None, cold_reopen=False):
        for path, generation in self.generations.items():
            if file_generation(path.lstat()) != generation:
                kind = "restore fixture" if path in self.files else "library"
                raise ValueError(f"{kind} changed during comparison")
        if report is not None:
            check_restore_measurements(
                self.workload(), report, self.archive_bytes, cold_reopen=cold_reopen
            )


def check_restore_measurements(info, report, archive_bytes, *, cold_reopen):
    size = report.get("archive_bytes")
    if type(size) is not int or size <= 0 or size != archive_bytes:
        raise ValueError("unexpected restore archive size")
    if report.get("integrity_verified") is not True or (
        cold_reopen
        and report.get("cold_reopen", {}).get("integrity_verified") is not True
    ):
        raise ValueError("missing restore or reader integrity verification")
    if report.get("destination_denials") != DESTINATION_DENIALS:
        raise ValueError("missing or invalid destination key denials")
    expected = {name: len(keys) for name, keys in fixture_table_keys(info).items()}
    readers = (report, report["cold_reopen"]) if cold_reopen else (report,)
    for reader in readers:
        counts = reader.get("verified_table_rows")
        if counts != expected or any(type(n) is not int for n in counts.values()):
            raise ValueError("missing or inconsistent restored table inventory")
    growth = report.get("restore_new_peak_bytes")
    if type(growth) is not int or growth != restore_peak_growth(
        report.get("peak_before_restore_bytes"),
        report.get("peak_through_import_bytes"),
        report.get("peak_rss_bytes"),
    ):
        raise ValueError("missing or inconsistent restore peak growth")


def measure_profile(root, destination, file_keyring, **options):
    from antfly_embedded._library import find_library

    library = find_library()
    if library is None:
        raise ValueError("cannot identify the restore library")
    library = library.resolve(strict=True)
    if file_keyring is not None:
        file_keyring = file_keyring.resolve(strict=True)
    inputs = RestoreInputs(root, {"candidate": library}, file_keyring)
    info = inputs.workload()
    report = profiled_restore(
        root, destination, file_keyring, library=library, **options
    )
    inputs.check(report, options.get("cold_reopen"))
    metrics = restore_trial_metrics(
        info, report, cold_reopen=options.get("cold_reopen", False)
    )
    # Fingerprint after the worker to avoid warming the archive before import.
    files, libraries = inputs.fingerprints()
    inputs.check()
    if (
        options.get("source_sha256") is not None
        and files[0] != options["source_sha256"]
    ):
        raise ValueError("fixture differs from trusted archive digest")
    return report | {
        **metrics,
        "archive_sha256": files[0],
        "fixture_sha256": files[1],
        "library_sha256": libraries["candidate"],
    }


def restore_trial_metrics(info, report, *, cold_reopen, require_mixed_indexes=False):
    """Use one pinned workload and restore-through-close timer for all rates."""
    if any(
        key not in report
        or type(report[key]) is not type(value)
        or report[key] != value
        for key, value in info.items()
    ):
        raise ValueError("restore differs from prepared fixture")
    seconds = report.get("restore_seconds")
    rate = report.get("archive_restore_bytes_per_second")
    if (
        type(seconds) not in (int, float)
        or not math.isfinite(seconds)
        or seconds <= 0
        or type(rate) not in (int, float)
        or not math.isfinite(rate)
        or rate != report["archive_bytes"] / seconds
    ):
        raise ValueError("invalid restore timing or inconsistent archive throughput")
    metrics = input_rates(info, seconds)
    if any(
        key in report
        and (type(report[key]) not in (int, float) or report[key] != value)
        for key, value in metrics.items()
    ):
        raise ValueError("inconsistent restore input throughput")
    indexed = bool(info.get("index_searches"))
    verified_peak(report, indexed=indexed)
    if cold_reopen:
        metrics["cold_peak_rss_bytes"] = verified_peak(
            report.get("cold_reopen", {}), cold=True, indexed=indexed
        )
    if require_mixed_indexes:
        metrics.update(mixed_index_metrics(info, report))
    elif indexed:
        names = [] if info.get("without_text") else ["search"]
        if dimensions := info.get("vector_dimensions"):
            names.extend(f"{name}_search" for name in vector_indexes(dimensions))
        if not names:
            raise ValueError("indexed fixture has no search index")
        readers = {"restore": report}
        if cold_reopen:
            readers["cold"] = report["cold_reopen"]
        for stage, reader in readers.items():
            if info.get("graph"):
                metrics.update(graph_trial_metrics(info, reader, stage))
            for name in names:
                metrics.update(
                    verified_search_metrics(
                        reader.get(name), info["index_searches"], f"{stage}_{name}"
                    )
                )
    return metrics


def compare(
    root,
    baseline,
    candidate,
    trials,
    *,
    timeout=None,
    cold_reopen=False,
    candidate_first=False,
    low_memory_candidate=False,
    same_build_control=False,
    pinned_candidate=False,
    source_sha256=None,
    require_mixed_indexes=False,
):
    """Alternate fresh processes over the same immutable archive and keyrings."""
    if trials < 1:
        raise ValueError("expected a positive trial count")
    libraries = {
        "baseline": baseline.resolve(strict=True),
        "candidate": candidate.resolve(strict=True),
    }
    inputs = RestoreInputs(root, libraries)
    original, digests = inputs.fingerprints()
    if source_sha256 is not None:
        if pinned_candidate:
            raise ValueError("cannot compare pin overhead with both imports pinned")
        if source_sha256 != original[0]:
            raise ValueError("fixture differs from trusted archive digest")
    info = inputs.workload()
    if require_mixed_indexes:
        if (
            not cold_reopen
            or not info.get("source_dense_recall")
            or info.get("graph") is not True
            or info.get("without_text")
            or not info.get("vector_dimensions")
            or not 0 < info.get("index_searches", 0) <= info["rows"]
        ):
            raise ValueError(
                "mixed indexes require --cold-reopen and a text, vector and graph fixture"
            )
    if pinned_candidate and (low_memory_candidate or same_build_control):
        raise ValueError(
            "pin comparison requires identical allocator modes and no control"
        )
    if same_build_control:
        if low_memory_candidate:
            raise ValueError("control requires identical allocator modes")
        if libraries["baseline"] != libraries["candidate"]:
            raise ValueError("control requires the same library path")
    elif low_memory_candidate or pinned_candidate:
        if digests["baseline"] != digests["candidate"]:
            raise ValueError("mode comparison requires the same library build")
    elif digests["baseline"] == digests["candidate"]:
        raise ValueError("expected two distinct library builds")
    peak_fields = {
        "through_import": "peak_through_import_bytes",
        "through_close": "peak_rss_bytes",
        "through_verification": "peak_through_verification_bytes",
    }
    if cold_reopen:
        peak_fields["cold_reopen"] = "cold_peak_rss_bytes"
    runs = {name: [] for name in libraries}
    order = []
    pair = ("candidate", "baseline") if candidate_first else ("baseline", "candidate")
    for trial in range(trials):
        for name in pair if trial % 2 == 0 else reversed(pair):
            order.append(name)
            library = libraries[name]
            inputs.check()
            report = profiled_restore(
                root,
                library=library,
                timeout=timeout,
                cold_reopen=cold_reopen,
                low_memory=(name == "candidate") if low_memory_candidate else None,
                source_sha256=original[0]
                if pinned_candidate and name == "candidate"
                else source_sha256,
            )
            inputs.check(report, cold_reopen)
            metrics = restore_trial_metrics(
                info,
                report,
                cold_reopen=cold_reopen,
                require_mixed_indexes=require_mixed_indexes,
            )
            report.update(metrics)
            runs[name].append(report)
    # Check metadata around every worker and stream the inputs only at the
    # suite boundaries. Rehashing a large archive before each trial warms it.
    if inputs.fingerprints() != (original, digests):
        raise ValueError("restore fixture or library changed during comparison")
    inputs.check()
    return {
        **(
            {"source_dense_recall": info["source_dense_recall"]}
            if require_mixed_indexes
            else {}
        ),
        "rows": info["rows"],
        "raw_value_bytes_per_row": info["value_bytes"],
        "payload_encoding": "base64" if info.get("index_searches") else "hex",
        "fixture_sha256": original[1],
        "archive_bytes": inputs.archive_bytes,
        "archive_sha256": original[0],
        "trusted_source_sha256": source_sha256,
        "comparison": (
            "source_pin"
            if pinned_candidate
            else "control"
            if same_build_control
            else "allocator"
            if low_memory_candidate
            else "build"
        ),
        "library_sha256": digests,
        "run_order": order,
        "max_peak_rss_bytes": {
            name: {
                stage: max(row[key] for row in rows)
                for stage, key in peak_fields.items()
            }
            for name, rows in runs.items()
        },
        "median": {
            name: {
                key: statistics.median(row[key] for row in rows)
                for key in (
                    "restore_seconds",
                    "restore_cpu_seconds",
                    "restore_user_seconds",
                    "restore_system_seconds",
                    "restore_minor_faults",
                    "restore_major_faults",
                    "peak_before_restore_bytes",
                    "restore_new_peak_bytes",
                    "peak_through_import_bytes",
                    "stage_primary_ns",
                    *RESTORE_TIMINGS,
                    "peak_through_primary_bytes",
                    "activation_new_peak_bytes",
                    "activation_rss_change_bytes",
                    "staged_primary_file_bytes",
                    "publication_ns",
                    "publication_rss_change_bytes",
                    "publication_new_peak_bytes",
                    "peak_rss_bytes",
                    "peak_through_verification_bytes",
                    "archive_restore_bytes_per_second",
                    "restored_file_bytes",
                    *metrics,
                )
            }
            for name, rows in runs.items()
        },
        "trials": runs,
    }


def verified_peak(report, *, cold=False, indexed=False):
    """Validate high-water marks within one process in observation order."""
    if report.get("integrity_verified") is not True:
        raise ValueError("incomplete verification for RSS measurement")
    phases = [] if cold else ["peak_through_import_bytes", "peak_rss_bytes"]
    if indexed or report.get("index_searches") or "peak_through_search_bytes" in report:
        phases.append("peak_through_search_bytes")
    phases.append("peak_through_verification_bytes")
    if cold:
        phases.append("peak_rss_bytes")
    previous = 0
    if not cold and report.get("restore_phases"):
        # Both the native profiler and the Python worker read ru_maxrss for
        # this process. Publication finished before import returned to Python.
        previous = report["restore_phases"][-1]["peak_rss_bytes"]
    for phase in phases:
        value = report.get(phase)
        if type(value) is not int or value <= 0 or value < previous:
            raise ValueError(f"invalid verification RSS measurement {phase}")
        previous = value
    return previous


def _memory_check(peaks, limit):
    if not peaks or any(type(v) is not int or v <= 0 for v in peaks):
        raise ValueError("missing or invalid restore RSS measurement")
    return {
        "limit_bytes": limit,
        "max_peak_rss_bytes": max(peaks),
        "passed": max(peaks) <= limit,
    }


def export_memory_check(source, limit):
    """Check the isolated exporter independently of both restore readers."""
    return _memory_check([source.get("peak_rss_bytes")], limit)


def merge_sample(row):
    """Keep each table's drain separate so omitted work cannot lower the peak."""
    work = []
    peak = 0
    for phase in row.get("restore_phases", ()):
        if phase["phase"] != "runUntilIdle":
            continue
        if phase.get("pending_segments") != 0 or phase.get("failed_merges") != 0:
            raise ValueError("missing or incomplete text merge drain")
        counts = tuple(
            phase[key]
            for key in ("completed_merges", "merge_input_bytes", "merge_output_bytes")
        )
        allocated = phase["merge_peak_task_alloc_bytes"]
        if counts[0] and min(*counts, allocated) <= 0:
            raise ValueError("missing text merge measurements")
        work.append(counts)
        peak = max(peak, allocated)
    if not any(counts[0] for counts in work):
        raise ValueError("no completed text merge")
    return work, peak


def measurement_checks(
    report,
    limit,
    *,
    paired=False,
    minimum=None,
    cold_limit=None,
    merge_limit=None,
    verification_limit=None,
):
    """Check restore through close and isolated reader processes independently."""
    checks = {}
    trials = report["trials"]["candidate"] if paired else [report]
    if minimum is not None:
        checks["archive_size_check"] = archive_size_check(
            [trial.get("archive_bytes") for trial in trials], minimum
        )
    if limit is not None:
        checks["memory_check"] = _memory_check(
            [trial.get("peak_rss_bytes") for trial in trials], limit
        )
    if verification_limit is not None:
        checks["verification_memory_check"] = _memory_check(
            [verified_peak(trial) for trial in trials], verification_limit
        )
    if cold_limit is not None:
        checks["cold_reopen_memory_check"] = _memory_check(
            [
                verified_peak(
                    trial.get("cold_reopen", {}),
                    cold=True,
                    indexed=bool(trial.get("index_searches")),
                )
                for trial in trials
            ],
            cold_limit,
        )
    if merge_limit is not None:
        samples = [merge_sample(row) for row in trials]
        reference = samples[0][0]
        if paired:
            samples_to_check = samples + [
                merge_sample(row) for row in report["trials"]["baseline"]
            ]
            if any(work != reference for work, _ in samples_to_check):
                raise ValueError("text merge work differs between trials")
        peak = max(value for _, value in samples)
        checks["merge_memory_check"] = {
            "limit_bytes": merge_limit,
            "max_peak_task_alloc_bytes": peak,
            "passed": peak <= merge_limit,
        }
    return checks


def emit_report(
    report,
    limit,
    *,
    paired=False,
    minimum=None,
    cold_limit=None,
    merge_limit=None,
    verification_limit=None,
):
    """Check restore through close and isolated reader processes independently."""
    report.update(
        measurement_checks(
            report,
            limit,
            paired=paired,
            minimum=minimum,
            cold_limit=cold_limit,
            merge_limit=merge_limit,
            verification_limit=verification_limit,
        )
    )
    print(json.dumps(report))
    measured = (
        (row for rows in report["trials"].values() for row in rows)
        if paired
        else (report,)
    )
    for row in measured:
        if row.get("native_errors"):
            raise SystemExit("native errors during profiled restore or verification")
        if any(phase.get("failed_merges") for phase in row.get("restore_phases", ())):
            raise SystemExit("failed text merges during profiled restore")
    if minimum is not None and not report["archive_size_check"]["passed"]:
        raise SystemExit("archive below --min-archive-bytes")
    if merge_limit is not None and not report["merge_memory_check"]["passed"]:
        raise SystemExit("merge exceeded --max-merge-task-bytes")
    if limit is not None and not report["memory_check"]["passed"]:
        raise SystemExit("restore exceeded --max-peak-rss-bytes")
    if (
        verification_limit is not None
        and not report["verification_memory_check"]["passed"]
    ):
        raise SystemExit(
            "restore and verification exceeded --max-verification-rss-bytes"
        )
    if cold_limit is not None and not report["cold_reopen_memory_check"]["passed"]:
        raise SystemExit("reader exceeded --max-cold-reopen-rss-bytes")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("prepare", help="create a new fixture directory")
    create.add_argument("directory", type=Path)
    create.add_argument(
        "--encrypted-source",
        action="store_true",
        help="seed with a temporary file key and measure export in a new process",
    )
    create.add_argument(
        "--max-export-rss-bytes",
        type=int,
        help="fail after reporting if the isolated --encrypted-source export exceeds this RSS through close",
    )
    create.add_argument(
        "--without-text",
        action="store_true",
        help="drop both default text indexes before seeding to isolate primary restore cost",
    )
    create.add_argument(
        "--term-only",
        action="store_true",
        help="index only the term field while preserving the full document payload",
    )
    create.add_argument(
        "--index-searches",
        type=int,
        default=0,
        help="verify this many distinct single-table searches twice and report first and repeat pass latency and throughput",
    )
    create.add_argument(
        "--vector-dimensions",
        type=int,
        default=0,
        help="add external dense and sparse vectors to the --index-searches workload",
    )
    create.add_argument(
        "--primary-dense",
        action="store_true",
        help="supply dense vectors through the indexed document field",
    )
    create.add_argument(
        "--primary-sparse",
        action="store_true",
        help="supply sparse vectors through the indexed document field",
    )
    create.add_argument(
        "--graph",
        action="store_true",
        help="add a graph ring and verify every edge in both directions after restore",
    )
    create.add_argument("--rows", type=int, default=512)
    create.add_argument("--value-bytes", type=int, default=32768)
    paired = commands.add_parser(
        "compare", help="compare two stripped SDK builds on one fixture"
    )
    paired.add_argument("directory", type=Path)
    paired.add_argument("--baseline", type=Path, required=True)
    paired.add_argument("--candidate", type=Path, required=True)
    paired.add_argument(
        "--require-mixed-indexes",
        action="store_true",
        help="require --cold-reopen and verify graph, text and both vector indexes for each reader",
    )
    modes = paired.add_mutually_exclusive_group()
    modes.add_argument(
        "--same-build-control",
        action="store_true",
        help="estimate run-to-run variation using identical library paths and settings",
    )
    modes.add_argument(
        "--low-memory-candidate",
        action="store_true",
        help="use the same library for both modes and require observed allocator selection",
    )
    modes.add_argument(
        "--pinned-candidate",
        action="store_true",
        help="use one library and verify the fixture ciphertext digest during candidate imports",
    )
    paired.add_argument(
        "--candidate-first",
        action="store_true",
        help="start with the candidate, then reverse order each pair without changing memory gates",
    )
    paired.add_argument(
        "--trials", type=int, default=4, help="fresh processes per build"
    )
    read = commands.add_parser("restore", help="measure one restore")
    read.add_argument("directory", type=Path)
    read.add_argument(
        "--file-keyring",
        type=Path,
        help="use a separate destination keyring instead of the generated fixture key",
    )
    read.add_argument(
        "--destination-dir",
        type=Path,
        help="create a new private staging directory and retain target.aflite there, including partial output on failure",
    )
    read.add_argument(
        "--profile",
        action="store_true",
        help="include native phase times, process memory and staged file sizes",
    )
    for command in (read, paired):
        command.add_argument(
            "--source-sha256",
            help="require this trusted lowercase SHA-256 during every import, including both sides of a comparison",
        )
        command.add_argument(
            "--max-verification-rss-bytes",
            type=int,
            help="cap each candidate process through restore, index probes, row checks and the integrity walk",
        )
        command.add_argument(
            "--cold-reopen",
            action="store_true",
            help="copy only the restored Lite file and repeat verification in a fresh process",
        )
        command.add_argument(
            "--timeout-seconds",
            type=int,
            help="bound each profiled worker including verification (restore --profile or compare)",
        )
        command.add_argument(
            "--min-archive-bytes",
            type=int,
            help="require each candidate restore to use an archive at least this large",
        )
        command.add_argument(
            "--max-peak-rss-bytes",
            type=int,
            help="fail after reporting if any candidate process exceeds this RSS through close, excluding verification",
        )
        command.add_argument(
            "--max-merge-task-bytes",
            type=int,
            help="require completed, fully drained text merges with equal work across trials and cap candidate peak task allocations",
        )
        command.add_argument(
            "--max-cold-reopen-rss-bytes",
            type=int,
            help="require --cold-reopen and bound each candidate reader through verification",
        )
    reopen = commands.add_parser(
        "reopen",
        help="verify a restored database in a fresh process without the archive",
    )
    reopen.add_argument("database", type=Path)
    reopen.add_argument(
        "--fixture", required=True, type=Path, help="prepared fixture.json"
    )
    reopen.add_argument("--file-keyring", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "prepare":
        try:
            validate_preparation(vars(args))
            _validate_export_limit(args.encrypted_source, args.max_export_rss_bytes)
        except ValueError as exc:
            parser.error(str(exc))
        prepare(
            args.directory,
            args.rows,
            args.value_bytes,
            encrypted_source=args.encrypted_source,
            max_export_rss_bytes=args.max_export_rss_bytes,
            without_text=args.without_text,
            term_only=args.term_only,
            index_searches=args.index_searches,
            vector_dimensions=args.vector_dimensions,
            primary_dense=args.primary_dense,
            primary_sparse=args.primary_sparse,
            graph=args.graph,
        )
    elif args.command == "reopen":
        info = read_workload(args.fixture)
        result = verify_restored(args.database, args.file_keyring, info)
        print(json.dumps({**result, "peak_rss_bytes": peak_rss_bytes()}))
    else:
        if args.min_archive_bytes is not None and args.min_archive_bytes <= 0:
            parser.error("--min-archive-bytes must be positive")
        if args.max_peak_rss_bytes is not None and args.max_peak_rss_bytes <= 0:
            parser.error("--max-peak-rss-bytes must be positive")
        if args.max_cold_reopen_rss_bytes is not None and (
            not args.cold_reopen or args.max_cold_reopen_rss_bytes <= 0
        ):
            parser.error(
                "--max-cold-reopen-rss-bytes requires a positive value and --cold-reopen"
            )
        paired = args.command == "compare"
        if args.max_merge_task_bytes is not None and (
            args.max_merge_task_bytes <= 0 or not (paired or args.profile)
        ):
            parser.error(
                "--max-merge-task-bytes requires a positive value and restore --profile or compare"
            )
        worker_options = {}
        if (
            args.max_verification_rss_bytes is not None
            and args.max_verification_rss_bytes <= 0
        ):
            parser.error("--max-verification-rss-bytes must be positive")
        if args.source_sha256 is not None:
            if paired and args.pinned_candidate:
                parser.error(
                    "--source-sha256 cannot be combined with --pinned-candidate"
                )
            worker_options["source_sha256"] = args.source_sha256
        if args.cold_reopen:
            if not (paired or args.profile):
                parser.error("--cold-reopen requires restore --profile or compare")
            worker_options["cold_reopen"] = True
        if args.timeout_seconds is not None:
            if args.timeout_seconds < 1 or not (paired or args.profile):
                parser.error(
                    "--timeout-seconds requires a positive value and restore --profile or compare"
                )
            worker_options["timeout"] = args.timeout_seconds
        if paired:
            if args.require_mixed_indexes:
                worker_options["require_mixed_indexes"] = True
            if args.pinned_candidate:
                worker_options["pinned_candidate"] = True
            if args.same_build_control:
                worker_options["same_build_control"] = True
            if args.low_memory_candidate:
                worker_options["low_memory_candidate"] = True
            if args.candidate_first:
                worker_options["candidate_first"] = True
            report = compare(
                args.directory,
                args.baseline,
                args.candidate,
                args.trials,
                **worker_options,
            )
        else:
            run = measure_profile if args.profile else restore
            report = run(
                args.directory,
                args.destination_dir,
                args.file_keyring,
                **worker_options,
            )
        emit_report(
            report,
            args.max_peak_rss_bytes,
            paired=paired,
            minimum=args.min_archive_bytes,
            cold_limit=args.max_cold_reopen_rss_bytes,
            merge_limit=args.max_merge_task_bytes,
            verification_limit=args.max_verification_rss_bytes,
        )


if __name__ == "__main__":
    main()
