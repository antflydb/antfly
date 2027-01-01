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

"""Measure Lite archive export/restore or native snapshot key rotation on one synthetic database."""

import argparse
import base64
import hashlib
import json
import math
import os
import random
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

DEFAULT_TEXT_INDEX = "full_text_index_v0"


def measure(
    command, *, stdout=subprocess.DEVNULL, stderr=None, env=None, attempts=None
):
    # wait4 gives this child's peak RSS, independent of earlier, larger jobs.
    start = time.monotonic()
    with subprocess.Popen(command, stdout=stdout, stderr=stderr, env=env) as process:
        _, status, usage = os.wait4(process.pid, 0)
        process.returncode = os.waitstatus_to_exitcode(status)
    cost = {
        "seconds": time.monotonic() - start,
        "cpu_seconds": usage.ru_utime + usage.ru_stime,
        "peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
    }
    if attempts is not None:
        attempts.append(cost)
    if process.returncode:
        raise subprocess.CalledProcessError(process.returncode, command)
    return cost


def operation_costs(operation, costs, sizes, rate_name):
    """Use each trial's actual byte count for rates and preserve the highest RSS."""
    checked_bytes(sizes)
    seconds = [cost.get("seconds") for cost in costs]
    if any(
        type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed <= 0
        for elapsed in seconds
    ):
        raise ValueError(f"invalid {operation} timing")
    peaks = checked_bytes([cost.get("peak_rss_bytes") for cost in costs])
    return {
        "seconds": statistics.median(seconds),
        rate_name: statistics.median(
            size / (1024**2 * elapsed)
            for size, elapsed in zip(sizes, seconds, strict=True)
        ),
        "peak_rss_bytes": max(peaks),
    }


def archive_operation_costs(samples_by_variant, rows, value_bytes):
    """Median trial rates and worst observed RSS for each archive operation."""
    summaries = {}
    for variant, samples in samples_by_variant.items():
        summaries[variant] = {}
        sizes = checked_bytes([sample.get("archive_bytes") for sample in samples])
        for operation in ("export", "restore", "inspect", "verify"):
            if not any(operation in sample for sample in samples):
                continue
            costs = [sample[operation] for sample in samples]
            summary = operation_costs(operation, costs, sizes, "archive_mib_per_second")
            if operation in ("export", "restore"):
                # Count source rows once, before base64, framing and replication.
                seconds = [cost["seconds"] for cost in costs]
                summary["rows_per_second"] = statistics.median(
                    rows / elapsed for elapsed in seconds
                )
                summary["raw_value_mib_per_second"] = statistics.median(
                    rows * value_bytes / (1024**2 * elapsed) for elapsed in seconds
                )
            if any("server_rss_sampled_peak_bytes" in cost for cost in costs):
                # Server samples are independent of the CLI's wait4 high-water mark.
                summary["server_rss_sampled_peak_bytes"] = max(
                    checked_bytes(
                        [cost.get("server_rss_sampled_peak_bytes") for cost in costs]
                    )
                )
            summaries[variant][operation] = summary
    return summaries


def recovery_imports():
    # Keep the recovery imports out of the fresh, measured SDK reader.
    scripts = str(Path(__file__).resolve().parents[1])
    if scripts not in sys.path:
        sys.path.insert(0, scripts)


def generation_guard(paths, label):
    recovery_imports()
    from recovery.evidence import file_generation

    generations = {path: file_generation(path.stat()) for path in paths}

    def check():
        for path, generation in generations.items():
            if file_generation(path.stat()) != generation:
                raise ValueError(f"{label} changed during comparison")

    return check


def checked_bytes(values):
    if not values or any(type(value) is not int or value <= 0 for value in values):
        raise ValueError("missing or invalid benchmark byte count")
    return values


def archive_size_check(sizes, minimum):
    smallest = min(checked_bytes(sizes))
    return {
        "minimum_bytes": minimum,
        "min_archive_bytes": smallest,
        "passed": smallest >= minimum,
    }


def restore_checks(report, minimum, limit, cold_limit):
    """Use the smallest individual archive and worst independent process peaks."""
    checks = {}
    trials = [
        row for row in report["samples"] if row.get("build", "candidate") == "candidate"
    ]

    if minimum is not None:
        sizes = [
            trial.get("archive_file_bytes", report.get("archive_bytes"))
            for trial in trials
        ]
        checks["archive_size_check"] = archive_size_check(sizes, minimum)

    def memory_check(peaks, bound):
        peak = max(checked_bytes(peaks))
        return {
            "limit_bytes": bound,
            "max_peak_rss_bytes": peak,
            "passed": peak <= bound,
        }

    if limit is not None:
        checks["memory_check"] = memory_check(
            [trial.get("restore", trial).get("peak_rss_bytes") for trial in trials],
            limit,
        )
    if cold_limit is not None:
        checks["cold_reopen_memory_check"] = memory_check(
            [
                trial.get("indexed_read", {}).get("process_peak_rss_bytes")
                for trial in trials
            ],
            cold_limit,
        )
    return checks


def archive_sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def inspected_payload(
    report, rows, mode, archive_size, archive_digest, *, shards, wrapping_key_id
):
    """Bind the clear portable payload and the exported file to one inspection."""
    recovery_imports()
    from recovery.key_dependency import EnvelopeDependency, valid_nonempty_pin

    source = report["source"]
    complete = report["completeness"]
    inventory = report["inventory"]
    if (
        complete["scan_complete"] is not True
        or complete["counts_complete"] is not True
        or complete.get("failure_code") is not None
        or source["format"] != "portable"
        or inventory["shards"] != shards
        or inventory["documents"] != rows
        or not valid_nonempty_pin(source["sha256"])
        or not valid_nonempty_pin(archive_digest)
    ):
        raise ValueError("incomplete portable archive inventory")
    checked_bytes(
        [
            archive_size,
            source["size_bytes"],
            inventory["documents"],
            inventory["shards"],
        ]
    )
    payload = (source["size_bytes"], source["sha256"])
    protection = source["archive_protection"]
    if mode == "afb":
        if protection is not None or payload != (archive_size, archive_digest):
            raise ValueError("inspection differs from the exported AFB")
    elif mode == "afe":
        if (
            not isinstance(protection, dict)
            or protection.get("ciphertext_sha256") != archive_digest
            or type(protection.get("ciphertext_size_bytes")) is not int
            or protection["ciphertext_size_bytes"] != archive_size
            or protection.get("cipher") != "aes256-gcm"
            or protection.get("envelope_cipher") != "aes256-gcm"
            or protection.get("wrapping_key_id") != wrapping_key_id
        ):
            raise ValueError("inspection differs from the exported AFE")
        EnvelopeDependency.read(protection, "afe", required=True)
    else:
        raise ValueError("unknown archive format")
    return payload


def index_term(index):
    return f"backupcanary{index:08d}"


def index_replay_complete(index):
    """A full row count can survive a pending change to an existing document."""
    applied = index.get("replay_applied_sequence")
    target = index.get("replay_target_sequence")
    return (
        type(applied) is int
        and type(target) is int
        and 0 <= applied == target
        and index.get("replay_catch_up_required") is False
        and index.get("catch_up_active") is False
    )


def verified_text_count(status, rows):
    # The CLI opens only the catalog. Its replay markers and document count
    # are durable, but text_merge.active_segments requires a loaded index.
    matches = [
        index
        for index in status["stats"]["indexes"]
        if index["name"] == DEFAULT_TEXT_INDEX
    ]
    if len(matches) != 1 or matches[0]["kind"] != "full_text":
        raise ValueError(f"expected one full-text index named {DEFAULT_TEXT_INDEX}")
    index = matches[0]
    if (
        type(index["doc_count"]) is not int
        or index["doc_count"] != rows
        or not index_replay_complete(index)
        or index["load_error"] is not None
        or index["index_repair_id"] is not None
        or index["repair_degraded"]
    ):
        raise ValueError(
            f"{DEFAULT_TEXT_INDEX} incomplete: {index['doc_count']}/{rows} documents, "
            f"replay_complete={index_replay_complete(index)}, "
            f"load_error={index['load_error']}, repair_id={index['index_repair_id']}, "
            f"degraded={index['repair_degraded']}"
        )
    return index["doc_count"]


def verified_segments(db, rows):
    # Both directory and Lite SDK readers own a loaded index. SDK status
    # omits null fields and exposes the active segment count directly.
    indexes = db.status()["stats"]["indexes"]
    (index,) = (item for item in indexes if item["name"] == DEFAULT_TEXT_INDEX)
    if (
        index["kind"] != "full_text"
        or type(index["doc_count"]) is not int
        or index["doc_count"] != rows
        or not index_replay_complete(index)
        or index["repair_degraded"]
        or index.get("load_error") is not None
        or index.get("index_repair_id") is not None
        or type(index.get("text_active_segments")) is not int
        or index["text_active_segments"] < 1
    ):
        raise ValueError(f"incomplete reopened text index: {index}")
    return index["text_active_segments"]


MAX_LATENCY_SAMPLES = 4096


def text_request(index):
    return {
        "full_text_index": DEFAULT_TEXT_INDEX,
        "full_text_search": {"match": index_term(index), "field": "term"},
        "limit": 2,
    }


def measure_search_pass(db, probes, request_for=text_request):
    """Time search calls, including decoding. Batch throughput includes validation."""
    count = len(probes)
    if not count:
        raise ValueError("at least one index probe is required")
    # Select the same positions on both passes without reducing result checks.
    positions = None
    if count > MAX_LATENCY_SAMPLES:
        positions = set(random.Random(2011).sample(range(count), MAX_LATENCY_SAMPLES))
    samples = []
    started = time.monotonic_ns()
    for position, index in enumerate(probes):
        request = request_for(index)
        before = time.monotonic_ns()
        result = db.search(request)
        elapsed = time.monotonic_ns() - before
        if position == 0:
            first_ns = elapsed
        if positions is None or position in positions:
            samples.append(elapsed)
        hits = result["responses"][0]["hits"]["hits"]
        ids = [hit["_id"] for hit in hits]
        if ids != [str(index)]:
            raise ValueError(
                f"{request.get('indexes', DEFAULT_TEXT_INDEX)} returned {ids} for document {index}"
            )
        del hits, result
    seconds = (time.monotonic_ns() - started) / 1e9
    samples.sort()

    def percentile(p):
        # Nearest rank, also well-defined for a single search.
        return samples[(p * len(samples) - 1) // 100] / 1e6

    return seconds, {
        "queries_per_second": count / seconds if seconds else None,
        "first_query_ms": first_ns / 1e6,
        "latency_samples": len(samples),
        "p50_ms": percentile(50),
        "p95_ms": percentile(95),
        "p99_ms": percentile(99),
    }


class SearchProbes:
    """Replay distinct row IDs without materializing a large sample."""

    def __init__(self, rows, searches):
        if not 0 < searches <= rows:
            raise ValueError("invalid index search count")
        self.rows = rows
        self.searches = searches

    def __len__(self):
        return self.searches

    def __iter__(self):
        rng = random.Random(2008)
        start = rng.randrange(self.rows)
        step = rng.randrange(1, self.rows) if self.rows > 1 else 1
        while math.gcd(step, self.rows) != 1:
            step += 1
        for i in range(self.searches):
            yield (start + i * step) % self.rows


def index_probes(rows, searches):
    # Preserve the exact probe order and setup timing for smaller runs.
    return (
        random.Random(2008).sample(range(rows), searches)
        if searches <= 65536
        else SearchProbes(rows, searches)
    )


def measure_index_reads(
    database,
    rows,
    searches,
    keyring=None,
    *,
    request_for=text_request,
    check_text_segments=False,
):
    import antfly_embedded as af

    probes = index_probes(rows, searches)
    started = time.monotonic()
    with af.open(
        database,
        storage=af.Storage.LITE,
        mode=af.OpenMode.READONLY,
        file_keyring=keyring,
    ) as db:
        open_seconds = time.monotonic() - started
        first_batch_seconds, first = measure_search_pass(db, probes, request_for)
        repeat_batch_seconds, repeat = measure_search_pass(db, probes, request_for)
        coverage = {}
        if check_text_segments:
            coverage["verified_index_segments"] = verified_segments(db, rows)
    return {
        **coverage,
        "queries_per_batch": searches,
        "open_seconds": open_seconds,
        "first_batch_seconds": first_batch_seconds,
        "repeat_batch_seconds": repeat_batch_seconds,
        "first_pass": first,
        "repeat_pass": repeat,
    }


def verified_search_metrics(search, searches, label):
    """Require both independently timed passes before counting a reader."""
    if (
        not isinstance(search, dict)
        or type(search.get("queries_per_batch")) is not int
        or search["queries_per_batch"] != searches
    ):
        raise ValueError(f"incomplete {label} query count")
    metrics = {}
    for phase in ("first", "repeat"):
        sample = search.get(f"{phase}_pass")
        if (
            not isinstance(sample, dict)
            or type(sample.get("latency_samples")) is not int
            or sample["latency_samples"] != min(searches, MAX_LATENCY_SAMPLES)
        ):
            raise ValueError(f"incomplete {label} {phase} latency sample")
        prefix = f"{label}_{phase}"
        seconds = search.get(f"{phase}_batch_seconds")
        rate = sample.get("queries_per_second")
        if (
            type(seconds) not in (int, float)
            or not math.isfinite(seconds)
            or seconds <= 0
            or type(rate) not in (int, float)
            or not math.isfinite(rate)
            or rate != searches / seconds
        ):
            raise ValueError(f"inconsistent search throughput {prefix}")
        # The worker measures each request inside the batch. Its first
        # request is always reported, even if it falls outside the sample.
        first = sample.get("first_query_ms")
        percentiles = [sample.get(f"p{rank}_ms") for rank in (50, 95, 99)]
        if any(
            type(ms) not in (int, float)
            or not math.isfinite(ms)
            or not 0 < ms <= seconds * 1000
            for ms in (first, *percentiles)
        ) or percentiles != sorted(percentiles):
            raise ValueError(f"invalid search measurement {prefix}")
        if searches == 1 and any(ms != first for ms in percentiles):
            raise ValueError(f"inconsistent single search {prefix}")
        metrics[f"{prefix}_p95_ms"] = sample["p95_ms"]
        metrics[f"{prefix}_seconds"] = seconds
    return metrics


def fixture_payload(index, size):
    # The scan returns decimal IDs in lexicographic order. Regenerate any
    # single value independently of insertion order and the preceding rows.
    return base64.b64encode(random.Random(1977 + index).randbytes(size)).decode()


def fixture_page_size(size, maximum):
    encoded = 4 * ((size + 2) // 3) + 128
    return max(1, min(maximum, (4 * 1024 * 1024) // encoded))


def verify_fixture_pages(fetch, rows, size, indexed):
    # A strictly increasing stream of N canonical IDs in [0, N) proves
    # coverage without keeping a second copy of the fixture in memory.
    start = ""
    count = 0
    limit = fixture_page_size(size, 512)
    digits = len(str(rows - 1))
    while True:
        page = fetch(start, limit)
        if not isinstance(page, list) or len(page) > limit:
            raise ValueError("invalid scan page")
        for row in page:
            key = row["_id"]
            if (
                not isinstance(key, str)
                or key <= start
                or not key.isascii()
                or not key.isdecimal()
                or len(key) > digits
                or (len(key) > 1 and key.startswith("0"))
            ):
                raise ValueError("invalid or unordered fixture document ID")
            index = int(key)
            if index >= rows:
                raise ValueError("fixture document ID out of range")
            if row["_source"]["payload"] != fixture_payload(index, size):
                raise ValueError(f"document {key} differs from the generated fixture")
            if indexed and row["_source"].get("term") != index_term(index):
                raise ValueError(f"document {key} has an unexpected search term")
            start = key
            count += 1
        if len(page) < limit:
            break
        del page, row
    if count != rows:
        raise ValueError(f"restored database omitted {rows - count} documents")


def benchmark(args, root, check_inputs, reader_library):
    recovery_imports()
    from recovery.evidence import unique_fields
    from recovery.key_dependency import EnvelopeDependency

    def timed(*args, **kwargs):
        check_inputs()
        result = measure(*args, **kwargs)
        check_inputs()
        return result

    lite = [str(args.binary.resolve()), "lite"]
    source = root / "source.aflite"
    key = root / "key.json"
    cipher_flags = ["--cipher", args.cipher] if args.cipher else []
    file_cipher_flags = cipher_flags if args.rotation or args.encrypted_files else []

    def keyring(path, name):
        entry = {"id": name, "key": secrets.token_hex(32)}
        if args.cipher:
            entry["cipher"] = args.cipher
        with path.open("x") as stream:
            os.fchmod(stream.fileno(), 0o600)
            json.dump({"active": name, "keys": [entry]}, stream)

    keyring(key, "archive")
    source_credentials = []
    destination_credentials = []
    if args.rotation or args.encrypted_files:
        source_key = root / "source-key.json"
        keyring(source_key, "source")
        source_credentials = ["--file-keyring", str(source_key)]
    if args.encrypted_files and not args.rotation:
        destination_key = root / "destination-key.json"
        keyring(destination_key, "destination")
        destination_credentials = ["--file-keyring", str(destination_key)]

    def verify_index_reads(database, file_credentials, *, cli=lite):
        if not args.index_searches:
            return {}
        with tempfile.TemporaryFile(dir=root) as report:
            worker = timed(
                [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--index-worker",
                    str(database),
                    str(args.rows),
                    str(args.index_searches),
                    *[str(path) for path in file_credentials[1:]],
                ],
                stdout=report,
                env={**os.environ, "ANTFLY_LIBRARY": str(reader_library)},
            )
            report.seek(0)
            search = json.load(report)
            checked_bytes([worker.get("peak_rss_bytes")])
            verified_search_metrics(search, args.index_searches, "indexed_read")
            segments = search.get("verified_index_segments")
            if type(segments) is not int or segments < 1:
                raise ValueError("missing or invalid reader segment count")
            # Check coverage after the timed reader so status cannot warm its caches.
            status = json.loads(
                subprocess.check_output([*cli, *file_credentials, "status", database])
            )
            return {
                "indexed_read": {
                    **search,
                    "verified_index_documents": verified_text_count(status, args.rows),
                    "process_peak_rss_bytes": worker["peak_rss_bytes"],
                }
            }

    probes = {0, args.rows // 2, args.rows - 1}
    subprocess.run(
        [*lite, *source_credentials, "init", source, *file_cipher_flags],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    if args.without_text_index or args.build_text_index_after_load:
        subprocess.run(
            [
                *lite,
                *source_credentials,
                "index",
                "drop",
                source,
                "--index",
                DEFAULT_TEXT_INDEX,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )

    def verify_index_configuration(
        database, file_credentials, *, cli=lite, expect_empty=False
    ):
        if not (
            expect_empty or args.without_text_index or args.build_text_index_after_load
        ):
            return
        indexes = json.loads(
            subprocess.check_output(
                [*cli, *file_credentials, "index", "list", database]
            )
        )
        if expect_empty or args.without_text_index:
            if indexes:
                raise ValueError("the no-index fixture contains a configured index")
        elif [index["name"] for index in indexes] != [DEFAULT_TEXT_INDEX]:
            raise ValueError(
                "the indexed fixture does not contain the expected text index"
            )

    verify_index_configuration(
        source, source_credentials, expect_empty=args.build_text_index_after_load
    )
    batch = root / "batch.json"
    batch_size = fixture_page_size(args.value_bytes, 64)
    for start in range(0, args.rows, batch_size):
        rows = {}
        for index in range(start, min(start + batch_size, args.rows)):
            rows[str(index)] = {"payload": fixture_payload(index, args.value_bytes)}
            if args.index_searches:
                rows[str(index)]["term"] = index_term(index)
        with batch.open("w") as output:
            json.dump({"inserts": rows}, output)
        del rows
        subprocess.run(
            [*lite, *source_credentials, "batch", source, "--file", batch],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    batch.unlink()
    drain = [*lite, *source_credentials, "run-until-idle", source]
    subprocess.run(drain, check=True, stdout=subprocess.DEVNULL)
    source_index_cost = {}
    if args.build_text_index_after_load:
        primary_bytes = source.stat().st_size
        index_file = root / "source-text-index.json"
        index_file.write_text(
            json.dumps(
                {"name": DEFAULT_TEXT_INDEX, "kind": "full_text", "config_json": "{}"}
            )
        )
        create = [
            *lite,
            *source_credentials,
            "index",
            "create",
            source,
            "--file",
            index_file,
        ]
        if args.build_text_index_after_load == "deferred":
            create.append("--deferred")
        create_cost = timed(create)
        drain_cost = timed(drain)
        verify_index_configuration(source, source_credentials)
        source_index_cost = {
            "source_index_build": {
                "mode": args.build_text_index_after_load,
                "primary_file_bytes": primary_bytes,
                "indexed_file_bytes": source.stat().st_size,
                "create": create_cost,
                "drain": drain_cost,
                **verify_index_reads(source, source_credentials),
            }
        }

    def lookup(database, index, file_credentials):
        return json.loads(
            subprocess.check_output(
                [
                    *lite,
                    *file_credentials,
                    "lookup",
                    database,
                    "--key",
                    str(index),
                    "--readonly",
                ]
            )
        )

    def verify_all_rows(database, file_credentials, *, cli=lite):
        scan_file = root / "verify-scan.json"

        def fetch(start, page_size):
            scan_file.write_text(
                json.dumps(
                    {
                        "from": start,
                        "fields": ["payload", "term"]
                        if args.index_searches
                        else ["payload"],
                        "include_documents": True,
                        "limit": page_size,
                    }
                )
            )
            return json.loads(
                subprocess.check_output(
                    [*cli, *file_credentials, "scan", database, "--file", scan_file]
                )
            )["documents"]

        verify_fixture_pages(fetch, args.rows, args.value_bytes, args.index_searches)

    def verify(database, file_credentials=()):
        if args.verify_all:
            verify_all_rows(database, file_credentials)
            return
        for index in sorted(probes):
            payload = fixture_payload(index, args.value_bytes)
            doc = lookup(database, index, file_credentials)
            if (
                doc.get("found") is not True
                or doc.get("_id") != str(index)
                or doc.get("_source", {}).get("payload") != payload
            ):
                raise ValueError(f"document {index} differs from the generated fixture")

    def verify_restored(database, file_credentials, *, cli=lite, paired=False):
        # Keep the measured reader, status, value checks and denial probes
        # bound to the same published generation.
        check_file = generation_guard([database], "restored Lite file")
        reads = verify_index_reads(database, file_credentials, cli=cli)
        if paired:
            verify_all_rows(database, file_credentials, cli=cli)
        else:
            verify(database, file_credentials)
        verify_index_configuration(database, file_credentials, cli=cli)
        if file_credentials:
            verify_destination_key(database, cli, source_key)
        check_file()
        return reads

    def verify_destination_key(database, cli, wrong_key):
        from recovery.drills import verify_denial_diagnostic

        # A crash, unrelated failure or output alongside a denial is not
        # evidence of a destination protected by an independent file key.
        for credentials, reason in (
            ([], "LiteFileKeyRequired"),
            (["--file-keyring", wrong_key], "Unavailable"),
            (["--file-keyring", key], "Unavailable"),
        ):
            probe = subprocess.run(
                [*cli, *credentials, "lookup", database, "--key", "0", "--readonly"],
                check=False,
                capture_output=True,
            )
            if probe.returncode != 1:
                raise ValueError("expected a verified Lite destination key rejection")
            verify_denial_diagnostic(probe.stdout, probe.stderr, "lite", reason)

    verify(source, source_credentials)
    samples = []
    if args.restore_baseline or args.compare_file_encryption:
        archive = root / "retained.afe"
        credentials = ["--keyring", key]
        subprocess.run(
            [
                *lite,
                *source_credentials,
                "backup",
                source,
                "--out",
                archive,
                *credentials,
                *cipher_flags,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )

        check_archive = generation_guard(
            (archive, key, source_key, destination_key), "retained archive or keyring"
        )
        before = archive_sha256(archive)
        if args.restore_baseline:
            variation = "build"
            variants = (
                ("baseline", [str(args.restore_baseline.resolve()), "lite"], True),
                ("candidate", lite, True),
            )
        else:
            variation = "file_encryption"
            variants = (("plaintext", lite, False), ("encrypted", lite, True))
        for trial in range(args.repeats):
            order = variants if trial % 2 == 0 else reversed(variants)
            for variant, cli, encrypted in order:
                file_credentials = destination_credentials if encrypted else []
                restore_cipher_flags = file_cipher_flags if encrypted else []
                with tempfile.TemporaryDirectory(dir=root) as folder:
                    destination = Path(folder)
                    restored = destination / "restored.aflite"
                    scratch = destination / "unusable-scratch"
                    scratch.touch()
                    check_archive()
                    cost = timed(
                        [
                            *cli,
                            *file_credentials,
                            "restore",
                            archive,
                            "--out",
                            restored,
                            "--staging-dir",
                            scratch,
                            *credentials,
                            *restore_cipher_flags,
                        ]
                    )
                    check_archive()
                    indexed_read = verify_restored(
                        restored, file_credentials, cli=cli, paired=True
                    )
                    if scratch.stat().st_size != 0:
                        raise ValueError("the reserved staging path was modified")
                    samples.append(
                        {
                            "trial": trial + 1,
                            variation: variant,
                            "restored_file_bytes": restored.stat().st_size,
                            **cost,
                            **indexed_read,
                        }
                    )
        if archive_sha256(archive) != before:
            raise ValueError("restore changed the retained archive")
        check_archive()
        archive_bytes = archive.stat().st_size
        costs = archive_operation_costs(
            {
                variant: [
                    {"archive_bytes": archive_bytes, "restore": sample}
                    for sample in samples
                    if sample[variation] == variant
                ]
                for variant, _, _ in variants
            },
            args.rows,
            args.value_bytes,
        )
        return {
            "cipher": args.cipher,
            "rows": args.rows,
            "raw_value_bytes_per_row": args.value_bytes,
            "verified_values_per_output": args.rows,
            "archive_bytes": archive_bytes,
            "archive_sha256": before,
            "default_text_index": not args.without_text_index,
            **source_index_cost,
            "samples": samples,
            "archive_operation_costs": costs,
            "median_restore_seconds": {
                variant: summary["restore"]["seconds"]
                for variant, summary in costs.items()
            },
        }

    if args.rotation:
        from recovery.drills import inspect_destination

        def inspect_file(database, ring, expected_key):
            proof = inspect_destination(
                lambda *params: subprocess.run([lite[0], *params], capture_output=True),
                database,
                ring,
            )
            if (
                proof["wrapping_key_id"] != expected_key
                or proof["documents"] != args.rows
                or proof["sha256"] != archive_sha256(database)
            ):
                raise ValueError("rotation inventory differs from the expected file")
            return proof

        target_key = root / "next.json"
        keyring(target_key, "next")
        check_fixture = generation_guard(
            [source, source_key, target_key, key], "rotation source or keyring"
        )
        original = inspect_file(source, source_key, "source")
        seen_ids = {original["file_id"]}
        modes = ("snapshot", "rewrap", "rekey")
        for trial in range(args.repeats):
            start = trial % len(modes)
            for mode in modes[start:] + modes[:start]:
                with tempfile.TemporaryDirectory(dir=root) as folder:
                    output = Path(folder) / "copy.aflite"
                    rotation = (
                        ["--new-keyring", target_key] if mode != "snapshot" else []
                    )
                    check_fixture()
                    cost = timed(
                        [
                            *lite,
                            *source_credentials,
                            mode,
                            source,
                            "--out",
                            output,
                            *rotation,
                        ]
                    )
                    check_fixture()
                    check_copy = generation_guard([output], "rotated Lite file")
                    file_credentials = (
                        ["--file-keyring", target_key]
                        if rotation
                        else source_credentials
                    )
                    indexed_read = verify_index_reads(output, file_credentials)
                    verify(output, file_credentials)
                    verify_index_configuration(output, file_credentials)
                    verify_destination_key(
                        output, lite, source_key if rotation else target_key
                    )
                    # Snapshot and rewrap preserve the file key. A rekey
                    # must create a fresh identity on every independent run.
                    proof = inspect_file(
                        output, file_credentials[1], "next" if rotation else "source"
                    )
                    if mode == "rekey":
                        if proof["file_id"] in seen_ids:
                            raise ValueError("rekey reused a prior Lite identity")
                        seen_ids.add(proof["file_id"])
                    elif proof["file_id"] != original["file_id"]:
                        raise ValueError(f"{mode} changed the Lite identity")
                    check_copy()
                    check_fixture()
                    samples.append(
                        {
                            "trial": trial + 1,
                            "mode": mode,
                            "output_bytes": output.stat().st_size,
                            "file_id": proof["file_id"],
                            "file_sha256": proof["sha256"],
                            "wrapping_key_id": proof["wrapping_key_id"],
                            **cost,
                            **indexed_read,
                        }
                    )
        summary = {}
        for mode in modes:
            group = [s for s in samples if s["mode"] == mode]
            summary[mode] = operation_costs(
                mode, group, [s["output_bytes"] for s in group], "output_mib_per_second"
            )
        return {
            "rotation_operation_costs": summary,
            "cipher": original["cipher"],
            "source_file_id": original["file_id"],
            "source_sha256": original["sha256"],
            "rows": args.rows,
            "raw_value_bytes_per_row": args.value_bytes,
            "verified_values_per_output": args.rows if args.verify_all else len(probes),
            "source_bytes": source.stat().st_size,
            "default_text_index": not args.without_text_index,
            **source_index_cost,
            "samples": samples,
        }

    modes = (("afb", None), ("afe", args.cipher))
    expected_payload = None
    fixture_files = [source, key]
    if destination_credentials:
        fixture_files.extend([source_key, destination_key])
    check_fixture = generation_guard(fixture_files, "Lite source or keyring")
    for trial in range(args.repeats):
        # Rotate the first export through the modes to balance source cache effects.
        start = trial % len(modes)
        for mode, archive_cipher in modes[start:] + modes[:start]:
            with tempfile.TemporaryDirectory(dir=root) as folder:
                destination = Path(folder)
                archive = destination / f"backup.{mode}"
                restored = destination / "restored.aflite"
                credentials = ["--keyring", str(key)] if mode == "afe" else []
                staging = destination
                if mode == "afe" and args.encrypted_files:
                    staging = destination / "unusable-scratch"
                    staging.touch()
                check_fixture()
                export = timed(
                    [
                        *lite,
                        *source_credentials,
                        "backup",
                        source,
                        "--out",
                        archive,
                        *credentials,
                        *(["--cipher", archive_cipher] if archive_cipher else []),
                    ]
                )
                files = [p for p in destination.glob("backup.*") if p.is_file()]
                check_archive = generation_guard(files, "exported archive")
                archive_bytes = sum(p.stat().st_size for p in files)
                archive_file_bytes = archive.stat().st_size
                restore = timed(
                    [
                        *lite,
                        *destination_credentials,
                        "restore",
                        archive,
                        "--out",
                        restored,
                        "--staging-dir",
                        staging,
                        *credentials,
                        *file_cipher_flags,
                    ]
                )
                check_archive()
                digest = None
                verification = None
                verified = None
                if args.compare_archive_formats and archive_cipher is not None:
                    with tempfile.TemporaryFile(dir=destination) as report:
                        verification = timed(
                            [
                                lite[0],
                                "backup",
                                "verify",
                                "--input",
                                archive,
                                "--max-input-bytes",
                                str(archive_bytes),
                                *credentials,
                            ],
                            stdout=report,
                        )
                        report.seek(0)
                        verified = json.load(report, object_pairs_hook=unique_fields)
                    digest = archive_sha256(archive)
                    if (
                        verified["format"] != "afe"
                        or verified["cipher"] != archive_cipher
                        or verified["envelope_cipher"] != archive_cipher
                        or verified["wrapping_key_id"] != "archive"
                        or verified["size_bytes"] != archive_bytes
                        or verified["sha256"] != digest
                    ):
                        raise ValueError(
                            "verified archive differs from the exported fixture"
                        )
                indexed_read = verify_restored(restored, destination_credentials)
                sample = {
                    "trial": trial + 1,
                    "format": mode,
                    "archive_bytes": archive_bytes,
                    "archive_file_bytes": archive_file_bytes,
                    "restored_file_bytes": restored.stat().st_size,
                    "export": export,
                    "restore": restore,
                    **indexed_read,
                }
                if args.compare_archive_formats:
                    sample["archive_cipher"] = archive_cipher
                    if verification is not None:
                        sample["verify"] = verification
                if args.inspect:
                    with tempfile.TemporaryFile(dir=destination) as report:
                        sample["inspect"] = timed(
                            [
                                str(args.binary.resolve()),
                                "backup",
                                "inspect",
                                "--input",
                                archive,
                                "--staging-dir",
                                staging,
                                *credentials,
                            ],
                            stdout=report,
                        )
                        report.seek(0)
                        inventory = json.load(report, object_pairs_hook=unique_fields)
                    digest = digest or archive_sha256(archive)
                    payload = inspected_payload(
                        inventory,
                        args.rows,
                        mode,
                        archive_file_bytes,
                        digest,
                        shards=1,
                        wrapping_key_id="archive",
                    )
                    if expected_payload is not None and payload != expected_payload:
                        raise ValueError("Lite exports contain different AFB payloads")
                    if verified is not None:
                        # Cross-check the independent frame walk against the
                        # full portable inventory and the same AFB payload.
                        checked_bytes([verified["payload_bytes"]])
                        EnvelopeDependency.read(verified, "afe", required=True)
                        protection = inventory["source"]["archive_protection"]
                        if (
                            verified["payload_bytes"] != payload[0]
                            or verified["stream_id"] != protection["stream_id"]
                        ):
                            raise ValueError(
                                "archive verification differs from inspection"
                            )
                        sample["stream_id"] = protection["stream_id"]
                    expected_payload = payload
                    sample["payload_bytes"], sample["payload_sha256"] = payload
                if digest is not None:
                    sample["archive_sha256"] = digest
                if (
                    mode == "afe"
                    and args.encrypted_files
                    and staging.stat().st_size != 0
                ):
                    raise ValueError("the reserved staging path was modified")
                check_archive()
                check_fixture()
                samples.append(sample)
    samples_by_variant = {}
    for sample in samples:
        variant = sample.get("archive_cipher") or sample["format"]
        samples_by_variant.setdefault(variant, []).append(sample)
    costs = archive_operation_costs(samples_by_variant, args.rows, args.value_bytes)
    if args.compare_archive_formats:
        return {
            "rows": args.rows,
            "raw_value_bytes_per_row": args.value_bytes,
            "encrypted_source_and_destination": args.encrypted_files,
            "verified_values_per_output": args.rows,
            "source_bytes": source.stat().st_size,
            "default_text_index": not args.without_text_index,
            "samples": samples,
            **source_index_cost,
            "archive_operation_costs": costs,
        }
    return {
        "cipher": args.cipher,
        "rows": args.rows,
        "raw_value_bytes_per_row": args.value_bytes,
        "encrypted_source_and_destination": args.encrypted_files,
        "verified_values_per_output": args.rows if args.verify_all else len(probes),
        "samples": samples,
        "default_text_index": not args.without_text_index,
        **source_index_cost,
        "archive_operation_costs": costs,
        "median_encrypted_to_plain_time": {
            op: costs["afe"][op]["seconds"] / plain["seconds"]
            for op, plain in costs["afb"].items()
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    comparison = parser.add_mutually_exclusive_group()
    comparison.add_argument(
        "--restore-baseline",
        type=Path,
        help="Compare a distinct earlier CLI build with --binary on the same encrypted archive",
    )
    parser.add_argument(
        "--work-dir",
        required=True,
        type=Path,
        help="Parent for a private temporary fixture on the target volume",
    )
    comparison.add_argument(
        "--compare-file-encryption",
        action="store_true",
        help="Restore one encrypted archive into plaintext and encrypted Lite files on the target volume",
    )
    comparison.add_argument(
        "--compare-archive-formats",
        action="store_true",
        help="Inspect and compare AFB and AES-256-GCM AFE with the same protected Lite source and destination",
    )
    parser.add_argument(
        "--rotation",
        action="store_true",
        help="Compare encrypted snapshot, wrapping-key rotation and data-key rotation",
    )
    parser.add_argument(
        "--inspect",
        action="store_true",
        help="Also measure offline inspection and verify the full document count",
    )
    parser.add_argument(
        "--encrypted-files",
        action="store_true",
        help="Use independent file keys for the source and restored Lite files",
    )
    parser.add_argument(
        "--verify-all",
        action="store_true",
        help="Check every generated document value in bounded pages outside the timing",
    )
    parser.add_argument(
        "--cipher",
        choices=("aes256-gcm",),
        help="Set the archive, encrypted Lite file, and local key wrapper cipher",
    )
    parser.add_argument(
        "--without-text-index",
        action="store_true",
        help="Disable the default text index for the source fixture",
    )
    parser.add_argument(
        "--index-searches",
        type=int,
        default=0,
        help="Verify this many indexed queries twice after a fresh SDK reopen of each output",
    )
    parser.add_argument(
        "--build-text-index-after-load",
        nargs="?",
        const="deferred",
        choices=("deferred", "inline"),
        help="Time source full-text index creation and drain after loading unindexed documents",
    )
    parser.add_argument(
        "--min-archive-bytes",
        type=int,
        help="Require every restored archive file to reach this size, excluding companions",
    )
    parser.add_argument(
        "--max-peak-rss-bytes",
        type=int,
        help="Check every restore process peak (candidate only for --restore-baseline)",
    )
    parser.add_argument(
        "--max-cold-reopen-rss-bytes",
        type=int,
        help="Check each isolated SDK reader peak with --index-searches",
    )
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--value-bytes", type=int, default=1024)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.compare_archive_formats:
        if args.rotation:
            parser.error("--compare-archive-formats cannot be used with rotation")
        args.cipher = "aes256-gcm"
        args.encrypted_files = True
        args.verify_all = True
        args.inspect = True
    if args.rotation and args.inspect:
        parser.error("--inspect applies to portable archives")
    if args.restore_baseline or args.compare_file_encryption:
        if args.rotation or args.inspect:
            parser.error("restore comparisons do not support rotation or inspection")
        args.encrypted_files = True
        args.verify_all = True
    if min(args.rows, args.value_bytes, args.repeats) < 1:
        parser.error("rows, value bytes and repeats must be positive")
    if args.build_text_index_after_load:
        if args.without_text_index:
            parser.error("text index build timing requires an indexed workload")
        if args.index_searches == 0:
            args.index_searches = min(args.rows, 128)
    if not 0 <= args.index_searches <= args.rows:
        parser.error("--index-searches must be between zero and the row count")
    if args.index_searches and args.without_text_index:
        parser.error("--index-searches requires the text index")
    limits = (
        args.min_archive_bytes,
        args.max_peak_rss_bytes,
        args.max_cold_reopen_rss_bytes,
    )
    if any(limit is not None for limit in limits):
        if args.rotation or any(limit is not None and limit <= 0 for limit in limits):
            parser.error(
                "restore checks require positive byte counts and cannot be used with rotation"
            )
        if args.max_cold_reopen_rss_bytes is not None and not args.index_searches:
            parser.error("--max-cold-reopen-rss-bytes requires --index-searches")
        args.verify_all = True
    artifacts = {"binary_sha256": args.binary}
    if args.restore_baseline:
        artifacts["baseline_binary_sha256"] = args.restore_baseline
    reader_library = None
    if args.index_searches:
        from antfly_embedded._library import find_library

        library = find_library()
        if library is None:
            parser.error("Cannot identify the index reader library")
        reader_library = library.resolve(strict=True)
        artifacts["reader_library_sha256"] = reader_library

    def fingerprints():
        return {name: archive_sha256(path) for name, path in artifacts.items()}

    check_inputs = generation_guard(
        artifacts.values(), "benchmark executable or library"
    )
    before = fingerprints()
    check_inputs()
    if before.get("baseline_binary_sha256") == before["binary_sha256"]:
        parser.error("--restore-baseline and --binary must be distinct CLI builds")
    with tempfile.TemporaryDirectory(dir=args.work_dir) as directory:
        report = benchmark(
            args, Path(directory).resolve(), check_inputs, reader_library
        )
    if fingerprints() != before:
        raise RuntimeError("A benchmark executable or library changed during the run")
    report["payload_generator"] = "base64-mt19937-per-row-1977-v1"
    check_inputs()
    report.update(before)
    checks = restore_checks(report, *limits)
    report.update(checks)
    print(json.dumps(report, indent=2))
    failures = [name for name, check in checks.items() if not check["passed"]]
    if failures:
        raise SystemExit("failed restore checks: " + ", ".join(failures))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--index-worker"]:
        database, rows, searches, *keyring = sys.argv[2:]
        print(
            json.dumps(
                measure_index_reads(
                    database,
                    int(rows),
                    int(searches),
                    *keyring,
                    check_text_segments=True,
                )
            )
        )
    else:
        main()
