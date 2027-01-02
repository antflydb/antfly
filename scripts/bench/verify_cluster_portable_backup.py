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

"""Recheck one pinned cluster_portable_backup.py report without launching services.

Supply the exact trial options and two independently recorded digests. RSS
limits here apply to sampled simultaneous totals, which can miss short spikes.
"""

import argparse
import base64
import hashlib
import json
import math
import random
import re
import statistics
import sys
from pathlib import Path

from lite_backup_encryption import archive_operation_costs

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from recovery.authority import PinnedInventory  # noqa: E402
from recovery.evidence import canonical_json_sha256  # noqa: E402
from recovery.generations import current_generations  # noqa: E402
from recovery.key_dependency import valid_nonempty_pin  # noqa: E402


def _expect(row, **fields):
    # Deep comparison keeps booleans, floats and integer counts distinct.
    for key, value in fields.items():
        if key not in row or canonical_json_sha256(row[key]) != canonical_json_sha256(
            value
        ):
            raise ValueError(f"missing or inconsistent {key}")


def _count(row, key, minimum=0):
    value = row.get(key)
    if type(value) is not int or value < minimum:
        raise ValueError(f"invalid {key}")
    return value


def _seconds(row, key="seconds"):
    value = row.get(key)
    if (
        type(value) not in (int, float)
        or not math.isfinite(value)
        or value < 0
        or (key != "cpu_seconds" and value == 0)
    ):
        raise ValueError(f"invalid {key}")
    return value


def _fixture_digest(rows, size):
    # Use only caller-supplied dimensions. Regenerate in shard order using
    # one row of working memory, without loading the cluster test harness.
    digest = hashlib.sha256()
    for shard, prefix in enumerate("08z"):
        rng = random.Random(1)
        for index in range(rows):
            value = rng.randbytes(size)
            if index % 3 != shard:
                continue
            key = f"{prefix}:row-{index:08x}"
            doc = {"value": base64.b64encode(value).decode()}
            if index < 3:
                doc["protection_canary"] = hashlib.sha256(
                    f"restore benchmark canary {key}".encode()
                ).hexdigest()
            encoded = json.dumps([key, doc], sort_keys=True, separators=(",", ":"))
            digest.update(encoded.encode() + b"\n")
    return digest.hexdigest()


def _rss(row, *, cold=False, limit=None):
    samples = _count(row, "server_rss_samples", 2)
    if cold and _count(row, "server_rss_full_samples", 1) >= samples:
        raise ValueError("invalid cold roster sample counts")
    roster = row["server_rss_by_process"]
    names = {"metadata-1", "metadata-2", "metadata-3", "data-4", "data-5", "data-6"}
    if roster.keys() != names:
        raise ValueError("incomplete server RSS roster")
    peak = _count(row, "server_rss_sampled_peak_bytes", 1)
    start = simultaneous = 0
    for name, process in roster.items():
        absent = cold and name.startswith("data-")
        before = _count(process, "start_bytes", 0 if absent else 1)
        during = _count(process, "at_server_peak_bytes", 0 if absent else 1)
        individual = _count(process, "sampled_peak_bytes", 1)
        if (
            (absent and before)
            or not max(before, during) <= individual <= peak
            or any(value % 1024 for value in (before, during, individual))
        ):
            raise ValueError(f"inconsistent server RSS for {name}")
        start += before
        simultaneous += during
    if start > peak or simultaneous != peak:
        raise ValueError("inconsistent simultaneous RSS peak")
    _expect(row, server_rss_start_bytes=start)
    if limit is not None and peak > limit:
        raise ValueError(
            "sampled cold server RSS exceeded limit"
            if cold
            else "sampled restore server RSS exceeded limit"
        )
    return peak


def _cost(cost):
    _seconds(cost)
    _seconds(cost, "cpu_seconds")
    _count(cost, "peak_rss_bytes", 1)


def _stores(row, protected, *, source=False):
    total, counts = (
        ("source_verified_directory_stores", "source_verified_store_counts")
        if source
        else (
            "verified_directory_stores_after_restart",
            "verified_store_counts_after_restart",
        )
    )
    if protected:
        _expect(
            row, **{total: 42, counts: {"consensus_wal": 9, "other_directories": 33}}
        )
    elif total in row or counts in row:
        raise ValueError("unexpected protected store evidence")


def _source(report, args):
    sizes = [len(range(i, args.rows, 3)) for i in range(3)]
    _expect(report, rows_per_shard=sorted(sizes))
    seed = report["source_seed"]
    limit = max(1, min(16, (256 * 1024) // args.value_bytes))
    _expect(seed, max_rows_per_batch=limit)
    if (
        "pending_batch" in seed
        or seed.get("identified_batches", False) is not args.identified_seed
    ):
        raise ValueError("incomplete or unexpected source seed")
    _seconds(seed)
    for shard, size in zip(seed["shards"], sizes, strict=True):
        batches = (size + limit - 1) // limit
        _expect(shard, rows=size, batches=batches)
        elapsed = _seconds(shard)
        latency = shard["batch_completion_seconds"]
        if (
            not _seconds(latency, "median")
            <= _seconds(latency, "p95")
            <= _seconds(latency, "max")
            <= elapsed
        ):
            raise ValueError("invalid seed latency")
        uncertain = _count(shard, "verified_uncertain_batches")
        if uncertain > batches or (args.identified_seed and uncertain):
            raise ValueError("invalid uncertain batch count")
        if args.identified_seed:
            _count(shard, "identified_batch_retries")
        elif "identified_batch_retries" in shard:
            raise ValueError("unexpected identified seed retries")
    _seconds(report["source_verification"])
    _expect(report["source_verification"], verified_replica_rows=args.rows * 3)
    _stores(report, args.protect_replicas, source=True)
    _cost(report["snapshot"])
    _rss(report["snapshot"])
    _expect(report, fixture_sha256=_fixture_digest(args.rows, args.value_bytes))


def _trial(row, args, mode, trial, sequence):
    _expect(row, trial=trial, sequence=sequence, verified_replica_rows=args.rows * 3)
    _stores(row, args.protect_replicas or args.protect_restore_replicas)
    for operation in ("export", "inspect", "restore"):
        _cost(row[operation])
    _rss(row["restore"], limit=args.max_restore_server_rss_bytes)
    retries = (
        _count(row["restore"], "admission_retries", 1)
        if "admission_retries" in row["restore"]
        else 0
    )
    if retries > (2 if args.backend == "quepaxa" else 0) or (
        args.exercise_restore_owner_handoff and not retries
    ):
        raise ValueError("inconsistent restore admission retries")
    job = row["restore_job"]
    _expect(
        job,
        phase="succeeded",
        cancel_requested=False,
        published_table_count=1,
        completed_table_count=1,
        durability_pending_table_count=0,
    )
    _count(job, "created_at_ms")
    if not re.fullmatch(r"[1-9][0-9]{0,18}", job["job_id"]) or not valid_nonempty_pin(
        job["table_manifest_sha256"]
    ):
        raise ValueError("invalid completed restore identity")
    _seconds(row, "cold_recovery_seconds")
    _rss(
        row["cold_recovery_server_rss"], cold=True, limit=args.max_cold_server_rss_bytes
    )
    archive = row["archive_sha256"]
    size = _count(row, "archive_bytes", 1)
    if not valid_nonempty_pin(archive):
        raise ValueError("invalid archive digest")
    if mode == "afb":
        if row.keys() & {"archive_cipher", "envelope_cipher", "stream_id"}:
            raise ValueError("unexpected AFB protection")
        _expect(row, bundle_sha256=archive, bundle_bytes=size)
    else:
        _expect(row, archive_cipher="aes256-gcm", envelope_cipher="aes256-gcm")
        if (
            not re.fullmatch("[0-9a-f]{32}", row["stream_id"])
            or archive == row["bundle_sha256"]
            or size <= _count(row, "bundle_bytes", 1)
        ):
            raise ValueError("invalid AFE envelope")


def _review(report, args):
    if "incomplete_sample" in report:
        raise ValueError("interrupted cluster benchmark")
    protected = args.protect_replicas or args.protect_restore_replicas
    quepaxa = args.backend == "quepaxa"
    _expect(
        report,
        status="completed",
        failed_samples=[],
        binary_sha256=args.binary_sha256,
        backend=args.backend,
        rows=args.rows,
        raw_value_bytes_per_row=args.value_bytes,
        raw_value_bytes=args.rows * args.value_bytes,
        trials=args.trials,
        first_archive=args.first_archive,
        shards=3,
        replicas_per_shard=3,
        server_rss_poll_interval_seconds=0.25,
        backup_deadline_seconds=args.backup_deadline_seconds,
        restore_wait_seconds=args.restore_wait_seconds,
        protected_replicas=args.protect_replicas,
        protected_restore_replicas=protected,
        protected_quepaxa_replicas=quepaxa and args.protect_replicas,
        protected_quepaxa_restore_replicas=quepaxa and protected,
        scratchless_plaintext=args.scratchless_plaintext,
        exercise_restore_owner_handoff=args.exercise_restore_owner_handoff,
    )
    samples = report["samples"]
    if samples.keys() != {"afb", "afe"} or any(
        type(rows) is not list or len(rows) != args.trials for rows in samples.values()
    ):
        raise ValueError("incomplete paired cluster trials")
    _source(report, args)
    baseline = samples["afb"][0]
    streams, ciphertexts = set(), set()
    cold = {}
    for mode, rows in samples.items():
        for trial, row in enumerate(rows, 1):
            first = (args.first_archive == mode) == (trial % 2 == 1)
            _trial(row, args, mode, trial, 2 * trial - int(first))
            _expect(
                row,
                bundle_bytes=baseline["bundle_bytes"],
                bundle_sha256=baseline["bundle_sha256"],
            )
            _expect(
                row["restore_job"],
                table_manifest_sha256=baseline["restore_job"]["table_manifest_sha256"],
            )
            if mode == "afe":
                streams.add(row["stream_id"])
                ciphertexts.add(row["archive_sha256"])
        cold[mode] = {
            "seconds": statistics.median(row["cold_recovery_seconds"] for row in rows),
            "server_rss_sampled_peak_bytes": max(
                row["cold_recovery_server_rss"]["server_rss_sampled_peak_bytes"]
                for row in rows
            ),
        }
    if len(streams) != args.trials or len(ciphertexts) != args.trials:
        raise ValueError("repeated AFE export")
    costs = archive_operation_costs(samples, args.rows, args.value_bytes)
    _expect(report, archive_operation_costs=costs)
    return {
        "status": "consistent",
        "backend": args.backend,
        "binary_sha256": args.binary_sha256,
        "report_sha256": args.report_sha256,
        "fixture_sha256": report["fixture_sha256"],
        "pairs": args.trials,
        "verified_replica_rows_per_sample": args.rows * 3,
        "archive_operation_costs": costs,
        "cold_recovery": cold,
    }


def verify(args):
    if (
        not valid_nonempty_pin(args.binary_sha256)
        or args.rows < 3
        or min(args.value_bytes, args.trials, args.restore_wait_seconds) <= 0
    ):
        raise ValueError("invalid candidate or workload")
    if args.backend != "quepaxa" and (
        args.exercise_restore_owner_handoff or args.identified_seed
    ):
        raise ValueError("only QuePaxa supports owner handoff and identified seeding")
    if (
        args.backup_deadline_seconds is not None
        and not 1 <= args.backup_deadline_seconds <= 1800
    ):
        raise ValueError("invalid backup deadline")
    for limit in (args.max_restore_server_rss_bytes, args.max_cold_server_rss_bytes):
        if limit is not None and limit <= 0:
            raise ValueError("RSS limits must be positive")
    source = PinnedInventory.load(args.report)
    if source.sha256 != args.report_sha256:
        raise ValueError("cluster report differs from approved digest")
    try:
        # Reject nonfinite JSON numbers even in additional diagnostic fields.
        canonical_json_sha256(source.document)
        result = _review(source.document, args)
    except (TypeError, AttributeError, KeyError, OverflowError, IndexError) as exc:
        raise ValueError("malformed cluster measurement") from exc
    if not current_generations(source.pins):
        raise ValueError("cluster report changed during verification")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--report-sha256", required=True)
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument("--backend", choices=("raft", "quepaxa"), required=True)
    for name in ("rows", "value-bytes", "trials"):
        parser.add_argument(f"--{name}", type=int, required=True)
    parser.add_argument("--first-archive", choices=("afb", "afe"), default="afb")
    parser.add_argument("--backup-deadline-seconds", type=int)
    parser.add_argument("--restore-wait-seconds", type=int, default=300)
    parser.add_argument("--protect-replicas", action="store_true")
    parser.add_argument("--protect-restore-replicas", action="store_true")
    parser.add_argument("--scratchless-plaintext", action="store_true")
    parser.add_argument("--exercise-restore-owner-handoff", action="store_true")
    parser.add_argument("--identified-seed", action="store_true")
    parser.add_argument("--max-restore-server-rss-bytes", type=int)
    parser.add_argument("--max-cold-server-rss-bytes", type=int)
    try:
        result = verify(parser.parse_args())
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
