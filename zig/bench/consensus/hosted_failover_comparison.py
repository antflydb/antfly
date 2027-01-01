# SPDX-License-Identifier: Apache-2.0
"""Run indexed writes, strong reads and cold recovery on matched server binaries."""

import argparse
import hashlib
import json
import math
import os
import stat
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path
from statistics import median

from voter_resources import APPEND_SYNC_TRACE

HARNESS = Path(__file__).with_name("hosted_catalog_recovery.py").resolve()
PROFILES = (
    "steady",
    "row_lifecycle",
    "contended",
    "catalog_concurrent",
    "metadata_crash",
    "catalog_concurrent_crash",
    "public_voter_crash",
)


METADATA_FAULTS = ("metadata_crash", "catalog_concurrent_crash")
LIFECYCLE_LATENCIES = {
    "inserts": "insert_p99_ms",
    "deletes": "delete_p99_ms",
    "reads_after_insert": "read_after_insert_p99_ms",
    "reads_after_delete": "read_after_delete_p99_ms",
}


def digest(binary):
    with binary.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def catalog_workload(profile):
    # Distinct names keep the conflict on catalog publication, not object identity.
    return (
        (64, 4)
        if profile in ("catalog_concurrent", "catalog_concurrent_crash")
        else (16, 1)
    )


def arguments(binary, engine, profile, pairs=25, payload_bytes=0):
    args = [
        sys.executable,
        "-u",
        str(HARNESS),
        str(binary),
        "--data-binary",
        str(binary),
        "--metadata-backend",
        engine,
        "--data-backend",
        engine,
        "--mixed-rows",
        "16",
        str(pairs),
        "--mixed-resources",
        "--mixed-default-full-text",
        "--mixed-write-admission-limit",
        "32",
    ]
    if profile == "public_voter_crash":
        # The fault driver selects both survivors and manages its own readers.
        if payload_bytes:
            args += ["--crash-payload-bytes", str(payload_bytes)]
        return args + ["--mixed-voter-crash"]
    creates, workers = catalog_workload(profile)
    args += [
        "--mixed-catalog-creates",
        str(creates),
        "--mixed-catalog-concurrency",
        str(workers),
        "--mixed-read-voters",
        "2",
        "--mixed-read-concurrency",
        "8",
    ]
    if profile == "contended":
        args.append("--mixed-contended")
    elif profile == "row_lifecycle":
        args.append("--mixed-row-lifecycle")
    if profile in METADATA_FAULTS:
        args.append("--mixed-metadata-crash")
    return args


def verify_voter_counts(resources, profile):
    # The sampler keeps the original process handles across a crash. A
    # replacement cannot count as a survivor or hide an unintended exit.
    data = 2 if profile == "public_voter_crash" else 3
    metadata = 2 if profile in METADATA_FAULTS else 3
    for role, start, end in (
        ("data", 3, data),
        ("metadata", 3, metadata),
        ("cluster", 6, data + metadata),
    ):
        readings = resources.get(role, {})
        for boundary, expected in (("initial", start), ("final", end)):
            observed = readings.get(boundary, {}).get("live_voters")
            if observed != expected:
                raise ValueError(
                    f"{profile} expected {expected} live {role} voters "
                    f"at {boundary} sample, observed {observed}"
                )


def verify_append_sync(samples, profile):
    for role in ("data", "metadata", "cluster"):
        # A data-voter crash does not drive any catalog mutations.
        minimum = 0 if role == "metadata" and profile == "public_voter_crash" else 1
        if (
            samples[role].get("append_sync_calls", -1) < minimum
            or samples[role].get("append_sync_ns", -1) < minimum
        ):
            raise ValueError(f"Missing native append sync samples for {role}")
    for field in ("append_sync_calls", "append_sync_ns"):
        if (
            samples["cluster"][field]
            != samples["data"][field] + samples["metadata"][field]
        ):
            raise ValueError(f"Inconsistent cluster {field}")


def verify_row_lifecycle(measured, data, operations):
    """Require an acknowledged insert and delete and both read probes per update."""
    if (
        measured.get("row_lifecycle") is not True
        or data.get("verified_deleted_documents") != measured["clients"]
    ):
        raise ValueError("Missing cold verification of deleted documents")

    def valid_ms(value):
        return type(value) in (float, int) and math.isfinite(value) and value >= 0

    for kind in (*LIFECYCLE_LATENCIES, "updates", "strong_reads"):
        sample = measured.get(kind)
        if not isinstance(sample, dict) or sample.get("count") != operations:
            raise ValueError(f"Incomplete lifecycle sample for {kind}")
        if not valid_ms(sample.get("p99_ms")):
            raise ValueError(f"Invalid lifecycle p99 for {kind}")
    if not valid_ms(measured.get("longest_write_ack_gap_ms")):
        raise ValueError("Missing lifecycle write acknowledgement gap")


def verify(rows, engine, profile, pairs=25, payload_bytes=0, *, metadata_pause_ms=0):
    expected_operations = 16 * pairs

    def phase(name):
        (row,) = [item for item in rows if item.get("phase") == name]
        for role in ("data_backend", "metadata_backend"):
            if role in row and row[role] != engine:
                raise ValueError(f"{name} used the wrong {role}")
        return row

    if profile in METADATA_FAULTS:
        measured = phase("metadata_crash")
    elif profile == "public_voter_crash":
        measured = phase(profile)
    else:
        measured = phase("steady")
    # A simultaneous quorum outage is a separate diagnostic, even when
    # every cold receipt and both survivor counts match the crash profile.
    if metadata_pause_ms:
        paused = phase("metadata_survivor_pause")
        if not (
            profile in METADATA_FAULTS
            and metadata_pause_ms > 0
            and paused["requested_ms"] == metadata_pause_ms
            and math.isfinite(paused["elapsed_ms"])
            and paused["elapsed_ms"] >= metadata_pause_ms
            and paused["writer"] == measured["crashed_metadata_voter"]
            and sorted([paused["writer"], *paused["survivors"]]) == [1, 2, 3]
        ):
            raise ValueError("Invalid metadata survivor pause")
    elif any(item.get("phase") == "metadata_survivor_pause" for item in rows):
        raise ValueError("Unexpected metadata survivor pause in a matched trial")
    # A complete cold history alone cannot prove which guarantees the
    # clients requested. Check all profiles against the same contract.
    if (
        measured.get("write_sync_level") != "write"
        or measured.get("read_consistency") != "read_index"
    ):
        raise ValueError(
            f"{profile} requires write acknowledgments and read_index reads"
        )
    if not (
        measured["data_backend"] == measured["metadata_backend"] == engine
        and measured["default_full_text"]
        and measured["full_text_indexes"] == ["full_text_index_v0"]
        and measured["clients"] == 16
        and measured["voter_resources"]["samples"] >= 2
    ):
        raise ValueError("Missing indexed workload or voter observations")
    verify_voter_counts(measured["voter_resources"], profile)
    if profile == "public_voter_crash":
        cold = phase("public_voter_crash_cold_verification")
        acknowledged = measured["acknowledged_write_latency"]["count"]
        visible = measured["unacknowledged_visible"]
        missing = measured["unacknowledged_missing"]
        if not (
            measured.get("crash_payload_bytes", 0) == payload_bytes
            and cold.get("crash_payload_bytes", 0) == payload_bytes
            and measured["write_admission_limit_override"] == 32
            and measured["writes_per_client"] == pairs
            and 0 <= visible <= cold["unacknowledged_present"]
            and 0 <= cold["unacknowledged_absent"] <= missing
            and acknowledged + visible + missing == expected_operations
            and measured["strong_read_latency"]["count"] == expected_operations
            and measured["write_attempts_in_flight_at_crash"] > 0
            and measured["pre_crash_acknowledged"] > 0
            and measured["post_crash_dispatched_and_acknowledged"] > 0
            and cold["cold_voters"] == 2
            and cold["acknowledged_recovered"] == acknowledged
            and acknowledged
            + cold["unacknowledged_present"]
            + cold["unacknowledged_absent"]
            == expected_operations
        ):
            raise ValueError("Incomplete recovery after data voter loss")
        # A dropped connection to the killed voter and a fresh request
        # with no definite outcome on a survivor have different causes.
        # Require the dispatch accounting to agree with the actual cut.
        late = measured["post_crash_dispatched_unacknowledged"]
        early = visible + missing - late
        rejected = measured["in_flight_definite_rejections"]
        overlap = (
            acknowledged
            - measured["pre_crash_acknowledged"]
            - measured["post_crash_dispatched_and_acknowledged"]
        )
        if not (
            0 <= late <= visible + missing
            and overlap >= 0
            and 0 <= rejected <= measured["definite_write_retries"]
            and early + overlap + rejected
            == measured["write_attempts_in_flight_at_crash"]
        ):
            raise ValueError("Inconsistent in-flight write accounting")
        return measured | {
            "unacknowledged_first_seen_cold": cold["unacknowledged_present"] - visible,
            "unacknowledged_absent_cold": cold["unacknowledged_absent"],
        }
    if profile in METADATA_FAULTS and not (
        measured["pre_crash_acknowledged_updates"] > 0
        and measured["post_crash_dispatched_and_acknowledged_updates"] > 0
        and measured["ms_to_first_new_catalog_commit"] >= 0
    ):
        raise ValueError("Metadata fault did not interrupt an active workload")
    creates, workers = catalog_workload(profile)
    unconfirmed = measured["catalog_creates"].get("unconfirmed", 0)
    if profile != "catalog_concurrent_crash" and unconfirmed:
        raise ValueError("Unconfirmed catalog mutation outside concurrent fault")
    if profile == "catalog_concurrent_crash":
        before = measured["pre_crash_catalog_commits"]
        after = measured["post_crash_new_catalog_commits"]
        outstanding = measured["outstanding_catalog_operations"]
        if not (
            before > 0
            and after > 0
            and 0 <= unconfirmed <= outstanding
            and 0 < outstanding < workers
            and before + outstanding + after == creates
        ):
            raise ValueError("Metadata fault missed concurrent catalog work")
    data = phase("cold_majority")
    catalog = phase("cold_metadata_majority")
    if profile == "row_lifecycle":
        verify_row_lifecycle(measured, data, expected_operations)
    elif measured.get("row_lifecycle") or LIFECYCLE_LATENCIES.keys() & measured.keys():
        raise ValueError("Unexpected row lifecycle activity in update workload")
    # Setup creates one additional sequence before the timed workload.
    committed = creates - unconfirmed
    if not (
        measured["pairs_per_client"] == pairs
        and measured["write_admission_limit_override"] == 32
        and measured["read_voters"] == 2
        and measured["read_concurrency_limit"] == 8
        and measured["updates"]["count"]
        == measured["strong_reads"]["count"]
        == expected_operations
        and measured["catalog_creates"]["count"] == committed
        and measured["catalog_creates"]["concurrency"] == workers
        and measured["catalog_creates"]["kind"] == "sequence"
        and measured["catalog_creates"]["committed_during_data"] > 0
        and measured["catalog_creates"]["verified_exact_receipt"]
        and measured["writers_per_key"] == (16 if profile == "contended" else 1)
        and measured["counter_history_verified"] == (profile == "contended")
        and data["recovered_counters"] == (1 if profile == "contended" else 16)
        and data["verified_increments"] == expected_operations
        and data["verified_voters"] == 2
        and catalog["verified_catalog_creates"] == committed + 1
        and catalog.get("unconfirmed_absent_at_cold_read", 0) == unconfirmed
        and catalog["verified_catalog_receipts"] == min(64, committed + 1)
        and catalog["verified_expired_receipts"] == int(committed == 64)
        and catalog["verified_receipt_endpoints"] == 2
    ):
        raise ValueError("Incomplete cold data or catalog verification")
    return measured


def retained_storage(root):
    """Measure logical sizes and allocated regular-file blocks after shutdown."""
    result = {}
    for role, names in (
        ("metadata", ("1", "2", "3")),
        ("data", ("data-100", "data-101", "data-102")),
    ):
        sizes = {}
        allocated = {}
        role_blocks = {}
        for name in names:
            home = root / name / role
            if home.parent.is_symlink() or home.is_symlink() or not home.is_dir():
                raise ValueError(f"Missing voter directory: {home}")
            size = 0
            blocks = {}
            # Fail the trial on an unreadable directory instead of reporting
            # a partial size. Recursive globbing can suppress scan errors.
            pending = list(home.iterdir())
            while pending:
                path = pending.pop()
                info = path.lstat()
                if stat.S_ISDIR(info.st_mode):
                    pending.extend(path.iterdir())
                if not stat.S_ISREG(info.st_mode):
                    continue
                size += info.st_size
                # Snapshots may hard-link existing files. Count each inode
                # once within a voter and once across the whole role.
                blocks[info.st_dev, info.st_ino] = getattr(info, "st_blocks", None)
            if None not in blocks.values():
                allocated[name] = 512 * sum(blocks.values())
            role_blocks.update(blocks)
            if size == 0:
                raise ValueError(f"Empty voter directory: {home}")
            sizes[home.parent.name] = size
        result[role] = {"voters": sizes, "total_bytes": sum(sizes.values())}
        if len(allocated) == len(sizes):
            result[role]["allocated_voter_bytes"] = allocated
            result[role]["allocated_total_bytes"] = 512 * sum(role_blocks.values())
    return result


def trial_metrics(profile, measured, storage):
    """Keep mixed operations and acknowledged writes in distinct units."""
    samples = measured["voter_resources"]
    resources = samples["cluster"]
    metrics = {
        "sampled_cpu_s": resources["sampled_cpu_s"],
        "sampled_peak_rss_bytes": resources["sampled_peak_rss_bytes"],
        "retained_logical_bytes": sum(role["total_bytes"] for role in storage.values()),
    }
    # Host busy includes clients, voters and other activity on a shared
    # machine. Keep it distinct from the per-process CPU time deltas.
    if "host_busy_percent" in samples:
        metrics["host_busy_percent"] = samples["host_busy_percent"]
    for role in ("metadata", "data"):
        if role in samples:
            for field in (
                "sampled_cpu_s",
                "sampled_peak_rss_bytes",
                "sampled_peak_threads",
                "append_sync_calls",
                "append_sync_ns",
            ):
                if field in samples[role]:
                    metrics[f"{role}_{field}"] = samples[role][field]
    # Thread and RSS peaks need not coincide. Use simultaneous cluster
    # samples rather than summing independent data and metadata maxima.
    for key in (
        "sampled_peak_threads",
        "threads_at_peak_rss",
        "sampled_disk_read_bytes",
        "sampled_disk_write_bytes",
        "append_sync_calls",
        "append_sync_ns",
    ):
        if key in resources:
            metrics[key] = resources[key]
    if all("allocated_total_bytes" in role for role in storage.values()):
        metrics["retained_allocated_bytes"] = sum(
            role["allocated_total_bytes"] for role in storage.values()
        )
    # A completion from a pre-fault dispatch can end a quiet period without
    # establishing that the cluster has admitted fresh work.
    streams = (
        (("write", measured),)
        if profile == "public_voter_crash"
        else (("update", measured["updates"]), ("catalog", measured["catalog_creates"]))
    )
    for name, stream in streams:
        if (gap := stream.get("longest_ack_gap_ms")) is not None:
            metrics[f"longest_{name}_ack_gap_ms"] = gap
    if profile == "public_voter_crash":
        metrics.update(
            acknowledged_writes_per_s=measured["acknowledged_writes_per_s"],
            acknowledged_write_p99_ms=measured["acknowledged_write_latency"]["p99_ms"],
            strong_read_p99_ms=measured["strong_read_latency"]["p99_ms"],
            ms_to_first_new_write_ack=measured["ms_to_first_new_write_ack"],
            unacknowledged_visible=measured["unacknowledged_visible"],
            unacknowledged_missing=measured["unacknowledged_missing"],
            post_crash_dispatched_unacknowledged=measured[
                "post_crash_dispatched_unacknowledged"
            ],
            unacknowledged_first_seen_cold=measured["unacknowledged_first_seen_cold"],
            unacknowledged_absent_cold=measured["unacknowledged_absent_cold"],
        )
    else:
        metrics.update(
            data_operations_per_s=measured["operations_per_s"],
            update_p99_ms=measured["updates"]["p99_ms"],
            strong_read_p99_ms=measured["strong_reads"]["p99_ms"],
            catalog_creates_per_s=measured["catalog_creates"]["operations_per_s"],
            catalog_create_p99_ms=measured["catalog_creates"]["p99_ms"],
        )
        if profile == "row_lifecycle":
            metrics["longest_write_ack_gap_ms"] = measured["longest_write_ack_gap_ms"]
            for kind, name in LIFECYCLE_LATENCIES.items():
                metrics[name] = measured[kind]["p99_ms"]
        if profile in METADATA_FAULTS:
            metrics.update(
                ms_to_first_new_update_ack=measured["ms_to_first_new_update_ack"],
                ms_to_first_new_catalog_commit=measured[
                    "ms_to_first_new_catalog_commit"
                ],
            )
        if profile == "catalog_concurrent_crash":
            metrics["unconfirmed_catalog_creates"] = measured["catalog_creates"][
                "unconfirmed"
            ]
    return metrics


def trial_medians(samples):
    """Median of trial statistics, including trial p99s, never pooled samples."""
    common = set.intersection(*(set(sample) for sample in samples))
    return {key: median(sample[key] for sample in samples) for key in sorted(common)}


def catalog_totals(samples):
    """Keep infrequent admission failures visible even when the median is zero."""
    reasons = Counter()
    affected = []
    counts = Counter()
    for label, row in samples:
        retries = row["admission_retry_reasons"]
        if sum(retries.values()) != row["admission_retries"]:
            raise ValueError(f"{label} has inconsistent catalog admission accounting")
        reasons.update(retries)
        if row["admission_retries"] or row["dispatch_retries"]:
            affected.append(label)
        for key in (
            "count",
            "unconfirmed",
            "admission_retries",
            "dispatch_retries",
            "recovered_commit_receipts",
        ):
            counts[key] += row[key]
    return {
        **counts,
        "admission_retry_reasons": dict(sorted(reasons.items())),
        "trials_with_retries": affected,
    }


class TrialSummary:
    """Apply identical checks and aggregates to live and archived observations."""

    def __init__(self):
        self.metrics = {}
        self.catalogs = {}

    def add(
        self, label, profile, engine, rows, storage, pairs, payload=0, *, trace=False
    ):
        measured = verify(rows, engine, profile, pairs, payload)
        if trace:
            verify_append_sync(measured["voter_resources"], profile)
        self.metrics.setdefault(profile, {}).setdefault(engine, []).append(
            trial_metrics(profile, measured, storage)
        )
        if profile != "public_voter_crash":
            self.catalogs.setdefault(profile, {}).setdefault(engine, []).append(
                (label, measured["catalog_creates"])
            )

    def report(self):
        return {
            "trial_medians": {
                profile: {
                    engine: trial_medians(rows) for engine, rows in engines.items()
                }
                for profile, engines in self.metrics.items()
            },
            "catalog_totals": {
                profile: {
                    engine: catalog_totals(rows) for engine, rows in engines.items()
                }
                for profile, engines in self.catalogs.items()
            },
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "output", type=Path, help="New directory for trial logs and report"
    )
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument(
        "--trace-append-sync",
        action="store_true",
        help="Run a separate diagnostic comparison measuring native LSM append file syncs",
    )
    parser.add_argument("--profile", choices=PROFILES, help="Run one matched profile")
    parser.add_argument("--pairs-per-client", type=int, default=25)
    parser.add_argument(
        "--crash-payload-bytes",
        type=int,
        default=0,
        help="Extra bytes per document in the public_voter_crash profile",
    )
    parser.add_argument(
        "--cooldown-seconds",
        type=int,
        default=0,
        help="Wait before each cluster starts to let local client ports recycle",
    )
    options = parser.parse_args()
    if options.crash_payload_bytes < 0 or (
        options.crash_payload_bytes and options.profile != "public_voter_crash"
    ):
        parser.error(
            "--crash-payload-bytes requires --profile public_voter_crash and a nonnegative size"
        )
    if options.cooldown_seconds < 0:
        parser.error("Expected a nonnegative cooldown")
    if options.pairs_per_client < 1:
        parser.error("Expected at least one write/read pair per client")
    profiles = (options.profile,) if options.profile else PROFILES
    binary = options.binary.resolve(strict=True)
    if binary.name != "antfly" or options.rounds < 1:
        parser.error("Expected the combined antfly binary and at least one round")
    expected = digest(binary)
    # Never silently instrument a baseline comparison through the caller's
    # environment. Trace output itself adds log traffic to the workload.
    env = {**os.environ, APPEND_SYNC_TRACE: "1" if options.trace_append_sync else "0"}
    output = options.output.resolve()
    output.mkdir(parents=True)
    trials = []
    summary = TrialSummary()
    for repeat in range(options.rounds):
        engines = ("raft", "quepaxa") if repeat % 2 == 0 else ("quepaxa", "raft")
        for profile in profiles:
            for engine in engines:
                label = f"{repeat + 1}-{profile}-{engine}"
                print(label, flush=True)
                if options.cooldown_seconds:
                    time.sleep(options.cooldown_seconds)
                if digest(binary) != expected:
                    raise ValueError("Server executable changed between trials")
                log = output / f"{label}.log"
                command = arguments(
                    binary,
                    engine,
                    profile,
                    options.pairs_per_client,
                    options.crash_payload_bytes,
                )
                with (
                    tempfile.TemporaryDirectory(dir=output) as root,
                    log.open("w") as stream,
                ):
                    subprocess.run(
                        command + ["--root", root],
                        env=env,
                        check=True,
                        stdout=stream,
                        stderr=subprocess.STDOUT,
                    )
                    storage = retained_storage(Path(root))
                if digest(binary) != expected:
                    raise ValueError("Server executable changed during trial")
                rows = [
                    json.loads(line)
                    for line in log.read_text().splitlines()
                    if line.startswith("{")
                ]
                summary.add(
                    label,
                    profile,
                    engine,
                    rows,
                    storage,
                    options.pairs_per_client,
                    options.crash_payload_bytes,
                    trace=options.trace_append_sync,
                )
                trials.append(
                    {
                        "label": label,
                        "cooldown_seconds": options.cooldown_seconds,
                        "command": command,
                        "observations": rows,
                        "retained_storage": storage,
                    }
                )
    # Publish a comparison only when every pair passed cold verification.
    (output / "comparison.json").write_text(
        json.dumps(
            {
                "binary_sha256": expected,
                "trace_append_sync": options.trace_append_sync,
                **summary.report(),
                "trials": trials,
            },
            indent=2,
        )
        + "\n"
    )


if __name__ == "__main__":
    main()
