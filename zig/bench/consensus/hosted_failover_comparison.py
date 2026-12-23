# SPDX-License-Identifier: Apache-2.0
"""Run indexed writes, strong reads and cold recovery on matched server binaries."""

import argparse
import hashlib
import json
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HARNESS = Path(__file__).with_name("hosted_catalog_recovery.py").resolve()
PROFILES = (
    "steady",
    "contended",
    "catalog_concurrent",
    "metadata_crash",
    "public_voter_crash",
)


def digest(binary):
    with binary.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def catalog_workload(profile):
    # Distinct names keep the conflict on catalog publication, not object identity.
    return (64, 4) if profile == "catalog_concurrent" else (16, 1)


def arguments(binary, engine, profile, pairs=25):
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
    if profile == "metadata_crash":
        args.append("--mixed-metadata-crash")
    return args


def verify(rows, engine, profile, pairs=25):
    expected_operations = 16 * pairs

    def phase(name):
        (row,) = [item for item in rows if item.get("phase") == name]
        for role in ("data_backend", "metadata_backend"):
            if role in row and row[role] != engine:
                raise ValueError(f"{name} used the wrong {role}")
        return row

    measured = phase(
        "steady" if profile in ("contended", "catalog_concurrent") else profile
    )
    if not (
        measured["data_backend"] == measured["metadata_backend"] == engine
        and measured["default_full_text"]
        and measured["full_text_indexes"] == ["full_text_index_v0"]
        and measured["clients"] == 16
        and measured["voter_resources"]["samples"] >= 2
    ):
        raise ValueError("Missing indexed workload or voter observations")
    if profile == "public_voter_crash":
        cold = phase("public_voter_crash_cold_verification")
        acknowledged = measured["acknowledged_write_latency"]["count"]
        if not (
            measured["writes_per_client"] == pairs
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
        return
    if profile == "metadata_crash" and not (
        measured["pre_crash_acknowledged_updates"] > 0
        and measured["post_crash_dispatched_and_acknowledged_updates"] > 0
        and measured["ms_to_first_new_catalog_commit"] >= 0
    ):
        raise ValueError("Metadata fault did not interrupt an active workload")
    data = phase("cold_majority")
    catalog = phase("cold_metadata_majority")
    creates, workers = catalog_workload(profile)
    # Setup creates one additional sequence before the timed workload.
    if not (
        measured["pairs_per_client"] == pairs
        and measured["write_admission_limit_override"] == 32
        and measured["read_voters"] == 2
        and measured["read_concurrency_limit"] == 8
        and measured["updates"]["count"]
        == measured["strong_reads"]["count"]
        == expected_operations
        and measured["catalog_creates"]["count"] == creates
        and measured["catalog_creates"]["concurrency"] == workers
        and measured["catalog_creates"]["kind"] == "sequence"
        and measured["catalog_creates"]["committed_during_data"] > 0
        and measured["catalog_creates"]["verified_exact_receipt"]
        and measured["writers_per_key"] == (16 if profile == "contended" else 1)
        and measured["counter_history_verified"] == (profile == "contended")
        and data["recovered_counters"] == (1 if profile == "contended" else 16)
        and data["verified_increments"] == expected_operations
        and data["verified_voters"] == 2
        and catalog["verified_catalog_creates"] == creates + 1
        and catalog["verified_catalog_receipts"] == min(64, creates + 1)
        and catalog["verified_expired_receipts"] == int(creates == 64)
        and catalog["verified_receipt_endpoints"] == 2
    ):
        raise ValueError("Incomplete cold data or catalog verification")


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "output", type=Path, help="New directory for trial logs and report"
    )
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--profile", choices=PROFILES, help="Run one matched profile")
    parser.add_argument("--pairs-per-client", type=int, default=25)
    parser.add_argument(
        "--cooldown-seconds",
        type=int,
        default=0,
        help="Wait before each cluster starts to let local client ports recycle",
    )
    options = parser.parse_args()
    if options.cooldown_seconds < 0:
        parser.error("Expected a nonnegative cooldown")
    if options.pairs_per_client < 1:
        parser.error("Expected at least one write/read pair per client")
    profiles = (options.profile,) if options.profile else PROFILES
    binary = options.binary.resolve(strict=True)
    if binary.name != "antfly" or options.rounds < 1:
        parser.error("Expected the combined antfly binary and at least one round")
    expected = digest(binary)
    output = options.output.resolve()
    output.mkdir(parents=True)
    trials = []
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
                command = arguments(binary, engine, profile, options.pairs_per_client)
                with (
                    tempfile.TemporaryDirectory(dir=output) as root,
                    log.open("w") as stream,
                ):
                    subprocess.run(
                        command + ["--root", root],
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
                verify(rows, engine, profile, options.pairs_per_client)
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
        json.dumps({"binary_sha256": expected, "trials": trials}, indent=2) + "\n"
    )


if __name__ == "__main__":
    main()
