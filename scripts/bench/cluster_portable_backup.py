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

"""Measure paired plaintext and AFE exports and restores of one clustered snapshot."""

import argparse
import base64
import hashlib
import json
import math
import os
import random
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stdout
from pathlib import Path
from threading import Event

import pytest

from lite_backup_encryption import (
    archive_operation_costs,
    archive_sha256,
    checked_bytes,
    generation_guard,
    inspected_payload,
    measure,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "zig/e2e/antfly"))

import requests  # noqa: E402
from conftest import _isolate_owner_workspace  # noqa: E402
from encryption_qualification import VoterAdapter  # noqa: E402
from helpers import wait_until  # noqa: E402
from recovery.evidence import unique_fields  # noqa: E402
from recovery.key_dependency import validate_wal_owner  # noqa: E402
from recovery.quepaxa import parse_consensus_owner  # noqa: E402
from test_auth import AUTH_BOOTSTRAP_PASSWORD  # noqa: E402
from test_backup_restore import (  # noqa: E402
    BACKUP_CONNECTION,
    ThreeByThreeBackupCluster,
    _assert_group_local_rows,
    _assert_owner_device,
    _assert_table_protection,
    _assert_workspace_paths,
    _create_cluster_table_when_admitted,
    _is_metadata_not_leader_response,
    _owner_paths,
    _seed_cluster_docs_when_writable,
)
from test_encrypted_volume_recovery import keyring  # noqa: E402


BACKUP_ID = "paired"
RESTORE_KEY = "paired-restore"
ARCHIVE_KEY_ID = "wrapping"
OWNER_REJECTION = b'API error 503: {"error":"metadata worker unavailable"}'
SERVER_RSS_INTERVAL_SECONDS = 0.25
VERIFY_BATCH_BYTES = 4 * 1024 * 1024


@contextmanager
def running_cluster(args, root, *, protect_replicas):
    # Keep each keyring and all temporary files on the supplied device.
    # A protected Raft voter checks the mount itself as its owner workspace.
    workspace = args.work_dir if protect_replicas else root
    if protect_replicas and args.backend == "raft" and not workspace.is_mount():
        raise ValueError("protected Raft requires the mounted volume as --work-dir")
    options = (
        VoterAdapter(args.backend).protected_options()
        if protect_replicas
        else {"backend": args.backend}
    )
    with pytest.MonkeyPatch.context() as patch:
        _isolate_owner_workspace(patch, workspace)
        # Protected cluster roots hold keyrings outside the trial directory.
        # Keep cleanup enabled even if cluster construction fails.
        for setting in (
            "ANTFLY_E2E_PRESERVE_ROOT",
            "ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE",
            "ANTFLY_RAFT_CHECKPOINT_ENTRIES",
            "ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE",
            "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE",
        ):
            patch.delenv(setting, raising=False)
        cluster = ThreeByThreeBackupCluster(
            str(args.binary), root_parent=workspace, **options
        )
        try:
            if cluster.backend != args.backend or cluster.data_backend != args.backend:
                raise ValueError("cluster changed replication backend")
            if protect_replicas:
                if workspace.is_mount():
                    _assert_owner_device(workspace, cluster)
                else:
                    # QuePaxa also supports a private subdirectory of a volume.
                    _assert_workspace_paths(workspace, *_owner_paths(cluster))
            yield cluster
        except BaseException as exc:
            exc.add_note(cluster.debug_logs())
            raise
        finally:
            cluster.stop()


def verified_store_counts(stores, groups, voters, *, backend):
    """Count authenticated owners without exporting any key or store material."""
    if backend not in ("raft", "quepaxa"):
        raise ValueError("unsupported voter backend")
    if (
        len(groups) != 3
        or len(voters) != 3
        or len(set(groups)) != 3
        or len(set(voters)) != 3
    ):
        raise ValueError("expected three protected shards and three voters")
    expected = {(group, voter) for group in groups for voter in voters}
    remaining = expected.copy()
    roots = {}
    applications = {}
    catalog = None
    for owner in stores:
        if owner.startswith("quepaxa-wal/"):
            incarnation, application, group, epoch, voter, _ = parse_consensus_owner(
                owner
            )
            if catalog is None:
                catalog = incarnation
            if (
                backend != "quepaxa"
                or catalog != incarnation
                or applications.setdefault(group, application) != application
                or epoch != 1
            ):
                raise ValueError("unexpected or duplicate consensus WAL owner")
        elif owner.startswith("antfly/data-raft/wal/"):
            match = validate_wal_owner(owner)
            if backend != "raft" or match is None:
                raise ValueError("unexpected or duplicate consensus WAL owner")
            root, group, voter = match[1], int(match[2]), int(match[3])
            if roots.setdefault(voter, root) != root:
                raise ValueError("changed Raft voter root")
        else:
            continue
        if (group, voter) not in remaining:
            raise ValueError("unexpected or duplicate consensus WAL owner")
        remaining.remove((group, voter))
    if remaining:
        raise ValueError("missing consensus WAL owner")
    if len(set(roots.values())) != len(roots):
        raise ValueError("reused Raft voter root")
    # One session store and one root projection per voter. Each shard replica
    # adds a group projection, a primary, a change journal and a consensus WAL.
    if len(stores) != 2 * len(voters) + 4 * len(expected):
        raise ValueError("incomplete protected directory inventory")
    if len(set(stores.values())) != len(stores):
        raise ValueError("duplicate protected directory store ID")
    return {
        "consensus_wal": len(expected),
        "other_directories": len(stores) - len(expected),
    }


def audit_stopped_voters(cluster, groups, markers):
    stores = _assert_table_protection(cluster, groups, markers)
    counts = verified_store_counts(
        stores, groups, cluster.data_node_ids, backend=cluster.backend
    )
    return stores, counts


def coordinator_url(cluster, *, restore=False, non_owner=False):
    if not restore:
        if cluster.backend == "quepaxa":
            return cluster.data_urls[0]
        leader = cluster.metadata_stable_leader_id(timeout_s=60)
        assert leader is not None, "No stable metadata leader"
        return cluster.metadata_admin_urls[leader - 1]

    # Discover the current restore owner before submitting the mutation.
    # A Raft leader can still be warming up its public catalog.
    def restore_endpoint():
        for public, admin in zip(
            cluster.metadata_public_urls, cluster.metadata_admin_urls, strict=True
        ):
            try:
                response = requests.get(
                    f"{public}/restore/jobs", timeout=2, allow_redirects=False
                )
            except (requests.ConnectionError, requests.Timeout):
                continue
            if response.status_code == 503:
                if non_owner and _is_metadata_not_leader_response(response):
                    return admin
                continue
            response.raise_for_status()
            if response.status_code != 200:
                raise ValueError("unexpected restore owner response")
            if not non_owner and not _is_metadata_not_leader_response(response):
                return admin
        return None

    url = wait_until(restore_endpoint, timeout_s=60)
    assert url, (
        f"No {cluster.backend} restore endpoint available (non_owner={non_owner})"
    )
    return url


def measure_cli(binary, *args, stdout=subprocess.DEVNULL, stderr=None, attempts=None):
    env = {
        **os.environ,
        "ANTFLY_USERNAME": "admin",
        "ANTFLY_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
    }
    env.pop("ANTFLY_TOKEN", None)
    return measure(
        [binary, "--no-agent", "--output", "json", *map(str, args)],
        env=env,
        stdout=stdout,
        stderr=stderr,
        attempts=attempts,
    )


def fixture_key(index):
    return f"{'08z'[index % 3]}:row-{index:08x}"


class Fixture:
    """Reproduce the original interleaved random stream without retaining it."""

    def __init__(self, rows, value_bytes):
        self.rows = rows
        self.value_bytes = value_bytes
        self.seed_batch_rows = max(1, min(16, (256 * 1024) // value_bytes))
        self.canaries = {
            key: hashlib.sha256(f"restore benchmark canary {key}".encode()).hexdigest()
            for key in map(fixture_key, range(3))
        }

    def shards(self, ranges):
        # Each prefix must stay within one range. Iterate in key order so
        # hashing each committed batch produces the original fixture digest.
        for shard in range(3):
            indexes = range(shard, self.rows, 3)
            first, last = fixture_key(indexes[0]), fixture_key(indexes[-1])
            (group,) = (
                item["group_id"]
                for item in ranges
                if item["start_key"] <= first
                and (item["end_key"] is None or last < item["end_key"])
            )
            yield group, len(indexes)

    def batches(self, *, shard=None):
        data = random.Random(1)
        limit = self.seed_batch_rows
        if shard is None:
            # Bound both Python row objects and raw bytes. Keep complete
            # rounds for the voter checker, folding a short tail into the
            # last batch so every call includes all three shards.
            target = min(1024, VERIFY_BATCH_BYTES // self.value_bytes)
            limit = 3 * max(1, target // 3)
        batch = {}
        for index in range(self.rows):
            value = data.randbytes(self.value_bytes)
            if shard is not None and index % 3 != shard:
                continue
            key = fixture_key(index)
            batch[key] = {"value": base64.b64encode(value).decode()}
            if key in self.canaries:
                batch[key]["protection_canary"] = self.canaries[key]
            if len(batch) == limit and (
                shard is not None or self.rows - index - 1 >= 3
            ):
                yield batch
                batch = {}
        if batch:
            yield batch

    def verify(self, cluster, topology):
        verified = 0
        for batch in self.batches():
            _assert_group_local_rows(cluster, topology, batch)
            verified += len(batch)
        assert verified == self.rows, (verified, self.rows)


def update_fixture_digest(digest, documents):
    """Hash exact keys, values and canaries, one sorted shard batch at a time."""
    for key in sorted(documents):
        row = json.dumps([key, documents[key]], sort_keys=True, separators=(",", ":"))
        digest.update(row.encode() + b"\n")


def checked_inspection(report, mode, rows, size, digest, expected_bundle):
    """Bind the clear bundle across trials and separately verify the AFE envelope."""
    payload_size, payload_digest = inspected_payload(
        report, rows, mode, size, digest, shards=3, wrapping_key_id=ARCHIVE_KEY_ID
    )
    bundle = (payload_digest, payload_size)
    if expected_bundle is not None and bundle != expected_bundle:
        raise ValueError("paired exports contain different portable bundles")
    protection = report["source"]["archive_protection"]
    evidence = {
        "archive_sha256": digest,
        "bundle_sha256": bundle[0],
        "bundle_bytes": bundle[1],
    }
    if mode == "afe":
        evidence.update(
            archive_cipher=protection["cipher"],
            envelope_cipher=protection["envelope_cipher"],
            stream_id=protection["stream_id"],
        )
    return bundle, evidence


def staged_restore_pin(repository, table):
    # --input publishes a create-only manifest rebased to the target table.
    # The pin covers that file's exact bytes after staging.
    path = repository / f"{BACKUP_ID}-metadata.json"
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing staged restore manifest")
    check = generation_guard([path], "staged restore manifest")
    size = path.stat().st_size
    if not 0 < size <= 16 * 1024 * 1024:  # backups.max_backup_manifest_bytes
        raise ValueError("invalid staged restore manifest size")
    with path.open("rb") as stream:
        encoded = stream.read(size)
    check()
    manifest = json.loads(encoded, object_pairs_hook=unique_fields)
    if (
        len(encoded) != size
        or not isinstance(manifest, dict)
        or manifest.get("backup_id") != BACKUP_ID
        or manifest.get("table_name") != table
    ):
        raise ValueError("wrong staged restore manifest")
    return hashlib.sha256(encoded).hexdigest()


def restore_identity(job, table, pin):
    # Mirror the CLI's opaque job IDs and nullable portable table_name.
    # A reused idempotency key can produce the same ID after expiry, so
    # identify an admission by its creation time as well as its job ID.
    if not isinstance(job, dict):
        raise ValueError("invalid restore receipt")
    job_id = job.get("job_id")
    if not isinstance(job_id, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", job_id):
        raise ValueError("invalid restore job_id")
    if type(job.get("created_at_ms")) is not int:
        raise ValueError("invalid restore created_at_ms")
    if job.get("table_name") not in (None, table):
        raise ValueError("wrong restore table_name")
    for field, expected in (
        ("scope", "table"),
        ("backup_id", BACKUP_ID),
        ("idempotency_key", RESTORE_KEY),
        ("table_manifest_sha256", pin),
    ):
        if job.get(field) != expected:
            raise ValueError(f"wrong restore {field}")
    return job_id, job["created_at_ms"], job.get("table_name")


def checked_restore_job(job, repository, table):
    restore_identity(job, table, staged_restore_pin(repository, table))
    terminal = {
        "phase": "succeeded",
        "cancel_requested": False,
        "published_table_count": 1,
        "completed_table_count": 1,
        "durability_pending_table_count": 0,
    }
    for field, expected in terminal.items():
        if type(job.get(field)) is not type(expected) or job[field] != expected:
            raise ValueError(f"invalid restore {field}")
    fields = ("job_id", "created_at_ms", "table_manifest_sha256", *terminal)
    return {key: job[key] for key in fields}


def measure_restore(
    args, cluster, url, archive, scratch, key_args, repository, table, receipt
):
    # The input CLI publishes the bundle under its captured ID before posting
    # the job. A confirmed owner rejection can resubmit that same manifest
    # without uploading it again or reopening the archive key.
    common = [
        "--backup-id",
        BACKUP_ID,
        "--connection",
        BACKUP_CONNECTION,
        "--location",
        repository.as_uri(),
        "--table",
        table,
        "--idempotency-key",
        RESTORE_KEY,
        "--wait",
        "--wait-timeout",
        args.restore_wait_seconds,
    ]
    stage = ["--input", archive, "--staging-dir", scratch, *key_args]
    pin = None
    attempts = []
    start = time.monotonic()
    for attempt in range(3):
        with tempfile.TemporaryFile(dir=repository.parent) as diagnostics:
            try:
                cost = measure_cli(
                    args.binary,
                    "restore",
                    *stage,
                    *common,
                    "--url",
                    url,
                    stdout=receipt,
                    stderr=diagnostics,
                    attempts=attempts,
                )
            except subprocess.CalledProcessError as exc:
                diagnostics.seek(0)
                first_line = diagnostics.readline(1024).rstrip(b"\r\n")
                # metadata/catalog_admission.zig rejects before dispatch. Only
                # the submission CLI prints "API error" here. Job polling
                # preserves HTTP statuses and writes the receipt on failure.
                if (
                    cluster.backend != "quepaxa"
                    or exc.returncode != 1
                    or receipt.seek(0, os.SEEK_END) != 0
                    or first_line != OWNER_REJECTION
                    or attempt == 2
                ):
                    raise
            else:
                if not attempt:
                    return cost
                return {
                    "seconds": time.monotonic() - start,
                    "cpu_seconds": sum(item["cpu_seconds"] for item in attempts),
                    "peak_rss_bytes": max(item["peak_rss_bytes"] for item in attempts),
                    "admission_retries": attempt,
                }
            finally:
                diagnostics.seek(0)
                while block := diagnostics.read(65536):
                    sys.stderr.write(block.decode(errors="replace"))
        # The direct --input request pinned the bytes it staged. Preserve
        # that requirement even though a retry no longer supplies --input.
        current = staged_restore_pin(repository, table)
        if pin is not None and current != pin:
            raise ValueError("staged restore manifest changed during owner handoff")
        pin = current
        stage = ["--table-manifest-sha256", pin]
        url = coordinator_url(cluster, restore=True)


def add_restore_failure_evidence(exc, binary, coordinators, receipt, repository, table):
    receipt.seek(0)
    try:
        admitted = json.load(receipt, object_pairs_hook=unique_fields)
        pin = staged_restore_pin(repository, table)
        identity = restore_identity(admitted, table, pin)
    except (OSError, ValueError):
        # The CLI may have stopped mid-receipt. Its outcome is uncertain.
        # Do not resubmit or attach observations from another admission.
        return
    job_id = identity[0]
    exc.add_note(f"Restore admitted as job {job_id}")
    failures = []
    for url in coordinators:
        with tempfile.TemporaryFile(dir=repository.parent) as observation:
            try:
                measure_cli(
                    binary,
                    "restore",
                    "--job-id",
                    job_id,
                    "--url",
                    url,
                    stdout=observation,
                )
                observation.seek(0)
                job = json.load(observation, object_pairs_hook=unique_fields)
                observed = restore_identity(job, table, pin)
            except (subprocess.CalledProcessError, ValueError) as observation_error:
                failures.append(f"{url}: {type(observation_error).__name__}")
                continue
        if observed == identity:
            break
        failures.append(f"{url}: response did not identify the admitted job")
    else:
        exc.add_note(f"Restore job observation failed at {', '.join(failures)}")
        return {"job_id": job_id}
    status = {
        key: job.get(key)
        for key in (
            "phase",
            "attempt_id",
            "error",
            "published_table_count",
            "completed_table_count",
            "durability_pending_table_count",
        )
    }
    exc.add_note(f"Restore job observed at end of wait: {json.dumps(status)}")
    return {"job_id": job_id, **status}


def _server_roster(cluster):
    roster = {
        f"metadata-{node}": process
        for node, process in enumerate(cluster.metadata_procs, 1)
    } | {
        f"data-{node}": process
        for node, process in zip(cluster.data_node_ids, cluster.data_procs, strict=True)
    }
    if len(roster) != len(cluster.metadata_procs) + len(cluster.data_procs):
        raise ValueError("duplicate server identity")
    return roster


@contextmanager
def sample_server_rss(cluster, *, restarting_data=False):
    """Sample one fixed-size roster, retaining only starts and observed peaks.

    A cold recovery starts with live metadata and stopped data processes.
    Count absent data as zero until their new process handles are installed.
    Never query the reaped PIDs, which the OS can already have reused.
    """
    original = _server_roster(cluster)
    live = original.copy()
    if restarting_data:
        for name, process in original.items():
            if name.startswith("data-"):
                if process.poll() is None:
                    raise ValueError("cold recovery requires stopped data voters")
                del live[name]

    def read_servers(*, final=False):
        current = _server_roster(cluster)
        if current.keys() != original.keys():
            raise ValueError("server roster changed during RSS measurement")
        for name, process in current.items():
            if name not in live and process is original[name]:
                continue
            if live.setdefault(name, process) is not process:
                raise ValueError("server changed during RSS measurement")
        if final and len(live) != len(original):
            raise ValueError("cold recovery missing restarted data voters")
        servers = {process.pid: name for name, process in live.items()}
        if len(servers) != len(live):
            raise ValueError("duplicate server PID")
        pids = ",".join(map(str, servers))
        result = subprocess.check_output(
            ["ps", "-o", "pid=", "-o", "rss=", "-p", pids], text=True, timeout=5
        )
        samples = {}
        for line in result.splitlines():
            pid, kib = map(int, line.split())
            if pid not in servers or servers[pid] in samples:
                raise ValueError("unexpected or duplicate server RSS sample")
            samples[servers[pid]] = kib * 1024
        if len(samples) != len(servers):
            raise ValueError("missing server RSS sample")
        checked_bytes(samples.values())
        return {name: samples.get(name, 0) for name in original}

    initial = read_servers()
    processes = {
        name: {
            "start_bytes": size,
            "sampled_peak_bytes": size,
            "at_server_peak_bytes": size,
        }
        for name, size in initial.items()
    }

    baseline = sum(initial.values())
    rss = {
        "server_rss_start_bytes": baseline,
        "server_rss_sampled_peak_bytes": baseline,
        "server_rss_samples": 1,
        "server_rss_by_process": processes,
    }
    if restarting_data:
        rss["server_rss_full_samples"] = 0
    done = Event()

    def observe(*, final=False):
        sample = read_servers(final=final)
        total = sum(sample.values())
        previous = rss["server_rss_sampled_peak_bytes"]
        for name, size in sample.items():
            process = processes[name]
            process["sampled_peak_bytes"] = max(process["sampled_peak_bytes"], size)
            if total > previous:
                process["at_server_peak_bytes"] = size
        rss["server_rss_sampled_peak_bytes"] = max(previous, total)
        rss["server_rss_samples"] += 1
        if restarting_data and len(live) == len(original):
            rss["server_rss_full_samples"] += 1

    def sample():
        while not done.wait(SERVER_RSS_INTERVAL_SECONDS):
            observe()

    with ThreadPoolExecutor(max_workers=1) as pool:
        worker = pool.submit(sample)
        try:
            yield rss
        finally:
            done.set()
            worker.result()
    observe(final=True)
    cluster.assert_processes_alive()


def seed_identified_batch(cluster, session, table, group, offset, documents):
    """Retry a single QuePaxa shard write under its original durable identity."""
    headers = {"Idempotency-Key": f"{group}:portable-benchmark-seed-{offset}"}
    body = {"sync_level": "write", "inserts": documents}
    deadline = time.monotonic() + 120
    attempts = 0
    last_error = "no reply"
    while (remaining := deadline - time.monotonic()) > 0:
        cluster.assert_processes_alive()
        coordinator = cluster.data_api_urls[attempts % len(cluster.data_api_urls)]
        url = f"{coordinator}/tables/{table}/batch"
        attempts += 1
        try:
            response = session.post(
                url, headers=headers, json=body, timeout=min(30, remaining)
            )
        except (requests.ConnectionError, requests.Timeout) as exc:
            last_error = type(exc).__name__
        else:
            if response.status_code == 201:
                receipt = response.json()
                if receipt.get("status") != "committed" or receipt.get(
                    "inserted"
                ) != len(documents):
                    raise ValueError(f"unexpected identified seed receipt: {receipt}")
                return attempts - 1

            message = response.text.strip()
            last_error = f"HTTP {response.status_code}: {message}"
            try:
                detail = response.json()
            except ValueError:
                detail = None
            retryable = (
                response.status_code in (202, 408, 429, 503, 504)
                or (
                    response.status_code == 409
                    and (
                        message
                        in ("write outcome unknown", "batch transaction conflicted")
                        or (
                            isinstance(detail, dict)
                            and detail.get("code") == "transaction_outcome_unknown"
                        )
                    )
                )
                or (
                    response.status_code == 500
                    and isinstance(detail, dict)
                    and detail.get("error") in ("Timeout", "DeadlineExceeded")
                    and detail.get("message") == "batch failed"
                )
            )
            if not retryable:
                raise RuntimeError(
                    f"identified seed batch {group}/{offset} failed: {last_error}"
                )
        time.sleep(min(0.25, max(0, deadline - time.monotonic())))

    raise TimeoutError(
        f"identified seed batch {group}/{offset} unresolved after {attempts} attempts: {last_error}"
    )


def run(args, root, report):
    # The shared voter and recovery assertions are part of this measurement.
    if not __debug__:
        raise RuntimeError("cluster benchmarks require Python assertions")
    check_binary = generation_guard([args.binary], "cluster benchmark executable")
    binary_sha256 = archive_sha256(args.binary)
    check_binary()
    source = "source"
    restored = "restored"
    seen_store_ids = set()
    protect_source = args.protect_replicas
    protect_restore = protect_source or args.protect_restore_replicas
    fixture = Fixture(args.rows, args.value_bytes)
    fixture_digest = hashlib.sha256()
    markers = [marker.encode() for marker in fixture.canaries.values()]
    repository = root / "snapshot"
    repository.mkdir()
    staging = root / "scratch-unavailable"
    staging.write_bytes(b"reserved")
    seed_shards = []
    seed_report = {"max_rows_per_batch": fixture.seed_batch_rows, "shards": seed_shards}
    report.update(
        binary_sha256=binary_sha256,
        backend=args.backend,
        trials=args.trials,
        first_archive=args.first_archive,
        scratchless_plaintext=args.scratchless_plaintext,
        rows=args.rows,
        raw_value_bytes_per_row=args.value_bytes,
        raw_value_bytes=args.rows * args.value_bytes,
        server_rss_poll_interval_seconds=SERVER_RSS_INTERVAL_SECONDS,
        replicas_per_shard=3,
        protected_replicas=protect_source,
        protected_restore_replicas=protect_restore,
        protected_quepaxa_replicas=args.backend == "quepaxa" and protect_source,
        protected_quepaxa_restore_replicas=args.backend == "quepaxa"
        and protect_restore,
        backup_deadline_seconds=args.backup_deadline_seconds,
        restore_wait_seconds=args.restore_wait_seconds,
        exercise_restore_owner_handoff=args.exercise_restore_owner_handoff,
        shards=3,
        source_seed=seed_report,
    )
    if args.identified_seed:
        seed_report["identified_batches"] = True

    def replicated(cluster, table):
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=3),
            timeout_s=120,
        )
        assert topology, f"Expected three replicated shards of {table}"
        return topology

    check_binary()
    with (
        requests.Session() as session,
        running_cluster(args, root, protect_replicas=protect_source) as cluster,
    ):
        _create_cluster_table_when_admitted(cluster, session, source, {"num_shards": 3})
        table_id, groups = replicated(cluster, source)
        ranges = [
            item
            for item in cluster.last_metadata_snapshots[0]["ranges"]
            if item["table_id"] == table_id
        ]
        shards = list(fixture.shards(ranges))
        assert {group for group, _ in shards} == groups, shards
        report["rows_per_shard"] = sorted(size for _, size in shards)
        print(
            f"Seeding {args.rows} rows on {args.backend}", file=sys.stderr, flush=True
        )
        seed_started = time.monotonic()
        for shard, (group, size) in enumerate(shards):
            api_url = None
            if args.backend == "raft":
                replicated(cluster, source)
                (leader_store,) = (
                    status["leader_store_id"]
                    for status in cluster.last_metadata_snapshots[0][
                        "merged_group_statuses"
                    ]
                    if status["group_id"] == group
                )
                assert 4 <= leader_store <= 6, leader_store
                api_url = cluster.data_api_urls[leader_store - 4]
            shard_started = time.monotonic()
            verified_uncertain_batches = 0
            identified_retries = 0
            batch_times = []
            offset = 0
            for batch in fixture.batches(shard=shard):
                batch_started = time.monotonic()
                seed_report["pending_batch"] = {
                    "shard": len(seed_shards) + 1,
                    "offset": offset,
                    "rows": len(batch),
                }
                try:
                    if args.identified_seed:
                        identified_retries += seed_identified_batch(
                            cluster, session, source, group, offset, batch
                        )
                    else:
                        result = _seed_cluster_docs_when_writable(
                            cluster,
                            session,
                            source,
                            batch,
                            timeout_s=120,
                            api_url=api_url,
                        )
                        verified_uncertain_batches += result is None
                finally:
                    seed_report["seconds"] = time.monotonic() - seed_started
                del seed_report["pending_batch"]
                batch_times.append(time.monotonic() - batch_started)
                update_fixture_digest(fixture_digest, batch)
                offset += len(batch)
            # Account for the last batch digest as well as the preceding
            # digests. Per-batch admission latency still excludes hashing.
            seed_report["seconds"] = time.monotonic() - seed_started
            assert offset == size, (offset, size)
            ordered_times = sorted(batch_times)
            shard_result = {
                "rows": size,
                "seconds": time.monotonic() - shard_started,
                "batches": len(ordered_times),
                "batch_completion_seconds": {
                    "median": statistics.median(ordered_times),
                    "p95": ordered_times[math.ceil(0.95 * len(ordered_times)) - 1],
                    "max": ordered_times[-1],
                },
                "verified_uncertain_batches": verified_uncertain_batches,
            }
            if args.identified_seed:
                shard_result["identified_batch_retries"] = identified_retries
            seed_shards.append(shard_result)
            del batch, batch_times, ordered_times
            print(
                json.dumps({"seeded_shard": len(seed_shards), **shard_result}),
                file=sys.stderr,
                flush=True,
            )
        verification_started = time.monotonic()
        fixture.verify(cluster, replicated(cluster, source))
        report["source_verification"] = {
            "seconds": time.monotonic() - verification_started,
            "verified_replica_rows": args.rows * len(cluster.data_procs),
        }
        report["fixture_sha256"] = fixture_digest.hexdigest()
        backup_deadline = (
            ("--deadline-ms", args.backup_deadline_seconds * 1000)
            if args.backup_deadline_seconds is not None
            else ()
        )
        check_binary()
        url = coordinator_url(cluster)
        with sample_server_rss(cluster) as server_rss:
            snapshot = measure_cli(
                args.binary,
                *backup_deadline,
                "backup",
                "--table",
                source,
                "--backup-id",
                BACKUP_ID,
                "--format",
                "portable",
                "--connection",
                BACKUP_CONNECTION,
                "--location",
                repository.as_uri(),
                "--url",
                url,
            )
        report["snapshot"] = snapshot | server_rss
        check_binary()
        if protect_source:
            stop_data_voters(cluster)
            source_stores, counts = audit_stopped_voters(cluster, groups, markers)
            seen_store_ids.update(source_stores.values())
            report["source_verified_store_counts"] = counts
            report["source_verified_directory_stores"] = len(source_stores)

    expected_bundle = None
    expected_manifest = None
    samples = {"afb": [], "afe": []}
    failed_samples = []
    report.update(samples=samples, failed_samples=failed_samples)
    first_pair = (args.first_archive, "afe" if args.first_archive == "afb" else "afb")
    for trial in range(args.trials):
        modes = first_pair if trial % 2 == 0 else first_pair[::-1]
        for position, mode in enumerate(modes, 1):
            print(
                f"Trial {trial + 1}/{args.trials}: {mode}", file=sys.stderr, flush=True
            )
            incomplete = {"trial": trial + 1, "archive": mode}
            report["incomplete_sample"] = incomplete
            with tempfile.TemporaryDirectory(dir=root) as directory:
                sample_root = Path(directory)
                archive = sample_root / f"snapshot.{mode}"
                recovery_key = (
                    keyring(sample_root / "archive-key.json", ARCHIVE_KEY_ID)
                    if mode == "afe"
                    else None
                )
                key_args = ["--keyring", recovery_key] if mode == "afe" else []
                if mode == "afb" and not args.scratchless_plaintext:
                    scratch = sample_root / "scratch"
                    scratch.mkdir()
                else:
                    scratch = staging
                check_binary()
                export = measure_cli(
                    args.binary,
                    "backup",
                    "--export-existing",
                    "--backup-id",
                    BACKUP_ID,
                    "--location",
                    repository.as_uri(),
                    "--out",
                    archive,
                    *key_args,
                    *(["--cipher", "aes256-gcm"] if mode == "afe" else []),
                )
                check_binary()
                # The multi-shard bundle encloses its manifest in either format.
                check_archive = generation_guard(
                    [archive, recovery_key] if recovery_key else [archive],
                    "exported archive or recovery key",
                )
                size = archive.stat().st_size
                incomplete.update(archive_bytes=size, export=export)
                digest = archive_sha256(archive)
                with tempfile.TemporaryFile(dir=sample_root) as inventory:
                    check_binary()
                    inspection = measure_cli(
                        args.binary,
                        "backup",
                        "inspect",
                        "--input",
                        archive,
                        "--max-input-bytes",
                        size,
                        "--staging-dir",
                        scratch,
                        *key_args,
                        stdout=inventory,
                    )
                    check_binary()
                    check_archive()
                    inventory.seek(0)
                    expected_bundle, evidence = checked_inspection(
                        json.load(inventory, object_pairs_hook=unique_fields),
                        mode,
                        args.rows,
                        size,
                        digest,
                        expected_bundle,
                    )
                incomplete.update(inspect=inspection, **evidence)
                restore_repository = sample_root / "restored"
                with running_cluster(
                    args, sample_root, protect_replicas=protect_restore
                ) as cluster:
                    url = coordinator_url(
                        cluster,
                        restore=True,
                        non_owner=args.exercise_restore_owner_handoff,
                    )
                    check_binary()
                    check_archive()
                    with (
                        tempfile.TemporaryFile(dir=sample_root) as receipt,
                        sample_server_rss(cluster) as server_rss,
                    ):
                        try:
                            restore = measure_restore(
                                args,
                                cluster,
                                url,
                                archive,
                                scratch,
                                key_args,
                                restore_repository,
                                restored,
                                receipt,
                            )
                        except subprocess.CalledProcessError as exc:
                            incomplete["restore_server_rss"] = server_rss
                            exc.add_note(f"{mode.upper()} archive size: {size} bytes")
                            coordinators = dict.fromkeys(
                                (url, *cluster.metadata_admin_urls)
                            )
                            job = add_restore_failure_evidence(
                                exc,
                                args.binary,
                                coordinators,
                                receipt,
                                restore_repository,
                                restored,
                            )
                            if job is not None:
                                incomplete["restore_job"] = job
                            incomplete["restore_exit_code"] = exc.returncode
                            exc.add_note(cluster.debug_logs())
                            traceback.print_exception(exc)
                            failed_samples.append(incomplete)
                            del report["incomplete_sample"]
                            continue
                        if args.exercise_restore_owner_handoff:
                            assert restore.get("admission_retries"), (
                                "Owner rejection was not exercised"
                            )
                        receipt.seek(0)
                        job = json.load(receipt, object_pairs_hook=unique_fields)
                    check_binary()
                    check_archive()
                    restore_job = checked_restore_job(job, restore_repository, restored)
                    # Both formats rebase the same bundle to the same table.
                    # A valid job for a different manifest is not a paired sample.
                    manifest = restore_job["table_manifest_sha256"]
                    if expected_manifest is None:
                        expected_manifest = manifest
                    elif manifest != expected_manifest:
                        raise ValueError("paired restores staged different manifests")
                    if cluster.backend == "raft":
                        assert wait_until(
                            lambda: cluster.refresh_table_identity(restored),
                            timeout_s=30,
                        ), "restored table was not published"
                    topology = replicated(cluster, restored)
                    assert staging.read_bytes() == b"reserved"
                    assert scratch == staging or not any(scratch.iterdir()), scratch
                    assert archive_sha256(archive) == digest
                    stop_data_voters(cluster)
                    if protect_restore:
                        restored_stores, _ = audit_stopped_voters(
                            cluster, topology[1], markers
                        )
                        assert seen_store_ids.isdisjoint(restored_stores.values()), (
                            "portable restore reused a previous directory store ID"
                        )
                        seen_store_ids.update(restored_stores.values())
                    check_archive()
                    archive.unlink()
                    if recovery_key is not None:
                        recovery_key.unlink()
                    shutil.rmtree(restore_repository)
                    check_binary()
                    with sample_server_rss(cluster, restarting_data=True) as cold_rss:
                        started = time.monotonic()
                        cluster.restart_crashed_nodes(metadata=False, indices=range(3))
                        assert replicated(cluster, restored) == topology
                        cold_recovery_seconds = time.monotonic() - started
                    fixture.verify(cluster, topology)
                    check_binary()
                    verified_replica_rows = args.rows * len(cluster.data_procs)
                    if protect_restore:
                        stop_data_voters(cluster)
                        cold_stores, counts = audit_stopped_voters(
                            cluster, topology[1], markers
                        )
                        assert cold_stores == restored_stores, (
                            "cold restart changed a restored directory store ID"
                        )
                sample = {
                    "trial": trial + 1,
                    "sequence": 2 * trial + position,
                    "archive_bytes": size,
                    **evidence,
                    "export": export,
                    "inspect": inspection,
                    "restore": restore | server_rss,
                    "restore_job": restore_job,
                    "cold_recovery_seconds": cold_recovery_seconds,
                    "cold_recovery_server_rss": cold_rss,
                    "verified_replica_rows": verified_replica_rows,
                }
                if protect_restore:
                    sample["verified_store_counts_after_restart"] = counts
                    sample["verified_directory_stores_after_restart"] = len(cold_stores)
                samples[mode].append(sample)
                del report["incomplete_sample"]
                print(
                    json.dumps({"archive": mode, **sample}),
                    file=sys.stderr,
                    flush=True,
                )
    if failed_samples:
        raise SystemExit(f"{len(failed_samples)} restore trial(s) failed")
    check_binary()
    if archive_sha256(args.binary) != binary_sha256:
        raise ValueError("cluster benchmark executable digest changed")
    check_binary()
    report["archive_operation_costs"] = archive_operation_costs(
        samples, args.rows, args.value_bytes
    )
    report["status"] = "completed"


def stop_data_voters(cluster):
    cluster.assert_processes_alive()
    for process in cluster.data_procs:
        process.kill()
    # Popen.kill uses SIGKILL on POSIX and TerminateProcess(..., 1) on Windows.
    # Reap every voter before reporting a process that raced the kill.
    expected = -signal.SIGKILL if os.name == "posix" else 1
    exits = {
        node: process.wait(timeout=30)
        for node, process in zip(cluster.data_node_ids, cluster.data_procs, strict=True)
    }
    if any(code != expected for code in exits.values()):
        raise RuntimeError(f"unexpected data voter exit during injection: {exits}")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument(
        "--work-dir",
        type=Path,
        required=True,
        help="Encrypted filesystem for all test data",
    )
    parser.add_argument("--backend", choices=("raft", "quepaxa"), default="raft")
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--value-bytes", type=int, default=32768)
    parser.add_argument("--trials", type=int, default=2)
    parser.add_argument("--first-archive", choices=("afb", "afe"), default="afb")
    parser.add_argument("--restore-wait-seconds", type=int, default=300)
    parser.add_argument("--backup-deadline-seconds", type=int)
    parser.add_argument(
        "--exercise-restore-owner-handoff",
        action="store_true",
        help="Send each initial QuePaxa restore to a non-owner and require a retry",
    )
    parser.add_argument(
        "--identified-seed",
        action="store_true",
        help="Use durable single-shard write identities for QuePaxa fixture batches",
    )
    parser.add_argument(
        "--protect-replicas",
        action="store_true",
        help="Enroll and audit engine-level encryption on source and restore voters",
    )
    parser.add_argument(
        "--protect-restore-replicas",
        action="store_true",
        help="Enroll and audit engine-level encryption on restore voters only",
    )
    # Keep previously published QuePaxa commands scoped to that backend.
    parser.add_argument(
        "--protect-quepaxa-replicas", action="store_true", help=argparse.SUPPRESS
    )
    parser.add_argument(
        "--protect-quepaxa-restore-replicas",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--scratchless-plaintext",
        action="store_true",
        help="Require the CLI to restore plaintext bundles without scratch as well",
    )
    args = parser.parse_args(argv)
    if (
        args.rows < 3
        or min(args.value_bytes, args.trials, args.restore_wait_seconds) < 1
    ):
        parser.error(
            "provide at least three rows and positive value bytes, trials, and restore wait"
        )
    if args.protect_quepaxa_replicas and args.backend != "quepaxa":
        parser.error("--protect-quepaxa-replicas requires --backend quepaxa")
    if args.exercise_restore_owner_handoff and args.backend != "quepaxa":
        parser.error("--exercise-restore-owner-handoff requires --backend quepaxa")
    if args.identified_seed and args.backend != "quepaxa":
        parser.error("--identified-seed requires --backend quepaxa")
    if args.protect_quepaxa_restore_replicas and args.backend != "quepaxa":
        parser.error("--protect-quepaxa-restore-replicas requires --backend quepaxa")
    if (
        args.backup_deadline_seconds is not None
        and not 1 <= args.backup_deadline_seconds <= 1800
    ):
        parser.error("--backup-deadline-seconds must be between 1 and 1800")
    args.protect_replicas |= args.protect_quepaxa_replicas
    args.protect_restore_replicas |= args.protect_quepaxa_restore_replicas
    args.binary = args.binary.resolve(strict=True)
    args.work_dir = args.work_dir.resolve(strict=True)
    if (
        (args.protect_replicas or args.protect_restore_replicas)
        and args.backend == "raft"
        and (not args.work_dir.is_mount() or args.work_dir.parent == args.work_dir)
    ):
        parser.error(
            "protected Raft requires the mounted encrypted volume as --work-dir"
        )
    return args


def main():
    args = parse_args()
    report = {}
    try:
        with (
            tempfile.TemporaryDirectory(dir=args.work_dir) as directory,
            pytest.MonkeyPatch.context() as patch,
            redirect_stdout(sys.stderr),
        ):
            _isolate_owner_workspace(patch, Path(directory))
            run(args, Path(directory), report)
    except BaseException:
        # Retain partial evidence without approving a failed run or cleanup.
        if report:
            report["status"] = "failed"
        raise
    finally:
        if report:
            print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
