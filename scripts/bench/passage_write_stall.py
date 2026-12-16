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

"""Run a deterministic public-API dense catch-up trial in a fresh directory."""

import argparse
from bisect import bisect_left
import hashlib
import heapq
import json
import math
import os
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from http.client import HTTPException
from pathlib import Path
import random
import re
import resource
import select
import stat
import shutil
import signal
import socket
import sys
import subprocess
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def encoded(value):
    return json.dumps(value, separators=(",", ":")).encode()


def summary(values):
    ordered = sorted(values)
    return (
        {
            name: ordered[math.ceil(len(ordered) * q) - 1]
            for name, q in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99), ("max", 1))
        }
        if ordered
        else {}
    )


# Each metric has its own budget so a fast warm path cannot mask a slow restart.
LATENCY_METRICS = (
    "warm_p95",
    "write_max",
    "write_p95",
    "dense_p95",
    "document_ready",
    "dense_ready",
)


def check_budgets(receipt, budgets):
    probes = receipt.get("restart_probes", {})
    measured = {
        "warm_p95": receipt.get("warm_by_width", {}).get("1", {}).get("p95_ms"),
        "write_max": receipt["write_ms"].get("max"),
        "write_p95": receipt["write_ms"].get("p95"),
        "dense_p95": receipt["read_ms"].get("p95"),
        "document_ready": probes.get("document", {}).get("first_success_ms"),
        "dense_ready": probes.get("dense", {}).get("first_success_ms"),
    }
    failures = {}
    for metric, limit in budgets.items():
        value = measured[metric]
        if value is None or value > limit:
            failures[metric] = {"measured_ms": value, "budget_ms": limit}
    return failures


# Source-vector phases and text summaries share one trace prefix. Only
# subtract adjacent markers from a complete, monotonic, single-ID chain.
SOURCE_PHASES = (
    "validate_blocks",
    "snapshot_suffix",
    "prepare_publication",
    "open_readers",
    "prepare_read_view",
    "prepare_inventory",
    "commit_manifest",
    "refresh_directory",
    "retire",
)


def source_checkpoint_profile(chains):
    samples = {}
    complete = 0
    for chain in chains.values():
        if not chain or chain[0][0] not in ("stage_wal", "stage_base"):
            continue
        if tuple(name for name, _ in chain[1:]) != SOURCE_PHASES:
            continue
        if any(a[1] > b[1] for a, b in zip(chain, chain[1:])):
            continue
        complete += 1
        for (name, start), (_, end) in zip(chain, chain[1:]):
            samples.setdefault(name, []).append((end - start) / 1e6)
        times = dict(chain)
        for name, start in (
            ("writer_fence", "snapshot_suffix"),
            ("through_publish", chain[0][0]),
        ):
            samples.setdefault(name, []).append((times["retire"] - times[start]) / 1e6)
    return {
        "complete": complete,
        "partial": len(chains) - complete,
        "timing_ms": {
            name: dict(n=len(values), **summary(values))
            for name, values in samples.items()
        },
    }


def source_catalog_profile(lines):
    """Account for all completed eligibility attempts, including admission retries."""
    pending = {}
    attempts = []
    catalogs = []
    incomplete = 0
    for line in lines:
        if "antfly_bench_source_catalog " in line:
            m = re.search(
                r"base_filter=(true|false) segments=(\d+) shards=(\d+) filter_bytes=(\d+) prepare_ns=(\d+)",
                line,
            )
            if not m:
                incomplete += 1
                continue
            catalogs.append(
                dict(
                    enabled=m[1] == "true",
                    segments=int(m[2]),
                    shards=int(m[3]),
                    filter_bytes=int(m[4]),
                    prepare_ns=int(m[5]),
                )
            )
        elif "antfly_stall_phase " in line and (
            "phase=source_prepare " in line or "phase=source_reserve " in line
        ):
            m = re.search(
                r"batch=(\d+) phase=source_(prepare|reserve) at_ns=(\d+)", line
            )
            if not m:
                incomplete += 1
                continue
            key, phase, stamp = m[1], m[2], int(m[3])
            started = pending.pop(key, None)
            if phase == "prepare":
                incomplete += int(started is not None)
                pending[key] = stamp
            elif started is None or started > stamp:
                incomplete += 1
            else:
                attempts.append((stamp - started) / 1e6)
    return dict(
        catalogs=catalogs,
        attempts=len(attempts),
        incomplete=incomplete + len(pending),
        preparation_ms=summary(attempts) if attempts else None,
    )


def row_cache(lines):
    leaves = hits = 0
    for line in lines:
        m = re.search(r"antfly_bench_row_scoring leaves=(\d+) resident=(\d+)", line)
        if m:
            total, resident = map(int, m.groups())
            if resident > total:
                raise ValueError("invalid resident row counters")
            leaves += total
            hits += resident
    return dict(leaves=leaves, resident=hits)


def check_row_cache(counts, enabled):
    if not counts["leaves"] or bool(counts["resident"]) != enabled:
        raise ValueError("row scoring did not exercise requested path")


def runtime_wire_failures(lines):
    """Count observed decode failures even if a later refresh succeeds."""
    counts = {"refresh": 0, "catch_up": 0}
    for line in lines:
        if "err=error.MissingField" not in line:
            continue
        if "runtime status refresh failed " in line:
            counts["refresh"] += 1
        if "provisioned startup catch-up failed " in line:
            counts["catch_up"] += 1
    return counts


def checkpoint_profile(lines):
    """Summarize one server lifetime. Overlap is evidence, not attribution."""
    events = {}
    readers = {}
    stages = {}
    source = {}
    posting = dict(
        starts={},
        published=0,
        published_bytes=0,
        trimmed_row_bytes=0,
        trim_reports=0,
        empty_wal_scans=0,
        empty_wal_no_work=0,
        empty_wal_values_without_scan_rows=0,
        empty_wal_rebuilt=0,
        full_rewrites=0,
        canceled=0,
        failures=0,
        incomplete=0,
    )
    prefixes = []
    replay = dict(batches=0, documents=0, apply_ms=0, incomplete=0)
    incomplete = staged = installed = checkpoints = 0
    for line in lines:
        # Count scan attempts separately from publications. A zero-WAL
        # delta may legitimately repack row debt on an explicit idle turn.
        if "dense checkpoint delta scan " in line:
            fields = dict(re.findall(r"(\w+)=([^\s]+)", line))
            try:
                prefix = int(fields["captured_wal_bytes"])
                values = int(fields["source_values"])
                rows = int(fields["written_rows"])
                if (
                    min(prefix, values, rows) < 0
                    or line.count("dense checkpoint delta scan ") != 1
                    or "antfly_" in line
                ):
                    raise ValueError
                if prefix == 0:
                    posting["empty_wal_scans"] += 1
                    if rows:
                        posting["empty_wal_rebuilt"] += 1
                    elif values:
                        posting["empty_wal_values_without_scan_rows"] += 1
                    else:
                        posting["empty_wal_no_work"] += 1
            except (ValueError, KeyError):
                posting["incomplete"] += 1
        if "dense posting checkpoint " in line:
            # Independent aggregate counts. Generations are local to a
            # shard and can repeat after cancellation, so never join by ID.
            fields = dict(re.findall(r"(\w+)=([^\s]+)", line))
            try:
                if line.count("dense posting checkpoint ") != 1 or "antfly_" in line:
                    raise ValueError
                if "dense posting checkpoint build started " in line:
                    prefix = int(fields["wal_prefix_bytes"])
                    trigger = fields["trigger"]
                    if prefix < 0 or not re.fullmatch("[a-z_]+", trigger):
                        raise ValueError
                    posting["starts"][trigger] = posting["starts"].get(trigger, 0) + 1
                    if trigger == "row_ingest":
                        prefixes.append(prefix)
                elif "dense posting checkpoint published " in line:
                    written = int(fields["bytes"])
                    if written < 0 or fields["kind"] not in (
                        "full",
                        "delta",
                        "compact_deltas",
                    ):
                        raise ValueError
                    if "trimmed_row_bytes" in fields:
                        trimmed = int(fields["trimmed_row_bytes"])
                        if trimmed < 0:
                            raise ValueError
                        posting["trim_reports"] += 1
                        posting["trimmed_row_bytes"] += trimmed
                    posting["published"] += 1
                    posting["published_bytes"] += written
                    posting["full_rewrites"] += fields["kind"] == "full"
                elif "dense posting checkpoint background build failed " in line:
                    posting[
                        "canceled" if fields["err"] == "Canceled" else "failures"
                    ] += 1
            except (ValueError, KeyError):
                posting["incomplete"] += 1
        if "antfly_bench_derived_worker index=build_vec " in line:
            fields = dict(re.findall(r"(\w+)=([^\s]+)", line))
            try:
                documents, elapsed = (
                    int(fields["documents"]),
                    int(fields["dense_apply_ms"]),
                )
                if min(documents, elapsed) < 0 or line.count("antfly_") != 1:
                    raise ValueError
                replay["batches"] += 1
                replay["documents"] += documents
                replay["apply_ms"] += elapsed
            except (ValueError, KeyError):
                replay["incomplete"] += 1
        if "antfly_stall_" not in line:
            continue
        # Concurrent stderr writers can splice two events together. Never
        # combine the lock from one event with the timestamp of another.
        if line.count("antfly_") > 1 and (
            "antfly_stall_checkpoint " in line
            or "antfly_stall_status " in line
            or "antfly_stall_reader " in line
            or ("antfly_stall_apply " in line and "operation=batch " in line)
        ):
            incomplete += 1
            continue
        fields = dict(re.findall(r"(\w+)=([^\s]+)", line))
        try:
            if "antfly_stall_status " in line:
                deferred = fields["defer_run_flush"]
                if deferred not in ("true", "false"):
                    raise ValueError
                phase = "status_deferred" if deferred == "true" else "status_regular"
                values = {
                    k: int(fields[k])
                    for k in ("collect_ns", "open_ns", "put_ns", "commit_ns")
                }
                if min(values.values()) < 0:
                    raise ValueError
                for name, value in values.items():
                    stages.setdefault(f"{phase}_{name}", []).append(value / 1e6)
            elif "antfly_stall_checkpoint " in line:
                if "checkpoint" in fields or "phase" in fields:
                    if (
                        not fields["checkpoint"].isdecimal()
                        or not fields["at_ns"].isdecimal()
                    ):
                        raise ValueError
                    source.setdefault(fields["checkpoint"], []).append(
                        (fields["phase"], int(fields["at_ns"]))
                    )
                    continue
                times = {
                    k: int(fields[k])
                    for k in ("total_ns", "publish_ns", "file_ns", "status_ns")
                }
                if "stage_file_ns" in fields:
                    times["stage_file_ns"] = int(fields["stage_file_ns"])
                    if fields["installed"] not in ("true", "false"):
                        raise ValueError
                    staged += times["stage_file_ns"] > 0
                    installed += fields["installed"] == "true"
                checkpoints += 1
                for name, value in times.items():
                    stages.setdefault(name, []).append(value / 1e6)
            elif "antfly_stall_reader " in line:
                if fields["operation"] == "flushPendingAppliedSequencesLocked":
                    interval = int(fields["start_ns"]), int(fields["end_ns"])
                    if interval[0] >= interval[1]:
                        raise ValueError
                    readers.setdefault(fields["lock"], []).append(interval)
            elif "antfly_stall_apply " in line and fields.get("operation") == "batch":
                key = fields["lock"], fields["op"]
                event = fields["event"]
                if event in ("queued", "acquired"):
                    pair = events.setdefault(key, {})
                    if event in pair:
                        raise ValueError
                    pair[event] = int(fields["at_ns"])
        except (KeyError, ValueError):
            incomplete += 1

    # Reader releases can be logged after a writer has acquired the lock.
    # Merge overlapping holds before measuring the fraction of each wait.
    merged = {}
    for lock, intervals in readers.items():
        spans = merged.setdefault(lock, [])
        for start, end in sorted(intervals):
            if spans and start <= spans[-1][1]:
                spans[-1] = spans[-1][0], max(end, spans[-1][1])
            else:
                spans.append((start, end))
    waits = []
    slow = overlapping = 0
    for (lock, _), pair in events.items():
        if pair.keys() != {"queued", "acquired"} or pair["queued"] > pair["acquired"]:
            incomplete += 1
            continue
        start, end = pair["queued"], pair["acquired"]
        duration = end - start
        waits.append(duration / 1e6)
        if duration >= 100_000_000:
            slow += 1
            covered = sum(
                max(0, min(end, b) - max(start, a)) for a, b in merged.get(lock, ())
            )
            overlapping += 10 * covered > 9 * duration
    return {
        "posting": dict(posting, row_ingest_wal_bytes=summary(prefixes)),
        "replacement_replay": replay,
        "source": source_checkpoint_profile(source),
        "incomplete": incomplete,
        "admissions": len(waits),
        "wait_ms": summary(waits),
        "waits_at_least_100ms": slow,
        "slow_over_90pct_flush_overlap": overlapping,
        "checkpoints": checkpoints,
        "file_stage_attempts": staged,
        "installed": installed,
        "checkpoint_ms": {k[:-3]: summary(v) for k, v in stages.items()},
    }


def write_trace(path, batch):
    """Join holder releases using exclusive group ownership and log order."""
    pending_holders = {}
    active_apply = {}
    waiting_apply = set()
    shared_intervals = []
    last_readers = []
    publications = {}
    exclusive_intervals = {}
    queued_at = {}
    waits = []
    waiting_capacity = set()
    trace = []
    batch = str(batch)
    with path.open() as stream:
        for line in stream:
            if "antfly_stall_" not in line:
                continue
            fields = dict(re.findall(r"(\w+)=([^\s]+)", line))
            line = line.rstrip()
            ours = fields.get("batch") == batch
            include = ours
            if (
                "antfly_stall_last_reader " in line
                or "antfly_stall_text_publish " in line
            ):
                if line.count("antfly_") != 1 or "lock" not in fields:
                    continue
                if "antfly_stall_last_reader " in line:
                    if fields.get("at_ns", "").isdecimal():
                        last_readers.append(
                            (fields["lock"], int(fields["at_ns"]), line)
                        )
                elif fields.get("op", "").isdecimal():
                    publications[fields["lock"], fields["op"]] = line
                    if fields.get("finish_op", "").isdecimal():
                        publications[fields["lock"], fields["finish_op"]] = line
                continue
            if "antfly_stall_reader " in line:
                # Release logging happens after wakeup, possibly after the
                # queued writer logged acquisition. Join by monotonic time.
                try:
                    start = int(fields["start_ns"])
                    end = int(fields["end_ns"])
                    if start < end:
                        shared_intervals.append((fields["lock"], start, end, line))
                except (KeyError, ValueError):
                    pass  # Incomplete or interleaved diagnostic line.
                continue
            if "antfly_stall_apply " in line:
                lock, event = fields.get("lock"), fields.get("event")
                if lock is None or event is None:
                    continue
                timestamp = fields.get("at_ns", "")
                if (
                    event in ("acquired", "released")
                    and fields.get("op", "").isdecimal()
                    and timestamp.isdecimal()
                    and line.count("antfly_") == 1
                ):
                    pair = exclusive_intervals.setdefault((lock, fields["op"]), {})
                    pair[event] = int(timestamp)
                if ours:
                    if event == "queued":
                        queued_at[lock] = (
                            int(timestamp) if timestamp.isdecimal() else None
                        )
                    elif event in ("acquired", "abandoned"):
                        start = queued_at.pop(lock, None)
                        if start is not None and timestamp.isdecimal():
                            waits.append((lock, start, int(timestamp)))
                if ours and event == "queued":
                    waiting_apply.add(lock)
                    if lock in active_apply:
                        trace.append(active_apply[lock])
                include |= lock in waiting_apply and event in ("acquired", "released")
                if event == "acquired":
                    active_apply[lock] = line
                    if ours:
                        waiting_apply.discard(lock)
                elif event == "released":
                    active_apply.pop(lock, None)
                elif ours and event == "abandoned":
                    waiting_apply.discard(lock)
            elif ours and "antfly_stall_group_holder " in line and "group" in fields:
                pending_holders[fields["group"]] = fields.get(
                    "operation", fields.get("holder")
                )
            elif "antfly_stall_group_release " in line:
                group = fields.get("group")
                holder = fields.get("operation", fields.get("holder"))
                if holder is not None and pending_holders.get(group) == holder:
                    include = True
                    del pending_holders[group]
                include |= fields.get("operation") == batch
            elif "antfly_stall_group_acquired " in line:
                include |= fields.get("operation") == batch
            elif (
                ours
                and fields.get("event") == "waiting"
                and "checkpoint" in fields
                and "epoch" in fields
            ):
                waiting_capacity.add((fields["checkpoint"], fields["epoch"]))
            elif "antfly_stall_capacity_wake " in line:
                wake = fields.get("checkpoint"), fields.get("epoch")
                if wake in waiting_capacity:
                    include = True
                    waiting_capacity.remove(wake)
            if include:
                trace.append(line)
    # Both diagnostic messages can be emitted after the writer wakes.
    # Attribute a merge by its actual hold, never just by log adjacency.
    for key, line in publications.items():
        span = exclusive_intervals.get(key, {})
        if "acquired" in span and "released" in span:
            shared_intervals.append((key[0], span["acquired"], span["released"], line))
    for lock, at, line in last_readers:
        if any(lock == key and queued <= at <= done for key, queued, done in waits):
            trace.append(line)
    for lock, start, end, line in shared_intervals:
        if any(
            lock == key and max(start, queued) < min(end, done)
            for key, queued, done in waits
        ):
            if line not in trace:
                trace.append(line)
    return trace


def prepare(root, name, rows, dims, batch, seed, filtered=False, distribution="unique"):
    directory = root / name
    directory.mkdir()
    rng = random.Random(f"{seed}/{name}")
    hot = random.Random(f"{seed}/{name}/hot")
    pool = (
        [[v - 128 for v in hot.randbytes(dims)] for _ in range(64)]
        if distribution != "unique"
        else []
    )

    paths = []
    for first in range(0, rows, batch):
        inserts = {}
        for i in range(first, min(first + batch, rows)):
            # Exactly representable f32 values, including after JSON round-trip.
            vector = [v - 128 for v in rng.randbytes(dims)]
            # Keep the first queries and the final rank-one witness unique.
            # Cycle hot payloads across both filter cohorts and distinct IDs.
            if (
                pool
                and 32 <= i < rows - 1
                and (distribution == "duplicate" or (i + i // 64) % 4 == 0)
            ):
                index = i if distribution == "duplicate" else i // 4
                vector = pool[(index + index // 64) % 64]
            key = f"{name}-{i:09d}"
            inserts[key] = {"label": key, "_embeddings": {name: vector}}
            if filtered:
                inserts[key]["cohort"] = "even" if i % 2 == 0 else "odd"
        path = directory / f"{first:09d}.json"
        path.write_bytes(encoded({"inserts": inserts, "sync_level": "write"}))
        paths.append(path)
    return paths


class Server:
    def __init__(self, args, *, env=None):
        self.env = env
        self.args = args
        self.base = f"http://127.0.0.1:{args.port}/db/v1/tables"
        self.lock = threading.Lock()
        self.phases = {}
        self.admission_blockers = {}
        self.splits = 0
        self.seen_counter = False
        self.leaf_splits = 0
        self.incomplete_split_logs = 0
        self.shutdown_events = []
        self.sequence_floor = None
        self.process = None

    def request(self, path="", data=None, method=None, *, timeout=None):
        req = Request(
            self.base + path,
            data=data,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urlopen(
                req, timeout=self.args.timeout if timeout is None else timeout
            ) as response:
                body = response.read()
        except HTTPError as exc:
            with exc:
                raw = exc.read(65536)
            try:
                parsed = json.loads(raw)
            except (ValueError, UnicodeError):
                parsed = None
            detail = repr(raw[:512])
            if isinstance(parsed, dict):
                for field in ("code", "error"):
                    code = parsed.get(field)
                    if isinstance(code, str) and code:
                        detail = code
                        break
            raise RuntimeError(
                f"{req.get_method()} {path}: HTTP {exc.code}: {detail}"
            ) from exc
        return json.loads(body) if body else {}

    def logs(self, pipe, file):
        with pipe, file.open("a", buffering=1) as log:
            for line in pipe:
                log.write(f"{time.monotonic_ns()} {line}")
                if "antfly_stall_phase " in line:
                    m = re.search(r"batch=(\d+) phase=(\w+)", line)
                    if m:
                        with self.lock:
                            self.phases[int(m[1])] = m[2]
                elif "antfly_stall_admission " in line:
                    m = re.search(r"batch=(\d+) group=(\d+) blocker=(\w+)", line)
                    if m:
                        with self.lock:
                            self.admission_blockers[int(m[1])] = {
                                "group": int(m[2]),
                                "blocker": m[3],
                            }
                elif "antfly_bench_derived_worker_hbc index=build_vec " in line:
                    # Concurrent writers can interleave diagnostic lines. Never
                    # let a partial sample close the child's stdout pipe.
                    fields = dict(re.findall(r"\b(\w+)=(\d+)(?=\s|$)", line))
                    with self.lock:
                        if not {"sequence", "split_leaf_calls"} <= fields.keys():
                            self.incomplete_split_logs += 1
                            continue
                        if (
                            self.sequence_floor is not None
                            and int(fields["sequence"]) > self.sequence_floor
                        ):
                            self.leaf_splits += int(fields["split_leaf_calls"])
                            if "nonroot_split_leaf_calls" in fields:
                                self.seen_counter = True
                                self.splits += int(fields["nonroot_split_leaf_calls"])

    def start(self, *, wait_for_catalog=True):
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", self.args.port))
        command = [
            str(self.args.binary),
            "standalone",
            "--host",
            "127.0.0.1",
            "--port",
            str(self.args.port),
            "--auth",
            "false",
            "--health",
            "false",
            "--data-dir",
            str(self.args.output / "db"),
        ]
        self.started_at = time.monotonic()
        self.process = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            env=dict(
                os.environ if self.env is None else self.env,
                ANTFLY_BENCH_WRITE_STALL_TRACE="1",
                ANTFLY_BENCH_BATCH_PROFILE="1",
            ),
        )
        self.thread = threading.Thread(
            target=self.logs,
            args=(self.process.stdout, self.args.output / "server.log"),
        )
        self.thread.start()
        if wait_for_catalog:
            self.wait(lambda: self.request() is not None, "server startup")

    def stop(self, *, crash=False):
        if self.process is None:
            if crash:
                raise RuntimeError("no synthetic server to interrupt")
            return
        started = time.monotonic()
        event = {"pid": self.process.pid, "running": self.process.poll() is None}
        self.shutdown_events.append(event)
        if event["running"]:
            if crash:
                event["injected"] = "SIGKILL"
                self.process.kill()
                signaled = time.monotonic()
            else:
                self.process.terminate()
        try:
            if not crash and event["running"]:
                # Read counters before wait() reaps the process. A signal
                # failure or an unsupported kernel still uses normal wait.
                final_io = terminal_io(self, started + self.args.timeout)
                if final_io is not None:
                    event["process_io"] = final_io
            code = self.process.wait(
                timeout=max(0, self.args.timeout - (time.monotonic() - started))
            )
            if not event["running"] or code != (-signal.SIGKILL if crash else 0):
                raise RuntimeError(
                    f"server exited unexpectedly at shutdown (code {code})"
                )
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
            raise RuntimeError("graceful shutdown timed out")
        finally:
            event.update(
                seconds=time.monotonic() - started, code=self.process.returncode
            )
            self.thread.join()
            self.process = None
        if crash:
            return signaled

    def wait(self, check, label):
        deadline = time.monotonic() + self.args.timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"server exited during {label}; see server.log")
            try:
                if check():
                    return
            except (URLError, ConnectionError, RuntimeError):
                pass
            time.sleep(0.1)
        raise TimeoutError(label)

    def ready(self, name, rows):
        def check():
            s = self.request(f"/{name}/indexes/{name}").get("status", {})
            dense_ready = (
                s.get("total_indexed") == rows
                and s.get("query_visible_doc_count") == rows
                and s.get("publication", {}).get("complete")
                and s.get("backfill_state") == "ready"
                and not s.get("dense_vector_projection_pending")
                and not s.get("backfill_active")
                and not s.get("dense_publish_pending")
                and not s.get("repair")
            )

            if not dense_ready or not rows or not self.args.filtered:
                return dense_ready
            text = self.request(f"/{name}/indexes/full_text_index_v0")["status"]
            return filter_covers(text, s["dense_replay_target_sequence"], rows)

        self.wait(check, f"{name} searchable at {rows} rows")


def filter_covers(text, target, rows):
    # The insert-only fixture uses a single shard and one shared table WAL.
    return (
        text["replay_applied_sequence"] >= max(target, text["replay_target_sequence"])
        and text["total_indexed"] == rows
    )


def check_serving_response(result, body):
    hits = result.get("responses", [result])[0].get("hits", {}).get("hits")
    if not hits:
        raise RuntimeError("serving query returned zero hits")
    query_filter = json.loads(body).get("filter_query") if body else None
    if query_filter:
        cohort = query_filter["term"]
        if any(
            int(hit["_id"].rsplit("-", 1)[1]) % 2 != (cohort == "odd") for hit in hits
        ):
            raise RuntimeError("filtered query returned a document from another cohort")
    return True


def serving_query(server, body, *, table="serve_vec"):
    result = server.request(f"/{table}/query", body)
    check_serving_response(result, body)
    hits = result.get("responses", [result])[0]["hits"]["hits"]
    ids = [hit["_id"] for hit in hits]
    if len(set(ids)) != len(ids):
        raise RuntimeError("duplicate serving hit")
    profile = result.get("responses", [result])[0].get("profile") or {}
    dense = profile.get("dense_search") or {}
    return dict(
        counters={
            k: v
            for k, v in dense.items()
            if (
                type(v) is int
                and k.startswith(
                    ("hbc_", "resolved_", "native_filter_", "exact_", "route_")
                )
            )
            or k in ("search_route", "route_reason")
        },
        ordered=hashlib.sha256(encoded(ids)).hexdigest(),
        members=[hashlib.sha256(encoded(key)).hexdigest() for key in ids],
    )


def verify_replacement(server, seed, last, baseline, rows, receipt):
    """Probe the replacement itself while a separate client reads its old rows."""
    start = time.monotonic()
    deadline = start + server.args.timeout

    def remaining():
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("replacement did not converge under reads")
        return left

    def lookup(row, scoped, *, targeted=False):
        body = {"embeddings": row["_embeddings"], "indexes": ["build_vec"], "limit": 1}
        if scoped:
            body["filter_query"] = {"ids": [row["label"]]}
        elif "cohort" in row:
            body["filter_query"] = {"field": "cohort", "term": row["cohort"]}
        reply = server.request("/build_vec/query", encoded(body), timeout=remaining())
        hits = reply.get("responses", [reply])[0]["hits"]["hits"]
        if not hits or hits[0]["_id"] != row["label"]:
            stage = (
                "last_ack_targeted"
                if targeted
                else ("continuing_reader" if scoped else "last_ack")
            )
            receipt[stage + "_failure"] = dict(
                hits=len(hits), wrong_top=bool(hits), seconds=time.monotonic() - start
            )
            if not scoped:
                # Keep the original failure even if a later diagnostic succeeds.
                checks = receipt["last_ack_failure"]
                for label, query_filter in (
                    ("targeted", {"ids": [row["label"]]}),
                    ("unfiltered", None),
                    ("repeat", body.get("filter_query")),
                ):
                    probe = dict(body)
                    if query_filter is None:
                        probe.pop("filter_query", None)
                    else:
                        probe["filter_query"] = query_filter
                    try:
                        result = server.request(
                            "/build_vec/query", encoded(probe), timeout=remaining()
                        )
                        found = result.get("responses", [result])[0]["hits"]["hits"]
                        checks[label] = dict(
                            hits=len(found),
                            matched=bool(found) and found[0]["_id"] == row["label"],
                            seconds=time.monotonic() - start,
                        )
                    except Exception as exc:
                        checks[label] = dict(error=type(exc).__name__)
            raise RuntimeError(
                f"replacement {stage} did not return the expected top hit"
            )

    stop = threading.Event()
    first = threading.Event()
    pid = server.process.pid
    receipt.update(pid=pid, deadline_s=server.args.timeout, reads=0, samples=[])

    def read():
        try:
            while not stop.is_set():
                lookup(seed, True)
                receipt["reads"] += 1
                first.set()
                stop.wait(0.5)
        finally:
            first.set()

    with ThreadPoolExecutor(1) as pool:
        reader = pool.submit(read)
        try:
            if not first.wait(server.args.timeout):
                raise TimeoutError("first replacement reader timed out")
            while time.monotonic() - start < server.args.timeout:
                if reader.done():
                    reader.result()
                    raise RuntimeError("replacement reader stopped")
                status = server.request(
                    "/build_vec/indexes/build_vec", timeout=remaining()
                )["status"]
                applied = status["dense_replay_applied_sequence"]
                target = status["dense_replay_target_sequence"]
                frontier = status.get("dense_posting_frontier")
                if frontier is not None:
                    # These values come from one native generation. Do not
                    # compare its clock with a separately sampled status.
                    durable, logical = frontier["durable"], frontier["applied"]
                    if not 0 <= logical <= durable or any(
                        value is not None and not 0 <= value <= logical
                        for value in (
                            frontier.get("searchable"),
                            frontier.get("consolidated"),
                        )
                    ):
                        raise ValueError("inconsistent native posting frontier")
                receipt["samples"].append(
                    dict(
                        seconds=time.monotonic() - start,
                        applied=applied,
                        target=target,
                        rows=status["total_indexed"],
                        posting_frontier=frontier,
                    )
                )
                if applied >= target > baseline and status["total_indexed"] == rows:
                    receipt.setdefault(
                        "dense_caught_up_s", receipt["samples"][-1]["seconds"]
                    )
                    if "cohort" in last:
                        # This single-shard, insert-only fixture indexes every
                        # row in both indexes on the same table WAL. Dense
                        # replay alone says nothing about the cohort bitmap.
                        text = server.request(
                            "/build_vec/indexes/full_text_index_v0", timeout=remaining()
                        )["status"]
                        filter_sample = dict(
                            applied=text["replay_applied_sequence"],
                            target=text["replay_target_sequence"],
                            rows=text["total_indexed"],
                            seconds=time.monotonic() - start,
                        )
                        receipt["samples"][-1]["filter"] = filter_sample
                        if not filter_covers(text, target, rows):
                            time.sleep(min(0.05, remaining()))
                            continue
                        receipt["filter_ready_s"] = filter_sample["seconds"]
                    # Exercise broad routing first so the targeted lookup
                    # cannot warm the last payload or hide a routing miss.
                    lookup(last, False)
                    lookup(last, True, targeted=True)
                    receipt["last_ack_targeted"] = True
                    if server.process.pid != pid or server.process.poll() is not None:
                        raise RuntimeError("replacement process changed")
                    remaining()
                    receipt["last_ack_rank"] = 1
                    return
                time.sleep(0.5)
            raise TimeoutError("replacement did not converge under reads")
        finally:
            stop.set()
            reader.result()


def probe_restart(server, key, query, receipts):
    """Probe all capabilities from process launch, including failed attempts."""
    probes = (
        (
            "catalog",
            "",
            None,
            lambda rows: any(row.get("name") == "serve_vec" for row in rows),
        ),
        (
            "document",
            f"/build_vec/documents/{key}?fields=label",
            None,
            lambda result: result.get("label") == key,
        ),
        (
            "dense",
            "/serve_vec/query",
            query,
            lambda result: check_serving_response(result, query),
        ),
    )
    deadline = server.started_at + server.args.timeout

    def probe(name, path, body, valid):
        record = receipts[name]
        while server.process.poll() is None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                result = server.request(path, body, timeout=min(remaining, 5))
                if valid(result):
                    observed_at = time.monotonic()
                    if observed_at <= deadline:
                        record["first_success_ms"] = (
                            observed_at - server.started_at
                        ) * 1000
                        return
                    error = "response arrived after the restart deadline"
                else:
                    error = "response missing expected data"
            except (OSError, RuntimeError, HTTPException, ValueError) as exc:
                error = str(exc)
            record["errors"][error] = record["errors"].get(error, 0) + 1
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(remaining, 0.1))
        raise TimeoutError(f"restart {name} probe failed")

    with ThreadPoolExecutor(len(probes)) as pool:
        futures = []
        for name, path, body, valid in probes:
            receipts[name] = {"errors": {}, "first_success_ms": None}
            futures.append(pool.submit(probe, name, path, body, valid))
        for future in futures:
            future.result()


def await_ack(future, outstanding, interval=5):
    while True:
        try:
            return future.result(timeout=interval)
        except FutureTimeout:
            if future.done():
                return future.result()
            outstanding()


def exhaustive_recall(paths, queries, phases):
    """Score synthetic L2 hits after timing, including changed rankings."""
    truth = {}
    for samples in phases.values():
        for sample in samples:
            if "_members" in sample:
                i = sample["query_index"]
                if i not in truth:
                    body = json.loads(queries[i])
                    vector = body["embeddings"]["serve_vec"]
                    truth[i] = (
                        vector,
                        sum(x * x for x in vector),
                        body.get("filter_query", {}).get("term"),
                        body["limit"],
                        [],
                        {},
                    )
                truth[i][-1].update(dict.fromkeys(sample["_members"]))
    if truth:
        for path in paths:
            for key, doc in json.loads(path.read_bytes())["inserts"].items():
                v = doc["_embeddings"]["serve_vec"]
                norm = sum(x * x for x in v)
                digest = hashlib.sha256(encoded(key)).hexdigest()
                for q, qnorm, cohort, k, heap, found in truth.values():
                    if cohort is not None and doc["cohort"] != cohort:
                        continue
                    # Inputs are integers. Compare squared distances without
                    # rounding and count only enough ties to fill the cutoff.
                    dot = (
                        math.sumprod(q, v)
                        if hasattr(math, "sumprod")
                        else sum(a * b for a, b in zip(q, v, strict=True))
                    )
                    score = 2 * dot - norm - qnorm
                    if digest in found:
                        found[digest] = score
                    if len(heap) < k:
                        heapq.heappush(heap, score)
                    else:
                        heapq.heappushpop(heap, score)
    result = {}
    for phase, samples in phases.items():
        stats = {}
        for sample in samples:
            hits = sample.pop("_members", None)
            if hits is None:
                continue
            *_, heap, found = truth[sample["query_index"]]
            if not heap or any(found[key] is None for key in hits):
                raise ValueError("hit outside exhaustive cohort")
            cutoff = heap[0]
            strict = sum(found[key] > cutoff for key in hits)
            tied = min(heap.count(cutoff), sum(found[key] == cutoff for key in hits))
            route = sample.get("counters", {}).get("search_route", "unknown")
            row = stats.setdefault(route, dict(responses=0, hits=0, possible=0))
            row["responses"] += 1
            row["hits"] += strict + tied
            row["possible"] += len(heap)
        for row in stats.values():
            row["recall_at_10"] = row["hits"] / row["possible"]
        result[phase] = stats
    return result


def scheduled_profile(samples):
    """Count observed stage timings, including successful reads spanning skipped arrivals."""
    skips = sorted(row["arrival_s"] for row in samples if "latency_ms" not in row)
    stages = {}
    counts = {}
    overlapping = {}
    count = overlap_count = 0
    for row in samples:
        if row.get("error") or "latency_ms" not in row:
            continue
        start = row["arrival_s"] + row.get("dispatch_delay_ms", 0) / 1000
        end = row["arrival_s"] + row["latency_ms"] / 1000
        i = bisect_left(skips, start)
        overlap = i < len(skips) and skips[i] < end
        count += 1
        overlap_count += int(overlap)
        for key, value in row.get("counters", {}).items():
            if type(value) is int and key in (
                "hbc_rerank_read_requests",
                "hbc_rerank_read_mapped_requests",
                "hbc_rerank_vector_block_hits",
                "hbc_rerank_vector_physical_reads",
            ):
                counts.setdefault(key, []).append(value)
            if (
                type(value) is int
                and key.endswith("_ns")
                and not key.startswith("route_estimated_")
            ):
                stages.setdefault(key, []).append(value)
                if overlap:
                    overlapping.setdefault(key, []).append(value)

    def stats(data):
        return {k: dict(count=len(v), **summary(v)) for k, v in sorted(data.items())}

    return dict(
        successes=count,
        spanning_skips=overlap_count,
        stages_ns=stats(stages),
        request_counts=stats(counts),
        spanning_stages_ns=stats(overlapping),
    )


def schedule_reads(
    server,
    queries,
    start,
    stop,
    records,
    read_start,
    arrivals=None,
    expected=None,
    burst=1,
    recall=False,
):
    def read(due, index):
        digest = None
        details = {}
        sent = time.monotonic()
        try:
            observed = serving_query(server, queries[index])
            digest = observed["ordered"]
            if recall:
                details["_members"] = observed["members"]
            if observed.get("counters"):
                details["counters"] = observed["counters"]
            if expected is not None:
                reference = expected[index]
                if isinstance(reference, dict):
                    previous = reference["members"]
                    actual = observed["members"]
                    details.update(
                        count=len(actual),
                        overlap=len(set(previous).intersection(actual)),
                        same_top=actual[0] == previous[0],
                    )
                    reference = reference["ordered"]
                if digest != reference:
                    raise RuntimeError("serving ranking diverged from preload")
            error = None
        except Exception as exc:
            error = str(exc)
        return {
            "arrival_s": due - start,
            "latency_ms": (time.monotonic() - due) * 1000,
            "dispatch_delay_ms": (sent - due) * 1000,
            "query_index": index,
            "ordered_ids_sha256": digest,
            **details,
            "error": error,
        }

    pending = []
    with ThreadPoolExecutor(8) as pool:
        i = 0
        while arrivals is None or i < arrivals:
            due = read_start + (i // burst) / 2
            if stop.wait(max(0, due - time.monotonic())):
                break
            active = []
            for f in pending:
                if f.done():
                    records.append(f.result())
                else:
                    active.append(f)
            pending = active
            if len(pending) == 8:
                records.append(
                    {"arrival_s": due - start, "error": "eight requests outstanding"}
                )
            else:
                pending.append(pool.submit(read, due, i % len(queries)))
            i += 1
        records.extend(f.result() for f in pending)


def server_io(server):
    """Linux task accounting, including children of the server that exited."""
    if sys.platform != "linux" or not isinstance(server.process, subprocess.Popen):
        return None
    try:
        values = Path(f"/proc/{server.process.pid}/io").read_text()
    except OSError:
        return None
    return {
        k: int(v)
        for k, v in (line.split(":") for line in values.splitlines())
        if k in ("read_bytes", "write_bytes", "cancelled_write_bytes")
    }


def observe_idle(server, seconds):
    """Do not poll the server during the quiet period or extend the timed load."""
    before = server_io(server)
    started = time.monotonic()
    try:
        code = server.process.wait(timeout=seconds)
    except subprocess.TimeoutExpired:
        elapsed = time.monotonic() - started
    else:
        raise RuntimeError(f"server exited during idle observation ({code})")
    after = server_io(server)
    return {
        "seconds": elapsed,
        "process_io": {k: after[k] - v for k, v in before.items()}
        if before and after
        else None,
    }


def terminal_io(server, deadline):
    """Linux keeps task accounting for an exited child until the parent reaps it."""
    child = server.process
    if not hasattr(os, "pidfd_open") or not isinstance(child, subprocess.Popen):
        return None
    try:
        fd = os.pidfd_open(child.pid)
        try:
            watcher = select.poll()
            watcher.register(fd, select.POLLIN)
            remaining = min(max(deadline - time.monotonic(), 0), 86400)
            if watcher.poll(math.ceil(remaining * 1000)):
                return server_io(server)
        finally:
            os.close(fd)
    except OSError:
        pass
    return None


def stopped_storage(db):
    """Count regular files once per inode, without warming payloads."""
    seen = set()
    classes = {}
    for path in db.rglob("*"):
        info = path.lstat()
        key = (info.st_dev, info.st_ino)
        if not stat.S_ISREG(info.st_mode) or key in seen:
            continue
        seen.add(key)
        category = {".afpw": "posting_wal", ".afps": "posting_segments"}.get(
            path.suffix, "other"
        )
        bucket = classes.setdefault(
            category, dict(files=0, logical_bytes=0, allocated_bytes=0)
        )
        bucket["files"] += 1
        bucket["logical_bytes"] += info.st_size
        bucket["allocated_bytes"] += info.st_blocks * 512
    return classes


def posting_lifetimes(first, second):
    """Use separate process profiles so reused lock and checkpoint IDs never alias."""
    fields = (
        "published",
        "published_bytes",
        "trimmed_row_bytes",
        "trim_reports",
        "full_rewrites",
        "canceled",
        "failures",
        "incomplete",
    )
    return {k: first["posting"][k] + second["posting"][k] for k in fields}


def database_digest(db):
    digest = hashlib.sha256()
    files = 0
    for path in sorted(db.rglob("*")):
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise ValueError("unexpected entry in synthetic preload")
        if path.is_file():
            files += 1
            digest.update(path.relative_to(db).as_posix().encode() + b"\0")
            with path.open("rb") as stream:
                digest.update(hashlib.file_digest(stream, "sha256").digest())
    if not files:
        raise ValueError("empty synthetic preload")
    return digest.hexdigest()


def read_preload(source, contract, require_rows=False):
    manifest = json.loads((source / "preload.json").read_text())
    if manifest["contract"] != contract:
        raise ValueError("preload binary or input mismatch")
    if (
        require_rows
        and (manifest.get("experiment_settings") or {}).get("POSTING_ROW_DELTAS") != "1"
    ):
        raise ValueError(
            "row scoring requires a preload prepared with POSTING_ROW_DELTAS=1"
        )
    return manifest


def copy_preload(source, dest, contract, *, require_rows=False, receipt=None):
    manifest = read_preload(source, contract, require_rows)
    shutil.copytree(source / "db", dest, symlinks=True)
    observed = database_digest(dest)
    if observed != manifest["sha256"]:
        raise ValueError("preload database mismatch")
    if receipt is not None:
        receipt["preload_experiment_settings"] = manifest.get("experiment_settings")
        receipt["preload_manifest_sha256"] = hashlib.sha256(
            encoded(manifest)
        ).hexdigest()
    return observed


def replacement_queries(paths, filtered):
    """Sample evenly across the preload and new batches, including the last."""
    if len(paths) < 8:
        raise ValueError("replacement waves require at least eight batches")
    count = min(32, len(paths))
    queries = []
    for i in range(count):
        path = paths[i * (len(paths) - 1) // (count - 1)]
        rows = list(json.loads(path.read_bytes())["inserts"].values())
        row = rows[i % len(rows)]
        body = dict(embeddings=row["_embeddings"], indexes=["build_vec"], limit=10)
        if filtered:
            body["filter_query"] = dict(term=row["cohort"], field="cohort")
        queries.append(encoded(body))
    return queries


def replacement_wave(server, queries, rounds, receipt, expected=None):
    """Freeze each completed replacement's own order before consolidation."""

    def lookup(body):
        return serving_query(server, body, table="build_vec")

    if expected is None:
        expected = [lookup(body) for body in queries]
        if any(
            len(hit["members"]) != json.loads(body)["limit"]
            for body, hit in zip(queries, expected)
        ):
            raise ValueError("incomplete replacement baseline")
    receipt["query_sha256"] = hashlib.sha256(
        encoded([json.loads(q) for q in queries])
    ).hexdigest()
    measure_warm(server, queries, expected, rounds, receipt, lookup=lookup)
    return expected


def measure_warm(server, queries, expected, rounds, receipt, *, lookup=None):
    """Use a separate diagnostic so warming cannot change the write schedule."""
    from passage_throughput import distribution, wave

    if len(queries) < 8 or len(queries) != len(expected) or rounds < 1:
        raise ValueError(
            "warm comparison requires a complete preload and at least eight queries"
        )

    profile = json.loads(queries[0]).get("profile", False)
    stage_samples = {1: [], 8: []}
    counters_by_query = [None] * len(queries)

    def search(i):
        observed = lookup(queries[i]) if lookup else serving_query(server, queries[i])
        reference = expected[i]
        if (
            observed["ordered"] != reference["ordered"]
            or len(observed["members"]) != json.loads(queries[i])["limit"]
        ):
            raise ValueError("incomplete or divergent warm ranking")
        if profile:
            counters_by_query[i] = observed["counters"]
        return observed["ordered"]

    def counters():
        return server_io(server) or {}

    # The first pass can include owner activation, checksum validation and
    # page faults. Keep it visible and independent of all measured passes.
    receipt["first_pass"] = wave(search, len(queries), 1, counters)
    receipt["warm"] = []
    samples = {1: [], 8: []}
    for i in range(rounds):
        for width in (1, 8) if i % 2 == 0 else (8, 1):
            measurement = wave(
                search, len(queries), width, counters, samples=samples[width]
            )
            if measurement["ordered"] != receipt["first_pass"]["ordered"]:
                raise ValueError("warm order changed")
            receipt["warm"].append(measurement)
            if profile:
                stage_samples[width].extend(counters_by_query)
    if profile:
        # Counters can nest. Report distributions independently and never
        # substitute a zero for a missing stage.
        receipt["profile_by_width"] = {}
        for width, values in stage_samples.items():
            common = set.intersection(*(set(row) for row in values))
            receipt["profile_by_width"][str(width)] = {
                key: distribution(row[key] for row in values)
                for key in sorted(common)
                if key.endswith("_ns") and all(type(row[key]) is int for row in values)
            }
    receipt["warm_by_width"] = {}
    for width, times in samples.items():
        elapsed = sum(m["seconds"] for m in receipt["warm"] if m["width"] == width)
        receipt["warm_by_width"][str(width)] = dict(
            count=len(times),
            qps=len(times) / elapsed,
            **{k + "_ms": 1000 * v for k, v in distribution(times).items()},
        )


def verify_rows(server, build, serve, args, receipt):
    with (args.output / "restart-progress.jsonl").open("w", buffering=1) as progress:
        for name, paths, count in (
            ("build_vec", build, args.rows + args.preload),
            ("serve_vec", serve, args.preload),
        ):
            server.ready(name, count)
            for path in paths:
                for key, row in json.loads(path.read_bytes())["inserts"].items():
                    actual = server.request(
                        f"/{name}/documents/{key}?fields=label,_embeddings"
                    )
                    if (
                        actual.get("label") != key
                        or actual.get("_embeddings", {}).get(name)
                        != row["_embeddings"][name]
                    ):
                        raise RuntimeError(f"restart vector or label mismatch at {key}")
                    receipt["verified_rows"] += 1
                if receipt["verified_rows"] % 4096 == 0:
                    print(
                        json.dumps({"verified_rows": receipt["verified_rows"]}),
                        file=progress,
                    )


def run(args):
    crash = getattr(args, "crash_after_ack", False)
    root = args.output
    root.mkdir(parents=True, exist_ok=False)
    if args.preload % args.batch or args.rows % args.batch:
        raise ValueError("preload and rows must be divisible by batch size")
    distribution = getattr(args, "payload_distribution", "unique")
    serve = prepare(
        root,
        "serve_vec",
        args.preload,
        args.dims,
        args.batch,
        args.seed,
        args.filtered,
        distribution,
    )
    build = prepare(
        root,
        "build_vec",
        args.preload + args.rows,
        args.dims,
        args.batch,
        args.seed,
        args.filtered,
        distribution,
    )
    first = json.loads(serve[0].read_bytes())["inserts"]
    queries = []
    for row in list(first.values())[:32]:
        query = {
            "embeddings": row["_embeddings"],
            "indexes": ["serve_vec"],
            "limit": 10,
        }
        if getattr(args, "profile_reads", False):
            query["profile"] = True
        if args.filtered:
            query["filter_query"] = {"term": row["cohort"], "field": "cohort"}
        queries.append(encoded(query))
    server = Server(args)
    receipt = {
        "seed": args.seed,
        "dims": args.dims,
        "batch": args.batch,
        "rows": args.rows,
        "preload_per_table": args.preload,
        "filtered": args.filtered,
        "dense_embeddings": args.dense_embeddings,
        "payload_distribution": distribution,
        "source_sharing": os.getenv("ANTFLY_EXPERIMENT_SOURCE_SHARING"),
        "vector_metadata": os.getenv("ANTFLY_EXPERIMENT_VECTOR_METADATA"),
        "read_rate_hz": 2 * getattr(args, "read_burst", 1),
        "read_burst": getattr(args, "read_burst", 1),
        "read_start_after_batches": args.read_start_after_batches,
        "binary": str(args.binary),
        "binary_sha256": None,
        "verified_rows": 0,
        "complete": False,
    }
    with args.binary.open("rb") as stream:
        receipt["binary_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
    source = getattr(args, "from_preload", None)
    prepare_only = getattr(args, "prepare_only", False)
    if source or prepare_only:
        inputs = hashlib.sha256()
        for path in serve + build:
            inputs.update(hashlib.sha256(path.read_bytes()).digest())
        contract = dict(
            binary=receipt["binary_sha256"],
            inputs=inputs.hexdigest(),
            preload=args.preload,
            dense_embeddings=args.dense_embeddings,
        )
        if source:
            receipt["preload_sha256"] = copy_preload(
                source,
                root / "db",
                contract,
                require_rows=getattr(args, "require_row_scoring", False),
                receipt=receipt,
            )
    receipt["experiment_settings"] = {
        k: os.getenv("ANTFLY_EXPERIMENT_" + k)
        for k in (
            "HOT_POSTING_MIB",
            "HOT_ROW_CHUNKS",
            "SOURCE_BASE_FILTER",
            "EXACT_CACHE",
            "VECTOR_READ_PROFILE",
            "SMALL_POSTING_WRITEBACK",
            "PHASE_ADMISSION",
            "SCAN_ROTATION",
            "SCAN_WINDOWS",
            "POSTING_ROW_DELTAS",
            "DENSE_CHECKPOINT_YIELD",
            "CHECKPOINT_DURING_CAPTURE",
            "STORAGE_IO",
            "HYBRID_SNAPSHOT",
            "CONSERVATIVE_EXACT",
            "DEFER_AGE_REPACK",
            "BATCH_ROW_REPACK",
            "DEFER_STATUS_RUN_FLUSH",
            "TRIM_ROW_DELTA",
            "IDLE_ROW_GC",
            "DENSE_APPLY_BUDGET",
            "DEFER_SOURCE_CAPTURE",
        )
    }
    recall = getattr(args, "recall_oracle", False)
    control_reads, reads, latencies = [], [], []
    try:
        server.start()
        for name, paths in (("serve_vec", serve), ("build_vec", build[: len(serve)])):
            if source:
                server.ready(name, args.preload)
                continue
            table = {"num_shards": 1}
            if args.dense_embeddings:
                table["storage"] = {"dense_embeddings": args.dense_embeddings}
            if args.filtered:
                table["schema"] = {
                    "default_type": "row",
                    "document_schemas": {
                        "row": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": True,
                                "properties": {
                                    "cohort": {
                                        "type": "string",
                                        "x-antfly-types": ["keyword"],
                                    }
                                },
                            }
                        }
                    },
                }
            server.request("/" + name, encoded(table))
            server.request(
                f"/{name}/indexes/{name}",
                encoded(
                    {
                        "name": name,
                        "type": "embeddings",
                        "external": True,
                        "dimension": args.dims,
                    }
                ),
            )
            server.ready(name, 0)
            for path in paths:
                server.request(f"/{name}/batch", path.read_bytes())
            server.ready(name, args.preload)
        expected = None
        if prepare_only:
            expected = [serving_query(server, query) for query in queries]
            for reference in expected:
                reference.pop("counters", None)
            server.stop()
            manifest = dict(
                contract=contract,
                experiment_settings=receipt["experiment_settings"],
                sha256=database_digest(root / "db"),
                rankings=expected,
            )
            (root / "preload.json").write_text(json.dumps(manifest, indent=2))
            receipt["preparation_only"] = True
            return
        if source:
            expected = json.loads((source / "preload.json").read_text())["rankings"]
            if not isinstance(expected, list) or len(expected) != len(queries):
                raise ValueError("missing preload rankings")
            receipt["rankings_sha256"] = hashlib.sha256(encoded(expected)).hexdigest()
        if rounds := getattr(args, "warm_only", None):
            measure_warm(server, queries, expected, rounds, receipt)
            server.stop()
            receipt["warm_verified"] = True
            return
        serving_query(server, queries[0])
        stop = threading.Event()
        control_start = time.monotonic()
        schedule_reads(
            server,
            queries,
            control_start,
            stop,
            control_reads,
            control_start,
            len(queries),
            expected=expected,
            burst=receipt["read_burst"],
            recall=recall,
        )
        if any(r["error"] for r in control_reads):
            raise RuntimeError(
                "serving-only control failed or missed a scheduled arrival"
            )
        initial = server.request("/build_vec/indexes/build_vec")["status"]
        with server.lock:
            server.sequence_floor = initial["dense_replay_applied_sequence"]
        # Exclude preload, control probes, idle and restart scans.
        scoring_log = root / "server.log"
        scoring_start = scoring_log.stat().st_size if scoring_log.exists() else 0
        before = server_io(server)
        start = time.monotonic()
        with ThreadPoolExecutor(1) as scheduler:
            reader = None
            try:
                with (
                    ThreadPoolExecutor(1) as pool,
                    (root / "writes.jsonl").open("w", buffering=1) as events,
                ):
                    for i, path in enumerate(build[len(serve) :]):
                        if not crash and i == args.read_start_after_batches:
                            read_start = time.monotonic()
                            receipt["read_start_elapsed_s"] = read_start - start
                            reader = scheduler.submit(
                                schedule_reads,
                                server,
                                queries,
                                start,
                                stop,
                                reads,
                                read_start,
                                expected=expected,
                                burst=receipt["read_burst"],
                                recall=recall,
                            )
                        body = path.read_bytes()
                        key = "build_vec-" + path.stem
                        token = int.from_bytes(
                            hashlib.sha256(key.encode()).digest()[:8], "big"
                        )
                        sent = time.monotonic()

                        def record(event, *, observed=None, **extra):
                            print(
                                json.dumps(
                                    dict(
                                        batch=token,
                                        first_key=key,
                                        event=event,
                                        elapsed_ms=(
                                            (
                                                time.monotonic()
                                                if observed is None
                                                else observed
                                            )
                                            - sent
                                        )
                                        * 1000,
                                        **extra,
                                    )
                                ),
                                file=events,
                            )

                        record("dispatch")
                        future = pool.submit(server.request, "/build_vec/batch", body)
                        try:

                            def outstanding():
                                with server.lock:
                                    phase = server.phases.get(
                                        token, "no correlated server phase observed"
                                    )
                                    admission = server.admission_blockers.get(token)
                                record(
                                    "outstanding",
                                    phase=phase,
                                    last_admission_blocker=admission,
                                )

                            await_ack(future, outstanding)
                        except Exception as exc:
                            with server.lock:
                                receipt["failed_write"] = {
                                    "batch": token,
                                    "first_key": key,
                                    "elapsed_ms": (time.monotonic() - sent) * 1000,
                                    "last_phase": server.phases.get(token),
                                    "last_admission_blocker": server.admission_blockers.get(
                                        token
                                    ),
                                    "error": str(exc),
                                }
                            record("error", error=str(exc))
                            raise
                        acknowledged = time.monotonic()
                        if crash and i + 1 == args.rows // args.batch:
                            # No status request, drain or orderly shutdown may
                            # advance the replay boundary before this signal.
                            signaled = server.stop(crash=True)
                            receipt["crash_after_ack_ms"] = (
                                signaled - acknowledged
                            ) * 1000
                        latencies.append((acknowledged - sent) * 1000)
                        record("ack", observed=acknowledged)
                        if latencies[-1] >= receipt.get("worst_write", {}).get(
                            "latency_ms", -1
                        ):
                            with server.lock:
                                receipt["worst_write"] = {
                                    "batch": token,
                                    "first_key": key,
                                    "latency_ms": latencies[-1],
                                    "last_phase": server.phases.get(token),
                                    "last_admission_blocker": server.admission_blockers.get(
                                        token
                                    ),
                                }
                last_ack = time.monotonic()
                if crash:
                    server.start(wait_for_catalog=False)
                    receipt["restart_probes"] = {}
                    last = next(
                        reversed(json.loads(build[-1].read_bytes())["inserts"].values())
                    )
                    probe_restart(
                        server, last["label"], queries[0], receipt["restart_probes"]
                    )
                    seed = next(
                        iter(json.loads(build[0].read_bytes())["inserts"].values())
                    )
                    receipt["post_crash_replacement"] = {}
                    verify_replacement(
                        server,
                        seed,
                        last,
                        initial["dense_replay_applied_sequence"],
                        args.preload + args.rows,
                        receipt["post_crash_replacement"],
                    )
                    verify_rows(server, build, serve, args, receipt)
                    server.stop()
                    # This is a durability test only. Never certify the
                    # sustained-serving gate with a restarted process.
                    receipt["crash_recovery_verified"] = True
                    return
                if getattr(args, "stop_after_ack", False):
                    # Drain scheduled HTTP traffic, then stop during replay.
                    # A timing diagnostic can never certify convergence.
                    stop.set()
                    if reader is not None:
                        reader.result()
                        reader = None
                    status = server.request("/build_vec/indexes/build_vec")["status"]
                    receipt["shutdown_probe"] = {
                        "seconds_after_ack": time.monotonic() - last_ack,
                        "indexed": status["total_indexed"],
                        "applied": status["dense_replay_applied_sequence"],
                        "target": status["dense_replay_target_sequence"],
                    }
                    server.stop()
                    return
                # Preserve measured ingestion even if a subsequent probe fails.
                receipt["ingest_rows_per_s"] = args.rows / (last_ack - start)
                if getattr(args, "verify_replacement", False):
                    seed = next(
                        iter(json.loads(build[0].read_bytes())["inserts"].values())
                    )
                    last = next(
                        reversed(json.loads(build[-1].read_bytes())["inserts"].values())
                    )
                    receipt["continued_read_replacement"] = {}
                    verify_replacement(
                        server,
                        seed,
                        last,
                        initial["dense_replay_applied_sequence"],
                        args.preload + args.rows,
                        receipt["continued_read_replacement"],
                    )
                server.ready("build_vec", args.preload + args.rows)
                ready = time.monotonic()
                after = server_io(server)
                if before and after:
                    receipt["replacement_process_io"] = {
                        k: after[k] - v for k, v in before.items()
                    }
            finally:
                stop.set()
                if reader is not None:
                    reader.result()
        with server.lock:
            receipt.update(
                nonroot_splits=server.splits if server.seen_counter else None,
                measured_leaf_splits=server.leaf_splits,
                incomplete_split_logs=server.incomplete_split_logs,
            )
        scoring_end = scoring_log.stat().st_size if scoring_log.exists() else 0
        receipt.update(
            write_ms=summary(latencies),
            acknowledged_batches=len(latencies),
            catchup_after_last_ack_s=ready - last_ack,
            first_write_to_searchable_s=ready - start,
        )
        final = server.request("/build_vec/indexes/build_vec")["status"]
        # Older releases expose total split calls. For an insert-only run with
        # the same already-internal root, a measured leaf split is non-root.
        receipt["stable_internal_root"] = (
            initial["total_nodes"] > 1
            and final["total_nodes"] > initial["total_nodes"]
            and initial["root_node"] == final["root_node"]
        )
        replacement_rounds = getattr(args, "replacement_warm", 0)
        if replacement_rounds:
            probes = replacement_queries(build, args.filtered)
            waves = receipt["replacement_waves"] = {"before_idle": {}}
            frozen = replacement_wave(
                server, probes, replacement_rounds, waves["before_idle"]
            )
        if seconds := getattr(args, "idle_seconds", 0):
            receipt["idle_after_catchup"] = observe_idle(server, seconds)
            # Recheck the final vector and its scope after optional publication.
            receipt["after_idle_replacement"] = {}
            verify_replacement(
                server,
                seed,
                last,
                initial["dense_replay_applied_sequence"],
                args.preload + args.rows,
                receipt["after_idle_replacement"],
            )
            if replacement_rounds:
                waves["after_idle"] = {}
                replacement_wave(
                    server, probes, replacement_rounds, waves["after_idle"], frozen
                )
        server.stop()
        receipt["storage_at_shutdown"] = stopped_storage(root / "db")
        restart_offset = None
        # Lock IDs may be reused by the restarted process.
        if (root / "server.log").is_file():
            with (root / "server.log").open() as stream:
                receipt["checkpoint_profile"] = checkpoint_profile(stream)
                restart_offset = stream.tell()
                stream.seek(0)
                receipt["source_catalog_profile"] = source_catalog_profile(stream)
        if scoring_end > scoring_start:
            with scoring_log.open("rb") as stream:
                stream.seek(scoring_start)
                receipt["build_row_cache"] = row_cache(
                    line.decode(errors="replace")
                    for line in stream
                    if b"antfly_bench_row_scoring" in line
                    and stream.tell() <= scoring_end
                )
        server.start(wait_for_catalog=False)
        receipt["restart_probes"] = {}
        last_batch = json.loads(build[-1].read_bytes())["inserts"]
        probe_restart(
            server, next(reversed(last_batch)), queries[0], receipt["restart_probes"]
        )
        verify_rows(server, build, serve, args, receipt)
        if replacement_rounds:
            waves["after_restart"] = {}
            replacement_wave(server, probes, 1, waves["after_restart"], frozen)
        if not (
            receipt["nonroot_splits"]
            or (
                receipt["nonroot_splits"] is None
                and receipt["stable_internal_root"]
                and receipt["measured_leaf_splits"]
            )
        ):
            raise RuntimeError(
                "no measured non-root build-index splits; check instrumentation and workload size"
            )
        if not reads or any(r["error"] for r in reads):
            raise RuntimeError("serving read failed or missed its scheduled arrival")
        server.stop()
        receipt["storage_after_restart"] = stopped_storage(root / "db")
        if restart_offset is not None:
            with (root / "server.log").open() as stream:
                stream.seek(restart_offset)
                receipt["restart_checkpoint_profile"] = checkpoint_profile(stream)
            receipt["posting_lifetimes"] = posting_lifetimes(
                receipt["checkpoint_profile"], receipt["restart_checkpoint_profile"]
            )
        if getattr(args, "require_row_scoring", False):
            check_row_cache(
                receipt.get("build_row_cache", dict(leaves=0, resident=0)),
                receipt["experiment_settings"].get("HOT_ROW_CHUNKS") == "1",
            )
        receipt["complete"] = True
    except Exception as exc:
        receipt["error"] = str(exc)
        raise
    finally:
        try:
            server.stop()
        finally:
            if isinstance(server.shutdown_events, list):
                receipt["shutdown_events"] = server.shutdown_events
            peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
            receipt["peak_server_rss_bytes"] = (
                peak if sys.platform == "darwin" else peak * 1024
            )
            receipt["acknowledged_batches"] = len(latencies)
            receipt["write_ms"] = summary(latencies)
            oracle_failure = None
            if recall:
                try:
                    receipt["exhaustive_l2"] = exhaustive_recall(
                        serve,
                        queries,
                        {"serving_only": control_reads, "during_build": reads},
                    )
                except Exception as exc:
                    oracle_failure = exc
                    receipt["oracle_error"] = str(exc)
                    receipt.setdefault("error", "exhaustive recall verification failed")
                    for sample in (*control_reads, *reads):
                        sample.pop("_members", None)
            (root / "reads.jsonl").write_text(
                "".join(
                    json.dumps(r) + "\n"
                    for r in sorted(reads, key=lambda x: x["arrival_s"])
                )
            )
            receipt["read_ms"] = summary(
                [r["latency_ms"] for r in reads if not r["error"]]
            )
            for name, samples in (
                ("serving_only", control_reads),
                ("during_build", reads),
            ):
                receipt[name] = {
                    "arrivals": len(samples),
                    "profile": scheduled_profile(samples),
                    "errors": sum(
                        bool(r["error"]) and "latency_ms" in r for r in samples
                    ),
                    "skipped": sum("latency_ms" not in r for r in samples),
                    "success_ms": summary(
                        [r["latency_ms"] for r in samples if not r["error"]]
                    ),
                }
            (root / "serving-only-reads.jsonl").write_text(
                "".join(
                    json.dumps(r) + "\n"
                    for r in sorted(control_reads, key=lambda x: x["arrival_s"])
                )
            )
            for key in ("worst_write", "failed_write"):
                if write := receipt.get(key):
                    write["trace"] = write_trace(root / "server.log", write["batch"])
            wire_failed = False
            if (root / "server.log").is_file():
                with (root / "server.log").open() as stream:
                    receipt["runtime_wire_failures"] = runtime_wire_failures(stream)
                    wire_failed = any(receipt["runtime_wire_failures"].values())
                    stream.seek(0)
                    checkpoints = [
                        {
                            k: int(v) if v.isdecimal() else v
                            for k, v in re.findall(r"(\w+)=(\w+)", line)
                        }
                        for line in stream
                        if "antfly_bench_source_sharing " in line
                    ]
                receipt["sharing_checkpoints"] = [
                    c
                    for c in checkpoints
                    if all(
                        isinstance(c.get(k), int) for k in ("rows", "directory_bytes")
                    )
                ]
                receipt["incomplete_sharing_logs"] = len(checkpoints) - len(
                    receipt["sharing_checkpoints"]
                )
            budgets = {
                metric: limit
                for metric in LATENCY_METRICS
                if (limit := getattr(args, metric + "_ms")) is not None
            }
            receipt["latency_budgets_ms"] = budgets
            failures = check_budgets(receipt, budgets)
            receipt["latency_budget_failures"] = failures
            otherwise_complete = receipt["complete"] or receipt.get(
                "warm_verified", False
            )
            if wire_failed:
                receipt["complete"] = False
                receipt.setdefault(
                    "error", "runtime status or catch-up missing required field"
                )
            if oracle_failure is not None:
                receipt["complete"] = False
            if failures:
                receipt["complete"] = False
                receipt.setdefault(
                    "error", "latency budget exceeded or measurement missing"
                )
            (root / "summary.json").write_text(json.dumps(receipt, indent=2) + "\n")
            if oracle_failure is not None and sys.exc_info()[0] is None:
                raise oracle_failure
            if wire_failed and sys.exc_info()[0] is None:
                raise RuntimeError(receipt["error"])
            if otherwise_complete and failures:
                raise RuntimeError(f"latency budget failure: {failures}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary", required=True, type=lambda p: Path(p).resolve(strict=True)
    )
    parser.add_argument("--output", required=True, type=lambda p: Path(p).resolve())
    origin = parser.add_mutually_exclusive_group()
    origin.add_argument(
        "--prepare-only", action="store_true", help="Stop after building both tables"
    )
    origin.add_argument(
        "--from-preload", type=Path, help="Copy a stopped, verified synthetic preload"
    )
    parser.add_argument("--port", type=int, default=19836)
    parser.add_argument("--preload", type=int, default=4096)
    parser.add_argument("--rows", type=int, default=16384)
    parser.add_argument("--batch", type=int, default=128)
    parser.add_argument("--dims", type=int, default=768)
    parser.add_argument(
        "--filtered",
        action="store_true",
        help="Filter dense queries to alternating indexed cohorts",
    )
    parser.add_argument("--dense-embeddings", choices=("primary_lsm", "vector_store"))
    parser.add_argument(
        "--verify-replacement",
        action="store_true",
        help="Verify same-process catch-up and last-write rank while the replacement serves reads",
    )
    parser.add_argument(
        "--payload-distribution",
        choices=("unique", "mixed", "duplicate"),
        default="unique",
    )
    parser.add_argument(
        "--recall-oracle",
        action="store_true",
        help="Compute exhaustive synthetic L2 recall after timing",
    )
    parser.add_argument("--seed", type=int, default=721)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--stop-after-ack", action="store_true")
    origin.add_argument(
        "--crash-after-ack",
        action="store_true",
        help="SIGKILL this synthetic child immediately after the last acknowledgement and verify recovery",
    )
    parser.add_argument("--profile-reads", action="store_true")
    parser.add_argument(
        "--require-row-scoring",
        action="store_true",
        help="Require the selected native row scoring path during insertion and catch-up",
    )
    parser.add_argument("--read-burst", type=int, choices=(1, 8), default=1)
    parser.add_argument("--read-start-after-batches", type=int, default=0)
    for metric in LATENCY_METRICS:
        parser.add_argument("--" + metric.replace("_", "-") + "-ms", type=float)
    parser.add_argument(
        "--warm-only",
        type=int,
        metavar="ROUNDS",
        help="Measure repeated single and eight-caller waves from a verified preload without ingesting",
    )
    parser.add_argument(
        "--replacement-warm",
        type=int,
        metavar="ROUNDS",
        help="Check ranked replacement queries before and after idle and across restart",
    )
    parser.add_argument(
        "--idle-seconds",
        type=int,
        default=0,
        help="Observe background consolidation after the timed schedule and before shutdown",
    )
    args = parser.parse_args()
    if args.replacement_warm is not None and (
        args.replacement_warm < 1 or not args.idle_seconds or args.stop_after_ack
    ):
        parser.error(
            "replacement warm waves require positive rounds and an idle interval"
        )
    if args.idle_seconds < 0 or (
        args.idle_seconds and (not args.verify_replacement or args.prepare_only)
    ):
        parser.error(
            "idle observation requires a positive duration and a replacement trial"
        )
    if args.warm_only is not None and (
        args.warm_only < 1
        or not args.from_preload
        or args.stop_after_ack
        or args.verify_replacement
        or args.recall_oracle
    ):
        parser.error(
            "warm-only needs a positive round count and --from-preload without lifecycle or recall options"
        )
    for metric in LATENCY_METRICS:
        limit = getattr(args, metric + "_ms")
        if limit is not None and not (math.isfinite(limit) and limit > 0):
            parser.error("latency budgets must be finite positive milliseconds")
    if args.warm_p95_ms is not None and not args.warm_only:
        parser.error("warm-p95-ms requires warm-only")
    if args.crash_after_ack and (args.verify_replacement or args.stop_after_ack):
        parser.error("crash recovery requires a separate trial")
    if args.require_row_scoring and (
        not args.from_preload
        or not args.profile_reads
        or args.warm_only
        or args.prepare_only
        or args.crash_after_ack
        or args.stop_after_ack
        or os.getenv("ANTFLY_BENCH_METRICS") != "1"
    ):
        parser.error(
            "--require-row-scoring needs a profiled ingestion run with --from-preload and ANTFLY_BENCH_METRICS=1"
        )
    if args.stop_after_ack and (args.verify_replacement or args.prepare_only):
        parser.error("shutdown diagnosis requires a separate write trial")
    if min(args.rows, args.preload, args.batch, args.dims, args.timeout) < 1:
        parser.error("counts, dimension, and timeout must be positive")
    if not 0 <= args.read_start_after_batches < args.rows // args.batch:
        parser.error("read start must precede the final measured batch")
    run(args)
