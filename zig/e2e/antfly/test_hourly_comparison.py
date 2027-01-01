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

"""Paired #2164 measurements. The release suite separately verifies native proofs."""

import json
import os
import platform
import re
import selectors
import shutil
import socket
import subprocess
import time
from bisect import bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from pathlib import Path
from threading import Barrier, Event, Lock

import pytest
import requests
from conftest import comparison_progress, data_control_tick_ms, finish_create_table
from test_hourly_statement import (
    recovery_evidence,
    ADMISSION_MISS_FIELDS,
    CATALOG_CLOCKS,
    COMMIT_FIELDS,
    ROUTE_FIELDS,
    acquisition_profile,
    activation_observation,
    fresh_roster,
    admission_wait_counts,
    admission_wait_samples,
    alignment_counts,
    confirm_batch,
    execution_timings,
    check_execution_clocks,
    temporal_coverage,
    measured_log_lines,
    measured_log_records,
    failure_category,
    fence_profile,
    fold_profile,
    fold_records,
    exact_hourly_total,
    histogram_errors,
    hourly_buckets,
    hourly_query_result,
    shard_proof_error,
    scan_route,
    valid_instant,
    hourly_config,
    hourly_documents,
    hourly_fields,
    hourly_query,
    hourly_resources,
    nearest_rank,
    percentile_99_ms,
    require_retirement,
    slow_operation_summary,
    statement_phase_bins,
    write_phase_bins,
)


class HostActivity:
    """Reject overlapping compilers and active Antfly workloads, excluding the fixture."""

    def __init__(self, server):
        self.server = server
        self.ticks = os.sysconf("SC_CLK_TCK") if platform.system() == "Linux" else None
        self.previous = None
        self.compilers = {}
        self.competitors = {}
        self.failures = Counter()
        self.samples = 0
        self.longest_gap = 0.0

    @contextmanager
    def monitoring(self, current_batch, *, interval=1.0):
        """Independently sample even during a slow write or a slow disk walk."""
        stop = Event()

        def monitor():
            while not stop.wait(interval):
                self.sample(current_batch())

        self.sample(current_batch())
        # The fixture pool's size and the serial controls are intentional.
        # This task must neither occupy a reader slot nor queue behind it.
        with ThreadPoolExecutor(1, thread_name_prefix="host-sample") as pool:
            probe = pool.submit(monitor)
            try:
                yield
            finally:
                stop.set()
                probe.result()
                self.sample(current_batch())

    def _competitor_clock(self, pid, clock):
        if self.ticks is None:
            return pid, cpu_seconds(clock)
        # Linux ps truncates CPU time to whole seconds. Read only other
        # Antfly clocks, keyed by start ticks so PID reuse cannot hide work.
        raw = Path(f"/proc/{pid}/stat").read_bytes()
        if not raw.startswith(f"{pid} (antfly) ".encode()):
            raise ValueError("process changed during probe")
        stat = raw.split()
        # Fields 14, 15 and 22 are utime, stime and starttime.
        return (pid, int(stat[21])), int(stat[13]) + int(stat[14])

    def sample(self, batch):
        # Never collect command arguments or persist process identifiers.
        fixture = {
            proc.pid: proc
            for proc in (self.server.data_proc, self.server.metadata_proc)
            if proc is not None
        }
        try:
            rows = subprocess.check_output(
                ["ps", "-A", "-o", "pid=,time=,comm="], text=True, timeout=10
            )
        except (OSError, subprocess.SubprocessError, UnicodeError):
            self.failures["process_list"] += 1
            return
        now = time.monotonic_ns()
        compilers = 0
        others = {}
        seen = set()
        issue = None if rows.strip() else "empty_listing"
        for line in rows.splitlines():
            fields = line.split(None, 2)
            if len(fields) != 3 or not fields[0].isdecimal():
                if line.strip():
                    issue = "malformed_listing"
                continue
            pid, clock, path = fields
            pid = int(pid)
            name = Path(path.strip()).name
            if name == "zig":
                compilers += 1
            elif pid in fixture:
                # Popen identifies the fixture even with a renamed binary.
                seen.add(pid)
            elif name == "antfly":
                try:
                    key, value = self._competitor_clock(pid, clock)
                    if not 0 <= value < float("inf"):
                        raise ValueError("invalid process clock")
                    others[key] = value
                except (AssertionError, IndexError, OSError, ValueError):
                    issue = "competitor_clock"
        if compilers:
            self.compilers[batch] = compilers

        # Both children should appear while the fixture is running. Check
        # liveness only on a miss, since startup and teardown can race ps.
        if (
            not issue
            and len(fixture) == 2
            and seen != fixture.keys()
            and all(proc.poll() is None for proc in fixture.values())
        ):
            issue = "missing_fixture"
        if issue:
            self.failures[issue] += 1
            return

        self.samples += 1
        if self.previous is not None:
            start, before = self.previous
            seconds = (now - start) / 1e9
            self.longest_gap = max(self.longest_gap, seconds)
            # Idle local servers are common. Require a measured CPU increase
            # totaling at least a quarter core, with a floor for short samples.
            # A process first appearing after the baseline can consume
            # a complete interval of CPU and exit before the next probe.
            cpu = sum(
                max(value - before.get(pid, 0), 0) for pid, value in others.items()
            )
            if self.ticks is not None:
                cpu /= self.ticks
            if cpu >= max(0.05, seconds / 4):
                self.competitors[batch] = dict(cpu_seconds=cpu, wall_seconds=seconds)
        self.previous = now, others


def host_fixture():
    from types import SimpleNamespace

    return SimpleNamespace(
        data_proc=SimpleNamespace(pid=4, poll=lambda: None),
        metadata_proc=SimpleNamespace(pid=5, poll=lambda: None),
    )


def test_comparison_detects_competing_workloads(monkeypatch):
    def processes(args, *, text, timeout):
        assert args == ["ps", "-A", "-o", "pid=,time=,comm="] and text and timeout
        return (
            "  1 00:11.00 zig\n2 0:00 /nix/store/a/bin/zig\n3 0:01 ziggy\n"
            f"4 00:{batch * 9} zig-out/bin/antfly\n"
            f"5 00:{batch * 7} antfly\n"
            "6 2-02:05:40 /idle server/antfly\n"
            f"7 00:0{batch // 2} /other/antfly\n"
        )

    monkeypatch.setattr(platform, "system", lambda: "Darwin")
    monkeypatch.setattr(subprocess, "check_output", processes)
    monkeypatch.setattr(time, "monotonic_ns", lambda: batch * 2_000_000_000)
    activity = HostActivity(host_fixture())
    for batch in range(3):
        activity.sample(batch)
    assert activity.compilers == {0: 2, 1: 2, 2: 2}
    assert activity.competitors == {2: dict(cpu_seconds=1, wall_seconds=2)}


def test_host_monitor_linux_counts_ticks_across_pid_reuse(monkeypatch):
    monkeypatch.setattr(platform, "system", lambda: "Linux")
    monkeypatch.setattr(os, "sysconf", lambda name: 100)
    activity = HostActivity(host_fixture())

    def processes(*args, **kwargs):
        return f"4 01:40 antfly\n5 00:10 antfly\n6 0:0{int(batch == 1)} antfly"

    def stat(path):
        assert path == Path("/proc/6/stat")
        values = ["S"] + ["0"] * 19
        # Crossing one displayed second costs only a single tick. A new
        # process at the same PID then consumes 0.7s before its first tick
        # on the whole-second ps clock.
        user, system, start = [(99, 0, 5), (99, 1, 5), (20, 50, 6)][batch]
        values[11], values[12], values[19] = map(str, (user, system, start))
        return ("6 (antfly) " + " ".join(values)).encode()

    monkeypatch.setattr(subprocess, "check_output", processes)
    monkeypatch.setattr(Path, "read_bytes", stat)
    monkeypatch.setattr(time, "monotonic_ns", lambda: batch * 1_000_000_000)
    for batch in range(3):
        activity.sample(batch)
    assert not activity.failures and activity.samples == 3
    assert activity.competitors == {2: dict(cpu_seconds=0.7, wall_seconds=1)}


def test_host_monitor_records_disappearing_linux_process(monkeypatch):
    monkeypatch.setattr(platform, "system", lambda: "Linux")
    activity = HostActivity(host_fixture())
    rows = "4 01:40 antfly\n5 00:10 antfly\n6 00:00 antfly\n7 00:00 zig"
    monkeypatch.setattr(subprocess, "check_output", lambda *a, **kw: rows)

    def exited(path):
        raise FileNotFoundError

    monkeypatch.setattr(Path, "read_bytes", exited)
    activity.sample(1)
    assert activity.failures == {"competitor_clock": 1}
    assert activity.samples == 0 and activity.compilers == {1: 1}


def test_host_monitor_preserves_evidence_across_failed_probes(monkeypatch):
    monkeypatch.setattr(platform, "system", lambda: "Darwin")
    activity = HostActivity(host_fixture())
    both = "4 00:00 antfly\n5 00:00 antfly"
    listings = [both, both + "\n8 00:01 antfly", "", "4 00:00 antfly", None, both]

    def processes(*args, **kwargs):
        if listings[batch] is None:
            raise subprocess.TimeoutExpired("ps", 10)
        return listings[batch]

    monkeypatch.setattr(subprocess, "check_output", processes)
    monkeypatch.setattr(time, "monotonic_ns", lambda: batch * 1_000_000_000)
    for batch in range(len(listings)):
        activity.sample(batch)
    assert activity.samples == 3 and activity.longest_gap == 4
    assert activity.competitors == {1: dict(cpu_seconds=1, wall_seconds=1)}
    assert activity.failures == {
        "empty_listing": 1,
        "missing_fixture": 1,
        "process_list": 1,
    }


def test_host_monitor_skips_fixture_check_during_start_and_stop(monkeypatch):
    server = host_fixture()
    metadata = server.metadata_proc
    server.metadata_proc = None
    activity = HostActivity(server)
    monkeypatch.setattr(subprocess, "check_output", lambda *a, **kw: "4 00:00 antfly")
    activity.sample(0)
    metadata.poll = lambda: 0
    server.metadata_proc = metadata
    activity.sample(1)
    assert not activity.failures and activity.samples == 2


def test_host_monitor_catches_new_process_without_writer_or_sampler_progress(
    monkeypatch,
):
    observed = Event()
    monkeypatch.setattr(platform, "system", lambda: "Darwin")
    activity = HostActivity(host_fixture())

    def processes(*args, **kwargs):
        if activity.previous is None:
            return "4 01:40 antfly\n5 00:10 antfly"
        observed.set()
        return "4 02:40 antfly\n5 00:10 antfly\n6 0:02.00 /new/bin/antfly"

    monkeypatch.setattr(subprocess, "check_output", processes)
    monkeypatch.setattr(
        time, "monotonic_ns", lambda: (activity.samples + 1) * 1_000_000_000
    )
    with activity.monitoring(lambda: 3, interval=0.005):
        assert observed.wait(5)
    assert activity.competitors == {3: dict(cpu_seconds=2, wall_seconds=1)}
    assert activity.samples >= 3 and activity.longest_gap == 1


def test_host_monitor_propagates_failed_probe(monkeypatch):
    activity = HostActivity(host_fixture())
    failed = Event()

    def sample(batch):
        if activity.samples:
            failed.set()
            raise RuntimeError("probe")
        activity.samples += 1

    monkeypatch.setattr(activity, "sample", sample)
    with pytest.raises(RuntimeError, match="probe"):
        with activity.monitoring(lambda: 0, interval=0.005):
            assert failed.wait(5)


def require_disk_headroom(root):
    # The default proportional disk safety floor is capped at 16 GiB.
    # Leave four additional GiB for growth and competing processes.
    free = shutil.disk_usage(root).free
    assert free >= 20 << 30, f"Insufficient fixture disk headroom ({free} bytes)"
    return free


def observe_worker_io(line, counts):
    """Use threshold-zero controls to check timing coverage across linked units."""
    start = line.find(b'{"event":"slow_operation"')
    if start < 0:
        return
    try:
        event = json.loads(line[start:])
    except (ValueError, RecursionError):
        return
    op = event.get("operation")
    if op in ("statement_admission", "ranked_execution"):
        fields = (
            "reader_route_ns",
            "reader_prefix_ns",
            "reader_validation_ns",
            "reader_release_ns",
        )
    elif op in ("consensus_apply", "consensus_projection", "replay"):
        fields = (
            "wal_lock_ns",
            "wal_append_ns",
            "append_open_ns",
            "append_position_ns",
            "append_write_ns",
            "append_end_ns",
            "append_fsync_ns",
            "append_close_ns",
        )
    else:
        return
    counts[op] += 1
    for name in fields:
        value = event.get(name)
        if type(value) is int and 0 < value < 2**64:
            counts[op + "_" + name] += value
            counts[op + "_" + name + "_samples"] += 1


def test_worker_io_coverage_is_numeric_and_bounded():
    counts = Counter()
    observe_worker_io(
        b'{"event":"slow_operation","operation":"consensus_apply","wal_append_ns":12,"wal_lock_ns":true,"append_fsync_ns":-1}',
        counts,
    )
    observe_worker_io(
        b'{"event":"slow_operation","operation":"statement_admission","reader_route_ns":212,"reader_prefix_ns":12,"wal_append_ns":100}',
        counts,
    )
    assert counts == {
        "statement_admission": 1,
        "statement_admission_reader_route_ns": 212,
        "statement_admission_reader_route_ns_samples": 1,
        "statement_admission_reader_prefix_ns": 12,
        "statement_admission_reader_prefix_ns_samples": 1,
        "consensus_apply": 1,
        "consensus_apply_wal_append_ns": 12,
        "consensus_apply_wal_append_ns_samples": 1,
    }


_RETIREMENT = re.compile(
    r"statement_retirement statement_id=([0-9]{39}) "
    r"outcome=(background|deferred_duplicate|inline_capacity|inline_duplicate|inline_submission_failed|inline_unsupported) "
    r"occupied=([0-9]{1,2}) capacity=([0-9]{1,2})"
)


def paired_write_summary(lines):
    """Join one retirement attempt to one verified write and commit, in constant space."""
    attempt = commit_id = None
    attempts = commits = 0

    def records():
        nonlocal attempt, commit_id, attempts, commits
        for line in lines:
            if line.startswith("statement_retirement "):
                attempts += 1
                attempt = _RETIREMENT.fullmatch(line.rstrip("\r\n"))
            elif '"transaction_commit"' in line:
                pos = line.find('{"event":')
                if pos >= 0:
                    try:
                        event = json.loads(line[pos:])
                    except (ValueError, RecursionError):
                        continue
                    if (
                        event.get("event") == "slow_operation"
                        and event.get("operation") == "transaction_commit"
                    ):
                        commits += 1
                        commit_id = event.get("statement_id")
            yield line

    result = slow_operation_summary(records(), pair_commit=True)
    commit = result.get("transaction_commit", {})
    if (
        not commit.get("matched_write")
        or commits != 1
        or attempts != 1
        or not attempt
        or int(attempt[1]) != commit_id
    ):
        return result
    outcome = attempt[2]
    occupied, capacity = int(attempt[3]), int(attempt[4])
    if not 0 <= occupied <= capacity <= 64:
        return result
    if outcome == "inline_capacity" and (not capacity or occupied != capacity):
        return result
    if outcome in ("inline_duplicate", "deferred_duplicate") and not capacity:
        return result
    if (
        outcome in ("background", "inline_submission_failed")
        and capacity
        and occupied == capacity
    ):
        return result
    if outcome == "inline_unsupported" and capacity:
        return result
    # Only the bounded fields leave this window. A missing observation is
    # distinct from zero occupied slots and from a declined submission.
    commit["retirement"] = {"outcome": outcome}
    if capacity:
        commit["retirement"].update(occupied=occupied, capacity=capacity)
    return result


def retirement_observations(*groups):
    rows = []
    for windows in groups:
        for window in windows:
            commit = window["overlap"].get("transaction_commit", {})
            if "retirement" in commit:
                rows.append(
                    dict(
                        batch=window["batch"],
                        delivery_ack_ns=commit.get("commit_delivery_ack_ns"),
                        **commit["retirement"],
                    )
                )
    return rows


class LoggedExecution:
    """Post-run attribution of logged requests only. Never a client percentile."""

    def __init__(self):
        self.counts = Counter()
        self.bins = defaultdict(lambda: defaultdict(Counter))

    def observe(self, event):
        self.counts["observed"] += 1
        if event.get("detail_truncated"):
            self.counts["truncated"] += 1
            return
        if event.get("cause") is not None:
            self.counts["failed"] += 1
            return
        try:
            phases = check_execution_clocks(event)
        except (AssertionError, KeyError, TypeError, AttributeError):
            # Older controls do not expose the preflight and delivery clocks.
            self.counts["unattributed"] += 1
            return
        self.counts["complete"] += 1
        route = event["execution"].get("aggregation_route")
        if route not in ("materialized_temporal", "scan"):
            route = "other"
        for key, ns in phases.items():
            self.bins[route][key][duration_bin_us(ns)] += 1

    def report(self):
        return dict(
            counts=dict(self.counts),
            milliseconds={
                route: phase_quantiles(parts) for route, parts in self.bins.items()
            },
        )


def execution_statement_id(result):
    """Private join key for local log analysis, never a report field."""
    wrapper = result.get("profile")
    stats = wrapper.get("execution_stats") if isinstance(wrapper, dict) else None
    key = stats.get("statement_id") if isinstance(stats, dict) else None
    return key if type(key) is int and 2**127 <= key < 2**128 else None


class LoggedQueries:
    """Pair only unambiguous server spans from the measured log window.

    Keep compact clocks until the window ends. Even a late duplicate must
    invalidate the pair. Never evict a partial attempt and accept its retry.
    """

    def __init__(self, capacity=32768):
        self.capacity = capacity
        self.spans = {}
        self.skipped = Counter()
        self.clients = {}
        self.coverage = defaultdict(Counter)

    def client(self, bucket, key, wall, delivery, admission):
        # Observe every measured attempt, including unprofiled controls.
        # A duplicate in a different reader invalidates both observations.
        counts = self.coverage[bucket]
        counts["requests"] += 1
        if key is None:
            counts["missing_id"] += 1
        elif key in self.clients:
            previous = self.clients[key]
            if previous is not None:
                self.coverage[previous[0]]["ambiguous_id"] += 1
            self.clients[key] = None
            counts["ambiguous_id"] += 1
        elif len(self.clients) >= self.capacity:
            counts["over_capacity"] += 1
        else:
            self.clients[key] = (bucket, wall, delivery, admission)

    def observe(self, line):
        if not any(
            tag in line
            for tag in ('"query"', '"ranked_execution"', '"statement_admission"')
        ):
            return
        pos = line.find('{"event":')
        if pos < 0 or len(line) - pos > 8192:
            return
        try:
            event = json.loads(line[pos:])
        except (ValueError, RecursionError):
            return
        if event.get("event") not in ("slow_operation", "operation_error"):
            return
        op = event.get("operation")
        if op not in ("query", "ranked_execution", "statement_admission"):
            return
        key = event.get("statement_id")
        if type(key) is not int or not 2**127 <= key < 2**128:
            self.skipped["invalid_id_events"] += 1
            return
        if key not in self.spans:
            if len(self.spans) >= self.capacity:
                self.skipped["over_capacity_events"] += 1
                return
            self.spans[key] = {}
        spans = self.spans[key]
        if isinstance(spans, str):
            return
        if op in spans:
            self.spans[key] = "ambiguous"
        elif event.get("detail_truncated"):
            self.spans[key] = "truncated"
        elif event["event"] == "operation_error" or event.get("cause") is not None:
            self.spans[key] = "failed"
        else:
            try:
                spans[op] = self.clocks(event)
            except (AssertionError, KeyError, TypeError, AttributeError):
                self.spans[key] = "invalid_clocks"

    @staticmethod
    def clocks(event):
        start, wall = event["start_ns"], event["wall_ns"]
        inclusive = event["inclusive_wall_ns"]
        assert all(type(n) is int and 0 <= n < 2**64 for n in (start, wall, inclusive))
        assert start + wall < 2**64
        if event["operation"] == "ranked_execution":
            stats = event["execution"]
            assert type(stats["statement_id"]) is int
            assert stats["statement_id"] == event["statement_id"]
            phases = check_execution_clocks(event)
            # Binding and physical authorization are nested in dispatch.
            # Preparation.elapsed includes dispatch, but the query span
            # starts just after it. Count only the part inside query.
            selected = stats["before_execution_ns"] - phases["before_dispatch_ns"]
            return start, start + wall, selected, stats.get("aggregation_route"), phases
        assert inclusive == wall
        if event["operation"] == "statement_admission":
            elapsed = event["admission"]["elapsed_ns"]
            assert type(elapsed) is int and 0 <= elapsed <= wall
            return start, start + wall, elapsed
        return start, start + wall

    def report(self):
        counts = self.skipped.copy()
        bins = defaultdict(lambda: defaultdict(Counter))
        matched = defaultdict(lambda: defaultdict(Counter))
        for key, spans in self.spans.items():
            if isinstance(spans, str):
                counts[spans] += 1
                continue
            if "query" not in spans or "ranked_execution" not in spans:
                counts["incomplete"] += 1
                continue
            start, end = spans["query"]
            ranked, finished, selected, route, phases = spans["ranked_execution"]
            elapsed = phases["admission_ns"]
            # Admission may fall below the independent logging threshold.
            # When present it must match the selected ranked attempt.
            if "statement_admission" in spans:
                begin, pinned, observed = spans["statement_admission"]
                if not start <= begin <= pinned <= ranked or observed != elapsed:
                    counts["invalid_clocks"] += 1
                    continue
            before, after = ranked - start - selected, end - finished
            if before < 0 or after < 0:
                counts["invalid_clocks"] += 1
                continue
            counts["paired"] += 1
            # before + after = query.wall + dispatch - ranked.inclusive.
            # The total and its components are reduced on the same request.
            server_route = (
                route if route in ("materialized_temporal", "scan") else "other"
            )
            server_clocks = (
                ("query_wall", end - start),
                ("ranked_in_query", finished - ranked + selected),
                ("query_outside_ranked", before + after),
                ("other_before_ranked", before),
                ("after_ranked", after),
            )
            for name, ns in server_clocks:
                bins[server_route][name][duration_bin_us(ns)] += 1
            client = self.clients.pop(key, None)
            if client is None:
                continue
            bucket, wall, delivery, admission = client
            coverage = self.coverage[bucket]
            if route != bucket.partition("/")[2]:
                coverage["route_mismatch"] += 1
                continue
            if type(admission) is not int or admission != elapsed:
                coverage["admission_mismatch"] += 1
                continue
            if (
                type(delivery) is not int
                or type(wall) is not int
                or not 0 <= delivery <= wall < 2**64
            ):
                coverage["invalid_client_clocks"] += 1
                continue
            # The query span starts after public dispatch. Compare durations
            # only. A streamed response may arrive before server cleanup ends.
            # The remainder includes HTTP ingress, flush and client scheduling.
            covered = end - start + phases["before_dispatch_ns"]
            if covered > delivery:
                coverage["non_nested_clocks"] += 1
                continue
            coverage["paired"] += 1
            for name, ns in (
                *server_clocks,
                *phases.items(),
                ("delivery_outside_dispatch_and_query_ns", delivery - covered),
                ("client_after_delivery_ns", wall - delivery),
                ("buffered_delivery_ns", delivery),
                ("client_wall_ns", wall),
            ):
                matched[bucket][name][duration_bin_us(ns)] += 1
        self.spans.clear()
        for client in self.clients.values():
            if client is not None:
                self.coverage[client[0]]["missing_or_invalid_server"] += 1
        self.clients.clear()
        report = dict(
            counts=dict(counts),
            milliseconds={
                route: phase_quantiles(parts) for route, parts in bins.items()
            },
        )
        if self.coverage:
            # Conditional distributions, never used for the release targets.
            report["clients"] = {
                bucket: dict(
                    counts=dict(
                        c, paired=c["paired"], missing=c["requests"] - c["paired"]
                    ),
                    matched_milliseconds=phase_quantiles(matched[bucket]),
                )
                for bucket, c in self.coverage.items()
            }
        return report


def phase_quantiles(bins_by_phase):
    return {
        key.removesuffix("_ns"): {
            "samples": bins.total(),
            **latency_quantiles(bins),
        }
        for key, bins in bins_by_phase.items()
    }


def workload_slow_operations(
    path,
    start,
    end,
    *,
    pair_commit=False,
    worker_io=None,
    projection_samples=None,
    execution_observer=None,
    query_observer=None,
):
    def records():
        for line in measured_log_records(path, start, end):
            if worker_io is not None:
                observe_worker_io(line, worker_io)
            text = line.decode(errors="replace")
            if query_observer is not None:
                query_observer(text)
            yield text

    if pair_commit:
        return paired_write_summary(records())
    return slow_operation_summary(
        records(),
        projection_samples=projection_samples,
        execution_observer=execution_observer,
    )


def test_logged_execution_separates_delivery_and_reports_missing_clocks(tmp_path):
    ms = 1_000_000
    stats = dict(
        preparation=dict(preflight_ns=4 * ms, identity_ns=2 * ms, ingress_policy_ns=0),
        admission=dict(elapsed_ns=8 * ms),
        before_execution_ns=13 * ms,
        execution_ns=7 * ms,
        merge_ns=ms,
        wave_wall_ns=4 * ms,
        handoff=dict(readers_ns=ms, policy_ns=5 * ms, release_ns=ms),
        aggregation_route="materialized_temporal",
    )
    event = dict(
        event="slow_operation",
        operation="ranked_execution",
        wall_ns=18 * ms,
        inclusive_wall_ns=31 * ms,
        execution=stats,
    )
    path = tmp_path / "trace"
    rows = [
        event,
        dict(event, execution=dict(stats, aggregation_route="scan")),
        dict(event, execution=dict(stats, handoff=None)),
        dict(event, cause="Timeout"),
        dict(event, execution=None, detail_truncated=True),
        dict(event, execution=dict(stats, merge_ns=4 * ms)),
        dict(
            event,
            execution=dict(
                stats,
                aggregation_route="private",
                handoff=dict(readers_ns=0, release_ns=ms),
            ),
        ),
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    logged = LoggedExecution()
    workload_slow_operations(
        path, 0, path.stat().st_size, execution_observer=logged.observe
    )
    result = logged.report()
    assert result["counts"] == dict(
        observed=7, complete=3, failed=1, truncated=1, unattributed=2
    )
    assert "private" not in json.dumps(result)
    times = result["milliseconds"]
    for key in ("materialized_temporal", "scan"):
        assert times[key]["other_execution"]["p99_ms"] == 2
        assert times[key]["other_delivery"]["p99_ms"] == 4
        assert times[key]["other_before"]["p99_ms"] == 1
        assert times[key]["handoff_policy"]["p99_ms"] == 5
        assert times[key]["ingress_policy"]["samples"] == 1
    assert "handoff_policy" not in times["other"]


def logged_query_spans(index, start=100):
    ms = 1_000_000
    key = 2**127 + index

    def span(op, begin, wall, **detail):
        return dict(
            event="slow_operation",
            operation=op,
            statement_id=key,
            request="private",
            start_ns=begin * ms,
            wall_ns=wall * ms,
            inclusive_wall_ns=wall * ms,
            **detail,
        )

    admission = dict(elapsed_ns=8 * ms, attempts=2)
    stats = dict(
        statement_id=key,
        aggregation_route="materialized_temporal",
        preparation=dict(
            before_dispatch_ns=7 * ms,
            public_binding_ns=4 * ms,
            catalog_resolve_ns=3 * ms,
            authorization_ns=2 * ms,
            ingress_policy_ns=2 * ms,
            routing_session_ns=ms,
            routed_span_ns=ms,
            preflight_ns=ms,
            identity_ns=ms,
        ),
        admission=admission,
        before_execution_ns=21 * ms,
        execution_ns=10 * ms,
        merge_ns=ms,
        wave_wall_ns=8 * ms,
        handoff=dict(readers_ns=ms, release_ns=ms, policy_ns=5 * ms),
    )
    ranked = span("ranked_execution", 117, 20, execution=stats)
    ranked["inclusive_wall_ns"] += stats["before_execution_ns"]
    return (
        span("statement_admission", 105, 8, admission=admission),
        ranked,
        span("query", start, 45),
    )


def test_logged_query_separates_selected_attempt_from_server_dispatch(tmp_path):
    admission, ranked, query = logged_query_spans(1)
    _, sibling, outer = logged_query_spans(2, start=95)
    path = tmp_path / "timings"
    # The sibling's admission did not meet the logging threshold.
    lines = [admission, sibling, ranked, query, outer]
    path.write_text("".join(json.dumps(row) + "\n" for row in lines))
    pairs = LoggedQueries()
    workload_slow_operations(path, 0, path.stat().st_size, query_observer=pairs.observe)
    report = pairs.report()
    assert report["counts"] == {"paired": 2}
    assert "private" not in json.dumps(report)
    assert str(query["statement_id"]) not in json.dumps(report)
    assert not pairs.spans
    times = report["milliseconds"]["materialized_temporal"]
    # Ranked inclusive is 41 ms, of which 7 preceded the outer query.
    assert times["query_wall"]["p99_ms"] == 45
    assert times["ranked_in_query"]["p99_ms"] == 34
    # The two requests have (3, 8) and (8, 3) ms outside the selected work.
    assert times["other_before_ranked"]["p99_ms"] == 8
    assert times["after_ranked"]["p99_ms"] == 8
    assert times["query_outside_ranked"]["p99_ms"] == 11


def test_logged_query_pairs_delivery_by_id_not_log_order_or_admission_duration():
    ms = 1_000_000
    pairs = LoggedQueries()
    attempts = []
    for index, (bucket, residual) in enumerate(
        (
            ("normal/materialized_temporal", 0),
            ("normal/scan_temporal_index_not_ready", 6),
            ("forced/scan", 12),
        )
    ):
        events = logged_query_spans(index)
        stats = events[1]["execution"]
        stats["aggregation_route"] = bucket.split("/")[1]
        key = execution_statement_id({"profile": {"execution_stats": stats}})
        # Same admission, execution, and dispatch on every route. Only the
        # statement key can associate each buffered delivery with its spans.
        pairs.client(bucket, key, (55 + residual) * ms, (52 + residual) * ms, 8 * ms)
        attempts.append(events)
    for events in reversed(attempts):
        for event in events:
            pairs.observe(json.dumps(event))
    report = pairs.report()
    assert not pairs.clients and not pairs.spans
    assert "statement_id" not in json.dumps(report)
    for index, events in enumerate(attempts):
        assert str(events[0]["statement_id"]) not in json.dumps(report)
        route = events[1]["execution"]["aggregation_route"]
        bucket = ("forced/" if route == "scan" else "normal/") + route
        client = report["clients"][bucket]
        assert client["counts"] == dict(requests=1, paired=1, missing=0)
        times = client["matched_milliseconds"]
        assert times["client_wall"]["p99_ms"] == 55 + 6 * index
        assert times["buffered_delivery"]["p99_ms"] == 52 + 6 * index
        assert times["client_after_delivery"]["p99_ms"] == 3
        assert times["query_wall"]["p99_ms"] == 45
        assert times["ranked_in_query"]["p99_ms"] == 34
        assert times["query_outside_ranked"]["p99_ms"] == 11
        assert times["handoff_policy"]["p99_ms"] == 5
        assert times["delivery_outside_dispatch_and_query"]["p99_ms"] == 6 * index


def test_logged_query_never_fills_missing_or_ambiguous_client_clocks():
    ms = 1_000_000
    pairs = LoggedQueries()
    bucket = "normal/materialized_temporal"
    for index in range(1, 7):
        for event in logged_query_spans(index):
            pairs.observe(json.dumps(event))
    for bad in (None, True, -1, 2**128, str(2**127)):
        result = {"profile": {"execution_stats": {"statement_id": bad}}}
        assert execution_statement_id(result) is None
    assert execution_statement_id({}) is None
    pairs.client(bucket, None, 55 * ms, 52 * ms, None)
    for i in (1, 1, 2, 3, 4, 5, 6, 7):
        pairs.client(
            bucket if i != 2 else "forced/scan",
            2**127 + i,
            55 * ms,
            {3: 51 * ms, 4: None}.get(i, 52 * ms),
            7 * ms if i == 5 else 8 * ms,
        )
    pairs.observe(json.dumps(logged_query_spans(6)[1]))
    report = pairs.report()["clients"]
    assert report[bucket]["counts"] == dict(
        requests=8,
        missing=8,
        paired=0,
        missing_id=1,
        ambiguous_id=2,
        non_nested_clocks=1,
        invalid_client_clocks=1,
        admission_mismatch=1,
        missing_or_invalid_server=2,
    )
    assert report["forced/scan"]["counts"]["route_mismatch"] == 1
    assert all(not item["matched_milliseconds"] for item in report.values())


def test_logged_query_rejects_late_duplicates_errors_and_incomplete_pairs():
    admission, ranked, query = logged_query_spans(1)
    for rows, reason in (
        ([query], "incomplete"),
        ([ranked], "incomplete"),
        ([ranked, query, ranked], "ambiguous"),
        ([admission, ranked, query, admission], "ambiguous"),
        ([ranked, query, query], "ambiguous"),
        ([dict(admission, event="operation_error"), ranked, query], "failed"),
        ([ranked, dict(query, cause="Timeout")], "failed"),
        ([dict(ranked, detail_truncated=True), query], "truncated"),
        ([ranked, dict(query, detail_truncated=True)], "truncated"),
        (
            [
                dict(ranked, execution=dict(ranked["execution"], statement_id=2**127)),
                query,
            ],
            "invalid_clocks",
        ),
        (
            [dict(ranked, execution=dict(ranked["execution"], preparation={})), query],
            "invalid_clocks",
        ),
        ([ranked, dict(query, start_ns=104_000_000)], "invalid_clocks"),
        ([ranked, dict(query, start_ns=91_000_000)], "invalid_clocks"),
        ([dict(admission, start_ns=112_000_000), ranked, query], "invalid_clocks"),
    ):
        pairs = LoggedQueries()
        for row in rows:
            pairs.observe(json.dumps(row))
        assert pairs.report() == dict(counts={reason: 1}, milliseconds={})


def test_logged_query_capacity_never_resurrects_an_ambiguous_attempt():
    pairs = LoggedQueries(capacity=1)
    _, ranked, query = logged_query_spans(1)
    for row in (
        dict(query, statement_id=True),
        ranked,
        *logged_query_spans(2),
        query,
        query,
    ):
        pairs.observe(json.dumps(row))
    assert len(pairs.spans) == 1
    assert pairs.report() == dict(
        counts=dict(invalid_id_events=1, over_capacity_events=3, ambiguous=1),
        milliseconds={},
    )


def test_logged_query_needs_observed_dispatch_even_when_uncovered_time_is_zero():
    _, ranked, query = logged_query_spans(1, start=103)
    query["inclusive_wall_ns"] = query["wall_ns"] = 34_000_000
    pairs = LoggedQueries()
    for row in (ranked, query):
        pairs.observe(json.dumps(row))
    times = pairs.report()["milliseconds"]["materialized_temporal"]
    assert times["query_outside_ranked"] == dict(
        samples=1, p50_ms=0, p95_ms=0, p99_ms=0
    )
    # An older ranked event still has measurable phases of its own, but
    # cannot establish how much of its preparation preceded query start.
    prep = ranked["execution"]["preparation"]
    for field in (
        "before_dispatch_ns",
        "public_binding_ns",
        "authorization_ns",
        "catalog_resolve_ns",
    ):
        del prep[field]
    legacy = LoggedExecution()
    legacy.observe(ranked)
    assert legacy.report()["counts"]["complete"] == 1
    pairs = LoggedQueries()
    for row in (ranked, query):
        pairs.observe(json.dumps(row))
    assert pairs.report() == dict(counts={"invalid_clocks": 1}, milliseconds={})


def test_scan_projection_counts_cover_logged_interval_not_just_slowest(tmp_path):
    def entry(wall, reused=7, saturated=1, pages=2, cause=None):
        event = dict(
            event="slow_operation",
            operation="temporal_scan",
            wall_ns=wall,
            cause=cause,
            rows_scanned=10,
            scan=dict(
                pages=pages,
                projection_reused_rows=reused,
                projection_saturated_pages=saturated,
            ),
        )
        return (json.dumps(event) + "\n").encode()

    before = entry(200)
    measured = b"".join(
        [
            entry(100),
            entry(2, 0, 2),
            entry(5, True),
            entry(6, 11),
            entry(7, 0, 3),
            entry(8, pages=11),
            entry(9, cause="Cancelled"),
        ]
    )
    path = tmp_path / "data.log"
    path.write_bytes(before + measured + entry(300))
    totals = Counter()
    slow = workload_slow_operations(
        path, len(before), len(before) + len(measured), projection_samples=totals
    )
    assert slow["temporal_scan"]["wall_ns"] == 100
    assert totals == dict(
        events=7,
        failed=1,
        complete=2,
        rows=20,
        pages=4,
        reused_rows=7,
        saturated_pages=3,
    )


def test_write_and_commit_pair_requires_matching_trace():
    def record(op, key):
        return json.dumps(
            dict(event="slow_operation", operation=op, statement_id=key, wall_ns=100)
        )

    key = 2**127
    for other in (key, key + 1, None):
        pair = slow_operation_summary(
            [record("write", key), record("transaction_commit", other)],
            pair_commit=True,
        )
        assert pair["transaction_commit"]["matched_write"] is (other == key)
        assert "statement_id" not in pair["transaction_commit"]


def test_retirement_requires_an_unambiguous_paired_commit(tmp_path):
    key = 2**127
    path = tmp_path / "data.log"

    def operation(name, trace_id=key):
        return json.dumps(
            dict(
                event="slow_operation",
                operation=name,
                statement_id=trace_id,
                wall_ns=12,
            )
        )

    def run(*attempts, write_id=key):
        lines = [
            operation("write", write_id),
            *attempts,
            operation("transaction_commit"),
        ]
        path.write_text("\n".join(lines) + "\n")
        result = workload_slow_operations(
            path, 0, path.stat().st_size, pair_commit=True
        )
        assert str(key) not in json.dumps(result)
        return result["transaction_commit"].get("retirement")

    prefix = f"statement_retirement statement_id={key} outcome="
    accepted = prefix + "background occupied=1 capacity=2"
    sample = run(accepted)
    assert sample == dict(outcome="background", occupied=1, capacity=2)
    control = dict(transaction_commit=dict(retirement=sample, commit_delivery_ack_ns=7))
    assert retirement_observations(
        [dict(overlap={})], [dict(batch=2, overlap=control)]
    ) == [dict(batch=2, delivery_ack_ns=7, **sample)]
    assert run(prefix + "inline_unsupported occupied=0 capacity=0") == dict(
        outcome="inline_unsupported"
    )
    for outcome, used in (
        ("inline_capacity", 2),
        ("inline_duplicate", 0),
        ("deferred_duplicate", 0),
        ("deferred_duplicate", 2),
        ("inline_submission_failed", 1),
    ):
        assert run(f"{prefix}{outcome} occupied={used} capacity=2") == dict(
            outcome=outcome, occupied=used, capacity=2
        )
    assert run() is None
    assert run(accepted, accepted) is None
    assert run(accepted, operation("transaction_commit")) is None
    assert run(accepted, write_id=key + 1) is None
    for bad in (
        accepted.replace(str(key), str(key + 1)),
        accepted + " extra",
        accepted.replace("background", "unknown"),
        accepted.replace("capacity=2", "capacity=65"),
        accepted.replace("occupied=1", "occupied=2"),
        accepted.replace("occupied=1", "occupied=3"),
        accepted.replace("background", "inline_capacity"),
        prefix + "deferred_duplicate occupied=0 capacity=0",
    ):
        assert run(bad) is None


def check_projection_boundary(span, level):
    assert span["matched_write"]
    assert "commit_delivery_projection_ns" in span, "missing projection observation"
    projection = span["commit_delivery_projection_ns"]
    critical = span.get("commit_delivery_tail_is_projection")
    assert type(critical) is bool
    if level == "full_index":
        assert projection is not None and 0 < projection <= span["commit_delivery_ns"]
    else:
        assert level == "write" and projection is None and not critical


def test_projection_boundary_distinguishes_absent_null_and_invalid_measurements():
    base = dict(event="slow_operation", statement_id=2**127, wall_ns=100)
    write = json.dumps(dict(base, operation="write"))

    def sample(**fields):
        commit = dict(delivery_ns=90, **fields)
        log = json.dumps(dict(base, operation="transaction_commit", commit=commit))
        return slow_operation_summary([write, log], pair_commit=True)[
            "transaction_commit"
        ]

    for level in ("write", "full_index"):
        with pytest.raises(AssertionError, match="missing projection"):
            check_projection_boundary(sample(delivery_tail_is_projection=False), level)
        for malformed in (False, "1", -1, 2**64):
            span = sample(
                delivery_projection_ns=malformed, delivery_tail_is_projection=False
            )
            with pytest.raises(AssertionError, match="missing projection"):
                check_projection_boundary(span, level)
        with pytest.raises(AssertionError):
            check_projection_boundary(sample(delivery_projection_ns=None), level)
    visible = sample(delivery_projection_ns=None, delivery_tail_is_projection=False)
    indexed = sample(delivery_projection_ns=10, delivery_tail_is_projection=True)
    check_projection_boundary(visible, "write")
    check_projection_boundary(indexed, "full_index")
    with pytest.raises(AssertionError):
        check_projection_boundary(visible, "full_index")
    with pytest.raises(AssertionError):
        check_projection_boundary(indexed, "write")
    with pytest.raises(AssertionError):
        check_projection_boundary(
            dict(visible, commit_delivery_tail_is_projection=True), "write"
        )


def test_measured_window_excludes_seed_and_incomplete_records(tmp_path):
    path = tmp_path / "data.log"

    def event(ns):
        return (
            json.dumps(
                {
                    "event": "slow_operation",
                    "operation": "transaction_commit",
                    "wall_ns": ns,
                    "commit": {"decision_ns": ns, "secret": 9},
                }
            ).encode()
            + b"\n"
        )

    start = len(event(1000))
    data = event(1000) + event(900) + b"!" * 9000 + event(800) + event(12) + event(500)
    path.write_bytes(data)
    assert workload_slow_operations(path, start + 1, len(data) - 2) == {
        "transaction_commit": {"wall_ns": 12, "commit_decision_ns": 12}
    }


def delivery_breakdown(windows):
    """Partition delivery for paired writes. CPU and sync can overlap these phases."""
    totals = Counter()
    boundaries = Counter()
    admission_detail = Counter()
    index_detail = Counter()
    samples = 0
    worst = None
    incomplete = unmatched = 0
    for window in windows:
        event = window["overlap"].get("transaction_commit", {})
        tail = event.get("delivery_tail")
        if not event.get("matched_write"):
            unmatched += 1
            continue
        if not tail:
            incomplete += 1
            continue
        if not all(
            name in tail
            for name in (
                "queued_ns",
                "wall_ns",
                "local_apply_ns",
                "statement_admission_ns",
                "proposal_wait_ns",
                "proposal_hold_ns",
                "route_lookup_ns",
                "decision_route_ns",
                "decision_validate_ns",
                "index_wait_ns",
            )
        ):
            incomplete += 1
            continue
        ack = event["commit_delivery_ack_ns"]
        rediscovery = event["commit_delivery_rediscovery_ns"]
        elapsed = event["commit_delivery_ns"]
        critical = event["commit_delivery_window_ns"]
        worker = tail["wall_ns"]
        queued = tail["queued_ns"]
        apply = tail["local_apply_ns"]
        admission = tail["statement_admission_ns"]
        # Confirmation includes the leader read barrier and owner check.
        # It is nested in admission, never an extra delivery phase.
        confirmation = tail.get("terminal_confirmation_ns")
        admission_parts = None
        if confirmation is not None:
            admission_parts = {"terminal_confirmation_ns": confirmation}
            # The initial local probe and the post-fanout refresh are
            # disjoint from decision collection and a terminal read.
            # Older workers attribute only confirmation. Keep the rest
            # unclassified if any subphase is missing.
            probes = (
                "admission_probe_ns",
                "decision_collect_ns",
                "admission_refresh_ns",
            )
            if all(name in tail for name in probes):
                admission_parts.update((name, tail[name]) for name in probes)
                admission_detail["probe_samples"] += 1
            remainder = admission - sum(admission_parts.values())
            assert remainder >= 0 and min(admission_parts.values()) >= 0
            admission_parts["remaining_admission_ns"] = remainder
            admission_detail.update(admission_parts)
            admission_detail["samples"] += 1
        wait = tail["proposal_wait_ns"]
        hold = tail["proposal_hold_ns"]
        assert queued + worker <= critical <= elapsed - ack - rediscovery
        # Batch-wide stages are an alternative partition of elapsed time.
        # Never add a critical worker to the stage already containing it.
        stages = None
        projection = event.get("commit_delivery_projection_ns")
        if projection is not None:
            delivery = elapsed - ack - rediscovery - projection
            assert delivery >= 0
            is_projection = event["commit_delivery_tail_is_projection"]
            assert critical <= (projection if is_projection else delivery)
            stages = dict(
                delivery_ns=delivery,
                rediscovery_ns=rediscovery,
                projection_ns=projection,
                ack_ns=ack,
            )
            boundaries.update(stages)
            boundaries["samples"] += 1
        route = tail["route_lookup_ns"]
        discovery = tail["decision_route_ns"]
        validation = tail["decision_validate_ns"]
        visibility = tail["index_wait_ns"]
        # Index reporting is part of the visibility cost on a single worker.
        # Old builds have no breakdown. Preserve that distinction from zero.
        index_parts = None
        names = ("index_owner_ns", "index_status_ns", "index_report_ns")
        if all(k in tail for k in names):
            index_parts = {k: tail[k] for k in names}
            assert all(v >= 0 for v in index_parts.values())
            unclassified = visibility - sum(index_parts.values())
            assert unclassified >= 0
            index_parts["other_index_ns"] = unclassified
            index_detail.update(index_parts)
            index_detail["samples"] += 1
        assert (
            admission
            + wait
            + hold
            + apply
            + route
            + discovery
            + validation
            + visibility
            <= worker
        )
        samples += 1
        phases = dict(
            ack_ns=ack,
            rediscovery_ns=rediscovery,
            dispatch_ns=queued,
            statement_admission_ns=admission,
            proposal_wait_ns=wait,
            proposal_hold_ns=hold,
            local_apply_ns=apply,
            route_lookup_ns=route,
            decision_route_ns=discovery,
            decision_validate_ns=validation,
            index_wait_ns=visibility,
            other_worker_ns=worker
            - admission
            - wait
            - hold
            - apply
            - route
            - discovery
            - validation
            - visibility,
            # Includes earlier windows, launch of earlier tasks and fanout join.
            other_ns=elapsed - ack - rediscovery - queued - worker,
        )
        totals.update(phases)
        # Keep one real critical path, never a sum of independent maxima.
        if worst is None or elapsed > worst["delivery_ns"]:
            worst = dict(
                batch=window.get("batch"),
                shard=tail.get("shard"),
                delivery_ns=elapsed,
                phases=phases,
                boundaries=stages,
                index_detail=index_parts,
                admission_detail=admission_parts,
                terminal_confirmation_ns=confirmation,
                projection_critical=event.get("commit_delivery_tail_is_projection")
                if stages
                else None,
                worker_cpu_ns=tail.get("cpu_ns"),
            )
    return dict(
        samples=samples,
        incomplete=incomplete,
        unmatched=unmatched,
        phases=dict(totals),
        boundaries=dict(boundaries),
        admission_detail=dict(admission_detail),
        index_detail=dict(index_detail),
        worst=worst,
    )


def test_delivery_breakdown_keeps_nested_cpu_and_sync_out_of_phase_totals():
    commit = dict(
        delivery_ns=100,
        delivery_ack_ns=10,
        delivery_rediscovery_ns=5,
        delivery_window_ns=80,
        delivery_tail=dict(
            shard=7,
            queued_ns=8,
            wall_ns=70,
            local_apply_ns=45,
            statement_admission_ns=1,
            proposal_wait_ns=5,
            proposal_hold_ns=10,
            route_lookup_ns=2,
            decision_route_ns=1,
            decision_validate_ns=2,
            index_wait_ns=3,
            cpu_ns=23,
            sync_ns=3,
            secret=42,
        ),
    )
    base = dict(
        event="slow_operation",
        operation="transaction_commit",
        wall_ns=120,
        commit=commit,
    )
    summary = slow_operation_summary([json.dumps(base)])
    event = summary["transaction_commit"]
    assert "secret" not in event["delivery_tail"]
    unmatched = delivery_breakdown([{"overlap": summary}])
    assert unmatched["samples"] == unmatched["incomplete"] == 0
    assert unmatched["unmatched"] == 1
    event["matched_write"] = True
    result = delivery_breakdown([{"overlap": summary}])
    assert result["samples"] == 1
    assert result["phases"]["statement_admission_ns"] == 1
    assert result["phases"]["other_worker_ns"] == 1
    assert not result["boundaries"] and not result["admission_detail"]
    assert not result["index_detail"] and result["worst"]["index_detail"] is None
    commit["delivery_tail"].update(
        index_owner_ns=1, index_status_ns=0, index_report_ns=1
    )
    commit["delivery_tail"]["terminal_confirmation_ns"] = 1
    commit.update(delivery_projection_ns=81, delivery_tail_is_projection=True)
    traced = slow_operation_summary([json.dumps(base)])
    traced["transaction_commit"]["matched_write"] = True
    measured = delivery_breakdown([{"overlap": traced}])
    assert measured["boundaries"] == dict(
        samples=1, ack_ns=10, rediscovery_ns=5, delivery_ns=4, projection_ns=81
    )
    assert measured["worst"]["projection_critical"] is True
    assert measured["worst"]["terminal_confirmation_ns"] == 1
    assert measured["index_detail"] == dict(
        samples=1,
        index_owner_ns=1,
        index_status_ns=0,
        index_report_ns=1,
        other_index_ns=1,
    )
    assert sum(measured["worst"]["index_detail"].values()) == 3
    critical = traced["transaction_commit"]["delivery_tail"]
    critical["index_report_ns"] = 3
    with pytest.raises(AssertionError):
        delivery_breakdown([{"overlap": traced}])
    critical["index_report_ns"] = 1
    assert measured["admission_detail"] == dict(
        samples=1, terminal_confirmation_ns=1, remaining_admission_ns=0
    )
    assert sum(measured["worst"]["phases"].values()) == 100
    # A partially instrumented worker never gets invented zero-cost probes.
    commit["delivery_tail"].update(
        local_apply_ns=31, statement_admission_ns=15, admission_probe_ns=2
    )
    partial = slow_operation_summary([json.dumps(base)])
    partial["transaction_commit"]["matched_write"] = True
    assert delivery_breakdown([{"overlap": partial}])["admission_detail"] == dict(
        samples=1, terminal_confirmation_ns=1, remaining_admission_ns=14
    )
    commit["delivery_tail"].update(decision_collect_ns=4, admission_refresh_ns=7)
    probes = slow_operation_summary([json.dumps(base)])
    probes["transaction_commit"]["matched_write"] = True
    detail = delivery_breakdown([{"overlap": probes}])
    parts = detail["worst"]["admission_detail"]
    assert parts == dict(
        terminal_confirmation_ns=1,
        admission_probe_ns=2,
        decision_collect_ns=4,
        admission_refresh_ns=7,
        remaining_admission_ns=1,
    )
    assert detail["admission_detail"] == dict(parts, samples=1, probe_samples=1)
    assert sum(detail["worst"]["phases"].values()) == 100
    probes["transaction_commit"]["delivery_tail"]["admission_refresh_ns"] += 2
    with pytest.raises(AssertionError):
        delivery_breakdown([{"overlap": probes}])
    traced["transaction_commit"]["delivery_tail"]["terminal_confirmation_ns"] = 2
    with pytest.raises(AssertionError):
        delivery_breakdown([{"overlap": traced}])
    assert sum(measured["worst"]["boundaries"].values()) == 100
    traced["transaction_commit"]["commit_delivery_tail_is_projection"] = False
    with pytest.raises(AssertionError):
        delivery_breakdown([{"overlap": traced}])
    # Older traces lack an observation. Do not count them as zero-cost.
    del event["delivery_tail"]["statement_admission_ns"]
    missing = delivery_breakdown([{"overlap": summary}])
    assert missing["samples"] == 0 and missing["incomplete"] == 1
    assert missing["worst"] is None
    event["delivery_tail"]["statement_admission_ns"] = 1
    second = dict(event, commit_delivery_ns=95, commit_delivery_ack_ns=6)
    second["delivery_tail"] = dict(
        event["delivery_tail"], shard=4, local_apply_ns=39, statement_admission_ns=7
    )
    paired = delivery_breakdown(
        [
            {"batch": 8, "overlap": summary},
            {"batch": 9, "overlap": {"transaction_commit": second}},
        ]
    )
    assert paired["samples"] == 2 and not paired["incomplete"]
    assert paired["phases"]["statement_admission_ns"] == 8
    worst = paired["worst"]
    assert (worst["batch"], worst["shard"], worst["worker_cpu_ns"]) == (8, 7, 23)
    assert worst["phases"]["statement_admission_ns"] == 1
    assert sum(worst["phases"].values()) == worst["delivery_ns"] == 100
    assert sum(result["phases"].values()) == 100
    event["delivery_tail"]["local_apply_ns"] = 60
    with pytest.raises(AssertionError):
        delivery_breakdown([{"overlap": summary}])


def slow_commit_breakdown(windows):
    """Count each matched coordinator interval once, even with nested timing."""
    phases = Counter()
    delivery = Counter()
    routing = Counter()
    route_samples = 0
    matched = paired = 0
    for window in windows:
        event = window["overlap"].get("transaction_commit", {})
        if not event.get("matched_write"):
            continue
        matched += 1
        for field in COMMIT_FIELDS:
            if field.endswith("_ns") and "commit_" + field in event:
                phases[field] += event["commit_" + field]
        route = event.get("commit_route_ns")
        if route is not None and "commit_placement_ns" in event:
            stages = {
                k: event["commit_" + k] for k in ROUTE_FIELDS if "commit_" + k in event
            }
            assert sum(stages.values()) <= route
            route_samples += 1
            routing.update(stages)
            routing["other_ns"] += route - sum(stages.values())
        ack = event.get("commit_delivery_ack_ns")
        total = event.get("commit_delivery_ns")
        if ack is not None and total is not None:
            assert 0 <= ack <= total
            paired += 1
            delivery["ack_ns"] += ack
            delivery["other_ns"] += total - ack
    return dict(
        windows=len(windows),
        matched=matched,
        unmatched=len(windows) - matched,
        phases=dict(phases),
        paired=paired,
        route_samples=route_samples,
        routing=dict(routing),
        paired_delivery=dict(delivery),
    )


def test_slow_commit_breakdown_keeps_nested_ack_out_of_totals():
    def window(**event):
        return {"overlap": {"transaction_commit": event}}

    result = slow_commit_breakdown(
        [
            window(
                matched_write=True, commit_delivery_ns=30, commit_delivery_ack_ns=12
            ),
            window(matched_write=True, commit_delivery_ns=20, commit_decision_ns=7),
            window(matched_write=False, commit_delivery_ns=400),
            {"overlap": {}},
        ]
    )
    assert result == dict(
        windows=4,
        matched=2,
        unmatched=2,
        phases={"delivery_ns": 50, "decision_ns": 7},
        paired=1,
        route_samples=0,
        routing={},
        paired_delivery={"ack_ns": 12, "other_ns": 18},
    )
    with pytest.raises(AssertionError):
        slow_commit_breakdown(
            [window(matched_write=True, commit_delivery_ns=1, commit_delivery_ack_ns=2)]
        )


def test_routing_attribution_only_uses_matching_profiled_commits():
    event = dict(
        matched_write=True,
        commit_route_ns=20,
        commit_placement_ns=10,
        commit_completion_preflight_ns=5,
        commit_protocol_preflight_ns=2,
    )
    windows = [
        dict(overlap=dict(transaction_commit=e))
        for e in (
            event,
            dict(event, matched_write=False),
            dict(matched_write=True, commit_route_ns=3),
        )
    ]
    result = slow_commit_breakdown(windows)
    assert result["route_samples"] == 1
    assert result["phases"] == {"route_ns": 23}
    assert result["routing"] == dict(
        placement_ns=10, completion_preflight_ns=5, protocol_preflight_ns=2, other_ns=3
    )
    event["commit_placement_ns"] = 19
    with pytest.raises(AssertionError):
        slow_commit_breakdown(windows)


def admission_evidence(path):
    # Count internal attempts separately from HTTP outcomes. A single query
    # can exhaust scheduler capacity more than once before its deadline.
    scheduling = Counter()

    def observe(stream):
        for line in stream:
            if re.search(r" err=(?:error\.)?ConcurrencyUnavailable\b", line):
                if "public table query read failed " in line:
                    scheduling["query"] += 1
                elif "background durable job failed " in line:
                    scheduling["background"] += 1
                else:
                    scheduling["other"] += 1
            yield line

    with path.open(errors="replace") as stream:
        counts = admission_wait_counts(observe(stream))
        stream.seek(0)
        slow_operations = slow_operation_summary(stream)
        stream.seek(0)
        return dict(
            slow_operations=slow_operations,
            counts=counts,
            scheduling_failures=scheduling,
            samples=admission_wait_samples(stream),
        )


def test_fold_profile_keeps_worker_cpu_separate():
    line = "statement_fold exact=1 shards=16 finished=16 measured=16 wall_us=38000 cpu_us=140000 max_dispatch_us=300 max_worker_us=12000"
    incomplete = line.replace("finished=16 measured=16", "finished=1 measured=0")
    bins, worst = fold_profile(
        [line, incomplete, line + " broken", line.replace("38000", "999999")],
        trace_duration_ms=200,
    )
    assert bins["exact_cpu"] == {140: 1}
    assert bins["exact_wall"] == {38: 1}
    assert "exact_incomplete_cpu" not in bins
    assert worst["exact_incomplete"]["finished"] == 1
    assert worst["exact"]["max_worker_us"] == 12000


def test_fold_scheduling_distinguishes_submission_from_wave_age():
    line = (
        "statement_fold exact=1 shards=2 finished=2 measured=2 wall_us=38000 "
        "cpu_us=900 max_dispatch_us=31000 max_worker_us=30000 "
        "max_submit_us=30100 max_start_delay_us=900 same_thread=1 same_thread_us=30000 id=8"
    )
    records = list(
        fold_records(
            [
                line,
                line.replace("same_thread=1", "same_thread=3"),
                line.replace("delay_us=900", "delay_us=32000"),
            ],
            40,
        )
    )
    assert len(records) == 1
    ident, row = records[0]
    assert ident == "8"
    assert row["max_dispatch_us"] == 31000
    assert row["max_start_delay_us"] == 900
    assert row["same_thread_us"] == 30000

    def phase(name, ms):
        return f"statement_phase id=8 phase={name} shard=0 elapsed_ms={ms}"

    _, sample = statement_attempts(
        [
            phase("acquire", 0),
            phase("pinned", 1),
            phase("execute", 2),
            line.replace("exact=1", "exact=0"),
            line,
            phase("executed", 79),
            phase("release", 80),
            phase("released", 81),
        ],
        90,
    )
    assert sample["folds"]["same_thread"] == 2
    assert sample["folds"]["same_thread_us"] == 60000
    assert sample["folds"]["max_submit_us"] == 30100
    assert sample["folds"]["max_start_delay_us"] == 900


def statement_attempts(lines, duration_ms, *, by_fold=None):
    # A terminal error is logged after the inner cleanup defers. Keep the
    # phase timestamps together by attempt, even when readers interleave.
    active = {}
    failures = []
    slowest = {}
    folds = {}
    sequence = ("acquire", "pinned", "execute", "executed", "release", "released")
    pattern = re.compile(
        r"statement_phase id=(\d{1,20}) phase=(acquire|pinned|execute|executed|release|released|failed) shard=0 elapsed_ms=(\d{1,12})"
    )
    for line in lines:
        if line.startswith("statement_fold "):
            for ident, row in fold_records([line], duration_ms):
                attempt = active.get(ident)
                if not attempt or "execute" not in attempt or "executed" in attempt:
                    continue
                # A declined probe can be followed by multiple exact runs.
                # Count observed calls, including partial probes, on this attempt.
                stats = folds.setdefault(ident, Counter())
                stats["calls"] += 1
                stats["exact_calls"] += row["exact"]
                stats["wall_us"] += row["wall_us"]
                stats["observed_worker_cpu_us"] += row["cpu_us"]
                stats["unmeasured"] += row["shards"] - row["measured"]
                if "same_thread" in row:
                    for key in (
                        "max_submit_us",
                        "max_start_delay_us",
                        "max_dispatch_us",
                        "max_worker_us",
                    ):
                        stats[key] = max(stats[key], row[key])
                    stats["same_thread"] += row["same_thread"]
                    stats["same_thread_us"] += row["same_thread_us"]
            continue
        match = pattern.fullmatch(line.rstrip("\r\n"))
        if not match:
            continue
        ident, phase, value = match.groups()
        elapsed = int(value)
        if elapsed > duration_ms:
            active.pop(ident, None)
            folds.pop(ident, None)
        elif phase == "released":
            stats = folds.pop(ident, None)
            attempt = active.pop(ident, None)
            if (
                attempt is None
                or tuple(attempt) != sequence[:-1]
                or elapsed < attempt["release"]
            ):
                continue
            # Preserve the paired decomposition of the slowest successful
            # statement. Independent phase maxima may come from other reads.
            total = elapsed - attempt["acquire"]
            sample = {
                "total": total,
                "acquisition": attempt["pinned"] - attempt["acquire"],
                "handoff": attempt["execute"] - attempt["pinned"],
                "execution": attempt["executed"] - attempt["execute"],
                "post_execution": attempt["release"] - attempt["executed"],
                "cleanup": elapsed - attempt["release"],
            }
            kind = "unobserved"
            if stats:
                if stats["unmeasured"]:
                    del stats["observed_worker_cpu_us"]
                sample["folds"] = dict(stats)
                # These calls may decline. Only the response names the final route.
                if not stats["exact_calls"]:
                    kind = "temporal_only"
                elif stats["exact_calls"] == stats["calls"]:
                    kind = "exact_only"
                else:
                    kind = "mixed"
            if by_fold is not None:
                group = by_fold.setdefault(kind, {"count": 0})
                group["count"] += 1
                if "slowest" not in group or total > group["slowest"]["total"]:
                    group["slowest"] = sample
            if not slowest or total > slowest["total"]:
                slowest = sample
        elif phase == "acquire":
            if ident in active:
                active[ident] = None
            else:
                active[ident] = {phase: elapsed}
        elif (attempt := active.get(ident)) is not None:
            if phase in attempt or elapsed < max(attempt.values()):
                active[ident] = None
                continue
            attempt[phase] = elapsed
            if phase == "failed" and len(failures) < 16:
                failures.append(attempt.copy())
    return failures, slowest


def test_failed_statement_attempts_keep_interleaved_readers_separate():
    def event(i, phase, ms):
        return f"statement_phase id={i} phase={phase} shard=0 elapsed_ms={ms}"

    lines = [
        event(1, "acquire", 1),
        event(2, "acquire", 0),
        event(2, "pinned", 10),
        event(1, "failed", 5010),
        event(1, "released", 5011),
        event(2, "execute", 20),
        event(2, "executed", 5100),
        event(2, "release", 5101),
        event(2, "failed", 5102),
        event(3, "failed", 100),
        event(4, "acquire", 0),
        event(4, "failed", 7000),
    ]
    phases = ("acquire", "pinned", "execute", "executed", "release", "released")
    for ident, times in [
        (5, [1, 50, 51, 52, 55, 58]),
        (6, [2, 3, 5, 80, 83, 87]),
        (7, [0, 20, 30, 40, 500, 499]),
    ]:
        lines.extend(
            event(ident, phase, ms) for phase, ms in zip(phases, times, strict=True)
        )
    failures, slowest = statement_attempts(lines, 6000)
    assert slowest == dict(
        total=85, acquisition=1, handoff=2, execution=75, post_execution=3, cleanup=4
    )
    assert failures == [
        {"acquire": 1, "failed": 5010},
        {
            "acquire": 0,
            "pinned": 10,
            "execute": 20,
            "executed": 5100,
            "release": 5101,
            "failed": 5102,
        },
    ]


def test_slowest_statement_pairs_its_own_folds_and_rejects_partial_cpu():
    def fold(i, exact, measured):
        return (
            f"statement_fold exact={exact} shards=2 finished=2 measured={measured} "
            f"wall_us=1200 cpu_us=1800 max_dispatch_us=20 max_worker_us=900 id={i}"
        )

    def phase(i, name, elapsed):
        return f"statement_phase id={i} phase={name} shard=0 elapsed_ms={elapsed}"

    for measured in (1, 2):
        lines = [
            phase(i, name, t)
            for i in (1, 2)
            for t, name in enumerate(("acquire", "pinned", "execute"))
        ]
        lines.extend([fold(1, 0, 2), fold(2, 0, 2), fold(1, 1, measured)])
        lines.extend(
            phase(i, name, t)
            for i in (2, 1)
            for t, name in enumerate(("executed", "release", "released"), 20 // i)
        )
        paths = {}
        _, slowest = statement_attempts(lines, 30, by_fold=paths)
        assert paths["mixed"] == {"count": 1, "slowest": slowest}
        assert paths["temporal_only"]["slowest"]["total"] == 12
        assert (
            paths["temporal_only"]["slowest"]["folds"]["observed_worker_cpu_us"] == 1800
        )
        expected = dict(calls=2, exact_calls=1, wall_us=2400, unmeasured=2 - measured)
        if measured == 2:
            expected["observed_worker_cpu_us"] = 3600
        assert slowest["folds"] == expected


def read_profiles(path, start, end, duration_ms):
    def lines():
        return measured_log_lines(path, start, end)

    profiles = {}
    worst = {}
    for name, parser in [
        ("acquisition", acquisition_profile),
        ("fence", fence_profile),
        ("fold", fold_profile),
    ]:
        bins, worst[name] = parser(lines(), trace_duration_ms=duration_ms)
        profiles.update({f"{name}_{k}": v for k, v in bins.items()})
    profiles.update(statement_phase_bins(lines(), trace_duration_ms=duration_ms))
    paths = {}
    failed, completed = statement_attempts(lines(), duration_ms, by_fold=paths)
    return {
        "slowest": worst,
        "failed_attempts_ms": failed,
        "slowest_completed_ms": completed,
        "completed_by_observed_fold_attempts": paths,
        "alignment_repins": alignment_counts(lines()),
        "milliseconds": {
            k: dict(
                samples=v.total(),
                mean_ms=sum(t * c for t, c in v.items()) / v.total(),
                p99_ms=percentile_99_ms(v),
                max_ms=max(v),
            )
            for k, v in profiles.items()
            if v
        },
    }


def test_read_profiles_only_observe_selected_window(tmp_path):
    first = b"statement_phase id=1 phase=acquire shard=0 elapsed_ms=1\n"
    last = b"statement_phase id=1 phase=pinned shard=0 elapsed_ms=14\n"
    path = tmp_path / "trace"
    path.write_bytes((first + last) * 3)
    size = len(first + last)
    profile = read_profiles(path, size, 2 * size, 30)
    assert profile["milliseconds"]["acquire"] == dict(
        samples=1, mean_ms=13, p99_ms=13, max_ms=13
    )


def overlapping_waits(path, start, end):
    """Bounded server events in the client interval, including unrelated requests."""
    if end < start:
        return {"rotated": True}
    offset = max(start, end - 256 * 1024)
    with path.open("rb") as stream:
        stream.seek(offset)
        data = stream.read(end - offset)
    if offset > start:
        data = data.partition(b"\n")[2]
    lines = data.decode(errors="replace").splitlines()
    return dict(
        truncated=offset > start,
        counts=admission_wait_counts(lines),
        recovery=recovery_evidence(lines),
        samples=admission_wait_samples(lines),
    )


def test_comparison_overlapping_waits(tmp_path):
    path = tmp_path / "data.log"
    before = b"data read-index wait failed error=ReadIndexTimeout commit=9 applied=8\n"
    during = b"data read-index wait failed error=ReadIndexTimeout table=private commit=2 applied=1\n"
    path.write_bytes(before + during + before)
    result = overlapping_waits(path, len(before), len(before) + len(during))
    assert result["samples"] == [
        ("data read-index wait failed", {"commit": 2, "applied": 1})
    ]
    assert result["counts"]["apply_behind"] == 1
    assert "private" not in json.dumps(result)
    assert overlapping_waits(path, 20, 0) == {"rotated": True}
    path.write_bytes(b"x" * 300000 + b"\n" + during)
    result = overlapping_waits(path, 0, path.stat().st_size)
    assert result["truncated"] and len(result["samples"]) == 1


def test_comparison_counts_internal_scheduling_failures_without_log_payloads(tmp_path):
    path = tmp_path / "data.log"
    path.write_text(
        "public table query read failed table=private err=error.ConcurrencyUnavailable\n"
        "public table query read failed table=private err=ConcurrencyUnavailable\n"
        "background durable job failed owner=11 err=ConcurrencyUnavailable\n"
        "other err=ConcurrencyUnavailableExtra\n"
        "other err=ConcurrencyUnavailable\n"
        "data read-index wait failed error=ReadIndexTimeout commit=2 applied=1\n"
    )
    with path.open("a") as stream:
        for operation in ("consensus_apply", "consensus_projection", "private"):
            print(
                json.dumps(
                    dict(
                        event="slow_operation",
                        operation=operation,
                        wall_ns=101,
                        queued_ns=4,
                        shard=7,
                        apply_index=2**63,
                        query="private",
                        thread_cpu_ns=True,
                        rows_scanned=-1,
                    )
                ),
                file=stream,
            )
    evidence = admission_evidence(path)
    assert evidence["slow_operations"] == {
        op: dict(wall_ns=101, queued_ns=4, shard=7, apply_index=2**63)
        for op in ("consensus_apply", "consensus_projection")
    }
    assert evidence["counts"]["apply_behind"] == 1
    assert evidence["scheduling_failures"] == {"query": 2, "background": 1, "other": 1}
    assert "private" not in json.dumps(evidence)


@pytest.mark.parametrize(
    "body, expected",
    [
        (
            b'{"code":"transaction_precommit_aborted","message":"private"}',
            "transaction_precommit_aborted",
        ),
        (b"request deadline exceeded", "deadline_exceeded"),
        (b'{"code":"distributed_query_unavailable"}', "distributed_query_unavailable"),
        (
            b'{"responses":[{"status":503,"code":"capacity_unavailable"}]}',
            "capacity_unavailable",
        ),
        (b'{"responses":[{"status":200,"code":"capacity_unavailable"}]}', "unknown"),
        (b'{"responses":[{},{"status":503,"code":"capacity_unavailable"}]}', "unknown"),
        (b'{"code":["private"]}', "unknown"),
        (b'{"code":"private"}', "unknown"),
        (b"write unavailable private", "unknown"),
        (b"\xff", "unknown"),
    ],
)
def test_comparison_preserves_only_known_categories(body, expected):
    response = requests.Response()
    response._content = body
    assert failure_category(response) == expected


DEBT_GAUGES = frozenset(
    """
antfly_lsm_immutable_bytes antfly_lsm_immutable_memtables
antfly_lsm_retired_immutable_bytes antfly_lsm_retired_immutable_memtables
antfly_lsm_obsolete_paths_pinned_by_readers antfly_lsm_obsolete_paths_pinned_by_versions
antfly_lsm_obsolete_paths_waiting_for_retry antfly_lsm_obsolete_paths_reclaimable
antfly_data_runtime_status_groups antfly_lsm_observed_groups
antfly_lsm_oldest_sample_ns antfly_lsm_newest_sample_ns antfly_lsm_summary_collected_ns
antfly_lsm_backend_lock_wait_ns_total antfly_lsm_wal_sync_records_total
antfly_lsm_wal_sync_ns_total antfly_lsm_wal_append_ns_total
antfly_lsm_manifest_ns_total antfly_lsm_compaction_ns_total
antfly_lsm_write_pressure_ns_total antfly_lsm_wal_pressure_ns_total
antfly_lsm_immutable_flush_ns_total antfly_lsm_immutable_flushes_total
antfly_metrics_lsm_snapshot_refreshes_total antfly_metrics_lsm_snapshot_age_seconds
antfly_lsm_write_stall_l0_run_debt antfly_lsm_write_stall_l0_byte_debt
antfly_lsm_flushes_total antfly_lsm_wal_pressure_flushes_total
antfly_lsm_immutable_rotations_total antfly_data_replay_debt_sequences
antfly_data_replay_debt_groups antfly_async_index_workers_with_replay_debt
antfly_lsm_active_immutable_logical_bytes antfly_lsm_compactions_total
antfly_raft_pending_apply_entries antfly_lsm_write_stalls_total
antfly_statement_close_pending_slots
antfly_lake_query_public_binding_calls_total antfly_lake_query_public_binding_nanoseconds_total
antfly_lake_query_public_dispatch_calls_total antfly_lake_query_public_dispatch_nanoseconds_total
antfly_lake_query_public_total_calls_total antfly_lake_query_public_total_nanoseconds_total
antfly_statement_close_active
antfly_statement_close_attempts_total antfly_statement_close_accepted_total
antfly_statement_close_hint_attempts_total antfly_statement_close_hint_accepted_total
antfly_statement_close_suppressed_total antfly_statement_close_descriptor_reuses_total
antfly_statement_close_prefix_reuses_total
antfly_statement_close_retries_total antfly_statement_close_retry_sleeps_total
antfly_statement_close_retry_wait_ns_total antfly_statement_close_deferred_busy_total
antfly_statement_close_progress_waits_total antfly_statement_close_progress_wait_ns_total
antfly_statement_close_progress_retries_total
antfly_statement_close_driver_contention_total antfly_statement_close_driver_retries_total
antfly_statement_close_decision_yields_total
antfly_statement_close_deferred_clock_total antfly_statement_close_deferred_prefix_total
antfly_statement_close_deferred_timeout_total
antfly_statement_close_ns_total antfly_statement_close_admission_ns_total
antfly_statement_close_capture_ns_total antfly_statement_close_catalog_ns_total
antfly_statement_close_projection_loads_total antfly_statement_close_projection_ns_total
antfly_statement_decision_projection_reuses_total antfly_statement_decision_projection_loads_total
antfly_statement_recovery_projection_checks_total antfly_statement_recovery_projection_check_ns_total
antfly_statement_recovery_projection_reuses_total
antfly_statement_close_projection_checks_total antfly_statement_close_projection_check_ns_total
antfly_statement_close_projection_reuses_total
antfly_statement_close_slice_reuses_total antfly_statement_close_raised_targets_total
antfly_statement_close_periodic_bounded_total
antfly_statement_close_observe_ns_total antfly_statement_close_validate_ns_total
antfly_statement_close_append_ns_total antfly_statement_close_release_ns_total
antfly_statement_peer_barriers_total antfly_statement_peer_barrier_ns_total
antfly_statement_delivered_projection_checks_total antfly_statement_delivered_projection_bound_total
antfly_statement_delivered_projection_check_ns_total antfly_statement_delivered_projection_local_prefix_total
antfly_statement_local_apply_waits_total antfly_statement_local_apply_wait_ns_total
antfly_statement_visibility_waits_total antfly_statement_visibility_wait_ns_total
""".split()
)


CAPTURE_CONFLICT = re.compile(
    r'antfly_statement_capture_conflicts_total\{observed="('
    r"(?:primary|replay)_(?:mutation|capture|other)|transaction|"
    r"owner_(?:registry|transition|cold_slot|unavailable)|pin_(?:native|prefix)"
    r')"\} (\d+)'
)


def test_native_close_queue_is_separate_from_consensus(monkeypatch):
    from types import SimpleNamespace

    response = SimpleNamespace(
        raise_for_status=lambda: None,
        headers={},
        text=(
            'antfly_operation_duration_seconds_sum{operation="statement_close_queue"} 0.031\n'
            'antfly_operation_duration_seconds_sum{operation="statement_close"} 0.005\n'
            'antfly_operation_duration_seconds_sum{operation="consensus_queue"} 0.007\n'
            'antfly_operation_duration_seconds_sum{operation="unknown"} 1.0\n'
            "antfly_statement_close_raised_targets_total 7\n"
            "antfly_lake_query_public_binding_nanoseconds_total 19\n"
            "antfly_lake_query_public_dispatch_calls_total 2\n"
            "antfly_lake_query_public_total_nanoseconds_total 40\n"
            "antfly_lake_query_public_unknown_calls_total 31\n"
        ),
    )
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    assert debt_sample(SimpleNamespace(health_url="http://localhost")) == {
        "statement_close_queue_sum": 0.031,
        "statement_close_sum": 0.005,
        "consensus_queue_sum": 0.007,
        "antfly_statement_close_raised_targets_total": 7,
        "antfly_lake_query_public_binding_nanoseconds_total": 19,
        "antfly_lake_query_public_dispatch_calls_total": 2,
        "antfly_lake_query_public_total_nanoseconds_total": 40,
    }


def test_native_capture_conflicts_keep_only_bounded_states(monkeypatch):
    from types import SimpleNamespace

    response = SimpleNamespace(
        headers={},
        raise_for_status=lambda: None,
        text="\n".join(
            f'antfly_statement_capture_conflicts_total{{observed="{reason}"}} {count}'
            for reason, count in [
                ("primary_mutation", 6),
                ("primary_other", 2),
                ("replay_capture", 4),
                ("transaction", 0),
                ("owner_registry", 12),
                ("owner_cold_slot", 1),
                ("owner_unavailable", 3),
                ("owner_transition", 0),
                ("pin_native", 5),
                ("pin_prefix", 2),
                ("owner_unrecognized", 4),
                ("unknown", 1),
            ]
        ),
    )
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    assert debt_sample(SimpleNamespace(health_url="http://localhost")) == {
        "capture_primary_mutation_total": 6,
        "capture_primary_other_total": 2,
        "capture_replay_capture_total": 4,
        "capture_transaction_total": 0,
        "capture_owner_registry_total": 12,
        "capture_owner_cold_slot_total": 1,
        "capture_owner_unavailable_total": 3,
        "capture_owner_transition_total": 0,
        "capture_pin_native_total": 5,
        "capture_pin_prefix_total": 2,
    }


def metadata_read_sample(server):
    """Keep the metadata process and its scrape window distinct from data."""
    url = getattr(server, "metadata_health_url", None)
    if not url:
        return {}
    sent = time.monotonic_ns()
    response = requests.get(url + "/metrics", timeout=5, allow_redirects=False)
    received = time.monotonic_ns()
    response.raise_for_status()
    values = {}
    for line in response.text.splitlines():
        name, _, value = line.partition(" ")
        if (
            name
            in (
                "antfly_metadata_read_registrations_total",
                "antfly_metadata_read_joins_total",
                "antfly_metadata_read_submissions_total",
                "antfly_metadata_read_retries_total",
                "antfly_metadata_read_runtime_waits_total",
                "antfly_metadata_read_runtime_wait_ns_total",
                "antfly_metadata_read_coalesced_waits_total",
                # One completion per applied ReadIndex cohort. Observation
                # counts the first waiter to see it, not every joined caller.
                "antfly_metadata_read_completed_total",
                "antfly_metadata_read_submit_to_ready_ns_total",
                "antfly_metadata_read_observed_total",
                "antfly_metadata_read_ready_to_observe_ns_total",
                "antfly_service_read_index_requests_total",
            )
            and value.isdecimal()
        ):
            values[name] = int(value)
    # Older controls may only report accepted submissions. Never infer
    # zero retries or joins from an absent counter.
    if not values:
        return {}
    values.update(sent_ns=sent, received_ns=received)
    if "X-Antfly-Metrics-Generation" in response.headers:
        values["generation"] = int(response.headers["X-Antfly-Metrics-Generation"])
        values["age_ms"] = int(response.headers["X-Antfly-Metrics-Age-Ms"])
    return {"metadata_reads": values}


@pytest.mark.parametrize("progress", [False, True])
def test_metadata_quorum_probes_keep_their_own_generation(
    monkeypatch, tmp_path, progress
):
    from types import SimpleNamespace
    from conftest import _metadata_command

    args = dict(host="127.0.0.1", raft_port=1, admin_port=2, root=tmp_path)
    disabled = _metadata_command("antfly", **args)
    assert "--health-port" not in disabled
    assert disabled[disabled.index("--health") + 1] == "false"
    enabled = _metadata_command("antfly", **args, health_port=3)
    assert enabled[enabled.index("--health-port") + 1] == "3"
    assert enabled[enabled.index("--health") + 1] == "true"
    assert metadata_read_sample(SimpleNamespace()) == {}
    cohorts = {}
    if progress:
        cohorts = dict(
            antfly_metadata_read_completed_total=51,
            antfly_metadata_read_submit_to_ready_ns_total=178,
            antfly_metadata_read_observed_total=49,
            antfly_metadata_read_ready_to_observe_ns_total=0,
        )

    def get(url, *, timeout, allow_redirects):
        assert url == "http://localhost:3/metrics"
        assert timeout == 5 and not allow_redirects
        return SimpleNamespace(
            raise_for_status=lambda: None,
            headers={
                "X-Antfly-Metrics-Generation": "4",
                "X-Antfly-Metrics-Age-Ms": "817",
            },
            text=(
                "antfly_service_read_index_requests_total 51\n"
                "antfly_metadata_read_registrations_total 81\n"
                "antfly_metadata_read_joins_total 31\n"
                "antfly_metadata_read_submissions_total 53\n"
                'antfly_metadata_read_retries_total{table="private"} 7\n'
                + "".join(f"{k} {v}\n" for k, v in cohorts.items())
            ),
        )

    monkeypatch.setattr(requests, "get", get)
    sample = metadata_read_sample(
        SimpleNamespace(metadata_health_url="http://localhost:3")
    )
    values = sample["metadata_reads"]
    assert values.pop("sent_ns") <= values.pop("received_ns")
    assert values == dict(
        antfly_service_read_index_requests_total=51,
        antfly_metadata_read_registrations_total=81,
        antfly_metadata_read_joins_total=31,
        antfly_metadata_read_submissions_total=53,
        generation=4,
        age_ms=817,
        **cohorts,
    )


def debt_sample(server):
    sent = time.monotonic_ns()
    response = requests.get(
        server.health_url + "/metrics", timeout=5, allow_redirects=False
    )
    received = time.monotonic_ns()
    response.raise_for_status()
    values = {}
    for line in response.text.splitlines():
        name, _, value = line.partition(" ")
        if name in DEBT_GAUGES and value.isdecimal():
            values[name] = int(value)
        if match := CAPTURE_CONFLICT.fullmatch(line):
            values["capture_" + match[1] + "_total"] = int(match[2])
            continue
        match = re.fullmatch(
            r'antfly_operation_duration_seconds_(count|sum)\{operation="(consensus_queue|consensus_apply|consensus_projection|statement_close|statement_close_queue|flush|compaction|recovery|replay|index_repair)"\} ([0-9]+(?:\.[0-9]+)?)',
            line,
        )
        if match:
            values[match[2] + "_" + match[1]] = float(match[3])
    assert values, "missing maintenance metrics"
    if "X-Antfly-Metrics-Generation" in response.headers:
        values["metrics_generation"] = int(
            response.headers["X-Antfly-Metrics-Generation"]
        )
        values["metrics_age_ms"] = int(response.headers["X-Antfly-Metrics-Age-Ms"])
        # Cache age is the difference of two truncated millisecond clocks.
        # Bound publication in the client clock without synchronized hosts.
        age_ns = values["metrics_age_ms"] * 1_000_000
        values["published_earliest_ns"] = sent - age_ns - 1_000_000
        values["published_latest_ns"] = received - max(0, age_ns - 1_000_000)
    return values


# These gauges describe work awaiting replay or flush, and L0 stall
# pressure. Zero pressure does not imply that every compaction has run.
DRAIN_GAUGES = (
    "antfly_data_replay_debt_groups",
    "antfly_data_replay_debt_sequences",
    "antfly_async_index_workers_with_replay_debt",
    "antfly_lsm_immutable_memtables",
    "antfly_lsm_immutable_bytes",
    # A completed flush can leave an immutable pinned by an earlier reader.
    "antfly_lsm_retired_immutable_bytes",
    "antfly_lsm_retired_immutable_memtables",
    "antfly_lsm_active_immutable_logical_bytes",
    "antfly_lsm_write_stall_l0_run_debt",
    "antfly_lsm_write_stall_l0_byte_debt",
)


def drain_timeout_phase(observations, budget_ns):
    # Freeze the decision at the deadline. A later sample can diagnose
    # recovery but cannot prove what the owners had published earlier.
    for obs in reversed(observations):
        if obs["observed_after_ns"] > budget_ns:
            continue
        if not obs["fresh_owners"]:
            return "owner_coverage"
        if any(obs["gauges"].values()):
            return "debt"
        return "confirmation"
    return "no_publication"


def observe_drain(server, baseline, stopped_ns, timeout=30, *, followup=0, shards=1):
    """Require two consecutive fresh publications after ingestion stops."""
    previous = baseline.get("metrics_generation")
    if previous is None:
        return dict(state="missing_generation")
    lsm_key = "antfly_metrics_lsm_snapshot_refreshes_total"
    last_lsm = baseline.get(lsm_key)
    if last_lsm is None:
        return dict(state="missing_lsm_generation")
    clean = 0
    # Each owner in this single-table fixture must have been sampled
    # again. HTTP and LSM cache generations alone cannot establish this.
    last_owner = baseline.get("antfly_lsm_newest_sample_ns", 0)
    observations = []
    # Follow a missed deadline to distinguish delayed flush from persistent
    # debt. Later observations never turn a timeout into a passing result.
    deadline = stopped_ns + int(timeout * 1e9)
    until = deadline + int(followup * 1e9)
    while timeout > 0 and time.monotonic_ns() < until:
        sample = debt_sample(server)
        generation = sample.get("metrics_generation")
        if generation is None or generation < previous:
            return dict(state="discontinuity", observations=observations)
        if generation > previous and sample["published_earliest_ns"] >= stopped_ns:
            lsm = sample.get(lsm_key)
            if lsm is None or lsm < last_lsm:
                return dict(state="lsm_discontinuity", observations=observations)
            gauges = {key: sample.get(key) for key in DRAIN_GAUGES}
            groups = sample.get("antfly_data_runtime_status_groups")
            observed_groups = sample.get("antfly_lsm_observed_groups")
            oldest = sample.get("antfly_lsm_oldest_sample_ns")
            newest = sample.get("antfly_lsm_newest_sample_ns")
            collected = sample.get("antfly_lsm_summary_collected_ns")
            if None in (groups, observed_groups, oldest, newest, collected):
                return dict(state="missing_owner_coverage", observations=observations)
            # The HTTP cache timestamps the start of rendering. The linked
            # provider publishes gauges and oldest/newest from the very
            # same summary. Its integer LSM age gauge measures time since
            # "oldest" too, so subtracting it again would count age twice.
            fresh = (
                observed_groups == groups == shards
                and last_owner < oldest <= newest <= collected
                and sample["published_earliest_ns"] - (collected - oldest) >= stopped_ns
            )
            observations.append(
                dict(
                    generation=generation,
                    gauges=gauges,
                    lsm_generation=lsm,
                    groups=groups,
                    observed_groups=observed_groups,
                    oldest_ns=oldest,
                    newest_ns=newest,
                    collected_ns=collected,
                    fresh_owners=fresh,
                    lsm_age_seconds=sample.get(
                        "antfly_metrics_lsm_snapshot_age_seconds"
                    ),
                    immutable_flushes=sample.get("antfly_lsm_immutable_flushes_total"),
                    flushes=sample.get("antfly_lsm_flushes_total"),
                    rotations=sample.get("antfly_lsm_immutable_rotations_total"),
                    observed_after_ns=time.monotonic_ns() - stopped_ns,
                )
            )
            if None in gauges.values():
                return dict(state="missing_gauge", observations=observations)
            # A new HTTP generation can repeat a stale LSM snapshot.
            # A duplicate cannot count as another clean observation.
            if (
                generation != previous + 1
                or lsm != last_lsm + 1
                or not fresh
                or any(gauges.values())
            ):
                clean = 0
            previous = generation
            if lsm == last_lsm:
                continue
            last_lsm = lsm
            last_owner = max(last_owner, newest)
            if fresh and not any(gauges.values()):
                clean += 1
                if clean == 2:
                    observed = observations[-1]["observed_after_ns"]
                    first = observations[-2]["observed_after_ns"]
                    late = stopped_ns + observed > deadline
                    result = dict(
                        state="timeout" if late else "drained",
                        first_clean_ns=first,
                        confirmed_ns=observed,
                        observations=observations,
                    )
                    if late:
                        result["late_drain_ns"] = observed
                        result["timeout_phase"] = drain_timeout_phase(
                            observations, deadline - stopped_ns
                        )
                    return result
        time.sleep(0.5)
    return dict(
        state="timeout",
        timeout_phase=drain_timeout_phase(observations, deadline - stopped_ns),
        observations=observations,
    )


def drain_sample(generation, debt=0):
    return dict(
        dict.fromkeys(DRAIN_GAUGES, 0),
        metrics_generation=generation,
        antfly_metrics_lsm_snapshot_refreshes_total=generation,
        antfly_data_runtime_status_groups=1,
        antfly_lsm_observed_groups=1,
        antfly_lsm_oldest_sample_ns=generation,
        antfly_lsm_newest_sample_ns=generation,
        antfly_lsm_summary_collected_ns=generation,
        published_earliest_ns=100,
        antfly_lsm_immutable_bytes=debt,
    )


def test_drain_deadline_includes_slow_reader_shutdown(monkeypatch):
    # The last write completed at 100. A reader took until 170 to return.
    # A still-clean sample at 210 misses the 100 ns deadline.
    sample = drain_sample
    queue = iter([sample(2), sample(3)])
    clock = iter([170, 180, 190, 210])
    monkeypatch.setitem(observe_drain.__globals__, "debt_sample", lambda _: next(queue))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    monkeypatch.setattr(time, "monotonic_ns", lambda: next(clock))
    result = observe_drain(None, sample(1), 100, 1e-7, followup=1)
    assert result["state"] == "timeout" and result["confirmed_ns"] == 110


@pytest.mark.parametrize(
    "gauge",
    ["antfly_lsm_retired_immutable_bytes", "antfly_lsm_retired_immutable_memtables"],
)
def test_drain_requires_independent_reclamation_after_flush(monkeypatch, gauge):
    assert gauge in DEBT_GAUGES
    queue = iter(
        [
            drain_sample(2),
            {**drain_sample(3), gauge: 1},
            drain_sample(4),
            drain_sample(5),
        ]
    )
    monkeypatch.setitem(observe_drain.__globals__, "debt_sample", lambda _: next(queue))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    monkeypatch.setattr(time, "monotonic_ns", lambda: 100)
    result = observe_drain(None, drain_sample(1), 100)
    assert result["state"] == "drained"
    assert [row["gauges"][gauge] for row in result["observations"]] == [0, 1, 0, 0]


def test_drain_rejects_stale_samples_gaps_and_restart(monkeypatch):
    sample = drain_sample
    queue = iter(
        [
            sample(1),
            sample(2),
            sample(4),
            sample(5, 1),
            sample(6),
            sample(6),
            sample(7),
            sample(1),
            {},
        ]
    )
    monkeypatch.setitem(observe_drain.__globals__, "debt_sample", lambda _: next(queue))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    monkeypatch.setattr(time, "monotonic_ns", lambda: 100)
    result = observe_drain(None, sample(1), 100)
    assert result["state"] == "drained"
    assert [row["generation"] for row in result["observations"]] == [2, 4, 5, 6, 7]
    assert observe_drain(None, sample(7), 100)["state"] == "discontinuity"
    assert observe_drain(None, sample(1), 100)["state"] == "discontinuity"
    assert observe_drain(None, {}, 100)["state"] == "missing_generation"
    assert observe_drain(None, sample(1), 100, 0)["state"] == "timeout"
    key = "antfly_metrics_lsm_snapshot_refreshes_total"
    queue = iter([sample(2), {**sample(3), key: 2}, sample(4), sample(5)])
    result = observe_drain(None, sample(1), 100)
    assert [row["lsm_generation"] for row in result["observations"]] == [2, 2, 4, 5]
    queue = iter([{**sample(3), key: 1}])
    assert observe_drain(None, sample(2), 100)["state"] == "lsm_discontinuity"
    queue = iter(
        [
            sample(2),
            dict(sample(3), antfly_lsm_observed_groups=0),
            sample(4),
            dict(sample(5), antfly_lsm_oldest_sample_ns=4),
            sample(6),
            dict(
                sample(7), antfly_lsm_oldest_sample_ns=5, antfly_lsm_newest_sample_ns=6
            ),
            sample(8),
            sample(9),
        ]
    )
    coverage = observe_drain(None, sample(1), 100)
    assert coverage["state"] == "drained"
    assert [r["fresh_owners"] for r in coverage["observations"]] == [
        True,
        False,
        True,
        False,
        True,
        False,
        True,
        True,
    ]
    queue = iter([dict(sample(2), antfly_lsm_newest_sample_ns=None)])
    assert observe_drain(None, sample(1), 100)["state"] == "missing_owner_coverage"
    queue = iter([sample(2, 1), sample(3), sample(4)])
    clock = iter([100, 101, 201, 202, 301, 302])
    monkeypatch.setattr(time, "monotonic_ns", lambda: next(clock))
    late = observe_drain(None, sample(1), 100, 1e-7, followup=1)
    assert late["state"] == "timeout" and late["late_drain_ns"] == 202
    assert late["timeout_phase"] == "debt"
    queue = iter([sample(2), sample(3)])
    clock = iter([100, 199, 201, 202])
    confirmation = observe_drain(None, sample(1), 100, 1e-7, followup=1)
    assert confirmation["state"] == "timeout"
    assert confirmation["timeout_phase"] == "confirmation"
    assert confirmation["first_clean_ns"] == 99
    assert confirmation["confirmed_ns"] == 102
    clock = iter([100, 101, 201])
    queue = iter([dict(sample(2), antfly_lsm_observed_groups=0)])
    stale = observe_drain(None, sample(1), 100, 1e-7)
    assert stale["state"] == "timeout"
    assert stale["timeout_phase"] == "owner_coverage"
    empty = observe_drain(None, sample(1), 100, 0)
    assert empty["timeout_phase"] == "no_publication"


def publication_interval(left, right, origin, slow):
    """Bound overlap with publication, without inferring causality or sample time."""
    if origin is None or any("published_earliest_ns" not in s for s in (left, right)):
        return None
    start = left["published_earliest_ns"] - origin
    end = right["published_latest_ns"] - origin
    return dict(
        min_ns=max(0, right["published_earliest_ns"] - left["published_latest_ns"]),
        max_ns=end - start,
        possible_slow_batches=[
            r["batch"]
            for r in slow
            if r["start_ns"] < end and r["start_ns"] + r["confirmed_ns"] > start
        ],
    )


def maintenance_windows(receipts, samples, origin=None):
    """Compare distinct counter observations. The server caches metrics for 5s.

    These are scrape boundaries, not commit timestamps. Missing counters
    and resets are not zero work. A pause can straddle a cache refresh.
    """
    slow = [r for r in receipts if r.get("confirmed_ns", 0) > 250000000]
    windows = []
    previous = None
    left = {}
    crossed_pause = False
    for i, right in enumerate(samples):
        counters = {
            k: v for k, v in right.items() if k.endswith(("_total", "_sum", "_count"))
        }
        crossed_pause |= right["after_pause"]
        # Older servers expose only the cached body. Equal counters
        # cannot prove a refresh in that case.
        generation = right.get("metrics_generation")
        if not counters or (
            previous is not None
            and (
                generation == left.get("metrics_generation")
                if generation is not None
                else counters == previous
            )
        ):
            continue
        if previous is None:
            previous, left = counters, right
            continue
        first, last = left["batch"], right["batch"]
        assert 0 <= first <= last <= len(receipts)
        group = receipts[first:last]
        assert all(r["batch"] == i for i, r in enumerate(group, first + 1))
        if generation is not None and generation < left.get("metrics_generation", 0):
            phase = "restart"
        elif i == len(samples) - 1:
            phase = "drain"
        elif crossed_pause or left["after_pause"]:
            phase = "pause_overlap"
        elif left is samples[0]:
            phase = "startup"
        else:
            phase = "active"
        delta = {}
        resets = []
        for key in sorted(left.keys() & right.keys()) if phase != "restart" else ():
            if not key.endswith(("_total", "_sum", "_count")):
                continue
            if right[key] < left[key]:
                resets.append(key)
                continue
            delta[key] = right[key] - left[key]
        windows.append(
            dict(
                phase=phase,
                after_batch=first,
                through_batch=last,
                elapsed_ns=right["time_ns"] - left["time_ns"],
                publication=None
                if phase == "restart"
                else publication_interval(left, right, origin, slow),
                slow_batches=[
                    r["batch"] for r in group if r.get("confirmed_ns", 0) > 250000000
                ],
                delta=delta,
                resets=resets,
            )
        )
        previous, left = counters, right
        crossed_pause = False
    return windows


def test_maintenance_windows_separate_pauses_resets_and_drain():
    samples = [
        dict(
            batch=i, time_ns=t, after_pause=p, sync_total=v, queue_sum=t / 2, depth=123
        )
        for i, t, p, v in [
            (0, 0, False, 3),
            (1, 10, False, 7),
            (1, 20, True, 9),
            (2, 30, False, 2),
            (3, 40, False, 4),
        ]
    ]
    receipts = [
        dict(batch=i, confirmed_ns=250000001 if i == 2 else 250000000)
        for i in range(1, 4)
    ]
    # Repeat the cached observation, changing only the live gauge.
    samples.insert(1, dict(samples[0], time_ns=5, depth=7))
    active, pause, resumed, drain = maintenance_windows(receipts, samples)
    assert active["phase"] == "startup" and active["slow_batches"] == []
    assert active["elapsed_ns"] == 10
    assert resumed["phase"] == "pause_overlap"
    assert active["delta"] == {"sync_total": 4, "queue_sum": 5}
    assert pause["phase"] == "pause_overlap" and pause["delta"]["sync_total"] == 2
    assert resumed["resets"] == ["sync_total"] and resumed["slow_batches"] == [2]
    assert "sync_total" not in resumed["delta"]
    assert drain["phase"] == "drain"


def test_maintenance_fresh_idle_sample_differs_from_repeated_cache():
    samples = [
        dict(
            batch=i,
            time_ns=i * 10,
            after_pause=False,
            sync_total=8,
            metrics_generation=g,
        )
        for i, g in enumerate((5, 5, 6, 7, 1))
    ]
    receipts = [dict(batch=i, confirmed_ns=1) for i in range(1, 5)]
    first, idle, restarted = maintenance_windows(receipts, samples)
    assert first["through_batch"] == 2
    assert idle["phase"] == "active" and idle["delta"]["sync_total"] == 0
    assert restarted["phase"] == "restart" and not restarted["delta"]


def recovery_windows(receipts, pauses, width=20):
    """Compare equal numbers of replacements without crossing another pause."""
    cuts = [0, *(item["after_batch"] for item in pauses), len(receipts)]
    for i, item in enumerate(pauses, 1):
        cut = cuts[i]
        size = min(width, cut - cuts[i - 1], cuts[i + 1] - cut)
        if size:
            item["before"], item["after"] = chronological_writes(
                receipts[cut - size : cut + size], size
            )


def test_pause_windows_stay_within_each_epoch():
    rows = [
        {"rows": 24, "batch": i, "status": "committed", "confirmed_ns": 5}
        for i in range(1, 12)
    ]
    pauses = [{"after_batch": 4}, {"after_batch": 8}]
    recovery_windows(rows, pauses)
    assert pauses[0]["after"]["last"] == 8
    assert pauses[1]["before"]["first"] == 6
    assert pauses[1]["after"]["confirmed"] == 3


REPLACEMENT_WINDOW = 200


def chronological_writes(receipts, width=REPLACEMENT_WINDOW):
    windows = []
    for start in range(0, len(receipts), width):
        group = receipts[start : start + width]
        values = [r["confirmed_ns"] for r in group if "confirmed_ns" in r]
        windows.append(
            {
                "first": group[0]["batch"],
                "last": group[-1]["batch"],
                "over_250ms": sum(v > 250000000 for v in values),
                "confirmed": len(values),
                "batch_latency": write_distribution(group),
            }
        )
    return windows


def test_chronological_writes_separate_incomplete_and_strict_slow():
    rows = [
        {"rows": 24, "status": "committed", "batch": i, "ack_ns": v, "confirmed_ns": v}
        for i, v in enumerate((250000000, 250000001, 500000000), 1)
    ]
    del rows[-1]["confirmed_ns"]
    a, b = chronological_writes(rows, 2)
    assert (a["first"], a["last"], a["over_250ms"]) == (1, 2, 1)
    assert (b["first"], b["confirmed"], b["over_250ms"]) == (3, 0, 0)


def write_distribution(receipts):
    """Separate initial responses from confirmation, including pending decisions."""

    def summary(group, field):
        values = sorted(row[field] for row in group if field in row)
        return {
            "samples": len(values),
            **{
                f"p{p}_ms": values[(p * len(values) + 99) // 100 - 1] / 1e6
                for p in (50, 95, 99)
                if values
            },
        }

    result = {}
    for size in sorted({r["rows"] for r in receipts}):
        group = [r for r in receipts if r["rows"] == size]
        result[str(size)] = {
            "ack": summary(group, "ack_ns"),
            "confirmed": summary(group, "confirmed_ns"),
            "outcomes": dict(Counter(r["status"] for r in group)),
        }
    return result


def test_distribution_separates_batch_size_and_missing_confirmation():
    result = write_distribution(
        [
            {"rows": 24, "status": "committed_pending", "ack_ns": 1_000_000},
            {
                "rows": 120,
                "status": "committed",
                "ack_ns": 2_000_000,
                "confirmed_ns": 3_000_000,
            },
        ]
    )
    assert result["24"]["ack"]["p50_ms"] == 1
    assert result["24"]["confirmed"] == {"samples": 0}
    assert result["120"]["confirmed"]["p99_ms"] == 3


def measured_write(write, ids, shift, receipts, *, origin=None, finish=None):
    """Submit once, preserving the first response even if confirmation fails."""
    before = time.monotonic_ns()
    receipt = dict(batch=shift, rows=len(ids))
    if origin is not None:
        receipt["start_ns"] = before - origin

    def acknowledged(status):
        receipt.update(status=status, ack_ns=time.monotonic_ns() - before)
        receipts.append(receipt)

    try:
        write(ids, shift, acknowledged)
    except (requests.RequestException, AssertionError) as exc:
        response = getattr(exc, "response", None)
        # Never record keys, request bodies, exception text or response messages.
        return dict(
            batch=shift,
            phase="confirmation" if "ack_ns" in receipt else "submission",
            acknowledged=receipt.get("status"),
            error=type(exc).__name__,
            category=failure_category(response),
            method=getattr(getattr(exc, "request", None), "method", None),
            status=getattr(response, "status_code", None),
            elapsed_ms=(time.monotonic_ns() - before) // 1000000,
        )
    assert "ack_ns" in receipt
    receipt["confirmed_ns"] = (finish or time.monotonic_ns)() - before
    return None


def overlapping_writes(receipts, start, end):
    """Intersect client intervals, including time spent confirming a pending write."""
    overlaps = []
    for receipt in receipts:
        if "confirmed_ns" not in receipt:
            continue
        before = receipt["start_ns"]
        finish = before + receipt["confirmed_ns"]
        overlap = min(end, finish) - max(start, before)
        if overlap > 0:
            overlaps.append(dict(batch=receipt["batch"], overlap_ns=overlap))
    return overlaps


def test_writer_intervals_share_reader_origin_and_exclude_boundary_touches(monkeypatch):
    ticks = iter((110, 120, 140))
    monkeypatch.setattr(time, "monotonic_ns", lambda: next(ticks))
    receipts = []
    measured_write(
        lambda ids, shift, ack: ack("committed_pending"),
        range(24),
        1,
        receipts,
        origin=100,
    )
    assert receipts[0]["start_ns"] == 10
    assert receipts[0]["ack_ns"] == 10
    receipts.append(dict(batch=2, start_ns=40, ack_ns=1))
    assert overlapping_writes(receipts, 25, 45) == [dict(batch=1, overlap_ns=15)]
    assert not overlapping_writes(receipts, 0, 10)
    assert not overlapping_writes(receipts, 40, 50)


@pytest.mark.parametrize("pending", [False, True])
def test_comparison_preserves_failure_phase_without_resubmission(pending):
    calls = []
    receipts = []

    def write(ids, shift, acknowledge):
        calls.append(shift)
        if pending:
            acknowledge("committed_pending")
        response = requests.Response()
        response.request = requests.Request(
            "GET" if pending else "POST", "https://example.org/private-key"
        ).prepare()
        response.status_code = 503
        response.raise_for_status()

    failure = measured_write(write, range(24), 7, receipts)
    assert calls == [7] and len(receipts) == int(pending)
    assert failure["phase"] == ("confirmation" if pending else "submission")
    assert failure["method"] == ("GET" if pending else "POST")
    assert failure["status"] == 503 and "private-key" not in json.dumps(failure)
    if pending:
        assert receipts[0]["status"] == "committed_pending"
        assert "confirmed_ns" not in receipts[0]


def test_comparison_rejects_disk_pressure(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(
        shutil, "disk_usage", lambda path: SimpleNamespace(free=15 << 30)
    )
    with pytest.raises(AssertionError, match="disk headroom"):
        require_disk_headroom(".")


def check_read(
    response,
    expected,
    active,
    exact,
    routes=None,
    *,
    proof=None,
    shards=0,
    sample=None,
    mode="published",
    expected_groups=None,
):
    if response.status_code != 200:
        if routes is not None:
            routes["failure_" + failure_category(response)] += 1
        return f"http_{response.status_code}"
    result, issue = hourly_query_result(response.json())
    if issue:
        return issue
    if result["status"] != 200:
        return f"query_{result['status']}"
    if not exact_hourly_total(result, sum(expected.values())):
        return "inexact_total"
    errors = list(histogram_errors("h", hourly_buckets(result, "h"), expected))
    if errors:
        return errors[0]
    profile = result.get("profile", {})
    if not isinstance(profile, dict):
        return "invalid_profile"
    if active != (profile.get("statement_read_time") is not None):
        return "wrong_activation"
    route = profile.get("aggregation_execution")
    if active and not str(result.get("revision_token", "")).startswith("rev3_"):
        return "missing_timeline_token"
    if exact and not scan_route(route, forced_native=active):
        return "unexpected_exact_route"
    if active:
        instant = profile["statement_read_time"]
        if not valid_instant(instant):
            return "missing_logical_read_time"
        observations = result.get("shard_reads") or []
        issue = shard_proof_error(
            observations,
            shards,
            mode,
            quiet=proof is not None,
            expected_groups=expected_groups,
        )
        if issue:
            return issue
    if proof is not None:
        if not exact and route != "materialized_temporal":
            return "missing_materialization"
        proof["route"] = route
        if active:
            proof.update(
                revisions={
                    row["group_id"]: row["consistency"]["read_revision"]
                    for row in observations
                },
                instant=int(instant),
            )
    # An unrestricted primary scan can be correct but cannot substitute
    # for a working materialization. Only replay and transient readiness
    # can move an ordinary indexed request onto the exact path here.
    if (
        not exact
        and proof is None
        and route
        not in (
            "materialized_temporal",
            "scan_stale_temporal_index",
            "scan_temporal_index_not_ready",
        )
    ):
        return "unexpected_normal_route"
    if routes is not None:
        routes[route or "unreported"] += 1
    if sample is not None:
        # Keep one reference until the client stops its latency clock.
        # Avoid reparsing the response or timing the telemetry reduction.
        sample.append(result)
    return "ok"


def timed_read(client, url, query, *args, **kwargs):
    """Time the buffered response separately while keeping checks inside the total."""
    delivered = None
    try:
        response = client.post(url, json=query, timeout=180)
        delivered = time.monotonic_ns()
        status = check_read(response, *args, **kwargs)
    except requests.RequestException as exc:
        # Response.json() can also raise RequestException, after delivery.
        status = type(exc).__name__
    return status, delivered, time.monotonic_ns()


def read_clocks_ns(started, delivered, finished):
    return dict(
        client_ns=finished - started,
        delivery_ns=None if delivered is None else delivered - started,
    )


def probe_read(client, url, query, *args, timing=None, **kwargs):
    # A lost reply to a quiet or sentinel read invalidates the run. Keep
    # its bounded failure status until record_workload saves the evidence.
    started = time.monotonic_ns()
    status, delivered, finished = timed_read(client, url, query, *args, **kwargs)
    if timing is not None:
        timing.update(status=status, **read_clocks_ns(started, delivered, finished))
    return status


def require_read_probes(report):
    assert report["initial"] == "ok", report["initial"]
    assert report["final"] == ["ok", "ok"], report["final"]
    assert report["sentinel"] == ["ok", "ok"], report["sentinel"]


def route_rates(counts, elapsed_ns):
    """Count verified completions over the same wall interval across routes."""
    if elapsed_ns <= 0:
        return None
    return {key: count * 1e9 / elapsed_ns for key, count in counts.items()}


class ReaderWindow:
    """Order client starts and the final receipt on the same clock."""

    def __init__(self):
        self.stop = Event()
        self.lock = Lock()
        self.end = None
        self.last_response_ns = 0
        self.wakeup = None

    @contextmanager
    def timers(self, count):
        # On Darwin, a timed Event.wait can wake more than one 100 ms
        # slot late even with no requests. Give each paced reader its own
        # kernel selector. Closing one peer broadcasts EOF to all waiters
        # at the final receipt, without polling or spinning.
        if not count:
            yield ()
            return
        signal, wakeup = socket.socketpair()
        with signal, wakeup, ExitStack() as stack:
            timers = [
                stack.enter_context(selectors.DefaultSelector()) for _ in range(count)
            ]
            for timer in timers:
                timer.register(signal, selectors.EVENT_READ)
            self.wakeup = wakeup
            try:
                yield timers
            finally:
                self.wakeup = None

    def wait_for_slot(self, timer, deadline_ns):
        # Always return to the original monotonic schedule after a short
        # wake. start() assigns the actual dispatch slot after a late wake.
        while (remaining := deadline_ns - time.monotonic_ns()) > 0:
            if timer.select(remaining / 1e9):
                return False
        return not self.stop.is_set()

    def record_reader(self, completions):
        # Each reader issues sequentially. Publish just its last response,
        # including errors, after the timed loop and before the reader joins.
        if completions:
            with self.lock:
                self.last_response_ns = max(self.last_response_ns, completions[-1][1])

    def workload_end_ns(self):
        # Read after joining all readers. Isolated reads finish before the
        # writer starts. A write-only run ends at its last receipt.
        return max(self.end or 0, self.last_response_ns)

    def start(self, origin, period):
        # Take the timestamp after log inspection, which can cross a slot.
        # Only clock access is serialized. Never hold this lock across a POST.
        with self.lock:
            if self.end is not None:
                return None
            started = time.monotonic_ns()
        return started, (started - origin) // period + 1 if period else 0

    def close(self):
        with self.lock:
            if self.end is None:
                self.end = time.monotonic_ns()
                self.stop.set()
                if self.wakeup is not None:
                    self.wakeup.close()
            return self.end


def test_paced_readers_share_the_end_signal_and_release_all_timers():
    window = ReaderWindow()
    with window.timers(4) as timers:
        assert all(not timer.select(0) for timer in timers)
        end = window.close()
        # EOF is level triggered. No receiver consumes another's signal.
        assert all(timer.select(0.5) for timer in timers)
        assert all(not window.wait_for_slot(timer, end + 1) for timer in timers)
        assert window.start(end, 100) is None
        assert window.close() == end
    assert window.wakeup is None
    assert all(timer.get_map() is None for timer in timers)


def test_unpaced_reader_never_allocates_a_timer(monkeypatch):
    def unexpected():
        pytest.fail("unpaced readers must not allocate a timer")

    monkeypatch.setattr(socket, "socketpair", unexpected)
    window = ReaderWindow()
    with window.timers(0) as timers:
        assert not timers
        window.close()


def test_pacing_keeps_the_absolute_deadline_and_skips_elapsed_slots(monkeypatch):
    window = ReaderWindow()
    ticks = iter([50, 90, 345, 349])
    monkeypatch.setattr(time, "monotonic_ns", lambda: next(ticks))
    waits = []

    class Timer:
        def select(self, timeout):
            waits.append(timeout)
            return []

    assert window.wait_for_slot(Timer(), 100)
    assert waits == [50 / 1e9, 10 / 1e9]
    assert window.start(0, 100) == (349, 4)


def test_reader_window_uses_dispatch_slot_and_closes_at_final_confirmation(monkeypatch):
    window = ReaderWindow()
    ticks = iter((1100, 1200, 1301, 1310))
    monkeypatch.setattr(time, "monotonic_ns", lambda: next(ticks))
    receipts = []

    def write(ids, shift, ack):
        ack("committed_pending")
        # A reader delayed in setup missed slots 1 through 3. Its request
        # starts before confirmation but finishes after the writer stops.
        assert window.start(1000, 100) == (1301, 4)

    measured_write(write, range(24), 1, receipts, origin=1000, finish=window.close)
    assert window.stop.is_set()
    assert window.close() == 1100 + receipts[0]["confirmed_ns"] == 1310
    assert window.start(1000, 100) is None
    assert window.start(1000, 0) is None
    stream = reader_stream([(1301, 1410, 4, "scan")], 1000, window.end, 100)
    assert (stream["missed"], stream["issued"], stream["drained"]) == (3, 1, 1)


def test_reader_end_uses_last_response_including_drained_errors(monkeypatch):
    window = ReaderWindow()
    window.record_reader([])
    window.record_reader([(1, 4, 0, "scan")])
    assert window.workload_end_ns() == 4  # isolated reads
    monkeypatch.setattr(time, "monotonic_ns", lambda: 10)
    assert window.close() == window.workload_end_ns() == 10
    window.record_reader([(2, 6, 0, "scan"), (7, 17, 0, None)])
    window.record_reader([(5, 12, 0, "materialized_temporal")])
    assert window.close() == 10
    assert window.workload_end_ns() == 17
    empty = ReaderWindow()
    assert empty.close() == empty.workload_end_ns() == 10


def reader_stream(events, origin, end, period):
    """Count attempts in [origin, end). Each event retains its chosen 1-based slot."""
    offered = (end - origin + period - 1) // period if period else None
    issued = completed = correct = overruns = late_slots = 0
    previous_slot = 0
    for started, finished, slot, route in events:
        if period:
            # Two dispatches in the same slot cannot make up a skipped one.
            assert slot > previous_slot, (previous_slot, slot)
            previous_slot = slot
        if started >= end:
            # Shutdown may race with starting a POST after the last receipt.
            continue
        issued += 1
        if finished < end:
            completed += 1
            correct += route is not None
        if period:
            # A short request dispatched late can cross a slot boundary.
            # One long request can instead cost many unissued slots.
            overruns += finished - started > period
            late_slots += finished > origin + slot * period
    return dict(
        scheduled=offered,
        issued=issued,
        completed=completed,
        correct=correct,
        drained=issued - completed,
        started_after_window=len(events) - issued,
        missed=offered - issued if period else None,
        overruns=overruns if period else None,
        slot_overruns=late_slots if period else None,
    )


def test_fixed_rate_reader_cannot_hide_missed_slot_with_duplicate_dispatch():
    with pytest.raises(AssertionError):
        reader_stream([(0, 20, 1, "scan"), (40, 50, 1, "scan")], 0, 200, 100)


def test_reader_stream_separates_missed_slots_from_drain_and_failures():
    events = [
        (1000, 1250, 1, "scan"),
        (1290, 1310, 3, None),
        (1400, 1500, 5, "scan"),
        (1500, 1510, 6, "scan"),
    ]
    assert reader_stream(events, 1000, 1500, 100) == dict(
        scheduled=5,
        issued=3,
        completed=2,
        correct=1,
        drained=1,
        started_after_window=1,
        missed=2,
        overruns=1,
        slot_overruns=2,
    )
    # The final partial interval offers a slot. No submission is a miss.
    assert reader_stream([], 1000, 1501, 100)["missed"] == 6


def test_reader_stream_unpaced_has_no_imputed_schedule():
    data = reader_stream([(10, 12, 0, "scan"), (13, 20, 0, None)], 10, 19, 0)
    assert data["issued"] == 2 and data["completed"] == data["drained"] == 1
    for field in ("scheduled", "missed", "overruns", "slot_overruns"):
        assert data[field] is None


def pacing_by_intent(streams, observations=None, *, origin=0, period=0):
    """Compare actual request mix with the slots offered to each reader."""
    total = sum(s["issued"] for s in streams)
    scheduled = sum(s["scheduled"] or 0 for s in streams)
    result = {}
    for kind in ("normal", "forced"):
        readers = [s for s in streams if s["kind"] == kind]
        if not readers:
            continue
        issued = sum(s["issued"] for s in readers)
        offered = (
            sum(s["scheduled"] for s in readers)
            if readers[0]["scheduled"] is not None
            else None
        )
        result[kind] = dict(
            readers=len(readers),
            issued=issued,
            issued_share=issued / total if total else None,
            scheduled=offered,
            scheduled_share=offered / scheduled if scheduled else None,
            missed=offered - issued if offered is not None else None,
            issued_fraction=issued / offered if offered else None,
        )
        if offered and observations is not None:
            # Compare exactly against the slot deadline before histogram
            # rounding. Missed offers have no latency or execution route.
            limit = CLIENT_TARGET_MS[kind] * 1_000_000
            required = (99 * offered + 99) // 100
            on_time = sum(
                1
                for client, events in observations
                if client == kind
                for _, finished, slot, route in events
                if route is not None and finished < origin + (slot - 1) * period + limit
            )
            result[kind].update(
                offered_rank=required,
                on_time=on_time,
                offered_target_met=on_time >= required if issued >= required else None,
            )
    return result


def test_offered_p99_needs_enough_verified_slots_below_the_deadline():
    ms = 1_000_000
    events = [(i * 100 * ms, (i * 100 + 3) * ms, i + 1, "scan") for i in range(197)]

    def observe():
        stream = dict(kind="forced", scheduled=200, issued=len(events))
        return pacing_by_intent([stream], [("forced", events)], period=100 * ms)[
            "forced"
        ]

    assert observe()["offered_target_met"] is None
    # 197 fast and one slow response pass issued p99, but two missed
    # offers require 198 below-target completions for the offered rank.
    events.append((19700 * ms, 20050 * ms, 198, "scan"))
    assert observe()["offered_target_met"] is False
    events[-1] = (19710 * ms, 19900 * ms, 198, "scan")  # dispatch delay counts
    assert observe()["offered_target_met"] is False
    events[-1] = (19710 * ms, 19900 * ms - 1, 198, None)
    assert observe()["offered_target_met"] is False
    events[-1] = (19710 * ms, 19900 * ms - 1, 198, "scan")
    assert observe()["offered_target_met"] is True


def test_pacing_by_intent_keeps_missed_slots_and_drained_failures_in_mix():
    normal = [(0, 10, 1, "scan"), (100, 110, 2, "scan"), (200, 210, 3, "scan")]
    forced = [(0, 300, 1, None)]
    streams = [
        dict(kind=kind, **reader_stream(events, 0, 250, 100))
        for kind, events in [("normal", normal)] * 3 + [("forced", forced)]
    ]
    paced = pacing_by_intent(streams)
    assert paced["normal"]["issued_share"] == 0.9
    assert paced["normal"]["scheduled_share"] == 0.75
    assert paced["normal"]["issued_fraction"] == 1
    assert paced["forced"] == dict(
        readers=1,
        issued=1,
        issued_share=0.1,
        scheduled=3,
        scheduled_share=0.25,
        missed=2,
        issued_fraction=1 / 3,
    )
    unpaced = pacing_by_intent(
        [dict(kind="normal", **reader_stream(normal, 0, 250, 0))]
    )
    assert unpaced["normal"]["issued_share"] == 1
    for field in ("scheduled", "scheduled_share", "missed", "issued_fraction"):
        assert unpaced["normal"][field] is None
    assert pacing_by_intent([]) == {}


def latency_quantiles(bins):
    """Convert the merged microsecond histogram only after measurement."""
    return {
        f"p{p}_ms": nearest_rank(bins, p) / 1_000 if bins else None
        for p in (50, 95, 99)
    }


def client_latencies(latency):
    """Keep route evidence separate from the latency of all client attempts."""
    normal, forced = Counter(), Counter()
    fallback = other = 0
    for key, bins in latency.items():
        kind, route = key.split("/", 1)
        if route == "failed":
            continue
        if kind == "forced":
            # check_read can accept reason-specific scan_* on legacy arms.
            assert scan_route(route)
            forced.update(bins)
        else:
            normal.update(bins)
            if scan_route(route):
                fallback += bins.total()
            elif route != "materialized_temporal":
                other += bins.total()

    def summary(bins):
        return dict(count=bins.total(), **latency_quantiles(bins))

    def attempts(successes, failures):
        return dict(**summary(successes + failures), failures=failures.total())

    materialized = normal.total() - fallback - other
    normal_failed = latency.get("normal/failed", Counter())
    forced_failed = latency.get("forced/failed", Counter())
    return dict(
        attempts=dict(
            normal=attempts(normal, normal_failed),
            forced=attempts(forced, forced_failed),
            all=attempts(normal + forced, normal_failed + forced_failed),
        ),
        normal=dict(
            **summary(normal),
            materialized_count=materialized,
            materialized_fraction=materialized / normal.total()
            if normal and not other
            else None,
            fallback_count=fallback,
            other_count=other,
            fallback_fraction=fallback / normal.total()
            if normal and not other
            else None,
        ),
        forced=summary(forced),
    )


def reader_clocks(streams, deliveries, *, origin=0, period=0):
    """Reduce paired response and validation times after all readers stop.

    Include drained requests and failed checks. A POST that raised has only
    a time to failure. The official latency still covers the whole attempt.
    """
    groups = defaultdict(
        lambda: dict(delivery=Counter(), validation=Counter(), post_failure=Counter())
    )
    for (kind, events), stamps in zip(streams, deliveries, strict=True):
        for (started, finished, slot, route), delivered in zip(
            events, stamps, strict=True
        ):
            for key in (kind, kind + "/" + (route or "failed")):
                bins = groups[key]
                if period:
                    # Use the slot selected at actual dispatch. Never synthesize
                    # samples for skipped slots or drop a late response at drain.
                    due = origin + (slot - 1) * period
                    assert slot > 0 and due <= started < due + period
                    for name, stamp in (
                        ("dispatch_delay", started),
                        ("scheduled_to_finish", finished),
                    ):
                        bins.setdefault(name, Counter())[
                            duration_bin_us(stamp - due)
                        ] += 1
                if delivered is None:
                    bins["post_failure"][duration_bin_us(finished - started)] += 1
                else:
                    bins["delivery"][duration_bin_us(delivered - started)] += 1
                    bins["validation"][duration_bin_us(finished - delivered)] += 1
    return {
        key: {
            stage: dict(samples=values.total(), **latency_quantiles(values))
            for stage, values in bins.items()
        }
        for key, bins in groups.items()
    }


def test_paced_latency_keeps_dispatch_delay_and_distinguishes_missed_offers():
    ms = 1_000_000
    events = [
        (s * ms, (s + 150) * ms, slot, "scan")
        for s, slot in ((10, 1), (160, 2), (310, 4), (460, 5))
    ]
    origin, period = 10 * ms, 100 * ms
    stream = reader_stream(events, origin, 610 * ms, period)
    assert (stream["scheduled"], stream["issued"], stream["drained"]) == (6, 4, 1)
    stamps = [[finished for _, finished, _, _ in events]]
    clocks = reader_clocks([("forced", events)], stamps, origin=origin, period=period)[
        "forced"
    ]
    assert clocks["dispatch_delay"]["p99_ms"] == 50
    assert clocks["delivery"]["p99_ms"] == 150
    assert clocks["scheduled_to_finish"]["p99_ms"] == 200
    assert clocks["scheduled_to_finish"]["samples"] == 4
    unpaced = reader_clocks([("forced", events)], stamps)["forced"]
    assert "dispatch_delay" not in unpaced and "scheduled_to_finish" not in unpaced


def test_reader_clocks_keep_delayed_validation_in_target_and_drain(monkeypatch):
    ms = 1_000_000
    now = 0
    monkeypatch.setattr(time, "monotonic_ns", lambda: now)

    class Client:
        def post(self, url, *, json, timeout):
            nonlocal now
            now += 4 * ms
            return self

    def delayed_check(response):
        nonlocal now
        now += 52 * ms
        return "ok"

    monkeypatch.setitem(globals(), "check_read", delayed_check)
    status, delivered, finished = timed_read(Client(), "/query", {})
    assert status == "ok"
    key = "normal/materialized_temporal"
    streams = [("normal", [(0, finished, 1, "materialized_temporal")])]
    clocks = reader_clocks(streams, [[delivered]])
    assert clocks[key] == clocks["normal"]
    assert clocks[key]["delivery"]["p99_ms"] == 4
    assert clocks[key]["validation"]["p99_ms"] == 52
    assert clocks[key]["post_failure"]["p99_ms"] is None
    clients = started_latencies(streams, 0, 10 * ms)["first"]
    targets = p99_observations(
        dict(
            latency_by_route={key: clients["normal"]},
            read_samples_ns={key: dict(client=[finished], admission=[None])},
            latency_by_client=clients,
            reader_clocks=clocks,
        )
    )
    for target in ("normal", "materialized"):
        assert targets[target]["p99_ms"] == 56
        assert targets[target]["below_target"] is False


def test_reader_clocks_separate_failed_post_from_invalid_response(monkeypatch):
    ms = 1_000_000
    ticks = iter([20 * ms, 25 * ms, 55 * ms])
    monkeypatch.setattr(time, "monotonic_ns", lambda: next(ticks))

    class Client:
        status_code = 200

        def post(self, url, *, json, timeout):
            if json["timeout"]:
                raise requests.Timeout()
            return self

        def json(self):
            raise requests.exceptions.JSONDecodeError("invalid", "", 0)

    events, stamps = [], []
    for start, timeout, error in (
        (0, True, "Timeout"),
        (20 * ms, False, "JSONDecodeError"),
    ):
        status, delivered, finished = timed_read(
            Client(), "/query", {"timeout": timeout}, {}, False, True
        )
        assert status == error
        events.append((start, finished, 0, None))
        stamps.append(delivered)
    clocks = reader_clocks([("forced", events)], [stamps])
    assert clocks["forced"] == clocks["forced/failed"]
    for stage, elapsed in (("post_failure", 20), ("delivery", 5), ("validation", 30)):
        assert clocks["forced"][stage]["samples"] == 1
        assert clocks["forced"][stage]["p99_ms"] == elapsed
    with pytest.raises(ValueError):
        reader_clocks([("forced", events)], [stamps[:1]])


def started_latencies(streams, origin, end):
    """Keep in-window starts, including slow requests that finish in drain."""
    initial, steady = defaultdict(Counter), defaultdict(Counter)
    for kind, events in streams:
        for i, (started, finished, _, route) in enumerate(events):
            if not (origin <= started < end):
                continue
            # The first POST on this reader includes connection setup.
            # Never remove it from pooled target observations.
            target = initial if i == 0 else steady
            key = kind + "/" + (route or "failed")
            target[key][duration_bin_us(finished - started)] += 1
    return dict(first=client_latencies(initial), steady=client_latencies(steady))


def test_started_latencies_separate_connection_setup_and_keep_tail_drain():
    ms = 1_000_000
    fast = "materialized_temporal"
    streams = [
        ("normal", [(0, ms, 1, fast), (2 * ms, 9 * ms, 2, "scan")]),
        ("normal", [(0, 3 * ms, 1, None), (4 * ms, 5 * ms, 2, fast)]),
        ("forced", [(0, 2 * ms, 1, "scan"), (5 * ms, 50 * ms, 2, "scan")]),
    ]
    observed = started_latencies(streams, 0, 5 * ms)
    assert observed["first"]["normal"]["count"] == 1
    assert observed["first"]["attempts"]["normal"]["count"] == 2
    assert observed["first"]["forced"]["p99_ms"] == 2
    assert observed["steady"]["normal"]["p99_ms"] == 7
    assert observed["steady"]["normal"]["fallback_fraction"] == 0.5
    assert observed["steady"]["forced"]["count"] == 0


def test_client_latencies_include_all_scan_labels_and_keep_failures_separate():
    counts = client_latencies(
        {
            "normal/materialized_temporal": Counter({10_000: 98}),
            "normal/scan_stale_temporal_index": Counter({260_000: 2}),
            "normal/failed": Counter({900_000: 3}),
            "forced/scan": Counter({120_000: 98}),
            "forced/scan_missing_temporal_index": Counter({220_000: 2}),
            "forced/failed": Counter({800_000: 4}),
        }
    )
    assert counts["normal"] == dict(
        count=100,
        p50_ms=10,
        p95_ms=10,
        p99_ms=260,
        materialized_count=98,
        materialized_fraction=0.98,
        fallback_count=2,
        other_count=0,
        fallback_fraction=0.02,
    )
    assert counts["forced"] == dict(count=100, p50_ms=120, p95_ms=120, p99_ms=220)
    assert counts["attempts"] == {
        "normal": dict(count=103, p50_ms=10, p95_ms=10, p99_ms=900, failures=3),
        "forced": dict(count=104, p50_ms=120, p95_ms=220, p99_ms=800, failures=4),
        "all": dict(count=207, p50_ms=120, p95_ms=220, p99_ms=900, failures=7),
    }
    unknown = client_latencies({"normal/unreported": Counter({20_000: 1})})
    assert unknown["normal"]["other_count"] == 1
    assert unknown["normal"]["fallback_fraction"] is None
    assert unknown["normal"]["materialized_fraction"] is None
    assert client_latencies({})["normal"]["materialized_fraction"] is None
    assert unknown["forced"] == dict(count=0, p50_ms=None, p95_ms=None, p99_ms=None)


def duration_bin_us(ns):
    # Bound sparse phase histograms to at most 10k bins per decade.
    # Return the lower edge. No bucket can straddle a strict target.
    us = ns // 1_000
    step = 1
    while us >= 10_000 * step:
        step *= 10
    return us - us % step


CLIENT_TARGET_MS = {"normal": 50, "forced": 200}
ADMISSION_TARGET_NS = 20_000_000
# These clocks may overlap. Count each against its own request's admission
# time, without adding clocks or assuming an absent observation was zero.
CAPTURE_WAITS = ("registry", "primary", "replay", "pin")
JOIN_ROUTE_PHASES = ("route_join_catalog", "route_join_local", "route_join_remote")
PAIRED_ADMISSION_PHASES = (
    "route_lookup",
    "route_descriptors",
    *JOIN_ROUTE_PHASES,
    "descriptor_policy",
    "descriptor_other",
    "visibility",
    "retry_sleep",
    "alignment_backoff",
    # The offered duration is not a measured share of admission.
    # Watch stages, pacing and positive overruns are nested diagnostics.
    "alignment_overrun",
    "alignment_paced",
    "alignment_register",
    "alignment_park",
    "alignment_release",
    "capture_backoff",
    *(kind + "_backoff" for kind in CAPTURE_WAITS),
    "unattributed_backoff",
)


def record_admission_share(counts, row, phase):
    """Use admission wall time on this request, including measured zeroes."""
    value = row.get("admission_" + phase + "_ns")
    if value is not None:
        counts[phase + "_measured"] += 1
        counts[phase + "_at_least_half"] += int(
            2 * value >= row["admission_elapsed_ns"]
        )


def partition_delivery(row, elapsed_ns, delivery_ns):
    elapsed = row["admission_elapsed_ns"]
    # Partition each response independently. Before-execution contains
    # admission. Its absence (or an inconsistent clock) must not assign
    # all residual time to one phase. Never subtract quantiles.
    measured = elapsed + row["execution_ns"]
    if type(delivery_ns) is int and measured <= delivery_ns <= elapsed_ns:
        row["delivery_outside_phases_ns"] = delivery_ns - measured
        before = row.get("before_execution_ns")
        if (
            before is not None
            and elapsed <= before <= delivery_ns - row["execution_ns"]
        ):
            row["preparation_outside_admission_ns"] = before - elapsed
            # Includes uninstrumented work, transport, server handoff
            # and client scheduling. It is not a server-only metric.
            row["delivery_unaccounted_ns"] = delivery_ns - before - row["execution_ns"]


def record_client_partition(missed, row, client_ns, delivery_ns):
    """Classify the largest disjoint span on each missed request."""
    if "delivery_unaccounted_ns" not in row:
        return
    spans = {
        "preparation": row["preparation_outside_admission_ns"],
        "admission": row["admission_elapsed_ns"],
        "execution": row["execution_ns"],
        "delivery_residual": row["delivery_unaccounted_ns"],
        "client_validation": client_ns - delivery_ns,
    }
    largest = max(spans.values())
    leaders = [name for name, ns in spans.items() if ns == largest]
    missed["partitioned"] += 1
    missed["largest_" + (leaders[0] if len(leaders) == 1 else "tie")] += 1
    # Dispatch includes public binding and authorization. Resolution is a
    # subset of binding. Attribute each clock separately on this request.
    dispatch = row.get("preparation_before_dispatch_ns")
    if dispatch is None or dispatch > spans["preparation"]:
        return
    binding = row.get("preparation_public_binding_ns")
    auth = row.get("preparation_authorization_ns")
    resolve = row.get("preparation_catalog_resolve_ns")
    if (
        (binding or 0) + (auth or 0) > dispatch
        or resolve is not None
        and (binding is None or resolve > binding)
    ):
        return
    for key, value in (
        ("dispatch", dispatch),
        ("public_binding", binding),
        ("authorization", auth),
        ("catalog_resolve", resolve),
        *(
            ("catalog_" + key, row.get("catalog_" + key + "_ns"))
            for key in CATALOG_CLOCKS
        ),
    ):
        if value is not None:
            missed[key + "_measured"] += 1
            missed[key + "_at_least_half_client"] += int(2 * value >= client_ns)


# Preserve only numeric, validated clocks. Keep the same row order as
# read_samples_ns so a wide admission spread can be attributed to a single
# reader, including early progress notifications and timer overshoot.
ALIGNMENT_CLOCKS = (
    "backoff",
    "requested",
    "overrun",
    "paced",
    "register",
    "park",
    "release",
)


class NativePhases:
    """One reader and route. No worker clocks are added to wall time."""

    def __init__(self):
        self.bins = defaultdict(Counter)
        self.slowest = None
        self.samples = 0
        self.complete = 0
        self.admission_counts = Counter()
        self.catalog_counts = Counter()
        self.coverage = Counter()
        self.slowest_admission = None
        self.admission_paths = defaultdict(Counter)
        self.admission_miss_paths = defaultdict(Counter)
        self.slow_admission = Counter()
        self.client_misses = defaultdict(Counter)

    def observe(
        self,
        result,
        elapsed_ns,
        shards,
        *,
        forced=None,
        delivery_ns=None,
        wait_clocks=None,
    ):
        self.samples += 1
        row = execution_timings(result)
        coverage = temporal_coverage(result, shards)
        if coverage:
            self.coverage.update(coverage)
            self.coverage["responses"] += 1
            if coverage["pending_shards"]:
                self.coverage["incremental_responses"] += 1
        # Route lookups, descriptors, and join admission are disjoint on
        # the admitting thread, including failed attempts. Validate in ns on
        # each request, never by adding rounded values or percentiles.
        route = row.get("admission_route_ns")
        lookup = row.get("admission_route_lookup_ns")
        descriptors = row.get("admission_route_descriptors_ns")
        route_valid = route is None or route <= row.get("admission_elapsed_ns", 0)
        joined = [row.get(f"admission_{part}_ns") for part in JOIN_ROUTE_PHASES]
        # Older profiles omit all join clocks. A partial set cannot certify
        # the measured share of the route, even when the known values fit.
        if all(ns is None for ns in joined):
            joined = []
        if lookup is not None or descriptors is not None or joined:
            route_valid = (
                route_valid
                and route is not None
                and lookup is not None
                and descriptors is not None
                and None not in joined
                and lookup + descriptors + sum(joined) <= route
            )
        # The admitting source checks live policy inside descriptor acquisition.
        # Pair the two clocks before bucketing. Older servers only report the
        # inclusive value and must never contribute a synthetic zero here.
        policy = row.get("admission_descriptor_policy_ns")
        if policy is not None:
            if descriptors is None or policy > descriptors:
                route_valid = False
            else:
                row["admission_descriptor_other_ns"] = descriptors - policy
        waits = [row.get(f"admission_{kind}_backoff_ns") for kind in CAPTURE_WAITS]
        if any(ns is not None for ns in waits):
            # These are subsets of the last finishing lane's parked time,
            # not independent service times and not a sum across workers.
            total = row.get("admission_capture_backoff_ns")
            if total is None or None in waits or sum(waits) > total:
                route_valid = False
            else:
                row["admission_unattributed_backoff_ns"] = total - sum(waits)
        complete = (
            route_valid
            and row.get("shards") == shards
            and row.get("admission_elapsed_ns")
            and row.get("execution_ns")
            and row.get("worker_calls", 0) >= shards
        )
        if complete:
            partition_delivery(row, elapsed_ns, delivery_ns)
        if forced is not None:
            client = "forced" if forced else "normal"
            limit = CLIENT_TARGET_MS[client] * 1_000_000
            if elapsed_ns >= limit:
                self._record_miss(
                    client, limit, row if complete else None, elapsed_ns, delivery_ns
                )
        if not complete:
            return
        if wait_clocks is not None:
            for name in ALIGNMENT_CLOCKS:
                wait_clocks[name] = row.get(f"admission_alignment_{name}_ns")
        # Count each request once. A retry may include alignment, so
        # separate the joint population before comparing tail latencies.
        attempts = row.get("admission_attempts")
        repins = row.get("admission_alignment_repins")
        outer = "unknown_attempts"
        if attempts:
            outer = "retried" if attempts > 1 else "first"
        if not attempts or repins is None:
            path = "unknown"
        else:
            path = outer + ("_repinned" if repins else "_no_repins")
        elapsed = row["admission_elapsed_ns"]
        duration = duration_bin_us(elapsed)
        self.admission_paths[path][duration] += 1
        # The legacy paths partition by outer attempts and alignment.
        # Independently partition the same requests by outer attempts
        # and misses. A miss can happen inside a successful first attempt.
        # A partial profile can prove a miss but cannot prove its absence.
        misses = [row.get("admission_" + key) for key in ADMISSION_MISS_FIELDS]
        evidence = "unknown_misses" if None in misses else "without_misses"
        if any(misses):
            evidence = "with_misses"
        self.admission_miss_paths[outer + "_" + evidence][duration] += 1
        # Compare each clock with that same request's wall time. Worker
        # clocks may overlap, so never subtract their sum from elapsed.
        if elapsed >= ADMISSION_TARGET_NS:
            self.slow_admission["requests"] += 1
            for phase in (
                *PAIRED_ADMISSION_PHASES,
                "route",
                "fence",
                "pin",
                "validate",
            ):
                record_admission_share(self.slow_admission, row, phase)
        self.complete += 1
        for field in (
            "attempts",
            "descriptor_batches",
            "reused_descriptor_batches",
            "descriptor_policy_checks",
            "inline_capture_lanes",
            "alignment_repins",
            "interval_repins",
            "alignment_rounds",
            "alignment_unchanged",
            "alignment_yields",
            "alignment_yield_owners",
            "alignment_parks",
            "alignment_wakes",
            "capture_parks",
            "capture_wakes",
            "alignment_empty",
            "alignment_replay_lag",
            "alignment_floor",
            "alignment_disjoint",
            *ADMISSION_MISS_FIELDS,
        ):
            value = row.get("admission_" + field)
            if value is not None:
                self.admission_counts[field] += value
        if row.get("admission_alignment_repins"):
            self.admission_counts["reads_with_alignment"] += 1
        if "catalog_attempts" in row:
            self.catalog_counts["bindings"] += 1
            for key in ("attempts", "observed", "wait_samples"):
                self.catalog_counts[key] += row["catalog_" + key]
        # A partial CPU sum has no comparable denominator. Inline is a
        # subset of total and a worker can execute on the caller thread.
        if row.get("measured_calls") != row["worker_calls"]:
            row.pop("worker_cpu_ns", None)
            row.pop("inline_cpu_ns", None)
        if not row.get("waves") or row.get("wave_tail_measured") != row["waves"]:
            row.pop("wave_tail_cpu_ns", None)
        for key in (
            "admission_elapsed_ns",
            "admission_route_ns",
            "admission_route_lookup_ns",
            "admission_route_descriptors_ns",
            *(f"admission_{part}_ns" for part in JOIN_ROUTE_PHASES),
            "admission_descriptor_policy_ns",
            "admission_descriptor_other_ns",
            "admission_admit_ns",
            "admission_fence_ns",
            "admission_pin_ns",
            "admission_validate_ns",
            "admission_visibility_ns",
            "admission_replay_ns",
            "admission_retry_sleep_ns",
            "admission_alignment_backoff_ns",
            "admission_alignment_requested_ns",
            "admission_alignment_overrun_ns",
            "admission_alignment_paced_ns",
            "admission_alignment_register_ns",
            "admission_alignment_park_ns",
            "admission_alignment_release_ns",
            "admission_slowest_wave_queue_ns",
            "admission_slowest_wave_cpu_ns",
            "admission_slowest_wave_lock_ns",
            "admission_slowest_wave_backoff_ns",
            "admission_slowest_wave_route_ns",
            "admission_slowest_wave_prefix_ns",
            "admission_slowest_wave_validation_ns",
            "admission_slowest_wave_release_ns",
            "admission_capture_backoff_ns",
            *(f"admission_{kind}_backoff_ns" for kind in CAPTURE_WAITS),
            "admission_unattributed_backoff_ns",
            "before_execution_ns",
            "preparation_before_dispatch_ns",
            "preparation_public_binding_ns",
            "preparation_catalog_resolve_ns",
            *("catalog_" + phase + "_ns" for phase in CATALOG_CLOCKS),
            "preparation_authorization_ns",
            "preparation_ingress_policy_ns",
            "preparation_routing_session_ns",
            "preparation_routed_span_ns",
            "preparation_preflight_ns",
            "preparation_identity_ns",
            "delivery_outside_phases_ns",
            "preparation_outside_admission_ns",
            "delivery_unaccounted_ns",
            "execution_ns",
            "merge_ns",
            "wave_wall_ns",
            "wave_tail_cpu_ns",
            "worker_cpu_ns",
            "inline_cpu_ns",
            "worker_backend_lock_wait_ns",
            "max_submit_to_start_ns",
        ):
            if key in row:
                self.bins[key][duration_bin_us(row[key])] += 1
        self.keep_admission(row)
        if self.slowest is None or elapsed_ns > self.slowest["client_ns"]:
            self.slowest = dict(row, client_ns=elapsed_ns)
        return elapsed

    def _record_miss(self, client, limit, row, client_ns, delivery_ns):
        """Pair each client miss with the phases on that request."""
        missed = self.client_misses[client]
        missed["requests"] += 1
        # Both server phases must fit before delivery (or the client clock
        # when delivery was not measured). The residual includes transport
        # and validation. It cannot be inferred by subtracting percentiles.
        bound = client_ns if delivery_ns is None else delivery_ns
        paired = (
            row is not None
            and type(client_ns) is int
            and type(bound) is int
            and row["admission_elapsed_ns"] + row["execution_ns"] <= bound <= client_ns
        )
        missed["client_pair_unknown"] += int(not paired)
        if paired:
            record_client_partition(missed, row, client_ns, delivery_ns)
            admission = row["admission_elapsed_ns"]
            missed["admission_at_least_half_client"] += int(2 * admission >= client_ns)
            missed["outside_admission_at_least_target"] += int(
                client_ns - admission >= limit
            )
        if row is None:
            missed["incomplete"] += 1
            return
        # Admission has its own target. Measure phase shares against the
        # paired admission time, independently of the client threshold.
        elapsed = row["admission_elapsed_ns"]
        missed["admission_measured"] += 1
        missed["admission_at_least_20ms"] += int(elapsed >= ADMISSION_TARGET_NS)
        for phase in PAIRED_ADMISSION_PHASES:
            record_admission_share(missed, row, phase)
        if elapsed >= limit:
            bucket = "both" if row["execution_ns"] >= limit else "admission_only"
        else:
            bucket = "execution_only" if row["execution_ns"] >= limit else "neither"
        missed[bucket] += 1
        # Only the last finisher of each serial wave belongs to its
        # critical path. Concurrent worker CPU is not additive.
        if (
            row.get("waves")
            and row.get("wave_tail_measured") == row["waves"]
            and "wave_tail_cpu_ns" in row
        ):
            missed["cpu_measured"] += 1
            missed["tail_cpu_over_budget"] += int(row["wave_tail_cpu_ns"] >= limit)

    def keep_admission(self, row):
        if row and (
            self.slowest_admission is None
            or row["admission_elapsed_ns"]
            > self.slowest_admission["admission_elapsed_ns"]
        ):
            self.slowest_admission = row

    def merge(self, other):
        self.keep_admission(other.slowest_admission)
        self.admission_counts.update(other.admission_counts)
        self.catalog_counts.update(other.catalog_counts)
        self.coverage.update(other.coverage)
        self.slow_admission.update(other.slow_admission)
        for client, counts in other.client_misses.items():
            self.client_misses[client].update(counts)
        for path, bins in other.admission_paths.items():
            self.admission_paths[path].update(bins)
        for path, bins in other.admission_miss_paths.items():
            self.admission_miss_paths[path].update(bins)
        self.samples += other.samples
        self.complete += other.complete
        for key, bins in other.bins.items():
            self.bins[key].update(bins)
        if other.slowest and (
            not self.slowest or other.slowest["client_ns"] > self.slowest["client_ns"]
        ):
            self.slowest = other.slowest

    def report(self):
        def paths(groups):
            return {
                path: {
                    "samples": bins.total(),
                    "p99_ms": percentile_99_ms(bins) / 1_000,
                    "at_least_20ms": sum(n for us, n in bins.items() if us >= 20_000),
                }
                for path, bins in groups.items()
            }

        return {
            "samples": self.samples,
            "complete": self.complete,
            "slowest": self.slowest,
            "slowest_admission": self.slowest_admission,
            "admission_counts": dict(self.admission_counts),
            "catalog_counts": dict(self.catalog_counts),
            "temporal_coverage": dict(self.coverage),
            "temporal_profiles": {
                "samples": self.coverage["responses"],
                "missing": self.samples - self.coverage["responses"],
                "complete": 0 < self.samples == self.coverage["responses"],
            },
            "slow_admission": dict(self.slow_admission),
            "client_misses": {k: dict(v) for k, v in self.client_misses.items()},
            "admission_paths": paths(self.admission_paths),
            "admission_miss_paths": paths(self.admission_miss_paths),
            "milliseconds": phase_quantiles(self.bins),
        }


@pytest.mark.parametrize(
    "route, lookup, descriptors",
    [
        (17_000_000, 12_000_000, 10_000_000),
        (21_000_000, None, None),
        (17_000_000, 12_000_000, 5_000_001),
        (None, 0, 0),
        (10, 1, None),
        (10, False, 0),
    ],
)
def test_route_observation_rejects_inconsistent_clocks(route, lookup, descriptors):
    sample = {"elapsed_ns": 20_000_000}
    if route is not None:
        sample["route_ns"] = route
    if lookup is not None:
        sample["route_lookup_ns"] = lookup
    if descriptors is not None:
        sample["route_descriptors_ns"] = descriptors
    stats = dict(shards=2, worker_calls=2, execution_ns=1, admission=sample)
    phases = NativePhases()
    result = {"profile": {"execution_stats": stats}}
    assert phases.observe(result, 51_000_000, 2, forced=False) is None
    summary = phases.report()
    assert summary["samples"] == 1 and summary["complete"] == 0
    assert not summary["milliseconds"] and not summary["slow_admission"]


def test_resolver_costs_are_nested_in_one_authenticated_lookup():
    ms = 1_000_000
    clocks = dict(
        attempts=1,
        observed=1,
        wait_samples=1,
        rpc_ns=90 * ms,
        access_ns=2 * ms,
        decode_ns=ms,
        owner_ns=85 * ms,
        identity_ns=3 * ms,
        barrier_ns=68 * ms,
        projection_ns=10 * ms,
        apply_wait_ns=9 * ms,
        encode_ns=ms,
        literal="private",
    )
    stats = dict(
        shards=2,
        worker_calls=2,
        before_execution_ns=105 * ms,
        preparation=dict(
            before_dispatch_ns=100 * ms,
            public_binding_ns=100 * ms,
            catalog_resolve_ns=93 * ms,
            catalog=clocks,
        ),
        admission=dict(elapsed_ns=5 * ms),
        execution_ns=4 * ms,
    )
    result = dict(profile=dict(execution_stats=stats))
    phases = NativePhases()
    phases.observe(result, 110 * ms, 2, forced=False, delivery_ns=109 * ms)
    report = phases.report()
    times = report["milliseconds"]
    assert times["catalog_owner_other"]["p99_ms"] == 3
    assert times["catalog_projection_outside_wait"]["p99_ms"] == 1
    assert times["catalog_rpc_outside_owner"]["p99_ms"] == 5
    assert report["catalog_counts"] == dict(
        bindings=1, attempts=1, observed=1, wait_samples=1
    )
    assert (
        report["client_misses"]["normal"]["catalog_barrier_at_least_half_client"] == 1
    )
    assert "private" not in json.dumps(report)
    clocks.update(attempts=2)
    assert "catalog_rpc_outside_owner_ns" not in execution_timings(result)
    for bad in (
        dict(owner_ns=91 * ms),
        dict(observed=3),
        dict(wait_samples=2),
        dict(wait_samples=0),
        dict(attempts=2**32),
        dict(attempts=0, observed=0),
        dict(encode_ns=True),
        dict(access_ns=3 * ms),
        dict(apply_wait_ns=11 * ms),
        dict(barrier_ns=100 * ms),
    ):
        stats["preparation"]["catalog"] = dict(clocks, **bad)
        assert not any(k.startswith("catalog_") for k in execution_timings(result))
    stats["preparation"]["catalog"] = dict(clocks, wait_samples=0, apply_wait_ns=0)
    row = execution_timings(result)
    assert row["catalog_projection_ns"] == 10 * ms
    assert "catalog_apply_wait_ns" not in row
    assert "catalog_projection_outside_wait_ns" not in row
    clocks.update(wait_samples=0, apply_wait_ns=0)
    stats["preparation"]["catalog"] = dict(clocks, observed=0)
    row = execution_timings(result)
    assert row["catalog_rpc_ns"] == 90 * ms and "catalog_owner_ns" not in row
    stats["preparation"]["catalog"] = dict(clocks, attempts=0, observed=0, rpc_ns=0)
    row = execution_timings(result)
    assert row["catalog_access_ns"] == 2 * ms and row["catalog_decode_ns"] == ms
    assert "catalog_rpc_ns" not in row and "catalog_owner_ns" not in row


def test_delivery_residual_pairs_disjoint_clocks_and_excludes_validation():
    phases = NativePhases()
    ms = 1_000_000
    stats = dict(
        shards=2,
        worker_calls=2,
        before_execution_ns=25 * ms,
        preparation=dict(
            before_dispatch_ns=2 * ms,
            public_binding_ns=ms,
            catalog_resolve_ns=ms,
            authorization_ns=0,
            ingress_policy_ns=2 * ms,
            preflight_ns=ms,
            identity_ns=ms,
        ),
        admission=dict(elapsed_ns=20 * ms),
        execution_ns=10 * ms,
        wave_wall_ns=9 * ms,
    )
    for delivery in (40 * ms, 30 * ms, None, 29 * ms, 61 * ms):
        phases.observe(
            {"profile": {"execution_stats": stats}},
            60 * ms,
            2,
            delivery_ns=delivery,
        )
    times = phases.report()["milliseconds"]
    assert times["before_execution"]["samples"] == 5
    assert times["preparation_ingress_policy"]["p99_ms"] == 2
    assert times["preparation_preflight"]["p99_ms"] == 1
    assert times["preparation_before_dispatch"]["p99_ms"] == 2
    assert times["preparation_public_binding"]["p99_ms"] == 1
    assert times["preparation_catalog_resolve"]["p99_ms"] == 1
    assert times["preparation_authorization"]["p99_ms"] == 0
    assert times["preparation_identity"]["p99_ms"] == 1
    assert "preparation_routing_session" not in times
    # Include a measured zero. Exclude absent and contradictory clocks.
    assert times["delivery_outside_phases"] == dict(
        samples=2, p50_ms=0, p95_ms=10, p99_ms=10
    )
    for part in ("preparation_outside_admission", "delivery_unaccounted"):
        assert times[part] == dict(samples=1, p50_ms=5, p95_ms=5, p99_ms=5)


def test_delivery_partition_accepts_zero_but_requires_matching_clocks():
    phases = NativePhases()
    ms = 1_000_000
    for before in (None, 19, 20, 25, 26):
        stats = dict(
            shards=2,
            worker_calls=2,
            before_execution_ns=None if before is None else before * ms,
            admission=dict(elapsed_ns=20 * ms),
            execution_ns=10 * ms,
        )
        phases.observe(
            {"profile": {"execution_stats": stats}},
            80 * ms,
            2,
            delivery_ns=35 * ms,
        )
    times = phases.report()["milliseconds"]
    assert times["delivery_outside_phases"]["samples"] == 5
    for part in ("preparation_outside_admission", "delivery_unaccounted"):
        assert times[part] == dict(samples=2, p50_ms=0, p95_ms=5, p99_ms=5)


def test_native_phases_count_zero_route_clocks_without_creating_missing_ones():
    phases = NativePhases()
    stats = dict(shards=2, worker_calls=2, execution_ns=1)
    result = {"profile": {"execution_stats": stats}}
    stats["admission"] = dict(elapsed_ns=80, route_ns=0)
    assert phases.observe(result, 120, 2) == 80
    stats["admission"].update(route_lookup_ns=0, route_descriptors_ns=0)
    assert phases.observe(result, 120, 2) == 80
    summary = phases.report()["milliseconds"]
    assert summary["admission_route"]["samples"] == 2
    assert summary["admission_route_lookup"]["samples"] == 1
    assert summary["admission_route_descriptors"]["samples"] == 1
    assert execution_timings({"profile": None}) == {}


def test_native_phases_keep_route_subsets_separate_across_profile_versions():
    admission = {"elapsed_ns": 20_000_000, "route_ns": 17_000_000}
    row = dict(shards=2, worker_calls=2, execution_ns=1, admission=admission)
    result = {"profile": {"execution_stats": row}}
    old, new = NativePhases(), NativePhases()
    assert old.observe(result, 25_000_000, 2) == 20_000_000
    admission.update(route_lookup_ns=12_000_000, route_descriptors_ns=3_000_000)
    assert new.observe(result, 25_000_000, 2) == 20_000_000
    old.merge(new)
    report = old.report()
    assert report["complete"] == report["samples"] == 2
    times = report["milliseconds"]
    assert times["admission_route"]["samples"] == 2
    assert times["admission_route"]["p99_ms"] == 17
    for part, ms in (("route_lookup", 12), ("route_descriptors", 3)):
        assert times["admission_" + part]["samples"] == 1
        assert times["admission_" + part]["p99_ms"] == ms
        assert report["slow_admission"][part + "_measured"] == 1
    assert report["slow_admission"]["route_lookup_at_least_half"] == 1
    assert report["slow_admission"]["route_descriptors_at_least_half"] == 0


def test_native_phases_validate_join_admission_within_the_route_budget():
    ms = 1_000_000
    admission = {
        "elapsed_ns": 20 * ms,
        "route_ns": 17 * ms,
        "route_lookup_ns": 2 * ms,
        "route_descriptors_ns": 1 * ms,
        "route_join_catalog_ns": 3 * ms,
        "route_join_local_ns": 11 * ms,
        "route_join_remote_ns": 0,
    }
    row = {"shards": 2, "worker_calls": 2, "execution_ns": 1, "admission": admission}
    result = {"profile": {"execution_stats": row}}
    phases = NativePhases()
    assert phases.observe(result, 25 * ms, 2) == 20 * ms
    admission["route_join_remote_ns"] = 1
    assert phases.observe(result, 25 * ms, 2) is None
    del admission["route_join_remote_ns"]
    assert phases.observe(result, 25 * ms, 2) is None
    report = phases.report()
    assert report["samples"] == 3 and report["complete"] == 1
    for name, duration in zip(JOIN_ROUTE_PHASES, (3, 11, 0), strict=True):
        entry = report["milliseconds"]["admission_" + name]
        assert entry["samples"] == 1 and entry["p99_ms"] == duration
    assert report["slow_admission"]["route_join_local_at_least_half"] == 1


def test_client_misses_pair_each_request_with_its_own_complete_clocks():
    total = NativePhases()
    for forced, wall, admission, execution, measured, cpu in (
        (False, 49, 21, 24, 2, 21),
        (False, 50, 23, 25, 2, 23),
        (False, 65, 50, 12, 1, 10),
        (False, 114, 60, 51, 2, 30),
        (True, 199, 80, 110, 2, 103),
        (True, 244, 10, 229, 2, 220),
        (True, 261, 15, 233, 1, 210),
    ):
        row = dict(
            shards=2,
            worker_calls=4,
            waves=2,
            wave_tail_measured=measured,
            wave_tail_cpu_ns=cpu * 1_000_000,
            worker_cpu_ns=500_000_000,
            admission=dict(elapsed_ns=admission * 1_000_000),
            execution_ns=execution * 1_000_000,
        )
        part = NativePhases()
        part.observe(
            {"profile": {"execution_stats": row}}, wall * 1_000_000, 2, forced=forced
        )
        total.merge(part)
    total.observe({}, 200_000_000, 2, forced=True)
    assert total.report()["client_misses"] == {
        "normal": dict(
            requests=3,
            neither=1,
            admission_measured=3,
            admission_at_least_20ms=3,
            client_pair_unknown=0,
            admission_at_least_half_client=2,
            outside_admission_at_least_target=1,
            admission_only=1,
            both=1,
            cpu_measured=2,
            tail_cpu_over_budget=0,
        ),
        "forced": dict(
            requests=3,
            incomplete=1,
            admission_measured=2,
            admission_at_least_20ms=0,
            client_pair_unknown=1,
            admission_at_least_half_client=0,
            outside_admission_at_least_target=2,
            execution_only=2,
            cpu_measured=1,
            tail_cpu_over_budget=1,
        ),
    }


def test_client_misses_partition_each_response_and_do_not_sum_nested_binding():
    total = NativePhases()
    ms = 1_000_000
    for before, delivered, resolve in (
        (70, 85, 52),  # dispatch dominates
        (70, 85, 60),  # inconsistent nested clocks
        (20, 99, 0),  # uninstrumented delivery dominates
        (20, 40, 0),  # client-side validation dominates
        (30, 60, 0),  # tied spans
        (None, 99, 0),  # no before-execution clock
        (70, 55, 5),  # contradictory clocks
    ):
        phases = NativePhases()
        stats = dict(
            shards=2,
            worker_calls=2,
            admission=dict(elapsed_ns=10 * ms),
            before_execution_ns=before * ms if before else None,
            preparation=dict(
                before_dispatch_ns=60 * ms,
                public_binding_ns=55 * ms,
                catalog_resolve_ns=resolve * ms,
                authorization_ns=5 * ms,
            ),
            execution_ns=10 * ms,
        )
        phases.observe(
            {"profile": {"execution_stats": stats}},
            (60 if before == 30 else 100) * ms,
            2,
            forced=False,
            delivery_ns=delivered * ms,
        )
        total.merge(phases)
    counts = total.report()["client_misses"]["normal"]
    assert counts["requests"] == 7 and counts["partitioned"] == 5
    assert counts["largest_preparation"] == 2
    assert counts["largest_delivery_residual"] == 1
    assert counts["largest_client_validation"] == 1
    assert counts["largest_tie"] == 1
    assert counts["dispatch_measured"] == counts["catalog_resolve_measured"] == 1
    assert counts["public_binding_at_least_half_client"] == 1
    assert counts["catalog_resolve_at_least_half_client"] == 1
    assert counts["authorization_at_least_half_client"] == 0


def test_client_attribution_ignores_missing_and_contradictory_pairs():
    ms = 1_000_000
    phases = NativePhases()
    for admission, execution, delivery in (
        (50 * ms, 50 * ms, 100 * ms),  # Both comparisons include equality.
        (49 * ms, 10 * ms, 90 * ms),
        (80 * ms, 10 * ms, 89 * ms),
        (10 * ms, 91 * ms, None),
        (50 * ms, 10 * ms, 101 * ms),
        (50 * ms, 10 * ms, "unknown"),
        (True, 10 * ms, 70 * ms),
        (50 * ms, None, 70 * ms),
    ):
        stats = dict(
            shards=2,
            worker_calls=2,
            execution_ns=execution,
            admission=dict(elapsed_ns=admission),
        )
        phases.observe(
            {"profile": {"execution_stats": stats}},
            100 * ms,
            2,
            forced=False,
            delivery_ns=delivery,
        )
    misses = phases.report()["client_misses"]["normal"]
    assert misses["requests"] == 8 and misses["client_pair_unknown"] == 6
    assert misses["admission_at_least_half_client"] == 1
    assert misses["outside_admission_at_least_target"] == 2


def test_temporal_profile_coverage_keeps_unreported_samples_on_merge():
    phases = NativePhases()
    absent = NativePhases()
    assert not absent.report()["temporal_profiles"]["complete"]
    absent.observe({}, 100, 2)
    stats = dict(
        temporal=dict(
            materialized_shards=1,
            exact_shards=1,
            pending_shards=0,
            pending_keys=0,
            pending_cells=0,
        )
    )
    profile = dict(
        aggregation_execution="scan_stale_temporal_index", execution_stats=stats
    )
    phases.observe({"profile": profile}, 100, 2)
    assert phases.report()["temporal_profiles"] == dict(
        samples=1, missing=0, complete=True
    )
    phases.merge(absent)
    report = phases.report()
    assert report["temporal_profiles"] == dict(samples=1, missing=1, complete=False)
    assert report["temporal_coverage"]["pending_shards"] == 0
    assert report["milliseconds"] == {}


def test_client_misses_pair_admission_target_and_route_shares_by_intent():
    total = NativePhases()
    for forced, wall, admission, lookup, descriptors in (
        (False, 60, 40, 21, 5),
        (False, 60, 40, 0, 0),
        (False, 49, 40, 30, 0),
        (True, 200, 20, 0, 10),
        (True, 210, 19, None, None),
    ):
        clocks = dict(elapsed_ns=admission * 1_000_000)
        if lookup is not None:
            clocks.update(
                route_ns=(lookup + descriptors) * 1_000_000,
                route_lookup_ns=lookup * 1_000_000,
                route_descriptors_ns=descriptors * 1_000_000,
            )
        row = dict(
            shards=2,
            worker_calls=2,
            admission=clocks,
            execution_ns=(wall - admission) * 1_000_000,
        )
        part = NativePhases()
        part.observe(
            {"profile": {"execution_stats": row}}, wall * 1_000_000, 2, forced=forced
        )
        total.merge(part)
    misses = total.report()["client_misses"]
    normal, exact = misses["normal"], misses["forced"]
    # Both 60 ms reads miss the independent admission budget even though
    # neither phase on its own reaches the 50 ms end-to-end threshold.
    assert normal["neither"] == normal["admission_at_least_20ms"] == 2
    assert normal["route_lookup_measured"] == normal["route_descriptors_measured"] == 2
    assert normal["route_lookup_at_least_half"] == 1
    assert normal["route_descriptors_at_least_half"] == 0
    assert exact["admission_measured"] == 2
    assert exact["admission_at_least_20ms"] == 1
    assert exact["route_lookup_measured"] == exact["route_descriptors_measured"] == 1
    assert exact["route_lookup_at_least_half"] == 0
    assert exact["route_descriptors_at_least_half"] == 1


def test_capture_wait_partition_excludes_parallel_work_and_legacy_gaps():
    phases = NativePhases()
    admission = dict(elapsed_ns=30_000_000, capture_backoff_ns=25_000_000)
    stats = dict(shards=2, worker_calls=2, execution_ns=1, admission=admission)
    result = {"profile": {"execution_stats": stats}}
    assert phases.observe(result, 31_000_000, 2) == 30_000_000
    admission["registry_backoff_ns"] = 19_000_000
    assert phases.observe(result, 31_000_000, 2) is None
    admission.update(
        primary_backoff_ns=0, pin_backoff_ns=0, replay_backoff_ns=6_000_001
    )
    assert phases.observe(result, 31_000_000, 2) is None
    admission["replay_backoff_ns"] = 5_000_000
    assert phases.observe(result, 31_000_000, 2) == 30_000_000
    report = phases.report()
    clocks = report["milliseconds"]
    assert clocks["admission_capture_backoff"]["samples"] == 2
    assert clocks["admission_registry_backoff"]["samples"] == 1
    assert clocks["admission_primary_backoff"]["samples"] == 1
    assert clocks["admission_unattributed_backoff"]["p99_ms"] == 1
    assert report["slow_admission"]["registry_backoff_at_least_half"] == 1


def test_progress_wait_clocks_are_nested_and_optional():
    phases = NativePhases()
    admission = dict(elapsed_ns=30_000_000, alignment_backoff_ns=25_000_000)
    stats = dict(shards=2, worker_calls=2, execution_ns=1, admission=admission)
    result = {"profile": {"execution_stats": stats}}
    waits = {}
    assert phases.observe(result, 31_000_000, 2, wait_clocks=waits) == 30_000_000
    assert waits["backoff"] == 25_000_000 and waits["paced"] is None
    admission.update(
        alignment_requested_ns=32_000_000,
        alignment_overrun_ns=2_000_000,
        alignment_register_ns=0,
        alignment_park_ns=16_000_000,
        alignment_release_ns=1_000_000,
        alignment_paced_ns=8_000_000,
    )
    assert phases.observe(result, 31_000_000, 2, wait_clocks=waits) == 30_000_000
    assert waits == {key: admission[f"alignment_{key}_ns"] for key in ALIGNMENT_CLOCKS}
    assert waits["register"] == 0
    absent = {}
    assert phases.observe({}, 31_000_000, 2, wait_clocks=absent) is None
    assert absent == {}
    report = phases.report()
    clocks = report["milliseconds"]
    assert clocks["admission_alignment_backoff"]["samples"] == 2
    for phase in ("requested", "overrun", "register", "park", "release", "paced"):
        assert clocks[f"admission_alignment_{phase}"]["samples"] == 1
    assert clocks["admission_alignment_requested"]["p99_ms"] == 32
    assert report["slow_admission"]["alignment_park_at_least_half"] == 1
    assert "alignment_requested_at_least_half" not in report["slow_admission"]


def test_descriptor_policy_is_nested_in_each_admission_even_on_reuse():
    phases = NativePhases()
    admission = dict(
        elapsed_ns=30_000_000,
        route_ns=25_000_000,
        route_lookup_ns=2_000_000,
        route_descriptors_ns=23_000_000,
        descriptor_batches=1,
        reused_descriptor_batches=1,
        descriptor_policy_checks=2,
        inline_capture_lanes=4,
    )
    stats = dict(shards=2, worker_calls=2, execution_ns=1, admission=admission)
    result = {"profile": {"execution_stats": stats}}
    assert phases.observe(result, 31_000_000, 2) == 30_000_000
    admission["descriptor_policy_ns"] = 23_000_001
    assert phases.observe(result, 31_000_000, 2) is None
    admission["descriptor_policy_ns"] = 21_000_000
    assert phases.observe(result, 31_000_000, 2) == 30_000_000
    report = phases.report()
    assert report["admission_counts"]["inline_capture_lanes"] == 8
    assert report["admission_counts"]["descriptor_policy_checks"] == 4
    clocks = report["milliseconds"]
    assert clocks["admission_route_descriptors"]["samples"] == 2
    assert clocks["admission_descriptor_policy"]["samples"] == 1
    assert clocks["admission_descriptor_other"]["samples"] == 1
    assert clocks["admission_descriptor_other"]["p99_ms"] == 2
    assert report["slow_admission"]["descriptor_policy_at_least_half"] == 1


def test_native_phases_merge_partial_cpu_and_slowest_sample():
    row = {
        "shards": 2,
        "worker_calls": 2,
        "measured_calls": 2,
        "worker_cpu_ns": 50_000_000,
        "inline_cpu_ns": 1_000_000,
        "waves": 1,
        "wave_tail_measured": 1,
        "wave_tail_cpu_ns": 9_000_000,
        "admission": {
            "elapsed_ns": 19_999_999,
            "descriptor_batches": 3,
            "reused_descriptor_batches": 2,
            "alignment_repins": 3,
            "alignment_floor": 3,
            "alignment_unchanged": 7,
            "alignment_yields": 2,
            "alignment_yield_owners": 3,
            "alignment_parks": 3,
            "alignment_wakes": 2,
            "capture_parks": 7,
            "capture_wakes": 4,
        },
        "execution_ns": 60_000_000,
        "slowest_shard": 7,
        "query": "secret",
    }
    a, b = NativePhases(), NativePhases()
    assert a.observe({"profile": {"execution_stats": row}}, 80_000_000, 2) == 19_999_999
    row.update(measured_calls=1, wave_tail_measured=0, slowest_shard=2)
    row["admission"] = {"elapsed_ns": 1, "alignment_repins": 0}
    b.observe({"profile": {"execution_stats": row}}, 90_000_000, 2)
    assert b.observe({}, 99_000_000, 2) is None
    a.merge(b)
    report = a.report()
    assert report["complete"] == 2 and report["samples"] == 3
    assert report["slowest"]["slowest_shard"] == 2
    assert report["slowest_admission"]["slowest_shard"] == 7
    assert report["admission_counts"] == {
        "descriptor_batches": 3,
        "reused_descriptor_batches": 2,
        "alignment_repins": 3,
        "reads_with_alignment": 1,
        "alignment_floor": 3,
        "alignment_unchanged": 7,
        "alignment_yields": 2,
        "alignment_yield_owners": 3,
        "alignment_parks": 3,
        "alignment_wakes": 2,
        "capture_parks": 7,
        "capture_wakes": 4,
    }
    assert "secret" not in json.dumps(report)
    assert report["milliseconds"]["worker_cpu"] == {
        "samples": 1,
        "p50_ms": 50,
        "p95_ms": 50,
        "p99_ms": 50,
    }
    for key in ("worker_cpu", "inline_cpu", "wave_tail_cpu"):
        assert key + "_ns" not in report["slowest"]
        assert report["milliseconds"][key]["samples"] == 1
    for limit in (20, 50, 200, 250):
        assert duration_bin_us(limit * 1_000_000 - 1) < limit * 1_000
        assert duration_bin_us(limit * 1_000_000) == limit * 1_000


def admission_by_intent(samples, streams):
    """Supplement observed admission with a fixed three-normal, one-forced mix."""
    total = sum(values.total() for values in samples.values())
    result = {}
    for kind in ("normal", "forced"):
        values = samples[kind]
        count = values.total()
        issued = sum(s["issued"] for s in streams if s["kind"] == kind)
        result[kind] = dict(
            issued=issued,
            samples=count,
            sample_share=count / total if total else None,
            p99_ms=percentile_99_ms(values) / 1e6
            if count and count == issued
            else None,
        )

    fixed = None
    if all(result[kind]["p99_ms"] is not None for kind in ("normal", "forced")):
        fixed = comparison_runner()["fixed_admission_p99_ms"](
            samples["normal"], samples["forced"]
        )
    result["fixed_3_to_1_p99_ms"] = fixed
    return result


def test_admission_by_intent_weights_exact_samples_and_keeps_nearest_rank():
    streams = [
        dict(kind="normal", issued=300),
        dict(kind="normal", issued=600),
        dict(kind="forced", issued=100),
    ]
    normal = Counter({1_000_123: 900})
    forced = Counter({3_333_333: 95, 30_000_019: 5})
    samples = dict(normal=normal, forced=forced)
    result = admission_by_intent(samples, streams)
    assert result["normal"] == dict(
        issued=900, samples=900, sample_share=0.9, p99_ms=1.000123
    )
    assert result["forced"] == dict(
        issued=100, samples=100, sample_share=0.1, p99_ms=30.000019
    )
    assert percentile_99_ms(normal + forced) == 3_333_333
    assert result["fixed_3_to_1_p99_ms"] == 30.000019
    # Exactly 99% of the weighted observations now end at the lower value.
    forced.update({3_333_333: 1, 30_000_019: -1})
    assert admission_by_intent(samples, streams)["fixed_3_to_1_p99_ms"] == 3.333333


def test_admission_by_intent_requires_both_intents_and_every_issued_profile():
    streams = [dict(kind="normal", issued=2), dict(kind="forced", issued=2)]
    samples = dict(normal=Counter({1: 2}), forced=Counter({3: 1}))
    result = admission_by_intent(samples, streams)
    assert result["forced"]["p99_ms"] is None
    assert result["fixed_3_to_1_p99_ms"] is None
    samples["forced"].clear()
    assert admission_by_intent(samples, streams[:1])["fixed_3_to_1_p99_ms"] is None
    samples["normal"].clear()
    assert admission_by_intent(samples, [])["normal"]["sample_share"] is None


def p99_observations(report):
    return comparison_runner()["p99_observations"](report)


def test_target_observations_require_complete_native_acquisition():
    report = {
        "latency_by_route": {},
        "completed": 2,
        "read_samples_ns": {
            "normal/materialized_temporal": dict(
                client=[30_000_000, 40_000_000], admission=[1, 19_999_999]
            )
        },
        "write_p99_ms": None,
        "batches": 0,
        "read_phases": {"milliseconds": {"acquire": {"samples": 1, "p99_ms": 999}}},
        "native_phases": {
            "samples": 2,
            "complete": 2,
            "milliseconds": {"admission_elapsed": {"samples": 2, "p99_ms": 19.99}},
        },
    }
    measured = p99_observations(report)["acquisition"]
    assert measured["below_target"] is True
    assert measured["p99_ns"] == 19_999_999
    # Native measurements remain valid without terminal logs. The broad
    # request histogram is deliberately rounded down at a different precision.
    del report["read_phases"]
    assert p99_observations(report)["acquisition"] == measured
    clock = report["native_phases"]["milliseconds"]["admission_elapsed"]
    clock["samples"] = 1
    assert p99_observations(report)["acquisition"]["below_target"] is None
    clock["samples"] = 2
    # Failed statements have client timings but no successful native profile.
    report["completed"] = 3
    assert p99_observations(report)["acquisition"]["below_target"] is None
    report["native_phases"]["samples"] = 3
    assert p99_observations(report)["acquisition"]["below_target"] is None


def test_target_observations_keep_route_and_confirmation_boundaries():
    metrics = p99_observations(
        {
            "latency_by_client": client_latencies(
                {
                    "normal/scan": Counter({240_000: 100}),
                    "normal/materialized_temporal": Counter({49_000: 20}),
                    "forced/scan_missing_temporal_index": Counter({200_000: 30}),
                }
            ),
            "latency_by_route": {
                "normal/scan": {"count": 100, "p99_ms": 240},
                "normal/materialized_temporal": {"count": 20, "p99_ms": 49},
                "forced/scan_missing_temporal_index": {"count": 30, "p99_ms": 200},
            },
            "read_samples_ns": {
                "normal/scan": dict(client=[240_000_000] * 100, admission=[None] * 100),
                "normal/materialized_temporal": dict(
                    client=[49_000_001] * 20, admission=[None] * 20
                ),
                "forced/scan_missing_temporal_index": dict(
                    client=[200_000_000] * 30, admission=[None] * 30
                ),
            },
            "batches": 10,
            "replacement_sync": "full_index",
            "requested": 10,
            "ack_p99_ms": 50,
            "write_p99_ms": 50,  # A stale summary cannot attest to client receipts.
            "receipts": [
                dict(
                    batch=i + 1,
                    status="committed",
                    ack_ns=50_000_000,
                    confirmed_ns=260_000_001,
                )
                for i in range(10)
            ],
        }
    )
    assert metrics["acquisition"]["below_target"] is None
    assert metrics["materialized"]["samples"] == 20
    assert metrics["materialized"]["p99_ns"] == 49_000_001
    assert metrics["materialized"]["below_target"]
    assert metrics["normal"]["samples"] == 120
    assert metrics["normal"]["below_target"] is False
    assert metrics["exact"]["samples"] == 30
    assert metrics["exact"]["below_target"] is False
    assert metrics["confirmed_commit"]["p99_ns"] == 260_000_001
    assert not metrics["confirmed_commit"]["below_target"]


def test_targets_cannot_pass_on_failed_reads_or_partial_indexed_writes():
    report = dict(
        latency_by_client=client_latencies(
            {
                "normal/materialized_temporal": Counter({10_000: 98}),
                "normal/failed": Counter({45_000: 2}),
            }
        ),
        latency_by_route={"normal/materialized_temporal": {"count": 98, "p99_ms": 10}},
        read_samples_ns={
            "normal/materialized_temporal": dict(
                client=[10_000_000] * 98, admission=[None] * 98
            ),
            "normal/failed": dict(client=[45_000_000] * 2, admission=[None] * 2),
        },
        replacement_sync="write",
        batches=10,
        requested=10,
        write_p99_ms=20,
    )
    metrics = p99_observations(report)
    assert metrics["normal"]["samples"] == 100
    assert metrics["normal"]["p99_ms"] == 45
    assert metrics["normal"]["below_target"] is None
    assert metrics["materialized"]["samples"] == 98
    assert metrics["confirmed_commit"]["below_target"] is None
    report.update(replacement_sync="full_index", batches=9)
    assert p99_observations(report)["confirmed_commit"]["below_target"] is None
    report.update(batches=10)
    assert p99_observations(report)["confirmed_commit"]["below_target"] is None
    report["receipts"] = [
        dict(
            batch=i + 1, status="committed", ack_ns=19_999_999, confirmed_ns=20_000_000
        )
        for i in range(10)
    ]
    assert p99_observations(report)["confirmed_commit"]["below_target"] is True
    report["receipts"][3]["status"] = "committed_pending"
    pending = p99_observations(report)["confirmed_commit"]
    assert pending["samples"] == 9 and pending["below_target"] is None


def test_native_forced_target_rejects_mixed_temporal_folds():
    samples = {
        "forced/scan": dict(client=[90_000_000] * 99, admission=[None] * 99),
        "forced/scan_stale_temporal_index": dict(client=[1_000_000], admission=[None]),
    }
    fresh = p99_observations(dict(arm="fresh", read_samples_ns=samples))["exact"]
    assert fresh["samples"] == 100
    assert fresh["p99_ns"] is None and fresh["below_target"] is None
    legacy = p99_observations(dict(arm="upstream", read_samples_ns=samples))["exact"]
    assert legacy["p99_ns"] == 90_000_000 and legacy["below_target"] is True


def test_materialized_target_requires_identified_routes():
    clients = client_latencies(
        {
            "normal/materialized_temporal": Counter({10_000: 99}),
            "normal/unreported": Counter({10_000: 1}),
        }
    )
    metrics = p99_observations(
        {
            "latency_by_route": {
                "normal/materialized_temporal": {"count": 99, "p99_ms": 10}
            },
            "latency_by_client": clients,
            "read_samples_ns": {
                "normal/materialized_temporal": dict(
                    client=[10_000_000] * 99, admission=[None] * 99
                ),
                "normal/unreported": dict(client=[10_000_000], admission=[None]),
            },
        }
    )
    assert metrics["normal"]["below_target"] is True
    assert metrics["normal"]["samples"] == 100
    assert metrics["materialized"]["below_target"] is None
    assert scan_route("scan") and scan_route("scan_missing_temporal_index")
    assert not scan_route(None) and not scan_route("scanner")
    with pytest.raises(AssertionError):
        client_latencies({"forced/scanner": Counter({5: 1})})


def comparison_runner():
    import runpy

    root = Path(__file__).resolve().parents[3]
    return runpy.run_path(str(root / "scripts/ci/zig-statement-compare.py"))


def test_comparison_uses_private_build_and_install_paths(tmp_path, monkeypatch):
    build = comparison_runner()["build_arm"]
    stale = tmp_path / "zig/zig-out/bin/antfly"
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"unrelated")
    inherited = {"ZIG_LOCAL_CACHE_DIR": "ambient", "ZIG_GLOBAL_CACHE_DIR": "packages"}
    workspaces = []

    def install(command, *, cwd, env, stdout, stderr):
        assert cwd == tmp_path / "zig"
        prefix = Path(command[command.index("--prefix") + 1])
        cache = Path(env["ZIG_LOCAL_CACHE_DIR"])
        assert cache.parent == prefix.parent and cache != prefix
        assert env["ZIG_GLOBAL_CACHE_DIR"] == "packages"
        assert not prefix.exists() and not cache.exists()
        workspaces.append(prefix.parent)
        (prefix / "bin").mkdir(parents=True)
        (prefix / "bin/antfly").write_bytes(command[0].encode())
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(subprocess, "run", install)
    monkeypatch.setitem(build.__globals__, "copy_binary", shutil.copy2)
    for arm in ("upstream", "off", "fresh"):
        dest = tmp_path / arm
        dest.mkdir()
        assert build(tmp_path, dest, [arm], inherited)
        assert (dest / "antfly").read_bytes() == arm.encode()
        assert not workspaces[-1].exists()
    assert len(set(workspaces)) == 3
    assert inherited["ZIG_LOCAL_CACHE_DIR"] == "ambient"
    assert stale.read_bytes() == b"unrelated"


def require_convergence(report):
    """Only a verified handoff, terminal retirement and owner drain can stand alone."""
    assert report["arm"] == "fresh" and report["reader_mode"] == "mixed"
    assert report["replacement_sync"] == "full_index"
    seeds = report["seed_receipts"]
    receipts = report["receipts"]
    assert len(receipts) == report["batches"] == report["requested"] > 0
    assert all(r.get("confirmed_ns") is not None for r in (*seeds, *receipts))
    # require_retirement returns the observed count only after all unique
    # committed IDs also have a terminal retirement, before the sentinel.
    assert report.get("retired_after_seed") == len(seeds) > 0
    assert report.get("retired_after_workload") == len(seeds) + len(receipts)
    handoff = report.get("write_phases", {}).get("write_retirement_handoff", {})
    assert handoff.get("samples", 0) > 0
    # observe_drain requires consecutive fresh publications across all
    # owners before the deadline. A late recovery never counts as drained.
    drain = report.get("drain", {})
    assert drain.get("state") == "drained"
    assert len(drain.get("observations", ())) >= 2


@contextmanager
def record_workload(report, output, *, convergence_only=False):
    """Save the workload verdict even when host activity disqualifies timing."""
    report["convergence_only"] = convergence_only
    runner = comparison_runner()
    report["host_exclusions"] = runner["host_exclusions"](report)
    report["workload_verified"] = False
    try:
        yield
        if report.get("arm") == "fresh":
            assert runner["internal_admission_ok"](report), report.get("admission")
        if convergence_only:
            require_convergence(report)
        report["workload_verified"] = True
    finally:
        output.write_text(json.dumps(report, indent=2))
    if not convergence_only:
        assert not report["host_exclusions"], report["host_exclusions"]


def comparison_coverage_fixture():
    runner = comparison_runner()
    order = ("upstream", "fresh", "fresh", "upstream")
    runs = []
    for arm in order:
        # All five observations miss their limits but have complete coverage.
        bins = {
            "normal/materialized_temporal": Counter({60_000: 2}),
            "normal/scan": Counter({90_000: 1}),
            "forced/scan": Counter({210_000: 1}),
        }
        metrics = dict(
            completed=4,
            workload="concurrent",
            workload_verified=True,
            convergence_only=False,
            admission=dict(counts={}),
            host_samples=3,
            host_probe_failures={},
            host_longest_gap_seconds=1.5,
            competing_zig_by_batch={},
            competing_antfly_by_batch={},
            writer_window=dict(materialized=2),
            outcomes={"ok": 4},
            reader_streams=[
                dict(kind="normal", issued=3),
                dict(kind="forced", issued=1),
            ],
            latency_by_client=client_latencies(bins),
            read_samples_ns={
                key: dict(
                    client=[us * 1000 for us in values.elements()],
                    admission=[21_000_000] * values.total(),
                )
                for key, values in bins.items()
            },
            latency_by_route={
                key: dict(count=values.total(), **latency_quantiles(values))
                for key, values in bins.items()
            },
            native_phases=dict(
                samples=4,
                complete=4,
                milliseconds=dict(
                    admission_elapsed=dict(samples=4, p99_ms=21),
                    admission_route=dict(samples=4, p99_ms=16),
                    admission_route_lookup=dict(samples=4, p99_ms=2),
                    admission_route_descriptors=dict(samples=4, p99_ms=13),
                ),
            ),
            replacement_sync="full_index",
            receipts=[
                dict(
                    batch=1,
                    status="committed",
                    ack_ns=299_999_999,
                    confirmed_ns=300_000_000,
                )
            ],
            requested=1,
            batches=1,
            initial="ok",
            final=["ok", "ok"],
            sentinel=["ok", "ok"],
            sentinel_receipts=[
                dict(batch=2, rows=1, status="committed", ack_ns=1, confirmed_ns=2)
            ],
            write_p99_ms=300,
        )
        metrics["p99_observations"] = p99_observations(metrics)
        runs.append(dict(arm=arm, exit_code=0, compiler_overlap=False, metrics=metrics))
    return runner, runs, order


def test_delivery_replay_pairs_unrounded_clocks_without_native_profiles():
    runner = comparison_runner()
    route = "normal/materialized_temporal"
    samples = dict(
        client=[56_000_003] * 100,
        delivery=[4_000_001] * 99 + [56_000_003],
        admission=[None] * 100,
    )
    report = dict(
        arm="upstream",
        size="release",
        read_samples_ns={route: samples},
        latency_by_route={route: dict(count=100)},
        reader_streams=[dict(kind="normal", issued=100)],
    )
    targets = p99_observations(report)
    assert targets["materialized"]["below_target"] is False
    assert targets["acquisition"]["p99_ns"] is None
    replay = runner["delivery_p99_by_route"]
    observed = replay(json.loads(json.dumps(report)))
    assert (
        observed["normal"]
        == observed[route]
        == dict(expected=100, samples=100, p99_ns=4_000_001, p99_ms=4.000001)
    )
    # Never substitute client time for a missing delivery, or silently
    # re-pair the remaining clocks after dropping a sample.
    for invalid in (None, False, 0, -1, 56_000_004):
        samples["delivery"][0] = invalid
        paired = replay(report)
        assert paired["normal"]["samples"] == 99
        assert paired[route]["p99_ns"] is None
    samples["delivery"].pop(0)
    assert replay(report)[route]["p99_ns"] is None
    del samples["delivery"]
    assert replay(report) == {}
    assert p99_observations(report) == targets


def test_delivery_coverage_requires_verified_matching_routes_on_every_repeat():
    runner, runs, order = comparison_coverage_fixture()
    coverage = runner["comparison_coverage"]
    original = coverage(runs, order)["upstream"]["comparable_to_fresh"]
    route = "normal/materialized_temporal"
    for run in runs:
        report = run["metrics"]
        for samples in report["read_samples_ns"].values():
            samples["delivery"] = [wall - 1 for wall in samples["client"]]
        report["delivery_p99_by_route"] = runner["delivery_p99_by_route"](report)
    controls = coverage(runs, order)["upstream"]
    assert route in controls["delivery_comparable_to_fresh"]
    assert "forced/scan" in controls["delivery_comparable_to_fresh"]
    # The original p99 remains valid. Its delivery-only sibling cannot use
    # stale summaries or substitute the ordinary client's fallback samples.
    paired = runs[1]["metrics"]["read_samples_ns"][route]
    paired["delivery"] = [21_000_001, 21_000_002]
    controls = coverage(runs, order)["upstream"]
    assert controls["comparable_to_fresh"] == original
    assert route not in controls["delivery_comparable_to_fresh"]
    assert "forced/scan" in controls["delivery_comparable_to_fresh"]
    # A response preceding its own admission invalidates acquisition too.
    paired["delivery"] = [1, 2]
    controls = coverage(runs, order)["upstream"]
    assert set(controls["comparable_to_fresh"]) == set(original) - {"acquisition"}
    runs[-1]["metrics"]["competing_zig_by_batch"] = {1: 1}
    assert coverage(runs, order)["upstream"]["delivery_comparable_to_fresh"] == []


def test_target_evidence_replays_strict_nearest_ranks_without_tracing():
    report = dict(
        read_samples_ns={
            "normal/materialized_temporal": dict(
                client=[49_999_999] * 99 + [70_000_000],
                admission=[19_999_999] * 100,
            ),
            "normal/scan_stale_temporal_index": dict(
                client=[300_000_000] * 2, admission=[20_000_000] * 2
            ),
            "forced/scan": dict(
                client=[199_999_999] * 98 + [200_000_000] * 2,
                admission=[19_999_999] * 99 + [20_000_000],
            ),
        },
        native_phases=dict(
            samples=202,
            complete=202,
            milliseconds=dict(admission_elapsed=dict(samples=202)),
        ),
        completed=202,
        replacement_sync="full_index",
        requested=100,
        batches=100,
        receipts=[
            dict(
                batch=i + 1,
                status="committed",
                ack_ns=10_000_000,
                confirmed_ns=249_999_999 if i else 900_000_000,
            )
            for i in range(100)
        ],
    )
    replay = p99_observations(json.loads(json.dumps(report)))
    assert {k: v["p99_ns"] for k, v in replay.items()} == dict(
        acquisition=20_000_000,
        materialized=49_999_999,
        normal=300_000_000,
        exact=200_000_000,
        confirmed_commit=249_999_999,
    )
    assert {k for k, v in replay.items() if v["below_target"]} == {
        "materialized",
        "confirmed_commit",
    }


@pytest.mark.parametrize("arm", ["upstream", "fresh"])
def test_release_does_not_qualify_a_routing_tail_with_only_a_maximum(arm):
    runner, runs, _ = comparison_coverage_fixture()
    run = next(r for r in runs if r["arm"] == arm)
    metrics = run["metrics"]
    metrics["size"] = "release"
    key = "normal/materialized_temporal"
    metrics["replacement_overlap"] = dict(
        delivered={key: 1}, advanced={key: 1} if arm == "fresh" else {}
    )
    for count in (1, 99, 100):
        metrics["read_samples_ns"][key] = dict(
            client=[30_000_000] * count, admission=[10_000_000] * count
        )
        metrics["latency_by_route"][key]["count"] = count
        metrics["reader_streams"][0]["issued"] = count + 1
        metrics["completed"] = count + 2
        metrics["outcomes"] = {"ok": count + 2}
        metrics["writer_window"]["materialized"] = count
        metrics["p99_observations"] = p99_observations(metrics)
        measured = metrics["p99_observations"]["materialized"]
        assert measured["p99_ms"] == 30.0
        assert measured["samples"] == count
        assert measured["below_target"] is (True if count == 100 else None)
        assert ("materialized" in runner["covered_metrics"](run)) == (count == 100)
        assert ("materialized" in runner["unmet_targets"](metrics)) == (count < 100)

    # Enough total samples, but only fallbacks have the required evidence
    # between confirmations. Controls cannot attest native revisions.
    proof = "advanced" if arm == "fresh" else "delivered"
    evidence = {"normal/scan_temporal_index_not_ready": 1}
    metrics["replacement_overlap"][proof] = evidence
    assert "materialized" not in runner["covered_metrics"](run)
    for invalid in (0, -1, True):
        evidence[key] = invalid
        assert "materialized" not in runner["covered_metrics"](run)


def test_target_evidence_rejects_unpaired_samples_and_stale_claims():
    runner, runs, _ = comparison_coverage_fixture()
    verify = runner["covered_metrics"]
    run = runs[1]
    data = run["metrics"]
    samples = data["read_samples_ns"]["forced/scan"]
    samples["admission"][0] = None
    assert "acquisition" not in verify(run)
    assert {"exact", "materialized"} <= verify(run)
    samples["admission"][0] = 21_000_000
    assert "acquisition" in verify(run)
    samples["client"][0] += 1
    assert "exact" not in verify(run)
    assert {"normal", "materialized"} <= verify(run)
    data["p99_observations"]["materialized"]["below_target"] = True
    assert "materialized" not in verify(run)
    data["receipts"][0]["confirmed_ns"] += 1
    assert "confirmed_commit" not in verify(run)


@pytest.mark.parametrize(
    "change",
    [
        dict(batch=2),
        dict(batch=True),
        dict(status="committed_pending"),
        dict(confirmed_ns=None),
        dict(confirmed_ns=True),
        dict(ack_ns=301_000_000),
    ],
)
def test_commit_target_needs_ordered_full_index_confirmation(change):
    runner, runs, _ = comparison_coverage_fixture()
    run = runs[1]
    data = run["metrics"]
    data["receipts"][0].update(change)
    assert p99_observations(data)["confirmed_commit"]["below_target"] is None
    assert "confirmed_commit" not in runner["covered_metrics"](run)


def test_fresh_admission_requires_route_detail_for_each_issued_profile():
    runner, runs, order = comparison_coverage_fixture()
    for run in runs[:2]:
        clocks = run["metrics"]["native_phases"]["milliseconds"]
        clocks["admission_route_descriptors"]["samples"] -= 1
    coverage = runner["comparison_coverage"](runs, order)
    assert "acquisition" in coverage["upstream"]["covered"]
    assert "acquisition" not in coverage["fresh"]["covered"]


def test_control_coverage_is_independent_of_limits_and_instrumentation():
    runner, runs, order = comparison_coverage_fixture()
    coverage = runner["comparison_coverage"]
    fresh = runs[1]["metrics"]
    missing = runner["unmet_targets"](fresh)
    assert missing == ["acquisition", "materialized", "exact", "confirmed_commit"]
    assert runner["workload_checks"](fresh)["normal_including_fallbacks"] is False
    assert coverage(runs, order)["upstream"]["comparable_to_fresh"] == sorted(
        [*missing, "normal"]
    )
    # The legacy control lacks admission. A pending response in the other
    # repeat invalidates only the indexed write comparison.
    reads = ["exact", "materialized", "normal"]
    del runs[0]["metrics"]["native_phases"]
    assert coverage(runs, order)["upstream"]["covered"] == ["confirmed_commit", *reads]
    runs[-1]["metrics"]["receipts"][0]["status"] = "committed_pending"
    assert coverage(runs, order)["upstream"]["covered"] == reads
    fresh["p99_observations"]["normal"]["samples"] -= 1
    result = coverage(runs, order)["upstream"]
    assert result["covered"] == reads
    assert result["comparable_to_fresh"] == ["exact", "materialized"]
    assert runner["unmet_targets"](fresh) == missing
    fresh["p99_observations"]["materialized"]["p99_ms"] = None
    assert coverage(runs, order)["upstream"]["comparable_to_fresh"] == ["exact"]


def test_fresh_comparison_rejects_internal_admission_failures(tmp_path):
    runner, runs, _ = comparison_coverage_fixture()
    check = runner["workload_checks"]
    covered = runner["covered_metrics"]
    legacy, fresh = runs[:2]
    report = fresh["metrics"]
    report["arm"] = "fresh"
    output, log = tmp_path / "result.json", tmp_path / "data.log"
    recapture = "statement_failure phase=fence cause=TopologyChanged\n"
    log.write_text(recapture)
    report["admission"] = admission_evidence(log)
    assert check(report)["internal_admission"] and covered(fresh)
    for line in (
        "data read-index wait failed error=ReadIndexTimeout group=7",
        "data raft apply wait timed out group_id=7 target=9 applied=8",
        "data raft batch outcome unknown after proposal group=7",
        "runtime callback returned untransportable error code=1",
    ):
        log.write_text(f"{line}\n{recapture}")
        report["admission"] = admission_evidence(log)
        assert not check(report)["internal_admission"]
        assert not covered(fresh)
        with pytest.raises(AssertionError):
            with record_workload(report, output):
                pass
        assert not json.loads(output.read_text())["workload_verified"]
        report["workload_verified"] = True
    # Missing native evidence must not qualify a fresh repeat. Older
    # controls still supply client timings without the native log fields.
    for run in (fresh, legacy):
        del run["metrics"]["admission"]
    assert not covered(fresh) and covered(legacy)


def test_operation_targets_do_not_conflate_pooled_latency_with_client_workload():
    runner, runs, _ = comparison_coverage_fixture()
    metrics = runs[1]["metrics"]
    metrics.update(
        reader_mode="mixed",
        reader_period_ns=100_000_000,
        admission_by_intent={"fixed_3_to_1_p99_ms": 30.0},
    )
    for name, metric in metrics["p99_observations"].items():
        if name != "normal":
            metric.update(p99_ms=3.0, below_target=True)
    assert not runner["unmet_targets"](metrics)
    workload = runner["workload_checks"]
    assert workload(metrics) == dict(
        internal_admission=True,
        normal_including_fallbacks=False,
        paced_mix_acquisition=False,
        offered_deadlines=False,
    )
    metrics["pacing_by_intent"] = dict(
        normal=dict(offered_target_met=True), forced=dict(offered_target_met=None)
    )
    assert workload(metrics)["offered_deadlines"] is False
    metrics["pacing_by_intent"]["forced"]["offered_target_met"] = True
    assert workload(metrics)["offered_deadlines"] is True
    metrics["admission_by_intent"]["fixed_3_to_1_p99_ms"] = 19.99
    assert workload(metrics)["paced_mix_acquisition"] is True
    metrics["admission_by_intent"].clear()
    assert workload(metrics)["paced_mix_acquisition"] is False
    metrics["reader_period_ns"] = 0
    assert workload(metrics)["paced_mix_acquisition"] is None


def test_comparison_requires_concurrent_materialization_and_complete_controls():
    runner, runs, order = comparison_coverage_fixture()
    coverage = runner["comparison_coverage"]
    missing = runner["missing_comparisons"]
    del runs[0]["metrics"]["native_phases"]
    assert missing(coverage(runs, order)) == {}
    # A materialized response observed only after the writer stops is
    # useful timing data but cannot qualify the concurrent comparison.
    candidate = runs[0]["metrics"]
    candidate["writer_window"]["materialized"] = 0
    assert missing(coverage(runs, order)) == {"upstream": ["materialized"]}
    candidate["receipts"][0]["status"] = "committed_pending"
    assert missing(coverage(runs, order)) == {
        "upstream": ["confirmed_commit", "materialized"]
    }
    candidate["workload"] = "isolated"
    assert missing(coverage(runs, order)) == {"upstream": ["confirmed_commit"]}


def test_large_control_changes_only_seed_volume_from_medium():
    runner = comparison_runner()
    sizes = runner["SIZES"]
    assert sizes["large"][:2] == sizes["release"][:2] == (120000, 16)
    assert sizes["large"][1:] == sizes["medium"][1:] == (16, 100)
    assert sizes["release"][2] == 1200
    for period in (0, 100):
        assert (
            runner["qualification_kind"]("large", "skewed", period, 5) == "diagnostic"
        )


def test_maintenance_intervals_are_distinct_comparison_arms():
    runner, _, _ = comparison_coverage_fixture()
    scope = runner["qualification_kind"]
    assert scope("release", "skewed", 100, 5) == "latency"
    assert scope("release", "skewed", 100, 100) == "serving_default_latency"
    assert scope("release", "skewed", 100, 60000) == "diagnostic"
    assert (
        scope("release", "balanced", 0, 100)
        == "serving_default_balanced_saturation_control"
    )


def test_comparison_rejects_an_underdriven_repeat_without_dropping_issued_data():
    runner, runs, order = comparison_coverage_fixture()
    compare = runner["comparison_coverage"]
    for run in runs:
        samples = run["metrics"]
        samples["reader_period_ns"] = 100_000_000
        for stream in samples["reader_streams"]:
            stream["scheduled"] = stream["issued"]
    assert not runner["missing_comparisons"](compare(runs, order))
    # A forced stream drops one slot. Its issued response is still
    # measurable, but the workload no longer matches its paired repeat.
    runs[0]["metrics"]["reader_streams"][1]["scheduled"] += 1
    assert "exact" in runner["covered_metrics"](runs[0])
    coverage = compare(runs, order)
    assert coverage["upstream"]["runs"] == 2
    assert coverage["upstream"]["comparable_to_fresh"] == []
    assert coverage["fresh"]["covered"]
    assert "confirmed_commit" in runner["missing_comparisons"](coverage)["upstream"]


def test_comparison_keeps_paced_demand_separate_from_issued_samples():
    runner, runs, order = comparison_coverage_fixture()
    cadence = runner["offered_p99_observable"]
    metrics = runs[0]["metrics"]
    assert cadence(metrics) is None
    metrics["reader_period_ns"] = 100_000_000
    streams = metrics["reader_streams"]
    streams[0].update(issued=300, scheduled=300)
    streams[1].update(issued=99, scheduled=100)
    assert cadence(metrics) is True
    # Pooling hides an overloaded exact reader behind the three normal ones.
    streams[1]["issued"] = 98
    assert cadence(metrics) is False
    streams[1].update(issued=4, scheduled=6)
    assert cadence(metrics) is False


@pytest.mark.parametrize(
    "change",
    [
        dict(host_samples=0),
        dict(host_samples=1),
        dict(host_probe_failures=None),
        dict(host_probe_failures={"missing_fixture": 1}),
        dict(host_longest_gap_seconds=None),
        dict(host_longest_gap_seconds=2.01),
        dict(competing_zig_by_batch={3: 1}),
        dict(competing_antfly_by_batch=None),
        dict(workload_verified=False),
    ],
)
def test_timing_rejects_unverified_or_unobserved_workloads(change):
    runner, runs, order = comparison_coverage_fixture()
    run = runs[1]
    run["metrics"].update(change)
    # Reject a questionable repeat even if its process exited successfully
    # and the arm-level overlap flag stayed false.
    assert runner["covered_metrics"](run) == set()
    paired = runner["comparison_coverage"](runs, order)
    assert paired["upstream"]["comparable_to_fresh"] == []


@pytest.mark.parametrize(
    "change,reason",
    [
        (dict(competing_zig_by_batch={4: 1}), "zig_overlap"),
        (dict(host_probe_failures={"process_list": 1}), "host_probe_failed"),
    ],
)
def test_host_classification_preserves_the_workload_verdict(tmp_path, change, reason):
    runner, runs, _ = comparison_coverage_fixture()
    report = runs[1]["metrics"]
    output = tmp_path / "workload.json"
    report.update(change)
    with pytest.raises(AssertionError, match=reason):
        with record_workload(report, output):
            pass
    data = json.loads(output.read_text())
    assert data["workload_verified"] and data["host_exclusions"] == [reason]
    assert not runner["covered_metrics"](dict(runs[1], metrics=data))
    # Competition must never hide an incorrect result.
    with pytest.raises(AssertionError, match="mixed revision"):
        with record_workload(report, output):
            raise AssertionError("mixed revision")
    assert not json.loads(output.read_text())["workload_verified"]


@pytest.mark.parametrize(
    "arm,probe,error",
    [
        ("off", "initial", "ConnectionError"),
        ("upstream", "final", "Timeout"),
        ("v03", "sentinel", "JSONDecodeError"),
        ("fresh", "sentinel", "Timeout"),
    ],
)
def test_probe_failure_keeps_diagnostics_but_never_qualifies(
    tmp_path, arm, probe, error
):
    runner, runs, _ = comparison_coverage_fixture()
    run = runs[1] if arm == "fresh" else runs[0]
    run["arm"] = arm
    report = run["metrics"]
    report.update(arm=arm, initial="ok", final=["ok", "ok"], sentinel=["ok", "ok"])
    if arm != "fresh":
        del report["native_phases"]
    for samples in report["read_samples_ns"].values():
        if arm != "fresh":
            samples["admission"] = [None] * len(samples["client"])
        samples["delivery"] = [wall - 1 for wall in samples["client"]]
    report["p99_observations"] = runner["p99_observations"](report)
    report["delivery_p99_by_route"] = runner["delivery_p99_by_route"](report)
    assert "materialized" in runner["covered_metrics"](run)
    require_read_probes(report)

    class Client:
        calls = 0

        def post(self, url, *, json, timeout):
            self.calls += 1
            if error == "JSONDecodeError":
                response = requests.Response()
                response.status_code = 200
                response._content = b"private response"
                return response
            raise getattr(requests, error)("private transport error")

    client = Client()
    status = probe_read(client, "/private", {"private": True}, {}, arm == "fresh", True)
    assert client.calls == 1 and status == error
    if probe == "initial":
        report["initial"] = status
    else:
        report[probe][1] = status
    output = tmp_path / "report.json"
    with pytest.raises(AssertionError, match=error):
        with record_workload(report, output):
            require_read_probes(report)
    data = json.loads(output.read_text())
    assert "private" not in output.read_text()
    assert data[probe] == report[probe] and data["workload_verified"] is False
    for key in ("read_samples_ns", "delivery_p99_by_route", "receipts"):
        assert data[key] == report[key]
    assert not runner["covered_metrics"](dict(run, metrics=data))


def test_convergence_only_needs_proof_and_never_qualifies_timing(tmp_path, monkeypatch):
    runner, runs, _ = comparison_coverage_fixture()
    run = runs[1]
    report = run["metrics"]
    queue = iter([drain_sample(2), drain_sample(3)])
    monkeypatch.setitem(observe_drain.__globals__, "debt_sample", lambda _: next(queue))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    monkeypatch.setattr(time, "monotonic_ns", lambda: 102)
    report.update(
        arm="fresh",
        reader_mode="mixed",
        seed_receipts=[dict(confirmed_ns=1)],
        retired_after_seed=1,
        retired_after_workload=2,
        write_phases=dict(write_retirement_handoff=dict(samples=1)),
        drain=observe_drain(None, drain_sample(1), 100),
    )
    output = tmp_path / "convergence.json"
    for overlap in ({}, {4: 1}):
        report["competing_zig_by_batch"] = overlap
        with record_workload(report, output, convergence_only=True):
            pass
        data = json.loads(output.read_text())
        assert data["workload_verified"] and data["convergence_only"]
        assert "convergence_only" in runner["timing_exclusions"](data)
        assert not runner["covered_metrics"](dict(run, metrics=data))
    # The default is still a timing run, even with complete drain evidence.
    with pytest.raises(AssertionError, match="zig_overlap"):
        with record_workload(report, output):
            pass
    for change in (
        dict(arm="off"),
        dict(write_phases={}),
        dict(drain={"state": "timeout"}),
        dict(retired_after_seed=None),
        dict(retired_after_workload=1),
        dict(batches=0),
    ):
        with pytest.raises(AssertionError):
            with record_workload(dict(report, **change), output, convergence_only=True):
                pass
        failed = json.loads(output.read_text())
        assert not failed["workload_verified"]
        assert failed["host_exclusions"] == ["zig_overlap"]
    with pytest.raises(AssertionError, match="wrong bucket"):
        with record_workload(report, output, convergence_only=True):
            raise AssertionError("wrong bucket")
    assert not json.loads(output.read_text())["workload_verified"]


def test_control_coverage_rejects_missing_failed_and_overlapped_repeats():
    runner, runs, order = comparison_coverage_fixture()
    coverage = runner["comparison_coverage"]
    assert coverage(runs[:-1], order)["upstream"]["comparable_to_fresh"] == []
    for index in (0, 2):
        for change in (
            dict(exit_code=1),
            dict(compiler_overlap=True),
            dict(
                metrics=dict(runs[index]["metrics"], competing_antfly_by_batch={2: {}})
            ),
            dict(metrics={}),
        ):
            original = runs[index]
            runs[index] = dict(original, **change)
            assert coverage(runs, order)["upstream"]["comparable_to_fresh"] == []
            runs[index] = original


def cpu_seconds(value):
    # Darwin reports minutes:seconds.fractions. Linux can include days
    # and hours and rounds to whole seconds.
    days, _, clock = value.rpartition("-")
    *prefix, seconds = clock.split(":")
    assert len(prefix) in (1, 2), value
    return (
        int(days or 0) * 86400
        + (int(prefix[0]) * 3600 if len(prefix) == 2 else 0)
        + int(prefix[-1]) * 60
        + float(seconds)
    )


def fixture_cpu(server):
    roles = {server.data_proc.pid: "data", server.metadata_proc.pid: "metadata"}
    started = time.monotonic_ns()
    rows = subprocess.check_output(
        ["ps", "-o", "pid=,time=", "-p", ",".join(map(str, roles))],
        text=True,
        timeout=10,
    )
    # ps samples inside the call. Approximate that instant by the midpoint.
    sampled = (started + time.monotonic_ns()) // 2
    sample = {}
    for row in rows.splitlines():
        pid, clock = row.split()
        sample[roles[int(pid)]] = cpu_seconds(clock)
    assert len(sample) == 2, rows
    return sampled, sample


def cpu_interval(before, after, *, workload=None):
    """Process CPU per second between probes, including server maintenance."""
    elapsed = (after[0] - before[0]) / 1e9
    seconds = {role: after[1][role] - start for role, start in before[1].items()}
    assert elapsed > 0 and min(seconds.values()) >= 0
    result = {
        "wall_seconds": elapsed,
        "cpu_seconds": seconds,
        "mean_busy_cores": sum(seconds.values()) / elapsed,
    }
    if workload is not None:
        start, end = workload
        assert before[0] <= start <= end <= after[0]
        result.update(
            workload_seconds=(end - start) / 1e9,
            sample_lead_seconds=(start - before[0]) / 1e9,
            sample_lag_seconds=(after[0] - end) / 1e9,
        )
    return result


def finish_fixture_cpu(server, readers, sampler):
    # Keep the CPU endpoint independent of a late filesystem walk. Propagate
    # sampler failures here before touching any of its sample collections.
    wait(readers)
    endpoint = fixture_cpu(server)
    sampler.join()
    return endpoint


def test_fixture_cpu_intervals():
    assert cpu_seconds("123:04.50") == 7384.5
    assert cpu_seconds("01:02:03") == 3723
    assert cpu_seconds("1-02:03:04") == 93784
    summary = cpu_interval(
        (0, {"data": 4, "metadata": 1}),
        (2_000_000_000, {"data": 9, "metadata": 2}),
    )
    assert summary["mean_busy_cores"] == 3
    assert summary["cpu_seconds"] == {"data": 5, "metadata": 1}


def test_fixture_cpu_brackets_workload_before_sampler_join(monkeypatch):
    from types import SimpleNamespace

    server = SimpleNamespace(
        data_proc=SimpleNamespace(pid=1), metadata_proc=SimpleNamespace(pid=2)
    )
    now = 0
    probes = iter(("1 0:01\n2 0:02", "1 0:04\n2 0:03"))

    def sample(*args, **kwargs):
        nonlocal now
        now += 2
        return next(probes)

    def join():
        nonlocal now
        now += 40

    monkeypatch.setattr(time, "monotonic_ns", lambda: now * 1_000_000_000)
    monkeypatch.setattr(subprocess, "check_output", sample)
    start = fixture_cpu(server)
    now = 6
    end = finish_fixture_cpu(server, [], SimpleNamespace(join=join))
    assert now == 48
    measured = cpu_interval(start, end, workload=(2_000_000_000, 5_000_000_000))
    assert measured["wall_seconds"] == 6
    assert measured["workload_seconds"] == 3
    assert measured["sample_lead_seconds"] == 1
    assert measured["sample_lag_seconds"] == 2
    assert measured["mean_busy_cores"] == 4 / 6


def test_comparison_route_rates_share_wall_time():
    rates = route_rates(
        Counter({"normal/materialized": 8, "forced/scan": 1}), 2_000_000_000
    )
    assert rates == {"normal/materialized": 4, "forced/scan": 0.5}
    assert sum(rates.values()) == 4.5
    assert route_rates({}, 0) is None


def comparison_fields(layout):
    hours, prefixes = hourly_fields()
    assert layout in ("skewed", "balanced"), layout
    if layout == "balanced":
        # The decimal suffix starts at '0' or higher, so each one-character
        # hex prefix lands at or above the corresponding ASCII boundary.
        prefixes = list("0123456789abcdef")
    return hours, prefixes


def comparison_documents(hours, prefixes, ids, shift, *, unique_documents=False):
    if unique_documents:
        ids = tuple(ids)
    docs = hourly_documents(hours, prefixes, ids, shift)
    if unique_documents:
        # An absolute row ID in centiseconds survives seed chunk boundaries
        # and partial replacements. Add three bytes, keep the same hour and
        # leave /other unchanged for the two forced scan predicates.
        for i, doc in zip(ids, docs.values(), strict=True):
            seconds, fraction = divmod(i, 100)
            minute, second = divmod(seconds, 60)
            assert 0 <= minute < 60
            doc["at"] = f"{doc['at'][:14]}{minute:02}:{second:02}.{fraction:02}Z"
    return docs


@pytest.mark.parametrize("layout", ["skewed", "balanced"])
def test_unique_comparison_preserves_hourly_workload(layout):
    hours, prefixes = comparison_fields(layout)
    scope = comparison_runner()["qualification_kind"]
    for period in (0, 100):
        kind = scope("release", layout, period, 5, unique_documents=True)
        assert kind == "diagnostic"

    ordinary, unique = {}, {}
    # Include seed chunk and minute boundaries, both batch sizes and the
    # final single-row sentinel. Check the entire mixed population each time.
    for ids, shift in (
        (range(120), 0),
        ([4999, 5000, 5999], 0),
        ([6000, 119999], 0),
        (range(24), 1),
        (range(120), 2),
        ([0], 3),
    ):
        docs = comparison_documents(hours, prefixes, ids, shift)
        assert docs == hourly_documents(hours, prefixes, ids, shift)
        ordinary.update(docs)
        unique.update(
            comparison_documents(hours, prefixes, ids, shift, unique_documents=True)
        )
        assert unique.keys() == ordinary.keys()
        assert len({doc["at"] for doc in unique.values()}) == len(ordinary)
        for key, doc in unique.items():
            stamp = time.strptime(doc["at"], "%Y-%m-%dT%H:%M:%S.%fZ")
            assert time.strftime("%Y-%m-%dT%H:00:00Z", stamp) == ordinary[key]["at"]
            assert doc["other"] == ordinary[key]["other"]
            assert len(doc["at"]) == len(ordinary[key]["at"]) + 3


def initial_boundaries(shards):
    # tables.zig compares raw key bytes with lowercase ASCII hex boundaries.
    # Both comparison shard counts divide 256 so the low byte is omitted.
    assert shards in (4, 16)
    return [f"{i * 256 // shards:02x}".encode("ascii") for i in range(1, shards)]


def count_seed_ranges(counts, keys):
    boundaries = initial_boundaries(len(counts))
    for key in keys:
        counts[bisect_right(boundaries, key.encode("utf-8"))] += 1


@pytest.mark.parametrize("rows,shards", [(960, 4), (12000, 16), (120000, 16)])
@pytest.mark.parametrize("layout", ["skewed", "balanced"])
def test_comparison_seed_distribution(layout, rows, shards):
    hours, prefixes = comparison_fields(layout)
    counts = [0] * shards
    bins = Counter()
    for start in range(0, rows, 5000):
        ids = range(start, min(start + 5000, rows))
        docs = hourly_documents(hours, prefixes, ids, 0)
        if layout == "skewed":
            legacy = hourly_fields()[1]
            assert list(docs) == [legacy[i % 12] + str(i) for i in ids]
        count_seed_ranges(counts, docs)
        bins.update(doc["at"] for doc in docs.values())
        assert all(doc["other"] == hours[0] for doc in docs.values())
    assert bins == Counter({h: rows // 24 for h in hours})
    # Both replacement sizes touch every populated range in both layouts.
    for shift, size in ((1, 24), (2, 120)):
        updated = [0] * shards
        replacements = hourly_documents(hours, prefixes, range(size), shift)
        count_seed_ranges(updated, replacements)
        assert list(map(bool, updated)) == list(map(bool, counts))
    if layout == "balanced":
        assert counts == [rows // shards] * shards
    else:
        owners = [0, 1, 2, 3] if shards == 4 else [0, 7, 9, 15]
        assert [i for i, n in enumerate(counts) if n] == owners
        assert [counts[i] for i in owners] == [rows // 12 * n for n in (3, 1, 2, 6)]


def test_balanced_comparison_detects_every_torn_rotation():
    hours, prefixes = comparison_fields("balanced")
    boundaries = initial_boundaries(16)
    docs = hourly_documents(hours, prefixes, range(120), 0)
    expected = Counter({h: 5 for h in hours})
    for shift, size in ((1, 24), (2, 120)):
        updates = hourly_documents(hours, prefixes, range(size), shift)
        parity = [0] * 16
        for key, new in updates.items():
            owner = bisect_right(boundaries, key.encode("utf-8"))
            parity[owner] ^= 1 << hours.index(docs[key]["at"])
            parity[owner] ^= 1 << hours.index(new["at"])
        # Enumerate every subset of owners. Only empty and complete commits
        # preserve the parity of all hourly counts.
        subsets = [0]
        for delta in parity:
            subsets += [bits ^ delta for bits in subsets]
        assert subsets[0] == subsets[-1] == 0 and all(subsets[1:-1])
        docs.update(updates)
        assert Counter(doc["at"] for doc in docs.values()) == expected


def comparison_submitter(api, table_name, *, rounds, sync):
    """Bind the destination before reader diagnostics and the final sentinel."""
    assert sync in ("write", "full_index")

    def submit(docs, shift, on_ack=None):
        # Only timed replacements vary their acknowledgement level. Setup and
        # the one-row sentinel must be visible to the indexed verification.
        confirm_batch(
            api,
            table_name,
            docs,
            indexed=True,
            wait_for_index=sync == "full_index" or shift == 0 or shift > rounds,
            on_ack=on_ack,
        )

    return submit


@pytest.mark.parametrize("sync", ["write", "full_index"])
def test_comparison_sentinel_uses_original_table_and_index_barrier(sync):
    writes = []

    class API:
        def batch_write(self, table, *, inserts, sync_level):
            writes.append((table, len(inserts), sync_level))
            return {"status": "committed", "inserted": len(inserts)}

    table = "hourly_activation"
    submit = comparison_submitter(API(), table, rounds=20, sync=sync)
    hours, prefixes = comparison_fields("skewed")
    submit(comparison_documents(hours, prefixes, range(960), 0), 0)
    submit(comparison_documents(hours, prefixes, range(120), 20), 20)
    submit(comparison_documents(hours, prefixes, [0], 21), 21)
    assert writes == [
        (table, 960, "full_index"),
        (table, 120, sync),
        (table, 1, "full_index"),
    ]


def sentinel_counts(expected, hours, rounds):
    # All profiles finish with an even round replacing the first 120 rows.
    # Moving just row zero one hour makes stale seed/final histograms detectable.
    assert rounds > 0 and rounds % 2 == 0
    counts = expected.copy()
    counts[hours[rounds % 24]] -= 1
    counts[hours[(rounds + 1) % 24]] += 1
    return counts


@pytest.mark.parametrize("rounds", [20, 100, 1200])
@pytest.mark.parametrize("layout", ["skewed", "balanced"])
def test_comparison_sentinel_changes_final_histogram(rounds, layout):
    hours, prefixes = comparison_fields(layout)
    rows = hourly_documents(hours, prefixes, range(120), rounds)
    before = Counter(row["at"] for row in rows.values())
    rows.update(hourly_documents(hours, prefixes, [0], rounds + 1))
    after = Counter(row["at"] for row in rows.values())
    assert before != after == sentinel_counts(before, hours, rounds)


def dispatch_window(receipts, start_ns):
    """Bucket by confirmations before dispatch, even when validation runs late."""
    # Only the writer appends. Its last receipt may still be awaiting confirmation.
    after = len(receipts) // REPLACEMENT_WINDOW * REPLACEMENT_WINDOW
    while after:
        receipt = receipts[after - 1]
        confirmed = receipt.get("confirmed_ns")
        if confirmed is not None and receipt["start_ns"] + confirmed <= start_ns:
            break
        after -= REPLACEMENT_WINDOW
    return after


class RevisionWindow:
    """Reduce validated shard proofs without retaining individual read vectors."""

    def __init__(self):
        self.reads = Counter()
        self.targets = Counter()
        self.gaps = Counter()
        self.reply_gaps = Counter()

    def observe(self, initial, observed):
        seed = initial.get("revisions")
        if not seed:
            return False
        populated = worst = 0
        advanced = True
        for shard in observed["shard_reads"]:
            group = shard["group_id"]
            read = shard["consistency"]["read_revision"]
            target = shard["freshness"]["target_revision"]
            # A gap is a local revision distance, never a batch count or age.
            gap = target - read
            self.gaps[gap] += 1
            worst = max(worst, gap)
            if seed[group] > 0:
                populated += 1
                advanced &= read > seed[group]
                self.reads[group] = max(self.reads[group], read)
                self.targets[group] = max(self.targets[group], target)
        self.reply_gaps[worst] += 1
        return populated > 0 and advanced

    def merge(self, other):
        # Counter union takes the maximum for each owner independently.
        self.reads |= other.reads
        self.targets |= other.targets
        self.gaps.update(other.gaps)
        self.reply_gaps.update(other.reply_gaps)

    def summary(self):
        def distribution(values):
            count = values.total()
            return dict(
                samples=count,
                lagged=count - values[0],
                p99=nearest_rank(values, 99) if count else None,
                maximum=max(values, default=None),
            )

        return dict(
            shard_gap_revisions=distribution(self.gaps),
            worst_gap_revisions_per_reply=distribution(self.reply_gaps),
        )


def revision_progress(initial, by_route, rounds, *, active, isolated):
    if not active:
        return dict(evidence="no_native_history", by_route={})
    seed = {g: n for g, n in initial.get("revisions", {}).items() if n > 0}
    routes = {}
    for route, parts in by_route.items():
        total = RevisionWindow()
        windows = []
        for after in range(0, rounds, REPLACEMENT_WINDOW):
            part = parts.get(after) or RevisionWindow()
            # Compare each populated owner's peak against its own earlier
            # high-water mark. Readers can finish out of statement order.
            if not isolated:
                reads = targets = stalled = 0
                for group, floor in seed.items():
                    moved = part.reads[group] > max(floor, total.reads[group])
                    newer = part.targets[group] > max(floor, total.targets[group])
                    reads += moved
                    targets += newer
                    stalled += newer and not moved
                windows.append(
                    dict(
                        after_confirmed=after,
                        through_batch=min(after + REPLACEMENT_WINDOW, rounds),
                        reads_advanced=reads,
                        targets_advanced=targets,
                        stalled_with_new_target=stalled,
                        **part.summary(),
                    )
                )
            total.merge(part)
        routes[route] = dict(windows=windows, **total.summary())
    return dict(
        evidence="read_only" if isolated else "by_dispatch",
        populated_shards=len(seed),
        by_route=routes,
    )


def require_revision_progress(evidence, counts, shards, required):
    """A lagged reply is valid. A frozen route cannot establish live progress."""
    routes = evidence["by_route"]
    assert routes.keys() == counts.keys(), evidence
    for route, count in counts.items():
        assert routes[route]["worst_gap_revisions_per_reply"]["samples"] == count
        assert routes[route]["shard_gap_revisions"]["samples"] == count * shards
    for route in required:
        assert route in routes and routes[route]["windows"], evidence
        for window in routes[route]["windows"]:
            assert window["reads_advanced"] == evidence["populated_shards"] > 0, (
                route,
                window,
            )


def replacement_overlap(streams, deliveries, advanced_rows, receipts, origin):
    """Count validated replies delivered between two confirmed replacements."""
    confirmed = [
        origin + r["start_ns"] + r["confirmed_ns"]
        for r in receipts
        if "confirmed_ns" in r
    ]
    delivered, advanced = Counter(), Counter()
    if len(confirmed) >= 2:
        for (kind, events), stamps, changes in zip(
            streams, deliveries, advanced_rows, strict=True
        ):
            for (_, _, _, route), stamp, changed in zip(
                events, stamps, changes, strict=True
            ):
                if (
                    route is None
                    or stamp is None
                    or not confirmed[0] < stamp < confirmed[-1]
                ):
                    continue
                label = kind + "/" + route
                delivered[label] += 1
                if changed:
                    advanced[label] += 1
    return dict(delivered=dict(delivered), advanced=dict(advanced))


def revision_sample(*pairs):
    return dict(
        shard_reads=[
            dict(
                group_id=i,
                consistency=dict(read_revision=read),
                freshness=dict(target_revision=target),
            )
            for i, (read, target) in enumerate(pairs, 1)
        ]
    )


def test_revision_window_uses_dispatch_and_confirmed_receipts():
    receipts = [dict(start_ns=i, confirmed_ns=1) for i in range(400)]
    assert dispatch_window(receipts, 199) == 0
    assert dispatch_window(receipts, 200) == 200
    assert dispatch_window(receipts, 399) == 200
    del receipts[-1]["confirmed_ns"]
    assert dispatch_window(receipts, 401) == 200


def test_revision_progress_rejects_stalled_reads_despite_quiet_catchup():
    initial = dict(revisions={1: 2, 2: 10000, 3: 0}, instant=5)
    final = dict(revisions={1: 9, 2: 12000, 3: 0}, instant=30)
    assert advanced(initial, final, final, 2)
    normal, forced = "normal/materialized_temporal", "forced/scan"
    parts = {
        route: {0: RevisionWindow(), 200: RevisionWindow()}
        for route in (normal, forced)
    }
    for windows in parts.values():
        # Even the frozen snapshot passes the old seed-overlap test.
        assert windows[0].observe(
            initial, revision_sample((3, 4), (10001, 10001), (0, 0))
        )
    parts[normal][200].observe(initial, revision_sample((6, 8), (10002, 10002), (0, 0)))
    parts[forced][200].observe(initial, revision_sample((3, 8), (10002, 10002), (0, 0)))
    report = revision_progress(initial, parts, 400, active=True, isolated=False)
    second = report["by_route"][forced]["windows"][1]
    assert second["targets_advanced"] == 2
    assert second["reads_advanced"] == second["stalled_with_new_target"] == 1
    assert second["shard_gap_revisions"] == dict(samples=3, lagged=1, p99=5, maximum=5)
    with pytest.raises(AssertionError):
        require_revision_progress(report, {normal: 2, forced: 2}, 3, (normal, forced))

    # Continued progress suffices even with persistent, uneven per-owner lag.
    more = RevisionWindow()
    for _ in range(98):
        more.observe(initial, revision_sample((6, 7), (10002, 10002), (0, 0)))
    parts[forced][200].merge(more)
    report = revision_progress(initial, parts, 400, active=True, isolated=False)
    assert report["by_route"][forced]["worst_gap_revisions_per_reply"] == dict(
        samples=100, lagged=100, p99=1, maximum=5
    )
    require_revision_progress(report, {normal: 2, forced: 100}, 3, (normal, forced))
    with pytest.raises(AssertionError):
        require_revision_progress(report, {normal: 2, forced: 101}, 3, (normal, forced))


def test_revision_progress_distinguishes_unobserved_windows_and_legacy_controls():
    legacy = revision_progress({}, {}, 400, active=False, isolated=False)
    assert legacy == dict(evidence="no_native_history", by_route={})
    seed = dict(revisions={1: 2})
    first = RevisionWindow()
    first.observe(seed, revision_sample((3, 3)))
    parts = {"forced/scan": {0: first}}
    report = revision_progress(seed, parts, 400, active=True, isolated=False)
    missing = report["by_route"]["forced/scan"]["windows"][1]
    assert missing["shard_gap_revisions"]["p99"] is None
    with pytest.raises(AssertionError):
        require_revision_progress(report, {"forced/scan": 1}, 1, ("forced/scan",))
    isolated = revision_progress(seed, parts, 400, active=True, isolated=True)
    assert isolated["by_route"]["forced/scan"]["windows"] == []
    require_revision_progress(isolated, {"forced/scan": 1}, 1, ())


def test_seed_progress_requires_every_populated_range():
    initial = dict(revisions={1: 2, 2: 7, 3: 0})

    def changed(*revisions):
        return RevisionWindow().observe(
            initial, revision_sample(*((n, n) for n in revisions))
        )

    assert not changed(3, 7, 1)
    assert not changed(3, 6, 1)
    assert not changed(2, 8, 1)
    assert changed(3, 8, 0)


def test_balanced_progress_requires_changed_rows_during_confirmed_writes():
    initial = dict(revisions={1: 2, 2: 0}, instant=3)
    final = dict(revisions={1: 3, 2: 0}, instant=5)
    assert advanced(initial, final, final, 1)

    def changed(first, second):
        return RevisionWindow().observe(
            initial, revision_sample((first, first), (second, second))
        )

    assert not changed(2, 1) and changed(3, 0)
    receipts = [dict(start_ns=1, confirmed_ns=9), dict(start_ns=10, confirmed_ns=20)]
    streams = [
        ("normal", [(100, 120, 1, "materialized_temporal")]),
        ("forced", [(100, 121, 1, "scan"), (125, 135, 2, "scan")]),
    ]
    # The first arrived before the writer, the middle is still at the seed,
    # and the last arrived at drain. Quiet cuts alone pass on this sequence.
    overlap = replacement_overlap(
        streams, [[101], [118, 130]], [[True], [False, True]], receipts, 100
    )
    assert overlap == dict(delivered={"forced/scan": 1}, advanced={})
    overlap = replacement_overlap(
        streams, [[119], [118, 129]], [[True], [False, True]], receipts, 100
    )
    assert overlap["advanced"] == {"normal/materialized_temporal": 1, "forced/scan": 1}
    assert overlap["delivered"]["forced/scan"] == 2


def advanced(initial, final, exact, populated):
    before, after = initial["revisions"], final["revisions"]
    # Fresh fixture without splits. Only seeded ranges have a positive
    # row revision initially. Both write sizes replace every prefix.
    seeded = [g for g, revision in before.items() if revision > 0]
    return (
        before.keys() == after.keys()
        and after == exact["revisions"]
        and initial["instant"] < final["instant"]
        and len(seeded) == populated > 0
        and all(before[g] < after[g] for g in seeded)
    )


def test_balanced_histogram_requires_progress_and_same_final_versions():
    first = dict(revisions={1: 2, 2: 7}, instant=3)
    last = dict(revisions={1: 3, 2: 8}, instant=4)
    assert advanced(first, last, last, 2)
    assert not advanced(first, last, last, 1)
    assert not advanced(first, dict(first, instant=4), first, 2)
    assert not advanced(first, last, first, 2)
    for revisions in ({1: 3}, {1: 3, 2: 7}, {1: 3, 2: 6}, {1: 3, 3: 8}):
        bad = dict(last, revisions=revisions)
        assert not advanced(first, bad, bad, 2)
    first["revisions"][3] = last["revisions"][3] = 0
    assert advanced(first, last, last, 2)
    assert not advanced(first, last, last, 3)


def test_single_hourly_result_requires_integer_status_and_counts():
    from types import SimpleNamespace

    def result(status=200, total=1, count=1):
        return dict(
            status=status,
            hits={"total": {"value": total, "relation": "exact"}},
            aggregations={"h": {"buckets": [{"key": "a", "doc_count": count}]}},
            profile={"aggregation_execution": "materialized_temporal"},
        )

    def check(body, expected):
        response = SimpleNamespace(status_code=200, json=lambda: body)
        routes, samples = Counter(), []
        status = check_read(response, {"a": 1}, False, False, routes, sample=samples)
        assert status == expected
        if status == "ok":
            assert routes == {"materialized_temporal": 1} and samples == [result()]
        else:
            assert not routes and not samples

    check(result(), "ok")
    check({"responses": [result()]}, "ok")
    check({"responses": [result(status=503)]}, "query_503")
    for children in (None, [], [None], [result(), {"status": 503}]):
        check({"responses": children}, "query_invalid_response")
    for bad in (True, 200.0, "200", 600):
        check(result(status=bad), "query_invalid_status")
    # JSON booleans and integral floats compare equal to Python integers.
    for bad in (True, 1.0, "1", None):
        check(result(total=bad), "inexact_total")
        check(result(count=bad), "h_invalid_bucket")
    check(dict(result(), hits=None), "inexact_total")
    check(dict(result(), aggregations={}), "h_invalid_buckets")
    check(dict(result(), profile=None), "invalid_profile")


def test_control_rejects_torn_bins_and_wrong_mode():
    from types import SimpleNamespace

    buckets = [{"key": "a", "doc_count": 1}, {"key": "b", "doc_count": 1}]
    result = dict(
        status=200,
        hits={"total": {"value": 2, "relation": "exact"}},
        aggregations={"h": {"buckets": buckets}},
        profile={"aggregation_execution": "materialized_temporal"},
    )
    response = SimpleNamespace(status_code=200, json=lambda: result)
    expected = {"a": 1, "b": 1}
    capture = []
    assert check_read(response, expected, False, False, sample=capture) == "ok"
    assert capture == [result]
    assert check_read(response, expected, True, False) == "wrong_activation"
    assert check_read(response, expected, False, True) == "unexpected_exact_route"
    for label in ("scan_stale_temporal_index", "scan_temporal_index_not_ready"):
        result["profile"]["aggregation_execution"] = label
        assert check_read(response, expected, False, False) == "ok"
    for label in ("scan", "scan_missing_temporal_index", "scan_temporal_budget"):
        result["profile"]["aggregation_execution"] = label
        assert check_read(response, expected, False, False) == "unexpected_normal_route"
        assert check_read(response, expected, False, True) == "ok"
    result["profile"]["aggregation_execution"] = "materialized_temporal"
    result["profile"]["statement_read_time"] = "5"
    result["revision_token"] = "rev3_test"
    a = dict(
        group_id=1,
        consistency=dict(mode="published", read_revision=3),
        freshness=dict(caught_up=False, target_revision=4),
    )
    b = dict(a, group_id=2)
    result["shard_reads"] = [a, b]
    assert check_read(response, expected, True, False, shards=2) == "ok"
    # Quiet reads require a caught-up statement. The sentinel still
    # checks the original roster and the changed bucket distribution.
    client = SimpleNamespace(post=lambda *args, **kwargs: response)
    proof = {}
    args = (client, "/query", {}, expected, True, False)
    assert probe_read(*args, proof=proof, shards=2) == "invalid_shard_proof"
    assert not proof
    assert (
        probe_read(*args, shards=2, expected_groups={1, 3}) == "unexpected_shard_cover"
    )
    assert (
        probe_read(client, "/query", {}, {"a": 2}, True, False, shards=2)
        == "h_mixed_bins"
    )
    result["profile"]["aggregation_execution"] = "scan"
    assert check_read(response, expected, True, True, shards=2) == "ok"
    for label in ("scan_stale_temporal_index", "scan_temporal_index_not_ready"):
        result["profile"]["aggregation_execution"] = label
        assert check_read(response, expected, True, False, shards=2) == "ok"
        assert (
            check_read(response, expected, True, True, shards=2)
            == "unexpected_exact_route"
        )
    for label in ("scan", "scan_missing_temporal_index", "scan_temporal_budget", None):
        result["profile"]["aggregation_execution"] = label
        assert (
            check_read(response, expected, True, False, shards=2)
            == "unexpected_normal_route"
        )
    result["profile"]["aggregation_execution"] = "materialized_temporal"
    assert (
        check_read(response, expected, True, False, shards=2, proof={})
        == "invalid_shard_proof"
    )
    assert (
        check_read(response, expected, True, False, shards=2, mode="at_least")
        == "invalid_shard_proof"
    )
    assert (
        check_read(response, expected, True, False, shards=2, expected_groups={1, 3})
        == "unexpected_shard_cover"
    )
    for bad_id in (None, 0, -1, 2**64, "2", True, []):
        result["shard_reads"] = [a, dict(b, group_id=bad_id)]
        assert (
            check_read(response, expected, True, False, shards=2)
            == "missing_shard_proof"
        )
    result["shard_reads"] = [a, a]
    assert (
        check_read(response, expected, True, False, shards=2) == "missing_shard_proof"
    )
    result["shard_reads"] = [a, b]
    a["freshness"]["caught_up"] = True
    assert (
        check_read(response, expected, True, False, shards=2) == "invalid_shard_proof"
    )
    result["profile"]["statement_read_time"] = str(2**128 - 1)
    assert (
        check_read(response, expected, True, False, shards=2)
        == "missing_logical_read_time"
    )
    del result["profile"]["statement_read_time"]
    buckets[1]["key"] = "c"
    assert check_read(response, expected, False, False) == "h_mixed_bins"
    response.status_code = 503
    assert check_read(response, expected, False, False) == "http_503"


class ResourceSampler:
    """One in-flight sample. Filesystem walks must not pace foreground writes."""

    def __init__(self, pool, collect):
        self.pool = pool
        self.collect = collect
        self.pending = None
        self.skipped = []
        self.synchronous_ns = 0

    def offer(self, batch):
        if self.pending is not None and not self.pending.done():
            self.skipped.append(batch)
            return
        self.join()
        self.pending = self.pool.submit(self.collect, batch)

    def join(self):
        if self.pending is not None:
            self.pending.result()
            self.pending = None

    def start_drain(self, server, snapshots, stopped_ns, shards):
        # Preserve the order of the two metrics probes without making
        # the CPU sample wait for either. The main thread still joins.
        pending = self.pending

        def monitor():
            if pending is not None:
                pending.result()
            baseline = next(
                s for s in reversed(snapshots) if s["finished_ns"] <= stopped_ns
            )
            return observe_drain(
                server, baseline, stopped_ns, followup=60, shards=shards
            )

        return self.pool.submit(monitor)

    def pause_boundary(self, batch, after_pause=False):
        # Intentional pauses need an ordered before/after pair. Their
        # sampling overhead stays separate from the configured sleep.
        start = time.monotonic_ns()
        self.join()
        self.collect(batch, after_pause=after_pause)
        self.synchronous_ns += time.monotonic_ns() - start


def test_drain_and_debt_reserve_health_without_operation_tracing(monkeypatch):
    from conftest import _stateful_health_enabled

    for key in (
        "ANTFLY_HOURLY_MEMORY_TRACE",
        "ANTFLY_HOURLY_DIAGNOSTICS",
        "ANTFLY_LOG_FLIGHT_RECORDER",
        "ANTFLY_COMPARISON_DEBT",
        "ANTFLY_COMPARISON_DRAIN",
    ):
        monkeypatch.delenv(key, raising=False)
    assert not _stateful_health_enabled()
    for key in ("ANTFLY_COMPARISON_DEBT", "ANTFLY_COMPARISON_DRAIN"):
        monkeypatch.setenv(key, "1")
        assert _stateful_health_enabled()
        monkeypatch.setenv(key, "0")
        assert not _stateful_health_enabled()


def test_drain_waits_for_sampler_without_moving_stop_time(monkeypatch):
    from types import SimpleNamespace

    snapshots = [{"finished_ns": 1}]
    sampler = ResourceSampler(SimpleNamespace(submit=lambda fn: fn), None)

    def finish():
        snapshots.extend([{"finished_ns": 10}, {"finished_ns": 11}])

    def observe(server, baseline, stopped_ns, *, followup, shards):
        return baseline["finished_ns"], stopped_ns, followup, shards

    monkeypatch.setitem(globals(), "observe_drain", observe)
    sampler.pending = SimpleNamespace(result=finish)
    monitor = sampler.start_drain(None, snapshots, 10, 16)
    assert len(snapshots) == 1
    assert monitor() == (10, 10, 60, 16)


def test_control_interval_does_not_change_raft_tick(monkeypatch, tmp_path):
    from conftest import _data_command

    def launch_args():
        return _data_command(
            "antfly",
            host="127.0.0.1",
            port=1,
            raft_port=2,
            metadata_admin_base_uri="http://127.0.0.1:3",
            root=tmp_path,
        )

    key = "ANTFLY_E2E_DATA_CONTROL_TICK_MS"
    monkeypatch.delenv(key, raising=False)
    default = launch_args()
    assert default[default.index("--control-tick-ms") + 1] == "5"
    monkeypatch.setenv(key, "100")
    changed = launch_args()
    assert changed[changed.index("--raft-tick-ms") + 1] == "5"
    default[default.index("--control-tick-ms") + 1] = "100"
    assert default == changed
    for bad in ("0", "-1", "60001", "oops"):
        monkeypatch.setenv(key, bad)
        with pytest.raises(ValueError):
            launch_args()


def test_resource_sampler_does_not_gate_writer_or_build_a_queue():
    entered, release = Event(), Event()
    seen = []

    def collect(batch, after_pause=False):
        seen.append((batch, after_pause))
        if batch == 10:
            entered.set()
            assert release.wait(5)
        elif batch == 40:
            raise ValueError("resource probe failed")

    with ThreadPoolExecutor(1) as pool:
        sampler = ResourceSampler(pool, collect)
        try:
            sampler.offer(10)
            assert entered.wait(5)
            sampler.offer(20)
            assert sampler.skipped == [20]
        finally:
            release.set()
        sampler.pause_boundary(30)
        sampler.pause_boundary(30, after_pause=True)
        assert seen == [(10, False), (30, False), (30, True)]
        sampler.offer(40)
        with pytest.raises(ValueError, match="resource probe failed"):
            sampler.join()


def between_receipts_ns(receipts):
    return [
        current["start_ns"] - prev["start_ns"] - prev["confirmed_ns"]
        for prev, current in zip(receipts, receipts[1:])
        if "confirmed_ns" in prev and "start_ns" in current and "start_ns" in prev
    ]


def sampled_progress(receipts, deliveries, *, draining):
    count = len(receipts)
    pending = count > 0 and "confirmed_ns" not in receipts[count - 1]
    comparison_progress(
        "reader_drain" if draining else "workload",
        acknowledged_batches=count,
        confirmed_batches=count - int(pending),
        completed_by_reader=[len(values) for values in deliveries],
    )
    return count


def startup_timings(start, response, resolved, visible, activated):
    # The 202 path observes committed CREATE before the common GET loop.
    # Account for that work even if the first GET already sees a ready table.
    return dict(
        create_response=response - start,
        create_resolution=resolved - response,
        visibility_after_resolution=visible - resolved,
        empty_query=activated - visible,
        create_to_visible=visible - start,
        create_to_activation=activated - start,
    )


def test_comparison_progress_separates_acknowledgment_from_confirmation(
    tmp_path, monkeypatch
):
    path = tmp_path / "progress.json"
    monkeypatch.setenv("ANTFLY_COMPARISON_PROGRESS", str(path))
    receipts = [dict(confirmed_ns=3), dict(ack_ns=1)]
    readers = [[100, 200], [None]]
    assert sampled_progress(receipts, readers, draining=False) == 2
    sample = json.loads(path.read_text())
    assert sample["phase"] == "workload"
    assert sample["confirmed_batches"] == 1 and sample["acknowledged_batches"] == 2
    assert sample["completed_by_reader"] == [2, 1]
    receipts[-1]["confirmed_ns"] = 50
    sampled_progress(receipts, readers, draining=True)
    drained = json.loads(path.read_text())
    assert drained["phase"] == "reader_drain" and drained["confirmed_batches"] == 2


def test_comparison_startup_includes_create_observation_and_first_populated_read(
    monkeypatch,
):
    clocks = startup_timings(100, 110, 280, 282, 290)
    assert clocks == dict(
        create_response=10,
        create_resolution=170,
        visibility_after_resolution=2,
        empty_query=8,
        create_to_visible=182,
        create_to_activation=190,
    )
    calls = []

    def read(*args, **kwargs):
        calls.append(args)
        return "ok", 315, 320

    monkeypatch.setattr(time, "monotonic_ns", lambda: 300)
    monkeypatch.setitem(probe_read.__globals__, "timed_read", read)
    timing = {}
    assert probe_read(None, "/query", {}, timing=timing) == "ok"
    assert len(calls) == 1
    assert timing == dict(status="ok", delivery_ns=15, client_ns=20)
    assert read_clocks_ns(300, None, 320) == dict(client_ns=20, delivery_ns=None)


@pytest.mark.skipif(
    not os.getenv("ANTFLY_COMPARISON_ARM"), reason="dedicated local comparison"
)
def test_hourly_comparison(stateful_api):
    api = stateful_api
    arm = os.environ["ANTFLY_COMPARISON_ARM"]
    assert arm in ("upstream", "v03", "off", "fresh")
    assert not os.getenv("ANTFLY_STATEFUL_URL")
    assert os.environ["ANTFLY_E2E_STATEFUL_RAFT"] == "1"
    assert os.environ["ANTFLY_E2E_DISABLE_PROCESS_REUSE"] == "1"
    table_name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert table_name == "hourly_activation"
    rows, shards, rounds = comparison_runner()["SIZES"][
        os.environ["ANTFLY_COMPARISON_SIZE"]
    ]
    layout = os.getenv("ANTFLY_COMPARISON_LAYOUT", "skewed")
    unique = os.getenv("ANTFLY_COMPARISON_UNIQUE_DOCUMENTS", "0")
    assert unique in ("0", "1")
    unique_documents = unique == "1"
    hours, prefixes = comparison_fields(layout)
    seed_rows_by_range = [0] * shards
    expected = Counter({h: rows // 24 for h in hours})
    active = arm == "fresh"
    api.s.headers["Connection"] = "keep-alive"
    require_disk_headroom(api._server.root)
    assert api.uses_stateful_raft
    enrollment_ns = api._server.root_enrollment_ns
    assert enrollment_ns is not None
    config, _ = hourly_config(shards, "distributed")
    table = f"/tables/{table_name}"
    comparison_progress("activation")
    create_start = time.monotonic_ns()
    create_response = api._request("POST", table, config)
    received = time.monotonic_ns()
    finish_create_table(api, table_name, create_response)
    resolved = time.monotonic_ns()
    # All arms must see the new catalog entry before the first query.
    # Never repeat creation, a failed query, or an ambiguous mutation.
    started = time.monotonic()
    missing = 0
    while True:
        observed = api._request("GET", table)
        if observed.status_code != 404:
            info = api._check(observed)
            assert (info.get("name") or info.get("table_name")) == table_name
            if arm == "fresh":
                assert info.get("statement_ready") is True, info
            break
        missing += 1
        assert time.monotonic() - started < 30, "new table not visible"
        time.sleep(0.1)
    visible = time.monotonic_ns()
    ready_ms = round((visible - resolved) / 1e6)
    url = api.url + table + "/query"
    startup_failure = None
    initial_groups = None
    response = api.s.post(
        url, json=hourly_query(hours, "h", 0, False, False), timeout=10
    )
    # A legacy server may lack an empty-shard query path. Record it as a
    # setup failure, independently of the measured populated-shard queries.
    if not active and response.status_code == 404:
        startup_failure = "empty_query_404"
        print(startup_failure, flush=True)
    else:
        state, initial_groups = activation_observation(response, shards)
        assert state == ("active" if active else "legacy"), (state, response.text[:512])
    activated = time.monotonic_ns()
    startup = startup_timings(create_start, received, resolved, visible, activated)
    startup["enrollment"] = enrollment_ns
    if startup_failure:
        startup["create_to_activation"] = None
    # Preserve the historical post-resolution fields for older readers.
    activation_ms = round((activated - resolved) / 1e6)
    print(f"startup_ns={startup} absent_observations={missing}", flush=True)

    sync = os.getenv("ANTFLY_COMPARISON_SYNC", "full_index")
    submit = comparison_submitter(api, table_name, rounds=rounds, sync=sync)
    seed_keys = None

    def write(ids, shift, on_ack=None):
        nonlocal seed_keys
        docs = comparison_documents(
            hours, prefixes, ids, shift, unique_documents=unique_documents
        )
        submit(docs, shift, on_ack)
        if shift == 0:
            seed_keys = docs.keys()

    seed_receipts = []
    for start in range(0, rows, 5000):
        comparison_progress("seed", confirmed_rows=start)
        failure = measured_write(
            write, range(start, min(start + 5000, rows)), 0, seed_receipts
        )
        if failure:
            Path(os.environ["ANTFLY_COMPARISON_REPORT"]).write_text(
                json.dumps(
                    dict(
                        arm=arm,
                        rows=rows,
                        shards=shards,
                        layout=layout,
                        unique_documents=unique_documents,
                        create_http=create_response.status_code,
                        startup_ns=startup,
                        seed_rows_by_range=seed_rows_by_range,
                        seed_receipts=seed_receipts,
                        stopped=dict(failure, seed_offset=start),
                        admission=admission_evidence(api._server.data_log_path),
                        batches=0,
                        requested=rounds,
                    ),
                    indent=2,
                )
            )
            pytest.fail(f"seed failed {failure}")
        # Count confirmed keys outside the receipt's latency interval.
        assert seed_keys is not None
        count_seed_ranges(seed_rows_by_range, seed_keys)
        seed_keys = None

    print(
        f"layout={layout} seed_rows_by_range={seed_rows_by_range} "
        f"unique_documents={unique_documents}",
        flush=True,
    )
    assert sum(seed_rows_by_range) == rows
    if layout == "balanced":
        assert seed_rows_by_range == [rows // shards] * shards

    workload = os.getenv("ANTFLY_COMPARISON_WORKLOAD", "concurrent")
    assert workload in ("serial", "isolated", "concurrent")
    isolated = workload != "concurrent"
    serial = workload == "serial"
    assert not serial or os.environ["ANTFLY_COMPARISON_SIZE"] != "release"
    period = int(os.getenv("ANTFLY_READER_PERIOD_MS", "0")) * 1000000
    clock = []
    reader_mode = os.getenv("ANTFLY_COMPARISON_READERS", "mixed")
    assert reader_mode in ("mixed", "normal", "none")
    check_drain = os.getenv("ANTFLY_COMPARISON_DRAIN") == "1"
    diagnostic = check_drain or os.getenv("ANTFLY_COMPARISON_DEBT") == "1"
    pause_ms = int(os.getenv("ANTFLY_COMPARISON_PAUSE_MS", "0"))
    pause_every = int(os.getenv("ANTFLY_COMPARISON_PAUSE_EVERY", "200"))
    assert pause_every > 0 and pause_ms >= 0
    assert not isolated or (reader_mode == "mixed" and not pause_ms and not period)
    reader_count = 0 if reader_mode == "none" else 4
    workers = 1 if serial else reader_count
    cpu_start = None

    def start_workload():
        nonlocal cpu_start
        # All clients are ready. Take the baseline before releasing them.
        cpu_start = fixture_cpu(api._server)
        clock.append(time.monotonic_ns())

    ready = Barrier(workers + 1, timeout=60, action=start_workload)
    reader_window = ReaderWindow()
    stop = reader_window.stop
    queries = [hourly_query(hours, "h", 0, True, exact) for exact in (False, True)]

    # Balanced replacements leave bucket totals unchanged. Measure a quiet
    # cut on either side of the timed workload, including the forced scan.
    cuts = [{}, {}, {}]

    def quiet(index, exact=False, *, timing=None):
        return probe_read(
            api.s,
            url,
            queries[exact],
            expected,
            active,
            exact,
            timing=timing,
            proof=cuts[index],
            shards=shards,
            expected_groups=initial_groups,
        )

    # The fixture never splits. Even the first populated read must
    # match the roster established by the empty-table observation.
    comparison_progress("first_populated_read")
    cold_reads = dict(first_populated={}, first_by_reader=[])
    initial = quiet(0, timing=cold_reads["first_populated"])
    cold_reads["first_populated"]["route"] = cuts[0].get("route", "failed")

    failed_windows = [[] for _ in range(4)]
    deliveries = [[] for _ in range(reader_count)]
    statement_ids = [[] for _ in range(reader_count)]
    advanced_rows = [bytearray() for _ in range(reader_count)]
    revision_samples = [defaultdict(RevisionWindow) for _ in range(reader_count)]
    data_path = api._server.data_log_path

    def reader(index):
        exact = index == 3 and reader_mode == "mixed"
        times, outcomes, routes = defaultdict(Counter), Counter(), Counter()
        completions = []
        admissions = []
        alignment = []
        phases = defaultdict(NativePhases)
        with requests.Session() as client:
            client.auth = api.s.auth
            client.headers.update(api.s.headers)
            client.cookies.update(api.s.cookies)
            # Only the first wave meets the writer. Queued serial streams
            # then reuse the same start time and keep per-route counters.
            if index < workers:
                ready.wait()
            slot = 0
            while not stop.is_set() and (not isolated or outcomes.total() < rounds):
                if period and not reader_window.wait_for_slot(
                    timers[index], clock[0] + slot * period
                ):
                    break
                route = Counter()
                sample = []
                offset = data_path.stat().st_size
                attempt = reader_window.start(clock[0], period)
                if attempt is None:
                    break
                started, slot = attempt
                status, delivered, finished = timed_read(
                    client,
                    url,
                    queries[exact],
                    expected,
                    active,
                    exact,
                    route,
                    shards=shards,
                    expected_groups=initial_groups,
                    sample=sample,
                )
                elapsed_ns = finished - started
                deliveries[index].append(delivered)
                statement_ids[index].append(
                    execution_statement_id(sample[0]) if status == "ok" else None
                )
                key = next(iter(route)) if status == "ok" else "failed"
                # Reuse the validated proof after stopping the client clock.
                changed = False
                if active and status == "ok":
                    after = dispatch_window(receipts, started - clock[0])
                    window = revision_samples[index][key, after]
                    changed = window.observe(cuts[0], sample[0])
                advanced_rows[index].append(changed)
                if status != "ok" and len(failed_windows[index]) < 4:
                    failed_windows[index].append(
                        (started, finished, status, offset, data_path.stat().st_size)
                    )
                routes.update(route)
                completions.append(
                    (started, finished, slot, key if status == "ok" else None)
                )
                admission_ns = None
                waits = {}
                if status == "ok":
                    admission_ns = phases[key].observe(
                        sample[0],
                        elapsed_ns,
                        shards,
                        forced=exact,
                        delivery_ns=delivered - started,
                        wait_clocks=waits,
                    )
                admissions.append(admission_ns)
                alignment.append(waits)
                times[key][duration_bin_us(elapsed_ns)] += 1
                outcomes[status] += 1
        reader_window.record_reader(completions)
        return times, outcomes, routes, completions, phases, admissions, alignment

    host_activity = HostActivity(api._server)
    sampler_ns = []

    snapshots = []
    slow_windows = []
    control_windows = []
    pauses = []

    def sample(batch, after_pause=False):
        begin = time.monotonic_ns()
        available.append(require_disk_headroom(api._server.root))
        usage = hourly_resources(api._server, batch)
        if diagnostic:
            snapshots.append(
                {
                    "batch": batch,
                    "time_ns": begin,
                    "after_pause": after_pause,
                    **usage,
                    **debt_sample(api._server),
                    **metadata_read_sample(api._server),
                    "finished_ns": time.monotonic_ns(),
                }
            )
        loads.append(os.getloadavg()[0])
        rss.append(usage["metadata_rss"] + usage["data_rss"])
        disk.append(usage["metadata_disk"] + usage["data_disk"])
        sampler_ns.append(time.monotonic_ns() - begin)

    loads, rss, disk, available = [], [], [], []
    sample(0)
    batches = Counter()
    receipts = []

    trace = bool(os.getenv("ANTFLY_STATEMENT_PHASES"))
    retirement = active and os.getenv("ANTFLY_HOURLY_RETIREMENT") == "1"
    retired_after_seed = retired_after_workload = None
    if retirement:
        retired_after_seed = require_retirement(api, len(seed_receipts))
    stopped = None
    # Reader-only controls finish before the first write. Capture their
    # slow records too, even with verbose statement tracing disabled.
    read_start = data_path.stat().st_size
    # The drain clock starts with the last write. Reserve a sampler
    # alongside the readers so their shutdown cannot extend the deadline.
    drain = None
    # In isolated mode all reader slots become available before the
    # first write. Adding a sampler slot there would run serial readers
    # concurrently and could start a queued reader before the barrier.
    slots = workers if isolated else workers + 1 + int(check_drain)

    with (
        reader_window.timers(reader_count if period else 0) as timers,
        host_activity.monitoring(
            lambda: sampled_progress(receipts, deliveries, draining=stop.is_set())
        ),
        ThreadPoolExecutor(slots) as pool,
    ):
        sampler = ResourceSampler(pool, sample)
        futures = [pool.submit(reader, i) for i in range(reader_count)]
        try:
            ready.wait()
            if isolated:
                for future in futures:
                    future.result()
                read_end_ns = reader_window.workload_end_ns()
                cpu_split = fixture_cpu(api._server)
            phase_start = data_path.stat().st_size
            writer_start = time.monotonic_ns()
            for i in range(rounds):
                if pause_ms and i and i % pause_every == 0:
                    if diagnostic:
                        sampler.pause_boundary(i)
                    before = time.monotonic_ns()
                    time.sleep(pause_ms / 1000)
                    pauses.append(
                        {"after_batch": i, "elapsed_ns": time.monotonic_ns() - before}
                    )
                    if diagnostic:
                        sampler.pause_boundary(i, after_pause=True)
                event_start = data_path.stat().st_size if diagnostic else 0
                count = 120 if i % 2 else 24
                stopped = measured_write(
                    write,
                    range(count),
                    i + 1,
                    receipts,
                    origin=clock[0],
                    finish=reader_window.close if i + 1 == rounds else None,
                )
                if diagnostic and (stopped or receipts[-1]["confirmed_ns"] > 250000000):
                    slow_windows.append((i + 1, event_start, data_path.stat().st_size))
                elif diagnostic:
                    control_windows.append(
                        (i + 1, event_start, data_path.stat().st_size)
                    )
                if stopped:
                    break
                batches[duration_bin_us(receipts[-1]["confirmed_ns"])] += 1
                will_pause = diagnostic and pause_ms and (i + 1) % pause_every == 0
                if (i + 1) % 10 == 0 and i + 1 < rounds and not will_pause:
                    sampler.offer(i + 1)
        finally:
            # Reuse the final confirmation time. Close here on early failure.
            clock.append(reader_window.close())
        if check_drain and not stopped:
            drain = sampler.start_drain(api._server, snapshots, clock[1], shards)
        cpu_end = finish_fixture_cpu(api._server, futures, sampler)
        end = reader_window.workload_end_ns()
        read_end = data_path.stat().st_size
        if retirement and not stopped:
            retired_after_workload = require_retirement(
                api, len(seed_receipts) + rounds
            )
        if trace:
            phase_end = api._server.data_log_path.stat().st_size
        # Preserve end-of-workload resources before waiting for drain.
        # The sampler owns its own baseline from inside the writer loop.
        sample(batches.total())
        # Finish sampling before issuing either quiet queries or the
        # sentinel mutation. Neither is part of the measured workload.
        if drain is not None:
            drain = drain.result()
    comparison_progress("validation", confirmed_batches=batches.total())
    cpu = (
        {
            "reads": cpu_interval(
                cpu_start, cpu_split, workload=(clock[0], read_end_ns)
            ),
            "writes": cpu_interval(
                cpu_split, cpu_end, workload=(writer_start, clock[1])
            ),
        }
        if isolated
        else {"concurrent": cpu_interval(cpu_start, cpu_end, workload=(clock[0], end))}
    )
    seconds = ((read_end_ns if isolated else end) - clock[0]) / 1e9
    latency = defaultdict(Counter)
    outcomes = Counter()
    streams = []
    reader_events = []
    route_counts = []
    window = Counter()
    verified = Counter()
    native = NativePhases()
    by_route = defaultdict(NativePhases)
    revision_routes = defaultdict(lambda: defaultdict(RevisionWindow))
    admission_samples = dict(normal=Counter(), forced=Counter())
    # Preserve anonymous raw clocks after the timed work. A failed POST and
    # a missing server profile retain their positions beside client latency.
    read_samples_ns = defaultdict(
        lambda: dict(
            reader=[], start=[], client=[], admission=[], delivery=[], advanced=[]
        )
    )
    logged_queries = LoggedQueries()
    for i, future in enumerate(futures):
        times, counts, routes, completions, phases, admissions, alignment = (
            future.result()
        )
        kind = "forced" if i == 3 and reader_mode == "mixed" else "normal"
        admission_samples[kind].update(ns for ns in admissions if ns is not None)
        stream = reader_stream(
            completions, clock[0], read_end_ns if isolated else clock[1], period
        )
        # A fresh session's first forced scan is already part of the pooled
        # population. Do not warm that path with a second, untimed query.
        if completions:
            first, finished, _, route = completions[0]
            delivered = deliveries[i][0]
            cold_reads["first_by_reader"].append(
                dict(
                    reader=i,
                    kind=kind,
                    route=route or "failed",
                    admission_ns=admissions[0],
                    **read_clocks_ns(first, delivered, finished),
                )
            )
        assert stream["started_after_window"] == 0, stream
        streams.append(dict(reader=i, kind=kind, **stream))
        reader_events.append((kind, completions))
        for (key, after), part in revision_samples[i].items():
            revision_routes[kind + "/" + key][after].merge(part)
        for key, measurements in phases.items():
            by_route[kind + "/" + key].merge(measurements)
            native.merge(measurements)
        for event, observed, delivered, statement, changed, waits in zip(
            completions,
            admissions,
            deliveries[i],
            statement_ids[i],
            advanced_rows[i],
            alignment,
            strict=True,
        ):
            started, finished, slot, key = event
            bucket = kind + "/" + (key or "failed")
            samples = read_samples_ns[bucket]
            # A normal reader may switch routes between slots. Preserve its
            # fixture index and the result of checking every populated shard.
            samples["reader"].append(i)
            samples["advanced"].append(bool(changed) if active and key else None)
            samples["start"].append(started - clock[0])
            samples["client"].append(finished - started)
            if period:
                samples.setdefault("dispatch_delay", []).append(
                    started - (clock[0] + (slot - 1) * period)
                )
            samples["admission"].append(observed)
            for name in ALIGNMENT_CLOCKS:
                samples.setdefault(f"alignment_{name}", []).append(waits.get(name))
            samples["delivery"].append(
                None if delivered is None else delivered - started
            )
            logged_queries.client(
                bucket, statement, finished - started, samples["delivery"][-1], observed
            )
            if finished < writer_start:
                window["before"] += 1
            elif finished >= clock[1]:
                window["drained"] += 1
            else:
                window["completed"] += 1
                if key is not None:
                    verified[kind + "/" + key] += 1
                    window["correct"] += 1
        statement_ids[i].clear()
        route_counts.append(routes)
        for route, bins in times.items():
            latency[kind + "/" + route].update(bins)
            if isolated and route != "failed":
                verified[kind + "/" + route] += bins.total()
        outcomes.update(counts)
    overlap = replacement_overlap(
        reader_events, deliveries, advanced_rows, receipts, clock[0]
    )
    final = [] if stopped else [quiet(1), quiet(2, True)]
    sentinel = []
    sentinel_receipts = []
    if not stopped and final == ["ok", "ok"]:
        comparison_progress("sentinel", confirmed_batches=batches.total())
        failure = measured_write(write, [0], rounds + 1, sentinel_receipts)
        if failure:
            sentinel.append(failure)
        else:
            changed = sentinel_counts(expected, hours, rounds)
            for exact, query in enumerate(queries):
                sentinel.append(
                    probe_read(
                        api.s,
                        url,
                        query,
                        changed,
                        active,
                        bool(exact),
                        shards=shards,
                        expected_groups=initial_groups,
                    )
                )
    comparison_progress("report", confirmed_batches=batches.total())
    clients = client_latencies(latency)
    recovery_windows(receipts, pauses)
    pause_ns = sum(item["elapsed_ns"] for item in pauses)
    worker_io = Counter()
    projection_samples = Counter()
    logged_execution = LoggedExecution()
    report = dict(
        active_batches_s=batches.total()
        * 1e9
        / max(1, clock[1] - writer_start - pause_ns),
        pause_seconds=pause_ns / 1e9,
        replacement_sync=sync,
        layout=layout,
        unique_documents=unique_documents,
        seed_rows_by_range=seed_rows_by_range,
        reader_mode=reader_mode,
        pauses=pauses,
        debt=snapshots,
        maintenance=maintenance_windows(receipts, snapshots, clock[0]),
        chronological=chronological_writes(receipts),
        slow_write_windows=[
            {
                "batch": batch,
                "overlap": workload_slow_operations(
                    data_path, start, finish, pair_commit=True
                ),
            }
            for batch, start, finish in slow_windows
        ],
        batch_latency=write_distribution(receipts),
        fixture_cpu=cpu,
        latency_bins="lower edges in microseconds, four significant digits",
        read_samples_ns=dict(read_samples_ns),
        native_phases=native.report(),
        native_phases_by_route={k: v.report() for k, v in by_route.items()},
        admission_by_intent=admission_by_intent(admission_samples, streams),
        reader_clocks=reader_clocks(
            reader_events, deliveries, origin=clock[0], period=period
        ),
        pacing_by_intent=pacing_by_intent(
            streams, reader_events, origin=clock[0], period=period
        ),
        replacement_overlap=overlap,
        revision_progress=revision_progress(
            cuts[0], revision_routes, rounds, active=active, isolated=isolated
        ),
        reader_period_ns=period,
        reader_timer=type(timers[0]).__name__ if timers else None,
        python_version=platform.python_version(),
        data_control_tick_ms=data_control_tick_ms(),
        reader_streams=streams,
        scheduled=sum(s["scheduled"] for s in streams) if period else None,
        # Preserve the historical total, which includes shutdown completions.
        completed=outcomes.total(),
        missed=sum(s["missed"] for s in streams) if period else None,
        workload=workload,
        size=os.environ["ANTFLY_COMPARISON_SIZE"],
        confirmed_batches_s=batches.total() * 1e9 / max(1, clock[1] - writer_start),
        writer_start_ns=writer_start - clock[0],
        writer_seconds=(clock[1] - writer_start) / 1e9,
        reader_drain_seconds=None if isolated else (end - clock[1]) / 1e9,
        writer_window=(
            None
            if isolated
            else dict(
                before=window["before"],
                completed=window["completed"],
                materialized=verified["normal/materialized_temporal"],
                correct=window["correct"],
                drained=window["drained"],
                correct_reads_s=window["correct"]
                * 1e9
                / max(1, clock[1] - writer_start),
            )
        ),
        resource_sampling="endpoints, pauses and async every tenth write",
        skipped_resource_samples=sampler.skipped,
        writer_sampler_seconds=sampler.synchronous_ns / 1e9,
        resource_sampler_seconds=sum(sampler_ns[1:-1]) / 1e9,
        between_receipts_seconds=sum(between_receipts_ns(receipts)) / 1e9,
        largest_receipt_gap_seconds=max(between_receipts_ns(receipts), default=0) / 1e9,
        sentinel=sentinel,
        sentinel_receipts=sentinel_receipts,
        correct_reads_s_by_route=route_rates(
            verified, read_end_ns - clock[0] if isolated else clock[1] - writer_start
        ),
        latency_by_client=clients,
        latency_by_start=started_latencies(
            reader_events, clock[0], read_end_ns if isolated else clock[1]
        ),
        latency_by_route={
            key: dict(
                count=bins.total(),
                mean_ms=sum(us * count for us, count in bins.items())
                / bins.total()
                / 1_000,
                **latency_quantiles(bins),
                max_ms=max(bins) / 1_000,
            )
            for key, bins in latency.items()
        },
        ack_p99_ms=(
            percentile_99_ms(Counter(duration_bin_us(r["ack_ns"]) for r in receipts))
            / 1_000
            if receipts
            else None
        ),
        arm=arm,
        rows=rows,
        shards=shards,
        batches=sum(batches.values()),
        receipts=receipts,
        seed_receipts=seed_receipts,
        retired_after_seed=retired_after_seed,
        retired_after_workload=retired_after_workload,
        requested=rounds,
        startup_failure=startup_failure,
        create_http=create_response.status_code,
        startup_ns=startup,
        cold_reads=cold_reads,
        visibility_ms=ready_ms,
        activation_ms=activation_ms,
        catalog_misses=missing,
        stopped=stopped,
        admission=admission_evidence(api._server.data_log_path),
        measured_slow_operations=workload_slow_operations(
            data_path,
            read_start,
            read_end,
            worker_io=worker_io,
            projection_samples=projection_samples,
            execution_observer=logged_execution.observe,
            query_observer=logged_queries.observe,
        ),
        logged_execution=logged_execution.report(),
        logged_queries=logged_queries.report(),
        logged_worker_io=worker_io,
        logged_scan_projections=projection_samples,
        outcomes=outcomes,
        routes=route_counts,
        failed_windows=[
            dict(
                reader=index,
                status=status,
                start_ms=(started - clock[0]) // 1000000,
                elapsed_ms=(finished - started + 999999) // 1000000,
                overlap=overlapping_waits(data_path, offset, end_offset),
                confirmed_writes=overlapping_writes(
                    receipts, started - clock[0], finished - clock[0]
                ),
            )
            for index, windows in enumerate(failed_windows)
            for started, finished, status, offset, end_offset in windows
        ],
        initial=initial,
        cuts=cuts,
        final=final,
        seconds=seconds,
        reads_s=sum(outcomes.values()) / seconds,
        correct_reads_s=outcomes["ok"] / seconds,
        write_p99_ms=percentile_99_ms(batches) / 1_000 if batches else None,
        normal_p99_ms=clients["attempts"]["normal"]["p99_ms"],
        scan_p99_ms=clients["attempts"]["forced"]["p99_ms"],
        load1=loads,
        host_samples=host_activity.samples,
        host_probe_failures=host_activity.failures,
        host_longest_gap_seconds=host_activity.longest_gap,
        competing_zig_by_batch=host_activity.compilers,
        competing_antfly_by_batch=host_activity.competitors,
        peak_rss_kib=max(rss),
        peak_disk_kib=max(disk),
        min_free_bytes=min(available),
    )
    if trace:
        report["read_phases"] = read_profiles(
            data_path, read_start, read_end, int(seconds * 1000) + 1
        )
        bins = write_phase_bins(
            measured_log_lines(data_path, phase_start, phase_end),
            trace_duration_ms=int(report["writer_seconds"] * 1000) + 1,
        )
        report["write_phases"] = {
            phase: dict(
                samples=values.total(),
                mean_ms=sum(ms * count for ms, count in values.items())
                / values.total(),
                p99_ms=percentile_99_ms(values),
                max_ms=max(values),
            )
            for phase, values in bins.items()
        }
    report["slow_commits"] = slow_commit_breakdown(report["slow_write_windows"])
    report["delivery"] = delivery_breakdown(report["slow_write_windows"])
    # Parse after the clock stops. Controls below the server's slow log
    # threshold are missing observations and must never count as zero.
    controls = [
        dict(
            batch=batch,
            overlap=workload_slow_operations(
                data_path, start, finish, pair_commit=True
            ),
        )
        for batch, start, finish in control_windows
    ]
    report["control_commits"] = slow_commit_breakdown(controls)
    report["control_delivery"] = delivery_breakdown(controls)
    # Keep the sanitized commit timings of controls too. A slow-only sample
    # cannot explain drift at the median. The pairing check strips request
    # identities and ignores uncorrelated log entries before this point.
    if diagnostic:
        report["control_write_windows"] = [
            dict(batch=window["batch"], overlap={"transaction_commit": commit})
            for window in controls
            if (commit := window["overlap"].get("transaction_commit", {})).get(
                "matched_write"
            )
            is True
        ]
    if trace and diagnostic:
        # Preserve control observations too. Join to the public receipt by
        # fixture batch number and discard private trace identifiers.
        report["retirement_observations"] = retirement_observations(
            report["slow_write_windows"], controls
        )
    replay = comparison_runner()
    report["p99_observations"] = replay["p99_observations"](report)
    report["delivery_p99_by_route"] = replay["delivery_p99_by_route"](report)
    if drain is not None:
        report["drain"] = drain
    with record_workload(
        report,
        Path(os.environ["ANTFLY_COMPARISON_REPORT"]),
        convergence_only=os.getenv("ANTFLY_COMPARISON_CONVERGENCE_ONLY") == "1",
    ):
        assert startup_failure is None and stopped is None and all(route_counts), report
        require_read_probes(report)
        assert not reader_count or any(
            r["materialized_temporal"] for r in route_counts[:3]
        ), report
        assert set(outcomes) == ({"ok"} if reader_count else set()), report
        if (
            arm == "fresh"
            and diagnostic
            and os.getenv("ANTFLY_SLOW_OPERATION_MS") == "0"
        ):
            # A linked ReleaseFast server must observe WAL work in both worker
            # paths. An inlined weak TLS accessor can silently report all zeros.
            for op in ("consensus_apply", "consensus_projection"):
                assert worker_io[op + "_wal_append_ns_samples"] > 0, worker_io
        if trace and retirement:
            assert report["write_phases"].get("write_retirement_handoff"), report
        if not isolated and reader_count:
            required = {"normal", "forced"} if reader_mode == "mixed" else {"normal"}
            assert required <= {key.split("/")[0] for key in verified}, report
            if active:
                # A quiet probe or a response after the final write cannot
                # certify acceleration during concurrent ingestion.
                assert verified["normal/materialized_temporal"] > 0, report
            if os.environ["ANTFLY_COMPARISON_SIZE"] == "release":
                # Equal buckets cannot distinguish a changing publication from a
                # cached seed. Controls without native proofs establish overlap only.
                evidence = overlap["advanced" if active else "delivered"]
                assert evidence.get("normal/materialized_temporal", 0) > 0, overlap
                if reader_mode == "mixed":
                    assert any(key.startswith("forced/") for key in evidence), overlap
        assert not isolated or outcomes.total() == 4 * rounds, report
        populated = sum(n > 0 for n in seed_rows_by_range)
        assert not active or advanced(*cuts, populated), report
        if arm == "fresh":
            required_routes = []
            if not isolated and reader_count and report["size"] == "release":
                required_routes.append("normal/materialized_temporal")
                if reader_mode == "mixed":
                    required_routes.append("forced/scan")
            require_revision_progress(
                report["revision_progress"],
                {key: bins.total() for key, bins in latency.items()},
                shards,
                required_routes,
            )
            assert native.complete == native.samples == outcomes["ok"], report[
                "native_phases"
            ]
            for clock_name in ("route", "route_lookup", "route_descriptors"):
                measured = report["native_phases"]["milliseconds"].get(
                    "admission_" + clock_name, {}
                )
                assert measured.get("samples", 0) == native.complete, (
                    clock_name,
                    measured,
                    native.complete,
                )
        if check_drain:
            assert report["drain"]["state"] == "drained", report["drain"]
    comparison_progress("teardown", confirmed_batches=batches.total())


@pytest.mark.skipif(
    os.getenv("ANTFLY_COMPARISON_ARM") != "fresh", reason="fresh distributed fixture"
)
@pytest.mark.parametrize(
    "crash",
    [None, "inline", "propose", "write", "full_index", "coalesced"],
    ids=[
        "live",
        "live-inline",
        "restart",
        "restart-visible",
        "restart-indexed",
        "restart-coalesced",
    ],
)
def test_hourly_decision_floor(request, tmp_path, monkeypatch, crash):
    """One proposal, one minimum read. Never retry an acknowledged mutation."""
    marker = tmp_path / "hold-decision-delivery"
    inline = crash == "inline"
    if inline:
        if os.getenv("ANTFLY_HOURLY_RETIREMENT") != "1":
            pytest.skip("requires statement terminal tracing")
        # Refuse both the recovery reservation and a second proof RPC.
        # Only the in-band coordinator acknowledgment can supply the floor.
        monkeypatch.setenv("ANTFLY_TEST_DISABLE_DECISION_HANDOFF", str(marker))
        crash = None
    if crash:
        if os.getenv("ANTFLY_HOURLY_RETIREMENT") != "1":
            pytest.skip("requires statement terminal tracing")
        hook = (
            "ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY"
            if crash == "propose"
            else "ANTFLY_TEST_HOLD_COORDINATOR_SEAL"
        )
        monkeypatch.setenv(hook, str(marker))
        if crash == "coalesced":
            # Reserve and drop a competing recovery hint before dispatch.
            # The seal remains held until the original process is gone.
            monkeypatch.setenv("ANTFLY_TEST_LOSE_RETIREMENT_HINT", str(marker))
        if crash in ("write", "full_index", "coalesced"):
            monkeypatch.setenv("ANTFLY_SLOW_OPERATION_MS", "0")
            monkeypatch.setenv("ANTFLY_STATEMENT_PHASES", "1")
    api = request.getfixturevalue("stateful_api")
    assert not os.getenv("ANTFLY_STATEFUL_URL")
    assert os.environ["ANTFLY_E2E_STATEFUL_RAFT"] == "1"
    assert os.environ["ANTFLY_E2E_DISABLE_PROCESS_REUSE"] == "1"
    name = os.environ["ANTFLY_HOURLY_TIMELINE_TABLE"]
    assert name == "hourly_activation"
    require_disk_headroom(api._server.root)
    assert api.uses_stateful_raft
    hours, prefixes = hourly_fields()
    config, _ = hourly_config(4, "distributed")
    table = f"/tables/{name}"
    finish_create_table(api, name, api._request("POST", table, config))
    url = api.url + table + "/query"
    query = hourly_query(hours, "h", 0, False, False)
    initial_groups = fresh_roster(api.s.post(url, json=query, timeout=10), 4)

    if crash or inline:
        marker.touch()
        offset = api._server.data_log_path.stat().st_size
    docs = hourly_documents(hours, prefixes, range(96), 0)
    level = "full_index" if crash == "coalesced" else (crash or "propose")
    result = api.batch_write(name, inserts=docs, sync_level=level)
    if level == "propose" and crash:
        # The restart must interrupt a real outstanding delivery.
        assert result["status"] == "committed_pending", result
    elif level != "propose" or inline:
        assert result["status"] == "committed", result
    else:
        assert result["status"] in ("committed", "committed_pending"), result
    if level == "propose":
        token = result["revision_token"]
    else:
        # Synchronous acknowledgments carry no proposal token. Verify the
        # actual rows before the crash, then reuse their read floor on restart.
        routes = Counter()
        sample = []
        prior = api.s.post(url, json=query, timeout=30)
        assert (
            check_read(
                prior,
                Counter({hour: 4 for hour in hours}),
                True,
                False,
                routes,
                shards=4,
                expected_groups=initial_groups,
                sample=sample,
            )
            == "ok"
        ), prior.text[:512]
        if level == "full_index":
            assert routes["materialized_temporal"] == 1, routes
        token = sample[0]["revision_token"]
    assert token.startswith("rev3_")
    if crash:
        api._server.pause(crash=True)
        with api._server.data_log_path.open("rb") as trace:
            trace.seek(offset)
            evidence = trace.read()
        assert evidence.count(b" event=commit") == 1
        assert b" event=seal" not in evidence and b" event=retire" not in evidence
        if level in ("write", "full_index"):
            # A fast replay can hide a missing barrier. Require the actual
            # commit trace to prove which boundary this caller waited for.
            span = workload_slow_operations(
                api._server.data_log_path,
                offset,
                offset + len(evidence),
                pair_commit=True,
            )["transaction_commit"]
            check_projection_boundary(span, level)
            handoff = span["retirement"]
            if crash == "coalesced":
                assert handoff["outcome"] == "deferred_duplicate", handoff
            else:
                # An actual resolver can reserve the key before submission.
                assert handoff["outcome"] in ("background", "deferred_duplicate"), (
                    handoff
                )
            assert 0 <= handoff["occupied"] < handoff["capacity"]
        marker.unlink()
        api.s.close()
        api.resume_server()
    query["consistency"] = {"mode": "at_least", "minimum_revision_token": token}
    response = api.s.post(url, json=query, timeout=30)
    expected = Counter({hour: 4 for hour in hours})
    assert (
        check_read(
            response,
            expected,
            True,
            False,
            shards=4,
            mode="at_least",
            expected_groups=initial_groups,
        )
        == "ok"
    ), response.text[:512]

    if crash:
        require_retirement(api, 1)
        return

    # One extra document makes each rotation distinguishable from the
    # preceding batch. A balanced histogram alone cannot detect a stale cut.
    proposals, floors = Counter(), Counter()
    seen = {token}
    for shift in range(1, 21):
        docs = hourly_documents(hours, prefixes, range(97), shift)
        started = time.monotonic_ns()
        receipt = api.batch_write(name, inserts=docs, sync_level="propose")
        acknowledged = time.monotonic_ns()
        proposals[(acknowledged - started + 999999) // 1000000] += 1
        if inline:
            assert receipt["status"] == "committed", (shift, receipt)
        else:
            assert receipt["status"] in ("committed", "committed_pending"), receipt
        assert "revision_token" in receipt, (shift, receipt)
        floor = receipt["revision_token"]
        assert floor.startswith("rev3_") and floor not in seen
        seen.add(floor)
        exact = shift % 2 == 0
        query = hourly_query(hours, "h", 0, True, exact)
        query["consistency"] = {"mode": "at_least", "minimum_revision_token": floor}
        before = time.monotonic_ns()
        response = api.s.post(url, json=query, timeout=30)
        floors[(time.monotonic_ns() - before + 999999) // 1000000] += 1
        counts = expected.copy()
        counts[hours[shift]] += 1
        assert (
            check_read(
                response,
                counts,
                True,
                exact,
                shards=4,
                mode="at_least",
                expected_groups=initial_groups,
            )
            == "ok"
        ), response.text[:512]
    print(
        f"proposal_samples={proposals.total()} "
        f"proposal_p99_ms={percentile_99_ms(proposals)} "
        f"minimum_read_p99_ms={percentile_99_ms(floors)}",
        flush=True,
    )
    if inline:
        with api._server.data_log_path.open("rb") as trace:
            trace.seek(offset)
            evidence = trace.read()
        assert b"statement test disabled decision handoff" in evidence
        assert b"statement test disabled decision probe" not in evidence
        assert evidence.count(b" event=commit") == len(seen)
    if os.getenv("ANTFLY_HOURLY_RETIREMENT") == "1":
        require_retirement(api, len(seen))


def test_cached_publication_can_precede_scrape_by_several_batches():
    origin = 5000000000
    samples = [
        dict(
            batch=i,
            time_ns=origin + i * 1000000000,
            after_pause=False,
            metrics_generation=g,
            sync_total=g,
            published_earliest_ns=origin + t - 1000000,
            published_latest_ns=origin + t + 1000000,
        )
        for i, g, t in [(0, 1, -100000000), (1, 1, -100000000), (2, 2, 500000000)]
    ]
    receipts = [
        dict(batch=i + 1, start_ns=i * 1000000000, confirmed_ns=300000000)
        for i in range(2)
    ]
    (window,) = maintenance_windows(receipts, samples, origin)
    assert window["slow_batches"] == [1, 2]
    assert window["publication"] == dict(
        min_ns=598000000, max_ns=602000000, possible_slow_batches=[1]
    )


def test_admission_paths_partition_retries_and_alignment_without_double_counting():
    total = NativePhases()
    for attempts, repins, elapsed in [
        (1, 0, 19_999_999),
        (1, 1, 20_000_000),
        (2, 0, 21_000_000),
        (2, 3, 30_000_000),
        (3, 1, 31_000_000),
        (0, 0, 40_000_000),
    ]:
        part = NativePhases()
        row = dict(
            shards=1,
            worker_calls=1,
            execution_ns=1,
            admission=dict(
                attempts=attempts, alignment_repins=repins, elapsed_ns=elapsed
            ),
        )
        part.observe({"profile": {"execution_stats": row}}, elapsed + 1, 1)
        total.merge(part)
    paths = total.report()["admission_paths"]
    assert sum(group["samples"] for group in paths.values()) == 6
    assert paths["first_no_repins"]["at_least_20ms"] == 0
    assert paths["first_repinned"]["at_least_20ms"] == 1
    assert paths["retried_no_repins"]["samples"] == 1
    assert paths["retried_repinned"] == dict(samples=2, p99_ms=31, at_least_20ms=2)
    assert paths["unknown"]["samples"] == 1


def test_admission_misses_are_independent_of_attempts_and_repins():
    total = NativePhases()
    clear = dict.fromkeys(ADMISSION_MISS_FIELDS, 0)
    for attempts, repins, counters, ms in [
        (1, 0, dict(clear, capture_fence_failures=14, fence_misses=14), 30),
        (1, 1, dict(capture_pin_failures=2), 20),
        (1, 1, clear, 10),
        (2, 0, clear, 11),
        (3, 0, dict(clear, prefix_misses=1), 21),
        (1, 0, dict(fence_misses=0), 19),
        (0, 0, dict(capture_route_failures=1), 40),
    ]:
        elapsed = ms * 1_000_000
        row = dict(
            shards=1,
            worker_calls=1,
            execution_ns=1,
            admission=dict(
                counters, elapsed_ns=elapsed, attempts=attempts, alignment_repins=repins
            ),
        )
        part = NativePhases()
        part.observe({"profile": {"execution_stats": row}}, elapsed + 1, 1)
        total.merge(part)
    report = total.report()
    groups = report["admission_miss_paths"]
    assert sum(group["samples"] for group in groups.values()) == 7
    assert groups["first_with_misses"] == dict(samples=2, p99_ms=30, at_least_20ms=2)
    assert groups["first_without_misses"]["p99_ms"] == 10
    assert groups["retried_without_misses"]["p99_ms"] == 11
    assert groups["retried_with_misses"]["p99_ms"] == 21
    assert groups["first_unknown_misses"]["p99_ms"] == 19
    assert groups["unknown_attempts_with_misses"]["p99_ms"] == 40
    assert report["admission_paths"]["first_no_repins"]["samples"] == 2
    assert report["admission_counts"]["attempts"] == 9
    assert report["admission_counts"]["capture_fence_failures"] == 14


def test_slow_admission_uses_matching_elapsed_and_excludes_missing_clocks():
    total = NativePhases()
    for elapsed in (19, 20, 42):
        part = NativePhases()
        row = dict(
            shards=1,
            worker_calls=1,
            execution_ns=1,
            admission=dict(
                elapsed_ns=elapsed * 1000000, pin_ns=0, alignment_backoff_ns=10000000
            ),
        )
        if elapsed != 42:
            row["admission"]["visibility_ns"] = (elapsed - 10) * 1_000_000
        if elapsed != 19:
            row["admission"]["retry_sleep_ns"] = (elapsed - 20) * 1_000_000
        part.observe(
            {"profile": {"execution_stats": row}}, 500_000_000, 1, forced=elapsed == 42
        )
        total.merge(part)
    report = total.report()
    counts = report["slow_admission"]
    assert counts == dict(
        requests=2,
        alignment_backoff_measured=2,
        alignment_backoff_at_least_half=1,
        pin_measured=2,
        pin_at_least_half=0,
        visibility_measured=1,
        visibility_at_least_half=1,
        retry_sleep_measured=2,
        retry_sleep_at_least_half=1,
    )
    # The 19 ms admission missed only the client target. The 42 ms
    # admission did not report visibility, and the 20 ms retry was zero.
    normal = report["client_misses"]["normal"]
    forced = report["client_misses"]["forced"]
    assert normal["visibility_measured"] == 2
    assert normal["visibility_at_least_half"] == 1
    assert normal["retry_sleep_measured"] == 1
    assert normal["retry_sleep_at_least_half"] == 0
    assert "visibility_measured" not in forced
    assert forced["retry_sleep_at_least_half"] == 1
