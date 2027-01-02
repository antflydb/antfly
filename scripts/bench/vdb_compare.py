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

"""Compare three matched VectorDBBench lifecycle receipts offline."""

import argparse
import itertools
import json
import math
import re
from bisect import bisect_left, bisect_right
from collections import Counter
from pathlib import Path
from statistics import median

from vdb_scale import (
    BASE_SCAN_FIELDS,
    EXACT_ARMS,
    EXACT_FIELDS,
    MATCHED_LIMITS,
    valid_read_iops,
    PLANNED_REWRITES,
    POLICY_FLAGS,
    PROTECTED_ARMS,
    REPLAY_DRAIN_S,
    REPLAY_QUERIES,
    REPLAY_ROWS,
    REFILL_ARMS,
    SCAN_ARMS,
    SCAN_FIELDS,
    TIMED_SCAN_FIELDS,
    N,
    arm_args,
    backlog,
    checkpoint_key,
    checkpoint_summary,
    dense_ready,
    device_difference,
    effort_summary,
    posting_layout,
    progress_summary,
    restart_rankings,
    scan_memory,
    serving_counts,
    serving_phases,
    summary,
    write_window,
)

ARMS = ("shipping", "candidate", "incremental")
CHECKPOINT_ARMS = ("shipping", "headroom", "broad")
MATCH = (
    "rows",
    "preload",
    "batch",
    "binary_sha256",
    "driver_sha256",
    "input_manifest_sha256",
    "oracle_sha256",
)


def check(ok, message):
    if not ok:
        raise ValueError(message)


def scan_costs(rows):
    scans = [r["scan"] for r in rows if "scan" in r]
    if not scans:
        return None
    # Older profiled receipts carried only scan admission and scoring.
    # Require a complete schema per group. Never fill absent stages with zeros.
    fields = next(
        (
            schema
            for schema in (
                BASE_SCAN_FIELDS,
                TIMED_SCAN_FIELDS,
                SCAN_FIELDS,
                EXACT_FIELDS,
            )
            if isinstance(scans[0], dict) and set(scans[0]) == set(schema)
        ),
        SCAN_FIELDS,
    )
    check(
        all(
            isinstance(s, dict)
            and set(s) == set(fields)
            and all(type(v) is int and v >= 0 for v in s.values())
            and (
                fields not in (SCAN_FIELDS, EXACT_FIELDS)
                or s["hbc_native_directory_reuses"] <= s["hbc_native_leaf_scan_hits"]
            )
            for s in scans
        ),
        "invalid scan telemetry",
    )
    return {
        "queries": len(scans),
        "yielding": sum(s["hbc_timed_scan_yields"] > 0 for s in scans),
        "queueing": sum(s["hbc_scan_bandwidth_queue_ns"] > 0 for s in scans),
        "counters": {
            k: {"total": sum(s[k] for s in scans), **summary([s[k] for s in scans])}
            for k in fields
        },
    }


def witness_operations(rec):
    operations = ["vector_probe", "text_probe"]
    if rec["probe"].get("rank") == 1:
        operations.append("verify")
    return operations


def witness_end(rec, prior):
    check(
        rec.get("witness_scheduled")
        and "witness_s" in rec
        and "probe" in rec
        and not rec.get("witness_busy"),
        "missing independent witness",
    )
    operations = witness_operations(rec)
    check(set(rec["witness_s"]) == set(operations), "invalid independent witness")
    prior = max(prior, max(end for _, end in rec["observation_s"].values()))
    for op in operations:
        begin, end = rec["witness_s"][op]
        check(prior <= begin <= end and math.isfinite(end), "overlapping witnesses")
        prior = end
    return prior


def probe_write_overlap(probes, intervals):
    """Intersect two ordered, nonoverlapping timelines on the driver clock.

    Only include acknowledged writes. A request can straddle several probes
    and one probe can span many writes. Never subtract these seconds from
    the throughput denominator or attribute a whole slow call to a probe.
    """
    i = 0
    seconds = 0.0
    intersecting = completed = contained = 0
    trailing = []
    for begin, end in intervals:
        while i < len(probes) and probes[i][1] <= begin:
            i += 1
        overlap = False
        while i < len(probes) and probes[i][0] < end:
            left, right = probes[i]
            duration = min(end, right) - max(begin, left)
            if duration > 0:
                seconds += duration
                overlap = True
                if end <= right:
                    completed += 1
                    contained += int(begin >= left)
                elif begin >= left:
                    # A write can start within only one probe. Don't count
                    # later probes it spans as separate delayed requests.
                    trailing.append(end - right)
            if right >= end:
                break
            i += 1
        intersecting += int(overlap)
    return {
        "write_overlap_s": seconds,
        "writes_overlapping": intersecting,
        "writes_completed_by_probe_end": completed,
        "writes_fully_inside": contained,
        "writes_started_during_finished_after": len(trailing),
        "median_s_after_probe": median(trailing) if trailing else None,
        "probe_intervals": len(probes),
        "acknowledged_writes": len(intervals),
    }


def driver_timing(records, ingestion_s, writes, arrivals=None, write_intervals=None):
    """Partition elapsed ingestion time without changing the throughput denominator."""
    check(math.isfinite(ingestion_s) and ingestion_s > 0, "invalid ingestion time")
    check(all(math.isfinite(w) and w >= 0 for w in writes), "invalid write duration")
    write_s = math.fsum(writes) / 1000
    remaining = ingestion_s - write_s
    check(remaining >= -1e-6, "writes exceed elapsed time")
    result = {
        "write_requests_s": write_s,
        "outside_writes_s": max(0, remaining),
        "diagnostics_s": None,
        "by_operation_s": None,
        "other_driver_s": None,
    }
    if not records or any("observation_s" not in rec for rec in records):
        return result
    probes = []
    async_totals = {}
    prior_witness = 0.0
    totals = {}
    prior = 0.0
    for rec in records:
        bounds = rec["observation_s"]
        expected = {"dense", "text", "serving", "system"}
        if "witness_s" in rec or rec.get("witness_scheduled"):
            prior_witness = witness_end(rec, prior_witness)
            for op, (begin, end) in rec["witness_s"].items():
                if begin < ingestion_s:
                    async_totals[op] = (
                        async_totals.get(op, 0) + min(end, ingestion_s) - begin
                    )
                    if op == "vector_probe":
                        probes.append((begin, min(end, ingestion_s)))
        elif "probe" in rec:
            expected.update(witness_operations(rec))
        check(set(bounds) == expected, "incomplete observations")
        check(prior <= rec["elapsed"], "overlapping samples")
        prior = rec["elapsed"]
        for name, (begin, end) in sorted(bounds.items(), key=lambda pair: pair[1]):
            check(
                prior <= begin <= end and math.isfinite(end),
                "invalid observation window",
            )
            prior = end
            # The final progress sample runs after the last acknowledgement.
            if begin < ingestion_s:
                check(end <= ingestion_s, "observation overlaps final write")
                totals[name] = totals.get(name, 0.0) + end - begin
                if name == "vector_probe":
                    probes.append((begin, end))
    if write_intervals is not None:
        # _schedule verifies every interval against its acknowledged duration.
        check(len(write_intervals) == len(writes), "missing acknowledged intervals")
        result["vector_probe_writes"] = probe_write_overlap(probes, write_intervals)
        check(
            not result["vector_probe_writes"]["writes_overlapping"]
            or "vector_probe" in async_totals,
            "synchronous vector probe overlaps write",
        )
    if arrivals is not None:
        # Membership uses the scheduled arrival, including skipped slots.
        # A slow request can straddle a boundary. This describes exposure,
        # never an attribution of its entire cost to a witness.
        groups = {"during_vector_probe": [], "outside_vector_probe": []}
        pos = 0
        for read in sorted(arrivals, key=lambda r: r["i"]):
            due = read["i"] * 0.5
            if due >= ingestion_s:
                break
            while pos < len(probes) and probes[pos][1] <= due:
                pos += 1
            inside = pos < len(probes) and probes[pos][0] <= due
            groups["during_vector_probe" if inside else "outside_vector_probe"].append(
                read
            )
        observed = [
            r["probe"]
            for r in records
            if "probe" in r
            and r.get("witness_s", r["observation_s"])["vector_probe"][0] < ingestion_s
        ]
        result["scan_costs"] = {
            "witness": scan_costs(observed),
            **{name: scan_costs(group) for name, group in groups.items()},
        }
        result["vector_probe_count"] = len(probes)
        result["vector_probe_max_s"] = max((b - a for a, b in probes), default=None)
        result["scheduled_reads"] = {
            k: serving_phases(group, ingestion_s)["ingestion"]
            for k, group in groups.items()
        }
    diagnostics = math.fsum(totals.values())
    check(diagnostics <= remaining + 1e-6, "observations exceed driver time")
    result.update(
        diagnostics_s=diagnostics,
        by_operation_s=totals,
        independent_operations_s=async_totals,
        other_driver_s=max(0, remaining - diagnostics),
    )
    return result


def indexing_intervals(records, kind):
    """Summarize contiguous sampled intervals, excluding gaps and resets."""
    seconds = flat = longest = 0.0
    flat_start = lower_bound = None
    flat_with_progress = 0

    def frontier(r):
        if kind == "dense":
            return (r[kind].get("dense_posting_frontier") or {}).get("searchable")
        return r[kind].get("replay_applied_sequence")

    rows = indexed = advancing = skips = intervals = invalid = 0
    for before, after in itertools.pairwise(records):
        start, end = before.get("elapsed"), after.get("elapsed")
        a, b = before.get("rows"), after.get("rows")
        x, y = (r[kind].get("total_indexed") for r in (before, after))
        if (
            None in (start, end, a, b, x, y)
            or end <= start
            or b < a
            or not 0 <= x <= a
            or not x <= y <= b
        ):
            invalid += 1
            flat_start = None
            flat = 0.0
            continue
        intervals += 1
        seconds += end - start
        rows += b - a
        indexed += y - x
        advancing += y > x
        skips += after["serving_completed"]["skips"]
        flat = flat + end - start if x == y and x < a else 0.0
        longest = max(longest, flat)
        if flat and frontier(before) is not None and frontier(after) is not None:
            flat_with_progress += frontier(after) > frontier(before)
        left, right = (r.get("observation_s", {}).get(kind) for r in (before, after))
        if (
            not left
            or not right
            or not (
                start <= left[0] <= left[1] <= end <= right[0] <= right[1]
                and math.isfinite(right[1])
            )
        ):
            flat_start = None
            continue
        if flat:
            if flat_start is None:
                flat_start = left[1]
            lower_bound = max(lower_bound or 0, right[0] - flat_start)
        else:
            flat_start = None
            lower_bound = lower_bound or 0.0

    def backlog(r):
        a, x = r.get("rows"), r[kind].get("total_indexed")
        return a - x if a is not None and x is not None and 0 <= x <= a else None

    return {
        "intervals": intervals,
        "invalid_intervals": invalid,
        "advancing_intervals": advancing,
        "sampled_s": seconds,
        "acknowledged_rows_per_s": rows / seconds if seconds else None,
        "indexed_rows_per_s": indexed / seconds if seconds else None,
        "initial_backlog": backlog(records[0]) if records else None,
        "final_backlog": backlog(records[-1]) if records else None,
        "longest_flat_with_backlog_s": longest if intervals else None,
        "longest_flat_lower_bound_s": lower_bound,
        "flat_intervals_with_frontier_progress": flat_with_progress,
        "skips": skips,
    }


def longest_dense_stall(records, arrivals, *, position="searchable"):
    """Bound an unchanged sampled sequence while the target is ahead."""
    check(
        position in ("searchable", "replay", "applied", "idle_debt"),
        "unknown dense position",
    )
    best = start = previous_end = previous_sequence = previous_target = None
    previous_updates = None
    for record in records:
        dense = record["dense"]
        catchup = (dense.get("async_indexing") or {}).get("dense_catch_up") or {}
        updates = None
        if position == "replay":
            seq = (
                catchup.get("current_sequence")
                if catchup.get("phase") == "replay"
                else None
            )
            target = catchup.get("current_target_sequence")
        elif position in ("applied", "idle_debt"):
            # The last cursor can outlive a failed window. Only the index
            # watermark describes its committed position after an abort.
            seq = dense.get("dense_replay_applied_sequence")
            target = dense.get("dense_replay_target_sequence")
            if position == "idle_debt":
                updates = catchup.get("progress_updates")
                if (
                    catchup.get("phase") != "idle"
                    or catchup.get("active") is not False
                    or type(updates) is not int
                    or updates < 0
                ):
                    seq = None
        else:
            seq = (dense.get("dense_posting_frontier") or {}).get("searchable")
            target = dense.get("dense_replay_target_sequence")
        window = record.get("observation_s", {}).get("dense")
        if not (
            type(seq) is int
            and type(target) is int
            and 0 <= seq < target
            and isinstance(window, (list, tuple))
            and len(window) == 2
            and all(type(t) in (int, float) and math.isfinite(t) for t in window)
            and 0 <= window[0] <= window[1]
        ):
            start = None
            continue
        begin, end = window
        # The first observation may have sampled as late as its response,
        # and the last as early as dispatch. No credit for a slow probe.
        if (
            start is None
            or previous_sequence != seq
            or previous_updates != updates
            or previous_target > target
            or previous_end > begin
        ):
            start = end
        elif begin > start and (best is None or begin - start > best["duration_s"]):
            best = dict(begin_s=start, end_s=begin, duration_s=begin - start)
            if position in ("applied", "idle_debt"):
                best.update(applied_sequence=seq, end_target=target)
        previous_updates = updates
        previous_sequence, previous_target, previous_end = seq, target, end
    if best is not None and arrivals is not None:
        slots = [s for s in arrivals if best["begin_s"] <= s["i"] * 0.5 < best["end_s"]]
        best.update(
            scheduled=len(slots),
            skips=sum("skip" in s for s in slots),
            errors=sum("error" in s for s in slots),
        )
    return best


def source_progress(
    path,
    preload,
    expected_rows=None,
    *,
    ingestion_s=None,
    writes=None,
    arrivals=None,
    write_intervals=None,
):
    """The primary replay target can lead even a fully synced posting WAL."""
    out = {
        "unknown_source_gap": 0,
        "uncertified_projection_pending": 0,
        "serving_windows_with_new_rank_one_witness": 0,
        "uncertified_windows_with_new_rank_one_witness": 0,
        "peak_target_searchable_gap": None,
        "active_unready_samples": 0,
        "probe_errors": 0,
        "frontier_regressions": 0,
        "samples_with_serving_and_searchable_progress": 0,
    }
    previous = {}
    previous_searchable = None
    highest_witness = 0
    loading, draining = [], []
    last = None
    with path.open() as stream:
        for rec in map(json.loads, stream):
            if rec["table"] != "replacement":
                continue
            drain = rec.get("phase") == "drain"
            check(drain or not draining, "ingestion resumed after drain")
            (draining if drain else loading).append(rec)
            last = rec
            if not dense_ready(rec["serving"], preload):
                out["active_unready_samples"] += 1
            probe = rec.get("probe", {})
            out["probe_errors"] += sum(
                k in probe for k in ("vector_error", "text_error")
            )
            dense = rec["dense"]
            frontier = dense.get("dense_posting_frontier") or {}
            target = dense.get("dense_replay_target_sequence")
            searchable = frontier.get("searchable")
            if target is None or searchable is None:
                out["unknown_source_gap"] += 1
            else:
                gap = max(0, target - searchable)
                out["peak_target_searchable_gap"] = max(
                    out["peak_target_searchable_gap"] or 0, gap
                )
            if searchable is None and dense.get("dense_vector_projection_pending"):
                out["uncertified_projection_pending"] += 1
            window = rec["serving_completed"]
            concurrent = (
                not drain
                and len(loading) >= 2
                and loading[-2].get("rows") is not None
                and rec.get("rows") is not None
                and rec["rows"] > loading[-2]["rows"]
                and window["slots"] > window["errors"] + window["skips"]
            )
            # A new positive probe proves visibility of one acknowledged ID.
            # It cannot certify coverage of the intervening sequence range.
            row = probe.get("row")
            if (
                not drain
                and (
                    "witness_s" not in rec
                    or (
                        ingestion_s is not None
                        and rec["witness_s"]["vector_probe"][1] <= ingestion_s
                    )
                )
                and probe.get("rank") == 1
                and "vector_error" not in probe
                and type(row) is int
                and highest_witness < row <= (rec.get("rows") or 0)
            ):
                if concurrent:
                    out["serving_windows_with_new_rank_one_witness"] += 1
                    if searchable is None:
                        out["uncertified_windows_with_new_rank_one_witness"] += 1
                highest_witness = row
            if (
                concurrent
                and searchable is not None
                and previous_searchable is not None
                and searchable > previous_searchable
            ):
                out["samples_with_serving_and_searchable_progress"] += 1
            previous_searchable = searchable
            # Only sequence watermarks are monotonic. A physical layout
            # can shrink at a checkpoint with no change to any sequence.
            posting_layout(frontier)
            for name in ("durable", "applied", "searchable", "consolidated", "target"):
                value = target if name == "target" else frontier.get(name)
                if value is not None:
                    check(
                        type(value) is int and value >= 0,
                        "invalid " + name + " sequence",
                    )
                    if name in previous and previous[name] > value:
                        out["frontier_regressions"] += 1
                    previous[name] = value
    check(last is not None and last.get("phase") == "drain", "missing drain sample")
    if ingestion_s is not None:
        out["driver_timing"] = driver_timing(
            loading, ingestion_s, writes, arrivals, write_intervals
        )
    # Include the final acknowledgement as the baseline for drain.
    phases = {"ingestion": loading, "drain": loading[-1:] + draining}
    if expected_rows is not None and expected_rows > 250_000:
        phases["tail"] = [
            r for r in loading if r.get("rows", 0) >= expected_rows - 250_000
        ]
    records = loading + draining
    out["dense_stalls"] = {
        position: longest_dense_stall(records, arrivals, position=position)
        for position in ("searchable", "replay", "applied", "idle_debt")
    }
    out["indexing"] = {
        phase: {k: indexing_intervals(samples, k) for k in ("dense", "text")}
        for phase, samples in phases.items()
    }
    out["final_target"] = last["dense"].get("dense_replay_target_sequence")
    out["final_searchable"] = (last["dense"].get("dense_posting_frontier") or {}).get(
        "searchable"
    )
    out["final_text_applied"] = last["text"].get("replay_applied_sequence")
    if expected_rows is not None:
        text = last["text"]
        probe = last.get("probe", {})
        out["final_text_target"] = text.get("replay_target_sequence")
        out["final_dense_ready"] = dense_ready(last["dense"], expected_rows)
        out["final_text_count"] = text.get("total_indexed")
        out["final_probe_busy"] = bool(last.get("witness_busy"))
        out["final_probe_row"] = probe.get("row")
        out["final_probe_rank"] = probe.get("rank")
        out["final_probe_lexical"] = probe.get("term") is True
        out["final_rows"] = last.get("rows")
    return out


def recovered_checkpoint_prefixes(attempts):
    """Identify the sealed control prefix and the same prefix before deferral."""
    prefixes = {"control": [], "held": []}
    for (generation, sequence, kind, attempt), events in attempts.items():
        if not attempt or any(
            len(events.get(k, ())) != 1
            for k in ("start", "worker", "handoff", "published")
        ):
            continue
        start, worker, handoff, pub = (
            events[k][0] for k in ("start", "worker", "handoff", "published")
        )
        if (
            worker.get("success") != "true"
            or not handoff.get("written_bytes", "").isdecimal()
            or int(handoff["written_bytes"]) <= 0
            or handoff["written_bytes"] != pub.get("bytes")
            or start.get("wal_prefix_bytes") != pub.get("wal_prefix_bytes")
        ):
            continue
        resumed = events.get("resumed", ())
        if not resumed and kind == "delta" and start.get("trigger") == "acceleration":
            label, seq, prefix = (
                "control",
                str(sequence),
                start.get("wal_prefix_bytes", ""),
            )
        elif len(resumed) == 1 and resumed[0].get("recovered_keys", "0") != "0":
            label, seq, prefix = (
                "held",
                resumed[0].get("deferred_sequence", ""),
                resumed[0].get("deferred_prefix", ""),
            )
        else:
            continue
        if (
            generation.isdecimal()
            and sequence.isdecimal()
            and seq.isdecimal()
            and prefix.isdecimal()
            and 32 * 2**20 <= int(prefix) < 64 * 2**20
        ):
            prefixes[label].append([int(generation), int(seq), int(prefix)])
    return prefixes


def reopen_effect(control, trial, findings):
    counters = trial.get("checkpoint_work", {})
    resumed = counters.get("reopened_layouts", {})
    prior = control.get("checkpoint_work", {})
    if prior.get("events", {}).get("wide_resumed"):
        findings.append("contaminated_reopen_control")
    count = sum(row["count"] for row in resumed.values())
    if count != counters.get("events", {}).get("wide_resumed", 0):
        findings.append("unmatched_deferred_checkpoint")
    held = counters.get("recovered_prefixes", {}).get("held", [])
    baseline = prior.get("recovered_prefixes", {}).get("control", [])
    if (
        not held
        or len(held) != count
        or len({tuple(prefix) for prefix in held}) != len(held)
        or any(baseline.count(prefix) != 1 for prefix in held)
    ):
        findings.append("unmatched_recovered_prefix")
    return resumed.get("advanced", {}).get("count", 0)


def checkpoint_layouts(
    attempts,
    *,
    broad_only=False,
    flat_only=False,
    by_trigger=False,
    rows_only=False,
    resumed_only=False,
    reopened_only=False,
    obsolete_only=False,
):
    """Account only for unambiguous, successful positive-prefix publications."""
    totals = {}
    for (_, _, kind, attempt), events in attempts.items():
        if any(
            len(events.get(name, ())) != 1 for name in ("start", "worker", "handoff")
        ):
            continue
        start, worker, handoff = (
            events[name][0] for name in ("start", "worker", "handoff")
        )
        if broad_only and (
            start.get("broad_eligible") != "true"
            or kind not in ("delta", "full")
            or start.get("broad_rewrite") != ("true" if kind == "full" else "false")
        ):
            continue
        if worker.get("success") != "true":
            continue
        values = (
            start.get("wal_prefix_bytes"),
            worker.get("build_wall_ns"),
            handoff.get("completed_wait_ns"),
            handoff.get("written_bytes"),
        )
        if not all(v and v.isdecimal() for v in values):
            continue
        prefix, build, wait, written = map(int, values)
        if not prefix:
            continue
        if flat_only:
            # Isolate the extra decisions a lower cutoff can actually change.
            # Never count a full rewrite already selected by the broad policy.
            pubs = events.get("published", ())
            k, n = start.get("changed_scan_keys", ""), start.get("node_count", "")
            if (
                not attempt
                or kind not in ("delta", "full")
                or len(pubs) != 1
                or not written
                or not build
                or pubs[0].get("bytes") != str(written)
                or pubs[0].get("wal_prefix_bytes") != str(prefix)
                or start.get("trigger") != "wal"
                or prefix < 128 * 2**20
                or start.get("chain_deltas") != "0"
                or start.get("broad_eligible") != "false"
                or start.get("flat_eligible") != "true"
                or start.get("broad_rewrite") != ("true" if kind == "full" else "false")
                or not k.isdecimal()
                or not n.isdecimal()
                or int(n) < 2
                or 3 * int(k) < 2 * int(n)
                or 4 * int(k) >= 3 * int(n)
            ):
                continue
        if obsolete_only:
            debt = start.get("obsolete_scan_bytes", "")
            if kind != "full" or not debt.isdecimal() or int(debt) < 64 * 2**20:
                continue
        if resumed_only:
            if broad_only and (kind != "full" or start.get("chain_deltas") != "0"):
                continue
            resumes = events.get("resumed", ())
            publications = events.get("published", ())
            if (
                not attempt
                or len(resumes) != 1
                or len(publications) != 1
                or not written
            ):
                continue
            growth = resumes[0].get("growth_window_ns", "0")
            if not growth.isdecimal() or int(growth) > 90 * 10**9:
                continue
            held = resumes[0].get("held_above_delta", "0")
            if not held.isdecimal():
                continue
            held = int(held)
            held_seq = resumes[0].get("held_sequence", "")
            recovered = resumes[0].get("recovered_keys", "0")
            nodes = resumes[0].get("recovered_nodes", "0")
            if not recovered.isdecimal() or not nodes.isdecimal():
                continue
            if reopened_only:
                if (
                    int(nodes) < 2
                    or int(recovered) * 3 < int(nodes)
                    or held
                    or int(growth)
                    or not build
                    or kind not in ("full", "delta")
                ):
                    continue
            elif int(recovered) or int(nodes):
                continue
            prior = resumes[0].get("deferred_prefix", "")
            seq = resumes[0].get("deferred_sequence", "")
            current = start.get("sequence", "")
            if (
                not prior.isdecimal()
                or not seq.isdecimal()
                or not current.isdecimal()
                or not (32 if reopened_only else 64) * 2**20
                <= int(prior)
                < (64 if reopened_only else 192 if held else 128) * 2**20
                or (
                    held
                    and (
                        kind != "full"
                        or not 128 * 2**20 <= held < 192 * 2**20
                        or not int(prior) <= held <= prefix
                        or not held_seq.isdecimal()
                        or not int(seq) <= int(held_seq) <= int(current)
                    )
                )
                or int(prior) > prefix
                or int(seq) > int(current)
                or publications[0].get("bytes") != str(written)
                or publications[0].get("wal_prefix_bytes") != str(prefix)
            ):
                continue
            group = (
                "advanced"
                if int(seq) < int(current) and int(prior) < prefix
                else "deferred_only"
            )
        if rows_only:
            # Join the staged prefix to its actual handoff. Do not credit
            # a failed build, an unrelated retry, or an unverified append.
            publications = events.get("published", ())
            if not attempt or len(publications) != 1 or not written:
                continue
            installed = publications[0]
            manifests = installed.get("row_manifests", "")
            if (
                not manifests.isdecimal()
                or not int(manifests)
                or installed.get("bytes") != str(written)
                or installed.get("wal_prefix_bytes") != str(prefix)
            ):
                continue
        if broad_only:
            # Independently check the threshold used for this comparison.
            # IDs can be retired within the prefix, so the ratio may exceed 1.
            counts = (start.get("changed_scan_keys"), start.get("node_count"))
            if not all(v and v.isdecimal() for v in counts):
                continue
            keys, nodes = map(int, counts)
            if (
                start.get("trigger") not in ("wal", "acceleration", "idle_wal")
                or prefix < 128 * 2**20
                or nodes <= 1
                or keys < nodes - nodes // 4
            ):
                continue
        # A readiness rewrite and a WAL-driven checkpoint can differ by
        # orders of magnitude. Keep trigger and input depth for attribution.
        if not resumed_only:
            group = kind
        if by_trigger:
            trigger = start.get("trigger", "unknown")
            depth = start.get("chain_deltas", "")
            group = f"{kind}.{trigger}.{depth if depth.isdecimal() else 'unknown'}"
        row = totals.setdefault(
            group,
            {
                "count": 0,
                "prefix_bytes": 0,
                "build_ns": 0,
                "wait_ns": 0,
                "written_bytes": 0,
            },
        )
        row["count"] += 1
        if resumed_only:
            if held:
                row["held_above_delta"] = row.get("held_above_delta", 0) + 1
                if (
                    held < prefix
                    and int(held_seq) < int(current)
                    and group == "advanced"
                ):
                    row["full_cost_advances"] = row.get("full_cost_advances", 0) + 1
                    row["bytes_after_delta_threshold"] = (
                        row.get("bytes_after_delta_threshold", 0) + prefix - held
                    )
            if int(growth):
                row["extended"] = row.get("extended", 0) + 1
                row["max_extension_ns"] = max(
                    row.get("max_extension_ns", 0), int(growth)
                )
            row["extra_prefix_bytes"] = (
                row.get("extra_prefix_bytes", 0) + prefix - int(prior)
            )
        if broad_only:
            installed = events.get("published", ())
            if (
                kind == "delta"
                and start.get("trigger") == "wal"
                and attempt
                and len(installed) == 1
                and written
            ):
                pub = installed[0]
                scans = events.get("delta scan", ())
                if (
                    pub.get("bytes") == str(written)
                    and pub.get("wal_prefix_bytes") == str(prefix)
                    and len(scans) == 1
                    and scans[0].get("captured_wal_bytes") == str(prefix)
                    and scans[0].get("written_rows", "").isdecimal()
                ):
                    if (
                        pub.get("deferred_scan_build") == "1"
                        and scans[0]["written_rows"] == "0"
                    ):
                        row["logical_wal"] = row.get("logical_wal", 0) + 1
                        # Only credit reuse on the *same* staged, published
                        # WAL prefix. Counters on other workers include failed
                        # attempts and directory-bearing repair checkpoints.
                        captured = worker.get("reader_captured_costs", "")
                        resolved = worker.get("reader_resolved_costs", "")
                        if (
                            worker.get("readers_staged") == "true"
                            and captured.isdecimal()
                            and resolved.isdecimal()
                            and int(captured) + int(resolved) > 0
                        ):
                            row["logical_cost_workers"] = (
                                row.get("logical_cost_workers", 0) + 1
                            )
                            row["logical_captured"] = row.get(
                                "logical_captured", 0
                            ) + int(captured)
                            row["logical_resolved"] = row.get(
                                "logical_resolved", 0
                            ) + int(resolved)
                    elif (
                        "deferred_scan_build" not in pub
                        and int(scans[0]["written_rows"]) > 0
                    ):
                        row["accelerated_wal"] = row.get("accelerated_wal", 0) + 1
            if kind == "full" and attempt and len(installed) == 1 and written:
                pub = installed[0]
                calls, size = (
                    pub.get("page_plan_calls", ""),
                    pub.get("page_plan_bytes", ""),
                )
                if (
                    pub.get("bytes") == str(written)
                    and pub.get("wal_prefix_bytes") == str(prefix)
                    and calls.isdecimal()
                    and size.isdecimal()
                    and 0 < int(calls) * 8192 <= int(size) <= int(calls) * 1024**2
                    and int(size) % 4096 == 0
                    and int(size) <= nodes * 8 * 1024**2
                ):
                    row["planned_full"] = row.get("planned_full", 0) + 1
                    directory_calls = pub.get("directory_plan_calls", "")
                    directory_size = pub.get("directory_plan_bytes", "")
                    if (
                        directory_calls.isdecimal()
                        and directory_size.isdecimal()
                        and 0
                        < int(directory_calls) * 8192
                        <= int(directory_size)
                        <= int(directory_calls) * 256 * 1024
                        and int(directory_size) % 4096 == 0
                    ):
                        row["planned_directory"] = row.get("planned_directory", 0) + 1
            ratio = keys / nodes
            row["min_changed_per_node"] = min(
                row.get("min_changed_per_node", ratio), ratio
            )
            row["max_changed_per_node"] = max(
                row.get("max_changed_per_node", ratio), ratio
            )
        row["prefix_bytes"] += prefix
        row["build_ns"] += build
        row["wait_ns"] += wait
        row["written_bytes"] += written
    for row in totals.values():
        row["written_per_prefix_byte"] = row["written_bytes"] / row["prefix_bytes"]
        row["build_s_per_prefix_gib"] = (
            row["build_ns"] / 1e9 * 2**30 / row["prefix_bytes"]
        )
    return totals


def staging_pacing(stage, worker, durations, phases):
    """Separate explicit foreground yields from other wall time in one attempt."""
    raw = worker.get("build_pause_ns", "")
    if not raw.isdecimal() or int(raw) > int(worker["build_wall_ns"]):
        return {}
    budget = int(raw)
    names = [k.removesuffix("_ns") + "_pause_ns" for k in phases]
    if not all(stage.get(k, "").isdecimal() for k in names):
        return {}
    pauses = {k: int(stage[k]) for k in names}
    if sum(pauses.values()) > budget or any(
        pauses[k] > durations[phase] for k, phase in zip(names, phases, strict=True)
    ):
        return {}
    result = {}
    for k, phase in zip(names, phases, strict=True):
        result[k] = pauses[k]
        result[k.replace("_pause_", "_unpaced_")] = durations[phase] - pauses[k]
    return result


def retired_delta_scans(attempts):
    """Measure stale scan payload only for fully observed checkpoint chains."""
    published = Counter()
    records = {}
    for (gen, seq, kind, tag), events in attempts.items():
        pubs = events.get("published", ())
        if not pubs or not gen.isdecimal():
            continue
        generation = int(gen)
        published[generation] += len(pubs)
        names = ("start", "worker", "handoff", "published")
        if (
            not tag
            or not seq.isdecimal()
            or any(len(events.get(k, ())) != 1 for k in names)
        ):
            continue
        start, worker, handoff, pub = (events[k][0] for k in names)
        raw = (
            start.get("chain_deltas", ""),
            pub.get("chain_deltas", ""),
            start.get("obsolete_scan_bytes", ""),
            handoff.get("retained_bytes", ""),
            handoff.get("written_bytes", ""),
            start.get("wal_prefix_bytes", ""),
        )
        if (
            worker.get("success") != "true"
            or not all(v.isdecimal() for v in raw)
            or pub.get("bytes") != raw[4]
            or pub.get("wal_prefix_bytes") != raw[5]
        ):
            continue
        depth, after, dead, retained, written, wal = map(int, raw)
        if not written or kind not in ("delta", "full"):
            continue
        if kind == "delta" and (after != depth + 1 or not retained):
            continue
        if kind == "full" and (after or retained):
            continue
        records[generation] = (int(seq), kind, depth, dead, retained, written, wal)

    # Each full publication is an independent anchor. Exclude the seed's
    # partial chain, missing generations, duplicate owners and unsealed tails.
    chains = []
    anchor = None
    count = last_seq = previous_dead = base_bytes = delta_bytes = delta_wal = 0
    for generation in sorted(published):
        if generation not in records or published[generation] != 1:
            anchor = None
            continue
        seq, kind, depth, dead, retained, written, wal = records[generation]
        if anchor is not None and (
            generation != anchor + depth + 1
            or depth != count
            or seq < last_seq
            or not previous_dead <= dead <= delta_bytes
            or (kind == "delta" and retained != base_bytes + delta_bytes)
        ):
            anchor = None
        if kind == "full":
            if anchor is not None and count:
                chains.append(
                    {
                        "base_generation": anchor,
                        "rewrite_generation": generation,
                        "delta_count": count,
                        "delta_bytes": delta_bytes,
                        "delta_wal_bytes": delta_wal,
                        "obsolete_scan_bytes": dead,
                        "obsolete_share": dead / delta_bytes,
                        "rewrite_bytes": written,
                    }
                )
            anchor = generation
            base_bytes = written
            count = delta_bytes = delta_wal = previous_dead = 0
        elif anchor is not None:
            count += 1
            delta_bytes += written
            delta_wal += wal
            previous_dead = dead
        last_seq = seq
    total = sum(c["delta_bytes"] for c in chains)
    obsolete = sum(c["obsolete_scan_bytes"] for c in chains)
    return {
        "chains": chains,
        "delta_bytes": total,
        "obsolete_scan_bytes": obsolete,
        "obsolete_share": obsolete / total if total else None,
    }


def publication_costs(attempts, blockers):
    """Attribute delayed handoffs to the same build, never independent maxima."""
    from collections import Counter

    owners = Counter((g, a) for g, _, _, a in attempts if a)
    groups = {}
    excluded = 0
    for (generation, _, kind, attempt), records in attempts.items():
        handoffs = records.get("handoff", ())
        if not handoffs:
            continue
        if not attempt or any(
            len(records.get(event, ())) != 1 for event in ("start", "worker", "handoff")
        ):
            excluded += len(handoffs)
            continue
        start, worker, handoff = (records[k][0] for k in ("start", "worker", "handoff"))
        fields = {
            "prefix_bytes": start.get("wal_prefix_bytes", ""),
            "written_bytes": handoff.get("written_bytes", ""),
            "build_ns": worker.get("build_wall_ns", ""),
            "wait_ns": handoff.get("completed_wait_ns", ""),
            "prepare_ns": handoff.get("prepare_ns", ""),
            "install_ns": handoff.get("install_ns", ""),
        }
        if worker.get("success") != "true" or not all(
            v.isdecimal() for v in fields.values()
        ):
            excluded += 1
            continue
        sample = {k: int(v) for k, v in fields.items()}
        key = (generation, attempt)
        overlap = blockers.get(key, ())
        # The blocker record lacks sequence and layout. Never infer those
        # from log order when several tables or restarts could match.
        if owners[key] == 1 and len(overlap) == 1:
            for name in (
                "source_capture_overlap_ns",
                "maintenance_capture_overlap_ns",
                "rebase_stage_ns",
                "first_attempt_delay_ns",
            ):
                raw = overlap[0].get(name, "")
                if raw.isdecimal() and int(raw) <= sample["wait_ns"]:
                    sample[name] = int(raw)
            sweep = overlap[0].get("first_attempt_sweep")
            if "first_attempt_delay_ns" in sample and sweep in ("0", "1"):
                sample["first_attempt_sweep"] = sweep == "1"
        group = ".".join(
            (
                kind,
                start.get("trigger", "unknown"),
                "wal" if sample["prefix_bytes"] else "no_wal",
            )
        )
        row = groups.setdefault(group, {"count": 0, "totals": {}, "slowest_wait": None})
        # Stage costs belong to this handoff only when the full worker
        # produced the same extent. A sequence can be retried or shared.
        staging = records.get("staging", ())
        if kind == "full" and len(staging) == 1 and sample["written_bytes"]:
            stage = staging[0]
            names = (
                "overlay_ns",
                "topology_ns",
                "scans_ns",
                "directory_ns",
                "sync_ns",
                "total_ns",
            )
            if stage.get("bytes") == handoff["written_bytes"] and all(
                stage.get(k, "").isdecimal() for k in names
            ):
                durations = {k: int(stage[k]) for k in names}
                if (
                    sum(durations[k] for k in names[:-1])
                    <= durations["total_ns"]
                    <= sample["build_ns"]
                ):
                    for name in (
                        "centroid_ns",
                        "scan_node_ns",
                        "scan_projection_ns",
                        "scan_logical_ns",
                        "scan_private_ns",
                        "deferred_patches",
                    ):
                        if stage.get(name, "").isdecimal():
                            durations[name] = int(stage[name])
                    row["staged_count"] = row.get("staged_count", 0) + 1
                    pacing = staging_pacing(stage, worker, durations, names[:-1])
                    if pacing:
                        row["paced_staging_count"] = (
                            row.get("paced_staging_count", 0) + 1
                        )
                        paced = row.setdefault("paced_staging_totals", {})
                        for name, value in pacing.items():
                            paced[name] = paced.get(name, 0) + value
                    totals = row.setdefault("staging_totals", {})
                    for name in names:
                        totals[name] = totals.get(name, 0) + durations[name]
                    if durations["total_ns"] > row.get("slowest_staging", {}).get(
                        "total_ns", -1
                    ):
                        row["slowest_staging"] = {**sample, **durations, **pacing}
        # Same worker only. Reader preparation is nested in build time and
        # can itself pause. Never subtract both from the same interval.
        raw_pause = worker.get("build_pause_ns", "")
        if raw_pause.isdecimal() and int(raw_pause) <= sample["build_ns"]:
            sample["build_pause_ns"] = int(raw_pause)
            sample["build_unpaced_ns"] = sample["build_ns"] - int(raw_pause)
            row["paced_build_count"] = row.get("paced_build_count", 0) + 1
            for name in ("build_pause_ns", "build_unpaced_ns"):
                row["totals"][name] = row["totals"].get(name, 0) + sample[name]
        if sample["build_ns"] > row.get("slowest_build", {}).get("build_ns", -1):
            row["slowest_build"] = sample
        row["count"] += 1
        for name in fields:
            row["totals"][name] = row["totals"].get(name, 0) + sample[name]
        if (
            row["slowest_wait"] is None
            or sample["wait_ns"] > row["slowest_wait"]["wait_ns"]
        ):
            row["slowest_wait"] = sample
    return {"groups": groups, "excluded_handoffs": excluded}


def longest_builds(attempts, stages):
    """Keep related wall-clock measurements together, including failed attempts."""
    result = {}
    for (_, _, kind, attempt), events in attempts.items():
        workers = events.get("worker", ())
        if len(workers) != 1:
            continue
        worker = workers[0]
        elapsed = worker.get("build_wall_ns", "")
        group = kind + "." + worker.get("success", "unknown")
        if not elapsed.isdecimal() or int(elapsed) <= result.get(group, {}).get(
            "build_wall_ns", -1
        ):
            continue
        sample = {}
        # Pauses are nested within stage times. Never sum independent maxima.
        for label in ("worker", "patch costs", "delta scan", "handoff"):
            records = events.get(label, ())
            if len(records) != 1 or (label != "worker" and attempt is None):
                continue
            for stage in stages[label]:
                field = stage + "_ns"
                value = records[0].get(field, "")
                if value.isdecimal():
                    sample[field] = int(value)
        result[group] = sample
    return result


def delta_threshold_coverage(attempts):
    """Classify observed delta cost, without predicting full-rewrite time.

    Restrict the cut sweep to the same triggers and WAL floor as the
    policy. A lower cut may still be ineligible for other engine reasons.
    Never use this diagnostic in place of the matched policy comparison.
    """
    result = {}
    for (_, _, kind, attempt), events in attempts.items():
        names = ("start", "worker", "published", "handoff")
        if (
            kind != "delta"
            or not attempt
            or any(len(events.get(n, ())) != 1 for n in names)
        ):
            continue
        start, worker, pub, handoff = (events[n][0] for n in names)
        fields = (
            start.get("changed_scan_keys", ""),
            start.get("node_count", ""),
            start.get("wal_prefix_bytes", ""),
            worker.get("build_wall_ns", ""),
            pub.get("bytes", ""),
        )
        if (
            start.get("trigger") not in ("wal", "idle_wal", "acceleration")
            or worker.get("success") != "true"
            or start.get("broad_rewrite") != "false"
            or start.get("broad_eligible") not in ("true", "false")
            or not all(v.isdecimal() for v in fields)
            or pub.get("wal_prefix_bytes") != fields[2]
            or handoff.get("written_bytes") != fields[4]
        ):
            continue
        keys, nodes, prefix, wall, size = map(int, fields)
        if nodes <= 1 or prefix < 128 * 2**20 or not wall or not size:
            continue
        bucket = (
            ("eligible" if start["broad_eligible"] == "true" else "other_exclusion")
            if 4 * keys >= 3 * nodes
            else ("two_thirds_to_75" if 3 * keys >= 2 * nodes else "below_two_thirds")
        )
        if start["broad_eligible"] == "true" and bucket != "eligible":
            continue
        row = result.setdefault(
            bucket, {"count": 0, "build_ns": 0, "written_bytes": 0, "prefix_bytes": 0}
        )
        row["count"] += 1
        row["build_ns"] += wall
        row["written_bytes"] += size
        row["prefix_bytes"] += prefix
    return result


def published_patch_costs(attempts):
    """Join patch savings to the installed generation before dividing by cost."""
    result = {}
    for (_, _, kind, attempt), events in attempts.items():
        names = ("start", "worker", "patch costs", "published", "handoff")
        if (
            kind != "delta"
            or not attempt
            or any(len(events.get(n, ())) != 1 for n in names)
        ):
            continue
        start, worker, costs, pub, handoff = (events[n][0] for n in names)
        if worker.get("success") != "true" or not start.get("trigger"):
            continue
        labels = ("node", "quantized")
        fields = [
            name + "_" + suffix
            for name in labels
            for suffix in ("lookup_ns", "bases", "patches", "saved")
        ]
        values = [costs.get(k, "") for k in fields] + [
            pub.get(k, "")
            for k in ("bytes", "patched_value_bytes", "encoded_patch_bytes", "patches")
        ]
        if not all(v.isdecimal() for v in values) or pub.get("bytes") != handoff.get(
            "written_bytes"
        ):
            continue
        written, original, encoded, patches = map(int, values[-4:])
        if not written or encoded > original or encoded > written:
            continue
        counts = {k: int(costs[k]) for k in fields}
        if (
            sum(counts[n + "_saved"] for n in labels) != original - encoded
            or sum(counts[n + "_patches"] for n in labels) != patches
            or any(
                counts[n + "_patches"] > counts[n + "_bases"]
                or counts[n + "_saved"] < counts[n + "_patches"]
                or (not counts[n + "_patches"] and counts[n + "_saved"])
                for n in labels
            )
        ):
            continue
        row = result.setdefault(start["trigger"], {"count": 0, "segment_bytes": 0})
        row["count"] += 1
        row["segment_bytes"] += written
        for k, v in counts.items():
            row[k] = row.get(k, 0) + v
    for row in result.values():
        for name in ("node", "quantized"):
            saved = row[name + "_saved"]
            row[name + "_lookup_s_per_mib_saved"] = (
                row[name + "_lookup_ns"] / 1e9 * 2**20 / saved if saved else None
            )
    return result


def segment_output(attempts, direct, observed):
    """Count each finished segment once, even if its publication failed.

    Joins require attempt tags. A successful worker can also be a no-op.
    Hand-offs are evidence for installation, never additional file writes.
    """
    counts = Counter()
    completed = installed = direct_bytes = 0
    issues = set()
    for (_, _, _, tag), events in attempts.items():
        if not any(k in events for k in ("start", "worker", "handoff")):
            continue
        for event in ("start", "worker", "handoff"):
            counts[event] += len(events.get(event, ()))
        workers = events.get("worker", ())
        handoffs = events.get("handoff", ())
        if (
            not tag
            or len(workers) != 1
            or len(handoffs) > 1
            or len(events.get("start", ())) != 1
        ):
            issues.add("ambiguous_or_incomplete_attempt")
            continue
        worker = workers[0]
        size = worker.get("staged_bytes", "")
        if not size.isdecimal() or worker.get("success") not in ("true", "false"):
            issues.add("missing_worker_output")
            continue
        size = int(size)
        completed += size
        if handoffs:
            if (
                not size
                or worker["success"] != "true"
                or handoffs[0].get("written_bytes") != str(size)
            ):
                issues.add("handoff_mismatch")
                continue
            installed += size
    for item in direct:
        size = item.get("staged_bytes", "")
        if (
            not size.isdecimal()
            or not int(size)
            or item.get("installed") not in ("true", "false")
            or item.get("source") not in ("initial", "flatten")
        ):
            issues.add("invalid_direct_output")
            continue
        completed += int(size)
        direct_bytes += int(size)
        if item["installed"] == "true":
            installed += int(size)
            counts["direct_installed"] += 1
    if any(counts[k] != observed[k] for k in ("start", "worker", "handoff")):
        issues.add("untagged_events")
    if counts["handoff"] + counts["direct_installed"] != observed["install"]:
        issues.add("unmatched_installs")
    if not counts["worker"] and not direct:
        issues.add("no_segments_observed")
    return {
        "issues": sorted(issues),
        "completed_bytes": completed if not issues else None,
        "installed_bytes": installed if not issues else None,
        "unpublished_bytes": completed - installed if not issues else None,
        "direct_bytes": direct_bytes if not issues else None,
    }


def installed_worker_windows(attempts, observed, cuts):
    """Separate installed segment sizes from device counters and publication time.

    The guest clock brackets load through the final witness, then validation.
    Classify whole worker intervals only. An overlapping worker's segment
    cannot be prorated by time, especially when foreground queries pause it.
    """
    if cuts is None:
        return None
    begin, drain, validation = cuts
    if not all(type(t) is int for t in cuts) or not 0 < begin < drain <= validation:
        return {"unavailable": "missing or unordered guest samples"}
    groups = {}
    matched = 0
    for (_, _, kind, attempt), events in attempts.items():
        names = ("start", "worker", "published", "handoff")
        if not attempt or any(len(events.get(n, ())) != 1 for n in names):
            continue
        start, worker, pub, handoff = (events[n][0] for n in names)
        fields = [
            worker.get(name, "")
            for name in ("queue_ns", "admission_ns", "build_wall_ns")
        ]
        fields.extend(
            pub.get(name, "")
            for name in ("wal_prefix_bytes", "wal_tail_bytes", "bytes")
        )
        if (
            worker.get("success") != "true"
            or not all(v.isdecimal() for v in fields)
            or start.get("wal_prefix_bytes") != fields[3]
            or handoff.get("written_bytes") != fields[5]
            or worker.get("staged_bytes", fields[5]) != fields[5]
        ):
            continue
        queue, admission, duration, prefix, tail, size = map(int, fields)
        left = int(attempt.split("_")[0]) + queue + admission
        right = left + duration
        if not duration or not size:
            continue
        if right <= begin:
            phase = "before_load"
        elif left >= validation:
            phase = "after_validation"
        elif begin <= left and right <= drain:
            phase = "load_and_drain"
        elif drain <= left and right <= validation:
            phase = "validation"
        else:
            phase = "crosses_" + "_and_".join(
                name
                for name, cut in (
                    ("load_start", begin),
                    ("drain", drain),
                    ("validation_end", validation),
                )
                if left < cut < right
            )
        label = kind + "." + start.get("trigger", "unknown")
        row = groups.setdefault(phase, {}).setdefault(label, Counter())
        matched += 1
        row["count"] += 1
        row["build_ns"] += duration
        row["load_and_drain_overlap_ns"] += max(0, min(right, drain) - max(left, begin))
        row["validation_overlap_ns"] += max(
            0, min(right, validation) - max(left, drain)
        )
        row["segment_bytes"] += size
        row["prefix_bytes"] += prefix
        row["tail_bytes"] += tail
        # Policy threshold only. This does not establish a capacity stall.
        wal = prefix + tail
        row["prefix_plus_tail_ge_256_mib"] += int(wal >= 256 * 2**20)
        # The 256 MiB promotion threshold and 512 MiB format limit
        # have different consequences. Replay can continue after promotion.
        row["prefix_plus_tail_ge_512_mib"] += int(wal >= 512 * 2**20)
        row["peak_prefix_plus_tail_bytes"] = max(
            row["peak_prefix_plus_tail_bytes"], wal
        )
        if start.get("trigger") == "wal":
            # Sensitivity only. A delayed build can change the actual tail.
            row["below_full_threshold"] += int(prefix < 192 * 2**20)
            row["additional_promotions_at_fixed_tail"] += int(
                wal < 256 * 2**20 <= 192 * 2**20 + tail
            )
    return {
        "groups": groups,
        "matched": matched,
        "excluded_publications": observed["published"] - matched,
    }


def checkpoint_work(path, *, cuts=None):
    """Summarize worker attempts independently of published byte totals."""
    replay_pressure = []
    query_gap = []
    append_snapshot = []
    replay_paced = []
    worker_failures = Counter()
    direct_outputs = []
    observed = Counter()
    events = {
        "direct": (),
        "worker": (
            "queue",
            "admission",
            "build_wall",
            "build_thread_cpu",
            "build_pause",
            "write_pause",
            "query_pause",
            "query_quiet_pause",
            "query_active_pause",
            "read_queue_pause",
            "delta_open",
            "delta_append",
            "delta_finish",
            "readers_stage",
            "reader_open",
            "reader_blocks",
            "reader_latest",
            "reader_prior",
            "reader_scan",
            "reader_debt",
            "reader_pause",
        ),
        "staging": ("overlay", "topology", "scans", "directory", "sync", "total"),
        "delta scan": ("discovery", "source_begin", "rebuild"),
        "patch costs": ("node_lookup", "quantized_lookup", "encode"),
        "completion blockers": (
            "source_capture_overlap",
            "maintenance_capture_overlap",
            "rebase_stage",
            "first_attempt_delay",
        ),
        "handoff": ("completed_wait", "prepare", "install"),
        "install": ("readers", "rebase", "durable", "swap", "cleanup"),
    }
    attempts = {}
    blockers = {}
    shutdown_timeouts = []
    # Distinct storage owners can be draining concurrently. Pair close
    # markers only within one attempt, and discard open spans at a watchdog.
    closing = {}
    close_durations = {}
    invalid_closes = 0
    counts = {}
    rejected_sequences = Counter()
    stages = {}
    work = {}
    counted = {
        "worker": (
            "short_write_slices",
            "reader_captured_costs",
            "reader_resolved_costs",
            "reader_inherited_scans",
            "reader_prefix_segments",
            "reader_classic_prefix",
            "reader_latest_rows",
            "reader_prior_rows",
            "reader_hint_bytes",
        ),
        "staging": (
            "deferred_patches",
            "centroid_ranges",
            "centroid_calls",
            "centroid_hint_bytes",
            "scan_scalar_reads",
        ),
        "completion blockers": (
            "lock_deferrals",
            "during_source_capture",
            "first_attempt_sweep",
            "skipped_observations",
            "replay_prepared",
            "replay_install",
        ),
        "published": (
            "prefix_reserved",
            "prefix_used",
            "prefix_centroids",
            "prefix_scans",
            "node_reuse_hits",
            "node_reuse_peak_bytes",
            "deferred_patches",
            "bytes",
            "patches",
            "patched_value_bytes",
            "encoded_patch_bytes",
            "member_hints",
            "window_calls",
            "window_entries",
            "window_bytes",
            "window_warm",
            "edge_hint_bytes",
            "scan_edge_bytes",
            "scan_padding_bytes",
            "delta_prime_calls",
            "delta_prime_bytes",
            "delta_group_calls",
            "compact_hint_bytes",
            "directory_hint_bytes",
            "direct_node_bytes",
            "scan_plan_calls",
            "scan_plan_bytes",
            "page_plan_calls",
            "page_plan_bytes",
            "directory_plan_calls",
            "directory_plan_bytes",
            "trimmed_row_bytes",
            "repacked_leaves",
            "retained_row_base_bytes",
            "deferred_scan_build",
            "deferred_append_repack",
            "wal_prefix_bytes",
            "row_manifests",
            "row_debts",
        ),
        "delta scan": ("changed_leaves", "written_rows", "retained_manifests"),
        "patch costs": (
            "attempts",
            "hits",
            "hit_bytes",
            "node_bases",
            "node_hits",
            "node_patches",
            "node_saved",
            "quantized_bases",
            "quantized_patches",
            "quantized_saved",
        ),
    }
    with path.open(errors="replace") as lines:
        for line in lines:
            if (
                "dense posting checkpoint resumed " in line
                or "dense posting wide maintenance resumed " in line
            ):
                counts["wide_resumed"] = counts.get("wide_resumed", 0) + 1
            if "antfly_close phase=" in line and "close_id=" in line:
                event = re.search(
                    r"antfly_close phase=([a-z_]+) at_ns=(\d+) close_id=([1-9]\d*)\s*$",
                    line,
                )
                if not event:
                    invalid_closes += 1
                    continue
                phase, at, attempt = event.groups()
                now = int(at)
                previous = closing.pop(attempt, None)
                if phase == "begin":
                    invalid_closes += int(previous is not None)
                elif previous is None or now < previous[1]:
                    invalid_closes += 1
                    continue
                else:
                    close_durations.setdefault(previous[0], []).append(
                        (now - previous[1]) / 1e6
                    )
                if phase != "end":
                    closing[attempt] = (phase, now)
                continue
            if "graceful shutdown watchdog forcing exit" in line:
                fields = dict(re.findall(r"\b(\w+)=(\w+)", line))
                shutdown_timeouts.append(
                    {
                        "stage": fields.get("stage", "unknown"),
                        **{
                            key: int(fields[key])
                            for key in ("stage_ms", "timeout_ms")
                            if fields.get(key, "").isdecimal()
                        },
                    }
                )
                if closing:
                    at = fields.get("at_ns", "")
                    shutdown_timeouts[-1]["open_close_phases"] = [
                        {
                            "phase": phase,
                            "observed_ms": (int(at) - begin) / 1e6
                            if at.isdecimal() and int(at) >= begin
                            else None,
                        }
                        for phase, begin in sorted(closing.values())
                    ]
                    closing.clear()
            if "derived worker failed worker=" in line:
                # recordError reports a terminal worker failure. Keep it
                # separate from recoverable admission retries and discard
                # worker names, which can include application identifiers.
                failed = re.search(
                    r"derived worker failed worker=.* stage=([a-z_]+): ([A-Za-z0-9_]+)(?:\s|$)",
                    line,
                )
                worker_failures[".".join(failed.groups()) if failed else "unknown"] += 1
            if (
                "dense posting WAL publication failed before applied watermark" in line
                and "err=PostingWalTooLarge" in line
            ):
                counts["wal_capacity_rejection"] = (
                    counts.get("wal_capacity_rejection", 0) + 1
                )
                match = re.search(
                    r"\bindex=(\S+) sequence=(\d+)\s+err=PostingWalTooLarge(?:\s|$)",
                    line,
                )
                if match:
                    rejected_sequences[match.groups()] += 1
            if (
                "dense posting checkpoint build started " in line
                and "broad_rewrite=true" in line
            ):
                counts["broad_rewrite_started"] = (
                    counts.get("broad_rewrite_started", 0) + 1
                )
            if "dense posting WAL omitted superseded rows " in line:
                match = re.search(r"\bpayload_bytes=([1-9]\d*)(?=\s|$)", line)
                if match:
                    counts["omitted_row_payload_bytes"] = counts.get(
                        "omitted_row_payload_bytes", 0
                    ) + int(match[1])
                folded = re.search(r"\bfolded_runs=([1-9]\d*)(?=\s|$)", line)
                if match and folded:
                    counts["wal_folded_runs"] = counts.get("wal_folded_runs", 0) + int(
                        folded[1]
                    )
            if "dense append snapshot " in line:
                event = re.search(
                    r"dense append snapshot lag=[1-9]\d* at_ns=([1-9]\d*)(?=\s|$)", line
                )
                if event:
                    append_snapshot.append(int(event[1]))
            if "dense replay paced " in line:
                pace = re.search(
                    r"dense replay paced delay_ms=8 at_ns=([1-9]\d*)(?=\s|$)", line
                )
                if pace:
                    replay_paced.append(int(pace[1]))
            if "dense replay helpers " in line:
                match = re.search(
                    r"dense replay helpers foreground_limit=1 at_ns=([1-9]\d*)(?=\s|$)",
                    line,
                )
                if match:
                    replay_pressure.append(int(match[1]))
                gap = re.search(
                    r"dense replay helpers query_gap_limit=1 available=[23] at_ns=([1-9]\d*)(?=\s|$)",
                    line,
                )
                if gap:
                    query_gap.append(int(gap[1]))
            if re.search(r"dense split capture prefix rows=[1-9]\d*(?=\s|$)", line):
                counts["capture_prefix_reports"] = (
                    counts.get("capture_prefix_reports", 0) + 1
                )
            if "dense replay records persisted " in line:
                event = re.search(
                    r"dense replay records persisted records=([1-9]\d*) items=([1-9]\d*) forced=(true|false) checkpoint_yield=(true|false)(?=\s|$)",
                    line,
                )
                if event:
                    callbacks, items = int(event[1]), int(event[2])
                    lane = "forced" if event[3] == "true" else "background"
                    for field, value in (
                        ("publications", 1),
                        ("callbacks", callbacks),
                        ("items", items),
                        ("shared", int(callbacks > 1)),
                        ("handoffs", int(event[4] == "true")),
                    ):
                        key = f"record_{lane}_{field}"
                        counts[key] = counts.get(key, 0) + value
                else:
                    counts["invalid_record_publications"] = (
                        counts.get("invalid_record_publications", 0) + 1
                    )
            if "dense replay record boundaries " in line:
                fields = dict(re.findall(r"(\w+)=(\d+)(?=\s|$)", line))
                windows = int(fields.get("windows", 0))
                records = int(fields.get("records", 0))
                if 0 < records <= windows and int(fields.get("items", 0)) > 0:
                    counts["record_calls"] = counts.get("record_calls", 0) + 1
                    for key in ("windows", "records", "items", "apply_ns"):
                        if key in fields:
                            name = "record_" + key
                            counts[name] = counts.get(name, 0) + int(fields[key])
                else:
                    counts["invalid_record_calls"] = (
                        counts.get("invalid_record_calls", 0) + 1
                    )
            if "dense replay sliced apply " in line:
                fields = dict(re.findall(r"(\w+)=(\d+)(?=\s|$)", line))
                if (
                    2 <= int(fields.get("windows", 0)) <= 16
                    and int(fields.get("items", 0)) > 0
                ):
                    counts["sliced_calls"] = counts.get("sliced_calls", 0) + 1
                    for field in ("windows", "items", "collect_ns", "apply_ns"):
                        if field in fields:
                            key = "sliced_" + field
                            counts[key] = counts.get(key, 0) + int(fields[field])
            if "dense replay apply yield " in line:
                counts["apply_yields"] = counts.get("apply_yields", 0) + 1
            if "dense checkpoint replay headroom " in line:
                counts["headroom_blocked_builds"] = (
                    counts.get("headroom_blocked_builds", 0) + 1
                )
                # Hard rejection recovery is mandatory in both arms.
                # Legacy events without the marker cannot prove prediction.
                if (
                    "rejected=false" in line.split()
                    and "rejected=true" not in line.split()
                ):
                    counts["headroom_predictive"] = (
                        counts.get("headroom_predictive", 0) + 1
                    )
                for key in ("rejected", "completed"):
                    if f"{key}=true" in line.split():
                        event = "headroom_" + key
                        counts[event] = counts.get(event, 0) + 1
            _, marker, body = line.partition("dense checkpoint ")
            if not marker:
                _, marker, body = line.partition("dense posting checkpoint ")
                if not marker:
                    continue
            name = next(
                (k for k in (*events, "published") if body.startswith(k + " ")), None
            )
            if body.startswith("resumed "):
                name = "resumed"
            if body.startswith("build started "):
                name = "start"
            if not name:
                continue
            fields = dict(re.findall(r"\b(\w+)=(\w+)", body))
            if name == "worker" and "query_quiet_pause_ns" in fields:
                total = fields.get("query_pause_ns", "")
                quiet = fields["query_quiet_pause_ns"]
                check(
                    total.isdecimal()
                    and quiet.isdecimal()
                    and int(quiet) <= int(total),
                    "invalid checkpoint quiet interval",
                )
                # Derive before grouping. A historical worker may lack the
                # subset and independent maxima may describe different jobs.
                fields["query_active_pause_ns"] = str(int(total) - int(quiet))
            observed[name] += 1
            if name == "direct":
                direct_outputs.append(fields)
            if name in (
                "start",
                "resumed",
                "worker",
                "handoff",
                "published",
                "staging",
                "delta scan",
                "patch costs",
            ):
                key = checkpoint_key(fields)
                if key is not None:
                    attempts.setdefault(key, {}).setdefault(name, []).append(fields)
            if name == "completion blockers":
                key = (fields.get("generation"), fields.get("attempt"))
                blockers.setdefault(key, []).append(fields)
            if name == "start":
                continue
            if name == "published" and (
                "delta_prime_calls" in fields
                or "delta_prime_bytes" in fields
                or "delta_group_calls" in fields
            ):
                calls = fields.get("delta_prime_calls", "")
                size = fields.get("delta_prime_bytes", "")
                grouped = fields.get("delta_group_calls", "0")
                if not (
                    calls.isdecimal()
                    and size.isdecimal()
                    and grouped.isdecimal()
                    and int(grouped) <= int(calls)
                    and (
                        int(calls) == int(size) == 0
                        or fields.get("kind") == "delta"
                        and 0 < int(calls) <= int(size) <= int(calls) * 256 * 1024
                    )
                ):
                    counts["invalid_delta_prime"] = (
                        counts.get("invalid_delta_prime", 0) + 1
                    )
            prefix_fields = (
                "prefix_reserved",
                "prefix_used",
                "prefix_centroids",
                "prefix_scans",
            )
            prefix_hit = False
            compact = "prefix_compact" in fields
            if name == "published" and (
                compact or any(k in fields for k in prefix_fields)
            ):
                if compact:
                    counts["member_attempts"] = counts.get("member_attempts", 0) + 1
                counts["prefix_attempts"] = counts.get("prefix_attempts", 0) + 1
                reserved, used, centroids, scans = (
                    int(fields[k]) if fields.get(k, "").isdecimal() else -1
                    for k in prefix_fields
                )
                if (
                    fields.get("kind") != "full"
                    or not 0 < reserved <= 32 * 1024**2
                    or not 0 <= used <= reserved
                    or (compact and fields["prefix_compact"] != "1")
                    or not 0 <= centroids <= (reserved if compact else used) // 12
                    or not 0 <= scans <= (used // 13 if compact else centroids)
                ):
                    counts["invalid_prefix"] = counts.get("invalid_prefix", 0) + 1
                else:
                    prefix_hit = scans > 0
            centroid_fields = (
                "centroid_ranges",
                "centroid_calls",
                "centroid_hint_bytes",
            )
            if name == "published" and any(k in fields for k in centroid_fields):
                counts["centroid_attempts"] = counts.get("centroid_attempts", 0) + 1
                ranges, calls, size = (fields.get(k, "") for k in centroid_fields)
                if not (
                    fields.get("kind") == "full"
                    and all(x.isdecimal() for x in (ranges, calls, size))
                    and int(ranges) >= max(1, int(calls))
                    and int(calls) * 8192 <= int(size) <= int(calls) * 1048576
                    and int(size) % 4096 == 0
                ):
                    counts["invalid_centroid_plan"] = (
                        counts.get("invalid_centroid_plan", 0) + 1
                    )
            if name == "published" and fields.get("kind") == "delta":
                edge = fields.get("edge_hint_bytes", "")
                if edge.isdecimal() and int(edge) > 32 * 1024**2:
                    selected = fields.get("scan_edge_bytes", "")
                    planned = fields.get("page_plan_calls", "")
                    if (
                        selected.isdecimal()
                        and 32 * 1024**2 < int(selected) <= int(edge) <= 40 * 1024**2
                        and planned.isdecimal()
                        and int(planned) > 0
                    ):
                        counts["extended_delta_edges"] = (
                            counts.get("extended_delta_edges", 0) + 1
                        )
                    elif (
                        not selected.isdecimal()
                        or int(selected) > int(edge)
                        or int(edge) > 40 * 1024**2
                    ):
                        counts["invalid_extended_edges"] = (
                            counts.get("invalid_extended_edges", 0) + 1
                        )
            if name == "published" and fields.get("kind") == "full":
                if all(
                    fields.get(k, "").isdecimal() and int(fields[k]) > 0
                    for k in (
                        "deferred_patches",
                        "scan_plan_calls",
                        "page_plan_calls",
                        "directory_plan_calls",
                    )
                ):
                    if prefix_hit and compact and scans > centroids > 0:
                        counts["member_extensions"] = (
                            counts.get("member_extensions", 0) + 1
                        )
                    if prefix_hit:
                        counts["prefix_plans"] = counts.get("prefix_plans", 0) + 1
                    counts["combined_full_plans"] = (
                        counts.get("combined_full_plans", 0) + 1
                    )
                    if (
                        fields.get("scan_input_ranges", "").isdecimal()
                        and int(fields["scan_input_ranges"]) > 0
                    ):
                        counts["scan_input_plans"] = (
                            counts.get("scan_input_plans", 0) + 1
                        )
                        if (
                            fields.get("centroid_calls", "").isdecimal()
                            and int(fields["centroid_calls"]) > 0
                        ):
                            counts["centroid_plans"] = (
                                counts.get("centroid_plans", 0) + 1
                            )
                values = [
                    fields.get("window_" + key, "0")
                    for key in ("calls", "entries", "bytes")
                ]
                if any(v != "0" for v in values):
                    patches = fields.get("deferred_patches", "")
                    if not (
                        all(v.isdecimal() for v in values)
                        and patches.isdecimal()
                        and 0 < int(values[0]) <= int(values[1]) <= int(patches)
                        and int(values[1]) <= 129 * int(values[0])
                        and int(values[1]) <= int(values[2]) <= int(values[0]) * 1024**2
                    ):
                        counts["invalid_scan_window"] = (
                            counts.get("invalid_scan_window", 0) + 1
                        )
            if name == "published" and (
                "scan_plan_calls" in fields or "scan_plan_bytes" in fields
            ):
                calls = fields.get("scan_plan_calls", "")
                size = fields.get("scan_plan_bytes", "")
                patches = fields.get("deferred_patches", "")
                if not (
                    fields.get("kind") == "full"
                    and patches.isdecimal()
                    and int(patches) > 0
                    and calls.isdecimal()
                    and size.isdecimal()
                    and 0 < int(calls) * 8192 <= int(size) <= int(calls) * 1024**2
                    and int(size) % 4096 == 0
                ):
                    counts["invalid_scan_plan"] = counts.get("invalid_scan_plan", 0) + 1
            if name == "published" and (
                "page_plan_calls" in fields or "page_plan_bytes" in fields
            ):
                calls = fields.get("page_plan_calls", "")
                size = fields.get("page_plan_bytes", "")
                if not (
                    calls.isdecimal()
                    and size.isdecimal()
                    and (
                        int(calls) == int(size) == 0
                        or fields.get("kind") == "delta"
                        and 0 < int(calls) <= int(size) <= int(calls) * 1024**2
                        or fields.get("kind") == "full"
                        and 0 < int(calls) * 8192 <= int(size) <= int(calls) * 1024**2
                        and int(size) % 4096 == 0
                    )
                ):
                    counts["invalid_page_plan"] = counts.get("invalid_page_plan", 0) + 1
            if name == "published" and (
                "directory_plan_calls" in fields or "directory_plan_bytes" in fields
            ):
                calls = fields.get("directory_plan_calls", "")
                size = fields.get("directory_plan_bytes", "")
                if not (
                    calls.isdecimal()
                    and size.isdecimal()
                    and (
                        int(calls) == int(size) == 0
                        or fields.get("kind") == "full"
                        and 0
                        < int(calls) * 8192
                        <= int(size)
                        <= int(calls) * 256 * 1024
                        and int(size) % 4096 == 0
                    )
                ):
                    counts["invalid_directory_plan"] = (
                        counts.get("invalid_directory_plan", 0) + 1
                    )
            if name == "published" and fields.get("direct_node_bytes", "0") != "0":
                direct = fields["direct_node_bytes"]
                wal = fields.get("wal_prefix_bytes", "")
                if not (
                    fields.get("kind") == "delta"
                    and direct.isdecimal()
                    and wal.isdecimal()
                    and 0 < int(direct) <= min(64 * 1024 * 1024, int(wal) // 16)
                ):
                    counts["invalid_node_budget"] = (
                        counts.get("invalid_node_budget", 0) + 1
                    )
            if name == "worker":
                name_key = ".".join(
                    (
                        name,
                        fields.get("kind", "unknown"),
                        fields.get("success", "unknown"),
                    )
                )
            elif name == "published":
                name_key = name + "." + fields.get("kind", "unknown")
            elif name in ("install", "staging") and fields.get("sequence") == "0":
                name_key = name + ".sequence_zero"
            else:
                name_key = name
            counts[name_key] = counts.get(name_key, 0) + 1
            # Keep aggregate handoff timings for older comparisons. A single
            # handoff carries its own kind, wait and bytes, so concurrent
            # indexes need no log joins on non-unique generation numbers.
            handoff = None
            if name == "handoff" and fields.get("kind") in (
                "full",
                "delta",
                "compact_deltas",
            ):
                handoff = "handoff." + fields["kind"]
                counts[handoff] = counts.get(handoff, 0) + 1
                for field in ("written_bytes", "retained_bytes"):
                    value = fields.get(field, "")
                    if value.isdecimal():
                        work.setdefault(handoff + "." + field, []).append(int(value))
            for field in counted.get(name, ()):
                value = fields.get(field, "")
                if value.isdecimal():
                    work.setdefault(name_key + "." + field, []).append(int(value))
            # The existing topology interval includes the centroid writer.
            # Split only when both endpoints belong to this staging record.
            if name == "staging" and "centroid_ns" in fields:
                total, part = fields.get("topology_ns", ""), fields["centroid_ns"]
                check(
                    total.isdecimal() and part.isdecimal() and int(part) <= int(total),
                    "invalid centroid interval",
                )
                stages.setdefault(name_key + ".centroid", []).append(int(part) / 1e6)
                stages.setdefault(name_key + ".topology_excluding_centroid", []).append(
                    (int(total) - int(part)) / 1e6
                )
            if name == "staging" and any(
                key in fields
                for key in (
                    "scan_node_ns",
                    "scan_projection_ns",
                    "scan_private_ns",
                    "scan_logical_ns",
                    "scan_scalar_reads",
                )
            ):
                # Only subtract disjoint wall intervals from this same event.
                # Old binaries report the inclusive scan time alone.
                parts = ("scan_node", "scan_projection", "scan_logical", "scan_private")
                check(
                    fields.get("scans_ns", "").isdecimal()
                    and fields.get("scan_scalar_reads", "").isdecimal()
                    and all(fields.get(key + "_ns", "").isdecimal() for key in parts),
                    "incomplete scan timing",
                )
                remainder = int(fields["scans_ns"])
                for key in parts:
                    value = int(fields[key + "_ns"])
                    remainder -= value
                    stages.setdefault(name_key + "." + key, []).append(value / 1e6)
                check(remainder >= 0, "overlapping scan timing")
                stages.setdefault(name_key + ".scan_other", []).append(remainder / 1e6)
            for stage in events.get(name, ()):
                value = fields.get(stage + "_ns", "")
                if value.isdecimal():
                    ms = int(value) / 1e6
                    stages.setdefault(name_key + "." + stage, []).append(ms)
                    if handoff:
                        stages.setdefault(handoff + "." + stage, []).append(ms)
    return {
        "events": counts,
        # Each failed publication is a retry opportunity. Aggregate across
        # owners without exporting index names or individual sequence IDs.
        "wal_rejections": {
            "total": counts.get("wal_capacity_rejection", 0),
            "unattributed": counts.get("wal_capacity_rejection", 0)
            - sum(rejected_sequences.values()),
            "distinct_index_sequences": len(rejected_sequences),
            "repeated": sum(rejected_sequences.values()) - len(rejected_sequences),
            "most_at_one_index_sequence": max(rejected_sequences.values(), default=0),
        },
        "segment_output": segment_output(attempts, direct_outputs, observed),
        "installed_worker_windows": installed_worker_windows(attempts, observed, cuts),
        "replay_pressure_ns": replay_pressure,
        "query_gap_ns": query_gap,
        "append_snapshot_ns": append_snapshot,
        "replay_paced_ns": replay_paced,
        "derived_worker_failures": dict(worker_failures),
        "watchdog_exits": shutdown_timeouts,
        "close_phases_ms": {
            phase: {"count": len(values), "max": max(values), "total": sum(values)}
            for phase, values in close_durations.items()
        },
        "invalid_close_events": invalid_closes,
        "unfinished_close_attempts": len(closing),
        "successful_workers_without_handoff": sum(
            1
            for key, events in attempts.items()
            if key[-1]
            and len(events.get("worker", ())) == 1
            and events["worker"][0].get("success") == "true"
            and not events.get("handoff")
        ),
        "longest_builds_ns": longest_builds(attempts, events),
        "publication_costs": publication_costs(attempts, blockers),
        "retired_delta_scans": retired_delta_scans(attempts),
        "published_patch_costs": published_patch_costs(attempts),
        "delta_threshold_coverage": delta_threshold_coverage(attempts),
        "matched_layouts": checkpoint_layouts(attempts),
        "recovered_prefixes": recovered_checkpoint_prefixes(attempts),
        "resumed_layouts": checkpoint_layouts(attempts, resumed_only=True),
        "reopened_layouts": checkpoint_layouts(
            attempts, resumed_only=True, reopened_only=True
        ),
        "resumed_obsolete_layouts": checkpoint_layouts(
            attempts, resumed_only=True, obsolete_only=True
        ),
        "matched_row_layouts": checkpoint_layouts(
            attempts, by_trigger=True, rows_only=True
        ),
        "layouts_by_trigger_depth": checkpoint_layouts(attempts, by_trigger=True),
        "broad_eligible_layouts": checkpoint_layouts(attempts, broad_only=True),
        "resumed_broad_layouts": checkpoint_layouts(
            attempts, broad_only=True, resumed_only=True
        ),
        "flat_base_layouts": checkpoint_layouts(attempts, flat_only=True),
        "work": {
            k: dict(samples=len(v), total=sum(v), **summary(v)) for k, v in work.items()
        },
        "stages_ms": {
            k: dict(samples=len(v), total=sum(v), **summary(v))
            for k, v in stages.items()
        },
    }


def effort_query_order(raw, order):
    """Restore the original query positions in legacy pass-ordered receipts."""
    if order == "query_v1":
        return raw
    if order != "pass_v0":
        raise ValueError("unknown effort sample order")
    # Legacy writers appended each effort's results as they executed
    # (turn, query) with effort index (turn + query) % 3.
    result = {}
    for j, key in enumerate(("0.50", "0.55", "0.60")):
        rows = raw[key]
        positions = [
            i for turn in range(3) for i in range((j - turn) % 3, len(rows), 3)
        ]
        aligned = [None] * len(rows)
        for i, row in zip(positions, rows, strict=True):
            aligned[i] = row
        result[key] = aligned
    return result


def replacement_drift(base, trial):
    """Count changes at default effort without exporting per-query digests."""
    a, b = base["_ranking_proof"], trial["_ranking_proof"]
    pairs = list(zip(a["before"], b["before"], a["after"], b["after"], strict=True))
    check(bool(pairs), "empty replacement comparison")
    out = {
        "queries": len(pairs),
        "stable_in_both_but_different": sum(
            x == u and y == v and x != y for x, y, u, v in pairs
        ),
        "changed_on_either_restart": sum(x != u or y != v for x, y, u, v in pairs),
    }
    # The default-effort sweep runs after restart. Counts at other efforts
    # cannot be joined to these digests.
    if "_default_hits" in base and "_default_hits" in trial:
        aligned = list(
            zip(pairs, base["_default_hits"], trial["_default_hits"], strict=True)
        )
        check(
            all(u != v or left == right for (_, _, u, v), left, right in aligned),
            "same ordered results have different hit counts",
        )
        for j, label in enumerate(("recall_at_10", "recall_at_100")):
            changes = [right[j] - left[j] for _, left, right in aligned]
            out[label] = {
                "gained": sum(d > 0 for d in changes),
                "lost": sum(d < 0 for d in changes),
                "net_hits": sum(changes),
                "min_hit_delta": min(changes),
                "max_hit_delta": max(changes),
            }
        out["different_ordered_results_equal_hit_counts"] = sum(
            u != v and left == right for (_, _, u, v), left, right in aligned
        )
    return out


def paired_effort(raw):
    """Resample whole query pairs, keeping the same draws for both cutoffs."""
    import numpy as np

    out = {}
    for low, high in (("0.50", "0.55"), ("0.50", "0.60"), ("0.55", "0.60")):
        pairs = list(zip(raw[low], raw[high], strict=True))
        if not pairs:
            raise ValueError("empty effort pair")
        delta = np.array(
            [[b[1] - a[1], b[2] - a[2]] for a, b in pairs], dtype=np.float64
        )
        delta *= [10, 1]  # percentage points at 10 and 100
        latency = np.array([[a[0], b[0]] for a, b in pairs], dtype=np.float64)
        rank = math.ceil(len(pairs) * 0.95) - 1

        def costs(batch, rank=rank):
            # Compare the two marginal nearest-rank p95s, not p95 of paired deltas.
            p95 = np.partition(batch, rank, axis=1)[:, rank, :]
            total = batch.sum(axis=1)
            return (
                np.column_stack(
                    (p95[:, 1] / p95[:, 0] - 1, total[:, 0] / total[:, 1] - 1)
                )
                * 100
            )

        observed = costs(latency[None])[0]
        rng = np.random.default_rng(104729)
        means = np.empty((10000, 2))
        changes = np.empty_like(means)
        for start in range(0, len(means), 100):
            draw = rng.integers(len(pairs), size=(100, len(pairs)))
            means[start : start + 100] = delta[draw].mean(axis=1)
            changes[start : start + 100] = costs(latency[draw])
        bounds = np.quantile(means, [0.025, 0.975], axis=0)
        out[f"{high}_minus_{low}"] = {
            cutoff: {
                "delta_pp": float(delta[:, j].mean()),
                "ci95_pp": bounds[:, j].tolist(),
                "improved": int((delta[:, j] > 0).sum()),
                "regressed": int((delta[:, j] < 0).sum()),
            }
            for j, cutoff in enumerate(("recall_at_10", "recall_at_100"))
        }
        cost_bounds = np.quantile(changes, [0.025, 0.975], axis=0)
        for j, metric in enumerate(("p95_ms", "serial_query_per_s")):
            out[f"{high}_minus_{low}"][metric] = {
                "change_pct": float(observed[j]),
                "ci95_pct": cost_bounds[:, j].tolist(),
            }
    return out


def inserted(r):
    check(type(r["rows"]) is int and r["rows"] > 0, "invalid rows")
    prefix = r.get("initial_rows", 0)
    if r.get("replay_probe"):
        check(
            r.get("diagnostic_only") is True
            and r.get("complete") is False
            and prefix == 1_000_000
            and r["rows"] in REPLAY_ROWS
            and r.get("probe_queries") == REPLAY_QUERIES
            and r.get("batch") == 128
            and r.get("seed_sha256")
            and r.get("oracle_sha256")
            and r.get("async_witness") is True
            and not r.get("trace_inserts"),
            "invalid replay probe boundary",
        )
        return r["rows"] - prefix
    if prefix:
        check(
            prefix == 1_000_000
            and r["rows"] == 1_250_000
            and bool(r.get("seed_sha256")),
            "invalid seed boundary",
        )
    else:
        check(not r.get("seed_sha256"), "unexpected seed digest")
    return r["rows"] - prefix


def tail_window(r, samples, writes):
    """Use the driver's batch-aligned final 250K rows and scheduled slots."""
    rows, batch = inserted(r), r["batch"]
    if rows <= 250000:
        return None
    first = (rows - 250000) // batch
    count = rows - first * batch
    check(count == r["tail_rows"], "misaligned tail window")
    rate = r["tail_rows_per_s"]
    check(math.isfinite(rate) and rate > 0, "invalid tail rate")
    seconds = count / rate
    end = r["ingestion_s"]
    start = end - seconds
    tail = writes[first:]
    check(
        start >= -1e-6 and sum(tail) / 1000 <= seconds + 1e-6,
        "inconsistent tail duration",
    )
    slots = [s for s in samples if start <= s["i"] * 0.5 < end]
    return {
        "seconds": seconds,
        "write_batches": len(tail),
        "writes_ms": summary(tail),
        "arrivals": len(slots),
        "skips": sum("skip" in s for s in slots),
        "errors": sum("error" in s for s in slots),
        "serving_ms": summary([s["ms"] for s in slots if "ms" in s]),
    }


def ingestion_windows(path, device, baseline, samples, initial_rows=0):
    """Associate guest counters with scheduled arrivals, never completion order."""
    from collections import Counter

    by_slot = sorted(samples, key=lambda r: r["i"])
    windows = {}
    latencies = {}
    previous = baseline
    begin = 0.0
    rows = initial_rows
    cursor = 0
    with path.open() as stream:
        for rec in map(json.loads, stream):
            if rec["table"] != "replacement" or rec.get("phase") == "drain":
                continue
            end = rec["elapsed"]
            check(
                math.isfinite(end) and end > begin and rec["rows"] > rows,
                "nonmonotonic ingestion sample",
            )
            delta = device_difference(previous, rec["system"]).get(device)
            if delta is None:
                # Never attribute a multi-interval delta to only one window.
                return None
            start = cursor
            while cursor < len(by_slot) and by_slot[cursor]["i"] * 0.5 < end:
                cursor += 1
            arrivals = by_slot[start:cursor]
            missed = Counter(
                s.get("reason", "unknown") for s in arrivals if "skip" in s
            )
            errors = sum("error" in s for s in arrivals)
            group = "interrupted" if errors or missed else "served"
            stats = windows.setdefault(group, Counter())
            stats.update(delta)
            stats.update(
                windows=1,
                seconds=end - begin,
                inserted=rec["rows"] - rows,
                arrivals=len(arrivals),
                errors=errors,
                skips=sum(missed.values()),
                client_limit=missed["client_limit"],
                scheduler_late=missed["scheduler_late"],
            )
            latencies.setdefault(group, []).extend(
                s["ms"] for s in arrivals if "ms" in s
            )
            previous, begin, rows = rec["system"], end, rec["rows"]
    result = {}
    for group, stats in windows.items():
        result[group] = {
            **stats,
            "serving_ms": summary(latencies[group]),
            "rows_per_s": stats["inserted"] / stats["seconds"],
            "read_iops": stats["rios"] / stats["seconds"],
            "write_iops": stats["wios"] / stats["seconds"],
            "bytes_per_read": stats["rbytes"] / stats["rios"]
            if stats["rios"]
            else None,
            "written_bytes_per_row": stats["wbytes"] / stats["inserted"],
        }
    return result


def checkpoint_intervals(
    root, *, repacks=None, attempts=None, reader_blocks=None, classified=None
):
    # Queue, admission and worker times share the container's CLOCK_MONOTONIC.
    # Retain failed builds as real competing work. Never infer an end time
    # from the eventual publication or a sample of the searchable frontier.
    intervals = []
    starts = {}
    workers = set()
    published = {}
    successful = {}
    with (root / "server.log").open(errors="replace") as stream:
        for line in stream:
            if repacks is not None and "dense posting checkpoint published " in line:
                event = dict(re.findall(r"\b(\w+)=(\w+)", line))
                key = checkpoint_key(event)
                if key and key[-1]:
                    # Never credit an untagged retry or an ambiguous publication.
                    count = event.get("repacked_leaves", "")
                    published[key] = (
                        int(count) if key not in published and count.isdecimal() else 0
                    )
                continue
            start = "dense posting checkpoint build started " in line
            if not start and "dense checkpoint worker " not in line:
                continue
            event = dict(re.findall(r"\b(\w+)=(\w+)", line))
            key = checkpoint_key(event)
            if not key or not key[-1]:
                return {"unavailable": "untimed checkpoint"}
            if start:
                if key in starts:
                    return {"unavailable": "ambiguous checkpoint"}
                starts[key] = event
                continue
            if key in workers:
                return {"unavailable": "ambiguous checkpoint"}
            workers.add(key)
            if not all(
                event.get(field, "").isdigit()
                for field in ("queue_ns", "admission_ns", "build_wall_ns")
            ):
                return {"unavailable": "incomplete worker timing"}
            queued = int(key[-1].split("_")[0])
            admitted = queued + int(event["queue_ns"]) + int(event["admission_ns"])
            intervals.append((admitted, admitted + int(event["build_wall_ns"])))
            if classified is not None:
                trigger = starts.get(key, {}).get("trigger", "unknown")
                classified.append(
                    (*intervals[-1], event.get("kind", "unknown") + "." + trigger)
                )
            if (
                reader_blocks is not None
                and event.get("reader_blocks_start_ns", "null") != "null"
            ):
                start_ns = event["reader_blocks_start_ns"]
                span_ns = event.get("reader_blocks_ns", "")
                if not start_ns.isdigit() or not span_ns.isdigit() or key not in starts:
                    return {"unavailable": "incomplete reader block timing"}
                begin = int(start_ns)
                end = begin + int(span_ns)
                if not admitted <= begin <= end <= intervals[-1][1]:
                    return {"unavailable": "invalid reader block timing"}
                reader_blocks.append((begin, end))
            if attempts is not None:
                if key not in starts:
                    return {"unavailable": "unmatched worker"}
                attempts.append((*intervals[-1], starts[key], event.get("success")))
            if repacks is not None and event.get("success") == "true":
                successful[key] = intervals[-1]
    if starts.keys() - workers:
        return {"unavailable": "incomplete checkpoint"}
    if repacks is not None:
        repacks.extend(
            sorted(
                (*span, published[key])
                for key, span in successful.items()
                if key in starts and published.get(key, 0) > 0
            )
        )
    merged = []
    for start, end in sorted(intervals):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))

    return merged


def witness_exposure(records, ordered, ingestion_s):
    """Bracket replacement vector probes on the driver's monotonic clock."""
    probes = []
    proven = set()
    kinds = []
    exposure = {"ingestion": {}, "drain": {}}

    prior = {"ingestion": {}, "drain": {}}

    def bucket(due, groups=exposure):
        return groups["ingestion" if due < ingestion_s else "drain"]

    for rec in records:
        if rec.get("witness_scheduled") and "witness_s" not in rec:
            return None
        times = rec.get("witness_s", rec.get("observation_s", {}))
        if "vector_probe" not in times:
            if "probe" in rec:
                return None
            continue
        start, stop = times["vector_probe"]
        check(
            0 <= start <= stop < math.inf and (not probes or probes[-1][1] <= start),
            "invalid probe timeline",
        )
        # The witness lane is serial. A prior positive for this exact
        # row is known before the next dispatch. A repeat can still expose
        # a visibility regression, so retain its outcome separately.
        p = rec.get("probe") or {}
        row = p.get("row")
        kind = "unknown"
        if type(row) is int and row > 0:
            kind = "repeat" if row in proven else "unconfirmed"
            if p.get("rank") == 1 and p.get("term") is True:
                proven.add(row)
        stats = bucket(start, prior).setdefault(kind, Counter())
        stats["started"] += 1
        if "vector_error" in p:
            stats["vector_errors"] += 1
        elif "rank" in p:
            stats[
                "missing_from_top_ten"
                if p["rank"] is None
                else "rank_one"
                if p["rank"] == 1
                else "other_rank"
            ] += 1
        if "text_error" in p:
            stats["text_errors"] += 1
        elif p.get("term") is False:
            stats["lexical_misses"] += 1
        if start < stop:
            probes.append((start, stop))
            kinds.append(kind)
            # Split elapsed time at the final acknowledgement, even when
            # a previous ingestion sample dispatched the probe.
            for left, right in (
                (start, min(stop, ingestion_s)),
                (max(start, ingestion_s), stop),
            ):
                if left < right:
                    phase = bucket(left, prior).setdefault(kind, Counter())
                    phase["vector_seconds"] += right - left
    if not probes:
        return None
    starts = [a for a, _ in probes]
    ends = [b for _, b in probes]
    for item in ordered:
        due = item["i"] * 0.5
        i = bisect_right(starts, due) - 1
        key = "during" if i >= 0 and due < ends[i] else "outside"
        if key == "during":
            detail = bucket(due, prior)[kinds[i]]
            detail["arrivals"] += 1
            detail["skips"] += int("skip" in item)
        counts = bucket(due).setdefault(key, Counter())
        counts["arrivals"] += 1
        counts["skips"] += int("skip" in item)
        counts["errors"] += int("error" in item)

    def occupied(due, state, first, last, instant):
        # The skip decision can be later than the scheduled slot. A
        # recently ended probe may have overlapped an occupied request.
        i = bisect_right(starts, instant) - 1
        if i < 0 or ends[i] <= first:
            label = "no_overlap"
        elif instant >= ends[i]:
            label = "ended_before_decision"
        elif starts[i] > last:
            label = "all_started_before_probe"
        elif starts[i] <= first:
            label = "all_started_during_probe"
        else:
            label = "mixed_starts"
        by_state = bucket(due).setdefault("occupied", {})
        by_state.setdefault(state, Counter())[label] += 1

    return exposure, occupied, prior


def saturated_slots(
    ordered, classify, occupied=None, worker_label=None, *, dispatch_label=None
):
    """Classify the full occupied interval up to each client-limit decision.

    Interpret occupancy only when all eight successful intervals are known.
    A future that was queued, errored or completed while the driver checked
    its peers cannot be assumed to have been blocked on server work.
    """
    active = []
    counts = Counter()
    windows = {}
    # Count each completed request once, even if it spans many decisions
    # or crosses checkpoint boundaries. Never weight profiles by duration.
    requests = {}
    simultaneous = {}
    cohorts = {}
    prior_members = None
    previous_skip = None
    streak = 0
    for item in ordered:
        due = item["i"] * 0.5
        active = [row for row in active if row[1] > due]
        if "ms" in item and "dispatch_ms" in item:
            dispatch, finish = item["dispatch_ms"], item["ms"]
            check(0 <= dispatch <= finish < math.inf, "invalid occupied interval")
            switch = item.get("lexical_start_ms")
            if switch is not None:
                check(
                    item["i"] % 8 == 0 and dispatch <= switch <= finish,
                    "invalid lexical boundary",
                )
            active.append(
                (
                    due + dispatch / 1000,
                    due + finish / 1000,
                    due + switch / 1000 if switch is not None else None,
                    item["i"] % 8 == 0,
                    item,
                )
            )
            continue
        if "skip" not in item or item.get("reason") != "client_limit":
            continue
        counts["client_limit"] += 1
        streak = streak + 1 if previous_skip == item["i"] - 1 else 1
        previous_skip = item["i"]
        counts["runs"] += int(streak == 1)
        counts["longest_run_slots"] = max(counts["longest_run_slots"], streak)
        lag = item.get("lag_ms")
        if item.get("pending") != 8 or lag is None or not 0 <= lag < 500:
            counts["unresolved"] += 1
            continue
        instant = due + lag / 1000
        busy = [row for row in active if row[0] <= instant < row[1]]
        if len(busy) != 8:
            counts["unresolved"] += 1
            continue
        starts = [row[0] for row in busy]
        if dispatch_label is not None:
            # Eight known occupants cannot reappear as a set after any of
            # them finishes. Separate repeated misses from new cohorts.
            members = tuple(row[4]["i"] for row in busy)
            first, last = min(starts), max(starts)
            onset = dispatch_label(first, first)
            filled = dispatch_label(last, last)
            bucket = cohorts.setdefault(onset, {}).setdefault(filled, Counter())
            bucket["skips"] += 1
            if members != prior_members:
                prior_members = members
                finishes = [row[1] for row in busy]
                bucket["sets"] += 1
                bucket["finish_within_one_slot"] += int(
                    max(finishes) - min(finishes) <= 0.5
                )
                bucket["dispatch_span_over_four_s"] += int(last - first > 4)
                bucket["dense_only"] += int(all(not row[3] for row in busy))
        # Distinguish the full history of the oldest outstanding request
        # from the interval when all eight lanes were actually occupied.
        # A single straggler may predate a worker that brackets saturation.
        if worker_label is not None:
            newest = max(starts)
            label = worker_label(newest, instant)
            detail = simultaneous.setdefault(label, Counter())
            detail["skips"] += 1
            detail["max_all_busy_ms"] = max(
                detail["max_all_busy_ms"], (instant - newest) * 1000
            )
            detail["max_oldest_ms"] = max(
                detail["max_oldest_ms"], (instant - min(starts)) * 1000
            )
            detail["all_dense"] += int(
                all(
                    not lexical or (switch is not None and switch > instant)
                    for _, _, switch, lexical, _ in busy
                )
            )
        state, _, _ = classify(min(starts), instant)
        if occupied is not None:
            occupied(due, state, min(starts), max(starts), instant)
        bucket = windows.setdefault(state, Counter())
        bucket["skips"] += 1
        bucket["all_eight_over_four_s"] += int(instant - max(starts) >= 4)
        for _, _, switch, lexical, request in busy:
            requests[request["i"]] = request
            if lexical and switch is None:
                bucket["unknown_slot_observations"] += 1
            elif switch is not None and switch <= instant:
                bucket["lexical_slot_observations"] += 1
            else:
                bucket["dense_slot_observations"] += 1
    result = {"counts": counts, "intervals": windows}
    if cohorts:
        result["oldest_to_newest_dispatch"] = cohorts
    if simultaneous:
        result["simultaneous_by_worker"] = simultaneous
    if requests:
        result["occupied_requests"] = {
            "distinct": len(requests),
            "request_ms": summary(
                [r["ms"] - r["dispatch_ms"] for r in requests.values()]
            ),
            "scan": scan_costs(requests.values()),
        }
    return result


def witness_windows(records):
    """Use whole asynchronous witness windows, including lexical and status calls."""
    windows = []
    prior = 0.0
    for rec in records:
        if not (rec.get("witness_scheduled") or "witness_s" in rec):
            continue
        if "witness_s" not in rec:
            return None
        prior = witness_end(rec, prior)
        windows.append((rec["witness_s"]["vector_probe"][0], prior))
    return windows


def write_exposure(intervals, windows):
    """Classify entire write durations. This is overlap, not causal attribution."""
    if windows is None:
        return {"unavailable": "unjoined asynchronous witness"}
    buckets = {"during_witness": [], "outside_witness": []}
    pos = 0
    for begin, end in intervals:
        while pos < len(windows) and windows[pos][1] <= begin:
            pos += 1
        inside = pos < len(windows) and windows[pos][0] < end and begin < end
        buckets["during_witness" if inside else "outside_witness"].append(
            (end - begin) * 1000
        )
    return {
        name: {
            "batches": len(times),
            "request_ms": summary(times),
            "at_least_500ms": sum(t >= 500 for t in times),
            "slow_request_s": math.fsum(t for t in times if t >= 500) / 1000,
        }
        for name, times in buckets.items()
    }


def worker_windows(
    root, device, samples, *, terminal=None, write_intervals=None, ingestion_s=None
):
    """Attribute only intervals bracketed by two guest monotonic observations."""
    with (root / "progress.jsonl").open() as stream:
        records = [r for r in map(json.loads, stream) if r["table"] == "replacement"]
    if not any("monotonic_ns" in r["system"] for r in records):
        return None
    if terminal is not None:
        # The failure sample brackets activity without implying a new frontier.
        records.append(terminal)
    repacks = []
    blocks = []
    classified = []
    merged = checkpoint_intervals(
        root, repacks=repacks, reader_blocks=blocks, classified=classified
    )
    # Require an interval entirely inside one recorded stage. Never infer
    # a start time by subtracting duration from checkpoint completion.
    block_starts = []
    block_ends = []
    for start, end in sorted(blocks):
        block_starts.append(start)
        block_ends.append(max(end, block_ends[-1] if block_ends else 0))
    reader_group = {"samples": [], "guest_ns": 0, "windows": 0, "io": Counter()}
    if isinstance(merged, dict):
        return merged
    # The merged union can span retries or overlapping workers. Attribute
    # a window to a trigger only when exactly one worker touches it.
    classified.sort()
    worker_begins = [t[0] for t in classified]
    latest_end = []
    for _, end, _ in classified:
        latest_end.append(max(end, latest_end[-1] if latest_end else 0))
    by_trigger = {}

    def trigger_label(left, right):
        i = bisect_left(worker_begins, right) - 1
        if i < 0 or (i > 0 and latest_end[i - 1] > left):
            return "mixed"
        begin, end, label = classified[i]
        return label if begin <= left and right <= end else "mixed"

    # A whole request must fit inside a single successful repacking
    # worker. Never join adjacent workers to manufacture coverage.
    repack_starts = []
    repack_ends = []
    for start, end, _ in repacks:
        repack_starts.append(start)
        repack_ends.append(max(end, repack_ends[-1] if repack_ends else 0))

    def inside_repack(left, right):
        i = bisect_right(repack_starts, left)
        return i > 0 and right <= repack_ends[i - 1]

    repack_io = Counter()
    repack_ns = 0
    repack_times = []
    pre_repack_times = []
    groups = {}
    ordered = sorted(samples, key=lambda x: x["i"])
    pos = worker = 0

    def group(name):
        return groups.setdefault(
            name, {"windows": 0, "guest_ns": 0, "samples": [], "io": Counter()}
        )

    def frontier_interval(a, b):
        # Dense observations precede device samples. Only classify arrivals
        # that are independently bracketed by both clocks. Require an
        # outstanding searchable prefix even at the later consolidated cut.
        start = a["observation_s"].get("dense")
        stop = b["observation_s"].get("dense")
        if not start or not stop:
            return "unknown", 0, 0
        left, right = [
            (r.get("dense", {}).get("dense_posting_frontier") or {}) for r in (a, b)
        ]
        q, c, q2, c2 = [
            cut.get(key)
            for cut in (left, right)
            for key in ("searchable", "consolidated")
        ]
        if None in (q, c, q2, c2) or q2 < q or c2 < c:
            state = "unknown"
        elif q > c2:
            state = "searchable_ahead"
        elif q == c == q2 == c2:
            # Sequence coverage can stay constant through a physical rewrite.
            # Legacy observations cannot distinguish that case from idle time.
            before, after = posting_layout(left), posting_layout(right)
            if before is None or after is None:
                state = "checkpoint_only"
            elif before != after:
                state = "layout_transition"
            elif before["debt_leaves"]:
                state = "checkpointed_with_debt"
            elif "scan_verified" not in before:
                state = "stable_layout_only"
            elif not before["scan_verified"]:
                state = "scan_unverified"
            else:
                state = "stable_consolidated"
        else:
            state = "transition"
        return state, start[1], stop[0]

    def arrivals(items):
        return {
            "arrivals": len(items),
            "skips": sum("skip" in s for s in items),
            "errors": sum("error" in s for s in items),
            "serving_ms": summary([s["ms"] for s in items if "ms" in s]),
        }

    cuts = []
    run_start = 0
    for a, b in itertools.pairwise(records):
        left, right = (r["system"].get("monotonic_ns") for r in (a, b))
        check(
            isinstance(left, int) and isinstance(right, int) and 0 < left < right,
            "invalid worker clock",
        )
        begin = a["observation_s"]["system"][1]
        finish = b["observation_s"]["system"][0]
        check(0 <= begin <= finish and math.isfinite(finish), "invalid worker window")
        while worker < len(merged) and merged[worker][1] <= left:
            worker += 1
        state = "outside"
        if worker < len(merged):
            start, end = merged[worker]
            if start <= left and right <= end:
                state = "building"
            elif start < right:
                state = "transition"
        bucket = group(state)
        # Attribute whole device samples, even when a long-running request
        # crossed a boundary. This is separate from occupied-slot analysis.
        while pos < len(ordered) and ordered[pos]["i"] * 0.5 < begin:
            group("unbracketed")["samples"].append(ordered[pos])
            pos += 1
        stop = pos
        while stop < len(ordered) and ordered[stop]["i"] * 0.5 < finish:
            stop += 1
        missed = sum("skip" in s for s in ordered[pos:stop])
        status = "skipped" if missed else ("no_skips" if stop > pos else "no_arrivals")
        subset = bucket.setdefault("by_arrival_status", {}).setdefault(
            status,
            {"windows": 0, "guest_ns": 0, "io": Counter(), "arrivals": 0, "skips": 0},
        )
        subset["arrivals"] += stop - pos
        subset["skips"] += missed
        targets = [bucket, subset]
        if state == "building":
            label = trigger_label(left, right)
            phase = "unknown"
            if ingestion_s is not None:
                phase = (
                    "ingest"
                    if finish <= ingestion_s
                    else ("drain" if begin >= ingestion_s else "boundary")
                )
            detail = by_trigger.setdefault(phase, {}).setdefault(
                label, {"samples": [], "io": Counter(), "guest_ns": 0, "windows": 0}
            )
            detail["samples"].extend(ordered[pos:stop])
            targets.append(detail)
        for target in targets:
            target["windows"] += 1
            target["guest_ns"] += right - left
        # Count only complete windows. A missing counter is unknown, not zero.
        for source, keys in (
            ("io_pressure_us", ("some", "full")),
            ("memory_stat", ("pgmajfault", "workingset_refault_file")),
        ):
            for key in keys:
                old, new = (r["system"].get(source, {}).get(key) for r in (a, b))
                if old is None or new is None:
                    continue
                check(
                    type(old) is int and type(new) is int and 0 <= old <= new,
                    "invalid worker pressure counter",
                )
                for target in targets:
                    counter = target.setdefault("pressure", {}).setdefault(
                        key, {"delta": 0, "covered_ns": 0}
                    )
                    counter["delta"] += new - old
                    counter["covered_ns"] += right - left
        delta = device_difference(a["system"], b["system"]).get(device)
        if delta is None:
            bucket["missing_io"] = True
        for target in targets:
            if delta is None and target is not bucket:
                target["io"] = None
            elif delta is not None and target["io"] is not None:
                target["io"].update(delta)
        if inside_repack(left, right):
            repack_ns += right - left
            if delta is None:
                repack_io = None
            elif repack_io is not None:
                repack_io.update(delta)
        j = bisect_right(block_starts, left) - 1
        inside_blocks = j >= 0 and right <= block_ends[j]
        if inside_blocks:
            reader_group["guest_ns"] += right - left
            reader_group["windows"] += 1
            if delta is None:
                reader_group["io"] = None
            elif reader_group["io"] is not None:
                reader_group["io"].update(delta)
        # Requests are grouped by scheduled arrival, including missed slots.
        # Never assign an arrival during a clock observation to either side.
        cut, cut_start, cut_stop = frontier_interval(a, b)
        if cuts and cuts[-1][0] != cut:
            run_start = len(cuts)
        cuts.append((cut, cut_start, cut_stop, run_start))
        while pos < stop:
            item = ordered[pos]
            at = item["i"] * 0.5
            bucket["samples"].append(item)
            if inside_blocks:
                reader_group["samples"].append(item)
            label = cut if cut_start <= at < cut_stop else "unknown"
            bucket.setdefault("frontier", {}).setdefault(label, []).append(item)
            pos += 1
    group("unbracketed")["samples"].extend(ordered[pos:])
    # Bracket dispatch and completion separately. Slow requests may cross
    # several progress samples, or wait in the client across a worker start.
    # Device intervals and arrival counts above remain schedule-based.
    lower = [r["observation_s"]["system"][0] for r in records]
    upper = [r["observation_s"]["system"][1] for r in records]
    guest = [r["system"]["monotonic_ns"] for r in records]
    starts_ns = [span[0] for span in merged]
    durations = {"building": [], "outside": [], "transition": [], "unbracketed": []}
    request_cuts = {state: {} for state in durations}

    def classify(begin, end):
        first = bisect_right(upper, begin) - 1
        last = bisect_left(lower, end)
        if not 0 <= first < last < len(guest):
            return "unbracketed", first, last
        a, b = guest[first], guest[last]
        index = bisect_right(starts_ns, a)
        if index and b <= merged[index - 1][1]:
            return "building", first, last
        if (not index or merged[index - 1][1] <= a) and (
            index == len(merged) or b <= starts_ns[index]
        ):
            return "outside", first, last
        return "transition", first, last

    if write_intervals is not None:
        windows = witness_windows(records)
        batches = {state: [] for state in durations}
        for begin, end in write_intervals:
            state, _, _ = classify(begin, end)
            batches[state].append((begin, end))
        for state, intervals in batches.items():
            times = [(end - begin) * 1000 for begin, end in intervals]
            if times or state in groups:
                group(state)["write_interval"] = {
                    "acknowledged_batches": len(times),
                    "async_exposure": write_exposure(intervals, windows),
                    "request_ms": summary(times),
                }

    for item in ordered:
        if "ms" not in item:
            continue
        dispatch = item.get("dispatch_ms")
        if dispatch is None:
            continue
        check(0 <= dispatch <= item["ms"] < math.inf, "invalid search interval")
        due = item["i"] * 0.5
        state, first, last = classify(due + dispatch / 1000, due + item["ms"] / 1000)
        if state == "building" and inside_repack(guest[first], guest[last]):
            repack_times.append(item["ms"] - dispatch)
        # A request may span multiple progress observations. Every intervening
        # pair must attest the same state. Checking endpoints alone can hide
        # a publish-and-drain cycle while a slow request is in flight.
        label = "unbracketed"
        if state != "unbracketed" and (
            cuts[first][1] <= due + dispatch / 1000
            and due + item["ms"] / 1000 <= cuts[last - 1][2]
        ):
            label = cuts[first][0]
            if cuts[last - 1][3] > first:
                label = "transition"
        latency = item["ms"] - dispatch
        # A stable, fragmented cut after the last worker is not evidence
        # of pre-consolidation service. Require a subsequent confirmed
        # repack, and exclude requests crossing any checkpoint boundary.
        if (
            state == "outside"
            and label == "checkpointed_with_debt"
            and repack_starts
            and guest[last] <= repack_starts[-1]
        ):
            pre_repack_times.append(latency)
        request_cuts[state].setdefault(label, []).append(latency)
        durations[state].append(latency)
    for state, values in durations.items():
        if state in groups or values:
            group(state)["request_interval"] = {
                "completed": len(values),
                "request_ms": summary(values),
                "frontier": {
                    label: {"completed": len(times), "request_ms": summary(times)}
                    for label, times in request_cuts[state].items()
                },
            }
    if "outside" in groups:
        groups["outside"]["before_repack"] = {
            "completed": len(pre_repack_times),
            "request_ms": summary(pre_repack_times),
        }
    if blocks and "building" in groups:
        reader_group.update(arrivals(reader_group.pop("samples")))
        groups["building"]["reader_blocks"] = reader_group
    if "building" in groups:
        for phase_groups in by_trigger.values():
            for detail in phase_groups.values():
                detail.update(arrivals(detail.pop("samples")))
        groups["building"]["by_trigger"] = by_trigger
        # Include only attempts fully observed in the measurement period.
        observed = [
            (end - start, leaves)
            for start, end, leaves in repacks
            if guest[0] <= start and end <= guest[-1]
        ]
        groups["building"]["published_repack"] = {
            "whole_workers": len(observed),
            "whole_worker_ns": sum(ns for ns, _ in observed),
            "whole_worker_leaf_visits": sum(n for _, n in observed),
            "guest_ns": repack_ns,
            "io": repack_io if repack_ns else None,
            "completed": len(repack_times),
            "request_ms": summary(repack_times),
        }
    for bucket in groups.values():
        items = bucket.pop("samples")
        if not bucket["windows"] or bucket.pop("missing_io", False):
            bucket["io"] = None
        else:
            bucket["io_per_s"] = {
                k: n * 1e9 / bucket["guest_ns"] for k, n in bucket["io"].items()
            }
        bucket.update(arrivals(items))
        if "frontier" in bucket:
            bucket["frontier"] = {
                key: arrivals(rows) for key, rows in bucket["frontier"].items()
            }
    exposure = (
        witness_exposure(records, ordered, ingestion_s)
        if ingestion_s is not None
        else None
    )

    def worker_label(begin, end):
        state, first, last = classify(begin, end)
        if state == "building":
            return "building." + trigger_label(guest[first], guest[last])
        return state

    saturation = saturated_slots(
        ordered,
        classify,
        exposure[1] if exposure else None,
        worker_label,
        dispatch_label=worker_label,
    )
    if exposure:
        saturation["vector_probe"] = exposure[0]
        saturation["probe_by_prior_success"] = exposure[2]
    if ingestion_s is not None:
        # Only guest observations entirely within the timed inserts can
        # establish a policy effect. Exclude startup, drain and validation.
        cuts_ns = [
            t
            for lo, hi, t in zip(lower, upper, guest, strict=True)
            if 0 <= lo <= hi <= ingestion_s
        ]
        if len(cuts_ns) >= 2:
            saturation["ingest_guest_ns"] = [cuts_ns[0], cuts_ns[-1]]
    if saturation["counts"] or exposure or "ingest_guest_ns" in saturation:
        groups["saturation"] = saturation
    return groups


def publication_windows(path, device, samples):
    """Bracket observed frontier movement, without inferring worker runtime."""
    from collections import Counter

    arrivals = sorted(samples, key=lambda item: item["i"])
    cursor = 0
    groups = {}
    latencies = {}
    previous = None
    with path.open() as stream:
        for rec in map(json.loads, stream):
            if rec["table"] != "replacement":
                continue
            prior, previous = previous, rec
            if prior is None:
                continue
            begin, end = prior["elapsed"], rec["elapsed"]
            check(0 <= begin < end and math.isfinite(end), "invalid publication window")
            while cursor < len(arrivals) and arrivals[cursor]["i"] * 0.5 < begin:
                cursor += 1
            start = cursor
            while cursor < len(arrivals) and arrivals[cursor]["i"] * 0.5 < end:
                cursor += 1
            slots = arrivals[start:cursor]
            first, last = [
                (r["dense"].get("dense_posting_frontier") or {}).get("consolidated")
                for r in (prior, rec)
            ]
            if first is None or last is None:
                state = "unknown"
            elif last < first:
                state = "regressed"
            else:
                state = "advanced" if last > first else "unchanged"
            phase = "ingest"
            if rec.get("phase") == "drain":
                phase = "drain" if prior.get("phase") == "drain" else "transition"
            name = f"{phase}_{state}"
            delta = device_difference(prior["system"], rec["system"]).get(device)
            group = groups.setdefault(name, Counter())
            if delta is None:
                group["missing_device_windows"] += 1
            else:
                group.update(delta)
            group.update(
                windows=1,
                seconds=end - begin,
                arrivals=len(slots),
                skips=sum("skip" in s for s in slots),
                errors=sum("error" in s for s in slots),
            )
            latencies.setdefault(name, []).extend(s["ms"] for s in slots if "ms" in s)
    result = {}
    for name, counts in groups.items():
        if counts["missing_device_windows"]:
            for key in ("rios", "wios", "rbytes", "wbytes"):
                counts.pop(key, None)
        result[name] = {**counts, "serving_ms": summary(latencies[name])}
    return result


def check_write_windows(root, r, intervals):
    """Reconcile periodic summaries with final acknowledged requests."""
    cursor = 0
    final = None
    with (root / "progress.jsonl").open() as stream:
        for rec in map(json.loads, stream):
            if rec["table"] != "replacement" or rec.get("phase") == "drain":
                continue
            rows = rec["rows"] - r.get("initial_rows", 0)
            stop = math.ceil(rows / r["batch"])
            check(
                cursor < stop <= len(intervals)
                and rows == min(stop * r["batch"], r["acknowledged"])
                and intervals[stop - 1][1] <= rec["elapsed"],
                "invalid write window boundary",
            )
            final = write_window(intervals, cursor, stop)
            check(rec.get("write_window") == final, "changed write window")
            cursor = stop
    if cursor < len(intervals):
        check("unconfirmed_batch" in r, "unobserved final writes")
        final = write_window(intervals, cursor)
    check(final == r["last_write_window"], "changed last write window")


def _schedule(root, r, *, partial=False):
    def load(name):
        return json.loads((root / name).read_text())

    rows = inserted(r)
    prior = r.get("prior_linux_defaults", False)
    check(
        type(prior) is bool
        and r["flags"] == arm_args(r["arm"], prior_linux_defaults=prior),
        "unexpected flags",
    )
    samples = load("reads.json")
    writes = load("writes_ms.json")
    if partial:
        check(
            r["complete"] is False
            and "ingestion_s" not in r
            and type(r["acknowledged"]) is int
            and 0 < r["acknowledged"] < rows
            and r["batch"] > 0
            and r["acknowledged"] % r["batch"] == 0,
            "invalid partial ingestion",
        )
        rows = r["acknowledged"]
    end = r["scheduled_seconds"] if partial else r["ingestion_s"]
    check(
        math.isfinite(r["scheduled_seconds"])
        and r["scheduled_seconds"] >= end > 0
        and r["acknowledged"] == rows
        and rows > 0
        and r["batch"] > 0,
        "unfinished ingestion",
    )
    check(
        len(writes) == math.ceil(rows / r["batch"])
        and all(math.isfinite(x) and x >= 0 for x in writes)
        and summary(writes) == r["writes_ms"],
        "write schedule mismatch",
    )
    check(
        all(math.isfinite(x["ms"]) and x["ms"] >= 0 for x in samples if "ms" in x),
        "invalid search latency",
    )
    intervals = None
    if r.get("timed_write_intervals"):
        intervals = load("write_intervals_s.json")
        check(len(intervals) == len(writes), "missing write intervals")
        previous = 0
        cutoff = r.get("unconfirmed_batch", {}).get("begin_s", end)
        for (begin, stop), ms in zip(intervals, writes):
            check(
                previous <= begin <= stop <= cutoff
                and math.isclose((stop - begin) * 1000, ms, abs_tol=1e-5),
                "invalid write interval",
            )
            previous = stop
        check(partial or previous == end, "wrong final acknowledgement")
        if "last_write_window" in r:
            check_write_windows(root, r, intervals)
        duration = r["scheduled_seconds"]
        check(
            len(samples) == math.ceil(duration * 2)
            and all("dispatch_ms" in s or "skip" in s for s in samples)
            and r.get("dispatch_after_cutoff")
            == sum(
                s["i"] * 0.5 + s["dispatch_ms"] / 1000 >= duration
                for s in samples
                if "dispatch_ms" in s
            ),
            "cutoff dispatch mismatch",
        )
    counts = serving_counts(samples, r["scheduled_seconds"])
    check(
        all(r[k] == v for k, v in counts.items())
        and r["serving_phases"] == serving_phases(samples, end),
        "read schedule mismatch",
    )
    check(
        progress_summary(root / "progress.jsonl") == r["progress"], "progress mismatch"
    )
    last_end = 0
    if r.get("async_witness"):
        busy = 0
        with (root / "progress.jsonl").open() as stream:
            for rec in map(json.loads, stream):
                if rec.get("table") != "replacement":
                    continue
                busy += int(bool(rec.get("witness_busy")))
                scheduled = bool(rec.get("witness_scheduled"))
                check(
                    scheduled == ("probe" in rec) == ("witness_s" in rec)
                    and not (scheduled and rec.get("witness_busy")),
                    "inconsistent witness dispatch",
                )
                if scheduled:
                    last_end = witness_end(rec, last_end)
        check(
            r.get("witness_busy_samples") == busy and r.get("witness_join_s", -1) >= 0,
            "witness accounting mismatch",
        )
    post_drain_evidence(r, last_end)
    checkpoints = checkpoint_summary(root / "server.log")
    check(checkpoints == r["checkpoints"], "checkpoint counters mismatch")
    return samples, writes, checkpoints, intervals


def failed_write_overlap(root, last, terminal, interval):
    """Bound worker overlap, assuming a stable guest/driver monotonic offset."""
    if not interval or not terminal:
        return None
    low, high = -math.inf, math.inf
    for record in (last, terminal):
        guest = record["system"].get("monotonic_ns")
        bracket = record.get("observation_s", {}).get("system")
        if not guest or not bracket:
            return {"unavailable": "missing clock anchor"}
        low = max(low, guest - math.ceil(bracket[1] * 1e9))
        high = min(high, guest - math.floor(bracket[0] * 1e9))
    if low > high:
        return {"unavailable": "incompatible clock anchors"}
    attempts = []
    spans = checkpoint_intervals(root, attempts=attempts)
    if isinstance(spans, dict):
        return spans
    begin = interval["begin_s"] * 1e9
    end = interval["end_s"] * 1e9
    observation = terminal["system"]["monotonic_ns"]
    workers = []
    for start, stop, event, success in sorted(attempts, key=lambda a: a[0]):
        # Count only the inner intersection as certain. A build may still
        # be active at observation even when shutdown later cancels it.
        outer = min(stop, math.ceil(end) + high) - max(start, math.floor(begin) + low)
        if outer <= 0:
            continue
        inner = min(stop, math.floor(end) + low) - max(start, math.ceil(begin) + high)
        workers.append(
            {
                "kind": event.get("kind"),
                "trigger": event.get("trigger"),
                **{
                    field: int(event[field])
                    for field in (
                        "wal_prefix_bytes",
                        "chain_deltas",
                        "obsolete_scan_bytes",
                        "changed_scan_keys",
                        "node_count",
                    )
                    if event.get(field, "").isdecimal()
                },
                "overlap_lower_s": max(0, inner) / 1e9,
                "overlap_upper_s": min(outer, math.ceil(end) - math.floor(begin)) / 1e9,
                "started_before_write": True
                if start < math.floor(begin) + low
                else (False if start >= math.ceil(begin) + high else None),
                "running_at_observation": start <= observation < stop,
                "eventual_worker_success": {"true": True, "false": False}.get(success),
            }
        )
    return {"clock_uncertainty_ns": high - low, "workers": workers}


def enclosing_io(left, right, interval, device):
    """Whole-device pressure in the enclosing sample, not per-request I/O."""
    if not (left and right and interval and device):
        return None
    start = left.get("observation_s", {}).get("system")
    end = right.get("observation_s", {}).get("system")
    if (
        not start
        or not end
        or not start[1] <= interval["begin_s"] < interval["end_s"] <= end[0]
    ):
        return None
    a, b = left["system"], right["system"]
    if not a.get("monotonic_ns") or not b.get("monotonic_ns"):
        return None
    seconds = (b["monotonic_ns"] - a["monotonic_ns"]) / 1e9
    if (
        not end[0] - start[1] - 1e-6 <= seconds <= end[1] - start[0] + 1e-6
        or seconds <= 0
    ):
        return None
    io = device_difference(a, b).get(device)
    if io is None or "rios" not in io:
        return None
    out = {
        "guest_seconds": seconds,
        "request_fraction": min(
            1.0, (interval["end_s"] - interval["begin_s"]) / seconds
        ),
        "device": device,
        "counters": io,
        "read_iops": io["rios"] / seconds,
    }
    for group, field, unit in (
        ("io_pressure_us", "full", 1e6),
        ("io_pressure_us", "some", 1e6),
        ("memory_stat", "pgmajfault", 1),
        ("memory_stat", "workingset_refault_file", 1),
    ):
        before, after = (x.get(group, {}).get(field) for x in (a, b))
        if type(before) is int and type(after) is int and 0 <= before <= after:
            key = (
                "io_pressure_" + field + "_fraction"
                if group == "io_pressure_us"
                else field + "_per_s"
            )
            out[key] = (after - before) / unit / seconds
    return out


def slowest_acknowledged_write(root, intervals, arrivals, device=None):
    """Join the worst confirmed batch with scheduled reads and observed workers."""
    if not intervals:
        return None
    begin, end = max(intervals, key=lambda pair: pair[1] - pair[0])
    left = right = None
    probe_s = 0.0
    incomplete = False
    with (root / "progress.jsonl").open() as stream:
        for record in map(json.loads, stream):
            if record.get("table") != "replacement":
                continue
            bounds = record.get("observation_s", {})
            anchor = bounds.get("system")
            if anchor and record.get("system", {}).get("monotonic_ns"):
                if anchor[1] <= begin:
                    left = record
                if anchor[0] >= end and right is None:
                    right = record
            if record.get("witness_scheduled") and "witness_s" not in record:
                incomplete = True
            probe = record.get("witness_s", bounds).get("vector_probe")
            if probe:
                probe_s += max(0, min(end, probe[1]) - max(begin, probe[0]))
    during = [item for item in arrivals if begin <= item["i"] * 0.5 < end]
    return {
        "begin_s": begin,
        "end_s": end,
        "duration_ms": (end - begin) * 1000,
        "scheduled": len(during),
        "skips": sum("skip" in item for item in during),
        "errors": sum("error" in item for item in during),
        "vector_probe_overlap_s": None if incomplete else probe_s,
        "enclosing_io": enclosing_io(
            left, right, {"begin_s": begin, "end_s": end}, device
        ),
        "checkpoint_overlap": (
            failed_write_overlap(root, left, right, {"begin_s": begin, "end_s": end})
            if left and right
            else {"unavailable": "write outside clock anchors"}
        ),
    }


def partial_ingestion(root, device):
    """A stopped prefix cannot demonstrate convergence, recovery or throughput."""
    r = json.loads((root / "summary.json").read_text())
    samples, writes, _, write_intervals = _schedule(root, r, partial=True)
    with (root / "progress.jsonl").open() as stream:
        records = [x for x in map(json.loads, stream) if x["table"] == "replacement"]
    end = r["scheduled_seconds"]
    previous = r.get("initial_rows", 0)
    prior_end = 0
    limit = previous + r["acknowledged"]
    for rec in records:
        check(
            previous < rec["rows"] <= limit
            and prior_end <= rec["elapsed"] <= end
            and rec.get("phase") != "drain"
            and all(stop <= end for _, stop in rec.get("observation_s", {}).values()),
            "invalid partial progress",
        )
        previous = rec["rows"]
        prior_end = max(
            (stop for _, stop in rec.get("observation_s", {}).values()),
            default=rec["elapsed"],
        )
    check(records, "no partial observations")
    last = records[-1]
    io = device_difference(r["baseline"], last["system"])
    check(device in io, "missing guest device")
    interval = r.get("unconfirmed_batch")
    if interval is not None:
        check(
            prior_end <= interval["begin_s"] <= interval["end_s"] <= end
            and interval["rows"] == min(r["batch"], r["rows"] - limit),
            "invalid unconfirmed batch",
        )
    terminal = r.get("failure_observation")
    exposure = None
    if interval:
        begin, stop = interval["begin_s"], interval["end_s"]
        exposure = {}
        for name, left, right in (
            ("before", 0, begin),
            ("during", begin, stop),
            ("after", stop, math.inf),
        ):
            group = [s for s in samples if left <= s["i"] * 0.5 < right]
            exposure[name] = serving_phases(group, math.inf)["ingestion"]
    failure_io = None
    if terminal is not None:
        start, finish = terminal["observation_s"]["system"]
        check(
            interval
            and end <= start <= finish
            and math.isfinite(finish)
            and (("system" in terminal) != ("error" in terminal)),
            "invalid failure observation",
        )
        if "system" in terminal:
            failure_io = device_difference(last["system"], terminal["system"]).get(
                device
            )
        else:
            terminal = None
    # Exclude any known failed request from time attributed to the driver.
    cutoff = interval["begin_s"] if interval else end
    return {
        "diagnostic_only": True,
        "arm": r["arm"],
        "binary_sha256": r["binary_sha256"],
        "acknowledged": r["acknowledged"],
        "planned_inserts": inserted(r),
        "scheduled_seconds": end,
        "acknowledged_writes_ms": summary(writes),
        "slowest_acknowledged_write": slowest_acknowledged_write(
            root, write_intervals, samples, device
        ),
        "unconfirmed_batch": interval,
        "scheduled_reads_by_unconfirmed_batch": exposure,
        "unconfirmed_write_enclosing_io": enclosing_io(
            last, terminal, interval, device
        ),
        "unconfirmed_write_checkpoint_overlap": failed_write_overlap(
            root, last, terminal, interval
        ),
        "failure_observation": r.get("failure_observation"),
        "io_last_sample_to_failure_observation": failure_io,
        "serving": serving_phases(samples, end)["ingestion"],
        "timing_through_cutoff_s": cutoff,
        "driver_timing": driver_timing(
            records, cutoff, writes, samples, write_intervals
        ),
        "last_sample_s": last["elapsed"],
        "last_sample_rows": last["rows"],
        "last_sample_backlog": backlog(last),
        "index_progress": {
            kind: indexing_intervals(records, kind) for kind in ("dense", "text")
        },
        "last_dense_rows": last["dense"].get("total_indexed"),
        "io_through_last_sample": io[device],
        "checkpoint_work": checkpoint_work(root / "server.log"),
        "dispatch_after_cutoff": r.get("dispatch_after_cutoff"),
        "worker_windows": worker_windows(
            root,
            device,
            samples,
            terminal=terminal,
            write_intervals=write_intervals,
        ),
    }


def diagnose(root, device):
    """Report observed work after ingestion without inferring convergence."""
    r = json.loads((root / "summary.json").read_text())
    samples, writes, checkpoints, write_intervals = _schedule(root, r)
    path = root / "progress.jsonl"
    progress = source_progress(
        path,
        r["preload"],
        r["rows"],
        ingestion_s=r["ingestion_s"],
        writes=writes,
        arrivals=samples,
        write_intervals=write_intervals,
    )
    last = None
    with path.open() as stream:
        for rec in map(json.loads, stream):
            if rec["table"] == "replacement":
                last = rec
    check(
        last is not None
        and last.get("phase") == "drain"
        and last["rows"] == r["rows"]
        and r["ingestion_s"] <= last["elapsed"] <= r["scheduled_seconds"],
        "invalid drain observation",
    )
    io = device_difference(r["baseline"], last["system"])
    check(device in io, "missing guest device")
    dense = last["dense"]
    frontier = dense.get("dense_posting_frontier") or {}
    return {
        "diagnostic_only": True,
        "drain_outcome": r.get("drain_outcome"),
        "drain_budget_s": r.get("drain_budget_s"),
        "arm": r["arm"],
        "binary_sha256": r["binary_sha256"],
        "acknowledged": r["acknowledged"],
        "ingestion_s": r["ingestion_s"],
        "rows_per_s": inserted(r) / r["ingestion_s"],
        "scheduled_seconds": r["scheduled_seconds"],
        "observed_drain_s": last["elapsed"] - r["ingestion_s"],
        "recorded_catchup_s": r.get("catchup_s"),
        "writes_ms": summary(writes),
        "serving_phases": serving_phases(samples, r["ingestion_s"]),
        "tail_window": tail_window(r, samples, writes),
        "last_dense_rows": dense.get("total_indexed"),
        "last_backlog_rows": backlog(last),
        "last_dense_applied": frontier.get("applied"),
        "last_dense_consolidated": frontier.get("consolidated"),
        "last_dense_projection_pending": dense.get("dense_vector_projection_pending"),
        "source_progress": progress,
        "io_through_last_sample": io[device],
        "dispatch_after_cutoff": r.get("dispatch_after_cutoff"),
        "worker_windows": worker_windows(
            root,
            device,
            samples,
            write_intervals=write_intervals,
            ingestion_s=r["ingestion_s"],
        ),
        "publication_windows": publication_windows(path, device, samples),
        "ingestion_windows": ingestion_windows(
            path, device, r["baseline"], samples, r.get("initial_rows", 0)
        ),
        "checkpoints": checkpoints,
        "checkpoint_work": checkpoint_work(root / "server.log"),
    }


def validation_window(first, last, device, intervals):
    """Guest-wide counts include background work. Only intersect observed builds."""
    a, b = first["monotonic_ns"], last["monotonic_ns"]
    check(type(a) is int and type(b) is int and 0 < a < b, "invalid validation clocks")
    io = device_difference(first, last).get(device)
    check(io is not None, "missing validation device")
    out = {"guest_ns": b - a, "io": io, "memory": scan_memory(first, last)}
    if isinstance(intervals, dict):
        out["checkpoint_overlap"] = intervals
    else:
        # checkpoint_intervals already unions concurrent workers and retries.
        busy = sum(max(0, min(end, b) - max(start, a)) for start, end in intervals)
        out["checkpoint_overlap"] = {"build_ns": busy, "fraction": busy / (b - a)}
    if "rios" in io:
        out["reads_per_s"] = io["rios"] * 1e9 / (b - a)
    return out


def validation_diagnostics(r, device, intervals):
    out = {}
    first, last = r["before_restart"], r.get("after_validation", {})
    if "monotonic_ns" in first and "monotonic_ns" in last:
        out["through_validation"] = validation_window(first, last, device, intervals)
    prior_end = first.get("monotonic_ns")
    if "recall_windows" in r:
        check(r.get("profile_scans") is True, "unprofiled recall windows")
        count = r["replacement_rankings"]["checked"]
        windows = r["recall_windows"]
        check(
            count > 0 and len(windows) == (count + 31) // 32, "missing recall windows"
        )
        timings = []
        observed = []
        groups = {}
        for item in windows:
            begin, end = item["before"], item["after"]
            check(
                prior_end
                <= begin["monotonic_ns"]
                < end["monotonic_ns"]
                <= last["monotonic_ns"],
                "out-of-order recall window",
            )
            prior_end = end["monotonic_ns"]
            rows = item["requests"]
            n = min(32, count - len(timings))
            costs = scan_costs(rows)
            check(
                len(rows) == n and costs and costs["queries"] == n,
                "incomplete recall profile",
            )
            times = [x["ms"] for x in rows]
            check(
                all(math.isfinite(t) and t > 0 for t in times), "invalid recall latency"
            )
            window = validation_window(begin, end, device, intervals)
            # Don't apportion mixed windows to either side. The counter
            # deltas include every process in the measured cgroup.
            build = window["checkpoint_overlap"].get("build_ns")
            group = (
                "unknown"
                if build is None
                else "no_build"
                if build == 0
                else "during_build"
                if build == window["guest_ns"]
                else "mixed"
            )
            bucket = groups.setdefault(
                group, {"requests": [], "windows": 0, "guest_ns": 0, "io": Counter()}
            )
            bucket["requests"].extend(rows)
            bucket["windows"] += 1
            bucket["guest_ns"] += window["guest_ns"]
            bucket["io"].update(window["io"])
            observed.append(
                {
                    "offset": len(timings),
                    "queries": n,
                    "ms": summary(times),
                    "scan": costs,
                    **window,
                }
            )
            timings.extend(times)
        check(
            summary(timings) == r["query_ms"]
            and math.isclose(
                count * 1000 / sum(timings), r["query_per_s"], rel_tol=1e-12
            ),
            "recall windows differ from timing",
        )
        out["replacement_recall"] = observed
        for bucket in groups.values():
            requests = bucket.pop("requests")
            bucket["queries"] = len(requests)
            bucket["ms"] = summary([x["ms"] for x in requests])
            bucket["scan"] = scan_costs(requests)
            bucket["io_per_query"] = {
                k: v / len(requests) for k, v in bucket["io"].items()
            }
        out["recall_by_checkpoint"] = groups
    for name in ("replacement_warm", "reopened_warm"):
        wave = r.get(name) or {}
        if "pass_diagnostics" not in wave:
            continue
        passes = wave["pass_diagnostics"]
        check(
            r.get("profile_scans") is True and len(passes) == 5,
            "unexpected warm profiles",
        )
        prior = prior_end if name == "replacement_warm" else last["monotonic_ns"]
        observed = []
        for i, item in enumerate(passes):
            begin, end = item["before"], item["after"]
            check(prior <= begin["monotonic_ns"], "overlapping warm profiles")
            prior = end["monotonic_ns"]
            if name == "replacement_warm":
                check(prior <= last["monotonic_ns"], "pass after validation")
            rows = item["requests"]
            costs = scan_costs(rows)
            check(
                len(rows) == 32 and costs and costs["queries"] == 32,
                "incomplete warm profiles",
            )
            times = [x["ms"] for x in rows]
            check(
                all(math.isfinite(t) and t > 0 for t in times),
                "invalid warm profile latency",
            )
            if i:
                check(
                    times == wave["ordered_ms"][(i - 1) * 32 : i * 32],
                    "warm profiles differ from timing",
                )
            observed.append(
                {
                    "priming": i == 0,
                    "ms": summary(times),
                    "scan": costs,
                    **validation_window(begin, end, device, intervals),
                }
            )
        out[name] = observed
    return out


def search_io(r, device, through, rows):
    """Sum observed windows only. Stop destroys the first cgroup."""
    restart = r.get("restart_observations", {})
    if not {"through_search_devices", "search_sample_s"}.intersection(restart):
        return {}
    check(
        0
        < r["recovered_query_s"]
        <= restart.get("device_sample_s", 0)
        <= restart.get("after_repeat_s", restart.get("device_sample_s", 0))
        <= restart.get("search_sample_s", 0)
        < math.inf,
        "invalid reopened search interval",
    )
    first = restart.get("through_query_devices", {}).get(device, {})
    last = restart.get("through_search_devices", {}).get(device, {})
    fields = ("rios", "wios", "rbytes", "wbytes")
    check(
        all(
            type(sample.get(k)) is int and sample[k] >= 0
            for sample in (through, first, last)
            for k in fields
        )
        and all(first[k] <= last[k] for k in fields),
        "missing or reset search counters",
    )
    # The first witness is already included in the cumulative restart sample.
    total = {k: through[k] + last[k] for k in fields}
    return {
        "search_io": {
            "load_through_validation": through,
            "restart_through_witness": first,
            "reopened_after_witness": {k: last[k] - first[k] for k in fields},
            "observed_total": total,
        },
        "observed_search_reads_per_row": total["rios"] / rows,
        "observed_search_read_bytes_per_row": total["rbytes"] / rows,
        "observed_search_write_bytes_per_row": total["wbytes"] / rows,
    }


def validation_metrics(r, device, rows):
    keys = (
        "after_validation",
        "validation_s",
        "recovered_ready_s",
        "recovered_query_s",
    )
    if not any(k in r for k in keys):
        return {}
    check(all(k in r for k in keys), "partial validation interval")
    timings = [r["document_s"], r["recovered_ready_s"], r["recovered_query_s"]]
    check(
        all(math.isfinite(t) and t >= 0 for t in timings)
        and timings == sorted(timings)
        and math.isfinite(r["validation_s"])
        and r["validation_s"] > 0,
        "invalid recovery timing",
    )
    end = r["after_validation"]
    extra = device_difference(r["before_restart"], end)
    through = device_difference(r["baseline"], end)
    check(device in extra and device in through, "missing validation device")
    return {
        "validation_s": r["validation_s"],
        "validation_io": extra[device],
        **search_io(r, device, through[device], rows),
        **(
            {"reads_per_row_through_validation": through[device]["rios"] / rows}
            if "rios" in through[device]
            else {}
        ),
        **(
            {"read_bytes_per_row_through_validation": through[device]["rbytes"] / rows}
            if "rbytes" in through[device]
            else {}
        ),
        "write_bytes_per_row_through_validation": through[device]["wbytes"] / rows,
        "peak_cgroup_through_validation": end["peak"],
        "disk_growth_through_validation": r["baseline"]["disk_free"] - end["disk_free"],
        "recovered_ready_s": r["recovered_ready_s"],
        "recovered_query_s": r["recovered_query_s"],
    }


def verified_cap(receipt, device=None, *, restart=True):
    if "read_cap" not in receipt:
        return None
    caps = receipt["read_cap"]
    expected = {"initial", "pre_restart"}
    if restart:
        expected.add("reopened")
    check(
        isinstance(caps, dict) and set(caps) == expected,
        "incomplete read limit checks",
    )
    initial = caps["initial"]
    check(
        isinstance(initial, dict)
        and valid_read_iops(initial.get("riops"))
        and isinstance(initial.get("device"), str)
        and isinstance(initial.get("path"), str)
        and re.fullmatch(r"[0-9]+:[0-9]+", initial.get("device", ""))
        and re.fullmatch(r"/dev/[A-Za-z0-9][A-Za-z0-9_.-]*", initial.get("path", ""))
        and all(value == initial for value in caps.values()),
        "inconsistent read limit",
    )
    check(
        device is None or device == initial["device"],
        "wrong read limit accounting device",
    )
    if MATCHED_LIMITS.keys() & initial.keys():
        check(
            all(
                type(initial.get(k)) is int and initial[k] == v
                for k, v in MATCHED_LIMITS.items()
            ),
            "wrong CPU, memory or swap limit",
        )
    return initial


def paired_scan_costs(waves, slots):
    """Use the same query position in both flanking controls and the competing wave."""
    indexed = [
        {r["i"]: r for r in waves[wave]["requests"] if "ms" in r}
        for wave in ("before", "overlap", "after")
    ]
    triples = [
        tuple(group[i] for group in indexed)
        for i in slots
        if all(i in group for group in indexed)
    ]
    result = {"positions": len(slots), "matched": len(triples)}
    if not triples:
        return result

    def excess(value):
        diffs = [
            value(mid) - (value(pre) + value(post)) / 2 for pre, mid, post in triples
        ]
        # A cold or interrupted trailing wave can invert the sign of the
        # symmetric estimate. Keep both effects on the same matched rows.
        return {
            "overlap_minus_before": math.fsum(
                value(mid) - value(pre) for pre, mid, _ in triples
            )
            / len(triples),
            "after_minus_before": math.fsum(
                value(post) - value(pre) for pre, _, post in triples
            )
            / len(triples),
            "mean": math.fsum(diffs) / len(diffs),
            "slower": sum(x > 0 for x in diffs),
            "max": max(diffs),
            "p95": summary(diffs)["p95"] if len(diffs) >= 20 else None,
        }

    result["latency_ms"] = excess(lambda r: r["ms"])
    result["dispatch_ms"] = excess(lambda r: r["dispatch_ms"])
    result["scan_ms"] = {
        key: excess(lambda r, k=key: r["scan"][k] / 1e6)
        for key in SCAN_FIELDS
        if key.endswith("_ns") and all(key in r["scan"] for t in triples for r in t)
    }
    return result


def scan_comparison(receipts, device):
    """Compare competing scans. Restores may start background checkpoint work."""
    reports = {}
    reference = None
    receipts = tuple(receipts)
    common = set(range(32))
    shipping_slots = []
    policies = tuple(r["arm"] for r in receipts)
    check(
        policies in (SCAN_ARMS, EXACT_ARMS)
        or (
            len(policies) == 2
            and (PROTECTED_ARMS | REFILL_ARMS).get(policies[1]) == policies[0]
        ),
        "unmatched scan policies",
    )
    for arm, receipt in zip(policies, receipts, strict=True):
        check(
            receipt["arm"] == arm and receipt["flags"] == arm_args(arm),
            "wrong scan policy",
        )
        check(
            receipt.get("diagnostic_only") is True
            and receipt["profile_scans"] is True
            and receipt["complete"] is False
            and receipt["acknowledged"] == 0
            and receipt["initial_rows"] == receipt["rows"] == 1_000_000
            and [s["code"] for s in receipt["shutdown"]] == ["0"],
            "invalid scan trial",
        )
        cap = verified_cap(receipt, device, restart=False)
        check(cap is not None, "missing read limit")
        waves = receipt["scan_waves"]
        check(set(waves) == {"before", "overlap", "after"}, "incomplete waves")
        probe = waves["overlap"]
        hashes = [
            receipt[k]
            for k in (
                "seed_sha256",
                "input_manifest_sha256",
                "binary_sha256",
                "driver_sha256",
                "ordered_sha256",
            )
        ] + [probe["probe_order"]]
        check(
            all(isinstance(v, str) and re.fullmatch("[a-f0-9]{64}", v) for v in hashes),
            "missing digest",
        )
        identity = (hashes, cap, receipt["preload"], receipt["batch"])
        check(
            reference is None or identity == reference,
            "unmatched inputs, limits or rankings",
        )
        reference = identity
        report = reports[arm] = {}
        intervals = receipt.get("_checkpoint_intervals")
        previous = 0
        for name in ("before", "overlap", "after"):
            wave = waves[name]
            coverage = {"unavailable": "missing guest clock or worker log"}
            if wave.get("guest_ns") is not None:
                left, right = wave["guest_ns"]
                check(
                    type(left) is type(right) is int and previous < left < right,
                    "invalid wave clock",
                )
                previous = right
                if isinstance(intervals, list):
                    overlap_ns = sum(
                        max(0, min(end, right) - max(start, left))
                        for start, end in intervals
                    )
                    coverage = {"window_ns": right - left, "worker_ns": overlap_ns}
                elif isinstance(intervals, dict):
                    coverage = intervals
            rows = wave["requests"]
            counts = serving_counts(rows, 16)
            check(
                len(rows) == 32 and all(wave[k] == v for k, v in counts.items()),
                "incorrect slot counts",
            )
            done = [r for r in rows if "ms" in r]
            common.intersection_update(r["i"] for r in done)
            check(
                wave["completed"] == len(done)
                and all(
                    "scan" in r and 0 <= r["dispatch_ms"] <= r["ms"] < math.inf
                    for r in done
                ),
                "missing scan timings",
            )
            io = wave["device"].get(device, {})
            check(
                all(
                    type(io.get(k)) is int and io[k] >= 0
                    for k in ("rios", "wios", "rbytes", "wbytes")
                ),
                "missing device counters",
            )
            report[name] = {
                **counts,
                "completed": len(done),
                "checkpoint": coverage,
                "memory": wave.get("memory"),
                "io": io,
                "latency_ms": summary([r["ms"] for r in done])
                if len(done) >= 20
                else None,
                "scan": scan_costs(done),
            }
        begin, end = probe["probe_start_s"], probe["probe_end_s"]
        check(
            0 <= begin < end < math.inf
            and math.isclose((end - begin) * 1000, probe["probe_ms"]),
            "invalid probe interval",
        )
        overlap = [
            r
            for r in probe["requests"]
            if "ms" in r
            and r["i"] * 0.5 + r["dispatch_ms"] / 1000 < end
            and r["i"] * 0.5 + r["ms"] / 1000 > begin
        ]
        check(
            len(overlap) == probe["requests_overlapping_probe"], "invalid probe overlap"
        )
        scheduled = [i for i in range(32) if begin <= i * 0.5 < end]
        check(
            len(scheduled) == probe["scheduled_during_probe"],
            "invalid scheduled probe overlap",
        )
        if arm == policies[0]:
            shipping_slots = scheduled
        cost = scan_costs([{"scan": probe["probe_scan"]}])
        report["overlap"].update(
            probe_ms=probe["probe_ms"],
            probe_scan=cost,
            overlapping=len(overlap),
            overlapping_scan=scan_costs(overlap),
            paired_all=paired_scan_costs(waves, range(32)),
            paired_scheduled=paired_scan_costs(waves, scheduled),
            timed_probe_yielded=bool(cost["yielding"]),
        )
        report["all_slots_verified"] = all(
            r["completed"] == 32 for r in report.values()
        )
        if len(policies) == 2:
            for name in waves:
                scan = report[name]["scan"]
                if not scan:
                    report[name]["observed_reuse"] = None
                    continue
                check(
                    "hbc_native_directory_reuses" in scan["counters"],
                    "missing residency counters",
                )
                reused = scan["counters"]["hbc_native_directory_reuses"]["total"]
                check(
                    arm in PROTECTED_ARMS or not reused, "unexpected protected control"
                )
                report[name]["observed_reuse"] = reused > 0
    # A faster competing request changes which queries arrive during it.
    # Compare the same slots across all arms, including queries that finish
    # after a faster probe. Report lost coverage even for a flanking miss.
    paired = {}
    exposure = policies[0] + "_exposure"
    for name, slots in (("all", range(32)), (exposure, shipping_slots)):
        shared = sorted(common.intersection(slots))
        paired[name] = {
            "positions": len(slots),
            "matched": len(shared),
            "complete": bool(slots) and len(shared) == len(slots),
            "arms": {
                r["arm"]: paired_scan_costs(r["scan_waves"], shared) for r in receipts
            },
        }
    result = {"diagnostic_only": True, "arms": reports, "common_slots": paired}
    if policies == EXACT_ARMS:
        result["exact_payloads"] = exact_payload_comparison(receipts, sorted(common))
    return result


def exact_payload_comparison(receipts, slots):
    """Compare mapped work on identical completed positions, never infer device reads."""
    result = {"matched": len(slots), "complete": len(slots) == 32}
    for phase in ("before", "overlap", "after"):
        sides = []
        for receipt in receipts:
            rows = receipt["scan_waves"][phase]["requests"]
            by_index = {r["i"]: r["scan"] for r in rows if "ms" in r}
            check(
                all(set(scan) == set(EXACT_FIELDS) for scan in by_index.values()),
                "missing exact payload profile",
            )
            sides.append([by_index[i] for i in slots])
        block, requests, size = EXACT_FIELDS[-3:]
        same_work = all(a[block] == b[block] for a, b in zip(*sides, strict=True))
        totals = [
            {key: sum(scan[key] for scan in side) for key in (block, requests, size)}
            for side in sides
        ]
        control, cached = totals
        result[phase] = {
            "arms": dict(zip(EXACT_ARMS, totals, strict=True)),
            "comparable": result["complete"]
            and same_work
            and control[block] > 0
            and control[requests] > 0
            and control[size] > 0,
            "mapped_request_difference": cached[requests] - control[requests],
            "mapped_byte_difference": cached[size] - control[size],
        }
    return result


def post_drain_evidence(r, last_end):
    witness = r.get("post_drain_witness")
    if witness is None:
        return
    check(
        witness.get("row") == r["rows"]
        and witness.get("term") is True
        and witness.get("limit") == 100
        and type(witness.get("rank")) is int
        and 1 <= witness["rank"] <= 100
        and max(last_end, r["scheduled_seconds"])
        <= witness["begin_s"]
        <= witness["end_s"]
        < math.inf,
        "invalid post-drain witness",
    )


def recovery_evidence(receipt):
    mode = receipt.get("audit_mode", "sample")
    data = receipt.get("recovery_audit")
    if mode == "sample":
        check(data is None, "unexpected recovery audit")
        return None
    check(
        mode in ("documents", "vectors") and isinstance(data, dict),
        "missing recovery audit",
    )
    count = receipt["rows"]
    check(
        data.get("documents") == count
        and data.get("vectors") == (count if mode == "vectors" else 0)
        and type(data.get("pages")) is int
        and data["pages"] >= math.ceil(count / (128 if mode == "vectors" else 2048)) + 1
        and isinstance(data.get("ids_sha256"), str)
        and re.fullmatch("[a-f0-9]{64}", data["ids_sha256"])
        and 0 < data.get("elapsed_s", 0) < math.inf,
        "incomplete recovery audit",
    )
    return data


def replay_witness_counts(path, quiet):
    counts = Counter()
    ready = False
    with path.open() as stream:
        for rec in map(json.loads, stream):
            if rec["table"] != "replacement":
                continue
            drain = rec.get("phase") == "drain"
            suppressed = bool(rec.get("witness_suppressed"))
            dispatched = bool(rec.get("witness_scheduled"))
            busy = bool(rec.get("witness_busy"))
            check(
                not ready
                and (
                    not suppressed or (drain and quiet and not dispatched and not busy)
                ),
                "unexpected suppressed witness",
            )
            if not drain:
                continue
            ready = rec.get("drain_ready")
            check(type(ready) is bool, "missing drain readiness")
            if ready:
                check(
                    not suppressed and (busy or dispatched),
                    "missing final replacement probe",
                )
            elif quiet:
                check(
                    not dispatched and not busy,
                    "intermediate witness during quiet drain",
                )
                counts["suppressed"] += int(suppressed)
            else:
                counts["intermediate"] += int(dispatched)
    check(ready, "no final drain sample")
    return dict(counts)


def read(root, device, *, replay_probe=False):
    def load(name):
        return json.loads((root / name).read_text())

    r = load("summary.json")
    rows = inserted(r)
    check(bool(r.get("replay_probe")) == replay_probe, "replay probe cannot qualify")
    if replay_probe:
        check(
            r.get("probe_finished") is True
            and r.get("drain_outcome") == "ready"
            and r.get("drain_budget_s") == REPLAY_DRAIN_S
            and r.get("replacement_rankings")
            and r.get("post_drain_witness")
            and r.get("replacement_warm")
            and r.get("reopened_warm")
            and r.get("timed_write_intervals")
            and r.get("audit_mode") == "sample"
            and "after_validation" in r
            and "through_search_devices" in r.get("restart_observations", {})
            and "effort_sweep" not in r,
            "incomplete replay probe",
        )
    check(
        r["acknowledged"] == rows
        and r.get("drain_outcome", "ready") == "ready"
        and "verified" in r
        and r["verified"] == r["complete"]
        and len(r["shutdown"]) == 2
        and all(s["code"] == "0" for s in r["shutdown"])
        and r["recovered_witnesses"] > 0,
        "unfinished lifecycle",
    )
    check(0 <= r["recall_at_100"] <= 1 and r["catchup_s"] >= 0, "invalid measurements")
    verified_cap(r, device)
    samples, writes, checkpoints, write_intervals = _schedule(root, r)
    io = device_difference(r["baseline"], r["before_restart"])
    check(
        io == r["load_and_drain_io"] and device in io,
        "missing or inconsistent guest I/O",
    )
    history = checkpoint_work(
        root / "server.log",
        cuts=tuple(
            (r.get(name) or {}).get("monotonic_ns")
            for name in ("baseline", "before_restart", "after_validation")
        ),
    )
    finished = history["segment_output"]["completed_bytes"]
    metrics = {
        "slowest_acknowledged_write": slowest_acknowledged_write(
            root, write_intervals, samples, device
        ),
        "source_progress": source_progress(
            root / "progress.jsonl",
            r["preload"],
            r["rows"],
            ingestion_s=r["ingestion_s"],
            writes=writes,
            arrivals=samples,
            write_intervals=write_intervals,
        ),
        "rows_per_s": rows / r["ingestion_s"],
        "tail_rows_per_s": r.get("tail_rows_per_s"),
        "tail_rows": r.get("tail_rows"),
        "tail_window": tail_window(r, samples, writes),
        "rows_per_s_through_catchup": rows / (r["ingestion_s"] + r["catchup_s"]),
        "checkpoint_work": history,
        "completed_segment_bytes_per_row": finished / rows
        if finished is not None
        else None,
        "checkpoint_bytes_per_row": checkpoints["written_bytes"] / rows,
        "guest_io": io[device],
        "guest_reads_per_row": io[device]["rios"] / rows,
        "dispatch_after_cutoff": r.get("dispatch_after_cutoff"),
        "worker_windows": worker_windows(
            root,
            device,
            samples,
            write_intervals=write_intervals,
            ingestion_s=r["ingestion_s"],
        ),
        "publication_windows": publication_windows(
            root / "progress.jsonl", device, samples
        ),
        "guest_read_bytes_per_row": io[device]["rbytes"] / rows,
        "guest_write_bytes_per_row": io[device]["wbytes"] / rows,
        "ingestion_windows": ingestion_windows(
            root / "progress.jsonl",
            device,
            r["baseline"],
            samples,
            r.get("initial_rows", 0),
        ),
        "peak_cgroup_bytes": r["before_restart"]["peak"],
        "disk_growth_bytes": r["baseline"]["disk_free"]
        - r["before_restart"]["disk_free"],
        **{
            k: r[k]
            for k in (
                "arrivals",
                "errors",
                "skips",
                "serving_phases",
                "writes_ms",
                "catchup_s",
                "recall_at_100",
                "query_per_s",
                "warm_after",
                "document_s",
                "shutdown",
                "progress",
                "checkpoints",
                "measured_read_rate",
                "ordered_sha256",
            )
        },
    }
    if replay_probe:
        metrics["drain_probes"] = replay_witness_counts(
            root / "progress.jsonl", r.get("quiet_drain", False)
        )
    metrics.update(validation_metrics(r, device, rows))
    if "after_validation" in r:
        intervals = checkpoint_intervals(root)
        metrics["validation_windows"] = validation_diagnostics(r, device, intervals)
        if replay_probe:
            metrics["load_drain_window"] = validation_window(
                r["baseline"], r["before_restart"], device, intervals
            )
    if "restart_observations" in r:
        metrics["restart_observations"] = r["restart_observations"]
    metrics["recovery_audit"] = recovery_evidence(r)
    metrics["post_drain_witness"] = r.get("post_drain_witness")
    metrics["replacement_warm"] = r.get("replacement_warm")
    metrics["reopened_warm"] = r.get("reopened_warm")
    if "query_ms" in r:
        metrics["query_ms"] = r["query_ms"]
    if "effort_sweep" in r:
        raw = load("effort.json")
        check(set(raw) == {"0.50", "0.55", "0.60"}, "unexpected effort sweep")
        # Verify the original receipt before correcting legacy pairings.
        original = effort_summary({float(k): rows for k, rows in raw.items()}, 1000)
        check(original == r["effort_sweep"], "effort mismatch")
        order = r.get("effort_sample_order", "pass_v0")
        raw = effort_query_order(raw, order)
        metrics["effort_sample_order_read"] = order
        metrics["effort_sweep"] = effort_summary(
            {float(k): rows for k, rows in raw.items()}, 1000
        )
        metrics["paired_effort"] = paired_effort(raw)
        r["_default_hits"] = [(h10, h100) for _, h10, h100 in raw["0.50"]]
    if "replacement_rankings" in r:
        per_query = load("restart-rankings.json")
        ranking = restart_rankings(
            **per_query, count=REPLAY_QUERIES if replay_probe else 1000
        )
        check(ranking == r["replacement_rankings"], "replacement rankings mismatch")
        metrics["replacement_rankings"] = ranking
        # Keep ordered digests local to the comparison. Only emit counts.
        r["_ranking_proof"] = per_query
    return r, metrics


def replay_effect(metrics, effect):
    bounds = (
        (metrics.get("worker_windows") or {})
        .get("saturation", {})
        .get("ingest_guest_ns")
    )
    events = metrics.get("checkpoint_work", {}).get(effect + "_ns", ())
    return bool(bounds and any(bounds[0] < t < bounds[1] for t in events))


def record_probe_review(label, metrics):
    events = metrics["checkpoint_work"].get("events", {})
    if label == "shipping":
        return (
            ["contaminated_record_control"]
            if any(
                value
                for key, value in events.items()
                if key.startswith(
                    ("record_", "invalid_record_", "capture_prefix_", "sliced_")
                )
            )
            else []
        )
    issues = []
    bg = record_publications(events)["background"]
    if (
        not bg["publications"]
        or not publication_counts_match(events)
        or events.get("invalid_record_calls")
        or events.get("invalid_record_publications")
        or bg["handoffs"]
    ):
        issues.append(label + "_invalid_publications")
    shared = "DENSE_REPLAY_SLICES" in POLICY_FLAGS[label]
    if bool(bg["shared"]) != shared or bool(events.get("sliced_calls")) != shared:
        issues.append(label + "_unproven_sharing_contrast")
    if bool(events.get("capture_prefix_reports")) != (
        "CAPTURE_SPLIT_PREFIX" in POLICY_FLAGS[label]
    ):
        issues.append(label + "_unproven_prefix_contrast")
    return issues


def record_contrast(control, treatment):
    """Hold source-record routing fixed across different capture schedules."""
    (a, am), (b, bm) = control, treatment

    def totals(metrics):
        lanes = record_publications(
            metrics.get("checkpoint_work", {}).get("events", {})
        )
        return {
            key: sum(lane[key] for lane in lanes.values())
            for key in ("callbacks", "items", "publications")
        }

    x, y = totals(am), totals(bm)
    issues = []
    if (
        not x["callbacks"]
        or not x["items"]
        or any(x[k] != y[k] for k in ("callbacks", "items"))
    ):
        issues.append("unmatched_persisted_record_work")
    if y["publications"] >= x["publications"]:
        issues.append("no_record_publication_saving")
    drift = None
    if not a.get("_ranking_proof") or not b.get("_ranking_proof"):
        issues.append("missing_record_rankings")
    else:
        drift = replacement_drift(a, b)
        if a["_ranking_proof"] != b["_ranking_proof"]:
            issues.append("replacement_order_vs_record_replay")
    return {"individual": x, "shared_prefix": y, "drift": drift, "review": issues}


def replay_probe_series(trials, device):
    records = tuple(r["arm"] for r, _ in trials) == comparison_arms(
        False, "record_shared_prefix"
    )
    labels = comparison_arms(
        False, "record_shared_prefix" if records else "paced_replay"
    )
    check(
        tuple(r["arm"] for r, _ in trials) == labels
        and not any(r.get("quiet_drain") for r, _ in trials),
        "expected the paced_replay or record_shared_prefix series in order",
    )
    # Reuse the same baseline and require an identical clock cap, seed,
    # workload, binary, driver and serving digest for every treatment.
    reports = [replay_probe_comparison([trials[0], t], device) for t in trials[1:]]
    issues = list(dict.fromkeys(i for report in reports for i in report["review"]))
    changes = {}
    for i, (label, (_, metrics)) in enumerate(zip(labels, trials, strict=True)):
        if i:
            changes[label] = {
                phase: sum(
                    x != y
                    for x, y in zip(
                        trials[i - 1][0]["_ranking_proof"][phase],
                        trials[i][0]["_ranking_proof"][phase],
                        strict=True,
                    )
                )
                for phase in ("before", "after")
            }
        if records:
            issues.extend(record_probe_review(label, metrics))
            continue
        for start, effect in enumerate(
            ("replay_pressure", "query_gap", "replay_paced"), 1
        ):
            if i < start and metrics["checkpoint_work"].get(effect + "_ns"):
                issues.append(label + "_unexpected_" + effect)
            if i == start and not replay_effect(metrics, effect):
                issues.append(label + "_no_ingestion_" + effect)
    extra = {}
    if records:
        contrast = record_contrast(trials[1], trials[3])
        issues.extend(contrast["review"])
        extra["record_contrast"] = contrast
        extra["negative_control_changed"] = any(changes["record_shared"].values())
    return {
        **extra,
        "diagnostic_only": True,
        "inserted": reports[0]["inserted"],
        "queries": REPLAY_QUERIES,
        "review": issues,
        "checkpoint_output_vs_shipping": {
            arm: report["checkpoint_output_change"]
            for arm, report in zip(labels[1:], reports, strict=True)
        },
        "changed_vs_previous": changes,
        "changed_vs_shipping": {
            arm: report["changed_queries"]
            for arm, report in zip(labels[1:], reports, strict=True)
        },
        "phase_skip_rates": {
            k: v for report in reports for k, v in report["phase_skip_rates"].items()
        },
        "arms": dict(zip(labels, (m for _, m in trials), strict=True)),
    }


def append_snapshot_issues(base, control, r, m):
    arm = "append_snapshot"
    issues = []
    if control.get("checkpoint_work", {}).get("append_snapshot_ns"):
        issues.append("contaminated_append_snapshot_control")
    if not r.get("_ranking_proof") or not base.get("_ranking_proof"):
        issues.append("missing_ordered_comparison")
    for name, trial, stats in (("shipping", base, control), (arm, r, m)):
        overlap = (stats.get("source_progress", {}).get("driver_timing") or {}).get(
            "vector_probe_writes", {}
        )
        if not trial.get("async_witness") or not overlap.get("writes_overlapping"):
            issues.append("missing_probe_overlap_" + name)
    return issues


def replay_probe_comparison(trials, device):
    """Keep short trials out of qualification and compare the complete search schedule."""
    [(base, control), (candidate, trial)] = trials
    quiet = candidate.get("quiet_drain", False)
    check(
        not base.get("quiet_drain")
        and (
            base["arm"] == candidate["arm"]
            if quiet
            else base["arm"] == "shipping" and candidate["arm"] != "shipping"
        ),
        "expected shipping then treatment or the same policy with quiet drain second",
    )
    labels = (base["arm"], candidate["arm"] + ("_quiet_drain" if quiet else ""))
    for receipt in (base, candidate):
        cap = verified_cap(receipt, device)
        check(cap and MATCHED_LIMITS.items() <= cap.items(), "missing probe limits")
        check(
            receipt.get("replay_probe")
            and inserted(receipt) > 0
            and receipt["flags"] == arm_args(receipt["arm"]),
            "wrong probe policy",
        )
    for key in (*MATCH, "seed_sha256", "read_cap", "profile_scans", "ordered_sha256"):
        check(
            key in base
            and key in candidate
            and base[key] == candidate[key]
            and (base[key] or key == "profile_scans"),
            "unmatched replay probe " + key,
        )
    changes = {
        phase: sum(
            x != y
            for x, y in zip(
                base["_ranking_proof"][phase],
                candidate["_ranking_proof"][phase],
                strict=True,
            )
        )
        for phase in ("before", "after")
    }
    issues = []
    if any(changes.values()):
        issues.append("changed_replacement_rankings")
    if candidate["arm"] == "coalesce_reopen" and not quiet:
        if not reopen_effect(control, trial, issues):
            issues.append("checkpoint_policy_not_exercised")
    if candidate["arm"] == "append_snapshot" and not quiet:
        issues.extend(append_snapshot_issues(base, control, candidate, trial))
        if not replay_effect(trial, "append_snapshot"):
            issues.append("no_append_snapshot_during_ingestion")
    if quiet and not (
        control["drain_probes"].get("intermediate")
        and trial["drain_probes"].get("suppressed")
    ):
        issues.append("no_drain_probe_contrast")
    for label, (r, m) in zip(labels, trials, strict=True):
        issues.extend(label + "_" + issue for issue in serving_progress_review(r, m))
        if r["arm"] == "storage_io" and not any(
            r["baseline"]["monotonic_ns"] <= t <= r["before_restart"]["monotonic_ns"]
            for t in m["checkpoint_work"].get("replay_pressure_ns", ())
        ):
            issues.append(label + "_no_observed_replay_pressure")
        if m["skips"] or m["errors"]:
            issues.append(label + "_serving")
        if m["replacement_rankings"]["changed"]:
            issues.append(label + "_restart_rankings")
        if m["checkpoint_work"].get("derived_worker_failures"):
            issues.append(label + "_derived_worker_failure")
        if m["checkpoint_work"].get("watchdog_exits"):
            issues.append(label + "_watchdog")
        if not m["checkpoints"]["written_bytes"]:
            issues.append(label + "_no_checkpoint")
        if not m["load_drain_window"]["checkpoint_overlap"].get("build_ns"):
            issues.append(label + "_checkpoint_overlap_unproven")
    return {
        "diagnostic_only": True,
        "inserted": inserted(base),
        "queries": REPLAY_QUERIES,
        "changed_queries": changes,
        "checkpoint_output_change": checkpoint_output_change(control, trial),
        "review": issues,
        "phase_skip_rates": {
            label: {
                phase: data["skips"] / data["arrivals"] if data["arrivals"] else None
                for phase, data in metrics["serving_phases"].items()
            }
            for label, (_, metrics) in zip(labels, trials, strict=True)
        },
        "arms": {labels[0]: control, labels[1]: trial},
    }


def review_refill_bytes(m, reference, findings):
    for metric in (
        "guest_read_bytes_per_row",
        "read_bytes_per_row_through_validation",
    ):
        baseline = reference.get(metric, 0)
        if not baseline or not m.get(metric, 0):
            findings.append("missing_refill_" + metric)
        elif m[metric] > baseline:
            findings.append("higher_refill_" + metric)


def grouped_reads(work):
    calls, entries, size = (
        work.get("published.delta.window_" + field, {}).get("total", 0)
        for field in ("calls", "entries", "bytes")
    )
    return calls if calls < entries and 0 < size <= calls * 1048576 else 0


POLICY_PARENT = {
    "query_scope": "storage_io",
    "paced_replay": "query_scope",
    "flatten_scans": "flatten_defer",
    "flatten_stages": "flatten_scans",
    "flatten_inputs": "flatten_stages",
    "coalesce_growth": "defer_obsolete",
    "obsolete_full_cost": "coalesce_growth",
    "flatten_prefix": "flatten_centroids",
    "flatten_members": "flatten_prefix",
    "flatten_centroids": "flatten_inputs",
    "flatten_window": "flatten_defer",
    "broad_flatten": "broad",
    "flat_base": "broad",
    "coalesce_broad": "broad",
    "broad_directory": "broad_flatten",
    "broad_refill": "broad_directory",
    "reserve_scan_edges": "scan_edges",
    "delta_reserved": "delta_scan_edges",
    "delta_paired": "delta_reserved",
    "paired_members": "delta_paired",
    "planned_reserved": "checkpoint_plan",
    "record_plan": "record_replay",
    "record_prefix": "record_replay",
    "record_prefix_plan": "record_prefix",
    "record_shared": "record_replay",
    "record_shared_prefix": "record_shared",
    "record_handoff": "record_shared",
    "record_shared_plan": "record_shared_prefix",
    "record_shared_logical": "record_shared_prefix",
    "planned_prefix": "planned_reserved",
    "planned_paired": "planned_reserved",
    "planned_elastic": "planned_paired",
    "planned_refill": "checkpoint_plan",
    "row_reserved": "row_lifecycle",
    "row_paired": "row_reserved",
    "delta_patch_reads": "patch_window",
    "group_delta_reads": "delta_patch_reads",
    "replay_handoff": "capture",
    "row_tail": "rows",
    "row_wal": "rows",
    "row_repack": "row_wal",
    "row_batch": "row_repack",
    "row_pack": "row_batch",
    "row_edges": "row_pack",
    "row_io": "row_pack",
    "row_cache": "row_edges",
    "row_directory": "row_cache",
    "row_bounds": "row_directory",
    "row_overflow": "row_bounds",
    "timed_rotation": "rotation",
    "row_sort": "row_overflow",
    "row_nodes": "row_sort",
    "row_inherit": "row_nodes",
}


CPU_POLICIES = ("row_bounds", "row_overflow", "row_sort")
DIRECTORY_POLICIES = ("row_directory", *CPU_POLICIES, "row_nodes", "row_inherit")


def lifecycle_publications(counters):
    """Only published WAL prefixes count. Retain separate adaptive evidence."""
    work = counters.get("work", {})

    def peak(field):
        return max(
            work.get(f"published.{kind}.{field}", {}).get("max", 0)
            for kind in ("full", "compact_deltas", "delta")
        )

    groups = counters.get("matched_row_layouts", {})
    return {
        "folded_runs": counters.get("events", {}).get("wal_folded_runs", 0),
        "peak_row_manifests": peak("row_manifests"),
        "matched_publications": sum(v["count"] for v in groups.values()),
        "peak_row_debts": peak("row_debts"),
        "adaptive_publications": sum(
            v["count"] for k, v in groups.items() if k.split(".")[1:2] == ["row_burst"]
        ),
    }


def record_publications(events):
    """Do not count failed applies or forced visibility drains as sharing wins."""
    result = {}
    for lane in ("background", "forced"):
        totals = {
            field: events.get(f"record_{lane}_{field}", 0)
            for field in ("publications", "callbacks", "items", "shared", "handoffs")
        }
        count = totals["publications"]
        totals["callbacks_per_publication"] = (
            totals["callbacks"] / count if count else None
        )
        result[lane] = totals
    return result


def publication_counts_match(events):
    # Attempts can fail before publication. The reverse is impossible.
    publications = record_publications(events)
    lanes = publications.values()
    background = publications["background"]
    return (
        all(
            a["shared"] <= a["publications"] <= a["items"]
            and a["handoffs"] <= a["publications"]
            and a["callbacks"] >= a["publications"] + a["shared"]
            for a in lanes
        )
        and sum(a["callbacks"] for a in lanes) <= events.get("record_records", 0)
        and sum(a["items"] for a in lanes) <= events.get("record_items", 0)
        and sum(a["publications"] for a in lanes) <= events.get("record_calls", 0)
        and background["shared"] <= events.get("sliced_calls", 0)
        and background["callbacks"]
        <= background["publications"] + 15 * background["shared"]
    )


def comparison_arms(checkpoint_policies, policy):
    if policy is not None:
        check(
            not checkpoint_policies
            and (policy in POLICY_FLAGS or policy in ("layouts", "packed_lifecycle")),
            "invalid policy selection",
        )
        if policy == "paced_replay":
            return (*comparison_arms(False, "query_scope"), policy)
        if policy in PLANNED_REWRITES:
            return (
                *comparison_arms(False, PLANNED_REWRITES[policy]),
                "checkpoint_plan",
                policy,
            )
        if policy == "broad_plan":
            return ("shipping", "broad", "checkpoint_plan", policy)
        if policy == "broad_defer":
            return ("shipping", "broad", "defer_wide", policy)
        if policy == "logical_reopen":
            return ("shipping", "checkpoint_stages", "logical_stages", policy)
        if policy == "logical_stages":
            return ("shipping", "checkpoint_stages", policy)
        if policy == "checkpoint_stages":
            return ("shipping", "checkpoint_plan", "flatten_stages", policy)
        if policy == "group_delta_reads":
            return ("shipping", "patch_window", "delta_patch_reads", policy)
        if policy in (
            "broad_directory",
            "broad_refill",
            "flatten_centroids",
            "flatten_prefix",
            "flatten_members",
            "flatten_stages",
            "delta_paired",
            "planned_prefix",
            "planned_paired",
            "planned_elastic",
            "paired_members",
            "record_prefix_plan",
            "record_handoff",
            "record_shared_prefix",
            "obsolete_full_cost",
            "record_shared_plan",
            "record_shared_logical",
        ):
            return (*comparison_arms(False, POLICY_PARENT[policy]), policy)
        if policy in POLICY_PARENT:
            return ("shipping", POLICY_PARENT[policy], policy)
        # A bundle comparison using the original driver's row_pack arm.
        # The separate row_pack policy still requires its row_batch parent.
        if policy == "packed_lifecycle":
            return ("shipping", "row_pack")
        if policy == "layouts":
            return ("shipping", "broad", "rows")
        return ("shipping", policy)
    return CHECKPOINT_ARMS if checkpoint_policies else ARMS


def review_planned_prefix(receipts, report):
    """Count skipped immutable segments even when no old leaf survives."""
    flags = report["review"]
    candidate, metrics = receipts["planned_prefix"]
    costs = {}
    skipped = 0
    for label in ("planned_reserved", "planned_prefix"):
        receipt, trial = receipts[label]
        if not receipt.get("_ranking_proof") or receipt[
            "_ranking_proof"
        ] != candidate.get("_ranking_proof"):
            flags.append("missing_or_different_parent_order")
        stats = trial.get("checkpoint_work", {})
        work = stats.get("work", {})
        count = stats.get("events", {}).get("worker.delta.true", 0)
        prefix = "worker.delta.true.reader_"
        fields = (
            "prefix_segments",
            "latest_rows",
            "prior_rows",
            "inherited_scans",
            "captured_costs",
        )
        values = [work.get(prefix + field, {}) for field in fields]
        blocks = stats.get("stages_ms", {}).get(prefix + "blocks", {})
        if not count or any(
            x.get("samples") != count or x.get("total", -1) < 0
            for x in (*values, blocks)
        ):
            flags.append("incomplete_prefix_evidence_" + label)
            continue
        segments, latest, prior, inherited, captured = (x["total"] for x in values)
        if captured or (label == "planned_reserved" and (inherited or segments)):
            flags.append("contaminated_prefix_" + label)
        if label == "planned_prefix":
            skipped = segments
        if latest <= 0 or blocks["total"] <= 0:
            flags.append("missing_prefix_work_" + label)
            continue
        costs[label] = blocks["total"] / (latest + prior + inherited)
        pubs = [
            work.get("published.delta." + field, {})
            for field in ("page_plan_calls", "scan_edge_bytes", "edge_hint_bytes")
        ]
        if (
            not pubs[0].get("samples")
            or any(
                x.get("samples") != pubs[0]["samples"] or not x.get("total")
                for x in pubs
            )
            or pubs[1]["total"] > pubs[2]["total"]
            or stats.get("events", {}).get("invalid_page_plan")
        ):
            flags.append("missing_prefix_planning_" + label)
    report["reader_blocks_ms_per_directory"] = costs
    if len(costs) == 2 and costs["planned_prefix"] >= costs["planned_reserved"]:
        flags.append("no_prefix_preparation_saving")
    for label in ("shipping", "planned_reserved"):
        for field in (
            "guest_reads_per_row",
            "reads_per_row_through_validation",
            "guest_write_bytes_per_row",
            "write_bytes_per_row_through_validation",
        ):
            ratio = 1.05 if "write_bytes" in field else 1
            if not 0 < metrics.get(field, 0) < ratio * receipts[label][1].get(field, 0):
                flags.append("prefix_" + field + "_vs_" + label)
    return skipped


def review_classic_inheritance(receipts, report):
    """Compare all physical reads and setup work per logical admission."""
    prefix = "worker.delta.true"
    findings = report["review"]
    base, control = receipts["shipping"]
    candidate, metrics = receipts["classic_inherit"]
    if "_ranking_proof" not in base or "_ranking_proof" not in candidate:
        findings.append("missing_ordered_comparison")
    for field in ("guest_reads_per_row", "reads_per_row_through_validation"):
        if not 0 < metrics.get(field, 0) < control.get(field, 0):
            findings.append("no_saving_" + field)
    rates = []
    for trial in (control, metrics):
        stats = trial.get("checkpoint_work", {})
        count = stats.get("events", {}).get(prefix, 0)
        counts = [
            stats.get("work", {}).get(prefix + ".reader_" + name, {})
            for name in (
                "prior_rows",
                "inherited_scans",
                "captured_costs",
                "resolved_costs",
                "latest_rows",
            )
        ]
        times = [
            stats.get("stages_ms", {}).get(prefix + ".reader_" + name, {})
            for name in ("blocks", "scan")
        ]
        if not count or any(v.get("samples") != count for v in (*counts, *times)):
            findings.append("incomplete_classic_admission")
            return 0
        prior, inherited, captured, resolved, latest = (v["total"] for v in counts)
        if trial is control:
            if inherited or captured:
                findings.append("inheritance_in_control")
            if not prior or not resolved:
                findings.append("missing_classic_debt")
        elif not inherited or not captured:
            findings.append("incomplete_classic_reuse")
        # Unchanged directories must remain in the denominator even when
        # their metadata is inherited without a single mapped page access.
        units = prior + inherited + latest + captured + resolved
        if not units or any(t["total"] <= 0 for t in times):
            findings.append("missing_classic_timing")
            return 0
        rates.append(sum(t["total"] for t in times) / units)
    if rates[1] >= rates[0]:
        findings.append("no_classic_admission_saving")
    return inherited + captured


def review_scan_edges(arm, parent, receipts, report):
    base, control = receipts["shipping"]
    r, m = receipts[arm]
    prefix = "worker.delta.true."
    rates = []
    triggered = 0
    reference = receipts[parent][1] if parent else control
    for trial in (reference, m):
        stats = trial.get("checkpoint_work", {})
        count = stats.get("events", {}).get("worker.delta.true", 0)
        values = [
            stats.get("work", {}).get(prefix + field, {})
            for field in (
                "reader_latest_rows",
                "reader_prior_rows",
                "reader_hint_bytes",
            )
        ]
        duration = stats.get("stages_ms", {}).get(prefix + "reader_blocks", {})
        if not count or any(v.get("samples") != count for v in (*values, duration)):
            break
        latest, prior, hinted = (v["total"] for v in values)
        if latest + prior <= 0 or duration["total"] <= 0:
            break
        if arm != "metadata_pages":
            if hinted:
                report["review"].append("unexpected_read_advice")
            if arm in (
                "delta_scan_edges",
                "delta_reserved",
                "delta_paired",
                "planned_reserved",
                "planned_paired",
                "planned_elastic",
            ) and any(
                stats.get("work", {})
                .get(f"published.{kind}.edge_hint_bytes", {})
                .get("total", 0)
                for kind in ("full", "compact_deltas")
            ):
                report["review"].append("retention_outside_delta")
            edges = stats.get("work", {}).get("published.delta.edge_hint_bytes", {})
            latest_time = stats.get("stages_ms", {}).get(prefix + "reader_latest", {})
            if (
                not edges.get("samples")
                or not latest
                or latest_time.get("samples") != count
                or latest_time["total"] <= 0
            ):
                break
            hinted = edges["total"]
            if arm == "delta_scan_edges" and trial is m:
                selected = stats.get("work", {}).get(
                    "published.delta.scan_edge_bytes", {}
                )
                if (
                    selected.get("samples") != edges["samples"]
                    or not 0 <= selected["total"] <= hinted
                ):
                    report["review"].append("missing_scan_edge_counts")
                elif hinted:
                    report["scan_edge_share"] = [selected["total"] / hinted]
                    if selected["total"] == 0:
                        report["review"].append("no_directory_edges_retained")
            if arm in ("planned_reserved", "planned_paired", "planned_elastic"):
                work = stats.get("work", {})
                if stats.get("events", {}).get("invalid_page_plan"):
                    report["review"].append("invalid_page_plan")
                plans = work.get("published.delta.page_plan_calls", {})
                if not plans.get("total") or plans.get("samples") != edges.get(
                    "samples"
                ):
                    report["review"].append("missing_planned_publications")
                if arm == "planned_reserved" and trial is reference and hinted:
                    report["review"].append("metadata_hints_in_planner_control")
            if parent:
                selected = stats.get("work", {}).get(
                    "published.delta.scan_edge_bytes", {}
                )
                if (
                    selected.get("samples") != edges["samples"]
                    or not 0 <= selected["total"] <= hinted
                    or (
                        not hinted
                        and not (arm == "planned_reserved" and trial is reference)
                    )
                ):
                    report["review"].append("missing_scan_edge_counts")
                    break
                report.setdefault("scan_edge_share", []).append(
                    selected["total"] / hinted if hinted else 0
                )
                hinted = selected["total"]
            report.setdefault("latest_ms_per_directory", []).append(
                latest_time["total"] / latest
            )
        if trial is control and hinted:
            report["review"].append("metadata_hints_in_control")
        if trial is m:
            triggered = hinted
        rates.append(duration["total"] / (latest + prior))
    if arm != "metadata_pages":
        if parent:
            shares = report.get("scan_edge_share", [])
            if arm == "planned_elastic":
                for metric in (
                    "observed_search_reads_per_row",
                    "observed_search_read_bytes_per_row",
                ):
                    if not (reference.get(metric, 0) > 0 and m.get(metric, 0) > 0):
                        report["review"].append("missing_" + metric)
                    elif m[metric] > reference[metric] or (
                        metric == "observed_search_reads_per_row"
                        and m[metric] == reference[metric]
                    ):
                        report["review"].append("no_saving_" + metric)
                for side in (reference, m):
                    history = side.get("checkpoint_work", {})
                    work = history.get("work", {})
                    peak = work.get("published.delta.scan_edge_bytes", {}).get("max", 0)
                    report.setdefault("peak_scan_edge_bytes", []).append(peak)
                    if not 0 < peak <= (40 if side is m else 32) * 1024**2:
                        report["review"].append("invalid_edge_peak")
                    if bool(history.get("events", {}).get("extended_delta_edges")) != (
                        side is m
                    ):
                        report["review"].append("missing_or_unmatched_extended_edges")
                    if history.get("events", {}).get("invalid_extended_edges"):
                        report["review"].append("invalid_extended_edges")
            elif arm in ("row_paired", "delta_paired", "planned_paired"):
                # More useful boundaries can fit in fewer advised pages.
                # Verify actual padding, then rely on the I/O and time gates.
                for side in (reference, m):
                    counters = side.get("checkpoint_work", {}).get("work", {})
                    padded = counters.get("published.delta.scan_padding_bytes", {})
                    if (
                        not padded.get("samples")
                        or padded["samples"]
                        != counters.get("published.delta.scan_edge_bytes", {}).get(
                            "samples"
                        )
                        or (padded["total"] > 0) != (side is m)
                    ):
                        report["review"].append(
                            "missing_or_unmatched_directory_padding"
                        )
                        break
            elif len(shares) != 2 or shares[1] <= shares[0]:
                report["review"].append("no_scan_edge_priority_gain")
            if "_ranking_proof" not in receipts[parent][0] or receipts[parent][0].get(
                "_ranking_proof"
            ) != r.get("_ranking_proof"):
                report["review"].append("missing_or_different_parent_order")
            if arm in (
                "reserve_scan_edges",
                "delta_reserved",
                "delta_paired",
                "planned_reserved",
                "planned_paired",
                "planned_elastic",
            ):
                for key in ("guest_reads_per_row", "reads_per_row_through_validation"):
                    if not 0 < m.get(key, 0) < control.get(key, 0):
                        report["review"].append("no_saving_" + key + "_vs_shipping")
        latest_rates = report.get("latest_ms_per_directory", [])
        if len(latest_rates) != 2 or latest_rates[1] >= latest_rates[0]:
            report["review"].append("no_latest_directory_saving")
        if (
            not 0
            < m.get("reads_per_row_through_validation", 0)
            < reference.get("reads_per_row_through_validation", 0)
        ):
            report["review"].append("no_validation_read_saving")
    if len(rates) != 2 or rates[1] >= rates[0]:
        report["review"].append("no_reader_blocks_saving_per_directory")
    if (
        not 0
        < m.get("guest_reads_per_row", 0)
        < reference.get("guest_reads_per_row", 0)
    ):
        report["review"].append("no_physical_read_saving")
    if arm not in ("row_reserved", "row_paired") and (
        "_ranking_proof" not in base or "_ranking_proof" not in r
    ):
        report["review"].append("missing_ordered_comparison")
    return triggered


def review_source_metadata(receipts, report):
    """Require actual metadata coverage and account for deferred payload reads."""
    costs = report["source_restart"] = {}
    flags = report["review"]
    for label in ("shipping", "source_metadata"):
        receipt, stats = receipts[label]
        restart = stats.get("restart_observations", {})
        ready = stats.get("recovered_ready_s", 0)
        lexical = restart.get("lexical_witness_s", 0)
        query = stats.get("recovered_query_s", 0)
        device = receipt.get("read_cap", {}).get("initial", {}).get("device")
        io = restart.get("through_query_devices", {}).get(device, {})
        stores = [
            entry
            for entry in restart.get("source_opens", [])
            if entry["blocks"] and 0 <= entry["logged_s"] <= ready
        ]
        if not (
            0 < ready <= lexical <= query <= restart.get("device_sample_s", 0)
            and device
            and 0 < io.get("rios", 0) <= io.get("rbytes", 0)
            and stores
            and all("metadata_blocks" in entry for entry in stores)
        ):
            flags.append("missing_source_evidence_" + label)
            return False
        largest = max(stores, key=lambda entry: entry["blocks"])
        if not all(0 <= x["metadata_blocks"] <= x["blocks"] for x in stores):
            flags.append("invalid_source_metadata_" + label)
            return False
        if (largest["metadata_blocks"] > 0) != (label == "source_metadata") or (
            label == "shipping" and any(x["metadata_blocks"] for x in stores)
        ):
            flags.append("unexpected_source_metadata_" + label)
            return False
        costs[label] = {
            "largest_store": largest,
            "metadata_block_fraction": largest["metadata_blocks"] / largest["blocks"],
            "lexical_s": lexical - ready,
            "dense_s": query - lexical,
            "through_query_s": query,
            "reads": io["rios"],
            "bytes": io["rbytes"],
        }
    if costs["source_metadata"]["bytes"] >= 1.05 * costs["shipping"]["bytes"]:
        flags.append("source_reopen_byte_amplification")
    for key in ("reads", "through_query_s"):
        if costs["source_metadata"][key] >= costs["shipping"][key]:
            flags.append("no_source_saving_" + key)
    return True


def review_reopen_plan(receipts, findings):
    """Isolate restart planning from the logical checkpoint representation."""
    proven = True
    observations = {}
    for label in ("logical_stages", "logical_reopen"):
        r, stats = receipts[label]
        restart = stats.get("restart_observations", {})
        end = restart.get("device_sample_s", 0)
        planned = label == "logical_reopen"
        device = r.get("read_cap", {}).get("initial", {}).get("device")
        counters = restart.get("through_query_devices", {}).get(device, {})
        query = stats.get("recovered_query_s", 0)
        if not (
            device
            and 0 < query <= end
            and 0 < counters.get("rios", 0) <= counters.get("rbytes", 0)
        ):
            findings.append("missing_reopen_io_" + label)
            proven = False
        else:
            observations[label] = (query, counters)
        plans = restart.get("node_plans")
        if (
            plans is None
            or (plans and not planned)
            or (
                planned
                and not any(
                    0 <= p["logged_s"] <= query
                    and 0
                    < p["calls"] * 8192
                    <= p["bytes"]
                    <= min(p["calls"] * 1024**2, 8 * 1024**2)
                    and p["bytes"] % 4096 == 0
                    for p in plans
                )
            )
        ):
            findings.append("unexpected_reopen_plan_" + label)
            proven = False
    if len(observations) == 2:
        baseline, before = observations["logical_stages"]
        elapsed, after = observations["logical_reopen"]
        if after["rios"] >= before["rios"]:
            findings.append("no_reopen_read_saving")
        if after["rbytes"] >= before["rbytes"] * 1.05:
            findings.append("reopen_byte_amplification")
        if elapsed >= baseline:
            findings.append("no_reopen_latency_saving")
    return proven


def review_checkpoint_stages(receipts, arm, report):
    """Require both checkpoint kinds and isolate each planner's marginal benefit."""
    candidate, metrics = receipts[arm]
    findings = report["review"]
    logical = arm in ("logical_stages", "logical_reopen")
    combined = logical or arm == "checkpoint_stages"
    exercised = True
    for label, (receipt, stats) in receipts.items():
        if label == "logical_reopen" and arm != label:
            continue
        if not logical and label == "logical_stages":
            continue
        if (
            not combined
            and arm
            not in (
                "flatten_inputs",
                "flatten_centroids",
                "flatten_prefix",
                "flatten_members",
            )
            and label not in ("shipping", arm)
        ):
            continue
        if label == "flatten_members" and arm != label:
            continue
        if label == "flatten_prefix" and arm not in (label, "flatten_members"):
            continue
        if arm == "flatten_inputs" and label == "flatten_centroids":
            continue
        history = stats.get("checkpoint_work", {})
        events = history.get("events", {})
        work = history.get("work", {})

        def total(key, work=work):
            return work.get("published." + key, {}).get("total", 0)

        for kind in ("full", "delta"):
            if not total(kind + ".bytes"):
                findings.append("missing_" + kind + "_publication_" + label)
                exercised = False
        for planner in ("scan", "page", "directory"):
            error = "invalid_" + planner + "_plan"
            if events.get(error):
                findings.append(error + "_" + label)
                exercised = False
        both = label in ("checkpoint_stages", "logical_stages", "logical_reopen")
        delta = both or label == "checkpoint_plan"
        inputs = label in (
            "flatten_inputs",
            "flatten_centroids",
            "flatten_prefix",
            "flatten_members",
        )
        full = both or label == "flatten_stages" or inputs
        retained = label in ("flatten_prefix", "flatten_members")
        if (label == "flatten_members") != bool(events.get("member_attempts")) or (
            label == "flatten_members" and not events.get("member_extensions")
        ):
            findings.append("unexpected_member_retention_" + label)
            exercised = False
        if (
            events.get("invalid_prefix")
            or bool(events.get("prefix_plans")) != retained
            or (not retained and events.get("prefix_attempts"))
        ):
            findings.append("unexpected_node_prefix_" + label)
            exercised = False
        # Retention can eliminate all cold hints in the two later passes.
        if (
            events.get("invalid_centroid_plan")
            or (
                not retained
                and bool(events.get("centroid_plans")) != (label == "flatten_centroids")
            )
            or (
                not retained
                and label != "flatten_centroids"
                and events.get("centroid_attempts")
            )
        ):
            findings.append("unexpected_centroid_plan_" + label)
            exercised = False
        if not retained and bool(events.get("scan_input_plans")) != inputs:
            findings.append("unexpected_scan_inputs_" + label)
            exercised = False
        if logical:
            wal = history.get("broad_eligible_layouts", {}).get("delta", {})
            if label in ("logical_stages", "logical_reopen"):
                if not wal.get("logical_wal"):
                    findings.append(
                        "missing_logical_wal_publication"
                        if label == arm
                        else "missing_logical_wal_control"
                    )
                    exercised = False
                elif not wal.get("logical_captured"):
                    findings.append("missing_captured_costs_" + label)
                    exercised = False
            elif not wal.get("accelerated_wal") or wal.get("logical_wal"):
                findings.append("missing_accelerated_wal_" + label)
                exercised = False
        if bool(total("delta.page_plan_calls")) != delta:
            findings.append("unexpected_delta_activity_" + label)
            exercised = False
        fields = (
            "deferred_patches",
            "scan_plan_calls",
            "page_plan_calls",
            "directory_plan_calls",
        )
        if (
            any(bool(total("full." + field)) != full for field in fields)
            or bool(events.get("combined_full_plans")) != full
        ):
            findings.append("unexpected_full_activity_" + label)
            exercised = False
        if label == arm:
            continue
        if not receipt.get("_ranking_proof") or receipt[
            "_ranking_proof"
        ] != candidate.get("_ranking_proof"):
            findings.append("missing_or_different_order_vs_" + label)
        if label == "shipping" and combined:
            # The planners can save device reads without reducing encoded bytes.
            # Report that distinction even if every subplan fired.
            if (
                not 0
                < metrics["checkpoint_bytes_per_row"]
                < stats["checkpoint_bytes_per_row"]
            ):
                findings.append("no_checkpoint_amplification_saving")
            if (
                metrics["rows_per_s_through_catchup"]
                <= stats["rows_per_s_through_catchup"]
            ):
                findings.append("no_faster_searchable_convergence")
        if label != "shipping" and arm not in (
            "flatten_inputs",
            "flatten_centroids",
            "flatten_prefix",
            "flatten_members",
        ):
            comparison = review(candidate, metrics, stats)
            report["percent_vs_" + label] = comparison["percent_vs_shipping"]
            report["review_vs_" + label] = comparison["review"]
            if comparison["review"]:
                findings.append("review_vs_" + label)
        if arm == "logical_reopen" and label == "logical_stages":
            # Reopen happens after consolidation and ingestion. Requiring
            # savings in those earlier windows would select for noise.
            exercised = review_reopen_plan(receipts, findings) and exercised
            continue
        if logical and label == "checkpoint_stages":
            # This pair isolates scan deferral with both read plans active.
            if (
                not 0
                < metrics["checkpoint_bytes_per_row"]
                < stats["checkpoint_bytes_per_row"]
            ):
                findings.append("no_deferral_saving")
            for field in ("guest_reads_per_row", "reads_per_row_through_validation"):
                if not 0 < metrics.get(field, 0) < stats.get(field, 0) * 1.05:
                    findings.append("read_amplification_" + field + "_vs_" + label)
        else:
            for field in ("guest_reads_per_row", "reads_per_row_through_validation"):
                if not 0 < metrics.get(field, 0) < stats.get(field, 0):
                    findings.append("no_saving_" + field + "_vs_" + label)
        for field in (
            "guest_write_bytes_per_row",
            "write_bytes_per_row_through_validation",
        ):
            limit = stats.get(field, 0) * (1 if logical else 1.05)
            if not 0 < metrics.get(field, 0) < limit:
                findings.append("write_amplification_" + field + "_vs_" + label)
    return exercised


def review_logical_wal(arm, base, control, r, m, report):
    counters = m.get("checkpoint_work", {})
    wal = counters.get("broad_eligible_layouts", {}).get("delta", {})
    triggered = wal.get("logical_wal", 0)
    prior = (
        control.get("checkpoint_work", {})
        .get("broad_eligible_layouts", {})
        .get("delta", {})
    )
    if triggered and not wal.get("logical_captured"):
        report["review"].append("missing_captured_costs_" + arm)
    if not prior.get("accelerated_wal") or prior.get("logical_wal"):
        report["review"].append("missing_accelerated_wal_control")
    if not base.get("_ranking_proof") or not r.get("_ranking_proof"):
        report["review"].append("missing_ordered_comparison")
    for field in (
        "checkpoint_bytes_per_row",
        "guest_write_bytes_per_row",
        "write_bytes_per_row_through_validation",
    ):
        if not 0 < m.get(field, 0) < control.get(field, 0):
            report["review"].append("no_saving_" + field)
    for field in (
        "guest_reads_per_row",
        "reads_per_row_through_validation",
    ):
        if not 0 < m.get(field, 0) < control.get(field, 0) * 1.05:
            report["review"].append("read_amplification_" + field)
    return triggered


def planned_rewrite_effect(arm, receipts, findings):
    """Require both isolated interventions and both effects in the combined run."""
    delay = PLANNED_REWRITES[arm]
    event = {
        "defer_obsolete": "count",
        "coalesce_growth": "extended",
        "obsolete_full_cost": "full_cost_advances",
    }[delay]
    active = True
    for label in ("shipping", delay, "checkpoint_plan", arm):
        counters = receipts[label][1].get("checkpoint_work", {})
        events = counters.get("events", {})
        calls = (
            counters.get("work", {})
            .get("published.delta.page_plan_calls", {})
            .get("total", 0)
        )
        if events.get("invalid_page_plan") or (calls > 0) != (
            label in ("checkpoint_plan", arm)
        ):
            findings.append("unexpected_page_plan_" + label)
            active = False
        resumed = counters.get("resumed_obsolete_layouts", {})
        count = sum(row["count"] for row in resumed.values())
        if label in (delay, arm):
            valid = (
                resumed.get("advanced", {}).get(event, 0) > 0
                and count == events.get("wide_resumed", 0)
                and (
                    delay == "obsolete_full_cost"
                    or not any(row.get("held_above_delta") for row in resumed.values())
                )
                and (
                    delay != "defer_obsolete"
                    or not any(row.get("extended") for row in resumed.values())
                )
            )
        else:
            valid = not count and not events.get("wide_resumed")
        if not valid:
            findings.append("unexpected_rewrite_delay_" + label)
            active = False
    # A cheaper delta can move more work into the eventual full rewrite.
    # Include device traffic through validation for every matched reference.
    for label in ("shipping", delay, "checkpoint_plan"):
        # The shared combination gate checks writes against both parents.
        fields = ["reads_per_row_through_validation"]
        if label == "shipping":
            fields.append("write_bytes_per_row_through_validation")
        for field in fields:
            if (
                not 0
                < (receipts[arm][1].get(field) or 0)
                < (receipts[label][1].get(field) or 0)
            ):
                findings.append(f"no_saving_{field}_vs_{label}")
    return int(active)


def compare(receipts, *, checkpoint_policies=False, policy=None):
    arms = comparison_arms(checkpoint_policies, policy)
    check(set(receipts) == set(arms), "unmatched comparison arms")
    base = receipts["shipping"][0]
    cap = verified_cap(base)
    reference_audit = recovery_evidence(base)
    for receipt, _ in receipts.values():
        check(
            receipt.get("prior_linux_defaults", False)
            is base.get("prior_linux_defaults", False),
            "unmatched Linux defaults",
        )
        check(
            receipt.get("posting_lifecycle", {}).get("probe_sha256")
            == base.get("posting_lifecycle", {}).get("probe_sha256"),
            "unmatched posting lifecycle",
        )
        check(
            receipt.get("audit_mode", "sample") == base.get("audit_mode", "sample"),
            "unmatched recovery audits",
        )
        audit = recovery_evidence(receipt)
        if audit:
            check(
                audit["ids_sha256"] == reference_audit["ids_sha256"],
                "different recovered ID sets",
            )
        check(verified_cap(receipt) == cap, "unmatched read limits")
        check(
            receipt.get("async_witness", False) == base.get("async_witness", False),
            "unmatched witness scheduling",
        )
        check(
            receipt.get("profile_scans", False) == base.get("profile_scans", False),
            "unmatched scan profiling",
        )
        check(
            inserted(receipt) == inserted(base)
            and receipt.get("seed_sha256") == base.get("seed_sha256"),
            "unmatched seed",
        )
    for field in MATCH:
        value = base[field]
        check(
            value or (field == "oracle_sha256" and base["rows"] == N),
            f"missing {field}",
        )
        check(
            all(r[field] == value for r, _ in receipts.values()), f"unmatched {field}"
        )
    control = receipts["shipping"][1]
    result = {}
    for arm in arms:
        r, m = receipts[arm]
        check(r["arm"] == arm, "wrong comparison arm")
        check(
            ("effort_sweep" in m) == ("effort_sweep" in control),
            "unmatched effort sweep",
        )
        check(
            ("validation_io" in m) == ("validation_io" in control),
            "unmatched validation interval",
        )
        check(
            all(
                bool(m.get(key)) == bool(control.get(key))
                for key in ("replacement_warm", "reopened_warm")
            ),
            "unmatched replacement warm interval",
        )
        report = review(r, m, control)
        if r.get("profile_scans"):
            report["review"].append("diagnostic_scan_profile")
        # A combined improvement over shipping can conceal a regression
        # from the last switch. Compare against its actual parent too.
        packed = arm == "row_packed_idle" or (
            arm == "row_pack" and policy == "packed_lifecycle"
        )
        parent = POLICY_PARENT.get(arm)
        if parent in receipts:
            ref = receipts[parent][1]
            isolated = review(r, m, ref)
            report[f"checkpoint_output_vs_{parent}"] = isolated[
                "checkpoint_output_vs_shipping"
            ]
            report[f"percent_vs_{parent}"] = isolated["percent_vs_shipping"]
            report[f"review_vs_{parent}"] = isolated["review"]
            if isolated["review"]:
                report["review"].append(f"review_vs_{parent}")
        else:
            parent = None
        for metric in (
            "checkpoint_bytes_per_row",
            "guest_read_bytes_per_row",
            "read_bytes_per_row_through_validation",
            "guest_reads_per_row",
            "reads_per_row_through_validation",
            "guest_write_bytes_per_row",
            "write_bytes_per_row_through_validation",
            "recovered_ready_s",
            "recovered_query_s",
        ):
            for baseline in ("shipping", parent):
                if baseline is None:
                    continue
                reference = receipts[baseline][1].get(metric)
                if reference and metric in m:
                    report[f"percent_vs_{baseline}"][metric] = 100 * (
                        m[metric] / reference - 1
                    )
        if arm in POLICY_FLAGS:
            counters = m.get("checkpoint_work", {})
            if "DENSE_RECORD_BOUNDARIES" in POLICY_FLAGS[arm]:
                events = counters.get("events", {})
                triggered = events.get("record_calls", 0)
                if events.get("invalid_record_calls"):
                    report["review"].append("invalid_record_calls")
                if (
                    control.get("checkpoint_work", {})
                    .get("events", {})
                    .get("record_calls")
                ):
                    report["review"].append("contaminated_record_control")
                calls = (
                    counters.get("work", {})
                    .get("published.delta.page_plan_calls", {})
                    .get("total", 0)
                )
                expects_prefix = "CAPTURE_SPLIT_PREFIX" in POLICY_FLAGS[arm]
                if events.get("invalid_record_publications"):
                    report["review"].append("invalid_record_publications")
                if "DENSE_REPLAY_SLICES" in POLICY_FLAGS[arm]:
                    report["record_publications"] = record_publications(events)
                    if not events.get("sliced_calls") or not events.get(
                        "record_background_shared"
                    ):
                        report["review"].append("missing_shared_publication")
                    if not publication_counts_match(events):
                        report["review"].append("unmatched_record_publications")
                    if arm == "record_handoff":
                        if not events.get("record_background_handoffs"):
                            report["review"].append("missing_checkpoint_handoff")
                    elif events.get("record_background_handoffs"):
                        report["review"].append("unexpected_checkpoint_handoff")
                    if arm == "record_shared":
                        prior_events = (
                            receipts["record_replay"][1]
                            .get("checkpoint_work", {})
                            .get("events", {})
                        )
                        control_publications = record_publications(prior_events)
                        report["record_control_publications"] = control_publications
                        if (
                            not control_publications["background"]["publications"]
                            or not publication_counts_match(prior_events)
                            or prior_events.get("invalid_record_publications")
                            or prior_events.get("record_background_shared")
                            or prior_events.get("sliced_calls")
                        ):
                            report["review"].append("invalid_unshared_reference")
                if bool(events.get("capture_prefix_reports")) != expects_prefix:
                    report["review"].append(
                        "missing_capture_prefix"
                        if expects_prefix
                        else "unexpected_capture_prefix"
                    )
                if (
                    control.get("checkpoint_work", {})
                    .get("events", {})
                    .get("capture_prefix_reports")
                ):
                    report["review"].append("contaminated_prefix_control")
                if "CHECKPOINT_PAGE_PLAN" in POLICY_FLAGS[arm]:
                    if not calls or events.get("invalid_page_plan"):
                        report["review"].append("missing_valid_record_plan")
                elif calls:
                    report["review"].append("contaminated_record_plan_control")
                if arm != "record_replay":
                    reference_arm = POLICY_PARENT[arm]
                    prior, prior_metrics = receipts[reference_arm]
                    prior_events = prior_metrics.get("checkpoint_work", {}).get(
                        "events", {}
                    )
                    if not prior_events.get("record_calls") or prior_events.get(
                        "invalid_record_calls"
                    ):
                        report["review"].append("missing_record_control")
                    if bool(prior_events.get("capture_prefix_reports")) != (
                        "CAPTURE_SPLIT_PREFIX" in POLICY_FLAGS[reference_arm]
                    ):
                        report["review"].append("invalid_prefix_reference")
                    if not prior.get("_ranking_proof") or not r.get("_ranking_proof"):
                        report["review"].append("missing_record_rankings")
                    else:
                        report[f"replacement_drift_vs_{reference_arm}"] = (
                            replacement_drift(prior, r)
                        )
                        if prior["_ranking_proof"] != r["_ranking_proof"]:
                            report["review"].append(
                                f"replacement_order_vs_{reference_arm}"
                            )
                    if arm == "record_shared_prefix":
                        contrast = record_contrast(
                            receipts["record_replay"], receipts[arm]
                        )
                        report["record_contrast"] = contrast
                        report["review"].extend(contrast["review"])
                    if arm == "record_shared_logical":
                        if not prior_events.get(
                            "record_background_shared"
                        ) or not publication_counts_match(prior_events):
                            report["review"].append("invalid_shared_reference")
                        triggered = min(
                            triggered,
                            review_logical_wal(arm, prior, prior_metrics, r, m, report),
                        )
            elif arm == "source_metadata":
                triggered = review_source_metadata(receipts, report)
            elif policy in (
                "checkpoint_stages",
                "logical_stages",
                "logical_reopen",
                "flatten_inputs",
                "flatten_centroids",
                "flatten_prefix",
                "flatten_members",
            ):
                triggered = review_checkpoint_stages(receipts, arm, report)
            elif arm == "logical_wal":
                triggered = review_logical_wal(arm, base, control, r, m, report)
            elif arm == "coalesce_broad":
                prior, stats = receipts["broad"]
                before = stats.get("checkpoint_work", {})
                if before.get("resumed_broad_layouts"):
                    report["review"].append("contaminated_broad_burst_control")
                if (
                    not before.get("broad_eligible_layouts", {})
                    .get("full", {})
                    .get("count")
                ):
                    report["review"].append("missing_broad_rewrite_control")
                triggered = (
                    counters.get("resumed_broad_layouts", {})
                    .get("advanced", {})
                    .get("full_cost_advances", 0)
                )
                if not prior.get("_ranking_proof") or prior["_ranking_proof"] != r.get(
                    "_ranking_proof"
                ):
                    report["review"].append("missing_or_different_order_vs_broad")
                if (
                    m["rows_per_s_through_catchup"]
                    <= stats["rows_per_s_through_catchup"]
                ):
                    report["review"].append("no_faster_convergence_vs_broad")
                for field in (
                    "checkpoint_bytes_per_row",
                    "write_bytes_per_row_through_validation",
                ):
                    if not 0 < (m.get(field) or 0) < (stats.get(field) or 0):
                        report["review"].append("no_saving_" + field + "_vs_broad")
                if (
                    not 0
                    < m.get("checkpoints", {}).get("count", 0)
                    < stats.get("checkpoints", {}).get("count", 0)
                ):
                    report["review"].append("no_fewer_checkpoints_vs_broad")
            elif arm == "flat_base":
                candidate = counters.get("flat_base_layouts", {})
                triggered = candidate.get("full", {}).get("count", 0)
                broad_receipt, metrics = receipts["broad"]
                prior = metrics.get("checkpoint_work", {}).get("flat_base_layouts", {})
                if not prior.get("delta", {}).get("count"):
                    report["review"].append("missing_flat_delta_control")
                if prior.get("full") or candidate.get("delta"):
                    report["review"].append("unexpected_flat_layout")
                if (
                    m["rows_per_s_through_catchup"]
                    <= metrics["rows_per_s_through_catchup"]
                ):
                    report["review"].append("no_faster_convergence_vs_broad")
                if not broad_receipt.get("_ranking_proof") or broad_receipt[
                    "_ranking_proof"
                ] != r.get("_ranking_proof"):
                    report["review"].append("missing_or_different_order_vs_broad")
            elif arm in ("broad", "broad_flatten", "broad_plan"):
                # A launch alone gives no evidence of publication. Compare
                # only WALs where shipping would have picked a classic delta.
                triggered = (
                    counters.get("broad_eligible_layouts", {})
                    .get("full", {})
                    .get("count", 0)
                )
                if (
                    not control.get("checkpoint_work", {})
                    .get("broad_eligible_layouts", {})
                    .get("delta", {})
                    .get("count")
                ):
                    report["review"].append("missing_broad_delta_control")
                if arm == "broad_plan":
                    # The planner must have issued reads on a remaining
                    # delta. A full-rewrite page hint cannot establish this.
                    calls = "published.delta.page_plan_calls"
                    triggered = min(
                        triggered,
                        counters.get("work", {}).get(calls, {}).get("total", 0),
                    )
                    if counters.get("events", {}).get("invalid_page_plan"):
                        report["review"].append("invalid_page_plan")
                    for label in ("shipping", "checkpoint_plan"):
                        layouts = (
                            receipts[label][1]
                            .get("checkpoint_work", {})
                            .get("broad_eligible_layouts", {})
                        )
                        if layouts.get("full", {}).get("count", 0):
                            report["review"].append(
                                "contaminated_broad_control_" + label
                            )
                        if not layouts.get("delta", {}).get("count", 0):
                            report["review"].append("missing_eligible_delta_" + label)
                    for label in ("shipping", "broad", "checkpoint_plan"):
                        reference = receipts[label][1]
                        for field in (
                            "guest_reads_per_row",
                            "reads_per_row_through_validation",
                        ):
                            if (
                                not 0
                                < (m.get(field) or 0)
                                < (reference.get(field) or 0)
                            ):
                                report["review"].append(
                                    "no_saving_" + field + "_vs_" + label
                                )
                    for label in ("shipping", "broad"):
                        if (
                            receipts[label][1]
                            .get("checkpoint_work", {})
                            .get("work", {})
                            .get(calls, {})
                            .get("total", 0)
                        ):
                            report["review"].append(
                                "contaminated_page_plan_control_" + label
                            )
                if arm == "broad_flatten":
                    if counters.get("events", {}).get("invalid_page_plan"):
                        report["review"].append("invalid_page_plan")
                    triggered = (
                        counters.get("broad_eligible_layouts", {})
                        .get("full", {})
                        .get("planned_full", 0)
                    )
                    reference = receipts["broad"][1]
                    if (
                        not reference.get("checkpoint_work", {})
                        .get("broad_eligible_layouts", {})
                        .get("full", {})
                        .get("count")
                    ):
                        report["review"].append("missing_broad_full_control")
                    for label, trial in (("shipping", control), ("broad", reference)):
                        proof = receipts[label][0].get("_ranking_proof")
                        if not proof or proof != r.get("_ranking_proof"):
                            report["review"].append(
                                "missing_or_different_order_vs_" + label
                            )
                        work = trial.get("checkpoint_work", {}).get("work", {})
                        if any(
                            work.get("published.full.page_plan_" + field, {}).get(
                                "total", 0
                            )
                            for field in ("calls", "bytes")
                        ):
                            report["review"].append("contaminated_flatten_" + label)
                    for metric in (
                        "guest_reads_per_row",
                        "reads_per_row_through_validation",
                    ):
                        if not 0 < m.get(metric, 0) < reference.get(metric, 0):
                            report["review"].append("no_flatten_saving_" + metric)
            elif arm in ("broad_directory", "broad_refill"):
                for error in ("invalid_page_plan", "invalid_directory_plan"):
                    if counters.get("events", {}).get(error):
                        report["review"].append(error)
                triggered = (
                    counters.get("broad_eligible_layouts", {})
                    .get("full", {})
                    .get("planned_directory", 0)
                )
                for label in ("shipping", "broad", "broad_flatten"):
                    source, metrics = receipts[label]
                    if not source.get("_ranking_proof") or source[
                        "_ranking_proof"
                    ] != r.get("_ranking_proof"):
                        report["review"].append(
                            "missing_or_different_order_vs_" + label
                        )
                    work = metrics.get("checkpoint_work", {}).get("work", {})
                    if any(
                        work.get("published.full.directory_plan_" + field, {}).get(
                            "total", 0
                        )
                        for field in ("calls", "bytes")
                    ):
                        report["review"].append("contaminated_directory_" + label)
                source, reference = receipts[POLICY_PARENT[arm]]
                if arm == "broad_refill":
                    if not source.get("_ranking_proof") or source[
                        "_ranking_proof"
                    ] != r.get("_ranking_proof"):
                        report["review"].append(
                            "missing_or_different_order_vs_broad_directory"
                        )
                    if (
                        not reference.get("checkpoint_work", {})
                        .get("broad_eligible_layouts", {})
                        .get("full", {})
                        .get("planned_directory")
                    ):
                        report["review"].append("missing_directory_plan_control")
                    review_refill_bytes(m, reference, report["review"])
                if (
                    not reference.get("checkpoint_work", {})
                    .get("broad_eligible_layouts", {})
                    .get("full", {})
                    .get("planned_full")
                ):
                    report["review"].append("missing_topology_plan_control")
                for metric in (
                    "guest_reads_per_row",
                    "reads_per_row_through_validation",
                ):
                    if not 0 < m.get(metric, 0) < reference.get(metric, 0):
                        report["review"].append(
                            (
                                "no_refill_saving_"
                                if arm == "broad_refill"
                                else "no_directory_saving_"
                            )
                            + metric
                        )
            elif arm == "planned_refill":
                reference = receipts["checkpoint_plan"][1]

                def advice(stats):
                    return (
                        stats.get("checkpoint_work", {})
                        .get("work", {})
                        .get("published.delta.page_plan_calls", {})
                        .get("total", 0)
                    )

                triggered = advice(m)
                if not advice(reference):
                    report["review"].append("missing_checkpoint_plan_control")
                if counters.get("events", {}).get("invalid_page_plan"):
                    report["review"].append("invalid_page_plan")
                for label in ("shipping", "checkpoint_plan"):
                    proof = receipts[label][0].get("_ranking_proof")
                    if not proof or proof != r.get("_ranking_proof"):
                        report["review"].append(
                            "missing_or_different_order_vs_" + label
                        )
                review_refill_bytes(m, reference, report["review"])
                for field in (
                    "guest_reads_per_row",
                    "reads_per_row_through_validation",
                ):
                    if not 0 < m.get(field, 0) < reference.get(field, 0):
                        report["review"].append("no_refill_saving_" + field)
            elif packed or arm in ("row_lifecycle", "row_reserved", "row_paired"):
                evidence = lifecycle_publications(counters)
                report["lifecycle_publications"] = evidence
                if packed:
                    # A large base can exceed the adaptive idle size cap.
                    # Never credit early publication based on flags alone.
                    enabled = "ADAPTIVE_ROW_IDLE" in POLICY_FLAGS[arm]
                    observed = evidence["adaptive_publications"]
                    report["adaptive_idle"] = {
                        "enabled": enabled,
                        "published": observed,
                    }
                    if observed and not enabled:
                        report["review"].append("unexpected_adaptive_publication")
                if not m["progress"].get("peak_layout", {}).get("debt_leaves"):
                    report["review"].append("no_fragmented_generation_sample")
                # Check both sides. A checkpoint can cover the target while
                # fragmented native rows still need physical consolidation.
                for name in arms:
                    stats = receipts[name][1]
                    windows = stats.get("worker_windows") or {}
                    if (
                        not windows.get("building", {})
                        .get("request_interval", {})
                        .get("completed")
                    ):
                        report["review"].append(f"missing_worker_search_{name}")
                    if name == arm:
                        if (
                            not windows.get("outside", {})
                            .get("before_repack", {})
                            .get("completed")
                        ):
                            report["review"].append("missing_pre_repack_search")
                        repack = windows.get("building", {}).get("published_repack", {})
                        if not repack.get("completed"):
                            report["review"].append("missing_published_repack_search")
                        if (
                            not repack.get("whole_workers")
                            or not repack.get("guest_ns")
                            or not repack.get("io")
                        ):
                            report["review"].append("missing_repack_io_or_duration")
                    for phase in ("replacement_warm", "reopened_warm"):
                        wave = stats.get(phase)
                        if not wave:
                            continue  # review already rejects absent waves
                        start, end = (posting_layout(wave[k]) for k in ("start", "end"))
                        if start is None or end is None:
                            report["review"].append(f"missing_layout_{name}_{phase}")
                        elif start != end:
                            report["review"].append(f"layout_transition_{name}_{phase}")
                        elif start["debt_leaves"]:
                            report["review"].append(f"residual_debt_{name}_{phase}")
                        elif start.get("scan_verified") is False:
                            report["review"].append(f"scan_unverified_{name}_{phase}")
                # Test the bundle, without claiming that each constituent
                # contributed on a large base. A native row publication and
                # actual WAL folding are mandatory.
                triggered = min(
                    evidence["folded_runs"], evidence["matched_publications"]
                )
                if arm in ("row_reserved", "row_paired"):
                    triggered = min(
                        triggered, review_scan_edges(arm, parent, receipts, report)
                    )
                if not all("_ranking_proof" in receipts[k][0] for k in arms):
                    report["review"].append("missing_ordered_comparison")
                for field in (
                    "guest_reads_per_row",
                    "reads_per_row_through_validation",
                ):
                    if not 0 < m.get(field, 0) < control.get(field, 0):
                        report["review"].append(f"no_saving_{field}_vs_shipping")
                for field in (
                    "guest_write_bytes_per_row",
                    "write_bytes_per_row_through_validation",
                ):
                    if not 0 < m.get(field, 0) < control.get(field, 0) * 1.05:
                        report["review"].append(f"write_amplification_{field}")
                    if (
                        parent
                        and not 0
                        < m.get(field, 0)
                        < receipts[parent][1].get(field, 0) * 1.05
                    ):
                        report["review"].append(
                            f"write_amplification_{field}_vs_{parent}"
                        )
            elif arm in (
                "row_pack",
                "row_edges",
                "row_io",
                "row_cache",
                *DIRECTORY_POLICIES,
            ):
                # Packing may remove the need for a wide idle repack.
                # Require evidence of committed folds and matching orders.
                triggered = counters.get("events", {}).get("wal_folded_runs", 0)
                if not all("_ranking_proof" in receipts[k][0] for k in arms):
                    report["review"].append("missing_ordered_comparison")
                for k in ("shipping", parent):
                    if k is None:
                        continue

                    # Cache hints do not change the serialized layout.
                    # Equal write traffic is acceptable against packing alone.
                    for field in (
                        "guest_write_bytes_per_row",
                        "write_bytes_per_row_through_validation",
                    ):
                        actual = m.get(field, 0)
                        baseline = receipts[k][1].get(field, 0)
                        if not (
                            0 < actual < baseline
                            or (
                                k == parent
                                and parent
                                in (
                                    "row_pack",
                                    "row_edges",
                                    "row_cache",
                                    *DIRECTORY_POLICIES,
                                )
                                and actual == baseline > 0
                            )
                        ):
                            report["review"].append(f"no_write_saving_vs_{k}")
                            break
                if (
                    parent
                    and "_ranking_proof" in receipts[parent][0]
                    and "_ranking_proof" in r
                    and r["_ranking_proof"] != receipts[parent][0]["_ranking_proof"]
                ):
                    report["review"].append(f"replacement_order_vs_{parent}")
                if arm in (
                    "row_edges",
                    "row_io",
                    "row_cache",
                    *DIRECTORY_POLICIES,
                ):
                    work = counters.get("work", {})
                    if not any(
                        work.get(f"published.{kind}.edge_hint_bytes", {}).get(
                            "total", 0
                        )
                        for kind in ("delta", "compact_deltas")
                    ):
                        report["review"].append("no_published_edge_hints")
                    if arm in DIRECTORY_POLICIES and not work.get(
                        "published.full.directory_hint_bytes", {}
                    ).get("total", 0):
                        report["review"].append("no_published_directory_hints")
                    if arm in ("row_cache", *DIRECTORY_POLICIES) and not any(
                        work.get(f"published.{kind}.compact_hint_bytes", {}).get(
                            "total", 0
                        )
                        for kind in ("full", "delta", "compact_deltas")
                    ):
                        report["review"].append("no_published_compact_hints")
                    if arm in ("row_nodes", "row_inherit") and parent is not None:
                        previous = receipts[parent][1].get("checkpoint_work", {})
                        if arm == "row_nodes":
                            count_key = "patch costs.node_hits"
                            stage = "patch costs.node_lookup"
                            missing, slower = (
                                "no_extra_node_hits",
                                "no_node_lookup_saving",
                            )
                        else:
                            count_key = "worker.delta.true.reader_inherited_scans"
                            stage = "worker.delta.true.reader_blocks"
                            missing, slower = (
                                "no_inherited_scans",
                                "no_reader_blocks_saving",
                            )
                        # Missing telemetry on the control cannot prove zero
                        # reuse. Require one counter per timed event on both.
                        observed = []
                        for stats in (previous, counters):
                            count = stats.get("work", {}).get(count_key, {})
                            timing = stats.get("stages_ms", {}).get(stage, {})
                            valid = count.get("samples", 0) > 0 and count.get(
                                "samples"
                            ) == timing.get("samples")
                            observed.append(
                                (
                                    count.get("total") if valid else None,
                                    timing.get("total"),
                                )
                            )
                        (prior_count, prior_ms), (count, ms) = observed
                        if prior_count is None or count is None or count <= prior_count:
                            report["review"].append(missing)
                        if not prior_ms or ms is None or ms >= prior_ms:
                            report["review"].append(slower)
                    if arm == "row_io" and not grouped_reads(work):
                        report["review"].append("no_published_grouped_reads")
                    for k in ("shipping", parent):
                        if k is None:
                            continue
                        for field in (
                            "guest_reads_per_row",
                            "reads_per_row_through_validation",
                        ):
                            actual = m.get(field, 0)
                            baseline = receipts[k][1].get(field, 0)
                            # These policies change CPU work only.
                            if (
                                arm in CPU_POLICIES
                                and k == parent
                                and actual == baseline > 0
                            ):
                                continue
                            if not 0 < actual < baseline:
                                report["review"].append(f"no_saving_{field}_vs_{k}")
                    if arm in CPU_POLICIES and parent is not None:
                        for phase in ("replacement_warm", "reopened_warm"):
                            latency = (m.get(phase) or {}).get("ms", {}).get("p95", 0)
                            prior = (
                                (receipts[parent][1].get(phase) or {})
                                .get("ms", {})
                                .get("p95", 0)
                            )
                            if not 0 < latency < prior:
                                report["review"].append(f"no_{phase}_gain_vs_{parent}")
            elif arm in ("rows", "row_tail", "row_wal", "row_repack", "row_batch"):
                # Clean appends can retain manifests with no discarded data.
                # Require evidence in the installed prefix, not a build attempt.
                triggered = (
                    counters.get("work", {})
                    .get("published.delta.row_manifests", {})
                    .get("max", 0)
                )
                if arm == "row_tail":
                    key = "published.delta.retained_row_base_bytes"
                    work = counters.get("work", {})
                    triggered = min(
                        triggered,
                        work.get(key, {}).get("total", 0),
                        work.get("published.delta.repacked_leaves", {}).get("total", 0),
                    )
                    if not all(receipts[k][0].get("_ranking_proof") for k in arms):
                        report["review"].append("missing_ordered_comparison")
                    for k in ("shipping", "rows"):
                        source, reference = receipts[k]
                        if (
                            reference.get("checkpoint_work", {})
                            .get("work", {})
                            .get(key, {})
                            .get("total", 0)
                        ):
                            report["review"].append("contaminated_row_tail_" + k)
                        if k == "rows" and source.get("_ranking_proof") != r.get(
                            "_ranking_proof"
                        ):
                            report["review"].append("replacement_order_vs_rows")
                        for field in (
                            "checkpoint_bytes_per_row",
                            "guest_write_bytes_per_row",
                            "write_bytes_per_row_through_validation",
                        ):
                            if not 0 < m.get(field, 0) < reference.get(field, 0):
                                report["review"].append(f"no_saving_{field}_vs_{k}")
                if arm == "row_batch":
                    # A classic plan can emit at most 64 leaf repacks.
                    # Only count a published delta beyond that limit.
                    if (
                        counters.get("work", {})
                        .get("published.delta.repacked_leaves", {})
                        .get("max", 0)
                        <= 64
                    ):
                        report["review"].append("no_wide_repack_published")
                    if "_ranking_proof" not in base or "_ranking_proof" not in r:
                        report["review"].append("missing_ordered_comparison")
                if arm in ("row_repack", "row_batch") and not (
                    counters.get("work", {})
                    .get("published.delta.deferred_append_repack", {})
                    .get("total", 0)
                ):
                    report["review"].append("no_append_repack_deferred")
                if arm in ("row_wal", "row_repack", "row_batch") and not counters.get(
                    "events", {}
                ).get("omitted_row_payload_bytes"):
                    report["review"].append("no_wal_rows_pruned")
            elif arm in (
                "patch_window",
                "node_budget",
                "checkpoint_plan",
                "delta_patch_reads",
                "group_delta_reads",
            ):
                work = counters.get("work", {})
                if arm in ("node_budget", "checkpoint_plan"):
                    planned = arm == "checkpoint_plan"
                    counter = "page_plan_calls" if planned else "direct_node_bytes"
                    triggered = work.get("published.delta." + counter, {}).get(
                        "total", 0
                    )
                    invalid = "invalid_page_plan" if planned else "invalid_node_budget"
                    if counters.get("events", {}).get(invalid):
                        report["review"].append(invalid)
                    if planned and control.get("checkpoint_work", {}).get(
                        "work", {}
                    ).get("published.delta.page_plan_calls", {}).get("total", 0):
                        report["review"].append("contaminated_page_plan_control")
                    for field in (
                        "guest_write_bytes_per_row",
                        "write_bytes_per_row_through_validation",
                    ):
                        if not 0 < m.get(field, 0) < control.get(field, 0) * 1.05:
                            report["review"].append("write_amplification_" + field)
                    stage = (
                        "patch costs.quantized_lookup"
                        if planned
                        else "patch costs.node_lookup"
                    )
                    candidate_ms = (
                        counters.get("stages_ms", {}).get(stage, {}).get("total")
                    )
                    control_ms = (
                        control.get("checkpoint_work", {})
                        .get("stages_ms", {})
                        .get(stage, {})
                        .get("total")
                    )
                    if (
                        candidate_ms is None
                        or not control_ms
                        or candidate_ms >= control_ms
                    ):
                        report["review"].append(
                            "no_quantized_lookup_saving"
                            if planned
                            else "no_node_lookup_saving"
                        )
                elif arm in ("delta_patch_reads", "group_delta_reads"):
                    calls = work.get("published.delta.delta_prime_calls", {})
                    size = work.get("published.delta.delta_prime_bytes", {})
                    published = counters.get("events", {}).get("published.delta", 0)
                    triggered = calls.get("total", 0)
                    if (
                        counters.get("events", {}).get("invalid_delta_prime")
                        or calls.get("samples") != published
                        or size.get("samples") != published
                        or not 0 < size.get("total", 0) <= triggered * 256 * 1024
                    ):
                        report["review"].append("invalid_delta_prime_counters")
                    previous = receipts[POLICY_PARENT[arm]]
                    prior_work = previous[1].get("checkpoint_work", {}).get("work", {})
                    if arm == "group_delta_reads":
                        groups = work.get("published.delta.delta_group_calls", {})
                        if (
                            groups.get("samples") != published
                            or groups.get("total", 0) > triggered
                        ):
                            report["review"].append("invalid_grouped_delta_counters")
                        triggered = groups.get("total", 0)
                        if not prior_work.get(
                            "published.delta.delta_prime_calls", {}
                        ).get("total") or prior_work.get(
                            "published.delta.delta_group_calls", {}
                        ).get("total"):
                            report["review"].append("missing_individual_delta_control")
                    elif not grouped_reads(prior_work):
                        report["review"].append("missing_patch_window_control")
                    if previous[0].get("_ranking_proof") != r.get("_ranking_proof"):
                        report["review"].append("missing_or_different_parent_order")
                    for field in (
                        "guest_reads_per_row",
                        "reads_per_row_through_validation",
                    ):
                        if not 0 < m.get(field, 0) < previous[1].get(field, 0):
                            report["review"].append(
                                "no_saving_" + field + "_vs_" + POLICY_PARENT[arm]
                            )
                    for baseline in (control, previous[1]):
                        if (
                            arm == "delta_patch_reads" or baseline is control
                        ) and baseline.get("checkpoint_work", {}).get("work", {}).get(
                            "published.delta.delta_prime_calls", {}
                        ).get("total"):
                            report["review"].append("primed_delta_control")
                        if (
                            any(
                                not 0 < m.get(field, 0) <= baseline.get(field, 0) * 1.05
                                for field in (
                                    "guest_read_bytes_per_row",
                                    "read_bytes_per_row_through_validation",
                                )
                            )
                            and "excess_delta_prime_read_bytes" not in report["review"]
                        ):
                            report["review"].append("excess_delta_prime_read_bytes")
                else:
                    triggered = grouped_reads(work)
                if (
                    not control.get("checkpoint_work", {})
                    .get("events", {})
                    .get("published.delta")
                ):
                    report["review"].append("missing_delta_control")
                # A lower count of positional calls can hide mapped reads
                # or simply move the same traffic past searchable catch-up.
                for field in (
                    "guest_reads_per_row",
                    "reads_per_row_through_validation",
                ):
                    if not 0 < m.get(field, 0) < control.get(field, 0):
                        report["review"].append("no_saving_" + field)
                if "_ranking_proof" not in base or "_ranking_proof" not in r:
                    report["review"].append("missing_ordered_comparison")
            elif arm == "append_snapshot":
                triggered = replay_effect(m, arm)
                report["review"].extend(append_snapshot_issues(base, control, r, m))
            elif arm in ("query_scope", "paced_replay"):
                effect = "replay_paced" if arm == "paced_replay" else "query_gap"
                triggered = replay_effect(m, effect)
                for prior in comparison_arms(False, arm)[:-1]:
                    reference, stats = receipts[prior]
                    if stats.get("checkpoint_work", {}).get(effect + "_ns"):
                        report["review"].append("unexpected_" + effect + "_" + prior)
                    if "_ranking_proof" not in reference or "_ranking_proof" not in r:
                        report["review"].append(
                            "missing_ordered_comparison_vs_" + prior
                        )
                    elif reference["_ranking_proof"] != r["_ranking_proof"]:
                        report["review"].append("ordered_change_vs_" + prior)
            elif arm == "storage_io":
                # An observation during seeding or reopen cannot establish
                # contention while the insertion schedule was active.
                start = r.get("baseline", {}).get("monotonic_ns")
                end = r.get("before_restart", {}).get("monotonic_ns")
                triggered = bool(
                    start
                    and end
                    and any(
                        start <= t <= end
                        for t in counters.get("replay_pressure_ns", ())
                    )
                )
                if control.get("checkpoint_work", {}).get("replay_pressure_ns"):
                    report["review"].append("unexpected_replay_pressure_control")
                if "_ranking_proof" not in base or "_ranking_proof" not in r:
                    report["review"].append("missing_ordered_comparison")
            elif arm in ("rotation", "timed_rotation"):
                costs = (m.get("source_progress", {}).get("driver_timing") or {}).get(
                    "scan_costs"
                ) or {}
                trigger = "yielding" if arm == "timed_rotation" else "queueing"
                triggered = sum(c[trigger] for c in costs.values() if c)
                if not r.get("profile_scans"):
                    report["review"].append("scan_contention_unverified")
                if "_ranking_proof" not in base or "_ranking_proof" not in r:
                    report["review"].append("missing_ordered_comparison")
            elif arm in (
                "metadata_pages",
                "scan_edges",
                "reserve_scan_edges",
                "delta_scan_edges",
                "delta_reserved",
                "delta_paired",
                "planned_reserved",
                "planned_paired",
                "planned_elastic",
            ):
                triggered = review_scan_edges(arm, parent, receipts, report)
                if arm in (
                    "planned_reserved",
                    "delta_paired",
                    "planned_paired",
                    "planned_elastic",
                ):
                    for baseline in ("shipping", parent):
                        for field in (
                            "guest_write_bytes_per_row",
                            "write_bytes_per_row_through_validation",
                        ):
                            if (
                                not 0
                                < m.get(field, 0)
                                < receipts[baseline][1].get(field, 0) * 1.05
                            ):
                                report["review"].append(
                                    f"write_amplification_{field}_vs_{baseline}"
                                )
            elif arm == "coalesce_reopen":
                resumed = counters.get("reopened_layouts", {})
                report["reopened_layouts"] = resumed
                triggered = reopen_effect(control, m, report["review"])
                for field in (
                    "write_bytes_per_row_through_validation",
                    "reads_per_row_through_validation",
                ):
                    if not 0 < (m.get(field) or 0) < (control.get(field) or 0):
                        report["review"].append("no_saving_" + field)
            elif arm in PLANNED_REWRITES:
                triggered = planned_rewrite_effect(arm, receipts, report["review"])
            elif arm in (
                "defer_wide",
                "broad_defer",
                "defer_obsolete",
                "coalesce_growth",
                "obsolete_full_cost",
            ):
                resumed = counters.get(
                    "resumed_obsolete_layouts"
                    if arm not in ("defer_wide", "broad_defer")
                    else "resumed_layouts",
                    {},
                )
                report["resumed_layouts"] = resumed
                triggered = resumed.get("advanced", {}).get("count", 0)
                if arm == "broad_defer":
                    # A faster combined trial can hide an unused switch.
                    # Require published broad rewrites and real deferral in
                    # both the combined trial and their isolated controls.
                    triggered = min(
                        triggered,
                        counters.get("broad_eligible_layouts", {})
                        .get("full", {})
                        .get("count", 0),
                    )
                if arm != "obsolete_full_cost" and any(
                    v.get("held_above_delta") for v in resumed.values()
                ):
                    report["review"].append("unexpected_full_cost_delay")
                if arm in ("coalesce_growth", "obsolete_full_cost"):
                    full_cost = arm == "obsolete_full_cost"
                    evidence = "full_cost_advances" if full_cost else "extended"
                    triggered = resumed.get("advanced", {}).get(evidence, 0)
                    reference = POLICY_PARENT[arm]
                    prior = (
                        receipts[reference][1]
                        .get("checkpoint_work", {})
                        .get("resumed_obsolete_layouts", {})
                    )
                    if full_cost:
                        if not prior.get("advanced", {}).get("extended") or any(
                            v.get("held_above_delta") for v in prior.values()
                        ):
                            report["review"].append("missing_growth_control")
                    elif not prior.get("advanced", {}).get("count") or any(
                        v.get("extended") for v in prior.values()
                    ):
                        report["review"].append("missing_fixed_delay_control")
                    for label in (
                        ("shipping", "defer_obsolete", "coalesce_growth")
                        if full_cost
                        else ("shipping", "defer_obsolete")
                    ):
                        previous, metrics = receipts[label]
                        if not r.get("_ranking_proof") or r[
                            "_ranking_proof"
                        ] != previous.get("_ranking_proof"):
                            report["review"].append("replacement_order_vs_" + label)
                        for field in (
                            "checkpoint_bytes_per_row",
                            "completed_segment_bytes_per_row",
                            "write_bytes_per_row_through_validation",
                        ):
                            if not 0 < (m.get(field) or 0) < (metrics.get(field) or 0):
                                report["review"].append(
                                    "no_saving_" + field + "_vs_" + label
                                )
                        if (
                            m["rows_per_s_through_catchup"]
                            <= metrics["rows_per_s_through_catchup"]
                        ):
                            report["review"].append("no_faster_convergence_vs_" + label)
                elif any(v.get("extended") for v in resumed.values()):
                    report["review"].append("unexpected_extended_delay")
                if sum(row["count"] for row in resumed.values()) != counters.get(
                    "events", {}
                ).get("wide_resumed", 0):
                    report["review"].append("unmatched_deferred_checkpoint")
                if (
                    not 0
                    < m.get("checkpoint_bytes_per_row", 0)
                    < control.get("checkpoint_bytes_per_row", 0)
                ):
                    report["review"].append("no_checkpoint_amplification_saving")
                if (
                    control.get("checkpoint_work", {})
                    .get("events", {})
                    .get("wide_resumed")
                ):
                    report["review"].append("contaminated_wide_control")
            elif arm == "planned_prefix":
                triggered = review_planned_prefix(receipts, report)
            elif arm == "classic_inherit":
                triggered = review_classic_inheritance(receipts, report)
            elif arm == "delta_write_slice":
                prefix = "worker.delta.true."
                work = counters.get("work", {})
                triggered = work.get(prefix + "short_write_slices", {}).get("total", 0)
                if any(
                    key.endswith(".short_write_slices")
                    and not key.startswith("worker.delta.")
                    and value["total"]
                    for key, value in work.items()
                ):
                    report["review"].append("write_slice_outside_delta")
                ref_work = control.get("checkpoint_work", {}).get("work", {})
                if any(
                    key.endswith(".short_write_slices") and value["total"]
                    for key, value in ref_work.items()
                ):
                    report["review"].append("write_slice_in_control")
                for metrics in (m, control):
                    stage = metrics.get("checkpoint_work", {}).get("stages_ms", {})
                    if not stage.get(prefix + "write_pause", {}).get("total"):
                        report["review"].append("missing_delta_write_pressure")
                        break
                if "_ranking_proof" not in base or "_ranking_proof" not in r:
                    report["review"].append("missing_ordered_comparison")
            elif arm in ("delta_members", "paired_members"):
                key = "published.delta.member_hints"
                triggered = counters.get("work", {}).get(key, {}).get("total", 0)
                if (
                    control.get("checkpoint_work", {})
                    .get("work", {})
                    .get(key, {})
                    .get("total")
                ):
                    report["review"].append("contaminated_membership_control")
                if arm == "paired_members":
                    previous, ref = receipts["delta_paired"]
                    if not previous.get("_ranking_proof") or previous[
                        "_ranking_proof"
                    ] != r.get("_ranking_proof"):
                        report["review"].append("missing_or_different_parent_order")
                    for name in (
                        "delta_scan_edges",
                        "delta_reserved",
                        "delta_paired",
                        "paired_members",
                    ):
                        work = (
                            receipts[name][1].get("checkpoint_work", {}).get("work", {})
                        )
                        if name != arm and work.get(key, {}).get("total"):
                            report["review"].append("contaminated_membership_" + name)
                        if name in ("delta_paired", "paired_members"):
                            selected = work.get("published.delta.scan_edge_bytes", {})
                            padding = work.get("published.delta.scan_padding_bytes", {})
                            if (
                                not selected.get("total")
                                or not padding.get("total")
                                or not padding.get("samples")
                                or selected.get("samples") != padding["samples"]
                            ):
                                report["review"].append("missing_paired_edges_" + name)
                    for field in (
                        "guest_reads_per_row",
                        "reads_per_row_through_validation",
                    ):
                        if not 0 < m.get(field, 0) < ref.get(field, 0):
                            report["review"].append("no_parent_saving_" + field)
                    for field in (
                        "guest_write_bytes_per_row",
                        "write_bytes_per_row_through_validation",
                    ):
                        for label, baseline in (
                            ("shipping", control),
                            ("delta_paired", ref),
                        ):
                            if not 0 < m.get(field, 0) < baseline.get(field, 0) * 1.05:
                                report["review"].append(
                                    f"write_amplification_{field}_vs_{label}"
                                )
                if "_ranking_proof" not in base or "_ranking_proof" not in r:
                    report["review"].append("missing_ordered_comparison")
                for field in (
                    "guest_reads_per_row",
                    "reads_per_row_through_validation",
                ):
                    if not 0 < m.get(field, 0) < control.get(field, 0):
                        report["review"].append("no_saving_" + field)
            elif arm in (
                "flatten_nodes",
                "flatten_defer",
                "flatten_scans",
                "flatten_stages",
                "flatten_window",
            ):
                work = counters.get("work", {})
                prefix = "published.full."
                hits = work.get(prefix + "node_reuse_hits", {}).get("total", 0)
                peak = work.get(prefix + "node_reuse_peak_bytes", {}).get("max", 0)
                deferred = work.get(prefix + "deferred_patches", {}).get("total", 0)
                plans = work.get(prefix + "scan_plan_calls", {}).get("total", 0)
                triggered = hits if arm == "flatten_nodes" else deferred
                if counters.get("events", {}).get("invalid_scan_plan"):
                    report["review"].append("invalid_scan_plan")
                windows = work.get(prefix + "window_calls", {}).get("total", 0)
                if counters.get("events", {}).get("invalid_scan_window"):
                    report["review"].append("invalid_scan_window")
                if arm == "flatten_stages":
                    # Require the extra work on a published full rewrite. Delta
                    # planner activity alone cannot demonstrate this treatment.
                    triggered = (
                        counters.get("events", {}).get("combined_full_plans", 0)
                        and deferred
                        and plans
                        and work.get(prefix + "page_plan_calls", {}).get("total", 0)
                        and work.get(prefix + "directory_plan_calls", {}).get(
                            "total", 0
                        )
                    )
                    for label in ("shipping", "flatten_defer", "flatten_scans", arm):
                        before, stats = receipts[label]
                        history = stats.get("checkpoint_work", {})
                        for planner in ("page", "directory"):
                            if history.get("events", {}).get(
                                "invalid_" + planner + "_plan"
                            ):
                                report["review"].append(
                                    "invalid_" + planner + "_plan_" + label
                                )
                            if label != arm and history.get("work", {}).get(
                                prefix + planner + "_plan_calls", {}
                            ).get("total"):
                                report["review"].append(
                                    "contaminated_" + planner + "_plan_" + label
                                )
                        if label == arm:
                            continue
                        if not before.get("_ranking_proof") or before[
                            "_ranking_proof"
                        ] != r.get("_ranking_proof"):
                            report["review"].append("replacement_order_vs_" + label)
                        for field in (
                            "guest_reads_per_row",
                            "reads_per_row_through_validation",
                        ):
                            if not 0 < m.get(field, 0) < stats.get(field, 0):
                                report["review"].append(
                                    "no_saving_" + field + "_vs_" + label
                                )
                        for field in (
                            "guest_write_bytes_per_row",
                            "write_bytes_per_row_through_validation",
                        ):
                            if not 0 < m.get(field, 0) < stats.get(field, 0) * 1.05:
                                report["review"].append(
                                    "write_amplification_" + field + "_vs_" + label
                                )
                    prior = (
                        receipts["flatten_scans"][1]
                        .get("checkpoint_work", {})
                        .get("work", {})
                    )
                    if not all(
                        prior.get(prefix + key, {}).get("total")
                        for key in ("deferred_patches", "scan_plan_calls")
                    ):
                        report["review"].append("missing_scan_plan_control")
                elif arm in ("flatten_scans", "flatten_window"):
                    triggered = deferred and (
                        plans if arm == "flatten_scans" else windows
                    )
                    if parent is None:
                        report["review"].append("missing_defer_control")
                    else:
                        previous, metrics = receipts[parent]
                        prior = metrics.get("checkpoint_work", {})
                        published = prior.get("work", {})
                        if (
                            not published.get(prefix + "deferred_patches", {}).get(
                                "total"
                            )
                            or any(
                                published.get(prefix + key, {}).get("total")
                                for key in (
                                    "scan_plan_calls",
                                    "window_calls",
                                    "node_reuse_hits",
                                    "node_reuse_peak_bytes",
                                )
                            )
                            or prior.get("events", {}).get("invalid_scan_plan")
                            or prior.get("events", {}).get("invalid_scan_window")
                        ):
                            report["review"].append("invalid_defer_control")
                        if "_ranking_proof" not in previous:
                            report["review"].append("missing_ordered_comparison")
                        elif previous["_ranking_proof"] != r.get("_ranking_proof"):
                            report["review"].append("replacement_order_vs_defer")
                        for field in (
                            "guest_reads_per_row",
                            "reads_per_row_through_validation",
                        ):
                            if not 0 < m.get(field, 0) < metrics.get(field, 0):
                                report["review"].append("no_parent_saving_" + field)
                if hits and not 0 < peak <= 32 * 1024**2:
                    report["review"].append("invalid_node_reuse_budget")
                if (
                    deferred
                    and arm == "flatten_nodes"
                    or (hits or peak)
                    and arm != "flatten_nodes"
                    or plans
                    and arm not in ("flatten_scans", "flatten_stages")
                    or windows
                    and arm != "flatten_window"
                ):
                    report["review"].append("mixed_flatten_policy")
                reference = control.get("checkpoint_work", {}).get("work", {})
                if not reference.get(prefix + "bytes", {}).get("total"):
                    report["review"].append("missing_full_rewrite_control")
                if any(
                    reference.get(prefix + key, {}).get("total", 0)
                    for key in (
                        "node_reuse_hits",
                        "node_reuse_peak_bytes",
                        "scan_plan_calls",
                        "window_calls",
                        "deferred_patches",
                    )
                ):
                    report["review"].append("contaminated_flatten_control")
                if (
                    control.get("checkpoint_work", {})
                    .get("events", {})
                    .get("invalid_scan_plan")
                ):
                    report["review"].append("invalid_scan_plan_control")
                if (
                    control.get("checkpoint_work", {})
                    .get("events", {})
                    .get("invalid_scan_window")
                ):
                    report["review"].append("invalid_scan_window_control")
                if "_ranking_proof" not in base or "_ranking_proof" not in r:
                    report["review"].append("missing_ordered_comparison")
                for field in (
                    "guest_reads_per_row",
                    "reads_per_row_through_validation",
                ):
                    if not 0 < m.get(field, 0) < control.get(field, 0):
                        report["review"].append("no_saving_" + field)
            elif arm == "replay_handoff":
                # Count only published builds. The completion worker can
                # legitimately win installation after replay prepared the tail.
                triggered = (
                    counters.get("work", {})
                    .get("completion blockers.replay_prepared", {})
                    .get("total", 0)
                )

                def worst_wait(name):
                    return (
                        receipts[name][1]
                        .get("checkpoint_work", {})
                        .get("stages_ms", {})
                        .get("handoff.completed_wait", {})
                        .get("max")
                    )

                for prior in ("shipping", "capture"):
                    previous, current = worst_wait(prior), worst_wait(arm)
                    if previous is None or current is None or current >= previous:
                        report["review"].append("no_handoff_wait_saving_vs_" + prior)
                    if (
                        "_ranking_proof" not in receipts[prior][0]
                        or "_ranking_proof" not in r
                    ):
                        report["review"].append(
                            "missing_ordered_comparison_vs_" + prior
                        )
                    elif receipts[prior][0]["_ranking_proof"] != r["_ranking_proof"]:
                        report["review"].append("ordered_change_vs_" + prior)
            elif arm == "capture":
                triggered = (
                    counters.get("work", {})
                    .get("completion blockers.during_source_capture", {})
                    .get("total", 0)
                )
            else:
                effect = {
                    "apply": "apply_yields",
                    "slices": "sliced_calls",
                    "headroom": "headroom_predictive",
                }[arm]
                triggered = counters.get("events", {}).get(effect, 0)
            if triggered <= 0:
                report["review"].append(
                    "no_observed_" + trigger
                    if arm in ("rotation", "timed_rotation")
                    else "checkpoint_policy_not_exercised"
                )
        if arm in ("broad_defer", "broad_plan") or arm in PLANNED_REWRITES:
            first = PLANNED_REWRITES.get(arm, "broad")
            second = "defer_wide" if arm == "broad_defer" else "checkpoint_plan"
            for label in (first, second):
                prior, metrics = receipts[label]
                if (
                    "invalid_page_plan" in result[label]["review"]
                    or "checkpoint_policy_not_exercised" in result[label]["review"]
                    or "unmatched_deferred_checkpoint" in result[label]["review"]
                ):
                    report["review"].append("missing_isolated_effect_" + label)
                if not r.get("_ranking_proof") or r["_ranking_proof"] != prior.get(
                    "_ranking_proof"
                ):
                    report["review"].append("replacement_order_vs_" + label)
                if (
                    m["rows_per_s_through_catchup"]
                    <= metrics["rows_per_s_through_catchup"]
                ):
                    report["review"].append("no_faster_convergence_vs_" + label)
                for field in (
                    "checkpoint_bytes_per_row",
                    "completed_segment_bytes_per_row",
                    "write_bytes_per_row_through_validation",
                ):
                    if not 0 < (m.get(field) or 0) < (metrics.get(field) or 0):
                        report["review"].append("no_saving_" + field + "_vs_" + label)
                isolated = review(r, m, metrics)
                report[f"percent_vs_{label}"] = isolated["percent_vs_shipping"]
                report[f"review_vs_{label}"] = isolated["review"]
                if isolated["review"]:
                    report["review"].append(f"review_vs_{label}")
        if "_ranking_proof" in base and "_ranking_proof" in r:
            report["replacement_drift_vs_shipping"] = replacement_drift(base, r)
            report["replacement_changes_vs_shipping"] = {
                phase: sum(
                    a != b
                    for a, b in zip(
                        base["_ranking_proof"][phase],
                        r["_ranking_proof"][phase],
                        strict=True,
                    )
                )
                for phase in ("before", "after")
            }
            if any(report["replacement_changes_vs_shipping"].values()):
                report["review"].append("replacement_order_vs_shipping")
        elif arm != "shipping" and "_ranking_proof" in r:
            report["review"].append("missing_shipping_rankings")
        # Isolated mechanisms can work yet still lose end to end. Screen the
        # requested candidate, leaving subsidiary controls independently usable.
        if packed or (
            arm == policy
            and policy
            in (
                *PLANNED_REWRITES,
                "coalesce_reopen",
                "checkpoint_plan",
                "broad",
                "flat_base",
                "coalesce_broad",
                "defer_wide",
                "broad_defer",
                "broad_plan",
            )
        ):
            findings = report["review"]
            if m["rows_per_s_through_catchup"] <= control["rows_per_s_through_catchup"]:
                findings.append("no_faster_searchable_convergence")
            if (
                not 0
                < m["checkpoint_bytes_per_row"]
                < control["checkpoint_bytes_per_row"]
            ):
                if "no_checkpoint_amplification_saving" not in findings:
                    findings.append("no_checkpoint_amplification_saving")
            # Earlier binaries report only published output. Compare that
            # lower bound to all completed output whenever the latter exists.
            staged = m.get("completed_segment_bytes_per_row")
            reference = control.get("completed_segment_bytes_per_row")
            if staged is not None:
                if not 0 < staged < (reference or control["checkpoint_bytes_per_row"]):
                    findings.append("no_completed_segment_saving")
            elif reference is not None:
                findings.append("missing_completed_segment_bytes")
            if not r.get("_ranking_proof"):
                findings.append("missing_replacement_rankings")
        result[arm] = report
    matched = {k: base[k] for k in MATCH}
    if base.get("prior_linux_defaults"):
        matched["prior_linux_defaults"] = True
    if base.get("profile_scans"):
        matched["diagnostic_scan_profile"] = True
    matched["async_witness"] = base.get("async_witness", False)
    matched["audit_mode"] = base.get("audit_mode", "sample")
    matched["read_cap"] = cap
    matched["resource_limits_verified"] = (
        cap is not None and MATCHED_LIMITS.keys() <= cap.keys()
    )
    if base.get("seed_sha256"):
        matched.update(
            seed_sha256=base["seed_sha256"],
            initial_rows=base["initial_rows"],
            inserted=inserted(base),
        )
    return {"matched": matched, "arms": result}


def consolidated_wave(wave, *, require_scan_proof=False):
    """Keep legacy layout comparisons separate from verified scan coverage."""
    start, end = wave["start"], wave["end"]
    before, after = posting_layout(start), posting_layout(end)
    target = start.get("target")
    return (
        type(target) is int
        and target > 0
        and all(
            type(mark.get(key)) is int and mark[key] == target
            for mark in (start, end)
            for key in ("target", "searchable", "consolidated")
        )
        and before is not None
        and before == after
        and not before["debt_leaves"]
        and before.get("scan_verified", not require_scan_proof)
    )


def warm_samples(wave, repetitions):
    """Validate the fixed query schedule even when the other arm timed out."""
    raw = wave.get("ordered_ms")
    check(
        isinstance(raw, list)
        and len(raw) == 32 * repetitions
        and all(type(x) in (float, int) and math.isfinite(x) and x > 0 for x in raw)
        and summary(raw) == wave["ms"],
        "invalid paired warm samples",
    )
    return raw


def warm_passes(raw):
    return {
        "passes": [
            {
                "ms": summary(raw[pos : pos + 32]),
                "at_or_above_50ms": sum(t >= 50 for t in raw[pos : pos + 32]),
            }
            for pos in range(0, len(raw), 32)
        ],
        "positions_slow_multiple_passes": sum(
            sum(t >= 50 for t in raw[i::32]) > 1 for i in range(32)
        ),
    }


def paired_warm_p95(reference, candidate, repetitions):
    """Resample 32 fixed query positions, keeping repeats and arms together."""
    import numpy as np

    # Retain the full interval, including slow passes after priming.
    raw = [warm_samples(w, repetitions) for w in (reference, candidate)]
    waves = [
        np.asarray(row, dtype=np.float64).reshape(repetitions, 32).T for row in raw
    ]
    values = np.stack(waves, axis=-1)
    rank = math.ceil(32 * repetitions * 0.95) - 1
    rng = np.random.default_rng(104729)
    changes = np.empty(10000)
    for pos in range(0, len(changes), 100):
        draws = rng.integers(32, size=(100, 32))
        batch = values[draws].reshape(100, 32 * repetitions, 2)
        p95 = np.partition(batch, rank, axis=1)[:, rank, :]
        changes[pos : pos + 100] = p95[:, 1] / p95[:, 0]
    lo, hi = np.quantile(changes, [0.025, 0.975]).tolist()
    return {
        "queries": 32,
        "repetitions": repetitions,
        "reference_passes": warm_passes(raw[0]),
        "candidate_passes": warm_passes(raw[1]),
        "ci95_pct": [(lo - 1) * 100, (hi - 1) * 100],
        "decision": "regression"
        if lo > 1.05
        else "pass"
        if hi < 1.05
        else "inconclusive",
    }


def absolute_latency_limits(m):
    """A relative improvement alone cannot satisfy a release latency target."""
    return {
        "warm_latency": m["warm_after"]["1"]["ms"]["p95"] >= 50,
        "warm_latency_8": m["warm_after"]["8"]["ms"]["p95"] >= 50,
        "write_latency": m["writes_ms"]["p95"] >= 500,
        "restart_latency": m["document_s"] >= 2,
    }


def serving_progress_review(r, m):
    """Keep concurrent visibility and replay checks independent of final recall."""
    flags = []
    if m.get("checkpoint_work", {}).get("derived_worker_failures"):
        flags.append("derived_worker_failure")
    progress = m["source_progress"]
    for field in (
        "probe_errors",
        "active_unready_samples",
        "frontier_regressions",
        "unknown_source_gap",
    ):
        if progress[field]:
            flags.append(field)
    if not progress["samples_with_serving_and_searchable_progress"]:
        flags.append("no_concurrent_progress_sample")
    if (
        progress["final_rows"] != r["rows"]
        or not progress["final_dense_ready"]
        or progress["final_text_count"] != r["rows"]
    ):
        flags.append("incomplete_final_index")
    post = m.get("post_drain_witness")
    # Never replace a failed in-flight measurement with later success.
    # A busy lane did not dispatch that measurement in the first place.
    busy = r.get("async_witness") and progress.get("final_probe_busy")
    if (
        (post is not None and post["rank"] != 1)
        or (busy and post is None)
        or (
            not busy
            and (
                progress["final_probe_row"] != r["rows"]
                or progress["final_probe_rank"] != 1
                or not progress["final_probe_lexical"]
            )
        )
    ):
        flags.append("missing_final_rank_one_or_text")
    text_target = progress["final_text_target"]
    if not text_target or (progress["final_text_applied"] or 0) < text_target:
        flags.append("missing_text_coverage")
    target = progress["final_target"]
    if not target or any(
        (progress[k] is None or progress[k] < target)
        for k in ("final_searchable", "final_text_applied")
    ):
        flags.append("missing_final_coverage")
    return flags


def checkpoint_output_change(reference, candidate):
    """Split logical output change symmetrically across count and mean size."""

    def output(metrics):
        report = metrics.get("checkpoints", {})
        count, size = report.get("count"), report.get("written_bytes")
        if not all(type(v) is int and v > 0 for v in (count, size)):
            return None
        return count, size

    before, after = output(reference), output(candidate)
    if not before or not after:
        return {"unavailable": "missing positive checkpoint count or output"}
    n, x = before
    m, y = after
    # Average both counterfactual orders (change count first or size first).
    # Use integer products before dividing, including for near-equal means.
    return {
        "change_bytes": y - x,
        "count_effect_bytes": (m - n) * (x * m + y * n) / (2 * m * n),
        "mean_size_effect_bytes": (m + n) * (y * n - x * m) / (2 * m * n),
        "reference_mean_bytes": x / n,
        "candidate_mean_bytes": y / m,
        "largest_count_below_reference_at_candidate_mean": (x * m - 1) // y,
    }


def review(r, m, control):
    flags = []
    changes = {}

    paired = {}

    def track_warm(key, wave, ref, repetitions):
        if "ordered_ms" not in wave and "ordered_ms" not in ref:
            # Historical point estimates are review signals only.
            track(key, wave["ms"]["p95"], ref["ms"]["p95"])
            return
        paired[key] = paired_warm_p95(ref, wave, repetitions)
        changes[key] = 100 * (wave["ms"]["p95"] / ref["ms"]["p95"] - 1)
        if paired[key]["decision"] == "regression":
            flags.append(key)

    def track(key, x, y, throughput=False):
        check(
            math.isfinite(x) and math.isfinite(y) and min(x, y) > 0,
            "invalid " + key,
        )
        changes[key] = 100 * (x / y - 1)
        if x <= y * 0.95 if throughput else x >= y * 1.05:
            flags.append(key)

    for k in ("rows_per_s", "tail_rows_per_s", "rows_per_s_through_catchup"):
        if k == "tail_rows_per_s":
            check(m["tail_rows"] == control["tail_rows"], "tail window mismatch")
            if inserted(r) <= 250000:
                continue
            check(
                250000 <= m["tail_rows"] < 250000 + r["batch"],
                "missing tail window",
            )
        track(k, m[k], control[k], True)
    track("write_p95", m["writes_ms"]["p95"], control["writes_ms"]["p95"])
    for width in ("1", "8"):
        warm = m["warm_after"][width]
        ref = control["warm_after"][width]
        track("warm_qps_" + width, warm["qps"], ref["qps"], True)
        track_warm("warm_p95_" + width, warm, ref, 8)
    for phase in ("replacement_warm", "reopened_warm"):
        observed = m.get(phase)
        baseline = control.get(phase)
        if not observed or not baseline:
            flags.append("missing_" + phase)
        else:
            for wave in (observed, baseline):
                check(wave["n"] == 128, "incomplete replacement warm wave")
                if not consolidated_wave(wave):
                    flags.append(phase + "_unconsolidated")
                    break
            else:
                track_warm(phase + "_p95", observed, baseline, 4)
                if observed["ms"]["p95"] >= 50:
                    flags.append(phase + "_latency")
    for issue, failed in {
        "shutdown_watchdog": bool(m.get("checkpoint_work", {}).get("watchdog_exits")),
        "serving": not r["complete"] or m["errors"] or m["skips"],
        "ranking_changed": m["ordered_sha256"] != control["ordered_sha256"],
        "lower_recall": m["recall_at_100"] < control["recall_at_100"],
        **absolute_latency_limits(m),
        "no_precheckpoint_witness": not m["progress"][
            "distinct_rank_one_ahead_of_checkpoint"
        ],
        "no_checkpoint_bytes": not m["checkpoint_bytes_per_row"],
    }.items():
        if failed:
            flags.append(issue)
    if "replacement_rankings" not in m:
        flags.append("missing_restart_rankings")
    elif m["replacement_rankings"]["changed"]:
        flags.append("replacement_restart_ranking_changed")
    flags.extend(serving_progress_review(r, m))
    return {
        "review": flags,
        "checkpoint_output_vs_shipping": checkpoint_output_change(control, m),
        "percent_vs_shipping": changes,
        "paired_warm_p95": paired,
        "metrics": m,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", required=True, help="Guest data disk major:minor")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--policy",
        choices=sorted([*POLICY_FLAGS, "layouts", "packed_lifecycle"]),
        help="Compare shipping and one policy. packed_lifecycle compares shipping with row_pack as a bundle. layouts adds broad and rows. row_wal adds rows and row_wal. row_repack adds row_wal and row_repack. row_batch adds row_repack and row_batch. row_pack adds row_batch and row_pack. row_edges and row_io use row_pack as their second control. row_cache uses row_edges. row_directory uses row_cache. row_bounds uses row_directory. row_overflow uses row_bounds. row_sort uses row_overflow. row_nodes uses row_sort. row_inherit uses row_nodes.",
    )
    mode.add_argument(
        "--checkpoint-policies",
        action="store_true",
        help="Compare shipping, headroom and broad, in that order",
    )
    mode.add_argument(
        "--diagnostic",
        action="store_true",
        help="Summarize one finalized load and drain, even if the lifecycle failed",
    )
    parser.add_argument(
        "--require-matched",
        action="store_true",
        help="Require verified CPU, memory, swap and read IOPS in every lifecycle trial",
    )
    parser.add_argument("trials", type=Path, nargs="+")
    mode.add_argument(
        "--scan-interference",
        action="store_true",
        help="Compare three ordered scan policies or a matched protection, refill or exact-cache pair",
    )
    mode.add_argument(
        "--partial-ingestion",
        action="store_true",
        help="Report an interrupted load without a qualification verdict",
    )
    mode.add_argument(
        "--replay-probe",
        action="store_true",
        help="Compare two replay diagnostics or the four ordered replay scheduling arms",
    )
    args = parser.parse_args()
    if args.replay_probe:
        if len(args.trials) not in (2, 4) or args.require_matched:
            parser.error(
                "replay probes require two or four diagnostic trials without a release verdict"
            )
        print(
            json.dumps(
                (
                    replay_probe_series
                    if len(args.trials) == 4
                    else replay_probe_comparison
                )(
                    [
                        read(path, args.device, replay_probe=True)
                        for path in args.trials
                    ],
                    args.device,
                ),
                indent=2,
                allow_nan=False,
            )
        )
        parser.exit()
    if args.require_matched and (
        args.scan_interference or args.diagnostic or args.partial_ingestion
    ):
        parser.error("--require-matched requires lifecycle trials")
    if args.scan_interference:
        if len(args.trials) not in (2, 3):
            parser.error(
                "expected three scan policies or a matched protection, refill or exact-cache pair"
            )
        print(
            json.dumps(
                scan_comparison(
                    [
                        {
                            **json.loads((p / "summary.json").read_text()),
                            "_checkpoint_intervals": checkpoint_intervals(p)
                            if (p / "server.log").is_file()
                            else None,
                        }
                        for p in args.trials
                    ],
                    args.device,
                ),
                indent=2,
                allow_nan=False,
            )
        )
        parser.exit()
    if args.diagnostic or args.partial_ingestion:
        if len(args.trials) != 1:
            parser.error("diagnostics require one trial")
        print(
            json.dumps(
                (partial_ingestion if args.partial_ingestion else diagnose)(
                    args.trials[0], args.device
                ),
                indent=2,
                allow_nan=False,
            )
        )
        parser.exit()
    arms = comparison_arms(args.checkpoint_policies, args.policy)
    if len(args.trials) != len(arms):
        parser.error("expected trials in order: " + ", ".join(arms))
    report = compare(
        dict(zip(arms, [read(path, args.device) for path in args.trials], strict=True)),
        checkpoint_policies=args.checkpoint_policies,
        policy=args.policy,
    )
    if args.require_matched and not report["matched"]["resource_limits_verified"]:
        parser.error("missing verified CPU, memory, swap or IOPS limits")
    print(json.dumps(report, indent=2, allow_nan=False))
