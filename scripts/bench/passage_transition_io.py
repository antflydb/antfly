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

"""Separate background work from post-idle search on a single server lifetime."""

import argparse
import json
import math
from contextlib import ExitStack
from pathlib import Path


def metric(row, name, *, floating=False):
    value = row.get(name)
    if type(value) is not int and not (
        floating and type(value) is float and math.isfinite(value)
    ):
        raise ValueError(f"invalid or missing {name}")
    if value < 0:
        raise ValueError(f"negative {name}")
    return value


def transition_io(lines, maintenance=None, ordinals=None):
    """Read only allowlisted numeric fields and stop before the process restart."""
    # The original driver's idle-io.json is the query repeat after five quiet
    # minutes. Only its transition samples bracket the actual quiet period.
    phases = (
        "cutover",
        "lexical",
        "dense",
        "hybrid",
        "start_idle",
        "end_idle",
        "after_idle",
    )
    rows = []
    for line in lines:
        row = json.loads(line)
        phase = row.get("phase")
        if phase in ("before_restart", "recovered"):
            break
        if len(rows) >= len(phases) or phase != phases[len(rows)]:
            raise ValueError("missing, repeated or out-of-order phase")
        rows.append(row)
    if len(rows) != len(phases):
        raise ValueError("incomplete transition")
    windows = {}
    names = ("lexical", "dense", "hybrid", "before_idle", "quiet", "post_idle_search")
    bounds = {}
    for name, start, end in zip(names, rows[:-1], rows[1:], strict=True):
        seconds = metric(end, "t", floating=True) - metric(start, "t", floating=True)
        if seconds <= 0:
            raise ValueError("invalid phase clock")
        values = {"seconds": seconds}
        bounds[name] = (round(start["t"] * 1e9), round(end["t"] * 1e9))
        for field in (
            "read_ops",
            "write_ops",
            "read_bytes",
            "write_bytes",
            "cpu_s",
            "pgmajfault",
            "workingset_refault_file",
        ):
            left, right = (
                (start, end)
                if field in ("pgmajfault", "workingset_refault_file")
                else (start["io"], end["io"])
            )
            delta = metric(right, field, floating=field == "cpu_s") - metric(
                left, field, floating=field == "cpu_s"
            )
            if delta < 0:
                raise ValueError(f"counter reset in {name}: {field}")
            values[field] = delta
        for gauge in ("anon", "file"):
            values[gauge + "_before"] = metric(start, gauge)
            values[gauge + "_after"] = metric(end, gauge)
        windows[name] = values
    if maintenance is not None:
        windows["maintenance"] = maintenance_summary(maintenance, bounds)
    if ordinals is not None:
        windows["ordinals"] = ordinal_summary(ordinals, bounds)
    return windows


def ordinal_summary(lines, bounds):
    """Group completed scans by phase. Slot state and proof changes can overlap."""
    result = {}
    reasons = ("hit", "empty", "busy", "different_source", "conflict", "incomplete")
    for line in lines:
        marker = "ordinal_io {"
        if marker not in line:
            continue
        row = json.loads("{" + line.split(marker, 1)[1])
        end = metric(row, "end_unix_ns")
        requested = metric(row, "requested")
        changed = row["proof_changed"]
        aligned = row["aligned"]
        if (
            not end
            or not requested
            or type(aligned) is not bool
            or (changed is not None and type(changed) is not bool)
        ):
            raise ValueError("invalid ordinal scan")
        positions = row["positions"]
        if positions is None and (aligned or changed is not None):
            raise ValueError("uncached ordinal scan has a proof")
        stats = {
            k: metric(positions, k) if positions is not None else 0 for k in reasons
        }
        hits = metric(row, "hits")
        partial = metric(row, "partial")
        ranges = metric(row, "ranges")
        bypass = requested - sum(stats.values())
        if (
            bypass < 0
            or hits != stats["hit"] + partial
            # Another caller can fill an empty or conflicting slot between
            # the initial lookup and the partial recovery pass.
            or partial > requested - bypass - stats["hit"]
            or hits + ranges > requested
        ):
            raise ValueError("inconsistent ordinal coverage")
        phase = next(
            (name for name, (lo, hi) in bounds.items() if lo <= end < hi), "outside"
        )
        proof = "unknown" if changed is None else "changed" if changed else "same"
        group = result.setdefault(phase, {}).setdefault(proof, {})
        stats.update(
            scans=1,
            requested=requested,
            bypass=bypass,
            hits=hits,
            partial=partial,
            ranges=ranges,
            aligned_scans=int(aligned),
        )
        for key, count in stats.items():
            group[key] = group.get(key, 0) + count
    if not result:
        raise ValueError("no ordinal events recorded")
    return result


def add_lsm_detail(group, event):
    detail = event["lsm"]
    work = detail.get("work")
    if work not in (
        "cleanup",
        "manifest",
        "wal",
        "reconcile",
        "bulk",
        "flush",
        "compaction",
    ):
        raise ValueError("unknown LSM maintenance work")
    part = group.setdefault("by_work", {}).setdefault(work, {"operations": 0})
    part["operations"] += 1
    for key in ("thread_read_bytes", "thread_written_bytes", "major_faults"):
        part[key] = part.get(key, 0) + metric(event, key)
    # Process gauges can overlap across workers. Retain the largest observed
    # change within one span, never a sum over simultaneous intervals.
    for key in ("anonymous", "charged", "cache", "scratch"):
        if key not in detail["before"] or key not in detail["after"]:
            continue
        delta = metric(detail["after"], key) - metric(detail["before"], key)
        gauge = part.setdefault(key, dict(samples=0, min_delta=delta, max_delta=delta))
        gauge["samples"] += 1
        gauge["min_delta"] = min(gauge["min_delta"], delta)
        gauge["max_delta"] = max(gauge["max_delta"], delta)


def maintenance_summary(lines, bounds):
    """Attribute whole same-thread spans, retaining boundary crossings separately."""
    timeline = []
    for name, (begin, end) in bounds.items():
        if begin <= 0 or end < begin or (timeline and begin < timeline[-1][2]):
            raise ValueError("invalid maintenance clock")
        timeline.append((name, begin, end))
    if not timeline:
        raise ValueError("no maintenance boundaries")
    groups = {}
    seen = 0
    for line in lines:
        marker = "maintenance_io {"
        if marker not in line:
            continue
        event = json.loads("{" + line.split(marker, 1)[1])
        kind = event.get("kind")
        if kind not in (
            "posting_checkpoint",
            "posting_rebase",
            "vector_checkpoint",
            "text_merge",
            "lsm",
            "source",
            "posting_refresh",
        ):
            raise ValueError("unknown maintenance kind")
        begin = metric(event, "start_unix_ns")
        end = metric(event, "end_unix_ns")
        if begin == 0 or end < begin:
            raise ValueError("invalid worker clock")
        seen += 1
        matches = [
            name for name, left, right in timeline if begin < right and end > left
        ]
        if not matches:
            phase = "outside"
        elif len(matches) == 1 and (
            bounds[matches[0]][0] <= begin and end <= bounds[matches[0]][1]
        ):
            phase = matches[0]
        else:
            phase = "crossing_" + "_".join(matches)
        group = groups.setdefault(phase, {}).setdefault(kind, {"operations": 0})
        group["operations"] += 1
        for key in ("thread_read_bytes", "thread_written_bytes", "major_faults"):
            group[key] = group.get(key, 0) + metric(event, key)
        if kind == "lsm" and "lsm" in event:
            add_lsm_detail(group, event)
    if not seen:
        raise ValueError("no maintenance I/O events recorded")
    return groups


def catchup_summary(events, bounds):
    """Summarize long stages. Workers can overlap each other and client waits."""
    result = {}
    first, last = (
        ("recovery", "recovery") if "recovery" in bounds else ("update", "full_index")
    )
    for event in events:
        kind, stage = event.get("kind"), event.get("stage")
        if kind == "client":
            valid = stage in ("targets", "enrichment", "derived", "repair", "merge")
        elif kind == "dense_batch":
            valid = stage in (
                "collect",
                "validate",
                "documents",
                "embeddings",
                "coverage",
                "finish",
            )
        elif kind == "bookkeeping":
            valid = stage in ("markers", "counters", "mappings", "commit", "cache")
        else:
            valid = kind in ("dense_vector", "full_text") and stage in (
                "prepare",
                "apply",
                "publish",
            )
        begin = metric(event, "start_unix_ns")
        end = metric(event, "end_unix_ns")
        if not valid or not begin or end <= begin:
            raise ValueError("invalid catch-up stage")
        if end <= bounds[first][0] or begin >= bounds[last][1]:
            continue
        phase = next(
            (name for name, (a, b) in bounds.items() if a <= begin and end <= b),
            "crossing",
        )
        group = result.setdefault(phase, {}).setdefault(
            f"{kind}.{stage}", {"count": 0, "wall_ns": 0, "max_ns": 0}
        )
        group["count"] += 1
        group["wall_ns"] += end - begin
        group["max_ns"] = max(group["max_ns"], end - begin)
        for key in ("thread_cpu_us", "thread_read_bytes", "thread_written_bytes"):
            group[key] = group.get(key, 0) + metric(event, key)
    return result


def verify_intervals(events, truth, queries, *, progress=None, stages=()):
    # Old binaries do not report these. Never substitute a query interval
    # for missing maintenance or idle counters.
    if not events and not truth and progress is None and not stages:
        return {}
    phases = (
        "indexed",
        "consolidation",
        "quiet",
        "idle",
        "intervention",
        "reopened",
        "warm",
    )
    if progress is not None or stages:
        prefix = tuple(item.get("phase") for item in progress or ())
        if prefix not in (("update", "ack_sample", "full_index"), ("recovery",)):
            raise ValueError("incomplete catch-up intervals")
        events = [*progress, *events]
        phases = (*prefix, *phases)
    if tuple(item.get("phase") for item in events) != phases or len(truth) != 1:
        raise ValueError("incomplete I/O intervals or exhaustive reference")
    result = {}
    device_present = events[0]["device"] is not None
    previous_end = 0
    for item in events:
        metric(item, "duration_ns")
        begin = metric(item, "start_unix_ns")
        end = metric(item, "end_unix_ns")
        if not begin or begin < previous_end or end < begin:
            raise ValueError("invalid transition interval clock")
        previous_end = end
        device = item["device"]
        if (device is not None) != device_present:
            raise ValueError("inconsistent device accounting")
        if device is not None:
            for k in ("reads", "bytes", "writes", "written"):
                metric(device, k)
        for k in ("process_read_bytes", "process_written_bytes"):
            if item[k] is not None:
                metric(item, k)
        name = item["phase"]
        key = "post_idle_search" if name == "idle" else name
        result[key] = dict(item, phase=key)
    total = metric(truth[0], "total")
    hits = metric(truth[0], "matches")
    if (
        not queries
        or metric(truth[0], "queries") != queries
        or total != queries * 10
        or hits > total
    ):
        raise ValueError("invalid exhaustive reference")
    summary = {"intervals": result, "recall_at_10": hits / total}
    if progress:
        bounds = {
            item["phase"]: (item["start_unix_ns"], item["end_unix_ns"])
            for item in progress
        }
        summary["catchup_stages"] = catchup_summary(stages, bounds)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("timeline", type=Path)
    parser.add_argument(
        "--maintenance", type=Path, help="Worker log on the same Unix clock"
    )
    parser.add_argument(
        "--ordinals", type=Path, help="ANTFLY_BENCH_ORDINAL_IO log on the same clock"
    )
    args = parser.parse_args()
    with args.timeline.open() as source, ExitStack() as stack:
        maintenance = (
            stack.enter_context(args.maintenance.open()) if args.maintenance else None
        )
        ordinals = stack.enter_context(args.ordinals.open()) if args.ordinals else None
        result = transition_io(source, maintenance, ordinals)
        print(json.dumps(result, allow_nan=False))
