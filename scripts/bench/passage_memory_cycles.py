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

"""Compare isolated fixed-cardinality DB lifetimes in fresh processes."""

import argparse
import hashlib
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
from itertools import pairwise
from pathlib import Path

PREFIX = "ANTFLY_BENCH_MEMORY_"
ORDINAL_CASES = {
    "ordinal_control": (),
    "ordinal_expand": ("EXPAND",),
    "ordinal_fill": ("EXPAND", "FIRST_FILL"),
    "ordinal_scoped": ("EXPAND", "FIRST_FILL", "SCOPE"),
    "ordinal_preserved": ("EXPAND", "FIRST_FILL", "SCOPE", "COMPACTION"),
    "ordinal_cursor": ("EXPAND", "FIRST_FILL", "INTERLEAVED"),
    "ordinal_prefix": ("EXPAND", "FIRST_FILL", "INTERLEAVED", "WINDOW_PREFIX"),
}


def ordinal_environment(base, name):
    if name not in ORDINAL_CASES:
        return base
    # Pin the entire comparison. Linux now enables both expansion and
    # first fill by default, so omitting a switch can collapse two cases.
    env = {
        k: v
        for k, v in base.items()
        if not k.startswith(
            ("ANTFLY_EXPERIMENT_ORDINAL_", "ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_")
        )
    }
    env["ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS"] = "1"
    env["ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_RANGES"] = "1"
    for k in (
        "EXPAND",
        "FIRST_FILL",
        "INTERLEAVED",
        "WINDOW_PREFIX",
        "SCOPE",
        "COMPACTION",
    ):
        env["ANTFLY_EXPERIMENT_ORDINAL_" + k] = "1" if k in ORDINAL_CASES[name] else "0"
    return env


MERGE_CASES = {
    "collect": (False, False),
    "merge_reads": (True, False),
    "merge_paced": (True, False),
    "merge_scratch": (False, True),
    "merge_both": (True, True),
}


# Every comparison keeps grouped merge reads and compact metadata fixed.
# The unbounded benchmark-only table switch would obscure retention costs.
POSTING_CASES = {
    "posting_control": (),
    "posting_selected": ("SELECTED_POSTING_READS",),
    "posting_adaptive": ("ADAPTIVE_POSTING_READS",),
    "posting_keep": ("RETAIN_POSTING_PAGES",),
    "directory_keep": ("RETAIN_VECTOR_DIRECTORY",),
    "keep_vector_pair": ("RETAIN_POSTING_PAGES", "RETAIN_VECTOR_DIRECTORY"),
    "keep_with_directory": (
        "RETAIN_POSTING_PAGES",
        "RETAIN_TABLE_PAGES",
        "RETAIN_VECTOR_DIRECTORY",
    ),
    "leveled_keep": (
        "RETAIN_POSTING_PAGES",
        "RETAIN_VECTOR_DIRECTORY",
        "RETAIN_LEVELED_PAGES",
    ),
    "keep_with_reserve": (
        "RETAIN_POSTING_PAGES",
        "RETAIN_VECTOR_DIRECTORY",
        "RETAIN_TABLE_PAGES",
        "RETAIN_LEVELED_PAGES",
    ),
    "table_keep": ("RETAIN_TABLE_PAGES",),
    "keep_both": ("RETAIN_POSTING_PAGES", "RETAIN_TABLE_PAGES"),
    "posting_combined": (
        "ADAPTIVE_POSTING_READS",
        "RETAIN_POSTING_PAGES",
        "RETAIN_TABLE_PAGES",
    ),
}
for control in (
    "keep_with_directory",
    "keep_with_reserve",
    "leveled_keep",
    "keep_vector_pair",
):
    POSTING_CASES[control + "_batched"] = (
        *POSTING_CASES[control],
        "COVERAGE_BATCH_READS",
    )
    POSTING_CASES[control + "_reserved_directory"] = (
        *POSTING_CASES[control + "_batched"],
        "RESERVE_VECTOR_DIRECTORY",
    )
POSTING_SWITCHES = sorted({s for arm in POSTING_CASES.values() for s in arm})


def posting_environment(base, name):
    if name not in POSTING_CASES:
        return base
    env = merge_environment(base, "merge_reads")
    for key in (
        "ANTFLY_BENCH_RETAIN_SST_PAGES",
        "ANTFLY_BENCH_PRIME_VECTOR_DIRECTORY",
        "ANTFLY_BENCH_WIDE_POSTINGS",
    ):
        env.pop(key, None)
    env.update(
        ANTFLY_EXPERIMENT_COMPACT_METADATA_READS="1",
        ANTFLY_EXPERIMENT_ORDERED_POSTING_READS="1",
        ANTFLY_EXPERIMENT_KEEP_SMALL_POSTINGS="0",
        ANTFLY_EXPERIMENT_CHECKPOINT_SCRATCH="0",
        ANTFLY_BENCH_MAINTENANCE_IO="1",
    )
    for key in POSTING_SWITCHES:
        env["ANTFLY_EXPERIMENT_" + key] = str(int(key in POSTING_CASES[name]))
    return env


TABLE_OUTPUT = re.compile(r"passage_table_output level=(\d+) bytes=(\d+) advised=(\d+)")


def posting_activity(lines):
    # One record per completed advice or successful single-leaf read. A zero
    # is useful evidence that a treatment did not reach the selected path.
    totals = {
        "selected_reads": 0,
        "selected_bytes": 0,
        "ordered_reads": 0,
        "ordered_bytes": 0,
        "tables_bytes": 0,
        "leveled_tables_bytes": 0,
        "l0_output_bytes": 0,
        "l0_advised_bytes": 0,
        "leveled_output_bytes": 0,
        "leveled_advised_bytes": 0,
        "postings_bytes": 0,
        "vector_directory_bytes": 0,
    }
    for line in lines:
        if match := re.search(
            r"passage_output_admission kind=(tables|leveled_tables|postings|vector_directory) bytes=(\d+)",
            line,
        ):
            totals[match[1] + "_bytes"] += int(match[2])
        elif match := TABLE_OUTPUT.search(line):
            tier = "leveled" if int(match[1]) else "l0"
            totals[tier + "_output_bytes"] += int(match[2])
            totals[tier + "_advised_bytes"] += int(match[3])
        elif match := re.search(r"passage_selected_read bytes=(\d+)", line):
            totals["selected_reads"] += 1
            totals["selected_bytes"] += int(match[1])
        elif match := re.search(r"passage_ordered_reads calls=(\d+) bytes=(\d+)", line):
            totals["ordered_reads"] += int(match[1])
            totals["ordered_bytes"] += int(match[2])
    return totals


def merge_environment(base, name):
    if name not in MERGE_CASES and name not in ORDINAL_CASES:
        return base
    reads, scratch = MERGE_CASES.get(name, (False, False))
    return base | {
        "ANTFLY_EXPERIMENT_LSM_MERGE_READS": str(int(reads)),
        "ANTFLY_EXPERIMENT_LSM_MERGE_PACING": str(int(name == "merge_paced")),
        "ANTFLY_EXPERIMENT_LSM_MERGE_SCRATCH": str(int(scratch)),
    }


CASES = {
    **{name: {"SYNC": "1", "COLLECT": "1"} for name in ORDINAL_CASES},
    "primary": {"NO_TEXT": "1", "NO_VECTOR": "1"},
    "text": {"NO_VECTOR": "1"},
    "dense": {"NO_TEXT": "1"},
    "both": {},
    "sync": {"SYNC": "1"},
    **{name: {"SYNC": "1", "COLLECT": "1"} for name in MERGE_CASES},
    **{name: {"SYNC": "1", "COLLECT": "1"} for name in POSTING_CASES},
    "capture": {"SYNC": "1", "COLLECT": "1"},
    "capture_pool": {"SYNC": "1", "COLLECT": "1", "WAL_POOL": "1"},
    "pool": {"SYNC": "1", "COLLECT": "1", "WAL_POOL": "1"},
    "pool_cut": {
        "SYNC": "1",
        "COLLECT": "1",
        "WAL_POOL": "1",
        "ANN_CUT": str(2 * 1024**2),
    },
    "ann_cut": {"SYNC": "1", "COLLECT": "1", "ANN_CUT": str(2 * 1024**2)},
    "buckets": {"BUCKETS": "1"},
    "small_collect": {"PAGE_CLASS": "1", "SYNC": "1", "COLLECT": "1"},
    "slabs": {"SYNC": "1", "COLLECT": "1", "PAGE_CLASS": "1", "RECYCLE": "1"},
    "slabs_release": {
        "SYNC": "1",
        "COLLECT": "1",
        "PAGE_CLASS": "1",
        "RECYCLE": "1",
        "PURGE": "1",
    },
    "medium_collect": {"PAGE_CLASS": "2", "SYNC": "1", "COLLECT": "1"},
    "large_collect": {"PAGE_CLASS": "3", "SYNC": "1", "COLLECT": "1"},
    "buckets_collect": {"BUCKETS": "1", "SYNC": "1", "COLLECT": "1"},
    "purge": {"PURGE": "1"},
}


SCRATCH_FIELDS = (
    "scratch_peak",
    "scratch_current",
    "scratch_admitted",
    "scratch_denied",
    "scratch_overflow",
)


def scratch_summary(samples):
    if not any("scratch_current" in sample for sample in samples):
        return None
    measured = [s for s in samples if s["phase"] not in ("baseline", "closed")]
    previous = {}
    for s in measured:
        for key in SCRATCH_FIELDS:
            values = s.get(key)
            if (
                not isinstance(values, list)
                or len(values) != 3
                or any(type(x) is not int or x < 0 for x in values)
            ):
                raise ValueError("missing or invalid scratch counters")
            if key != "scratch_current" and any(
                x < y for x, y in zip(values, previous.get(key, [0] * 3), strict=True)
            ):
                raise ValueError("scratch counters reset before close")
        if s["phase"] == "db_closed" and any(s["scratch_current"]):
            raise ValueError("live scratch after database close")
        previous = s
    return {
        key: [
            s[key]
            for s in measured
            if s["phase"] in ("idle", "resumed", "fixed_paired", "db_closed")
        ]
        for key in (*SCRATCH_FIELDS, "requested_by_budget", "superseded")
    }


def summarize(
    samples, cycles, purge, read_repeats=0, isolate_lexical=False, transition=False
):
    stages = ["ack", "indexed", "consolidated", "idle"]
    if purge:
        stages.append("purged")
    stages.append("resumed")
    expected = [("baseline", 0)]
    expected.extend((p, i) for i in range(cycles) for p in stages)
    if read_repeats:
        phases = ["fixed_start", "fixed_dense"]
        if isolate_lexical:
            phases.append("fixed_lexical")
        phases.append("fixed_paired")
        expected.extend((p, cycles - 1) for p in phases)
    expected.extend([("db_closed", cycles), ("closed", cycles)])
    if [(s["phase"], s["cycle"]) for s in samples] != expected:
        raise ValueError("incomplete or out-of-order lifecycle")
    baseline, closed = samples[0], samples[-1]
    for field in (
        "live",
        "blocks",
        "views",
        "references",
        "retired",
        "catalogs",
        "catalog_refs",
    ):
        if closed[field] != baseline[field]:
            raise ValueError(f"{field} did not return to its baseline")
    for sample in samples:
        for name in (
            "idle_workspace",
            "superseded",
            "hot_posting",
            "ordinal_forward",
            "ordinal_reverse",
        ):
            if name not in sample:
                continue
            value = sample[name]
            if type(value) is not int or value < 0:
                raise ValueError(f"invalid {name} ownership")
            if sample["phase"] == "closed" and value != baseline.get(name, 0):
                raise ValueError(f"{name} did not return to its baseline")
        if "serving_wal_retained" in sample:
            expected_bytes = sum(
                sample[f"serving_wal_{part}"]
                for part in ("nodes", "chunks", "replay", "pool")
            )
            if (
                expected_bytes != sample["serving_wal_retained"]
                or sample["serving_wal_pooled_nodes"] > sample["serving_wal_pool"]
                or (sample["phase"] in ("db_closed", "closed") and expected_bytes)
            ):
                raise ValueError("inconsistent serving WAL ownership")
        if sample.get("small_seen_bytes") is not None:
            seen = sample["small_seen_bytes"]
            resident = sample["small_resident_bytes"]
            unmapped = sample["small_unmapped_bytes"]
            unoccupied = sample.get("small_resident_without_live_bytes")
            if unoccupied is not None and (
                not 0 <= unoccupied <= resident
                or (sample["phase"] == "closed" and unoccupied != resident)
            ):
                raise ValueError("invalid live allocation page coverage")
            if min(seen, resident, unmapped) < 0 or resident + unmapped > seen:
                raise ValueError("invalid small-allocation page coverage")
    idle = [s for s in samples if s["phase"] == "idle"]
    resumed = [s for s in samples if s["phase"] == "resumed"]
    # Report the raw series so step changes and plateaus remain visible.
    report = {
        "idle": {
            k: [s[k] for s in idle]
            for k in idle[0]
            if k not in ("phase", "cycle", "search_us", "search_route")
        },
        "resumed_search_us": [s["search_us"] for s in resumed],
        "indexed_routes": [
            s.get("search_route") for s in samples if s["phase"] == "indexed"
        ],
        "resumed_routes": [s.get("search_route") for s in resumed],
        "indexed_self_rank": [
            s["self_rank"] for s in samples if s["phase"] == "indexed"
        ],
        "resumed_self_rank": [s["self_rank"] for s in resumed],
        "closed": closed,
    }
    # These are sampled advances. More than one checkpoint can occur
    # between samples. Do not count the initial base as a checkpoint.
    cuts = [s.get("ann_checkpoint_through") for s in idle]
    if any(cut is not None for cut in cuts):
        if any(type(cut) is not int or cut < 0 for cut in cuts) or cuts != sorted(cuts):
            raise ValueError("incomplete or regressing serving checkpoint")
        # Compare idle samples at similar levels of live replay debt. RSS,
        # requested bytes and committed pages overlap. Never add them together.
        points = []
        for i, (a, b) in enumerate(pairwise(cuts), start=1):
            if a == b:
                continue
            row = idle[i]
            points.append(
                {
                    "cycle": row["cycle"],
                    "through": b,
                    "wal_bytes": row.get("ann_wal_bytes"),
                    "live": row["live"],
                    "backing_bytes": row.get("backing_bytes"),
                    "anon": row["anon"],
                    "retired": row["retired"],
                }
            )
        report["serving_checkpoint_advances"] = len(points)
        report["idle_after_checkpoint"] = points
    if purge and not transition:
        # A transition measures after the idle queries, not before them.
        after = [s for s in samples if s["phase"] == "purged"]
        if any(s["anon"] is None or s["malloc_used"] is None for s in after):
            raise ValueError(
                "purge comparison requires a GNU/Linux target with mallinfo2"
            )
        report["median_anon_release_bytes"] = statistics.median(
            x["anon"] - y["anon"] for x, y in zip(idle, after)
        )
    if read_repeats:
        fixed = [s for s in samples if s["phase"].startswith("fixed_")]
        order = resumed[-1].get("ordered_rows")
        if (
            not order
            or order[0] is None
            # The Zig loop checks the lexical ranking separately. No dense
            # query runs at the lexical boundary, even for verification.
            or any(
                s.get("ordered_rows")
                != (None if s["phase"] == "fixed_lexical" else order)
                for s in fixed
            )
        ):
            raise ValueError("fixed-index result order changed")
        report["fixed_reads"] = {
            field: [s[field] for s in fixed]
            for field in (
                "live",
                "anon",
                "resident",
                "charged",
                "cache",
                "ordinal_forward",
                "ordinal_reverse",
                "idle_workspace",
                "ordinal_bypasses",
                "malloc_used",
                "malloc_reserved",
                "hot_posting",
                "serving_wal_retained",
            )
        }
        report["fixed_reads"]["phases"] = phases
    return report


def transition_summary(
    lines, count, release, *, interleaved_rows=None, catchup_io=False
):
    from passage_transition_io import (
        maintenance_summary,
        ordinal_summary,
        verify_intervals,
    )

    intervals = []
    progress_io = []
    stages = []
    maintenance = []
    ordinals = []
    truth = []
    passes = []
    filters = []
    event = None
    # This single-cycle fixture emits progress once the full index catches
    # up. A merge finishing before that marker can move I/O out of the
    # measured search and consolidation intervals.
    tables = {}
    progress_seen = False
    for line in lines:
        if "memory_progress {" in line:
            if progress_seen:
                raise ValueError("multiple transition progress markers")
            progress_seen = True
        elif "memory_progress_io {" in line:
            progress_io.append(json.loads(line.split("memory_progress_io ", 1)[1]))
        elif "memory_replay_io {" in line:
            progress_io.append(json.loads(line.split("memory_replay_io ", 1)[1]))
        elif "memory_catchup_stage {" in line:
            stages.append(json.loads(line.split("memory_catchup_stage ", 1)[1]))
        elif "passage_table_output " in line:
            match = TABLE_OUTPUT.search(line)
            if not match:
                raise ValueError("invalid table output counters")
            where = "after_progress" if progress_seen else "before_progress"
            tier = "leveled" if int(match[1]) else "l0"
            totals = tables.setdefault(where, {}).setdefault(
                tier, {"files": 0, "bytes": 0, "advised": 0}
            )
            totals["files"] += 1
            totals["bytes"] += int(match[2])
            totals["advised"] += int(match[3])
        elif "maintenance_io {" in line:
            maintenance.append(line)
        elif "ordinal_io {" in line:
            ordinals.append(line)
        elif "memory_interval {" in line:
            intervals.append(json.loads(line.split("memory_interval ", 1)[1]))
        elif "memory_transition_truth {" in line:
            truth.append(json.loads(line.split("memory_transition_truth ", 1)[1]))
        elif "memory_filtered {" in line:
            filters.append(json.loads(line.split("memory_filtered ", 1)[1]))
        elif "memory_transition {" in line:
            passes.append(json.loads(line.split("memory_transition ", 1)[1]))
        elif "memory_purge {" in line:
            if not release or len(passes) != 2 or event is not None:
                raise ValueError("misplaced memory release")
            event = json.loads(line.split("memory_purge ", 1)[1])
            if any(
                type(event.get(k)) is not bool
                for k in ("libc_supported", "libc_released")
            ):
                raise ValueError("invalid memory release")
    if [p.get("phase") for p in passes] != [
        "indexed",
        "idle",
        "intervention",
        "reopened",
        "warm",
    ] or release != (event is not None):
        raise ValueError("incomplete transition")
    order = passes[0].get("ordered")
    if (
        not isinstance(order, str)
        or len(order) != 64
        or len(bytes.fromhex(order)) != 32
    ):
        raise ValueError("missing transition order")
    for p in passes:
        if p.get("queries") != count or p.get("ordered") != order:
            raise ValueError("different transition queries or order")
        times = [p.get(k) for k in ("p50_us", "p95_us", "p99_us")]
        if any(type(t) is not int or t < 0 for t in times) or times != sorted(times):
            raise ValueError("invalid transition latency")
    if interleaved_rows is not None:
        if [m.get("phase") for m in filters] != [p["phase"] for p in passes]:
            raise ValueError("missing interleaved database measurements")
        expected = count * (interleaved_rows // 10)
        for item, sample in zip(filters, passes, strict=True):
            work = item.get("work")
            fields = (
                "positions",
                "hits",
                "windows",
                "ranges",
                "resolution_ns",
                "hbc_ns",
            )
            if not isinstance(work, dict) or any(
                type(work.get(k)) is not int or work[k] < 0 for k in fields
            ):
                raise ValueError("invalid interleaved counters")
            if (
                work["positions"] != expected
                or work["windows"] > expected
                or work["hits"] + work["ranges"] > expected
            ):
                raise ValueError("inconsistent interleaved work")
            sample["ordinal_work"] = work
            primary = item.get("primary")
            if primary is not None:
                if not isinstance(primary, dict) or any(
                    type(primary.get(k)) is not int or primary[k] < 0
                    for k in ("loads", "bytes", "decodes", "hits", "misses")
                ):
                    raise ValueError("invalid primary read counters")
                sample["primary"] = primary
        if not truth:
            raise ValueError("missing filtered exhaustive reference")
    elif filters:
        raise ValueError("unexpected interleaved run")
    before, after = passes[1]["anon_after"], passes[2]["anon_before"]
    measurements = verify_intervals(
        intervals,
        truth,
        count,
        progress=progress_io if catchup_io or progress_io else None,
        stages=stages,
    )
    if tables:
        if not progress_seen:
            raise ValueError("missing table output progress marker")
        measurements["table_output"] = tables
    if maintenance or ordinals:
        bounds = {
            phase: (event["start_unix_ns"], event["end_unix_ns"])
            for phase, event in measurements.get("intervals", {}).items()
        }
        if maintenance:
            measurements["maintenance"] = maintenance_summary(maintenance, bounds)
        if ordinals:
            measurements["ordinals"] = ordinal_summary(ordinals, bounds)
    return {
        "passes": passes,
        **measurements,
        "intervention": event,
        "anon_release_bytes": None
        if before is None or after is None
        else before - after,
    }


def check_order(samples, baseline, *, require_hbc=False):
    if require_hbc and any(
        s.get("search_route") != "hbc"
        for s in samples
        if s["phase"]
        in ("indexed", "resumed", "fixed_start", "fixed_dense", "fixed_paired")
    ):
        raise ValueError(
            "expected filtered HBC searches, rebuild memory-cycle-bench and check the route"
        )
    indexed = [s.get("ordered_rows") for s in samples if s["phase"] == "indexed"]
    resumed = [s.get("ordered_rows") for s in samples if s["phase"] == "resumed"]
    if not indexed or any(not order or order[0] is None for order in indexed):
        raise ValueError("missing ordered dense hits")
    if indexed != resumed:
        raise ValueError("dense order changed after reclamation")
    if baseline is not None and indexed != baseline:
        raise ValueError("dense order changed between cases")
    return indexed


def history_summary(lines):
    samples = [
        json.loads(line.split("memory_history ", 1)[1])
        for line in lines
        if "memory_history {" in line
    ]
    if len(samples) != 1:
        raise ValueError("expected one page history after close")
    point = samples[0]
    bounds = [64 << n for n in range(10)]
    origins = [
        "other",
        "ingestion",
        "dense_replay",
        "text_replay",
        "checkpoint",
        "query",
        "lsm_read",
        "source",
    ]
    if (
        not isinstance(point, dict)
        or point.get("bounds") != bounds
        or point.get("origins") != origins
        or type(point.get("sampled_pages")) is not int
        or not 0 < point["sampled_pages"] <= 32768
        or type(point.get("missed_tags")) is not int
        or point["missed_tags"] < 0
    ):
        raise ValueError("invalid sampled page counts")
    counts = point.get("resident_pages")
    if (
        not isinstance(counts, list)
        or len(counts) != len(origins)
        or any(
            not isinstance(row, list)
            or len(row) != len(bounds)
            or any(type(n) is not int or n < 0 for n in row)
            for row in counts
        )
        or sum(map(sum, counts)) > point["sampled_pages"]
    ):
        raise ValueError("invalid resident page counts")
    return {
        "bounds": bounds,
        "sampled_pages": point["sampled_pages"],
        "missed_tags": point["missed_tags"],
        "resident_by_last_small_request": dict(zip(origins, counts, strict=True)),
    }


def paired_admission(lines, cycles):
    """Zig has already checked IDs, projection, revision and scores pairwise."""
    pairs = [
        json.loads(line.split("memory_paired ", 1)[1])
        for line in lines
        if "memory_paired {" in line
    ]
    if len(pairs) != cycles:
        raise ValueError("missing paired admission results")
    for i, sample in enumerate(pairs):
        if (
            not isinstance(sample, dict)
            or any(
                type(sample.get(k)) is not int
                for k in ("cycle", "queries", "matches", "reclaimed", "bypassed")
            )
            or sample["cycle"] != i
            or sample["queries"] != 8
            or not 0 <= sample["matches"] <= 80
            or min(sample["reclaimed"], sample["bypassed"]) < 0
        ):
            raise ValueError("invalid paired admission sample")
    if not any(p["bypassed"] and p["reclaimed"] for p in pairs):
        raise ValueError("admission bypass not exercised, increase --rows")
    return {
        "queries": 8 * cycles,
        "recall_at_10": sum(p["matches"] for p in pairs) / (80 * cycles),
        "bypassed": sum(p["bypassed"] for p in pairs),
        "reclaimed": sum(p["reclaimed"] for p in pairs),
        "matches_by_cycle": [p["matches"] for p in pairs],
    }


def exact_matches(lines, order, rows):
    """One query per revision. Report counts and never treat repeats as new queries."""
    exact = [
        json.loads(line.split("memory_truth ", 1)[1])
        for line in lines
        if "memory_truth [" in line
    ]
    if len(exact) != len(order):
        raise ValueError("missing exhaustive reference")
    counts = []
    for top, hits in zip(exact, order, strict=True):
        if (
            not isinstance(top, list)
            or len(top) != 10
            or any(type(i) is not int or not 0 <= i < rows for i in top)
            or len(set(top)) != 10
            or top[0] != 0
        ):
            raise ValueError("invalid exhaustive reference")
        counts.append(len(set(top).intersection(hits)))
    return counts


def site_totals(lines, cycles):
    expected = {0, max(0, cycles // 2 - 1), cycles - 1}
    totals = {}
    for line in lines:
        if "memory_site {" not in line:
            continue
        site = json.loads(line.split("memory_site ", 1)[1])
        cycle = site["cycle"]
        address = hex(site["return_address"])
        group = totals.setdefault(cycle, {})
        if address in group or min(site["bytes"], site["count"]) <= 0:
            raise ValueError("inconsistent live allocation site")
        group[address] = {"bytes": site["bytes"], "count": site["count"]}
    if set(totals) != expected:
        raise ValueError("missing allocation census")
    return totals


SCRATCH_DOMAINS = ("construction", "checkpoint", "query")
PRESSURE_ARMS = ("pressured", "admission", "windows", "combined")
PRESSURE_KEYS = {
    "ANTFLY_EXPERIMENT_" + k
    for k in ("FILE_PRESSURE", "IO_PRESSURE", "TRANSIENT_ADMISSION", "FLEX_REPLAY")
}
SCRATCH_ARMS = ("control", *SCRATCH_DOMAINS, "phase", *PRESSURE_ARMS)
SCRATCH_KEYS = {
    arm: "ANTFLY_EXPERIMENT_" + arm.upper() + "_SCRATCH"
    for arm in (*SCRATCH_DOMAINS, "phase")
}


def scratch_environment(base, arm):
    if arm is None:
        return base
    # Keep every other setting identical and remove inherited phase overrides.
    excluded = set(SCRATCH_KEYS.values()) | PRESSURE_KEYS | {PREFIX + "PRESSURED"}
    env = {k: v for k, v in base.items() if k not in excluded}
    if arm in PRESSURE_ARMS:
        env[PREFIX + "PRESSURED"] = "1"
        env[SCRATCH_KEYS["phase"]] = "1"
        if arm in ("admission", "combined"):
            env["ANTFLY_EXPERIMENT_TRANSIENT_ADMISSION"] = "1"
        if arm in ("windows", "combined"):
            env["ANTFLY_EXPERIMENT_FLEX_REPLAY"] = "1"
    elif arm != "control":
        env[SCRATCH_KEYS[arm]] = "1"
    return env


def merge_scratch_coverage(name, scratch):
    if not scratch or not scratch["scratch_admitted"]:
        raise ValueError("missing merge scratch measurements")
    checkpoint = SCRATCH_DOMAINS.index("checkpoint")
    admitted = scratch["scratch_admitted"][-1][checkpoint]
    denied = scratch["scratch_denied"][-1][checkpoint]
    if not MERGE_CASES[name][1]:
        if admitted or denied:
            raise ValueError("unexpected merge scratch activity in " + name)
        return "disabled"
    if admitted:
        return "admitted"
    return "denied" if denied else "unexercised"


def scratch_coverage(arm, scratch):
    if not scratch or not scratch["scratch_admitted"]:
        raise ValueError("missing scratch measurements")
    counts = scratch["scratch_admitted"][-1]
    result = {}
    for domain, admitted in zip(SCRATCH_DOMAINS, counts, strict=True):
        if arm not in ("phase", domain, *PRESSURE_ARMS):
            if admitted:
                raise ValueError("unexpected scratch activation in " + arm)
        else:
            result[domain] = "admitted" if admitted else "unexercised"
    return result


def pressure_counts(samples):
    # Do not count the zero-valued post-close sample as an inactive treatment.
    keys = ("smaller_windows", "transient_scan", "transient_first", "admitted_second")
    rows = [s for s in samples if s["phase"] in ("idle", "fixed_paired", "resumed")]
    if not rows or not all(all(key in s for key in keys) for s in rows):
        raise ValueError("missing pressure counters")
    if any(type(s[k]) is not int or s[k] < 0 for s in rows for k in keys):
        raise ValueError("invalid pressure counter")
    return {key: max(s[key] for s in rows) for key in keys}


def cycle_progress(lines, cycles, seed_offset):
    progress = [
        json.loads(line.split("memory_progress ", 1)[1])
        for line in lines
        if "memory_progress {" in line
    ]
    if len(progress) != cycles:
        raise ValueError("missing cycle timings, rebuild memory-cycle-bench")
    for i, row in enumerate(progress):
        if (
            row["cycle"] != i
            or row["seed"] != seed_offset + i
            or not 0 <= row["ack_us"] <= row["searchable_us"]
        ):
            raise ValueError("invalid cycle seed or progress")
    return progress


def effort_sweep(lines, count):
    levels = [30, 35, 40, 45, 50]
    rows = [
        json.loads(line.split("memory_effort ", 1)[1])
        for line in lines
        if "memory_effort {" in line
    ]
    if len(rows) != count or count < 1:
        raise ValueError("incomplete effort sweep")
    for idx, row in enumerate(rows):
        if (
            row["query"] != idx
            or row["levels"] != levels
            or len(row["matches"]) != len(levels)
            or len(row["us"]) != len(levels)
            or len(row.get("ordered", [])) != len(levels)
            or any(
                len(ids) != 10
                or not all(type(v) is int and v >= 0 for v in ids)
                or len(set(ids)) != 10
                for ids in row["ordered"]
            )
            or not all(type(v) is int and 0 <= v <= 10 for v in row["matches"])
            or not all(type(v) is int and v >= 0 for v in row["us"])
        ):
            raise ValueError("unpaired or invalid effort sample")
    result = []
    for i, level in enumerate(levels):
        us = sorted(row["us"][i] for row in rows)
        ordered = json.dumps([row["ordered"][i] for row in rows], separators=(",", ":"))
        result.append(
            {
                "effort": level / 100,
                "queries": count,
                "ordered_sha256": hashlib.sha256(ordered.encode()).hexdigest(),
                "recall_at_10": sum(row["matches"][i] for row in rows) / (10 * count),
                "median_us": statistics.median(us),
                "p95_us": us[(95 * count - 1) // 100],
            }
        )
    return result


def glibc_summary(lines, samples, policy):
    markers = [
        line.split("memory_glibc_policy ", 1)[1]
        for line in lines
        if "memory_glibc_policy " in line
    ]
    if markers != [policy]:
        raise ValueError("expected exactly one matching glibc startup policy marker")
    return {
        "policy": policy,
        "samples": [
            {
                k: row[k]
                for k in ("phase", "cycle", "anon", "malloc_used", "malloc_reserved")
            }
            for row in samples
        ],
    }


def check_capacity(total, free):
    # ResourceManager's default reserve. The fixture uses std.testing.tmpDir
    # and no override. A permanently full device otherwise leaves replay
    # retrying CapacityUnavailable while the test waits for full indexing.
    floor = max(1 << 30, min(total // 20, 16 << 30))
    if free <= floor:
        raise ValueError(
            f"fixture disk has {free} bytes free at or below Antfly's {floor}-byte reserve. Increase disk or tmpfs capacity."
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "--glibc-policy",
        choices=("startup", "off"),
        nargs="+",
        help="Compare Antfly CLI malloc settings and libc defaults, one fresh GNU/Linux process per policy",
    )
    parser.add_argument("--rows", type=int, default=1024)
    parser.add_argument(
        "--cache-mib",
        type=int,
        default=16,
        help="LSM cache size for the fixture, including reopen",
    )
    parser.add_argument(
        "--effort-queries",
        type=int,
        default=0,
        help="Compare 0.30 through 0.50 on held-out filtered HBC queries after the last cycle. Exclude exhaustive reference work from ingestion comparisons.",
    )
    parser.add_argument(
        "--read-repeats",
        type=int,
        default=0,
        help="Append fixed-index dense then lexical+dense repetitions (requires both indexes)",
    )
    parser.add_argument(
        "--filtered",
        action="store_true",
        help="Issue dense queries through an all-matching text predicate and request arena",
    )
    parser.add_argument(
        "--isolate-lexical",
        action="store_true",
        help="Insert a lexical-only phase between the fixed dense and paired phases",
    )
    parser.add_argument(
        "--lexical-arena",
        action="store_true",
        help="Use a page-backed per-request arena for lexical search scratch only",
    )
    parser.add_argument("--cycles", type=int, default=8)
    parser.add_argument(
        "--seed-offset",
        type=int,
        default=0,
        help="Starting vector and query seed. Use --cycles 1 --seed-offset 1 for the same final vectors as two cycles starting at zero.",
    )
    parser.add_argument("--idle-ms", type=int, default=3000)
    parser.add_argument(
        "--interleaved",
        action="store_true",
        help="Cycle six equally selective predicates during the transition and check filtered exhaustive recall",
    )
    parser.add_argument(
        "--mapping-slots",
        type=int,
        help="Scale mapping capacity in the test process only (power of two from 2 to 2048)",
    )
    parser.add_argument(
        "--catchup-io",
        action="store_true",
        help="Include write, acknowledgement sampling and full-index waits in the I/O timeline",
    )
    parser.add_argument(
        "--transition-queries",
        type=int,
        default=0,
        help="Repeat held-out filtered queries across idle, release, DB reopen and warming",
    )
    parser.add_argument(
        "--check-order",
        action="store_true",
        help="require identical ordered hits before and after trim and across dense cases, using HBC for filtered searches",
    )
    parser.add_argument(
        "--sites",
        action="store_true",
        help="record live allocation return addresses at the first, middle and final idle samples",
    )
    parser.add_argument(
        "--cases",
        nargs="+",
        choices=CASES,
        default=["primary", "text", "dense", "both", "sync", "collect"],
    )
    parser.add_argument(
        "--scratch-arms",
        nargs="+",
        choices=SCRATCH_ARMS,
        help="Run the requested Linux policies in order, in separate processes. Requires --filtered. Always compare ordered hits.",
    )
    parser.add_argument(
        "--compare-geometry",
        action="store_true",
        help="Compare pressure arms by exhaustive top-ten overlap. Still require identical ordering within a construction policy. Includes truth generation in process elapsed time.",
    )
    parser.add_argument(
        "--paired-admission",
        action="store_true",
        help="Alternate admission on the same tree for eight filtered queries per cycle. Includes cache reclamation and exhaustive reference work, so exclude this run from throughput comparisons.",
    )
    parser.add_argument(
        "--history",
        action="store_true",
        help="Linux only. Sample virtual pages used by small requests, grouped by their last recorded allocation after close.",
    )
    parser.add_argument(
        "--exact-small",
        type=int,
        help="Limit small_collect to requests of exactly this size (1-32768).",
    )
    parser.add_argument(
        "--cycle-truth",
        action="store_true",
        help="Check per-cycle top-ten overlap against exhaustive neighbors and require unchanged order on the same index. Includes reference work in elapsed time.",
    )
    args = parser.parse_args()
    if not 1 <= args.cache_mib <= 2048:
        parser.error("expected an LSM cache size from 1 to 2048 MiB")
    if not 10 <= args.rows <= 1_000_000:
        parser.error("expected 10-1000000 rows")
    if args.check_order and all("NO_VECTOR" in CASES[c] for c in args.cases):
        parser.error("--check-order requires at least one dense case")
    if not 0 <= args.idle_ms <= 300000:
        parser.error("expected 0 to 300000 idle milliseconds")
    if args.interleaved and (
        args.rows % 5120 or not args.transition_queries or args.transition_queries % 6
    ):
        parser.error(
            "--interleaved requires complete groups of 5120 rows and six transition queries"
        )
    ordinal_comparison = any(case in ORDINAL_CASES for case in args.cases)
    if ordinal_comparison and (
        not args.interleaved or not set(args.cases) <= ORDINAL_CASES.keys()
    ):
        parser.error(
            "use --interleaved and only ordinal cases for a mapping comparison"
        )
    if args.mapping_slots is not None and (
        not args.interleaved
        or not 2 <= args.mapping_slots <= 2048
        or args.mapping_slots & (args.mapping_slots - 1)
    ):
        parser.error(
            "--mapping-slots requires --interleaved and a power of two from 2 to 2048"
        )
    if args.catchup_io and not args.transition_queries:
        parser.error("--catchup-io requires --transition-queries")
    if "slabs_release" in args.cases and not args.transition_queries:
        parser.error("slabs_release requires --transition-queries")
    if not 0 <= args.transition_queries <= 512 or (
        args.transition_queries
        and (
            args.cycles != 1
            or not args.filtered
            or args.effort_queries
            or args.read_repeats
            or args.paired_admission
            or args.compare_geometry
        )
    ):
        parser.error(
            "use up to 512 transition queries with --filtered --cycles 1 and no other query sweep"
        )
    if not 1 <= args.cycles <= 1000 or not 0 <= args.seed_offset <= 2**32 - args.cycles:
        parser.error("expected 1-1000 cycles with unsigned 32-bit seeds")
    if not 0 <= args.effort_queries <= 512 or (
        args.effort_queries and not args.filtered
    ):
        parser.error("--effort-queries requires --filtered and at most 512 queries")
    base = {k: v for k, v in os.environ.items() if not k.startswith(PREFIX)}
    if (args.isolate_lexical or args.lexical_arena) and not args.read_repeats:
        parser.error("lexical diagnostics require --read-repeats")
    if not 0 <= args.read_repeats <= 100000 or (
        args.read_repeats
        and any("NO_TEXT" in CASES[c] or "NO_VECTOR" in CASES[c] for c in args.cases)
    ):
        parser.error(
            "use --read-repeats with both indexes and at most 100000 repetitions"
        )
    if any(name in POSTING_CASES for name in args.cases) and (
        not set(args.cases) <= POSTING_CASES.keys()
        or args.scratch_arms
        or not (
            args.filtered
            and args.check_order
            and args.transition_queries
            and args.cycle_truth
        )
    ):
        parser.error(
            "use only posting cases with --filtered --check-order --transition-queries N --cycle-truth"
        )
    compare_merges = any(c in ("merge_scratch", "merge_both") for c in args.cases)
    if compare_merges and (
        args.scratch_arms or not set(args.cases) <= MERGE_CASES.keys()
    ):
        parser.error("use only merge cases without --scratch-arms for merge scratch")
    if args.scratch_arms and not args.filtered:
        parser.error("--scratch-arms requires --filtered")
    if args.exact_small is not None and (
        not 1 <= args.exact_small <= 32768 or "small_collect" not in args.cases
    ):
        parser.error("--exact-small requires small_collect and a size from 1 to 32768")
    if args.paired_admission and (not args.filtered or args.scratch_arms):
        parser.error("--paired-admission requires --filtered without --scratch-arms")
    if args.cycle_truth and (
        args.compare_geometry or any("NO_VECTOR" in CASES[c] for c in args.cases)
    ):
        parser.error(
            "--cycle-truth needs a vector index and is redundant with --compare-geometry"
        )
    if args.compare_geometry and (
        not args.scratch_arms
        or not set(args.scratch_arms) <= set(PRESSURE_ARMS)
        or args.check_order
    ):
        parser.error(
            "--compare-geometry needs only pressure arms and cannot relax --check-order"
        )
    orders = {}
    sweep_orders = {}
    cases = (
        (arm, name, policy)
        for arm in (args.scratch_arms or [None])
        for name in args.cases
        for policy in (args.glibc_policy or [None])
    )
    for arm, name, policy in cases:
        compare_order = ordinal_comparison or args.check_order or arm is not None
        config = dict(
            CASES[name],
            ROWS=str(args.rows),
            CACHE_MIB=str(args.cache_mib),
            CYCLES=str(args.cycles),
            SEED_OFFSET=str(args.seed_offset),
            READ_REPEATS=str(args.read_repeats),
            EFFORT_QUERIES=str(args.effort_queries),
            TRANSITION_QUERIES=str(args.transition_queries),
            IDLE_MS=str(args.idle_ms),
        )
        if policy is not None:
            config["GLIBC_POLICY"] = policy
        if args.interleaved:
            config["INTERLEAVED"] = "1"
            if args.mapping_slots is not None:
                config["MAPPING_SLOTS"] = str(args.mapping_slots)
        if args.history:
            config["HISTORY"] = "1"
        if name == "small_collect" and args.exact_small is not None:
            config["EXACT_SMALL"] = str(args.exact_small)
        if args.paired_admission:
            config["PAIRED"] = "1"
        if ordinal_comparison or args.compare_geometry or args.cycle_truth:
            config["TRUTH"] = "1"
        if args.filtered:
            if "NO_TEXT" in config or "NO_VECTOR" in config:
                parser.error("--filtered requires both indexes")
            config["FILTERED"] = "1"
            if compare_order:
                config["CHECK_ORDER"] = "1"
        if args.isolate_lexical:
            config["ISOLATE_LEXICAL"] = "1"
        if args.lexical_arena:
            config["LEXICAL_ARENA"] = "1"
        if args.sites:
            config["SITES"] = "1"
        env = {
            **ordinal_environment(scratch_environment(base, arm), name),
            **{PREFIX + k: v for k, v in config.items()},
            "ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS": "0",
        }
        env.pop("ANTFLY_EXPERIMENT_PACK_EXACT_CAPTURE", None)
        env["ANTFLY_BENCH_CATCHUP_IO"] = "1" if args.catchup_io else "0"
        # Force both arms explicitly so a shell override cannot contaminate
        # the control. Leave unrelated cases alone.
        env = posting_environment(merge_environment(env, name), name)
        if compare_merges:
            # Keep other checkpoint users out of the shared scratch counters.
            env[SCRATCH_KEYS["checkpoint"]] = "0"
        if name in ("capture", "capture_pool"):
            env["ANTFLY_EXPERIMENT_PACK_EXACT_CAPTURE"] = "1"
        root = Path(".zig-cache/tmp")
        while not root.exists():
            root = root.parent
        usage = shutil.disk_usage(root)
        try:
            check_capacity(usage.total, usage.free)
        except ValueError as exc:
            parser.error(str(exc))
        print(f"measuring {name}", file=sys.stderr, flush=True)
        started = time.monotonic_ns()
        result = subprocess.run(
            [str(args.binary.resolve()), "--require-no-skips"],
            env=env,
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        elapsed_ms = (time.monotonic_ns() - started) / 1e6
        if result.returncode:
            sys.stderr.write(result.stdout[-4000:])
            result.check_returncode()
        samples = [
            json.loads(line.split("memory_cycle ", 1)[1])
            for line in result.stdout.splitlines()
            if "memory_cycle {" in line
        ]
        summary = summarize(
            samples,
            args.cycles,
            "PURGE" in config,
            args.read_repeats,
            args.isolate_lexical,
            transition=bool(args.transition_queries),
        )
        if args.transition_queries:
            transition = transition_summary(
                result.stdout.splitlines(),
                args.transition_queries,
                "PURGE" in config,
                interleaved_rows=args.rows if args.interleaved else None,
                catchup_io=args.catchup_io,
            )
            if args.interleaved:
                transition["mapping_slots_override"] = args.mapping_slots
            event = transition["intervention"]
            if name == "purge" and not event["libc_supported"]:
                raise ValueError("process allocator purge requires GNU/Linux")
            summary["transition"] = transition
        if (
            args.seed_offset
            or args.effort_queries
            or "memory_progress {" in result.stdout
        ):
            summary["progress"] = cycle_progress(
                result.stdout.splitlines(), args.cycles, args.seed_offset
            )
        if args.effort_queries:
            summary["effort_sweep"] = effort_sweep(
                result.stdout.splitlines(), args.effort_queries
            )
        if compare_order and "NO_VECTOR" not in config:
            geometry = args.compare_geometry and bool(
                pressure_counts(samples)["smaller_windows"]
            )
            orders[geometry] = check_order(
                samples, orders.get(geometry), require_hbc=args.filtered
            )
            # Include every held-out query in the same comparison as the
            # per-cycle self match, even for implicit scratch-arm checks.
            if args.transition_queries or args.effort_queries:
                digests = (
                    [summary["transition"]["passes"][0]["ordered"]]
                    if args.transition_queries
                    else [s["ordered_sha256"] for s in summary["effort_sweep"]]
                )
                if sweep_orders.setdefault(geometry, digests) != digests:
                    raise ValueError("held-out query order changed between cases")
        if args.compare_geometry or args.cycle_truth:
            summary["truth_top_ten_matches"] = exact_matches(
                result.stdout.splitlines(), check_order(samples, None), args.rows
            )
        if args.paired_admission:
            summary["paired_admission"] = paired_admission(
                result.stdout.splitlines(), args.cycles
            )
        if name in POSTING_CASES:
            summary["posting_activity"] = posting_activity(result.stdout.splitlines())
        if scratch := scratch_summary(samples):
            summary["scratch"] = scratch
            summary["filtered"] = args.filtered
            summary["experiments"] = {
                k: v
                for k, v in env.items()
                if k
                in {
                    "ANTFLY_EXPERIMENT_" + suffix
                    for suffix in (
                        "PHASE_SCRATCH",
                        "CONSTRUCTION_SCRATCH",
                        "CHECKPOINT_SCRATCH",
                        "QUERY_SCRATCH",
                        "FILE_PRESSURE",
                        "IO_PRESSURE",
                        "TRANSIENT_ADMISSION",
                        "FLEX_REPLAY",
                        "LSM_MERGE_READS",
                        "LSM_MERGE_PACING",
                        "LSM_MERGE_SCRATCH",
                        "DEFER_SERVING_REWRITE",
                        "POST_INGEST_RECLAIM",
                        "COMPACT_METADATA_READS",
                        "ORDERED_POSTING_READS",
                        "KEEP_SMALL_POSTINGS",
                        *POSTING_SWITCHES,
                        "SNAPSHOT_ORDINAL_RANGES",
                        "SNAPSHOT_ORDINAL_WINDOWS",
                        "ORDINAL_EXPAND",
                        "ORDINAL_FIRST_FILL",
                        "ORDINAL_INTERLEAVED",
                        "ORDINAL_WINDOW_PREFIX",
                        "ORDINAL_MIB",
                        "ORDINAL_PARTIAL",
                        "ORDINAL_SCOPE",
                        "ORDINAL_COMPACTION",
                        "ORDINAL_TWO_WAY",
                    )
                }
            }
        if compare_merges:
            summary["merge_scratch_coverage"] = merge_scratch_coverage(name, scratch)
        if arm is not None:
            summary["scratch_arm"] = arm
            summary["scratch_coverage"] = scratch_coverage(arm, scratch)
        if arm in PRESSURE_ARMS:
            summary["synthetic_pressure"] = pressure_counts(samples)
        if policy is not None:
            summary["glibc"] = glibc_summary(
                result.stdout.splitlines(), samples, policy
            )
        summary["elapsed_ms"] = elapsed_ms
        if name in ("capture", "capture_pool"):
            rows, blocks, current = samples[-1]["capture_blocks"]
            if current or blocks <= 0 or rows < 8 * blocks:
                raise ValueError("unverified exact vector capture blocks")
            summary["packed_rows"] = rows
            summary["packed_blocks"] = blocks
        if "PAGE_CLASS" in config:
            if not samples[-1].get("class_peak_bytes"):
                raise ValueError("page-backed size class was never observed")
            if samples[-1].get("backing_bytes") != 0:
                raise ValueError("page-backed size class still active after close")
        if "WAL_POOL" in config and not any(summary["idle"]["serving_wal_pool"]):
            raise ValueError("no large WAL batch exercised the pool")
        if "ANN_CUT" in config and not summary.get("serving_checkpoint_advances"):
            raise ValueError(
                "no observed serving checkpoint, increase --cycles or --rows"
            )
        if args.history:
            summary["page_history"] = history_summary(result.stdout.splitlines())
        if args.sites:
            summary["sites"] = site_totals(result.stdout.splitlines(), args.cycles)
        print(
            json.dumps(
                {"case": name, "config": config, "summary": summary, "samples": samples}
            ),
            flush=True,
        )


if __name__ == "__main__":
    main()
