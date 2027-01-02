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

"""Observe a Linux read-only DB probe on a private fixture mount.

Run only on a disposable copy. This helper never receives credentials. The
request plan, per-query traces and ordered-result hashes stay on the test host.
"""

import argparse
import copy
import hashlib
import json
import math
import os
import re
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from passage_tree_probe import child_anon, file_pages

KINDS = {".afps": "posting", ".afvb": "vector", ".tbl": "table", ".seg": "text"}


def files(root):
    grouped = {k: [] for k in KINDS.values()}
    signature = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise ValueError("unexpected fixture link")
        if path.is_file() and path.suffix in KINDS:
            st = path.stat()
            if st.st_size:
                grouped[KINDS[path.suffix]].append(path)
                signature.update(
                    json.dumps(
                        [
                            str(path.relative_to(root)),
                            st.st_dev,
                            st.st_ino,
                            st.st_size,
                            st.st_mtime_ns,
                        ]
                    ).encode()
                )
    if not all(grouped.values()):
        raise ValueError("incomplete file cohort")
    return grouped, signature.hexdigest()


def pressure_counters(read):
    """Read cgroup v2 totals when supported. PSI can be disabled on Linux."""
    result = {}
    for name, pattern, key in [
        ("cpu.stat", r"^usage_usec (\d+)$", "cpu_us"),
        ("io.pressure", r"^full .*\btotal=(\d+)$", "io_stall_us"),
        ("memory.pressure", r"^full .*\btotal=(\d+)$", "memory_stall_us"),
    ]:
        try:
            rows = read(name)
        except (FileNotFoundError, PermissionError):
            continue
        values = [int(m[1]) for s in rows if (m := re.match(pattern, s))]
        if len(values) != 1:
            raise ValueError(f"invalid cgroup counter {name}")
        result[key] = values[0]
    return result


def counters(device):
    def read(name):
        return (Path("/sys/fs/cgroup") / name).read_text().splitlines()

    memory = {k: int(v) for k, v in map(str.split, read("memory.stat"))}
    row = [s.split()[1:] for s in read("io.stat") if s.split()[0] == device]
    if len(row) > 1:
        raise ValueError("ambiguous target device")
    io = dict(v.split("=", 1) for v in row[0]) if row else {}
    return (
        pressure_counters(read)
        | {k: int(io.get(k, 0)) for k in ("rios", "rbytes", "wios", "wbytes")}
        | {
            k: memory[k]
            for k in ("anon", "file", "pgmajfault", "workingset_refault_file")
        }
    )


class PageHistory:
    """Keep at most two residency masks per file class, even for long passes."""

    def __init__(self):
        self.masks = {}

    def observe(self, kind, pages, mask):
        old_pages, prev, seen = self.masks.get(kind, (pages, 0, 0))
        if old_pages != pages or mask < 0 or mask.bit_count() > pages:
            raise ValueError("invalid or changed page set")
        self.masks[kind] = (pages, mask, seen | mask)
        return dict(
            pages=pages,
            resident=mask.bit_count(),
            new=(mask & ~seen).bit_count(),
            returned=(mask & seen & ~prev).bit_count(),
            evicted=(prev & ~mask).bit_count(),
        )


def percentile(times, p):
    return sorted(times)[math.ceil(len(times) * p / 100) - 1]


def validate_memory(samples, count, passes, stride, tracked):
    if not 0 < stride <= count or passes < 1:
        raise ValueError("invalid memory schedule")
    counters = {"workspace", "postings", "directory", "completed"}
    optional = {"charged", "lsm", "maps", "hbc"}
    totals = {"live", "small", "medium", "large", "unclassified"}
    fields = counters | optional | totals | {"origins"}
    if any(not isinstance(s, dict) or set(s) != fields for s in samples):
        raise ValueError("incomplete memory observation")
    expected = [0] + [
        j * count + min(start + stride, count)
        for j in range(passes)
        for start in range(0, count, stride)
    ]
    if [s["completed"] for s in samples] != expected:
        raise ValueError("unexpected memory boundary")
    for s in samples:
        required = counters | (totals if tracked else set())
        if any(
            type(s[k]) is not int or s[k] < 0
            for k in required | optional
            if k in required or s[k] is not None
        ):
            raise ValueError("invalid memory observation")
        if any((samples[0][key] is None) != (s[key] is None) for key in optional):
            raise ValueError("inconsistent cache observations")
        if tracked:
            sizes = [s[k] for k in ("small", "medium", "large")]
            if (
                s["live"] != sum(sizes)
                or not isinstance(s["origins"], list)
                or len(s["origins"]) != 16
                or any(type(x) is not int or x < 0 for x in s["origins"])
                or sum(s["origins"]) + s["unclassified"] != sum(sizes[1:])
            ):
                raise ValueError("inconsistent live allocation ledger")
        elif any(s[k] is not None for k in totals | {"origins"}):
            raise ValueError("unexpected allocation tracking")


def validate_backing(domain, rows, memory, count, passes, tracked):
    """Verify allocator lifetime and teardown without exposing worker output."""
    if domain is None and rows == []:
        return
    if (
        domain not in ("control", "owner", "request", "request_pages", "cache")
        or not isinstance(rows, list)
        or not memory
        or (tracked and domain not in ("owner", "control"))
    ):
        raise ValueError("invalid backing mode")
    total = count * passes
    boundaries = [
        ("opened", 0),
        *(("searched", count * i) for i in range(1, passes + 1)),
        ("db_closed", total),
        ("cache_closed", total),
        ("closed", total),
    ]
    if len(rows) != len(boundaries):
        raise ValueError("incomplete backing observations")
    checkpoints = {s["completed"]: s for s in memory}
    fields = {"domain", "phase", "completed", "anon", "live", "directory", "slab_bytes"}
    for row, (phase, position) in zip(rows, boundaries, strict=True):
        if (
            not isinstance(row, dict)
            or row.keys() != fields
            or row["domain"] != domain
            or row["phase"] != phase
            or row["completed"] != position
            or any(
                type(row[k]) is not int or row[k] < 0
                for k in ("completed", "anon", "slab_bytes", "directory")
            )
            or (domain == "control" and row["slab_bytes"])
            or (tracked and (type(row["live"]) is not int or row["live"] < 0))
            or (not tracked and row["live"] is not None)
        ):
            raise ValueError("invalid backing observation")
        if phase in ("opened", "searched") and (
            position not in checkpoints
            or row["live"] != checkpoints[position]["live"]
            or row["directory"] != checkpoints[position]["directory"]
        ):
            raise ValueError("inconsistent backing observation")
    closed = rows[-1]
    if closed["live"] or closed["directory"] or closed["slab_bytes"]:
        raise ValueError("unreleased storage allocations")
    if domain != "control" and not any(s["slab_bytes"] for s in rows):
        raise ValueError("requested slabs were inactive")


def validate_admission(samples, memory, cache_mib):
    if type(cache_mib) is not int or not 0 <= cache_mib <= 1024:
        raise ValueError("invalid cache budget")
    if not cache_mib and not samples:
        return
    if not cache_mib or not memory or len(memory) != len(samples):
        raise ValueError("incomplete admission counters")
    fields = {
        "completed",
        "high_io",
        "high_memory",
        "first",
        "reuse",
        "scan",
        "hits",
        "misses",
        "transient",
    }
    # Older receipts have only data-block counters. Require table-index
    # samples at every boundary if the worker supplied any.
    if isinstance(samples[0], dict) and "table" in samples[0]:
        fields.add("table")
    for i, (row, observed) in enumerate(zip(samples, memory, strict=True)):
        if (
            not isinstance(row, dict)
            or set(row) != fields
            or observed["lsm"] is None
            or row["completed"] != observed["completed"]
            or any(
                type(v) is not int or v < 0 or (i and v < samples[i - 1][k])
                for k, v in row.items()
                if k != "table"
            )
        ):
            raise ValueError("invalid admission counters")
        if "table" in fields:
            table = row["table"]
            counts = {"hits", "misses", "loads", "evictions"}
            if (
                not isinstance(table, dict)
                or set(table) != counts | {"bytes", "data_bytes"}
                or any(type(v) is not int or v < 0 for v in table.values())
                or table["bytes"] + table["data_bytes"] > observed["lsm"]
                or (i and any(table[k] < samples[i - 1]["table"][k] for k in counts))
            ):
                raise ValueError("invalid SST index counters")


def validate_navigation(policy, cache_mib, admission):
    if policy is None:  # Receipts from before the navigation experiment.
        return
    if (
        not isinstance(policy, dict)
        or set(policy) != {"ceiling", "enabled", "compact"}
        or not cache_mib
        or not admission
        or not all("table" in row for row in admission)
        or type(policy["enabled"]) is not bool
        or type(policy["compact"]) is not bool
        or type(policy["ceiling"]) is not int
        or not 0
        < policy["ceiling"]
        <= (cache_mib + (512 if policy["enabled"] else 0)) * 2**20
        or (policy["compact"] and not policy["enabled"])
    ):
        raise ValueError("invalid SST navigation policy")


LEGACY_STAGES = ("other", "rerank", "payload")
TRAVERSAL_STAGES = (
    *LEGACY_STAGES,
    "filter",
    "mapping",
    "traversal",
    "identity",
    "projection",
)
POSTING_STAGES = (
    *TRAVERSAL_STAGES,
    "centroid_load",
    "scan_admission",
    "ordered_postings",
)
SCAN_STAGES = (*POSTING_STAGES, "primary_scan")
DEVICE_STAGES = (*SCAN_STAGES, "vector_location")


def stage_layout(row):
    stages = row.get("stage_io")
    if stages is None:
        return None
    if isinstance(stages, dict):
        for layout in (
            DEVICE_STAGES,
            SCAN_STAGES,
            POSTING_STAGES,
            TRAVERSAL_STAGES,
            LEGACY_STAGES,
        ):
            if stages.keys() == set(layout):
                return layout
    raise ValueError("incomplete stage counters")


def stage_totals(rows):
    """Require non-overlapping, complete intervals for every traced request."""
    if all(r.get("stage_io") is None for r in rows):
        return None
    keys = ("spans", "reads", "bytes")
    layout = stage_layout(rows[0])
    if layout is None:
        raise ValueError("missing initial stage counters")
    totals = {k: dict.fromkeys(keys, 0) for k in layout}
    for row in rows:
        stages = row.get("stage_io")
        if not isinstance(stages, dict) or stages.keys() != totals.keys():
            raise ValueError("incomplete stage counters")
        for name, counts in stages.items():
            if not isinstance(counts, dict) or counts.keys() != totals[name].keys():
                raise ValueError("invalid stage counters")
            for key in keys:
                value = counts[key]
                if (
                    type(value) is not int
                    or value < 0
                    or (value and not counts["spans"])
                ):
                    raise ValueError("invalid stage measurement")
                totals[name][key] += value
        for key in ("reads", "bytes"):
            if sum(stage[key] for stage in stages.values()) != row["io"][key]:
                raise ValueError("stage and request counters disagree")
    return totals


def check_filter_route(row, requested):
    # The worker waits for an acknowledgement between requests. Reject a
    # mismatched worker or an unindexed predicate before paying for another
    # full scan. Historical receipts can still be read offline.
    if not requested and row.get("stage_io") is None:
        return
    if stage_layout(row) not in (DEVICE_STAGES, SCAN_STAGES):
        raise ValueError("worker lacks primary scan instrumentation")
    if stage_totals([row])["primary_scan"]["spans"]:
        raise ValueError("primary scan during filtered search")


def posting_profile(requests, leaves, stages, windows):
    """Compare generated and retained work over the same number of passes.

    A fixed-tree worker reports ordered calls across both passes. Normalize
    their sum by requests, never by the number of emitted frontiers.
    Device spans are disjoint. Logical reads overlap those spans.
    """
    if (
        type(requests) is not int
        or requests <= 0
        or type(leaves) not in (int, float)
        or not math.isfinite(leaves)
        or leaves <= 0
    ):
        raise ValueError("invalid posting population")
    stages = list(stages)
    windows = list(windows)
    if not stages or len({"vector_location" in p for p in stages}) != 1:
        raise ValueError("inconsistent posting passes")
    # Earlier workers included location and request preparation in rerank.
    # Do not report zero for an interval the worker never instrumented.
    names = ("traversal", "ordered_postings", "rerank", "payload")
    if "vector_location" in stages[0]:
        names += ("vector_location",)
    return dict(
        leaves_per_query=leaves / requests,
        ordered_calls_per_query=sum(w["calls"] for w in windows) / requests,
        ordered_bytes_per_query=sum(w["bytes"] for w in windows) / requests,
        reads_per_query={
            name: sum(p[name]["reads"] for p in stages) / requests for name in names
        },
    )


class PostingActivity:
    """Per-pass logical reads. A single read can cause multiple device operations."""

    def __init__(self):
        self.windows = {}
        self.selected = 0
        self.selected_bytes = 0

    def observe(self, line):
        if "passage_ordered_reads " in line:
            match = re.search(
                r"passage_ordered_reads calls=(\d+) bytes=(\d+) span=(\d+)$", line
            )
            if not match:
                raise ValueError("invalid posting read marker")
            calls, size, span = map(int, match.groups())
            if not span or bool(calls) != bool(size):
                raise ValueError("invalid posting read counters")
            item = self.windows.setdefault(
                str(span), dict(frontiers=0, calls=0, bytes=0)
            )
            item["frontiers"] += 1
            item["calls"] += calls
            item["bytes"] += size
        elif "passage_selected_read " in line:
            match = re.search(r"passage_selected_read bytes=(\d+)$", line)
            if not match or not int(match[1]):
                raise ValueError("invalid selected posting")
            self.selected += 1
            self.selected_bytes += int(match[1])

    def totals(self):
        return dict(
            windows=self.windows,
            selected_calls=self.selected,
            selected_bytes=self.selected_bytes,
        )


def lookup_totals(rows):
    """Thread-accounted acquisition work, distinct from device stage counts."""
    if all(row.get("lookup_stats") is None for row in rows):
        return None
    keys = (
        "lookups",
        "selected_calls",
        "selected_bytes",
        "charged_bytes",
        "major_faults",
    )
    totals = {k: dict.fromkeys(keys, 0) for k in ("singleton", "multi")}
    for row in rows:
        stats = row.get("lookup_stats")
        if not isinstance(stats, dict) or stats.keys() != totals.keys():
            raise ValueError("incomplete lookup counters")
        for kind, counts in stats.items():
            if (
                not isinstance(counts, dict)
                or counts.keys() != totals[kind].keys()
                or any(type(n) is not int or n < 0 for n in counts.values())
                or counts["selected_calls"] > counts["lookups"]
                or bool(counts["selected_calls"]) != bool(counts["selected_bytes"])
                or (not counts["lookups"] and any(counts.values()))
            ):
                raise ValueError("invalid lookup counters")
            for key in keys:
                totals[kind][key] += counts[key]
    return totals


def selected_layout(raw, manifest, count):
    """Select requests and labels from the same verified bytes."""
    spec = json.loads(manifest.read_bytes())
    source = json.loads(raw)
    copies = spec["copies"]
    if (
        spec["plan_sha256"] != hashlib.sha256(raw).hexdigest()
        or not isinstance(source, list)
        or not isinstance(copies, list)
        or len(copies) != len(source)
        or not 0 < count <= len(copies)
        or any(type(n) is not int or n not in (2, 3) for n in copies)
    ):
        raise ValueError("unmatched posting layout")
    indices = [i * len(copies) // count for i in range(count)]
    selected = [copies[i] for i in indices]
    if min(selected.count(n) for n in (2, 3)) < 10:
        raise ValueError("insufficient layout samples")
    return [source[i] for i in indices], selected


def filter_pairs(selected, copies):
    """Keep the first request of each layout per shared vector, in plan order."""
    groups = {}
    for query, label in zip(selected, copies, strict=True):
        vector = query["vector"]
        if len(vector) != 768 or any(
            type(x) not in (float, int) or not math.isfinite(x) for x in vector
        ):
            raise ValueError("invalid paired vector")
        # Match the Zig worker's f32 inputs, including the sign of zero.
        key = struct.pack("<768f", *vector)
        groups.setdefault(key, {}).setdefault(label, query)
    pairs = []
    for group in groups.values():
        if len(group) != 2:
            continue
        a, b = group[2], group[3]
        if a["filter"] == b["filter"] or set(a["eligible"]) == set(b["eligible"]):
            raise ValueError("indistinguishable paired scopes")
        pairs.extend((a, b))
    if len(pairs) < 20:
        raise ValueError("insufficient shared vectors")
    return pairs


def swap_neighbors(values):
    if len(values) % 2:
        raise ValueError("incomplete pair")
    return [values[i ^ 1] for i in range(len(values))]


ORDINAL_TIMERS = ("resolution_ns", "hbc_ns", "leaf_lookup_ns", "rerank_ns")
ORDINAL_COUNTS = ("positions", "hits", "ranges", "windows")
LAYOUT_TARGET_NS = 795_000_000


def layout_totals(rows, copies):
    """Attribute work on the same queries. Stage timers can nest."""
    for r in rows:
        check_filter_route(r, True)
        if stage_layout(r) != DEVICE_STAGES:
            raise ValueError("layout requires vector location instrumentation")
        m = r.get("ordinal")
        if (
            not isinstance(m, dict)
            or type(r.get("leaves")) is not int
            or r["leaves"] <= 0
            or type(r.get("reranked")) is not int
            or r["reranked"] < 0
            or any(
                type(m.get(k)) is not int or m[k] < 0
                for k in ORDINAL_COUNTS + ORDINAL_TIMERS
            )
            or m["hits"] + m["ranges"] > m["positions"]
            or m["windows"] > m["positions"]
        ):
            raise ValueError("invalid ordinal measurements")
    return summarize_groups(
        {
            name: [r for r, c in zip(rows, copies, strict=True) if c == n]
            for name, n in (("pair", 2), ("triple", 3))
        }
    )


def turnover_counts(row, paths, state):
    """Observe .afps pages while the worker is paused between queries."""
    start = time.monotonic_ns()
    pages = state.observe("posting", *file_pages(paths))
    observer_ns = time.monotonic_ns() - start
    buckets = lookup_totals([row])
    if buckets is None or not isinstance(row.get("acquisition"), dict):
        raise ValueError("missing native lookup sampling")
    counts = row["acquisition"]
    if counts.keys() != {
        "rows",
        "cached",
        "elapsed_ns",
        "faulting",
        "faulting_ns",
        "longest_ns",
    }:
        raise ValueError("invalid acquisition schema")
    routing = row.get("routing")
    if (
        not isinstance(routing, dict)
        or routing.keys() != ROUTING_KEYS
        or type(routing["elapsed_ns"]) is not int
    ):
        raise ValueError("invalid routing schema")
    result = {
        **{key: pages[key] for key in ("new", "returned", "evicted")},
        **{"routing_" + k: v for k, v in routing.items()},
        "over_without_routing_ns": int(
            row["elapsed_ns"] - routing["elapsed_ns"] > LAYOUT_TARGET_NS
        ),
        "observer_ns": observer_ns,
        "query_ns": row["elapsed_ns"],
        "hbc_ns": row["ordinal"]["hbc_ns"],
        "lookup_ns": counts["elapsed_ns"],
        **{
            key: counts[key]
            for key in ("rows", "cached", "faulting", "faulting_ns", "longest_ns")
        },
        **{
            key: sum(item[key] for item in buckets.values())
            for key in ("lookups", "charged_bytes", "major_faults")
        },
    }
    validate_turnover(result)
    return result


ROUTING_KEYS = frozenset(
    ("calls", "elapsed_ns", "major_faults", "reads", "bytes", "advised_bytes")
)
TURNOVER_KEYS = frozenset(
    (
        *("routing_" + key for key in ROUTING_KEYS),
        "over_without_routing_ns",
        "new",
        "returned",
        "evicted",
        "observer_ns",
        "query_ns",
        "hbc_ns",
        "lookup_ns",
        "rows",
        "cached",
        "faulting",
        "faulting_ns",
        "longest_ns",
        "lookups",
        "charged_bytes",
        "major_faults",
    )
)


def validate_turnover(counts):
    if (
        not isinstance(counts, dict)
        or counts.keys() != TURNOVER_KEYS
        or any(type(v) is not int or v < 0 for v in counts.values())
        or not counts["query_ns"]
        or (
            not counts["routing_calls"]
            and any(counts["routing_" + key] for key in ROUTING_KEYS)
        )
        or counts["cached"] > counts["lookups"]
        or counts["faulting"] > min(counts["lookups"], counts["major_faults"])
        or (counts["faulting_ns"] and not counts["faulting"])
        or max(counts["faulting_ns"], counts["longest_ns"]) > counts["lookup_ns"]
        or counts["lookup_ns"] + counts["routing_elapsed_ns"] > counts["query_ns"]
    ):
        raise ValueError("invalid posting turnover counters")


def turnover_totals(group):
    # Includes every request or none. Sum request maxima separately so
    # all fields reconcile across the three independent partitions.
    if all("turnover" not in r for r in group):
        return {}
    for row in group:
        validate_turnover(row.get("turnover"))
    return {
        "turnover": {
            k: sum(r["turnover"][k] for r in group) for k in sorted(TURNOVER_KEYS)
        }
    }


def summarize_groups(groups):
    out = {}
    for name, group in groups.items():
        if len(group) < 10:
            raise ValueError("insufficient layout samples")
        out[name] = {
            "requests": len(group),
            "leaves": sum(r["leaves"] for r in group),
            "reranked": sum(r["reranked"] for r in group),
            "p95_ns": percentile([r["elapsed_ns"] for r in group], 95),
            "over_795_ms": sum(r["elapsed_ns"] > LAYOUT_TARGET_NS for r in group),
            # Subtract one measured interval per query. Marginal p95s can
            # belong to different requests and some timers are nested.
            **{
                "over_without_" + k: sum(
                    r["elapsed_ns"] - r["ordinal"][k] > LAYOUT_TARGET_NS for r in group
                )
                for k in ORDINAL_TIMERS
            },
            **{k: sum(r["ordinal"][k] for r in group) for k in ORDINAL_COUNTS},
            **{
                k: percentile([r["ordinal"][k] for r in group], 95)
                for k in ORDINAL_TIMERS
            },
            "stage_io": stage_totals(group),
            **turnover_totals(group),
        }
    return out


def tail_size(n):
    """Round up to include 21 of 408 requests, even when times tie."""
    return (n + 19) // 20


def location_profile(rows, copies):
    """Separate early faults from sustained work without emitting request traces."""
    result = {"layout": layout_totals(rows, copies)}
    cut = len(rows) // 4
    if cut >= 10:
        result["by_position"] = summarize_groups(
            {"first_quarter": rows[:cut], "remainder": rows[cut:]}
        )
    tail = tail_size(len(rows))
    if tail >= 10:
        # A stable sort breaks ties by arrival order. Keep the original
        # order for the other cohorts and the ordered-result check.
        ranked = sorted(rows, key=lambda r: r["elapsed_ns"], reverse=True)
        result["by_latency"] = summarize_groups(
            {"slowest": ranked[:tail], "remainder": ranked[tail:]}
        )
    return result


WARM_TIMERS = (
    "thread_cpu_ns",
    "db_ns",
    "access_ns",
    "prepare_ns",
    "filter_ns",
    "filter_docs_ns",
    "filter_keys_ns",
    "filter_intersect_ns",
    "search_ns",
    "hbc_index_ns",
    "hbc_setup_ns",
    "hbc_root_ns",
    "hbc_expand_ns",
    "hbc_admission_ns",
    "doc_ordinal_ns",
    "doc_key_ns",
    "postprocess_ns",
    "finalize_ns",
    "identity_ns",
    "pin_ns",
    "predicate_ns",
    "capability_ns",
    "bitmap_ns",
    "text_execute_ns",
    "text_project_ns",
)
WARM_COUNTERS = (
    "snapshot_cache",
    "predicate_lookups",
    "predicate_hits",
    "hbc_filter_candidates",
    "hbc_filter_rejected",
    "hbc_scored",
)


def warm_profile(rows):
    """Attribute request CPU and elapsed time. Timings overlap, never sum them."""
    if not any(row.get("warm") is not None for row in rows):
        return {}
    keys = {*WARM_TIMERS, *WARM_COUNTERS}
    for row in rows:
        profile = row.get("warm")
        if (
            not isinstance(profile, dict)
            or profile.keys() != keys
            or any(type(v) is not int or v < 0 for v in profile.values())
            or profile["thread_cpu_ns"] == 0
            or profile["predicate_hits"] > profile["predicate_lookups"]
            or profile["predicate_lookups"] > profile["snapshot_cache"]
        ):
            raise ValueError("invalid warm profile")

    def cohort(group):
        n = len(group)
        return {
            "requests": n,
            "reads": sum(row["io"]["reads"] for row in group),
            "ordinal_hits": sum(row["ordinal"]["hits"] for row in group),
            "ordinal_positions": sum(row["ordinal"]["positions"] for row in group),
            "mean_ms": {
                key.removesuffix("_ns"): sum(row["warm"][key] for row in group)
                / n
                / 1e6
                for key in WARM_TIMERS
            }
            | {
                key.removesuffix("_ns"): sum(row[key] for row in group) / n / 1e6
                for key in ("elapsed_ns", "leaf_ns", "projection_ns")
            }
            | {
                key.removesuffix("_ns"): sum(row["ordinal"][key] for row in group)
                / n
                / 1e6
                for key in ORDINAL_TIMERS
            },
            "mean_counts": {
                key: sum(row["warm"][key] for row in group) / n for key in WARM_COUNTERS
            },
        }

    result = {
        "all": cohort(rows),
        "under_50_ms": sum(r["elapsed_ns"] < 50_000_000 for r in rows),
        "thread_cpu_ms": {
            str(p): percentile([r["warm"]["thread_cpu_ns"] / 1e6 for r in rows], p)
            for p in (50, 95, 99)
        },
    }
    tail = tail_size(len(rows))
    if tail >= 10:
        ordered = sorted(rows, key=lambda row: row["elapsed_ns"], reverse=True)
        result.update(slowest=cohort(ordered[:tail]), remainder=cohort(ordered[tail:]))
    return {"warm": result}


def warm_repeats(durations_ns):
    """Pool individual repeat durations, excluding the first pass."""
    if not durations_ns:
        return {}
    if any(type(ns) is not int or ns <= 0 for ns in durations_ns):
        raise ValueError("invalid repeat duration")
    return {
        "repeat_latency": {
            "requests": len(durations_ns),
            "under_50_ms": sum(ns < 50_000_000 for ns in durations_ns),
            "latency_ms": {
                str(p): percentile(durations_ns, p) / 1e6 for p in (50, 95, 99, 100)
            },
        }
    }


def summarize(rows, copies=None):
    samples = [r["elapsed_ns"] / 1e6 for r in rows]
    if any(not math.isfinite(v) or v <= 0 for v in samples):
        raise ValueError("invalid duration")
    return dict(
        requests=len(rows),
        **warm_profile(rows),
        **turnover_totals(rows),
        **(location_profile(rows, copies) if copies is not None else {}),
        stage_io=stage_totals(rows),
        lookup_stats=lookup_totals(rows),
        ordered_mismatches=sum(r["matched"] is not True for r in rows),
        latency_ms={str(p): percentile(samples, p) for p in [50, 95, 99, 100]},
        mean={
            k: sum(r[k] for r in rows) / len(rows)
            for k in (
                "leaves",
                "reranked",
                "leaf_ns",
                "metadata_ns",
                "artifact_ns",
                "projection_ns",
            )
        },
        io={
            k: sum(r["io"][k] for r in rows)
            for k in ("reads", "bytes", "writes", "written")
        },
    )


def oom_kills():
    events = Path("/sys/fs/cgroup/memory.events")
    if not events.is_file():
        return None
    return int(
        dict(line.split() for line in events.read_text().splitlines())["oom_kill"]
    )


def incomplete_receipt(rc, opened, passes, partial, before, after):
    # Do not emit previous successful passes, partial queries, a stamp or
    # any result digests. A signal alone cannot establish an OOM kill.
    kills = (
        None if before is None or after is None or after < before else after - before
    )
    return dict(
        passed=False,
        exit_code=rc,
        opened=opened,
        complete_passes=passes,
        partial_requests=partial,
        oom_kills=kills,
    )


def ordered_digest(digests, reverse, pair_order=None):
    """Bind results to the original selected plan, even when dispatch is reversed."""
    if pair_order == "three-first":
        digests = swap_neighbors(digests)
    return hashlib.sha256(
        b"".join(reversed(digests) if reverse else digests)
    ).hexdigest()


def measure(args):
    copies = None
    order = args.pair_order
    if args.layout:
        if os.environ.get("ANTFLY_BENCH_RETAINED_STAGE_IO") != "1":
            raise ValueError("layout requires stage instrumentation")
        selected, copies = selected_layout(
            args.plan.read_bytes(), args.layout, args.queries
        )
    if not args.reverse and not order:
        if copies:
            del selected
        return run_probe(args, args.plan, copies)
    if not copies:
        raise ValueError("reordering requires an authenticated layout")
    if order:
        if args.reverse or order not in ("two-first", "three-first"):
            raise ValueError("invalid paired dispatch")
        selected = filter_pairs(selected, copies)
        args = copy.copy(args)
        args.queries = len(selected)
        args.pair_digest = hashlib.sha256(
            json.dumps(selected, allow_nan=False).encode()
        ).hexdigest()
        copies = [2, 3] * (len(selected) // 2)
        if order == "three-first":
            selected, copies = swap_neighbors(selected), swap_neighbors(copies)
    else:
        selected.reverse()
        copies.reverse()
    # Never write a private subset outside the source directory.
    with tempfile.TemporaryDirectory(dir=args.plan.parent) as work:
        plan = Path(work) / "dispatch.json"
        plan.write_text(json.dumps(selected, allow_nan=False))
        del selected
        return run_probe(args, plan, copies)


def paired_environment(binary):
    """Fingerprint the worker, resource limits and experimental overrides locally."""
    with binary.open("rb") as f:
        digest = hashlib.sha256()
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    envelope = {
        k: v
        for k, v in os.environ.items()
        if k.startswith(("ANTFLY_EXPERIMENT_", "ANTFLY_BENCH_"))
    }
    for name in ("memory.max", "memory.swap.max", "cpu.max", "io.max"):
        envelope[name] = (Path("/sys/fs/cgroup") / name).read_text()
    digest.update(json.dumps(envelope, sort_keys=True).encode())
    return digest.hexdigest()


def peer_inventory(root, mount, requested):
    if Path(requested).is_symlink():
        raise ValueError("unexpected peer link")
    peer = Path(requested).resolve(strict=True)
    if (
        not peer.is_relative_to(mount)
        or peer == mount
        or root.is_relative_to(peer)
        or peer.is_relative_to(root)
        or peer.stat().st_dev != root.stat().st_dev
    ):
        raise ValueError("expected a separate peer on the same disposable volume")
    cohort, stamp = files(peer)
    source = peer / "source-vectors"
    current = source / "CURRENT"
    if not current.is_file() or not current.stat().st_size:
        raise ValueError("missing peer vector manifest")
    # The inventory covers immutable data files. Also fence a concurrent
    # publication that just changes the pointer to an existing generation.
    with current.open("rb") as f:
        signature = hashlib.file_digest(f, "sha256")
    signature.update(stamp.encode("ascii"))
    blocks = [p for p in cohort["vector"] if p.is_relative_to(source)]
    if not blocks:
        raise ValueError("no peer vector files")
    return peer, blocks, signature.hexdigest()


def validate_peer(observation):
    fields = {"validated_before_pass", "validated_during_pass", "open_ns", "shards"}
    if (
        not isinstance(observation, dict)
        or set(observation) != fields
        or any(type(v) is not int or v <= 0 for v in observation.values())
        or observation["validated_before_pass"] + observation["validated_during_pass"]
        > observation["shards"]
    ):
        raise ValueError("missing or inconsistent peer validation progress")


def run_probe(args, plan, copies):
    root = args.root.resolve(strict=True)
    turnover = None
    if getattr(args, "posting_turnover", False):
        if copies is None or os.environ.get("ANTFLY_BENCH_LEAF_LOOKUPS") != "1":
            raise ValueError("posting turnover requires lookup counters and layout")
        # Keep the original all-file observer's sampling cadence independent.
        turnover = PageHistory()
    if args.cold or not os.statvfs(root).f_flag & os.ST_RDONLY:
        # Even query_readonly can need write access for storage open. A
        # writable fixture must be a separate, explicitly designated copy.
        mount = Path("/snapshot")
        marker = mount / ".disposable-retained-probe"
        if (
            not args.disposable
            or not mount.is_mount()
            or root == mount
            or not root.is_relative_to(mount)
            or marker.is_symlink()
            or not marker.is_file()
        ):
            raise ValueError("expected an isolated disposable snapshot")
    if not (
        1 <= args.queries <= 4096
        and 1 <= args.passes <= 8
        and 1 <= args.stride <= args.queries
        and 0 < args.idle <= 120
    ):
        raise ValueError("invalid probe dimensions")
    targets, stamp = files(root)
    cache_mib = int(os.environ.get("ANTFLY_BENCH_RETAINED_CACHE_MIB", "0"))
    ledger = os.environ.get("ANTFLY_BENCH_RETAINED_ALLOCATIONS") == "1"
    domain = os.environ.get("ANTFLY_BENCH_RETAINED_DOMAIN")
    peer = None
    peer_open = None
    if peer_root := os.environ.get("ANTFLY_BENCH_RETAINED_PEER_OPEN"):
        if not (args.cold and args.disposable) or args.pair_order:
            raise ValueError("peer recovery requires a cold disposable cohort")
        if args.passes < 2 or cache_mib <= 0 or ledger or domain is not None:
            raise ValueError("peer recovery requires managed cache and a repeat pass")
        peer, blocks, peer_stamp = peer_inventory(root, mount, peer_root)
        for path in (peer / "source-vectors").rglob("*"):
            if path.is_file():
                with path.open("rb") as f:
                    os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        total, mask = file_pages(blocks)
        if mask.bit_count() * 100 > total:
            raise ValueError("peer vector files still resident")
    drop_vectors = os.environ.get("ANTFLY_BENCH_RETAINED_DROP_VECTORS") == "1"
    if drop_vectors and not (args.disposable and args.cold):
        raise ValueError("vector eviction requires a cold disposable copy")
    release_ns = 0
    released_pages = 0
    dev = os.environ["ANTFLY_BENCH_DENSE_IO_DEVICE"]
    if not re.fullmatch(r"[0-9]+:[0-9]+", dev) or args.iops <= 0:
        raise ValueError("invalid device or cap")
    caps = Path("/sys/fs/cgroup/io.max").read_text().splitlines()
    if not any(
        row.split()[0] == dev and f"riops={args.iops}" in row.split() for row in caps
    ):
        raise ValueError("unverified read cap")
    envelope = paired_environment(args.binary) if args.pair_order else None
    # Advisory eviction is local to the stopped disposable fixture only.
    if args.cold:
        for path in root.rglob("*"):
            if path.is_file() and not path.is_symlink():
                with path.open("rb") as f:
                    os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    states = PageHistory()

    def sample(phase, n, pid=None):
        start = time.monotonic()
        io = counters(dev)
        groups = {
            k: states.observe(k, *file_pages(paths)) for k, paths in targets.items()
        }
        if (
            args.cold
            and phase == "start"
            and any(v["resident"] * 100 > v["pages"] for v in groups.values())
        ):
            raise ValueError("cold inventory still resident")
        samples.append(
            dict(
                phase=phase,
                completed=n,
                memory_io=io,
                db_anon=child_anon(pid) if pid else None,
                groups=groups,
                observer_s=time.monotonic() - start,
            )
        )

    samples = []
    memory = []
    admission = []
    navigation = None
    backing = []
    monitor = (
        domain is not None
        or ledger
        or cache_mib > 0
        or os.environ.get("ANTFLY_BENCH_RETAINED_MEMORY") == "1"
    )
    sample("start", 0)
    initial_kills = oom_kills()
    runner = dict(
        os.environ,
        ANTFLY_BENCH_RETAINED_SHARD=str(root),
        ANTFLY_BENCH_RETAINED_PLAN=str(plan),
        ANTFLY_BENCH_RETAINED_QUERIES=str(args.queries),
        ANTFLY_BENCH_RETAINED_PASSES=str(args.passes),
        ANTFLY_BENCH_RETAINED_MEMORY_STRIDE=str(args.stride if monitor else 0),
    )
    runner.pop("ANTFLY_BENCH_RETAINED_PEER_OPEN", None)
    if peer is not None:
        runner["ANTFLY_BENCH_RETAINED_PEER_OPEN"] = str(peer / "source-vectors")
    with subprocess.Popen(
        [args.binary, "--require-no-skips"],
        env=runner,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    ) as process:
        passes = []
        repeat_ns = []
        posting = PostingActivity()
        opened = False
        rows = []
        digests = []

        def resume():
            process.stdin.write("+")
            process.stdin.flush()

        try:
            for line in process.stdout:
                if "passage_ordered_reads " in line or "passage_selected_read " in line:
                    if not opened or len(passes) >= args.passes:
                        raise ValueError("posting reads outside query pass")
                    posting.observe(line)
                elif "retained_navigation " in line:
                    if navigation is not None or opened:
                        raise ValueError("unexpected navigation marker")
                    navigation = json.loads(line.split("retained_navigation ", 1)[1])
                elif "retained_admission " in line:
                    admission.append(
                        json.loads(line.split("retained_admission ", 1)[1])
                    )
                elif "retained_backing " in line:
                    backing.append(json.loads(line.split("retained_backing ", 1)[1]))
                elif "retained_memory " in line:
                    memory.append(json.loads(line.split("retained_memory ", 1)[1]))
                elif "retained_peer " in line:
                    if (
                        peer is None
                        or peer_open is not None
                        or len(passes) != 1
                        or rows
                    ):
                        raise ValueError("unexpected peer marker")
                    peer_open = json.loads(line.split("retained_peer ", 1)[1])
                    validate_peer(peer_open)
                elif "retained_open " in line:
                    if opened:
                        raise ValueError("multiple database opens")
                    opened = True
                    open_ns = int(line.split("retained_open ", 1)[1])
                    sample("open", 0, process.pid)
                    if drop_vectors:
                        before = samples[-1]["groups"]["vector"]["resident"]
                        started = time.monotonic_ns()
                        for path in targets["vector"]:
                            with path.open("rb") as f:
                                os.posix_fadvise(
                                    f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED
                                )
                        release_ns = time.monotonic_ns() - started
                        _, mask = file_pages(targets["vector"])
                        released_pages = before - mask.bit_count()
                        if released_pages <= 0:
                            raise ValueError("no validation pages released")
                    time.sleep(args.idle)
                    sample("idle", 0, process.pid)
                    if turnover is not None:
                        turnover.observe("posting", *file_pages(targets["posting"]))
                    resume()
                elif "retained_query " in line:
                    if not opened or len(passes) >= args.passes:
                        raise ValueError("unexpected query marker")
                    row = json.loads(line.split("retained_query ", 1)[1])
                    check_filter_route(
                        row, os.environ.get("ANTFLY_BENCH_RETAINED_STAGE_IO") == "1"
                    )
                    if (row.get("lookup_stats") is not None) != (
                        os.environ.get("ANTFLY_BENCH_LEAF_LOOKUPS") == "1"
                    ):
                        raise ValueError("unexpected lookup instrumentation")
                    if (row.get("warm") is not None) != (
                        os.environ.get("ANTFLY_BENCH_RETAINED_WARM_PROFILE") == "1"
                    ):
                        raise ValueError("unexpected warm instrumentation")
                    key = row.pop("digest")
                    if isinstance(key, list):
                        key = bytes(key).decode("ascii")
                    if not re.fullmatch("[a-f0-9]{64}", key):
                        raise ValueError("invalid result digest")
                    digests.append(bytes.fromhex(key))
                    if turnover is not None:
                        row["turnover"] = turnover_counts(
                            row, targets["posting"], turnover
                        )
                    rows.append(row)
                    if len(rows) % args.stride == 0 or len(rows) == args.queries:
                        sample("pass" + str(len(passes) + 1), len(rows), process.pid)
                    if len(rows) == args.queries:
                        if passes:
                            repeat_ns.extend(r["elapsed_ns"] for r in rows)
                        passes.append(
                            summarize(rows, copies)
                            | {
                                "digest": ordered_digest(
                                    digests, args.reverse, args.pair_order
                                ),
                                "posting_requests": posting.totals(),
                            }
                        )
                        posting = PostingActivity()
                        rows = []
                        digests = []
                    resume()
                elif match := re.search(r"FAIL \((?:error\.)?([A-Za-z]{3,64})\)", line):
                    print("probe error", match[1], file=sys.stderr)
            rc = process.wait()
        finally:
            if process.poll() is None:
                process.kill()
    if not opened or rows or len(passes) != args.passes:
        failed = incomplete_receipt(
            rc, opened, len(passes), len(rows), initial_kills, oom_kills()
        )
        print(json.dumps(failed, allow_nan=False))
        return 1
    if files(root)[1] != stamp:
        raise ValueError("changed snapshot")
    if peer is not None and (
        peer_open is None or peer_inventory(root, mount, peer)[2] != peer_stamp
    ):
        raise ValueError("missing peer or changed recovery cohort")
    if monitor or memory:
        validate_memory(memory, args.queries, args.passes, args.stride, ledger)
    validate_backing(domain, backing, memory, args.queries, args.passes, ledger)
    validate_admission(admission, memory, cache_mib)
    validate_navigation(navigation, cache_mib, admission)
    requested = os.environ.get("ANTFLY_EXPERIMENT_SST_NAVIGATION") == "1"
    compact = os.environ.get("ANTFLY_EXPERIMENT_SST_COMPACT_PREFIXES") == "1"
    if (
        (requested or compact or cache_mib)
        and navigation is None
        or navigation is not None
        and (navigation["enabled"] != requested or navigation["compact"] != compact)
    ):
        raise ValueError("SST navigation settings did not take effect")
    result = dict(
        # Keep the assignment hash in the private receipt only. Equal
        # cohort sizes alone cannot detect a different label order.
        reversed_plan=args.reverse,
        pair_order=args.pair_order,
        pair_digest=getattr(args, "pair_digest", None),
        pair_environment=envelope,
        cold=args.cold,
        iops=args.iops,
        layout_digest=hashlib.sha256(bytes(copies)).hexdigest() if copies else None,
        navigation=navigation,
        release_ns=release_ns,
        released_pages=released_pages,
        memory=memory,
        backing=backing,
        domain=domain,
        admission=admission,
        cache_mib=cache_mib,
        stamp=stamp,
        samples=samples,
        passes=passes,
        open_ns=open_ns,
        **warm_repeats(repeat_ns),
        exit_code=rc,
        idle_s=args.idle,
        page_size=os.sysconf("SC_PAGESIZE"),
        stride=args.stride,
    )
    if peer is not None:
        result.update(peer_stamp=peer_stamp, peer_open=peer_open)
    passed = rc == 0 and all(
        x["ordered_mismatches"] == 0 and x["digest"] == passes[0]["digest"]
        for x in passes
    )
    print(json.dumps(result | {"passed": passed}, allow_nan=False))
    return 0 if passed else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "root", "plan"):
        ap.add_argument("--" + name, type=Path, required=True)
    ap.add_argument("--queries", type=int, default=408)
    dispatch = ap.add_mutually_exclusive_group()
    dispatch.add_argument(
        "--reverse", action="store_true", help="Reverse the sampled request order"
    )
    dispatch.add_argument(
        "--pair-order",
        choices=("two-first", "three-first"),
        help="Compare one request per copy count for every shared vector",
    )
    ap.add_argument(
        "--layout", type=Path, help="Private plan-bound copy multiplicities"
    )
    ap.add_argument(
        "--posting-turnover",
        action="store_true",
        help="Sample posting residency after every request with --layout and leaf lookups",
    )
    ap.add_argument("--passes", type=int, default=2)
    ap.add_argument("--stride", type=int, default=8)
    ap.add_argument("--idle", type=int, default=15)
    ap.add_argument("--iops", type=int, default=6000)
    ap.add_argument("--cold", action="store_true")
    ap.add_argument("--disposable", action="store_true")
    sys.exit(measure(ap.parse_args()))
