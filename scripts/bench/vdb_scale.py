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

"""VectorDBBench OpenAI 5M lifecycle extension. See vdb_scale.md."""

import argparse
import base64
import hashlib
import itertools
import json
import math
import re
import select
import shutil
import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from pathlib import Path

from passage_lifecycle import _wait_until
from passage_write_stall import summary

N = 5_000_000
REPLAY_ROWS = (1_016_384, 1_032_768)
REPLAY_QUERIES = 32
REPLAY_DRAIN_S = 600
D = 1536
FLAGS = (
    "HOT_ROW_CHUNKS",
    "SCAN_ROTATION",
    "SCAN_WINDOWS",
    "STORAGE_IO",
    "SOURCE_BASE_FILTER",
    "EXACT_CACHE",
)
ROW_STORAGE = ("POSTING_ROW_DELTAS", "TRIM_ROW_DELTA")
INCREMENTAL = (
    *ROW_STORAGE,
    "BATCH_ROW_REPACK",
    "DEFER_AGE_REPACK",
    "DENSE_CHECKPOINT_YIELD",
    "CHECKPOINT_DURING_CAPTURE",
    "SMALL_POSTING_WRITEBACK",
)
TABLES = ("serve", "replacement")
clock = time.monotonic


def observe(rec, origin, name, operation, timer=clock):
    """Bracket a synchronous driver request, including failed witness probes."""
    begin = timer() - origin
    try:
        return operation()
    finally:
        rec.setdefault("observation_s", {})[name] = [begin, timer() - origin]


class WitnessLane:
    """One outstanding diagnostic, no queue. Keep the write loop independent."""

    def __init__(self):
        self.pool = ThreadPoolExecutor(max_workers=1)
        self.pending = None
        self.completed = {}
        self.busy = 0

    def collect(self):
        if self.pending is not None:
            elapsed, result = self.pending
            self.pending = None
            self.completed[elapsed] = result.result()

    def offer(self, rec, operation, *args):
        if self.pending is not None and not self.pending[1].done():
            self.busy += 1
            rec["witness_busy"] = True
            return
        self.collect()
        # Never pass the record being written to the worker. Its own clock
        # may cross multiple progress samples and the last acknowledgement.
        self.pending = rec["elapsed"], self.pool.submit(operation, *args)
        rec["witness_scheduled"] = True

    def finish(self, path):
        self.pool.shutdown(wait=True)
        self.collect()
        if not self.completed:
            return
        # Preserve live progress on crashes. Join by dispatch sample only
        # after the measurement, outside the scheduled read and write loops.
        tmp = path.with_suffix(".joined")
        with path.open() as src, tmp.open("x") as dst:
            for line in src:
                rec = json.loads(line)
                if rec.get("witness_scheduled"):
                    result = self.completed.pop(rec["elapsed"])
                    rec["probe"] = result["probe"]
                    rec["witness_s"] = result["observation_s"]
                print(json.dumps(rec), file=dst)
        if self.completed:
            raise ValueError("missing witness dispatch sample")
        tmp.replace(path)


def failure_observation(sample, origin, timer=clock):
    # Never query a blocked index or obscure the original transport failure.
    observation = {}
    try:
        observation["system"] = observe(
            observation, origin, "system", lambda: sample(timeout=3), timer
        )
    except (subprocess.SubprocessError, OSError, ValueError, IndexError) as exc:
        observation["error"] = type(exc).__name__
    return observation


def training(root, count, *, offset=0):
    import numpy as np
    import pyarrow.parquet as pq

    if offset % 500_000 or not 0 <= offset < count <= N:
        raise ValueError("expected a whole-shard snapshot prefix")
    remaining = count - offset
    for part in range(offset // 500_000, 10):
        if not remaining:
            return
        path = root / f"shuffle_train-{part:02}-of-10.parquet"
        source = pq.ParquetFile(path)
        if source.metadata.num_rows != 500000:
            raise ValueError("unexpected part length")
        for chunk in source.iter_batches(batch_size=256, columns=["id", "emb"]):
            if not remaining:
                return
            for key, vector in zip(chunk.column(0), chunk.column(1), strict=True):
                if not remaining:
                    return
                arr = np.asarray(vector.values.to_numpy(), dtype="<f4")
                if arr.shape != (D,) or not np.isfinite(arr).all():
                    raise ValueError("bad embedding")
                yield int(key.as_py()), base64.b64encode(arr.tobytes()).decode()
                remaining -= 1
    if remaining:
        raise ValueError("incomplete training dataset")


def row(key, packed):
    # Stable synthetic terms with both narrow and broad document frequencies.
    return {
        "id": key,
        "metadata": key,
        "cohort": f"scope{key % 16}",
        "body": f"Inventory report for region{key % 97} department{key % 257} in fiscal year {2000 + key % 25}. Quarterly operating cost review for item{key}.",
        "_embeddings": {"vec": packed},
    }


def final_replacement_check(key, packed, rows, origin, lexical, search, timer=clock):
    """Capture the existing post-drain validation separately from in-flight probes."""
    start = timer() - origin
    if not lexical("replacement", key):
        raise ValueError("replacement lexical witness")
    hits = search("replacement", packed)
    if key not in hits:
        raise ValueError("replacement dense witness")
    return {
        "row": rows,
        "term": True,
        "rank": hits.index(key) + 1,
        "limit": len(hits),
        "begin_s": start,
        "end_s": timer() - origin,
    }


def recovered_documents(
    client, expected, count, *, vectors=None, limit=2048, progress=None
):
    """Audit complete primary contents after all timed reads, one bounded page at a time."""
    if count <= 0 or expected.count(1) != count or limit < 1:
        raise ValueError("invalid recovery bitmap")
    fields = ["id", "body", "metadata", "cohort"]
    if vectors is not None:
        import numpy as np

        fields.append("_embeddings")
        limit = min(limit, 128)
    advance = validation_reporter(
        "vector_audit" if vectors is not None else "document_audit",
        count,
        progress,
        clock,
    )
    remaining = bytearray(expected)
    cursor = ""
    checked = pages = 0
    while True:
        request = {"fields": fields, "limit": limit, "inclusive_from": False}
        if cursor:
            request["from"] = cursor
        response = client.post("replacement/documents", json=request)
        response.raise_for_status()
        pages += 1
        rows = 0
        for line in response.iter_lines():
            if not line.strip():
                continue
            doc = json.loads(line)
            key = doc.get("id")
            rows += 1
            if (
                rows > limit
                or type(key) is not int
                or not 0 <= key < len(expected)
                or remaining[key] != 1
                or doc.get("_id") != f"key:{key}"
                or doc["_id"] <= cursor
            ):
                raise ValueError("unexpected recovered key or scan order")
            canonical = row(key, None)
            if type(doc.get("metadata")) is not int or any(
                doc.get(f) != canonical[f] for f in ("metadata", "cohort", "body")
            ):
                raise ValueError("recovered document mismatch")
            if vectors is not None:
                arr = np.asarray(doc["_embeddings"]["vec"], dtype="<f4")
                if (
                    arr.shape != (D,)
                    or hashlib.sha256(arr.tobytes()).digest()
                    != vectors[32 * key : 32 * (key + 1)]
                ):
                    raise ValueError("recovered vector mismatch")
            cursor = doc["_id"]
            remaining[key] = 0
            checked += 1
        # Require an empty terminal page even when the last page is short.
        if not rows:
            break
        if checked < count:
            advance(checked)
    if checked != count or any(remaining):
        raise ValueError("missing recovered documents")
    advance(checked)
    return {
        "documents": checked,
        "vectors": checked if vectors is not None else 0,
        "pages": pages,
        "ids_sha256": hashlib.sha256(expected).hexdigest(),
    }


def vector_hashes(dataset, count, expected):
    # Build after timing. A full 5M digest table needs 160 MB on the host.
    hashes = bytearray(32 * len(expected))
    left = bytearray(expected)
    for key, packed in training(dataset, count):
        if not 0 <= key < len(expected) or not left[key]:
            raise ValueError("vector audit input mismatch")
        left[key] = 0
        hashes[32 * key : 32 * (key + 1)] = hashlib.sha256(
            base64.b64decode(packed, validate=True)
        ).digest()
    if any(left):
        raise ValueError("incomplete vector audit input")
    return hashes


def queries(root):
    import pyarrow.parquet as pq

    def read(file, column):
        table = pq.read_table(root / file, columns=["id", column])
        data = dict(zip(table[0].to_pylist(), table[1].to_pylist(), strict=True))
        if len(data) != table.num_rows or len(data) != 1000:
            raise ValueError("query IDs")
        return data

    q = read("test.parquet", "emb")
    truth = read("neighbors.parquet", "neighbors_id")
    if q.keys() != truth.keys():
        raise ValueError("unmatched queries")
    return [(q[i], truth[i]) for i in sorted(q)]


def run_cmd(*cmd, timeout=180):
    return subprocess.check_output(["docker", *cmd], text=True, timeout=timeout).strip()


READ_IOPS = (300, 3000, 6000)


def valid_read_iops(rate):
    return type(rate) is int and rate in READ_IOPS


def read_cap_args(device, rate=300):
    if not valid_read_iops(rate) or (device is None and rate != 300):
        raise ValueError("invalid read IOPS tier or missing data device")
    if device is None:
        return []
    if not re.fullmatch(r"/dev/[A-Za-z0-9][A-Za-z0-9_.-]*", device):
        raise ValueError("expected a guest block device such as /dev/vdb")
    return ["--device-read-iops", f"{device}:{rate}"]


MATCHED_LIMITS = {"cpus": 4, "memory_bytes": 8 << 30, "swap_bytes": 0}


def read_cap(name, device, rate=300):
    read_cap_args(device, rate)
    # Docker charges I/O to the whole disk even when /data is on a
    # partition. Inspect the actual mount rather than trusting a flag.
    raw = run_cmd(
        "exec",
        name,
        "sh",
        "-ec",
        """
        mount=$(awk '$5 == "/data" {print $3}' /proc/self/mountinfo)
        disk="/sys/dev/block/$mount"
        if test -f "$disk/partition"; then disk="$disk/.."; fi
        cat "$disk/dev"
        sed -n 's/^DEVNAME=//p' "$disk/uevent"
        cd /sys/fs/cgroup
        cat cpu.max memory.max memory.swap.max io.max
    """,
    )
    lines = raw.splitlines()
    if (
        len(lines) < 6
        or not re.fullmatch(r"[0-9]+:[0-9]+", lines[0])
        or "/dev/" + lines[1] != device
    ):
        raise ValueError("missing read limit or wrong data disk")
    quota, period = map(int, lines[2].split())
    if (
        period <= 0
        or quota != MATCHED_LIMITS["cpus"] * period
        or int(lines[3]) != MATCHED_LIMITS["memory_bytes"]
        or int(lines[4]) != MATCHED_LIMITS["swap_bytes"]
    ):
        raise ValueError("unexpected CPU, memory or swap limit")
    limits = [line.split()[1:] for line in lines[5:] if line.split()[:1] == lines[:1]]
    if len(limits) != 1 or [
        item for item in limits[0] if item.startswith("riops=")
    ] != [f"riops={rate}"]:
        raise ValueError(f"missing {rate} read IOPS limit on data disk")
    return {"device": lines[0], "path": device, "riops": rate, **MATCHED_LIMITS}


class ReadinessDeadline(TimeoutError):
    """The readiness polling budget expired."""


def wait_for_drain(receipt, check, seconds=7200):
    receipt["drain_budget_s"] = seconds
    receipt["drain_outcome"] = "interrupted"
    try:
        wait(check, seconds)
    except ReadinessDeadline:
        receipt["drain_outcome"] = "deadline"
        raise
    receipt["drain_outcome"] = "ready"


def wait(check, seconds, *, observations=None):
    import httpx

    start = clock()
    while True:
        began = clock()
        try:
            outcome = "ready" if check() else "pending"
        except httpx.HTTPStatusError as e:
            if e.response.status_code not in (404, 503):
                raise
            outcome = str(e.response.status_code)
        except httpx.TransportError:
            outcome = "transport"
        end = clock()
        if observations is not None:
            group = observations.setdefault(
                outcome, {"count": 0, "seconds": 0, "max_s": 0}
            )
            group["count"] += 1
            group["seconds"] += end - began
            group["max_s"] = max(group["max_s"], end - began)
        if outcome == "ready":
            return end - start
        if end - start >= seconds:
            raise ReadinessDeadline("readiness deadline")
        time.sleep(0.1)


def wait_for_seed(receipt, ready, sample, timer=clock, *, load_started=None):
    """Keep recording backlog after the final seed write until both indexes serve."""
    start = timer()
    last = None

    def check():
        nonlocal last
        done = ready()
        now = timer()
        if done or last is None or now - last >= 30:
            sample()
            last = now
        if done:
            receipt["seed_drain_s"] = now - start
            if load_started is not None:
                receipt["seed_load_to_ready_s"] = now - load_started
        return done

    wait_for_drain(receipt, check)


def dense_ready(s, count):
    return (
        s.get("total_indexed") == count
        and s.get("query_visible_doc_count") == count
        and s.get("publication", {}).get("complete")
        and s.get("backfill_state") == "ready"
        and not s.get("repair_degraded")
        and "dense_replay_target_sequence" in s
        and s.get("dense_replay_applied_sequence", -1)
        >= s["dense_replay_target_sequence"]
        and not any(
            s.get(k)
            for k in (
                "dense_vector_projection_pending",
                "backfill_active",
                "dense_publish_pending",
                "repair",
            )
        )
    )


def ahead_of_checkpoint(probe):
    # A new single-writer insert must follow the target observed before
    # its batch. A checkpoint sampled AFTER the read provides an upper
    # bound on what consolidation could have supplied to that read.
    prior = probe.get("target_before_insert")
    after = probe.get("consolidated_after_read")
    return (
        probe.get("rank") == 1
        and type(prior) is int
        and type(after) is int
        and 0 <= after <= prior
    )


def backlog(rec):
    return {
        kind: rec["rows"] - rec[kind]["total_indexed"]
        for kind in ("dense", "text")
        if rec.get(kind, {}).get("total_indexed") is not None and "rows" in rec
    }


def posting_layout(frontier):
    layout = frontier.get("layout")
    if layout is None:
        return None
    keys = ("segments", "overlay_depth", "debt_leaves", "debt_chunks", "debt_runs")
    if not isinstance(layout, dict) or not all(
        type(layout.get(k)) is int and layout[k] >= 0 for k in keys
    ):
        raise ValueError("invalid posting layout")
    leaves = layout["debt_leaves"]
    # An all-deleted manifest can retain debt without a live run.
    if (
        not layout["segments"]
        or layout["debt_chunks"] > layout["debt_runs"]
        or (not leaves and layout["debt_runs"])
    ):
        raise ValueError("inconsistent posting layout")
    if "checkpoint_generation" in layout or "scan_verified" in layout:
        generation = layout.get("checkpoint_generation")
        if (
            type(generation) is not int
            or not 0 < generation < 2**64
            or type(layout.get("scan_verified")) is not bool
        ):
            raise ValueError("invalid posting generation proof")
        keys += ("checkpoint_generation", "scan_verified")
    return {k: layout[k] for k in keys}


def progress_summary(path):
    count = 0
    probes = 0
    ahead = set()
    max_lag = {}
    last_insert_lag = {}
    serving_lag = None
    unknown = 0
    last = None
    steps = 0
    advanced_under_debt = 0
    layout_samples = 0
    peak_layout = {}
    for line in path.read_text().splitlines():
        rec = json.loads(line)
        if rec["table"] != "replacement":
            continue
        count += 1
        lag = backlog(rec)
        if rec.get("phase") != "drain":
            last_insert_lag = lag
        for kind, pending in lag.items():
            if pending < 0:
                raise ValueError("indexed rows exceeded acknowledged inserts")
            max_lag[kind] = max(max_lag.get(kind, 0), pending)
        probe = rec.get("probe", {})
        if ahead_of_checkpoint(probe):
            ahead.add(probe["row"])
        if probe.get("rank") == 1 and probe.get("term") is True:
            probes += 1
        s = rec["dense"]
        frontier = s.get("dense_posting_frontier")
        if not frontier:
            unknown += 1
            continue
        layout = posting_layout(frontier)
        if layout is not None:
            layout_samples += 1
            for field, value in layout.items():
                # Generation IDs and proofs are observations, never peak gauges.
                if field in ("checkpoint_generation", "scan_verified"):
                    continue
                peak_layout[field] = max(peak_layout.get(field, 0), value)
        d, a, q, c = (
            frontier[k] for k in ("durable", "applied", "searchable", "consolidated")
        )
        if not 0 <= a <= d or any(v is not None and not 0 <= v <= a for v in (c, q)):
            raise ValueError("invalid frontier")
        if q is None:
            unknown += 1
            continue
        serving_lag = max(serving_lag or 0, d - q)
        if last is not None and q > last:
            steps += 1
            if c is not None and q > c:
                advanced_under_debt += 1
        last = q
    return {
        "samples": count,
        "matched_probes": probes,
        "distinct_rank_one_ahead_of_checkpoint": len(ahead),
        "peak_backlog_rows": max_lag,
        "last_insert_backlog_rows": last_insert_lag,
        "unknown_searchable": unknown,
        "searchable_advances": steps,
        "advances_ahead_of_consolidation": advanced_under_debt,
        "max_durable_searchable_gap": serving_lag,
        # Keep historical receipt digests stable when the server has no layout.
        **(
            {"layout_samples": layout_samples, "peak_layout": peak_layout}
            if layout_samples
            else {}
        ),
    }


def checkpoint_key(record):
    # Retain the old triple for historical receipts. Never join a tagged
    # worker with an untagged event or a different retry of the same prefix.
    key = tuple(record.get(k) for k in ("generation", "sequence", "kind"))
    if None in key:
        return None
    if "attempt" in record and not re.fullmatch(
        r"[0-9]+_[1-9][0-9]*", record["attempt"]
    ):
        return None
    return (*key, record.get("attempt"))


def checkpoint_summary(path):
    waits = []
    installs = []
    written = 0
    stages = {
        "dense checkpoint worker ": ("build_wall", "build_pause", "readers_stage"),
        "dense checkpoint delta scan ": ("rebuild",),
        "dense checkpoint completion blockers ": ("source_capture_overlap",),
        "dense checkpoint install ": ("rebase", "durable"),
    }
    timings = {key: [] for keys in stages.values() for key in keys}
    kinds = {}
    # Older logs identify a build only by (generation, sequence, kind).
    # Two tables can reuse the same values. Exclude ambiguous pairs.
    starts = {}
    outputs = {}
    build_marker = "dense posting checkpoint build started "
    handoff_marker = "dense checkpoint handoff "
    with path.open(errors="replace") as lines:
        for line in lines:
            if build_marker in line or handoff_marker in line:
                record = dict(re.findall(r"(\w+)=(\w+)", line))
                key = checkpoint_key(record)
                if key is not None:
                    if build_marker in line:
                        starts.setdefault(key, []).append(
                            int(record["wal_prefix_bytes"])
                        )
                    else:
                        outputs.setdefault(key, []).append(int(record["written_bytes"]))
            if "dense checkpoint " not in line:
                continue
            if handoff_marker not in line:
                for marker, keys in stages.items():
                    if marker in line:
                        for key in keys:
                            match = re.search(rf"\b{key}_ns=(\d+)", line)
                            if match:
                                timings[key].append(int(match[1]) / 1e6)
                        break
                continue
            kind = re.search(r"\bkind=(\w+)\b", line)
            bucket = kinds.setdefault(
                kind[1] if kind else "unknown", {"count": 0, "written_bytes": 0}
            )
            fields = dict(re.findall(r"(\w+)=(\d+)", line))
            waits.append(int(fields["completed_wait_ns"]) / 1e6)
            installs.append(int(fields["install_ns"]) / 1e6)
            written += int(fields["written_bytes"])
            bucket["count"] += 1
            bucket["written_bytes"] += int(fields["written_bytes"])
    pairs = [
        (starts[key][0], values[0])
        for key, values in outputs.items()
        if len(values) == 1 and len(starts.get(key, ())) == 1 and starts[key][0] > 0
    ]
    wal = sum(x for x, _ in pairs)
    published = sum(y for _, y in pairs)
    return {
        "wal_comparison": {
            "pairs": len(pairs),
            "excluded_handoffs": len(waits) - len(pairs),
            "prefix_bytes": wal,
            "written_bytes": published,
            "segment_per_wal_byte": published / wal if wal else None,
        },
        "count": len(waits),
        "by_kind": kinds,
        "stages_ms": {
            k: dict(samples=len(v), **summary(v)) for k, v in timings.items() if v
        },
        "publication_wait_ms": summary(waits),
        "install_ms": summary(installs),
        "written_bytes": written,
    }


def serving_counts(samples, duration=0):
    """Validate the finished slots, including out-of-order completions."""
    if len(samples) * 0.5 < duration:
        raise ValueError("serving stopped before the final scheduled arrival")
    seen = set()
    counts = {"arrivals": len(samples), "skips": 0, "errors": 0}
    for sample in samples:
        slot = sample["i"]
        if type(slot) is not int or not 0 <= slot < len(samples) or slot in seen:
            raise ValueError("incomplete or repeated serving schedule")
        seen.add(slot)
        if sum(key in sample for key in ("ms", "error", "skip")) != 1:
            raise ValueError("ambiguous serving outcome")
        counts["skips"] += int("skip" in sample)
        counts["errors"] += int("error" in sample)
    return counts


def pressure_totals(raw):
    # Kernel averages straddle worker boundaries. Use cumulative microseconds
    # so the comparator can difference the same intervals as device counters.
    totals = {}
    for line in raw.splitlines():
        if not line.strip():
            continue
        kind, *parts = line.split()
        if kind not in ("some", "full"):
            continue
        values = [part[6:] for part in parts if part.startswith("total=")]
        if len(values) != 1 or not values[0].isdigit() or kind in totals:
            raise ValueError("invalid I/O pressure sample")
        totals[kind] = int(values[0])
    return totals


def device_counters(lines):
    # Keep devices separate. Summing a logical volume and its underlying
    # disks can double-count the same operations.
    devices = {}
    for line in lines:
        if not line.strip():
            continue
        key, *fields = line.split()
        counters = dict(pair.split("=", 1) for pair in fields if "=" in pair)
        if all(k in counters for k in ("rbytes", "wbytes", "rios", "wios")):
            devices[key] = {
                k: int(counters[k]) for k in ("rbytes", "wbytes", "rios", "wios")
            }
    return devices


def device_difference(first, last):
    result = {}
    for device, end in last.get("devices", {}).items():
        start = first.get("devices", {}).get(device)
        if start is None:
            continue
        delta = {k: end[k] - start[k] for k in end}
        if min(delta.values()) < 0:
            raise ValueError("device counters reset during ingestion")
        result[device] = delta
    return result


def write_window(intervals, start, stop=None):
    """Summarize only acknowledgements since the prior load observation."""
    if stop is None:
        stop = len(intervals)
    if not 0 <= start < stop <= len(intervals):
        raise ValueError("empty or invalid write window")
    batches = intervals[start:stop]
    duration, index = max((stop - begin, i) for i, (begin, stop) in enumerate(batches))
    return {
        "first_batch": start,
        "batches": len(batches),
        "request_s": math.fsum(end - begin for begin, end in batches),
        "slowest_begin_s": batches[index][0],
        "slowest_ms": duration * 1000,
        "last_ack_s": batches[-1][1],
    }


def sample_load(last_finished, final, now, observe, *args):
    # A cold diagnostic can exceed the whole interval. Charge its wall
    # time to ingestion, but never let it consume the following interval.
    if not final and now() - last_finished < 30:
        return last_finished
    observe(*args)
    return now()


def serving_slots(start, stop, tick, cutoff, slots=None, wait_until=_wait_until):
    """Stop adding arrivals at the cutoff. Dispatch every already-due slot."""
    i = 0
    while slots is None or i < slots:
        due = start + i * 0.5
        stopped = wait_until(stop, due, tick)
        # A timer can wake just after the writer finishes. Apply the
        # usual lag and pending limits to every in-window arrival.
        if (stopped or stop.is_set()) and (slots is not None or due >= cutoff()):
            return
        yield i, due
        i += 1


def skip_reason(lag_s, pending):
    if lag_s >= 0.5:
        return "scheduler_late"
    if pending >= 8:
        return "client_limit"
    return None


def serving_phases(samples, ingestion_s):
    # Assign by scheduled dispatch, even when a slow request finishes later.
    phases = {}
    for name, during in (("ingestion", True), ("drain", False)):
        group = [s for s in samples if (s["i"] * 0.5 < ingestion_s) == during]
        phases[name] = {
            "arrivals": len(group),
            "skip_reasons": dict(
                Counter(s.get("reason", "unknown") for s in group if "skip" in s)
            ),
            "dispatch_ms": summary(
                [s["dispatch_ms"] for s in group if "dispatch_ms" in s]
            ),
            "request_ms": summary(
                [s["request_ms"] for s in group if "request_ms" in s]
            ),
            "skips": sum("skip" in s for s in group),
            "errors": sum("error" in s for s in group),
            "ms": summary([s["ms"] for s in group if "ms" in s]),
        }
    return phases


# Persist aggregate numeric counters only. Raw dense profiles may include
# candidate identities and other unneeded diagnostics.
BASE_SCAN_FIELDS = (
    "hbc_scan_bandwidth_queue_ns",
    "hbc_timed_scan_yields",
    "hbc_admission_reservations",
    "hbc_leaf_score_ns",
    "hbc_native_leaf_lookup_ns",
    "hbc_rerank_ns",
    "hbc_rerank_admission_wait_ns",
    "hbc_admission_peak_reserved_bytes",
)
TIMED_SCAN_FIELDS = BASE_SCAN_FIELDS + (
    "total_ns",
    "hbc_index_search_ns",
    "hbc_setup_ns",
    "hbc_admission_wait_ns",
    "hbc_scan_admission_wait_ns",
    "hbc_leaf_scan_bytes",
    "hbc_admission_selected_scan_bytes",
    "hbc_admission_fallback_leaves",
    "hbc_rerank_vector_load_ns",
    "hbc_rerank_metadata_lookup_ns",
    "hbc_rerank_artifact_read_ns",
)


RESIDENCY_FIELDS = ("hbc_native_leaf_scan_hits", "hbc_native_directory_reuses")
SCAN_FIELDS = TIMED_SCAN_FIELDS + RESIDENCY_FIELDS
# Retain the positive arms for historical receipts and older binaries.
REFILL_ARMS = {
    "refill": "shipping",
    "timed_refill": "timed_rotation",
    "no_refill": "shipping",
    "timed_no_refill": "timed_rotation",
}
SCAN_ARMS = ("shipping", "rotation", "timed_rotation")
PROTECTED_ARMS = {"protected": "shipping", "timed_protected": "timed_rotation"}


EXACT_ARMS = ("exact_control", "exact_cached")
EXACT_FIELDS = SCAN_FIELDS + (
    "hbc_rerank_vector_block_hits",
    "hbc_rerank_read_mapped_requests",
    "hbc_rerank_read_mapped_bytes",
)


def scan_profile(response, *, exact=False):
    profile = response.get("profile")
    dense = profile.get("dense_search") if isinstance(profile, dict) else None
    fields = (
        SCAN_FIELDS
        if isinstance(dense, dict) and "hbc_native_directory_reuses" in dense
        else TIMED_SCAN_FIELDS
    )
    if exact:
        fields = EXACT_FIELDS
    if not isinstance(dense, dict) or any(
        type(dense.get(k)) is not int or dense[k] < 0 for k in fields
    ):
        raise ValueError("missing or invalid scan profile")
    if (
        fields in (SCAN_FIELDS, EXACT_FIELDS)
        and dense["hbc_native_directory_reuses"] > dense["hbc_native_leaf_scan_hits"]
    ):
        raise ValueError("invalid scan residency")
    return {k: dense[k] for k in fields}


POLICY_FLAGS = {
    "rotation": ("SCAN_ROTATION",),
    "storage_io": ("STORAGE_IO",),
    "append_snapshot": ("APPEND_SNAPSHOT",),
    "query_scope": ("STORAGE_IO", "REPLAY_QUERY_SCOPE"),
    "timed_rotation": ("SCAN_ROTATION", "TIMED_SCAN_ROTATION"),
    "apply": ("DENSE_APPLY_BUDGET",),
    "slices": ("DENSE_REPLAY_SLICES",),
    "record_replay": ("DENSE_RECORD_BOUNDARIES",),
    "record_plan": ("DENSE_RECORD_BOUNDARIES", "CHECKPOINT_PAGE_PLAN"),
    "record_prefix": ("DENSE_RECORD_BOUNDARIES", "CAPTURE_SPLIT_PREFIX"),
    "record_prefix_plan": (
        "DENSE_RECORD_BOUNDARIES",
        "CAPTURE_SPLIT_PREFIX",
        "CHECKPOINT_PAGE_PLAN",
    ),
    "metadata_pages": ("DELTA_METADATA_PAGES",),
    "classic_inherit": ("INHERIT_DELTA_SCANS",),
    "scan_edges": ("SCAN_EDGES",),
    "delta_scan_edges": ("DELTA_SCAN_EDGES",),
    "delta_reserved": ("DELTA_SCAN_EDGES", "RESERVE_SCAN_EDGES"),
    "delta_write_slice": ("DELTA_WRITE_SLICE",),
    "reserve_scan_edges": ("SCAN_EDGES", "RESERVE_SCAN_EDGES"),
    "capture": ("CHECKPOINT_DURING_CAPTURE",),
    "replay_handoff": ("CHECKPOINT_DURING_CAPTURE", "DENSE_CHECKPOINT_YIELD"),
    "headroom": ("REPLAY_HEADROOM",),
    "legacy_checkpoint": (),
    "adaptive_checkpoint": ("ADAPTIVE_CHECKPOINT",),
    "adaptive_isolated": ("ADAPTIVE_CHECKPOINT", "STORAGE_IO", "SCAN_ROTATION"),
    "broad": ("BROAD_POSTING_REWRITE",),
    "coalesce_broad": ("BROAD_POSTING_REWRITE", "COALESCE_BROAD"),
    "flat_base": ("BROAD_POSTING_REWRITE", "FLAT_BASE_REWRITE"),
    "logical_wal": ("LOGICAL_WAL_DELTAS",),
    "broad_flatten": ("BROAD_POSTING_REWRITE", "FLATTEN_PAGE_PLAN"),
    "patch_window": ("PATCH_WINDOW",),
    "delta_patch_reads": ("PATCH_WINDOW", "DELTA_PATCH_READS"),
    "group_delta_reads": ("PATCH_WINDOW", "DELTA_PATCH_READS", "GROUP_DELTA_READS"),
    "node_budget": ("NODE_PATCH_BUDGET",),
    "source_metadata": ("VECTOR_METADATA",),
    "checkpoint_plan": ("CHECKPOINT_PAGE_PLAN",),
    "delta_members": ("DELTA_MEMBER_HINT",),
    "flatten_nodes": ("FLATTEN_NODES",),
    "flatten_defer": ("DEFER_CHECKPOINT_PATCHES",),
    "flatten_scans": ("DEFER_CHECKPOINT_PATCHES", "FLATTEN_SCAN_PLAN"),
    "flatten_window": ("DEFER_CHECKPOINT_PATCHES", "FLATTEN_SCAN_WINDOW"),
    "planned_reserved": (
        "CHECKPOINT_PAGE_PLAN",
        "DELTA_SCAN_EDGES",
        "RESERVE_SCAN_EDGES",
    ),
    "defer_wide": ("DEFER_WIDE_MAINTENANCE",),
    "coalesce_reopen": ("COALESCE_REOPEN",),
    "defer_obsolete": ("DEFER_OBSOLETE_REWRITE",),
    "coalesce_growth": ("COALESCE_OBSOLETE_GROWTH",),
    "obsolete_full_cost": ("OBSOLETE_FULL_COST",),
    "rows": ROW_STORAGE,
    "row_tail": (*ROW_STORAGE, "REPACK_APPEND_TAIL"),
    "row_wal": (*ROW_STORAGE, "TRIM_ROW_WAL"),
    "row_repack": (*ROW_STORAGE, "TRIM_ROW_WAL", "INGEST_ROW_REPACK"),
    "row_batch": (
        *ROW_STORAGE,
        "TRIM_ROW_WAL",
        "INGEST_ROW_REPACK",
        "BATCH_ROW_REPACK",
        "DEFER_AGE_REPACK",
        "DELTA_METADATA_RANGES",
    ),
}
POLICY_FLAGS["paced_replay"] = (*POLICY_FLAGS["query_scope"], "PACE_COLD_REPLAY")
POLICY_FLAGS["record_shared"] = (*POLICY_FLAGS["record_replay"], "DENSE_REPLAY_SLICES")
POLICY_FLAGS["record_handoff"] = (
    *POLICY_FLAGS["record_shared"],
    "DENSE_CHECKPOINT_YIELD",
)
POLICY_FLAGS["record_shared_prefix"] = (
    *POLICY_FLAGS["record_shared"],
    "CAPTURE_SPLIT_PREFIX",
)
POLICY_FLAGS["record_shared_logical"] = (
    *POLICY_FLAGS["record_shared_prefix"],
    *POLICY_FLAGS["logical_wal"],
)
POLICY_FLAGS["record_shared_plan"] = (
    *POLICY_FLAGS["record_shared_prefix"],
    "CHECKPOINT_PAGE_PLAN",
)
POLICY_FLAGS["broad_defer"] = (*POLICY_FLAGS["broad"], *POLICY_FLAGS["defer_wide"])
POLICY_FLAGS["broad_plan"] = (*POLICY_FLAGS["broad"], *POLICY_FLAGS["checkpoint_plan"])
# Cross the delta planner with the independently measured rewrite delay.
PLANNED_REWRITES = {
    "planned_" + arm: arm
    for arm in ("defer_obsolete", "coalesce_growth", "obsolete_full_cost")
}
for combined, delay in PLANNED_REWRITES.items():
    POLICY_FLAGS[combined] = (*POLICY_FLAGS["checkpoint_plan"], *POLICY_FLAGS[delay])
POLICY_FLAGS["flatten_stages"] = (
    *POLICY_FLAGS["flatten_scans"],
    "FLATTEN_PAGE_PLAN",
    "FLATTEN_DIRECTORY_PLAN",
)
POLICY_FLAGS["flatten_inputs"] = (
    *POLICY_FLAGS["flatten_stages"],
    "FLATTEN_SCAN_INPUTS",
)
POLICY_FLAGS["flatten_centroids"] = (
    *POLICY_FLAGS["flatten_inputs"],
    "FLATTEN_CENTROID_PLAN",
)
POLICY_FLAGS["flatten_prefix"] = (
    *POLICY_FLAGS["flatten_centroids"],
    "FLATTEN_NODE_PREFIX",
)
POLICY_FLAGS["flatten_members"] = (*POLICY_FLAGS["flatten_prefix"], "FLATTEN_MEMBERS")
POLICY_FLAGS["checkpoint_stages"] = (
    *POLICY_FLAGS["checkpoint_plan"],
    *POLICY_FLAGS["flatten_stages"],
)
POLICY_FLAGS["logical_stages"] = (
    *POLICY_FLAGS["checkpoint_stages"],
    *POLICY_FLAGS["logical_wal"],
)
POLICY_FLAGS["logical_reopen"] = (*POLICY_FLAGS["logical_stages"], "REOPEN_NODE_PLAN")
POLICY_FLAGS["broad_directory"] = (
    *POLICY_FLAGS["broad_flatten"],
    "FLATTEN_DIRECTORY_PLAN",
)
for base, treatment in (
    ("broad_directory", "broad_refill"),
    ("checkpoint_plan", "planned_refill"),
):
    POLICY_FLAGS[treatment] = (
        *POLICY_FLAGS[base],
        "SAMPLE_POSTING_RESIDENCY",
        "REFILL_EVICTED_POSTINGS",
    )
POLICY_FLAGS["row_pack"] = (*POLICY_FLAGS["row_batch"], "PACK_ROW_WAL")
# Minimal counterpart to the packed lifecycle fixture. Keep the wider
# cache, rerank and reader experiments independent of the row layout.
POLICY_FLAGS["row_packed_idle"] = (*POLICY_FLAGS["row_pack"], "ADAPTIVE_ROW_IDLE")
POLICY_FLAGS["row_edges"] = (*POLICY_FLAGS["row_pack"], "SCAN_EDGES")
POLICY_FLAGS["row_cache"] = (*POLICY_FLAGS["row_edges"], "REPACK_CACHE")
POLICY_FLAGS["row_directory"] = (*POLICY_FLAGS["row_cache"], "DIRECTORY_CACHE")
POLICY_FLAGS["row_bounds"] = (*POLICY_FLAGS["row_directory"], "COUNT_RERANK_BOUNDS")
POLICY_FLAGS["row_overflow"] = (*POLICY_FLAGS["row_bounds"], "SKIP_STABLE_OVERFLOW")
POLICY_FLAGS["row_sort"] = (*POLICY_FLAGS["row_overflow"], "COMPACT_RERANK_SORT")
POLICY_FLAGS["row_nodes"] = (*POLICY_FLAGS["row_sort"], "CACHE_WAL_NODES")
POLICY_FLAGS["row_inherit"] = (*POLICY_FLAGS["row_nodes"], "INHERIT_DELTA_SCANS")
# Promote the complete focused candidate against shipping. The 64 MiB
# early-idle budget may exclude the seed. Attribute that effect only on
# evidence of an actual row_burst handoff.
POLICY_FLAGS["row_lifecycle"] = (*POLICY_FLAGS["row_inherit"], "ADAPTIVE_ROW_IDLE")
POLICY_FLAGS["row_reserved"] = (*POLICY_FLAGS["row_lifecycle"], "RESERVE_SCAN_EDGES")
POLICY_FLAGS["row_paired"] = (*POLICY_FLAGS["row_reserved"], "PAIR_SCAN_EDGES")
POLICY_FLAGS["delta_paired"] = (*POLICY_FLAGS["delta_reserved"], "PAIR_SCAN_EDGES")
POLICY_FLAGS["planned_prefix"] = (
    *POLICY_FLAGS["planned_reserved"],
    "REUSE_DELTA_PREFIX",
)
POLICY_FLAGS["planned_paired"] = (*POLICY_FLAGS["planned_reserved"], "PAIR_SCAN_EDGES")
POLICY_FLAGS["planned_elastic"] = (
    *POLICY_FLAGS["planned_paired"],
    "ELASTIC_SCAN_EDGES",
)
POLICY_FLAGS["paired_members"] = (*POLICY_FLAGS["delta_paired"], "DELTA_MEMBER_HINT")
POLICY_FLAGS["row_io"] = (*POLICY_FLAGS["row_edges"], "PATCH_WINDOW")


def arm_args(arm, *, prior_linux_defaults=False):
    if prior_linux_defaults:
        # Keep the original planner crossover reproducible on new binaries.
        # Explicit treatment flags override the common reference bundle.
        return ["-e", "ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0", *arm_args(arm)]
    if arm == "adaptive_protected":
        return arm_args("adaptive_isolated") + [
            "-e",
            "ANTFLY_EXPERIMENT_HOT_POSTING_MIB=256",
        ]
    if arm in EXACT_ARMS:
        args = ["-e", "ANTFLY_EXPERIMENT_VECTOR_READ_PROFILE=1"]
        if arm == "exact_cached":
            args.extend(["-e", "ANTFLY_EXPERIMENT_EXACT_CACHE=1"])
        return args
    if arm in REFILL_ARMS:
        return arm_args(REFILL_ARMS[arm]) + [
            "-e",
            f"ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS={int(not arm.endswith('no_refill'))}",
        ]
    if arm in PROTECTED_ARMS:
        return arm_args(PROTECTED_ARMS[arm]) + [
            "-e",
            "ANTFLY_EXPERIMENT_HOT_POSTING_MIB=256",
        ]
    if arm == "shipping":
        return []
    if arm in POLICY_FLAGS:
        # Keep the factorial controls independent after both switches default on.
        counterpart = {
            "BROAD_POSTING_REWRITE": "CHECKPOINT_PAGE_PLAN",
            "CHECKPOINT_PAGE_PLAN": "BROAD_POSTING_REWRITE",
        }
        if arm == "legacy_checkpoint":
            return [
                arg
                for name in counterpart
                for arg in ("-e", f"ANTFLY_EXPERIMENT_{name}=0")
            ]
        flags = POLICY_FLAGS[arm]
        args = []
        for flag in flags:
            args.extend(["-e", f"ANTFLY_EXPERIMENT_{flag}=1"])
            other = counterpart.get(flag)
            if other and other not in flags:
                args.extend(["-e", f"ANTFLY_EXPERIMENT_{other}=0"])
        return args
    if arm not in ("candidate", "incremental"):
        raise ValueError("unknown benchmark arm")
    flags = FLAGS + (INCREMENTAL if arm == "incremental" else ())
    args = ["-e", "ANTFLY_EXPERIMENT_HOT_POSTING_MIB=256"]
    for flag in flags:
        args.extend(["-e", f"ANTFLY_EXPERIMENT_{flag}=1"])
    return args


def available_loopback_port():
    # Docker in different Colima VMs can independently assign the same
    # ephemeral port. Select against the client host's active listeners.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


EFFORTS = (0.50, 0.55, 0.60)


def replacement_boundary(s, rows):
    if not dense_ready(s, rows):
        raise ValueError("replacement became unavailable")
    frontier = s.get("dense_posting_frontier") or {}
    return {
        "target": s["dense_replay_target_sequence"],
        "layout": posting_layout(frontier),
        "searchable": frontier.get("searchable"),
        "consolidated": frontier.get("consolidated"),
    }


def replacement_warm(
    questions, expected, search, status, rows, timer=clock, *, sample=None
):
    """Repeat a fixed workload after the sweep, bracketing its WAL coverage."""
    if len(questions) < 32 or len(expected) != len(questions):
        raise ValueError("incomplete replacement oracle")

    def boundary():
        s = status("replacement")
        return replacement_boundary(s, rows)

    samples = []
    diagnostics = []
    for turn in range(5):
        if turn == 1:
            start = boundary()
        if sample:
            first = sample()
            observations = []
        for i, (vec, _) in enumerate(questions[:32]):
            if sample:
                observation = {}
            began = timer()
            ids = (
                search("replacement", vec, observation=observation)
                if sample
                else search("replacement", vec)
            )
            elapsed = (timer() - began) * 1000
            if ranking_digest(ids) != expected[i]:
                raise ValueError("replacement warm ranking changed")
            if sample:
                observations.append({"ms": elapsed, "scan": observation["scan"]})
            if turn:
                samples.append(elapsed)
        if sample:
            diagnostics.append(
                {"before": first, "after": sample(), "requests": observations}
            )
    return {
        **({"pass_diagnostics": diagnostics} if sample else {}),
        "start": start,
        "end": boundary(),
        "n": len(samples),
        "ordered_ms": samples,
        "ms": summary(samples),
    }


def ranking_digest(ids):
    return hashlib.sha256(json.dumps(ids, separators=(",", ":")).encode()).hexdigest()


def restart_rankings(before, after, count):
    if (
        count <= 0
        or len(before) != count
        or len(after) != count
        or any(not re.fullmatch("[0-9a-f]{64}", h) for h in before + after)
    ):
        raise ValueError("incomplete replacement rankings")
    return {
        "checked": count,
        "changed": sum(x != y for x, y in zip(before, after, strict=True)),
        "before_sha256": ranking_digest(before),
        "after_sha256": ranking_digest(after),
    }


def validation_reporter(phase, planned, output, timer):
    if output is None:
        return lambda count: None
    began = timer()
    previous = 0

    def advance(count):
        nonlocal previous
        elapsed = timer() - began if count else 0
        if count and count != planned and elapsed - previous < 30:
            return
        with output.open("a") as stream:
            print(
                json.dumps(
                    {
                        "phase": phase,
                        "completed": count,
                        "planned": planned,
                        "elapsed_s": elapsed,
                    }
                ),
                file=stream,
            )
        previous = elapsed

    advance(0)
    return advance


def validation_pass(items, phase, output, timer=clock):
    """Report only completed probes, outside the individual request timers."""
    advance = validation_reporter(phase, len(items), output, timer)
    for count, item in enumerate(items, 1):
        yield item
        advance(count)


def replacement_recall(questions, search, output, *, sample=None, timer=clock):
    """Bracket profiled recall in the same 32-query units as warm passes."""
    lat, rankings, windows = [], [], []
    total = 0
    for i, (vec, truth) in enumerate(
        validation_pass(questions, "replacement_recall", output, timer)
    ):
        if sample and i % 32 == 0:
            requests = []
            first = sample()
        observation = {}
        t = timer()
        ids = (
            search("replacement", vec, observation=observation)
            if sample
            else search("replacement", vec)
        )
        elapsed = 1000 * (timer() - t)
        lat.append(elapsed)
        if sample:
            requests.append({"ms": elapsed, "scan": observation["scan"]})
            if len(requests) == 32 or i + 1 == len(questions):
                windows.append(
                    {"before": first, "after": sample(), "requests": requests}
                )
        rankings.append(ranking_digest(ids))
        total += len(set(ids) & set(truth[:100]))
    return rankings, {
        "recall_at_100": total / (len(questions) * 100),
        "query_ms": summary(lat),
        "query_per_s": len(questions) * 1000 / sum(lat),
        **({"recall_windows": windows} if sample else {}),
    }


def effort_sweep(
    questions, search, timer=clock, *, output=None, recovered=None, progress=None
):
    """Rotate effort across three passes, with a full pass between repeats."""
    if not questions:
        raise ValueError("empty query plan")
    if recovered is not None:
        recovered.extend([""] * len(questions))
    samples = {e: [None] * len(questions) for e in EFFORTS}
    for turn in range(len(EFFORTS)):
        for i, (vec, truth) in enumerate(
            validation_pass(questions, f"effort_pass_{turn + 1}", progress)
        ):
            effort = EFFORTS[(turn + i) % len(EFFORTS)]
            start = timer()
            ids = search("replacement", vec, effort=effort)
            ms = (timer() - start) * 1000
            if (
                len(ids) != 100
                or len(set(ids)) != 100
                or len(set(truth[:100])) != 100
                or ms <= 0
            ):
                raise ValueError("invalid effort probe")
            if recovered is not None and effort == 0.50:
                recovered[i] = ranking_digest(ids)
            # Execution order rotates across passes. Pair by query position.
            samples[effort][i] = (
                ms,
                len(set(ids[:10]) & set(truth[:10])),
                len(set(ids) & set(truth[:100])),
            )
    if output is not None:
        output.write_text(json.dumps({f"{e:.2f}": rows for e, rows in samples.items()}))
    return effort_summary(samples, len(questions))


def effort_summary(samples, count):
    import math

    if set(samples) != set(EFFORTS) or count <= 0:
        raise ValueError("unexpected effort plan")
    results = {}
    for effort, rows in samples.items():
        if len(rows) != count or any(
            not math.isfinite(ms)
            or ms <= 0
            or type(h10) is not int
            or type(h100) is not int
            or not 0 <= h10 <= min(10, h100)
            or h100 > 100
            for ms, h10, h100 in rows
        ):
            raise ValueError("invalid effort measurements")
        lat, hits10, hits100 = zip(*rows, strict=True)
        deltas = [r[2] - base[2] for r, base in zip(rows, samples[0.5], strict=True)]
        results[f"{effort:.2f}"] = {
            "queries": len(rows),
            "recall_at_10": sum(hits10) / (10 * len(rows)),
            "recall_at_100": sum(hits100) / (100 * len(rows)),
            "query_ms": summary(lat),
            "query_per_s": len(rows) * 1000 / sum(lat),
            "better_at_100": sum(d > 0 for d in deltas),
            "worse_at_100": sum(d < 0 for d in deltas),
        }
    return results


def restart_profiles(lines, started, plans=None, sources=None):
    """Keep only numeric DB-open stages from the last container invocation."""
    from datetime import datetime

    origin = datetime.fromisoformat(started)
    if origin.tzinfo is None:
        raise ValueError("missing container timezone")
    stages = {
        "primary_store_ns",
        "core_resources_ns",
        "init_async_infrastructure_ns",
        "table_storage_ns",
        "init_optional_runtimes_ns",
        "load_indexes_ns",
        "replay_pending_derived_ns",
        "start_index_workers_ns",
        "start_optional_runtimes_ns",
        "total_ns",
    }
    profiles = []
    for line in lines:
        is_plan = plans is not None and "dense posting admission plan " in line
        is_source = sources is not None and "source_vector_open_profile " in line
        if not is_plan and not is_source and "db_open_profile " not in line:
            continue
        stamp, _, message = line.partition(" ")
        elapsed = (datetime.fromisoformat(stamp) - origin).total_seconds()
        if elapsed < 0:
            continue
        if is_source:
            fields = {
                k: int(v)
                for k, v in re.findall(r"\b(\w+)=(\d+)(?=\s|$)", message)
                if k
                in {
                    "metadata_blocks",
                    "blocks",
                    "compact_blocks",
                    "compact_bytes",
                    "block_open_ns",
                    "inventory_ns",
                    "reclaim_ns",
                    "directory_ns",
                }
            }
            if (
                not {
                    "blocks",
                    "compact_blocks",
                    "compact_bytes",
                    "block_open_ns",
                    "inventory_ns",
                    "reclaim_ns",
                    "directory_ns",
                }.issubset(fields)
                or not fields.get("metadata_blocks", 0)
                <= fields["compact_blocks"]
                <= fields["blocks"]
                or bool(fields["compact_blocks"]) != bool(fields["compact_bytes"])
            ):
                raise ValueError("invalid source open profile")
            sources.append({"logged_s": elapsed, **fields})
            continue
        if is_plan:
            match = re.search(
                r"dense posting admission plan sequence=\d+ calls=(\d+) bytes=(\d+)(?:\s|$)",
                message,
            )
            if not match:
                raise ValueError("invalid reopen plan log")
            calls, size = map(int, match.groups())
            if not (
                0 < calls * 8192 <= size <= min(calls * 1024**2, 8 * 1024**2)
                and size % 4096 == 0
            ):
                raise ValueError("invalid reopen plan counters")
            plans.append({"logged_s": elapsed, "calls": calls, "bytes": size})
            continue
        fields = {
            k: int(v)
            for k, v in re.findall(r"\b(\w+)=(\d+)(?=\s|$)", message)
            if k in stages
        }
        if "total_ns" in fields:
            profiles.append({"logged_s": elapsed, "stages_ns": fields})
    return profiles


def collect_restart_profiles(name, plans, sources):
    # Read only after the measured shutdown. Do not buffer the entire log
    # in Python or persist a second copy of the server's paths.
    import tempfile

    started = run_cmd("inspect", "-f", "{{.State.StartedAt}}", name)
    with tempfile.TemporaryFile(
        mode="w+t", encoding="utf-8", errors="replace"
    ) as stream:
        subprocess.run(
            ["docker", "logs", "--timestamps", "--since", started, name],
            stdout=stream,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=180,
        )
        stream.seek(0)
        return restart_profiles(stream, started, plans, sources)


def scan_memory(first, last):
    result = {
        "start": first["memory"],
        "end": last["memory"],
        "peak_since_startup": last["peak"],
    }
    for field in ("anon", "file", "pgmajfault", "workingset_refault_file"):
        values = [s.get("memory_stat", {}).get(field) for s in (first, last)]
        if None in values:
            continue
        if field in ("anon", "file"):
            result[field] = {"start": values[0], "end": values[1]}
        elif values[1] < values[0]:
            raise ValueError("memory counters reset during scan")
        else:
            result.setdefault("events", {})[field] = values[1] - values[0]
    return result


def scan_interference(serve, samples, replacement, sample, timer=clock):
    """Three identical schedules on the restored prefix. All activity joins between waves."""
    waves = {}
    for name in ("before", "overlap", "after"):
        first = sample()
        offset = len(samples)
        with ThreadPoolExecutor(max_workers=1) as scheduler:
            start = timer()
            background = scheduler.submit(serve, start, 32)
            wave = {}
            if name == "overlap":
                # Dispatch the competing request between slots 0 and 1.
                time.sleep(max(0, start + 0.25 - timer()))
                observation = {}
                begin = timer()
                hits = replacement(observation)
                end = timer()
                wave.update(
                    probe_start_s=begin - start,
                    probe_end_s=end - start,
                    probe_ms=(end - begin) * 1000,
                    probe_order=ranking_digest(hits),
                    probe_scan=observation["scan"],
                )
            background.result()
        arrivals = samples[offset:]
        wave.update(serving_counts(arrivals, 16))
        if len(arrivals) != 32:
            raise ValueError("wrong diagnostic arrival count")
        finished = sample()
        wave["device"] = device_difference(first, finished)
        wave["guest_ns"] = [first["monotonic_ns"], finished["monotonic_ns"]]
        wave["memory"] = scan_memory(first, finished)
        wave["elapsed_s"] = timer() - start
        latencies = [r["ms"] for r in arrivals if "ms" in r]
        wave["completed"] = len(latencies)
        wave["latency_ms"] = summary(latencies) if len(latencies) >= 20 else None
        wave["requests"] = sorted(arrivals, key=lambda r: r["i"])
        if name == "overlap":
            wave["scheduled_during_probe"] = sum(
                wave["probe_start_s"] <= r["i"] * 0.5 < wave["probe_end_s"]
                for r in arrivals
            )
            wave["requests_overlapping_probe"] = sum(
                "ms" in r
                and r["i"] * 0.5 + r["dispatch_ms"] / 1000 < wave["probe_end_s"]
                and r["i"] * 0.5 + r["ms"] / 1000 > wave["probe_start_s"]
                for r in arrivals
            )
        waves[name] = wave
    # Recheck the replacement order after all three schedules without
    # warming the replacement index before the competing request.
    if ranking_digest(replacement({})) != waves["overlap"]["probe_order"]:
        raise ValueError("replacement diagnostic ranking changed")
    return waves


def trace_token(keys):
    # Matches db/write_stall_trace.zig for this one-shard, no-retry workload.
    return int.from_bytes(hashlib.sha256(min(keys).encode()).digest()[:8], "big")


def write_phase_report(path, token, interval):
    """Bound the phase gaps for one request. Never export keys or raw trace lines."""
    from passage_write_stall import write_trace

    phases = []
    events = Counter()
    readers = Counter()
    for line in write_trace(path, token):
        marker = re.search(r"\bantfly_stall_([a-z_]+) ", line)
        if not marker or line.count("antfly_stall_") != 1:
            continue
        events[marker[1]] += 1
        if marker[1] in ("reader", "last_reader"):
            field = "operation" if marker[1] == "reader" else "activity"
            label = re.search(
                rf"\b{field}=([A-Za-z_][A-Za-z_0-9]{{0,95}})(?=\s|$)", line
            )
            if label:
                readers[f"{marker[1]}.{label[1]}"] += 1
        if marker[1] != "phase":
            continue
        fields = dict(re.findall(r"\b(\w+)=(\S+)", line))
        if fields.get("batch") != str(token):
            continue
        phase = fields.get("phase", "")
        at = fields.get("at_ns", "")
        if re.fullmatch("[0-9]{1,20}", at) and re.fullmatch("[a-z0-9_]+", phase):
            phases.append((int(at), phase))
    phases.sort()
    gaps = [
        {"from": a, "to": b, "ms": (end - start) / 1e6}
        for (start, a), (end, b) in itertools.pairwise(phases)
    ]
    elapsed_ms = (interval[1] - interval[0]) * 1000
    span_ms = (phases[-1][0] - phases[0][0]) / 1e6 if phases else None
    result = {
        "request_ms": elapsed_ms,
        "events": dict(events),
        "apply_wait_readers": dict(readers),
        "phase_count": len(phases),
    }
    if len(phases) < 2:
        return {**result, "unavailable": "missing or inconsistent phase boundaries"}
    return {
        **result,
        "observed_ms": span_ms,
        "span_exceeds_client_interval": span_ms > elapsed_ms + 1,
        "phase_gaps": gaps,
    }


def bound_probe_gaps(report, interval, probe):
    """Bound overlap without assuming a shared host/guest clock origin."""
    if "phase_gaps" not in report:
        return
    begin, end = interval
    slack = (end - begin) * 1000 - report["observed_ms"]
    if slack < 0:
        report["probe_bounds_unavailable"] = "server span exceeds request"
        return
    # The first event must be inside [0, slack] on the client timeline.
    # For each gap the overlap is minimized at one of those two extremes.
    left, right = ((t - begin) * 1000 for t in probe)
    start = 0.0
    for gap in report["phase_gaps"]:
        stop = start + gap["ms"]
        earliest = min(stop, right) - max(start, left)
        latest = min(stop + slack, right) - max(start + slack, left)
        gap["min_overlap_ms"] = max(0, min(earliest, latest))
        gap["max_overlap_ms"] = max(
            0, min(stop + slack - left, right - start, gap["ms"], right - left)
        )
        start = stop


def probe_phase_report(root, tokens, intervals):
    """Contrast the largest single intersection with the slowest unexposed write."""
    if len(tokens) < len(intervals) or len(set(tokens)) != len(tokens):
        raise ValueError("ambiguous write tokens")
    probes = []
    with (root / "progress.jsonl").open() as stream:
        for line in stream:
            rec = json.loads(line)
            if rec.get("witness_scheduled"):
                pair = rec.get("witness_s", {}).get("vector_probe")
                if (
                    not pair
                    or not (0 <= pair[0] <= pair[1] and math.isfinite(pair[1]))
                    or (probes and probes[-1][1] > pair[0])
                ):
                    raise ValueError("missing or invalid vector probe window")
                probes.append(pair)
    best = control = None
    for i, (begin, end) in enumerate(intervals):
        exposed = False
        for left, right in probes:
            duration = min(end, right) - max(begin, left)
            if duration > 0:
                exposed = True
                if best is None or duration > best[0]:
                    best = duration, i, (left, right)
        if not exposed and (control is None or end - begin > control[0]):
            control = end - begin, i

    def phases(i):
        return write_phase_report(root / "server.log", tokens[i], intervals[i])

    result = {"probes": len(probes), "overlap": None, "outside": None}
    if best:
        duration, i, probe = best
        report = phases(i)
        report["overlap_ms"] = duration * 1000
        bound_probe_gaps(report, intervals[i], probe)
        result["overlap"] = report
    if control:
        result["outside"] = phases(control[1])
    return result


def prefix_questions(questions, data, rows, manifest, *, replay_probe=False):
    if (
        data["rows"] != rows
        or data["manifest"] != manifest
        or data.get("replay_probe", False) is not replay_probe
    ):
        raise ValueError("wrong prefix oracle")
    if replay_probe:
        questions = questions[:REPLAY_QUERIES]
    if any(
        len(ids) != 100
        or len(set(ids)) != 100
        or any(type(i) is not int or not 0 <= i < N for i in ids)
        for ids in data["neighbors"]
    ):
        raise ValueError("invalid neighbors")
    return [(v, ids) for (v, _), ids in zip(questions, data["neighbors"], strict=True)]


def run(a):
    import httpx

    track = getattr(a, "posting_lifecycle", False)
    if track:
        import vdb_retirement as retirement

    root = a.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    name = "af-scale-" + hashlib.sha256(str(root).encode()).hexdigest()[:12]
    binary = a.binary.resolve(strict=True)
    from vdb_scale_inputs import MANIFEST, digest, stage
    from vdb_snapshot import create_seed, load_seed, restore_seed

    seed = load_seed(a.snapshot, a.preload, digest(MANIFEST)) if a.snapshot else None
    offset = seed["rows"] if seed else 0
    oracle = getattr(a, "prefix_oracle", None)
    if a.rows == N:
        if oracle:
            raise ValueError("full run uses published neighbors")
        stage(a.dataset)
    elif getattr(a, "scan_interference", False):
        # The restored diagnostic consumes only queries and neighbors.
        stage(a.dataset, 0)
    elif oracle or a.seed_only:
        stage(a.dataset, max(a.preload, a.rows))
    q = queries(a.dataset)
    replay_probe = getattr(a, "replay_probe", False)
    if oracle:
        q = prefix_questions(
            q,
            json.loads(oracle.read_text()),
            a.rows,
            digest(MANIFEST),
            replay_probe=replay_probe,
        )
    prior_defaults = getattr(a, "prior_linux_defaults", False)
    args = arm_args(a.arm, prior_linux_defaults=prior_defaults)
    trace_inserts = getattr(a, "trace_inserts", None)
    tokens = []
    if trace_inserts:
        args = [*args, "-e", "ANTFLY_BENCH_WRITE_STALL_TRACE=1"]
    profile_scans = getattr(a, "profile_scans", False)
    disk = getattr(a, "read_iops_device", None)
    rate = getattr(a, "read_iops", None)
    rate = 300 if rate is None else rate
    cap_args = read_cap_args(disk, rate)
    receipt = {
        "container": name,
        "binary_sha256": digest(binary),
        "arm": a.arm,
        "prior_linux_defaults": prior_defaults,
        "profile_scans": profile_scans,
        "flags": args,
        "rows": a.rows,
        "preload": a.preload,
        "batch": a.batch,
        "complete": False,
        "full": a.rows == N,
        "input_manifest_sha256": digest(MANIFEST)
        if a.rows == N or oracle or a.seed_only or seed
        else None,
        "oracle_sha256": digest(oracle) if oracle else None,
        "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "audit_mode": getattr(a, "recovery_audit", "sample"),
        "acknowledged": 0,
        "initial_rows": offset,
        "seed_sha256": digest(a.snapshot / "seed.json") if seed else None,
    }

    if track:
        receipt["posting_lifecycle"] = {
            "probe_sha256": digest(Path(retirement.__file__)),
            "samples": [],
        }
    if trace_inserts:
        receipt.update(diagnostic_only=True, trace_inserts=trace_inserts)
    if replay_probe:
        receipt.update(
            diagnostic_only=True,
            replay_probe=True,
            probe_queries=len(q),
            quiet_drain=a.quiet_drain,
        )

    def save():
        tmp = root / "next.json"
        tmp.write_text(json.dumps(receipt, indent=2))
        tmp.replace(root / "summary.json")

    save()

    def start():
        nonlocal client
        if native:
            native.start()
        else:
            run_cmd("start", name)
            if run_cmd("port", name, "8080/tcp") != f"127.0.0.1:{port}":
                raise RuntimeError("unexpected benchmark port binding")
        client = httpx.Client(
            base_url=f"http://127.0.0.1:{port}/db/v1/tables/",
            timeout=180,
            trust_env=False,
        )

    client = None

    def call(path, data=None):
        r = client.get(path) if data is None else client.post(path, json=data)
        r.raise_for_status()
        return r.json() if r.content else {}

    def status(table):
        return call(table + "/indexes/vec")["status"]

    def ready(table, n):
        s = status(table)
        if not dense_ready(s, n):
            return False
        if not n:
            return True
        t = call(table + "/indexes/full_text_index_v0")["status"]
        return t["total_indexed"] == n and t["replay_applied_sequence"] >= max(
            t["replay_target_sequence"], s["dense_replay_target_sequence"]
        )

    def search(table, vec, k=100, *, effort=None, observation=None):
        body = {
            "embeddings": {"vec": vec},
            "indexes": ["vec"],
            "limit": k,
            "fields": [],
        }
        if effort is not None:
            body["search_effort"] = effort
        if profile_scans and observation is not None:
            body["profile"] = True
        res = call(table + "/query", body)
        response = res.get("responses", [res])[0]
        if profile_scans and observation is not None:
            observation["scan"] = scan_profile(response, exact=a.arm in EXACT_ARMS)
        hits = response["hits"]["hits"]
        ids = [int(h["_id"].removeprefix("key:")) for h in hits]
        if len(set(ids)) != k or len(ids) != k:
            raise ValueError("incomplete vector result")
        return ids

    def lexical(table, key):
        res = call(
            table + "/query",
            {"full_text_search": {"match": f"item{key}", "field": "body"}, "limit": 1},
        )
        hits = res.get("responses", [res])[0]["hits"]["hits"]
        return bool(hits) and hits[0]["_id"] == f"key:{key}"

    def warm():
        def probe(i):
            start = clock()
            ids = search("serve", q[i % 32][0])
            elapsed = (clock() - start) * 1000
            if ids != expected[i % 32]:
                raise ValueError("ordered hit mismatch")
            return elapsed

        results = {}
        for width in (1, 8):
            with ThreadPoolExecutor(max_workers=width) as pool:
                start = clock()
                lat = list(pool.map(probe, range(256)))
                results[str(width)] = {
                    "qps": len(lat) / (clock() - start),
                    "ordered_ms": lat,
                    "ms": summary(lat),
                }
        return results

    def stop():
        t = clock()
        client.close()
        if native:
            code = native.stop()
        else:
            run_cmd("stop", "-t", "120", name)
            code = run_cmd("inspect", "-f", "{{.State.ExitCode}}", name)
        receipt.setdefault("shutdown", []).append(
            {"seconds": clock() - t, "code": code}
        )
        if code != "0":
            raise RuntimeError("unclean shutdown")

    def sample(*, timeout=180):
        if native:
            return native.sample()
        raw = run_cmd(
            "exec",
            name,
            "sh",
            "-ec",
            "python3 -S -c 'import time;print(time.monotonic_ns())'; cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.peak /proc/1/io; df -k /data|tail -1; echo DEVICES; if test -r /sys/fs/cgroup/io.stat; then cat /sys/fs/cgroup/io.stat; fi"
            "; echo MEMSTAT; if test -r /sys/fs/cgroup/memory.stat; then cat /sys/fs/cgroup/memory.stat; fi"
            "; echo IOPRESSURE; if test -r /sys/fs/cgroup/io.pressure; then cat /sys/fs/cgroup/io.pressure; fi",
            timeout=timeout,
        )
        raw, _, pressure = raw.partition("IOPRESSURE")
        raw, _, memstat = raw.partition("MEMSTAT")
        process, _, devices = raw.partition("DEVICES")
        guest_ns, *lines = process.splitlines()
        return {
            "monotonic_ns": int(guest_ns),
            "devices": device_counters(devices.splitlines()),
            "io_pressure_us": pressure_totals(pressure),
            "memory_stat": {
                k: int(v)
                for k, v in (
                    line.split() for line in memstat.splitlines() if line.strip()
                )
                if k in ("file", "anon", "pgmajfault", "workingset_refault_file")
            },
            "memory": int(lines[0]),
            "peak": int(lines[1]),
            "io": {k: int(v) for k, v in (x.split(":") for x in lines[2:-1])},
            "disk_free": int(lines[-1].split()[3]) * 1024,
        }

    stop_read = threading.Event()
    samples = []
    writes = []
    write_intervals = []

    def serve(start_time, slots=None):
        def probe(i, due):
            began = clock()
            dispatch_ms = 1000 * (began - due)
            try:
                observation = {}
                ids = search("serve", q[i % 32][0], observation=observation)
                if ids != expected[i % 32]:
                    raise ValueError("ranking changed")
                # Both operations occupy the same client slot. Record the
                # boundary so a stalled lexical probe isn't charged to HBC.
                if i % 8 == 0:
                    observation["lexical_start_ms"] = 1000 * (clock() - due)
                if i % 8 == 0 and not lexical("serve", witness):
                    raise ValueError("missing term")
                finished = clock()
                return {
                    "i": i,
                    "ms": 1000 * (finished - due),
                    "dispatch_ms": dispatch_ms,
                    **observation,
                    "request_ms": 1000 * (finished - began),
                }
            except (
                httpx.HTTPError,
                ValueError,
                RuntimeError,
                KeyError,
                TypeError,
                IndexError,
            ) as e:
                return {"i": i, "dispatch_ms": dispatch_ms, "error": str(e)[:180]}

        # Use the same monotonic timer as the frozen OfficeQA schedule.
        timer = closing(select.kqueue()) if sys.platform == "darwin" else nullcontext()
        with timer as tick, ThreadPoolExecutor(max_workers=8) as pool:
            pending = []
            for i, due in serving_slots(
                start_time, stop_read, tick, lambda: ended, slots
            ):
                for f in pending.copy():
                    if f.done():
                        samples.append(f.result())
                        pending.remove(f)
                lag = clock() - due
                reason = skip_reason(lag, len(pending))
                if reason:
                    samples.append(
                        {
                            "i": i,
                            "skip": True,
                            "reason": reason,
                            "pending": len(pending),
                            "lag_ms": 1000 * lag,
                        }
                    )
                else:
                    pending.append(pool.submit(probe, i, due))
            samples.extend(f.result() for f in pending)

    witnesses = {}
    prior_targets = {}
    target_before_batch = None

    sample_cursor = 0

    witness_lane = None

    def check_witness(origin, n, key, vec, prior):
        rec = {}
        probe = {"row": n, "target_before_insert": prior}
        for kind in ("vector", "text"):
            try:
                if kind == "vector":
                    hits = observe(
                        rec,
                        origin,
                        "vector_probe",
                        lambda: search("replacement", vec, 10, observation=probe),
                    )
                    probe["rank"] = hits.index(key) + 1 if key in hits else None
                else:
                    probe["term"] = observe(
                        rec,
                        origin,
                        "text_probe",
                        lambda: lexical("replacement", key),
                    )
            except (ValueError, IndexError, KeyError, httpx.HTTPError) as e:
                probe[kind + "_error"] = str(e)[:180]
        if probe.get("rank") == 1:
            try:
                post = (
                    observe(rec, origin, "verify", lambda: status("replacement")).get(
                        "dense_posting_frontier"
                    )
                    or {}
                )
                probe["consolidated_after_read"] = post.get("consolidated")
            except (ValueError, IndexError, KeyError, httpx.HTTPError) as e:
                probe["vector_error"] = type(e).__name__
        rec["probe"] = probe
        return rec

    def record(rec, origin):
        nonlocal sample_cursor, target_before_batch
        if rec["table"] == "replacement" and not a.seed_only:
            # The scheduler only appends finished results. Outstanding slots
            # can still finish out of order, so validate continuity at drain.
            if worker.done():
                worker.result()
                raise RuntimeError("serving ended during ingestion")
            if track:
                lifecycle["samples"].append(
                    {
                        "elapsed_s": clock() - origin,
                        "files": retirement.inventory(run_cmd, name),
                    }
                )
            completed = samples[sample_cursor:]
            sample_cursor += len(completed)
            rec["serving_completed"] = {
                "slots": len(completed),
                "errors": sum("error" in s for s in completed),
                "skips": sum("skip" in s for s in completed),
                "ms": summary([s["ms"] for s in completed if "ms" in s]),
            }
            # Sample the latest acknowledged witness within the indexed row count.
            # The count selects a probe only. Membership comes from public search.
            target_before_batch = rec["dense"].get("dense_replay_target_sequence")
            upper = rec["dense"].get("total_indexed", 0)
            n = max((n for n in witnesses if n <= upper), default=0)
            if n and replay_probe and a.quiet_drain and rec.get("drain_ready") is False:
                rec["witness_suppressed"] = True
            elif n:
                key, vec = witnesses[n]
                if witness_lane is None:
                    result = check_witness(origin, n, key, vec, prior_targets[n])
                    rec["probe"] = result["probe"]
                    rec["observation_s"].update(result["observation_s"])
                else:
                    witness_lane.offer(
                        rec, check_witness, origin, n, key, vec, prior_targets[n]
                    )
        with (root / "progress.jsonl").open("a") as f:
            print(json.dumps(rec), file=f)

    write_cursor = 0

    def record_load(table, rows, prefix, started, draining=False):
        nonlocal write_cursor
        rec = {
            "table": table,
            "rows": rows,
            "elapsed": clock() - started,
        }
        if draining:
            rec["phase"] = "drain"
        elif table == "replacement" and not a.seed_only:
            # Persist the existing periodic summary before any blocking
            # status call. The write loop never flushes per request.
            rec["write_window"] = write_window(write_intervals, write_cursor)
            receipt["last_write_window"] = rec["write_window"]
            write_cursor = len(write_intervals)
            save()
        rec["dense"] = observe(rec, started, "dense", lambda: status(table))
        rec["text"] = observe(
            rec,
            started,
            "text",
            lambda: call(table + "/indexes/full_text_index_v0")["status"],
        )
        rec["serving"] = observe(rec, started, "serving", lambda: status("serve"))
        rec["system"] = observe(rec, started, "system", sample)
        rec["host_free"] = shutil.disk_usage(root).free
        record(rec, started)
        print(
            table,
            rows,
            "drain" if draining else round((rows - prefix) / rec["elapsed"], 1),
            rec["dense"].get("total_indexed"),
            rec["text"].get("total_indexed"),
            flush=True,
        )
        if table != "replacement" or a.seed_only or draining:
            save()
        if min(rec["host_free"], rec["system"]["disk_free"]) < 18 * 2**30:
            raise OSError("disk reserve")

    replacement_ids = bytearray(N)

    def load(table, count, start_time=None):
        prefix = offset if table == "replacement" else 0
        seen = replacement_ids if table == "replacement" else bytearray(N)
        rows = prefix
        batch = {}
        started = clock() if start_time is None else start_time
        previous_ack = mark = started
        for key, v in training(a.dataset, count, offset=prefix):
            if not 0 <= key < N or seen[key]:
                raise ValueError("duplicate ID")
            seen[key] = 1
            rows += 1
            batch[f"key:{key}"] = row(key, v)
            if len(batch) < a.batch and rows < count:
                continue
            if trace_inserts:
                tokens.append(trace_token(batch))
            t = clock()
            try:
                result = call(
                    table + "/batch", {"inserts": batch, "sync_level": "write"}
                )
            except httpx.HTTPError as exc:
                if table == "replacement" and not a.seed_only:
                    # A transport timeout says nothing about commit. Record the
                    # request interval without adding it to acknowledged writes.
                    receipt["unconfirmed_batch"] = {
                        "begin_s": t - started,
                        "end_s": clock() - started,
                        "rows": len(batch),
                        "error": type(exc).__name__,
                    }
                raise
            if result.get("status") != "committed" or result.get("errors"):
                raise RuntimeError("batch errors")
            if table == "replacement" and not a.seed_only:
                ack = clock()
                writes.append((ack - t) * 1000)
                write_intervals.append((t - started, ack - started))
                if (
                    count - prefix > 250000
                    and rows - len(batch) <= count - 250000 < rows
                ):
                    # Start at the last complete batch boundary before the tail.
                    tail_begin = previous_ack
                    tail_rows = count - rows + len(batch)
                previous_ack = ack
                if count - prefix > 250000 and rows == count:
                    receipt["tail_rows"] = tail_rows
                    receipt["tail_rows_per_s"] = tail_rows / (ack - tail_begin)
                receipt["acknowledged"] = rows - prefix
                if rows == count:
                    receipt["ingestion_s"] = ack - started
                    receipt["rows_per_s"] = (count - prefix) / receipt["ingestion_s"]
                if (
                    rows == count
                    or rows - prefix == a.batch
                    or rows // 8192 > (rows - len(batch)) // 8192
                ):
                    witnesses[rows] = (key, v)
                    prior_targets[rows] = target_before_batch
            if table == "replacement" and a.seed_only:
                receipt["acknowledged"] = rows
                if rows == count:
                    receipt["seed_ack_s"] = clock() - started
            batch.clear()
            mark = sample_load(
                mark, rows == count, clock, record_load, table, rows, prefix, started
            )
        if table == "replacement" and a.seed_only:
            (root / "ids.bin").write_bytes(seen)
        return key, v

    port = available_loopback_port()
    native = None
    if getattr(a, "native_macos", False):
        from vdb_macos import NativeServer

        native = NativeServer(root, binary, port, args)
        receipt.pop("container")
        receipt["native_macos"] = native.identity
        save()
    else:
        run_cmd(
            "create",
            "--name",
            name,
            "--cpus=4",
            "--memory=8g",
            "--memory-swap=8g",
            *cap_args,
            "-e",
            "ANTFLY_DB_OPEN_PROFILE=1",
            "--publish",
            f"127.0.0.1:{port}:8080",
            "-v",
            "/data",
            *args,
            "python:3.12-alpine",
            "/antfly",
            "standalone",
            "--host",
            "0.0.0.0",
            "--port",
            "8080",
            "--auth",
            "false",
            "--health",
            "false",
            "--data-dir",
            "/data/db",
        )
    try:
        if seed:
            replacement_ids = restore_seed(a.snapshot, seed, name, N)
        if not native:
            run_cmd("cp", str(binary), name + ":/antfly")
        start()
        if disk:
            receipt["read_cap"] = {"initial": read_cap(name, disk, rate)}
        wait(lambda: call("") is not None, 60)
        for table in () if seed else TABLES:
            call(
                table,
                {
                    "num_shards": 1,
                    "schema": {
                        "default_type": "row",
                        "document_schemas": {
                            "row": {
                                "schema": {
                                    "type": "object",
                                    "additionalProperties": True,
                                    "properties": {
                                        "body": {
                                            "type": "string",
                                            "x-antfly-types": ["text"],
                                        },
                                        "cohort": {
                                            "type": "string",
                                            "x-antfly-types": ["keyword"],
                                        },
                                    },
                                }
                            }
                        },
                    },
                },
            )
            call(
                table + "/indexes/vec",
                {
                    "name": "vec",
                    "type": "embeddings",
                    "external": True,
                    "dimension": D,
                    **({"quantization_bits": 4} if a.seed_only else {}),
                    "distance_metric": "cosine",
                },
            )
            wait(lambda table=table: ready(table, 0), 120)
        if seed:
            witness = seed["serve_witness"]
            wait(lambda: ready("replacement", offset), 1800)
            if not lexical("replacement", seed["last_id"]):
                raise ValueError("snapshot lexical witness")
        else:
            witness, _ = load("serve", a.preload)
        wait(lambda: ready("serve", a.preload), 1800)
        if not lexical("serve", witness):
            raise ValueError("lexical preload")
        expected = [search("serve", vec) for vec, _ in q[:32]]
        receipt["ordered_sha256"] = hashlib.sha256(
            json.dumps(expected).encode()
        ).hexdigest()
        if a.seed_only:
            started = clock()
            last, packed = load("replacement", a.rows, started)
            wait_for_seed(
                receipt,
                lambda: ready("replacement", a.rows),
                lambda: record_load("replacement", a.rows, 0, started, draining=True),
                load_started=started,
            )
            if not lexical("replacement", last) or last not in search(
                "replacement", packed
            ):
                raise ValueError("snapshot replacement witness")
            stop()
            create_seed(root, receipt, witness, last)
            return
        if seed and receipt["ordered_sha256"] != seed["ordered_sha256"]:
            raise ValueError("snapshot ordered serving rankings changed")
        receipt["warm_before"] = warm()
        if getattr(a, "scan_interference", False):
            receipt["diagnostic_only"] = True
            receipt["scan_waves"] = scan_interference(
                serve,
                samples,
                lambda observation: search(
                    "replacement", q[0][0], 10, observation=observation
                ),
                sample,
            )
            if disk:
                receipt["read_cap"]["pre_restart"] = read_cap(name, disk, rate)
            if not ready("replacement", offset) or not ready("serve", a.preload):
                raise ValueError("restored indexes lost readiness")
            stop()
            return
        target_before_batch = status("replacement").get("dense_replay_target_sequence")
        if track:
            lifecycle = receipt["posting_lifecycle"]
            lifecycle["initial"] = retirement.inventory(run_cmd, name)
        receipt["baseline"] = sample()
        if getattr(a, "async_witness", False):
            witness_lane = WitnessLane()
            receipt["async_witness"] = True
        scheduler = ThreadPoolExecutor(max_workers=1)
        t = clock()
        worker = scheduler.submit(serve, t)
        try:
            if trace_inserts:
                load("replacement", offset + trace_inserts, t)
                return
            last, packed = load("replacement", a.rows, t)
            last_sample = 0

            def caught_up():
                nonlocal last_sample
                done = ready("replacement", a.rows)
                if done:
                    receipt["catchup_s"] = clock() - t - receipt["ingestion_s"]
                if done or clock() - last_sample >= 30:
                    last_sample = clock()
                    rec = {
                        "table": "replacement",
                        "phase": "drain",
                        "rows": a.rows,
                        "elapsed": clock() - t,
                    }
                    rec["dense"] = observe(
                        rec, t, "dense", lambda: status("replacement")
                    )
                    rec["serving"] = observe(rec, t, "serving", lambda: status("serve"))
                    rec["text"] = observe(
                        rec,
                        t,
                        "text",
                        lambda: call("replacement/indexes/full_text_index_v0")[
                            "status"
                        ],
                    )
                    rec["system"] = observe(rec, t, "system", sample)
                    if replay_probe:
                        rec["drain_ready"] = done
                    record(rec, t)
                    print(
                        "drain",
                        rec["dense"].get("total_indexed"),
                        rec["text"].get("total_indexed"),
                        flush=True,
                    )
                    if (
                        min(shutil.disk_usage(root).free, rec["system"]["disk_free"])
                        < 18 * 2**30
                    ):
                        raise OSError("disk reserve")
                if not done:
                    time.sleep(0.9)
                return done

            wait_for_drain(receipt, caught_up, REPLAY_DRAIN_S if replay_probe else 7200)
        finally:
            ended = clock()
            stop_read.set()
            if "unconfirmed_batch" in receipt:
                receipt["failure_observation"] = failure_observation(sample, t)
                # A failed write can be followed by another full request
                # timeout while the scheduler drains outstanding searches.
                # Preserve the unknown outcome before joining those readers.
                if len(write_intervals) > write_cursor:
                    receipt["last_write_window"] = write_window(
                        write_intervals, write_cursor
                    )
                try:
                    save()
                except OSError as exc:
                    receipt["failure_save_error"] = type(exc).__name__
            scheduler.shutdown(wait=True)
            measured_end = clock()
            receipt["writes_ms"] = summary(writes)
            receipt["measured_read_rate"] = sum("ms" in s for s in samples) / (
                measured_end - t
            )
            (root / "writes_ms.json").write_text(json.dumps(writes))
            (root / "write_intervals_s.json").write_text(json.dumps(write_intervals))
            receipt["timed_write_intervals"] = True
            (root / "reads.json").write_text(json.dumps(samples))
            receipt["scheduled_seconds"] = ended - t
            receipt["dispatch_after_cutoff"] = sum(
                s["i"] * 0.5 + s["dispatch_ms"] / 1000 >= ended - t
                for s in samples
                if "dispatch_ms" in s
            )
            if witness_lane is not None:
                joining = clock()
                witness_lane.finish(root / "progress.jsonl")
                receipt["witness_join_s"] = clock() - joining
                receipt["witness_busy_samples"] = witness_lane.busy
            worker.result()
            receipt.update(
                **serving_counts(samples, ended - t),
                serving_phases=serving_phases(
                    samples, receipt.get("ingestion_s", ended - t)
                ),
                search_ms=summary([s["ms"] for s in samples if "ms" in s]),
            )
            save()
        receipt["post_drain_witness"] = final_replacement_check(
            last, packed, a.rows, t, lexical, search
        )
        receipt["before_restart"] = sample()
        receipt["load_and_drain_io"] = device_difference(
            receipt["baseline"], receipt["before_restart"]
        )
        # Shutdown/restart destroys the cgroup. Account for work during
        # warm serving and recall before those counters are lost.
        if track:
            retirement.observe_lifecycle(
                lambda: replacement_boundary(status("replacement"), a.rows),
                lambda: retirement.inventory(run_cmd, name),
                lambda i: search("replacement", q[i][0]),
                sample,
                device_difference,
                save,
                lifecycle,
                digest=ranking_digest,
            )
        validation_start = clock()
        receipt["warm_after"] = warm()
        receipt["serving_status"] = status("serve")
        receipt["replacement_status"] = status("replacement")
        if a.rows == N or oracle:
            before, recall = replacement_recall(
                q,
                search,
                root / "validation.jsonl",
                sample=sample if profile_scans else None,
            )
            if track:
                retirement.check_validation(lifecycle, before)
            receipt.update(recall)
            receipt["replacement_warm"] = replacement_warm(
                q,
                before,
                search,
                status,
                a.rows,
                sample=sample if profile_scans else None,
            )
        if track:
            lifecycle["pre_restart"] = retirement.inventory(run_cmd, name)
        receipt["after_validation"] = sample()
        receipt["validation_s"] = clock() - validation_start
        if disk:
            receipt["read_cap"]["pre_restart"] = read_cap(name, disk, rate)
        stop()
        t = clock()
        start()
        restart = receipt["restart_observations"] = {
            "source_opens": [],
            "node_plans": [],
            "client_ready_s": clock() - t,
            "document": {},
            "index": {},
        }
        wait(
            lambda: (
                call(f"replacement/documents/key:{last}?fields=id").get("id") == last
            ),
            120,
            observations=restart["document"],
        )
        receipt["document_s"] = clock() - t
        wait(lambda: ready("replacement", a.rows), 1800, observations=restart["index"])
        receipt["recovered_ready_s"] = clock() - t
        if not lexical("replacement", last):
            raise ValueError("lost lexical replacement")
        restart["lexical_witness_s"] = clock() - t
        if last not in search("replacement", packed):
            raise ValueError("lost replacement")
        receipt["recovered_query_s"] = clock() - t
        # A fresh cgroup starts at zero. Sample after timing the first
        # witness and before any follow-up reads or recovery audits.
        through_query = sample()
        restart["through_query_devices"] = through_query["devices"]
        if native:
            restart["native_through_query"] = through_query
        restart["device_sample_s"] = clock() - t
        restart["after_witness"] = replacement_boundary(status("replacement"), a.rows)
        restart["after_witness_s"] = clock() - t
        receipt["recovered_witnesses"] = 0
        for key, _ in witnesses.values():
            if call(f"replacement/documents/key:{key}?fields=id").get("id") != key:
                raise ValueError("lost document")
            receipt["recovered_witnesses"] += 1
        if any(
            search("serve", vec) != ids
            for (vec, _), ids in zip(
                validation_pass(q[:32], "restart_serving", root / "validation.jsonl"),
                expected,
                strict=True,
            )
        ):
            raise ValueError("restart ranking")
        if (a.rows == N or oracle) and not a.skip_effort_sweep:
            # Only start after the original restart and ranking measurements.
            save()
            recovered = []
            if replay_probe:
                recovered = [
                    ranking_digest(search("replacement", vec))
                    for vec, _ in validation_pass(
                        q, "restart_probe", root / "validation.jsonl"
                    )
                ]
            else:
                receipt["effort_sample_order"] = "query_v1"
                receipt["effort_sweep"] = effort_sweep(
                    q,
                    search,
                    output=root / "effort.json",
                    recovered=recovered,
                    progress=root / "validation.jsonl",
                )
            (root / "restart-rankings.json").write_text(
                json.dumps({"before": before, "after": recovered})
            )
            receipt["replacement_rankings"] = restart_rankings(
                before, recovered, len(q)
            )
            if not ready("replacement", a.rows):
                raise ValueError("index became unavailable during effort sweep")
            # A WAL tail can remain searchable through shutdown. Measure
            # again after recovery without replacing the original evidence.
            restart["before_repeat_s"] = clock() - t
            receipt["reopened_warm"] = replacement_warm(
                q,
                recovered,
                search,
                status,
                a.rows,
                sample=sample if profile_scans else None,
            )
            restart["after_repeat_s"] = clock() - t
        # Capture deferred reads before the exhaustive audit can dominate I/O.
        through_search = sample()
        restart["through_search_devices"] = through_search["devices"]
        if native:
            restart["native_through_search"] = through_search
        restart["search_sample_s"] = clock() - t
        if track:
            lifecycle["post_restart"] = retirement.inventory(run_cmd, name)
        audit = getattr(a, "recovery_audit", "sample")
        if audit != "sample":
            save()
            hashes = (
                vector_hashes(a.dataset, a.rows, replacement_ids)
                if audit == "vectors"
                else None
            )
            initial = sample()
            began = clock()
            result = recovered_documents(
                client,
                replacement_ids,
                a.rows,
                vectors=hashes,
                progress=root / "validation.jsonl",
            )
            result["elapsed_s"] = clock() - began
            audit_end = sample()
            result["io"] = device_difference(initial, audit_end)
            if native:
                result["native_samples"] = [initial, audit_end]
            receipt["recovery_audit"] = result
            save()
        if disk:
            receipt["read_cap"]["reopened"] = read_cap(name, disk, rate)
        stop()
        if not native:
            restart["database_opens"] = collect_restart_profiles(
                name, restart["node_plans"], restart["source_opens"]
            )
        if replay_probe:
            receipt["probe_finished"] = True
        receipt["verified"] = (
            not replay_probe
            and (not track or not lifecycle["changed"])
            and not receipt["errors"]
            and not receipt["skips"]
            and receipt["arrivals"] > 0
            and not receipt.get("replacement_rankings", {}).get("changed")
        )
    finally:
        if client:
            client.close()
        if native:
            try:
                native.close()
            finally:
                save()
        else:
            if run_cmd("inspect", "-f", "{{.State.Running}}", name) == "true":
                run_cmd("stop", "-t", "120", name)
            save()
            with (root / "server.log").open("w") as f:
                subprocess.run(
                    ["docker", "logs", name],
                    stdout=f,
                    stderr=subprocess.STDOUT,
                    check=True,
                )
        receipt["checkpoints"] = checkpoint_summary(root / "server.log")
        if (root / "progress.jsonl").exists():
            receipt["progress"] = progress_summary(root / "progress.jsonl")
        if trace_inserts:
            try:
                if write_intervals:
                    worst = max(range(len(writes)), key=writes.__getitem__)
                    receipt["slowest_write_trace"] = write_phase_report(
                        root / "server.log", tokens[worst], write_intervals[worst]
                    )
                if failed := receipt.get("unconfirmed_batch"):
                    receipt["unconfirmed_write_trace"] = write_phase_report(
                        root / "server.log",
                        tokens[-1],
                        (failed["begin_s"], failed["end_s"]),
                    )
                if write_intervals and (root / "progress.jsonl").exists():
                    receipt["probe_write_trace"] = probe_phase_report(
                        root, tokens, write_intervals
                    )
            except (OSError, ValueError) as exc:
                receipt["trace_error"] = type(exc).__name__
        receipt["complete"] = receipt.get("verified", False)
        save()


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ("dataset", "binary", "output"):
        p.add_argument("--" + arg, type=Path, required=True)
    p.add_argument(
        "--prior-linux-defaults",
        action="store_true",
        help="Pin every arm, including shipping, to the pre-rollout Linux storage defaults",
    )
    p.add_argument(
        "--arm",
        choices=[
            "shipping",
            "candidate",
            "incremental",
            *POLICY_FLAGS,
            "adaptive_protected",
            *PROTECTED_ARMS,
            *REFILL_ARMS,
            *EXACT_ARMS,
        ],
        required=True,
    )
    p.add_argument(
        "--native-macos",
        action="store_true",
        help="Run an uncapped native standalone process on loopback using fresh local storage.",
    )
    p.add_argument(
        "--posting-lifecycle",
        action="store_true",
        help="Observe bounded checkpoint retirement before validation on Linux",
    )
    p.add_argument("--rows", type=int, default=N)
    p.add_argument("--preload", type=int, default=65536)
    p.add_argument("--prefix-oracle", type=Path)
    p.add_argument("--batch", type=int, default=128)
    p.add_argument("--skip-effort-sweep", action="store_true")
    p.add_argument(
        "--replay-probe",
        action="store_true",
        help="Diagnostic only. Measure 16K or 32K inserts through drain and restart on the 1M seed.",
    )
    p.add_argument(
        "--recovery-audit",
        choices=("sample", "documents", "vectors"),
        default="sample",
        help="Verify every replacement document and optionally each float32 embedding after the timed lifecycle.",
    )
    p.add_argument(
        "--async-witness",
        action="store_true",
        help="Probe the replacement independently with at most one outstanding witness",
    )
    p.add_argument(
        "--profile-scans",
        action="store_true",
        help="Diagnostic only. Profile serving, replacement witnesses and warm passes with guest I/O samples.",
    )
    p.add_argument(
        "--read-iops-device",
        help="Limit the Docker guest data disk (e.g. /dev/vdb) to the selected read IOPS",
    )
    p.add_argument(
        "--read-iops",
        type=int,
        choices=READ_IOPS,
        help="Guest data disk read IOPS cap (default 300 with --read-iops-device)",
    )
    p.add_argument(
        "--scan-interference",
        action="store_true",
        help="Diagnostic only. Serve three waves on a restored 1M snapshot without inserting rows.",
    )
    p.add_argument(
        "--trace-inserts",
        type=int,
        help="Diagnostic only. Stop after this many incremental rows and trace the slowest write.",
    )
    snapshots = p.add_mutually_exclusive_group()
    snapshots.add_argument("--seed-only", action="store_true")
    snapshots.add_argument("--snapshot", type=Path)
    p.add_argument(
        "--quiet-drain",
        action="store_true",
        help="Short replay only. Suppress intermediate replacement witnesses during catch-up.",
    )
    a = p.parse_args(argv)
    if a.posting_lifecycle and (
        not a.snapshot
        or a.replay_probe
        or a.scan_interference
        or a.skip_effort_sweep
        or a.trace_inserts is not None
    ):
        p.error(
            "posting lifecycle requires a seeded prefix comparison with restart rankings"
        )
    if a.read_iops is not None and not a.read_iops_device:
        p.error("--read-iops requires --read-iops-device")
    if a.prior_linux_defaults and (
        a.native_macos or a.scan_interference or a.replay_probe or a.trace_inserts
    ):
        p.error("--prior-linux-defaults requires a Linux ingestion comparison")
    if a.native_macos and (
        a.snapshot
        or a.seed_only
        or a.read_iops_device
        or a.scan_interference
        or a.replay_probe
        or a.trace_inserts is not None
    ):
        p.error(
            "native macOS requires fresh storage without VM limits or snapshot diagnostics"
        )
    if a.quiet_drain and not a.replay_probe:
        p.error("quiet drain requires --replay-probe")
    if a.recovery_audit != "sample" and (a.seed_only or a.scan_interference):
        p.error("recovery audits require a restart trial")
    if a.seed_only and (a.rows != 1_000_000 or a.arm != "shipping" or a.prefix_oracle):
        p.error("build a shipping seed with --rows 1000000 and no oracle")
    if a.scan_interference:
        if (
            not a.snapshot
            or a.replay_probe
            or a.rows != 1_000_000
            or a.prefix_oracle
            or a.arm not in (*SCAN_ARMS, *PROTECTED_ARMS, *REFILL_ARMS, *EXACT_ARMS)
        ):
            p.error(
                "scan interference requires --snapshot, --rows 1000000, no oracle and a scan policy"
            )
        a.profile_scans = True
    elif a.arm in (*PROTECTED_ARMS, *REFILL_ARMS, *EXACT_ARMS):
        p.error("storage controls require --scan-interference")
    elif a.replay_probe:
        if (
            not a.snapshot
            or a.rows not in REPLAY_ROWS
            or not a.prefix_oracle
            or not a.read_iops_device
            or not a.async_witness
            or a.trace_inserts is not None
            or a.skip_effort_sweep
            or a.recovery_audit != "sample"
            or a.batch != 128
        ):
            p.error(
                "replay probes require a capped async snapshot, 128-row batches, --rows 1016384 or 1032768 and the corresponding prefix oracle"
            )
    elif a.snapshot and (a.rows != 1_250_000 or not a.prefix_oracle):
        p.error("snapshot trials require --rows 1250000 and a prefix oracle")
    if not (100 <= a.rows <= N and 100 <= a.preload <= N and a.batch > 0):
        p.error("invalid size")
    if a.trace_inserts is not None and (
        not a.snapshot
        or a.scan_interference
        or not a.async_witness
        or a.recovery_audit != "sample"
        or not 0 < a.trace_inserts <= 32768
        or a.trace_inserts % a.batch
        or not a.read_iops_device
    ):
        p.error(
            "write tracing requires a capped async snapshot and whole insert batches without a recovery audit"
        )
    return a


if __name__ == "__main__":
    run(parse_args())
