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

"""Bounded measurements for concurrent tenant conversion and owner changes."""

import math
import os
import sys
from collections import Counter
from pathlib import Path


def process_reader(pid):
    """Sample only a fixture child. Process write counters include background IO."""
    if sys.platform == "darwin":
        import ctypes

        class Usage(ctypes.Structure):
            # Darwin rusage_info_v2 ends in diskio_bytesread and diskio_byteswritten.
            _fields_ = [
                ("uuid", ctypes.c_uint8 * 16),
                ("counters", ctypes.c_uint64 * 18),
            ]

        lib = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        lib.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]

        def sample():
            u = Usage()
            if lib.proc_pid_rusage(pid, 2, ctypes.byref(u)) != 0:
                raise OSError(ctypes.get_errno(), "proc_pid_rusage")
            return u.counters[6], u.counters[17]

        return sample
    if sys.platform == "linux":
        root = Path(f"/proc/{pid}")
        page = os.sysconf("SC_PAGESIZE")

        def sample():
            rss = int((root / "statm").read_text().split()[1]) * page
            io = dict(
                line.split(":", 1) for line in (root / "io").read_text().splitlines()
            )
            return rss, int(io["write_bytes"])

        return sample
    raise RuntimeError("migration process accounting requires Darwin or Linux")


class Latencies:
    """Fixed bins, rounded up to the next quarter millisecond below 1 second."""

    def __init__(self):
        self.n = 0
        self.hist = Counter()

    def add(self, ms):
        if not math.isfinite(ms) or ms < 0 or ms > 120000:
            raise ValueError("invalid request duration")
        bucket = (
            max(1, math.ceil(ms * 4))
            if ms <= 1000
            else 4000 + math.ceil((ms - 1000) / 100)
        )
        self.hist[bucket] += 1
        self.n += 1

    def p99(self):
        target = math.ceil(self.n * 0.99)
        for bucket in sorted(self.hist):
            target -= self.hist[bucket]
            if target <= 0:
                return bucket / 4 if bucket <= 4000 else 1000 + (bucket - 4000) * 100
        raise ValueError("no requests")


class MigrationSample:
    def __init__(self, readers):
        self.readers = readers
        self.hot = Latencies()
        self.other = Latencies()
        self.plans = Counter()
        self.hot_indexed = 0
        self.retry = 0
        self.recall = 1.0
        self.peak = 0
        self.start_rss, self.start_writes = self.sample()

    def sample(self):
        memory, written = zip(*(read() for read in self.readers), strict=True)
        total = sum(memory)
        self.peak = max(self.peak, total)
        return total, sum(written)

    def record(self, tenant, response, ms):
        stats = response["index_stats"]
        recall = float(stats["recall_at_k"])
        hits = response["responses"][0]["hits"]["hits"]
        # The fixture contains exactly one [1,0] vector per tenant. An
        # empty or foreign result must fail even if a plan claims full recall.
        if recall != 1 or [hit["_source"]["label"] for hit in hits] != [tenant]:
            raise AssertionError(f"incorrect authorized top result for {tenant}")
        self.recall = min(self.recall, recall)
        self.plans[stats["plan"]] += 1
        if tenant == "t0" and stats["plan"] in ("angular", "hbc"):
            self.hot_indexed += 1
        (self.hot if tenant == "t0" else self.other).add(ms)

    def finish(self, elapsed, baseline=None):
        rss, written = self.sample()
        if elapsed <= 0 or written < self.start_writes:
            raise ValueError("invalid sampling interval")
        p99 = self.other.p99()
        reads = self.hot.n + self.other.n
        return {
            "seconds": elapsed,
            "reads": reads,
            "hot_reads": self.hot.n,
            "hot_indexed_reads": self.hot_indexed,
            "other_reads": self.other.n,
            "qps": reads / elapsed,
            "hot_p99_ms": self.hot.p99(),
            "other_p99_ms": p99,
            "other_p99_ratio": p99 / baseline["other_p99_ms"] if baseline else 1.0,
            "retry_responses": self.retry,
            "min_recall_at_1": self.recall,
            "plans": dict(self.plans),
            "peak_rss_bytes": self.peak,
            "end_rss_bytes": rss,
            "rss_growth_bytes": self.peak - self.start_rss,
            "written_bytes": written - self.start_writes,
        }


FOLD_COUNTERS = {
    "raft_checkpoint_records",
    "raft_checkpoint_size",
    "raft_checkpoint_time",
    "raft_checkpoint_snapshot",
    "raft_checkpoint_flush",
    "raft_retained_bytes",
    "raft_retained_entries",
    "raft_replay_ns",
    "raft_replay_bytes",
    "raft_folded_records",
    "raft_incremental_syncs",
}

COUNTERS = FOLD_COUNTERS | {
    "raft_bytes",
    "raft_checkpoint_bytes",
    "quepaxa_bytes",
    "wal_payload_bytes",
    "lsm_wal_bytes",
    "flush_bytes",
    "compaction_bytes",
    "manifest_bytes",
    "posting_bytes",
    "ticket_bytes",
    "mapped_bytes",
    "pages",
    "reduced_pages",
    "throttled",
    "retries",
    "rows",
}


def counter_delta(before, after, *, legacy=False):
    """Reject node-local resets before aggregating. Layers overlap."""
    if not before or before.keys() != after.keys():
        raise ValueError("maintenance process set changed")
    # Only the explicit pre-instrumentation control can omit the entire
    # fold family. Never synthesize zeroes or accept a partial rollout.
    fields = COUNTERS - FOLD_COUNTERS if legacy else COUNTERS
    delta = dict.fromkeys(fields, 0)
    for node, start in before.items():
        end = after[node]
        for sample in (start, end):
            if sample.keys() != fields or any(
                type(n) is not int or n < 0 for n in sample.values()
            ):
                raise ValueError("invalid maintenance sample")
        for field in fields:
            if end[field] < start[field]:
                raise ValueError("maintenance counter reset")
            delta[field] += end[field] - start[field]
    return delta


def check_limits(report, limits):
    """Always check correctness. Hardware-specific thresholds are opt-in."""
    for metric, limit in limits.items():
        if (
            metric
            not in {
                "min_qps",
                "min_moves_per_second",
                *("max_" + field for field in COUNTERS),
                "max_other_p99_ratio",
                "max_peak_rss_bytes",
                "max_rss_growth_bytes",
                "max_write_amplification",
                "max_retry_responses",
            }
            or not math.isfinite(limit)
            or limit < 0
        ):
            raise ValueError("invalid limit " + metric)
        if metric == "min_moves_per_second":
            if report["moves_per_second"] < limit:
                raise AssertionError(metric)
            continue
        if metric[4:] in COUNTERS:
            if report["counters"][metric[4:]] > limit:
                raise AssertionError(metric)
            continue
        if metric == "max_write_amplification":
            if (
                report["write_amplification"] is None
                or report["write_amplification"] > limit
            ):
                raise AssertionError(metric)
            continue
        for name, run in report["phases"].items():
            breached = (
                run["qps"] < limit if metric == "min_qps" else run[metric[4:]] > limit
            )
            if breached:
                raise AssertionError(f"{name} violated {metric}")
