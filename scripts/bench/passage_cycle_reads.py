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

"""Linux device read attribution for the isolated synthetic memory-cycle fixture.

Run capture in the dedicated guest while a disposable Docker volume is alive.
Run summary next to the fixture. Keep timing data there. Only aggregate
counts, sizes and discrepancies belong in shared reports.
"""

import argparse
import bisect
import collections
import contextlib
import json
import os
import re
import stat
import struct
import time
import uuid
from itertools import pairwise
from pathlib import Path

from passage_posting_residency import page_ranges

HEADER = struct.Struct("=QQIIII")
EXTENT = struct.Struct("=QQQQQIIII")
ISSUE = re.compile(
    r"(\d+)\.(\d{1,9}):\s+block_rq_issue:\s+(\d+,\d+)\s+R\S*\s+"
    r"\d+\s+\([^)]*\)\s+(\d+) \+ (\d+)"
)
CLASSES = {
    ".afps": "postings",
    ".afvb": "vector_blocks",
    ".afvmeta": "vector_metadata",
    ".afvw": "vector_wal",
    ".tbl": "lsm_tables",
    ".seg": "text_segments",
}
UNKNOWN = "unclassified"


def mappings(fd, offset):
    import fcntl

    # No FIEMAP_FLAG_SYNC. Delayed allocation, unwritten and shared
    # extents cannot establish unique ownership of a device request.
    start = 0
    while True:
        data = bytearray(HEADER.size + EXTENT.size * 256)
        HEADER.pack_into(data, 0, start, (1 << 64) - 1 - start, 0, 0, 256, 0)
        fcntl.ioctl(fd, 0xC020660B, data, True)
        count = HEADER.unpack_from(data)[3]
        if not count:
            return
        for i in range(count):
            entry = EXTENT.unpack_from(data, HEADER.size + EXTENT.size * i)
            logical, physical, length = entry[:3]
            if logical + length <= start:
                raise ValueError("non-advancing FIEMAP")
            start = logical + length
            if entry[5] & ~1 or physical % 512 or length % 512:
                continue
            first = offset + physical // 512
            yield first, first + length // 512, logical
        if entry[5] & 1:
            return


def snapshot(root, device, offset, held):
    start = time.monotonic_ns()
    spans = set()
    for _, _, files, directory in os.fwalk(root, follow_symlinks=False):
        for name in files:
            with contextlib.suppress(FileNotFoundError):
                info = os.stat(name, dir_fd=directory, follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode) or not info.st_size:
                    continue
                flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
                fd = os.open(name, flags, dir_fd=directory)
                try:
                    info = os.fstat(fd)
                    if info.st_dev != device or not stat.S_ISREG(info.st_mode):
                        continue
                    label = CLASSES.get(Path(name).suffix, "other")
                    identity = (
                        info.st_ino,
                        info.st_size,
                        info.st_mtime_ns,
                        info.st_ctime_ns,
                    )
                    if (
                        label == "postings"
                        and identity not in held
                        and len(held) < 64
                        and info.st_size <= 128 * 1024**2
                    ):
                        held[identity] = os.fdopen(os.dup(fd), "rb")
                    for lo, hi, logical in mappings(fd, offset):
                        spans.add((lo, hi, label, logical, identity))
                finally:
                    os.close(fd)
    return start, time.monotonic_ns(), frozenset(spans)


def posting_families(held):
    # Read the checksummed directory only after the run. The volume may
    # already be unlinked. Reject a changed file or unfinished generation.
    families = {}
    for identity, handle in held.items():
        info = os.fstat(handle.fileno())
        if identity[:3] != (info.st_ino, info.st_size, info.st_mtime_ns):
            continue
        try:
            families[identity] = page_ranges(handle, info.st_size, 4096)
        except (ValueError, OSError, struct.error):
            continue
    return families


def family_at(ranges, start, size):
    first = start // 4096
    last = (start + size - 1) // 4096
    for kind, lo, hi in ranges:
        if lo <= first < hi:
            return kind if last < hi else "mixed"
    return "unknown"


def classify(events, snapshots, families):
    """Use the last completed walk and next not-yet-started walk per read."""
    starts = [sample[0] for sample in snapshots]
    ends = [sample[1] for sample in snapshots]
    cached = None
    for ns, sector, size in sorted(events):
        i = bisect.bisect_right(ends, ns) - 1
        j = bisect.bisect_left(starts, ns)
        label = UNKNOWN
        if 0 <= i < j < len(snapshots):
            if (i, j) != cached:
                stable = sorted(snapshots[i][2] & snapshots[j][2])
                if any(a[1] > b[0] for a, b in pairwise(stable)):
                    raise ValueError("overlapping extents")
                lows = [s[0] for s in stable]
                cached = i, j
            k = bisect.bisect_right(lows, sector) - 1
            if k >= 0 and sector + size <= stable[k][1]:
                lo, _, label, logical, identity = stable[k]
                if label == "postings":
                    family = family_at(
                        families.get(identity, ()),
                        logical + (sector - lo) * 512,
                        size * 512,
                    )
                    label += "/" + family
                elif label == "lsm_tables":
                    # Keep timestamps in the guest with the issue trace. Both
                    # extent walks agree on the inode, length, mtime and ctime.
                    label += f"@{identity[2]}"
        yield ns, label, size * 512


def event(line, disk):
    match = ISSUE.search(line)
    if not match or match[3] != disk or not int(match[5]):
        raise ValueError("unexpected block request")
    ns = int(match[1]) * 10**9 + int(match[2].ljust(9, "0"))
    return ns, int(match[4]), int(match[5])


def clock_pair():
    # Estimate the realtime offset of the guest's monotonic trace clock.
    before = time.monotonic_ns()
    wall = time.time_ns()
    after = time.monotonic_ns()
    if after - before > 1_000_000:
        raise ValueError("uncertain clock sample")
    return after, wall - (before + after) // 2


def capture(volume, seconds):
    held = {}
    try:
        return sample(volume, seconds, held)
    finally:
        for handle in held.values():
            handle.close()


def sample(volume, seconds, held):
    if not re.fullmatch("[a-f0-9]{64}", volume) or not 1 <= seconds <= 90:
        raise ValueError("expected disposable volume and bounded duration")
    root = Path("/var/lib/docker/volumes") / volume / "_data"
    if root.resolve(strict=True) != root:
        raise ValueError("unexpected volume path")
    device = root.stat().st_dev
    block = Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}")
    offset = 0
    if (block / "partition").exists():
        offset = int((block / "start").read_text())
        block = block.resolve().parent
    major, minor = map(int, (block / "dev").read_text().split(":"))
    trace = Path("/sys/kernel/tracing/instances") / ("afcycle-" + uuid.uuid4().hex)
    switch = trace / "tracing_on"
    request = trace / "events/block/block_rq_issue"
    snapshots = []
    events = []
    trace.mkdir()
    try:
        switch.write_text("0")
        (trace / "trace_clock").write_text("mono")
        (trace / "buffer_size_kb").write_text("4096")
        (request / "filter").write_text(
            f'dev == {(major << 20) | minor} && rwbs ~ "R*"'
        )
        (request / "enable").write_text("1")
        switch.write_text("1")
        start, a = clock_pair()
        while time.monotonic_ns() - start < seconds * 10**9:
            if not root.exists():
                break
            snapshots.append(snapshot(root, device, offset, held))
            time.sleep(0.2)
        end, b = clock_pair()
        switch.write_text("0")
        if len(snapshots) < 2:
            raise ValueError("incomplete extent snapshots")
        if abs(b - a) > 2_000_000:
            raise ValueError("guest clock shifted")
        for stats in trace.glob("per_cpu/cpu*/stats"):
            if any(
                int(v)
                for v in re.findall(
                    r"(?m)^(?:overrun|dropped events):\s*(\d+)", stats.read_text()
                )
            ):
                raise RuntimeError("trace overflow")
        with (trace / "trace").open() as stream:
            for line in stream:
                if "block_rq_issue:" in line:
                    events.append(event(line, f"{major},{minor}"))
    finally:
        try:
            switch.write_text("0")
            (request / "enable").write_text("0")
        finally:
            trace.rmdir()
    families = posting_families(held)
    return {
        "start_ns": start + a,
        "end_ns": end + b,
        "drift_ns": b - a,
        "samples": len(snapshots),
        "reads": [
            (ns + a + (ns - start) * (b - a) // (end - start), label, size)
            for ns, label, size in classify(events, snapshots, families)
        ],
    }


def summarize(data, intervals):
    if not intervals or data["samples"] < 2 or abs(data["drift_ns"]) > 2_000_000:
        raise ValueError("missing intervals or unstable clock")
    result = {}
    previous = 0
    first = next(iter(intervals.values()))["start_unix_ns"]
    for phase, span in intervals.items():
        start, end = span["start_unix_ns"], span["end_unix_ns"]
        if not previous <= start < end <= data["end_ns"]:
            raise ValueError("incomplete or overlapping trace window")
        previous = end
        if not span.get("device"):
            raise ValueError("missing cgroup I/O counters")
        if start < data["start_ns"]:
            # The optional catch-up timeline can start before the sampler
            # attaches. Never compare a partial trace to a full interval.
            if phase not in ("update", "ack_sample", "full_index"):
                raise ValueError("incomplete or overlapping trace window")
            result[phase] = {"status": "capture_started_late"}
            continue
        counts = collections.Counter()
        sizes = collections.Counter()
        pages = collections.Counter()
        table_writes = collections.Counter()
        for ns, label, size in data["reads"]:
            modified = None
            if label.startswith("lsm_tables@"):
                if not re.fullmatch(r"lsm_tables@[0-9]{1,20}", label):
                    raise ValueError("invalid table timestamp")
                label, timestamp = label.split("@")
                modified = int(timestamp)
            if (
                label not in (*CLASSES.values(), UNKNOWN, "other")
                and not re.fullmatch(
                    r"postings/(?:base|centroids|vector_directory|quantized|row_chunk|other|index|mixed|padding|unknown)",
                    label,
                )
            ) or size <= 0:
                raise ValueError("unexpected file class or request size")
            if start <= ns < end:
                counts[label] += 1
                sizes[label] += size
                if size == 4096:
                    pages[label] += 1
                if modified is not None:
                    # Filesystem mtime is approximate. Do not interpret it
                    # as publication time or a per-thread attribution.
                    period = "before_intervals" if modified < first else "gap"
                    for name, window in intervals.items():
                        if window["start_unix_ns"] <= modified < window["end_unix_ns"]:
                            period = name
                            break
                    table_writes[period if modified <= ns else "uncertain"] += 1
        result[phase] = {
            "reads": dict(counts),
            "read_bytes": dict(sizes),
            "read_4k": dict(pages),
            "request_delta": counts.total() - span["device"]["reads"],
            "byte_delta": sizes.total() - span["device"]["bytes"],
        }
        if table_writes:
            result[phase]["table_reads_by_mtime"] = dict(table_writes)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    sample_args = actions.add_parser("capture")
    sample_args.add_argument("volume")
    sample_args.add_argument("--seconds", type=int, default=60)
    report_args = actions.add_parser("summary")
    report_args.add_argument("capture", type=Path)
    report_args.add_argument("fixture_log", type=Path)
    report_args.add_argument("--rows", type=int, default=66560)
    report_args.add_argument("--queries", type=int, default=96)
    args = parser.parse_args()
    if args.action == "capture":
        print(json.dumps(capture(args.volume, args.seconds)))
    else:
        from passage_memory_cycles import transition_summary

        lines = args.fixture_log.read_text().splitlines()
        tr = transition_summary(lines, args.queries, False, interleaved_rows=args.rows)
        data = json.loads(args.capture.read_text())
        print(json.dumps(summarize(data, tr["intervals"]), indent=2))


if __name__ == "__main__":
    main()
