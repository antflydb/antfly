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

"""Bounded CPU and thread-state sampling for one local Antfly server."""

import argparse
import ctypes as c
import itertools
import json
import os
import sys
import time
from collections import Counter, deque
from pathlib import Path

LIMIT = 1024


def linux_stat(path):
    # Field 2 can include spaces, parentheses and newlines. Discard it.
    fields = path.read_bytes().rsplit(b") ", 1)[1].split()
    return fields[0], int(fields[19]), int(fields[11]) + int(fields[12])


class Linux:
    def __init__(self, pid):
        self.root = Path("/proc") / str(pid)
        # Some kernels expose a zero delay even while accounting is disabled.
        try:
            self.queue_enabled = (
                Path("/proc/sys/kernel/sched_schedstats").read_text().strip() == "1"
            )
        except OSError:
            self.queue_enabled = False

    def identity(self):
        return linux_stat(self.root / "stat")[1]

    def threads(self):
        states = {b"R": "runnable", b"S": "waiting", b"D": "uninterruptible"}
        with os.scandir(self.root / "task") as entries:
            for entry in itertools.islice(entries, LIMIT + 1):
                path = Path(entry.path)
                try:
                    state, birth, ticks = linux_stat(path / "stat")
                    try:
                        run, delay, _ = map(
                            int, (path / "schedstat").read_bytes().split()
                        )
                    except FileNotFoundError:
                        run = ticks * 10**9 // os.sysconf("SC_CLK_TCK")
                        delay = None
                except (FileNotFoundError, ProcessLookupError):
                    continue
                yield (
                    (entry.name, birth, delay is None),
                    (
                        states.get(state, "other"),
                        run,
                        delay if self.queue_enabled else None,
                    ),
                )


class Darwin:
    def __init__(self, pid):
        self.pid = pid
        self.info = c.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pidinfo
        self.info.argtypes = [c.c_int, c.c_int, c.c_uint64, c.c_void_p, c.c_int]

    def identity(self):
        # sys/proc_info.h proc_bsdinfo ends with the two start time fields.
        data = (c.c_uint64 * 17)()
        if self.info(self.pid, 3, 0, data, c.sizeof(data)) != c.sizeof(data):
            raise OSError(c.get_errno(), "cannot read server start time")
        return tuple(data[-2:])

    def threads(self):
        handles = (c.c_uint64 * (LIMIT + 1))()
        size = self.info(self.pid, 6, 0, handles, c.sizeof(handles))
        if size <= 0 or size % 8:
            raise OSError(c.get_errno(), "cannot list threads")
        states = {1: "runnable", 3: "waiting", 4: "uninterruptible"}
        for handle in handles[: size // 8]:
            data = (c.c_uint64 * 14)()
            if self.info(self.pid, 5, handle, data, c.sizeof(data)) != c.sizeof(data):
                continue  # Thread disappeared.
            # proc_threadinfo user and system nanoseconds, then run state at byte 24.
            yield (
                handle,
                (states.get(data[3] & 0xFFFFFFFF, "other"), data[0] + data[1], None),
            )


def summarize(previous, current):
    states = Counter()
    cpu = delay = paired = delayed = 0
    for key, (state, run, wait) in current.items():
        states[state] += 1
        old = previous.get(key)
        if old is None or run < old[1]:
            continue
        paired += 1
        cpu += run - old[1]
        if wait is not None and old[2] is not None and wait >= old[2]:
            delayed += 1
            delay += wait - old[2]
    return {
        "states": dict(states),
        "paired_threads": paired,
        "thread_cpu_ns": cpu if paired else None,
        "queue_samples": delayed,
        "runqueue_ns": delay if delayed else None,
    }


class IncidentTrigger:
    """Tail a local execution log, retaining no log text or request data."""

    def __init__(self, stream, threshold_ns):
        self.stream = stream
        stream.seek(0, os.SEEK_END)
        self.threshold_ns = threshold_ns
        self.skipping = False

    def poll(self):
        # Limit bytes examined per observation even if writers outpace us.
        for _ in range(32):
            offset = self.stream.tell()
            line = self.stream.readline(8192)
            if not line:
                return False
            if not line.endswith(b"\n"):
                if len(line) == 8192:
                    self.skipping = True
                    continue
                self.stream.seek(offset)
                return False
            if self.skipping:
                self.skipping = False
                continue
            pos = line.find(b'{"event":"slow_operation"')
            if pos < 0:
                continue
            try:
                record = json.loads(line[pos:])
            except (ValueError, RecursionError):
                continue
            duration = record.get("inclusive_wall_ns", record.get("wall_ns"))
            if type(duration) is int and self.threshold_ns <= duration < 2**64:
                return True
        return False


def capture(source, seconds, period_ms, capacity, *, trigger=None, after=0):
    identity = source.identity()
    if not 0 <= after < capacity:
        raise ValueError("post-trigger samples must fit in the history")
    tail = None
    history = deque(maxlen=capacity)
    previous = {}
    started = last = time.monotonic_ns()
    while True:
        try:
            current = dict(source.threads())
            if source.identity() != identity:
                break
        except (ProcessLookupError, FileNotFoundError):
            break
        now = time.monotonic_ns()
        truncated = len(current) > LIMIT
        if truncated:
            current.popitem()
        history.append(
            {
                "event": "thread_sample",
                "unix_ns": time.time_ns(),
                "interval_ns": now - last,
                "truncated": truncated,
                **summarize(previous, current),
            }
        )
        if tail is not None:
            tail -= 1
        elif trigger is not None and trigger.poll():
            history[-1]["incident_observed"] = True
            tail = after
        if tail == 0:
            break
        previous, last = current, now
        remaining = seconds - (now - started) / 1e9
        if remaining <= 0:
            break
        time.sleep(min(remaining, period_ms / 1000))
    return history


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pid", type=int)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--period-ms", type=int, default=100)
    parser.add_argument("--capacity", type=int, default=1200)
    parser.add_argument(
        "--incident-log",
        type=Path,
        help="watch appended slow operations in a local Antfly log",
    )
    parser.add_argument("--trigger-ms", type=int, default=5000)
    parser.add_argument(
        "--after", type=int, help="samples to keep after the first slow event"
    )
    args = parser.parse_args()
    if args.after is not None and args.incident_log is None:
        parser.error("--after requires --incident-log")
    after = min(32, args.capacity // 4) if args.after is None else args.after
    if not 0 <= after < args.capacity or args.trigger_ms <= 0:
        parser.error(
            "require a positive trigger and a post-trigger window smaller than capacity"
        )
    if not 0 < args.pid < 2**31 or not 0 < args.seconds <= 86400:
        parser.error("provide a positive PID and duration of at most one day")
    if not 20 <= args.period_ms <= 60000 or not 1 <= args.capacity <= 10000:
        parser.error("period must be 20–60000 ms and capacity 1–10000")
    source = {"linux": Linux, "darwin": Darwin}.get(sys.platform)
    if source is None:
        parser.error("requires Linux or macOS")
    stream = None
    try:
        trigger = None
        if args.incident_log:
            stream = args.incident_log.open("rb")
            trigger = IncidentTrigger(stream, args.trigger_ms * 1_000_000)
        history = capture(
            source(args.pid),
            args.seconds,
            args.period_ms,
            args.capacity,
            trigger=trigger,
            after=after,
        )
    finally:
        if stream is not None:
            stream.close()
    for sample in history:
        print(json.dumps(sample))


if __name__ == "__main__":
    main()
