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

"""Sample page changes around the Linux memory-cycle fixture's first idle pass.

This is a diagnostic run. Sampling can overlap the following warm pass.
File contents, paths and inode numbers stay out of the report.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import ctypes
import json
import mmap
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Event
import time

from passage_posting_residency import LOW_BIT, page_ranges


def _identity(stat):
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns


def sample(root, *, classify=False):
    page = os.sysconf("SC_PAGESIZE")
    mincore = ctypes.CDLL(None, use_errno=True).mincore
    mincore.argtypes = (
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_ubyte),
    )
    mincore.restype = ctypes.c_int
    start = time.time_ns()
    entries = {}
    segments = []
    for path in root.rglob("*"):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            with path.open("rb") as f:
                stat = os.fstat(f.fileno())
                if not stat.st_size:
                    continue
                if stat.st_uid != os.geteuid():
                    raise ValueError("mincore needs files owned by the benchmark user")
                key = _identity(stat)
                n = (stat.st_size + page - 1) // page
                bits = (ctypes.c_ubyte * n)()
                with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_COPY) as mapping:
                    addr = ctypes.addressof(ctypes.c_char.from_buffer(mapping))
                    if mincore(addr, len(mapping), bits):
                        raise OSError(ctypes.get_errno(), "mincore")
                if key != _identity(os.fstat(f.fileno())):
                    raise ValueError("fixture file changed during sample")
                group = path.suffix
                if group not in (".afps", ".afvb", ".afvmeta", ".afvw", ".tbl", ".seg"):
                    group = "other"
                entries[key] = group, bytes(bits).translate(LOW_BIT)
                if classify and group == ".afps":
                    segments.append((path, key))
        except FileNotFoundError:
            # An obsolete run can disappear before it is opened.
            continue
    end = time.time_ns()
    # Classify only after BOTH snapshots. Reading the directory earlier
    # would warm the very pages the benchmark is measuring.
    families = {}
    for path, key in segments:
        with path.open("rb") as f:
            if _identity(os.fstat(f.fileno())) != key:
                raise ValueError("posting generation changed before classification")
            families[key] = page_ranges(f, key[2], page)
    return start, end, entries, families


def changes(before, after, interval):
    start, end, left, _ = before
    later, finish, right, families = after
    if not (
        start
        <= end
        < interval["start_unix_ns"]
        <= interval["end_unix_ns"]
        <= later
        <= finish
    ):
        raise ValueError("samples did not bracket the post-idle search")
    groups = {}
    owners = {}

    def add(output, name, old, new):
        item = output.setdefault(name, dict(pages=0, initial=0, gained=0, lost=0))
        item["pages"] += len(old)
        item["initial"] += old.count(1)
        for a, b in zip(old, new, strict=True):
            if a != b:
                item["gained" if b else "lost"] += 1

    for key in left.keys() & right.keys():
        name, prev = left[key]
        _, curr = right[key]
        add(groups, name, prev, curr)
        for owner, first, last in families.get(key, ()):
            add(owners, owner, prev[first:last], curr[first:last])
    if not owners:
        raise ValueError("no shared immutable posting generation")
    return dict(
        groups=groups,
        owners=owners,
        only_before=sum(len(left[k][1]) for k in left.keys() - right.keys()),
        only_after=sum(len(right[k][1]) for k in right.keys() - left.keys()),
        page_bytes=os.sysconf("SC_PAGESIZE"),
        start=start,
        before=end,
        after=later,
        end=finish,
    )


def run(binary, root, env, delay):
    stop = Event()

    def before():
        if stop.wait(delay):
            raise ValueError("fixture closed before idle sampling")
        return sample(root)

    first = last = None
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        subprocess.Popen(
            [binary, "--require-no-skips"],
            cwd=root,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        ) as proc,
    ):
        try:
            for line in proc.stdout:
                print(line, end="", flush=True)
                if "memory_cycle {" in line:
                    phase = json.loads(line.split("memory_cycle ", 1)[1])["phase"]
                    if phase == "consolidated":
                        first = pool.submit(before)
                if "memory_interval {" in line:
                    marker = json.loads(line.split("memory_interval ", 1)[1])
                    if marker["phase"] == "idle":
                        last = sample(root, classify=True)
                        interval = marker
            if proc.wait():
                raise SystemExit("memory-cycle-bench failed")
        finally:
            stop.set()
    if first is None or last is None:
        raise ValueError("missing transition markers")
    return changes(first.result(), last, interval)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--rows", type=int, default=65536)
    parser.add_argument("--queries", type=int, default=128)
    parser.add_argument("--idle-ms", type=int, default=15000)
    args = parser.parse_args()
    if sys.platform != "linux" or not 3000 <= args.idle_ms <= 300000:
        parser.error("requires Linux and 3000–300000 idle milliseconds")
    prefix = "ANTFLY_BENCH_MEMORY_"
    env = {key: val for key, val in os.environ.items() if not key.startswith(prefix)}
    settings = dict(
        ROWS=args.rows,
        CYCLES=1,
        TRANSITION_QUERIES=args.queries,
        IDLE_MS=args.idle_ms,
        FILTERED=1,
        SYNC=1,
        COLLECT=1,
        CHECK_ORDER=1,
        TRUTH=1,
    )
    env.update({prefix + key: str(val) for key, val in settings.items()})
    with tempfile.TemporaryDirectory(dir=".") as directory:
        result = run(args.binary.resolve(), Path(directory), env, args.idle_ms * 0.0008)
    print("file_residency", json.dumps(result))


if __name__ == "__main__":
    main()
