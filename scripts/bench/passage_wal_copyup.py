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

"""Compare first writable open with reopen on disposable Linux WALs.

Seed two empty scratch directories, then use the first as an overlayfs
lowerdir. Probe the mounted overlay and the second (direct) directory.
Never run on database files. A probe appends twice and requires a fresh seed.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
from time import monotonic_ns


def block(index):
    return hashlib.shake_256(str(index).encode()).digest(1 << 20)


def seed(path, size):
    with path.open("xb", buffering=0) as handle:
        for i in range(size):
            if handle.write(block(i)) != 1 << 20:
                raise OSError("short seed")
        os.fsync(handle.fileno())
        os.posix_fadvise(handle.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def probe(path, size, arm):
    expected = size << 20
    data = bytes(32 * 768 * 4)
    for turn in range(2):
        start = monotonic_ns()
        fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW)
        opened = monotonic_ns()
        try:
            if os.fstat(fd).st_size != expected or os.lseek(fd, 0, 2) != expected:
                raise ValueError("unexpected WAL size")
            positioned = monotonic_ns()
            if os.write(fd, data) != len(data):
                raise OSError("short append")
            written = monotonic_ns()
            os.fsync(fd)
            synced = monotonic_ns()
        finally:
            os.close(fd)
        expected += len(data)
        print(
            json.dumps(
                dict(
                    arm=arm,
                    mib=size,
                    turn=turn,
                    open_us=(opened - start) // 1000,
                    stat_seek_us=(positioned - opened) // 1000,
                    write_us=(written - positioned) // 1000,
                    sync_us=(synced - written) // 1000,
                )
            ),
            flush=True,
        )
    with path.open("rb") as handle:
        for i in range(size):
            if handle.read(1 << 20) != block(i):
                raise ValueError("corrupt prefix")
        if handle.read(len(data) * 2 + 1) != data * 2:
            raise ValueError("corrupt suffix")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["seed", "probe"])
    parser.add_argument("overlay", type=Path)
    parser.add_argument("direct", type=Path)
    args = parser.parse_args()
    paths = [(args.overlay, "overlay"), (args.direct, "direct")]
    for i, size in enumerate((0, 8, 24, 64, 64, 24, 8, 0)):
        for directory, arm in paths if i < 4 else reversed(paths):
            path = directory / f"synthetic-wal-{i}.tmp"
            if args.mode == "seed":
                seed(path, size)
            else:
                probe(path, size, arm)


if __name__ == "__main__":
    main()
