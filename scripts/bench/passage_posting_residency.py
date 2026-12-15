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

"""Sample Linux page-cache residency at the frozen Zig DB benchmark's phase markers."""

import argparse
from collections import Counter
from contextlib import ExitStack
import ctypes
import itertools
import json
import mmap
import os
from pathlib import Path
import struct
import subprocess
import sys
import time
import zlib

FOOTER = struct.Struct(">QQIHHI4s")
ENTRY = struct.Struct(">QBQQQI")
FAMILIES = {
    1: "base",
    3: "centroids",
    11: "vector_directory",
    21: "quantized",
    22: "row_chunk",
}
PHASES = ("passage_page_eviction ", "passage_page_open ", "passage_page_io ")
LOW_BIT = bytes(i & 1 for i in range(256))


def posting_index(file, size):
    footer = os.pread(file.fileno(), FOOTER.size, size - FOOTER.size)
    start, count, checksum, version, flags, footer_crc, magic = FOOTER.unpack(footer)
    if (
        magic != b"AFPS"
        or version != 4
        or flags
        or zlib.crc32(footer[:24]) != footer_crc
        or start + count * ENTRY.size != size - FOOTER.size
    ):
        raise ValueError("invalid posting segment footer")
    index = os.pread(file.fileno(), count * ENTRY.size, start)
    if len(index) != count * ENTRY.size or zlib.crc32(index) != checksum:
        raise ValueError("invalid posting index")
    return start, index


def page_ranges(file, size, page):
    start, index = posting_index(file, size)
    owners = [None] * ((size + page - 1) // page)

    def mark(begin, end, kind):
        for i in range(begin // page, (end + page - 1) // page):
            if owners[i] is None:
                owners[i] = kind
            elif owners[i] != kind:
                owners[i] = "mixed"

    mark(start, size, "index")
    for _, kind, _, offset, length, _ in ENTRY.iter_unpack(index):
        if offset + length > start:
            raise ValueError("invalid posting extent")
        if length:
            mark(offset, offset + length, FAMILIES.get(kind, "other"))
    runs = []
    end = 0
    for kind, group in itertools.groupby(owners):
        begin = end
        end += sum(1 for _ in group)
        runs.append((kind or "padding", begin, end))
    return runs


class Segment:
    def __init__(self, path, stack, page):
        with path.open("rb") as f:
            size = os.fstat(f.fileno()).st_size
            self.ranges = page_ranges(f, size, page)
            self.mapping = stack.enter_context(
                mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_COPY)
            )
        self.address = ctypes.addressof(ctypes.c_char.from_buffer(self.mapping))
        self.bits = (ctypes.c_ubyte * ((size + page - 1) // page))()

    def sample(self, mincore, counts):
        if mincore(self.address, len(self.mapping), self.bits):
            raise OSError(ctypes.get_errno(), "mincore")
        resident = bytes(self.bits).translate(LOW_BIT)
        for kind, begin, end in self.ranges:
            counts[kind] += resident.count(1, begin, end)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="Linux mount of the immutable fixture")
    parser.add_argument(
        "command",
        nargs=argparse.REMAINDER,
        help="foreground benchmark command, including any arguments",
    )
    args = parser.parse_args()
    if not args.command or sys.platform != "linux":
        parser.error("requires Linux and a benchmark command")
    page = os.sysconf("SC_PAGESIZE")
    mincore = ctypes.CDLL(None, use_errno=True).mincore
    mincore.argtypes = (
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_ubyte),
    )
    mincore.restype = ctypes.c_int
    phases = []
    with ExitStack() as stack:
        segments = [Segment(p, stack, page) for p in sorted(args.root.rglob("*.afps"))]
        if not segments:
            raise ValueError("no posting segments")
        capacity = Counter()
        for seg in segments:
            for kind, begin, end in seg.ranges:
                capacity[kind] += end - begin
        print(
            "residency",
            json.dumps(
                dict(segments=len(segments), page_size=page, total_pages=capacity)
            ),
            flush=True,
        )
        with subprocess.Popen(
            args.command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        ) as proc:
            for line in proc.stdout:
                print(line, end="", flush=True)
                for marker in PHASES:
                    if marker in line:
                        start = time.monotonic_ns()
                        pages = Counter()
                        for seg in segments:
                            seg.sample(mincore, pages)
                        warm = "warm=true" in line
                        phases.append((marker, warm))
                        print(
                            "residency",
                            json.dumps(
                                dict(
                                    event=marker.strip(),
                                    warm=warm,
                                    sample_us=(time.monotonic_ns() - start) // 1000,
                                    pages=pages,
                                )
                            ),
                            flush=True,
                        )
                        break
            if proc.wait():
                raise SystemExit(proc.returncode)
    if phases != [
        (PHASES[0], False),
        (PHASES[1], False),
        (PHASES[2], False),
        (PHASES[2], True),
    ]:
        raise ValueError("missing or out-of-order benchmark phases")


if __name__ == "__main__":
    main()
