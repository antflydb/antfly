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

"""Compare membership CRC traversal orders on an offline Linux AFPS delta.

Use an isolated disposable file. Eviction hints affect every user of this file.
Device counters include unrelated traffic. This measures verification alone.
"""

import argparse
from collections import Counter
import json
import mmap
import os
from pathlib import Path
import time
import zlib

from passage_posting_residency import ENTRY, FAMILIES, FOOTER, posting_index


def segment_composition(file):
    """Count encoded record bytes for one stopped AFPS file, including overhead."""
    size = os.fstat(file.fileno()).st_size
    if size < FOOTER.size:
        raise ValueError("truncated posting segment")
    start, index = posting_index(file, size)
    sizes = Counter(index=len(index), footer=FOOTER.size)
    frames = {
        4: {b"AFRM": "manifest"},
        22: {
            b"AFRO": "origin",
            b"AFRC": "chunk",
            b"AFRR": "redirect",
            b"AFRA": "cursor",
        },
    }
    with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
        for _, kind, _, offset, length, crc in ENTRY.iter_unpack(index):
            if offset + length > start:
                raise ValueError("invalid posting extent")
            name = FAMILIES.get(kind, str(kind))
            if kind in frames:
                if (
                    length < 4
                    or zlib.crc32(memoryview(data)[offset : offset + length]) != crc
                ):
                    raise ValueError("invalid posting frame")
                name = frames[kind].get(data[offset : offset + 4], name)
            sizes[name] += length
    gap = size - sum(sizes.values())
    if gap < 0:
        raise ValueError("posting records exceed segment")
    sizes["padding"] = gap
    return dict(sizes)


def inventory(file):
    start, index = posting_index(file, os.fstat(file.fileno()).st_size)
    sizes = Counter()
    selected = []
    for _, kind, _, offset, length, crc in ENTRY.iter_unpack(index):
        if offset + length > start:
            raise ValueError("invalid posting extent")
        sizes[kind] += length
        if kind in (8, 9):
            selected.append((offset, length, crc))
    if not selected:
        raise ValueError("no membership or metadata records")
    return sizes, selected


def verify(file, selected, by_offset):
    jumps = 0
    last = None
    with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
        # 8 MiB of 32-byte references in the Zig compactor.
        limit = 262144
        for i in range(0, len(selected), limit):
            batch = selected[i : i + limit]
            if by_offset:
                batch.sort()
            for offset, length, crc in batch:
                if last is not None and abs(offset - last) > 65536:
                    jumps += 1
                last = offset + length
                if zlib.crc32(data[offset:last]) != crc:
                    raise ValueError("invalid membership checksum")
    return jumps


def counters(stat):
    values = stat.read_text().split()
    own = Path("/proc/self/io").read_text().splitlines()
    return dict(
        device_reads=int(values[0]),
        device_bytes=512 * int(values[2]),
        process_read_bytes=int(
            next(v.split()[1] for v in own if v.startswith("read_bytes:"))
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("segment", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--evict-disposable", action="store_true")
    mode.add_argument(
        "--composition",
        action="store_true",
        help="Report physical file composition on a stopped copy without eviction or timing",
    )
    args = parser.parse_args()
    with args.segment.open("rb") as f:
        if args.composition:
            print(json.dumps(segment_composition(f), sort_keys=True))
            return
        dev = os.fstat(f.fileno()).st_dev
        stat = Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}/stat")
        sizes, selected = inventory(f)
        print(json.dumps(dict(family_bytes=sizes, records=len(selected))))
        for order in ("key", "offset", "offset", "key"):
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            time.sleep(0.4)
            before = counters(stat)
            start = time.monotonic()
            jumps = verify(f, selected, order == "offset")
            seconds = time.monotonic() - start
            delta = {k: v - before[k] for k, v in counters(stat).items()}
            print(
                json.dumps(
                    dict(order=order, seconds=seconds, jumps_over_64k=jumps, **delta)
                ),
                flush=True,
            )


if __name__ == "__main__":
    main()
