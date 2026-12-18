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

"""Read-only precision preflight for a stopped retained passage snapshot.

Scan CURRENT's base and delta files, including shadow generations. Counts are
physical memberships and can include superseded rows. This does not replay WAL
or replace checking the opened engine's configuration. Run before cache reset.
"""

import argparse
import json
import mmap
import struct
import zlib
from pathlib import Path

FOOTER = struct.Struct(">QQIHHI4s")
ENTRY = struct.Struct(">QBQQQI")
DESCRIPTOR = struct.Struct(">QII")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def manifest(data):
    require(
        len(data) == 444 and data[:8] == b"AFPC\x00\x04\x00\x00",
        "expected posting checkpoint v4",
    )
    require(zlib.crc32(data[:-4]) == int.from_bytes(data[-4:], "big"), "checkpoint CRC")
    count = data[48]
    require(
        count <= 8 and not any(data[49:52]) and not any(data[52 + 16 * count : 180]),
        "invalid delta count or padding",
    )
    segments = [
        DESCRIPTOR.unpack_from(data, 8),
        *DESCRIPTOR.iter_unpack(data[52 : 52 + 16 * count]),
    ]
    require(all(a[0] < b[0] for a, b in zip(segments, segments[1:])), "delta order")
    return int.from_bytes(data[40:48], "big"), segments


def directory(buf):
    require(len(buf) >= 64, "short directory")
    magic, version, _, _, dims, checksum, n, start = struct.unpack_from(
        "<4sHBBIIQQ", buf
    )
    require(
        (magic, version, dims) == (b"AFQD", 3, 768)
        and 64 <= start
        and start + 52 * n == len(buf),
        "expected 768-dimensional AFQD v3",
    )
    require(zlib.crc32(buf[start:]) == checksum, "directory CRC")
    rows = last_id = last_offset = 0
    for i in range(n):
        key, offset = struct.unpack_from("<QQ", buf, start + 52 * i)
        require(
            key > last_id and last_offset < offset <= start - 32 and offset % 64 == 0,
            "directory order",
        )
        # AFQD streaming directories can omit the outer CRC. Match
        # VerifiedReader.getAt by excluding the separate projection plane.
        crc, _, _, skip, size = struct.unpack_from("<IQQQQ", buf, start + 52 * i + 16)
        end = (
            struct.unpack_from("<Q", buf, start + 52 * (i + 1) + 8)[0]
            if i + 1 < n
            else start
        )
        require(
            offset + 32 <= end <= start
            and skip + size <= end - offset
            and (not size or skip >= 32),
            "posting bounds",
        )
        actual = zlib.crc32(
            buf[offset + skip + size : end], zlib.crc32(buf[offset : offset + skip])
        )
        require(actual == crc, "posting entry CRC")
        last_id, last_offset = key, offset
        stored, count, width, _, flags, bits = struct.unpack_from(
            "<QIIIII", buf, offset
        )
        require(key == stored and count and width and not flags & ~63, "posting header")
        if flags & 1:
            require(flags & 32 and bits == 4, "non-four-bit member posting")
            rows += count
    return rows


def segment(path, full_crc, admission_crc):
    with (
        path.open("rb") as stream,
        mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as buf,
    ):
        footer = buf[-FOOTER.size :]
        require(len(footer) == FOOTER.size, "short segment")
        start, n, checksum, version, flags, crc, magic = FOOTER.unpack(footer)
        require(
            (magic, version, flags) == (b"AFPS", 4, 0)
            and zlib.crc32(footer[:24]) == crc
            and start + n * ENTRY.size == len(buf) - FOOTER.size,
            "segment footer",
        )
        index = buf[start : -FOOTER.size]
        require(zlib.crc32(index) == checksum, "segment index CRC")
        if admission_crc:
            require(
                zlib.crc32(footer, checksum) == admission_crc, "segment admission CRC"
            )
        else:
            require(zlib.crc32(buf) == full_crc, "segment CRC")
        rows = 0
        for _, kind, _, offset, length, payload_crc in ENTRY.iter_unpack(index):
            require(offset + length <= start, "segment extent")
            if kind == 21:
                with memoryview(buf)[offset : offset + length] as nested:
                    require(
                        not payload_crc or zlib.crc32(nested) == payload_crc,
                        "posting payload CRC",
                    )
                    rows += directory(nested)
        return rows


def inspect(root):
    groups = sorted((root / "data" / "replicas").glob("group-*/table-db"))
    require(len(groups) == 2, "expected two table roots")
    results = []
    for group in groups:
        pointers = list(group.glob("**/indexes/vec/posting-segments/CURRENT"))
        require(len(pointers) == 1, "ambiguous posting root")
        current = pointers[0]
        original = current.read_bytes()
        sequence, segments = manifest(original)
        rows = sum(
            segment(current.parent / f"segment-{gen}.afps", full, admission)
            for gen, full, admission in segments
        )
        require(
            rows > 0 and current.read_bytes() == original, "empty or changed generation"
        )
        results.append(
            dict(
                bits=4,
                covered_sequence=sequence,
                segments=len(segments),
                physical_memberships=rows,
            )
        )
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    print(json.dumps(inspect(parser.parse_args().root)))
