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

import struct
import tempfile
import unittest
import zlib
from pathlib import Path

from passage_snapshot import ENTRY, FOOTER, inspect


def fixture_segment(bits=4):
    header = bytearray(64)
    posting = bytearray(80)
    struct.pack_into("<QIIIII", posting, 0, 9, 11, 12, 0, 33 if bits > 1 else 1, bits)
    checksum = zlib.crc32(posting)
    index = struct.pack("<QQIQQQQ", 9, 64, checksum, 0, 0, 0, 0)
    struct.pack_into(
        "<4sHBBIIQQ",
        header,
        0,
        b"AFQD",
        3,
        0,
        1,
        768,
        zlib.crc32(index),
        1,
        len(header) + len(posting),
    )
    data = bytes(header + posting + index)
    entry = ENTRY.pack(0, 21, 1, 0, len(data), 0)
    prefix = struct.pack(">QQIHH", len(data), 1, zlib.crc32(entry), 4, 0)
    footer = FOOTER.pack(
        len(data), 1, zlib.crc32(entry), 4, 0, zlib.crc32(prefix), b"AFPS"
    )
    return data + entry + footer, zlib.crc32(entry + footer)


def install(group, bits=4):
    directory = group / "table-db" / "indexes" / "vec" / "posting-segments"
    directory.mkdir(parents=True)
    base, checksum = fixture_segment()
    delta, delta_checksum = fixture_segment(bits)
    cp = bytearray(444)
    struct.pack_into(">4sHHQIIQQQB", cp, 0, b"AFPC", 4, 0, 2, 0, checksum, 10, 0, 50, 1)
    struct.pack_into(">QII", cp, 52, 4, 0, delta_checksum)
    struct.pack_into(">I", cp, 440, zlib.crc32(cp[:440]))
    (directory / "CURRENT").write_bytes(cp)
    (directory / "segment-2.afps").write_bytes(base)
    (directory / "segment-4.afps").write_bytes(delta)
    (directory / "segment-3.afps").write_bytes(fixture_segment(1)[0])
    return directory


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.replicas = self.root / "data" / "replicas"
        self.first = install(self.replicas / "group-a")

    def test_current_selects_only_live_segments(self):
        install(self.replicas / "group-b")
        self.assertEqual(
            inspect(self.root),
            [dict(bits=4, covered_sequence=50, segments=2, physical_memberships=22)]
            * 2,
        )

    def test_wrong_precision_in_live_delta(self):
        install(self.replicas / "group-b", 1)
        with self.assertRaisesRegex(ValueError, "non-four-bit"):
            inspect(self.root)

    def test_corrupt_entry_without_outer_crc(self):
        install(self.replicas / "group-b")
        path = self.first / "segment-2.afps"
        data = bytearray(path.read_bytes())
        data[96] ^= 1
        path.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "entry CRC"):
            inspect(self.root)

    def test_checkpoint_crc(self):
        install(self.replicas / "group-b")
        path = self.first / "CURRENT"
        data = bytearray(path.read_bytes())
        data[8] ^= 1
        path.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "checkpoint CRC"):
            inspect(self.root)

    def test_missing_or_ambiguous_shard(self):
        with self.assertRaisesRegex(ValueError, "two table roots"):
            inspect(self.root)
        install(self.replicas / "group-b")
        old = (
            self.first.parents[2]
            / ".repair-shadow"
            / "indexes"
            / "vec"
            / "posting-segments"
        )
        old.mkdir(parents=True)
        (old / "CURRENT").touch()
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            inspect(self.root)
