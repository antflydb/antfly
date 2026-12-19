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

import tempfile
import unittest
import zlib

from passage_delta_order import inventory, segment_composition, verify
from passage_posting_residency import ENTRY, FOOTER


class DeltaOrder(unittest.TestCase):
    def test_row_frames_and_directory_account_for_file(self):
        with tempfile.TemporaryFile() as file:
            parts = [b"AFROa", b"AFRCxyz", b"AFRRz", b"AFRMk"]
            for i, part in enumerate(parts):
                file.write(part)
            index = b"".join(
                ENTRY.pack(
                    i,
                    22 if i < 3 else 4,
                    1,
                    sum(map(len, parts[:i])),
                    len(part),
                    zlib.crc32(part),
                )
                for i, part in enumerate(parts)
            )
            prefix = (file.tell(), len(parts), zlib.crc32(index), 4, 0)
            crc = zlib.crc32(FOOTER.pack(*prefix, 0, b"AFPS")[:24])
            file.write(index + FOOTER.pack(*prefix, crc, b"AFPS"))
            file.flush()
            report = segment_composition(file)
            self.assertEqual(sum(report.values()), file.tell())
            self.assertEqual(
                [report[x] for x in ("origin", "chunk", "redirect", "manifest")],
                list(map(len, parts)),
            )
            file.seek(0)
            file.write(b"B")
            file.flush()
            with self.assertRaisesRegex(ValueError, "invalid posting frame"):
                segment_composition(file)

    def test_scrambled_offsets_and_payload_corruption(self):
        with tempfile.TemporaryFile() as file:
            payload = bytearray(120001)
            index = b"".join(
                ENTRY.pack(i, 8, 1, start, 1, zlib.crc32(b"\0"))
                for i, start in enumerate((120000, 0, 60000))
            )
            prefix = (len(payload), 3, zlib.crc32(index), 4, 0)
            crc = zlib.crc32(FOOTER.pack(*prefix, 0, b"AFPS")[:24])
            file.write(payload + index + FOOTER.pack(*prefix, crc, b"AFPS"))
            file.flush()
            sizes, rows = inventory(file)
            self.assertEqual(sizes, {8: 3})
            self.assertEqual(verify(file, rows, False), 1)
            self.assertEqual(verify(file, rows, True), 0)
            file.seek(0)
            file.write(b"x")
            file.flush()
            for mode in (False, True):
                with self.assertRaisesRegex(ValueError, "membership checksum"):
                    verify(file, rows, mode)
