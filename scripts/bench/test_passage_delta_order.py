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

from passage_delta_order import inventory, verify
from passage_posting_residency import ENTRY, FOOTER


class DeltaOrder(unittest.TestCase):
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
