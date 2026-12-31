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

import struct
import tempfile
import unittest
from pathlib import Path

if __package__:
    from . import analyze_server_size as sizes
    from . import measure_runtime_tables, server_link_map
else:
    import analyze_server_size as sizes
    import measure_runtime_tables
    import server_link_map


class ServerSizeTests(unittest.TestCase):
    def test_probe_memory_units_and_cache(self):
        peak = measure_runtime_tables.library_peak_mb
        cached = "compile lib table-user-0 debug native cached 12ms MaxRSS:5G"
        self.assertEqual(peak(cached, "debug"), "cached or unavailable")
        summary = (
            cached + "\ncompile lib table-user-1 debug native success 2s MaxRSS:600M\n"
            "compile lib table-owner debug native success 4s MaxRSS:1G\n"
            "compile lib unrelated debug native success 3s MaxRSS:3G"
        )
        self.assertEqual(peak(summary, "debug"), "1000")

    def test_apple_live_ranges(self):
        lines = [
            "[ 1] /a path/libone.a(file.o)",
            "[ 2] /dir/libtwo.a(file.o)",
            "0x1000 0x20 __TEXT __text",
            "0x1020 0x80 __TEXT __const",
            "0x1000 0x8 [ 1] l_hash_map.Custom(u8).get",
            "0x1008 0x8 [ 1] l_hash_map.Custom(u8).get",
            "0x1010 0x8 [ 2] l_hash_map.Custom(u8).get",
            "0x1010 0x8 [ 2] alias",
            "0x1018 0x9 [ 1] crosses_end",
            "0x1020 0x40 [ 1] table",
            "0x1060 0x40 [ 2] anonymous",
            "# Dead Stripped Symbols:",
            "0x1018 0x8 [ 2] dead",
        ]
        image = bytearray(512)
        image[:4] = b"\xcf\xfa\xed\xfe"
        struct.pack_into("<I", image, 16, 1)
        struct.pack_into("<II", image, 32, 0x19, 72)
        struct.pack_into("<QQQQ", image, 56, 0x1000, 256, 256, 256)
        image[272] = 1
        result = sizes.summarize(image, sizes.apple_ranges(lines), 1)
        self.assertEqual(result["units"]["libone"], {"code": 16, "data": 64})
        self.assertEqual(
            result["totals"],
            {"binary": 512, "same_name": 8, "identical_code": 0, "identical_data": 64},
        )
        self.assertEqual(
            result["possible_specializations"], [("hash_map.Custom(u8).get", 24)]
        )

    def test_lld_ranges_and_checksum(self):
        image = bytearray(512)
        image[:6] = b"\x7fELF\x02\x01"
        struct.pack_into("<Q", image, 32, 64)
        struct.pack_into("<HH", image, 54, 56, 1)
        struct.pack_into("<IIQQQQ", image, 64, 1, 5, 256, 0x2000, 0, 256)
        with tempfile.TemporaryDirectory() as tmp:
            binary, raw, output, analysis = (
                Path(tmp) / p for p in ("server", "raw", "map", "analysis")
            )
            binary.write_bytes(image)
            raw.write_text(
                "2000 2000 8 4 path with spaces/one.a(x.o):(.text.a)\n"
                "2008 2008 8 4 two.a(y.o):(.text.b)\n"
                "2010 2010 40 4 one.a(x.o):(.rodata.foo)\n"
                "2050 2050 40 4 two.a(y.o):(.rodata.bar)\n"
            )
            server_link_map.save_map(
                binary, raw, output, server_link_map.elf_functions, analysis
            )
            result = sizes.analyze(binary, analysis, 1)
            self.assertEqual(
                result["totals"],
                {
                    "binary": 512,
                    "same_name": 0,
                    "identical_code": 8,
                    "identical_data": 64,
                },
            )
            self.assertNotIn("path with spaces", output.read_text())
            with self.assertRaisesRegex(ValueError, "missing"):
                sizes.analyze(binary, raw, 1)
            self.assertEqual(result, sizes.analyze(binary, raw, 1, True))
            binary.write_bytes(image + b"x")
            with self.assertRaisesRegex(ValueError, "different binary"):
                sizes.analyze(binary, analysis, 1)

    def test_invalid_and_empty_inputs(self):
        with self.assertRaises(ValueError):
            list(sizes.segments(b"unknown"))
        with self.assertRaisesRegex(ValueError, "no live"):
            sizes.summarize(b"\x7fELF\x02\x01" + bytes(64), [], 2)


if __name__ == "__main__":
    unittest.main()
