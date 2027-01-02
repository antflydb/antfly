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

import copy
import struct
import tempfile
import unittest
from pathlib import Path

from report_zig_archive_costs import (
    add_samples,
    compare,
    compile_stats,
    measure,
    reservation,
)
from report_zig_archive_work import category
from zig_archive_sections import code_ranges


def macho():
    data = bytearray(320)
    struct.pack_into("<IIIIII", data, 0, 0xFEEDFACF, 0, 0, 1, 2, 176)
    struct.pack_into("<II", data, 32, 0x19, 152)
    struct.pack_into("<I", data, 96, 1)
    struct.pack_into("<16s16sQQI", data, 104, b"__text", b"__TEXT", 16, 8, 208)
    struct.pack_into("<IIIIII", data, 184, 2, 24, 216, 3, 264, 32)
    data[208:216] = b"abcd1234"
    data[264:280] = b"\0tmp0\0first\0end\0"
    for i, (key, addr) in enumerate(((1, 16), (6, 16), (12, 20))):
        struct.pack_into("<IBBHQ", data, 216 + i * 16, key, 14, 1, 0, addr)
    return data


def elf():
    data = bytearray(512)
    data[:6] = b"\x7fELF\x02\x01"
    struct.pack_into("<H", data, 16, 1)
    struct.pack_into("<Q", data, 40, 64)
    struct.pack_into("<HH", data, 58, 64, 5)
    for i, (kind, flags, offset, size, link, step) in enumerate(
        (
            (1, 4, 384, 4, 0, 0),
            (1, 4, 388, 4, 0, 0),
            (3, 0, 392, 16, 0, 0),
            (2, 0, 408, 72, 3, 24),
        ),
        1,
    ):
        struct.pack_into(
            "<IIQQQQIIQQ",
            data,
            64 + i * 64,
            0,
            kind,
            flags,
            0,
            offset,
            size,
            link,
            0,
            1,
            step,
        )
    data[384:392] = b"abcd5678"
    data[392:403] = b"\0first\0end\0"
    for i, key in enumerate((1, 7), 1):
        struct.pack_into("<IBBHQQ", data, 408 + i * 24, key, 2, 0, i, 0, 4)
    return data


def member(name, data):
    return (
        f"{name:16}{'':32}{len(data):<10}`\n".encode() + data + b"\n" * (len(data) % 2)
    )


class ArchiveCosts(unittest.TestCase):
    def test_multi_member_and_distinct_function_sections(self):
        with tempfile.TemporaryDirectory() as tmp:
            a = Path(tmp) / "liba.a"
            b = Path(tmp) / "libb.a"
            a.write_bytes(
                b"!<arch>\n"
                + member("#1/4", b"a.o\0" + macho())
                + member("b.o/", macho())
            )
            b.write_bytes(b"!<arch>\n" + member("/", b"idx") + member("/0", elf()))
            result = measure({"a": a, "b": b}, {})
            self.assertEqual(result["units"]["a"]["text_bytes"], 16)
            self.assertEqual(result["units"]["a"]["unique_text_bytes"], 8)
            self.assertEqual(result["units"]["b"]["repeated_text_bytes"], 4)
            self.assertEqual(result["shared_names"][0]["excess_bytes"], 4)
            rows = {row["family"]: row for row in result["shared_names"]}
            self.assertEqual(rows["first"]["matching_bytes"], 4)
            self.assertEqual(rows["end"]["matching_bytes"], 0)
            self.assertEqual(result["shared_namespaces"]["first"]["excess_bytes"], 4)
            # A third owner adds one copy even when the first has two.
            three = measure({"a": a, "b": b, "c": b}, {})
            self.assertEqual(three["shared_namespaces"]["first"]["matching_bytes"], 8)
            b.write_bytes(b.read_bytes()[:-1])
            with self.assertRaises(ValueError):
                list(code_ranges(b))

    def test_extended_elf_section_indexes(self):
        # A large function-sections object needs extended numbering for
        # both its section count and the last function's section index.
        data = elf()
        table = len(data)
        index = 0x10001
        data.extend(bytes(64 * (index + 1)))
        data[table : table + 320] = data[64:384]
        struct.pack_into("<Q", data, 40, table)
        struct.pack_into("<H", data, 60, 0)
        struct.pack_into("<Q", data, table + 32, index + 1)
        data[table + 64 * index :] = data[192:256]
        struct.pack_into("<H", data, 408 + 48 + 6, 0xFFFF)
        struct.pack_into("<III", data, 480, 0, 0, index)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "large.o"
            path.write_bytes(data)
            with self.assertRaisesRegex(ValueError, "extended ELF"):
                list(code_ranges(path))
            struct.pack_into(
                "<IIQQQQIIQQ", data, table + 128, 0, 18, 0, 0, 480, 12, 4, 0, 4, 4
            )
            path.write_bytes(data)
            self.assertEqual(
                [(k, n) for k, n, _ in code_ranges(path)], [("first", 4), ("end", 4)]
            )

    def test_cli_mode_override(self):
        summary = (
            "compile lib antfly-runtime-cli fast native success 1m MaxRSS:2G\n"
            "compile lib storage debug native success 20s MaxRSS:500M\n"
            "compile lib unrelated fast native success 2s MaxRSS:3G"
        )
        self.assertEqual(set(compile_stats(summary, "debug")), {"storage"})
        stats = compile_stats(summary, "debug", cli_mode="fast")
        self.assertEqual(set(stats), {"storage", "antfly-runtime-cli"})
        self.assertEqual(stats["antfly-runtime-cli"]["peak_rss_bytes"], 2_000_000_000)

    def test_stripped_code_counts_without_inventing_duplicates(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "stripped.a"
            linux = elf()
            # A short named prefix, padding, and one anonymous section.
            struct.pack_into("<Q", linux, 408 + 24 + 16, 2)
            struct.pack_into("<Q", linux, 408 + 48 + 16, 0)
            darwin = macho()
            struct.pack_into("<I", darwin, 16, 1)  # no LC_SYMTAB
            path.write_bytes(
                b"!<arch>\n" + member("a.o/", linux) + member("b.o/", darwin)
            )
            row = measure({"unit": path}, {})["units"]["unit"]
            self.assertEqual(row["text_bytes"], 16)
            self.assertEqual(row["unattributed_text_bytes"], 14)
            self.assertEqual(row["unique_text_bytes"], 2)
            self.assertEqual(row["repeated_text_bytes"], 0)

    def test_elf_overlapping_aliases_count_once(self):
        data = elf()
        struct.pack_into("<HQQ", data, 408 + 48 + 6, 1, 1, 3)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "alias.o"
            path.write_bytes(data)
            row = measure({"a": path}, {})["units"]["a"]
            self.assertEqual(row["text_bytes"], 8)
            self.assertEqual(row["unattributed_text_bytes"], 4)
            self.assertEqual(row["unique_text_bytes"], 4)

    def test_tables_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tables.a"
            data = macho()
            data[104:110] = b"__data"
            path.write_bytes(b"!<arch>\n" + member("tables.o/", data))
            row = measure({"tables": path}, {})["units"]["tables"]
            self.assertEqual(row["text_bytes"], 0)
            self.assertEqual(row["archive_bytes"], path.stat().st_size)

    def test_exact_peak_overrides_only_the_matching_compiler_summary(self):
        summary = """
+- compile lib storage fast native failure
error: memory usage peaked at 19.40GB (19395936256 bytes), exceeding the declared upper bound of 19.32GB (19318486016 bytes)
Build Summary: 36/36 steps succeeded
+- compile lib storage fast native success 11m MaxRSS:19G
+- compile lib storage debug native success 10s MaxRSS:5G
"""
        fast = compile_stats(summary, "fast")
        debug = compile_stats(summary, "debug")
        self.assertEqual(fast["storage"]["peak_rss_bytes"], 19_395_936_256)
        self.assertEqual(debug["storage"]["peak_rss_bytes"], 5_000_000_000)

    def test_measurement_precision_and_cache(self):
        stats = compile_stats(
            "compile lib a debug native success 23ms MaxRSS:12M\ncompile lib b debug native cached 8ms MaxRSS:1M\ncompile lib c fast native success 1m MaxRSS:2G",
            "debug",
        )
        self.assertEqual(set(stats), {"a"})
        self.assertEqual(stats["a"]["peak_rss_bytes"], 12000000)
        self.assertAlmostEqual(stats["a"]["compile_seconds"], 0.023)
        add_samples(
            stats,
            {
                "compilations": [
                    {
                        "name": "a",
                        "kind": "build-lib",
                        "peak_rss_bytes": 12650000,
                        "observed_span_s": 0.022,
                    }
                ]
            },
        )
        self.assertEqual(stats["a"]["sampled_peak_bytes"], 12650000)
        self.assertEqual(reservation(1000), 1280)
        self.assertEqual(reservation(1280), 1536)

    def test_matched_budget(self):
        before = {
            "profile": ["linux", "fast", "strip"],
            "units": {"a": {"text_bytes": 42, "peak_rss_bytes": 100}},
        }
        after = copy.deepcopy(before)
        limits = {"text_bytes": 0, "peak_rss_bytes": 20}
        row = after["units"]["a"]
        row["peak_rss_bytes"] = 120
        self.assertEqual(compare(after, before, limits), [])
        row.update(peak_rss_bytes=121, text_bytes=43)
        self.assertEqual(len(compare(after, before, limits)), 2)
        del row["peak_rss_bytes"]
        with self.assertRaises(ValueError):
            compare(after, before, limits)
        after["profile"][0] = "macos"
        with self.assertRaises(ValueError):
            compare(after, before, limits)

    def test_shared_namespace_delta_preserves_removed_families(self):
        before = {
            "profile": ["linux", "fast", "strip"],
            "units": {"api": {"sampled_span_seconds": 70}},
            "shared_namespaces": {
                "tls": {"families": 2, "excess_bytes": 100, "matching_bytes": 20}
            },
        }
        after = copy.deepcopy(before)
        after["units"]["api"]["sampled_span_seconds"] = 63
        after["shared_namespaces"] = {
            "sql": {"families": 1, "excess_bytes": 8, "matching_bytes": 0}
        }
        self.assertEqual(compare(after, before, {}), [])
        self.assertEqual(after["shared_namespace_delta"]["tls"]["matching_bytes"], -20)
        self.assertEqual(after["shared_namespace_delta"]["sql"]["excess_bytes"], 8)
        self.assertEqual(after["units"]["api"]["delta"]["sampled_span_seconds"], -7)

    def test_classification(self):
        self.assertEqual(category("array_list.Aligned(u8,null).append"), "collections")
        self.assertEqual(category("catalog.schema.open"), "other")
        self.assertEqual(category("l_log.defaultLog__func_2"), "logging")
        self.assertEqual(category("array_hash_map.Custom(K,V).insert"), "hash_maps")
        self.assertEqual(category("sort.pdq.pdqContext__func_4"), "sorting")
        self.assertEqual(category("debug.panicExtra"), "safety_and_errors")
