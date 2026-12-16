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

import hashlib
import struct
import tempfile
import zlib
from pathlib import Path
import unittest
from unittest.mock import patch
import passage_split_capture as oracle


class SplitCaptureTest(unittest.TestCase):
    def test_large_capture_requires_both_independent_totals(self):
        lines = [
            f"antfly_bench_split_member index=vec load={n} row={i} count={width} key_sha256={'a' * 64}"
            for n, width in enumerate([154] * 75 + [167], 1)
            for i in range(width)
        ]
        self.assertEqual(len(oracle.capture(lines, "vec", 76, 11717)), 11717)
        for loads, members in ((75, 11717), (76, 11716), (76, 11718), (0, 0)):
            with self.assertRaises(ValueError):
                oracle.capture(lines, "vec", loads, members)

    def test_complete_and_faulted_traces(self):
        lines = [
            f"info: antfly_bench_split_member index=vec load={load} row={row} count={size} key_sha256={'a' * 64}"
            for load, size in enumerate([167] * 7 + [165], 1)
            for row in range(size)
        ]
        result = oracle.capture(lines, "vec")
        self.assertEqual(len(result), 1334)
        self.assertEqual(result[-1], (8, "a" * 64))
        for bad in (
            lines[:-1],
            lines[1:],
            lines + lines,
            lines[:10] + lines[11:],
            lines[::-1],
        ):
            with self.assertRaises(ValueError):
                oracle.capture(bad, "vec")

    def test_page_counts_distinguish_shared_pages_and_wal(self):
        key = b"k"
        digest = hashlib.sha256(key).hexdigest()
        plan = [(1, digest), (1, digest), (2, digest)]
        refs = [(key, (1, 1, 1), b"location", "refs", 0)]
        for path, expected in (
            (
                "block.afvb",
                "touches=6 within_load_distinct=4 distinct=2 wal_vectors_excluded=0",
            ),
            (
                "wal.afvw",
                "touches=0 within_load_distinct=0 distinct=0 wal_vectors_excluded=3",
            ),
        ):
            payload = [(b"location", (1, 1, 1), bytes(3072), path, 4095)]
            with (
                patch.object(oracle, "muts", side_effect=[refs, payload]),
                patch("builtins.print") as report,
            ):
                rows = oracle.resolve(None, plan, report_pages=True)
            self.assertEqual(len(rows), 3)
            self.assertIn(expected, " ".join(report.call_args.args))

    def test_repeated_payload_and_newer_deletion(self):
        keys = [b"a", b"b"]
        plan = [(1, hashlib.sha256(k).hexdigest()) for k in keys[::-1]]
        refs = [(k, (1, 1, 1), b"location", "", 0) for k in keys]
        payload = [(b"location", (1, 1, 1), bytes(3072), "", 0)]
        with patch.object(oracle, "muts", side_effect=[refs, payload]):
            rows = oracle.resolve(None, plan)
            self.assertEqual([r["key"] for r in rows], ["62", "61"])
            self.assertEqual(rows[0]["sha256"], hashlib.sha256(bytes(3072)).hexdigest())
        for deleted in (
            [refs + [(b"a", (2, 2, 2), None, "", 0)]],
            [refs, payload + [(b"location", (2, 2, 2), None, "", 0)]],
        ):
            with patch.object(oracle, "muts", side_effect=deleted):
                with self.assertRaises(ValueError):
                    oracle.resolve(None, plan)

    def test_complete_wal_beyond_manifest_and_uncommitted_tail(self):
        def frame(kind, body=b"", batch=0, seq=0):
            buf = bytearray(64) + body
            buf[16] = kind
            struct.pack_into(">QQ", buf, 24, batch, seq)
            if body:
                struct.pack_into(">II", buf, 56, 1, 0 if kind == 2 else 768)
            struct.pack_into(
                ">IHHII", buf, 0, 0x41465657, 1, 64, len(buf), zlib.crc32(buf[16:])
            )
            return buf

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            manifest = bytearray(84)
            manifest[:8] = manifest[-8:] = b"AFVBMAN\0"
            struct.pack_into(">H", manifest, 8, 6)
            struct.pack_into(">QQ", manifest, 28, 6, 0)
            struct.pack_into(">I", manifest, 72, zlib.crc32(manifest[:-12]))
            (base / "CURRENT").write_bytes(manifest)
            wal = base / "wal-6.afvw"
            put = frame(4, b"k\0\0\0" + bytes(32))
            wal.write_bytes(put + frame(255))

            def records():
                return list(oracle.muts(base, Path("."), 2, lambda _: True))

            self.assertEqual(records()[0][2], bytes(32))
            commit = frame(255)
            for invalid in (
                commit,
                put + frame(255, batch=1),
                put + frame(3, batch=1) + commit,
                put + commit + put + commit,
                frame(3, seq=2) + commit,
                frame(3, seq=2) + put + frame(255, seq=2),
                put + frame(99) + commit,
                frame(4, b"k\0\0\0") + commit,
                put,
            ):
                wal.write_bytes(invalid)
                with self.subTest(invalid=invalid), self.assertRaises(AssertionError):
                    records()
            wal.write_bytes(put + frame(2, b"k\0\0\0") + commit)
            first, deleted = records()
            self.assertGreater(deleted[1], first[1])
            self.assertIsNone(deleted[2])
            put[-1] ^= 1
            wal.write_bytes(put + frame(255))
            with self.assertRaises(AssertionError):
                records()
