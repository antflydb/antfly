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
import unittest
from unittest.mock import patch
import passage_split_capture as oracle


class SplitCaptureTest(unittest.TestCase):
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
