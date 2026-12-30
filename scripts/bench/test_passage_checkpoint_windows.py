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

import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from passage_checkpoint_windows import full_checkpoint, windows


class CheckpointWindowsTest(unittest.TestCase):
    def setUp(self):
        key = "generation=2 sequence=6 kind=full attempt=123_1"
        self.events = [
            f"dense posting checkpoint build started {key} chain_deltas=8 wal_prefix_bytes=42 broad_rewrite=false trigger=wal",
            f"dense checkpoint worker {key} success=true staged_bytes=500 build_wall_ns=100 build_pause_ns=50 build_thread_cpu_ns=10",
            "dense checkpoint install generation=2 sequence=10",
            f"dense posting checkpoint published {key} bytes=500 wal_tail_bytes=5",
            "dense checkpoint install generation=3 sequence=15",
            "dense posting checkpoint published generation=3 sequence=15 kind=delta attempt=234_1 wal_tail_bytes=0 bytes=50",
        ]
        self.acks = [
            (i + 1 + (min(max(i - 5, 0), 3)), (i + 1) * 128) for i in range(14)
        ]
        self.calls = [0.1] * 14
        self.calls[6:9] = [1.1] * 3
        self.reads = [
            dict(arrival=i, latency=0.03, private="hidden") for i in range(17)
        ]

    def test_slowdown_in_common_interval(self):
        cp = full_checkpoint(self.events)
        self.assertEqual(500, cp["output_bytes"])
        self.assertFalse(cp["broad"])
        result = windows(cp, self.acks, self.calls, self.reads, flank=3)
        self.assertEqual(1, result["extra_sequences"])
        self.assertEqual(384, result["common"]["rows"])
        self.assertEqual(64, result["common"]["rows_s"])
        self.assertEqual(6, result["common"]["searches"])
        self.assertNotIn("hidden", str(result))
        for k in ("aligned_to_start", "aligned_to_end"):
            self.assertEqual(128, result[k]["after"]["rows_s"])
            self.assertEqual(1100, result[k]["covered"]["write_p95_ms"])

    def test_rejects_ambiguous_generation_and_worker(self):
        for i in (0, 1, 2, 3):
            with self.subTest(duplicate=i), self.assertRaises(ValueError):
                full_checkpoint(self.events + [self.events[i]])
        for target, bad in (
            ("success=true", "success=false"),
            ("staged_bytes=500", "staged_bytes=1"),
            ("wal_tail_bytes=0", "wal_tail_bytes=1"),
            ("attempt=123_1", "attempt=missing"),
        ):
            with self.subTest(target=target), self.assertRaises(ValueError):
                full_checkpoint([e.replace(target, bad) for e in self.events])

    def test_missing_calls_resets_failed_reads_and_unusable_alignment(self):
        cp = full_checkpoint(self.events)
        for args in [
            (cp, self.acks, self.calls[:-1], self.reads),
            (cp, self.acks[::-1], self.calls, self.reads),
            (cp, self.acks, self.calls, [{"error": "skipped"}]),
            (cp | {"final": 20}, self.acks, self.calls, self.reads),
            (cp | {"final": 13}, self.acks, self.calls, self.reads),
        ]:
            with self.assertRaises(ValueError):
                windows(*args)
