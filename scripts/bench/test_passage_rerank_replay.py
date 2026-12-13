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

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from passage_packed_comparison import below_all_controls
from passage_posting_waves import waves

from passage_rerank_replay import OPENING_ARRIVALS_NS, parse_wave


class ReplayCounterTest(unittest.TestCase):
    def test_packed_gate_requires_disjoint_repeat_ranges(self):
        def rows(values):
            return [
                {"arm": arm, "cold": {"reads": value}}
                for arm, value in zip(("shared", "packed", "packed", "shared"), values)
            ]

        self.assertTrue(below_all_controls(rows([11, 9, 8, 10]), "reads"))
        self.assertFalse(below_all_controls(rows([11, 5, 10, 10]), "reads"))
        with self.assertRaises(ValueError):
            below_all_controls(rows([11, 9, 8]), "reads")

    def test_first_device_activity_and_invalid_receipts(self):
        wave = ["WAVE warm=false ns=3", "BEFORE"]
        query = "QUERY ordinal=0 ns=2"
        counters = "8:0 rios=1 rbytes=4096"
        result = parse_wave(wave + ["AFTER", counters, query], "8:0", 0)
        self.assertEqual((result["reads"], result["read_bytes"]), (1, 4096))
        first_use = parse_wave(wave + ["8:0 ", "AFTER", counters, query], "8:0", 0)
        self.assertEqual(first_use, result)
        for before, after in [
            ([], ["8:0 "]),
            (["8:0 rios=0"], [counters]),
            ([], []),
            ([counters], ["8:0 rios=1"]),
            ([counters], ["8:0 rios=0 rbytes=0"]),
        ]:
            with self.subTest(after=after), self.assertRaises(ValueError):
                parse_wave(wave + before + ["AFTER"] + after + [query], "8:0", 0)

    def test_projection_wave_validates_first_device_activity(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "wave.log"
            prefix = "projection_query ordinal=0\nprojection_wave warm=false\nBEFORE\n"
            path.write_text(prefix + "AFTER\n8:0 rios=1 rbytes=4096\n")
            self.assertEqual(list(waves(path, "8:0"))[0][2], (1, 4096))
            path.write_text(prefix + "8:0 rios=1\nAFTER\n8:0 rios=1 rbytes=4096\n")
            with self.assertRaisesRegex(ValueError, "incomplete I/O counters"):
                list(waves(path, "8:0"))

    def test_wave_duration_covers_every_request(self):
        wave = ["WAVE warm=false ns=3", "BEFORE", "AFTER", "8:0 rios=1 rbytes=4096"]
        for invalid in ([], ["NOT_A_WAVE ns=3", *wave[1:], "QUERY ordinal=0 ns=2"]):
            with self.assertRaisesRegex(ValueError, "wave summary"):
                parse_wave(invalid, "8:0", 0)
        for queries in (
            ["QUERY ordinal=0 ns=4"],
            ["QUERY ordinal=0 ns=0"],
            ["QUERY ordinal=0 ns=2", "QUERY ordinal=0 ns=2"],
        ):
            with self.subTest(queries=queries), self.assertRaises(ValueError):
                parse_wave(wave + queries, "8:0", 0)

    def test_scheduled_latency_includes_dispatch_delay(self):
        duration = OPENING_ARRIVALS_NS[-1] + 9
        wave = [
            f"WAVE warm=false ns={duration}",
            "BEFORE",
            "AFTER",
            "8:0 rios=0 rbytes=0",
        ]
        for i, planned in enumerate(OPENING_ARRIVALS_NS):
            wave.extend(
                [
                    f"QUERY ordinal={i} ns=2",
                    f"ARRIVAL ordinal={i} planned_ns={planned} actual_ns={planned + i} response_ns={2 + i}",
                ]
            )
        result = parse_wave(wave, "8:0", 7, scheduled=True)
        self.assertEqual(result["slowest_s"], 9e-9)
        self.assertEqual(result["slowest_service_s"], 2e-9)
        for bad in [
            [f"WAVE warm=false ns={duration - 1}", *wave[1:]],
            wave[:-1],
            wave[:-1] + [wave[-1].replace("response_ns=9", "response_ns=2")],
        ]:
            with self.assertRaises(ValueError):
                parse_wave(bad, "8:0", 7, scheduled=True)
