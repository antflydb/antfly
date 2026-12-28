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

from passage_cycle_reads import UNKNOWN, capture, classify, event, family_at, summarize


class TestFileAttribution(unittest.TestCase):
    def setUp(self):
        self.span = (20, 44, "postings", 4096, (45, 16384, 700, 800))
        self.walks = [
            (5, 10, {self.span}),
            (15, 20, {self.span}),
            (25, 30, {self.span}),
        ]
        self.types = {
            self.span[-1]: [("base", 0, 1), ("vector_directory", 1, 3), ("index", 3, 4)]
        }

    def label(self, ns, sector=20, size=8):
        return next(classify([(ns, sector, size)], self.walks, self.types))[1]

    def test_only_whole_stable_extents_bracketing_issue(self):
        self.assertEqual(self.label(11), "postings/vector_directory")
        self.assertEqual(self.label(18, 36), "postings/index")
        self.assertEqual(self.label(22, 28, 16), "postings/mixed")
        self.assertEqual(self.label(22, 36, 9), UNKNOWN)
        self.assertEqual(self.label(22, 19), UNKNOWN)
        self.assertEqual(self.label(7), UNKNOWN)
        self.assertEqual(self.label(29), UNKNOWN)

    def test_reused_sector_and_incomplete_file_are_not_proof(self):
        before = self.walks[0]
        self.walks[1] = (15, 20, {(*self.span[:-1], (46, 16384, 700, 800))})
        self.assertEqual(self.label(13), UNKNOWN)
        self.walks[0] = (5, 10, {(*self.span[:3], 0, self.span[-1])})
        self.walks[1] = (15, 20, before[2])
        self.assertEqual(self.label(13), UNKNOWN)
        self.assertEqual(family_at([], 4096, 4096), "unknown")
        self.assertEqual(family_at([("mixed", 1, 2)], 4096, 4096), "mixed")

    def test_ambiguous_extent_rejected(self):
        for _, _, spans in self.walks:
            spans.add((30, 38, "other", 0, (46, 4096, 800, 900)))
        with self.assertRaises(ValueError):
            self.label(11)

    def test_table_modification_time_is_aggregated_without_file_identity(self):
        table = (20, 44, "lsm_tables", 0, (45, 16384, 16, 19))
        for _, _, spans in self.walks:
            spans.clear()
            spans.add(table)
        self.assertEqual(self.label(22), "lsm_tables@16")
        data = {
            "samples": 3,
            "drift_ns": 0,
            "start_ns": 2,
            "end_ns": 30,
            "reads": [(22, f"lsm_tables@{t}", 4096) for t in (4, 16, 18, 20, 23)],
        }
        spans = {
            key: {
                "start_unix_ns": a,
                "end_unix_ns": b,
                "device": {"reads": n, "bytes": n * 4096},
            }
            for key, a, b, n in (("merge", 10, 18, 0), ("search", 20, 26, 5))
        }
        result = summarize(data, spans)["search"]
        self.assertEqual(result["reads"], {"lsm_tables": 5})
        self.assertEqual(
            result["table_reads_by_mtime"],
            {"before_intervals": 1, "merge": 1, "gap": 1, "search": 1, "uncertain": 1},
        )
        data["reads"].append((22, "lsm_tables@bad", 4096))
        with self.assertRaisesRegex(ValueError, "invalid table timestamp"):
            summarize(data, spans)

    def test_read_event_clock_and_filter(self):
        record = "task 3.77: block_rq_issue: 253,16 RA 16384 () 126 + 32 [worker]"
        self.assertEqual(event(record, "253,16"), (3770000000, 126, 32))
        for bad in (
            record.replace(" RA ", " W "),
            record.replace("253,16", "253,17"),
            record.replace("+ 32", "+ 0"),
        ):
            with self.assertRaises(ValueError):
                event(bad, "253,16")

    def test_intervals_expose_counter_discrepancies(self):
        data = {
            "samples": 4,
            "drift_ns": 0,
            "start_ns": 2,
            "end_ns": 30,
            "reads": [
                (11, "postings/vector_directory", 4096),
                (17, "lsm_tables", 8192),
                (18, UNKNOWN, 4096),
            ],
        }
        phases = {
            "search": {
                "start_unix_ns": 11,
                "end_unix_ns": 17,
                "device": {"reads": 2, "bytes": 8192},
            },
            "idle": {
                "start_unix_ns": 17,
                "end_unix_ns": 20,
                "device": {"reads": 2, "bytes": 12288},
            },
        }
        report = summarize(data, phases)
        with_update = summarize(
            data,
            {
                "update": dict(phases["search"], start_unix_ns=1, end_unix_ns=9),
                **phases,
            },
        )
        self.assertEqual(with_update.pop("update"), {"status": "capture_started_late"})
        self.assertEqual(with_update, report)
        self.assertEqual(report["search"]["read_4k"], {"postings/vector_directory": 1})
        self.assertEqual(report["search"]["request_delta"], -1)
        self.assertEqual(report["search"]["byte_delta"], -4096)
        self.assertEqual(report["idle"]["reads"], {"lsm_tables": 1, UNKNOWN: 1})
        self.assertEqual(report["idle"]["byte_delta"], 0)
        for overrides in (
            {"start_ns": 12},
            {"end_ns": 19},
            {"drift_ns": 3000000},
            {"samples": 1},
        ):
            with self.assertRaises(ValueError):
                summarize({**data, **overrides}, phases)
        phases["idle"]["start_unix_ns"] = 16
        with self.assertRaises(ValueError):
            summarize(data, phases)

    def test_reject_invalid_volume_and_unbounded_duration(self):
        for volume, seconds in (("../fixture", 1), ("a" * 64, 91), ("a" * 64, 0)):
            with self.assertRaises(ValueError):
                capture(volume, seconds)
