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

import json
import unittest
from unittest.mock import patch

import passage_memory_crossover as probe


class TestProbe(unittest.TestCase):
    def records(self):
        lines = []

        def emit(label, **kwargs):
            lines.append(label + " " + json.dumps(kwargs))

        for phase in ("baseline", "indexed", "idle", "resumed", "closed"):
            emit(
                "memory_origins",
                phase=phase,
                cycle=0,
                names=["query", "ingestion"],
                bytes=[0, 0],
                sizes=[0, 0, 0],
                blocks=[0, 0],
            )
            emit(
                "memory_cycle",
                phase=phase,
                cycle=0,
                live=0,
                blocks=0,
                search_route="hbc",
                transient_first=0,
                transient_scan=0,
            )
            emit(
                "group_sample",
                phase=phase,
                kind="memory_cycle",
                events={"oom": 0, "oom_kill": 0},
                io={"rios": 1, "wios": 1, "rbytes": 4096, "wbytes": 4096},
            )
        return lines

    def check(
        self,
        lines,
        *,
        release=False,
        transient=False,
        construction=False,
        storage=False,
    ):
        with patch.object(
            probe,
            "transition_summary",
            return_value={"intervals": {"indexed": {"device": {"reads": 0}}}},
        ):
            return probe.check(
                [*lines, 'memory_progress {"cycle":0}'],
                3,
                owners=True,
                release=release,
                transient=transient,
                construction=construction,
                storage=storage,
            )

    def test_require_construction_slab_use_and_report_capacity_fallbacks(self):
        def lines(peak=32768, fallbacks=0):
            return self.records() + [
                "memory_construction_slabs "
                + json.dumps(dict(peak=peak, fallbacks=fallbacks))
            ]

        result = self.check(lines(fallbacks=3), construction=True)
        self.check(lines(2**30), storage=True)
        with self.assertRaises(ValueError):
            self.check(lines(2**31 + 32768), storage=True)
        self.assertEqual(result["construction_slabs"]["fallbacks"], 3)
        with self.assertRaises(ValueError):
            self.check(lines())
        for invalid in (
            self.records(),
            lines(0),
            lines(1),
            lines(2**30),
            lines(fallbacks=-1),
        ):
            with self.assertRaises(ValueError):
                self.check(invalid, construction=True)

    def test_allocation_bins_reconcile_per_owner_and_per_size(self):
        lines = self.records()
        record = json.loads(lines[0].split(" ", 1)[1])
        record.update(
            bytes=[10, 5], sizes=[2, 3, 10], sizes_by_owner=[[0, 0, 10], [2, 3, 0]]
        )
        lines[0] = "memory_origins " + json.dumps(record)
        self.check(lines)
        for matrix in ([[2, 3, 0], [0, 0, 10]], [[0, 1, 9], [2, 3, 0]], [[10], [5]]):
            record["sizes_by_owner"] = matrix
            lines[0] = "memory_origins " + json.dumps(record)
            with self.assertRaises(ValueError):
                self.check(lines)

    def test_consistent(self):
        result = self.check(self.records())
        self.assertEqual(len(result["groups"]), 5)
        self.assertEqual(len(result["origins"]), 5)

    def test_device_may_be_unbilled_only_at_baseline(self):
        def set_io(lines, index, io):
            group = json.loads(lines[index].split(" ", 1)[1])
            group["io"] = io
            lines[index] = "group_sample " + json.dumps(group)

        lines = self.records()
        set_io(lines, 2, None)
        self.check(lines)
        set_io(lines, -1, None)
        with self.assertRaisesRegex(ValueError, "cgroup I/O"):
            self.check(lines)
        with self.assertRaisesRegex(ValueError, "cgroup I/O"):
            self.check(
                self.records()[:-1]
                + [self.records()[-1].replace('"rios": 1', '"rios": 0')]
            )

    def test_unexpected_route(self):
        with self.assertRaisesRegex(ValueError, "HBC"):
            self.check([s.replace('"hbc"', '"exact"') for s in self.records()])

    def test_reference(self):
        settings = {
            "ANTFLY_BENCH_MEMORY_ROWS": 2048,
            "ANTFLY_BENCH_MEMORY_SEED_OFFSET": 0,
            "ANTFLY_BENCH_MEMORY_TRANSITION_QUERIES": 16,
        }
        control = dict(
            settings=settings, recall_at_10=0.75, passes=[dict(ordered="abc")]
        )
        probe.compare(control, control)
        for change in (
            dict(settings=dict(settings, ANTFLY_BENCH_MEMORY_SEED_OFFSET=1)),
            dict(recall_at_10=0.74),
            dict(passes=[dict(ordered="abc"), dict(ordered="def")]),
        ):
            with self.assertRaises(ValueError):
                probe.compare(control, dict(control, **change))

    def test_reject_missing_or_moved_gauge(self):
        lines = self.records()
        lines[2], lines[5] = lines[5], lines[2]
        with self.assertRaisesRegex(ValueError, "missing memory"):
            self.check(lines)
        with self.assertRaisesRegex(ValueError, "missing memory"):
            self.check(self.records()[:-1])

    def test_unexercised_intervention(self):
        with self.assertRaisesRegex(ValueError, "transient admission"):
            self.check(self.records(), transient=True)
        with self.assertRaisesRegex(ValueError, "unexercised"):
            self.check(
                self.records() + ['memory_block_release {"bytes":0}'], release=True
            )

    def test_bad_ledger_or_oom(self):
        for before, after in [
            ('"oom": 0', '"oom": 1'),
            ('"bytes": [0, 0]', '"bytes": [0, 1]'),
            ('"live": 0', '"live": 42'),
        ]:
            with self.assertRaises(ValueError):
                self.check([s.replace(before, after) for s in self.records()])
