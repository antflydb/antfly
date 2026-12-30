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
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import passage_retained_pressure as pressure
from passage_retained_report import comparison


def fixture():
    history = pressure.PageHistory()
    samples = []
    for i, (name, mask) in enumerate(
        [
            ("start", 0),
            ("open", 0),
            ("idle", 0),
            ("pass1", 3),
            ("pass1", 1),
            ("pass2", 3),
            ("pass2", 2),
        ]
    ):
        samples.append(
            dict(
                phase=name,
                completed=1 + (i - 3) % 2 if i > 2 else 0,
                observer_s=0.05,
                db_anon=12,
                memory_io=dict(
                    anon=15,
                    file=32,
                    rios=i,
                    rbytes=4096 * i,
                    wios=0,
                    wbytes=0,
                    pgmajfault=i,
                    workingset_refault_file=i,
                ),
                groups={
                    k: history.observe(k, 2, mask) for k in pressure.KINDS.values()
                },
            )
        )
    q = dict(
        elapsed_ns=1500000,
        matched=True,
        leaves=100,
        reranked=21,
        leaf_ns=200,
        metadata_ns=101,
        artifact_ns=130,
        projection_ns=82,
        io=dict(reads=1, bytes=4096, writes=0, written=0),
    )
    rows = [pressure.summarize([q, q]) | {"digest": "private-order"} for _ in range(2)]
    return dict(
        stamp="private-inventory",
        open_ns=142000,
        passed=True,
        exit_code=0,
        page_size=4096,
        stride=1,
        idle_s=10,
        samples=samples,
        passes=rows,
    )


class RetainedPressureTest(unittest.TestCase):
    def test_stage_accounting(self):
        row = dict(
            stage_io=dict(
                other=dict(spans=2, reads=1, bytes=4096),
                rerank=dict(spans=2, reads=2, bytes=8192),
                payload=dict(spans=1, reads=4, bytes=16384),
            ),
            io=dict(reads=7, bytes=28672),
        )
        self.assertIsNone(pressure.stage_totals([{}]))
        self.assertEqual(8, pressure.stage_totals([row, row])["payload"]["reads"])
        traced = fixture()
        for p in traced["passes"]:
            p["stage_io"] = row["stage_io"]
            p["io"].update(row["io"])
        self.assertEqual(
            4, comparison([traced])[0]["passes"][0]["stage_io"]["payload"]["reads"]
        )
        with self.assertRaisesRegex(ValueError, "stage sampling"):
            comparison([fixture(), traced])
        del traced["passes"][0]["stage_io"]
        with self.assertRaisesRegex(ValueError, "stage sampling"):
            comparison([traced])
        with self.assertRaises(ValueError):
            pressure.stage_totals([row, {}])
        with self.assertRaises(ValueError):
            pressure.stage_totals([row | {"io": {"reads": 8, "bytes": 28672}}])
        for key, bad in (("spans", 0), ("reads", -1), ("bytes", True)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                broken = row["stage_io"] | {
                    "payload": row["stage_io"]["payload"] | {key: bad}
                }
                pressure.stage_totals([row | {"stage_io": broken}])

    def test_returns_are_distinct_from_io(self):
        [report] = comparison([fixture()])
        self.assertNotIn("private", json.dumps(report))
        self.assertEqual(report["idle"]["rios"], 1)
        first, second = report["passes"]
        self.assertEqual(first["interval"]["pages"]["vector"]["returned"], 0)
        self.assertEqual(second["interval"]["pages"]["vector"]["returned"], 1)
        self.assertEqual(second["interval"]["pages"]["posting"]["evicted"], 1)
        self.assertEqual(second["request_io"]["bytes"], 8192)
        self.assertEqual(second["latency_ms"]["95"], 1.5)

    def test_refuse_incompatible_samples(self):
        for field, value in (
            ("stamp", "other"),
            ("exit_code", 1),
            ("passed", False),
            ("stride", 2),
            ("oom", 1),
            ("idle_s", 1),
            ("page_size", 16384),
            ("open_ns", 0),
        ):
            with self.subTest(field=field), self.assertRaises(ValueError):
                comparison([fixture(), fixture() | {field: value}])
        for field, value in (("digest", "different"), ("ordered_mismatches", 1)):
            probe = fixture()
            probe["passes"][1][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                comparison([probe])

    def test_refuse_corrupt_counters(self):
        for field in ("returned", "resident", "evicted", "pages"):
            probe = fixture()
            probe["samples"][-1]["groups"]["posting"][field] += 1
            with self.subTest(field=field), self.assertRaises(ValueError):
                comparison([probe])
        probe = fixture()
        probe["samples"][4]["memory_io"]["rios"] = 0
        with self.assertRaises(ValueError):
            comparison([probe])

    def test_incomplete_series(self):
        probe = fixture()
        probe["samples"].pop()
        with self.assertRaises(ValueError):
            comparison([probe])
        history = pressure.PageHistory()
        history.observe("vec", 2, 1)
        with self.assertRaises(ValueError):
            history.observe("vec", 1, 1)

    def test_reject_impossible_returns_and_timings(self):
        probe = fixture()
        # Counts balance, but a page cannot return before its first appearance.
        probe["samples"][3]["groups"]["vector"].update(new=1, returned=1)
        with self.assertRaises(ValueError):
            comparison([probe])
        for value in (0, float("nan"), float("inf"), 3.5):
            probe = fixture()
            probe["passes"][0]["latency_ms"]["95"] = value
            with self.assertRaises(ValueError):
                comparison([probe])


if __name__ == "__main__":
    unittest.main()
