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

from hbc_lifecycle import summarize


def receipt():
    lines = [
        "checkpoint_gate ordered=true throughput_ok=true",
        "checkpoint_window_gate window=1 defaults_ns=100 candidate_ns=104",
        "checkpoint_live_pair defaults_ns=100 candidate_ns=103",
        "checkpoint_interleaved defaults_ns=100 candidate_ns=102",
    ]
    for arm in ("defaults", "rows"):
        for t in (10, 12, 14, 16, 20):
            lines.append(f"checkpoint_apply arm={arm} through={t} searchable={t}")
        lines += [
            f"checkpoint_window arm={arm} through=20",
            f"checkpoint_cumulative arm={arm} window=1 inserts=10 logical_bytes=200 apply_ns=10000000",
            f"checkpoint_recovery arm={arm} ordered=true inserted=10 recall_hits=7 recall_total=10",
            f"checkpoint_fragmentation arm={arm} phase=loaded debt_leaves=5 chunks=12",
            f"checkpoint_fragmentation arm={arm} phase=drained debt_leaves=0 chunks=0 wal=120 written=80",
            f"checkpoint_idle turns=1 arm={arm} work_ns=1000000000 wait_ns=2000000000 publish_ns=100 handoff_wait_ns=200 worker_ns=300",
        ]
        for phase in ("ingest", "published", "drain", "steady"):
            lines.append(
                f"checkpoint_device arm={arm} phase={phase} reads=2 writes=1 read_bytes=80 write_bytes=50"
            )
        for phase in (
            "ingest",
            "published_first",
            "drained_first",
            "published_warm",
            "drained_warm",
            "building_all",
            "live_pair",
            "interleaved",
        ):
            ns = (
                {"drained_warm": 104, "live_pair": 103, "interleaved": 102}.get(
                    phase, 100
                )
                if arm == "rows"
                else 100
            )
            lines.append(
                f"checkpoint_search arm={arm} phase={phase} probes=20 p95_ns={ns} overlap_ns=400 max_ns=109 lookup_ns=0 score_ns=0 rerank_ns=0 vector_load_ns=0"
            )
    return "\n".join(lines + ["1 passed; 0 skipped; 0 failed; 0 leaked."])


class Lifecycle(unittest.TestCase):
    def test_costs(self):
        rows = summarize(receipt())["rows"]
        self.assertEqual(rows["physical_bytes_per_insert"], 20)
        self.assertEqual(rows["apply_rows_s"], 1000)
        self.assertEqual(rows["work_s"], 1)
        self.assertEqual(rows["age_wait_s"], 2)

    def test_boundary(self):
        failed = (
            receipt()
            .replace("104", "105")
            .replace(
                "1 passed; 0 skipped; 0 failed; 0 leaked.",
                "error: SteadySearchRegression",
            )
        )
        self.assertFalse(summarize(failed)["steady_ok"])

    def test_incomplete_or_inconsistent(self):
        for old, new in (
            ("ordered=true", "ordered=false"),
            ("chunks=0", "chunks=3"),
            ("searchable=14", "searchable=13"),
            ("candidate_ns=103", "candidate_ns=102"),
            (
                "phase=building_all probes=20 p95_ns=100 overlap_ns=400",
                "phase=building_all probes=20 p95_ns=100 overlap_ns=0",
            ),
            ("probes=20", "probes=19"),
            ("phase=drain ", "phase=bad "),
            ("logical_bytes=200", "logical_bytes=201"),
            ("1 passed", "0 passed"),
        ):
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(receipt().replace(old, new, 1))
