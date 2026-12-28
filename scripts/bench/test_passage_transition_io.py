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

from passage_transition_io import (
    maintenance_summary,
    ordinal_summary,
    transition_io,
    verify_intervals,
)


class PhaseTests(unittest.TestCase):
    def test_ordinal_misses_and_changed_proofs_are_independent(self):
        def event(**changes):
            row = dict(
                end_unix_ns=4,
                requested=10,
                aligned=True,
                proof_changed=True,
                positions=dict(
                    hit=1, empty=3, busy=0, different_source=0, conflict=0, incomplete=5
                ),
                hits=4,
                partial=3,
                ranges=1,
                private_key="never return this",
            )
            row.update(changes)
            return "test prefix ordinal_io " + json.dumps(row)

        bounds = {"dense": (1, 5)}
        result = ordinal_summary(
            [event(), event(proof_changed=False), event(end_unix_ns=5)], bounds
        )
        self.assertNotIn("private_key", str(result))
        raced = ordinal_summary([event(partial=6, hits=7)], bounds)
        self.assertEqual(raced["dense"]["changed"]["hits"], 7)
        self.assertEqual(result["dense"]["changed"]["empty"], 3)
        self.assertEqual(result["dense"]["same"]["hits"], 4)
        self.assertEqual(result["outside"]["changed"]["bypass"], 1)
        for bad in (
            dict(hits=5),
            dict(requested=8),
            dict(ranges=9),
            dict(proof_changed=1),
            dict(positions=None),
        ):
            with self.assertRaises(ValueError):
                ordinal_summary([event(**bad)], bounds)

    def test_lsm_paths_do_not_double_count_shared_memory_or_device_bytes(self):
        def sample(a, b):
            return "maintenance_io " + json.dumps(
                dict(
                    kind="lsm",
                    start_unix_ns=3,
                    end_unix_ns=9,
                    thread_read_bytes=123,
                    thread_written_bytes=1,
                    major_faults=0,
                    lsm=dict(work="compaction", before=a, after=b),
                )
            )

        events = [
            sample(dict(anonymous=1), dict(anonymous=9, cache=4)),
            sample(dict(anonymous=3), dict(anonymous=1)),
        ]
        data = maintenance_summary(events, {"quiet": (1, 10)})["quiet"]["lsm"]
        self.assertEqual(data["thread_read_bytes"], 246)
        work = data["by_work"]["compaction"]
        self.assertEqual(work["thread_read_bytes"], 246)
        self.assertEqual(work["anonymous"], dict(samples=2, min_delta=-2, max_delta=8))
        self.assertNotIn("cache", work)
        with self.assertRaises(ValueError):
            maintenance_summary(
                [events[0].replace("compaction", "unknown")], {"quiet": (1, 10)}
            )

    def test_whole_operations_and_crossing_are_disjoint(self):
        def event(begin, end, kind="lsm"):
            return "worker maintenance_io " + json.dumps(
                {
                    "kind": kind,
                    "start_unix_ns": begin,
                    "end_unix_ns": end,
                    "thread_read_bytes": 1024,
                    "thread_written_bytes": 512,
                    "major_faults": 1,
                }
            )

        bounds = {"quiet": (100, 200), "post_idle_search": (200, 300)}
        spans = [
            event(100, 200),
            event(110, 180),
            event(190, 210, "posting_checkpoint"),
            event(200, 201),
            event(300, 310),
        ]
        result = maintenance_summary(spans, bounds)
        self.assertEqual(result["quiet"]["lsm"]["thread_read_bytes"], 2048)
        self.assertEqual(result["post_idle_search"]["lsm"]["operations"], 1)
        cross = result["crossing_quiet_post_idle_search"]["posting_checkpoint"]
        self.assertEqual(cross["thread_read_bytes"], 1024)
        self.assertEqual(result["outside"]["lsm"]["major_faults"], 1)
        for bad in ([], [event(200, 100)], [event(1, 2, "not_a_worker")]):
            with self.assertRaises(ValueError):
                maintenance_summary(bad, bounds)
        with self.assertRaises(ValueError):
            maintenance_summary(spans, {"a": (10, 20), "b": (15, 30)})

    def timeline(self):
        phases = [
            "cutover",
            "lexical",
            "dense",
            "hybrid",
            "start_idle",
            "end_idle",
            "after_idle",
            "before_restart",
        ]
        return [
            {
                "phase": phase,
                "t": float(i),
                "anon": 100 - i,
                "file": i,
                "pgmajfault": i,
                "workingset_refault_file": i,
                "io": {
                    "read_ops": reads,
                    "write_ops": i,
                    "read_bytes": reads * 4096,
                    "write_bytes": i * 4096,
                    "cpu_s": i / 2,
                },
            }
            for i, (phase, reads) in enumerate(
                zip(phases, [0, 0, 0, 0, 0, 10, 730, 0], strict=True)
            )
        ]

    def test_query_rereads_never_count_as_quiet_io(self):
        rows = self.timeline()
        rows[1]["unrecognized"] = "ignore"
        result = transition_io(map(json.dumps, rows))
        self.assertEqual(result["quiet"]["read_ops"], 10)
        self.assertEqual(result["post_idle_search"]["read_ops"], 720)
        self.assertEqual(result["quiet"]["anon_after"], 95)
        self.assertNotIn("ignore", json.dumps(result))

    def test_missing_reordered_or_reset_never_compares(self):
        rows = self.timeline()
        for invalid in (
            rows[:-2],
            rows[:5] + rows[6:],
            rows[:4] + rows[3:],
            rows[:5] + rows[6:7] + rows[5:6],
        ):
            with self.assertRaises(ValueError):
                transition_io(map(json.dumps, invalid))
        rows[6]["io"]["read_ops"] = 8
        with self.assertRaisesRegex(ValueError, "reset"):
            transition_io(map(json.dumps, rows))

    def test_worker_bytes_stay_separate_from_cgroup_counts(self):
        rows = self.timeline()
        for row in rows:
            row["t"] += 1_700_000_000
        start = 1_700_000_004_000_000_000
        event = {
            "kind": "posting_checkpoint",
            "start_unix_ns": start + 1,
            "end_unix_ns": start + 800_000_000,
            "thread_read_bytes": 8192,
            "thread_written_bytes": 32768,
            "major_faults": 1,
            "extra": "ignore",
        }
        log = ["unrelated output", "maintenance_io " + json.dumps(event)]
        observed = transition_io(map(json.dumps, rows), log)
        self.assertEqual(observed["quiet"]["read_bytes"], 40960)
        quiet = observed["maintenance"]["quiet"]["posting_checkpoint"]
        self.assertEqual(quiet["thread_read_bytes"], 8192)
        self.assertNotIn("ignore", json.dumps(observed))
        self.assertNotIn("post_idle_search", observed["maintenance"])

    def test_nested_catchup_counters_stay_separate(self):
        from passage_transition_io import catchup_summary

        rows = [
            {
                "kind": kind,
                "stage": stage,
                "start_unix_ns": begin,
                "end_unix_ns": end,
                "thread_read_bytes": 512,
                "thread_written_bytes": 0,
                "thread_cpu_us": 1,
            }
            for kind, stage, begin, end in [
                ("dense_vector", "apply", 110, 185),
                ("dense_batch", "coverage", 112, 180),
                ("bookkeeping", "markers", 115, 150),
                ("bookkeeping", "markers", 155, 160),
                ("bookkeeping", "markers", 205, 220),
            ]
        ]
        result = catchup_summary(rows, {"update": (1, 99), "full_index": (100, 200)})
        self.assertEqual(result["full_index"]["dense_vector.apply"]["wall_ns"], 75)
        self.assertEqual(result["full_index"]["dense_batch.coverage"]["wall_ns"], 68)
        markers = result["full_index"]["bookkeeping.markers"]
        self.assertEqual(markers["count"], 2)
        self.assertEqual(markers["wall_ns"], 40)
        self.assertEqual(markers["max_ns"], 35)
        self.assertEqual(markers["thread_read_bytes"], 1024)

    def test_interval_gate_requires_complete_comparable_device_and_truth(self):
        rows = [
            {
                "phase": name,
                "start_unix_ns": 100 + i * 2,
                "end_unix_ns": 101 + i * 2,
                "process_read_bytes": None,
                "process_written_bytes": None,
                "duration_ns": 1,
                "device": {"reads": 1, "writes": 2, "bytes": 512, "written": 1024},
            }
            for i, name in enumerate(
                [
                    "indexed",
                    "consolidation",
                    "quiet",
                    "idle",
                    "intervention",
                    "reopened",
                    "warm",
                ]
            )
        ]
        truth = [{"queries": 4, "matches": 27, "total": 40}]
        result = verify_intervals(rows, truth, 4)
        self.assertEqual(result["recall_at_10"], 27 / 40)
        self.assertIn("post_idle_search", result["intervals"])
        progress = [
            dict(rows[0], phase=name, start_unix_ns=t, end_unix_ns=t + 20)
            for name, t in zip(("update", "ack_sample", "full_index"), (10, 40, 70))
        ]
        stage = {
            "kind": "dense_vector",
            "stage": "apply",
            "start_unix_ns": 24,
            "end_unix_ns": 80,
            "thread_read_bytes": 512,
            "thread_written_bytes": 1024,
            "thread_cpu_us": 2,
            "extra": "private",
        }
        wait = dict(stage, kind="client", stage="derived", start_unix_ns=71)
        recovery = dict(progress[0], phase="recovery", end_unix_ns=90)
        recovered = verify_intervals(
            rows, truth, 4, progress=[recovery], stages=[stage]
        )
        self.assertNotIn("update", recovered["intervals"])
        self.assertEqual(
            recovered["catchup_stages"]["recovery"]["dense_vector.apply"]["wall_ns"],
            56,
        )
        with self.assertRaises(ValueError):
            verify_intervals(rows, truth, 4, progress=[recovery, *progress])
        seen = verify_intervals(
            rows, truth, 4, progress=progress, stages=[stage, wait]
        )["catchup_stages"]
        self.assertEqual(
            seen["crossing"]["dense_vector.apply"]["thread_read_bytes"], 512
        )
        self.assertEqual(seen["full_index"]["client.derived"]["wall_ns"], 9)
        self.assertNotIn("private", json.dumps(seen))
        for bad in (
            [],
            progress[1:],
            progress[::-1],
            [*progress[:2], dict(progress[2], end_unix_ns=101)],
        ):
            with self.assertRaises(ValueError):
                verify_intervals(rows, truth, 4, progress=bad)
        for bad in (dict(stage, stage="private"), dict(stage, thread_cpu_us=-1)):
            with self.assertRaises(ValueError):
                verify_intervals(rows, truth, 4, progress=progress, stages=[bad])
        for invalid in [rows[:-1], rows[1:], rows + rows]:
            with self.assertRaises(ValueError):
                verify_intervals(invalid, truth, 4)
        with self.assertRaises(ValueError):
            verify_intervals(rows, truth, 5)
        for fields in (
            {"start_unix_ns": 0},
            {"start_unix_ns": rows[1]["start_unix_ns"]},
            {"end_unix_ns": rows[2]["start_unix_ns"] - 1},
        ):
            with self.assertRaisesRegex(ValueError, "interval clock"):
                verify_intervals(rows[:2] + [rows[2] | fields] + rows[3:], truth, 4)
        rows[2]["device"] = None
        with self.assertRaises(ValueError):
            verify_intervals(rows, truth, 4)
