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
import tempfile
import unittest
from pathlib import Path

from vdb_scale import checkpoint_summary, dense_ready, progress_summary, row


class ScaleTests(unittest.TestCase):
    def records(self, *values):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "progress"
        path.write_text(
            "".join(
                json.dumps(
                    {
                        "table": "replacement",
                        "dense": {
                            "dense_posting_frontier": dict(
                                zip(
                                    (
                                        "durable",
                                        "applied",
                                        "searchable",
                                        "consolidated",
                                    ),
                                    v,
                                )
                            )
                        },
                    }
                )
                + "\n"
                for v in values
            )
        )
        return path

    def test_unknown_publication_is_not_zero(self):
        rec = progress_summary(self.records((45, 45, None, 0), (64, 64, 64, 64)))
        self.assertEqual(rec["searchable_advances"], 0)
        self.assertEqual(rec["unknown_searchable"], 1)
        self.assertIsNone(
            progress_summary(self.records((45, 45, None, None)))[
                "max_durable_searchable_gap"
            ]
        )

    def test_frontier_debt(self):
        rec = progress_summary(self.records((1, 1, 1, 1), (6, 5, 4, 1), (8, 8, 8, 8)))
        self.assertEqual(rec["advances_ahead_of_consolidation"], 1)
        self.assertEqual(rec["max_durable_searchable_gap"], 2)
        for bad in [(2, 3, None, None), (2, 1, 2, 1), (2, 1, 1, 2)]:
            with self.assertRaises(ValueError):
                progress_summary(self.records(bad))

    def test_acknowledgement_does_not_establish_visibility(self):
        s = {
            "total_indexed": 42,
            "query_visible_doc_count": 42,
            "publication": {"complete": True},
            "backfill_state": "ready",
        }
        self.assertTrue(dense_ready(s, 42))
        for change in [
            {"query_visible_doc_count": 41},
            {"backfill_state": "rebuilding"},
            {"dense_publish_pending": True},
            {"publication": {}},
        ]:
            self.assertFalse(dense_ready(s | change, 42))

    def test_log_scope(self):
        p = self.records()
        p.write_text(
            "other written_bytes=10\ndense checkpoint handoff generation=2 completed_wait_ns=2000000 install_ns=500000 written_bytes=14\n"
        )
        s = checkpoint_summary(p)
        self.assertEqual(s["written_bytes"], 14)
        self.assertEqual(s["publication_wait_ms"]["max"], 2)
        self.assertEqual(s["install_ms"]["max"], 0.5)

    def test_optional_experiments_are_isolated(self):
        from vdb_scale import arm_args

        self.assertEqual(arm_args("shipping"), [])
        candidate = arm_args("candidate")
        experiment = arm_args("incremental")
        self.assertEqual(candidate, experiment[: len(candidate)])
        flag = "ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1"
        self.assertNotIn(flag, candidate)
        self.assertIn(flag, experiment)
        with self.assertRaises(ValueError):
            arm_args("typo")

    def test_checkpoint_work_is_distinct_from_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            path.write_text(
                "dense checkpoint worker build_wall_ns=70000000 build_pause_ns=5000000\n"
                "dense checkpoint handoff kind=delta completed_wait_ns=3000000 "
                "install_ns=1000000 written_bytes=99\n"
                "dense checkpoint delta scan rebuild_ns=40000000\n"
            )
            rec = checkpoint_summary(path)
            self.assertEqual(rec["by_kind"]["delta"]["written_bytes"], 99)
            self.assertEqual(rec["stages_ms"]["build_wall"]["max"], 70)
            self.assertEqual(rec["stages_ms"]["rebuild"]["max"], 40)
            self.assertEqual(rec["publication_wait_ms"]["max"], 3)
            self.assertNotIn("rebase", rec["stages_ms"])

    def test_schedule_accepts_reordering_and_rejects_partial_results(self):
        from vdb_scale import serving_counts

        samples = [
            {"i": 2, "skip": True},
            {"i": 0, "ms": 20},
            {"i": 1, "error": "read"},
        ]
        self.assertEqual(
            serving_counts(samples), {"arrivals": 3, "skips": 1, "errors": 1}
        )
        with self.assertRaisesRegex(ValueError, "final scheduled arrival"):
            serving_counts(samples, 1.51)
        self.assertEqual(serving_counts(samples, 1.5)["arrivals"], 3)
        for bad in [
            samples[:2],
            [samples[1]] * 2,
            [{"i": 0, "ms": 4, "error": "read"}],
        ]:
            with self.assertRaises(ValueError):
                serving_counts(bad)

    def test_checkpoint_ratio_excludes_ambiguous_empty_and_abandoned_builds(self):
        start = "dense posting checkpoint build started generation={} sequence=9 kind=delta wal_prefix_bytes={}\n"
        end = "dense checkpoint handoff generation={} sequence=9 kind=delta completed_wait_ns=0 install_ns=0 written_bytes={}\n"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            path.write_text(
                start.format(1, 20)
                + start.format(2, 1)
                + start.format(2, 2)
                + end.format(1, 80)
                + end.format(2, 900)
                + start.format(3, 0)
                + end.format(3, 7)
                + start.format(4, 1000)
                + end.format(5, 8)
            )
            rec = checkpoint_summary(path)
            self.assertEqual(rec["written_bytes"], 995)
            ratio = rec["wal_comparison"]
            self.assertEqual(ratio["pairs"], 1)
            self.assertEqual(ratio["excluded_handoffs"], 3)
            self.assertEqual(ratio["segment_per_wal_byte"], 4)

    def test_streamed_oracle_preserves_ties_across_blocks(self):
        import importlib.util

        if not importlib.util.find_spec("numpy"):
            self.skipTest("requires benchmark dependencies")
        from vdb_prefix import exact

        questions = [[1, 0], [0, 1]]
        blocks = [
            ([6, 2, 3], [[1, 0], [0, 3], [2, 0]]),
            ([1, 4, 7], [[5, 0], [0, 1], [-1, 0]]),
        ]
        self.assertEqual(exact(questions, blocks, 2), [[1, 3], [2, 4]])
        with self.assertRaises(ValueError):
            exact(questions, [([1], [[0, 0]])], 1)

    def test_mixed_document(self):
        r = row(987, "abc")
        self.assertEqual(r["_embeddings"], {"vec": "abc"})
        self.assertIn("item987", r["body"])
        self.assertEqual(r, row(987, "abc"))

    def test_full_preflight_pins_both_digests_before_container_creation(self):
        import hashlib
        from types import SimpleNamespace
        from unittest.mock import patch

        import vdb_scale
        import vdb_scale_inputs

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / "antfly"
            binary.write_bytes(b"fixture")
            args = SimpleNamespace(
                output=root / "run",
                binary=binary,
                dataset=root,
                arm="shipping",
                rows=vdb_scale.N,
                preload=65536,
                batch=128,
            )
            with (
                patch.dict("sys.modules", {"httpx": SimpleNamespace()}),
                patch.object(vdb_scale_inputs, "stage") as stage,
                patch.object(vdb_scale, "queries", return_value=[]),
                patch.object(
                    vdb_scale, "run_cmd", side_effect=RuntimeError("stop at creation")
                ),
                self.assertRaisesRegex(RuntimeError, "stop at creation"),
            ):
                vdb_scale.run(args)
            stage.assert_called_once_with(root)
            rec = json.loads((args.output / "summary.json").read_text())
            self.assertEqual(
                rec["binary_sha256"], hashlib.sha256(b"fixture").hexdigest()
            )
            self.assertEqual(
                rec["input_manifest_sha256"],
                hashlib.sha256(vdb_scale_inputs.MANIFEST.read_bytes()).hexdigest(),
            )
            self.assertFalse(rec["complete"])
