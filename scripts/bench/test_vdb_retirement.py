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

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from vdb_retirement import (
    check_validation,
    INVENTORY,
    inventory,
    observe_lifecycle,
    retired,
)
from vdb_scale import arm_args


class Retirement(unittest.TestCase):
    def setUp(self):
        self.layout = dict(
            checkpoint_generation=5,
            overlay_depth=0,
            segments=1,
            debt_leaves=0,
            debt_runs=0,
            debt_chunks=0,
        )
        self.view = dict(target=9, searchable=9, consolidated=9, layout=self.layout)
        self.files = dict(
            linked_bytes=120,
            posting_bytes=100,
            segment_sets=[["segment-5.afps"]],
            deleted_mapping=False,
            deleted_open_bytes=0,
            unstable=False,
        )

    def test_incomplete_observations(self):
        self.assertTrue(retired(self.view, self.files))
        for key in ("target", "consolidated", "searchable"):
            self.assertFalse(retired(dict(self.view, **{key: 8}), self.files))
        for key in (
            "debt_runs",
            "debt_chunks",
            "debt_leaves",
            "overlay_depth",
            "segments",
            "checkpoint_generation",
        ):
            self.assertFalse(
                retired(
                    dict(self.view, layout=dict(self.layout, **{key: 2})), self.files
                )
            )
        for key in ("unstable", "deleted_mapping", "deleted_open_bytes"):
            self.assertFalse(retired(self.view, dict(self.files, **{key: 1})))
        for groups in (
            [],
            [["segment-5.afps", "segment-3.afps"]],
            [["segment-5.afps"]] * 2,
        ):
            self.assertFalse(retired(self.view, dict(self.files, segment_sets=groups)))

    def simulate(self, view, limit=30):
        now = [0]

        def sleep(t):
            now[0] += t

        result = {"initial": dict(self.files, linked_bytes=150), "samples": []}
        observe_lifecycle(
            view,
            lambda: self.files,
            lambda i: (i, now[0] > 0),
            lambda: now[0],
            lambda a, b: b - a,
            lambda: None,
            result,
            clock=lambda: now[0],
            sleep=sleep,
            limit=limit,
        )
        return result

    def test_requires_stable_repeat_and_detects_changed_ranks(self):
        r = self.simulate(lambda: self.view)
        self.assertEqual(r["settled_s"], 5)
        self.assertEqual(r["sampled_peak_bytes"], 150)
        self.assertEqual(r["changed"], 32)
        self.assertEqual(r["retained"], self.files)

    def test_deadline_during_sleep_does_not_start_another_wave(self):
        result = self.simulate(lambda: self.view, limit=5)
        self.assertEqual(result["outcome"], "deadline")
        self.assertEqual(len(result["windows"]), 1)
        self.assertEqual(result["changed"], 0)

    def test_probe_to_recall_handoff(self):
        result = {"rankings": ["a", "b"], "changed": 0}
        check_validation(result, ["a", "c", "d"])
        self.assertEqual(result["changed"], 1)

    def test_publication_during_query_cannot_certify_retirement(self):
        states = iter([self.view, dict(self.view, consolidated=8)] * 10)
        r = self.simulate(lambda: next(states))
        self.assertEqual(r["outcome"], "deadline")
        self.assertNotIn("retained", r)
        self.assertIn("transition", r["latency_ms"])

    def test_independent_flags(self):
        self.assertEqual(arm_args("shipping"), [])
        self.assertEqual(
            arm_args("adaptive_checkpoint"),
            ["-e", "ANTFLY_EXPERIMENT_ADAPTIVE_CHECKPOINT=1"],
        )
        self.assertIn("ANTFLY_EXPERIMENT_STORAGE_IO=1", arm_args("adaptive_isolated"))
        self.assertIn(
            "ANTFLY_EXPERIMENT_HOT_POSTING_MIB=256", arm_args("adaptive_protected")
        )

    def test_guest_inventory_hardlinks_and_mapping(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "posting-segments").mkdir()
            f = root / "posting-segments/segment-5.afps"
            f.write_bytes(b"a" * 4096)
            (f.parent / "alias").hardlink_to(f)
            (root / "fd").mkdir()

            def run(*args, **kw):
                self.assertEqual(args[-1], INVENTORY)
                code = INVENTORY.replace("/proc/1", d).replace("/data/db", d)
                return subprocess.check_output([sys.executable, "-c", code], text=True)

            (root / "maps").write_text(d + "/file (deleted)\n")
            v = inventory(run, "fixture")
            self.assertTrue(v["deleted_mapping"])
            self.assertEqual(v["segment_sets"], [["segment-5.afps"]])
            (f.parent / "segment-6.afps").hardlink_to(f)
            v = inventory(run, "fixture")
            self.assertEqual(v["segment_sets"], [["segment-5.afps", "segment-6.afps"]])
            self.assertEqual(v["posting_bytes"], f.stat().st_blocks * 512)

    def test_live_delta_is_not_an_obsolete_file(self):
        from vdb_lifecycle_report import stable_postings

        view = dict(self.view, layout=dict(self.layout, segments=2))
        files = dict(self.files, segment_sets=[["segment-4.afps", "segment-5.afps"]])
        self.assertFalse(retired(view, files))
        windows = [
            dict(before=view, after=view, elapsed_s=t, files=files) for t in [10, 15]
        ]
        probe = dict(pre_restart=files, post_restart=files, windows=windows)
        r = dict(
            posting_lifecycle=probe,
            replacement_warm={"start": view, "end": view},
            reopened_warm={"start": view, "end": view},
            replacement_status={"dense_replay_target_sequence": 9},
        )
        self.assertEqual(stable_postings(r)["segments"], 2)
        for changed in (
            dict(files, deleted_mapping=True),
            dict(files, posting_bytes=99),
            dict(files, segment_sets=files["segment_sets"] * 2),
        ):
            probe["post_restart"] = changed
            self.assertIsNone(stable_postings(r))
        probe["post_restart"] = files
        debt = dict(view, layout=dict(view["layout"], debt_leaves=1))
        r["replacement_warm"]["end"] = debt
        self.assertIsNone(stable_postings(r))
        r["replacement_warm"]["end"] = view
        windows[0]["before"] = debt
        self.assertIsNone(stable_postings(r))
        windows[0]["before"] = self.view
        self.assertIsNone(stable_postings(r))

    def test_report_checks_ordered_results_and_device_before_pairing(self):
        from passage_write_stall import summary
        from vdb_control import MATCH
        from vdb_lifecycle_report import compare
        from vdb_scale import MATCHED_LIMITS

        cap = dict(MATCHED_LIMITS, device="8:1", path="/dev/sda", riops=3000)
        io = {"8:1": {"rbytes": 20}}
        probe = self.simulate(lambda: self.view)
        probe.update(
            changed=0,
            probe_sha256="a" * 64,
            io=io,
            pre_restart=self.files,
            post_restart=self.files,
        )
        times = [10] * 128
        wave = dict(start=self.view, end=self.view, ordered_ms=times, ms=summary(times))
        r = dict.fromkeys(MATCH, "same")
        r.update(
            arm="shipping",
            flags=[],
            rows=1250000,
            initial_rows=1000000,
            acknowledged=250000,
            seed_sha256="a" * 64,
            read_cap=dict.fromkeys(("initial", "pre_restart", "reopened"), cap),
            audit_mode="vectors",
            recovery_audit=dict(
                documents=1250000,
                vectors=1250000,
                ids_sha256="a" * 64,
                pages=10000,
                elapsed_s=4,
            ),
            posting_lifecycle=probe,
            replacement_status={"dense_replay_target_sequence": 9},
            replacement_rankings=dict(checked=1000, changed=0, before_sha256="b" * 64),
            replacement_warm=wave,
            reopened_warm=wave,
            verified=True,
            shutdown=[{"code": "0"}] * 2,
            recovered_witnesses=1,
            load_and_drain_io=io,
            drain_outcome="ready",
            ingestion_s=5,
            catchup_s=2,
            checkpoints={"written_bytes": 100},
            search_ms={},
            writes_ms={},
            skips=0,
            errors=0,
            recall_at_100=1,
            document_s=1,
        )
        other = dict(r, arm="legacy_checkpoint", flags=arm_args("legacy_checkpoint"))
        report = compare(r, other)
        self.assertEqual(report["shipping"]["retirement_delay_s"], 5)
        self.assertEqual(report["shipping"]["stable_across_restart"]["observations"], 5)
        with self.assertRaisesRegex(ValueError, "ordered"):
            compare(
                r,
                dict(
                    other,
                    replacement_rankings=dict(
                        r["replacement_rankings"], before_sha256="c" * 64
                    ),
                ),
            )
        with self.assertRaisesRegex(ValueError, "device"):
            compare(r, dict(other, load_and_drain_io={}))
        with self.assertRaisesRegex(ValueError, "changed rankings"):
            compare(r, dict(other, posting_lifecycle=dict(probe, changed=1)))
