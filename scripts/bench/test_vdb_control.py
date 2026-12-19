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
from unittest.mock import patch

import vdb_control as c


class ControlTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name)
        self.trial = base / "trial"
        self.trial.mkdir()
        self.root = base / "control"
        self.summary = self.trial / "summary.json"
        for f in (*c.DRIVER_FILES, "ids.bin", "antfly", "oracle.json"):
            (base / f).write_text(f)
        (base / "seed.json").write_text(
            json.dumps({"ids_sha256": c.digest(base / "ids.bin")})
        )
        cap = {**c.MATCHED_LIMITS, "device": "253:16", "path": "/dev/vdb", "riops": 300}
        self.r = {
            "initial_rows": 1000000,
            "rows": 1250000,
            "preload": 65536,
            "batch": 128,
            "arm": "shipping",
            "flags": [],
            "read_cap": {"initial": cap},
            "complete": False,
            "acknowledged": 250000,
            "errors": 0,
            "skips": 3,
        }
        for field, name in [
            ("binary", "antfly"),
            ("driver", "vdb_scale.py"),
            ("seed", "seed.json"),
            ("oracle", "oracle.json"),
            ("input_manifest", "vdb_scale_sha256.json"),
        ]:
            self.r[field + "_sha256"] = c.digest(base / name)
        self.save()
        c.prepare(
            self.root, self.trial, base / "antfly", base, base, base / "oracle.json"
        )
        self.r["read_cap"] = dict.fromkeys(("initial", "pre_restart", "reopened"), cap)
        self.save()

    def save(self):
        self.summary.write_text(json.dumps(self.r))

    def test_lifecycle_control_seals_probe_and_matches_both_directions(self):
        base = self.trial.parent
        probe = base / "vdb_retirement.py"
        probe.write_text("probe")
        c.capture(self.root, self.trial)
        self.r["posting_lifecycle"] = {"probe_sha256": c.digest(probe)}
        self.save()
        with self.assertRaisesRegex(ValueError, "posting_probe"):
            c.matched(self.root, self.trial)
        tracked = base / "tracked"
        c.prepare(
            tracked, self.trial, base / "antfly", base, base, base / "oracle.json"
        )
        self.assertEqual(
            (tracked / "inputs/bench/vdb_retirement.py").read_text(), "probe"
        )
        c.capture(tracked, self.trial)
        del self.r["posting_lifecycle"]
        self.save()
        with self.assertRaisesRegex(ValueError, "posting_probe"):
            c.matched(tracked, self.trial)

    def test_write_trace_cannot_be_a_control(self):
        self.r["trace_inserts"] = 16384
        with self.assertRaisesRegex(ValueError, "diagnostic only"):
            c.key(self.r)

    def test_replay_probe_cannot_be_a_control(self):
        self.r.update(diagnostic_only=True, replay_probe=True)
        with self.assertRaisesRegex(ValueError, "diagnostic cannot"):
            c.key(self.r)

    def test_preflight_failure_cannot_be_a_control(self):
        del self.r["read_cap"]
        with self.assertRaisesRegex(ValueError, "preflight incomplete"):
            c.check_control(self.r)

    def test_frozen_control_preserves_skips_and_checks_candidate(self):
        c.capture(self.root, self.trial)
        self.r["arm"] = "row_lifecycle"
        self.save()
        with patch.object(
            c,
            "read",
            return_value=(
                {**self.r, "_ranking_proof": [1]},
                {"effort_sweep": {}, "rows_per_s_through_catchup": 42},
            ),
        ):
            result = c.verify(self.root, self.trial)
            self.assertFalse(result["serving_passed"])
            self.assertEqual(result["skips"], 3)
        for k in (
            "binary_sha256",
            "driver_sha256",
            "seed_sha256",
            "batch",
            "profile_scans",
            "async_witness",
        ):
            with self.subTest(k=k):
                self.summary.write_text(json.dumps({**self.r, k: True}))
                with self.assertRaisesRegex(ValueError, "different trial settings"):
                    c.verify(self.root, self.trial)

    def test_interrupted_is_diagnostic_only(self):
        self.r.update(
            acknowledged=128, read_cap={"initial": self.r["read_cap"]["initial"]}
        )
        self.save()
        c.capture(self.root, self.trial)
        with patch.object(c, "partial_ingestion", return_value={"acknowledged": 128}):
            self.assertTrue(c.verify(self.root)["diagnostic_only"])
        with self.assertRaisesRegex(ValueError, "interrupted"):
            c.verify(self.root, self.trial)

    def test_no_overwrite_and_no_mutation(self):
        c.capture(self.root, self.trial)
        with self.assertRaisesRegex(ValueError, "already exists"):
            c.capture(self.root, self.trial)
        for file in ("inputs/antfly", "shipping/summary.json"):
            f = self.root / file
            original = f.read_bytes()
            f.write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                c.verify(self.root)
            f.write_bytes(original)

    def test_changed_seed_and_missing_restart(self):
        self.summary.write_text(json.dumps({**self.r, "seed_sha256": "other"}))
        with self.assertRaisesRegex(ValueError, "identity changed"):
            c.capture(self.root, self.trial)
        del self.r["read_cap"]["reopened"]
        self.save()
        c.capture(self.root, self.trial)
        with self.assertRaisesRegex(ValueError, "incomplete read limit checks"):
            c.verify(self.root)

    def test_matched_ingestion_includes_short_final_batch_and_excludes_drain(self):
        a = dict(self.r, arrivals=5, skips=2)
        b = dict(a, drain_outcome="deadline")
        first = [[0, 0]] * 1952 + [[0, 0.5]]
        writes = [0] * 1952 + [500]
        reads = [{"i": i, "ms": 12} for i in range(3)] + [
            {"i": 3, "skip": True},
            {"i": 4, "skip": True},
        ]
        with patch.object(
            c,
            "_schedule",
            side_effect=[
                (reads, writes + [1000], {}, first + [[0.5, 1.5]]),
                (reads, writes + [1500], {}, first + [[0.5, 2]]),
            ],
        ):
            report = c.matched_ingestion("a", a, "b", b, ("base", "pr"))
        self.assertEqual(report["common_seconds"], 1.5)
        self.assertEqual(report["pr"]["writes_ms"]["max"], 1500)
        self.assertEqual(report["pr"]["acknowledged_rows_s"], 125000)
        self.assertEqual(report["pr"]["through_prefix"]["skips"], 1)
        self.assertEqual(report["pr"]["common_schedule"]["skips"], 0)
        self.assertEqual(report["pr"]["all_skips"], 2)
        with self.assertRaisesRegex(ValueError, "incompatible"):
            c.matched_ingestion("a", a, "b", dict(b, batch=256), ("base", "pr"))

    def test_prefix_truncates_batches_and_slots_independently(self):
        self.r.update(acknowledged=128, arrivals=5, skips=1, ordered_sha256="same")
        self.save()
        c.capture(self.root, self.trial)
        self.r.update(arm="row_lifecycle", acknowledged=256)
        self.save()
        reads = [{"i": i, "ms": 12} for i in range(4)] + [{"i": 4, "skip": True}]
        with patch.object(
            c,
            "_schedule",
            side_effect=[
                (reads, [1000], {}, [[0, 1]]),
                (reads, [500, 1500], {}, [[0, 0.5], [0.5, 2]]),
            ],
        ):
            report = c.prefix(self.root, self.trial)
        self.assertEqual(report["common_acknowledged"], 128)
        self.assertEqual(report["shipping"]["through_prefix"]["arrivals"], 2)
        for k in ("shipping", "row_lifecycle"):
            self.assertEqual(report[k]["common_schedule"]["arrivals"], 1)
            self.assertEqual(report[k]["all_skips"], 1)
        self.assertEqual(report["row_lifecycle"]["writes_ms"]["max"], 500)
