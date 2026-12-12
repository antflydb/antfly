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
from passage_sharing import ARMS, cold_gate, compare, pressure_delta


def trials():
    def row(arm):
        window = dict(arrivals=32, errors=0, skipped=0, success_ms={"p95": 100})
        probe = dict(first_success_ms=100)
        return dict(
            binary_sha256="test",
            payload_distribution="duplicate",
            seed=1,
            dims=768,
            rows=1024,
            batch=32,
            preload_per_table=2048,
            read_rate_hz=2,
            read_start_after_batches=0,
            complete=True,
            source_sharing=arm,
            vector_metadata="1",
            filtered=True,
            dense_embeddings="vector_store",
            verified_rows=5120,
            acknowledged_batches=32,
            continued_read_replacement=dict(last_ack_rank=1, reads=8),
            during_build=window,
            serving_only=window,
            sharing_checkpoints=[dict(rows=256, directory_bytes=2048)]
            if arm == "1"
            else [],
            ingest_rows_per_s=100,
            write_ms=dict(p95=100),
            restart_probes=dict(document=probe, dense=probe),
        )

    return [row(a) for a in ARMS]


class TestSharingGate(unittest.TestCase):
    def test_cold_both_repeats_must_beat_controls_and_preserve_order(self):
        runs = []
        for arm in ARMS:
            cost = 10 if arm == "0" else 5
            runs.append(
                dict(
                    arm=arm,
                    pages=100,
                    open_and_cold_reads=100 + cost,
                    cold=dict(order="x", wave_ns=cost, max_ns=cost, reads=cost),
                    warm=dict(order="x"),
                )
            )
        self.assertTrue(cold_gate(runs))
        runs[1]["open_and_cold_reads"] = 110
        self.assertFalse(cold_gate(runs))
        runs[2]["warm"]["order"] = "y"
        with self.assertRaises(ValueError):
            cold_gate(runs)

    def test_reclaim_requires_real_pressure_in_same_group(self):
        a = dict(
            group="/trial",
            high="128",
            maximum="256",
            swap="0",
            events=dict(high=5, oom=0),
        )
        b = dict(a, events=dict(high=8, oom=0))
        self.assertEqual(pressure_delta(a, b)["events"]["high"], 3)
        self.assertIsNone(pressure_delta(None, b))
        for invalid in (
            dict(b, high="129"),
            dict(b, group="/other"),
            dict(b, events=dict(high=1, oom=0)),
            dict(b, events=dict(high=9, oom=1)),
        ):
            with self.assertRaises(ValueError):
                pressure_delta(a, invalid)

    def test_limits_are_strict(self):
        rows = trials()
        self.assertTrue(compare(rows)["performance_passed"])
        rows[1]["ingest_rows_per_s"] = 90
        self.assertFalse(compare(rows)["performance_passed"])
        rows = trials()
        rows[2]["write_ms"]["p95"] = 110
        self.assertFalse(compare(rows)["performance_passed"])

    def test_reject_invalid_receipts(self):
        for key, value in (
            ("verified_rows", 0),
            ("complete", False),
            ("dims", 512),
            ("sharing_checkpoints", []),
            ("source_sharing", "0"),
            ("binary_sha256", "other"),
        ):
            rows = trials()
            rows[1][key] = value
            with self.assertRaises(ValueError):
                compare(rows)
        rows = trials()
        rows[0]["during_build"]["skipped"] = 1
        with self.assertRaises(ValueError):
            compare(rows)

    def test_unique_requires_no_directory(self):
        rows = trials()
        for row in rows:
            row["payload_distribution"] = "unique"
        with self.assertRaises(ValueError):
            compare(rows)
        for i in (1, 2):
            rows[i]["sharing_checkpoints"][0]["directory_bytes"] = 0
        self.assertTrue(compare(rows)["performance_passed"])
