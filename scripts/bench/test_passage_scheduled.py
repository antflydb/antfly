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

"""Scheduled serving and sequence gates on a delayed replacement."""

import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from passage_lifecycle import LifecycleProbes, qualify


class ScheduledReplacementTest(unittest.TestCase):
    def test_post_ack_failure_and_stale_equality(self):
        row = dict(id="last", tenant="a", page="page")
        committed = threading.Event()
        leaking = threading.Event()
        sampled = threading.Event()
        read_failed = threading.Event()

        def response(*rows):
            return 200, dict(
                status=200, hits=dict(hits=[dict(_id=r["id"], _source=r) for r in rows])
            )

        def active():
            if leaking.is_set():
                read_failed.set()
                return response(dict(row, tenant="b"))
            return response(row)

        def targeted():
            if not committed.is_set():
                return response()
            if not sampled.wait(1):
                raise TimeoutError("missing sequence sample")
            leaking.set()
            if not read_failed.wait(1):
                raise TimeoutError("missing post-ack read")
            return response(row)

        def status():
            # First equality predates the final row. Later samples have real debt.
            applied = 8
            target = 9 if sampled.is_set() else 8
            sampled.set()
            return dict(
                dense_replay_applied_sequence=applied,
                dense_replay_target_sequence=target,
            )

        with TemporaryDirectory() as td:
            result = qualify(
                LifecycleProbes(Path(td) / "events", interval=0.005, scheduled=True),
                active_row=row,
                active_query=active,
                replacement_row=row,
                replacement_targeted=targeted,
                replacement_broad=lambda: response(row),
                index_status=status,
                write=committed.set,
                timeout=0.25,
            )
        self.assertIsNone(result["first_caught_up_s"])
        self.assertIsNotNone(result["first_targeted_hit_s"])
        self.assertIsNotNone(result["first_broad_rank_one_s"])
        self.assertFalse(result["freshness_passed"])
        for name in ("scheduled_post_ack_window", "scheduled_replacement_window"):
            self.assertGreater(result[name]["failed"], 0)
            self.assertFalse(result[name]["passed"])

    def test_final_hit_requires_sequence_to_advance_past_preflight(self):
        doc = dict(id="last", tenant="a", page="page")
        for advances in (False, True):
            with self.subTest(advances=advances), TemporaryDirectory() as td:
                written = threading.Event()

                def lookup(present):
                    hits = [dict(_id=doc["id"], _source=doc)] if present else []
                    return 200, dict(status=200, hits=dict(hits=hits))

                def status():
                    sequence = 11 if written.is_set() and advances else 10
                    return dict(
                        dense_replay_target_sequence=sequence,
                        dense_replay_applied_sequence=sequence,
                    )

                result = qualify(
                    LifecycleProbes(
                        Path(td) / "events", interval=0.005, scheduled=True
                    ),
                    active_row=doc,
                    active_query=lambda: lookup(True),
                    replacement_row=doc,
                    replacement_targeted=lambda: lookup(written.is_set()),
                    replacement_broad=lambda: lookup(True),
                    index_status=status,
                    write=written.set,
                    timeout=0.15,
                )
                self.assertEqual(advances, result["freshness_passed"])
                self.assertEqual(advances, result["first_caught_up_s"] is not None)
