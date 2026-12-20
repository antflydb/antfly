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
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from passage_frozen import FrozenReads, fixed_schedule, restart_window
from passage_lifecycle import LifecycleProbes


def entry(i):
    ident = f"private-id-{i}"

    def call():
        return 200, dict(
            status=200,
            hits=dict(
                hits=[
                    dict(
                        _id=ident,
                        _source=dict(tenant="private-tenant", page="private-page"),
                    )
                ]
            ),
        )

    return call, "private-tenant", [(ident, "private-page")]


class FrozenTest(unittest.TestCase):
    def test_fixed_schedule(self):
        entries = [entry(i) for i in range(408)]
        entries[2] = (lambda: (503, {}), *entries[2][1:])
        entries[3] = (entries[3][0], "other", entries[3][2])
        entries[4] = (entry(6)[0], *entries[4][1:])
        entries[5] = (*entries[5][:2], [("private-id-5", "wrong")])

        def timeout():
            raise TimeoutError("private-data")

        entries[7] = (timeout, *entries[7][1:])
        frozen = FrozenReads(entries)
        self.assertTrue(frozen.read(408)["match"])

        # Advance a virtual clock through the real scheduler. One slot is
        # exactly one period late. Drain workers before the next arrival.
        now = [0.0]

        def wait(stop, due, timer):
            now[0] = due + (0.5 if due == 0.5 else 0.0)
            return False

        from concurrent.futures import Future

        def inline(pool, f, *args):
            future = Future()
            future.set_result(f(*args))
            return future

        with (
            TemporaryDirectory() as td,
            patch("passage_lifecycle._wait_until", wait),
            patch("passage_lifecycle.time.monotonic", lambda: now[0]),
            patch("passage_lifecycle.ThreadPoolExecutor.submit", inline),
        ):
            path = Path(td) / "events"
            report = frozen.serving_only(path)
            self.assertEqual(report["successful"], 402)
            self.assertFalse(report["passed"])
            self.assertEqual(report["http_503"], 1)
            self.assertEqual(report["skips"], {"scheduler_late": 1})
            self.assertEqual(
                report["failures"],
                dict(http=1, scope=1, ranking=1, projection=1, timeout=1),
            )
            data = path.read_text()
            self.assertNotIn("private", data)
            self.assertEqual(
                [e["slot"] for e in map(json.loads, data.splitlines()) if "slot" in e],
                [0, *range(2, 408)],
            )

    def test_completion_uses_latest_finish_even_if_earlier_slot(self):
        events = [
            dict(
                probe="active",
                scheduled_s=i / 2,
                slot=i,
                match=True,
                arrival_latency_s=0.2,
            )
            for i in range(8)
        ]
        events[1]["arrival_latency_s"] = 11.5
        result = fixed_schedule(events[::-1], 8)
        self.assertEqual(result["completion_s"], 12)
        with self.assertRaisesRegex(ValueError, "repeated"):
            fixed_schedule(events[:-1] + events[:1], 8)
        events[7]["slot"] = 6
        with self.assertRaisesRegex(ValueError, "scheduled result"):
            fixed_schedule(events, 8)
        events[7] = dict(probe="active_skipped", reason="client_limit", scheduled_s=3.5)
        self.assertIsNone(fixed_schedule(events, 8)["completion_s"])

    def test_independent_opening_budgets(self):
        reads = FrozenReads([entry(i) for i in range(408)])
        for elapsed, single, recovery, passed in (
            (1, True, False, False),
            (0.99, True, False, True),
            (12, False, False, True),
            (12.01, False, False, False),
            (15, False, True, True),
            (15.01, False, True, False),
            (None, False, True, False),
        ):
            with (
                self.subTest(elapsed=elapsed),
                patch.object(
                    reads, "_run", return_value={"completion_s": elapsed}
                ) as run,
            ):
                status = (
                    Mock(side_effect=[self.frontier(3, 6), self.frontier(4, 6)])
                    if recovery
                    else None
                )
                result = reads.opening_wave(None, single=single, recovery_status=status)
                run.assert_called_once_with(None, 1 if single else 8)
                self.assertEqual(result["passed"], passed)

    @staticmethod
    def frontier(applied, target):
        return dict(
            dense_replay_applied_sequence=applied, dense_replay_target_sequence=target
        )

    def test_recovery_must_be_observed(self):
        reads = FrozenReads([entry(i) for i in range(408)])
        with patch.object(reads, "_run", return_value={"completion_s": 9}) as run:
            for before in (
                self.frontier(7, 7),
                self.frontier(-1, 7),
                self.frontier(8, 7),
            ):
                with self.assertRaises(ValueError):
                    reads.opening_wave(None, recovery_status=lambda: before)
                run.assert_not_called()
            for after in (
                self.frontier(3, 6),
                self.frontier(4, 5),
                self.frontier(2, 7),
            ):
                status = Mock(side_effect=[self.frontier(3, 6), after])
                result = reads.opening_wave(None, recovery_status=status)
                self.assertTrue(result["latency_passed"])
                self.assertFalse(result["passed"])

    def test_single_opening_has_no_warmup(self):
        entries = [entry(i) for i in range(408)]
        first = Mock(wraps=entries[0][0])
        entries[0] = (first, *entries[0][1:])
        with TemporaryDirectory() as td:
            result = FrozenReads(entries).opening_wave(Path(td) / "one", single=True)
            first.assert_called_once_with()
            self.assertEqual(result["successful"], 1)
            self.assertEqual(result["completion_s"], result["max_s"])

    def test_restart_retains_post_success_failures(self):
        rows = [
            dict(id="private-id-a", tenant="private-a", page=1),
            dict(id="private-id-b", tenant="private-b", page=2),
        ]
        for fault in (
            "none",
            "503",
            "leak",
            "missing",
            "wrong",
            "late",
            "body",
            "invalid",
        ):
            now = [0.0]

            def sleep(s):
                now[0] += s

            def read(i, mode, key, timeout):
                if now[0] < 0.5:
                    raise ConnectionRefusedError("private-message")
                if 3 < now[0] < 4 and mode == "stale" and i == 1:
                    if fault == "body" and key == rows[0]["id"]:
                        return 404, rows[0]
                    if fault == "invalid":
                        raise ValueError("private")
                    if fault == "503":
                        return 503, {}
                    if fault == "leak" and key == rows[0]["id"]:
                        return 200, rows[0]
                    if fault == "missing" and key == "absent":
                        return 200, rows[0]
                    if fault == "wrong" and key == rows[1]["id"]:
                        return 200, dict(rows[1], page=9)
                    if fault == "late":
                        sleep(20)
                return (200, rows[i]) if key == rows[i]["id"] else (404, {})

            with self.subTest(fault=fault):
                report = restart_window(
                    read,
                    rows,
                    "absent",
                    0,
                    timeout=10,
                    clock=lambda: now[0],
                    sleep=sleep,
                )
                self.assertTrue(report["startup"])
                self.assertEqual(report["passed"], fault == "none")
                self.assertEqual(report["complete"], fault != "late")
                self.assertEqual(bool(report["failures"]), fault != "none")
                if report["complete"]:
                    self.assertGreaterEqual(report["observed_after_first_s"], 6)
                self.assertNotIn("private", json.dumps(report))

    def test_first_document_does_not_hide_late_second_tenant(self):
        rows = [dict(id=str(i), tenant=str(i), page=i) for i in range(2)]
        now = [0.0]

        def sleep(s):
            now[0] += s

        def read(i, mode, key, timeout):
            if now[0] == 0 and mode == "default" and i == 1:
                sleep(2)
            return (200, rows[i]) if key == rows[i]["id"] else (404, {})

        result = restart_window(
            read, rows, "absent", 0, timeout=10, clock=lambda: now[0], sleep=sleep
        )
        self.assertEqual(result["first_document_ms"], 0)
        self.assertEqual(result["default_both_ms"], 2000)
        self.assertTrue(result["complete"])
        self.assertFalse(result["passed"])

    def test_preflight(self):
        with self.assertRaises(ValueError):
            FrozenReads([entry(1)] * 407)
        with self.assertRaises(ValueError):
            FrozenReads([(*entry(1)[:2], entry(1)[2] * 2)] * 408)
        with self.assertRaises(ValueError):
            LifecycleProbes(None, frozen=FrozenReads([entry(1)] * 408))

    def test_committed_batches_only(self):
        from passage_frozen import FrozenWrites

        vec = [1] * 768
        doc = dict(tenant="a", page=1, _embeddings=dict(vec=vec))

        def batches():
            for i in range(128):
                yield {str(i * 128 + j): doc for j in range(128)}

        marker = dict(tenant="a", page=1, id="16383", vec=vec)
        calls = []

        def post(payload):
            calls.append(json.loads(payload)["sync_level"])
            return 200, dict(status="committed" if len(calls) < 3 else "pending")

        first = next(batches())
        first[1] = first.pop("0")  # Collides with "1" on the wire.
        with self.assertRaisesRegex(ValueError, "invalid or reused batch"):
            FrozenWrites(post, [first], marker)

        partial = FrozenWrites(
            lambda body: (200, dict(status="committed", errors=["partial"])),
            batches(),
            marker,
        )
        self.assertEqual(
            partial.preflight_absent_ids, tuple(str(i) for i in range(128))
        )
        with self.assertRaisesRegex(RuntimeError, "unacknowledged"):
            partial()
        self.assertEqual(partial.report["acknowledged_rows"], 0)
        write = FrozenWrites(post, batches(), marker)
        with self.assertRaises(RuntimeError):
            write()
        self.assertEqual(calls, ["write"] * 3)
        self.assertEqual(write.report["acknowledged_rows"], 256)
        with self.assertRaises(RuntimeError):
            write()
