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
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from passage_lifecycle import (
    LifecycleProbes,
    _wait_until,
    bounded_supplied_batches,
    observe,
    qualify,
    run_http,
    write_bounded_plan,
)

row = {"id": "known", "tenant": "a", "page": "p"}


def response(*docs):
    return 200, dict(
        status=200, hits=dict(hits=[dict(_id=d["id"], _source=d) for d in docs])
    )


class ProbeTest(unittest.TestCase):
    @patch("passage_lifecycle.select")
    @patch("passage_lifecycle.time.monotonic", side_effect=[1, 1.4, 1.5])
    def test_arrival_rechecks_early_wake_and_honors_stop(self, now, select):
        stop = Mock()
        stop.is_set.return_value = False
        timer = Mock()
        self.assertFalse(_wait_until(stop, 1.5, timer))
        self.assertEqual(timer.control.call_count, 2)
        self.assertEqual(select.kevent.call_args_list[0].kwargs["data"], 500_000_000)
        stop.is_set.return_value = True
        self.assertTrue(_wait_until(stop, 2, timer))
        self.assertEqual(timer.control.call_count, 2)

    def test_bounded_workload_binds_row_identity_to_supplied_coordinates(self):
        template = dict(row, vec=[0.0] * 8)
        args = dict(batch_count=2, batch_size=3)
        marker, batches = bounded_supplied_batches(template, "control", **args)
        self.assertEqual(
            (marker, batches), bounded_supplied_batches(template, "control", **args)
        )
        other, _ = bounded_supplied_batches(template, "repeat", **args)
        self.assertNotEqual(marker["id"], other["id"])
        rows = {k: doc for batch in batches for k, doc in batch.items()}
        self.assertEqual(len(rows), 6)
        self.assertEqual(list(batches[-1])[-1], marker["id"])
        self.assertEqual(rows[marker["id"]]["_embeddings"]["vec"], marker["vec"])
        self.assertEqual(rows[marker["id"]]["page"], marker["page"])

    def test_zig_replay_plan_preserves_every_http_document_in_dispatch_order(self):
        marker, batches = bounded_supplied_batches(dict(row, vec=[0.0] * 8), "export")
        with TemporaryDirectory() as td:
            path = Path(td) / "supplied.json"
            write_bounded_plan(path, batches)
            rows = json.loads(path.read_text())
            self.assertEqual(
                [(r["key"], json.loads(r["value"])) for r in rows],
                [item for batch in batches for item in batch.items()],
            )
            self.assertEqual(rows[-1]["key"], marker["id"])
            with self.assertRaises(FileExistsError):
                write_bounded_plan(path, batches)

    def test_partial_trial_rejected_before_dispatch(self):
        from io import BytesIO
        from urllib.error import HTTPError

        seen = []

        def get(req, timeout):
            seen.append(req.full_url.split("/")[-1])
            if seen[-1] == "last":
                raise HTTPError(req.full_url, 404, "missing", {}, BytesIO())
            reply = BytesIO(b"{}")
            reply.status = 200
            return reply

        plan = dict(
            active_table="a",
            replacement_table="b",
            active_row=row,
            replacement_row=dict(row, id="last", vec=[1.0]),
        )
        dispatch = Mock(preflight_absent_ids=("first",))
        with patch("urllib.request.urlopen", side_effect=get):
            with self.assertRaisesRegex(ValueError, "already exists"):
                run_http(
                    "http://localhost",
                    plan,
                    "unused",
                    active_auth="a",
                    replacement_auth="b",
                    writer_auth="w",
                    write_schedule=dispatch,
                    preflight_absent_ids=("another",),
                )
        self.assertEqual(seen, ["last", "first"])
        dispatch.assert_not_called()

    def test_scheduled_reader_failure_after_successes_reaches_caller(self):
        from threading import Event

        failed = Event()

        class Probes(LifecycleProbes):
            def record(self, probe, **fields):
                if probe == "active" and self.active_ok >= 2:
                    failed.set()
                    raise OSError("probe receipt write failed")
                return super().record(probe, **fields)

        with TemporaryDirectory() as td:
            probes = Probes(Path(td) / "events", interval=0.005, scheduled=True)
            with self.assertRaisesRegex(OSError, "probe receipt write failed"):
                with probes.serving(lambda: response(row), row):
                    self.assertTrue(failed.wait(5))
            self.assertGreaterEqual(probes.active_ok, 2)

    def test_failure_dimensions(self):
        for hits, expected in [
            ([], (0, False, None, None)),
            ([dict(row, id="other")], (1, False, True, None)),
            ([dict(row, tenant="other")], (1, True, False, True)),
            ([dict(row, page="other")], (1, True, True, False)),
            ([row, row], (2, False, True, True)),
        ]:
            with self.subTest(expected=expected):
                event = observe(lambda: response(*hits), row, targeted=True)
                self.assertEqual(
                    tuple(
                        event[k]
                        for k in (
                            "hits",
                            "id_match",
                            "tenant_match",
                            "projection_match",
                        )
                    ),
                    expected,
                )
                self.assertFalse(event["match"])
        failed = observe(lambda: (200, dict(status=503)), row, targeted=True)
        self.assertEqual(
            (failed["http_status"], failed["query_status"], failed["match"]),
            (200, 503, False),
        )

    def test_public_error_attribution(self):
        from io import BytesIO
        from urllib.error import HTTPError

        body = BytesIO(
            b'{"code":"storage_read_temporarily_unavailable","message":"storage read temporarily unavailable","retryable":true,"doc":"private page"}'
        )
        http_error = HTTPError("http://localhost/query", 503, "busy", {}, body)
        outer = observe(Mock(side_effect=http_error), row, targeted=True)
        inner = observe(
            lambda: (
                200,
                {
                    "status": 503,
                    "error": "storage_descriptor_pressure",
                    "hits": {"hits": [{"_source": {"page": "DeadlineExceeded"}}]},
                },
            ),
            row,
            targeted=True,
        )
        self.assertTrue(body.closed)
        self.assertEqual(
            outer["reported_error_tokens"], ["storage_read_temporarily_unavailable"]
        )
        self.assertEqual(
            inner["reported_error_tokens"], ["storage_descriptor_pressure"]
        )
        self.assertEqual((outer["http_status"], inner["query_status"]), (503, 503))
        self.assertNotIn("private page", json.dumps(outer))
        self.assertFalse(outer["match"] or inner["match"])

    def test_unexpected_retained_target_stops_before_writing(self):
        with TemporaryDirectory() as td:
            receipt = Path(td) / "events"
            write = Mock()
            with self.assertRaisesRegex(ValueError, "unexpected pre-write"):
                qualify(
                    LifecycleProbes(receipt, scheduled=True),
                    active_query=lambda: response(row),
                    active_row=row,
                    replacement_row=row,
                    replacement_targeted=lambda: response(),
                    replacement_broad=Mock(),
                    index_status=lambda: {"dense_replay_target_sequence": 0},
                    expected_initial_target=9078,
                    write=write,
                    timeout=1,
                )
            write.assert_not_called()
            events = list(map(json.loads, receipt.read_text().splitlines()))
            self.assertEqual(
                [e["target"] for e in events if e["probe"] == "sequence_preflight"], [0]
            )
            self.assertNotIn("write_dispatch", [e["probe"] for e in events])

    def test_independent_after_ack_milestones(self):
        with TemporaryDirectory() as td:
            p = Path(td) / "events"
            targeted = Mock(side_effect=[response(), response(row), response(row)])
            broad = Mock(
                side_effect=[response(dict(row, id="other"), row), response(row)]
            )
            write = Mock()
            result = qualify(
                LifecycleProbes(p, interval=0.001),
                active_query=lambda: response(row),
                active_row=row,
                replacement_row=row,
                replacement_targeted=targeted,
                replacement_broad=broad,
                index_status=lambda: {
                    "dense_replay_target_sequence": 10,
                    "dense_replay_applied_sequence": 9,
                },
                write=write,
                timeout=1,
            )
            write.assert_called_once()
            self.assertTrue(result["active_verified"])
            self.assertIsNotNone(result["first_targeted_hit_s"])
            self.assertIsNotNone(result["first_broad_rank_one_s"])
            events = list(map(json.loads, p.read_text().splitlines()))
            self.assertEqual(events[0]["probe"], "active_preflight")
            self.assertEqual(
                [e["rank"] for e in events if e["probe"] == "replacement_broad"], [2, 1]
            )
            self.assertEqual(
                [e["applied"] for e in events if e["probe"] == "replacement_broad"],
                [9, 9],
            )

    def test_delayed_receipt_does_not_count_as_a_read_during_write(self):
        from threading import Event

        read_finished, write_finished = Event(), Event()

        class DelayedReceipt(LifecycleProbes):
            def record(self, probe, **fields):
                if probe == "active":
                    read_finished.set()
                    if not write_finished.wait(5):
                        raise TimeoutError("write did not finish")
                return super().record(probe, **fields)

        def preflight():
            self.assertTrue(read_finished.wait(5))
            return response()

        def status():
            write_finished.set()
            return {
                "dense_replay_applied_sequence": 1,
                "dense_replay_target_sequence": 1,
            }

        with TemporaryDirectory() as td:
            result = qualify(
                DelayedReceipt(Path(td) / "events", interval=60),
                active_query=lambda: response(row),
                active_row=row,
                replacement_row=row,
                replacement_targeted=lambda: (
                    response(row) if write_finished.is_set() else preflight()
                ),
                replacement_broad=lambda: response(row),
                index_status=status,
                write=lambda: None,
                timeout=1,
            )
            self.assertTrue(result["active_verified"])
            self.assertEqual(result["active_reads_overlapping_write"], 0)
            self.assertEqual(result["active_verified_reads_during_write"], 0)

    def test_dispatch_wakes_an_idle_active_reader(self):
        from threading import Event

        periodic, dispatched, overlapping = Event(), Event(), Event()
        calls = 0

        def active():
            nonlocal calls
            calls += 1
            if calls == 2:  # First periodic read, after the positive preflight.
                periodic.set()
            return response(row)

        def targeted():
            self.assertTrue(periodic.wait(1))
            return response(row) if overlapping.is_set() else response()

        def write():
            self.assertTrue(overlapping.wait(1))

        class Probes(LifecycleProbes):
            def record(self, probe, **fields):
                if (
                    probe == "active"
                    and calls >= 3
                    and dispatched.is_set()
                    and fields["match"]
                ):
                    overlapping.set()
                if probe == "write_dispatch":
                    dispatched.set()
                return super().record(probe, **fields)

        with TemporaryDirectory() as td:
            result = qualify(
                Probes(Path(td) / "events", interval=60),
                active_row=row,
                active_query=active,
                replacement_row=row,
                replacement_targeted=targeted,
                replacement_broad=lambda: response(row),
                index_status=lambda: {
                    "dense_replay_target_sequence": 1,
                    "dense_replay_applied_sequence": 1,
                },
                write=write,
                timeout=1,
            )
            self.assertGreaterEqual(result["active_reads_overlapping_write"], 1)
            self.assertGreaterEqual(result["active_verified_reads_during_write"], 1)

    def test_scheduled_reader_counts_arrivals_while_all_eight_requests_are_blocked(
        self,
    ):
        from threading import Event

        writing, full, release = Event(), Event(), Event()

        class Probes(LifecycleProbes):
            def run_schedule(self, stop, read, arrival):
                import time

                # Saturate the client inside the measured write window.
                # Preflight slots can otherwise block after dispatch but
                # have arrival times outside the window under CPU pressure.
                if not writing.wait(3):
                    raise TimeoutError("no write dispatch")
                super().run_schedule(stop, read, time.monotonic())

            def record(self, probe, **fields):
                event = super().record(probe, **fields)
                if probe == "active_skipped" and fields["reason"] == "client_limit":
                    full.set()
                return event

        def active():
            if writing.is_set():
                if not release.wait(3):
                    raise TimeoutError("write never released readers")
            return response(row)

        def write():
            writing.set()
            try:
                self.assertTrue(full.wait(3))
            finally:
                release.set()

        with TemporaryDirectory() as td:
            result = qualify(
                Probes(Path(td) / "events", interval=0.005, scheduled=True),
                active_query=active,
                active_row=row,
                replacement_row=row,
                replacement_targeted=lambda: (
                    response(row) if release.is_set() else response()
                ),
                replacement_broad=lambda: response(row),
                index_status=lambda: {
                    "dense_replay_applied_sequence": 9,
                    "dense_replay_target_sequence": 9,
                },
                write=write,
                timeout=1,
            )
        window = result["scheduled_write_window"]
        self.assertGreaterEqual(window["skipped"], 1)
        self.assertFalse(window["passed"])
        self.assertGreaterEqual(window["successful"], 8)
        self.assertEqual(window["arrivals"], window["successful"] + window["skipped"])
        self.assertLessEqual(window["p95_s"], window["max_s"])
        self.assertFalse(result["active_verified"])

    def test_reads_released_after_ack_cannot_pass_scheduled_write_window(self):
        from threading import Event

        writing, blocked, acknowledged = Event(), Event(), Event()

        class OneArrival(LifecycleProbes):
            def run_schedule(self, stop, read, arrival):
                import time

                if not writing.wait(3):
                    raise TimeoutError("no write dispatch")
                read(time.monotonic())

        def active():
            if writing.is_set():
                blocked.set()
                self.assertTrue(acknowledged.wait(3))
            return response(row)

        def write():
            writing.set()
            self.assertTrue(blocked.wait(3))

        def status():
            if writing.is_set():
                acknowledged.set()
            seq = 2 if acknowledged.is_set() else 1
            return dict(
                dense_replay_applied_sequence=seq, dense_replay_target_sequence=seq
            )

        with TemporaryDirectory() as td:
            result = qualify(
                OneArrival(Path(td) / "events", interval=0.01, scheduled=True),
                active_query=active,
                active_row=row,
                replacement_row=row,
                replacement_targeted=lambda: (
                    response(row) if writing.is_set() else response()
                ),
                replacement_broad=lambda: response(row),
                index_status=status,
                write=write,
                timeout=1,
            )
        self.assertTrue(result["active_verified"])
        self.assertGreater(result["active_reads_overlapping_write"], 0)
        self.assertEqual(result["active_verified_reads_during_write"], 0)
        self.assertEqual(result["scheduled_write_window"]["successful"], 1)
        self.assertFalse(result["scheduled_write_window"]["passed"])

    def test_invalid_active_control_blocks_writes(self):
        with TemporaryDirectory() as td:
            write = Mock()
            with self.assertRaisesRegex(RuntimeError, "active serving preflight"):
                qualify(
                    LifecycleProbes(Path(td) / "events"),
                    active_query=lambda: response(),
                    active_row=row,
                    replacement_row=row,
                    replacement_targeted=None,
                    replacement_broad=None,
                    index_status=None,
                    write=write,
                    timeout=1,
                )
            write.assert_not_called()

    def test_transport_failure_has_no_query_status(self):
        from io import BytesIO
        from urllib.error import HTTPError

        body = BytesIO(b"")
        event = observe(
            Mock(
                side_effect=HTTPError("http://localhost", 401, "unauthorized", {}, body)
            ),
            row,
            targeted=True,
        )
        self.assertTrue(body.closed)
        self.assertEqual(event["http_status"], 401)
        self.assertIsNone(event["query_status"])
        self.assertIsNone(event["hits"])
        self.assertFalse(event["match"])

    def test_scope_violation_persists_after_later_rank_one(self):
        with TemporaryDirectory() as td:
            result = qualify(
                LifecycleProbes(Path(td) / "events", interval=0.001),
                active_query=lambda: response(row),
                active_row=row,
                replacement_row=row,
                replacement_targeted=Mock(
                    side_effect=[response(), response(row), response(row)]
                ),
                replacement_broad=Mock(
                    side_effect=[response(dict(row, tenant="foreign")), response(row)]
                ),
                index_status=lambda: {
                    "dense_replay_applied_sequence": 9,
                    "dense_replay_target_sequence": 10,
                },
                write=lambda: None,
                timeout=1,
            )
            self.assertEqual(result["scope_violations"], 1)
            self.assertIsNotNone(result["first_broad_rank_one_s"])

    def test_wrong_replacement_hits_survive_a_later_correct_result(self):
        for targeted, broad, errors in [
            (response(dict(row, id="wrong")), response(), (1, 0)),
            (response(), response(dict(row, page="wrong")), (0, 1)),
            (response(), response(row, row), (0, 1)),
            (response(), response(dict(row, id="other")), (0, 0)),
        ]:
            with self.subTest(errors=errors), TemporaryDirectory() as td:
                initial = {
                    "dense_replay_applied_sequence": 1,
                    "dense_replay_target_sequence": 1,
                }
                complete = {
                    "dense_replay_applied_sequence": 2,
                    "dense_replay_target_sequence": 2,
                }
                first = [initial]
                result = qualify(
                    LifecycleProbes(
                        Path(td) / "events", interval=0.001, scheduled=True
                    ),
                    active_query=lambda: response(row),
                    active_row=row,
                    replacement_row=row,
                    replacement_targeted=Mock(
                        side_effect=[response(), targeted, response(row)]
                    ),
                    replacement_broad=Mock(side_effect=[broad, response(row)]),
                    index_status=lambda: first.pop() if first else complete,
                    write=lambda: None,
                    timeout=1,
                )
                self.assertEqual(
                    (
                        result["replacement_errors"]["targeted"],
                        result["replacement_errors"]["broad"],
                    ),
                    errors,
                )
                self.assertIsNotNone(result["first_broad_rank_one_s"])
                self.assertEqual(result["freshness_passed"], not any(errors))

    def test_sequence_regression_invalidates_eventual_catch_up(self):
        for initial, stale in ((1, (3, 3)), (1, (1, 4)), (1, (2, 4)), (3, (3, 4))):
            with self.subTest(stale=stale), TemporaryDirectory() as td:
                samples = iter([(initial, initial), (2, 4), stale])

                def status():
                    applied, target = next(samples, (4, 4))
                    return {
                        "dense_replay_applied_sequence": applied,
                        "dense_replay_target_sequence": target,
                    }

                result = qualify(
                    LifecycleProbes(
                        Path(td) / "events", interval=0.001, scheduled=True
                    ),
                    active_query=lambda: response(row),
                    active_row=row,
                    replacement_row=row,
                    replacement_targeted=Mock(side_effect=[response(), response(row)]),
                    replacement_broad=lambda: response(row),
                    index_status=status,
                    write=lambda: None,
                    timeout=1,
                )
                self.assertEqual(result["initial_target"], initial)
                self.assertEqual(result["highest_target"], 4)
                self.assertEqual(result["last_applied"], 4)
                self.assertIsNotNone(result["first_caught_up_s"])
                self.assertEqual(result["sequence_regressions"], int(stale != (2, 4)))
                self.assertEqual(result["freshness_passed"], stale == (2, 4))

    def test_status_retry_closes_the_http_error_response(self):
        from io import BytesIO
        from urllib.error import HTTPError

        body = BytesIO(b"busy")
        status = Mock(
            side_effect=[
                HTTPError("http://localhost", 503, "busy", {}, body),
                *[
                    {
                        "dense_replay_applied_sequence": 1,
                        "dense_replay_target_sequence": 1,
                    }
                ]
                * 3,
            ]
        )
        with TemporaryDirectory() as td:
            qualify(
                LifecycleProbes(Path(td) / "events", interval=0.001),
                active_query=lambda: response(row),
                active_row=row,
                replacement_row=row,
                replacement_targeted=Mock(
                    side_effect=[response(), response(row), response(row)]
                ),
                replacement_broad=lambda: response(row),
                index_status=status,
                write=lambda: None,
                timeout=1,
            )
        self.assertTrue(body.closed)

    def test_fast_catch_up_preserves_intermediate_probe_failures(self):
        from itertools import chain, repeat

        def status(n):
            return {
                "dense_replay_applied_sequence": n,
                "dense_replay_target_sequence": n,
            }

        with TemporaryDirectory() as td:
            result = qualify(
                LifecycleProbes(Path(td) / "events", interval=0.001, scheduled=True),
                active_query=lambda: response(row),
                active_row=row,
                replacement_row=row,
                replacement_targeted=Mock(
                    side_effect=[
                        response(),
                        response(),
                        (200, {"status": 503}),
                        response(row),
                    ]
                ),
                replacement_broad=Mock(side_effect=[TimeoutError(), response(row)]),
                index_status=Mock(
                    side_effect=chain([status(1), TimeoutError()], repeat(status(2)))
                ),
                write=lambda: None,
                timeout=1,
            )
        self.assertEqual(
            result["replacement_errors"], {"targeted": 1, "broad": 1, "status": 1}
        )
        for milestone in (
            "first_targeted_hit_s",
            "first_broad_rank_one_s",
            "first_caught_up_s",
        ):
            self.assertIsNotNone(result[milestone])
        self.assertFalse(result["freshness_passed"])

    def test_failed_write_has_no_freshness_milestone(self):
        with TemporaryDirectory() as td:
            receipt = Path(td) / "events"
            with self.assertRaises(TimeoutError):
                qualify(
                    LifecycleProbes(receipt),
                    active_query=lambda: response(row),
                    active_row=row,
                    replacement_row=row,
                    replacement_targeted=lambda: response(),
                    replacement_broad=None,
                    index_status=None,
                    write=Mock(side_effect=TimeoutError),
                    timeout=1,
                )
            events = [
                e["probe"] for e in map(json.loads, receipt.read_text().splitlines())
            ]
            self.assertIn("write_error", events)
            self.assertNotIn("ack", events)

    def test_http_entry_point_uses_active_and_replacement_credentials(self):
        self.check_http(False)

    def test_only_replacement_queries_request_diagnostic_counters(self):
        self.check_http(True)

    def check_http(self, profile):
        from io import BytesIO
        from urllib.error import HTTPError
        from unittest.mock import patch
        from passage_lifecycle import run_http

        committed = False
        fresh = dict(row, id="fresh", vec=[0, 1])
        calls = []

        def http(req, *, timeout):
            nonlocal committed
            self.assertGreater(timeout, 0)
            body = json.loads(req.data) if req.data else None
            auth = req.get_header("Authorization")
            if "/documents/" in req.full_url:
                self.assertEqual(auth, "writer")
                raise HTTPError(req.full_url, 404, "absent", {}, BytesIO())
            if req.full_url.endswith("/batch"):
                self.assertEqual((auth, body["sync_level"]), ("writer", "write"))
                self.assertEqual(
                    body["inserts"]["fresh"]["_embeddings"], {"vec": [0, 1]}
                )
                committed = True
                reply = {"status": "committed"}
            elif req.full_url.endswith("/indexes/vec"):
                self.assertEqual(auth, "writer")
                reply = {
                    "status": {
                        "dense_replay_applied_sequence": 7,
                        "dense_replay_target_sequence": 8,
                    }
                }
            else:
                self.assertEqual(auth, body["table"])
                calls.append(body["table"])
                if profile and auth == "replacement":
                    self.assertIs(body["profile"], True)
                else:
                    self.assertNotIn("profile", body)
                hit = row if body["table"] == "active" else fresh
                _, inner = (
                    response(hit)
                    if committed or body["table"] == "active"
                    else response()
                )
                if body.get("profile"):
                    inner["profile"] = dict(
                        dense_search=dict(
                            db_request_ns=7,
                            hbc_leaf_scan_bytes=0,
                            hbc_search_ns=True,
                            exact_candidate_count=-1,
                            hbc_boundary_pair="private",
                        )
                    )
                reply = {"responses": [inner]}
            r = BytesIO(json.dumps(reply).encode())
            r.status = 200
            return r

        with TemporaryDirectory() as td, patch("urllib.request.urlopen", http):
            result = run_http(
                "http://localhost",
                dict(
                    active_table="active",
                    replacement_table="replacement",
                    active_row=dict(row, vec=[1, 0]),
                    replacement_row=fresh,
                ),
                Path(td) / "receipt",
                active_auth="active",
                replacement_auth="replacement",
                writer_auth="writer",
                profile_replacement=profile,
            )
            events = [
                json.loads(line)
                for line in (Path(td) / "receipt").read_text().splitlines()
            ]
            for event in events:
                if profile and event["probe"] in (
                    "replacement_targeted",
                    "replacement_broad",
                    "replacement_preflight",
                ):
                    self.assertEqual(
                        event["dense_counters"],
                        {"db_request_ns": 7, "hbc_leaf_scan_bytes": 0},
                    )
                else:
                    self.assertNotIn("dense_counters", event)
        self.assertTrue(result["active_verified"])
        self.assertEqual(result["scope_violations"], 0)
        self.assertEqual(result["sequence_samples"], 2)
        self.assertEqual(calls[0], "active")

    def test_slow_broad_search_does_not_block_targeted_polling(self):
        import threading

        broad_started = threading.Event()
        visible = threading.Event()

        def targeted():
            if not broad_started.is_set():
                return response()
            visible.set()
            return response(row)

        def broad():
            broad_started.set()
            if not visible.wait(1):
                raise TimeoutError("targeted poll blocked behind broad query")
            return response(row)

        with TemporaryDirectory() as td:
            result = qualify(
                LifecycleProbes(Path(td) / "receipt", interval=0.001),
                active_query=lambda: response(row),
                active_row=row,
                replacement_row=row,
                replacement_targeted=targeted,
                replacement_broad=broad,
                index_status=lambda: {
                    "dense_replay_applied_sequence": 7,
                    "dense_replay_target_sequence": 7,
                },
                write=lambda: None,
                timeout=1,
            )
            self.assertIsNotNone(result["first_broad_rank_one_s"])
            self.assertIsNotNone(result["first_targeted_hit_s"])
