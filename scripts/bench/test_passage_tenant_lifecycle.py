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

import http.client
import threading
import unittest
from unittest.mock import Mock, patch

from passage_tenant_lifecycle import (
    Lifecycle,
    check_path,
    compare_waves,
    counters,
    declined,
    interval,
    scorer,
    sentinel,
    stop_under_load,
    validate,
)


def response():
    return {
        "hits": {
            "hits": [
                {"_id": str(i), "_source": {"group_id": "0"}} for i in range(0, 20, 2)
            ]
        },
        "profile": {
            "dense_search": {
                "ordinal_lookups": 2048,
                "ordinal_window_lookups": 2048,
                "ordinal_cache_hits": 1920,
                "search_route": "hbc_snapshot",
            }
        },
    }


class LifecycleTests(unittest.TestCase):
    def test_snapshot_label_does_not_hide_a_switch_to_exact(self):
        profile = response()["profile"]["dense_search"]
        self.assertEqual(scorer(profile), "hbc")
        profile["exact_candidate_count"] = 2048
        self.assertEqual(scorer(profile), "exact")
        for value in (True, -1, 0.5):
            with self.assertRaises(ValueError):
                scorer(dict(profile, exact_candidate_count=value))

    def test_order_changes_still_fail_on_a_switch_or_reordering(self):
        trial = Lifecycle.__new__(Lifecycle)
        trial.receipt = {}
        baseline = ([(1, 2), (1, 3)], ["exact", "hbc"])
        trial.compare("idle", baseline, baseline)
        trial.require_ordered()
        after = ([(1, 4), (3, 1)], ["hbc", "hbc"])
        trial.compare("control", baseline, after)
        self.assertEqual(
            trial.receipt["ordered_checks"]["control"],
            {
                "queries": 2,
                "changed": 2,
                "scorer_switches": 1,
                "changed_on_switch": 1,
                "replaced_hits": 1,
            },
        )
        with self.assertRaisesRegex(ValueError, "ordered tenant"):
            trial.require_ordered()
        with self.assertRaises(ValueError):
            compare_waves(baseline, (after[0], []))

    def test_reject_stale_id_even_with_current_projection(self):
        result = response()
        self.assertEqual(validate(result, 0, 4096, 0)[0][0], "0")
        for owner in (None, 1):
            with self.assertRaisesRegex(ValueError, "stale"):
                validate(result, 0, 4096, owner)
        for change in (
            {"_source": {"group_id": "1"}},
            {"_id": "1"},
            {"_id": "4096"},
            {"_id": "2"},
        ):
            stale = response()
            stale["hits"]["hits"][0].update(change)
            with self.assertRaises(ValueError):
                validate(stale, 0, 4096, 0)

    def test_prove_cached_and_uncached_paths(self):
        check_path("indexed", 0, True, {"hbc_snapshot": 8}, 2048, 2048, 1920)
        check_path("delete", 0, True, {"hbc": 8}, 0, 0, 0)
        check_path("control_1", 0, False, {"hbc_snapshot": 8}, 2048, 0, 0)
        for phase in ("indexed", "move", "reinsert", "control_1"):
            with self.assertRaises(ValueError):
                check_path(phase, 1, phase != "control_1", {"hbc": 8}, 0, 0, 0)
        for cached, hits in ((True, 0), (False, 19)):
            with self.assertRaises(ValueError):
                check_path("probe", 1, cached, {"hbc_snapshot": 8}, 20, 20, hits)
        mixed = response()
        mixed["profile"]["dense_search"]["ordinal_window_lookups"] = 2000
        with self.assertRaisesRegex(ValueError, "counters"):
            validate(mixed, 0, 4096, 0)
        for invalid in (True, -1, 2049, 1.25):
            result = response()
            result["profile"]["dense_search"]["ordinal_cache_hits"] = invalid
            with self.assertRaisesRegex(ValueError, "counters"):
                validate(result, 0, 4096, 0)

    def test_every_control_query_must_prove_point_reads(self):
        trial = Lifecycle.__new__(Lifecycle)
        trial.probes = [None, None]
        trial.owner = 0
        trial.sample = lambda: {}
        ids = ("0",)
        valid = (ids, (2048, 0, 0, 0), "hbc_snapshot")
        for invalid in (
            (ids, (2048, 0, 0, 256), "hbc_snapshot"),
            (ids, (0, 0, 0, 0), "hbc"),
        ):
            trial.query = Mock(side_effect=[valid, invalid])
            with self.assertRaisesRegex(ValueError, "control_1"):
                trial.wave("control_1", cached=False)
        result = response()
        result["profile"]["dense_search"]["ordinal_range_lookups"] = 129
        with self.assertRaisesRegex(ValueError, "counters"):
            validate(result, 0, 4096, 0)

    def test_io_interval_preserves_gauges(self):
        mem = "anon 10\nfile 11\npgmajfault 3\nworkingset_refault_file 8"
        start = counters("1:0 rbytes=100 wbytes=0 rios=2 wios=0\n2:0", mem)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            counters("1:0 rbytes=100 wbytes=0 rios=2", mem)
        end = counters(
            "1:0 rbytes=125 wbytes=0 rios=3 wios=0\n2:0 rbytes=30 wbytes=1 rios=1 wios=1",
            mem,
        )
        delta = interval(start, end)
        self.assertEqual(
            (delta["rios"], delta["rbytes"], delta["anon_bytes"]), (2, 55, 10)
        )
        with self.assertRaises(ValueError):
            interval(end, start)
        self.assertEqual(
            declined(
                "antfly_bench_db_snapshot declined=visibility\nantfly_bench_snapshot_cut reason=vector target=3\n"
            ),
            {"visibility": 1, "vector": 1},
        )

    def test_stop_drains_both_tenants(self):
        reads = [0, 0]
        drain = threading.Event()

        def query(group, *, on_sent=None):
            reads[group] += 1
            if on_sent:
                on_sent()
            if reads[group] > 1:
                drain.wait(timeout=5)
                raise ConnectionResetError

        ordered = []

        def write():
            self.assertEqual(reads, [2, 2])
            ordered.append("committed")

        def stop():
            self.assertEqual(ordered, ["committed"])
            drain.set()

        self.assertEqual(stop_under_load(query, stop, 5, write=write), [1, 1])

    def test_recovery_marker_is_distinct_and_reproducible(self):
        self.assertEqual(sentinel(1), sentinel(1))
        for field in ("body", "_embeddings"):
            self.assertNotEqual(sentinel(0)[field], sentinel(1)[field])

    def test_shutdown_never_swallows_a_bad_result(self):
        done = threading.Event()
        active = threading.Event()
        counts = [0, 0]

        def query(group, *, on_sent=None):
            counts[group] += 1
            if on_sent:
                on_sent()
            if counts[group] > 1:
                active.set()
                if not done.wait(timeout=5):
                    self.fail("shutdown never started")
                raise ValueError("stale mapping")

        def stop():
            self.assertTrue(active.wait(timeout=5))
            done.set()

        # A peer can still be returning from wait() when a fast reader
        # detects the error. Aborting then can mask the failure with a
        # BrokenBarrierError from the peer collected first.
        ready = threading.Barrier(3, timeout=5)
        with patch("passage_tenant_lifecycle.threading.Barrier", return_value=ready):
            with self.assertRaisesRegex(ValueError, "stale mapping"):
                stop_under_load(query, stop, 5)
        self.assertFalse(ready.broken)

    def test_pre_shutdown_failures_are_never_dropped(self):
        def fail(group, *, on_sent=None):
            if group:
                raise ValueError("scope")
            if on_sent:
                on_sent()

        with self.assertRaisesRegex(ValueError, "scope"):
            stop_under_load(fail, lambda: self.fail("premature shutdown"), 5)

    def test_dispatch_failure_aborts_startup(self):
        def query(group, *, on_sent=None):
            if on_sent:
                if group:
                    raise ConnectionRefusedError("dispatch")
                on_sent()

        with self.assertRaisesRegex(ConnectionRefusedError, "dispatch"):
            stop_under_load(query, lambda: self.fail("premature shutdown"), 5)

    def test_shutdown_accepts_only_transport_disconnects(self):
        for failure in (http.client.BadStatusLine("invalid"), TimeoutError()):
            drain = threading.Event()

            def query(group, *, on_sent=None):
                if on_sent:
                    on_sent()
                    self.assertTrue(drain.wait(timeout=5))
                    raise failure

            with self.assertRaises(type(failure)):
                stop_under_load(query, drain.set, 5)
