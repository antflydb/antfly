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

from pathlib import Path
from tempfile import TemporaryDirectory

import hashlib
import json
import threading
import time
import unittest
from io import BytesIO, StringIO
from types import SimpleNamespace
from concurrent.futures import Future
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from passage_write_stall import (
    exhaustive_recall,
    LATENCY_METRICS,
    copy_preload,
    database_digest,
    schedule_reads,
    serving_query,
    Server,
    run,
    await_ack,
    check_budgets,
    measure_warm,
    replacement_queries,
    replacement_wave,
    checkpoint_profile,
    stopped_storage,
    observe_idle,
    posting_lifetimes,
    runtime_wire_failures,
    probe_restart,
    prepare,
    verify_replacement,
    write_trace,
)


class LifecycleCostTest(unittest.TestCase):
    def test_idle_observation_uses_no_requests_and_rejects_early_exit(self):
        import subprocess
        from unittest.mock import Mock, patch

        child = Mock()
        child.wait.side_effect = [subprocess.TimeoutExpired("server", 5), 0]
        server = Mock(process=child)
        with patch(
            "passage_write_stall.server_io",
            side_effect=[{"write_bytes": 3}, {"write_bytes": 8}, None],
        ):
            self.assertEqual(observe_idle(server, 5)["process_io"], {"write_bytes": 5})
            with self.assertRaisesRegex(RuntimeError, "server exited"):
                observe_idle(server, 5)
        server.request.assert_not_called()
        child.wait.assert_called_with(timeout=5)

    def test_wire_failures_cannot_hide_behind_later_success(self):
        counts = runtime_wire_failures(
            [
                "warning: runtime status refresh failed err=error.MissingField",
                "warning: provisioned startup catch-up failed group=3 err=error.MissingField",
                "warning: runtime status refresh failed err=error.WriterLocked",
                "other err=error.MissingField",
                "runtime status refresh succeeded",
            ]
        )
        self.assertEqual(counts, {"refresh": 1, "catch_up": 1})

    def test_storage_accounts_once_for_each_retained_inode(self):
        with TemporaryDirectory() as tmp:
            db = Path(tmp)
            (db / "segment-3.afps").write_bytes(b"segments")
            (db / "segment-4.afps").hardlink_to(db / "segment-3.afps")
            (db / "wal-5.afpw").write_bytes(b"wal")
            (db / "link").symlink_to(db / "wal-5.afpw")
            (db / "state").write_bytes(b"metadata")
            snapshot = stopped_storage(db)
            self.assertEqual(snapshot["posting_segments"]["logical_bytes"], 8)
            self.assertEqual(snapshot["posting_wal"]["logical_bytes"], 3)
            self.assertEqual(snapshot["other"]["files"], 1)

    def test_restart_publication_and_cancel_remain_visible(self):
        publication = "dense posting checkpoint published generation=2 sequence=7 bytes=1024 kind=delta"
        before = checkpoint_profile(
            [
                publication,
                "dense posting checkpoint background build failed generation=3 err=Canceled",
            ]
        )
        after = checkpoint_profile(
            [
                publication.replace(
                    "kind=delta", "kind=compact_deltas trimmed_row_bytes=0"
                ),
                publication.replace("kind=delta", "kind=full trimmed_row_bytes=0"),
            ]
        )
        total = posting_lifetimes(before, after)
        self.assertEqual(total["published_bytes"], 3072)
        self.assertEqual(total["trim_reports"], 2)
        self.assertEqual(total["full_rewrites"], 1)
        self.assertEqual(total["canceled"], 1)
        self.assertEqual(total["incomplete"], 0)
        self.assertEqual(before["posting"]["published"], 1)


class ExhaustiveRecallTest(unittest.TestCase):
    def test_filtered_ties_do_not_replace_better_hits(self):
        with TemporaryDirectory() as d:
            path = Path(d) / "batch"
            rows = {
                str(i): {
                    "cohort": "odd" if i == 0 else "even",
                    "_embeddings": {"serve_vec": [min(i, 2)]},
                }
                for i in range(12)
            }
            path.write_text(json.dumps({"inserts": rows}))
            q = json.dumps(
                {
                    "embeddings": {"serve_vec": [0]},
                    "filter_query": {"term": "even"},
                    "limit": 10,
                }
            )

            def observation(first):
                return dict(
                    query_index=0,
                    error="changed",
                    _members=[
                        hashlib.sha256(json.dumps(str(i)).encode()).hexdigest()
                        for i in range(first, first + 10)
                    ],
                )

            r = observation(2)
            out = exhaustive_recall(
                [path],
                [q],
                {"control": [observation(1)], "during": [r, {"error": "skip"}]},
            )
            self.assertEqual(out["control"]["unknown"]["hits"], 10)
            self.assertEqual(out["during"]["unknown"]["hits"], 9)
            self.assertNotIn("_members", r)
            with self.assertRaises(ValueError):
                exhaustive_recall([path], [q], {"bad": [observation(0)]})


class CheckpointProfileTest(unittest.TestCase):
    def test_monotonic_join_and_partial_logs(self):
        profile = checkpoint_profile(
            [
                "antfly_stall_apply lock=1 op=2 operation=batch event=queued at_ns=0",
                "antfly_stall_apply lock=1 op=2 operation=batch event=acquired at_ns=100000000",
                "antfly_stall_apply lock=2 op=2 operation=batch event=queued at_ns=0",
                "antfly_stall_apply lock=2 op=2 operation=batch event=acquired at_ns=100000000",
                "antfly_stall_apply lock=3 op=2 operation=batch event=queued at_ns=1",
                "antfly_stall_reader lock=1 operation=flushPendingAppliedSequencesLocked start_ns=0 end_ns=95000000",
                "antfly_stall_reader lock=2 operation=flushPendingAppliedSequencesLocked start_ns=0 end_ns=60000000",
                "antfly_stall_reader lock=2 operation=flushPendingAppliedSequencesLocked start_ns=10000000 end_ns=90000000",
                "antfly_stall_checkpoint total_ns=123000000 publish_ns=3000000 file_ns=1000000 status_ns=1000000 stage_file_ns=120000000 installed=true",
                "antfly_stall_checkpoint total_ns=broken",
                "antfly_stall_apply lock=4 op=1 operation=batch event=queued antfly_stall_dense at_ns=1",
            ]
        )
        self.assertEqual(profile["incomplete"], 3)
        self.assertEqual(profile["waits_at_least_100ms"], 2)
        self.assertEqual(profile["slow_over_90pct_flush_overlap"], 1)
        self.assertEqual(profile["checkpoint_ms"]["stage_file"]["max"], 120)
        self.assertEqual(profile["installed"], 1)


class SourceProfileTest(unittest.TestCase):
    def test_scan_attempts_distinguish_row_work_from_no_progress(self):
        scan = "dense checkpoint delta scan generation=7 captured_wal_bytes="
        result = checkpoint_profile(
            [
                scan + "0 source_values=64 written_rows=0 deferred_dirty=38",
                scan + "0 source_values=0 written_rows=0",
                scan + "0 source_values=0 written_rows=20",
                scan + "8 source_values=2 written_rows=0",
                scan + "0 source_values=-1 written_rows=0",
                scan + "0 source_values=0",
            ]
        )["posting"]
        self.assertEqual(result["empty_wal_scans"], 3)
        self.assertEqual(result["empty_wal_no_work"], 1)
        self.assertEqual(result["empty_wal_values_without_scan_rows"], 1)
        self.assertEqual(result["empty_wal_rebuilt"], 1)
        self.assertEqual(result["incomplete"], 2)
        self.assertEqual(result["published"], 0)

    def test_worker_batches_and_published_bytes_are_independent(self):
        p = checkpoint_profile(
            [
                "dense posting checkpoint build started generation=4 wal_prefix_bytes=45000 trigger=row_ingest",
                "dense posting checkpoint staging sequence=4 bytes=9999",
                "dense posting checkpoint published generation=4 bytes=345 kind=delta",
                "dense posting checkpoint published generation=4 bytes=678 kind=full",
                "dense posting checkpoint published generation=5 bytes=9 kind=delta antfly_stall_apply",
                "dense posting checkpoint background build failed generation=6 err=Canceled",
                "antfly_bench_derived_worker index=build_vec documents=128 dense_apply_ms=352",
                "antfly_bench_derived_worker index=serve_vec documents=256 dense_apply_ms=999",
            ]
        )
        self.assertEqual(p["posting"]["row_ingest_wal_bytes"]["max"], 45000)
        self.assertEqual(p["posting"]["published_bytes"], 1023)
        self.assertEqual(p["posting"]["full_rewrites"], 1)
        self.assertEqual(p["posting"]["incomplete"], 1)
        self.assertEqual(p["posting"]["canceled"], 1)
        self.assertEqual(p["replacement_replay"]["documents"], 128)
        self.assertEqual(p["replacement_replay"]["apply_ms"], 352)

    def test_split_interleaved_source_and_text_checkpoints(self):
        phases = (
            "stage_base",
            "validate_blocks",
            "snapshot_suffix",
            "prepare_publication",
            "open_readers",
            "prepare_read_view",
            "prepare_inventory",
            "commit_manifest",
            "refresh_directory",
            "retire",
        )
        lines = [
            "antfly_stall_checkpoint total_ns=7 publish_ns=2 file_ns=1 status_ns=1"
        ]
        for i, phase in enumerate(phases):
            for ident in (1, 2, 3, 4):
                if ident == 3 and i == 3:
                    continue
                stamp = 0 if ident == 4 and i == 7 else i * ident * 1_000_000
                name = "stage_wal" if ident == 2 and i == 0 else phase
                lines.append(
                    f"antfly_stall_checkpoint checkpoint={ident} phase={name} at_ns={stamp}"
                )
        profile = checkpoint_profile(lines)
        self.assertEqual(profile["incomplete"], 0)
        self.assertEqual(profile["checkpoints"], 1)
        source = profile["source"]
        self.assertEqual((source["complete"], source["partial"]), (2, 2))
        self.assertEqual(source["timing_ms"]["stage_wal"]["max"], 2)
        self.assertEqual(source["timing_ms"]["stage_base"]["max"], 1)
        self.assertEqual(source["timing_ms"]["writer_fence"]["max"], 14)
        self.assertEqual(source["timing_ms"]["through_publish"]["max"], 18)


class WarmTest(unittest.TestCase):
    def test_scheduled_profile_excludes_queued_time_and_counts_each_read_once(self):
        from passage_write_stall import scheduled_profile

        rows = [dict(arrival_s=n, error="skipped") for n in (1, 1.5)]
        rows.extend(
            [
                dict(
                    arrival_s=0,
                    latency_ms=1600,
                    counters=dict(
                        hbc_search_ns=17,
                        hbc_rerank_read_mapped_requests=8,
                        search_route="x",
                        route_estimated_exact_work_ns=101,
                    ),
                ),
                dict(arrival_s=0, latency_ms=1000, counters=dict(hbc_search_ns=9)),
                dict(arrival_s=0, dispatch_delay_ms=1600, latency_ms=1700),
                dict(
                    arrival_s=0,
                    latency_ms=1900,
                    error="bad",
                    counters=dict(hbc_search_ns=999),
                ),
            ]
        )
        data = scheduled_profile(rows)
        self.assertEqual((data["successes"], data["spanning_skips"]), (3, 1))
        self.assertEqual(data["stages_ns"]["hbc_search_ns"]["count"], 2)
        self.assertEqual(
            data["request_counts"]["hbc_rerank_read_mapped_requests"]["max"], 8
        )
        self.assertNotIn("route_estimated_exact_work_ns", data["stages_ns"])
        self.assertEqual(data["spanning_stages_ns"]["hbc_search_ns"]["max"], 17)
        self.assertEqual(data["spanning_stages_ns"]["hbc_search_ns"]["count"], 1)

    def test_catalog_profile_keeps_retries_and_rejects_incomplete_pairs(self):
        from passage_write_stall import source_catalog_profile

        start = "antfly_stall_phase batch=3 phase=source_prepare at_ns=5"
        end = "antfly_stall_phase batch=3 phase=source_reserve at_ns=1000005"
        catalog = "antfly_bench_source_catalog base_filter=true segments=2 shards=4 filter_bytes=64 prepare_ns=45"
        record = source_catalog_profile([catalog, start, end, start, end])
        self.assertEqual(record["catalogs"][0]["filter_bytes"], 64)
        self.assertEqual(record["attempts"], 2)
        self.assertEqual(record["incomplete"], 0)
        self.assertEqual(record["preparation_ms"]["max"], 1)
        for lines in ([start], [end], [start, start, end], [catalog[:-2]]):
            self.assertEqual(source_catalog_profile(lines)["incomplete"], 1)

    def test_hot_rows_require_actual_resident_scans(self):
        from passage_write_stall import row_cache, check_row_cache

        tag = "info: antfly_bench_row_scoring leaves=10 resident="
        self.assertEqual(
            row_cache(["unrelated", tag + "0", tag + "8"]), dict(leaves=20, resident=8)
        )
        with self.assertRaises(ValueError):
            row_cache([tag + "11"])
        for enabled in (True, False):
            check_row_cache(row_cache([tag + str(int(enabled))]), enabled)
            for lines in ([], [tag + str(int(not enabled))]):
                with self.assertRaises(ValueError):
                    check_row_cache(row_cache(lines), enabled)

    def test_cgroup_pressure_reports_deltas_and_detects_resets(self):
        from passage_idle_pair import pressure, pressure_change

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertIsNone(pressure(root))
            (root / "memory.stat").write_text(
                "anon 1234\nfile 500\npgmajfault 8\nworkingset_refault_file 7\npgscan 3\n"
            )
            (root / "memory.events").write_text("oom 0\noom_kill 0\nhigh 0\nmax 15\n")
            for kind in ("io", "cpu", "memory"):
                (root / (kind + ".pressure")).write_text(
                    "some avg10=0.00 total=800\nfull avg10=0.00 total=50\n"
                )
            before = pressure(root)
            (root / "io.pressure").write_text("some total=902\nfull total=55\n")
            after = pressure(root)
            after["at"] = before["at"] + 1000
            change = pressure_change(before, after)
            self.assertEqual(change["delta"]["io_some_us"], 102)
            self.assertEqual(change["delta"]["io_full_us"], 5)
            self.assertEqual(change["file_bytes"], [500, 500])
            after["counters"]["pgmajfault"] = 0
            self.assertIsNone(pressure_change(before, after))
            self.assertIsNone(pressure_change(before, None))

    def test_idle_requires_publication_during_the_quiet_window(self):
        from passage_idle_pair import check_rewrite

        empty = checkpoint_profile([])["posting"]
        check_rewrite(empty, 0)
        with self.assertRaisesRegex(ValueError, "count"):
            check_rewrite(empty, 1)
        lines = [
            "dense posting checkpoint build started generation=6 wal_prefix_bytes=0 trigger=row_space",
            "dense posting checkpoint published generation=6 bytes=123 kind=full",
        ]
        published = checkpoint_profile(lines)["posting"]
        check_rewrite(published, 1)
        for broken in (
            lines[:1],
            lines[1:],
            lines * 2,
            lines + ["dense posting checkpoint background build failed err=Canceled"],
        ):
            with self.assertRaises(ValueError):
                check_rewrite(checkpoint_profile(broken)["posting"], 1)

    def test_warm_profile_requires_complete_stage_samples(self):
        queries = [json.dumps({"limit": 1, "id": i, "profile": True}) for i in range(8)]
        expected = [dict(ordered=str(i), members=[i]) for i in range(8)]

        def lookup(body):
            i = json.loads(body)["id"]
            counters = {"hbc_search_ns": i + 1}
            if i:
                counters["partial_ns"] = 123
            return dict(**expected[i], counters=counters)

        receipt = {}
        measure_warm(Mock(), queries, expected, 2, receipt, lookup=lookup)
        for width in ("1", "8"):
            stages = receipt["profile_by_width"][width]
            self.assertEqual(stages["hbc_search_ns"]["p95"], 8)
            self.assertNotIn("partial_ns", stages)

    def test_replacement_waves_pin_order_and_check_scopes(self):
        with TemporaryDirectory() as tmp:
            batches = prepare(Path(tmp), "build_vec", 72, 4, 2, 721, True)
            probes = replacement_queries(batches, True)
            self.assertEqual(len(probes), 32)
            with self.assertRaises(ValueError):
                replacement_queries(batches[:7], True)
            for path, query in ((batches[0], probes[0]), (batches[-1], probes[-1])):
                rows = json.loads(path.read_bytes())["inserts"].values()
                self.assertIn(
                    json.loads(query)["embeddings"], [r["_embeddings"] for r in rows]
                )

        class Client:
            process = None
            mode = "ok"

            def request(inner, endpoint, body):
                self.assertEqual(endpoint, "/build_vec/query")
                query = json.loads(body)
                self.assertEqual(query["indexes"], ["build_vec"])
                parity = int(query["filter_query"]["term"] == "odd")
                hits = [{"_id": f"build_vec-{2 * n + parity}"} for n in range(10)]
                if inner.mode == "reverse":
                    hits.reverse()
                elif inner.mode == "foreign":
                    hits[0]["_id"] = f"build_vec-{1 - parity}"
                elif inner.mode == "short":
                    hits.pop()
                return {"hits": {"hits": hits}}

        server = Client()
        before, after = {}, {}
        frozen = replacement_wave(server, probes, 1, before)
        replacement_wave(server, probes, 1, after, frozen)
        self.assertEqual(before["query_sha256"], after["query_sha256"])
        self.assertEqual(after["warm_by_width"]["8"]["count"], 32)
        server.mode = "reverse"
        with self.assertRaisesRegex(ValueError, "divergent"):
            replacement_wave(server, probes, 1, {}, frozen)
        server.mode = "foreign"
        with self.assertRaisesRegex(RuntimeError, "another cohort"):
            replacement_wave(server, probes, 1, {}, frozen)
        server.mode = "short"
        with self.assertRaisesRegex(ValueError, "incomplete replacement"):
            replacement_wave(server, probes, 1, {})

    def test_first_pass_separate_and_all_hits_required(self):
        queries = [json.dumps({"limit": 1, "id": i}) for i in range(8)]
        expected = [dict(ordered=str(i), members=[i]) for i in range(8)]
        receipt = {}
        with patch(
            "passage_write_stall.serving_query",
            side_effect=lambda _, body: expected[json.loads(body)["id"]],
        ):
            measure_warm(Mock(), queries, expected, 2, receipt)
        self.assertEqual([1, 8, 8, 1], [x["width"] for x in receipt["warm"]])
        for width in ("1", "8"):
            self.assertEqual(receipt["warm_by_width"][width]["count"], 16)
            self.assertGreater(receipt["warm_by_width"][width]["qps"], 0)
        receipt.update(write_ms={}, read_ms={})
        receipt["warm_by_width"]["1"]["p95_ms"] = 51
        self.assertIn("warm_p95", check_budgets(receipt, {"warm_p95": 50}))
        for observed in (
            dict(ordered="bad", members=[0]),
            dict(ordered="0", members=[]),
        ):
            with patch("passage_write_stall.serving_query", return_value=observed):
                with self.assertRaisesRegex(ValueError, "divergent"):
                    measure_warm(Mock(), queries, expected, 1, {})


class DistributionTest(unittest.TestCase):
    def test_payload_distribution_only_changes_non_witness_vectors(self):
        def rows(distribution):
            with TemporaryDirectory() as directory:
                paths = prepare(
                    Path(directory), "build_vec", 1024, 32, 64, 721, True, distribution
                )
                return [
                    r
                    for path in paths
                    for r in json.loads(path.read_bytes())["inserts"].values()
                ]

        original = rows("unique")
        for shape, lo, hi in (
            ("unique", 1024, 1024),
            ("mixed", 800, 900),
            ("duplicate", 96, 100),
        ):
            sample = rows(shape)
            self.assertEqual(original[:32], sample[:32])
            self.assertEqual(original[-1], sample[-1])
            self.assertEqual(len({r["label"] for r in sample}), 1024)
            groups = {}
            for row in sample:
                groups.setdefault(tuple(row["_embeddings"]["build_vec"]), set()).add(
                    row["cohort"]
                )
            self.assertTrue(lo <= len(groups) <= hi)
            if shape != "unique":
                self.assertTrue(any(len(cohorts) == 2 for cohorts in groups.values()))


class ReplacementTest(unittest.TestCase):
    def test_filtered_replacement_needs_both_frontiers(self):
        seed = {"label": "seed", "_embeddings": {"build_vec": [1, 0]}}
        last = {"label": "last", "_embeddings": {"build_vec": [0, 1]}, "cohort": "odd"}
        pending = [(8, 8, 2), (8, 9, 2), (9, 9, 1), (9, 9, 2)]
        broad = []

        def request(path, body=None, *, timeout):
            if path.endswith("/full_text_index_v0"):
                applied, target, rows = pending.pop(0)
                return {
                    "status": dict(
                        replay_applied_sequence=applied,
                        replay_target_sequence=target,
                        total_indexed=rows,
                    )
                }
            if body is None:
                return {
                    "status": dict(
                        dense_replay_applied_sequence=9,
                        dense_replay_target_sequence=9,
                        total_indexed=2,
                    )
                }
            scope = json.loads(body)["filter_query"]
            if "ids" in scope:
                key = scope["ids"][0]
            else:
                broad.append(scope)
                key = "wrong" if pending else "last"
            return {"hits": {"hits": [{"_id": key}]}}

        server = SimpleNamespace(
            args=SimpleNamespace(timeout=2),
            process=SimpleNamespace(pid=10, poll=lambda: None),
            request=request,
        )
        receipt = {}
        verify_replacement(server, seed, last, 8, 2, receipt)
        self.assertEqual(broad, [{"field": "cohort", "term": "odd"}])
        self.assertEqual(len(receipt["samples"]), 4)
        self.assertLess(receipt["dense_caught_up_s"], receipt["filter_ready_s"])
        self.assertEqual(receipt["last_ack_rank"], 1)

    def test_requires_last_vector_and_a_live_replacement_reader(self):
        seed = {"label": "seed", "_embeddings": {"build_vec": [1, 0]}}
        last = {"label": "last", "_embeddings": {"build_vec": [0, 1]}}

        for expected in ("last", "wrong", "transient", "target_miss", "bad_frontier"):
            seen = []

            def request(path, body=None, *, timeout):
                self.assertGreater(timeout, 0)
                if body is None:
                    return {
                        "status": {
                            "dense_posting_frontier": dict(
                                durable=9,
                                applied=9,
                                searchable=9,
                                consolidated=10 if expected == "bad_frontier" else 7,
                            ),
                            "dense_replay_applied_sequence": 9,
                            "dense_replay_target_sequence": 9,
                            "total_indexed": 2,
                        }
                    }
                if query_filter := json.loads(body).get("filter_query"):
                    key = query_filter["ids"][0]
                    if expected == "target_miss" and key == "last":
                        key = "wrong"
                else:
                    key = (
                        "last"
                        if expected == "target_miss"
                        or (expected == "transient" and seen)
                        else expected
                    )
                    seen.append(key)
                return {"hits": {"hits": [{"_id": key}]}}

            server = SimpleNamespace(
                args=SimpleNamespace(timeout=2),
                process=SimpleNamespace(pid=10, poll=lambda: None),
                request=request,
            )
            receipt = {}
            if expected == "last":
                verify_replacement(server, seed, last, 8, 2, receipt)
                self.assertEqual(receipt["last_ack_rank"], 1)
                self.assertGreater(receipt["reads"], 0)
                self.assertTrue(receipt["last_ack_targeted"])
                self.assertEqual(
                    7, receipt["samples"][0]["posting_frontier"]["consolidated"]
                )
            elif expected == "target_miss":
                with self.assertRaisesRegex(RuntimeError, "last_ack_targeted"):
                    verify_replacement(server, seed, last, 8, 2, receipt)
                self.assertNotIn("last_ack_rank", receipt)
            elif expected == "bad_frontier":
                with self.assertRaisesRegex(
                    ValueError, "inconsistent native posting frontier"
                ):
                    verify_replacement(server, seed, last, 8, 2, receipt)
            else:
                with self.assertRaisesRegex(RuntimeError, "expected top hit"):
                    verify_replacement(server, seed, last, 8, 2, receipt)
                self.assertNotIn("last_ack_rank", receipt)
                failure = receipt["last_ack_failure"]
                self.assertTrue(failure["targeted"]["matched"])
                self.assertEqual(failure["repeat"]["matched"], expected == "transient")


class LatencyBudgetTest(unittest.TestCase):
    def test_status_commit_modes_and_truncated_events(self):
        line = "antfly_stall_status count=1 defer_run_flush={} collect_ns=100 open_ns=1000 put_ns=0 commit_ns=533000000"
        p = checkpoint_profile(
            [
                line.format("true"),
                line.format("false"),
                line.format("true").split("commit_ns")[0],
            ]
        )
        self.assertEqual(p["incomplete"], 1)
        self.assertEqual(p["checkpoints"], 0)
        self.assertEqual(p["checkpoint_ms"]["status_deferred_commit"]["max"], 533)
        self.assertEqual(p["checkpoint_ms"]["status_regular_open"]["max"], 0.001)

    def test_publication_and_last_reader_follow_the_correct_apply_wait(self):
        lines = [
            "antfly_stall_apply event=acquired lock=2 op=70 at_ns=1",
            "antfly_stall_apply event=queued lock=2 batch=12 at_ns=5",
            "antfly_stall_apply event=released lock=2 op=70 at_ns=120",
            "antfly_stall_apply event=acquired lock=2 batch=12 at_ns=125",
            "antfly_stall_text_publish lock=2 op=70 commit_ns=95",
            "antfly_stall_text_publish lock=1 op=70 commit_ns=1",
            "antfly_stall_text_publish lock=2 op=71 commit_ns=2",
            "antfly_stall_apply event=queued lock=3 batch=12 at_ns=200",
            "antfly_stall_apply event=acquired lock=3 batch=12 at_ns=300",
            "antfly_stall_last_reader lock=3 activity=storage caller=0xff at_ns=299",
            "antfly_stall_last_reader lock=3 activity=storage caller=0xaa at_ns=301",
            "antfly_stall_last_reader lock=2 activity=storage caller=0xbb at_ns=299",
        ]
        with TemporaryDirectory() as directory:
            path = Path(directory) / "server.log"
            path.write_text("\n".join(lines))
            self.assertCountEqual(write_trace(path, 12), lines[:5] + lines[7:10])

    def test_merge_commit_gap_is_outside_both_apply_holds(self):
        publication = "antfly_stall_text_publish lock=2 op=70 finish_op=72 commit_ns=95"
        lines = [
            "antfly_stall_apply event=acquired lock=2 op=70 at_ns=1",
            "antfly_stall_apply event=released lock=2 op=70 at_ns=5",
            "antfly_stall_apply event=queued lock=2 batch=12 at_ns=7",
            "antfly_stall_apply event=acquired lock=2 batch=12 at_ns=8",
            "antfly_stall_apply event=released lock=2 batch=12 at_ns=10",
            "antfly_stall_apply event=acquired lock=2 op=72 at_ns=100",
            "antfly_stall_apply event=queued lock=2 batch=13 at_ns=102",
            "antfly_stall_apply event=released lock=2 op=72 at_ns=104",
            "antfly_stall_apply event=acquired lock=2 batch=13 at_ns=105",
            publication,
        ]
        with TemporaryDirectory() as directory:
            path = Path(directory) / "server.log"
            path.write_text("\n".join(lines))
            self.assertNotIn(publication, write_trace(path, 12))
            self.assertEqual(write_trace(path, 13).count(publication), 1)

    def test_reader_overlap_uses_lock_and_interval_even_if_logged_late(self):
        lines = [
            "antfly_stall_reader lock=2 operation=early start_ns=1 end_ns=5",
            "antfly_stall_apply event=queued lock=2 batch=12 at_ns=5",
            "antfly_stall_apply event=acquired lock=2 batch=12 at_ns=620",
            "antfly_stall_reader lock=2 operation=flush start_ns=1 end_ns=619",
            "antfly_stall_reader lock=3 operation=unrelated start_ns=3 end_ns=619",
            "antfly_stall_reader lock=2 operation=after start_ns=620 end_ns=680",
            "antfly_stall_reader lock=2 operation=broken start_ns=info: end_ns=12",
        ]
        with TemporaryDirectory() as directory:
            path = Path(directory) / "server.log"
            path.write_text("\n".join(lines))
            self.assertEqual(write_trace(path, 12), lines[1:4])

    def test_apply_wait_includes_prior_holder_and_exact_capacity_wake(self):
        lines = [
            "antfly_stall_apply event=acquired lock=2 batch=70 operation=derived_worker",
            "antfly_stall_apply event=queued lock=2 batch=12",
            "antfly_stall_apply event=released lock=2 batch=70",
            "antfly_stall_apply event=acquired lock=2 batch=12",
            "antfly_stall_capacity batch=12 event=waiting checkpoint=4 epoch=5",
            "antfly_stall_capacity_wake checkpoint=4 epoch=6",
            "antfly_stall_capacity_wake checkpoint=4 epoch=5",
        ]
        with TemporaryDirectory() as directory:
            path = Path(directory) / "server.log"
            path.write_text("\n".join(lines))
            self.assertEqual(write_trace(path, 12), lines[:5] + lines[6:])

    def test_worst_batch_joins_only_its_group_holder_release(self):
        lines = [
            "antfly_stall_group_holder batch=12 group=7 holder=apply",
            "antfly_stall_group_release group=8 holder=apply held_ms=345",
            "antfly_stall_group_release group=7 holder=apply held_ms=456",
            "antfly_stall_group_release group=7 holder=apply held_ms=789",
            "antfly_stall_phase batch=123 phase=other",
        ]
        with TemporaryDirectory() as directory:
            path = Path(directory) / "server.log"
            path.write_text("\n".join(lines))
            self.assertEqual(write_trace(path, 12), [lines[0], lines[2]])

    def test_partial_final_log_record_preserves_failure_trace(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "server.log"
            dispatch = "antfly_stall_phase batch=12 phase=source_prepare"
            for partial in (
                "antfly_stall_apply event=queued",
                "antfly_stall_group_release group=7",
                "antfly_stall_capacity_wake checkpoint=4",
            ):
                path.write_text(dispatch + "\n" + partial)
                self.assertEqual(write_trace(path, 12), [dispatch])

    def test_maximum_and_missing_restart_probe_fail_independently(self):
        receipt = {
            "write_ms": {"max": 138654, "p95": 579},
            "read_ms": {"p95": 25920},
            "restart_probes": {"dense": {"first_success_ms": 2000}},
        }
        failures = check_budgets(
            receipt,
            {
                "write_max": 10000,
                "write_p95": 500,
                "dense_p95": 25920,
                "document_ready": 1000,
                "dense_ready": 2000,
            },
        )
        self.assertEqual(set(failures), {"write_max", "write_p95", "document_ready"})
        self.assertEqual(failures["write_max"]["measured_ms"], 138654)
        self.assertIsNone(failures["document_ready"]["measured_ms"])


class OutstandingWriteTest(unittest.TestCase):
    def test_crash_requires_our_signal_and_an_existing_child(self):
        for alive, code in ((True, -9), (True, 1), (False, -9)):
            server = Server(SimpleNamespace(port=19836, timeout=1))
            child = Mock(pid=11, returncode=code)
            server.process = child
            child.poll.return_value = None if alive else code
            child.wait.return_value = code
            server.thread = Mock()
            if alive and code == -9:
                server.stop(crash=True)
                child.kill.assert_called_once()
            else:
                with self.assertRaises(RuntimeError):
                    server.stop(crash=True)
            child.terminate.assert_not_called()
            self.assertIsNone(server.process)

    def test_shutdown_watchdog_exit_is_a_failed_trial(self):
        server = Server(SimpleNamespace(port=19836, timeout=1))
        server.process = Mock(pid=11, returncode=1)
        server.process.poll.return_value = None
        server.process.wait.return_value = 1
        server.thread = Mock()
        with self.assertRaisesRegex(RuntimeError, "code 1"):
            server.stop()
        self.assertEqual(server.shutdown_events[0]["code"], 1)
        self.assertIsNone(server.process)
        server.stop()
        self.assertEqual(len(server.shutdown_events), 1)

    def test_burst_shares_one_scheduled_time(self):
        records = []
        now = time.monotonic()
        with patch(
            "passage_write_stall.serving_query", return_value={"ordered": "expected"}
        ):
            schedule_reads(
                None, [b"{}"], now, threading.Event(), records, now, 8, ["expected"], 8
            )
        self.assertEqual(len(records), 8)
        self.assertTrue(all(r["arrival_s"] == 0 and not r["error"] for r in records))

    def test_preload_order_changes_fail_the_scheduled_probe(self):
        hits = [{"_id": "a"}, {"_id": "b"}]
        server = SimpleNamespace(request=lambda *_: {"hits": {"hits": hits}})
        expected = [serving_query(server, b"{}")]
        hits.reverse()
        records = []
        now = time.monotonic()
        schedule_reads(
            server, [b"{}"], now, threading.Event(), records, now, 1, expected
        )
        self.assertIn("ranking diverged", records[0]["error"])
        self.assertEqual(records[0]["overlap"], 2)
        self.assertFalse(records[0]["same_top"])
        hits[1] = hits[0]
        with self.assertRaisesRegex(RuntimeError, "duplicate"):
            serving_query(server, b"{}")

    def test_preload_row_gate_checks_construction_before_copying(self):
        with TemporaryDirectory() as directory:
            source = Path(directory)
            db = source / "db"
            db.mkdir()
            (db / "segment").write_bytes(b"test")
            digest = database_digest(db)
            manifest = dict(contract={}, sha256=digest)
            arm = source / "arm"
            for settings in (None, {}, {"POSTING_ROW_DELTAS": "0"}):
                manifest["experiment_settings"] = settings
                (source / "preload.json").write_text(json.dumps(manifest))
                with self.assertRaisesRegex(ValueError, "POSTING_ROW_DELTAS"):
                    copy_preload(source, arm, {}, require_rows=True)
                self.assertFalse(arm.exists())
            receipt = {}
            manifest["experiment_settings"] = {"POSTING_ROW_DELTAS": "1"}
            (source / "preload.json").write_text(json.dumps(manifest))
            self.assertEqual(
                copy_preload(source, arm, {}, require_rows=True, receipt=receipt),
                digest,
            )
            self.assertEqual(
                receipt["preload_experiment_settings"], manifest["experiment_settings"]
            )
            self.assertEqual(len(receipt["preload_manifest_sha256"]), 64)

    def test_preload_copy_is_independent_and_rejects_drift(self):
        with TemporaryDirectory() as root:
            source = Path(root)
            db = source / "db"
            db.mkdir()
            (db / "segment").write_bytes(b"base")
            contract = dict(binary="build", inputs="batches")
            digest = database_digest(db)
            (source / "preload.json").write_text(
                json.dumps(dict(contract=contract, sha256=digest))
            )
            arm = source / "arm"
            self.assertEqual(copy_preload(source, arm, contract), digest)
            (arm / "segment").write_bytes(b"replacement")
            self.assertEqual(database_digest(db), digest)
            with self.assertRaisesRegex(ValueError, "input mismatch"):
                copy_preload(source, source / "wrong", dict(contract, inputs="changed"))
            (db / "segment").write_bytes(b"corrupt")
            with self.assertRaisesRegex(ValueError, "database mismatch"):
                copy_preload(source, source / "bad", contract)

    def test_timed_out_batch_has_its_own_trace_and_is_never_counted_as_acked(self):
        with TemporaryDirectory() as directory:
            root = Path(directory) / "trial"
            args = SimpleNamespace(
                output=root,
                binary=Path(__file__),
                rows=3,
                preload=1,
                batch=1,
                dims=2,
                seed=1,
                filtered=False,
                dense_embeddings="vector_store",
                read_start_after_batches=2,
                **{k + "_ms": None for k in LATENCY_METRICS},
            )
            failed_key = "build_vec-000000002"
            token = int.from_bytes(
                hashlib.sha256(failed_key.encode()).digest()[:8], "big"
            )
            holder = f"antfly_stall_group_holder batch={token} group=7 holder=startup"

            def request(path, body=None):
                if path == "/build_vec/indexes/build_vec" and body is None:
                    return {"status": {"dense_replay_applied_sequence": 0}}
                if (
                    path == "/build_vec/batch"
                    and failed_key in json.loads(body)["inserts"]
                ):
                    (root / "server.log").write_text(holder)
                    raise TimeoutError("batch deadline")
                return {}

            with (
                patch("passage_write_stall.Server") as server,
                patch("passage_write_stall.serving_query"),
                patch("passage_write_stall.schedule_reads"),
            ):
                server.return_value.request.side_effect = request
                server.return_value.phases = {}
                server.return_value.admission_blockers = {}
                with self.assertRaisesRegex(TimeoutError, "batch deadline"):
                    run(args)
            report = json.loads((root / "summary.json").read_text())
            self.assertFalse(report["complete"])
            self.assertEqual(report["acknowledged_batches"], 1)
            self.assertEqual(report["worst_write"]["first_key"], "build_vec-000000001")
            self.assertEqual(report["failed_write"]["first_key"], failed_key)
            self.assertEqual(report["failed_write"]["trace"], [holder])

    def test_reports_while_write_is_pending(self):
        future = Future()
        observations = []

        def observe():
            observations.append(future.done())
            future.set_result("ack")

        self.assertEqual(await_ack(future, observe, interval=0), "ack")
        self.assertEqual(observations, [False])

    def test_propagates_request_timeout(self):
        future = Future()
        future.set_exception(TimeoutError("client timeout"))
        with self.assertRaisesRegex(TimeoutError, "client timeout"):
            await_ack(future, self.fail, interval=0)


class ServerRequestTest(unittest.TestCase):
    def test_interleaved_split_trace_keeps_reading(self):
        server = Server(SimpleNamespace(port=19836))
        server.sequence_floor = 10
        prefix = "info: antfly_bench_derived_worker_hbc index=build_vec "
        lines = (
            prefix
            + "sequence=133info: antfly_stall_dense query=102\n"
            + prefix
            + "sequence=12 split_leaf_calls=7 nonroot_split_leaf_calls=2\n"
        )
        with TemporaryDirectory() as root:
            path = Path(root) / "server.log"
            server.logs(StringIO(lines), path)
            self.assertEqual(len(path.read_text().splitlines()), 2)
        self.assertEqual(server.incomplete_split_logs, 1)
        self.assertEqual((server.leaf_splits, server.splits), (7, 2))

    def test_http_error_uses_the_stable_code_or_legacy_error(self):
        server = Server(SimpleNamespace(port=19836, timeout=2))
        for body in (
            b'{"code":"storage_read_temporarily_unavailable","message":"try again"}',
            b'{"error":"storage_read_temporarily_unavailable"}',
        ):
            with self.subTest(body=body):
                failure = HTTPError(
                    server.base, 503, "Service Unavailable", {}, BytesIO(body)
                )
                with patch("passage_write_stall.urlopen", side_effect=failure):
                    with self.assertRaises(RuntimeError) as raised:
                        server.request()
                self.assertEqual(
                    str(raised.exception),
                    "GET : HTTP 503: storage_read_temporarily_unavailable",
                )


class RestartProbeTest(unittest.TestCase):
    def test_document_can_serve_while_catalog_and_dense_probe_are_pending(self):
        point_read = threading.Event()

        def request(path, body, timeout):
            if "/documents/" in path:
                self.assertEqual(path, "/build_vec/documents/known?fields=label")
                point_read.set()
                return {"label": "known"}
            self.assertTrue(point_read.wait(timeout))
            return {"hits": {"hits": [1]}} if body else [{"name": "serve_vec"}]

        server = SimpleNamespace(
            started_at=time.monotonic(),
            args=SimpleNamespace(timeout=2),
            process=SimpleNamespace(poll=lambda: None),
            request=request,
        )
        receipts = {}
        probe_restart(server, "known", b"{}", receipts)
        self.assertEqual(set(receipts), {"catalog", "document", "dense"})
        for record in receipts.values():
            self.assertIsNotNone(record["first_success_ms"])
            self.assertEqual(record["errors"], {})

    def test_ready_response_arriving_after_deadline_is_not_counted(self):
        clock = threading.local()
        all_requests = threading.Barrier(3)

        def request(path, body, timeout):
            self.assertEqual(timeout, 2)
            all_requests.wait(timeout)
            clock.received = True
            if "/documents/" in path:
                return {"label": "known"}
            return {"hits": {"hits": [1]}} if body else [{"name": "serve_vec"}]

        server = SimpleNamespace(
            started_at=10,
            args=SimpleNamespace(timeout=2),
            process=SimpleNamespace(poll=lambda: None),
            request=request,
        )
        receipts = {}
        with patch(
            "passage_write_stall.time.monotonic",
            side_effect=lambda: 13 if getattr(clock, "received", False) else 10,
        ):
            with self.assertRaisesRegex(TimeoutError, "restart catalog probe failed"):
                probe_restart(server, "known", b"{}", receipts)
        for record in receipts.values():
            self.assertIsNone(record["first_success_ms"])
            self.assertEqual(
                record["errors"], {"response arrived after the restart deadline": 1}
            )
