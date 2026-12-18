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

from passage_cold_wave import (
    compare,
    compare_posting_trials,
    db_wave,
    load_db_plan,
    opening_control_signature,
    ordered_posting_trial,
    posting_traffic,
)


class ColdWaveTest(unittest.TestCase):
    def test_ordered_trial_requires_verified_cold_and_warm_ranking(self):
        plan = [dict(ordinal=0, eligible=150)]
        cold = f"""passage_page_io reads=5 bytes=65536 warm=false
passage_frozen_query ordinal=0 eligible=150 candidates=107 db_ns=80 queue_ns=10 from_release_ns=100 warm=false outcome=ok
passage_db_recall bits=4 ordinal=0 overlap=97 digest={"c" * 64} warm=false
passage_wave_memory process_peak_rss_kib=44 warm=false
passage_wave_admission inflight=1 max_queue_ns=10 warm=false
PASSAGE_PAGE callers=1 hits=100 wave_ns=102 warm=false
"""
        warm = cold.replace("warm=false", "warm=true").replace(
            "reads=5 bytes=65536", "reads=0 bytes=0"
        )
        log = (
            "passage_page_eviction pages=105\n"
            "passage_primary_eviction pages=15\n"
            "passage_ordered_reads calls=2 bytes=512000 span=262144\n"
            + cold
            + warm
            + "passage_sustained width=1 samples=10 p50_ns=8 p95_ns=10 p99_ns=11 max_ns=11 reads=0 bytes=0\n"
            + "1 passed; 0 skipped; 0 failed; 0 leaked.\n"
        )
        with TemporaryDirectory() as temp:
            path = Path(temp) / "trial.log"
            path.write_text(log)
            with self.assertRaisesRegex(ValueError, "recovery"):
                ordered_posting_trial(path, plan, 1, 262144)
            result = ordered_posting_trial(
                path, plan, 1, 262144, recovery_metered=False
            )
            self.assertEqual(result["warm_p95_ns"], 10)
            self.assertFalse(result["recovery_metered"])
            paths = [Path(temp) / f"trial{i}.log" for i in range(4)]
            wide = log.replace("span=262144", "span=1048576").replace(
                "reads=5", "reads=4"
            )
            for receipt, content in zip(paths, [log, wide, wide, log]):
                receipt.write_text(content)

            def compare_spans():
                return compare_posting_trials(
                    paths, plan, 1, {"0": "c" * 64}, recovery_metered=False
                )

            self.assertEqual(
                compare_spans()["improvements"],
                {"physical_reads": True, "wave_s": False, "slowest_s": False},
            )
            for bad, message in (
                ("passage_route control=hbc selected=hbc\n" + wide, "treatment"),
                (wide.replace("c" * 64, "d" * 64), "oracle"),
                (wide.replace("overlap=97", "overlap=96"), "workload"),
                (wide.replace("bytes=512000", "bytes=511999"), "byte count"),
                ("passage_projection_served rows=100 warm=false\n" + wide, "treatment"),
                (
                    "passage_filter_cover enabled=true predicates=1\n" + wide,
                    "treatment",
                ),
                ("passage_db_rebuild bits=4 rows=123 ns=42\n" + wide, "population"),
                (
                    "passage_alias_build enabled=true duplicate_rows=7 files=2 ns=3000000000\n"
                    "passage_alias_reads redirects=7 warm=false\n"
                    "passage_alias_reads redirects=0 warm=true\n" + wide,
                    "treatment",
                ),
                (log, "treatment"),
            ):
                paths[1].write_text(bad)
                with self.assertRaisesRegex(ValueError, message):
                    compare_spans()
            for bad in (
                log.replace(warm, warm.replace("c" * 64, "d" * 64)),
                log.replace("samples=10", "samples=9"),
                log.replace("max_ns=11 reads=0", "max_ns=11 reads=5"),
                log.replace("p95_ns=10", "p95_ns=13"),
            ):
                path.write_text(bad)
                with self.assertRaises(ValueError):
                    ordered_posting_trial(path, plan, 1, 262144, recovery_metered=False)

            marker = "passage_sparse_config mid_cap=96 span=262144"
            sparse = log.replace(
                "passage_ordered_reads calls=2 bytes=512000 span=262144", marker
            )
            for phase in ("false", "true"):
                sparse = sparse.replace(
                    f"PASSAGE_PAGE callers=1 hits=100 wave_ns=102 warm={phase}",
                    f'passage_frozen_phases ordinal=0 warm={phase} profile={{"hbc_leaves_explored":96}}\n'
                    f"PASSAGE_PAGE callers=1 hits=100 wave_ns=102 warm={phase}",
                )
            for receipt, span in zip(paths, (262144, 1048576, 1048576, 262144)):
                receipt.write_text(sparse.replace("span=262144", f"span={span}"))

            def sparse_trials():
                return compare_posting_trials(
                    paths,
                    plan,
                    1,
                    {"0": "c" * 64},
                    recovery_metered=False,
                    sparse_cap=96,
                )

            self.assertEqual(sparse_trials()["trials"][0]["posting"]["calls"], 0)
            with self.assertRaisesRegex(ValueError, "sparse"):
                compare_spans()
            for bad in (
                sparse.replace(marker, ""),
                sparse.replace("mid_cap=96", "mid_cap=95"),
                sparse.replace("span=262144", "span=1048576"),
                sparse.replace('explored":96', 'explored":97', 1),
                sparse.replace('explored":96', 'explored":0'),
                sparse.replace("hbc_leaves_explored", "unknown"),
                sparse + marker + "\n",
                log + marker + "\n",
            ):
                paths[0].write_text(bad)
                with self.assertRaisesRegex(ValueError, "sparse"):
                    sparse_trials()

    def test_posting_span_must_activate_before_the_cold_boundary(self):
        record = "passage_ordered_reads calls=2 bytes=512000 span=262144\n"
        empty = "passage_ordered_reads calls=0 bytes=0 span=262144\n"
        boundary = "passage_page_io reads=9 bytes=900000 warm=false\n"
        self.assertEqual(
            posting_traffic(record + empty + boundary, 262144),
            dict(calls=2, bytes=512000, span=262144),
        )
        for bad in (
            record,
            empty + boundary,
            record + boundary + empty,
            record.replace("calls=2", "calls=1") + boundary,
            record + empty.replace("262144", "1048576") + boundary,
            record + empty.replace("bytes=0", "bytes=bad") + boundary,
        ):
            with self.assertRaises(ValueError):
                posting_traffic(bad, 262144)

    def test_opening_control_requires_same_slow_caller_and_rerank_stages(self):
        profile = dict(metadata_ns=19_910_000_000, artifact_ns=8_520_000_000)
        caller = dict(ordinal=0, service_ns=61_970_000_000, profile=profile)
        wave = dict(caller_timings=[caller], physical_reads=14507)
        self.assertTrue(opening_control_signature(wave, 40)["matched"])
        for mismatch in (
            dict(service_ns=1_000_000_000),
            dict(ordinal=1),
            dict(profile=None),
            dict(profile=dict(profile, metadata_ns=0)),
            dict(profile=dict(profile, artifact_ns=0)),
        ):
            with self.subTest(mismatch=mismatch):
                altered = dict(wave, caller_timings=[dict(caller, **mismatch), caller])
                self.assertFalse(opening_control_signature(altered, 40)["matched"])
        warm = dict(wave, physical_reads=0)
        self.assertFalse(opening_control_signature(warm, 40)["matched"])

    def test_projection_image_rejects_warm_leakage_and_incomplete_coverage(self):
        from passage_cold_wave import projection_image

        sample = """passage_image_build mode=use count=100 size=6250 ns=40 reads=100 bytes=409600
passage_image_evicted pages=2
passage_image_hit rows=100 first_load_ns=23 warm=false
passage_image_hit rows=100 first_load_ns=23 warm=true"""
        self.assertEqual(projection_image(sample.splitlines(), 1)["first_load_ns"], 23)
        control = sample.replace("mode=use", "mode=control").replace(
            "rows=100 first_load_ns=23", "rows=0 first_load_ns=0"
        )
        self.assertEqual(projection_image(control.splitlines(), 1)["first_load_ns"], 0)
        proof = ["passage_presence_proof rows=100 warm=" + x for x in ("false", "true")]
        self.assertTrue(
            projection_image(sample.splitlines() + proof, 1)["presence_proof"]
        )
        self.assertFalse(projection_image(sample.splitlines(), 1)["presence_proof"])
        for bad in (
            proof,
            proof[:1] + sample.splitlines(),
            control.splitlines() + proof,
            sample.splitlines() + proof[::-1],
            sample.splitlines() + proof * 2,
        ):
            with self.assertRaises(ValueError):
                projection_image(bad, 1)
        for bad in (
            sample.replace("rows=100", "rows=99"),
            sample.replace("pages=2", "pages=1"),
            sample.replace("ns=23 warm=true", "ns=24 warm=true"),
            sample.replace("mode=use", "mode=control"),
            sample.split("warm=true")[0],
            sample.replace("warm=true", "warm=false"),
        ):
            with self.assertRaises(ValueError):
                projection_image(bad.splitlines(), 1)

    def test_db_precision_requires_its_own_scope_and_recall_receipts(self):
        plan = [dict(ordinal=0, eligible=150, candidates=220)]
        receipt = f"""passage_page_eviction pages=105
passage_page_io reads=52 bytes=65536 warm=false
passage_frozen_query ordinal=0 eligible=150 candidates=107 db_ns=80 from_release_ns=100 warm=false outcome=ok
passage_db_recall bits=4 ordinal=0 overlap=97 digest={"c" * 64} warm=false
passage_wave_memory process_peak_rss_kib=44 warm=false
PASSAGE_PAGE callers=1 hits=100 wave_ns=102 warm=false
1 passed; 0 skipped; 0 failed; 0 leaked.
"""
        with TemporaryDirectory() as temp:
            path = Path(temp) / "trial.log"
            path.write_text(receipt)
            self.assertEqual(db_wave(path, plan, 1, precision=4)[2]["overlap"], [97])
            with self.assertRaises(ValueError):
                db_wave(path, plan, 1)
            for old, new in (
                ("bits=4", "bits=1"),
                ("overlap=97", "overlap=101"),
                ("eligible=150", "eligible=151"),
                ("passage_db_recall", "missing"),
                ("candidates=107", "candidates=0"),
            ):
                path.write_text(receipt.replace(old, new))
                with self.assertRaises(ValueError):
                    db_wave(path, plan, 1, precision=4)

    def test_standalone_db_wave_checks_io_workload_and_elapsed_time(self):
        plan = [dict(ordinal=288, eligible=1000, candidates=200)]
        receipt = """passage_page_eviction pages=100
passage_page_io reads=4 bytes=16384 warm=false
passage_frozen_query ordinal=288 eligible=1000 candidates=200 metadata_ns=11 db_ns=80 from_release_ns=100 warm=false outcome=ok
passage_wave_memory process_peak_rss_kib=42 warm=false
PASSAGE_PAGE callers=1 hits=100 wave_ns=102 warm=false
1 passed; 0 skipped; 0 failed; 0 leaked.
"""
        with TemporaryDirectory() as temp:
            path = Path(temp) / "wave.log"
            path.write_text(receipt)
            _, _, stats = db_wave(path, plan, 1)
            self.assertEqual(stats["physical_reads"], 4)
            paired = (
                "1/2 storage.db.db.test.filtered passage page projects top 100 only after a fresh wave release...OK\n"
                "2/2 storage.db.db.test.filtered passage page projects top 100 with bounded source reads..."
                + receipt.replace("1 passed", "2 passed")
            )
            path.write_text(paired)
            self.assertEqual(db_wave(path, plan, 1)[2], stats)
            for bad in (
                paired.replace("release...OK", "release...FAIL"),
                paired.replace("2 passed", "1 passed"),
                paired.replace("2/2 storage", "2/2 unrelated"),
                paired.replace("0 skipped", "1 skipped"),
                paired + "1 passed; 0 skipped; 0 failed; 0 leaked.\n",
            ):
                path.write_text(bad)
                with self.assertRaisesRegex(ValueError, "missing standalone"):
                    db_wave(path, plan, 1)
            self.assertIsNone(stats["concurrent_recovery_io"])
            build = "passage_alias_build enabled=true duplicate_rows=7 files=2 ns=3000000000\n"
            counters = "passage_alias_build_io reads=13 bytes=53248 peak_rss_kib=91\n"
            redirect = "passage_alias_reads redirects=2 warm=false\n"
            path.write_text(counters + build + redirect + receipt)
            sample = db_wave(path, plan, 1)[2]
            self.assertEqual(sample["alias_redirects"], 2)
            self.assertEqual(
                sample["alias_preparation"],
                dict(
                    enabled=True,
                    duplicate_rows=7,
                    files=2,
                    seconds=3,
                    physical_reads=13,
                    physical_bytes=53248,
                    process_peak_rss_kib=91,
                ),
            )
            self.assertEqual(sample["physical_reads"], 4)
            path.write_text(build + redirect + receipt)
            self.assertIsNone(
                db_wave(path, plan, 1)[2]["alias_preparation"]["physical_reads"]
            )
            for invalid in (
                counters * 2 + build + redirect,
                counters + redirect,
                build + redirect.replace("redirects=2", "redirects=0"),
                build.replace("enabled=true", "enabled=false") + redirect,
            ):
                path.write_text(invalid + receipt)
                with self.assertRaises(ValueError):
                    db_wave(path, plan, 1)

            path.write_text(
                "passage_recovery_io reads=77 bytes=9000 warm=false\n" + receipt
            )
            _, _, overlap = db_wave(path, plan, 1)
            self.assertEqual(
                overlap["concurrent_recovery_io"], dict(reads=77, bytes=9000)
            )
            self.assertEqual(overlap["physical_reads"], 4)
            before = (
                "passage_resident warm=false after=false rss_kib=30 "
                "anon_kib=23 file_kib=7 peak_kib=80\n"
            )
            after = before.replace("after=false", "after=true").replace(
                "rss_kib=30", "rss_kib=50"
            )
            path.write_text(before + after + receipt)
            sample = db_wave(path, plan, 1)[2]["resident_kib"]
            self.assertEqual(sample["before"]["rss"], 30)
            self.assertEqual(sample["after"]["rss"], 50)
            for invalid in (
                before,
                after + before,
                before * 2 + after,
                before + after.replace("peak_kib=80", "peak_kib=10"),
                before + after.replace("warm=false", "warm=true"),
            ):
                path.write_text(invalid + receipt)
                with self.assertRaisesRegex(ValueError, "resident memory"):
                    db_wave(path, plan, 1)
            self.assertIsNone(stats["db_open_before_wave"])
            opened = "passage_page_open ns=88000000000 reads=8939 bytes=347348992\n"
            path.write_text(opened + receipt)
            _, _, with_open = db_wave(path, plan, 1)
            self.assertEqual(
                with_open["db_open_before_wave"],
                dict(seconds=88, reads=8939, bytes=347348992),
            )
            self.assertEqual(with_open["slowest_service_s"], stats["slowest_service_s"])
            path.write_text(opened * 2 + receipt)
            with self.assertRaisesRegex(ValueError, "DB open receipt"):
                db_wave(path, plan, 1)
            for old, new in (
                ("pages=100", "pages=0"),
                ("ordinal=288", "ordinal=0"),
                ("reads=4", "reads=0"),
                ("outcome=ok", "outcome=error"),
                ("wave_ns=102", "wave_ns=99"),
                ("1 passed", "0 passed"),
                ("1 passed", "11 passed"),
            ):
                with self.subTest(change=new):
                    path.write_text(receipt.replace(old, new))
                    with self.assertRaises(ValueError):
                        db_wave(path, plan, 1)
            self.assertIsNone(stats["primary_pages_evicted_by_fixture"])
            primary = "passage_primary_eviction pages=55\n"
            primary = "1/1 storage.db.db.test.filtered passage page..." + primary
            path.write_text(primary + receipt)
            self.assertEqual(
                db_wave(path, plan, 1)[2]["primary_pages_evicted_by_fixture"], 55
            )
            for invalid in (
                primary * 2,
                primary.replace("55", "0"),
                primary.replace("55", "101"),
            ):
                path.write_text(invalid + receipt)
                with self.assertRaisesRegex(ValueError, "primary eviction"):
                    db_wave(path, plan, 1)
            paths = [Path(temp) / f"run-{i}.log" for i in range(4)]
            for i, sample in enumerate(paths):
                sample.write_text((primary if i == 3 else "") + receipt)
            with self.assertRaisesRegex(ValueError, "different primary eviction"):
                compare(paths[:2], paths[2:], width=1, db_plan=plan)
            for counts, reduced in (((7, 9, 6, 5), True), ((7, 9, 5, 7), False)):
                for sample, count in zip(paths, counts, strict=True):
                    sample.write_text(receipt.replace("reads=4", f"reads={count}"))
                comparison = compare(paths[:2], paths[2:], width=1, db_plan=plan)
                self.assertEqual(
                    comparison["candidate_reads_below_control_range"], reduced
                )
            scheduled = [dict(plan[0], arrival_offset_ns=10)]
            event = (
                "passage_arrival ordinal=288 planned_ns=10 actual_ns=15 warm=false\n"
            )
            path.write_text(event + receipt)
            _, times, stats = db_wave(path, scheduled, 1)
            self.assertEqual(times, [90e-9])
            self.assertEqual(stats["max_dispatch_lateness_s"], 5e-9)
            self.assertEqual(stats["wave_s"], 102e-9)
            self.assertEqual(stats["slowest_service_s"], 80e-9)
            self.assertEqual(stats["completion_spread_s"], 0)
            queued = (
                "passage_wave_admission inflight=1 max_queue_ns=5 warm=false\n"
                + event
                + receipt.replace("db_ns=80", "queue_ns=5 db_ns=80")
            )
            path.write_text(queued)
            _, times, stats = db_wave(path, scheduled, 1)
            self.assertEqual(times, [90e-9])
            self.assertEqual(stats["admission"], dict(inflight=1, max_queue_ns=5))
            self.assertEqual(stats["caller_timings"][0]["queue_ns"], 5)
            for sample in paths:
                sample.write_text(queued)
            paths[0].write_text(event + receipt)
            with self.assertRaisesRegex(ValueError, "different admission limits"):
                compare(paths[:2], paths[2:], width=1, db_plan=scheduled)
            for bad in (
                queued.replace("inflight=1", "inflight=2"),
                queued.replace("max_queue_ns=5", "max_queue_ns=4"),
                queued.replace("queue_ns=5", "queue_ns=6"),
                queued.replace(" queue_ns=5 db_ns=", " db_ns="),
            ):
                path.write_text(bad)
                with self.assertRaises(ValueError):
                    db_wave(path, scheduled, 1)
            profile = 'passage_frozen_phases ordinal=288 warm=false profile={"artifact_ns":32}\n'
            path.write_text(profile + event + receipt)
            _, _, stats = db_wave(path, scheduled, 1)
            self.assertEqual(stats["slowest_service_ordinal"], 288)
            self.assertEqual(
                stats["slowest_service_profile"], {"artifact_ns": 32, "metadata_ns": 11}
            )
            path.write_text(
                profile.replace("ordinal=288", "ordinal=8") + event + receipt
            )
            with self.assertRaisesRegex(ValueError, "phase profiles"):
                db_wave(path, scheduled, 1)
            for bad in (
                "",
                event.replace("actual_ns=15", "actual_ns=25"),
                event.replace("planned_ns=10", "planned_ns=0"),
            ):
                path.write_text(bad + receipt)
                with self.assertRaisesRegex(ValueError, "arrival"):
                    db_wave(path, scheduled, 1)
            path.write_text("passage_shortlist ordinal=288 ids=[1]\n" + receipt)
            with self.assertRaisesRegex(ValueError, "untimed diagnostic"):
                db_wave(path, plan, 1)
            manifest = Path(temp) / "plan.json"
            manifest.write_text(json.dumps(plan))
            path.write_text("0" * 64 + "  plan.json")
            with self.assertRaisesRegex(ValueError, "manifest"):
                load_db_plan(manifest, path)

    def test_mixed_db_wave_preserves_order_and_checks_ordinary_results(self):
        plan = [dict(ordinal=i, eligible=1000, candidates=200) for i in range(8)]
        rows = [
            (
                "passage_frozen_query eligible=1000 candidates=200"
                if i == 0
                else "passage_unprofiled_query"
            )
            + f" ordinal={i} db_ns=50 from_release_ns=90 warm=false outcome=ok"
            for i in range(8)
        ]
        with TemporaryDirectory() as temp:
            path = Path(temp) / "mix.log"
            receipt = "\n".join(
                [
                    "passage_page_eviction pages=100",
                    "passage_page_io reads=4 bytes=16384 warm=false",
                    *rows,
                    "passage_wave_memory process_peak_rss_kib=42 warm=false",
                    "PASSAGE_PAGE_UNPROFILED callers=8 hits=100 wave_ns=90 warm=false",
                    "1 passed; 0 skipped; 0 failed; 0 leaked.",
                ]
            )
            path.write_text(receipt)
            _, _, stats = db_wave(path, plan, 8)
            self.assertEqual(stats["profiled_ordinals"], [0])
            # An ordinary caller can be slowest. Preserve the other caller's
            # measured phases without attributing them to the ordinary caller.
            profiled = receipt.replace(rows[1], rows[1].replace("db_ns=50", "db_ns=70"))
            path.write_text(
                profiled
                + '\npassage_frozen_phases ordinal=0 warm=false profile={"hbc_scan_bandwidth_queue_ns":32}\n'
            )
            _, _, mixed = db_wave(path, plan, 8)
            self.assertEqual(mixed["slowest_service_ordinal"], 1)
            self.assertIsNone(mixed["slowest_service_profile"])
            self.assertEqual(
                mixed["caller_timings"][0]["profile"]["hbc_scan_bandwidth_queue_ns"], 32
            )
            self.assertEqual(
                mixed["caller_timings"][1], dict(ordinal=1, service_ns=70, profile=None)
            )
            for invalid in (
                rows[1].replace("ok", "OrderedSourceOracleMismatch"),
                rows[2],
                rows[1].replace("unprofiled_query", "frozen_query"),
            ):
                path.write_text(receipt.replace(rows[1], invalid))
                with self.assertRaises(ValueError):
                    db_wave(path, plan, 8)

    def test_opening_tail_requires_staggered_original_callers(self):
        from passage_cold_wave import check_opening_wave

        plan = [
            dict(ordinal=i, arrival_offset_ns=t)
            for i, t in enumerate(
                (
                    0,
                    507116079,
                    1077898026,
                    1632941008,
                    2248468876,
                    2866024971,
                    3379991055,
                    4010811806,
                )
            )
        ]
        oracle = {str(i): "a" * 64 for i in range(8)}
        check_opening_wave(plan, oracle, 8)
        for invalid in (
            plan[::-1],
            plan[1:],
            [dict(q, arrival_offset_ns=0) for q in plan],
        ):
            with self.assertRaises(ValueError):
                check_opening_wave(invalid, oracle, 8)
        with self.assertRaises(ValueError):
            check_opening_wave(plan, None, 8)

    def test_zig_plan_must_agree_with_separate_source_oracle(self):
        plan = [dict(ordinal=0, expected_digest="a" * 64)]
        for oracle in ({}, {"0": "b" * 64}, {"0": "a" * 64, "1": "b" * 64}):
            with self.assertRaisesRegex(
                ValueError, "differs from the scoped source oracle"
            ):
                compare([], [], oracle=oracle, db_plan=plan)
        # A matching independent digest advances to the repeated-cold-start check.
        with self.assertRaisesRegex(ValueError, "at least two"):
            compare([], [], oracle={"0": "a" * 64}, db_plan=plan)

    def test_standalone_serving_plan_requires_scoped_oracle_and_exact_range(self):
        from passage_serving_plan import build

        vector = [1.0] + [0.0] * 767
        questions = [
            dict(
                phase="after-schema-change",
                tenant="archive",
                a=vector,
                filter={"field": "retention_years", "equals": 7},
            )
            for _ in range(8)
        ]
        oracle = {str(i): f"{i:064x}" for i in range(8)}
        observations = [
            dict(
                ordinal=i,
                warm=False,
                rank_and_scope_match=True,
                ordered_digest=oracle[str(i)],
                stages=dict(
                    native_filter_candidate_count=112,
                    hbc_rerank_candidate_count=110,
                ),
            )
            for i in reversed(range(8))
        ]
        plan = build(questions, observations, oracle)
        self.assertEqual([r["ordinal"] for r in plan], list(range(8)))
        self.assertEqual(
            json.loads(plan[0]["filter"])["conjuncts"],
            [
                {"term": {"tenant": "archive"}},
                {
                    "numeric_range": {
                        "field": "retention_years",
                        "min": 7,
                        "max": 7,
                        "inclusive_min": True,
                        "inclusive_max": True,
                    }
                },
            ],
        )
        observations[0]["ordered_digest"] = "f" * 64
        with self.assertRaisesRegex(ValueError, "oracle"):
            build(questions, observations, oracle)

    def test_historical_arrivals_join_on_ordinal_and_ordered_projection(self):
        from passage_serving_plan import add_arrival_schedule

        plan = [dict(ordinal=i, expected_digest=str(i)) for i in range(8)]
        records = [
            dict(
                ordinal=i,
                ordered=str(i),
                status=200,
                count=100,
                scope_errors=0,
                start=1000 + i * 0.5,
            )
            for i in range(8)
        ]
        scheduled = add_arrival_schedule(plan, list(reversed(records)))
        self.assertEqual(
            [r["arrival_offset_ns"] for r in scheduled],
            [i * 500_000_000 for i in range(8)],
        )
        self.assertNotIn("arrival_offset_ns", plan[0])
        for changes in (
            dict(ordered="wrong"),
            dict(status=503),
            dict(start=999),
            dict(start=2000),
            dict(start=float("nan")),
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                add_arrival_schedule(
                    plan, records[:-1] + [dict(records[-1], **changes)]
                )
        for bad in (records[1:], records + records[:1]):
            with self.assertRaises(ValueError):
                add_arrival_schedule(plan, bad)

    def test_single_reader_oracle_and_width(self):
        from passage_cold_wave import wave

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "single.jsonl"
            digest = "9" * 64
            row = {
                "ordinal": 0,
                "warm": False,
                "status": 200,
                "rank_and_scope_match": True,
                "ordered_digest": digest,
                "seconds": 0.25,
                "completed_from_wave_start_s": 0.26,
            }
            path.write_text(json.dumps(row))
            self.assertEqual(wave(path, {"0": digest}, width=1)[2]["correct"], 1)
            full_oracle = {str(i): digest for i in range(8)}
            self.assertEqual(wave(path, full_oracle, width=1)[2]["correct"], 1)
            with self.assertRaises(ValueError):
                wave(path, {"0": digest}, width=8)
            with self.assertRaises(ValueError):
                wave(path, {"1": digest}, width=1)

    def test_failed_probe_exports_only_recognized_error_tokens(self):
        from passage_cold_wave import wave

        with TemporaryDirectory() as tmp:
            p = Path(tmp) / "error.jsonl"
            row = dict(
                ordinal=0,
                warm=False,
                seconds=1,
                completed_from_wave_start_s=1,
                http_status=200,
                query_status=503,
                private_error_fields={
                    "error": "StorageReadTemporarilyUnavailable",
                    "message": "private document name",
                },
            )
            for envelope, expected in (
                (row["private_error_fields"], ["StorageReadTemporarilyUnavailable"]),
                (
                    {"code": "storage_read_temporarily_unavailable"},
                    ["storage_read_temporarily_unavailable"],
                ),
                ({"error": "unknown private failure"}, []),
            ):
                p.write_text(json.dumps(dict(row, private_error_fields=envelope)))
                failures = wave(p, width=1)[2]["failures"]
                self.assertEqual(failures[0]["reported_error_tokens"], expected)
                self.assertEqual(failures[0]["reason"], "query_error")
                self.assertNotIn("private", json.dumps(failures))

    def test_scheduled_http_latency_includes_dispatch_delay(self):
        from passage_cold_wave import wave

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "wave.jsonl"
            rows = [
                dict(
                    ordinal=i,
                    warm=False,
                    status=200,
                    rank_and_scope_match=True,
                    seconds=0.1,
                    scheduled_offset_s=i / 10,
                    completed_from_wave_start_s=i / 10 + (3 if i == 1 else 0.1),
                )
                for i in range(8)
            ]

            def write():
                path.write_text("".join(json.dumps(r) + "\n" for r in reversed(rows)))

            write()
            _, times, metrics = wave(path)
            self.assertAlmostEqual(max(times), 3)
            self.assertEqual(metrics["slowest_service_s"], 0.1)
            # A late client dispatch counts toward latency, but it cannot
            # reproduce a slow database request on the predecessor.
            paths = [Path(tmp) / f"run-{i}.jsonl" for i in range(4)]
            for receipt in paths:
                receipt.write_bytes(path.read_bytes())
            self.assertFalse(
                compare(paths[:2], paths[2:], control_tail_s=2)[
                    "control_tail_reproduced"
                ]
            )
            rows[1]["scheduled_offset_s"] = 3.05
            write()
            with self.assertRaisesRegex(ValueError, "before scheduled arrival"):
                wave(path)
            del rows[1]["scheduled_offset_s"]
            write()
            with self.assertRaisesRegex(ValueError, "invalid HTTP arrival schedule"):
                wave(path)

    def test_checks_corresponding_correct_complete_waves(self):
        with TemporaryDirectory() as tmp:

            def write(name, t, correct=True, wave_lag=0, shift=0):
                path = Path(tmp) / name
                rows = [
                    {
                        "ordinal": i + shift,
                        "warm": False,
                        "status": 200,
                        "rank_and_scope_match": correct,
                        "seconds": t,
                        "completed_from_wave_start_s": t + wave_lag,
                    }
                    for i in range(8)
                ]
                path.write_text("".join(json.dumps(r) + "\n" for r in rows))
                return path

            control = [write("old-a", 4), write("old-b", 3)]
            candidate = [write("new-a", 1), write("new-b", 1.5)]
            self.assertTrue(
                compare(control, candidate)["candidate_below_control_range"]
            )
            self.assertTrue(compare(control, candidate)["cold_latency_passed"])
            write("new-b", 1.5, wave_lag=4)
            self.assertFalse(compare(control, candidate)["cold_latency_passed"])
            write("new-b", 1.5, correct=False)
            self.assertFalse(compare(control, candidate)["cold_latency_passed"])
            write("new-b", 1.5, shift=1)
            with self.assertRaisesRegex(ValueError, "different frozen queries"):
                compare(control, candidate)

    def test_warm_repeat_requires_same_queries_and_source_ranking(self):
        with TemporaryDirectory() as tmp:
            paths = [Path(tmp) / str(i) for i in range(4)]
            digest = "a" * 64
            oracle = {"0": digest}

            def receipt(path, seconds, warm_digest):
                row = {
                    "ordinal": 0,
                    "seconds": seconds,
                    "completed_from_wave_start_s": seconds,
                    "status": 200,
                    "rank_and_scope_match": True,
                    "ordered_digest": digest,
                }
                path.write_text(
                    json.dumps(dict(row, warm=False))
                    + "\n"
                    + json.dumps(dict(row, warm=True, ordered_digest=warm_digest))
                )

            for i, path in enumerate(paths):
                receipt(path, 2 if i < 2 else 1, digest)

            def score():
                return compare(paths[:2], paths[2:], oracle, 1, check_warm=True)

            with self.assertRaisesRegex(ValueError, "requires --oracle"):
                compare(paths[:2], paths[2:], width=1, check_warm=True)
            self.assertTrue(score()["warm_repeats_correct"])
            self.assertTrue(score()["candidate_warm_latency_passed"])
            cold, warm = map(json.loads, paths[-1].read_text().splitlines())
            warm.update(seconds=1.01, completed_from_wave_start_s=1.01)
            paths[-1].write_text(json.dumps(cold) + "\n" + json.dumps(warm))
            result = score()
            self.assertTrue(result["warm_repeats_correct"])
            self.assertTrue(result["cold_latency_passed"])
            self.assertFalse(result["candidate_warm_latency_passed"])
            receipt(paths[-1], 1, digest)

            def reproduced():
                return compare(paths[:2], paths[2:], oracle, 1, control_tail_s=2)[
                    "control_tail_reproduced"
                ]

            self.assertTrue(reproduced())
            receipt(paths[0], 1.9, digest)
            self.assertFalse(reproduced())
            receipt(paths[0], 2, digest)
            receipt(paths[-1], 1, "b" * 64)
            result = score()
            self.assertTrue(result["cold_latency_passed"])
            self.assertFalse(result["warm_repeats_correct"])
            paths[-1].write_text(paths[-1].read_text().splitlines()[0])
            with self.assertRaisesRegex(ValueError, "distinct warm ordinals"):
                score()

    def test_fast_failures_keep_http_query_and_ranking_distinct(self):
        from passage_cold_wave import wave

        with TemporaryDirectory() as tmp:
            p = Path(tmp) / "wave.jsonl"
            rows = [
                {
                    "ordinal": i,
                    "warm": False,
                    "status": 200,
                    "seconds": 0.01,
                    "completed_from_wave_start_s": 0.02,
                    "rank_and_scope_match": True,
                    "scope_match": True,
                }
                for i in range(8)
            ]
            oracle = {str(i): "a" * 64 for i in range(8)}
            for row in rows:
                row["ordered_digest"] = "a" * 64
            rows[7]["ordered_digest"] = "b" * 64
            p.write_text("".join(json.dumps(row) + "\n" for row in rows))
            _, _, result = wave(p, oracle)
            self.assertEqual(result["correct"], 7)
            self.assertEqual(result["failures"][0]["reason"], "source_oracle_mismatch")
            rows[0].update(http_status=503, query_status=None, failure="RequestFailed")
            rows[1].update(http_status=200, query_status=503, failure="RequestFailed")
            rows[2].update(rank_and_scope_match=False)
            rows[3].update(scope_match=False)
            rows[4].update(http_status=None, query_status=None, failure="TimeoutError")
            p.write_text("".join(json.dumps(row) + "\n" for row in rows))
            _, elapsed, result = wave(p)
            self.assertEqual(len(elapsed), 8)
            self.assertEqual(result["correct"], 3)
            self.assertEqual(
                [r["reason"] for r in result["failures"]],
                [
                    "http_error",
                    "query_error",
                    "ranking_mismatch",
                    "scope_mismatch",
                    "request_failure",
                ],
            )
