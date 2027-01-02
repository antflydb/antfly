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

import copy
import json
import unittest
from pathlib import Path
from unittest import mock

import passage_pressure as bench
from vdb_scale import POLICY_FLAGS


class TestPressure(unittest.TestCase):
    def test_navigation_and_planned_full_checkpoint(self):
        with self.assertRaisesRegex(ValueError, "require FLATTEN_STAGES"):
            bench.settings_for(["FLATTEN_SCAN_INPUTS"], False, False)
        flags, _ = bench.settings_for(
            ["FLATTEN_STAGES", "FLATTEN_SCAN_INPUTS"], False, False
        )
        self.assertEqual(
            sorted(
                "ANTFLY_EXPERIMENT_" + name for name in POLICY_FLAGS["flatten_inputs"]
            ),
            flags,
        )
        with self.assertRaisesRegex(ValueError, "require SST navigation"):
            bench.settings_for(["SST_COMPACT_PREFIXES"], False, False)
        flags, _ = bench.settings_for(
            ["FLATTEN_STAGES", "SST_NAVIGATION"], False, False
        )
        self.assertEqual(
            sorted(
                "ANTFLY_EXPERIMENT_" + name
                for name in (*POLICY_FLAGS["flatten_stages"], "SST_NAVIGATION")
            ),
            flags,
        )
        sample = {"flags": flags, "locality": {"indexed": {}}}
        nav = "passage_navigation " + json.dumps(
            dict(
                enabled=True,
                compact=False,
                loads=2,
                hits=3,
                bytes=99,
                evictions=0,
                ceiling=123,
            )
        )
        with self.assertRaises(ValueError):
            bench.navigation_activity([], flags)
        with self.assertRaises(ValueError):
            bench.navigation_activity([nav], [])
        sample["navigation"] = bench.navigation_activity([nav], flags)
        marker = "passage_publication bytes=77 kind="
        hints = [
            f" {stage}_plan_calls=2 {stage}_plan_bytes=4096"
            for stage in ("scan", "page", "directory")
        ]
        logs = [
            marker + "delta" + "".join(hints),
            marker + "compact_deltas" + "".join(hints),
            marker
            + "full"
            + "".join(hints).replace("page_plan_calls=2", "page_plan_calls=0"),
            marker
            + "full"
            + "".join(hints).replace(
                "directory_plan_bytes=4096", "directory_plan_bytes=0"
            ),
        ]
        sample["publications"] = bench.publication_activity(logs)
        self.assertEqual(
            ["no_planned_full_publication"], bench.treatment_evidence({}, sample)
        )
        logs.append(marker + "full" + "".join(hints))
        sample["publications"] = bench.publication_activity(logs)
        self.assertEqual(
            {
                "full": 3,
                "planned": 1,
                "page_planned": 2,
                "full_bytes": 231,
                "advice": dict(
                    page=dict(calls=4, bytes=12288),
                    directory=dict(calls=6, bytes=8192),
                    scan=dict(calls=6, bytes=12288),
                ),
                "delta": 1,
                "delta_bytes": 77,
                "compact_deltas": 1,
                "compact_deltas_bytes": 77,
            },
            sample["publications"],
        )
        self.assertEqual([], bench.treatment_evidence({}, sample))
        sample["navigation"]["loads"] = 0
        self.assertEqual(["no_sst_index_loads"], bench.treatment_evidence({}, sample))

    def setUp(self):
        self.setup = {
            "callers": 1,
            "schedule": "controlled",
            "route": "auto",
            "rows": 65536,
            "queries": 96,
            "rate": 300,
            "limit_mib": 1024,
            "guard_exact": False,
            "sha256": "a" * 64,
        }
        self.records = []

        def emit(event, **record):
            self.records.append(f"passage_{event} {json.dumps(record)}")

        def io(phase, q):
            emit(
                "io",
                phase=phase,
                quarter=q,
                refaults=800,
                major_faults=20,
                anon=500,
                file=100,
                device={"reads": 3000, "bytes": 16_000_000, "writes": 0, "written": 0},
            )

        times = {
            "first_us": 300000,
            "p50_us": 350000,
            "p95_us": 800000,
            "p99_us": 830000,
            "max_us": 850000,
        }
        emit(
            "config",
            callers=1,
            rows=65536,
            active_rows=5120,
            schedule="controlled",
            route="auto",
            dims=768,
            k=100,
            queries=96,
        )
        io("load", 0)
        emit(
            "load",
            ack_us=1800000,
            searchable_us=2000000,
            completed=4,
            skipped=0,
            latency=times,
        )
        for phase in bench.PHASES:
            if phase == "settled":
                emit("maintenance", elapsed_us=10)
                io("maintenance", 0)
            if phase == "reopened":
                emit("reopen", elapsed_us=10)
            for quarter in range(1, 5):
                io(phase, quarter)
            emit(
                "pass",
                waves=times,
                phase=phase,
                latency=times,
                ordered="b" * 64,
                work={"hbc_leaves_explored": 40, "hbc_approx_vectors_scored": 9000},
            )
        for cutoff in (20, 100):
            emit("truth", cutoff=cutoff, matches=80 * cutoff, total=96 * cutoff)
        self.control = bench.summary(self.records, self.setup)
        self.control.update(setup=self.setup, flags=[])

    def test_seeded_checkpoint_scope(self):
        with self.assertRaisesRegex(ValueError, "already includes"):
            bench.settings_for(["FLATTEN_PAGE_PLAN", "FLATTEN_STAGES"], False, False)
        flags, _ = bench.settings_for(["FLATTEN_PAGE_PLAN"], False, False)
        self.assertEqual(flags, ["ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN"])
        setup = dict(self.setup, seed_rows=61440, route="hbc")
        lines = [
            r.replace('"auto"', '"hbc"').replace(
                '"completed": 4', '"completed": 6, "serving_us": 3000000'
            )
            for r in self.records
        ]
        full = "passage_publication kind=full bytes=123" + "".join(
            f" {k}_plan_calls=1 {k}_plan_bytes=1024"
            for k in ("page", "scan", "directory")
        )
        seed = 'passage_seed {"rows":61440}'
        start = 'passage_rewrite_start {"rows":65536}'
        end = 'passage_rewrite {"elapsed_us":900000,"device":{"reads":60,"bytes":180000,"writes":0,"written":0}}'

        def result(*events):
            return bench.summary([lines[0], full, *events, *lines[1:], full], setup)

        # Neither a seed checkpoint nor a later close can establish coverage.
        no_plan = full.replace("scan_plan_calls=1", "scan_plan_calls=0")
        data = result(seed, no_plan, start, end)
        self.assertEqual(data["publications"]["planned"], 0)
        self.assertEqual(bench.treatment_evidence({}, data | dict(flags=flags)), [])
        no_page = full.replace("page_plan_calls=1", "page_plan_calls=0")
        self.assertEqual(
            bench.treatment_evidence(
                {}, result(seed, start, no_page, end) | dict(flags=flags)
            ),
            ["no_topology_advice"],
        )
        self.assertEqual(data["publications"]["full"], 1)
        self.assertEqual(data["rewrite"]["publications"]["full"], 0)
        data = result(seed, start, full, end)
        self.assertEqual(data["rewrite"]["publications"]["planned"], 1)
        self.assertEqual(data["publications"]["full_bytes"], 123)
        self.assertEqual(
            data["ingestion"],
            dict(
                inserted=4096,
                rows_per_searchable_second=2048,
                checkpoint_bytes_per_insert=123 / 4096,
            ),
        )
        self.assertEqual(data["rewrite"]["device"]["reads"], 60)
        for case in [
            (seed, start, end),
            (seed, start, full),
            (seed, seed, start, full, end),
            (seed, full, end, start),
            (seed.replace("61440", "65536"), start, full, end),
            (seed, start, full, end.replace("900000", "1000001")),
            (seed, start, full, end.replace('"reads":60', '"reads":-1')),
        ]:
            with self.subTest(case=case), self.assertRaises(ValueError):
                result(*case)
        with self.assertRaises(ValueError):
            bench.summary([seed, *self.records], self.setup)
        with self.assertRaisesRegex(ValueError, "checkpoint control"):
            bench.validate_control(dict(self.control, setup=setup), setup)

    def test_seeded_checkpoint_requires_isolated_schedule(self):
        for invalid in [dict(seed_rows=n) for n in (-128, 4096, 5119, 6001, 65536)] + [
            dict(schedule="live"),
            dict(route="auto"),
            dict(callers=8),
            dict(study="routing"),
        ]:
            options = dict(
                rows=65536,
                queries=96,
                rate=300,
                limit_mib=896,
                seed_rows=61440,
                route="hbc",
                callers=1,
                study=None,
                schedule="controlled",
            )
            with (
                self.subTest(invalid=invalid),
                self.assertRaisesRegex(ValueError, "batch-aligned"),
            ):
                bench.run(mock.Mock(**(options | invalid)))

    def test_pressure_applies_to_control_only(self):
        candidate = copy.deepcopy(self.control)
        candidate["flags"] = ["COMPACT_METADATA_READS"]
        for part in candidate["io"]:
            part["device"]["reads"] = part["refaults"] = 0
        result = bench.compare(self.control, candidate)
        self.assertTrue(result["ordered_equal"])
        self.assertEqual(result["indexed_reads_ratio"], 0)
        self.assertTrue(bench.pressure(candidate)["rejected_by"])

    def test_historical_undersized_controls(self):
        for counts, median, tail in [(1703, 6238, 286644), (1650, 5938, 295748)]:
            for q, part in enumerate(self.control["io"][1:5]):
                part["device"]["reads"] = counts // 4 + int(q < counts % 4)
            self.control["phases"]["indexed"].update(p50_us=median, p95_us=tail)
            reasons = bench.pressure(self.control)["rejected_by"]
            self.assertIn("first_query_outliers", reasons)
            self.assertIn("insufficient_device_reads", reasons)

    def test_pressure_must_persist(self):
        self.control["io"][1]["device"]["reads"] = 50000
        self.control["io"][3]["refaults"] = 0
        self.control["io"][4]["device"]["reads"] = 5
        self.assertEqual(
            bench.pressure(self.control)["rejected_by"],
            ["no_sustained_pressure_q3", "no_sustained_pressure_q4"],
        )
        with self.assertRaises(ValueError):
            bench.validate_control(self.control, self.setup)

    def test_exhaustive_scan_or_missing_arrivals_cannot_pass(self):
        for field, value in [("hbc_leaves_explored", 40), ("completed", 4)]:
            lines = [
                line.replace(
                    f'"{field}": {value}',
                    f'"{field}": 1' if field == "completed" else f'"{field}": 0',
                )
                for line in self.records
            ]
            with self.assertRaises(ValueError):
                bench.summary(lines, self.setup)

    def test_wrong_control(self):
        for key, value in [
            ("schedule", "live"),
            ("callers", 8),
            ("limit_mib", 2048),
            ("guard_exact", True),
            ("io_aware", True),
            ("profile_exact", True),
            ("route", "hbc"),
            ("rate", 6000),
            ("sha256", "d" * 64),
            ("rows", 204800),
        ]:
            with self.assertRaises(ValueError):
                bench.validate_control(self.control, {**self.setup, key: value})
        self.control["flags"] = ["LSM_MERGE_READS"]
        with self.assertRaises(ValueError):
            bench.validate_control(self.control, self.setup)

    def test_storage_comparison_keeps_load_and_search_separate(self):
        candidate = copy.deepcopy(self.control)
        candidate["io"][0]["device"]["reads"] = 90000
        candidate["ordered"] = "f" * 64
        comparison = bench.compare(self.control, candidate)
        self.assertFalse(comparison["ordered_equal"])
        self.assertTrue(comparison["truth_equal"])
        self.assertEqual(comparison["indexed_reads_ratio"], 1)
        self.assertEqual(bench.phase_totals(candidate, "indexed")["reads"], 12000)
        self.assertEqual(bench.phase_totals(candidate, "load")["reads"], 90000)

    def test_partial_evidence_and_reopen_drift_are_rejected(self):
        for prefix in ("passage_load", "passage_truth", "passage_io", "passage_pass"):
            with self.assertRaises(ValueError):
                bench.summary(
                    [line for line in self.records if not line.startswith(prefix)],
                    self.setup,
                )
        changed = self.records.copy()
        changed[-3] = changed[-3].replace("b" * 64, "c" * 64)
        with self.assertRaises(ValueError):
            bench.summary(changed, self.setup)

    def test_route_cannot_change_between_storage_arms(self):
        a, baseline = bench.settings_for([], False, True)
        b, storage = bench.settings_for(["EXACT_LOCALITY"], False, True)
        self.assertEqual([], a)
        self.assertEqual(["ANTFLY_EXPERIMENT_EXACT_LOCALITY"], b)
        self.assertEqual(baseline, {k: v for k, v in storage.items() if k not in b})
        self.assertEqual("0", baseline["ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS"])
        self.assertEqual("1", baseline["ANTFLY_EXPERIMENT_VECTOR_READ_PROFILE"])
        self.assertEqual("1", baseline["ANTFLY_EXPERIMENT_IO_AWARE_EXACT"])
        with self.assertRaises(ValueError):
            bench.settings_for([], True, True)

    def test_count_cache_hits_and_suppressed_advice_before_crediting_treatment(self):
        self.control["locality"]["indexed"] = {
            "windows": 4,
            "cache_hits": 0,
            "hints_avoided": 0,
            "backwards": 5,
        }
        data = copy.deepcopy(self.control)
        data["flags"], _ = bench.settings_for(
            ["EXACT_CACHE", "EXACT_LOCALITY", "COORDINATE_EXACT"], False, False
        )
        self.assertEqual(3, len(bench.treatment_evidence(self.control, data)))
        data["locality"]["indexed"].update(cache_hits=1, hints_avoided=1, backwards=0)
        self.assertEqual([], bench.treatment_evidence(self.control, data))

    def test_alignment_requires_fewer_pages_per_uncached_payload(self):
        data = copy.deepcopy(self.control)
        data["flags"], _ = bench.settings_for(["ALIGN_EXACT_ARENA"], False, False)
        self.control["locality"]["indexed"] = {
            "blocks": 100,
            "cache_hits": 0,
            "page_touches": 175,
        }
        local = data["locality"]["indexed"]
        local.update(blocks=100, cache_hits=20, page_touches=140)
        self.assertTrue(bench.treatment_evidence(self.control, data))
        local["page_touches"] = 120
        self.assertFalse(bench.treatment_evidence(self.control, data))
        with self.assertRaises(ValueError):
            bench.settings_for(["ALIGN_EXACT_ARENA", "EXACT_CACHE"], False, False)

    def test_float16_requires_both_projection_and_exact_completion(self):
        data = copy.deepcopy(self.control)
        data["flags"], env = bench.settings_for(["FLOAT16"], False, False)
        self.assertEqual("float16", env["ANTFLY_HBC_VECTOR_BLOCK_ENCODING"])
        work = data["work"]["indexed"]
        work.update(
            hbc_rerank_vector_projection_reads=8, hbc_rerank_vector_residual_reads=0
        )
        self.assertTrue(bench.treatment_evidence(self.control, data))
        work["hbc_rerank_vector_residual_reads"] = 2
        self.assertFalse(bench.treatment_evidence(self.control, data))
        with self.assertRaises(ValueError):
            bench.settings_for(["FLOAT16", "EXACT_CACHE"], False, False)

    def test_complete_waves_and_setup_identity(self):
        with self.assertRaises(ValueError):
            bench.summary(self.records, {**self.setup, "callers": 8})
        with self.assertRaises(ValueError):
            bench.run(mock.Mock(callers=8, rows=65536, queries=40))
        self.assertEqual(
            self.control["waves"]["indexed"], self.control["phases"]["indexed"]
        )

    def test_no_launch_without_verified_control(self):
        args = mock.Mock(
            study=None,
            seed_rows=0,
            rows=65536,
            queries=96,
            callers=1,
            rate=300,
            limit_mib=1024,
            enable=["RETAIN_POSTING_PAGES"],
            guard_exact=False,
            io_aware=False,
            control=None,
            binary=Path(__file__),
        )
        args.output.exists.return_value = False
        args.output.suffix = ".json"
        with (
            mock.patch.object(bench, "docker", return_value=""),
            mock.patch.object(bench.subprocess, "run") as launch,
        ):
            with self.assertRaises(ValueError):
                bench.run(args)
            launch.assert_not_called()

    def test_study_requires_executed_treatment_in_every_phase(self):
        def probes(mode, adaptive, scale, reordered, refined, tail_scale=1):
            return [
                "passage_probe "
                + json.dumps(
                    {
                        "phase": p,
                        "study": mode,
                        "counters": {
                            "adaptive": adaptive,
                            "four_bit_scale": scale,
                            "tail_scale": tail_scale,
                            "reordered": reordered,
                            "refined": refined,
                            "checked": 100,
                            "outside": 4,
                        },
                    }
                )
                for p in bench.PHASES
            ]

        adaptive = probes("adaptive", True, 1, 200, 1000)
        self.assertEqual(bench.study_evidence(adaptive, "adaptive")["name"], "adaptive")
        guarded = probes("guarded", True, 1, 200, 1000, 2.5)
        self.assertEqual(bench.study_evidence(guarded, "guarded")["name"], "guarded")
        for arm in (
            adaptive[:-1],
            probes("guarded", True, 1, 200, 1000),
            probes("adaptive", True, 1, 0, 1000),
            probes("tight50", False, 0.5, 0, 0),
            probes("tight75", False, 0.5, 0, 1000),
        ):
            with self.assertRaises(ValueError):
                bench.study_evidence(arm, json.loads(arm[0].split(" ", 1)[1])["study"])

    def test_route_sweep_requires_every_scorer_and_filter(self):
        events = {
            "route": [
                {
                    "eligible": n,
                    "requested": m,
                    "exact": m == "exact",
                    "reads": 1,
                    "bytes": 4096,
                    "reranked": 2,
                    "us": 11,
                }
                for m in ("auto", "hbc", "exact")
                for n in bench.POPULATIONS
                for _ in range(4)
            ],
            "overlap": [
                {"eligible": n, "requested": m, "total": 400, "matches": 321}
                for m in ("auto", "hbc")
                for n in bench.POPULATIONS
            ],
        }
        result = bench.route_evidence(events)
        self.assertEqual(len(result), 21)
        self.assertEqual(result[2]["exact"], 4)
        self.assertEqual(result[0]["reads"], 4)
        for field, value in (
            ("exact", False),
            ("eligible", 101),
            ("requested", "auto"),
        ):
            bad = copy.deepcopy(events)
            bad["route"][-1][field] = value
            with self.assertRaises(ValueError):
                bench.route_evidence(bad)

    def test_certificate_coverage_does_not_imply_a_stop(self):
        broad = {
            "refined": 128,
            "ordered": self.control["ordered"],
            "work": {
                "hbc_subgroup_leaves_scored": 0,
                "hbc_traversal_bound_resolutions": 0,
                "hbc_subgroup_vectors_skipped": 0,
            },
        }
        self.control["study"] = {"name": "baseline", "unfiltered": broad}
        candidate = copy.deepcopy(self.control)
        candidate["study"]["name"] = "certified"
        self.assertIn(
            "certificates_bypassed", bench.treatment_evidence(self.control, candidate)
        )
        other = candidate["study"]["unfiltered"]
        other["work"].update(
            hbc_subgroup_leaves_scored=8, hbc_traversal_bound_resolutions=64
        )
        self.assertEqual(bench.treatment_evidence(self.control, candidate), [])
        other["refined"] = 0
        self.assertIn(
            "missing_four_bit_refinement",
            bench.treatment_evidence(self.control, candidate),
        )
        other["refined"] = 64
        other["ordered"] = "changed"
        self.assertIn(
            "unfiltered_order_changed",
            bench.treatment_evidence(self.control, candidate),
        )
