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
import subprocess
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from passage_memory_cycles import (
    POSTING_CASES,
    POSTING_SWITCHES,
    SCRATCH_FIELDS,
    check_capacity,
    check_order,
    cycle_progress,
    effort_sweep,
    exact_matches,
    glibc_summary,
    history_summary,
    main,
    merge_environment,
    merge_scratch_coverage,
    ordinal_environment,
    paired_admission,
    posting_activity,
    posting_environment,
    pressure_counts,
    scratch_coverage,
    scratch_environment,
    scratch_summary,
    site_totals,
    summarize,
    transition_summary,
)


def receipt(purge=False):
    def point(phase, cycle, anon=100):
        return {
            "phase": phase,
            "cycle": cycle,
            "live": 0,
            "blocks": 0,
            "views": 0,
            "references": 0,
            "catalogs": 0,
            "catalog_refs": 0,
            "retired": 0,
            "anon": anon,
            "malloc_used": 52,
            "search_us": None,
            "self_rank": None,
        }

    samples = [point("baseline", 0)]
    for i in range(2):
        samples.extend(point(s, i) for s in ("ack", "indexed", "consolidated", "idle"))
        if purge:
            samples.append(point("purged", i, anon=[80, 110][i]))
        samples.append(point("resumed", i))
    return samples + [point("db_closed", 2), point("closed", 2)]


class MemoryCycles(unittest.TestCase):
    def test_merge_scratch_distinguishes_no_work_from_denied_admission(self):
        data = dict(scratch_admitted=[[2, 0, 1]], scratch_denied=[[0, 0, 1]])
        self.assertEqual(merge_scratch_coverage("collect", data), "disabled")
        self.assertEqual(merge_scratch_coverage("merge_scratch", data), "unexercised")
        data["scratch_denied"][0][1] = 1
        self.assertEqual(merge_scratch_coverage("merge_scratch", data), "denied")
        data["scratch_admitted"][0][1] = 1
        self.assertEqual(merge_scratch_coverage("merge_both", data), "admitted")
        with self.assertRaisesRegex(ValueError, "unexpected"):
            merge_scratch_coverage("merge_reads", data)
        with self.assertRaisesRegex(ValueError, "missing"):
            merge_scratch_coverage("merge_both", None)

    def test_posting_cases_clear_inherited_controls(self):
        prefix = "ANTFLY_EXPERIMENT_"
        base = {prefix + key: "1" for key in POSTING_SWITCHES}
        base["ANTFLY_BENCH_RETAIN_SST_PAGES"] = "1"
        base["ANTFLY_BENCH_PRIME_VECTOR_DIRECTORY"] = "1"
        base["ANTFLY_BENCH_WIDE_POSTINGS"] = "0"
        for name, active in POSTING_CASES.items():
            env = posting_environment(base, name)
            self.assertEqual(env[prefix + "LSM_MERGE_READS"], "1")
            self.assertEqual(env[prefix + "LSM_MERGE_SCRATCH"], "0")
            self.assertEqual(env[prefix + "COMPACT_METADATA_READS"], "1")
            self.assertNotIn("ANTFLY_BENCH_RETAIN_SST_PAGES", env)
            self.assertNotIn("ANTFLY_BENCH_PRIME_VECTOR_DIRECTORY", env)
            self.assertNotIn("ANTFLY_BENCH_WIDE_POSTINGS", env)
            self.assertEqual(
                {k for k in POSTING_SWITCHES if env[prefix + k] == "1"}, set(active)
            )
        self.assertEqual(posting_environment(base, "other"), base)
        self.assertEqual(base["ANTFLY_BENCH_RETAIN_SST_PAGES"], "1")

    def test_leveled_reserve_arms_hold_vector_options_fixed(self):
        shared = posting_environment({}, "keep_with_directory")
        leveled = posting_environment({}, "leveled_keep")
        both = posting_environment({}, "keep_with_reserve")
        ordinary_key = "ANTFLY_EXPERIMENT_RETAIN_TABLE_PAGES"
        leveled_key = "ANTFLY_EXPERIMENT_RETAIN_LEVELED_PAGES"
        self.assertEqual((shared[ordinary_key], shared[leveled_key]), ("1", "0"))
        self.assertEqual(leveled, shared | {ordinary_key: "0", leveled_key: "1"})
        self.assertEqual(both, shared | {leveled_key: "1"})

    def test_glibc_receipt_requires_one_matching_policy(self):
        marker = "memory_glibc_policy startup"
        row = dict(
            phase="idle", cycle=1, anon=123, malloc_used=210, malloc_reserved=340
        )
        report = glibc_summary(["running... " + marker], [row], "startup")
        self.assertEqual(report, {"policy": "startup", "samples": [row]})
        for lines in ([], [marker, marker], ["memory_glibc_policy off"]):
            with self.assertRaises(ValueError):
                glibc_summary(lines, [row], "startup")

    def test_glibc_crossover_uses_fresh_processes_and_preserves_other_settings(self):
        policies = ["off", "startup", "startup", "off"]
        args = [
            "cycles",
            "bench",
            "--cycles",
            "2",
            "--cases",
            "collect",
            "--cache-mib",
            "64",
            "--glibc-policy",
        ]
        key = "ANTFLY_BENCH_MEMORY_GLIBC_POLICY"
        samples = [dict(s, malloc_reserved=60) for s in receipt()]
        output = "\n".join("memory_cycle " + json.dumps(s) for s in samples)

        def run(cmd, *, env, **kwargs):
            lines = f"memory_glibc_policy {env[key]}\n{output}"
            return subprocess.CompletedProcess(cmd, 0, stdout=lines)

        with (
            patch.dict("os.environ", {key: "unrelated"}),
            patch("sys.argv", args + policies),
            patch(
                "shutil.disk_usage",
                return_value=SimpleNamespace(total=1 << 36, free=1 << 35),
            ),
            patch("builtins.print"),
            patch("subprocess.run", side_effect=run) as invoked,
        ):
            main()
        envs = [call.kwargs["env"].copy() for call in invoked.call_args_list]
        self.assertEqual([env.pop(key) for env in envs], policies)
        self.assertEqual(envs[0]["ANTFLY_BENCH_MEMORY_CACHE_MIB"], "64")
        self.assertTrue(all(env == envs[0] for env in envs))

    def test_coverage_probe_arms_only_change_marker_reads(self):
        switch = "ANTFLY_EXPERIMENT_COVERAGE_BATCH_READS"
        for name in (
            "keep_with_directory",
            "keep_with_reserve",
            "leveled_keep",
            "keep_vector_pair",
        ):
            baseline = posting_environment({switch: "1"}, name)
            self.assertEqual(baseline[switch], "0")
            self.assertEqual(
                posting_environment({}, name + "_batched"), baseline | {switch: "1"}
            )
            reserve = "ANTFLY_EXPERIMENT_RESERVE_VECTOR_DIRECTORY"
            self.assertEqual(posting_environment({reserve: "1"}, name)[reserve], "0")
            self.assertEqual(
                posting_environment({}, name + "_reserved_directory"),
                baseline | {switch: "1", reserve: "1"},
            )

    def test_posting_activity_counts_reads_separately_from_clean_page_advice(self):
        self.assertFalse(any(posting_activity([]).values()))
        result = posting_activity(
            [
                "passage_selected_read bytes=41",
                "passage_output_admission kind=tables bytes=4096",
                "passage_output_admission kind=leveled_tables bytes=8192",
                "passage_table_output level=0 bytes=7011 advised=4096",
                "passage_table_output level=1 bytes=7259 advised=8192",
                "passage_table_output level=2 bytes=22577 advised=0",
                "passage_output_admission kind=postings bytes=8192",
                "passage_output_admission kind=vector_directory bytes=12288",
                "passage_ordered_reads calls=3 bytes=159 span=262144",
                "passage_selected_read bytes=7",
            ]
        )
        self.assertEqual(
            result,
            {
                "selected_reads": 2,
                "selected_bytes": 48,
                "ordered_reads": 3,
                "ordered_bytes": 159,
                "tables_bytes": 4096,
                "leveled_tables_bytes": 8192,
                "l0_output_bytes": 7011,
                "l0_advised_bytes": 4096,
                "leveled_output_bytes": 29836,
                "leveled_advised_bytes": 8192,
                "postings_bytes": 8192,
                "vector_directory_bytes": 12288,
            },
        )

    def test_merge_flags_are_independent_in_all_cases(self):
        reads = "ANTFLY_EXPERIMENT_LSM_MERGE_READS"
        scratch = "ANTFLY_EXPERIMENT_LSM_MERGE_SCRATCH"
        pacing = "ANTFLY_EXPERIMENT_LSM_MERGE_PACING"
        inherited = {reads: "1", scratch: "1", pacing: "1", "other": "keep"}
        for name, x, y in (
            ("collect", "0", "0"),
            ("merge_reads", "1", "0"),
            ("merge_paced", "1", "0"),
            ("merge_scratch", "0", "1"),
            ("merge_both", "1", "1"),
        ):
            self.assertEqual(
                merge_environment(inherited, name),
                {
                    reads: x,
                    scratch: y,
                    pacing: str(int(name == "merge_paced")),
                    "other": "keep",
                },
            )
        self.assertEqual(inherited[scratch], "1")

    def test_order_check_skips_non_dense_cases_and_compares_all_dense_cases(self):
        def response(order, held_out=None):
            samples = receipt()
            for sample in samples:
                if sample["phase"] in ("indexed", "resumed"):
                    sample["ordered_rows"] = order
                    sample["search_route"] = "hbc"
            output = "\n".join("memory_cycle " + json.dumps(s) for s in samples)
            if held_out is not None:
                for i in range(2):
                    output += "\nmemory_progress " + json.dumps(
                        {"cycle": i, "seed": i, "ack_us": 1, "searchable_us": 2}
                    )
                output += "\nmemory_effort " + json.dumps(
                    {
                        "query": 0,
                        "levels": [30, 35, 40, 45, 50],
                        "matches": [10] * 5,
                        "ordered": [list(held_out)] * 5,
                        "us": [1] * 5,
                    }
                )
            return subprocess.CompletedProcess([], 0, stdout=output)

        args = ["cycles", "bench", "--check-order", "--cycles", "2", "--cases"]
        with (
            patch("sys.argv", args + ["primary", "dense", "text", "both"]),
            patch(
                "shutil.disk_usage",
                return_value=SimpleNamespace(total=1 << 36, free=1 << 35),
            ),
            patch("builtins.print"),
            patch("subprocess.run") as run,
        ):
            run.side_effect = [
                response(None),
                response([0, 2]),
                response(None),
                response([2, 0]),
            ]
            with self.assertRaisesRegex(ValueError, "between cases"):
                main()
            self.assertEqual(run.call_count, 4)
            run.side_effect = [
                response([0, 2], range(10)),
                response([0, 2], range(9, -1, -1)),
            ]
            with (
                patch(
                    "sys.argv",
                    args + ["both", "sync", "--filtered", "--effort-queries", "1"],
                ),
                self.assertRaisesRegex(ValueError, "held-out query order"),
            ):
                main()

    def test_filtered_order_rejects_a_route_change_even_when_ids_match(self):
        samples = receipt()
        for sample in samples:
            if sample["phase"] in ("indexed", "resumed"):
                sample.update(ordered_rows=[0, 2], search_route="hbc")
        samples[-3]["search_route"] = "exact_native_filter"
        output = "\n".join("memory_cycle " + json.dumps(s) for s in samples)
        args = ["cycles", "bench", "--filtered", "--cycles", "2", "--cases", "both"]
        with (
            patch("sys.argv", args),
            patch(
                "shutil.disk_usage",
                return_value=SimpleNamespace(total=1 << 36, free=1 << 35),
            ),
            patch("builtins.print"),
            patch("subprocess.run") as run,
        ):
            run.return_value = subprocess.CompletedProcess([], 0, stdout=output)
            main()
            self.assertNotIn(
                "ANTFLY_BENCH_MEMORY_CHECK_ORDER", run.call_args.kwargs["env"]
            )
            with (
                patch("sys.argv", args + ["--check-order"]),
                self.assertRaisesRegex(ValueError, "HBC"),
            ):
                main()
            self.assertEqual(
                run.call_args.kwargs["env"]["ANTFLY_BENCH_MEMORY_CHECK_ORDER"], "1"
            )

    def test_insert_only_seed_and_progress(self):
        sample = {"cycle": 0, "seed": 1, "ack_us": 10, "searchable_us": 15}
        line = "memory_progress " + json.dumps(sample)
        self.assertEqual(cycle_progress([line], 1, 1), [sample])
        for bad in ([], [line, line], [line.replace("15", "9")]):
            with self.assertRaises(ValueError):
                cycle_progress(bad, 1, 1)
        with self.assertRaises(ValueError):
            cycle_progress([line], 1, 0)

    def test_merge_read_cases_override_the_parent_switch(self):
        key = "ANTFLY_EXPERIMENT_LSM_MERGE_READS"
        args = ["cycles", "bench", "--cycles", "2", "--cases", "collect", "merge_reads"]
        output = "\n".join("memory_cycle " + json.dumps(s) for s in receipt())
        with (
            patch.dict("os.environ", {key: "1"}),
            patch("sys.argv", args),
            patch(
                "shutil.disk_usage",
                return_value=SimpleNamespace(total=1 << 36, free=1 << 35),
            ),
            patch("builtins.print"),
            patch(
                "subprocess.run",
                return_value=subprocess.CompletedProcess([], 0, stdout=output),
            ) as run,
        ):
            main()
        envs = [call.kwargs["env"] for call in run.call_args_list]
        self.assertEqual([env[key] for env in envs], ["0", "1"])
        self.assertEqual(
            {k: v for k, v in envs[0].items() if k != key},
            {k: v for k, v in envs[1].items() if k != key},
        )

    def test_transition_uses_same_queries_and_measures_after_idle_reads(self):
        def row(phase, order="a"):
            return "memory_transition " + json.dumps(
                {
                    "phase": phase,
                    "queries": 32,
                    "ordered": order * 64,
                    "anon_before": 70,
                    "anon_after": 90,
                    "p50_us": 10,
                    "p95_us": 15,
                    "p99_us": 18,
                }
            )

        lines = [
            row(name)
            for name in ("indexed", "idle", "intervention", "reopened", "warm")
        ]
        self.assertEqual(transition_summary(lines, 32, False)["anon_release_bytes"], 20)
        event = 'memory_purge {"libc_supported":true,"libc_released":false}'
        measured = transition_summary(lines[:2] + [event] + lines[2:], 32, True)
        self.assertFalse(measured["intervention"]["libc_released"])
        for bad in (lines[:-1], lines + [event], lines[:4] + [row("warm", "b")]):
            with self.assertRaises(ValueError):
                transition_summary(bad, 32, False)
        with self.assertRaises(ValueError):
            transition_summary(lines, 32, True)
        with self.assertRaises(ValueError):
            transition_summary(lines + [event], 32, True)

    def test_mapping_comparison_drops_inherited_treatment_switches(self):
        prefix = "ANTFLY_EXPERIMENT_ORDINAL_"
        base = {
            prefix + "MIB": "128",
            prefix + "PARTIAL": "1",
            "ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS": "0",
            "OTHER": "1",
        }
        switches = (
            "EXPAND",
            "FIRST_FILL",
            "INTERLEAVED",
            "WINDOW_PREFIX",
            "SCOPE",
            "COMPACTION",
        )
        base[prefix + "COMPACTION"] = "1"
        cases = ("control", "expand", "fill", "cursor", "prefix")
        for enabled, case in enumerate(cases):
            with self.subTest(case=case):
                self.assertEqual(
                    ordinal_environment(base, "ordinal_" + case),
                    {
                        "OTHER": "1",
                        "ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS": "1",
                        "ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_RANGES": "1",
                        **{
                            prefix + key: "1" if i < enabled else "0"
                            for i, key in enumerate(switches)
                        },
                    },
                )
        self.assertIs(ordinal_environment(base, "collect"), base)
        control = ordinal_environment(base, "ordinal_fill")
        scoped = ordinal_environment(base, "ordinal_scoped")
        merged = ordinal_environment(base, "ordinal_preserved")
        self.assertEqual(scoped, control | {prefix + "SCOPE": "1"})
        self.assertEqual(merged, scoped | {prefix + "COMPACTION": "1"})

    def test_filtered_transition_requires_complete_counter_and_reference_evidence(self):
        phases = ("indexed", "idle", "intervention", "reopened", "warm")
        passes = [
            "memory_transition "
            + json.dumps(
                dict(
                    phase=p,
                    queries=6,
                    ordered="a" * 64,
                    p50_us=1,
                    p95_us=2,
                    p99_us=3,
                    anon_before=None,
                    anon_after=None,
                )
            )
            for p in phases
        ]
        work = dict(
            positions=3072,
            hits=2800,
            windows=3072,
            ranges=272,
            resolution_ns=99,
            hbc_ns=100,
        )

        def records(primary=None, **overrides):
            return [
                "memory_filtered "
                + json.dumps(dict(phase=p, work=work | overrides, primary=primary))
                for p in phases
            ]

        for bad in (
            [],
            records()[:-1],
            records()[::-1],
            records(hits=2801),
            records(ranges=-1),
            records(windows=True),
            records(positions=3073),
        ):
            with self.assertRaisesRegex(ValueError, "interleaved"):
                transition_summary(passes + bad, 6, False, interleaved_rows=5120)
        with self.assertRaisesRegex(ValueError, "reference"):
            transition_summary(passes + records(), 6, False, interleaved_rows=5120)
        with self.assertRaisesRegex(ValueError, "unexpected"):
            transition_summary(passes + records(), 6, False)
        intervals = [
            "memory_interval "
            + json.dumps(
                dict(
                    phase=p,
                    start_unix_ns=100 + 2 * i,
                    end_unix_ns=101 + 2 * i,
                    duration_ns=1,
                    process_read_bytes=0,
                    process_written_bytes=0,
                    device=None,
                )
            )
            for i, p in enumerate(("indexed", "consolidation", "quiet", *phases[1:]))
        ]
        lines = (
            passes
            + records()
            + intervals
            + ['memory_transition_truth {"queries":6,"matches":45,"total":60}']
        )
        report = transition_summary(lines, 6, False, interleaved_rows=5120)
        self.assertEqual(report["passes"][-1]["ordinal_work"], work)
        primary = dict(loads=7, bytes=4000, decodes=2, hits=31, misses=4)
        for sample in (primary, primary | {"loads": -1}, primary | {"hits": False}):
            run = passes + records(primary=sample) + intervals + lines[-1:]
            if sample is primary:
                report = transition_summary(run, 6, False, interleaved_rows=5120)
                self.assertEqual(report["passes"][-1]["primary"], sample)
            else:
                with self.assertRaisesRegex(ValueError, "primary read"):
                    transition_summary(run, 6, False, interleaved_rows=5120)
        events = [
            "passage_table_output level=0 bytes=5000 advised=0",
            "passage_table_output level=1 bytes=7000 advised=4096",
            "passage_table_output level=2 bytes=1000 advised=4096",
            'memory_progress {"cycle":0}',
            "passage_table_output level=1 bytes=6000 advised=8192",
        ]
        summary = transition_summary(events + lines, 6, False, interleaved_rows=5120)[
            "table_output"
        ]
        self.assertEqual(summary["before_progress"]["l0"]["files"], 1)
        self.assertEqual(
            summary["before_progress"]["leveled"],
            {"files": 2, "bytes": 8000, "advised": 8192},
        )
        self.assertEqual(summary["after_progress"]["leveled"]["bytes"], 6000)
        for invalid in [events[:1], events * 2, ["passage_table_output level=?"]]:
            with self.assertRaises(ValueError):
                transition_summary(invalid + lines, 6, False, interleaved_rows=5120)

    def test_effort_sweep_requires_complete_pairs(self):
        def sample(q, hits=9, ids=range(10)):
            return "memory_effort " + json.dumps(
                {
                    "query": q,
                    "levels": [30, 35, 40, 45, 50],
                    "matches": [hits, 7, 8, 9, 10],
                    "ordered": [list(ids)] * 5,
                    "us": [q, 2, 3, 4, 5],
                }
            )

        rows = [sample(q) for q in range(20)]
        report = effort_sweep(rows, 20)
        self.assertEqual(report[0]["recall_at_10"], 0.9)
        self.assertEqual(report[0]["p95_us"], 18)
        self.assertEqual(report[-1]["effort"], 0.5)
        self.assertEqual(report[-1]["recall_at_10"], 1)
        different = effort_sweep([sample(0, ids=range(9, -1, -1)), *rows[1:]], 20)
        self.assertNotEqual(report[0]["ordered_sha256"], different[0]["ordered_sha256"])
        for bad in [
            rows[:-1],
            rows[::-1],
            rows[1:] + rows[:1],
            [sample(0, 11)] + rows[1:],
            [sample(0, ids=[0] * 10)] + rows[1:],
        ]:
            with self.assertRaises(ValueError):
                effort_sweep(bad, 20)

    def test_repeated_reads_require_the_same_fixed_index_and_order(self):
        samples = receipt()
        samples[-3]["ordered_rows"] = [2, 1]
        for phase in ("fixed_start", "fixed_dense", "fixed_paired"):
            samples.insert(
                -2,
                dict(
                    samples[-3],
                    phase=phase,
                    resident=12,
                    charged=4,
                    cache=1,
                    ordinal_forward=1,
                    ordinal_reverse=2,
                    idle_workspace=3,
                    hot_posting=0,
                    ordinal_bypasses=4,
                    malloc_reserved=None,
                    serving_wal_chunks=0,
                    serving_wal_nodes=0,
                    serving_wal_replay=0,
                    serving_wal_pool=0,
                    serving_wal_pooled_nodes=0,
                    serving_wal_retained=0,
                ),
            )
        fixed = summarize(samples, 2, False, 408)["fixed_reads"]
        self.assertEqual(fixed["ordinal_forward"], [1, 1, 1])
        with self.assertRaisesRegex(ValueError, "incomplete"):
            summarize(samples[:-4] + samples[-3:], 2, False, 408)
        samples[-3]["ordered_rows"] = [1, 2]
        with self.assertRaisesRegex(ValueError, "result order"):
            summarize(samples, 2, False, 408)

        samples[-3]["ordered_rows"] = [2, 1]
        samples.insert(-3, dict(samples[-3], phase="fixed_lexical", ordered_rows=None))
        isolated = summarize(samples, 2, False, 408, True)["fixed_reads"]
        self.assertEqual(isolated["phases"][2], "fixed_lexical")
        self.assertEqual(isolated["live"], [0, 0, 0, 0])
        with self.assertRaisesRegex(ValueError, "incomplete"):
            summarize(samples, 2, False, 408)
        samples[-4]["ordered_rows"] = [2, 1]
        with self.assertRaisesRegex(ValueError, "result order"):
            summarize(samples, 2, False, 408, True)

    def test_rejects_negative_or_retained_map_bytes(self):
        for field in (
            "ordinal_forward",
            "ordinal_reverse",
            "idle_workspace",
            "hot_posting",
        ):
            for amount in (-1, 3):
                samples = receipt()
                samples[-1][field] = amount
                with self.assertRaisesRegex(ValueError, field):
                    summarize(samples, 2, False)

    def test_keeps_signed_changes_and_all_idle_samples(self):
        report = summarize(receipt(True), 2, True)
        self.assertEqual(report["median_anon_release_bytes"], 5)
        self.assertEqual(report["idle"]["anon"], [100, 100])

    def test_rejects_missing_or_reordered_sample(self):
        samples = receipt()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            summarize(samples[:-1], 2, False)
        samples[3], samples[4] = samples[4], samples[3]
        with self.assertRaisesRegex(ValueError, "out-of-order"):
            summarize(samples, 2, False)

    def test_rejects_retained_allocation_or_reader(self):
        for field in (
            "live",
            "blocks",
            "views",
            "references",
            "catalog_refs",
            "catalogs",
            "retired",
        ):
            with self.subTest(field=field):
                samples = receipt()
                samples[-1][field] = 1
                with self.assertRaisesRegex(ValueError, field):
                    summarize(samples, 2, False)

    def test_census_needs_one_record_per_site_at_each_boundary(self):
        lines = [
            f'memory_site {{"cycle":{c},"return_address":24,"bytes":16,"count":2}}'
            for c in (0, 1, 3)
        ]
        self.assertEqual(site_totals(lines, 4)[1]["0x18"]["bytes"], 16)
        self.assertEqual(site_totals(lines[:1], 1)[0]["0x18"]["bytes"], 16)
        with self.assertRaisesRegex(ValueError, "missing"):
            site_totals(lines[:2], 4)
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            site_totals(lines + lines[:1], 4)

    def test_serving_checkpoint_advances_exclude_initial_base(self):
        samples = receipt()
        first, last = [s for s in samples if s["phase"] == "idle"]
        first["ann_checkpoint_through"] = 16
        for bad in (None, 15, 19.0, "20"):
            last["ann_checkpoint_through"] = bad
            with self.assertRaisesRegex(ValueError, "serving checkpoint"):
                summarize(samples, 2, False)
        for cut, expected in ((16, 0), (288, 1)):
            last["ann_checkpoint_through"] = cut
            result = summarize(samples, 2, False)
            self.assertEqual(result["serving_checkpoint_advances"], expected)

            points = result["idle_after_checkpoint"]
            self.assertEqual(len(points), expected)
            if expected:
                self.assertEqual(points[0]["cycle"], last["cycle"])
                self.assertEqual(points[0]["through"], cut)
                self.assertIsNone(points[0]["backing_bytes"])

    def test_checkpoint_memory_preserves_remaining_debt(self):
        samples = receipt()
        first, last = [s for s in samples if s["phase"] == "idle"]
        first.update(ann_checkpoint_through=4, ann_wal_bytes=800, anon=123)
        last.update(
            ann_checkpoint_through=16,
            ann_wal_bytes=40,
            anon=101,
            live=70,
            backing_bytes=61,
        )
        self.assertEqual(
            summarize(samples, 2, False)["idle_after_checkpoint"],
            [
                {
                    "cycle": 1,
                    "through": 16,
                    "anon": 101,
                    "live": 70,
                    "backing_bytes": 61,
                    "retired": 0,
                    "wal_bytes": 40,
                }
            ],
        )

    def test_live_slots_are_already_in_pool_bytes(self):
        samples = receipt()
        sample = samples[3]
        sample.update(
            serving_wal_nodes=20,
            serving_wal_chunks=30,
            serving_wal_replay=0,
            serving_wal_pool=100,
            serving_wal_pooled_nodes=80,
            serving_wal_retained=150,
        )
        summarize(samples, 2, False)
        sample["serving_wal_retained"] += 80
        with self.assertRaisesRegex(ValueError, "WAL ownership"):
            summarize(samples, 2, False)
        sample["serving_wal_retained"] -= 80
        samples[-1].update(
            {k: v for k, v in sample.items() if k.startswith("serving_")}
        )
        with self.assertRaisesRegex(ValueError, "WAL ownership"):
            summarize(samples, 2, False)

    def test_small_page_disposition_is_disjoint(self):
        samples = receipt()
        samples[-1].update(
            small_seen_bytes=8192, small_resident_bytes=4096, small_unmapped_bytes=4096
        )
        summarize(samples, 2, False)
        samples[-1]["small_resident_bytes"] += 4096
        with self.assertRaisesRegex(ValueError, "page coverage"):
            summarize(samples, 2, False)

    def test_resident_pages_exclude_tracked_live_spans(self):
        samples = receipt()
        for sample in (samples[3], samples[-1]):
            sample.update(
                small_seen_bytes=8192,
                small_resident_bytes=8192,
                small_unmapped_bytes=0,
                small_resident_without_live_bytes=4096,
            )
        with self.assertRaisesRegex(ValueError, "live allocation page coverage"):
            summarize(samples, 2, False)
        samples[-1]["small_resident_without_live_bytes"] = 8192
        summarize(samples, 2, False)
        samples[3]["small_resident_without_live_bytes"] = 12288
        with self.assertRaisesRegex(ValueError, "live allocation page coverage"):
            summarize(samples, 2, False)

    def test_capacity_guard_uses_absolute_and_proportional_reserves(self):
        for capacity, threshold in ((2, 1), (100, 5), (1000, 16)):
            with self.assertRaisesRegex(ValueError, "reserve"):
                check_capacity(capacity << 30, threshold << 30)
            check_capacity(capacity << 30, (threshold << 30) + 1)

    def test_page_history_is_aggregate_and_bounded(self):
        row = {
            "sampled_pages": 4,
            "missed_tags": 2,
            "bounds": [64 << n for n in range(10)],
            "origins": [
                "other",
                "ingestion",
                "dense_replay",
                "text_replay",
                "checkpoint",
                "query",
                "lsm_read",
                "source",
            ],
            "resident_pages": [[0] * 10 for _ in range(8)],
        }
        row["resident_pages"][1][0] = 3
        values = history_summary(
            ["memory_history_site ignored", "memory_history " + json.dumps(row)]
        )
        self.assertEqual(3, values["resident_by_last_small_request"]["ingestion"][0])
        for x in (True, -1, 5):
            row["resident_pages"][1][0] = x
            with self.assertRaises(ValueError):
                history_summary(["memory_history " + json.dumps(row)])

    def test_paired_admission_requires_real_misses_on_the_same_tree(self):
        def pair(i, count):
            return f'memory_paired {{"cycle":{i},"queries":8,"matches":60,"reclaimed":4096,"bypassed":{count}}}'

        result = paired_admission([pair(0, 1), pair(1, 3)], 2)
        self.assertEqual(16, result["queries"])
        self.assertEqual(4, result["bypassed"])
        self.assertEqual(0.75, result["recall_at_10"])
        for bad in ([pair(0, 1)], [pair(0, 0), pair(1, 0)], [pair(1, 1), pair(0, 1)]):
            with self.assertRaises(ValueError):
                paired_admission(bad, 2)

    def test_geometry_requires_a_complete_exhaustive_reference(self):
        truth = ["memory_truth [0,1,2,3,4,5,6,7,8,9]"]
        self.assertEqual(exact_matches(truth, [[1, 0, 13, None]], 14), [2])
        with self.assertRaisesRegex(ValueError, "missing"):
            exact_matches(truth, [[0], [1]], 14)
        with self.assertRaisesRegex(ValueError, "invalid"):
            exact_matches(["memory_truth [0,1,1,3,4,5,6,7,8,9]"], [[0]], 14)

    def test_pressure_arms_isolate_admission_and_geometry(self):
        inherited = {
            "ANTFLY_EXPERIMENT_IO_PRESSURE": "1",
            "ANTFLY_EXPERIMENT_FLEX_REPLAY": "1",
        }
        self.assertEqual(scratch_environment(inherited, "control"), {})
        pressured = scratch_environment(inherited, "pressured")
        self.assertEqual(
            pressured,
            {
                "ANTFLY_EXPERIMENT_PHASE_SCRATCH": "1",
                "ANTFLY_BENCH_MEMORY_PRESSURED": "1",
            },
        )
        admission = scratch_environment({}, "admission")
        windows = scratch_environment({}, "windows")
        self.assertEqual(
            set(admission) - pressured.keys(), {"ANTFLY_EXPERIMENT_TRANSIENT_ADMISSION"}
        )
        self.assertEqual(
            set(windows) - pressured.keys(), {"ANTFLY_EXPERIMENT_FLEX_REPLAY"}
        )
        self.assertEqual(
            admission | windows, scratch_environment(inherited, "combined")
        )
        row = {
            "phase": "idle",
            "smaller_windows": 2,
            "transient_scan": 12,
            "transient_first": 3,
            "admitted_second": 1,
        }
        self.assertEqual(
            2, pressure_counts([row, {"phase": "closed"}])["smaller_windows"]
        )
        with self.assertRaises(ValueError):
            pressure_counts([{"phase": "idle"}])

    def test_scratch_controls_isolate_switches_and_report_inactive_treatments(self):
        env = {
            "ANTFLY_EXPERIMENT_PHASE_SCRATCH": "1",
            "ANTFLY_EXPERIMENT_CONSTRUCTION_SCRATCH": "0",
            "PATH": "unchanged",
        }
        self.assertEqual(scratch_environment(env, None), env)
        self.assertEqual(scratch_environment(env, "control"), {"PATH": "unchanged"})
        self.assertEqual(
            scratch_environment(env, "query"),
            {"PATH": "unchanged", "ANTFLY_EXPERIMENT_QUERY_SCRATCH": "1"},
        )
        sample = {"scratch_admitted": [[0, 1, 203]]}
        self.assertEqual(
            scratch_coverage("phase", sample),
            {
                "construction": "unexercised",
                "checkpoint": "admitted",
                "query": "admitted",
            },
        )
        with self.assertRaisesRegex(ValueError, "unexpected"):
            scratch_coverage("control", sample)
        with self.assertRaisesRegex(ValueError, "missing"):
            scratch_coverage("phase", None)

    def test_scratch_requires_consistent_domain_counts_through_close(self):
        self.assertIsNone(scratch_summary([]))
        entry = dict(
            phase="idle",
            superseded=0,
            requested_by_budget=92,
            **{k: [1, 2, 3] for k in SCRATCH_FIELDS},
        )
        last = entry | {"phase": "db_closed", "scratch_current": [0, 0, 0]}
        self.assertEqual(
            scratch_summary([entry, last])["scratch_admitted"][-1], [1, 2, 3]
        )
        for overrides in (
            {"scratch_current": [1, 0, 0]},
            {"scratch_admitted": [0, 1, 2]},
            {"scratch_peak": [1, 2]},
            {"scratch_denied": [-1, 2, 3]},
        ):
            with self.assertRaises(ValueError):
                scratch_summary([entry, last | overrides])

    def test_order_checks_all_hits_and_all_cases(self):
        samples = receipt()
        for sample in samples:
            if sample["phase"] in ("indexed", "resumed"):
                sample["ordered_rows"] = [0, 4, 3, None]
        first = check_order(samples, None)
        for stage, message in (
            ("indexed", "after reclamation"),
            ("resumed", "between cases"),
        ):
            next(s for s in samples if s["phase"] == stage)["ordered_rows"] = [
                0,
                3,
                4,
                None,
            ]
            with self.assertRaisesRegex(ValueError, message):
                check_order(samples, first)
        with self.assertRaisesRegex(ValueError, "missing ordered"):
            check_order(receipt(), None)

    def test_requires_measured_purge(self):
        samples = receipt(True)
        samples[5]["malloc_used"] = None
        with self.assertRaisesRegex(ValueError, "mallinfo2"):
            summarize(samples, 2, True)
