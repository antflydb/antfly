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

from copy import deepcopy
from pathlib import Path
import hashlib
import json
import unittest
from unittest.mock import patch

from benchmark_http_corpus import (
    HTTP_HARNESS,
    LEGACY_HTTP_SHA256,
    TIMING_SCHEMA,
    active_seconds,
    compare_receipts,
    paired_summary,
    run_request,
    measured_waves,
    summarize,
    summarize_cohort,
    table_digest,
    validate_intervals,
    validate_recorded_samples,
)


TRANSCRIPT = "same-text"
TRANSCRIPT_HASH = hashlib.sha256(TRANSCRIPT.encode()).hexdigest()


def sample(name, seconds=1):
    return {
        "case": name,
        "seconds": seconds,
        "quality_passed": True,
        "usage": {"prompt_tokens": 32, "completion_tokens": 6},
        "visible_tokens": 6,
        "visible_ids_sha256": "same",
        "transcript_sha256": TRANSCRIPT_HASH,
        "finish": "stop",
        "cer": 0,
        "missing": [],
        "table_matches": True,
        "output_budget_reached": False,
    }


def cohort(*rows, wall=2):
    return {
        "warmup": [sample("invoice")],
        "measured": list(rows),
        **summarize_cohort(rows, wall, dict.fromkeys(row["case"] for row in rows)),
    }


class HttpCorpusTest(unittest.TestCase):
    def test_conditional_rate_counts_overlap_once_and_catches_slow_document(self):
        self.assertEqual(
            active_seconds(
                [
                    {"start_seconds": a, "end_seconds": b}
                    for a, b in [(1, 3), (6, 8), (0, 2)]
                ]
            ),
            5,
        )

        def serial(durations, other):
            rows, now = [], 0
            for duration in durations:
                for name, seconds in [("invoice", duration), ("letter", other)]:
                    row = sample(name, seconds)
                    row.update(
                        sample_index=len(rows),
                        start_seconds=now,
                        end_seconds=now + seconds,
                    )
                    rows.append(row)
                    now += seconds
            return cohort(*rows, wall=now)

        native = serial([1] * 19 + [30], 1)
        reference = serial([2] * 20, 10)
        result = paired_summary(native, reference, True, require_native_win=True)
        self.assertEqual(
            [metric["metric"] for metric in result["native_win"]["missed"]],
            ["by_case.invoice.qualified_pages_per_active_second"],
        )
        self.assertGreater(result["native_pages_per_second_over_vllm"], 1)

    def test_validate_sample_index_and_physical_concurrency(self):
        row = dict(sample("invoice"), sample_index=0, start_seconds=0, end_seconds=1)
        other = dict(row, sample_index=1, start_seconds=1, end_seconds=2)
        validate_intervals([row, other], 1, 2)
        with self.assertRaisesRegex(ValueError, "different collection"):
            validate_intervals(
                [dict(row, sample_group="old/native/1/warmup")],
                1,
                2,
                "new/native/1/measured",
            )
        for mutation in (
            {"sample_index": 0},
            {"start_seconds": 0.5},
            {"end_seconds": 3},
            {"start_seconds": float("nan")},
            {"seconds": 1.1},
        ):
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                validate_intervals([row, dict(other, **mutation)], 1, 2)

    def test_replay_checks_dense_cells_against_transcript_even_if_quality_claims_success(
        self,
    ):
        expected = [["head"], ["one"], ["two"]]
        work = {
            "match_work": True,
            "max_output_tokens": {"dense-table": 128},
            "table_sha256": {"dense-table": table_digest(expected)},
        }
        for rows in (expected, expected[:-1], [expected[0], expected[2], expected[1]]):
            text = (
                "<table>"
                + "".join("<tr><td>" + r[0] + "</td></tr>" for r in rows)
                + "</table>"
            )
            digest = hashlib.sha256(text.encode()).hexdigest()
            row = dict(sample("dense-table"), transcript_sha256=digest)
            run = dict(cohort(row), warmup=[row])
            report = {"transcripts": {digest: text}}
            if rows == expected:
                validate_recorded_samples(report, run, 1, work, set())
                del row["table_matches"]
            with self.assertRaisesRegex(ValueError, "dense"):
                validate_recorded_samples(report, run, 1, work, set())

    def test_minimum_samples_preserves_balanced_waves_and_old_receipts(self):
        work = {"fixture_order": ["a", "b", "c", "d"], "waves": 3}
        self.assertEqual(measured_waves(work, 1), 3)
        work["min_samples_per_case"] = 20
        self.assertEqual(measured_waves(work, 1), 20)
        self.assertEqual(measured_waves(work, 15), 5)
        self.assertEqual(measured_waves(work, 64), 3)
        work["min_samples_per_case"] = -1
        with self.assertRaises(ValueError):
            measured_waves(work, 1)

    def test_indexed_and_archived_receipts_share_work_but_validate_their_own_evidence(
        self,
    ):
        name = "dense-table"
        cells = [["head"], ["one"], ["two"]]
        manifest = json.dumps({"cases": [{"name": name, "expected_table_rows": cells}]})
        text = "<table><tr><td>head</td></tr><tr><td>one</td></tr><tr><td>two</td></tr></table>"

        def digest(value):
            return hashlib.sha256(value.encode()).hexdigest()

        def receipt(endpoint, indexed):
            hashes = {
                k: hashlib.sha256(Path(__file__).with_name(k).read_bytes()).hexdigest()
                for k in (
                    HTTP_HARNESS,
                    "benchmark_llama_memory.py",
                    "benchmark_corpus.py",
                )
            }
            if not indexed:
                hashes[HTTP_HARNESS] = LEGACY_HTTP_SHA256
            work = dict(
                fixture_order=[name],
                waves=1,
                warmup_waves=1,
                concurrency=[1],
                max_output_tokens={name: 128},
                hardware="GB10",
                model_revision="same",
                match_work=True,
                manifest_sha256=digest(manifest),
                harness_sha256=hashes,
            )
            row = dict(
                sample(name, 0.5 if indexed else 1), transcript_sha256=digest(text)
            )
            arm = dict(
                wall_seconds=1 if indexed else 2,
                warmup=[dict(row)],
                measured=[dict(row)],
            )
            report = dict(
                collection=endpoint,
                workload=work,
                transcripts={digest(text): text},
                runs=[{"concurrency": 1, endpoint: arm}],
            )
            if indexed:
                uid = "1" * 32 if endpoint == "native" else "2" * 32
                report.update(collection_id=uid, fixture_manifest=manifest)
                work.update(
                    sample_timing=TIMING_SCHEMA,
                    table_sha256={name: table_digest(cells)},
                )
                arm["warmup_wall_seconds"] = 1
                for phase in ("warmup", "measured"):
                    arm[phase][0].update(
                        sample_index=0,
                        sample_group=f"{uid}/{endpoint}/1/{phase}",
                        start_seconds=0.1,
                        end_seconds=0.7,
                    )
            return report

        candidate = receipt("native", True)
        vllm = receipt("vllm", False)
        baseline = receipt("native", False)
        combined = compare_receipts(
            candidate, vllm, require_native_win=True, main=baseline
        )
        self.assertTrue(combined["passed"])
        self.assertEqual(
            combined["runs"][0]["comparison"]["native_win"]["conditional_rate_cases"],
            [],
        )
        self.assertIn(
            "active_request_seconds", combined["runs"][0]["native"]["by_case"][name]
        )
        self.assertNotIn(
            "active_request_seconds", combined["runs"][0]["main"]["by_case"][name]
        )
        # The candidate may instead be the older collector.
        self.assertTrue(
            compare_receipts(baseline, receipt("vllm", True))["runs"][0]["comparison"][
                "qualified"
            ]
        )

        for corrupt in (
            lambda r: r.pop("fixture_manifest"),
            lambda r: r["workload"].pop("sample_timing"),
            lambda r: r["workload"]["table_sha256"].clear(),
            lambda r: r["workload"].update(sample_timing="unknown"),
            lambda r: r.update(fixture_manifest="{}"),
            lambda r: r["runs"][0]["native"]["measured"][0].update(
                sample_group="other"
            ),
            lambda r: r["runs"][0]["native"]["measured"][0].pop("end_seconds"),
            lambda r: r["workload"]["harness_sha256"].update(
                {HTTP_HARNESS: "another collector"}
            ),
        ):
            bad = deepcopy(candidate)
            corrupt(bad)
            with self.assertRaises((ValueError, KeyError)):
                compare_receipts(bad, vllm)
        for corrupt in (
            lambda r: r["runs"][0]["vllm"]["warmup"][0].update(sample_index=0),
            lambda r: r["workload"]["harness_sha256"].update(
                {HTTP_HARNESS: "unknown legacy hash"}
            ),
            lambda r: r["workload"]["harness_sha256"].update(
                {"benchmark_corpus.py": "other grader"}
            ),
            lambda r: r["workload"].update(model_revision="other"),
        ):
            bad = deepcopy(vllm)
            corrupt(bad)
            with self.assertRaises(ValueError):
                compare_receipts(candidate, bad)
        wrong = "<table><tr><td>two</td></tr></table>"
        bad = deepcopy(vllm)
        bad["transcripts"][digest(wrong)] = wrong
        bad["runs"][0]["vllm"]["warmup"][0]["transcript_sha256"] = digest(wrong)
        with self.assertRaisesRegex(ValueError, "complete expected table"):
            compare_receipts(candidate, bad)

    def test_faster_mixed_pages_and_median_do_not_hide_regressed_dense_p95(self):
        native = cohort(
            *(
                [sample("invoice")] * 20
                + [sample("dense")] * 18
                + [sample("dense", 10)] * 2
            ),
            wall=20,
        )
        vllm = cohort(
            *([sample("invoice", 7)] * 20 + [sample("dense", 4)] * 20), wall=30
        )
        default = paired_summary(native, vllm, strict=True)
        self.assertTrue(default["passed"])
        self.assertIsNone(default["native_win"])
        result = paired_summary(native, vllm, strict=True, require_native_win=True)
        self.assertTrue(result["qualified"])
        self.assertGreater(result["native_pages_per_second_over_vllm"], 1)
        self.assertGreater(result["native_latency_speedup"]["p95_ms"], 1)
        self.assertFalse(result["passed"])
        self.assertEqual(
            result["native_win"]["missed"],
            [{"metric": "by_case.dense.p95_ms", "native": 10000, "vllm": 4000}],
        )

    def test_speed_target_requires_strict_inequality_and_equal_token_work(self):
        a, b = cohort(sample("dense"), wall=1), cohort(sample("dense", 2), wall=1)
        tied = paired_summary(a, b, strict=True, require_native_win=True)
        self.assertEqual(
            [metric["metric"] for metric in tied["native_win"]["missed"]],
            ["overall.qualified_pages_per_wall_second"],
        )
        a = cohort(sample("dense"), wall=0.5)
        self.assertTrue(
            paired_summary(a, b, strict=True, require_native_win=True)["passed"]
        )
        a["measured"][0]["usage"]["prompt_tokens"] += 1
        self.assertFalse(
            paired_summary(a, b, strict=False, require_native_win=True)["passed"]
        )

    def test_offline_compare_validates_inputs_and_entire_recorded_schedule(self):
        work = {
            "match_work": True,
            "concurrency": [1],
            "warmup_waves": 1,
            "waves": 2,
            "fixture_order": ["invoice"],
            "max_output_tokens": {"invoice": 128},
            "hardware": "same-device",
            "model_revision": "same-revision",
            "manifest_sha256": "manifest",
            "images_sha256": {"invoice": "image"},
            "tokenizer_sha256": "tokenizer",
            "timeout": 600,
        }

        def receipt(endpoint):
            return {
                "collection": endpoint,
                "transcripts": {TRANSCRIPT_HASH: TRANSCRIPT},
                "workload": dict(work),
                "runs": [
                    {
                        "concurrency": 1,
                        endpoint: cohort(sample("invoice"), sample("invoice")),
                    }
                ],
            }

        a, b = receipt("native"), receipt("vllm")
        self.assertTrue(compare_receipts(a, b)["runs"][0]["comparison"]["qualified"])
        baseline = receipt("native")
        compared = compare_receipts(a, baseline, require_native_win=True)
        self.assertEqual(compared["reference"], "baseline")
        run = compared["runs"][0]
        self.assertIn("baseline", run)
        self.assertEqual(run["comparison"]["native_pages_per_second_over_baseline"], 1)
        # Both references must beat or lose to the same native samples.
        for run, label, wall, seconds in (
            (a, "native", 2, 0.8),
            (b, "vllm", 3, 1.2),
            (baseline, "native", 1, 0.4),
        ):
            arm = run["runs"][0][label]
            arm["wall_seconds"] = wall
            for row in arm["measured"]:
                row["seconds"] = seconds
        triple = compare_receipts(a, b, require_native_win=True, main=baseline)
        self.assertTrue(triple["runs"][0]["comparison"]["passed"])
        self.assertFalse(triple["runs"][0]["main_comparison"]["passed"])
        self.assertFalse(triple["passed"])
        with self.assertRaisesRegex(ValueError, "independent"):
            compare_receipts(a, b, main=a)
        with self.assertRaisesRegex(ValueError, "native main"):
            compare_receipts(a, baseline, main=b)
        baseline["runs"][0]["native"]["measured"][0]["usage"]["completion_tokens"] += 1
        self.assertFalse(
            compare_receipts(a, baseline)["runs"][0]["comparison"]["qualified"]
        )
        for key in ("hardware", "model_revision"):
            a, b = receipt("native"), receipt("vllm")
            a["workload"][key] = b["workload"][key] = None
            with self.assertRaisesRegex(ValueError, key):
                compare_receipts(a, b, require_native_win=True)
        for value in (None, "different bytes"):
            a, b = receipt("native"), receipt("vllm")
            a["transcripts"][TRANSCRIPT_HASH] = value
            with self.assertRaisesRegex(ValueError, "transcript"):
                compare_receipts(a, b)
        for seconds in (-1, 0, float("nan"), float("inf"), 1.5):
            a, b = receipt("native"), receipt("vllm")
            a["runs"][0]["native"]["measured"][0]["seconds"] = seconds
            with self.assertRaisesRegex(ValueError, "latenc"):
                compare_receipts(a, b)
        for mutate in (
            lambda row: row.update(finish="length"),
            lambda row: row.update(missing=["total"]),
            lambda row: row.update(output_budget_reached=True),
            lambda row: row["usage"].update(completion_tokens=128),
        ):
            a, b = receipt("native"), receipt("vllm")
            mutate(a["runs"][0]["native"]["measured"][0])
            with self.assertRaisesRegex(ValueError, "quality"):
                compare_receipts(a, b)
        a = receipt("native")
        for key, value in (
            ("max_output_tokens", {"invoice": 256}),
            ("timeout", 120),
            ("tokenizer_sha256", "other"),
            ("images_sha256", {"invoice": "other"}),
            ("manifest_sha256", "other"),
            ("match_work", False),
        ):
            b = receipt("vllm")
            b["workload"][key] = value
            with self.assertRaisesRegex(ValueError, key):
                compare_receipts(a, b)
        for key in ("warmup", "measured"):
            b = receipt("vllm")
            a = receipt("native")
            a["runs"][0]["native"][key].pop()
            b["runs"][0]["vllm"][key].pop()
            with self.assertRaisesRegex(ValueError, "schedule"):
                compare_receipts(a, b)

    def test_equal_visible_tokens_allow_different_reported_eos_conventions(self):
        a, b = cohort(sample("invoice")), cohort(sample("invoice"))
        b["measured"][0]["usage"]["completion_tokens"] += 1
        self.assertTrue(paired_summary(a, b, strict=True)["qualified"])
        for mutate in (
            lambda row: row["usage"].update(prompt_tokens=30),
            lambda row: row.update(visible_ids_sha256="different"),
            lambda row: row.update(transcript_sha256="different"),
            lambda row: row["usage"].update(completion_tokens=8),
            lambda row: row["usage"].update(completion_tokens=5),
            lambda row: row.update(visible_tokens=4),
            lambda row: row.update(usage=None),
            lambda row: row["usage"].update(completion_tokens=False),
        ):
            b = cohort(sample("invoice"))
            mutate(b["measured"][0])
            result = paired_summary(a, b, strict=True)
            self.assertFalse(result["qualified"])
            self.assertNotIn("native_pages_per_second_over_vllm", result)

    def test_extra_decode_step_is_not_attributed_to_eos_after_hidden_or_noncanonical_work(
        self,
    ):
        a, b = cohort(sample("invoice")), cohort(sample("invoice"))
        a["measured"][0]["usage"]["completion_tokens"] = 40
        b["measured"][0]["usage"]["completion_tokens"] = 41
        self.assertFalse(paired_summary(a, b, strict=True)["qualified"])
        b["measured"][0]["usage"]["completion_tokens"] = 40
        self.assertTrue(paired_summary(a, b, strict=True)["qualified"])

    def test_no_speedup_for_failed_warmup_partial_or_misordered_pages(self):
        a = cohort(sample("invoice"), sample("dense"))
        for b in (
            cohort(sample("dense"), sample("invoice")),
            cohort(sample("invoice")),
        ):
            self.assertFalse(paired_summary(a, b, strict=False)["qualified"])
        b = cohort(sample("invoice"), sample("dense"))
        b["warmup"][0]["quality_passed"] = False
        self.assertFalse(paired_summary(a, b, strict=False)["qualified"])
        b["warmup"] = [sample("invoice")]
        b["warmup"][0]["usage"]["prompt_tokens"] = 16
        result = paired_summary(a, b, strict=True)
        self.assertFalse(result["qualified"])
        self.assertEqual(result["work_mismatches"], {"warmup": [0], "measured": []})

    def test_wall_throughput_excludes_failures_and_counts_parallel_work(self):
        rows = [sample("invoice", 2), sample("letter", 2), {"quality_passed": False}]
        metrics = summarize(rows, wall=2.5)
        self.assertEqual(metrics["qualified_pages_per_wall_second"], 2 / 2.5)
        self.assertEqual(metrics["qualified_visible_tokens_per_wall_second"], 12 / 2.5)
        self.assertEqual(metrics["p95_ms"], 2000)
        del rows[0]["visible_tokens"]
        self.assertIsNone(
            summarize(rows, wall=2.5)["qualified_visible_tokens_per_wall_second"]
        )

    @patch("benchmark_http_corpus.read_json")
    def test_absent_ambiguous_or_non_native_completion_is_not_success(self, request):
        case = {
            "name": "invoice",
            "uri": "data:image/png;base64,QQ==",
            "max_new_tokens": 32,
        }
        for items in (
            [],
            [{"text": "invoice"}],
            [{"text": "invoice", "status": "stop"}],
            [{"text": "invoice", "status": "complete"}] * 2,
        ):
            request.return_value = {"data": items}
            row = run_request("native", "local", "reader", case, 10)
            self.assertNotEqual(row.get("finish"), "stop")
            self.assertEqual(
                request.call_args.kwargs["headers"],
                {"X-Antfly-Inference-Timeout-Ms": "10000"},
            )
        request.return_value = {
            "data": [{"status": "complete", "text": "invoice"}],
            "usage": {"prompt_tokens": 15, "completion_tokens": 32},
        }
        self.assertTrue(
            run_request("native", "local", "reader", case, 10)["output_budget_reached"]
        )


if __name__ == "__main__":
    unittest.main()
