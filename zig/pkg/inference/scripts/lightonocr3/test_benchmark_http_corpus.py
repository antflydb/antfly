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

import hashlib
import unittest
from unittest.mock import patch

from benchmark_http_corpus import (
    compare_receipts,
    paired_summary,
    run_request,
    measured_waves,
    summarize,
    summarize_cohort,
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
