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
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import patch

from benchmark_prompt_lookup import cuda_numerical_overrides, run, validate


class QualificationTest(unittest.TestCase):
    def setUp(self):
        self.row = dict(
            case="extract",
            mode="k2",
            trial=0,
            parity=True,
            passes=1,
            device_passes=1,
            lookup_attempts=1,
            lookup_hits=1,
            fallback=None,
        )

    def test_each_forced_width_and_trial_must_verify(self):
        skipped = dict(self.row, mode="k8", trial=1, passes=0, device_passes=0)
        with self.assertRaisesRegex(SystemExit, "extract k8 trial 1"):
            validate([self.row, skipped])

    def test_auto_can_miss(self):
        missed = dict(
            self.row,
            mode="auto",
            passes=0,
            device_passes=0,
            lookup_hits=0,
            lookup_attempts=16,
            fallback="no_recent_matches",
        )
        validate([missed])
        with self.assertRaises(SystemExit):
            validate([dict(missed, mode="k4")])

    def test_inconsistent_verification_evidence_fails(self):
        for change in (
            dict(lookup_attempts=0),
            dict(lookup_hits=0),
            dict(device_passes=2),
            dict(fallback="verification_cost"),
        ):
            with self.subTest(change=change), self.assertRaises(SystemExit):
                validate([dict(self.row, **change)])
        validate([dict(self.row, mode="auto", fallback="verification_cost")])
        validate([dict(self.row, device_passes=0)])  # Host logit reduction.

    def test_device_verification_requires_every_pass_in_each_trial(self):
        validate([self.row], require_device_verification=True)
        mixed = dict(self.row, trial=1, passes=2, lookup_hits=2, lookup_attempts=2)
        with self.assertRaisesRegex(SystemExit, "trial 1 verification used host"):
            validate([self.row, mixed], require_device_verification=True)

    def test_batched_verification_allows_page_boundaries_but_rejects_serial_runs(self):
        active = dict(
            self.row,
            passes=2,
            lookup_hits=2,
            lookup_attempts=2,
            device_passes=2,
            batched_passes=1,
            argmax_downloads=1,
        )
        validate([active], require_batched_verification=True)
        for change in (
            dict(batched_passes=0),
            dict(argmax_downloads=0),
            dict(mtp_downloads=1),
            dict(batched_passes=3),
            dict(device_passes=1),
            dict(mode="greedy"),
        ):
            with self.subTest(change=change), self.assertRaises(SystemExit):
                validate([dict(active, **change)], require_batched_verification=True)

    def test_ordered_device_control_requires_explicit_counter_and_active_passes(self):
        control = dict(self.row, batched_passes=0, has_batch_counter=True)
        validate([control], require_ordered_verification=True)
        for change in (
            dict(has_batch_counter=False),
            dict(batched_passes=1, argmax_downloads=1),
            dict(device_passes=0),
            dict(lookup_hits=0, passes=0, device_passes=0),
        ):
            with self.subTest(change=change), self.assertRaises(SystemExit):
                validate([dict(control, **change)], require_ordered_verification=True)

    def test_metadata_records_numerical_overrides_only(self):
        overrides = {
            "ANTFLY_INFERENCE_CUDA_Q4_0_LINEAR_Q8_1_DP4A": "0",
            "ANTFLY_INFERENCE_CUDA_Q4_0_LINEAR_Q8_1_TILE4_W8_MIN_IN_DIM": "4096",
            "ANTFLY_INFERENCE_CUDA_RMS_Q8_1_MIRROR": "false",
        }
        env = dict(
            overrides,
            OTHER_SECRET="redacted",
            ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY="on",
        )
        self.assertEqual(cuda_numerical_overrides(env), overrides)
        self.assertEqual(cuda_numerical_overrides({}), {})

    def test_baseline_requires_fresh_complete_greedy_output(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            args = Namespace(
                output=output,
                binary=Path("generate"),
                model="model",
                tokens=2,
                backend="native",
                cache_dtype="default",
                backend_budget_mb=None,
                combined_budget_mb=None,
                host_budget_mb=None,
            )
            timing = output / "extract-greedy-0.json"
            timing.write_text("{}")
            with patch("benchmark_prompt_lookup.measure", return_value=(0, None)):
                with self.assertRaises(FileNotFoundError):
                    run(args, "extract", "greedy", 0)
            for tokens, stats, reason in [
                (2, None, "token count"),
                (1, {"rounds": 1}, "baseline"),
            ]:

                def measure(*_, tokens=tokens, stats=stats):
                    timing.write_text(
                        json.dumps(
                            dict(
                                token_ids=[1],
                                tokens=tokens,
                                backend="native",
                                speculative=stats,
                                draft_cuda=None,
                            )
                        )
                    )
                    return 0, None

                with (
                    patch("benchmark_prompt_lookup.measure", measure),
                    self.assertRaisesRegex(ValueError, reason),
                ):
                    run(args, "extract", "greedy", 0)

    def test_fallback_requires_exact_reason_no_attempts_and_parity(self):
        reason = "target_verification_unavailable"
        skipped = dict(
            self.row,
            passes=0,
            device_passes=0,
            lookup_attempts=0,
            lookup_hits=0,
            fallback=reason,
        )
        validate([skipped], reason)
        for change in (
            dict(fallback=None),
            dict(lookup_attempts=1),
            dict(parity=False),
        ):
            with self.assertRaises(SystemExit):
                validate([skipped, dict(skipped, **change)], reason)


if __name__ == "__main__":
    unittest.main()
