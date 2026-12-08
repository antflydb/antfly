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

"""Check selection when a fast candidate diverges and another never dispatches."""

import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
from unittest.mock import patch

import qualify_metal_a4b_resident as qualification


class ResidentQualificationTest(unittest.TestCase):
    def test_screens_correct_dispatched_arms_before_pairing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "results"
            prompt_ids = list(range(870))
            output_ids = list(range(512))
            args = ["qualify"]
            for arg in (
                "antfly",
                "llama",
                "llama-replay",
                "llama-profile",
                "model",
                "prompt",
                "frozen",
                "prompt-reference",
                "observer",
            ):
                path = root / arg
                path.write_text(
                    json.dumps(
                        {"prompt_token_ids": prompt_ids, "token_ids": output_ids}
                    )
                )
                args.extend(["--" + arg, str(path)])
            args.extend(["--out", str(out)])

            counters = {
                "roofline": {
                    "operations": [
                        {"layer": layer, "op": op, "metadata": {"raw_ticks": ticks}}
                        for layer, op, ticks in [
                            (0, "moe_down", 900),
                            (15, "moe_gate_up", 22),
                            (15, "moe_down", 33),
                        ]
                    ]
                }
            }
            late_prefill_mismatch = False
            pinned_decode_ms = 700
            pinned_pair_times = {}

            def execute(command, *, env, stderr, **kwargs):
                engine = Path(command[0]).name
                if engine == "antfly":
                    active = {
                        k
                        for k, v in (
                            qualification.PREFILL | qualification.DECODE
                        ).items()
                        if env.get(v) == "1"
                    }
                    # Attention declines, RMS runs with wrong IDs, gate alone wins decode.
                    gate = "gate" in active
                    down = "down" in active
                    rms = "rms" in active
                    ids = output_ids[: int(command[command.index("--max-tokens") + 1])]
                    if rms and not late_prefill_mismatch:
                        ids[-1] = 999
                    if rms and late_prefill_mismatch and len(ids) > 16:
                        ids[16] = 999
                    timing = dict(
                        prefill_inner=100 if rms else 500,
                        decode_inner=300 if gate and not down else 600,
                    )
                    Path(command[command.index("--json-timing") + 1]).write_text(
                        json.dumps(dict(token_ids=ids, timing_ms=timing))
                    )
                    log = "prompt_token_ids: " + " ".join(map(str, prompt_ids)) + "\n"
                    dispatch = [
                        [
                            "termite_q4_0_linear_id_a4b_gate_up",
                            176,
                            8,
                            1,
                            128 if gate else 64,
                            1,
                            1,
                        ],
                        [
                            "termite_q4_0_linear_id_a4b_down",
                            352,
                            8,
                            1,
                            128 if down else 64,
                            1,
                            1,
                        ],
                    ]
                    if rms:
                        dispatch.append(
                            ["termite_apply_rms_norm_rows", 32, 870, 1, 32, 1, 1]
                        )
                    elif "scalar32" in active:
                        dispatch.append(
                            ["termite_apply_rms_norm_rows", 870, 1, 1, 32, 1, 1]
                        )
                    encoders = [dict(dispatches=dispatch)]
                else:
                    cap = int(command[command.index("-n") + 1])
                    decode_ms = pinned_pair_times.get(
                        Path(stderr.name).parent.name, pinned_decode_ms
                    )
                    log = (
                        "common_perf_print: sampling time = 1 ms\n"
                        "common_perf_print: prompt eval time = 600 ms / 870 tokens\n"
                        f"common_perf_print: eval time = {decode_ms} ms / {cap - 1} runs\n"
                        "common_perf_print: total time = 1301 ms / 1381 tokens\n"
                    )
                    if engine != "llama":
                        assert Path(
                            env["ANTFLY_QUALIFICATION_REPLAY_IDS"]
                        ).read_bytes() == struct.pack(f"<{cap}i", *output_ids[:cap])
                        log += (
                            "qualification_prompt_ids: "
                            + " ".join(map(str, prompt_ids))
                            + "\n"
                        )
                        log += "".join(
                            f"qualification_output_id {i}\n" for i in output_ids[:cap]
                        )
                    encoders = [
                        dict(
                            projection="a4b-profile-" + role,
                            start_tick=1,
                            end_tick=101,
                            dispatches=[["id"]],
                        )
                        for role in ("gate-up", "down")
                    ]
                stderr.write(log.encode())
                if "A4B_METAL_TRACE_PATH" in env:
                    Path(env["A4B_METAL_TRACE_PATH"]).write_text(
                        json.dumps(
                            {
                                "buffers": [{"encoders": encoders}],
                                "calibration": [1, 2, 201, 102, 1, 1],
                            }
                        )
                    )

            with (
                patch.object(sys, "argv", args),
                patch.object(qualification.subprocess, "run", side_effect=execute),
                patch.object(
                    qualification,
                    "parse_log",
                    return_value=counters,
                ),
                patch("builtins.print"),
            ):
                qualification.main()
            result = json.loads((out / "comparison.json").read_text())
            self.assertEqual(result["selected"], ["gate"])
            for mode, count in (("natural", 5), ("fixed_history", 3)):
                gaps = result[mode]["native_minus_comparator_s"]
                self.assertEqual(len(gaps), count)
                self.assertAlmostEqual(result[mode]["median_gap_s"]["decode_s"], -0.4)
                for gap in gaps:
                    self.assertAlmostEqual(
                        gap["fresh_s"],
                        gap["prefill_s"] + gap["decode_s"] + gap["outside_phases_s"],
                    )
            self.assertEqual(len(list(out.glob("pair-*/receipt.json"))), 10)
            self.assertEqual(len(list(out.glob("replay-*/receipt.json"))), 6)
            self.assertFalse(list(out.glob("screen-*-attention")))
            self.assertTrue((out / "layer-15-projections.json").is_file())
            traces = root / "pilot-traces"
            with (
                patch.object(sys, "argv", [*args[:-1], str(traces), "--profile-only"]),
                patch.object(
                    qualification.subprocess, "run", side_effect=execute
                ) as runs,
                patch.object(
                    qualification,
                    "parse_log",
                    return_value=counters,
                ),
            ):
                qualification.main()
            self.assertEqual(runs.call_count, 2)
            self.assertTrue((traces / "layer-15-projections.json").is_file())
            samples = json.loads((traces / "layer-15-projections.json").read_text())
            self.assertEqual(samples["gate-up"]["pinned_buffer_ns"], [200])
            self.assertEqual(samples["down"]["native_sample_ns"], [66])
            for engine in ("native", "fixed"):
                trace = json.loads(
                    (traces / f"profile-{engine}/receipt.json").read_text()
                )
                self.assertEqual(trace["output_tokens"], 16)
                self.assertTrue(trace["correct"])
            screened = root / "screen-only"
            with (
                patch.object(
                    sys,
                    "argv",
                    [*args[:-1], str(screened), "--min-screen-gain-percent", "60"],
                ),
                patch.object(qualification.subprocess, "run", side_effect=execute),
                patch("builtins.print"),
            ):
                qualification.main()
            result = json.loads((screened / "comparison.json").read_text())
            self.assertEqual(result["status"], "below_screen_threshold")
            self.assertFalse(list(screened.glob("pair-*")))
            self.assertFalse(list(screened.glob("screen-*-1-*")))
            self.assertEqual(
                result["first_screen_gains_percent"]["prefill_s"]["scalar32"], 0
            )
            self.assertTrue((screened / "dispatch-scalar32/receipt.json").is_file())
            self.assertFalse(list(screened.glob("combined-correctness")))
            self.assertEqual(
                {
                    json.loads(p.read_text())["output_tokens"]
                    for p in screened.glob("screen-*/receipt.json")
                },
                {1, 64},
            )

            late_prefill_mismatch = True
            late = root / "late-prefill-mismatch"
            with (
                patch.object(
                    sys,
                    "argv",
                    [*args[:-1], str(late), "--min-screen-gain-percent", "60"],
                ),
                patch.object(qualification.subprocess, "run", side_effect=execute),
                patch("builtins.print"),
            ):
                qualification.main()
            result = json.loads((late / "comparison.json").read_text())
            self.assertEqual(result["status"], "below_screen_threshold")
            failed = json.loads(
                (late / "screen-prefill_s-1-rms/receipt.json").read_text()
            )
            self.assertEqual(failed["output_tokens"], 32)
            self.assertFalse(failed["correct"])
            self.assertFalse(list(late.glob("pair-*")))
            late_prefill_mismatch = False

            pilot = root / "behind-pinned"
            pinned_decode_ms = 250
            with (
                patch.object(sys, "argv", [*args[:-1], str(pilot)]),
                patch.object(qualification.subprocess, "run", side_effect=execute),
                patch("builtins.print"),
            ):
                qualification.main()
            result = json.loads((pilot / "comparison.json").read_text())
            self.assertEqual(result["status"], "behind_pinned_on_pilot")
            self.assertEqual(len(list(pilot.glob("pair-*/receipt.json"))), 2)
            self.assertFalse(list(pilot.glob("replay-*")))

            lost_majority = root / "lost-majority"
            pinned_pair_times["pair-0-pinned"] = 700
            with (
                patch.object(sys, "argv", [*args[:-1], str(lost_majority)]),
                patch.object(qualification.subprocess, "run", side_effect=execute),
                patch("builtins.print"),
            ):
                qualification.main()
            result = json.loads((lost_majority / "comparison.json").read_text())
            self.assertEqual(result["status"], "no_target_phase_can_win_majority")
            self.assertEqual(len(list(lost_majority.glob("pair-*/receipt.json"))), 8)
            self.assertFalse(list(lost_majority.glob("replay-*")))


if __name__ == "__main__":
    unittest.main()
