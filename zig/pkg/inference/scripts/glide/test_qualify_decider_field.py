#!/usr/bin/env python3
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
import io
import json
import math
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import qualify_decider_field as field


class FieldTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_field_precision_applies_to_training_and_both_teacher_runs(self):
        flags = (
            "ANTFLY_CUDA_TRAINING_BF16_DECODER",
            "ANTFLY_CUDA_TRAINING_BF16_DELTA",
            "ANTFLY_CUDA_TRAINING_BF16_VISION",
            "ANTFLY_DECIDER_CUDA_MULTIMODAL_BF16",
        )
        order = "ANTFLY_DECIDER_CUDA_DECODER_AUTOGRAD_ORDER"
        fp32 = "ANTFLY_GLIDE_CUDA_FP32"
        with patch.dict(os.environ, dict.fromkeys((*flags, order, fp32), "1")):
            for enabled in (False, True):
                env = field.field_environment(enabled)
                self.assertNotIn(order, env)
                self.assertEqual(fp32 in env, not enabled)
                self.assertEqual({env[k] for k in flags}, {str(int(enabled))})
            self.assertEqual(os.environ[order], "1")
        delta = "ANTFLY_CUDA_TRAINING_BF16_DELTA"
        with patch.dict(os.environ, {delta: "0"}):
            self.assertEqual(field.field_environment(True)[delta], "1")
            self.assertEqual(field.field_environment(True, replay=True)[delta], "0")
            self.assertEqual(os.environ[delta], "0")

    def test_bf16_rejects_incompatible_jobs_before_creating_output(self):
        out = self.root / "run"
        for method, mode in (("readout", None), ("lora", None), ("vision", "inference")):
            args = SimpleNamespace(
                data=self.root,
                output=out,
                method=method,
                vision_eval=mode,
                vision_bf16=True,
            )
            with self.assertRaises(ValueError):
                field.run(args)
            self.assertFalse(out.exists())

    def test_field_requires_evidence_before_scoring(self):
        args = SimpleNamespace(
            data=self.root,
            output=self.root / "output",
            model=self.root,
            method="vision",
            vision_eval="training",
            vision_bf16=True,
            replay_delta=False,
            require_tensor_delta=True,
            trainer="train-glide",
            epochs=1,
        )
        (self.root / "train.jsonl").write_text('{"image_paths":["page.png"]}\n')
        counts = dict(
            bf16_decoder=True,
            delta_tensor_scans=2,
            delta_tensor_backwards=1,
            delta_tensor_tape_hits=1,
        )
        for replay, evidence, error in (
            (False, {}, "No tensor delta"),
            (True, counts, "Unexpected tensor delta"),
        ):
            args.output = self.root / str(replay)
            args.replay_delta, args.require_tensor_delta = replay, not replay

            def train(command, *, env, check):
                flag = env["ANTFLY_CUDA_TRAINING_BF16_DELTA"]
                self.assertEqual(flag, str(int(not replay)))
                results = Path(json.loads(command[1].read_text())["output_dir"])
                results.mkdir()
                (results / "report.json").write_text(json.dumps(evidence))

            with patch("qualify_decider_field.subprocess.run", side_effect=train) as launch:
                with self.assertRaisesRegex(ValueError, error):
                    field.run(args)
                launch.assert_called_once()

    def test_download_rejects_bad_content_without_publishing(self):
        digest = hashlib.sha256(b"correct").hexdigest()
        with patch("urllib.request.urlopen", return_value=io.BytesIO(b"wrong")):
            with self.assertRaisesRegex(ValueError, "Unexpected content"):
                field.verified_file(self.root, "org/data", "rev", "test", digest, True)
        self.assertEqual(list(self.root.iterdir()), [])
        path = self.root / (digest + ".parquet")
        path.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "Unexpected content"):
            field.verified_file(self.root, "org/data", "rev", "test", digest, False)

    def test_published_test_takes_precedence(self):
        seen = set()
        field.select([("a", "my Card")], ["a"], 1, seen)
        with self.assertRaisesRegex(ValueError, "Insufficient"):
            field.select([("b", " MY  card ")], ["b"], 1, seen)

    def test_prepare_deterministic_and_disjoint(self):
        def records(dataset, test, cache, download):
            for label in field.INTENTS:
                for i in range(40):
                    yield label, f"{label}-{i}-{test}"

        with patch.object(field, "examples", records):
            for name in ("a", "b"):
                field.prepare("banking", self.root / name, self.root)
        seen = set()
        for split, size in [("train", 288), ("eval", 96), ("test", 480)]:
            a, b = [self.root / name / (split + ".jsonl") for name in ("a", "b")]
            self.assertEqual(a.read_bytes(), b.read_bytes())
            ids = field.qual.state_ids(a)
            self.assertFalse(ids & seen)
            self.assertEqual(len(ids), size)
            seen |= ids

    def test_exact_paired_test(self):
        self.assertEqual(field.mcnemar(0, 0), 1)
        self.assertEqual(field.mcnemar(2, 2), 1)
        self.assertEqual(field.mcnemar(0, 5), 1 / 16)
        self.assertEqual(field.mcnemar(5, 0), 1 / 16)

    def test_narrow_margin_reload_keeps_zero_flip_gate(self):
        q = dict(options=["X", "Y"], target=0)
        path = self.root / "eval.jsonl"
        path.write_text(json.dumps(dict(text="page", questions=[q])))
        job = dict(eval_file=path, output_dir=self.root)
        report = dict(final_eval=dict(rows=1, correct=1, nll=-math.log(0.501)))
        (self.root / "report.json").write_text(json.dumps(report))
        scored = [
            dict(
                text="page",
                questions=[dict(q, kind="choice", teacher_probs=[0.499, 0.501])],
            )
        ]
        with patch.object(
            field.qual, "expected_decisions", return_value=[[0.501, 0.499]]
        ):
            metrics = field.qual.reload_metrics(job, scored)
        self.assertEqual(metrics["margin_le_005"], dict(rows=1, flips=1))
        self.assertFalse(metrics["passed"])

    def test_score_keeps_reload_failure_and_per_class_regressions(self):
        options = [
            dict(description=name, key=str(i)) for i, name in enumerate(("X", "Y"))
        ]

        def split(name, targets):
            path = self.root / name
            rows = [
                dict(text=name + str(i), questions=[dict(options=options, target=t)])
                for i, t in enumerate(targets)
            ]
            path.write_text("".join(json.dumps(r) + "\n" for r in rows))
            return path

        job = dict(train_file=split("train", [0]), eval_file=split("eval", [1]))
        test = split("test", [0, 1, 0])

        def export(winner):
            rows = field.qual.records(test)
            for row in rows:
                row["questions"][0].update(
                    kind="choice", teacher_probs=[0.1, 0.9] if winner else [0.9, 0.1]
                )
            return rows

        with patch.object(field.qual, "reload_metrics", return_value={"passed": False}):
            result = field.score(job, test, export(1), export(0), [])
        self.assertFalse(result["reload"]["passed"])
        self.assertEqual(
            result["per_class_correct"]["X"], dict(rows=2, base=0, merged=2)
        )
        self.assertEqual(result["paired"], dict(corrected=2, regressed=1, mcnemar_p=1))
        with self.assertRaisesRegex(ValueError, "overlap"):
            field.score(
                dict(job, eval_file=job["train_file"]), test, export(1), export(0), []
            )
