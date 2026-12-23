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

import io
import json
import math
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import torch
from safetensors.torch import save_file

import check_decider_publisher as publisher
from check_readout_training import check, cross_entropy
from training_replay import ReplayAdamW


class TrainingReplayTest(unittest.TestCase):
    def test_independent_replay_never_uses_a_snapshot_gradient(self):
        # The captured gradient is zero instead of +/-5e-9. This is within
        # gradient tolerance, but using it would hide a missing Adam update.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            labels = root / "rows.jsonl"
            labels.write_text(json.dumps({"options": ["a", "b"], "target": 0}))
            job = dict(
                model_dir=tmp,
                output_dir=tmp,
                train_file=str(labels),
                eval_file=str(labels),
                epochs=1,
                learning_rate=0.001,
            )
            (root / "decision_config.json").write_text("{}")
            metrics = dict(nll=math.log(2), correct=1, rows=1)
            report = {
                stage + "_" + split: metrics
                for stage in ("initial", "final")
                for split in ("train", "eval")
            }
            report.update(updates=1, step_nll=[math.log(2)])
            (root / "report.json").write_text(json.dumps(report))
            head, x = torch.zeros(2, 1), torch.tensor([[1e-8]])
            save_file({"weight": head}, root / "readout.safetensors")
            save_file(
                {"weight": head, "gradient": head.clone()}, root / "step-1.safetensors"
            )
            save_file({"train": x, "eval": x.clone()}, root / "features.safetensors")
            check(job, local_replay=True, match_arithmetic=True)
            with self.assertRaisesRegex(AssertionError, "update 1 weight"):
                check(job, match_arithmetic=True)

    def test_precision_control_preserves_publisher_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            labels = root / "rows.jsonl"
            labels.write_text(json.dumps({"options": ["a", "b"], "target": 0}))
            job = dict(
                method="readout",
                model_dir=tmp,
                output_dir=tmp,
                batch_size=1,
                train_file=str(labels),
                eval_file=str(labels),
            )
            (root / "decision_config.json").write_text('{"temperature": 1.0}')
            (root / "report.json").write_text('{"updates": 1}')
            head = torch.zeros(2, 2)
            x = torch.tensor([[1.0, 2.0]])
            save_file({"weight": head}, root / "readout.safetensors")
            save_file({"gradient": torch.cat([-x, x]) / 2}, root / "step-1.safetensors")
            save_file({"train": x, "eval": x.clone()}, root / "features.safetensors")
            for name, features in [("publisher", 2 * x), ("matched", x)]:
                save_file(
                    {
                        "train_hidden": features,
                        "eval_hidden": features.clone(),
                        "train_logits": torch.zeros(1, 2),
                        "eval_logits": torch.zeros(1, 2),
                    },
                    root / f"{name}.safetensors",
                )
            with (
                patch.object(publisher, "identity", side_effect=lambda job, mode: mode),
                redirect_stdout(io.StringIO()) as output,
                self.assertRaisesRegex(ValueError, "Publisher gradient"),
            ):
                publisher.check(job, root, matched_reference=root)
            result = json.loads(output.getvalue())
            self.assertEqual(result["max_gradient_relative_l2"], 0.5)
            self.assertEqual(result["torch_precision_gradient_relative_l2"], 0.5)
            self.assertEqual(result["matched_gradient_relative_l2"], 0.0)
            self.assertEqual(result["matched_seed_relative_l2"], 0.0)
            self.assertEqual(result["matched_fixed_seed_gradient_relative_l2"], 0.0)
            with (
                patch.object(publisher, "identity", side_effect=lambda job, mode: mode),
                redirect_stdout(io.StringIO()) as output,
            ):
                publisher.check(job, root, precision="matched")
            self.assertEqual(
                json.loads(output.getvalue())["matched_seed_relative_l2"], 0.0
            )

    def test_publisher_trajectory_checks_partial_batches_across_epochs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            labels = root / "rows.jsonl"
            labels.write_text(
                (json.dumps({"options": ["a", "b"], "target": 0}) + "\n") * 3
            )
            job = dict(
                method="readout",
                model_dir=tmp,
                output_dir=tmp,
                epochs=2,
                batch_size=2,
                train_file=str(labels),
                eval_file=str(labels),
            )
            (root / "decision_config.json").write_text('{"temperature": 1.0}')
            (root / "report.json").write_text('{"updates": 4}')
            head = torch.zeros(2, 1)
            x = torch.tensor([[1.0], [3.0], [8.0]])
            save_file({"weight": head}, root / "readout.safetensors")
            save_file({"train": x, "eval": x.clone()}, root / "features.safetensors")
            save_file(
                {
                    "train_hidden": x,
                    "eval_hidden": x.clone(),
                    "train_logits": torch.zeros(3, 2),
                    "eval_logits": torch.zeros(3, 2),
                },
                root / "publisher.safetensors",
            )
            for step, magnitude in enumerate((1, 4, 1, 4), 1):
                gradient = torch.tensor([[-1.0], [1.0]]) * magnitude
                save_file(
                    {"weight": head, "gradient": gradient},
                    root / f"step-{step}.safetensors",
                )
            with patch.object(publisher, "identity", return_value="publisher"):
                with redirect_stdout(io.StringIO()) as output:
                    publisher.check(job, root, trajectory=True)
                self.assertEqual(
                    [
                        (item["start"], item["end"])
                        for item in json.loads(output.getvalue())["steps"]
                    ],
                    [(0, 2), (2, 3), (0, 2), (2, 3)],
                )
                # The last batch still matches, but the middle one must fail.
                save_file(
                    {"weight": head, "gradient": head.clone()},
                    root / "step-2.safetensors",
                )
                with redirect_stdout(io.StringIO()):
                    publisher.check(job, root)
                    with self.assertRaisesRegex(ValueError, "Gradient control"):
                        publisher.check(job, root, trajectory=True)
                    with self.assertRaisesRegex(ValueError, "Incomplete"):
                        publisher.check(dict(job, epochs=3), root, trajectory=True)

    def test_gradient_errors_reject_broadcasts_and_nonfinite_norms(self):
        reference = {"weight": torch.ones(3)}
        for other in (
            {},
            {"weight": torch.ones(1)},
            {"weight": torch.full((3,), float("nan"))},
        ):
            with self.assertRaises(ValueError):
                publisher.gradient_errors(reference, other)

    def test_hard_and_soft_targets_have_the_same_loss_and_seed(self):
        # These logits saturate a hard-label FP32 softmax. The winning
        # option must still receive a small, nonzero gradient.
        scores = torch.tensor([[20.0, 0.0, 80.0]], requires_grad=True)
        row = {"options": ["a", "b"], "target": 0}
        hard = cross_entropy(scores, [row], 1.0)
        seed = torch.autograd.grad(hard, scores)[0]
        self.assertEqual(hard.dtype, torch.float64)
        self.assertGreater(hard.item(), 0)
        self.assertLess(seed[0, 0].item(), 0)
        self.assertEqual(seed[0, 2].item(), 0)
        row["distribution"] = torch.tensor([1, 0], dtype=torch.float64)
        soft = cross_entropy(scores, [row], 1.0)
        torch.testing.assert_close(soft, hard, rtol=0, atol=0)
        torch.testing.assert_close(
            torch.autograd.grad(soft, scores)[0], seed, rtol=0, atol=0
        )

    def check_updates(self, adapter, initial, steps):
        p = torch.tensor(initial, dtype=torch.float32, requires_grad=True)
        optim = ReplayAdamW([p], 0.001, adapter=adapter)
        for grad, expected in steps:
            optim.zero_grad(set_to_none=True)
            self.assertIsNone(p.grad)
            p.grad = torch.tensor(grad, dtype=torch.float32)
            optim.step()
            torch.testing.assert_close(p, torch.tensor(expected), rtol=0, atol=0)

    def test_readout_moments(self):
        # First six CUDA updates at 27B readout coordinates (0,154) and
        # (0,3994). The first gradient at 154 is smaller than Adam epsilon.
        self.check_updates(
            False,
            [0.0029296875, 0.06298828125],
            [
                ([-3.89568333e-9, 0.050866805], [0.00321003958, 0.0619882829]),
                ([-0.000643350591, 0.842015386], [0.00395416142, 0.0612051152]),
                ([0.0229255259, -3.98381472], [0.00333173154, 0.0617047362]),
                ([-0.00234098732, 0.435655773], [0.00288355071, 0.062049821]),
                ([-0.0147347394, 2.67534041], [0.00285843131, 0.0619953945]),
                ([-0.0346480571, 7.43505049], [0.00325497589, 0.0615332983]),
            ],
        )

    def test_adapter_moments(self):
        # Flash final up projection, first two entries of B on GB10.
        self.check_updates(
            True,
            [0, 0],
            [
                ([-0.000838153879, -0.000860618078], [0.00099998794, 0.00099998829]),
                ([-0.0017141758, -0.00120067957], [0.00196275837, 0.00199512905]),
                ([2.36236956e-5, -0.000526156626], [0.00269901124, 0.00293419068]),
            ],
        )
