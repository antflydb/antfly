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

import json
from pathlib import Path
import tempfile
import unittest

import torch
from torch.nn import functional as F
from safetensors.torch import load_file

from glide_vision_adapter import (
    CheckpointedLayer,
    Readout,
    VisionAdapter,
    install_adapters,
    publish,
    read_examples,
    snapshot,
    train,
    vision_modules,
)


class VisionAdapterTest(unittest.TestCase):
    def test_bf16_merged_projection_and_low_rank_gradients(self):
        base = torch.nn.Linear(5, 3, dtype=torch.bfloat16).requires_grad_(False)
        adapter = VisionAdapter(base, rank=2, alpha=3.0)
        with torch.no_grad():
            adapter.b.copy_(torch.tensor([[0.1, 0.2], [-0.3, 0.4], [0.5, -0.6]]))
        x = torch.linspace(-1, 1, 20, dtype=torch.bfloat16).reshape(4, 5)
        seed = torch.linspace(-0.2, 0.6, 12, dtype=torch.float32).reshape(4, 3)
        actual = adapter(x)
        (actual.float() * seed).sum().backward()

        # Get a dense weight cotangent independently of the adapter's autograd graph.
        a, b = adapter.a.detach(), adapter.b.detach()
        effective = (base.weight.float() + 1.5 * (b @ a)).bfloat16().requires_grad_()
        expected = F.linear(x, effective, base.bias)
        (expected.float() * seed).sum().backward()
        torch.testing.assert_close(actual, expected, rtol=0, atol=0)
        torch.testing.assert_close(adapter.a.grad, 1.5 * b.T @ effective.grad.float())
        torch.testing.assert_close(adapter.b.grad, 1.5 * effective.grad.float() @ a.T)
        self.assertGreater(float(adapter.b.grad.abs().max()), 0)
        self.assertIsNone(base.weight.grad)

    def test_captured_image_cotangents_sum_over_mixed_batch_and_replay_adamw(self):
        base = torch.nn.Linear(4, 3, bias=False, dtype=torch.bfloat16).requires_grad_(
            False
        )
        adapter = VisionAdapter(base, rank=2, alpha=3)
        adapter.capture_gradient = True
        with torch.no_grad():
            adapter.b.copy_(torch.tensor([[0.1, 0.2], [-0.3, 0.4], [0.5, -0.6]]))
        a, b = (p.detach().clone().requires_grad_() for p in (adapter.a, adapter.b))
        optimizer = torch.optim.AdamW([adapter.a, adapter.b], lr=0.001, weight_decay=0)
        reference = torch.optim.AdamW([a, b], lr=0.001, weight_decay=0)
        image_rows = torch.linspace(-1, 1, 8, dtype=torch.bfloat16).reshape(2, 1, 4)
        # Both image rows and the independent text-only row count in the mean.
        expected_dw = torch.zeros_like(base.weight, dtype=torch.float32)
        dense = (
            (base.weight.float() + adapter.scale * (b @ a))
            .detach()
            .bfloat16()
            .requires_grad_()
        )
        for row, label in zip(image_rows, [0, 2], strict=True):
            (
                F.cross_entropy(adapter(row).float(), torch.tensor([label])) / 3
            ).backward()
            dense.grad = None
            (
                F.cross_entropy(F.linear(row, dense).float(), torch.tensor([label])) / 3
            ).backward()
            expected_dw += dense.grad.float()
        a.grad = adapter.scale * (b.detach().T @ expected_dw)
        b.grad = adapter.scale * (expected_dw @ a.detach().T)
        torch.testing.assert_close(adapter.a.grad, a.grad)
        torch.testing.assert_close(adapter.b.grad, b.grad)
        optimizer.step()
        reference.step()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "step.safetensors"
            snapshot(path, {"projection.weight": adapter}, gradients=True)
            state = load_file(path)
            torch.testing.assert_close(
                state["grad.projection.weight"], expected_dw, rtol=0, atol=0
            )
            torch.testing.assert_close(state["projection.weight.lora_A"], a)
            torch.testing.assert_close(state["projection.weight.lora_B"], b)
            adapter.dense_gradient = None
            adapter.a.grad.zero_()
            adapter.b.grad.zero_()
            snapshot(path, {"projection.weight": adapter}, gradients=True)
            self.assertEqual(
                load_file(path)["grad.projection.weight"].count_nonzero().item(), 0
            )

    def test_selected_blocks_and_modules_export_their_gradients(self):
        def linear(inputs, outputs):
            return torch.nn.Linear(
                inputs, outputs, dtype=torch.bfloat16
            ).requires_grad_(False)

        class Block(torch.nn.Module):
            def __init__(self):
                super().__init__()
                self.attn, self.mlp = torch.nn.Module(), torch.nn.Module()
                self.attn.qkv, self.attn.proj = linear(4, 12), linear(4, 4)
                self.mlp.linear_fc1, self.mlp.linear_fc2 = linear(4, 6), linear(6, 4)

            def forward(self, hidden):
                hidden = hidden + self.attn.proj(
                    self.attn.qkv(hidden).reshape(-1, 3, 4).sum(1)
                )
                return hidden + self.mlp.linear_fc2(self.mlp.linear_fc1(hidden))

        class Visual(torch.nn.Module):
            def __init__(self):
                super().__init__()
                self.blocks = torch.nn.ModuleList([Block() for _ in range(3)])
                self.merger = torch.nn.Module()
                self.merger.linear_fc1, self.merger.linear_fc2 = (
                    linear(4, 4),
                    linear(4, 5),
                )

            def forward(self, hidden):
                for block in self.blocks:
                    hidden = CheckpointedLayer(block)(hidden)
                return self.merger.linear_fc2(self.merger.linear_fc1(hidden))

        every = vision_modules(
            {
                "vision_modules": [
                    "merger.linear_fc2",
                    "attn.qkv",
                    "mlp.linear_fc1",
                    "attn.proj",
                    "merger.linear_fc1",
                    "mlp.linear_fc2",
                ]
            }
        )
        cases = (
            ("last", ["mlp.linear_fc2"], ["blocks.2.mlp.linear_fc2"]),
            (
                "all",
                ["mlp.linear_fc2"],
                [f"blocks.{i}.mlp.linear_fc2" for i in range(3)],
            ),
            ("last", ["merger.linear_fc1"], ["merger.linear_fc1"]),
            (
                "all",
                every,
                [f"blocks.{i}.{name}" for i in range(3) for name in every[:4]]
                + every[4:],
            ),
        )
        self.assertEqual(vision_modules({}), ["mlp.linear_fc2"])
        self.assertEqual(
            every[:2] + every[4:],
            ["attn.qkv", "attn.proj", "merger.linear_fc1", "merger.linear_fc2"],
        )
        for invalid in (["mlp"], ["attn.qkv", "attn.qkv"], "attn.qkv"):
            with self.assertRaisesRegex(ValueError, "vision_modules"):
                vision_modules({"vision_modules": invalid})
        for scope, modules, paths in cases:
            visual = Visual()
            adapters = install_adapters(
                visual, scope, modules, rank=2, alpha=3, capture=True
            )
            expected = [f"model.visual.{path}.weight" for path in paths]
            self.assertEqual(list(adapters), expected)
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "snapshot.safetensors"
                snapshot(path, adapters)
                names = {
                    f"{target}.lora_{suffix}" for target in expected for suffix in "AB"
                }
                self.assertEqual(set(load_file(path)), names)
                hidden = visual(
                    torch.linspace(-1, 1, 8, dtype=torch.bfloat16).reshape(2, 4)
                )
                hidden.float().square().mean().backward()
                snapshot(path, adapters, gradients=True)
                state = load_file(path)
                for target in expected:
                    self.assertGreater(state["grad." + target].norm().item(), 0)
                    grad_b = state[f"grad.{target}.lora_B"]
                    self.assertGreater(grad_b.norm().item(), 0)
                    expected_b = adapters[target].scale * (
                        state["grad." + target] @ state[f"{target}.lora_A"].T
                    )
                    torch.testing.assert_close(grad_b, expected_b)

    def test_readout_scores_bf16_hidden_states_with_stored_fp32_weights(self):
        weight = torch.tensor([[1.0001, -2.0], [0.5, 3.0001]])
        hidden = torch.tensor([[0.3, 0.7]], dtype=torch.bfloat16)
        logits = Readout(weight)(hidden)
        self.assertEqual(logits.dtype, torch.float32)
        torch.testing.assert_close(logits, hidden.float() @ weight.T, rtol=0, atol=0)
        self.assertFalse(
            torch.equal(logits, F.linear(hidden, weight.bfloat16()).float())
        )

    def test_jsonl_paths_and_label_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            row = {
                "instruction": "Pick",
                "image_paths": ["one.png", str(root / "two.png")],
                "options": [
                    {"key": "a", "description": "First"},
                    {"key": "b", "description": "Last"},
                ],
                "target": 1,
            }
            path = root / "train.jsonl"
            path.write_text(json.dumps(row))
            (sample,) = read_examples(path)
            self.assertEqual(sample.paths, (root / "one.png", root / "two.png"))
            self.assertEqual(sample.text, "")
            # The native trainer separates rows at CR and LF only.
            row["text"] = "First\u2028second\u0085third"
            line = json.dumps(row, ensure_ascii=False)
            path.write_text(f"{line}\r\n\n{line}\n", encoding="utf-8")
            first, second = read_examples(path)
            self.assertEqual(first.text, row["text"])
            self.assertEqual(second, first)
            row["options"][1]["key"] = "a"
            path.write_text(json.dumps(row))
            with self.assertRaisesRegex(ValueError, "invalid option"):
                read_examples(path)
            with self.assertRaisesRegex(ValueError, "local GLiDE checkpoint"):
                train(
                    {
                        "target": "vision",
                        "method": "lora",
                        "model_dir": str(root / "missing"),
                    }
                )

    def test_publish_preserves_concurrently_created_empty_destination(self):
        with tempfile.TemporaryDirectory() as tmp:
            source, target = Path(tmp) / "stage", Path(tmp) / "out"
            source.mkdir()
            target.mkdir()
            (source / "report.json").write_text("{}")
            with self.assertRaises(FileExistsError):
                publish(source, target)
            self.assertFalse((target / "report.json").exists())
            self.assertTrue((source / "report.json").exists())


if __name__ == "__main__":
    unittest.main()
