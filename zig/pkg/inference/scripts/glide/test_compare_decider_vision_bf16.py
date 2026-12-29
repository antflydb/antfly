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
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import torch
from safetensors.torch import load_file, save_file

import compare_decider_vision_bf16 as bf
from check_vision_training import check_local_updates


class PublisherVisionTraining(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_decoder_checkpointing_is_optional_and_on_by_default(self):
        from torch.utils.checkpoint import checkpoint

        for enabled in (True, False):
            block = SimpleNamespace(forward=torch.sin)
            model = SimpleNamespace(
                device=torch.device("cuda:0"),
                backbone=SimpleNamespace(
                    language_model=SimpleNamespace(layers=[block])
                ),
            )
            module = SimpleNamespace(Decider=lambda *args, **kwargs: model)
            job = dict(
                method="lora",
                target="vision",
                model_dir=self.root,
                output_dir=self.root / str(enabled),
            )
            with (
                self.subTest(enabled=enabled),
                patch.dict("sys.modules", {"pplx_decider.model": module}),
                patch.object(bf, "_reference_steps") as train,
            ):
                if enabled:
                    bf._replay(job, None)
                    self.assertIs(block.forward.func, checkpoint)
                    self.assertEqual(block.forward.args, (torch.sin,))
                    self.assertFalse(block.forward.keywords["use_reentrant"])
                else:
                    bf._replay(job, None, checkpoint_decoder=False)
                    self.assertIs(block.forward, torch.sin)
                train.assert_called_once()

    def test_comparison_requires_native_capture_and_preserves_weights(self):
        job = dict(output_dir=self.root)
        report = dict(
            trainer="zig",
            target="vision",
            updates=1,
            rank=1,
            alpha=1,
            target_weights=["a"],
            step_nll=[0.25],
        )
        (self.root / "report.json").write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError, "capture_trajectory"):
            bf.compare(job)
        weights = self.root / "adapter_model.safetensors"
        save_file({"a": torch.ones(1)}, weights)
        save_file({"a": torch.zeros(1)}, self.root / "initial.safetensors")
        before = weights.read_bytes()
        with patch.object(
            bf,
            "_replay",
            return_value=(dict(report, step_nll=[0.5]), {"a": torch.zeros(1)}),
        ):
            result = bf.compare(job)
        self.assertEqual(result["max_abs_weight_error"], 1)
        self.assertEqual(result["max_abs_step_nll_error"], 0.25)
        self.assertEqual(weights.read_bytes(), before)

    def test_targets(self):
        self.assertEqual(bf.targets({}, 2), ["visual.blocks.1.mlp.linear_fc2.weight"])
        job = dict(
            vision_layers="all", vision_modules=["merger.linear_fc1", "attn.qkv"]
        )
        self.assertEqual(
            bf.targets(job, 2),
            [
                "visual.blocks.0.attn.qkv.weight",
                "visual.blocks.1.attn.qkv.weight",
                "visual.merger.linear_fc1.weight",
            ],
        )
        for names in [["norm"], ["attn.qkv"] * 2]:
            with self.assertRaises(ValueError):
                bf.targets(dict(vision_modules=names), 2)

    def test_batches_keep_siblings_and_partial_last_batch(self):
        rows = [dict(questions=[0]), dict(questions=[1, 2, 3, 4])]
        self.assertEqual(
            list(bf.batches(rows, list(range(5)), 2)),
            [
                [(rows[0], 0, [0]), (rows[1], 0, [1])],
                [(rows[1], 1, [2, 3])],
                [(rows[1], 3, [4])],
            ],
        )

    def test_reject_mismatched_initial(self):
        base = {"w": torch.eye(2, dtype=torch.bfloat16)}
        path = self.root / "initial.safetensors"
        for tensor in [
            torch.ones(2, 1),
            torch.zeros(1, 2),
            torch.zeros(2, 1, dtype=torch.float16),
        ]:
            save_file({"w.lora_A": torch.ones(1, 2), "w.lora_B": tensor}, path)
            with self.assertRaises(ValueError):
                bf.initialize(base, 1, path)

    def test_input_identity_includes_grid_and_pixels(self):
        chunk = SimpleNamespace(
            input_ids=torch.tensor([1, 2]),
            image_grid_thw=torch.tensor([[1, 2, 4]]),
            pixel_values=torch.ones(8, 4, dtype=torch.bfloat16),
        )
        original = bf.input_id(chunk)
        for key in ("input_ids", "image_grid_thw", "pixel_values"):
            with self.subTest(key=key):
                modified = SimpleNamespace(**vars(chunk))
                setattr(modified, key, getattr(chunk, key) + 1)
                self.assertNotEqual(bf.input_id(modified), original)

    def test_reject_lost_markers_and_collapsed_options(self):
        option = dict(key="same", description="same")
        row = dict(questions=[dict(instruction="Pick", options=[option, option])])
        for markers, counts in [([], [2]), ([1], [1])]:
            chunk = SimpleNamespace(markers=markers, counts=counts)
            with self.assertRaisesRegex(ValueError, "encoding changed"):
                bf.encode(SimpleNamespace(encode=lambda req: chunk), row, "rows.jsonl")

    def test_accumulate_bf16_before_differentiating_factors(self):
        base = {"w": torch.eye(2, dtype=torch.bfloat16)}
        factors = bf.initialize(base, 1, None)
        delta, params = bf.projections(base, factors, 2)
        with self.assertRaisesRegex(ValueError, "Disconnected"):
            bf.factor_backward(delta, params, True)
        for value in (1, 1 / 256, -1):
            (params["w"].float() * value).sum().backward()
        grads = bf.factor_backward(delta, params, True)
        # The second add rounds to 1 in BF16, so both adjoints vanish.
        self.assertFalse(grads["w"].count_nonzero())
        self.assertFalse(factors["w.lora_B"].grad.count_nonzero())
        self.assertTrue(torch.equal(base["w"], torch.eye(2, dtype=torch.bfloat16)))

    def test_split_replay_text_step_and_fresh_evaluation(self):
        name = bf.targets({}, 1)[0]
        weight = torch.eye(2, dtype=torch.bfloat16)

        def encode(req):
            n = len(req["questions"])
            return SimpleNamespace(
                input_ids=torch.tensor([len(req["state"])]),
                counts=[2] * n,
                markers=list(range(n)),
                image_grid_thw=None,
                pixel_values=torch.ones(1, 2, dtype=torch.bfloat16)
                if "images" in req
                else None,
            )

        model = SimpleNamespace(
            device=torch.device("cuda:0"),
            encoder=SimpleNamespace(encode=encode),
            temperature=1.0,
            backbone=SimpleNamespace(
                visual=SimpleNamespace(blocks=[None]), get_parameter=lambda key: weight
            ),
        )
        (self.root / "joint_config.json").write_text("{}")
        path = self.root / "rows.jsonl"
        q = dict(
            target=1,
            instruction="Select",
            options=[dict(key=k, description=k) for k in "XY"],
        )
        rows = [dict(questions=[q] * 3, image_paths=["a.png"]), dict(questions=[q] * 3)]
        path.write_text("".join(json.dumps(r) + "\n" for r in rows))
        job = dict(
            model_dir=self.root,
            train_file=path,
            eval_file=path,
            capture_trajectory=True,
            rank=1,
            alpha=2,
            batch_size=2,
            epochs=1,
            learning_rate=0.1,
        )

        def mock_forward(model, params, row, path):
            scores = (
                params[name][0].double() if row.get("image_paths") else torch.zeros(2)
            )
            return torch.nn.functional.pad(scores, (0, 253)).repeat(
                len(row["questions"]), 1
            )

        with self.assertRaisesRegex(ValueError, "Overlapping"):
            bf._reference_steps(job, model, None)
        job["eval_file"] = self.root / "eval.jsonl"
        job["eval_file"].write_text(
            "".join(json.dumps(dict(r, text="eval")) + "\n" for r in rows)
        )
        with (
            patch.object(bf, "forward", mock_forward),
            patch.object(torch.cuda, "synchronize") as sync,
            patch.object(torch.cuda, "max_memory_allocated", return_value=2048),
            patch.object(bf, "time") as clock,
            patch("builtins.print") as output,
        ):
            clock.monotonic_ns.side_effect = [25, 120]

            def capture(key, tensors):
                save_file(tensors, self.root / f"{key}.safetensors")

            report, factors = bf._reference_steps(
                job, model, None, timed=True, observe=capture
            )
            capture("adapter_model", factors)
            self.assertEqual(sync.call_count, 2)
            sync.assert_called_with(model.device)
            output.assert_called_once_with(
                "training_window updates=3 elapsed_ns=95 peak_bytes=2048", flush=True
            )
        self.assertEqual(report["updates"], 3)
        self.assertEqual(report["trainer"], "publisher_torch_bf16")
        self.assertEqual(
            load_file(self.root / "eval_logits.safetensors")["logits"].shape, (6, 255)
        )
        self.assertFalse(
            load_file(self.root / "step-3.safetensors")["grad." + name].count_nonzero()
        )
        check_local_updates(job, report, self.root, 2)

    def test_reject_native_only_modes(self):
        for extra in [
            dict(vision_eval="inference"),
            dict(vision_precision="bf16"),
            dict(vision_cache_mib=1),
            dict(batch_size=0),
        ]:
            with self.assertRaises(ValueError):
                bf._replay(dict(method="lora", target="vision", **extra), None)

    def test_glide_rows_share_decider_supervision_and_retain_image_order(self):
        path = self.root / "rows.jsonl"
        (self.root / "joint_config.json").touch()
        job = {"model_dir": str(self.root), "train_file": str(path)}
        q = {
            "instruction": "Pick a label",
            "options": [{"key": k, "description": k} for k in ("a", "b")],
            "target": 0,
        }
        state = {"text": "a\u2028b", "image_paths": ["2.png", "1.png"]}
        flat, joint = dict(state, **q), dict(state, questions=[q])
        path.write_text(json.dumps(flat, ensure_ascii=False))
        rows, labels = bf.supervised_rows(job, "train")
        self.assertEqual(rows, [joint])
        self.assertEqual(labels, [{"options": q["options"], "target": 0}])
        path.write_text(json.dumps(joint))
        self.assertEqual((rows, labels), bf.supervised_rows(job, "train"))

    def test_invalid_gold_labels_are_not_used_as_tensor_indices(self):
        path = self.root / "rows.jsonl"
        for target in (-1, 2, False, 1.5):
            path.write_text(
                json.dumps({"questions": [{"options": ["A", "B"], "target": target}]})
            )
            with self.assertRaisesRegex(ValueError, "target"):
                bf.supervised_rows({"train_file": path}, "train")
