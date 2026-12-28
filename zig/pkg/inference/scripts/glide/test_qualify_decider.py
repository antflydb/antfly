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

"""Regression checks for the Decider qualification fixtures and reload gates."""

import base64
import contextlib
import importlib.util
import io
import json
import math
import sys
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import patch

import qualify_decider as qual


class QualificationTest(unittest.TestCase):
    def setUp(self):
        home = tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        self.root = Path(home.name)

    def prepare(
        self,
        teacher=None,
        rate=None,
        images=False,
        vision=False,
        vision_eval=None,
        vision_precision=None,
    ):
        args = Namespace(
            model=self.root,
            output=self.root / "job",
            teacher=teacher,
            images=images,
            vision=vision,
            vision_eval=vision_eval,
            vision_precision=vision_precision,
            feature_batch_rows=None,
            method="lora",
            epochs=2,
            timing=False,
            learning_rate=rate,
        )
        with contextlib.redirect_stdout(io.StringIO()):
            qual.prepare(args)
        return json.loads((args.output / "job.json").read_text())

    def test_native_vision_precision(self):
        with self.assertRaisesRegex(ValueError, "requires --vision"):
            self.prepare(vision_precision="bf16")
        with self.assertRaisesRegex(ValueError, "training evaluation"):
            self.prepare(
                images=True,
                vision=True,
                vision_precision="bf16",
                vision_eval="inference",
            )
        job = self.prepare(images=True, vision=True, vision_precision="bf16")
        self.assertEqual(job["vision_precision"], "bf16")
        report = {"projection_math": "bf16", "readout_dtype": "bf16"}
        qual.check_vision_mode(job, report)
        for bad in (
            dict(projection_math="f32"),
            dict(readout_dtype="f32"),
            dict(trainer="publisher_torch_bf16"),
        ):
            with self.assertRaisesRegex(ValueError, "precision differs"):
                qual.check_vision_mode(job, report | bad)
        with self.assertRaisesRegex(ValueError, "precision differs"):
            qual.check_vision_mode(dict(job, vision_precision="default"), report)

    def test_inference_validation_requires_vision(self):
        with self.assertRaisesRegex(ValueError, "requires --vision"):
            self.prepare(vision_eval="inference")
        job = self.prepare(images=True, vision=True, vision_eval="inference")
        self.assertEqual(job["vision_eval"], "inference")
        with self.assertRaisesRegex(ValueError, "mode differs"):
            list(qual.expected_decisions(job, {"vision_eval": "training"}))

    def test_routing_splits_and_fresh_output(self):
        job = self.prepare()
        train, evaluation = (
            qual.records(job[key]) for key in ("train_file", "eval_file")
        )
        self.assertEqual((len(train), len(evaluation)), (24, 12))
        self.assertTrue(
            {r["text"] for r in train}.isdisjoint(r["text"] for r in evaluation)
        )
        self.assertTrue(all(len(r["questions"]) == 1 for r in train + evaluation))
        with self.assertRaises(FileExistsError):
            self.prepare()

    def test_flat_glide_teacher_alignment_and_mixed_schema(self):
        split = self.root / "legacy.jsonl"
        for name in ("b.png", "a.png"):
            (self.root / name).touch()
        row = {
            "image_paths": ["b.png", "a.png"],
            "instruction": "Which comes first?",
            "options": [{"key": k, "description": k} for k in ("b", "a")],
            "target": 0,
        }
        split.write_text(json.dumps(row))
        question = {k: v for k, v in row.items() if k != "image_paths"}
        result = {
            "text": "",
            "image_paths": [str(self.root / name) for name in row["image_paths"]],
            "questions": [dict(question, kind="choice", teacher_probs=[0.8, 0.2])],
        }
        self.assertEqual(
            list(qual.teacher_decisions(split, [result])), [(question, [0.8, 0.2])]
        )
        with self.assertRaisesRegex(ValueError, "Mixed"):
            qual.normalize_record(dict(row, questions=[question]))
        with self.assertRaisesRegex(ValueError, "Expected"):
            qual.normalize_record(dict(row, extra=True))

    def test_learning_rate_control(self):
        with self.assertRaisesRegex(ValueError, "learning rate"):
            self.prepare(rate=math.inf)
        self.assertEqual(self.prepare(rate=0.0001)["learning_rate"], 0.0001)

    def test_vision_requires_image_fixture(self):
        with self.assertRaisesRegex(ValueError, "lora and --images"):
            self.prepare(vision=True)
        self.assertEqual(self.prepare(images=True, vision=True)["target"], "vision")

    @unittest.skipUnless(importlib.util.find_spec("PIL"), "Pillow unavailable")
    def test_learning_fixture_is_balanced_image_only_and_disjoint(self):
        from measure_decider_vision import prepare

        job = json.loads(prepare(self.root, self.root / "tiles", 256, True).read_text())
        self.assertTrue(job["capture_trajectory"])
        self.assertNotIn("vision_cache_mib", job)
        self.assertNotIn("vision_train_metrics", job)
        timed = json.loads(
            prepare(
                self.root,
                self.root / "timed",
                256,
                True,
                cache_mib=512,
                timed=True,
                train_metrics=False,
            ).read_text()
        )
        self.assertFalse(timed["capture_trajectory"])
        self.assertFalse(timed["vision_train_metrics"])
        self.assertEqual(timed["vision_cache_mib"], 512)
        for field in ("rank", "alpha", "batch_size", "learning_rate", "epochs"):
            self.assertEqual(job[field], timed[field])
        for split in ("train_file", "eval_file"):
            self.assertEqual(
                Path(job[split]).read_bytes(), Path(timed[split]).read_bytes()
            )
        with self.assertRaises(ValueError):
            prepare(self.root, self.root / "bad", 256, False, timed=True)
        paths = set()
        for split, count in (("train", 8), ("eval", 12)):
            path = Path(job[split + "_file"])
            rows = qual.records(path)
            self.assertEqual(len(rows), count)
            for a, b in zip(rows[::2], rows[1::2], strict=True):
                self.assertEqual(
                    {a["questions"][0]["target"], b["questions"][0]["target"]}, {0, 1}
                )
            for row in rows:
                self.assertNotIn("text", row)
                paths.add((path.parent / row["image_paths"][0]).read_bytes())
        self.assertEqual(len(paths), 20)
        with self.assertRaises(ValueError):
            prepare(self.root, self.root / "bad", 257, False)

    def vision_run_pair(self):
        run = self.root / "run"
        ref = self.root / "reference"
        report = dict(
            projection_math="f32",
            target="vision",
            target_weights=["w"],
            rank=2,
            alpha=4,
            updates=1,
            step_nll=[0.5],
            initial_train={},
            final_train={},
            initial_eval={},
            final_eval={},
        )
        for path in (ref, run):
            path.mkdir()
            (path / "report.json").write_text(json.dumps(report))
            (path / "adapter_model.safetensors").write_bytes(b"adapter")
        return run, ref, report

    def test_cache_comparison_requires_complete_identical_fp32_states(self):
        from measure_decider_vision import compare_eval_modes, compare_fp32

        run, ref, report = self.vision_run_pair()
        self.assertEqual(compare_fp32(run, ref, capture=False), 1)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            compare_fp32(run, ref)
        for path in (ref, run):
            for name in ("initial", "eval_logits", "step-1"):
                (path / (name + ".safetensors")).write_bytes(b"abc")
        self.assertEqual(compare_fp32(run, ref), 4)
        with self.assertRaisesRegex(ValueError, "Expected inference"):
            compare_eval_modes(run, ref)
        inference = dict(report, vision_eval="inference", final_eval={"correct": 1})
        (run / "report.json").write_text(json.dumps(inference))
        (run / "eval_logits.safetensors").write_bytes(b"def")
        self.assertEqual(compare_eval_modes(run, ref), 3)
        with self.assertRaisesRegex(ValueError, "evaluation modes"):
            compare_fp32(run, ref)
        (run / "step-1.safetensors").write_bytes(b"xyz")
        with self.assertRaisesRegex(ValueError, "step-1"):
            compare_eval_modes(run, ref)
        (run / "report.json").write_text(json.dumps(report))
        (run / "eval_logits.safetensors").write_bytes(b"abc")
        with self.assertRaisesRegex(ValueError, "step-1"):
            compare_fp32(run, ref)
        report["step_nll"][0] += 1e-10
        (run / "report.json").write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError, "step_nll"):
            compare_fp32(run, ref)

    def test_delta_dispatch_evidence(self):
        from measure_decider_vision import delta_counters

        counts = dict(
            delta_tensor_scans=4, delta_tensor_backwards=3, delta_tensor_tape_hits=2
        )
        report = dict(counts, bf16_decoder=True)
        self.assertEqual(delta_counters(report, require=True), counts)
        self.assertEqual(delta_counters({}), {})
        with self.assertRaisesRegex(ValueError, "No tensor delta"):
            delta_counters({}, require=True)
        for invalid in (
            dict(delta_tensor_scans=1),
            dict(report, delta_tensor_backwards=True),
            dict(report, delta_tensor_tape_hits=-1),
            dict(report, delta_tensor_tape_hits=4),
            dict(report, delta_tensor_backwards=5),
            dict(report, bf16_decoder=False),
        ):
            with self.assertRaises(ValueError):
                delta_counters(invalid)

    def test_bf16_cache_requires_both_precision_flags_and_matching_steps(self):
        from measure_decider_vision import compare_bf16, compare_fp32

        run, ref, report = self.vision_run_pair()
        for path in (ref, run):
            for name in ("initial", "eval_logits", "step-1"):
                (path / (name + ".safetensors")).write_bytes(b"abc")
        (run / "step-1.safetensors").write_bytes(b"xyz")
        bf16 = dict(report, projection_math="bf16", bf16_vision=True, bf16_decoder=True)
        (run / "report.json").write_text(json.dumps(dict(bf16, vision_cache_mib=64)))
        with self.assertRaisesRegex(ValueError, "BF16 vision reference"):
            compare_bf16(run, ref)
        (ref / "report.json").write_text(json.dumps(bf16))
        with self.assertRaisesRegex(ValueError, "BF16 mismatch in step-1"):
            compare_bf16(run, ref)
        (run / "step-1.safetensors").write_bytes(b"abc")
        self.assertEqual(compare_bf16(run, ref), 4)
        tiled = dict(
            bf16, delta_tensor_scans=2, delta_tensor_backwards=1, delta_tensor_tape_hits=1
        )
        (ref / "report.json").write_text(json.dumps(tiled))
        with self.assertRaisesRegex(ValueError, "Different tensor delta"):
            compare_bf16(run, ref)
        (ref / "report.json").write_text(json.dumps(bf16))
        with self.assertRaisesRegex(ValueError, "FP32 vision reference"):
            compare_fp32(run, ref)
        (ref / "report.json").write_text(json.dumps(dict(bf16, bf16_decoder=False)))
        with self.assertRaisesRegex(ValueError, "BF16 vision and decoder"):
            compare_bf16(run, ref)

    @unittest.skipUnless(sys.platform == "linux", "Linux mincore")
    def test_checkpoint_residency_counts_each_shard_tail(self):
        import mmap
        from measure_decider_vision import checkpoint_residency

        self.assertEqual(checkpoint_residency(self.root), {})
        for n in (1, 2):
            path = self.root / f"model-{n:05d}-of-00002.safetensors"
            path.write_bytes(b"x" * (mmap.PAGESIZE + 1))
        snapshot = checkpoint_residency(self.root)
        self.assertEqual(snapshot["page_bytes"], mmap.PAGESIZE)
        self.assertEqual(snapshot["checkpoint_pages"], 4)
        self.assertTrue(0 <= snapshot["resident_pages"] <= 4)
        def query(_address, _length, flags):
            flags[:] = [254, 255]
            return 0

        with patch("ctypes.CDLL") as library:
            mincore = library.return_value.mincore
            mincore.side_effect = query
            self.assertEqual(checkpoint_residency(self.root)["resident_pages"], 2)
            mincore.side_effect = None
            mincore.return_value = -1
            self.assertEqual(checkpoint_residency(self.root), {})
        (self.root / "model.safetensors").write_bytes(b"x")
        self.assertEqual(checkpoint_residency(self.root), {})

    def test_model_load_times_are_scoped_to_one_cuda_load(self):
        from measure_decider_vision import model_load_times

        prefix = "info: inference_model_load backend=cuda phase="
        total = prefix + "total elapsed_ms=5\n"
        self.assertEqual(model_load_times(""), {})
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            model_load_times(total * 2)
        with self.assertRaisesRegex(ValueError, "exceeded"):
            model_load_times(prefix + "weight_upload weights=7 elapsed_ms=6\n" + total)

    def test_memory_profile_keeps_cuda_ledger_and_process_peak_separate(self):
        from unittest.mock import MagicMock
        from measure_decider_vision import measure

        job = self.root / "job.json"
        job.write_text(json.dumps({"output_dir": str(self.root)}))
        report = self.root / "report.json"
        dispatch = dict(
            delta_tensor_scans=3, delta_tensor_backwards=2, delta_tensor_tape_hits=1
        )
        report.write_text(
            json.dumps(
                dict(
                    updates=1,
                    decoder_replay_checkpoint_peak_bytes=4,
                    vision_frozen_bytes=0,
                    bf16_decoder=True,
                    **dispatch,
                )
            )
        )
        gpu = MagicMock()
        gpu.nvmlDeviceGetComputeRunningProcesses.return_value = [
            Namespace(pid=123, usedGpuMemory=10),
            Namespace(pid=789, usedGpuMemory=999),
        ]
        child = MagicMock()
        child.pid = 123
        child.poll.side_effect = [None, 0]
        child.wait.return_value = 0

        def launch(cmd, **kwargs):
            self.assertEqual(kwargs["env"]["ANTFLY_TRAIN_WINDOW"], "1")
            print(
                "info: inference_model_load backend=cuda phase=weight_upload "
                "weights=3 elapsed_ms=4\n"
                "info: inference_model_load backend=cuda phase=total elapsed_ms=7\n"
                "training_window updates=1 elapsed_ns=100 peak_bytes=8",
                file=kwargs["stdout"],
            )
            manager = MagicMock()
            manager.__enter__.return_value = child
            return manager

        with (
            patch.dict("sys.modules", {"pynvml": gpu}),
            patch("measure_decider_vision.subprocess.Popen", launch),
        ):
            result = measure("train", job, 0)
        self.assertEqual(result["model_load_ms"], {"weight_upload": 4, "total": 7})
        self.assertEqual(result["cuda_peak_bytes"], 8)
        self.assertGreater(result["wall_ns"], 0)
        self.assertEqual(result["vision_frozen_bytes"], 0)
        self.assertEqual(result["decoder_replay_checkpoint_peak_bytes"], 4)
        self.assertEqual({k: result[k] for k in dispatch}, dispatch)
        self.assertEqual(result["nvml_peak_bytes"], 10)
        self.assertEqual(result["nvml_samples"], 1)
        gpu.nvmlShutdown.assert_called_once()

        def measure_without_training_scores(data):
            (self.root / "train.log").unlink()
            report.write_text(json.dumps(data))
            with patch("measure_decider_vision.subprocess.Popen", launch):
                return measure("train", job)

        original = job.read_text()
        job.write_text(json.dumps(dict(json.loads(original), vision_train_metrics=False)))
        skipped = dict(
            updates=1,
            training_metrics="disabled",
            initial_train=None,
            final_train=None,
            initial_eval={},
            final_eval={},
            step_nll=[0.5],
        )
        result = measure_without_training_scores(skipped)
        self.assertEqual(result["training_metrics"], "disabled")
        for key in skipped.keys() - {"updates"}:
            incomplete = skipped.copy()
            del incomplete[key]
            with self.assertRaisesRegex(ValueError, "training metrics disabled"):
                measure_without_training_scores(incomplete)
        job.write_text(original)

        (self.root / "train.log").unlink()
        report.write_text('{"updates":1,"decoder_replay_checkpoint_peak_bytes":268435457}')
        with (
            patch("measure_decider_vision.subprocess.Popen", launch),
            self.assertRaisesRegex(ValueError, "replay workspace"),
        ):
            measure("train", job)

        (self.root / "train.log").unlink()
        job.write_text(json.dumps({"output_dir": str(self.root), "vision_cache_mib": 1}))
        report.write_text(
            '{"updates":1,"vision_cache_mib":1,"vision_cache_peak_bytes":64,"vision_frozen_bytes":65}'
        )
        with (
            patch("measure_decider_vision.subprocess.Popen", launch),
            self.assertRaisesRegex(ValueError, "activation cache"),
        ):
            measure("train", job)

    @unittest.skipUnless(
        importlib.util.find_spec("torch") and importlib.util.find_spec("safetensors"),
        "reference dependencies unavailable",
    )
    def test_fp32_reference_replays_frozen_linears_without_rounding_cotangents(self):
        import torch
        from check_decider_vision import full_precision
        from safetensors.torch import save_file

        torch.manual_seed(11)
        trunk = torch.nn.Sequential()
        trunk.add_module(
            "layers", torch.nn.Sequential(torch.nn.Linear(3, 4), torch.nn.Linear(4, 2))
        )
        trunk.bfloat16().requires_grad_(False)
        model = Namespace(
            backbone=Namespace(visual=torch.nn.Identity(), language_model=trunk),
            readout=torch.nn.Linear(2, 2),
            device="cpu",
        )
        save_file({"weight": torch.eye(2)}, self.root / "readout.safetensors")
        full_precision(model, {"model_dir": self.root})
        x = torch.tensor([[2.0, 1.001, -1.0]], requires_grad=True)
        expected = x
        for layer in trunk.layers:
            self.assertEqual(layer.weight.dtype, torch.bfloat16)
            expected = torch.nn.functional.linear(
                expected, layer.weight.float(), layer.bias
            )
        y = trunk(x)
        torch.testing.assert_close(y, expected, rtol=0, atol=0)
        seed = torch.tensor([[1e-10, -2e-10]])
        torch.testing.assert_close(
            torch.autograd.grad(y, x, seed)[0],
            torch.autograd.grad(expected, x, seed)[0],
            rtol=0,
            atol=0,
        )

    @unittest.skipUnless(
        importlib.util.find_spec("torch") and importlib.util.find_spec("safetensors"),
        "reference dependencies unavailable",
    )
    def test_vision_reload_uses_final_logits_and_public_predicate_order(self):
        import torch
        from safetensors.torch import save_file

        job = self.prepare(images=True, vision=True)
        run = Path(job["output_dir"])
        run.mkdir()
        (self.root / "decision_config.json").write_text('{"temperature": 2}')
        split = self.root / "joint.jsonl"
        split.write_text(
            '{"questions":[{"kind":"noul","options":["true","false"]},{"options":["a","b"]}]}'
        )
        job["eval_file"] = str(split)
        report = {"target": "vision", "final_eval": {"rows": 2}}
        logits = torch.full((2, 255), 100.0)
        logits[:, :2] = torch.tensor([0.0, 2.0])
        save_file({"logits": logits}, run / "eval_logits.safetensors")
        first, second = qual.expected_decisions(job, report)
        self.assertEqual(first, second[::-1])
        self.assertAlmostEqual(first[0], 1 / (1 + math.exp(-1)))
        report["final_eval"]["rows"] = 3
        with self.assertRaisesRegex(ValueError, "vision evaluation"):
            list(qual.expected_decisions(job, report))

    def test_images_exercise_mixed_rows_two_images_and_multiple_markers(self):
        job = self.prepare(images=True)
        rows = qual.records(job["train_file"])
        self.assertEqual([len(row["questions"]) for row in rows], [2, 2, 2, 1])
        self.assertEqual(
            [len(row.get("image_paths", [])) for row in rows], [1, 0, 0, 2]
        )
        for row in rows + qual.records(job["eval_file"]):
            for path in row.get("image_paths", []):
                self.assertTrue((qual.FIXTURES / path).is_file())

    @unittest.skipUnless(
        all(
            importlib.util.find_spec(module)
            for module in ("PIL", "torch", "safetensors")
        ),
        "image reference dependencies unavailable",
    )
    def test_public_image_request_preserves_order_and_accepts_image_only_state(self):
        job = self.prepare(images=True)
        split = Path(job["train_file"])
        first, text, _, pair = qual.records(split)
        self.assertEqual(qual.public_request(text, split)["input"], text["text"])
        self.assertEqual(len(qual.public_request(first, split)["questions"]), 2)
        del pair["text"]
        request = qual.public_request(pair, split)
        parts = request["input"][0]["content"]
        self.assertEqual(len(parts), 2)
        for name, part in zip(pair["image_paths"], parts, strict=True):
            self.assertEqual(part["type"], "input_image")
            prefix, encoded = part["image_url"].split(",", 1)
            self.assertEqual(prefix, "data:image/png;base64")
            self.assertEqual(
                base64.b64decode(encoded), (split.parent / name).read_bytes()
            )

    @unittest.skipUnless(
        importlib.util.find_spec("torch") and importlib.util.find_spec("safetensors"),
        "reference dependencies unavailable",
    )
    def test_vision_reference_keeps_joint_prompt_across_batch_boundary(self):
        import torch
        from check_decider_vision import batch_gradient

        job = self.prepare(images=True, vision=True)
        (self.root / "joint_config.json").write_text("{}")
        image, text, *_ = qual.records(job["train_file"])
        split = self.root / "partial.jsonl"
        split.write_text("\n".join(map(json.dumps, [text, image])))
        job["train_file"] = str(split)
        seen = []

        def encode(request):
            seen.append(len(request["questions"]))
            return Namespace(markers=[1, 3], image="images" in request)

        def pad(chunks, pad_id):
            return {"present": torch.tensor(float(chunks[0].image))}

        class Backbone(torch.nn.Module):
            def __init__(self):
                super().__init__()
                self.visual = torch.nn.Linear(1, 2, bias=False)
                torch.nn.init.zeros_(self.visual.weight)

            def forward(self, present, use_cache):
                x = present * torch.arange(1, 5, dtype=torch.float32).view(1, 4, 1)
                return Namespace(last_hidden_state=self.visual(x))

        model = Namespace(
            encoder=Namespace(encode=encode, pad_id=0),
            backbone=Backbone(),
            device="cpu",
            readout=torch.nn.Identity(),
            temperature=1,
        )
        with patch.dict("sys.modules", {"pplx_decider.model": Namespace(left_pad=pad)}):
            loss, grads = batch_gradient(model, job, ["visual.weight"])
        # Two text labels and the first image label share the denominator.
        # Both image questions are encoded, but only marker 1 contributes.
        self.assertEqual(seen, [2, 2])
        self.assertAlmostEqual(loss, math.log(2))
        torch.testing.assert_close(
            grads["visual.weight"], torch.tensor([[-1 / 3], [1 / 3]])
        )
        with patch.dict("sys.modules", {"pplx_decider.model": Namespace(left_pad=pad)}):
            _, tail = batch_gradient(model, job, ["visual.weight"], step=2)
            _, repeated = batch_gradient(model, job, ["visual.weight"], step=3)
            _, text = batch_gradient(model, dict(job, batch_size=2), ["visual.weight"])
        torch.testing.assert_close(tail["visual.weight"], torch.tensor([[2.0], [-2.0]]))
        torch.testing.assert_close(repeated["visual.weight"], grads["visual.weight"])
        self.assertFalse(text["visual.weight"].count_nonzero())

    @unittest.skipUnless(
        importlib.util.find_spec("torch") and importlib.util.find_spec("safetensors"),
        "reference dependencies unavailable",
    )
    def test_vision_gradient_check_rejects_reversed_direction(self):
        import torch
        from safetensors.torch import save_file
        from check_decider_vision import GradientMismatch, compare

        target = "visual.blocks.23.mlp.linear_fc2.weight"
        grad = torch.ones(2, 3)
        save_file(
            {
                target + ".lora_A": torch.ones(1, 3),
                target + ".lora_B": torch.zeros(2, 1),
            },
            self.root / "initial.safetensors",
        )
        tensors = {
            "grad." + target: grad,
            "grad." + target + ".lora_A": torch.zeros(1, 3),
            "grad." + target + ".lora_B": torch.full((2, 1), 6.0),
        }
        save_file(tensors, self.root / "step-1.safetensors")
        report = {"step_nll": [0.5], "rank": 1, "alpha": 2}
        with contextlib.redirect_stdout(io.StringIO()):
            compare(self.root, report, 0.5, {target: grad})
            with self.assertRaisesRegex(GradientMismatch, "relative L2"):
                compare(self.root, report, 0.5, {target: -grad})
            with self.assertRaisesRegex(ValueError, "exactly zero") as exc:
                compare(self.root, report, 0.5, {target: torch.zeros_like(grad)})
            self.assertNotIsInstance(exc.exception, GradientMismatch)
            tensors["grad." + target + ".lora_B"].neg_()
            save_file(tensors, self.root / "step-1.safetensors")
            with self.assertRaisesRegex(ValueError, "relative L2"):
                compare(self.root, report, 0.5, {target: grad})

    @unittest.skipUnless(
        importlib.util.find_spec("torch") and importlib.util.find_spec("safetensors"),
        "publisher reference dependencies unavailable",
    )
    def test_capture_identity_includes_precision_and_image_bytes(self):
        from check_decider_publisher import identity, request

        job = self.prepare()
        for name in (
            "release-manifest.json",
            "config.json",
            "joint_config.json",
            "decision_config.json",
            "tokenizer.json",
            "readout.safetensors",
        ):
            (self.root / name).write_bytes(b"test")
        split = Path(job["train_file"])
        image = split.parent / "source.png"
        image.write_bytes(b"first")
        row = qual.records(split)[0]
        row["image_paths"] = [image.name]
        split.write_text(json.dumps(row))
        self.assertEqual(request(row, split)["images"], [str(image)])
        raw = identity(job)
        half = identity(job, "matched")
        quant = identity({**job, "method": "qlora"}, "matched")
        self.assertEqual(len({raw, half, quant}), 3)
        self.assertEqual(half, identity({**job, "method": "readout"}, "matched"))
        image.write_bytes(b"second")
        self.assertNotEqual(raw, identity(job))

    def test_teacher_materializes_default_kind_and_rebases_image_paths(self):
        rows = qual.records(qual.FIXTURES / "decider_images_train.jsonl")
        for row in rows:
            for question in row["questions"]:
                question.update(kind="choice", teacher_probs=[0.6, 0.4])
            if "image_paths" in row:
                row["image_paths"] = [
                    str((qual.FIXTURES / path).resolve()) for path in row["image_paths"]
                ]
        teacher = self.root / "teacher.jsonl"
        teacher.write_text("".join(json.dumps(r) + "\n" for r in rows))
        job = self.prepare(teacher, images=True)
        self.assertEqual(job["teacher_weight"], 0.4)
        self.assertEqual(Path(job["train_file"]), teacher)

    def test_teacher_must_preserve_option_order(self):
        rows = qual.records(qual.FIXTURES / "decider_train.jsonl")
        for row in rows:
            for q in row["questions"]:
                n = len(q["options"])
                q["teacher_probs"] = [1 / n] * n
        rows[0]["questions"][0]["options"].reverse()
        teacher = self.root / "teacher.jsonl"
        teacher.write_text("".join(json.dumps(r) + "\n" for r in rows))
        with self.assertRaisesRegex(ValueError, "option order"):
            self.prepare(teacher)

    def test_rejects_invalid_probabilities(self):
        for probs in ([0.5], [0.1, 0.2], [math.nan, 1], [-0.1, 1.1]):
            with self.subTest(probs=probs), self.assertRaises(ValueError):
                qual.validate(probs, ["a", "b"])

    def test_comparison_catches_transient_gradient_change(self):
        job = self.prepare()
        paths = []
        for tag in ("before", "after"):
            run = self.root / tag
            run.mkdir()
            job["output_dir"] = str(run)
            path = run / "job.json"
            path.write_text(json.dumps(job))
            paths.append(path)
            (run / "report.json").write_text(
                json.dumps({"updates": 1, "step_nll": [0.45]})
            )
            for name in ("features", "initial", "step-1", "adapter_model"):
                (run / (name + ".safetensors")).write_bytes(b"identical")
        args = Namespace(before=paths[0], after=paths[1])
        with contextlib.redirect_stdout(io.StringIO()):
            qual.compare(args)
        for path, rows in zip(paths, (None, 1), strict=True):
            report_path = path.parent / "report.json"
            report = json.loads(report_path.read_text())
            report["joint"] = True
            if rows is not None:
                report["feature_batch_rows"] = rows
                job["feature_batch_rows"] = rows
                path.write_text(json.dumps(job))
            report_path.write_text(json.dumps(report))
        with contextlib.redirect_stdout(io.StringIO()):
            qual.compare(args)
        (self.root / "after/step-1.safetensors").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "step-1"):
            qual.compare(args)

    def test_routing_preserves_class_frequencies_and_tracks_regressions(self):
        path = self.root / "decisions.jsonl"
        questions = [
            dict(instruction="Choose", target=i, options=["a", "b", "c"])
            for i in (0, 0, 2)
        ]
        path.write_text(json.dumps(dict(text="held out", questions=questions)))

        def scores(order):
            return [
                dict(
                    text="held out",
                    questions=[
                        dict(
                            q,
                            kind="choice",
                            teacher_probs=[
                                0.8 if i == winner else 0.1 for i in range(3)
                            ],
                        )
                        for q, winner in zip(questions, order, strict=True)
                    ],
                )
            ]

        exports = [scores([0, 0, 0]), scores([1, 0, 2])]
        metrics = qual.routing_metrics(path, exports, [])
        self.assertEqual(metrics["paired"], dict(corrected=1, regressed=1))
        self.assertEqual(metrics["base"]["correct"], 2)
        self.assertAlmostEqual(metrics["base"]["top1_ece"], 0.8 - 2 / 3)
        self.assertAlmostEqual(
            metrics["base"]["multiclass_brier"], (2 * 0.06 + 1.46) / 3
        )
        self.assertAlmostEqual(metrics["base"]["nll"], -math.log(0.8**2 * 0.1) / 3)
        other = self.root / "train.jsonl"
        other.write_text(json.dumps(dict(text=" HELD   out ")))
        with self.assertRaisesRegex(ValueError, "overlaps"):
            qual.routing_metrics(path, exports, [other])
        del questions[0]["target"]
        path.write_text(json.dumps(dict(text="held out", questions=questions)))
        with self.assertRaisesRegex(ValueError, "hard target"):
            qual.routing_metrics(path, [scores([0, 0, 0])] * 2, [])

    def test_routing_rejects_renamed_image_even_with_new_text(self):
        splits = []
        for stem in ["train", "test"]:
            image = self.root / (stem + ".jpg")
            image.write_bytes(b"same bytes")
            path = self.root / (stem + ".jsonl")
            path.write_text(json.dumps(dict(text=stem, image_paths=[image.name])))
            splits.append(path)
        with self.assertRaisesRegex(ValueError, "overlaps"):
            qual.routing_metrics(splits[1], [], splits[:1])

    def test_reload_rejects_swapped_errors_at_equal_nll(self):
        # Both versions have one correct answer and identical mean NLL.
        q = {"instruction": "Choose", "target": 0, "options": ["a", "b"]}
        path = self.root / "eval.jsonl"
        path.write_text(json.dumps({"text": "x", "questions": [q, q]}))
        report = {"final_eval": {"rows": 2, "correct": 1, "nll": -math.log(0.16) / 2}}
        (self.root / "report.json").write_text(json.dumps(report))
        job = {"eval_file": path, "output_dir": self.root}
        probs = [[0.8, 0.2], [0.2, 0.8]]
        scored = [
            {
                "text": "x",
                "questions": [dict(q, kind="choice", teacher_probs=p) for p in probs],
            }
        ]
        with (
            patch.object(qual, "expected_decisions", return_value=probs),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            qual.check_reload(job, scored)
            scored[0]["image_paths"] = ["unexpected.png"]
            with self.assertRaisesRegex(ValueError, "Image mismatch"):
                qual.check_reload(job, scored)
            del scored[0]["image_paths"]
            scored[0]["questions"].reverse()
            with self.assertRaisesRegex(ValueError, "differs"):
                qual.check_reload(job, scored)


if __name__ == "__main__":
    unittest.main()
