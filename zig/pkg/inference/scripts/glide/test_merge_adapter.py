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
import os
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

import torch
from safetensors.torch import load_file, save_file

from merge_reference import merge, nf4_base, publish


class AdapterMergeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.base, self.run, self.output = (
            root / name for name in ("base", "run", "merged")
        )
        self.base.mkdir()
        self.run.mkdir()
        self.name = "model.layers.0.mlp.Wi.weight"
        self.weight = torch.arange(6, dtype=torch.float32).reshape(2, 3)
        save_file({self.name: self.weight}, self.base / "model.safetensors")
        self.report = dict(
            method="lora",
            quantization="none",
            rank=1,
            alpha=1,
            target_weights=[self.name],
        )
        self.adapter = {
            self.name + ".lora_A": torch.ones(1, 3),
            self.name + ".lora_B": torch.ones(2, 1),
        }

    def merge(self):
        (self.run / "report.json").write_text(json.dumps(self.report))
        save_file(self.adapter, self.run / "adapter_model.safetensors")
        merge(self.base, self.run, self.output)

    def test_single_shard_nf4(self):
        self.report.update(method="qlora", quantization="nf4-block64")
        self.merge()
        merged = load_file(self.output / "model.safetensors")
        torch.testing.assert_close(
            merged[self.name], nf4_base(self.weight) + 1, atol=0, rtol=0
        )

    def test_decider_qlora_reconstructs_frozen_weights_and_drops_stale_hashes(self):
        target = "language_model.layers.0.mlp.gate_proj.weight"
        frozen = "language_model.layers.0.self_attn.q_proj.weight"
        self.report["target_weights"] = [target]
        self.adapter = {k.replace(self.name, target): v for k, v in self.adapter.items()}
        save_file(
            {target: self.weight, frozen: self.weight.bfloat16()},
            self.base / "model.safetensors",
        )
        (self.base / "joint_config.json").write_text("{}")
        (self.base / "release-manifest.json").write_text("{}")
        self.report.update(method="qlora", quantization="nf4-block64")
        self.merge()
        merged = load_file(self.output / "model.safetensors")
        torch.testing.assert_close(merged[frozen], nf4_base(self.weight), atol=0, rtol=0)
        self.assertTrue((self.output / "joint_config.json").is_file())
        self.assertFalse((self.output / "release-manifest.json").exists())

    def test_indexed_f32_lora_preserves_precision(self):
        self.report["projection_dtype"] = "f32"
        self.adapter[self.name + ".lora_B"].fill_(0.0001)
        (self.base / "model.safetensors.index.json").write_text(
            json.dumps({"weight_map": {self.name: "model.safetensors"}})
        )
        self.merge()
        merged = load_file(self.output / "model.safetensors")
        torch.testing.assert_close(
            merged[self.name], self.weight + 0.0001, atol=0, rtol=0
        )
        index = json.loads((self.output / "model.safetensors.index.json").read_text())
        self.assertEqual(index["metadata"]["total_size"], self.weight.nbytes)

    def test_vision_bf16_merge_preserves_frozen_weights(self):
        vision = "model.visual.blocks.26.mlp.linear_fc2.weight"
        base = self.weight.bfloat16()
        save_file(
            {vision: base, self.name: self.weight}, self.base / "model.safetensors"
        )
        self.report.update(target_weights=[vision], projection_dtype="bf16")
        self.adapter = {
            vision + ".lora_A": torch.ones(1, 3),
            vision + ".lora_B": torch.full((2, 1), 0.018),
        }
        self.merge()
        result = load_file(self.output / "model.safetensors")
        torch.testing.assert_close(
            result[vision], (base.float() + 0.018).bfloat16(), atol=0, rtol=0
        )
        torch.testing.assert_close(result[self.name], self.weight, atol=0, rtol=0)

    def test_merged_vision_adapter_uses_selected_consolidated_file(self):
        stale = "model-00001-of-00001.safetensors"
        save_file({self.name: self.weight + 12}, self.base / stale)
        (self.base / "model.safetensors.index.json").write_text(
            json.dumps({"weight_map": {self.name: stale}})
        )
        self.merge()
        result = load_file(self.output / "model.safetensors")
        torch.testing.assert_close(
            result[self.name], (self.weight + 1).half(), atol=0, rtol=0
        )
        self.assertFalse((self.output / stale).exists())
        index = json.loads((self.output / "model.safetensors.index.json").read_text())
        self.assertEqual(index["weight_map"], {self.name: "model.safetensors"})

    def test_stale_malformed_index_does_not_hide_consolidated_model(self):
        (self.base / "model.safetensors.index.json").write_text("unfinished")
        self.merge()
        index = json.loads((self.output / "model.safetensors.index.json").read_text())
        self.assertEqual(index["weight_map"], {self.name: "model.safetensors"})

    def test_stale_index_cannot_hide_decision_sidecars(self):
        for name in ("readout.safetensors", "decision_config.json", "config.json"):
            (self.base / name).write_bytes(b"sidecar")
        (self.base / "model.safetensors.index.json").write_text(
            json.dumps(
                {
                    "weight_map": {
                        "x": "readout.safetensors",
                        "y": "decision_config.json",
                        "z": "config.json",
                    }
                }
            )
        )
        self.merge()
        for name in ("readout.safetensors", "decision_config.json", "config.json"):
            self.assertEqual((self.output / name).read_bytes(), b"sidecar")

    def test_frozen_shard_verbatim_copy_preserves_independence(self):
        target_shard = "model-00001-of-00002.safetensors"
        frozen_shard = "model-00002-of-00002.safetensors"
        (self.base / "model.safetensors").rename(self.base / target_shard)
        save_file(
            {"frozen": self.weight},
            self.base / frozen_shard,
            metadata={"test": "frozen"},
        )
        (self.base / "model.safetensors.index.json").write_text(
            json.dumps(
                {"weight_map": {self.name: target_shard, "frozen": frozen_shard}}
            )
        )
        self.merge()
        self.assertEqual(
            (self.base / frozen_shard).read_bytes(),
            (self.output / frozen_shard).read_bytes(),
        )
        self.assertNotEqual(
            (self.base / frozen_shard).stat().st_ino,
            (self.output / frozen_shard).stat().st_ino,
        )
        index = json.loads((self.output / "model.safetensors.index.json").read_text())
        self.assertEqual(
            index["metadata"]["total_size"],
            self.weight.nbytes + self.weight.half().nbytes,
        )

    def test_source_changes_during_copy(self):
        (self.base / "config.json").write_text("{}")
        copy = shutil.copyfile

        def replace_after_copy(src, dst):
            result = copy(src, dst)
            if src.name == "config.json":
                src.write_text('{"changed":true}')
            return result

        with patch("merge_reference.shutil.copyfile", side_effect=replace_after_copy):
            with self.assertRaisesRegex(RuntimeError, "changed during the merge"):
                self.merge()
        self.assertFalse(self.output.exists())

    def test_missing_indexed_target(self):
        (self.base / "model.safetensors.index.json").write_text(
            json.dumps({"weight_map": {self.name: "model.safetensors"}})
        )
        save_file({"other": self.weight}, self.base / "model.safetensors")
        with self.assertRaisesRegex(ValueError, "index differs"):
            self.merge()
        self.assertFalse(self.output.exists())

    def test_concurrent_empty_destination_is_preserved(self):
        self.output.mkdir()
        before = self.output.stat()
        with self.assertRaises(FileExistsError):
            publish(self.base, self.output)
        self.assertEqual(before.st_ino, self.output.stat().st_ino)
        self.assertTrue(self.base.exists())

    def test_half_overflow(self):
        self.adapter[self.name + ".lora_B"].fill_(70000)
        with self.assertRaisesRegex(ValueError, "nonfinite merged weight"):
            self.merge()
        self.assertFalse(self.output.exists())

    @unittest.skipUnless(
        os.environ.get("ANTFLY_GLIDE_MERGE"), "set path to merge-glide"
    )
    def test_native_merge_matches_reference_across_chunk_and_block_boundaries(self):
        generator = torch.Generator().manual_seed(17)
        rows, cols, rank = 7, 3457, 4

        def matrix(m, n):
            return torch.randint(-32, 33, (m, n), generator=generator).float() / 64

        frozen = "model.language_model.layers.0.attn.proj.weight"
        save_file(
            {
                self.name: matrix(rows, cols),
                frozen: matrix(rows, cols).bfloat16(),
                "mask": torch.tensor([False, True]),
            },
            self.base / "model.safetensors",
            metadata={"format": "pt"},
        )
        self.adapter = {
            self.name + ".lora_A": matrix(rank, cols),
            self.name + ".lora_B": matrix(rows, rank),
        }
        self.report.update(rank=rank, alpha=2)
        for dtype, method in (("f32", "lora"), ("bf16", "lora"), ("f16", "qlora")):
            with self.subTest(dtype=dtype, method=method):
                self.report.update(
                    method=method,
                    projection_dtype=dtype,
                    quantization="none" if method == "lora" else "nf4-block64",
                )
                self.output = self.base.parent / f"reference-{dtype}"
                self.merge()
                native = self.base.parent / f"native-{dtype}"
                subprocess.run(
                    [os.environ["ANTFLY_GLIDE_MERGE"], self.base, self.run, native],
                    check=True,
                    env={"PATH": ""},
                )
                torch.testing.assert_close(
                    load_file(native / "model.safetensors"),
                    load_file(self.output / "model.safetensors"),
                    atol=0,
                    rtol=0,
                )
