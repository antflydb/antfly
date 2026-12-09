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

import torch
from safetensors.torch import load_file, save_file

from merge_adapter import merge, nf4_base, publish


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
