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

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import torch

import training_checkpoint as checkpoint


def trainer():
    weight = torch.nn.Parameter(torch.tensor([0.5, -0.75]))
    return {"adapter.weight": weight}, torch.optim.AdamW([weight], lr=0.001)


def update(parameters, optimizer):
    optimizer.zero_grad(set_to_none=True)
    parameters["adapter.weight"].square().sum().backward()
    optimizer.step()


class TrainingCheckpointTests(unittest.TestCase):
    def test_failed_write_preserves_committed_checkpoint_and_resume(self):
        configuration = {"version": 1, "model": "fixture"}
        parameters, optimizer = trainer()
        for _ in range(2):
            update(parameters, optimizer)
        steps = [{"step": 1}, {"step": 2}]

        def failed_write(payload, output):
            output.write(b"incomplete")
            raise OSError("simulated write failure")

        with (
            tempfile.TemporaryDirectory() as temporary,
            patch.object(
                torch.cuda,
                "get_rng_state",
                return_value=torch.zeros(4, dtype=torch.uint8),
            ),
            patch.object(torch.cuda, "set_rng_state") as restore_cuda,
        ):
            directory = Path(temporary)
            path = checkpoint.save(
                torch, directory, configuration, steps, parameters, optimizer
            )
            previous = path.read_bytes()
            with patch.object(torch, "save", failed_write), self.assertRaises(OSError):
                checkpoint.save(
                    torch, directory, configuration, steps, parameters, optimizer
                )
            self.assertEqual(previous, path.read_bytes())
            self.assertEqual([path], list(directory.iterdir()))
            with self.assertRaisesRegex(ValueError, "does not match"):
                checkpoint.read(torch, path, {"model": "different fixture"}, 4)
            with self.assertRaisesRegex(ValueError, "before --steps"):
                checkpoint.read(torch, path, configuration, 2)

            expected_rng = torch.rand(4)
            restored = checkpoint.read(torch, path, configuration, 4)
            resumed, resumed_optimizer = trainer()
            self.assertEqual(
                steps, checkpoint.restore(torch, restored, resumed, resumed_optimizer)
            )
            restore_cuda.assert_called_once()
            torch.testing.assert_close(torch.rand(4), expected_rng, rtol=0, atol=0)
            update(parameters, optimizer)
            update(resumed, resumed_optimizer)
            torch.testing.assert_close(parameters, resumed, rtol=0, atol=0)
            torch.testing.assert_close(
                optimizer.state_dict(), resumed_optimizer.state_dict(), rtol=0, atol=0
            )


if __name__ == "__main__":
    unittest.main()
