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

import base64
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import torch
from PIL import Image

import check_vision_training
from check_readout_training import decision_fixture


class DecisionFixtureTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        Image.new("RGB", (4, 4), (200, 30, 30)).save(self.root / "red.png")
        options = [
            {"key": "alpha", "description": "First"},
            {"key": "beta", "description": "Second"},
        ]
        rows = [
            {
                "text": "Sort.",
                "image_paths": ["red.png"],
                "instruction": "Bin?",
                "options": options,
                "target": 0,
            },
            {
                "image_paths": ["red.png", "red.png"],
                "instruction": "Bin?",
                "options": options,
                "target": 1,
            },
            {
                "text": "Painted\u2028red.",
                "instruction": "Bin?",
                "options": options,
                "target": 0,
            },
        ]
        self.split = self.root / "eval.jsonl"
        # A raw U+2028 is legal inside a JSON string and does not end a row.
        lines = [json.dumps(row, ensure_ascii=False) for row in rows]
        self.split.write_text("\r\n".join(lines) + "\n", encoding="utf-8")
        self.fixture = self.root / "decisions.json"

    def serve(self, probabilities, tolerance=0.01):
        """Serve the saved fixture from a fake route that answers with the given alpha probabilities."""
        answers = iter(probabilities)

        def post(url, model, body):
            alpha = next(answers)
            return {
                "usage": {"input_tokens": 1},
                "answers": [
                    {
                        "name": "route",
                        "choice": "alpha" if alpha >= 0.5 else "beta",
                        "probabilities": [
                            {"value": "alpha", "probability": alpha},
                            {"value": "beta", "probability": 1 - alpha},
                        ],
                    }
                ],
            }

        with patch.object(check_vision_training, "post", side_effect=post) as route:
            result = check_vision_training.serve(
                self.fixture, "http://unused", "model", "final", tolerance
            )
        return result, [call.args[2] for call in route.call_args_list]

    def test_requests_keep_images_and_omit_empty_text(self):
        image, pair, text = (
            request for request, _ in check_vision_training.requests_from(self.split)
        )
        self.assertEqual([type(part) for part in image["state"]], [str, dict])
        self.assertEqual([type(part) for part in pair["state"]], [dict, dict])
        self.assertEqual(text["state"], "Painted\u2028red.")
        url = pair["state"][0]["image_url"]["url"]
        self.assertTrue(url.startswith("data:image/png;base64,"))
        with Image.open(io.BytesIO(base64.b64decode(url.split(",", 1)[1]))) as decoded:
            self.assertEqual(decoded.size, (4, 4))

    def test_saved_probabilities_drive_the_http_check(self):
        logits = torch.tensor([[2.0, 0.0, 9.0], [0.0, 0.02, 9.0], [0.0, 3.0, 9.0]])
        decision_fixture(self.split, logits, 2.0, self.fixture)
        expected = [(row[:2].double() / 2.0).softmax(0)[0].item() for row in logits]
        saved = json.loads(self.fixture.read_text())["final"]
        self.assertEqual(
            [row["answers"]["route"]["choice"] for row in saved],
            ["alpha", "beta", "beta"],
        )
        self.assertAlmostEqual(
            saved[0]["answers"]["route"]["probabilities"]["alpha"],
            expected[0],
            places=12,
        )

        result, bodies = self.serve(expected)
        self.assertEqual(
            (result["decisions"], result["near_tie_winner_changes"]), (3, 0)
        )
        self.assertLess(result["max_dprob"], 1e-12)
        self.assertEqual(
            [part["type"] for part in bodies[0]["input"][0]["content"]],
            ["input_text", "input_image"],
        )
        self.assertEqual(bodies[2]["input"], "Painted\u2028red.")

        # The second row is tied within the tolerance, so its winner may change.
        result, _ = self.serve([expected[0], expected[1] + 0.008, expected[2]])
        self.assertEqual(result["near_tie_winner_changes"], 1)
        with self.assertRaises(AssertionError):
            self.serve([expected[0] + 0.02, expected[1], expected[2]])


if __name__ == "__main__":
    unittest.main()
