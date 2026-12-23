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

"""Regression checks for the offline caption verification benchmark."""

import json
import math
import tempfile
import unittest
from collections import defaultdict
from pathlib import Path
from unittest.mock import patch

import qualify_decider_photos as photos

POOL = {
    "cat": ["tabby cat climbs tree", "green leaves"],
    "other-cat": ["tabby cat chases mice", "blue collar"],
    "bike": ["mountain bike crosses field", "muddy trail"],
    "other-bike": ["mountain bike rides downhill", "red helmet"],
}


class PhotoTests(unittest.TestCase):
    def test_swaps_are_balanced_and_repeatable(self):
        (group,) = photos.quartets(POOL, 4)
        examples = list(photos.examples(group))
        self.assertEqual(
            examples,
            list(photos.examples(photos.quartets(dict(reversed(POOL.items())), 4)[0])),
        )
        seen = defaultdict(list)
        for row, kinds in examples:
            key = Path(row["image_paths"][0]).stem
            words = set().union(*map(photos.terms, POOL[key]))
            self.assertCountEqual(kinds, ["match", "match", "easy", "hard"])
            for q, kind in zip(row["questions"], kinds, strict=True):
                caption = q["instruction"].split("? ")[1]
                self.assertEqual(caption in POOL[key], kind == "match")
                seen[caption].append(q["target"])
                if kind == "hard":
                    self.assertGreaterEqual(len(photos.terms(caption) & words), 2)
                    self.assertTrue(photos.terms(caption) - words)
                elif kind == "easy":
                    self.assertFalse(photos.terms(caption) & words)
        self.assertEqual(len(seen), 8)
        for labels in seen.values():
            self.assertCountEqual(labels, [0, 1])
        with self.assertRaises(ValueError):
            photos.quartets({k: ["same identical words"] for k in POOL}, 4)

    def test_calibration_and_errors(self):
        sample = [("match", 0.9), ("match", 0.9), ("hard", 0.9), ("easy", 0.1)]
        # All predictions have 90% confidence, with 3/4 correct.
        t = photos.fit_temperature(sample)
        self.assertAlmostEqual(t, 2)
        calibrated = photos.metrics(sample, t)
        self.assertAlmostEqual(
            calibrated["nll"], -(3 * math.log(0.75) + math.log(0.25)) / 4
        )
        self.assertAlmostEqual(calibrated["brier"], 0.1875)
        self.assertAlmostEqual(calibrated["ece"], 0.125)
        self.assertEqual(calibrated["hard_false_accept"], 1)
        self.assertEqual(calibrated["easy_false_accept"], 0)
        self.assertEqual(calibrated["recall"], 1)
        self.assertEqual(calibrated["accuracy"], 0.75)
        self.assertLess(calibrated["nll"], photos.metrics(sample)["nll"])
        extremes = [("match", 0), ("match", 0.5), ("hard", 1), ("easy", 0)]
        self.assertTrue(math.isfinite(photos.metrics(extremes)["nll"]))
        self.assertEqual(photos.metrics(extremes)["correct"], 2)

    def test_bootstrap_keeps_whole_groups(self):
        right = [("match", 0.7)] * 16
        wrong = [("match", 0.3)] * 16
        result = photos.paired(right + wrong, wrong + right)
        self.assertEqual(result["corrected"], 16)
        self.assertEqual(result["regressed"], 16)
        self.assertEqual(result["accuracy_change_ci95"], [-1, 1])
        with self.assertRaises(ValueError):
            photos.paired(right, wrong[:-1])

    def test_mixed_splits_two_image_states(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            for split, count in (("train", 7), ("eval", 2)):
                with (root / (split + ".jsonl")).open("w") as out:
                    for i in range(count):
                        key = f"{split}-{i}"
                        print(
                            json.dumps(dict(image_paths=[key], questions=[key] * 4)),
                            file=out,
                        )
            photos.mixed(root)
            job = photos.job(root, root, root / "job", 1024, mixed=True)
            train = photos.records(job["train_file"])
            self.assertEqual([len(row["image_paths"]) for row in train], [1, 4, 2])
            self.assertEqual(len(photos.records(job["eval_file"])[0]["image_paths"]), 2)
            self.assertEqual(job["batch_size"], 5)
            for row in train:
                self.assertEqual(row["questions"], [row["image_paths"][-1]] * 4)

    def test_verification_rejects_stale_inputs(self):
        import hashlib

        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            image = root / (hashlib.sha256(b"jpeg").hexdigest() + ".jpg")
            image.write_bytes(b"jpeg")
            row = json.dumps(dict(image_paths=[image.name]))
            for file in (
                "eval.jsonl",
                "score.jsonl",
                "labels.json",
                "mixed-train.jsonl",
                "mixed-eval.jsonl",
            ):
                (root / file).touch()
            (root / "train.jsonl").write_text(row)
            with patch.object(
                photos, "PROMPT_SHA256", hashlib.sha256(row.encode()).hexdigest()
            ):
                photos.verify(root)
                image.write_bytes(b"changed")
                with self.assertRaisesRegex(ValueError, "modified image"):
                    photos.verify(root)
                (root / "labels.json").write_text("changed")
                with self.assertRaisesRegex(ValueError, "prompts or labels"):
                    photos.verify(root)

    def test_strict_alignment_and_separate_splits(self):
        with (
            tempfile.TemporaryDirectory() as name,
            patch.object(
                photos, "SPLITS", {"calibration": (0, 4, 4), "test": (4, 8, 4)}
            ),
        ):
            root = Path(name)
            rows, kinds = zip(
                *photos.examples(photos.quartets(POOL, 4)[0]), strict=True
            )
            (root / "score.jsonl").write_text(
                "".join(json.dumps(row) + "\n" for row in rows) * 2
            )
            (root / "labels.json").write_text(
                json.dumps(dict(calibration=kinds, test=kinds))
            )
            scored = []
            for i, row in enumerate(rows * 2):
                path = root / row["image_paths"][0]
                path.touch()
                p = 0.6 if i < 4 else 0.4
                scored.append(
                    dict(
                        text="",
                        image_paths=[str(path)],
                        questions=[
                            dict(q, kind="choice", teacher_probs=[p, 1 - p])
                            for q in row["questions"]
                        ],
                    )
                )
            splits, routing = photos.samples(root, scored)
            self.assertEqual(routing["hard"], dict(correct=0, ties=4, pairs=4))
            self.assertEqual(routing["easy"], routing["hard"])
            self.assertEqual({p for _, p in splits["calibration"]}, {0.6})
            self.assertEqual({p for _, p in splits["test"]}, {0.4})
            with self.assertRaises(ValueError):
                photos.samples(root, scored[:-1])
            with self.assertRaisesRegex(ValueError, "Image mismatch"):
                photos.samples(root, scored[::-1])
            scored[0]["questions"][0]["teacher_probs"] = [0.1, 0.8]
            with self.assertRaisesRegex(ValueError, "distribution"):
                photos.samples(root, scored)
