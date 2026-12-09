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

import unittest
from types import SimpleNamespace

import torch
from qualify_metal_training import cached_token_nll


class CachedServingTests(unittest.TestCase):
    def test_scores_only_supervised_positions_with_the_carried_cache(self):
        tokens = torch.tensor([[2, 3, 0, 1, 4]])
        targets = torch.tensor([2, 0])
        for chunks in ([2, 1], [3]):
            calls = []

            def model(input_ids, cache, use_cache, logits_to_keep, calls=calls):
                previous = cache or ()
                current = tuple(input_ids[0].tolist())
                calls.append((previous, current))
                self.assertTrue(use_cache)
                self.assertEqual(logits_to_keep, 1)
                history = previous + current
                logits = torch.arange(5).float() * sum(history)
                return SimpleNamespace(cache=history, logits=logits.reshape(1, 1, 5))

            actual = cached_token_nll(model, tokens, targets, chunks)
            expected_logits = torch.arange(5).float() * torch.tensor([[6], [10]])
            torch.testing.assert_close(
                actual,
                torch.nn.functional.cross_entropy(
                    expected_logits, targets, reduction="none"
                ),
            )
            self.assertEqual([len(ids) for _, ids in calls], [*chunks, 1, 1])
            self.assertEqual(calls[-2:], [((2, 3, 0), (1,)), ((2, 3, 0, 1), (4,))])

    def test_invalid_chunks_are_rejected_before_execution(self):
        for chunks in (None, [], [1], [2, 0], [True, True], [3]):
            with self.subTest(chunks=chunks), self.assertRaises(ValueError):
                cached_token_nll(
                    None, torch.tensor([[0, 1, 2]]), torch.tensor([2]), chunks
                )
