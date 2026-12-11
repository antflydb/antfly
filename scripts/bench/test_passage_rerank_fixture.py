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

import random
import unittest

from passage_rerank_fixture import opening_queries


class OpeningWaveTest(unittest.TestCase):
    def test_qualification_shortlist_shape(self):
        rows = list(range(5020))
        wave = opening_queries(random.Random(2067), rows)
        self.assertEqual(wave, opening_queries(random.Random(2067), rows))
        members = [set(q["rows"]) for q in wave]
        counts = [521, 521, 872, 789, 503, 872, 789, 449]
        self.assertEqual([len(q["rows"]) for q in wave], counts)
        self.assertEqual([len(group) for group in members], counts)
        self.assertEqual(set.union(*members), set(rows))
        for i in range(8):
            for j in range(i):
                expected = 148 if (j, i) in ((0, 2), (1, 5)) else 0
                self.assertEqual(len(members[i] & members[j]), expected)
                self.assertEqual(
                    wave[i]["vector"] == wave[j]["vector"], (i < 2) == (j < 2)
                )
