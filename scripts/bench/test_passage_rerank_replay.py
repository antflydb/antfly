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

from passage_rerank_replay import parse_wave


class ReplayCounterTest(unittest.TestCase):
    def test_first_device_activity_and_invalid_receipts(self):
        wave = ["WAVE warm=false ns=3", "BEFORE"]
        query = "QUERY ordinal=0 ns=2"
        counters = "8:0 rios=1 rbytes=4096"
        result = parse_wave(wave + ["AFTER", counters, query], "8:0", 0)
        self.assertEqual((result["reads"], result["read_bytes"]), (1, 4096))
        for before, after in [
            ([], []),
            ([counters], ["8:0 rios=1"]),
            ([counters], ["8:0 rios=0 rbytes=0"]),
        ]:
            with self.subTest(after=after), self.assertRaises(ValueError):
                parse_wave(wave + before + ["AFTER"] + after + [query], "8:0", 0)
