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

import itertools
import unittest

from passage_layout import (
    CODE,
    PAGE,
    adaptive,
    crossover,
    fixture,
    layout,
    posting_costs,
    replay,
    vector_io,
)


class LayoutTest(unittest.TestCase):
    def test_adaptive_matches_exhaustive(self):
        for mask in itertools.product((False, True), repeat=8):
            pages = [i for i, t in enumerate(mask) if t]
            for seek in (0, 1, 5):
                dp = [(0, 0)]
                for j, p in enumerate(pages):
                    dp.append(
                        min(
                            (dp[i][0] + p - q + 1 + seek, dp[i][1] + 1)
                            for i, q in enumerate(pages[: j + 1])
                            if p - q < 4
                        )
                    )
                reads, transferred = adaptive(pages, seek, 4)
                self.assertEqual(dp[-1], (reads * seek + transferred, reads))

    def test_clustering(self):
        data = fixture(False)
        for width in (1, 8):
            prior = layout(data, width, 16)
            packed = layout(data, width, 16, data["partitions"])
            self.assertEqual(prior["eligible_rows"], packed["eligible_rows"])
            self.assertGreater(packed["pages_avoided"], prior["pages_avoided"])
            self.assertGreaterEqual(
                packed["adaptive_bytes"], packed["cold_bytes_after"]
            )
            self.assertEqual(packed["adaptive_bytes"] % PAGE, 0)

    def test_bad_selection(self):
        data = fixture(True)
        data["queries"][0]["eligible"].append(-1)
        with self.assertRaises(ValueError):
            layout(data, 1, 8)
        data = fixture(True)
        data["queries"][0]["spans"].append([0, 192])
        with self.assertRaises(ValueError):
            layout(data, 1, 8)

    def test_replay_routes_and_stamps(self):
        data = fixture(False, leaves=12)
        offsets = list(range(8))
        for sparse in (False, True):
            decisions = []
            automatic = replay(data, 8, "auto", offsets, sparse, decisions)
            for q, choice in enumerate(decisions):
                caller = automatic["queries"][q]
                self.assertEqual(
                    caller, replay(data, 8, choice, offsets, sparse)["queries"][q]
                )
                self.assertEqual(caller["arrival_ns"], q)
                pages = set()
                for first, end in caller["intervals"]:
                    self.assertLessEqual(end - first, 256)
                    pages.update(range(first, end))
                for row in caller["eligible"]:
                    self.assertIn(row * CODE // PAGE, pages)
                    self.assertIn(((row + 1) * CODE - 1) // PAGE, pages)
                if sparse:
                    self.assertNotEqual(choice, "broad")
        with self.assertRaises(ValueError):
            replay(data, 8, "auto", offsets[::-1])

    def test_gather_charges_each_distinct_directory_page(self):
        # 220 scattered leaves need at least 220 CRCs alongside 3520
        # membership bytes. Contiguous leaves share their payload pages.
        for stride, metadata_pages in ((16, 2), (1, 1)):
            query = dict(spans=[[i * stride, 1] for i in range(220)])
            reads, pages, intervals = posting_costs(query, [0], 8, "gather")["gather"]
            self.assertEqual(
                (reads, pages, intervals), (2, metadata_pages + 1, [[0, 1]])
            )

    def test_scattered_exact_cost(self):
        self.assertEqual(vector_io([]), (0, 0))
        self.assertEqual(vector_io([1, 1]), (1, 2))
        self.assertEqual(vector_io(range(4)), (1, 3))
        self.assertEqual(vector_io([0, 4096]), (2, 2))
        with self.assertRaises(ValueError):
            vector_io([-1])

    def test_crossover_pairs(self):
        runs = {(r["eligible"], r["placement"]): r for r in crossover()}
        self.assertEqual(len(runs), 16)
        self.assertEqual(runs[8, "scattered"]["choice"], "exact")
        self.assertEqual(runs[1024, "packed"]["choice"], "exact")
        self.assertNotEqual(runs[1024, "scattered"]["choice"], "exact")
        for (count, placement), run in runs.items():
            self.assertEqual(run["rerank"], runs[count, "packed"]["rerank"])
            if placement == "packed":
                self.assertEqual(run["routes"]["exact"]["bytes"], count * 3072)
            self.assertEqual(
                run["choice"],
                min(
                    run["routes"],
                    key=lambda r: (
                        64 * PAGE * run["routes"][r]["reads"]
                        + run["routes"][r]["bytes"],
                        run["routes"][r]["reads"],
                    ),
                ),
            )
