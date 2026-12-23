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

from passage_memory_cycles import summarize


def receipt(purge=False):
    def point(phase, cycle, anon=100):
        return dict(
            phase=phase,
            cycle=cycle,
            live=0,
            blocks=0,
            views=0,
            references=0,
            catalogs=0,
            catalog_refs=0,
            retired=0,
            anon=anon,
            malloc_used=52,
            search_us=None,
            self_rank=None,
        )

    samples = [point("baseline", 0)]
    for i in range(2):
        samples.extend(point(s, i) for s in ("ack", "indexed", "consolidated", "idle"))
        if purge:
            samples.append(point("purged", i, anon=[80, 110][i]))
        samples.append(point("resumed", i))
    return samples + [point("db_closed", 2), point("closed", 2)]


class MemoryCycles(unittest.TestCase):
    def test_keeps_signed_changes_and_all_idle_samples(self):
        report = summarize(receipt(True), 2, True)
        self.assertEqual(report["median_anon_release_bytes"], 5)
        self.assertEqual(report["idle"]["anon"], [100, 100])

    def test_rejects_missing_or_reordered_sample(self):
        samples = receipt()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            summarize(samples[:-1], 2, False)
        samples[3], samples[4] = samples[4], samples[3]
        with self.assertRaisesRegex(ValueError, "out-of-order"):
            summarize(samples, 2, False)

    def test_rejects_retained_allocation_or_reader(self):
        for field in (
            "live",
            "blocks",
            "views",
            "references",
            "catalog_refs",
            "catalogs",
            "retired",
        ):
            with self.subTest(field=field):
                samples = receipt()
                samples[-1][field] = 1
                with self.assertRaisesRegex(ValueError, field):
                    summarize(samples, 2, False)

    def test_requires_measured_purge(self):
        samples = receipt(True)
        samples[5]["malloc_used"] = None
        with self.assertRaisesRegex(ValueError, "mallinfo2"):
            summarize(samples, 2, True)
