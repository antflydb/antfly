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
import random
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from passage_rerank_fixture import generate, opening_queries, VECTOR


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

    def test_opening_shared_payloads_preserve_individual_members_and_bytes(self):
        with TemporaryDirectory() as tmp:
            h = Path(tmp) / "fixture"
            generate(
                h,
                2067,
                packed_copy=True,
                wave="opening",
                opening_payload_sharing=True,
                packed_generation_payloads=3000,
            )
            native = json.loads((h / "broad.json").read_text())["queries"]
            shared = json.loads((h / "shared-broad.json").read_text())["queries"]
            candidate = json.loads((h / "packed-broad.json").read_text())["queries"]
            self.assertEqual((h / "generation.f32").stat().st_size, 3000 * VECTOR.size)
            addresses = {}
            by_payload = {}
            with (
                (h / "generation.f32").open("rb") as generation,
                (h / "vectors.f32").open("rb") as f,
                (h / "packed.f32").open("rb") as packed,
            ):
                for n, s, c in zip(native, shared, candidate, strict=True):
                    self.assertEqual(n["vector"], s["vector"])
                    for x, y, z in zip(n["rows"], s["rows"], c["rows"], strict=True):
                        self.assertEqual(x["id"], y["id"])
                        self.assertEqual(x["packed_offset"], y["packed_offset"])
                        f.seek(x["offset"])
                        original = f.read(VECTOR.size)
                        f.seek(y["offset"])
                        self.assertEqual(original, f.read(VECTOR.size))
                        packed.seek(y["packed_offset"])
                        self.assertEqual(original, packed.read(VECTOR.size))
                        self.assertEqual(z["id"], x["id"])
                        generation.seek(z["packed_offset"])
                        self.assertEqual(generation.read(VECTOR.size), original)
                        self.assertEqual(
                            by_payload.setdefault(original, z["packed_offset"]),
                            z["packed_offset"],
                        )
                        addresses[x["id"]] = (x["offset"], y["offset"])
            self.assertEqual(len(set(by_payload.values())), 2987)
            self.assertEqual(len({x for x, y in addresses.values()}), 5020)
            self.assertEqual(len({y for x, y in addresses.values()}), 2987)
