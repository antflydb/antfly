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

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from passage_rabitq import VECTOR, prepare, gates, db_inputs


class PrecisionFixture(unittest.TestCase):
    def test_exhaustive_scope_and_source_fences(self):
        one = [1.0] + [0.0] * 767
        two = [0.0, 1.0] + [0.0] * 766
        packed = VECTOR.pack(*one) + VECTOR.pack(*two)
        questions = [dict(tenant="a", filter=dict(field="years", equals=7), a=one)] * 8
        manifest = [dict(ordinal=i, eligible=101, vector=one) for i in range(8)]
        docs, members = {}, []
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "rows"
            with path.open("w") as rows:
                for i in range(102):
                    for j, tenant in enumerate(("a", "public")):
                        key = hashlib.sha256(
                            (tenant + "\0" + str(i)).encode()
                        ).hexdigest()
                        docs[key] = 2 * i + j + 1
                        members.append([docs[key], VECTOR.size if i == 1 else 0])
                    row = dict(
                        page=str(i),
                        a=two if i == 1 else one,
                        views=dict(a=dict(years=1 if i == 0 else 7), b=dict(years=7)),
                    )
                    print(json.dumps(row), file=rows)

            def build():
                return prepare(manifest, questions, members, docs, [path], packed)

            db_inputs(build(), questions, docs, Path(d) / "db")
            self.assertEqual((Path(d) / "db/docids").stat().st_size, 64 * len(docs))
            self.assertEqual(
                json.loads((Path(d) / "db/scoped.json").read_text())["queries"][0][
                    "tenant"
                ],
                "a",
            )
            for q in build()["queries"]:
                self.assertEqual(q["oracle"], list(range(5, 204, 2)))
                self.assertEqual(q["eligible"], list(range(3, 204, 2)))
            questions[0] = dict(tenant="public", filter=None, a=one)
            manifest[0]["eligible"] = 102
            self.assertEqual(build()["queries"][0]["eligible"], list(range(2, 205, 2)))
            manifest[0]["eligible"] += 1
            with self.assertRaisesRegex(ValueError, "scope"):
                build()
            manifest[0]["eligible"] -= 1
            members[0][1] = VECTOR.size
            with self.assertRaisesRegex(ValueError, "source vector"):
                build()

    def test_semantics_depend_on_precision(self):
        def arm(bits):
            result = dict(
                ordered=[str(bits)],
                overlap=[94 if bits == 1 else 97],
                wave_s=12 / bits,
                slowest_s=11 / bits,
                physical_reads=5000 / bits,
            )
            return dict(bits=bits, cold=result, warm=result.copy())

        trials = [arm(bits) for bits in (1, 4, 4, 1)]
        self.assertTrue(all(gates(trials).values()))
        for t in trials[1:3]:
            for phase in ("warm", "cold"):
                t[phase]["overlap"] = [93]
        self.assertFalse(gates(trials)["recall_preserved"])
        trials[2]["warm"]["ordered"] = ["changed"]
        with self.assertRaisesRegex(ValueError, "warm ranking"):
            gates(trials)
        trials[2]["cold"]["ordered"] = ["changed"]
        with self.assertRaisesRegex(ValueError, "same-precision"):
            gates(trials)
