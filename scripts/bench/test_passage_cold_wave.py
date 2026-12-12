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
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from passage_cold_wave import compare


class ColdWaveTest(unittest.TestCase):
    def test_checks_corresponding_correct_complete_waves(self):
        with TemporaryDirectory() as tmp:

            def write(name, t, correct=True, wave_lag=0, shift=0):
                path = Path(tmp) / name
                rows = [
                    dict(
                        ordinal=i + shift,
                        warm=False,
                        status=200,
                        rank_and_scope_match=correct,
                        seconds=t,
                        completed_from_wave_start_s=t + wave_lag,
                    )
                    for i in range(8)
                ]
                path.write_text("".join(json.dumps(r) + "\n" for r in rows))
                return path

            control = [write("old-a", 4), write("old-b", 3)]
            candidate = [write("new-a", 1), write("new-b", 1.5)]
            self.assertTrue(
                compare(control, candidate)["candidate_below_control_range"]
            )
            self.assertTrue(compare(control, candidate)["cold_latency_passed"])
            write("new-b", 1.5, wave_lag=4)
            self.assertFalse(compare(control, candidate)["cold_latency_passed"])
            write("new-b", 1.5, correct=False)
            self.assertFalse(compare(control, candidate)["cold_latency_passed"])
            write("new-b", 1.5, shift=1)
            with self.assertRaisesRegex(ValueError, "different frozen queries"):
                compare(control, candidate)
