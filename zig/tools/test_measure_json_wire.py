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

import contextlib
import io
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from attribute_json_wire import attribute
from measure_json_wire import check_budget


def result(size=100, peak=100, calls=10, ns=100):
    return {
        "bytes": size,
        "builds": [{"peak": "1G", "wall_s": 1}],
        "ns_per_op": {"Query": ns},
        "memory": {"Query": {"peak_bytes": peak, "allocations": calls}},
    }


class MeasurementTests(unittest.TestCase):
    def test_memory_and_size_limits(self):
        variants = {"standard": result(), "descriptor": result(95, 120, 12)}
        for op in ("client", "server", "populated"):
            self.assertEqual([], check_budget("debug", op, variants))
        variants["descriptor"] = result(96, 121, 13)
        self.assertEqual(1, len(check_budget("fast", "client", variants)))
        self.assertEqual(2, len(check_budget("fast", "populated", variants)))
        self.assertEqual([], check_budget("fast", "mixed", variants))

    def test_timing_and_compiler_peaks_are_advisory(self):
        candidate = result(80, ns=130)
        candidate["builds"] = [{"wall_s": 1.3, "peak": "1300M"}]
        variants = {"standard": result(), "descriptor": candidate}
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            self.assertEqual([], check_budget("fast", "server", variants))
        self.assertEqual(3, output.getvalue().count("::warning::"))

    def test_text_ranges_exclude_data_and_final_symbol(self):
        labels = [
            "0100 t _types.openApiParseObjectFromValue__func_2",
            "0108 d data",
            "0120 T other",
            "0140 t _types.openApiParseObject__func_1",
        ]
        self.assertEqual(
            {"openApiParseObjectFromValue": {"count": 1, "estimated_bytes": 32}},
            attribute(labels),
        )


if __name__ == "__main__":
    unittest.main()
