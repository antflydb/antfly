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

from cache_overlay import compile_state


class CompileState(unittest.TestCase):
    def test_selects_only_the_requested_unit_and_profile(self):
        output = """
+- compile lib antfly-restore-coordinator fast x86_64-linux-gnu success 110ms MaxRSS:110M
+- compile lib antfly-runtime-api_kernel fast native cached 217ms MaxRSS:35M
+- compile lib antfly-runtime-api_kernel debug native success 2m MaxRSS:10G
"""
        name = "antfly-runtime-api_kernel"
        self.assertEqual(compile_state(output, "lib", name), "success")
        self.assertEqual(compile_state(output, "lib", name, "fast"), "cached")
        with self.assertRaises(RuntimeError):
            compile_state(output, "lib", "antfly-restore-coordinator", "debug")
        with self.assertRaises(RuntimeError):
            compile_state(output, "lib", name, "safe")
