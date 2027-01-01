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

"""Exercise lake cache build configuration without invoking a compiler."""

import unittest
from unittest.mock import patch

import check_lake_execution_cache as cache


class LakeCacheBuilds(unittest.TestCase):
    def test_memory_overrides_reach_the_recorded_cache_command(self):
        overrides = "antfly-runtime-api_kernel=11GiB,antfly-storage-engine=11GiB"
        argv = ["--report", "cache.json", "--no-local-inference"]
        args = cache.parse_args([*argv, "--memory-overrides", overrides])
        with patch.object(cache.subprocess, "check_output", return_value="fixture"):
            command = cache.initial_report(args)["command"]
        flag = f"-Dmemory-overrides={overrides}"
        self.assertGreater(command.index(flag), command.index("--"))
        command.remove(flag)
        self.assertEqual(command, cache.build_command(cache.parse_args(argv)))

    def test_no_local_inference_preserves_both_stripped_owners(self):
        argv = ["--report", "cache.json", "--timeout", "45"]
        enabled = cache.parse_args(argv)
        disabled = cache.parse_args([*argv, "--no-local-inference"])
        self.assertEqual(disabled.timeout, 45)
        with patch.object(cache.subprocess, "check_output", return_value="fixture"):
            default = cache.initial_report(enabled)
            reduced = cache.initial_report(disabled)
        self.assertIs(default["local_inference"], True)
        self.assertIs(reduced["local_inference"], False)
        command = default["command"]
        self.assertEqual(
            command[command.index("--") + 1 : command.index("--") + 4],
            ["build", "runtime-unit-api_kernel", "runtime-unit-serverless"],
        )
        self.assertIn("-Dshared-lake-execution=true", command)
        self.assertIn("-Dshared-image-operations=true", command)
        self.assertIn("-Doptimize=debug", command)
        self.assertIn("-j1", command)
        self.assertEqual(
            [arg for arg in command if arg.startswith("-Dstrip=")], ["-Dstrip=true"]
        )
        self.assertFalse(any(arg.startswith("-Dlocal-inference=") for arg in command))
        actual = reduced["command"]
        self.assertGreater(actual.index("-Dlocal-inference=false"), actual.index("--"))
        actual.remove("-Dlocal-inference=false")
        self.assertEqual(actual, command)


if __name__ == "__main__":
    unittest.main()
