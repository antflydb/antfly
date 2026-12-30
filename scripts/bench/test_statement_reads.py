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

"""Check disk accounting against a real, isolated child process."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from statement_reads import disk_usage, statement_environment, unlinked_usage


class EnvironmentTest(unittest.TestCase):
    def test_both_builds_use_the_declared_workload(self):
        parent = {
            "PATH": "tools",
            "ANTFLY_EXPERIMENT_SYNC_PRIORITY": "1",
            "ANTFLY_STATEMENT_BUCKETS": "1",
            "ANTFLY_STATEMENT_RUNTIME_ALLOCATOR": "1",
        }
        env = statement_environment(parent, 17, "testing", False)
        self.assertEqual(
            env,
            {
                "PATH": "tools",
                "ANTFLY_BENCH_STATEMENT": "1",
                "ANTFLY_STATEMENT_WRITES_PER_SECOND": "17",
            },
        )
        active = statement_environment(parent, 0, "runtime", True)
        self.assertEqual(active["ANTFLY_STATEMENT_BUCKETS"], "1")
        self.assertEqual(active["ANTFLY_STATEMENT_RUNTIME_ALLOCATOR"], "1")
        self.assertNotIn("ANTFLY_EXPERIMENT_SYNC_PRIORITY", active)


@unittest.skipUnless(sys.platform in ("darwin", "linux"), "native process metrics")
class OpenFileTest(unittest.TestCase):
    def test_retired_file(self):
        script = """
import os
with open("segment", "wb") as stream:
    stream.write(b"x" * 65536)
    stream.flush()
    os.fsync(stream.fileno())
    duplicate = os.dup(stream.fileno())
    print(os.fstat(duplicate).st_blocks * 512, flush=True)
    input()
    os.unlink("segment")
    print("retired", flush=True)
    input()
os.close(duplicate)
print("released", flush=True)
input()
"""
        with (
            tempfile.TemporaryDirectory() as root,
            subprocess.Popen(
                [sys.executable, "-c", script],
                cwd=root,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            ) as child,
        ):
            try:
                allocated = int(child.stdout.readline())
                self.assertGreater(allocated, 0)
                self.assertEqual(allocated, disk_usage(Path(root)))
                baseline = unlinked_usage(child.pid)
                print(file=child.stdin, flush=True)
                self.assertEqual("retired", child.stdout.readline().strip())
                self.assertEqual(0, disk_usage(Path(root)))
                self.assertEqual(
                    (baseline[0] + 1, baseline[1] + allocated),
                    unlinked_usage(child.pid),
                )
                print(file=child.stdin, flush=True)
                self.assertEqual("released", child.stdout.readline().strip())
                self.assertEqual(baseline, unlinked_usage(child.pid))
                print(file=child.stdin, flush=True)
                self.assertEqual(0, child.wait(timeout=5))
            finally:
                if child.poll() is None:
                    child.kill()


if __name__ == "__main__":
    unittest.main()
