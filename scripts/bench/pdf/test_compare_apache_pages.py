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

import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from compare_apache_pages import run_timed_group


@unittest.skipUnless(os.name == "posix", "GNU time runs in a POSIX process group")
class TimedGroupTest(unittest.TestCase):
    def test_timeout_releases_resources_owned_by_the_wrapped_child(self):
        import fcntl

        program = """
import fcntl, sys, time
with open(sys.argv[1], "w") as marker:
    fcntl.flock(marker, fcntl.LOCK_EX)
    marker.write("ready")
    marker.flush()
    time.sleep(60)
"""
        with tempfile.TemporaryDirectory() as folder:
            marker = Path(folder) / "lock"
            args = [
                "sh",
                "-c",
                '"$@" & wait',
                "wrapper",
                sys.executable,
                "-c",
                program,
                marker,
            ]
            with self.assertRaises(subprocess.TimeoutExpired):
                run_timed_group(args, timeout=2, check=True, capture_output=True)
            with marker.open() as handle:
                self.assertEqual(handle.read(), "ready")
                # The scheduler can reap the wrapper before delivering SIGKILL
                # to its child. Allow time for the kernel to release the lock.
                deadline = time.monotonic() + 5
                while True:
                    try:
                        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise
                        time.sleep(0.02)
