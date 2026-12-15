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
from pathlib import Path
from tempfile import TemporaryDirectory
from passage_disk_gate import check, GIB


class DiskGate(unittest.TestCase):
    def test_joint_growth(self):
        with TemporaryDirectory() as d:
            paths = [Path(d) / name for name in ("system", "data")]
            for p in paths:
                with p.open("wb") as f:
                    f.truncate(GIB)
            disks = [(p, [Path(d)], False) for p in paths]
            with self.assertRaisesRegex(ValueError, "insufficient"):
                check(disks, GIB, lambda _: 5 * GIB // 2)
            check(disks, GIB, lambda _: 3 * GIB)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                check(disks * 2, GIB, lambda _: 8 * GIB)

    def test_clone(self):
        with TemporaryDirectory() as d:
            p = Path(d) / "os"
            p.write_bytes(b"a" * 4096)
            with self.assertRaisesRegex(ValueError, "insufficient"):
                check([(p, [], True)], GIB, lambda _: GIB)
