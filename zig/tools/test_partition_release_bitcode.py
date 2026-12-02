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

"""Exercise promoted private symbols across two independently compiled owners."""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class PartitionReleaseBitcodeTests(unittest.TestCase):
    @unittest.skipUnless(
        os.getenv("ANTFLY_PARTITION_LLVM_BIN"), "requires matching LLVM tools"
    )
    def test_owners_keep_their_own_private_state(self):
        llvm = Path(os.environ["ANTFLY_PARTITION_LLVM_BIN"]).resolve()
        zig = shutil.which("zig")
        self.assertIsNotNone(zig)
        root = Path(__file__).resolve().parents[1]
        driver = root / "build_support/embedded/partition_release_bitcode.py"
        cache = root / ".zig-cache"
        cache.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            work = Path(tmp)
            target = ["-target", "aarch64-linux-gnu.2.28", "-mcpu", "baseline"]
            env = {**os.environ, "ZIG_GLOBAL_CACHE_DIR": str(work / "global")}
            objects = []
            for owner in ("a", "b"):
                # Both translation units deliberately use the same internal names.
                source = work / f"{owner}.zig"
                source.write_text(
                    "var counter: u32 = 0;\n"
                    "noinline fn bump() void { counter +%= 1; }\n"
                    f"export fn {owner}_next() u32 {{ bump(); return counter; }}\n"
                    f"export fn {owner}_read() u32 {{ return counter; }}\n"
                )
                ir = source.with_suffix(".bc")
                obj = source.with_suffix(".o")
                subprocess.run(
                    [
                        zig,
                        "build-obj",
                        source,
                        *target,
                        "-Ofast",
                        "-fstrip",
                        "-fno-emit-bin",
                        f"-femit-llvm-bc={ir}",
                    ],
                    cwd=work,
                    env=env,
                    check=True,
                )
                subprocess.run(
                    [
                        sys.executable,
                        driver,
                        zig,
                        llvm / "llvm-split",
                        llvm / "opt",
                        llvm / "llvm-nm",
                        llvm / "llvm-objcopy",
                        ir,
                        obj,
                        *target,
                        "-ffunction-sections",
                        "-fdata-sections",
                    ],
                    cwd=work,
                    env=env,
                    check=True,
                )
                names = subprocess.check_output(
                    [
                        llvm / "llvm-nm",
                        "--extern-only",
                        "--defined-only",
                        "--format=just-symbols",
                        obj,
                    ],
                    text=True,
                )
                self.assertEqual(
                    set(names.splitlines()), {f"{owner}_read", f"{owner}_next"}
                )
                objects.append(obj)
            main = work / "main.c"
            main.write_text(
                "extern unsigned a_read(void), a_next(void), b_read(void), b_next(void);\n"
                "int main(void) { return !(a_next()==1 && a_next()==2 && b_read()==0 "
                "&& b_next()==1 && a_read()==2); }\n"
            )
            probe = work / "probe"
            subprocess.run(
                [
                    zig,
                    "cc",
                    "-target",
                    target[1],
                    "-mcpu=baseline",
                    main,
                    *objects,
                    "-o",
                    probe,
                ],
                cwd=work,
                env=env,
                check=True,
            )
            subprocess.run([probe], check=True)
