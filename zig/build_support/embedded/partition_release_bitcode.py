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

"""Compile two LLVM partitions sequentially and restore the owner's ELF boundary."""

import re
import subprocess
import sys
import tempfile
from pathlib import Path


def definitions(nm, module):
    listing = subprocess.check_output(
        [nm, "--extern-only", "--defined-only", "--format=just-symbols", module],
        text=True,
    )
    return set(listing.splitlines())


def main():
    zig, split, opt, nm, objcopy, source, output = (
        Path(arg).resolve() for arg in sys.argv[1:8]
    )
    target_args = sys.argv[8:]
    clang_banner = subprocess.check_output([zig, "clang", "--version"], text=True)
    llvm_banner = subprocess.check_output([split, "--version"], text=True)
    clang_version = re.search(r"clang version ([\d.]+)", clang_banner)
    llvm_version = re.search(r"LLVM version ([\d.]+)", llvm_banner)
    if not clang_version or not llvm_version or clang_version[1] != llvm_version[1]:
        sys.exit(
            f"Partition tools must match Zig's LLVM version:\n{clang_banner}\n{llvm_banner}"
        )

    with tempfile.TemporaryDirectory(dir=output.parent) as scratch:
        work = Path(scratch)
        # Zig's emitted bitcode needs a fresh symbol index for llvm-nm.
        indexed = work / "indexed.bc"
        subprocess.run([opt, "-passes=no-op-module", source, "-o", indexed], check=True)
        exports = definitions(nm, indexed)
        if not exports:
            sys.exit(f"No public definitions in {source}")
        subprocess.run([split, "-j", "2", "-o", work / "part", source], check=True)
        objects = []
        for index in range(2):
            # llvm-split appends the index. Zig selects LLVM input by extension.
            bitcode = work / f"part{index}.bc"
            (work / f"part{index}").rename(bitcode)
            obj = bitcode.with_suffix(".o")
            subprocess.run(
                [
                    zig,
                    "build-obj",
                    bitcode,
                    *target_args,
                    "-Ofast",
                    "-fstrip",
                    "--cache-dir",
                    work / "cache",
                    f"-femit-bin={obj}",
                ],
                cwd=work,
                check=True,
            )
            objects.append(obj)

        # Splitting promotes internal definitions referenced by the other part.
        # Keep all original ABI roots alive, then make the promoted names local.
        roots = work / "roots.rsp"
        keep = work / "exports.txt"
        names = sorted(exports)
        keep.write_text("".join(f"{name}\n" for name in names))
        roots.write_text(
            "".join(
                '"--undefined=' + name.replace("\\", "\\\\").replace('"', '\\"') + '"\n'
                for name in names
            )
        )
        merged = work / "merged.o"
        localized = work / "localized.o"
        subprocess.run(
            [zig, "ld.lld", "-r", "--gc-sections", f"@{roots}", "-o", merged, *objects],
            check=True,
        )
        subprocess.run(
            [objcopy, f"--keep-global-symbols={keep}", merged, localized], check=True
        )
        result = work / "result.o"
        subprocess.run([objcopy, "--strip-unneeded", localized, result], check=True)
        actual = definitions(nm, result)
        if actual != exports:
            sys.exit(
                f"Partition export mismatch: missing {sorted(exports - actual)}, added {sorted(actual - exports)}"
            )
        result.replace(output)


if __name__ == "__main__":
    main()
