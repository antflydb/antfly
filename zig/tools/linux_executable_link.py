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

"""Link a stripped ELF server and its private map with the same LLD invocation."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

if __package__:
    from .server_link_map import elf_functions, save_map
else:
    from server_link_map import elf_functions, save_map


def linker_args(line, paths):
    # Zig 0.17 joins argv with literal spaces, without shell quoting.
    # Preserve spaces in known paths with a marker impossible in argv.
    for path in sorted(paths, key=len, reverse=True):
        if " " in path:
            line = line.replace(path, path.replace(" ", "\0"))
    return [arg.replace("\0", " ") for arg in line.split(" ") if arg]


def main(zig, target, optimize, output, link_map, *inputs):
    analysis = None
    if inputs[:1] == ("--analysis-map",):
        analysis, *inputs = inputs[1:]
    # Zig selects the correct CRT, compiler runtime, libc, interpreter and
    # target flags. The 0.17 driver does not forward -Map to the bundled LLD.
    # Keep the driver's provisional image private. Only ship LLD's mapped link.
    with tempfile.TemporaryDirectory(dir=Path(output).parent) as tmp:
        provisional = str(Path(tmp) / "provisional")
        command = [
            zig,
            "build-exe",
            "-flld",
            "-fstrip",
            "-lc",
            "-O" + optimize,
            "-target",
            target,
            "--verbose-link",
            "--cache-dir",
            tmp,
            "-femit-bin=" + provisional,
            *inputs,
        ]
        result = subprocess.run(command, check=False, stderr=subprocess.PIPE, text=True)
        if result.returncode:
            sys.exit(result.stderr)
        paths = [tmp, *inputs, os.getenv("ZIG_GLOBAL_CACHE_DIR", str(Path.home()))]
        links = [
            linker_args(line, paths)
            for line in result.stderr.splitlines()
            if line.startswith("ld.lld ")
        ]
        candidates = [
            argv
            for argv in links
            if "-o" in argv and argv[argv.index("-o") + 1] == provisional
        ]
        if len(candidates) != 1:
            sys.exit("Expected a single Zig ELF linker command for the server")
        argv = candidates[0]
        argv[argv.index("-o") + 1] = output
        raw = str(Path(tmp) / "link.map")
        subprocess.run([zig, *argv, "-Map=" + raw], check=True)
        save_map(output, raw, link_map, elf_functions, analysis)


if __name__ == "__main__":
    main(*sys.argv[1:])
