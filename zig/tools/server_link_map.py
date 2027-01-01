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

"""Keep live function ranges from the final link, without build paths or data."""

import hashlib
import re
import shutil


def macho_functions(lines):
    text = None
    symbols = False
    for line in lines:
        if line.startswith("# Dead Stripped Symbols"):
            break
        if line.startswith("# Symbols:"):
            symbols = True
        if not line.startswith("0x"):
            continue
        if not symbols:
            fields = line.split()
            if fields[2:] == ["__TEXT", "__text"]:
                start, size = (int(field, 16) for field in fields[:2])
                text = range(start, start + size)
            continue
        match = re.match(r"(0x\w+)\s+(0x\w+)\s+\[\s*\d+\]\s+(.+)", line)
        if match and text:
            address, size, name = match.groups()
            start, length = int(address, 16), int(size, 16)
            if start in text and length and start + length <= text.stop:
                yield start, length, name


def elf_functions(lines):
    for line in lines:
        if ":(.text." not in line:
            continue
        address, _, size, _, section = line.split(None, 4)
        name = section.rsplit(":(.text.", 1)[1].rstrip()
        if name.endswith(")") and int(size, 16):
            yield int(address, 16), int(size, 16), name[:-1]


def save_map(binary, raw_map, output, functions, analysis=None):
    digest = hashlib.sha256()
    with open(binary, "rb") as image:
        for block in iter(lambda: image.read(1024 * 1024), b""):
            digest.update(block)
    with open(raw_map, errors="replace") as lines, open(output, "w") as out:
        count = 0
        for start, size, name in functions(lines):
            print(f"{start:x} {start + size:x} {name}", file=out)
            count += 1
        # A partial write must never look like a complete map.
        print("# sha256", digest.hexdigest(), "functions", count, file=out)
    if analysis:
        with open(raw_map, "rb") as src, open(analysis, "wb") as dst:
            shutil.copyfileobj(src, dst)
            dst.write(f"\n# binary-sha256 {digest.hexdigest()}\n".encode())


def lookup(lines, pc):
    for line in lines:
        if line.startswith("#"):
            continue
        start, end, name = line.rstrip().split(" ", 2)
        address = int(start, 16)
        if address <= pc < int(end, 16):
            return f"{name} + 0x{pc - address:x}"
    return None


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Resolve a link-time hexadecimal PC")
    parser.add_argument("map")
    parser.add_argument("pc", type=lambda value: int(value, 16))
    args = parser.parse_args()
    with open(args.map) as lines:
        frame = lookup(lines, args.pc)
    if not frame:
        parser.error("address outside mapped function ranges")
    print(frame)
