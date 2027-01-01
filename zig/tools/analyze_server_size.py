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

"""Compare live ranges in private Apple ld and ELF LLD maps, without rebuilding."""

import argparse
import hashlib
import heapq
import json
import mmap
import re
import struct
from collections import Counter, defaultdict
from pathlib import Path


def segments(image):
    """Return file-backed virtual address intervals for little-endian 64-bit images."""
    if image[:6] == b"\x7fELF\x02\x01":
        offset = struct.unpack_from("<Q", image, 32)[0]
        stride, count = struct.unpack_from("<HH", image, 54)
        for i in range(count):
            kind, _, file_pos, addr, _, size = struct.unpack_from(
                "<IIQQQQ", image, offset + i * stride
            )
            if kind == 1 and size:  # PT_LOAD
                yield addr, addr + size, file_pos
    elif image[:4] == b"\xcf\xfa\xed\xfe":
        pos = 32
        for _ in range(struct.unpack_from("<I", image, 16)[0]):
            cmd, length = struct.unpack_from("<II", image, pos)
            if cmd == 0x19:  # LC_SEGMENT_64
                addr, _, file_pos, size = struct.unpack_from("<QQQQ", image, pos + 24)
                if size:
                    yield addr, addr + size, file_pos
            pos += length
    else:
        raise ValueError("expected a 64-bit little-endian Mach-O or ELF binary")


def owner(path):
    return Path(path.strip().split(".a(", 1)[0]).name.removesuffix(".a")


def apple_ranges(lines):
    units = {}
    sections = []
    symbol = re.compile(r"(0x\w+)\s+(0x\w+)\s+\[\s*(\d+)\]\s+(.+)")
    for line in lines:
        if line.startswith("# Dead Stripped Symbols"):
            break
        if line.startswith("["):
            index, path = line[1:].split("]", 1)
            units[int(index)] = owner(path)
        if not line.startswith("0x"):
            continue
        match = symbol.match(line)
        if not match:
            fields = line.split()
            if fields[2:] in (
                ["__TEXT", "__text"],
                ["__TEXT", "__const"],
                ["__DATA_CONST", "__const"],
                ["__TEXT", "__cstring"],
            ):
                addr, size = (int(x, 16) for x in fields[:2])
                sections.append((addr, addr + size, ",".join(fields[2:])))
            continue
        raw_addr, raw_size, index, name = match.groups()
        addr, size = int(raw_addr, 16), int(raw_size, 16)
        for start, stop, section in sections:
            if start <= addr and addr + size <= stop and size:
                yield addr, size, section, units[int(index)], name.removeprefix("l_")
                break


def elf_ranges(lines):
    # LLD input section rows survive stripping, even when local symbols do not.
    pattern = re.compile(r"(.+):\((\.text|\.rodata|\.data\.rel\.ro)(?:\.(.*))?\)$")
    for line in lines:
        if ":(" not in line:
            continue
        fields = line.split(None, 4)
        if len(fields) != 5 or not (match := pattern.fullmatch(fields[4].rstrip())):
            continue
        path, section, name = match.groups()
        size = int(fields[2], 16)
        if size:
            yield int(fields[0], 16), size, section, owner(path), name or ""


def overlap(groups, limit):
    total = 0
    rows = []
    for units, name in groups.values():
        if len(units) < 2:
            continue
        excess = sum(units.values()) - max(units.values())
        total += excess
        rows.append({"bytes": excess, "name": name, "units": dict(units)})
    return total, heapq.nlargest(limit, rows, key=lambda item: item["bytes"])


def summarize(image, ranges, limit):
    spans = list(segments(image))
    by_unit = defaultdict(Counter)
    groups = {key: {} for key in ("same_name", "identical_code", "identical_data")}
    specializations = Counter()
    seen = set()

    def record(kind, key, unit, name, size):
        entries = groups[kind]
        if key not in entries:
            entries[key] = Counter(), name
        entries[key][0][unit] += size

    for addr, size, section, unit, name in ranges:
        if (addr, size) in seen:
            continue  # aliases
        seen.add((addr, size))
        for start, end, pos in spans:
            if start <= addr and addr + size <= end:
                offset = pos + addr - start
                break
        else:
            raise ValueError(f"unmapped range at {addr:#x}")
        if offset + size > len(image):
            raise ValueError("truncated binary")
        code = section in (".text", "__TEXT,__text")
        by_unit[unit]["code" if code else "data"] += size
        if code and name:
            record("same_name", name, unit, name, size)
            if "(" in name or "__anon_" in name or "__func_" in name:
                specializations[name] += size
        if code or size >= 64:
            digest = hashlib.sha256(image[offset : offset + size]).digest()
            record(
                "identical_code" if code else "identical_data",
                (section, digest),
                unit,
                name or section,
                size,
            )
    if not seen:
        raise ValueError("no live input ranges, use -Dserver-analysis-map=true")
    totals = {"binary": len(image)}
    largest = {}
    for key, entries in groups.items():
        totals[key], largest[key] = overlap(entries, limit)
    return {
        "totals": totals,
        "units": dict(by_unit),
        "largest": largest,
        "possible_specializations": specializations.most_common(limit),
    }


def analyze(binary, link_map, limit, allow_raw=False):
    with (
        open(binary, "rb") as f,
        mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as image,
    ):
        with open(link_map, "rb") as raw:
            raw.seek(max(0, raw.seek(0, 2) - 100))
            footer = raw.read().splitlines()[-1:]
            if footer and footer[0].startswith(b"# binary-sha256 "):
                if footer[0].split()[-1] != hashlib.sha256(image).hexdigest().encode():
                    raise ValueError("analysis map belongs to a different binary")
            elif not allow_raw:
                raise ValueError(
                    "missing analysis map checksum, use --raw for original linker output"
                )
        with open(link_map, errors="replace") as lines:
            parser = elf_ranges if image[:4] == b"\x7fELF" else apple_ranges
            return summarize(image, parser(lines), limit)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("map")
    parser.add_argument("--before", nargs=2, metavar=("BINARY", "MAP"))
    parser.add_argument("--top", type=int, default=10)
    parser.add_argument(
        "--raw", action="store_true", help="allow unverified original linker maps"
    )
    args = parser.parse_args()
    try:
        result = analyze(args.binary, args.map, args.top, args.raw)
        if args.before:
            old = analyze(*args.before, args.top, args.raw)
            result["delta"] = {
                k: v - old["totals"][k] for k, v in result["totals"].items()
            }
            result["unit_delta"] = {
                unit: {
                    k: result["units"].get(unit, {}).get(k, 0)
                    - old["units"].get(unit, {}).get(k, 0)
                    for k in ("code", "data")
                }
                for unit in old["units"].keys() | result["units"].keys()
            }
    except (OSError, ValueError, struct.error, KeyError) as error:
        parser.error(str(error))
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
