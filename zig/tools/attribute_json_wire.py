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

"""Estimate non-inlined Debug code size by symbol family on Linux or macOS."""

import argparse
import json
import re
import time
from collections import Counter
from pathlib import Path

from measure_json_wire import ROOT, build_command, rss, run

FAMILIES = (
    "OpenApiScanner(",
    "openApiBody",
    "openApiRecordResponse",
    "fromResponse",
    "decodeOwnedRecord",
    "objectHasAnyKey",
    "objectStringEquals",
    "openApiReadValueFields",
    "OpenApiValueField.reader",
    "openApiParseObjectFromValue",
    "openApiParseObject",
    "json.static.innerParseFromValue",
    "json.static.innerParse__",
    "json.Scanner",
    "json.Stringify.write__",
    ".jsonStringify__",
    "openApiWriteObject",
    "OpenApiWriteField.emitter",
    "openApiWriteFields",
    "record_layout.adapter",
    "record_layout.get",
    "Parser.readRecord",
    "Parser.readField",
    "Parser.readNested",
    "Parser.readMap",
    "Parser.parseSlice",
    "Parser.recordSlice",
    "Parser.customValue",
    "array_list.Aligned(types.",
    "openApiEnumFromString",
    ".jsonParse__",
)


def text_spans(lines):
    # Darwin nm does not give function sizes. Use adjacent text addresses on
    # both platforms so padding is included consistently. Drop the final symbol.
    previous = None
    for line in lines:
        if line.endswith(":"):  # nm starts each archive member at a new base.
            previous = None
            continue
        match = re.match(r"^([0-9a-fA-F]+) [tT] (.+)$", line)
        if not match:
            continue
        address = int(match[1], 16)
        if previous:
            start, symbol = previous
            if address > start:
                yield symbol, address - start
        previous = address, match[2]


def map_sizes(lines, top):
    """Count direct map methods, excluding callers and unrelated nested types."""
    sizes, counts = Counter(), Counter()
    for symbol, size in text_spans(lines):
        name = symbol.removeprefix("l_").removeprefix("_")
        if not name.startswith(("hash_map.Custom(", "array_hash_map.Custom(")):
            continue
        # Match the closing parenthesis of Custom, even with generic arguments.
        depth = 0
        for i, char in enumerate(name):
            if char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
                if depth == 0:
                    key = name[: i + 1]
                    sizes[key] += size
                    counts[key] += 1
                    break
    return {
        "estimated_bytes": sum(sizes.values()),
        "distinct_signatures": len(sizes),
        "largest": {
            k: {"methods": counts[k], "estimated_bytes": v}
            for k, v in sizes.most_common(top)
        },
    }


def attribute(lines, *, top=None):
    counts, sizes = Counter(), Counter()
    for symbol, size in text_spans(lines):
        if top is not None:
            family = re.split(r"__|\(", symbol.removeprefix("_"), maxsplit=1)[0]
        else:
            family = next((f for f in FAMILIES if f in symbol), None)
            if family is None:
                continue
        counts[family] += 1
        sizes[family] += size
    if not sizes:
        raise RuntimeError("No matching text symbols")
    return {
        k: {"count": counts[k], "estimated_bytes": v} for k, v in sizes.most_common(top)
    }


def unit_flags(sample, reader):
    if sample == "corpus":
        return ["-Dcorpus=true"]
    if sample in ("internal", "structures"):
        return [
            "-Dinternal=true",
            f"-Dstructures={str(sample == 'structures').lower()}",
        ]
    return [f"-Dreader={reader}", f"-Dsample={sample}"]


def rank_units(reader, top):
    """Rank units by measured compiler cost and families within each by text.

    RSS and wall time belong to a compilation. Rebuild just the executable
    with warm dependencies for each measurement.
    """
    units = {}
    exe = ROOT / "zig-out/bin/json-wire"
    for sample in ("client", "server", "populated", "internal", "structures"):
        cmd = [
            *build_command(),
            "-Dstrip=false",
            "-Doptimize=debug",
            "--summary",
            "all",
            *unit_flags(sample, reader),
        ]
        run(*cmd)
        start = time.monotonic()
        log = run(*cmd, f"-Drevision={time.time_ns()}")
        elapsed = time.monotonic() - start
        match = re.search(r"compile exe json-wire .*? success (\S+) MaxRSS:(\S+)", log)
        if not match:
            raise RuntimeError(log)
        symbols = run("nm", "-n", exe).splitlines()
        units[sample] = {
            "wall_s": round(elapsed, 3),
            "compiler": match[1],
            "peak_bytes": rss(match[2]),
            "families": attribute(symbols, top=top),
            "maps": map_sizes(symbols, top),
        }
    return {
        "by_wall_time": sorted(units, key=lambda k: units[k]["wall_s"], reverse=True),
        "by_peak_rss": sorted(
            units, key=lambda k: units[k]["peak_bytes"], reverse=True
        ),
        "units": units,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "sample",
        nargs="?",
        choices=["client", "server", "populated", "corpus", "internal", "structures"],
    )
    parser.add_argument(
        "--reader", choices=["descriptor", "standard", "handler"], default="descriptor"
    )
    parser.add_argument(
        "--nm-file", type=Path, help="Read a saved nm -n listing instead of building"
    )
    parser.add_argument(
        "--top", type=int, help="Show N largest symbol families across all modules"
    )
    parser.add_argument(
        "--rank-units",
        action="store_true",
        help="Rank isolated Debug builds by time and peak RSS, with top text families",
    )
    parser.add_argument(
        "--maps", action="store_true", help="Rank hash maps by full type signature"
    )
    args = parser.parse_args()
    if args.top is not None and args.top < 1:
        parser.error("--top must be positive")
    if args.rank_units:
        if args.nm_file or args.sample:
            parser.error("--rank-units builds its own sample set")
        print(json.dumps(rank_units(args.reader, args.top or 10), indent=2))
        return
    if args.sample in ("internal", "structures") and args.top is None:
        args.top = 10
    if not args.nm_file and not args.sample:
        parser.error("choose a sample to build or supply --nm-file")
    if args.nm_file:
        listing = args.nm_file.read_text()
    else:
        flags = unit_flags(args.sample, args.reader)
        run(
            *build_command(),
            "-Dstrip=false",
            "-Doptimize=debug",
            *flags,
        )
        listing = run("nm", "-n", ROOT / "zig-out/bin/json-wire")
    if args.maps:
        print(json.dumps(map_sizes(listing.splitlines(), args.top or 10), indent=2))
    else:
        print(json.dumps(attribute(listing.splitlines(), top=args.top), indent=2))


if __name__ == "__main__":
    main()
