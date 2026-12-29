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
import sys
from collections import Counter
from pathlib import Path

from measure_json_wire import ROOT, run

FAMILIES = (
    "OpenApiScanner(",
    "openApiBody",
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


def attribute(lines):
    # Darwin nm does not give function sizes. Use adjacent text addresses on
    # both platforms so padding is included consistently. Drop the final symbol.
    counts, sizes = Counter(), Counter()
    previous = None
    for line in lines:
        match = re.match(r"^([0-9a-fA-F]+) [tT] (.+)$", line)
        if not match:
            continue
        address = int(match[1], 16)
        if previous:
            start, symbol = previous
            if address > start:
                for family in FAMILIES:
                    if family in symbol:
                        counts[family] += 1
                        sizes[family] += address - start
                        break
        previous = address, match[2]
    if not sizes:
        raise RuntimeError("No matching JSON text symbols")
    return {
        k: {"count": counts[k], "estimated_bytes": v} for k, v in sizes.most_common()
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sample", choices=["client", "server", "populated", "corpus"])
    parser.add_argument(
        "--reader", choices=["descriptor", "standard", "handler"], default="descriptor"
    )
    parser.add_argument(
        "--nm-file", type=Path, help="Read a saved nm -n listing instead of building"
    )
    args = parser.parse_args()
    if args.nm_file:
        listing = args.nm_file.read_text()
    else:
        flags = (
            ["-Dcorpus=true"]
            if args.sample == "corpus"
            else [f"-Dreader={args.reader}", f"-Dsample={args.sample}"]
        )
        run(
            sys.executable,
            "tools/run_bounded_zig_build.py",
            "--",
            "build",
            "--build-file",
            "json_wire.build.zig",
            "-Dstrip=false",
            "-Doptimize=debug",
            *flags,
        )
        listing = run("nm", "-n", ROOT / "zig-out/bin/json-wire")
    print(json.dumps(attribute(listing.splitlines()), indent=2))


if __name__ == "__main__":
    main()
