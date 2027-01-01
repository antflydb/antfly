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

"""Link a native Mach-O probe with the same system linker used by the C API."""

import argparse
import json
import subprocess
import sys
from pathlib import Path

from macho_merged_globals import prepare_entry_object
from server_link_map import macho_functions, save_map

# ld64 emits this when a large test binary's unwind tables exceed what the
# compact unwind format can encode. Exception handling still works through
# the full DWARF tables, so it is not an error, but the build's Run step
# treats any stderr output as failure.
BENIGN_LD_WARNINGS = (
    "__eh_frame section too large (max 16MB) to encode dwarf unwind offsets",
    "-ld_classic is deprecated and will be removed",
)

parser = argparse.ArgumentParser()
parser.add_argument("--arch", required=True)
parser.add_argument("--deployment", required=True)
parser.add_argument("--sdk", required=True)
parser.add_argument("--object", required=True)
parser.add_argument("--output", required=True)
parser.add_argument("--linker", default="/usr/bin/ld")
parser.add_argument("--map")
parser.add_argument("--analysis-map")
parser.add_argument("inputs", nargs=argparse.REMAINDER)
args = parser.parse_args()
with open(args.sdk + "/SDKSettings.json") as source:
    sdk_version = json.load(source)["Version"]
inputs = args.inputs[1:] if args.inputs[:1] == ["--"] else args.inputs
command = [
    args.linker,
    "-arch",
    args.arch,
    "-platform_version",
    "macos",
    args.deployment,
    sdk_version,
    "-syslibroot",
    args.sdk,
    "-dead_strip",
    "-adhoc_codesign",
    "-o",
    args.output,
    str(prepare_entry_object(Path(args.object), Path(args.output))),
    *inputs,
    "-lSystem",
]
if args.map:
    raw = Path(args.map + ".raw")
    command.extend(["-x", "-map", str(raw)])
apple_ld = args.linker == "/usr/bin/ld"
result = subprocess.run(
    command + (["-no_snapshot"] if apple_ld else []),
    check=False,
    stderr=subprocess.PIPE,
    text=True,
)
if result.returncode and "unknown option: -no_snapshot" in result.stderr:
    result = subprocess.run(command, check=False, stderr=subprocess.PIPE, text=True)
# Some versions of the modern linker assert on legal private Debug symbols
# in the relocatable entry object and its archives. Retry only this assertion,
# with exactly the same object graph and link flags.
symbol_string_assertion = (
    "Assertion failed: (name.size() <= maxLength), "
    "function makeSymbolStringInPlace, file SymbolString.cpp"
)
if apple_ld and result.returncode and symbol_string_assertion in result.stderr:
    fallback = subprocess.run(
        [command[0], "-ld_classic", *command[1:]],
        check=False,
        stderr=subprocess.PIPE,
        text=True,
    )
    if fallback.returncode:
        print(result.stderr, file=sys.stderr, end="")
    result = fallback
for line in result.stderr.splitlines():
    if not any(warning in line for warning in BENIGN_LD_WARNINGS):
        print(line, file=sys.stderr)
if result.returncode != 0:
    sys.exit(result.returncode)
if args.map:
    save_map(args.output, raw, args.map, macho_functions, args.analysis_map)
    raw.unlink()
