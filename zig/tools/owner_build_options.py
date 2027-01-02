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

"""Public build flags shared by the lake and read-session qualification tools."""

import argparse
import re
import sys


class _MemoryOverrides(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        if getattr(namespace, self.dest) is not None:
            parser.error("supply --memory-overrides only once")
        # Restrict receipt contents to artifact names and positive integer sizes.
        # compile_memory.zig resolves the actual build graph and scheduler limit.
        seen = set()
        for item in values.split(","):
            if not re.fullmatch(
                r"[A-Za-z0-9_][A-Za-z0-9_-]*=[1-9][0-9]*(?:[KMGT]i?B|B)?", item
            ):
                parser.error(
                    "expected --memory-overrides NAME=SIZE,... "
                    "(e.g. antfly-storage-engine=11GiB)"
                )
            name = item.split("=", 1)[0]
            if name == "inference":
                name = "antfly-inference-core"
            if name in seen:
                parser.error("duplicate compiler artifact in --memory-overrides")
            seen.add(name)
        setattr(namespace, self.dest, values)


def add_owner_build_options(parser):
    parser.add_argument(
        "--no-local-inference",
        dest="local_inference",
        action="store_false",
        help="Build with -Dlocal-inference=false.",
    )
    parser.add_argument(
        "--memory-overrides",
        action=_MemoryOverrides,
        metavar="NAME=SIZE,...",
        help="Override Zig compiler reservations, e.g. antfly-storage-engine=11GiB.",
    )


def owner_build_flags(args):
    flags = []
    if not args.local_inference:
        flags.append("-Dlocal-inference=false")
    if args.memory_overrides is not None:
        flags.append(f"-Dmemory-overrides={args.memory_overrides}")
    return flags


if __name__ == "__main__":
    # The MinIO shell fixture consumes one validated argument per line.
    parser = argparse.ArgumentParser(
        prog="test-lake-s3-integration.sh", allow_abbrev=False, add_help=False
    )
    add_owner_build_options(parser)
    if sys.argv.count("--no-local-inference") > 1:
        parser.error("supply --no-local-inference only once")
    for flag in owner_build_flags(parser.parse_args()):
        print(flag)
