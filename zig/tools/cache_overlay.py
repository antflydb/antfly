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

"""Copy-on-write source overlays and compiler-state parsing for cache checks."""

import platform
import re
import shutil
from pathlib import Path


def shared_sql_compiler(optimize, linux_baseline=False):
    # Assert the same production graph as sharedSqlCompiler, including the
    # Linux Fast performance exception. Benchmark-only targets don't count.
    system, arch = (
        ("Linux", "x86_64")
        if linux_baseline
        else (platform.system(), platform.machine())
    )
    return ((system, arch) == ("Linux", "x86_64") and optimize == "debug") or (
        (system, arch) == ("Darwin", "arm64") and optimize in ("debug", "fast")
    )


def link_children(source, destination):
    destination.mkdir()
    for child in source.iterdir():
        if child.name not in {
            ".git",
            ".worktrees",
            ".zig-cache",
            ".zig-global-cache",
            "zig-out",
        }:
            (destination / child.name).symlink_to(
                child, target_is_directory=child.is_dir()
            )


def own(root, relative):
    path = root
    for part in Path(relative).parts[:-1]:
        path /= part
        if path.is_symlink():
            original = path.resolve()
            path.unlink()
            link_children(original, path)
    path = root / relative
    if path.is_symlink():
        original = path.resolve()
        path.unlink()
        shutil.copyfile(original, path)
    return path


def freeze_zig_sources(source, destination):
    """Detach all authored Zig inputs, including root build helpers and tests."""
    files = list(source.glob("*.zig"))
    for family in ("lib", "pkg", "build_support"):
        files.extend((source / family).rglob("*.zig"))
    return [own(destination, path.relative_to(source)) for path in files]


def compile_state(output, kind, name, optimize="debug"):
    match = re.search(
        rf"compile {kind} {re.escape(name)} {re.escape(optimize)} \S+ (cached|success)\b",
        output,
    )
    if not match:
        raise RuntimeError(
            f"missing {optimize} compiler result for {name}; inspect retained log"
        )
    return match[1]
