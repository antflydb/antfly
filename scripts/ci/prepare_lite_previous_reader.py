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

"""Build the pinned pre-ownership reader for cross-version open regressions."""

from __future__ import annotations

import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import sys

# Last main before resolver execution ownership / retired identities in #1114.
REVISION = "e8666a5b758e1e588a6b2b74b260212e984b40a9"
BUILD_SHA256 = "7c607d6bd765beda4d4b33a1ce41e4b0d5ec6fe6f9c531cdefb4081ecb15c26a"
METADATA_FIX_SHA256 = "8113db112725765e1991bb7ca842a8427f6d3f76d2b7a4651487ef7993036103"
FIXED_BUILD_SHA256 = "0719e26ab8c4abfe1cdecf83f6bb1326f984351315cd94340e36618859b956cd"


def prepare_previous_reader_build(previous: Path) -> None:
    # Backport two build-graph fixes. #1173 removed a duplicate metadata link.
    # #1129 propagated strip to provider archives after binding their imports.
    # At REVISION the same strip walker lives in pkg/antfly/build/runtime.zig.
    build = previous / "zig/embedded.build.zig"
    original = build.read_bytes()
    digest = hashlib.sha256(original).hexdigest()
    if digest == FIXED_BUILD_SHA256:
        return
    if digest not in (BUILD_SHA256, METADATA_FIX_SHA256):
        raise RuntimeError("unexpected pinned previous-reader embedded build contents")
    fixed = original.replace(
        b"    shared.build_info.link(embedded.libantfly_link_mod);\n", b"", 1
    )
    shared = (
        b"    const shared = dependencies.create(b, asking_build_zig) orelse return;\n"
    )
    fixed = fixed.replace(
        b"    defer source_owner.finalize(b);\n" + shared,
        shared + b"    defer {\n"
        b"        source_owner.finalize(b);\n"
        b'        if (shared.strip) @import("pkg/antfly/build/runtime.zig").stripBuildGraph(b);\n'
        b"    }\n",
        1,
    )
    if hashlib.sha256(fixed).hexdigest() != FIXED_BUILD_SHA256:
        raise RuntimeError("unexpected previous-reader build repair result")
    build.write_bytes(fixed)


def prepare_previous_reader_dependencies(root: Path, previous: Path, env: dict) -> None:
    # Keep compiler output isolated, but seed the same hash-verified source
    # archives prepared by CI. The historical checkout predates this helper.
    source_cache = Path(
        os.environ.get("ZIG_GLOBAL_CACHE_DIR", str(root / "zig/.zig-cache/global"))
    ).resolve()
    command = [
        sys.executable,
        str(root / "scripts/ci/prepare_zig_dependencies.py"),
        "--root",
        str(previous / "zig"),
        "--cache",
        env["ZIG_GLOBAL_CACHE_DIR"],
        "--seed",
        str(source_cache / "p"),
    ]
    if os.environ.get("CI") == "true":
        # Missing inventory entries must fail here, not silently reintroduce
        # an upstream fetch during a supposedly prepared compatibility build.
        command.append("--offline")
    subprocess.run(command, cwd=root, env=env, check=True)


def main(*, strip: bool = False) -> None:
    root = Path(__file__).resolve().parents[2]
    previous = root / ".worktrees" / "reader-baseline-e8666a5b75"
    if subprocess.run(
        ["git", "cat-file", "-e", f"{REVISION}^{{commit}}"],
        cwd=root,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    ).returncode:
        subprocess.run(
            ["git", "fetch", "--no-tags", "--depth=1", "origin", REVISION],
            cwd=root,
            check=True,
        )
    if previous.exists():
        head = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=previous, text=True
        ).strip()
        if head != REVISION:
            raise RuntimeError(f"unexpected previous-reader worktree head: {head}")
    else:
        subprocess.run(
            ["git", "worktree", "add", "--detach", str(previous), REVISION],
            cwd=root,
            check=True,
        )
    prepare_previous_reader_build(previous)
    env = dict(
        os.environ,
        TZ="UTC0",
        ZIG_LOCAL_CACHE_DIR=str(previous / "zig/.zig-cache"),
        ZIG_GLOBAL_CACHE_DIR=str(previous / "zig/.zig-cache/global"),
    )
    prepare_previous_reader_dependencies(root, previous, env)
    subprocess.run(
        [
            sys.executable,
            "tools/run_bounded_zig_build.py",
            "build",
            "capi",
            "-Dembedded-only=true",
            "-Dlite-local-inference-runtime=false",
            f"-Dstrip={str(strip).lower()}",
            "-Dmetal=false",
            "-Dcuda=false",
            "-j1",
        ],
        cwd=previous / "zig",
        env=env,
        check=True,
    )
    extension = ".dylib" if sys.platform == "darwin" else ".so"
    library = previous / "zig" / "zig-out" / "lib" / f"libantfly{extension}"
    if not library.is_file():
        raise RuntimeError(f"previous-reader library missing: {library}")
    print(library)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--strip", action="store_true", help="omit native debug information"
    )
    main(strip=parser.parse_args().strip)
