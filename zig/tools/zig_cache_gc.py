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

"""Retire superseded outputs in a reusable Zig 0.17 worktree cache."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path

DIGEST = re.compile(r"[0-9a-f]{32}")
OUTPUT = re.compile(rb'^    \.discovered_hash = "([0-9a-f]{32})",$', re.MULTILINE)
INPUT = re.compile(rb'^    \.input_hash = "([0-9a-f]{32})",$', re.MULTILINE)
ACTIVITY = Path(__file__).resolve().parents[2] / "scripts/cache_gc_activity.sh"
INDEX = "antfly-outputs-v1.json"


def manifests(cache: Path) -> dict[str, list[int]]:
    """Fingerprint manifests, including rewrites that don't change their length."""
    result = {}
    for name in ("h", "o"):
        if (cache / name).is_symlink():
            raise ValueError("redirected cache directory")
    for entry in (cache / "h").iterdir():
        if entry.name == "timestamp":
            continue
        if (
            not DIGEST.fullmatch(entry.name)
            or entry.is_symlink()
            or not entry.is_file()
        ):
            raise ValueError(f"unexpected manifest {entry}")
        st = entry.stat()
        result[entry.name] = [st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]
    return result


def discover(zig: str, cache: Path, changed: list[str]) -> dict[str, str]:
    # Use Zig's own decoder. Never infer an output from a filename or its age.
    result = {}
    for start in range(0, len(changed), 32):
        batch = changed[start : start + 32]
        data = subprocess.check_output(
            [zig, "cache-cat", *(cache / "h" / key for key in batch)],
            stderr=subprocess.PIPE,
        )
        outputs = OUTPUT.findall(data)
        if INPUT.findall(data) != [key.encode() for key in batch] or len(
            outputs
        ) != len(batch):
            raise ValueError("unrecognized zig cache-cat output")
        result.update((key, digest.decode()) for key, digest in zip(batch, outputs))
    return result


def idle(root: Path) -> bool:
    # Also check direct zig invocations, which don't acquire our wrapper lock.
    probe = subprocess.run(
        [
            "bash",
            "-c",
            'source "$1" || exit 2; build_active_in "$2"',
            "gc",
            ACTIVITY,
            root,
        ],
        capture_output=True,
    )
    return probe.returncode == 1 and not probe.stderr


def collect(zig: str, cache: Path, *, preview: bool = False) -> None:
    index = cache / INDEX
    if cache.is_symlink() or index.is_symlink() or not (cache / "h").is_dir():
        return
    previous = json.loads(index.read_text()) if index.exists() else {}
    if not isinstance(previous, dict) or not all(
        isinstance(entry, list)
        and len(entry) == 2
        and isinstance(entry[1], str)
        and DIGEST.fullmatch(entry[1])
        for entry in previous.values()
    ):
        raise ValueError("invalid manifest index")
    stamps = manifests(cache)
    changed = [
        key for key, stamp in stamps.items() if previous.get(key, [None])[0] != stamp
    ]
    if not changed and stamps.keys() == previous.keys():
        return
    outputs = discover(zig, cache, changed)
    for key in stamps.keys() - outputs.keys():
        outputs[key] = previous[key][1]

    # Only retire a previously observed mapping when the SAME manifest now
    # points at a different, materialized output. Unknown o/ entries stay put.
    objects = cache / "o"
    candidates = {
        previous[key][1]
        for key in changed
        if key in previous
        and previous[key][1] != outputs[key]
        and (objects / outputs[key]).is_dir()
        and not (objects / outputs[key]).is_symlink()
    }
    candidates.difference_update(outputs.values())
    candidates.difference_update(stamps)
    if candidates:
        # Other manifests can consume an output as an input even if they do
        # not produce it. Paths in 0.17 manifests contain literal hex digests.
        for key in stamps:
            candidates.difference_update(
                match.decode()
                for match in re.findall(
                    rb"o[/\\]([0-9a-f]{32})", (cache / "h" / key).read_bytes()
                )
            )
        if candidates and not idle(cache.parent):
            return
    if cache.is_symlink() or manifests(cache) != stamps:
        return
    for digest in sorted(candidates):
        path = objects / digest
        if path.is_symlink() or not path.is_dir():
            continue
        # Limit eviction to flat compiler output directories. Generated trees,
        # symlinks, package downloads and arbitrary custom step data stay put.
        files = list(path.iterdir())
        if any(item.is_symlink() or not item.is_file() for item in files):
            continue
        if not any(
            item.suffix in {".o", ".obj", ".a", ".lib"} or os.access(item, os.X_OK)
            for item in files
        ):
            continue
        if preview:
            print(f"Zig cache: would retire {path}", file=sys.stderr)
        else:
            shutil.rmtree(path)
            print(f"Zig cache: retired {path}", file=sys.stderr)
    if not preview:
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            staged = Path(tmp) / INDEX
            staged.write_text(
                json.dumps(
                    {key: [stamp, outputs[key]] for key, stamp in stamps.items()}
                )
            )
            staged.replace(index)


def run(zig: str, build: Callable[[], int]) -> int:
    """Share a lock during builds. Only the last successful builder may sweep."""
    import fcntl

    cache = Path.cwd() / ".zig-cache"
    global_cache = os.environ.get("ZIG_GLOBAL_CACHE_DIR")
    if global_cache and Path(global_cache).resolve() == cache:
        return build()
    try:
        cache.mkdir(exist_ok=True)
        fd = os.open(cache, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        return build()
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
        except OSError:
            return build()
        result = build()
        if result == 0:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                if os.path.samestat(os.fstat(fd), cache.stat()):
                    collect(
                        zig,
                        cache,
                        preview=os.environ.get("ANTFLY_ZIG_CACHE_GC") == "dry-run",
                    )
            except BlockingIOError:
                pass
            except (
                OSError,
                ValueError,
                TypeError,
                KeyError,
                IndexError,
                subprocess.SubprocessError,
            ) as exc:
                print(f"Skipping Zig cache cleanup: {exc}", file=sys.stderr)
        return result
    finally:
        os.close(fd)
