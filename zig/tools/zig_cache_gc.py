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

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple

DIGEST = re.compile(r"[0-9a-f]{32}")
OUTPUT = re.compile(rb'^    \.discovered_hash = "([0-9a-f]{32})",$', re.MULTILINE)
INPUT = re.compile(rb'^    \.input_hash = "([0-9a-f]{32})",$', re.MULTILINE)
ACTIVITY = Path(__file__).resolve().parents[2] / "scripts/cache_gc_activity.sh"
INDEX = "antfly-outputs-v2.json"
REF = re.compile(rb"o[/\\]([0-9a-f]{32})")
PATH = re.compile(rb"\.prefix = [0-9]+, \.path = .*$", re.MULTILINE)


class Entry(NamedTuple):
    stamp: list[int]
    output: str
    signature: str
    inputs: list[str]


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


def discover(zig: str, cache: Path, changed: list[str]) -> dict[str, tuple[str, str]]:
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
        # Separate a target's stable input paths from the output hashes
        # embedded in them. Discovery order varies with compiler scheduling.
        begin = 0
        for key, match in zip(batch, OUTPUT.finditer(data)):
            paths = PATH.findall(data, begin, match.start())
            # Zig regenerates builtin.zig under a new b/ hash for each link.
            normalized = sorted(
                REF.sub(
                    b"o/*",
                    re.sub(rb'b/[0-9a-f]{32}/builtin\.zig"', b'b/*/builtin.zig"', path),
                )
                for path in paths
            )
            signature = (
                hashlib.sha256(b"\n".join(normalized)).hexdigest() if paths else ""
            )
            result[key] = match[1].decode(), signature
            begin = match.end()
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


def compiler_files(path: Path) -> tuple[str, ...]:
    """Only consider flat compiler artifacts, never redirected or generated trees."""
    if path.is_symlink() or not path.is_dir():
        return ()
    files = list(path.iterdir())
    if any(f.is_symlink() or not f.is_file() for f in files):
        return ()
    if not any(
        f.suffix in {".o", ".obj", ".a", ".lib"} or os.access(f, os.X_OK) for f in files
    ):
        return ()
    return tuple(sorted(f.name for f in files))


def read_index(index: Path) -> tuple[dict[str, Entry], dict[str, str]]:
    if not index.exists():
        return {}, {}
    data = json.loads(index.read_text())
    if not isinstance(data, dict) or not isinstance(data.get("entries"), dict):
        raise ValueError("invalid manifest index")
    entries = {key: Entry(*value) for key, value in data["entries"].items()}
    pending = data["pending"]
    for key, entry in entries.items():
        if not all(DIGEST.fullmatch(d) for d in (key, entry.output, *entry.inputs)):
            raise ValueError("invalid manifest index")
    if not isinstance(pending, dict) or not all(
        DIGEST.fullmatch(k) and DIGEST.fullmatch(v) for k, v in pending.items()
    ):
        raise ValueError("invalid pending outputs")
    return entries, pending


def successor(digest: str, replacements: dict[str, str]) -> str:
    seen = set()
    while digest in replacements and digest not in seen:
        seen.add(digest)
        digest = replacements[digest]
    return digest


def linked_replacements(
    objects: Path,
    entries: dict[str, Entry],
    added: set[str],
    unchanged: set[str],
    pending: dict[str, str],
) -> set[str]:
    """Propagate proven producer changes through the link graph, leaf first."""
    if not pending or not added:
        return set()
    removed = set()
    names = {}

    def target(entry, inputs):
        if entry.output not in names:
            names[entry.output] = compiler_files(objects / entry.output)
        return entry.signature, names[entry.output], tuple(sorted(inputs))

    # A new linker key is eligible only when its inputs match an existing
    # target after substituting known replacements. Never pair by basename.
    fresh = defaultdict(list)
    for key in added:
        entry = entries[key]
        if entry.inputs and entry.signature:
            fresh[target(entry, entry.inputs)].append(key)

    while fresh:
        matches = defaultdict(list)
        for key in unchanged - removed:
            entry = entries[key]
            if not entry.signature or not any(d in pending for d in entry.inputs):
                continue
            identity = target(entry, [successor(d, pending) for d in entry.inputs])
            if identity[1] and identity in fresh:
                matches[identity].append(key)
        if not matches:
            break
        for identity, old in matches.items():
            new = fresh.pop(identity)
            if len(old) == len(new) == 1:
                src, dst = entries[old[0]].output, entries[new[0]].output
                if src != dst:
                    pending[src] = dst
                    removed.add(old[0])
    return removed


def collect(zig: str, cache: Path, *, preview: bool = False, scope: str = "") -> None:
    index = cache / INDEX
    if cache.is_symlink() or index.is_symlink() or not (cache / "h").is_dir():
        return
    previous, pending = read_index(index)
    stamps = manifests(cache)
    changed = [
        key
        for key, stamp in stamps.items()
        if key not in previous or previous[key].stamp != stamp
    ]
    if not changed and stamps.keys() == previous.keys():
        return
    entries = {k: previous[k] for k in stamps.keys() & previous.keys()}
    objects = cache / "o"
    for key, (output, signature) in discover(zig, cache, changed).items():
        inputs = [d.decode() for d in REF.findall((cache / "h" / key).read_bytes())]
        entries[key] = Entry(
            stamps[key], output, scope + signature if signature else "", inputs
        )
        if (
            key in previous
            and previous[key].output != output
            and compiler_files(objects / output)
        ):
            pending[previous[key].output] = output

    # Never treat a currently produced digest as obsolete (including a revert).
    live = {entry.output for entry in entries.values()}
    replacements = {k: v for k, v in pending.items() if k not in live}
    retired = linked_replacements(
        objects,
        entries,
        stamps.keys() - previous.keys(),
        stamps.keys() - set(changed),
        replacements,
    )
    pending.update(replacements)
    # A consumer may skip several rebuilds of a library. Keep its mapping
    # current even when an intermediate library is eligible for deletion.
    for digest, replacement in pending.items():
        pending[digest] = successor(replacement, replacements)
    for key in retired:
        del entries[key]
    roots = set(entries)
    for entry in entries.values():
        roots.add(entry.output)
        roots.update(entry.inputs)
    candidates = pending.keys() - roots
    if retired or candidates:
        if not idle(cache.parent):
            return
        if cache.parent != Path.cwd() and not idle(Path.cwd()):
            return
    if cache.is_symlink() or manifests(cache) != stamps:
        return
    # Invalidate stale link manifests first. Zig may otherwise report a hit
    # for an executable that no longer exists, e.g. after reverting a change.
    if not preview:
        for key in retired:
            (cache / "h" / key).unlink()
    for digest in sorted(candidates):
        path = objects / digest
        if compiler_files(path):
            if preview:
                print(f"Zig cache: would retire {path}", file=sys.stderr)
            else:
                shutil.rmtree(path)
                print(f"Zig cache: retired {path}", file=sys.stderr)
        del pending[digest]
    if not preview:
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            staged = Path(tmp) / INDEX
            staged.write_text(json.dumps({"entries": entries, "pending": pending}))
            staged.replace(index)


def cache_for(arguments: list[str]) -> Path | None:
    """Accept only a private local cache in the current Git worktree."""
    cwd = Path.cwd()
    local = os.environ.get("ZIG_LOCAL_CACHE_DIR", ".zig-cache")
    global_dir = os.environ.get("ZIG_GLOBAL_CACHE_DIR")
    args = iter(arguments)
    for arg in args:
        if arg == "--":
            break
        flag, sep, value = arg.partition("=")
        if flag in ("--cache-dir", "--global-cache-dir"):
            value = value if sep else next(args, "")
            if not value:
                return None
            if flag == "--cache-dir":
                local = value
            else:
                global_dir = value
    try:
        return private_cache(cwd, local, global_dir)
    except (OSError, RuntimeError):
        # Unresolvable paths must not prevent Zig reporting its own error.
        return None


def private_cache(cwd: Path, local: str, global_dir: str | None) -> Path | None:
    cache = cwd / local
    if cache.resolve() != cache or cache.name == "zig-local":
        return None
    # A nested worktree has its own .git file. Do not cross its boundary.
    root = next((p for p in (cwd, *cwd.parents) if (p / ".git").exists()), cwd)
    if cache == root or not cache.is_relative_to(root) or cwd.is_relative_to(cache):
        return None
    if any(part in (".git", ".worktrees") for part in cache.relative_to(root).parts):
        return None
    if any(
        (p / ".git").exists()
        for p in (cache, *cache.parents)
        if p != root and p.is_relative_to(root)
    ):
        return None
    if global_dir and cache.is_relative_to((cwd / global_dir).resolve()):
        return None
    return cache


def run(
    zig: str, build: Callable[[], int], *, cache: Path | None = None, arguments=()
) -> int:
    """Share a lock during builds. Only the last successful builder may sweep."""
    import fcntl

    cache = cache or Path.cwd() / ".zig-cache"
    scope = hashlib.sha256(json.dumps(arguments).encode()).hexdigest()
    try:
        cache.mkdir(exist_ok=True, parents=True)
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
                        scope=scope,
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
