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
import stat
import subprocess
import sys
import tempfile
import uuid
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple

DIGEST = re.compile(r"[0-9a-f]{32}")
OUTPUT = re.compile(rb'^    \.discovered_hash = "([0-9a-f]{32})",$', re.MULTILINE)
INPUT = re.compile(rb'^    \.input_hash = "([0-9a-f]{32})",$', re.MULTILINE)
ACTIVITY = Path(__file__).resolve().parents[2] / "scripts/cache_gc_activity.sh"
# Incompatible profile identities must not keep outputs rooted in a new index.
PROFILE_VERSION = "v9"
INDEX = f"antfly-outputs-{PROFILE_VERSION}.json"
OBSERVED = f"antfly-observed-{PROFILE_VERSION}-"
REF = re.compile(rb"o[/\\]([0-9a-f]{32})")
JOURNAL = "ANTFLY_ZIG_BUILD_JOURNAL"
# Target -> output directory digest -> direct compiler input digests.
Outputs = dict[str, list[str]]
Targets = dict[str, Outputs]


def merge_inputs(outputs: Outputs, digest: str, inputs: list[str]) -> None:
    outputs[digest] = sorted(set(outputs.get(digest, [])) | set(inputs))


class Entry(NamedTuple):
    stamp: list[int]
    output: str
    inputs: list[str]
    tracked: bool


def manifests(cache: Path) -> dict[str, list[int]]:
    """Fingerprint manifests, including rewrites that don't change their length."""
    result = {}
    for name in ("h", "o"):
        if (cache / name).is_symlink():
            raise ValueError("redirected cache directory")
    with os.scandir(cache / "h") as entries:
        for entry in entries:
            if entry.name == "timestamp":
                continue
            st = entry.stat(follow_symlinks=False)
            if not DIGEST.fullmatch(entry.name) or not stat.S_ISREG(st.st_mode):
                raise ValueError(f"unexpected manifest {entry.path}")
            result[entry.name] = [st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]
    return result


def discover(zig: str, cache: Path, changed: list[str]) -> dict[str, str]:
    # Use Zig's own decoder. Never infer an output from a filename or its age.
    result = {}
    for start in range(0, len(changed), 32):
        batch = changed[start : start + 32]
        command = [zig, "cache-cat", *(cache / "h" / key for key in batch)]
        # A batch can expand into many megabytes of paths. Keep only the
        # digest lines and cap reads even for an unusually long path.
        with subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
        ) as process:
            assert process.stdout is not None
            inputs, outputs = [], []
            continuation = False
            while chunk := process.stdout.readline(65536):
                if not continuation and chunk.startswith(b"    ."):
                    if match := INPUT.match(chunk):
                        inputs.append(match[1].decode())
                    elif match := OUTPUT.match(chunk):
                        outputs.append(match[1].decode())
                    if max(len(inputs), len(outputs)) > len(batch):
                        raise ValueError("unexpected extra zig cache-cat entries")
                continuation = not chunk.endswith(b"\n")
            if process.wait():
                raise subprocess.CalledProcessError(process.returncode, command)
        if inputs != batch or len(outputs) != len(batch):
            raise ValueError("unrecognized zig cache-cat output")
        result.update(zip(batch, outputs))
    return result


def manifest_inputs(path: Path) -> list[str]:
    # Keep one less byte than the o/<32 hex digits> pattern across reads.
    refs = set()
    overlap = b""
    with path.open("rb") as stream:
        while chunk := stream.read(65536):
            data = overlap + chunk
            refs.update(match[1] for match in REF.finditer(data))
            overlap = data[-33:]
    return sorted(d.decode() for d in refs)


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


def validate(*digests: str) -> None:
    if not all(isinstance(d, str) and DIGEST.fullmatch(d) for d in digests):
        raise ValueError("invalid cache digest")


def read_records(cache: Path, journal: Path) -> Targets:
    """Accept only graph-reported o/<digest> paths in this exact cache."""
    targets: Targets = {}
    if journal.is_symlink():
        raise ValueError("redirected journal")
    for record in journal.iterdir():
        if not record.name.isdecimal() or record.is_symlink() or not record.is_file():
            raise ValueError("unexpected compiler record")
        target, output, *inputs, sentinel, end = record.read_bytes().split(b"\0")
        if sentinel or end:
            raise ValueError("truncated compiler record")
        key = target.decode()
        paths = [Path(os.fsdecode(raw)) for raw in (output, *inputs)]
        if any(path.parent != cache / "o" for path in paths):
            raise ValueError("compiler output outside local object cache")
        digest, *deps = [path.name for path in paths]
        validate(key, digest, *deps)
        merge_inputs(targets.setdefault(key, {}), digest, deps)
    return targets


def validated_targets(targets: Targets) -> Targets:
    for target, versions in targets.items():
        validate(target)
        for output, inputs in versions.items():
            validate(output, *inputs)
    return targets


# Superseded output -> originating profile -> inputs. Manifest edges and
# older v9 records have no profile and survive until the output is gone.
Pending = dict[str, dict[str, list[str]]]
UNOWNED = ""


def combined_inputs(pending: Pending) -> Outputs:
    return {
        digest: sorted({dep for inputs in profiles.values() for dep in inputs})
        for digest, profiles in pending.items()
    }


class Index(NamedTuple):
    entries: dict[str, Entry]
    targets: Targets
    pending: Pending
    applied: set[str]


def read_index(index: Path) -> Index:
    if not index.exists():
        return Index({}, {}, {}, set())
    data = json.loads(index.read_text())
    entries = {key: Entry(*value) for key, value in data["entries"].items()}
    targets = validated_targets(data["targets"])
    flat = data["pending"]
    if isinstance(flat, list):
        flat = {digest: [] for digest in flat}
    pending = data.get("pending_profiles", {})
    for digest, inputs in flat.items():
        validate(digest, *inputs)
        if digest not in pending:
            pending[digest] = {UNOWNED: inputs}
    for output, profiles in pending.items():
        validate(output)
        for profile, inputs in profiles.items():
            if profile != UNOWNED:
                validate(profile)
            validate(*inputs)
    for key, entry in entries.items():
        validate(key, entry.output, *entry.inputs)
        if not isinstance(entry.tracked, bool):
            raise ValueError("invalid manifest ownership")
    applied = set(data.get("applied", []))
    validate(*applied)
    return Index(entries, targets, pending, applied)


def write_index(index: Path, state: Index) -> None:
    # Keep the flat view readable by older v9 collectors. The receipt covers
    # only journals present in this sweep, not the lifetime of the cache.
    data = {
        "entries": state.entries,
        "targets": state.targets,
        "pending": combined_inputs(state.pending),
        "pending_profiles": state.pending,
        "applied": sorted(state.applied),
    }
    with tempfile.TemporaryDirectory(dir=index.parent) as tmp:
        staged = Path(tmp) / INDEX
        with staged.open("w") as stream:
            json.dump(data, stream, separators=(",", ":"))
        staged.replace(index)


def observations(cache: Path) -> set[Path]:
    return {
        p
        for p in cache.iterdir()
        if p.name.startswith(OBSERVED)
        and p.suffix == ".json"
        and DIGEST.fullmatch(p.stem.removeprefix(OBSERVED))
    }


def confirmed_missing(path: Path) -> bool:
    # A dangling symlink or an unreadable directory is still a potential owner.
    try:
        path.lstat()
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return False


def retirement_order(
    candidates: set[str], pending: Outputs, entries: dict[str, Entry]
) -> list[str]:
    """Retire consumers before their inputs, leaving shared inputs and cycles alone."""
    if not candidates:
        return []
    dependencies = {output: set(inputs) for output, inputs in pending.items()}
    for entry in entries.values():
        if entry.inputs:
            dependencies.setdefault(entry.output, set()).update(entry.inputs)

    # Count retained consumers too. A candidate releases its
    # inputs only after it has a place ahead of them in the removal order.
    consumers = Counter(d for deps in dependencies.values() for d in deps)
    ready = sorted(candidates - consumers.keys(), reverse=True)
    order = []
    while ready:
        output = ready.pop()
        order.append(output)
        for dep in dependencies[output]:
            consumers[dep] -= 1
            if dep in candidates and not consumers[dep]:
                ready.append(dep)
    return order


def collect(zig: str, cache: Path, current: Targets, *, preview: bool = False) -> None:
    index = cache / INDEX
    if cache.is_symlink() or index.is_symlink() or not (cache / "h").is_dir():
        return
    previous, targets, pending, applied = read_index(index)
    stamps = manifests(cache)
    changed = [
        key
        for key, stamp in stamps.items()
        if key not in previous or previous[key].stamp != stamp
    ]
    # Only accept launcher-created journals. A failed or overlapping build
    # records history without advancing the last successful target.
    backlog = observations(cache)
    receipts = set()
    observed = {digest for versions in current.values() for digest in versions}
    for journal in backlog:
        if journal.is_symlink() or not journal.is_file():
            raise ValueError("invalid compiler journal")
        journal_id = journal.stem.removeprefix(OBSERVED)
        receipts.add(journal_id)
        if journal_id in applied:
            continue
        for target, versions in validated_targets(
            json.loads(journal.read_text())
        ).items():
            observed.update(versions)
            # Journals have no ordering. Only a successful build of this
            # target below can authoritatively replace its input list.
            history = targets.setdefault(target, {})
            for digest, inputs in versions.items():
                merge_inputs(history, digest, inputs)

    entries = {k: previous[k] for k in stamps.keys() & previous.keys()}
    for key, output in discover(zig, cache, changed).items():
        inputs = manifest_inputs(cache / "h" / key)
        entries[key] = Entry(stamps[key], output, inputs, False)

    # A hit can establish ownership without changing a single manifest byte.
    # Don't claim multiple manifests just because they share a digest.
    owners = Counter(entry.output for entry in entries.values())
    for key, entry in entries.items():
        if not entry.tracked and entry.output in observed and owners[entry.output] == 1:
            entries[key] = entry._replace(tracked=True)

    objects = cache / "o"
    for target, versions in current.items():
        if not versions or not all(compiler_files(objects / d) for d in versions):
            continue
        for digest, inputs in targets.get(target, {}).items():
            if digest not in versions:
                merge_inputs(pending.setdefault(digest, {}), target, inputs)
        targets[target] = versions
        # Only this profile can replace its own historical graph edges.
        for digest in versions.keys() & pending.keys():
            pending[digest].pop(target, None)
            if not pending[digest]:
                del pending[digest]

    state = Index(entries, targets, pending, receipts)
    dependencies = combined_inputs(pending)
    # Partial cache cleanup can remove a consumer without rebuilding it.
    # Forget only absent versions with neither a manifest nor a current record.
    protected = set(entries) | owners.keys()
    protected.update(d for versions in current.values() for d in versions)
    for entry in entries.values():
        protected.update(entry.inputs)
    known = set(pending)
    for inputs in dependencies.values():
        protected.update(inputs)
    for versions in targets.values():
        known.update(versions)
        for inputs in versions.values():
            protected.update(inputs)
    missing = {d for d in known - protected if confirmed_missing(objects / d)}
    if missing:
        for target, versions in list(targets.items()):
            for digest in versions.keys() & missing:
                del versions[digest]
            if not versions:
                del targets[target]
        for digest in missing:
            pending.pop(digest, None)
            dependencies.pop(digest, None)

    # Only the graph may nominate an output. Manifests are a veto for other
    # consumers, including uninstrumented steps and builds outside the wrapper.
    roots = set(entries)
    # Never invalidate unrelated or multiply-owned manifests.
    for entry in entries.values():
        if not entry.tracked or owners[entry.output] > 1:
            roots.add(entry.output)
    for versions in targets.values():
        for output, inputs in versions.items():
            roots.add(output)
            roots.update(inputs)
    candidates = {d for d in pending.keys() - roots if compiler_files(objects / d)}
    order = retirement_order(candidates, dependencies, entries)
    candidates = set(order)
    if candidates:
        if not idle(cache.parent) or (
            cache.parent != Path.cwd() and not idle(Path.cwd())
        ):
            return
    if cache.is_symlink() or manifests(cache) != stamps:
        return
    # Recheck after the activity probe in case a consumer was restored.
    if any(not confirmed_missing(objects / d) for d in missing):
        return
    # If a pending consumer is no longer removable, its inputs must stay too.
    if any(not compiler_files(objects / d) for d in candidates):
        return
    if preview:
        for digest in order:
            print(f"Zig cache: would retire {objects / digest}", file=sys.stderr)
        return
    # Each candidate has at most one manifest. Save its otherwise lost
    # dependencies before unlinking it so an interrupted sweep can retry.
    links = {}
    for key, entry in entries.items():
        if entry.output in candidates:
            links[entry.output] = key
            if entry.inputs:
                merge_inputs(pending[entry.output], UNOWNED, entry.inputs)
    if links:
        write_index(index, state)
        if cache.is_symlink() or manifests(cache) != stamps:
            return

    for digest in order:
        path = objects / digest
        if not compiler_files(path):
            return
        # Invalidate only this output's manifest, immediately before removal.
        if digest in links:
            key = links[digest]
            (cache / "h" / key).unlink()
            del entries[key]
        shutil.rmtree(path)
        print(f"Zig cache: retired {path}", file=sys.stderr)
        del pending[digest]
    write_index(index, state)
    for journal in backlog:
        journal.unlink()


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


def run(zig: str, build: Callable[[], int], *, cache: Path) -> int:
    """Share a lock throughout graph execution and sweep only under exclusive access."""
    import fcntl

    try:
        cache.mkdir(exist_ok=True, parents=True)
        fd = os.open(cache, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        return build()
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
            # Only journals already published before this build can safely
            # be treated as earlier versions, regardless of completion order.
            expected = observations(cache)
            temporary = tempfile.TemporaryDirectory(dir=cache)
        except OSError:
            return build()
        with temporary as tmp:
            journal = Path(tmp) / "records"
            try:
                journal.mkdir()
            except OSError:
                return build()
            old = os.environ.get(JOURNAL)
            os.environ[JOURNAL] = str(journal)
            try:
                result = build()
            finally:
                if old is None:
                    os.environ.pop(JOURNAL, None)
                else:
                    os.environ[JOURNAL] = old
            try:
                preview = os.environ.get("ANTFLY_ZIG_CACHE_GC") == "dry-run"
                current = read_records(cache, journal)
                if not current or not os.path.samestat(os.fstat(fd), cache.stat()):
                    return result
                if not preview:
                    # Publish atomically while still sharing the build lock.
                    # An overlapping builder may be the one to collect.
                    staged = Path(tmp) / "observed.json"
                    staged.write_text(json.dumps(current))
                    published = cache / f"{OBSERVED}{uuid.uuid4().hex}.json"
                    staged.rename(published)
                    expected.add(published)
                if result == 0:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    # A peer published during the build, or collected during
                    # flock conversion. Let the next uncontested build decide.
                    if observations(cache) == expected and os.path.samestat(
                        os.fstat(fd), cache.stat()
                    ):
                        collect(zig, cache, current, preview=preview)
            except BlockingIOError:
                pass
            except (
                OSError,
                ValueError,
                TypeError,
                KeyError,
                AttributeError,
                IndexError,
                subprocess.SubprocessError,
            ) as exc:
                print(f"Skipping Zig cache cleanup: {exc}", file=sys.stderr)
            return result
    finally:
        os.close(fd)
