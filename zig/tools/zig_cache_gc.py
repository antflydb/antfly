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

import heapq
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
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
DIRECT = f"antfly-direct-{PROFILE_VERSION}-"
RETIRED = f"antfly-retired-{PROFILE_VERSION}-"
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


def idle(root: Path, maker: int | None = None) -> bool:
    # Also check direct zig invocations, which don't acquire our wrapper lock.
    probe = subprocess.run(
        [
            "bash",
            "-c",
            'source "$1" || exit 2; build_active_in "$2" "$3"',
            "gc",
            ACTIVITY,
            root,
            str(maker or ""),
        ],
        capture_output=True,
    )
    return probe.returncode == 1 and not probe.stderr


def cache_idle(cache: Path, maker: int | None = None) -> bool:
    def available(path: Path) -> bool:
        return idle(path) if maker is None else idle(path, maker)

    cwd = Path.cwd()
    return available(cache.parent) and (cache.parent == cwd or available(cwd))


def validate(*digests: str) -> None:
    if not all(isinstance(d, str) and DIGEST.fullmatch(d) for d in digests):
        raise ValueError("invalid cache digest")


def read_records(cache: Path, journal: Path) -> Targets:
    """Accept only graph-reported o/<digest> paths in this exact cache."""
    targets: Targets = {}
    if journal.is_symlink():
        raise ValueError("redirected journal")
    for record in journal.iterdir():
        if journal.name.startswith(DIRECT) and (
            record.name == "receipt"
            or (record.suffix == ".tmp" and record.stem.isdecimal())
        ):
            continue  # metadata or a write interrupted before publication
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
    budget_retries: set[str]


def read_index(index: Path) -> Index:
    if not index.exists():
        return Index({}, {}, {}, set(), set())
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
    retries = set(data.get("budget_retries", []))
    validate(*retries)
    # Older interrupted budget sweeps left only a manifest edge in
    # pending. Recover those while the untracked manifest still exists.
    if "budget_retries" not in data:
        retries.update(
            e.output for e in entries.values() if not e.tracked and e.output in pending
        )
    return Index(entries, targets, pending, applied, retries)


def write_index(index: Path, state: Index) -> None:
    # Keep the flat view readable by older v9 collectors. The receipt covers
    # only journals present in this sweep, not the lifetime of the cache.
    data = {
        "entries": state.entries,
        "targets": state.targets,
        "pending": combined_inputs(state.pending),
        "pending_profiles": state.pending,
        "applied": sorted(state.applied),
        "budget_retries": sorted(state.budget_retries),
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


# A soft limit on unmanaged compiler output, independent of active profiles.
# Limit metadata retained for cold candidates and unlink work per sweep.
UNMANAGED_LIMIT = "ANTFLY_ZIG_UNMANAGED_MIB"
MAX_EVICTIONS = 256
GRACE_NS = 30 * 60 * 10**9


class Artifact(NamedTuple):
    changed: int
    marker: bool
    inode: int
    size: int


def artifact(path: Path) -> Artifact | None:
    """Identify flat compiler outputs without following links or reading binaries."""
    try:
        st = os.stat(path, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if not stat.S_ISDIR(st.st_mode):
        return None
    size = 0
    changed = max(st.st_mtime_ns, st.st_ctime_ns)
    compiler = False
    shared = False
    marker = False
    bootstrap = False
    with os.scandir(path) as files:
        for f in files:
            info = f.stat(follow_symlinks=False)
            shared |= info.st_nlink != 1
            if not stat.S_ISREG(info.st_mode):
                return None
            changed = max(changed, info.st_mtime_ns, info.st_ctime_ns)
            if info.st_nlink == 1:
                size += info.st_blocks * 512
            # Require a compiler-specific marker. Executable permissions alone
            # also match build runners, scripts and generated tools.
            bootstrap |= f.name in ("maker", "configurer")
            marker |= f.name.endswith(("_zcu.o", "_zcu.obj"))
            compiler |= f.name.endswith((".o", ".obj", ".a", ".lib")) or bool(
                info.st_mode & 0o111
            )
    return (
        Artifact(changed, marker and not shared and not bootstrap, st.st_ino, size)
        if compiler
        else None
    )


def inventory(
    objects: Path, managed: set[str], protected: set[str], entries: dict[str, Entry]
) -> tuple[int, int, dict[str, Artifact]]:
    """Stream the object inventory. Keep at most MAX_EVICTIONS cold leaves."""
    limit = int(os.environ.get(UNMANAGED_LIMIT, "8192")) * 1024**2
    if limit < 0:
        raise ValueError(f"negative {UNMANAGED_LIMIT}")
    cutoff = time.time_ns() - GRACE_NS
    manifest_times = {e.output: max(e.stamp[-2:]) for e in entries.values()}
    managed_size = unmanaged_size = 0
    cold = []
    with os.scandir(objects) as dirs:
        for d in dirs:
            if not DIGEST.fullmatch(d.name) or not d.is_dir(follow_symlinks=False):
                continue
            info = artifact(Path(d.path))
            if info is None:
                continue
            if d.name in managed:
                managed_size += info.size
                continue
            unmanaged_size += info.size
            age_key = max(info.changed, manifest_times.get(d.name, 0))
            if (
                not info.marker
                or age_key >= cutoff
                or d.name in protected
                or not info.size
            ):
                continue
            item = (-age_key, d.name, info)
            if len(cold) < MAX_EVICTIONS:
                heapq.heappush(cold, item)
            else:
                heapq.heappushpop(cold, item)
    victims = {}
    excess = unmanaged_size - limit
    for _, digest, info in sorted(cold, reverse=True):
        if excess <= 0:
            break
        victims[digest] = info
        excess -= info.size
    return managed_size, unmanaged_size, victims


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


def interrupted_removal(cache: Path) -> Path | None:
    # The exclusive sweep stops on the first failure, so at most one
    # renamed directory can be outstanding. Never follow a replacement.
    with os.scandir(cache) as dirs:
        for entry in dirs:
            if not entry.name.startswith(RETIRED):
                continue
            st = entry.stat(follow_symlinks=False)
            if stat.S_ISDIR(st.st_mode) and entry.name == f"{RETIRED}{st.st_ino}":
                return Path(entry.path)
    return None


def index_identity(index: Path) -> str:
    # Index updates replace the file atomically. Compare the snapshot the
    # build started from, without relying on wall-clock ordering.
    try:
        st = index.stat()
    except FileNotFoundError:
        return "absent"
    return f"{st.st_dev}:{st.st_ino}:{st.st_ctime_ns}:{st.st_size}"


def start_direct_journal(cache: Path, maker: int) -> Path:
    journal = cache / f"{DIRECT}{maker}"
    with tempfile.TemporaryDirectory(dir=cache) as tmp:
        staged = Path(tmp) / "records"
        staged.mkdir(mode=0o700)
        (staged / "receipt").write_text(
            f"{uuid.uuid4().hex} {index_identity(cache / INDEX)}"
        )
        staged.rename(journal)
    return journal


def direct_journals(cache: Path) -> Iterator[Path]:
    for path in cache.iterdir():
        if path.name.startswith(DIRECT) and path.name[len(DIRECT) :].isdecimal():
            yield path


def collect(
    zig: str,
    cache: Path,
    current: Targets,
    *,
    preview: bool = False,
    maker: int | None = None,
) -> bool | None:
    index = cache / INDEX
    if cache.is_symlink() or index.is_symlink() or not (cache / "h").is_dir():
        return
    previous, targets, pending, applied, retries = read_index(index)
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
    # A wrapper can follow a plain build. Consume those records as history
    # before applying the wrapper's newer observations. Never read or unlink
    # another Maker's in-progress records.
    direct = list(direct_journals(cache))
    direct_busy = bool(direct) and maker is None and not cache_idle(cache)
    for journal in direct:
        if journal.is_symlink() or not journal.is_dir():
            raise ValueError("invalid direct journal")
        receipt = journal / "receipt"
        if receipt.is_symlink():
            raise ValueError("redirected direct receipt")
        if not receipt.exists():
            if any(journal.iterdir()):
                raise ValueError("missing direct receipt")
            continue
        journal_id, _, snapshot = receipt.read_text().partition(" ")
        if not DIGEST.fullmatch(journal_id) and all(
            p == receipt for p in journal.iterdir()
        ):
            # An interrupted older recorder could leave a partial receipt.
            continue
        validate(journal_id)
        # Receipts are immutable and published under the directory lock.
        # Preserve a previous commit even if its record unlink failed and
        # this pass cannot inspect the possibly live compiler records.
        if journal_id in applied:
            receipts.add(journal_id)
            continue
        if direct_busy:
            continue
        receipts.add(journal_id)
        records = read_records(cache, journal)
        # A wrapper may have advanced the index during this build. Treat
        # unordered observations and legacy receipts as history only.
        authoritative = (
            maker is not None and not backlog and snapshot == index_identity(index)
        )
        for target, versions in records.items():
            observed.update(versions)
            # Preserve every observed consumer, including non-flat outputs
            # that cannot themselves qualify as a successful replacement.
            history = targets.setdefault(target, {})
            for digest, inputs in versions.items():
                merge_inputs(history, digest, inputs)
                if authoritative:
                    merge_inputs(current.setdefault(target, {}), digest, inputs)
    if direct_busy:
        direct = []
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
        if not versions or not all(artifact(objects / d) for d in versions):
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

    # Preserve dependency edges across manifest unlink without granting
    # graph ownership to a budget victim. A graph replacement takes priority.
    retries = {d for d in retries if d in pending and pending[d].keys() == {UNOWNED}}
    state = Index(entries, targets, pending, receipts, retries)
    dependencies = combined_inputs(pending)
    # Partial cache cleanup can remove a consumer without rebuilding it.
    # Forget only absent versions with neither a manifest nor a current record.
    protected = set(entries)
    protected.update(d for versions in current.values() for d in versions)
    for entry in entries.values():
        protected.update(entry.inputs)
    known = set(pending)
    for inputs in dependencies.values():
        protected.update(inputs)
    for versions in targets.values():
        if retries:
            retries.difference_update(versions)
        known.update(versions)
        for inputs in versions.values():
            protected.update(inputs)
    missing = {
        d for d in known - protected - owners.keys() if confirmed_missing(objects / d)
    }
    if missing:
        for target, versions in list(targets.items()):
            for digest in versions.keys() & missing:
                del versions[digest]
            if not versions:
                del targets[target]
        for digest in missing:
            retries.discard(digest)
            pending.pop(digest, None)
            dependencies.pop(digest, None)

    # Graph retirement takes precedence. Under pressure, only cold compiler
    # leaves without any graph or manifest consumers may also retire.
    protected.update(d for d, count in owners.items() if count > 1)
    known.difference_update(retries)
    managed, unmanaged, victims = inventory(objects, known, protected, entries)

    def report(amount: int, status: str) -> None:
        print(
            f"Zig cache: managed={managed} unmanaged={unmanaged} {status}={amount} bytes",
            file=sys.stderr,
        )

    roots = set(entries)
    # Normal profile retirement requires unique, graph-confirmed ownership.
    for entry in entries.values():
        if not entry.tracked or owners[entry.output] > 1:
            roots.add(entry.output)
    for versions in targets.values():
        for output, inputs in versions.items():
            roots.add(output)
            roots.update(inputs)
    candidates = {d for d in pending.keys() - roots - retries if artifact(objects / d)}
    order = retirement_order(candidates, dependencies, entries)
    order.extend(victims)
    candidates = set(order)
    interrupted = interrupted_removal(cache)
    busy = direct_busy or (
        (candidates or interrupted is not None) and not cache_idle(cache, maker)
    )
    if busy:
        # We hold the exclusive launcher lock. Commit stable observations
        # and compact journals even if a direct build prevents eviction.
        order.clear()
        candidates.clear()
    if cache.is_symlink() or manifests(cache) != stamps:
        return
    # Recheck after the activity probe in case a consumer was restored.
    if any(not confirmed_missing(objects / d) for d in missing):
        return
    # If a pending consumer is no longer removable, its inputs must stay too.
    planned = 0
    for digest in order:
        info = artifact(objects / digest)
        if not info or (digest in victims and info != victims[digest]):
            return
        planned += info.size
    if preview:
        report(planned, "busy, would retire" if busy else "would retire")
        if interrupted is not None and not busy:
            print(f"Zig cache: would finish removing {interrupted}", file=sys.stderr)
        for digest in order:
            print(f"Zig cache: would retire {objects / digest}", file=sys.stderr)
        return

    def commit_observations() -> None:
        write_index(index, state)
        for journal in backlog:
            journal.unlink()
        for journal in direct:
            for record in journal.iterdir():
                if record.name != "receipt":
                    record.unlink()
            (journal / "receipt").unlink(missing_ok=True)
            journal.rmdir()

    if interrupted is not None and not busy:
        try:
            shutil.rmtree(interrupted)
        except OSError:
            # Keep just one unfinished removal while still consuming journals.
            commit_observations()
            raise
    # Each candidate has at most one manifest. Save its otherwise lost
    # dependencies before unlinking it so an interrupted sweep can retry.
    links = {}
    for key, entry in entries.items():
        if entry.output in candidates:
            links[entry.output] = key
            if entry.inputs:
                if entry.output in victims:
                    retries.add(entry.output)
                merge_inputs(
                    pending.setdefault(entry.output, {}), UNOWNED, entry.inputs
                )
    if links:
        write_index(index, state)
        if cache.is_symlink() or manifests(cache) != stamps:
            return

    for digest in order:
        path = objects / digest
        info = artifact(path)
        if not info or (digest in victims and info != victims[digest]):
            return
        # Invalidate only this output's manifest, immediately before removal.
        if digest in links:
            key = links[digest]
            (cache / "h" / key).unlink()
            del entries[key]
        if digest in victims:
            # Detach atomically before rmtree can erase the compiler marker.
            # A crash leaves a recognizable directory outside Zig's namespace.
            detached = cache / f"{RETIRED}{info.inode}"
            path.rename(detached)
            shutil.rmtree(detached)
        else:
            shutil.rmtree(path)
        print(f"Zig cache: retired {path}", file=sys.stderr)
        pending.pop(digest, None)
        retries.discard(digest)
    report(planned, "busy, retired" if busy else "retired")
    commit_observations()
    return True


@contextmanager
def build_cache(command: list[str]) -> Iterator[Path | None]:
    """Scope the Zig 0.17 global cache to this invocation, including bootstrap."""
    cwd = Path.cwd()
    local = os.environ.get("ZIG_LOCAL_CACHE_DIR", ".zig-cache")
    original = global_dir = os.environ.get("ZIG_GLOBAL_CACHE_DIR")
    override = None
    args = iter(enumerate(command))
    for i, arg in args:
        if arg == "--":
            break
        flag, sep, value = arg.partition("=")
        if flag in ("--cache-dir", "--global-cache-dir"):
            value = value if sep else next(args, (0, ""))[1]
            if not value:
                yield None
                return
            if flag == "--cache-dir":
                local = value
            else:
                if override is not None:
                    yield None
                    return
                global_dir = value
                override = slice(i, i + (1 if sep else 2))
    try:
        if global_dir and cwd / local == cwd / global_dir:
            global_dir = str(cwd / local / "global")
            if Path(global_dir).resolve() != Path(global_dir):
                raise ValueError("redirected global cache")
        cache = private_cache(cwd, local, global_dir)
    except (OSError, RuntimeError, ValueError):
        cache = None
    if cache is None or global_dir is None:
        yield cache
        return

    # Zig build accepts --cache-dir, but the maker itself is compiled
    # before argument parsing and only honors ZIG_GLOBAL_CACHE_DIR.
    if override is not None:
        del command[override]
    os.environ["ZIG_GLOBAL_CACHE_DIR"] = global_dir
    try:
        yield cache
    finally:
        if original is None:
            os.environ.pop("ZIG_GLOBAL_CACHE_DIR", None)
        else:
            os.environ["ZIG_GLOBAL_CACHE_DIR"] = original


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


def direct_build(
    cache: Path, zig: str, maker: int, global_dir: str | None = None
) -> None:
    """Run once before compilation, with no selected targets racing the sweep."""
    import fcntl

    mode = os.environ.get("ANTFLY_ZIG_CACHE_GC", "1")
    if mode not in ("1", "dry-run"):
        return
    cwd = Path.cwd()
    if (
        private_cache(
            cwd, str(cache), global_dir or os.environ.get("ZIG_GLOBAL_CACHE_DIR")
        )
        != cache
    ):
        return
    # The shell stays alive to prevent optional helper failures from
    # failing the compile step. Only exempt its actual parent Maker.
    if (
        maker != os.getppid()
        and int(
            subprocess.check_output(
                ["ps", "-p", str(os.getppid()), "-o", "ppid="], text=True
            )
        )
        != maker
    ):
        return
    # Watch and server invocations can execute the same graph repeatedly.
    command = subprocess.check_output(
        ["ps", "-ww", "-p", str(maker), "-o", "command="], text=True
    )
    if "/maker build " not in command or any(
        arg.startswith(("--watch", "--listen", "--webui", "--fuzz"))
        for arg in command.split()
    ):
        return
    fd = os.open(cache, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            # Wait out an active sweep, but do not serialize parallel builds.
            fcntl.flock(fd, fcntl.LOCK_SH)
            return
        if not os.path.samestat(os.fstat(fd), cache.stat()):
            return
        if not cache_idle(cache, maker):
            return
        preview = mode == "dry-run"
        if any(direct_journals(cache)):
            # macOS strips DYLD_* when invoking /bin/sh. Re-enter the same
            # relocated Nix toolchain via its sibling launcher for cache-cat.
            executable = Path(zig)
            if (
                sys.platform == "darwin"
                and len(executable.parents) >= 4
                and executable.parents[2].name == "store"
            ):
                launcher = executable.parents[3] / "bin/zig"
                if launcher.is_file():
                    zig = str(launcher)
            if not collect(zig, cache, {}, preview=preview, maker=maker):
                return
        if not preview:
            start_direct_journal(cache, maker)
    finally:
        os.close(fd)


if __name__ == "__main__":
    try:
        direct_build(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]), sys.argv[4])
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
