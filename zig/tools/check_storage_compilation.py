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

"""Verify source ownership with the real compiler, archives, and owner tests.

Unlike the inexpensive build-configuration fixtures, these checks compile the
production implementations. Run with zig-full or locally after boundary edits.
Every mutation lives in an isolated source overlay; the checkout is read only.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import deque
import errno
import json
import os
import platform
import re
import signal
import shlex
import shutil
import subprocess
import tempfile
import threading
import time
import sys
from pathlib import Path

ZIG_ROOT = Path(__file__).resolve().parents[1]
ARCHIVES = {
    "antfly-storage-kernel",
    *(
        f"antfly-runtime-{unit}"
        for unit in (
            "cli",
            "distributed",
            "enrichment_compute",
            "serverless",
            "inference",
            "api_kernel",
            "local_query",
        )
    ),
}
CONSUMERS = {
    "api-table-read-tests",
    "api-table-write-tests",
    "api-table-write-lifecycle-tests",
    "data-runtime-tests",
}
COMPILES = re.compile(r"compile (lib|test_obj|exe) (\S+) debug \S+ (cached|success)\b")


# Cache manifests track literal imports even in unselected test bodies. Skip
# comments and strings, but deliberately retain imports inside tests/branches.
IMPORT_TOKENS = re.compile(
    r"//[^\n]*|(?m:^[ \t]*\\\\[^\n]*)|'(?:\\.|[^'\\])*'|"
    r'"(?:\\.|[^"\\])*"|'
    r'@import\s*\(\s*"(?P<path>[^"\\\n]+)"\s*\)'
)


def literal_import_path(root: Path, target: Path) -> list[Path] | None:
    """Find an authored relative-import path that invalidates a source owner."""
    root, target = root.resolve(), target.resolve()
    pending = deque([(root, [root])])
    seen = set()
    while pending:
        source, path = pending.popleft()
        if source == target:
            return path
        if source in seen or not source.is_file():
            continue
        seen.add(source)
        for token in IMPORT_TOKENS.finditer(source.read_text()):
            relative = token.group("path")
            if relative is not None and relative.endswith(".zig"):
                imported = (source.parent / relative).resolve()
                pending.append((imported, [*path, imported]))
    return None


def control_catalog_contents() -> str:
    """Exclude literal physical imports, including unused declarations.

    Named source capabilities are rebound by the consumer profile. Whether a
    helper's tests require a physical owner is a separate partitioning decision.
    """
    local = ZIG_ROOT / "pkg/antfly-embedded/src"
    physical = {
        local / path
        for path in ("storage/db/db.zig", "storage/query.zig", "storage/write.zig")
    }
    parsed = {}
    classified = {}

    def requires_physical(root):
        pending = [root]
        seen = set()
        while pending:
            path = pending.pop()
            if path in physical:
                classified[root] = True
                return True
            if path in seen or path == local / "storage/db/selected_root.zig":
                continue
            seen.add(path)
            if path in classified:
                if classified[path]:
                    classified[root] = True
                    return True
                continue
            if path not in parsed:
                text = path.read_text()
                parsed[path] = [
                    (path.parent / relative).resolve()
                    for token in IMPORT_TOKENS.finditer(text)
                    if (relative := token.group("path")) is not None
                    and relative.endswith(".zig")
                ]
            pending.extend(path for path in parsed[path] if path.is_relative_to(local))
        for path in seen:
            classified[path] = False
        return False

    output = []
    names = set()
    for line in (local / "source_catalog.zig").read_text().splitlines(keepends=True):
        declaration = re.fullmatch(
            r"pub const (?P<name>\w+) = (?P<expression>[^\n]+);\n?", line
        )
        if declaration:
            name = declaration["name"]
            if name in names:
                raise ValueError(f"duplicate source catalog entry: {name}")
            names.add(name)
        if declaration and any(
            requires_physical((local / relative).resolve())
            for token in IMPORT_TOKENS.finditer(declaration["expression"])
            if (relative := token.group("path")) is not None
            and relative.endswith(".zig")
        ):
            continue
        output.append(line)
    output.insert(
        16,
        "//! Generated by tools/check_storage_compilation.py --write-control-catalog.\n",
    )
    # Removing imports must not leave blank lines that zig fmt rewrites.
    return re.sub(r"\n{3,}", "\n\n", "".join(output))


def tree_rss(snapshot: str, root_pid: int) -> tuple[int, int]:
    """Return summed and largest RSS for this build, excluding other builds."""
    processes = {}
    for line in snapshot.splitlines():
        fields = line.split()
        if len(fields) == 3:
            pid, parent, rss_kib = map(int, fields)
            processes[pid] = (parent, rss_kib * 1024)
    descendants = {root_pid}
    while True:
        added = {pid for pid, (parent, _) in processes.items() if parent in descendants}
        if added <= descendants:
            break
        descendants |= added
    sizes = [rss for pid, (_, rss) in processes.items() if pid in descendants]
    return sum(sizes), max(sizes, default=0)


def process_diagnostics(
    snapshot: str, root_pid: int, cwd: Path | None = None
) -> list[dict]:
    """Attribute stalled work without retaining enormous compiler command lines."""
    processes = {}
    for line in snapshot.splitlines():
        fields = line.split(None, 6)
        if len(fields) != 7:
            continue
        pid, parent, rss, elapsed, cpu, state, command = fields
        try:
            processes[int(pid)] = (
                int(parent),
                int(rss) * 1024,
                elapsed,
                cpu,
                state,
                command,
            )
        except ValueError:
            continue
    descendants = {root_pid}
    while True:
        added = {pid for pid, row in processes.items() if row[0] in descendants}
        if added <= descendants:
            break
        descendants |= added
    result = []
    for pid in sorted(descendants & processes.keys()):
        parent, rss, elapsed, cpu, state, command = processes[pid]
        try:
            arguments = shlex.split(command)
        except ValueError:
            arguments = command.split()
        expanded = []
        for argument in arguments:
            if (
                cwd is not None
                and argument.startswith("@")
                and Path(arguments[0]).name == "zig"
            ):
                response = cwd / argument[1:]
                try:
                    if response.stat().st_size <= 4 * 1024 * 1024:
                        expanded.extend(shlex.split(response.read_text()))
                        continue
                except (OSError, UnicodeError, ValueError):
                    pass
            expanded.append(argument)
        artifact = None
        if "--name" in expanded:
            index = expanded.index("--name") + 1
            if index < len(expanded):
                artifact = expanded[index]
        source = next(
            (arg[len("-Mroot=") :] for arg in expanded if arg.startswith("-Mroot=")),
            None,
        )
        result.append(
            {
                "pid": pid,
                "parent_pid": parent,
                "rss_bytes": rss,
                "elapsed": elapsed,
                "cpu_time": cpu,
                "state": state,
                "executable": Path(command.split()[0]).name,
                "artifact": artifact,
                "source_root": source,
            }
        )
    return result


def active_build_processes(root_pid: int, cwd: Path) -> list[dict]:
    try:
        snapshot = subprocess.check_output(
            ["ps", "-axo", "pid=,ppid=,rss=,etime=,time=,state=,args="],
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return []
    return process_diagnostics(snapshot, root_pid, cwd)


# Keep the pinned CI compiler on its reproducible stripped Debug target.
QUALIFIED_AUDIT_COMPILER = Path(
    "/nix/store/3swwykg6la02jblm03z3s4fxhiqdmpsm-zig-0.17.0/bin/zig"
)


def is_pinned_audit_compiler(zig: str) -> bool:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        return False
    executable = shutil.which(zig)
    return (
        executable is not None
        and Path(executable).resolve() == QUALIFIED_AUDIT_COMPILER
    )


def cgroup_memory_stat() -> dict[str, int]:
    """Separate anonymous compiler memory from reclaimable cached file pages."""
    if sys.platform != "linux":
        return {}
    try:
        fields = dict(
            line.split()
            for line in Path("/sys/fs/cgroup/memory.stat").read_text().splitlines()
        )
        return {
            key: int(fields[key])
            for key in (
                "anon",
                "file",
                "file_mapped",
                "file_dirty",
                "inactive_file",
                "kernel",
            )
            if key in fields
        }
    except (OSError, ValueError):
        return {}


def bounded_build_command(zig: str, arguments: list[str]) -> list[str]:
    return [
        sys.executable,
        str(ZIG_ROOT / "tools/run_bounded_zig_build.py"),
        "--zig",
        zig,
        "--",
        *arguments,
    ]


def write_report(path: Path, records: list[dict]) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(records, indent=2) + "\n")
    temporary.replace(path)


class CompilerWatchdog:
    """Bound each compiler and idle orchestration, independent of graph size."""

    def __init__(self, seconds: float, started: float):
        self.seconds = seconds
        self.last_work = started
        self.first_seen: dict[int, float] = {}

    def expired(self, now: float, processes: list[dict]) -> bool:
        compilers = [p for p in processes if p.get("executable") == "zig"]
        live = {p["pid"] for p in compilers}
        self.first_seen = {
            pid: start for pid, start in self.first_seen.items() if pid in live
        }
        if compilers:
            self.last_work = now
        for process in compilers:
            started = self.first_seen.setdefault(process["pid"], now)
            elapsed = process.get("elapsed", "")
            try:
                days, _, clock = elapsed.rpartition("-")
                seconds = 0
                for component in clock.split(":"):
                    seconds = seconds * 60 + int(component)
                seconds += int(days or 0) * 86400
            except ValueError:
                seconds = now - started
            if seconds >= self.seconds:
                return True
        return not compilers and now - self.last_work >= self.seconds


def measured_build(
    command: list[str],
    cwd: Path,
    *,
    timeout_seconds: float = 1800,
    compiler_timeout_seconds: float | None = None,
    progress=None,
    env=None,
) -> tuple[int, str, dict]:
    """Sample concurrent RSS; wait4 accounts CPU for the entire waited tree."""
    started = time.monotonic()
    peak_tree = peak_process = samples = 0
    min_disk_free = shutil.disk_usage(cwd).free
    timed_out = False
    active_processes = []
    cgroup = {}
    peak_anon = peak_file = None
    last_report = started
    watchdog = (
        CompilerWatchdog(compiler_timeout_seconds, started)
        if compiler_timeout_seconds is not None
        else None
    )
    with tempfile.TemporaryFile(mode="w+") as output:
        process = subprocess.Popen(
            command,
            cwd=cwd,
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        try:
            while True:
                pid, status, usage = os.wait4(process.pid, os.WNOHANG)
                if pid:
                    process.returncode = os.waitstatus_to_exitcode(status)
                    break
                now = time.monotonic()
                if not timed_out and now - started > timeout_seconds:
                    timed_out = True
                    # Capture before killing: wait4 cannot recover compiler CPU
                    # clocks or the active artifact after its parent is killed.
                    active_processes = active_build_processes(process.pid, cwd)
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                snapshot = subprocess.check_output(
                    ["ps", "-axo", "pid=,ppid=,rss="],
                    text=True,
                )
                tree, largest = tree_rss(snapshot, process.pid)
                peak_tree = max(peak_tree, tree)
                peak_process = max(peak_process, largest)
                min_disk_free = min(min_disk_free, shutil.disk_usage(cwd).free)
                samples += 1
                if now - last_report >= 30:
                    cgroup = cgroup_memory_stat()
                    if "anon" in cgroup:
                        peak_anon = max(peak_anon or 0, cgroup["anon"])
                    if "file" in cgroup:
                        peak_file = max(peak_file or 0, cgroup["file"])
                    if not timed_out:
                        active_processes = active_build_processes(process.pid, cwd)
                        if watchdog is not None and watchdog.expired(
                            now, active_processes
                        ):
                            timed_out = True
                            try:
                                os.killpg(process.pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                    current = {
                        "active_processes": active_processes,
                        "cgroup_memory_stat": cgroup,
                        "peak_sampled_cgroup_anon_bytes": peak_anon,
                        "peak_sampled_cgroup_file_bytes": peak_file,
                        "wall_seconds": round(now - started, 3),
                        "peak_build_tree_rss_bytes": peak_tree,
                        "peak_process_rss_bytes": peak_process,
                        "min_disk_free_bytes": min_disk_free,
                        "rss_samples": samples,
                    }
                    print(f"compilation progress: {current}", flush=True)
                    if progress is not None:
                        progress(current)
                    last_report = now
                time.sleep(0.25)
        except BaseException:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
            raise
        output.seek(0)
        return (
            process.returncode,
            output.read(),
            {
                "wall_seconds": round(time.monotonic() - started, 3),
                "cpu_seconds": round(usage.ru_utime + usage.ru_stime, 3),
                "cpu_accounting_complete": not timed_out,
                "active_processes": active_processes,
                "cgroup_memory_stat": cgroup,
                "peak_sampled_cgroup_anon_bytes": peak_anon,
                "peak_sampled_cgroup_file_bytes": peak_file,
                "cgroup_sample_interval_seconds": 30,
                "peak_build_tree_rss_bytes": peak_tree,
                "peak_process_rss_bytes": peak_process,
                "rss_samples": samples,
                "rss_sample_interval_seconds": 0.25,
                "min_disk_free_bytes": min(min_disk_free, shutil.disk_usage(cwd).free),
                "timed_out": timed_out,
                "build_timeout_seconds": timeout_seconds,
                "compiler_timeout_seconds": compiler_timeout_seconds,
            },
        )


def link_children(source: Path, destination: Path) -> None:
    destination.mkdir()
    for child in source.iterdir():
        if child.name in {
            ".git",
            ".worktrees",
            ".zig-cache",
            ".zig-global-cache",
            "zig-out",
        }:
            continue
        (destination / child.name).symlink_to(child, target_is_directory=child.is_dir())


def own(root: Path, relative: str) -> Path:
    path = root
    for component in Path(relative).parts[:-1]:
        path /= component
        if path.is_symlink():
            source = path.resolve()
            path.unlink()
            link_children(source, path)
    path = root / relative
    if path.is_symlink():
        source = path.resolve()
        path.unlink()
        shutil.copyfile(source, path)
    return path


def source_owner_path(relative: str) -> str:
    embedded = {
        "storage/db/db.zig",
        "storage/query.zig",
        "storage/kernel_owner_abi.zig",
    }
    owner = "antfly-embedded/src" if relative in embedded else "antfly/src"
    return f"zig/pkg/{owner}/{relative}"


def seed_global_cache(destination: Path) -> None:
    """Reuse pinned source inputs, never compiled objects, in a cold audit cache."""
    destination.mkdir()
    source = os.environ.get("ZIG_GLOBAL_CACHE_DIR")
    if not source:
        return
    packages = Path(source) / "p"
    if not packages.is_dir():
        return
    inventory = json.loads(
        (ZIG_ROOT.parent / "scripts/ci/zig-dependencies.json").read_text()
    )
    for package in inventory["packages"]:
        name = package["hash"] + ".tar.gz"
        archive = packages / name
        if archive.is_file():
            (destination / "p").mkdir(exist_ok=True)
            shutil.copyfile(archive, destination / "p" / name)


class AuditWorkspace:
    def __init__(self, root: Path, jobs: int):
        self.root = root
        self.cwd = root / "zig"
        self.local_cache = self.cwd / ".zig-cache"
        self.global_cache = self.cwd / ".zig-global-cache"
        self.jobs = jobs


def clone_audit_cache(
    source: Path, destination: Path, *, rebase_from=None, rebase_to=None
) -> None:
    """Share immutable bytes; each worker owns manifests, locks and new output."""

    def copy(source_file, destination_file):
        relative = Path(source_file).relative_to(source)
        if relative.parts[0] in {"o", "p"} and not relative.name.endswith(".lock"):
            try:
                os.link(source_file, destination_file)
            except OSError as err:
                if err.errno != errno.EXDEV:
                    raise
                # CI phase caches can live on a PVC while fixture temporary
                # directories live on the runner filesystem. Copy immutable
                # bytes once across that boundary instead of bootstrapping the
                # compiler again. Same-volume worker snapshots still hard-link.
                return shutil.copy2(source_file, destination_file)
            return str(destination_file)
        return shutil.copy2(source_file, destination_file)

    shutil.copytree(source, destination, copy_function=copy, symlinks=True)
    rebase_overlay_links(destination, rebase_from or source, rebase_to or destination)


def rebase_overlay_links(destination: Path, old_root: Path, new_root: Path) -> None:
    # Relative links already retain their meaning. Absolute links into either
    # baseline cache/source overlay must not survive deletion of that baseline.
    for directory, names, files in os.walk(destination, followlinks=False):
        for name in names + files:
            link = Path(directory) / name
            if not link.is_symlink():
                continue
            target = Path(os.readlink(link))
            if target.is_absolute() and target.is_relative_to(old_root):
                replacement = new_root / target.relative_to(old_root)
                link.unlink()
                link.symlink_to(replacement)


def clone_audit_workspace(source: AuditWorkspace, destination: AuditWorkspace) -> None:
    # Snapshot the warmed source overlay, rather than reconstructing it from
    # the checkout. Preserve metadata used by compiler manifests and keep all
    # mutable source bytes private; only immutable cache objects are hard links.
    shutil.copytree(
        source.root,
        destination.root,
        symlinks=True,
        ignore=shutil.ignore_patterns(".zig-cache", ".zig-global-cache", "zig-out"),
    )
    rebase_overlay_links(destination.root, source.root, destination.root)
    for original, cloned in (
        (source.local_cache, destination.local_cache),
        (source.global_cache, destination.global_cache),
    ):
        clone_audit_cache(
            original, cloned, rebase_from=source.root, rebase_to=destination.root
        )


def partition_cases(cases):
    # Run 40738032138: independent probes need ~53 minutes after the baseline.
    # Balance those probes across the same two compiler slots, rather than
    # duplicating the cold build or increasing the runner's CPU/memory budget.
    weights = {
        "storage contract": 873,
        "read coordination": 838,
        "write coordination": 507,
        "physical DB": 421,
        "physical local query": 411,
        "consumer test root": 78,
        "owner integration test": 51,
        "opaque query dispatcher": 30,
    }
    groups = [[], []]
    loads = [0, 0]
    for case in sorted(cases, key=lambda case: weights.get(case[0], 900), reverse=True):
        worker = min(range(2), key=loads.__getitem__)
        groups[worker].append(case)
        loads[worker] += weights.get(case[0], 900)
    return groups


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zig", default="zig")
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--report", type=Path)
    parser.add_argument(
        "--case-workers",
        type=int,
        choices=(1, 2),
        default=1,
        help="Maximum concurrent mutation workspaces, within the CPU and memory budgets",
    )
    catalog_mode = parser.add_mutually_exclusive_group()
    catalog_mode.add_argument("--write-control-catalog", action="store_true")
    catalog_mode.add_argument("--check-control-catalog", action="store_true")
    args = parser.parse_args()
    if args.write_control_catalog:
        (ZIG_ROOT / "pkg/antfly-embedded/src/source_catalog_control.zig").write_text(
            control_catalog_contents()
        )
        return
    if args.check_control_catalog:
        path = ZIG_ROOT / "pkg/antfly-embedded/src/source_catalog_control.zig"
        if path.read_text() != control_catalog_contents():
            parser.exit(
                1,
                "Stale control-source catalog; run make -C zig source-catalog-generate\n",
            )
        return
    records = []
    report_lock = threading.RLock()
    abort = threading.Event()
    if args.jobs <= 0:
        parser.error("--jobs must be positive")

    qualified_compiler = is_pinned_audit_compiler(args.zig)
    case_workers = args.case_workers
    worker_max_rss = None

    def publish():
        with report_lock:
            if args.report:
                write_report(args.report, records)

    publish()
    with tempfile.TemporaryDirectory(prefix="antfly-storage-compilation-") as temporary:
        work = Path(temporary)
        root = work / "repo"
        cases = (
            (
                "read coordination",
                "api/table_reads.zig",
                # The physical kernel owns retained-read execution; distributed
                # coordination imports this source too. The opaque query
                # dispatcher must remain independent of both implementations.
                {"antfly-runtime-distributed", "antfly-storage-kernel"},
                (ARCHIVES - {"antfly-runtime-distributed", "antfly-storage-kernel"})
                | {"storage-owner-tests", "storage-owner-enrichment-tests"},
            ),
            (
                "write coordination",
                "api/table_writes.zig",
                {"antfly-runtime-distributed"},
                (ARCHIVES - {"antfly-runtime-distributed"})
                | {"storage-owner-tests", "storage-owner-enrichment-tests"},
            ),
            (
                "physical DB",
                "storage/db/db.zig",
                {"antfly-storage-kernel"},
                (ARCHIVES - {"antfly-storage-kernel"})
                | {
                    "storage-owner-tests",
                    "storage-owner-source-tests",
                    "storage-owner-enrichment-tests",
                }
                | CONSUMERS,
            ),
            (
                "physical local query",
                "storage/query.zig",
                {"antfly-storage-kernel"},
                (ARCHIVES - {"antfly-storage-kernel"})
                | {
                    "storage-owner-tests",
                    "storage-owner-source-tests",
                    "storage-owner-enrichment-tests",
                }
                | CONSUMERS,
            ),
            (
                "opaque query dispatcher",
                "storage/local_query_dispatch.zig",
                {"antfly-runtime-local_query"},
                (ARCHIVES - {"antfly-runtime-local_query"})
                | CONSUMERS
                | {
                    "storage-owner-tests",
                    "storage-owner-source-tests",
                    "storage-owner-enrichment-tests",
                },
            ),
            (
                "owner integration test",
                "storage/kernel_owner_test.zig",
                {"storage-owner-tests"},
                ARCHIVES,
            ),
            (
                "consumer test root",
                "api_table_reads_test_root.zig",
                {"api-table-read-tests"},
                ARCHIVES | (CONSUMERS - {"api-table-read-tests"}),
            ),
            (
                "storage contract",
                "storage/kernel_owner_abi.zig",
                {
                    "antfly-storage-kernel",
                    "antfly-runtime-distributed",
                    "storage-owner-tests",
                },
                {
                    "antfly-runtime-cli",
                    "antfly-runtime-local_query",
                    "antfly-runtime-enrichment_compute",
                    "antfly-runtime-inference",
                    "storage-owner-enrichment-tests",
                },
            ),
        )

        def prepare_overlay(root):
            link_children(ZIG_ROOT.parent, root)
            build_file = own(root, "zig/build.zig")
            shutil.copyfile(build_file, build_file.with_name("project_build.zig"))
            shutil.copyfile(
                ZIG_ROOT / "tools/fixtures/storage_compilation.zig", build_file
            )
            # File contents may change; compiler-relative paths never do.
            for _, relative, _, _ in cases:
                own(root, source_owner_path(relative))

        prepare_overlay(root)
        baseline = AuditWorkspace(root, args.jobs)
        seed_global_cache(baseline.global_cache)

        def build(label: str, workspace=baseline) -> dict[str, str]:
            if abort.is_set():
                raise RuntimeError("another storage audit worker failed")
            print(f"{label}: compiling production artifacts", flush=True)
            arguments = [
                "build",
                # In Zig 0.17 an implicit current-directory build root has no
                # cache prefix. Authored inputs then hash as absolute paths,
                # making a relocated warm cache cold. An explicit relative
                # build file registers a relocatable build-root prefix.
                "--build-file",
                "./build.zig",
                "check-storage-compilation",
                "-Doptimize=debug",
                # Ownership and cache invalidation depend on Debug code and
                # imports, not debug symbols. Retaining symbols across source
                # mutations fills the PVC and forces repeated cold rebuilds.
                "-Dstrip=true",
                "-Dmetal=false",
                "-Dsystem-blas=false",
                "-Dantfly-version=compilation-check",
                f"-j{workspace.jobs}",
                "--summary",
                "all",
                "--color",
                "off",
                "--cache-dir",
                ".zig-cache",
            ]
            if qualified_compiler:
                arguments.extend(
                    [
                        "-Dcpu=baseline",
                        "-Dcuda=false",
                        "-Dinference-optimize=debug",
                    ]
                )
            if worker_max_rss is not None:
                arguments.extend(["--maxrss", str(worker_max_rss)])
            command = bounded_build_command(args.zig, arguments)
            record = {
                "case": label,
                "memory_profile": "production",
                "status": "running",
                "command": command,
                "disk_free_before_bytes": shutil.disk_usage(work).free,
            }
            record["workspace"] = workspace.root.name
            with report_lock:
                records.append(record)
                publish()

            def progress(current):
                if abort.is_set():
                    raise RuntimeError("another storage audit worker failed")
                with report_lock:
                    record.update(current)
                    publish()

            try:
                returncode, output, measurements = measured_build(
                    command,
                    workspace.cwd,
                    progress=progress,
                    env={
                        **os.environ,
                        "ZIG_LOCAL_CACHE_DIR": ".zig-cache",
                        "ZIG_GLOBAL_CACHE_DIR": ".zig-global-cache",
                    },
                    # Contract mutations can rebuild several independent
                    # archives and consumer executables, just like a cold
                    # graph. Bound each compiler/idle period separately: a
                    # six-minute final compiler is not stalled because earlier
                    # units consumed the graph's first 24 minutes.
                    timeout_seconds=3600,
                    compiler_timeout_seconds=1800,
                )
            except BaseException as err:
                with report_lock:
                    record.update(status="interrupted", error=type(err).__name__)
                    publish()
                raise
            states = {
                ("link:" + name if kind == "exe" else name): state
                for kind, name, state in COMPILES.findall(output)
            }
            elapsed = measurements["wall_seconds"]
            with report_lock:
                record.update(
                    {
                        **measurements,
                        "disk_free_after_bytes": shutil.disk_usage(work).free,
                        "status": "failed" if returncode else "completed",
                        "returncode": returncode,
                        "artifacts": states,
                    }
                )
                publish()
            if returncode:
                if measurements["timed_out"]:
                    print(
                        f"{label}: production compilation exceeded its build or compiler deadline",
                        flush=True,
                    )
                # Zig's failed compiler command can span hundreds of KB.
                print(
                    "\n".join(line for line in output.splitlines() if len(line) < 1000)
                )
                raise RuntimeError(f"{label}: build failed ({returncode})")
            if label.endswith("warm"):
                rebuilt = sorted(
                    {
                        name
                        for _, name, status in COMPILES.findall(output)
                        if status == "success"
                    }
                )
                if rebuilt:
                    with report_lock:
                        record.update(
                            status="failed",
                            error="UnexpectedWarmRebuild",
                            rebuilt_artifacts=rebuilt,
                        )
                        publish()
                    raise AssertionError(
                        f"{label}: cache relocation rebuilt production artifacts: {rebuilt}"
                    )
            missing = (ARCHIVES | CONSUMERS) - states.keys()
            if missing:
                raise AssertionError(
                    f"{label}: missing compiler results: {sorted(missing)}"
                )
            print(
                f"{label}: {elapsed}s; rebuilt: "
                + ", ".join(
                    name
                    for name, status in sorted(states.items())
                    if status == "success"
                ),
                flush=True,
            )
            return states

        build("cold")
        warm = build("warm")
        assert all(warm[name] == "cached" for name in ARCHIVES | CONSUMERS), warm

        def restart_cache(workspace, reason: str) -> None:
            # Remove Zig's objects and manifests together. A manifest retained
            # without its output can produce a false cache hit. The source
            # overlay stays at the same path with earlier edits still applied.
            for directory in (workspace.local_cache, workspace.global_cache):
                if directory.exists():
                    shutil.rmtree(directory)
            seed_global_cache(workspace.global_cache)
            build(f"{reason} cold", workspace)
            warmed = build(f"{reason} warm", workspace)
            assert all(warmed[name] == "cached" for name in ARCHIVES | CONSUMERS), (
                warmed
            )

        def run_cases(workspace, selected):
            try:
                for label, relative, rebuilt, cached in selected:
                    # Each worker retains earlier edits and owns both caches.
                    # A low-disk rollover cannot delete another worker's input.
                    if shutil.disk_usage(work).free < 12 * (1 << 30):
                        restart_cache(workspace, label)
                    path = own(workspace.root, source_owner_path(relative))
                    path.write_bytes(
                        path.read_bytes()
                        + b"\n// storage compilation ownership regression\n"
                    )
                    states = build(label, workspace)
                    for name in rebuilt:
                        assert states.get(name) == "success", (label, name, states)
                    for name in cached:
                        assert states.get(name) == "cached", (label, name, states)
                    if label in {"physical DB", "physical local query"}:
                        for name in CONSUMERS:
                            assert states.get("link:" + name) == "success", (
                                label,
                                name,
                                states,
                            )
            except BaseException:
                abort.set()
                raise

        if case_workers == 2:
            total = int(
                subprocess.check_output(
                    [
                        sys.executable,
                        str(ZIG_ROOT / "tools/run_bounded_zig_build.py"),
                        "--print-max-rss",
                    ],
                    text=True,
                )
            )
            largest = int((baseline.cwd / "zig-out/storage-audit-max-rss").read_text())
            if args.jobs >= 2 and total // 2 >= largest:
                worker_max_rss = total // 2
            else:
                print(
                    f"Using one mutation workspace: {args.jobs} compiler slots, "
                    f"{total} bytes available, {largest} bytes reserved per worker",
                    flush=True,
                )
                case_workers = 1

        workers = []
        for index in range(case_workers):
            workspace = AuditWorkspace(
                work / f"worker-{index}", args.jobs // case_workers
            )
            clone_audit_workspace(baseline, workspace)
            # Require real compiler cache hits before accepting relocation.
            # This fails closed if a future build starts embedding root paths.
            states = build(f"worker {index} warm", workspace)
            assert all(states[name] == "cached" for name in ARCHIVES | CONSUMERS), (
                states
            )
            workers.append(workspace)
        # Only hard-linked immutable objects remain shared. Drop the baseline
        # references so a worker's disk-pressure rollover can reclaim its work.
        shutil.rmtree(baseline.local_cache)
        shutil.rmtree(baseline.global_cache)
        if case_workers == 1:
            run_cases(workers[0], cases)
            return

        executor = ThreadPoolExecutor(max_workers=case_workers)
        try:
            pending = [
                executor.submit(run_cases, workspace, group)
                for workspace, group in zip(
                    workers, partition_cases(cases), strict=True
                )
            ]
            for future in as_completed(pending):
                future.result()
        finally:
            abort.set()
            executor.shutdown(wait=True, cancel_futures=True)


if __name__ == "__main__":
    main()
