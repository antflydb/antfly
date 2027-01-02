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

"""Compare stripped operation owners and their callers across an extraction."""

import argparse
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path

from cache_overlay import compile_state, freeze_zig_sources, link_children

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent / "scripts"))
from summarize_zig_compile_memory import reservation_overruns
from zig_archive_sections import code_ranges

API = "antfly-runtime-api_kernel"
HANDLER = "pkg/antfly/src/api/http_server.zig"
OWNERS = {
    f"antfly-{name}-coordinator": f"pkg/antfly-embedded/src/{name}/coordinator.zig"
    for name in ("restore", "backup", "query")
}
SQL = "antfly-sql-compiler"
OWNERS[SQL] = "pkg/antfly-embedded/src/sql/grammar.zig"

STORAGE = "antfly-storage-kernel"
SERVERLESS = "antfly-runtime-serverless"
PROFILES = {
    "runtime-unit-api_kernel": (API, HANDLER, tuple(OWNERS)),
    "runtime-unit-storage-adapter": (
        STORAGE,
        "pkg/antfly/src/api/table_reads.zig",
        ("antfly-query-coordinator", SQL),
    ),
    "runtime-unit-distributed": (
        "antfly-runtime-distributed",
        "pkg/antfly/src/api/table_reads.zig",
        ("antfly-query-coordinator", SQL),
    ),
    "runtime-unit-serverless": (
        SERVERLESS,
        "pkg/antfly/src/serverless/query/indexed_reader.zig",
        (),
    ),
}


def profile_owners(step, optimize, linux_baseline=False):
    # Assert the same production graph as sharedSqlCompiler, including the
    # Linux Fast performance exception. Benchmark-only targets don't count.
    system, arch = ("Linux", "x86_64") if linux_baseline else (platform.system(), platform.machine())
    shared_sql = (
        (system, arch) == ("Linux", "x86_64") and optimize == "debug"
    ) or (
        (system, arch) == ("Darwin", "arm64") and optimize in ("debug", "fast")
    )
    return [name for name in PROFILES[step][2] if name != SQL or shared_sql]


def phases(root, optimize, step, linux_baseline=False):
    yield "cold", None, None
    unit, caller, _ = PROFILES[step]
    owners = profile_owners(step, optimize, linux_baseline)
    existing = [name for name in owners if (root / OWNERS[name]).exists()]
    # One edit of the original caller measures the pre-extraction rebuild.
    # Avoid a second cold ReleaseFast compile just for that control.
    if len(existing) < len(owners) and optimize == "debug":
        yield "edit", unit, caller
    for name in existing:
        yield "edit-" + name.split("-")[1], name, OWNERS[name]


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def new_sources():
    # A new, unstaged owner must not leak into the control overlay.
    return git(
        "ls-files",
        "--others",
        "--exclude-standard",
        "-z",
        "--",
        ":(glob)*.zig",
        "build_support/*.zig",
        "lib/*.zig",
        "pkg/*.zig",
    )


def snapshot(root, ref):
    for name in (
        "LICENSES",
        "THIRD_PARTY_NOTICES.md",
        "scripts",
        "specs",
        "openapi.yaml",
    ):
        (root.parent / name).symlink_to(ROOT.parent / name)
    link_children(ROOT, root)
    # Freeze all Zig inputs. Restore the baseline from Git only in private
    # copies. Refuse to mix versions of assets, submodules or generated data.
    freeze_zig_sources(ROOT, root)
    if ref:
        changes = git(
            "diff", "--relative", "--no-renames", "--name-only", "-z", ref, "--", "."
        ) + new_sources()
        for name in changes.decode().split("\0"):
            if not name or name.startswith("tools/") or name == "COMPILATION.md":
                continue
            path = root / name
            if (
                not name.endswith(".zig")
                or path.resolve() != path
                or not path.is_relative_to(root)
            ):
                raise ValueError(f"non-local or non-Zig input changed: {name}")
            if git("ls-tree", ref, "--", name):
                path.parent.mkdir(exist_ok=True, parents=True)
                path.write_bytes(git("show", f"{ref}:zig/{name}"))
            else:
                path.unlink(missing_ok=True)


def measure(root, args, label, report):
    cache = root / ".zig-cache"
    caller, _, _ = PROFILES[args.unit]
    profiles = profile_owners(args.unit, args.optimize, args.linux_baseline)
    owners = [unit for unit in profiles if (root / OWNERS[unit]).exists()]
    flags = [
        args.unit,
        f"-Doptimize={args.optimize}",
        "-Dstrip=true",
        "-Dlocal-inference=false",
        "-Dmetal=false",
        "-Dcuda=false",
        "-Dsystem-blas=false",
        "-j1",
        "--summary",
        "all",
    ]
    if args.linux_baseline:
        flags.extend(
            [
                "-Dtarget=x86_64-linux-gnu",
                "-Dcpu=baseline",
                "-Dshared-pdf-templates=true",
                "-Dshared-pdf-sessions=false",
                "-Dshared-image-operations=false",
                "-Dshared-lake-execution=false",
            ]
        )
    env = dict(os.environ, ZIG_LOCAL_CACHE_DIR=str(cache))
    for phase, changed, path in phases(root, args.optimize, args.unit, args.linux_baseline):
        if path:
            with (root / path).open("a") as f:
                f.write(f"\n// Isolated change in {changed}.\n")
        name = f"{label}-{args.optimize}-{phase}"
        prefix = f"{args.report.name}.{name}"
        memory = args.report.with_name(prefix + ".memory.json")
        log = args.report.with_name(prefix + ".log")
        print(name, flush=True)
        with log.open("w") as stream:
            result = subprocess.run(
                [
                    sys.executable,
                    "tools/run_bounded_zig_build.py",
                    "--report",
                    str(memory),
                    "--",
                    "build",
                    *flags,
                ],
                check=False,
                env=env,
                cwd=root,
                stdout=stream,
                stderr=subprocess.STDOUT,
            )
        if result.returncode:
            raise RuntimeError(f"{name} failed, see {log}")
        stats = json.loads(memory.read_text())[0]
        row = {
            key: stats[key]
            for key in (
                "wall_seconds",
                "cpu_seconds",
                "cpu_accounting_complete",
                "peak_build_tree_rss_bytes",
                "peak_process_rss_bytes",
            )
        }
        output = log.read_text()
        if SQL not in profiles and f"compile lib {SQL} " in output:
            raise RuntimeError(f"{name}: unexpected SQL compiler dependency")
        overruns = list(reservation_overruns(output))
        row.update(flags=flags, units={}, reservation_overruns=overruns)
        for overrun in overruns:
            print(
                f"warning: {name} exceeded a Zig memory reservation: {overrun}",
                file=sys.stderr,
            )
        for unit in [caller, *owners]:
            state = compile_state(output, "lib", unit, args.optimize)
            expected = "success" if changed in (None, unit) else "cached"
            if state != expected:
                raise RuntimeError(f"{name}: {unit} expected {expected}, got {state}")
            archive = max(
                cache.glob(f"o/*/lib{unit}.a"), key=lambda p: p.stat().st_mtime_ns
            )
            row["units"][unit] = {
                "compiler": state,
                "archive_bytes": archive.stat().st_size,
                "code_bytes": sum(size for _, size, _ in code_ranges(archive)),
            }
        report[name] = row
        print(json.dumps(row), flush=True)
        args.report.write_text(json.dumps(report, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    control = parser.add_mutually_exclusive_group()
    control.add_argument("--baseline", default="HEAD^")
    control.add_argument(
        "--candidate-only",
        action="store_true",
        help="Skip the control build when repeating a profile against a recorded baseline",
    )
    parser.add_argument("--linux-baseline", action="store_true")
    parser.add_argument("--unit", choices=PROFILES, default="runtime-unit-api_kernel")
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--optimize", choices=("debug", "fast"), required=True)
    args = parser.parse_args()
    args.report = args.report.resolve()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    cache = (ROOT / ".zig-cache").resolve()
    cache.mkdir(exist_ok=True)
    ref = None
    if not args.candidate_only:
        ref = (
            git("rev-parse", "--verify", "--end-of-options", args.baseline + "^{commit}")
            .decode()
            .strip()
        )
    report = {
        "baseline": ref,
        "head": git("rev-parse", "HEAD").decode().strip(),
        "worktree_changes": bool(
            git("diff", "--name-only", "HEAD", "--", ".") or new_sources()
        ),
        "unit": args.unit,
    }
    for label, source in [("before", ref), ("after", None)]:
        if label == "before" and ref is None:
            continue
        with tempfile.TemporaryDirectory(
            dir=cache, prefix="restore-costs-"
        ) as directory:
            root = Path(directory) / "zig"
            snapshot(root, source)
            measure(root, args, label, report)


if __name__ == "__main__":
    main()
