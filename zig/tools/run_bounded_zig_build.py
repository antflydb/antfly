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

"""Run a Zig build with a host-aware max-RSS budget and version-appropriate scheduler."""

from __future__ import annotations

import argparse
import ast
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from patch_zig_0_16_build_runner_maxrss import patch_build_runner


DEFAULT_MEMORY_FRACTION = 4 / 5
MAX_RSS_ENV = "ANTFLY_ZIG_MAX_RSS"
CGROUP_MEMORY_LIMITS = (
    Path("/sys/fs/cgroup/memory.max"),
    Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
)


def _positive_integer(value: str) -> int | None:
    try:
        parsed = int(value.strip())
    except ValueError:
        return None
    return parsed if parsed > 0 else None


def detect_max_rss(cap: int | None = None) -> int:
    override = os.environ.get(MAX_RSS_ENV)
    if override is not None:
        parsed = _positive_integer(override)
        if parsed is None:
            raise RuntimeError(f"{MAX_RSS_ENV} must be a positive byte count")
        return min(parsed, cap) if cap is not None else parsed

    detected_budget = int(detect_memory_limit() * DEFAULT_MEMORY_FRACTION)
    return min(detected_budget, cap) if cap is not None else detected_budget


def detect_memory_limit() -> int:
    for limit_path in CGROUP_MEMORY_LIMITS:
        try:
            parsed = _positive_integer(limit_path.read_text(encoding="utf-8"))
        except OSError:
            continue
        if parsed is not None and parsed < 1 << 60:
            return parsed

    if sys.platform == "darwin":
        try:
            parsed = _positive_integer(
                subprocess.check_output(
                    ["sysctl", "-n", "hw.memsize"],
                    text=True,
                    stderr=subprocess.DEVNULL,
                )
            )
        except (OSError, subprocess.CalledProcessError):
            parsed = None
        if parsed is not None:
            return parsed

    try:
        page_size = os.sysconf("SC_PAGE_SIZE")
        physical_pages = os.sysconf("SC_PHYS_PAGES")
    except (OSError, ValueError):
        page_size = physical_pages = 0
    if page_size > 0 and physical_pages > 0:
        return page_size * physical_pages

    raise RuntimeError(
        f"could not detect available memory; set {MAX_RSS_ENV} to a byte count"
    )


def zig_lib_dir(zig: str) -> Path:
    output = subprocess.check_output([zig, "env"], text=True)
    match = re.search(
        r'^\s*\.lib_dir\s*=\s*("(?:[^"\\]|\\.)*"),\s*$',
        output,
        re.MULTILINE,
    )
    if match is None:
        raise RuntimeError("could not locate .lib_dir in `zig env` output")
    return Path(ast.literal_eval(match.group(1)))


def zig_version(zig: str) -> str:
    return subprocess.check_output([zig, "version"], text=True).strip()


def version_numbers(output: str) -> tuple[int, int, int]:
    match = re.match(r"^(\d+)\.(\d+)\.(\d+)", output)
    if match is None:
        raise RuntimeError(f"could not parse `zig version` output: {output!r}")
    return tuple(int(component) for component in match.groups())


def prepare_build_runner(
    zig: str, destination: Path, version: tuple[int, int, int] | None = None
) -> Path | None:
    version = version or version_numbers(zig_version(zig))
    if version >= (0, 17, 0):
        return None
    source = zig_lib_dir(zig) / "compiler" / "build_runner.zig"
    try:
        patch_build_runner(source, destination)
    except (OSError, RuntimeError):
        # A newer Zig may reorganize the runner after incorporating the fix.
        # In that case retain --maxrss and let the toolchain use its stock
        # runner. The known affected release remains fail-closed if its exact
        # loop cannot be recognized.
        if version <= (0, 16, 0):
            raise
        return None
    return destination


def has_build_option(arguments: Sequence[str], option: str) -> bool:
    for argument in arguments:
        if argument == "--":
            return False
        if argument == option or argument.startswith(f"{option}="):
            return True
    return False


def build_command(
    zig: str,
    build_arguments: Sequence[str],
    patched_runner: Path | None,
    max_rss: int | None,
) -> list[str]:
    try:
        option_end = build_arguments.index("--")
    except ValueError:
        option_end = len(build_arguments)
    command = [zig, *build_arguments[:option_end]]
    if patched_runner is not None and not has_build_option(
        build_arguments,
        "--build-runner",
    ):
        command.extend(("--build-runner", str(patched_runner)))
    if max_rss is not None and not has_build_option(build_arguments, "--maxrss"):
        command.extend(("--maxrss", str(max_rss)))
    command.extend(build_arguments[option_end:])
    return command


def execute_build(command: list[str], report: Path | None = None) -> int:
    if report is None:
        return subprocess.run(command, check=False).returncode
    # Reuse the ownership audit's process-tree attribution and cgroup sampler.
    # Progress is committed every 30s even if Actions ends the outer job before
    # the compiler can print its final summary. Keep the existing two-hour cap.
    from check_storage_compilation import measured_build, write_report

    report.parent.mkdir(parents=True, exist_ok=True)

    def progress(record):
        write_report(report, [{"status": "running", **record}])

    result, output, metrics = measured_build(
        command,
        Path.cwd(),
        timeout_seconds=7200,
        progress=progress,
    )
    write_report(
        report,
        [
            {
                "status": "completed" if result == 0 else "failed",
                "returncode": result,
                **metrics,
            }
        ],
    )
    print(output, end="", flush=True)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zig", default="zig", help="Zig executable")
    parser.add_argument(
        "--print-max-rss",
        action="store_true",
        help="print the detected scheduler budget in bytes and exit",
    )
    parser.add_argument(
        "--max-rss-cap",
        type=int,
        help="cap the detected aggregate scheduler budget to this byte count",
    )
    parser.add_argument("build_arguments", nargs=argparse.REMAINDER)
    parser.add_argument(
        "--report",
        type=Path,
        help="persist process-tree CPU/RSS progress on POSIX hosts",
    )
    args = parser.parse_args()
    if args.print_max_rss:
        if args.build_arguments:
            parser.error("--print-max-rss does not accept build arguments")
        if args.max_rss_cap is not None and args.max_rss_cap <= 0:
            parser.error("--max-rss-cap must be a positive byte count")
        print(detect_max_rss(args.max_rss_cap))
        return 0
    build_arguments = args.build_arguments
    if build_arguments[:1] == ["--"]:
        build_arguments = build_arguments[1:]
    if not build_arguments:
        parser.error("a Zig command is required after --")

    needs_runner = not has_build_option(build_arguments, "--build-runner")
    needs_budget = not has_build_option(build_arguments, "--maxrss")
    if args.max_rss_cap is not None and args.max_rss_cap <= 0:
        parser.error("--max-rss-cap must be a positive byte count")
    max_rss = detect_max_rss(args.max_rss_cap) if needs_budget else None

    if not needs_runner:
        return execute_build(
            build_command(args.zig, build_arguments, None, max_rss), args.report
        )

    with tempfile.TemporaryDirectory(prefix="antfly-zig-build-runner-") as temporary:
        version = zig_version(args.zig)
        patched_runner = prepare_build_runner(
            args.zig,
            Path(temporary) / "build_runner.zig",
            version_numbers(version),
        )
        command = build_command(args.zig, build_arguments, patched_runner, max_rss)
        if (
            sys.platform in ("darwin", "linux")
            and build_arguments[0] == "build"
            and version == "0.17.0"
            and os.environ.get("ANTFLY_ZIG_CACHE_GC", "1") in ("1", "dry-run")
            and not has_build_option(build_arguments, "-Drecord-compiler-outputs")
            and not has_build_option(build_arguments, "--watch")
            and not has_build_option(build_arguments, "--help")
            and not has_build_option(build_arguments, "--build-file")
            and not has_build_option(build_arguments, "-h")
        ):
            import zig_cache_gc

            cwd = Path.cwd()
            root = Path(__file__).resolve().parents[1]
            supported = (cwd / "build_support/antfly/cache_records.zig").is_file() or (
                cwd == root / "pkg/inference"
                and (root / "build_support/build.zig").is_file()
            )
            if supported:
                with zig_cache_gc.build_cache(command) as cache:
                    if cache is not None:
                        command.insert(2, "-Drecord-compiler-outputs=true")
                        return zig_cache_gc.run(
                            args.zig,
                            lambda: execute_build(command, args.report),
                            cache=cache,
                        )
        return execute_build(command, args.report)


if __name__ == "__main__":
    raise SystemExit(main())
