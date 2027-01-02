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

"""Summarize diagnose-zig-build-memory.sh samples; never rewrite reservations."""

import argparse
import json
from pathlib import Path
import re
import shlex
import shutil

GIB = 1024**3


def reservation(peak):
    # 20% headroom, rounded up to 256 bytes like the Zig scheduler.
    return ((peak * 6 + 1279) // 1280) * 256


def reservation_overruns(output):
    # Zig 0.17 can return success after exceeding max_rss. Its diagnostic
    # includes exact byte counts even when a short spike escaped the sampler.
    failure = re.compile(r"\bcompile (\S+) (\S+) (\S+) .* failure$")
    sizes = re.compile(
        r"memory usage peaked at .*?\((\d+) bytes\), "
        r"exceeding the declared upper bound of .*?\((\d+) bytes\)"
    )
    previous = ""
    for line in output.splitlines():
        if match := sizes.search(line):
            compiler = failure.search(previous)
            yield {
                "kind": compiler[1] if compiler else None,
                "unit": compiler[2] if compiler else None,
                "mode": compiler[3] if compiler else None,
                "peak_rss_bytes": int(match[1]),
                "reservation_bytes": int(match[2]),
            }
        previous = line


def expand_response_files(command, response_dir=None, cache=None, capture_dir=None):
    """Retain response files with the trace; missing arguments must fail closed."""
    if " @" not in command:
        return command
    cache = {} if cache is None else cache

    def expand(arguments, active=()):
        result = []
        for index, argument in enumerate(arguments):
            # Zig 0.17's configurer names modules @build/@dependencies.
            # A dependency name is an argument, never a response file.
            if not argument.startswith("@") or (
                index and arguments[index - 1] == "--dep"
            ):
                result.append(argument)
                continue
            path = Path(argument[1:])
            if not path.is_file() and response_dir is not None:
                path = Path(response_dir) / path.name
            path = path.resolve()
            if path in active or len(active) >= 8:
                raise ValueError(f"recursive compiler response file: {path}")
            if path not in cache:
                try:
                    content = path.read_text()
                    cache[path] = shlex.split(content)
                    if capture_dir is not None:
                        destination = Path(capture_dir) / path.name
                        destination.parent.mkdir(parents=True, exist_ok=True)
                        if destination.exists() and destination.read_text() != content:
                            raise ValueError(
                                f"response file basename collision: {path.name}"
                            )
                        if destination.resolve() != path:
                            shutil.copyfile(path, destination)
                except OSError as error:
                    raise ValueError(
                        f"compiler response file unavailable: {path}; retain it or use --response-dir"
                    ) from error
            result.extend(expand(cache[path], (*active, path)))
        return result

    return shlex.join(expand(shlex.split(command)))


def include_staged_backends(compilations, samples):
    """Count a bitcode backend with its driver only during overlapping polls."""
    inputs = {}
    for pid, row in compilations.items():
        if row["kind"] not in ("clang", "build-lib"):
            continue
        paths = [arg for arg in shlex.split(row["command"]) if arg.endswith(".bc")]
        if len(paths) == 1:
            inputs[pid] = paths[0]
    if not inputs:
        return
    for poll in samples.values():
        drivers = {}
        backends = {}
        for pid, rss in poll.items():
            path = inputs.get(pid)
            if path is None:
                continue
            if compilations[pid]["kind"] == "build-lib":
                drivers.setdefault(path, []).append(pid)
            else:
                backends[path] = backends.get(path, 0) + rss
        for path, rss in backends.items():
            matches = drivers.get(path, [])
            if len(matches) == 1:
                pid = matches[0]
                row = compilations[pid]
                row["peak_with_backend_bytes"] = max(
                    row.get("peak_with_backend_bytes", row["peak_rss_bytes"]),
                    poll[pid] + rss,
                )


def summarize(text, response_dir=None, capture_dir=None):
    units = {}
    compilations = {}
    samples = {}
    precise_samples = True
    response_cache = {}
    unit_by_pid = {}
    for line in text.splitlines()[1:]:
        fields = line.split("\t")
        if len(fields) not in (6, 7):
            raise ValueError("expected six legacy or seven current TSV fields")
        _, elapsed, pid, rss_kib, _, command = fields[:6]
        size = int(rss_kib) * 1024
        if size < 0:
            raise ValueError("negative RSS")
        precise_samples &= len(fields) == 7
        sample = fields[6] if len(fields) == 7 else elapsed
        # Legacy traces can include several polls within one second. Their
        # per-PID maxima form an upper envelope, not a simultaneous RSS peak.
        processes = samples.setdefault(sample, {})
        processes[pid] = max(processes.get(pid, 0), size)
        expanded = expand_response_files(
            command, response_dir, response_cache, capture_dir
        )
        arguments = shlex.split(expanded)
        kind = next(
            (
                a
                for a in arguments
                if a
                in ("test", "test-obj", "build-exe", "build-lib", "build-obj", "clang")
            ),
            None,
        )
        if kind is not None:

            def values(flag):
                return [
                    arguments[i + 1] for i, a in enumerate(arguments[:-1]) if a == flag
                ]

            names = values("--name")
            # PID identifies separate compilations with the same name (Zig
            # defaults test artifacts to "test"). Do not merge their peaks.
            row = compilations.setdefault(
                pid,
                {
                    "pid": int(pid),
                    "name": names[0]
                    if names
                    else ("clang" if kind == "clang" else "test"),
                    "kind": kind,
                    "command": expanded,
                    "roots": [a for a in arguments if a.startswith("-M")],
                    "compile_filters": values("--test-filter"),
                    "optimize_flags": [a for a in arguments if a.startswith("-O")],
                    "first_observed_s": float(elapsed),
                    "last_observed_s": float(elapsed),
                    "peak_rss_bytes": 0,
                },
            )
            row["last_observed_s"] = float(elapsed)
            if size > row["peak_rss_bytes"] or "peak_observed_s" not in row:
                row["peak_rss_bytes"] = size
                row["peak_observed_s"] = float(elapsed)
            row["observed_span_s"] = row["last_observed_s"] - row["first_observed_s"]
        match = re.search(
            r"(?:^|\s)--name\s+(antfly(?:-[\w-]+)?|libantfly)(?:\s|$)",
            expanded,
        )
        if not match:
            continue
        unit = (
            "storage_kernel"
            if match[1] == "antfly-storage-kernel"
            else (
                match[1].removeprefix("antfly-runtime-")
                if match[1].startswith("antfly-runtime-")
                else match[1].removeprefix("antfly-").replace("-", "_")
            )
        )
        unit_by_pid[pid] = unit
        row = units.setdefault(unit, {"peak_rss_bytes": 0, "command": command})
        if size > row["peak_rss_bytes"]:
            row.update(peak_rss_bytes=size, command=command)
    if precise_samples:
        include_staged_backends(compilations, samples)
        for pid, unit in unit_by_pid.items():
            peak = compilations.get(pid, {}).get("peak_with_backend_bytes")
            if peak is not None:
                row = units[unit]
                row["peak_with_backend_bytes"] = max(
                    row.get("peak_with_backend_bytes", row["peak_rss_bytes"]), peak
                )
    for row in units.values():
        claim = reservation(row.get("peak_with_backend_bytes", row["peak_rss_bytes"]))
        row["minimum_reservation_bytes"] = claim
        row["minimum_reservation_gib"] = (claim + GIB - 1) // GIB
    return {
        "format_version": 1,
        "units": units,
        "compilations": list(compilations.values()),
        "timing_is_sampled_lower_bound": True,
        "argument_attribution_note": "Response files preserve arguments; ps command strings may lose quoting.",
        "sampled_compiler_aggregate_peak_bytes": max(
            (sum(p.values()) for p in samples.values()), default=0
        ),
        "aggregate_is_same_poll": precise_samples,
        "reservation_headroom_percent": 20,
        "qualification": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--response-dir", type=Path, help="Directory of retained Zig response files"
    )
    parser.add_argument(
        "--capture-response-dir",
        type=Path,
        help="Copy compiler response files for portable trace attribution",
    )
    args = parser.parse_args()
    report = summarize(
        args.trace.read_text(), args.response_dir, args.capture_response_dir
    )
    report["trace"] = str(args.trace.resolve())
    args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
