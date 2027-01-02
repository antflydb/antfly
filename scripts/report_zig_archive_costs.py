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

"""Measure native Zig archive code and compare matched compiler budgets."""

import argparse
import json
import math
import re
import struct
from collections import Counter, defaultdict
from pathlib import Path

from report_zig_archive_work import category, family
from summarize_zig_compile_memory import reservation, reservation_overruns
from zig_archive_sections import code_ranges

COMPILE = re.compile(
    r"compile lib (\S+) (debug|fast|safe|small) .*?success ([\d.]+)(ns|us|µs|ms|s|m|h) MaxRSS:([\d.]+)([BKMGT])"
)
SECONDS = {"ns": 1e-9, "us": 1e-6, "µs": 1e-6, "ms": 1e-3, "s": 1, "m": 60, "h": 3600}


def compile_stats(summary, mode, owners=None, cli_mode="inherit"):
    stats = {}
    exact = {}
    for warning in reservation_overruns(summary):
        if warning["kind"] == "lib":
            key = warning["unit"], warning["mode"]
            exact[key] = max(exact.get(key, 0), warning["peak_rss_bytes"])
    for name, opt, t, scale, rss, unit in COMPILE.findall(summary):
        expected = (
            cli_mode if name == "antfly-runtime-cli" and cli_mode != "inherit" else mode
        )
        if opt != expected or (owners is not None and name not in owners):
            continue
        record = {
            "compile_seconds": float(t) * SECONDS[scale],
            "peak_rss_bytes": exact.get(
                (name, opt), math.ceil(float(rss) * 1000 ** "BKMGT".index(unit))
            ),
        }
        if name in stats and record != stats[name]:
            raise ValueError(f"ambiguous compilation for {name}")
        stats[name] = record
    return stats


def add_samples(stats, memory):
    # A sampled process peak is independent of the rounded Zig summary.
    observed = {}
    for step in memory["compilations"]:
        if step["kind"] != "build-lib" or step["name"] not in stats:
            continue
        name = step["name"]
        if name in observed:
            raise ValueError(f"multiple samples for compiler name {name}")
        observed[name] = step["peak_rss_bytes"]
        stats[name]["sampled_peak_bytes"] = step.get(
            "peak_with_backend_bytes", step["peak_rss_bytes"]
        )
        stats[name]["sampled_span_seconds"] = step["observed_span_s"]


def measure(paths, stats):
    units = {}
    hashes = {}
    groups = defaultdict(Counter)
    # Track the largest owner's multiplicity for each family and pre-link
    # digest. Repetitions within one owner alone are not cross-unit copies.
    largest = {}
    matching = Counter()
    by_category = defaultdict(Counter)
    for name, path in paths.items():
        counts = Counter()
        bodies = Counter()
        categories = Counter()
        size = 0
        unattributed = 0
        for symbol, length, digest in code_ranges(path):
            size += length
            if symbol is None:
                unattributed += length
                categories["unattributed"] += length
                continue
            kind = category(symbol)
            categories[kind] += length
            key = family(symbol)
            groups[key][name] += length
            if kind != "other":
                by_category[kind][re.sub(r"__func_\d+", "__func_#", key)] += length
            counts[digest] += length
            bodies[key, digest] += length
        for body, length in bodies.items():
            prior = largest.get(body, 0)
            matching[body[0]] += min(length, prior)
            largest[body] = max(length, prior)
        row = units[name] = {
            "archive_bytes": path.stat().st_size,
            "text_bytes": size,
            "unattributed_text_bytes": unattributed,
            "unique_text_bytes": size - unattributed,
            "categories": categories,
            **stats.get(name, {}),
        }
        for digest, length in counts.items():
            prior = hashes.get(digest)
            if prior is None:
                hashes[digest] = (name, length)
                continue
            if prior:
                previous, previous_length = prior
                units[previous]["unique_text_bytes"] -= previous_length
                hashes[digest] = False
            row["unique_text_bytes"] -= length
        if "peak_rss_bytes" in row:
            row["reservation_bytes"] = reservation(
                max(row["peak_rss_bytes"], row.get("sampled_peak_bytes", 0))
            )
    for row in units.values():
        row["repeated_text_bytes"] = (
            row["text_bytes"]
            - row["unattributed_text_bytes"]
            - row["unique_text_bytes"]
        )
    ranked = sorted(
        (
            (sum(v.values()) - max(v.values()), k)
            for k, v in groups.items()
            if len(v) > 1
        ),
        reverse=True,
    )
    # Roll up the complete inventory rather than just the largest 50.
    namespaces = defaultdict(Counter)
    for total, key in ranked:
        prefix = key.partition(".")[0]
        namespaces[prefix]["families"] += 1
        namespaces[prefix]["excess_bytes"] += total
        namespaces[prefix]["matching_bytes"] += matching[key]
    return {
        "units": units,
        "category_leaders": {
            k: counts.most_common(10) for k, counts in by_category.items()
        },
        "shared_namespaces": dict(namespaces),
        "shared_names": [
            {
                "family": key,
                "excess_bytes": total,
                "matching_bytes": matching[key],
                "owners": groups[key],
            }
            for total, key in ranked[:50]
        ],
    }


def compare(current, baseline, limits):
    if (
        current.get("format_version") != baseline.get("format_version")
        or current["profile"] != baseline["profile"]
        or current["units"].keys() != baseline["units"].keys()
    ):
        raise ValueError("profile or owner set changed")
    violations = []
    if "shared_namespaces" in current and "shared_namespaces" in baseline:
        old, new = baseline["shared_namespaces"], current["shared_namespaces"]
        current["shared_namespace_delta"] = {
            prefix: {
                metric: new.get(prefix, {}).get(metric, 0)
                - old.get(prefix, {}).get(metric, 0)
                for metric in ("families", "matching_bytes", "excess_bytes")
            }
            for prefix in old.keys() | new.keys()
        }
    for name, row in current["units"].items():
        before = baseline["units"][name]
        row["delta"] = {}
        # The observed span resolves sub-minute changes hidden by Zig's
        # rounded summary. It is a sampling lower bound, not a budget.
        for key in ("sampled_span_seconds", "reservation_bytes"):
            if key in row and key in before:
                row["delta"][key] = row[key] - before[key]
        for field, percent in limits.items():
            if field not in before or field not in row:
                if field in before or field in row:
                    raise ValueError(f"{name}: unmatched {field}, check cached steps")
                continue
            row["delta"][field] = row[field] - before[field]
            if row[field] > before[field] * (1 + percent / 100):
                violations.append(
                    f"{name}: {field} {before[field]} -> {row[field]} (+{percent}% allowed)"
                )
    return violations


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archives", type=Path, nargs="+")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument(
        "--mode", required=True, choices=("debug", "fast", "safe", "small")
    )
    parser.add_argument(
        "--profile",
        required=True,
        help="Toolchain, strip setting, CPU, host and feature set",
    )
    parser.add_argument(
        "--cli-mode",
        default="inherit",
        choices=("inherit", "debug", "fast", "safe", "small"),
    )
    parser.add_argument("--summary", type=Path, help="Zig --summary all output")
    parser.add_argument(
        "--memory",
        type=Path,
        help="Sampled build.memory.json from diagnose-zig-build-memory.sh",
    )
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--size-growth", type=float, default=0)
    parser.add_argument("--time-growth", type=float, default=20)
    parser.add_argument("--rss-growth", type=float, default=20)
    args = parser.parse_args()
    paths = {p.stem.removeprefix("lib"): p for p in args.archives}
    if len(paths) != len(args.archives):
        parser.error("duplicate archive name")
    try:
        stats = (
            compile_stats(args.summary.read_text(), args.mode, paths, args.cli_mode)
            if args.summary
            else {}
        )
        if args.baseline and args.summary and not stats:
            parser.error(
                "no measured steps for this comparison, check mode and cached steps"
            )
        if args.memory:
            if not args.summary:
                parser.error("--memory requires --summary")
            add_samples(stats, json.loads(args.memory.read_text()))
        result = measure(paths, stats)
        result["format_version"] = 2
        result["limitations"] = (
            "Excess bytes group matching names. Matching bytes also require identical pre-link code. Neither establishes equivalent relocation targets or final link savings. Text includes padding and anonymous ranges. Only named ranges enter duplication estimates. Summary time and RSS are truncated, samples are lower bounds. Missing steps have no compile measurements."
        )
        result["unmeasured"] = sorted(paths.keys() - stats.keys())
        result["profile"] = [args.target, args.mode, args.profile]
        if args.cli_mode not in ("inherit", args.mode):
            result["profile"].append("cli=" + args.cli_mode)
        limits = {
            "archive_bytes": args.size_growth,
            "text_bytes": args.size_growth,
            "peak_rss_bytes": args.rss_growth,
            "sampled_peak_bytes": args.rss_growth,
            "compile_seconds": args.time_growth,
        }
        if not all(math.isfinite(x) and x >= 0 for x in limits.values()):
            parser.error("growth percentages must be finite and nonnegative")
        result["growth_percent"] = limits
        result["violations"] = (
            compare(result, json.loads(args.baseline.read_text()), limits)
            if args.baseline
            else []
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    except (OSError, ValueError, KeyError, struct.error, IndexError) as err:
        parser.error(str(err))
    if result["violations"]:
        raise SystemExit("\n".join(result["violations"]))


if __name__ == "__main__":
    main()
