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

"""Compare isolated stripped JSON readers and writers against a Git revision."""

import argparse
import contextlib
import json
import platform
import re
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENDPOINTS = ("client", "server", "mixed", "populated")
TYPES = "zig/pkg/antfly-server-api/src/openapi/generated/antfly_admin_openapi/types.zig"


def run(*args):
    return subprocess.run(
        args,
        cwd=ROOT,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    ).stdout


def measure(mode, op, baseline, rounds, cache, reader=None):
    cmd = [
        sys.executable,
        "tools/run_bounded_zig_build.py",
        "--",
        "build",
        "--build-file",
        "json_wire.build.zig",
        *(["--cache-dir", cache] if cache else []),
        "-Dstrip=true",
        *([f"-Dreader={reader}"] if reader else []),
        *([f"-Dsample={op}"] if op in ENDPOINTS else []),
        *(["-Dresponses=true"] if op == "responses" else []),
        f"-Doptimize={mode}",
        f"-Dwrite={str(op == 'write').lower()}",
        f"-Dexisting={str(op == 'existing').lower()}",
        f"-Dcomponents={str(op == 'components').lower()}",
        f"-Dcorpus={str(op == 'corpus').lower()}",
        f"-Dbaseline={str(baseline).lower()}",
        "--summary",
        "all",
    ]
    builds = []
    for _ in range(2 if cache else 1):
        # A different options source forces the unit to recompile, keeping dependencies warm.
        start = time.monotonic()
        log = run(*cmd, f"-Drevision={time.time_ns()}") if cache else run(*cmd)
        wall = time.monotonic() - start
        match = re.search(r"compile exe json-wire .*? success (\S+) MaxRSS:(\S+)", log)
        if not cache and re.search(r"compile exe json-wire .*? cached", log):
            builds.append({"cached": True, "wall_s": round(wall, 3)})
            continue
        if not match:
            raise RuntimeError(log)
        builds.append(
            {"wall_s": round(wall, 3), "compiler": match[1], "peak": match[2]}
        )
    exe = ROOT / "zig-out/bin/json-wire"
    samples = {}
    hashes = {}
    memory = {}
    for _ in range(rounds):
        for row in run(exe).splitlines():
            name, ns, checksum, *metrics = row.split()
            if op == "populated":
                calls, peak = map(int, metrics)
                usage = {
                    "allocations": calls,
                    "peak_bytes": peak,
                    "input_bytes": int(checksum),
                }
                if memory.setdefault(name, usage) != usage:
                    raise RuntimeError(f"unstable allocation metrics for {name}")
            key = name.split(".")[-1]
            if hashes.setdefault(key, checksum) != checksum:
                raise RuntimeError(f"unstable output for {key}")
            samples.setdefault(key, []).append(int(ns))
    if (
        len(samples)
        != {
            "write": 4,
            "read": 6,
            "existing": 6,
            "corpus": 1,
            "components": 7,
            **dict.fromkeys(ENDPOINTS, 1),
            "populated": 5,
            "records": 1,
            "responses": 1,
        }[op]
    ):
        raise RuntimeError("incomplete JSON wire benchmark")
    return {
        "bytes": exe.stat().st_size,
        "builds": builds,
        "ns_per_op": {k: statistics.median(v) for k, v in samples.items()},
        "hashes": hashes,
        **({"memory": memory} if memory else {}),
    }


def summary(path, mode, op, before, after):
    def change(a, b):
        return f"{a} → {b} ({(b / a - 1):+.1%})" if a else f"{a} → {b}"

    with path.open("a") as report:
        print(f"### {mode} / {op}\n", file=report)
        print("| Metric | Reference → candidate |\n|---|---:|", file=report)
        print(
            f"| Stripped bytes | {change(before['bytes'], after['bytes'])} |",
            file=report,
        )
        for name, a, b in zip(
            ("Build", "Rebuild"), before["builds"], after["builds"], strict=False
        ):
            if a.get("cached") or b.get("cached"):
                continue
            print(
                f"| {name} seconds | {change(a['wall_s'], b['wall_s'])} |", file=report
            )
            print(f"| {name} compiler peak | {a['peak']} → {b['peak']} |", file=report)
        for label, elapsed in before["ns_per_op"].items():
            print(
                f"| {label} ns/op | {change(elapsed, after['ns_per_op'][label])} |",
                file=report,
            )
            if "memory" in before:
                for metric in ("allocations", "peak_bytes"):
                    print(
                        f"| {label} {metric} | {change(before['memory'][label][metric], after['memory'][label][metric])} |",
                        file=report,
                    )
        print(file=report)


def check_budget(mode, op, variants):
    """Compare the same workload on the same host. Timing and RSS are noisy."""
    reference, candidate = variants["standard"], variants["descriptor"]
    hard = []

    def check(label, a, b, ratio=1.2, *, advisory=False):
        if b <= a * ratio:
            return
        message = f"{mode} {op} {label} {a} → {b} (limit {ratio:.2f}x)"
        if advisory:
            print(f"::warning::{message}", file=sys.stderr)
        else:
            hard.append(message)

    # The two full inventories must retain meaningful size savings.
    # Small programs have different fixed costs.
    if op in ("server", "client"):
        check("stripped bytes", reference["bytes"], candidate["bytes"], 0.95)
    if op == "populated":
        for name, stats in reference["memory"].items():
            other = candidate["memory"][name]
            for metric in ("allocations", "peak_bytes"):
                check(f"{name} {metric}", stats[metric], other[metric])
    for name, elapsed in reference["ns_per_op"].items():
        check(f"{name} ns/op", elapsed, candidate["ns_per_op"][name], advisory=True)
    a, b = reference["builds"][0], candidate["builds"][0]
    if "peak" in a and "peak" in b:
        check("build seconds", a["wall_s"], b["wall_s"], advisory=True)

        def rss(raw):
            match = re.fullmatch(r"([0-9.]+)([KMGT]?)", raw)
            if not match:
                raise ValueError(f"Unexpected Zig RSS {raw}")
            return int(float(match[1]) * 1024 ** " KMGT".index(match[2] or " "))

        check("compiler peak bytes", rss(a["peak"]), rss(b["peak"]), advisory=True)
    return hard


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", help="Git ref with original generated serializers")
    parser.add_argument(
        "--summary", type=Path, help="Append Markdown comparison tables"
    )
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--mode", choices=["debug", "fast"])
    parser.add_argument(
        "--operation",
        choices=[
            "read",
            "existing",
            "write",
            "corpus",
            "components",
            "records",
            "responses",
            *ENDPOINTS,
        ],
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Reuse the normal cache and skip the forced rebuild",
    )
    parser.add_argument(
        "--budgets",
        action="store_true",
        help="Check endpoint size and memory budgets and warn on timing and compiler RSS",
    )
    args = parser.parse_args()
    failures = []
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    ref = run(
        "git", "rev-parse", "--verify", "--end-of-options", args.base + "^{commit}"
    ).strip()
    cache = ROOT / ".zig-cache"
    (cache / "json-wire-reference").mkdir(exist_ok=True, parents=True)
    (cache / "json-wire-reference/types.zig").write_text(
        run("git", "show", f"{ref}:{TYPES}")
    )
    if args.operation in (None, "corpus"):
        source = "zig/pkg/antfly-embedded/src/openapi/generated/openai_api/types.zig"
        output = cache / "json-wire-reference/openai/types.zig"
        output.parent.mkdir(exist_ok=True)
        output.write_text(run("git", "show", f"{ref}:{source}"))
    if args.operation in (None, "components", "existing"):
        src = cache / "json-wire-reference/src"
        src.mkdir(exist_ok=True)
        names = run(
            "git", "ls-tree", "--full-tree", "--name-only", f"{ref}:zig/lib/json/src"
        ).splitlines()
        for filename in names:
            if filename.endswith(".zig") and filename != "wire_probe.zig":
                (src / filename).write_text(
                    run("git", "show", f"{ref}:zig/lib/json/src/{filename}")
                )
        (src / "wire_probe.zig").write_text(
            (ROOT / "lib/json/src/wire_probe.zig").read_text()
        )
    # Bootstrap the build runner before measuring either side on a fresh CI host.
    run(
        sys.executable,
        "tools/run_bounded_zig_build.py",
        "--",
        "build",
        "--build-file",
        "json_wire.build.zig",
        "--help",
    )
    for mode in [args.mode] if args.mode else ["debug", "fast"]:
        candidate_reader = None
        for op in (
            [args.operation]
            if args.operation
            else [
                "read",
                "existing",
                "write",
                "corpus",
                "components",
                "records",
                "responses",
                *ENDPOINTS,
            ]
        ):
            if op in ("records", "responses", *ENDPOINTS):
                if mode == (args.mode or "debug"):
                    # Run actual decoded value comparisons outside the timed binaries.
                    measure("debug", op, False, 1, None, "check")
                variants = {}
                references = (
                    ("standard",) if op in ENDPOINTS else ("standard", "indexed")
                )
                for reader in (*references, "descriptor"):
                    with (
                        contextlib.nullcontext()
                        if args.quick or op in ENDPOINTS
                        else tempfile.TemporaryDirectory(
                            dir=cache, prefix="json-wire-"
                        ) as local
                    ):
                        result = measure(mode, op, False, args.rounds, local, reader)
                        del result["hashes"]
                        variants[reader] = result
                if args.budgets and op in ENDPOINTS:
                    failures.extend(check_budget(mode, op, variants))
                if args.summary:
                    for name in references:
                        summary(
                            args.summary,
                            mode,
                            f"{op} {name} vs descriptor",
                            variants[name],
                            variants["descriptor"],
                        )
                print(
                    json.dumps(
                        {
                            "host": platform.platform(),
                            "zig": run("zig", "version").strip(),
                            "mode": mode,
                            "operation": op,
                            **variants,
                        }
                    ),
                    flush=True,
                )
                continue
            pair = []
            for baseline in (True, False):
                if op == "existing" and not baseline and candidate_reader is not None:
                    pair.append(candidate_reader.copy())
                    continue
                with (
                    contextlib.nullcontext()
                    if args.quick
                    else tempfile.TemporaryDirectory(
                        dir=cache, prefix="json-wire-"
                    ) as local
                ):
                    pair.append(measure(mode, op, baseline, args.rounds, local))
            before, after = pair
            if op == "read":
                candidate_reader = after.copy()
            if before.pop("hashes") != after.pop("hashes"):
                raise RuntimeError("wire checksum mismatch")
            if args.summary:
                summary(args.summary, mode, op, before, after)
            print(
                json.dumps(
                    {
                        "host": platform.platform(),
                        "zig": run("zig", "version").strip(),
                        "base": ref,
                        "mode": mode,
                        "operation": op,
                        "before": before,
                        "after": after,
                    }
                ),
                flush=True,
            )
    if failures:
        sys.exit("\n".join(failures))


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.stdout or str(exc))
