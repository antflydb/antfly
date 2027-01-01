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
import math
import platform
import re
import shutil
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


def previous_sources(ref, dest):
    """Stage the reference and check the entire reader input inventory."""
    identical = True
    for directory in (
        "lib/json/src",
        "pkg/antfly-embedded/src/openapi/generated",
        "pkg/antfly-client/src/openapi/generated/antfly_client_openapi",
        "pkg/antfly-server-api/src/openapi/generated/antfly_public_server_openapi",
    ):
        tree = f"{ref}:zig/{directory}"
        names = run("git", "ls-tree", "--full-tree", "-r", "--name-only", tree)
        output = dest / directory
        output.mkdir(parents=True)
        files = {name for name in names.splitlines() if name.endswith(".zig")}
        local = ROOT / directory
        local_files = {
            p.relative_to(local).as_posix() for p in local.rglob("*.zig") if p.is_file()
        }
        if files != local_files:
            identical = False
        for name in sorted(files):
            (output / name).parent.mkdir(exist_ok=True, parents=True)
            data = subprocess.check_output(["git", "show", f"{tree}/{name}"], cwd=ROOT)
            (output / name).write_bytes(data)
            if identical and (local / name).read_bytes() != data:
                identical = False
    return identical


def parse_ns(value):
    # Arena phase timings retain fractional ns/op. Reject non-finite samples
    # so that a malformed measurement cannot silently pass the budget check.
    if not re.fullmatch(r"[0-9]{1,20}(?:\.[0-9]{1,3})?", value):
        raise ValueError(f"invalid ns/op: {value}")
    return float(value) if "." in value else int(value)


def compare_executables(previous, current, old_checksums, new_checksums):
    if old_checksums != new_checksums:
        raise RuntimeError("reference and current benchmark checksums differ")
    # Same length alone misses changes to code layout. Compare outside timing
    # and keep running the regular paired checks even for identical inputs.
    return previous.read_bytes() == current.read_bytes()


def paired_samples(paths, rounds):
    """Interleave the two binaries, reversing order on alternating rounds."""
    # Executable path length can change process stack layout. Identical
    # binaries at different path lengths differed by 14% on arm64 macOS.
    if len(bytes(Path(paths[0]))) != len(bytes(Path(paths[1]))):
        raise ValueError("paired executable paths must be equal in byte length")
    results = [{}, {}]
    for i in range(rounds):
        for side in (0, 1) if i % 2 == 0 else (1, 0):
            for row in run(paths[side]).splitlines():
                name, ns, *_ = row.split()
                results[side].setdefault(name, []).append(parse_ns(ns))
    if any(
        not side or any(len(v) != rounds for v in side.values()) for side in results
    ):
        raise RuntimeError("incomplete paired samples")
    if results[0].keys() != results[1].keys():
        raise RuntimeError("reference and current inventories differ")
    return results


def paired_change(before, after):
    """Median paired difference with a conservative binomial sign interval.

    Drop k observations from each end while the probability of at most k
    successes in n fair trials stays below 2.5%. Short runs may lack a
    finite two-sided interval. Differences are candidate minus reference.
    """
    # The phase probe reports thousandths of a nanosecond. Discard binary
    # float residue, including when the budget scales both sides by integers.
    diffs = sorted(round(b - a, 3) for a, b in zip(before, after, strict=True))
    n = len(diffs)
    tail = 0
    interval = None
    for k in range(n // 2):
        tail += math.comb(n, k)
        if 40 * tail > 2**n:
            break
        interval = [diffs[k], diffs[-1 - k]]
    return {"median_ns": statistics.median(diffs), "ci95_ns": interval}


def timings(samples):
    return {
        "ns_per_op": {k: statistics.median(v) for k, v in samples.items()},
        "samples_ns": samples,
    }


def measure_variants(mode, op, rounds, cache, quick):
    """Compare isolated implementations using identical payloads."""
    with tempfile.TemporaryDirectory(dir=cache, prefix=f"{op}-") as tmp:
        paths = [Path(tmp) / name for name in ("earlier", "current")]
        results = []
        for baseline, path in zip((True, False), paths):
            with (
                contextlib.nullcontext()
                if quick
                else tempfile.TemporaryDirectory(
                    dir=cache, prefix="json-wire-"
                ) as local
            ):
                results.append(measure(mode, op, baseline, 1, local))
                shutil.copy2(ROOT / "zig-out/bin/json-wire", path)
        before, after = results
        if before.pop("hashes") != after.pop("hashes"):
            raise RuntimeError(f"{op} checksum mismatch")
        old, new = paired_samples(paths, rounds)
        before.update(timings(old))
        after.update(timings(new))
        after["paired"] = {k: paired_change(old[k], new[k]) for k in old}
        return before, after


def build_command(cache=None):
    # The build file lives outside the server package to avoid fetching its
    # dependencies. Keep the cache and output in the normal Zig workspace.
    return [
        sys.executable,
        "tools/run_bounded_zig_build.py",
        "--",
        "build",
        "--build-file",
        "build_support/json_wire.build.zig",
        "--cache-dir",
        cache or ROOT / ".zig-cache",
        "--prefix",
        ROOT / "zig-out",
    ]


def measure(mode, op, baseline, rounds, cache, reader=None, source=None):
    cmd = [
        *build_command(cache),
        "-Dstrip=true",
        *([f"-Dreader-source={source.relative_to(ROOT)}"] if source else []),
        *([f"-Dreader={reader}"] if reader else []),
        *([f"-Dsample={op}"] if op in ENDPOINTS else []),
        *(["-Dresponses=true"] if op == "responses" else []),
        f"-Doptimize={mode}",
        f"-Dwrite={str(op == 'write').lower()}",
        f"-Dexisting={str(op == 'existing').lower()}",
        f"-Dinternal={str(op in ('internal', 'collections', 'structures', 'cache-wire')).lower()}",
        f"-Dcollections={str(op == 'collections').lower()}",
        f"-Dcache-wire={str(op == 'cache-wire').lower()}",
        f"-Dstructures={str(op == 'structures').lower()}",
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
            if op == "populated" and name not in (
                "ArenaInit",
                "ArenaDecode",
                "ArenaCleanup",
                "SuccessDispatch",
            ):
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
            samples.setdefault(key, []).append(parse_ns(ns))
    if (
        len(samples)
        != {
            "write": 4,
            "read": 6,
            "existing": 6,
            "internal": 28,
            "collections": 10,
            "structures": 22,
            "cache-wire": 3,
            "corpus": 1,
            "components": 7,
            **dict.fromkeys(ENDPOINTS, 1),
            "populated": 10
            if reader == "handler"
            else (15 if reader == "check" else 9),
            "records": 1,
            "responses": 1,
        }[op]
    ):
        raise RuntimeError("incomplete JSON wire benchmark")
    return {
        "bytes": exe.stat().st_size,
        "builds": builds,
        **timings(samples),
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
        if "identical_executable" in before:
            match = "identical" if before["identical_executable"] else "different"
            print(f"| Stripped executables | {match} |", file=report)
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

            def spread(result, label=label):
                values = sorted(result["samples_ns"][label])
                return f"{values[0]}–{values[-1]}"

            print(
                f"| {label} range (ns) | {spread(before)} → {spread(after)} |",
                file=report,
            )
            if "ref" in before:
                diff = after["paired"][label]
                limits = diff["ci95_ns"]
                ci = f"[{limits[0]}, {limits[1]}]" if limits else "insufficient rounds"
                print(
                    f"| {label} paired median Δ ns (95% CI) | {diff['median_ns']} {ci} |",
                    file=report,
                )
                if repeat := diff.get("repeat"):
                    print(
                        f"| {label} repeat ns/op | {repeat['reference_ns']} → {repeat['candidate_ns']} "
                        f"(95% Δ {repeat['ci95_ns']} ns) |",
                        file=report,
                    )
            if label in before.get("memory", {}):
                for metric in ("allocations", "peak_bytes"):
                    print(
                        f"| {label} {metric} | {change(before['memory'][label][metric], after['memory'][label][metric])} |",
                        file=report,
                    )
        print(file=report)


def timing_margin(mode):
    return 1 if mode == "fast" else 2


def over_budget(mode, old, new):
    # Require the paired interval to clear the tolerance, not just zero.
    margin = timing_margin(mode)
    limits = paired_change([(100 + margin) * v for v in old], [100 * v for v in new])[
        "ci95_ns"
    ]
    return bool(limits and limits[0] > 0)


def confirm_regressions(mode, paths, before, after, rounds):
    suspect = [
        k
        for k, v in before["samples_ns"].items()
        if over_budget(mode, v, after["samples_ns"][k])
    ]
    if not suspect:
        return
    # Repeat with the other binary first, keeping the initial results intact.
    new, old = paired_samples(paths[::-1], rounds)
    for k in suspect:
        after["paired"][k]["repeat"] = {
            **paired_change(old[k], new[k]),
            "reference_ns": statistics.median(old[k]),
            "candidate_ns": statistics.median(new[k]),
            "confirmed": over_budget(mode, old[k], new[k]),
        }


def rss(raw):
    match = re.fullmatch(r"([0-9.]+)([KMGT]?)", raw)
    if not match:
        raise ValueError(f"Unexpected Zig RSS {raw}")
    return int(float(match[1]) * 1024 ** " KMGT".index(match[2] or " "))


def check_budget(mode, op, variants):
    """Compare the same workload on the same host. Timing and RSS are noisy."""
    reference = variants["standard"] if "standard" in variants else variants["previous"]
    candidate = variants["handler" if "handler" in variants else "descriptor"]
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
    if "standard" in variants and op in ("server", "client"):
        check("stripped bytes", reference["bytes"], candidate["bytes"], 0.95)
    if op == "populated":
        for name, stats in reference["memory"].items():
            other = candidate["memory"][name]
            for metric in ("allocations", "peak_bytes"):
                limit = 1 if "handler" in variants and metric == "allocations" else 1.2
                check(f"{name} {metric}", stats[metric], other[metric], limit)
    for name, elapsed in reference["ns_per_op"].items():
        if "handler" in variants:
            continue  # Checked against the owning reference below.
        limit = (
            1.05
            if mode == "debug"
            and name in ("Escapes", "EscapedStrings", "UnknownFields")
            else 1.2
        )
        check(
            f"{name} ns/op", elapsed, candidate["ns_per_op"][name], limit, advisory=True
        )
    if "previous" in variants:
        previous = variants["previous"]
        check(
            "previous stripped bytes",
            previous["bytes"],
            candidate["bytes"],
            1,
            advisory=True,
        )
        for name, elapsed in previous["ns_per_op"].items():
            diff = candidate.get("paired", {}).get(name, {})
            repeat = diff.get("repeat", {})
            if repeat.get("confirmed"):
                hard.append(
                    f"{mode} {op} previous {name} ns/op {elapsed} → "
                    f"{candidate['ns_per_op'][name]}, repeated "
                    f"{repeat['reference_ns']} → {repeat['candidate_ns']} "
                    f"(paired 95% intervals exceed {timing_margin(mode)}% in both runs)"
                )
                continue
            interval = diff.get("ci95_ns")
            if interval and interval[0] <= 0:
                continue
            check(
                f"previous {name} ns/op",
                elapsed,
                candidate["ns_per_op"][name],
                1 + timing_margin(mode) / 100,
                advisory=True,
            )
    a, b = reference["builds"][0], candidate["builds"][0]
    if "peak" in a and "peak" in b:
        check("build seconds", a["wall_s"], b["wall_s"], advisory=True)

        check("compiler peak bytes", rss(a["peak"]), rss(b["peak"]), advisory=True)
    return hard


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", help="Git ref with original generated serializers")
    parser.add_argument(
        "--summary", type=Path, help="Append Markdown comparison tables"
    )
    parser.add_argument("--rounds", type=int, default=31)
    parser.add_argument("--mode", choices=["debug", "fast"])
    parser.add_argument(
        "--operation",
        choices=[
            "read",
            "existing",
            "internal",
            "collections",
            "structures",
            "cache-wire",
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
        help="Check size, memory and repeated paired timing regressions. Compiler RSS is advisory.",
    )
    parser.add_argument(
        "--previous",
        help="Compatible Git revision for paired endpoint reader comparisons",
    )
    parser.add_argument(
        "--handlers",
        action="store_true",
        help="Time owning generated HTTP adapters against --previous for --operation client, server or populated",
    )
    args = parser.parse_args()
    if args.handlers and (
        not args.previous or args.operation not in ("client", "server", "populated")
    ):
        parser.error(
            "--handlers requires --previous and --operation client, server or populated"
        )
    failures = []
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    ref = run(
        "git", "rev-parse", "--verify", "--end-of-options", args.base + "^{commit}"
    ).strip()
    previous = None
    if args.previous:
        previous = run(
            "git",
            "rev-parse",
            "--verify",
            "--end-of-options",
            args.previous + "^{commit}",
        ).strip()
    cache = ROOT / ".zig-cache"
    if args.operation in ("internal", "collections", "structures", "cache-wire"):
        cache.mkdir(exist_ok=True)
        for mode in [args.mode] if args.mode else ["debug", "fast"]:
            before, after = measure_variants(
                mode, args.operation, args.rounds, cache, args.quick
            )
            if args.summary:
                summary(args.summary, mode, args.operation, before, after)
            print(
                json.dumps(
                    {
                        "host": platform.platform(),
                        "zig": run("zig", "version").strip(),
                        "mode": mode,
                        "operation": args.operation,
                        "base": "separate"
                        if args.operation in ("structures", "cache-wire")
                        else "std.json",
                        "before": before,
                        "after": after,
                    }
                ),
                flush=True,
            )
        return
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
    run(*build_command(), "--help")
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
                candidate = "handler" if args.handlers else "descriptor"
                if args.handlers:
                    references = ()
                for reader in (*references, candidate):
                    with (
                        contextlib.nullcontext()
                        if args.quick or op in ENDPOINTS
                        else tempfile.TemporaryDirectory(
                            dir=cache, prefix="json-wire-"
                        ) as local
                    ):
                        # Paired runs below provide the timed samples for both revisions.
                        rounds = (
                            1
                            if previous
                            and reader == candidate
                            and op in ("client", "server", "populated")
                            else args.rounds
                        )
                        result = measure(mode, op, False, rounds, local, reader)
                        checksums = result.pop("hashes")
                        variants[reader] = result
                if previous and op in ("client", "server", "populated"):
                    with tempfile.TemporaryDirectory(
                        dir=cache, prefix="paired-"
                    ) as tmp:
                        folder = Path(tmp)
                        exe = ROOT / "zig-out/bin/json-wire"
                        current_exe = folder / "current"
                        shutil.copy2(exe, current_exe)
                        # Different source roots can perturb Debug layout even
                        # when every benchmark input matches. Use the same paths
                        # for that control and still time both executable copies.
                        identical_sources = previous_sources(previous, folder)
                        prior = measure(
                            mode,
                            op,
                            False,
                            1,
                            None,
                            candidate,
                            None if identical_sources else folder,
                        )
                        prior["identical_sources"] = identical_sources
                        if (
                            prior["ns_per_op"].keys()
                            != variants[candidate]["ns_per_op"].keys()
                        ):
                            raise RuntimeError(
                                "reference and current inventories differ"
                            )
                        old_checksums = prior.pop("hashes")
                        prior["ref"] = previous
                        variants["previous"] = prior
                        references += ("previous",)
                        prior_exe = folder / "earlier"
                        shutil.copy2(exe, prior_exe)
                        prior["identical_executable"] = compare_executables(
                            prior_exe, current_exe, old_checksums, checksums
                        )
                        old, new = paired_samples((prior_exe, current_exe), args.rounds)
                        prior.update(timings(old))
                        variants[candidate].update(timings(new))
                        variants[candidate]["paired"] = {
                            k: paired_change(old[k], new[k]) for k in old
                        }
                        if args.budgets:
                            confirm_regressions(
                                mode,
                                (prior_exe, current_exe),
                                prior,
                                variants[candidate],
                                args.rounds,
                            )
                if args.budgets and op in ENDPOINTS:
                    failures.extend(check_budget(mode, op, variants))
                if args.summary:
                    for name in references:
                        summary(
                            args.summary,
                            mode,
                            f"{op} {name} vs {candidate}",
                            variants[name],
                            variants[candidate],
                        )
                print(
                    json.dumps(
                        {
                            "host": platform.platform(),
                            "zig": run("zig", "version").strip(),
                            "mode": mode,
                            "operation": op,
                            "reader": candidate,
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
