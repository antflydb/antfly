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


def measure(mode, write, baseline, rounds, cache):
    cmd = [
        sys.executable,
        "tools/run_bounded_zig_build.py",
        "--",
        "build",
        "--build-file",
        "json_wire.build.zig",
        "--cache-dir",
        cache,
        "-Dstrip=true",
        f"-Doptimize={mode}",
        f"-Dwrite={str(write).lower()}",
        f"-Dbaseline={str(baseline).lower()}",
        "--summary",
        "all",
    ]
    builds = []
    for _ in range(2):
        # A different options source forces the unit to recompile, keeping dependencies warm.
        start = time.monotonic()
        log = run(*cmd, f"-Drevision={time.time_ns()}")
        wall = time.monotonic() - start
        match = re.search(r"compile exe json-wire .*? success (\S+) MaxRSS:(\S+)", log)
        if not match:
            raise RuntimeError(log)
        builds.append(
            {"wall_s": round(wall, 3), "compiler": match[1], "peak": match[2]}
        )
    exe = ROOT / "zig-out/bin/json-wire"
    samples = {}
    hashes = {}
    for _ in range(rounds):
        for row in run(exe).splitlines():
            name, ns, checksum = row.split()
            key = name.split(".")[-1]
            if hashes.setdefault(key, checksum) != checksum:
                raise RuntimeError(f"unstable output for {key}")
            samples.setdefault(key, []).append(int(ns))
    if len(samples) != (4 if write else 6):
        raise RuntimeError("incomplete JSON wire benchmark")
    return {
        "bytes": exe.stat().st_size,
        "builds": builds,
        "ns_per_op": {k: statistics.median(v) for k, v in samples.items()},
        "hashes": hashes,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", help="Git ref with original generated serializers")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--mode", choices=["debug", "fast"])
    parser.add_argument("--operation", choices=["read", "write"])
    args = parser.parse_args()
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
        for op in [args.operation] if args.operation else ["read", "write"]:
            pair = []
            for baseline in (True, False):
                with tempfile.TemporaryDirectory(
                    dir=cache, prefix="json-wire-"
                ) as local:
                    pair.append(
                        measure(mode, op == "write", baseline, args.rounds, local)
                    )
            before, after = pair
            if before.pop("hashes") != after.pop("hashes"):
                raise RuntimeError("wire checksum mismatch")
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


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.stdout or str(exc))
