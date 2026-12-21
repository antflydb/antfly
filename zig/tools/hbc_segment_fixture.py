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

"""Reproducible, clustered cosine fixture with an exhaustive one-based oracle."""

import argparse
from pathlib import Path

import numpy as np


def generate(out: Path, rows: int, dims: int, queries: int, seed: int) -> None:
    if rows < 100 or dims < 2 or queries < 1:
        raise ValueError("expected at least 100 rows, two dimensions and one query")
    out.mkdir(mode=0o700)
    rng = np.random.default_rng(seed)
    centers = rng.standard_normal((min(rows // 8, 256), dims), dtype=np.float32)

    def sample(n):
        labels = rng.integers(len(centers), size=n)
        # Vary input magnitudes so a build that misses cosine normalization
        # cannot accidentally pass just because all inputs were unit vectors.
        x = centers[labels] + rng.standard_normal((n, dims), dtype=np.float32)
        return x * rng.uniform(0.2, 2.0, (n, 1)).astype(np.float32)

    def unit(x):
        x = x.astype(np.float64)
        return x / np.linalg.norm(x, axis=1, keepdims=True)

    q = sample(queries)
    q.tofile(out / "queries.f32")
    directions = unit(q)
    best = np.empty((queries, 0))
    ids = np.empty((queries, 0), dtype=np.uint64)
    with (out / "train.f32").open("xb") as f:
        for start in range(0, rows, 4096):
            x = sample(min(4096, rows - start))
            x.tofile(f)
            scores = np.concatenate([best, directions @ unit(x).T], axis=1)
            more = np.arange(start + 1, start + len(x) + 1, dtype=np.uint64)
            candidates = np.concatenate(
                [ids, np.broadcast_to(more, (queries, len(x)))], axis=1
            )
            take = np.lexsort((candidates, -scores), axis=1)[:, :100]
            ids = np.take_along_axis(candidates, take, axis=1)
            best = np.take_along_axis(scores, take, axis=1)
    ids.tofile(out / "truth.u64")


def check(binary: Path, fixture: Path) -> None:
    """Exercise a short tail, exact oracle denominator and clean reopen."""
    import re
    import subprocess

    binary = binary.resolve(strict=True)
    consolidated = set()
    for mode, unit in (
        ("replay", 128),
        ("coalesced", 128),
        ("attached", 512),
        ("lloyd", 1024),
        ("global", 1024),
        ("lloyd", 4129),
    ):
        args = [
            str(binary),
            "train.f32",
            "queries.f32",
            "truth.u64",
            "128",
            mode,
            str(unit),
            f"{mode}-{unit}",
            "16" if unit == 1024 else "64",
        ]
        if unit == 1024:
            args.append("64")
        result = subprocess.run(
            args, cwd=fixture, text=True, capture_output=True, check=False
        )
        if result.returncode:
            raise RuntimeError(result.stderr)
        lines = result.stderr.splitlines()
        if unit == 1024:
            stages = [
                line.split()[1] for line in lines if line.startswith("consolidation ")
            ]
            if stages != ["stage=merged", "stage=fresh"]:
                raise RuntimeError(f"missing consolidation receipts for {mode}")
        digests = re.findall(
            r"^ranking stage=(\w+) digest=([0-9a-f]{64})$", result.stderr, re.MULTILINE
        )
        expected = ["build", "merged", "fresh"] if unit == 1024 else ["build"]
        if [stage for stage, _ in digests] != expected:
            raise RuntimeError(f"incomplete ranking receipts for {mode}")
        if unit == 1024:
            consolidated.update(value for _, value in digests[1:])
        if unit == 4129:
            consolidated.add(digests[0][1])
        records = [
            dict(re.findall(r"(\w+)=(\w+)", line))
            for line in lines
            if line.startswith("trial ")
        ]
        if len(records) != 1 or records[0]["ordered"] != "true":
            raise RuntimeError(f"{mode} did not verify reopen")
        rec = records[0]
        segments = [
            int(re.search(r"through=(\d+)", line)[1])
            for line in lines
            if line.startswith("segment ")
        ]
        ends = [1024, 2048, 3072, 4096, 4129] if unit == 1024 else [4129]
        if segments != ends or int(rec["parts"]) != len(ends):
            raise RuntimeError(f"lost sequence range in {mode}")
        if int(rec["total"]) != 3200 or not 3000 <= int(rec["hits"]) <= 3200:
            raise RuntimeError(f"invalid recall in {mode}")
        counters = dict(
            re.findall(
                r"(\w+)=(\d+)",
                next(line for line in lines if line.startswith("external_reads ")),
            )
        )
        if unit >= 1024 and int(counters["build"]) != 0:
            raise RuntimeError(f"{mode} refetched vectors while building")
        if mode == "global" and int(counters["search"]) != 6400:
            raise RuntimeError("global shortlist did not bound external search reads")
        first = re.findall(
            r"^first_segment through=(\d+) ready_ns=(\d+)$", result.stderr, re.MULTILINE
        )
        if (
            len(first) != 1
            or int(first[0][0]) != ends[0]
            or not 0 < int(first[0][1]) <= int(rec["build_reopen_ns"])
        ):
            raise RuntimeError(f"invalid initial publication for {mode}")
        print(next(line for line in lines if line.startswith("trial ")))

    if len(consolidated) != 1:
        raise RuntimeError("consolidation and single-tree reference differ")

    # An interrupted replacement never makes an absent range searchable.
    # EXIT 86 is injected immediately before the second manifest replacement.
    import os

    tier = [
        str(binary),
        "train.f32",
        "queries.f32",
        "truth.u64",
        "128",
        "tiered",
        "1024",
        "interrupted",
        "64",
    ]

    def run_tier(expected_code, **env):
        result = subprocess.run(
            tier,
            cwd=fixture,
            env={**os.environ, **env},
            text=True,
            capture_output=True,
            check=False,
        )
        if result.returncode != expected_code:
            raise RuntimeError(result.stderr)
        return result.stderr

    run_tier(86, ANTFLY_BENCH_INTERRUPT_AFTER="1")
    manifest = fixture / "interrupted" / "CURRENT"
    saved = manifest.read_bytes()
    manifest.write_bytes(saved[:-1])
    if "InvalidManifest" not in run_tier(1, ANTFLY_BENCH_RESUME="1"):
        raise RuntimeError("truncated manifest accepted")
    manifest.write_bytes(saved)
    tier[1] = "different.f32"
    changed = bytearray((fixture / "train.f32").read_bytes())
    changed[0] ^= 1
    (fixture / tier[1]).write_bytes(changed)
    if "WrongSource" not in run_tier(1, ANTFLY_BENCH_RESUME="1"):
        raise RuntimeError("different source accepted")
    tier[1] = "train.f32"
    resumed = run_tier(0, ANTFLY_BENCH_RESUME="1")
    if "resume through=1024 parts=1" not in resumed:
        raise RuntimeError("unpublished successor used")
    if "ranking stage=merged digest=" + next(iter(consolidated)) not in resumed:
        raise RuntimeError("lost mutations after restart")
    if [x.name for x in manifest.parent.glob("tree-*")] != ["tree-0-4129"]:
        raise RuntimeError("published predecessors were not retired")
    again = run_tier(0, ANTFLY_BENCH_RESUME="1")
    if (
        "resume through=4129 parts=1" not in again
        or "appends=0 max_parts=1" not in again
    ):
        raise RuntimeError("unexpected rebuild on reopen")
    print("tiered recovery, retirement and consolidated ranking verified")

    # The second transaction exceeds the 32 MiB routing matrix by one row.
    # It must use the bounded path for all its rows, including the tiny tail.
    large = fixture / "multi-window"
    generate(large, rows=8194, dims=2048, queries=4, seed=7)
    result = subprocess.run(
        [
            str(binary),
            "train.f32",
            "queries.f32",
            "truth.u64",
            "2048",
            "attached",
            "4097",
            "index",
            "64",
        ],
        cwd=large,
        text=True,
        capture_output=True,
        check=False,
    )
    if (
        result.returncode
        or "attached runs=1 rows=4097" not in result.stderr
        or "ordered=true" not in result.stderr
    ):
        raise RuntimeError(result.stderr)
    print("one oversize replay transaction verified across bounded matrices")

    # Duplicate oracle entries must fail before any index is created.
    truth = np.fromfile(fixture / "truth.u64", dtype=np.uint64)
    truth[1] = truth[0]
    truth.tofile(fixture / "invalid.u64")
    args[3], args[7] = "invalid.u64", "invalid-index"
    result = subprocess.run(
        args, cwd=fixture, text=True, capture_output=True, check=False
    )
    if (
        result.returncode == 0
        or "BadOracle" not in result.stderr
        or (fixture / "invalid-index").exists()
    ):
        raise RuntimeError("invalid oracle accepted")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--rows", type=int, default=32768)
    parser.add_argument("--dims", type=int, default=768)
    parser.add_argument("--queries", type=int, default=64)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--smoke",
        type=Path,
        metavar="BINARY",
        help="use the small fixed regression shape and exercise every mode",
    )
    args = parser.parse_args()
    if args.smoke:
        generate(args.out, 4129, 128, 32, 42)
        check(args.smoke, args.out)
    else:
        generate(args.out, args.rows, args.dims, args.queries, args.seed)
