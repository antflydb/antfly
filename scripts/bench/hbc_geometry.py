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

"""Create a public deterministic cosine fixture and compare independent HBC builds."""

import argparse
import json
import os
import subprocess
import tempfile
from pathlib import Path


def prepare(root, rows, dims, count, seed):
    import numpy as np

    rng = np.random.default_rng(seed)
    centers = rng.normal(size=(64, dims))

    def points(n):
        x = centers[rng.integers(0, len(centers), n)] + 2 * rng.normal(size=(n, dims))
        return (x / np.linalg.norm(x, axis=1, keepdims=True)).astype("<f4")

    train, queries = points(rows), points(count)
    train.tofile(root / "train.f32")
    queries.tofile(root / "queries.f32")

    # Rank the persisted float32 values. Stable sorting breaks ties by row ID.
    def unit(x):
        return x / np.linalg.norm(x, axis=1, keepdims=True)

    data = unit(train.astype(np.float64))
    with (root / "truth.u64").open("xb") as out:
        for start in range(0, count, 32):
            scores = unit(queries[start : start + 32].astype(np.float64)) @ data.T
            ids = np.argsort(-scores, axis=1, kind="stable")[:, :100] + 1
            ids.astype("<u8").tofile(out)
    (root / "fixture.json").write_text(
        json.dumps({"rows": rows, "dims": dims, "queries": count, "seed": seed})
    )


def parse(raw):
    metrics = {}
    for line in raw.splitlines():
        name, _, rest = line.partition(" ")
        if name in ("geometry", "stages"):
            stage, payload = rest.split(" ", 1)
            metrics[name + "." + stage.split("=")[1]] = json.loads(payload)
            continue
        if name not in (
            "trial",
            "work",
            "external_reads",
            "merged_external_reads",
            "ranking",
            "warm",
            "traffic",
            "tiered",
            "query_io",
            "cgroup",
            "consolidation",
            "all_searchable",
            "cache",
            "resume",
        ):
            continue
        fields = dict(part.split("=", 1) for part in rest.split() if "=" in part)
        if "stage" in fields:
            name += "." + fields.pop("stage")
        if name in metrics:
            raise ValueError(f"duplicate receipt {name}")
        metrics[name] = {
            key: int(v) if v.isdecimal() else v for key, v in fields.items()
        }
    return metrics


def checked(metrics, root, merged=False):
    stage = "merged" if merged else "build"
    row = metrics["consolidation.merged"] if merged else metrics["trial"]
    stats = metrics["geometry." + stage]
    if (
        row["count"] != root["rows"]
        or row["total"] != 100 * root["queries"]
        or row["ordered"] != "true"
        or stats["memberships"] != row["count"]
    ):
        raise RuntimeError("missing rows, incorrect denominator or failed reopen")
    return metrics["ranking." + stage]["digest"]


def compare(root, binary, repeats, device, cold_exact, sweep=False):
    cfg = json.loads((root / "fixture.json").read_text())
    if cfg["rows"] < 16384 or cfg["rows"] % 4:
        raise ValueError("use a multiple of four with at least 16384 rows")
    n = cfg["rows"]

    # A new output directory for every arm. Never reuse a generation from
    # another configuration. The recovery probe alone reopens the same run.
    def run(name, mode, unit, arrival, record, mem, interrupt=False, width=64):
        with tempfile.TemporaryDirectory(dir=root) as temp:
            output = Path(temp) / "index"
            command = [
                str(binary.resolve()),
                str(root / "train.f32"),
                str(root / "queries.f32"),
                str(root / "truth.u64"),
                str(cfg["dims"]),
                mode,
                str(unit),
                str(output),
                str(width),
            ]
            env = {k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_")}
            env.update(
                ANTFLY_BENCH_GEOMETRY="1",
                ANTFLY_BENCH_ARRIVAL_ROWS=str(arrival),
                ANTFLY_BENCH_RECORD_ROWS=str(record),
                ANTFLY_BENCH_MEMORY_MIB=str(mem),
            )
            if name == "stable-fine":
                env["ANTFLY_BENCH_REOPEN_CACHES"] = "1"
            if cold_exact:
                env["ANTFLY_BENCH_COLD_EXACT"] = "1"
            if device:
                env["ANTFLY_BENCH_GEOMETRY_DEVICE"] = device

            def invoke(extra, expected=0):
                proc = subprocess.run(
                    command,
                    env=env | extra,
                    check=False,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                if proc.returncode != expected:
                    raise RuntimeError(
                        f"unexpected exit {proc.returncode} for {name} \n{proc.stdout[-1024:]}"
                    )
                return parse(proc.stdout)

            if interrupt:
                invoke({"ANTFLY_BENCH_INTERRUPT_AFTER": "1"}, 86)
            result = invoke({"ANTFLY_BENCH_RESUME": "1"} if interrupt else {})
            if interrupt and result["resume"]["through"] != n:
                raise RuntimeError("lost committed prefix")
            if name == "stable-fine":
                for size in (0, 32, 512):
                    cache = result[f"cache.nodes_{size}"]
                    if (
                        cache["capacity"] != size
                        or cache["queries"] != cfg["queries"]
                        or cache["ordered"] != "true"
                    ):
                        raise RuntimeError("reopen cache comparison failed")
            trial = result["trial"]
            if name == "four-runs" and (
                trial["parts"] != 4
                or result["work.pinned_with_background"]["trees"] != 4 * cfg["queries"]
            ):
                raise RuntimeError("expected four searchable runs before consolidation")
            if trial["mode"] != mode or trial["peak_admitted"] > mem * 1024 * 1024:
                raise RuntimeError("wrong arm or exceeded HBC allocation budget")
            result.update(
                width=width,
                cold_exact=cold_exact,
                arm=name,
                arrival_rows=arrival,
                record_rows=record,
                budget_mib=mem,
            )
            print(json.dumps(result, sort_keys=True), flush=True)
            return result

    if sweep:
        jobs = [("large", "attached", 4096, 64)] + [
            (f"offline-{width}", "lloyd", n, width)
            for width in (24, 32, 40, 48, 56, 64)
        ]
        reference = {}
        for repeat in range(repeats):
            for name, mode, unit, width in reversed(jobs) if repeat % 2 else jobs:
                current = checked(
                    run(name, mode, unit, unit, unit, 512, width=width), cfg
                )
                if reference.setdefault(name, current) != current:
                    raise RuntimeError(f"non-repeatable ranking in {name}")
        return

    reference = None
    for repeat in range(repeats):
        jobs = [
            ("small", "attached", 1024, 1024, 1024, 512),
            ("large", "attached", 4096, 4096, 4096, 512),
            ("offline", "lloyd", n, n, 1024, 512),
            ("stable-fine", "stable", 4096, 773, 4096, 512),
            ("stable-coarse", "stable", 4096, 8192, 4096, 512),
            ("stable-lower-budget", "stable", 4096, 773, 4096, 128),
            ("recluster-small", "geometric", n, 773, 1024, 512),
            ("recluster-large", "geometric", n, 8192, 4096, 512),
            ("four-runs", "geometric", n // 4, 773, 1024, 512),
        ]
        # Reverse order between replicates to reduce systematic warmup bias.
        results = {
            job[0]: run(*job) for job in (reversed(jobs) if repeat % 2 else jobs)
        }
        current = {
            key: checked(results[key], cfg) for key in ("small", "large", "offline")
        }
        if current["small"] == current["large"]:
            raise RuntimeError("negative control insensitive to construction size")
        if reference is not None and current != reference:
            raise RuntimeError("non-repeatable control")
        reference = current
        for name in ("stable-fine", "stable-coarse", "stable-lower-budget"):
            if (
                checked(results[name], cfg) != current["large"]
                or results[name]["geometry.build"] != results["large"]["geometry.build"]
            ):
                raise RuntimeError(f"record geometry changed in {name}")
        for name in ("recluster-small", "recluster-large", "four-runs"):
            data = results[name]
            if (
                name != "four-runs"
                and data["ranking.build"]["digest"] != current[name.split("-")[1]]
            ):
                raise RuntimeError("pinned source changed")
            if (
                checked(data, cfg, True) != current["offline"]
                or data["geometry.merged"] != results["offline"]["geometry.build"]
            ):
                raise RuntimeError("merged rankings or geometry differ from fresh")
            if data["tiered"]["merges"] < 1 or data["tiered"]["merged_rows"] < n:
                raise RuntimeError("missing consolidation")
    resumed = run("resume", "geometric", n, 773, 1024, 512, True)
    if (
        checked(resumed, cfg, True) != reference["offline"]
        or resumed["ranking.build"]["digest"] != reference["small"]
    ):
        raise RuntimeError("interrupted publication lost the prior generation")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--rows", type=int, default=32768)
    parser.add_argument("--dims", type=int, default=128)
    parser.add_argument("--queries", type=int, default=128)
    parser.add_argument("--seed", type=int, default=7823)
    parser.add_argument(
        "--compare", type=Path, help="run the matrix on an existing generated fixture"
    )
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument(
        "--device", help="Linux cgroup v2 device major:minor for shared IO counters"
    )
    parser.add_argument(
        "--cold-exact",
        action="store_true",
        help="Linux synthetic fixture only. Evict the training vectors before each timed query wave",
    )
    parser.add_argument(
        "--width-sweep",
        action="store_true",
        help="Compare the 4096-row attached control and fresh Lloyd builds at widths 24 to 64",
    )
    args = parser.parse_args()
    if args.compare:
        if args.repeats < 1:
            parser.error("positive repeat count required")
        if args.cold_exact and not args.device:
            parser.error("--cold-exact requires a cgroup device")
        return compare(
            args.root,
            args.compare,
            args.repeats,
            args.device,
            args.cold_exact,
            args.width_sweep,
        )
    if args.width_sweep or args.device or args.cold_exact:
        parser.error("measurement options require --compare")
    if args.rows < 100 or args.dims < 2 or args.queries < 1:
        parser.error("invalid shape")
    args.root.mkdir(parents=True)
    prepare(args.root, args.rows, args.dims, args.queries, args.seed)


if __name__ == "__main__":
    main()
