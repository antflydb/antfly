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

"""Compare a full rewrite and tier selection at the eight-delta boundary."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess


def receipt(text, batch, strategy):
    def one(pattern):
        rows = re.findall("^" + pattern + r" (.+)$", text, re.M)
        if len(rows) != 1:
            raise ValueError(f"expected one {pattern}")
        return dict(item.split("=", 1) for item in rows[0].split())

    if not re.search(r"^1 passed; 0 skipped; 0 failed; 0 leaked\.", text, re.M):
        raise ValueError("fixture incomplete")
    proof = one("checkpoint_order")
    if (
        proof["queries"] != "8"
        or proof["boundaries"] != "10"
        or not re.fullmatch("[0-9a-f]{64}", proof["sha256"])
    ):
        raise ValueError("missing order proof")

    def counters(pattern, *names):
        row = one(pattern)
        values = {k: int(row[k]) for k in names}
        if min(values.values()) < 0:
            raise ValueError("negative counter")
        return values

    tier = counters(
        "checkpoint_tier",
        "through",
        "kept",
        "depth",
        "retained_bytes",
        "wal",
        "written",
        "build_ns",
        "publish_ns",
    )
    if (
        tier["through"] != 4096
        or tier["depth"] not in (0, 1, 5, 6)
        or tier["kept"] != max(tier["depth"] - 1, 0)
    ):
        raise ValueError("unexpected checkpoint depth")
    if (strategy == "force" and tier["kept"] != 4) or (
        strategy in ("control", "planned", "flatten_stages") and tier["depth"]
    ):
        raise ValueError("strategy did not run")
    life = counters(
        "checkpoint_suffix arm=delta",
        "inserted",
        "apply_ns",
        "build_ns",
        "publish_ns",
        "written",
        "wal",
        "close_ns",
        "reopen_ns",
        "probe_p95_ns",
        "recall_hits",
        "recall_total",
    )
    if (
        life["inserted"] != batch * 9
        or life["recall_total"] != 800
        or life["recall_hits"] > 800
    ):
        raise ValueError("unmatched workload")
    if not all(
        life[k] > 0
        for k in ("apply_ns", "build_ns", "publish_ns", "reopen_ns", "written")
    ):
        raise ValueError("missing lifecycle measurements")
    life["rows_per_measured_second"] = round(
        life["inserted"]
        * 1e9
        / (life["apply_ns"] + life["build_ns"] + life["publish_ns"]),
        2,
    )
    result = dict(
        strategy=strategy,
        batch=batch,
        order=proof["sha256"],
        boundary=tier,
        suffix=life,
        device=counters(
            "checkpoint_cold through=4096",
            "reads",
            "read_bytes",
            "writes",
            "write_bytes",
            "wall_ns",
        ),
        first_wave=counters(
            "checkpoint_after_publish through=4096",
            "queries",
            "ns",
            "reads",
            "read_bytes",
        ),
        warm=counters("checkpoint_suffix_warm through=4096", "queries", "p95_ns"),
    )
    if (
        result["first_wave"]["queries"] != 8
        or result["warm"]["queries"] != 32
        or not result["warm"]["p95_ns"]
        or not result["first_wave"]["ns"]
        or not result["device"]["reads"]
        or not result["device"]["read_bytes"]
        or not tier["written"]
        or tier["written"] > tier["retained_bytes"]
    ):
        raise ValueError("invalid tier observations")
    return result


def planned_flags(stages_only):
    return dict(
        ANTFLY_EXPERIMENT_DEFER_CHECKPOINT_PATCHES=1,
        ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN=1,
        ANTFLY_EXPERIMENT_FLATTEN_SCAN_PLAN=1,
        ANTFLY_EXPERIMENT_FLATTEN_DIRECTORY_PLAN=1,
        ANTFLY_EXPERIMENT_FLATTEN_OVERLAY_PLAN=int(not stages_only),
    )


def run(args):
    if args.stages_only and not args.plan_against:
        raise ValueError("--stages-only requires --plan-against")
    args.output.mkdir()
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    image = os.environ.get("ANTFLY_BENCH_ALPINE_IMAGE", "alpine:3.22")
    env = dict(
        ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0,
        FIXTURE_SHA256=digest,
        ANTFLY_BENCH_DENSE_IO_DEVICE=args.number,
        ANTFLY_BENCH_RESTART_PATH="fixture",
        ANTFLY_BENCH_FLATTEN_CHAIN=1,
        ANTFLY_BENCH_COLD_FLATTEN=1,
        ANTFLY_BENCH_TIER_BOUNDARY=1,
        ANTFLY_BENCH_COLD_SUFFIX=1,
        ANTFLY_BENCH_EVICT_SUFFIX=1,
        ANTFLY_BENCH_SYNTHETIC_ROWS=4096,
        ANTFLY_BENCH_SYNTHETIC_DIMS=args.dims,
        ANTFLY_CHECKPOINT_PREFIX=4096 - 9 * args.batch,
    )
    experiment = "force" if args.force else "auto"
    results = []
    sequence = ("control", experiment, experiment, "control")
    baseline = None
    if args.plan_against:
        reference = json.loads(args.plan_against.read_text())
        if (
            args.force
            or reference["binary_sha256"] != digest
            or reference["dims"] != args.dims
            or reference["read_iops"] != 300
        ):
            raise ValueError("incompatible planned-read baseline")
        controls = [r for r in reference["runs"] if r["strategy"] == "control"]
        if len(controls) != 2 or any(
            r["batch"] != args.batch or r["boundary"]["depth"] for r in controls
        ):
            raise ValueError("expected two full checkpoints")
        baseline = controls[0]
        if any(r["order"] != baseline["order"] for r in reference["runs"]):
            raise ValueError("inconsistent reference order")
        sequence = ("flatten_stages" if args.stages_only else "planned",) * 2
        env.update(planned_flags(args.stages_only))
    for i, strategy in enumerate(sequence):
        env["ANTFLY_BENCH_FORCE_TIER"] = int(strategy == "force")
        env["ANTFLY_EXPERIMENT_TIERED_POSTING_DELTAS"] = int(strategy == "auto")
        log = args.output / f"{i}-{strategy}.log"
        command = [
            "docker",
            "run",
            "--rm",
            "-i",
            "--network=none",
            "--cpus=4",
            "--memory=8g",
            "--memory-swap=8g",
            "--device-read-iops",
            args.device + ":300",
            "-v",
            "/work",
            "-w",
            "/work",
        ]
        for name, value in env.items():
            command.extend(["-e", f"{name}={value}"])
        command.extend(
            [
                image,
                "sh",
                "-ec",
                """
            cat >/fixture
            chmod 500 /fixture
            echo "$FIXTURE_SHA256  /fixture" | sha256sum -c -
            grep -E "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300( |$)" /sys/fs/cgroup/io.max
            exec /fixture --suite-filter "segmented HBC compares checkpoint layouts"
        """,
            ]
        )
        with args.binary.open("rb") as src, log.open("xb") as dest:
            subprocess.run(
                command, stdin=src, stdout=dest, stderr=subprocess.STDOUT, check=True
            )
        record = receipt(log.read_text(), args.batch, strategy)
        if baseline and (
            record["order"] != baseline["order"]
            or record["boundary"]["depth"]
            or record["boundary"]["written"] != baseline["boundary"]["written"]
            or record["suffix"]["recall_hits"] != baseline["suffix"]["recall_hits"]
        ):
            raise ValueError("planned full rewrite changed the control")
        if results and (
            any(record[k] != results[0][k] for k in ("order", "batch"))
            or record["suffix"]["recall_hits"] != results[0]["suffix"]["recall_hits"]
        ):
            raise ValueError("ordered results or recall changed")
        results.append(record)
        print(strategy, record["boundary"], flush=True)
    (args.output / "summary.json").write_text(
        json.dumps(
            dict(binary_sha256=digest, dims=args.dims, read_iops=300, runs=results),
            indent=2,
        )
        + "\n"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("device")
    parser.add_argument("number")
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--stages-only",
        action="store_true",
        help="Match the VectorDBBench flatten_stages policy without overlay read-ahead",
    )
    parser.add_argument(
        "--plan-against",
        type=Path,
        help="Run just the planned full rewrite against a previous summary.json",
    )
    parser.add_argument("--batch", type=int, choices=(4, 8, 16, 32, 64), default=4)
    parser.add_argument("--dims", type=int, choices=(128, 384, 768, 1536), default=384)
    parser.add_argument(
        "--force",
        action="store_true",
        help="Override tier eligibility in the synthetic fixture",
    )
    opts = parser.parse_args()
    if not re.fullmatch("[0-9]+:[0-9]+", opts.number):
        parser.error("expected device major:minor")
    run(opts)
