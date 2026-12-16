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

"""Exercise default and disabled split reuse in independent synthetic DBs."""

import argparse
import os
import re
import subprocess
from pathlib import Path


def check(binary, exact, *, rows=False, reuse=False):
    # Do not inherit benchmark overrides, retained paths or restart inputs.
    env = {k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_")}
    env.update(
        ANTFLY_BENCH_REPLACEMENT_PROCESS_RESTART="1",
        ANTFLY_BENCH_REPLACEMENT_BACKLOG="1",
        ANTFLY_BENCH_REPLACEMENT_COMPACT_TREE="1",
        ANTFLY_BENCH_REPLACEMENT_SEED_ROWS="512",
        ANTFLY_BENCH_METRICS="1",
    )
    if exact:
        env["ANTFLY_HBC_SPLIT_REUSE"] = "0"
    if rows:
        env.update(
            ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS="1",
            ANTFLY_BENCH_SPLIT_REUSE="1",
            ANTFLY_EXPERIMENT_ROW_SPLIT_REUSE="1" if reuse else "0",
        )
    result = subprocess.run(
        [
            binary,
            "--require-no-skips",
            "--suite-filter",
            "passage replacement times final acknowledgement",
        ],
        check=False,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    log = result.stdout
    if result.returncode:
        raise RuntimeError(log[-4000:])
    count = len(
        re.findall(
            r"split_reuse members=\d+ decoded=[1-9]\d* exact_suffix=[1-9]\d*", log
        )
    )
    prefixes = re.findall(r"split_row_prefix members=(\d+) runs=(\d+)", log)
    if bool(prefixes) != reuse:
        raise ValueError("unexpected row prefix activation")
    if (exact and count) or (not exact and (not rows or reuse) and not count):
        raise ValueError(f"unexpected activation for exact={exact}, reused={count}")
    checks = [
        "passage_replacement_quantization role=active bits=4",
        "passage_replacement_quantization role=replacement bits=4",
        "PASSAGE_REPLACEMENT batches=32 rows=1024",
        "extra_seed_rows=512",
        "passage_replacement_verified projected_hits=100",
        "passage_process_reopen .* ordered_hbc_hits=100 default_hits=100",
    ]
    for pattern in checks:
        if len(re.findall(pattern, log)) != 1:
            raise ValueError(f"missing or ambiguous receipt for {pattern}")
    print(
        f"exact={exact} rows={rows} row_prefixes={len(prefixes)} reused={count} ordered_reopened_hits=100"
    )
    return count


def quality(binary, root, *, existing=False, effort_check=False):
    """Pair controls that can both reuse ordinary non-manifest postings."""
    import hashlib
    import json

    from passage_split_quality import (
        fixture_digest,
        guarded_routing,
        ordered_digests,
        receipts,
        synthetic,
    )

    if not existing and not effort_check:
        root.mkdir(parents=True)
    for copies, mirror in ((1, False), (7, False), (7, True)):
        if effort_check and copies != 1:
            continue
        label = f"{copies}-{int(mirror)}"
        fixture = root / f"{label}.json"
        if not existing and not effort_check:
            fixture.write_text(
                json.dumps(synthetic(copies, mirrored=mirror), separators=(",", ":"))
            )
        raw = fixture.read_bytes()
        probes = json.loads(raw)["probes"]
        paired = hashlib.sha256(raw).hexdigest()
        del raw
        for order in (17, 31, 83):
            for mode in ("0", "1"):
                path = root / f"{label}-{order}-{mode}.log"
                if effort_check:
                    baseline = path.read_text()
                    prefix = "control-" if mode == "0" else ""
                    path = root / f"{prefix}effort-{order}.log"
                if not existing:
                    env = {
                        k: v
                        for k, v in os.environ.items()
                        if not k.startswith("ANTFLY_")
                    }
                    env.update(
                        ANTFLY_BENCH_SPLIT_QUALITY=str(fixture.resolve()),
                        ANTFLY_BENCH_SPLIT_ORDER=str(order),
                        ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS="1",
                        ANTFLY_EXPERIMENT_ROW_SPLIT_REUSE=mode,
                        ANTFLY_BENCH_SPLIT_REUSE="1",
                    )
                    if effort_check:
                        env["ANTFLY_BENCH_SPLIT_EFFORT"] = "0.55"
                    if mirror:
                        env["ANTFLY_BENCH_SPLIT_MUTATIONS"] = "1"
                    with path.open("x") as output:
                        subprocess.run(
                            [
                                binary,
                                "--suite-filter",
                                "passage replacement times final acknowledgement",
                                "--require-no-skips",
                            ],
                            env=env,
                            stdout=output,
                            stderr=subprocess.STDOUT,
                            check=True,
                        )
                log = path.read_text()
                digest = fixture_digest(log)
                if paired != digest:
                    raise ValueError("changed fixture")
                activated = "split_reuse members=" in log
                _, scores = receipts(
                    log,
                    order,
                    activated,
                    probes=probes,
                    mutations=mirror,
                    effort=0.55 if effort_check else None,
                )
                ordered_digests(log, order, len(probes))
                prefixes = log.count("split_row_prefix members=")
                if bool(prefixes) != (mode == "1"):
                    raise ValueError("row reuse treatment mismatch")
                stats = guarded_routing(log)
                if effort_check and (
                    fixture_digest(baseline) != digest
                    or guarded_routing(baseline) != stats
                ):
                    raise ValueError(
                        "changed fixture or split population at increased effort"
                    )
                print(
                    json.dumps(
                        dict(
                            copies=copies,
                            effort=0.55 if effort_check else 0.5,
                            mirrored=mirror,
                            order=order,
                            row_reuse=int(mode),
                            row_prefixes=prefixes,
                            probes=len(scores),
                            hits10=sum(s[-2] for s in scores),
                            hits100=sum(s[-1] for s in scores),
                            **stats,
                        )
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--row-deltas", action="store_true")
    mode.add_argument("--quality", type=Path)
    mode.add_argument("--verify-quality", type=Path)
    parser.add_argument(
        "--effort-check",
        action="store_true",
        help="Repeat the unique fixture in an existing quality directory at 0.55",
    )
    args = parser.parse_args()
    if args.effort_check and not (args.quality or args.verify_quality):
        parser.error("--effort-check requires a quality directory")
    binary = args.binary.resolve(strict=True)
    if args.quality or args.verify_quality:
        quality(
            binary,
            args.quality or args.verify_quality,
            existing=bool(args.verify_quality),
            effort_check=args.effort_check,
        )
    elif args.row_deltas:
        baseline = check(binary, False, rows=True)
        candidate = check(binary, False, rows=True, reuse=True)
        if candidate <= baseline:
            raise ValueError("row prefixes did not increase split reuse")
    else:
        for control in (False, True):
            check(binary, control)
