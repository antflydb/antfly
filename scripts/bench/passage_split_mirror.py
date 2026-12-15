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

"""Run exact, guarded and matching-row DB builds on identical cross-tenant vectors."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

from passage_split_quality import (
    fixture_digest,
    guarded_routing,
    matching_budget,
    ordered_digests,
    receipts,
    synthetic,
)

ARMS = ("exact", "default", "matching_rows")
ORDERS = (17, 31, 83)


def verify(logs, seed, mutations, probes, digest):
    """Keep lost hits visible even when increases elsewhere offset them."""
    results = {}
    counts = {}
    rankings = {}
    for arm in ARMS:
        if fixture_digest(logs[arm]) != digest:
            raise ValueError("wrong split sample")
        _, rows = receipts(
            logs[arm],
            seed,
            arm != "exact",
            mutations=mutations,
            probes=probes,
            diagnostic=arm if arm == "matching_rows" else None,
        )
        rankings[arm] = ordered_digests(logs[arm], seed, len(rows))
        results[arm] = rows
        counts[arm] = [sum(row[k] for row in rows) for k in (3, 4)]
    old = guarded_routing(logs["default"])
    new = matching_budget(logs["matching_rows"])
    if not old["guarded"] or not new["activated"]:
        raise ValueError("repetitive split guard was never exercised")
    # A complete oracle must have inspected every guarded matrix.
    candidate = logs["matching_rows"]
    guarded = re.findall(r"split_matching members=(\d+) guarded=true ", candidate)
    checked = re.findall(
        r"^split_routing_check members=(\d+) mismatches=0$", candidate, re.M
    )
    if (
        checked != guarded
        or len(checked) != new["activated"]
        or sum(log.count("split_routing_check ") for log in logs.values())
        != len(checked)
    ):
        raise ValueError("missing or changed exact routing matrix")
    return dict(
        verified_routing_rows=sum(map(int, checked)),
        seed=seed,
        mutations=mutations,
        hits10_and_100=counts,
        changed_from_default=sum(
            x != y
            for x, y in zip(results["default"], results["matching_rows"], strict=True)
        ),
        ordered_changes_from_default={
            arm: sum(
                x != y for x, y in zip(rankings["default"], rankings[arm], strict=True)
            )
            for arm in ("exact", "matching_rows")
        },
        default_budget=old,
        matching_budget=new,
    )


def require_matching(report):
    if (
        report["changed_from_default"]
        or report["ordered_changes_from_default"]["matching_rows"]
    ):
        raise ValueError("matching rows changed scoped search results")


def run(binary, path, seed, mutations, arm):
    env = {k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_")}
    env.update(ANTFLY_BENCH_SPLIT_QUALITY=str(path), ANTFLY_BENCH_SPLIT_ORDER=str(seed))
    if mutations:
        env["ANTFLY_BENCH_SPLIT_MUTATIONS"] = "1"
    if arm == "exact":
        env["ANTFLY_HBC_SPLIT_REUSE"] = "0"
    elif arm == "matching_rows":
        env["ANTFLY_BENCH_SPLIT_DIAGNOSTIC"] = arm
        env["ANTFLY_BENCH_VERIFY_SPLIT_ROUTING"] = "1"
    result = subprocess.run(
        [
            binary,
            "--suite-filter",
            "passage replacement times final acknowledgement",
            "--require-no-skips",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(f"{seed} {mutations=} {arm} failed\n{result.stdout[-1500:]}")
    return result.stdout


def digest_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    binary_hash = digest_file(binary)
    with tempfile.TemporaryDirectory() as scratch:
        path = Path(scratch) / "mirrored.json"
        sample = synthetic(7, mirrored=True)
        with path.open("w") as output:
            json.dump(sample, output, separators=(",", ":"), allow_nan=False)
        digest = digest_file(path)
        for mutations in (True, False):
            for seed in ORDERS:
                logs = {a: run(binary, path, seed, mutations, a) for a in ARMS}
                if digest_file(binary) != binary_hash:
                    raise ValueError("binary changed during comparison")
                report = verify(logs, seed, mutations, sample["probes"], digest)
                print(
                    json.dumps(
                        dict(binary_sha256=binary_hash, fixture_sha256=digest, **report)
                    ),
                    flush=True,
                )
                require_matching(report)
