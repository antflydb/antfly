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


"""Run alternating, serial Raft migration controls on an idle host."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from statistics import median


def digest(binary):
    with binary.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def metrics(report):
    baseline = report["phases"]["baseline"]
    work = [v for k, v in report["phases"].items() if k != "baseline"]
    return {
        "rows_per_second": report["moves_per_second"],
        "before_p99_ms": baseline["other_p99_ms"],
        "peak_p99_ms": max(p["other_p99_ms"] for p in work),
        "foreground_qps": sum(p["reads"] for p in work)
        / sum(p["seconds"] for p in work),
        "checkpoint_bytes": report["counters"]["raft_checkpoint_bytes"],
        "raft_bytes": report["counters"]["raft_bytes"],
        "process_bytes": report["written_bytes"],
        "min_recall_at_1": min(p["min_recall_at_1"] for p in [baseline, *work]),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--pairs", type=int, default=2)
    parser.add_argument("--legacy-baseline", action="store_true")
    args = parser.parse_args()
    if args.pairs < 1:
        parser.error("expected a positive number of pairs")
    bins = {"before": args.before.resolve(), "after": args.after.resolve()}
    hashes = {k: digest(v) for k, v in bins.items()}
    if hashes["before"] == hashes["after"]:
        parser.error("expected distinct executables")
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    (out / "binaries.json").write_text(json.dumps(hashes, indent=2) + "\n")
    results = {key: [] for key in bins}
    settings = None
    for pair in range(args.pairs):
        for key in reversed(bins) if pair % 2 else bins:
            if digest(bins[key]) != hashes[key]:
                raise RuntimeError(f"{key} binary changed during comparison")
            path = out / f"{pair}-{key}.json"
            env = os.environ.copy()
            env.update(
                ANTFLY_BIN=str(bins[key]),
                ANTFLY_MIGRATION_REPORT=str(path),
                ANTFLY_MIGRATION_CONTROL="combined",
                ANTFLY_MIGRATION_LEGACY_COUNTERS="1"
                if key == "before" and args.legacy_baseline
                else "0",
            )
            for field, default in (
                ("TENANTS", "1000"),
                ("ROWS", "512"),
                ("SECONDS", "10"),
            ):
                env.setdefault("ANTFLY_MIGRATION_" + field, default)
            print("starting", path.stem, flush=True)
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pytest",
                    "-q",
                    "-s",
                    "test_tenant_failover.py::test_tenant_migration_capacity",
                ],
                cwd=Path(__file__).parent,
                env=env,
                check=True,
            )
            report = json.loads(path.read_text())
            observed = [
                report[k]
                for k in (
                    "control",
                    "tenants",
                    "rows_per_relation",
                    "minimum_seconds",
                    "transfers",
                    "moved",
                    "source_bytes",
                )
            ]
            if settings is not None and observed != settings:
                raise RuntimeError("workload changed between trials")
            settings = observed
            row = metrics(report)
            results[key].append(row)
            print(path.stem, json.dumps(row), flush=True)
    summary = {
        key: {field: median(r[field] for r in rows) for field in rows[0]}
        for key, rows in results.items()
    }
    (out / "medians.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("medians", json.dumps(summary))


if __name__ == "__main__":
    main()
