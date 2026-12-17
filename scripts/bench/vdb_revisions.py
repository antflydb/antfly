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

"""Compare seeded runs across revisions without relaxing same-binary gates."""

import argparse
import json
import re
from pathlib import Path

from vdb_compare import check, inserted, read, verified_cap
from vdb_control import RECEIPTS, checked, key, load, prefix_metrics, seal
from vdb_scale import arm_args
from vdb_scale_inputs import digest


def capture(trial, archive, revision, binary, driver):
    check(re.fullmatch("[0-9a-f]{40}", revision), "expected full git revision")
    r = load(trial / "summary.json")
    identity = {
        "revision": revision,
        "binary": digest(binary),
        "driver": digest(driver),
    }
    check(
        identity["binary"] == r["binary_sha256"]
        and identity["driver"] == r["driver_sha256"],
        "wrong artifact",
    )
    key(r)
    check(r["flags"] == arm_args(r["arm"]), "unexpected flags")
    files = {name: trial / name for name in RECEIPTS if (trial / name).exists()}
    check("server.log" in files, "missing final log")
    seal(archive, files, identity)


def receipt(path, revision):
    check(re.fullmatch("[0-9a-f]{40}", revision), "expected full git revision")
    meta = checked(path)["identity"]
    r = load(path / "summary.json")
    check(
        meta["revision"] == revision
        and meta["binary"] == r["binary_sha256"]
        and meta["driver"] == r["driver_sha256"],
        "wrong artifact",
    )
    check(r["flags"] == arm_args(r["arm"]), "unexpected flags")
    if set(r["read_cap"]) != {"initial"}:
        verified_cap(r, restart="reopened" in r["read_cap"])
    return r


def check_pair(base, candidate):
    check(base["arm"] == "shipping", "expected shipping base")
    a, b = key(base), key(candidate)
    check(
        a.pop("binary_sha256") != b.pop("binary_sha256"), "use same-binary comparison"
    )
    check(a == b, "different trial settings")
    check(
        base.get("ordered_sha256")
        and base["ordered_sha256"] == candidate.get("ordered_sha256"),
        "changed serving rankings",
    )


def performance(r, m):
    return {
        "passed": r["complete"],
        "acknowledged": r["acknowledged"],
        "ingestion_rows_s": m["rows_per_s"],
        "searchable_rows_s": m["rows_per_s_through_catchup"],
        "catchup_s": r["catchup_s"],
        "writes_ms": r["writes_ms"],
        "search_ms": r["search_ms"],
        "warm_p95_ms": r["warm_after"]["1"]["ms"]["p95"],
        "replacement_p95_ms": r["replacement_warm"]["ms"]["p95"],
        "reopened_p95_ms": r["reopened_warm"]["ms"]["p95"],
        "skips": r["skips"],
        "errors": r["errors"],
        "arrivals": r["arrivals"],
        "document_s": r["document_s"],
        "recall_at_100": r["recall_at_100"],
        "checkpoint_bytes_per_row": m["checkpoint_bytes_per_row"],
        "checkpoints": m["checkpoints"],
        "peak_cgroup_bytes": m["peak_cgroup_bytes"],
        "guest_io": m["guest_io"],
        "worker_windows": m["worker_windows"],
        "publication_windows": m["publication_windows"],
        "serving_phases": m["serving_phases"],
        "recovered_ready_s": r["recovered_ready_s"],
        "shutdown": r["shutdown"],
        "watchdogs": len(m["checkpoint_work"]["watchdog_exits"]),
    }


def compare(base_path, base_sha, pr_path, pr_sha):
    base = receipt(base_path, base_sha)
    pr = receipt(pr_path, pr_sha)
    check_pair(base, pr)
    result = {"base_revision": base_sha, "pr_revision": pr_sha, "arm": pr["arm"]}
    if min(base["acknowledged"], pr["acknowledged"]) < inserted(base):
        return {
            **result,
            **prefix_metrics(base_path, base, pr_path, pr, ("base", "pr")),
        }
    device = key(base)["cap"]["device"]
    runs = [read(p, device) for p in (base_path, pr_path)]
    check(
        all(r.get("_ranking_proof") and "effort_sweep" in m for r, m in runs),
        "missing ordered rankings",
    )
    same = runs[0][0]["_ranking_proof"] == runs[1][0]["_ranking_proof"]
    a, b = [performance(r, m) for r, m in runs]
    fields = (
        "ingestion_rows_s",
        "searchable_rows_s",
        "warm_p95_ms",
        "replacement_p95_ms",
        "reopened_p95_ms",
    )
    check(all(x[k] > 0 for k in fields for x in (a, b)), "invalid rate or latency")
    ratios = {k: b[k] / a[k] for k in fields}
    return {
        **result,
        "diagnostic_only": False,
        "base": a,
        "pr": b,
        "ordered_equal": same,
        "pr_over_base": ratios,
        "both_valid": all(
            x["passed"] and not x["watchdogs"] and not x["errors"] and not x["skips"]
            for x in (a, b)
        ),
        "steady_state_within_budget": all(ratios[k] < 1.05 for k in fields[2:]),
        "ingestion_within_budget": ratios["ingestion_rows_s"] > 0.95,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    freeze = commands.add_parser("capture")
    for name in ("trial", "archive", "revision", "binary", "driver"):
        freeze.add_argument(name, type=str if name == "revision" else Path)
    pair = commands.add_parser("compare")
    for name in ("base", "pr"):
        pair.add_argument(name, type=Path)
        pair.add_argument(name + "_sha")
    args = parser.parse_args()
    if args.action == "capture":
        capture(args.trial, args.archive, args.revision, args.binary, args.driver)
        raise SystemExit(0)
    print(
        json.dumps(
            compare(args.base, args.base_sha, args.pr, args.pr_sha), allow_nan=False
        )
    )
