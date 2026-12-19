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

"""Compare native Antfly receipts separately from capped Linux trials."""

import argparse
import json
from pathlib import Path

from vdb_compare import (
    _schedule,
    check,
    checkpoint_work,
    paired_effort,
    recovery_evidence,
    replacement_drift,
    review,
    source_progress,
    tail_window,
)
from vdb_scale import N, arm_args, effort_summary, restart_rankings
from vdb_scale_inputs import MANIFEST, digest


def process_delta(first, last):
    a, b = first["process"], last["process"]
    check(
        a["pid"] == b["pid"] > 0
        and a["start"] == b["start"] > 0
        and first["monotonic_ns"] <= last["monotonic_ns"],
        "native process changed",
    )
    delta = {
        key: b[key] - a[key]
        for key in ("user_time", "system_time", "pageins", "read_bytes", "write_bytes")
    }
    check(all(v >= 0 for v in delta.values()), "native process counters reset")
    return delta


def native_costs(r):
    host = r["native_macos"]
    runs = host["runs"]
    check(
        host.get("io_scope") == "proc_pid_rusage_v4"
        and not r.get("read_cap")
        and not r.get("container")
        and len(runs) == 2
        and len(r["shutdown"]) == 2
        and all(s["code"] == "0" for s in r["shutdown"]),
        "missing clean native lifecycle",
    )
    for run in runs:
        sample = run["before_stop"]
        check(
            0 < run["launched_ns"] <= sample["monotonic_ns"] <= run["stopped_ns"],
            "invalid native lifetime",
        )
        check(
            run["pid"] == sample["process"]["pid"]
            and sample["peak"] >= sample["memory"] > 0
            and not run.get("forced_kill")
            and run["exit_code"] == 0,
            "invalid native stop",
        )
    check(runs[0]["stopped_ns"] <= runs[1]["launched_ns"], "overlapping restart")
    base = r["baseline"]
    restart = r["restart_observations"]
    first = restart["native_through_query"]
    last = restart["native_through_search"]
    check(
        runs[0]["before_stop"]["process"]["start"] < first["process"]["start"],
        "missing fresh process",
    )
    process_delta(r["before_restart"], r["after_validation"])
    process_delta(r["after_validation"], runs[0]["before_stop"])
    process_delta(last, runs[1]["before_stop"])
    start, end = r["recovery_audit"]["native_samples"]
    process_delta(last, start)
    process_delta(end, runs[1]["before_stop"])
    return {
        "load_and_drain": process_delta(base, r["before_restart"]),
        "through_validation": process_delta(base, r["after_validation"]),
        "restart_after_first_query": process_delta(first, last),
        "audit": process_delta(start, end),
        "peak_footprint_bytes": [run["before_stop"]["peak"] for run in runs],
    }


def read_effort(root, r):
    raw = json.loads((root / "effort.json").read_text())
    check(
        set(raw) == {"0.50", "0.55", "0.60"} and r["effort_sample_order"] == "query_v1",
        "unexpected effort sweep",
    )
    summary = effort_summary({float(k): rows for k, rows in raw.items()}, 1000)
    check(summary == r["effort_sweep"], "native effort mismatch")
    r["_default_hits"] = [(h10, h100) for _, h10, h100 in raw["0.50"]]
    return paired_effort(raw)


def read_native(root):
    r = json.loads((root / "summary.json").read_text())
    rows = r["rows"]
    check(
        rows in (2000000, N)
        and not r["initial_rows"]
        and not r["seed_sha256"]
        and r["preload"] == 65536
        and r["batch"] == 128
        and r.get("async_witness")
        and not r.get("profile_scans")
        and r["input_manifest_sha256"] == digest(MANIFEST)
        and r["flags"] == arm_args(r["arm"])
        and r["acknowledged"] == rows
        and r["complete"]
        == r["verified"]
        == (
            r["arrivals"] > 0
            and not r["errors"]
            and not r["skips"]
            and not r["replacement_rankings"]["changed"]
        )
        and bool(r["oracle_sha256"]) == (rows != N)
        and r["drain_outcome"] == "ready"
        and r.get("timed_write_intervals")
        and r["recovered_witnesses"] > 0,
        "unexpected native workload",
    )
    audit = recovery_evidence(r)
    check(audit is not None, "native qualification requires a full recovery audit")
    cost = native_costs(r)
    samples, writes, checkpoints, intervals = _schedule(root, r)
    proof = json.loads((root / "restart-rankings.json").read_text())
    check(
        restart_rankings(**proof, count=1000) == r["replacement_rankings"],
        "invalid native ranking proof",
    )
    r["_ranking_proof"] = proof
    check(
        r["catchup_s"] >= 0 and 0 <= r["recall_at_100"] <= 1,
        "invalid native measurements",
    )
    m = {
        k: r[k]
        for k in (
            "arrivals",
            "errors",
            "skips",
            "search_ms",
            "serving_phases",
            "writes_ms",
            "catchup_s",
            "recall_at_100",
            "query_ms",
            "warm_after",
            "document_s",
            "recovered_ready_s",
            "shutdown",
            "progress",
            "ordered_sha256",
            "post_drain_witness",
            "replacement_rankings",
            "replacement_warm",
            "reopened_warm",
            "tail_rows",
            "tail_rows_per_s",
        )
    }
    m.update(
        native_costs=cost,
        paired_effort=read_effort(root, r),
        effort_sweep=r["effort_sweep"],
        recovery_audit=audit,
        checkpoints=checkpoints,
        checkpoint_work=checkpoint_work(root / "server.log"),
        checkpoint_bytes_per_row=checkpoints["written_bytes"] / rows,
        rows_per_s=rows / r["ingestion_s"],
        rows_per_s_through_catchup=rows / (r["ingestion_s"] + r["catchup_s"]),
        tail_window=tail_window(r, samples, writes),
        source_progress=source_progress(
            root / "progress.jsonl",
            r["preload"],
            rows,
            ingestion_s=r["ingestion_s"],
            writes=writes,
            arrivals=samples,
            write_intervals=intervals,
        ),
    )
    return r, m


def match_native(base, r):
    keys = (
        "boot_sha256",
        "os",
        "arch",
        "model",
        "cpu",
        "memory_bytes",
        "cpus",
        "volume",
        "adapter_sha256",
    )
    check(
        all(
            base["native_macos"][k] and base["native_macos"][k] == r["native_macos"][k]
            for k in keys
        ),
        "native host or adapter mismatch",
    )
    for k in (
        "rows",
        "preload",
        "batch",
        "driver_sha256",
        "input_manifest_sha256",
        "oracle_sha256",
        "audit_mode",
    ):
        check(base[k] == r[k], "native mismatch " + k)
    check(
        base["recovery_audit"]["ids_sha256"] == r["recovery_audit"]["ids_sha256"],
        "native audit mismatch",
    )


def validate_matrix(main, defaults, candidate):
    check(
        main["arm"] == "shipping"
        and main["binary_sha256"] != candidate["binary_sha256"],
        "expected distinct main and candidate binaries",
    )
    match_native(main, candidate)
    trials = [main, candidate]
    if defaults is None:
        # Linux-only checkpoint policies have no native treatment. Compare
        # the two shipping binaries directly, keeping opt-in controls mandatory.
        check(
            main["rows"] == N
            or (
                main["rows"] == 2_000_000
                and candidate["arm"] == "shipping"
                and not candidate["flags"]
            ),
            "2M opt-in treatments require PR defaults",
        )
    else:
        match_native(main, defaults)
        check(
            defaults["arm"] == "shipping"
            and defaults["binary_sha256"] == candidate["binary_sha256"]
            and candidate["flags"],
            "expected opt-in treatment on PR binary",
        )
        trials.append(defaults)
    spans = sorted(
        (
            r["native_macos"]["runs"][0]["launched_ns"],
            r["native_macos"]["runs"][1]["stopped_ns"],
        )
        for r in trials
    )
    check(
        all(x[1] <= y[0] for x, y in zip(spans, spans[1:])), "overlapping native trials"
    )


def compare_native(main, defaults, candidate):
    refs = {"main": read_native(main)}
    if defaults is not None:
        refs["defaults"] = read_native(defaults)
    c = read_native(candidate)
    validate_matrix(
        refs["main"][0], refs["defaults"][0] if defaults is not None else None, c[0]
    )
    result = {}
    for label, (r, m) in {**refs, "candidate": c}.items():
        result[label] = {"binary": r["binary_sha256"], "arm": r["arm"], "metrics": m}
    for label, ref in refs.items():
        report = review(*c, ref[1])
        del report["metrics"]
        report["percent_vs_reference"] = report.pop("percent_vs_shipping")
        report["checkpoint_output_vs_reference"] = report.pop(
            "checkpoint_output_vs_shipping"
        )
        report["drift"] = replacement_drift(ref[0], c[0])
        if c[0]["_ranking_proof"] != ref[0]["_ranking_proof"]:
            report["review"].append("replacement_order")
        if c[1]["rows_per_s_through_catchup"] <= ref[1]["rows_per_s_through_catchup"]:
            report["review"].append("no_faster_convergence")
        if c[1]["checkpoint_bytes_per_row"] >= ref[1]["checkpoint_bytes_per_row"]:
            report["review"].append("no_checkpoint_amplification_saving")
        result["candidate_vs_" + label] = report
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("main", type=Path)
    parser.add_argument(
        "defaults",
        type=Path,
        nargs="?",
        help="PR control, required for 2M opt-in treatments",
    )
    parser.add_argument("candidate", type=Path)
    print(
        json.dumps(
            compare_native(**vars(parser.parse_args())), indent=2, allow_nan=False
        )
    )
