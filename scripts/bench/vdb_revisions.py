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

from vdb_compare import (
    absolute_latency_limits,
    check,
    consolidated_wave,
    diagnose,
    inserted,
    paired_warm_p95,
    read,
    recovery_evidence,
    replacement_drift,
    serving_progress_review,
    verified_cap,
    warm_samples,
    warm_passes,
)
from vdb_control import (
    RECEIPTS,
    checked,
    key,
    load,
    matched_ingestion,
    prefix_metrics,
    seal,
)
from vdb_scale import valid_read_iops, MATCHED_LIMITS, arm_args
from vdb_scale_inputs import digest


def capture(
    trial,
    archive,
    revision,
    binary,
    driver,
    *,
    startup_failure=False,
    replay_probe=False,
):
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
    check(r["flags"] == arm_args(r["arm"]), "unexpected flags")
    files = {name: trial / name for name in RECEIPTS if (trial / name).exists()}
    check("server.log" in files, "missing final log")
    check(not (startup_failure and replay_probe), "ambiguous diagnostic")
    if replay_probe:
        check(
            r.get("replay_probe")
            and inserted(r) > 0
            and r.get("acknowledged", 0) > 0
            and r.get("checkpoints") is not None
            and "progress.jsonl" in files,
            "unfinished replay diagnostic",
        )
        cap = r.get("read_cap", {}).get("initial", {})
        check(
            valid_read_iops(cap.get("riops"))
            and cap.get("device")
            and cap.get("path")
            and MATCHED_LIMITS.items() <= cap.items(),
            "missing replay diagnostic cap",
        )
        identity.update(diagnostic="replay_probe", seed=r["seed_sha256"])
    elif startup_failure:
        # A downlevel reader can reject a newer snapshot before the driver
        # has a live server on which to install and verify the IOPS cap.
        check(
            r.get("complete") is False
            and r.get("acknowledged") == 0
            and "read_cap" not in r
            and not (trial / "progress.jsonl").exists()
            and re.fullmatch("[0-9a-f]{64}", r.get("seed_sha256") or ""),
            "expected a seeded failure before timing",
        )
        with files["server.log"].open("rb") as log:
            check(
                any(b"standalone startup failed step=" in line for line in log),
                "missing startup failure evidence",
            )
        identity.update(diagnostic="startup_failure", seed=r["seed_sha256"])
    else:
        check("read_cap" in r, "missing timing preflight")
        key(r)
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
    check("diagnostic" not in meta and "read_cap" in r, "expected a timed trial")
    if set(r["read_cap"]) != {"initial"}:
        verified_cap(r, restart="reopened" in r["read_cap"])
    return r


def compare_probes(sync_path, async_path, revision, *, report_drift=False):
    """Isolate witness scheduling without relaxing the release comparison."""
    sync, background = (receipt(path, revision) for path in (sync_path, async_path))
    a, b = key(sync), key(background)
    check(
        a.pop("async_witness") is False and b.pop("async_witness") is True,
        "expected synchronous then asynchronous witnesses",
    )
    check(a == b and sync["arm"] == background["arm"], "different probe controls")
    check(
        sync.get("ordered_sha256")
        and sync["ordered_sha256"] == background.get("ordered_sha256"),
        "changed serving rankings",
    )
    report = {"diagnostic_only": True, "revision": revision, "arm": sync["arm"]}
    check(
        sync["acknowledged"] == background["acknowledged"] == inserted(sync),
        "partial probe comparison",
    )
    runs = []
    for mode, path in (("sync", sync_path), ("async", async_path)):
        r, m = read(path, a["cap"]["device"])
        timing = m["source_progress"]["driver_timing"]
        lane = "independent_operations_s" if mode == "async" else "by_operation_s"
        other = "by_operation_s" if mode == "async" else "independent_operations_s"
        check(
            (timing.get(lane) or {}).get("vector_probe", 0) > 0
            and "vector_probe" not in (timing.get(other) or {})
            and "vector_probe_writes" in timing,
            "missing or mixed probe timing",
        )
        overlap = timing["vector_probe_writes"]
        check(
            not overlap["writes_overlapping"] or mode == "async",
            "synchronous probe overlapped a write",
        )
        check(r.get("_ranking_proof"), "missing ranking proof")
        runs.append(r)
        report[mode] = {
            "ingestion_s": r["ingestion_s"],
            "catchup_s": r["catchup_s"],
            "rows_s": m["rows_per_s"],
            "searchable_rows_s": m["rows_per_s_through_catchup"],
            "driver_timing": timing,
            "probe_fraction_of_ingestion": timing[lane]["vector_probe"]
            / r["ingestion_s"],
            "elapsed_to_searchable_s": r["ingestion_s"] + r["catchup_s"],
            "checkpoint_bytes_per_row": m["checkpoint_bytes_per_row"],
            "skips": r["skips"],
            "errors": r["errors"],
            "arrivals": r["arrivals"],
            "complete": r["complete"],
        }
    drift = replacement_drift(*runs)
    report["replacement_drift"] = drift
    report["ranking_match"] = not (
        drift["stable_in_both_but_different"] or drift["changed_on_either_restart"]
    )
    check(report_drift or report["ranking_match"], "changed replacement rankings")
    # A faster writer may only move work into the drain. Keep the two
    # components signed so the end-to-end change is directly auditable.
    before, after = report["sync"], report["async"]
    report["seconds_saved"] = {
        k: before[k] - after[k]
        for k in ("ingestion_s", "catchup_s", "elapsed_to_searchable_s")
    }
    # An asynchronous client can still serialize at server admission.
    # Distinguish dispatch overlap from progress without inferring causation.
    overlap = after["driver_timing"]["vector_probe_writes"]
    report["observed_write_overlap"] = overlap["writes_overlapping"] > 0
    report["async_write_progress"] = (
        "no_overlap"
        if not report["observed_write_overlap"]
        else "completed_inside"
        if overlap["writes_fully_inside"]
        else "prior_write_completed"
        if overlap["writes_completed_by_probe_end"]
        else "overlap_without_completion"
    )
    report["async_over_sync"] = {
        metric: report["async"][metric] / report["sync"][metric]
        for metric in ("rows_s", "searchable_rows_s")
    }
    return report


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
    output = m["checkpoint_work"].get("segment_output", {})
    return {
        "segment_output": output,
        "wal_rejections": m["checkpoint_work"].get("wal_rejections"),
        "derived_worker_failures": m["checkpoint_work"].get("derived_worker_failures"),
        "completed_segment_bytes_per_row": m.get("completed_segment_bytes_per_row"),
        "observed_search_write_bytes_per_row": m.get(
            "observed_search_write_bytes_per_row"
        ),
        "passed": r["complete"],
        "progress_review": serving_progress_review(r, m),
        "dense_stalls": m.get("source_progress", {}).get("dense_stalls"),
        "acknowledged": r["acknowledged"],
        "ingestion_rows_s": m["rows_per_s"],
        "searchable_rows_s": m["rows_per_s_through_catchup"],
        "catchup_s": r["catchup_s"],
        "writes_ms": r["writes_ms"],
        "search_ms": r["search_ms"],
        "warm_p95_ms": r["warm_after"]["1"]["ms"]["p95"],
        "warm_8_p95_ms": r["warm_after"]["8"]["ms"]["p95"],
        "latency_failures": [
            issue for issue, exceeded in absolute_latency_limits(m).items() if exceeded
        ],
        # A stalled baseline cannot supply a paired wave. Record each
        # candidate phase independently for the absolute latency gates.
        "warm_passes": {
            phase: warm_passes(warm_samples(m[phase + "_warm"], 4))
            for phase in ("replacement", "reopened")
            if "ordered_ms" in m[phase + "_warm"]
        },
        "warm_consolidated": {
            phase: consolidated_wave(m[phase + "_warm"])
            for phase in ("replacement", "reopened")
        },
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
        "search_io": m.get("search_io"),
        "worker_windows": m["worker_windows"],
        "validation_windows": m.get("validation_windows"),
        "slowest_acknowledged_write": m.get("slowest_acknowledged_write"),
        "publication_windows": m["publication_windows"],
        "publication_costs": m["checkpoint_work"].get("publication_costs"),
        "serving_phases": m["serving_phases"],
        "recovered_ready_s": r["recovered_ready_s"],
        "shutdown": r["shutdown"],
        "recovery_audit": recovery_evidence(r),
        "watchdogs": len(m["checkpoint_work"]["watchdog_exits"]),
    }


def warm_evidence(base, candidate):
    """Separate repeated measurements from proof of consolidation."""
    out = {}
    for name, before, after, repeats in (
        (
            "serving_1",
            base.get("warm_after", {}).get("1"),
            candidate.get("warm_after", {}).get("1"),
            8,
        ),
        (
            "serving_8",
            base.get("warm_after", {}).get("8"),
            candidate.get("warm_after", {}).get("8"),
            8,
        ),
        (
            "replacement",
            base.get("replacement_warm"),
            candidate.get("replacement_warm"),
            4,
        ),
        ("reopened", base.get("reopened_warm"), candidate.get("reopened_warm"), 4),
    ):
        if (
            not before
            or not after
            or ("ordered_ms" not in before and "ordered_ms" not in after)
        ):
            out[name] = {"decision": "unmeasured"}
            continue
        record = paired_warm_p95(before, after, repeats)
        if repeats == 4:
            for label, wave in (("base", before), ("candidate", after)):
                record[label + "_consolidated"] = consolidated_wave(wave)
                record[label + "_verified_scans"] = consolidated_wave(
                    wave, require_scan_proof=True
                )
        out[name] = record
    return out


def compare(base_path, base_sha, pr_path, pr_sha):
    base = receipt(base_path, base_sha)
    pr = receipt(pr_path, pr_sha)
    check_pair(base, pr)
    result = {"base_revision": base_sha, "pr_revision": pr_sha, "arm": pr["arm"]}
    if min(base["acknowledged"], pr["acknowledged"]) < inserted(base):
        return {
            **result,
            "candidate_drain_outcome": pr.get("drain_outcome"),
            **prefix_metrics(base_path, base, pr_path, pr, ("base", "pr")),
        }
    if base.get("timed_write_intervals") and pr.get("timed_write_intervals"):
        result["matched_ingestion"] = matched_ingestion(
            base_path, base, pr_path, pr, ("base", "pr")
        )
    device = key(base)["cap"]["device"]
    # A fully acknowledged run may never reach a searchable frontier.
    # Preserve the observed lower bound without admitting an incomplete
    # comparison or demanding post-restart rankings that cannot exist.
    if any(r.get("drain_outcome") in ("deadline", "interrupted") for r in (base, pr)):
        report = dict(result, diagnostic_only=True, incomplete_drain=True)
        for name, path, r in (("base", base_path, base), ("pr", pr_path, pr)):
            outcome = r.get("drain_outcome")
            if outcome in ("deadline", "interrupted"):
                check(
                    r.get("complete") is False and r.get("catchup_s") is None,
                    "contradictory drain receipt",
                )
                observation = diagnose(path, device)
                report[name] = {
                    k: observation[k]
                    for k in (
                        "acknowledged",
                        "ingestion_s",
                        "rows_per_s",
                        "observed_drain_s",
                        "drain_outcome",
                        "drain_budget_s",
                        "last_dense_rows",
                        "last_backlog_rows",
                        "serving_phases",
                        "io_through_last_sample",
                    )
                }
                report[name]["dense_stalls"] = observation.get(
                    "source_progress", {}
                ).get("dense_stalls")
                for field in ("wal_rejections", "derived_worker_failures"):
                    report[name][field] = observation["checkpoint_work"].get(field)
            else:
                completed, metrics = read(path, device)
                report[name] = performance(completed, metrics)
        return report
    runs = [read(p, device) for p in (base_path, pr_path)]
    check(
        all(r.get("_ranking_proof") and "effort_sweep" in m for r, m in runs),
        "missing ordered rankings",
    )
    same = runs[0][0]["_ranking_proof"] == runs[1][0]["_ranking_proof"]
    a, b = [performance(r, m) for r, m in runs]
    paired = warm_evidence(runs[0][1], runs[1][1])
    audited = a.get("recovery_audit")
    if audited:
        check(
            b.get("recovery_audit")
            and audited["ids_sha256"] == b["recovery_audit"]["ids_sha256"],
            "changed recovered IDs",
        )
    decisions = {entry["decision"] for entry in paired.values()}
    budget = (
        "regression"
        if "regression" in decisions
        else "pass"
        if decisions == {"pass"}
        else "inconclusive"
    )
    consolidated = all(
        paired[name].get(label + "_consolidated")
        for name in ("replacement", "reopened")
        for label in ("base", "candidate")
    )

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
        "diagnostic_only": bool(pr.get("profile_scans")),
        "base": a,
        "pr": b,
        "ordered_equal": same,
        "replacement_drift_vs_base": replacement_drift(runs[0][0], runs[1][0]),
        "pr_over_base": ratios,
        "both_valid": all(
            x["passed"] and not x["watchdogs"] and not x["errors"] and not x["skips"]
            for x in (a, b)
        ),
        "warm_p95_pairs": paired,
        "warm_latency_evidence": budget,
        "consolidation_proven_on_both": consolidated,
        "candidate_scans_verified": all(
            paired[name].get("candidate_verified_scans", False)
            for name in ("replacement", "reopened")
        ),
        "steady_state_within_budget": budget == "pass" and consolidated,
        "faster_searchable_convergence": b["searchable_rows_s"]
        > a["searchable_rows_s"],
        "lower_checkpoint_bytes_per_row": 0
        < b.get("checkpoint_bytes_per_row", 0)
        < a.get("checkpoint_bytes_per_row", 0),
        "ingestion_within_budget": ratios["ingestion_rows_s"] > 0.95,
    }


def compare_bases(
    main, main_sha, release, release_sha, pr, pr_sha, *, require_vector_audit=False
):
    """Evaluate the same sealed candidate against both shipping baselines."""
    check(main_sha != release_sha, "duplicate base revision")
    reports = {
        name: compare(path, sha, pr, pr_sha)
        for name, path, sha in (
            ("main", main, main_sha),
            ("v0.3.x", release, release_sha),
        )
    }
    failed, missing = [], []
    for name, report in reports.items():
        if report["diagnostic_only"]:
            if report.get("incomplete_drain"):
                for side in ("base", "pr"):
                    outcome = report[side].get("drain_outcome")
                    if outcome in ("deadline", "interrupted"):
                        target = (
                            failed
                            if side == "pr" and outcome == "deadline"
                            else missing
                        )
                        target.append(f"{name}:{side}_drain_{outcome}")
                if report["pr"].get("drain_outcome") in ("deadline", "interrupted"):
                    continue
                # The baseline stalled. Absolute gates still apply to the
                # completed candidate, even without a paired measurement.
            else:
                if report.get("candidate_drain_outcome") == "deadline":
                    failed.append(f"{name}:pr_drain_deadline")
                missing.append(
                    f"{name}:profiled"
                    if "pr_over_base" in report
                    else f"{name}:incomplete"
                )
                continue
        candidate = report["pr"]
        for issue in candidate["progress_review"]:
            bucket = (
                missing
                if issue
                in (
                    "unknown_source_gap",
                    "no_concurrent_progress_sample",
                    "missing_final_coverage",
                    "missing_text_coverage",
                )
                else failed
            )
            bucket.append(f"{name}:{issue}")
        for issue in candidate["latency_failures"]:
            failed.append(f"{name}:{issue}")
        if (
            not candidate["passed"]
            or candidate["watchdogs"]
            or candidate["errors"]
            or candidate["skips"]
        ):
            failed.append(f"{name}:serving_or_recovery")
        audit = candidate["recovery_audit"]
        if not audit:
            missing.append(f"{name}:document_audit")
        elif require_vector_audit and audit.get("vectors") != audit["documents"]:
            missing.append(f"{name}:vector_audit")
        for phase in ("replacement", "reopened"):
            if (
                candidate["warm_consolidated"][phase]
                and candidate[phase + "_p95_ms"] >= 50
            ):
                failed.append(f"{name}:{phase}_warm_latency")
        if report.get("incomplete_drain"):
            continue
        for issue in report["base"]["progress_review"]:
            missing.append(f"{name}:baseline_{issue}")
        if not report["both_valid"]:
            missing.append(f"{name}:invalid_pair")
        for metric in (
            "ordered_equal",
            "faster_searchable_convergence",
            "ingestion_within_budget",
        ):
            if not report[metric]:
                failed.append(f"{name}:{metric}")
        if not report["lower_checkpoint_bytes_per_row"]:
            bucket = (
                failed
                if all(
                    report[side]["checkpoint_bytes_per_row"] > 0
                    for side in ("base", "pr")
                )
                else missing
            )
            bucket.append(f"{name}:checkpoint_amplification")
        # Legacy baselines can prove a lower bound from published workers.
        # Never compare a candidate's smaller handoff total alone when it
        # staged additional files during cancellation, restart or shutdown.
        staged = candidate.get("completed_segment_bytes_per_row")
        baseline = report["base"]
        reference = (
            baseline.get("completed_segment_bytes_per_row")
            or baseline["checkpoint_bytes_per_row"]
        )
        if staged is None:
            if require_vector_audit:
                missing.append(f"{name}:segment_output")
        elif reference > 0 and not 0 < staged < reference:
            bucket = (
                failed
                if baseline.get("completed_segment_bytes_per_row") is not None
                else missing
            )
            bucket.append(f"{name}:completed_segment_amplification")
        # Require generation evidence from the release candidate. Sealed
        # legacy controls can only support a layout-level comparison.
        if require_vector_audit and not report.get("candidate_scans_verified"):
            missing.append(f"{name}:scan_coverage")
        if not report["consolidation_proven_on_both"]:
            missing.append(f"{name}:consolidation")
        if (
            report["consolidation_proven_on_both"]
            and report["warm_latency_evidence"] != "pass"
        ):
            bucket = (
                failed if report["warm_latency_evidence"] == "regression" else missing
            )
            bucket.append(f"{name}:warm_latency")
    return {
        "required_recovery_audit": "vectors" if require_vector_audit else "documents",
        "comparisons": reports,
        "failed": failed,
        "inconclusive": missing,
        "decision": "fail" if failed else "inconclusive" if missing else "pass",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    freeze = commands.add_parser("capture")
    diagnostic = freeze.add_mutually_exclusive_group()
    diagnostic.add_argument(
        "--replay-probe",
        action="store_true",
        help="Seal short diagnostic evidence without making it a control",
    )
    diagnostic.add_argument(
        "--startup-failure",
        action="store_true",
        help="Seal a seeded startup diagnostic excluded from timing comparisons",
    )
    for name in ("trial", "archive", "revision", "binary", "driver"):
        freeze.add_argument(name, type=str if name == "revision" else Path)
    pair = commands.add_parser("compare")
    for name in ("base", "pr"):
        pair.add_argument(name, type=Path)
        pair.add_argument(name + "_sha")
    both = commands.add_parser("compare-bases")
    for name in ("main", "release", "pr"):
        both.add_argument(name, type=Path)
        both.add_argument(name + "_sha")
    both.add_argument(
        "--require-vector-audit",
        action="store_true",
        help="Require a byte-verified embedding for every recovered document",
    )
    probes = commands.add_parser("compare-probes")
    probes.add_argument("sync_path", type=Path)
    probes.add_argument("async_path", type=Path)
    probes.add_argument("revision")
    probes.add_argument(
        "--report-drift",
        action="store_true",
        help="Emit diagnostic timings on replacement ranking drift and exit 3",
    )
    args = parser.parse_args()
    if args.action == "compare-probes":
        report = compare_probes(
            args.sync_path,
            args.async_path,
            args.revision,
            report_drift=args.report_drift,
        )
        print(json.dumps(report, allow_nan=False))
        raise SystemExit(0 if report["ranking_match"] else 3)
    if args.action == "compare-bases":
        report = compare_bases(
            args.main,
            args.main_sha,
            args.release,
            args.release_sha,
            args.pr,
            args.pr_sha,
            require_vector_audit=args.require_vector_audit,
        )
        print(json.dumps(report, allow_nan=False))
        raise SystemExit({"pass": 0, "fail": 1, "inconclusive": 2}[report["decision"]])
    if args.action == "capture":
        capture(
            args.trial,
            args.archive,
            args.revision,
            args.binary,
            args.driver,
            startup_failure=args.startup_failure,
            replay_probe=args.replay_probe,
        )
        raise SystemExit(0)
    print(
        json.dumps(
            compare(args.base, args.base_sha, args.pr, args.pr_sha), allow_nan=False
        )
    )
