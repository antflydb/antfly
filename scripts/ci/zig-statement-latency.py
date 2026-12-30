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

"""Offline diagnostics for a statement comparison manifest or hourly fixture JSON.

The write p99 identifies an actual receipt, including its acknowledgement.
Read windows require dispatch timestamps. Earlier fixtures still support paired
whole-run ranks, including local validation. Only the runner qualifies timing.
Output is one diagnostic JSON object per run, or one per native comparison
manifest with --compare. Times are in milliseconds.
"""

import argparse
import json
import math
import runpy
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path


runner = runpy.run_path(str(Path(__file__).with_name("zig-statement-compare.py")))
assessment = runner["release_assessment"]


def matched_commits(report):
    windows = defaultdict(list)
    for stream in ("slow_write_windows", "control_write_windows"):
        for window in report.get(stream, []):
            batch = window.get("batch")
            if type(batch) is int:
                windows[batch].append(window["overlap"].get("transaction_commit", {}))
    return {
        batch: events[0]
        for batch, events in windows.items()
        if len(events) == 1 and events[0].get("matched_write") is True
    }


def write_sample(receipt, commits):
    batch = receipt["batch"]
    ack, end = receipt["ack_ns"], receipt["confirmed_ns"]
    sample = dict(
        batch=batch,
        ack_ms=ack / 1e6,
        after_ack_ms=(end - ack) / 1e6,
        confirmed_ms=end / 1e6,
    )
    commit = commits.get(batch)
    if commit:
        # These are nested observations from one matched write. Never add
        # terminal confirmation to the containing statement admission.
        tail = commit.get("delivery_tail") or {}
        clocks = dict(
            route=commit.get("commit_route_ns"),
            begin_coordinator=commit.get("commit_begin_coordinator_ns"),
            begin_followers=commit.get("commit_begin_followers_ns"),
            prepare=commit.get("commit_prepare_ns"),
            revalidate=commit.get("commit_revalidate_ns"),
            decision=commit.get("commit_decision_ns"),
            delivery=commit.get("commit_delivery_ns"),
            delivery_ack=commit.get("commit_delivery_ack_ns"),
            delivery_projection=commit.get("commit_delivery_projection_ns"),
            delivery_rediscovery=commit.get("commit_delivery_rediscovery_ns"),
            delivery_window=commit.get("commit_delivery_window_ns"),
            delivery_tail=tail.get("wall_ns"),
            delivery_queued=tail.get("queued_ns"),
            local_apply=tail.get("local_apply_ns"),
            statement_admission=tail.get("statement_admission_ns"),
            admission_probe=tail.get("admission_probe_ns"),
            decision_collect=tail.get("decision_collect_ns"),
            admission_refresh=tail.get("admission_refresh_ns"),
            terminal_confirmation=tail.get("terminal_confirmation_ns"),
            index_wait=tail.get("index_wait_ns"),
        )
        projection = commit.get("commit_delivery_tail_is_projection")
        if type(projection) is bool:
            sample["delivery_tail_is_projection"] = projection
        sample["matched_clocks_ms"] = {
            name: ns / 1e6 for name, ns in clocks.items() if type(ns) is int and ns >= 0
        }
    return sample


def write_windows(report, width):
    groups = defaultdict(list)
    last = 0
    for row in report.get("receipts", []):
        batch, rows = row["batch"], row["rows"]
        if type(batch) is not int or batch <= last or type(rows) is not int or rows < 1:
            raise ValueError(
                "expected increasing batch numbers and positive row counts"
            )
        last = batch
        groups[(batch - 1) // width, rows].append(row)

    commits = matched_commits(report)
    initial_p99 = {}
    for (window, rows), receipts in sorted(groups.items()):
        # Keep pending decisions and missing confirmations visible in counts,
        # but never attribute them to the committed latency distribution.
        confirmed = []
        for row in receipts:
            ack, end = row.get("ack_ns"), row.get("confirmed_ns")
            if (
                row.get("status") == "committed"
                and type(ack) is int
                and type(end) is int
                and 0 < ack <= end
            ):
                confirmed.append(row)
        confirmed.sort(key=lambda r: r["confirmed_ns"])
        count = len(confirmed)
        cell = dict(
            first=window * width + 1,
            last=min((window + 1) * width, last),
            rows=rows,
            outcomes=Counter(r.get("status", "unknown") for r in receipts),
            confirmed=count,
            matched_commits=sum(r["batch"] in commits for r in confirmed),
        )
        if count:
            rank = (count * 99 + 99) // 100
            p99 = confirmed[rank - 1]
            if window == 0:
                initial_p99[rows] = p99["confirmed_ns"]
            cell.update(
                p50_ms=confirmed[(count - 1) // 2]["confirmed_ns"] / 1e6,
                p50=write_sample(confirmed[(count - 1) // 2], commits),
                p99=write_sample(p99, commits),
                p99_change_from_first_window_ms=(
                    (p99["confirmed_ns"] - initial_p99[rows]) / 1e6
                    if rows in initial_p99
                    else None
                ),
                maximum=write_sample(confirmed[-1], commits),
                at_least_250ms=[
                    write_sample(r, commits)
                    for r in confirmed
                    if r["confirmed_ns"] >= 250_000_000
                ],
            )
        yield cell


def read_windows(report, width, *, by_operation=False):
    """Group at dispatch by preceding confirmed replacements, regardless of drain."""
    if report.get("workload") != "concurrent" or not report.get("receipts"):
        return None
    ends = []
    for i, receipt in enumerate(report["receipts"], 1):
        start, elapsed = receipt.get("start_ns"), receipt.get("confirmed_ns")
        if (
            receipt.get("batch") != i
            or receipt.get("status") != "committed"
            or type(start) is not int
            or start < (ends[-1] if ends else 0)
            or type(elapsed) is not int
            or elapsed <= 0
        ):
            return None
        ends.append(start + elapsed)
    groups = [defaultdict(list) for _ in range(0, len(ends), width)]
    for route, raw in report.get("read_samples_ns", {}).items():
        starts, clients, admissions = (
            raw.get("start"),
            raw["client"],
            raw.get("admission"),
        )
        if (
            not isinstance(starts, list)
            or not isinstance(admissions, list)
            or not len(starts) == len(clients) == len(admissions)
        ):
            return None
        for start, wall, admission in zip(starts, clients, admissions, strict=True):
            if (
                type(start) is not int
                or not 0 <= start < ends[-1]
                or type(wall) is not int
                or wall <= 0
            ):
                return None
            cell = groups[bisect_right(ends, start) // width]
            if by_operation:
                # Normal includes fallbacks. Only the forced client supplies
                # the exact latency distribution, even on a shared scan path.
                cell["normal" if route.startswith("normal/") else "exact"].append(wall)
                if route == "normal/materialized_temporal":
                    cell["materialized"].append(wall)
            else:
                cell[route].append(wall)
            if type(admission) is int and 0 < admission <= wall:
                cell["acquisition"].append(admission)

    if by_operation:
        # Use the same rank, minimum sample count and tail definition as the
        # reads. A window covers 200 replacements, normally 100 of each size.
        for i, receipt in enumerate(report["receipts"]):
            groups[i // width][f"commit_{receipt['rows']}"].append(
                receipt["confirmed_ns"]
            )

    def summary(samples):
        n = len(samples)
        samples.sort()
        result = dict(
            n=n,
            p50_ms=samples[(n - 1) // 2] / 1e6,
            p99_ms=samples[(n * 99 + 99) // 100 - 1] / 1e6 if n >= 100 else None,
            max_ms=samples[-1] / 1e6,
        )
        if by_operation:
            result["at_least_1s"] = sum(ns >= 1_000_000_000 for ns in samples)
        return result

    return [
        dict(
            first=i * width + 1,
            last=min((i + 1) * width, len(ends)),
            clocks={key: summary(samples) for key, samples in sorted(group.items())},
        )
        for i, group in enumerate(groups)
    ]


def paired_reads(report):
    counts = dict(normal=0, forced=0)
    paired = counts.copy()
    requests = []
    for route, raw in sorted(report.get("read_samples_ns", {}).items()):
        kind, _, path = route.partition("/")
        clients = raw["client"]
        counts[kind] += len(clients)
        admissions, deliveries = raw.get("admission"), raw.get("delivery")
        if (
            not path
            or path == "failed"
            or not isinstance(admissions, list)
            or not isinstance(deliveries, list)
            or len(admissions) != len(clients)
            or len(deliveries) != len(clients)
        ):
            continue
        for i, (a, d, c) in enumerate(
            zip(admissions, deliveries, clients, strict=True)
        ):
            if type(a) is int and type(d) is int and type(c) is int and 0 < a <= d <= c:
                requests.append((kind, route, i, a, d, c))
                paired[kind] += 1
    result = dict(samples=counts, paired=paired, fixed_3_to_1_p99=None)
    if "reader_streams" in report:
        issued = Counter()
        for stream in report["reader_streams"]:
            issued[stream["kind"]] += stream["issued"]
        result["issued"] = issued
        if issued != counts:
            return result
    if (
        not all(counts.values())
        or counts != paired
        or report.get("completed") != len(requests)
    ):
        return result

    # For N normal and F forced replies, give the two populations total
    # masses 3NF and NF. Choose a tied observation in route and sample order.
    n, f = counts["normal"], counts["forced"]
    ranks = {}
    for column, clock in enumerate(("admission", "delivery", "client"), 3):
        rank = (99 * 4 * n * f + 99) // 100
        for kind, route, i, a, d, c in sorted(requests, key=lambda item: item[column]):
            rank -= 3 * f if kind == "normal" else n
            if rank <= 0:
                ranks[clock] = dict(
                    route=route,
                    index=i,
                    admission_ms=a / 1e6,
                    delivery_ms=d / 1e6,
                    client_ms=c / 1e6,
                    delivery_minus_admission_ms=(d - a) / 1e6,
                    validation_ms=(c - d) / 1e6,
                )
                break
    result["fixed_3_to_1_p99"] = ranks
    return result


def diagnose(data, width=200):
    if width <= 0:
        raise ValueError("window must be positive")
    if "runs" not in data and "receipts" not in data:
        raise ValueError("expected comparison manifest or hourly fixture report")
    for run in data.get("runs", [{"metrics": data}]):
        report = run.get("metrics")
        result = dict(
            diagnostic_only=True,
            arm=run.get("arm", (report or {}).get("arm")),
            index=run.get("index"),
            commit=run.get("commit"),
            runner=None,
        )
        if "runs" in data:
            result["runner"] = dict(
                complete=data.get("complete"),
                qualification_kind=data.get("qualification_kind"),
                exit_code=run.get("exit_code"),
                timing_exclusions=run.get("timing_exclusions"),
                workload_mismatches=run.get("workload_mismatches"),
                offered_p99_observable=run.get("offered_p99_observable"),
                coverage=data.get("comparison_coverage", {}).get(result["arm"]),
            )
        if report:
            # Keep the original runner verdict intact. A saved series may
            # have lost evidence since it was measured.
            mismatches = []
            if data.get("release_series") and run.get("exit_code") == 0:
                mismatches = runner["workload_mismatches"](data, run["arm"], report)
                result["runner"]["replayed_workload_mismatches"] = mismatches
            result.update(
                workload_verified=report.get("workload_verified"),
                host_exclusions=report.get("host_exclusions"),
                convergence_only=report.get("convergence_only"),
                replacement_sync=report.get("replacement_sync"),
                requested=report.get("requested"),
                release=assessment(report)
                if report.get("size") == "release"
                and report.get("workload_verified") is True
                and not mismatches
                else None,
                writes=list(write_windows(report, width)),
                read_windows=read_windows(report, width),
                run_reads=paired_reads(report),
                # Terminal tracing is optional. These summaries cannot be
                # joined to individual receipts or summed across phases.
                unpaired_run_phases=report.get("write_phases"),
            )
        yield result


def trends(report, width):
    """Keep writes split by size and assign reads to the window at dispatch."""
    windows = read_windows(report, width, by_operation=True)
    if not windows:
        raise ValueError("missing dispatch chronology")
    early, late = windows[0]["clocks"], windows[-1]["clocks"]
    change = {}
    if len(windows) > 1:
        for key in sorted(early.keys() | late.keys()):
            change[key] = {}
            for clock in ("p50_ms", "p99_ms", "max_ms"):
                a, b = early.get(key, {}).get(clock), late.get(key, {}).get(clock)
                change[key][clock] = None if a is None or b is None else b - a
    return windows, change


def trial(manifest, run, width):
    """Replay runner evidence independently of the candidate's target verdict."""
    arm, metrics = run["arm"], run.get("metrics")
    issues = list(run.get("timing_exclusions") or [])
    result = dict(index=run["index"], arm=arm, commit=run.get("commit"), issues=issues)
    if not result["commit"] or result["commit"] != manifest.get(
        "base_commit" if arm == "main" else "candidate"
    ):
        issues.append("commit_mismatch")
    if run.get("exit_code") != 0 or not metrics:
        issues.append("failed_or_missing_run")
        return result
    try:
        mismatches = runner["workload_mismatches"](manifest, arm, metrics)
        issues.extend(mismatches)
        if manifest.get("release_series") and mismatches:
            return result
        if runner["offered_p99_observable"](metrics) is False:
            issues.append("missing_offered_rank")
        if paired_reads(metrics)["fixed_3_to_1_p99"] is None:
            issues.append("missing_read_pairs")
        covered = runner["covered_metrics"](run)
        expected = {
            "acquisition",
            "normal",
            "materialized",
            "exact",
            "confirmed_commit",
        }
        if expected - covered:
            issues.append("missing_coverage:" + ",".join(sorted(expected - covered)))
            return result

        windows, change = trends(metrics, width)
        # covered_metrics replayed each p99 against the unrounded samples.
        observations = metrics["p99_observations"]
        result.update(
            windows=windows,
            last_minus_first_ms=change,
            p99_ms={key: observations[key]["p99_ms"] for key in sorted(expected)},
        )
        tails = result["tails"] = {}
        for window in windows:
            for name, clock in window["clocks"].items():
                if name.startswith("commit_"):
                    name = "confirmed_commit"
                total = tails.setdefault(name, dict(n=0, max_ms=0, at_least_1s=0))
                total["n"] += clock["n"]
                total["max_ms"] = max(total["max_ms"], clock["max_ms"])
                total["at_least_1s"] += clock["at_least_1s"]
        if any(tails[key]["n"] != observations[key]["samples"] for key in expected):
            issues.append("window_counts")
        if any(tails[key]["n"] < 100 for key in expected):
            issues.append("insufficient_p99_samples")

        # The series verifier already replayed each reader, writer interval
        # and proof of advancement. Older diagnostics only report duration.
        writer, seconds = metrics["writer_window"], metrics["writer_seconds"]
        if not manifest.get("release_series"):
            receipts = metrics["receipts"]
            end = receipts[-1]["start_ns"] + receipts[-1]["confirmed_ns"]
            start = end - round(seconds * 1e9)
            replies = sum(
                start <= t + elapsed < end
                for samples in metrics["read_samples_ns"].values()
                for t, elapsed in zip(samples["start"], samples["client"], strict=True)
            )
            if (
                not 0 <= start <= receipts[0]["start_ns"]
                or replies != writer["correct"]
            ):
                issues.append("writer_window")
        rates = result["throughput"] = {}
        for key, count, rate in (
            ("confirmed_batches_s", metrics["batches"], metrics["confirmed_batches_s"]),
            ("correct_reads_s", writer["correct"], writer["correct_reads_s"]),
        ):
            if (
                type(rate) not in (float, int)
                or not math.isfinite(rate)
                or rate <= 0
                or not math.isclose(rate * seconds, count)
            ):
                issues.append("invalid_" + key)
            else:
                rates[key] = rate
    except (
        AttributeError,
        IndexError,
        KeyError,
        OverflowError,
        TypeError,
        ValueError,
    ) as exc:
        issues.append(f"incomplete_evidence: {exc}")
    return result


def compare(data, width=200):
    """Compare adjacent trials without pooling samples or re-pairing exclusions."""
    if width <= 0:
        raise ValueError("window must be positive")
    if "runs" not in data:
        raise ValueError("--compare requires a native comparison manifest")
    issues = []
    result = dict(
        diagnostic_only=True,
        performance_review="pending",
        runner_complete=data.get("complete"),
        issues=issues,
        runs=[],
        pairs=[],
    )
    order = data.get("order")
    expected = ["main", "fresh", "fresh", "main"]
    if data.get("release_series"):
        expected.extend(["fresh", "main"])
    if order != expected or [
        (r.get("index"), r.get("arm")) for r in data["runs"]
    ] != list(enumerate(order)):
        issues.append("missing_or_unexpected_run_order")
        return result
    for key in ("build_verified", "sources_verified_after", "measured_all_arms"):
        if data.get(key) is not True:
            issues.append(key + "_unverified")
    if data.get("workload") != "concurrent":
        issues.append("different_workload")
    runs = result["runs"] = [trial(data, run, width) for run in data["runs"]]
    for i in range(0, len(order), 2):
        baseline, candidate = runs[i : i + 2]
        if baseline["arm"] != "main":
            baseline, candidate = candidate, baseline
        pair = dict(main=baseline["index"], candidate=candidate["index"])
        result["pairs"].append(pair)
        if issues or baseline["issues"] or candidate["issues"]:
            pair["candidate_minus_main"] = None
            continue
        diff = pair["candidate_minus_main"] = {}
        for group in ("p99_ms", "throughput"):
            diff[group] = {}
            for key, value in baseline[group].items():
                delta = candidate[group][key] - value
                diff[group][key] = dict(delta=delta, percent=100 * delta / value)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", type=Path)
    parser.add_argument("--window", type=int, default=200, help="batches per window")
    parser.add_argument(
        "--compare",
        action="store_true",
        help="compare native main/candidate pairs and show drift without pooling",
    )
    args = parser.parse_args()
    for path in args.reports:
        try:
            data = json.loads(path.read_text())
            records = (
                [compare(data, args.window)]
                if args.compare
                else diagnose(data, args.window)
            )
            for run in records:
                print(json.dumps(dict(file=str(path), **run), allow_nan=False))
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            parser.error(f"{path}: {exc}")


if __name__ == "__main__":
    main()
