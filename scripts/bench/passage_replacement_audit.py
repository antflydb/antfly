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

"""Reconcile the populated 128-batch replacement fixture. Diagnostics never qualify a release."""

import argparse
import json
import re
from pathlib import Path

from passage_split_quality import guarded_routing, matching_budget, route_budget


def audit(text, mode):
    return _verify(text, mode, late_control=False)


def _verify(text, mode, *, late_control, images=False):
    def require(ok, message):
        if not ok:
            raise ValueError(message)

    for tag in (
        "passage_image_admission ",
        "passage_image_results ",
        "passage_replacement_images ",
    ):
        require(text.count(tag) == int(images), "wrong storage treatment")
    require("passage_split_proof " not in text, "disabled split proof control")
    require("antfly_bench_split_member " not in text, "member capture changes timing")
    require("split_routing_check " not in text, "routing oracle changes timed I/O")
    require(
        "passage_replay_inventory " not in text, "journal inventory changes timed I/O"
    )

    def record(tag):
        lines = re.findall("^" + re.escape(tag) + r" (.*)$", text, re.M)
        require(len(lines) == 1, "missing or repeated " + tag)
        values = {}
        for token in lines[0].split():
            key, value = token.split("=", 1)
            require(key not in values, "duplicate " + key)
            values[key] = int(value) if value.isdecimal() else value
        return values

    require(
        mode in ("default", "unguarded_route", "matching_rows", "all_groups"),
        "unknown route",
    )
    success = "1 passed; 0 skipped; 0 failed; 0 leaked."
    failure = "0 passed; 0 skipped; 1 failed; 0 leaked."
    summaries = re.findall(r"^\d+ passed; .*leaked\.$", text, re.M)
    if late_control:
        require(
            mode == "default"
            and summaries == [success, failure]
            and text.count("FAIL (") == 1
            and "FAIL (ReplacementObservationExceededDeadline)" in text,
            "expected only the historical deadline failure",
        )
    else:
        require(
            "FAIL (" not in text and summaries == [success, success],
            "parent or restarted child failed",
        )
    require(
        sorted(re.findall(r"^passage_replacement_quantization (.*)$", text, re.M))
        == ["role=active bits=4", "role=replacement bits=4"],
        "persisted precision",
    )
    require(
        record("passage_replacement_schedule")
        == dict(maintenance="true", batch_size=128, batches=128),
        "schedule",
    )
    require(
        re.findall(r"^passage_reader_source (.*)$", text, re.M) == ["replacement_seed"],
        "missing scoped replacement reader",
    )
    require(
        record("passage_scheduled_maintenance")["repair_turns"] > 0,
        "maintenance never ran",
    )
    run = record("PASSAGE_REPLACEMENT")
    require(
        run["rows"] == 16384
        and run["dims"] == 768
        and run["batches"] == 128
        and run["writes_ns"] > 0
        and run["accumulated"] == "true"
        and run["frozen_shard"] == "true",
        "fixture",
    )
    # Preserve older receipts as a distinct cohort. A fresh DB open and
    # supplied writes can each change replay I/O independently of routing.
    for field in ("cold_reopen", "supplied_plan"):
        if field in run:
            require(run[field] in ("true", "false"), "invalid " + field)
    # The worker stays paused through acknowledgement. Each successful
    # foreground batch consumes a distinct primary sequence, even in older
    # runs without the per-batch profile. Gaps can only widen the window.
    require(
        type(run["applied_at_ack"]) is int
        and type(run["target"]) is int
        and run["target"] - run["applied_at_ack"] >= run["batches"],
        "insufficient replay window for acknowledged batches",
    )
    cuts = None
    if "passage_replay_cuts" in text:
        cuts = record("passage_replay_cuts")
        require(
            all(type(cuts[k]) is int for k in ("pre_dispatch", "ack", "after_resume"))
            and run["applied_at_ack"] <= cuts["pre_dispatch"]
            and cuts["ack"] - cuts["pre_dispatch"] >= run["batches"]
            and cuts["ack"] <= cuts["after_resume"] == run["target"],
            "inconsistent write and resume boundaries",
        )
    foreground = None
    if "passage_write_sequences" in text:
        require(cuts is not None, "missing replay cuts for foreground sequence proof")
        committed = json.loads(record("passage_write_sequences")["committed"])
        require(
            type(committed) is list
            and len(committed) == run["batches"]
            and all(type(v) is int for v in committed)
            and cuts["pre_dispatch"] < committed[0]
            and all(a < b for a, b in zip(committed, committed[1:]))
            and committed[-1] <= cuts["ack"],
            "inconsistent foreground sequences",
        )
        # Report only aggregate counts. Unassigned positions may be
        # unrelated commits or abandoned reservations.
        foreground = dict(
            first=committed[0],
            last=committed[-1],
            before_first=committed[0] - cuts["pre_dispatch"] - 1,
            between=committed[-1] - committed[0] + 1 - len(committed),
            after_last=cuts["ack"] - committed[-1],
            after_ack=cuts["after_resume"] - cuts["ack"],
        )
    reservation_summary = None
    if "passage_source_deferrals" in text:
        require(foreground is not None, "missing foreground commits for deferrals")
        counts = json.loads(record("passage_source_deferrals")["counts"])
        require(
            type(counts) is list
            and len(counts) == len(committed)
            and all(type(c) is int and c >= 0 for c in counts),
            "invalid source deferrals",
        )
        gaps = [
            seq - prior - 1
            for seq, prior in zip(
                committed, [cuts["pre_dispatch"], *committed[:-1]], strict=True
            )
        ]
        require(
            all(n <= gap for n, gap in zip(counts, gaps, strict=True)),
            "deferrals exceed gap",
        )
        reservation_summary = dict(
            deferred=sum(counts),
            deferred_batches=sum(n > 0 for n in counts),
            unassigned=cuts["after_resume"]
            - cuts["pre_dispatch"]
            - len(committed)
            - sum(counts),
        )
    acks = record("passage_write_acks")
    samples = sorted(json.loads(acks["batch_ns"]))
    require(
        len(samples) == 128 and all(type(v) is int and v > 0 for v in samples),
        "ack count",
    )
    require(
        [acks[key] for key in ("p95_ns", "p99_ns", "max_ns")]
        == [samples[121], samples[126], samples[-1]],
        "ack percentiles",
    )
    require(
        acks["p95_ns"] < 500_000_000 and acks["max_ns"] <= 2_000_000_000,
        "write latency",
    )
    progress = record("passage_replay_progress")
    require(
        progress["initial"]
        == run["applied_at_ack"]
        < run["target"]
        == progress["last"]
        == progress["target"]
        and progress["advances"] > 0,
        "missing convergence",
    )
    require(progress["observed_ns"] == run["catch_up_ns"], "progress timing")
    for kind, key in (
        ("targeted_read", "targeted_ns"),
        ("applied_sequence", "catch_up_ns"),
        ("broad_read", "broad_rank_one_ns"),
    ):
        probe = record("passage_freshness_probe kind=" + kind)
        require(
            probe["attempts"] > 0 and 0 < probe["first_match_ns"] == run[key],
            "late or missing " + kind,
        )
    late = (
        max(run[k] for k in ("targeted_ns", "catch_up_ns", "broad_rank_one_ns"))
        > 90_000_000_000
    )
    require(late == late_control, "unexpected replacement deadline result")
    reader = record("passage_active_reader")
    require(
        reader["error"] == "none"
        and 0 < run["overlapping_reads"] <= reader["successes"]
        and 0 < progress["active_reads_to_last_advance"] <= reader["successes"],
        "reader coverage",
    )
    require(
        record("passage_replacement_verified")["projected_hits"] == 100, "projection"
    )
    child = record("passage_process_reopen")
    require(
        child["applied"] == run["target"]
        and child["ordered_hbc_hits"] == child["default_hits"] == 100
        and child["document_ns"] > 0,
        "restart proof",
    )
    require(record("passage_process_close")["evicted_pages"] > 0, "cold reopen")
    traffic = record("passage_replay_io")
    require(traffic["reads"] > 0 and traffic["bytes"] > 0, "missing replay traffic")
    count = text.count("split_reuse members=")
    names = re.findall(r"split_diagnostic (\w+)", text)
    require(
        count > 0 and names == ([] if mode == "default" else [mode] * count),
        "wrong routing arm",
    )
    require(
        ("split_matching " in text) == (mode == "matching_rows")
        and ("split_route_budget " in text) == (mode == "all_groups"),
        "wrong routing budget",
    )
    require(
        mode == "default" or "split_exact_routing " not in text,
        "mixed split treatments",
    )
    budget = (
        matching_budget(text)
        if mode == "matching_rows"
        else route_budget(text, mode)
        if mode == "all_groups"
        else guarded_routing(text)
    )
    return dict(
        deadline_passed=not late,
        cold_reopen=run.get("cold_reopen"),
        supplied_plan=run.get("supplied_plan"),
        applied_at_ack=run["applied_at_ack"],
        target=run["target"],
        primary_cuts=cuts,
        foreground=foreground,
        reservation_summary=reservation_summary,
        route=mode,
        splits=count,
        budget=budget,
        reads=traffic["reads"],
        bytes=traffic["bytes"],
        reader_successes=reader["successes"],
        write_p95_ns=acks["p95_ns"],
        catch_up_ns=run["catch_up_ns"],
        targeted_ns=run["targeted_ns"],
        rank_one_ns=run["broad_rank_one_ns"],
        db_open_ns=child["open_ns"],
    )


def _same_commits(logs):
    # Called after _verify has checked sequence integrity. Equal first and
    # last positions and gap counts can hide different retry locations.
    windows = set()
    for log in logs:
        rows = re.findall(r"^passage_write_sequences committed=(\[.*\])$", log, re.M)
        if not rows and "passage_write_sequences" in log:
            raise ValueError("malformed foreground receipt")
        counts = re.findall(r"^passage_source_deferrals counts=(\[.*\])$", log, re.M)
        if not counts and "passage_source_deferrals" in log:
            raise ValueError("malformed deferrals receipt")
        windows.add(
            (
                tuple(json.loads(rows[0])) if rows else None,
                tuple(json.loads(counts[0])) if counts else None,
            )
        )
    return len(windows) == 1


def compare_proof(control, candidate):
    """Check order independently of timing. Keep digests on the private host."""
    marker = "passage_split_proof disabled=true"
    reference = None
    runs = []
    for disabled, text in ((True, control), (False, candidate)):
        if re.findall(r"^passage_split_proof.*$", text, re.M) != (
            [marker] if disabled else []
        ):
            raise ValueError("wrong proof arm")
        run = _verify(
            text.replace(marker, "") if disabled else text,
            "default",
            late_control=disabled
            and "FAIL (ReplacementObservationExceededDeadline)" in text,
        )
        if run["foreground"] is None or run["reservation_summary"] is None:
            raise ValueError("missing foreground history")
        rows = re.findall(
            r"^antfly_bench_split_proof attempts=(\d+) hits=(\d+)$", text, re.M
        )
        if len(rows) != text.count("antfly_bench_split_proof ") or any(
            int(hits) > int(attempts) for attempts, hits in rows
        ):
            raise ValueError("invalid proof counts")
        hits = sum(int(hits) for _, hits in rows)
        if (disabled and rows) or (not disabled and hits == 0):
            raise ValueError("proof treatment did not execute as declared")
        order = re.findall(
            r"^passage_replacement_order ordered_hbc=([a-f0-9]{64}) timed=([a-f0-9]{64})$",
            text,
            re.M,
        )
        oracle = re.findall(
            r"^passage_oracle_order queries=32 digest=([a-f0-9]{64})$", text, re.M
        )
        if not (
            len(order) == text.count("passage_replacement_order ") == 1
            and len(oracle) == text.count("passage_oracle_order ") == 1
        ):
            raise ValueError("missing or repeated ranking receipt")
        probes = [
            tuple(map(int, row))
            for row in re.findall(
                r"^split_recall ordinal=(\d+) eligible=(\d+) returned=100 hits10=(\d+) hits100=(\d+) search_ns=\d+$",
                text,
                re.M,
            )
        ]
        if (
            len(probes) != 32
            or text.count("split_recall ordinal=") != 32
            or any(
                ordinal != i
                or eligible != (7680 if i % 2 else 8704)
                or not 0 <= top <= 10
                or not top <= broad <= 100
                for i, (ordinal, eligible, top, broad) in enumerate(probes)
            )
        ):
            raise ValueError("incomplete scoped probes")
        top10 = sum(p[2] for p in probes)
        top100 = sum(p[3] for p in probes)
        if re.findall(r"^split_recall_total .*$", text, re.M) != [
            f"split_recall_total queries=32 hits10={top10} hits100={top100}"
        ]:
            raise ValueError("recall counts disagree")
        choices = re.findall(
            r"^passage_replacement_route timed=(hbc|exact_native_filter)$", text, re.M
        )
        if len(choices) != 1 or text.count("passage_replacement_route ") != 1:
            raise ValueError("missing or invalid timed route")
        signature = order, oracle, probes
        if reference is not None and reference != signature:
            raise ValueError("ordered rankings or scoped recall changed")
        reference = signature
        runs.append(dict(run, proof_hits=hits, timed_route=choices[0]))
    for key in (
        "cold_reopen",
        "supplied_plan",
        "splits",
        "budget",
        "applied_at_ack",
        "timed_route",
    ):
        if runs[0][key] != runs[1][key]:
            raise ValueError(f"workload differs at {key}")
    return dict(
        ordered_match=True,
        scoped_queries=32,
        hits10=top10,
        hits100=top100,
        same_replay_window=_same_commits([control, candidate])
        and runs[0]["primary_cuts"] == runs[1]["primary_cuts"],
        arms=runs,
    )


def compare_images(controls, shared):
    """Diagnose matching writer images. Never qualify an image retrofit as a release."""
    if len(controls) != len(shared) or len(controls) not in (1, 2):
        raise ValueError("need one or two matched runs per arm")
    if len(set(controls + shared)) != len(controls + shared):
        raise ValueError("repeated receipt")
    reference = None
    results = []
    for control, logs in ((True, controls), (False, shared)):
        for text in logs:
            run = _verify(
                text,
                "default",
                images=True,
                late_control="FAIL (ReplacementObservationExceededDeadline)" in text,
            )
            if run["foreground"] is None:
                raise ValueError("missing committed batch positions")

            def single(pattern):
                rows = re.findall("^" + pattern + "$", text, re.M)
                if len(rows) != 1:
                    raise ValueError("missing or malformed image observation")
                return rows[0]

            size, ns = map(
                int, single(r"passage_replacement_images bytes=(\d+) ns=(\d+)")
            )
            blocks, compact, directories, ignored = single(
                r"passage_image_admission blocks=(\d+) compact=(\d+) redirect_directories=(\d+) control=(true|false)"
            )
            if not (
                size
                and ns
                and int(blocks) > 0
                and compact == blocks
                and (ignored == "true") == control
                and 0 <= int(directories) <= int(blocks)
                and (int(directories) == 0) == control
            ):
                raise ValueError("incorrect image admission")
            digests = single(
                r"passage_image_results ordered_hbc=([a-f0-9]{64}) timed=([a-f0-9]{64})"
            )
            loads = re.findall(
                r"^antfly_bench_dense_matrix_load [^\n]*?generation_vectors=(\d+) [^\n]*?native_payload_ns=(\d+) [^\n]*?native_redirects=(\d+)$",
                text,
                re.M,
            )
            if not loads or len(loads) != text.count("antfly_bench_dense_matrix_load "):
                raise ValueError("missing matrix loads")
            vectors = payload_ns = redirects = 0
            for total, elapsed, routed in loads:
                if int(routed) > int(total):
                    raise ValueError("excess redirects")
                vectors += int(total)
                payload_ns += int(elapsed)
                redirects += int(routed)
            if (
                not run["budget"]["guarded"]
                or not vectors
                or not payload_ns
                or (redirects == 0) != control
            ):
                raise ValueError("wrong redirect treatment")
            signature = (
                digests,
                run["cold_reopen"],
                run["supplied_plan"],
                blocks,
                size,
                vectors,
                run["budget"],
                re.findall(
                    r"split_(?:reuse members=|exact_routing members=)[^\n]+", text
                ),
                run["applied_at_ack"],
                run["primary_cuts"]["pre_dispatch"],
            )
            if reference is None:
                reference = signature
            if signature != reference:
                raise ValueError("unmatched images, results or split work")
            results.append(
                dict(
                    run,
                    control=control,
                    image_bytes=size,
                    image_ns=ns,
                    vectors=vectors,
                    payload_ns=payload_ns,
                    redirects=redirects,
                )
            )
    # Gaps in global sequences can reflect admission retries. Keep them
    # visible and never award a paired pass to different replay windows.
    aligned = _same_commits(controls + shared) and all(
        r["primary_cuts"] == results[0]["primary_cuts"] for r in results
    )
    separated = len(shared) == 2 and all(
        max(r[k] for r in results if not r["control"])
        < min(r[k] for r in results if r["control"])
        for k in ("reads", "catch_up_ns", "rank_one_ns", "targeted_ns")
    )
    return dict(
        arms=results,
        same_replay_window=aligned,
        repeated_improvement=(
            aligned
            and separated
            and all(r["deadline_passed"] for r in results if not r["control"])
        ),
    )


def compare_matching(controls, candidates):
    """Only compare diagnostic repeats against reproduced deadline failures."""
    if (
        len(controls) != 2
        or len(candidates) != 2
        or len(set(controls + candidates)) != 4
    ):
        raise ValueError("need two distinct runs per arm")
    old = [_verify(log, "default", late_control=True) for log in controls]
    new = [audit(log, "matching_rows") for log in candidates]
    if any(r["primary_cuts"] != old[0]["primary_cuts"] for r in old + new):
        raise ValueError("primary replay boundaries differ")
    if not _same_commits(controls + candidates):
        raise ValueError("foreground sequence observations differ")
    for key in ("applied_at_ack", "target", "splits", "cold_reopen", "supplied_plan"):
        if len({r[key] for r in old + new}) != 1:
            raise ValueError(f"replacement observations differ at {key}")
    if len({r["budget"]["prefix"] for r in old + new}) != 1:
        raise ValueError("different prefix population")
    guarded = {r["budget"]["guarded"] for r in old}
    activated = {r["budget"]["activated"] for r in new}
    if guarded != activated or len(guarded) != 1 or 0 in guarded:
        raise ValueError("guard activity differs")
    for key in ("reads", "catch_up_ns", "targeted_ns", "rank_one_ns"):
        if max(r[key] for r in new) >= min(r[key] for r in old):
            raise ValueError("overlapping " + key)
    if max(r["budget"]["requested"] for r in new) >= min(
        r["budget"]["requested"] for r in old
    ):
        raise ValueError("no representative savings")
    return dict(failed_controls=old, diagnostics=new)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path, nargs="?")
    parser.add_argument(
        "--compare-matching",
        nargs=4,
        type=Path,
        metavar=("LATE_A", "LATE_B", "MATCH_A", "MATCH_B"),
        help="require two deadline-only negative controls and two faster diagnostics",
    )
    parser.add_argument("--mode", default="default")
    parser.add_argument(
        "--compare-images",
        nargs="+",
        type=Path,
        help="one or two controls followed by the same number of shared runs",
    )
    parser.add_argument(
        "--compare-proof", nargs=2, type=Path, metavar=("DISABLED", "ENABLED")
    )
    args = parser.parse_args()
    if args.compare_proof:
        if (
            args.receipt
            or args.mode != "default"
            or args.compare_matching
            or args.compare_images
        ):
            parser.error("supply only split proof receipts")
        print(json.dumps(compare_proof(*(p.read_text() for p in args.compare_proof))))
    elif args.compare_images:
        if args.receipt or args.mode != "default" or args.compare_matching:
            parser.error("supply only image receipts")
        logs = [path.read_text() for path in args.compare_images]
        middle = len(logs) // 2
        print(json.dumps(compare_images(logs[:middle], logs[middle:])))
    elif args.compare_matching:
        if args.receipt or args.mode != "default":
            parser.error("comparison requires only the four ordered receipts")
        logs = [path.read_text() for path in args.compare_matching]
        print(json.dumps(compare_matching(logs[:2], logs[2:])))
    elif args.receipt:
        print(json.dumps(audit(args.receipt.read_text(), args.mode)))
    else:
        parser.error("supply a receipt or --compare-matching")
