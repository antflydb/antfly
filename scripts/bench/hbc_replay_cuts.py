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

"""Check sensitivity and order preservation in the HBC journal replay fixture."""

import argparse
import json
from pathlib import Path

from hbc_lifecycle import checkpoint_records, require


def capture_costs(events, step, n, joined):
    expected = [(a, i) for a in ("every", "regroup", "records") for i in range(1, 5)]
    require(
        [(e["schedule"], int(e["cut"])) for e in events] == expected,
        "incomplete capture costs",
    )
    result = {}
    for arm in ("every", "regroup", "records"):
        rows = [e for e in events if e["schedule"] == arm]
        cap = int(rows[0]["cap"])
        require(cap >= 0 and (arm == "records" or cap == 0), "unexpected capture limit")
        totals = {}
        for row in rows:
            fields = (
                "inserted",
                "captures",
                "batches",
                "apply_ns",
                "finish_ns",
                "persist_ns",
                "searchable_ns",
                "wal",
                "segment",
                "build_ns",
                "publish_ns",
            )
            require(all(k in row for k in fields), "missing capture counter")
            values = {key: int(row[key]) for key in fields}
            require(
                all(v >= 0 for v in values.values())
                and min(values[k] for k in ("searchable_ns", "wal", "segment")) > 0,
                "invalid capture counter",
            )
            require(
                int(row["cap"]) == cap
                and values["inserted"] == step
                and values["batches"] == (joined if arm == "regroup" else n)
                and values["captures"] == ((n + cap - 1) // cap if cap else 1),
                "unexpected capture boundaries",
            )
            require(
                sum(values[k] for k in ("apply_ns", "finish_ns", "persist_ns"))
                <= values["searchable_ns"],
                "overlapping capture stages",
            )
            for k, v in values.items():
                totals[k] = totals.get(k, 0) + v
        elapsed = totals["searchable_ns"]
        checkpoint = totals["build_ns"] + totals["publish_ns"]
        result[arm] = dict(
            totals,
            cap=cap,
            searchable_rows_s=totals["inserted"] * 1e9 / elapsed,
            with_checkpoint_rows_s=totals["inserted"] * 1e9 / (elapsed + checkpoint),
            wal_bytes_per_row=totals["wal"] / totals["inserted"],
            segment_bytes_per_row=totals["segment"] / totals["inserted"],
        )
    return result


def check_schedule(log, *, require_costs=False, focused=False):
    records = checkpoint_records(log)

    def one(tag):
        rows = [r for k, r in records if k == tag]
        require(len(rows) == 1, "missing or duplicate " + tag)
        return rows[0]

    options = one("schedule_options")
    require(
        all(
            options[k] == "true"
            for k in (
                "streaming",
                "bulk",
                "coalesce",
                "deferred_splits",
                "deferred_codes",
            )
        ),
        "expected production replay options",
    )
    cuts = one("record_cuts")
    n = int(cuts["records"])
    require(
        n == int(cuts["separated"]) and 0 < int(cuts["joined"]) < n,
        "missing coalescing contrast",
    )
    runs = [r for k, r in records if k == "schedule"]
    markers = [r for k, r in records if k == "focused"]
    require(
        markers == ([{"schedules": "3"}] if focused else []),
        "unexpected focused replay mode",
    )
    arms = (
        ("every", "regroup", "records")
        if focused
        else ("every", "final_only", "deltas", "alternate", "regroup", "records")
    )
    require(
        [(r["schedule"], int(r["cut"])) for r in runs]
        == [(a, i) for a in arms for i in range(5)],
        "incomplete or repeated schedule",
    )
    rows = int(one("fixture")["rows"])
    base = int(runs[0]["through"])
    step, remainder = divmod(rows - base, 4)
    require(
        base > 0 and step > 0 and not remainder and (step + 127) // 128 == n,
        "unexpected journal coverage",
    )
    queries = int(runs[0]["queries"])
    require(queries > 0, "missing queries")
    changes = []
    for r in runs:
        cut = int(r["cut"])
        require(
            int(r["through"]) == base + step * cut and int(r["queries"]) == queries,
            "unmatched query or insert window",
        )
        changed = int(r["changed"])
        require(
            0 <= changed <= queries and r["placement"] in ("true", "false"),
            "invalid result",
        )
        if r["schedule"] == "regroup" and cut:
            changes.append(changed)
        else:
            require(
                changed == 0 and r["placement"] == "true",
                "placement or ranking changed",
            )
    require(any(changes), "negative control did not change rankings")
    require(
        "1 passed; 0 skipped; 0 failed; 0 leaked."
        in log.split("checkpoint_schedule schedule=records cut=4 ")[-1],
        "missing successful reopen",
    )
    waves = [r for k, r in records if k == "focused_wave"]
    lifecycle = {}
    if focused:
        phases = ("fragmented", "consolidated", "reopened")
        require(
            [(r["phase"], int(r["pass"])) for r in waves]
            == [(phase, i) for phase in phases for i in (0, 1)],
            "incomplete focused lifecycle",
        )
        hits = set()
        for r in waves:
            phase = r["phase"]
            ten, hundred = int(r["hits10"]), int(r["hits100"])
            require(
                int(r["queries"]) == queries
                and int(r["rows"]) == rows
                and int(r["segments"]) == (4 if phase == "fragmented" else 1)
                and 0 <= ten <= 10 * queries
                and ten <= hundred <= 100 * queries,
                "inconsistent focused results",
            )
            hits.add((ten, hundred))
            p50, p95 = int(r["p50_ns"]), int(r["p95_ns"])
            require(0 < p50 <= p95, "invalid focused timing")
            lifecycle.setdefault(phase, []).append(
                {
                    "p50_ns": p50,
                    "p95_ns": p95,
                    "recall10": ten / (10 * queries),
                    "recall100": hundred / (100 * queries),
                }
            )
        require(len(hits) == 1, "recall changed across consolidation")
    else:
        require(not waves, "unexpected focused measurements")
    costs = [r for k, r in records if k == "record_cost"]
    require(costs or not require_costs, "missing capture costs")
    return {
        "costs": capture_costs(costs, step, n, int(cuts["joined"])) if costs else None,
        "rows": rows,
        "queries": queries,
        "joined_changes": changes,
        "lifecycle": lifecycle,
        "separated_changes": 0,
        "records_per_cut": n,
    }


def paired_logical_scans(records, queries):
    """Compare six alternating waves per cut, preserving the query order."""
    scans = [r for kind, r in records if kind == "logical_scan"]
    uses = [int(r["count"]) for kind, r in records if kind == "logical_hits"]
    if not scans and not uses:
        return None
    require(len(uses) == 1 and uses[0] > 0, "no promoted logical scans")
    require(len(scans) == 48, "incomplete logical scan pairs")
    result = []
    for cut in range(1, 5):
        pairs = []
        for round_id in range(6):
            offset = 12 * (cut - 1) + 2 * round_id
            pair = []
            for lane in range(2):
                row = scans[offset + lane]
                hot = (round_id + lane) % 2 == 1
                require(
                    int(row["cut"]) == cut
                    and int(row["round"]) == round_id
                    and row["hot"] == str(hot).lower()
                    and int(row["queries"]) == queries,
                    "unmatched logical scan schedule",
                )
                stats = {
                    name: int(row[name])
                    for name in (
                        "hits",
                        "misses",
                        "score_ns",
                        "lookup_ns",
                        "elapsed_ns",
                    )
                }
                require(
                    min(stats.values()) >= 0 and stats["elapsed_ns"] > 0,
                    "invalid logical scan measurement",
                )
                pair.append(stats)
            before, after = pair if round_id % 2 == 0 else pair[::-1]
            require(
                before["hits"] + before["misses"] == after["hits"] + after["misses"],
                "changed leaf coverage",
            )
            gain = before["misses"] - after["misses"]
            require(
                gain >= 0 if cut < 4 else gain == 0, "unexpected logical scan reuse"
            )
            pairs.append(
                {"ordinary": before, "promoted": after, "avoided_fallbacks": gain}
            )
        if cut < 4:
            require(
                any(p["avoided_fallbacks"] for p in pairs),
                "no reduced fallback at fragmented cut",
            )
        result.append({"cut": cut, "pairs": pairs})
    return result


def compare_record_plans(
    control, planned, inherited=None, *, focused=False, unplanned=None
):
    """Compare installed bytes only for the identical records schedule."""
    identities = []
    reports = {}
    coverage = None
    trials = (("control", control), ("planned", planned))
    if inherited is not None:
        trials = (("planned", control), ("edges", planned), ("inherit", inherited))
    compose = unplanned is not None
    if compose:
        require(focused and inherited is None, "expected paired focused WAL logs")
        trials = (("planned", control), ("composed", planned), ("unplanned", unplanned))
    for label, log in trials:
        using_wal = label in ("composed", "unplanned")
        summary = check_schedule(log, require_costs=True, focused=focused)
        records = checkpoint_records(log)
        fixture = next(r for k, r in records if k == "fixture")
        require(
            fixture.get("query_hash") and fixture.get("dims"),
            "missing fixture identity",
        )
        start = next(
            i
            for i, (k, r) in enumerate(records)
            if k == "schedule" and r["schedule"] == "regroup" and r["cut"] == "4"
        )
        suffix = records[start + 1 :]
        require(
            summary["costs"]["records"]["cap"] == 1,
            "expected individual record captures",
        )
        step = summary["costs"]["records"]["inserted"] // 4
        cuts = []
        previous = []
        evicted = []
        phases = []
        io = {}
        calls = byte_count = 0
        reader_work = []
        pending = {}
        audits = []
        compositions = []
        for tag, r in suffix:
            if tag == "composed":
                require(using_wal, "unexpected patch composition")
                compositions.append(r)
            if tag == "patch_audit":
                audits.append(r)
            if tag == "reader_work" and inherited is not None:
                reader_work.append(r)
            if tag == "evicted":
                evicted.append((int(r["through"]), int(r["segment"]), int(r["bytes"])))
            if tag == "chain":
                if r["phase"] == "patch" and not using_wal:
                    require(
                        int(r["reads"]) > 0 and int(r["read_bytes"]) > 0,
                        "no physical patch reads",
                    )
                phases.append((int(r["through"]), r["phase"]))
                totals = io.setdefault(r["phase"], {})
                for name in ("reads", "read_bytes", "writes", "write_bytes"):
                    value = int(r[name])
                    require(value >= 0, "invalid device counter")
                    totals[name] = totals.get(name, 0) + value
            if tag in ("record_hash", "record_view", "delta_advice", "record_cost"):
                require(tag not in pending, "duplicate checkpoint evidence")
                pending[tag] = r
            if tag != "record_view":
                continue
            i = int(r["cut"])
            boundary = summary["rows"] - (4 - len(cuts)) * step
            layout = "delta" if 0 < i < 4 else "full"
            expected = {"record_hash", "record_view"}
            if i:
                expected.add("record_cost")
            if layout == "delta":
                expected.add("delta_advice")
            require(
                set(pending) == expected, "missing or unexpected checkpoint evidence"
            )
            h = pending["record_hash"]
            require(
                h["through"] == r["through"]
                and h["layout"] == layout
                and int(h["bytes"]) > 0
                and i == len(cuts)
                and int(r["through"]) == boundary
                and int(r["segments"]) == (1 if i == 4 else i + 1),
                "wrong publication boundary",
            )
            require(
                evicted
                == (
                    [(boundary, j, size) for j, size in enumerate(previous)]
                    if layout == "delta"
                    else []
                ),
                "missing cold segment eviction",
            )
            require(
                phases
                == (
                    [
                        (boundary, phase)
                        for phase in ("patch", "scan_and_seal", "readers", "publish")
                    ]
                    if layout == "delta"
                    else []
                ),
                "missing checkpoint phase counters",
            )
            previous.append(int(h["bytes"]))
            evicted.clear()
            phases.clear()
            digests = (h["sha256"], r["placement_hash"], r["order_hash"])
            require(
                all(
                    len(d) == 64 and all(c in "0123456789abcdef" for c in d)
                    for d in digests
                ),
                "invalid publication digest",
            )
            if layout == "delta":
                advice = pending["delta_advice"]
                n, size = int(advice["page_plan_calls"]), int(advice["page_plan_bytes"])
                require(
                    advice["through"] == r["through"]
                    and (
                        (n > 0 and size > 0)
                        if label not in ("control", "unplanned")
                        else n == size == 0
                    ),
                    "missing planner contrast",
                )
                calls += n
                byte_count += size
            cost = pending.get("record_cost", {})
            if i:
                require(
                    cost["schedule"] == "records"
                    and int(cost["cut"]) == i
                    and h["bytes"] == cost["segment"],
                    "wrong installed size or cut",
                )
            cuts.append(
                (
                    r["through"],
                    None if compose and layout == "delta" else h["bytes"],
                    digests[1:] if compose and layout == "delta" else digests,
                    tuple(
                        cost.get(k)
                        for k in ("wal", "cap", "captures", "batches", "inserted")
                    ),
                )
            )
            pending.clear()
        require(
            len(cuts) == 5 and not pending and not evicted and not phases,
            "incomplete publication proof",
        )
        quality = summary["lifecycle"].get("fragmented", [{}])[0]
        identities.append(
            (
                fixture,
                summary["queries"],
                cuts,
                quality.get("recall10"),
                quality.get("recall100"),
            )
        )
        reports[label] = dict(
            summary["costs"]["records"],
            focused=focused,
            lifecycle=summary["lifecycle"],
            hint_calls=calls,
            hint_bytes=byte_count,
            delta_io=io,
        )
        if compose:
            # Each delta may encode the same values differently. Require
            # decoder audits, matching logical boundaries and identical
            # initial and final full segments.
            boundaries = [c[0] for c in cuts[1:4]]
            require(
                [a["through"] for a in audits] == boundaries, "missing decoder audit"
            )
            counts = [(int(a["verified"]), int(a["full"])) for a in audits]
            require(all(v > 0 and f >= 0 for v, f in counts), "invalid audit counts")
            if coverage is None:
                coverage = [v + f for v, f in counts]
            require(
                coverage == [v + f for v, f in counts], "different audited coverage"
            )
            reports[label]["audited_values"] = coverage
            if label == "composed":
                encoded_cuts = [
                    (r["bytes"], r["sha256"]) for k, r in suffix if k == "record_hash"
                ]
            elif label == "unplanned":
                require(
                    compositions == reports["composed"]["reuse"]
                    and encoded_cuts
                    == [
                        (r["bytes"], r["sha256"])
                        for k, r in suffix
                        if k == "record_hash"
                    ],
                    "planning changed WAL encoding",
                )
            if using_wal:
                require(
                    [c["through"] for c in compositions] == boundaries,
                    "missing composition evidence",
                )
                # Both sequences have already matched every delta boundary.
                for i, c in enumerate(compositions):
                    cut = cuts[i + 1]
                    v, f = counts[i]
                    nodes, quant, direct = (
                        int(c[k]) for k in ("nodes", "quantized", "direct")
                    )
                    require(
                        c["wal"] == cut[3][0]
                        and nodes >= 0
                        and quant > 0
                        and nodes + quant <= v
                        and 0 <= direct <= f,
                        "unverified WAL reuse",
                    )
                reports[label]["reuse"] = compositions
        if inherited is not None:
            require(
                [w["through"] for w in reader_work] == [c[0] for c in cuts[1:4]],
                "missing reader work",
            )
            counters = {}
            for field in (
                "latest",
                "prior",
                "inherited",
                "skipped_segments",
                "captured",
                "resolved",
                "scan_edges",
            ):
                values = [int(w[field]) for w in reader_work]
                require(min(values) >= 0, "invalid reader counter")
                if field in ("latest", "scan_edges"):
                    require(
                        all(
                            (v > 0) == (field == "latest" or label != "planned")
                            for v in values
                        ),
                        "missing reader edge contrast",
                    )
                counters[field] = sum(values)
            # All prior leaves can be superseded on a broad suffix. Even
            # then we should skip the old key directories, with no admission
            # cost borrowed from the WAL overlay.
            require(not counters["captured"], "unexpected captured costs")
            require(
                [int(w["skipped_segments"]) for w in reader_work]
                == ([0, 1, 2] if label == "inherit" else [0, 0, 0]),
                "wrong retained prefix",
            )
            if label == "inherit":
                require(not counters["prior"], "reopened prior directories")
            else:
                require(not counters["inherited"], "contaminated scan control")
            # Equal totals can hide work shifted between replay cuts.
            by_cut = [
                (
                    int(w["latest"]),
                    int(w["prior"]) + int(w["inherited"]),
                    int(w["resolved"]),
                )
                for w in reader_work
            ]
            if coverage is None:
                coverage = by_cut
            require(coverage == by_cut, "changed scan coverage")
            reports[label]["reader_work"] = counters
    require(
        all(item == identities[0] for item in identities[1:]),
        "changed fixture, segment, routing, ranking or WAL boundary",
    )
    return reports


def compare_record_deltas(control, logical, *, share_captures=False):
    """Compare one change at a time, either delta layout or capture width."""
    arms = []
    cut_pairs = []
    for log in (control, logical):
        summary = check_schedule(log, require_costs=True)
        records = checkpoint_records(log)
        fixture = next(r for k, r in records if k == "fixture")
        require(
            fixture.get("query_hash") and fixture.get("dims"),
            "missing fixture identity",
        )
        views = [r for k, r in records if k == "record_view"]
        require(len(views) == 5, "missing record views")
        # The records schedule is last. Each publication emits component
        # sizes before its cost and live-view checks.
        costs = [
            r for k, r in records if k == "record_cost" and r["schedule"] == "records"
        ]
        start = next(i for i, (k, r) in enumerate(records) if k == "record_view")
        components = {}
        scans = 0
        for k, r in records[start + 1 :]:
            if k == "component":
                key = (r["through"], r["kind"])
                require(key not in components, "duplicate segment component")
                components[key] = r
        # Grouping persistence can change WAL framing. Logical layout changes
        # must preserve the WAL boundary at every individual cut.
        identity = [summary["queries"], summary["joined_changes"]]
        if not share_captures:
            identity.append(tuple(int(c["wal"]) for c in costs))
        for i, view in enumerate(views):
            step = int(costs[0]["inserted"])
            through = summary["rows"] - (4 - i) * step
            require(
                int(view["through"]) == through
                and int(view["cut"]) == i
                and int(view["segments"]) == (1 if i == 4 else i + 1)
                and int(view["query_ns"]) > 0,
                "unexpected record layout",
            )
            hashes = (view["placement_hash"], view["order_hash"])
            require(
                all(
                    len(h) == 64 and all(c in "0123456789abcdef" for c in h)
                    for h in hashes
                ),
                "invalid record digest",
            )
            identity.append(hashes)
            if not i:
                continue
            parts = {
                kind: r for (seq, kind), r in components.items() if seq == str(through)
            }
            require(
                "framing" in parts
                and all(
                    r["layout"] == ("full" if i == 4 else "delta")
                    and int(r["bytes"]) >= 0
                    for r in parts.values()
                )
                and sum(int(r["bytes"]) for r in parts.values())
                == int(costs[i - 1]["segment"]),
                "segment accounting mismatch",
            )
            scan = int(parts.get("quantized_directory", {}).get("bytes", 0))
            require(
                (scan > 0) == (share_captures or not arms or i == 4),
                "unexpected directory coverage",
            )
            if i < 4:
                scans += scan
        if share_captures:
            # Keep every interval, including the last full rewrite. A single
            # cold publication can dominate the sum across all four cuts.
            for i, item in enumerate(costs, 1):
                if not arms:
                    cut_pairs.append(
                        {
                            "cut": i,
                            "through": int(views[i]["through"]),
                            "segments": int(views[i]["segments"]),
                        }
                    )
                cut_pairs[i - 1]["shared" if arms else "individual"] = {
                    k: int(item[k])
                    for k in (
                        "apply_ns",
                        "finish_ns",
                        "persist_ns",
                        "searchable_ns",
                        "wal",
                        "segment",
                        "build_ns",
                        "publish_ns",
                    )
                }
        totals = summary["costs"]["records"]
        require(totals["cap"] > 0, "missing capture limit")
        arms.append(
            (
                fixture,
                identity,
                dict(
                    totals,
                    delta_scan_bytes=scans,
                    query_ns=[int(v["query_ns"]) for v in views],
                ),
            )
        )
    require(
        arms[0][0] == arms[1][0] and arms[0][1] == arms[1][1],
        "fixture, WAL boundary, placement or order changed",
    )
    before, after = [a[2] for a in arms]
    if share_captures:
        require(
            before["cap"] == 1
            and after["cap"] > 1
            and before["captures"] > after["captures"]
            and before["batches"] == after["batches"]
            and before["inserted"] == after["inserted"],
            "expected independent captures then shared captures at identical routing cuts",
        )
        return {
            "individual": before,
            "shared": after,
            "joined_changes": summary["joined_changes"],
            "queries_per_cut": summary["queries"],
            "cuts": cut_pairs,
            "saved_wal_bytes": before["wal"] - after["wal"],
            "saved_segment_bytes": before["segment"] - after["segment"],
            "saved_persist_ns": before["persist_ns"] - after["persist_ns"],
            "saved_searchable_ns": before["searchable_ns"] - after["searchable_ns"],
        }
    require(
        all(before[k] == after[k] for k in ("inserted", "cap", "batches", "captures")),
        "replay boundaries changed",
    )
    return {
        "control": before,
        "logical": after,
        "saved_bytes": before["segment"] - after["segment"],
        "paired_scans": paired_logical_scans(
            checkpoint_records(logical), summary["queries"]
        ),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--require-costs", action="store_true")
    pair = parser.add_mutually_exclusive_group()
    pair.add_argument("--logical-log", type=Path)
    pair.add_argument("--shared-capture-log", type=Path)
    pair.add_argument("--planned-log", type=Path)
    pair.add_argument("--composed-logs", type=Path, nargs=2)
    pair.add_argument("--reader-logs", type=Path, nargs=2)
    parser.add_argument("--require-paired-scans", action="store_true")
    parser.add_argument(
        "--focused",
        action="store_true",
        help="Require the three-schedule physical I/O screen",
    )
    args = parser.parse_args()
    if args.focused and not (
        args.reader_logs or args.planned_log or args.composed_logs
    ):
        parser.error(
            "--focused requires --reader-logs, --planned-log or --composed-logs"
        )
    log = args.log.read_text()
    if args.reader_logs:
        report = compare_record_plans(
            log, *(p.read_text() for p in args.reader_logs), focused=args.focused
        )
    elif args.composed_logs:
        report = compare_record_plans(
            log,
            args.composed_logs[0].read_text(),
            focused=args.focused,
            unplanned=args.composed_logs[1].read_text(),
        )
    elif args.planned_log:
        report = compare_record_plans(
            log, args.planned_log.read_text(), focused=args.focused
        )
    elif args.shared_capture_log:
        report = compare_record_deltas(
            log, args.shared_capture_log.read_text(), share_captures=True
        )
    elif args.logical_log:
        report = compare_record_deltas(log, args.logical_log.read_text())
    else:
        report = check_schedule(log, require_costs=args.require_costs)
    if args.require_paired_scans:
        require(report.get("paired_scans"), "missing paired scan comparison")
    print(json.dumps(report))
