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

"""Summarize one paired, device-accounted segmented HBC lifecycle run."""

import argparse
import json
from pathlib import Path
from statistics import median


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def worker_cycle(records, windows):
    """Pair first-turn probes by query and window, excluding non-overlaps."""
    if not any(k in ("cycle", "cycle_sample") for k, _ in records):
        return None
    samples = {"defaults": {}, "rows": {}}
    seen = set()
    count = None
    owner = None
    for kind, r in records:
        if kind == "window":
            owner = (r["arm"], int(r["window"]))
        elif kind == "idle":
            owner = None
        elif kind in ("cycle", "cycle_sample"):
            arm = r["arm"]
            require(owner and owner[0] == arm and arm in samples, "invalid cycle owner")
            if kind == "cycle":
                size = int(r["queries"])
                require(
                    owner not in seen and size > 0 and count in (None, size),
                    "invalid cycle",
                )
                count = size
                seen.add(owner)
                offset = None
                last = -1
                continue
            require(owner in seen, "missing cycle")
            query, pos = int(r["query"]), int(r["pos"])
            key = (owner[1], query)
            require(
                0 <= query < count and last < pos < count and key not in samples[arm],
                "invalid cycle position",
            )
            require(offset in (None, (query - pos) % count), "invalid cycle sequence")
            offset = (query - pos) % count
            last = pos
            require(
                int(r["ns"]) > 0
                and min(int(r[f]) for f in ("score_ns", "rerank_ns")) >= 0,
                "invalid cycle duration",
            )
            samples[arm][key] = r
    require(
        seen == {(a, w) for a in samples for w in range(1, windows + 1)},
        "incomplete cycles",
    )
    pairs = sorted(samples["defaults"].keys() & samples["rows"].keys())
    result = {
        "matched": len(pairs),
        "possible": windows * count,
        "same_position": sum(
            samples["defaults"][k]["pos"] == samples["rows"][k]["pos"] for k in pairs
        ),
    }
    # Compare paired differences directly. Differences between two p95s
    # otherwise mix the tail of one query with that of another.
    changes = sorted(
        int(samples["rows"][k]["ns"]) - int(samples["defaults"][k]["ns"]) for k in pairs
    )
    result["paired_change_ms"] = {
        "mean": sum(changes) / len(changes) / 1e6 if changes else None,
        "p95": changes[(95 * len(changes) - 1) // 100] / 1e6
        if len(changes) >= 20
        else None,
        "slower": sum(d > 0 for d in changes),
    }
    result["matched_windows"] = len({w for w, _ in pairs})
    # Only same-position probes have comparable exposure to the first turn.
    # Short cycles cannot support a p95. Preserve gaps and report maxima.
    by_window = [[] for _ in range(windows)]
    for key in pairs:
        baseline, candidate = (samples[a][key] for a in ("defaults", "rows"))
        if baseline["pos"] == candidate["pos"]:
            by_window[key[0] - 1].append((baseline, candidate))
    result["by_window"] = []
    for window, group in enumerate(by_window, 1):
        summary = {"window": window, "paired": len(group)}
        for field in ("ns", "score_ns", "rerank_ns", "cpu_ns", "major"):
            if not group or any("null" in (x[field], y[field]) for x, y in group):
                continue
            differences = [int(y[field]) - int(x[field]) for x, y in group]
            if field == "major":
                summary["major_faults_delta"] = sum(differences)
            else:
                name = "latency" if field == "ns" else field.removesuffix("_ns")
                summary[name + "_mean_delta_ms"] = sum(differences) / len(group) / 1e6
                if field == "ns":
                    summary["max_delta_ms"] = max(differences) / 1e6
                    summary["slower"] = sum(value > 0 for value in differences)
        result["by_window"].append(summary)
    for arm, data in samples.items():
        times = sorted(int(data[k]["ns"]) for k in pairs)
        result[arm] = {
            "observed": len(data),
            "p95_ms": times[(95 * len(times) - 1) // 100] / 1e6
            if len(times) >= 20
            else None,
        }
        positions = {}
        for k in pairs:
            positions.setdefault(int(data[k]["pos"]), []).append(int(data[k]["ns"]))
        # A short worker can finish before the second burst. Keep its first
        # request visible alongside the inclusive latency distribution.
        rest = sorted(
            value for pos, group in positions.items() if pos for value in group
        )
        result[arm]["first_max_ms"] = (
            max(positions[0]) / 1e6 if 0 in positions else None
        )
        result[arm]["subsequent_count"] = len(rest)
        result[arm]["subsequent_p95_ms"] = (
            rest[(95 * len(rest) - 1) // 100] / 1e6 if len(rest) >= 20 else None
        )
        result[arm]["by_position"] = [
            {"pos": pos, "n": len(values), "mean_ms": sum(values) / len(values) / 1e6}
            for pos, values in sorted(positions.items())
        ]
        for field in ("ns", "score_ns", "rerank_ns", "cpu_ns", "major"):
            values = [data[k][field] for k in pairs]
            total = sum(map(int, values)) if values and "null" not in values else None
            if field == "major":
                result[arm]["major_faults"] = total
            else:
                name = "latency" if field == "ns" else field.removesuffix("_ns")
                result[arm][name + "_mean_ms"] = (
                    total / len(values) / 1e6 if total is not None else None
                )
    return result


def matched_idle(records, windows):
    """Pair only positions that overlapped a worker in both layouts."""
    if not any(k in ("pause", "burst") for k, _ in records):
        return None
    pauses = {"defaults": {}, "rows": {}}
    samples = {arm: {} for arm in pauses}
    idle_intervals = set()
    owner = None
    for kind, r in records:
        if kind == "window":
            owner = r["arm"]
            window = int(r["window"])
        elif kind == "idle":
            owner = None
        elif kind in ("pause", "burst"):
            require(owner in pauses and owner == r["arm"], "wrong idle arm")
            if kind == "pause":
                require(
                    window not in pauses[owner] and int(r["ns"]) >= 2500000000,
                    "invalid quiet interval",
                )
                # Legacy logs waited 2 s before the reference and 500 ms
                # before the worker. Never pool these with equal-delay runs.
                interval = int(r.get("each_idle_ns", 0))
                idle_intervals.add(interval)
                require(len(idle_intervals) == 1, "mixed idle schedules")
                if "each_idle_ns" in r:
                    require(
                        interval > 0 and int(r["ns"]) >= 2 * interval,
                        "invalid idle pair",
                    )
                pauses[owner][window] = int(r["ns"])
                continue
            pos = int(r["pos"])
            key = (window, pos)
            require(
                window in pauses[owner] and 0 <= pos < 8 and key not in samples[owner],
                "invalid burst position",
            )
            require(min(int(r["alone_ns"]), int(r["worker_ns"])) > 0, "empty burst")
            samples[owner][key] = r
    expected = set(range(1, windows + 1))
    for by_window in pauses.values():
        require(set(by_window) == expected, "missing quiet interval")
    common = sorted(samples["defaults"].keys() & samples["rows"].keys())
    require({w for w, _ in common} == expected, "no matched worker overlap")

    def describe(rows, mode):
        values = sorted(int(r[mode + "_ns"]) for r in rows)

        def counter(field):
            data = [r[mode + "_" + field] for r in rows]
            return None if "null" in data else sum(map(int, data))

        cpu = counter("cpu")
        n = len(rows)
        return {
            "p95_ms": values[(95 * n - 1) // 100] / 1e6 if n >= 20 else None,
            "mean_ms": sum(values) / n / 1e6,
            "cpu_mean_ms": None if cpu is None else cpu / n / 1e6,
            "major_faults": counter("major"),
        }

    result = {
        "matched": len(common),
        "possible": 8 * windows,
        "each_idle_ns": idle_intervals.pop() or None,
    }
    # Compare the worker penalty on the same (window, query) pairs.
    # Differences of marginal p95s do not measure per-request interference.
    # The legacy delay asymmetry makes that contrast uninterpretable.
    if result["each_idle_ns"] is not None:

        def penalty(arm, key):
            r = samples[arm][key]
            return int(r["worker_ns"]) - int(r["alone_ns"])

        excess = sorted(penalty("rows", k) - penalty("defaults", k) for k in common)
        n = len(excess)
        result["excess_worker_ms"] = {
            "mean": sum(excess) / n / 1e6,
            "p95": excess[(95 * n - 1) // 100] / 1e6 if n >= 20 else None,
            "positive_pairs": sum(x > 0 for x in excess),
        }
    for arm, items in samples.items():
        rows = [items[key] for key in common]
        result[arm] = {
            "observed": len(items),
            "diagnostic_s": sum(pauses[arm].values()) / 1e9,
            "alone": describe(rows, "alone"),
            "worker": describe(rows, "worker"),
            "by_position": [
                {
                    "pos": pos,
                    "samples": len(group),
                    "alone": describe(group, "alone"),
                    "worker": describe(group, "worker"),
                }
                for pos in range(8)
                if (group := [items[key] for key in common if key[1] == pos])
            ],
            "mean_paired_delta_ms": sum(
                int(r["worker_ns"]) - int(r["alone_ns"]) for r in rows
            )
            / len(rows)
            / 1e6,
        }
    return result


def payload_diagnostics(records, windows, enabled):
    """Keep induced faults out of ordinary steady-state qualification."""
    rows = [row for kind, row in records if kind == "payload"]
    require(enabled in ("true", "false"), "unknown payload mode")
    if enabled == "false":
        require(not rows, "undeclared payload diagnostics")
        return None
    require(len(rows) == 8 * windows, "incomplete payload diagnostics")
    result = {}
    shape = None
    for arm in ("defaults", "rows"):
        events = [row for row in rows if row["arm"] == arm]
        require(len(events) == 4 * windows, "missing payload arm")
        result[arm] = []
        for i, row in enumerate(events):
            phase = "published" if i % 4 < 2 else "drained"
            cold = i % 2 == 0
            require(
                int(row["window"]) == 1 + i // 4
                and row["phase"] == phase
                and row["cold"] == str(cold).lower(),
                "wrong payload sample",
            )
            data = {
                k: int(row[k])
                for k in (
                    "probes",
                    "pages",
                    "ns",
                    "max_ns",
                    "load_ns",
                    "major",
                    "reads",
                    "bytes",
                )
            }
            if shape is None:
                shape = (data["pages"], data["probes"])
            require(
                shape == (data["pages"], data["probes"])
                and data["pages"] > 0
                and 0 < data["probes"] <= 8,
                "unmatched payload fixture",
            )
            require(
                min(data.values()) >= 0
                and 0 < data["max_ns"] <= data["ns"]
                and 0 < data["load_ns"] <= data["ns"],
                "invalid payload timing",
            )
            if cold:
                require(
                    min(data["reads"], data["bytes"], data["major"]) > 0,
                    "no verified cold reads",
                )
            result[arm].append(dict(data, window=1 + i // 4, phase=phase, cold=cold))
    return result


def checkpoint_records(log):
    records = []
    for line in log.splitlines():
        # The Zig runner may prepend its test name to the first record.
        if "...checkpoint_fixture " in line:
            line = line.split("...checkpoint_fixture ", 1)[1]
            line = "checkpoint_fixture " + line
        if line.startswith("checkpoint_"):
            kind, *items = line.split()
            records.append(
                (
                    kind.removeprefix("checkpoint_"),
                    dict(x.split("=", 1) for x in items if "=" in x),
                )
            )

    return records


def reopen_cost(probe, phases, probes, reopen_ns):
    """Keep deferred first-search work visible without double charging nested spans."""
    require(
        int(probe["probes"]) == probes
        and 0 < probes <= 8
        and int(probe["ns"]) > 0
        and reopen_ns > 0
        and probe["staged"] in ("true", "false")
        and probe.get("proof", "false") in ("true", "false"),
        "invalid reopened probe",
    )
    result = {"probe": probe}
    counters = ("reads", "writes", "read_bytes", "write_bytes")
    for phase, sample in phases.items():
        require(
            all(sample.get(k, "").isdecimal() for k in counters), "invalid reopen I/O"
        )
        result[phase] = {k: int(sample[k]) for k in counters}
    result["through_first_wave"] = {
        k: sum(result[phase][k] for phase in phases) for k in counters
    }
    result["through_first_wave"]["wall_ns"] = reopen_ns + int(probe["ns"])
    return result


def mixed_checkpoint(log):
    """Isolate the rows arm after the independent cold delta control."""
    require(
        log.count("1 passed; 0 skipped; 0 failed; 0 leaked.") == 1,
        "incomplete mixed trial",
    )
    records = checkpoint_records(log)
    (fixture,) = [r for k, r in records if k == "fixture"]
    (start,) = [i for i, (k, _) in enumerate(records) if k == "rows"]

    def get(record_type, **fields):
        return [
            r
            for k, r in records[start:]
            if k == record_type
            and all(r.get(key) == value for key, value in fields.items())
        ]

    layouts = get("layout", layout="rows")
    cold, readers, evictions = get("cold"), get("reader"), get("evicted")
    dirs = get("component", layout="rows", kind="quantized_directory")
    (order,) = get("order")
    (suffix,) = get("suffix", arm="rows")
    cuts = [int(r["through"]) for r in layouts]
    require(
        len(cuts) == 4
        and cuts == sorted(set(cuts))
        and cuts[-1] == int(fixture["rows"])
        and all(
            [int(r["through"]) for r in rows] == cuts
            for rows in (cold, readers, evictions, dirs)
        ),
        "mixed checkpoint boundaries",
    )
    require(
        all(int(e["pages"]) > 0 and e["segment"] == "0" for e in evictions)
        and all(int(r["entries"]) > 0 for r in dirs)
        and all(int(r["manifests"]) > 0 for r in layouts),
        "missing mixed coverage",
    )
    require(
        int(order["queries"]) > 0
        and int(order["boundaries"]) == len(cuts) + 1
        and len(bytes.fromhex(order["sha256"])) == 32
        and 0 <= int(suffix["recall_hits"]) <= int(suffix["recall_total"])
        and int(suffix["recall_total"]) > 0,
        "missing mixed oracle",
    )
    # Completed checkpoint I/O excludes reopen. Count the extra faults
    # separately so dropping cache warming cannot look like free work.
    restart_log = log.rsplit("checkpoint_cold ", 1)[-1].split(
        "checkpoint_suffix arm=rows ", 1
    )[0]
    (debt,) = [
        dict(item.split("=", 1) for item in line.split()[1:])
        for line in restart_log.splitlines()
        if line.startswith("passage_restart_stage phase=dense_row_debt ")
    ]
    recovery = None
    if (
        get("reopened_search")
        or get("device", arm="rows", phase="reopen")
        or get("device", arm="rows", phase="reopened_search")
    ):
        (probe,) = get("reopened_search")
        phases = {}
        for phase in ("reopen", "reopened_search"):
            (phases[phase],) = get("device", arm="rows", phase=phase)
        recovery = reopen_cost(
            probe, phases, int(order["queries"]), int(suffix["reopen_ns"])
        )
        recovery["combined"] = {
            k: sum(int(r[k]) for r in cold) + value
            for k, value in recovery["through_first_wave"].items()
        }
    return {
        "recovery": recovery,
        "reopen_debt": {
            key: int(debt[key]) for key in ("elapsed_ns", "reads", "bytes")
        },
        "identity": [
            fixture,
            get("rows"),
            evictions,
            dirs,
            order,
            [
                [r[key] for key in ("through", "wal", "written", "manifests")]
                for r in layouts
            ],
            [suffix["recall_hits"], suffix["recall_total"]],
        ],
        "device": {
            key: sum(int(r[key]) for r in cold)
            for key in ("reads", "writes", "read_bytes", "write_bytes", "wall_ns")
        },
        "reader": {
            key: sum(int(r[key]) for r in readers)
            for key in ("blocks_ns", "scan_ns", "debt_ns")
        },
        "reopen_ns": int(suffix["reopen_ns"]),
    }


def row_transition(log):
    """Account for migration and subsequent reopen on the same cold chain."""
    require(
        log.count("1 passed; 0 skipped; 0 failed; 0 leaked.") == 1,
        "incomplete transition",
    )
    records = checkpoint_records(log)

    def select(name, **fields):
        return [
            r
            for kind, r in records
            if kind == name and all(r.get(k) == v for k, v in fields.items())
        ]

    (fixture,) = select("fixture")
    (order,) = select("order")
    (transition,) = select("transition")
    (cold,) = select("cold")
    (reader,) = select("reader")
    (suffix,) = select("suffix", arm="rows")
    evicted = select("evicted")
    layouts = select("layout", layout="rows")
    require(
        [int(r["segment"]) for r in evicted] == list(range(4))
        and all(int(r["pages"]) > 0 for r in evicted),
        "missing classic prefix eviction",
    )
    require(
        len(layouts) == 4
        and all(
            r["through"] == fixture["rows"]
            for r in [*evicted, transition, cold, reader, layouts[-1]]
        )
        and all(
            transition[k] == layouts[-1][k] for k in ("wal", "written", "manifests")
        )
        and reader["debt_ns"] == transition["debt_ns"]
        and int(transition["manifests"]) > 0
        and all(int(x["manifests"]) == 0 for x in layouts[:-1]),
        "invalid row transition",
    )
    require(
        order["boundaries"] == "5"
        and int(order["queries"]) > 0
        and len(bytes.fromhex(order["sha256"])) == 32
        and 0 <= int(suffix["recall_hits"]) <= int(suffix["recall_total"])
        and int(suffix["recall_total"]) > 0,
        "incomplete transition oracle",
    )
    after = log.split("checkpoint_transition ", 1)[1].split(
        "checkpoint_suffix arm=rows ", 1
    )[0]
    (restart,) = [
        dict(kv.split("=", 1) for kv in line.split()[1:])
        for line in after.splitlines()
        if line.startswith("passage_restart_stage phase=dense_row_debt ")
    ]
    return {
        "fixture": fixture,
        "order": order,
        "prefix": int(transition["prefix"]),
        "manifests": int(transition["manifests"]),
        "segments": [(int(r["wal"]), int(r["written"])) for r in layouts],
        "recall": (int(suffix["recall_hits"]), int(suffix["recall_total"])),
        "checkpoint": {
            k: int(cold[k])
            for k in ("wall_ns", "reads", "read_bytes", "writes", "write_bytes")
        },
        "debt_ns": int(reader["debt_ns"]),
        "reopen_ns": int(suffix["reopen_ns"]),
        "reopen_debt": {k: int(restart[k]) for k in ("elapsed_ns", "reads", "bytes")},
    }


def compare_transition(control, candidate):
    require(
        (control["prefix"], candidate["prefix"]) == (0, 4),
        "missing forced rescan or skipped prefix",
    )
    for field in ("fixture", "order", "manifests", "segments", "recall"):
        require(control[field] == candidate[field], "unmatched transition " + field)
    return {
        "lower_" + key: candidate["checkpoint"][key] < control["checkpoint"][key]
        for key in ("reads", "read_bytes", "wall_ns")
    } | {
        "reopen_within_5pct": candidate["reopen_ns"] * 100 < control["reopen_ns"] * 105,
        "no_deferred_reads": all(
            candidate["reopen_debt"][key] <= control["reopen_debt"][key]
            for key in ("reads", "bytes")
        ),
    }


def compare_interruptions(control, dropped, resumed):
    """Same immutable chain and digest, differing only in pressure handling."""
    results = {}
    for name, text in (("drop", dropped), ("resume", resumed)):
        pair = compare_replicas(control, text, planned=True, interrupted=True)
        results["replay"] = pair["replay"]
        trial = pair["planned"]
        # The full reference arm may have its own interruptions.
        parts = text.split("checkpoint_suffix arm=full ")
        require(len(parts) == 2, "missing reference boundary")
        records = checkpoint_records(parts[1])
        (event,) = [r for k, r in records if k == "flatten_interrupt"]
        (advice,) = [r for k, r in records if k == "flatten_advice"]
        (flat,) = [r for k, r in records if k == "flatten"]
        require(
            event["sequence"] == trial["seal"]["through"],
            "wrong interrupted generation",
        )
        for phase, total in (
            ("topology", int(advice["topology_calls"])),
            ("scan", int(flat["scan_plan_calls"])),
        ):
            count = int(event[phase + "_interrupts"])
            recovered = int(event[phase + "_resumed"])
            require(
                count > 0
                and 0 <= recovered <= total - count
                and (recovered > 0) == (name == "resume"),
                "invalid resumption evidence",
            )
        results[name] = dict(trial, interrupt=event)
    return results


def compare_replicas(control, candidate, *, planned=False, interrupted=False):
    """Diagnostic only. Require identical published bytes and ordered hits."""
    treatment = "planned" if planned else "replica"
    runs = {
        "replay": sealed_suffix(control),
        treatment: sealed_suffix(
            candidate, planned=planned, replica=not planned, interrupted=interrupted
        ),
    }
    for field in ("identity", "seal", "patches", "wal_bytes"):
        require(runs["replay"][field] == runs[treatment][field], f"different {field}")
    return runs


def sealed_suffix(
    text, *, planned=False, replica=False, interrupted=False, deferred=True
):
    from hbc_flatten import phase_costs

    run = suffix_costs(text, False, replica=replica)
    records = checkpoint_records(text)
    require(
        any(k == "flatten_interrupt" for k, _ in records) == interrupted,
        "unexpected planner interruption",
    )
    (seal,) = [r for k, r in records if k == "flatten_hash"]
    (flat,) = [r for k, r in records if k == "flatten"]
    cold = [r for k, r in records if k == "cold"][-1]
    require(
        run["suffix_restart_ns"]
        and run["warm_p95_ns"]
        and flat["through"] == seal["through"] == cold["through"]
        and int(seal["bytes"]) == run["stages"][-1]["segment_bytes"]
        and len(bytes.fromhex(seal["sha256"])) == 32
        and (
            int(flat["deferred_patches"]) > 0
            if deferred
            else int(flat["deferred_patches"]) == 0
        ),
        "missing full segment proof",
    )
    result = dict(
        run,
        seal=seal,
        patches=int(flat["deferred_patches"]),
        phases=phase_costs(text, {k: int(v) for k, v in cold.items()}),
    )
    if planned:
        (advice,) = [r for k, r in records if k == "flatten_advice"]
        require(
            advice["through"] == flat["through"]
            and all(int(advice[k + "_calls"]) > 0 for k in ("topology", "directory"))
            and int(flat["scan_plan_calls"]) > 0,
            "incomplete stage plan",
        )
    else:
        require(
            not any(
                int(r[k + "_calls"])
                for tag, r in records
                if tag == "flatten_advice"
                for k in ("topology", "directory")
            )
            and not int(flat.get("scan_plan_calls", 0)),
            "unexpected stage plan",
        )
    if replica:
        (used,) = [r for k, r in records if k == "replica" and int(r["attempts"]) > 0]
        require(
            used["sequence"] == seal["through"]
            and 0
            < int(used["hits"])
            <= int(used["attempts"])
            <= int(flat["deferred_patches"])
            and int(used["encoded"]) > 0,
            "unproven replica use",
        )
        result["reuse"] = used
    return result


def checkpoint_matrix(shipping, delta, full, combined):
    """Verify isolated delta and full planning on the same three-delta chain."""
    runs = {}
    for arm, text, plan_delta, plan_full in (
        ("shipping", shipping, False, False),
        ("checkpoint_plan", delta, True, False),
        ("flatten_stages", full, False, True),
        ("checkpoint_stages", combined, True, True),
    ):
        run = sealed_suffix(text, planned=plan_full, deferred=plan_full)
        records = checkpoint_records(text)
        advice = [r for tag, r in records if tag == "delta_advice"]
        cuts = [
            r["through"]
            for tag, r in records
            if tag == "layout" and r["layout"] == "delta"
        ]
        require([r["through"] for r in advice] == cuts, "incomplete delta evidence")
        for r in advice:
            calls, size = int(r["page_plan_calls"]), int(r["page_plan_bytes"])
            require(
                (0 < calls <= size <= calls * 1024**2)
                if plan_delta
                else calls == size == 0,
                "unexpected delta plan",
            )
        (full_advice,) = [r for tag, r in records if tag == "flatten_advice"]
        require(full_advice["through"] == run["seal"]["through"], "wrong rewrite")
        if runs:
            for key in ("identity", "seal", "wal_bytes"):
                require(run[key] == runs["shipping"][key], "different " + key)
        run["delta_advice"] = advice
        runs[arm] = run
    require(
        runs["flatten_stages"]["patches"] == runs["checkpoint_stages"]["patches"],
        "different deferral",
    )
    return runs


def suffix_costs(log, logical, *, prime=None, replica=False):
    """Bound acceleration savings through the next full rewrite and first searches."""
    require(
        log.count("1 passed; 0 skipped; 0 failed; 0 leaked.") == 1, "incomplete suffix"
    )
    records = checkpoint_records(log)

    def select(tag, **fields):
        return [
            r
            for k, r in records
            if k == tag and all(r.get(f) == v for f, v in fields.items())
        ]

    (fixture,) = select("fixture")
    (order,) = select("order")
    (summary,) = select("suffix", arm="delta")
    (full,) = select("flatten")
    queries = int(order["queries"])
    require(
        queries > 0
        and int(order["boundaries"]) == 5
        and len(bytes.fromhex(order["sha256"])) == 32,
        "missing ranking proof",
    )
    builds = select("cold")
    waves = select("after_publish")
    cuts = [r["through"] for r in builds]
    require(
        len(cuts) == len(waves) == 4
        and list(map(int, cuts)) == sorted(set(map(int, cuts)))
        and cuts[-1] == full["through"] == fixture["rows"]
        and [r["through"] for r in select("layout", layout="delta")] == cuts[:-1],
        "invalid suffix boundaries",
    )
    require(len(select("evicted")) == 10, "incomplete eviction")
    stages = []
    restarts = select("suffix_restart")
    if restarts:
        (restart,) = restarts
        require(
            restart["through"] == cuts[-2]
            and int(restart["ns"]) > 0
            and restart["pending"] == str(logical).lower(),
            "invalid pre-consolidation restart",
        )
    warm = select("suffix_warm")
    reruns = select("device", arm="delta", phase="suffix_warm")
    require(
        (len(warm), len(reruns), len(select("search_evicted")))
        in ((0, 0, 0), (4, 4, 10)),
        "incomplete warm comparison",
    )
    require(bool(select("replica")) == replica, "unexpected replica trial")
    hints = select("suffix_prime")
    triggers = select("suffix_trigger")
    require(len(triggers) == int(prime == "demand"), "unexpected delta trigger")
    if triggers:
        require(
            triggers[0]["through"] == cuts[-2]
            and triggers[0]["kind"] in ("base", "quantized_checkpoint"),
            "invalid delta trigger",
        )
    if prime is None:
        require(not hints, "unexpected primed search")
    else:
        require(
            logical
            and restarts
            and warm
            and prime in ("base", "deltas", "codes", "ranges", "demand", "inputs")
            and len(hints) == 1,
            "missing prime profile",
        )
        hint = hints[0]
        sizes = [
            int(r["bytes"])
            for r in select("search_evicted", through=cuts[-2])
            if (r["segment"] == "0") == (prime == "base")
        ]
        chunk = 1 << 20
        require(
            hint["through"] == cuts[-2]
            and hint["mode"] == prime
            and sizes
            and min(sizes) > 0,
            "invalid primed range",
        )
        calls, charged = int(hint["calls"]), int(hint["bytes"])
        if prime == "inputs":
            # An unaligned 256 KiB input can span 65 pages.
            require(
                calls > 0
                and charged % 4096 == 0
                and 8192 * calls
                <= charged
                <= min((256 * 1024 + 4096) * calls, 4 * chunk),
                "invalid input hints",
            )
        elif prime in ("codes", "ranges", "demand"):
            # Linux arm64 benchmark VM uses 4 KiB pages. The planner accounts
            # for page-rounded hints and skips single-page spans.
            require(
                0 < int(hint["leaves"]) <= 1024
                and 0 < calls <= int(hint["spans"]) <= 32768
                and charged % 4096 == 0
                and 8192 * calls <= charged <= min(chunk * calls, 4 * chunk)
                and charged <= sum(((v + 4095) // 4096) * 4096 for v in sizes),
                "invalid planned ranges",
            )
        else:
            require(
                charged == sum(sizes) <= 32 * chunk
                and calls == sum((size + chunk - 1) // chunk for size in sizes),
                "invalid whole-file hints",
            )
    for i, (build, wave) in enumerate(zip(builds, waves, strict=True)):
        cut = cuts[i]
        last = i == 3
        require(
            wave["through"] == cut
            and int(wave["queries"]) == queries
            and wave["collapsed"] == str(last).lower()
            and wave["logical_only"] == str(logical and not last).lower(),
            "unmatched search wave",
        )
        evicted = select("evicted", through=cut)
        require(
            [int(r["segment"]) for r in evicted] == list(range(i + 1))
            and all(int(r["pages"]) > 0 for r in evicted),
            "incomplete eviction",
        )
        layout = full if last else select("layout", layout="delta", through=cut)[0]
        size = int(layout["written"])
        require(
            size > 0
            and int(build["wall_ns"])
            == int(layout["build_ns"]) + int(layout["publish_ns"]),
            "unbalanced checkpoint",
        )
        if not last:
            parts = select("component", layout="delta", through=cut)
            require(
                sum(int(r["bytes"]) for r in parts) == size
                and any(
                    r["kind"] == "quantized_directory" and int(r["bytes"]) > 0
                    for r in parts
                )
                != logical,
                "unproven acceleration layout",
            )
        if warm:
            retired = select("search_evicted", through=cut)
            require(
                [int(r["segment"]) for r in retired]
                == list(range(1 if last else i + 2))
                and all(int(r["pages"]) > 0 for r in retired),
                "incomplete post-publication eviction",
            )
            require(
                warm[i]["through"] == cut
                and int(warm[i]["queries"]) == 4 * queries
                and int(warm[i]["p95_ns"]) > 0,
                "invalid warm sample",
            )
        stage = {
            "segment_bytes": size,
            "checkpoint_write_bytes": int(build["write_bytes"]),
            "checkpoint_ns": int(build["wall_ns"]),
            "checkpoint_reads": int(build["reads"]),
            "checkpoint_read_bytes": int(build["read_bytes"]),
            "search_ns": int(wave["ns"]),
            "search_reads": int(wave["reads"]),
            "search_read_bytes": int(wave["read_bytes"]),
        }
        if warm:
            stage.update(
                warm_reads=int(reruns[i]["reads"]),
                warm_read_bytes=int(reruns[i]["read_bytes"]),
            )
        require(
            min(stage.values()) >= 0
            and min(stage["search_ns"], stage["checkpoint_ns"]) > 0,
            "invalid phase measurements",
        )
        stages.append(stage)
    full_hash = None
    if seals := select("flatten_hash"):
        (seal,) = seals
        require(
            seal["through"] == cuts[-1]
            and int(seal["bytes"]) == stages[-1]["segment_bytes"]
            and len(bytes.fromhex(seal["sha256"])) == 32,
            "invalid full segment digest",
        )
        full_hash = seal["sha256"]
    restart_cost = None
    if cold := select("cold_restart"):
        (record,) = cold
        require(
            warm and restarts and record["through"] == cuts[-2],
            "misplaced cold restart",
        )
        restart_cost = {
            key: int(record[key])
            for key in ("ns", "reads", "read_bytes", "writes", "write_bytes")
        }
        require(
            restart_cost["ns"] >= int(restart["ns"])
            and 0 < restart_cost["reads"] <= restart_cost["read_bytes"]
            and 0 <= restart_cost["writes"] <= restart_cost["write_bytes"],
            "invalid cold restart",
        )
        wave = stages[-2]
        restart_cost["through_first_wave"] = {
            key: restart_cost[key] + wave["search_" + key]
            for key in ("ns", "reads", "read_bytes")
        }
    totals = {field: sum(r[field] for r in stages) for field in stages[0]}
    require(
        totals["segment_bytes"] == int(summary["written"])
        and totals["checkpoint_ns"]
        == int(summary["build_ns"]) + int(summary["publish_ns"]),
        "unbalanced suffix",
    )
    require(
        0 <= int(summary["recall_hits"]) <= int(summary["recall_total"])
        and int(summary["recall_total"]) > 0,
        "invalid recall",
    )
    return {
        "identity": [
            fixture,
            order,
            cuts,
            summary["recall_hits"],
            summary["recall_total"],
            bool(warm),
            bool(restarts),
            bool(restart_cost),
            full_hash,
        ],
        "cold_restart": restart_cost,
        "suffix_restart_ns": int(restart["ns"]) if restarts else None,
        "prime": hints[0] if hints else None,
        "trigger": triggers[0] if triggers else None,
        "warm_p95_ns": [int(r["p95_ns"]) for r in warm],
        "totals": totals,
        "stages": stages,
        "wal_bytes": int(summary["wal"]),
        "apply_ns": int(summary["apply_ns"]),
        "reopen_ns": int(summary["reopen_ns"]),
    }


def cold_chain(log):
    """Validate four classic deltas on a cold, growing immutable chain."""
    require(
        log.count("1 passed; 0 skipped; 0 failed; 0 leaked.") == 1, "incomplete chain"
    )
    records = checkpoint_records(log)

    def select(name, **fields):
        return [
            r
            for k, r in records
            if k == name and all(r.get(f) == v for f, v in fields.items())
        ]

    (fixture,) = select("fixture")
    (order,) = select("order")
    require(
        int(order["boundaries"]) == 5
        and int(order["queries"]) > 0
        and len(bytes.fromhex(order["sha256"])) == 32,
        "missing order proof",
    )
    # The fixture also builds a native row arm. Ignore its hints, even
    # when it publishes at the same source sequences.
    hints = {}
    active = None
    for kind, r in records:
        if kind == "apply":
            active = r["through"] if r["arm"] == "delta" else None
        if kind == "prime" and active is not None:
            require(
                active == r["through"] and active not in hints,
                "misattributed delta hint",
            )
            count, size = int(r["calls"]), int(r["bytes"])
            require(
                count == size == 0 or 0 < count <= size <= count * 256 * 1024,
                "invalid delta hints",
            )
            planned = int(r.get("grouped", 0))
            require(planned >= 0, "negative grouped entry count")
            hints[active] = (count, size, planned)
    layouts = select("layout", layout="delta")
    require(
        len(layouts) == len(select("cold")) == 4
        and len(select("chain")) == 16
        and len(select("evicted")) == 10,
        "incomplete four-delta profile",
    )
    phases = ("patch", "scan_and_seal", "readers", "publish")
    fields = ("reads", "read_bytes", "writes", "write_bytes")
    totals = {stage: dict.fromkeys(fields, 0) for stage in phases}
    boundaries = []
    wall = 0
    for n, layout in enumerate(layouts, 1):
        cut = layout["through"]
        boundaries.append(int(cut))
        evicted = select("evicted", through=cut)
        require(
            [int(r["segment"]) for r in evicted] == list(range(n))
            and all(int(r["pages"]) > 0 for r in evicted),
            "incomplete eviction",
        )
        (cold,) = select("cold", through=cut)
        require(
            int(cold["wall_ns"]) > 0
            and int(cold["reads"]) > 0
            and int(cold["read_bytes"]) > 0,
            "no measured cold reads",
        )
        wall += int(cold["wall_ns"])
        intervals = select("chain", through=cut)
        require(tuple(r["phase"] for r in intervals) == phases, "missing phase")
        for key in fields:
            values = [int(r[key]) for r in intervals]
            require(
                min(values) >= 0 and sum(values) == int(cold[key]),
                "phase accounting mismatch",
            )
            for i, stage in enumerate(phases):
                totals[stage][key] += values[i]
    require(
        boundaries == sorted(set(boundaries))
        and boundaries[-1] == int(fixture["rows"]),
        "wrong chain boundaries",
    )
    return {
        "fixture": fixture,
        "order": order,
        "boundaries": boundaries,
        "phases": totals,
        "hint_calls": sum(pair[0] for pair in hints.values()),
        "hint_bytes": sum(pair[1] for pair in hints.values()),
        "planned_neighbors": sum(pair[2] for pair in hints.values()),
        "wal_by_cut": [int(row.get("wal", 0)) for row in layouts],
        "direct_by_cut": [int(row.get("direct_node_bytes", 0)) for row in layouts],
        "segment_by_cut": [int(row["written"]) for row in layouts],
        "node_lookup_ns": sum(int(row.get("node_lookup_ns", 0)) for row in layouts),
        "quantized_lookup_ns": sum(
            int(row.get("quantized_lookup_ns", 0)) for row in layouts
        ),
        "recall": [
            (int(r["recall_hits"]), int(r["recall_total"]))
            for r in select("suffix", arm="delta")
        ],
        "wall_ns": wall,
        "segment_bytes": sum(int(row["written"]) for row in layouts),
    }


def member_chain(log):
    """Reconcile membership work with four actual checkpoint and reopen windows."""
    result = cold_chain(log)
    records = checkpoint_records(log)
    members = [r for k, r in records if k == "members"]
    require(
        [int(r["through"]) for r in members] == result["boundaries"],
        "missing membership boundary",
    )
    require(
        all(
            0 <= int(r["hints"]) <= int(r["checked"])
            and int(r["discovery_ns"]) >= 0
            and int(r["padding_bytes"]) >= 0
            for r in members
        ),
        "invalid membership accounting",
    )
    require(len({r["tight"] for r in members}) == 1, "changed retention budget")
    layouts = [r for k, r in records if k == "layout" and r["layout"] == "delta"]
    require(
        all(int(r["scan_edge_bytes"]) >= 0 for r in layouts), "invalid retained bytes"
    )
    require(all(w > 0 for w in result["wal_by_cut"]), "missing WAL")
    (recall,) = result["recall"]
    require(0 <= recall[0] <= recall[1] and recall[1] > 0, "invalid recall")
    (suffix,) = [r for k, r in records if k == "suffix" and r["arm"] == "delta"]
    require(
        int(suffix["written"]) == result["segment_bytes"]
        and int(suffix["wal"]) == sum(result["wal_by_cut"]),
        "incorrect suffix totals",
    )
    result.update(
        tight=members[0]["tight"],
        checked_by_cut=[int(r["checked"]) for r in members],
        member_hits=sum(int(r["hints"]) for r in members),
        discovery_ns=sum(int(r["discovery_ns"]) for r in members),
        padding_by_cut=[int(r["padding_bytes"]) for r in members],
        scan_edges_by_cut=[int(r["scan_edge_bytes"]) for r in layouts],
        checkpoint_reads=sum(r["reads"] for r in result["phases"].values()),
        reopen_ns=int(suffix["reopen_ns"]),
    )
    for phase in ("reopen", "reopened_search"):
        (io,) = [
            r
            for k, r in records
            if k == "device" and r["arm"] == "delta" and r["phase"] == phase
        ]
        result[phase] = {
            field: int(io[field])
            for field in ("reads", "read_bytes", "writes", "write_bytes")
        }
        require(min(result[phase].values()) >= 0, "negative recovery counter")
    return result


def compare_members(base, paired, hinted):
    for name in (
        "fixture",
        "order",
        "boundaries",
        "wal_by_cut",
        "recall",
        "tight",
        "checked_by_cut",
    ):
        require(
            base[name] == paired[name] == hinted[name],
            "unmatched membership trial " + name,
        )
    require(
        not any(base["scan_edges_by_cut"]) and not any(base["padding_by_cut"]),
        "expected ordinary layout",
    )
    require(
        any(paired["scan_edges_by_cut"])
        and paired["scan_edges_by_cut"] == hinted["scan_edges_by_cut"],
        "unmatched retained scan bytes",
    )
    require(
        any(paired["padding_by_cut"])
        and paired["padding_by_cut"] == hinted["padding_by_cut"],
        "unmatched paired placement",
    )
    require(
        not base["member_hits"]
        and not paired["member_hits"]
        and hinted["member_hits"] > 0,
        "missing membership treatment",
    )
    require(
        paired["segment_by_cut"] == hinted["segment_by_cut"]
        and len(base["segment_by_cut"])
        == len(paired["padding_by_cut"])
        == len(paired["segment_by_cut"])
        == 4
        and all(
            paired["segment_by_cut"][i] - base["segment_by_cut"][i] == pad
            for i, pad in enumerate(paired["padding_by_cut"])
        ),
        "unexpected storage change",
    )
    return {"diagnostic_only": True, "base": base, "paired": paired, "hinted": hinted}


def compare_node_budget(control, candidate, *, grouped=True):
    for field in ("fixture", "boundaries", "order", "wal_by_cut", "recall"):
        require(control[field] == candidate[field], "unmatched node trial " + field)
    require(
        len(candidate["recall"]) == 1
        and 0 <= candidate["recall"][0][0] <= candidate["recall"][0][1]
        and candidate["recall"][0][1] > 0,
        "missing exhaustive recall",
    )
    require(
        not any(control["direct_by_cut"]) and any(candidate["direct_by_cut"]),
        "missing direct node treatment",
    )
    if grouped:
        require(
            all(
                r["hint_calls"] > 0 and r["planned_neighbors"] > 0
                for r in (control, candidate)
            ),
            "missing grouped control",
        )
    else:
        require(
            all(
                r["hint_calls"] == r["planned_neighbors"] == 0
                for r in (control, candidate)
            ),
            "unexpected delta read hints",
        )
    for side in (control, candidate):
        require(
            all(
                len(side[key]) == 4
                for key in ("wal_by_cut", "direct_by_cut", "segment_by_cut")
            ),
            "missing checkpoint boundary",
        )
    for i, wal in enumerate(candidate["wal_by_cut"]):
        charge = candidate["direct_by_cut"][i]
        previous = control["segment_by_cut"][i]
        current = candidate["segment_by_cut"][i]
        require(
            wal > 0 and 0 <= charge <= min(64 * 1024 * 1024, wal // 16),
            "invalid node charge",
        )
        require(
            previous > 0 and current > 0,
            "missing segment size",
        )

    def total(r, metric):
        return sum(s[metric] for s in r["phases"].values())

    return {
        "lower_physical_reads": total(candidate, "reads") < total(control, "reads"),
        "lower_wall_time": candidate["wall_ns"] < control["wall_ns"],
        "lower_node_lookup": 0
        < candidate["node_lookup_ns"]
        < control["node_lookup_ns"],
        "segment_growth_below_5pct": candidate["segment_bytes"]
        < control["segment_bytes"] * 1.05,
        "device_bytes_non_increasing": total(candidate, "read_bytes")
        <= total(control, "read_bytes"),
    }


def isolated_node_trials(logs):
    """Compare two matched cold pairs, reversing execution order on repeat."""
    require(len(logs) == 4, "expected four node trials")
    runs = []
    for log in logs:
        run = member_chain(log)
        layouts = [
            r
            for k, r in checkpoint_records(log)
            if k == "layout" and r["layout"] == "delta"
        ]
        require(
            all(row.get("direct_node_bytes", "").isdecimal() for row in layouts),
            "missing node accounting",
        )
        run["checkpoint_read_bytes"] = sum(
            s["read_bytes"] for s in run["phases"].values()
        )
        run["checkpoint_write_bytes"] = sum(
            s["write_bytes"] for s in run["phases"].values()
        )
        runs.append(run)
    control, candidate, repeated, baseline = runs
    pairs = [
        compare_node_budget(control, candidate, grouped=False),
        compare_node_budget(baseline, repeated, grouped=False),
    ]
    for key in ("fixture", "boundaries", "order", "wal_by_cut", "recall"):
        require(control[key] == baseline[key], "changed repeat " + key)
    separation = {
        key: max(candidate[key], repeated[key]) < min(control[key], baseline[key])
        for key in ("checkpoint_reads", "wall_ns", "checkpoint_read_bytes")
    }
    return {"runs": runs, "pairs": pairs, "both_beat_both": separation}


def thread_costs(records, arm, applied):
    """Linux submitting threads only. Overlapping probe phases are not additive."""
    if not any(k in ("thread", "probe_io") for k, _ in records):
        return None
    charges = ("read_bytes", "write_bytes", "major")
    cuts = [int(row["through"]) for row in applied]
    phases = ("capture", "mutation", "persist")
    operations = {phase: [] for phase in (*phases, "worker")}
    probes = {}
    expected = {}
    for kind, row in records:
        if kind not in ("thread", "probe_io", "search") or row.get("arm") != arm:
            continue
        phase = row["phase"]
        if kind == "search":
            if int(row["probes"]) > 0:
                expected.setdefault(phase, []).append(int(row["probes"]))
            continue
        fields = charges + (("through", "cpu_ns") if kind == "thread" else ("probes",))
        require(
            all(row.get(k, "").isdecimal() for k in fields), "invalid thread counters"
        )
        sample = {k: int(row[k]) for k in fields}
        require(
            not (sample["read_bytes"] % 512 or sample["write_bytes"] % 512),
            "invalid thread units",
        )
        if kind == "thread":
            require(
                phase in operations and 0 < sample["through"] <= cuts[-1],
                "invalid thread boundary",
            )
            operations[phase].append(sample)
        else:
            probes.setdefault(phase, []).append(sample)
    for phase in phases:
        require(
            [r["through"] for r in operations[phase]] == cuts,
            "missing apply thread samples",
        )
    require(
        {phase: [r["probes"] for r in samples] for phase, samples in probes.items()}
        == expected,
        "incomplete search thread samples",
    )
    # The caller can publish synchronously. An absent worker observation
    # supplies no attribution, even if the device shows traffic.
    return {
        "apply": {k: operations[k] for k in phases},
        "observed_workers": operations["worker"] or None,
        "search": probes,
    }


def summarize(log, *, payload_only=False):
    require(
        "1 passed; 0 skipped; 0 failed; 0 leaked." in log
        or "SteadySearchRegression" in log
        or "IngestThroughputRegression" in log,
        "incomplete lifecycle run",
    )
    records = checkpoint_records(log)

    def get(kind, arm=None, phase=None, count=1):
        result = [
            r
            for name, r in records
            if name == kind
            and (arm is None or r.get("arm") == arm)
            and (phase is None or r.get("phase") == phase)
        ]
        require(
            len(result) == count, f"expected {count} {kind} records for {arm} {phase}"
        )
        return result

    # Turn records precede the owning idle summary, even in reverse order.
    # Check totals so partial traces cannot establish full-rewrite coverage.
    measure_reopen = any(
        kind == "reopened_search"
        or (kind == "device" and row.get("phase") in ("reopen", "reopened_search"))
        for kind, row in records
    )
    drains = {"defaults": [], "rows": []}
    reader_costs = {arm: [] for arm in drains}
    counters = ("captured_costs", "resolved_costs", "reader_scan_ns")
    traced = any(k == "idle_turn" and any(f in r for f in counters) for k, r in records)
    pacing = any(k == "idle_turn" and "pacing_wait_ns" in r for k, r in records)
    pauses = {arm: [] for arm in drains}
    admission_pauses = {arm: [] for arm in drains}
    pending = []
    owner = None
    if any(k == "idle_turn" for k, _ in records):
        for kind, row in records:
            if kind == "idle_turn":
                require(
                    owner is not None
                    and row["kind"] in ("full", "delta", "compact_deltas")
                    and int(row["written"]) > 0,
                    "invalid checkpoint turn",
                )
                if traced:
                    require(
                        all(row.get(k, "").isdecimal() for k in counters[:2])
                        and (
                            row.get("reader_scan_ns") == "null"
                            or row.get("reader_scan_ns", "").isdecimal()
                        ),
                        "incomplete reader cost counters",
                    )
                    reader_costs[owner].append(
                        {
                            "window": len(drains[owner]) + 1,
                            "kind": row["kind"],
                            **{
                                k: int(row[k]) if row[k] != "null" else None
                                for k in counters
                            },
                        }
                    )
                pending.append(row)
            elif kind == "idle":
                require(owner == row["arm"], "wrong drain owner")
                owner = None
                require(
                    len(pending) == int(row["turns"])
                    and sum(int(t["written"]) for t in pending) == int(row["written"]),
                    "incomplete turn accounting",
                )
                if pacing:
                    require(
                        all(t.get("pacing_wait_ns", "").isdecimal() for t in pending),
                        "missing pacing counters",
                    )
                    pause = sum(int(t["pacing_wait_ns"]) for t in pending)
                    require(pause <= int(row["worker_ns"]), "invalid worker pause")
                    require(
                        all(
                            t.get("admission_pause_ns", "").isdecimal() for t in pending
                        ),
                        "missing admission counters",
                    )
                    admission_pauses[row["arm"]].append(
                        sum(int(t["admission_pause_ns"]) for t in pending)
                    )
                    pauses[row["arm"]].append(pause)
                drains[row["arm"]].append([t["kind"] for t in pending])
                pending.clear()
            elif kind == "window":
                require(owner is None and not pending, "unassigned turns")
                owner = row["arm"]
                require(
                    owner in drains and int(row["window"]) == len(drains[owner]) + 1,
                    "wrong turn window",
                )
        require(owner is None and not pending, "unassigned turns")
    gate = get("gate")[0]
    require(gate["ordered"] == "true", "ranking mismatch")
    n = sum(k == "window_gate" for k, _ in records)
    require(n > 0, "missing windows")
    windows = get("window_gate", count=n)
    require(
        [int(w["window"]) for w in windows] == list(range(1, n + 1)), "window sequence"
    )
    modes = [r["mode"] for kind, r in records if kind == "loader"]
    require(
        len(modes) <= 1 and all(m in ("distance", "scalar", "batch") for m in modes),
        "unknown loader",
    )
    result = {"loader": modes[0] if modes else "unreported"}
    if any(k == "idle_poll" for k, _ in records):
        require(get("idle_poll")[0] == {"ms": "50"}, "unknown idle polling interval")
        result["diagnostic_poll_ms"] = 50
    if any(k == "lifecycle" for k, _ in records):
        config = get("lifecycle")[0].copy()
        order = config.pop("rows_first")
        require(order in ("true", "false"), "unknown arm order")
        first = next(r["arm"] for k, r in records if k == "window")
        require(first == ("rows" if order == "true" else "defaults"), "wrong arm order")
        result["first_arm"] = first
        if any(k == "request" for k, _ in records):
            request = get("request")[0]
            require(
                "pinned" in request
                and all(v in ("true", "false") for v in request.values()),
                "invalid request profile",
            )
            config["request"] = request
            if request.get("foreground") == "true":
                require(pacing, "missing foreground pacing trace")
        if any(k == "refine_mask" for k, _ in records):
            require(
                get("refine_mask")[0] == {"enabled": "true"}
                and config.get("calibration") == "false",
                "invalid refinement profile",
            )
            config["refine_mask"] = True
        result["configuration"] = config
        if any(k == "fixture" for k, _ in records):
            result["fixture"] = get("fixture")[0]
    if any(kind == "policy" for kind, _ in records):
        policy = get("policy")[0]
        require(
            policy and all(v in ("true", "false") for v in policy.values()),
            "invalid checkpoint policy",
        )
        result["configuration"]["checkpoint_policy"] = policy
    # The initial publication can resolve chunks before a delta turn.
    # Only count lookups in measured row windows with a full rewrite.
    lookups = []
    active_window = None
    for kind, r in records:
        if kind == "window":
            active_window = int(r["window"]) if r["arm"] == "rows" else None
        elif kind == "idle":
            active_window = None
        elif kind == "row_lookup":
            require(active_window is not None, "unassigned checkpoint lookup")
            if (
                active_window <= len(drains["rows"])
                and "full" in drains["rows"][active_window - 1]
            ):
                lookups.append(r)
    if lookups:
        require(
            result.get("configuration", {})
            .get("checkpoint_policy", {})
            .get("row_lookup")
            == "true",
            "unrequested checkpoint lookup",
        )
        for item in lookups:
            require(
                int(item["leaves"]) > 0
                and int(item["hits"]) >= 0
                and int(item["base_reads"]) >= 0,
                "invalid checkpoint lookup",
            )
        result["row_lookup"] = {
            k: sum(int(r[k]) for r in lookups) for k in ("leaves", "hits", "base_reads")
        }
    if any(kind == "order" for kind, _ in records):
        order_trace = get("order")[0]
        digest = order_trace["sha256"]
        require(
            0 < int(order_trace["queries"]) <= 8
            and int(order_trace["boundaries"]) == n * 4 + 1
            and len(digest) == 64
            and all(c in "0123456789abcdef" for c in digest),
            "incomplete ranking trace",
        )
        result["ranking_trace"] = order_trace
    result["payload"] = payload_diagnostics(
        records, n, result.get("configuration", {}).get("disk_payload", "false")
    )
    if payload_only:
        require(result["payload"] is not None, "no payload diagnostic")
        require(result["loader"] == "distance", "wrong payload loader")
        require(result.get("fixture"), "missing payload fixture")
        for arm in ("defaults", "rows"):
            require(
                get("recovery", arm)[0]["ordered"] == "true",
                "payload recovery mismatch",
            )
        # A short drain may finish in fewer than 20 queries. Keep these
        # diagnostics separate from the timed lifecycle acceptance path.
        result["diagnostic_only"] = True
        result["ordered"] = True
        return result
    sustained = [
        r["arm"] for k, r in records if k == "wait_load" and r.get("sustained") == "1"
    ]
    require(
        not sustained or sorted(sustained) == ["defaults"] * n + ["rows"] * n,
        "inconsistent drain load",
    )
    result["sustained_drain"] = bool(sustained)
    result["worker_cycle"] = worker_cycle(records, n)
    if result["worker_cycle"] is not None and "configuration" in result:
        # An older dispatch schedule can still be inspected independently.
        # Never pair it with a cursor-aligned run.
        result["configuration"]["worker_cycle_queries"] = (
            result["worker_cycle"]["possible"] // n
        )
    result["matched_idle"] = matched_idle(records, n)
    require(not sustained or result["matched_idle"] is None, "mixed traffic modes")
    for arm in ("defaults", "rows"):
        cumulative = get("cumulative", arm, count=n)
        require(
            [int(r["window"]) for r in cumulative] == list(range(1, n + 1)),
            "incomplete cumulative data",
        )
        recovery = get("recovery", arm)[0]
        worker = get("search", arm, "building_all")[0]
        inserted = int(cumulative[-1]["inserts"])
        through = [int(r["through"]) for r in get("window", arm, count=n)]
        base = through[-1] - inserted
        require(
            base > 0
            and all(
                t - base == int(cumulative[i]["inserts"]) for i, t in enumerate(through)
            ),
            "wrong searchable boundary",
        )
        applied = get("apply", arm, count=4 * n + 1)
        stages = []
        if any(kind == "apply_stage" for kind, _ in records):
            timings = ("capture_ns", "mutate_ns", "persist_ns")
            fetches = ("caller_fetches", "reader_fetches", "other_fetches")
            cumulative_ns = 0
            for j, (stage, batch) in enumerate(
                zip(get("apply_stage", arm, count=len(applied)), applied)
            ):
                fields = timings + fetches + ("through", "reader_queries")
                require(
                    all(stage.get(k, "").isdecimal() for k in fields),
                    "invalid apply counters",
                )
                sample = {k: int(stage[k]) for k in fields}
                require(
                    stage["through"] == batch["through"]
                    and sum(sample[k] for k in timings) == int(batch["ns"])
                    and sum(sample[k] for k in fetches)
                    == int(batch["external_fetches"])
                    and (
                        sample["reader_queries"] > 0
                        if j
                        else sample["reader_queries"] == sample["reader_fetches"] == 0
                    ),
                    "inconsistent apply accounting",
                )
                if j:
                    stages.append(sample)
                    cumulative_ns += int(batch["ns"])
                    if j % 4 == 0:
                        require(
                            cumulative_ns == int(cumulative[j // 4 - 1]["apply_ns"]),
                            "wrong cumulative apply duration",
                        )
        require(
            [int(r["through"]) for r in applied[::4]] == [base, *through]
            and all(int(r["searchable"]) == int(r["through"]) for r in applied),
            "unsearchable suffix",
        )
        require(
            int(worker["overlap_ns"]) > 0 and int(worker["probes"]) >= 20,
            "insufficient worker overlap",
        )

        require(
            recovery["ordered"] == "true" and int(recovery["inserted"]) == inserted,
            "recovery mismatch",
        )
        require(
            all(int(r["overlap_ns"]) > 0 for r in get("search", arm, "ingest", n)),
            "missing ingestion overlap",
        )
        loaded = get("fragmentation", arm, "loaded", n)
        drained = get("fragmentation", arm, "drained", n)
        require(
            all(int(r["debt_leaves"]) == int(r["chunks"]) == 0 for r in drained),
            "residual debt",
        )
        idle = get("idle", arm, count=n)

        def total(rows, k):
            return sum(int(r[k]) for r in rows)

        wal = total(drained, "wal")
        logical = int(cumulative[-1]["logical_bytes"])
        require(
            wal > 0 and wal + total(drained, "written") == logical,
            "checkpoint byte mismatch",
        )
        require(
            inserted > 0
            and int(cumulative[-1]["apply_ns"]) > 0
            and int(recovery["recall_total"]) > 0,
            "empty measurements",
        )
        devices = {
            p: get("device", arm, p, n)
            for p in ("ingest", "published", "drain", "steady")
        }

        require(
            all(
                row.get(field, "").isdecimal()
                for phase in devices.values()
                for row in phase
                for field in ("reads", "writes", "read_bytes", "write_bytes")
            ),
            "invalid device counters",
        )

        def search(p, count=1, arm=arm):
            probes = get("search", arm, p, count)
            for r in probes:
                require(
                    int(r["probes"]) >= 20
                    and r["p95_ns"] != "null"
                    and int(r["p95_ns"]) > 0,
                    f"insufficient {arm} {p} samples",
                )
            return [int(r["p95_ns"]) / 1e6 for r in probes]

        # Keep the full rewrite visible even if earlier, smaller delta turns
        # dominate the pooled worker distribution. Older logs only had a pool.
        builds = []
        if any(k == "search" and r.get("phase") == "building" for k, r in records):
            builds = get("search", arm, "building", n)
            # The pooled distribution also includes probes that overlapped
            # checkpoint work before the final drain.
            outside = int(worker["probes"]) - total(builds, "probes")
            require(outside >= 0, "worker probe mismatch")
        costs = []
        prior_rows = prior_ns = prior_bytes = 0
        for i, sample in enumerate(cumulative):
            rows = int(sample["inserts"]) - prior_rows
            elapsed = int(sample["apply_ns"]) - prior_ns
            written = int(sample["logical_bytes"]) - prior_bytes
            wal_bytes = int(drained[i]["wal"])
            require(
                rows > 0
                and elapsed > 0
                and wal_bytes > 0
                and written == wal_bytes + int(drained[i]["written"]),
                "invalid window accounting",
            )
            prior_rows += rows
            prior_ns += elapsed
            prior_bytes += written
            cost = {
                "window": i + 1,
                "through": through[i],
                "turns": drains[arm][i] if drains[arm] else None,
                "debt_leaves": int(loaded[i]["debt_leaves"]),
                "chunks": int(loaded[i]["chunks"]),
                "apply_rows_s": rows * 1e9 / elapsed,
                "work_ms": int(idle[i]["work_ns"]) / 1e6,
                "pacing_wait_ms": pauses[arm][i] / 1e6 if pacing else None,
                "admission_pause_ms": admission_pauses[arm][i] / 1e6
                if pacing
                else None,
                "wait_ms": int(idle[i]["wait_ns"]) / 1e6,
                "logical_bytes_per_wal_byte": written / wal_bytes,
                "device": {
                    phase: {
                        k: int(trace[i][k])
                        for k in ("reads", "writes", "read_bytes", "write_bytes")
                    }
                    for phase, trace in devices.items()
                },
            }
            if builds:
                build = builds[i]
                count = int(build["probes"])
                percentile = build["p95_ns"]
                require(
                    count >= 0
                    and (
                        percentile == "null"
                        if count < 20
                        else 0 < int(percentile) <= int(build["max_ns"])
                    ),
                    "invalid worker percentile",
                )
                cost.update(
                    worker_probes=count,
                    worker_p95_ms=None if count < 20 else int(percentile) / 1e6,
                    worker_max_ms=int(build["max_ns"]) / 1e6 if count else None,
                )
            costs.append(cost)

        apply_ns = int(cumulative[-1]["apply_ns"])
        work_ns = total(idle, "work_ns")
        wait_ns = total(idle, "wait_ns")
        require(
            all(int(r["work_ns"]) >= 0 and int(r["wait_ns"]) >= 0 for r in idle),
            "negative drain duration",
        )

        def mean_ms(sample):
            probes = int(sample["probes"])
            require(probes >= 20, "insufficient stage timing samples")
            return {
                k.removesuffix("_ns"): int(sample[k]) / probes / 1e6
                for k in ("lookup_ns", "score_ns", "rerank_ns", "vector_load_ns")
            }

        result[arm] = {
            "apply_ns": apply_ns,
            "apply_and_drain_ns": apply_ns + work_ns + wait_ns,
            "apply_and_work_rows_s": inserted * 1e9 / (apply_ns + work_ns),
            "apply_and_drain_rows_s": inserted * 1e9 / (apply_ns + work_ns + wait_ns),
            "first_wave_max_ms": {
                phase: [int(r["max_ns"]) / 1e6 for r in get("search", arm, phase, n)]
                for phase in ("published_first", "drained_first")
            },
            "age_wait_max_ms": max(
                (
                    int(r["max_ns"]) / 1e6
                    for kind, r in records
                    if kind == "search"
                    and r.get("arm") == arm
                    and r.get("phase") == "age_wait"
                ),
                default=None,
            ),
            "reopened_mean_ms": mean_ms(get("search", arm, "interleaved")[0]),
            "worker_mean_ms": mean_ms(worker),
            "window_mean_ms": {
                phase: [mean_ms(sample) for sample in get("search", arm, phase, n)]
                for phase in ("ingest", "published_warm", "drained_warm")
            },
            "worker_max_ms": int(worker["max_ns"]) / 1e6,
            "publish_s": total(idle, "publish_ns") / 1e9,
            "handoff_wait_s": total(idle, "handoff_wait_ns") / 1e9,
            "worker_s": total(idle, "worker_ns") / 1e9,
            "pacing_wait_s": sum(pauses[arm]) / 1e9 if pacing else None,
            "admission_pause_s": sum(admission_pauses[arm]) / 1e9 if pacing else None,
            "window_boundaries": through,
            "window_costs": costs,
            "apply_stages": stages or None,
            "thread_charges": thread_costs(records, arm, applied),
            "non_drain_worker_probes": outside if builds else None,
            "inserts": inserted,
            "worker_probes": int(worker["probes"]),
            "worker_overlap_ms": int(worker["overlap_ns"]) / 1e6,
            "drain_s": [(int(r["work_ns"]) + int(r["wait_ns"])) / 1e9 for r in idle],
            "reads": sum(total(rows, "reads") for rows in devices.values()),
            "writes": sum(total(rows, "writes") for rows in devices.values()),
            "apply_rows_s": inserted * 1e9 / int(cumulative[-1]["apply_ns"]),
            "logical_bytes_per_insert": logical / inserted,
            "logical_bytes_per_wal_byte": logical / wal,
            "device_write_bytes_per_wal_byte": sum(
                total(rows, "write_bytes") for rows in devices.values()
            )
            / wal,
            "physical_bytes_per_insert": sum(
                total(rows, "write_bytes") for rows in devices.values()
            )
            / inserted,
            "device": {
                p: {
                    k: total(rows, k)
                    for k in ("reads", "writes", "read_bytes", "write_bytes")
                }
                for p, rows in devices.items()
            },
            "debt_leaves": [int(r["debt_leaves"]) for r in loaded],
            "chunks": [int(r["chunks"]) for r in loaded],
            "turn_kinds": drains[arm],
            "reader_costs": reader_costs[arm] if traced else None,
            "full_windows": [
                i for i, kinds in enumerate(drains[arm], start=1) if "full" in kinds
            ],
            "work_s": total(idle, "work_ns") / 1e9,
            "age_wait_s": total(idle, "wait_ns") / 1e9,
            "turns": total(idle, "turns"),
            "recall": int(recovery["recall_hits"]) / int(recovery["recall_total"]),
            "recall_hits": int(recovery["recall_hits"]),
            "recall_total": int(recovery["recall_total"]),
            "search_p95_ms": {
                p: search(p, n) for p in ("ingest", "published_warm", "drained_warm")
            }
            | {p: search(p)[0] for p in ("building_all", "live_pair", "interleaved")},
        }
        require(
            0 <= result[arm]["recall_hits"] <= result[arm]["recall_total"],
            "invalid recovery recall",
        )
        if "close_ns" in recovery or "reopen_ns" in recovery:
            require(
                all(int(recovery.get(k, -1)) > 0 for k in ("close_ns", "reopen_ns")),
                "incomplete recovery timing",
            )
            result[arm]["close_ms"] = int(recovery["close_ns"]) / 1e6
            result[arm]["reopen_ms"] = int(recovery["reopen_ns"]) / 1e6
        if measure_reopen:
            probes, remainder = divmod(result[arm]["recall_total"], 100)
            require(remainder == 0, "incomplete reopened corpus")
            result[arm]["recovery_io"] = reopen_cost(
                get("reopened_search", arm)[0],
                {
                    phase: get("device", arm, phase)[0]
                    for phase in ("reopen", "reopened_search")
                },
                probes,
                int(recovery.get("reopen_ns", 0)),
            )
        for phase, trace in (
            ("published_warm", "published_tail"),
            ("drained_warm", "steady_tail"),
        ):
            if not any(k == trace for k, _ in records):
                continue
            traces = get(trace, arm, count=n)
            warm = get("search", arm, phase, n)
            result[arm][trace] = []
            for i, t in enumerate(traces):
                sample = {
                    k: None if v == "null" else int(v)
                    for k, v in t.items()
                    if k != "arm"
                }
                size = sample["probes"]
                require(
                    sample["window"] == i + 1
                    and size == int(warm[i]["probes"])
                    and size % 4 == 0
                    and sample["ns"] == int(warm[i]["p95_ns"])
                    and 0 <= sample["pos"] < size
                    and 0 < sample["ties"] <= size - sample["pos"],
                    f"mismatched {trace.removesuffix('_tail')} percentile",
                )
                totals = [sample.pop(f"q{j}_ns") for j in range(4)]
                require(
                    all(x > 0 for x in totals)
                    and totals[4 * sample["pos"] // size] >= sample["ns"],
                    "wrong percentile quarter",
                )
                sample["quarter_mean_ms"] = [x * 4 / size / 1e6 for x in totals]
                if "width" in sample:
                    width = sample["width"]
                    repeats = 8 if phase == "drained_warm" else 4
                    require(
                        width
                        and width * repeats == size
                        and sample.get("peers_ns", 0) > 0
                        and 0 <= sample.get("peers_score_ns", -1)
                        and 0 <= sample.get("changed_work", -1) < repeats
                        and sample.get("candidates", -1) >= 0
                        and sample.get("row_scans", -1) >= 0,
                        "inconsistent repeated query trace",
                    )
                    sample["query_position"] = sample["pos"] % width
                    sample["peer_mean_ms"] = sample["peers_ns"] / (repeats - 1) / 1e6
                    sample["peer_mean_score_ms"] = (
                        sample["peers_score_ns"] / (repeats - 1) / 1e6
                    )
                result[arm][trace].append(sample)
        hints = [
            r
            for k, r in records
            if k == "hints" and r["arm"] == arm and r["phase"] == "drained"
        ]
        if any("window_entries" in r for r in hints):
            require(
                len(hints) == n
                and all(r.get("window_entries", "").isdecimal() for r in hints),
                "invalid patch window coverage",
            )
            result[arm]["window_entries"] = total(hints, "window_entries")
        if any("direct_node_bytes" in r for r in hints):
            require(
                len(hints) == n
                and all(r.get("direct_node_bytes", "").isdecimal() for r in hints)
                and total(hints, "direct_node_bytes") <= wal // 16,
                "invalid direct node coverage",
            )
            result[arm]["direct_node_bytes"] = total(hints, "direct_node_bytes")
        if hints and any("compact_hint_bytes" in r for r in hints):
            require(
                len(hints) == n
                and all(
                    0
                    <= int(r.get("compact_hint_bytes", -1))
                    <= int(r["edge_hint_bytes"])
                    for r in hints
                ),
                "invalid compact hint coverage",
            )
            result[arm]["edge_hint_bytes"] = total(hints, "edge_hint_bytes")
            result[arm]["compact_hint_bytes"] = total(hints, "compact_hint_bytes")
            if any("directory_hint_bytes" in r for r in hints):
                require(
                    all(
                        0
                        <= int(r.get("directory_hint_bytes", -1))
                        <= int(r["edge_hint_bytes"]) - int(r["compact_hint_bytes"])
                        for r in hints
                    ),
                    "invalid directory hint coverage",
                )
                result[arm]["directory_hint_bytes"] = total(
                    hints, "directory_hint_bytes"
                )
        # Older logs have no thread counters. Pair a diagnostic only with
        # its own maximum, never the p95 or a different growth window.
        timings = [
            r
            for kind, r in records
            if kind == "search" and r.get("arm") == arm and int(r["probes"]) > 0
        ]
        samples = [
            r for kind, r in records if kind == "slowest" and r.get("arm") == arm
        ]
        if samples:
            require(len(samples) == len(timings), "partial slow-query counters")
            tails = {}
            per_window = {phase: [] for phase in result[arm]["window_mean_ms"]}
            for i, sample in enumerate(samples):
                phase = timings[i]
                name = sample["phase"]
                require(
                    name == phase["phase"] and sample["ns"] == phase["max_ns"],
                    "mismatched slow-query counters",
                )
                tail = {
                    k: int(v) for k, v in sample.items() if k not in ("arm", "phase")
                }
                if name in per_window:
                    per_window[name].append(tail)
                if name not in tails or tail["ns"] > tails[name]["ns"]:
                    tails[name] = tail
            result[arm]["slowest_by_phase"] = tails
            result[arm]["window_max_counters"] = per_window
    require(
        result["rows"]["inserts"] == result["defaults"]["inserts"]
        and result["rows"]["window_boundaries"]
        == result["defaults"]["window_boundaries"]
        and result["rows"]["recall_hits"] == result["defaults"]["recall_hits"]
        and result["rows"]["recall_total"] == result["defaults"]["recall_total"],
        "unmatched recovery",
    )

    def passes(pair):
        return 0 < int(pair["candidate_ns"]) * 100 < int(pair["defaults_ns"]) * 105

    paired = result.get("configuration", {}).get("paired_windows", "false")
    require(paired in ("true", "false"), "unknown pairing mode")
    intermediate = get("window_pair", count=n - 1 if paired == "true" else 0)
    if paired == "true":
        order = [r["arm"] for kind, r in records if kind == "window"]
        require(
            order == order[:2] * n and set(order[:2]) == {"defaults", "rows"},
            "unpaired windows",
        )
        boundaries = [
            kind
            for kind, _ in records
            if kind in ("window", "window_pair", "live_pair")
        ]
        require(
            boundaries
            == ["window", "window", "window_pair"] * (n - 1)
            + ["window", "window", "live_pair"],
            "wrong pair boundary",
        )
        paired_device = get("device", "both", "window_pair", n - 1) + get(
            "device", "both", "live_pair"
        )
        result["paired_window_device"] = [
            {
                key: int(row[key])
                for key in ("reads", "writes", "read_bytes", "write_bytes")
            }
            for row in paired_device
        ]
        for arm, key in (("defaults", "defaults_ns"), ("rows", "candidate_ns")):
            samples = get("search", arm, "window_pair", n - 1) + get(
                "search", arm, "live_pair"
            )
            pairs = intermediate + get("live_pair")
            # The fixture uses k=100 and up to eight queries. Each pair
            # measures 32 waves, excluding two warmup waves.
            queries, remainder = divmod(
                int(get("recovery", arm)[0]["recall_total"]), 100
            )
            require(not remainder and 1 <= queries <= 8, "invalid paired workload")
            require(
                all(
                    int(s["probes"]) == 32 * queries
                    and int(s["p95_ns"]) == int(pairs[i][key])
                    and int(pairs[i][key]) > 0
                    for i, s in enumerate(samples)
                ),
                "window pair mismatch",
            )
            result[arm]["paired_window_mean_ms"] = [mean_ms(s) for s in samples]
            result[arm]["paired_window_p95_ms"] = [
                int(s["p95_ns"]) / 1e6 for s in samples
            ]
    # Post-gate diagnostics cannot replace any control measurement.
    if any(row.get("phase") in ("scalar_probe", "mask_probe") for _, row in records):
        expected = int(get("search", "rows", "interleaved")[0]["probes"])
        result["refinement_probe"] = {}
        for phase in ("scalar_probe", "mask_probe"):
            sample = get("search", "rows", phase)[0]
            require(
                int(sample["probes"]) == expected
                and int(sample["score_ns"]) > 0
                and int(sample["p95_ns"]) > 0,
                "invalid paired refinement probe",
            )
            result["refinement_probe"][phase] = {
                "mean_ms": mean_ms(sample),
                "p95_ms": int(sample["p95_ns"]) / 1e6,
                "queries": expected,
            }
    for phase in ("live_pair", "interleaved"):
        pair = get(phase)[0]
        for name, key in (("defaults", "defaults_ns"), ("rows", "candidate_ns")):
            require(
                int(get("search", name, phase)[0]["p95_ns"]) == int(pair[key]),
                "paired latency mismatch",
            )
    for name, key in (("defaults", "defaults_ns"), ("rows", "candidate_ns")):
        require(
            [int(r["p95_ns"]) for r in get("search", name, "drained_warm", n)]
            == [int(w[key]) for w in windows],
            "window latency mismatch",
        )
    # Retain window alignment. Pool only the worker samples collected while
    # consolidation was actually running. Shorter workers change sample counts.
    base, candidate = (result[name]["search_p95_ms"] for name in ("defaults", "rows"))
    result["phase_p95_regression_pct"] = {
        phase: [100 * (candidate[phase][i] / base[phase][i] - 1) for i in range(n)]
        for phase in ("ingest", "published_warm", "drained_warm")
    }
    result["phase_p95_regression_pct"]["building_all"] = 100 * (
        candidate["building_all"] / base["building_all"] - 1
    )
    result["steady_p95_regression_pct"] = {
        "windows": result["phase_p95_regression_pct"]["drained_warm"],
        "window_pairs": [
            100 * (int(pair["candidate_ns"]) / int(pair["defaults_ns"]) - 1)
            for pair in intermediate
        ],
        **{
            p: 100
            * (
                result["rows"]["search_p95_ms"][p]
                / result["defaults"]["search_p95_ms"][p]
                - 1
            )
            for p in ("live_pair", "interleaved")
        },
    }
    result["steady_ok"] = all(
        passes(w)
        for w in windows + intermediate + [get("live_pair")[0], get("interleaved")[0]]
    )
    # Report every failed comparison, even if the final drained p95 improved.
    result["failed_steady_checks"] = [
        {
            "phase": phase,
            "window": n if phase in ("live_pair", "interleaved") else index,
            "defaults_ns": int(pair["defaults_ns"]),
            "candidate_ns": int(pair["candidate_ns"]),
        }
        for phase, samples in (
            ("drained_warm", windows),
            ("window_pair", intermediate),
            ("live_pair", get("live_pair")),
            ("interleaved", get("interleaved")),
        )
        for index, pair in enumerate(samples, 1)
        if not passes(pair)
    ]
    if "steady_ok" in gate:
        require(
            gate["steady_ok"] == str(all(passes(w) for w in windows)).lower(),
            "steady gate mismatch",
        )
    durations = [
        int(get("cumulative", name, count=n)[-1]["apply_ns"])
        for name in ("defaults", "rows")
    ]
    result["throughput_ok"] = 0 < 95 * durations[1] < 100 * durations[0]
    require(
        result["throughput_ok"] == (gate["throughput_ok"] == "true"),
        "throughput gate mismatch",
    )
    require(
        (result["steady_ok"] and result["throughput_ok"])
        == ("1 passed; 0 skipped; 0 failed; 0 leaked." in log),
        "inconsistent benchmark exit",
    )

    # A fast apply path can conceal slower progress if clients drain at
    # every boundary. Keep this separate from the ordinary search gate.
    result["drain_throughput_ok"] = (
        95 * result["rows"]["apply_and_drain_ns"]
        < 100 * result["defaults"]["apply_and_drain_ns"]
    )
    result["full_coverage"] = all(
        result[arm]["full_windows"] for arm in ("defaults", "rows")
    )
    return result


def check_orders(a, b):
    """Both orders are independent gates. Never average away a slow window."""
    require(
        {a.get("first_arm"), b.get("first_arm")} == {"defaults", "rows"},
        "need opposite arm orders",
    )
    require(
        a["configuration"].get("checkpoint_policy")
        and a["configuration"] == b["configuration"]
        and a["configuration"].get("calibration") == "false",
        "unmatched or calibration arms",
    )
    require(
        a["loader"] == b["loader"] == "distance"
        and a["sustained_drain"] == b["sustained_drain"],
        "unmatched load",
    )
    require(
        all("diagnostic_poll_ms" not in r for r in (a, b)), "diagnostic idle polling"
    )
    require(all(r.get("payload") is None for r in (a, b)), "induced payload faults")
    require(all(r["matched_idle"] is None for r in (a, b)), "diagnostic burst")
    require(
        a["configuration"].get("paired_windows") != "true", "diagnostic paired windows"
    )
    require(a.get("fixture") and a["fixture"] == b.get("fixture"), "unmatched fixtures")
    require(
        a.get("ranking_trace") and a["ranking_trace"] == b.get("ranking_trace"),
        "missing or divergent ordered results",
    )
    for run in (a, b):
        cycle = run.get("worker_cycle")
        if cycle is not None:
            require(
                cycle["matched"] == cycle["same_position"], "shifted worker queries"
            )
        require(
            all(n > 0 for n in run["rows"]["debt_leaves"])
            and all(n > 0 for n in run["rows"]["chunks"]),
            "no fragmented candidate",
        )
        require(
            not any(run["defaults"]["debt_leaves"])
            and not any(run["defaults"]["chunks"]),
            "fragmented control",
        )
    for field in ("inserts", "window_boundaries", "recall_hits", "recall_total"):
        require(a["defaults"][field] == b["defaults"][field], "unmatched workload")
    return all(r["steady_ok"] and r["throughput_ok"] for r in (a, b))


def check_cycle_coverage(run):
    cycle = run.get("worker_cycle")
    if (
        run.get("configuration", {}).get("checkpoint_policy", {}).get("row_lookup")
        == "true"
    ):
        require(
            run.get("row_lookup", {}).get("hits", 0) > 0,
            "no verified checkpoint lookup hits",
        )
    require(cycle is not None, "missing paired worker coverage")
    require(cycle["matched"] == cycle["same_position"], "shifted worker queries")
    require(
        cycle["matched"] >= 20
        and cycle["matched_windows"] == len(run["defaults"]["window_boundaries"]),
        "insufficient paired worker coverage",
    )


def check_foreground(run):
    """Reject an unexercised scheduler even if every latency gate passed."""
    require(
        run["configuration"].get("request", {}).get("foreground") == "true",
        "foreground sessions required",
    )
    for arm in ("defaults", "rows"):
        r = run[arm]
        require(
            r.get("pacing_wait_s") is not None
            and r.get("admission_pause_s") is not None
            and r["pacing_wait_s"] + r["admission_pause_s"] > 0,
            "foreground pacing not exercised",
        )


def lifecycle_failures(run):
    """Distinguish absent full-rewrite coverage from a measured regression."""
    failed = [
        "missing_full_rewrite_" + arm
        for arm in ("defaults", "rows")
        if not run[arm]["full_windows"]
    ]
    for gate in ("steady", "throughput", "drain_throughput"):
        if not run[gate + "_ok"]:
            failed.append(gate)
    return failed


def lifecycle_costs(run):
    """Keep interference visible even when post-consolidation latency passes."""

    def relative(metric):
        before, after = (metric(run[arm]) for arm in ("defaults", "rows"))
        return None if before == 0 else 100 * (after / before - 1)

    steady = run["steady_p95_regression_pct"]
    p95 = run["phase_p95_regression_pct"]
    recovery = None
    if all("recovery_io" in run[name] for name in ("defaults", "rows")):
        before, after = (
            run[name]["recovery_io"]["through_first_wave"]
            for name in ("defaults", "rows")
        )
        recovery = {key: after[key] - before[key] for key in before}
    return {
        "arms": {
            name: {
                "window_median_p95_ms": {
                    phase: median(a["search_p95_ms"][phase])
                    for phase in ("ingest", "published_warm", "drained_warm")
                },
                "worker_pooled_p95_ms": a["search_p95_ms"]["building_all"],
                "peak_debt_leaves": max(a["debt_leaves"]),
                "peak_chunks": max(a["chunks"]),
                "worker_s": a["worker_s"],
                "drain_wall_s": sum(a["drain_s"]),
                "apply_rows_s": a["apply_rows_s"],
                "charged_rows_s": a["apply_and_drain_rows_s"],
                "physical_bytes_per_insert": a["physical_bytes_per_insert"],
                "write_bytes_per_wal_byte": a["device_write_bytes_per_wal_byte"],
                "device": a["device"],
            }
            for name in ("defaults", "rows")
            for a in (run[name],)
        },
        "failed_steady_checks": run["failed_steady_checks"],
        "reopen_through_first_wave_change": recovery,
        "first_arm": run["first_arm"],
        "sustained": run["sustained_drain"],
        "failed_checks": lifecycle_failures(run),
        "worst_p95_change_pct": {
            "ingestion": max(p95["ingest"]),
            "fragmented": max(p95["published_warm"]),
            "worker_pooled": p95["building_all"],
            "worker_paired": 100
            * (
                run["worker_cycle"]["rows"]["p95_ms"]
                / run["worker_cycle"]["defaults"]["p95_ms"]
                - 1
            ),
            "steady": max(
                *steady["windows"],
                *steady["window_pairs"],
                steady["live_pair"],
                steady["interleaved"],
            ),
        },
        "charged_rows_s_change_pct": relative(lambda a: a["apply_and_drain_rows_s"]),
        "drain_wall_change_pct": relative(lambda a: sum(a["drain_s"])),
        "device_write_bytes_per_insert_change_pct": relative(
            lambda a: a["physical_bytes_per_insert"]
        ),
        "device_reads_change_pct": relative(lambda a: a["reads"]),
    }


def compare_revision(before, after, arm):
    """Compare one unchanged layout across binaries, keeping every window."""
    for key in (
        "first_arm",
        "sustained_drain",
        "configuration",
        "fixture",
        "ranking_trace",
        "loader",
    ):
        require(before[key] == after[key], "different revision " + key)
    old, new = before[arm], after[arm]
    for key in (
        "window_boundaries",
        "inserts",
        "recall_hits",
        "recall_total",
        "chunks",
        "debt_leaves",
        "full_windows",
    ):
        require(old[key] == new[key], "different revision " + key)
    recovery_change = None
    if "recovery_io" in old and "recovery_io" in new:
        a, b = (layout["recovery_io"]["through_first_wave"] for layout in (old, new))
        recovery_change = {k: b[k] - a[k] for k in a}
    changes = {}
    passed = True
    # Interleaved windows exercise both live layouts on a common cache.
    # A faster final window must not mask a regression at an earlier cut.
    paired_before, paired_after = (
        layout.get("paired_window_p95_ms") for layout in (old, new)
    )
    if paired_before is not None or paired_after is not None:
        require(
            paired_before
            and paired_after
            and len(paired_before)
            == len(paired_after)
            == len(old["window_boundaries"]),
            "different revision paired windows",
        )
        changes["window_pair"] = [
            100 * (y / x - 1) for x, y in zip(paired_before, paired_after)
        ]
        passed &= all(
            round(y * 1e6) * 100 < round(x * 1e6) * 105
            for x, y in zip(paired_before, paired_after)
        )
    for phase in (
        "ingest",
        "published_warm",
        "building_all",
        "drained_warm",
        "live_pair",
        "interleaved",
    ):
        a, b = (layout["search_p95_ms"][phase] for layout in (old, new))
        if not isinstance(a, list):
            a, b = [a], [b]
        require(len(a) == len(b) and len(a) > 0, "different revision sample counts")
        pairs = list(zip(a, b))
        changes[phase] = [100 * (y / x - 1) for x, y in pairs]
        if phase in ("drained_warm", "live_pair", "interleaved"):
            passed &= all(round(y * 1e6) * 100 < round(x * 1e6) * 105 for x, y in pairs)
    return {
        "p95_change_pct": changes,
        "score_change_pct": {
            phase: [
                100 * (y["score"] / x["score"] - 1) if x["score"] else None
                for x, y in zip(
                    old["window_mean_ms"][phase], new["window_mean_ms"][phase]
                )
            ]
            for phase in ("ingest", "published_warm", "drained_warm")
        },
        "steady_ok": passed,
        "throughput_ok": 95 * new["apply_ns"] < 100 * old["apply_ns"],
        "drain_throughput_ok": 95 * new["apply_and_drain_ns"]
        < 100 * old["apply_and_drain_ns"],
        "apply_rows_s_change_pct": 100
        * (new["apply_rows_s"] / old["apply_rows_s"] - 1),
        "throughput_change_pct": 100
        * (new["apply_and_drain_rows_s"] / old["apply_and_drain_rows_s"] - 1),
        "reopen_through_first_wave_change": recovery_change,
        "consolidation_change_s": {
            key: new[key] - old[key]
            for key in ("work_s", "age_wait_s", "publish_s", "handoff_wait_s")
        },
        "device_change": {
            phase: {
                key: new["device"][phase][key] - old["device"][phase][key]
                for key in ("reads", "writes", "read_bytes", "write_bytes")
            }
            for phase in ("ingest", "published", "drain", "steady")
        },
        "write_amplification_change": {
            key: new[key] - old[key]
            for key in ("device_write_bytes_per_wal_byte", "logical_bytes_per_wal_byte")
        },
        "read_change": new["reads"] - old["reads"],
        "write_bytes_per_insert_change": new["physical_bytes_per_insert"]
        - old["physical_bytes_per_insert"],
    }


def check_lifecycle(a, b, c, d):
    """Require opposite orders under both loads, including full compaction."""
    require(
        a.get("ranking_trace") == c.get("ranking_trace"),
        "different load-profile rankings",
    )
    # Validate both pairs even when one fails a performance gate.
    check_orders(a, b)
    check_orders(c, d)
    require(a["sustained_drain"] != c["sustained_drain"], "missing load profile")
    require(
        len(
            {
                "recovery_io" in run[name]
                for run in (a, b, c, d)
                for name in ("defaults", "rows")
            }
        )
        == 1,
        "different lifecycle reopen coverage",
    )
    for run in (a, b, c, d):
        check_cycle_coverage(run)
    require(
        a["configuration"] == c["configuration"] and a["fixture"] == c["fixture"],
        "different lifecycle configuration",
    )
    for field in ("inserts", "window_boundaries", "recall_hits", "recall_total"):
        require(
            a["defaults"][field] == c["defaults"][field], "different lifecycle workload"
        )
    return not any(lifecycle_failures(run) for run in (a, b, c, d))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument(
        "--baseline-dir",
        type=Path,
        help="Also compare both layouts against a previous lifecycle directory",
    )

    parser.add_argument(
        "--opposite-order", type=Path, help="Gate both trial orders independently"
    )
    parser.add_argument(
        "--require-full",
        action="store_true",
        help="Require an idle full rewrite in both arms",
    )
    parser.add_argument(
        "--other-load",
        nargs=2,
        type=Path,
        metavar=("FORWARD", "REVERSE"),
        help="Require both loads in both orders with full rewrites",
    )
    parser.add_argument(
        "--payload-only",
        action="store_true",
        help="Inspect induced cold and warm waves without issuing a lifecycle verdict",
    )
    parser.add_argument(
        "--require-foreground",
        action="store_true",
        help="Require real foreground sessions and measured checkpoint yields in all four runs",
    )
    parser.add_argument(
        "--cold-chain",
        type=Path,
        metavar="CANDIDATE",
        help="Compare matched cold delta chains without issuing a lifecycle verdict",
    )
    parser.add_argument(
        "--direct-nodes",
        action="store_true",
        help="Compare bounded direct writes to grouped cold patch reads",
    )
    parser.add_argument(
        "--row-transition",
        type=Path,
        metavar="CANDIDATE",
        help="Compare the first native delta and subsequent reopen with a forced classic rescan",
    )
    parser.add_argument(
        "--mixed-checkpoint",
        type=Path,
        metavar="CANDIDATE",
        help="Compare cold classic and native checkpoints without a lifecycle verdict",
    )
    parser.add_argument(
        "--member-chain", type=Path, nargs=2, metavar=("PAIRED", "HINTED")
    )
    parser.add_argument(
        "--logical-suffix",
        type=Path,
        metavar="CANDIDATE",
        help="Measure three logical deltas and the following full rewrite",
    )
    parser.add_argument(
        "--prime-suffix",
        type=Path,
        nargs=2,
        metavar=("BASE", "DELTAS"),
        help="Compare unprimed logical restart with base-only and delta-only read-ahead",
    )
    parser.add_argument(
        "--range-suffix",
        type=Path,
        nargs=2,
        metavar=("CODES", "RANGES"),
        help="Compare unprimed restart with quantized and combined delta ranges",
    )
    parser.add_argument(
        "--input-suffix",
        type=Path,
        nargs=2,
        metavar=("DEMAND", "INPUTS"),
        help="Compare changed-leaf planning with hints for verified lookups only",
    )
    parser.add_argument(
        "--demand-suffix",
        type=Path,
        nargs=2,
        metavar=("RANGES", "DEMAND"),
        help="Compare planning at wave start and on the first delta miss",
    )
    parser.add_argument(
        "--replica-suffix",
        type=Path,
        metavar="CANDIDATE",
        help="Check full-segment equivalence against canonical patch replay",
    )
    parser.add_argument(
        "--planned-suffix",
        type=Path,
        metavar="CANDIDATE",
        help="Compare staged read plans with canonical replay and hash the final files",
    )
    parser.add_argument(
        "--interrupted-suffix",
        type=Path,
        nargs=2,
        metavar=("DROP", "RESUME"),
        help="Verify interrupted full rewrites against replay",
    )
    parser.add_argument(
        "--checkpoint-matrix",
        type=Path,
        nargs=3,
        metavar=("DELTA", "FULL", "BOTH"),
        help="Compare isolated and combined checkpoint planning against shipping",
    )
    args = parser.parse_args()
    if args.checkpoint_matrix:
        if any(
            v for k, v in vars(args).items() if k not in ("log", "checkpoint_matrix")
        ):
            parser.error("checkpoint matrix requires four standalone logs")
        print(
            json.dumps(
                checkpoint_matrix(
                    args.log.read_text(),
                    *(p.read_text() for p in args.checkpoint_matrix),
                ),
                indent=2,
            )
        )
        raise SystemExit(0)
    if args.interrupted_suffix:
        if any(
            v for k, v in vars(args).items() if k not in ("log", "interrupted_suffix")
        ):
            parser.error("interruption diagnostics require three standalone logs")
        print(
            json.dumps(
                compare_interruptions(
                    args.log.read_text(),
                    *(p.read_text() for p in args.interrupted_suffix),
                ),
                indent=2,
            )
        )
        raise SystemExit(0)
    if args.replica_suffix or args.planned_suffix:
        option = "replica_suffix" if args.replica_suffix else "planned_suffix"
        if any(v for k, v in vars(args).items() if k not in ("log", option)):
            parser.error("replica diagnostics require two standalone logs")
        print(
            json.dumps(
                compare_replicas(
                    args.log.read_text(),
                    getattr(args, option).read_text(),
                    planned=bool(args.planned_suffix),
                ),
                indent=2,
            )
        )
        raise SystemExit(0)
    diagnostics = {
        "prime_suffix": ("base", "deltas"),
        "range_suffix": ("codes", "ranges"),
        "input_suffix": ("demand", "inputs"),
        "demand_suffix": ("ranges", "demand"),
    }
    for option, modes in diagnostics.items():
        if not getattr(args, option):
            continue
        if any(v for k, v in vars(args).items() if k not in ("log", option)):
            parser.error("priming diagnostics require three standalone logs")
        runs = {"unprimed": suffix_costs(args.log.read_text(), True)}
        for mode, path in zip(modes, getattr(args, option), strict=True):
            run = suffix_costs(path.read_text(), True, prime=mode)
            require(
                run["identity"] == runs["unprimed"]["identity"],
                "unmatched restart trials",
            )
            runs[mode] = run
        print(json.dumps(runs, indent=2))
        raise SystemExit(0)
    if args.logical_suffix:
        if any(v for k, v in vars(args).items() if k not in ("log", "logical_suffix")):
            parser.error("suffix diagnostics cannot qualify a layout")
        control = suffix_costs(args.log.read_text(), False)
        candidate = suffix_costs(args.logical_suffix.read_text(), True)
        require(control["identity"] == candidate["identity"], "unmatched suffix trials")
        print(json.dumps({"control": control, "candidate": candidate}, indent=2))
        raise SystemExit(0)
    if args.member_chain:
        if any(v for k, v in vars(args).items() if k not in ("log", "member_chain")):
            parser.error("membership diagnostics require three standalone logs")
        runs = [
            member_chain(path.read_text()) for path in (args.log, *args.member_chain)
        ]
        print(json.dumps(compare_members(*runs), indent=2))
        raise SystemExit(0)
    if args.mixed_checkpoint:
        if any(
            v for k, v in vars(args).items() if k not in ("log", "mixed_checkpoint")
        ):
            parser.error("mixed diagnostics cannot qualify a layout")
        a, b = (
            mixed_checkpoint(path.read_text())
            for path in (args.log, args.mixed_checkpoint)
        )
        require(a["identity"] == b["identity"], "unmatched mixed trials")
        require(
            (a["recovery"] is None) == (b["recovery"] is None),
            "different reopen coverage",
        )
        print(json.dumps({"control": a, "candidate": b}, indent=2))
        raise SystemExit(0)
    if args.baseline_dir and not (args.other_load and args.require_foreground):
        parser.error("revision comparison requires both loads and foreground probes")
    if args.row_transition:
        if (
            args.opposite_order
            or args.require_full
            or args.other_load
            or args.payload_only
            or args.require_foreground
            or args.direct_nodes
            or args.cold_chain
        ):
            parser.error("transition diagnostics cannot qualify a layout")
        a, b = (row_transition(p.read_text()) for p in (args.log, args.row_transition))
        checks = compare_transition(a, b)
        print(json.dumps({"control": a, "candidate": b, "checks": checks}, indent=2))
        raise SystemExit(0 if all(checks.values()) else 1)
    if args.direct_nodes and not args.cold_chain:
        parser.error("--direct-nodes requires --cold-chain")
    if args.cold_chain:
        if (
            args.opposite_order
            or args.require_full
            or args.other_load
            or args.payload_only
            or args.require_foreground
        ):
            parser.error("cold chain diagnostics cannot qualify a layout")
        a, b = (cold_chain(path.read_text()) for path in (args.log, args.cold_chain))
        for key in ("fixture", "boundaries", "order"):
            require(a[key] == b[key], "unmatched cold chain " + key)
        if args.direct_nodes:
            print(
                json.dumps(
                    {"control": a, "candidate": b, "checks": compare_node_budget(a, b)},
                    indent=2,
                )
            )
            raise SystemExit(0)
        require(a["segment_bytes"] == b["segment_bytes"], "unmatched segment bytes")
        if b["planned_neighbors"]:
            require(
                not a["planned_neighbors"]
                and min(a["hint_calls"], b["hint_calls"]) > 0,
                "missing individual and grouped controls",
            )
        else:
            require(
                not a["planned_neighbors"]
                and not a["hint_calls"]
                and b["hint_calls"] > 0,
                "missing unprimed and primed controls",
            )
        print(json.dumps({"control": a, "candidate": b}, indent=2))
        raise SystemExit(0)
    if args.require_foreground and not args.other_load:
        parser.error("--require-foreground requires --other-load")
    if args.payload_only:
        if args.opposite_order or args.require_full or args.other_load:
            parser.error("payload diagnostics cannot qualify a layout")
        print(json.dumps(summarize(args.log.read_text(), payload_only=True), indent=2))
        raise SystemExit(0)
    if args.other_load and not args.opposite_order:
        parser.error("--other-load requires --opposite-order")
    report = summarize(args.log.read_text())
    if args.opposite_order:
        other = summarize(args.opposite_order.read_text())
        if args.other_load:
            runs = [
                report,
                other,
                *(summarize(path.read_text()) for path in args.other_load),
            ]
            passed = check_lifecycle(*runs)
            if args.require_foreground:
                for run in runs:
                    check_foreground(run)
            revision = {}
            if args.baseline_dir:
                baseline = [
                    summarize((args.baseline_dir / (name + ".log")).read_text())
                    for name in ("10", "11", "00", "01")
                ]
                baseline_ok = check_lifecycle(*baseline)
                for previous in baseline:
                    check_foreground(previous)
                    require(previous["full_coverage"], "missing baseline full rewrite")
                by_profile = {
                    (r["sustained_drain"], r["first_arm"]): r for r in baseline
                }
                comparisons = [
                    {
                        arm: compare_revision(
                            by_profile[r["sustained_drain"], r["first_arm"]], r, arm
                        )
                        for arm in ("defaults", "rows")
                    }
                    for r in runs
                ]
                revision = {
                    "baseline_lifecycle_ok": baseline_ok,
                    "revision_comparisons": comparisons,
                }
                passed &= all(
                    arm["steady_ok"]
                    and arm["throughput_ok"]
                    and arm["drain_throughput_ok"]
                    for pair in comparisons
                    for arm in pair.values()
                )
            print(
                json.dumps(
                    {
                        **revision,
                        "lifecycle_ok": passed,
                        "costs": [lifecycle_costs(run) for run in runs],
                        "drain_throughput_ok": all(
                            r["drain_throughput_ok"] for r in runs
                        ),
                        "runs": runs,
                    },
                    indent=2,
                )
            )
            raise SystemExit(0 if passed else 1)
        passed = check_orders(report, other)
        if args.require_full:
            check_cycle_coverage(report)
            check_cycle_coverage(other)
            passed = passed and all(
                r["full_coverage"] and r["drain_throughput_ok"] for r in (report, other)
            )
        print(json.dumps({"both_orders_ok": passed, "runs": [report, other]}, indent=2))
        raise SystemExit(0 if passed else 1)
    if args.require_full:
        check_cycle_coverage(report)
    if args.require_full and (
        "diagnostic_poll_ms" in report
        or report.get("configuration", {}).get("calibration") != "false"
        or report.get("configuration", {}).get("paired_windows") == "true"
        or report.get("payload") is not None
    ):
        parser.error("full qualification requires independent, non-calibration arms")
    print(json.dumps(report, indent=2))
    raise SystemExit(
        0
        if report["steady_ok"]
        and report["throughput_ok"]
        and (
            not args.require_full
            or (
                report["full_coverage"]
                and report["drain_throughput_ok"]
                and report["matched_idle"] is None
            )
        )
        else 1
    )
