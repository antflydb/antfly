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


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def summarize(log):
    require(
        "1 passed; 0 skipped; 0 failed; 0 leaked." in log
        or "SteadySearchRegression" in log
        or "IngestThroughputRegression" in log,
        "incomplete lifecycle run",
    )
    records = []
    for line in log.splitlines():
        if line.startswith("checkpoint_"):
            kind, *items = line.split()
            records.append(
                (
                    kind.removeprefix("checkpoint_"),
                    dict(x.split("=", 1) for x in items if "=" in x),
                )
            )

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

    gate = get("gate")[0]
    require(gate["ordered"] == "true", "ranking mismatch")
    n = sum(k == "window_gate" for k, _ in records)
    require(n > 0, "missing windows")
    windows = get("window_gate", count=n)
    require(
        [int(w["window"]) for w in windows] == list(range(1, n + 1)), "window sequence"
    )
    result = {}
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

        result[arm] = {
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
            "worker_mean_ms": {
                stage.removesuffix("_ns"): int(worker[stage])
                / int(worker["probes"])
                / 1e6
                for stage in ("lookup_ns", "score_ns", "rerank_ns", "vector_load_ns")
            },
            "worker_max_ms": int(worker["max_ns"]) / 1e6,
            "publish_s": total(idle, "publish_ns") / 1e9,
            "handoff_wait_s": total(idle, "handoff_wait_ns") / 1e9,
            "worker_s": total(idle, "worker_ns") / 1e9,
            "window_boundaries": through,
            "inserts": inserted,
            "worker_probes": int(worker["probes"]),
            "worker_overlap_ms": int(worker["overlap_ns"]) / 1e6,
            "drain_s": [(int(r["work_ns"]) + int(r["wait_ns"])) / 1e9 for r in idle],
            "reads": sum(total(rows, "reads") for rows in devices.values()),
            "writes": sum(total(rows, "writes") for rows in devices.values()),
            "apply_rows_s": inserted * 1e9 / int(cumulative[-1]["apply_ns"]),
            "logical_bytes_per_insert": logical / inserted,
            "logical_bytes_per_wal_byte": logical / wal,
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
            "work_s": total(idle, "work_ns") / 1e9,
            "age_wait_s": total(idle, "wait_ns") / 1e9,
            "turns": total(idle, "turns"),
            "recall": int(recovery["recall_hits"]) / int(recovery["recall_total"]),
            "search_p95_ms": {
                p: search(p, n) for p in ("ingest", "published_warm", "drained_warm")
            }
            | {p: search(p)[0] for p in ("building_all", "live_pair", "interleaved")},
        }
    require(
        result["rows"]["inserts"] == result["defaults"]["inserts"]
        and result["rows"]["window_boundaries"]
        == result["defaults"]["window_boundaries"]
        and result["rows"]["recall"] == result["defaults"]["recall"],
        "unmatched recovery",
    )

    def passes(pair):
        return 0 < int(pair["candidate_ns"]) * 100 < int(pair["defaults_ns"]) * 105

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
    result["steady_ok"] = all(
        passes(w) for w in windows + [get("live_pair")[0], get("interleaved")[0]]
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
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    report = summarize(parser.parse_args().log.read_text())
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["steady_ok"] and report["throughput_ok"] else 1)
