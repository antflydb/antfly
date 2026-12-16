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

"""Compare idle compaction against an identical stopped synthetic replacement."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import time

import passage_write_stall as bench


def pressure(root=Path("/sys/fs/cgroup")):
    """Read only the running container's aggregate cgroup v2 counters."""

    def values(name):
        return {
            key: int(value)
            for key, value in (
                line.split() for line in (root / name).read_text().splitlines()
            )
        }

    try:
        stats = values("memory.stat")
        events = values("memory.events")
        counters = {
            k: stats[k] for k in ("pgmajfault", "workingset_refault_file", "pgscan")
        }
        counters.update(
            {"memory_" + k: events[k] for k in ("high", "max", "oom", "oom_kill")}
        )
        for kind in ("cpu", "io", "memory"):
            for line in (root / (kind + ".pressure")).read_text().splitlines():
                level, *fields = line.split()
                counters[kind + "_" + level + "_us"] = int(
                    dict(field.split("=") for field in fields)["total"]
                )
        return dict(
            at=time.monotonic_ns(),
            anon=stats["anon"],
            file=stats["file"],
            counters=counters,
        )
    except (OSError, KeyError, ValueError):
        return None


def pressure_change(before, after):
    if not before or not after or before["counters"].keys() != after["counters"].keys():
        return None
    delta = {k: v - before["counters"][k] for k, v in after["counters"].items()}
    if after["at"] <= before["at"] or any(v < 0 for v in delta.values()):
        return None
    return dict(
        duration_ns=after["at"] - before["at"],
        anon_bytes=[before["anon"], after["anon"]],
        file_bytes=[before["file"], after["file"]],
        delta=delta,
    )


def row_cache(lines):
    leaves = hits = 0
    for line in lines:
        m = re.search(r"antfly_bench_row_scoring leaves=(\d+) resident=(\d+)", line)
        if m:
            total, resident = map(int, m.groups())
            if resident > total:
                raise ValueError("invalid resident row counters")
            leaves += total
            hits += resident
    return dict(leaves=leaves, resident=hits)


def compare(args):
    source = args.source
    original = json.loads((source / "summary.json").read_text())
    if (
        not original["complete"]
        or original.get("error")
        or original["continued_read_replacement"]["last_ack_rank"] != 1
        or original["verified_rows"]
        != original["rows"] + 2 * original["preload_per_table"]
        or original["experiment_settings"]["IDLE_ROW_GC"] not in ("0", None)
    ):
        raise ValueError("expected a completed control with a verified replacement")
    with args.binary.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != original["binary_sha256"]:
            raise ValueError("binary mismatch")
    args.filtered = original["filtered"]
    paths = sorted((source / "build_vec").glob("*.json"))
    rows = original["rows"] + original["preload_per_table"]
    if len(paths) * original["batch"] != rows:
        raise ValueError("incomplete batch list")
    probes = bench.replacement_queries(paths, args.filtered)
    if args.profile:
        probes = [bench.encoded(dict(json.loads(q), profile=True)) for q in probes]
    seed = next(iter(json.loads(paths[0].read_bytes())["inserts"].values()))
    last = next(reversed(json.loads(paths[-1].read_bytes())["inserts"].values()))
    digest = bench.database_digest(source / "db")
    root = args.output
    if root.resolve().is_relative_to((source / "db").resolve()):
        raise ValueError("output must be outside the source database")
    root.mkdir(parents=True, exist_ok=False)
    expected = None
    result = dict(
        binary_sha256=original["binary_sha256"], database_sha256=digest, arms={}
    )
    settings = {
        k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_EXPERIMENT_")
    }
    settings.update(
        {
            "ANTFLY_EXPERIMENT_" + k: v
            for k, v in original["experiment_settings"].items()
            if v is not None
        }
    )
    for key in ("source_sharing", "vector_metadata"):
        if original[key] is not None:
            settings["ANTFLY_EXPERIMENT_" + key.upper()] = original[key]
    plans = [("control", "0", "0"), ("reclaim", "1", "0")]
    if args.scan_windows:
        # Reverse reclamation order in the second pair. The persisted
        # source, benchmark requests and frozen ordered hits span both.
        plans.extend([("window_reclaim", "1", "1"), ("window_control", "0", "1")])
    if args.hot_row_chunks:
        if int(settings.get("ANTFLY_EXPERIMENT_HOT_POSTING_MIB", "0")) < 1:
            raise ValueError("row comparison needs a positive posting budget")
        settings["ANTFLY_BENCH_METRICS"] = "1"
        plans = [
            ("control", "0", "1"),
            ("reclaim", "1", "1"),
            ("resident_reclaim", "1", "1"),
            ("resident_control", "0", "1"),
        ]
    if args.reverse:
        plans.reverse()
    result["execution_order"] = [name for name, _, _ in plans]
    result["settings"] = original["experiment_settings"]
    result["seconds"] = args.seconds
    result["rounds"] = args.rounds
    for name, flag, windows in plans:
        arm = result["arms"][name] = {}
        target = root / name
        db = target / "db"
        shutil.copytree(source / "db", db, symlinks=True)
        if bench.database_digest(db) != digest:
            raise ValueError("stopped database mismatch")
        settings["ANTFLY_EXPERIMENT_IDLE_ROW_GC"] = flag
        settings["ANTFLY_EXPERIMENT_SCAN_WINDOWS"] = windows
        if args.hot_row_chunks:
            arm["hot_row_chunks"] = name.startswith("resident_")
            settings["ANTFLY_EXPERIMENT_HOT_ROW_CHUNKS"] = str(
                int(arm["hot_row_chunks"])
            )
        arm.update(reclamation=bool(int(flag)), scan_windows=bool(int(windows)))
        server = bench.Server(
            argparse.Namespace(**dict(vars(args), output=target)), env=settings.copy()
        )
        try:
            server.start()
            server.ready("build_vec", rows)
            for phase in ("before_idle", "after_idle", "restart"):
                if phase == "after_idle":
                    log_path = target / "server.log"
                    start = log_path.stat().st_size
                    arm["idle"] = bench.observe_idle(server, args.seconds)
                    end = log_path.stat().st_size
                if phase == "restart":
                    server.stop()
                    arm["storage"] = bench.stopped_storage(db)
                    with (target / "server.log").open() as log:
                        arm["posting"] = bench.checkpoint_profile(log)["posting"]
                    with log_path.open("rb") as log:
                        log.seek(start)
                        idle = log.read(end - start).decode(errors="replace")
                    arm["idle_posting"] = bench.checkpoint_profile(idle.splitlines())[
                        "posting"
                    ]
                    server.start()
                    server.ready("build_vec", rows)
                sample = arm[phase] = {"witness": {}}
                bench.verify_replacement(server, seed, last, 0, rows, sample["witness"])
                before = pressure()
                expected = bench.replacement_wave(
                    server,
                    probes,
                    1 if phase == "restart" else args.rounds,
                    sample,
                    expected,
                )
                sample["pressure"] = pressure_change(before, pressure())
                print(name, phase, sample["warm_by_width"], flush=True)
        finally:
            server.stop()
            arm["shutdown"] = server.shutdown_events
            if args.hot_row_chunks and (target / "server.log").exists():
                with (target / "server.log").open() as log:
                    arm["row_cache"] = row_cache(log)
            (root / "comparison.json").write_text(json.dumps(result, indent=2))
        with (target / "server.log").open() as log:
            if any(bench.runtime_wire_failures(log).values()):
                raise ValueError("runtime status failures")
        for stage in ("posting", "idle_posting"):
            check_rewrite(arm[stage], int(flag))
    if args.hot_row_chunks:
        for arm in result["arms"].values():
            counts = arm["row_cache"]
            if (
                not counts["leaves"]
                or bool(counts["resident"]) != arm["hot_row_chunks"]
            ):
                raise ValueError("row scoring did not exercise requested path")
    result["verified"] = True
    (root / "comparison.json").write_text(json.dumps(result, indent=2))


def check_rewrite(posting, expected):
    if posting["incomplete"] or posting["failures"] or posting["canceled"]:
        raise ValueError("incomplete checkpoint diagnostics")
    if (
        posting["starts"].get("row_space", 0) != expected
        or posting["full_rewrites"] != expected
    ):
        raise ValueError("unexpected idle checkpoint count")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("binary", "source", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--seconds", type=int, default=75)
    parser.add_argument("--rounds", type=int, default=12)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument(
        "--profile", action="store_true", help="Include per-stage latency distributions"
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--hot-row-chunks",
        action="store_true",
        help="Compare row residency with scan windows fixed on",
    )
    modes.add_argument(
        "--scan-windows",
        action="store_true",
        help="Repeat both arms with scan windows on the same stopped database",
    )
    parser.add_argument(
        "--reverse", action="store_true", help="Run the same arms in reverse order"
    )
    options = parser.parse_args()
    if min(options.seconds, options.rounds, options.timeout) < 1:
        parser.error("timings and rounds must be positive")
    if options.hot_row_chunks and not options.profile:
        parser.error("--hot-row-chunks requires --profile")
    compare(options)
