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
import shutil

import passage_write_stall as bench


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
                expected = bench.replacement_wave(
                    server,
                    probes,
                    1 if phase == "restart" else args.rounds,
                    sample,
                    expected,
                )
                print(name, phase, sample["warm_by_width"], flush=True)
        finally:
            server.stop()
            arm["shutdown"] = server.shutdown_events
            (root / "comparison.json").write_text(json.dumps(result, indent=2))
        with (target / "server.log").open() as log:
            if any(bench.runtime_wire_failures(log).values()):
                raise ValueError("runtime status failures")
        for stage in ("posting", "idle_posting"):
            check_rewrite(arm[stage], int(flag))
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
    parser.add_argument(
        "--scan-windows",
        action="store_true",
        help="Repeat both arms with scan windows on the same stopped database",
    )
    options = parser.parse_args()
    if min(options.seconds, options.rounds, options.timeout) < 1:
        parser.error("timings and rounds must be positive")
    compare(options)
