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
    def require(ok, message):
        if not ok:
            raise ValueError(message)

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
    require(
        "FAIL (" not in text
        and re.findall(r"^\d+ passed; .*leaked\.$", text, re.M)
        == ["1 passed; 0 skipped; 0 failed; 0 leaked."] * 2,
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
            probe["attempts"] > 0
            and 0 < probe["first_match_ns"] == run[key] <= 90_000_000_000,
            "late or missing " + kind,
        )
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("--mode", default="default")
    args = parser.parse_args()
    print(json.dumps(audit(args.receipt.read_text(), args.mode)))
