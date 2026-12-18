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

"""Check cold full-rewrite receipts. Repeats screen experiments, not releases."""

import json
import re
import sys
from pathlib import Path


def read_run(path):
    text = path.read_text()

    def one(tag):
        matches = text.split(tag + " ")
        if len(matches) != 2:
            raise ValueError(f"{path}: expected one {tag}")
        return dict(field.split("=", 1) for field in matches[1].splitlines()[0].split())

    def require(ok):
        if not ok:
            raise ValueError(f"{path}: invalid or incomplete cold rewrite")

    require("/fixture: OK\n" in text and " riops=300 " in text)
    require("1 passed; 0 skipped; 0 failed; 0 leaked." in text)
    fixture = one("checkpoint_fixture")
    order = one("checkpoint_order")
    require(
        order["queries"] == "8"
        and order["boundaries"] == "5"
        and re.fullmatch("[0-9a-f]{64}", order["sha256"])
    )
    evictions = re.findall(
        r"^checkpoint_evicted through=4096 pages=[1-9]\d* bytes=[1-9]\d* segment=(\d+)$",
        text,
        re.MULTILINE,
    )
    require(evictions == ["0", "1", "2", "3"])
    cold = {k: int(v) for k, v in one("checkpoint_cold").items()}
    flat = {k: int(v) for k, v in one("checkpoint_flatten").items()}
    final = one("checkpoint_suffix arm=delta")
    require(int(final["recall_total"]) == 800 and int(final["inserted"]) == 256)
    require(cold["through"] == flat["through"] == int(fixture["rows"]) == 4096)
    require(cold["wall_ns"] == flat["build_ns"] + flat["publish_ns"])
    require(
        min(
            cold["reads"],
            cold["read_bytes"],
            flat["wal"],
            flat["written"],
            cold["wall_ns"],
        )
        > 0
    )
    require(flat["node_reuse_hits"] == flat["node_reuse_peak_bytes"] == 0)
    calls = flat["window_calls"]
    hints = flat["scan_plan_calls"]
    require(
        0
        <= calls
        <= flat["window_entries"]
        <= min(129 * calls, flat["deferred_patches"])
    )
    require(flat["window_entries"] <= flat["window_bytes"] <= 1048576 * calls)
    require(0 <= 8192 * hints <= flat["scan_plan_bytes"] <= 1048576 * hints)
    require(not hints or flat["deferred_patches"] > 0)
    proof = (fixture, order, final["recall_hits"], flat["wal"], flat["written"])
    return proof, dict(cold, **{k: v for k, v in flat.items() if k != "through"})


def summarize(folder):
    trials = {}
    reference = None
    missing = []
    deferred = None
    digest = (folder / "binary.sha256").read_text().strip()
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Missing binary identity")
    for arm in ("shipping", "defer", "plan", "window"):
        trials[arm] = []
        for n in (1, 2):
            path = folder / f"{n}-{arm}.log"
            proof, m = read_run(path)
            if reference is None:
                reference = proof
            if proof != reference:
                raise ValueError(
                    f"{path}: input, order, recall, WAL or output size changed"
                )
            if arm != "shipping" and deferred is None:
                deferred = m["deferred_patches"]
            if m["deferred_patches"] != (0 if arm == "shipping" else deferred):
                raise ValueError(f"{path}: different deferred work")
            for name, metric in (
                ("plan", "scan_plan_calls"),
                ("window", "window_calls"),
            ):
                if name != arm and m[metric]:
                    raise ValueError(f"{path}: unexpected {metric}")
                if name == arm and not m[metric]:
                    missing.append(path.name)
            trials[arm].append(m)
    screens = {}
    for arm in ("defer", "plan", "window"):
        controls = trials["shipping"] + ([] if arm == "defer" else trials["defer"])
        screens[arm] = {
            key: max(m[key] for m in trials[arm]) < min(m[key] for m in controls)
            for key in ("reads", "build_ns", "wall_ns")
        }
    return {
        "binary_sha256": digest,
        "proof": reference,
        "inactive": missing,
        "trials": trials,
        "beats_controls": screens,
    }


if __name__ == "__main__":
    result = summarize(Path(sys.argv[1]))
    print(json.dumps(result, indent=2))
    sys.exit(2 if result["inactive"] else 0)
