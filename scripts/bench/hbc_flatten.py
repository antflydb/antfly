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


def phase_costs(text, cold):
    phases = ("overlay", "topology", "scans", "directory", "seal_readers_publish")
    records = [
        dict(item.split("=") for item in line.split()[1:])
        for line in text.splitlines()
        if line.startswith("checkpoint_flatten_phase ")
    ]
    if tuple(row["phase"] for row in records) != phases or any(
        int(row["through"]) != cold["through"] for row in records
    ):
        raise ValueError("missing or mismatched full rewrite phase")
    counters = ("reads", "read_bytes", "writes", "write_bytes")
    costs = {row["phase"]: {key: int(row[key]) for key in counters} for row in records}
    for key in counters:
        samples = [row[key] for row in costs.values()]
        if min(samples) < 0 or sum(samples) != cold[key]:
            raise ValueError("unbalanced full rewrite counters")
    return costs


def refault_proof(text, cold, flat, evicted, phase="scan"):
    markers = re.findall(
        r"^checkpoint_(?:scan|centroid|topology)_refault .*", text, re.MULTILINE
    )
    pages = sum(
        int(v)
        for v in re.findall(
            r"^checkpoint_evicted through=\d+ pages=(\d+) ", text, re.MULTILINE
        )
    )
    if not pages or markers != (
        [f"checkpoint_{phase}_refault through={cold['through']} pages={pages}"]
        if evicted
        else []
    ):
        raise ValueError(f"unexpected {phase} eviction")
    hashes = re.findall(r"^checkpoint_flatten_hash .*", text, re.MULTILINE)
    if len(hashes) != 1 or not re.fullmatch(
        rf"checkpoint_flatten_hash through={cold['through']} bytes={flat['written']} sha256=[0-9a-f]{{64}}",
        hashes[0],
    ):
        raise ValueError("missing full checkpoint hash")
    return hashes[0]


def centroid_costs(record, cold, enabled):
    data = {k: int(v) for k, v in record.items()}
    topology = cold["phases"]["topology"]
    if (
        data["through"] != cold["through"]
        or data["enabled"] != int(enabled)
        or data["ranges"] < data["calls"]
        or not (
            0 <= data["calls"] * 8192 <= data["hint_bytes"] <= data["calls"] * 1048576
        )
        or data["hint_bytes"] % 4096
        or (not enabled and data["ranges"])
        or not (0 < data["wall_ns"] <= cold["wall_ns"])
        or any(not 0 <= data[key] <= topology[key] for key in ("reads", "read_bytes"))
    ):
        raise ValueError("invalid centroid subphase")
    return data


def node_costs(record, through, enabled, compact=False):
    data = {k: int(v) for k, v in record.items()}
    used, reserved = data["used"], data["reserved"]
    first, second = data["centroids"], data["scans"]
    if (
        data["through"] != through
        or data["enabled"] != int(enabled)
        or data.get("compact", 0) != int(compact)
        or (compact and not enabled)
        or not 0 <= first <= (reserved if compact else used) // 12
        or not 0 <= second <= (used // 13 if compact else first)
        or not 0 <= used <= 32 * 1024**2
        or not 0 <= reserved <= 32 * 1024**2
        or used > reserved
        or (not enabled and (reserved or used))
    ):
        raise ValueError("invalid node retention")
    return data


def check_membership_pair(control, candidate):
    """Hold the first pass fixed and require a longer second pass."""
    if (
        control["reserved"] != 128 * 1024
        or control["reserved"] != candidate["reserved"]
        or control["centroids"] != candidate["centroids"]
        or not control["centroids"]
        or candidate["scans"] <= max(control["scans"], candidate["centroids"])
    ):
        raise ValueError("no matched scan extension at the fixed node budget")


def private_reads(record, through, enabled):
    data = {k: int(v) for k, v in record.items()}
    calls, hits, size = (data[k] for k in ("batches", "hits", "bytes"))
    if (
        data["through"] != through
        or data["enabled"] != int(enabled)
        or min(data["scalar"], calls, hits, size) < 0
        or not calls <= hits <= 128 * calls
        or not calls <= size <= 1048576 * calls
        or (not enabled and calls)
    ):
        raise ValueError("inconsistent private scan reads")
    data["entries"] = data["scalar"] + calls + hits
    return data


def read_run(
    path,
    *,
    evicted=None,
    centroid_plan=None,
    topology_inputs=None,
    node_prefix=None,
    compact=False,
    scan_refault=False,
    private_plan=None,
    mixed=None,
    inserted=256,
):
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
    require(int(final["recall_total"]) == 800 and int(final["inserted"]) == inserted)
    require(0 <= int(final["recall_hits"]) <= 800)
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
    plain = 0
    if mixed is not None:
        counters = {k: int(v) for k, v in one("checkpoint_mixed").items()}
        plain = counters["plain"]
        require(
            counters["enabled"] == int(mixed) and counters["through"] == cold["through"]
        )
        require(
            counters["calls"] == calls
            and counters["bytes"] == flat["window_bytes"]
            and counters["used"] == flat["window_entries"]
        )
        require(
            0 <= plain <= counters["used"]
            and 0 <= counters["crossed"] <= counters["used"] - calls
        )
        require(counters["crossed"] <= 2 * min(plain, counters["used"] - plain))
        require(
            not flat["scan_plan_calls"]
            and not flat["scan_plan_bytes"]
            and (mixed or not plain)
        )
        cold["mixed"] = counters
    hints = flat["scan_plan_calls"]
    require(
        0
        <= calls
        <= flat["window_entries"]
        <= min(129 * calls, flat["deferred_patches"] + plain)
    )
    require(flat["window_entries"] <= flat["window_bytes"] <= 1048576 * calls)
    require(0 <= 8192 * hints <= flat["scan_plan_bytes"] <= 1048576 * hints)
    require(not hints or flat["deferred_patches"] > 0)
    if "checkpoint_flatten_phase " in text or "checkpoint_flatten_advice " in text:
        advice = {k: int(v) for k, v in one("checkpoint_flatten_advice").items()}
        require(advice.pop("through") == cold["through"])
        kinds = ["topology", "directory"]
        if "overlay_calls" in advice or "overlay_bytes" in advice:
            require("overlay_calls" in advice and "overlay_bytes" in advice)
            kinds.append("overlay")
        for kind in kinds:
            calls, size = advice[kind + "_calls"], advice[kind + "_bytes"]
            limit = 256 * 1024 if kind == "directory" else 1024 * 1024
            require(
                calls == size == 0
                or (0 < calls * 8192 <= size <= limit * calls and size % 4096 == 0)
            )
        cold.update(advice, phases=phase_costs(text, cold))
    proof = (fixture, order, final["recall_hits"], flat["wal"], flat["written"])
    if evicted is not None:
        phase = "scan" if centroid_plan is None or scan_refault else "centroid"
        if topology_inputs is not None:
            phase = "topology"
        proof += (refault_proof(text, cold, flat, evicted, phase),)
    if private_plan is not None or "checkpoint_cold_rows " in text:
        cold["private"] = private_reads(
            one("checkpoint_cold_rows"), cold["through"], bool(private_plan)
        )
    if mixed is not None:
        require("phases" in cold and flat["deferred_patches"] > 0)
        proof += (
            cold["private"]["entries"] + plain,
            flat["deferred_patches"],
            refault_proof(text, cold, flat, False),
        )
    if private_plan is not None:
        require(
            "phases" in cold
            and not flat["window_calls"]
            and flat["deferred_patches"] > 0
        )
        proof += (
            cold["private"]["entries"],
            flat["deferred_patches"],
            refault_proof(text, cold, flat, False),
        )
    if topology_inputs is not None or "checkpoint_topology_inputs " in text:
        record = one("checkpoint_topology_inputs")
        require(int(record["through"]) == cold["through"])
        require(int(record["enabled"]) == int(bool(topology_inputs)))
        ranges = int(record["ranges"])
        require(ranges >= 0 and (topology_inputs or not ranges))
        cold["borrowed_ranges"] = ranges
    if node_prefix is not None or "checkpoint_node_prefix " in text:
        cold["node_prefix"] = node_costs(
            one("checkpoint_node_prefix"), cold["through"], bool(node_prefix), compact
        )
    if centroid_plan is not None:
        cold["centroid"] = centroid_costs(
            one("checkpoint_centroid"), cold, centroid_plan
        )
    elif "checkpoint_centroid " in text:
        centroid_costs(one("checkpoint_centroid"), cold, False)
    return proof, dict(cold, **{k: v for k, v in flat.items() if k != "through"})


def summarize(folder):
    trials = {}
    reference = None
    missing = []
    deferred = None
    digest = (folder / "binary.sha256").read_text().strip()
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Missing binary identity")
    profile = (
        (folder / "profile").read_text().strip()
        if (folder / "profile").exists()
        else None
    )
    if profile == "overlay":
        for arm in ("shipping", "overlay", "combined", "all"):
            trials[arm] = []
            for n in (1, 2):
                path = folder / f"{n}-{arm}.log"
                proof, m = read_run(path, evicted=False)
                if reference is None:
                    reference = proof
                if reference != proof:
                    raise ValueError(
                        "full rewrite input, file hash, order or recall changed"
                    )
                planned = arm in ("combined", "all")
                if "phases" not in m or bool(m["deferred_patches"]) != planned:
                    raise ValueError("missing full rewrite phases or unexpected layout")
                if "overlay_calls" not in m:
                    raise ValueError("missing overlay advice counters")
                if arm in ("overlay", "all"):
                    if not m["overlay_calls"]:
                        missing.append(path.name + ":overlay")
                elif m["overlay_calls"]:
                    raise ValueError("unexpected overlay advice in control")
                if not planned and any(
                    m[k]
                    for k in ("topology_calls", "directory_calls", "scan_plan_calls")
                ):
                    raise ValueError("unexpected secondary planner in control")
                if planned and not m["topology_calls"]:
                    missing.append(path.name + ":topology")
                trials[arm].append(m)
        return dict(
            binary_sha256=digest, proof=reference, trials=trials, inactive=missing
        )
    if profile in ("private", "mixed"):
        prefix = int((folder / "prefix").read_text())
        if prefix not in (3840, 3968, 4092) and not (
            profile == "mixed" and prefix == 4064
        ):
            raise ValueError("invalid private prefix")
        pair = ("scalar", "batched") if profile == "private" else ("separate", "mixed")
        for arm in pair:
            trials[arm] = []
            for n in (1, 2):
                path = folder / f"{n}-{arm}.log"
                proof, m = read_run(
                    path,
                    private_plan=arm == "batched" if profile == "private" else None,
                    mixed=arm == "mixed" if profile == "mixed" else None,
                    inserted=4096 - prefix,
                )
                if reference is None:
                    reference = proof
                if reference != proof:
                    raise ValueError(
                        f"{path}: private rewrite changed output or workload"
                    )
                if arm == "mixed" and not m["mixed"]["crossed"]:
                    missing.append(path.name + ":no_crossing")
                if arm == "batched" and not m["private"]["hits"]:
                    missing.append(path.name + ":private_hits")
                trials[arm].append(m)
        a, b = (trials[label] for label in pair)
        return dict(
            binary_sha256=digest,
            prefix=prefix,
            proof=reference,
            inactive=missing,
            trials=trials,
            beats_controls={
                "reads": max(x["reads"] for x in b) < min(x["reads"] for x in a),
                "scan_reads": max(x["phases"]["scans"]["reads"] for x in b)
                < min(x["phases"]["scans"]["reads"] for x in a),
                "no_extra_bytes": max(x["read_bytes"] for x in b)
                <= min(x["read_bytes"] for x in a),
                "wall_ns": max(x["wall_ns"] for x in b) < min(x["wall_ns"] for x in a),
            },
        )
    if profile not in (
        None,
        "stages",
        "refault",
        "centroids",
        "topology",
        "nodes",
        "members",
    ):
        raise ValueError("unknown rewrite profile")
    stages = profile is not None
    members = profile == "members"
    nodes = profile == "nodes" or members
    centroids = nodes or profile == "centroids"
    topology = profile == "topology"
    refault = topology or centroids or profile == "refault"
    arms = (
        ("retained", "retainedinputs", "evicted", "evictedinputs")
        if refault
        else ("shipping", "defer", "plan", "combined" if stages else "window")
    )
    for arm in arms:
        trials[arm] = []
        for n in (1, 2):
            path = folder / f"{n}-{arm}.log"
            proof, m = read_run(
                path,
                evicted=arm.startswith("evicted") if refault else None,
                centroid_plan=(nodes or arm.endswith("inputs")) if centroids else None,
                node_prefix=(members or arm.endswith("inputs")) if nodes else None,
                compact=members and arm.endswith("inputs"),
                scan_refault=members,
                topology_inputs=arm.endswith("inputs") if topology else None,
            )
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
            if stages and "phases" not in m:
                raise ValueError(f"{path}: missing phase attribution")
            for name, metric in (
                ("plan", "scan_plan_calls"),
                ("window", "window_calls"),
                ("combined", "topology_calls"),
                ("combined", "directory_calls"),
            ):
                expected = (
                    name != "window"
                    if refault
                    else name == arm or (name == "plan" and arm == "combined")
                )
                if not expected and m.get(metric):
                    raise ValueError(f"{path}: unexpected {metric}")
                if expected and not m[metric]:
                    missing.append(path.name + ":" + metric)
            if topology and arm.endswith("inputs") and not m["borrowed_ranges"]:
                missing.append(path.name + ":borrowed_ranges")
            if members:
                if arm.endswith("inputs"):
                    control = trials[arm.removesuffix("inputs")][n - 1]
                    check_membership_pair(control["node_prefix"], m["node_prefix"])
            elif nodes and arm.endswith("inputs"):
                if not m["node_prefix"]["scans"]:
                    missing.append(path.name + ":node_prefix")
            elif centroids and (nodes or arm.endswith("inputs")):
                if not m["centroid"]["ranges"]:
                    missing.append(path.name + ":centroid_ranges")
                if arm.startswith("evicted") and not m["centroid"]["calls"]:
                    missing.append(path.name + ":centroid_calls")
            trials[arm].append(m)
    screens = {}
    if refault:
        measure_centroids = centroids and not members
        for base in ("retained", "evicted"):
            tests, controls = trials[base + "inputs"], trials[base]
            screens[base] = {
                "total_reads": max(x["reads"] for x in tests)
                < min(x["reads"] for x in controls),
                "no_extra_bytes": max(x["read_bytes"] for x in tests)
                <= min(x["read_bytes"] for x in controls),
                "build_ns": max(x["build_ns"] for x in tests)
                < min(x["build_ns"] for x in controls),
                "wall_ns": max(x["wall_ns"] for x in tests)
                < min(x["wall_ns"] for x in controls),
            }

            phase = "topology" if topology else "scans"

            def phase_reads(x):
                return (
                    x["centroid"]["reads"]
                    if measure_centroids
                    else x["phases"][phase]["reads"]
                )

            metric = (
                "centroid_reads"
                if measure_centroids
                else ("topology_reads" if topology else "scan_reads")
            )
            screens[base][metric] = max(map(phase_reads, tests)) < min(
                map(phase_reads, controls)
            )
    for arm in () if refault else arms[1:]:
        controls = trials["shipping"] + ([] if arm == "defer" else trials["defer"])
        if arm == "combined":
            controls += trials["plan"]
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
