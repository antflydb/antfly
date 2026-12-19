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

"""Preserve a matched, seeded VectorDBBench shipping run for offline reuse."""

import argparse
import json
import os
import shutil
import tempfile
from pathlib import Path

from passage_write_stall import summary
from vdb_compare import (
    MATCH,
    _schedule,
    check,
    inserted,
    partial_ingestion,
    read,
    verified_cap,
)
from vdb_scale import valid_read_iops, MATCHED_LIMITS, serving_phases
from vdb_scale_inputs import digest

DRIVER_FILES = (
    "vdb_scale.py",
    "vdb_compare.py",
    "vdb_snapshot.py",
    "vdb_scale_inputs.py",
    "vdb_scale_sha256.json",
    "passage_lifecycle.py",
    "passage_write_stall.py",
)
RECEIPTS = (
    "summary.json",
    "progress.jsonl",
    "validation.jsonl",
    "writes_ms.json",
    "write_intervals_s.json",
    "reads.json",
    "server.log",
    "effort.json",
    "restart-rankings.json",
)


def load(path):
    return json.loads(path.read_text())


def key(receipt):
    check(not receipt.get("trace_inserts"), "write trace is diagnostic only")
    check(not receipt.get("diagnostic_only"), "diagnostic cannot be a control")
    inserted(receipt)
    cap = receipt.get("read_cap", {}).get("initial")
    check(isinstance(cap, dict), "preflight incomplete, no verified read cap")
    check(
        valid_read_iops(cap.get("riops"))
        and cap.get("device")
        and cap.get("path")
        and MATCHED_LIMITS.items() <= cap.items(),
        "invalid VM limits",
    )
    check(
        receipt.get("seed_sha256") and all(receipt.get(k) for k in MATCH),
        "missing control identity",
    )
    return {
        **{k: receipt[k] for k in MATCH},
        **(
            {"posting_probe": receipt["posting_lifecycle"]["probe_sha256"]}
            if "posting_lifecycle" in receipt
            else {}
        ),
        "initial_rows": receipt["initial_rows"],
        "seed_sha256": receipt["seed_sha256"],
        "cap": cap,
        "async_witness": receipt.get("async_witness", False),
        "profile_scans": receipt.get("profile_scans", False),
        **({"audit_mode": receipt["audit_mode"]} if "audit_mode" in receipt else {}),
    }


def check_control(receipt):
    check(
        receipt["arm"] == "shipping" and receipt["flags"] == [],
        "not a shipping control",
    )
    return key(receipt)


def inventory(root):
    result = {}
    for path in sorted(root.rglob("*")):
        check(not path.is_symlink(), "symlink in control")
        if path.is_dir() or path == root / "manifest.json":
            continue
        check(path.is_file(), "unexpected control artifact")
        result[str(path.relative_to(root))] = digest(path)
    return result


def seal(dest, files, identity, expected=None):
    check(not dest.exists(), "control already exists")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
        root = Path(temp) / "sealed"
        root.mkdir(mode=0o700)
        hashes = {}
        for name, source in files.items():
            check(
                source.is_file() and not source.is_symlink(),
                "missing or linked artifact",
            )
            target = root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            hashes[name] = (
                expected[name] if expected and name in expected else digest(source)
            )
            shutil.copyfile(source, target)
        check(inventory(root) == hashes, "control copy mismatch")
        manifest = {"version": 1, "identity": identity, "sha256": hashes}
        (root / "manifest.json").write_text(
            json.dumps(manifest, sort_keys=True, indent=2) + "\n"
        )
        root.rename(dest)


def checked(root):
    m = load(root / "manifest.json")
    check(
        not root.is_symlink() and m["version"] == 1 and m["sha256"] == inventory(root),
        "control checksum mismatch",
    )
    return m


def prepare(root, trial, binary, bench, seed, oracle):
    r = load(trial / "summary.json")
    identity = check_control(r)
    files = {f"bench/{name}": bench / name for name in DRIVER_FILES}
    files.update(
        {
            "antfly": binary,
            "oracle.json": oracle,
            "seed/seed.json": seed / "seed.json",
            "seed/ids.bin": seed / "ids.bin",
        }
    )
    expected = {
        "antfly": r["binary_sha256"],
        "oracle.json": r["oracle_sha256"],
        "seed/seed.json": r["seed_sha256"],
        "seed/ids.bin": load(seed / "seed.json")["ids_sha256"],
        "bench/vdb_scale.py": r["driver_sha256"],
        "bench/vdb_scale_sha256.json": r["input_manifest_sha256"],
    }
    if "posting_probe" in identity:
        files["bench/vdb_retirement.py"] = bench / "vdb_retirement.py"
        expected["bench/vdb_retirement.py"] = identity["posting_probe"]
    seal(root / "inputs", files, identity, expected)


def capture(root, trial):
    # Called only after the load driver exits. Preserve failed and partial
    # receipts too. Only verify() can admit a lifecycle for comparison.
    inputs = checked(root / "inputs")
    identity = check_control(load(trial / "summary.json"))
    check(identity == inputs["identity"], "control identity changed")
    files = {name: trial / name for name in RECEIPTS if (trial / name).exists()}
    if trial.with_suffix(".log").is_file():
        files["driver.log"] = trial.with_suffix(".log")
    seal(root / "shipping", files, identity)


def matched(root, candidate):
    inputs = checked(root / "inputs")
    frozen = checked(root / "shipping")
    receipt = load(root / "shipping/summary.json")
    identity = check_control(receipt)
    check(
        identity == inputs["identity"] == frozen["identity"], "control identity changed"
    )
    if candidate is not None:
        other = load(candidate / "summary.json")
        settings = key(other)
        mismatched = sorted(
            k
            for k in identity.keys() | settings.keys()
            if k not in identity or k not in settings or identity[k] != settings[k]
        )
        check(not mismatched, "different trial settings: " + ", ".join(mismatched))
        if set(other["read_cap"]) != {"initial"}:
            verified_cap(
                other,
                identity["cap"]["device"],
                restart="reopened" in other["read_cap"],
            )
    device = identity["cap"]["device"]
    return receipt, device


def prefix(root, candidate):
    control, _ = matched(root, candidate)
    other = load(candidate / "summary.json")
    check(other["arm"] != "shipping", "expected alternative arm")
    check(
        control.get("ordered_sha256")
        and control["ordered_sha256"] == other.get("ordered_sha256"),
        "changed serving rankings",
    )
    return prefix_metrics(
        root / "shipping", control, candidate, other, (control["arm"], other["arm"])
    )


def prefix_metrics(base, control, candidate, other, labels):
    rows = min(control["acknowledged"], other["acknowledged"])
    check(
        0 < rows < inserted(control) and rows % control["batch"] == 0,
        "expected a partial control or candidate",
    )
    return matched_ingestion(base, control, candidate, other, labels)


def matched_ingestion(base, control, candidate, other, labels):
    """Compare the same writes and the same arrivals independently of drain."""
    rows = min(control["acknowledged"], other["acknowledged"])
    batch = control["batch"]
    check(
        batch > 0
        and batch == other["batch"]
        and 0 < rows <= inserted(control) == inserted(other)
        and (rows == inserted(control) or rows % batch == 0),
        "incompatible ingestion boundaries",
    )
    # The 250K workload ends in a 16-row batch. Its latency and closing
    # acknowledgement belong to ingestion even if replay never converges.
    batches = (rows + batch - 1) // batch
    report = {"diagnostic_only": True, "common_acknowledged": rows}
    windows = []
    for label, (path, r) in zip(
        labels, ((base, control), (candidate, other)), strict=True
    ):
        partial = r["acknowledged"] < inserted(r)
        samples, writes, _, intervals = _schedule(path, r, partial=partial)
        check(intervals, "missing timed intervals")
        end = intervals[batches - 1][1]
        check(end > 0, "invalid prefix duration")
        windows.append((samples, end))
        report[label] = {
            "total_acknowledged": r["acknowledged"],
            "seconds_to_prefix": end,
            "acknowledged_rows_s": rows / end,
            "writes_ms": summary(writes[:batches]),
            "through_prefix": serving_phases(samples, end)["ingestion"],
            "all_arrivals": r["arrivals"],
            "all_skips": r["skips"],
            "all_errors": r["errors"],
            "unconfirmed_write": "unconfirmed_batch" in r,
        }
    # The same number of writes can take different times. Also show identical
    # scheduled query positions through the earlier of the two boundaries.
    common = min(end for _, end in windows)
    report["common_seconds"] = common
    for label, (samples, _) in zip(labels, windows, strict=True):
        report[label]["common_schedule"] = serving_phases(samples, common)["ingestion"]
    return report


def verify(root, candidate=None):
    receipt, device = matched(root, candidate)
    if receipt["acknowledged"] < inserted(receipt):
        check(candidate is None, "interrupted control cannot qualify a candidate")
        diag = partial_ingestion(root / "shipping", device)
        return {
            "verified_archive": True,
            "diagnostic_only": True,
            "serving_passed": False,
            "acknowledged": diag["acknowledged"],
            "skips": receipt["skips"],
            "errors": receipt["errors"],
        }
    verified_cap(receipt, device)
    r, metrics = read(root / "shipping", device)
    check(
        "_ranking_proof" in r and "effort_sweep" in metrics,
        "missing ordered or recall probes",
    )
    return {
        "verified_archive": True,
        "diagnostic_only": bool(r.get("profile_scans")),
        "serving_passed": r["complete"],
        "acknowledged": r["acknowledged"],
        "skips": r["skips"],
        "errors": r["errors"],
        "through_catchup_rows_s": metrics["rows_per_s_through_catchup"],
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    actions = parser.add_subparsers(dest="action", required=True)
    start = actions.add_parser("prepare")
    for name in ("trial", "binary", "bench", "seed", "oracle"):
        start.add_argument(name, type=Path)
    actions.add_parser("capture").add_argument("trial", type=Path)
    actions.add_parser("prefix").add_argument("candidate", type=Path)
    actions.add_parser("verify").add_argument("--candidate", type=Path)
    a = parser.parse_args()
    if a.action == "prepare":
        prepare(a.root, a.trial, a.binary, a.bench, a.seed, a.oracle)
    elif a.action == "capture":
        capture(a.root, a.trial)
    elif a.action == "prefix":
        print(json.dumps(prefix(a.root, a.candidate)))
    else:
        print(json.dumps(verify(a.root, a.candidate)))
