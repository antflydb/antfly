# SPDX-License-Identifier: Apache-2.0
"""Export or replay two complete rounds of the matched hosted comparison."""

import argparse
import json
import re
from pathlib import Path

from hosted_failover_comparison import PROFILES, TrialSummary, arguments, digest


def trial_order():
    for repeat, engines in enumerate((("raft", "quepaxa"), ("quepaxa", "raft")), 1):
        for profile in PROFILES:
            for engine in engines:
                yield repeat, profile, engine


def check_storage(storage):
    if set(storage) != {"data", "metadata"}:
        raise ValueError("Expected both voter roles")
    for role, ids in (
        ("metadata", {"1", "2", "3"}),
        ("data", {"data-100", "data-101", "data-102"}),
    ):
        sizes = storage[role]
        voters = sizes["voters"]
        if (
            set(voters) != ids
            or any(type(n) is not int or n <= 0 for n in voters.values())
            or sum(voters.values()) != sizes["total_bytes"]
        ):
            raise ValueError(f"Incomplete {role} storage")
        if ("allocated_voter_bytes" in sizes) != ("allocated_total_bytes" in sizes):
            raise ValueError(f"Incomplete {role} allocation")
        if "allocated_voter_bytes" in sizes:
            blocks = sizes["allocated_voter_bytes"]
            # Hard-linked files may be shared between voters.
            if (
                set(blocks) != ids
                or any(type(n) is not int or n < 0 for n in blocks.values())
                or not max(blocks.values())
                <= sizes["allocated_total_bytes"]
                <= sum(blocks.values())
            ):
                raise ValueError(f"Inconsistent {role} allocation")


def replay(trials, pairs=75):
    """Reject missing samples, mixed builds and changes to the matched workload."""
    if not trials:
        raise ValueError("Empty comparison")
    summary = TrialSummary()
    first = trials[0]
    identity = {
        name: first[name]
        for name in ("commit", "binary_sha256", "cooldown_seconds", "trace_append_sync")
    }
    if (
        not re.fullmatch("[0-9a-f]{40}", identity["commit"])
        or not re.fullmatch("[0-9a-f]{64}", identity["binary_sha256"])
        or type(identity["cooldown_seconds"]) is not int
        or identity["cooldown_seconds"] < 0
        or type(identity["trace_append_sync"]) is not bool
        or pairs < 1
    ):
        raise ValueError("Invalid comparison settings")
    for trial, (repeat, profile, engine) in zip(trials, trial_order(), strict=True):
        label = f"{repeat}-{profile}-{engine}"
        if (
            trial["label"] != label
            or trial["round"] != repeat
            or trial["profile"] != profile
            or trial["engine"] != engine
            or any(
                type(trial[key]) is not type(value) or trial[key] != value
                for key, value in identity.items()
            )
            or trial["arguments"] != arguments("antfly", engine, profile, pairs)[6:]
        ):
            raise ValueError(f"Unexpected trial or settings at {label}")
        storage = trial["retained_storage"]
        check_storage(storage)
        rows = trial["observations"]
        if not identity["trace_append_sync"] and any(
            field in row.get("voter_resources", {}).get(role, {})
            for row in rows
            for role in ("cluster", "metadata", "data")
            for field in ("append_sync_calls", "append_sync_ns")
        ):
            raise ValueError(f"Instrumented baseline at {label}")
        summary.add(
            label,
            profile,
            engine,
            rows,
            storage,
            pairs,
            trace=identity["trace_append_sync"],
        )
    return {**identity, "pairs_per_client": pairs, **summary.report()}


def export(directory, binary, commit, pairs):
    report = json.loads((directory / "comparison.json").read_text())
    sha = digest(binary)
    if sha != report["binary_sha256"]:
        raise ValueError("Comparison used a different executable")
    trials = []
    for trial, (repeat, profile, engine) in zip(
        report["trials"], trial_order(), strict=True
    ):
        label = f"{repeat}-{profile}-{engine}"
        command = trial["command"]
        if (
            trial["label"] != label
            or command[3] != command[5]
            or command[4] != "--data-binary"
            or not Path(command[3]).samefile(binary)
        ):
            raise ValueError(f"Unexpected role binaries or order at {label}")
        rows = [
            json.loads(line)
            for line in (directory / f"{label}.log").read_text().splitlines()
            if line.startswith("{")
        ]
        if rows != trial["observations"]:
            raise ValueError(f"Log does not match report at {label}")
        trials.append(
            {
                "commit": commit,
                "binary_sha256": sha,
                "profile": profile,
                "engine": engine,
                "round": repeat,
                "label": label,
                "cooldown_seconds": trial["cooldown_seconds"],
                "trace_append_sync": report["trace_append_sync"],
                "arguments": command[6:],
                "observations": rows,
                "retained_storage": trial["retained_storage"],
            }
        )
    summary = replay(trials, pairs)
    for key in ("trial_medians", "catalog_totals"):
        if summary[key] != report[key]:
            raise ValueError(f"Cannot reproduce {key}")
    return trials


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--pairs-per-client", type=int, default=75)
    parser.add_argument("--from-comparison", type=Path)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--commit")
    options = parser.parse_args()
    inputs = (options.from_comparison, options.binary, options.commit)
    if any(inputs):
        if not all(inputs):
            parser.error("Export requires --from-comparison, --binary and --commit")
        trials = export(*inputs, options.pairs_per_client)
        payload = "".join(
            json.dumps(row, allow_nan=False, separators=(",", ":")) + "\n"
            for row in trials
        )
        # Only portable observations belong in source control.
        if re.search(r"[/@]|[a-zA-Z]:\\", payload):
            raise ValueError("Unexpected address or path in observations")
        with options.archive.open("x") as stream:
            stream.write(payload)
    trials = [json.loads(row) for row in options.archive.read_text().splitlines()]
    print(
        json.dumps(replay(trials, options.pairs_per_client), allow_nan=False, indent=2)
    )


if __name__ == "__main__":
    main()
