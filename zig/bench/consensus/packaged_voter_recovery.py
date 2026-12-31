# SPDX-License-Identifier: Apache-2.0
"""Exercise encrypted QuePaxa voter replacement using one packaged Antfly executable."""

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile


sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts"))
from recovery.key_dependency import DIRECTORY_REPORTS  # noqa: E402
from recovery.quepaxa import data_store_count  # noqa: E402


SCENARIOS = {
    "repeated-compacted": (
        "--repeated-compacted-voter-replacement",
        "quepaxa-compacted-history",
    ),
    "split": ("--split-after-voter-replacement", "quepaxa-successor-split"),
    "five-drain": ("--five-voter-replacement", "quepaxa-five-drain"),
    "five-outage": ("--five-voter-outage-replacement", "quepaxa-five-outage"),
}


def digest(binary):
    with binary.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def require_roster(scenario, stores, retained, journals):
    # The retired disk keeps every non-WAL store. A drain moves its WAL
    # into history, while an outage keeps the original WAL on disk.
    members, shards, archives = {
        "five-outage": (5, 1, 4),
        "five-drain": (5, 1, 5),
        "split": (3, 2, 2),
    }[scenario]
    if (
        len(stores) != members
        or any(count != data_store_count(shards) for count in stores.values())
        or journals != archives
        or retained != data_store_count(1) + members - 1
    ):
        raise ValueError("incomplete replacement voter or history coverage")


def rotation_summary(before, after, *, scenario=None):
    """Compare both audited phases before discarding the temporary keyrings."""

    def inventory(manifest):
        (scope,) = manifest["scopes"]
        rows = scope["resources"]
        by_ref = {row["resource"]["ref"]: row for row in rows}
        if not by_ref or len(by_ref) != len(rows):
            raise ValueError("empty or duplicate rotation inventory")
        # Old envelope-only drill fixtures omit the resource format.
        parents = {
            ref: row
            for ref, row in by_ref.items()
            if row["resource"].get("format", "directory_key") == "directory_key"
        }
        live = 0
        retained = {}
        for ref, row in by_ref.items():
            if ref in parents:
                continue
            if (
                row["resource"]["format"] not in DIRECTORY_REPORTS
                or "directory_use" in row
                or "voter_recovery" in row
                or len(row["components"]) != 1
                or not row.get("sha256")
                or any(part in ("", ".", "..") for part in ref.split("/"))
            ):
                raise ValueError("invalid rotation artifact")
            # ReplicaIndexes appends the relative file name to the owner's
            # reference. An independent journal is nested under its table but
            # uses its own key. Owners and keys can recur on different disks.
            prefix = ref.rpartition("/")[0]
            while prefix and prefix not in parents:
                prefix = prefix.rpartition("/")[0]
            if not prefix:
                raise ValueError("missing rotation artifact owner")
            parent = parents[prefix]
            envelope, transfer = directory(parent)
            (item,) = row["components"]
            if (
                # A successor WAL can also pin the predecessor snapshot.
                # Its WAL segments still depend on the directory envelope,
                # never on one of the nested snapshot keys.
                (
                    transfer
                    and (
                        row["resource"]["format"]
                        not in ("directory_wal_segment", "directory_manifest_artifact")
                        or item["role"] != "directory"
                    )
                )
                or item["role"]
                not in ("directory", "graph_forward", "graph_reverse", "change_journal")
                or any(
                    item.get(field) != envelope.get(field)
                    for field in (
                        "envelope",
                        "key_reference",
                        "key_version",
                        "matched_retiring_keys",
                    )
                )
            ):
                raise ValueError(
                    f"rotation artifact differs from directory: {ref} "
                    f"({row['resource']['format']}, {item['role']}, {sorted(transfer)})"
                )
            if parent["directory_use"] == "retained":
                # Rewrapping changes only the envelope. File membership,
                # ciphertext, index role and content identity must survive.
                retained[ref] = (
                    prefix,
                    row["resource"],
                    row["sha256"],
                    item["role"],
                    item.get("member"),
                )
            else:
                # Writes and compaction can change the live file set while
                # the validated voter and its wrapping key remain unchanged.
                live += 1
        return parents, live, retained

    def directory(row):
        components = {item["role"]: item for item in row["components"]}
        if len(components) != len(row["components"]) or "directory" not in components:
            raise ValueError("invalid directory components")
        return components.pop("directory"), components

    original, live_before, retained_before = inventory(before)
    current, live_after, retained_after = inventory(after)
    if retained_before != retained_after:
        raise ValueError("retained artifact inventory changed")
    if original.keys() != current.keys():
        raise ValueError("rotation inventory changed")
    voters = Counter()
    store_ids = set()
    cohort = None
    retained = journals = 0
    for ref, first in original.items():
        last = current[ref]
        old, previous = directory(first)
        new, current_transfer = directory(last)
        owner = old["envelope"]["member"]
        if previous or current_transfer:
            history = first["directory_use"] == "retained" and owner.startswith(
                "quepaxa-history-archive/"
            )
            active = first["directory_use"] == "live_voter" and owner.startswith(
                "quepaxa-wal/"
            )
            if (
                not (history or active)
                or previous != current_transfer
                or set(previous)
                not in (
                    {"payload", "primary", "witness"},
                    {"payload", "primary", "witness", "frozen"},
                )
                or any(item["matched_retiring_keys"] for item in previous.values())
            ):
                raise ValueError(
                    "changed or unresolved history transfer or voter snapshot"
                )
        if (
            first["directory_use"] != last["directory_use"]
            or owner != new["envelope"]["member"]
            or new["matched_retiring_keys"]
        ):
            raise ValueError("directory owner, use or retirement mismatch")
        if first["directory_use"] == "live_voter":
            if (
                first["sha256"] != last["sha256"]
                or old != new
                or any(
                    first["voter_recovery"][k] != last["voter_recovery"][k]
                    for k in ("cluster", "rollout", "voter", "store_id")
                )
            ):
                raise ValueError("live store changed during retained rotation")
            proof = first["voter_recovery"]
            identity = (proof["cluster"], proof["rollout"])
            if cohort is None:
                cohort = identity
            if cohort != identity or proof["store_id"] in store_ids:
                raise ValueError("mixed rotation or repeated live store")
            store_ids.add(proof["store_id"])
            voters[proof["voter"]] += 1
        elif first["directory_use"] == "retained":
            if (
                old["matched_retiring_keys"] != [old["key_reference"]]
                or old["key_reference"] == new["key_reference"]
                or first["sha256"] == last["sha256"]
            ):
                raise ValueError("retained directory was not rewrapped")
            retained += 1
            journals += owner.startswith("quepaxa-history-archive/")
        else:
            raise ValueError("unknown directory use")
    if not voters or not journals:
        raise ValueError("missing voter or archive evidence")
    if scenario is not None:
        require_roster(scenario, voters, retained, journals)
    summary = dict(
        voters=len(voters),
        live_directories=len(current) - retained,
        retained_directories=retained,
        sealed_journals=journals,
        dependencies_before=retained + len(retained_before),
        dependencies_after=0,
    )
    if live_before or live_after or retained_before:
        summary.update(
            live_artifacts_before=live_before,
            live_artifacts_after=live_after,
            retained_artifacts=len(retained_before),
        )
    return summary


def exercise(binary, mode, scenario):
    with tempfile.TemporaryDirectory(prefix="antfly-voters-") as directory:
        root = Path(directory)
        env = {k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_")}
        env["ANTFLY_VOTER_PACKAGE"] = str(binary)
        # exec preserves the PID used for the drill's process failure injections.
        for role in ("metadata", "data"):
            launcher = root / role
            launcher.write_text(
                f'#!/bin/sh\nexec "$ANTFLY_VOTER_PACKAGE" {role} "$@"\n'
            )
            launcher.chmod(0o700)
        for role in ("WAL", "METADATA", "DATA", "PRIMARY", "DATA_SNAPSHOT"):
            path = root / f"{role}.json"
            key_id = secrets.token_hex(16)
            path.touch(mode=0o600)
            path.write_text(
                json.dumps(
                    {
                        "active": key_id,
                        "keys": [{"id": key_id, "key": secrets.token_hex(32)}],
                    }
                )
            )
            env[f"ANTFLY_QUEPAXA_{role}_KEYRING"] = str(path)
        env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"] = secrets.token_hex(16)
        work = root / "cluster"
        command = [
            sys.executable,
            "-E",
            "-B",
            "-u",
            Path(__file__).with_name("hosted_catalog_recovery.py"),
            root / "metadata",
            "--root",
            work,
            "--data-binary",
            root / "data",
            "--metadata-backend",
            "quepaxa",
            "--quepaxa-data",
            SCENARIOS[scenario][0],
            "--verify-encrypted-replacement",
            binary,
        ]
        if mode == "relational":
            command.append("--relational-replacement")
        subprocess.run(command, env=env, check=True, stdout=sys.stderr)
        if scenario == "repeated-compacted":
            return json.loads((work / "compacted-history-evidence.json").read_bytes())
        return rotation_summary(
            *(
                json.loads((work / phase / "dependency-manifest.json").read_bytes())
                for phase in ("rotation-evidence", "retained-rotation-evidence")
            ),
            scenario=scenario,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument(
        "--mode", choices=("document", "relational", "both"), default="both"
    )
    parser.add_argument("--scenario", choices=SCENARIOS, default="split")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    modes = ["document", "relational"] if args.mode == "both" else [args.mode]
    if digest(binary) != args.binary_sha256:
        parser.error("unexpected packaged binary digest")
    scripts = Path(__file__).resolve().parents[3] / "scripts"
    for verifier in (
        "verify_retained_backup_keys.py",
        "verify_key_retirement_evidence.py",
    ):
        subprocess.run(
            [sys.executable, "-E", "-B", scripts / verifier, "--help"],
            check=True,
            stdout=subprocess.DEVNULL,
            timeout=30,
        )
    rotations = {}
    for mode in modes:
        print(f"Verifying encrypted {mode} recovery", file=sys.stderr, flush=True)
        rotations[mode] = exercise(binary, mode, args.scenario)
        if digest(binary) != args.binary_sha256:
            raise RuntimeError("package changed during recovery")
    print(
        json.dumps(
            dict(
                audit=SCENARIOS[args.scenario][1],
                binary_sha256=args.binary_sha256,
                modes=modes,
                **(
                    {"history": rotations}
                    if args.scenario == "repeated-compacted"
                    else {"rotations": rotations}
                ),
                status="verified",
            )
        )
    )


if __name__ == "__main__":
    main()
