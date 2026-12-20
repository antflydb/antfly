# SPDX-License-Identifier: Apache-2.0
"""Exercise encrypted QuePaxa voter replacement using one packaged Antfly executable."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile


SCENARIOS = {
    "split": ("--split-after-voter-replacement", "quepaxa-successor-split"),
    "five-drain": ("--five-voter-replacement", "quepaxa-five-drain"),
    "five-outage": ("--five-voter-outage-replacement", "quepaxa-five-outage"),
}


def digest(binary):
    with binary.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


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
        command = [
            sys.executable,
            "-E",
            "-B",
            "-u",
            Path(__file__).with_name("hosted_catalog_recovery.py"),
            root / "metadata",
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
    if args.scenario != "split":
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
    for mode in modes:
        print(f"Verifying encrypted {mode} recovery", file=sys.stderr, flush=True)
        exercise(binary, mode, args.scenario)
        if digest(binary) != args.binary_sha256:
            raise RuntimeError("package changed during recovery")
    print(
        json.dumps(
            dict(
                audit=SCENARIOS[args.scenario][1],
                binary_sha256=args.binary_sha256,
                modes=modes,
                status="verified",
            )
        )
    )


if __name__ == "__main__":
    main()
