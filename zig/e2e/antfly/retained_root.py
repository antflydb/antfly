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

"""Independent retirement evidence for the packaged filesystem stores."""

import hashlib
import json
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path


def _verify_fleet_recovery(binary, inventory, audit, keyring):
    """Reopen independent restored copies with the correct generation's keyring."""
    base = inventory.parent
    report = base / "roots.audit.json"
    report.write_text(json.dumps(audit))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    roots = {}
    for copy in json.loads(inventory.read_bytes())["copies"]:
        ref = copy["ref"]
        restored = shutil.copytree(base / copy["path"], base / f"restored-{ref}")
        ring = base / "historical.keys" if ref == "historical" else keyring
        roots[ref] = dict(path=restored.name, keyring=str(ring))
    inputs = base / "mounts.json"
    inputs.write_text(
        json.dumps(
            dict(
                version=1,
                scopes=dict(
                    roots=dict(
                        inventory=inventory.name, inventory_sha256=digest, roots=roots
                    )
                ),
            )
        )
    )
    drill = base / "roots.recovery.json"
    verifier = (
        Path(__file__).resolve().parents[3] / "scripts/verify_artifact_recovery.py"
    )
    command = [
        sys.executable,
        verifier,
        inputs,
        "--antfly",
        binary,
        "--recovery-identity",
        "test",
    ]
    # A distinct directory containing a hard-linked envelope is still
    # dependent on the original inode. Try the same bytes both ways.
    marker = base / roots["historical"]["path"] / "artifact.key"
    source = base / "retained-first" / "artifact.key"
    assert marker.read_bytes() == source.read_bytes()
    marker.unlink()
    marker.hardlink_to(source)
    rejected = subprocess.run(command, capture_output=True, timeout=60)
    assert rejected.returncode == 2
    assert json.loads(rejected.stdout) == {
        "status": "unverified",
        "reason": "artifact_recovery_failed",
    }
    marker.unlink()
    shutil.copy2(source, marker)
    drill.write_bytes(subprocess.check_output(command, timeout=60))
    plan = base / "retirement.json"
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                not_before=audit["started_at"],
                valid_until=(
                    datetime.now(timezone.utc) + timedelta(minutes=5)
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                fleet_retiring_keys=["first"],
                artifact_recovery=dict(
                    path=drill.name,
                    recovery_identity="test",
                    sha256=hashlib.sha256(drill.read_bytes()).hexdigest(),
                ),
                scopes=[
                    dict(
                        id="roots",
                        audit="retained-backup-keys",
                        scope=dict(repository_roots=[], directory_envelope_roots=[]),
                        inventory=inventory.name,
                        inventory_sha256=digest,
                        report=report.name,
                        retiring_keys=["first"],
                        retiring_archive_ciphers=[],
                    )
                ],
            )
        )
    )
    script = (
        Path(__file__).resolve().parents[3]
        / "scripts/verify_key_retirement_evidence.py"
    )
    result = subprocess.run(
        [sys.executable, script, plan], capture_output=True, timeout=30
    )
    assert result.returncode == 1, (result.stdout, result.stderr)
    fleet = json.loads(result.stdout)["fleet"]
    assert fleet["artifact_recovery"]["status"] == "verified"
    assert fleet["artifact_recovery"]["copy_count"] == 2
    assert [row["ref"] for row in fleet["keys"][0]["dependencies"]] == ["historical"]


def check_retained_root(binary, root, namespace, keyring, active_key, *, spool=False):
    staged = root.parent / f"retained-{active_key}"
    root = shutil.copytree(root, staged)
    command, option, fmt = (
        ("verify-pgwire-spool", "--spool-keyring", "pgwire_spool")
        if spool
        else ("verify-artifacts", "--artifact-keyring", "artifact_root")
    )
    verify = [binary, "storage", command, root, namespace, keyring]
    report = json.loads(subprocess.check_output(verify, timeout=30))
    assert report["format"] == fmt and report["namespace"] == namespace
    assert report["wrapping_key_id"] == active_key
    assert (
        report["envelope_sha256"]
        == hashlib.sha256((root / "artifact.key").read_bytes()).hexdigest()
    )
    # Independent framing check for the complete retained tree, fences included.
    files = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}
    leaves = sorted(
        hashlib.sha256(
            path.relative_to(root).as_posix().encode() + hashlib.sha256(data).digest()
        ).digest()
        for path, data in files.items()
    )
    assert (
        report["sha256"]
        == hashlib.sha256(
            b"antfly/artifact-inventory/v1\0" + b"".join(leaves)
        ).hexdigest()
    )
    assert report["physical_bytes"] == sum(map(len, files.values()))
    assert report["file_count"] == len(files)
    assert (
        sum(report["object_cipher_counts"].values()) == report["verified_object_count"]
    )
    assert (
        subprocess.run(
            [*verify, "--max-input-bytes", str(report["physical_bytes"] - 1)],
            capture_output=True,
            timeout=30,
        ).returncode
        != 0
    )
    inventory = root.parent / f"retained-{active_key}.json"
    copy = {
        field: report[field]
        for field in ("format", "namespace", "sha256", "envelope_sha256")
    }
    inventory.write_text(
        json.dumps(
            {"version": 1, "copies": [dict(copy, ref="retained", path=root.name)]}
        )
    )

    def check(key, code, status, *extra):
        script = (
            Path(__file__).resolve().parents[3]
            / "scripts/verify_retained_backup_keys.py"
        )
        result = subprocess.run(
            [
                sys.executable,
                script,
                inventory,
                "--antfly",
                binary,
                option,
                keyring,
                "--retiring-key",
                key,
                *extra,
            ],
            capture_output=True,
            timeout=45,
        )
        assert result.returncode == code, (result.stdout, result.stderr)
        evidence = json.loads(result.stdout)
        assert evidence["status"] == status, result.stdout
        return evidence

    check(
        "first",
        1 if active_key == "first" else 0,
        "retirement_dependency" if active_key == "first" else "verified_clear",
    )
    if active_key == "first":
        # Removing an otherwise valid file must invalidate the pinned tree.
        payloads = [path for path in files if files[path][-84:-80] == b"AFSR"]
        assert len(payloads) == report["verified_object_count"]
        floors = [
            path
            for path in files
            if path.parent.name == "floors"
            and path.parent.parent.name == ".upload-fences-v1"
        ]
        for path in payloads[:1] + floors[:1]:
            original = files[path]
            try:
                path.unlink()
                check("unrelated", 2, "unverified")
                path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
                assert (
                    subprocess.run(verify, capture_output=True, timeout=30).returncode
                    != 0
                )
            finally:
                path.write_bytes(original)
        shutil.copy2(keyring, root.parent / "historical.keys")
    else:
        # Rewrapping the live store cannot release a retained older generation.
        historical = json.loads((root.parent / "retained-first.json").read_text())[
            "copies"
        ][0]
        historical.update(ref="historical", recovery_profile="historical")
        profiles = root.parent / "profiles.json"
        profiles.write_text(json.dumps({"historical": {"keyring": "historical.keys"}}))
        inventory.write_text(
            json.dumps(
                {
                    "version": 1,
                    "copies": [historical, dict(copy, ref="current", path=root.name)],
                }
            )
        )
        evidence = check(
            "first", 1, "retirement_dependency", "--keyring-profiles", profiles
        )
        _verify_fleet_recovery(binary, inventory, evidence, keyring)
        assert {item["ref"]: item["status"] for item in evidence["copies"]} == {
            "historical": "requires_key",
            "current": "verified_other_key",
        }
    return report
