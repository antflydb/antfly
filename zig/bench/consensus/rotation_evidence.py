# SPDX-License-Identifier: Apache-2.0
"""Reconcile a stopped QuePaxa rollout with subsequent cold recovery."""

import hashlib
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
UTC_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def audit_rotation(cli, root, incarnation, group, previous, current, live, retained):
    """Pin original keys and all physical copies before restarting any voter."""
    directory = root / "rotation-evidence"
    directory.mkdir()
    profiles = {}
    copies = []
    roster = []
    dependencies = {}
    refs = {}

    def key_id(path):
        return json.loads(path.read_bytes())["active"]

    targets = sorted(
        {key_id(ring) for rings in previous.values() for ring in rings.values()}
    )

    def include(path, owner, ring):
        ref = str(path.relative_to(root))
        profiles[ref] = {"keyring": str(ring.resolve())}
        envelope = (path / "directory.key").resolve(strict=True)
        copies.append(
            dict(
                ref=ref,
                format="directory_key",
                path=str(envelope),
                owner=owner,
                sha256=hashlib.sha256(envelope.read_bytes()).hexdigest(),
                recovery_profile=ref,
            )
        )
        return ref

    for voter, stores in live.items():
        selected = {}
        for path, owner, kind in stores:
            ring = current[voter][kind]
            ref = include(path, owner, ring)
            selected[ref] = key_id(ring)
            refs[ref] = path
        roster.append(
            dict(
                cluster=incarnation,
                rollout=f"{group}-2",
                voter=str(voter),
                scope_id="data",
                stores=selected,
            )
        )
    for path, owner, ring in retained:
        dependencies[include(path, owner, ring)] = key_id(ring)

    inventory = directory / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    rings = directory / "profiles.json"
    rings.write_text(json.dumps(profiles))
    roots = [str((root / f"data-{v}").resolve(strict=True)) for v in previous]
    command = [
        sys.executable,
        "-B",
        SCRIPTS / "verify_retained_backup_keys.py",
        inventory,
        "--antfly",
        cli,
        "--keyring-profiles",
        rings,
    ]
    for target in targets:
        command.extend(["--retiring-key", target])
    for home in roots:
        command.extend(["--directory-envelope-root", home])
    audit = subprocess.run(command, capture_output=True, timeout=60)
    report = directory / "audit.json"
    report.write_bytes(audit.stdout)
    if audit.returncode != 1:
        if not audit.stdout:
            raise AssertionError(audit.stderr)
        raise AssertionError(json.loads(audit.stdout)["directory_envelope_coverage"])
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope = dict(
        id="data",
        audit="retained-backup-keys",
        scope=dict(repository_roots=[], directory_envelope_roots=roots),
        inventory=inventory.name,
        inventory_sha256=digest,
        report=report.name,
        retiring_keys=targets,
        retiring_archive_ciphers=[],
    )

    def reconcile(reopened):
        """Call only after a cold quorum and direct reads from every successor."""
        assert set(reopened) == set(refs.values())
        now = datetime.now(timezone.utc)
        voters = []
        for member in roster:
            stores = {}
            for ref in member["stores"]:
                receipt = reopened[refs[ref]]
                stores[ref] = dict(
                    store_id=receipt["store_id"],
                    envelope_sha256=receipt["sha256"],
                    wrapping_key_id=receipt["wrapping_key_id"],
                )
            voters.append(
                dict(
                    member,
                    inventory_sha256=digest,
                    stores=stores,
                    recovered_at=now.strftime(UTC_FORMAT),
                    cold_reopen=True,
                    local_read=True,
                    quorum_healthy=True,
                )
            )
        recovery = directory / "recovery.json"
        recovery.write_text(json.dumps(dict(version=1, voters=voters)))
        plan = directory / "plan.json"
        plan.write_text(
            json.dumps(
                dict(
                    version=4,
                    scopes=[scope],
                    fleet_retiring_keys=targets,
                    not_before=json.loads(audit.stdout)["started_at"],
                    valid_until=(now + timedelta(minutes=5)).strftime(UTC_FORMAT),
                    voter_recovery=dict(
                        roster=roster,
                        path=recovery.name,
                        sha256=hashlib.sha256(recovery.read_bytes()).hexdigest(),
                    ),
                )
            )
        )
        result = subprocess.run(
            [sys.executable, "-B", SCRIPTS / "verify_key_retirement_evidence.py", plan],
            capture_output=True,
            timeout=30,
        )
        assert result.returncode == 1, (result.stdout, result.stderr)
        fleet = json.loads(result.stdout)["fleet"]
        verified = fleet["voter_recovery"]
        assert verified["status"] == "verified" and verified["voter_count"] == len(
            roster
        )
        assert verified["store_count"] == len(refs)
        assert {row["key"] for row in fleet["keys"]} == set(targets)
        for row in fleet["keys"]:
            expected = sorted(
                ref for ref, key in dependencies.items() if key == row["key"]
            )
            assert sorted(item["ref"] for item in row["dependencies"]) == expected, row
            assert row["status"] == (
                "retirement_dependency" if expected else "verified_clear"
            ), row
        print(
            f"Verified {len(refs)} live stores and reconciled {len(dependencies)} retained dependencies across {len(roots)} data roots.",
            flush=True,
        )

    return reconcile
