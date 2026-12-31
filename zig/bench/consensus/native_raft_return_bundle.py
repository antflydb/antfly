# SPDX-License-Identifier: Apache-2.0
"""Reconcile the protected live return through the local and fleet auditors."""

import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
KEY = "return-transfer"
CIPHER = "aes256-gcm"
REF = "source-bundle"
DEPENDENCY = "retirement_dependency"


def _run(script, *args, expected=0):
    run = subprocess.run(
        [sys.executable, "-B", SCRIPTS / script, *args],
        capture_output=True,
        timeout=90,
        check=False,
    )
    if run.returncode != expected:
        raise AssertionError(f"{script} returned {run.returncode}")
    return run.stdout


def _write(path, data):
    with open(path, "xb", opener=lambda p, flags: os.open(p, flags, 0o600)) as stream:
        stream.write(data)
    return hashlib.sha256(data).hexdigest()


def _require_manifest(result, receipt, scope, plan_sha256):
    """A single key must retain every use, including optional frozen data."""
    assert result["status"] == DEPENDENCY and result["plan_sha256"] == plan_sha256
    fleet = result["fleet"]
    assert not fleet["unverified_scopes"]
    (key,) = fleet["keys"]
    (cipher,) = fleet["archive_ciphers"]
    resource = {"ref": REF, "format": "native_return_bundle"}
    assert key["key"] == KEY and cipher["cipher"] == CIPHER
    for target in (key, cipher):
        assert target["status"] == DEPENDENCY and not target["unresolved"]
        assert target["dependencies"] == [{"scope_id": scope["id"], **resource}]

    manifest = result["dependency_manifest"]
    assert manifest["version"] == 1 and manifest["plan_sha256"] == plan_sha256
    (audited,) = manifest["scopes"]
    for field in ("id", "audit", "inventory_sha256", "report_sha256"):
        assert audited[field] == scope[field]
    (row,) = audited["resources"]
    assert row["resource"] == resource and row["sha256"] == receipt["expected_sha256"]
    assert row["cipher_scope_complete"] is True
    transfer = receipt["transfer"]
    roles = {"payload", "primary", "witness"}
    if transfer["frozen_key_id"] is not None:
        roles.add("frozen")
    components = row["components"]
    assert len(components) == len(roles)
    assert {component["role"] for component in components} == roles
    for component in components:
        role = component["role"]
        assert component["scope"] == resource["format"]
        assert component["member"] == receipt["transfer_scope"]
        assert component["key_reference"] == transfer[f"{role}_key_id"] == KEY
        assert component["key_version"] is None
        assert component["recovery"] == "cold_reopen_and_read"
        assert not component["recovery_checks"]
        assert component["matched_retiring_keys"] == [KEY]
        assert component["ciphers"] == [CIPHER]
        assert component["envelope"] == transfer["transfer_dependencies"][role]
    location = {
        "scope_id": scope["id"],
        "resource_index": 0,
        "component_indices": list(range(len(components))),
    }
    assert manifest["key_index"] == [
        {"key_reference": KEY, "key_version": None, "resources": [location]}
    ]
    assert manifest["archive_cipher_index"] == [
        {"cipher": CIPHER, "resources": [{**location, "directory": False}]}
    ]
    return sorted(roles)


def verify_bundle_inventory(profile, directory, approved):
    """Run one real transfer scan and replay its independently pinned receipt."""
    work = profile.root / "bundle-audit"
    work.mkdir(mode=0o700)
    inventory = work / "inventory.json"
    audit = work / "audit.json"
    plan = work / "fleet-plan.json"
    _run(
        "collect_native_return_inventory.py",
        "--bundle",
        directory,
        "--approvals",
        profile.root / "approved.json",
        "--approved-digest",
        approved["authorized"],
        "--group",
        str(approved["plan"]["source_group"]),
        "--transfer-scope",
        profile.scope,
        "--ref",
        REF,
        "--output",
        inventory,
    )
    inventory_bytes = inventory.read_bytes()
    inventory_sha256 = hashlib.sha256(inventory_bytes).hexdigest()
    (item,) = json.loads(inventory_bytes)["copies"]
    assert item["plan_sha256"] == approved["authorized"]
    assert item["transfer_scope"] == profile.scope
    assert Path(item["path"]) == directory.resolve(strict=True)
    raw = _run(
        "verify_retained_backup_keys.py",
        inventory,
        "--antfly",
        profile.cli,
        "--snapshot-transfer-keyring",
        profile.transfer,
        "--require-key-descriptors",
        "--retiring-key",
        KEY,
        "--retiring-archive-cipher",
        CIPHER,
        expected=1,
    )
    report = json.loads(raw)
    assert report["status"] == DEPENDENCY
    assert report["inventory_sha256"] == inventory_sha256
    (receipt,) = report["copies"]
    assert receipt["ref"] == REF and receipt["status"] == "requires_key"
    assert receipt["files"] == item["files"]
    assert receipt["expected_sha256"] == item["sha256"]
    scope = {
        "id": "return",
        "audit": "retained-backup-keys",
        "scope": {"repository_roots": [], "directory_envelope_roots": []},
        "key_dependency_version": 1,
        "retained_roots": {
            str(directory.resolve(strict=True)): {
                "kind": "native_return_bundle",
                "refs": [REF],
            }
        },
        "inventory": inventory.name,
        "inventory_sha256": inventory_sha256,
        "report": audit.name,
        "report_sha256": _write(audit, raw),
        "retiring_keys": [KEY],
        "retiring_archive_ciphers": [CIPHER],
    }
    policy = {
        "version": 3,
        "scopes": [scope],
        "require_audit_pins": True,
        "fleet_retiring_keys": [KEY],
        "fleet_retiring_archive_ciphers": [CIPHER],
        "not_before": report["started_at"],
        "valid_until": (datetime.now(timezone.utc) + timedelta(minutes=5)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
    }
    digest = _write(plan, json.dumps(policy, sort_keys=True).encode())
    result = json.loads(
        _run(
            "verify_key_retirement_evidence.py",
            plan,
            "--expect-plan-sha256",
            digest,
            "--dependency-manifest",
            expected=1,
        )
    )
    roles = _require_manifest(result, receipt, scope, digest)
    return receipt, {
        "sha256": item["sha256"],
        "inventory_sha256": inventory_sha256,
        "report_sha256": scope["report_sha256"],
        "fleet_plan_sha256": digest,
        "transfer_roles": roles,
        "status": result["status"],
    }
