# SPDX-License-Identifier: Apache-2.0
"""Validate the offline archive verifier against independently observed catalog cuts."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path


def pin_history(path, ready, voter, count):
    manifest = (path / "archive.v1.json").read_bytes()
    record = json.loads(manifest)
    assert record["cut"] == ready["cut"]
    assert record["config"]["group"] == ready["group"]
    assert record["config"]["epoch"] == ready["predecessor_epoch"]
    assert record["config"]["node"] == voter
    assert len(record["config"]["members"]) == count
    return hashlib.sha256(manifest).hexdigest()


def history_inventory(path, pin, ready, voter, count):
    raw = (path / "archive.v1.json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == pin
    manifest = json.loads(raw)
    history = dict(
        manifest_sha256=pin,
        ready=ready,
        node=voter,
        voters=count,
        compacted=manifest.get("snapshot") is not None,
    )
    package = manifest.get("snapshot") or manifest.get("handoff")
    if package is not None:
        history.update(
            snapshot_index=package["index"],
            transfer_scope=os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"],
        )
    return history


def check_history(
    cli, path, ring, pin, ready, credentials, *, reject=False, controls=False
):
    def run(keyring, digest, cut, *, denied=False, env=None, source=path):
        result = subprocess.run(
            [cli, "storage", "verify-quepaxa-history", source, keyring, digest],
            input=json.dumps(cut).encode(),
            capture_output=True,
            timeout=30,
            env=env if env is not None else {**os.environ, **credentials},
        )
        if denied:
            assert result.returncode > 0 and not result.stdout, (
                path,
                result.returncode,
            )
            return None
        assert result.returncode == 0, (path, result.stderr)
        return json.loads(result.stdout)

    report = run(ring, pin, ready, denied=reject)
    if reject:
        return None
    manifest = json.loads((path / "archive.v1.json").read_bytes())
    assert report["version"] == 1 and report["manifest_sha256"] == pin
    assert report["node"] == manifest["config"]["node"]
    assert report["voters"] == len(manifest["config"]["members"])
    assert report["compacted"] == (manifest.get("snapshot") is not None)
    assert report["ready"] == ready
    if controls:
        run(ring, "00" * 32, ready, denied=True)
        wrong = list(ready["plan_digest"])
        wrong[-1] ^= 1
        run(ring, pin, dict(ready, plan_digest=wrong), denied=True)
        wrong_cut = dict(ready["cut"], index=ready["cut"]["index"] + 1)
        run(ring, pin, dict(ready, cut=wrong_cut), denied=True)
        if report["compacted"] or manifest.get("handoff") is not None:
            run(
                ring,
                pin,
                ready,
                denied=True,
                env={**os.environ, **credentials, "ANTFLY_QUEPAXA_PEER_KEY": "00" * 32},
            )
            if manifest.get("handoff") is not None:
                with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
                    replica = shutil.copytree(path, Path(scratch) / "copy")
                    assert run(ring, pin, ready, source=replica) == report
                    package = replica / "quepaxa-handoff-archive.v1"
                    hidden = package.rename(Path(scratch) / "held")
                    run(ring, pin, ready, source=replica, denied=True)
                    hidden.rename(package)
                    # The presence of a package must agree with the manifest,
                    # even when a catalog pin covers the complete journal.
                    stripped = dict(manifest)
                    del stripped["handoff"]
                    raw = json.dumps(stripped).encode()
                    (replica / "archive.v1.json").write_bytes(raw)
                    run(
                        ring,
                        hashlib.sha256(raw).hexdigest(),
                        ready,
                        source=replica,
                        denied=True,
                    )
        else:
            # Damage a separate copy on the same encrypted volume. Verify
            # the copy first so path changes alone cannot satisfy the test.
            with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
                replica = shutil.copytree(path, Path(scratch) / "archive")
                assert run(ring, pin, ready, source=replica) == report
                # Flushed journal records may live in immutable LSM files
                # with only an empty active log remaining.
                segment = max(
                    (
                        file
                        for file in (replica / "wal").rglob("*")
                        if file.is_file()
                        and file.suffix in {".tbl", ".log"}
                        and file.stat().st_size > 0
                    ),
                    key=lambda file: file.stat().st_size,
                )
                print(
                    "Checking damaged journal", segment.relative_to(replica), flush=True
                )
                with segment.open("r+b") as stream:
                    offset = segment.stat().st_size // 2
                    stream.seek(offset)
                    byte = stream.read(1)
                    stream.seek(offset)
                    stream.write(bytes([byte[0] ^ 1]))
                run(ring, pin, ready, denied=True, source=replica)
    return report["envelope"]


def check_transfer_manifest(inventory, script, archive, report, target):
    """Require the fleet reverse index to bind every transfer component."""
    receipt = inventory.with_name("audit.json")
    receipt.write_text(json.dumps(report))
    plan = inventory.with_name("plan.json")
    scope = dict(
        id="history",
        audit="retained-backup-keys",
        scope=dict(
            repository_roots=[], directory_envelope_roots=[str(archive.resolve())]
        ),
        key_dependency_version=1,
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
        report=receipt.name,
        retiring_keys=[target],
        retiring_archive_ciphers=[],
    )
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                scopes=[scope],
                fleet_retiring_keys=[target],
                not_before=report["started_at"],
                valid_until=(
                    datetime.now(timezone.utc) + timedelta(minutes=5)
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
            )
        )
    )
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            script.with_name("verify_key_retirement_evidence.py"),
            plan,
            "--dependency-manifest",
        ],
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 1, (
        result.returncode,
        result.stderr,
        result.stdout[:512],
    )
    manifest = json.loads(result.stdout)["dependency_manifest"]
    (scope,) = manifest["scopes"]
    (row,) = scope["resources"]
    assert row["resource"] == dict(ref="retired", format="directory_key")
    transfer = report["copies"][0]["quepaxa_transfer"]
    roles = {role for role, item in transfer["transfer_dependencies"].items() if item}
    components = row["components"]
    assert len(components) == 1 + len(roles)
    assert {item["role"] for item in components} == roles | {"directory"}
    (use,) = (item for item in manifest["key_index"] if item["key_reference"] == target)
    indices = [i for i, item in enumerate(components) if item["role"] in roles]
    assert use["resources"] == [
        dict(scope_id="history", resource_index=0, component_indices=indices)
    ]
    for i in indices:
        item = components[i]
        assert item["matched_retiring_keys"] == [target]
        assert item["envelope"] == transfer["transfer_dependencies"][item["role"]]


def audit_history_transfer(
    cli,
    path,
    ring,
    pin,
    ready,
    credentials,
    *,
    root,
    incarnation,
    application,
    envelope,
    voter,
):
    """The envelope still opens if the snapshot or peer key is wrong."""
    script = (
        Path(__file__).resolve().parents[3] / "scripts/verify_retained_backup_keys.py"
    )
    history = history_inventory(path, pin, ready, voter, 3)
    assert "snapshot_index" in history
    from recovery.quepaxa_history import collect_archive

    candidate = collect_archive(
        root, voter, incarnation.encode().hex(), application, history, ref="retired"
    )
    (entry,) = candidate["copies"]
    assert entry["owner"] == envelope["key_dependency"]["member"]
    assert entry["sha256"] == envelope["sha256"]
    assert Path(entry["path"]) == (path / "wal/directory.key").resolve(strict=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
        inventory = Path(scratch) / "inventory.json"
        inventory.write_text(json.dumps(candidate))

        def check(env, expected, key=envelope["wrapping_key_id"]):
            run = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    script,
                    inventory,
                    "--antfly",
                    cli,
                    "--directory-keyring",
                    ring,
                    "--directory-envelope-root",
                    path,
                    "--retiring-key",
                    key,
                ],
                env={**os.environ, **credentials, **env},
                capture_output=True,
                timeout=45,
            )
            assert run.returncode == expected, (run.returncode, run.stderr)
            report = json.loads(run.stdout)
            (copy,) = report["copies"]
            if expected == 1:
                assert report["status"] == "retirement_dependency"
                assert copy["quepaxa_history"] == history
                assert copy["object_id"] == envelope["store_id"]
                if key != envelope["wrapping_key_id"]:
                    check_transfer_manifest(inventory, script, path, report, key)
                return copy["quepaxa_transfer"]
            else:
                assert report["status"] == "unverified"
                assert copy["status"] == "unverified"
                assert "quepaxa_history" not in copy

        transfer = check({}, 1)
        transfer_ring = Path(os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"])
        active = json.loads(transfer_ring.read_bytes())["active"]
        assert active != envelope["wrapping_key_id"]
        assert check({}, 1, active) == transfer
        roles = [
            role
            for role in ("payload", "primary", "witness", "frozen")
            if transfer[f"{role}_key_id"] is not None
        ]
        assert roles[:3] == ["payload", "primary", "witness"]
        assert all(transfer[f"{role}_key_id"] == active for role in roles)
        check({"ANTFLY_QUEPAXA_PEER_KEY": "00" * 32}, 2)
        check({"ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING": str(ring)}, 2)
        return dict(
            compacted=history["compacted"],
            snapshot_index=history["snapshot_index"],
            cut_index=ready["cut"]["index"],
            transfer_roles=roles,
            node=voter,
            voters=history["voters"],
        )
