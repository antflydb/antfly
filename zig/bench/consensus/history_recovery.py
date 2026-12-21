# SPDX-License-Identifier: Apache-2.0
"""Validate the offline archive verifier against independently observed catalog cuts."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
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
        if report["compacted"]:
            run(
                ring,
                pin,
                ready,
                denied=True,
                env={**os.environ, **credentials, "ANTFLY_QUEPAXA_PEER_KEY": "00" * 32},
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


def audit_compacted_history(
    cli, path, ring, pin, ready, credentials, *, owner, envelope, voter
):
    """The envelope still opens if the snapshot or peer key is wrong."""
    script = (
        Path(__file__).resolve().parents[3] / "scripts/verify_retained_backup_keys.py"
    )
    history = dict(
        manifest_sha256=pin,
        ready=ready,
        node=voter,
        voters=3,
        compacted=True,
        snapshot_index=json.loads((path / "archive.v1.json").read_bytes())["snapshot"][
            "index"
        ],
        transfer_scope=os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"],
    )
    entry = dict(
        ref="retired",
        format="directory_key",
        owner=owner,
        path=str((path / "wal/directory.key").resolve(strict=True)),
        sha256=envelope["sha256"],
        quepaxa_history=history,
    )
    with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
        inventory = Path(scratch) / "inventory.json"
        inventory.write_text(json.dumps(dict(version=1, copies=[entry])))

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
            snapshot_index=history["snapshot_index"],
            cut_index=ready["cut"]["index"],
            transfer_roles=roles,
            node=voter,
            voters=history["voters"],
        )
