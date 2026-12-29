# SPDX-License-Identifier: Apache-2.0
"""Offline retained donor checks for a stopped protected return fixture."""

import hashlib
import json
import subprocess
import sys
from pathlib import Path

from recovery import retained_return
from recovery.authority import read_pinned
from recovery.evidence import unique_fields
from recovery.generations import current_generations
from recovery.key_dependency import EnvelopeDependency
from recovery.native_return import normalize_plan, plan_digest
from recovery.quepaxa import Shard, data_directories
from recovery.replica_envelopes import EnvelopeRegister


SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"


def _run(profile, script, arguments):
    # No cluster credentials are needed by the stopped disk auditor.
    return subprocess.run(
        [sys.executable, "-B", SCRIPTS / script, *arguments],
        env={
            "TMPDIR": str(profile.root),
            "ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING": str(profile.transfer),
            "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE": profile.scope,
        },
        capture_output=True,
        check=False,
        timeout=180,
    )


def _check_audit(result, manifest, digest, approved, roots, receipts, keys, *, blocked):
    assert result.returncode == (1 if blocked else 2)
    report = json.loads(result.stdout, object_pairs_hook=unique_fields)
    expected = "retirement_dependency" if blocked else retained_return.PENDING
    assert report["audit"] == "retained-backup-keys" and report["status"] == expected
    assert "reason" not in report and report.get("incomplete_reasons", []) == []
    assert report["inventory_sha256"] == digest
    assert report[retained_return.FIELD] == [approved]
    if len(keys) > 1:
        assert "retiring_key" not in report and report["retiring_keys"] == keys
    else:
        assert "retiring_keys" not in report and report["retiring_key"] == keys[0]
    coverage = report["directory_envelope_coverage"]
    assert len(coverage) == len(roots)
    assert {row["path"] for row in coverage} == set(map(str, roots))
    assert all(
        row["status"] == "verified"
        and type(row["envelope_count"]) is int
        and row["envelope_count"] == 6
        for row in coverage
    )
    copies = {row["ref"]: row for row in report["copies"]}
    assert len(copies) == len(report["copies"]) == len(manifest["copies"])
    for item in manifest["copies"]:
        row = copies[item["ref"]]
        assert (
            row["format"] == item["format"] and row["expected_sha256"] == item["sha256"]
        )
        assert row["status"] in ("requires_key", "verified_other_key")
        if not blocked:
            assert row["status"] == "verified_other_key"
        if item["format"] == "directory_key":
            store, sha = receipts[Path(item["path"]).parent]
            assert row["object_id"] == store and item["sha256"] == sha
            assert row["recovery_profile"] == item["recovery_profile"]
            assert row["status"] == (
                "requires_key" if blocked else "verified_other_key"
            )
            dependency = EnvelopeDependency.read(
                row, "directory_key", owner=item["owner"], required=True
            )
            assert dependency.key_reference == item["recovery_profile"]
    return report["status"]


def verify_donors(
    profile, approved, incarnation, *, previous=None, blocked_report=None
):
    """Keep donors in the key inventory without claiming a live recovery."""
    plan = normalize_plan(approved["plan"])
    digest = approved["authorized"]
    assert plan_digest(plan) == digest and plan["source_incarnation"] == incarnation
    shard = Shard(
        plan["source_group"], plan["source_application"], plan["source_epoch"]
    )
    work = profile.root / "retained-donors"
    if previous is None:
        work.mkdir(mode=0o700)
    assert work.is_dir() and not work.is_symlink()
    observed = []
    blocked_raw = None

    def pin(path, document):
        # A retry may compare the original generation, never publish a new
        # baseline for changed or missing recovery evidence.
        raw = json.dumps(document, sort_keys=True).encode()
        if previous is None:
            with path.open("xb") as stream:
                stream.write(raw)
        assert not path.is_symlink()
        assert read_pinned(path, observed, limit=len(raw)) == raw
        return hashlib.sha256(raw).hexdigest()

    profiles = work / "profiles.json"
    register = work / "envelopes.json"
    inventory = work / "inventory.json"
    roots, disks, rings, entries = [], [], {}, {}
    # Build the register from the preceding independent verify-directory-key
    # receipts and the operator's roster, before running the collector.
    for node in plan["source_voters"]:
        disk = profile.root / f"voter-{node}"
        roots.append(disk)
        root_id = profile.root_id(node)
        labels = []
        for role in ("WAL", "DATA", "PRIMARY"):
            path = profile.rings[node][role]
            assert path.stem not in rings
            labels.append(path.stem)
            rings[path.stem] = {"keyring": str(path)}
        disks.append(["--retained", str(node), disk, root_id, *labels])
        for target in data_directories(
            node, incarnation.encode().hex(), root_id, [shard]
        ):
            path = disk / target.path
            _, sha = profile.stores[path]
            entries[str(path / "directory.key")] = dict(
                use="retained", owner=target.owner, sha256=sha
            )
    assert len(entries) == 6 * len(roots)
    # Only the independently checked destinations have joined the store
    # ledger since the approved donor cut.
    targets = []
    if previous is not None:
        targets = [profile.root / f"voter-{node}" for node in plan["target_voters"]]
    assert {Path(name).parent for name in entries} == {
        path
        for path in profile.stores
        if not any(path.is_relative_to(target) for target in targets)
    }
    pin(profiles, rings)
    register_sha = pin(register, dict(version=1, envelopes=entries))
    if previous is not None:
        assert register_sha == previous["replica_envelopes_sha256"]
    common = ["--antfly", profile.cli, "--keyring-profiles", profiles]
    options = [
        *common,
        "--incarnation",
        incarnation,
        "--retained-only",
        "--approved-return",
        profile.root / "approved.json",
        str(shard.group),
        digest,
        "--retired-members",
        *map(str, plan["source_voters"]),
        "--replica-envelopes",
        register,
        register_sha,
        "--shard",
        str(shard.group),
        str(shard.application),
        str(shard.epoch),
    ]

    def collect(mounted):
        args = options + [value for disk in mounted for value in disk]
        return _run(profile, "collect_quepaxa_data_inventory.py", args)

    if previous is None:
        missing = collect(disks[:-1])
        assert missing.returncode == 2 and not missing.stdout
        assert missing.stderr.rstrip().endswith(
            b"missing retained disk for retired member"
        )
    complete = collect(disks)
    assert complete.returncode == 0
    manifest = json.loads(complete.stdout, object_pairs_hook=unique_fields)
    assert manifest[retained_return.FIELD] == {digest: plan}
    refs = [
        row["ref"] for row in manifest["copies"] if row["format"] == "directory_key"
    ]
    assert len(refs) == len(entries)
    EnvelopeRegister.load((register, register_sha)).audit(
        manifest["copies"],
        dict(id="donors", inventory=inventory),
        dict(retained_directories={"donors": refs}),
    )
    inventory_sha = pin(inventory, manifest)
    if previous is not None:
        assert inventory_sha == previous["inventory_sha256"]

    def audit(keys, *, blocked):
        nonlocal blocked_raw
        args = [inventory, *common, "--require-key-descriptors"]
        for key in keys:
            args.extend(["--retiring-key", key])
        for disk in roots:
            args.extend(["--directory-envelope-root", disk])
        result = _run(profile, "verify_retained_backup_keys.py", args)
        status = _check_audit(
            result,
            manifest,
            inventory_sha,
            digest,
            roots,
            profile.stores,
            keys,
            blocked=blocked,
        )
        if blocked:
            blocked_raw = result.stdout
        return status

    separate = profile.rings[plan["target_voters"][0]]["WAL"].stem
    assert separate not in rings
    result = {
        "registered_envelopes": len(entries),
        "audited_copies": len(manifest["copies"]),
        "replica_envelopes_sha256": register_sha,
        "inventory_sha256": inventory_sha,
        "missing_donor_rejected": True,
        "donor_keys": audit(sorted(rings), blocked=True),
        "unrelated_key": audit([separate], blocked=False),
    }
    assert current_generations(observed)
    if previous is not None:
        assert result == previous
    if blocked_report is not None:
        assert previous is not None and blocked_raw
        with blocked_report.open("xb") as stream:
            stream.write(blocked_raw)
        result["report_sha256"] = hashlib.sha256(blocked_raw).hexdigest()
    return result
