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

"""Stopped managed rotation checks shared by the three-voter recovery test."""

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from recovery_files import file_sha256

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
PROBED_KEYS = ["disk-before", "fields-before", "transfer"]


def audit_selected_generation(root, scan):
    """Exercise the actual stopped tree, including its owner lock files."""
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(SCRIPTS))
        from verify_retained_backup_keys import physical_generations
        from recovery.key_dependency import require_descriptors
        from recovery.retained_bindings import RAFT_DIRECTORY_SCANS
        from recovery.retained_dependencies import retained_dependencies

    before = dict(physical_generations(root))
    try:
        receipt = scan(root)
    except subprocess.CalledProcessError as exc:
        locks = sorted(
            (path.relative_to(root).as_posix(), generation[2])
            for path, generation in before.items()
            if path.name.endswith((".lock", ".aflite-lock"))
        )
        exc.add_note(f"Stopped generation lock names and lengths: {locks}")
        raise
    after = dict(physical_generations(root))
    changed = sorted(
        path.relative_to(root).as_posix()
        for path in before.keys() | after.keys()
        if before.get(path) != after.get(path)
    )
    assert not changed, (
        "selected generation changed during physical verification",
        changed[:16],
    )

    # Run the collector's exact checks in process so a malformed native
    # receipt identifies the failed invariant before the CLI redacts it.
    fields = ("format", "descriptor", "files", "wrappers", *RAFT_DIRECTORY_SCANS)
    row = {key: receipt[key] for key in fields}
    require_descriptors(row)
    retained_dependencies(row, True)
    return receipt


def pin_stopped_rotation(route, copies, ordinary, selected):
    """Keep all six enrolled owners pinned across restart and subsequent writes."""
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(SCRIPTS))
        from recovery.evidence import data_root_id
        from recovery.key_dependency import RAFT_DIRECTORY_ROLES

    for key in ("group", "wal_owner", "apply_scope"):
        assert ordinary["descriptor"][key] == selected["descriptor"][key]
    owner = {item["ref"]: item for item in copies}
    root = Path(owner["ordinary-state"]["path"]).parents[1]
    binding = route["range"]
    cluster = binding["metadata_incarnation"]
    policy = route["primary_policy"]
    owner["ordinary-state"]["managed_raft_binding"] = dict(
        metadata_incarnation=cluster
        if isinstance(cluster, str)
        else bytes(cluster).decode("ascii"),
        metadata_group_id=int(binding["metadata_group_id"]),
        primary_policy=(
            policy.encode() if isinstance(policy, str) else bytes(policy)
        ).hex(),
        root_id=data_root_id((root / "root_identity.checkpoint").read_bytes()).hex(),
        **{
            key: int(binding["namespace"][key])
            for key in ("table_id", "shard_id", "range_id")
        },
    )
    for ref, receipt in (("ordinary-state", ordinary), ("physical", selected)):
        for wrapper in receipt["wrappers"]:
            if wrapper["role"] not in RAFT_DIRECTORY_ROLES:
                continue
            path = Path(owner[ref]["path"]) / wrapper["path"]
            copies.append(
                dict(
                    ref=f"{ref}/{wrapper['role']}",
                    format="directory_key",
                    path=str(path),
                    sha256=wrapper["envelope_sha256"],
                    owner=wrapper["key_dependency"]["member"],
                )
            )
    return copies


def _restricted_profiles(cluster, policy, voter):
    config = cluster.rotation_recovery_configs[voter - 4]
    local = json.loads(config.read_bytes())["storage"]["local"]
    result = {}
    for key, path in (
        ("disk-next", Path(local["primary_keyring_dir"]) / f"{policy}.json"),
        ("fields-next", Path(local["managed_field_keyring"])),
    ):
        ids = [entry["id"] for entry in json.loads(path.read_bytes())["keys"]]
        assert ids == [key]
        result[f"{voter}-{key}"] = dict(keyring=str(path.resolve()))
    return result


def audit_stopped_rotation(cluster, policy, voters, *, recovered=False):
    """Run the same strict collector on the stopped cut and the recovered roster."""
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(SCRIPTS))
        from recovery.envelope_rotation import standalone_control_inventory

    items, roots, profiles = [], [], {}
    for voter, copies in voters.items():
        if recovered:
            profiles.update(_restricted_profiles(cluster, policy, voter))
        for copy in copies:
            ref = copy["ref"]
            item = dict(copy, ref=f"{voter}/{ref}")
            if ref == "ordinary-state":
                roots.append(str(Path(copy["path"]).parents[1]))
            if recovered and (
                ref == "selection" or ref.partition("/")[0] == "physical"
            ):
                item["recovery_profile"] = f"{voter}-disk-next"
                if ref == "physical":
                    item["field_recovery_profile"] = f"{voter}-fields-next"
            items.append(item)
            if copy["format"] == "directory_key":
                items.extend(standalone_control_inventory(item))
    assert len(roots) == len(voters) == len(set(roots))
    assert {
        item["envelope"] for item in items if item.get("kind") == "wal_current"
    } == {item["path"] for item in items if item["format"] == "directory_key"}
    label = "recovered" if recovered else str(next(iter(voters)))
    inventory = cluster.root / f"rotation-key-audit-{label}.json"
    inventory.write_text(json.dumps(dict(version=1, copies=items)))
    command = [
        sys.executable,
        SCRIPTS / "verify_retained_backup_keys.py",
        inventory,
        "--antfly",
        cluster.binary,
        "--require-key-descriptors",
        *(v for root in roots for v in ("--directory-envelope-root", root)),
        "--directory-keyring",
        cluster.primary_keyrings / f"{policy}.json",
        "--snapshot-transfer-keyring",
        cluster.snapshot_keyrings / f"{policy}.json",
        "--field-keyring",
        cluster.root / "managed-fields.json",
    ]
    if recovered:
        path = cluster.root / "rotation-recovered-profiles.json"
        path.write_text(json.dumps(profiles))
        command.extend(("--keyring-profiles", path))
        for key in PROBED_KEYS:
            command.extend(("--retiring-key", key))
    else:
        command.extend(("--retiring-archive-cipher", "aes256-gcm"))
    audit = subprocess.run(command, capture_output=True, timeout=180)
    assert audit.stdout, audit.stderr
    report = json.loads(audit.stdout)
    coverage = report["directory_envelope_coverage"]
    assert audit.returncode == 1 and report["status"] == "retirement_dependency", (
        report.get("reason"),
        [
            (r.get("ref", r.get("path")), r["reason"])
            for r in report["copies"] + coverage
            if "reason" in r
        ],
    )
    assert len(coverage) == len(roots)
    for root in coverage:
        assert root["status"] == "verified" and root["envelope_count"] == 6
        assert root["replica_wal_refs"] and root["managed_generation_refs"]
    assert {ref for root in coverage for ref in root["replica_wal_refs"]} == {
        item["ref"] for item in items if item["format"] == "directory_manifest_artifact"
    }
    _replay_retirement(inventory, roots, items, report, recovered=recovered)
    return {row["ref"]: row for row in report["copies"]}


def _replay_retirement(inventory, roots, items, report, *, recovered):
    """Distinguish obsolete originals from the selected, cold-opened generations."""
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(SCRIPTS))
        from verify_key_retirement_evidence import match_local_inventory
        from recovery.snapshots import SnapshotPaths, verify_mounted_files

    base = inventory.parent
    pins = SnapshotPaths()
    match_local_inventory(
        inventory.read_bytes(),
        report,
        inventory_dir=base,
        snapshot_paths=pins,
        require_voter_controls=True,
    )
    envelopes = {
        Path(item["path"]): item["sha256"]
        for item in items
        if item["format"] == "directory_key"
    }
    mounted = verify_mounted_files(
        {Path(root): root for root in roots},
        set(roots),
        envelopes,
        inventory=pins,
    )
    # Check each stopped voter with its authenticated capture, selector and
    # both generations together, then repeat for the full cold-opened roster.
    assert len(roots) == (3 if recovered else 1)
    assert mounted["verified_raft_generations"] == 2 * len(roots)
    assert mounted["verified_rotation_captures"] == len(roots)
    assert mounted["verified_envelopes"] == 6 * len(roots)
    if not recovered:
        return

    receipt = base / "rotation-retention.json"
    receipt.write_text(json.dumps(report))
    plan = base / "rotation-retirement.json"
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                not_before=report["started_at"],
                valid_until=(
                    datetime.now(timezone.utc) + timedelta(minutes=5)
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                fleet_retiring_keys=PROBED_KEYS,
                scopes=[
                    dict(
                        id="managed",
                        audit="retained-backup-keys",
                        scope=dict(repository_roots=[], directory_envelope_roots=roots),
                        inventory=inventory.name,
                        inventory_sha256=file_sha256(inventory).hex(),
                        report=receipt.name,
                        key_dependency_version=1,
                        retiring_keys=PROBED_KEYS,
                        retiring_archive_ciphers=[],
                    )
                ],
            )
        )
    )
    replay = subprocess.run(
        [sys.executable, SCRIPTS / "verify_key_retirement_evidence.py", plan],
        capture_output=True,
        timeout=45,
    )
    assert replay.returncode == 1, (replay.stdout, replay.stderr)
    keys = json.loads(replay.stdout)["fleet"]["keys"]
    dependencies = {
        key["key"]: {dep["ref"] for dep in key["dependencies"]} for key in keys
    }
    fields = {row["ref"] for row in items if row["ref"].endswith("/ordinary-primary")}
    state = {
        row["ref"] for row in items if row["ref"].split("/")[1] == "ordinary-state"
    }
    # The portable transfer authority still protects the capture and the
    # selected generation's checkpoint. Neither uses a predecessor data key.
    transferred = {
        row["ref"] for row in items if row["ref"].endswith(("/capture", "/physical"))
    }
    assert len(fields) == 3 and len(transferred) == 6
    assert dependencies == {
        "disk-before": fields | state,
        "fields-before": fields,
        "transfer": transferred,
    }
    for row in report["copies"]:
        if row["ref"] in state | fields | transferred:
            assert row["status"] == "requires_key"
        else:
            assert row["status"] == "verified_other_key"
