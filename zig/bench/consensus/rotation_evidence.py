# SPDX-License-Identifier: Apache-2.0
"""Reconcile a stopped consensus rollout with subsequent cold recovery."""

import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
UTC_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def check_directory_manifest(
    manifest, copies, voters, retained, retiring, *, transfers=None
):
    """Compare the exported reverse index with independently collected owners."""
    assert manifest["version"] == 1
    (scope,) = manifest["scopes"]
    assert scope["id"] == "data" and scope["audit"] == "retained-backup-keys"
    expected = {copy["ref"]: copy for copy in copies}
    live = {
        ref: (member["voter"], store)
        for member in voters
        for ref, store in member["stores"].items()
    }
    assert len(expected) == len(copies)
    assert live.keys().isdisjoint(retained)
    envelopes = {
        item["path"]: item["ref"]
        for item in copies
        if item["format"] == "directory_key"
    }
    owners = {ref: expected[ref] for ref in envelopes.values()}
    assert live.keys() | retained.keys() == owners.keys()
    uses = {}
    for index, row in enumerate(scope["resources"]):
        ref = row["resource"]["ref"]
        copy = expected.pop(ref)
        assert row["sha256"] == copy["sha256"]
        assert row["resource"]["format"] == copy["format"]
        if copy["format"] != "directory_key":
            parent = envelopes[copy["envelope"]]
            assert copy["owner"] == owners[parent]["owner"]
            assert copy["envelope_sha256"] == owners[parent]["sha256"]
            key = (
                live[parent][1]["wrapping_key_id"]
                if parent in live
                else retained[parent]
            )
            assert "voter_recovery" not in row and "directory_use" not in row
        elif ref in live:
            voter, store = live[ref]
            assert row["directory_use"] == "live_voter"
            proof = row["voter_recovery"]
            assert proof["voter"] == voter and proof["store_id"] == store["store_id"]
            key = store["wrapping_key_id"]
        else:
            assert row["directory_use"] == "retained" and "voter_recovery" not in row
            key = retained[ref]
        # Keep derived adjacency keys separate even when both directions
        # have the same wrapping key and index name.
        lsm_scope = copy.get("lsm_scope")
        directory_role = (
            lsm_scope
            if lsm_scope in ("graph_forward", "graph_reverse", "change_journal")
            else "directory"
        )
        roles = {directory_role: key}
        history = "snapshot_index" in copy.get("quepaxa_history", {})
        if history or "quepaxa_generation" in copy:
            assert (ref in retained) == history
            transfer = transfers[ref]
            for role in ("payload", "witness", "primary", "frozen"):
                if transfer[f"{role}_key_id"] is not None:
                    roles[role] = transfer[f"{role}_key_id"]
        positions = {}
        for position, component in enumerate(row["components"]):
            role = component["role"]
            assert role in roles
            expected_key = roles.pop(role)
            if role == directory_role:
                assert component["envelope"]["member"] == copy["owner"]
                member = (
                    copy.get("source_pin")
                    if copy["format"] == "directory_source_artifact"
                    else copy.get("index_name")
                )
                assert component.get("member") == member
            else:
                assert component["envelope"] == transfer["transfer_dependencies"][role]
            assert component["key_reference"] == expected_key
            assert component["key_version"] is None
            assert component["matched_retiring_keys"] == (
                [expected_key] if expected_key in retiring else []
            )
            positions.setdefault(expected_key, []).append(position)
        assert not roles
        for reference, indices in positions.items():
            uses.setdefault(reference, []).append(
                dict(scope_id="data", resource_index=index, component_indices=indices)
            )
    assert not expected, expected.keys()
    assert manifest["key_index"] == [
        dict(key_reference=key, key_version=None, resources=uses[key])
        for key in sorted(uses)
    ]


def bind_collected(copies, collected):
    # Preserve drill-specific profile and roster names while feeding the
    # collector's physical identities and pins to native replay.
    observed = {row["path"]: row for row in collected}
    assert len(observed) == len(collected) == len(copies)
    for index, expected in enumerate(copies):
        row = observed.pop(expected["path"])
        bound = dict(
            row, ref=expected["ref"], recovery_profile=expected["recovery_profile"]
        )
        if bound != expected:
            changed = sorted(
                key
                for key in bound.keys() | expected.keys()
                if key not in bound
                or key not in expected
                or bound[key] != expected[key]
            )
            raise AssertionError(
                f"inventory mismatch at {expected['path']} for fields {changed}, "
                f"collected owner {bound.get('owner')!r}, expected {expected.get('owner')!r}"
            )
        copies[index] = bound
    assert not observed


def extend_standalone_controls(copies):
    """Pin WAL controls for both serving and retired voters before replay."""
    from recovery.envelope_rotation import standalone_control_inventory

    # ReplicaIndexes adds table and journal controls alongside the indexes.
    # The other stores include sessions, voter logs and apply projections.
    controls = [
        control
        for key in copies
        if key["format"] == "directory_key"
        for control in standalone_control_inventory(key)
    ]
    copies.extend(controls)


def pin_active_wal(copy):
    """Check the stopped data WAL and pin its recovery base before collection."""
    from recovery.evidence import pin_inventory_file
    from recovery.quepaxa import parse_consensus_owner
    from recovery.quepaxa_journals import require_transfer_coverage, resolve_generation
    from recovery.retained_inventory import directory_envelope_members

    _, _, group, _, _, role = parse_consensus_owner(copy["owner"])
    assert role == "wal"
    envelope = Path(copy["path"])
    voter = envelope.parents[1]
    if voter.name.startswith("quepaxa-wal-"):
        voter = voter.parent
    envelopes, required, generations, snapshots = directory_envelope_members(
        voter, track_payloads=True
    )
    active = resolve_generation(voter, generations)
    assert active.wal / "directory.key" == envelope
    assert required <= envelopes == {envelope} and not snapshots
    # An initial WAL can still depend on a predecessor snapshot even when
    # no generation selector has been published.
    package = active.snapshot
    require_transfer_coverage(generations, [package] if package else [])
    if package is not None:
        _, digest = pin_inventory_file(package, generations[package], {})
        copy.update(
            quepaxa_generation=active.pin(
                group, os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"]
            ),
            quepaxa_package_sha256=digest,
        )


def audit_rotation(
    cli,
    root,
    incarnation,
    group,
    previous,
    current,
    live,
    retained,
    histories,
    *,
    credentials,
    evidence_name="rotation-evidence",
    replica_roots=None,
    collected=None,
):
    """Pin original keys and all physical copies before restarting any voter."""
    directory = root / evidence_name
    directory.mkdir()
    profiles = {}
    copies = []
    roster = []
    retained_keys = {}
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
        if path in histories:
            copies[-1]["quepaxa_history"] = histories[path]
        return ref

    for voter, stores in live.items():
        selected = {}
        for path, owner, kind in stores:
            ring = current[voter][kind]
            ref = include(path, owner, ring)
            if kind == "WAL" and owner.startswith("quepaxa-wal/"):
                pin_active_wal(copies[-1])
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
        retained_keys[include(path, owner, ring)] = key_id(ring)

    # Collect each standalone WAL once, after both rosters are complete.
    extend_standalone_controls(copies)
    rings = directory / "profiles.json"
    rings.write_text(json.dumps(profiles))
    tables = {
        Path(row["path"]).parent: row
        for row in copies
        if Path(row["path"]).parent.name == "table-db"
    }
    if tables:
        from collect_vector_inventory import ReplicaIndexes
        from recovery.retained_inventory import directory_envelope_members

        indexes = ReplicaIndexes(Path(cli), rings)
        by_path = {Path(row["path"]): row for row in copies}
        for table, row in tables.items():
            before = directory_envelope_members(table, track_payloads=True)
            indexes.extend(
                copies,
                before[2],
                {table: row},
                envelopes=[by_path[key] for key in before[0]],
            )
            if before != directory_envelope_members(table, track_payloads=True):
                raise ValueError("rotation inventory changed during collection")
        indexes.finish()
    if collected is not None:
        bind_collected(copies, collected)
    inventory = directory / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    if replica_roots is None:
        replica_roots = {v: root / f"data-{v}" for v in previous}
    assert set(replica_roots) == set(previous)
    roots = [str(path.resolve(strict=True)) for path in replica_roots.values()]
    command = [
        sys.executable,
        "-B",
        SCRIPTS / "verify_retained_backup_keys.py",
        inventory,
        "--antfly",
        cli,
        "--keyring-profiles",
        rings,
        "--require-key-descriptors",
    ]
    for target in targets:
        command.extend(["--retiring-key", target])
    for home in roots:
        command.extend(["--directory-envelope-root", home])
    audit = subprocess.run(
        command, capture_output=True, timeout=60, env={**os.environ, **credentials}
    )
    report = directory / "audit.json"
    report.write_bytes(audit.stdout)
    retiring = set(targets)
    dependencies = {ref: key for ref, key in retained_keys.items() if key in retiring}
    for item in copies:
        if (
            item["format"] != "directory_key"
            and item["recovery_profile"] in dependencies
        ):
            dependencies[item["ref"]] = dependencies[item["recovery_profile"]]
    expected_exit = int(bool(dependencies))
    if audit.returncode != expected_exit:
        if not audit.stdout:
            raise AssertionError(audit.stderr)
        raise AssertionError(json.loads(audit.stdout)["directory_envelope_coverage"])
    audited = json.loads(audit.stdout)
    assert {
        row["ref"]: row["wrapping_key_id"]
        for row in audited["copies"]
        if row["ref"] in retained_keys
    } == retained_keys
    assert {
        row["ref"]: row["quepaxa_history"]
        for row in audited["copies"]
        if "quepaxa_history" in row
    } == {str(path.relative_to(root)): pin for path, pin in histories.items()}
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope = dict(
        id="data",
        audit="retained-backup-keys",
        scope=dict(repository_roots=[], directory_envelope_roots=roots),
        key_dependency_version=1,
        inventory=inventory.name,
        inventory_sha256=digest,
        report=report.name,
        report_sha256=hashlib.sha256(audit.stdout).hexdigest(),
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
                    require_audit_pins=True,
                    scopes=[scope],
                    fleet_retiring_keys=targets,
                    not_before=audited["started_at"],
                    valid_until=(now + timedelta(minutes=5)).strftime(UTC_FORMAT),
                    voter_recovery=dict(
                        roster=roster,
                        retained_directories={"data": sorted(retained_keys)}
                        if retained_keys
                        else {},
                        path=recovery.name,
                        sha256=hashlib.sha256(recovery.read_bytes()).hexdigest(),
                    ),
                )
            )
        )
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                SCRIPTS / "verify_key_retirement_evidence.py",
                plan,
                "--dependency-manifest",
            ],
            capture_output=True,
            timeout=30,
        )
        # Exit 1 also covers Python startup failures. A blocked retirement
        # requires a structured fleet report, not just the process status.
        if result.returncode != expected_exit or not result.stdout.strip():
            raise AssertionError((result.returncode, result.stdout, result.stderr))
        outcome = json.loads(result.stdout)
        fleet = outcome["fleet"]
        manifest = outcome["dependency_manifest"]
        assert manifest["plan_sha256"] == hashlib.sha256(plan.read_bytes()).hexdigest()
        check_directory_manifest(
            manifest,
            copies,
            voters,
            retained_keys,
            retiring,
            transfers={
                row["ref"]: row["quepaxa_transfer"]
                for row in audited["copies"]
                if "quepaxa_transfer" in row
            },
        )
        (directory / "dependency-manifest.json").write_text(json.dumps(manifest))
        verified = fleet["voter_recovery"]
        assert verified["status"] == "verified" and verified["voter_count"] == len(
            roster
        )
        assert verified["store_count"] == len(refs)
        assert verified["retained_directory_count"] == len(retained_keys)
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
            f"Verified {len(refs)} live stores and {len(retained_keys)} retained copies "
            f"across {len(roots)} data roots. Found {len(dependencies)} retirement dependencies.",
            flush=True,
        )

    return reconcile
