# SPDX-License-Identifier: Apache-2.0
"""Prove recovery of the complete returned group while its donor keys remain in use."""

import hashlib
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from recovery import return_lineage
from recovery.authority import digest_pinned, pin_file, read_verified_document
from recovery.evidence import key_reference_index, unique_fields
from recovery.key_dependency import raft_return_binding, require_descriptors
from recovery.native_return import normalize_plan, plan_digest
from recovery.replica_directories import group_projection, table_directories
from recovery.replica_roster import stable_voter_reports
from recovery.retained_return import FIELD


SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
UTC_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
DEPENDENCY = "retirement_dependency"
AUDIT = "retained-backup-keys"


def _save(path, raw):
    with path.open("xb") as stream:
        stream.write(raw)
    return hashlib.sha256(raw).hexdigest()


def _write(path, document):
    return _save(path, json.dumps(document, sort_keys=True).encode())


def _run(profile, script, args, expected):
    result = subprocess.run(
        [sys.executable, "-B", SCRIPTS / script, *args],
        env={"TMPDIR": str(profile.root)},
        capture_output=True,
        check=False,
        timeout=180,
    )
    assert result.returncode == expected, (script, result.returncode)
    return result.stdout


def _scope(name, roots, directory, report, hashes, retiring):
    return dict(
        id=name,
        audit=AUDIT,
        scope=dict(repository_roots=[], directory_envelope_roots=list(map(str, roots))),
        key_dependency_version=1,
        inventory=str(directory / "inventory.json"),
        inventory_sha256=hashes["inventory_sha256"],
        replica_envelopes=str(directory / "envelopes.json"),
        replica_envelopes_sha256=hashes["replica_envelopes_sha256"],
        report=str(report),
        report_sha256=hashes["report_sha256"],
        retiring_keys=retiring,
        retiring_archive_ciphers=[],
    )


def _target_inventory(profile, work, plan, retiring, installed):
    """Bind the stopped physical stores before collecting the independent inventory."""
    group = plan["target_group"]
    voters = plan["target_voters"]
    roots, records, envelopes = [], {}, {}
    transfer = profile.transfer.stem
    rings = {transfer: dict(keyring=str(profile.transfer))}
    profiles, register = work / "profiles.json", work / "envelopes.json"
    inventory, report = work / "inventory.json", work / "audit.json"
    common = ["--antfly", profile.cli, "--keyring-profiles", profiles]
    args = [*common, "--members", *map(str, voters)]
    for node in voters:
        disk = profile.root / f"voter-{node}"
        roots.append(disk)
        keys = profile.rings[node]
        for path in keys.values():
            assert path.stem not in rings
            rings[path.stem] = dict(keyring=str(path))
        for store in profile.target_directories(node, group):
            directory = disk / store.path
            store_id, digest = installed[directory]
            path = str(directory / "directory.key")
            assert path not in records
            envelopes[path] = dict(use="live", owner=store.owner, sha256=digest)
            records[path] = node, store_id, keys[store.role.upper()].stem, digest
        wal = profile.raft_wal(node, group)
        root = disk / Path(wal.path).parent.parent
        args.extend(["--voter", root, wal.owner, profile.scope])
        args.extend(["--voter-profiles", root, keys["WAL"].stem, transfer])
        args.extend(["--table", root, keys["PRIMARY"].stem])
        args.extend(["--apply-profile", root, keys["DATA"].stem])
    assert len(records) == 6 * len(voters) and rings.keys().isdisjoint(retiring)
    _write(profiles, rings)
    approval = _write(register, dict(version=1, envelopes=envelopes))
    args.extend(["--replica-envelopes", register, approval])
    raw = _run(profile, "collect_raft_snapshot_inventory.py", args, 0)
    digest = _save(inventory, raw)
    copies = json.loads(raw, object_pairs_hook=unique_fields)["copies"]
    args = [inventory, *common, "--require-key-descriptors"]
    for key in retiring:
        args.extend(["--retiring-key", key])
    for disk in roots:
        args.extend(["--directory-envelope-root", disk])
    raw = _run(profile, "verify_retained_backup_keys.py", args, 0)
    audit = json.loads(raw, object_pairs_hook=unique_fields)
    assert audit["audit"] == AUDIT and audit["status"] == "verified_clear"
    assert audit["inventory_sha256"] == digest and audit["retiring_keys"] == retiring
    hashes = dict(
        replica_envelopes_sha256=approval,
        inventory_sha256=digest,
        report_sha256=_save(report, raw),
    )
    scope = _scope("targets", roots, work, report, hashes, retiring)
    scope["raft_snapshot_transfer_scopes"] = [profile.scope]
    return scope, records, copies, audit


def _roster(profile, plan, digest, records, copies, audit):
    """Keep each independent voter identity and its latest on-disk snapshot."""
    rows = {row["ref"]: row for row in audit["copies"]}
    assert len(rows) == len(copies) == len(audit["copies"])
    group = plan["target_group"]
    snapshots, stores = {}, {}
    for node in plan["target_voters"]:
        index, _, path = profile.active_snapshot(node, group)
        prior_index, prior_digest = profile.compacted[node]
        assert index >= prior_index > plan["cut"]
        snapshots[str(path)] = (
            profile.raft_wal(node, group).owner,
            index,
            prior_digest if index == prior_index else None,
        )
        stores[node] = {}
    for item in copies:
        row = rows.pop(item["ref"])
        assert row["status"] == "verified_other_key"
        assert row["expected_sha256"] == item["sha256"]
        if item["format"] == "directory_key":
            node, identity, key, approved_sha = records[item["path"]]
            assert row["object_id"] == identity and row["wrapping_key_id"] == key
            assert item["sha256"] == approved_sha
            stores[node][item["ref"]] = key
        if item["path"] in snapshots:
            owner, index, expected = snapshots.pop(item["path"])
            assert row["format"] == "raft_snapshot" and row["owner"] == owner
            assert row["index"] == index and row["transfer_scope"] == profile.scope
            assert expected is None or item["sha256"] == expected
            require_descriptors(row)
            assert raft_return_binding(row) == profile.imported
    assert not rows and not snapshots
    assert all(len(member) == 6 for member in stores.values())
    return [
        dict(
            cluster=plan["source_incarnation"],
            scope_id="targets",
            voter=str(node),
            rollout=digest,
            data_root_id=profile.root_id(node),
            stores=member,
        )
        for node, member in stores.items()
    ]


def _require_blocked(outcome, policy, digest, retained):
    assert outcome["status"] == DEPENDENCY
    fleet = outcome["fleet"]
    assert not fleet["unverified_scopes"]
    recovery = policy["voter_recovery"]
    verified = fleet["voter_recovery"]
    assert verified == dict(
        status="verified",
        voter_count=len(recovery["roster"]),
        store_count=sum(len(v["stores"]) for v in recovery["roster"]),
        retained_directory_count=len(retained),
        sha256=recovery["sha256"],
    )
    keys = {row["key"]: row for row in fleet["keys"]}
    assert len(keys) == len(fleet["keys"])
    assert keys.keys() == set(policy["fleet_retiring_keys"])
    for key, row in keys.items():
        assert row["status"] == DEPENDENCY and not row["unresolved"]
        dependencies = row["dependencies"]
        assert dependencies and all(d["scope_id"] == "donors" for d in dependencies)
        assert {d["ref"] for d in dependencies if d["ref"] in retained} == {
            ref for ref, expected in retained.items() if expected == key
        }
    manifest = outcome["dependency_manifest"]
    assert manifest["version"] == 1 and manifest["plan_sha256"] == digest
    assert manifest["key_index"] == key_reference_index(manifest["scopes"])
    scopes = {entry["id"]: entry for entry in manifest["scopes"]}
    expected_scopes = {"targets", "donors"}
    if return_lineage.FIELD in recovery:
        expected_scopes.add("return")
    assert (
        len(manifest["scopes"]) == len(expected_scopes)
        and scopes.keys() == expected_scopes
    )
    for expected in policy["scopes"]:
        scope = scopes[expected["id"]]
        for field in ("audit", "inventory_sha256", "report_sha256"):
            assert scope[field] == expected[field]
    return verified


def installed_generation(profile, plan, node):
    """Admit only a complete recipient-side snapshot install or unchanged replay."""
    voters, group = plan["target_voters"], plan["target_group"]
    assert node in voters
    root = profile.root_id(node)
    disk = profile.root / f"voter-{node}"
    # Native snapshot repair rebuilds the recipient's group projection,
    # primary and change journal. WAL, sessions and node projection stay put.
    targets = group_projection(root, group), *table_directories("raft", root, group)
    cohort = {disk / target.path for target in targets}
    index, _, image = profile.active_snapshot(node, group)
    assert index > plan["cut"] and not image.is_symlink()
    assert (index, digest_pinned(pin_file(image))) == profile.compacted[node]
    before = profile.stores
    installed = {p: receipt for p, receipt in before.items() if p not in cohort}
    profile.verify_stopped(voters, plan, plan["source_incarnation"], ledger=installed)
    assert installed.keys() == before.keys()
    changed = {p for p in installed if installed[p] != before[p]}
    assert not changed or changed == cohort
    old_ids, old_pins = zip(*before.values())
    for path in changed:
        identity, digest = installed[path]
        assert identity not in old_ids and digest not in old_pins
        envelope = path / "directory.key"
        assert not envelope.is_symlink() and digest_pinned(pin_file(envelope)) == digest

    def generation(stores):
        rows = {str(p.relative_to(disk)): stores[p] for p in cohort}
        return hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()

    return installed, dict(
        voter=node,
        snapshot_index=index,
        snapshot_sha256=profile.compacted[node][1],
        original_sha256=generation(before),
        installed_sha256=generation(installed),
        replaced_stores=len(changed),
    )


def _transfer_inventory(profile, work, digest, retiring):
    """Reaudit the same registered transfer against these exact donor keys."""
    inventory = profile.root / "bundle-audit" / "inventory.json"
    expected = profile.retained_bundle
    assert digest_pinned(pin_file(inventory)) == expected["inventory_sha256"]
    approved = read_verified_document(
        pin_file(inventory.with_name("fleet-plan.json")),
        expected["fleet_plan_sha256"],
        "retained bundle approval changed",
    )
    (transfer,) = approved["scopes"]
    args = [
        inventory,
        "--antfly",
        profile.cli,
        "--snapshot-transfer-keyring",
        profile.transfer,
        "--require-key-descriptors",
    ]
    for key in retiring:
        args.extend(["--retiring-key", key])
    raw = _run(profile, "verify_retained_backup_keys.py", args, 0)
    audit = json.loads(raw, object_pairs_hook=unique_fields)
    assert audit["audit"] == AUDIT and audit["status"] == "verified_clear"
    assert audit["inventory_sha256"] == expected["inventory_sha256"]
    assert audit["retiring_keys"] == retiring
    (bundle,) = audit["copies"]
    assert bundle["format"] == "native_return_bundle"
    assert bundle["expected_sha256"] == expected["sha256"]
    assert bundle["plan_sha256"] == digest and bundle["transfer_scope"] == profile.scope
    assert bundle["source_seals_sha256"] == expected["source_seals_sha256"]
    path = work / "return-audit.json"
    scope = dict(
        id="return",
        audit=AUDIT,
        scope=dict(repository_roots=[], directory_envelope_roots=[]),
        retained_roots=transfer["retained_roots"],
        key_dependency_version=1,
        inventory=str(inventory),
        inventory_sha256=expected["inventory_sha256"],
        report=str(path),
        report_sha256=_save(path, raw),
        retiring_keys=retiring,
        retiring_archive_ciphers=[],
    )
    return scope, audit["started_at"]


def _donor_inventory(profile, nodes, donors, donor_report, retiring):
    source = profile.root / "retained-donors"
    donor_scope = _scope(
        "donors",
        [profile.root / f"voter-{node}" for node in nodes],
        source,
        donor_report,
        donors,
        retiring,
    )
    audit = read_verified_document(
        pin_file(donor_report), donors["report_sha256"], "donor audit changed"
    )
    assert audit["status"] == DEPENDENCY and audit["retiring_keys"] == retiring
    retained = {
        row["ref"]: row["wrapping_key_id"]
        for row in audit["copies"]
        if row["format"] == "directory_key"
    }
    assert len(retained) == donors["registered_envelopes"]
    assert set(retained.values()) == set(retiring)
    return donor_scope, audit, retained


def _cold_recovery(profile, plan, digest, donors, donor_report, installed):
    """Collect both scopes while stopped. Every cold receipt must follow this audit."""
    work = profile.root / "all-targets"
    work.mkdir(mode=0o700)
    repair = plan["source_epoch"] == 2
    if repair:
        assert donors and donor_report and return_lineage.FIELD in donors
        assert donors[return_lineage.FIELD].keys() == {digest}
        nodes = profile.source_nodes
        assert set(plan["source_voters"]) < set(nodes)
    else:
        assert plan["source_epoch"] == 1
        nodes = plan["source_voters"]
    retiring = sorted(
        path.stem for node in nodes for path in profile.rings[node].values()
    )
    donor_scope, audit, retained = _donor_inventory(
        profile, nodes, donors, donor_report, retiring
    )
    scopes = [donor_scope]
    started = audit["started_at"]
    if repair:
        bundle, bundle_time = _transfer_inventory(profile, work, digest, retiring)
        scopes.append(bundle)
        started = min(started, bundle_time)
    target, records, copies, report = _target_inventory(
        profile, work, plan, retiring, installed
    )
    roster = _roster(profile, plan, digest, records, copies, report)
    paths = {
        item["ref"]: Path(item["path"]).parent
        for item in copies
        if item["format"] == "directory_key"
    }

    def reconcile(reopened, reads, recovered_at):
        assert reopened.keys() == set(paths.values())
        assert reads.keys() == set(plan["target_voters"])
        now = datetime.now(timezone.utc)
        receipts = []
        for member in roster:
            node = int(member["voter"])
            assert reads[node] == {"doc": 4, "advanced-cut": 1, "compaction-31": 32}
            assert member["data_root_id"] == profile.root_id(node)
            stores = {}
            for ref, key in member["stores"].items():
                row = reopened[paths[ref]]
                assert row["wrapping_key_id"] == key
                stores[ref] = dict(
                    store_id=row["store_id"],
                    envelope_sha256=row["sha256"],
                    wrapping_key_id=key,
                )
            identity = {
                k: member[k] for k in ("cluster", "scope_id", "voter", "rollout")
            }
            receipts.append(
                dict(
                    **identity,
                    cold_reopen=True,
                    local_read=True,
                    quorum_healthy=True,
                    inventory_sha256=target["inventory_sha256"],
                    recovered_at=recovered_at,
                    stores=stores,
                )
            )
        recovery = work / "recovery.json"
        policy = dict(
            version=4,
            require_audit_pins=True,
            scopes=[*scopes, target],
            fleet_retiring_keys=retiring,
            not_before=min(started, report["started_at"]),
            valid_until=(now + timedelta(minutes=5)).strftime(UTC_FORMAT),
            voter_recovery={
                "roster": roster,
                "retained_directories": {"donors": sorted(retained)},
                FIELD: {"donors": [digest]},
                "path": recovery.name,
                "sha256": _write(recovery, dict(version=1, voters=receipts)),
            },
        )
        if repair:
            policy["voter_recovery"][return_lineage.FIELD] = donors[
                return_lineage.FIELD
            ]
        path = work / "fleet-plan.json"
        pin = _write(path, policy)
        raw = _run(
            profile,
            "verify_key_retirement_evidence.py",
            [path, "--expect-plan-sha256", pin, "--dependency-manifest"],
            1,
        )
        outcome = json.loads(raw, object_pairs_hook=unique_fields)
        verified = _require_blocked(outcome, policy, pin, retained)
        return dict(
            recovered=verified,
            fleet_plan_sha256=pin,
            key_retirement=DEPENDENCY,
            blocked_donor_keys=len(retiring),
            cold_local_reads=reads,
        )

    return reconcile


def qualify_all_targets(
    profile,
    approved,
    donors,
    donor_report,
    *,
    start,
    stop,
    read_index,
    local,
    placement,
    wait,
    sender,
    installed,
):
    """Catch up the isolated voter, audit every disk and prove cold recovery."""
    plan = normalize_plan(approved["plan"])
    digest = approved["authorized"]
    assert plan_digest(plan) == digest and profile.imported["plan_sha256"] == digest
    assert profile.imported["receipt_set_sha256"] == plan["receipts_sha256"]
    group, voters = plan["target_group"], plan["target_voters"]
    assert len(voters) == 3
    lagging = voters[0]
    assert set(profile.compacted) == set(voters[1:])
    assert sender in voters[1:] and profile.compacted[sender][0] > plan["cut"]
    sent_at = profile.compacted[sender][0]

    def local_count(node, key, count):
        status, body = local(node, key)
        if status in (404, 409, 503):
            return None
        assert status == 200, (node, key, status)
        document = json.loads(body, object_pairs_hook=unique_fields)
        if key == "doc":
            assert document["label"] == profile.label
        value = document["count"]
        assert type(value) is int
        return value if value == count else None

    def healthy():
        view = placement()
        if view is None or not stable_voter_reports(
            view, {group: voters}, backend="raft"
        ):
            return None
        if view["status"]["metadata_incarnation"] != plan["source_incarnation"]:
            raise AssertionError("catalog changed during return")
        for store in view["stores"]:
            node = store["store_id"]
            if node not in voters:
                continue
            (report,) = [
                row for row in store["group_statuses"] if row["group_id"] == group
            ]
            floor = profile.compacted.get(node, (plan["cut"] + 1,))[0]
            if report["raft_applied_index"] < floor:
                return None
        return True

    def recover(*, installing=False):
        if installing:
            # Only the publishing voter has a checkpoint newer than the
            # offline voter's last write. Elect it before adding a third vote.
            start(sender)
            start(lagging)
            assert read_index(sender) == 4
            wait(caught_up, "offline voter published the sender's checkpoint")
            wait(lambda: installed(lagging), "offline voter applied the checkpoint")
            (other,) = set(voters[1:]) - {sender}
            start(other)
        else:
            for node in voters[1:]:
                start(node)
            assert read_index(voters[1]) == 4
            start(lagging)
        reads = {}
        for node in voters:
            assert read_index(node) == 4
            reads[node] = {}
            for key, count in (("doc", 4), ("advanced-cut", 1), ("compaction-31", 32)):
                reads[node][key] = wait(
                    lambda n=node, k=key, v=count: local_count(n, k, v),
                    f"local return {node}/{key}",
                )
        wait(healthy, "all approved Raft voters reporting stable membership")
        return reads

    def caught_up():
        active = profile.active_snapshot(lagging, group)
        return True if active and active[0] == sent_at else None

    def stop_all():
        for node in voters:
            stop(node)

    # The tail row was committed while this voter was offline. A routed
    # read would be insufficient evidence that its projection caught up.
    recover(installing=True)
    wait(caught_up, "offline voter published a post-return checkpoint")
    stop_all()
    profile.verify_snapshot(
        lagging, approved, profile.imported["receipt_count"], after_compaction=True
    )
    assert profile.compacted[lagging][0] == sent_at
    current, generations = installed_generation(profile, plan, lagging)
    reconcile = _cold_recovery(profile, plan, digest, donors, donor_report, current)
    reads = recover()
    recovered_at = datetime.now(timezone.utc).strftime(UTC_FORMAT)
    stop_all()
    reopened = profile.verify_stopped(
        voters, plan, plan["source_incarnation"], ledger=current
    )
    return dict(reconcile(reopened, reads, recovered_at), generations=generations)
