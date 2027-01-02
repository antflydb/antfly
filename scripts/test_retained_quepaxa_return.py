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

"""Offline donor collection and native return recovery joins."""

import hashlib
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

import collect_quepaxa_data_inventory as collector
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as audit
from recovery import retained_return
from recovery.native_return import plan_digest, source_binding
from recovery.quepaxa import Shard, data_directories
from recovery.replica_directories import (
    Directory,
    group_projection,
    root_directories,
    table_directories,
)
from recovery.replica_envelopes import EnvelopeRegister
from recovery.replica_roster import (
    LiveReplicaOwners,
    PLACEMENT_FORMAT,
    placement_digest,
)
from recovery.retained_inventory import inventory
from recovery.rolling import membership_schedule
from test_collect_quepaxa_data_inventory import SCOPE, SHARDS, replica


DESTINATION = "23" * 16
TRANSFER = "34" * 16
FIELD = retained_return.FIELD
# v4 pin for approved_plan(Shard(12, 91)) with target voters [2, 5].
OVERLAPPING = "e9533fe10b119c8a765d757805b312754fb47d34ade4226905e7fd9261c2354b"


def approved_plan(shard):
    return dict(
        source_incarnation=SCOPE,
        source_group=shard.group,
        source_epoch=shard.epoch,
        source_application=shard.application,
        target_incarnation=DESTINATION,
        target_group=shard.group,
        source_voters=[2, 4],
        target_voters=[5, 6],
        migration=91,
        cut=25,
        prefix_hash="ab" * 32,
        snapshot_sha256="ac" * 32,
        receipts_sha256="ad" * 32,
        scoped_outcomes_sha256=None,
        capture_pin="ae" * 32,
        image_source=4,
        identified_rows=True,
        protected_native=True,
    )


@pytest.fixture
def donors(tmp_path):
    disks = [replica(tmp_path, node, f"{node:02x}" * 16) for node in (2, 4)]
    approvals = tmp_path / "approvals.json"
    plans = [approved_plan(shard) for shard in SHARDS]
    approvals.write_text(
        json.dumps([dict(plan=plan, authorized=plan_digest(plan)) for plan in plans])
    )
    register = tmp_path / "envelopes.json"
    rows = {}
    for node, disk, root, *_ in disks:
        for target in data_directories(int(node), SCOPE.encode().hex(), root, SHARDS):
            path = disk / target.path / "directory.key"
            rows[str(path)] = dict(
                use="retained",
                owner=target.owner,
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            )
    register.write_text(json.dumps(dict(version=1, envelopes=rows)))
    return dict(
        incarnation=SCOPE,
        members=[],
        shards=SHARDS,
        voters=[],
        retained=disks,
        retired_members=[2, 4],
        replica_envelopes_pin=(
            register,
            hashlib.sha256(register.read_bytes()).hexdigest(),
        ),
        retained_only=True,
        approved_returns=[
            (approvals, plan["source_group"], plan_digest(plan)) for plan in plans
        ],
    )


def test_retained_donors_cannot_be_their_own_successors(tmp_path):
    plan = dict(approved_plan(Shard(12, 91)), target_voters=[2, 5])
    approvals = tmp_path / "approvals.json"
    approvals.write_text(json.dumps([dict(plan=plan, authorized=OVERLAPPING)]))
    with pytest.raises(ValueError, match="disjoint"):
        retained_return.approvals([(approvals, 12, OVERLAPPING)], SCOPE, [2, 4])
    with pytest.raises(ValueError, match="disjoint"):
        retained_return.require_donors({OVERLAPPING: plan}, [])


def test_retained_donors_require_both_register_and_approval(
    donors, monkeypatch, capsys
):
    args = [
        "collect",
        "--incarnation",
        SCOPE,
        "--retained-only",
        "--retired-members",
        "2",
        "4",
    ]
    for shard in SHARDS:
        args.extend(
            ["--shard", str(shard.group), str(shard.application), str(shard.epoch)]
        )
    for pin in donors["approved_returns"]:
        args.extend(["--approved-return", *map(str, pin)])
    for disk in donors["retained"]:
        args.extend(["--retained", *map(str, disk)])
    args.extend(["--replica-envelopes", *map(str, donors["replica_envelopes_pin"])])
    monkeypatch.setattr(sys, "argv", args)
    collector.main()
    raw = capsys.readouterr().out
    plans = {}
    copies = inventory(raw, key_descriptors=True, retained_returns=plans)
    assert set(plans) == {pin[2] for pin in donors["approved_returns"]}
    # Historical inventory includes both epochs. Live cutover still requires 1.
    assert {plan["source_epoch"] for plan in plans.values()} == {1, 2}
    assert all(copy["ref"].startswith("retained-") for copy in copies)
    assert len([c for c in copies if c["format"] == "directory_key"]) == 20
    register = EnvelopeRegister.load(donors["replica_envelopes_pin"])
    retained = [c["ref"] for c in copies if c["format"] == "directory_key"]
    register.audit(
        copies,
        dict(id="old", inventory=Path("donors.json")),
        dict(retained_directories={"old": retained}),
    )
    with pytest.raises(ValueError, match="require key descriptors"):
        inventory(raw, retained_returns={})
    with pytest.raises(ValueError, match="donor roster"):
        retained_return.require_donors(
            plans, [copy for copy in copies if "/node-4/" not in copy["ref"]]
        )
    next(iter(plans.values()))["target_voters"] = [5]
    with pytest.raises(ValueError, match="conflicting approved"):
        retained_return.require_donors(plans, copies)
    with pytest.raises(ValueError, match="approvals differ"):
        fleet.match_local_inventory(
            raw, {"copies": [], FIELD: plans}, require_voter_controls=True
        )


@pytest.mark.parametrize(
    "change, reason",
    [
        (dict(retained_only=False, approved_returns=[]), "live"),
        (dict(approved_returns=[]), "used together"),
        (dict(members=[2]), "no live voters"),
        (dict(retired_members=[2]), "approved donor roster"),
        (dict(retired_members=[]), "approved donor roster"),
        (dict(replica_envelopes_pin=None), "replica-envelopes"),
        (dict(retained=[]), "missing retained disk"),
    ],
)
def test_retained_only_is_not_a_roster_override(donors, change, reason):
    with pytest.raises(ValueError, match=reason):
        collector.collect(**(donors | change))


def test_retained_only_rejects_partial_or_unregistered_source(donors):
    donors["retained"].pop()
    with pytest.raises(ValueError, match="missing retained disk"):
        collector.collect(**donors)
    path, digest = donors["replica_envelopes_pin"]
    donors["replica_envelopes_pin"] = path, "0" * len(digest)
    with pytest.raises(ValueError, match="register digest"):
        collector.collect(**donors)


def test_return_bindings_use_independent_inventory_and_reject_a_second_plan(donors):
    # Exercise the inventory join separately from the mounted store walk.
    manifest = collector.collect(**donors)
    manifest["copies"] = [
        item
        for item in manifest["copies"]
        if item["format"] == "directory_key"
        and item["owner"].startswith("quepaxa-wal/")
    ]
    report = {
        FIELD: sorted(manifest[FIELD]),
        "copies": [
            dict(
                ref=item["ref"],
                format="directory_key",
                recovery_profile=item["recovery_profile"],
                status="verified_other_key",
                expected_sha256=item["sha256"],
                wrapping_key_id="current",
                object_id=f"{i:032x}",
                index_format="primary",
                required_wal_cipher="aes256-gcm",
            )
            for i, item in enumerate(manifest["copies"], 1)
        ],
    }
    donor = fleet.FleetEvidence(["old"])
    donor.envelope_bindings = fleet.match_local_inventory(
        json.dumps(manifest),
        report,
        require_voter_controls=True,
        retained_returns=donor.retained_returns,
    )
    assert donor.retained_returns == manifest[FIELD]
    plan = next(iter(donor.retained_returns.values()))
    assert source_binding(plan) in donor.envelope_bindings
    assert (
        ("native_return_receipts", plan_digest(plan)),
        (plan["target_group"], plan["cut"], plan["receipts_sha256"]),
    ) in donor.envelope_bindings
    bundle = fleet.FleetEvidence(["old"])
    bundle.envelope_bindings = [source_binding(dict(plan, migration=92))]
    reports = {
        "donor": (dict(audit=fleet.LOCAL), report, donor),
        "bundle": (dict(audit=fleet.LOCAL), dict(copies=[]), bundle),
    }
    results = {name: dict(status=fleet.CLEAR) for name in reports}
    fleet.fleet_status(["old"], reports, results)
    assert {result["status"] for result in results.values()} == {fleet.UNVERIFIED}
    assert results["donor"]["reason"] == "conflicting fleet envelope bindings"


@pytest.mark.parametrize(
    "dependency, status, code",
    [(False, retained_return.PENDING, 2), (True, fleet.DEPENDENCY, 1)],
)
def test_donor_only_audit_never_clears(
    donors, tmp_path, monkeypatch, capsys, dependency, status, code
):
    manifest = collector.collect(**donors)
    path = tmp_path / "donors.json"
    path.write_text(json.dumps(manifest))
    monkeypatch.setattr(
        audit, "pin_executable", lambda _: [audit.recovery_generation(path)]
    )
    monkeypatch.setattr(audit, "pin_recovery_authorities", lambda *_: {})
    monkeypatch.setattr(
        audit,
        "verify_with_deadline",
        lambda *_: dict(status="requires_key" if dependency else "verified_other_key"),
    )
    monkeypatch.setattr(audit, "retention_conflict", lambda *_: None)
    monkeypatch.setattr(audit, "reconcile_directory_envelopes", lambda *_, **kwargs: [])
    args = [str(path), "--retiring-key", "old", "--require-key-descriptors"]
    for _, root, *_ in donors["retained"]:
        args.extend(["--directory-envelope-root", str(root)])
    assert audit.main(args) == code
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == status
    assert result[FIELD] == sorted(manifest[FIELD])
    assert "capture_pin" not in json.dumps(result)


def test_return_scope_approval_needs_independent_registered_audit(donors, tmp_path):
    approved = [pin[2] for pin in donors["approved_returns"]]
    register, digest = donors["replica_envelopes_pin"]
    entry = dict(
        id="donors",
        audit=fleet.LOCAL,
        inventory="donors.json",
        inventory_sha256="1" * 64,
        report="audit.json",
        report_sha256="2" * 64,
        replica_envelopes=register.name,
        replica_envelopes_sha256=digest,
        key_dependency_version=1,
        scope=dict(directory_envelope_roots=[str(tmp_path)], repository_roots=[]),
        retiring_keys=["prior"],
        retiring_archive_ciphers=[],
    )
    plan = dict(
        version=4,
        not_before="2026-12-01T00:00:00Z",
        valid_until="2026-12-02T00:00:00Z",
        require_audit_pins=True,
        fleet_retiring_keys=["prior"],
        scopes=[entry],
        voter_recovery=dict(
            path="recovered.json",
            sha256="3" * 64,
            roster=[],
            retained_directories={"donors": ["registered"]},
            retained_quepaxa_returns={"donors": approved},
        ),
    )
    _, _, _, _, _, recoveries = fleet.read_plan(json.dumps(plan), tmp_path)
    assert recoveries["voter_recovery"][FIELD]["donors"] == approved
    for fields in (
        ("replica_envelopes", "replica_envelopes_sha256"),
        ("key_dependency_version",),
        ("report_sha256",),
    ):
        partial = dict(
            plan, scopes=[{k: v for k, v in entry.items() if k not in fields}]
        )
        if "report_sha256" in fields:
            del partial["require_audit_pins"]
        with pytest.raises(ValueError, match="register or audit pins"):
            fleet.read_plan(json.dumps(partial), tmp_path)


@pytest.fixture
def recovery_case(tmp_path):
    """Feed audited owners and operator receipts through the real fleet join."""
    shard = Shard(12, 91)
    plan = approved_plan(shard)
    digest = plan_digest(plan)
    recovery = dict(
        roster=[],
        retained_directories={"old": []},
        retained_quepaxa_returns={"old": [digest]},
    )
    reports = {}
    document = dict(version=1, voters=[])
    for scope in ("old", "new"):
        entry = dict(
            id=scope,
            audit=fleet.LOCAL,
            inventory=tmp_path / f"{scope}.json",
            inventory_sha256=("1" if scope == "old" else "2") * 64,
            replica_envelopes=tmp_path / f"{scope}.register",
            key_dependency_version=1,
        )
        report = dict(
            copies=[],
            completed_at="2026-12-01T01:00:00Z",
            directory_envelope_coverage=[],
        )
        scan = fleet.FleetEvidence(["old-key"])
        reports[scope] = entry, report, scan
        old = scope == "old"
        if old:
            report[FIELD] = [digest]
            scan.retained_returns = {digest: plan}
        else:
            entry["raft_snapshot_transfer_scopes"] = [TRANSFER]
        for node in plan["source_voters" if old else "target_voters"]:
            root = f"{node:02x}" * 16
            disk = tmp_path / f"disk-{node}"
            group = plan["source_group"]
            identity = dict(cluster=SCOPE, voter=str(node), scope_id=scope, rollout="r")
            member = dict(**identity, stores={})
            receipt = dict(
                **identity,
                inventory_sha256=entry["inventory_sha256"],
                cold_reopen=True,
                local_read=True,
                quorum_healthy=True,
                recovered_at="2026-12-01T02:00:00Z",
                stores={},
            )
            if old:
                stores = data_directories(node, SCOPE.encode().hex(), root, [shard])
            else:
                owner = f"antfly/data-raft/wal/v1/{root}/{group}/{node}"
                prefix = f"group-{group}/node-{node}"
                stores = [
                    Directory("wal", f"{prefix}/raft-log/state-wal", owner),
                    *root_directories(root),
                    group_projection(root, group),
                    *table_directories("raft", root, group),
                ]
                recovery["roster"].append(member)
                document["voters"].append(receipt)
            for store in stores:
                ref = f"node-{node}/{store.path}"
                key = f"{store.role}-key"
                store_id = f"{len(scan.directory_paths) + 1:032x}"
                envelope = hashlib.sha256(ref.encode()).hexdigest()
                scan.directory_paths[ref] = disk / store.path / "directory.key"
                scan.directory_owners[ref] = store.owner
                report["copies"].append(
                    dict(
                        ref=ref,
                        format="directory_key",
                        expected_sha256=envelope,
                        wrapping_key_id=key,
                        object_id=store_id,
                    )
                )
                if old:
                    recovery["retained_directories"]["old"].append(ref)
                    continue
                member["stores"][ref] = key
                receipt["stores"][ref] = dict(
                    store_id=store_id, envelope_sha256=envelope, wrapping_key_id=key
                )
                if store.role == "wal":
                    snapshot = dict(
                        ref=f"checkpoint-{node}",
                        format="raft_snapshot",
                        path=str(disk / prefix / "snapshots" / "state-25-1.snap"),
                        owner=store.owner,
                        index=25,
                        term=1,
                        transfer_scope=TRANSFER,
                        native_return=dict(
                            plan_sha256=digest,
                            cut=plan["cut"],
                            receipt_set_sha256=plan["receipts_sha256"],
                            receipt_count=7,
                        ),
                        payload_key_id="transfer",
                        primary_key_id="transfer",
                        witness_key_id="transfer",
                        frozen_key_id=None,
                    )
                    scan.raft_packages.register(tmp_path, snapshot)
                    scan.raft_packages.by_wal[ref] = [snapshot]
            report["directory_envelope_coverage"].append(
                dict(path=str(disk), envelope_count=len(stores))
            )

    def verify():
        raw = json.dumps(document).encode()
        recovery["sha256"] = hashlib.sha256(raw).hexdigest()
        return fleet.match_voter_recovery(
            recovery, raw, reports, ["old-key"], datetime(2026, 12, 2, tzinfo=UTC)
        )

    return recovery, document, reports, verify


def test_retained_return_requires_complete_separate_raft_recovery(recovery_case):
    _, _, reports, verify = recovery_case
    result = verify()
    assert result == dict(
        status="verified", voter_count=2, retained_directory_count=12, store_count=12
    )
    # An authenticated later checkpoint can supersede the installation.
    for offset, (checkpoint,) in enumerate(
        reports["new"][2].raft_packages.by_wal.values()
    ):
        checkpoint["index"] = 29 + offset
    assert verify() == result


@pytest.mark.parametrize(
    "changed,adding,relocated",
    [(12, False, False), (12, True, False), (13, False, True), (13, False, False)],
)
def test_return_guard_fences_only_the_returned_group(changed, adding, relocated):
    # All stages cover the same physical voters in aggregate. The ordinary
    # rolling and owner checks accept a legitimate joint change in either
    # group. The returned group itself has no admission for such a change.
    voters = ["5", "6", "7", "8"]
    full = dict(voters=voters, quorum=3)
    smaller = dict(voters=voters[:3], quorum=2)
    before, after = (smaller, full) if adding else (full, smaller)

    def stage(config):
        groups = {"12": full, "13": full, **{str(changed): config}}
        generations = {}
        for name, members in groups.items():
            ids = set(members["voters"]) | set(
                members.get("outgoing", {}).get("voters", [])
            )
            generations[name] = dict.fromkeys(ids, 0)
        if relocated:
            generations["12"]["5"] = 1
        placement = dict(backend="raft", generations=generations)
        return dict(
            groups=groups,
            placement=placement,
            membership_sha256=placement_digest(SCOPE, groups, placement),
        )

    pin = dict(
        **stage(before),
        initial_processes={v: f"pid-{v}" for v in voters},
        keyrings={v: ["current"] for v in voters},
        membership_format=PLACEMENT_FORMAT,
        membership_transitions=[
            dict(stage(dict(after, outgoing=before)), after_restarts=1),
            dict(stage(after), after_restarts=2),
        ],
    )
    membership_schedule(pin, set(voters), cluster=SCOPE)
    owners = LiveReplicaOwners()
    owners.backends = {(SCOPE, group): "raft" for group in (12, 13)}
    owners.group_voters = {SCOPE: {"12": set(voters), "13": set(voters)}}
    rolling = {SCOPE: pin}
    owners.check_catalog_membership(rolling)
    args = dict(rolling=rolling), SCOPE, 12, set(voters)
    if changed == 12 or relocated:
        with pytest.raises(ValueError, match="returned Raft (placement|voter)"):
            retained_return._require_fixed_membership(*args)
    else:
        retained_return._require_fixed_membership(*args)


@pytest.mark.parametrize(
    "fault, reason",
    [
        ("omitted-donors", "donor scopes"),
        ("no-approval", "donor scopes"),
        ("wrong-approval", "donor approvals"),
        ("wrong-live-cluster", "recovered Raft destination"),
        ("prior-epoch", "authenticated successor history and signed readiness"),
        ("reused-donor", "inadmissible native return cutover roster"),
        ("omitted-target", "recovered Raft destination"),
        ("no-cold-reopen", "incomplete or stale voter recovery"),
        ("no-live-snapshot", "live returned Raft checkpoint"),
        ("before-cut", "live returned Raft checkpoint"),
        ("no-witness", "transfer evidence"),
        ("later-no-witness", "transfer evidence"),
        ("unrelated-wal", "transfer evidence"),
        ("no-binding", "approved native return"),
        ("null-binding", "approved native return"),
        ("wrong-plan", "approved native return"),
        ("wrong-return-cut", "approved native return"),
        ("receipt-count", "imported receipt sets disagree"),
        ("receipt-set", "imported receipt sets disagree"),
        ("unanimous-wrong-set", "disagree with approved return"),
        ("mixed-active", "approved native return"),
        ("no-transfer-pins", "transfer scopes"),
        ("mixed-transfer", "transfer scopes disagree"),
        ("unverified-primary", "primary, journal or projection"),
    ],
)
def test_incomplete_retained_return_blocks_fleet(recovery_case, fault, reason):
    recovery, document, reports, verify = recovery_case
    entry, _, scan = reports["new"]
    checkpoint = next(iter(scan.raft_packages.by_wal.values()))[0]
    if fault == "omitted-donors":
        del reports["old"]
        del recovery["retained_directories"]["old"]
    elif fault == "no-approval":
        del recovery[FIELD]
    elif fault == "wrong-approval":
        recovery[FIELD]["old"] = ["b" * 64]
    elif fault == "wrong-live-cluster":
        for member in recovery["roster"] + document["voters"]:
            member["cluster"] = DESTINATION
    elif fault in ("prior-epoch", "reused-donor"):
        _, donor, donor_scan = reports["old"]
        plan = next(iter(donor_scan.retained_returns.values()))
        if fault == "prior-epoch":
            plan["source_epoch"] = 2
            digest = plan_digest(plan)
            # Matching active checkpoints alone cannot prove a signed
            # successor activation or the inherited predecessor prefix.
            for (row,) in scan.raft_packages.by_wal.values():
                row["native_return"]["plan_sha256"] = digest
        else:
            plan["target_voters"] = [2, 5]
            # Exercise the independent fleet guard with the matching v4 pin.
            digest = OVERLAPPING
        donor[FIELD] = [digest]
        donor_scan.retained_returns = {digest: plan}
        recovery[FIELD]["old"] = [digest]
    elif fault == "omitted-target":
        member = recovery["roster"].pop()
        document["voters"].pop()
        recovery["retained_directories"]["new"] = list(member["stores"])
    elif fault == "no-cold-reopen":
        document["voters"][0]["cold_reopen"] = False
    elif fault == "no-live-snapshot":
        scan.raft_packages.active_refs.clear()
    elif fault == "before-cut":
        checkpoint["index"] = 24
    elif fault in ("no-witness", "later-no-witness"):
        if fault == "later-no-witness":
            checkpoint["index"] += 1
        checkpoint["witness_key_id"] = None
    elif fault == "unrelated-wal":
        checkpoint["owner"] = f"antfly/data-raft/wal/v1/{'51' * 16}/12/99"
    elif fault == "no-binding":
        del checkpoint["native_return"]
    elif fault == "null-binding":
        checkpoint["native_return"] = None
    elif fault == "wrong-plan":
        checkpoint["native_return"]["plan_sha256"] = "aa" * 32
    elif fault == "wrong-return-cut":
        checkpoint["native_return"]["cut"] -= 1
    elif fault == "receipt-count":
        checkpoint["native_return"]["receipt_count"] += 1
    elif fault == "receipt-set":
        checkpoint["native_return"]["receipt_set_sha256"] = "ac" * 32
    elif fault == "unanimous-wrong-set":
        # Every voter can agree on the same wrong set, including after compaction.
        for (row,) in scan.raft_packages.by_wal.values():
            row["index"] += 1
            row["native_return"]["receipt_set_sha256"] = "ac" * 32
    elif fault == "mixed-active":
        # A correct later publication cannot mask another mountable checkpoint.
        latest = dict(checkpoint, ref="latest", index=26)
        scan.raft_packages.active_refs.add("latest")
        next(iter(scan.raft_packages.by_wal.values())).append(latest)
        for refs in scan.raft_packages.locations.values():
            if checkpoint["ref"] in refs:
                refs.add("latest")
        checkpoint["native_return"] = None
    elif fault == "no-transfer-pins":
        del entry["raft_snapshot_transfer_scopes"]
    elif fault == "mixed-transfer":
        checkpoint["transfer_scope"] = "7" * 32
        entry["raft_snapshot_transfer_scopes"].append("7" * 32)
    elif fault == "unverified-primary":
        for suffix in ("", "/change_journal"):
            ref = "node-5/group-12/table-db" + suffix
            del scan.directory_paths[ref]
            del scan.directory_owners[ref]
            for row in (document["voters"][0], recovery["roster"][0]):
                del row["stores"][ref]
        reports["new"][1]["directory_envelope_coverage"][0]["envelope_count"] -= 2
    with pytest.raises(ValueError, match=reason):
        verify()
