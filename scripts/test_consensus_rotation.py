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

"""Detached verification of stopped QuePaxa WAL and projection rotations."""

from copy import deepcopy
import hashlib
from pathlib import Path

import pytest

import rewrap_stopped_consensus as rotate
from recovery.consensus_rotation import validate
from recovery.envelope_rotation import standalone_control_inventory
import test_rewrap_stopped_consensus as stopped

voter = stopped.voter


def _digest(label):
    return hashlib.sha256(label.encode()).hexdigest()


def evidence(voter):
    # Use the stopped command's actual plan and completion schemas. Build
    # detached membership from the resulting on-disk keys and WAL controls.
    for _ in voter.active:
        final = rotate.run([*voter.approved, "--advance"])
    plan = voter.plan
    pin = dict(root=str(voter.root), plan_sha256=voter.approved[-1])
    members, receipts = {}, {}
    for name, target in voter.active.items():
        path = voter.root / name / "directory.key"
        key = members[path] = dict(
            format="directory_key",
            path=str(path),
            owner=target.owner,
            ref="ref/" + name,
            sha256=stopped.digest(path),
            recovery_profile=target.role,
        )
        row = final["stores"][name]
        receipt = receipts[key["ref"]] = dict(
            ref=key["ref"],
            object_id=row["store_id"],
            wrapping_key_id=row["wrapping_key_id"],
            key_dependency=deepcopy(row["key_dependency"]),
        )
        if name in plan.get("compactions", {}):
            package = deepcopy(plan["compactions"][name])
            receipt.update(package)
            package.pop("quepaxa_transfer")
            key.update(package)
        for item in standalone_control_inventory(key):
            members[Path(item["path"])] = item
            receipts[item["ref"]] = dict(receipt, ref=item["ref"])
    return pin, plan, final, members, receipts, set(), set(), {}


@pytest.fixture
def rotation(voter):
    return evidence(voter)


@pytest.mark.parametrize("changed", [False, True])
def test_detached_compaction_requires_independent_receipt(
    voter, tmp_path, monkeypatch, changed
):
    name, _ = stopped.compacted_plan(voter, tmp_path, monkeypatch)
    rotation = evidence(voter)
    if changed:
        rotation[4]["ref/" + name]["quepaxa_transfer"]["index"] += 1
        with pytest.raises(ValueError, match="compaction evidence"):
            validate(*rotation)
    else:
        assert name in validate(*rotation).directories


@pytest.mark.parametrize("digest", ["0" * 64, _digest("")])
@pytest.mark.parametrize(
    "field", ["keyring", "mount_sha256", "payload_generation_sha256", "wal_protection"]
)
def test_detached_consensus_rejects_matching_empty_pins(rotation, field, digest):
    pin, plan, final, members, _, keys, stores, fingerprints = rotation
    wal = "group-12/node-4-quepaxa-epoch-2/wal"
    for document in (plan, final):
        if field == "keyring":
            document["rings"]["wal"][0]["sha256"] = digest
        elif field == "wal_protection":
            document[field][wal] = digest
            members[Path(pin["root"]) / wal / "wal.protection"]["sha256"] = digest
        else:
            document[field] = digest
    with pytest.raises(ValueError):
        validate(*rotation)
    assert not (keys or stores or fingerprints)


def test_detached_consensus_replay(rotation):
    pin, plan, _, members, _, keys, stores, fingerprints = rotation
    result = validate(*rotation)
    assert result.predecessors == {"wal-0", "data-0"}
    assert result.successors == {
        item["ref"]: item["recovery_profile"] + "-1"
        for item in members.values()
        if item["format"] == "directory_key"
    }
    assert result.node == 4
    assert result.identity == (plan["device"], plan["inode"])
    assert str(result.root) == pin["root"]
    assert result.plan_sha256 == pin["plan_sha256"]
    assert result.mount_sha256 == plan["mount_sha256"]
    assert result.directories == tuple(plan["stores"])
    assert len(keys) == len(stores) == len(result.successors) == 5
    assert len(fingerprints) == 4
    with pytest.raises(ValueError, match="duplicate"):
        validate(*rotation)


@pytest.mark.parametrize(
    "fault",
    [
        "version",
        "node",
        "epoch",
        "duplicate_shard",
        "reordered",
        "extra_field",
        "pending",
        "mount",
        "payload",
        "plan",
        "reused_key",
        "fingerprint",
        "wrong_ring",
        "missing_projection",
        "extra_session",
        "owner",
        "old_owner",
        "store_id",
        "wrong_member",
        "missing_envelope",
        "missing_current",
        "marker",
        "profile",
        "control_key",
    ],
)
def test_detached_consensus_rejects_inconsistent_evidence(rotation, fault):
    pin, plan, final, members, receipts, _, _, fingerprints = rotation
    wal = "group-12/node-4-quepaxa-epoch-2/wal"
    projection = "data-apply-groups/group-12"
    store = Path(pin["root"]) / wal
    current = store / "wal/index"
    if fault == "pending":
        final["pending"] = [wal]
    elif fault == "mount":
        final["mount_sha256"] = _digest("clone")
    elif fault == "payload":
        final["payload_generation_sha256"] = _digest("changed")
    elif fault == "plan":
        final["plan_sha256"] = _digest("stale")
    elif fault == "fingerprint":
        fingerprints[plan["rings"]["wal"][0]["sha256"]] = plan["rings"]["data"][0]
    elif fault == "owner":
        members[store / "directory.key"]["owner"] = "wrong"
    elif fault == "wrong_member":
        receipts["ref/" + projection]["key_dependency"]["member"] = "another"
    elif fault == "missing_envelope":
        del members[store / "directory.key"]
    elif fault == "missing_current":
        del members[current]
    elif fault == "marker":
        members[store / "wal.protection"]["sha256"] = _digest("changed")
    elif fault == "profile":
        members[current]["recovery_profile"] = "data"
    elif fault == "control_key":
        receipts[members[current]["ref"]]["wrapping_key_id"] = "data-1"
    elif fault == "old_owner":
        plan["stores"][wal]["key_dependency"]["member"] = "wrong"
    elif fault == "store_id":
        final["stores"][wal]["store_id"] = "ed" * 16
    else:
        for document in (plan, final):
            if fault == "version":
                document["version"] = True
            elif fault == "node":
                document["node"] = 7
            elif fault == "epoch":
                document["shards"][0]["epoch"] = 3
            elif fault == "duplicate_shard":
                document["shards"].append(document["shards"][0])
            elif fault == "reordered":
                document["shards"].reverse()
            elif fault == "extra_field":
                document["shards"][0]["skip"] = True
            elif fault == "reused_key":
                document["rings"]["wal"][0] = document["rings"]["data"][0]
            elif fault == "wrong_ring":
                document["rings"]["wal"].reverse()
            elif fault == "missing_projection":
                del document["stores"][projection]
                del document["wal_protection"][projection]
            elif fault == "extra_session":
                document["stores"]["api-transaction-sessions"] = document["stores"][wal]
                document["wal_protection"]["api-transaction-sessions"] = _digest(
                    "marker"
                )
            else:
                raise AssertionError(fault)
    with pytest.raises(ValueError):
        validate(*rotation)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "root",
        "switch",
        "omitted",
        "wrong_node",
        "primary_key",
        "retained_owner",
        "retained_digest",
        "retained_receipt",
        "retained_missing",
        "retained_live",
        "changed_journal_index",
        "missing_primary_marker",
        "missing_approval",
        "owner",
        "receipt",
    ],
)
def test_fleet_consensus_requires_complete_cold_disk(voter, fault):
    import json
    from recovery import voter_rotation as fleet
    from recovery.retained_inventory import directory_envelope_members

    from recovery.envelope_rotation import control_inventory, storage_controls
    from test_frozen_inventory import history as create_history

    imported, image, installed = create_history(voter.root / "group-13")
    voter.plan = rotate.run(voter.command)
    plan_path = Path(voter.approved[-3])
    plan_path.write_text(json.dumps(voter.plan))
    voter.approved[-1] = stopped.digest(plan_path)
    pin, plan, final, members, receipts, *_ = evidence(voter)
    archive = str(installed.relative_to(voter.root))
    frozen = plan["retained_primary"][archive]
    if fault == "missing_approval":
        for document in (plan, final):
            del document["retained_wal_controls"]
    pin["plan_sha256"] = final["plan_sha256"] = hashlib.sha256(
        json.dumps(plan).encode()
    ).hexdigest()
    docs = {"plan": json.dumps(plan).encode(), "completion": json.dumps(final).encode()}
    pin.update(
        plan="plan",
        completion="completion",
        completion_sha256=hashlib.sha256(docs["completion"]).hexdigest(),
    )
    entry = dict(
        voter_rotations=[pin], scope=dict(directory_envelope_roots=[str(voter.root)])
    )
    primary = fleet.store_owners(
        "quepaxa", plan["root_id"], [s["group"] for s in plan["shards"]]
    )
    for name, owner in primary.items():
        path = voter.root / name / "directory.key"
        members[path] = dict(
            path=str(path), owner=owner, format="directory_key", ref=name
        )
        receipts[name] = dict(
            ref=name, object_id=_digest(name)[:32], wrapping_key_id="primary"
        )
    roster = {
        key["ref"]: receipts[key["ref"]]["wrapping_key_id"]
        for key in members.values()
        if key["format"] == "directory_key"
    }
    member = dict(voter="4", data_root_id=plan["root_id"], stores=roster)
    history = voter.root / archive / "directory.key"
    members[history] = dict(
        frozen, path=str(history), ref="history", format="directory_key"
    )
    receipts["history"] = dict(
        ref="history",
        object_id=receipts[name]["object_id"],
        wrapping_key_id="old-primary",
        expected_sha256=frozen["sha256"],
    )
    for store in (imported, imported / "change_journal", image):
        label = str(store.relative_to(voter.root))
        envelope = store / "directory.key"
        key = members[envelope] = dict(
            plan["retained_primary"][label],
            path=str(envelope),
            ref=label,
            format="directory_key",
        )
        row = receipts[label] = dict(
            ref=label,
            object_id=_digest(label)[:32],
            wrapping_key_id="old-primary",
            expected_sha256=key["sha256"],
        )
        if store != image:
            for control in control_inventory(key, storage_controls(store, {})):
                members[Path(control["path"])] = control
                receipts[control["ref"]] = dict(
                    row, ref=control["ref"], expected_sha256=control["sha256"]
                )
    if fault == "changed_journal_index":
        index = members[imported / "change_journal/wal/index"]
        index["sha256"] = receipts[index["ref"]]["expected_sha256"] = _digest("changed")
    elif fault == "missing_primary_marker":
        del members[imported / "wal.protection"]
    elif fault == "retained_owner":
        members[history]["owner"] = primary[name]
    elif fault == "retained_digest":
        members[history]["sha256"] = _digest("other")
    elif fault == "retained_receipt":
        receipts["history"]["expected_sha256"] = _digest("other")
    elif fault == "retained_missing":
        del members[history]
    elif fault == "retained_live":
        roster["history"] = "old-primary"
    if fault == "owner":
        members[path]["owner"] = "unrelated"
    elif fault == "omitted":
        del members[path]
    elif fault == "wrong_node":
        member["voter"] = "7"
    elif fault == "primary_key":
        roster[name] = "new"
    elif fault == "receipt":
        del roster["ref/" + next(iter(final["stores"]))]
    elif fault == "root":
        entry["scope"]["directory_envelope_roots"] = [str(voter.root.parent)]
    elif fault == "switch":
        store = voter.root / next(iter(final["stores"]))
        store.rename(store.with_name("previous"))
        store.mkdir()

    def verify():
        bindings = fleet.RotationBindings()
        _, rotations = fleet.reconcile(
            entry,
            list(members.values()),
            dict(copies=list(receipts.values())),
            docs.__getitem__,
            bindings=bindings,
        )
        assert bindings.data_voters == {(plan["incarnation"], plan["node"])}
        assert bindings.placements == {
            (plan["incarnation"], shard["group"]): (
                shard["application"],
                shard["epoch"],
            )
            for shard in plan["shards"]
        }
        fleet.require_live_roster(rotations, [member])
        fleet.check_rotation_mounts(
            rotations, directory_envelope_members(voter.root, track_payloads=True)[2]
        )

    if fault:
        with pytest.raises(ValueError):
            verify()
    else:
        verify()


@pytest.mark.parametrize(
    "node,application,epoch,conflicts",
    [
        (6, 12, 2, set()),
        (4, 12, 2, {"one", "three"}),
        (6, 11, 2, {"one", "two", "three"}),
        (6, 12, 1, {"one", "two", "three"}),
    ],
)
def test_consensus_scope_identity_and_placement(node, application, epoch, conflicts):
    from recovery.voter_rotation import RotationBindings, conflicting_scopes

    def disk(catalog, voter, app=12, serving=2):
        return RotationBindings(
            data_voters={(catalog, voter)},
            placements={(catalog, 100): (app, serving)},
        )

    scopes = {
        "one": disk("a", 4),
        "two": disk("a", 5),
        "three": disk("a", node, application, epoch),
        "other": disk("b", 4, 99, 7),
    }
    assert conflicting_scopes(scopes) == conflicts


def test_detached_consensus_retry_does_not_inherit_a_partial_audit(rotation):
    _, plan, _, members, _, keys, stores, fingerprints = rotation
    # An earlier voter already passed. The last store on this voter fails
    # verification, and its independent evidence is supplied on retry.
    keys.add(Path("/other/directory.key"))
    stores.add("dd" * 16)
    fingerprints[_digest("prior")] = {"id": "previous"}
    prior = deepcopy((keys, stores, fingerprints))
    path = Path(plan["root"]) / next(reversed(plan["stores"])) / "directory.key"
    row = members.pop(path)
    with pytest.raises(ValueError, match="missing consensus rotation audit"):
        validate(*rotation)
    assert (keys, stores, fingerprints) == prior
    members[path] = row
    assert len(validate(*rotation).successors) == len(plan["stores"])
    assert (
        keys >= prior[0]
        and stores >= prior[1]
        and fingerprints.items() >= prior[2].items()
    )


def _successor_package(package):
    result = deepcopy(package)
    result["quepaxa_generation"].update(
        id=None, selector_sha256=None, cut_index=None, cut_hash=None
    )
    return result


def test_successor_cannot_pin_both_initial_and_selected_wals(
    voter, tmp_path, monkeypatch
):
    from recovery.consensus_rotation import _targets

    name, _ = stopped.compacted_plan(voter, tmp_path, monkeypatch)
    plan = voter.plan
    plan["shards"][1]["epoch"] = 2
    selected = name.replace("node-4/", "node-4-quepaxa-epoch-2/")
    original = "group-13/node-4-quepaxa-epoch-2/wal"
    package = plan["compactions"][name]
    for path, pin in ((original, _successor_package(package)), (selected, package)):
        assert path in _targets(dict(plan, compactions={path: pin}))
    pins = {original: _successor_package(package), selected: package}
    for order in (pins, dict(reversed(pins.items()))):
        with pytest.raises(ValueError, match="compacted WAL"):
            _targets(dict(plan, compactions=order))


def test_one_stopped_voter_cannot_replay_two_transfer_scopes(
    voter, tmp_path, monkeypatch
):
    from recovery.consensus_rotation import _targets

    name, _ = stopped.compacted_plan(voter, tmp_path, monkeypatch)
    plan = voter.plan
    original = "group-12/node-4-quepaxa-epoch-2/wal"
    package = _successor_package(plan["compactions"][name])
    package["quepaxa_generation"]["group"] = 12
    transfer = package["quepaxa_transfer"]
    for item in transfer["transfer_dependencies"].values():
        item["member"] = item["member"].replace("group-13/", "group-12/")
    plan["compactions"][original] = package
    assert original in _targets(plan)
    prior = transfer["transfer_scope"]
    changed = "bc" * 16
    package["quepaxa_generation"]["transfer_scope"] = changed
    transfer["transfer_scope"] = changed
    for item in transfer["transfer_dependencies"].values():
        item["member"] = item["member"].replace(prior, changed)
    assert original in _targets(dict(plan, compactions={original: package}))
    with pytest.raises(ValueError, match="transfer scope"):
        _targets(plan)


@pytest.mark.parametrize(
    "claim",
    [
        {"status": "unverified"},
        {"status": "unknown"},
        {"expected_sha256": _digest("different-envelope")},
        {"ref": "other-voter"},
        {"quepaxa_history": {"node": 4}},
        {"quepaxa_transfer": {"index": 17}},
        {"quepaxa_package_sha256": _digest("unknown")},
    ],
)
def test_active_rotation_receipt_cannot_claim_other_or_unplanned_evidence(
    rotation, claim
):
    _, _, _, _, receipts, *_ = rotation
    receipts["ref/group-12/node-4-quepaxa-epoch-2/wal"].update(claim)
    with pytest.raises(
        ValueError,
        match="consensus rotation audit|unplanned compaction|audited envelope",
    ):
        validate(*rotation)
