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

import hashlib
import json

import pytest

from recovery.quepaxa_history import history_fields, history_targets
from recovery.retained_inventory import directory_envelope_members, inventory


SCOPE = "ad" * 32
ARCHIVE = f"quepaxa-history-archives/{SCOPE}/42-7"
MANIFEST = b'{"config":{"members":[4,5,6]}}'


@pytest.fixture
def pin():
    return dict(
        manifest_sha256=hashlib.sha256(MANIFEST).hexdigest(),
        node=4,
        voters=3,
        compacted=False,
        ready=dict(
            group=42,
            predecessor_epoch=7,
            plan_digest=[1] * 32,
            cut=dict(index=27, hash=[2] * 32),
        ),
    )


@pytest.fixture
def archive(tmp_path):
    root = tmp_path.resolve()
    path = root / ARCHIVE
    (path / "wal").mkdir(parents=True)
    (path / "wal/directory.key").write_bytes(b"envelope")
    (path / "archive.v1.json").write_bytes(MANIFEST)
    return root


@pytest.mark.parametrize("compacted", [False, True])
def test_history_inventory(archive, pin, compacted):
    if compacted:
        pin.update(compacted=True, transfer_scope="ad" * 16, snapshot_index=21)
    (entry,) = history_targets(4, SCOPE, [(91, "previous", pin)])
    label, target, profile = entry
    assert label == target.path == f"{ARCHIVE}/wal"
    assert target.owner == f"quepaxa-history-archive/{SCOPE}/91/42/7/4"
    assert profile == "previous"
    _, _, generations, _ = directory_envelope_members(archive, track_payloads=True)
    fields = history_fields(archive, target, generations, {})
    assert fields == {"quepaxa_history": pin}
    row = dict(
        ref=label,
        format="directory_key",
        path=str(archive / target.path / "directory.key"),
        owner=target.owner,
        sha256=hashlib.sha256(b"envelope").hexdigest(),
        recovery_profile=profile,
        **fields,
    )
    inventory(json.dumps({"version": 1, "copies": [row]}))


@pytest.mark.parametrize("fault", ["missing", "empty", "oversize", "digest", "changed"])
def test_bad_history_manifest(archive, pin, fault):
    manifest = archive / ARCHIVE / "archive.v1.json"
    if fault == "missing":
        manifest.unlink()
    elif fault == "empty":
        manifest.write_bytes(b"")
    elif fault == "oversize":
        manifest.write_bytes(b"a" * 4096)
        pin["manifest_sha256"] = hashlib.sha256(manifest.read_bytes()).hexdigest()
    elif fault == "digest":
        pin["manifest_sha256"] = "af" * 32
    _, _, generations, _ = directory_envelope_members(archive, track_payloads=True)
    if fault == "changed":
        manifest.write_bytes(b"changed")
    ((_, target, _),) = history_targets(4, SCOPE, [(91, "previous", pin)])
    with pytest.raises(ValueError):
        history_fields(archive, target, generations, {})


@pytest.mark.parametrize(
    "fault", ["missing", "epoch", "duplicate", "node", "cut", "transfer", "profile"]
)
def test_bad_history_target(pin, fault):
    if fault == "missing":
        del pin["ready"]
    elif fault == "epoch":
        pin["ready"]["predecessor_epoch"] = 0
    elif fault == "node":
        pin["node"] = 5
    elif fault == "cut":
        pin["ready"]["cut"]["hash"] = [0] * 32
    elif fault == "transfer":
        pin["compacted"] = True
    histories = [(91, "" if fault == "profile" else "previous", pin)]
    if fault == "duplicate":
        histories.append((92, "another", pin))
    with pytest.raises(ValueError):
        list(history_targets(4, SCOPE, histories))


@pytest.mark.parametrize("fault", [None, "extra", "changed", "wrong_node", "wrong_cut"])
def test_collect_single_archive(archive, pin, fault, monkeypatch):
    from recovery import quepaxa_history as history

    if fault == "extra":
        extra = archive / ARCHIVE / "unexpected"
        extra.mkdir()
        (extra / "directory.key").touch()
    elif fault == "changed":
        original = history.pin_inventory_file

        def mutate(path, generation, cache):
            result = original(path, generation, cache)
            if path.name == "archive.v1.json":
                (path.parent / "wal/new-record").write_bytes(b"change")
            return result

        monkeypatch.setattr(history, "pin_inventory_file", mutate)
    elif fault == "wrong_node":
        pin["node"] = 5
    elif fault == "wrong_cut":
        pin["ready"]["cut"]["index"] = 0

    def collect():
        return history.collect_archive(archive, 4, SCOPE, 91, pin, ref="sealed")

    if fault:
        with pytest.raises(ValueError):
            collect()
        return
    manifest = collect()
    inventory(json.dumps(manifest))
    (entry,) = manifest["copies"]
    assert entry["ref"] == "sealed"
    assert entry["sha256"] == hashlib.sha256(b"envelope").hexdigest()
    assert entry["quepaxa_history"] == pin
    assert entry["path"] == str(archive / ARCHIVE / "wal/directory.key")


@pytest.mark.parametrize("reservation", ["ordinary", "fk", "restore", "split"])
def test_catalog_activation_binds_physical_assignments(
    pin, reservation, tmp_path, capsys
):
    from copy import deepcopy
    from recovery.quepaxa import (
        CATALOG_GROUP,
        Shard,
        require_activation,
        successor_digest,
    )

    def member(n):
        return dict(
            node_id=n,
            store_id=n + 10,
            root_incarnation=2**100 + n,
            root_public_key=[n] * 32,
        )

    plan = dict(
        metadata_incarnation="a" * 32,
        metadata_group=CATALOG_GROUP,
        table_id=9,
        group=42,
        application=91,
        predecessor_epoch=7,
        predecessor=[member(n) for n in (4, 5, 6)],
        successor=[member(n) for n in (4, 5, 7)],
    )
    proof = dict(plan_id=[1] * 16, plan_digest=[2] * 32)
    if reservation == "fk":
        plan["fk_reservation"] = dict(proof, child_table_id=9, range_id=8)
    if reservation == "restore":
        plan["restore_origin"] = dict(
            reservation=proof,
            scope_digest=[3] * 32,
            target=dict(table_id=9, shard_id=42, range_id=8),
        )
    if reservation == "split":
        plan["split_reservation"] = dict(
            transition_id=8, attempt_epoch=3, source_group_id=41
        )
    ready = pin["ready"]
    ready["plan_digest"] = list(successor_digest(plan))
    active = deepcopy(ready)
    active["cut"]["hash"] = chr(2) * 32
    expected = dict(
        incarnation="a" * 32,
        shard=Shard(42, 91, 7),
        predecessor={n: 2**100 + n for n in (4, 5, 6)},
        successor={n: 2**100 + n for n in (4, 5, 7)},
    )
    assert require_activation(plan, ready, active, **expected) == ready
    from verify_quepaxa_activation import main

    records = {str(v): dict(plan=plan, ready=ready, active=active) for v in (1, 2, 3)}
    path = tmp_path / "observations.json"
    args = [
        str(path),
        "--incarnation",
        "a" * 32,
        "--metadata-voters",
        "1",
        "2",
        "3",
        "--shard",
        "42",
        "91",
        "7",
    ]
    for role in ("predecessor", "successor"):
        for node, root in expected[role].items():
            args.extend(["--" + role, str(node), root.to_bytes(16, "little").hex()])

    def invoke(digest=None):
        raw = json.dumps(records).encode()
        path.write_bytes(raw)
        main(args + ["--sha256", digest or hashlib.sha256(raw).hexdigest()])

    invoke()
    assert json.loads(capsys.readouterr().out) == ready
    with pytest.raises(SystemExit):
        invoke("0" * 64)
    records["3"] = deepcopy(records["3"])
    for label in ("ready", "active"):
        records["3"][label]["cut"]["index"] += 1
    with pytest.raises(SystemExit):
        invoke()
    del records["3"]
    with pytest.raises(SystemExit):
        invoke()
    assert not capsys.readouterr().out
    for change in (
        dict(unknown=True),
        dict(successor=[member(4), member(5), dict(member(7), store_id=14)]),
        dict(
            successor=[member(4), member(5), dict(member(7), root_public_key=[6] * 32)]
        ),
        dict(predecessor_epoch=6),
        dict(application=90),
        dict(successor=list(reversed(plan["successor"]))),
        dict(predecessor=plan["predecessor"][:-1]),
        dict(metadata_incarnation="b" * 32),
        dict(table_id=10),
    ):
        with pytest.raises(ValueError):
            require_activation(plan | change, ready, active, **expected)
    if reservation != "ordinary":
        altered = deepcopy(plan)
        if reservation == "restore":
            altered["restore_origin"]["target"]["range_id"] += 1
        elif reservation == "split":
            altered["split_reservation"]["attempt_epoch"] += 1
        else:
            altered["fk_reservation"]["plan_digest"] = [4] * 32
        with pytest.raises(ValueError):
            require_activation(altered, ready, active, **expected)
    for role in ("predecessor", "successor"):
        changed = expected[role] | {4: 17}
        with pytest.raises(ValueError, match="physical roster"):
            require_activation(plan, ready, active, **(expected | {role: changed}))
    for invalid in (
        None,
        dict(active, predecessor_epoch=6),
        dict(active, cut=dict(index=28, hash=[2] * 32)),
        dict(active, cut=dict(index=True, hash=[2] * 32)),
    ):
        with pytest.raises(ValueError):
            require_activation(plan, ready, invalid, **expected)


@pytest.mark.parametrize(
    "fault", ["application", "voters", "plan", "index", "hash", "epoch_gap"]
)
def test_local_inventory_reconciles_sealed_voters(pin, fault):
    from recovery.quepaxa_inventory import validate_collection
    from copy import deepcopy

    def voter(node):
        history = deepcopy(pin)
        history.update(node=node, manifest_sha256=str(node) * 64)
        return dict(
            ref=f"voter-{node}",
            format="directory_key",
            path=f"/disk-{node}/{ARCHIVE}/wal/directory.key",
            owner=f"quepaxa-history-archive/{SCOPE}/91/42/7/{node}",
            sha256=str(node) * 64,
            recovery_profile="previous",
            quepaxa_history=history,
        )

    first, second = voter(4), voter(5)
    copies = dict(version=1, copies=[first, second])
    history = second["quepaxa_history"]
    history.update(compacted=True, transfer_scope="ad" * 16, snapshot_index=20)
    validate_collection(copies)
    if fault == "epoch_gap":
        second["owner"] = second["owner"].replace("/42/7/", "/42/11/")
        second["path"] = second["path"].replace("/42-7/", "/42-11/")
        history["ready"].update(predecessor_epoch=11, plan_digest=[5] * 32)
        history["ready"]["cut"].update(index=31, hash=[8] * 32)
        copies["copies"].reverse()
        validate_collection(copies)
        history["ready"]["cut"]["index"] -= 1
        with pytest.raises(
            ValueError, match="inconsistent QuePaxa predecessor sequence"
        ):
            validate_collection(copies)
        return
    if fault == "application":
        second["owner"] = second["owner"].replace("/91/", "/92/")
    elif fault == "voters":
        history["voters"] = 5
    elif fault == "plan":
        history["ready"]["plan_digest"] = [5] * 32
    elif fault == "index":
        history["ready"]["cut"]["index"] += 1
    else:
        history["ready"]["cut"]["hash"] = [7] * 32
    with pytest.raises(ValueError, match="conflicting QuePaxa predecessor cuts"):
        validate_collection(copies)


def _handoff(epoch, index, prior, next_nodes, *, reservation=None, change=None):
    from copy import deepcopy
    from recovery.quepaxa import CATALOG_GROUP, Shard, successor_digest

    def member(node):
        return dict(
            node_id=node,
            store_id=node + 20,
            root_incarnation=2**100 + node,
            root_public_key=[node] * 32,
        )

    plan = dict(
        metadata_incarnation="a" * 32,
        metadata_group=CATALOG_GROUP,
        group=42,
        application=91,
        table_id=9,
        predecessor_epoch=epoch,
        predecessor=[member(n) for n in prior],
        successor=[member(n) for n in next_nodes],
    )
    proof = dict(plan_id=[1] * 16, plan_digest=[2] * 32)
    if reservation == "fk":
        plan["fk_reservation"] = dict(proof, child_table_id=9, range_id=8)
    if reservation == "restore":
        plan["restore_origin"] = dict(
            reservation=proof,
            scope_digest=[3] * 32,
            target=dict(table_id=9, shard_id=42, range_id=8),
        )
    if reservation == "split":
        plan["split_reservation"] = dict(
            transition_id=8, attempt_epoch=3, source_group_id=41
        )
    if change:
        change(plan)
    ready = dict(
        group=plan["group"],
        predecessor_epoch=epoch,
        plan_digest=list(successor_digest(plan)),
        cut=dict(index=index, hash=[index] * 32),
    )
    item = dict(plan=plan, ready=ready, active=deepcopy(ready))
    return dict(
        records={str(v): deepcopy(item) for v in (1, 2, 3)},
        shard=Shard(plan["group"], plan["application"], epoch),
        **{
            role: {m["node_id"]: m["root_incarnation"] for m in plan[role]}
            for role in ("predecessor", "successor")
        },
    )


@pytest.mark.parametrize("reservation", [None, "fk", "restore", "split"])
def test_activation_chain_preserves_physical_assignment(reservation):
    from recovery.quepaxa import reconcile_activation_chain

    steps = [
        _handoff(7, 27, [4, 5, 6], [4, 5, 7], reservation=reservation),
        _handoff(8, 28, [4, 5, 7], [5, 7, 8], reservation=reservation),
        _handoff(9, 49, [5, 7, 8], [5, 7, 6], reservation=reservation),
    ]
    for item in steps[1]["records"].values():
        # The byte representation can change without changing the plan.
        plan = item["plan"]
        plan["predecessor"][0]["root_public_key"] = chr(4) * 32
        if reservation == "restore":
            plan["restore_origin"]["reservation"]["plan_id"] = chr(1) * 16
        if reservation == "fk":
            plan["fk_reservation"]["plan_id"] = chr(1) * 16
        item["active"]["cut"]["hash"] = chr(28) * 32
    assert reconcile_activation_chain(steps, [1, 2, 3], incarnation="a" * 32) == [
        step["records"]["1"]["ready"] for step in steps
    ]


@pytest.mark.parametrize(
    "change",
    [
        dict(epoch=7),
        dict(epoch=9),
        dict(index=27),
        dict(index=26),
        dict(change=lambda p: p.update(application=92)),
        dict(
            change=lambda p: (
                p.update(group=43),
                p["restore_origin"]["target"].update(shard_id=43),
            )
        ),
        dict(
            change=lambda p: (
                p.update(table_id=10),
                p["restore_origin"]["target"].update(table_id=10),
            )
        ),
        dict(change=lambda p: p["predecessor"].reverse()),
        dict(change=lambda p: p["predecessor"][0].update(node_id=11)),
        dict(change=lambda p: p["predecessor"][0].update(store_id=60)),
        dict(change=lambda p: p["predecessor"][0].update(root_incarnation=12)),
        dict(change=lambda p: p["predecessor"][0].update(root_public_key=[12] * 32)),
        dict(reservation=None),
        dict(change=lambda p: p["restore_origin"].update(scope_digest=[12] * 32)),
        dict(
            change=lambda p: p["restore_origin"]["reservation"].update(
                plan_digest=[12] * 32
            )
        ),
    ],
)
def test_individually_valid_activations_cannot_splice_unrelated_epochs(change):
    from recovery.quepaxa import reconcile_activation_chain

    first = _handoff(7, 27, [4, 5, 6], [4, 5, 7], reservation="restore")
    options = dict(epoch=8, index=28, reservation="restore") | change
    second = _handoff(prior=[4, 5, 7], next_nodes=[5, 7, 8], **options)
    assert reconcile_activation_chain([second], [1, 2, 3], incarnation="a" * 32)
    with pytest.raises(
        ValueError, match="epochs|seal|serving assignment|physical identity"
    ):
        reconcile_activation_chain([first, second], [1, 2, 3], incarnation="a" * 32)


def test_activation_chain_requires_complete_votes_at_every_step():
    from recovery.quepaxa import reconcile_activation_chain

    first = _handoff(1, 4, [4, 5, 6], [4, 5, 7], reservation="fk")
    second = _handoff(2, 5, [4, 5, 7], [5, 7, 8], reservation="fk")

    def check(steps):
        return reconcile_activation_chain(steps, [1, 2, 3], incarnation="a" * 32)

    for invalid in (
        [],
        [None],
        [first, dict(second, shard=None)],
        [first, dict(second, extra=0)],
    ):
        with pytest.raises(ValueError):
            check(invalid)
    with pytest.raises(ValueError, match="serving assignment"):
        check(
            [
                first,
                _handoff(
                    2,
                    5,
                    [4, 5, 7],
                    [5, 7, 8],
                    reservation="fk",
                    change=lambda p: p["fk_reservation"].update(range_id=9),
                ),
            ]
        )
    del second["records"]["3"]
    with pytest.raises(ValueError, match="metadata voters"):
        check([first, second])


@pytest.mark.parametrize(
    "fault",
    [None, "short", "swapped", "wrong_root", "missing_node", "partial", "wrong_hash"],
)
def test_chain_cli_requires_approved_intermediate_rosters(tmp_path, capsys, fault):
    from verify_quepaxa_activation import main

    def voter(n):
        return [str(n), (2**100 + n).to_bytes(16, "little").hex()]

    steps = [
        _handoff(7, 27, [4, 5, 6], [4, 5, 7]),
        _handoff(8, 28, [4, 5, 7], [5, 7, 8]),
        _handoff(9, 49, [5, 7, 8], [5, 7, 6]),
    ]
    capture = [step["records"] for step in steps]
    if fault == "short":
        capture.pop()
    if fault == "swapped":
        capture.reverse()
    path = tmp_path / "chain.json"
    raw = json.dumps(capture).encode()
    path.write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    args = [
        str(path),
        "--sha256",
        "0" * 64 if fault == "wrong_hash" else digest,
        "--incarnation",
        "a" * 32,
        "--metadata-voters",
        "1",
        "2",
        "3",
        "--shard",
        "42",
        "91",
        "7",
    ]
    for n in (4, 5, 6):
        args.extend(["--predecessor", *voter(n)])
    for n in (5, 7, 6):
        args.extend(["--successor", *voter(n)])
    middle = [*voter(4), *voter(5), *voter(7)]
    if fault == "wrong_root":
        middle[-1] = voter(8)[1]
    if fault == "missing_node":
        del middle[-2:]
    if fault == "partial":
        middle.pop()
    args.extend(["--via", *middle, "--via", *voter(5), *voter(7), *voter(8)])
    if fault:
        with pytest.raises(SystemExit):
            main(args)
        assert not capsys.readouterr().out
    else:
        main(args)
        expected = [item["1"]["ready"] for item in capture]
        assert json.loads(capsys.readouterr().out) == expected
        pins = [bytes(cut["plan_digest"]).hex() for cut in expected]
        for ordered in (pins[:-1], pins[::-1], [*pins, pins[0]], pins):
            command = args + [
                arg for pin in ordered for arg in ("--expected-plan-digest", pin)
            ]
            if ordered == pins:
                main(command)
                assert json.loads(capsys.readouterr().out) == expected
            else:
                with pytest.raises(SystemExit):
                    main(command)
                assert not capsys.readouterr().out


@pytest.mark.parametrize("role", ["predecessor", "successor"])
def test_activation_rejects_boolean_physical_root(role):
    from recovery.quepaxa import reconcile_activation_chain

    def physical_one(plan):
        for roster in ("predecessor", "successor"):
            plan[roster][0]["root_incarnation"] = 1

    step = _handoff(1, 3, [4, 5, 6], [4, 5, 7], change=physical_one)
    step[role][4] = True
    with pytest.raises(ValueError, match="physical roster"):
        reconcile_activation_chain([step], [1, 2, 3], incarnation="a" * 32)


@pytest.mark.parametrize(
    "rebound",
    [
        {"root_public_key": [19] * 32},
        {"root_incarnation": 2**100 + 19},
        {"store_id": 39},
        {"node_id": 19},
    ],
)
def test_removed_root_cannot_change_identity_on_reentry(rebound):
    from recovery.quepaxa import reconcile_activation_chain

    first = _handoff(7, 27, [4, 5, 6], [4, 5, 7])
    second = _handoff(8, 28, [4, 5, 7], [5, 7, 8])
    third = _handoff(
        9,
        49,
        [5, 7, 8],
        [5, 7, 6],
        change=lambda plan: plan["successor"][-1].update(rebound),
    )
    assert reconcile_activation_chain([second, third], [1, 2, 3], incarnation="a" * 32)
    with pytest.raises(ValueError, match="physical identity"):
        reconcile_activation_chain(
            [first, second, third], [1, 2, 3], incarnation="a" * 32
        )


def _pending_handoff(reservation=None):
    step = _handoff(7, 27, [4, 5, 6], [4, 5, 7], reservation=reservation)
    ready = step["records"]["1"]["ready"]
    for item in step["records"].values():
        item.update(ready=None, active=None)
    return dict(step, voters=[1, 2, 3], incarnation="a" * 32), ready


@pytest.mark.parametrize("reservation", [None, "fk", "restore", "split"])
def test_pending_handoff_matches_approved_plan(reservation):
    from recovery.quepaxa import reconcile_activation, reconcile_pending

    step, ready = _pending_handoff(reservation)
    step["records"]["2"]["plan"]["predecessor"][0]["root_public_key"] = chr(4) * 32
    assert reconcile_pending(**step) == bytes(ready["plan_digest"])
    with pytest.raises(ValueError):
        reconcile_activation(**step)


@pytest.mark.parametrize("field", ["ready", "active"])
@pytest.mark.parametrize("state", ["published", "empty", "missing"])
def test_pending_requires_explicit_null_for_each_receipt(field, state):
    from recovery.quepaxa import reconcile_pending

    step, ready = _pending_handoff()
    record = step["records"]["3"]
    if state == "missing":
        del record[field]
    else:
        record[field] = ready if state == "published" else {}
    with pytest.raises(ValueError):
        reconcile_pending(**step)


def test_pending_requires_every_metadata_voter_to_agree_on_the_complete_plan():
    from recovery.quepaxa import reconcile_pending

    step, _ = _pending_handoff()
    records = step["records"]
    voter = records.pop("2")
    with pytest.raises(ValueError, match="metadata voters"):
        reconcile_pending(**step)
    records["2"] = voter
    # Both orders match the approved physical roots, but slot assignments differ.
    voter["plan"]["successor"].reverse()
    with pytest.raises(ValueError, match="disagree"):
        reconcile_pending(**step)


@pytest.mark.parametrize("change", ["incarnation", "epoch", "predecessor", "successor"])
def test_pending_rejects_unanimous_unapproved_plan(change):
    from recovery.quepaxa import Shard, reconcile_pending

    step, _ = _pending_handoff()
    if change == "incarnation":
        step["incarnation"] = "b" * 32
    elif change == "epoch":
        step["shard"] = Shard(42, 91, 8)
    else:
        step[change][4] += 10
    with pytest.raises(ValueError):
        reconcile_pending(**step)


def test_pending_rejects_epoch_without_representable_successor():
    from recovery.quepaxa import Shard, reconcile_pending

    step, _ = _pending_handoff()
    step["shard"] = Shard(42, 91, 2**64 - 1)
    for record in step["records"].values():
        record["plan"]["predecessor_epoch"] = step["shard"].epoch
    with pytest.raises(ValueError):
        reconcile_pending(**step)


def test_cli_keeps_pending_reservation_distinct_from_ready_cut(tmp_path, capsys):
    from verify_quepaxa_activation import main

    step, ready = _pending_handoff()
    path = tmp_path / "observations"
    args = [
        str(path),
        "--incarnation",
        step["incarnation"],
        "--metadata-voters",
        "1",
        "2",
        "3",
        "--shard",
        "42",
        "91",
        "7",
    ]
    for role in ("predecessor", "successor"):
        for node, root in step[role].items():
            args.extend(["--" + role, str(node), root.to_bytes(16, "little").hex()])

    def invoke(*options):
        raw = json.dumps(step["records"]).encode()
        path.write_bytes(raw)
        main([*args, "--sha256", hashlib.sha256(raw).hexdigest(), *options])

    def rejected(*options):
        with pytest.raises(SystemExit):
            invoke(*options)
        assert not capsys.readouterr().out

    invoke("--pending")
    digest = bytes(ready["plan_digest"]).hex()
    assert json.loads(capsys.readouterr().out) == {
        "status": "pending",
        "plan_digest": digest,
    }
    rejected()
    rejected("--pending", "--expected-plan-digest", "0" * 64)
    rejected("--pending", "--via", "4", "a" * 32)
    for record in step["records"].values():
        record.update(ready=ready, active=ready)
    rejected("--pending")
    rejected("--expected-plan-digest", "0" * 64)
    invoke("--expected-plan-digest", digest)
    assert json.loads(capsys.readouterr().out) == ready


@pytest.mark.parametrize("compacted", [False, True])
@pytest.mark.parametrize(
    "fault", [None, "missing", "partial", "extra", "empty", "directory"]
)
def test_history_inventory_requires_only_the_pinned_transfer(
    archive, pin, compacted, fault
):
    from recovery.quepaxa_history import collect_archive

    pin.update(compacted=compacted, transfer_scope="ad" * 16, snapshot_index=21)
    package = archive / ARCHIVE / "quepaxa-handoff-archive.v1"
    if fault == "directory":
        package.mkdir()
    elif fault != "missing":
        package.write_bytes(b"" if fault == "empty" else b"encrypted snapshot")
    if fault == "partial":
        package.with_suffix(".v1.partial").write_bytes(b"uncommitted envelope")
    if fault == "extra":
        package.with_name("quepaxa-compaction-snapshot.v1").write_bytes(b"other")

    def collect():
        return collect_archive(archive, 4, SCOPE, 91, pin, ref="sealed")

    if fault is None:
        assert collect()["copies"][0]["quepaxa_history"] == pin
    else:
        with pytest.raises(ValueError, match="QuePaxa snapshot"):
            collect()


@pytest.mark.parametrize("field", ["table_id", "shard_id", "range_id"])
def test_restore_origin_must_identify_the_destination(field):
    with pytest.raises(ValueError):
        _handoff(
            7,
            27,
            [4, 5, 6],
            [4, 5, 7],
            reservation="restore",
            change=lambda p: p["restore_origin"]["target"].update({field: 0}),
        )
