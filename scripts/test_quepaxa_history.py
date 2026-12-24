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


@pytest.mark.parametrize("reservation", ["ordinary", "fk", "restore"])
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
        plan.update(restore_reservation=proof, restore_scope_digest=[3] * 32)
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
        proof_key = reservation + "_reservation"
        altered = dict(plan[proof_key], plan_digest=[4] * 32)
        with pytest.raises(ValueError):
            require_activation(plan | {proof_key: altered}, ready, active, **expected)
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
