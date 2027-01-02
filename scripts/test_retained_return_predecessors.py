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

"""Inventory stopped predecessors without granting authority to activate a return."""

import hashlib
import json
import shutil
from pathlib import Path

import pytest

import collect_quepaxa_data_inventory as collector
from recovery import retained_return
from recovery.native_return import plan_digest
from recovery.quepaxa import Shard, data_directories
from recovery.replica_envelopes import EnvelopeRegister
from recovery.retained_inventory import inventory
from test_collect_quepaxa_data_inventory import SCOPE, replica
from test_retained_quepaxa_return import approved_plan


def _pin(path, document):
    raw = json.dumps(document).encode()
    path.write_bytes(raw)
    return path, hashlib.sha256(raw).hexdigest()


def stopped(tmp_path, copies):
    """Three epoch-two donors plus separately pinned copies of the departed disk."""
    current = Shard(12, 91, 2)
    original = Shard(12, 91)
    scope = SCOPE.encode().hex()
    plan = dict(
        approved_plan(current), source_voters=[2, 3, 4], target_voters=[5, 6, 7]
    )
    digest = plan_digest(plan)
    approval = tmp_path / "approved.json"
    _pin(approval, [dict(plan=plan, authorized=digest)])
    rows, disks, placements, histories = {}, [], [], []
    entries = [(voter, "source") for voter in plan["source_voters"]]
    for position, (node, kind) in enumerate([*entries, *copies]):
        shard = current if kind == "source" else original
        disk = replica(tmp_path / str(position), node, f"{node:02x}" * 16)
        root, identity = disk[1:3]
        for name in ("group-13", "data-apply-groups/group-13"):
            shutil.rmtree(root / name)
        if shard == original:
            (root / Shard.wal_path(12, node, 2)).parent.rename(
                (root / Shard.wal_path(12, node, 1)).parent
            )
        placements.append((root, shard))
        disks.append(disk)
        for target in data_directories(node, scope, identity, [shard]):
            directory = root / target.path
            owner = target.owner
            if kind == "archive" and target.role == "wal":
                archive = root / "quepaxa-history-archives" / scope / "12-1"
                archive.mkdir(parents=True)
                directory = directory.rename(archive / "wal")
                owner = original.history_owner(node, scope)
                raw = b"sealed predecessor"
                (archive / "archive.v1.json").write_bytes(raw)
                pin = dict(
                    node=node,
                    voters=3,
                    compacted=False,
                    manifest_sha256=hashlib.sha256(raw).hexdigest(),
                    ready=dict(
                        group=12,
                        predecessor_epoch=1,
                        plan_digest=[1] * 32,
                        cut=dict(index=10, hash=[2] * 32),
                    ),
                )
                histories.append((root, 91, "history", pin))
            path = directory / "directory.key"
            path.write_bytes(owner.encode())
            rows[str(path)] = dict(
                use="retained",
                owner=owner,
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            )
    return dict(
        incarnation=SCOPE,
        members=[],
        shards=[],
        voters=[],
        retained=disks,
        disk_shards=placements,
        histories=histories,
        retired_members=sorted({int(node) for node, *_ in disks}),
        replica_envelopes_pin=_pin(
            tmp_path / "register.json", dict(version=1, envelopes=rows)
        ),
        retained_only=True,
        approved_returns=[(approval, current.group, digest)],
    )


@pytest.mark.parametrize("kinds", [("wal",), ("archive",), ("wal", "archive")])
def test_full_history_predecessors_remain_separate_dependencies(tmp_path, kinds):
    args = stopped(tmp_path, [(1, kind) for kind in kinds])
    manifest = collector.collect(**args)
    plans = {}
    items = inventory(
        json.dumps(manifest), key_descriptors=True, retained_returns=plans
    )
    directories = [item for item in items if item["format"] == "directory_key"]
    assert len(directories) == 6 * (3 + len(kinds))
    (plan,) = plans.values()
    assert plan["source_voters"] == [2, 3, 4]
    assert plan["source_epoch"] == 2
    old = [item for item in directories if "/node-1/" in item["ref"]]
    assert len(old) == 6 * len(kinds)
    shard = Shard(12, 91)
    owners = {item["owner"] for item in old}
    scope = SCOPE.encode().hex()
    assert (shard.wal_owner(1, scope) in owners) == ("wal" in kinds)
    assert (shard.history_owner(1, scope) in owners) == ("archive" in kinds)
    retained = dict(retained_directories={"donors": [r["ref"] for r in directories]})
    register = EnvelopeRegister.load(args["replica_envelopes_pin"])
    register.audit(items, dict(id="donors", inventory=Path("cold.json")), retained)
    with pytest.raises(ValueError, match="donor roster"):
        retained_return.require_donors(
            plans, [item for item in items if "/node-2/" not in item["ref"]]
        )


@pytest.mark.parametrize("kind", ["wal", "archive"])
def test_registered_predecessor_cannot_be_omitted_or_substituted(tmp_path, kind):
    args = stopped(tmp_path, [(1, kind)])
    short = dict(
        args,
        retained=args["retained"][:-1],
        disk_shards=args["disk_shards"][:-1],
        histories=[],
        retired_members=[2, 3, 4],
    )
    with pytest.raises(ValueError, match="registered replica envelopes missing"):
        collector.collect(**short)
    disk = args["retained"][-1][1]
    if kind == "archive":
        archive = disk / "quepaxa-history-archives" / SCOPE.encode().hex() / "12-1"
        (archive / "archive.v1.json").write_bytes(b"another seal")
        with pytest.raises(ValueError, match="differs from the approved pin"):
            collector.collect(**args)
    else:
        (disk / "group-12/node-1/wal/directory.key").write_bytes(b"substituted")
        with pytest.raises(ValueError, match="independent registration"):
            collector.collect(**args)


@pytest.mark.parametrize(
    "copies", [[(5, "wal")], [(1, "archive"), (8, "wal")], [(1, "source")]]
)
def test_predecessor_cannot_be_a_target_second_departure_or_extra_donor(
    tmp_path, copies
):
    with pytest.raises(ValueError, match="invalid retired QuePaxa predecessor"):
        collector.collect(**stopped(tmp_path, copies))


@pytest.mark.parametrize("shard", [Shard(13, 91), Shard(12, 92), Shard(12, 91, 3)])
def test_departure_requires_same_group_application_and_original_epoch(tmp_path, shard):
    args = stopped(tmp_path, [(1, "wal")])
    disk, _ = args["disk_shards"][-1]
    args["disk_shards"][-1] = disk, shard
    with pytest.raises(ValueError, match="invalid retired QuePaxa predecessor"):
        collector.collect(**args)


@pytest.mark.parametrize("epoch", [1, 3])
def test_extra_disk_cannot_expand_an_unrelated_return_epoch(tmp_path, epoch):
    plan = approved_plan(Shard(12, 91, epoch))
    digest = plan_digest(plan)
    approvals = tmp_path / "approved.json"
    _pin(approvals, [dict(plan=plan, authorized=digest)])
    with pytest.raises(ValueError, match="invalid retired QuePaxa predecessor"):
        retained_return.approvals(
            [(approvals, 12, digest)],
            SCOPE,
            [1, 2, 4],
            disk_shards=[(1, Shard(12, 91))],
        )
