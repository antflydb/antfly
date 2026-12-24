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
import shutil
import sys
import zlib

import pytest

import collect_quepaxa_data_inventory as collector
from recovery.quepaxa import Shard
from recovery.retained_inventory import inventory


SCOPE = "ab" * 16
ROOT = "01" * 16
SHARDS = [Shard(12, 91, 2), Shard(13, 92)]


def replica(tmp_path, node, root_id=ROOT):
    disk = tmp_path.resolve() / f"disk-{node}"
    paths = ["data-apply-store", "api-transaction-sessions"]
    for group, suffix in ((12, "-quepaxa-epoch-2"), (13, "")):
        paths.extend(
            [
                f"group-{group}/node-{node}{suffix}/wal",
                f"data-apply-groups/group-{group}",
                f"group-{group}/table-db",
                f"group-{group}/table-db/change_journal",
            ]
        )
    for path in paths:
        store = disk / path
        store.mkdir(parents=True)
        (store / "directory.key").write_bytes(path.encode())
        (store / "wal").mkdir()
        (store / "wal.protection").write_bytes(bytes(64))
        (store / "wal/index").write_bytes(bytes(16) + bytes([1]) + bytes(51))
        if store.name == "change_journal":
            (store / "manifest.bin").write_bytes(b"AFDMCK03" + bytes(80))
    raw = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(root_id)
    (disk / "root_identity.checkpoint").write_bytes(
        raw + zlib.crc32(raw).to_bytes(4, "little")
    )
    return str(node), disk, root_id, "journal", "apply", "table"


def test_retained_data_root_cannot_move_to_a_different_voter(tmp_path):
    live = replica(tmp_path, 4)
    old = replica(tmp_path, 7)
    with pytest.raises(ValueError, match="same data root"):
        collector.collect(SCOPE, [4], SHARDS, [live], [old], retired_members=[7])


def test_data_inventory_cli_retained_and_active(tmp_path, monkeypatch, capsys):
    voter = replica(tmp_path, 4)
    old = shutil.copytree(voter[1], tmp_path.resolve() / "old")
    args = [
        "collect",
        "--incarnation",
        SCOPE,
        "--members",
        "4",
        "--shard",
        "12",
        "91",
        "2",
        "--shard",
        "13",
        "92",
        "1",
        "--voter",
        *map(str, voter),
        "--retained",
        "4",
        str(old),
        ROOT,
        "previous",
        "apply",
        "table",
    ]
    monkeypatch.setattr(sys, "argv", args)
    collector.main()
    raw = capsys.readouterr().out
    inventory(raw)
    rows = json.loads(raw)["copies"]
    assert len(rows) == len({row["ref"] for row in rows}) == 64
    rows = [r for r in rows if r["format"] == "directory_key"]
    assert len(rows) == 20
    assert len({row["owner"] for row in rows}) == 10
    for offset, wal in [(0, "journal"), (10, "previous")]:
        assert [row["recovery_profile"] for row in rows[offset : offset + 10]] == [
            "apply",
            "table",
            wal,
            "apply",
            "table",
            "table",
            wal,
            "apply",
            "table",
            "table",
        ]
        assert (
            rows[offset + 2]["owner"] == f"quepaxa-wal/{SCOPE.encode().hex()}/91/12/2/4"
        )
        assert (
            rows[offset + 5]["sha256"]
            == hashlib.sha256(b"group-12/table-db/change_journal").hexdigest()
        )


@pytest.mark.parametrize(
    "fault", ["missing", "epoch", "unlisted", "shared", "invalid", "roster", "extra"]
)
def test_data_inventory_fails_closed(tmp_path, fault):
    voter = replica(tmp_path, 4)
    disk = voter[1]
    members = [4]
    voters = [voter]
    shards = SHARDS
    if fault == "missing":
        (disk / "group-12/table-db/change_journal/directory.key").unlink()
    elif fault == "epoch":
        shards = [Shard(12, 91), SHARDS[1]]
    elif fault == "unlisted":
        shards = SHARDS[:1]
    elif fault == "shared":
        voters.append(replica(tmp_path, 5))
        members.append(5)
    elif fault == "invalid":
        voters = [("4", disk, "0" * 32, *voter[3:])]
    elif fault == "roster":
        members = [4.0]
    elif fault == "extra":
        (disk / "group-12/table-db.restore-stage-a-b").mkdir()
        (disk / "group-12/table-db.restore-stage-a-b/directory.key").touch()
    with pytest.raises(ValueError):
        collector.collect(SCOPE, members, shards, voters)


@pytest.mark.parametrize("fault", ["missing", "checksum", "identity", "version"])
def test_reject_unverified_retained_root(tmp_path, fault):
    voter = replica(tmp_path, 4)
    old = shutil.copytree(voter[1], tmp_path.resolve() / "old")
    path = old / "root_identity.checkpoint"
    root_id = ROOT
    if fault == "missing":
        path.unlink()
    elif fault == "checksum":
        path.write_bytes(path.read_bytes()[:28] + bytes(4))
    elif fault == "identity":
        root_id = "02" * 16
    else:
        raw = bytearray(path.read_bytes()[:28])
        raw[8] = 2
        path.write_bytes(raw + zlib.crc32(raw).to_bytes(4, "little"))
    with pytest.raises(ValueError, match="checkpoint"):
        collector.collect(
            SCOPE, [4], SHARDS, [voter], [("4", old, root_id, *voter[3:])]
        )


def test_old_roster_epoch_and_live_placement(tmp_path, monkeypatch, capsys):
    live = replica(tmp_path, 4)
    old_root = "07" * 16
    old = replica(tmp_path, 7, old_root)
    (old[1] / "group-12/node-7-quepaxa-epoch-2").rename(old[1] / "group-12/node-7")
    shutil.rmtree(old[1] / "group-13")
    shutil.rmtree(old[1] / "data-apply-groups/group-13")
    args = [
        "collect",
        "--incarnation",
        SCOPE,
        "--members",
        "4",
        "--retired-members",
        "7",
        "--voter",
        *map(str, live),
        "--retained",
        "7",
        str(old[1]),
        old_root,
        "prior",
        "apply",
        "table",
        "--disk-shard",
        str(live[1]),
        "12",
        "91",
        "2",
        "--disk-shard",
        str(live[1]),
        "13",
        "92",
        "1",
        "--disk-shard",
        str(old[1]),
        "12",
        "91",
        "1",
    ]
    monkeypatch.setattr(sys, "argv", args)
    collector.main()
    rows = json.loads(capsys.readouterr().out)["copies"]
    assert len(rows) == 51
    assert {
        r["owner"].split("/", 2)[2]
        for r in rows
        if r["owner"].startswith("quepaxa-wal/")
    } == {"91/12/2/4", "92/13/1/4", "91/12/1/7"}


@pytest.mark.parametrize(
    "fault",
    [
        "unknown",
        "missing",
        "epoch",
        "application",
        "overlap",
        "absent",
        "duplicate",
        "mixed",
    ],
)
def test_require_complete_placements(tmp_path, fault):
    live = replica(tmp_path, 4)
    other = replica(tmp_path, 5, "05" * 16)
    placements = [(disk, shard) for disk in (live[1], other[1]) for shard in SHARDS]
    retired = []
    if fault == "unknown":
        placements.append((tmp_path / "missing", SHARDS[0]))
    elif fault == "missing":
        placements = placements[:2]
    elif fault in ("epoch", "application"):
        placements[-1] = (
            other[1],
            Shard(13, 92, 2) if fault == "epoch" else Shard(13, 95),
        )
    elif fault == "overlap":
        retired = [4]
    elif fault == "absent":
        retired = [7]
    elif fault == "duplicate":
        placements.append(placements[0])
    with pytest.raises(ValueError):
        collector.collect(
            SCOPE,
            [4, 5],
            SHARDS if fault == "mixed" else [],
            [live, other],
            disk_shards=placements,
            retired_members=retired,
        )


def test_history_candidate_requires_independent_pin(tmp_path, monkeypatch, capsys):
    live = replica(tmp_path, 4)
    archive = live[1] / "quepaxa-history-archives" / SCOPE.encode().hex() / "12-1"
    (archive / "wal").mkdir(parents=True)
    (archive / "wal/directory.key").write_bytes(b"prior")
    raw = b"independently pinned archive bytes"
    (archive / "archive.v1.json").write_bytes(raw)
    pin = dict(
        manifest_sha256=hashlib.sha256(raw).hexdigest(),
        node=4,
        voters=3,
        compacted=False,
        ready=dict(
            group=12,
            predecessor_epoch=1,
            plan_digest=[1] * 32,
            cut=dict(index=10, hash=[2] * 32),
        ),
    )
    path = tmp_path / "pin.json"
    path.write_text(json.dumps(pin))
    args = [
        "collect",
        "--incarnation",
        SCOPE,
        "--members",
        "4",
        "--voter",
        *map(str, live),
        "--shard",
        "12",
        "91",
        "2",
        "--shard",
        "13",
        "92",
        "1",
    ]
    monkeypatch.setattr(sys, "argv", args)
    with pytest.raises(SystemExit):
        collector.main()
    args.extend(["--history", str(live[1]), "91", "previous", str(path)])
    collector.main()
    rows = json.loads(capsys.readouterr().out)["copies"]
    assert len(rows) == 33
    rows = [r for r in rows if r["format"] == "directory_key"]
    assert len(rows) == 11 and rows[-1]["quepaxa_history"] == pin
    assert rows[-1]["recovery_profile"] == "previous"
    assert rows[-1]["owner"] == Shard(12, 91).history_owner(4, SCOPE.encode().hex())
    path.write_text('{"node":4,' + json.dumps(pin)[1:])
    with pytest.raises(SystemExit):
        collector.main()


def test_missing_history_wal_does_not_erase_dependency(tmp_path):
    voter = replica(tmp_path, 4)
    archive = voter[1] / "quepaxa-history-archives" / SCOPE.encode().hex() / "12-1"
    archive.mkdir(parents=True)
    (archive / "archive.v1.json").write_bytes(b"retained")
    with pytest.raises(ValueError, match="history manifest"):
        collector.collect(SCOPE, [4], SHARDS, [voter])


def test_retired_only_group_binds_application_across_historical_copies(tmp_path):
    live = replica(tmp_path, 4)
    shutil.rmtree(live[1] / "group-12")
    shutil.rmtree(live[1] / "data-apply-groups/group-12")
    old = replica(tmp_path, 7, "07" * 16)
    image = replica(tmp_path / "image", 7, "07" * 16)
    placements = [
        (live[1], SHARDS[1]),
        (old[1], SHARDS[0]),
        (old[1], SHARDS[1]),
        (image[1], SHARDS[1]),
    ]

    def collect(app):
        return collector.collect(
            SCOPE,
            [4],
            [],
            [live],
            [old, image],
            retired_members=[7],
            disk_shards=[*placements, (image[1], Shard(12, app, 2))],
        )

    owner = SHARDS[0].wal_owner(7, SCOPE.encode().hex())
    rows = collect(91)["copies"]
    assert (
        sum(row["format"] == "directory_key" and row["owner"] == owner for row in rows)
        == 2
    )
    with pytest.raises(ValueError, match="retained QuePaxa placement"):
        collect(99)


@pytest.mark.parametrize("application,epoch", [(91, 3), (99, 1)])
def test_retained_placement_must_match_active_lineage(tmp_path, application, epoch):
    live = replica(tmp_path, 4)
    old = replica(tmp_path, 7, "07" * 16)
    retained = Shard(12, application, epoch)
    (old[1] / "group-12/node-7-quepaxa-epoch-2").rename(
        (old[1] / Shard.wal_path(12, 7, epoch)).parent
    )
    with pytest.raises(ValueError, match="retained QuePaxa placement"):
        collector.collect(
            SCOPE,
            [4],
            [],
            [live],
            [old],
            retired_members=[7],
            disk_shards=[
                (live[1], SHARDS[0]),
                (live[1], SHARDS[1]),
                (old[1], retained),
                (old[1], SHARDS[1]),
            ],
        )


@pytest.mark.parametrize(
    "fault", [None, "active", "wrong_application", "missing", "duplicate", "same_epoch"]
)
def test_drained_replica_requires_matching_sealed_wal(tmp_path, fault):
    live = replica(tmp_path, 4)
    successor = 2 if fault in ("same_epoch", "active") else 3
    if successor != 2:
        (live[1] / "group-12/node-4-quepaxa-epoch-2").rename(
            (live[1] / Shard.wal_path(12, 4, successor)).parent
        )
    retired = replica(tmp_path, 7, "07" * 16)
    disk = retired[1]
    predecessor = disk / "group-12/node-7-quepaxa-epoch-2"
    if fault != "duplicate":
        shutil.rmtree(predecessor / "wal")
    archive = disk / "quepaxa-history-archives" / SCOPE.encode().hex() / "12-2"
    (archive / "wal").mkdir(parents=True)
    (archive / "wal/directory.key").write_bytes(b"sealed")
    manifest = b"closed epoch"
    (archive / "archive.v1.json").write_bytes(manifest)
    pin = dict(
        manifest_sha256=hashlib.sha256(manifest).hexdigest(),
        node=7,
        voters=3,
        compacted=False,
        ready=dict(
            group=12,
            predecessor_epoch=2,
            plan_digest=[1] * 32,
            cut=dict(index=10, hash=[2] * 32),
        ),
    )

    def collect():
        app = 99 if fault == "wrong_application" else 91
        active = fault == "active"
        return collector.collect(
            SCOPE,
            [4, 7] if active else [4],
            [],
            [live, retired] if active else [live],
            [] if active else [retired],
            disk_shards=[
                (live[1], Shard(12, 91, successor)),
                (live[1], SHARDS[1]),
                (disk, SHARDS[0]),
                (disk, SHARDS[1]),
            ],
            retired_members=[] if active else [7],
            histories=[] if fault == "missing" else [(disk, app, "archive", pin)],
        )

    if fault:
        with pytest.raises(ValueError):
            collect()
        return
    rows = collect()["copies"]
    assert len(rows) == 62
    sealed = [row for row in rows if "quepaxa_history" in row]
    assert len(sealed) == 1 and sealed[0]["quepaxa_history"] == pin
    assert sealed[0]["recovery_profile"] == "archive"
    assert not any(row.get("envelope") == sealed[0]["path"] for row in rows)
    assert sealed[0]["owner"] == SHARDS[0].history_owner(7, SCOPE.encode().hex())
    assert all(
        row["owner"] != SHARDS[0].wal_owner(7, SCOPE.encode().hex()) for row in rows
    )


@pytest.mark.parametrize(
    ("store", "profile"),
    [
        ("group-12/table-db", "prior-table"),
        ("api-transaction-sessions", "prior-table"),
        ("data-apply-store", "prior-apply"),
        ("data-apply-groups/group-12", "prior-apply"),
        ("group-12/node-4-quepaxa-epoch-2/wal", "prior-wal"),
        ("group-13/node-4/wal", "prior-wal"),
    ],
)
@pytest.mark.parametrize("remove", [None, "wal.protection", "wal/index"])
def test_retained_controls_are_bound_to_the_retained_copy(
    tmp_path, store, profile, remove
):
    live = replica(tmp_path, 4)
    old = shutil.copytree(live[1], tmp_path.resolve() / "old")
    retained = ("4", old, ROOT, "prior-wal", "prior-apply", "prior-table")
    directory = old / store
    controls = {
        "wal.protection": "wal_protection",
        "wal/index": "wal_current",
        "wal/checkpoint.index": "wal_checkpoint",
        "wal/replay.index": "wal_replay",
    }
    if remove:
        (directory / remove).unlink()
        with pytest.raises(ValueError):
            collector.collect(SCOPE, [4], SHARDS, [live], [retained])
        return
    (directory / "wal/checkpoint.index").write_bytes(b"c" * 68)
    (directory / "wal/replay.index").write_bytes(b"r" * 84)
    copies = collector.collect(SCOPE, [4], SHARDS, [live], [retained])["copies"]
    by_path = {item["path"]: item for item in copies}
    assert len(by_path) == len(copies)
    key = by_path[str(directory / "directory.key")]
    for name, kind in controls.items():
        path = directory / name
        item = by_path[str(path)]
        assert item["format"] == "directory_manifest_artifact"
        assert item["kind"] == kind
        assert item["ref"] == key["ref"] + "/" + name
        assert item["envelope"] == key["path"]
        assert item["envelope_sha256"] == key["sha256"]
        assert item["owner"] == key["owner"]
        assert item["recovery_profile"] == profile
        assert item["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()


def test_data_register_checks_each_projection_and_historical_copy(tmp_path):
    from recovery.quepaxa import data_directories

    live = replica(tmp_path, 4)
    old = replica(tmp_path / "retained", 4)
    rows = {}
    for entry, use in ((live, "live"), (old, "retained")):
        for target in data_directories(4, SCOPE.encode().hex(), ROOT, SHARDS):
            path = entry[1] / target.path / "directory.key"
            rows[str(path)] = dict(
                use=use,
                owner=target.owner,
                sha256=hashlib.sha256(target.path.encode()).hexdigest(),
            )
    path = tmp_path / "register.json"
    path.write_text(json.dumps(dict(version=1, envelopes=rows)))
    pin = (path, hashlib.sha256(path.read_bytes()).hexdigest())

    def read(retained):
        return collector.collect(
            SCOPE, [4], SHARDS, [live], retained, replica_envelopes_pin=pin
        )

    assert (
        len([row for row in read([old])["copies"] if row["format"] == "directory_key"])
        == 20
    )
    with pytest.raises(ValueError, match="missing from inventory"):
        read([])
    (old[1] / "data-apply-store/directory.key").write_bytes(b"replacement")
    with pytest.raises(ValueError, match="independent registration"):
        read([old])
