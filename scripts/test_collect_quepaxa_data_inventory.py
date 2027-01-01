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
from blake3 import blake3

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


@pytest.mark.parametrize(
    "magic,layout",
    [(magic, None) for magic in (b"QPC2", b"QPC3", b"QPC4", b"QPC5")]
    + [
        (magic, layout)
        for magic in (b"QPC6", b"QPC7")
        for layout in (b"QRA1", b"QRA2", b"QRA3", b"QRA4")
    ],
)
def test_results_follow_data_voter_without_extra_key(tmp_path, magic, layout):
    voter = replica(tmp_path, 4)
    base = collector.collect(SCOPE, [4], SHARDS, [voter])
    node = voter[1] / "group-13/node-4"
    write_results(node, magic, layout)
    assert collector.collect(SCOPE, [4], SHARDS, [voter]) == base


def write_results(node, magic=b"QPC7", layout=b"QRA4", *, shard=SHARDS[1]):
    import struct

    scope = struct.pack("<QQ", shard.group, shard.application)
    claim = (
        struct.pack(">Q", 17) + b"c" * 32
        if magic in (b"QPC3", b"QPC5", b"QPC7")
        else b""
    )
    cursor = magic + scope + struct.pack("<Q", 20) + b"h" * 32 + claim
    cursor += blake3(cursor).digest()
    (node / "quepaxa-applied.v1").write_bytes(cursor)
    legacy = magic in (b"QPC2", b"QPC3")
    end = 0
    if magic in (b"QPC6", b"QPC7"):
        # Seventeen outcomes span two blocks, including one sparse rejection.
        end = 17
        header = layout + scope + struct.pack("<QQ", 0, end) + b"c" * 32
        header += blake3(header).digest()
        lengths = {
            b"QRA1": 84 * end,
            b"QRA2": 52 * end,
            b"QRA3": 36 * end + 2 * 74,
            b"QRA4": 32 * end + 2 * 86 + 4,
        }
        (node / "quepaxa-results-prefix.v1").write_bytes(
            header + bytes(lengths[layout])
        )
    tail = node / ("quepaxa-results.v1" if legacy else "quepaxa-results.v2")
    tail.write_bytes(bytes((20 - end) * (256 if legacy else 128)))


@pytest.mark.parametrize(
    "fault",
    [
        "wrong_owner",
        "wrong_application",
        "missing_prefix",
        "bad_layout",
        "archive_checksum",
        "extra_byte",
        "short_prefix",
        "short_tail",
        "missing_tail",
        "late_snapshot",
        "pending",
    ],
)
def test_data_inventory_rejects_inconsistent_archived_journal(tmp_path, fault):
    voter = replica(tmp_path, 4)
    node = voter[1] / "group-13/node-4"
    write_results(node)
    checkpoint = node / "quepaxa-applied.v1"
    archive = node / "quepaxa-results-prefix.v1"
    tail = node / "quepaxa-results.v2"
    if fault == "wrong_owner":
        archive.write_bytes(b"QRA4" + bytes(8) + archive.read_bytes()[12:])
    if fault == "wrong_application":
        data = bytearray(checkpoint.read_bytes())
        data[12] += 1
        data[-32:] = blake3(data[:-32]).digest()
        checkpoint.write_bytes(data)
    if fault == "missing_prefix":
        archive.unlink()
    if fault == "archive_checksum":
        data = bytearray(archive.read_bytes())
        data[99] ^= 1
        archive.write_bytes(data)
    if fault == "bad_layout":
        archive.write_bytes(b"QRA0" + archive.read_bytes()[4:])
    if fault == "extra_byte":
        archive.write_bytes(archive.read_bytes() + b"x")
    if fault == "short_prefix":
        archive.write_bytes(archive.read_bytes()[:100])
    if fault == "short_tail":
        tail.write_bytes(tail.read_bytes()[:-1])
    if fault == "missing_tail":
        tail.unlink()
    if fault == "late_snapshot":
        data = bytearray(checkpoint.read_bytes())
        data[67] = 18
        data[-32:] = blake3(data[:-32]).digest()
        checkpoint.write_bytes(data)
    if fault == "pending":
        checkpoint.write_bytes(b"QPR2" + checkpoint.read_bytes()[4:])
    with pytest.raises(ValueError, match="QuePaxa"):
        collector.collect(SCOPE, [4], SHARDS, [voter])


@pytest.mark.parametrize(
    "name",
    [
        "quepaxa-compaction-snapshot.v1",
        "quepaxa-snapshot-download.v1.partial",
        "quepaxa-voter-snapshot.partial",
        "quepaxa-learner-source.v1",
        "quepaxa-handoff-archive.v1",
        "node-4-learner.partial",
        "node-4-learner-" + "a" * 64 + ".snapshot",
    ],
)
def test_orphan_snapshot_without_wal_blocks_collection_and_mount(tmp_path, name):
    from recovery.snapshots import SnapshotPaths

    voter = replica(tmp_path, 4)
    stage = voter[1] / "group-13"
    if name == "quepaxa-voter-snapshot.partial":
        # Repair resumes from the voter root, outside any selected generation.
        stage /= "node-4"
    elif not name.startswith("node-"):
        stage = stage / "node-4" / ("quepaxa-wal-" + "a" * 32)
        stage.mkdir()
    (stage / name).write_bytes(b"retained envelope")
    with pytest.raises(ValueError, match="QuePaxa snapshot"):
        collector.collect(SCOPE, [4], SHARDS, [voter])
    with pytest.raises(ValueError, match="QuePaxa"):
        SnapshotPaths().check_history_member(stage / name, False)


def compact_voter(voter, shard, magic):
    from test_quepaxa_journals import selector_bytes

    wal = voter[1] / Shard.wal_path(shard.group, int(voter[0]), shard.epoch)
    selected = wal.parent / ("quepaxa-wal-" + "01" * 16)
    selected.mkdir()
    wal.rename(selected / "wal")
    selector = selector_bytes(
        magic,
        cut_index=17 if magic == b"QWG2" else 20,
        cut_hash=(b"c" if magic == b"QWG2" else b"h") * 32,
        snapshot_index=17,
        snapshot_hash=b"c" * 32,
    )
    (wal.parent / "quepaxa-voter-wal.v1").write_bytes(selector)
    (selected / "quepaxa-compaction-snapshot.v1").write_bytes(
        b"encrypted snapshot" + bytes(88) + b"c" * 32
    )
    write_results(wal.parent if magic == b"QWG1" else selected, shard=shard)
    return selected, selector


@pytest.mark.parametrize("magic", [b"QWG1", b"QWG2", b"QWG3"])
@pytest.mark.parametrize("shard", SHARDS)
def test_compaction_pins_selected_wal_and_snapshot(tmp_path, monkeypatch, magic, shard):
    from recovery.replica_roster import LiveReplicaOwners

    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", "fa" * 16)
    voter = replica(tmp_path, 4)
    selected, selector = compact_voter(voter, shard, magic)
    rows = collector.collect(SCOPE, [4], SHARDS, [voter])["copies"]
    (row,) = [item for item in rows if "quepaxa_generation" in item]
    assert row["path"] == str(selected / "wal/directory.key")
    assert row["owner"] == shard.wal_owner(4, SCOPE.encode().hex())
    assert (
        row["quepaxa_package_sha256"]
        == hashlib.sha256(b"encrypted snapshot" + bytes(88) + b"c" * 32).hexdigest()
    )
    assert row["quepaxa_generation"] == {
        "id": "01" * 16,
        "selector_sha256": hashlib.sha256(selector).hexdigest(),
        "group": shard.group,
        "transfer_scope": "fa" * 16,
        "snapshot_index": 17,
        "snapshot_hash": (b"c" * 32).hex(),
        "cut_index": 17 if magic == b"QWG2" else 20,
        "cut_hash": ((b"c" if magic == b"QWG2" else b"h") * 32).hex(),
        **({"install_tag": (b"c" * 32).hex()} if magic == b"QWG2" else {}),
    }
    controls = [
        item for item in rows if item["owner"] == row["owner"] and item is not row
    ]
    assert {item["kind"] for item in controls} == {"wal_protection", "wal_current"}
    assert all(item["envelope"] == row["path"] for item in controls)
    stores = [item for item in rows if item["format"] == "directory_key"]
    paths = {item["ref"]: item["path"] for item in stores}
    owners = {item["ref"]: item["owner"] for item in stores}
    member = dict(cluster="one", voter="4", stores=dict.fromkeys(paths, "key"))
    assert LiveReplicaOwners().bind_member(member, paths, owners)[row["ref"]] == 4
    changed = dict(paths)
    changed[row["ref"]] = row["path"].replace("node-4", "node-5")
    with pytest.raises(ValueError, match="WAL path differs"):
        LiveReplicaOwners().bind_member(member, changed, owners)
    del member["stores"][row["ref"]]
    with pytest.raises(ValueError, match="live voter directory missing"):
        LiveReplicaOwners().bind_member(member, paths, owners)


@pytest.mark.parametrize("scope", [None, "", "00" * 16, "AA" * 16, "a" * 31])
def test_selected_data_wal_needs_configured_transfer_scope(
    tmp_path, monkeypatch, scope
):
    voter = replica(tmp_path, 4)
    compact_voter(voter, SHARDS[0], b"QWG1")
    name = "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"
    if scope is None:
        monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setenv(name, scope)
    with pytest.raises(ValueError, match=name):
        collector.collect(SCOPE, [4], SHARDS, [voter])


@pytest.mark.parametrize("fault", ["missing", "orphan", "stale_wal", "partial"])
def test_selected_data_wal_requires_exact_snapshot_coverage(
    tmp_path, monkeypatch, fault
):
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", "fa" * 16)
    voter = replica(tmp_path, 4)
    selected, _ = compact_voter(voter, SHARDS[1], b"QWG3")
    package = selected / "quepaxa-compaction-snapshot.v1"
    if fault == "missing":
        package.unlink()
    elif fault == "orphan":
        other = selected.parent / ("quepaxa-wal-" + "02" * 16)
        other.mkdir()
        shutil.copyfile(package, other / package.name)
    elif fault == "stale_wal":
        shutil.copytree(selected / "wal", selected.parent / "wal")
    else:
        shutil.copyfile(package, package.with_suffix(".v1.partial"))
    with pytest.raises(ValueError, match="QuePaxa"):
        collector.collect(SCOPE, [4], SHARDS, [voter])


def test_retained_compaction_pins_independent_generation(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", "fa" * 16)
    voter = replica(tmp_path, 4)
    old = shutil.copytree(voter[1], tmp_path.resolve() / "retained")
    retained = ("4", old, ROOT, "old-wal", "old-data", "old-table")
    selected, _ = compact_voter(retained, SHARDS[0], b"QWG1")
    rows = collector.collect(SCOPE, [4], SHARDS, [voter], [retained])["copies"]
    (row,) = [item for item in rows if "quepaxa_generation" in item]
    assert row["path"] == str(selected / "wal/directory.key")
    assert row["recovery_profile"] == "old-wal"
    assert row["ref"].startswith("retained-0/")


@pytest.mark.parametrize(
    "fault", [None, "epoch", "application", "group", "future", "unprotected"]
)
def test_initial_successor_wal_owns_its_base_snapshot(tmp_path, monkeypatch, fault):
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", "fa" * 16)
    voter = replica(tmp_path, 4)
    shard = SHARDS[1 if fault == "epoch" else 0]
    node = (voter[1] / shard.wal_path(shard.group, 4, shard.epoch)).parent
    write_results(node, shard=shard)
    package = node / "quepaxa-compaction-snapshot.v1"
    header = b"AFQASNP3" if fault == "unprotected" else b"AFQASNP4"
    package.write_bytes(
        header
        + b"".join(
            i.to_bytes(8, "big")
            for i in (
                shard.group + (fault == "group"),
                shard.application + (fault == "application"),
                21 if fault == "future" else 17,
            )
        )
        + b"c" * 32
        + bytes(64)
    )
    if fault:
        with pytest.raises(ValueError, match="QuePaxa"):
            collector.collect(SCOPE, [4], SHARDS, [voter])
        return
    rows = collector.collect(SCOPE, [4], SHARDS, [voter])["copies"]
    (row,) = [r for r in rows if "quepaxa_generation" in r]
    assert row["path"] == str(node / "wal/directory.key")
    assert row["quepaxa_generation"]["id"] is None
    assert row["quepaxa_generation"]["snapshot_index"] == 17
    assert (
        row["quepaxa_package_sha256"]
        == hashlib.sha256(package.read_bytes()).hexdigest()
    )


@pytest.mark.parametrize("fault", ["checksum", "prefix", "selector", "archive", "none"])
def test_matching_checkpoint_indices_require_one_prefix(tmp_path, monkeypatch, fault):
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", "fa" * 16)
    voters = [replica(tmp_path, 4), replica(tmp_path, 5, "02" * 16)]
    first = voters[0][1] / "group-13/node-4"
    write_results(first)
    second = voters[1][1] / "group-13/node-5"
    if fault == "selector":
        second, _ = compact_voter(voters[1], SHARDS[1], b"QWG3")
    else:
        write_results(second)
    if fault == "none":
        assert collector.collect(SCOPE, [4, 5], SHARDS, voters)["copies"]
        return
    if fault == "archive":
        archive = second / "quepaxa-results-prefix.v1"
        raw = bytearray(archive.read_bytes())
        raw[36] ^= 1
        raw[68:100] = blake3(raw[:68]).digest()
        archive.write_bytes(raw)
        with pytest.raises(ValueError, match="conflicting QuePaxa log prefix"):
            collector.collect(SCOPE, [5, 4], SHARDS, voters[::-1])
        return
    cursor = second / "quepaxa-applied.v1"
    raw = bytearray(cursor.read_bytes())
    raw[28] ^= 1
    if fault != "checksum":
        raw[-32:] = blake3(raw[:-32]).digest()
    cursor.write_bytes(raw)
    with pytest.raises(
        ValueError,
        match="checksum" if fault == "checksum" else "conflicting QuePaxa log prefix",
    ):
        if fault == "selector":
            collector.collect(SCOPE, [5], SHARDS, voters[1:])
        else:
            collector.collect(SCOPE, [5, 4], SHARDS, voters[::-1])


@pytest.mark.parametrize("index,prefix", [(17, b"c"), (20, b"h")])
def test_seal_matches_live_cursor_and_results_after_handoff(tmp_path, index, prefix):
    live = replica(tmp_path, 4)
    root = live[1]
    write_results(root / "group-12/node-4-quepaxa-epoch-2", shard=SHARDS[0])
    archive = root / "quepaxa-history-archives" / SCOPE.encode().hex() / "12-1"
    (archive / "wal").mkdir(parents=True)
    (archive / "wal/directory.key").write_bytes(b"sealed")
    raw = b"prior epoch"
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
            cut=dict(index=index, hash=list(prefix * 32)),
        ),
    )

    def collect():
        return collector.collect(
            SCOPE, [4], SHARDS, [live], histories=[(root, 91, "previous", pin)]
        )

    assert collect()["copies"]
    pin["ready"]["cut"]["hash"][0] ^= 1
    with pytest.raises(ValueError, match="conflicting QuePaxa log prefix"):
        collect()
