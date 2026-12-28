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
import os
from pathlib import Path

import pytest

import collect_raft_snapshot_inventory as collector
from recovery.retained_inventory import inventory


def voter(tmp_path, node):
    root = tmp_path.resolve() / "group-17" / f"node-{node}"
    wal = root / "raft-log/state-wal"
    wal.mkdir(parents=True)
    (wal / "directory.key").write_bytes(b"fixture")
    logged_store(wal)
    snapshots = root / "snapshots"
    (snapshots / "retained").mkdir(parents=True)
    header = b"AFRSPAY\x00" + (3).to_bytes(4, "little") + bytes(4)
    header += (27).to_bytes(8, "little") + (2).to_bytes(8, "little") + bytes(16)
    live = snapshots / "state-27-2.snap"
    live.write_bytes(header + b"frame" * 220000)
    (snapshots / "retained" / ("ab" * 32 + ".snap")).hardlink_to(live)
    return root, f"antfly/data-raft/wal/v1/{'af' * 16}/17/{node}", "cd" * 16


def test_links_and_voters_are_separate_dependencies(tmp_path):
    voters = [voter(tmp_path, node) for node in (4, 5)]
    rows = inventory(json.dumps(collector.collect(voters)))
    assert len({row["ref"] for row in rows}) == len(rows) == 10
    for root, owner, scope in voters:
        controls = [
            row
            for row in rows
            if row["owner"] == owner and row["format"] == "directory_manifest_artifact"
        ]
        assert {row["kind"] for row in controls} == {"wal_protection", "wal_current"}
        assert all("recovery_profile" not in row for row in controls)
        links = [
            r for r in rows if r["owner"] == owner and r["format"] == "raft_snapshot"
        ]
        assert len(links) == 2
        digest = hashlib.sha256(
            (root / "snapshots/state-27-2.snap").read_bytes()
        ).hexdigest()
        for row in links:
            assert row["sha256"] == digest
            assert (row["index"], row["term"], row["transfer_scope"]) == (27, 2, scope)


def test_hard_link_hashing_is_bounded(tmp_path, monkeypatch):
    target = voter(tmp_path, 4)
    opened = []
    original = os.open

    def track(path, flags):
        opened.append(path)
        return original(path, flags)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", track)
        rows = collector.collect([target])["copies"]
    assert len(rows) == 5
    assert len([path for path in opened if path.suffix == ".snap"]) == 1


def test_retained_volume_with_same_owner_is_counted_separately(tmp_path):
    current = voter(tmp_path / "current", 4)
    archived = voter(tmp_path / "retained", 4)
    copies = collector.collect([current, archived])["copies"]
    assert len({copy["ref"] for copy in copies}) == 10
    assert {copy["owner"] for copy in copies} == {current[1]}


@pytest.mark.parametrize(
    "fault",
    [
        "owner",
        "node",
        "scope",
        "duplicate",
        "missing",
        "extra",
        "alias",
        "cut",
        "header",
        "retained",
    ],
)
def test_reject_inconsistent_layout(tmp_path, fault):
    root, owner, scope = voter(tmp_path, 4)
    live = root / "snapshots/state-27-2.snap"
    if fault == "owner":
        owner = "opaque"
    elif fault == "node":
        owner = owner[:-1] + "5"
    elif fault == "scope":
        scope = "0" * 32
    elif fault == "missing":
        (root / "raft-log/state-wal/directory.key").unlink()
    elif fault == "extra":
        (root / "directory.key").touch()
    elif fault == "alias":
        (root / "snapshots/alias").symlink_to(live)
    elif fault == "cut":
        live.rename(live.with_name("state-28-2.snap"))
    elif fault == "header":
        live.write_bytes(b"incomplete")
    elif fault == "retained":
        (root / "snapshots/retained/copy.snap").hardlink_to(live)
    with pytest.raises(ValueError):
        collector.collect([(root, owner, scope)] * (2 if fault == "duplicate" else 1))


@pytest.mark.parametrize("member", ["directory.key", "wal.protection", "wal/index"])
def test_recheck_earlier_voter_after_pinning_last(tmp_path, monkeypatch, member):
    first, last = (voter(tmp_path, node) for node in (4, 5))
    pin = collector._pin

    def mutate(path, generation, cache):
        if last[0] in path.parents:
            (first[0] / "raft-log/state-wal" / member).write_bytes(b"replacement")
        return pin(path, generation, cache)

    monkeypatch.setattr(collector, "_pin", mutate)
    with pytest.raises(ValueError, match="layout changed"):
        collector.collect([first, last])


def logged_store(directory):
    (directory / "wal").mkdir()
    (directory / "wal.protection").write_bytes(bytes(64))
    (directory / "wal/index").write_bytes(bytes(16) + bytes([1]) + bytes(51))


def enrolled_voter(disk, root_id="af" * 16):
    import zlib

    target = voter(disk, 4)
    group = target[0].parent
    raw = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(root_id)
    (group.parent / "root_identity.checkpoint").write_bytes(
        raw + zlib.crc32(raw).to_bytes(4, "little")
    )
    (group / "table-directory-key.enrolled").touch()
    primary = group / "table-db"
    (primary / "change_journal").mkdir(parents=True)
    for directory in (primary, primary / "change_journal"):
        (directory / "directory.key").write_bytes(b"fixture")
        logged_store(directory)
    journal = primary / "change_journal"
    (journal / "manifest.bin").write_bytes(b"AFDMCK03" + bytes(80))
    return target


def test_raft_table_recovery_scope(tmp_path):
    live = enrolled_voter(tmp_path / "live")
    previous = enrolled_voter(tmp_path / "previous")
    tables = [(live[0], "current"), (previous[0], "old")]
    rows = collector.collect([live, previous], tables=tables)["copies"]
    assert len(rows) == 24
    rows = [r for r in rows if r["format"] == "directory_key"]
    primary = hashlib.sha256(
        b"antfly/embedded/directory-table-owner/v1\0antfly/raft/table-root/v1/"
        + b"af" * 16
        + (17).to_bytes(8, "little")
    ).hexdigest()
    journal = hashlib.sha256(
        b"antfly/raft/change-journal/v1\0" + primary.encode()
    ).hexdigest()
    for _, profile in tables:
        assert [
            row["owner"] for row in rows if row.get("recovery_profile") == profile
        ] == [primary, journal]
    with pytest.raises(ValueError, match="every voter"):
        collector.collect([live, previous], tables=tables[:1])
    (live[0].parent / "table-db/change_journal/directory.key").unlink()
    with pytest.raises(ValueError, match="change journal"):
        collector.collect([live, previous], tables=tables)
    assert len(collector.collect([live])["copies"]) == 5


def projected_voter(disk):
    voter = enrolled_voter(disk)
    for path in (
        "data-apply-store",
        "data-apply-groups/group-17",
        "api-transaction-sessions",
    ):
        directory = disk / path
        directory.mkdir(parents=True)
        (directory / "directory.key").write_bytes(path.encode())
        logged_store(directory)
    return voter


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_projection_inventory_binds_optional_reprocess_jobs(tmp_path, backend):
    import shutil

    if backend == "raft":
        disk = tmp_path.resolve()
        live = projected_voter(disk)

        def collect():
            return collector.collect(
                [live],
                members=[4],
                tables=[(live[0], "table")],
                voter_profiles=[(live[0], "wal", "transfer")],
                apply_profiles=[(live[0], "apply")],
            )
    else:
        from test_collect_quepaxa_data_inventory import replica, SCOPE, SHARDS
        import collect_quepaxa_data_inventory as qp

        live = replica(tmp_path, 4)
        disk = live[1]

        def collect():
            return qp.collect(SCOPE, [4], SHARDS, [live])

    jobs = shutil.copytree(
        disk / "api-transaction-sessions", disk / "api-artifact-reprocess-jobs"
    )
    (jobs / "directory.key").write_bytes(b"issuer")
    copies = collect()["copies"]
    issuer = [item for item in copies if Path(item["path"]).is_relative_to(jobs)]
    assert len(issuer) == 3
    assert {row["recovery_profile"] for row in issuer} == {"table"}
    assert {row.get("kind") for row in issuer} == {
        None,
        "wal_protection",
        "wal_current",
    }
    session = next(
        row
        for row in copies
        if row["path"] == str(disk / "api-transaction-sessions/directory.key")
    )
    assert {row["owner"] for row in issuer} == {
        hashlib.sha256(
            ("antfly/api-workflow/v1/artifact_reprocess/" + session["owner"]).encode()
        ).hexdigest()
    }
    (jobs / "wal/index").unlink()
    with pytest.raises(ValueError):
        collect()


def test_raft_projection_inventory_binds_current_and_retained_profiles(tmp_path):
    live, old = (projected_voter(tmp_path / label) for label in ("live", "old"))
    disks = [(live[0], "live"), (old[0], "old")]
    options = dict(
        members=[4],
        retained=[old],
        tables=[(path, label + "-primary") for path, label in disks],
        voter_profiles=[
            (path, label + "-wal", label + "-transfer") for path, label in disks
        ],
        apply_profiles=[(path, label + "-data") for path, label in disks],
    )
    copies = collector.collect([live], **options)["copies"]
    keys = [item for item in copies if item["format"] == "directory_key"]
    assert len(keys) == 12
    for _, label in disks:
        assert {
            k["owner"] for k in keys if k["recovery_profile"] == label + "-data"
        } == {
            f"antfly/data-raft/apply/v1/{'af' * 16}/root",
            f"antfly/data-raft/apply/v1/{'af' * 16}/group-17",
        }
        sessions = [
            k
            for k in keys
            if k["owner"] == "antfly/data-sessions/v1/" + "af" * 16
            and k["recovery_profile"] == label + "-primary"
        ]
        assert len(sessions) == 1
        assert sessions[0]["path"] == str(
            tmp_path.resolve() / label / "api-transaction-sessions/directory.key"
        )
    options["apply_profiles"].pop()
    with pytest.raises(ValueError, match="every voter"):
        collector.collect([live], **options)


@pytest.mark.parametrize("fault", ["missing", "extra", "changed", "unbound"])
def test_raft_projection_inventory_rejects_incomplete_layout(
    tmp_path, monkeypatch, fault
):
    live = projected_voter(tmp_path)
    directory = tmp_path / "data-apply-store"
    if fault == "missing":
        (directory / "directory.key").unlink()
    elif fault == "extra":
        (directory / "other").mkdir()
        (directory / "other/directory.key").touch()
    elif fault == "changed":
        pin = collector._pin

        def mutate(path, *args):
            result = pin(path, *args)
            if (
                path.parent.name == "group-17"
                and path.parent.parent.name == "data-apply-groups"
            ):
                (directory / "directory.key").write_bytes(b"replaced")
            return result

        monkeypatch.setattr(collector, "_pin", mutate)
    with pytest.raises(
        ValueError, match="replica envelope|changed during collection|apply inventory"
    ):
        collector.collect(
            [live],
            members=[4],
            tables=[(live[0], "primary")],
            voter_profiles=[] if fault == "unbound" else [(live[0], "wal", "transfer")],
            apply_profiles=[(live[0], "data")],
        )


def test_table_root_identity(tmp_path):
    target = enrolled_voter(tmp_path, "ee" * 16)
    with pytest.raises(ValueError, match="checkpoint disagrees"):
        collector.collect([target], tables=[(target[0], "primary")])


def test_retained_voter_profiles_are_disk_scoped(tmp_path):
    voters = [voter(tmp_path / disk, 4) for disk in ("live", "retained")]
    profiles = [
        (voters[0][0], "current", "transfer"),
        (voters[1][0], "old", "old-transfer"),
    ]
    rows = collector.collect(voters, voter_profiles=profiles[::-1])["copies"]
    for root, wal, transfer in profiles:
        disk = [row for row in rows if row["path"].startswith(str(root) + "/")]
        assert len(disk) == 5
        assert all(row["recovery_profile"] == wal for row in disk)
        for row in disk:
            if row["format"] == "raft_snapshot":
                assert row["transfer_recovery_profile"] == transfer
            else:
                assert "transfer_recovery_profile" not in row
        assert {row["kind"] for row in disk if "kind" in row} == {
            "wal_protection",
            "wal_current",
        }
    with pytest.raises(ValueError, match="every voter"):
        collector.collect(voters, voter_profiles=profiles[:1])
    with pytest.raises(ValueError, match="duplicate"):
        collector.collect(voters, voter_profiles=profiles * 2)


def test_replacement_roster_requires_live_and_retained_disks(
    tmp_path, monkeypatch, capsys
):
    current = voter(tmp_path / "live", 5)
    archived = voter(tmp_path / "prior", 5)
    root, owner, _ = voter(tmp_path / "removed", 4)
    retired = (root, owner.replace("af" * 16, "ef" * 16), "bc" * 16)
    argv = ["collect", "--members", "5", "--retired-members", "4"]
    for flag, disk in (
        ("--voter", current),
        ("--retained", archived),
        ("--retained", retired),
    ):
        argv.extend([flag, *map(str, disk)])
    monkeypatch.setattr("sys.argv", argv)
    collector.main()
    rows = inventory(capsys.readouterr().out)
    assert len({r["ref"] for r in rows}) == 15
    assert sum(r["owner"] == retired[1] for r in rows) == 5


@pytest.mark.parametrize(
    "fault",
    [
        "unlisted",
        "absent",
        "removed",
        "overlap",
        "duplicate",
        "foreign",
        "unbound",
        "substitute",
        "invalid",
    ],
)
def test_reject_incomplete_replacement_roster(tmp_path, fault):
    current = voter(tmp_path / "live", 5)
    archive = voter(tmp_path / "old", 4)
    live = [current]
    retained = [archive]
    members = [5]
    retired = [4]
    if fault == "unlisted":
        retired = []
    elif fault == "absent":
        members.append(6)
    elif fault == "removed":
        retained = []
    elif fault == "overlap":
        members.append(4)
    elif fault == "duplicate":
        live.append(voter(tmp_path / "dup", 5))
    elif fault == "foreign":
        root, owner, scope = archive
        other = root.parent.with_name("group-18")
        root.parent.rename(other)
        retained = [(other / root.name, owner.replace("/17/", "/18/"), scope)]
    elif fault == "unbound":
        members = None
    elif fault == "substitute":
        live = []
        retained.append(current)
    elif fault == "invalid":
        members = [True]
    with pytest.raises(ValueError):
        collector.collect(
            live, members=members, retired_members=retired, retained=retained
        )


@pytest.mark.parametrize("retained", [False, True])
def test_raft_roster_rejects_same_incarnation_on_another_node(tmp_path, retained):
    current = voter(tmp_path / "live", 4)
    another = voter(tmp_path / "other", 5)
    with pytest.raises(ValueError, match="same data root"):
        if retained:
            collector.collect(
                [current], members=[4], retired_members=[5], retained=[another]
            )
        else:
            collector.collect([current, another], members=[4, 5])


def test_live_raft_disks_have_independent_roots_and_common_transfer_scope(tmp_path):
    first = voter(tmp_path, 4)
    root, owner, scope = voter(tmp_path, 5)
    second = root, owner.replace("af" * 16, "ef" * 16), scope
    assert len(collector.collect([first, second], members=[4, 5])["copies"]) == 10
    with pytest.raises(ValueError, match="transfer scopes"):
        collector.collect([first, (root, second[1], "ef" * 16)], members=[4, 5])


def test_raft_enrollment_must_match_directory_contract(tmp_path, monkeypatch):
    live = enrolled_voter(tmp_path)
    original = collector.enrollment_envelopes

    def wrong_group(marker):
        return tuple(
            marker.parent.with_name("group-18") / path.relative_to(marker.parent)
            for path in original(marker)
        )

    monkeypatch.setattr(collector, "enrollment_envelopes", wrong_group)
    with pytest.raises(ValueError, match="Raft enrollment differs from WAL group"):
        collector.collect([live], tables=[(live[0], "current")])


@pytest.mark.parametrize(
    ("store", "profile"),
    [
        ("group-17/table-db", "primary"),
        ("api-transaction-sessions", "primary"),
        ("data-apply-store", "data"),
        ("data-apply-groups/group-17", "data"),
        ("group-17/node-4/raft-log/state-wal", "wal"),
    ],
)
@pytest.mark.parametrize("remove", [None, "wal.protection", "wal/index"])
def test_raft_controls_follow_physical_envelope(tmp_path, store, profile, remove):
    live = projected_voter(tmp_path)
    options = dict(
        members=[4],
        tables=[(live[0], "primary")],
        voter_profiles=[(live[0], "wal", "transfer")],
        apply_profiles=[(live[0], "data")],
    )
    directory = tmp_path.resolve() / store
    if remove:
        (directory / remove).unlink()
        with pytest.raises(ValueError):
            collector.collect([live], **options)
        return
    (directory / "wal/checkpoint.index").write_bytes(b"c" * 68)
    (directory / "wal/replay.index").write_bytes(b"r" * 84)
    copies = collector.collect([live], **options)["copies"]
    key = next(
        item for item in copies if item["path"] == str(directory / "directory.key")
    )
    rows = [row for row in copies if row.get("envelope") == key["path"]]
    assert len(rows) == 4
    expected = {
        "wal_protection": "wal.protection",
        "wal_current": "wal/index",
        "wal_checkpoint": "wal/checkpoint.index",
        "wal_replay": "wal/replay.index",
    }
    assert {row["kind"] for row in rows} == expected.keys()
    for row in rows:
        path = Path(row["path"])
        suffix = expected[row["kind"]]
        assert path == directory / suffix
        assert row["format"] == "directory_manifest_artifact"
        assert row["ref"] == key["ref"] + "/" + suffix
        assert row["recovery_profile"] == profile
        assert row["owner"] == key["owner"]
        assert row["envelope_sha256"] == key["sha256"]
        assert row["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()


def test_unlogged_raft_table_has_one_marker_per_store(tmp_path, monkeypatch):
    import collect_vector_inventory as indexes

    checked = []

    def authenticate(
        binary, path, envelope, owner, ring, kind, digest, envelope_digest
    ):
        assert kind == "unlogged_protection"
        assert str(path.parent / "directory.key") == envelope
        checked.append(str(path))

    monkeypatch.setattr(indexes.ReplicaIndexes, "sealed_ring", lambda *_: None)
    monkeypatch.setattr(indexes, "verify_directory_control", authenticate)

    live = enrolled_voter(tmp_path)
    primary = live[0].parent / "table-db"
    for directory in (primary, primary / "change_journal"):
        (directory / "wal/index").unlink()
    copies = collector.collect([live], tables=[(live[0], "current")])["copies"]
    markers = [row for row in copies if row.get("kind") == "unlogged_protection"]
    assert len(markers) == 2
    assert sorted(checked) == sorted(row["path"] for row in markers)
    assert {row["path"] for row in markers} == {
        str(primary / "wal.protection"),
        str(primary / "change_journal/wal.protection"),
    }
    assert {row["path"] for row in copies if row.get("kind") == "wal_current"} == {
        str(live[0] / "raft-log/state-wal/wal/index")
    }


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "omitted",
        "unexpected",
        "wrong_use",
        "wrong_owner",
        "wrong_bytes",
        "changed_register",
        "digest",
        "alias",
        "duplicate",
    ],
)
def test_raft_register_counts_every_disk_image(tmp_path, monkeypatch, capsys, fault):
    import hashlib

    live, first, second = [
        voter(tmp_path / name, 4) for name in ("live", "first", "second")
    ]
    rows = {
        str(root / "raft-log/state-wal/directory.key"): dict(
            owner=owner,
            sha256=hashlib.sha256(b"fixture").hexdigest(),
            use="live" if root == live[0] else "retained",
        )
        for root, owner, _ in (live, first, second)
    }
    name = str(second[0] / "raft-log/state-wal/directory.key")
    if fault == "unexpected":
        rows.pop(name)
    elif fault == "wrong_use":
        rows[name]["use"] = "live"
    elif fault == "wrong_owner":
        rows[name]["owner"] = first[1].replace("af" * 16, "bc" * 16)
    elif fault == "wrong_bytes":
        rows[name]["sha256"] = "cd" * 32
    elif fault == "alias":
        rows[name.replace("/raft-log/", "/./raft-log/")] = rows.pop(name)
    register = tmp_path / "register.json"
    raw = json.dumps(dict(version=1, envelopes=rows)).encode()
    if fault == "duplicate":
        raw = raw.replace(b'"version": 1', b'"version": 1, "version": 1')
    register.write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    if fault == "digest":
        register.write_bytes(raw + b" ")
    if fault == "changed_register":
        pin = collector._pin

        def replace(*args):
            register.write_bytes(raw)
            return pin(*args)

        monkeypatch.setattr(collector, "_pin", replace)
    argv = [
        "collect",
        "--members",
        "4",
        "--replica-envelopes",
        str(register),
        digest,
        "--voter",
        *map(str, live),
        "--retained",
        *map(str, first),
    ]
    if fault != "omitted":
        argv.extend(["--retained", *map(str, second)])
    monkeypatch.setattr("sys.argv", argv)
    if fault:
        with pytest.raises(SystemExit) as err:
            collector.main()
        assert err.value.code == 2
        output = capsys.readouterr()
        assert not output.out and (
            "envelope" in output.err or "repeated JSON" in output.err
        )
    else:
        collector.main()
        copies = inventory(capsys.readouterr().out)
        assert {
            row["path"] for row in copies if row["format"] == "directory_key"
        } == rows.keys()
