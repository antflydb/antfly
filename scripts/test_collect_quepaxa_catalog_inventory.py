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
import shutil

import pytest

import collect_quepaxa_catalog_inventory as collector


SCOPE = "ab" * 16


def replica(tmp_path, node):
    root = tmp_path.resolve() / f"node-{node}"
    for part in ("wal", "metadata/metadata-apply-store"):
        path = root / part
        path.mkdir(parents=True)
        (path / "directory.key").write_bytes(f"{node}/{part}".encode())
        (path / "data").write_bytes(b"retained")
        (path / "wal.protection").write_bytes(bytes(64))
        (path / "wal").mkdir()
        (path / "wal/index").write_bytes(bytes(68))
    return str(node), root, "wal-new", "metadata-new"


def test_pins_retained_and_live_copies_of_the_same_owner(tmp_path):
    voter = replica(tmp_path, 1)
    retained = shutil.copytree(voter[1], tmp_path.resolve() / "retained")
    old = ("1", retained, "wal-old", "metadata-old")
    result = collector.collect(SCOPE, [1], [voter], [old])
    rows = [row for row in result["copies"] if row["format"] == "directory_key"]
    assert len(result["copies"]) == 3 * len(rows)
    assert len(rows) == len({row["ref"] for row in rows}) == 4
    assert [row["recovery_profile"] for row in rows] == [
        "wal-new",
        "metadata-new",
        "wal-old",
        "metadata-old",
    ]
    app = int.from_bytes(b"AFMCATL1", "big")
    expected = f"quepaxa-wal/{SCOPE.encode().hex()}/{app}/{2**63 + 1}/1/1"
    assert rows[0]["owner"] == rows[2]["owner"] == expected
    assert rows[2]["sha256"] == hashlib.sha256(b"1/wal").hexdigest()


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "extra",
        "symlink",
        "omitted",
        "duplicate",
        "other-node",
        "duplicate-root",
        "scope",
        "noncanonical",
        "profile",
        "snapshot",
        "pending-repair",
    ],
)
def test_refuses_incomplete_catalog_inventory(tmp_path, fault):
    node, root, wal, projection = replica(tmp_path, 1)
    members = [1]
    scope = SCOPE
    retained = []
    if fault == "missing":
        (root / "wal/directory.key").unlink()
    elif fault == "extra":
        (root / "directory.key").touch()
    elif fault == "symlink":
        (root / "alias").symlink_to(root / "wal")
    elif fault == "omitted":
        members.append(2)
    elif fault == "other-node":
        node = "2"
    elif fault == "duplicate-root":
        retained.append((node, root, wal, projection))
    elif fault == "scope":
        scope = scope.upper()
    elif fault == "noncanonical":
        node = "01"
    elif fault == "profile":
        wal = ""
    elif fault == "snapshot":
        (root / "snapshots").mkdir()
        (root / "snapshots/untracked").touch()
    elif fault == "pending-repair":
        (root / "quepaxa-voter-snapshot.partial").write_bytes(b"retained catalog image")
    voters = [(node, root, wal, projection)] * (2 if fault == "duplicate" else 1)
    with pytest.raises(ValueError):
        collector.collect(scope, members, voters, retained)


def test_rechecks_first_voter_after_last_payload_pin(tmp_path, monkeypatch):
    first, last = [replica(tmp_path, node) for node in (1, 2)]
    from recovery import quepaxa_inventory

    pin = quepaxa_inventory.pin_inventory_file

    def change(path, generation, cache):
        if last[1] in path.parents:
            (first[1] / "wal/data").write_bytes(b"changed payload")
        return pin(path, generation, cache)

    monkeypatch.setattr(quepaxa_inventory, "pin_inventory_file", change)
    with pytest.raises(ValueError, match="changed during collection"):
        collector.collect(SCOPE, [1, 2], [first, last])


def test_agent_inventory_uses_bound_application_and_distinct_incarnation(tmp_path):
    voters = [replica(tmp_path, i) for i in (1, 2, 3)]
    retained = shutil.copytree(voters[0][1], tmp_path / "agent-history")
    copies = collector.collect(
        SCOPE,
        [1, 2, 3],
        voters,
        [("1", retained, "wal-old", "metadata-old")],
        agent_group=901,
    )["copies"]
    assert len(copies) == 24
    copies = [row for row in copies if row["format"] == "directory_key"]
    assert len(copies) == 8
    assert all("/agent-901/" in row["ref"] for row in copies)
    for row, node in zip(copies, (1, 1, 2, 2, 3, 3, 1, 1), strict=True):
        role = "wal" if row["recovery_profile"].startswith("wal-") else "metadata"
        application = int.from_bytes(b"AFMJOBS4", "big")
        assert (
            row["owner"]
            == f"quepaxa-{role}/{SCOPE.encode().hex()}/{application}/901/1/{node}"
        )


@pytest.mark.parametrize("group", [True, 0, -1, 2**64, 2**63 + 1])
def test_agent_inventory_rejects_invalid_group(tmp_path, group):
    voters = [replica(tmp_path, i) for i in (1, 2, 3)]
    with pytest.raises(ValueError, match="agent group"):
        collector.collect(SCOPE, [1, 2, 3], voters, agent_group=group)
    with pytest.raises(ValueError, match="three QuePaxa agent voters"):
        collector.collect(SCOPE, [1], voters[:1], agent_group=901)


@pytest.mark.parametrize(
    "fault", ["none", "missing", "mixed", "swapped", "collocated", "data"]
)
def test_colocated_catalog_and_agent_need_independent_complete_roots(tmp_path, fault):
    from recovery.quepaxa import catalog_targets
    from recovery.replica_roster import LiveReplicaOwners

    paths, owners = {}, {}
    for name, group, scope in (("main", None, "61"), ("agent", 901, "62")):
        for store in catalog_targets(1, scope * 32, agent_group=group):
            ref = name + "-" + store.role
            paths[ref] = tmp_path / name / store.path / "directory.key"
            owners[ref] = store.owner
    if fault == "missing":
        del paths["agent-wal"]
    if fault == "mixed":
        paths["agent-wal"] = tmp_path / "retained/wal/directory.key"
    if fault == "swapped":
        owners["agent-wal"], owners["main-wal"] = (
            owners["main-wal"],
            owners["agent-wal"],
        )
    if fault == "collocated":
        for role in ("metadata", "wal"):
            paths["agent-" + role] = paths["main-" + role]
    if fault == "data":
        paths["agent-wal"] = tmp_path / "group-901/node-1/wal/directory.key"
    member = dict(
        cluster="cluster",
        voter="1",
        scope_id="local",
        stores=dict.fromkeys(paths, "new"),
    )
    live = LiveReplicaOwners()
    live.index_scope("local", paths, tmp_path, owners)
    if fault == "none":
        assert live.bind_member(member, paths, owners, tmp_path) == dict.fromkeys(
            paths, 1
        )
    else:
        with pytest.raises(ValueError):
            live.bind_member(member, paths, owners, tmp_path)


@pytest.mark.parametrize("agent_group", [None, 901])
def test_removed_member_requires_separate_retained_pair(tmp_path, agent_group):
    voters = [replica(tmp_path, i) for i in (2, 3, 4)]
    retired = replica(tmp_path, 1)

    def collect(members, copies):
        return collector.collect(
            SCOPE,
            [2, 3, 4],
            voters,
            copies,
            retired_members=members,
            agent_group=agent_group,
        )["copies"]

    with pytest.raises(ValueError, match="missing retained disk"):
        collect([1], [])
    with pytest.raises(ValueError, match="disjoint"):
        collect([2], [])
    with pytest.raises(ValueError, match="unexpected retained"):
        collect([], [retired])
    rows = collect([1], [retired])
    assert len(rows) == 24
    assert all(row["owner"].endswith("/1/1") for row in rows[-2:])
    assert all(row["ref"].startswith("retained-0/node-1/") for row in rows[-2:])


@pytest.mark.parametrize("role", ["wal", "metadata/metadata-apply-store"])
@pytest.mark.parametrize("member", ["wal.protection", "wal/index"])
def test_retained_metadata_needs_both_wal_controls(tmp_path, role, member):
    voter = replica(tmp_path, 1)
    retained = shutil.copytree(voter[1], tmp_path.resolve() / "retained")
    old = ("1", retained, "wal-old", "metadata-old")
    rows = collector.collect(SCOPE, [1], [voter], [old])["copies"]
    controls = {
        row["path"]: row
        for row in rows
        if row["format"] == "directory_manifest_artifact"
    }
    assert len(controls) == 8
    path = retained / role / member
    row = controls[str(path)]
    assert row["envelope"] == str(retained / role / "directory.key")
    assert row["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert row["recovery_profile"] == ("wal-old" if role == "wal" else "metadata-old")
    path.unlink()
    with pytest.raises(ValueError, match="WAL"):
        collector.collect(SCOPE, [1], [voter], [old])


@pytest.mark.parametrize(
    "name,kind,length",
    [
        ("checkpoint.index", "wal_checkpoint", 68),
        ("replay.index", "wal_replay", 84),
    ],
)
def test_metadata_optional_controls_are_pinned_and_required_on_disk(
    tmp_path, name, kind, length
):
    from recovery.envelope_rotation import check_voter_controls
    from recovery.retained_inventory import directory_envelope_members

    voter = replica(tmp_path, 1)
    root = voter[1]
    source = root / "wal/wal" / name
    source.write_bytes(bytes(length))
    copies = collector.collect(SCOPE, [1], [voter], [])["copies"]
    member = next(row for row in copies if row.get("kind") == kind)
    assert member["path"] == str(source)
    receipts = {
        row["ref"]: dict(
            object_id=row["owner"], wrapping_key_id=row["recovery_profile"]
        )
        for row in copies
    }

    def check():
        generations = directory_envelope_members(root)[2]
        return check_voter_controls(
            root, copies, receipts, family="metadata", generations=generations
        )

    assert member["ref"] in check()
    copies.remove(member)
    with pytest.raises(ValueError, match="differ from disk"):
        check()
    copies.append(member)
    source.write_bytes(b"x" * length)
    with pytest.raises(ValueError, match="changed"):
        check()
    source.unlink()
    with pytest.raises(ValueError, match="differ from disk"):
        check()


@pytest.mark.parametrize(
    "name",
    ["checkpoint.index", "replay.index", "replay-main.segments", "replay.segments"],
)
def test_metadata_rejects_truncated_or_plaintext_seek_controls(tmp_path, name):
    voter = replica(tmp_path, 1)
    (voter[1] / "wal/wal" / name).write_bytes(b"x")
    with pytest.raises(ValueError):
        collector.collect(SCOPE, [1], [voter], [])


@pytest.mark.parametrize("agent_group", [None, 123])
def test_catalog_register_rejects_live_retained_swap(tmp_path, agent_group):
    import json
    from recovery.quepaxa import catalog_targets

    current = replica(tmp_path, 1)
    old = replica(tmp_path / "old", 1)
    rows = {}
    for entry, use in ((current, "live"), (old, "retained")):
        for target in catalog_targets(1, SCOPE.encode().hex(), agent_group=agent_group):
            path = entry[1] / target.path / "directory.key"
            rows[str(path)] = dict(
                owner=target.owner,
                use=use,
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            )
    peers = []
    if agent_group:
        for node in (2, 3):
            peer = replica(tmp_path, node)
            peers.append(peer)
            for target in catalog_targets(
                node, SCOPE.encode().hex(), agent_group=agent_group
            ):
                path = peer[1] / target.path / "directory.key"
                rows[str(path)] = dict(
                    owner=target.owner,
                    use="live",
                    sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                )
    register = tmp_path / "register.json"
    register.write_text(json.dumps(dict(version=1, envelopes=rows)))
    pin = register, hashlib.sha256(register.read_bytes()).hexdigest()

    def check(live, retained):
        return collector.collect(
            SCOPE,
            [1, 2, 3] if agent_group else [1],
            [live, *peers],
            [retained],
            agent_group=agent_group,
            replica_envelopes_pin=pin,
        )

    assert check(current, old)
    with pytest.raises(ValueError, match="independent registration"):
        check(old, current)


@pytest.mark.parametrize("agent_group", [None, 901])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "role",
        "incarnation",
        "group",
        "node",
        "epoch",
        "split_root",
        "omitted",
        "opaque_wal",
        "opaque_pair",
        "wrong_pair_epoch",
        "data_voter",
        "detached",
    ],
)
def test_strict_control_replay_binds_metadata_pair_per_disk(
    tmp_path, agent_group, fault
):
    from recovery.envelope_rotation import check_voter_controls
    from recovery.quepaxa import catalog_targets

    voters = [replica(tmp_path, i) for i in (1, 2, 3)]
    retained = replica(tmp_path / "retained", 1)
    copies = collector.collect(
        SCOPE, [1, 2, 3], voters, [retained], agent_group=agent_group
    )["copies"]
    # Keep all envelopes and their individual controls internally consistent.
    # Only the physical pair on the retained disk changes.
    root = retained[1]
    wal = str(root / "wal") + "/"
    if fault == "omitted":
        copies = [row for row in copies if not row["path"].startswith(wal)]
    for row in copies:
        if row["path"].startswith(str(root) + "/"):
            if fault == "wrong_pair_epoch":
                row["owner"] = row["owner"][:-3] + "2/1"
            if fault == "opaque_pair":
                row["owner"] = "opaque"
            if fault in ("data_voter", "detached"):
                for field in ("path", "envelope"):
                    if field not in row:
                        continue
                    if fault == "data_voter":
                        row[field] = row[field].replace(
                            str(root), str(tmp_path / "group-7/node-1")
                        )
                    else:
                        row[field] = (
                            row[field]
                            .replace(wal, str(root / "saved-log") + "/")
                            .replace("metadata/metadata-apply-store/", "saved-state/")
                        )
        if not row["path"].startswith(wal):
            continue
        if fault == "role":
            row["owner"] = row["owner"].replace("quepaxa-wal/", "quepaxa-metadata/")
        elif fault == "incarnation":
            row["owner"] = row["owner"].replace(SCOPE.encode().hex(), "61" * 32)
        elif fault == "group":
            row["owner"] = catalog_targets(1, SCOPE.encode().hex(), agent_group=902)[
                0
            ].owner
        elif fault == "node":
            row["owner"] = row["owner"][:-1] + "2"
        elif fault == "epoch":
            row["owner"] = row["owner"][:-3] + "2/1"
        elif fault == "opaque_wal":
            row["owner"] = "opaque"
        elif fault == "split_root":
            for field in ("path", "envelope"):
                if field in row:
                    row[field] = row[field].replace(
                        wal, str(tmp_path / "other" / "wal") + "/"
                    )
    receipts = {
        row["ref"]: dict(
            object_id=row["owner"], wrapping_key_id=row["recovery_profile"]
        )
        for row in copies
    }

    def check():
        return check_voter_controls(tmp_path, copies, receipts, family="metadata")

    if fault in (None, "detached"):
        assert len(check()) == 16
    else:
        with pytest.raises(ValueError):
            check()


@pytest.mark.parametrize(
    "fault", [None, "swap", "omit", "pending", "other", "zero", "agent"]
)
def test_catalog_rebuild_requires_approved_live_generation(tmp_path, fault):
    voters = [replica(tmp_path, n) for n in (1, 2, 3)]
    old = replica(tmp_path / "previous", 3)
    expected = "cd" * 16
    for _, root, *_ in voters:
        (root / "quepaxa-generation.v1").write_text(expected)
    if fault == "swap":
        old, voters[2] = voters[2], old
    elif fault == "pending":
        (voters[0][1] / "quepaxa-generation.pending").write_text(expected)
    elif fault == "other":
        (voters[1][1] / "quepaxa-generation.v1").write_text("de" * 16)
    elif fault == "zero":
        (old[1] / "quepaxa-generation.v1").write_text("00" * 16)

    def collect():
        return collector.collect(
            SCOPE,
            [1, 2, 3],
            voters,
            [old],
            voter_generation=None if fault == "omit" else expected,
            agent_group=91 if fault == "agent" else None,
        )

    if fault:
        with pytest.raises(ValueError, match="generation"):
            collect()
    else:
        assert (
            len(
                [row for row in collect()["copies"] if row["format"] == "directory_key"]
            )
            == 8
        )
