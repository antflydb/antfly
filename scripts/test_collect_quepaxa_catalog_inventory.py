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


def selected_voters(tmp_path, *, installed=False):
    from fixtures.quepaxa_catalog import selected_catalog

    roster = [1, 2, 3, 4, 5] if installed else [1, 2, 3]
    generation = "de" * 16 if installed else None
    voters = [replica(tmp_path, n) for n in roster]
    package, report = selected_catalog(
        voters[1][1],
        2,
        roster,
        "snapshot-key",
        installed=installed,
        voter_generation=generation,
    )
    if generation:
        for _, root, *_ in voters:
            (root / "quepaxa-generation.v1").write_text(generation)
    return voters, package, report


def collect_selected(voters, report, **options):
    return collector.collect(
        SCOPE,
        report["catalog_voters"],
        voters,
        voter_generation=report["voter_generation"],
        **options,
    )


def verify_selected(tmp_path, row, report):
    from pathlib import Path
    import time
    from recovery.quepaxa_compaction import verify_compaction

    keyring = tmp_path.resolve() / "catalog-keyring"
    keyring.write_bytes(b"offline test authority")
    source = Path(row["path"])
    checked = []

    def native(command, seconds):
        assert 0 < seconds <= 60
        assert command[1:4] == [
            "storage",
            "verify-quepaxa-compaction",
            source.parents[2],
        ]
        assert command[4] == SCOPE.encode().hex()
        flags = dict(zip(command[8::2], command[9::2], strict=True))
        assert flags["--catalog-node"] == "2"
        assert flags["--catalog-keyring"] == str(keyring)
        assert flags["--catalog-voters"] in ("1,2,3", "1,2,3,4,5")
        assert (
            flags.get("--voter-generation")
            == row["quepaxa_generation"]["voter_generation"]
        )
        assert int(flags["--max-input-bytes"]) == 1048576
        return report

    result = verify_compaction(
        row,
        "antfly",
        source,
        checked,
        time.monotonic() + 60,
        native,
        1048576,
        catalog_keyring=keyring,
    )
    assert source in dict(checked) and keyring in dict(checked)
    return {**row, **result}


@pytest.mark.parametrize("installed", [False, True])
def test_selected_catalog_reconciles_snapshot_separately_from_live_keys(
    tmp_path, installed
):
    from recovery.evidence import voter_snapshot_keys
    from recovery.envelope_rotation import check_voter_controls
    from recovery.key_dependency import quepaxa_transfer

    voters, package, report = selected_voters(tmp_path, installed=installed)
    default = collect_selected(voters, report)
    (original,) = [r for r in default["copies"] if "quepaxa_generation" in r]
    assert original["catalog_recovery_profile"] == "metadata-new"
    copies = collect_selected(
        voters, report, catalog_snapshot_profiles=[(voters[1][1], "snapshot-only")]
    )["copies"]
    (row,) = [r for r in copies if "quepaxa_generation" in r]
    assert row == dict(original, catalog_recovery_profile="snapshot-only")
    assert row["recovery_profile"] == "wal-new"
    assert row["path"] == str(package.parent / "wal/directory.key")
    assert (
        row["quepaxa_package_sha256"]
        == hashlib.sha256(package.read_bytes()).hexdigest()
    )
    pin = row["quepaxa_generation"]
    assert pin["catalog_install"] is installed
    assert pin["catalog_voters"] == report["catalog_voters"]
    assert pin["catalog_node"] == 2
    assert pin["cut_index"] == (19 if installed else 23)
    assert pin["snapshot_index"] == 19
    assert "transfer_scope" not in pin and "install_tag" not in pin
    result = verify_selected(tmp_path, row, report)
    assert voter_snapshot_keys(result) == {"catalog_snapshot": "snapshot-key"}
    dependencies, ciphers = quepaxa_transfer(result)
    assert ciphers == {"catalog_snapshot": {"aes256-gcm"}}
    assert dependencies["catalog_snapshot"].role == "raft_snapshot"
    receipts = {
        r["ref"]: dict(object_id=r["owner"], wrapping_key_id=r["recovery_profile"])
        for r in copies
    }
    assert len(
        check_voter_controls(tmp_path, copies, receipts, family="metadata")
    ) == 4 * len(voters)


def test_retained_catalog_uses_its_original_roster_and_generation(tmp_path):
    from fixtures.quepaxa_catalog import selected_catalog

    voters = [replica(tmp_path, n) for n in (1, 2, 3)]
    old = replica(tmp_path / "retained", 2)
    roster = [1, 2, 3, 4, 5]
    _, report = selected_catalog(
        old[1], 2, roster, "snapshot-key", installed=True, voter_generation="de" * 16
    )
    manifest = collector.collect(
        SCOPE,
        [1, 2, 3],
        voters,
        [old],
        retained_catalog_voters=[(old[1], roster)],
        catalog_snapshot_profiles=[(old[1], "archived-ring")],
    )
    (row,) = [r for r in manifest["copies"] if "quepaxa_generation" in r]
    assert row["catalog_recovery_profile"] == "archived-ring"
    assert row["quepaxa_generation"]["catalog_voters"] == roster
    assert row["quepaxa_generation"]["voter_generation"] == "de" * 16
    verify_selected(tmp_path, row, report)
    with pytest.raises(ValueError, match="identity"):
        verify_selected(tmp_path, row, dict(report, catalog_voters=[1, 2, 3]))


@pytest.mark.parametrize(
    "fault",
    [
        "profile_unused",
        "profile_duplicate",
        "profile_blank",
        "live_roster_override",
        "agent",
        "bad_selector",
        "original_wal",
        "old_generation",
        "name_collision",
        "pending_wal",
        "pending_transfer",
        "pending_rewrap",
        "missing_snapshot",
        "plaintext",
        "data_package",
        "copied_wal",
    ],
)
def test_catalog_collection_rejects_uncovered_recovery_roots(tmp_path, fault):
    from recovery.quepaxa_journals import SELECTOR_NAME

    voters, package, report = selected_voters(tmp_path)
    root = voters[1][1]
    options = {}
    if fault == "profile_unused":
        options.update(catalog_snapshot_profiles=[(voters[0][1], "other")])
    elif fault == "profile_duplicate":
        options.update(catalog_snapshot_profiles=[(root, "old"), (root, "new")])
    elif fault == "profile_blank":
        options.update(catalog_snapshot_profiles=[(root, "  ")])
    elif fault == "live_roster_override":
        options.update(retained_catalog_voters=[(root, [1, 2, 3])])
    elif fault == "agent":
        options.update(agent_group=91)
    elif fault == "bad_selector":
        (root / SELECTOR_NAME).write_bytes(bytes(132))
    elif fault == "original_wal":
        (root / "wal").mkdir()
    elif fault == "old_generation":
        (root / ("quepaxa-wal-" + "99" * 16)).mkdir()
    elif fault == "name_collision":
        (root / "quepaxa-wal-temporary").mkdir()
    elif fault == "pending_wal":
        (root / (SELECTOR_NAME + ".partial")).touch()
    elif fault in ("pending_transfer", "pending_rewrap"):
        suffix = ".partial" if fault == "pending_transfer" else ".rewrap"
        package.with_name(package.name + suffix).touch()
    elif fault == "missing_snapshot":
        package.unlink()
    elif fault == "plaintext":
        package.write_bytes(b"plaintext" * 30)
    elif fault == "data_package":
        package.write_bytes(b"AFQASNP4" + bytes(250))
    elif fault == "copied_wal":
        from blake3 import blake3

        raw = b"QWG3" + (root / SELECTOR_NAME).read_bytes()[4:100]
        (root / SELECTOR_NAME).write_bytes(raw + blake3(raw).digest())
    with pytest.raises((OSError, ValueError)):
        collect_selected(voters, report, **options)


@pytest.mark.parametrize(
    "fault",
    [
        "node",
        "different_scope",
        "generation",
        "voter_generation",
        "roster",
        "selector",
        "kind",
        "package",
        "disk",
        "cut",
        "size",
        "index",
        "image",
        "signature",
        "role",
        "key",
        "scope",
        "descriptor",
        "changed",
        "data_transfer",
        "unknown_field",
        "missing_authority",
    ],
)
def test_selected_catalog_requires_exact_native_snapshot_proof(tmp_path, fault):
    from recovery.evidence import voter_snapshot_keys
    from recovery.retained_inventory import inventory
    import json

    voters, package, report = selected_voters(tmp_path, installed=True)
    manifest = collect_selected(voters, report)
    (row,) = [r for r in manifest["copies"] if "quepaxa_generation" in r]
    pin = row["quepaxa_generation"]
    receipt = report["catalog_snapshot"]
    if fault == "node":
        pin["catalog_node"] = 1
    elif fault == "different_scope":
        pin["catalog_owner"] = pin["catalog_owner"].replace(
            SCOPE.encode().hex(), ("cd" * 16).encode().hex()
        )
    elif fault == "generation":
        pin["id"] = "ee" * 16
    elif fault == "voter_generation":
        pin["voter_generation"] = None
    elif fault == "roster":
        pin["catalog_voters"] = [1, 2, 4, 3, 5]
    elif fault == "selector":
        pin["selector_sha256"] = "dd" * 32
    elif fault == "kind":
        pin["catalog_install"] = False
    elif fault == "package":
        row["quepaxa_package_sha256"] = "df" * 32
    elif fault == "disk":
        package.write_bytes(package.read_bytes() + b"interrupted")
    elif fault == "cut":
        report["snapshot_hash"] = "aa" * 32
    elif fault == "size":
        receipt["size_bytes"] += 1
    elif fault == "index":
        receipt["index"] = True
    elif fault == "image":
        receipt["sha256"] = "ba" * 32
    elif fault == "signature":
        receipt["owner"] += "-foreign"
    elif fault == "role":
        receipt["key_dependency"]["role"] = "directory"
    elif fault == "key":
        receipt["wrapping_key_id"] = "unrelated"
    elif fault == "scope":
        pin["transfer_scope"] = SCOPE
    elif fault == "descriptor":
        receipt["key_dependency"]["member"] = "12" * 32
    elif fault == "changed":
        receipt["changed"] = True
    elif fault == "data_transfer":
        row["quepaxa_transfer"] = {}
    elif fault == "unknown_field":
        receipt["transfer"] = {}
    elif fault == "missing_authority":
        del row["catalog_recovery_profile"]
    with pytest.raises(ValueError):
        inventory(json.dumps(manifest))
        voter_snapshot_keys(verify_selected(tmp_path, row, report))


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "wrong_node",
        "wrong_roster",
        "wrong_incarnation",
        "wrong_generation",
        "old_key",
        "wrong_group",
        "data_role",
        "data_scope",
        "missing_id",
        "duplicate",
        "missing_key",
    ],
)
def test_restart_binds_selected_catalog_to_approved_membership_and_keys(
    tmp_path, fault
):
    from recovery.rolling import (
        _restart_dependencies,
        check_rolling_recovery,
        digest,
        timestamp,
    )
    from recovery.evidence import voter_key_index
    from recovery.retained_dependencies import local_dependencies
    from recovery.quepaxa import CATALOG_GROUP, catalog_snapshot_owner

    voters, package, report = selected_voters(tmp_path)
    copies = collect_selected(voters, report)["copies"]
    (row,) = [r for r in copies if "quepaxa_generation" in r]
    verified = verify_selected(tmp_path, row, report)
    labels = ["2", "1", "3"]
    groups = {str(CATALOG_GROUP): dict(voters=labels, quorum=2)}
    pin = dict(
        order=labels,
        membership_format="catalog-groups-v1",
        membership_sha256=digest([SCOPE, groups]),
        groups=groups,
        initial_processes={n: "proc-" + n for n in labels},
        keyrings={n: ["wal-new"] for n in labels},
    )
    pin["keyrings"]["2"].append("snapshot-key")
    planned = {
        (SCOPE, n): dict(
            cluster=SCOPE,
            voter=n,
            rollout="rotation",
            scope_id=n,
            stores={n: "wal-new"},
        )
        for n in labels
    }
    audited = {
        n: {
            n: dict(
                object_id="store-" + n,
                expected_sha256="ef" * 32,
                wrapping_key_id="wal-new",
                **(verified if n == "2" else {}),
            )
        }
        for n in labels
    }
    dependencies = local_dependencies(audited["2"]["2"], False)
    assert dependencies[0] == {"wal-new", "snapshot-key"}
    index = voter_key_index({SCOPE: pin}, planned, audited)
    (use,) = index["snapshot-key"]
    assert use["transfer_role"] == "catalog_snapshot"
    assert "transfer_scope" not in use
    if fault == "wrong_node":
        use["catalog_node"] = 1
    elif fault == "wrong_roster":
        use["catalog_voters"] = [1, 2, 3, 4, 5]
    elif fault == "wrong_incarnation":
        use["catalog_owner"] = catalog_snapshot_owner(("12" * 16).encode().hex())
    elif fault == "wrong_generation":
        use["voter_generation"] = "ab" * 16
    elif fault == "wrong_group":
        use["group"] = 4
    elif fault == "data_role":
        use["transfer_role"] = "primary"
    elif fault == "data_scope":
        use["transfer_scope"] = SCOPE
    elif fault == "missing_id":
        use["generation_id"] = None
        use["selector_sha256"] = None
    elif fault == "duplicate":
        index["snapshot-key"].append(use.copy())
    elif fault == "missing_key":
        pin["keyrings"]["2"].remove("snapshot-key")

    def check():
        step = check_rolling_recovery(
            {SCOPE: pin},
            {},
            planned,
            {},
            {n: ({}, dict(completed_at="2026-01-01T00:00:00Z")) for n in labels},
            ["snapshot-key" if fault == "old_key" else "old"],
            timestamp("2026-01-01T00:03:00Z"),
            key_index=index,
            audited_stores={key: row["stores"] for key, row in planned.items()},
            quepaxa_catalogs={SCOPE: set(labels)},
            catalog_generations={SCOPE: ""},
            progress=True,
        )["steps"][SCOPE]
        _restart_dependencies(step, pin, SCOPE, index)
        return step

    if fault:
        with pytest.raises(ValueError):
            check()
    else:
        step = check()
        assert step["voter"] == "2"
        assert step["required_keys"] == ["snapshot-key", "wal-new"]


@pytest.mark.parametrize("selected", [False, True])
@pytest.mark.parametrize(
    "fault", [None, "marker", "pending", "window", "other_voter", "rotation"]
)
def test_mounted_catalog_keeps_live_and_rebuilt_voter_authority(
    tmp_path, selected, fault
):
    from recovery.snapshots import SnapshotPaths
    from recovery.retained_inventory import directory_envelope_members
    from recovery.retirement import catalog_generation
    from recovery.voter_rotation import RotatedMetadata
    from types import SimpleNamespace

    if selected:
        voters, package, report = selected_voters(tmp_path, installed=True)
    else:
        voters = [replica(tmp_path, n) for n in (1, 2, 3)]
        for _, root, *_ in voters:
            (root / "quepaxa-generation.v1").write_text("de" * 16)
        report = dict(catalog_voters=[1, 2, 3], voter_generation="de" * 16)
    root = voters[1][1]
    rows = [
        r
        for r in collect_selected(voters, report)["copies"]
        if r["format"] == "directory_key" and r["owner"].endswith("/2")
    ]
    assert len(rows) == 2
    mounted = SnapshotPaths()
    audited = {}
    owners = {}
    for row in rows:
        ref = row["ref"]
        audit = (
            verify_selected(tmp_path, row, report)
            if "quepaxa_generation" in row
            else row
        )
        audited[ref] = audit
        owners[ref] = row["owner"]
        mounted.register(tmp_path, row, audit)
    member = dict(voter="2", stores={ref: "successor" for ref in owners})
    scan = SimpleNamespace(rotated_voters={}, directory_owners=owners)
    assert catalog_generation(member, scan, audited) == "de" * 16
    if fault == "rotation":
        scan.rotated_voters["metadata", 2] = RotatedMetadata(
            frozenset(), {}, "ab" * 32, root, (1, 2), "cd" * 32, "12" * 16
        )
        with pytest.raises(ValueError, match="rotation"):
            catalog_generation(member, scan, audited)
        return
    if fault == "marker":
        (root / "quepaxa-generation.v1").write_text("ed" * 16)
    elif fault == "pending":
        (root / "quepaxa-generation.pending").touch()
    elif fault == "window":
        path = package.parent if selected else root
        (path / "quepaxa-rebuild.pending").write_text("ab" * 16)
    elif fault == "other_voter":
        (root / ("quepaxa-wal-" + "ad" * 16)).mkdir()

    def recheck():
        observed = directory_envelope_members(root, track_payloads=True)[2]
        for path in observed:
            mounted.check_history_member(path, path.is_dir())
        mounted.verify_generations(observed)

    if fault:
        with pytest.raises(ValueError):
            recheck()
    else:
        recheck()
        if selected:
            with pytest.raises(ValueError):
                mounted.check_history_member(root / "unregistered/directory.key", False)


def test_retained_catalog_rewrap_preserves_image_without_losing_old_key_dependency(
    tmp_path,
):
    from copy import deepcopy
    from recovery.retained_bindings import history_bindings
    from recovery.evidence import voter_snapshot_keys

    voters, package, report = selected_voters(tmp_path)
    (row,) = [
        r
        for r in collect_selected(voters, report)["copies"]
        if "quepaxa_generation" in r
    ]
    original = verify_selected(tmp_path, row, report)
    first = dict(history_bindings(row, original))
    old_package = row["quepaxa_package_sha256"]
    replacement = deepcopy(report)
    snapshot = replacement["catalog_snapshot"]
    snapshot["wrapping_key_id"] = snapshot["key_dependency"]["key_reference"] = (
        "replacement"
    )
    package.write_bytes(package.read_bytes()[:-1] + b"!")
    snapshot["sha256"] = hashlib.sha256(package.read_bytes()).hexdigest()
    current = dict(row, quepaxa_package_sha256=snapshot["sha256"])
    verified = verify_selected(tmp_path, current, replacement)
    second = dict(history_bindings(current, verified))
    assert old_package in first and old_package not in second
    assert snapshot["sha256"] in second and snapshot["sha256"] not in first
    assert voter_snapshot_keys(original) == {"catalog_snapshot": "snapshot-key"}
    assert voter_snapshot_keys(verified) == {"catalog_snapshot": "replacement"}
    selector = ("quepaxa_selector", current["quepaxa_generation"]["selector_sha256"])
    assert first[selector] == second[selector]
    verified["quepaxa_catalog_snapshot"]["ciphertext_digest"] = "9b" * 32
    assert first[selector] != dict(history_bindings(current, verified))[selector]
