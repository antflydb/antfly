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
from pathlib import Path
import shutil

import pytest

import collect_raft_snapshot_inventory as raft
import collect_quepaxa_data_inventory as quepaxa
from test_collect_raft_snapshot_inventory import enrolled_voter
from test_collect_quepaxa_data_inventory import replica, SCOPE, SHARDS


@pytest.fixture(params=["raft", "quepaxa"])
def voter(request, tmp_path):
    backend = request.param
    if backend == "raft":
        live = enrolled_voter(tmp_path)
        group = live[0].parent

        def collect(register=None):
            return raft.collect(
                [live],
                tables=[(live[0], "table")],
                members=[4] if register else None,
                replica_envelopes_pin=register,
            )
    else:
        live = replica(tmp_path, 4)
        group = live[1] / "group-12"

        def collect(register=None):
            return quepaxa.collect(
                SCOPE, [4], SHARDS, [live], replica_envelopes_pin=register
            )

    return backend, group, collect


def history(group):
    frozen = group / ("table-db.frozen-import-" + "ac" * 32)
    imported = shutil.copytree(group / "table-db", frozen)
    imported.with_name(imported.name + ".enrolled").touch()
    image = group / (frozen.name + ".generation-images") / ("bd" * 32)
    archive = group / "table-db" / ("frozen-archive-" + "ab" * 32)
    for path in (image, archive):
        path.mkdir(parents=True)
        (path / "manifest.bin").write_bytes(b"sealed")
        (path / "directory.key").write_bytes(path.name.encode())
    (image / "generation-image.json").touch()
    for path in (image, archive, frozen):
        path.with_name(path.name + ".lease").touch()
    return imported, image, archive


def test_history_inherits_physical_owner_and_profile(voter):
    backend, group, collect = voter
    primary = next(
        row["owner"]
        for row in collect()["copies"]
        if Path(row["path"]).parent == group / "table-db"
    )
    frozen, image, archive = history(group)
    prefix = f"antfly/{backend}/".encode()
    expected = hashlib.sha256(
        prefix + b"frozen-primary/v1\0" + primary.encode()
    ).hexdigest()
    journal = hashlib.sha256(
        prefix + b"change-journal/v1\0" + expected.encode()
    ).hexdigest()
    rows = collect()["copies"]
    assert len({row["ref"] for row in rows}) == len(rows)
    by_path = {Path(row["path"]): row for row in rows}
    for path in (image, archive, frozen, frozen / "change_journal"):
        envelope = path / "directory.key"
        row = by_path[envelope]
        assert row["owner"] == (journal if path.name == "change_journal" else expected)
        assert row["recovery_profile"] == "table"
        assert row["sha256"] == hashlib.sha256(envelope.read_bytes()).hexdigest()
        assert ("secondary_index_version" in row) == (path.name != "change_journal")
    assert by_path[frozen / "change_journal" / "wal/index"]["owner"] == journal
    for path in ("wal.protection", "wal/index"):
        assert by_path[frozen / path]["owner"] == expected
        assert by_path[frozen / path]["envelope"] == str(frozen / "directory.key")
        assert image / path not in by_path and archive / path not in by_path


@pytest.mark.parametrize(
    "missing",
    [
        "marker",
        "journal",
        "image",
        "seal",
        "archive",
        "manifest",
        "wal",
        "row_wal",
        "row_marker",
    ],
)
def test_incomplete_frozen_cut_blocks_collection(voter, missing):
    _, group, collect = voter
    frozen, image, archive = history(group)
    path = {
        "marker": frozen.with_name(frozen.name + ".enrolled"),
        "journal": frozen / "change_journal/directory.key",
        "image": image / "directory.key",
        "seal": image / "generation-image.json",
        "archive": archive / "directory.key",
        "manifest": archive / "manifest.bin",
        "wal": frozen / "change_journal/wal.protection",
        "row_wal": frozen / "wal/index",
        "row_marker": frozen / "wal.protection",
    }[missing]
    path.unlink()
    with pytest.raises(ValueError):
        collect()


@pytest.mark.parametrize("change", ["late_import", "replaced_image"])
def test_recheck_retained_generation_after_index_scan(voter, monkeypatch, change):
    from collect_vector_inventory import ReplicaIndexes

    _, group, collect = voter
    if change == "replaced_image":
        _, image, _ = history(group)
    original = ReplicaIndexes.extend

    def mutate(*args, **kwargs):
        original(*args, **kwargs)
        if change == "late_import":
            history(group)
        else:
            seal = image / "generation-image.json"
            replacement = group / "replacement"
            replacement.write_bytes(seal.read_bytes())
            replacement.replace(seal)

    monkeypatch.setattr(ReplicaIndexes, "extend", mutate)
    with pytest.raises(ValueError, match="changed during collection"):
        collect()


@pytest.mark.parametrize("frozen", [False, True])
def test_staged_pair_keeps_its_physical_journal(voter, frozen):
    _, group, collect = voter
    source = history(group)[0] if frozen else group / "table-db"
    staged = shutil.copytree(
        source, source.with_name(source.name + ".restore-stage-1-a")
    )
    rows = {Path(row["path"]): row for row in collect()["copies"]}
    for relative in (
        "directory.key",
        "wal.protection",
        "wal/index",
        "change_journal/directory.key",
        "change_journal/wal/index",
    ):
        assert rows[staged / relative]["owner"] == rows[source / relative]["owner"]
        assert rows[staged / relative]["ref"] != rows[source / relative]["ref"]
    assert rows[staged / "wal/index"]["envelope"] == str(staged / "directory.key")
    assert rows[staged / "change_journal/wal/index"]["envelope"] == str(
        staged / "change_journal/directory.key"
    )
    (staged / "change_journal/directory.key").unlink()
    with pytest.raises(ValueError):
        collect()


def test_envelope_register_distinguishes_staged_table_pair_from_live(voter, tmp_path):
    from recovery.replica_envelopes import EnvelopeRegister

    _, group, collect = voter
    source = group / "table-db"
    # The staged exchange has identical owners and envelope bytes to the live pair.
    entries = {
        row["path"]: dict(use="live", owner=row["owner"], sha256=row["sha256"])
        for row in collect()["copies"]
        if row["format"] == "directory_key"
    }
    staged = shutil.copytree(source, group / "table-db.restore-stage-1-a")
    paths = [staged / "directory.key", staged / "change_journal/directory.key"]
    for path in paths:
        live = entries[str(source / path.relative_to(staged))]
        entries[str(path)] = dict(live, use="retained")

    def register():
        file = tmp_path / "register.json"
        raw = json.dumps(dict(version=1, envelopes=entries)).encode()
        file.write_bytes(raw)
        return file, hashlib.sha256(raw).hexdigest()

    pin = register()
    copies = collect(pin)["copies"]
    retained = [row["ref"] for row in copies if Path(row["path"]) in paths]
    assert len(retained) == 2
    EnvelopeRegister.load(pin).audit(
        copies,
        dict(id="disk", inventory=tmp_path / "inventory.json"),
        dict(retained_directories=dict(disk=retained)),
    )
    for path in paths:
        entries[str(path)]["use"] = "live"
        with pytest.raises(ValueError, match="independent registration"):
            collect(register())
        entries[str(path)]["use"] = "retained"


@pytest.mark.parametrize("stage", [False, True])
def test_retirement_requires_mutable_history_wal_under_its_own_envelope(voter, stage):
    from recovery.envelope_rotation import check_voter_controls
    from recovery.retained_inventory import directory_envelope_members

    _, group, collect = voter
    frozen, image, archive = history(group)
    primary = (
        shutil.copytree(frozen, frozen.with_name(frozen.name + ".restore-stage-1-a"))
        if stage
        else frozen
    )
    (primary / "wal/checkpoint.index").write_bytes(b"c" * 68)
    copies = collect()["copies"]
    receipts = {
        row["ref"]: dict(object_id="ab" * 16, wrapping_key_id="held") for row in copies
    }
    generations = directory_envelope_members(group.parent)[2]

    def audit(mounted):
        return check_voter_controls(
            group, copies, receipts, family="primary", generations=mounted
        )

    refs = audit(None)
    assert refs == audit(generations)
    rows = {Path(row["path"]): row for row in copies if row["ref"] in refs}
    assert not any(
        path.is_relative_to(root) for root in (archive, image) for path in rows
    )
    checkpoint = rows[primary / "wal/checkpoint.index"]
    copies.remove(checkpoint)
    with pytest.raises(ValueError, match="controls differ from disk"):
        audit(generations)
    copies.append(checkpoint)
    head = rows[primary / "wal/index"]
    head["envelope"] = str(group / "table-db/directory.key")
    with pytest.raises(ValueError, match="differs from approved store"):
        audit(None)
    copies.remove(head)
    with pytest.raises(ValueError, match="missing voter WAL control"):
        audit(None)


@pytest.mark.parametrize("suffix", ["", "01", "-1", "18446744073709551616", "1.tmp"])
def test_invalid_split_shadow_cannot_inherit_table_key(tmp_path, suffix):
    from recovery.evidence import enrollment_envelopes
    from recovery.index_controls import secondary_envelopes

    index = tmp_path / "table-db" / f".shadow-{suffix}" / "indexes/dense"
    with pytest.raises(ValueError, match="invalid split shadow"):
        enrollment_envelopes(index / "wal.protection")
    with pytest.raises(ValueError, match="invalid split shadow"):
        secondary_envelopes(index / "leann.replica")


def test_frozen_restart_checks_retained_split_controls(tmp_path):
    from recovery.index_controls import frozen_index_controls

    primary = tmp_path / "table-db" / ("frozen-archive-" + "ab" * 32)
    wal = primary / ".shadow-123/indexes/graph/forward/wal.protection"
    wal.parent.mkdir(parents=True)
    wal.touch()
    with pytest.raises(ValueError, match="unlisted frozen index control"):
        frozen_index_controls(
            tmp_path, {"path": str(primary / "directory.key")}, {}, set()
        )


def test_sealed_checkpoint_indexes_require_their_own_envelope(voter):
    from recovery.evidence import enrollment_envelopes
    from recovery.index_controls import index_primary, secondary_envelopes

    _, group, collect = voter
    frozen, image, archive = history(group)
    for primary in (frozen, image, archive):
        (primary / "index_repair.checkpoint").write_bytes(b"repair")
    rows = {Path(row["path"]): row for row in collect()["copies"]}
    for primary in (frozen, image, archive):
        key = primary / "directory.key"
        repair = primary / "index_repair.checkpoint"
        lane = primary / "indexes/graph/forward"
        assert rows[repair]["envelope"] == str(key)
        assert rows[repair]["owner"] == rows[key]["owner"]
        assert enrollment_envelopes(lane / "wal.protection") == (key,)
        assert secondary_envelopes(lane / "manifest.bin") == (key,)
        assert secondary_envelopes(repair) == (key,)
        for suffix in ("0", "18446744073709551615"):
            shadow = primary / f".shadow-{suffix}"
            graph = shadow / "indexes/dense"
            assert enrollment_envelopes(graph / "wal.protection") == (key,)
            assert secondary_envelopes(graph / "leann.replica") == (key,)
            assert secondary_envelopes(graph / "leann.store") == (key,)
            assert secondary_envelopes(shadow / "vector-blocks/CURRENT") == (key,)
            assert secondary_envelopes(
                shadow / "source-vectors/block-2-4.afvb.tmp-1"
            ) == (key,)
        # Omitting the coverage declaration cannot hide a physical root.
        assert index_primary({"format": "directory_key"}, key) == primary


@pytest.mark.parametrize(
    "change",
    [
        "complete",
        "omit",
        "missing_audit",
        "wrong_digest",
        "old_report",
        "other_disk",
        "repeated_path",
        "detached",
    ],
)
def test_primary_audit_reconciles_all_sibling_cuts_across_scopes(voter, change):
    import verify_key_retirement_evidence as fleet
    from recovery.retained_inventory import table_sibling_snapshot

    _, group, _ = voter
    table = group / "table-db"
    frozen, image, _ = history(group)
    staged = shutil.copytree(table, group / "table-db.restore-stage-1-a")
    digest, _ = table_sibling_snapshot(table)
    targets = ["earlier"]
    reports = {}
    results = {}

    def scope(name, roots):
        scan = fleet.FleetEvidence(targets)
        entry = dict(audit=fleet.LOCAL, inventory=group / f"{name}.json")
        report = dict(
            copies=[],
            status=fleet.CLEAR,
            directory_envelope_coverage=[
                dict(path=str(root), status="verified") for root in roots
            ],
        )
        results[name] = dict(status=fleet.CLEAR)
        reports[name] = entry, report, scan
        return report, scan

    primary, _ = scope("primary", [table])
    if change != "old_report":
        primary["directory_envelope_coverage"][0]["table_siblings_sha256"] = digest
    roots = [frozen, image, staged]
    report, scan = scope(
        "history", roots if change != "missing_audit" else [frozen, staged]
    )
    for root in roots:
        for path in root.rglob("directory.key"):
            if root == image and change == "omit":
                continue
            ref = str(path.relative_to(group))
            scan.directory_paths[ref] = ref
            if root == image and change == "other_disk":
                scan.directory_paths[ref] = "elsewhere/" + ref
            value = hashlib.sha256(path.read_bytes()).hexdigest()
            if root == image and change == "wrong_digest":
                value = "a" * 64
            report["copies"].append(
                dict(
                    ref=ref,
                    format="directory_key",
                    status="verified_other_key",
                    expected_sha256=value,
                )
            )
    if change in ("repeated_path", "detached"):
        other = image if change == "repeated_path" else group / "elsewhere" / image.name
        extra, peer = scope("peer", [other])
        peer.directory_paths["same"] = str(other / "directory.key")
        extra["copies"].append(
            dict(
                ref="same",
                format="directory_key",
                status="verified_other_key",
                expected_sha256="e" * 64,
            )
        )
    scan.matches.append(("earlier", dict(ref="still-required")))
    verdict = fleet.fleet_status(targets, reports, results)
    valid = change in ("complete", "detached")
    assert ("primary" in verdict["unverified_scopes"]) == (not valid)
    assert verdict["keys"][0]["status"] == (
        fleet.DEPENDENCY if valid else fleet.UNVERIFIED
    )
    assert verdict["keys"][0]["dependencies"] == [
        dict(scope_id="history", ref="still-required")
    ]


@pytest.mark.parametrize(
    "change", ["add", "replace", "delete", "orphan", "link", "no_pin"]
)
def test_sibling_observations_survive_until_local_audit_finishes(voter, change):
    from recovery.retained_inventory import (
        directory_envelope_members,
        table_sibling_snapshot,
    )
    from verify_retained_backup_keys import reconcile_directory_envelopes

    _, group, _ = voter
    table = group / "table-db"
    frozen, image, _ = history(group)
    snapshot = directory_envelope_members(table)
    siblings = table_sibling_snapshot(table)
    if change == "add":
        shutil.copytree(frozen, group / "table-db.restore-stage-a-b")
    elif change == "replace":
        (image / "directory.key").write_bytes(b"replacement")
    elif change == "delete":
        (frozen / "change_journal/directory.key").unlink()
    elif change == "orphan":
        shutil.rmtree(frozen)
    elif change == "link":
        (group / "table-db.restore-stage-a-b").symlink_to(frozen)
    (coverage,) = reconcile_directory_envelopes(
        {table: snapshot},
        [],
        [],
        group,
        siblings={} if change == "no_pin" else {table: siblings},
    )
    assert coverage["reason"] == "directory_envelope_contents_changed"
    if change in ("orphan", "delete", "link"):
        with pytest.raises(ValueError):
            table_sibling_snapshot(table)


def test_decoder_envelope_needs_its_own_audit(voter):
    from recovery.retained_inventory import table_sibling_snapshot

    _, group, collect = voter
    table = group / "table-db"
    empty, _ = table_sibling_snapshot(table)
    scope = bytes(range(32))
    decoder = group / f"table-db.restore-source-{scope.hex()}"
    decoder.mkdir()
    active = decoder / "restore-source.scope"
    released = decoder / "restore-source.released"
    key = decoder / "directory.key"
    key.write_bytes(b"archived key")
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)
    active.write_bytes(scope[::-1])
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)
    active.write_bytes(scope)
    digest, generations = table_sibling_snapshot(table)
    assert digest != empty and active in generations
    with pytest.raises(ValueError):
        collect()
    key.write_bytes(b"another key")
    assert table_sibling_snapshot(table)[0] != digest
    key.unlink()
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)
    released.write_bytes(scope)
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)
    active.unlink()
    assert table_sibling_snapshot(table)[0] == empty
    key.write_bytes(b"orphan")
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)


@pytest.mark.parametrize("suffix", ["", ".materializing"])
@pytest.mark.parametrize("stale", ["progress.enc", "files"])
def test_restore_release_requires_a_marker_only_generation(tmp_path, suffix, stale):
    from recovery.retained_inventory import (
        table_sibling_snapshot,
        verify_reopened_envelopes,
    )
    from recovery.snapshots import verify_mounted_files

    group = tmp_path / "group-8"
    table = group / "table-db"
    table.mkdir(parents=True)
    primary = table / "directory.key"
    primary.write_bytes(b"primary")
    digest = hashlib.sha256(primary.read_bytes()).hexdigest()
    scope = bytes(range(32))
    source = group / f"table-db.restore-source-{scope.hex()}{suffix}"
    source.mkdir()
    (source / "restore-source.released").write_bytes(scope)

    def mounted(root):
        return verify_mounted_files({root: "restore"}, {"restore"}, {primary: digest})

    checks = (
        lambda: table_sibling_snapshot(table),
        lambda: verify_reopened_envelopes(group, {primary: ("primary", digest)}, {}),
        lambda: mounted(group),
        lambda: mounted(table),
    )
    for check in checks:
        check()
    if stale == "files":
        (source / stale).mkdir()
        (source / stale / "part").write_bytes(b"retained data")
    else:
        (source / stale).write_bytes(b"retained progress")
    for check in checks:
        with pytest.raises(ValueError, match="released restore directory"):
            check()


def test_reopened_directory_receipts_cannot_cover_an_unfinished_spool(tmp_path):
    from recovery.retained_inventory import verify_reopened_envelopes

    table = tmp_path / "group-4" / "table-db"
    table.mkdir(parents=True)
    primary = table / "directory.key"
    primary.write_bytes(b"primary")
    pins = {primary: ("primary", hashlib.sha256(primary.read_bytes()).hexdigest())}
    work = table.parent / f"table-db.restore-source-{'ac' * 32}.materializing"
    work.mkdir()
    (work / "source.spool.key").write_bytes(b"independent transfer envelope")
    with pytest.raises(ValueError, match="unaudited restore spool"):
        verify_reopened_envelopes(table.parent, pins, pins)


def test_spool_materialization_requires_one_committed_key(voter):
    from recovery.retained_inventory import (
        table_sibling_snapshot,
        restore_spool_inventory,
    )

    _, group, _ = voter
    table = group / "table-db"
    scope = bytes(range(32))
    spool = group / f"table-db.restore-source-{scope.hex()}.materializing"
    spool.mkdir()
    key = spool / "source.spool.key"
    pending = spool / "source.spool.key.next"
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)
    key.write_bytes(b"committed")
    _, pins = table_sibling_snapshot(table)
    assert restore_spool_inventory(pins) == {table: {scope.hex(): key}}
    pending.write_bytes(b"pending")
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)
    pending.unlink()
    released = spool / "restore-source.released"
    released.write_bytes(scope)
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)
    key.unlink()
    assert not restore_spool_inventory(table_sibling_snapshot(table)[1])
    released.write_bytes(scope[::-1])
    with pytest.raises(ValueError):
        table_sibling_snapshot(table)


@pytest.fixture
def spool_row():
    scope = "a" * 64
    member = hashlib.sha256(
        b"antfly/restore-portable-decoder/v1\0" + bytes.fromhex(scope) + b"primary"
    ).hexdigest()

    def receipt(fmt, key, role, domain, owner):
        return dict(
            format=fmt,
            wrapping_key_id=key,
            envelope_cipher="aes256-gcm",
            key_dependency=dict(
                version=1,
                revision=1,
                key_version=None,
                cipher="aes256-gcm",
                member=owner,
                role=role,
                key_reference=key,
                scope=domain,
                recovery="cold_reopen_and_read",
            ),
        )

    primary = receipt(
        "directory_key",
        "current",
        "directory",
        "antfly/directory-primary-key/v1",
        "primary",
    )
    spool = receipt(
        "restore_spool_key",
        "earlier",
        "restore_spool",
        "antfly/restore/spool/key/v1",
        member,
    )
    primary["restore_spools"] = {scope: dict(spool, sha256="b" * 64)}
    return primary


def test_spool_retirement_is_independent_of_the_live_directory(spool_row):
    from recovery.retained_dependencies import local_dependencies, retained_dependencies

    assert local_dependencies(spool_row, False)[0] == {"current", "earlier"}
    uses = retained_dependencies(spool_row, False, owner="primary").components
    (spool,) = [use.manifest_record() for use in uses if use.role == "restore_spool"]
    assert spool["member"] == "a" * 64
    assert spool["envelope"] == spool_row["restore_spools"]["a" * 64]["key_dependency"]
    assert spool["recovery"] == "cold_reopen_and_read"


def _native_spools(group, row, state):
    # These are physical writer paths from restore_native_logical,
    # restore_materialization and restore_vector_spool, independent of the reader.
    scope = "a" * 64
    source = group / ("table-db.restore-source-" + scope)
    work = group / (source.name + ".materializing")
    template = row["restore_spools"].pop(scope)
    keys = {}

    def file(path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def key(root, suffix, role):
        path = root / "source.spool.key"
        slot = scope + suffix
        if not path.exists():
            file(path, role.encode())
        keys[slot] = path
        row["restore_spools"][slot] = dict(
            template,
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            wrapping_key_id=role,
            key_dependency=dict(template["key_dependency"], key_reference=role),
        )

    file(group / "table-db/directory.key", b"live")
    file(work / "native-generation.json", b"manifest")
    key(work / "legacy-manifest", ".legacy-manifest", "legacy")
    file(work / "legacy-manifest/identity.enc", bytes(80))
    for role in ("store", "change-journal"):
        part = work / "logical-inputs" / (role + ".bin")
        key(part, "." + role, role)
        file(part / "source.afb.enc", bytes(128))
        file(part / "progress", bytes(64))
    if state == "logical":
        return keys
    key(work, "", "transfer")
    file(work / "progress-vectors.enc", bytes(128))
    vectors = work / "files/.restore-vector-spool"
    if state in ("working", "linked"):
        key(vectors, ".vectors-working", "vectors")
        file(vectors / "scope.enc", bytes(40))
        file(vectors / ("a" * 64) / "body.enc", bytes(128))
    if state != "working":
        decoder = source
        suffix = ".vectors"
        if state == "staged":
            decoder = group / (source.name + ".restore-stage-0-" + scope)
            suffix = ".vectors-staged"
        file(decoder / "directory.key", b"archived")
        file(decoder / "restore-source.scope", bytes.fromhex(scope))
        file(decoder / "restore-source.native-manifest", b"manifest")
        tree = decoder / vectors.name
        if state == "linked":
            import os

            shutil.copytree(vectors, tree, copy_function=os.link)
        else:
            file(tree / "scope.enc", bytes(40))
            file(tree / ("a" * 64) / "body.enc", bytes(128))
        key(tree, suffix, "vectors")
    return keys


@pytest.mark.parametrize(
    "state", ["logical", "working", "staged", "published", "linked"]
)
@pytest.mark.parametrize("narrow", [False, True])
def test_restore_spools_follow_each_native_key_across_publication(
    tmp_path, spool_row, state, narrow
):
    from recovery.generations import current_generations
    from recovery.retained_bindings import retention_conflict
    from recovery.retained_dependencies import retained_dependencies
    from recovery.retained_inventory import (
        directory_envelope_members,
        restore_spool_inventory,
        table_sibling_snapshot,
    )
    from recovery.snapshots import (
        SnapshotPaths,
        MountedGenerations,
        check_mounts,
        verify_mounted_files,
    )

    group = tmp_path / "group-6"
    table = group / "table-db"
    root = table if narrow else group
    keys = _native_spools(group, spool_row, state)
    _, pins = table_sibling_snapshot(table)
    assert restore_spool_inventory(pins) == {table: keys}
    assert restore_spool_inventory(directory_envelope_members(group)[2]) == {
        table: keys
    }
    uses = retained_dependencies(spool_row, False, owner="primary").components
    assert {use.member for use in uses if use.role == "restore_spool"} == keys.keys()
    assert {use.key_reference for use in uses} == {
        "current",
        *(k.read_text() for k in keys.values()),
    }

    paths = SnapshotPaths()
    for path in group.rglob("directory.key"):
        item = dict(
            path=str(path),
            format="directory_key",
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            owner="primary" if path.parent == table else "archived",
        )
        if path.parent == table:
            spool_row.update(
                status="requires_key",
                expected_sha256=item["sha256"],
                object_id="b" * 32,
            )
            assert retention_conflict([item], [spool_row]) is None
        paths.register(tmp_path, item, spool_row if path.parent == table else {})
    policy = dict(directory_envelope_roots=[str(root)], repository_roots=[])
    owners = check_mounts([("local", policy, paths.paths)], {"local"})
    generations = MountedGenerations()

    def verify():
        return verify_mounted_files(
            owners, {"local"}, paths.envelopes, inventory=paths, generations=generations
        )

    assert verify()["verified_payloads"] == len(keys)
    assert current_generations(pins.items())
    generations.check()
    last = keys[next(reversed(keys))]
    last.write_bytes(b"changed after verification")
    assert not current_generations(pins.items())
    with pytest.raises(ValueError, match="changed during verification"):
        generations.check()
    generations = MountedGenerations()
    with pytest.raises(ValueError, match="differs from audit"):
        verify()


@pytest.mark.parametrize(
    "change",
    [
        "root",
        "legacy",
        "store",
        "journal",
        "payload",
        "marker",
        "unknown",
        "moved",
        "released",
    ],
)
def test_nested_spool_keys_cannot_be_lost_on_retry(tmp_path, spool_row, change):
    from recovery.retained_inventory import table_sibling_snapshot

    group = tmp_path / "group-6"
    scope = "a" * 64
    keys = _native_spools(group, spool_row, "linked")
    work = keys[scope].parent
    if change == "payload":
        keys[scope + ".store"].with_name("source.afb.enc").unlink()
    elif change == "marker":
        keys[scope + ".vectors"].with_name("scope.enc").write_bytes(bytes(39))
    elif change == "unknown":
        (work / "logical-inputs/another.bin").mkdir()
        (work / "logical-inputs/another.bin/source.spool.key").write_bytes(b"other")
    elif change == "moved":
        keys[scope + ".vectors-working"].rename(work / "source.spool.key.next")
    elif change == "released":
        (work / "restore-source.released").write_bytes(bytes.fromhex(scope))
    else:
        suffix = {
            "root": "",
            "legacy": ".legacy-manifest",
            "store": ".store",
            "journal": ".change-journal",
        }[change]
        keys[scope + suffix].unlink()
    with pytest.raises(ValueError):
        table_sibling_snapshot(group / "table-db")


def test_collector_verifies_every_slot_with_the_same_scope(
    tmp_path, spool_row, monkeypatch
):
    from types import SimpleNamespace
    import verify_retained_backup_keys as audit
    from recovery.retained_inventory import table_sibling_snapshot

    group = tmp_path / "group-6"
    table = group / "table-db"
    keys = _native_spools(group, spool_row, "working")
    pin = hashlib.sha256((table / "directory.key").read_bytes()).hexdigest()
    item = dict(
        ref="t",
        format="directory_key",
        path=str(table / "directory.key"),
        owner="primary",
        sha256=pin,
    )
    proofs = spool_row.pop("restore_spools")
    keyring = tmp_path / "ring"
    keyring.write_text("{}")
    args = SimpleNamespace(
        inventory=tmp_path / "inventory",
        retiring_keys={"change-journal"},
        antfly="fixture",
        file_keyring=None,
        archive_keyring=None,
        directory_keyring=str(keyring),
        max_input_bytes=None,
        timeout=20,
        spool_pins={table: (keys, table_sibling_snapshot(table)[1])},
    )
    seen = []
    replace = False

    def scan(command, timeout):
        if command[2] == "verify-directory-key":
            return dict(
                spool_row,
                sha256=pin,
                index_format="graph",
                required_wal_cipher="aes256-gcm",
                store_id="b" * 32,
            )
        assert command[2] == "verify-restore-spool-key"
        assert command[4:6] == ["primary", "a" * 64]
        seen.append(command[3])
        if replace:
            command[3].write_bytes(b"changed")
        (slot,) = [s for s, k in keys.items() if k == command[3]]
        return proofs[slot]

    monkeypatch.setattr(audit, "native_report", scan)
    result = audit.verify(item, args, {})
    assert result["status"] == "requires_key"
    assert set(seen) == set(keys.values()) and len(seen) == len(keys)
    assert result["restore_spools"] == proofs
    store = proofs["a" * 64 + ".store"]
    expected = store["sha256"]
    store["sha256"] = proofs["a" * 64 + ".change-journal"]["sha256"]
    assert audit.verify(item, args, {})["status"] == "unverified"
    store["sha256"] = expected
    replace = True
    assert audit.verify(item, args, {})["reason"] == "source_changed"


@pytest.mark.parametrize(
    "change",
    [
        "scope",
        "owner",
        "sha256",
        "empty",
        "role",
        "member",
        "key_version",
        "key_reference",
        "cipher",
        "recovery",
        "omitted",
        "parent",
        "bad_slot",
        "nested",
    ],
)
def test_spool_descriptor_requires_authenticated_primary_and_scope(spool_row, change):
    from recovery.key_dependency import require_descriptors
    from recovery.retained_dependencies import local_dependencies
    from verify_key_retirement_evidence import match_local_artifact

    spools = spool_row["restore_spools"]
    proof = spools["a" * 64]
    if change == "scope":
        spools["c" * 64] = spools.pop("a" * 64)
    elif change == "owner":
        spool_row["key_dependency"]["member"] = "another"
    elif change == "sha256":
        proof["sha256"] = "invalid"
    elif change == "empty":
        proof["sha256"] = hashlib.sha256(b"").hexdigest()
    elif change == "omitted":
        del proof["key_dependency"]
    elif change == "parent":
        del spool_row["key_dependency"]
    elif change == "bad_slot":
        spools["a" * 64 + ".../store.bin"] = spools.pop("a" * 64)
    elif change == "nested":
        proof["wrappers"] = [{"wrapping_key_id": "hidden"}]
    else:
        proof["key_dependency"][change] = "other"
    with pytest.raises(ValueError):
        local_dependencies(spool_row, False)
    with pytest.raises(ValueError):
        require_descriptors(spool_row)
    with pytest.raises(ValueError):
        match_local_artifact(dict(format="directory_key", owner="primary"), spool_row)


@pytest.mark.parametrize("narrow", [False, True])
def test_spool_evidence_must_match_the_physical_key(voter, narrow):
    from recovery.retained_inventory import (
        directory_envelope_members,
        table_sibling_snapshot,
    )
    from verify_retained_backup_keys import reconcile_directory_envelopes

    _, group, _ = voter
    table = group / "table-db"
    scope = "a" * 64
    spool = group / f"table-db.restore-source-{scope}.materializing"
    spool.mkdir()
    (spool / "source.spool.key").write_bytes(b"committed")
    root = table if narrow else group
    copy = dict(
        ref="primary", format="directory_key", path=str(table / "directory.key")
    )
    snapshot = directory_envelope_members(root)
    siblings = {table: table_sibling_snapshot(table)} if narrow else {}
    for spools in ({}, {scope: {"sha256": "0" * 64}}):
        (coverage,) = reconcile_directory_envelopes(
            {root: snapshot},
            [copy],
            [dict(status="verified_other_key", restore_spools=spools)],
            group,
            siblings=siblings,
        )
        assert coverage["reason"] == "incomplete_restore_spool_inventory"


@pytest.mark.parametrize("missing", ["directory.key", "source.spool.key"])
def test_restart_pins_restore_sources_until_observation(voter, missing):
    from recovery.generations import current_generations
    from recovery.restart_files import _check_table_group

    _, group, _ = voter
    scope = bytes(range(32))
    cache = group / f"table-db.restore-source-{scope.hex()}"
    cache.mkdir()
    (cache / "restore-source.scope").write_bytes(scope)
    work = cache.with_name(cache.name + ".materializing")
    work.mkdir()
    decoder = cache / "directory.key"
    spool = work / "source.spool.key"
    decoder.write_bytes(b"archived")
    spool.write_bytes(b"active")
    files = {*group.rglob("directory.key"), spool}
    observed = set()
    _check_table_group(group, files, observed)
    assert current_generations(observed)
    changed = decoder if missing == decoder.name else spool
    with pytest.raises(ValueError, match="unlisted restart decoder or spool"):
        _check_table_group(group, files - {changed}, set())
    changed.write_bytes(b"different")
    assert not current_generations(observed)


def test_restart_rechecks_nested_logical_keys_after_recovery(tmp_path, spool_row):
    from recovery.restart_files import RestartFiles

    group = tmp_path / "group-8"
    keys = _native_spools(group, spool_row, "logical")
    primary = group / "table-db/directory.key"
    item = dict(
        ref="p",
        path=str(primary),
        format="directory_key",
        owner="primary",
        sha256=hashlib.sha256(primary.read_bytes()).hexdigest(),
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=[item])))
    mount = dict(
        id="local",
        audit="retained-backup-keys",
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
    )
    use = dict(
        cluster="ring",
        voter="a",
        scope_id="local",
        ref="p",
        envelope_sha256=item["sha256"],
    )
    uses = {"live": [use]}
    for slot, proof in spool_row["restore_spools"].items():
        uses[proof["wrapping_key_id"]] = [
            dict(use, restore_scope=slot, spool_sha256=proof["sha256"])
        ]
    files = RestartFiles(tmp_path, [mount])
    files.check("ring", ["a"], uses)
    files.check("ring", ["a"], uses)
    with pytest.raises(ValueError, match="unlisted restart"):
        files.check("ring", ["a"], dict(uses, store=[]))
    keys["a" * 64 + ".store"].write_bytes(b"replaced")
    with pytest.raises(ValueError, match="differs from audit"):
        files.check("ring", ["a"], uses)


@pytest.mark.parametrize("change", ["omit", "substitute", "stale", "different_owner"])
@pytest.mark.parametrize("suffix", ["", ".change-journal", ".vectors-working"])
def test_fleet_replays_the_restore_spool_cut(tmp_path, spool_row, change, suffix):
    from recovery.index_controls import secondary_commitment
    from recovery.retained_inventory import restore_spool_commitment
    from verify_key_retirement_evidence import match_local_inventory

    root = tmp_path / "group-5/table-db"
    slot = "a" * 64 + suffix
    proofs = spool_row["restore_spools"]
    proofs[slot] = proofs.pop("a" * 64)
    item = dict(
        ref="primary",
        path=str(root / "directory.key"),
        owner="primary",
        format="directory_key",
        sha256="e" * 64,
    )
    spool_row.update(
        ref="primary",
        expected_sha256=item["sha256"],
        object_id="d" * 32,
        status="requires_key",
    )
    copies = {"primary": spool_row}
    coverage = dict(
        path=str(root),
        envelope_count=1,
        status="verified",
        secondary_index_sha256=secondary_commitment(root, tmp_path, [item], copies),
        restore_spools_sha256=restore_spool_commitment(tmp_path, [item], copies),
    )
    report = dict(copies=[spool_row], directory_envelope_coverage=[coverage])

    def replay():
        return match_local_inventory(
            json.dumps(dict(version=1, copies=[item])).encode(),
            report,
            inventory_dir=tmp_path,
        )

    bindings = replay()
    assert (
        "b" * 64,
        ("restore_spool_key", "primary", slot.removesuffix("-working"), "earlier"),
    ) in bindings
    if change == "omit":
        del spool_row["restore_spools"]
    elif change == "substitute":
        spool_row["restore_spools"][slot]["sha256"] = "f" * 64
    elif change == "stale":
        del coverage["restore_spools_sha256"]
    else:
        item["owner"] = "different"
    with pytest.raises(ValueError):
        replay()


@pytest.mark.parametrize("node", [True, 0, -1, 1 << 64, "1"])
def test_raft_catalog_rejects_invalid_voter(node):
    from recovery.replica_directories import raft_catalog_targets

    with pytest.raises(ValueError, match="catalog voter"):
        raft_catalog_targets(node)


def test_raft_catalog_binds_both_owners_to_each_voter():
    from recovery.replica_directories import raft_catalog_targets

    owners = set()
    for node in (1, 2, 3):
        journal, projection = raft_catalog_targets(node)
        assert journal.role == projection.role == "metadata"
        assert (
            journal.path == f"group-9223372036854775809/node-{node}/raft-log/state-wal"
        )
        assert projection.path == "metadata-apply-store"
        for target, role in ((journal, "wal"), (projection, "apply")):
            assert (
                target.owner
                == f"antfly/metadata-raft/{role}/v1/9223372036854775809/{node}"
            )
            owners.add(target.owner)
    assert len(owners) == 6


@pytest.fixture
def raft_catalog_disks(tmp_path):
    from recovery.replica_directories import raft_catalog_targets

    root = tmp_path.resolve() / "live"
    for target in raft_catalog_targets(1):
        store = root / target.path
        store.mkdir(parents=True)
        (store / "directory.key").write_bytes(target.owner.encode())
        (store / "wal.protection").write_bytes(bytes(64))
        (store / "wal").mkdir()
        (store / "wal/index").write_bytes(bytes(68))
    return root, shutil.copytree(root, tmp_path.resolve() / "old")


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "duplicate",
        "missing",
        "voter",
        "path",
        "other_disk",
        "swapped",
        "retained_control",
    ],
)
def test_raft_catalog_pair_requires_same_voter_and_physical_disk(
    raft_catalog_disks, fault
):
    import collect_raft_catalog_inventory as catalog
    from recovery.envelope_rotation import check_voter_controls, voter_control_family
    from recovery.replica_directories import raft_catalog_targets
    from recovery.retained_inventory import directory_envelope_members

    root, retained = raft_catalog_disks
    copies = catalog.collect(
        [1], [("1", root, "current")], [("1", retained, "previous")]
    )["copies"]
    keys = {
        Path(row["path"]): row for row in copies if row["format"] == "directory_key"
    }
    assert all(
        voter_control_family(root.parent, key) == "metadata" for key in keys.values()
    )
    receipts = {
        row["ref"]: dict(
            object_id=row["owner"], wrapping_key_id=row["recovery_profile"]
        )
        for row in copies
    }
    journal, projection = raft_catalog_targets(1)
    wal = keys[root / journal.path / "directory.key"]
    apply = keys[root / projection.path / "directory.key"]
    other_wal, other_apply = raft_catalog_targets(2)

    def audit():
        # Scan the declared roots independently of the submitted rows.
        generations = (
            directory_envelope_members(root)[2]
            | directory_envelope_members(retained)[2]
        )
        return check_voter_controls(
            root.parent, copies, receipts, family="metadata", generations=generations
        )

    assert audit() == sorted(
        row["ref"] for row in copies if row["format"] == "directory_manifest_artifact"
    )
    if fault is None:
        return
    reason = "Raft catalog"
    if fault == "duplicate":
        copies.append(dict(apply, owner=other_apply.owner))
    elif fault == "missing":
        copies.remove(apply)
    elif fault == "voter":
        apply["owner"] = other_apply.owner
    elif fault == "path":
        wal["path"] = str(root / other_wal.path / "directory.key")
    elif fault == "other_disk":
        # Identical owner IDs must not join the live WAL to the retained projection.
        copies.remove(apply)
        copies.remove(keys[retained / journal.path / "directory.key"])
    elif fault == "swapped":
        wal["owner"], apply["owner"] = apply["owner"], wal["owner"]
    elif fault == "retained_control":
        (retained / projection.path / "wal/index").write_bytes(b"x" * 68)
        reason = "metadata WAL control changed"
    with pytest.raises(ValueError, match=reason):
        audit()


def test_raft_catalog_inventory_binds_live_and_retained_controls(raft_catalog_disks):
    import collect_raft_catalog_inventory as catalog
    from recovery.replica_directories import raft_catalog_targets

    root, retained = raft_catalog_disks
    voters = [("1", root, "current")]
    history = [("1", retained, "previous")]
    partial = catalog.collect([1], voters, [("1", retained, "current", "previous")])
    assert [
        e["recovery_profile"]
        for e in partial["copies"]
        if e["format"] == "directory_key"
    ] == ["current"] * 3 + ["previous"]
    with pytest.raises(ValueError, match="profile"):
        catalog.collect([1], [("1", root, "current", "previous")])
    rows = catalog.collect([1], voters, history)["copies"]
    envelopes = [row for row in rows if row["format"] == "directory_key"]
    assert len(rows) == 12
    assert len(envelopes) == 4
    assert [e["recovery_profile"] for e in envelopes] == ["current"] * 2 + [
        "previous"
    ] * 2
    assert {e["owner"] for e in envelopes} == {t.owner for t in raft_catalog_targets(1)}
    with pytest.raises(ValueError, match="missing retained"):
        catalog.collect([1], voters, retired_members=[2])
    with pytest.raises(ValueError, match="overlapping"):
        catalog.collect([1], voters, voters)
    (retained / "directory.key").write_bytes(b"unexpected")
    with pytest.raises(ValueError, match="exactly the declared"):
        catalog.collect([1], voters, history)


@pytest.mark.parametrize(
    "fault", [None, "voter", "detached", "split", "missing", "mixed"]
)
def test_live_raft_catalog_reconciles_membership(tmp_path, fault):
    from recovery.replica_directories import raft_catalog_targets, RAFT_CATALOG_GROUP
    from recovery.replica_roster import LiveReplicaOwners
    from recovery.quepaxa import catalog_targets

    live = LiveReplicaOwners()
    group = str(RAFT_CATALOG_GROUP)
    for node in (1, 2, 3):
        targets = raft_catalog_targets(node)
        if fault == "mixed" and node == 3:
            targets = catalog_targets(node, "61" * 32)
        paths = {
            t.owner: tmp_path / str(node) / t.path / "directory.key" for t in targets
        }
        if node == 3:
            projection = targets[1].owner
            if fault == "detached":
                paths[projection] = tmp_path / "archive/directory.key"
            if fault == "split":
                paths[projection] = (
                    tmp_path / "other/metadata-apply-store/directory.key"
                )
            if fault == "missing":
                del paths[projection]
        member = dict(
            cluster="cluster",
            voter="4" if fault == "voter" and node == 3 else str(node),
            scope_id=str(node),
            stores=dict.fromkeys(paths, "current"),
        )
        owners = {ref: ref for ref in paths}
        live.index_scope(str(node), paths, tmp_path, owners)
        if fault and node == 3:
            with pytest.raises(ValueError):
                live.bind_member(member, paths, owners)
            return
        assert live.bind_member(member, paths, owners) == dict.fromkeys(paths, node)
    pin = {
        "membership_format": "catalog-groups-v1",
        "groups": {group: {"voters": ["1", "2", "3"]}},
    }
    live.check_catalog_membership({"cluster": pin})
    pin["groups"][group]["voters"].pop()
    with pytest.raises(ValueError, match="catalog membership"):
        live.check_catalog_membership({"cluster": pin})


def test_catalog_wal_requires_empty_external_snapshot_inventory(tmp_path):
    from recovery.replica_directories import raft_catalog_targets
    from recovery.retained_inventory import raft_snapshot_members

    journal, _ = raft_catalog_targets(2)
    path = tmp_path / journal.path / "directory.key"
    key = dict(format="directory_key", ref="wal", path=str(path), owner=journal.owner)
    snapshots = path.parents[2] / "snapshots"
    assert raft_snapshot_members(tmp_path, [key], tmp_path) == (
        {snapshots: journal.owner},
        {},
    )
    extra = dict(
        format="raft_snapshot",
        ref="extra",
        path=str(snapshots / "state-1-1.snap"),
        owner=journal.owner,
    )
    with pytest.raises(ValueError, match="external Raft catalog snapshot"):
        raft_snapshot_members(tmp_path, [key, extra], tmp_path)
    with pytest.raises(ValueError, match="excludes sibling"):
        raft_snapshot_members(path.parent, [key], tmp_path)
    with pytest.raises(ValueError, match="physical role"):
        raft_snapshot_members(
            tmp_path, [dict(key, owner=raft_catalog_targets(1)[0].owner)], tmp_path
        )


@pytest.mark.parametrize("narrow", [False, True])
@pytest.mark.parametrize(
    "change",
    ["none", "modified", "missing", "undeclared", "pending", "release", "late"],
)
def test_mounted_restore_spool_rechecks_physical_scope(
    tmp_path, spool_row, narrow, change
):
    from recovery.snapshots import (
        MountedGenerations,
        SnapshotPaths,
        check_mounts,
        verify_mounted_files,
    )

    group = tmp_path / "group-5"
    table = group / "table-db"
    table.mkdir(parents=True)
    primary = table / "directory.key"
    primary.write_bytes(b"primary")
    scope = "a" * 64
    work = group / f"table-db.restore-source-{scope}.materializing"
    work.mkdir()
    key = work / "source.spool.key"
    key.write_bytes(b"spool")
    spool_row["restore_spools"][scope]["sha256"] = hashlib.sha256(b"spool").hexdigest()
    if change in ("undeclared", "release"):
        del spool_row["restore_spools"]
    if change == "modified":
        key.write_bytes(b"wrong")
    elif change == "missing":
        key.unlink()
    elif change == "pending":
        (work / "source.spool.key.next").write_bytes(b"other")
    elif change == "release":
        key.unlink()
        (work / "restore-source.released").write_bytes(bytes.fromhex(scope))

    item = dict(
        ref="primary",
        format="directory_key",
        path=str(primary),
        owner="primary",
        sha256=hashlib.sha256(b"primary").hexdigest(),
    )
    paths = SnapshotPaths()
    paths.register(tmp_path, item, spool_row)
    inventory = SnapshotPaths()
    inventory.include(paths)
    policy = dict(
        directory_envelope_roots=[str(table if narrow else group)], repository_roots=[]
    )
    owners = check_mounts([("local", policy, paths.paths)], {"local"})
    generations = MountedGenerations()

    def verify():
        return verify_mounted_files(
            owners,
            {"local"},
            inventory.envelopes,
            inventory=inventory,
            generations=generations,
        )

    if change in ("none", "late", "release"):
        result = verify()
        assert result["verified_payloads"] == (0 if change == "release" else 1)
        generations.check()
        if change == "late":
            (group / f"table-db.restore-source-{'f' * 64}.materializing").mkdir()
            with pytest.raises(ValueError, match="changed during verification"):
                generations.check()
    else:
        with pytest.raises((ValueError, FileNotFoundError)):
            verify()


@pytest.mark.parametrize("different", ["omit", "key", "scope"])
def test_shared_snapshot_compares_restore_spools(spool_row, different):
    from copy import deepcopy
    from recovery.snapshots import check_shared_contents

    spool_row.update(status="requires_key", expected_sha256="c" * 64)
    mirror = deepcopy(spool_row)
    check_shared_contents([[spool_row], [mirror]])
    if different == "omit":
        del mirror["restore_spools"]
    elif different == "key":
        mirror["restore_spools"]["a" * 64]["sha256"] = "d" * 64
    else:
        mirror["restore_spools"]["d" * 64] = mirror["restore_spools"].pop("a" * 64)
    with pytest.raises(ValueError, match="one snapshot"):
        check_shared_contents([[spool_row], [mirror]])


@pytest.mark.parametrize("narrow", [False, True])
@pytest.mark.parametrize(
    "state",
    ["active", "released", "unlisted", "missing", "wrong_scope", "both", "orphan"],
)
def test_mounted_decoder_enrollment_follows_source_scope(tmp_path, narrow, state):
    from recovery.snapshots import SnapshotPaths, check_mounts, verify_mounted_files

    group = tmp_path / "group-3"
    table = group / "table-db"
    table.mkdir(parents=True)
    scope = bytes(range(32))
    source = group / f"table-db.restore-source-{scope.hex()}"
    source.mkdir()
    paths = SnapshotPaths()

    def enroll(directory, material, *, listed=True):
        key = directory / "directory.key"
        key.write_bytes(material)
        if listed:
            paths.register(
                tmp_path,
                dict(
                    path=str(key),
                    owner=directory.name,
                    format="directory_key",
                    sha256=hashlib.sha256(material).hexdigest(),
                ),
                {},
            )

    enroll(table, b"primary")
    if state not in ("released", "missing"):
        enroll(source, b"decoder", listed=state != "unlisted")
    if state in ("released", "orphan", "both"):
        (source / "restore-source.released").write_bytes(scope)
    if state not in ("released", "orphan"):
        (source / "restore-source.scope").write_bytes(
            scope[::-1] if state == "wrong_scope" else scope
        )

    policy = dict(
        directory_envelope_roots=[str(table if narrow else group)], repository_roots=[]
    )
    owners = check_mounts([("local", policy, paths.paths)], {"local"})

    def verify():
        return verify_mounted_files(owners, {"local"}, paths.envelopes, inventory=paths)

    if state in ("active", "released"):
        assert verify()["verified_envelopes"] == (2 if state == "active" else 1)
    else:
        with pytest.raises(ValueError):
            verify()


def _mount_on_other_device(monkeypatch, root):
    from recovery import snapshots

    generation = snapshots.file_generation
    mounted = {generation(p.lstat())[:2] for p in (root, *root.rglob("*"))}

    def other_device(info):
        token = generation(info)
        return (token[0] + 1, *token[1:]) if token[:2] in mounted else token

    monkeypatch.setattr(snapshots, "file_generation", other_device)


@pytest.mark.parametrize("narrow", [False, True])
@pytest.mark.parametrize("kind", ["staged", "frozen", "image"])
def test_mounted_table_discovers_retained_siblings_after_audit(
    tmp_path, monkeypatch, narrow, kind
):
    from recovery.retained_inventory import table_sibling_snapshot
    from recovery.snapshots import (
        MountedGenerations,
        check_mounts,
        verify_mounted_files,
    )

    group = tmp_path / "group-5"
    table = group / "table-db"
    table.mkdir(parents=True)
    key = table / "directory.key"
    key.write_bytes(b"successor")
    envelopes = {key: hashlib.sha256(key.read_bytes()).hexdigest()}
    initial, _ = table_sibling_snapshot(table)
    owners = {table if narrow else group: "active"}
    verified = MountedGenerations()
    verify_mounted_files(owners, set(), envelopes, generations=verified)

    frozen = group / ("table-db.frozen-import-" + "ab" * 32)
    if kind == "image":
        copy = group / (frozen.name + ".generation-images") / ("cd" * 32)
        copy.mkdir(parents=True)
        (copy / "manifest.bin").write_bytes(b"sealed")
        (copy / "generation-image.json").touch()
    else:
        copy = frozen if kind == "frozen" else group / "table-db.restore-stage-a-1"
        (copy / "change_journal").mkdir(parents=True)
        (copy / "change_journal/directory.key").write_bytes(b"journal")
        if kind == "frozen":
            frozen.with_name(frozen.name + ".enrolled").touch()
    (copy / "directory.key").write_bytes(b"predecessor")
    assert table_sibling_snapshot(table)[0] != initial
    with pytest.raises(ValueError, match="changed during verification"):
        verified.check()
    # A new mounted walk must also notice a copy already present at its start.
    with pytest.raises(
        ValueError, match="unlisted mounted directory key|incomplete mounted enrollment"
    ):
        verify_mounted_files(owners, set(), envelopes)

    if narrow:
        # Each approved root keeps its own scope, even when the root is a
        # single sealed image below an otherwise unlisted image directory.
        def scope(name, root):
            policy = dict(directory_envelope_roots=[str(root)], repository_roots=[])
            return name, policy, ()

        owners = check_mounts(
            [scope("active", table), scope("retained", copy)], {"retained"}
        )
        for path in copy.rglob("directory.key"):
            envelopes[path] = hashlib.sha256(path.read_bytes()).hexdigest()
        _mount_on_other_device(monkeypatch, copy)
        receipt = verify_mounted_files(owners, {"retained"}, envelopes)
        assert receipt["verified_local_envelopes"] == 1
        assert receipt["verified_envelopes"] == len(envelopes) - 1
        (copy / "directory.key").write_bytes(b"changed")
        with pytest.raises(ValueError, match="mounted file differs from audit"):
            verify_mounted_files(owners, {"retained"}, envelopes)


def test_mounted_narrow_siblings_share_the_scan_budget(tmp_path):
    from recovery.snapshots import verify_mounted_files

    table = tmp_path / "group-2/table-db"
    table.mkdir(parents=True)
    key = table / "directory.key"
    key.write_bytes(b"primary")
    args = {table: "active"}, set(), {key: hashlib.sha256(b"primary").hexdigest()}
    # Independently inventoried voter WALs stay outside the narrow table cut.
    (table.parent / "wal").mkdir()
    (table.parent / "wal/directory.key").touch()
    (table.parent / "table-db.antfly-generation.lock").touch()
    with pytest.raises(ValueError, match="scan limit exceeded"):
        verify_mounted_files(*args, max_entries=3)
    assert verify_mounted_files(*args, max_entries=4)["checked_entries"] == 4
    (table.parent / ("table-db.frozen-import-" + "ab" * 32 + ".enrolled")).touch()
    with pytest.raises(ValueError, match="incomplete mounted enrollment"):
        verify_mounted_files(*args)


def test_narrow_table_parent_listing_is_not_part_of_the_mounted_volume(
    tmp_path, monkeypatch
):
    from recovery import snapshots

    table = tmp_path / "group-2/table-db"
    table.mkdir(parents=True)
    key = table / "directory.key"
    key.write_bytes(b"primary")
    _mount_on_other_device(monkeypatch, table)
    receipt = snapshots.verify_mounted_files(
        {table: "restore"}, {"restore"}, {key: hashlib.sha256(b"primary").hexdigest()}
    )
    assert receipt["verified_envelopes"] == 1


def test_overlapping_snapshot_scopes_must_report_the_same_restore_spools(
    tmp_path, spool_row
):
    from recovery.snapshots import SnapshotPaths

    table = tmp_path / "group-2/table-db"
    item = dict(
        path=str(table / "directory.key"),
        format="directory_key",
        owner="primary",
        sha256="a" * 64,
    )
    first, second = SnapshotPaths(), SnapshotPaths()
    first.register(tmp_path, item, spool_row)
    second.register(tmp_path, item, {})
    merged = SnapshotPaths()
    merged.include(first)
    with pytest.raises(ValueError, match="conflicting mounted inventory commitments"):
        merged.include(second)


def rewrite_receipt(scope, *, chunked=True):
    from blake3 import blake3
    import struct

    raw = struct.pack("<32sQ32sII", scope, 1, bytes(32), (chunked << 31) | 100, 32)
    return raw + blake3(raw).digest()


def rewrite_source(group, scope):
    cache = group / f"table-db.restore-source-{scope.hex()}"
    cache.mkdir()
    (cache / "restore-source.scope").write_bytes(scope)
    (cache / "directory.key").write_bytes(b"decoder")
    (cache / "rewrite-frame.ref3").write_bytes(b"AFSRC01\x02" + bytes(120))
    (cache / "rewrite-frame.directory").write_bytes(b"AFDMCK04" + bytes(100))
    (cache / "rewrite-frame.receipt").write_bytes(rewrite_receipt(scope))
    return cache


def test_restart_pins_rewrite_to_live_owner(voter):
    from recovery.generations import current_generations
    from recovery.restart_files import _check_table_group
    from recovery.retained_inventory import directory_envelope_members

    _, group, _ = voter
    cache = rewrite_source(group, bytes(range(32)))
    files = set(group.rglob("directory.key"))
    target = group / "table-db" / "directory.key"
    _, required, _, _ = directory_envelope_members(group, table_group=True)
    assert target in required
    with pytest.raises(ValueError, match="unlisted restart"):
        _check_table_group(group, files - {target}, set())
    for name in (
        "rewrite-frame.receipt",
        "rewrite-frame.ref3",
        "rewrite-frame.directory",
    ):
        observed = set()
        _check_table_group(group, files, observed)
        assert current_generations(observed)
        member = cache / name
        member.write_bytes(member.read_bytes())
        assert not current_generations(observed)


@pytest.mark.parametrize("narrow", [False, True])
@pytest.mark.parametrize(
    "change",
    [
        "none",
        "flat",
        "scope",
        "released",
        "pending",
        "owner",
        "payload",
        "descriptor",
        "plaintext",
        "checksum",
        "short",
        "raw_directory",
    ],
)
def test_mounted_rewrite_requires_live_owner_and_decoder(tmp_path, narrow, change):
    from recovery.snapshots import verify_mounted_files

    group = tmp_path / "group-8"
    table = group / "table-db"
    table.mkdir(parents=True)
    scope = bytes(range(32))
    cache = rewrite_source(group, scope)
    if change != "owner":
        (table / "directory.key").write_bytes(b"primary")
    if change == "scope":
        (cache / "rewrite-frame.receipt").write_bytes(rewrite_receipt(scope[::-1]))
    elif change == "released":
        (cache / "restore-source.scope").unlink()
        (cache / "directory.key").unlink()
        (cache / "restore-source.released").write_bytes(scope)
    elif change == "pending":
        (cache / "rewrite-frame.directory.pending").touch()
    elif change == "payload":
        (cache / "rewrite-frame.ref3").unlink()
    elif change in ("flat", "descriptor"):
        (cache / "rewrite-frame.directory").unlink()
        if change == "flat":
            (cache / "rewrite-frame.receipt").write_bytes(
                rewrite_receipt(scope, chunked=False)
            )
    elif change == "plaintext":
        (cache / "rewrite-frame.ref3").write_bytes(bytes(128))
    elif change == "raw_directory":
        (cache / "rewrite-frame.directory").write_bytes(bytes(128))
    elif change == "short":
        (cache / "rewrite-frame.ref3").write_bytes(b"AFSRC01\x02" + bytes(119))
    elif change == "checksum":
        (cache / "rewrite-frame.receipt").write_bytes(
            rewrite_receipt(scope)[:80] + bytes(32)
        )
    owners = {table if narrow else group: "restore"}
    keys = {
        path: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in group.rglob("directory.key")
    }
    if change in ("none", "flat"):
        assert (
            verify_mounted_files(owners, {"restore"}, keys)["verified_envelopes"] == 2
        )
    else:
        reason = (
            "released restore directory" if change == "released" else "rewrite frame"
        )
        with pytest.raises(ValueError, match=reason):
            verify_mounted_files(owners, {"restore"}, keys)


@pytest.mark.parametrize("key", ["directory.key", "source.spool.key"])
def test_narrow_restore_walk_includes_retired_generations(tmp_path, key):
    from recovery.snapshots import verify_mounted_files

    group = tmp_path / "group-2"
    table = group / "table-db"
    table.mkdir(parents=True)
    primary = table / "directory.key"
    primary.write_bytes(b"primary")
    scope = bytes(range(32))
    name = f"table-db.restore-source-{scope.hex()}"
    if key == "source.spool.key":
        name += ".materializing"
    source = group / name
    source.mkdir()
    (source / "restore-source.released").write_bytes(scope)
    (group / (name + ".antfly-generation.lock")).touch()
    cleanup = group / (name + ".antfly-generation-cleanup-v1")
    cleanup.mkdir()

    def verify():
        return verify_mounted_files(
            {table: "restore"},
            {"restore"},
            {primary: hashlib.sha256(b"primary").hexdigest()},
        )

    assert verify()["verified_envelopes"] == 1
    staged = group / (name + ".restore-stage-ab-cd")
    staged.mkdir()
    (staged / key).write_bytes(b"retained")
    with pytest.raises(
        ValueError, match="unlisted mounted directory key|unaccounted restore spool key"
    ):
        verify()


def _physical_decoder(group, scope, state):
    source = group / f"table-db.restore-source-{scope}"
    if state == "materializing":
        decoder = source.with_name(source.name + ".materializing") / "files"
    elif state == "stage":
        decoder = source.with_name(source.name + ".restore-stage-0-" + scope)
    else:
        decoder = source
    tree = decoder / ".restore-primary-spool"
    part = tree / ("ab" * 32)
    part.mkdir(parents=True)
    (decoder / "directory.key").write_bytes(b"decoder")
    (tree / "scope.enc").write_bytes(bytes(40))
    (part / "body.enc").write_bytes(bytes(512))
    (part / "progress").write_bytes(bytes(128))
    if state == "materializing":
        (decoder.parent / "source.spool.key").write_bytes(b"transfer")
        (decoder.parent / "progress-primary.enc").write_bytes(bytes(128))
    else:
        (decoder / "restore-source.scope").write_bytes(bytes.fromhex(scope))
        (decoder / "restore-source.native-manifest").write_bytes(b"manifest")
    return decoder, tree, part


@pytest.mark.parametrize("state", ["materializing", "stage", "published"])
def test_physical_decoder_pinned_in_sibling_and_full_walk(voter, state):
    from recovery.generations import current_generations
    from recovery.retained_inventory import (
        directory_envelope_members,
        restore_primary_envelopes,
        table_sibling_snapshot,
    )

    _, group, collect = voter
    table = group / "table-db"
    scope = "a" * 64
    decoder, tree, part = _physical_decoder(group, scope, state)
    key = decoder / "directory.key"
    digest, siblings = table_sibling_snapshot(table)
    envelopes, required, full, _ = directory_envelope_members(group)
    assert key in required & envelopes
    for pins in (siblings, full):
        assert list(restore_primary_envelopes(pins)) == [(group, scope, key)]
        assert {
            key,
            tree / "scope.enc",
            part / "body.enc",
            part / "progress",
        } <= pins.keys()
        assert current_generations(pins.items())
    # The ordinary table collector lacks a decoder audit and cannot clear it.
    with pytest.raises(ValueError):
        collect()
    (part / "body.enc").write_bytes(bytes(512))
    for pins in (siblings, full):
        assert not current_generations(pins.items())
    key.write_bytes(b"rewrapped")
    assert table_sibling_snapshot(table)[0] != digest
    # An interrupted atomic write can leave an independently wrapped key
    # beside the committed decoder key. The latter cannot vouch for both.
    pending = decoder / "directory.key.next"
    pending.write_bytes(b"pending")
    with pytest.raises(ValueError, match="pending restore decoder key"):
        table_sibling_snapshot(table)
    for track in (False, True):
        with pytest.raises(ValueError, match="pending restore decoder key"):
            directory_envelope_members(group, track_payloads=track)
    pending.unlink()
    key.unlink()
    with pytest.raises(ValueError, match="primary spool"):
        table_sibling_snapshot(table)


@pytest.mark.parametrize("state", ["materializing", "stage", "published"])
@pytest.mark.parametrize("narrow", [False, True])
@pytest.mark.parametrize(
    "fault",
    [
        "valid",
        "unlisted",
        "wrong_owner",
        "missing",
        "pending",
        "marker",
        "scope",
        "manifest",
    ],
)
def test_mounted_primary_spool_needs_separate_decoder_audit(
    tmp_path, spool_row, state, narrow, fault
):
    from recovery.snapshots import (
        MountedGenerations,
        SnapshotPaths,
        check_mounts,
        verify_mounted_files,
    )

    group = tmp_path / "group-3"
    table = group / "table-db"
    table.mkdir(parents=True)
    (table / "directory.key").write_bytes(b"live")
    scope = "a" * 64
    decoder, tree, part = _physical_decoder(group, scope, state)
    proof = spool_row["restore_spools"][scope]
    owner = proof["key_dependency"]["member"]
    if state == "materializing":
        proof["sha256"] = hashlib.sha256(b"transfer").hexdigest()
    else:
        del spool_row["restore_spools"]

    paths = SnapshotPaths()
    for root, member, audit in ((table, "primary", spool_row), (decoder, owner, {})):
        if root == decoder and fault == "unlisted":
            continue
        key = root / "directory.key"
        paths.register(
            tmp_path,
            dict(
                path=str(key),
                format="directory_key",
                owner="another"
                if root == decoder and fault == "wrong_owner"
                else member,
                sha256=hashlib.sha256(key.read_bytes()).hexdigest(),
            ),
            audit,
        )
    if fault == "missing":
        (decoder / "directory.key").unlink()
    elif fault == "pending":
        (decoder / "directory.key.next").write_bytes(b"pending")
    elif fault == "marker":
        (tree / "scope.enc").write_bytes(bytes(39))
    elif fault == "scope":
        (decoder / "restore-source.scope").write_bytes(bytes(32))
    elif fault == "manifest":
        (decoder / "restore-source.scope").write_bytes(bytes.fromhex(scope))
        (decoder / "restore-source.native-manifest").unlink(missing_ok=True)

    policy = dict(
        directory_envelope_roots=[str(table if narrow else group)], repository_roots=[]
    )
    owners = check_mounts([("local", policy, paths.paths)], {"local"})
    generations = MountedGenerations()
    inventory = SnapshotPaths()
    inventory.include(paths)

    def verify():
        return verify_mounted_files(
            owners,
            {"local"},
            inventory.envelopes,
            inventory=inventory,
            generations=generations,
        )

    if fault != "valid":
        with pytest.raises(
            ValueError,
            match="pending restore decoder key" if fault == "pending" else None,
        ):
            verify()
        return
    assert verify()["verified_envelopes"] == 2
    generations.check()
    (part / "progress").write_bytes(bytes(128))
    with pytest.raises(ValueError, match="changed during verification"):
        generations.check()


def test_primary_spool_uses_the_same_scope_across_both_renames(voter):
    from recovery.retained_inventory import (
        table_sibling_snapshot,
        restore_primary_envelopes,
    )

    _, group, _ = voter
    table = group / "table-db"
    scope = "ac" * 32
    files, tree, _ = _physical_decoder(group, scope, "materializing")
    source = group / f"table-db.restore-source-{scope}"
    stage = group / f"{source.name}.restore-stage-0-{scope}"

    def check(root):
        digest, pins = table_sibling_snapshot(table)
        assert list(restore_primary_envelopes(pins)) == [
            (group, scope, root / "directory.key")
        ]
        return digest

    pending = check(files)
    displaced = tree.rename(files / "unrecognized")
    with pytest.raises(ValueError, match="missing materializing primary spool"):
        check(files)
    displaced.rename(tree)
    (files / "restore-source.native-manifest").write_bytes(b"manifest")
    (files / "restore-source.scope").write_bytes(bytes.fromhex(scope))
    wrong = files.rename(group / f"{source.name}.restore-stage-0-{'ab' * 32}")
    with pytest.raises(ValueError, match="primary spool location"):
        check(wrong)
    wrong.rename(stage)
    staged = check(stage)
    stage.rename(source)
    published = check(source)
    assert len({pending, staged, published}) == 3


@pytest.mark.parametrize("generation", ["import", "exchange"])
@pytest.mark.parametrize("journal", [False, True])
@pytest.mark.parametrize(
    "change",
    [
        "marker",
        "head",
        "checkpoint",
        "appearing",
        "plaintext",
        "wrong_key",
        "unlogged",
        "unlogged_legacy",
        "unlogged_segment",
    ],
)
def test_restart_rechecks_frozen_wal_controls(
    voter, tmp_path, journal, change, monkeypatch, generation
):
    from recovery.generations import current_generations

    _, group, collect = voter
    frozen, _, _ = history(group)
    if generation == "exchange":
        frozen = shutil.copytree(
            group / "table-db", group / "table-db.restore-stage-1-a"
        )
    store = frozen / "change_journal" if journal else frozen
    if change.startswith("unlogged"):
        import collect_vector_inventory as indexes

        # The fixture has synthetic markers. Exercise the real collector
        # and restart reader while substituting native marker verification.
        monkeypatch.setattr(indexes.ReplicaIndexes, "sealed_ring", lambda *_: None)
        monkeypatch.setattr(indexes, "verify_directory_control", lambda *_: None)
        for directory in (frozen, frozen / "change_journal"):
            (directory / "wal/index").unlink()
    else:
        (store / "wal/checkpoint.index").write_bytes(b"c" * 68)
    document = collect()
    rows = document["copies"]
    if change == "wrong_key":
        marker = next(
            row for row in rows if Path(row["path"]) == store / "wal.protection"
        )
        marker["envelope"] = str(group / "table-db/directory.key")
    check = frozen_restart_reader(tmp_path, group, document)

    if change == "wrong_key":
        with pytest.raises(ValueError, match="differs from approved store"):
            check()
        return
    check()
    # A live peer can advance its WAL between successive observations.
    (group / "table-db/wal/index").write_bytes(b"l" * 68)
    pins = check()
    target = (
        store
        / {
            "marker": "wal.protection",
            "head": "wal/index",
            "checkpoint": "wal/checkpoint.index",
            "appearing": "wal/replay.index",
            "plaintext": "wal/replay.segments",
            "unlogged": "wal/index",
            "unlogged_legacy": "wal.log",
            "unlogged_segment": "wal/00001.log",
        }[change]
    )
    target.write_bytes(b"x" * (target.stat().st_size if target.exists() else 68))
    assert not current_generations(pins)
    with pytest.raises(ValueError, match="differs from audit|unexpected restart"):
        check()


@pytest.mark.parametrize(
    "fault",
    [
        "lease_directory",
        "lease_data",
        "lease_link",
        "missing_enrollment",
        "missing_seal",
        "missing_manifest",
    ],
)
def test_frozen_restart_requires_physical_leases_and_enrollment(voter, fault):
    from recovery.restart_files import _check_table_group
    from recovery.generations import current_generations

    _, group, collect = voter
    frozen, image, archive = history(group)
    files = {
        Path(item["path"])
        for item in collect()["copies"]
        if item["format"] == "directory_key"
    }
    pins = set()
    _check_table_group(group, files, pins)
    if fault == "missing_enrollment":
        frozen.with_name(frozen.name + ".enrolled").unlink()
    elif fault == "missing_seal":
        (image / "generation-image.json").unlink()
    elif fault == "missing_manifest":
        (archive / "manifest.bin").unlink()
    elif fault == "lease_data":
        image.with_suffix(".lease").write_bytes(b"not a lease")
    elif fault == "lease_link":
        lease = archive.with_suffix(".lease")
        lease.unlink()
        lease.symlink_to(image.with_suffix(".lease"))
    else:
        lease = frozen.with_name(frozen.name + ".lease")
        lease.unlink()
        lease.mkdir()
    with pytest.raises(ValueError, match="frozen restart"):
        _check_table_group(group, files, set())
    try:
        assert not current_generations(pins)
    except FileNotFoundError:
        assert fault.startswith("missing_")


def frozen_restart_reader(tmp_path, group, document):
    from recovery.restart_files import RestartFiles

    rows = document["copies"]
    inventory = tmp_path / "frozen.json"
    inventory.write_text(json.dumps(document))
    scope = dict(
        id="disk",
        audit="retained-backup-keys",
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
    )
    files = RestartFiles(tmp_path, [scope])
    index = {
        "key": [
            dict(
                cluster="cluster",
                voter="4",
                scope_id="disk",
                ref=row["ref"],
                envelope_sha256=row["sha256"],
                retained=Path(row["path"]).parent
                not in (group / "table-db", group / "table-db/change_journal"),
            )
            for row in rows
            if row["format"] == "directory_key"
            and Path(row["path"]).is_relative_to(group)
            and Path(row["path"]).relative_to(group).parts[0].startswith("table-db")
        ]
    }

    def check():
        return files.check("cluster", ["4"], index)

    return check


@pytest.mark.parametrize("generation", ["import", "image", "archive", "exchange"])
@pytest.mark.parametrize(
    "fault",
    [
        "repair",
        "locator",
        "directory_marker",
        "manifest",
        "generation",
        "graph",
        "sparse",
        "text",
        "new",
        "unlisted",
        "missing",
        "wrong_owner",
        "swapped",
        "link",
    ],
)
def test_restart_frozen_index_publication(voter, tmp_path, generation, fault):
    from recovery.generations import current_generations
    from recovery.index_controls import ROOT_POINTER, GENERATION, REPAIR

    _, group, collect = voter
    frozen, image, archive = history(group)
    if generation == "exchange":
        primary = shutil.copytree(
            group / "table-db", group / "table-db.restore-stage-1-a"
        )
    else:
        primary = {"import": frozen, "image": image, "archive": archive}[generation]
    shadow = primary / ".repair-shadow-12-0/indexes/links"
    graph = shadow / "forward"
    sparse = primary / "indexes/terms"
    text = primary / "indexes/body/wal"
    targets = {
        "repair": primary / REPAIR,
        "locator": primary / "indexes/links" / ROOT_POINTER,
        "manifest": graph / "manifest.bin",
        "generation": shadow / GENERATION,
        "graph": graph / "wal.protection",
        "sparse": sparse / "wal/index",
        "text": text / "wal/replay.index",
    }
    for name in ("repair", "locator", "generation"):
        targets[name].parent.mkdir(parents=True, exist_ok=True)
        targets[name].write_bytes(name.encode())
    for store in (graph, sparse, text):
        (store / "wal").mkdir(parents=True)
        (store / "wal.protection").write_bytes(bytes(64))
        (store / "wal/index").write_bytes(bytes(68))
    targets["text"].write_bytes(bytes(84))
    generation_marker = shadow.parent / ".antfly-generation-directory"
    generation_marker.touch()
    targets["manifest"].write_bytes(b"AFDMCK04" + bytes(80))
    document = collect()
    rows = document["copies"]
    row = next(r for r in rows if Path(r["path"]) == targets["graph"])
    if fault == "unlisted":
        rows.remove(row)
    elif fault == "wrong_owner":
        row["envelope"] = str(group / "table-db/directory.key")
    elif fault == "swapped":
        row["envelope_sha256"] = "ab" * 32
    check = frozen_restart_reader(tmp_path, group, document)
    if fault in ("unlisted", "wrong_owner", "swapped"):
        with pytest.raises(
            ValueError, match="unlisted frozen index|differs from audited primary"
        ):
            check()
        return

    # Active publication on the live table is independent of a retained cut.
    check()
    (group / "table-db" / REPAIR).write_bytes(b"new live checkpoint")
    pins = check()
    assert set(targets.values()) <= {path for path, _ in pins}
    if fault == "new":
        (graph / "wal/checkpoint.index").write_bytes(bytes(68))
    elif fault == "missing":
        targets["generation"].unlink()
    elif fault == "directory_marker":
        generation_marker.write_bytes(b"changed")
        assert not current_generations(pins)
    elif fault == "link":
        graph.rename(shadow / "former")
        graph.symlink_to(shadow / "former", target_is_directory=True)
    else:
        target = targets[fault]
        target.write_bytes(b"x" * target.stat().st_size)
        assert not current_generations(pins)
    with pytest.raises(ValueError, match="frozen index|differs from audit"):
        check()


@pytest.mark.parametrize(
    "change",
    [
        "posting",
        "authority",
        "source",
        "blocks",
        "omitted",
        "new",
        "duplicate",
        "wrong_profile",
    ],
)
def test_frozen_restart_rechecks_vector_controls(voter, tmp_path, change):
    from recovery.generations import current_generations
    from recovery.index_controls import native_member

    _, group, collect = voter
    _, image, _ = history(group)
    document = collect()
    rows = document["copies"]
    key = next(row for row in rows if Path(row["path"]) == image / "directory.key")
    shadow = image / ".repair-shadow-9-1"
    posting = shadow / "indexes/profiles/posting-segments/CURRENT"
    source = shadow / "source-vectors/SOURCE_CHECKPOINT"
    authority = posting.with_name("AUTHORITY")
    blocks = image / "indexes/vector-blocks/CURRENT"
    for path in (posting, source, authority, blocks):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(bytes(32))
    # Pin the same control identities used by native vector collection.
    for path in (source, blocks, posting):
        if path == blocks and change == "omitted":
            continue
        row = dict(
            **native_member(path),
            ref=f"{path.parent.name}-{path.name}",
            path=str(path),
            envelope=key["path"],
            envelope_sha256=key["sha256"],
            owner=key["owner"],
            recovery_profile=key["recovery_profile"],
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        )
        if path == posting:
            row.update(
                index_name="profiles",
                authority_sha256=hashlib.sha256(authority.read_bytes()).hexdigest(),
            )
        rows.append(row)
    if change == "duplicate":
        rows.append(dict(rows[-1], ref="other"))
    elif change == "wrong_profile":
        rows[-1]["recovery_profile"] = "other"
    check = frozen_restart_reader(tmp_path, group, document)
    if change in ("duplicate", "wrong_profile"):
        with pytest.raises(
            ValueError, match="duplicate restart|differs from audited primary"
        ):
            check()
        return
    if change == "omitted":
        with pytest.raises(ValueError, match="unlisted frozen index control"):
            check()
        return
    pins = check()
    assert {posting, authority, source, blocks} <= {path for path, _ in pins}
    target = {
        "blocks": blocks,
        "posting": posting,
        "authority": authority,
        "source": source,
        "new": source.with_name("GC_DEADLINE"),
    }[change]
    target.write_bytes(b"x" * 32)
    assert not current_generations(pins)
    with pytest.raises(ValueError, match="unlisted frozen index|differs from audit"):
        check()


def test_frozen_restart_observes_sealed_index_manifest(voter, tmp_path, monkeypatch):
    from collect_vector_inventory import ReplicaIndexes
    from recovery.generations import current_generations

    _, group, collect = voter
    _, _, archive = history(group)
    store = archive / "indexes/graph/reverse"
    store.mkdir(parents=True)
    manifest = store / "manifest.bin"
    manifest.write_bytes(b"AFDMCK04" + bytes(80))
    # The checkpoint digest is over the aggregate, never the manifest alone.
    monkeypatch.setattr(ReplicaIndexes, "sealed_digest", lambda *_: "ab" * 32)
    document = collect()
    (cut,) = [
        row
        for row in document["copies"]
        if row["format"] == "directory_index_checkpoint"
    ]
    digest = cut.pop("manifest_sha256")
    assert digest == hashlib.sha256(manifest.read_bytes()).hexdigest()
    with pytest.raises(ValueError, match="requires manifest_sha256"):
        frozen_restart_reader(tmp_path, group, document)()
    cut["manifest_sha256"] = "invalid"
    index = document["copies"].index(cut)
    with pytest.raises(
        ValueError, match=f"^invalid checkpoint manifest digest at index {index}$"
    ):
        frozen_restart_reader(tmp_path, group, document)()
    cut["manifest_sha256"] = digest
    check = frozen_restart_reader(tmp_path, group, document)
    pins = check()
    manifest.write_bytes(b"x" * 88)
    assert not current_generations(pins)
    with pytest.raises(ValueError, match="differs from audit"):
        check()
    manifest.unlink()
    with pytest.raises(ValueError, match="missing frozen index control"):
        check()
