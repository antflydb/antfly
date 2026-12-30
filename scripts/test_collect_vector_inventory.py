#!/usr/bin/env python3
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
import secrets
import subprocess
import time

import pytest

import collect_vector_inventory as collector
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as retention
from recovery.snapshots import SnapshotPaths, verify_mounted_files


@pytest.mark.parametrize(
    "fault",
    [None, "orphan", "missing", "prefix", "changed", "tail", "bad_prefix", "extra_end"],
)
def test_source_checkpoint_collection(tmp_path, monkeypatch, fault):
    root = tmp_path.resolve()
    primary = root / "table"
    store = primary / "source-vectors"
    store.mkdir(parents=True)
    binary, ring = root / "antfly", root / "keyring"
    binary.touch()
    ring.touch()
    envelope = primary / "directory.key"
    envelope.write_bytes(b"envelope")
    for name in ("CURRENT", "SOURCE_CHECKPOINT", "block-2-4.afvb", "wal-7.afvw"):
        (store / name).write_bytes(b"physical")
    (store / "wal-8.afvw").write_bytes(b"extra" if fault == "orphan" else b"")
    if fault == "missing":
        (store / "block-2-4.afvb").unlink()

    def probe(cli, directory, owner, keys, index, command, path, kind, *args):
        assert index is None and kind == "source_vector"
        report = dict(
            kind=kind,
            sha256=collector.file_sha256(path).hex(),
            envelope_sha256=collector.file_sha256(envelope).hex(),
        )
        if command == "index-control":
            return dict(
                report,
                active_extent=dict(generation=7, committed_bytes=54),
                sealed_extents=[],
                segments=[
                    dict(generation=2, shard=4, admission_checksum=2, logical_bytes=12)
                ],
            )
        if fault in ("tail", "bad_prefix"):
            if args == ("7", "54"):
                raise subprocess.CalledProcessError(1, [command])
            assert args == ("7", "--checkpoint-prefix", "54")
            return dict(
                report,
                generation=7,
                checkpoint_prefix=54,
                checkpoint_at_eof=fault != "tail",
            )
        assert command == "index-wal" and args == ("7", "54")
        if fault == "extra_end":
            report["checkpoint_at_eof"] = True
        if fault == "changed":
            ring.write_bytes(b"replacement")
        if fault == "prefix":
            report["checkpoint_prefix"] = 54
        return dict(report, generation=7, committed_bytes=54)

    monkeypatch.setattr(collector, "_verify_index_file", probe)
    if fault == "bad_prefix":
        with pytest.raises(subprocess.CalledProcessError):
            collector.collect(binary, primary, "primary", ring)
        return
    if fault:
        diagnostic = (
            "active vector WAL needs writer recovery"
            if fault == "tail"
            else "WAL|missing vector|inputs changed"
        )
        with pytest.raises(ValueError, match=diagnostic):
            collector.collect(binary, primary, "primary", ring)
        return
    manifest = collector.collect(
        binary, primary, "primary", ring, profile="recovery", ref_prefix="voter/"
    )
    rows = {item["ref"]: item for item in manifest["copies"]}
    assert len(rows) == 5
    assert all(item["recovery_profile"] == "recovery" for item in rows.values())
    assert rows["voter/source-vectors/wal-7.afvw"]["committed_bytes"] == 54
    for member in ("wal-7.afvw", "block-2-4.afvb"):
        assert (
            rows[f"voter/source-vectors/{member}"]["control_ref"]
            == "voter/source-vectors/CURRENT"
        )


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "marker",
        "manifest",
        "current",
        "unlisted",
        "unknown",
        "misplaced",
        "pending",
    ],
)
def test_standalone_inherited_journal_covers_every_lane_without_vectors(
    tmp_path, fault
):
    import struct

    root = tmp_path.resolve()
    primary = root / "primary"
    store = primary / "change_journal"
    (store / "wal/replay").mkdir(parents=True)
    (store / "runs").mkdir()
    binary, ring = root / "cli", root / "ring"
    binary.touch()
    ring.touch()
    (primary / "directory.key").write_bytes(b"envelope")
    marker = store / "wal.protection"
    marker.write_bytes(bytes(64))
    manifest = store / "manifest.bin"
    manifest.write_bytes(b"AFDMCK04" + bytes(80))
    current = store / "wal/index"
    current.write_bytes(struct.pack("<16xQQ36x", 1, 8))
    (store / "wal/replay.index").write_bytes(struct.pack("<16xQQQQ36x", 1, 2, 0, 8))
    main = store / "wal/00000000000000000001.log"
    replay = store / "wal/replay/00000000000000000001.log"
    for segment in (main, replay):
        segment.write_bytes(bytes(8))
    run = store / "runs/1.tbl"
    run.write_bytes(b"protected")
    if fault in ("marker", "manifest", "current"):
        {"marker": marker, "manifest": manifest, "current": current}[fault].unlink()
    elif fault in ("unknown", "misplaced", "pending"):
        (
            store
            / {
                "unknown": "new-format",
                "misplaced": "runs/index",
                "pending": "manifest.bin.tmp-1",
            }[fault]
        ).touch()

    def collect():
        return collector.collect(binary, primary, "primary", ring, ref_prefix="node/")[
            "copies"
        ]

    if fault not in (None, "unlisted"):
        with pytest.raises(
            ValueError, match="change journal|inherited journal|unfinished secondary"
        ):
            collect()
        return
    copies = collect()
    assert {Path(row["path"]) for row in copies[1:]} == {
        main,
        replay,
        current,
        manifest,
        store / "wal/replay.index",
        run,
    }
    assert all(
        row["index_name"] == row["lsm_scope"] == "change_journal" for row in copies[1:]
    )
    if fault == "unlisted":
        copies = [item for item in copies if item.get("lane") != "changefeed"]
    receipts = [
        dict(status="requires_key", wal_cipher_counts={"aes256-gcm": 1})
        for item in copies
    ]
    args = root, retention.directory_envelope_members(root)[2], copies, receipts, root
    if fault:
        with pytest.raises(ValueError, match="index member"):
            retention.check_secondary_coverage(*args)
    else:
        retention.check_secondary_coverage(*args)


@pytest.mark.parametrize("with_posting", [False, True])
def test_standalone_journal_needs_explicit_owner(tmp_path, monkeypatch, with_posting):
    root = tmp_path.resolve()
    primary = root / "primary"
    journal = primary / "change_journal"
    (journal / "wal").mkdir(parents=True)
    binary, ring = root / "cli", root / "ring"
    binary.touch()
    ring.touch()
    (primary / "directory.key").write_bytes(b"primary")
    (journal / "wal.protection").write_bytes(bytes(64))
    (journal / "manifest.bin").write_bytes(b"AFDMCK03" + bytes(80))
    (journal / "wal/index").write_bytes(bytes(68))
    args = binary, primary, "primary", ring
    if with_posting:
        posting = primary / "indexes/dense/posting-segments"
        posting.mkdir(parents=True)
        for name in ("CURRENT", "AUTHORITY", "segment-1.afps"):
            (posting / name).write_bytes(bytes(32))

        def probe(_cli, directory, owner, _ring, index, command, path, kind, *_):
            assert (directory, owner, index) == (primary, "primary", "dense")
            assert command == "index-control" and kind == "hbc_posting"
            assert path == posting / "CURRENT"
            return dict(
                kind=kind,
                sha256=collector.file_sha256(path).hex(),
                envelope_sha256=collector.file_sha256(primary / "directory.key").hex(),
                authority_sha256=collector.file_sha256(posting / "AUTHORITY").hex(),
                active_extent=dict(generation=2, committed_bytes=0),
                sealed_extents=[],
                segments=[dict(generation=1, segment_checksum=7)],
            )

        monkeypatch.setattr(collector, "_verify_index_file", probe)
    with pytest.raises(ValueError, match="independent journal"):
        collector.collect(*args, journal_owner="journal")
    # An inherited journal cannot present an independently keyed checkpoint.
    with pytest.raises(ValueError, match="invalid secondary index descriptor"):
        collector.collect(*args)
    (journal / "directory.key").write_bytes(b"secondary")
    with pytest.raises(ValueError, match="independent journal"):
        collector.collect(*args)
    with pytest.raises(ValueError, match="journal profile"):
        collector.collect(*args, journal_profile="other")
    for override in (None, "other"):
        rows = collector.collect(
            *args, profile="default", journal_owner="journal", journal_profile=override
        )["copies"]
        if with_posting:
            vector_rows = [row for row in rows if row.get("index_name") == "dense"]
            assert len(vector_rows) == 2
            assert all(row["envelope"] == rows[0]["path"] for row in vector_rows)
            rows = [row for row in rows if row.get("index_name") != "dense"]
        assert len(rows) == 5
        assert rows[1]["path"] == str(journal / "directory.key")
        assert all(
            row["owner"] == "journal"
            and row["recovery_profile"] == (override or "default")
            for row in rows[1:]
        )
        assert all(row["envelope"] == rows[1]["path"] for row in rows[2:])
    (journal / "manifest.bin").write_bytes(b"AFDMCK04" + bytes(80))
    with pytest.raises(ValueError, match="invalid secondary index descriptor"):
        collector.collect(*args, journal_owner="journal")


def test_native_journal_only_inventory_rejects_primary_controls(tmp_path, capsys):
    if not os.environ.get("ANTFLY_BIN") or not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged CLI and embedded library")
    import antfly_embedded as af
    import sys

    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    root = tmp_path.resolve()
    primary = root / "documents"
    ring = root / "ring"
    ring.touch(mode=0o600)
    ring.write_text(
        json.dumps(dict(active="new", keys=[dict(id="new", key=secrets.token_hex(32))]))
    )
    sibling = root / "sibling"
    for directory in (primary, sibling):
        with af.open(
            directory,
            storage=af.Storage.DIRECTORY,
            directory_owner="primary",
            directory_keyring=ring,
        ) as db:
            db.batch(
                [af.WriteIntent(key="one", value=b'{"title":"journal"}')], timestamp=1
            )
    inventory = root / "copies.json"

    def audit():
        raw = subprocess.check_output(
            [
                sys.executable,
                collector.__file__,
                "--antfly",
                binary,
                "--primary",
                primary,
                "--owner",
                "primary",
                "--keyring",
                ring,
                "--ref-prefix",
                "documents/",
            ],
            timeout=60,
        )
        inventory.write_bytes(raw)
        capsys.readouterr()
        code = retention.main(
            [
                str(inventory),
                "--antfly",
                str(binary),
                "--directory-keyring",
                str(ring),
                "--directory-envelope-root",
                str(primary),
                "--retiring-key",
                "retired",
                "--require-key-descriptors",
            ]
        )
        return code, json.loads(capsys.readouterr().out)

    code, report = audit()
    assert code == 0, report
    assert all(c["ref"].startswith("documents/") for c in report["copies"])
    offline = root / "detached"
    primary.rename(offline)
    fleet.match_local_inventory(inventory.read_bytes(), report, inventory_dir=root)
    offline.rename(primary)
    # Independent journals use the same direct directory keys as a primary.
    # The owner and wrapping key match across siblings, but their DEKs differ.
    run = next((primary / "runs").glob("*.tbl"))
    for command, source, selectors in (
        ("verify-directory-manifest", primary / "wal/index", ["wal_current", "0", "0"]),
        (
            "verify-directory-manifest",
            primary / "wal.protection",
            ["wal_protection", "0", "0"],
        ),
        ("verify-directory-index-artifact", run, ["directory_run", str(int(run.stem))]),
    ):
        for directory in (primary, sibling):
            result = subprocess.run(
                [
                    binary,
                    "storage",
                    command,
                    source,
                    directory / "directory.key",
                    "primary",
                    ring,
                    *selectors,
                ],
                capture_output=True,
                timeout=30,
            )
            assert (result.returncode == 0) == (directory == primary), result.stderr
    # Regenerate every digest after substitution. The manifest must bind
    # the specific primary, and the WAL must bind the journal role.
    for source, relative in (
        (sibling / "change_journal", "manifest.bin"),
        (primary, "wal/index"),
    ):
        target = primary / "change_journal" / relative
        original = target.read_bytes()
        target.write_bytes((source / relative).read_bytes())
        code, invalid = audit()
        assert code == 2
        rejected = [c["ref"] for c in invalid["copies"] if c["status"] == "unverified"]
        assert rejected == ["documents/directory.key/change_journal/" + relative]
        target.write_bytes(original)
    assert audit()[0] == 0


def test_native_vector_inventory_and_inherited_journal(tmp_path, capsys):
    if not os.environ.get("ANTFLY_BIN") or not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged CLI and embedded library")
    import antfly_embedded as af

    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    root = tmp_path.resolve()
    primary = root / "primary"
    ring = root / "ring"
    ring.touch(mode=0o600)
    ring.write_text(
        json.dumps(dict(active="new", keys=[dict(id="new", key=secrets.token_hex(32))]))
    )
    with af.open(
        primary,
        storage=af.Storage.DIRECTORY,
        directory_owner="primary",
        directory_keyring=ring,
    ) as db:
        db.add_index(
            dict(
                name="profiles",
                kind="dense_vector",
                config_json=json.dumps(dict(field="embedding", dims=3, external=True)),
            )
        )
        db.batch(
            [af.WriteIntent(key="one", value=b'{"_embeddings":{"profiles":[1,0,0]}}')],
            timestamp=1,
        )
        db.run_until_idle()
    manifest = collector.collect(binary, primary, "primary", ring)
    rows = manifest["copies"]
    assert {"exact_vector_block", "hbc_posting_segment"} <= {
        row.get("kind") for row in rows
    }
    # A real, authenticated control for this primary still cannot commit
    # an unrelated generation, even with independently supplied hashes.
    control = next(
        row
        for row in rows
        if row.get("kind") == "exact_vector"
        and row["format"] == "directory_index_control"
    )
    archived = root / "historical-CURRENT"
    archived.write_bytes(Path(control["path"]).read_bytes())
    wal = Path(control["path"]).with_name("wal-999999.afvw")
    assert not wal.exists()
    wal.write_bytes(b"unassigned")
    try:
        retained = collector.RetainedWals(
            [(wal, collector.file_sha256(wal).hex(), archived, control["sha256"])]
        )
        with pytest.raises(ValueError, match="historical control does not commit"):
            collector.collect(binary, primary, "primary", ring, retained=retained)
    finally:
        wal.unlink()
    pin = rows[0]
    journal = primary / "change_journal"
    journal_rows = [row for row in rows if row.get("lsm_scope") == "change_journal"]
    assert {journal / "manifest.bin", journal / "wal/index"} <= {
        Path(row["path"]) for row in journal_rows
    }
    assert all(
        row["index_name"] == "change_journal"
        and row["envelope_sha256"] == pin["sha256"]
        for row in journal_rows
    )
    marker = primary / "change_journal/wal.protection"
    assert (
        pin["inherited_journal_marker_sha256"]
        == hashlib.sha256(marker.read_bytes()).hexdigest()
    )
    source = root / "inventory.json"
    source.write_text(json.dumps(manifest))
    capsys.readouterr()
    args = [
        str(source),
        "--antfly",
        str(binary),
        "--directory-keyring",
        str(ring),
        "--directory-envelope-root",
        str(primary),
        "--retiring-key",
        "retired",
    ]
    result = retention.main(args)
    report = json.loads(capsys.readouterr().out)
    assert result == 0, report["directory_envelope_coverage"]
    pins = SnapshotPaths()
    fleet.match_local_inventory(
        source.read_bytes(), report, inventory_dir=root, snapshot_paths=pins
    )

    def check():
        return verify_mounted_files(
            {primary: "restored"}, {"restored"}, pins.envelopes, inventory=pins
        )

    for member in journal_rows:
        if member.get("kind") not in ("wal_current", "descriptor", "sealed"):
            continue
        trimmed = json.dumps(
            dict(version=1, copies=[row for row in rows if row != member])
        )
        incomplete = dict(
            report,
            copies=[row for row in report["copies"] if row["ref"] != member["ref"]],
        )
        with pytest.raises(ValueError, match="journal manifest|WAL control"):
            fleet.match_local_inventory(trimmed, incomplete, inventory_dir=root)
    (posting,) = [
        row
        for row in rows
        if row.get("kind") == "hbc_posting" and Path(row["path"]).name == "CURRENT"
    ]
    authority = Path(posting["path"]).with_name("AUTHORITY")
    original = authority.read_bytes()
    assert len(original) == 32
    digest = hashlib.sha256(original).hexdigest()
    assert posting["authority_sha256"] == digest
    assert check()["verified_payloads"] == len(rows) + 1
    del posting["authority_sha256"]
    source.write_text(json.dumps(manifest))
    assert retention.main(args) == 2
    capsys.readouterr()
    with pytest.raises(ValueError):
        fleet.match_local_inventory(source.read_bytes(), report, inventory_dir=root)
    posting["authority_sha256"] = digest
    source.write_text(json.dumps(manifest))
    authority.unlink()
    assert retention.main(args) == 2
    capsys.readouterr()
    authority.write_bytes(bytes([original[0] ^ 1]) + original[1:])
    with pytest.raises(ValueError, match="differs from audit"):
        check()
    assert retention.main(args) == 2
    capsys.readouterr()
    with pytest.raises(subprocess.CalledProcessError):
        collector.collect(binary, primary, "primary", ring)
    authority.write_bytes(original)
    assert check()["verified_payloads"] == len(rows) + 1
    marker.write_bytes(bytes(64))
    with pytest.raises(ValueError, match="differs from audit"):
        check()
    pin["inherited_journal_marker_sha256"] = hashlib.sha256(
        marker.read_bytes()
    ).hexdigest()
    source.write_text(json.dumps(manifest))
    assert retention.main(args) == 2
    invalid = json.loads(capsys.readouterr().out)
    assert invalid["copies"][0]["status"] == "unverified"


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "marker_changed",
        "independent",
        "missing_proof",
        "replica_enrollment",
        "invalid_digest",
        "other_format",
    ],
)
def test_inherited_journal_requires_physical_and_authenticated_agreement(
    tmp_path, fault
):
    root = tmp_path.resolve()
    primary = root / "table-db"
    journal = primary / "change_journal"
    journal.mkdir(parents=True)
    marker = journal / "wal.protection"
    marker.write_bytes(b"M" * 64)
    envelope = primary / "directory.key"
    envelope.write_bytes(b"primary")
    digest = hashlib.sha256(marker.read_bytes()).hexdigest()
    field = "inherited_journal_marker_sha256"
    (journal / "wal").mkdir()
    (journal / "wal/index").write_bytes(bytes(16) + bytes([1]) + bytes(51))
    (journal / "manifest.bin").write_bytes(b"AFDMCK04" + bytes(80))
    item = dict(
        ref="primary",
        secondary_index_version=6,
        path=str(envelope.relative_to(root)),
        format="directory_key",
        owner="primary",
        sha256=hashlib.sha256(envelope.read_bytes()).hexdigest(),
        inherited_journal_marker_sha256=digest,
    )
    row = dict(status="verified_clear", inherited_journal_marker_sha256=digest)
    if fault in {"invalid_digest", "other_format"}:
        if fault == "other_format":
            del item["secondary_index_version"]
            item["format"] = "afe"
        else:
            item[field] = True
        with pytest.raises(ValueError, match="inherited journal"):
            retention.inventory(json.dumps(dict(version=1, copies=[item])))
        return
    pins = SnapshotPaths()
    if fault == "missing_proof":
        del row[field]
        with pytest.raises(ValueError, match="journal"):
            pins.register(root, item, row)
        return
    pins.register(root, item, row)
    items, results = [item], [row]
    for member, kind in (
        (journal / "manifest.bin", "sealed"),
        (journal / "wal/index", "wal_current"),
    ):
        encoded = member.read_bytes()
        entry = dict(
            ref=kind,
            format="directory_manifest_artifact",
            path=str(member.relative_to(root)),
            owner="primary",
            envelope=item["path"],
            envelope_sha256=item["sha256"],
            sha256=hashlib.sha256(encoded).hexdigest(),
            lsm_scope="change_journal",
            index_name="change_journal",
            kind=kind,
            manifest_id=0,
            sequence=0,
        )
        receipt = dict(
            status="verified_other_key", manifest_cipher_counts={"aes256-gcm": 0}
        )
        if kind == "wal_current":
            receipt["wal_control_hex"] = encoded.hex()
        pins.register(root, entry, receipt)
        items.append(entry)
        results.append(receipt)
    if fault == "marker_changed":
        marker.write_bytes(b"X" * 64)
    if fault == "independent":
        child = journal / "directory.key"
        child.write_bytes(b"independent")
        pins.envelopes[child] = hashlib.sha256(child.read_bytes()).hexdigest()
    if fault == "replica_enrollment":
        (root / "table-directory-key.enrolled").touch()

    def check():
        return verify_mounted_files(
            {root: "restored"}, {"restored"}, pins.envelopes, inventory=pins
        )

    if fault is None:
        assert check()["verified_payloads"] == 3
    else:
        with pytest.raises(ValueError, match="enrollment|differs from audit"):
            check()
    if fault in (None, "replica_enrollment"):
        snapshot = {root: retention.directory_envelope_members(root)}
        omitted = retention.reconcile_directory_envelopes(snapshot, [item], [row], root)
        assert omitted[0]["status"] == "unverified"
        result = retention.reconcile_directory_envelopes(snapshot, items, results, root)
        assert result[0]["status"] == ("verified" if fault is None else "unverified")


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("nested", [False, True])
def test_replica_vector_collection(tmp_path, monkeypatch, backend, nested):
    import collect_raft_snapshot_inventory as raft
    import collect_quepaxa_data_inventory as quepaxa
    from test_collect_raft_snapshot_inventory import enrolled_voter
    from test_collect_quepaxa_data_inventory import replica, SHARDS, SCOPE

    root = tmp_path.resolve()
    if backend == "raft":
        voters = [enrolled_voter(root / disk) for disk in ("live", "old")]
        primaries = [v[0].parent / "table-db" for v in voters]

        def run(**kwargs):
            return raft.collect(
                voters, tables=[(v[0], "table") for v in voters], **kwargs
            )
    else:
        live, old = [replica(root / disk, 4) for disk in ("live", "old")]
        primaries = [v[1] / "group-12/table-db" for v in (live, old)]

        def run(**kwargs):
            return quepaxa.collect(SCOPE, [4], SHARDS, [live], [old], **kwargs)

    if nested:
        from test_frozen_inventory import history

        primaries += [history(path.parent)[2] for path in primaries]
    for primary in primaries:
        store = primary / "source-vectors"
        store.mkdir()
        for name in ("CURRENT", "block-2-4.afvb"):
            (store / name).write_bytes(b"physical")
    with pytest.raises(ValueError, match="keyring-profiles"):
        run()
    binary, ring, profiles = root / "antfly", root / "ring", root / "profiles.json"
    binary.touch()
    ring.touch()
    profiles.write_text(json.dumps({"table": {"keyring": "ring"}}))

    def probe(cli, directory, owner, keys, index, command, path, kind, *args):
        assert keys == ring and command == "index-control"
        assert path.parent.parent == directory
        return dict(
            kind=kind,
            sha256=collector.file_sha256(path).hex(),
            envelope_sha256=collector.file_sha256(directory / "directory.key").hex(),
            active_extent=dict(generation=7, committed_bytes=0),
            sealed_extents=[],
            segments=[
                dict(generation=2, shard=4, admission_checksum=2, logical_bytes=12)
            ],
        )

    monkeypatch.setattr(collector, "_verify_index_file", probe)
    rows = run(antfly=binary, keyring_profiles=profiles)["copies"]
    refs = {row["ref"]: row for row in rows}
    blocks = [row for row in rows if row["format"] == "directory_index_artifact"]
    assert len(blocks) == len(primaries) and len(refs) == len(rows)
    assert {Path(r["path"]).parent.parent for r in blocks} == set(primaries)
    for row in blocks:
        control = refs[row["control_ref"]]
        assert Path(control["path"]).parent == Path(row["path"]).parent
        assert row["recovery_profile"] == control["recovery_profile"] == "table"
    original = collector._collect_vectors

    def change_after_probe(*args, **kwargs):
        result = original(*args, **kwargs)
        if args[1] == primaries[0]:
            ring.write_bytes(b"changed")
        return result

    monkeypatch.setattr(collector, "_collect_vectors", change_after_probe)
    with pytest.raises(ValueError, match="inputs changed"):
        run(antfly=binary, keyring_profiles=profiles)


def _assert_retained_index_dependencies(binary, root, config, primary, copies, capsys):
    source = root / "inventory.json"
    source.write_text(json.dumps(dict(version=1, copies=copies)))
    capsys.readouterr()
    code = retention.main(
        [
            str(source),
            "--antfly",
            str(binary),
            "--keyring-profiles",
            str(config),
            "--directory-envelope-root",
            str(primary),
            "--retiring-key",
            "retained",
            "--require-key-descriptors",
        ]
    )
    report = json.loads(capsys.readouterr().out)
    assert code == 1, report["directory_envelope_coverage"]
    required = {
        row["ref"] for row in report["copies"] if row["status"] == "requires_key"
    }
    assert required == {row["ref"] for row in copies if row["owner"] == "retained"}
    fleet.match_local_inventory(source.read_bytes(), report, inventory_dir=root)


def test_native_index_rebuild_retains_the_stopped_source(tmp_path, capsys):
    """Retain the source in place while a new primary rebuilds the exported cut."""
    if not os.environ.get("ANTFLY_BIN") or not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged CLI and embedded library")
    import base64
    import mmap

    import antfly_embedded as af
    from recovery.encrypted_indexes import (
        verify_graph_inventory,
        verify_text_inventory,
        verify_vector_inventory,
    )

    root = tmp_path.resolve()
    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    archive = root / "source.afe"
    old, new = "first" + secrets.token_hex(12), "later" + secrets.token_hex(12)
    profiles = {}
    for owner in ("retained", "live", "transport"):
        ring = root / f"{owner}.json"
        ring.touch(mode=0o600)
        ring.write_text(
            json.dumps(
                dict(active=owner, keys=[dict(id=owner, key=secrets.token_hex(32))])
            )
        )
        profiles[owner] = dict(keyring=str(ring))
    transport = Path(profiles.pop("transport")["keyring"])
    replica = root / "replica"
    stores = {name: replica / name / "table-db" for name in profiles}
    for path in stores.values():
        path.parent.mkdir(parents=True)

    def mount(name, mode=af.OpenMode.WRITER):
        return af.open(
            stores[name],
            storage=af.Storage.DIRECTORY,
            mode=mode,
            directory_owner=name,
            directory_keyring=profiles[name]["keyring"],
        )

    def edge(target):
        return dict(
            index_name="links", source="anchor", target=target, edge_type="cites"
        )

    def write(db, term):
        # Change the winners and reverse edges, so stale projections cannot pass.
        winner, runner = [1, 0, 0], [0, 1, 0]
        if term == new:
            winner, runner = runner, winner
        rows = {
            "anchor": {"title": term, "_embeddings": {"profiles": winner}},
            "other": {"title": "control", "_embeddings": {"profiles": runner}},
            term: {"title": "target", "_embeddings": {"profiles": [0, 0, 1]}},
        }
        db.batch_json(
            dict(
                inserts=rows,
                sync_level="full_index",
                graph_writes=[edge(term)],
                graph_deletes=[edge(old)] if term == new else [],
            )
        )
        db.run_until_idle()

    def read(db, term):
        def hits(**query):
            result = db.search(dict(query, limit=1))
            return [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]

        other = new if term == old else old
        assert hits(full_text_search=dict(field="title", match=term)) == ["anchor"]
        assert not hits(full_text_search=dict(field="title", match=other))
        winner = "anchor" if term == old else "other"
        assert hits(indexes=["profiles"], embeddings={"profiles": [1, 0, 0]}) == [
            winner
        ]
        outgoing = db.edges("links", "anchor", "cites", af.GraphDirection.OUT)
        incoming = db.edges("links", term, "cites", af.GraphDirection.IN)
        assert [base64.b64decode(e["target_b64"]) for e in outgoing] == [term.encode()]
        assert [base64.b64decode(e["source_b64"]) for e in incoming] == [b"anchor"]
        assert not db.edges("links", other, "cites", af.GraphDirection.IN)

    def stopped_cut(path):
        result = {}
        for file in path.rglob("*"):
            if not file.is_file():
                continue
            result[str(file.relative_to(path))] = collector.file_sha256(file)
            if file.stat().st_size:
                with (
                    file.open("rb") as source,
                    mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_READ) as payload,
                ):
                    for marker in (old, new):
                        assert payload.find(marker.encode()) == -1, file
        return result

    with mount("retained") as db:
        db.add_index(
            dict(
                name="full_text_index_v0",
                kind="full_text",
                config_json='{"field":"title"}',
            )
        )
        db.add_index(dict(name="links", kind="graph", config_json="{}"))
        db.add_index(
            dict(
                name="profiles",
                kind="dense_vector",
                config_json=json.dumps(dict(field="embedding", dims=3, external=True)),
            )
        )
        write(db, old)
        read(db, old)
        db.backup_to_file(archive, keyring=transport)
    archive_digest = collector.file_sha256(archive).hex()
    original = stopped_cut(stores["retained"])

    # Import reconstructs all three indexes in an unpublished directory.
    # Leave the stopped source in place and withhold its key until the
    # replacement has recovered independently and served a cold read.
    old_key = Path(profiles["retained"]["keyring"])
    offline = old_key.rename(root / "offline-key")
    try:
        with mount("live") as db:
            db.import_encrypted_file(
                archive,
                keyring=transport,
                source_sha256=archive_digest,
            )
            db.run_until_idle()
            read(db, old)
            write(db, new)
        archive.unlink()
        transport.unlink()
        # Inventory the first clean close. Another writer could recover an
        # unpublished WAL tail, hiding an incomplete durability boundary.
        with mount("live", af.OpenMode.READONLY) as db:
            read(db, new)
    finally:
        offline.rename(old_key)
    with mount("retained", af.OpenMode.READONLY) as db:
        read(db, old)
    assert stopped_cut(stores["retained"]) == original
    assert stopped_cut(stores["live"])["directory.key"] != original["directory.key"]

    def stopped_inventory(name):
        return collector.collect(
            binary,
            stores[name],
            name,
            Path(profiles[name]["keyring"]),
            profile=name,
            ref_prefix=name + "/",
        )["copies"]

    copies = stopped_inventory("retained") + stopped_inventory("live")
    verify_text_inventory(stores.values(), copies)
    verify_graph_inventory(stores.values(), copies)
    verify_vector_inventory(stores.values(), copies)
    config = root / "profiles.json"
    config.write_text(json.dumps(profiles))
    _assert_retained_index_dependencies(binary, root, config, replica, copies, capsys)


def test_native_frozen_vectors_stay_with_their_own_keyring(tmp_path, capsys):
    if not os.environ.get("ANTFLY_BIN") or not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged CLI and embedded library")
    import antfly_embedded as af
    from recovery.encrypted_indexes import verify_vector_inventory

    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    root = tmp_path.resolve()
    primary = root / "table-db"
    frozen = primary / ("frozen-archive-" + "ab" * 32)
    profiles = {}
    primaries = {}

    index_config = dict(
        name="profiles",
        kind="dense_vector",
        config_json=json.dumps(dict(field="embedding", dims=3, external=True)),
    )

    def insert(db, key):
        row = {"title": key, "_embeddings": {"profiles": [1, 0, 0]}}
        db.batch_json({"inserts": {key: row}, "sync_level": "full_index"})
        db.run_until_idle()

    def winners(db):
        result = db.search(
            {"embeddings": {"profiles": [1, 0, 0]}, "indexes": ["profiles"], "limit": 2}
        )
        return [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]

    for name, store in (("current", primary), ("retained", frozen)):
        ring = root / name
        ring.touch(mode=0o600)
        ring.write_text(
            json.dumps(
                dict(active=name, keys=[dict(id=name, key=secrets.token_hex(32))])
            )
        )
        profiles[name] = dict(keyring=str(ring))
        with af.open(
            store,
            storage=af.Storage.DIRECTORY,
            directory_owner=name,
            directory_keyring=ring,
        ) as db:
            db.add_index(index_config)
            insert(db, name)
            assert winners(db) == [name]
        envelope = store / "directory.key"
        primaries[store] = dict(
            ref=name,
            format="directory_key",
            path=str(envelope),
            sha256=collector.file_sha256(envelope).hex(),
            owner=name,
            recovery_profile=name,
            inherited_journal_marker_sha256=collector.file_sha256(
                store / "change_journal/wal.protection"
            ).hex(),
        )

    config = root / "profiles.json"
    config.write_text(json.dumps(profiles))

    def inventory():
        indexes = collector.ReplicaIndexes(binary, config)
        parents = {path: item.copy() for path, item in primaries.items()}
        rows = list(parents.values())
        generations = retention.directory_envelope_members(primary)[2]
        with pytest.raises(ValueError, match="missing frozen vector primary"):
            indexes.extend(rows, generations, {primary: parents[primary]})
        indexes.extend(rows, generations, parents)
        indexes.finish()
        verify_vector_inventory(parents, rows)
        return rows

    # Repopulate the live index under its original name. A document
    # update alone can leave the previous checkpoint in place.
    before = inventory()
    options = dict(
        storage=af.Storage.DIRECTORY,
        directory_owner="current",
        directory_keyring=root / "current",
    )
    with af.open(primary, **options) as db:
        assert winners(db) == ["current"]
        assert db.delete_index("profiles")
        db.run_until_idle()
        db.batch_json({"deletes": ["current"], "sync_level": "full_index"})
        db.run_until_idle()
        # The replay drain can finish before asynchronous cleanup releases
        # the original name. Preserve the frozen primaries throughout.
        deadline = time.monotonic() + 10
        while True:
            try:
                db.add_index(index_config)
                break
            except af.BusyError as error:
                if (
                    error.message != "IndexArtifactCleanupPending"
                    or time.monotonic() >= deadline
                ):
                    raise
                time.sleep(0.01)
        insert(db, "new")

    with af.open(primary, mode=af.OpenMode.READONLY, **options) as db:
        assert winners(db) == ["new"]

    copies = inventory()

    def active_blocks(rows):
        return {
            item["artifact_id"]
            for item in rows
            if item.get("kind") == "exact_vector_block"
            and item.get("control_ref") == "current/vector-blocks/CURRENT"
        }

    original = active_blocks(before)
    assert original and active_blocks(copies) - original
    with pytest.raises(ValueError, match="stale vector|unexpected vector member"):
        verify_vector_inventory(primaries, before)
    assert {r["ref"]: r for r in copies if r["owner"] == "retained"} == {
        r["ref"]: r for r in before if r["owner"] == "retained"
    }
    assert len({row["path"] for row in copies}) == len(copies)
    for kind in ("exact_vector_block", "hbc_posting_segment"):
        assert {row["owner"] for row in copies if row.get("kind") == kind} == set(
            profiles
        )
    for item in copies[2:]:
        owner = frozen if Path(item["path"]).is_relative_to(frozen) else primary
        parent = primaries[owner]
        assert item["envelope"] == parent["path"]
        assert item["owner"] == parent["owner"]
        assert item["recovery_profile"] == parent["recovery_profile"]

    _assert_retained_index_dependencies(binary, root, config, primary, copies, capsys)

    # The retained table owns its posting authority even when the live
    # table has an index with the same name and generation.
    from recovery.index_controls import frozen_index_controls, index_restart_controls

    members = index_restart_controls(root, copies)[frozen / "directory.key"]
    pinned = frozen_index_controls(root, primaries[frozen], members, set())
    (posting,) = [
        path
        for path in pinned
        if path.name == "CURRENT" and path.parent.name == "posting-segments"
    ]
    assert posting.with_name("AUTHORITY") in pinned
    assert frozen / "vector-blocks/CURRENT" in pinned
    assert all(path.is_relative_to(frozen) for path in pinned)
    assert all(
        collector.file_sha256(path).hex() == digest for path, digest in pinned.items()
    )
    with pytest.raises(ValueError, match="differs from audited primary"):
        frozen_index_controls(root, primaries[primary], members, set())


@pytest.mark.parametrize(
    "name", ["block-2-4.afvb", "wal-1.afvw.tmp-7", "metadata-1.afvmeta.tmp-2"]
)
def test_misplaced_block_cannot_escape_replica_or_retirement_scan(tmp_path, name):
    root = tmp_path.resolve()
    misplaced = root / name
    misplaced.write_bytes(b"unexpected")
    _, _, files, _ = retention.directory_envelope_members(root)
    assert misplaced in files
    with pytest.raises(ValueError, match="unknown vector file location"):
        retention.check_vector_coverage(root, files, [], [], root)
    with pytest.raises(ValueError, match="unknown vector file location"):
        collector.ReplicaIndexes(None, None).extend([], files, {root: {}})


@pytest.mark.parametrize(
    "generation",
    [
        "table-db",
        "table-db/.repair-shadow-a",
        "table-db.restore-stage-1-a/.shadow-128",
        "table-db/frozen-archive-" + "ac" * 32,
    ],
)
@pytest.mark.parametrize(
    "lane,member,error",
    [
        ("source-vectors", "metadata-3.afvmeta", "plaintext vector metadata"),
        ("vector-blocks", "metadata-9.afvmeta.tmp-4", "plaintext vector metadata"),
        ("source-vectors", "SOURCE_DIRECTORY.tmp-9", "unfinished vector"),
        ("source-vectors", "GC_DEADLINE.tmp-6", "unfinished vector"),
        ("vector-blocks", "compact-7-3.tmp.tmp-11", "unfinished vector"),
        ("vector-blocks", "spool-" + "ab" * 16 + "-1.tmp.tmp-7", "unfinished vector"),
        ("indexes/dense/posting-segments", "AUTHORITY.tmp-0", "unfinished vector"),
    ],
)
def test_vector_caches_and_unfinished_publications_block_retirement(
    tmp_path, generation, lane, member, error
):
    root = tmp_path.resolve()
    primary = root / generation.split("/.")[0]
    path = root / generation / lane / member
    path.parent.mkdir(parents=True)
    path.write_bytes(b"unpublished")
    _, required, files, _ = retention.directory_envelope_members(root)
    assert primary / "directory.key" in required and path in files
    with pytest.raises(ValueError, match=error):
        collector.ReplicaIndexes(None, None).extend([], files, {primary: {}})
    with pytest.raises(ValueError, match=error):
        retention.check_vector_coverage(root, files, [], [], root)
    with pytest.raises(ValueError, match=error):
        verify_mounted_files({root: "restored"}, {"restored"}, {})
    assert path.read_bytes() == b"unpublished"


@pytest.mark.parametrize(
    "fault",
    [None, "control", "wal", "active", "generation", "unused", "replaced", "duplicate"],
)
def test_retained_extent_requires_approved_historical_control(
    tmp_path, monkeypatch, fault
):
    root = tmp_path.resolve()
    primary = root / "table-db"
    store = primary / "source-vectors"
    store.mkdir(parents=True)
    binary, ring = root / "antfly", root / "ring"
    binary.touch()
    ring.touch()
    envelope = primary / "directory.key"
    envelope.write_bytes(b"envelope")
    current = store / "CURRENT"
    current.write_bytes(b"current")
    wal = store / "wal-7.afvw"
    wal.write_bytes(b"retained")
    previous = root / "prior-control"
    previous.write_bytes(b"previous")

    def digest(path):
        return collector.file_sha256(path).hex()

    pin = (wal, digest(wal), previous, digest(previous))
    if fault == "duplicate":
        with pytest.raises(ValueError, match="duplicate"):
            collector.RetainedWals([pin, pin])
        return
    if fault == "control":
        previous.write_bytes(b"replacement")
    if fault == "wal":
        wal.write_bytes(b"replacement")
    retained = collector.RetainedWals([pin])

    def probe(cli, directory, owner, keys, index, command, path, kind, *args):
        report = dict(kind=kind, sha256=digest(path), envelope_sha256=digest(envelope))
        if command == "index-control":
            active = dict(generation=7 if fault == "active" else 9, committed_bytes=0)
            if path == previous or fault == "unused":
                active = dict(
                    generation=6 if fault == "generation" else 7, committed_bytes=54
                )
            return dict(report, active_extent=active, sealed_extents=[], segments=[])
        assert path == wal and command == "index-wal" and args == ("7", "54")
        if fault == "replaced":
            previous.write_bytes(b"changed")
        return dict(report, generation=7, committed_bytes=54)

    monkeypatch.setattr(collector, "_verify_index_file", probe)

    def run():
        result = collector.collect(binary, primary, "primary", ring, retained=retained)
        retained.finish()
        return result

    if fault:
        with pytest.raises(
            ValueError,
            match="writer recovery"
            if fault == "active"
            else "approved digest|does not commit|unused or changed",
        ):
            run()
        return
    row = next(row for row in run()["copies"] if row["path"] == str(wal))
    assert row["committed_bytes"] == 54 and "control_ref" not in row


def _bind_index_owners(rows):
    parents = {}
    for row in rows:
        key = Path(row["envelope"])
        if key not in parents:
            key.write_bytes(str(key.parent).encode())
            parents[key] = dict(
                format="directory_key",
                path=str(key),
                owner=str(key.parent),
                sha256=collector.file_sha256(key).hex(),
                recovery_profile=key.parent.name,
            )
        parent = parents[key]
        payload = Path(row["path"])
        if row["format"] == "directory_index_checkpoint":
            row["manifest_sha256"] = collector.file_sha256(
                payload / "manifest.bin"
            ).hex()
        else:
            row["sha256"] = collector.file_sha256(payload).hex()
        row.update(
            owner=parent["owner"],
            envelope_sha256=parent["sha256"],
            recovery_profile=parent["recovery_profile"],
        )
    return list(parents.values())


@pytest.mark.parametrize("replicated", [False, True])
def test_leann_active_generation_is_authenticated(tmp_path, monkeypatch, replicated):
    from recovery import encrypted_indexes as indexes

    binary, ring = tmp_path / "cli", tmp_path / "keyring"
    binary.touch()
    ring.touch()
    primary = tmp_path / "table-db"
    canonical = primary / "indexes/profiles"
    selected = primary / ".repair-shadow-11-2/indexes/profiles"
    stale = primary / ".repair-shadow-22-3/indexes/profiles"
    filename = "leann.replica" if replicated else "leann.store"
    for directory in (canonical, selected, stale):
        directory.mkdir(parents=True)
    pointer = canonical / indexes.ROOT_POINTER
    manifest = selected / indexes.GENERATION
    graph = selected / filename
    files = [
        (pointer, "active_index_root"),
        (manifest, "index_generation"),
        (graph, "leann_graph"),
        (stale / filename, "leann_graph"),
    ]
    copies = []
    for path, kind in files:
        path.write_bytes(str(path).encode())
        copies.append(
            dict(
                path=str(path),
                envelope=str(primary / "directory.key"),
                format="directory_index_artifact",
                index_name="profiles",
                artifact_id=int(replicated and kind == "leann_graph"),
                kind=kind,
            )
        )
    (parent,) = _bind_index_owners(copies)
    target = hashlib.sha256(str(selected.relative_to(primary)).encode()).hexdigest()
    reports = {
        Path(row["path"]): dict(
            row, index_cipher="aes256-gcm", target_sha256=target, native_v2=False
        )
        for row in copies
    }
    probed = []

    def probe(cli, root, owner, keyring, name, command, path, kind, role, scope):
        assert (cli, root, owner, keyring) == (binary, primary, parent["owner"], ring)
        assert command == "index-artifact" and name == scope == "profiles"
        probed.append(path)
        return reports[path]

    monkeypatch.setattr(indexes, "_verify_index_file", probe)
    args = (binary, primary, parent["owner"], ring, "profiles")

    def active(*, poll=False):
        return indexes.verify_active_leann(*args, replicated=replicated, poll=poll)

    def inventory(rows):
        indexes.verify_leann_inventory(
            [primary],
            [parent, *rows],
            "profiles",
            replicated=replicated,
            binary=binary,
            keyring_profiles={parent["recovery_profile"]: {"keyring": ring}},
        )

    # Unpublished shadows alone never supply an active file. Without a
    # pointer, only the canonical file is eligible, and it must authenticate.
    staged = pointer.rename(pointer.with_suffix(".staged"))
    assert active() is None
    canonical_graph = graph.rename(canonical / filename)
    reports[canonical_graph] = reports[graph]
    assert active() == canonical_graph
    assert probed == [canonical_graph]
    canonical_graph.rename(graph)
    staged.rename(pointer)
    probed.clear()
    assert active() == graph
    assert probed == [pointer, manifest, graph]
    probed.clear()
    indexes.verify_leann_files(*args, replicated=replicated)
    assert probed == [pointer, manifest, graph, stale / filename]
    inventory(copies)
    with pytest.raises(ValueError, match="missing authenticated LEANN control"):
        inventory(copies[1:])
    with pytest.raises(ValueError, match="missing LEANN graph in inventory"):
        inventory(copies[:-1])
    with pytest.raises(ValueError, match="unexpected LEANN control"):
        inventory(
            [
                dict(copies[0], envelope=str(tmp_path / "other/directory.key")),
                *copies[1:],
            ]
        )

    # The old generation still needs its own inventory row and authenticated
    # control even when the selected graph and every graph digest match.
    retained = stale / indexes.GENERATION
    retained.write_bytes(b"prior generation")
    prior = dict(
        copies[1], path=str(retained), sha256=collector.file_sha256(retained).hex()
    )
    reports[retained] = dict(
        reports[manifest],
        **prior,
        target_sha256=hashlib.sha256(
            str(stale.relative_to(primary)).encode()
        ).hexdigest(),
    )
    with pytest.raises(ValueError, match="missing authenticated LEANN control"):
        inventory(copies)
    inventory([*copies, prior])
    probed.clear()
    indexes.verify_leann_files(*args, replicated=replicated)
    assert retained in probed
    reports[retained]["target_sha256"] = target
    with pytest.raises(ValueError, match="target_sha256"):
        indexes.verify_leann_files(*args, replicated=replicated)
    with pytest.raises(ValueError, match="target_sha256"):
        inventory([*copies, prior])
    staged_manifest = retained.rename(retained.with_name(retained.name + ".tmp-9"))
    with pytest.raises(ValueError, match="unfinished"):
        inventory(copies)
    staged_manifest.unlink()

    # A retained canonical file must never mask a missing published graph.
    (canonical / filename).touch()
    graph.unlink()
    assert active() is None
    with pytest.raises(ValueError, match="missing live LEANN"):
        indexes.verify_leann_files(*args, replicated=replicated)
    graph.symlink_to(stale / filename)
    with pytest.raises(ValueError, match="invalid LEANN member"):
        active()
    graph.unlink()
    graph.touch()
    for path, field, bad in (
        (pointer, "target_sha256", "ab" * 32),
        (manifest, "target_sha256", "cd" * 32),
        (pointer, "native_v2", True),
        (manifest, "native_v2", True),
        (graph, "artifact_id", int(not replicated)),
        (graph, "index_cipher", "plaintext"),
    ):
        previous = reports[path][field]
        reports[path][field] = bad
        with pytest.raises(ValueError):
            active()
        with pytest.raises(ValueError):
            active(poll=True)
        reports[path][field] = previous

    def replace_graph(*args):
        report = probe(*args)
        if report["kind"] == "leann_graph":
            staged = graph.with_suffix(".new")
            staged.write_bytes(b"republished")
            staged.replace(graph)
            if fail_before_digest:
                raise ValueError("recovery file changed before reading")
        return report

    # Refuse a stale receipt even if it authenticated successfully. Only
    # a new check from the canonical pointer may endorse the new graph.
    for fail_before_digest in (False, True):
        monkeypatch.setattr(indexes, "_verify_index_file", replace_graph)
        with pytest.raises(ValueError, match="changed"):
            active()
        assert active(poll=True) is None
        monkeypatch.setattr(indexes, "_verify_index_file", probe)
        probed.clear()
        assert active(poll=True) == graph
        assert probed == [pointer, manifest, graph]

    def overwrite_graph(*args):
        report = probe(*args)
        if report["kind"] == "leann_graph":
            graph.write_bytes(b"modified in place")
        return report

    monkeypatch.setattr(indexes, "_verify_index_file", overwrite_graph)
    with pytest.raises(ValueError, match="changed during verification"):
        active(poll=True)
    with pytest.raises(ValueError, match="changed during verification"):
        indexes.verify_leann_files(*args, replicated=replicated)
    monkeypatch.setattr(indexes, "_verify_index_file", probe)
    assert active() == graph

    def change_selection(*args):
        result = probe(*args)
        if result["kind"] == "leann_graph":
            pointer.write_bytes(b"another selection")
        return result

    monkeypatch.setattr(indexes, "_verify_index_file", change_selection)
    with pytest.raises(ValueError, match="changed during verification"):
        active(poll=True)

    # A graph replacement cannot hide a change of verifier or authority.
    fail_before_digest = False
    for control in (binary, ring, primary / "directory.key", manifest, pointer):

        def replace_both(*args, control=control):
            result = replace_graph(*args)
            if result["kind"] == "leann_graph":
                control.write_bytes(control.read_bytes() + b"!")
            return result

        monkeypatch.setattr(indexes, "_verify_index_file", replace_both)
        with pytest.raises(ValueError, match="changed during verification"):
            active(poll=True)


@pytest.mark.parametrize("replicated", [False, True])
def test_leann_inventory_requires_each_repair_graph(tmp_path, replicated):
    from recovery.encrypted_indexes import verify_leann_inventory

    primary = tmp_path / "table-db"
    filename = "leann.replica" if replicated else "leann.store"
    copies = []
    for root in (primary, primary / ".repair-shadow-12-2"):
        graph = root / "indexes/profiles" / filename
        graph.parent.mkdir(parents=True)
        graph.touch()
        copies.append(
            dict(
                format="directory_index_artifact",
                kind="leann_graph",
                index_name="profiles",
                path=str(graph),
                envelope=str(primary / "directory.key"),
                artifact_id=int(replicated),
            )
        )
    parents = _bind_index_owners(copies)
    verify_leann_inventory(
        [primary], copies + parents, "profiles", replicated=replicated
    )
    with pytest.raises(ValueError, match="missing LEANN graph in inventory"):
        verify_leann_inventory(
            [primary], copies[:1] + parents, "profiles", replicated=replicated
        )
    # Reusing a retained path with the same envelope must not reuse the
    # previous generation's inventory receipt.
    graph.write_bytes(b"later graph")
    with pytest.raises(ValueError, match="digest"):
        verify_leann_inventory(
            [primary], copies + parents, "profiles", replicated=replicated
        )


@pytest.mark.parametrize("replicated", [False, True])
@pytest.mark.parametrize("frozen", [False, True])
def test_split_graph_reconciliation_pins_each_staged_primary(
    tmp_path, replicated, frozen
):
    from recovery.encrypted_indexes import verify_leann_inventory
    from recovery.index_controls import secondary_members

    group = tmp_path.resolve() / "group-12"
    live = group / ("table-db" + (".frozen-import-" + "ac" * 32 if frozen else ""))
    staged = live.with_name(live.name + ".restore-stage-1-a")
    name = "leann.replica" if replicated else "leann.store"
    # Split shadows inherit the enclosing primary. Even a byte-identical
    # copy of the selected graph cannot stand in for the staged generation.
    roots = {live, staged}
    for root in roots:
        (root / "change_journal").mkdir(parents=True)
        (root / "change_journal/directory.key").write_bytes(b"journal")
        (root / "directory.key").write_bytes(str(root).encode())
        for path in (root, root / ".shadow-128"):
            index = path / "indexes/profiles"
            index.mkdir(parents=True)
            (index / name).write_bytes(b"protected graph")

    generations = retention.directory_envelope_members(group)[2]
    graphs = {}
    for owner, path, identity in secondary_members(generations, roots):
        assert owner in roots and path.is_relative_to(owner)
        assert identity["kind"] == "leann_graph"
        assert identity["artifact_id"] == int(replicated)
        graphs[path] = dict(
            identity, path=str(path), envelope=str(owner / "directory.key")
        )
    assert len(graphs) == 4
    parents = _bind_index_owners(graphs.values())

    def check():
        verify_leann_inventory(
            roots, [*parents, *graphs.values()], "profiles", replicated=replicated
        )

    check()
    path = staged / ".shadow-128/indexes/profiles" / name
    original = graphs.pop(path)
    with pytest.raises(ValueError, match="missing LEANN graph in inventory"):
        check()
    graphs[path] = dict(graphs[live / path.relative_to(staged)], path=str(path))
    with pytest.raises(ValueError, match="unexpected LEANN graph or envelope"):
        check()
    graphs[path] = original
    (staged / "directory.key").write_bytes(b"new generation")
    with pytest.raises(ValueError, match="stale LEANN envelope"):
        check()


@pytest.mark.parametrize("replicated", [False, True])
def test_leann_inventory_requires_frozen_owner(tmp_path, replicated):
    from recovery.encrypted_indexes import verify_leann_inventory

    primary = tmp_path / "table-db"
    frozen = primary / ("frozen-archive-" + "ab" * 32)
    filename = "leann.replica" if replicated else "leann.store"
    copies = []
    for owner in (primary, frozen):
        path = owner / "indexes/profiles" / filename
        path.parent.mkdir(parents=True)
        path.touch()
        copies.append(
            dict(
                path=str(path),
                envelope=str(owner / "directory.key"),
                format="directory_index_artifact",
                index_name="profiles",
                artifact_id=int(replicated),
                kind="leann_graph",
            )
        )

    parent, key = _bind_index_owners(copies)

    def check(rows):
        verify_leann_inventory(
            [primary], [parent, *rows], "profiles", replicated=replicated
        )

    with pytest.raises(ValueError, match="missing retained LEANN envelope"):
        check(copies)
    check([key, *copies])
    live, archived = copies
    with pytest.raises(ValueError, match="audited primary"):
        check([key, live, dict(archived, recovery_profile=live["recovery_profile"])])
    with pytest.raises(ValueError, match="missing LEANN graph in inventory"):
        check([key, live])
    with pytest.raises(ValueError, match="unexpected LEANN graph or envelope"):
        check([key, live, dict(archived, envelope=live["envelope"])])
    with pytest.raises(ValueError, match="missing retained LEANN envelope"):
        check([dict(key, disposition="removed"), *copies])
    path.rename(path.with_suffix(".tmp"))
    with pytest.raises(ValueError, match="unexpected LEANN graph file"):
        check([key, live])


def test_native_leann_graph_inventory(tmp_path, capsys):
    if not os.environ.get("ANTFLY_BIN") or not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged CLI and embedded library")
    import antfly_embedded as af

    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    root = tmp_path.resolve()
    primary = root / "table-db"
    ring = root / "ring"
    ring.touch(mode=0o600)
    ring.write_text(
        json.dumps(dict(active="new", keys=[dict(id="new", key=secrets.token_hex(32))]))
    )
    with af.open(
        primary,
        storage=af.Storage.DIRECTORY,
        directory_owner="primary",
        directory_keyring=ring,
    ) as db:
        db.add_index(
            dict(
                name="profiles",
                kind="dense_vector",
                config_json=json.dumps(
                    dict(field="embedding", dims=3, external=True, algorithm="leann")
                ),
            )
        )
        db.batch(
            [
                af.WriteIntent(
                    key="one" if i == 0 else f"patient-{i}",
                    value=json.dumps(
                        {"_embeddings": {"profiles": [1, i / 270, (i % 7) / 7]}}
                    ).encode(),
                )
                for i in range(270)
            ],
            timestamp=1,
        )
        db.run_until_idle()
        db.add_index(dict(name="links", kind="graph", config_json="{}"))
        db.batch_json(
            {
                "inserts": {"two": {}},
                "graph_writes": [
                    dict(
                        index_name="links",
                        source="one",
                        target="two",
                        edge_type="cites",
                    )
                ],
                "sync_level": "full_index",
            }
        )
    from recovery.encrypted_indexes import (
        verify_graph_files,
        verify_leann_files,
        verify_leann_inventory,
    )

    verify_graph_files(binary, primary, "primary", ring)
    (graph,) = primary.rglob("leann.store")
    verify_leann_files(binary, primary, "primary", ring, "profiles", replicated=False)
    with pytest.raises(ValueError, match="missing live LEANN"):
        verify_leann_files(
            binary, primary, "primary", ring, "profiles", replicated=True
        )
    # A second writer role must not be accepted alongside the local graph.
    other = graph.with_name("leann.replica")
    other.write_bytes(graph.read_bytes())
    with pytest.raises(ValueError, match="unexpected LEANN writer"):
        verify_leann_files(
            binary, primary, "primary", ring, "profiles", replicated=False
        )
    graph.unlink()
    with pytest.raises(subprocess.CalledProcessError):
        verify_leann_files(
            binary, primary, "primary", ring, "profiles", replicated=True
        )
    other.rename(graph)
    envelope = primary / "directory.key"
    journal = primary / "change_journal/wal.protection"
    parent = dict(
        path=str(envelope),
        ref="primary",
        format="directory_key",
        owner="primary",
        sha256=collector.file_sha256(envelope).hex(),
        recovery_profile="current",
        inherited_journal_marker_sha256=collector.file_sha256(journal).hex(),
    )
    indexes = collector.ReplicaIndexes.for_keyring(binary, "current", ring)
    copies = [parent]
    snapshot = retention.directory_envelope_members(primary)
    indexes.extend(copies, snapshot[2], {primary: parent})
    indexes.finish()
    (member,) = [row for row in copies if row.get("kind") == "leann_graph"]
    assert Path(member["path"]) == graph
    assert member["artifact_id"] == 0 and member["index_name"] == "profiles"
    verify_leann_inventory([primary], copies, "profiles", replicated=False)
    for invalid in (
        [],
        [member, member],
        [dict(member, envelope="wrong")],
        [dict(member, artifact_id=1)],
    ):
        with pytest.raises(ValueError):
            verify_leann_inventory([primary], invalid, "profiles", replicated=False)
    profiles = root / "profiles.json"
    profiles.write_text(json.dumps(dict(current=dict(keyring=str(ring)))))
    source = root / "inventory.json"
    args = [
        str(source),
        "--antfly",
        str(binary),
        "--keyring-profiles",
        str(profiles),
        "--retiring-key",
        "new",
        "--directory-envelope-root",
        str(primary),
        "--require-key-descriptors",
    ]

    def audit():
        source.write_text(json.dumps(dict(version=1, copies=copies)))
        capsys.readouterr()
        code = retention.main(args)
        return code, json.loads(capsys.readouterr().out)

    code, report = audit()
    assert code == 1, [
        (item["ref"], item.get("reason"))
        for item in report["copies"]
        if item.get("reason")
    ]
    assert all(row["status"] == "requires_key" for row in report["copies"])
    # Fleet reconciliation may run after the volume has been detached.
    # Require the same coverage even if both the copy and its receipt vanish.
    raw = source.read_bytes()
    offline = root / "detached"
    primary.rename(offline)
    try:
        (coverage,) = report["directory_envelope_coverage"]
        pin = coverage["secondary_index_sha256"]
        assert len(bytes.fromhex(pin)) == 32
        report["copies"].reverse()
        fleet.match_local_inventory(raw, report, inventory_dir=root)
        control = next(c for c in report["copies"] if c.get("kind") == "wal_replay")
        encoded = control.pop("wal_control_hex")
        with pytest.raises(ValueError, match="WAL control evidence"):
            fleet.match_local_inventory(raw, report, inventory_dir=root)
        control["wal_control_hex"] = "00" * 84
        with pytest.raises(ValueError, match="WAL control digest"):
            fleet.match_local_inventory(raw, report, inventory_dir=root)
        control["wal_control_hex"] = encoded
        for replacement in (None, "00" * 32):
            if replacement is None:
                del coverage["secondary_index_sha256"]
            else:
                coverage["secondary_index_sha256"] = replacement
            with pytest.raises(ValueError, match="secondary index coverage"):
                fleet.match_local_inventory(raw, report, inventory_dir=root)
        coverage["secondary_index_sha256"] = pin
        missing = json.dumps(dict(version=1, copies=[c for c in copies if c != member]))
        trimmed = dict(
            report, copies=[r for r in report["copies"] if r["ref"] != member["ref"]]
        )
        with pytest.raises(ValueError, match="secondary index coverage"):
            fleet.match_local_inventory(missing, trimmed, inventory_dir=root)
        with pytest.raises(ValueError, match="covering directory root"):
            fleet.match_local_inventory(
                raw, dict(report, directory_envelope_coverage=[]), inventory_dir=root
            )
    finally:
        offline.rename(primary)
    archive = root / "snapshot"
    archived = archive / "primary-lsm"
    archived.mkdir(parents=True)
    (archived / "directory.key").write_bytes(envelope.read_bytes())
    projection = archive / "indexes/profiles/leann.store"
    projection.parent.mkdir(parents=True)
    projection.write_bytes(graph.read_bytes())
    sealed = collector.collect_sealed_indexes(
        binary, archived, "primary", ring, "current", "cut/"
    )
    assert sealed["copies"][1]["artifact_id"] == 0
    source.write_text(json.dumps(sealed))
    sealed_args = [str(archive) if arg == str(primary) else arg for arg in args]
    assert retention.main(sealed_args) == 1
    receipt = json.loads(capsys.readouterr().out)
    fleet.match_local_inventory(source.read_bytes(), receipt, inventory_dir=root)
    # A fresh filesystem digest cannot stand in for authentication of
    # a later encrypted graph page in an otherwise unchanged sealed cut.
    assert projection.stat().st_size > 8192
    entry = sealed["copies"][1]
    with projection.open("r+b") as stream:
        stream.seek(-1024, os.SEEK_END)
        byte = stream.read(1)
        stream.seek(-1, os.SEEK_CUR)
        stream.write(bytes([byte[0] ^ 1]))
    entry["sha256"] = collector.file_sha256(projection).hex()
    source.write_text(json.dumps(sealed))
    assert retention.main(sealed_args) == 2
    damaged = json.loads(capsys.readouterr().out)
    assert (
        next(r for r in damaged["copies"] if r["ref"] == entry["ref"])["status"]
        == "unverified"
    )
    # Even a valid control with a fresh inventory hash belongs to one lane.
    for kind in ("wal_protection", "wal_current", "wal_checkpoint", "wal_replay"):
        lanes = {row["lsm_scope"]: row for row in copies if row.get("kind") == kind}
        forward = lanes["graph_forward"]
        path = Path(forward["path"])
        original = path.read_bytes()
        reverse = Path(lanes["graph_reverse"]["path"]).read_bytes()
        assert original != reverse
        path.write_bytes(reverse)
        forward["sha256"] = collector.file_sha256(path).hex()
        status, failed = audit()
        assert status == 2
        assert (
            next(r for r in failed["copies"] if r["ref"] == forward["ref"])["status"]
            == "unverified"
        )
        path.write_bytes(original)
        forward["sha256"] = collector.file_sha256(path).hex()
    assert audit()[0] == 1
    member["artifact_id"] = 1
    assert audit()[0] == 2
    copies.remove(member)
    assert audit()[0] == 2


@pytest.mark.parametrize("lanes", [("forward", "reverse"), ("index", "wal"), ("",)])
def test_detached_index_members_must_remain_complete(tmp_path, lanes):
    from recovery.index_controls import check_detached_indexes

    root = tmp_path.resolve()
    index = root / "indexes" / "example"

    def check():
        check_detached_indexes(root, retention.directory_envelope_members(root)[2])

    for lane in lanes:
        (index / lane).mkdir(parents=True)
        (index / lane / "manifest.bin").touch()
    check()
    extra = index / "future-format"
    extra.touch()
    with pytest.raises(ValueError, match="unexpected sealed"):
        check()
    extra.unlink()
    (index / lanes[-1] / "manifest.bin").unlink()
    with pytest.raises(ValueError, match="incomplete sealed"):
        check()


@pytest.mark.parametrize(
    "fault",
    [None, "missing", "wrong_id", "zero", "truncated", "mixed", "sparse", "live"],
)
def test_native_dense_retained_manifest_pair(tmp_path, fault):
    import struct
    from recovery.index_controls import secondary_members

    root = tmp_path.resolve()
    store = root / ".repair-shadow-fresh-11-1/indexes/dense"
    store.mkdir(parents=True)
    if fault != "sparse":
        (store / "posting-segments").mkdir()
    if fault == "live":
        (store / "wal").mkdir()
    (store / "wal.protection").write_bytes(bytes(64))
    (store / "manifest-3.checkpoint").touch()
    if fault != "missing":
        header = struct.pack(
            "<8sQQ32x",
            b"AFDMSEG1",
            4 if fault == "wrong_id" else 3,
            0 if fault == "zero" else 31,
        )
        (
            store / ("manifest-4.journal" if fault == "mixed" else "manifest-3.journal")
        ).write_bytes(header[:17] if fault == "truncated" else header)
    generations = retention.directory_envelope_members(root)[2]
    members = secondary_members(generations, {root})
    if fault:
        with pytest.raises(ValueError):
            list(members)
        return
    assert [
        (row["kind"], row["sequence"], row["lsm_scope"]) for _, _, row in members
    ] == [
        ("wal_protection", 0, "hbc_compatibility"),
        ("checkpoint", 30, "hbc_compatibility"),
        ("journal", 31, "hbc_compatibility"),
    ]


@pytest.mark.parametrize("filename,writer", [("leann.store", 0), ("leann.replica", 1)])
@pytest.mark.parametrize(
    "fault", [None, "identity", "digest", "authentication", "exit"]
)
def test_sealed_graph_replica_identity(tmp_path, monkeypatch, filename, writer, fault):
    primary = tmp_path / "snapshot/primary-lsm"
    primary.mkdir(parents=True)
    envelope = primary / "directory.key"
    envelope.write_bytes(b"envelope")
    path = primary.parent / "indexes/profiles" / filename
    path.parent.mkdir(parents=True)
    path.write_bytes(b"graph")
    ring = tmp_path / "ring"
    ring.touch(mode=0o600)
    binary = tmp_path / "antfly"
    binary.touch()
    roles = []

    def native(command, timeout):
        role = int(command[-2])
        roles.append(role)
        if fault in ("exit", "authentication"):
            raise subprocess.CalledProcessError(2 if fault == "exit" else 1, command)
        return dict(
            format="directory_index_artifact",
            kind="leann_graph",
            artifact_id=1 - writer if fault == "identity" else role,
            index_name="profiles",
            index_cipher="aes256-gcm",
            sha256="cc" * 32
            if fault == "digest"
            else collector.file_sha256(path).hex(),
            envelope_sha256=collector.file_sha256(envelope).hex(),
        )

    monkeypatch.setattr(collector, "native_report", native)

    def resolve():
        result = collector.collect_sealed_indexes(
            binary, primary, "primary", ring, "current", "cut/"
        )
        _, graph = result["copies"]
        assert graph["path"] == str(path)
        return graph["artifact_id"]

    if fault in ("exit", "authentication"):
        with pytest.raises(subprocess.CalledProcessError):
            resolve()
    elif fault:
        with pytest.raises(ValueError, match="physical owner"):
            resolve()
    else:
        assert resolve() == writer
    assert roles == [writer]


def test_detached_posting_requires_both_control_files(tmp_path):
    from recovery.index_controls import check_detached_indexes

    root = tmp_path.resolve()
    store = root / "indexes/dense/posting-segments"
    store.mkdir(parents=True)
    current = store / "CURRENT"
    marker = store / "AUTHORITY"
    current.touch()
    marker.touch()
    check_detached_indexes(root, {current, marker})
    for missing in (current, marker):
        with pytest.raises(ValueError, match="sealed"):
            check_detached_indexes(root, {current, marker} - {missing})


@pytest.mark.parametrize("lane", ["main", "changefeed"])
@pytest.mark.parametrize("store_path", ["links/forward", "terms", "body/wal"])
def test_secondary_wal_requires_its_own_control(tmp_path, lane, store_path):
    from recovery.index_controls import secondary_members, secondary_commitment

    root = tmp_path.resolve()
    primary = root / "table-db"
    store = primary / "indexes" / store_path
    wal = store / "wal"
    directory = wal if lane == "main" else wal / "replay"
    directory.mkdir(parents=True)
    key = primary / "directory.key"
    key.touch()
    marker = store / "wal.protection"
    marker.write_bytes(bytes(64))
    current = wal / "index"
    replay = wal / "replay.index"
    current.write_bytes(bytes(16) + bytes([1]) + bytes(51))
    replay.write_bytes(bytes(16) + (1).to_bytes(8, "little") * 2 + bytes(52))
    segment = directory / "00000000000000000001.log"
    segment.touch()

    def collect():
        return list(
            secondary_members(retention.directory_envelope_members(root)[2], {primary})
        )

    copies = [
        dict(
            format="directory_key",
            path=str(key),
            owner="table",
            sha256="aa" * 32,
            secondary_index_version=6,
        )
    ]
    results = {}
    for _, path, identity in collect():
        if path == segment:
            assert identity["lane"] == lane
        copies.append(
            dict(
                identity,
                path=str(path),
                ref=str(path),
                owner="table",
                envelope=str(key),
                envelope_sha256="aa" * 32,
            )
        )
        copies[-1]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        receipt = results[str(path)] = dict(status="requires_key")
        if path in (current, replay):
            receipt["wal_control_hex"] = path.read_bytes().hex()
        if path == segment:
            receipt.update(size_bytes=0, wal_cipher_counts={"aes256-gcm": 0})
    assert secondary_commitment(root, root, copies, results)
    for field, value in (("index_name", "other"), ("lsm_scope", "graph_reverse")):
        changed = [
            dict(row, **{field: value}) if "lsm_scope" in row else row for row in copies
        ]
        with pytest.raises(ValueError, match="store scope"):
            secondary_commitment(root, root, changed, results)
    control = current if lane == "main" else replay
    without = [item for item in copies if item["path"] != str(control)]
    with pytest.raises(ValueError, match="WAL control"):
        secondary_commitment(root, root, without, results)
    control.unlink()
    with pytest.raises(ValueError, match="WAL control"):
        collect()


@pytest.mark.parametrize(
    "fault", [None, "main", "replay", "count", "extent", "retired", "oversize"]
)
def test_secondary_wal_cut_reconciles_closed_segments_and_committed_frames(
    tmp_path, fault
):
    import struct
    from recovery.index_controls import SecondaryInventory, secondary_commitment

    root = tmp_path.resolve()
    primary = root / "table-db"
    store = primary / "indexes/links/forward"
    wal = store / "wal"
    (wal / "replay").mkdir(parents=True)
    key = primary / "directory.key"
    key.touch()
    audit = SecondaryInventory()
    copies = []
    receipts = {}

    def declare(item, receipt):
        ref = item["path"]
        item.update(
            ref=ref,
            sha256=hashlib.sha256(Path(ref).read_bytes()).hexdigest()
            if ref != str(key)
            else item["sha256"],
        )
        receipts[ref] = receipt
        copies.append(item)
        audit.register(root, item, receipt)

    declare(
        dict(
            format="directory_key",
            path=str(key),
            owner="table",
            sha256="aa" * 32,
            secondary_index_version=6,
        ),
        {},
    )

    def register(path, data, **identity):
        path.write_bytes(data)
        receipt = dict(status="requires_key", wal_cipher_counts={"aes256-gcm": 1})
        declare(
            dict(
                path=str(path),
                owner="table",
                envelope=str(key),
                envelope_sha256="aa" * 32,
                index_name="links",
                lsm_scope="graph_forward",
                **identity,
            ),
            receipt,
        )

    def control(path, kind, data):
        register(
            path,
            data,
            format="directory_manifest_artifact",
            kind=kind,
            manifest_id=0,
            sequence=0,
        )

    control(store / "wal.protection", "wal_protection", bytes(64))
    control(
        wal / "index",
        "wal_current",
        struct.pack("<16xQQ36x", 2**64 - 1 if fault == "oversize" else 3, 0),
    )
    control(wal / "checkpoint.index", "wal_checkpoint", struct.pack("<16xQQ36x", 2, 1))
    control(
        wal / "replay.index",
        "wal_replay",
        struct.pack(
            "<16xQQQQ36x",
            2,
            4 if fault == "count" else 3,
            1,
            9 if fault == "extent" else 8,
        ),
    )
    for n in (1, 2):
        if not (n == 1 and fault == "retired" or n == 2 and fault == "main"):
            register(
                wal / f"{n:020d}.log",
                bytes(8),
                format="directory_wal_segment",
                lane="main",
                segment=n,
            )
        if not (n == 1 and fault == "replay"):
            register(
                wal / "replay" / f"{n:020d}.log",
                bytes(8),
                format="directory_wal_segment",
                lane="changefeed",
                segment=n,
            )
    generations = retention.directory_envelope_members(root)[2]
    if fault in (None, "retired"):
        audit.verify(generations, collect_wal=True)
        audit.verify(generations)
        for path, field, wrong in (
            (wal / "index", "wal_control_hex", "00" * 68),
            (wal / f"{2:020d}.log", "size_bytes", 7),
        ):
            row = receipts[str(path)]
            original = row[field]
            row[field] = wrong
            with pytest.raises(ValueError, match="differs from audit"):
                audit.verify(generations)
            assert row[field] == wrong
            row[field] = original
        primary.rename(root / "detached")
        pin = secondary_commitment(root, root, copies, receipts)
        for filename in (wal / f"{2:020d}.log", wal / "replay" / f"{1:020d}.log"):
            trimmed = [row for row in copies if row["path"] != str(filename)]
            with pytest.raises(ValueError, match="incomplete secondary index"):
                secondary_commitment(root, root, trimmed, receipts)
        active = receipts[str(wal / "replay" / f"{2:020d}.log")]
        for field, value in (
            ("size_bytes", 7),
            ("size_bytes", True),
            ("wal_cipher_counts", {"aes256-gcm": 2}),
            ("wal_cipher_counts", {"aes256-gcm": True}),
        ):
            previous = active[field]
            active[field] = value
            with pytest.raises(ValueError, match="secondary index"):
                secondary_commitment(root, root, copies, receipts)
            active[field] = previous
        closed = receipts[str(wal / f"{2:020d}.log")]
        closed["wal_cipher_counts"] = {"aes256-gcm": 2}
        assert secondary_commitment(root, root, copies, receipts) != pin
    else:
        with pytest.raises(ValueError, match="incomplete secondary index"):
            audit.verify(generations, collect_wal=True)


@pytest.mark.parametrize("shadow", ["", ".repair-shadow-fresh-11-1"])
@pytest.mark.parametrize(
    "unknown",
    [
        "future.payload",
        ".antfly-generation-directory",
        "segments/partial",
        "forward/runs/index",
        "forward/wal/unknown",
        "forward/wal.protection",
        "forward/wal/index",
        "forward/wal/checkpoint.index",
        "forward/wal/replay.index",
        "forward/wal/replay-main.segments",
        "forward/wal/replay.segments",
        "forward/writer.lock",
        "forward/wal.lock",
    ],
)
def test_live_index_disallows_unregistered_files(tmp_path, shadow, unknown):
    from recovery.index_controls import secondary_members

    root = tmp_path.resolve()
    index = root / shadow / "indexes/graph"
    store = index / "forward"
    (store / "wal").mkdir(parents=True)
    (store / "wal.protection").write_bytes(bytes(64))
    (store / "writer.lock").touch()
    (store / "wal/index").write_bytes(bytes(68))
    (store / "wal/checkpoint.index").write_bytes(bytes(68))
    (store / "wal/replay.index").write_bytes(bytes(84))
    generations = retention.directory_envelope_members(root)[2]
    assert {entry[2]["kind"] for entry in secondary_members(generations, {root})} == {
        "wal_protection",
        "wal_current",
        "wal_checkpoint",
        "wal_replay",
    }
    extra = index / unknown
    extra.parent.mkdir(exist_ok=True)
    extra.write_bytes(b"unregistered")
    generations = retention.directory_envelope_members(root)[2]
    with pytest.raises(
        ValueError,
        match="unrecognized secondary index file|invalid secondary index WAL control",
    ):
        list(secondary_members(generations, {root}))


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "moved",
        "wrong_index",
        "wrong_table",
        "empty",
        "invalid",
        "missing_manifest",
        "native",
        "wrong_digest",
    ],
)
def test_active_index_root_requires_its_audited_generation(tmp_path, fault):
    from recovery.index_controls import SecondaryInventory, secondary_commitment

    root = tmp_path.resolve()
    primary = root / "group-1/table-db"
    peer = root / "group-2/table-db"
    pointer = primary / "indexes/graph/.antfly-active-index-root"
    relative = ".repair-shadow-12-0/indexes/graph"
    generation = (peer if fault == "wrong_table" else primary) / relative
    if fault == "moved":
        generation = primary / ".repair-shadow-13-0/indexes/graph"
    elif fault == "wrong_index":
        generation = generation.with_name("other")
    target = generation / "leann.store"
    generation.mkdir(parents=True)
    (generation / ".antfly-generation-directory").touch()
    (generation.parent / ".antfly-generation-directory").touch()
    pointer.parent.mkdir(parents=True)
    pointer.write_bytes(b"authenticated pointer fixture")
    digest = hashlib.sha256(relative.encode()).hexdigest()
    copies = []
    results = {}
    inventory = SecondaryInventory()

    def add(path, result=None, **fields):
        ref = str(path)
        item = dict(path=ref, ref=ref, sha256="aa" * 32, owner="table", **fields)
        copies.append(item)
        results[ref] = dict(status="requires_key", **(result or {}))
        inventory.register(root, item, results[ref])

    for table in (primary, peer):
        table.mkdir(parents=True, exist_ok=True)
        key = table / "directory.key"
        key.touch()
        add(key, format="directory_key", secondary_index_version=6)
    add(
        pointer,
        {}
        if fault == "missing"
        else dict(
            target_sha256="bad" if fault == "invalid" else digest,
            native_v2=fault == "native",
        ),
        format="directory_index_artifact",
        kind="active_index_root",
        artifact_id=0,
        index_name="graph",
        envelope=str(primary / "directory.key"),
        envelope_sha256="aa" * 32,
    )
    if fault != "missing_manifest":
        ready = generation / ".antfly-index-generation"
        ready.touch()
        table = peer if fault == "wrong_table" else primary
        actual = hashlib.sha256(str(generation.relative_to(table)).encode()).hexdigest()
        add(
            ready,
            dict(
                target_sha256="aa" * 32 if fault == "wrong_digest" else actual,
                native_v2=False,
            ),
            format="directory_index_artifact",
            kind="index_generation",
            artifact_id=0,
            index_name=generation.name,
            envelope=str(table / "directory.key"),
            envelope_sha256="aa" * 32,
        )
    if fault != "empty":
        target.touch()
        add(
            target,
            format="directory_index_artifact",
            kind="leann_graph",
            artifact_id=0,
            index_name=generation.name,
            envelope=str(
                (peer if fault == "wrong_table" else primary) / "directory.key"
            ),
            envelope_sha256="aa" * 32,
        )
    generations = retention.directory_envelope_members(root)[2]
    if fault:
        with pytest.raises(ValueError, match="active index"):
            inventory.verify(generations)
        with pytest.raises(ValueError, match="active index"):
            secondary_commitment(root, root, copies, results)
    else:
        inventory.verify(generations)
        assert secondary_commitment(root, root, copies, results)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "no_pin",
        "different",
        "other_generation",
        "construction_pointer",
        "construction_manifest",
        "wrong_format",
        "invalid_pin",
        "unknown_status",
    ],
)
def test_native_index_pointer_requires_same_generation_posting_authority(
    tmp_path, fault
):
    from recovery.index_controls import PublishedRoots

    shadow = ".repair-shadow-fresh-1-2/indexes/dense"
    target = hashlib.sha256(shadow.encode()).hexdigest()
    published = PublishedRoots()
    for kind, path in (
        ("active_index_root", "indexes/dense/.antfly-active-index-root"),
        ("index_generation", shadow + "/.antfly-index-generation"),
    ):
        published.record(
            tmp_path,
            tmp_path / path,
            dict(
                format="directory_index_artifact",
                artifact_id=0,
                kind=kind,
                index_name="dense",
            ),
            dict(
                status="requires_key",
                target_sha256=target,
                native_v2=not (
                    (kind == "active_index_root" and fault == "construction_pointer")
                    or (kind == "index_generation" and fault == "construction_manifest")
                ),
            ),
        )
    current = tmp_path / shadow / "posting-segments/CURRENT"
    if fault == "other_generation":
        current = tmp_path / ".repair-shadow-3/indexes/dense/posting-segments/CURRENT"
    item = dict(
        format="directory_index_control", kind="hbc_posting", index_name="dense"
    )
    if fault == "wrong_format":
        item["format"] = "directory_index_artifact"
    pin = "invalid" if fault == "invalid_pin" else "bc" * 32
    if fault != "no_pin":
        item["authority_sha256"] = pin
    published.record(
        tmp_path,
        current,
        item,
        dict(
            status="unknown" if fault == "unknown_status" else "requires_key",
            authority_sha256="ab" * 32 if fault == "different" else pin,
        ),
    )
    if fault:
        with pytest.raises(ValueError, match="missing authenticated active index"):
            published.verify()
    else:
        published.verify()


@pytest.mark.parametrize("family", ["graph", "text"])
@pytest.mark.parametrize("mode", ["live", "checkpoint"])
@pytest.mark.parametrize(
    "fault", [None, "first", "second", "retained", "bare_wal", "mixed"]
)
def test_published_index_needs_both_authenticated_stores(tmp_path, family, mode, fault):
    from recovery.index_controls import SecondaryInventory, secondary_commitment

    root = tmp_path.resolve()
    primary = root / "table-db"
    parent = primary / "indexes/search"
    parent.mkdir(parents=True)
    shadow = primary / ".repair-shadow-12-0/indexes/search"
    shadow.mkdir(parents=True)
    digest = hashlib.sha256(str(shadow.relative_to(primary)).encode()).hexdigest()
    key = primary / "directory.key"
    key.touch()
    copies = []
    results = {}
    mounted = SecondaryInventory()

    def register(path, fmt, **fields):
        item = dict(
            ref=str(path),
            path=str(path),
            format=fmt,
            owner="table",
            sha256="aa" * 32,
            **fields,
        )
        receipt = dict(status="verified_other_key")
        if path != key:
            item.update(
                envelope=str(key), envelope_sha256="aa" * 32, index_name="search"
            )
        if fields.get("kind") in {"index_generation", "active_index_root"}:
            receipt.update(target_sha256=digest, native_v2=False)
        results[str(path)] = receipt
        copies.append(item)
        mounted.register(root, item, receipt)

    register(key, "directory_key", secondary_index_version=6)
    for path, kind in (
        (parent / ".antfly-active-index-root", "active_index_root"),
        (shadow / ".antfly-index-generation", "index_generation"),
    ):
        path.touch()
        register(path, "directory_index_artifact", kind=kind, artifact_id=0)
    lanes = (
        [("forward", "graph_forward"), ("reverse", "graph_reverse")]
        if family == "graph"
        else [("index", "text_catalog"), ("wal", "text_wal")]
    )
    if fault == "mixed":
        lanes.append(
            ("index", "text_catalog")
            if family == "graph"
            else ("forward", "graph_forward")
        )
    for i, (lane, scope) in enumerate(lanes):
        if fault == ("first" if i == 0 else "second"):
            continue
        target = shadow / lane
        if fault == "retained" and i == 1:
            target = primary / ".repair-shadow-11-0/indexes/search" / lane
        target.mkdir(parents=True)
        if mode == "live" or (fault == "bare_wal" and i == 1):
            marker = target / "wal.protection"
            marker.write_bytes(bytes(64))
            register(
                marker,
                "directory_manifest_artifact",
                kind="wal_protection",
                manifest_id=0,
                sequence=0,
                lsm_scope=scope,
            )
        if fault == "bare_wal" and i == 1:
            segment = target / "wal/00000000000000000001.log"
            segment.parent.mkdir()
            segment.touch()
            current = segment.parent / "index"
            current.write_bytes(bytes(16) + bytes([1]) + bytes(51))
            register(
                current,
                "directory_manifest_artifact",
                kind="wal_current",
                manifest_id=0,
                sequence=0,
                lsm_scope=scope,
            )
            copies[-1]["sha256"] = hashlib.sha256(current.read_bytes()).hexdigest()
            register(
                segment,
                "directory_wal_segment",
                lane="main",
                segment=1,
                lsm_scope=scope,
            )
            results[str(segment)]["wal_cipher_counts"] = {"aes256-gcm": 0}
            continue
        descriptor = target / "manifest.bin"
        descriptor.write_bytes(b"AFDMCK04" + bytes(80))
        if mode == "live":
            register(
                descriptor,
                "directory_manifest_artifact",
                kind="sealed",
                manifest_id=0,
                sequence=0,
                lsm_scope=scope,
            )
        else:
            register(target, "directory_index_checkpoint", lsm_scope=scope)
    generations = retention.directory_envelope_members(root)[2]
    if fault:
        with pytest.raises(ValueError, match="active index"):
            mounted.verify(generations, collect_wal=True)
        with pytest.raises(ValueError, match="active index"):
            secondary_commitment(root, root, copies, results)
    else:
        mounted.verify(generations, collect_wal=True)
        assert secondary_commitment(root, root, copies, results)
        if mode == "live":
            missing = [item for item in copies if item["path"] != str(marker)]
            with pytest.raises(ValueError, match="protection marker"):
                secondary_commitment(root, root, missing, results)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "owner",
        "envelope",
        "envelope_sha256",
        "recovery_profile",
        "duplicate_primary",
        "missing_envelope",
    ],
)
def test_posting_current_bound_to_physical_primary(tmp_path, fault):
    from recovery.index_controls import SecondaryInventory, secondary_commitment

    root = tmp_path.resolve()
    primary = root / "table-db"
    current = primary / "indexes/dense/posting-segments/CURRENT"
    current.parent.mkdir(parents=True)
    current.touch()
    key = primary / "directory.key"
    key.touch()
    parent = dict(
        format="directory_key",
        path="table-db/directory.key",
        owner="table",
        sha256="aa" * 32,
        secondary_index_version=6,
        recovery_profile="local",
    )
    item = dict(
        format="directory_index_control",
        ref="posting",
        path=str(current.relative_to(root)),
        kind="hbc_posting",
        index_name="dense",
        envelope=parent["path"],
        envelope_sha256=parent["sha256"],
        owner="table",
        recovery_profile="local",
    )
    copies = [parent, item]
    if fault == "duplicate_primary":
        copies.append(dict(parent))
    elif fault == "missing_envelope":
        del item["envelope"]
    elif fault:
        item[fault] = "other"
    results = {"posting": dict(status="verified")}

    def check_mounted():
        mounted = SecondaryInventory()
        for copy in copies:
            mounted.register(root, copy, results["posting"])
        mounted.verify(retention.directory_envelope_members(root)[2])

    if fault:
        with pytest.raises(ValueError, match="audited primary|duplicate index owner"):
            check_mounted()
        with pytest.raises(ValueError, match="audited primary|duplicate index owner"):
            secondary_commitment(root, root, copies, results)
    else:
        check_mounted()
        assert secondary_commitment(root, root, copies, results)


@pytest.mark.parametrize("sealed", [False, True])
def test_repair_checkpoint_only_primary(tmp_path, sealed):
    from recovery.index_controls import SecondaryInventory, secondary_commitment
    from recovery.retained_inventory import directory_envelope_members, inventory

    root = tmp_path.resolve()
    table = root / ("snapshot" if sealed else "table-db")
    primary = table / "primary-lsm" if sealed else table
    primary.mkdir(parents=True)
    envelope = primary / "directory.key"
    envelope.write_bytes(b"wrapped key")
    repair = table / "index_repair.checkpoint"
    repair.write_bytes(b"checkpoint fixture")
    binary, ring = root / "cli", root / "ring"
    binary.touch()
    ring.touch()

    def collect():
        if sealed:
            return collector.collect_sealed_indexes(
                binary, primary, "owner", ring, "profile", ""
            )
        return collector.collect(binary, primary, "owner", ring, profile="profile")

    manifest = collect()
    key, item = manifest["copies"]
    assert item["envelope"] == str(envelope)
    assert item["kind"] == "index_repair" and item["artifact_id"] == 0
    assert item["sha256"] == hashlib.sha256(repair.read_bytes()).hexdigest()
    results = {
        row["ref"]: dict(status="verified_other_key", index_cipher="aes256-gcm")
        for row in (key, item)
    }
    generations = directory_envelope_members(table)[2]
    scan = SecondaryInventory()
    scan.register(root, key, results[key["ref"]])
    with pytest.raises(ValueError, match="missing or duplicated"):
        scan.verify(generations)
    scan.register(root, item, results[item["ref"]])
    scan.verify(generations)
    assert secondary_commitment(
        root, root, [key, item], results
    ) != secondary_commitment(root, root, [key], results)
    for changes in (
        {"artifact_id": 1},
        {"index_name": "wrong"},
        {"shard": 0},
        {"lsm_scope": "sparse"},
    ):
        with pytest.raises(ValueError):
            inventory(json.dumps(dict(version=1, copies=[key, dict(item, **changes)])))
    for changes in ({"path": str(table / "other")}, {"kind": "directory_run"}):
        with pytest.raises(ValueError, match="invalid index repair receipt"):
            secondary_commitment(root, root, [key, dict(item, **changes)], results)
    (table / "index_repair.checkpoint.tmp-index-repair").touch()
    with pytest.raises(ValueError, match="unfinished"):
        collect()


@pytest.mark.parametrize("lane", ["source-vectors", "vector-blocks"])
@pytest.mark.parametrize("staged", [False, True])
def test_shadow_vectors_require_their_physical_key_and_detached_membership(
    tmp_path, lane, staged
):
    from recovery.index_controls import native_member, secondary_commitment

    root = tmp_path.resolve()
    primary = root / ("table-db.restore-stage-a-2" if staged else "table-db")
    shadow = primary / ".repair-shadow-1-2"
    path = shadow / lane / "block-1-0.afvb"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"retained")
    key = primary / "directory.key"
    envelopes, required, *_ = retention.directory_envelope_members(root)
    assert key in required - envelopes
    key.write_bytes(b"key")
    parent = dict(
        ref="owner",
        format="directory_key",
        path=str(key),
        owner="table",
        sha256=collector.file_sha256(key).hex(),
    )
    item = dict(
        ref="shadow",
        path=str(path),
        owner="table",
        envelope=str(key),
        sha256=collector.file_sha256(path).hex(),
        envelope_sha256=parent["sha256"],
        **native_member(path),
    )
    results = {"shadow": dict(status="verified_other_key")}
    digest = secondary_commitment(root, root, [parent, item], results)
    assert digest != secondary_commitment(root, root, [parent], {})
    moved = dict(item, envelope=str(root / "other/directory.key"))
    with pytest.raises(ValueError, match="differs from audited primary"):
        secondary_commitment(root, root, [parent, moved], results)


@pytest.mark.parametrize(
    "fault", [None, "missing", "wrong_key", "other_scope", "empty_wal"]
)
def test_overlapping_mount_cannot_complete_vector_inventory(tmp_path, fault):
    from recovery.index_controls import native_member

    root = tmp_path.resolve()
    primary = root / "table-db"
    store = primary / ".repair-shadow-1-2/source-vectors"
    store.mkdir(parents=True)
    key = primary / "directory.key"
    key.write_bytes(b"owner")
    block = store / "block-3-4.afvb"
    block.write_bytes(b"payload")
    if fault == "empty_wal":
        (store / "wal-1.afvw").touch()

    parent = dict(
        ref="primary",
        path=str(key),
        owner="table",
        format="directory_key",
        sha256=collector.file_sha256(key).hex(),
        secondary_index_version=6,
    )
    item = dict(
        ref="block",
        path=str(block),
        owner="table",
        envelope=str(key),
        envelope_sha256=parent["sha256"],
        sha256=collector.file_sha256(block).hex(),
        **native_member(block),
    )
    combined = SnapshotPaths()
    for scope in ("first", "other"):
        pins = SnapshotPaths()
        pins.register(root, parent, {})
        member = item
        if scope == "first":
            if fault == "missing":
                combined.include(pins)
                continue
            if fault == "wrong_key":
                member = dict(item, envelope=str(root / "wrong/directory.key"))
            if fault == "other_scope":
                member = dict(item, recovery_profile="other")
        pins.register(root, member, {})
        combined.include(pins)

    def check():
        return verify_mounted_files(
            {root: "restored"}, {"restored"}, combined.envelopes, inventory=combined
        )

    if fault in (None, "empty_wal"):
        assert check()["verified_payloads"] == 1
    else:
        with pytest.raises(ValueError, match="physical primary scope|audited primary"):
            check()


@pytest.mark.parametrize("staged", [False, True])
def test_text_inventory_distinguishes_nested_frozen_owner(tmp_path, staged):
    from recovery.encrypted_indexes import text_segments, verify_text_inventory

    table = tmp_path / ("table-db.restore-stage-1-a" if staged else "table-db")
    frozen = table / ("frozen-archive-" + "af" * 32)
    copies = []
    for owner in (table, frozen):
        for root in (owner, owner / ".repair-shadow-2-1"):
            segment = root / "indexes/body/segments/1.seg"
            segment.parent.mkdir(parents=True)
            segment.write_bytes(b"fixture")
            copies.append(
                dict(
                    format="directory_index_artifact",
                    kind="text_segment",
                    artifact_id=1,
                    index_name="body",
                    path=str(segment),
                    envelope=str(owner / "directory.key"),
                )
            )
    assert set(text_segments(table, "body")) == {
        Path(row["path"]) for row in copies[:2]
    }
    assert set(text_segments(frozen, "body")) == {
        Path(row["path"]) for row in copies[2:]
    }
    copies.extend(_bind_index_owners(copies))
    for roots in ([table], [table, frozen], [frozen, table]):
        with pytest.raises(ValueError, match="missing retained text envelope"):
            verify_text_inventory(roots, copies[:-1], "body")
        verify_text_inventory(roots, copies, "body")
    changed = [*copies]
    changed[2] = dict(copies[2], disposition="destroyed")
    with pytest.raises(ValueError, match="missing text segment in inventory"):
        verify_text_inventory([table], changed, "body")
    changed[2] = dict(copies[2], envelope=str(table / "directory.key"))
    with pytest.raises(ValueError, match="unexpected text segment or envelope"):
        verify_text_inventory([table], changed, "body")
    for row in copies[:2]:
        Path(row["path"]).unlink()
    with pytest.raises(ValueError, match="missing text segments"):
        verify_text_inventory([table], copies[2:], "body")


@pytest.mark.parametrize("other", ["shadow", "frozen"])
def test_graph_probe_requires_both_directions_in_one_physical_generation(
    tmp_path, monkeypatch, other
):
    from recovery import encrypted_indexes

    binary, ring = tmp_path / "antfly", tmp_path / "keyring"
    binary.touch()
    ring.touch()
    owner = tmp_path / "table-db"
    alternate = owner / (
        ".repair-shadow-1-0" if other == "shadow" else "frozen-archive-" + "ab" * 32
    )

    def lane(root, direction):
        store = root / "indexes/links" / direction
        (store / "runs").mkdir(parents=True)
        (store / "wal.protection").write_bytes(bytes(64))
        (store / "runs/1.tbl").touch()

    lane(owner, "forward")
    lane(alternate, "reverse")
    seen = []

    def verify(binary, primary, expected, ring, name, command, path, *args):
        seen.append(path)
        if command == "manifest":
            return dict(
                format="directory_manifest_artifact",
                kind="wal_protection",
                lsm_scope=args[4],
                index_name=name,
                sequence=0,
                manifest_id=0,
                aes256_gcm_frames=0,
            )
        return dict(
            format="directory_index_artifact",
            kind="lsm_run",
            lsm_scope=args[4],
            index_name=name,
            artifact_id=1,
            index_cipher="aes256-gcm",
        )

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    with pytest.raises(ValueError, match="different generations|missing graph_reverse"):
        encrypted_indexes.verify_graph_files(binary, owner, "table", ring)
    lane(owner, "reverse")
    encrypted_indexes.verify_graph_files(binary, owner, "table", ring)
    assert any(path.is_relative_to(alternate) for path in seen) == (other == "shadow")


@pytest.mark.parametrize("lane,suffix", [("segments", ".seg"), ("runs", ".tbl")])
@pytest.mark.parametrize(
    "fault", ["alias", "id", "index", "suffix", "overflow", "kind"]
)
def test_repaired_payload_identity_after_volume_detachment(
    tmp_path, lane, suffix, fault
):
    from recovery.index_controls import secondary_commitment, secondary_members

    base = tmp_path.resolve()
    table = base / "table-db"
    key = dict(
        format="directory_key",
        path=str(table / "directory.key"),
        owner="primary",
        sha256="af" * 32,
    )
    copies = [key]
    for i, root in enumerate((table, table / ".repair-shadow-7-1")):
        store = root / "indexes/terms"
        target = store / lane / ("1" + suffix)
        target.parent.mkdir(parents=True)
        target.touch()
        common = dict(
            owner=key["owner"],
            envelope=key["path"],
            envelope_sha256=key["sha256"],
            index_name="terms",
        )
        if lane == "runs":
            common["lsm_scope"] = "sparse"
            copies.append(
                dict(
                    common,
                    ref=f"manifest{i}",
                    path=str(store / "manifest.bin"),
                    format="directory_manifest_artifact",
                    kind="sealed",
                    manifest_id=0,
                    sequence=0,
                )
            )
            copies.append(
                dict(
                    common,
                    ref=f"marker{i}",
                    path=str(store / "wal.protection"),
                    format="directory_manifest_artifact",
                    kind="wal_protection",
                )
            )
        copies.append(
            dict(
                common,
                ref=f"payload{i}",
                path=str(target),
                format="directory_index_artifact",
                kind="text_segment" if lane == "segments" else "lsm_run",
                artifact_id=1,
            )
        )
    results = {
        item["ref"]: dict(status="verified", index_cipher="aes256-gcm")
        for item in copies[1:]
    }
    assert secondary_commitment(base, base, copies, results)
    item = copies[-1]
    if fault == "alias":
        alias = target.with_name("01" + suffix)
        alias.touch()
        with pytest.raises(ValueError, match="duplicate index payload"):
            list(secondary_members({target: None, alias: None}, {table}))
        copies.append(dict(item, path=str(alias), ref="alias"))
        results["alias"] = results[item["ref"]]
    elif fault == "id":
        item["artifact_id"] = 2
    elif fault == "index":
        item["index_name"] = "other"
    elif fault == "suffix":
        item["path"] += ".tmp"
    elif fault == "kind":
        item["kind"] = "leann_graph"
    else:
        item.update(path=str(target.with_name(str(2**64) + suffix)), artifact_id=2**64)
    table.rename(base / "detached")
    with pytest.raises(
        ValueError, match="index payload|store scope|secondary index identity"
    ):
        secondary_commitment(base, base, copies, results)


@pytest.mark.parametrize(
    "extra", ["1.seg.tmp", "01.seg", "unknown", "subdirectory", "link"]
)
def test_text_probe_does_not_skip_unverified_retained_files(tmp_path, extra):
    from recovery.encrypted_indexes import text_segments

    table = tmp_path / "table-db"
    files = []
    for root in (table, table / ".repair-shadow-7-1"):
        segment = root / "indexes/body/segments/1.seg"
        segment.parent.mkdir(parents=True)
        segment.touch()
        files.append(segment)
    assert text_segments(table, "body") == sorted(files)
    path = segment.parent / extra
    if extra == "subdirectory":
        path.mkdir()
    elif extra == "link":
        path.symlink_to(files[0])
    else:
        path.touch()
    with pytest.raises(ValueError, match="index payload"):
        text_segments(table, "body")


def _detached_secondary(tmp_path, *, sealed=False):
    primary = tmp_path / ("snapshot" if sealed else "table-db")
    envelope = primary / ("primary-lsm/directory.key" if sealed else "directory.key")
    parent = dict(
        format="directory_key", owner="table", path=str(envelope), sha256="12" * 32
    )
    member = dict(
        owner="table",
        envelope=str(envelope),
        envelope_sha256=parent["sha256"],
        index_name="terms",
    )
    root = primary if sealed else primary / ".repair-shadow-12-2"
    return root / "indexes/terms", parent, member


@pytest.mark.parametrize("scope", ["sparse", "graph_forward", "hbc_compatibility"])
@pytest.mark.parametrize("retained", [True, False])
def test_detached_run_needs_its_own_manifest(tmp_path, scope, retained):
    from recovery.index_controls import secondary_commitment

    shadow, parent, member = _detached_secondary(tmp_path)
    live = tmp_path / "table-db/indexes/terms"
    copies = [parent]
    results = {}

    def register(store, filename, kind, fmt="directory_manifest_artifact", **extra):
        path = store / filename
        item = dict(
            member,
            ref=str(path),
            path=str(path),
            lsm_scope=scope,
            format=fmt,
            kind=kind,
            **extra,
        )
        copies.append(item)
        results[item["ref"]] = dict(status="verified")
        return item

    def check():
        return secondary_commitment(tmp_path, tmp_path, list(reversed(copies)), results)

    for generation in (live, shadow):
        store = generation / "forward" if scope == "graph_forward" else generation
        register(store, "wal.protection", "wal_protection", manifest_id=0, sequence=0)
        manifest = register(store, "manifest.bin", "sealed", manifest_id=0, sequence=0)
        register(
            store, "runs/1.tbl", "lsm_run", "directory_index_artifact", artifact_id=1
        )
        if (generation == shadow) == retained:
            selected = store
            missing = manifest

    assert check()
    copies.remove(missing)
    with pytest.raises(ValueError, match="secondary index run manifest"):
        check()
    if scope == "hbc_compatibility":
        # A native posting generation may retain an old checkpoint pair,
        # but such a pair cannot account for a compatibility store with runs.
        register(
            selected, "manifest-3.checkpoint", "checkpoint", manifest_id=3, sequence=30
        )
        register(selected, "manifest-3.journal", "journal", manifest_id=3, sequence=31)
        with pytest.raises(ValueError, match="secondary index run manifest"):
            check()


@pytest.mark.parametrize("sealed", [False, True])
@pytest.mark.parametrize("writer", [0, 1])
def test_detached_leann_writer_identity(tmp_path, sealed, writer):
    from recovery.index_controls import secondary_commitment

    store, parent, member = _detached_secondary(tmp_path, sealed=sealed)
    name = "leann.replica" if writer else "leann.store"
    item = dict(
        member,
        format="directory_index_artifact",
        kind="leann_graph",
        artifact_id=writer,
        path=str(store / name),
        ref="leann",
    )
    rows = dict(leann=dict(status="verified", index_cipher="aes256-gcm"))

    def check(**changes):
        return secondary_commitment(
            tmp_path, tmp_path, [parent, dict(item, **changes)], rows
        )

    assert check()
    for change in (
        dict(artifact_id=1 - writer),
        dict(artifact_id=2),
        dict(artifact_id=bool(writer)),
        dict(index_name="other"),
        dict(kind="text_segment"),
        dict(path=str(store / "nested" / name)),
        dict(
            path=str(
                store / ("leann.replica" if name == "leann.store" else "leann.store")
            )
        ),
    ):
        with pytest.raises(ValueError, match="LEANN"):
            check(**change)


@pytest.mark.parametrize(
    "fault",
    [
        "missing_checkpoint",
        "checkpoint_sequence",
        "descriptor_location",
        "wrong_number",
        "wrong_kind",
        "missing_first",
        "missing_target",
        "wrong_target",
        "sequence_gap",
        "frame_count",
        "mixed",
        "wrong_scope",
        "checkpoint_overlap",
        "dense_unpaired",
    ],
)
def test_detached_manifest_replays_local_sequence_evidence(tmp_path, fault):
    from recovery.index_controls import secondary_commitment

    store, parent, member = _detached_secondary(tmp_path)
    member.update(lsm_scope="sparse", format="directory_manifest_artifact")
    copies, results = [parent], {}

    def register(filename, kind, number, sequence, frames=0):
        item = dict(
            member,
            ref=filename,
            path=str(store / filename),
            kind=kind,
            manifest_id=number,
            sequence=sequence,
        )
        copies.append(item)
        results[filename] = dict(
            status="verified", manifest_cipher_counts={"aes256-gcm": frames}
        )
        return item

    def check():
        return secondary_commitment(tmp_path, tmp_path, list(reversed(copies)), results)

    register("wal.protection", "wal_protection", 0, 0)
    descriptor = register("manifest.bin", "descriptor", 5, 30)
    checkpoint = register("manifest-5.checkpoint", "checkpoint", 5, 30)
    first = register("manifest-5.journal", "journal", 5, 31, 3)
    link = register("manifest-5.next", "next", 5, 8)
    target = register("manifest-8.journal", "journal", 8, 34)
    assert check()
    if fault == "missing_checkpoint":
        copies.remove(checkpoint)
    elif fault == "checkpoint_sequence":
        checkpoint["sequence"] = 29
    elif fault == "descriptor_location":
        descriptor["path"] = str(store / "manifest-5.descriptor")
    elif fault == "wrong_number":
        target["manifest_id"] = 7
    elif fault == "wrong_kind":
        target["kind"] = "checkpoint"
    elif fault == "missing_first":
        copies.remove(first)
    elif fault == "missing_target":
        copies.remove(target)
    elif fault == "wrong_target":
        link["sequence"] = 9
    elif fault == "sequence_gap":
        target["sequence"] = 35
    elif fault == "frame_count":
        results[first["ref"]]["manifest_cipher_counts"]["aes256-gcm"] = 2
    elif fault == "mixed":
        descriptor.update(kind="sealed", manifest_id=0, sequence=0)
    elif fault == "wrong_scope":
        target["lsm_scope"] = "hbc_compatibility"
    elif fault == "checkpoint_overlap":
        copies.append(
            dict(
                member,
                format="directory_index_checkpoint",
                path=str(store),
                ref="aggregate",
            )
        )
        results["aggregate"] = dict(status="verified")
    else:
        for item in copies[1:]:
            item["lsm_scope"] = "hbc_compatibility"
        copies.remove(descriptor)
        copies.remove(link)
        copies.remove(target)
        assert check()
        # A standalone compatibility pair is valid only once its data
        # lanes are gone. A WAL control still binds this generation.
        raw = bytes(16) + (1).to_bytes(8, "little") + bytes(44)
        control = register("wal/index", "wal_current", 0, 0)
        control.update(
            lsm_scope="hbc_compatibility", sha256=hashlib.sha256(raw).hexdigest()
        )
        results["wal/index"]["wal_control_hex"] = raw.hex()
        with pytest.raises(
            ValueError, match="missing secondary index manifest descriptor"
        ):
            check()
        copies.remove(control)
        checkpoint["sequence"] = 29
    with pytest.raises(ValueError, match="secondary index"):
        check()


@pytest.mark.parametrize("sealed", [False, True])
def test_graph_inventory_reconciles_each_primary_and_retained_generation(
    tmp_path, sealed
):
    from recovery.encrypted_indexes import verify_graph_inventory

    a, b = (tmp_path / voter / "table-db" for voter in ("a", "b"))
    shadow = b / ".repair-shadow-1-0"
    frozen = b / ("frozen-archive-" + "ab" * 32)
    rows = []

    def lane(root, direction):
        store = root / "indexes/links" / direction
        store.mkdir(parents=True)
        if sealed:
            (store / "manifest.bin").write_bytes(b"AFDMCK04" + bytes(56))
            item = dict(format="directory_index_checkpoint", path=str(store))
        else:
            marker = store / "wal.protection"
            marker.write_bytes(bytes(64))
            item = dict(
                format="directory_manifest_artifact",
                kind="wal_protection",
                path=str(marker),
                sequence=0,
                manifest_id=0,
            )
        rows.append(
            dict(
                **item,
                index_name="links",
                lsm_scope="graph_" + direction,
                envelope=str((b if root == shadow else root) / "directory.key"),
            )
        )

    lane(a, "forward")
    lane(a, "reverse")
    lane(b, "forward")
    lane(shadow, "reverse")
    with pytest.raises(ValueError, match="paired graph"):
        verify_graph_inventory([a, b], rows)
    lane(b, "reverse")
    lane(frozen, "forward")
    lane(frozen, "reverse")
    parents = _bind_index_owners(rows)
    with pytest.raises(ValueError, match="missing retained"):
        verify_graph_inventory([a, b], rows + parents[:-1])
    verify_graph_inventory([a, b], rows + parents)
    for i, row in enumerate(rows):
        changed = rows + parents
        changed.pop(i)
        with pytest.raises(ValueError, match="missing retained"):
            verify_graph_inventory([a, b], changed)
        with pytest.raises(ValueError, match="unexpected graph"):
            verify_graph_inventory([a, b], rows + [row] + parents)
        changed = rows + parents
        changed[i] = dict(row, owner="other")
        with pytest.raises(ValueError, match="audited primary"):
            verify_graph_inventory([a, b], changed)
    rows[-1]["envelope"] = str(b / "directory.key")
    with pytest.raises(ValueError, match="unexpected graph"):
        verify_graph_inventory([a, b], rows + parents)
    rows[-1]["envelope"] = str(frozen / "directory.key")
    rows[-1]["manifest_sha256" if sealed else "sha256"] = "01" * 32
    with pytest.raises(ValueError, match="digest"):
        verify_graph_inventory([a, b], rows + parents)


@pytest.mark.parametrize(
    "member,changes",
    [
        ("vector-blocks/block-7-1.afvb", {"artifact_id": 8}),
        ("vector-blocks/block-7-1.afvb", {"shard": True}),
        ("source-vectors/block-7-1.afvb", {"kind": "exact_vector_block"}),
        ("source-vectors/SOURCE_DIRECTORY", {"control_name": "SOURCE_CHECKPOINT"}),
        ("source-vectors/wal-2.afvw", {"generation": 3}),
        ("vector-blocks/CURRENT", {"kind": "source_vector"}),
        ("indexes/terms/posting-segments/segment-9.afps", {"artifact_id": 8}),
        ("indexes/terms/posting-segments/wal-3.afpw", {"generation": 2}),
    ],
)
def test_detached_native_vector_identity(tmp_path, member, changes):
    from recovery.index_controls import native_member, secondary_commitment

    store, parent, binding = _detached_secondary(tmp_path)
    path = store.parents[1] / member
    if "posting-segments" not in member:
        del binding["index_name"]
    record = dict(binding, **native_member(path), path=str(path), ref="vector")

    def replay(row):
        return secondary_commitment(
            tmp_path, tmp_path, [parent, row], {"vector": {"status": "verified"}}
        )

    assert replay(record)
    with pytest.raises(ValueError, match="vector identity"):
        replay(dict(record, **changes))
    for displaced in (path.with_name("renamed"), store.parents[1] / "renamed"):
        with pytest.raises(ValueError, match="vector identity|posting index owner"):
            replay(dict(record, path=str(displaced)))


@pytest.mark.parametrize(
    "fault",
    [
        "owner",
        "envelope_sha256",
        "recovery_profile",
        "duplicate",
        "replaced",
        "missing",
        "deleted",
        "symlink",
    ],
)
def test_stopped_index_requires_current_unique_envelope(tmp_path, fault):
    from recovery.encrypted_indexes import verify_text_inventory

    primary = tmp_path / "table-db"
    segment = primary / ".repair-shadow-2-1/indexes/body/segments/1.seg"
    segment.parent.mkdir(parents=True)
    segment.touch()
    key = primary / "directory.key"
    member = dict(
        format="directory_index_artifact",
        kind="text_segment",
        artifact_id=1,
        index_name="body",
        path=str(segment),
        envelope=str(key),
    )
    (parent,) = _bind_index_owners([member])
    copies = [member, parent]
    verify_text_inventory([primary], iter(copies), "body")
    if fault == "duplicate":
        copies.append(parent.copy())
    elif fault == "replaced":
        key.write_bytes(b"new generation")
    elif fault == "missing":
        copies.pop()
    elif fault == "deleted":
        key.unlink()
    elif fault == "symlink":
        target = key.rename(tmp_path / "other")
        key.symlink_to(target)
    else:
        member[fault] = "ab" * 32
    with pytest.raises(ValueError, match="envelope|audited primary"):
        verify_text_inventory([primary], copies, "body")


def test_stopped_index_rechecks_pinned_envelope_after_reading_all_rows(tmp_path):
    from recovery.encrypted_indexes import verify_text_inventory

    segment = tmp_path / "indexes/body/segments/1.seg"
    segment.parent.mkdir(parents=True)
    segment.touch()
    key = tmp_path / "directory.key"
    member = dict(
        format="directory_index_artifact",
        kind="text_segment",
        artifact_id=1,
        index_name="body",
        path=str(segment),
        envelope=str(key),
    )
    (parent,) = _bind_index_owners([member])

    def rows():
        yield parent
        key.write_bytes(b"rotated while listing")
        yield member

    with pytest.raises(ValueError, match="envelope"):
        verify_text_inventory([tmp_path], rows(), "body")


@pytest.mark.parametrize("shadow", ["", ".repair-shadow-" + "1" * 32])
@pytest.mark.parametrize("generation", [0, 0xF123456789ABCDEF])
def test_cursor_inventory_binds_index_generation_and_owner(
    tmp_path, shadow, generation
):
    from recovery.index_controls import PublishedRoots, secondary_members

    root = tmp_path.resolve()
    index = root / shadow / "indexes/body"
    index.mkdir(parents=True)
    suffix = f".g-{generation:016x}" if generation else ""
    cursor = index / ("rebuild.state" + suffix)
    cursor.write_bytes(b"opaque")
    files = retention.directory_envelope_members(root)[2]
    (entry,) = list(secondary_members(files, {root}))
    primary, member, identity = entry
    assert (primary, member) == (root, cursor)
    assert identity == dict(
        format="directory_index_artifact",
        kind="index_rebuild_cursor",
        index_name="body",
        artifact_id=generation,
    )
    roots = PublishedRoots()
    receipt = dict(status="verified", index_cipher="aes256-gcm")
    roots.record(primary, cursor, identity, receipt)
    assert not roots.targets  # A resume point never certifies an index.
    for override in (dict(index_name="foreign"), dict(artifact_id=1), dict(shard=1)):
        with pytest.raises(ValueError, match="rebuild cursor receipt"):
            roots.record(primary, cursor, dict(identity, **override), receipt)
    with pytest.raises(ValueError, match="rebuild cursor receipt"):
        roots.record(primary, cursor, identity, dict(receipt, status="unverified"))


@pytest.mark.parametrize(
    "name",
    [
        "nested/rebuild.state",
        "rebuild.state.g-0000000000000000",
        "rebuild.state.g-deadbeef",
        "rebuild.state.g-ffffffffffffffff.tmp-123",
        "rebuild.state.unrecognized",
    ],
)
def test_cursor_inventory_rejects_unknown_or_incomplete_files(tmp_path, name):
    from recovery.index_controls import secondary_members

    root = tmp_path.resolve()
    cursor = root / "indexes/body" / name
    cursor.parent.mkdir(parents=True)
    cursor.write_bytes(b"unknown")
    files = retention.directory_envelope_members(root)[2]
    with pytest.raises(ValueError, match="rebuild cursor|unfinished secondary"):
        list(secondary_members(files, {root}))
