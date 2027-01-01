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

"""Crash recovery and preflight contracts for a stopped voter's envelopes."""

import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys
import time
import zlib
from types import SimpleNamespace

import pytest
import rewrap_stopped_voter as rotate
from recovery import native as runner


@pytest.fixture(params=["raft", "quepaxa"])
def voter(tmp_path, monkeypatch, request):
    root = tmp_path / "replicas"
    root.mkdir()
    identity = "12" * 16
    head = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(identity)
    (root / "root_identity.checkpoint").write_bytes(
        head + zlib.crc32(head).to_bytes(4, "little")
    )
    paths = [root / "api-transaction-sessions"]
    for group in [51, 57]:
        table = root / f"group-{group}" / "table-db"
        paths.extend([table, table / "change_journal"])
    store_controls = set()
    for i, path in enumerate(paths):
        path.mkdir(parents=True)
        (path / "wal.protection").write_bytes(bytes(64))
        (path / "directory.key").write_bytes(bytes([i, 0]))
        (path / "wal").mkdir()
        (path / "wal/index").write_bytes(struct.pack("<16xQQ36x", 1, 0))
        store_controls.update([path / "wal.protection", path / "wal/index"])
        if path.name == "change_journal":
            (path / "manifest.bin").write_bytes(b"AFDMCK03" + bytes(80))
            store_controls.add(path / "manifest.bin")
        if path.name == "table-db":
            (path.parent / "table-directory-key.enrolled").touch()
            (path.parent / "table-db.antfly-generation.lock").touch()
    rings = [tmp_path / "old", tmp_path / "new"]
    for i, path in enumerate(rings):
        path.write_text(
            json.dumps(
                dict(
                    active=path.name, keys=[dict(id=path.name, key=f"{i + 1:02x}" * 32)]
                )
            )
        )
        path.chmod(0o600)
    common = [
        "--antfly",
        sys.executable,
        "--root",
        str(root),
        "--backend",
        request.param,
        "--root-id",
        identity,
        "--group",
        "51",
        "--group",
        "57",
        "--current",
        str(rings[0]),
        "--successor",
        str(rings[1]),
    ]
    writes = []

    def native(command, **options):
        _, _, op, target, owner, *rest = command
        if op == "verify-auth-store":
            head = (target / "root_identity.checkpoint").read_bytes()
            identity = "antfly/auth-store/v1/" + head[12:28].hex()
            proof = native(
                [
                    sys.executable,
                    "storage",
                    "verify-directory-key",
                    target / "directory.key",
                    identity,
                    owner,
                ],
                check=True,
            )
            return SimpleNamespace(
                stdout=json.dumps(
                    dict(
                        version=1,
                        owner=identity,
                        directory=json.loads(proof.stdout),
                        user_records=1,
                        policy_records=2,
                    )
                )
            )
        if op == "rewrap-directory-primary":
            assert rest == rings
            envelope = target / "directory.key"
            data = envelope.read_bytes()
            assert data[1] == 0
            envelope.write_bytes(data[:1] + b"\1")
            if target.name == "auth":
                with (target / "writer.lock").open("ab"):
                    pass
            writes.append(target)
            return
        if op == "verify-directory-manifest":
            envelope = Path(owner)
            _, ring, kind, mid, seq = rest
            if ring.name == "historical":
                assert ring == tmp_path / "historical"
                assert envelope.read_bytes()[1] == (
                    2 if envelope.parent.name == "auth" else 0
                )
            else:
                assert ring == rings[envelope.read_bytes()[1]]
            assert mid == seq == "0"
            if kind not in ("wal_current", "wal_checkpoint", "wal_replay"):
                expected = bytes(64) if kind == "wal_protection" else b"u" * 64
                if target.read_bytes() != expected:
                    raise subprocess.CalledProcessError(1, command)
            return SimpleNamespace(
                stdout=json.dumps(
                    dict(
                        format="directory_manifest_artifact",
                        kind=kind,
                        manifest_id=0,
                        sequence=0,
                        aes256_gcm_frames=0,
                        sha256=hashlib.sha256(target.read_bytes()).hexdigest(),
                        envelope_sha256=hashlib.sha256(
                            envelope.read_bytes()
                        ).hexdigest(),
                    )
                )
            )
        assert op == "verify-directory-key"
        data = target.read_bytes()
        if options["check"] is False:
            if data[1] == 2:
                assert owner.startswith("antfly/auth-store/") and rest[0] in rings
            else:
                assert data[1] == 1 and rest[0] == rings[0]
            return subprocess.CompletedProcess(
                command,
                1,
                stdout=b"",
                stderr=b"antfly storage: key (error.Unavailable)\n",
            )
        if rest[0].name == "historical":
            # As in native verification, an envelope selects its wrapping ID
            # independently of the keyring's active writer.
            key = ("old", "new", "archive")[data[1]]
            entries = json.loads(rest[0].read_text())["keys"]
            if not any(
                entry["id"] == key and entry["key"] == f"{data[1] + 1:02x}" * 32
                for entry in entries
            ):
                raise subprocess.CalledProcessError(1, command)
        else:
            if data[1] not in (0, 1) or rings[data[1]] != rest[0]:
                raise subprocess.CalledProcessError(1, command)
            key = rest[0].name
        row = dict(
            format="directory_key",
            store_id=data[:1].hex() * 16,
            index_format="primary"
            if target.parent == paths[0]
            or target.parent.name == rotate.DATA_JOBS
            or owner.startswith("antfly/auth-store/")
            else "graph",
            envelope_cipher="aes256-gcm",
            required_wal_cipher="aes256-gcm",
            wrapping_key_id=key,
            sha256=hashlib.sha256(data).hexdigest(),
            key_dependency=dict(
                version=1,
                role="directory",
                scope="antfly/directory-primary-key/v1",
                member=owner,
                revision=1,
                key_reference=key,
                key_version=None,
                cipher="aes256-gcm",
                recovery="cold_reopen_and_read",
            ),
        )
        return SimpleNamespace(stdout=json.dumps(row))

    reports = set()

    def bounded(command, *, memory_bytes, **options):
        # All storage receipts use the same fixture. Popen is reserved
        # for the detached copy audit, which holds an independent lease.
        reports.add((command[2], memory_bytes, options["stderr"]))
        return subprocess.run(command, **options)

    monkeypatch.setattr(rotate.subprocess, "run", native)
    monkeypatch.setattr(runner, "_bounded_report", bounded)
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(rotate.run(common)))
    command = [
        *common,
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        hashlib.sha256(plan.read_bytes()).hexdigest(),
    ]
    return SimpleNamespace(
        paths=paths,
        plan=plan,
        rings=rings,
        writes=writes,
        reports=reports,
        command=command,
        root=root,
        store_controls=store_controls,
    )


@pytest.mark.parametrize(
    "kind", ["wal_current", "wal_protection", "wal_checkpoint", "wal_replay"]
)
@pytest.mark.parametrize("phase", ["preflight", "after_rewrap"])
def test_control_receipts_bound_before_and_after_rewrap(
    voter, monkeypatch, kind, phase
):
    native = rotate.subprocess.run
    target = voter.paths[-1] if phase == "preflight" else voter.paths[0]
    if kind == "wal_checkpoint":
        (target / "wal/checkpoint.index").write_bytes(struct.pack("<16xQQ36x", 1, 0))
    if kind == "wal_replay":
        (target / "wal/replay.index").write_bytes(
            struct.pack("<16xQQQQ36x", 1, 2, 0, 8)
        )
    ring = voter.rings[0 if phase == "preflight" else 1]

    def substitute(command, **options):
        result = native(command, **options)
        if (
            command[2] == "verify-directory-manifest"
            and command[4] == target / "directory.key"
            and command[6:8] == [ring, kind]
        ):
            row = json.loads(result.stdout)
            row["envelope_sha256"] = "a" * 64
            result.stdout = json.dumps(row)
        return result

    monkeypatch.setattr(rotate.subprocess, "run", substitute)
    with pytest.raises(ValueError, match="control differs"):
        rotate.run([*voter.command, "--max-envelopes", "5"])
    assert voter.writes == ([] if phase == "preflight" else [target])


@pytest.mark.parametrize("phase", ["preflight", "after_write"])
def test_rotation_pins_native_command(voter, monkeypatch, phase):
    mounted = voter.plan.with_name("mounted-cli")
    mounted.symlink_to(sys.executable)
    native = rotate.subprocess.run

    def replace(command, **options):
        result = native(command, **options)
        if mounted.is_symlink() and (
            phase == "preflight" or command[2] == "rewrap-directory-primary"
        ):
            mounted.unlink()
            mounted.touch()
        return result

    monkeypatch.setattr(rotate.subprocess, "run", replace)
    with pytest.raises(rotate.InvalidRotation, match="executable changed"):
        rotate.run([*voter.command, "--antfly", str(mounted), "--max-envelopes", "5"])
    assert voter.writes == ([] if phase == "preflight" else voter.paths[:1])


def test_rotation_resumes_without_rewriting_completed_envelopes(voter):
    assert len(rotate.run(voter.command)["pending"]) == 5
    assert not voter.writes
    for expected in (3, 1, 0, 0):
        result = rotate.run([*voter.command, "--max-envelopes", "2"])
        assert len(result["pending"]) == expected
        assert voter.writes == voter.paths[: 5 - expected]
    assert result["phase"] == "rewrapped"


@pytest.fixture
def frozen_voter(voter):
    from test_frozen_inventory import history

    frozen, image, archive = history(voter.paths[1].parent)
    journal = frozen / "change_journal"
    # The sealed copies can carry the same store identity as their source.
    for primary in (frozen, image, archive):
        (primary / "directory.key").write_bytes(b"\x05\x00")
        (primary / "index_repair.checkpoint").write_bytes(b"repair")
    (journal / "directory.key").write_bytes(b"\x06\x00")
    voter.history = frozen, image, archive, journal
    voter.prepare = voter.command[: voter.command.index("--plan")]
    voter.retained = ["--retained-keyring", str(voter.rings[0])]
    return voter


def approve_history(voter):
    plan = rotate.run([*voter.prepare, *voter.retained])
    voter.plan.write_text(json.dumps(plan))
    voter.command[-1] = hashlib.sha256(voter.plan.read_bytes()).hexdigest()
    voter.command.extend(voter.retained)
    return plan


@pytest.mark.parametrize("ring", [0, 1])
@pytest.mark.parametrize("alias", ["material", "id"])
def test_retained_ring_cannot_alias_a_rotation_key(frozen_voter, ring, alias):
    voter = frozen_voter
    raw = json.loads(voter.rings[ring].read_text())
    if alias == "material":
        raw["active"] = raw["keys"][0]["id"] = "different"
    else:
        raw["keys"][0]["key"] = "ff" * 32
    path = voter.plan.with_name("retained")
    path.write_text(json.dumps(raw))
    path.chmod(0o600)
    with pytest.raises(ValueError, match="retained key identity"):
        rotate.run([*voter.prepare, "--retained-keyring", str(path)])
    assert not voter.writes


@pytest.fixture
def mixed_history(frozen_voter):
    voter = frozen_voter
    _, image, archive, _ = voter.history
    (image / "directory.key").write_bytes(b"\x05\x02")
    (archive / "directory.key").write_bytes(b"\x05\x01")
    path = voter.plan.with_name("historical")
    entries = [json.loads(ring.read_text())["keys"][0] for ring in voter.rings]
    entries.append(dict(id="archive", key="03" * 32))
    path.write_text(json.dumps(dict(active="new", keys=entries)))
    path.chmod(0o600)
    voter.retained = ["--retained-keyring", str(path)]
    return voter, path


def test_mixed_history_pins_each_authenticated_key_across_resume(mixed_history):
    voter, path = mixed_history
    before = {
        directory: (directory / "directory.key").read_bytes()
        for directory in voter.history
    }
    plan = approve_history(voter)
    assert plan["retained_keyring"] == dict(
        id="new",
        ids=["archive", "new", "old"],
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
    )
    for directory, key in zip(
        voter.history, ["old", "archive", "new", "old"], strict=True
    ):
        receipt = plan["retained_stores"][str(directory.relative_to(voter.root))]
        assert (
            receipt["wrapping_key_id"]
            == receipt["key_dependency"]["key_reference"]
            == key
        )
    rotate.run([*voter.command, "--max-envelopes", "1"])
    assert rotate.run([*voter.command, "--max-envelopes", "4"])["phase"] == "rewrapped"
    rows = rotate.run(
        [*voter.command, "--inventory-profile", "live", "--retained-profile", "history"]
    )["copies"]
    held = {
        Path(row["path"]).parent: row["sha256"]
        for row in rows
        if row["format"] == "directory_key" and row["recovery_profile"] == "history"
    }
    assert held == {
        directory: hashlib.sha256(raw).hexdigest() for directory, raw in before.items()
    }
    assert all(
        (directory / "directory.key").read_bytes() == raw
        for directory, raw in before.items()
    )
    assert voter.writes == voter.paths


@pytest.mark.parametrize("flag", ["--current", "--successor"])
def test_multi_key_ring_is_for_history_only(mixed_history, flag):
    voter, path = mixed_history
    with pytest.raises(ValueError):
        rotate.run([*voter.prepare, *voter.retained, flag, str(path)])
    assert not voter.writes


@pytest.mark.parametrize("substitute", ["unknown", "old"])
def test_mixed_history_binds_receipt_to_ring_and_plan(
    mixed_history, monkeypatch, substitute
):
    voter, _ = mixed_history
    approve_history(voter)
    native = rotate.subprocess.run

    def change_key(command, **options):
        result = native(command, **options)
        if (
            command[2] == "verify-directory-key"
            and command[3].parent == voter.history[1]
        ):
            row = json.loads(result.stdout)
            row["wrapping_key_id"] = row["key_dependency"]["key_reference"] = substitute
            result.stdout = json.dumps(row)
        return result

    monkeypatch.setattr(rotate.subprocess, "run", change_key)
    with pytest.raises(
        ValueError,
        match="unexpected wrapping key"
        if substitute == "unknown"
        else "changed voter plan",
    ):
        rotate.run([*voter.command, "--max-envelopes", "1"])
    assert not voter.writes


@pytest.mark.parametrize("change", ["active", "reorder", "drop", "replace"])
def test_mixed_history_rechecks_ring_before_resuming(mixed_history, change):
    voter, path = mixed_history
    approve_history(voter)
    rotate.run([*voter.command, "--max-envelopes", "1"])
    ring = json.loads(path.read_text())
    if change == "active":
        ring["active"] = "old"
    elif change == "reorder":
        ring["keys"].reverse()
    elif change == "drop":
        ring["keys"].pop()
    else:
        ring["keys"][-1]["key"] = "ab" * 32
    path.write_text(json.dumps(ring))
    with pytest.raises((ValueError, subprocess.CalledProcessError)):
        rotate.run([*voter.command, "--max-envelopes", "4"])
    assert voter.writes == voter.paths[:1]


@pytest.mark.parametrize(
    "fault",
    ["duplicate_id", "duplicate_material", "absent_active", "live_id", "live_material"],
)
def test_mixed_history_rejects_ambiguous_inactive_entries(mixed_history, fault):
    voter, path = mixed_history
    ring = json.loads(path.read_text())
    if fault == "duplicate_id":
        ring["keys"].append(dict(id="archive", key="ab" * 32))
    elif fault == "duplicate_material":
        ring["keys"].append(dict(id="copy", key="03" * 32))
    elif fault == "absent_active":
        ring["active"] = "absent"
    elif fault == "live_id":
        ring["keys"][0]["key"] = "ab" * 32
    else:
        ring["keys"][0]["id"] = "renamed"
    path.write_text(json.dumps(ring))
    with pytest.raises(ValueError):
        rotate.run([*voter.prepare, *voter.retained])
    assert not voter.writes


@pytest.mark.parametrize("paired", [False, True])
def test_retained_unlogged_requires_two_authenticated_markers(frozen_voter, paired):
    voter = frozen_voter
    frozen, _, _, journal = voter.history
    stores = (frozen, journal) if paired else (frozen,)
    for path in stores:
        (path / "wal/index").unlink()
        (path / "wal.protection").write_bytes(b"u" * 64)
    if not paired:
        with pytest.raises(ValueError, match="inconsistent table and journal"):
            approve_history(voter)
        assert not voter.writes
        return
    plan = approve_history(voter)
    expected = {
        str(path.relative_to(voter.root)): {
            "unlogged_protection": hashlib.sha256(b"u" * 64).hexdigest()
        }
        for path in stores
    }
    assert plan["retained_wal_controls"] == expected
    rotate.run([*voter.command, "--max-envelopes", "5"])
    copies = rotate.run(
        [
            *voter.command,
            "--inventory-profile",
            "current",
            "--retained-profile",
            "history",
        ]
    )["copies"]
    markers = [row for row in copies if row.get("kind") == "unlogged_protection"]
    assert len(markers) == 2
    assert {row["envelope"] for row in markers} == {
        str(path / "directory.key") for path in stores
    }


def test_retained_cuts_stay_read_only_and_export_under_their_own_profile(frozen_voter):
    import sys
    from recovery.evidence import table_owners

    voter = frozen_voter
    with pytest.raises(ValueError):
        rotate.run(voter.prepare)
    with pytest.raises((ValueError, subprocess.CalledProcessError)):
        rotate.run([*voter.prepare, "--retained-keyring", str(voter.rings[1])])
    plan = approve_history(voter)
    pinned = plan["retained_stores"]
    frozen, _, _, journal = voter.history
    assert plan["retained_wal_controls"] == {
        str(path.relative_to(voter.root)): {
            kind: hashlib.sha256((path / suffix).read_bytes()).hexdigest()
            for kind, suffix in (
                ("wal_protection", "wal.protection"),
                ("wal_current", "wal/index"),
            )
        }
        for path in (frozen, journal)
    }
    assert set(pinned) == {str(p.relative_to(voter.root)) for p in voter.history}
    assert set(plan["stores"]) == {str(p.relative_to(voter.root)) for p in voter.paths}
    owners = table_owners(plan["backend"], plan["root_id"], 51, frozen=True)
    for directory in voter.history:
        row = pinned[str(directory.relative_to(voter.root))]
        assert row["wrapping_key_id"] == "old"
        assert (
            row["key_dependency"]["member"]
            == owners[directory.name == "change_journal"]
        )
        assert (
            row["sha256"]
            == hashlib.sha256((directory / "directory.key").read_bytes()).hexdigest()
        )
    for remaining in (3, 1, 0):
        result = rotate.run([*voter.command, "--max-envelopes", "2"])
        assert len(result["pending"]) == remaining
    assert voter.writes == voter.paths
    assert result["stores"].keys() == plan["stores"].keys()
    export = [*voter.command, "--antfly", sys.executable, "--inventory-profile", "live"]
    with pytest.raises(ValueError):
        rotate.run(export)
    with pytest.raises(ValueError):
        rotate.run([*export, "--retained-profile", "live"])
    copies = rotate.run([*export, "--retained-profile", "frozen"])["copies"]
    by_path = {Path(row["path"]): row for row in copies}
    assert len(by_path) == len(copies) == len({row["ref"] for row in copies})
    for directory in voter.paths:
        assert by_path[directory / "directory.key"]["recovery_profile"] == "live"
    for directory in voter.history:
        row = pinned[str(directory.relative_to(voter.root))]
        key = by_path[directory / "directory.key"]
        assert key["sha256"] == row["sha256"]
        assert key["owner"] == row["key_dependency"]["member"]
        assert key["recovery_profile"] == "frozen"
        if directory == frozen:
            assert by_path[directory / "wal/index"]["envelope"] == key["path"]
        payload = (
            "wal/index"
            if directory.name == "change_journal"
            else "index_repair.checkpoint"
        )
        member = by_path[directory / payload]
        assert member["recovery_profile"] == "frozen"
        assert member["envelope"] == key["path"]
        assert member["envelope_sha256"] == key["sha256"]


@pytest.mark.parametrize(
    "fault",
    [
        "stage",
        "frozen_stage",
        "added",
        "missing",
        "changed",
        "unsealed",
        "wal",
        "journal_wal",
        "checkpoint",
    ],
)
def test_resume_rechecks_retained_history_before_more_writes(frozen_voter, fault):
    import shutil

    voter = frozen_voter
    approve_history(voter)
    rotate.run([*voter.command, "--max-envelopes", "1"])
    frozen, image, archive, journal = voter.history
    if fault in ("stage", "frozen_stage"):
        source = voter.paths[1] if fault == "stage" else frozen
        shutil.copytree(source, source.with_name(source.name + ".restore-stage-1-a"))
    elif fault == "added":
        shutil.copytree(image, image.with_name("de" * 32))
    elif fault == "missing":
        (journal / "directory.key").unlink()
    elif fault == "changed":
        (archive / "directory.key").write_bytes(b"\x07\x00")
    elif fault in ("wal", "journal_wal"):
        store = frozen if fault == "wal" else journal
        (store / "wal/index").write_bytes(b"z" * 68)
    elif fault == "checkpoint":
        (frozen / "wal/checkpoint.index").write_bytes(b"x" * 68)
    elif fault == "unsealed":
        (image / "generation-image.json").unlink()
    with pytest.raises(ValueError):
        rotate.run([*voter.command, "--max-envelopes", "4"])
    assert voter.writes == voter.paths[:1]


@pytest.mark.parametrize("frozen", [False, True])
def test_complete_restore_stage_cannot_be_approved_as_retained_history(
    frozen_voter, frozen
):
    import shutil

    voter = frozen_voter
    source = voter.history[0] if frozen else voter.paths[3]
    shutil.copytree(source, source.with_name(source.name + ".restore-stage-1-a"))
    with pytest.raises(ValueError):
        rotate.run([*voter.prepare, *voter.retained])
    assert not voter.writes


@pytest.mark.parametrize("change", ["envelope", "archive"])
def test_retained_envelope_is_pinned_during_batch(frozen_voter, monkeypatch, change):
    voter = frozen_voter
    approve_history(voter)
    native = rotate.subprocess.run

    def mutate(command, **options):
        result = native(command, **options)
        if command[2] == "rewrap-directory-primary":
            if change == "archive":
                import shutil

                shutil.copytree(
                    voter.history[2], voter.paths[1] / ("frozen-archive-" + "df" * 32)
                )
                return result
            (voter.history[1] / "directory.key").write_bytes(b"\x07\x00")
        return result

    monkeypatch.setattr(rotate.subprocess, "run", mutate)
    with pytest.raises(ValueError):
        rotate.run([*voter.command, "--max-envelopes", "5"])
    assert voter.writes == voter.paths[:1]


@pytest.mark.parametrize(
    "fault",
    [
        "plan",
        "keyring",
        "identity",
        "group",
        "alias",
        "missing",
        "wal",
        "frozen",
        "staged",
        "lock",
        "linked_lock",
        "extra",
        "changed",
        "unreadable",
        "same_key",
        "duplicate",
    ],
)
def test_complete_preflight_before_first_write(voter, fault):
    first = voter.paths[0] / "directory.key"
    last = voter.paths[-1] / "directory.key"
    if fault == "plan":
        voter.plan.write_bytes(voter.plan.read_bytes() + b" ")
    elif fault == "keyring":
        voter.rings[1].write_bytes(voter.rings[1].read_bytes() + b" ")
    elif fault == "identity":
        (voter.root / "root_identity.checkpoint").write_bytes(bytes(32))
    elif fault == "group":
        voter.command.extend(["--group", "62"])
    elif fault == "alias":
        last.unlink()
        last.symlink_to(first)
    elif fault == "missing":
        last.unlink()
    elif fault == "wal":
        (last.parent / "wal.protection").write_bytes(b"truncated")
    elif fault in ("frozen", "staged"):
        suffix = (
            "frozen-import-" + "a" * 64 if fault == "frozen" else "restore-stage-1-2"
        )
        (last.parents[2] / f"table-db.{suffix}").mkdir()
    elif fault in ("lock", "linked_lock"):
        lock = last.parents[2] / "table-db.antfly-generation.lock"
        lock.unlink()
        if fault == "lock":
            lock.mkdir()
        else:
            lock.symlink_to(first)
    elif fault == "extra":
        extra = last.parent / "archive"
        extra.mkdir()
        (extra / "directory.key").touch()
    elif fault == "changed":
        last.write_bytes(b"\x19\x01")
    elif fault == "unreadable":
        last.write_bytes(b"\x04\x02")
    elif fault == "same_key":
        voter.rings[1].write_text(
            voter.rings[1].read_text().replace("02" * 32, "01" * 32)
        )
    elif fault == "duplicate":
        last.write_bytes(first.read_bytes())
    with pytest.raises((ValueError, subprocess.CalledProcessError)):
        rotate.run([*voter.command, "--max-envelopes", "3"])
    assert not voter.writes


@pytest.mark.parametrize("when", ["plan", "preflight", "batch"])
@pytest.mark.parametrize("change", ["new_group", "staged", "existing_group"])
def test_roster_change_stops_before_next_envelope(voter, monkeypatch, when, change):
    # An existing group may not yet have a table when discovery starts.
    group = voter.root / "group-62"
    if change == "existing_group":
        group.mkdir()
    native = rotate.subprocess.run
    injected = False

    def mutate(command, **kwargs):
        nonlocal injected
        result = native(command, **kwargs)
        trigger = (
            "rewrap-directory-primary" if when == "batch" else "verify-directory-key"
        )
        if not injected and command[2] == trigger:
            injected = True
            if change == "staged":
                (voter.root / "group-51/table-db.restore-stage-1-2").mkdir()
            else:
                (group / "table-db").mkdir(parents=True)
                (group / "table-directory-key.enrolled").touch()
        return result

    monkeypatch.setattr(rotate.subprocess, "run", mutate)
    command = (
        voter.command[: voter.command.index("--plan")]
        if when == "plan"
        else [
            *voter.command,
            "--max-envelopes",
            "5",
        ]
    )
    with pytest.raises(rotate.InvalidRotation, match="roster|staged|layout"):
        rotate.run(command)
    assert injected
    assert voter.writes == (voter.paths[:1] if when == "batch" else [])


def test_root_identity_is_pinned_before_store_discovery(voter, monkeypatch):
    walk = rotate.directory_envelope_members
    checkpoint = voter.root / "root_identity.checkpoint"

    def change_identity(*args, **kwargs):
        result = walk(*args, **kwargs)
        checkpoint.write_bytes(bytes(32))
        return result

    monkeypatch.setattr(rotate, "directory_envelope_members", change_identity)
    with pytest.raises(ValueError):
        rotate.run([*voter.command, "--max-envelopes", "5"])
    assert not voter.writes


def test_rotation_requires_generation_cleanup_to_finish(voter):
    directory = voter.paths[1].parent / "table-db.antfly-generation-cleanup-v1"
    directory.mkdir()
    assert rotate.run(voter.command)["pending"]
    (directory / "intent.json").touch()
    with pytest.raises(rotate.InvalidRotation, match="cleanup"):
        rotate.run([*voter.command, "--max-envelopes", "1"])
    assert not voter.writes


def released_restore(voter):
    scope = bytes(range(32))
    group = voter.paths[1].parent
    name = "table-db.restore-source-" + scope.hex()
    sources = (group / name, group / (name + ".materializing"))
    for source in sources:
        source.mkdir()
        (source / "restore-source.released").write_bytes(scope)
        for control in (".lock", "-prepare.lock"):
            (group / (source.name + ".antfly-generation" + control)).touch()
        (group / (source.name + ".antfly-generation-cleanup-v1")).mkdir()
    return sources


def test_rewrap_resumes_after_restore_release_and_exports_only_live_keys(voter):
    released_restore(voter)
    assert rotate.run(voter.command[: voter.command.index("--plan")]) == json.loads(
        voter.plan.read_text()
    )
    assert rotate.run([*voter.command, "--max-envelopes", "1"])["pending"]
    assert rotate.run([*voter.command, "--max-envelopes", "4"])["phase"] == "rewrapped"
    inventory = rotate.run([*voter.command, "--inventory-profile", "active"])
    assert {
        Path(row["path"]).parent
        for row in inventory["copies"]
        if row["format"] == "directory_key"
    } == set(voter.paths)
    assert voter.writes == voter.paths


@pytest.mark.parametrize(
    "fault",
    [
        "partial",
        "active",
        "scope",
        "link",
        "spool",
        "stage",
        "cleanup",
        "lock",
        "intent",
    ],
)
def test_rewrap_requires_completed_restore_release_before_more_writes(voter, fault):
    source, work = released_restore(voter)
    assert rotate.run([*voter.command, "--max-envelopes", "1"])["pending"]
    marker = work / "restore-source.released"
    if fault == "partial":
        marker.unlink()
        work.rmdir()
    elif fault == "active":
        marker.rename(work / "restore-source.scope")
    elif fault == "scope":
        marker.write_bytes(bytes(32))
    elif fault == "link":
        marker.unlink()
        marker.symlink_to(source / "restore-source.released")
    elif fault == "spool":
        (work / "source.spool.key").touch()
    elif fault == "stage":
        source.with_name(source.name + ".restore-stage-1-2").mkdir()
    elif fault == "cleanup":
        cleanup = source.with_name(source.name + ".antfly-generation-cleanup-v1")
        (cleanup / "pending").touch()
    elif fault == "lock":
        work.with_name(work.name + ".antfly-generation.lock").write_bytes(b"payload")
    elif fault == "intent":
        source.with_name(source.name + ".antfly-generation-publication-v2").touch()
    with pytest.raises(rotate.InvalidRotation):
        rotate.run([*voter.command, "--max-envelopes", "4"])
    assert voter.writes == voter.paths[:1]


def test_restore_release_is_pinned_between_envelope_writes(voter, monkeypatch):
    source, _ = released_restore(voter)
    rewrap = rotate.rewrap

    def change_scope(*args, **options):
        rewrap(*args, **options)
        (source / "restore-source.released").write_bytes(bytes(32))

    monkeypatch.setattr(rotate, "rewrap", change_scope)
    with pytest.raises(rotate.InvalidRotation):
        rotate.run([*voter.command, "--max-envelopes", "5"])
    assert voter.writes == voter.paths[:1]


@pytest.mark.parametrize("fault", [None, "symlink", "payload", "directory", "unknown"])
def test_completed_checkpoint_lock_files_are_metadata_only(voter, fault):
    group = voter.paths[1].parent
    (group / "table-db.antfly-generation-prepare.lock").touch()
    (group / "table-db.restore-stage-1b-34f.antfly-generation.lock").touch()
    lock = group / ("table-db.restore-stage-1-" + "b2" * 16 + ".antfly-generation.lock")
    if fault == "symlink":
        lock.symlink_to(group / "table-db.antfly-generation.lock")
    elif fault == "payload":
        lock.write_bytes(b"unexpected")
    elif fault == "directory":
        lock.mkdir()
    elif fault == "unknown":
        lock.with_suffix(".extra").touch()
    else:
        lock.touch()
        assert rotate.run(voter.command)["pending"]
        return
    with pytest.raises(rotate.InvalidRotation):
        rotate.run([*voter.command, "--max-envelopes", "1"])
    assert not voter.writes


def test_native_first_use_lock_does_not_interrupt_rotation(voter, monkeypatch):
    lock = voter.root / "group-51/table-db.antfly-generation.lock"
    lock.unlink()
    native = rotate.subprocess.run

    def create_lock(command, **kwargs):
        if command[2] == "rewrap-directory-primary" and command[3] == voter.paths[1]:
            lock.touch()
        return native(command, **kwargs)

    monkeypatch.setattr(rotate.subprocess, "run", create_lock)
    assert rotate.run([*voter.command, "--max-envelopes", "5"])["phase"] == "rewrapped"
    assert lock.exists() and voter.writes == voter.paths


def test_changed_authority_during_batch_stops_next_envelope(voter, monkeypatch):
    native = rotate.subprocess.run

    def change(command, **kwargs):
        result = native(command, **kwargs)
        if command[2] == "rewrap-directory-primary":
            path = voter.rings[0]
            path.write_bytes(path.read_bytes() + b" ")
        return result

    monkeypatch.setattr(rotate.subprocess, "run", change)
    with pytest.raises(ValueError, match="rotation inputs changed"):
        rotate.run([*voter.command, "--max-envelopes", "5"])
    assert voter.writes == voter.paths[:1]


def test_lost_native_reply_recovers_exact_envelope(voter, monkeypatch):
    native = rotate.subprocess.run

    def interrupt(command, **kwargs):
        result = native(command, **kwargs)
        if command[2] == "rewrap-directory-primary":
            raise subprocess.TimeoutExpired(command, 1)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(rotate.subprocess, "run", interrupt)
        with pytest.raises(subprocess.TimeoutExpired):
            rotate.run([*voter.command, "--max-envelopes", "5"])
    assert voter.writes == voter.paths[:1]
    assert rotate.run([*voter.command, "--max-envelopes", "5"])["phase"] == "rewrapped"
    assert voter.writes == voter.paths


@pytest.mark.parametrize(
    "code,stderr",
    [
        (0, b""),
        (1, b"unrelated error"),
        (1, b"antfly storage: error (error.Unavailable)\nother error"),
    ],
)
def test_unverified_predecessor_rejection_stops_progress(
    voter, monkeypatch, code, stderr
):
    native = rotate.subprocess.run

    def denial(command, **kwargs):
        if kwargs["check"] is False:
            return subprocess.CompletedProcess(command, code, stdout=b"", stderr=stderr)
        return native(command, **kwargs)

    monkeypatch.setattr(rotate.subprocess, "run", denial)
    for _ in range(2):
        with pytest.raises((rotate.VerificationError, ValueError)):
            rotate.run([*voter.command, "--max-envelopes", "5"])
        assert voter.writes == voter.paths[:1]


def test_exclusive_voter_operation_and_plan_required(voter):
    import fcntl
    import os

    fd = os.open(voter.root, os.O_DIRECTORY | os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(rotate.InvalidRotation, match="voter root is still open"):
            rotate.run([*voter.command, "--max-envelopes", "1"])
    finally:
        os.close(fd)
    for limit in ("-1", "129"):
        with pytest.raises(ValueError, match="pinned plan"):
            rotate.run([*voter.command, "--max-envelopes", limit])
    with pytest.raises(ValueError, match="pinned plan"):
        rotate.run(
            [*voter.command[: voter.command.index("--plan")], "--max-envelopes", "1"]
        )
    assert not voter.writes


def test_resume_checks_completed_identity_before_remaining_writes(voter):
    rotate.run([*voter.command, "--max-envelopes", "1"])
    envelope = voter.paths[0] / "directory.key"
    original = envelope.read_bytes()
    envelope.write_bytes(bytes([153, 1]))
    with pytest.raises(ValueError, match="preserve enrollment"):
        rotate.run([*voter.command, "--max-envelopes", "4"])
    assert voter.writes == voter.paths[:1]
    envelope.write_bytes(original)
    assert rotate.run([*voter.command, "--max-envelopes", "4"])["phase"] == "rewrapped"
    assert voter.writes == voter.paths


def test_inventory_requires_verified_successor_and_no_writes(voter):
    import sys

    command = [
        *voter.command,
        "--antfly",
        sys.executable,
        "--inventory-profile",
        "active",
    ]
    with pytest.raises(ValueError, match="read-only"):
        rotate.run([*command, "--max-envelopes", "1"])
    assert not voter.writes
    rotate.run([*voter.command, "--max-envelopes", "2"])
    with pytest.raises(ValueError, match="unfinished"):
        rotate.run(command)
    assert len(voter.writes) == 2
    rotate.run([*voter.command, "--max-envelopes", "3"])
    manifest = rotate.run(command)
    keys = [row for row in manifest["copies"] if row["format"] == "directory_key"]
    controls = [
        row
        for row in manifest["copies"]
        if row["format"] == "directory_manifest_artifact"
    ]
    assert len(manifest["copies"]) == 5 + len(voter.store_controls)
    assert {Path(row["path"]) for row in controls} == voter.store_controls
    assert len(voter.writes) == 5
    for item, path in zip(keys, voter.paths, strict=True):
        assert item["path"] == str(path / "directory.key")
        assert (
            item["ref"]
            == "12" * 16 + "/" + str(path.relative_to(voter.root)) + "/directory.key"
        )
        assert item["recovery_profile"] == "active"
        assert (
            item["sha256"]
            == hashlib.sha256((path / "directory.key").read_bytes()).hexdigest()
        )


@pytest.mark.parametrize(
    "fault", [None, "orphan", "uncommitted", "replaced", "swapped"]
)
def test_inventory_binds_vectors_to_rewrapped_table(voter, monkeypatch, fault):
    import sys
    import collect_vector_inventory as collector

    primary = voter.paths[1]
    vectors = primary / "source-vectors"
    vectors.mkdir()
    for name in ("CURRENT", "block-2-4.afvb", "wal-7.afvw"):
        (vectors / name).write_bytes(b"physical")
    if fault == "orphan":
        (vectors / "wal-8.afvw").write_bytes(b"unlisted")
    rotate.run([*voter.command, "--max-envelopes", "5"])

    def probe(binary, directory, owner, ring, index, command, path, kind, *args):
        assert directory == primary and ring == voter.rings[1]
        if fault == "replaced":
            (voter.paths[-1] / "directory.key").write_bytes(b"changed")
        if fault == "swapped":
            (voter.paths[0] / "new-file").touch()
        report = dict(
            kind=kind,
            sha256=collector.file_sha256(path).hex(),
            envelope_sha256=collector.file_sha256(primary / "directory.key").hex(),
        )
        if command == "index-control":
            return dict(
                report,
                active_extent=dict(
                    generation=7, committed_bytes=0 if fault == "uncommitted" else 54
                ),
                sealed_extents=[],
                segments=[
                    dict(generation=2, shard=4, admission_checksum=2, logical_bytes=12)
                ],
            )
        assert command == "index-wal"
        return dict(report, generation=7, committed_bytes=54)

    monkeypatch.setattr(collector, "_verify_index_file", probe)
    command = [
        *voter.command,
        "--antfly",
        sys.executable,
        "--inventory-profile",
        "current",
    ]
    if fault:
        expected = {
            "uncommitted": "active vector WAL needs writer recovery",
            "orphan": "retained WAL needs independent commit evidence",
        }.get(fault, "changed")
        with pytest.raises(ValueError, match=expected):
            rotate.run(command)
        return
    copies = rotate.run(command)["copies"]
    assert len(copies) == 8 + len(voter.store_controls)
    by_path = {row["path"]: row for row in copies}
    parent = by_path[str(primary / "directory.key")]
    control = by_path[str(vectors / "CURRENT")]
    assert parent["sha256"] == control["envelope_sha256"]
    for name in ("block-2-4.afvb", "wal-7.afvw"):
        row = by_path[str(vectors / name)]
        assert row["control_ref"] == control["ref"]
        assert row["envelope_sha256"] == parent["sha256"]
        assert row["owner"] == parent["owner"]


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "duplicate",
        "direction",
        "owner",
        "unverified",
        "marker",
        "unexpected",
        "unfinished",
        "added",
        "changed",
    ],
)
def test_secondary_inventory_covers_repair_generations(voter, fault, monkeypatch):
    import sys
    from verify_retained_backup_keys import (
        check_secondary_coverage,
        directory_envelope_members,
    )

    primary = voter.paths[1]
    expected = {}
    for prefix in ("", ".repair-shadow-fresh-a1-1"):
        indexes = primary / prefix / "indexes"
        segment = indexes / "words/segments/3.seg"
        segment.parent.mkdir(parents=True)
        if prefix:
            segment.hardlink_to(primary / "indexes/words/segments/3.seg")
        else:
            segment.write_bytes(b"segment")
        expected[str(segment)] = "text_segment"
        for location, scope in (
            ("words/index", "text_catalog"),
            ("words/wal", "text_wal"),
            ("links/forward", "graph_forward"),
            ("links/reverse", "graph_reverse"),
            ("terms", "sparse"),
            ("dense", "hbc_compatibility"),
        ):
            store = indexes / location
            store.mkdir(parents=True)
            (store / "wal.protection").write_bytes(bytes(64))
            (store / "manifest.bin").write_bytes(b"AFDMCK04" + bytes(32))
            expected[str(store / "wal.protection")] = scope
            expected[str(store / "manifest.bin")] = scope
            if scope == "hbc_compatibility":
                (store / "posting-segments").mkdir()
            for member in ("wal/00000000000000000001.log", "runs/5.tbl"):
                path = store / member
                path.parent.mkdir()
                path.write_bytes(b"payload")
                expected[str(path)] = scope
            (store / "wal/index").write_bytes(
                bytes(16) + (1).to_bytes(8, "little") + bytes(44)
            )
            expected[str(store / "wal/index")] = scope
    rotate.run([*voter.command, "--max-envelopes", "5"])
    command = [*voter.command, "--antfly", sys.executable, "--inventory-profile", "new"]
    if fault in ("marker", "unexpected", "unfinished"):
        if fault == "marker":
            (indexes / "terms/wal.protection").unlink()
        elif fault == "unfinished":
            (indexes / "terms/runs/4.tbl.tmp-7").touch()
        else:
            (indexes / "terms/runs/invalid.tbl").touch()
        with pytest.raises(ValueError, match="secondary index"):
            rotate.run(command)
        return
    import collect_vector_inventory as collector

    misses = []
    pin_file = collector.pin_inventory_file

    def pin(path, generation, cache):
        if generation not in cache:
            misses.append(path)
        return pin_file(path, generation, cache)

    monkeypatch.setattr(collector, "pin_inventory_file", pin)
    copies = rotate.run(command)["copies"]
    assert (
        len([path for path in misses if path not in voter.store_controls])
        == len(expected) - 1
    )
    assert sum(path.suffix == ".seg" for path in misses) == 1
    assert {
        item["path"]: item.get("lsm_scope", item.get("kind"))
        for item in copies
        if item["format"] != "directory_key"
        and Path(item["path"]) not in voter.store_controls
    } == expected
    row = next(item for item in copies if item.get("lsm_scope") == "graph_reverse")
    if fault == "missing":
        copies.remove(row)
    elif fault == "duplicate":
        copies.append(dict(row, ref="second"))
    elif fault == "direction":
        row["lsm_scope"] = "graph_forward"
    elif fault == "owner":
        row["owner"] = "other"
    snapshot = directory_envelope_members(primary)
    if fault == "changed":
        segment.write_bytes(b"new segment data")
        assert directory_envelope_members(primary) != snapshot
        return
    if fault == "added":
        (indexes / "terms/runs/6.tbl").touch()
        snapshot = directory_envelope_members(primary)
    results = [
        {
            "status": "unverified"
            if fault == "unverified" and item is row
            else "requires_key"
        }
        for item in copies
    ]
    for item, receipt in zip(copies, results, strict=True):
        if item["format"] == "directory_wal_segment":
            receipt["wal_cipher_counts"] = {"aes256-gcm": 1}
    args = primary, snapshot[2], copies, results, voter.root
    if fault:
        with pytest.raises(ValueError, match="index member"):
            check_secondary_coverage(*args)
    else:
        check_secondary_coverage(*args)


@pytest.mark.parametrize("fault", ["marker", "index", "mode", "session", "missing"])
def test_storage_mode_verified_before_first_write(voter, fault):
    journal = voter.paths[-1]
    if fault == "marker":
        (journal / "wal.protection").write_bytes(b"x" * 64)
    elif fault == "index":
        (journal / "wal/index").write_bytes(b"short")
    else:
        directory = voter.paths[0] if fault == "session" else journal
        (directory / "wal/index").unlink()
        if fault != "missing":
            (directory / "wal.protection").write_bytes(b"u" * 64)
    with pytest.raises((ValueError, subprocess.CalledProcessError)):
        rotate.run(voter.command[: voter.command.index("--plan")])
    with pytest.raises((ValueError, subprocess.CalledProcessError)):
        rotate.run([*voter.command, "--max-envelopes", "5"])
    assert not voter.writes


@pytest.mark.parametrize("completed", [0, 1, 3, 5])
def test_approved_modes_survive_resume_and_inventory(voter, completed):
    import sys

    plan = json.loads(voter.plan.read_bytes())
    assert plan["version"] == 2
    assert plan["storage_modes"] == {
        str(path.relative_to(voter.root)): {
            "kind": "wal_protection",
            "sha256": hashlib.sha256(
                (path / "wal.protection").read_bytes()
            ).hexdigest(),
        }
        for path in voter.paths
    }
    rotate.run([*voter.command, "--max-envelopes", str(completed)])
    # Both new markers authenticate in isolation. The approved storage
    # modes still have to match, even after the last envelope is rotated.
    for store in voter.paths[1:3]:
        (store / "wal/index").unlink()
        (store / "wal.protection").write_bytes(b"u" * 64)
    args = (
        ["--antfly", sys.executable, "--inventory-profile", "new"]
        if completed == 5
        else ["--max-envelopes", "5"]
    )
    with pytest.raises(rotate.InvalidRotation, match="changed voter plan"):
        rotate.run([*voter.command, *args])
    assert voter.writes == voter.paths[:completed]


def test_unlogged_rotation_requires_paired_markers_and_no_wal(voter):
    import sys
    from recovery.index_controls import secondary_commitment
    from verify_retained_backup_keys import check_secondary_coverage

    primary, journal = voter.paths[1:3]
    for store in (primary, journal):
        (store / "wal/index").unlink()
        (store / "wal.protection").write_bytes(b"u" * 64)
    plan = rotate.run(voter.command[: voter.command.index("--plan")])
    voter.plan.write_text(json.dumps(plan))
    voter.command[-1] = hashlib.sha256(voter.plan.read_bytes()).hexdigest()
    rotate.run([*voter.command, "--max-envelopes", "5"])
    command = [*voter.command, "--antfly", sys.executable, "--inventory-profile", "new"]
    rows = rotate.run(command)["copies"]
    markers = [row for row in rows if row.get("kind") == "unlogged_protection"]
    assert len(markers) == 2
    assert {Path(row["path"]) for row in markers} == {
        primary / "wal.protection",
        journal / "wal.protection",
    }
    results = {row["ref"]: dict(status="requires_key") for row in rows}
    snapshot = rotate.directory_envelope_members(voter.root)
    check_secondary_coverage(
        voter.root, snapshot[2], rows, list(results.values()), voter.root
    )
    assert secondary_commitment(voter.root, voter.root, rows, results)
    for root in (primary, journal):
        unexpected = dict(
            next(row for row in rows if row.get("kind") == "wal_current"),
            path=str(root / "wal/index"),
            envelope=str(root / "directory.key"),
        )
        with pytest.raises(ValueError):
            secondary_commitment(voter.root, voter.root, [*rows, unexpected], results)
    for marker in markers:
        partial = [row for row in rows if row is not marker]
        with pytest.raises(ValueError):
            secondary_commitment(voter.root, voter.root, partial, results)
        path = Path(marker["path"])
        path.write_bytes(b"x" * 64)
        with pytest.raises(rotate.InvalidRotation, match="changed voter plan"):
            rotate.run(command)
        path.write_bytes(b"u" * 64)
        wal = path.parent / "wal/00000000000000000001.log"
        wal.parent.mkdir(exist_ok=True)
        wal.write_bytes(b"unexpected")
        with pytest.raises(ValueError, match="unexpected WAL"):
            rotate.run(command)
        wal.unlink()


@pytest.mark.parametrize(
    "relative, reason",
    [
        ("indexes/body.tmp", "unfinished secondary index"),
        ("indexes/body/wal/index.tmp-171", "unfinished secondary index"),
        ("indexes/body/segments/3.seg.tmp", "unfinished secondary index"),
        (
            ".repair-shadow-12-0/indexes/terms/runs/4.tbl.tmp-7",
            "unfinished secondary index",
        ),
        ("change_journal/manifest.bin.tmp-1", "unfinished secondary index"),
        (
            "index_repair.checkpoint.tmp-index-repair",
            "unfinished or invalid index repair",
        ),
        (".shadow-1/source-vectors/CURRENT.tmp-1", "unfinished vector publication"),
        ("vector-blocks/spool-2.tmp", "unfinished vector publication"),
        (
            "indexes/dense/posting-segments/AUTHORITY.tmp-0",
            "unfinished vector publication",
        ),
    ],
)
def test_rotation_rejects_unpublished_last_group_before_any_write(
    voter, relative, reason
):
    pending = voter.paths[-2] / relative
    pending.parent.mkdir(parents=True, exist_ok=True)
    pending.write_bytes(b"unfinished")
    # The first envelope is the session store, outside either table group.
    # Both planning and an already-approved first batch must inspect group 57.
    for command in (
        voter.command[: voter.command.index("--plan")],
        [*voter.command, "--max-envelopes", "1"],
    ):
        with pytest.raises(ValueError, match=reason):
            rotate.run(command)
        assert not voter.writes
        assert pending.read_bytes() == b"unfinished"


@pytest.mark.parametrize("independent", [False, True])
def test_account_rotation_rechecks_index_publication_between_batches(
    voter, monkeypatch, independent
):
    common, extra, auth = data_auth_command(voter, monkeypatch, independent)
    command = approve_data_auth(voter, [*common, *extra])
    first = rotate.run([*command, "--max-envelopes", "1"])
    assert first["phase"] == "rewrapping"
    account = auth / "directory.key"
    original = account.read_bytes()
    pending = voter.paths[-2] / "indexes/body/wal/index.tmp-171"
    pending.parent.mkdir(parents=True)
    pending.write_bytes(b"unfinished")
    with pytest.raises(ValueError, match="unfinished secondary index publication"):
        rotate.run([*command, "--max-envelopes", "10"])
    assert voter.writes == voter.paths[:1]
    assert account.read_bytes() == original
    assert pending.read_bytes() == b"unfinished"
    assert not pending.with_name("index").exists()
    # Simulate cleanup by the native writer and retry the exact approved plan.
    pending.unlink()
    final = rotate.run([*command, "--max-envelopes", "10"])
    assert final["phase"] == "rewrapped"
    assert voter.writes == voter.paths + ([] if independent else [auth])
    assert (account.read_bytes() == original) == independent


@pytest.mark.parametrize("generation", [0, 1, 2], ids=["frozen", "image", "archive"])
def test_rotation_rechecks_retained_index_publication_before_resume(
    frozen_voter, generation
):
    voter = frozen_voter
    approve_history(voter)
    rotate.run([*voter.command, "--max-envelopes", "1"])
    pending = voter.history[generation] / "indexes/words/segments/2.seg.tmp-9"
    pending.parent.mkdir(parents=True)
    pending.write_bytes(b"unfinished")
    with pytest.raises(ValueError, match="unfinished secondary index publication"):
        rotate.run([*voter.command, "--max-envelopes", "4"])
    assert voter.writes == voter.paths[:1]
    assert pending.read_bytes() == b"unfinished"


def test_rotation_preserves_index_names_that_resemble_publications(voter):
    primary = voter.paths[-2]
    segments = {
        primary / "indexes/body.tmp/segments/1.seg",
        primary / ".repair-shadow-12-0/indexes/body.tmp-7/segments/2.seg",
    }
    for segment in segments:
        segment.parent.mkdir(parents=True)
        segment.write_bytes(b"published")
    command = approve_data_auth(voter, voter.command[: voter.command.index("--plan")])
    assert rotate.run([*command, "--max-envelopes", "5"])["phase"] == "rewrapped"
    copies = rotate.run([*command, "--inventory-profile", "new"])["copies"]
    assert {
        Path(row["path"]) for row in copies if row.get("kind") == "text_segment"
    } == segments


def test_stopped_inventory_waits_for_secondary_writer_recovery(voter):
    import sys

    rotate.run([*voter.command, "--max-envelopes", "5"])
    command = [*voter.command, "--antfly", sys.executable, "--inventory-profile", "new"]
    ready = rotate.run(command)
    # Even after rewrap, an index control left unpublished by a crash
    # blocks clearance. A read-only audit cannot promote or discard it.
    pending = voter.paths[1] / "indexes" / "body" / "wal" / "index.tmp-171"
    pending.parent.mkdir(parents=True)
    pending.write_bytes(b"unfinished control")
    with pytest.raises(ValueError, match="unfinished secondary index publication"):
        rotate.run(command)
    assert pending.read_bytes() == b"unfinished control"
    assert not pending.with_name("index").exists()
    # Simulate the native owner's subsequent cleanup and collect afresh.
    pending.unlink()
    assert rotate.run(command) == ready


def test_stopped_inventory_binds_independent_journal_to_its_group(voter):
    import sys
    from recovery.index_controls import secondary_commitment
    from recovery.snapshots import SnapshotPaths, verify_mounted_files
    from verify_retained_backup_keys import (
        check_secondary_coverage,
        reconcile_directory_envelopes,
    )

    # Two groups repeat the same file names. Rotation must preserve the
    # independent journal envelope for every member of each group.
    journals = voter.paths[2::2]
    main = "wal/00000000000000000001.log"
    replay = "wal/replay/00000000000000000001.log"
    files = {
        "manifest.bin": (b"AFDMCK03" + bytes(80), "sealed"),
        "wal/index": (struct.pack("<16xQQ36x", 2, 0), "wal_current"),
        "wal/checkpoint.index": (struct.pack("<16xQQ36x", 1, 0), "wal_checkpoint"),
        "wal/replay.index": (struct.pack("<16xQQQQ36x", 1, 2, 0, 8), "wal_replay"),
        main: (b"main wal", "main"),
        replay: (b"replayed", "changefeed"),
        "runs/5.tbl": (b"sorted run", "directory_run"),
        "wal.protection": (bytes(64), "wal_protection"),
    }
    for journal in journals:
        for name, (data, _) in files.items():
            path = journal / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_bytes(data)
    rotate.run([*voter.command, "--max-envelopes", "5"])
    command = [*voter.command, "--antfly", sys.executable, "--inventory-profile", "new"]
    copies = rotate.run(command)["copies"]
    by_path = {Path(row["path"]): row for row in copies}
    assert len(by_path) == len(copies) == len({row["ref"] for row in copies})
    for journal in journals:
        key = by_path[journal / "directory.key"]
        table = by_path[journal.parent / "directory.key"]
        assert table["secondary_index_version"] == 6
        assert key["owner"] != table["owner"]
        assert "inherited_journal_marker_sha256" not in table
        for name, (data, kind) in files.items():
            member = by_path[journal / name]
            assert member["owner"] == key["owner"]
            assert member["recovery_profile"] == key["recovery_profile"] == "new"
            assert member["envelope"] == key["path"]
            assert member["envelope_sha256"] == key["sha256"]
            assert member["sha256"] == hashlib.sha256(data).hexdigest()
            assert "lsm_scope" not in member and "index_name" not in member
            if name in (main, replay):
                assert member["format"] == "directory_wal_segment"
                assert member["lane"] == kind and member["segment"] == 1
            elif name == "runs/5.tbl":
                assert member["format"] == "directory_index_artifact"
                assert member["kind"] == kind and member["artifact_id"] == 5
            else:
                assert member["format"] == "directory_manifest_artifact"
                assert member["kind"] == kind

    snapshot = rotate.directory_envelope_members(voter.root)

    def audit(rows):
        receipts = {}
        for row in rows:
            receipt = receipts[row["ref"]] = dict(status="requires_key")
            if row["format"] == "directory_wal_segment":
                receipt["wal_cipher_counts"] = {"aes256-gcm": 1}
            if row["format"] == "directory_manifest_artifact":
                receipt["manifest_cipher_counts"] = {
                    "aes256-gcm": int(row["kind"] == "sealed")
                }
        check_secondary_coverage(
            voter.root, snapshot[2], rows, list(receipts.values()), voter.root
        )
        return receipts

    receipts = audit(copies)

    def commitment(rows, reports):
        return secondary_commitment(voter.root, voter.root, rows, reports)

    def coverage(rows):
        (report,) = reconcile_directory_envelopes(
            {voter.root: snapshot},
            rows,
            [receipts[row["ref"]] for row in rows],
            voter.root,
        )
        return report["status"]

    assert commitment(copies, receipts)
    assert coverage(copies) == "verified"
    mounted = SnapshotPaths()
    for row in copies:
        mounted.register(voter.root, row, receipts[row["ref"]])
    verified = verify_mounted_files(
        {voter.root: "restored"}, {"restored"}, mounted.envelopes, inventory=mounted
    )
    assert verified["verified_payloads"] == len(journals) * len(files) + 6

    # A missing journal envelope must not cause replay to silently skip
    # its orphaned payloads after the volume is detached.
    omitted = by_path[journals[0] / "directory.key"]
    orphaned = [row for row in copies if row is not omitted]
    assert coverage(orphaned) == "unverified"
    with pytest.raises(ValueError):
        commitment(orphaned, {row["ref"]: receipts[row["ref"]] for row in orphaned})

    key = by_path[journals[0] / "directory.key"]
    run = by_path[journals[0] / "runs/5.tbl"]
    table = by_path[journals[0].parent / "directory.key"]
    for original, altered in (
        (key, dict(key, secondary_index_version=6)),
        (run, dict(run, artifact_id=7)),
        (run, dict(run, index_name="change_journal", lsm_scope="change_journal")),
        (table, {k: v for k, v in table.items() if k != "secondary_index_version"}),
    ):
        invalid = [altered if row is original else row for row in copies]
        with pytest.raises(ValueError):
            audit(invalid)
        with pytest.raises(ValueError):
            commitment(invalid, receipts)

    for name in files:
        omitted = by_path[journals[0] / name]
        remaining = [row for row in copies if row is not omitted]
        with pytest.raises(ValueError):
            audit(remaining)
        if name in (main, replay, "wal.protection", "wal/index", "manifest.bin"):
            # Both groups contain this member. An intact sibling cannot fill
            # the gap when the first group's copy and receipt disappear.
            partial = receipts.copy()
            del partial[omitted["ref"]]
            with pytest.raises(ValueError):
                commitment(remaining, partial)
    segment = by_path[journals[0] / replay]
    changed = receipts.copy()
    changed[segment["ref"]] = dict(receipts[segment["ref"]], size_bytes=7)
    with pytest.raises(ValueError):
        commitment(copies, changed)
    for wrong in (journals[0].parent, journals[1]):
        other = by_path[wrong / "directory.key"]
        shifted = dict(
            segment,
            owner=other["owner"],
            envelope=other["path"],
            envelope_sha256=other["sha256"],
        )
        mismatched = [shifted if row is segment else row for row in copies]
        with pytest.raises(ValueError):
            audit(mismatched)
        with pytest.raises(ValueError):
            commitment(mismatched, receipts)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "descriptor",
        "checkpoint",
        "journal",
        "link",
        "sequence",
        "unused",
        "unpinned",
        "digest",
        "omitted",
        "gap",
    ],
)
def test_replica_manifest_inventory(voter, fault):
    import sys
    from verify_retained_backup_keys import check_secondary_coverage

    primary = voter.paths[1]
    store = primary / ".repair-shadow-12-0/indexes/links/forward"
    store.mkdir(parents=True)
    (store / "wal.protection").write_bytes(bytes(64))
    files = {
        "manifest.bin": struct.pack("<8sQQQ32x", b"AFDMSET1", 5, 6, 30),
        "manifest-5.checkpoint": b"current",
        "manifest-2.checkpoint": b"retained",
        "manifest-6.journal": struct.pack("<8sQQ32x", b"AFDMSEG1", 6, 31),
        "manifest-6.next": struct.pack("<8sQQ32x", b"AFDMNXT1", 6, 7),
        "manifest-7.journal": struct.pack("<8sQQ32x", b"AFDMSEG1", 7, 33),
    }
    for name, content in files.items():
        (store / name).write_bytes(content)
    rotate.run([*voter.command, "--max-envelopes", "5"])
    cmd = [*voter.command, "--antfly", sys.executable, "--inventory-profile", "current"]
    digest = hashlib.sha256(b"retained").hexdigest()
    if fault != "unpinned":
        cmd.extend(
            [
                "--retained-index-checkpoint",
                str(store / "manifest-2.checkpoint"),
                "00" * 32 if fault == "digest" else digest,
                "18",
            ]
        )
    if fault == "unused":
        cmd.extend(["--retained-index-checkpoint", str(store / "missing"), digest, "1"])
    if fault in ("descriptor", "journal", "checkpoint"):
        (
            store
            / {
                "descriptor": "manifest.bin",
                "journal": "manifest-7.journal",
                "checkpoint": "manifest-5.checkpoint",
            }[fault]
        ).unlink()
    if fault == "link":
        (store / "manifest-6.next").write_bytes(
            struct.pack("<8sQQ32x", b"AFDMNXT1", 6, 6)
        )
    if fault == "sequence":
        (store / "manifest-6.journal").write_bytes(
            struct.pack("<8sQQ32x", b"AFDMSEG1", 6, 32)
        )
    if fault not in (None, "omitted", "gap"):
        with pytest.raises(ValueError, match="checkpoint|journal|manifest"):
            rotate.run(cmd)
        return
    copies = rotate.run(cmd)["copies"]
    rows = {
        item["path"]: item
        for item in copies
        if item["format"] == "directory_manifest_artifact"
        and Path(item["path"]).parent == store
    }
    assert set(rows) == {str(store / name) for name in [*files, "wal.protection"]}
    assert rows[str(store / "wal.protection")]["kind"] == "wal_protection"
    assert all(item["lsm_scope"] == "graph_forward" for item in rows.values())
    assert rows[str(store / "manifest-5.checkpoint")]["sequence"] == 30
    assert rows[str(store / "manifest-2.checkpoint")]["sequence"] == 18
    if fault == "omitted":
        copies.remove(rows[str(store / "manifest-6.next")])
    results = [
        dict(
            status="requires_key",
            manifest_cipher_counts={"aes256-gcm": 1 if fault == "gap" else 2},
        )
        for item in copies
    ]
    args = (
        primary,
        rotate.directory_envelope_members(primary)[2],
        copies,
        results,
        voter.root,
    )
    if fault:
        with pytest.raises(ValueError):
            check_secondary_coverage(*args)
    else:
        check_secondary_coverage(*args)


@pytest.mark.parametrize("fault", [None, "owner", "mixed", "no_profile"])
def test_sealed_index_manifest_inherits_primary(voter, monkeypatch, fault):
    import sys
    import collect_vector_inventory as collector
    from verify_retained_backup_keys import check_secondary_coverage

    primary = voter.paths[1]
    store = primary / "indexes/words/index"
    (store / "runs").mkdir(parents=True)
    (store / "runs/2.tbl").write_bytes(b"run")
    (store / "manifest.bin").write_bytes(b"AFDMCK04" + bytes(24))
    if fault == "mixed":
        (store / "manifest-1.journal").touch()
    rotate.run([*voter.command, "--max-envelopes", "5"])
    envelope = primary / "directory.key"

    def probe(command, timeout):
        assert list(map(str, command[1:])) == [
            "storage",
            "verify-directory-index-checkpoint",
            str(store),
            str(envelope),
            command[5],
            str(voter.rings[1]),
            "--lsm-scope",
            "text_catalog",
            "--index-name",
            "words",
        ]
        return dict(
            format="directory_index_checkpoint",
            lsm_scope="text_catalog",
            index_name="words",
            manifest_cipher="aes256-gcm",
            sha256="31" * 32,
            envelope_sha256="00" * 32
            if fault == "owner"
            else hashlib.sha256(envelope.read_bytes()).hexdigest(),
        )

    monkeypatch.setattr(collector, "native_report", probe)
    generations = rotate.directory_envelope_members(primary)[2]
    if fault == "no_profile":
        parents = {primary: dict(recovery_profile="current")}
        with pytest.raises(ValueError, match="independent journal envelope"):
            collector.ReplicaIndexes(None, None).extend([], generations, parents)
        journal = primary / "change_journal/directory.key"
        copies = [
            dict(
                format="directory_key",
                path=str(journal),
                ref="journal",
                sha256=hashlib.sha256(journal.read_bytes()).hexdigest(),
                owner="journal",
                recovery_profile="current",
            )
        ]
        with pytest.raises(ValueError, match="recovery profile"):
            collector.ReplicaIndexes(None, None).extend(copies, generations, parents)
        return
    cmd = [*voter.command, "--antfly", sys.executable, "--inventory-profile", "current"]
    if fault:
        with pytest.raises(ValueError, match="sealed"):
            rotate.run(cmd)
        return
    copies = rotate.run(cmd)["copies"]
    (row,) = [item for item in copies if item["format"] == "directory_index_checkpoint"]
    assert row["path"] == str(store) and row["sha256"] == "31" * 32
    check_secondary_coverage(
        primary,
        generations,
        copies,
        [dict(status="requires_key") for _ in copies],
        voter.root,
    )


@pytest.mark.parametrize("late", ["segment", "manifest", "staging", "overlap"])
def test_remounted_secondary_coverage_requires_same_generation(voter, late):
    import sys
    from recovery.snapshots import SnapshotPaths, verify_mounted_files

    primary = voter.paths[1]
    segments = primary / "indexes/words/segments"
    segments.mkdir(parents=True)
    (segments / "1.seg").write_bytes(b"original")
    rotate.run([*voter.command, "--max-envelopes", "5"])
    command = [
        *voter.command,
        "--antfly",
        sys.executable,
        "--inventory-profile",
        "current",
    ]
    copies = rotate.run(command)["copies"]

    def snapshot(items):
        pins = SnapshotPaths()
        for row in items:
            receipt = {"status": "requires_key"}
            if row.get("kind") == "wal_current":
                receipt["wal_control_hex"] = Path(row["path"]).read_bytes().hex()
            pins.register(voter.root, row, receipt)
        return pins

    mounted = SnapshotPaths()
    mounted.include(snapshot(copies))

    def check():
        return verify_mounted_files(
            {voter.root: "restored"}, {"restored"}, mounted.envelopes, inventory=mounted
        )

    assert check()["verified_payloads"] == 1 + len(voter.store_controls)
    if late == "segment":
        (segments / "2.seg").write_bytes(b"unlisted")
    elif late == "manifest":
        (segments.parent / "manifest-3.checkpoint").touch()
    elif late == "staging":
        (segments / "1.seg.tmp-3").touch()
    else:
        mounted.include(
            snapshot([row for row in copies if row.get("kind") != "text_segment"])
        )
    with pytest.raises(ValueError, match="index member|secondary index"):
        check()


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing_group",
        "missing_session",
        "pending",
        "wrong_plan",
        "other_key",
        "other_store",
        "other_owner",
        "marker",
        "missing_control",
        "stale_completion",
    ],
)
def test_fleet_replays_approved_voter_rotation(voter, fault):
    import sys
    from recovery import voter_rotation

    final = rotate.run([*voter.command, "--max-envelopes", "5"])
    copies = rotate.run(
        [
            *voter.command,
            "--antfly",
            sys.executable,
            "--inventory-profile",
            "rotated",
        ]
    )["copies"]
    roots = [str(p) for p in voter.paths if p.name != "change_journal"]
    if fault in ("missing_group", "missing_session"):
        omitted = voter.paths[3 if fault == "missing_group" else 0]
        roots.remove(str(omitted))
        copies = [c for c in copies if not Path(c["path"]).is_relative_to(omitted)]
    if fault == "missing_control":
        copies = [c for c in copies if c["path"] != str(voter.paths[0] / "wal/index")]
    rows = []
    for item in copies:
        envelope = Path(item.get("envelope", item["path"]))
        store = final["stores"][str(envelope.parent.relative_to(voter.root))]
        rows.append(
            dict(
                ref=item["ref"],
                object_id=store["store_id"],
                wrapping_key_id=store["wrapping_key_id"],
                key_dependency=store["key_dependency"],
            )
        )
    if fault == "pending":
        final["pending"] = ["api-transaction-sessions"]
    elif fault == "wrong_plan":
        final["plan_sha256"] = "0" * 64
    elif fault == "other_key":
        rows[0]["wrapping_key_id"] = "other"
    elif fault == "other_store":
        rows[0]["object_id"] = "de" * 16
    elif fault == "other_owner":
        copies[0]["owner"] = "other"
    elif fault == "marker":
        next(c for c in copies if c.get("kind") == "wal_protection")["sha256"] = (
            "0" * 64
        )
    completed = voter.plan.with_name("completed.json")
    completed.write_text(json.dumps(final))
    pin = dict(
        root=str(voter.root),
        plan=voter.plan.name,
        plan_sha256=hashlib.sha256(voter.plan.read_bytes()).hexdigest(),
        completion=completed.name,
        completion_sha256=hashlib.sha256(completed.read_bytes()).hexdigest(),
    )
    voter_rotation.validate_pins([pin], voter.plan.parent, set())
    if fault == "stale_completion":
        completed.write_text(completed.read_text() + " ")
    entry = dict(scope=dict(directory_envelope_roots=roots), voter_rotations=[pin])

    def verify():
        return voter_rotation.reconcile(
            entry, copies, dict(copies=rows), Path.read_bytes
        )

    if fault:
        with pytest.raises((KeyError, ValueError)):
            verify()
    else:
        (summary,), rotations = verify()
        live = rotations[summary["root_id"]]
        assert live.refs == {
            row["ref"] for row in copies if row["format"] == "directory_key"
        }
        assert (live.predecessor, live.successor) == ("old", "new")
        assert summary["stores"] == 5 and summary["plan_sha256"] == final["plan_sha256"]


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "relabel",
        "missing",
        "duplicate",
        "unknown",
        "omitted",
        "key",
        "unbound",
        "node",
    ],
)
def test_rotation_recovery_requires_every_live_store(fault):
    from recovery.voter_rotation import RotatedVoter, require_live_roster

    rotations = {}
    members = []
    for node in (4, 5):
        root = f"{node:02x}" * 16
        refs = frozenset(f"{node}/{role}" for role in ("sessions", "table", "journal"))
        rotations[root] = RotatedVoter("old", "new", f"{node:02x}" * 32, refs)
        members.append(
            dict(voter=str(node), data_root_id=root, stores=dict.fromkeys(refs, "new"))
        )
    if fault is None:
        require_live_roster(rotations, members[::-1])
        return
    first = members[0]
    if fault == "relabel":
        first["voter"] = "named"
    elif fault == "missing":
        members.pop()
    elif fault == "duplicate":
        members.append(first)
    elif fault == "unknown":
        first["data_root_id"] = "cc" * 16
    elif fault == "omitted":
        del first["stores"]["4/journal"]
    elif fault == "key":
        first["stores"]["4/sessions"] = "old"
    elif fault == "unbound":
        del first["data_root_id"]
    elif fault == "node":
        first["node_id"] = 5
    with pytest.raises(ValueError):
        require_live_roster(rotations, members)


@pytest.mark.parametrize("index", [0, 1])
@pytest.mark.parametrize(
    "name", ["wal.protection", "wal/index", "wal/checkpoint.index", "wal/replay.index"]
)
def test_strict_voter_control_coverage_is_bound_to_each_physical_copy(
    voter, index, name
):
    from recovery.envelope_rotation import check_voter_controls
    from recovery.snapshots import SnapshotPaths, verify_mounted_files

    store = voter.paths[index]
    (store / "wal/checkpoint.index").write_bytes(struct.pack("<16xQQ36x", 1, 0))
    (store / "wal/replay.index").write_bytes(struct.pack("<16xQQQQ36x", 1, 2, 0, 8))
    final = rotate.run([*voter.command, "--max-envelopes", "5"])
    rows = rotate.run([*voter.command, "--inventory-profile", "rotated"])["copies"]
    copies = [
        item
        for item in rows
        if Path(item.get("envelope", item["path"])).parent == store
    ]
    receipt = final["stores"][str(store.relative_to(voter.root))]
    receipts = {
        item["ref"]: dict(
            object_id=receipt["store_id"], wrapping_key_id=receipt["wrapping_key_id"]
        )
        for item in copies
    }

    def check():
        return check_voter_controls(
            voter.root,
            copies,
            receipts,
            family="primary",
            generations=rotate.directory_envelope_members(store)[2],
        )

    refs = check()
    assert len(refs) == 4
    assert refs == check_voter_controls(voter.root, copies, receipts, family="primary")
    target = next(item for item in copies if Path(item["path"]) == store / name)
    copies.remove(target)
    with pytest.raises(ValueError):
        check()
    copies.append(target)
    assert check() == refs
    target["recovery_profile"] = "other"
    with pytest.raises(ValueError):
        check()
    target["recovery_profile"] = "rotated"
    pins = SnapshotPaths()
    pins.register_voter_wals(voter.root, copies, refs)
    (store / "wal/replay.segments").write_bytes(b"plaintext")
    with pytest.raises(ValueError, match="differ from disk"):
        check()
    with pytest.raises(ValueError, match="unlisted mounted voter WAL control"):
        verify_mounted_files(
            {store: "local"},
            set(),
            {
                p: hashlib.sha256(p.read_bytes()).hexdigest()
                for p in store.rglob("directory.key")
            },
            inventory=pins,
        )


@pytest.mark.parametrize("family", ["session", "metadata"])
def test_strict_detached_receipts_require_explicit_root_even_after_copy_is_renamed(
    tmp_path, family
):
    from recovery.envelope_rotation import require_voter_roots
    from recovery.quepaxa import catalog_targets
    from recovery.replica_directories import transaction_sessions

    owner = (
        catalog_targets(2, ("ab" * 16).encode().hex())[1].owner
        if family == "metadata"
        else transaction_sessions("12" * 16).owner
    )
    item = dict(
        format="directory_key", path="retained/cache/directory.key", owner=owner
    )
    for roots in ([], [tmp_path / "live"], [tmp_path / "retained/cache/wal"]):
        with pytest.raises(ValueError, match="covering directory root"):
            require_voter_roots([item], tmp_path, roots)
    require_voter_roots([item], tmp_path, [tmp_path / "retained"])
    require_voter_roots([item], tmp_path, [tmp_path / "retained/cache"])


@pytest.mark.parametrize("last", [False, True])
def test_resume_syncs_uncertain_successor_before_progress(voter, monkeypatch, last):
    import os

    command = [*voter.command, "--max-envelopes", "5"]
    if last:
        rotate.run([*voter.command, "--max-envelopes", "4"])
    native = rotate.subprocess.run

    def lose_reply(argv, **kwargs):
        result = native(argv, **kwargs)
        if argv[2] == "rewrap-directory-primary":
            raise subprocess.TimeoutExpired(argv, 1)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(rotate.subprocess, "run", lose_reply)
        with pytest.raises(subprocess.TimeoutExpired):
            rotate.run(command)
    written = voter.writes.copy()
    directory = written[-1].stat()
    sync = os.fsync

    def unavailable(fd):
        if os.path.samestat(os.fstat(fd), directory):
            raise OSError("lost publication barrier")
        sync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", unavailable)
        with pytest.raises(OSError, match="lost publication barrier"):
            rotate.run(command)
    assert voter.writes == written
    assert rotate.run(command)["phase"] == "rewrapped"
    assert voter.writes == voter.paths


def test_voter_rechecks_approval_after_retained_scan(frozen_voter, monkeypatch):
    voter = frozen_voter
    approve_history(voter)
    approved = voter.plan.read_bytes()
    current = rotate.roster_current
    command = [*voter.command, "--max-envelopes", "5"]
    retained = voter.history[0] / "directory.key"

    def withdraw(pins):
        result = current(pins)
        if len(voter.writes) == 1 and retained in pins:
            voter.plan.write_bytes(approved + b" ")
        return result

    with monkeypatch.context() as fault:
        fault.setattr(rotate, "roster_current", withdraw)
        with pytest.raises(ValueError, match="rotation inputs changed"):
            rotate.run(command)
    assert voter.writes == voter.paths[:1]
    with pytest.raises(ValueError, match="unapproved"):
        rotate.run(command)
    voter.plan.write_bytes(approved)
    assert rotate.run(command)["phase"] == "rewrapped"
    assert voter.writes == voter.paths


def account_directory(path, independent=False):
    path.mkdir(parents=True)
    head = b"AFROOTI1" + (1).to_bytes(4, "little") + b"z" * 16
    (path / "root_identity.checkpoint").write_bytes(
        head + zlib.crc32(head).to_bytes(4, "little")
    )
    (path / "wal.protection").write_bytes(bytes(64))
    (path / "directory.key").write_bytes(bytes([55, 2 if independent else 0]))
    (path / "wal").mkdir()
    (path / "wal/index").write_bytes(struct.pack("<16xQQ36x", 1, 0))
    return path


def data_auth_command(voter, monkeypatch, independent=False, custom=False):
    from recovery.metadata_auth import DATA_AUTH_KEYRINGS

    for name in DATA_AUTH_KEYRINGS:
        monkeypatch.delenv(name, raising=False)
    base = voter.root.parent
    common = voter.command[: voter.command.index("--plan")]
    if custom:
        auth = base / "outside" / "auth"
    else:
        target = base / "data" / "replicas"
        target.parent.mkdir()
        voter.root.rename(target)
        voter.paths[:] = [target / item.relative_to(voter.root) for item in voter.paths]
        voter.root = target
        common[common.index("--root") + 1] = str(target)
        auth = base / "metadata" / "auth"
    account_directory(auth, independent)
    if independent:
        ring = base / "historical"
        ring.write_text(
            json.dumps(dict(active="archive", keys=[dict(id="archive", key="03" * 32)]))
        )
        ring.chmod(0o600)
        extra = [
            "--independent-auth-root",
            str(auth),
            "--auth-keyring",
            str(ring),
            "--auth-profile",
            "accounts",
        ]
    else:
        extra = ["--auth-root", str(auth)]
    return common, extra, auth


def test_data_reprocess_rotation_pins_the_session_sibling(voter):
    from recovery import voter_rotation as fleet
    from recovery.retained_inventory import inventory
    from recovery.replica_roster import LiveReplicaOwners
    import shutil

    jobs = shutil.copytree(voter.paths[0], voter.root / "api-artifact-reprocess-jobs")
    envelope = jobs / "directory.key"
    envelope.write_bytes(b"\x09\x00")
    with pytest.raises(ValueError):
        rotate.run([*voter.command, "--max-envelopes", "1"])
    assert not voter.writes
    command = approve_data_auth(voter, voter.command[: voter.command.index("--plan")])
    assert rotate.run([*command, "--max-envelopes", "1"])["phase"] == "rewrapping"
    final = rotate.run([*command, "--max-envelopes", "12"])
    assert final["phase"] == "rewrapped"
    assert voter.writes.count(jobs) == 1 and envelope.read_bytes() == b"\x09\x01"
    manifest = rotate.run([*command, "--inventory-profile", "primary"])
    exported = inventory(json.dumps(manifest), key_descriptors=True, mount_pins={})
    rows = [item for item in exported if Path(item["path"]).is_relative_to(jobs)]
    assert len(rows) == 3 and {item["recovery_profile"] for item in rows} == {"primary"}
    key = next(item for item in rows if item["format"] == "directory_key")
    assert (
        key["owner"]
        == hashlib.sha256(
            (
                "antfly/api-workflow/v1/artifact_reprocess/antfly/data-sessions/v1/"
                + "12" * 16
            ).encode()
        ).hexdigest()
    )
    keys = [item for item in exported if item["format"] == "directory_key"]
    paths = {item["ref"]: item["path"] for item in keys}
    owners = {item["ref"]: item["owner"] for item in keys}
    member = dict(cluster="test", voter="4", stores=list(reversed(paths)))
    assert LiveReplicaOwners().bind_member(member, paths, owners)[key["ref"]] == 4
    member["stores"].remove(key["ref"])
    with pytest.raises(ValueError, match="artifact reprocess"):
        LiveReplicaOwners().bind_member(member, paths, owners)
    missing = [item for item in exported if item not in rows]
    with pytest.raises(ValueError, match="unlisted artifact reprocess"):
        inventory(
            json.dumps(dict(manifest, copies=missing)),
            key_descriptors=True,
            mount_pins={},
        )
    fleet.require_rotated_primaries(exported, exported, primary_profile="primary")
    with pytest.raises(ValueError):
        fleet.require_rotated_primaries(exported, missing, primary_profile="primary")
    for field, value in (("owner", "aa" * 32), ("recovery_profile", "other")):
        wrong = [
            dict(item, **{field: value}) if item is key else item for item in exported
        ]
        with pytest.raises(ValueError, match="artifact reprocess"):
            inventory(json.dumps(dict(manifest, copies=wrong)), key_descriptors=True)


def approve_data_auth(voter, options):
    plan = rotate.run(options)
    voter.plan.write_text(json.dumps(plan))
    return [
        *options,
        "--plan",
        str(voter.plan),
        "--expect-plan-sha256",
        hashlib.sha256(voter.plan.read_bytes()).hexdigest(),
    ]


@pytest.mark.parametrize("managed", [False, True])
def test_auth_controls_and_writes_share_remaining_turn_budget(
    voter, monkeypatch, managed
):
    common, options, _ = data_auth_command(voter, monkeypatch, independent=True)
    command = approve_data_auth(voter, [*common, *options])
    native = rotate.subprocess.run
    seen = set()
    clock = 100.0
    deadline = 110.0 if managed else None

    def measured(argv, **opts):
        nonlocal clock
        operation = argv[2]
        seen.add((operation, opts["check"]))
        standalone = (
            60 if operation in ("rewrap-directory-primary", "verify-auth-store") else 30
        )
        expected = deadline - clock if managed else standalone
        assert opts["timeout"] == pytest.approx(expected)
        clock += 0.01
        return native(argv, **opts)

    monkeypatch.setattr(time, "monotonic", lambda: clock)
    monkeypatch.setattr(rotate.subprocess, "run", measured)
    result = rotate.run([*command, "--max-envelopes", "1"], deadline=deadline)
    assert result["phase"] == "rewrapping" and len(voter.writes) == 1
    assert seen == {
        ("verify-directory-key", True),
        ("verify-directory-key", False),
        ("verify-directory-manifest", True),
        ("verify-auth-store", True),
        ("rewrap-directory-primary", True),
    }


@pytest.mark.parametrize(
    "independent,custom", [(False, False), (True, False), (True, True), (False, True)]
)
def test_data_auth_follows_rotation_and_cold_recovery(
    voter, monkeypatch, independent, custom
):
    from recovery import voter_rotation as fleet

    common, extra, auth = data_auth_command(voter, monkeypatch, independent, custom)
    command = approve_data_auth(voter, [*common, *extra])
    plan = json.loads(voter.plan.read_text())
    assert plan["auth"]["role"] == ("auth" if independent else "primary")
    assert rotate.run([*command, "--max-envelopes", "2"])["phase"] == "rewrapping"
    final = rotate.run([*command, "--max-envelopes", "10"])
    assert final["phase"] == "rewrapped"
    assert voter.writes == voter.paths + ([] if independent else [auth])
    assert rotate.run(command) == final
    exported = rotate.run([*command, "--inventory-profile", "primary"])["copies"]
    account_rows = [row for row in exported if row["owner"] == plan["auth"]["owner"]]
    assert len(account_rows) == 3
    fleet.require_rotated_primaries(exported, exported, primary_profile="primary")
    if independent:
        renamed = [
            dict(r, recovery_profile="primary") if r in account_rows else r
            for r in exported
        ]
        with pytest.raises(ValueError, match="independent account recovery profile"):
            fleet.require_rotated_primaries(
                exported, renamed, primary_profile="primary"
            )
    assert {row["recovery_profile"] for row in account_rows} == {
        "accounts" if independent else "primary"
    }
    keys = [row for row in exported if row["format"] == "directory_key"]
    account = next(item for item in keys if item["path"] == str(auth / "directory.key"))
    roots = [
        str(path) for path in [*voter.paths, auth] if path.name != "change_journal"
    ]
    completed = voter.plan.with_name("complete.json")
    completed.write_text(json.dumps(final))
    pin = dict(
        root=str(voter.root),
        plan=voter.plan,
        plan_sha256=final["plan_sha256"],
        completion=completed,
        completion_sha256=hashlib.sha256(completed.read_bytes()).hexdigest(),
    )
    entry = dict(scope=dict(directory_envelope_roots=roots), voter_rotations=[pin])
    rows = []
    stores = {}
    for item in exported:
        path = Path(item.get("envelope", item["path"])).parent
        if path == auth:
            store = (
                plan["independent_auth"]["receipt"]
                if independent
                else final["stores"]["auth"]
            )
        else:
            store = final["stores"][str(path.relative_to(voter.root))]
        rows.append(
            dict(
                ref=item["ref"],
                object_id=store["store_id"],
                wrapping_key_id=store["wrapping_key_id"],
                key_dependency=store["key_dependency"],
                envelope_cipher="aes256-gcm",
                status="verified",
                expected_sha256=item["sha256"],
            )
        )
        if item["format"] == "directory_key":
            stores[item["ref"]] = store["wrapping_key_id"]

    def replay():
        return fleet.reconcile(entry, exported, dict(copies=rows), Path.read_bytes)[1]

    rotated = replay()
    if voter.root.parts[-2:] == ("data", "replicas"):
        # A full QuePaxa audit must bind this unchanged key even when the
        # approved operation touched only consensus storage.
        def consensus(prohibited):
            rotation = SimpleNamespace(
                root=voter.root, predecessors={prohibited}, successors={}, unchanged={}
            )
            fleet._consensus_auth(
                rotation,
                {Path(item["path"]): item for item in exported},
                {row["ref"]: row for row in rows},
                set(),
                set(),
                set(),
                set(),
            )
            return rotation.unchanged

        assert consensus("wal-old") == {account["ref"]: stores[account["ref"]]}
        with pytest.raises(ValueError, match="invalid independent auth receipt"):
            consensus(stores[account["ref"]])
    member = dict(
        cluster="test", voter="4", data_root_id=plan["root_id"], stores=stores
    )
    fleet.require_live_roster(rotated, [member])
    from recovery.retained_inventory import verify_reopened_envelopes

    by_ref = {row["ref"]: row for row in rows}
    reopened = {
        Path(item["path"]): (by_ref[item["ref"]]["object_id"], item["sha256"])
        for item in keys
    }
    approved = {
        p: receipt
        for p, receipt in reopened.items()
        if not independent or p.parent != auth
    }
    assert verify_reopened_envelopes(voter.plan.parent, reopened, approved) == len(
        approved
    )
    del reopened[auth / "directory.key"]
    with pytest.raises(ValueError, match="reopened"):
        verify_reopened_envelopes(voter.plan.parent, reopened, approved)
    assert stores[account["ref"]] == ("archive" if independent else "new")
    assert (account["ref"] in rotated[plan["root_id"]].refs) is not independent
    del stores[account["ref"]]
    with pytest.raises(ValueError, match="recovery member"):
        fleet.require_live_roster(rotated, [member])
    observed = rotate.directory_envelope_members(auth, track_payloads=True)[2]
    fleet.check_rotation_mounts(rotated, observed)
    observed[auth] = (0, 0)
    with pytest.raises(ValueError, match="auth mount changed"):
        fleet.check_rotation_mounts(rotated, observed)
    if independent:
        account["recovery_profile"] = "primary"
        with pytest.raises(ValueError, match="auth profile"):
            replay()
        account["recovery_profile"] = "accounts"
    account["owner"] = "antfly/auth-store/v1/" + "bb" * 16
    with pytest.raises(ValueError):
        replay()


def test_data_auth_default_declaration_precedence_and_retries(voter, monkeypatch):
    common, extra, auth = data_auth_command(voter, monkeypatch)
    with pytest.raises(ValueError, match="declare --auth-root"):
        rotate.run(common)
    monkeypatch.setenv("ANTFLY_RAFT_PRIMARY_KEYRING", str(voter.rings[0]))
    assert rotate.run(common)["auth"]["role"] == "primary"
    monkeypatch.setenv("ANTFLY_QUEPAXA_METADATA_KEYRING", str(voter.plan))
    with pytest.raises(ValueError, match="runtime selection"):
        rotate.run([*common, *extra])
    monkeypatch.setenv("ANTFLY_AUTH_DIRECTORY_KEYRING", str(voter.rings[0]))
    command = approve_data_auth(voter, common)
    assert rotate.run([*command, "--max-envelopes", "1"])["phase"] == "rewrapping"
    auth.rename(auth.with_name("old"))
    account_directory(auth)
    with pytest.raises(ValueError, match="changed voter plan"):
        rotate.run([*command, "--max-envelopes", "1"])
    assert voter.writes == voter.paths[:1]


def test_data_auth_requires_positive_independent_reopen(voter, monkeypatch):
    common, extra, auth = data_auth_command(voter, monkeypatch, True)
    with pytest.raises(ValueError, match="independent auth requires"):
        rotate.run([*common, *extra[:2]])
    command = approve_data_auth(voter, [*common, *extra])
    native = rotate.subprocess.run

    def fail_users(command, **kwargs):
        if command[2] == "verify-auth-store":
            raise subprocess.CalledProcessError(1, command)
        return native(command, **kwargs)

    monkeypatch.setattr(rotate.subprocess, "run", fail_users)
    with pytest.raises(subprocess.CalledProcessError):
        rotate.run([*command, "--max-envelopes", "1"])
    assert not voter.writes


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_data_auth_inventory_collects_separate_mount(tmp_path, backend, capsys):
    import verify_retained_backup_keys as retained

    from recovery.metadata_auth import require_data_auth

    disk = tmp_path.resolve() / "data" / "replicas"
    auth = account_directory(tmp_path.resolve() / "metadata" / "auth")
    if backend == "raft":
        import test_collect_raft_snapshot_inventory as fixtures

        voter = fixtures.enrolled_voter(disk)
        # Snapshot-only inventory does not own the account directory.
        assert fixtures.collector.collect([voter])["copies"]

        def collect(*roots):
            return fixtures.collector.collect(
                [voter], tables=[(voter[0], "table")], auth_roots=roots
            )["copies"]
    else:
        import test_collect_quepaxa_data_inventory as fixtures

        node, root, *profiles = fixtures.replica(tmp_path, 4)
        disk.parent.mkdir()
        root.rename(disk)

        def collect(*roots):
            return fixtures.collector.collect(
                fixtures.SCOPE,
                [4],
                fixtures.SHARDS,
                [(node, disk, *profiles)],
                auth_roots=roots,
            )["copies"]

    with pytest.raises(ValueError, match="requires --auth-root"):
        collect()
    rows = collect((disk, auth, "accounts"))
    entries = [r for r in rows if r.get("recovery_profile") == "accounts"]
    assert len(entries) == 3
    assert {r["owner"] for r in entries} == {"antfly/auth-store/v1/" + "7a" * 16}
    require_data_auth(rows, Path(), {})
    manifest = tmp_path / "without-account.json"
    manifest.write_text(
        json.dumps(dict(version=1, copies=[r for r in rows if r not in entries]))
    )
    assert (
        retained.main(
            [str(manifest), "--retiring-key", "old", "--require-key-descriptors"]
        )
        == 2
    )
    assert "--auth-root" in capsys.readouterr().err
    key = next(r for r in entries if r["format"] == "directory_key")
    assert key["path"] == str(auth / "directory.key")
    key["owner"] = "antfly/data-sessions/v1/" + "7a" * 16
    with pytest.raises(ValueError, match="requires --auth-root"):
        require_data_auth(rows, Path(), {})
    with pytest.raises(ValueError):
        collect((disk.parent, auth, "accounts"))
    auth.with_name("auth.restore-stage-b-a").mkdir()
    with pytest.raises(ValueError, match="pending data auth"):
        collect((disk, auth, "accounts"))


def test_data_auth_cold_roster_requires_default_live_account(tmp_path):
    from recovery.replica_roster import LiveReplicaOwners

    base = tmp_path.resolve()
    root = base / "data" / "replicas"
    paths = dict(
        sessions=root / "api-transaction-sessions" / "directory.key",
        auth=base / "metadata" / "auth" / "directory.key",
    )
    owners = dict(
        sessions="antfly/data-sessions/v1/" + "7e" * 16,
        auth="antfly/auth-store/v1/" + "6e" * 16,
    )
    member = dict(
        cluster="example", voter="4", stores={"sessions": "primary", "auth": "accounts"}
    )
    LiveReplicaOwners().bind_member(member, paths, owners)
    with pytest.raises(ValueError, match="missing from member"):
        LiveReplicaOwners().bind_member(
            dict(member, stores={"sessions": "primary"}), paths, owners
        )
    with pytest.raises(ValueError, match="expected data auth owner"):
        LiveReplicaOwners().bind_member(member, paths, dict(owners, auth="opaque"))


@pytest.mark.parametrize("extra", ["writer.lock", "other"])
def test_data_auth_rewrap_only_permits_new_empty_writer_lease(
    voter, monkeypatch, extra
):
    common, options, auth = data_auth_command(voter, monkeypatch)
    command = approve_data_auth(voter, [*common, *options])
    real = rotate.rewrap

    def unexpected(*args, **options):
        real(*args, **options)
        if args[1] == auth:
            (auth / extra).write_bytes(b"unexpected")

    monkeypatch.setattr(rotate, "rewrap", unexpected)
    with pytest.raises(ValueError, match="data auth (lock|layout)"):
        rotate.run([*command, "--max-envelopes", "10"])


def test_data_auth_ring_must_agree_with_retained_identities(voter, monkeypatch):
    common, options, _ = data_auth_command(voter, monkeypatch, True)
    conflicting = voter.plan.parent / "other-ring"
    conflicting.write_text(
        json.dumps(dict(active="archive", keys=[dict(id="archive", key="04" * 32)]))
    )
    conflicting.chmod(0o600)
    with pytest.raises(ValueError, match="inconsistent retained key identity"):
        rotate.run([*common, *options, "--retained-keyring", str(conflicting)])
    assert not voter.writes


@pytest.mark.parametrize(
    "flags,reason",
    [
        (["--max-envelopes", "2", "--max-rows", "1"], "row limit"),
        (["--max-envelopes", "1", "--max-bytes", "1"], "byte limit"),
    ],
)
def test_stopped_primary_enforces_shared_budgets(voter, flags, reason):
    with pytest.raises(ValueError, match=reason):
        rotate.run([*voter.command, *flags])
    assert not voter.writes
