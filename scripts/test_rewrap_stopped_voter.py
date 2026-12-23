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
import subprocess
import zlib
from types import SimpleNamespace

import pytest
import rewrap_stopped_voter as rotate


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
    for i, path in enumerate(paths):
        path.mkdir(parents=True)
        (path / "wal.protection").write_bytes(bytes(64))
        (path / "directory.key").write_bytes(bytes([i, 0]))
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
        if op == "rewrap-directory-primary":
            assert rest == rings
            envelope = target / "directory.key"
            data = envelope.read_bytes()
            assert data[1] == 0
            envelope.write_bytes(data[:1] + b"\1")
            writes.append(target)
            return
        assert op == "verify-directory-key"
        data = target.read_bytes()
        if options["check"] is False:
            assert data[1] == 1 and rest[0] == rings[0]
            return subprocess.CompletedProcess(
                command,
                1,
                stdout=b"",
                stderr=b"antfly storage: key (error.Unavailable)\n",
            )
        if data[1] not in (0, 1) or rings[data[1]] != rest[0]:
            raise subprocess.CalledProcessError(1, command)
        key = rest[0].name
        row = dict(
            format="directory_key",
            store_id=data[:1].hex() * 16,
            index_format="primary" if target.parent == paths[0] else "graph",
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

    monkeypatch.setattr(rotate.subprocess, "run", native)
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
        paths=paths, plan=plan, rings=rings, writes=writes, command=command, root=root
    )


def test_rotation_resumes_without_rewriting_completed_envelopes(voter):
    assert len(rotate.run(voter.command)["pending"]) == 5
    assert not voter.writes
    for expected in (3, 1, 0, 0):
        result = rotate.run([*voter.command, "--max-envelopes", "2"])
        assert len(result["pending"]) == expected
        assert voter.writes == voter.paths[: 5 - expected]
    assert result["phase"] == "rewrapped"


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
        with pytest.raises(BlockingIOError):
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
    assert len(manifest["copies"]) == 5
    assert len(voter.writes) == 5
    for item, path in zip(manifest["copies"], voter.paths, strict=True):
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
    assert len(copies) == 8
    by_path = {row["path"]: row for row in copies}
    parent = by_path[str(primary / "directory.key")]
    control = by_path[str(vectors / "CURRENT")]
    assert parent["sha256"] == control["envelope_sha256"]
    for name in ("block-2-4.afvb", "wal-7.afvw"):
        row = by_path[str(vectors / name)]
        assert row["control_ref"] == control["ref"]
        assert row["envelope_sha256"] == parent["sha256"]
        assert row["owner"] == parent["owner"]
