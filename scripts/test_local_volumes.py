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

"""Exercise the local voter transfer without privileges or real mounts."""

import gzip
import hashlib
import io
import json
import os
import tarfile
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import pytest

from recovery import local_volumes as volumes

VOTERS = (1, 2, 3, 4, 5, 6)


def bindings():
    return {v: hashlib.sha256(f"source {v}".encode()).digest() for v in VOTERS}


@pytest.fixture
def disks(tmp_path, monkeypatch):
    """Keep actual directory, image and file checks, simulating mount devices."""
    attached = {}
    mounts = []
    watch = volumes._observe

    @contextmanager
    def attach(name):
        number = len(mounts) + 1
        if number == 7:
            assert not attached, "replacement began before every source was offline"
        root = tmp_path / str(number) / name
        root.mkdir(parents=True)
        (root.parent / "disk.sparseimage").write_bytes(b"image")
        mounts.append(root)
        attached[root] = number
        try:
            yield root, None
        finally:
            attached.pop(root)

    def observe(path):
        return replace(watch(path), device=attached[path.parent])

    monkeypatch.setattr(volumes, "_encrypted_disk", attach)
    monkeypatch.setattr(Path, "is_mount", lambda path: path in attached)
    monkeypatch.setattr(volumes, "_observe", observe)
    return attached, mounts


@pytest.fixture
def fleet(tmp_path, disks):
    pytest.importorskip("cryptography")
    with volumes.VoterVolumes(tmp_path, VOTERS) as active:
        for voter, root in active.paths.items():
            assert not list(root.iterdir())
            (root / "db").mkdir()
            (root / "db" / "CURRENT").write_bytes(bytes([voter]) * 53)
            (root / "db" / "CURRENT").chmod(0o640)
            (root / "db" / "empty").mkdir()
            (root / "db" / "LOCK").touch()
        active.check()
        yield active
    assert not disks[0]
    assert not list(tmp_path.glob("physical-*"))


def test_late_source_change_rechecks_observed_cut_before_detach(
    fleet, disks, monkeypatch
):
    # Change a later voter before it is inventoried. Its own archive, checksum
    # and filesystem inventory will all be internally consistent.
    cursor = fleet.paths[VOTERS[-1]] / "db" / "CURRENT"
    expected = cursor.read_bytes()
    seal = volumes.seal
    observations = []

    def capture(*args):
        archive = seal(*args)
        if cursor.read_bytes() == expected:
            cursor.write_bytes(b"unexpected later cut")
        return archive

    def check():
        observations.append(cursor.read_bytes())
        if observations[-1] != expected:
            raise ValueError("changed cut")

    monkeypatch.setattr(volumes, "seal", capture)
    with pytest.raises(ValueError, match="changed cut"):
        fleet.replace(bindings(), verify_stopped=check)
    assert observations == [expected, b"unexpected later cut"]
    assert len(disks[1]) == len(disks[0]) == len(VOTERS)
    fleet.check()


def test_complete_physical_replacement(fleet, disks, monkeypatch):
    name = "d" * 128
    data = os.urandom(2 * volumes.BLOCK + 73)
    (fleet.paths[1] / name).write_bytes(data)
    with (fleet.paths[2] / "WAL").open("wb") as wal:
        wal.seek(2 * volumes.BLOCK)
        wal.write(b"end")
    sources, paths = fleet.identities, fleet.paths
    sealed = {}
    seal = volumes.seal

    def capture(key, path, chunks, identity):
        assert len(disks[0]) == 6
        result = seal(key, path, chunks, identity)
        sealed[identity] = key
        return result

    monkeypatch.setattr(volumes, "seal", capture)
    rows = fleet.replace(bindings(), verify_stopped=fleet.check)
    assert set(sealed) == set(bindings().values())
    assert len(set(sealed.values())) == 6
    assert len(disks[1]) == 12 and len(disks[0]) == 6
    fleet.check()
    assert (
        volumes.verify_captures(json.loads(json.dumps(rows)), sources, bindings())
        == fleet.identities
    )
    assert not set(sources.values()) & set(fleet.identities.values())
    assert all(str(path) not in json.dumps(rows) for path in paths.values())
    assert (fleet.paths[1] / name).read_bytes() == data
    assert (fleet.paths[2] / "WAL").read_bytes() == bytes(2 * volumes.BLOCK) + b"end"
    for voter, root in fleet.paths.items():
        assert root != paths[voter]
        assert (root / "db" / "CURRENT").read_bytes() == bytes([voter]) * 53
        assert (root / "db" / "CURRENT").stat().st_mode & 0o777 == 0o640
        assert (root / "db" / "LOCK").stat().st_size == 0
        assert (root / "db" / "empty").is_dir()


@pytest.mark.parametrize("change", ["capture", "source", "binding", "ciphertext"])
def test_failure_at_final_capture_keeps_all_sources(fleet, disks, monkeypatch, change):
    associated = bindings()
    original = volumes.verify_capture
    paths = []

    def verify(key, pins, *args):
        original(key, pins, *args)
        paths.append(pins[-1][0])
        if len(paths) == 6:
            if change == "capture":
                raise OSError("capture transfer failed")
            if change == "source":
                (fleet.paths[1] / "db" / "CURRENT").write_bytes(b"x" * 53)
            if change == "binding":
                associated[1] = b"z" * 32
            if change == "ciphertext":
                paths[0].write_bytes(b"changed")

    monkeypatch.setattr(volumes, "verify_capture", verify)
    with pytest.raises(
        (RuntimeError, OSError, ValueError), match="changed|transfer failed"
    ):
        fleet.replace(associated, verify_stopped=fleet.check)
    assert len(paths) == len(disks[0]) == len(disks[1]) == 6
    fleet.check()


def test_last_archive_sync_failure_keeps_all_sources(fleet, disks, monkeypatch):
    writes = []

    def sync(fd):
        writes.append(fd)
        if len(writes) == 6:
            raise OSError("cannot sync archive")

    monkeypatch.setattr(volumes.os, "fsync", sync)
    with pytest.raises(OSError, match="cannot sync archive"):
        fleet.replace(bindings(), verify_stopped=fleet.check)
    assert len(writes) == len(disks[0]) == len(disks[1]) == 6
    fleet.check()


def test_archive_bounds_enforced_on_source_and_ciphertext(fleet, disks, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(volumes, "_VOLUME_BYTES", 52)
        with pytest.raises(ValueError, match="oversized physical"):
            fleet.replace(bindings(), verify_stopped=fleet.check)
    monkeypatch.setattr(volumes, "LIMIT", 5)
    with pytest.raises(ValueError, match="fixture size"):
        fleet.replace(bindings(), verify_stopped=fleet.check)
    assert len(disks[0]) == len(disks[1]) == 6
    fleet.check()


@pytest.mark.parametrize("change", ["transfer", "late-write"])
def test_failed_restore_never_publishes_partial_fleet(
    fleet, disks, monkeypatch, change
):
    calls = []
    restore = volumes._restore

    def transfer(*args):
        calls.append(args[0])
        if len(calls) == 6:
            if change == "transfer":
                raise OSError("restore transfer failed")
            (calls[0] / "db" / "CURRENT").write_bytes(b"x" * 53)
        restore(*args)

    monkeypatch.setattr(volumes, "_restore", transfer)
    with pytest.raises(
        (OSError, RuntimeError), match="transfer failed|differs from captured"
    ):
        fleet.replace(bindings(), verify_stopped=fleet.check)
    assert len(calls) == 6 and not disks[0]
    assert not fleet.paths and not fleet.identities
    with pytest.raises(RuntimeError, match="incomplete"):
        fleet.check()


def test_unseal_requires_the_archive_verified_before_detach(fleet, disks, monkeypatch):
    mount = fleet._mount

    def replace_archive(stack):
        replacements = mount(stack)
        archive = next(fleet.workspace.glob("physical-*/1"))
        replacement = archive.with_suffix(".new")
        replacement.write_bytes(archive.read_bytes())
        replacement.replace(archive)
        return replacements

    monkeypatch.setattr(fleet, "_mount", replace_archive)
    monkeypatch.setattr(
        volumes, "_restore", lambda *_: pytest.fail("installed a replaced archive")
    )
    with pytest.raises(ValueError, match="recovery file changed before reading"):
        fleet.replace(bindings(), verify_stopped=fleet.check)
    assert len(disks[1]) == 12 and not disks[0]
    assert not fleet.paths and not fleet.identities


@pytest.mark.parametrize("change", ["generation", "mount"])
def test_last_verification_rechecks_first_replacement(
    fleet, disks, monkeypatch, change
):
    verify = volumes._verify_restored
    checked = []

    def verify_then_change(root, expected):
        members = verify(root, expected)
        checked.append(root)
        if len(checked) == len(VOTERS):
            first = checked[0]
            if change == "generation":
                path = first / "db" / "CURRENT"
                replacement = path.with_suffix(".new")
                replacement.write_bytes(path.read_bytes())
                replacement.replace(path)
            else:
                disks[0][first.parent] += 100
        return members

    monkeypatch.setattr(volumes, "_verify_restored", verify_then_change)
    with pytest.raises(RuntimeError, match="replacement voter volume changed"):
        fleet.replace(bindings(), verify_stopped=fleet.check)
    assert len(checked) == 6 and not disks[0]
    assert not fleet.paths and not fleet.identities


@pytest.mark.parametrize("component", ["device", "backing"])
def test_reused_mount_rolls_back_previous_allocations(
    tmp_path, disks, monkeypatch, component
):
    observed = volumes._observe

    def duplicate(path):
        return replace(
            observed(path), **{component: 1 if component == "device" else (1, 2)}
        )

    monkeypatch.setattr(volumes, "_observe", duplicate)
    with pytest.raises(RuntimeError, match="reused voter"):
        with volumes.VoterVolumes(tmp_path, VOTERS):
            pytest.fail("mounted duplicate images")
    assert not disks[0] and len(disks[1]) == 2


def test_unavailable_encryption_has_no_plain_directory_fallback(tmp_path, monkeypatch):
    monkeypatch.delenv("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES", raising=False)
    with pytest.raises(RuntimeError, match="ANTFLY_QUALIFY_ENCRYPTED_VOLUMES"):
        with volumes.VoterVolumes(tmp_path, VOTERS):
            pytest.fail("missing mount opt-in")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "change", ["directory", "symlink", "backing", "mount", "device"]
)
def test_mount_and_directory_identity(fleet, disks, monkeypatch, change):
    path = fleet.paths[1]
    if change == "directory":
        path.rename(path.with_name("other"))
        path.mkdir()
    if change == "symlink":
        target = path.rename(path.with_name("other"))
        path.symlink_to(target, target_is_directory=True)
    if change == "backing":
        image = path.parent.parent / "disk.sparseimage"
        image.rename(image.with_suffix(".old"))
        image.write_bytes(b"image")
    if change == "mount":
        monkeypatch.setattr(Path, "is_mount", lambda p: p != path.parent)
    if change == "device":
        disks[0][path.parent] = 17
    with pytest.raises(RuntimeError):
        fleet.check()


@pytest.mark.parametrize("kind", ["file", "directory", "hardlink", "fifo"])
def test_reject_non_private_volume_members(fleet, disks, kind):
    root = fleet.paths[1]
    alias = root / "alias"
    if kind == "file":
        alias.symlink_to(root / "db" / "CURRENT")
    elif kind == "directory":
        alias.symlink_to(root / "db", target_is_directory=True)
    elif kind == "hardlink":
        alias.hardlink_to(root / "db" / "CURRENT")
    else:
        os.mkfifo(alias)
    with pytest.raises(ValueError, match="private regular file"):
        fleet.replace(bindings(), verify_stopped=fleet.check)
    fleet.check()
    assert len(disks[0]) == 6


@pytest.mark.parametrize(
    "change",
    [
        "swapped",
        "missing",
        "extra",
        "duplicate",
        "bool",
        "unknown",
        "reuse",
        "recovery",
        "archive",
        "binding",
        "bindings",
        "short",
        "size",
        "digest",
        "all-zero",
        "source",
        "stale",
        "casing",
        "same-archive",
        "partial-roster",
    ],
)
def test_offline_captures_reject_substitution_or_partial_recovery(change):
    def digest(name):
        return hashlib.sha256(name.encode()).hexdigest()

    sources = {v: digest(f"src{v}") for v in VOTERS}
    associated = bindings()
    rows = [
        dict(
            voter=v,
            source_sha256=sources[v],
            restored_sha256=digest(f"dst{v}"),
            archive_bytes=128,
            sha256=digest(f"archive{v}"),
        )
        for v in VOTERS
    ]

    def sign(row):
        row["capture_sha256"] = volumes._capture_digest(associated[row["voter"]], row)

    for row in rows:
        sign(row)
    assert set(volumes.verify_captures(rows, sources, associated)) == set(VOTERS)
    first, second = rows[:2]
    if change == "swapped":
        first["restored_sha256"], second["restored_sha256"] = (
            second["restored_sha256"],
            first["restored_sha256"],
        )
    elif change == "missing":
        rows.pop()
    elif change == "extra":
        rows.append(dict(first))
    elif change == "duplicate":
        rows[1] = dict(first)
    elif change == "bool":
        first["voter"] = True
    elif change == "unknown":
        first["key"] = "not permitted"
    elif change == "reuse":
        first["restored_sha256"] = sources[6]
        sign(first)
    elif change == "recovery":
        first["restored_sha256"] = second["restored_sha256"]
        sign(first)
    elif change == "archive":
        first["sha256"] = digest("replacement")
    elif change == "same-archive":
        first["sha256"] = second["sha256"]
        sign(first)
    elif change == "binding":
        associated[1] = b"x" * 32
    elif change == "bindings":
        associated[1] = associated[6]
        sign(first)
    elif change == "short":
        associated[1] = b"x" * 31
        sign(first)
    elif change == "size":
        first["archive_bytes"] = volumes.LIMIT + volumes.VOLUME_OVERHEAD + 1
        sign(first)
    elif change == "digest":
        first["capture_sha256"] = digest("substitution")
    elif change == "all-zero":
        first["sha256"] = "0" * 64
        sign(first)
    elif change == "source":
        sources[1] = sources[2]
        first["source_sha256"] = sources[2]
        sign(first)
    elif change == "stale":
        sources[1] = digest("changed")
    elif change == "casing":
        first["restored_sha256"] = first["restored_sha256"].upper()
        sign(first)
    elif change == "partial-roster":
        rows.pop()
        sources.pop(6)
        associated.pop(6)
    with pytest.raises(ValueError):
        volumes.verify_captures(rows, sources, associated)


def test_archive_framing_and_bounded_authentication(tmp_path, monkeypatch):
    pytest.importorskip("cryptography")
    from cryptography.exceptions import InvalidTag
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    archive = tmp_path / "capture"
    key, identity = os.urandom(32), bindings()[3]
    payload = os.urandom(2 * volumes.BLOCK + 19)
    size, digest, plain = volumes.seal(
        key,
        archive,
        (payload[i : i + 679] for i in range(0, len(payload), 679)),
        identity,
    )
    receipt = dict(archive_bytes=size, sha256=digest)
    raw = archive.read_bytes()
    assert AESGCM(key).decrypt(raw[:12], raw[12:], identity) == payload
    with monkeypatch.context() as patch:
        patch.setattr(
            volumes,
            "encrypted_spool",
            lambda *_: pytest.fail("capture must use a streaming digest"),
        )
        pins = volumes.pin_file(archive)
        volumes.verify_capture(key, pins, identity, receipt, plain)
    with pytest.raises(InvalidTag):
        with volumes.unseal(key, pins, bindings()[4], receipt):
            pytest.fail("accepted the wrong voter")
    archive.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    receipt["sha256"] = hashlib.sha256(archive.read_bytes()).hexdigest()
    with pytest.raises(InvalidTag):
        with volumes.unseal(key, volumes.pin_file(archive), identity, receipt):
            pytest.fail("exposed provisional plaintext")
    monkeypatch.setattr(volumes, "LIMIT", 3)
    with pytest.raises(ValueError, match="fixture size"):
        volumes.seal(key, tmp_path / "large", [b"test"], identity)


def test_restore_cannot_create_unexpected_path_or_overwrite(tmp_path):
    source, destination = tmp_path / "src", tmp_path / "dst"
    source.mkdir()
    destination.mkdir()
    (source / "data").write_bytes(b"expected")
    inventory = volumes._inventory(source)
    data = b"".join(volumes._archive(source, inventory))
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        assert archive.extractfile("data").read() == b"expected"
    outside = tmp_path / "outside"
    outside.write_bytes(b"unchanged")
    info = tarfile.TarInfo("../outside")
    with pytest.raises(ValueError, match="unexpected"):
        volumes._restore(
            destination, inventory, io.BytesIO(gzip.compress(info.tobuf()))
        )
    (destination / "data").symlink_to(outside)
    with pytest.raises(FileExistsError):
        volumes._restore(destination, inventory, io.BytesIO(data))
    assert outside.read_bytes() == b"unchanged"
