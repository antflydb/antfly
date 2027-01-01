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

"""Exercise the native AWS KMS wire protocol through an encrypted database."""

import base64
import hashlib
import json
import multiprocessing
import os
import secrets
import shutil
import ssl
import struct
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypedDict

import pytest
from kms_fixture import BACKUP, RECOVERY, WRITER, kms_server
from test_file_encryption import write_ring
from test_protected_tables import (
    _column_schemas,
    _migration_config,
    _proof,
    _signed_table_schema,
    released_column_export,
    released_field_export,
)

import antfly_embedded as af


class _DirectoryOptions(TypedDict):
    storage: af.Storage
    directory_owner: str


class _KeyedDirectoryOptions(_DirectoryOptions):
    directory_keyring: Path


class _MigrationRequest(TypedDict):
    source: str
    source_sha256: str
    operator_secret: bytes


@pytest.fixture
def kms_reject():
    return []


@pytest.fixture
def kms(tmp_path, monkeypatch, request, kms_reject):
    with kms_server(tmp_path, monkeypatch, kms_reject, getattr(request, "param", None)) as fixture:
        yield fixture


@pytest.mark.parametrize("kms", [ssl.TLSVersion.TLSv1_2], indirect=True, ids=["tls12"])
def test_kms_requires_hybrid_before_sending_keys(require_native, tmp_path, kms):
    ring, calls, *_ = kms
    keyring = ring("writer", WRITER)
    config = json.loads(keyring.read_text())
    kms_options = config["keys"][0]["aws_kms"]
    kms_options["tls_key_exchange"] = "compatible"
    keyring.write_text(json.dumps(config))
    existing = tmp_path / "existing.aflite"
    with af.create(existing, file_keyring=keyring):
        pass
    assert ("TrentService.Encrypt", WRITER) in calls

    before = list(calls)
    for policy in (None, "require_hybrid"):
        if policy is None:
            del kms_options["tls_key_exchange"]
        else:
            kms_options["tls_key_exchange"] = policy
        keyring.write_text(json.dumps(config))
        with pytest.raises(af.errors.AntflyError):
            af.open(existing, file_keyring=keyring)
        with pytest.raises(af.errors.AntflyError):
            af.create(tmp_path / f"new-{policy}.aflite", file_keyring=keyring)
        assert calls == before


@pytest.mark.parametrize("kms", ["default_mlkem768", "default_mlkem1024"], indirect=True)
def test_sdk_default_kms_hybrid_transport(require_native, tmp_path, kms):
    ring, calls, *_ = kms

    def default_policy(name, control=None):
        keyring = ring(name, WRITER, tls_control=control)
        config = json.loads(keyring.read_bytes())
        assert "tls_key_exchange" not in config["keys"][0]["aws_kms"]
        return keyring

    keyring = default_policy("default")
    source = tmp_path / "default.aflite"
    with af.create(source, file_keyring=keyring) as db:
        db.batch_json({"inserts": {"row": {"version": 1}}})
    before = len(calls)
    with pytest.raises(af.errors.AntflyError):
        af.open_readonly(source, file_keyring=default_policy("rejected", "classical"))
    assert len(calls) == before
    with af.open_readonly(source, file_keyring=keyring) as db:
        assert db.lookup("row") == {"version": 1}
    assert calls[before:] == [("TrentService.Decrypt", WRITER)]


def _use_recovery_identity(monkeypatch, recovery_env):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(name, recovery_env[name])


def _tls_controls():
    controls = ["classical", "mlkem768"]
    if not os.environ.get("ANTFLY_KMS_TEST_TLS_CERT"):
        controls.append("classical-auth")
    return controls


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
def test_packaged_kms_strict_pq_archive_cold_recovery(tmp_path, kms):
    binary = os.environ.get("ANTFLY_BINARY")
    if not binary:
        pytest.skip("set ANTFLY_BINARY to the packaged CLI")
    binary = str(Path(binary).resolve())
    ring, calls, _, _, _, recovery_env = kms
    writer = ring("writer", WRITER)
    archive_key = ring("archive", BACKUP, cipher="aes256-gcm")
    recovery = ring("destination", RECOVERY)
    source = tmp_path / "source.aflite"
    restored = tmp_path / "restored.aflite"
    archive = tmp_path / "archive.afe"
    scratch = tmp_path / "scratch-unavailable"
    scratch.write_bytes(b"reserved")
    batch = tmp_path / "batch.json"
    document = {"body": secrets.token_hex(32), "payload": secrets.token_hex(160 * 1024)}
    batch.write_text(json.dumps({"inserts": {"row": document}}))

    def cli(*args, env=None):
        return subprocess.run(
            [binary, *map(str, args)],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            timeout=90,
        )

    def checked(*args, env=None):
        result = cli(*args, env=env)
        assert result.returncode == 0, result.stderr
        return result.stdout

    writer_args = ("lite", "--file-keyring", writer)
    checked(*writer_args, "init", source)
    checked(*writer_args, "batch", source, "--file", batch)
    checked(
        *writer_args,
        "backup",
        source,
        "--out",
        archive,
        "--keyring",
        archive_key,
        "--cipher",
        "aes256-gcm",
    )
    assert ("TrentService.Encrypt", WRITER) in calls
    assert calls.count(("TrentService.Encrypt", BACKUP)) == 1

    before = len(calls)
    verify = ("--no-agent", "backup", "verify", "--input", archive, "--keyring")
    for control in _tls_controls():
        rejected = ring(control, BACKUP, tls_control=control)
        assert cli(*verify, rejected, env=recovery_env).returncode
        assert len(calls) == before
    report = json.loads(checked(*verify, archive_key, env=recovery_env))
    assert report["cipher"] == "aes256-gcm"
    assert report["wrapping_key_id"] == BACKUP
    assert report["payload_bytes"] > 256 * 1024
    assert calls[before:] == [("TrentService.Decrypt", BACKUP)]
    assert cli(*writer_args, "status", source, env=recovery_env).returncode
    source.unlink()
    writer.unlink()

    target = ("lite", "--file-keyring", recovery)
    before = len(calls)
    checked(
        *target,
        "restore",
        archive,
        "--out",
        restored,
        "--keyring",
        archive_key,
        "--staging-dir",
        scratch,
        env=recovery_env,
    )
    assert calls[before:].count(("TrentService.Decrypt", BACKUP)) == 1
    archive.unlink()
    archive_key.unlink()
    before = len(calls)
    row = json.loads(checked(*target, "lookup", restored, "--key", "row", env=recovery_env))
    assert row["_source"] == document
    assert calls[before:] == [("TrentService.Decrypt", RECOVERY)]
    assert scratch.read_bytes() == b"reserved"


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
def test_sdk_strict_pq_archive_cold_recovery(require_native, tmp_path, kms, monkeypatch):
    ring, calls, _, _, _, recovery_env = kms
    writer = ring("writer", WRITER)
    archive_key = ring("archive", BACKUP, cipher="aes256-gcm")
    recovery = ring("destination", RECOVERY)
    source, archive, target = (tmp_path / name for name in ("source.aflite", "backup.afe", "target.aflite"))
    document = {"payload": secrets.token_hex(600 * 1024)}
    with af.create(source, file_keyring=writer) as db:
        assert db.delete_index("full_text_index_v0")
        db.batch_json({"inserts": {"row": document}})
        db.backup_to_file(archive, keyring=archive_key)
    assert calls.count(("TrentService.Encrypt", BACKUP)) == 1
    source.unlink()
    writer.unlink()
    _use_recovery_identity(monkeypatch, recovery_env)
    with af.create(target, file_keyring=recovery) as db:
        before = len(calls)
        original = target.read_bytes()
        for control in _tls_controls():
            rejected = ring(control, BACKUP, tls_control=control)
            with pytest.raises(af.errors.AntflyError):
                db.import_encrypted_file(archive, keyring=rejected)
            assert len(calls) == before
            assert target.read_bytes() == original
        db.import_encrypted_file(archive, keyring=archive_key)
        assert calls[before:].count(("TrentService.Decrypt", BACKUP)) == 1
    archive.unlink()
    archive_key.unlink()
    before = len(calls)
    with af.open_readonly(target, file_keyring=recovery) as db:
        assert db.lookup("row") == document
        assert db.check()["valid"]
    assert calls[before:] == [("TrentService.Decrypt", RECOVERY)]


def test_kms_file_and_archive_recovery(require_native, tmp_path, kms, monkeypatch):
    ring, calls, denied, reply_key, bindings, recovery_env = kms
    writer = ring("writer", WRITER)
    backup = ring("backup", BACKUP, cipher="aes256-gcm")
    recovery = ring("recovery", RECOVERY, cipher="aes256-gcm")
    path, archive, destination = (tmp_path / name for name in ("original.aflite", "portable.afe", "recovered.aflite"))
    marker = secrets.token_hex(2048)
    with af.create(path, file_keyring=writer) as db:
        opened = len(calls)
        for i in range(24):
            db.batch_json({"inserts": {str(i): {"value": marker}}})
            assert db.lookup(str(i))["value"] == marker
        assert len(calls) == opened
        denied.add(BACKUP)
        failed = tmp_path / "failed.afe"
        with pytest.raises(af.errors.AntflyError):
            db.backup_to_file(failed, keyring=backup)
        assert not failed.exists()
        denied.remove(BACKUP)
        before_export = len(calls)
        db.backup_to_file(archive, keyring=backup)
        assert archive.stat().st_size > 64 * 1024
        assert calls[before_export:] == [("TrentService.Encrypt", BACKUP)]
    assert ("TrentService.Encrypt", BACKUP) in calls
    assert ("TrentService.Encrypt", WRITER) in calls
    for file, offset, scope, arn in (
        (path, 8, "antfly/lite-file-key/aes256-gcm/v1", WRITER),
        (archive, 10, "antfly/backup-stream-key/v1", BACKUP),
    ):
        stored = file.read_bytes()
        assert marker.encode() not in stored
        assert b"AFSE\x02\x00\x02\x00" in stored[:8192]
        object_id = stored[offset : offset + 16].hex()
        framed = json.dumps(["antfly-wrapping-key-v1", scope, object_id, 1, arn], separators=(",", ":")).encode()
        assert bindings[arn] == {hashlib.sha256(framed).hexdigest()}

    before = len(calls)
    invalid = tmp_path / "invalid.json"
    config = json.loads(writer.read_text())
    remote = config["keys"][0]["aws_kms"]
    endpoint = remote["endpoint"]
    for replacement in (endpoint.replace("https:", "http:"), endpoint + "/forward", endpoint + "?route=elsewhere"):
        remote["endpoint"] = replacement
        invalid.write_text(json.dumps(config))
        with pytest.raises(af.errors.AntflyError):
            af.open(path, file_keyring=invalid)
    remote["endpoint"] = endpoint
    del remote["ca_file"]
    invalid.write_text(json.dumps(config))
    with pytest.raises(af.errors.AntflyError):
        af.open(path, file_keyring=invalid)
    assert len(calls) == before
    # The explicit AES setting must open a file created with the default.
    writer = ring("writer", WRITER, cipher="aes256-gcm")
    with af.open_readonly(path, file_keyring=writer) as db:
        assert db.lookup("0") == {"value": marker}
    reply_key[WRITER] = BACKUP
    with pytest.raises(af.errors.AntflyError):
        af.open(path, file_keyring=writer)
    reply_key.clear()
    _use_recovery_identity(monkeypatch, recovery_env)
    with pytest.raises(af.errors.AntflyError):
        af.open(path, file_keyring=writer)
    before = len(calls)
    with pytest.raises(af.errors.AntflyError):
        af.open(path, file_keyring=recovery)
    assert len(calls) == before  # An ARN absent from the operator's keyring never reaches KMS.
    path.unlink()
    writer.unlink()
    # The archive's authenticated version selects AES even without a writer preference.
    backup = ring("backup", BACKUP)
    with af.create(destination, file_keyring=recovery) as db:
        denied.add(BACKUP)
        with pytest.raises(af.errors.AntflyError):
            db.import_encrypted_file(archive, keyring=backup, staging_dir=tmp_path)
        assert not list(tmp_path.glob(".antfly-restore-*"))
        denied.remove(BACKUP)
        before_restore = len(calls)
        db.import_encrypted_file(archive, keyring=backup, staging_dir=tmp_path)
        assert calls[before_restore:].count(("TrentService.Decrypt", BACKUP)) == 1
    denied.add(BACKUP)
    assert b"AFSE\x02\x00\x02\x00" in destination.read_bytes()[:8192]
    with af.open_readonly(destination, file_keyring=recovery) as db:
        assert db.check()["valid"]
        for i in range(24):
            assert db.lookup(str(i)) == {"value": marker}


def test_kms_directory_primaries_bind_owners_and_recover_into_fresh_keys(require_native, tmp_path, kms):
    _directory_recovery(tmp_path, kms)


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
def test_sdk_strict_pq_directory_recovery(require_native, tmp_path, kms, monkeypatch):
    _directory_recovery(tmp_path, kms, strict_env=monkeypatch)


def _directory_recovery(tmp_path, kms, *, strict_env=None):
    ring, calls, denied, _, bindings, recovery_env = kms
    writer = ring("directory", WRITER)
    archive_key = ring("archive", BACKUP)
    recovery = ring("restored", RECOVERY)
    source, destination, archive = (tmp_path / name for name in ("source", "destination", "backup.afe"))
    stage = tmp_path / "stage"
    stage.write_bytes(b"no archive scratch")
    options = _KeyedDirectoryOptions(
        storage=af.Storage.DIRECTORY, directory_owner="source-id", directory_keyring=writer
    )
    with af.open(source, **options) as db:
        db.create_table("patients", {})
        with db.open_table("patients") as table:
            mounted = len(calls)
            denied.add(WRITER)
            for value in range(8):
                table.batch_json({"inserts": {str(value): {"ordinal": value}}})
                assert table.lookup(str(value))["ordinal"] == value
            assert len(calls) == mounted
            db.backup_to_file(archive, keyring=archive_key)
    root_context = json.dumps(
        ["antfly-wrapping-key-v1", "antfly/directory-primary-key/v1", "source-id", 1, WRITER],
        separators=(",", ":"),
    ).encode()
    assert hashlib.sha256(root_context).hexdigest() in bindings[WRITER]
    assert len(bindings[WRITER]) == 2
    with pytest.raises(af.errors.AntflyError):
        af.open(source, **options)
    if strict_env is not None:
        _use_recovery_identity(strict_env, recovery_env)
    opts = _KeyedDirectoryOptions(
        storage=af.Storage.DIRECTORY, directory_owner="destination-id", directory_keyring=recovery
    )
    damaged = tmp_path / "truncated.afe"
    damaged.write_bytes(archive.read_bytes()[:-1])
    with af.open(destination, **opts) as restored:
        with pytest.raises(af.errors.InvalidArgumentError):
            restored.import_encrypted_file(damaged, keyring=archive_key, staging_dir=stage)
        assert "patients" not in restored.list_tables()
        restored.import_encrypted_file(archive, keyring=archive_key, staging_dir=stage)
    archive.unlink()
    archive_key.unlink()
    denied.add(BACKUP)
    reopened = len(calls)
    with af.open(destination, **opts) as restored, restored.open_table("patients") as table:
        for value in range(8):
            assert table.lookup(str(value))["ordinal"] == value
    assert calls[reopened:] == [("TrentService.Decrypt", RECOVERY)] * 2
    assert len(bindings[RECOVERY]) == 2
    assert stage.read_bytes() == b"no archive scratch"


def test_packaged_directory_rewrap_uses_three_kms_requests(require_native, tmp_path, kms):
    _directory_rewrap(tmp_path, kms)


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
def test_sdk_strict_pq_directory_rewrap(require_native, tmp_path, kms, monkeypatch):
    _directory_rewrap(tmp_path, kms, strict_env=monkeypatch)


def _check_directory_search(db, term, expected):
    result = db.search({"full_text_search": {"match": term, "field": "term"}, "limit": 2})
    hits = [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]
    assert hits == expected, db.status()["stats"]["indexes"]


def _directory_vectors(i):
    return {"dense": [i + 0.125, 1.375, 3.125, 4.625], "sparse": {"indices": [7 + i], "values": [1.375]}}


def _directory_edge(target):
    return {"index_name": "links", "source": "patient", "target": target, "edge_type": "refers"}


def _check_directory_indexes(db, swapped):
    active, inactive = ("row3", "row2") if swapped else ("row2", "row3")
    outgoing = db.edges("links", "patient", "refers", af.GraphDirection.OUT)
    incoming = db.edges("links", active, "refers", af.GraphDirection.IN)
    assert [base64.b64decode(edge["target_b64"]) for edge in outgoing] == [active.encode()]
    assert [base64.b64decode(edge["source_b64"]) for edge in incoming] == [b"patient"]
    assert not db.edges("links", inactive, "refers", af.GraphDirection.IN)

    indexes = {i["name"]: i for i in db.status()["stats"]["indexes"]}
    for name in ("dense", "sparse"):
        index = indexes[name]
        assert index["doc_count"] == 32 and not index["repair_degraded"] and not index.get("load_error"), index
        assert not index["replay_catch_up_required"], index
        for i, expected in enumerate(("other", "patient") if swapped else ("patient", "other")):
            result = db.search({"embeddings": {name: _directory_vectors(i)[name]}, "indexes": [name], "limit": 1})
            assert [h["_id"] for h in result["responses"][0]["hits"]["hits"]] == [expected], (name, i)


def _cold_directory_read(root, recovery, options: _DirectoryOptions, first, second):
    with af.open(root, mode=af.OpenMode.READONLY, directory_keyring=recovery, **options) as db:
        assert db.lookup("patient")["version"] == (2 if second else 1)
        _check_directory_search(db, first, [] if second else ["patient"])
        if second:
            _check_directory_search(db, second, ["patient"])
        _check_directory_indexes(db, swapped=bool(second))


def _directory_rewrap(tmp_path, kms, *, strict_env=None):
    binary = os.environ.get("ANTFLY_BINARY")
    if binary is None:
        local = Path(__file__).resolve().parents[4] / "zig/zig-out/bin/antfly"
        if not local.is_file():
            pytest.skip("set ANTFLY_BINARY to run packaged directory rotation")
        binary = str(local)
    ring, calls, denied, _, _, recovery_env = kms
    writer = ring("writer", WRITER)
    recovery = ring("recovery", RECOVERY, cipher="aes256-gcm")
    root = tmp_path / "primary"
    options = _DirectoryOptions(storage=af.Storage.DIRECTORY, directory_owner="rotation-fixture")

    def segment_hashes():
        return {
            path: hashlib.sha256(path.read_bytes()).digest()
            for path in root.rglob("*")
            if path.suffix in {".seg", ".afps", ".tbl"} and path.is_file()
        }

    first, second = "before" + secrets.token_hex(12), "after" + secrets.token_hex(12)
    with af.open(root, directory_keyring=writer, **options) as db:
        mounted = len(calls)
        db.add_index({"name": "full_text_index_v0", "type": "full_text", "config_json": {"field": "term"}})
        db.add_index({"name": "links", "kind": "graph", "config_json": "{}"})
        for name in ("dense", "sparse"):
            config = {"field": name, "external": True}
            if name == "dense":
                config.update(dims=4, metric="l2_squared")
            db.add_index({"name": name, "kind": name + "_vector", "config_json": json.dumps(config)})
        rows = {f"row{i}": {"term": "control", "_embeddings": _directory_vectors(i)} for i in range(2, 32)}
        rows["patient"] = {"version": 1, "term": first, "_embeddings": _directory_vectors(0)}
        rows["other"] = {"term": "control", "_embeddings": _directory_vectors(1)}
        db.batch_json({"inserts": rows, "graph_writes": [_directory_edge("row2")], "sync_level": "full_index"})
        db.run_until_idle()
        _check_directory_search(db, first, ["patient"])
        _check_directory_indexes(db, swapped=False)
    assert len(calls) == mounted
    segments = segment_hashes()
    assert any(p.suffix == ".seg" for p in segments)
    assert any(p.suffix == ".afps" and "dense" in p.parts for p in segments)
    assert any(p.suffix == ".tbl" and "sparse" in p.parts for p in segments)
    for lane in ("forward", "reverse"):
        assert any(p.suffix == ".tbl" and "links" in p.parts and lane in p.parts for p in segments)
    for path in segments:
        data = path.read_bytes()
        assert first.encode() not in data and struct.pack("<4f", *_directory_vectors(0)["dense"]) not in data
    envelope = root / "directory.key"
    original = envelope.read_bytes()
    assert original[:8] == b"AFSE\x02\x00\x02\x00"
    command = [binary, "storage", "rewrap-directory-primary", root, options["directory_owner"], writer, recovery]
    if strict_env is not None:
        for control in _tls_controls():
            rejected = ring(control, RECOVERY, tls_control=control)
            before = len(calls)
            result = subprocess.run([*command[:-1], rejected], capture_output=True, timeout=120)
            assert result.returncode != 0
            assert envelope.read_bytes() == original
            assert calls[before:] == [("TrentService.Decrypt", WRITER)]
    # An old decrypt entry in the replacement keyring must not count as having
    # rotated to its active recipient.
    config = json.loads(recovery.read_text())
    config["keys"].extend(json.loads(writer.read_text())["keys"])
    recovery.write_text(json.dumps(config))
    denied.add(RECOVERY)
    assert subprocess.run(command, capture_output=True, timeout=120).returncode != 0
    assert envelope.read_bytes() == original
    with af.open(root, mode=af.OpenMode.READONLY, directory_keyring=writer, **options) as db:
        assert db.lookup("patient")["version"] == 1
        _check_directory_search(db, first, ["patient"])
        _check_directory_indexes(db, swapped=False)
    denied.remove(RECOVERY)
    before = len(calls)
    subprocess.run(command, check=True, timeout=120)
    assert calls[before:] == [
        ("TrentService.Decrypt", WRITER),
        ("TrentService.Encrypt", RECOVERY),
        ("TrentService.Decrypt", RECOVERY),
    ]
    published = envelope.read_bytes()
    assert published[:8] == b"AFSE\x02\x00\x02\x00"
    assert published != original
    # The writer is still authorized here. Neither its own keyring nor the
    # two-key transition ring can open the rewrapped store without the successor.
    denied.add(RECOVERY)
    before = len(calls)
    for keyring in (writer, recovery):
        with pytest.raises(af.errors.AntflyError):
            af.open(root, mode=af.OpenMode.READONLY, directory_keyring=keyring, **options)
    assert calls[before:] == [("TrentService.Decrypt", RECOVERY)]
    denied.remove(RECOVERY)
    assert envelope.read_bytes() == published
    assert segment_hashes() == segments
    writer.unlink()
    denied.add(WRITER)
    recovery = ring("recovery", RECOVERY, cipher="aes256-gcm")
    if strict_env is not None:
        _use_recovery_identity(strict_env, recovery_env)
    before = len(calls)
    subprocess.run(command, check=True, timeout=120)
    assert calls[before:] == [("TrentService.Decrypt", RECOVERY)]
    assert envelope.read_bytes() == published
    wrong_owner = [*command[:4], "different-owner", *command[5:]]
    assert subprocess.run(wrong_owner, capture_output=True, timeout=120).returncode != 0
    assert envelope.read_bytes() == published

    def verify_cold(updated=None):
        opened = len(calls)
        child = multiprocessing.get_context("spawn").Process(
            target=_cold_directory_read, args=(root, recovery, options, first, updated)
        )
        child.start()
        child.join(60)
        if child.is_alive():
            child.kill()
            child.join()
            pytest.fail("encrypted directory readback timed out")
        assert child.exitcode == 0
        assert calls[opened:] == [("TrentService.Decrypt", RECOVERY)]

    # Verify the successor before any writable mount can rebuild the indexes.
    verify_cold()
    assert segment_hashes() == segments
    opened = len(calls)
    with af.open(root, directory_keyring=recovery, **options) as db:
        assert db.lookup("patient")["version"] == 1
        _check_directory_search(db, first, ["patient"])
        _check_directory_indexes(db, swapped=False)
        before = len(calls)
        assert subprocess.run(command, capture_output=True, timeout=120).returncode != 0
        assert len(calls) == before
        # Exchange the nearest neighbors so stale postings cannot satisfy the probes.
        updates = {
            "patient": {"version": 2, "term": second, "_embeddings": _directory_vectors(1)},
            "other": {"term": "control", "_embeddings": _directory_vectors(0)},
        }
        db.batch_json(
            {
                "inserts": updates,
                "graph_deletes": [_directory_edge("row2")],
                "graph_writes": [_directory_edge("row3")],
                "sync_level": "full_index",
            }
        )
        db.run_until_idle()
        _check_directory_search(db, first, [])
        _check_directory_search(db, second, ["patient"])
        _check_directory_indexes(db, swapped=True)
    assert calls[opened:] == [("TrentService.Decrypt", RECOVERY)]
    verify_cold(second)
    assert all(second.encode() not in path.read_bytes() for path in segment_hashes())


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
@pytest.mark.parametrize("relational", [False, True], ids=["document", "relational"])
def test_sdk_strict_pq_field_rewrap_revocation(require_native, tmp_path, kms, monkeypatch, relational):
    ring, calls, denied, _, _, recovery_env = kms
    secret, options, _ = _migration_config(tmp_path)
    (reader, author, decryptor), schema = _signed_table_schema(relational)
    writer = ring("writer", WRITER)
    replacement = ring("replacement", RECOVERY, cipher="aes256-gcm")
    options["field_keyring"] = str(writer)
    path = tmp_path / "main"
    visible = {"visits": 1}
    private = secrets.token_bytes(32) if relational else None
    value = visible if relational else {**visible, "notes": secrets.token_hex(32)}
    expected = (value, private)
    kwargs = {"private_bytes": private} if private is not None else {}

    original_ring = writer.read_text()

    def stage(successor):
        config = json.loads(original_ring)
        config["keys"].extend(json.loads(successor.read_text())["keys"])
        writer.write_text(json.dumps(config))

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", schema)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        write = _proof(secret, policy, [author], "write", relational=relational)
        read = _proof(secret, policy, [reader, decryptor], "read", relational=relational)
        table.put(write, "row", value, **kwargs)
        assert table.get(read, "row", decrypt=True) == expected
        original = table.key_dependencies(operator_secret=secret)
        assert original["field_wrapping_key_id"] == WRITER
        for control in _tls_controls():
            stage(ring(control, RECOVERY, tls_control=control))
            before = len(calls)
            with pytest.raises(af.errors.AntflyError):
                table.rewrap_key("field", RECOVERY, operator_secret=secret)
            assert not any(key_id == RECOVERY for _, key_id in calls[before:])
            assert table.key_dependencies(operator_secret=secret) == original
        stage(replacement)
        denied.add(RECOVERY)
        with pytest.raises(af.errors.AntflyError):
            table.rewrap_key("field", RECOVERY, operator_secret=secret)
        assert table.key_dependencies(operator_secret=secret) == original
        denied.remove(RECOVERY)
        assert table.rewrap_key("field", RECOVERY, operator_secret=secret)
        assert not table.rewrap_key("field", RECOVERY, operator_secret=secret)
        assert table.key_dependencies(operator_secret=secret) == {
            **original,
            "field_wrapping_key_id": RECOVERY,
            "field_envelope_cipher": "aes256-gcm",
        }
        assert table.get(read, "row", decrypt=True) == expected
        db.set_protected_table_revisions(8, 4)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(read, "row", decrypt=True)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.put(write, "row", value, **kwargs)

    writer.unlink()
    _use_recovery_identity(monkeypatch, recovery_env)
    options.update(auth_revision=8, field_keyring=str(replacement))
    before = len(calls)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(read, "row", decrypt=True)
        public = _proof(secret, policy, [reader], "read", relational=relational, auth_revision=8)
        assert table.get(public, "row") == (visible, None)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(public, "row", decrypt=True)
        if relational:
            query = "SELECT visits FROM reports WHERE visits = $1"
            with pytest.raises(af.errors.InvalidArgumentError):
                table.select(read, query, [1])
            assert table.select(public, query, [1])["rows"] == [["1"]]
        assert len(calls) == before
        renewed = _proof(secret, policy, [reader, decryptor], "read", relational=relational, auth_revision=8)
        assert table.get(renewed, "row", decrypt=True) == expected
    assert set(calls[before:]) == {("TrentService.Decrypt", RECOVERY)}


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
def test_sdk_strict_pq_retained_field_rotation(require_native, tmp_path, kms):
    binary = os.environ.get("ANTFLY_BINARY")
    if not binary:
        pytest.skip("set ANTFLY_BINARY to the packaged CLI")
    ring, calls, _, _, _, recovery_env = kms
    secret, options, _ = _migration_config(tmp_path)
    stream = ring("stream", BACKUP)
    fields = ring("fields", WRITER)
    replacement = ring("replacement", RECOVERY, cipher="aes256-gcm")
    config = json.loads(fields.read_bytes())
    config["keys"].extend(json.loads(replacement.read_bytes())["keys"])
    fields.write_text(json.dumps(config))
    options["field_keyring"] = str(fields)
    authority = tmp_path / "authority.json"
    authority.write_text(json.dumps(options))
    operator = tmp_path / "operator.key"
    with os.fdopen(os.open(operator, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as out:
        out.write(secret)
    source = tmp_path / "source"
    names = ["reports", "vitals"]
    copies = []
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        for name in names:
            relational = name == "vitals"
            roles, schema = _signed_table_schema(relational)
            db.create_table(name, schema)
            table = db.protected_table(name)
            write = _proof(secret, table.policy()["policy"], [roles[1]], "write", relational=relational)
            if relational:
                table.put(write, "row", {"visits": 2}, private_bytes=secrets.token_bytes(64))
            else:
                table.put(write, "row", {"visits": 1, "notes": secrets.token_hex(64)})
        for ref, rotate in (("before", None), ("partial", "reports"), ("after", "vitals")):
            if rotate:
                assert db.protected_table(rotate).rewrap_key("field", RECOVERY, operator_secret=secret)
            archive = tmp_path / f"{ref}.afe"
            db.backup_to_file(archive, keyring=stream, tables=names)
            copies.append(
                dict(
                    ref=ref,
                    format="managed_afe",
                    path=archive.name,
                    tables=names,
                    sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
                )
            )
    shutil.rmtree(source)
    verifier = Path(__file__).resolve().parents[4] / "scripts/verify_retained_backup_keys.py"
    scopes = []
    approved = {"historical": ("before", "partial"), "current": ("after",)}
    scratch = tmp_path / "audit"
    scratch.mkdir()

    def audit(retained, env, code, *, scope=None, retiring=WRITER):
        inventory = tmp_path / f"{scope or 'retained'}.json"
        inventory.write_text(json.dumps(dict(version=1, copies=retained)))
        result = subprocess.run(
            [
                sys.executable,
                verifier,
                inventory,
                "--antfly",
                binary,
                "--archive-keyring",
                stream,
                "--managed-options",
                authority,
                "--managed-operator-secret",
                operator,
                "--staging-dir",
                scratch,
                "--require-key-descriptors",
                "--retiring-key",
                retiring,
            ],
            capture_output=True,
            timeout=60,
            env={**(env if env is not None else os.environ), "PYTHONPATH": str(Path(af.__file__).resolve().parents[1])},
        )
        assert result.returncode == code, (result.stdout, result.stderr)
        assert not list(scratch.iterdir())
        if scope:
            report = tmp_path / f"{scope}-report.json"
            report.write_bytes(result.stdout)
            scopes.append(
                dict(
                    id=scope,
                    audit="retained-backup-keys",
                    scope=dict(repository_roots=[], directory_envelope_roots=[]),
                    retained_roots={
                        str(tmp_path / f"{ref}.afe"): dict(kind="managed_afe", refs=[ref]) for ref in approved[scope]
                    },
                    inventory=inventory.name,
                    inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
                    report=report.name,
                    retiring_keys=[retiring],
                    retiring_archive_ciphers=[],
                    key_dependency_version=1,
                )
            )
        return json.loads(result.stdout)["copies"]

    before, partial, after = audit(copies, None, 1)
    for row, keys in ((before, [WRITER, WRITER]), (partial, [RECOVERY, WRITER]), (after, [RECOVERY, RECOVERY])):
        assert row["status"] == ("requires_key" if WRITER in keys else "verified_other_key")
        assert row["wrapping_key_id"] == BACKUP
        assert [item["table"] for item in row["tables"]] == names
        assert [item["key_dependencies"]["field"]["key_reference"] for item in row["tables"]] == keys
    start = len(calls)
    inaccessible = audit(copies, recovery_env, 2)
    assert ("TrentService.Decrypt", WRITER) in calls[start:]
    for row in inaccessible[:2]:
        assert row["status"] == "unverified" and row["reason"] == "managed_recovery_failed"
    assert inaccessible[2]["status"] == "verified_other_key"
    # Scope clearance to the successor-only inventory. The earlier copies
    # are still present and their full inventory must continue to block.
    audit(copies[:2], None, 0, scope="historical", retiring="other-retiring-key")
    fields.unlink()
    authority.write_text(json.dumps(dict(options, field_keyring=str(replacement))))
    start = len(calls)
    (current,) = audit(copies[2:], recovery_env, 0, scope="current")
    assert current["tables"] == after["tables"]
    assert set(calls[start:]) == {("TrentService.Decrypt", key) for key in (BACKUP, RECOVERY)}
    # Neither audit selected a key required by its own copies. The fleet
    # must match the current scope's retirement target across both scopes.
    plan = tmp_path / "plan.json"
    now = datetime.now(UTC)
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                scopes=scopes,
                fleet_retiring_keys=[WRITER, "other-retiring-key"],
                not_before=(now - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                valid_until=(now + timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            )
        )
    )
    result = subprocess.run(
        [sys.executable, verifier.with_name("verify_key_retirement_evidence.py"), plan, "--dependency-manifest"],
        capture_output=True,
        timeout=60,
    )
    assert result.returncode == 1, (result.stdout, result.stderr)
    fleet = json.loads(result.stdout)
    statuses = {row["id"]: row for row in fleet["scopes"]}
    assert statuses["historical"]["audit_status"] == "verified_clear"
    assert statuses["historical"]["status"] == "retirement_dependency"
    assert statuses["current"]["status"] == "verified_clear"
    history = next(row for row in fleet["dependency_manifest"]["scopes"] if row["id"] == "historical")
    assert sorted(
        (item["resource"]["ref"], component["member"])
        for item in history["resources"]
        for component in item["components"]
        if component["role"] == "field" and component["key_reference"] == WRITER
    ) == [("before", "reports"), ("before", "vitals"), ("partial", "vitals")]
    blocked = next(row for row in fleet["fleet"]["keys"] if row["key"] == WRITER)
    assert blocked["status"] == "retirement_dependency"
    assert blocked["dependencies"] == [
        dict(scope_id="historical", ref=ref, format="managed_afe") for ref in ("before", "partial")
    ]
    for copy in copies:
        assert hashlib.sha256((tmp_path / copy["path"]).read_bytes()).hexdigest() == copy["sha256"]


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
@pytest.mark.parametrize("installed", [False, True], ids=["staged", "installed"])
def test_sdk_strict_pq_resume_plaintext_migration(require_native, tmp_path, kms, monkeypatch, installed):
    secret, options, schema = _migration_config(tmp_path)
    schema["managed_encryption"] = {
        "fields": ["patient.notes", "patient.diagnosis"],
        "read_role": "reader",
        "write_role": "writer",
        "decrypt_roles": ["notes", "diagnosis"],
    }
    source, path = tmp_path / "source.aflite", tmp_path / "managed"
    rows = {
        str(i): {"patient": {"notes": secrets.token_hex(64), "diagnosis": secrets.token_hex(32), "visits": i}}
        for i in range(4096)
    }
    with af.create(source, storage=af.Storage.LITE) as writer:
        writer.batch_json({"inserts": rows})
    _resume_migration(kms, monkeypatch, path, source, secret, options, schema, len(rows), installed)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        notes = _proof(secret, policy, ["reader", "notes"], "read", relational=False)
        full = _proof(secret, policy, ["reader", "notes", "diagnosis"], "read", relational=False)
        for key in ("0", str(len(rows) // 2), str(len(rows) - 1)):
            expected = rows[key]["patient"]
            visible = {"notes": expected["notes"], "visits": expected["visits"]}
            assert table.get(notes, key, decrypt=True) == ({"patient": visible}, None)
            assert table.get(full, key, decrypt=True) == (rows[key], None)


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
@pytest.mark.parametrize("relational", [False, True], ids=["document", "relational"])
def test_sdk_strict_pq_resume_released_migration(require_native, tmp_path, kms, monkeypatch, relational):
    secret, options, schema = _migration_config(tmp_path)
    path = tmp_path / "managed"
    if relational:
        source, digest = released_column_export(tmp_path)
        _, roles, schema = _column_schemas()
    else:
        roles = None
        archive, digest = released_field_export()
        source = tmp_path / "released.afb"
        shutil.copyfile(archive, source)
    assert hashlib.sha256(source.read_bytes()).hexdigest() == digest
    _resume_migration(
        kms, monkeypatch, path, source, secret, options, schema, 1025 if relational else 1, installed=relational
    )
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        if not relational:
            read = _proof(secret, policy, ["reader"], "read", relational=False)
            decrypt = _proof(secret, policy, ["reader", "decryptor"], "read", relational=False)
            assert table.get(read, "a") == ({"count": 1}, None)
            assert table.get(decrypt, "a", decrypt=True) == ({"count": 1, "notes": "released-test-value"}, None)
            return
        assert roles is not None
        assert policy["index_read_roles"] == schema["managed_encryption"]["index_read_roles"]
        read = _proof(secret, policy, roles[:1], "read", relational=True)
        indexed = _proof(secret, policy, [roles[0], "4" * 32], "read", relational=True)
        decrypt = _proof(secret, policy, [roles[0], roles[2]], "read", relational=True)
        for i in (0, 255, 256, 1024):
            key = f"row-{i:05d}"
            private = b"binary-private-legacy-\x00\xff" + i.to_bytes(4, "little") + b"x" * 1024
            assert table.get(read, key) == ({"visits": i}, None)
            assert table.select(indexed, "SELECT visits FROM reports WHERE visits = $1", [i])["rows"] == [[str(i)]]
            assert table.get(decrypt, key, decrypt=True) == ({"visits": i}, private)


def _resume_migration(kms, monkeypatch, path, source: Path, secret: bytes, options, schema, row_count, installed):
    ring, calls, denied, _, _, recovery_env = kms
    options.update(file_keyring=str(ring("file", BACKUP)), field_keyring=str(ring("fields", RECOVERY)))
    request = _MigrationRequest(
        source=str(source), source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(), operator_secret=secret
    )
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        receipt = db.migrate_plaintext_table("reports", schema, stage_only=True, **request)
        assert receipt["rows"] == row_count
        (job,) = db.pending_plaintext_migrations(operator_secret=secret)
        # Bound migration and job inspection separately from file inventory.
        # A portable export needs an additional encrypted import file.
        portable = source.suffix == ".afb"
        assert calls.count(("TrentService.Encrypt", BACKUP)) == 1 + int(portable)
        assert len(calls) <= 10 + int(portable)
        inventory = db.protected_table("reports").file_inventory(operator_secret=secret)
    source.unlink()
    _use_recovery_identity(monkeypatch, recovery_env)
    tables = path / "embedded" / "tables"
    (candidate,) = tables.glob(".antfly-protected-*/table.aflite")
    if installed:
        candidate = candidate.rename(tables / f"{inventory['table_id']}.aflite")

    def reject_resume(config):
        with af.open(path, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(config, signing_secret=secret)
            with pytest.raises(af.errors.AntflyError):
                db.migrate_plaintext_table("reports", schema, **request)
            assert "reports" not in db.list_tables()
            assert db.pending_plaintext_migrations(operator_secret=secret) == [job]
        assert hashlib.sha256(candidate.read_bytes()).hexdigest() == job["file_sha256"]

    for control in _tls_controls():
        before = len(calls)
        reject_resume(dict(options, field_keyring=str(ring(control, RECOVERY, tls_control=control))))
        assert not any(key == RECOVERY for _, key in calls[before:])
    for key in (BACKUP, RECOVERY):
        denied.add(key)
        before = len(calls)
        reject_resume(options)
        assert ("TrentService.Decrypt", key) in calls[before:]
        denied.remove(key)
    before = len(calls)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert db.migrate_plaintext_table("reports", schema, **request) == receipt
        assert db.pending_plaintext_migrations(operator_secret=secret) == []
    assert len(calls) - before <= 3
    assert set(calls[before:]) == {("TrentService.Decrypt", key) for key in (BACKUP, RECOVERY)}


_REWRAP_FAILURES = ("before-copy", "staged", "cancel-staged", "verify-staged", "published")


@pytest.mark.parametrize("failure", _REWRAP_FAILURES)
def test_managed_file_rewrap_resumes_after_kms_failure(require_native, tmp_path, kms, kms_reject, failure):
    _managed_rewrap(tmp_path, kms, kms_reject, failure)


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
@pytest.mark.parametrize("failure", _REWRAP_FAILURES)
def test_sdk_strict_pq_managed_rewrap(require_native, tmp_path, kms, kms_reject, failure, monkeypatch):
    _managed_rewrap(tmp_path, kms, kms_reject, failure, strict_env=monkeypatch)


def _managed_rewrap(tmp_path, kms, kms_reject, failure, *, strict_env=None):
    before_copy = failure == "before-copy"
    cancel_staged = failure == "cancel-staged"
    published = failure == "published"
    ring, calls, denied, _, _, recovery_env = kms
    file_keys = ring("writer", WRITER)
    recovery = ring("recovery", RECOVERY)
    config = json.loads(file_keys.read_text())
    config["keys"].extend(json.loads(recovery.read_text())["keys"])
    file_keys.write_text(json.dumps(config))
    field_keys = tmp_path / "field.json"
    field_keys.write_text(json.dumps({"active": "field", "keys": [{"id": "field", "key": secrets.token_hex(32)}]}))
    field_keys.chmod(0o600)
    archive_key = write_ring(tmp_path / "archive.keys")
    archive = tmp_path / "selected.afe"
    secret = secrets.token_bytes(32)
    path = tmp_path / "main"
    files = path / "embedded" / "tables"
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(file_keys),
        "field_keyring": str(field_keys),
    }
    schema = {
        "storage_mode": "protected_document",
        "managed_encryption": {
            "field": "notes",
            "read_role": "reader",
            "write_role": "writer",
            "decrypt_role": "doctor",
        },
    }

    def try_independent_writer(*, fenced):
        script = """
import json, sys
import antfly_embedded as af

path, options, secret, write, key, value, fenced = json.load(sys.stdin)
at_put = False
try:
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=bytes.fromhex(secret))
        table = db.protected_table("reports")
        at_put = True
        table.put(write, key, value)
except af.errors.AntflyError as error:
    if not fenced or not at_put or not isinstance(error, af.errors.BusyError):
        raise
else:
    assert not fenced, "independent writer bypassed the rewrap write fence"
"""
        subprocess.run(
            [sys.executable, "-c", script],
            input=json.dumps(
                [
                    str(path),
                    options,
                    secret.hex(),
                    preissued,
                    "blocked-writer" if fenced else "independent-writer",
                    value,
                    fenced,
                ]
            ),
            env={
                **os.environ,
                "PYTHONPATH": str(Path(af.__file__).resolve().parents[1]),
            },
            text=True,
            check=True,
            timeout=30,
        )

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", schema)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        value = {"notes": "private", "v": 1}
        table.put(_proof(secret, policy, ["writer"], "write", relational=False), "one", value)

    preissued = _proof(secret, policy, ["writer"], "write", relational=False).decode()
    try_independent_writer(fenced=False)

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        rejected = []
        # A new candidate is mounted, then its generation dependencies are
        # reauthenticated before the catalog changes. Fence release checks
        # the live provider again on the published successor.
        fail_on_open = {"verify-staged": 2, "published": 3}.get(failure, 1)

        def reject_staged_open(operation, key_id):
            if operation == "TrentService.Decrypt" and key_id == RECOVERY:
                if candidate := next(files.glob(f"{policy['table_id']}-*.aflite"), None):
                    rejected.append(candidate)
                    return len(rejected) >= fail_on_open
            return False

        if before_copy:
            denied.add(RECOVERY)
        else:
            kms_reject.append(reject_staged_open)
        with pytest.raises(af.errors.AntflyError):
            table.rewrap_key("file", RECOVERY, operator_secret=secret)
        pending = table.policy()["file_rewrap"]
        assert pending["source_fenced"] and pending["published"] == published
        suffix = bytes(pending["successor"]["version"]).hex()
        generations = table.file_inventory(operator_secret=secret)["file_generations"]
        assert {item["version"]: (item["role"], item["presence"]) for item in generations} == {
            None: ("retired" if published else "active", "file"),
            suffix: ("active" if published else "pending", "missing" if before_copy else "file"),
        }
        candidate = files / f"{policy['table_id']}-{suffix}.aflite"
        inode = None
        if not before_copy:
            assert rejected == [candidate] * fail_on_open
            inode = candidate.stat().st_ino
        kms_reject.clear()

    before = len(calls)
    try_independent_writer(fenced=True)
    # A current writer opens the active file to authenticate its fence.
    active_key = RECOVERY if published else WRITER
    assert calls[before:] == [("TrentService.Decrypt", active_key)]

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert table.policy()["file_rewrap"] == pending
        with pytest.raises(af.errors.AntflyError):
            db.backup_to_file(archive, keyring=archive_key, tables=["reports"])
        assert not archive.exists()
        read = _proof(secret, policy, ["reader", "doctor"], "read", relational=False)
        assert table.get(read, "independent-writer", decrypt=True) == (value, None)
        with pytest.raises(af.errors.NotFoundError):
            table.get(read, "blocked-writer")
        assert table.get(read, "one", decrypt=True) == (value, None)
        with pytest.raises(af.errors.AntflyError):
            table.put(_proof(secret, policy, ["writer"], "write", relational=False), "two", value)
        with pytest.raises(af.errors.AntflyError):
            table.rewrap_key("file", BACKUP, operator_secret=secret)
        if before_copy or cancel_staged:
            denied.add(RECOVERY)
            before = len(calls)
            assert table.rewrap_key("file", RECOVERY, operator_secret=secret, cancel=True)
            assert not any(key_id == RECOVERY for _, key_id in calls[before:])
            assert candidate.exists() == cancel_staged
            assert "file_rotation" not in table.policy()
            assert not table.rewrap_key("file", RECOVERY, operator_secret=secret, cancel=True)
        else:
            if published:
                with pytest.raises(af.errors.AntflyError):
                    table.rewrap_key("file", RECOVERY, operator_secret=secret, cancel=True)
            before = calls.count(("TrentService.Encrypt", RECOVERY))
            assert table.rewrap_key("file", RECOVERY, operator_secret=secret)
            assert calls.count(("TrentService.Encrypt", RECOVERY)) == before
            assert inode is not None and candidate.stat().st_ino == inode
            assert table.policy()["file_rotation"] == pending["successor"]
            assert not table.rewrap_key("file", RECOVERY, operator_secret=secret)
        assert "file_rewrap" not in table.policy()
        table.put(_proof(secret, policy, ["writer"], "write", relational=False), "two", value)
        assert table.get(read, "two", decrypt=True) == (value, None)
        db.backup_to_file(archive, keyring=archive_key, tables=["reports"])
        assert archive.is_file()

    try_independent_writer(fenced=False)

    if cancel_staged:
        with af.open(path, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            table = db.protected_table("reports")
            assert table.file_inventory(operator_secret=secret)["file_generations"][1] == {
                "version": suffix,
                "role": "cancelled",
                "presence": "file",
            }
            with pytest.raises(af.errors.AntflyError):
                table.reclaim_retired_file(suffix, operator_secret=secret)
            assert inode is not None and candidate.stat().st_ino == inode
            denied.remove(RECOVERY)
            assert table.rewrap_key("file", RECOVERY, operator_secret=secret)
            active_suffix = bytes(table.policy()["file_rotation"]["version"]).hex()
            active = files / f"{policy['table_id']}-{active_suffix}.aflite"
            preserved = candidate.with_suffix(".kept")
            candidate.rename(preserved)
            shutil.copyfile(active, candidate)
            # This file has the same scoped file ID and wrapping keys.
            # It has no fence for the cancelled reservation.
            with pytest.raises(af.errors.AntflyError):
                table.reclaim_retired_file(suffix, operator_secret=secret)
            with pytest.raises(af.errors.AntflyError):
                table.reclaim_retired_file(None, operator_secret=secret)
            preserved.replace(candidate)
            table.verify_retired_file(suffix, operator_secret=secret)
            assert table.reclaim_retired_file(suffix, operator_secret=secret)
            assert not table.reclaim_retired_file(suffix, operator_secret=secret)
            assert not candidate.exists()
            assert table.get(read, "two", decrypt=True) == (value, None)

    if strict_env is not None:
        # A cancelled copy still needs a successful rotation before the
        # original key can be withdrawn from the live keyring.
        if before_copy:
            denied.remove(RECOVERY)
            with af.open(path, storage=af.Storage.DIRECTORY) as db:
                db.configure_protected_tables(options, signing_secret=secret)
                assert db.protected_table("reports").rewrap_key("file", RECOVERY, operator_secret=secret)
        # Check the retained bytes with the original identity first. A
        # successor-only reopen proves availability of the live generation,
        # while the retained one still requires its own key.
        original = files / f"{policy['table_id']}.aflite"
        with af.open(path, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            table = db.protected_table("reports")
            retired = next(item for item in table.policy()["retired_generations"]["files"] if item["version"] is None)
            assert retired["keys"]["file_wrapping_key_id"] == WRITER
            digest = bytes(retired["keys"]["file_envelope_sha256"])
            table.verify_retired_file(None, operator_secret=secret)
        retained_hash = hashlib.sha256(original.read_bytes()).digest()
        file_keys.unlink()
        options["file_keyring"] = str(recovery)
        _use_recovery_identity(strict_env, recovery_env)
        before = len(calls)
        with af.open(path, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            table = db.protected_table("reports")
            assert table.key_dependencies(operator_secret=secret)["file_wrapping_key_id"] == RECOVERY
            read = _proof(secret, policy, ["reader", "doctor"], "read", relational=False)
            for key in ("one", "two", "independent-writer"):
                assert table.get(read, key, decrypt=True) == (value, None)
            with pytest.raises(af.errors.NotFoundError):
                table.get(read, "blocked-writer")
            with pytest.raises(af.errors.AntflyError):
                table.verify_retired_file(None, operator_secret=secret)
            with pytest.raises(af.errors.AntflyError):
                table.reclaim_retired_file(None, envelope_sha256=digest, operator_secret=secret)
            assert {"version": None, "role": "retired", "presence": "file"} in table.file_inventory(
                operator_secret=secret
            )["file_generations"]
        assert hashlib.sha256(original.read_bytes()).digest() == retained_hash
        assert calls[before:]
        assert set(calls[before:]) == {("TrentService.Decrypt", RECOVERY)}
