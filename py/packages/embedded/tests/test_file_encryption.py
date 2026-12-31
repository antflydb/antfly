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

from __future__ import annotations

import hashlib
import json
import multiprocessing
import os
import secrets
import shutil
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path
from typing import NotRequired, TypedDict

import pytest

import antfly_embedded as af
from antfly_embedded import dbapi
from antfly_embedded._sql import SQLStateError


class DirectoryOptions(TypedDict):
    storage: af.Storage
    profile: NotRequired[af.Profile]
    directory_owner: NotRequired[str]
    directory_keyring: NotRequired[Path]


def write_ring(path: Path) -> Path:
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as stream:
        stream.write(json.dumps({"active": "key", "keys": [{"id": "key", "key": secrets.token_hex(32)}]}))
    return path


def test_hosted_directory_exports_without_background_scheduler(require_native, tmp_path):
    source = tmp_path / "source"
    archive = tmp_path / "snapshot.afe"
    transfer = write_ring(tmp_path / "transfer.json")
    options = DirectoryOptions(
        storage=af.Storage.DIRECTORY,
        profile=af.Profile.HOSTED,
        directory_owner="hosted",
        directory_keyring=write_ring(tmp_path / "source.json"),
    )
    with af.open(source, **options) as db:
        db.sql("CREATE TABLE orders (note TEXT NOT NULL)")
        db.sql("INSERT INTO orders (_id,note) VALUES ('item','preserved')")
    with af.open(source, mode=af.OpenMode.READONLY, **options) as db:
        db.backup_to_file(archive, keyring=transfer)
    with af.create(tmp_path / "restored.aflite", file_keyring=write_ring(tmp_path / "reader.json")) as db:
        db.import_encrypted_file(
            archive, keyring=transfer, source_sha256=hashlib.sha256(archive.read_bytes()).hexdigest()
        )
        assert db.sql("SELECT note FROM orders WHERE _id = 'item'")["rows"] == [["preserved"]]


def test_encrypted_owner_authenticates_each_open(require_native, tmp_path):
    path = tmp_path / "source.aflite"
    ring = write_ring(tmp_path / "source.json")
    wrong = write_ring(tmp_path / "wrong.json")
    snapshot = tmp_path / "snapshot.aflite"
    marker = "protected-patient-value-1557"
    with af.create(path, file_keyring=ring) as db:
        with pytest.raises(af.errors.InvalidArgumentError, match="LiteFileKeyRequired"):
            af.open(path)
        with pytest.raises(af.errors.InvalidArgumentError, match="InvalidLiteFileCredentials"):
            af.open(path, file_keyring=wrong)
        with af.open(path, file_keyring=ring) as peer:
            saved = ring.with_suffix(".offline")
            ring.rename(saved)
            db.batch_json({"inserts": {"patient": {"name": marker}}})
            assert peer.lookup("patient")["name"] == marker
            db.sql("CREATE TABLE patients (id BIGINT PRIMARY KEY, name TEXT)")
            db.sql("INSERT INTO patients (_id,id,name) VALUES ('one',1,'protected-patient-value-1557')")
            assert peer.sql("SELECT name FROM patients")["rows"] == [[marker]]
            assert db.check()["valid"]
            db.copy_stable_snapshot(str(snapshot))
            backup = db.backup()
            assert marker.encode() in backup
    saved.rename(ring)
    for file in (path, snapshot):
        assert marker.encode() not in file.read_bytes()
        subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys, antfly_embedded as af\n"
                "with af.open(sys.argv[1], mode=af.OpenMode.READONLY, file_keyring=sys.argv[2]) as db:\n"
                "    assert db.lookup('patient')['name'] == sys.argv[3]\n"
                "    assert db.sql('SELECT name FROM patients')['rows'] == [[sys.argv[3]]]",
                str(file),
                str(ring),
                marker,
            ],
            env={**os.environ, "PYTHONPATH": str(Path(af.__file__).resolve().parents[1])},
            check=True,
            timeout=90,
        )
    with pytest.raises(af.errors.InvalidArgumentError, match="LiteFileKeyRequired"):
        af.restore(path, backup, replace=True)
    with af.open(path, file_keyring=ring) as db:
        assert db.lookup("patient")["name"] == marker
    restored = tmp_path / "restored.aflite"
    with af.create(restored, file_keyring=wrong) as dest:
        dest.import_backup(backup)
        assert dest.lookup("patient")["name"] == marker
    with af.open(restored, file_keyring=wrong) as dest:
        assert dest.sql("SELECT name FROM patients")["rows"] == [[marker]]
    assert marker.encode() not in restored.read_bytes()
    with closing(dbapi.connect(restored, file_keyring=wrong)) as conn, closing(conn.cursor()) as cursor:
        cursor.execute("SELECT name FROM patients")
        assert cursor.fetchone() == (marker,)


def test_encrypted_writer_handoff(require_native, tmp_path):
    path = tmp_path / "handoff.aflite"
    ring = write_ring(tmp_path / "keys.json")
    with af.create(path, file_keyring=ring, busy_timeout=10) as writer:
        writer.batch_json({"inserts": {"parent": {"version": 1}}})
        subprocess.run(
            [
                sys.executable,
                "-c",
                """
import sys
import antfly_embedded as af
with af.open(sys.argv[1], file_keyring=sys.argv[2], busy_timeout=10) as peer:
    assert peer.lookup("parent") == {"version": 1}
    peer.batch_json({"inserts": {"peer": {"version": 2}}})
""",
                str(path),
                str(ring),
            ],
            env={**os.environ, "PYTHONPATH": str(Path(af.__file__).resolve().parents[1])},
            check=True,
            timeout=90,
        )
        assert writer.lookup("peer") == {"version": 2}
        writer.batch_json({"inserts": {"parent": {"version": 3}}})
    with af.open_readonly(path, file_keyring=ring) as reader:
        assert reader.lookup("parent") == {"version": 3}
        assert reader.lookup("peer") == {"version": 2}


def _append_indexed_documents(path, ring, worker, ready):
    with af.open(path, file_keyring=ring, busy_timeout=10) as db:
        ready.wait(timeout=30)
        for sequence in range(384):
            db.batch_json({"inserts": {f"{worker}-{sequence}": {"text": "v" * 1024, "sequence": sequence}}})


@pytest.mark.parametrize("pipeline", ["0", "1"])
def test_concurrent_indexed_encrypted_writers(require_native, tmp_path, monkeypatch, pipeline):
    monkeypatch.setenv("ANTFLY_LITE_PIPELINED_SEAL", pipeline)
    path = tmp_path / "indexed.aflite"
    ring = write_ring(tmp_path / "keys.json")
    with af.create(path, file_keyring=ring) as db:
        db.batch_json({"inserts": {f"seed-{i}": {"text": "s" * 4096} for i in range(16)}})
        db.batch_json({"deletes": [f"seed-{i}" for i in range(1, 16, 2)]})
        db.compact()
    ctx = multiprocessing.get_context("spawn")
    ready = ctx.Barrier(2)
    writers = [ctx.Process(target=_append_indexed_documents, args=(path, ring, worker, ready)) for worker in range(2)]
    try:
        for writer in writers:
            writer.start()
        for writer in writers:
            writer.join(timeout=60)
            assert writer.exitcode == 0
    finally:
        for writer in writers:
            if writer.is_alive():
                writer.kill()
                writer.join()
    with af.open_readonly(path, file_keyring=ring) as reader:
        assert reader.check()["valid"]
        for worker in range(2):
            for sequence in range(384):
                assert reader.lookup(f"{worker}-{sequence}") == {"text": "v" * 1024, "sequence": sequence}


def test_keyring_requires_synchronous_lite_storage(require_native, tmp_path):
    ring = write_ring(tmp_path / "keys.json")
    path = tmp_path / "plain.aflite"
    with af.create(path):
        with pytest.raises(af.errors.InvalidArgumentError, match="UnexpectedFileKeyring"):
            af.open(path, file_keyring=ring)
    nosync = tmp_path / "nosync.aflite"
    with pytest.raises(af.errors.InvalidArgumentError):
        af.create(nosync, file_keyring=ring, no_sync=True)
    assert not nosync.exists()
    directory = tmp_path / "directory"
    with pytest.raises(af.errors.InvalidArgumentError):
        af.create(directory, file_keyring=ring, storage=af.Storage.DIRECTORY)
    assert not directory.exists()


@pytest.mark.parametrize("key_bytes", [4010, 3900], ids=["primary", "full-text"])
def test_streaming_archive_widens_encrypted_lite_for_named_table_keys(require_native, tmp_path, monkeypatch, key_bytes):
    monkeypatch.setenv("ANTFLY_BACKUP_WRITE_CIPHER", "aes256-gcm")
    monkeypatch.setenv("ANTFLY_LITE_WRITE_CIPHER", "aes256-gcm")
    source = tmp_path / "legacy.aflite"
    archive = tmp_path / "retained.afe"
    damaged = tmp_path / "truncated.afe"
    destination = tmp_path / "restored.aflite"
    archive_key = write_ring(tmp_path / "archive.json")
    file_key = write_ring(tmp_path / "file.json")
    document_id = "z" * key_bytes
    marker = "widekeycanary" + secrets.token_hex(12)
    # Commit at least one primary batch before the named table needs larger pages.
    early = {"body": secrets.token_hex(550 * 1024)}
    with af.create(source) as db:
        db.batch_json({"inserts": {"early": early}})
        db.create_table("patients", {})
        with db.open_table("patients") as patients:
            patients.batch_json({"inserts": {document_id: {"note": marker}}})
            if key_bytes == 3900:
                patients.run_until_idle()
                ranked = patients.search({"full_text_search": {"query": marker}})
                assert ranked["responses"][0]["hits"]["hits"][0]["_id"] == document_id
        assert db.status()["storage"]["page_size"] == 4096
        db.backup_to_file(archive, keyring=archive_key)
    source.unlink()
    damaged.write_bytes(archive.read_bytes()[:-1])

    with af.create(destination, file_keyring=file_key) as restored:
        assert restored.status()["storage"]["page_size"] == 4096
        before = destination.read_bytes()
        with pytest.raises(af.errors.AntflyError):
            restored.import_encrypted_file(damaged, keyring=archive_key)
        assert destination.read_bytes() == before
        assert not list(tmp_path.glob(".lite-*.portable-restore-*"))
        assert restored.list_tables() == ["default"]
        restored.import_encrypted_file(archive, keyring=archive_key)
        assert restored.status()["storage"]["page_size"] == 8192
        assert restored.lookup("early") == early

    for path in (archive, damaged, archive_key):
        path.unlink()
    with pytest.raises(af.errors.AntflyError):
        af.open_readonly(destination)
    with af.open_readonly(destination, file_keyring=file_key) as reopened:
        assert reopened.check()["valid"]
        assert reopened.lookup("early") == early
        with reopened.open_table("patients") as patients:
            assert patients.lookup(document_id) == {"note": marker}
            ranked = patients.search({"full_text_search": {"query": marker}})
            assert ranked["responses"][0]["hits"]["hits"][0]["_id"] == document_id
    ciphertext = destination.read_bytes()
    assert marker.encode() not in ciphertext
    assert early["body"][:64].encode() not in ciphertext


def test_encrypted_multitable_archive_recovers_under_independent_keys(require_native, tmp_path, monkeypatch):
    monkeypatch.delenv("ANTFLY_BACKUP_WRITE_CIPHER", raising=False)
    source = tmp_path / "original.aflite"
    writer = write_ring(tmp_path / "writer.json")
    archive_key = write_ring(tmp_path / "archive.json")
    recovery = write_ring(tmp_path / "recovery.json")
    archive = tmp_path / "complete.afe"
    scoped = tmp_path / "patients.afe"
    scratch = tmp_path / "stage"
    # A regular file makes a temporary plaintext archive beneath it impossible.
    scratch.write_bytes(b"unchanged")
    # Span multiple authenticated frames and exceed the 1 MiB staging
    # batch. A late authentication failure must discard committed staging.
    marker = secrets.token_hex(640 * 1024)
    with af.create(source, file_keyring=writer) as db:
        db.create_table("patients", {})
        db.create_table("billing", {})
        for table in ("patients", "billing"):
            with db.open_table(table) as child:
                child.batch_json({"inserts": {"named": {"table": table, "note": marker}}})
        db.sql("CREATE TABLE vitals (id BIGINT PRIMARY KEY, note TEXT)")
        db.sql("INSERT INTO vitals (_id,id,note) VALUES ('one',1,'clinical-note')")
        db.backup_to_file(archive, keyring=archive_key)
        db.backup_to_file(scoped, keyring=archive_key, tables=["patients", "vitals"])
        original = archive.read_bytes()
        with pytest.raises(af.errors.AntflyError):
            db.backup_to_file(archive, keyring=recovery)
        assert archive.read_bytes() == original

    writer.unlink()
    source.unlink()
    damaged = tmp_path / "incomplete.afe"
    appended = tmp_path / "trailing.afe"
    modified = tmp_path / "terminal.afe"
    tampered = tmp_path / "body.afe"
    destinations = []
    for backup, has_billing in ((archive, True), (scoped, False)):
        retained = backup.read_bytes()
        assert retained[:8] == b"ANTFLYE\n"
        assert int.from_bytes(retained[8:10], "little") == 2
        assert marker[:64].encode() not in retained
        assert b"clinical-note" not in retained
        assert len(retained) > 256 * 1024
        damaged.write_bytes(retained[:-1])
        appended.write_bytes(retained + b"extra")
        modified.write_bytes(retained[:-1] + bytes([retained[-1] ^ 1]))
        middle = len(retained) // 2
        tampered.write_bytes(retained[:middle] + bytes([retained[middle] ^ 1]) + retained[middle + 1 :])
        dest = tmp_path / f"{backup.stem}.aflite"
        with af.create(dest, file_keyring=recovery) as target:
            before = dest.read_bytes()
            for artifact, keys in (
                (damaged, archive_key),
                (modified, archive_key),
                (appended, archive_key),
                (tampered, archive_key),
                (backup, recovery),
            ):
                with pytest.raises(af.errors.InvalidArgumentError):
                    target.import_encrypted_file(artifact, keyring=keys, staging_dir=scratch)
                assert dest.read_bytes() == before
                assert target.list_tables() == ["default"]
                assert scratch.read_bytes() == b"unchanged"
            with pytest.raises(af.errors.AntflyError):
                target.import_encrypted_file(backup, keyring=tmp_path / "missing.json")
            assert target.list_tables() == ["default"]
            pin = hashlib.sha256(backup.read_bytes()).hexdigest()
            for wrong in ("", "g" * 64, pin[:-1], "0" * 64):
                with pytest.raises(af.errors.InvalidArgumentError):
                    target.import_encrypted_file(backup, keyring=archive_key, source_sha256=wrong)
                assert dest.read_bytes() == before
                assert target.list_tables() == ["default"]
            target.import_encrypted_file(backup, keyring=archive_key, source_sha256=pin.upper())
            assert target.status()["storage"]["page_size"] == 4096
            assert scratch.read_bytes() == b"unchanged"
        destinations.append((dest, has_billing))

    for path in (archive, scoped, damaged, appended, modified, tampered, archive_key):
        path.unlink()
    for dest, has_billing in destinations:
        with pytest.raises(af.errors.AntflyError):
            af.open_readonly(dest)
        with af.open_readonly(dest, file_keyring=recovery) as reader:
            assert reader.sql("SELECT note FROM vitals")["rows"] == [["clinical-note"]]
            with reader.open_table("patients") as patients:
                assert patients.lookup("named") == {"table": "patients", "note": marker}
            if has_billing:
                with reader.open_table("billing") as billing:
                    assert billing.lookup("named") == {"table": "billing", "note": marker}
            else:
                assert "billing" not in reader.list_tables()
            assert reader.check()["valid"]
        assert marker[:64].encode() not in dest.read_bytes()


def test_encrypted_restore_discards_interrupted_primary_generation(require_native, tmp_path):
    source, archive, target = (tmp_path / name for name in ("source.aflite", "backup.afe", "target.aflite"))
    writer, transfer, reader = (write_ring(tmp_path / name) for name in ("writer", "transfer", "reader"))
    marker = "private-staging-document-"
    payload = marker + "A" * (2 * 1024 * 1024)
    with af.create(source, file_keyring=writer) as db:
        assert db.delete_index("full_text_index_v0")
        for i in range(24):
            db.batch_json({"inserts": {f"row-{i}": {"payload": payload, "i": i}}})
        db.backup_to_file(archive, keyring=transfer)
    with af.create(target, file_keyring=reader):
        pass
    # Wait for actual primary writes beyond the initial file reservation.
    # Only the child owns this destination until it has stopped.
    threshold = target.stat().st_size + 4 * 1024 * 1024
    with subprocess.Popen(
        [
            sys.executable,
            "-c",
            """
import sys
import antfly_embedded as af
with af.open(sys.argv[1], file_keyring=sys.argv[2]) as db:
    db.import_encrypted_file(sys.argv[3], keyring=sys.argv[4])
""",
            str(target),
            str(reader),
            str(archive),
            str(transfer),
        ],
        env={**os.environ, "PYTHONPATH": str(Path(af.__file__).resolve().parents[1])},
    ) as worker:
        deadline = time.monotonic() + 90
        try:
            while True:
                assert worker.poll() is None, "restore exited before interruption"
                assert time.monotonic() < deadline, "private image did not grow"
                staged = next(tmp_path.glob(".lite-*.portable-restore-*.aflite"), None)
                if staged is not None and staged.stat().st_size >= threshold:
                    break
                time.sleep(0.001)
        finally:
            if worker.poll() is None:
                worker.kill()
            worker.wait(timeout=30)
    assert worker.returncode != 0
    assert marker.encode() not in staged.read_bytes()
    with af.open(target, file_keyring=reader) as db:
        with pytest.raises(af.errors.NotFoundError):
            db.lookup("row-0")
        assert db.check()["valid"]
        db.import_encrypted_file(archive, keyring=transfer)
    assert not list(tmp_path.glob(".lite-*.portable-restore-*"))
    archive.unlink()
    transfer.unlink()
    with af.open_readonly(target, file_keyring=reader) as db:
        for i in range(24):
            assert db.lookup(f"row-{i}") == {"payload": payload, "i": i}
        assert db.check()["valid"]


@pytest.mark.parametrize("low_memory", [False, True], ids=["default", "low-memory"])
def test_encrypted_restore_reopens_mixed_size_rows_without_archive(require_native, tmp_path, monkeypatch, low_memory):
    if low_memory:
        monkeypatch.setenv("ANTFLY_LITE_RESTORE_LOW_MEMORY", "1")
    else:
        monkeypatch.delenv("ANTFLY_LITE_RESTORE_LOW_MEMORY", raising=False)
    source, archive, target = (tmp_path / name for name in ("source.aflite", "backup.afe", "target.aflite"))
    writer, transfer, reader = (write_ring(tmp_path / name) for name in ("writer", "transfer", "reader"))

    # A short record separates two runs of frame-spanning values. Reopen
    # with only the destination key to rule out lazy reads from the archive.
    def document(i):
        return {"payload": str(i) * (17 if i == 4 else 4 * 1024 * 1024)}

    with af.create(source, file_keyring=writer) as db:
        assert db.delete_index("full_text_index_v0")
        for i in range(7):
            db.batch_json({"inserts": {f"row-{i}": document(i)}})
        db.backup_to_file(archive, keyring=transfer)
    # Fail during a later authenticated frame after staging the first 4 MiB
    # value. Retry on the same owner so stale batch state cannot hide.
    damaged = tmp_path / "damaged.afe"
    shutil.copyfile(archive, damaged)
    with damaged.open("r+b") as stream:
        stream.seek(6 * 1024 * 1024)
        (byte,) = stream.read(1)
        stream.seek(-1, os.SEEK_CUR)
        stream.write(bytes([byte ^ 1]))
    with af.create(target, file_keyring=reader) as db:
        before = target.read_bytes()
        with pytest.raises(af.errors.InvalidArgumentError):
            db.import_encrypted_file(damaged, keyring=transfer)
        assert target.read_bytes() == before
        db.import_encrypted_file(archive, keyring=transfer)
    damaged.unlink()
    archive.unlink()
    transfer.unlink()
    with af.open_readonly(target, file_keyring=reader) as db:
        for i in range(7):
            assert db.lookup(f"row-{i}") == document(i)
        assert db.check()["valid"]


@pytest.mark.parametrize("term_only", [False, True], ids=["all-fields", "term-only"])
def test_encrypted_restore_preserves_text_field_selection_after_reopen(require_native, tmp_path, term_only):
    source, archive, target = (tmp_path / name for name in ("source.aflite", "backup.afe", "target.aflite"))
    writer, transfer, reader = (write_ring(tmp_path / name) for name in ("writer", "transfer", "reader"))
    index = "full_text_index_v0"
    # Exercise large postings and verify both ends of the indexed field after
    # the encoder has released its temporary buffers.
    payload = " ".join(f"opaquevalue{i:06}" for i in range(65536))
    row = {"term": "searchabletoken", "payload": payload}

    def verify(db):
        assert db.lookup("row") == row
        payload_hits = [] if term_only else ["row"]
        for field, token, expected in (
            ("term", "searchabletoken", ["row"]),
            ("payload", "opaquevalue000000", payload_hits),
            ("payload", "opaquevalue065535", payload_hits),
        ):
            request = {"full_text_index": index, "full_text_search": {"field": field, "match": token}, "limit": 2}
            hits = db.search(request)["responses"][0]["hits"]["hits"]
            assert [hit["_id"] for hit in hits] == expected

    with af.create(source, file_keyring=writer) as db:
        if term_only:
            assert db.delete_index(index)
            db.add_index({"name": index, "kind": "full_text", "config_json": json.dumps({"field": "term"})})
        db.batch_json({"inserts": {"row": row}})
        db.run_until_idle()
        verify(db)
        db.backup_to_file(archive, keyring=transfer)
    with af.create(target, file_keyring=reader) as db:
        db.import_encrypted_file(archive, keyring=transfer)
        verify(db)
    archive.unlink()
    transfer.unlink()
    writer.unlink()
    with af.open_readonly(target, file_keyring=reader) as db:
        verify(db)
        assert db.check()["valid"]


def test_encrypted_restore_large_relational_value_survives_index_update(require_native, tmp_path):
    source, archive, target = (tmp_path / name for name in ("source.aflite", "backup.afe", "target.aflite"))
    writer, transfer, reader = (write_ring(tmp_path / name) for name in ("writer", "transfer", "reader"))
    marker = secrets.token_hex(32)
    summary = marker + "v" * (1024 * 1024) + marker
    with af.create(source, file_keyring=writer) as db:
        db.sql("CREATE TABLE entries (id BIGINT PRIMARY KEY, code TEXT, summary TEXT)")
        db.sql(f"INSERT INTO entries (_id,id,code,summary) VALUES ('first',1,'old','{summary}')")
        db.sql("CREATE UNIQUE INDEX unique_code ON entries(code)")
        db.backup_to_file(archive, keyring=transfer)
    with af.create(target, file_keyring=reader) as db:
        db.import_encrypted_file(archive, keyring=transfer)
    archive.unlink()
    transfer.unlink()
    writer.unlink()
    assert marker.encode() not in target.read_bytes()
    with af.open(target, file_keyring=reader) as db:
        assert db.sql("SELECT summary FROM entries WHERE code='old'")["rows"] == [[summary]]
        db.sql("UPDATE entries SET code='new' WHERE id=1")
    with af.open_readonly(target, file_keyring=reader) as db:
        assert db.sql("SELECT id FROM entries WHERE code='old'")["rows"] == []
        assert db.sql("SELECT summary FROM entries WHERE code='new'")["rows"] == [[summary]]
        assert db.check()["valid"]


@pytest.mark.parametrize("low_memory", [False, True], ids=["default", "low-memory"])
def test_lite_restore_profile_is_opt_in_and_reports_only_completed_phases(
    require_native, tmp_path, monkeypatch, capfd, low_memory
):
    if low_memory:
        monkeypatch.setenv("ANTFLY_LITE_RESTORE_LOW_MEMORY", "1")
    else:
        monkeypatch.delenv("ANTFLY_LITE_RESTORE_LOW_MEMORY", raising=False)
    transfer = write_ring(tmp_path / "transfer")
    recovery = write_ring(tmp_path / "recovery")
    archive = tmp_path / "backup.afe"
    damaged = tmp_path / "damaged.afe"
    marker = secrets.token_hex(24)
    with af.create(tmp_path / "source.aflite", file_keyring=recovery) as db:
        db.batch_json({"inserts": {"row": {"note": marker}}})
        db.backup_to_file(archive, keyring=transfer)
    damaged.write_bytes(archive.read_bytes()[:-1])

    def events():
        return [line for line in capfd.readouterr().err.splitlines() if line.startswith("antfly_lite_restore ")]

    monkeypatch.delenv("ANTFLY_LITE_RESTORE_PROFILE", raising=False)
    with af.create(tmp_path / "silent.aflite", file_keyring=recovery) as db:
        db.import_encrypted_file(archive, keyring=transfer)
        assert not events()

    monkeypatch.setenv("ANTFLY_LITE_RESTORE_PROFILE", "1")
    with af.create(tmp_path / "target.aflite", file_keyring=recovery) as db:
        before = (tmp_path / "target.aflite").read_bytes()
        with pytest.raises(af.errors.AntflyError):
            db.import_encrypted_file(damaged, keyring=transfer)
        assert not any("phase=publish_generation " in event or "phase=adopt_file " in event for event in events())
        assert (tmp_path / "target.aflite").read_bytes() == before
        db.import_encrypted_file(archive, keyring=transfer)
        assert db.lookup("row") == {"note": marker}
        report = events()
        assert "phase=prepare_generation " in report[0]
        assert "phase=stage_primary " in report[1]
        assert "phase=close_generation " in report[-3]
        assert "phase=adopt_file " in report[-2]
        assert "phase=publish_generation " in report[-1]
        assert any("phase=runUntilIdle " in line for line in report)
        assert any("phase=open_generation " in line for line in report)
        for line in report:
            assert marker not in line and str(tmp_path) not in line
            fields = dict(pair.split("=", 1) for pair in line.split()[1:])
            counters = {"ns", "rss_bytes", "peak_rss_bytes"}
            if fields["phase"] == "open_generation":
                counters.add("low_memory")
                assert fields["low_memory"] == str(int(low_memory))
            if fields["phase"] in {
                "activate_image",
                "rebuildDenseIndexesForTargetCoverage",
                "rebuildSparseIndexesForTargetCoverage",
                "rebuildGraphIndexesForTargetCoverage",
                "replayGeneratedEnrichmentsFromStoredDocs",
                "runUntilIdle",
                "sync",
                "syncIndexes",
            }:
                reservations = {
                    "reserved",
                    "lite_native_page_cache",
                    "lite_native_link_cache",
                    "lite_docstore_snapshot_cache",
                    "hbc_node_metadata_cache",
                    "dense_apply_working_set",
                    "dense_repair_working_set",
                    "dense_source_payload_state",
                    "dense_vector_block_build_working_set",
                    "sparse_apply_working_set",
                    "full_text_pending_segments",
                    "full_text_build_working_set",
                    "text_merge_buffers",
                }
                for key in reservations:
                    counters.update((key, key + "_peak"))
                    assert 0 <= int(fields[key]) <= int(fields[key + "_peak"])
            if fields["phase"] == "runUntilIdle":
                counters.update(
                    {
                        "completed_merges",
                        "failed_merges",
                        "skipped_stale_merges",
                        "deferred_for_pressure",
                        "pending_segments",
                        "merge_input_bytes",
                        "merge_output_bytes",
                        "merge_peak_task_alloc_bytes",
                    }
                )
                assert fields["failed_merges"] == "0"
            assert fields.keys() == {"phase", "file_bytes"} | counters
            for key in counters:
                assert int(fields[key]) >= 0
            if fields["phase"] in {"stage_primary", "close_generation"}:
                assert int(fields["file_bytes"]) > 0


def test_streamed_lite_indexes_are_searchable_at_activation_and_after_reopen(require_native, tmp_path):
    source = tmp_path / "source.aflite"
    target = tmp_path / "target.aflite"
    archive = tmp_path / "backup.afe"
    writer, transfer, recovery = (write_ring(tmp_path / name) for name in ("writer", "transfer", "reader"))

    def hits(table, term):
        result = table.search({"full_text_search": {"match": term, "field": "term"}, "limit": 5})
        return [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]

    with af.create(source, file_keyring=writer) as db:
        db.create_table("named", {})
        with db.open_table("named") as named:
            for prefix, table in (("root", db), ("child", named)):
                # Cross the native backfill document limit in each namespace.
                rows = {str(i): {"term": f"{prefix}word{i}"} for i in range(257)}
                table.batch_json({"inserts": rows})
        db.backup_to_file(archive, keyring=transfer)
    source.unlink()
    writer.unlink()

    with af.create(target, file_keyring=recovery) as db:
        db.import_encrypted_file(archive, keyring=transfer)
        with db.open_table("named") as named:
            for prefix, table in (("root", db), ("child", named)):
                for i in (0, 128, 256):
                    assert hits(table, f"{prefix}word{i}") == [str(i)]
                # Both operations must supersede the rebuild in the very first journal entry.
                table.batch_json({"inserts": {"128": {"term": f"{prefix}updated"}}, "deletes": ["256"]})
                table.run_until_idle()
                assert hits(table, f"{prefix}word128") == []
                assert hits(table, f"{prefix}updated") == ["128"]
                assert hits(table, f"{prefix}word256") == []
    archive.unlink()
    transfer.unlink()

    with af.open_readonly(target, file_keyring=recovery) as db, db.open_table("named") as named:
        for prefix, table in (("root", db), ("child", named)):
            assert hits(table, f"{prefix}word128") == []
            assert hits(table, f"{prefix}updated") == ["128"]
            assert hits(table, f"{prefix}word256") == []
            assert hits(table, f"{prefix}word0") == ["0"]
        assert hits(db, "childupdated") == []
        assert hits(named, "rootupdated") == []


def test_encrypted_restore_large_documents_with_dense_field(require_native, tmp_path):
    # Seed over 16 MiB of primary values before reaching the 2,048-row limit.
    writer, transfer, reader = (write_ring(tmp_path / name) for name in ("writer", "transfer", "reader"))
    source, archive, target = (tmp_path / name for name in ("source.aflite", "backup.afe", "target.aflite"))
    payload = "x" * (64 * 1024)
    with af.create(source, file_keyring=writer) as db:
        assert db.delete_index("full_text_index_v0")
        db.add_index(
            {
                "name": "profiles",
                "kind": "dense_vector",
                "config_json": json.dumps({"field": "embedding", "dims": 2, "metric": "l2_squared"}),
            }
        )
        for start in range(0, 257, 16):
            db.batch_json(
                {
                    "inserts": {
                        f"doc-{i:03d}": {"embedding": [i, 1], "payload": payload}
                        for i in range(start, min(257, start + 16))
                    }
                }
            )
        db.run_until_idle()
    with af.open_readonly(source, file_keyring=writer) as db:
        db.backup_to_file(archive, keyring=transfer)
    with af.create(target, file_keyring=reader) as db:
        db.import_encrypted_file(archive, keyring=transfer)
    with af.open_readonly(target, file_keyring=reader) as db:
        index = next(entry for entry in db.status()["stats"]["indexes"] if entry["name"] == "profiles")
        assert index["doc_count"] == 257
        for i in (0, 254, 255, 256):
            assert db.lookup(f"doc-{i:03d}")["payload"] == payload
            result = db.search({"embeddings": {"profiles": [i, 1]}, "indexes": ["profiles"], "limit": 1})
            assert result["responses"][0]["hits"]["hits"][0]["_id"] == f"doc-{i:03d}"


def _external_vector(kind, index):
    if kind == "dense_vector":
        return [1, 0] if index == 0 else [0, 1]
    return {"indices": [7 + index], "values": [1]}


def _restore_partial_vectors(root, kind, with_text):
    # A missing artifact counter used to park the replay worker indefinitely.
    # Keep the wait in a child so a regression has a hard deadline.
    def check(db, expected):
        indexes = {index["name"]: index for index in db.status()["stats"]["indexes"]}
        assert ("full_text_index_v0" in indexes) == with_text
        for name, count in (("profiles", expected), ("empty", 0)):
            assert indexes[name]["doc_count"] == count, (name, indexes[name], count)
            assert not indexes[name]["repair_degraded"], indexes[name]
            assert not indexes[name].get("load_error")
            assert indexes[name]["coverage_summary_ready"]
        for i, key in enumerate(("first", "later")[:expected]):
            result = db.search(
                {"embeddings": {"profiles": _external_vector(kind, i)}, "indexes": ["profiles"], "limit": 1}
            )
            assert result["responses"][0]["hits"]["hits"][0]["_id"] == key

    target = root / "target.aflite"
    with af.create(target, file_keyring=root / "reader") as db:
        db.import_encrypted_file(root / "backup.afe", keyring=root / "transfer")
        check(db, 1)
        db.batch_json(
            {
                "sync_level": "full_index",
                "inserts": {"later": {"term": "additional", "_embeddings": {"profiles": _external_vector(kind, 1)}}},
            }
        )
        # The full-index receipt must cover the replacement catalog before
        # an idle drain or reopen can register missing consumers.
        check(db, 2)
        db.run_until_idle()
        deadline = time.monotonic() + 5
        while any(i["replay_catch_up_required"] for i in db.status()["stats"]["indexes"]):
            if time.monotonic() >= deadline:
                raise AssertionError(db.status()["stats"]["indexes"])
            time.sleep(0.01)
        check(db, 2)
    with af.open_readonly(target, file_keyring=root / "reader") as db:
        check(db, 2)


@pytest.mark.parametrize("kind", ["dense_vector", "sparse_vector"])
@pytest.mark.parametrize("with_text", [True, False], ids=["default-text", "vectors-only"])
def test_encrypted_restore_recounts_partial_and_empty_external_vectors(require_native, tmp_path, kind, with_text):
    writer, transfer, _ = (write_ring(tmp_path / name) for name in ("writer", "transfer", "reader"))
    source = tmp_path / "source.aflite"
    with af.create(source, file_keyring=writer) as db:
        if not with_text:
            # The target still starts with its default worker. Activation
            # must retire that registration when this catalog replaces it.
            assert db.delete_index("full_text_index_v0")
        for name in ("profiles", "empty"):
            config = {"field": name, "external": True}
            if kind == "dense_vector":
                config.update(dims=2, metric="l2_squared")
            db.add_index({"name": name, "kind": kind, "config_json": json.dumps(config)})
        db.batch_json(
            {
                "inserts": {
                    "first": {"term": "vector", "_embeddings": {"profiles": _external_vector(kind, 0)}},
                    "second": {"term": "plain"},
                }
            }
        )
        db.run_until_idle()
    with af.open_readonly(source, file_keyring=writer) as db:
        db.backup_to_file(tmp_path / "backup.afe", keyring=transfer)
    writer.unlink()
    source.unlink()
    child = multiprocessing.get_context("spawn").Process(
        target=_restore_partial_vectors, args=(tmp_path, kind, with_text)
    )
    child.start()
    try:
        child.join(60)
        assert child.exitcode == 0, f"restore failed or timed out (exit code {child.exitcode})"
    finally:
        if child.is_alive():
            child.kill()
            child.join()
        child.close()


def test_directory_keys_recover_root_and_table_primaries(require_native, tmp_path):
    root = tmp_path / "directory"
    ring = write_ring(tmp_path / "directory.json")
    wrong = write_ring(tmp_path / "wrong.json")
    owner = "fixture-cluster-831"
    options = DirectoryOptions(storage=af.Storage.DIRECTORY, directory_owner=owner, directory_keyring=ring)
    marker = secrets.token_hex(32)
    with af.open(root, **options) as db:
        db.batch_json({"inserts": {"root": {"note": marker}}})
        db.create_table("notes", {})
        with db.open_table("notes") as table:
            table.batch_json({"inserts": {"entry": {"note": marker}}})
        db.sql("CREATE TABLE vitals (id BIGINT PRIMARY KEY, note TEXT)")
        db.sql(f"INSERT INTO vitals (_id,id,note) VALUES ('one',1,'{marker}')")
        offline = ring.with_suffix(".offline")
        ring.rename(offline)
        try:
            with db.open_table("notes") as table:
                assert table.lookup("entry")["note"] == marker
                table.batch_json({"inserts": {"later": {"note": marker}}})
            assert db.sql("SELECT note FROM vitals")["rows"] == [[marker]]
        finally:
            offline.rename(ring)

    envelopes = list(root.rglob("directory.key"))
    assert len(envelopes) >= 2
    assert len({file.read_bytes() for file in envelopes}) == len(envelopes)
    for envelope in envelopes:
        for run in (envelope.parent / "runs").glob("*.tbl"):
            assert marker.encode() not in run.read_bytes()
    for credentials in (
        DirectoryOptions(storage=af.Storage.DIRECTORY),
        DirectoryOptions(storage=af.Storage.DIRECTORY, directory_keyring=wrong, directory_owner=owner),
        DirectoryOptions(storage=af.Storage.DIRECTORY, directory_keyring=ring, directory_owner="different-owner"),
    ):
        with pytest.raises(af.errors.AntflyError):
            af.open(root, **credentials)
    with af.open(root, **options) as db:
        assert db.lookup("root")["note"] == marker
        with db.open_table("notes") as table:
            assert table.lookup("entry")["note"] == marker
        assert db.sql("SELECT note FROM vitals")["rows"] == [[marker]]


@pytest.mark.parametrize("mode", ["unprotected-control", "directory-keyring", "plaintext-migration"])
def test_directory_relational_index_and_text_segment_at_rest(require_native, tmp_path, mode):
    root = tmp_path / "db"
    options = DirectoryOptions(storage=af.Storage.DIRECTORY)
    if mode == "directory-keyring":
        options.update(directory_owner="directory-index-test", directory_keyring=write_ring(tmp_path / "keyring"))
    code = "code" + secrets.token_hex(25)
    summary = "summary" + secrets.token_hex(25)
    archive = tmp_path / "backup.afe"
    archive_key = tmp_path / "archive.json"
    with af.open(root, **options) as db:
        db.sql("CREATE TABLE entries (id BIGINT PRIMARY KEY, code TEXT, summary TEXT)")
        db.sql(f"INSERT INTO entries (_id,id,code,summary) VALUES ('first',1,'{code}','{summary}')")
        db.sql("CREATE INDEX by_code ON entries(code) INCLUDE (summary)")
        db.sql("CREATE UNIQUE INDEX unique_code ON entries(code)")
        assert db.sql(f"SELECT summary FROM entries WHERE code='{code}'")["rows"] == [[summary]]
        if mode == "plaintext-migration":
            db.backup_to_file(archive, keyring=write_ring(archive_key))
    if mode == "plaintext-migration":
        assert any(summary.encode() in path.read_bytes() for path in root.rglob("*.seg"))
        root = tmp_path / "encrypted"
        options.update(directory_owner="recovery", directory_keyring=write_ring(tmp_path / "recovery.json"))
        with af.open(root, **options) as db:
            db.import_encrypted_file(archive, keyring=archive_key)
        with pytest.raises(af.errors.AntflyError):
            af.open(root, storage=af.Storage.DIRECTORY, directory_owner="recovery", directory_keyring=archive_key)
    with af.open(root, mode=af.OpenMode.READONLY, **options) as db:
        with db.open_table("entries") as table:
            result = table.search({"full_text_search": {"match": code, "field": "code"}, "limit": 4})
            assert [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]] == ["first"]
        assert db.sql(f"SELECT summary FROM entries WHERE code='{code}'")["rows"] == [[summary]]
    with af.open(root, **options) as db:
        with pytest.raises(SQLStateError) as duplicate:
            db.sql(f"INSERT INTO entries (_id,id,code,summary) VALUES ('second',2,'{code}','other')")
        assert duplicate.value.sqlstate == "23505"
    segments = list(root.rglob("*.seg"))
    assert segments
    markers = [value.encode() for value in (code, summary)]
    exposed = {}
    for path in root.rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            if any(marker in data for marker in markers):
                exposed[path.relative_to(root)] = [marker in data for marker in markers]
    if mode == "unprotected-control":
        assert any(exposed.get(path.relative_to(root)) == [True, True] for path in segments)
    else:
        assert not exposed, exposed


def test_packaged_encrypted_directory_restore_publishes_only_verified_generation(require_native, tmp_path):
    binary = Path(
        os.environ.get(
            "ANTFLY_BINARY",
            str(Path(__file__).resolve().parents[4] / "zig/zig-out/bin/antfly"),
        )
    )
    if not binary.is_file():
        pytest.skip("set ANTFLY_BINARY to run packaged directory restore")
    source, target = tmp_path / "source", tmp_path / "restored"
    archive, damaged = tmp_path / "backup.afe", tmp_path / "damaged.afe"
    archive_key = write_ring(tmp_path / "archive.json")
    recovery_key = write_ring(tmp_path / "recovery.json")
    marker = "private" + secrets.token_hex(25)
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.batch_json({"inserts": {"root-entry": {"code": marker}}})
        db.sql("CREATE TABLE entries (id BIGINT PRIMARY KEY, code TEXT)")
        db.sql(f"INSERT INTO entries (_id,id,code) VALUES ('entry',1,'{marker}')")
        db.sql("CREATE UNIQUE INDEX by_code ON entries(code)")
        db.backup_to_file(archive, keyring=archive_key)

    damaged.write_bytes(archive.read_bytes()[:-1])
    owner = "recovery"

    def restore(path, input_key, target_key):
        return subprocess.run(
            [binary, "storage", "restore-encrypted-directory", path, target, input_key, owner, target_key],
            capture_output=True,
            text=True,
            timeout=60,
        )

    for path, input_key, target_key in (
        (damaged, archive_key, recovery_key),
        (archive, recovery_key, recovery_key),
        (archive, archive_key, tmp_path / "missing.json"),
    ):
        failure = restore(path, input_key, target_key)
        assert failure.returncode != 0
        assert not target.exists()
        assert not list(tmp_path.glob("restored.restore-stage-*"))
        assert not failure.stdout
    target.mkdir()
    sentinel = target / "other-data"
    sentinel.write_bytes(b"preserve the existing directory")
    assert restore(archive, archive_key, recovery_key).returncode != 0
    assert sentinel.read_bytes() == b"preserve the existing directory"
    sentinel.unlink()
    target.rmdir()

    success = restore(archive, archive_key, recovery_key)
    assert success.returncode == 0, success.stderr
    assert json.loads(success.stdout) == {"format": "directory", "path": str(target)}

    def open_target(keyring: Path) -> af.Database:
        return af.open(
            target,
            storage=af.Storage.DIRECTORY,
            mode=af.OpenMode.READONLY,
            directory_owner=owner,
            directory_keyring=keyring,
        )

    with pytest.raises(af.errors.AntflyError):
        open_target(archive_key)
    archive_key.unlink()
    with open_target(recovery_key) as db:
        assert db.lookup("root-entry")["code"] == marker
        assert db.sql(f"SELECT code FROM entries WHERE code='{marker}'")["rows"] == [[marker]]
    assert all(marker.encode() not in path.read_bytes() for path in target.rglob("*") if path.is_file())


def test_encrypted_directory_sql_search_reopens_at_published_terms(require_native, tmp_path):
    root = tmp_path / "published"
    options = DirectoryOptions(
        storage=af.Storage.DIRECTORY,
        directory_owner="published-search",
        directory_keyring=write_ring(tmp_path / "directory.json"),
    )
    with af.open(root, **options) as db:
        db.create_table(
            "notes",
            {
                "version": 1,
                "default_type": "doc",
                "document_schemas": {"doc": {"schema": {"type": "object", "properties": {"body": {"type": "string"}}}}},
            },
        )
        with db.open_table("notes") as table:
            table.batch_json({"inserts": {"n1": {"body": "beforeterm"}}, "sync_level": "query"})
            table.batch_json({"inserts": {"n1": {"body": "afterterm"}}, "sync_level": "query"})
    # No writable open or provider can repair the index during this query.
    with af.open(root, mode=af.OpenMode.READONLY, **options) as db:
        query = "SELECT _id, body FROM antfly_search('notes',$1)"
        assert db.sql(query, ["body:beforeterm"])["rows"] == []
        assert db.sql(query, ["body:afterterm"])["rows"] == [["n1", "afterterm"]]


@pytest.mark.parametrize(
    ("profile", "sync_level"),
    [
        pytest.param(af.Profile.HOSTED, None, id="default"),
        pytest.param(af.Profile.HOSTED, "write", id="write"),
        pytest.param(af.Profile.HOSTED, "query", id="query"),
        pytest.param(af.Profile.HOSTED, "full_index", id="full-index"),
        pytest.param(af.Profile.NATIVE, "full_index", id="threaded-full-index"),
    ],
)
def test_encrypted_directory_text_replacement_immediate_close(require_native, tmp_path, profile, sync_level):
    root = tmp_path / "text"
    options = DirectoryOptions(
        storage=af.Storage.DIRECTORY,
        profile=profile,
        directory_owner="text",
        directory_keyring=write_ring(tmp_path / "ring"),
    )
    name = "full_text_index_v0"

    def matches(db, term):
        result = db.search({"full_text_search": {"match": term, "field": "term"}, "limit": 2})
        return [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]

    def text_status(db):
        return next(i for i in db.status()["stats"]["indexes"] if i["name"] == name)

    def verify_published(db, target):
        index = text_status(db)
        assert not index["replay_catch_up_required"], index
        assert index["replay_applied_sequence"] >= target, index
        assert matches(db, "beforeterm") == []
        assert matches(db, "afterterm") == ["row"]

    with af.open(root, **options) as db:
        db.add_index({"name": name, "type": "full_text", "config_json": {"field": "term"}})
        db.batch_json({"inserts": {"row": {"term": "beforeterm"}}, "sync_level": "full_index"})

    with af.open(root, **options) as db:
        assert matches(db, "beforeterm") == ["row"]
        replacement: dict[str, object] = {"inserts": {"row": {"term": "afterterm"}}}
        if sync_level is not None:
            replacement["sync_level"] = sync_level
        db.batch_json(replacement)
        # Close directly after acknowledgement, without polling, searching or draining.

    with af.open(root, mode=af.OpenMode.READONLY, **options) as db:
        assert db.lookup("row")["term"] == "afterterm"
        index = text_status(db)
        target = index["replay_target_sequence"]
        if sync_level in ("query", "full_index"):
            verify_published(db, target)
            return
        # The hosted executor has no background thread. An ordinary write
        # leaves work for the next writer, and a read-only mount cannot repair it.
        assert index["replay_catch_up_required"], index
        assert index["replay_applied_sequence"] < target, index

    with af.open(root, **options) as db:
        verify_published(db, target)
    with af.open(root, mode=af.OpenMode.READONLY, **options) as db:
        verify_published(db, target)


def test_directory_full_text_survives_background_merge_and_cold_reopen(require_native, tmp_path):
    root = tmp_path / "merged"
    options = DirectoryOptions(
        storage=af.Storage.DIRECTORY,
        directory_owner="merge",
        directory_keyring=write_ring(tmp_path / "ring"),
    )
    with af.open(root, **options) as db:
        db.add_index({"name": "full_text_index_v0", "type": "full_text", "config_json": {"field": "term"}})
        for batch in range(32):
            rows = {f"row{i}": {"term": f"confidentialterm{i}"} for i in range(batch * 32, (batch + 1) * 32)}
            db.batch_json({"inserts": rows})
        db.run_until_idle()
    with af.open(root, mode=af.OpenMode.READONLY, **options) as db:
        for i in (0, 512, 1023):
            result = db.search({"full_text_search": {"match": f"confidentialterm{i}", "field": "term"}, "limit": 2})
            assert [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]] == [f"row{i}"]

    updates = {f"row{i}": {"term": f"replacementterm{i}"} for i in range(0, 1024, 32)}
    deletes = [f"row{i}" for i in range(31, 1024, 32)]

    def verify(db):
        for key in [*updates, *deletes]:
            old = f"confidentialterm{key[3:]}"
            result = db.search({"full_text_search": {"match": old, "field": "term"}, "limit": 2})
            assert not result["responses"][0]["hits"]["hits"], key
        for key, row in updates.items():
            assert db.lookup(key)["term"] == row["term"]
            result = db.search({"full_text_search": {"match": row["term"], "field": "term"}, "limit": 2})
            assert [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]] == [key]
        for key in deletes:
            with pytest.raises(af.errors.NotFoundError):
                db.lookup(key)

    with af.open(root, **options) as db:
        db.batch_json({"inserts": updates, "deletes": deletes, "sync_level": "query"})
        verify(db)
    with af.open(root, mode=af.OpenMode.READONLY, **options) as db:
        verify(db)
    segments = list(root.rglob("*.seg"))
    assert segments
    for path in segments:
        data = path.read_bytes()
        assert b"confidentialterm" not in data and b"replacementterm" not in data


@pytest.mark.parametrize("pinned", [False, True])
def test_mounted_afb_stream_preserves_destination_encryption(require_native, tmp_path, pinned):
    source = tmp_path / "source.aflite"
    archive = tmp_path / "retained.afb"
    dest = tmp_path / "target.aflite"
    ring = write_ring(tmp_path / "target-keys.afb")
    marker = "mounted-afb-destination-canary"
    # Cross the stream buffer boundary so the pin covers more than a header.
    with af.create(source) as db:
        db.batch_json({"inserts": {str(i): {"note": marker, "payload": "x" * 4096} for i in range(80)}})
        db.create_table("patients", {})
        with db.open_table("patients") as patients:
            patients.batch_json({"inserts": {"row": {"note": marker}}})
        db.backup_to_file(archive)
    original = archive.read_bytes()
    assert len(original) > 256 * 1024
    assert marker.encode() in original
    pin = hashlib.sha256(original).hexdigest()
    damaged = tmp_path / "damaged.afb"
    damaged.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
    with af.create(dest, file_keyring=ring) as db:
        before = dest.read_bytes()
        keys = ring.read_bytes()
        with pytest.raises(af.errors.InvalidArgumentError):
            db.backup_to_file(ring)
        assert ring.read_bytes() == keys
        for wrong in ("", "x" * 64, pin[:-1], "0" * 64, original[-32:].hex()):
            with pytest.raises(af.errors.InvalidArgumentError):
                db.import_backup_file(archive, source_sha256=wrong)
            assert dest.read_bytes() == before
            assert db.list_tables() == ["default"]
        for invalid in (damaged, archive.with_suffix(".afe")):
            with pytest.raises(af.errors.InvalidArgumentError):
                db.import_backup_file(invalid)
            assert dest.read_bytes() == before
        db.import_backup_file(archive, source_sha256=pin.upper() if pinned else None)
        assert db.lookup("79")["note"] == marker
        with pytest.raises(af.errors.InvalidArgumentError):
            db.import_backup_file(archive)
    assert archive.read_bytes() == original
    archive.unlink()
    assert marker.encode() not in dest.read_bytes()
    with pytest.raises(af.errors.InvalidArgumentError, match="LiteFileKeyRequired"):
        af.open(dest)
    with af.open_readonly(dest, file_keyring=ring) as db:
        assert db.check()["valid"]
        with db.open_table("patients") as patients:
            assert patients.lookup("row") == {"note": marker}


@pytest.mark.parametrize("key_bytes", [4010, 3900])
def test_streamed_afb_reopens_named_indexes_after_large_keys(require_native, tmp_path, key_bytes):
    source = tmp_path / "source.aflite"
    archive = tmp_path / "retained.afb"
    destination = tmp_path / "recovered.aflite"
    document_id = "z" * key_bytes
    marker = "namedindexcanary"
    with af.create(source) as db:
        db.batch_json({"inserts": {"first": {"note": "before"}}})
        db.create_table("patients", {})
        with db.open_table("patients") as patients:
            patients.batch_json({"inserts": {document_id: {"note": marker}}})
        db.backup_to_file(archive)
    source.unlink()
    af.restore_file(destination, archive)
    archive.unlink()
    with af.open_readonly(destination) as db:
        assert db.status()["storage"]["page_size"] == (8192 if key_bytes == 4010 else 4096)
        assert db.check()["valid"]
        assert db.lookup("first") == {"note": "before"}
        with db.open_table("patients") as patients:
            assert patients.lookup(document_id) == {"note": marker}
            ranked = patients.search({"full_text_search": {"query": marker}})
            assert ranked["responses"][0]["hits"]["hits"][0]["_id"] == document_id


def test_encrypted_restore_full_batches_and_small_tail(require_native, tmp_path, monkeypatch):
    monkeypatch.delenv("ANTFLY_BACKUP_WRITE_CIPHER", raising=False)
    monkeypatch.delenv("ANTFLY_LITE_WRITE_CIPHER", raising=False)
    source = tmp_path / "source.aflite"
    archive = tmp_path / "archive.afe"
    target = tmp_path / "recovered.aflite"
    transfer = write_ring(tmp_path / "transfer.keys")
    reader = write_ring(tmp_path / "reader.keys")
    marker = secrets.token_hex(32)
    # Multiple full staging batches assembled from small records, a single
    # external value, and a short tail using ordinary logical redo.
    rows = {f"a{i:04}": {"value": marker * 32, "ordinal": i} for i in range(1100)}
    rows["b"] = {"value": marker * 18000}
    rows["c"] = {"value": "tail"}
    with af.create(source) as db:
        db.delete_index("full_text_index_v0")
        db.batch_json({"inserts": rows})
        db.backup_to_file(archive, keyring=transfer)
    source.unlink()
    with af.create(target, file_keyring=reader) as db:
        db.import_encrypted_file(archive, keyring=transfer)
    archive.unlink()
    transfer.unlink()
    assert marker.encode() not in target.read_bytes()
    with af.open(target, file_keyring=reader) as db:
        assert db.check()["valid"]
        for key, value in rows.items():
            assert db.lookup(key) == value
        updates = {key: {"value": "changed"} for key in ("a0000", "b", "c")}
        db.batch_json({"inserts": updates})
    with af.open_readonly(target, file_keyring=reader) as db:
        assert db.check()["valid"]
        for key, value in updates.items():
            assert db.lookup(key) == value
        assert db.lookup("a1099") == rows["a1099"]
