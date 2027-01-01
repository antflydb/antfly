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

"""Cold recovery with independent keys and opt-in encrypted host volumes."""

import hashlib
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import pytest
import requests
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    StandaloneAntflyServer,
    _bounded_failure_log_tail,
    _pinned_plaintext_writer,
    internal_service_headers,
    resolve_binary_path,
)
from encrypted_volumes import (
    encrypted_disk,
    encrypted_image,
    record_volume_evidence,
    volume_skip_reason,
)

_volume_skip = volume_skip_reason()


@contextmanager
def node_on_volume(volume, binary, monkeypatch):
    config = volume / "config.json"
    repository = volume / "repository"
    repository.mkdir()
    config.write_text(
        json.dumps(
            {
                "connections": {
                    "recovery": {
                        "kind": "external_io",
                        "capabilities": ["backup.write", "restore.read"],
                        "external_io": {
                            "protocol": "filesystem",
                            "root": str(repository),
                        },
                    }
                }
            }
        )
    )
    with monkeypatch.context() as environment:
        environment.setenv("TMPDIR", str(volume))
        environment.setattr(tempfile, "tempdir", str(volume))
        server = StandaloneAntflyServer(binary, "127.0.0.1", 0, config_path=config)
        try:
            assert server.root.stat().st_dev == volume.stat().st_dev
            yield server, repository
        except BaseException as exc:
            exc.add_note(_bounded_failure_log_tail(server.debug_logs()))
            raise
        finally:
            server.stop()


def keyring(path, key_id):
    with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as key:
        json.dump(
            {"active": key_id, "keys": [{"id": key_id, "key": secrets.token_hex(32)}]},
            key,
        )
    return path


@pytest.fixture(params=("directory", "encrypted-volume"))
def sql_spill_storage(tmp_path, request):
    if request.param == "encrypted-volume":
        with encrypted_disk("sql-spill-volume") as storage:
            yield storage
        return

    @contextmanager
    def offline():
        spill = tmp_path / "sql-spill"
        moved = spill.rename(tmp_path / "offline-spill")
        try:
            yield
        finally:
            moved.rename(spill)

    yield tmp_path, offline


@pytest.mark.e2e_resource("antfly_process")
def test_native_sql_spill_uses_configured_volume_for_http_and_pgwire(
    sql_spill_storage, monkeypatch
):
    psycopg = pytest.importorskip("psycopg")
    storage, offline = sql_spill_storage
    spill = storage / "sql-spill"
    spill.mkdir()
    monkeypatch.setenv("ANTFLY_SQL_SPILL_DIR", str(spill))
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    statement = "SELECT COUNT(*) FROM spill_events"

    def http_count():
        return requests.post(
            server.api_url + "/sql",
            json={"statement": statement},
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=30,
        )

    def check_count(pg):
        response = http_count()
        response.raise_for_status()
        assert int(response.json()["rows"][0][0]) == 1
        assert pg.execute(statement).fetchone() == (1,)
        assert not any(spill.iterdir())

    try:
        with psycopg.connect(
            host="127.0.0.1",
            port=server.pgwire_port,
            dbname="default",
            user="admin",
            password=AUTH_BOOTSTRAP_PASSWORD,
            sslmode="disable",
            autocommit=True,
        ) as pg:
            pg.execute("CREATE TABLE spill_events (id BIGINT PRIMARY KEY)")
            pg.execute("INSERT INTO spill_events (id) VALUES (1)")
            check_count(pg)
            with offline():
                response = http_count()
                assert response.status_code >= 400, response.text
                with pytest.raises(psycopg.Error):
                    pg.execute(statement).fetchone()
                assert not spill.exists()
            check_count(pg)
    except BaseException as exc:
        exc.add_note(_bounded_failure_log_tail(server.debug_logs()))
        raise
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_lite_cli_cold_recovery_with_independent_keys(tmp_path):
    keys = [
        keyring(tmp_path / f"{name}.json", name)
        for name in ("writer", "archive", "recovery")
    ]
    check_lite_cli_cold_recovery(tmp_path, *keys)

    # Reconcile the two retained formats after the writer and archive
    # credentials are gone. Only the recovery keyring is still available.
    copies = []
    retained = (("rewrapped.aflite", "aflite"), ("rekey.afe", "afe"))
    for name, fmt in retained:
        with (tmp_path / name).open("rb") as ciphertext:
            digest = hashlib.file_digest(ciphertext, "sha256").hexdigest()
        copies.append(
            {"ref": f"fixture:{name}:1", "path": name, "format": fmt, "sha256": digest}
        )
    manifest = tmp_path / "retention.json"
    script = (
        Path(__file__).resolve().parents[3]
        / "scripts"
        / "verify_retained_backup_keys.py"
    )
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))

    def reconcile(retiring, report, start):
        plan = tmp_path / "plan.json"
        evidence = tmp_path / "audit.json"
        plan.write_text(
            json.dumps(
                {
                    "version": 3,
                    "not_before": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "valid_until": (start + timedelta(minutes=5)).strftime(
                        "%Y-%m-%dT%H:%M:%SZ"
                    ),
                    "fleet_retiring_keys": [retiring],
                    "scopes": [
                        {
                            "id": "cold",
                            "audit": "retained-backup-keys",
                            "retained_roots": {
                                str(tmp_path / name): {
                                    "kind": fmt,
                                    "refs": [f"fixture:{name}:1"],
                                }
                                for name, fmt in retained
                            },
                            "inventory": manifest.name,
                            "inventory_sha256": hashlib.sha256(
                                manifest.read_bytes()
                            ).hexdigest(),
                            "scope": {
                                "repository_roots": [],
                                "directory_envelope_roots": [],
                            },
                            "report": evidence.name,
                            "retiring_keys": [retiring],
                            "retiring_archive_ciphers": [],
                        }
                    ],
                }
            )
        )
        evidence.write_text(json.dumps(report))
        verdict = subprocess.run(
            [
                sys.executable,
                script.with_name("verify_key_retirement_evidence.py"),
                plan,
            ],
            capture_output=True,
            timeout=30,
        )
        return verdict.returncode, json.loads(verdict.stdout)

    def audit(retiring):
        start = datetime.now(timezone.utc)
        manifest.write_text(json.dumps({"version": 1, "copies": copies}))
        result = subprocess.run(
            [
                sys.executable,
                script,
                manifest,
                "--retiring-key",
                retiring,
                "--file-keyring",
                keys[2],
                "--archive-keyring",
                keys[2],
                "--antfly",
                binary,
                "--staging-dir",
                tmp_path / "scratch",
            ],
            check=False,
            capture_output=True,
            timeout=180,
        )
        report = json.loads(result.stdout)
        assert (
            report["inventory_sha256"]
            == hashlib.sha256(manifest.read_bytes()).hexdigest()
        )
        code, verdict = reconcile(retiring, report, start)
        assert code == result.returncode, verdict
        if code == 1:
            assert {
                row["ref"] for row in verdict["fleet"]["keys"][0]["dependencies"]
            } == {copy["ref"] for copy in copies}
        elif code == 0:
            # An otherwise valid report that drops the retained AFE and keeps
            # the original inventory digest cannot clear the writer key.
            incomplete = {**report, "copies": report["copies"][:1]}
            assert reconcile(retiring, incomplete, start)[0] == 2
        return result.returncode, [r["status"] for r in report["copies"]]

    assert audit("writer") == (0, ["verified_other_key", "verified_other_key"])
    assert audit("recovery") == (1, ["requires_key", "requires_key"])
    copies[1]["sha256"] = "0" * 64
    assert audit("recovery") == (2, ["requires_key", "unverified"])


def test_lite_encrypt_preserves_legacy_wide_keys(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    source = tmp_path / "legacy.aflite"
    protected = tmp_path / "protected.aflite"
    snapshot = tmp_path / "snapshot.aflite"
    destination_key = keyring(tmp_path / "file-key.json", "migration")
    batch = tmp_path / "batch.json"
    document_id = "k" * 4030
    batch.write_text(json.dumps({"inserts": {document_id: {"note": "legacy"}}}))

    def cli(*args, key=None, check=True):
        return lite_cli(binary, tmp_path, *args, key=key, check=check)

    cli("init", source)
    cli("batch", source, "--file", batch)
    plain = json.loads(cli("status", source).stdout)
    assert plain["storage"]["page_size"] == 4096
    source_digest = hashlib.sha256(source.read_bytes()).digest()
    converted = cli(
        "encrypt",
        source,
        "--out",
        protected,
        "--new-keyring",
        destination_key,
        "--cipher",
        "aes256-gcm",
        check=False,
    )
    assert converted.returncode == 0, converted.stderr.decode(errors="replace")
    assert hashlib.sha256(source.read_bytes()).digest() == source_digest
    source.unlink()

    status = json.loads(cli("status", protected, key=destination_key).stdout)
    assert status["storage"]["page_size"] == 8192
    assert cli("status", protected, check=False).returncode != 0
    cli("check", protected, key=destination_key)
    cli("snapshot", protected, "--out", snapshot, key=destination_key)
    protected.unlink()
    recovered = json.loads(
        cli(
            "lookup", snapshot, "--key", document_id, "--readonly", key=destination_key
        ).stdout
    )
    assert recovered["_id"] == document_id
    assert recovered["_source"] == {"note": "legacy"}
    cli("check", snapshot, key=destination_key)


@pytest.mark.parametrize("archive_format", ["afb", "afe"])
def test_lite_portable_restore_widens_for_legacy_document_id(tmp_path, archive_format):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    source = tmp_path / "legacy.aflite"
    target = tmp_path / "recovered.aflite"
    archive = tmp_path / f"retained.{archive_format}"
    batch = tmp_path / "batch.json"
    destination_key = keyring(tmp_path / "destination.json", "destination")
    document_id = "k" * 4030
    expected = {"body": "migratedcanary" + secrets.token_hex(24)}
    batch.write_text(json.dumps({"inserts": {document_id: expected}}))

    def cli(*args, key=None, check=True):
        return lite_cli(binary, tmp_path, *args, key=key, check=check)

    cli("init", source)
    cli("batch", source, "--file", batch)
    assert json.loads(cli("status", source).stdout)["storage"]["page_size"] == 4096
    archive_flags = ()
    if archive_format == "afe":
        recovery_key = keyring(tmp_path / "archive.json", "archive")
        archive_flags = ("--keyring", recovery_key, "--cipher", "aes256-gcm")
    cli("backup", source, "--out", archive, *archive_flags)
    if archive_format == "afb":
        physical = cli(
            "import",
            target,
            "--from",
            source,
            "--source-sha256",
            hashlib.sha256(source.read_bytes()).hexdigest(),
            check=False,
        )
        assert physical.returncode != 0 and b"InvalidArguments" in physical.stderr
        assert not target.exists()
    source.unlink()
    batch.unlink()

    if archive_format == "afe":
        wrong_key = keyring(tmp_path / "wrong.json", "archive")
        refused = cli(
            "restore",
            archive,
            "--out",
            target,
            "--keyring",
            wrong_key,
            key=destination_key,
            check=False,
        )
        assert refused.returncode != 0 and not target.exists()
        assert not list(tmp_path.glob(".antfly-lite-restore-*"))

    pin = hashlib.sha256(archive.read_bytes()).hexdigest()
    for flags in (
        ("--source-sha256", "0" * 64),
        ("--source-sha256", pin[:-1]),
        ("--source-sha256", "g" * 64),
        ("--source-sha256", pin, "--source-sha256", pin),
    ):
        rejected = cli(
            "restore",
            archive,
            "--out",
            target,
            *archive_flags,
            *flags,
            key=destination_key,
            check=False,
        )
        assert rejected.returncode != 0 and not target.exists()
    restored = cli(
        "restore",
        archive,
        "--out",
        target,
        *archive_flags,
        "--source-sha256",
        pin,
        key=destination_key,
        check=False,
    )
    assert restored.returncode == 0, restored.stderr.decode(errors="replace")
    if archive_format == "afe":
        before = hashlib.sha256(target.read_bytes()).digest()
        refused = cli(
            "restore",
            archive,
            "--out",
            target,
            "--replace",
            "--keyring",
            wrong_key,
            key=destination_key,
            check=False,
        )
        assert refused.returncode != 0
        assert hashlib.sha256(target.read_bytes()).digest() == before
    before = hashlib.sha256(target.read_bytes()).digest()
    rejected = cli(
        "import",
        target,
        "--from",
        archive,
        "--replace",
        *archive_flags,
        "--source-sha256",
        "0" * 64,
        key=destination_key,
        check=False,
    )
    assert rejected.returncode != 0 and b"SourceFileChanged" in rejected.stderr
    assert hashlib.sha256(target.read_bytes()).digest() == before
    archive.unlink()
    assert not list(tmp_path.glob(".antfly-lite-restore-*"))
    assert cli("status", target, check=False).returncode != 0
    assert (
        json.loads(cli("status", target, key=destination_key).stdout)["storage"][
            "page_size"
        ]
        == 8192
    )
    cli("check", target, key=destination_key)
    recovered = json.loads(
        cli(
            "lookup", target, "--key", document_id, "--readonly", key=destination_key
        ).stdout
    )
    assert recovered["_id"] == document_id
    assert recovered["_source"] == expected
    query = tmp_path / "query.json"
    query.write_text(json.dumps({"full_text_search": {"query": expected["body"]}}))
    ranked = json.loads(
        cli("query", target, "--file", query, key=destination_key).stdout
    )
    assert ranked["responses"][0]["hits"]["hits"][0]["_id"] == document_id
    changed = "updatedcanary" + secrets.token_hex(24)
    _update_restored_lite_document(
        binary, target, destination_key, document_id, changed
    )
    _check_restored_terms(
        binary, target, destination_key, document_id, expected["body"], changed
    )
    raw = target.read_bytes()
    assert document_id.encode() not in raw
    assert expected["body"].encode() not in raw

    assert changed.encode() not in raw


def _update_restored_lite_document(binary, target, ring, document_id, changed):
    batch = target.parent / "update.json"
    batch.write_text(
        json.dumps(
            {"inserts": {document_id: {"body": changed}}, "sync_level": "full_index"}
        )
    )
    lite_cli(binary, target.parent, "batch", target, "--file", batch, key=ring)
    batch.unlink()


def _check_restored_terms(binary, target, ring, document_id, previous, changed):
    # A rebuilt copy and the first live write must have distinct versions.
    query = target.parent / "terms.json"
    for term, ids in ((previous, []), (changed, [document_id])):
        query.write_text(json.dumps({"full_text_search": {"query": term}}))
        result = lite_cli(
            binary, target.parent, "query", target, "--file", query, key=ring
        )
        hits = json.loads(result.stdout)["responses"][0]["hits"]["hits"]
        assert [hit["_id"] for hit in hits] == ids
    query.unlink()


def _direct_upgrade_binaries(tmp_path, monkeypatch, prefix, fault=None):
    candidate = tmp_path / "candidate"
    candidate.write_bytes(b"candidate")
    released = tmp_path / "released"
    released.write_bytes(b"released")
    pin = hashlib.sha256(released.read_bytes()).hexdigest()
    monkeypatch.setenv("ANTFLY_BIN", str(candidate))
    monkeypatch.setenv(f"{prefix}_BIN", str(released))
    monkeypatch.setenv(f"{prefix}_SHA256", "0" * 64 if fault == "digest" else pin)

    def probe(command, **kwargs):
        assert fault != "digest", "unpinned writer was executed"
        assert command == [str(released), "--version"]
        version = "0.3.11" if fault == "version" else "0.3.12"
        banner = f"antfly {version} (zig runtime)\n".encode()
        return subprocess.CompletedProcess(command, 0, banner)

    monkeypatch.setattr(subprocess, "run", probe)
    return released, candidate


@pytest.mark.parametrize(
    "fixture,prefix",
    [
        ("pinned_plaintext_writer", "ANTFLY_RELEASED_RAFT"),
        ("pinned_lake_plaintext_writer", "ANTFLY_RELEASED_LAKE"),
        ("pinned_lite_plaintext_writer", "ANTFLY_PRE_ENCRYPTION_LITE"),
    ],
)
@pytest.mark.parametrize("fault", ["digest", "version"])
def test_direct_upgrade_rejects_unqualified_writer(
    request, tmp_path, monkeypatch, fixture, prefix, fault
):
    _direct_upgrade_binaries(tmp_path, monkeypatch, prefix, fault)
    error = "pinned SHA-256" if fault == "digest" else r"Antfly v0\.3\.12"
    with pytest.raises(ValueError, match=error):
        request.getfixturevalue(fixture)


@pytest.mark.parametrize(
    "change,expected",
    [
        ("unchanged", None),
        ("candidate", "antfly"),
        ("candidate-link", "antfly"),
        ("released", "released"),
        ("both", "released"),
    ],
)
def test_direct_upgrade_rechecks_both_binaries(tmp_path, monkeypatch, change, expected):
    prefix = "ANTFLY_RELEASED_RAFT"
    released, candidate = _direct_upgrade_binaries(tmp_path, monkeypatch, prefix)
    if change == "candidate-link":
        link = tmp_path / "current"
        link.symlink_to(candidate)
        monkeypatch.setenv("ANTFLY_BIN", str(link))
    result = (
        pytest.raises(
            ValueError, match=f"executable changed during qualification: {expected}$"
        )
        if expected
        else nullcontext()
    )
    with result, contextmanager(_pinned_plaintext_writer)(prefix) as writer:
        assert writer == str(released)
        if change in ("candidate", "both"):
            candidate.write_bytes(b"different")
        if change == "candidate-link":
            link.unlink()
            link.symlink_to(released)
        if change in ("released", "both"):
            # Replacing the writer with identical bytes still changes its generation.
            replacement = tmp_path / "replacement"
            replacement.write_bytes(released.read_bytes())
            replacement.replace(released)


@pytest.mark.e2e_resource("antfly_process")
def test_released_lite_export_to_pinned_encrypted_file(
    request, monkeypatch, pinned_lite_plaintext_writer
):
    writer = pinned_lite_plaintext_writer
    reader = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_disk("released-lite") as (volume, offline):
        monkeypatch.setenv("TMPDIR", str(volume))
        source = volume / "legacy.aflite"
        retained = volume / "retained.afb"
        previous = volume / "previous.afb"
        batch = volume / "writes.json"
        destination = volume / "destination"
        destination.mkdir()
        target = destination / "service.aflite"
        ring = keyring(volume / "file.json", "destination")
        marker = "releaseproof" + secrets.token_hex(24)
        changed = "successor" + secrets.token_hex(24)

        def old(*args):
            return lite_cli(writer, volume, *args)

        def new(*args, check=True):
            return lite_cli(reader, volume, *args, key=ring, check=check)

        old("init", source)
        old("export", source, "--out", previous)
        batch.write_text(json.dumps({"inserts": {"record": {"body": marker}}}))
        old("batch", source, "--file", batch)
        old("export", source, "--out", retained)
        pin = hashlib.sha256(retained.read_bytes()).hexdigest()
        batch.unlink()
        source.unlink()
        new("init", target)
        before = hashlib.sha256(target.read_bytes()).digest()
        with offline():
            assert not volume.is_mount()
        source_pin = hashlib.sha256(retained.read_bytes()).hexdigest()
        assert source_pin == pin
        # An independently valid export from the same writer is still the
        # wrong generation. Keep the initialized encrypted destination intact.
        rejected = new(
            "import", target, "--from", previous, "--source-sha256", pin, check=False
        )
        assert rejected.returncode != 0 and b"SourceFileChanged" in rejected.stderr
        assert hashlib.sha256(target.read_bytes()).digest() == before
        new("import", target, "--from", retained, "--source-sha256", pin)
        assert hashlib.sha256(retained.read_bytes()).hexdigest() == pin
        previous.unlink()
        retained.unlink()
        assert not list(destination.glob(".antfly-lite-restore-*"))
        assert lite_cli(reader, volume, "status", target, check=False).returncode

        def read_back(expected):
            row = json.loads(
                new("lookup", target, "--readonly", "--key", "record").stdout
            )
            assert row["_source"] == {"body": expected}
            query = volume / "query.json"
            query.write_text(json.dumps({"full_text_search": {"query": expected}}))
            result = json.loads(new("query", target, "--file", query).stdout)
            assert result["responses"][0]["hits"]["hits"][0]["_id"] == "record"
            query.unlink()
            new("check", target)

        read_back(marker)
        _update_restored_lite_document(reader, target, ring, "record", changed)
        updated_pin = hashlib.sha256(target.read_bytes()).hexdigest()
        with offline():
            assert not volume.is_mount()
        destination_pin = hashlib.sha256(target.read_bytes()).hexdigest()
        assert destination_pin == updated_pin
        read_back(changed)
        _check_restored_terms(reader, target, ring, "record", marker, changed)
        for path in destination.rglob("*"):
            if path.is_file():
                raw = path.read_bytes()
                assert marker.encode() not in raw and changed.encode() not in raw
    record_volume_evidence(request, archive_remount=True)
    request.node.user_properties.append(
        (
            "released_lite_remounts",
            json.dumps(
                {"source_sha256": source_pin, "destination_sha256": destination_pin}
            ),
        )
    )


@pytest.mark.e2e_resource("antfly_process")
def test_pinned_multiframe_backup_rotation(monkeypatch):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    with encrypted_disk("archive-pin") as (volume, offline):
        monkeypatch.setenv("TMPDIR", str(volume))
        writer = keyring(volume / "writer.json", "writer")
        wrapper = keyring(volume / "wrapper.json", "wrapper")
        recovery = keyring(volume / "recovery.json", "recovery")
        destination = keyring(volume / "destination.json", "destination")
        source = volume / "source.aflite"
        plain = volume / "plain.afb"
        sealed = volume / "sealed.afe"
        wrapped = volume / "wrapped.afe"
        rotated = volume / "rotated.afe"
        target = volume / "target.aflite"
        batch = volume / "input.json"
        records = {str(i): {"payload": secrets.token_hex(16384)} for i in range(48)}
        batch.write_text(json.dumps({"inserts": records}))
        lite_cli(binary, volume, "init", source)
        lite_cli(binary, volume, "batch", source, "--file", batch)
        lite_cli(binary, volume, "backup", source, "--out", plain)
        assert plain.stat().st_size > 2 * 256 * 1024
        source.unlink()
        batch.unlink()

        def digest(path):
            with path.open("rb") as stream:
                return hashlib.file_digest(stream, "sha256").hexdigest()

        def transform(op, path, output, ring, pin, *options, check=True):
            return subprocess.run(
                [
                    binary,
                    "backup",
                    op,
                    "--input",
                    path,
                    "--out",
                    output,
                    "--keyring",
                    ring,
                    "--source-sha256",
                    pin,
                    *options,
                ],
                cwd=volume,
                capture_output=True,
                timeout=90,
                check=check,
            )

        transform("encrypt", plain, sealed, writer, digest(plain))
        plain.unlink()
        original = digest(sealed)
        transform("rewrap", sealed, wrapped, writer, original, "--new-keyring", wrapper)
        sealed.unlink()
        writer.unlink()
        # The same authenticated frames under a new wrapper are a different file.
        result = transform(
            "rekey",
            wrapped,
            rotated,
            wrapper,
            original,
            "--new-keyring",
            recovery,
            check=False,
        )
        assert result.returncode and b"BackupArtifactIntegrityMismatch" in result.stderr
        assert not rotated.exists() and not list(volume.glob("*.partial-*"))
        transform(
            "rekey",
            wrapped,
            rotated,
            wrapper,
            digest(wrapped),
            "--new-keyring",
            recovery,
        )
        wrapped.unlink()
        wrapper.unlink()
        retained = digest(rotated)
        with offline():
            assert not volume.is_mount()
        lite_cli(
            binary,
            volume,
            "restore",
            rotated,
            "--keyring",
            recovery,
            "--source-sha256",
            retained,
            "--out",
            target,
            key=destination,
        )
        rotated.unlink()
        recovery.unlink()
        lite_cli(binary, volume, "check", target, key=destination)
        for key in records:
            result = lite_cli(
                binary,
                volume,
                "lookup",
                target,
                "--key",
                key,
                "--readonly",
                key=destination,
            )
            assert json.loads(result.stdout)["_source"] == records[key]


@pytest.mark.e2e_resource("antfly_process")
def test_backup_cipher_policy_preserves_historical_recovery(tmp_path, monkeypatch):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    old_key = keyring(tmp_path / "historical.json", "historical")
    new_key = keyring(tmp_path / "successor.json", "successor")
    file_key = keyring(tmp_path / "database.json", "database")
    db = tmp_path / "data.aflite"
    historical = tmp_path / "historical.afe"
    current = tmp_path / "current.afe"
    migrated = tmp_path / "migrated.afe"
    rejected = tmp_path / "rejected.afe"
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"inserts": {"record": {"value": 9}}}))

    def cli(*args, check=True):
        return subprocess.run(
            [binary, *map(str, args)],
            cwd=tmp_path,
            capture_output=True,
            timeout=45,
            check=check,
        )

    def cipher(path, keys):
        return json.loads(
            cli("backup", "verify", "--input", path, "--keyring", keys).stdout
        )["cipher"]

    monkeypatch.delenv("ANTFLY_BACKUP_WRITE_CIPHER", raising=False)
    lite = ("lite", "--file-keyring", file_key)
    cli(*lite, "init", db)
    cli(*lite, "batch", db, "--file", batch)
    cli(*lite, "backup", db, "--out", historical, "--keyring", old_key)
    historical_digest = hashlib.sha256(historical.read_bytes()).hexdigest()

    monkeypatch.setenv("ANTFLY_BACKUP_WRITE_CIPHER", "aes256-gcm")
    failed = cli(
        *lite,
        "backup",
        db,
        "--out",
        rejected,
        "--keyring",
        new_key,
        "--cipher",
        "unsupported",
        check=False,
    )
    assert failed.returncode != 0, failed.stdout
    assert not rejected.exists()

    cli(*lite, "backup", db, "--out", current, "--keyring", new_key)
    cli(
        "backup",
        "rekey",
        "--input",
        historical,
        "--out",
        migrated,
        "--keyring",
        old_key,
        "--new-keyring",
        new_key,
        "--cipher",
        "aes256-gcm",
    )
    assert cipher(current, new_key) == cipher(migrated, new_key) == "aes256-gcm"
    assert cipher(historical, old_key) == "aes256-gcm"
    restored = tmp_path / "restored.aflite"
    cli(*lite, "restore", historical, "--out", restored, "--keyring", old_key)
    row = json.loads(cli(*lite, "lookup", restored, "--key", "record").stdout)
    assert row["_source"]["value"] == 9
    assert hashlib.sha256(historical.read_bytes()).hexdigest() == historical_digest

    monkeypatch.setenv("ANTFLY_BACKUP_WRITE_CIPHER", "unrecognized")
    assert (
        cli(
            *lite, "backup", db, "--out", rejected, "--keyring", new_key, check=False
        ).returncode
        != 0
    )
    assert not rejected.exists()

    monkeypatch.setenv("ANTFLY_BACKUP_WRITE_CIPHER", "aes256-gcm")
    assert cli(
        "backup", "verify", "--input", migrated, "--keyring", old_key, check=False
    ).returncode
    for retired in (db, file_key, historical, old_key, current, restored):
        retired.unlink()

    # An archive rotated to the new key must recover independently of
    # the source database and all of its credentials.
    recovery_file_key = keyring(tmp_path / "recovered-file.json", "recovered-file")
    recovery_lite = ("lite", "--file-keyring", recovery_file_key)
    recovered = tmp_path / "recovered.aflite"
    data = migrated.read_bytes()
    damaged = tmp_path / "damaged.afe"
    damaged.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    assert cli(
        *recovery_lite,
        "restore",
        damaged,
        "--out",
        recovered,
        "--keyring",
        new_key,
        check=False,
    ).returncode
    assert not recovered.exists()
    assert not list(tmp_path.glob(".antfly-lite-restore-*"))
    cli(*recovery_lite, "restore", migrated, "--out", recovered, "--keyring", new_key)
    assert not list(tmp_path.glob(".antfly-lite-restore-*"))
    migrated.unlink()
    new_key.unlink()
    row = json.loads(cli(*recovery_lite, "lookup", recovered, "--key", "record").stdout)
    assert row["_source"]["value"] == 9


@pytest.mark.e2e_resource("antfly_process")
def test_lite_requires_aes_and_rekeys_under_new_key(tmp_path, monkeypatch):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    old_key = keyring(tmp_path / "old.json", "old")
    new_key = keyring(tmp_path / "new.json", "new")
    source = tmp_path / "source.aflite"
    current = tmp_path / "current.aflite"
    rekeyed = tmp_path / "rekeyed.aflite"
    rejected = tmp_path / "rejected.aflite"
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"inserts": {"record": {"value": 9}}}))

    def cli(*args, key=old_key, check=True):
        return lite_cli(binary, tmp_path, *args, key=key, check=check)

    def file_cipher(path, keys):
        checked = subprocess.run(
            [
                binary,
                "backup",
                "inspect",
                "--input",
                path,
                "--file-keyring",
                keys,
                "--staging-dir",
                tmp_path,
            ],
            cwd=tmp_path,
            capture_output=True,
            check=True,
            timeout=45,
        )
        return json.loads(checked.stdout)["source"]["file_protection"]["cipher"]

    monkeypatch.delenv("ANTFLY_LITE_WRITE_CIPHER", raising=False)
    cli("init", source)
    cli("batch", source, "--file", batch)
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    assert file_cipher(source, old_key) == "aes256-gcm"
    assert cli("init", rejected, "--cipher", "unknown", check=False).returncode != 0
    assert not rejected.exists()
    monkeypatch.setenv("ANTFLY_LITE_WRITE_CIPHER", "unknown")

    for args in (
        ("init", rejected),
        ("batch", source, "--file", batch),
        ("snapshot", source, "--out", rejected),
        ("rewrap", source, "--out", rejected, "--new-keyring", new_key),
        ("rekey", source, "--out", rejected, "--new-keyring", new_key),
    ):
        assert cli(*args, check=False).returncode != 0
        assert not rejected.exists()
    assert hashlib.sha256(source.read_bytes()).hexdigest() == digest
    monkeypatch.setenv("ANTFLY_LITE_WRITE_CIPHER", "aes256-gcm")
    assert (
        json.loads(cli("lookup", source, "--key", "record").stdout)["_source"]["value"]
        == 9
    )

    cli("init", current, key=new_key)
    cli(
        "rekey",
        source,
        "--out",
        rekeyed,
        "--new-keyring",
        new_key,
        "--cipher",
        "aes256-gcm",
    )
    assert (
        file_cipher(current, new_key) == file_cipher(rekeyed, new_key) == "aes256-gcm"
    )
    assert (
        json.loads(cli("lookup", rekeyed, "--key", "record", key=new_key).stdout)[
            "_source"
        ]["value"]
        == 9
    )
    cli("batch", rekeyed, "--file", batch, key=new_key)


@pytest.mark.e2e_resource("antfly_process")
def test_lite_retirement_tracks_page_and_rewrapped_envelope_ciphers(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("ANTFLY_LITE_WRITE_CIPHER", raising=False)
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    writer = keyring(tmp_path / "writer.json", "writer")
    recovery = keyring(tmp_path / "recovery.json", "recovery")
    ring = json.loads(recovery.read_text())
    ring["keys"][0]["cipher"] = "aes256-gcm"
    recovery.write_text(json.dumps(ring))
    original = tmp_path / "original.aflite"
    retained = tmp_path / "retained.aflite"
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"inserts": {"row": {"value": 9}}}))
    lite_cli(binary, tmp_path, "init", original, "--cipher", "aes256-gcm", key=writer)
    lite_cli(binary, tmp_path, "batch", original, "--file", batch, key=writer)
    lite_cli(
        binary,
        tmp_path,
        "rewrap",
        original,
        "--out",
        retained,
        "--new-keyring",
        recovery,
        key=writer,
    )
    writer.unlink()
    original.unlink()
    row = lite_cli(binary, tmp_path, "lookup", retained, "--key", "row", key=recovery)
    assert json.loads(row.stdout)["_source"]["value"] == 9
    check_cipher_retirement(binary, tmp_path, retained, recovery, "aflite")


@pytest.mark.e2e_resource("antfly_process")
def test_afe_retirement_tracks_payload_and_rewrapped_envelope_ciphers(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("ANTFLY_BACKUP_WRITE_CIPHER", raising=False)
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    writer = keyring(tmp_path / "writer.json", "writer")
    recovery = keyring(tmp_path / "recovery.json", "recovery")
    ring = json.loads(recovery.read_text())
    ring["keys"][0]["cipher"] = "aes256-gcm"
    recovery.write_text(json.dumps(ring))
    file_key = keyring(tmp_path / "database.json", "database")
    db = tmp_path / "source.aflite"
    original = tmp_path / "original.afe"
    retained = tmp_path / "retained.afe"
    restored = tmp_path / "restored.aflite"
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"inserts": {"row": {"value": 9}}}))

    def cli(*args):
        return subprocess.run(
            [binary, *map(str, args)],
            cwd=tmp_path,
            capture_output=True,
            timeout=45,
            check=True,
        ).stdout

    lite = ("lite", "--file-keyring", file_key)
    cli(*lite, "init", db)
    cli(*lite, "batch", db, "--file", batch)
    cli(
        *lite,
        "backup",
        db,
        "--out",
        original,
        "--keyring",
        writer,
        "--cipher",
        "aes256-gcm",
    )
    before = json.loads(
        cli("backup", "verify", "--input", original, "--keyring", writer)
    )
    cli(
        "backup",
        "rewrap",
        "--input",
        original,
        "--out",
        retained,
        "--keyring",
        writer,
        "--new-keyring",
        recovery,
    )
    writer.unlink()
    original.unlink()
    after = json.loads(
        cli("backup", "verify", "--input", retained, "--keyring", recovery)
    )
    assert before["stream_id"] == after["stream_id"]
    assert before["cipher"] == before["envelope_cipher"] == after["cipher"]
    assert after["envelope_cipher"] == "aes256-gcm"
    cli(*lite, "restore", retained, "--out", restored, "--keyring", recovery)
    row = json.loads(cli(*lite, "lookup", restored, "--key", "row"))
    assert row["_source"]["value"] == 9
    check_cipher_retirement(binary, tmp_path, retained, recovery, "afe")


def check_cipher_retirement(binary, tmp_path, retained, recovery, fmt):
    inventory = tmp_path / "retention.json"
    with retained.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    inventory.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "retained",
                        "path": retained.name,
                        "format": fmt,
                        "sha256": digest,
                    }
                ],
            }
        )
    )
    audit = (
        Path(__file__).resolve().parents[3] / "scripts/verify_retained_backup_keys.py"
    )
    suite = "aes256-gcm"
    checked = subprocess.run(
        [
            sys.executable,
            audit,
            inventory,
            "--antfly",
            binary,
            "--file-keyring" if fmt == "aflite" else "--archive-keyring",
            recovery,
            "--staging-dir",
            tmp_path,
            "--retiring-archive-cipher",
            suite,
        ],
        capture_output=True,
        timeout=60,
    )
    assert checked.returncode == 1, (checked.stdout, checked.stderr)
    (entry,) = json.loads(checked.stdout)["copies"]
    assert entry["status"] == "uses_retiring_archive_cipher"
    assert entry["matched_archive_ciphers"] == [suite]
    assert entry["archive_cipher"] == "aes256-gcm"
    assert entry["envelope_cipher"] == "aes256-gcm"
    assert entry["wrapping_key_id"] == "recovery"


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_QUALIFY_AWS_KMS") != "1",
    reason="requires three dedicated AWS KMS keys",
)
def test_aws_kms_lite_cli_cold_recovery(tmp_path):
    keys = []
    arns = set()
    for name in ("writer", "archive", "recovery"):
        arn = os.environ[f"ANTFLY_TEST_KMS_{name.upper()}_ARN"]
        arns.add(arn)
        path = tmp_path / f"{name}.json"
        entry = {"id": arn, "aws_kms": {}}
        if name != "writer":
            entry["cipher"] = "aes256-gcm"
        path.write_text(json.dumps({"active": arn, "keys": [entry]}))
        keys.append(path)
    assert len(arns) == 3
    profiles = [
        os.environ[f"ANTFLY_TEST_KMS_{role}_PROFILE"] for role in ("WRITER", "RECOVERY")
    ]
    assert profiles[0] != profiles[1]
    # Each child resolves the named profile. Ambient workload credentials
    # would otherwise take precedence or allow a fallback to the host role.
    base_env = os.environ.copy()
    for name in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_ARN",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    ):
        base_env.pop(name, None)
    writer_env, recovery_env = [
        {**base_env, "AWS_PROFILE": profile, "AWS_EC2_METADATA_DISABLED": "true"}
        for profile in profiles
    ]
    check_lite_cli_cold_recovery(
        tmp_path, *keys, writer_env=writer_env, recovery_env=recovery_env
    )


def check_lite_cli_cold_recovery(
    tmp_path, writer, archive_key, recovery, *, writer_env=None, recovery_env=None
):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    db = tmp_path / "patients.aflite"
    snapshot = tmp_path / "physical.aflite"
    archive = tmp_path / "logical.afe"
    restored = tmp_path / "recovered.aflite"
    marker = secrets.token_hex(32)
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"inserts": {"record": {"value": marker}}}))

    phase_env = writer_env

    def cli(*args, check=True, env=None):
        return subprocess.run(
            [binary, *map(str, args)],
            cwd=tmp_path,
            env=phase_env if env is None else env,
            capture_output=True,
            timeout=90,
            check=check,
        )

    source = ("lite", "--file-keyring", writer)
    cli(*source, "init", db)
    cli(*source, "batch", db, "--file", batch)
    cli(*source, "snapshot", db, "--out", snapshot)
    cli(*source, "backup", db, "--out", archive, "--keyring", archive_key)

    def verify_archive(path, keys, env=None):
        report = json.loads(
            cli(
                "--no-agent",
                "backup",
                "verify",
                "--input",
                path,
                "--keyring",
                keys,
                env=env,
            ).stdout
        )
        assert report["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
        assert report["size_bytes"] == path.stat().st_size
        assert report["payload_bytes"] > 0
        return report

    before = verify_archive(archive, archive_key)
    assert before["wrapping_key_id"] == json.loads(archive_key.read_text())["active"]
    for action in ("rewrap", "rekey"):
        output = tmp_path / f"{action}.afe"
        cli(
            "--no-agent",
            "backup",
            action,
            "--input",
            archive,
            "--out",
            output,
            "--keyring",
            archive_key,
            "--new-keyring",
            recovery,
        )
        after = verify_archive(output, recovery, env=recovery_env)
        assert after["wrapping_key_id"] == json.loads(recovery.read_text())["active"]
        assert (after["stream_id"] == before["stream_id"]) == (action == "rewrap")
        assert after["sha256"] != before["sha256"]
    damaged = tmp_path / "trailing.afe"
    damaged.write_bytes(archive.read_bytes() + b"X")
    for invalid, keys in ((damaged, archive_key), (archive, recovery)):
        failed = cli(
            "--no-agent",
            "backup",
            "verify",
            "--input",
            invalid,
            "--keyring",
            keys,
            check=False,
        )
        assert failed.returncode != 0
        assert b"wrapping_key_id" not in failed.stdout
    for artifact in (db, snapshot, archive):
        assert marker.encode() not in artifact.read_bytes()

    def inspect_physical(path, keys=None, env=None):
        args = [
            "--no-agent",
            "backup",
            "inspect",
            "--input",
            path,
            "--staging-dir",
            scratch,
        ]
        if keys is not None:
            args.extend(("--file-keyring", keys))
        return json.loads(cli(*args, env=env).stdout)

    def check_physical(path, keys, env=None):
        report = inspect_physical(path, keys, env)
        assert report["completeness"]["scan_complete"]
        assert report["inventory"]["documents"] == 1
        source = report["source"]
        with path.open("rb") as ciphertext:
            assert (
                source["sha256"]
                == hashlib.file_digest(ciphertext, "sha256").hexdigest()
            )
            ciphertext.seek(8)
            assert source["file_protection"]["file_id"] == ciphertext.read(16).hex()
        assert (
            source["file_protection"]["wrapping_key_id"]
            == json.loads(keys.read_text())["active"]
        )
        assert source["file_protection"]["cipher"] == "aes256-gcm"
        return source

    initial = check_physical(snapshot, writer)
    # The wrapping provider still accepts this envelope. A changed protected
    # header tag must prevent publication of either identity or digest.
    tampered = tmp_path / "damaged-header.aflite"
    shutil.copyfile(snapshot, tampered)
    with tampered.open("r+b") as file:
        file.seek(4095)
        corrupted = file.read(1)[0] ^ 1
        file.seek(4095)
        file.write(bytes([corrupted]))
    invalid = inspect_physical(tampered, writer)
    assert not invalid["completeness"]["scan_complete"]
    assert invalid["source"]["file_protection"] is None
    assert invalid["source"]["sha256"] is None

    rotated_files = [tmp_path / "rewrapped.aflite", tmp_path / "rekeyed.aflite"]
    for mode, output in zip(("rewrap", "rekey"), rotated_files, strict=True):
        failed = cli(
            *source,
            mode,
            db,
            "--out",
            output,
            "--new-keyring",
            tmp_path / "unavailable-keyring",
            check=False,
        )
        assert failed.returncode and not output.exists()
        cli(*source, mode, db, "--out", output, "--new-keyring", recovery)
        assert cli(*source, "status", output, check=False).returncode
        rotated = check_physical(output, recovery, env=recovery_env)
        assert rotated["sha256"] != initial["sha256"]
        assert (
            rotated["file_protection"]["file_id"]
            == initial["file_protection"]["file_id"]
        ) == (mode == "rewrap")
    if recovery_env is not None:
        # The keyring and a valid physical snapshot are both still present.
        # The recovery role must be denied decryption under the writer ARN.
        assert cli(
            *source, "status", snapshot, env=recovery_env, check=False
        ).returncode
        phase_env = recovery_env
    writer.unlink()
    db.unlink()
    batch.unlink()
    locked = inspect_physical(snapshot)
    assert locked["completeness"]["failure_code"] == "file_key_required"
    assert locked["source"]["file_protection"] is None
    assert locked["source"]["sha256"] is None
    assert not locked["completeness"]["scan_complete"]
    assert cli(
        "lite", "--file-keyring", recovery, "status", snapshot, check=False
    ).returncode
    target = ("lite", "--file-keyring", recovery)
    cli(
        *target,
        "restore",
        archive,
        "--out",
        restored,
        "--keyring",
        archive_key,
        "--staging-dir",
        scratch,
    )
    archive_key.unlink()
    archive.unlink()
    assert list(scratch.iterdir()) == []
    assert marker.encode() not in restored.read_bytes()
    assert cli("lite", "status", restored, check=False).returncode
    for recovered in (restored, *rotated_files):
        row = json.loads(cli(*target, "lookup", recovered, "--key", "record").stdout)
        assert row["_source"]["value"] == marker


def lite_cli(binary, cwd, *args, key=None, check=True):
    options = ("--file-keyring", str(key)) if key is not None else ()
    return subprocess.run(
        [binary, "lite", *options, *map(str, args)],
        cwd=cwd,
        capture_output=True,
        timeout=90,
        check=check,
    )


@pytest.mark.e2e_resource("antfly_process")
def test_encrypted_lite_deferred_index_build_survives_reopen(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    key = keyring(tmp_path / "keyring.json", "writer")
    storage = tmp_path / "storage"
    storage.mkdir()
    db = storage / "database.aflite"
    batch = tmp_path / "writes.json"
    config = tmp_path / "index.json"
    query = tmp_path / "query.json"
    marker = "deferredproof" + secrets.token_hex(12)
    batch.write_text(
        json.dumps(
            {"inserts": {"wanted": {"body": marker}, "other": {"body": "unrelated"}}}
        )
    )
    config.write_text(
        json.dumps({"name": "late_text", "kind": "full_text", "config_json": "{}"})
    )

    def query_term(term):
        query.write_text(
            json.dumps(
                {
                    "full_text_index": "late_text",
                    "full_text_search": {"match": {"field": "body", "text": term}},
                    "limit": 4,
                }
            )
        )

    query_term(marker)
    lite_cli(binary, tmp_path, "init", db, "--cipher", "aes256-gcm", key=key)
    lite_cli(
        binary, tmp_path, "index", "drop", db, "--index", "full_text_index_v0", key=key
    )
    lite_cli(binary, tmp_path, "batch", db, "--file", batch, key=key)
    admitted = lite_cli(
        binary, tmp_path, "index", "create", db, "--file", config, "--deferred", key=key
    )
    assert json.loads(admitted.stdout) == {
        "created": True,
        "name": "late_text",
        "pending": True,
    }
    for file in storage.rglob("*"):
        if file.is_file():
            assert marker.encode() not in file.read_bytes(), file

    pending = lite_cli(
        binary, tmp_path, "query", db, "--file", query, key=key, check=False
    )
    if pending.returncode:
        assert b"IndexRebuilding" in pending.stderr
    else:
        # The maintenance owner may publish the small build before this read.
        hits = json.loads(pending.stdout)["responses"][0]["hits"]["hits"]
        assert [hit["_id"] for hit in hits] == ["wanted"]

    # Replay a write made after admission when the build is still pending.
    batch.write_text(json.dumps({"inserts": {"late": {"body": marker}}}))
    lite_cli(binary, tmp_path, "batch", db, "--file", batch, key=key)
    lite_cli(binary, tmp_path, "run-until-idle", db, key=key)
    restored_query = lite_cli(binary, tmp_path, "query", db, "--file", query, key=key)
    hits = json.loads(restored_query.stdout)["responses"][0]["hits"]["hits"]
    assert {hit["_id"] for hit in hits} == {"wanted", "late"}
    assert (
        lite_cli(binary, tmp_path, "query", db, "--file", query, check=False).returncode
        != 0
    )
    # Retain a published generation, then reuse the same index name after
    # changing its input. Each cold query must resolve its own postings.
    retained = storage / "retained.aflite"
    lite_cli(binary, tmp_path, "snapshot", db, "--out", retained, key=key)
    lite_cli(binary, tmp_path, "index", "drop", db, "--index", "late_text", key=key)
    replacement = "replacementproof" + secrets.token_hex(12)
    batch.write_text(json.dumps({"inserts": {"wanted": {"body": replacement}}}))
    lite_cli(binary, tmp_path, "batch", db, "--file", batch, key=key)
    lite_cli(
        binary, tmp_path, "index", "create", db, "--file", config, "--deferred", key=key
    )
    lite_cli(binary, tmp_path, "run-until-idle", db, key=key)
    lite_cli(binary, tmp_path, "compact", db, key=key)

    def matched_ids(path):
        result = lite_cli(binary, tmp_path, "query", path, "--file", query, key=key)
        hits = json.loads(result.stdout)["responses"][0]["hits"]["hits"]
        return sorted(hit["_id"] for hit in hits)

    wrong = keyring(tmp_path / "wrong.json", "writer")
    for path in (db, retained):
        rejected = lite_cli(
            binary, tmp_path, "query", path, "--file", query, key=wrong, check=False
        )
        assert rejected.returncode != 0
        lite_cli(binary, tmp_path, "check", path, key=key)
    assert matched_ids(db) == ["late"]
    assert matched_ids(retained) == ["late", "wanted"]
    query_term(replacement)
    assert matched_ids(db) == ["wanted"]
    assert matched_ids(retained) == []
    for file in storage.rglob("*"):
        if file.is_file():
            contents = file.read_bytes()
            for term in (marker, replacement):
                assert term.encode() not in contents, file


@pytest.mark.e2e_resource("antfly_process")
def test_pre_encryption_lite_writer_preserves_protected_generation(
    request, pinned_lite_plaintext_writer
):
    mounted = os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1"
    tmp_path = request.getfixturevalue(
        "encrypted_owner_workspace" if mounted else "tmp_path"
    )
    current = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    legacy = pinned_lite_plaintext_writer
    plain = tmp_path / "ordinary.aflite"
    db = tmp_path / "protected.aflite"
    key = keyring(tmp_path / "keyring.json", "writer")
    batch = tmp_path / "write.json"
    batch.write_text(json.dumps({"inserts": {"row": {"value": "before handoff"}}}))

    lite_cli(legacy, tmp_path, "init", plain)
    lite_cli(legacy, tmp_path, "batch", plain, "--file", batch)
    assert (
        json.loads(lite_cli(legacy, tmp_path, "lookup", plain, "--key", "row").stdout)[
            "_source"
        ]["value"]
        == "before handoff"
    )
    lite_cli(current, tmp_path, "init", db, key=key)
    lite_cli(current, tmp_path, "batch", db, "--file", batch, key=key)
    original = hashlib.sha256(db.read_bytes()).digest()
    batch.write_text(json.dumps({"inserts": {"row": {"value": "unexpected write"}}}))
    for args in (
        ("lookup", db, "--key", "row"),
        ("batch", db, "--file", batch),
        ("compact", db),
    ):
        assert lite_cli(legacy, tmp_path, *args, check=False).returncode
        assert hashlib.sha256(db.read_bytes()).digest() == original
    lite_cli(current, tmp_path, "check", db, key=key)
    recovered = lite_cli(current, tmp_path, "lookup", db, "--key", "row", key=key)
    assert json.loads(recovered.stdout)["_source"]["value"] == "before handoff"
    if mounted:
        record_volume_evidence(request)


def recovery_server_binary(cli_binary):
    return resolve_binary_path(os.environ.get("ANTFLY_RECOVERY_SERVER_BIN", cli_binary))


def recovery_cli(binary):
    env = {
        **os.environ,
        "ANTFLY_USERNAME": "admin",
        "ANTFLY_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
    }
    env.pop("ANTFLY_TOKEN", None)

    def cli(workdir, *args, check=True, timeout=90):
        result = subprocess.run(
            [binary, "--no-agent", *map(str, args)],
            env={**env, "TMPDIR": str(workdir)},
            check=False,
            cwd=workdir,
            capture_output=True,
            timeout=timeout,
        )
        if check and result.returncode:
            pytest.fail(
                f"antfly {args[0]} exited {result.returncode}\n"
                + result.stderr.decode(errors="replace")[-3000:]
            )
        return result

    return cli


def test_native_unlogged_export_only_packs_the_definition(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    cli = recovery_cli(binary)
    repo = tmp_path / "repository"
    repo.mkdir()
    manifest = {
        "format_version": 3,
        "format": "native",
        "content_policy": "schema_only",
        "persistence_kind": "unlogged",
        "backup_id": "daily",
        "table_name": "events",
        "table_id": 9,
        "description": "",
        "schema_json": "{}",
        "read_schema_json": "",
        "indexes_json": "{}",
        "replication_sources_json": "[]",
        "shards": [{"group_id": 9, "start_key": "", "snapshot_path": ""}],
    }
    (repo / "daily-metadata.json").write_text(json.dumps(manifest))
    with (repo / "unrelated").open("wb") as other:
        other.truncate(4 * 1024 * 1024)
    key = keyring(tmp_path / "key.json", "recovery")
    archive = tmp_path / "daily.afe"
    cli(
        tmp_path,
        "backup",
        "--export-existing",
        "--backup-id",
        "daily",
        "--location",
        repo.as_uri(),
        "--out",
        archive,
        "--keyring",
        key,
    )
    assert archive.stat().st_size < 64 * 1024
    result = cli(
        tmp_path,
        "backup",
        "inspect",
        "--input",
        archive,
        "--keyring",
        key,
        "--staging-dir",
        archive,
    )
    report = json.loads(result.stdout)
    assert report["completeness"]["scan_complete"]
    assert report["inventory"]["documents"] == 0
    assert report["inventory"]["shards"] == 0


def test_native_afe_inspects_logical_shard_without_extracting_the_bundle(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    cli = recovery_cli(binary)
    repo = tmp_path / "repository"
    shard_path = "daily/groups/9"
    shard = repo / shard_path
    shard.mkdir(parents=True)

    def u64(value):
        return value.to_bytes(8, "little")

    image = bytearray(b"AFSTKV02")
    for i in range(12):
        key = b"\x01" + f"row:{i:02}".encode() + b"\0\0\x10"
        value = json.dumps({"body": secrets.token_hex(12 * 1024)}).encode()
        image.extend(u64(len(key)) + u64(len(value)) + key + value)
    (shard / "store.bin").write_bytes(image)
    digest = hashlib.sha256(b"antfly-native-backup-tree-v1" + u64(1))
    digest.update(u64(len(b"store.bin")) + b"store.bin" + u64(len(image)))
    digest.update(image)
    digest.update(u64(len(image)))
    (repo / "daily-metadata.json").write_text(
        json.dumps(
            {
                "format_version": 2,
                "format": "native",
                "backup_id": "daily",
                "table_name": "events",
                "description": "",
                "schema_json": "{}",
                "read_schema_json": "",
                "indexes_json": "{}",
                "replication_sources_json": "[]",
                "shards": [
                    {
                        "group_id": 9,
                        "start_key": "",
                        "snapshot_path": shard_path,
                        "artifact_size_bytes": len(image),
                        "artifact_sha256": digest.hexdigest(),
                    }
                ],
            }
        )
    )
    key = keyring(tmp_path / "key.json", "recovery")
    archive = tmp_path / "legacy.afe"
    cli(
        tmp_path,
        "backup",
        "--export-existing",
        "--backup-id",
        "daily",
        "--location",
        repo.as_uri(),
        "--out",
        archive,
        "--keyring",
        key,
    )
    shutil.rmtree(repo)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    result = cli(
        tmp_path,
        "backup",
        "inspect",
        "--input",
        archive,
        "--keyring",
        key,
        "--staging-dir",
        scratch,
        # Enough for the logical import. Extracting the outer bundle would
        # also charge the file inventory and the included blob stream.
        "--max-expanded-bytes",
        len(image) * 5 // 2,
    )
    report = json.loads(result.stdout)
    assert report["completeness"]["scan_complete"], report
    assert report["inventory"]["documents"] == 12
    assert report["inventory"]["shards"] == 1
    assert not list(scratch.iterdir())


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.skipif(_volume_skip is not None, reason=_volume_skip or "")
@pytest.mark.parametrize(
    "backup_format", ["portable", "native", "lite-afb", "lite-afe"]
)
def test_server_pins_archive_before_upload(monkeypatch, backup_format):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    cli = recovery_cli(binary)
    with (
        encrypted_image("clear-archive") as volume,
        node_on_volume(volume, recovery_server_binary(binary), monkeypatch) as (
            node,
            repo,
        ),
    ):
        source = node.api_url + "/tables/patients"
        target = node.api_url + "/tables/recovered"
        original = repo / "source"
        original.mkdir()
        destination = repo / "destination"
        archive = volume / "export.afb"
        scratch = volume / "scratch"
        scratch.mkdir()
        common = ("--connection", "recovery", "--url", node.url)
        row = {"value": secrets.token_hex(24)}
        credentials = ()
        if backup_format.startswith("lite-"):
            if backup_format == "lite-afe":
                archive = volume / "export.afe"
                credentials = ("--keyring", keyring(volume / "archive.json", "lite"))
            db = volume / "root.aflite"
            batch = volume / "batch.json"
            batch.write_text(json.dumps({"inserts": {"r1": row}}))
            lite_cli(binary, volume, "init", db)
            lite_cli(binary, volume, "batch", db, "--file", batch)
            lite_cli(binary, volume, "backup", db, "--out", archive, *credentials)
            db.unlink()
            batch.unlink()
        else:
            requests.post(source, json={"indexes": {}}, timeout=30).raise_for_status()
            requests.post(
                source + "/batch",
                json={"inserts": {"r1": row}, "sync_level": "full_index"},
                timeout=30,
            ).raise_for_status()
            cli(
                volume,
                "backup",
                "--table",
                "patients",
                "--format",
                backup_format,
                "--backup-id",
                "export",
                "--location",
                original.as_uri(),
                "--out",
                archive,
                *common,
            )
            requests.delete(source, timeout=10).raise_for_status()
        with archive.open("rb") as stream:
            pin = hashlib.file_digest(stream, "sha256").hexdigest()
        shutil.rmtree(original)
        restore = (
            "restore",
            "--table",
            "recovered",
            "--input",
            archive,
            "--staging-dir",
            scratch,
            "--location",
            destination.as_uri(),
            "--wait",
            *credentials,
            *common,
        )
        for flags in (
            ("--source-sha256", "0" * 64),
            ("--source-sha256", pin, "--source-sha256", pin),
            ("--source-sha256", pin, "-i", archive),
            ("--source-sha256", pin[:-1]),
        ):
            rejected = cli(volume, *restore, *flags, check=False)
            assert rejected.returncode
            if flags[1] == "0" * 64:
                assert b"BackupArtifactIntegrityMismatch" in rejected.stderr, (
                    rejected.stderr
                )
            assert not destination.exists()
            assert not list(scratch.iterdir())
            assert requests.get(target, timeout=10).status_code == 404
        cli(volume, *restore, "--source-sha256", pin)
        assert not list(scratch.iterdir())
        archive.unlink()
        node.restart()
        recovered = requests.get(target + "/documents/r1", timeout=10)
        recovered.raise_for_status()
        assert recovered.json() == row


@pytest.mark.e2e_resource("antfly_process")
def test_server_recovers_encrypted_portable_table_without_scratch(
    tmp_path, monkeypatch
):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server_binary = recovery_server_binary(binary)
    monkeypatch.delenv("ANTFLY_BACKUP_WRITE_CIPHER", raising=False)
    cli = recovery_cli(binary)
    key = keyring(tmp_path / "recovery.json", "recovery")
    archive = tmp_path / "retained.afe"
    scratch = tmp_path / "scratch-unavailable"
    scratch.write_bytes(b"reserved")
    marker = secrets.token_hex(24)
    document = {"value": marker, "payload": secrets.token_hex(300 * 1024)}
    with node_on_volume(tmp_path, server_binary, monkeypatch) as (node, repo):
        source = node.api_url + "/tables/patients"
        requests.post(source, json={"indexes": {}}, timeout=30).raise_for_status()
        requests.post(
            source + "/batch",
            json={"inserts": {"r1": document}, "sync_level": "full_index"},
            timeout=30,
        ).raise_for_status()
        common = ["--connection", "recovery", "--url", node.url]
        source_repo = repo / "source"
        source_repo.mkdir()
        cli(
            tmp_path,
            "backup",
            "--table",
            "patients",
            "--format",
            "portable",
            "--backup-id",
            "source",
            "--location",
            source_repo.as_uri(),
            "--out",
            archive,
            "--keyring",
            key,
            *common,
        )
        verified = json.loads(
            cli(
                tmp_path, "backup", "verify", "--input", archive, "--keyring", key
            ).stdout
        )
        assert verified["cipher"] == "aes256-gcm"
        requests.delete(source, timeout=10).raise_for_status()
        assert requests.get(source, timeout=10).status_code == 404
        shutil.rmtree(source_repo)

        target_repo = repo / "recovered"
        restore = [
            "restore",
            "--table",
            "recovered",
            "--input",
            archive,
            "--staging-dir",
            scratch,
            "--location",
            target_repo.as_uri(),
            "--wait",
            *common,
        ]
        wrong = keyring(tmp_path / "wrong.json", "recovery")
        target = node.api_url + "/tables/recovered"

        def assert_unpublished(*key_args):
            assert cli(tmp_path, *restore, *key_args, check=False).returncode
            assert requests.get(target, timeout=10).status_code == 404
            assert not target_repo.exists()
            assert scratch.read_bytes() == b"reserved"

        assert_unpublished()
        assert_unpublished("--keyring", wrong)

        original = archive.read_bytes()
        assert marker.encode() not in original
        assert len(original) > 256 * 1024
        middle = len(original) // 2
        damaged_body = (
            original[:middle] + bytes([original[middle] ^ 1]) + original[middle + 1 :]
        )
        damaged_terminator = original[:-1] + bytes([original[-1] ^ 1])
        for invalid in (damaged_body, damaged_terminator, original[:-1]):
            archive.write_bytes(invalid)
            assert_unpublished("--keyring", key)

        assert not source_repo.exists()
        archive.write_bytes(original)
        assert_unpublished("--keyring", key, "--source-sha256", "0" * 64)
        cli(tmp_path, *restore, "--keyring", key, "--source-sha256", verified["sha256"])
        # The running table and its catalog must survive a cold server open
        # after the portable transport and its recovery key have been removed.
        key.unlink()
        archive.unlink()
        node.restart()
        row = requests.get(target + "/documents/r1", timeout=10)
        row.raise_for_status()
        assert row.json() == document
        assert scratch.read_bytes() == b"reserved"


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.skipif(_volume_skip is not None, reason=_volume_skip or "")
@pytest.mark.parametrize("backup_format", ["portable", "native"])
@pytest.mark.parametrize("rotation", ["rewrap", "rekey"])
def test_rotated_backup_on_replacement_volume(monkeypatch, backup_format, rotation):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server_binary = recovery_server_binary(binary)
    cli = recovery_cli(binary)
    marker = secrets.token_hex(24)
    with encrypted_image("backup") as backup, encrypted_image("identity") as identity:
        recovery_key = keyring(identity / "key.json", "recovery")
        retained = backup / "retained.afe"
        with (
            encrypted_image("source") as source,
            node_on_volume(source, server_binary, monkeypatch) as (node, repo),
        ):
            writer_key = keyring(source / "writer.json", "writer")
            url = node.api_url + "/tables/patients"
            requests.post(url, json={"indexes": {}}, timeout=30).raise_for_status()
            requests.post(
                url + "/batch",
                json={
                    "inserts": {"row1": {"value": marker}},
                    "sync_level": "full_index",
                },
                timeout=30,
            ).raise_for_status()
            original = source / "original.afe"
            cli(
                source,
                "backup",
                "--table",
                "patients",
                "--format",
                backup_format,
                "--backup-id",
                "cold",
                "--connection",
                "recovery",
                "--location",
                repo.as_uri(),
                "--url",
                node.url,
                "--out",
                original,
                "--keyring",
                writer_key,
            )
            original_evidence = json.loads(
                cli(
                    source,
                    "backup",
                    "verify",
                    "--input",
                    original,
                    "--keyring",
                    writer_key,
                ).stdout
            )
            assert original_evidence["wrapping_key_id"] == "writer"
            cli(
                source,
                "backup",
                rotation,
                "--input",
                original,
                "--source-sha256",
                original_evidence["sha256"],
                "--out",
                retained,
                "--keyring",
                writer_key,
                "--new-keyring",
                recovery_key,
            )
            assert marker.encode() not in retained.read_bytes()

        # The source volume, its repository and the writer key are now gone.
        with (
            encrypted_image("replacement") as target,
            node_on_volume(target, server_binary, monkeypatch) as (node, repo),
        ):
            retained_evidence = json.loads(
                cli(
                    target,
                    "backup",
                    "verify",
                    "--input",
                    retained,
                    "--keyring",
                    recovery_key,
                ).stdout
            )
            assert retained_evidence["wrapping_key_id"] == "recovery"
            assert retained_evidence["cipher"] == original_evidence["cipher"]
            if required_cipher := os.environ.get("ANTFLY_BACKUP_WRITE_CIPHER"):
                assert retained_evidence["cipher"] == required_cipher
            with retained.open("rb") as ciphertext:
                assert (
                    retained_evidence["sha256"]
                    == hashlib.file_digest(ciphertext, "sha256").hexdigest()
                )
            assert (
                retained_evidence["stream_id"] == original_evidence["stream_id"]
            ) == (rotation == "rewrap")

            def restore(*credentials, archive=retained, check=True):
                return cli(
                    target,
                    "restore",
                    "--input",
                    archive,
                    "--staging-dir",
                    target,
                    "--table",
                    "recovered",
                    "--connection",
                    "recovery",
                    "--location",
                    (repo / "cold").as_uri(),
                    "--url",
                    node.url,
                    "--wait",
                    *credentials,
                    check=check,
                )

            url = node.api_url + "/tables/recovered"
            wrong_key = keyring(target / "wrong.json", "recovery")

            def assert_unpublished(*credentials, archive=retained):
                assert (
                    restore(*credentials, archive=archive, check=False).returncode != 0
                )
                assert requests.get(url, timeout=10).status_code == 404
                assert not list(target.glob(".antfly-restore-*"))

            assert_unpublished()
            assert_unpublished("--keyring", wrong_key)
            damaged = target / "damaged.afe"
            shutil.copyfile(retained, damaged)
            with damaged.open("r+b") as stream:
                stream.seek(-1, os.SEEK_END)
                last_byte = stream.read(1)[0]
                stream.seek(-1, os.SEEK_END)
                stream.write(bytes([last_byte ^ 1]))
            assert_unpublished("--keyring", recovery_key, archive=damaged)
            with damaged.open("r+b") as stream:
                stream.truncate(stream.seek(-1, os.SEEK_END))
            assert_unpublished("--keyring", recovery_key, archive=damaged)
            # A rewrap retains the stream ID but changes the selected bytes.
            rejected = restore(
                "--keyring",
                recovery_key,
                "--source-sha256",
                original_evidence["sha256"],
                check=False,
            )
            assert (
                rejected.returncode
                and b"BackupArtifactIntegrityMismatch" in rejected.stderr
            ), rejected.stderr
            assert not (repo / "cold").exists()
            assert requests.get(url, timeout=10).status_code == 404
            restore(
                "--keyring",
                recovery_key,
                "--source-sha256",
                retained_evidence["sha256"],
            )
            # Prove that the recovered table is durable independently of the
            # retained transport and the recovery key that opened it.
            retained.unlink()
            recovery_key.unlink()
            node.restart()
            row = requests.get(url + "/documents/row1", timeout=10)
            row.raise_for_status()
            assert row.json()["value"] == marker


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.skipif(_volume_skip is not None, reason=_volume_skip or "")
@pytest.mark.parametrize("backup_format", ["portable", "native"])
def test_distributed_recovery_with_offline_leader_volume(monkeypatch, backup_format):
    import test_backup_restore as backups
    from helpers import wait_until

    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server_binary = recovery_server_binary(binary)
    cli = recovery_cli(binary)
    table = "patients"
    keys = ("0:first", "8:middle", "z:last")
    rows = {k: {"title": secrets.token_hex(24)} for k in keys}
    committed = {"title": secrets.token_hex(24)}

    @contextmanager
    def running_cluster(control, data_volumes=None):
        with monkeypatch.context() as env:
            env.setenv("TMPDIR", str(control))
            cluster = backups.ThreeByThreeBackupCluster(
                server_binary, root_parent=control, data_volumes=data_volumes
            )
            try:
                yield cluster
            except BaseException as exc:
                exc.add_note(cluster.debug_logs())
                raise
            finally:
                cluster.stop()

    def require_rows(session, phase, probes, *, headers=None):
        failures = {}

        def ready():
            failures.clear()
            for label, url, expected in probes():
                try:
                    response = session.get(
                        url, headers=headers, timeout=2, allow_redirects=False
                    )
                    if response.status_code != 200:
                        failures[label] = f"HTTP {response.status_code}"
                    elif response.json() != expected:
                        failures[label] = "unexpected document"
                except (requests.RequestException, ValueError) as err:
                    failures[label] = type(err).__name__
            return not failures

        assert wait_until(ready, timeout_s=90), f"{phase} read failures: {failures}"

    def read_rows(cluster, session, name, expected, *, every_data_node=False):
        def probes():
            urls = (
                zip(range(4, 7), cluster.data_api_urls, strict=True)
                if every_data_node
                else [("metadata leader", cluster.metadata_leader_public_url())]
            )
            for node, url in urls:
                for key, document in expected.items():
                    yield (
                        (node, key),
                        f"{url}/tables/{name}/documents/{quote(key, safe='')}",
                        document,
                    )

        require_rows(session, f"{name} public", probes)

    def require_recovered_local_rows(cluster, session, topology):
        table_id, groups = topology
        snapshot = cluster.last_metadata_snapshots[0]
        assert snapshot is not None
        (physical_table,) = [
            item["name"] for item in snapshot["tables"] if item["table_id"] == table_id
        ]
        ranges = [item for item in snapshot["ranges"] if item["table_id"] == table_id]
        groups_by_key = {}
        for key in rows:
            (groups_by_key[key],) = [
                item["group_id"]
                for item in ranges
                if item["start_key"] <= key
                and (item["end_key"] is None or key < item["end_key"])
            ]
        assert set(groups_by_key.values()) == groups
        encoded_table = quote(physical_table, safe="")

        def probes():
            for node, url in zip(range(4, 7), cluster.data_urls, strict=True):
                for key, document in rows.items():
                    group = groups_by_key[key]
                    yield (
                        (node, group, key),
                        f"{url}/internal/v1/groups/{group}/tables/{encoded_table}"
                        f"/documents/{quote(key, safe='')}?read_consistency=stale",
                        document,
                    )

        # Stale group reads exercise the mounted primary on the addressed
        # voter. The public reads separately exercise routing and ReadIndex.
        require_rows(
            session,
            "recovered local primary",
            probes,
            headers=internal_service_headers(),
        )

    def endpoint(cluster):
        leader = cluster.metadata_stable_leader_id(timeout_s=30)
        assert leader is not None
        return cluster.metadata_admin_urls[leader - 1]

    with (
        encrypted_image("retention") as retained_volume,
        encrypted_image("keys") as credentials,
        requests.Session() as session,
    ):
        recovery = keyring(credentials / "recovery.json", "recovery")
        retained = retained_volume / "retained.afe"
        with ExitStack() as source_disks:
            control = source_disks.enter_context(encrypted_image("control"))
            drives = [
                source_disks.enter_context(encrypted_disk(f"store-{i}"))
                for i in range(4, 7)
            ]
            volumes = tuple(mount for mount, _ in drives)
            cluster = source_disks.enter_context(running_cluster(control, volumes))
            backups._create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": 3}
            )
            topology = wait_until(
                lambda: cluster.fully_replicated_topology(table), timeout_s=90
            )
            assert topology is not None
            table_id, shard_groups = topology
            backups._seed_cluster_docs_when_writable(cluster, session, table, rows)
            read_rows(cluster, session, table, rows)
            metadata_index = cluster.metadata_stable_leader_id(timeout_s=30) - 1
            ranges = cluster.metadata_snapshot(metadata_index)["ranges"]
            owners = {}
            for key in keys:
                (owners[key],) = [
                    int(r["group_id"])
                    for r in ranges
                    if int(r["table_id"]) == table_id
                    and r["start_key"] <= key
                    and (r["end_key"] is None or key < r["end_key"])
                ]
            assert set(owners.values()) == shard_groups
            group = owners[keys[0]]
            failed = int(cluster.wait_for_group_leader(group)["leader_store_id"])
            index = failed - 4
            assert 0 <= index < len(drives)
            process = cluster.data_procs[index]
            process.kill()
            process.wait(timeout=30)
            with drives[index][1]():

                def successor():
                    return next(
                        (
                            int(s["leader_store_id"])
                            for s in cluster.metadata_snapshot(metadata_index)[
                                "merged_group_statuses"
                            ]
                            if int(s["group_id"]) == group
                            and s["leader_known"]
                            and int(s["leader_store_id"]) not in (0, failed)
                        ),
                        None,
                    )

                new = wait_until(successor, timeout_s=90)
                assert new in {4, 5, 6} - {failed}
                # Address the new data owner directly while its predecessor's disk is detached.
                url = f"{cluster.data_api_urls[new - 4]}/tables/{table}"
                response = session.post(
                    url + "/batch", json={"inserts": {keys[0]: committed}}, timeout=30
                )
                response.raise_for_status()
                rows[keys[0]] = committed
                read_rows(cluster, session, table, rows)
            cluster.restart_crashed_node(index=index, metadata=False)
            assert wait_until(
                lambda: cluster.fully_replicated_topology(table), timeout_s=90
            )
            assert all(
                any((v / f"data-{i}-replicas").iterdir())
                for i, v in enumerate(volumes, start=4)
            )
            writer = keyring(control / "writer.json", "writer")
            repository = control / "repository"
            repository.mkdir()
            export = control / "source.afe"
            cli(
                control,
                "backup",
                "--table",
                table,
                "--format",
                backup_format,
                "--backup-id",
                "cold",
                "--connection",
                backups.BACKUP_CONNECTION,
                "--location",
                repository.as_uri(),
                "--url",
                endpoint(cluster),
                "--out",
                export,
                "--keyring",
                writer,
            )
            # The export must reject a repository shard that diverges from the
            # published manifest, even when the other two shards are intact.
            manifest = json.loads((repository / "cold-metadata.json").read_bytes())
            assert len(manifest["shards"]) == len(shard_groups)
            shard_path = repository / manifest["shards"][1]["snapshot_path"]
            assert shard_path.is_dir() == (backup_format == "native")
            if backup_format == "native":
                shard_path = next(
                    path
                    for path in sorted(shard_path.rglob("*"))
                    if path.is_file() and path.stat().st_size > 0
                )
            with shard_path.open("r+b") as shard:
                byte = shard.read(1)
                assert byte
                shard.seek(0)
                shard.write(bytes([byte[0] ^ 1]))
            rejected = control / "rejected.afe"
            failure = cli(
                control,
                "backup",
                "--export-existing",
                "--backup-id",
                "cold",
                "--location",
                repository.as_uri(),
                "--out",
                rejected,
                "--keyring",
                writer,
                check=False,
            )
            assert failure.returncode != 0
            assert (
                b"BackupArtifactIntegrityMismatch" in failure.stderr
                or b"SourceFileChanged" in failure.stderr
            )
            assert not rejected.exists()
            cli(
                control,
                "backup",
                "rewrap",
                "--input",
                export,
                "--out",
                retained,
                "--keyring",
                writer,
                "--new-keyring",
                recovery,
            )

        # All source nodes, volumes, the backup repository and writer key are gone.
        with (
            encrypted_image("replacement") as target,
            running_cluster(target) as replacement,
        ):
            catalog = target / "restore"
            catalog.mkdir()
            url = endpoint(replacement)
            verified = json.loads(
                cli(
                    target,
                    "backup",
                    "verify",
                    "--input",
                    retained,
                    "--keyring",
                    recovery,
                ).stdout
            )
            assert verified["wrapping_key_id"] == "recovery"
            if required_cipher := os.environ.get("ANTFLY_BACKUP_WRITE_CIPHER"):
                assert verified["cipher"] == required_cipher
            with retained.open("rb") as ciphertext:
                assert (
                    verified["sha256"]
                    == hashlib.file_digest(ciphertext, "sha256").hexdigest()
                )
            staging = target / "staging"
            if backup_format == "native":
                staging.mkdir()
                assert staging.stat().st_dev == target.stat().st_dev
            else:
                staging.write_bytes(b"reserved")
            inspection = json.loads(
                cli(
                    target,
                    "backup",
                    "inspect",
                    "--input",
                    retained,
                    "--keyring",
                    recovery,
                    "--staging-dir",
                    staging,
                ).stdout
            )
            assert inspection["completeness"]["scan_complete"], inspection
            assert inspection["source"]["format"] == backup_format, inspection
            assert inspection["inventory"]["shards"] == len(shard_groups), inspection
            assert inspection["completeness"]["counts_complete"], inspection
            assert inspection["inventory"]["documents"] == len(rows), inspection

            def restore(archive_keyring, *, check=True):
                return cli(
                    target,
                    "restore",
                    "--input",
                    retained,
                    "--keyring",
                    archive_keyring,
                    "--staging-dir",
                    staging,
                    "--connection",
                    backups.BACKUP_CONNECTION,
                    "--location",
                    (catalog / "cold").as_uri(),
                    "--table",
                    "recovered",
                    "--url",
                    url,
                    "--wait",
                    "--wait-timeout",
                    "180",
                    timeout=210,
                    check=check,
                )

            wrong = keyring(target / "wrong.json", "recovery")
            assert restore(wrong, check=False).returncode != 0
            for data_url in replacement.data_api_urls:
                assert (
                    session.get(data_url + "/tables/recovered", timeout=10).status_code
                    == 404
                )
            assert not (catalog / "cold").exists()
            restore(recovery)
            if backup_format == "native":
                assert not list(staging.iterdir())
            else:
                assert staging.read_bytes() == b"reserved"
            assert wait_until(
                lambda: replacement.refresh_table_identity("recovered"), timeout_s=90
            )
            assert wait_until(
                lambda: replacement.fully_replicated_topology("recovered"), timeout_s=90
            )
            read_rows(replacement, session, "recovered", rows, every_data_node=True)

            if backup_format == "native":
                retained.unlink()
                recovery.unlink()
                for process in replacement.data_procs:
                    process.kill()
                for index, process in enumerate(replacement.data_procs):
                    process.wait(timeout=30)
                    replacement.restart_crashed_node(
                        index=index, metadata=False, startup_timeout_s=60
                    )
                topology = wait_until(
                    lambda: replacement.fully_replicated_topology("recovered"),
                    timeout_s=90,
                )
                assert topology is not None
                require_recovered_local_rows(replacement, session, topology)
                read_rows(replacement, session, "recovered", rows, every_data_node=True)
