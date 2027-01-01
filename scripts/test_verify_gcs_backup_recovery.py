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
import io
import json
import os
import secrets
import subprocess
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest
from recovery import gcp
import verify_gcs_backup_recovery as gcs
import verify_gcs_retirement as generations
import verify_key_retirement_evidence as fleet
from recovery import drills
from verify_retained_backup_keys import ARCHIVE_CIPHERS

BUCKET = "/storage/v1/b/tenant-backups"
OBJECT = "tenant/canary #.afe"
GENERATION = "1746201600000000"
KEY = "projects/backup/locations/global/keyRings/recovery/cryptoKeys/storage"
KEY_VERSION = KEY + "/cryptoKeyVersions/3"


@pytest.fixture
def provider(monkeypatch):
    class Storage:
        payload = b"test-ciphertext"
        generation = GENERATION
        project_number = "12345"
        created = "2026-05-01T09:00:00Z"
        key = KEY_VERSION
        error = None
        changes = None
        downloads = 0
        request_id = "synthetic-request"

        def metadata(self, path, params, *, timeout=30):
            if path == BUCKET:
                return {
                    "name": "tenant-backups",
                    "projectNumber": self.project_number,
                    "timeCreated": self.created,
                    "metageneration": "1",
                }
            assert path == BUCKET + "/o/tenant%2Fcanary%20%23.afe"
            assert params["generation"] == params["ifGenerationMatch"] == GENERATION
            return {
                "bucket": "tenant-backups",
                "name": OBJECT,
                "generation": self.generation,
                "size": str(len(self.payload)),
                "metageneration": "2",
                "kmsKeyName": self.key,
                **(self.changes or {}),
            }

        def listing(self, path, params):
            if path == BUCKET:
                return self.metadata(path, params)
            if path == "/storage/v1/b" or params.get("softDeleted"):
                return {"items": []}
            assert path == BUCKET + "/o" and params["versions"] == "true"
            return {
                "items": [
                    self.metadata(
                        path + "/tenant%2Fcanary%20%23.afe",
                        {"generation": GENERATION, "ifGenerationMatch": GENERATION},
                    )
                ]
            }

        @contextmanager
        def read(self, token, path, selector, *, media, timeout):
            assert token == "workload-token"
            assert path == BUCKET + "/o/tenant%2Fcanary%20%23.afe"
            assert selector == {
                "generation": GENERATION,
                "ifGenerationMatch": GENERATION,
                "ifMetagenerationMatch": "2",
                "alt": "media",
            }
            assert media and timeout > 0
            self.downloads += 1
            if self.error == "overlong":
                yield io.BytesIO(self.payload + b".")
            elif self.error == "truncated":
                yield io.BytesIO(self.payload[:-1])
            elif self.error == "changed":
                self.project_number = "56789"
                yield io.BytesIO(self.payload)
            else:
                body = io.BytesIO(self.payload)
                body.getheader = {"X-GUploader-UploadID": self.request_id}.get
                yield body

    storage = Storage()
    monkeypatch.setattr(gcp, "access_token", lambda *, timeout: "workload-token")

    def get(path, params, *, timeout):
        if path in ("/storage/v1/b", BUCKET + "/o"):
            return storage.listing(path, params)
        if path != BUCKET:
            assert "customerEncryption" in params["fields"]
        return storage.metadata(path, params, timeout=timeout)

    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    monkeypatch.setattr(gcp, "response", storage.read)
    return storage


def keyring(root, name):
    path = root / (name + ".json")
    path.touch(mode=0o600)
    path.write_text(
        json.dumps(
            {"active": name, "keys": [{"id": name, "key": secrets.token_hex(32)}]}
        )
    )
    return path


def arguments(root, payload, archive_keyring, file_keyring, **overrides):
    scratch = root / "scratch"
    scratch.mkdir(exist_ok=True)
    fields = {
        "project-number": "12345",
        "bucket": "tenant-backups",
        "object": OBJECT,
        "generation": GENERATION,
        "kms-key": KEY,
        "archive-size": len(payload),
        "archive-sha256": hashlib.sha256(payload).hexdigest(),
        "document-key": "canary",
        "document-sha256": "0" * 64,
        "antfly": __file__,
        "archive-keyring": archive_keyring,
        "file-keyring": file_keyring,
        "scratch-dir": scratch,
        **overrides,
    }
    return [arg for name, value in fields.items() for arg in ("--" + name, str(value))]


@pytest.mark.parametrize(
    "fault", ["deployment", "run", "missing", "ambiguous", "blank", None]
)
def test_gcs_media_observation_is_scoped_and_private(
    tmp_path, provider, monkeypatch, capsys, fault
):
    args = arguments(
        tmp_path,
        provider.payload,
        keyring(tmp_path, "archive"),
        keyring(tmp_path, "file"),
    )
    if fault != "deployment":
        args.extend(("--deployment", "gke-fixture"))
    if fault != "run":
        args.extend(("--run-id", "restore-1"))
    if fault in ("missing", "ambiguous", "blank"):
        provider.request_id = {
            "missing": None,
            "ambiguous": "first, second",
            "blank": " ",
        }[fault]
    # Exercise the reader and report boundaries without invoking a provider.
    monkeypatch.setattr(
        drills.ArchiveRecovery, "_restore_files", lambda *_: {"lite_restore": {}}
    )
    status = gcs.main(args)
    report = json.loads(capsys.readouterr().out)
    if fault:
        assert status == 2 and "media_request" not in report
        assert provider.downloads == int(fault not in ("deployment", "run"))
    else:
        assert status == 0 and report["environment"] == "gcs"
        media = report["media_request"]
        assert media["deployment"] == "gke-fixture" and media["run_id"] == "restore-1"
        assert (
            media["request_id_sha256"]
            == hashlib.sha256(provider.request_id.encode()).hexdigest()
        )
        assert (
            report["started_at"]
            <= media["started_at"]
            <= media["completed_at"]
            <= report["completed_at"]
        )
        assert provider.request_id not in str(report)


@pytest.mark.parametrize(
    "change",
    [
        {"ifGenerationMatch": "999"},
        {"ifMetagenerationMatch": "0"},
        {"generation": "", "ifGenerationMatch": ""},
    ],
)
def test_gcs_media_requires_complete_revision_preconditions(monkeypatch, change):
    monkeypatch.setattr(gcp, "access_token", lambda **_: "fixture")
    reader = gcp.GoogleReader(gcp.time.monotonic() + 30)
    selector = {
        "alt": "media",
        "generation": GENERATION,
        "ifGenerationMatch": GENERATION,
        "ifMetagenerationMatch": "2",
        **change,
    }
    with pytest.raises(gcs.VerificationError, match="pinned generation"):
        reader.media(BUCKET, selector)


@pytest.mark.parametrize(
    "changed",
    [
        {},
        {"x-goog-generation": "23"},
        {"x-goog-metageneration": "3"},
        {"x-goog-generation": f"{GENERATION}, {GENERATION}"},
        {"Content-Range": "bytes 0-4/9"},
    ],
)
def test_pinned_gcs_media_checks_returned_revision_before_streaming(
    monkeypatch, tmp_path, changed
):
    monkeypatch.setattr(gcp, "access_token", lambda **_: "fixture")
    connection = Mock()
    monkeypatch.setattr(gcp.http.client, "HTTPSConnection", lambda *a, **kw: connection)
    headers = {"x-goog-generation": GENERATION, "x-goog-metageneration": "2", **changed}
    stream = io.BytesIO(b"proof")
    stream.status = 200
    stream.getheader = headers.get
    connection.getresponse.return_value = stream
    deadline = gcp.time.monotonic() + 30
    reader = gcp.GoogleReader(deadline)
    selector = {
        "alt": "media",
        "generation": GENERATION,
        "ifGenerationMatch": GENERATION,
        "ifMetagenerationMatch": "2",
    }
    archive = tmp_path / "archive"
    if changed:
        with pytest.raises(gcs.VerificationError, match="GCS media"):
            gcs.download(reader, BUCKET, selector, archive, 5, deadline, Mock())
        assert not archive.exists()
        assert stream.tell() == 0
    else:
        gcs.download(reader, BUCKET, selector, archive, 5, deadline, Mock())
        assert archive.read_bytes() == b"proof"
    connection.close.assert_called_once()


@pytest.mark.parametrize("compute", [False, True])
@pytest.mark.parametrize("failed", [False, True])
def test_google_reader_rechecks_inventory_during_adc(
    tmp_path, monkeypatch, compute, failed
):
    from recovery.authority import pin_file

    source = tmp_path / "inventory"
    source.write_bytes(b"approved")

    def acquire(*, timeout):
        replacement = tmp_path / "replacement"
        replacement.write_bytes(source.read_bytes())
        replacement.replace(source)
        if failed:
            raise OSError("credential helper unavailable")
        return "fixture"

    monkeypatch.setattr(gcp, "access_token", acquire)
    client = Mock()
    monkeypatch.setattr(gcp, "metadata_client", client)
    with pytest.raises(gcs.VerificationError, match="inventory changed"):
        gcp.GoogleReader(
            gcp.time.monotonic() + 30, sources=pin_file(source), compute=compute
        )
    client.assert_not_called()


@pytest.mark.parametrize("boundary", ["before", "headers", "stream", "error", "close"])
def test_gcs_media_fences_inventory_across_download(tmp_path, monkeypatch, boundary):
    from recovery.authority import pin_file

    source = tmp_path / "inventory"
    source.write_bytes(b"approved")
    monkeypatch.setattr(gcp, "access_token", lambda **_: "fixture")
    connection = Mock()
    monkeypatch.setattr(gcp.http.client, "HTTPSConnection", lambda *a, **kw: connection)

    def replace(when):
        if boundary == when:
            replacement = tmp_path / "replacement"
            replacement.write_bytes(source.read_bytes())
            replacement.replace(source)

    def headers():
        replace("headers")
        return Mock(status=200, getheader=Mock(return_value=None))

    connection.getresponse.side_effect = headers
    connection.close.side_effect = lambda: replace("close")
    reader = gcp.GoogleReader(gcp.time.monotonic() + 30, sources=pin_file(source))
    selector = {
        "alt": "media",
        "generation": GENERATION,
        "ifGenerationMatch": GENERATION,
        "ifMetagenerationMatch": "2",
    }
    media = reader.media(BUCKET, selector)
    replace("before")
    with pytest.raises(gcs.VerificationError, match="inventory changed during audit"):
        with media:
            assert boundary not in {"before", "headers"}
            replace("stream")
            if boundary == "error":
                replace("error")
                raise OSError("interrupted read")
    assert connection.close.call_count == int(boundary != "before")


@pytest.mark.parametrize("fault", ["late", "late_eof", "oversized", "no_eof", None])
def test_gcs_download_checks_each_read_before_staging(tmp_path, monkeypatch, fault):
    now = 10
    monkeypatch.setattr(drills.time, "monotonic", lambda: now)
    calls = []

    class Media:
        def read1(self, limit):
            nonlocal now
            calls.append(limit)
            if fault == "late":
                now = 12
            if fault == "oversized":
                return b"x" * (limit + 1)
            return b"x" * min(limit, 512 * 1024)

        def read(self, size):
            nonlocal now
            assert size == 1
            if fault == "late_eof":
                now = 12
            return None if fault == "no_eof" else b""

    class Reader:
        @contextmanager
        def media(self, path, selector):
            yield Media()

    archive = tmp_path / "copy.afe"
    size = 1024 * 1024 + 1

    def download():
        gcs.download(Reader(), "object", {}, archive, size, 12, Mock())

    if fault:
        with pytest.raises(gcs.VerificationError):
            download()
    else:
        download()
    if fault in ("late", "oversized"):
        assert calls == [1024 * 1024]
        assert archive.stat().st_size == 0
    else:
        assert calls == [1024 * 1024, 512 * 1024 + 1, 1]
        assert archive.stat().st_size == size


def test_gcs_media_uses_remaining_deadline_and_stops_between_reads(
    tmp_path, capsys, monkeypatch, provider
):
    now = 100
    budgets = []
    monkeypatch.setattr(drills.time, "monotonic", lambda: now)

    def token(*, timeout):
        nonlocal now
        budgets.append(timeout)
        now += 1
        return "workload-token"

    def metadata(path, params, *, timeout):
        nonlocal now
        budgets.append(timeout)
        now += 1
        return provider.metadata(path, params)

    class SlowMedia:
        def read1(self, size):
            nonlocal now
            assert now == 103
            now += 2
            return provider.payload[:1]

    @contextmanager
    def media(*args, timeout, **kwargs):
        budgets.append(timeout)
        yield SlowMedia()

    monkeypatch.setattr(gcp, "access_token", token)
    monkeypatch.setattr(gcp, "metadata_client", lambda _, *, compute: metadata)
    monkeypatch.setattr(gcp, "response", media)
    args = arguments(
        tmp_path,
        provider.payload,
        keyring(tmp_path, "archive"),
        keyring(tmp_path, "destination"),
    )
    assert gcs.main([*args, "--timeout-seconds", "5"]) == 2
    assert budgets == [5, 4, 3, 2]
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    assert report["reason"] == "recovery deadline exceeded"
    assert not list((tmp_path / "scratch").iterdir())


def test_gcs_rechecks_private_scratch_before_streaming(
    tmp_path, capsys, provider, monkeypatch
):
    stream = io.BytesIO(provider.payload)

    @contextmanager
    def media(*args, **kwargs):
        (work,) = (tmp_path / "scratch").iterdir()
        work.chmod(0o750)
        yield stream

    monkeypatch.setattr(gcp, "response", media)
    args = arguments(
        tmp_path,
        provider.payload,
        keyring(tmp_path, "transport"),
        keyring(tmp_path, "file"),
    )
    assert gcs.main(args) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    assert "during archive acquisition" in report["reason"]
    assert stream.tell() == 0
    assert not list((tmp_path / "scratch").iterdir())


@pytest.mark.parametrize("fault", ["symlink", "hardlink", "replaced", "size"])
def test_gcs_staged_download_must_survive_provider_recheck(
    tmp_path, capsys, provider, monkeypatch, fault
):
    substitute = tmp_path / "substitute"
    substitute.write_bytes(provider.payload)
    metadata = provider.metadata

    def download(_token, _path, _selector, archive, *_, scope=None):
        assert scope is None
        if fault == "symlink":
            archive.symlink_to(substitute)
        elif fault == "hardlink":
            archive.hardlink_to(substitute)
        elif fault == "size":
            archive.write_bytes(provider.payload + b".")
        else:
            archive.write_bytes(provider.payload)

            def replace(*args, **kwargs):
                if substitute.exists():
                    substitute.replace(archive)
                return metadata(*args, **kwargs)

            provider.metadata = replace
        return {}

    monkeypatch.setattr(
        gcp,
        "metadata_client",
        lambda _, *, compute: lambda *a, **kw: provider.metadata(*a, **kw),
    )
    monkeypatch.setattr(gcs, "download", download)
    monkeypatch.setattr(
        drills, "recovery_cli", lambda *_: pytest.fail("unexpected Antfly call")
    )
    args = arguments(
        tmp_path,
        provider.payload,
        keyring(tmp_path, "transport"),
        keyring(tmp_path, "file"),
    )
    assert gcs.main(args) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    assert (
        "during archive acquisition" if fault == "replaced" else "private archive"
    ) in report["reason"]
    assert not list((tmp_path / "scratch").iterdir())


def test_gcs_rechecks_object_after_scratch_cleanup(
    tmp_path, capsys, provider, monkeypatch
):
    temporary = drills.tempfile.TemporaryDirectory

    @contextmanager
    def cleanup(**kwargs):
        with temporary(**kwargs) as directory:
            yield directory
        provider.changes = {"softDeleteTime": "2026-05-03T12:00:00Z"}

    monkeypatch.setattr(drills.tempfile, "TemporaryDirectory", cleanup)
    monkeypatch.setattr(drills, "restore_lite_archive", lambda *_: {"lite_restore": {}})
    args = arguments(
        tmp_path,
        provider.payload,
        keyring(tmp_path, "archive"),
        keyring(tmp_path, "destination"),
    )
    assert gcs.main(args) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    assert "metadata changed" in report["reason"]
    assert "lite_restore" not in report
    assert provider.downloads == 1
    assert not list((tmp_path / "scratch").iterdir())


@pytest.mark.parametrize("name", ["", "tenant/invalid\0", "tenant/invalid\ud800"])
def test_unusable_object_name_stops_before_credentials(
    tmp_path, capsys, provider, monkeypatch, name
):
    monkeypatch.setattr(
        gcp, "access_token", lambda **_: pytest.fail("unexpected credential request")
    )
    args = arguments(
        tmp_path,
        provider.payload,
        keyring(tmp_path, "transport"),
        keyring(tmp_path, "file"),
        object=name,
    )
    assert gcs.main(args) == 2
    assert json.loads(capsys.readouterr().out)["reason"] == "invalid GCS object name"


@pytest.mark.parametrize(
    "fault",
    [
        "generation",
        "project",
        "bucket-created",
        "key",
        "soft-deleted",
        "before-bucket",
        "restore-token",
        "invalid-deleted",
        "customer",
        "overlong",
        "truncated",
        "changed",
    ],
)
def test_invalid_gcs_media_never_reaches_archive_restore(
    tmp_path, capsys, provider, monkeypatch, fault
):
    if fault == "generation":
        provider.generation = "1746201600000001"
    elif fault == "project":
        provider.project_number = "56789"
    elif fault == "bucket-created":
        provider.created = "invalid"
    elif fault == "soft-deleted":
        provider.changes = {"softDeleteTime": "2026-05-03T12:00:00Z"}
    elif fault == "before-bucket":
        provider.changes = {"timeDeleted": "2026-05-01T08:59:59.999999999Z"}
    elif fault == "restore-token":
        provider.changes = {"restoreToken": "soft-deleted"}
    elif fault == "customer":
        provider.changes = {"customerEncryption": {"encryptionAlgorithm": "AES256"}}
    elif fault == "invalid-deleted":
        provider.changes = {"softDeleteTime": False}
    elif fault == "key":
        provider.key = KEY.replace("/storage", "/other")
    else:
        provider.error = fault
    monkeypatch.setattr(
        drills, "recovery_cli", lambda *_: pytest.fail("unexpected Antfly call")
    )
    args = arguments(
        tmp_path,
        provider.payload,
        keyring(tmp_path, "transport"),
        keyring(tmp_path, "file"),
    )
    assert gcs.main(args) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "unverified"
    assert provider.downloads == int(fault in ("overlong", "truncated", "changed"))
    assert not list((tmp_path / "scratch").iterdir())


@pytest.mark.parametrize(
    "field,value",
    [
        ("payload_format", "managed_embedded"),
        ("payload_format", "unknown_embedded"),
        ("size_bytes", 0),
        ("size_bytes", 2**64),
        ("payload_format", None),
        ("stream_id", "FF" * 16),
        ("stream_id", "01" * 15),
        ("stream_id", None),
        ("wrapping_key_id", "  "),
        ("wrapping_key_id", 1),
        ("cipher", "unknown"),
        ("envelope_cipher", "unknown"),
        ("envelope_cipher", None),
    ],
)
def test_incomplete_archive_identity_stops_before_restore(
    tmp_path, capsys, provider, monkeypatch, field, value
):
    def verify(*args):
        return {
            "payload_format": "embedded",
            "stream_id": "ab" * 16,
            "wrapping_key_id": "archive",
            "cipher": "aes256-gcm",
            "envelope_cipher": "aes256-gcm",
            "size_bytes": len(provider.payload),
            field: value,
        }

    monkeypatch.setattr(drills, "verify_recovery_archive", verify)
    monkeypatch.setattr(
        drills, "restore_lite_document", lambda *_: pytest.fail("unexpected restore")
    )
    args = arguments(
        tmp_path,
        provider.payload,
        keyring(tmp_path, "archive"),
        keyring(tmp_path, "file"),
    )
    assert gcs.main(args) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "unverified"
    assert not list((tmp_path / "scratch").iterdir())


@pytest.mark.parametrize(
    "fault",
    [
        "bucket",
        "generation",
        "noncurrent",
        "version",
        "mounted-keyring",
        "executable",
        "destination",
        "stale_digest",
        "timeout",
    ],
)
def test_no_evidence_if_recovery_changes_after_download(
    tmp_path, capsys, monkeypatch, provider, fault
):
    mounted = tmp_path / "mounted.json"
    mounted.symlink_to(keyring(tmp_path, "first"))
    replacement = keyring(tmp_path, "second")
    binary = tmp_path / "antfly"
    binary.touch()
    args = arguments(
        tmp_path, provider.payload, keyring(tmp_path, "archive"), mounted, antfly=binary
    )
    monkeypatch.setattr(
        drills,
        "verify_recovery_archive",
        lambda *_: {
            "payload_format": "embedded",
            "stream_id": "ab" * 16,
            "wrapping_key_id": "archive",
            "cipher": "aes256-gcm",
            "envelope_cipher": "aes256-gcm",
            "size_bytes": len(provider.payload),
            "sha256": hashlib.sha256(provider.payload).hexdigest(),
        },
    )

    def restore(_cli, _archive, _keys, destination, *args):
        destination.write_bytes(b"closed-Lite")
        args[-1].append(drills.recovery_generation(destination))
        return "c" * 64

    def inspect(_cli, destination, _keys):
        if fault == "bucket":
            provider.project_number = "34567"
        elif fault == "generation":
            provider.generation = "1234"
        elif fault == "noncurrent":
            provider.changes = {"timeDeleted": "2026-05-03T12:00:00Z"}
        elif fault == "version":
            provider.key = KEY + "/cryptoKeyVersions/4"
        elif fault == "mounted-keyring":
            mounted.unlink()
            mounted.symlink_to(replacement)
        elif fault == "executable":
            binary.write_bytes(b"replacement")
        elif fault == "destination":
            # Replace the inode even when the sizes and timestamps match.
            candidate = destination.with_name("replacement.aflite")
            candidate.write_bytes(b"replacement")
            candidate.replace(destination)
        elif fault == "stale_digest":
            # An inconsistent receipt must fail even if every stat field matches.
            return {"sha256": hashlib.sha256(b"replacement").hexdigest()}
        else:
            raise subprocess.TimeoutExpired(["antfly", "--key", "secret-canary"], 10)
        return {"sha256": hashlib.sha256(b"closed-Lite").hexdigest()}

    monkeypatch.setattr(drills, "restore_lite_document", restore)
    monkeypatch.setattr(drills, "inspect_destination", inspect)
    assert gcs.main(args) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    if fault == "timeout":
        assert report["reason"] == "recovery command timed out"
    elif fault == "destination":
        assert "destination replaced" in report["reason"]
    elif fault == "stale_digest":
        assert report["reason"] == "recovery file changed during verification"
    else:
        assert "changed" in report["reason"]
    assert "secret-canary" not in str(report)
    assert "lite_restore" not in report
    assert provider.downloads == 1
    assert not list((tmp_path / "scratch").iterdir())


@pytest.mark.parametrize(
    "section,field,value",
    [
        ("completeness", "scan_complete", False),
        ("completeness", "counts_complete", False),
        ("completeness", "counts_complete", 1),
        ("completeness", "counts_complete", None),
        ("completeness", "dependency_analysis_complete", False),
        ("completeness", "dependency_analysis_complete", None),
        ("completeness", "failure_code", "encrypted_input_invalid"),
        ("inventory", "documents", True),
        ("inventory", "documents", 0),
        ("source", "format", "afe"),
        ("source", "sha256", "1234"),
        ("file_protection", "file_id", "AB" * 16),
        ("file_protection", "key_dependency", None),
        ("file_protection", "object_id", "ef" * 16),
        ("file_protection", "archive_cipher", "unknown"),
        ("file_protection", "wrapping_key_id", " "),
        ("file_protection", "cipher", "plaintext"),
        ("file_protection", "envelope_cipher", None),
    ],
)
def test_invalid_lite_inventory_cannot_prove_recovery(tmp_path, section, field, value):
    protection = {
        "file_id": "ab" * 16,
        "envelope_cipher": "aes256-gcm",
        "wrapping_key_id": "file",
        "cipher": "aes256-gcm",
    }
    protection["key_dependency"] = dict(
        version=1,
        scope="antfly/lite-file-key/aes256-gcm/v1",
        role="file",
        member=protection["file_id"],
        revision=1,
        key_reference="file",
        key_version=None,
        cipher="aes256-gcm",
        recovery="cold_reopen_and_read",
    )
    report = {
        "source": {
            "format": "lite",
            "sha256": "cd" * 32,
            "file_protection": protection,
        },
        "inventory": {"documents": 1},
        "completeness": {
            "scan_complete": True,
            "counts_complete": True,
            "dependency_analysis_complete": True,
            "failure_code": None,
        },
    }
    part = protection if section == "file_protection" else report[section]

    def inspect(*command):
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    proof = drills.inspect_destination(inspect, tmp_path / "db", tmp_path / "keys")
    assert proof["key_dependency"] == protection["key_dependency"]
    if field == "key_dependency" or (section == "completeness" and value is None):
        del part[field]
    else:
        part[field] = value
    with pytest.raises(gcs.VerificationError, match="incomplete encrypted Lite"):
        drills.inspect_destination(inspect, tmp_path / "db", tmp_path / "keys")


def gcs_transport_documents(
    scope, when, authority, resource, request_id, *, strict=False
):
    """Synthetic, independently scoped collector pair for offline reconciliation."""
    request = dict(
        authority=authority,
        operation="storage.objects.get",
        principal_sha256=hashlib.sha256(
            b"serviceAccount:restorer@fixture.iam.gserviceaccount.com"
        ).hexdigest(),
        resource_sha256=hashlib.sha256(resource.encode()).hexdigest(),
    )
    hop = dict(
        id="gcs",
        probe_id="copy-1",
        server="storage",
        client="reader",
        endpoint=authority,
        channel="recovery",
    )
    inventory = dict(
        **scope,
        version=1,
        max_age_seconds=60,
        required_service_probes=["copy-1"],
        hops=[
            dict(
                hop,
                policy="require_hybrid",
                client_request=request,
                server_request=request,
            )
        ],
    )
    observation = dict(request, request_id=request_id, succeeded=True, observed_at=when)
    row = dict(
        hop,
        connection_id="connection-1",
        observed_at=when,
        tls_version="TLSv1.3",
        key_exchange="X25519MLKEM768",
        peer_verified=True,
        classical_kex_rejected=True,
        client_request=dict(observation),
        server_request=dict(observation),
    )
    if strict:
        inventory["hops"][0].update(
            policy="require_mlkem1024_mldsa87", cipher_suite="TLS_AES_256_GCM_SHA384"
        )
        row.update(
            key_exchange="SecP384r1MLKEM1024",
            mlkem768_rejected=True,
            cipher_suite="TLS_AES_256_GCM_SHA384",
            server_signature="ML-DSA-87",
            chain_mldsa87=True,
            classical_signature_rejected=True,
        )
    return inventory, dict(**scope, version=1, hops=[row])


def pin_gcs_transport(tmp_path, pins, inventory, events):
    for name, document in (("plan", inventory), ("evidence", events)):
        path = tmp_path / ("transport-" + name + ".json")
        path.write_text(json.dumps(document))
        pins[name] = path.name
        pins[name + "_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_BIN"), reason="requires the packaged Antfly CLI"
)
def test_recover_pinned_generation_with_packaged_antfly(
    tmp_path, capsys, provider, monkeypatch
):
    cli = Path(os.environ["ANTFLY_BIN"]).resolve()
    writer, archive_key, file_key = (
        keyring(tmp_path, name) for name in ("writer", "archive", "file")
    )
    source, backup = tmp_path / "source.aflite", tmp_path / "captured.afe"
    row = {"body": "café", "id": secrets.token_hex(16)}
    batch = tmp_path / "write.json"
    documents = {f"doc-{i}": {"sequence": i} for i in range(256)}
    documents["canary"] = documents["alternate"] = row
    batch.write_text(json.dumps({"inserts": documents}))
    for command in (
        ("init", source),
        ("batch", source, "--file", batch),
        (
            "backup",
            source,
            "--out",
            backup,
            "--keyring",
            archive_key,
            "--cipher",
            "aes256-gcm",
        ),
    ):
        subprocess.run(
            [cli, "lite", "--file-keyring", writer, *command],
            capture_output=True,
            check=True,
        )
    provider.payload = backup.read_bytes()
    source.unlink()
    backup.unlink()
    batch.unlink()
    writer.unlink()
    digest = hashlib.sha256(
        json.dumps(
            row, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode()
    ).hexdigest()
    # Audit before the restore. The provider uses a different Cloud KMS
    # version from the retirement target, but the AFE key is still in use.
    scope = {"project_number": "12345", "bucket": "tenant-backups", "prefix": "tenant/"}
    inventory = tmp_path / "inventory.json"
    inventory.write_text(
        json.dumps(
            {
                "version": 1,
                **scope,
                "copies": [{"name": OBJECT, "generation": GENERATION, "state": "live"}],
            }
        )
    )
    retiring = KEY + "/cryptoKeyVersions/2"
    assert generations.main([str(inventory), "--retiring-key", retiring]) == 0
    audit = tmp_path / "audit.json"
    audit.write_text(capsys.readouterr().out)
    overrides = {
        "antfly": cli,
        "document-sha256": digest,
        "kms-key": KEY_VERSION,
        "deployment": "gke-fixture",
        "run-id": "restore-1",
    }
    assert (
        gcs.main(
            arguments(tmp_path, provider.payload, archive_key, file_key, **overrides)
        )
        == 0
    )
    receipt = tmp_path / "restore.json"
    receipt.write_text(capsys.readouterr().out)
    report = json.loads(receipt.read_bytes())
    assert (
        report["media_request"]["request_id_sha256"]
        == hashlib.sha256(provider.request_id.encode()).hexdigest()
    )
    pins = dict(deployment="gke-fixture", run_id="restore-1")
    route, events = gcs_transport_documents(
        pins,
        report["media_request"]["started_at"],
        "storage.googleapis.com:443",
        f"gs://tenant-backups/tenant/canary%20%23.afe#{GENERATION}",
        provider.request_id,
    )
    route["max_age_seconds"] = 300
    pin_gcs_transport(tmp_path, pins, route, events)
    assert report["archive"]["cipher"] == "aes256-gcm"
    assert report["archive"]["envelope_cipher"] == "aes256-gcm"
    assert report["archive"]["wrapping_key_id"] == "archive"
    assert report["archive"]["payload_format"] in ("other", "embedded")
    stream = report["archive"]["stream_id"]
    assert len(stream) == 32 and bytes.fromhex(stream).hex() == stream
    assert report["bucket_created_at"] == "2026-05-01T09:00:00Z"
    assert report["bucket_metageneration"] == "1"
    assert report["generation"] == GENERATION
    assert report["kms_key_name"] == KEY_VERSION
    lite = report["lite_restore"]
    approved_probe = drills.document_digest(
        {"document_key": "canary", "document_sha256": digest}
    )
    assert lite["lite_probe_sha256"] == approved_probe
    assert digest not in str(report)
    assert lite["file_key_required"] is True
    protection = lite["file_protection"]
    assert protection["documents"] == len(documents)
    assert protection["wrapping_key_id"] == "file"
    assert protection["cipher"] in ARCHIVE_CIPHERS
    assert protection["envelope_cipher"] in ARCHIVE_CIPHERS
    assert len(bytes.fromhex(protection["file_id"])) == 16
    assert len(bytes.fromhex(protection["sha256"])) == 32
    assert row["id"] not in str(report)
    assert not list((tmp_path / "scratch").iterdir())

    # A noncurrent copy has the same bytes. Its destination should be a
    # fresh encrypted file, even under a new keyring following a rotation.
    provider.changes = {"timeDeleted": "2026-05-03T12:00:00Z"}
    fresh = keyring(tmp_path, "successor")
    assert (
        gcs.main(arguments(tmp_path, provider.payload, archive_key, fresh, **overrides))
        == 0
    )
    successor = json.loads(capsys.readouterr().out)
    assert report["state"] == "live" and "deleted_at" not in report
    assert successor["state"] == "noncurrent"
    assert successor["deleted_at"] == provider.changes["timeDeleted"]
    assert successor["archive"] == report["archive"]
    recovered = successor["lite_restore"]["file_protection"]
    assert recovered["documents"] == len(documents)
    assert recovered["wrapping_key_id"] == "successor"
    assert recovered["file_id"] != protection["file_id"]
    assert recovered["sha256"] != protection["sha256"]
    provider.changes = None
    assert not list((tmp_path / "scratch").iterdir())

    plan = tmp_path / "plan.json"
    plan.write_text(
        json.dumps(
            {
                "version": 3,
                "not_before": json.loads(audit.read_bytes())["started_at"],
                "valid_until": (datetime.now(UTC) + timedelta(minutes=5)).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "fleet_retiring_keys": [retiring, "archive"],
                "scopes": [
                    {
                        "key_dependency_version": 1,
                        "id": "gcs",
                        "audit": generations.AUDIT,
                        "scope": scope,
                        "inventory": inventory.name,
                        "inventory_sha256": hashlib.sha256(
                            inventory.read_bytes()
                        ).hexdigest(),
                        "report": audit.name,
                        "retiring_keys": [retiring],
                        "retiring_archive_keys": ["archive"],
                        "retiring_archive_ciphers": [],
                        "recovery_transport": pins,
                        "archive_recoveries": [
                            {
                                "name": OBJECT,
                                "generation": GENERATION,
                                "archive_sha256": hashlib.sha256(
                                    provider.payload
                                ).hexdigest(),
                                "archive_size": len(provider.payload),
                                "lite_probe_sha256": approved_probe,
                                "report": receipt.name,
                                "report_sha256": hashlib.sha256(
                                    receipt.read_bytes()
                                ).hexdigest(),
                            }
                        ],
                    }
                ],
            }
        )
    )
    result = fleet.reconcile(plan, lambda: datetime.now(UTC))
    assert result["status"] == fleet.DEPENDENCY, result
    assert result["scopes"][0]["recovery_transport"]["matched_generations"] == 1
    proof = result["scopes"][0]["recovery_transport"]
    (job,) = proof["recoveries"]
    assert proof["audit_sha256"] == hashlib.sha256(audit.read_bytes()).hexdigest()
    assert (
        proof["inventory_sha256"] == hashlib.sha256(inventory.read_bytes()).hexdigest()
    )
    assert job["report_sha256"] == hashlib.sha256(receipt.read_bytes()).hexdigest()
    assert job["archive_sha256"] == hashlib.sha256(provider.payload).hexdigest()
    assert job["request_id_sha256"] == report["media_request"]["request_id_sha256"]
    assert (
        job["principal_sha256"]
        == route["hops"][0]["server_request"]["principal_sha256"]
    )
    assert job["size_bytes"] == len(provider.payload)
    assert provider.request_id not in json.dumps(proof)
    keys = {row["key"]: row for row in result["fleet"]["keys"]}
    assert keys[retiring]["status"] == fleet.CLEAR
    assert keys["archive"]["status"] == fleet.DEPENDENCY
    assert keys["archive"]["dependencies"] == [
        {
            "scope_id": "gcs",
            "format": "afe",
            "name": OBJECT,
            "generation": GENERATION,
            "state": "live",
        }
    ]

    # A valid read of identical data under another key does not prove
    # recovery of the approved document, even with a new receipt pin.
    other = {**overrides, "document-key": "alternate"}
    assert (
        gcs.main(arguments(tmp_path, provider.payload, archive_key, file_key, **other))
        == 0
    )
    alternate = capsys.readouterr().out
    assert json.loads(alternate)["lite_restore"]["lite_probe_sha256"] != approved_probe
    receipt.write_text(alternate)
    changed = json.loads(plan.read_bytes())
    changed["scopes"][0]["archive_recoveries"][0]["report_sha256"] = hashlib.sha256(
        receipt.read_bytes()
    ).hexdigest()
    plan.write_text(json.dumps(changed))
    denied = fleet.reconcile(plan, lambda: datetime.now(UTC), dependency_manifest=True)
    assert denied["status"] == fleet.UNVERIFIED
    assert "dependency_manifest" not in denied

    # Model damage occurring after the canary process returned but before
    # the inventory opened the encrypted destination.
    restore = drills.restore_lite_document

    # A separately valid wrapping of the same payload passes the same row
    # checks. The restore process must reject it before creating a database.
    def different_generation(run, archive, keys, destination, *args):
        replacement = archive.with_name("replacement.afe")
        assert (
            run(
                "backup",
                "rewrap",
                "--input",
                archive,
                "--out",
                replacement,
                "--keyring",
                keys,
                "--new-keyring",
                keys,
            ).returncode
            == 0
        )
        replacement.replace(archive)
        try:
            restore(run, archive, keys, destination, *args)
        finally:
            assert not destination.exists()

    with monkeypatch.context() as fault:
        fault.setattr(drills, "restore_lite_document", different_generation)
        assert (
            gcs.main(
                arguments(
                    tmp_path, provider.payload, archive_key, file_key, **overrides
                )
            )
            == 2
        )
        failed = json.loads(capsys.readouterr().out)
        # The coordinator detects the replacement before launching Lite.
        assert failed["reason"] == "recovery inputs changed during verification"
        assert "lite_restore" not in failed and "archive" not in failed
        assert not list((tmp_path / "scratch").iterdir())

    def corrupt_after_read(cli, archive, keys, destination, *args):
        restore(cli, archive, keys, destination, *args)
        with destination.open("r+b") as recovered_file:
            recovered_file.seek(8)
            identity = recovered_file.read(16)
            recovered_file.seek(8)
            recovered_file.write(bytes([identity[0] ^ 1]) + identity[1:])

    with monkeypatch.context() as fault:
        fault.setattr(drills, "restore_lite_document", corrupt_after_read)
        assert (
            gcs.main(
                arguments(
                    tmp_path, provider.payload, archive_key, file_key, **overrides
                )
            )
            == 2
        )
        failed = json.loads(capsys.readouterr().out)
        assert failed["status"] == "unverified"
        assert "lite_restore" not in failed
        assert "archive" not in failed
        assert not list((tmp_path / "scratch").iterdir())

    wrong_key = keyring(tmp_path, "wrong")
    assert (
        gcs.main(
            arguments(tmp_path, provider.payload, wrong_key, file_key, **overrides)
        )
        == 2
    )
    assert (
        json.loads(capsys.readouterr().out)["reason"]
        == "Antfly could not authenticate the retained archive"
    )
    altered = bytearray(provider.payload)
    altered[len(altered) // 2] ^= 1
    expected = provider.payload
    provider.payload = bytes(altered)
    assert (
        gcs.main(arguments(tmp_path, expected, archive_key, file_key, **overrides)) == 2
    )
    assert (
        json.loads(capsys.readouterr().out)["reason"]
        == "Antfly could not authenticate the retained archive"
    )
    assert not list((tmp_path / "scratch").iterdir())


@pytest.mark.parametrize("mixed", [True, False])
def test_gcs_recovery_requires_one_complete_mode(tmp_path, provider, mixed):
    flags = arguments(tmp_path, provider.payload, "archive", "file")
    if not mixed:
        for flag in ("--file-keyring", "--document-key", "--document-sha256"):
            index = flags.index(flag)
            del flags[index : index + 2]
    flags.extend(["--checks", "probes.json"])
    with pytest.raises(SystemExit) as error:
        gcs.main(flags)
    assert error.value.code == 2
    assert provider.downloads == 0
