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

"""Offline contract checks for the local Lite cold recovery fixture."""

import hashlib
import json
from pathlib import Path
from subprocess import CompletedProcess

import pytest
from recovery import drills, local_lite
from recovery.evidence import VerificationError


def _protection(key):
    file = key == "destination"
    member = {"original": "1", "replacement": "2", "destination": "3"}[key] * 32
    return {
        "file_id" if file else "stream_id": member,
        "wrapping_key_id": key,
        "cipher": "aes256-gcm",
        "envelope_cipher": "aes256-gcm",
        "key_dependency": {
            "version": 1,
            "revision": 1,
            "key_reference": key,
            "key_version": None,
            "member": member,
            "cipher": "aes256-gcm",
            "role": "file" if file else "backup_stream",
            "scope": "antfly/lite-file-key/aes256-gcm/v1"
            if file
            else "antfly/backup-stream-key/v1",
            "recovery": "cold_reopen_and_read" if file else "restore_and_read",
        },
    }


def lite_report(binary):
    from recovery.archives import lite_probe_digest

    def archive(name, sha):
        return dict(
            _protection(name), sha256=sha * 64, payload_format="other", size_bytes=100
        )

    file = dict(_protection("destination"), documents=1, sha256="d" * 64)
    return dict(
        audit="local-lite-recovery",
        binary_sha256=binary,
        lite=dict(
            original_archive=archive("original", "a"),
            archive=archive("replacement", "b"),
            payload_bytes=48,
            restored_sha256=file["sha256"],
            document_sha256="e" * 64,
            lite_restore=dict(
                file_key_required=True,
                file_protection=file,
                lite_probe_sha256=lite_probe_digest("record", "e" * 64),
            ),
            rejections=dict(local_lite._REJECTIONS),
            rekey_to_verified_archive_seconds=0.125,
            rekey_to_verified_restore_seconds=0.5,
        ),
    )


@pytest.fixture
def exercise(tmp_path, monkeypatch):
    """Replace just the process boundary, keeping the real file and scan checks."""
    workspace = tmp_path / "private"
    workspace.mkdir(mode=0o700)
    binary = Path(__file__).absolute()
    original, successor, published = (
        b"original archive",
        b"replacement archive",
        b"closed file",
    )
    rings = {}
    record = {}
    fault = None

    def command(argv, **options):
        assert argv[0] == str(binary)
        assert options["cwd"].is_relative_to(workspace)
        assert options["env"]["TMPDIR"] == str(options["cwd"])
        assert 0 < options["timeout"] <= 900

        def path(flag):
            return Path(argv[argv.index(flag) + 1])

        def ring(flag):
            key = path(flag)
            assert key.stat().st_mode & 0o077 == 0
            identifier = json.loads(key.read_bytes())["active"]
            rings[identifier] = key
            return identifier

        def ok(data=None):
            return CompletedProcess(argv, 0, json.dumps(data).encode(), b"")

        def reject(reason):
            name = "lite" if argv[1] == "lite" else "cli"
            stderr = f"antfly {name}: refused (error.{reason})\n".encode()
            return CompletedProcess(argv, 1, b"", stderr)

        if "init" in argv:
            assert ring("--file-keyring") == "writer"
            return ok()
        if "batch" in argv:
            record.update(json.loads(path("--file").read_bytes())["inserts"])
            return ok()
        if "backup" in argv and argv[1] == "lite":
            assert ring("--keyring") == "original"
            path("--out").write_bytes(original)
            return ok()
        if "verify" in argv:
            data = path("--input").read_bytes()
            key = ring("--keyring")
            if data == successor and key == "original":
                return reject("Unavailable")
            assert data == {"original": original, "replacement": successor}[key]
            return ok(
                dict(
                    _protection(key),
                    format="afe",
                    sha256=hashlib.sha256(data).hexdigest(),
                    size_bytes=len(data),
                    payload_bytes=5 if data == successor and fault == "payload" else 4,
                    payload_format="embedded",
                )
            )
        if "rekey" in argv:
            assert not rings["writer"].exists()
            assert ring("--new-keyring") == "replacement"
            if "0" * 64 in argv:
                if fault == "published":
                    path("--out").symlink_to("missing")
                if fault == "exit":
                    return CompletedProcess(argv, 2, b"", b"usage")
                return reject("BackupArtifactIntegrityMismatch")
            assert hashlib.sha256(original).hexdigest() in argv
            if "--cipher" in argv:
                return reject("UnsupportedBackupEncryption")
            path("--out").write_bytes(successor)
            return ok()
        if "restore" in argv:
            assert not rings["original"].exists()
            assert ring("--file-keyring") == "destination"
            assert ring("--keyring") == "replacement"
            archive = path("restore").read_bytes()
            if archive == original:
                if fault == "staging":
                    (path("--staging-dir") / "leak").touch()
                return reject("Unavailable")
            if archive == successor[:-1]:
                return reject("Unavailable" if fault == "reason" else "EndOfStream")
            assert archive == successor
            if hashlib.sha256(original).hexdigest() in argv:
                if fault == "destination":
                    path("--out").touch()
                return reject("SourceFileChanged")
            assert hashlib.sha256(successor).hexdigest() in argv
            path("--out").write_bytes(published)
            return ok()
        if "status" in argv and "--file-keyring" in argv:
            assert ring("--file-keyring") == "replacement"
            if fault == "replace":
                target = path("status")
                other = target.with_suffix(".new")
                other.write_bytes(published)
                other.replace(target)
            return reject("Unavailable")
        assert not rings["replacement"].exists()
        assert rings["destination"].exists()
        if "status" in argv:
            assert path("status").parent != rings["destination"].parent
            if fault == "unkeyed":
                return ok()
            return reject("LiteFileKeyRequired")
        if "lookup" in argv:
            assert "--readonly" in argv
            value = {} if fault == "canary" else record["record"]
            return ok({"found": True, "_id": "record", "_source": value})
        assert "inspect" in argv and path("--input").read_bytes() == published
        return ok(
            {
                "source": {
                    "format": "lite",
                    "sha256": hashlib.sha256(published).hexdigest(),
                    "file_protection": _protection("destination"),
                },
                "inventory": {"documents": 1},
                "completeness": {
                    "scan_complete": True,
                    "counts_complete": True,
                    "dependency_analysis_complete": fault != "incomplete",
                },
            }
        )

    monkeypatch.setattr(drills, "run_command", command)

    def run(inject=None):
        nonlocal fault
        fault = inject
        try:
            result = local_lite.exercise(binary, workspace)
            assert record["record"]["value"] not in json.dumps(result)
            return json.loads(json.dumps(result))
        finally:
            assert not list(workspace.iterdir())

    return run


def test_cold_replacement(exercise):
    report = exercise()
    local_lite.verify(report)
    assert len(report["rejections"]) == 8
    assert report["rejections"]["no_destination_key"] == "LiteFileKeyRequired"
    assert (
        report["lite_restore"]["file_protection"]["sha256"] == report["restored_sha256"]
    )


@pytest.mark.parametrize(
    "fault",
    [
        "exit",
        "reason",
        "published",
        "destination",
        "staging",
        "payload",
        "replace",
        "unkeyed",
        "canary",
        "incomplete",
    ],
)
def test_failed_operation_never_returns_evidence(exercise, fault):
    with pytest.raises(VerificationError):
        exercise(fault)


@pytest.mark.parametrize(
    ("path", "value"),
    [
        ("unexpected", {}),
        ("rejections.wrong_rekey_pin", "Unavailable"),
        ("rejections", {}),
        ("rekey_to_verified_archive_seconds", True),
        ("rekey_to_verified_restore_seconds", float("inf")),
        ("rekey_to_verified_restore_seconds", 0),
        ("document_sha256", "a" * 64),
        ("restored_sha256", "a" * 64),
        ("payload_bytes", True),
        ("payload_bytes", 1000),
        ("original_archive.key_dependency", None),
        ("archive.key_dependency.member", "f" * 32),
        ("archive.size_bytes", True),
        ("archive.payload_format", "managed_embedded"),
        ("archive.wrappers", []),
        ("lite_restore.file_key_required", 1),
        ("lite_restore.file_protection.key_dependency", None),
        ("lite_restore.file_protection.documents", True),
    ],
)
def test_replay_requires_complete_evidence(exercise, path, value):
    report = exercise()
    target = report
    *names, field = path.split(".")
    for name in names:
        target = target[name]
    target[field] = value
    with pytest.raises(ValueError):
        local_lite.verify(report)


def test_rewrap_cannot_qualify_as_rekey(exercise):
    report = exercise()
    stream_id = report["original_archive"]["stream_id"]
    report["archive"]["stream_id"] = stream_id
    report["archive"]["key_dependency"]["member"] = stream_id
    with pytest.raises(ValueError):
        local_lite.verify(report)


@pytest.mark.parametrize("archive", ["archive", "original_archive"])
def test_archive_cannot_stand_in_for_published_file(exercise, archive):
    report = exercise()
    digest = report[archive]["sha256"]
    report["restored_sha256"] = digest
    report["lite_restore"]["file_protection"]["sha256"] = digest
    with pytest.raises(ValueError):
        local_lite.verify(report)


def test_refuse_nonempty_workspace(tmp_path):
    existing = tmp_path / "existing"
    existing.write_text("keep")
    with pytest.raises(ValueError, match="empty"):
        local_lite.exercise(Path(__file__), tmp_path)
    assert existing.read_text() == "keep"
