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
from pathlib import Path

import pytest
import verify_gcs_backup_recovery as gcs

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
        key = KEY_VERSION
        error = None
        downloads = 0

        def metadata(self, path, params):
            if path == BUCKET:
                return {
                    "name": "tenant-backups",
                    "projectNumber": self.project_number,
                    "timeCreated": "2026-05-01T09:00:00Z",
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
                yield io.BytesIO(self.payload)

    storage = Storage()
    monkeypatch.setattr(gcs, "gcs_access_token", lambda: "workload-token")
    monkeypatch.setattr(gcs, "gcs_client", lambda token: storage.metadata)
    monkeypatch.setattr(gcs, "gcs_response", storage.read)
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
        "antfly": root / "antfly",
        "archive-keyring": archive_keyring,
        "file-keyring": file_keyring,
        "scratch-dir": scratch,
        **overrides,
    }
    return [arg for name, value in fields.items() for arg in ("--" + name, str(value))]


@pytest.mark.parametrize(
    "fault", ["generation", "project", "key", "overlong", "truncated", "changed"]
)
def test_invalid_gcs_media_never_reaches_archive_restore(
    tmp_path, capsys, provider, monkeypatch, fault
):
    if fault == "generation":
        provider.generation = "1746201600000001"
    elif fault == "project":
        provider.project_number = "56789"
    elif fault == "key":
        provider.key = KEY.replace("/storage", "/other")
    else:
        provider.error = fault
    monkeypatch.setattr(
        gcs, "recovery_cli", lambda *_: pytest.fail("unexpected Antfly call")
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


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_BIN"), reason="requires the packaged Antfly CLI"
)
def test_recover_pinned_generation_with_packaged_antfly(tmp_path, capsys, provider):
    cli = Path(os.environ["ANTFLY_BIN"]).resolve()
    writer, archive_key, file_key = (
        keyring(tmp_path, name) for name in ("writer", "archive", "file")
    )
    source, backup = tmp_path / "source.aflite", tmp_path / "captured.afe"
    row = {"body": "café", "id": secrets.token_hex(16)}
    batch = tmp_path / "write.json"
    batch.write_text(json.dumps({"inserts": {"canary": row}}))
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
    overrides = {"antfly": cli, "document-sha256": digest, "kms-key": KEY_VERSION}
    assert (
        gcs.main(
            arguments(tmp_path, provider.payload, archive_key, file_key, **overrides)
        )
        == 0
    )
    report = json.loads(capsys.readouterr().out)
    assert report["archive"]["cipher"] == "aes256-gcm"
    assert report["archive"]["wrapping_key_id"] == "archive"
    assert report["generation"] == GENERATION
    assert report["kms_key_name"] == KEY_VERSION
    assert report["lite_restore"] == {
        "document_sha256": digest,
        "file_key_required": True,
    }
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
