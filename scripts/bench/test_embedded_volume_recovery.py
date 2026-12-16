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

"""Opt-in SDK recovery across independent encrypted backup and data volumes."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest
from directory_primary_encryption import write_keyring
from embedded_archive_restore import restore_directory
from lite_backup_encryption import archive_sha256, index_term

HERE = Path(__file__).resolve().parent


def test_restore_directory_is_exclusive_and_private(tmp_path):
    dest = tmp_path / "data"
    with restore_directory(tmp_path, dest) as work:
        assert not work.stat().st_mode & 0o077
        (work / "target.aflite").write_bytes(b"prior trial")
    with pytest.raises(FileExistsError), restore_directory(tmp_path, dest):
        pytest.fail("reused a previous trial")
    assert (dest / "target.aflite").read_bytes() == b"prior trial"
    with restore_directory(tmp_path, None) as ephemeral:
        assert ephemeral.is_dir()
    assert not ephemeral.exists()


def check_encrypted_bytes(path):
    marker = index_term(0).encode()
    with path.open("rb") as stream:
        tail = b""
        while chunk := stream.read(1024 * 1024):
            window = tail + chunk
            assert marker not in window
            tail = window[1 - len(marker) :]


def test_indexed_archive_across_volume_remounts(monkeypatch):
    monkeypatch.syspath_prepend(str(HERE.parents[1] / "zig/e2e/antfly"))
    from encrypted_volumes import encrypted_disk, volume_skip_reason

    if reason := volume_skip_reason():
        pytest.skip(reason)
    import antfly_embedded as af

    library = Path(os.environ["ANTFLY_LIBRARY"]).resolve(strict=True)
    library_digest = archive_sha256(library)
    rows = int(os.environ.get("ANTFLY_RESTORE_ROWS", "4096"))
    searches = min(rows, 512)
    trials = int(os.environ.get("ANTFLY_RESTORE_TRIALS", "1"))
    assert rows >= 2 and trials >= 1

    def run(tmp, *args):
        result = subprocess.run(
            [sys.executable, HERE / "embedded_archive_restore.py", *args],
            env={**os.environ, "TMPDIR": str(tmp), "TEMP": str(tmp), "TMP": str(tmp)},
            stdout=subprocess.PIPE,
            text=True,
            check=True,
        )
        return json.loads(result.stdout)

    with (
        encrypted_disk("afe-backup") as (backup, backup_offline),
        encrypted_disk("afe-data") as (data, data_offline),
    ):
        assert backup.stat().st_dev != data.stat().st_dev
        fixture = backup / "fixture"
        exported = run(
            backup,
            "prepare",
            fixture,
            "--encrypted-source",
            "--rows",
            str(rows),
            "--value-bytes",
            "2048",
            "--index-searches",
            str(searches),
        )
        info = json.loads((fixture / "fixture.json").read_text())
        assert info["rows"] == rows and info["index_searches"] == searches
        archive = fixture / "backup.afe"
        # The default recovery key must never be consulted during this drill.
        (fixture / "restore-key.json").unlink()
        digest = archive_sha256(archive)
        assert exported["archive_bytes"] == archive.stat().st_size
        with backup_offline():
            assert not archive.exists()
        assert archive_sha256(archive) == digest
        check_encrypted_bytes(archive)
        for trial in range(trials):
            with tempfile.TemporaryDirectory(dir=data) as tmp:
                root = Path(tmp)
                destination = root / "restored"
                metadata = root / "fixture.json"
                metadata.write_text(json.dumps(info))
                recovery = write_keyring(root / "recovery.json", "destination")
                wrong = write_keyring(root / "wrong.json", "destination")
                report = run(
                    root,
                    "restore",
                    fixture,
                    "--profile",
                    "--file-keyring",
                    recovery,
                    "--destination-dir",
                    destination,
                )
                target = destination / "target.aflite"
                assert target.stat().st_dev == data.stat().st_dev
                assert archive_sha256(archive) == digest
                with backup_offline():
                    with data_offline():
                        assert not target.exists()
                    assert not archive.exists()
                    assert target.stat().st_size == report["restored_file_bytes"]
                    with pytest.raises(
                        af.InvalidArgumentError, match="LiteFileKeyRequired"
                    ):
                        af.open_readonly(target)
                    with pytest.raises(
                        af.InvalidArgumentError, match="InvalidLiteFileCredentials"
                    ):
                        af.open_readonly(target, file_keyring=wrong)
                    # A new interpreter has no connection cache and its peak RSS
                    # excludes generation construction and the restore worker.
                    reopened = run(
                        root,
                        "reopen",
                        target,
                        "--fixture",
                        metadata,
                        "--file-keyring",
                        recovery,
                    )
                    assert reopened["segments"] == report["segments"]
                    assert reopened["search"]["queries_per_batch"] == searches
                    assert (
                        0
                        < reopened["peak_through_search_bytes"]
                        <= reopened["peak_rss_bytes"]
                    )
                    check_encrypted_bytes(target)
                assert archive_sha256(archive) == digest
                assert archive_sha256(library) == library_digest
                print(
                    json.dumps(
                        {
                            "trial": trial,
                            "library_sha256": library_digest,
                            "archive_sha256": digest,
                            "export": exported,
                            "restore": report,
                            "remounted": reopened,
                        }
                    )
                )
