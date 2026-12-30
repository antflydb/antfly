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

import json
import os
import secrets
import subprocess
from pathlib import Path

import pytest
from test_file_encryption import DirectoryOptions, write_ring

import antfly_embedded as af


@pytest.mark.parametrize(
    ("source_protected", "target_protected"),
    [
        pytest.param(False, False, id="ordinary-control"),
        pytest.param(True, True, id="enrolled-directory"),
        pytest.param(False, True, id="plaintext-migration"),
    ],
)
def test_directory_sparse_index_restore_and_cold_search(require_native, tmp_path, source_protected, target_protected):
    marker = "record-" + secrets.token_hex(24)
    source, target = tmp_path / "src", tmp_path / "dst"
    archive = tmp_path / "backup.afe"
    archive_ring = write_ring(tmp_path / "archive.json")

    def options(name, protected):
        opts: DirectoryOptions = {"storage": af.Storage.DIRECTORY}
        if protected:
            ring = tmp_path / f"{name}.json"
            if not ring.exists():
                write_ring(ring)
            opts.update(directory_keyring=ring, directory_owner=name)
        return opts

    def search(table):
        result = table.search(
            {"embeddings": {"terms": {"indices": [7], "values": [1.0]}}, "indexes": ["terms"], "limit": 2}
        )
        return [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]

    def check(directory, protected):
        # Include journal and manifest sidecars as well as sealed sorted runs.
        files = [p for p in directory.rglob("*") if p.is_file()]
        exposed = [str(p.relative_to(directory)) for p in files if marker.encode() in p.read_bytes()]
        if protected:
            assert not exposed, exposed
        else:
            assert any("terms" in path for path in exposed), exposed

    src = options("source", source_protected)
    dst = options("target", target_protected)
    with af.open(source, **src) as root:
        root.create_table("reports", {})
        with root.open_table("reports") as table:
            table.add_index(
                {
                    "name": "terms",
                    "kind": "sparse_vector",
                    "config_json": json.dumps({"field": "sparse_embedding", "external": True}),
                }
            )
            table.batch(
                [
                    af.WriteIntent(
                        key=key,
                        value=json.dumps(
                            {"title": "report", "_embeddings": {"terms": {"indices": [7], "values": [weight]}}}
                        ).encode(),
                    )
                    for key, weight in [(marker, 3.0), ("runner-up", 2.0)]
                ],
                timestamp=1,
            )
            table.run_until_idle()
            assert search(table) == [marker, "runner-up"]
        root.backup_to_file(archive, keyring=archive_ring)
    check(source, source_protected)
    assert marker.encode() not in archive.read_bytes()
    with af.open(source, **src) as root, root.open_table("reports") as table:
        assert search(table) == [marker, "runner-up"]
    with af.open(target, **dst) as root:
        root.import_encrypted_file(archive, keyring=archive_ring)
    if source_protected:
        (tmp_path / "source.json").unlink()
    if target_protected:
        with pytest.raises(af.errors.AntflyError):
            af.open(target, storage=af.Storage.DIRECTORY, directory_keyring=archive_ring, directory_owner="target")
    with af.open(target, **dst) as root, root.open_table("reports") as table:
        assert search(table) == [marker, "runner-up"]
    check(target, target_protected)


@pytest.mark.parametrize("protected", [False, True], ids=["plaintext", "enrolled"])
def test_cli_exports_stopped_directory_for_protected_restore(require_native, tmp_path, monkeypatch, protected):
    binary = os.environ.get("ANTFLY_BIN")
    if not binary:
        pytest.skip("set ANTFLY_BIN to the packaged CLI")
    source, target = tmp_path / "source", tmp_path / "destination"
    archive = tmp_path / "migration.afe"
    wrapping = write_ring(tmp_path / "archive.json")
    recipient = write_ring(tmp_path / "recipient.json")
    row = "migration-" + secrets.token_hex(16)
    options: DirectoryOptions = {"storage": af.Storage.DIRECTORY}
    credentials = []
    source_ring = write_ring(tmp_path / "source.json") if protected else None
    if source_ring is not None:
        options.update(directory_owner="source", directory_keyring=source_ring)
        credentials = ["--source-keyring", "source", source_ring]
    with af.open(source, **options) as root:
        root.create_table("reports", {})
        with root.open_table("reports") as table:
            table.batch_json({"inserts": {row: {"body": "historical observation"}}})

    command = [binary, "storage", "export-encrypted-directory", source, archive, wrapping]
    monkeypatch.setenv("ANTFLY_BACKUP_WRITE_CIPHER", "aes256-gcm")
    if source_ring is not None:
        wrong_owner = subprocess.run(
            [*command, "--source-keyring", "other-owner", source_ring],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert wrong_owner.returncode != 0
        assert not archive.exists()
    exported = subprocess.run([*command, *credentials], capture_output=True, text=True, timeout=60)
    assert exported.returncode == 0, exported.stderr
    assert json.loads(exported.stdout) == {"format": "afe", "path": str(archive)}
    sealed = archive.read_bytes()
    assert row.encode() not in sealed
    verified = subprocess.run(
        [binary, "--no-agent", "--output", "json", "backup", "verify", "--input", archive, "--keyring", wrapping],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert verified.returncode == 0, verified.stderr
    assert json.loads(verified.stdout)["cipher"] == "aes256-gcm"
    duplicate = subprocess.run([*command, *credentials], capture_output=True, text=True, timeout=60)
    assert duplicate.returncode != 0
    assert archive.read_bytes() == sealed

    restore = [binary, "storage", "restore-encrypted-directory", archive, target, wrapping, "target", recipient]
    pin = json.loads(verified.stdout)["sha256"]
    for invalid in (["0" * 64], [pin[:-1]], [pin, "--source-sha256", pin]):
        denied = subprocess.run([*restore, "--source-sha256", *invalid], capture_output=True, timeout=60)
        assert denied.returncode and not denied.stdout
        assert not target.exists()
        assert not list(tmp_path.glob("destination.restore-stage-*"))
    restored = subprocess.run(
        [*restore, "--source-sha256", pin],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert restored.returncode == 0, restored.stderr
    archive.unlink()
    wrapping.unlink()
    if source_ring is not None:
        source_ring.unlink()
    with (
        af.open(
            target,
            storage=af.Storage.DIRECTORY,
            mode=af.OpenMode.READONLY,
            directory_owner="target",
            directory_keyring=recipient,
        ) as root,
        root.open_table("reports") as table,
    ):
        assert table.lookup(row) == {"body": "historical observation"}


@pytest.mark.parametrize("source_protected", [False, True], ids=["plaintext-migration", "enrolled-backup"])
def test_cli_exports_directory_and_recovers_indexes(require_native, tmp_path, source_protected):
    current_cli = os.environ.get("ANTFLY_BIN")
    if not current_cli:
        pytest.skip("set ANTFLY_BIN to the packaged CLI")
    runner = Path(current_cli).resolve(strict=True)
    source, target = tmp_path / "source", tmp_path / "destination"
    archive = tmp_path / "migration.afe"
    archive_ring = write_ring(tmp_path / "archive.json")
    destination_ring = write_ring(tmp_path / "destination.json")
    source_ring = write_ring(tmp_path / "source.json") if source_protected else None
    source_credentials = {"directory_keyring": source_ring, "directory_owner": "writer"} if source_ring else {}
    row_id = "original-" + secrets.token_hex(24)
    term = "migrationterm" + secrets.token_hex(12)

    def cli(*args):
        result = subprocess.run([runner, *args], capture_output=True, text=True, timeout=60)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    with af.open(source, storage=af.Storage.DIRECTORY, **source_credentials) as root:
        root.create_table("reports", {})
        with root.open_table("reports") as table:
            table.add_index(
                {
                    "name": "terms",
                    "kind": "sparse_vector",
                    "config_json": json.dumps({"field": "sparse_embedding", "external": True}),
                }
            )
            table.batch(
                [
                    af.WriteIntent(
                        key=key,
                        value=json.dumps(
                            {"body": term, "_embeddings": {"terms": {"indices": [7], "values": [weight]}}}
                        ).encode(),
                    )
                    for key, weight in [(row_id, 3.0), ("runner-up", 2.0)]
                ],
                timestamp=1,
            )
            table.run_until_idle()

    def text_segments(directory):
        segments = {
            path: path.read_bytes()
            for path in directory.rglob("*.seg")
            if path.parent.name == "segments" and path.parent.parent.name == "full_text_index_v0"
        }
        assert segments, f"no full-text segments in {directory}"
        return segments

    def protected_segment(contents):
        return len(contents) >= 84 and contents[-84:-79] == b"AFSR\x01"

    source_text_segments = text_segments(source)
    assert all(protected_segment(data) == source_protected for data in source_text_segments.values())
    source_args = ["--source-keyring", "writer", source_ring] if source_ring else []
    assert cli("storage", "export-encrypted-directory", source, archive, archive_ring, *source_args) == {
        "format": "afe",
        "path": str(archive),
    }
    markers = (row_id.encode(), term.encode())
    sealed = archive.read_bytes()
    assert all(marker not in sealed for marker in markers)
    if source_ring:
        source_ring.unlink()

    rejected = subprocess.run(
        [
            runner,
            "storage",
            "restore-encrypted-directory",
            archive,
            target,
            destination_ring,
            "recipient",
            destination_ring,
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert rejected.returncode != 0
    assert not target.exists()
    cli("storage", "restore-encrypted-directory", archive, target, archive_ring, "recipient", destination_ring)
    archive.unlink()
    archive_ring.unlink()

    assert text_segments(source) == source_text_segments
    receipt = cli("storage", "verify-directory-key", target / "directory.key", "recipient", destination_ring)
    assert receipt["index_format"] == "graph"
    assert all(protected_segment(data) for data in text_segments(target).values())
    with (
        af.open(
            target,
            storage=af.Storage.DIRECTORY,
            mode=af.OpenMode.READONLY,
            directory_keyring=destination_ring,
            directory_owner="recipient",
        ) as root,
        root.open_table("reports") as table,
    ):
        sparse = table.search(
            {"embeddings": {"terms": {"indices": [7], "values": [1.0]}}, "indexes": ["terms"], "limit": 2}
        )
        assert [hit["_id"] for hit in sparse["responses"][0]["hits"]["hits"]] == [row_id, "runner-up"]
        full_text = table.search({"full_text_search": {"match": {"field": "body", "text": term}}, "limit": 2})
        assert {hit["_id"] for hit in full_text["responses"][0]["hits"]["hits"]} == {row_id, "runner-up"}
    for path in target.rglob("*"):
        if path.is_file():
            contents = path.read_bytes()
            assert all(marker not in contents for marker in markers), path.relative_to(target)
