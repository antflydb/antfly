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
import sys
from pathlib import Path

import pytest
from test_file_encryption import write_ring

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
        opts = {"storage": af.Storage.DIRECTORY}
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
    options = {"storage": af.Storage.DIRECTORY}
    credentials = []
    if protected:
        source_ring = write_ring(tmp_path / "source.json")
        options.update(directory_owner="source", directory_keyring=source_ring)
        credentials = ["--source-keyring", "source", source_ring]
    with af.open(source, **options) as root:
        root.create_table("reports", {})
        with root.open_table("reports") as table:
            table.batch_json({"inserts": {row: {"body": "historical observation"}}})

    command = [binary, "storage", "export-encrypted-directory", source, archive, wrapping]
    monkeypatch.setenv("ANTFLY_BACKUP_WRITE_CIPHER", "aes256-gcm")
    if protected:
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

    restored = subprocess.run(
        [binary, "storage", "restore-encrypted-directory", archive, target, wrapping, "target", recipient],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert restored.returncode == 0, restored.stderr
    archive.unlink()
    wrapping.unlink()
    if protected:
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


@pytest.mark.parametrize("historical", [False, True], ids=["current-writer", "historical-writer"])
def test_cli_migrates_directory_and_recovers_indexes(require_native, tmp_path, historical):
    current_cli = os.environ.get("ANTFLY_BIN")
    if not current_cli:
        pytest.skip("set ANTFLY_BIN to the packaged CLI")
    runner = Path(current_cli).resolve(strict=True)
    source_env = {**os.environ, "PYTHONPATH": str(Path(af.__file__).resolve().parents[1])}
    source_format = "paged_vector_metadata"
    if historical:
        historical_sdk = os.environ.get("ANTFLY_HISTORICAL_DIRECTORY_SDK")
        historical_library = os.environ.get("ANTFLY_HISTORICAL_DIRECTORY_LIBRARY")
        if not (historical_sdk and historical_library):
            pytest.skip("set ANTFLY_HISTORICAL_DIRECTORY_SDK and ANTFLY_HISTORICAL_DIRECTORY_LIBRARY")
        source_format = os.environ.get("ANTFLY_HISTORICAL_DIRECTORY_FORMAT", "text")
        assert source_format in ("primary", "text")
        source_env.update(
            PYTHONPATH=str(Path(historical_sdk).resolve(strict=True)),
            ANTFLY_LIBRARY=str(Path(historical_library).resolve(strict=True)),
        )

    source, target = tmp_path / "source", tmp_path / "destination"
    archive = tmp_path / "migration.afe"
    source_ring = write_ring(tmp_path / "source.json")
    archive_ring = write_ring(tmp_path / "archive.json")
    destination_ring = write_ring(tmp_path / "destination.json")
    row_id = "historical-" + secrets.token_hex(24)
    text = "migrationterm" + secrets.token_hex(12)

    def cli(*args):
        result = subprocess.run([runner, *args], capture_output=True, text=True, timeout=60)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    writer = """
import json
from pathlib import Path
import sys
import antfly_embedded as af

source, source_ring, archive, archive_ring, row_id, text = sys.argv[1:]
with af.open(source, storage=af.Storage.DIRECTORY, directory_keyring=source_ring, directory_owner="historical") as root:
    root.create_table("reports", {})
    with root.open_table("reports") as table:
        table.add_index({"name": "terms", "kind": "sparse_vector", "config_json": json.dumps({"field": "sparse_embedding", "external": True})})
        table.batch([
            af.WriteIntent(key=key, value=json.dumps({"body": text, "_embeddings": {"terms": {"indices": [7], "values": [weight]}}}).encode())
            for key, weight in [(row_id, 3.0), ("runner-up", 2.0)]
        ], timestamp=1)
        table.run_until_idle()
    root.backup_to_file(Path(archive), keyring=Path(archive_ring))
"""
    seeded = subprocess.run(
        [sys.executable, "-c", writer, source, source_ring, archive, archive_ring, row_id, text],
        env=source_env,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert seeded.returncode == 0, seeded.stderr
    receipt = cli("storage", "verify-directory-key", source / "directory.key", "historical", source_ring)
    assert receipt["index_format"] == source_format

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
    assert all(
        protected_segment(contents) == (source_format != "primary") for contents in source_text_segments.values()
    )
    if source_format == "primary":
        assert any(text.encode() in contents for contents in source_text_segments.values())
    if historical:
        assert any(
            row_id.encode() in path.read_bytes()
            for path in source.rglob("*")
            if path.is_file() and "terms" in path.parts
        ), "historical sparse tree must contain the cleartext test row ID"
    assert row_id.encode() not in archive.read_bytes()

    migrations = [(archive, target)]
    if historical:
        exported = tmp_path / "cli-export.afe"
        source_envelope = (source / "directory.key").read_bytes()
        assert cli(
            "storage",
            "export-encrypted-directory",
            source,
            exported,
            archive_ring,
            "--source-keyring",
            "historical",
            source_ring,
        ) == {"format": "afe", "path": str(exported)}
        sealed = exported.read_bytes()
        assert row_id.encode() not in sealed and text.encode() not in sealed
        assert (source / "directory.key").read_bytes() == source_envelope
        migrations.append((exported, tmp_path / "exported-destination"))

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
    for input_archive, destination in migrations:
        cli(
            "storage",
            "restore-encrypted-directory",
            input_archive,
            destination,
            archive_ring,
            "recipient",
            destination_ring,
        )
        input_archive.unlink()
    archive_ring.unlink()

    assert text_segments(source) == source_text_segments
    markers = (row_id.encode(), text.encode())
    for _, destination in migrations:
        receipt = cli("storage", "verify-directory-key", destination / "directory.key", "recipient", destination_ring)
        assert receipt["index_format"] == "paged_vector_metadata"
        assert all(protected_segment(contents) for contents in text_segments(destination).values())
        with (
            af.open(
                destination,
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
            full_text = table.search({"full_text_search": {"match": {"field": "body", "text": text}}, "limit": 2})
            assert {hit["_id"] for hit in full_text["responses"][0]["hits"]["hits"]} == {row_id, "runner-up"}
        exposed = []
        for path in destination.rglob("*"):
            if path.is_file():
                contents = path.read_bytes()
                if any(marker in contents for marker in markers):
                    exposed.append(str(path.relative_to(destination)))
        assert not exposed, exposed
