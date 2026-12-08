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

"""Offline inspection must cover the whole standalone Lite catalog (#1212)."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
from pathlib import Path

import pytest
import requests
from conftest import DEFAULT_ANTFLY_BIN, StandaloneAntflyServer, resolve_binary_path

# Server ownership is dynamic/direct, outside static fixture inference.
pytestmark = pytest.mark.e2e_resource("antfly_process")


def test_inspect_standalone_lite_tables_and_dependencies(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, storage_engine="lite")
    failed = True
    try:
        for name, indexes in (
            ("first", {}),
            (
                "later",
                {"vec": {"type": "embeddings", "external": True, "dimension": 2}},
            ),
        ):
            response = requests.post(
                server.api_url + f"/tables/{name}",
                json={"indexes": indexes},
                timeout=30,
            )
            assert response.ok, response.text
            response = requests.post(
                server.api_url + f"/tables/{name}/batch",
                json={"inserts": {"row1": {"body": name}}, "sync_level": "full_index"},
                timeout=30,
            )
            assert response.ok, response.text
        server.pause()
        source = server.root / "db.aflite"
        before = hashlib.sha256(source.read_bytes()).hexdigest()
        capabilities = tmp_path / "capabilities.json"
        capabilities.write_text(
            json.dumps({"version": 1, "configuration_id": "test", "requirements": []})
        )
        original = None
        for flags in (
            [],
            ["--no-agent"],
            ["--agent"],
            ["--agent", "--output", "table"],
            ["--agent", "--output", "compact"],
            ["--agent", "--fingerprint", "ordered"],
            ["--agent", "--display-cell-bytes", "1", "--display-bytes", "1024"],
        ):
            result = subprocess.run(
                [
                    binary,
                    *flags,
                    "backup",
                    "inspect",
                    "--input",
                    str(source),
                    "--destination-capabilities",
                    str(capabilities),
                ],
                text=True,
                capture_output=True,
                timeout=60,
                check=True,
                env={
                    **os.environ,
                    "ANTFLY_URL": "://invalid-server-url",
                    "ANTFLY_AGENT_MODE": "0",
                },
            )
            if original is None:
                original = result.stdout
            assert result.stdout == original, (
                "presentation policy changed the inspection artifact"
            )
            report = json.loads(result.stdout)
            assert report["completeness"]["scan_complete"], report
            assert report["inventory"]["documents"] == 2, report
            assert report["inventory"]["shards"] == 2, report
            assert any(
                r["kind"] == "model" for r in report["inventory"]["requirements"]
            ), report
            assert report["compatibility"]["verdict"] != "compatible", report
            assert report["source"]["sha256"] == before
            assert hashlib.sha256(source.read_bytes()).hexdigest() == before
        failed = False
    finally:
        server.stop(test_failed=failed)


def test_inspect_postgres_source_requires_exact_future_ingestion_evidence(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, storage_engine="lite")
    failed = True
    try:
        # No source connection is made: the secret is deliberately unavailable.
        # Its declarative dependency must still be inventoried before reconcile.
        response = requests.post(
            server.api_url + "/tables/cdc",
            json={
                "replication_sources": [
                    {
                        "type": "postgres",
                        "dsn": "${secret:review-private-pg}",
                        "postgres_table": "public.users",
                    }
                ]
            },
            timeout=30,
        )
        assert response.ok, response.text
        server.pause()
        source = server.root / "db.aflite"
        before = hashlib.sha256(source.read_bytes()).hexdigest()
        capabilities = tmp_path / "capabilities.json"

        def inspect(requirements):
            capabilities.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "configuration_id": "test",
                        "requirements": requirements,
                    }
                )
            )
            result = subprocess.run(
                [
                    binary,
                    "backup",
                    "inspect",
                    "--input",
                    str(source),
                    "--destination-capabilities",
                    str(capabilities),
                ],
                text=True,
                capture_output=True,
                timeout=60,
                check=True,
            )
            assert "review-private-pg" not in result.stdout + result.stderr
            report = json.loads(result.stdout)
            assert report["completeness"]["scan_complete"], report
            assert report["completeness"]["dependency_analysis_complete"], report
            return report

        report = inspect([])
        assert report["compatibility"]["verdict"] == "unknown", report
        requirements = report["inventory"]["requirements"]
        assert (
            len(requirements) == 1 and requirements[0]["kind"] == "replication_source"
        ), report
        capability = {
            "requirement_sha256": requirements[0]["sha256"],
            "supported": True,
        }
        report = inspect([capability])
        assert report["compatibility"]["verdict"] == "blocked", report
        capability["future_ingestion"] = True
        report = inspect([capability])
        assert report["compatibility"]["verdict"] == "compatible", report
        assert hashlib.sha256(source.read_bytes()).hexdigest() == before
        failed = False
    finally:
        server.stop(test_failed=failed)


def test_encrypted_backup_recovery_after_wrapping_key_rotation(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    fixture = (
        Path(__file__).resolve().parents[2]
        / "pkg/antfly-embedded/src/storage/testdata/v02-server/portable.afb"
    )
    original = tmp_path / "original.afe"
    rotated = tmp_path / "rotated.afe"
    damaged = tmp_path / "damaged.afe"

    def recovery_key(name):
        path = tmp_path / f"{name}.json"
        path.write_text(
            json.dumps(
                {
                    "active": name,
                    "keys": [{"id": name, "key": os.urandom(32).hex()}],
                }
            )
        )
        path.chmod(0o600)
        return path

    def backup(*args, check=True):
        return subprocess.run(
            [binary, "backup", *map(str, args)],
            cwd=tmp_path,
            capture_output=True,
            check=check,
            timeout=30,
        )

    def inspect(path, *args):
        return json.loads(backup("inspect", "--input", path, *args).stdout)

    old = recovery_key("old")
    new = recovery_key("new")
    baseline = inspect(fixture)
    assert baseline["completeness"]["scan_complete"]
    backup("encrypt", "--input", fixture, "--out", original, "--keyring", old)
    assert inspect(original)["completeness"]["failure_code"] == "backup_key_required"
    backup(
        "rewrap",
        "--input",
        original,
        "--out",
        rotated,
        "--keyring",
        old,
        "--new-keyring",
        new,
    )
    assert (
        inspect(rotated, "--keyring", old)["completeness"]["failure_code"]
        == "backup_key_unavailable"
    )
    rekeyed = tmp_path / "rekeyed.afe"
    backup(
        "rekey",
        "--input",
        original,
        "--out",
        rekeyed,
        "--keyring",
        old,
        "--new-keyring",
        new,
        "--cipher",
        "aes256-gcm",
    )

    def cipher(path, key):
        return json.loads(backup("verify", "--input", path, "--keyring", key).stdout)[
            "cipher"
        ]

    assert cipher(original, old) == "xchacha20-poly1305"
    assert cipher(rekeyed, new) == "aes256-gcm"

    def frames(path):
        raw = path.read_bytes()
        envelope_len = int.from_bytes(raw[26:30], "little")
        return raw[10:26], raw[30 + envelope_len :]

    assert frames(original) == frames(rotated)
    assert all(
        before != after
        for before, after in zip(frames(original), frames(rekeyed), strict=True)
    )
    assert (
        inspect(rekeyed, "--keyring", old)["completeness"]["failure_code"]
        == "backup_key_unavailable"
    )
    no_scratch = tmp_path / "scratch-unavailable"
    no_scratch.write_bytes(b"reserved")
    assert inspect(rekeyed, "--keyring", new, "--staging-dir", no_scratch) == baseline
    old.unlink()
    assert inspect(rotated, "--keyring", new, "--staging-dir", no_scratch) == baseline
    assert no_scratch.read_bytes() == b"reserved"

    blob = bytearray(rotated.read_bytes())
    blob[-1] ^= 0x40
    damaged.write_bytes(blob)
    invalid = inspect(damaged, "--keyring", new)
    assert invalid["completeness"]["failure_code"] == "encrypted_input_invalid"
    assert not invalid["completeness"]["scan_complete"]
    unpublished = tmp_path / "unpublished.afe"
    assert (
        backup(
            "rewrap",
            "--input",
            damaged,
            "--out",
            unpublished,
            "--keyring",
            new,
            "--new-keyring",
            new,
            check=False,
        ).returncode
        != 0
    )
    assert not unpublished.exists()
    assert (
        backup(
            "rekey",
            "--input",
            damaged,
            "--out",
            unpublished,
            "--keyring",
            new,
            "--new-keyring",
            new,
            check=False,
        ).returncode
        != 0
    )
    assert not unpublished.exists()
    assert not list(tmp_path.glob(".antfly-restore-*"))
    assert not list(tmp_path.glob("*.partial-*"))


def test_lite_encrypted_export_restore_and_import(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))

    def lite(*args, check=True):
        return subprocess.run(
            [binary, "lite", *map(str, args)],
            cwd=tmp_path,
            capture_output=True,
            check=check,
            timeout=30,
        )

    key = tmp_path / "key.json"
    key.write_text(
        json.dumps(
            {"active": "lite", "keys": [{"id": "lite", "key": os.urandom(32).hex()}]}
        )
    )
    key.chmod(0o600)
    source = tmp_path / "source.aflite"
    archive = tmp_path / "backup.afe"
    batch = tmp_path / "batch.json"
    query = tmp_path / "query.json"
    value = "private-document-marker-459"
    batch.write_text(json.dumps({"inserts": {"doc": {"message": value}}}))
    query.write_text(json.dumps({"full_text_search": {"match_all": {}}}))
    lite("init", source)
    lite("batch", source, "--file", batch)
    lite("run-until-idle", source)
    result = lite("backup", source, "--out", archive, "--keyring", key)
    assert json.loads(result.stdout)["format"] == "afe"
    assert value.encode() not in archive.read_bytes()
    assert (
        lite(
            "backup", source, "--out", archive, "--keyring", key, check=False
        ).returncode
        != 0
    )
    source.unlink()
    restored = tmp_path / "restored.aflite"
    imported = tmp_path / "imported.aflite"
    # A regular file cannot contain plaintext staging files or a companion.
    scratch = tmp_path / "scratch"
    scratch.write_bytes(b"reserved")
    restore_args = ("--keyring", key, "--staging-dir", scratch)
    lite("restore", archive, "--out", restored, *restore_args)
    lite("init", imported)
    lite("import", imported, "--from", archive, *restore_args)
    for db in (restored, imported):
        result = json.loads(lite("query", db, "--file", query).stdout)
        assert result["responses"][0]["hits"]["hits"][0]["_id"] == "doc"
    damaged = tmp_path / "bad.afe"
    before = hashlib.sha256(restored.read_bytes()).digest()
    ciphertext = archive.read_bytes()
    for malformed in (
        ciphertext[:-1],
        ciphertext + b"x",
        ciphertext[:-1] + bytes([ciphertext[-1] ^ 1]),
    ):
        damaged.write_bytes(malformed)
        failed = lite(
            "restore",
            damaged,
            "--out",
            restored,
            "--replace",
            *restore_args,
            check=False,
        )
        assert failed.returncode != 0
        assert hashlib.sha256(restored.read_bytes()).digest() == before
    assert scratch.read_bytes() == b"reserved"
    assert not list(tmp_path.glob(".antfly-restore-*"))
