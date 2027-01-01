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

    def transform(operation, source, destination, *options):
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        args = (
            operation,
            "--input",
            source,
            "--out",
            destination,
            "--keyring",
            old,
            *options,
        )
        for flags, error in (
            (("0" * 64,), b"BackupArtifactIntegrityMismatch"),
            (("z" * 64,), b"InvalidArguments"),
            ((digest[:-1],), b"InvalidArguments"),
            ((digest, "--source-sha256", digest), b"DuplicateArgument"),
            ((digest, "--deadline-ms", "0"), b"InvalidArguments"),
            ((digest, "--deadline-ms", "+1"), b"InvalidArguments"),
            (
                (digest, "--deadline-ms", "10", "--deadline-ms", "20"),
                b"DuplicateArgument",
            ),
        ):
            refused = backup(*args, "--source-sha256", *flags, check=False)
            assert refused.returncode != 0 and error in refused.stderr, refused.stderr
            assert not destination.exists()
            assert not list(tmp_path.glob("*.partial-*"))
        backup(*args, "--source-sha256", digest.upper(), "--deadline-ms", "30000")
        assert hashlib.sha256(source.read_bytes()).hexdigest() == digest

    transform("encrypt", fixture, original)
    assert inspect(original)["completeness"]["failure_code"] == "backup_key_required"
    transform("rewrap", original, rotated, "--new-keyring", new)
    assert (
        inspect(rotated, "--keyring", old)["completeness"]["failure_code"]
        == "backup_key_unavailable"
    )
    rekeyed = tmp_path / "rekeyed.afe"
    transform(
        "rekey", original, rekeyed, "--new-keyring", new, "--cipher", "aes256-gcm"
    )

    def cipher(path, key):
        return json.loads(backup("verify", "--input", path, "--keyring", key).stdout)[
            "cipher"
        ]

    assert cipher(original, old) == "aes256-gcm"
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

    def check_rotated_archive(path, payload_cipher):
        # Inspection describes the original plaintext inventory and the exact
        # outer stream that a recovery operator must retain and decrypt.
        ciphertext = path.read_bytes()
        stream_id = frames(path)[0].hex()
        protection = {
            "cipher": payload_cipher,
            "ciphertext_sha256": hashlib.sha256(ciphertext).hexdigest(),
            "ciphertext_size_bytes": len(ciphertext),
            "envelope_cipher": "aes256-gcm",
            "stream_id": stream_id,
            "wrapping_key_id": "new",
            "key_dependency": {
                "version": 1,
                "revision": 1,
                "scope": "antfly/backup-stream-key/v1",
                "role": "backup_stream",
                "cipher": "aes256-gcm",
                "key_reference": "new",
                "key_version": None,
                "member": stream_id,
                "recovery": "restore_and_read",
            },
        }
        expected = {
            **baseline,
            "source": {**baseline["source"], "archive_protection": protection},
        }
        assert inspect(path, "--keyring", new, "--staging-dir", no_scratch) == expected

    assert baseline["source"]["archive_protection"] is None
    check_rotated_archive(rekeyed, "aes256-gcm")
    old.unlink()
    check_rotated_archive(rotated, "aes256-gcm")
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


def test_offline_repository_manifest_signatures(tmp_path):
    openssl_library = os.environ.get("ANTFLY_PQ_OPENSSL_LIBRARY")
    if not openssl_library:
        pytest.skip("set ANTFLY_PQ_OPENSSL_LIBRARY to the OpenSSL 3.5+ libcrypto path")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL", "openssl")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))

    def crypto(*args):
        return subprocess.run(
            [openssl, *map(str, args)], check=True, capture_output=True, timeout=60
        ).stdout

    def cli(*args, check=True):
        return subprocess.run(
            [binary, "backup", *map(str, args)],
            check=check,
            capture_output=True,
            timeout=60,
            env={**os.environ, "ANTFLY_URL": "://invalid-server-url"},
        )

    schemes = (
        ("mldsa", "ML-DSA-87", 2592),
        ("slhdsa", "SLH-DSA-SHA2-256s", 64),
    )

    def generate_policy(directory, generation):
        policy = {"version": 1, "repository_id": "a4" * 32, "generation": generation}
        for name, algorithm, public_bytes in schemes:
            key = directory / f"{name}.pem"
            crypto("genpkey", "-algorithm", algorithm, "-out", key)
            der = crypto("pkey", "-in", key, "-pubout", "-outform", "DER")
            policy[f"{name}_public_key"] = der[-public_bytes:].hex()
        return policy

    def expected_trust(document, signatures):
        return {
            "repository_id": document["repository_id"],
            "generation": document["generation"],
            **{
                f"{name}_key_sha256": hashlib.sha256(
                    bytes.fromhex(document[f"{name}_public_key"])
                ).hexdigest()
                for name, _, _ in schemes
            },
            "signature_set_sha256": hashlib.sha256(signatures.read_bytes()).hexdigest(),
        }

    policy = generate_policy(tmp_path, 42)
    object_digest = hashlib.sha256(b"inventory test").hexdigest()
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "schema_version": 2,
                "backup_id": "retained",
                "table_id": 1,
                "table_name": "patients",
                "catalog_sha256": object_digest,
                "representation": "portable",
                "mode": "full",
                "parent_manifest_sha256": None,
                "created_at_unix_ns": 42,
                "compatibility": {
                    "min_afb_reader": 2,
                    "storage_engine": "",
                    "min_antfly_version": "",
                },
                "compression": "none",
                "encryption": None,
                "shards": [
                    {
                        "group_id": 7,
                        "start_key_base64": "",
                        "end_key_base64": None,
                        "object_paths": ["catalog.afe"],
                        "capture_revision": 8,
                        "checkpoint_revision": 7,
                    }
                ],
                "objects": [
                    {
                        "logical_path": "catalog.afe",
                        "role": "catalog",
                        "content_sha256": object_digest,
                        "logical_size_bytes": 14,
                    }
                ],
                "blobs": [
                    {
                        "content_sha256": object_digest,
                        "storage_sha256": object_digest,
                        "representative_object_path": "catalog.afe",
                        "logical_size_bytes": 14,
                        "stored_size_bytes": 14,
                        "compression": "none",
                        "encryption_key_id": None,
                    }
                ],
            },
            separators=(",", ":"),
        )
    )
    manifest_digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
    trusted_policy = tmp_path / "trusted-policy.json"
    trusted_policy.write_text(json.dumps(policy))

    def arguments(policy_path, digest=manifest_digest):
        return (
            "--manifest",
            manifest,
            "--policy",
            policy_path,
            "--manifest-sha256",
            digest,
        )

    def verify_command(policy_path, digest=manifest_digest):
        return (
            "verify-manifest",
            *arguments(policy_path, digest),
            "--openssl-library",
            openssl_library,
        )

    def sign(directory, policy_path):
        statement = directory / "statement"
        cli("manifest-statement", *arguments(policy_path), "--out", statement)
        for name, _, _ in schemes:
            key = directory / f"{name}.pem"
            crypto(
                "pkeyutl",
                "-sign",
                "-rawin",
                "-inkey",
                key,
                "-in",
                statement,
                "-out",
                directory / f"{name}.sig",
                "-pkeyopt",
                "context-string:antfly-backup-manifest-v1",
            )
            key.unlink()

    sign(tmp_path, trusted_policy)
    verify = verify_command(trusted_policy)
    signature_set = tmp_path / "manifest.sigset"
    mldsa_signature = tmp_path / "mldsa.sig"
    slhdsa_signature = tmp_path / "slhdsa.sig"
    result = cli(
        *verify,
        "--mldsa-signature",
        mldsa_signature,
        "--slhdsa-signature",
        slhdsa_signature,
        "--out",
        signature_set,
    )
    assert json.loads(result.stdout) == {
        "manifest_sha256": manifest_digest,
        "backup_id": "retained",
        "policy_generation": 42,
        "manifest_trust": expected_trust(policy, signature_set),
    }
    assert cli(*verify, "--signature-set", signature_set).stdout == result.stdout

    assert cli(*verify, "--mldsa-signature", mldsa_signature, check=False).returncode
    raw = signature_set.read_bytes()
    repository = tmp_path / "repository"
    for name in ("refs", "manifests", "seals"):
        (repository / name).mkdir(parents=True, exist_ok=True)
    (repository / "manifests" / manifest_digest).write_bytes(manifest.read_bytes())
    (repository / "refs" / "retained").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "backup_id": "retained",
                "manifest_sha256": manifest_digest,
                "generation": 1,
                "updated_at_unix_ns": 42,
            },
            separators=(",", ":"),
        )
    )
    install = (
        *verify,
        "--signature-set",
        signature_set,
        "--install-repository",
        repository,
    )
    installed = repository / "attestations" / "v1" / "2a" / manifest_digest
    assert cli(*install, check=False).returncode
    assert not installed.exists()
    (repository / "seals" / manifest_digest).write_text(
        json.dumps(
            {
                "schema_version": 1,
                "manifest_sha256": manifest_digest,
                "blob_count": 1,
                "representation": "portable",
            },
            separators=(",", ":"),
        )
    )

    signature_set.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    assert cli(*install, check=False).returncode
    assert not installed.exists()
    signature_set.write_bytes(raw)
    assert cli(*install).stdout == result.stdout
    assert installed.read_bytes() == raw
    assert cli(*install).stdout == result.stdout

    # Rotate both signers for the same sealed manifest. Historical verification
    # must succeed offline under the original trust roots after rotation.
    rotated = tmp_path / "rotated"
    rotated.mkdir()
    successor = generate_policy(rotated, 43)
    successor_path = rotated / "policy.json"
    successor_path.write_text(json.dumps(successor))
    sign(rotated, successor_path)
    verify_next = verify_command(successor_path)
    installed_next = installed.parent.parent / "2b" / manifest_digest
    install_next = (*verify_next, "--install-repository", repository)
    for ml, slh in ((tmp_path, rotated), (rotated, tmp_path)):
        rejected = cli(
            *install_next,
            "--mldsa-signature",
            ml / "mldsa.sig",
            "--slhdsa-signature",
            slh / "slhdsa.sig",
            check=False,
        )
        assert rejected.returncode and not rejected.stdout
        assert not installed_next.exists()
        assert installed.read_bytes() == raw

    next_result = cli(
        *install_next,
        "--mldsa-signature",
        rotated / "mldsa.sig",
        "--slhdsa-signature",
        rotated / "slhdsa.sig",
    )
    assert json.loads(next_result.stdout) == {
        **json.loads(result.stdout),
        "policy_generation": 43,
        "manifest_trust": expected_trust(successor, installed_next),
    }
    assert installed_next.read_bytes() != raw
    for command, wrong_set in ((verify, installed_next), (verify_next, installed)):
        assert cli(*command, "--signature-set", wrong_set, check=False).returncode

    # Isolate each trust input independently of key rotation.
    substituted = tmp_path / "substituted-policy.json"
    for field, value in (
        ("generation", 43),
        ("repository_id", "b5" * 32),
        ("mldsa_public_key", successor["mldsa_public_key"]),
        ("slhdsa_public_key", successor["slhdsa_public_key"]),
    ):
        substituted.write_text(json.dumps({**policy, field: value}))
        rejected = cli(
            *verify_command(substituted), "--signature-set", installed, check=False
        )
        assert rejected.returncode and not rejected.stdout, field

    assert (
        cli(*verify_next, "--signature-set", installed_next).stdout
        == next_result.stdout
    )
    assert cli(*verify, "--signature-set", installed).stdout == result.stdout
    assert installed.read_bytes() == raw
    manifest.write_bytes(manifest.read_bytes().replace(b"patients", b"subjects"))
    assert cli(*verify, "--signature-set", signature_set, check=False).returncode
    changed_digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
    assert cli(
        *verify_command(trusted_policy, changed_digest),
        "--signature-set",
        installed,
        check=False,
    ).returncode
