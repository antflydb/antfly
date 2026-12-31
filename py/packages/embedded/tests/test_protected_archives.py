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
import shutil
import subprocess
import sys
from contextlib import redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TypedDict

import pytest
from test_file_encryption import write_ring
from test_protected_tables import _policy_hex, _proof, released_field_export

import antfly_embedded as af
from antfly_embedded._library import find_library


class _ManagedProbePin(TypedDict):
    managed_checks_sha256: str
    probe_count: int


@pytest.mark.parametrize("migrate", [False, True], ids=["current-writer", "released-plaintext-v0.3.12"])
def test_protected_archive_after_cold_open_and_nested_redaction(require_native, tmp_path, migrate):
    library = find_library()
    assert library is not None
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    secret = secrets.token_bytes(32)
    grants = {"field": "patient.notes", "read_role": "reader", "write_role": "writer", "decrypt_role": "doctor"}
    with af.open(tmp_path / "nested", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", {"storage_mode": "protected_document", "managed_encryption": grants})
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        write = _proof(secret, policy, ["writer"], "write", relational=False)
        read = _proof(secret, policy, ["reader"], "read", relational=False)
        table.put(write, "one", {"title": "public", "patient": {"notes": "nested private"}})
    archive_key = write_ring(tmp_path / "archive.keys")
    # Only the closed plaintext export crosses the release boundary. The
    # current writer must recover a verified migration with no source mounted.
    digest = None
    if migrate:
        source, digest = released_field_export()
        shutil.copyfile(source, tmp_path / "released.afb")
    script = """
import json, sys
from pathlib import Path
import antfly_embedded as af
from test_protected_tables import _policy_hex, _proof, released_field_export

options, secret, grants, read, digest = json.load(sys.stdin)
secret = bytes.fromhex(secret)
with af.open("nested", storage=af.Storage.DIRECTORY) as db:
    db.configure_protected_tables(options, signing_secret=secret)
    row, private = db.protected_table("reports").get(read, "one")
    assert private is None and row["title"] == "public"
    assert "notes" not in row.get("patient", {}) and "nested private" not in json.dumps(row)
grants["field"] = "notes"
schema = {"storage_mode": "protected_document", "managed_encryption": grants}
if digest:
    request = dict(source="released.afb", source_sha256=digest, operator_secret=secret)
    with af.open("flat", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        receipt = db.migrate_plaintext_table("reports", schema, stage_only=True, **request)
        assert receipt["rows"] == 1
        assert "reports" not in db.list_tables()
    Path("released.afb").unlink()
with af.open("flat", storage=af.Storage.DIRECTORY) as db:
    db.configure_protected_tables(options, signing_secret=secret)
    if digest:
        assert db.migrate_plaintext_table("reports", schema, **request) == receipt
    else:
        db.create_table("reports", schema)
    table = db.protected_table("reports")
    token = _proof(secret, table.policy()["policy"], ["writer"], "write", relational=False)
    table.put(token, "old", {"title": "public", "notes": "old secret"})
    db.backup_to_file("flat.afe", keyring=Path("archive.keys"))
"""
    python_paths = [str(Path(__file__).resolve().parent), str(Path(af.__file__).resolve().parents[1])]
    subprocess.run(
        [sys.executable, "-c", script],
        input=json.dumps([options, secret.hex(), grants, read.decode(), digest]),
        text=True,
        cwd=tmp_path,
        env={
            **os.environ,
            "ANTFLY_LIBRARY": str(library.resolve()),
            "PYTHONPATH": os.pathsep.join(python_paths),
        },
        check=True,
        timeout=90,
    )
    shutil.rmtree(tmp_path / "flat")
    archive = tmp_path / "flat.afe"
    assert b"released-test-value" not in archive.read_bytes()
    with af.open(tmp_path / "restored", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.import_encrypted_file(archive, keyring=archive_key)
    archive.unlink()
    archive_key.unlink()
    with af.open(tmp_path / "restored", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        restored_descriptor = table.policy()
        assert len(_policy_hex(restored_descriptor["enrolled_file_id"])) == 32
        dependencies = table.key_dependencies(operator_secret=secret)
        assert dependencies["file_id"] == _policy_hex(restored_descriptor["enrolled_file_id"])
        assert dependencies["field_wrapping_key_id"] == json.loads(Path(options["field_keyring"]).read_text())["active"]
        assert dependencies["file_wrapping_key_id"] == json.loads(Path(options["file_keyring"]).read_text())["active"]
        proof = _proof(secret, restored_descriptor["policy"], ["reader", "doctor"], "read", relational=False)
        assert table.get(proof, "old") == ({"title": "public"}, None)
        assert table.get(proof, "old", decrypt=True) == ({"title": "public", "notes": "old secret"}, None)
        if migrate:
            assert db.pending_plaintext_migrations(operator_secret=secret) == []
            assert table.get(proof, "a") == ({"count": 1}, None)
            assert table.get(proof, "a", decrypt=True) == ({"count": 1, "notes": "released-test-value"}, None)


@pytest.mark.parametrize("nested", [False, True], ids=["flat-field", "nested-field"])
def test_managed_named_archive_requires_all_credentials_before_publication(
    require_native, tmp_path, monkeypatch, nested
):
    monkeypatch.delenv("ANTFLY_BACKUP_WRITE_CIPHER", raising=False)
    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "disk.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    archive_key = write_ring(tmp_path / "archive.keys")
    wrong_ring = str(write_ring(tmp_path / "wrong.keys"))
    source = tmp_path / "source"
    archive = tmp_path / "all.afe"
    scoped = tmp_path / "reports.afe"
    ordinary = tmp_path / "ordinary.afe"
    scratch = tmp_path / "reserved"
    scratch.write_bytes(b"no plaintext scratch")
    roles = ["1" * 32, "2" * 32, "3" * 32]
    marker = secrets.token_hex(8192)
    document = {"visits": 3, "private_value": marker}
    public_document = {"visits": 3}
    if nested:
        document = {"visits": 3, "patient": {"notes": {"private_value": marker, "department": "A"}}}
        public_document = {"visits": 3, "patient": {"notes": {"department": "A"}}}
    policies = {}
    file_ciphers = {"reports": "aes256-gcm", "vitals": "aes256-gcm"}

    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("ordinary", {})
        with db.open_table("ordinary") as child:
            child.batch_json({"inserts": {"one": {"public": True}}})
        for name in ("reports", "vitals"):
            relational = name == "vitals"
            grants = roles if relational else ["read", "write", "decrypt"]
            schema = {
                "storage_mode": "protected_relational" if relational else "protected_document",
                "managed_encryption": {
                    "field": "patient.notes.private_value" if nested and not relational else "private_value",
                    "read_role": grants[0],
                    "write_role": grants[1],
                    "decrypt_role": grants[2],
                    "file_cipher": file_ciphers[name],
                },
            }
            if relational:
                schema.update(
                    version=1,
                    default_type="row",
                    document_schemas={
                        "row": {
                            "schema": {
                                "type": "object",
                                "properties": {"visits": {"type": "integer"}, "private_value": {"type": "blob"}},
                                "required": ["visits", "private_value"],
                                "additionalProperties": False,
                            }
                        }
                    },
                )
            db.create_table(name, schema)
            table = db.protected_table(name)
            policies[name] = table.policy()
            token = _proof(secret, policies[name]["policy"], grants[1:2], "write", relational=relational)
            if relational:
                table.put(token, "one", {"visits": 3}, private_bytes=marker.encode() + b"\x00\xff")
            else:
                table.put(token, "one", document)
        # The selected child's authoritative path has changed. Its predecessor
        # remains on the source disk and must never be chosen for capture.
        reports = db.protected_table("reports")
        receipt = policies["reports"]["enrolled_file_id"]
        assert len(_policy_hex(receipt)) == 32
        assert policies["vitals"]["enrolled_file_id"] != receipt
        for scope in ("field", "file"):
            keyring = Path(options[scope + "_keyring"])
            ring = json.loads(keyring.read_bytes())
            ring["active"] = "current"
            ring["keys"].append({"id": "current", "key": secrets.token_hex(32)})
            keyring.write_text(json.dumps(ring))
            assert reports.rewrap_key(scope, "current", operator_secret=secret)
        policies["reports"] = reports.policy()
        assert policies["reports"]["file_rotation"]["wrapping_key_id"] == "current"
        assert policies["reports"]["enrolled_file_id"] == receipt
        assert len(policies["reports"]["retired_generations"]["files"]) == 1
        with pytest.raises(af.errors.AntflyError):
            db.backup()
        with pytest.raises(af.errors.AntflyError):
            db.backup(tables=["reports"])
        plaintext = tmp_path / "ordinary.afb"
        plaintext.write_bytes(b"previous")
        for selection in (None, ["reports"], ["ordinary", "vitals"]):
            with pytest.raises(af.errors.AntflyError):
                db.backup_to_file(plaintext, tables=selection)
            assert plaintext.read_bytes() == b"previous"
        db.backup_to_file(plaintext, tables=["ordinary"])
        assert plaintext.read_bytes() == db.backup(tables=["ordinary"])
        db.backup_to_file(archive, keyring=archive_key)
        with pytest.raises(af.errors.AntflyError):
            db.import_encrypted_file(archive, keyring=archive_key)
        assert db.protected_table("reports").policy() == policies["reports"]
        db.backup_to_file(scoped, keyring=archive_key, tables=["reports"])
        db.backup_to_file(ordinary, keyring=archive_key, tables=["ordinary"])
        plain = db.backup(tables=["ordinary"])
        assert plain.startswith(b"ANTFLYDBAFB\x00\x01")
        assert b"private_value" not in plain and marker.encode() not in plain

    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables({**options, "field_keyring": wrong_ring}, signing_secret=secret)
        refused = tmp_path / "refused.afe"
        with pytest.raises(af.errors.AntflyError):
            db.backup_to_file(refused, keyring=archive_key, tables=["reports"])
        assert not refused.exists()
        assert not list(tmp_path.glob("refused.afe.partial-*"))
    shutil.rmtree(source)
    wire = archive.read_bytes()
    for retained in (archive, scoped, ordinary):
        with retained.open("rb") as stream:
            assert stream.read(8) == b"ANTFLYE\n"
            assert int.from_bytes(stream.read(2), "little") == 2
    assert marker.encode() not in wire
    assert not list(tmp_path.glob("*.children"))
    damaged = tmp_path / "damaged.afe"
    damaged.write_bytes(wire[:-1] + bytes([wire[-1] ^ 1]))

    for name, config, signing_key, file, transport_key in (
        ("missing-authority", None, secret, archive, archive_key),
        ("wrong-authority", options, secrets.token_bytes(32), archive, archive_key),
        ("wrong-issuer", {**options, "issuer": "other"}, secret, archive, archive_key),
        ("stale-revision", {**options, "auth_revision": 6}, secret, archive, archive_key),
        ("stale-epoch", {**options, "catalog_epoch": 3}, secret, archive, archive_key),
        (
            "missing-file",
            {**options, "file_keyring": str(tmp_path / "missing-disk.keys")},
            secret,
            archive,
            archive_key,
        ),
        ("wrong-file", {**options, "file_keyring": wrong_ring}, secret, archive, archive_key),
        ("missing-field", {**options, "field_keyring": None}, secret, archive, archive_key),
        ("wrong-field", {**options, "field_keyring": wrong_ring}, secret, archive, archive_key),
        ("missing-archive-key", options, secret, archive, tmp_path / "missing.keys"),
        ("wrong-archive-key", options, secret, archive, wrong_ring),
        ("damaged", options, secret, damaged, archive_key),
    ):
        path = tmp_path / name
        with af.open(path, storage=af.Storage.DIRECTORY) as target:
            if config:
                target.configure_protected_tables(config, signing_secret=signing_key)
            with pytest.raises(af.errors.AntflyError):
                target.import_encrypted_file(file, keyring=transport_key, staging_dir=scratch)
            assert target.list_tables() == ["default"]
        with af.open(path, storage=af.Storage.DIRECTORY) as target:
            assert target.list_tables() == ["default"]
            assert not list(path.rglob("*.aflite"))

    # A caller cannot present a version-two inner image to a generic
    # plaintext importer, even with a recomputed valid inner checksum.
    body = plain[:-32].replace(b"ANTFLYDBAFB\x00\x01", b"ANTFLYDBAFB\x00\x02", 1)
    with af.open(tmp_path / "plaintext", storage=af.Storage.DIRECTORY) as target:
        target.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            target.import_backup(body + hashlib.sha256(body).digest())
        assert target.list_tables() == ["default"]

    with af.create(tmp_path / "generic.aflite") as target:
        with pytest.raises(af.errors.AntflyError):
            target.import_encrypted_file(archive, keyring=archive_key)
        assert target.list_tables() == ["default"]
        target.import_encrypted_file(ordinary, keyring=archive_key)
        assert target.list_tables() == ["default", "ordinary"]

    offline_archive_key = archive_key.with_suffix(".offline")
    for file, expected in ((archive, ["default", "ordinary", "reports", "vitals"]), (scoped, ["default", "reports"])):
        if file == scoped:
            # This child was fully rewrapped before the export. It must recover
            # even after the initial file and field wrapping keys are retired.
            for scope in ("field", "file"):
                keyring = Path(options[scope + "_keyring"])
                ring = json.loads(keyring.read_bytes())
                ring["keys"] = [key for key in ring["keys"] if key["id"] == "current"]
                keyring.write_text(json.dumps(ring))
        path = tmp_path / (file.stem + "-restored")
        with af.open(path, storage=af.Storage.DIRECTORY) as target:
            target.configure_protected_tables(options, signing_secret=secret)
            with file.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            with pytest.raises(af.errors.InvalidArgumentError):
                target.import_encrypted_file(file, keyring=archive_key, source_sha256="0" * 64)
            assert target.list_tables() == ["default"]
            assert not list(path.rglob("*.aflite"))
            target.import_encrypted_file(file, keyring=archive_key, staging_dir=scratch, source_sha256=digest)
        file.unlink()
        archive_key.rename(offline_archive_key)
        with af.open(path, storage=af.Storage.DIRECTORY) as target:
            assert target.list_tables() == expected
            with pytest.raises(af.errors.AntflyError):
                target.open_table("reports")
            with pytest.raises(af.errors.AntflyError):
                target.backup()
            target.configure_protected_tables(options, signing_secret=secret)
            for name in ("reports", "vitals"):
                if name not in expected:
                    continue
                relational = name == "vitals"
                grants = roles if relational else ["read", "write", "decrypt"]
                table = target.protected_table(name)
                # A portable archive carries only the selected child image.
                # Retired local filenames belong to the source root.
                restored_policy = policies[name].copy()
                restored_policy.pop("retired_generations", None)
                assert table.policy() == restored_policy
                flat = table.key_dependencies(operator_secret=secret)
                assert "key_dependencies" not in flat
                assert flat["file_cipher"] == file_ciphers[name]
                full = table.key_dependencies(operator_secret=secret, include_descriptors=True)
                pair = full.pop("key_dependencies")
                assert full == flat
                assert pair["kind"] == ("relational" if relational else "document")
                assert pair["file"]["member"] == f"{pair['primary_binding']}/{flat['file_id']}"
                for role in ("file", "field"):
                    assert pair[role]["role"] == role
                    assert pair[role]["key_reference"] == flat[f"{role}_wrapping_key_id"]
                assert pair["file"]["cipher"] == flat["file_scope_cipher"]
                assert pair["field"]["cipher"] == flat["field_envelope_cipher"]
                policy = policies[name]["policy"]
                read = _proof(secret, policy, grants[:1], "read", relational=relational)
                decrypt = _proof(secret, policy, [grants[0], grants[2]], "read", relational=relational)
                assert table.get(read, "one") == ({"visits": 3} if relational else public_document, None)
                with pytest.raises(af.errors.AntflyError):
                    table.get(read, "one", decrypt=True)
                if relational:
                    assert table.get(decrypt, "one", decrypt=True) == ({"visits": 3}, marker.encode() + b"\x00\xff")
                    assert table.select(read, "SELECT visits FROM vitals")["rows"] == [["3"]]
                    with pytest.raises(af.errors.AntflyError):
                        table.select(read, "SELECT private_value FROM vitals")
                else:
                    assert table.get(decrypt, "one", decrypt=True) == (document, None)
            if "ordinary" in expected:
                with target.open_table("ordinary") as child:
                    assert child.lookup("one") == {"public": True}
        if file == archive:
            offline_archive_key.rename(archive_key)
        else:
            offline_archive_key.unlink()
        assert all(marker.encode() not in child.read_bytes() for child in path.rglob("*.aflite"))
    assert scratch.read_bytes() == b"no plaintext scratch"


def _bucket_encryption(kms_key):
    rule = {
        "ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "aws:kms", "KMSMasterKeyID": kms_key},
        "BucketKeyEnabled": True,
    }
    return {"ServerSideEncryptionConfiguration": {"Rules": [rule]}}


def _audit_pinned_managed_archive(monkeypatch, binary, archive, archive_key, options, operator, scratch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[4] / "scripts"))
    import verify_aws_storage_encryption as storage_audit

    key = "vault/mixed.afe"
    version = "historical+1"
    etag = '"retained"'
    kms_key = "arn:aws:kms:us-west-2:123456789012:key/retained"
    ciphertext = archive.read_bytes()
    profile_path = archive.parent / "s3-profiles.json"
    profile_path.write_text(
        json.dumps(
            {
                "historical": {
                    "archive_keyring": archive_key.name,
                    "options": options.name,
                    "operator_secret": operator.name,
                }
            }
        )
    )
    inventory_path = archive.parent / "s3-retention.json"
    copy = dict(
        object_key=key,
        version_id=version,
        size_bytes=len(ciphertext),
        sha256=hashlib.sha256(ciphertext).hexdigest(),
        kms_key_arn=kms_key,
        format="managed_afe",
        tables=["reports", "vitals"],
        ordinary_tables=["ordinary"],
        recovery_profile="historical",
    )
    inventory = dict(version=1, bucket="backups", bucket_owner="123456789012", prefix="vault/", copies=[copy])
    inventory_path.write_text(json.dumps(inventory))
    args = SimpleNamespace(
        inventory=inventory_path,
        managed_recovery_profiles=profile_path,
        bucket="backups",
        bucket_owner="123456789012",
        region="us-west-2",
        prefix="vault/",
        bucket_key_arn=kms_key,
        timeout_seconds=30,
        retiring_key=["retained-field"],
        retiring_archive_cipher=["aes256-gcm"],
        recovery_role_id="RecoveryRoleId",
        archive_keyring=None,
        scratch_dir=scratch,
        antfly=binary,
    )
    monkeypatch.setattr(
        storage_audit, "list_s3_retirement_versions", lambda *_: ({(key, version): (True, len(ciphertext), etag)}, {})
    )
    monkeypatch.setattr(
        storage_audit,
        "recovery_identity",
        lambda *_: {"Arn": "arn:aws:sts::123456789012:assumed-role/recovery/inventory"},
    )
    monkeypatch.setattr(storage_audit, "confirm_recovery_identity", lambda *_: None)
    downloads = []

    def recover(*operation):
        selection = (
            "--bucket",
            args.bucket,
            "--expected-bucket-owner",
            args.bucket_owner,
            "--key",
            key,
            "--version-id",
            version,
        )
        if operation[:2] == ("s3api", "get-object"):
            assert operation[2:-1] == (*selection, "--if-match", etag)
            Path(operation[-1]).write_bytes(ciphertext)
            downloads.append(version)
        else:
            assert operation == ("s3api", "head-object", *selection)
        return {
            "VersionId": version,
            "ContentLength": len(ciphertext),
            "ETag": etag,
            "ServerSideEncryption": "aws:kms",
            "SSEKMSKeyId": kms_key,
        }

    def audit(*operation):
        assert operation[2:] == ("--bucket", args.bucket, "--expected-bucket-owner", args.bucket_owner)
        if operation[:2] == ("s3api", "get-bucket-encryption"):
            return _bucket_encryption(kms_key)
        assert operation[:2] == ("s3api", "get-bucket-versioning")
        return {"Status": "Enabled"}

    report = storage_audit.verify_s3_retirement(audit, recover, args)
    assert report["status"] == "retirement_dependency"
    assert report["bucket_encryption"] == "aws:kms"
    assert report["bucket_key_enabled"] is True
    assert downloads == [version]
    report["completed_at"] = storage_audit.audit_timestamp()
    (verified,) = report["copies"]
    assert verified["cipher"] == "aes256-gcm"
    assert verified["uses_retiring_archive_cipher"] is True
    assert verified["required_retiring_keys"] == ["retained-field"]
    tables = {table["table"]: table for table in verified["managed_tables"]}
    assert set(tables) == {"reports", "vitals"}
    from recovery.key_dependency import require_descriptors

    require_descriptors(verified)
    assert tables["reports"]["key_dependencies"]["kind"] == "document"
    assert tables["vitals"]["key_dependencies"]["kind"] == "relational"
    assert tables["reports"]["file_cipher"] == "aes256-gcm"
    assert verified["envelope_cipher"] == "aes256-gcm"
    for table in tables.values():
        assert table["file_envelope_cipher"] == "aes256-gcm"
        assert table["file_scope_cipher"] == "aes256-gcm"
        assert table["field_envelope_cipher"] == "aes256-gcm"
        assert table["field_value_cipher"] == "aes256-gcm"
    assert all(table["field_wrapping_key_id"] == "retained-field" for table in tables.values())

    # Change only the recorded table classification, leaving the S3 object unchanged.
    inventory_path.write_text(
        json.dumps(
            {
                **inventory,
                "copies": [
                    {**copy, "tables": ["reports"], "ordinary_tables": ["ordinary", "vitals"]},
                ],
            }
        )
    )
    with pytest.raises(storage_audit.VerificationError, match="could not recover managed S3 archive"):
        storage_audit.verify_s3_retirement(audit, recover, args)
    assert not list(scratch.iterdir())

    inventory_path.write_text(json.dumps(inventory))
    recovery_options = options.read_bytes()

    def change_recovery_options(*_):
        options.write_bytes(recovery_options + b" ")

    monkeypatch.setattr(storage_audit, "confirm_recovery_identity", change_recovery_options)
    with pytest.raises(storage_audit.VerificationError, match="recovery credentials changed"):
        storage_audit.verify_s3_retirement(audit, recover, args)
    assert not list(scratch.iterdir())
    options.write_bytes(recovery_options)
    return report


@pytest.mark.parametrize("fault", ["visible", "decrypt", "expired"])
def test_managed_recovery_checks_public_column_reader(monkeypatch, fault):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[4] / "scripts"))
    import managed_restore_worker as worker

    from antfly_embedded.errors import InvalidArgumentError

    monkeypatch.setattr(worker, "checked_proof", lambda probe, field: field)
    visible = {"id": 1}
    private = {"note": b"secret"}
    denied = False

    def columns(proof, key, *, decrypt=False):
        nonlocal denied
        if proof == "public_proof_file":
            if decrypt and fault != "decrypt":
                denied = True
                raise InvalidArgumentError()
            if denied and fault == "expired":
                raise InvalidArgumentError()
            if fault == "visible" or decrypt:
                return visible, private
        return visible, private if decrypt else None

    def row(proof, key, *, decrypt=False):
        if proof == "public_proof_file" and decrypt:
            raise InvalidArgumentError()
        return visible, None

    db = SimpleNamespace(protected_table=lambda _: SimpleNamespace(get=row, get_columns=columns))
    probe = dict(
        table="items",
        key="1",
        public_proof_file="public",
        public_sha256=worker.recovery_json_sha256(visible),
        decrypted_json_sha256=worker.recovery_json_sha256(visible),
        private_columns_sha256={"note": hashlib.sha256(b"secret").hexdigest()},
    )
    with pytest.raises(InvalidArgumentError if fault == "expired" else ValueError):
        worker.check_managed_recovery_rows(db, [probe])


def _drill_pinned_managed_rows(
    monkeypatch, binary, archive, archive_key, directory_key, config, operator, scratch, probes, inventory_audit
):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[4] / "scripts"))
    import verify_aws_storage_encryption as storage_audit
    from managed_restore_worker import recovery_json_sha256

    ciphertext = archive.read_bytes()
    checks_path = archive.parent / "managed-recovery-checks.json"
    checks = {"version": 2, "tables": list(probes), "ordinary_tables": ["ordinary"], "probes": []}
    secret = operator.read_bytes()
    for table, (policy, roles, public, decrypted, private) in probes.items():
        proof_file = archive.parent / f"{table}.proof"
        token = _proof(
            secret, policy, [roles["read_role"], roles["decrypt_role"]], "read", relational=private is not None
        )
        with os.fdopen(os.open(proof_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as stream:
            stream.write(token)
        public_file = archive.parent / f"{table}.public.proof"
        with os.fdopen(os.open(public_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as stream:
            stream.write(_proof(secret, policy, [roles["read_role"]], "read", relational=private is not None))
        checks["probes"].append(
            dict(
                table=table,
                key="row",
                proof_file=proof_file.name,
                public_proof_file=public_file.name,
                public_sha256=recovery_json_sha256(public),
                decrypted_json_sha256=recovery_json_sha256(decrypted),
                private_columns_sha256=None
                if private is None
                else {name: hashlib.sha256(value).hexdigest() for name, value in private.items()},
            )
        )
    checks_path.write_text(json.dumps(checks))
    key = "vault/mixed.afe"
    version = "historical+1"
    kms_key = "arn:aws:kms:us-west-2:123456789012:key/retained"
    role = "RecoveryRoleId"
    args = SimpleNamespace(
        object_key=key,
        version_id=version,
        archive_size=len(ciphertext),
        archive_sha256=hashlib.sha256(ciphertext).hexdigest(),
        timeout_seconds=30,
        archive_keyring=archive_key,
        directory_keyring=directory_key,
        directory_owner="s3-recovery",
        checks=checks_path,
        managed_options=config,
        managed_operator_secret=operator,
        scratch_dir=scratch,
        antfly=binary,
        recovery_role_id=role,
        bucket="backups",
        bucket_owner="123456789012",
        region="us-west-2",
        bucket_key_arn=kms_key,
        object_key_arn=kms_key,
    )
    # Replay the same protected row probes using only the retained local
    # archive and the independently audited local inventory.
    import verify_local_backup_recovery as local

    inventory = archive.parent / "retention.json"
    local_plan = archive.parent / "local-drill.json"
    local_plan.write_text(
        json.dumps(
            {
                "version": 1,
                "recovery_identity": "local-drill",
                "scopes": {
                    "retained-mixed": {
                        "inventory": inventory.name,
                        "inventory_sha256": hashlib.sha256(inventory.read_bytes()).hexdigest(),
                        "probes": {
                            "mixed": {
                                "archive_keyring": archive_key.name,
                                "directory_keyring": directory_key.name,
                                "directory_owner": "local-drill",
                                "checks": checks_path.name,
                                "managed_options": config.name,
                                "managed_operator_secret": operator.name,
                            }
                        },
                    }
                },
            }
        )
    )
    with redirect_stdout(io.StringIO()) as local_output:
        assert local.main([str(local_plan), "--antfly", str(binary), "--scratch-dir", str(scratch)]) == 0
    (observation,) = json.loads(local_output.getvalue())["copies"]
    assert observation["source"] == {"ref": "mixed"}
    assert observation["sha256"] == args.archive_sha256
    assert observation["cold_reopen"] and observation["data_verified"]
    assert not list(scratch.iterdir())

    identity = dict(
        Account=args.bucket_owner,
        Arn=f"arn:aws:sts::{args.bucket_owner}:assumed-role/recovery/drill",
        UserId=f"{role}:drill",
    )
    recovery_events = []

    def recover(*operation):
        if operation[:2] == ("s3api", "get-bucket-encryption"):
            return _bucket_encryption(kms_key)
        if operation[:2] in (("s3api", "head-object"), ("s3api", "get-object")):
            selection = (
                "--bucket",
                args.bucket,
                "--expected-bucket-owner",
                args.bucket_owner,
                "--key",
                key,
                "--version-id",
                version,
            )
            if operation[1] == "get-object":
                assert operation[2:-1] == (*selection, "--if-match", '"retained"')
                recovery_events.append("download")
                Path(operation[-1]).write_bytes(ciphertext)
            else:
                assert operation[2:] == selection
            return {
                "ETag": '"retained"',
                "VersionId": version,
                "ContentLength": len(ciphertext),
                "ServerSideEncryption": "aws:kms",
                "SSEKMSKeyId": kms_key,
            }
        assert operation == ("sts", "get-caller-identity")
        recovery_events.append("identity")
        return identity

    def aws(region, profile, *operation, timeout):
        assert region == args.region and profile is None
        return recover(*operation)

    monkeypatch.setattr(storage_audit, "aws", aws)
    flags = [
        item
        for label, value in vars(args).items()
        if label != "region"
        for item in ("--" + label.replace("_", "-"), str(value))
    ]
    restore = storage_audit.ArchiveRecovery._restore_files

    def observed_restore(self, *inputs, **kwargs):
        recovery_events.append("restore")
        return restore(self, *inputs, **kwargs)

    with monkeypatch.context() as patch, redirect_stdout(io.StringIO()) as output:
        patch.setattr(storage_audit.ArchiveRecovery, "_restore_files", observed_restore)
        assert storage_audit.main(["--region", args.region, "s3-managed-restore", *flags]) == 0
    receipt = json.loads(output.getvalue())
    assert receipt["version"] == version
    assert receipt["recovery_role_id"] == role
    assert receipt["managed_restore"] == observation["managed_restore"]
    assert receipt["managed_restore"]["directory_key_required"] is True
    assert receipt["managed_restore"]["wrong_directory_owner_rejected"] is True
    assert receipt["managed_restore"]["verified_probe_count"] == 2
    assert receipt["managed_restore"]["checks_sha256"] == hashlib.sha256(checks_path.read_bytes()).hexdigest()
    assert {table["table"] for table in receipt["managed_restore"]["tables"]} == set(probes)
    assert recovery_events == ["identity", "download", "identity", "restore", "identity"]
    assert not list(scratch.iterdir())

    import verify_key_retirement_evidence as fleet

    raw = local_output.getvalue().encode()
    (scope,) = json.loads((archive.parent / "retirement-plan.json").read_bytes())["scopes"]
    retained = json.loads((archive.parent / "local-evidence.json").read_bytes())
    reports = {scope["id"]: (scope, retained, fleet.FleetEvidence(set()))}
    local_pin = _ManagedProbePin(
        managed_checks_sha256=hashlib.sha256(checks_path.read_bytes()).hexdigest(), probe_count=2
    )
    recovery = dict(
        recovery_identity="local-drill",
        sha256=hashlib.sha256(raw).hexdigest(),
        managed_probes={scope["id"]: {"mixed": local_pin}},
    )
    recovered_at = fleet.timestamp(observation["recovered_at"])
    assert fleet.match_backup_recovery(recovery, raw, reports, recovered_at) == {"status": "verified", "copy_count": 1}
    local_pin["probe_count"] += 1
    with pytest.raises(ValueError, match="pinned checks"):
        fleet.match_backup_recovery(recovery, raw, reports, recovered_at)

    receipt_path = archive.parent / "s3-restore.json"
    receipt_path.write_text(output.getvalue())
    pin = dict(
        report=receipt_path,
        report_sha256=hashlib.sha256(receipt_path.read_bytes()).hexdigest(),
        object_key=key,
        version_id=version,
        probe_count=2,
        managed_checks_sha256=hashlib.sha256(checks_path.read_bytes()).hexdigest(),
    )
    result = {}
    fleet.match_s3_archives(
        dict(archive_recoveries=[pin]),
        inventory_audit,
        fleet.FleetEvidence(set()),
        [],
        result,
        fleet.timestamp(receipt["completed_at"]),
    )
    assert result == {"archive_recovery_count": 1}

    rerun_gcs = _drill_managed_gcs(monkeypatch, args, archive, checks, ciphertext, receipt)
    # A different valid grant with decrypt permission cannot stand in for
    # a public-only reader, even when all row and column hashes match.
    for name, (policy, roles, _, _, private) in probes.items():
        public_file = archive.parent / f"{name}.public.proof"
        saved = public_file.read_bytes()
        public_file.write_bytes(
            _proof(
                secret,
                policy,
                [roles["read_role"], roles["decrypt_role"]],
                "read",
                relational=private is not None,
                principal="second-decryptor",
            )
        )
        # Use both valid decrypt grants as v1 probes first. This excludes
        # a malformed or expired proof as the cause of the v2 rejection.
        legacy = json.loads(checks_path.read_bytes())
        legacy["version"] = 1
        for probe in legacy["probes"]:
            alternate = probe.pop("public_proof_file")
            if probe["table"] == name:
                probe["proof_file"] = alternate
        checks_path.write_text(json.dumps(legacy))
        with redirect_stdout(io.StringIO()) as output:
            assert rerun_gcs() == 0, output.getvalue()
        assert json.loads(output.getvalue())["managed_restore"]["verified_probe_count"] == 2
        checks_path.write_text(json.dumps(checks))
        with redirect_stdout(io.StringIO()) as output:
            assert rerun_gcs() == 2
        assert "managed_restore" not in json.loads(output.getvalue())
        assert not list(scratch.iterdir())
        public_file.write_bytes(saved)

    tampered = json.loads(checks_path.read_bytes())
    tampered["probes"][1]["private_columns_sha256"]["reading"] = "00" * 32
    checks_path.write_text(json.dumps(tampered))
    with redirect_stdout(io.StringIO()) as output:
        assert rerun_gcs() == 2
    assert "managed_restore" not in json.loads(output.getvalue())
    assert not list(scratch.iterdir())
    with pytest.raises(storage_audit.VerificationError, match="could not verify protected rows"):
        storage_audit.verify_s3_managed_restore(recover, recover, args)
    checks_path.write_text(json.dumps(checks))
    table, (policy, roles, _, _, _) = next(iter(probes.items()))
    (archive.parent / f"{table}.proof").write_bytes(
        _proof(secret, policy, [roles["read_role"]], "read", relational=False)
    )
    with redirect_stdout(io.StringIO()) as output:
        assert rerun_gcs() == 2
    assert "managed_restore" not in json.loads(output.getvalue())
    with pytest.raises(storage_audit.VerificationError, match="could not verify protected rows"):
        storage_audit.verify_s3_managed_restore(recover, recover, args)
    assert not list(scratch.iterdir())


def _drill_managed_gcs(monkeypatch, args, archive, checks, ciphertext, receipt):
    key, scratch, checks_path = args.object_key, args.scratch_dir, args.checks
    # Keep the real archive, SDK, CLI and proof reads. Substitute only GCS I/O.
    import verify_gcs_backup_recovery as gcs
    import verify_gcs_retirement as generations
    import verify_key_retirement_evidence as fleet
    from recovery import gcp
    from test_verify_gcs_backup_recovery import gcs_transport_documents, pin_gcs_transport

    cloud_key = "projects/backup/locations/global/keyRings/recovery/cryptoKeys/storage/cryptoKeyVersions/4"
    deleted = "2026-01-02T00:00:00Z"
    bucket_path = "/storage/v1/b/backups"
    object_path = bucket_path + "/o/vault%2Fmixed.afe"
    request_id = "mixed-generation-request"
    scope = dict(project_number="123", bucket="backups", prefix="vault/")
    transport = dict(deployment="gke-fixture", run_id="mixed-restore")
    provider_copy = dict(
        bucket="backups",
        name=key,
        generation="42",
        metageneration="3",
        timeDeleted=deleted,
        size=str(len(ciphertext)),
        kmsKeyName=cloud_key,
    )

    def metadata(path, params, *, timeout):
        assert 0 < timeout <= 30
        if path == bucket_path:
            return dict(name="backups", projectNumber="123", timeCreated="2026-01-01T00:00:00Z", metageneration="2")
        if path == "/storage/v1/b":
            assert params["softDeleted"] == "true"
            return {"items": []}
        if path == bucket_path + "/o":
            assert params["prefix"] == "vault/"
            if params.get("softDeleted"):
                return {"items": []}
            assert params["versions"] == "true"
            return {"items": [dict(provider_copy)]}
        assert path == object_path
        assert params["generation"] == params["ifGenerationMatch"] == "42"
        return dict(provider_copy)

    class MediaResponse(io.BytesIO):
        def getheader(self, name: str, default: str | None = None) -> str | None:
            return request_id if name == "X-GUploader-UploadID" else default

    def media_response(token, path, selector, *, media, timeout):
        assert token == "test" and media and timeout > 0 and path == object_path
        assert selector == dict(generation="42", ifGenerationMatch="42", ifMetagenerationMatch="3", alt="media")
        return MediaResponse(ciphertext)

    monkeypatch.setattr(gcp, "access_token", lambda *, timeout: "test")
    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: metadata)
    monkeypatch.setattr(gcp, "response", media_response)

    # The provider key has advanced. This generation still requires the
    # independently retained field wrapper inside its managed tables.
    inventory = archive.parent / "gcs-inventory.json"
    audit = archive.parent / "gcs-audit.json"
    retained = dict(name=key, generation="42", state="noncurrent")
    inventory.write_text(json.dumps(dict(version=1, **scope, copies=[retained])))
    retiring = cloud_key.rsplit("/", 1)[0] + "/3"
    with redirect_stdout(io.StringIO()) as output:
        assert generations.main([str(inventory), "--retiring-key", retiring]) == 0, output.getvalue()
    audit.write_text(output.getvalue())

    gcs_args = {
        name: getattr(args, name)
        for name in (
            "archive_size",
            "archive_sha256",
            "archive_keyring",
            "directory_keyring",
            "checks",
            "managed_options",
            "managed_operator_secret",
            "scratch_dir",
            "antfly",
            "bucket",
        )
    }
    gcs_args.update(
        directory_owner="gcs-recovery",
        project_number="123",
        object=key,
        generation="42",
        kms_key=cloud_key,
        **transport,
    )
    flags = [item for label, value in gcs_args.items() for item in ("--" + label.replace("_", "-"), str(value))]
    with redirect_stdout(io.StringIO()) as output:
        assert gcs.main(flags) == 0, output.getvalue()
    recovered = json.loads(output.getvalue())
    assert recovered["state"] == "noncurrent" and recovered["deleted_at"] == deleted
    assert recovered["archive"] == receipt["archive"]
    assert recovered["managed_restore"] == receipt["managed_restore"]
    assert recovered["managed_restore"]["ordinary_tables"] == ["ordinary"]
    assert not list(scratch.iterdir())

    # These collector observations are fixtures. Bind them to the actual
    # media GET and restore without claiming a deployed TLS handshake.
    path = archive.parent / "gcs-recovery.json"
    path.write_text(output.getvalue())
    route, events = gcs_transport_documents(
        transport,
        recovered["media_request"]["started_at"],
        "storage.googleapis.com:443",
        "gs://backups/vault/mixed.afe#42",
        request_id,
        strict=True,
    )
    route["max_age_seconds"] = 300
    pin_gcs_transport(archive.parent, transport, route, events)
    pin = dict(
        name=key,
        generation="42",
        archive_size=len(ciphertext),
        archive_sha256=args.archive_sha256,
        managed_checks_sha256=hashlib.sha256(checks_path.read_bytes()).hexdigest(),
        tables=checks["tables"],
        ordinary_tables=["ordinary"],
        probe_count=2,
        report=path.name,
        report_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
    )
    entry = dict(
        id="gcs",
        audit=generations.AUDIT,
        scope=scope,
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
        report=audit.name,
        report_sha256=hashlib.sha256(audit.read_bytes()).hexdigest(),
        retiring_keys=[retiring],
        retiring_archive_keys=["retained-field"],
        retiring_archive_ciphers=["aes256-gcm"],
        key_dependency_version=1,
        recovery_transport=transport,
        archive_recoveries=[pin],
    )
    plan = archive.parent / "gcs-plan.json"
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                require_audit_pins=True,
                not_before=json.loads(audit.read_bytes())["started_at"],
                valid_until=(datetime.now(UTC) + timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                fleet_retiring_keys=[retiring, "retained-field"],
                scopes=[entry],
            )
        )
    )
    result = fleet.reconcile(plan, lambda: datetime.now(UTC))
    assert result["status"] == fleet.DEPENDENCY, result
    keys = {row["key"]: row for row in result["fleet"]["keys"]}
    assert keys[retiring]["status"] == fleet.CLEAR
    assert keys["retained-field"]["dependencies"] == [dict(scope_id="gcs", **retained, format="managed_afe")]
    (status,) = result["scopes"]
    assert status["archive_recovery_count"] == 1
    assert status["archive_cipher_dependencies"] == [dict(**retained, cipher="aes256-gcm")]
    (job,) = status["recovery_transport"]["recoveries"]
    assert job["archive_sha256"] == args.archive_sha256
    assert job["request_id_sha256"] == hashlib.sha256(request_id.encode()).hexdigest()
    hops = route["hops"]
    assert isinstance(hops, list)
    (hop,) = hops
    assert isinstance(hop, dict)
    server_request = hop["server_request"]
    assert isinstance(server_request, dict)
    assert job["principal_sha256"] == server_request["principal_sha256"]
    assert job["report_sha256"] == pin["report_sha256"]
    assert request_id not in json.dumps(result)

    return lambda: gcs.main(flags)


def test_packaged_managed_directory_restore_requires_destination_authority(require_native, tmp_path, monkeypatch):
    binary = Path(
        os.environ.get(
            "ANTFLY_BINARY",
            str(Path(__file__).resolve().parents[4] / "zig/zig-out/bin/antfly"),
        )
    )
    if not binary.is_file():
        pytest.skip("set ANTFLY_BINARY to run packaged managed directory restore")

    monkeypatch.setenv("ANTFLY_BACKUP_WRITE_CIPHER", "aes256-gcm")
    source, target = tmp_path / "source", tmp_path / "restored"
    archive, config = tmp_path / "managed.afe", tmp_path / "authority.json"
    archive_key = write_ring(tmp_path / "archive.keys")
    directory_key = write_ring(tmp_path / "directory.keys")
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    field_keyring = Path(options["field_keyring"])
    field_keys = json.loads(field_keyring.read_bytes())
    field_keys["active"] = field_keys["keys"][0]["id"] = "retained-field"
    field_keyring.write_text(json.dumps(field_keys))
    secret = secrets.token_bytes(64)
    private = "protected-" + secrets.token_hex(32)
    document = {"visits": 1, "patient": {"notes": private, "department": "A"}}
    public_document = {"visits": 1, "patient": {"department": "A"}}
    public_row = {"visits": 1}
    private_columns = {"reading": private.encode(), "attachment": b"attachment\x00\xff"}
    document_roles = {"read_role": "reader", "write_role": "writer", "decrypt_role": "doctor"}
    relational_roles = {"read_role": "1" * 32, "write_role": "2" * 32, "decrypt_role": "3" * 32}
    schemas = {
        "reports": {
            "storage_mode": "protected_document",
            "managed_encryption": {**document_roles, "field": "patient.notes", "file_cipher": "aes256-gcm"},
        },
        "vitals": {
            "storage_mode": "protected_relational",
            "managed_encryption": {**relational_roles, "fields": ["reading", "attachment"]},
            "version": 1,
            "default_type": "row",
            "document_schemas": {
                "row": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            "visits": {"type": "integer"},
                            "reading": {"type": "blob"},
                            "attachment": {"type": "blob"},
                        },
                        "required": ["visits", "reading", "attachment"],
                        "additionalProperties": False,
                    }
                }
            },
        },
    }
    policies = {}
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.batch_json({"inserts": {"root-entry": {"public": True}}})
        db.create_table("ordinary", {})
        with db.open_table("ordinary") as table:
            table.batch_json({"inserts": {"row": {"public": True}}})
        for name, schema in schemas.items():
            db.create_table(name, schema)
            table = db.protected_table(name)
            relational = name == "vitals"
            writer = relational_roles["write_role"] if relational else document_roles["write_role"]
            policies[name] = table.policy()["policy"]
            proof = _proof(secret, policies[name], [writer], "write", relational=relational)
            if relational:
                table.put_columns(proof, "row", public_row, private_columns=private_columns)
            else:
                table.put(proof, "row", document)
        db.backup_to_file(archive, keyring=archive_key)
    shutil.rmtree(source)

    owner = "recovery"
    command = [binary, "storage", "restore-encrypted-directory", archive, target, archive_key, owner, directory_key]

    def restore(candidate, signing_key, *flags):
        args = command
        if candidate is not None:
            config.write_text(json.dumps(candidate))
            args = [*args, "--protected-authority", config]
        return subprocess.run([*args, *flags], input=signing_key, capture_output=True, timeout=60)

    for candidate, signing_key in (
        (None, b""),
        (options, b"too short"),
        (options, b"x" * 4097),
        (options, secrets.token_bytes(32)),
        ({**options, "issuer": "other"}, secret),
        ({**options, "auth_revision": 6}, secret),
        ({**options, "catalog_epoch": 3}, secret),
        ({**options, "field_keyring": str(directory_key)}, secret),
        ({**options, "file_keyring": str(directory_key)}, secret),
    ):
        failure = restore(candidate, signing_key)
        assert failure.returncode != 0
        assert not failure.stdout
        assert not target.exists()
        assert not list(tmp_path.glob("restored.restore-stage-*"))

    rejected = restore(options, secret, "--source-sha256", "0" * 64)
    assert rejected.returncode and not rejected.stdout
    assert not target.exists()
    assert not list(tmp_path.glob("restored.restore-stage-*"))
    with archive.open("rb") as stream:
        pin = hashlib.file_digest(stream, "sha256").hexdigest()
    success = restore(options, secret, "--source-sha256", pin)
    assert success.returncode == 0, success.stderr
    assert json.loads(success.stdout) == {"format": "directory", "path": str(target)}
    retained = tmp_path / "retention.json"
    operator = tmp_path / "operator.key"
    with os.fdopen(os.open(operator, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as stream:
        stream.write(secret)
    scratch = tmp_path / "audit"
    scratch.mkdir()
    copy = {"format": "managed_afe", "path": archive.name, "sha256": hashlib.sha256(archive.read_bytes()).hexdigest()}
    retained.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {**copy, "ref": "mixed", "tables": ["reports", "vitals"], "ordinary_tables": ["ordinary"]},
                    {**copy, "ref": "omitted", "tables": ["reports", "vitals"]},
                    {**copy, "ref": "misclassified", "tables": ["reports"], "ordinary_tables": ["ordinary", "vitals"]},
                    {**copy, "ref": "wrapper-only", "format": "afe"},
                ],
            }
        )
    )
    verifier = Path(__file__).resolve().parents[4] / "scripts/verify_retained_backup_keys.py"
    audit = subprocess.run(
        [
            sys.executable,
            verifier,
            retained,
            "--antfly",
            binary,
            "--archive-keyring",
            archive_key,
            "--managed-options",
            config,
            "--managed-operator-secret",
            operator,
            "--staging-dir",
            scratch,
            "--require-key-descriptors",
            "--retiring-key",
            "retained-field",
        ],
        capture_output=True,
        timeout=60,
    )
    assert audit.returncode == 2, audit.stderr
    mixed, omitted, misclassified, wrapper_only = json.loads(audit.stdout)["copies"]
    assert wrapper_only["status"] == "unverified"
    assert wrapper_only["reason"] == "managed_inventory_required"
    assert mixed["status"] == "requires_key"
    assert mixed["ordinary_tables"] == ["ordinary"]
    assert {table["table"] for table in mixed["tables"]} == {"reports", "vitals"}
    assert {table["field_wrapping_key_id"] for table in mixed["tables"]} == {"retained-field"}
    for rejected in (omitted, misclassified):
        assert rejected["status"] == "unverified"
        assert rejected["reason"] == "managed_recovery_failed"
    assert not list(scratch.iterdir())
    inventory = json.loads(retained.read_bytes())
    retained.write_text(json.dumps({**inventory, "copies": inventory["copies"][:1]}))
    audited = subprocess.run(audit.args, capture_output=True, timeout=60)
    assert audited.returncode == 1, audited.stderr
    (tmp_path / "local-evidence.json").write_bytes(audited.stdout)
    now = datetime.now(UTC)
    utc = "%Y-%m-%dT%H:%M:%SZ"
    plan_path = tmp_path / "retirement-plan.json"
    plan_path.write_text(
        json.dumps(
            {
                "version": 3,
                "fleet_retiring_keys": ["retained-field"],
                "not_before": (now - timedelta(minutes=5)).strftime(utc),
                "valid_until": (now + timedelta(minutes=5)).strftime(utc),
                "scopes": [
                    {
                        "id": "retained-mixed",
                        "audit": "retained-backup-keys",
                        "key_dependency_version": 1,
                        "scope": {"repository_roots": [], "directory_envelope_roots": []},
                        "retained_roots": {str(archive): {"kind": "managed_afe", "refs": ["mixed"]}},
                        "inventory": retained.name,
                        "inventory_sha256": hashlib.sha256(retained.read_bytes()).hexdigest(),
                        "report": "local-evidence.json",
                        "retiring_keys": ["retained-field"],
                        "retiring_archive_ciphers": [],
                    }
                ],
            }
        )
    )
    reconciled = subprocess.run(
        [sys.executable, verifier.with_name("verify_key_retirement_evidence.py"), plan_path],
        capture_output=True,
        timeout=60,
    )
    assert reconciled.returncode == 1, reconciled.stderr
    assert json.loads(reconciled.stdout)["scopes"][0]["status"] == "retirement_dependency"
    with monkeypatch.context() as audit:
        inventory_audit = _audit_pinned_managed_archive(audit, binary, archive, archive_key, config, operator, scratch)
    _drill_pinned_managed_rows(
        monkeypatch,
        binary,
        archive,
        archive_key,
        directory_key,
        config,
        operator,
        scratch,
        {
            "reports": (policies["reports"], document_roles, public_document, document, None),
            "vitals": (policies["vitals"], relational_roles, public_row, public_row, private_columns),
        },
        inventory_audit,
    )
    archive.unlink()
    archive_key.unlink()
    with af.open(
        target,
        storage=af.Storage.DIRECTORY,
        mode=af.OpenMode.READONLY,
        directory_owner=owner,
        directory_keyring=directory_key,
    ) as db:
        assert db.lookup("root-entry") == {"public": True}
        with pytest.raises(af.errors.AntflyError):
            db.open_table("reports")
        db.configure_protected_tables(options, signing_secret=secret)
        for name in schemas:
            table = db.protected_table(name)
            policy = table.policy()["policy"]
            relational = name == "vitals"
            roles = relational_roles if relational else document_roles
            read = _proof(secret, policy, [roles["read_role"]], "read", relational=relational)
            decrypt = _proof(secret, policy, [roles["read_role"], roles["decrypt_role"]], "read", relational=relational)
            assert table.get(read, "row") == (public_row if relational else public_document, None)
            with pytest.raises(af.errors.AntflyError):
                table.get(read, "row", decrypt=True)
            if relational:
                assert table.get_columns(decrypt, "row", decrypt=True) == (public_row, private_columns)
            else:
                assert table.get(decrypt, "row", decrypt=True) == (document, None)
    assert all(private.encode() not in file.read_bytes() for file in target.rglob("*") if file.is_file())
