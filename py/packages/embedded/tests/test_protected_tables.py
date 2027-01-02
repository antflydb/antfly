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

import base64
import gzip
import hashlib
import hmac
import json
import os
import secrets
import shutil
import sqlite3
import subprocess
import sys
import time
from functools import partial
from pathlib import Path
from typing import TypedDict
from unittest.mock import Mock

import pytest

import antfly_embedded as af
from antfly_embedded import _database, _protected
from antfly_embedded._protected import decode_protected_response
from antfly_embedded._sql import SQLStateError


class _MigrationRequest(TypedDict):
    source: str
    source_sha256: str
    operator_secret: bytes


class _RekeyPage(TypedDict):
    operation_id: str
    expected_file_id: str
    file_key_id: str
    field_key_id: str
    max_rows: int


class _RekeyRequest(_RekeyPage):
    operator_secret: bytes


@pytest.mark.parametrize("raw", [True, False])
def test_required_protected_response_distinguishes_absence_from_json_null(raw):
    for missing in (None, b""):
        with pytest.raises(RuntimeError, match="empty protected JSON response"):
            decode_protected_response(missing, raw)
    assert decode_protected_response(b"null", raw) == (b"null" if raw else None)


@pytest.mark.parametrize("operation_id", [None, "aa" * 16])
def test_finish_plaintext_requires_exact_verified_reservation(monkeypatch, operation_id):
    job = dict(
        table="reports",
        state="verified",
        operation_id=operation_id,
        table_id=2,
        rows=0,
        file_id="bb" * 16,
        stage_id="cc" * 16,
        source_sha256="dd" * 32,
        file_sha256="ee" * 32,
    )
    calls = []

    def echo(db, operation, table, secret, schema, request, outputs):
        assert operation == "protected_finish_plaintext" and table == b"reports" and outputs == 1
        calls.append(json.loads(request))
        return [request]

    monkeypatch.setattr(_database, "protected_call", echo)
    finish = partial(
        af.Database.finish_plaintext_migration, Mock(spec=af.Database), "reports", {}, operator_secret=b"op"
    )
    expected = {k: v for k, v in job.items() if k not in {"table", "state"}}
    assert finish(reservation=job, publish=False) == {**expected, "publish": False}
    assert finish(reservation=job, publish=True, timeout_ms=1) == {**expected, "publish": True, "timeout_ms": 1}
    for change in (
        {"state": "copying"},
        {"table": "other"},
        {"rows": False},
        {"rows": 2**64},
        {"table_id": 0},
        {"file_sha256": "ff" * 31},
        {"source_sha256": "FF" * 32},
        {"stage_id": ""},
        {"operation_id": False},
    ):
        with pytest.raises(ValueError):
            finish(reservation={**job, **change}, publish=True)
    for key in job:
        with pytest.raises(ValueError):
            finish(reservation={k: v for k, v in job.items() if k != key}, publish=True)
    with pytest.raises(TypeError):
        finish(reservation=job, publish=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        finish(reservation=job, publish=True, timeout_ms=0)
    assert len(calls) == 2


@pytest.fixture
def copy_requests(monkeypatch):
    """Return the exact serialized window without loading the native library."""

    def echo(db, operation, *inputs, outputs):
        assert outputs == 1
        assert operation in {"protected_stage_plaintext_page", "protected_rekey_field"}
        return [inputs[-1]]

    monkeypatch.setattr(_database, "protected_call", echo)
    monkeypatch.setattr(_protected, "protected_call", echo)
    db = Mock(spec=af.Database)
    migrate = partial(
        af.Database.migrate_plaintext_table,
        db,
        "reports",
        {},
        source="source.aflite",
        source_sha256="ab" * 32,
        operator_secret=b"operator",
        stage_only=True,
    )
    rekey = partial(
        af.Database.protected_table(db, "reports").rekey_field,
        "ab" * 16,
        "cd" * 16,
        operator_secret=b"operator",
        file_key_id="next",
        field_key_id="next",
    )
    return migrate, rekey


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"timeout_ms": 1},
        {"max_batch_bytes": 1},
        {"timeout_ms": 2**32 - 1, "max_batch_bytes": 2**21},
        {"timeout_ms": None, "max_batch_bytes": None},
    ],
)
def test_copy_limits_are_optional_and_nested(copy_requests, options):
    migrate, rekey = copy_requests
    limits = {key: value for key, value in options.items() if value is not None}
    page = migrate(max_rows=1, operation_id="ab" * 16, **options)
    assert page == {
        "operation_id": "ab" * 16,
        "max_rows": 1,
        "after_rows": 0,
        **({"copy_limits": limits} if limits else {}),
    }
    request = rekey(stage_only=True, after_rows=0, **options)
    assert "timeout_ms" not in request and "max_batch_bytes" not in request
    assert request.get("copy_limits") == (limits or None)
    assert ("copy_limits" in request) == bool(limits)


@pytest.mark.parametrize("field", ["timeout_ms", "max_batch_bytes"])
@pytest.mark.parametrize("value", [False, True, 0, -1, 0.5, "1", 2**32])
def test_copy_limits_reject_invalid_values(copy_requests, field, value):
    migrate, rekey = copy_requests
    with pytest.raises(ValueError, match=field):
        migrate(max_rows=1, operation_id="ab" * 16, **{field: value})
    with pytest.raises(ValueError, match=field):
        rekey(**{field: value})


def test_copy_limits_require_bounded_migration_and_timeout_only_cancellation(copy_requests):
    migrate, rekey = copy_requests
    for limits in (dict(timeout_ms=1), dict(max_batch_bytes=1)):
        with pytest.raises(ValueError, match="max_rows"):
            migrate(**limits)
        with pytest.raises(ValueError, match="max_rows"):
            migrate(stage_only=False, **limits)
    assert rekey(cancel=True, timeout_ms=1)["copy_limits"] == {"timeout_ms": 1}
    for options in (
        {"max_batch_bytes": 1},
        {"max_batch_bytes": 1, "timeout_ms": 1},
        {"stage_only": True, "timeout_ms": 1},
    ):
        with pytest.raises(ValueError):
            rekey(cancel=True, **options)
    with pytest.raises(ValueError, match="max_batch_bytes"):
        migrate(max_rows=1, operation_id="ab" * 16, max_batch_bytes=2**21 + 1)
    with pytest.raises(ValueError, match="max_batch_bytes"):
        rekey(max_batch_bytes=2**21 + 1)
    with pytest.raises(ValueError, match="max_rows"):
        rekey(max_rows=True)
    assert "copy_limits" not in rekey(cancel=True)


def _policy_hex(value: str | list[int]) -> str:
    # Zig JSON emits byte arrays as strings when their bytes are valid UTF-8.
    return (value.encode("utf-8") if isinstance(value, str) else bytes(value)).hex()


def test_policy_hex_preserves_binary_and_utf8_identifiers():
    assert _policy_hex([0, 255, 128]) == "00ff80"
    assert _policy_hex("\x00é") == "00c3a9"


def _proof(
    secret,
    policy,
    grants,
    access,
    *,
    relational,
    auth_revision=7,
    catalog_epoch=None,
    principal="test-user",
    sql_projection=None,
    document_projection=None,
) -> bytes:
    payload = {
        "principal": principal,
        "roles": ["$antfly.sql.role:" + role if relational else role for role in grants],
        "sql_roles": grants if relational else [],
        "auth_revision": auth_revision,
        "table_id": policy["table_id"],
        "table": policy["table"],
        "database": policy["database"],
        "policy_generation": policy["generation"],
        "catalog_epoch": policy["catalog_epoch"] if catalog_epoch is None else catalog_epoch,
        "access": access,
        "expires": int(time.time()) + 25,
    }
    if sql_projection is not None:
        payload["sql_projection"] = sql_projection
    if document_projection is not None:
        payload["document_projection"] = document_projection
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=")
    derived = hmac.digest(secret, b"antfly/row-policy-principal/key/v1", "sha256")
    if binding := policy.get("proof_binding"):
        prefix = b"m1:"
        domain = (
            b"antfly/managed-policy-principal/v1\x00"
            + bytes.fromhex(_policy_hex(policy["id"]))
            + binding["namespace"].encode()
            + b"\x00"
            + binding["physical_name"].encode()
            + b"\x00"
        )
    else:
        prefix = b"v1:"
        domain = b"antfly/row-policy-principal/v1"
    tag = hmac.new(derived, domain + b"hospital\x00" + body, hashlib.sha256)
    return prefix + body + b":" + tag.hexdigest().encode()


def _signed_table_schema(relational):
    roles = ["1" * 32, "2" * 32, "3" * 32] if relational else ["reader", "writer", "decryptor"]
    schema = {
        "storage_mode": "protected_relational" if relational else "protected_document",
        "managed_encryption": {
            "field": "notes",
            "read_role": roles[0],
            "write_role": roles[1],
            "decrypt_role": roles[2],
        },
    }
    if relational:
        row_schema = {
            "type": "object",
            "properties": {"visits": {"type": "integer"}, "notes": {"type": "blob"}},
            "required": ["visits", "notes"],
            "additionalProperties": False,
        }
        schema.update(version=1, default_type="row", document_schemas={"row": {"schema": row_schema}})
    return roles, schema


def _migration_config(tmp_path):
    secret = secrets.token_bytes(32)
    options = {"database": "main", "issuer": "hospital", "auth_revision": 7, "catalog_epoch": 4}
    for provider in ("file_keyring", "field_keyring"):
        keyring = tmp_path / provider
        with os.fdopen(os.open(keyring, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as stream:
            json.dump({"active": "key", "keys": [{"id": "key", "key": secrets.token_hex(32)}]}, stream)
        options[provider] = str(keyring)
    schema = {
        "storage_mode": "protected_document",
        "managed_encryption": {
            "field": "notes",
            "read_role": "reader",
            "write_role": "writer",
            "decrypt_role": "decryptor",
        },
    }
    return secret, options, schema


@pytest.mark.parametrize("phase", ["staged", "installed-before-publication", "stage-removed-before-publication"])
def test_resume_verified_field_migration(require_native, tmp_path, phase):
    source = tmp_path / "input.aflite"
    path = tmp_path / "main"
    secret, options, _ = _migration_config(tmp_path)
    grants = {
        "fields": ["patient.notes", "patient.diagnosis"],
        "read_role": "reader",
        "write_role": "writer",
        "decrypt_roles": ["notes", "diagnosis"],
    }
    schema = {"storage_mode": "protected_document", "managed_encryption": grants}
    row = {"patient": {"notes": "treatment", "diagnosis": "condition", "visits": 2}}
    with af.create(source, storage=af.Storage.LITE) as writer:
        writer.batch_json({"inserts": {"entry": row}})
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    request = _MigrationRequest(source=str(source), source_sha256=digest, operator_secret=secret)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert db.pending_plaintext_migrations(operator_secret=secret) == []
        receipt = db.migrate_plaintext_table("reports", schema, stage_only=True, **request)
        assert receipt["rows"] == 1
        with pytest.raises(af.errors.AntflyError):
            db.pending_plaintext_migrations(operator_secret=secrets.token_bytes(32))
        (job,) = db.pending_plaintext_migrations(operator_secret=secret)
        assert job["table"] == "reports"
        assert job["source_sha256"] == digest
        assert job["file_id"] == receipt["file_id"]
        assert job["rows"] == receipt["rows"]
        assert "reports" not in db.list_tables()
        table = db.protected_table("reports")
        assert table.key_dependencies(operator_secret=secret)["file_id"] == receipt["file_id"]
        inventory = table.file_inventory(operator_secret=secret)
        assert inventory["file_generations"] == [{"role": "pending", "presence": "file", "version": None}]
        with pytest.raises(af.errors.AntflyError):
            db.backup()
    # Simulate a crash on either side of rename. The original media is
    # unavailable when the operator authenticates the pending copy.
    source.rename(tmp_path / "offline.aflite")
    tables = path / "embedded" / "tables"
    (candidate,) = tables.glob(".antfly-protected-*/table.aflite")
    assert candidate.parent.name == ".antfly-protected-" + job["stage_id"]
    if phase != "staged":
        stage = candidate.parent
        candidate = candidate.rename(tables / f"{inventory['table_id']}.aflite")
        if phase == "stage-removed-before-publication":
            for lock in ("table.aflite.lock", "table.aflite.aflite-lock", ".aflite-lease-publication.lock"):
                (stage / lock).unlink(missing_ok=True)
            stage.rmdir()
    original = candidate.read_bytes()
    assert hashlib.sha256(original).hexdigest() == job["file_sha256"]
    offline = dict(options, field_keyring=str(tmp_path / "offline.keyring"))
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(offline, signing_secret=secret)
        assert db.pending_plaintext_migrations(operator_secret=secret) == [job]
        with pytest.raises(af.errors.AntflyError):
            db.protected_table("reports").key_dependencies(operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("reports", schema, **request)
        assert "reports" not in db.list_tables()
    candidate.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("reports", schema, **request)
        assert "reports" not in db.list_tables()
    candidate.write_bytes(original)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.create_table("reports", schema)
        wrong_digest: _MigrationRequest = {**request, "source_sha256": "0" * 64}
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("reports", schema, **wrong_digest)
        for changed in (
            dict(grants, fields=list(reversed(grants["fields"]))),
            dict(grants, decrypt_roles=list(reversed(grants["decrypt_roles"]))),
        ):
            with pytest.raises(af.errors.AntflyError):
                db.migrate_plaintext_table("reports", dict(schema, managed_encryption=changed), **request)
        assert "reports" not in db.list_tables()
        assert db.migrate_plaintext_table("reports", schema, stage_only=True, **request) == receipt
        assert db.migrate_plaintext_table("reports", schema, **request) == receipt
    assert not list(tables.glob(".antfly-protected-*"))
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert db.pending_plaintext_migrations(operator_secret=secret) == []
        assert table.file_inventory(operator_secret=secret)["file_generations"][0]["role"] == "active"
        assert table.key_dependencies(operator_secret=secret)["file_id"] == receipt["file_id"]
        policy = table.policy()["policy"]
        notes = _proof(secret, policy, ["notes", "reader"], "read", relational=False)
        both = _proof(secret, policy, ["diagnosis", "notes", "reader"], "read", relational=False)
        assert table.get(notes, "entry", decrypt=True) == ({"patient": {"notes": "treatment", "visits": 2}}, None)
        assert table.get(both, "entry", decrypt=True) == (row, None)


def test_pending_migration_inventory_survives_independent_publication(require_native, tmp_path):
    source = tmp_path / "input.aflite"
    path = tmp_path / "main"
    secret, options, schema = _migration_config(tmp_path)
    with af.create(source, storage=af.Storage.LITE) as writer:
        writer.batch_json({"inserts": {"entry": {"notes": "private-value"}}})
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    request = _MigrationRequest(source=str(source), source_sha256=digest, operator_secret=secret)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        first = db.migrate_plaintext_table("first", schema, stage_only=True, **request)
        second = db.migrate_plaintext_table("second", schema, stage_only=True, **request)
        assert first["file_id"] != second["file_id"]
        jobs = db.pending_plaintext_migrations(operator_secret=secret)
        assert [job["table"] for job in jobs] == ["first", "second"]
    wrong = secrets.token_bytes(32)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=wrong)
        with pytest.raises(af.errors.AntflyError):
            db.pending_plaintext_migrations(operator_secret=wrong)
    tables = path / "embedded" / "tables"
    staged = {
        hashlib.sha256(file.read_bytes()).hexdigest(): file for file in tables.glob(".antfly-protected-*/table.aflite")
    }
    first_path, second_path = (staged[job["file_sha256"]] for job in jobs)
    spare = tmp_path / "spare"
    first_path.rename(spare)
    second_path.rename(first_path)
    spare.rename(second_path)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        for name in ("first", "second"):
            with pytest.raises(af.errors.AntflyError):
                db.migrate_plaintext_table(name, schema, **request)
        assert db.pending_plaintext_migrations(operator_secret=secret) == jobs
    first_path.rename(spare)
    second_path.rename(first_path)
    spare.rename(second_path)
    unexpected = second_path.parent / "unrelated"
    unexpected.write_bytes(b"preserve")
    source.rename(tmp_path / "offline.aflite")
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("second", schema, **request)
        assert db.pending_plaintext_migrations(operator_secret=secret) == jobs
        assert "second" not in db.list_tables()
        assert unexpected.read_bytes() == b"preserve"
        assert not second_path.exists()
        installed = tables / f"{jobs[1]['table_id']}.aflite"
        assert hashlib.sha256(installed.read_bytes()).hexdigest() == jobs[1]["file_sha256"]
    # The verified file has moved, but the catalog must still remember its
    # stage until the operator has removed the unrelated entry.
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert db.pending_plaintext_migrations(operator_secret=secret) == jobs
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("second", schema, **request)
        assert "second" not in db.list_tables()
        preserved = unexpected.rename(tmp_path / "preserved")
        assert db.migrate_plaintext_table("second", schema, **request) == second
        assert db.pending_plaintext_migrations(operator_secret=secret) == jobs[:1]
        assert "first" not in db.list_tables()
        assert "second" in db.list_tables()
        assert preserved.read_bytes() == b"preserve"
        assert not second_path.parent.exists()
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert db.migrate_plaintext_table("first", schema, **request) == first
        assert db.pending_plaintext_migrations(operator_secret=secret) == []


def _interrupt_copy(path, source, digest, options, schema, secret, *, watch="table.aflite", growth=2 * 1024 * 1024):
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            """
import json, sys
import antfly_embedded as af
path, source, digest, options, schema, key = json.load(sys.stdin)
secret = bytes.fromhex(key)
with af.open(path, storage=af.Storage.DIRECTORY) as db:
    db.configure_protected_tables(options, signing_secret=secret)
    db.migrate_plaintext_table("reports", schema, source=source, source_sha256=digest,
                               operator_secret=secret, stage_only=True)
""",
        ],
        stdin=subprocess.PIPE,
        env={
            **os.environ,
            "PYTHONPATH": str(Path(af.__file__).resolve().parent.parent)
            + os.pathsep
            + os.environ.get("PYTHONPATH", ""),
        },
    )
    try:
        assert child.stdin is not None
        child.stdin.write(json.dumps([str(path), str(source), digest, options, schema, secret.hex()]).encode())
        child.stdin.close()
        tables = path / "embedded" / "tables"
        deadline = time.monotonic() + 60
        initial = None
        while time.monotonic() < deadline and child.poll() is None:
            candidate = next(tables.glob(f".antfly-protected-*/{watch}"), None)
            if candidate:
                size = candidate.stat().st_size
                if initial is None:
                    initial = size
                if size >= initial + growth:
                    break
            time.sleep(0.005)
        else:
            pytest.fail(f"copy did not reach interruption point (exit={child.poll()})")
    finally:
        child.kill()
        child.wait(timeout=10)


@pytest.mark.parametrize("cancel", [False, True], ids=["resume", "cancel"])
def test_resume_interrupted_field_copy(require_native, tmp_path, cancel):
    source = tmp_path / "input.aflite"
    path = tmp_path / "main"
    secret, options, schema = _migration_config(tmp_path)
    total = 4096 if cancel else int(os.environ.get("ANTFLY_PLAINTEXT_COPY_ROWS", "4096"))
    assert total >= 4096
    width = len(str(total)) + 1

    def key(i):
        return f"visit-{i:0{width}}"

    def row(i):
        if cancel and i == total - 1:
            # A deterministic conversion error after multiple durable pages.
            return {"count": i}
        return {"count": i, "notes": f"private-{i}-" + "x" * 1024}

    with af.create(source, storage=af.Storage.LITE) as writer:
        for start in range(0, total, 256):
            writer.batch_json({"inserts": {key(i): row(i) for i in range(start, min(start + 256, total))}})
    with source.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    _interrupt_copy(path, source, digest, options, schema, secret)

    request = _MigrationRequest(source=str(source), source_sha256=digest, operator_secret=secret)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        (job,) = db.pending_plaintext_migrations(operator_secret=secret)
        assert job["state"] == "copying"
        assert job["file_sha256"] is None
        assert job["rows"] == 0
        pending = db.protected_table("reports")
        assert pending.key_dependencies(operator_secret=secret)["file_id"] == job["file_id"]
        assert "reports" not in db.list_tables()
        wrong_digest: _MigrationRequest = {**request, "source_sha256": "0" * 64}
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("reports", schema, **wrong_digest)
        offline = source.rename(tmp_path / "offline.aflite")
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("reports", schema, **request)
        with af.create(source, storage=af.Storage.LITE) as other:
            other.batch_json({"inserts": {"different": row(0)}})
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("reports", schema, **request)
        offline.replace(source)
        if cancel:
            _cancel_interrupted_copy(db, path, job, secret, options, schema, request)
            return
        receipt = db.migrate_plaintext_table("reports", schema, stage_only=True, **request)
        assert receipt["file_id"] == job["file_id"]
        assert receipt["rows"] == total
        assert 0 < receipt["resumed_rows"] < total
        assert receipt["resumed_rows"] % 256 == 0
        (verified,) = db.pending_plaintext_migrations(operator_secret=secret)
        assert verified["state"] == "verified"
        with pytest.raises(af.errors.AntflyError):
            db.cancel_plaintext_copy("reports", file_id=job["file_id"], operator_secret=secret)
        source.rename(offline)
        assert db.migrate_plaintext_table("reports", schema, **request) == receipt
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        for start in range(0, total, 256):
            # Renew the short-lived grants during long qualification runs.
            read = _proof(secret, policy, ["reader"], "read", relational=False)
            decrypt = _proof(secret, policy, ["reader", "decryptor"], "read", relational=False)
            stop = min(start + 256, total)
            for i in range(start, stop):
                assert table.get(decrypt, key(i), decrypt=True) == (row(i), None)
            for i in (start, stop - 1):
                assert table.get(read, key(i)) == ({"count": i}, None)
    with offline.open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == digest


def _cancel_interrupted_copy(db, path, job, secret, options, schema, request: _MigrationRequest):
    file_id = job["file_id"]
    source = Path(request["source"])
    with pytest.raises(af.errors.AntflyError):
        db.migrate_plaintext_table("reports", schema, **request)
    for key, candidate_id in ((secrets.token_bytes(32), file_id), (secret, "0" * 32), (secret, "bad")):
        with pytest.raises(af.errors.AntflyError):
            db.cancel_plaintext_copy("reports", file_id=candidate_id, operator_secret=key)
    assert db.pending_plaintext_migrations(operator_secret=secret) == [job]
    (candidate,) = (path / "embedded" / "tables").glob(".antfly-protected-*/table.aflite")
    # Absence alone cannot authorize forgetting an unverified reservation.
    installed = candidate.rename(candidate.parent.parent / f"{job['table_id']}.aflite")
    with pytest.raises(af.errors.AntflyError):
        db.cancel_plaintext_copy("reports", file_id=file_id, operator_secret=secret)
    saved = installed.rename(candidate.parent / "saved")
    with pytest.raises(af.errors.AntflyError):
        db.cancel_plaintext_copy("reports", file_id=file_id, operator_secret=secret)
    candidate.symlink_to(source)
    with pytest.raises(af.errors.AntflyError):
        db.cancel_plaintext_copy("reports", file_id=file_id, operator_secret=secret)
    assert candidate.is_symlink()
    saved.replace(candidate)
    assert db.pending_plaintext_migrations(operator_secret=secret) == [job]
    region = candidate.parent / "table.aflite.aflite-lock"
    region.write_bytes(b"foreign")
    with pytest.raises(af.errors.AntflyError):
        db.cancel_plaintext_copy("reports", file_id=file_id, operator_secret=secret)
    assert region.read_bytes() == b"foreign"
    assert db.pending_plaintext_migrations(operator_secret=secret) == [job]
    # An interrupted sidecar create can leave an empty lock before setup.
    region.write_bytes(b"")
    # An unknown sibling blocks rmdir after unlink. Reopen to exercise
    # the durable cancellation state without granting recursive deletion.
    unknown = candidate.parent / "unexpected"
    unknown.write_bytes(b"preserve")
    with pytest.raises(af.errors.AntflyError):
        db.cancel_plaintext_copy("reports", file_id=file_id, operator_secret=secret)
    assert not candidate.exists()
    assert unknown.read_bytes() == b"preserve"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == request["source_sha256"]
    db.close()
    with af.open(path, storage=af.Storage.DIRECTORY) as reopened:
        reopened.configure_protected_tables(options, signing_secret=secret)
        (pending,) = reopened.pending_plaintext_migrations(operator_secret=secret)
        assert pending == dict(job, state="cancelling")
        with pytest.raises(af.errors.AntflyError):
            reopened.migrate_plaintext_table("reports", schema, **request)
        unknown.rename(path / "preserved")
        reopened.cancel_plaintext_copy("reports", file_id=file_id, operator_secret=secret)
        assert reopened.pending_plaintext_migrations(operator_secret=secret) == []
        assert not candidate.parent.exists()
        replacement = path.parent / "corrected.aflite"
        with af.create(replacement, storage=af.Storage.LITE) as writer:
            writer.batch_json({"inserts": {"a": {"notes": "corrected"}}})
        receipt = reopened.migrate_plaintext_table(
            "reports",
            schema,
            source=str(replacement),
            source_sha256=hashlib.sha256(replacement.read_bytes()).hexdigest(),
            operator_secret=secret,
        )
        assert receipt["rows"] == 1
        assert receipt["file_id"] != file_id
        with pytest.raises(af.errors.AntflyError):
            reopened.cancel_plaintext_copy("reports", file_id=file_id, operator_secret=secret)
        assert "reports" in reopened.list_tables()


def released_field_export():
    # Unmodified v0.3.12 arm64 CLI (d9c0ce1e605d) wrote a v7 Lite file
    # using lite init and lite batch, then ran lite export on the closed file.
    source = Path(__file__).with_name("data") / "field-v0.3.12.afb"
    digest = "60b03b18c4df37878f4fd0b4e22d08147c457eb5cadbb0878df980c741195718"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == digest
    return source, digest


@pytest.mark.parametrize(
    "name,substitution",
    [
        ("table.aflite.lock", "marker"),
        ("table.aflite.aflite-lock", "marker"),
        (".aflite-lease-publication.lock", "marker"),
        ("table.aflite.lock", "hardlink"),
        ("table.aflite.aflite-lock", "symlink"),
        ("table.aflite.aflite-lock", "other-region"),
    ],
)
def test_verified_migration_preserves_foreign_sidecars(require_native, tmp_path, name, substitution):
    if substitution == "symlink" and os.name != "posix":
        pytest.skip("requires symlinks")
    fixture, digest = released_field_export()
    source = tmp_path / "input.afb"
    shutil.copyfile(fixture, source)
    path = tmp_path / "recovered"
    secret, options, schema = _migration_config(tmp_path)
    request = _MigrationRequest(source=str(source), source_sha256=digest, operator_secret=secret)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        receipt = db.migrate_plaintext_table("reports", schema, stage_only=True, **request)
        if substitution == "other-region":
            db.migrate_plaintext_table("other", schema, stage_only=True, **request)
        jobs = db.pending_plaintext_migrations(operator_secret=secret)
    source.unlink()
    tables = path / "embedded" / "tables"
    stage = tables / (".antfly-protected-" + jobs[0]["stage_id"])
    lock = stage / name
    saved = lock.rename(tmp_path / "saved") if lock.exists() else None
    foreign = tmp_path / "foreign"
    foreign.write_bytes(b"")
    if substitution == "symlink":
        lock.symlink_to(foreign)
    elif substitution == "hardlink":
        lock.hardlink_to(foreign)
    elif substitution == "other-region":
        other = tables / (".antfly-protected-" + jobs[1]["stage_id"]) / name
        shutil.copyfile(other, lock)
    else:
        lock.write_bytes(b"antfly-lite-session-v1:0-extra")
    original = lock.read_bytes()
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        with pytest.raises(af.errors.AntflyError):
            table.key_dependencies(operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            table.file_inventory(operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("reports", schema, **request)
        assert db.pending_plaintext_migrations(operator_secret=secret) == jobs
        assert "reports" not in db.list_tables()
        assert lock.read_bytes() == original
        assert foreign.read_bytes() == b""
        assert (stage / "table.aflite").is_file()
        lock.unlink()
        if saved:
            saved.rename(lock)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert db.migrate_plaintext_table("reports", schema, **request) == receipt
        assert db.pending_plaintext_migrations(operator_secret=secret) == jobs[1:]
        assert not stage.exists()


def test_released_plaintext_field_migration(require_native, tmp_path):
    source, digest = released_field_export()
    path = tmp_path / "recovered"
    secret, options, schema = _migration_config(tmp_path)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        receipt = db.migrate_plaintext_table(
            "reports", schema, source=str(source), source_sha256=digest, operator_secret=secret
        )
        assert receipt["rows"] == 1
        assert receipt["source_sha256"] == digest
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        read = _proof(secret, policy, ["reader"], "read", relational=False)
        decrypt = _proof(secret, policy, ["reader", "decryptor"], "read", relational=False)
        assert table.get(read, "a") == ({"count": 1}, None)
        assert table.get(decrypt, "a", decrypt=True) == ({"count": 1, "notes": "released-test-value"}, None)
    assert not list(path.rglob(".antfly-protected-*"))
    for file in path.rglob("*"):
        if file.is_file():
            assert b"released-test-value" not in file.read_bytes()


def _column_schemas():
    plain = {
        "version": 1,
        "storage_mode": "relational",
        "default_type": "row",
        "relational_indexes": [{"name": "by_visits", "keys": [{"column": "visits"}]}],
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {"visits": {"type": "integer"}, "notes": {"type": "blob"}},
                    "required": ["visits", "notes"],
                    "additionalProperties": False,
                }
            }
        },
    }
    roles = ["1" * 32, "2" * 32, "3" * 32]
    schema = {
        "storage_mode": "protected_relational",
        **{k: v for k, v in plain.items() if k != "storage_mode"},
        "managed_encryption": {
            "field": "notes",
            "read_role": roles[0],
            "write_role": roles[1],
            "decrypt_role": roles[2],
            "index_read_roles": [{"index": "by_visits", "role": "4" * 32}],
        },
    }
    return plain, roles, schema


def released_column_export(tmp_path):
    # v0.3.12 Darwin arm64 CLI d9c0ce1e605d. Reproduce with lite init,
    # lite schema set (_column_schemas()[0]), one lite batch containing
    # the rows below (notes as Base64), then lite check and lite export.
    archive = Path(__file__).with_name("data") / "columns-v0.3.12.afb.gz"
    digest = "48cf0070ae3b9ba8ec11b45ceaf84f8acfc3cbe8ee23282f872ea66530cc7138"
    source = tmp_path / "released.afb"
    source.write_bytes(gzip.decompress(archive.read_bytes()))
    assert hashlib.sha256(source.read_bytes()).hexdigest() == digest
    return source, digest


@pytest.mark.parametrize("phase", ["import", "copy", "cancel"])
def test_released_portable_column_interruption(require_native, tmp_path, phase):
    source, digest = released_column_export(tmp_path)
    secret, options, _ = _migration_config(tmp_path)
    _, roles, schema = _column_schemas()
    path = tmp_path / "main"
    request = _MigrationRequest(source=str(source), source_sha256=digest, operator_secret=secret)
    if phase == "copy":
        _interrupt_copy(path, source, digest, options, schema, secret)
    else:
        _interrupt_copy(path, source, digest, options, schema, secret, watch="import.aflite", growth=512 * 1024)
    (stage,) = path.rglob(".antfly-protected-*")
    assert (stage / "table.aflite").is_file()
    assert (stage / "import.aflite").is_file()
    marker = b"binary-private-legacy-"
    for file in stage.iterdir():
        if file.is_file():
            data = file.read_bytes()
            assert marker not in data and base64.b64encode(marker[:21]) not in data
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        (job,) = db.pending_plaintext_migrations(operator_secret=secret)
        assert job["state"] == "copying" and job["source_sha256"] == digest
        assert "reports" not in db.list_tables()
        if phase == "cancel":
            if os.name == "posix":
                # Refuse to clean a substituted scratch path. The same
                # reservation must remain cancellable after repair.
                scratch = stage / "import.aflite"
                saved = scratch.rename(tmp_path / "saved.aflite")
                scratch.symlink_to(source)
                with pytest.raises(af.errors.AntflyError):
                    db.cancel_plaintext_copy("reports", file_id=job["file_id"], operator_secret=secret)
                assert scratch.is_symlink()
                saved.replace(scratch)
            db.cancel_plaintext_copy("reports", file_id=job["file_id"], operator_secret=secret)
            assert db.pending_plaintext_migrations(operator_secret=secret) == []
            assert not stage.exists()
            assert hashlib.sha256(source.read_bytes()).hexdigest() == digest
            return
        # Scratch is never trusted for recovery. Rebuild it from the pinned
        # original, including when the candidate already has a copy cursor.
        (stage / "import.aflite").write_bytes(b"partial")
        staged = db.migrate_plaintext_table("reports", schema, stage_only=True, **request)
        assert staged["file_id"] == job["file_id"] and staged["rows"] == 1025
        if phase == "copy":
            assert 0 < staged["resumed_rows"] < 1025 and staged["resumed_rows"] % 256 == 0
        else:
            assert staged["resumed_rows"] == 0
        assert not list(stage.glob("import.aflite*"))
        assert hashlib.sha256(source.read_bytes()).hexdigest() == digest
        source.unlink()
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert db.migrate_plaintext_table("reports", schema, **request) == staged
        assert not list(path.rglob(".antfly-protected-*"))
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        for start in range(0, 1025, 256):
            read = _proof(secret, policy, roles[:1], "read", relational=True)
            decrypt = _proof(secret, policy, [roles[0], roles[2]], "read", relational=True)
            for i in range(start, min(start + 256, 1025)):
                key = f"row-{i:05d}"
                value = marker + b"\x00\xff" + i.to_bytes(4, "little") + b"x" * 1024
                assert table.get(read, key) == ({"visits": i}, None)
                assert table.get(decrypt, key, decrypt=True) == ({"visits": i}, value)


def test_plaintext_column_migration(require_native, tmp_path):
    source = tmp_path / "columns.aflite"
    path = tmp_path / "main"
    secret, options, _ = _migration_config(tmp_path)
    plain, roles, schema = _column_schemas()
    value = b"binary-private-legacy-\x00\xff"
    with af.create(source, storage=af.Storage.LITE) as writer:
        writer.set_schema(plain)
        writer.batch_json({"inserts": {"first": {"visits": 5, "notes": base64.b64encode(value).decode()}}})
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table(
                "reports",
                dict(schema, relational_indexes=[]),
                source=str(source),
                source_sha256=digest,
                operator_secret=secret,
            )
        assert "reports" not in db.list_tables()
        request = _MigrationRequest(source=str(source), source_sha256=digest, operator_secret=secret)
        staged = db.migrate_plaintext_table("reports", schema, stage_only=True, **request)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        changed = dict(schema["managed_encryption"], index_read_roles=[{"index": "by_visits", "role": "5" * 32}])
        with pytest.raises(af.errors.AntflyError):
            db.migrate_plaintext_table("reports", dict(schema, managed_encryption=changed), **request)
        assert "reports" not in db.list_tables()
        receipt = db.migrate_plaintext_table("reports", schema, **request)
        assert staged == receipt
        assert receipt["rows"] == 1
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        read = _proof(secret, policy, roles[:1], "read", relational=True)
        decrypt = _proof(secret, policy, [roles[0], roles[2]], "read", relational=True)
        assert table.get(read, "first") == ({"visits": 5}, None)
        assert table.get(decrypt, "first", decrypt=True) == ({"visits": 5}, value)


@pytest.mark.parametrize("relational", [False, True], ids=["document", "relational"])
def test_protected_copy_limits_resume(require_native, tmp_path, relational):
    source = tmp_path / "input.aflite"
    root = tmp_path / "managed"
    secret, options, schema = _migration_config(tmp_path)
    for field in ("file_keyring", "field_keyring"):
        path = Path(options[field])
        ring = json.loads(path.read_bytes())
        ring["keys"].append({"id": "next", "key": secrets.token_hex(32)})
        path.write_text(json.dumps(ring))

    roles = ["reader", "writer", "decryptor"]
    private = b"private-note-\x00\xff"
    with af.create(source, storage=af.Storage.LITE) as writer:
        if relational:
            plain, roles, schema = _column_schemas()
            writer.set_schema(plain)
        notes = base64.b64encode(private).decode() if relational else "only this row"
        writer.batch_json({"inserts": {"entry": {"visits": 5, "notes": notes}}})

    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    request = _MigrationRequest(source=str(source), source_sha256=digest, operator_secret=secret)
    migration_id = secrets.token_hex(16)
    with af.open(root, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.InvalidArgumentError):
            db.migrate_plaintext_table(
                "reports", schema, **request, stage_only=True, max_rows=8, operation_id=migration_id, max_batch_bytes=1
            )
        assert "reports" not in db.list_tables()

    # Only the per-call resource limits change after each rejected page.
    with af.open(root, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        stage = db.migrate_plaintext_table(
            "reports",
            schema,
            **request,
            stage_only=True,
            max_rows=8,
            operation_id=migration_id,
            max_batch_bytes=2 << 20,
            timeout_ms=60_000,
        )
        assert stage["rows"] == 1 and stage["verified"]
        (job,) = db.pending_plaintext_migrations(operator_secret=secret)
        assert job["operation_id"] == migration_id
        # Only the sealed reservation remains mounted during verification
        # and publication. No retry may reopen or recreate the source.
        detached = source.rename(tmp_path / "detached-source.aflite")

    with af.open(root, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        finish = partial(db.finish_plaintext_migration, "reports", schema, operator_secret=secret, timeout_ms=60_000)
        for field, value in (
            ("table_id", job["table_id"] + 1),
            ("rows", job["rows"] + 1),
            ("operation_id", None),
            ("file_id", secrets.token_hex(16)),
            ("stage_id", secrets.token_hex(16)),
            ("file_sha256", secrets.token_hex(32)),
            ("source_sha256", secrets.token_hex(32)),
        ):
            with pytest.raises(af.errors.AntflyError):
                finish(reservation={**job, field: value}, publish=True)
        assert db.pending_plaintext_migrations(operator_secret=secret) == [job]
        assert "reports" not in db.list_tables()
        verified = finish(reservation=job, publish=False)
        assert finish(reservation=job, publish=False) == verified
        assert "reports" not in db.list_tables()
        published = finish(reservation=job, publish=True)
        assert published == verified and published["file_id"] == stage["file_id"]
        assert not source.exists()
        detached.rename(source)
        table = db.protected_table("reports")
        rekey = _RekeyRequest(
            operation_id=secrets.token_hex(16),
            expected_file_id=published["file_id"],
            file_key_id="next",
            field_key_id="next",
            max_rows=8,
            operator_secret=secret,
        )
        with pytest.raises(af.errors.InvalidArgumentError):
            table.rekey_field(**rekey, stage_only=True, after_rows=0, max_batch_bytes=1)
        assert table.key_dependencies(operator_secret=secret)["file_id"] == published["file_id"]

    with af.open(root, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        staged = table.rekey_field(**rekey, stage_only=True, after_rows=0, max_batch_bytes=1 << 20, timeout_ms=60_000)
        assert staged["rows_copied"] == 1 and not staged["complete"]
        claim = dict(file_id=staged["staged_file_id"], rows_copied=1)
        assert table.rekey_field(**rekey, stage_only=True, verified_successor=claim, timeout_ms=60_000) == staged
        installed = table.rekey_field(**rekey, verified_successor=claim, timeout_ms=60_000, max_batch_bytes=2 << 20)
        assert installed["complete"] and installed["file_id"] == claim["file_id"]
        assert table.rekey_field(**rekey) == installed

    with af.open(root, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        proof = _proof(secret, policy, [roles[0], roles[2]], "read", relational=relational)
        expected = ({"visits": 5}, private) if relational else ({"visits": 5, "notes": notes}, None)
        assert table.get(proof, "entry", decrypt=True) == expected
    assert hashlib.sha256(source.read_bytes()).hexdigest() == digest


def test_plaintext_table_migration(require_native, tmp_path):
    source = tmp_path / "source.aflite"
    path = tmp_path / "main"
    secret, options, schema = _migration_config(tmp_path)
    rows = {f"visit-{i:05}": {"count": i, "notes": f"legacy-private-{i}"} for i in range(4097)}
    items = list(rows.items())
    with af.create(source, storage=af.Storage.LITE) as writer:
        for start in range(0, len(rows), 256):
            writer.batch_json({"inserts": dict(items[start : start + 256])})
    named = tmp_path / "named.aflite"
    with af.create(named, storage=af.Storage.LITE) as writer:
        writer.create_table("child", {})
    invalid = tmp_path / "incomplete.aflite"
    with af.create(invalid, storage=af.Storage.LITE) as writer:
        writer.batch_json({"inserts": dict(items[:256])})
        writer.batch_json({"inserts": {"zz": {"count": -1}}})
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)

        def migrate(pin=digest, credential=secret):
            return db.migrate_plaintext_table(
                "reports", schema, source=str(source), source_sha256=pin, operator_secret=credential
            )

        with pytest.raises(af.errors.AntflyError):
            migrate(credential=secrets.token_bytes(32))
        with pytest.raises(af.errors.AntflyError):
            migrate(pin="0" * 64)
        for rejected in (named, invalid):
            with pytest.raises(af.errors.AntflyError):
                db.migrate_plaintext_table(
                    "reports",
                    schema,
                    source=str(rejected),
                    source_sha256=hashlib.sha256(rejected.read_bytes()).hexdigest(),
                    operator_secret=secret,
                )
        assert "reports" not in db.list_tables()
        assert not list((path / "embedded" / "tables").rglob("*.aflite"))
        receipt = migrate()
        assert receipt["source_sha256"] == digest
        assert receipt["rows"] == len(rows)
        with pytest.raises(af.errors.AntflyError):
            migrate()
    assert hashlib.sha256(source.read_bytes()).hexdigest() == digest
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        assert table.key_dependencies(operator_secret=secret)["file_id"] == receipt["file_id"]
        read = _proof(secret, policy, ["reader"], "read", relational=False)
        decrypt = _proof(secret, policy, ["reader", "decryptor"], "read", relational=False)
        for key, value in rows.items():
            assert table.get(decrypt, key, decrypt=True) == (value, None)
            if value["count"] % 256 == 0:
                assert table.get(read, key) == ({"count": value["count"]}, None)
        with pytest.raises(af.errors.AntflyError):
            table.get(read, "visit-00000", decrypt=True)
    for file in path.rglob("*"):
        if file.is_file():
            assert b"legacy-private-" not in file.read_bytes()


@pytest.mark.parametrize("relational", [False, True], ids=["document", "relational"])
@pytest.mark.parametrize("sql_ddl", [False, True], ids=["schema", "sql-ddl"])
def test_named_protected_tables_with_signed_grants(require_native, tmp_path, relational, sql_ddl):
    path = tmp_path / "main"
    secret = secrets.token_bytes(32)
    options = {"database": "main", "issuer": "hospital", "auth_revision": 7, "catalog_epoch": 4}
    for provider in ("file_keyring", "field_keyring"):
        keyring = tmp_path / provider
        with os.fdopen(os.open(keyring, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as stream:
            json.dump({"active": "key", "keys": [{"id": "key", "key": secrets.token_hex(32)}]}, stream)
        options[provider] = str(keyring)
    roles, schema = _signed_table_schema(relational)
    columns = "visits BIGINT NOT NULL, notes BYTEA NOT NULL" if relational else ""
    grants = json.dumps(schema["managed_encryption"])
    statement = f"CREATE TABLE reports({columns}) WITH (antfly.storage_mode='{schema['storage_mode']}', antfly.managed_encryption='{grants}')"
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        if sql_ddl:
            with pytest.raises(SQLStateError) as unavailable:
                db.sql(statement)
            assert unavailable.value.sqlstate == "0A000"
            assert "reports" not in db.list_tables()
        db.configure_protected_tables(options, signing_secret=secret)
        receipt = None
        if sql_ddl:
            result = db.sql(statement)
            assert result["command_tag"] == "CREATE TABLE"
            receipt = result["ddl_receipt"]
            assert (receipt["state"], receipt["database"], receipt["namespace"], receipt["table"]) == (
                "ready",
                "main",
                "public",
                "reports",
            )
            with pytest.raises(SQLStateError) as ambiguous:
                db.sql(statement.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1))
            assert ambiguous.value.sqlstate == "0A000"
        else:
            db.create_table("reports", schema)
        assert "reports" in db.list_tables()
        table = db.protected_table("reports")
        enrollment = table.policy()
        assert len(bytes(enrollment["enrollment_tag"])) == 32
        policy = enrollment["policy"]
        assert table.key_dependencies(operator_secret=secret) == {
            "file_id": _policy_hex(enrollment["enrolled_file_id"]),
            "policy_id": _policy_hex(policy["id"]),
            "file_wrapping_key_id": "key",
            "field_wrapping_key_id": "key",
            "file_cipher": "aes256-gcm",
            "file_envelope_cipher": "aes256-gcm",
            "file_scope_cipher": "aes256-gcm",
            "field_envelope_cipher": "aes256-gcm",
            "field_value_cipher": "aes256-gcm",
        }
        with pytest.raises(af.errors.AntflyError):
            table.key_dependencies(operator_secret=secrets.token_bytes(32))
        if sql_ddl:
            assert receipt is not None
            assert int(receipt["table_id"]) == policy["table_id"]
            assert receipt["enrolled_file_id"] == _policy_hex(enrollment["enrolled_file_id"])
            assert receipt["schema_version"] == (1 if relational else 0)
        assert policy["proof_binding"] == {
            "namespace": "public",
            "physical_name": f"embedded/tables/{policy['table_id']}",
        }
        separate = {**policy, "id": list(secrets.token_bytes(16))}
        historical = dict(policy)
        del historical["proof_binding"]
        wrong_owner = {**policy, "proof_binding": {**policy["proof_binding"], "physical_name": "embedded/tables/99"}}
        for scope in (historical, separate, wrong_owner):
            wrong_scope = _proof(secret, scope, roles[:1], "read", relational=relational)
            with pytest.raises(af.errors.InvalidArgumentError):
                table.get(wrong_scope, "unreadable")
        author = _proof(secret, policy, roles[1:2], "write", relational=relational)
        read = _proof(secret, policy, roles[:1], "read", relational=relational)
        decrypt = _proof(secret, policy, [roles[0], roles[2]], "read", relational=relational)
        public = {"visits": 2}
        binary = b"private-sdk-marker\x00\xff"
        document_note = "private-sdk-marker"
        if relational:
            table.put(author, "key", public, private_bytes=binary)
        else:
            table.put(author, "key", {**public, "notes": document_note})
            payload = {**public, "notes": document_note}
            table.batch(author, [("another", payload), ("third", payload)])
            with pytest.raises(af.errors.InvalidArgumentError):
                table.batch(author, [af.WriteIntent("another", delete=True), ("invalid", public)])
            assert table.get(decrypt, "another", decrypt=True) == (payload, None)
            table.batch(author, [af.WriteIntent("third", delete=True), ("fourth", payload)])
            with pytest.raises(af.errors.NotFoundError):
                table.get(read, "third")
        with pytest.raises(af.errors.InvalidArgumentError):
            db.open_table("reports")
        with pytest.raises(af.errors.InvalidArgumentError):
            db.backup()
        assert b"private-sdk-marker" not in (path / "embedded" / "tables" / f"{policy['table_id']}.aflite").read_bytes()
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        wrong_signer = secrets.token_bytes(32)
        db.configure_protected_tables(options, signing_secret=wrong_signer)
        with pytest.raises(af.errors.AntflyError):
            db.protected_table("reports").policy()
        with pytest.raises(af.errors.AntflyError):
            db.protected_table("reports").rewrap_key("file", "key", operator_secret=wrong_signer)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        table = db.protected_table("reports")
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(read, "key")
        db.configure_protected_tables(options, signing_secret=secret)
        assert table.get(read, "key") == (public, None)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(read, "key", decrypt=True)
        expected = (public, binary) if relational else ({**public, "notes": document_note}, None)
        assert table.get(decrypt, "key", decrypt=True) == expected
        if relational:
            assert table.select(read, "SELECT visits FROM reports WHERE visits = $1", [2])["rows"] == [["2"]]
        table.delete(author, "key")
        with pytest.raises(af.errors.NotFoundError):
            table.get(read, "key")
        db.set_protected_table_revisions(8, 5)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.delete(author, "key")
        renewed = _proof(
            secret,
            policy,
            roles[1:2],
            "write",
            relational=relational,
            auth_revision=8,
            catalog_epoch=5 if relational else policy["catalog_epoch"],
        )
        if relational:
            table.put(renewed, "after-revision", public, private_bytes=binary)
        else:
            table.put(renewed, "after-revision", {**public, "notes": document_note})


@pytest.mark.parametrize("independent_roles", [False, True], ids=["shared-role", "separate-roles"])
def test_named_relational_columns_survive_archive_and_restore(require_native, tmp_path, independent_roles):
    from test_file_encryption import write_ring

    source = tmp_path / "source"
    archive = tmp_path / "report.afe"
    archive_key = write_ring(tmp_path / "archive.keys")
    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    reader, writer, decryptor, notes_role = (digit * 32 for digit in "1234")
    grant_shape = {"decrypt_roles": [decryptor, notes_role]} if independent_roles else {"decrypt_role": decryptor}
    grants = json.dumps({"fields": ["attachment", "notes"], "read_role": reader, "write_role": writer, **grant_shape})
    notes = b"private-note-\x00\xff" + secrets.token_bytes(32)
    private = {"notes": notes, "attachment": b""}
    public = {"visits": 4}
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.sql(
            "CREATE TABLE reports(visits BIGINT NOT NULL, notes BYTEA NOT NULL, attachment BYTEA NOT NULL) "
            f"WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='{grants}')"
        )
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        assert policy["fields"] == ["attachment", "notes"]
        write = _proof(secret, policy, [writer], "write", relational=True)
        read = _proof(secret, policy, [reader], "read", relational=True)
        full_roles = [reader, decryptor, notes_role] if independent_roles else [reader, decryptor]
        decrypt = _proof(secret, policy, full_roles, "read", relational=True)
        attachment_only = _proof(secret, policy, [reader, decryptor], "read", relational=True)
        notes_only = _proof(secret, policy, [reader, notes_role], "read", relational=True)
        first = _proof(secret, policy, full_roles, "read", relational=True, sql_projection=1)
        second = _proof(secret, policy, full_roles, "read", relational=True, sql_projection=2)
        table.put_columns(write, "row", public, private_columns=private)
        with pytest.raises(ValueError, match="match the enrolled columns"):
            table.put_columns(write, "row", {"visits": 5}, private_columns={"notes": b"replacement"})
        with pytest.raises(af.errors.AntflyError):
            table.put(write, "row", {"visits": 5}, private_bytes=notes)
        with pytest.raises(af.errors.AntflyError):
            table.get_columns(read, "row", decrypt=True)
        assert table.get_columns(read, "row") == (public, None)
        assert table.get_columns(decrypt, "row", decrypt=True) == (public, private)
        assert table.get_columns(first, "row", decrypt=True) == (public, {"attachment": b""})
        assert table.get_columns(second, "row", decrypt=True) == (public, {"notes": notes})
        if independent_roles:
            assert table.get_columns(attachment_only, "row", decrypt=True) == (public, {"attachment": b""})
            assert table.get_columns(notes_only, "row", decrypt=True) == (public, {"notes": notes})
        # Even a correctly signed mixed-format grant cannot authorize a read.
        mixed = _proof(
            secret, policy, full_roles, "read", relational=True, sql_projection=1, document_projection=["attachment"]
        )
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get_columns(mixed, "row", decrypt=True)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get_columns(first, "row")
        for mask in (0, 4, 5):
            invalid = _proof(secret, policy, full_roles, "read", relational=True, sql_projection=mask)
            with pytest.raises(af.errors.InvalidArgumentError):
                table.get_columns(invalid, "row", decrypt=True)
        if independent_roles:
            partial = _proof(secret, policy, [reader, decryptor], "read", relational=True, sql_projection=3)
            with pytest.raises(af.errors.InvalidArgumentError):
                table.get_columns(partial, "row", decrypt=True)
        selected = table.select(read, "SELECT * FROM reports")
        columns = [column["name"] for column in selected["columns"]]
        assert {"attachment", "notes"}.isdisjoint(columns)
        assert [row[columns.index("visits")] for row in selected["rows"]] == ["4"]
        query = "SELECT notes, octet_length(notes) FROM reports WHERE visits = $1"
        expected = [[r"\x" + notes.hex(), str(len(notes))]]
        with pytest.raises(af.errors.InvalidArgumentError):
            table.select(decrypt, "SELECT notes FROM reports")
        with pytest.raises(af.errors.InvalidArgumentError):
            table.select(read, query, [4], decrypt=True)
        assert table.select(second, query, [4], decrypt=True)["rows"] == expected
        assert table.select(first, "SELECT attachment FROM reports", decrypt=True)["rows"] == [[r"\x"]]
        filtered = "SELECT visits FROM reports WHERE octet_length(notes) > 0"
        assert table.select(decrypt, filtered, decrypt=True)["rows"] == [["4"]]
        with pytest.raises(af.errors.InvalidArgumentError):
            table.select(first, filtered, decrypt=True)
        if independent_roles:
            with pytest.raises(af.errors.InvalidArgumentError):
                table.select(attachment_only, "SELECT notes FROM reports", decrypt=True)
        db.backup_to_file(archive, keyring=archive_key)

    encoded = archive.read_bytes()
    assert notes not in encoded and base64.b64encode(notes) not in encoded
    shutil.rmtree(source)
    with af.open(tmp_path / "restored", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.import_encrypted_file(archive, keyring=archive_key)
        table = db.protected_table("reports")
        assert table.get_columns(read, "row") == (public, None)
        assert table.get_columns(decrypt, "row", decrypt=True) == (public, private)
        assert table.get_columns(first, "row", decrypt=True) == (public, {"attachment": b""})
        assert table.get_columns(second, "row", decrypt=True) == (public, {"notes": notes})
        if independent_roles:
            assert table.get_columns(attachment_only, "row", decrypt=True) == (public, {"attachment": b""})
            assert table.get_columns(notes_only, "row", decrypt=True) == (public, {"notes": notes})
        raw = table.select(second, query, [4], decrypt=True, raw=True)
        assert isinstance(raw, bytes) and json.loads(raw)["rows"] == expected
        db.set_protected_table_revisions(8, 4)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get_columns(second, "row", decrypt=True)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.select(second, query, [4], decrypt=True)
        renewed = _proof(secret, policy, full_roles, "read", relational=True, sql_projection=2, auth_revision=8)
        assert table.select(renewed, query, [4], decrypt=True)["rows"] == expected


def test_document_decryption_redacts_independently_protected_siblings(require_native, tmp_path):
    from test_file_encryption import write_ring

    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    with af.open(tmp_path / "source", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table(
            "reports",
            {
                "storage_mode": "protected_document",
                "managed_encryption": {
                    "fields": ["patient.notes", "patient.diagnosis"],
                    "read_role": "reader",
                    "write_role": "writer",
                    "decrypt_roles": ["notes", "diagnosis"],
                },
            },
        )
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        writer = _proof(secret, policy, ["writer"], "write", relational=False)
        read = _proof(secret, policy, ["reader"], "read", relational=False)
        notes = _proof(secret, policy, ["notes", "reader"], "read", relational=False)
        both = _proof(secret, policy, ["diagnosis", "notes", "reader"], "read", relational=False)
        row = {"patient": {"notes": "treatment", "diagnosis": "condition", "visits": 2}}
        table.put(writer, "row", row)
        assert table.get(read, "row") == ({"patient": {"visits": 2}}, None)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(read, "row", decrypt=True)
        assert table.get(notes, "row", decrypt=True) == ({"patient": {"notes": "treatment", "visits": 2}}, None)
        assert table.get(both, "row", decrypt=True) == (row, None)
        projected = _proof(
            secret,
            policy,
            ["diagnosis", "notes", "reader"],
            "read",
            relational=False,
            document_projection=["patient.*", "-patient.diagnosis"],
        )
        expected = {"patient": {"notes": "treatment", "visits": 2}}
        assert table.get(projected, "row", decrypt=True) == (expected, None)
        value, version = table.get_versioned(projected, "row", decrypt=True)
        assert value == expected and version > 0
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(projected, "row")
        db.set_protected_table_revisions(8, 4)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get_versioned(projected, "row", decrypt=True)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(both, "row", decrypt=True)
        diagnosis = _proof(secret, policy, ["diagnosis", "reader"], "read", relational=False, auth_revision=8)
        assert table.get(diagnosis, "row", decrypt=True) == ({"patient": {"diagnosis": "condition", "visits": 2}}, None)

    # Two 9-byte secrets need 18 plaintext bytes and a single 49-byte
    # envelope (24-byte salt, 16-byte tag, 9-byte ciphertext) for decode.
    for limit in (0, 57, 58, 67):
        with af.open(tmp_path / "source", storage=af.Storage.DIRECTORY) as db:
            current = {**options, "auth_revision": 8}
            for invalid in ({"memory_bytes": 0}, {"decryption_bytes": 268435457}):
                with pytest.raises(af.errors.InvalidArgumentError):
                    db.configure_protected_tables({**current, "document_limits": invalid}, signing_secret=secret)
            db.configure_protected_tables(
                {**current, "document_limits": {"decryption_bytes": limit}}, signing_secret=secret
            )
            table = db.protected_table("reports")
            single = _proof(secret, policy, ["notes", "reader"], "read", relational=False, auth_revision=8)
            full = _proof(secret, policy, ["diagnosis", "notes", "reader"], "read", relational=False, auth_revision=8)
            assert table.get(single, "row") == ({"patient": {"visits": 2}}, None)
            with pytest.raises(af.errors.InvalidArgumentError, match="Forbidden"):
                table.get_versioned(projected, "row", decrypt=True)
            for token, need, wanted in ((single, 58, expected), (full, 67, row)):
                if limit < need:
                    with pytest.raises(af.errors.InvalidArgumentError, match="ProtectedReadLimitExceeded"):
                        table.get_versioned(token, "row", decrypt=True)
                else:
                    assert table.get_versioned(token, "row", decrypt=True) == (wanted, version)


def _protected_projection_cases(rows):
    """Compare each composed plan with the same public and private values in SQLite."""
    from contextlib import closing

    base = "SELECT _id,visits,notes FROM reports"
    sources = [
        base,
        base + " WHERE visits >= 2",
        base + " WHERE visits >= 2 ORDER BY _id DESC LIMIT 2",
        "SELECT DISTINCT _id,visits,notes FROM reports",
        base + " UNION ALL " + base + " WHERE visits=1",
        *(base + f" {op} " + base + " WHERE visits=2" for op in ("UNION", "INTERSECT", "EXCEPT")),
        f"WITH s AS ({base}) SELECT _id,visits,notes FROM s WHERE visits>1",
        "SELECT p._id,p.visits,p.notes FROM reports p JOIN reports q ON p._id=q._id WHERE q.visits>1",
        "SELECT p._id,p.visits,p.notes FROM reports p JOIN reports q ON p.notes=q.notes WHERE p._id!=q._id",
        base + " WHERE _id IN (SELECT _id FROM reports WHERE visits=2)",
        base + " WHERE notes IN (SELECT notes FROM reports WHERE visits=2)",
        base + " p WHERE EXISTS (SELECT 1 FROM reports q WHERE p.notes=q.notes AND p._id!=q._id)",
        "SELECT _id,MAX(visits) AS visits,notes FROM reports GROUP BY _id,notes",
        "SELECT _id,visits,notes FROM (SELECT _id,visits,notes,"
        "ROW_NUMBER() OVER (PARTITION BY notes ORDER BY _id) AS n FROM reports) d WHERE n=1",
    ]
    consumers = [
        "SELECT octet_length(d.notes) FROM ({}) d ORDER BY d._id",
        "SELECT d._id FROM ({}) d WHERE octet_length(d.notes)=2 ORDER BY d._id",
        "SELECT count(d.notes) FROM ({}) d",
        "SELECT count(DISTINCT d.notes) FROM ({}) d",
        "SELECT count(*) FROM (SELECT DISTINCT d.notes FROM ({}) d) p",
        "SELECT count(*) FROM ({}) d GROUP BY d.notes ORDER BY count(*)",
        "SELECT d._id,COUNT(*) OVER (PARTITION BY d.notes) FROM ({}) d ORDER BY d._id",
        "SELECT d._id FROM ({}) d JOIN reports q ON d.notes=q.notes ORDER BY d._id",
        "SELECT d._id FROM ({}) d WHERE d.notes IN (SELECT notes FROM reports WHERE visits=2) ORDER BY d._id",
        "SELECT a._id FROM reports a WHERE a.notes IN (SELECT d.notes FROM ({}) d) ORDER BY a._id",
        "SELECT a._id FROM reports a WHERE EXISTS (SELECT 1 FROM ({}) d WHERE a.notes=d.notes) ORDER BY a._id",
        "SELECT d._id FROM ({}) d WHERE EXISTS (SELECT 1 FROM reports a WHERE a.notes=d.notes) ORDER BY d._id",
        "SELECT d._id,(SELECT count(*) FROM reports a WHERE a.notes=d.notes) FROM ({}) d ORDER BY d._id",
        "WITH x AS MATERIALIZED ({}) SELECT x._id FROM x JOIN reports a ON a.notes=x.notes ORDER BY x._id",
        "SELECT _id FROM ({}) d WHERE CASE WHEN octet_length(notes)>2 THEN visits ELSE 0 END >0 ORDER BY _id",
        "SELECT COUNT(*) FILTER (WHERE octet_length(d.notes)>2) FROM ({}) d",
        "SELECT EXISTS(SELECT 1 FROM ({}) d GROUP BY d.notes HAVING COUNT(*)>1)",
        "SELECT count(*) FROM ({}) d ORDER BY count(d.notes)",
        "SELECT a._id FROM reports a WHERE a.notes IN (SELECT DISTINCT d.notes FROM ({}) d "
        "WHERE d.visits=a.visits) ORDER BY 1",
        "SELECT a._id FROM reports a WHERE (a.visits,a.notes) IN (SELECT DISTINCT "
        "d.visits,d.notes FROM ({}) d) ORDER BY 1",
        "SELECT a._id FROM reports a WHERE (a.visits,a.notes) IN (SELECT DISTINCT "
        "d.visits,d.notes FROM ({}) d WHERE d._id=a._id) ORDER BY 1",
        "SELECT a._id,coalesce((SELECT DISTINCT octet_length(d.notes) FROM ({}) d WHERE "
        "d.notes=a.notes),0) FROM reports a ORDER BY 1",
        "SELECT a._id,coalesce((SELECT DISTINCT octet_length(d.notes) AS width FROM ({}) d "
        "WHERE d.visits=a.visits ORDER BY width DESC LIMIT 1),0) FROM reports a ORDER BY 1",
        "SELECT a._id,(SELECT count(*) FROM (SELECT DISTINCT d.notes FROM ({}) d) t WHERE "
        "t.notes=a.notes) FROM reports a ORDER BY 1",
        "SELECT a._id FROM reports a WHERE NOT EXISTS (SELECT DISTINCT d.notes FROM ({}) d "
        "WHERE a.notes=d.notes) ORDER BY 1",
        "SELECT sum(counted) FROM (SELECT count(d.notes) FILTER(WHERE d.visits=2) AS counted FROM ({}) d) t",
        "SELECT a._id,(SELECT COUNT(DISTINCT d.notes) FROM ({}) d WHERE d.visits=a.visits) FROM reports a ORDER BY 1",
    ]
    with closing(sqlite3.connect(":memory:")) as reference:
        reference.create_function("octet_length", 1, len)
        reference.execute("CREATE TABLE reports(_id TEXT PRIMARY KEY, visits INTEGER, notes BLOB)")
        reference.executemany("INSERT INTO reports VALUES (?,?,?)", rows)
        for source in sources:
            for consumer in consumers:
                sql = consumer.format(source)
                # The protected-table wire format preserves booleans and
                # returns integers as decimal strings. SQLite uses 0/1 for EXISTS.
                convert = bool if consumer.startswith("SELECT EXISTS(") else str
                yield sql, [[convert(value) for value in row] for row in reference.execute(sql)]

            # SQLite can discard DISTINCT in an EXISTS even when OFFSET
            # consumes a row. Count the distinct non-null values independently.
            paged = (
                "SELECT a._id FROM reports a WHERE EXISTS (SELECT DISTINCT d.notes "
                f"FROM ({source}) d WHERE d.visits=a.visits ORDER BY d.notes LIMIT 1 OFFSET 1) ORDER BY 1"
            )
            counts = (
                "SELECT a._id FROM reports a WHERE "
                f"(SELECT count(DISTINCT d.notes) FROM ({source}) d WHERE d.visits=a.visits)>1 ORDER BY 1"
            )
            yield paged, [list(row) for row in reference.execute(counts)]


def test_protected_sql_projection_order_and_grants(require_native, tmp_path):
    """An ordered selection remains ordered through late, private projections."""
    from test_file_encryption import write_ring

    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    reader, writer, decryptor = (digit * 32 for digit in "123")
    grants = json.dumps({"field": "notes", "read_role": reader, "write_role": writer, "decrypt_role": decryptor})
    with af.open(tmp_path / "source", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.sql(
            "CREATE TABLE reports(visits BIGINT NOT NULL, notes BYTEA NOT NULL) "
            f"WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='{grants}')"
        )
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        write = _proof(secret, policy, [writer], "write", relational=True)
        rows = [("a", 2, b"xx"), ("b", 3, b"xx"), ("c", 2, b"xxx"), ("d", 1, b"zz")]
        for key, visits, notes in rows:
            table.put(write, key, {"visits": visits}, private_bytes=notes)

        read = _proof(secret, policy, [reader, decryptor], "read", relational=True)
        projection = "SELECT a._id, (SELECT count(*) FROM reports b WHERE a.notes=b.notes) AS n FROM reports a "
        ordered = [["a", "2"], ["b", "2"], ["c", "1"], ["d", "1"]]
        cases = [
            (projection + "ORDER BY a._id", ordered),
            (projection + "ORDER BY a._id DESC", ordered[::-1]),
            (projection + "ORDER BY 1 DESC LIMIT 2 OFFSET 1", ordered[::-1][1:3]),
            (projection + "ORDER BY n, a._id", ordered[2:] + ordered[:2]),
            # The compiler adds a projection for OFFSET, even for OFFSET 0.
            # Preserve explicit private expressions, aliases and ordinals.
            (projection + "WHERE a._id='b' OFFSET 0", [["b", "2"]]),
            (projection + "ORDER BY a._id OFFSET 2", ordered[2:]),
            (
                "SELECT (SELECT count(*) FROM reports b WHERE b.notes=a.notes) AS n,"
                "a._id,octet_length(a.notes) FROM reports a ORDER BY a._id DESC LIMIT 2 OFFSET 1",
                [["1", "c", "3"], ["2", "b", "2"]],
            ),
            (
                "SELECT a._id,(SELECT count(*) FROM reports b WHERE a.notes=b.notes),"
                "(SELECT count(*) FROM reports c WHERE c.notes=a.notes) "
                "FROM reports a ORDER BY a._id DESC LIMIT 2 OFFSET 1",
                [["c", "1", "1"], ["b", "2", "2"]],
            ),
            (
                "(SELECT _id,octet_length(notes) AS n FROM reports) ORDER BY _id LIMIT 1 OFFSET 1",
                [["b", "2"]],
            ),
            ("(" + projection + ") ORDER BY _id LIMIT 2 OFFSET 1", ordered[1:3]),
            (
                # The outer user-written wildcard still omits private columns.
                "SELECT * FROM (" + projection + "ORDER BY a._id LIMIT 2 OFFSET 1) AS d ORDER BY _id",
                [["b"], ["c"]],
            ),
            ("WITH d AS (SELECT DISTINCT notes FROM reports) SELECT count(*) FROM d", [["3"]]),
            (
                "SELECT a._id FROM reports a WHERE EXISTS "
                "(SELECT 1 FROM reports b WHERE a.notes=b.notes AND b._id<>a._id) ORDER BY a._id",
                [["a"], ["b"]],
            ),
            (
                "SELECT a._id FROM reports a WHERE a.notes IN (SELECT notes FROM reports WHERE visits=2 "
                "EXCEPT SELECT notes FROM reports WHERE visits=3) ORDER BY a._id",
                [["c"]],
            ),
            (
                "SELECT _id FROM reports WHERE EXISTS "
                "(SELECT 1 FROM reports GROUP BY notes HAVING count(*) > 2) ORDER BY _id",
                [],
            ),
        ]
        percentile = (
            "SELECT a._id,(SELECT percentile_disc(CASE WHEN {} THEN 0.0 ELSE 1.0 END) "
            "WITHIN GROUP (ORDER BY b._id) FROM reports b) AS picked FROM reports a ORDER BY 1"
        )
        public_percentile = percentile.format("a.visits=2")
        public_cases = [
            (public_percentile, [["a", "a"], ["b", "d"], ["c", "a"], ["d", "d"]]),
            (
                "SELECT _id,(SELECT DISTINCT d.visits FROM reports d WHERE d.visits=2) AS n FROM reports ORDER BY _id",
                [[key, "2"] for key, _, _ in rows],
            ),
            (
                "SELECT a._id,(SELECT DISTINCT d.visits FROM reports d WHERE d.visits=a.visits) AS n "
                "FROM reports a ORDER BY 1",
                [[key, str(visits)] for key, visits, _ in rows],
            ),
            # The projection cannot change existence. Evaluating it would divide by zero.
            (
                "SELECT a._id FROM reports a WHERE EXISTS "
                "(SELECT DISTINCT 1/(d.visits-a.visits) FROM reports d WHERE d.visits=a.visits) ORDER BY 1",
                [[key] for key, _, _ in rows],
            ),
        ]
        for sql, expected in public_cases:
            assert table.select(read, sql, decrypt=True)["rows"] == expected, sql
        cases.extend(
            [
                (percentile.format("a.notes IS NULL"), [[key, "d"] for key in "abcd"]),
                (
                    percentile.format("octet_length(a.notes)=2"),
                    [["a", "a"], ["b", "a"], ["c", "d"], ["d", "a"]],
                ),
            ]
        )
        # A scalar checks cardinality after DISTINCT. A discarded column or
        # a hidden DISTINCT ON key still needs its original access grants.
        cases.extend(
            [
                (
                    "SELECT a._id,octet_length((SELECT DISTINCT d.notes FROM reports d "
                    "WHERE d._id IN ('a','b'))) AS n FROM reports a ORDER BY 1",
                    [[key, "2"] for key, _, _ in rows],
                ),
                (
                    "SELECT a._id,(SELECT DISTINCT ON (d.notes) d.visits FROM reports d "
                    "WHERE d._id IN ('a','b') ORDER BY d.notes,d.visits DESC) AS n FROM reports a ORDER BY 1",
                    [[key, "3"] for key, _, _ in rows],
                ),
                (
                    "SELECT a._id FROM reports a WHERE EXISTS "
                    "(SELECT DISTINCT d.notes FROM reports d WHERE d.visits=a.visits) ORDER BY 1",
                    [[key] for key, _, _ in rows],
                ),
                (
                    "SELECT a._id FROM reports a WHERE a.visits IN "
                    "(SELECT DISTINCT ON (a.notes) d.visits FROM reports d WHERE d.visits=2) ORDER BY 1",
                    [["a"], ["c"]],
                ),
                (
                    "SELECT a._id FROM reports a WHERE (a.visits,a.visits) IN "
                    "(SELECT DISTINCT ON (a.notes) d.visits,d.visits FROM reports d WHERE d.visits=2) ORDER BY 1",
                    [["a"], ["c"]],
                ),
            ]
        )
        cases.extend(_protected_projection_cases(rows))
        for sql, expected in cases:
            assert table.select(read, sql, decrypt=True)["rows"] == expected, sql

        multiple = "SELECT (SELECT DISTINCT d.notes FROM reports d) AS bad FROM reports LIMIT 1"
        with pytest.raises(af.errors.InvalidArgumentError, match="SqlCardinalityViolation"):
            table.select(read, multiple, decrypt=True)
        with pytest.raises(af.errors.InvalidArgumentError, match="SqlDivisionByZero"):
            table.select(read, "SELECT 1/(visits-2) FROM reports WHERE visits=2", decrypt=True)

        # Even a no-match or cardinality-only plan needs its private inputs.
        db.set_protected_table_revisions(8, 4)
        public = _proof(secret, policy, [reader], "read", relational=True, auth_revision=8)
        assert table.select(public, "SELECT count(*) FROM reports")["rows"] == [["4"]]
        for sql, expected in public_cases:
            assert table.select(public, sql)["rows"] == expected, sql
        # Revocation takes precedence even over a real scalar cardinality error.
        for sql, _ in [*cases, (multiple, None)]:
            with pytest.raises(af.errors.InvalidArgumentError):
                table.select(read, sql, decrypt=True)
            with pytest.raises(af.errors.InvalidArgumentError):
                table.select(public, sql)
            with pytest.raises(af.errors.InvalidArgumentError, match="Forbidden"):
                table.select(public, sql, decrypt=True)


def test_protected_sql_sparse_and_public_ranking_across_native_batches(require_native, tmp_path):
    """Compare the embedded physical plans with a statement-independent reference."""
    from test_file_encryption import write_ring

    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    reader, writer, decryptor = (digit * 32 for digit in "123")
    grants = json.dumps({"field": "notes", "read_role": reader, "write_role": writer, "decrypt_role": decryptor})
    # More than two 64-key batches. Even the first full batch must stop
    # short of 64 values at the native page byte target.
    notes = [secrets.token_bytes(4608 + i) for i in range(5)]
    rows = [(f"r{i:03d}", i % 9, notes[i % len(notes)]) for i in range(139)]
    with af.open(tmp_path / "source", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.sql(
            "CREATE TABLE reports(visits BIGINT NOT NULL, notes BYTEA NOT NULL) "
            f"WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='{grants}')"
        )
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        for start in range(0, len(rows), 16):
            write = _proof(secret, policy, [writer], "write", relational=True)
            for key, visits, value in rows[start : start + 16]:
                table.put(write, key, {"visits": visits}, private_bytes=value)
        read = _proof(secret, policy, [reader, decryptor], "read", relational=True)
        keys = [key for key, _, _ in rows if key not in {"r002", "r069", "r138"}]
        alternatives = ", ".join(f"'{k}'" for k in ["absent", *reversed(keys), "r003", "zz"])
        expected = [[key, str(len(value))] for key, _, value in rows if key in keys][8:136]
        sparse = f"SELECT r._id, octet_length(r.notes) FROM reports AS r WHERE r._id IN ({alternatives}) ORDER BY r._id LIMIT 128 OFFSET 8"
        assert table.select(read, sparse, decrypt=True)["rows"] == expected

        query = (
            "SELECT r._id, octet_length(r.notes) FROM reports AS r "
            "WHERE r.visits >= $1 ORDER BY r.visits DESC, r._id LIMIT 60 OFFSET 4"
        )
        for minimum in (2, 9, 0):
            permitted = (row for row in rows if row[1] >= minimum)
            window = sorted(permitted, key=lambda row: (-row[1], row[0]))[4:64]
            assert table.select(read, query, [minimum], decrypt=True)["rows"] == [
                [key, str(len(value))] for key, _, value in window
            ]

        def measured(sql, parameters=()):
            response = table.select(read, "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) " + sql, parameters, decrypt=True)
            (raw,) = response["rows"][0]
            assert all(value.hex() not in raw for value in notes)
            runtime = json.loads(raw)["runtime"]
            return runtime["result_rows"], [node for node in runtime["nodes"] if node.get("managed_access")]

        # Public conditions precede private materialization, including
        # across scan pages with no matches. Each bind gets a fresh cut.
        by_status = "SELECT notes FROM reports WHERE visits = $1"
        for status in (3, 99, 3):
            hits, (scan,) = measured(by_status, [status])
            assert hits == sum(visits == status for _, visits, _ in rows)
            assert scan["managed_access"]["public_conditions"] == 1
            assert scan["managed_work"]["records_examined"] == len(rows)
            assert scan["managed_work"]["decrypted_cells"] == hits
        # The response is a single plan row. Execution can drain more
        # than 128 rows but cannot widen the statement's work budget.
        hits, (scan,) = measured("SELECT notes FROM reports")
        assert hits == len(rows) == scan["managed_work"]["decrypted_cells"]
        hits, (scan,) = measured(query, [0])
        assert hits == 60
        assert scan["managed_work"]["public_scores"] == len(rows)
        assert scan["managed_work"]["decrypted_cells"] == 64
        for prefix in ("EXPLAIN ", "EXPLAIN ANALYZE "):
            for sql in ("DELETE FROM reports", "SELECT visits FROM reports FOR UPDATE"):
                with pytest.raises(af.errors.AntflyError):
                    table.select(read, prefix + sql, decrypt=True)
            with pytest.raises(af.errors.AntflyError):
                table.select(read, prefix + "SELECT notes FROM reports")
        grouped = "SELECT octet_length(notes), count(*) FROM reports GROUP BY notes"
        actual = sorted(table.select(read, grouped, decrypt=True)["rows"])
        assert actual == [[str(len(note)), str(sum(value == note for _, _, value in rows))] for note in notes]
        joined = (
            "SELECT a._id, b._id FROM reports AS a JOIN reports AS b ON a.notes = b.notes "
            "WHERE a._id IN ('r000','r001') AND b._id IN ('r005','r006','r007') ORDER BY a._id"
        )
        assert table.select(read, joined, decrypt=True)["rows"] == [["r000", "r005"], ["r001", "r006"]]
        # The equality key is public. Many rows have no partner and
        # two build rows share a key. Keep the multiplicity of both
        # matches, then apply the private residual.
        partners = [rows[i] for i in (0, 9, 10)]
        join = (
            "SELECT a._id,b._id,octet_length(a.notes) FROM reports a JOIN reports b "
            "ON a.visits=b.visits WHERE b._id IN ('r000','r009','r010') "
            "AND octet_length(a.notes)>$1 ORDER BY a._id,b._id"
        )
        for size in (4608, 4611, 4608):
            expected = [
                [key, bkey, str(len(value))]
                for key, visits, value in rows
                for bkey, build_visits, _ in partners
                if visits == build_visits and len(value) > size
            ]
            assert table.select(read, join, [size], decrypt=True)["rows"] == expected
        hits, scans = measured(join, [0])
        visits = {row[1] for row in partners}
        assert hits == sum(left[1] == right[1] for left in rows for right in partners)
        (probe,) = [scan for scan in scans if scan["managed_access"]["private_cells_per_row"]]
        work = probe["managed_work"]
        # A wide projection examines the next record before it knows
        # that it won't fit. Charge one retry per byte-limited page.
        assert work["owner_pages"] > 1
        assert work["records_examined"] == len(rows) + work["owner_pages"] - 1
        assert work["decrypted_cells"] == sum(row[1] in visits for row in rows)
        (build,) = [scan for scan in scans if scan is not probe]
        assert build["managed_work"]["primary_lookups"] == len(partners)
        assert build["managed_work"]["decrypted_cells"] == 0
        outer = (
            "SELECT a._id,b._id,octet_length(a.notes) FROM reports a LEFT JOIN reports b "
            "ON a.visits=b.visits AND b._id='r000' ORDER BY a._id"
        )
        preserved = []
        for offset in range(0, len(rows), 64):
            preserved.extend(table.select(read, f"{outer} LIMIT 64 OFFSET {offset}", decrypt=True)["rows"])
        assert preserved == [[key, "r000" if visits == 0 else None, str(len(value))] for key, visits, value in rows]
        db.set_protected_table_revisions(8, 4)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.select(read, query, [9], decrypt=True)
        with pytest.raises(af.errors.InvalidArgumentError):
            measured(by_status, [99])
        public = _proof(secret, policy, [reader], "read", relational=True, auth_revision=8)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.select(public, joined, decrypt=True)


def test_protected_sql_owner_limits_and_encrypted_spill(require_native, tmp_path):
    """An owner can raise the output cap without unbounding scans or decryption."""
    from test_file_encryption import write_ring

    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    reader, writer, decryptor = (digit * 32 for digit in "123")
    grants = json.dumps({"field": "notes", "read_role": reader, "write_role": writer, "decrypt_role": decryptor})
    scratch = tmp_path / "scratch"
    scratch.mkdir(mode=0o700)
    path = tmp_path / "protected"
    statement = "SELECT a._id,b._id FROM reports a JOIN reports b ON a.notes=b.notes ORDER BY a._id,b._id"
    count = 176
    width = 32 * 1024
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        for bad in (
            {"memory_bytes": 0},
            {"records": 0},
            {"owner_pages": 0},
            {"result_rows": 0},
            {"result_rows": 4097},
            {"encrypted_spill": {"directory": "relative", "max_bytes": 1024}},
            {"encrypted_spill": {"directory": str(scratch), "max_bytes": 0}},
        ):
            with pytest.raises(af.errors.InvalidArgumentError):
                db.configure_protected_tables({**options, "sql_limits": bad}, signing_secret=secret)
        db.configure_protected_tables(options, signing_secret=secret)
        db.sql(
            "CREATE TABLE reports(visits BIGINT NOT NULL, notes BYTEA NOT NULL) "
            f"WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='{grants}')"
        )
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        for start in range(0, count, 16):
            write = _proof(secret, policy, [writer], "write", relational=True)
            for i in range(start, min(start + 16, count)):
                value = i.to_bytes(4, "big") + secrets.token_bytes(width - 4)
                table.put(write, f"r{i:03d}", {"visits": i}, private_bytes=value)
        read = _proof(secret, policy, [reader, decryptor], "read", relational=True)
        with pytest.raises(af.errors.InvalidArgumentError, match="SqlResultTooLarge"):
            table.select(read, "SELECT _id FROM reports")
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        # Both aliases draw from this one budget, even on a miss.
        db.configure_protected_tables(
            {**options, "sql_limits": {"records": 1, "result_rows": 4096}}, signing_secret=secret
        )
        table = db.protected_table("reports")
        read = _proof(secret, policy, [reader, decryptor], "read", relational=True)
        probe = "SELECT a._id FROM reports a JOIN reports b ON a.visits=b.visits WHERE a._id='r000' AND b._id='r000'"
        with pytest.raises(af.errors.AntflyError, match="SqlProgramLimitExceeded"):
            table.select(read, probe, decrypt=True)
        assert table.select(read, "SELECT _id FROM reports WHERE _id='r000'")["rows"] == [["r000"]]
        singleton = "SELECT COUNT(*) FROM reports WHERE _id >= 'r175'"
        assert table.select(read, singleton)["rows"] == [["1"]]
        with pytest.raises(af.errors.AntflyError, match="SqlProgramLimitExceeded"):
            table.select(read, "SELECT COUNT(*) FROM reports WHERE _id >= 'r174'")
    # A primary batch can issue all 16 lookups before the 256 KiB
    # delivery target cuts it short. The remaining prefix needs another
    # physical lookup even though the logical row count did not change.
    keys = ", ".join(f"'r{i:03d}'" for i in range(16))
    output = "SELECT r._id, octet_length(r.notes) FROM reports AS r"
    sparse = f"{output} WHERE r._id IN ({keys}) ORDER BY r._id"
    ranked = f"{output} ORDER BY r.visits DESC, r._id LIMIT 16"
    for sql, scans, order in ((sparse, 0, range(16)), (ranked, count, range(count - 1, count - 17, -1))):
        for allowance in (16, 32):
            with af.open(path, storage=af.Storage.DIRECTORY) as db:
                limits = {"records": scans + allowance}
                db.configure_protected_tables({**options, "sql_limits": limits}, signing_secret=secret)
                table = db.protected_table("reports")
                read = _proof(secret, policy, [reader, decryptor], "read", relational=True)
                if allowance == 16:
                    with pytest.raises(af.errors.AntflyError, match="SqlProgramLimitExceeded"):
                        table.select(read, sql, decrypt=True)
                else:
                    assert table.select(read, sql, decrypt=True)["rows"] == [[f"r{i:03d}", str(width)] for i in order]
    # The complete private hash build exceeds the managed in-memory
    # build allowance. A tiny scratch quota must fail rather than falling
    # back to a plaintext run or silently truncating the result.
    for limit in (1, 128 * 1024 * 1024):
        with af.open(path, storage=af.Storage.DIRECTORY) as db:
            limits = {
                "memory_bytes": 32 * 1024 * 1024,
                "result_rows": count,
                "encrypted_spill": {"directory": str(scratch), "max_bytes": limit},
            }
            db.configure_protected_tables({**options, "sql_limits": limits}, signing_secret=secret)
            table = db.protected_table("reports")
            read = _proof(secret, policy, [reader, decryptor], "read", relational=True)
            if limit == 1:
                with pytest.raises(af.errors.AntflyError, match="SqlProgramLimitExceeded"):
                    table.select(read, statement, decrypt=True)
            else:
                assert table.select(read, statement, decrypt=True)["rows"] == [
                    [f"r{i:03d}", f"r{i:03d}"] for i in range(count)
                ]
            assert list(scratch.iterdir()) == []
            db.set_protected_table_revisions(8, 4)
            with pytest.raises(af.errors.InvalidArgumentError):
                table.select(read, statement, decrypt=True)


def _indexed_report_schema():
    roles, schema = _signed_table_schema(True)
    index_reader = "4" * 32
    schema["managed_encryption"]["index_read_roles"] = [{"index": "by_visits", "role": index_reader}]
    schema["relational_indexes"] = [{"name": "by_visits", "keys": [{"column": "visits"}]}]
    return (*roles, index_reader), schema


def test_named_relational_index_roles_survive_archive_and_restore(require_native, tmp_path):
    from test_file_encryption import write_ring

    secret = secrets.token_bytes(32)
    archive = tmp_path / "report.afe"
    archive_keys = write_ring(tmp_path / "archive.keys")
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    (reader, writer, decryptor, index_reader), schema = _indexed_report_schema()
    index_grants = [{"index": "by_visits", "role": index_reader}]
    source = tmp_path / "source"
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", schema)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        assert policy["index_read_roles"] == index_grants
        read = _proof(secret, policy, [reader], "read", relational=True)
        indexed_read = _proof(secret, policy, [reader, index_reader], "read", relational=True)
        write = _proof(secret, policy, [writer], "write", relational=True)
        table.put(write, "one", {"visits": 3}, private_bytes=b"private")
        for i in range(16):
            table.put(write, f"a{i:03d}", {"visits": 4 if i % 2 == 0 else 2}, private_bytes=b"private")
        query = "SELECT visits FROM reports WHERE visits = $1"
        for proof in (read, indexed_read):
            assert table.select(proof, query, [3])["rows"] == [["3"]]
        db.backup_to_file(archive, keyring=archive_keys)

    shutil.rmtree(source)
    with af.open(tmp_path / "restored", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.import_encrypted_file(archive, keyring=archive_keys)
        table = db.protected_table("reports")
        assert table.policy()["policy"]["index_read_roles"] == index_grants
        for proof in (read, indexed_read):
            assert table.select(proof, query, [3])["rows"] == [["3"]]
        # Both roles can decrypt the output. Only the indexed role can
        # sample by_visits or use its postings inside the requested span.
        base = (
            "SELECT r._id, octet_length(r.notes) FROM reports r "
            "WHERE r._id >= 'a002' AND r._id < 'a014' AND r.visits = $1 "
        )
        expected = [[f"a{i:03d}", "7"] for i in range(2, 14, 2)]
        for allowed in (False, True, False):
            access = [reader, decryptor] + ([index_reader] if allowed else [])
            token = _proof(secret, policy, access, "read", relational=True)
            for ranked in (False, True):
                sql = base + ("ORDER BY r.visits DESC, r._id LIMIT 2" if ranked else "ORDER BY r._id")
                assert table.select(token, sql, [4], decrypt=True)["rows"] == (expected[:2] if ranked else expected)
                (raw,) = table.select(token, "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) " + sql, [4], decrypt=True)[
                    "rows"
                ][0]
                (scan,) = [node for node in json.loads(raw)["runtime"]["nodes"] if node.get("managed_access")]
                assert scan["managed_access"]["path"] == ("public_index" if allowed else "range")
                work = scan["managed_work"]
                assert work["records_examined"] == (6 if allowed else 12) + (2 if ranked else 0)
                assert work["decrypted_cells"] == (2 if ranked else 6)
                assert work["public_scores"] == (6 if ranked else 0)
                assert "by_visits" not in raw and b"private".hex() not in raw


def test_named_enrollment_resumes_reserved_ids_after_cold_interruption(require_native, tmp_path):
    from test_file_encryption import write_ring

    secret = secrets.token_bytes(32)
    root = tmp_path / "source"
    recovery = tmp_path / "interrupted"
    file_keys = tmp_path / "disk.keys"
    field_keys = write_ring(tmp_path / "field.keys")
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(file_keys),
        "field_keyring": str(field_keys),
    }
    grants = {"field": "notes", "read_role": "reader", "write_role": "writer", "decrypt_role": "doctor"}
    statement = f"""CREATE TABLE reports() WITH (antfly.storage_mode='protected_document',
        antfly.managed_encryption='{json.dumps(grants)}')"""
    with af.open(root, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        # The file provider is temporarily unavailable after durable reservation.
        with pytest.raises(SQLStateError):
            db.sql(statement)
        assert db.list_tables() == ["default"]
        with pytest.raises(af.errors.AntflyError):
            db.backup_to_file(tmp_path / "incomplete.afe", keyring=field_keys)
        assert not (tmp_path / "incomplete.afe").exists()
        # An unrelated table can still publish, advancing the allocator.
        db.create_table("other", {"storage_mode": "document"})
        selected = tmp_path / "ordinary.afe"
        db.backup_to_file(selected, tables=["other"], keyring=field_keys)
    shutil.copytree(root, recovery)
    # Older releases must not create a same-name ordinary table over a
    # reservation that their catalog schema cannot represent.
    baseline = os.environ.get("ANTFLY_BASELINE_LIBRARY")
    if baseline:
        check_old_catalog = """
import sys
import antfly_embedded as af
try:
    with af.open(sys.argv[1], storage=af.Storage.DIRECTORY) as db:
        db.create_table("reports", {"storage_mode": "document"})
except af.errors.AntflyError:
    pass
else:
    raise AssertionError("legacy reader reclaimed a pending managed name")
"""
        subprocess.run(
            [sys.executable, "-c", check_old_catalog, str(recovery)],
            env={**os.environ, "ANTFLY_LIBRARY": str(Path(baseline).resolve())},
            check=True,
            timeout=60,
        )
    write_ring(file_keys)
    with af.open(root, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.import_encrypted_file(selected, keyring=field_keys)
        with pytest.raises(af.errors.AntflyError):
            db.create_table("reports", {"storage_mode": "document"})
        with pytest.raises(SQLStateError):
            db.sql(statement.replace("doctor", "other-role"))
        receipt = db.sql(statement)["ddl_receipt"]
        assert receipt["state"] == "ready"
        assert int(receipt["table_id"]) == 2
        enrolled = db.protected_table("reports").policy()
        assert receipt["enrolled_file_id"] == _policy_hex(enrolled["enrolled_file_id"])
        # A second genuine child has valid providers, but a different reservation.
        db.create_table("alternate", {"storage_mode": "protected_document", "managed_encryption": grants})
        alternate_id = db.protected_table("alternate").policy()["policy"]["table_id"]
    installed = root / "embedded" / "tables" / "2.aflite"
    interrupted = recovery / "embedded" / "tables" / "2.aflite"
    shutil.copyfile(installed.with_name(f"{alternate_id}.aflite"), interrupted)
    with af.open(recovery, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(SQLStateError):
            db.sql(statement)
        assert db.list_tables() == ["default", "other"]
    shutil.copyfile(installed, interrupted)
    # The child is now durable, while the root still holds its exact reservation.
    with af.open(recovery, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secrets.token_bytes(32))
        with pytest.raises(SQLStateError):
            db.sql(statement)
    with af.open(recovery, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert db.sql(statement)["ddl_receipt"] == receipt
        assert db.protected_table("reports").policy() == enrolled
        assert db.list_tables() == ["default", "other", "reports"]


def test_named_nested_document_rejects_aliases_and_parent_overwrites(require_native, tmp_path):
    from test_file_encryption import write_ring

    path = tmp_path / "main"
    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "row.keys")),
        "field_keyring": str(write_ring(tmp_path / "field.keys")),
    }
    grants = {"field": "patient.notes", "read_role": "reader", "write_role": "writer", "decrypt_role": "doctor"}
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        for invalid_path in ("patient.", "$.patient.notes", "patient..notes", "node." * 16 + "notes"):
            with pytest.raises(af.errors.AntflyError):
                db.create_table(
                    "invalid",
                    {"storage_mode": "protected_document", "managed_encryption": {**grants, "field": invalid_path}},
                )
            assert "invalid" not in db.list_tables()
        db.create_table("reports", {"storage_mode": "protected_document", "managed_encryption": grants})
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        write = _proof(secret, policy, ["writer"], "write", relational=False)
        read = _proof(secret, policy, ["reader"], "read", relational=False)
        decrypt = _proof(secret, policy, ["reader", "doctor"], "read", relational=False)
        document = {"patient": {"notes": "original", "visits": 2}, "public": {"notes": "public"}}
        table.batch(write, [("one", document), ("two", document)])
        public, version = table.get_versioned(read, "one")
        assert public == {"patient": {"visits": 2}, "public": {"notes": "public"}}
        deep = {}
        for _ in range(16):
            deep = {"node": deep}
        for invalid in (
            {"patient.notes": "alias"},
            {"patient": {"notes": "original", "notes.alias": "bogus"}},
            {"patient": [{"notes": "original"}]},
            {"patient": {"visits": 2}},
            {**document, "other": deep},
            {**document, "other": {f"f{i}": i for i in range(256)}},
        ):
            with pytest.raises(af.errors.AntflyError):
                table.batch(write, [af.WriteIntent("two", delete=True), ("one", invalid)])
        assert table.get(decrypt, "two", decrypt=True) == (document, None)
        for op, field, value in (
            ("$set", "$.patient", {"notes": "alias"}),
            ("$unset", "patient", None),
            ("$set", "patient.notes.leaf", "alias"),
            ("$inc", "patient.notes", 1),
            ("$set", "patient..notes", "alias"),
            ("$set", "patient['notes']", "alias"),
            ("$set", "$.$.patient.notes", "alias"),
            ("$set", "public", {"patient.notes": "alias"}),
        ):
            change = {"op": op, "path": field} if op == "$unset" else {"op": op, "path": field, "value": value}
            with pytest.raises(af.errors.AntflyError):
                table.patch(write, "one", [change], expected_version=version)
        assert table.get_versioned(read, "one") == (public, version)
        table.patch(
            write, "one", [{"op": "$set", "path": "$.patient.notes", "value": "replacement"}], expected_version=version
        )

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables({k: v for k, v in options.items() if k != "field_keyring"}, signing_secret=secret)
        table = db.protected_table("reports")
        table.patch(
            write,
            "one",
            [
                {"op": "$inc", "path": "patient.visits", "value": 1},
                {"op": "$set", "path": "public", "value": {"notes": "updated"}},
            ],
        )
        assert table.get(read, "one") == ({"patient": {"visits": 3}, "public": {"notes": "updated"}}, None)
        with pytest.raises(af.errors.AntflyError):
            table.patch(write, "one", [{"op": "$set", "path": "patient.notes", "value": "denied"}])
        with pytest.raises(af.errors.AntflyError):
            table.get(decrypt, "one", decrypt=True)

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert db.protected_table("reports").get(decrypt, "one", decrypt=True) == (
            {"patient": {"visits": 3, "notes": "replacement"}, "public": {"notes": "updated"}},
            None,
        )


@pytest.mark.parametrize("relational", [False, True], ids=["document", "relational"])
def test_staged_file_rewrap_binds_operation_and_verified_successor(require_native, tmp_path, relational):
    path = tmp_path / "main"
    secret, options, _ = _migration_config(tmp_path)
    roles, schema = _signed_table_schema(relational)
    ring = Path(options["file_keyring"])
    keys = json.loads(ring.read_text())
    keys["keys"].append({"id": "next", "key": secrets.token_hex(32)})
    ring.write_text(json.dumps(keys))
    cancelled, operation = "a1" * 16, "b2" * 16
    limit = 64 << 20

    def rewrap(table, operation_id=operation, **kwargs):
        return table.rewrap_key(
            "file", "next", operator_secret=secret, operation_id=operation_id, timeout_ms=60_000, **kwargs
        )

    def successor(table, operation_id):
        stage = table.policy()["file_rewrap"]
        assert _policy_hex(stage["operation_id"]) == operation_id
        return {
            "version": _policy_hex(stage["successor"]["version"]),
            "file_envelope_sha256": _policy_hex(stage["verified_envelope_sha256"]),
        }

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", schema)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        author = _proof(secret, policy, roles[1:2], "write", relational=relational)
        public, private = ({"visits": 2}, b"secret\x00") if relational else ({"visits": 2, "notes": "secret"}, None)
        table.put(author, "one", public, private_bytes=private or b"")
        assert rewrap(table, cancelled, stage_only=True, max_file_bytes=limit)
        abandoned = successor(table, cancelled)
        with pytest.raises(af.errors.AntflyError):
            rewrap(table, cancel=True)
        assert rewrap(table, cancelled, cancel=True)
        assert not rewrap(table, cancelled, cancel=True)
        (retired,) = table.policy()["retired_generations"]["files"]
        assert retired["cancelled_rewrap"] and _policy_hex(retired["rewrap_operation_id"]) == cancelled
        assert _policy_hex(retired["version"]) == abandoned["version"]
        with pytest.raises(af.errors.AntflyError):
            rewrap(table, stage_only=True, max_file_bytes=1)
        assert rewrap(table, stage_only=True, max_file_bytes=limit)
        claim = successor(table, operation)
        assert claim["version"] != abandoned["version"]

    source = path / "embedded" / "tables" / f"{policy['table_id']}.aflite"

    def generation(file):
        stat = file.stat()
        return (
            stat.st_dev,
            stat.st_ino,
            stat.st_size,
            stat.st_mtime_ns,
            stat.st_ctime_ns,
            hashlib.sha256(file.read_bytes()).digest(),
        )

    original = generation(source)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert rewrap(table, stage_only=True)
        assert successor(table, operation) == claim
        for cancel in (True, False):
            with pytest.raises(af.errors.AntflyError):
                table.rewrap_key("file", "next", operator_secret=secret, cancel=cancel)
        for stage_only in (True, False):
            with pytest.raises(af.errors.AntflyError):
                rewrap(table, "c3" * 16, stage_only=stage_only, verified_successor=claim)
            for key in claim:
                with pytest.raises(af.errors.AntflyError):
                    rewrap(table, stage_only=stage_only, verified_successor={**claim, key: "c" * len(claim[key])})
            with pytest.raises(af.errors.AntflyError):
                rewrap(table, stage_only=stage_only, verified_successor=claim, max_file_bytes=1)
        # A verification request must never rebuild a missing candidate.
        candidate = path / "embedded" / "tables" / f"{policy['table_id']}-{claim['version']}.aflite"
        moved = candidate.rename(candidate.with_suffix(".held"))
        try:
            with pytest.raises(af.errors.AntflyError):
                rewrap(table, stage_only=True, verified_successor=claim)
            assert not candidate.exists()
        finally:
            moved.rename(candidate)
        sealed = generation(candidate)
        assert rewrap(table, stage_only=True, verified_successor=claim, max_file_bytes=limit)
        assert successor(table, operation) == claim
        assert generation(source) == original
        assert generation(candidate) == sealed
        assert rewrap(table, verified_successor=claim, max_file_bytes=limit)
    assert generation(source) == original

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert not rewrap(table, verified_successor=claim)
        with pytest.raises(af.errors.AntflyError):
            rewrap(table, verified_successor=abandoned)
        with pytest.raises(af.errors.AntflyError):
            rewrap(table, "c3" * 16, verified_successor=claim)
        assert _policy_hex(table.policy()["file_rotation"]["version"]) == claim["version"]
        assert table.key_dependencies(operator_secret=secret)["file_wrapping_key_id"] == "next"
        read = _proof(secret, policy, [roles[0], roles[2]], "read", relational=relational)
        assert table.get(read, "one", decrypt=True) == (public, private)


@pytest.mark.parametrize("file_cipher", [None, "aes256-gcm"])
def test_named_protected_key_rotation_retries_from_durable_credentials(require_native, tmp_path, file_cipher):
    path = tmp_path / "main"
    secret = secrets.token_bytes(32)
    options = {"database": "main", "issuer": "hospital", "auth_revision": 7, "catalog_epoch": 4}
    if file_cipher is not None:
        options["file_cipher"] = file_cipher
    keys = {scope: {version: secrets.token_hex(32) for version in ("old", "new")} for scope in ("field", "file")}

    def deploy(scope, active, ids):
        location = tmp_path / (scope + ".json")
        temporary = tmp_path / (scope + ".next")
        with os.fdopen(os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as stream:
            entries = [{"id": i, "key": keys[scope][i]} for i in ids]
            for entry in entries:
                if entry["id"] == "new":
                    entry["cipher"] = "aes256-gcm"
            json.dump({"active": active, "keys": entries}, stream)
        temporary.replace(location)
        options[scope + "_keyring"] = str(location)

    for scope in keys:
        deploy(scope, "old", ["old"])
    schema = {
        "storage_mode": "protected_document",
        "managed_encryption": {
            "field": "notes",
            "read_role": "reader",
            "write_role": "writer",
            "decrypt_role": "doctor",
        },
    }
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", schema)
        table = db.protected_table("reports")
        enrolled = table.policy()
        assert enrolled.get("file_cipher") == ("aes256_gcm" if file_cipher else None)
        policy = enrolled["policy"]
        table.put(_proof(secret, policy, ["writer"], "write", relational=False), "one", {"notes": "secret", "v": 9})
        before = table.key_dependencies(operator_secret=secret)
        # The outer Lite envelope keeps its own suite as each inner key
        # record moves to AES, independently of the data page cipher.
        assert before["file_cipher"] == (file_cipher or "aes256-gcm")
        assert before["file_envelope_cipher"] == "aes256-gcm"
        assert before["file_scope_cipher"] == "aes256-gcm"
        assert before["field_envelope_cipher"] == "aes256-gcm"
        assert before["field_value_cipher"] == "aes256-gcm"
        expected = dict(before)
        first_report = None
        for scope in keys:
            # The keys used for the preceding write are cached. The custody
            # check still has to obtain both historical keys from the providers.
            deploy(scope, "new", ["new"])
            with pytest.raises(af.errors.AntflyError):
                table.key_dependencies(operator_secret=secret)
            deploy(scope, "old", ["old"])
            assert table.key_dependencies(operator_secret=secret) == expected
            assert not table.rewrap_key(scope, "old", operator_secret=secret)
            with pytest.raises(af.errors.InvalidArgumentError):
                table.rewrap_key(scope, "new", operator_secret=b"not the operator")
            with pytest.raises(af.errors.InvalidArgumentError):
                table.rewrap_key(scope, "new", operator_secret=secret)
            deploy(scope, "old", ["old", "new"])
            if scope == "file":
                first_report = table.key_dependencies(operator_secret=secret, include_descriptors=True)
                deploy("field", "old", ["old"])
            assert table.rewrap_key(scope, "new", operator_secret=secret)
            if scope == "file":
                deploy("field", "new", ["new"])
            assert json.loads(Path(options[scope + "_keyring"]).read_text())["active"] == "old"
            deploy(scope, "new", ["new"])
            expected[scope + "_wrapping_key_id"] = "new"
            expected["file_scope_cipher" if scope == "file" else "field_envelope_cipher"] = "aes256-gcm"
            assert table.key_dependencies(operator_secret=secret) == expected
            assert not table.rewrap_key(scope, "new", operator_secret=secret)
        enrollment = table.policy()
        assert enrollment["policy"] == policy
        assert enrollment["file_rotation"]["wrapping_key_id"] == "new"
        (predecessor,) = enrollment["retired_generations"]["files"]
        assert predecessor["version"] is None
        assert _policy_hex(predecessor["keys"]["file_id"]) == before["file_id"]
        assert predecessor["keys"]["file_wrapping_key_id"] == "old"
        assert predecessor["keys"]["field_wrapping_key_id"] == "new"
        assert first_report is not None
        first_pair = first_report["key_dependencies"]
        assert first_pair["file_envelope_sha256"] == _policy_hex(predecessor["keys"]["file_envelope_sha256"])
        prefix = str(policy["table_id"])
        files = path / "embedded" / "tables"
        assert (files / (prefix + ".aflite")).exists()
        assert len(list(files.glob(prefix + "-*.aflite"))) == 1
        if file_cipher is not None:
            for physical in files.glob(f"{prefix}*.aflite"):
                with physical.open("rb") as file:
                    assert b"antfly/lite-file-key/aes256-gcm/v1" in file.read(65536)
    options.pop("file_cipher", None)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert table.policy() == enrollment
        assert table.key_dependencies(operator_secret=secret) == expected
        assert all(not table.rewrap_key(scope, "new", operator_secret=secret) for scope in keys)
        proof = _proof(secret, policy, ["reader", "doctor"], "read", relational=False)
        assert table.get(proof, "one", decrypt=True) == ({"v": 9, "notes": "secret"}, None)
    deploy("file", "old", ["old"])
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.protected_table("reports").get(proof, "one", decrypt=True)
    deploy("file", "old", ["old", "new"])
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        second_report = table.key_dependencies(operator_secret=secret, include_descriptors=True)
        assert table.rewrap_key("file", "old", operator_secret=secret, timeout_ms=60_000)
        assert not table.rewrap_key("file", "old", operator_secret=secret, timeout_ms=60_000)
        assert table.key_dependencies(operator_secret=secret) == {
            **expected,
            "file_wrapping_key_id": "old",
            "file_scope_cipher": "aes256-gcm",
        }
        first, second = table.policy()["retired_generations"]["files"]
        assert first == predecessor
        assert second["version"] == enrollment["file_rotation"]["version"]
        assert second["keys"]["file_wrapping_key_id"] == "new"
        second_pair = second_report["key_dependencies"]
        assert second_pair["file_envelope_sha256"] == _policy_hex(second["keys"]["file_envelope_sha256"])
        current = table.key_dependencies(operator_secret=secret, include_descriptors=True)["key_dependencies"]
        assert current["file"] == first_pair["file"]
        assert current["file_envelope_sha256"] != first_pair["file_envelope_sha256"]
        assert current["field_envelope_sha256"] == first_pair["field_envelope_sha256"]
    deploy("file", "old", ["old"])
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert table.policy()["retired_generations"]["files"] == [first, second]
        assert table.get(proof, "one", decrypt=True) == ({"v": 9, "notes": "secret"}, None)
        active = _policy_hex(table.policy()["file_rotation"]["version"])
        previous = _policy_hex(second["version"])
        table.verify_retired_file(None, operator_secret=secret)
        assert table.retired_key_dependencies(None, operator_secret=secret) == first_report
        assert table.retired_key_dependencies(None, operator_secret=secret, timeout_ms=60_000) == first_report
        for version in (previous, active):
            with pytest.raises(af.errors.AntflyError):
                table.retired_key_dependencies(version, operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            table.retired_key_dependencies(None, operator_secret=secrets.token_bytes(32))
        with pytest.raises(af.errors.AntflyError):
            table.verify_retired_file(previous, operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            table.verify_retired_file(active, operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            table.verify_retired_file(None, operator_secret=secrets.token_bytes(32))
        with pytest.raises(af.errors.AntflyError):
            table.verify_retired_file(previous, operator_secret=secret, timeout_ms=60_000)
        deploy("file", "old", ["old", "new"])
        table.verify_retired_file(previous, operator_secret=secret)
        table.verify_retired_file(previous, operator_secret=secret, timeout_ms=60_000)
        assert table.retired_key_dependencies(previous, operator_secret=secret) == second_report
        assert table.retired_key_dependencies(previous, operator_secret=secret, timeout_ms=60_000) == second_report
        deploy("field", "old", ["old"])
        with pytest.raises(af.errors.AntflyError):
            table.retired_key_dependencies(None, operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            table.verify_retired_file(None, operator_secret=secret)
        deploy("field", "new", ["new"])
        unexpected = "a3" * 16
        candidate = "b4" * 16
        (files / f"{prefix}-{unexpected}.aflite").mkdir()
        (files / f"{prefix}-{candidate}.aflite").touch()
        decoy = files / f"{int(prefix) + 1}-{unexpected}.aflite"
        decoy.touch()
        first_path = files / f"{prefix}.aflite"
        moved_path = first_path.with_suffix(".saved")
        first_path.replace(moved_path)
        # Two physical generations can share the same file ID and wrap IDs.
        # Copying the active file to the old name must still fail verification.
        shutil.copyfile(files / f"{prefix}-{active}.aflite", first_path)
        with pytest.raises(af.errors.AntflyError):
            table.verify_retired_file(None, operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            table.retired_key_dependencies(None, operator_secret=secret)
        first_path.unlink()
        expected_inventory = {
            "table_id": int(prefix),
            "file_generations": [
                {"version": active, "role": "active", "presence": "file"},
                {"version": None, "role": "retired", "presence": "missing"},
                {"version": previous, "role": "retired", "presence": "file"},
                {"version": unexpected, "role": "untracked", "presence": "unexpected_type"},
                {"version": candidate, "role": "untracked", "presence": "file"},
            ],
        }
        with pytest.raises(af.errors.AntflyError):
            table.file_inventory(operator_secret=secrets.token_bytes(32))
        names = set(files.iterdir())
        assert table.file_inventory(operator_secret=secret) == expected_inventory
        assert set(files.iterdir()) == names
        if os.name != "nt":
            first_path.symlink_to(moved_path.name)
            expected_inventory["file_generations"][1]["presence"] = "unexpected_type"
            assert table.file_inventory(operator_secret=secret) == expected_inventory
            with pytest.raises(af.errors.AntflyError):
                table.verify_retired_file(None, operator_secret=secret)
            first_path.unlink()
        moved_path.replace(first_path)
        table.verify_retired_file(None, operator_secret=secret)
        digest = bytes(first["keys"]["file_envelope_sha256"])
        with pytest.raises(af.errors.AntflyError):
            table.reclaim_retired_file(active, envelope_sha256=digest, operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            table.reclaim_retired_file(None, envelope_sha256=bytes(32), operator_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            table.reclaim_retired_file(None, envelope_sha256=bytes(32), operator_secret=secret, timeout_ms=60_000)
        assert first_path.exists()
        if os.name != "nt":
            import fcntl

            with first_path.open("rb") as reader:
                fcntl.flock(reader, fcntl.LOCK_SH | fcntl.LOCK_NB)
                with pytest.raises(af.errors.AntflyError):
                    table.reclaim_retired_file(None, envelope_sha256=digest, operator_secret=secret)
                assert first_path.exists()
        assert table.reclaim_retired_file(None, envelope_sha256=digest, operator_secret=secret, timeout_ms=60_000)
        assert not first_path.exists()
        assert not table.reclaim_retired_file(None, envelope_sha256=digest, operator_secret=secret, timeout_ms=60_000)
        with pytest.raises(af.errors.AntflyError):
            table.retired_key_dependencies(None, operator_secret=secret)
        assert not table.reclaim_retired_file(None, envelope_sha256=digest, operator_secret=secret)
        assert table.policy()["retired_generations"]["files"] == [first, second]
        assert table.file_inventory(operator_secret=secret)["file_generations"][1]["presence"] == "missing"
        assert table.get(proof, "one", decrypt=True) == ({"v": 9, "notes": "secret"}, None)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        assert not db.protected_table("reports").reclaim_retired_file(
            None,
            envelope_sha256=digest,
            operator_secret=secret,
        )


@pytest.mark.parametrize("storage", [af.Storage.LITE, af.Storage.DIRECTORY])
def test_ordinary_schema_setter_rejects_managed_declarations(require_native, tmp_path, storage):
    path = tmp_path / ("records.aflite" if storage == af.Storage.LITE else "records")
    ordinary = {
        "default_type": "record",
        "document_schemas": {
            "record": {"schema": {"type": "object", "properties": {"managed_encryption": {"type": "string"}}}}
        },
    }
    policy = {"field": "notes", "read_role": "reader", "write_role": "author", "decrypt_role": "clinician"}
    create = af.create if storage == af.Storage.LITE else af.open
    with create(path, storage=storage) as db:
        initial = db.get_schema()
        for declaration in (
            {"storage_mode": "protected_document", "managed_encryption": policy},
            {"storage_mode": "document", "managed_encryption": policy},
            {"managed_encryption": policy},
            {"schema": {"managed_encryption": policy}},
            {"managed_encryption": None},
        ):
            with pytest.raises(af.errors.InvalidArgumentError):
                db.set_schema(declaration)
            assert db.get_schema() == initial
        db.set_schema(ordinary)
    with af.open(path, storage=storage) as reopened:
        assert reopened.get_schema() == ordinary


@pytest.mark.parametrize(
    ("relational", "multiple_columns", "file_cipher"),
    [
        pytest.param(False, False, None, id="nested-document"),
        pytest.param(True, False, None, id="relational-bytea"),
        pytest.param(True, True, None, id="relational-multiple-bytea"),
        pytest.param(False, False, "aes256-gcm", id="aes-nested-document"),
        pytest.param(True, True, "aes256-gcm", id="aes-relational-multiple-bytea"),
    ],
)
def test_field_rekey_resumes_across_reopen_and_restores_successor(
    require_native, tmp_path, relational, multiple_columns, file_cipher
):
    from test_file_encryption import write_ring

    secret = secrets.token_bytes(32)
    roles = ["1" * 32, "2" * 32, "3" * 32] if relational else ["reader", "writer", "doctor"]
    fields = (
        {"fields": ["attachment", "notes"]}
        if multiple_columns
        else {"field": "notes" if relational else "patient.notes"}
    )
    grants = {**fields, "read_role": roles[0], "write_role": roles[1], "decrypt_role": roles[2]}
    mode = "protected_relational" if relational else "protected_document"
    revision, catalog_epoch = 7, 4
    options = dict(database="main", issuer="hospital", auth_revision=revision, catalog_epoch=catalog_epoch)
    if file_cipher is not None:
        options["file_cipher"] = file_cipher
    path = tmp_path / "main"
    archive = tmp_path / "successor.afe"
    prior_archive = tmp_path / "predecessor.afe"
    archive_key = write_ring(tmp_path / "archive.keys")
    keys = {scope: {v: secrets.token_hex(32) for v in ("old", "new")} for scope in ("file", "field")}

    def deploy(active, retained):
        for scope, versions in keys.items():
            provider = tmp_path / scope
            with os.fdopen(os.open(provider, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600), "w") as stream:
                json.dump(
                    {
                        "active": active,
                        "keys": [{"id": i, "key": versions[i]} for i in retained],
                    },
                    stream,
                )
            options[scope + "_keyring"] = str(provider)

    # Keep the probe bounded even on the large migration fixture. Both
    # visits values exist, but only one belongs to the requested key.
    sql = "SELECT r._id, r.notes, octet_length(r.notes) FROM reports r WHERE r._id='1' AND r.visits=$1"
    explain = "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) " + sql
    hit = [["1", r"\x" + b"private\x00\x01".hex(), "9"]]

    def token(access, grants):
        return _proof(secret, policy, grants, access, relational=relational, auth_revision=revision)

    def check_generation(owner, expected):
        assert owner.key_dependencies(operator_secret=secret) == expected
        if not relational:
            return
        for visits, rows in ((1, hit), (0, [])):
            proof = token("read", [roles[0], roles[2]])
            assert owner.select(proof, sql, [visits], decrypt=True)["rows"] == rows
            (raw,) = owner.select(proof, explain, [visits], decrypt=True)["rows"][0]
            runtime = json.loads(raw)["runtime"]
            assert runtime["result_rows"] == len(rows)
            (scan,) = [node for node in runtime["nodes"] if node.get("managed_access")]
            assert scan["managed_access"]["public_conditions"] == 1
            assert scan["managed_work"]["decrypted_cells"] == len(rows)
            # A public miss cannot bypass the projection's decrypt grant.
            for statement in (sql, explain):
                with pytest.raises(af.errors.InvalidArgumentError, match="Forbidden"):
                    owner.select(token("read", roles[:1]), statement, [visits], decrypt=True)

    def check_projection(owner):
        grants = [roles[0], roles[2]]
        if multiple_columns:
            proof = _proof(secret, policy, grants, "read", relational=True, sql_projection=2)
            assert owner.get_columns(proof, "1", decrypt=True) == ({"visits": 1}, {"notes": b"private\x00\x01"})
        elif not relational:
            proof = _proof(secret, policy, grants, "read", relational=False, document_projection=["-patient.notes"])
            assert owner.get(proof, "1", decrypt=True) == ({"patient": {"visits": 1}}, None)

    deploy("old", ["old"])
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        columns = "visits BIGINT NOT NULL, notes BYTEA NOT NULL" if relational else ""
        if multiple_columns:
            columns += ", attachment BYTEA NOT NULL"
        db.sql(
            f"CREATE TABLE reports({columns}) WITH (antfly.storage_mode='{mode}', antfly.managed_encryption='{json.dumps(grants)}')"
        )
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        row_count = int(os.environ.get("ANTFLY_FIELD_REKEY_ROWS", "3"))
        assert row_count >= 3

        def suffix(i):
            return i.to_bytes(max(1, (i.bit_length() + 7) // 8), "big")

        for i in reversed(range(row_count)):
            if multiple_columns:
                table.put_columns(
                    token("write", roles[1:2]),
                    str(i),
                    {"visits": i},
                    private_columns={"notes": b"private\x00" + suffix(i), "attachment": b"binary\xff" + suffix(i)},
                )
            elif relational:
                table.put(
                    token("write", roles[1:2]),
                    str(i),
                    {"visits": i},
                    private_bytes=b"private\x00" + suffix(i),
                )
            else:
                table.put(
                    token("write", roles[1:2]),
                    str(i),
                    {"patient": {"notes": str(i), "visits": i}},
                )
        versions = None
        if not relational:
            versions = [table.get_versioned(token("read", roles[:1]), str(i))[1] for i in range(3)]
            assert versions[0] > versions[1] > versions[2]
            public, version = table.get_versioned(token("read", roles[:1]), "1")
            assert version == versions[1]
            assert public == {"patient": {"visits": 1}}
        db.backup_to_file(prior_archive, keyring=archive_key, tables=["reports"])
        original = table.key_dependencies(operator_secret=secret)
        original_report = table.key_dependencies(operator_secret=secret, include_descriptors=True)
        assert original["file_cipher"] == (file_cipher or "aes256-gcm")
        request = _RekeyRequest(
            operation_id=secrets.token_hex(16),
            expected_file_id=original["file_id"],
            file_key_id="new",
            field_key_id="new",
            max_rows=1,
            operator_secret=secret,
        )
    child = path / "embedded" / "tables" / f"{policy['table_id']}.aflite"
    options.pop("file_cipher", None)
    original_image = tmp_path / "before-freeze.aflite"
    shutil.copyfile(child, original_image)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        # Admission with missing successor wrappers leaves the verified source available.
        with pytest.raises(af.errors.AntflyError):
            table.rekey_field(**request)
        assert table.key_dependencies(operator_secret=secret) == original
        assert table.rekey_field(**request, cancel=True)["cancelled"]
        request["operation_id"] = secrets.token_hex(16)
        deploy("old", ["old", "new"])
        wrong_operator: _RekeyRequest = {**request, "operator_secret": secrets.token_bytes(32)}
        with pytest.raises(af.errors.AntflyError):
            table.rekey_field(**wrong_operator)
        assert table.rekey_field(**request) == dict(
            rows_copied=1, complete=False, cancelled=False, file_id=original["file_id"]
        )
        inventory = table.file_inventory(operator_secret=secret)["file_generations"]
        assert [(item["role"], item["presence"]) for item in inventory] == [
            ("active", "file"),
            ("pending", "file"),
        ]
        abandoned_version = inventory[1]["version"]
        abandoned_path = child.parent / f"{policy['table_id']}-{abandoned_version}.aflite"
        deploy("old", ["old"])
        assert table.rekey_field(**request, cancel=True, timeout_ms=60_000)["cleanup"] == "deferred"
        assert abandoned_path.is_file()
        assert table.file_inventory(operator_secret=secret)["file_generations"][1] == {
            "version": abandoned_version,
            "role": "cancelled",
            "presence": "file",
        }
        table.delete(token("write", roles[1:2]), "absent")

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        deploy("old", ["old", "new"])
        with pytest.raises(af.errors.AntflyError):
            table.rekey_field(**request)
        wrong_field_key: _RekeyRequest = {**request, "field_key_id": "old"}
        with pytest.raises(af.errors.AntflyError):
            table.rekey_field(**wrong_field_key, cancel=True)
        assert table.rekey_field(**request, cancel=True, timeout_ms=60_000)["cleanup"] == "removed"
        assert not abandoned_path.exists()
        assert table.rekey_field(**request, cancel=True)["cleanup"] == "absent"
        cancelled_request = request.copy()
        request["operation_id"] = secrets.token_hex(16)
        assert table.rekey_field(**request)["rows_copied"] == 1

    # A valid older image has the same file ID and keys, but is missing this operation's freeze.
    frozen_image = tmp_path / "frozen.aflite"
    child.replace(frozen_image)
    shutil.copyfile(original_image, child)
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError, match="SourceFileChanged"):
            db.protected_table("reports").rekey_field(**request)
    frozen_image.replace(child)

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        check_generation(table, original)
        assert table.get(token("read", roles[:1]), "1")[1] is None
        wrong_operation: _RekeyRequest = {**request, "operation_id": secrets.token_hex(16)}
        wrong_file: _RekeyRequest = {**request, "expected_file_id": secrets.token_hex(16)}
        for action in (
            lambda: table.delete(token("write", roles[1:2]), "1"),
            lambda: table.rewrap_key("field", "new", operator_secret=secret),
            lambda: table.rekey_field(**wrong_operation),
            lambda: table.rekey_field(**wrong_file),
            lambda: db.backup_to_file(archive, keyring=archive_key, tables=["reports"]),
        ):
            with pytest.raises(af.errors.AntflyError):
                action()
        assert not archive.exists()
        assert table.rekey_field(**request)["rows_copied"] == 2
        copied = 2
        bulk: _RekeyRequest = {**request, "max_rows": 128}
        while True:
            result = table.rekey_field(**bulk, stage_only=True)
            assert copied <= result["rows_copied"] <= min(copied + 128, row_count)
            assert result["file_id"] == original["file_id"] and not result["complete"]
            if "staged_file_id" in result:
                break
            assert result["rows_copied"] > copied
            copied = result["rows_copied"]
        assert result["rows_copied"] == row_count
        claim = dict(file_id=result["staged_file_id"], rows_copied=row_count)
        assert claim["file_id"] != original["file_id"]
        with pytest.raises(ValueError):
            table.rekey_field(**request, stage_only=True, cancel=True)
        for wrong in (dict(claim, file_id=original["file_id"]), dict(claim, rows_copied=row_count + 1)):
            with pytest.raises(af.errors.AntflyError):
                table.rekey_field(**request, verified_successor=wrong)
        assert table.rekey_field(**bulk, stage_only=True, verified_successor=claim) == result
        result = table.rekey_field(**request, verified_successor=claim)
        assert result["complete"] and result["file_id"] == claim["file_id"]
        assert table.rekey_field(**request, verified_successor=claim) == result
        assert result["rows_copied"] == row_count and result["file_id"] != original["file_id"]
        assert table.rekey_field(**request) == result
        cleanup_retry = table.rekey_field(**cancelled_request, cancel=True)
        assert cleanup_retry["cleanup"] == "absent" and cleanup_retry["file_id"] == result["file_id"]
        successor = {
            **original,
            "file_id": result["file_id"],
            "file_wrapping_key_id": "new",
            "field_wrapping_key_id": "new",
        }
        check_generation(table, successor)
        abandoned, predecessor = table.policy()["retired_generations"]["files"]
        assert _policy_hex(abandoned["version"]) == abandoned_version
        assert predecessor["version"] is None
        assert _policy_hex(predecessor["keys"]["file_id"]) == original["file_id"]
        assert predecessor["keys"]["file_wrapping_key_id"] == "old"
        assert predecessor["keys"]["field_wrapping_key_id"] == "old"
        table.verify_retired_file(None, operator_secret=secret)
        assert table.retired_key_dependencies(None, operator_secret=secret) == original_report
        db.backup_to_file(archive, keyring=archive_key, tables=["reports"])

    deploy("new", ["new"])
    shutil.rmtree(path)
    prior = tmp_path / "prior"
    with af.open(prior, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(af.errors.AntflyError):
            db.import_encrypted_file(prior_archive, keyring=archive_key)
        assert "reports" not in db.list_tables()
    deploy("old", ["old"])
    with af.open(prior, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.import_encrypted_file(prior_archive, keyring=archive_key)
    with af.open(prior, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        check_generation(table, original)
        check_projection(table)
    deploy("new", ["new"])
    restored = tmp_path / "restored"
    with af.open(restored, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.import_encrypted_file(archive, keyring=archive_key)
    archive.unlink()
    archive_key.unlink()
    with af.open(restored, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert table.rekey_field(**request) == result
        assert table.policy()["policy"] == policy
        assert "retired_generations" not in table.policy()
        assert table.policy().get("file_cipher") == ("aes256_gcm" if file_cipher else None)
        check_generation(table, successor)
        check_projection(table)
        if multiple_columns:
            assert table.get_columns(token("read", [roles[0], roles[2]]), "1", decrypt=True) == (
                {"visits": 1},
                {"notes": b"private\x00\x01", "attachment": b"binary\xff\x01"},
            )
        elif relational:
            assert table.get(token("read", [roles[0], roles[2]]), "1", decrypt=True) == (
                {"visits": 1},
                b"private\x00\x01",
            )
        else:
            assert versions is not None
            assert table.get_versioned(token("read", [roles[0], roles[2]]), "1", decrypt=True) == (
                {"patient": {"visits": 1, "notes": "1"}},
                versions[1],
            )
            assert [table.get_versioned(token("read", roles[:1]), str(i))[1] for i in range(3)] == versions
        for i in range(row_count):
            proof = token("read", [roles[0], roles[2]])
            if multiple_columns:
                assert table.get_columns(proof, str(i), decrypt=True) == (
                    {"visits": i},
                    {"notes": b"private\x00" + suffix(i), "attachment": b"binary\xff" + suffix(i)},
                )
            elif relational:
                assert table.get(proof, str(i), decrypt=True) == ({"visits": i}, b"private\x00" + suffix(i))
            else:
                assert table.get(proof, str(i), decrypt=True) == ({"patient": {"visits": i, "notes": str(i)}}, None)
        if relational:
            # Keep the restored owner open across revocation. An authorized
            # execution cannot grant the same SQL access at the next revision.
            read_roles = [roles[0], roles[2]]
            before = token("read", read_roles)
            assert table.select(before, sql, [1], decrypt=True)["rows"] == hit
            revision += 1
            db.set_protected_table_revisions(revision, catalog_epoch)
            for statement in (sql, explain):
                for visits in (1, 0):
                    with pytest.raises(af.errors.InvalidArgumentError, match="Forbidden"):
                        table.select(before, statement, [visits], decrypt=True)
            check_generation(table, successor)
        table.delete(token("write", roles[1:2]), "1")


def test_document_rekey_with_independent_grants_and_retained_archives(require_native, tmp_path):
    from test_file_encryption import write_ring

    secret = secrets.token_bytes(32)
    count = int(os.environ.get("ANTFLY_DOCUMENT_REKEY_ROWS", "129"))
    note_bytes = int(os.environ.get("ANTFLY_DOCUMENT_REKEY_NOTE_BYTES", "4096"))
    assert note_bytes > 0
    assert count > 128
    source = tmp_path / "source"
    archive_key = write_ring(tmp_path / "archive.keys")
    prior, current = tmp_path / "prior.afe", tmp_path / "current.afe"
    options = dict(database="main", issuer="hospital", auth_revision=7, catalog_epoch=4)
    keys = {
        scope: {stage: {"id": f"{scope}-{stage}", "key": secrets.token_hex(32)} for stage in ("old", "new", "final")}
        for scope in ("file", "field")
    }

    def deploy(file, field):
        for scope, versions in (("file", file), ("field", field)):
            ring = tmp_path / f"{scope}.json"
            with os.fdopen(os.open(ring, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600), "w") as stream:
                json.dump(
                    {"active": keys[scope][versions[0]]["id"], "keys": [keys[scope][v] for v in versions]}, stream
                )
            options[scope + "_keyring"] = str(ring)

    def document(i):
        return {"patient": {"visits": i, "notes": f"note-{i}-" + "n" * note_bytes, "diagnosis": f"condition-{i}"}}

    def proof(*roles):
        return _proof(secret, policy, list(roles), "read", relational=False)

    def check_grants(table, i):
        key = str(i)
        assert table.get(proof("reader"), key) == ({"patient": {"visits": i}}, None)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(proof("reader"), key, decrypt=True)
        for allowed, omitted in (("notes", "diagnosis"), ("diagnosis", "notes")):
            expected = document(i)
            del expected["patient"][omitted]
            assert table.get(proof("reader", allowed), key, decrypt=True) == (expected, None)
            scoped = _proof(
                secret,
                policy,
                ["reader", "notes", "diagnosis"],
                "read",
                relational=False,
                document_projection=[f"patient.{allowed}"],
            )
            assert table.get(scoped, key, decrypt=True) == (expected, None)

    deploy(["old", "new"], ["old", "new", "final"])
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table(
            "reports",
            {
                "storage_mode": "protected_document",
                "managed_encryption": {
                    "fields": ["patient.notes", "patient.diagnosis"],
                    "read_role": "reader",
                    "write_role": "writer",
                    "decrypt_roles": ["notes", "diagnosis"],
                },
            },
        )
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        for top in range(count, 0, -128):
            batch = [(str(i), document(i)) for i in reversed(range(max(0, top - 128), top))]
            table.batch(_proof(secret, policy, ["writer"], "write", relational=False), batch)
        before = table.key_dependencies(operator_secret=secret)
        versions = [table.get_versioned(proof("reader"), str(i))[1] for i in range(count)]
        db.backup_to_file(prior, keyring=archive_key, tables=["reports"])

    # Commit a page in a separate process. Only the request and the on-disk
    # cursor are available when the operator resumes the same rotation.
    request = _RekeyPage(
        operation_id=secrets.token_hex(16),
        expected_file_id=before["file_id"],
        file_key_id="file-new",
        field_key_id="field-new",
        max_rows=128,
    )
    worker = """
import json, sys
import antfly_embedded as af
path, options, secret, request = json.load(sys.stdin)
secret = bytes.fromhex(secret)
with af.open(path, storage=af.Storage.DIRECTORY) as db:
    db.configure_protected_tables(options, signing_secret=secret)
    print(json.dumps(db.protected_table("reports").rekey_field(**request, operator_secret=secret)))
"""
    first = subprocess.run(
        [sys.executable, "-c", worker],
        input=json.dumps([str(source), options, secret.hex(), request]),
        env={**os.environ, "PYTHONPATH": str(Path(af.__file__).resolve().parents[1])},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert first.returncode == 0, first.stderr
    progress = json.loads(first.stdout)
    assert progress["rows_copied"] == 128 and not progress["complete"]

    # A new operator may have retired either field key too soon. Opening
    # both file envelopes alone must not allow the frozen copy to advance.
    pending = None
    # A missing requested successor fails keyring validation. A missing
    # predecessor fails when the engine unwraps the existing field key.
    for field, expected_error in (
        ("old", r": InvalidArgument$"),
        ("new", "protected table wrapping key unavailable"),
    ):
        deploy(["new", "old"], [field])
        with af.open(source, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            table = db.protected_table("reports")
            inventory = table.file_inventory(operator_secret=secret)
            if pending is None:
                pending = inventory
                assert [(f["role"], f["presence"]) for f in inventory["file_generations"]] == [
                    ("active", "file"),
                    ("pending", "file"),
                ]
            assert inventory == pending
            with pytest.raises(af.errors.InvalidArgumentError, match=expected_error):
                table.rekey_field(**request, operator_secret=secret)
            assert table.file_inventory(operator_secret=secret) == pending
            if field == "old":
                check_grants(table, 0)
            else:
                with pytest.raises(af.errors.InvalidArgumentError, match="protected table wrapping key unavailable"):
                    table.get(proof("reader", "notes"), "0", decrypt=True)

    deploy(["new", "old"], ["new", "old", "final"])
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        check_grants(table, 0)
        check_grants(table, count - 1)
        with pytest.raises(af.errors.AntflyError):
            table.rewrap_key("field", "field-final", operator_secret=secret)
        # Neither failed retry may reset the cursor or consume a row.
        single_row: _RekeyPage = {**request, "max_rows": 1}
        progress = table.rekey_field(**single_row, operator_secret=secret)
        assert progress["rows_copied"] == 129
        while not progress["complete"]:
            copied = progress["rows_copied"]
            progress = table.rekey_field(**request, operator_secret=secret)
            assert copied <= progress["rows_copied"] <= min(count, copied + 128)
            assert progress["complete"] or progress["rows_copied"] > copied
        assert progress["rows_copied"] == count and progress["file_id"] != before["file_id"]
        assert table.rewrap_key("field", "field-final", operator_secret=secret)
        after = table.key_dependencies(operator_secret=secret)
        assert after == {
            **before,
            "file_id": progress["file_id"],
            "file_wrapping_key_id": "file-new",
            "field_wrapping_key_id": "field-final",
        }
        db.backup_to_file(current, keyring=archive_key, tables=["reports"])
        (retired,) = table.policy()["retired_generations"]["files"]
        assert retired["version"] is None
        assert retired["keys"]["field_wrapping_key_id"] == "field-old"
        assert retired["keys"]["file_wrapping_key_id"] == "file-old"
        digest = bytes(retired["keys"]["file_envelope_sha256"])

    # The live table now needs only successor keys. Local reclamation must
    # authenticate the predecessor separately, even with its exact digest.
    deploy(["new", "old"], ["final"])
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert table.key_dependencies(operator_secret=secret) == after
        check_grants(table, 128)
        with pytest.raises(af.errors.InvalidArgumentError, match="protected table wrapping key unavailable"):
            table.reclaim_retired_file(None, envelope_sha256=digest, operator_secret=secret)
        assert table.file_inventory(operator_secret=secret)["file_generations"][1] == {
            "version": None,
            "role": "retired",
            "presence": "file",
        }
        deploy(["new", "old"], ["final", "old"])
        table.verify_retired_file(None, operator_secret=secret)
        assert table.reclaim_retired_file(None, envelope_sha256=digest, operator_secret=secret)

    deploy(["new"], ["final"])
    with af.open(source, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert not table.reclaim_retired_file(None, envelope_sha256=digest, operator_secret=secret)
        assert table.file_inventory(operator_secret=secret)["file_generations"][1]["presence"] == "missing"
        assert table.key_dependencies(operator_secret=secret) == after
        check_grants(table, count - 1)
    shutil.rmtree(source)

    for archive, expected, file, field, wrong in (
        (prior, before, "old", "old", "final"),
        (current, after, "new", "final", "new"),
    ):
        restored = tmp_path / archive.stem
        # A correct archive and file key alone must not publish any rows.
        deploy([file], [wrong])
        with af.open(restored, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            with pytest.raises(af.errors.AntflyError):
                db.import_encrypted_file(archive, keyring=archive_key)
            assert "reports" not in db.list_tables()
        deploy([file], [field])
        with af.open(restored, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            db.import_encrypted_file(archive, keyring=archive_key)
        archive.unlink()
        with af.open(restored, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            table = db.protected_table("reports")
            assert table.key_dependencies(operator_secret=secret) == expected
            for i in (0, 127, 128, count - 1):
                check_grants(table, i)
            for i, version in enumerate(versions):
                assert table.get_versioned(proof("reader", "notes", "diagnosis"), str(i), decrypt=True) == (
                    document(i),
                    version,
                )
