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
import json
import os
import secrets
from unittest.mock import Mock

import pytest

from recovery.lifecycle import advance


def rotation():
    return dict(
        operation="rotate",
        table="docs",
        operation_id="aa" * 16,
        expected_file_id="bb" * 16,
        file_key_id="new",
        field_key_id="new",
        max_rows=2,
    )


def test_rotate_checkpoint_and_cancel(tmp_path):
    db = Mock()
    table = db.protected_table.return_value
    secret = secrets.token_bytes(32)
    path = tmp_path / "state"
    plan = rotation()

    def run(**kwargs):
        return advance(db, plan, path, operator_secret=secret, **kwargs)

    assert run(dry_run=True)["phase"] == "planned"
    assert not path.exists() and not db.mock_calls
    table.rekey_field.return_value = dict(
        rows_copied=2, cancelled=False, complete=False, file_id="bb" * 16
    )
    assert run()["rows"] == 2
    assert not path.stat().st_mode & 0o077
    with pytest.raises(ValueError, match="plan changed"):
        advance(db, dict(plan, max_rows=1), path, operator_secret=secret)
    with pytest.raises(ValueError, match="stalled"):
        run()
    table.key_dependencies.return_value = dict(file_id="cc" * 16)
    previous = path.read_bytes()
    calls = table.rekey_field.call_count
    with pytest.raises(ValueError, match="source changed before cancellation"):
        run(cancel=True)
    assert path.read_bytes() == previous
    assert table.rekey_field.call_count == calls
    table.key_dependencies.return_value = dict(file_id=plan["expected_file_id"])
    table.rekey_field.return_value = dict(cancelled=True, cleanup="deferred")
    with pytest.raises(ValueError, match="deferred"):
        run(cancel=True)
    with pytest.raises(ValueError, match="explicit cancellation"):
        run()
    table.rekey_field.return_value = dict(cancelled=True, cleanup="absent")
    assert run(cancel=True)["phase"] == "cancelled"
    path.write_text(json.dumps(dict(json.loads(path.read_text()), phase="planned")))
    with pytest.raises(ValueError, match="unauthenticated"):
        run()


@pytest.mark.parametrize("rows", [True, 0, 129])
def test_invalid_page(tmp_path, rows):
    with pytest.raises(ValueError, match="batch size"):
        advance(
            None,
            dict(rotation(), max_rows=rows),
            tmp_path / "missing",
            operator_secret=None,
            dry_run=True,
        )


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires configured embedded library"
)
def test_embedded_lifecycle(tmp_path, monkeypatch):
    import antfly_embedded as af

    source = tmp_path / "plain.aflite"
    with af.create(source, storage=af.Storage.LITE) as writer:
        writer.batch_json(
            {"inserts": {str(i): {"notes": "private", "count": i} for i in range(5)}}
        )
    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
    }
    for scope in ("file_keyring", "field_keyring"):
        path = tmp_path / scope
        with path.open("x") as stream:
            os.fchmod(stream.fileno(), 0o600)
            json.dump(
                {
                    "active": "old",
                    "keys": [
                        {"id": key, "key": secrets.token_hex(32)}
                        for key in ("old", "new")
                    ],
                },
                stream,
            )
        options[scope] = str(path)
    schema = {
        "storage_mode": "protected_document",
        "managed_encryption": {
            "field": "notes",
            "read_role": "reader",
            "write_role": "writer",
            "decrypt_role": "decryptor",
        },
    }
    migration = dict(
        operation="migrate",
        table="docs",
        schema=schema,
        source=str(source),
        source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
    )

    def step(plan, **kwargs):
        with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            return advance(
                db, plan, tmp_path / plan["operation"], operator_secret=secret, **kwargs
            )

    staged = step(migration)
    assert staged["phase"] == "staged" and staged["rows"] == 5
    source.unlink()
    from recovery import lifecycle

    save = lifecycle._save

    def interrupted(path, directory, state, secret):
        if state["phase"] == "complete":
            raise OSError("lost reply")
        return save(path, directory, state, secret)

    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", interrupted)
        with pytest.raises(OSError, match="lost reply"):
            step(migration)
    assert step(migration)["phase"] == "complete"
    assert step(migration)["file_id"] == staged["file_id"]
    from recovery import managed

    # An abandoned partial successor must not remain a permanent blocker
    # after the native cleanup has removed its only file.
    cancelled = dict(
        rotation(), operation_id="ee" * 16, expected_file_id=staged["file_id"]
    )
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        state = advance(db, cancelled, tmp_path / "aborted", operator_secret=secret)
        assert state["phase"] == "copying"
    with pytest.raises(ValueError, match="unexpected managed generation"):
        managed.inspect(tmp_path / "db", options, secret)
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        state = advance(
            db, cancelled, tmp_path / "aborted", operator_secret=secret, cancel=True
        )
        assert state["phase"] == "cancelled"
    after_cancel = managed.inspect(tmp_path / "db", options, secret)
    (candidate,) = after_cancel["tables"]["docs"]["retired"]
    assert candidate["role"] == "cancelled" and candidate["presence"] == "missing"
    assert candidate["reclaim_plan_sha256"] is None
    rotate = dict(rotation(), expected_file_id=staged["file_id"])
    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", interrupted)
        with pytest.raises(OSError, match="lost reply"):
            for _ in range(4):
                step(rotate)
    previous = (tmp_path / "rotate").read_bytes()
    with pytest.raises(ValueError, match="source changed before cancellation"):
        step(rotate, cancel=True)
    assert (tmp_path / "rotate").read_bytes() == previous
    state = step(rotate)
    assert state["phase"] == "complete" and state["rows"] == 5
    assert step(rotate) == state
    with pytest.raises(ValueError, match="active file changed"):
        step(migration)
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        retired = next(
            item
            for item in db.protected_table("docs").policy()["retired_generations"][
                "files"
            ]
            if item["version"] is None
        )
        digest = retired["keys"]["file_envelope_sha256"]
        digest = (digest.encode() if isinstance(digest, str) else bytes(digest)).hex()
    verify = dict(
        operation="recover",
        table="docs",
        version=None,
        expected_file_id=state["file_id"],
        envelope_sha256=digest,
    )
    with af.open(tmp_path / "db", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        with pytest.raises(ValueError, match="digest changed"):
            advance(
                db,
                dict(verify, envelope_sha256="00" * 32),
                tmp_path / "wrong",
                operator_secret=secret,
            )
    assert step(verify)["phase"] == "complete"
    retire = dict(verify, operation="retire")
    with pytest.raises(ValueError, match="verify before reclaim"):
        step(retire, reclaim=True)
    assert step(retire)["phase"] == "verified"
    with monkeypatch.context() as patch:
        patch.setattr(lifecycle, "_save", interrupted)
        with pytest.raises(OSError, match="lost reply"):
            step(retire, reclaim=True)
    with pytest.raises(ValueError, match="explicit reclaim"):
        step(retire)
    assert step(retire, reclaim=True)["phase"] == "complete"
    assert step(retire, reclaim=True)["phase"] == "complete"
    with pytest.raises(ValueError, match="missing predecessor"):
        step(verify)


def test_scope_binds_checkpoint_to_store(tmp_path):
    import managed_lifecycle

    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(rotation()))
    db = Mock()
    secret = secrets.token_bytes(32)
    checkpoint = tmp_path / "rotation"
    preview = managed_lifecycle.run(
        [
            "--directory",
            str(tmp_path),
            "--options",
            "unused",
            "--operator-secret-file",
            "unused",
            "advance",
            "--plan",
            str(plan),
            "--checkpoint",
            str(checkpoint),
            "--dry-run",
        ]
    )
    assert preview["phase"] == "planned" and not checkpoint.exists()
    db.protected_table.return_value.rekey_field.return_value = dict(
        cancelled=False,
        complete=False,
        rows_copied=1,
        file_id=rotation()["expected_file_id"],
    )
    advance(db, rotation(), checkpoint, operator_secret=secret, store="a")
    with pytest.raises(ValueError, match="store changed"):
        advance(db, rotation(), checkpoint, operator_secret=secret, store="b")
    db.protected_table.return_value.rekey_field.assert_called_once()


@pytest.mark.parametrize("kind", ["migrate", "rotate", "retire"])
def test_completed_retry_rechecks_live_evidence_without_mutation(tmp_path, kind):
    from recovery import lifecycle

    secret = secrets.token_bytes(32)
    path = tmp_path / "checkpoint"
    file_id = "cc" * 16
    plan = {
        "rotate": rotation(),
        "migrate": dict(
            operation="migrate",
            table="docs",
            source="source",
            source_sha256="ea" * 32,
            schema={"managed_encryption": {}},
        ),
        "retire": dict(
            operation="retire",
            table="docs",
            expected_file_id=file_id,
            version=None,
            envelope_sha256="ee" * 32,
        ),
    }[kind]
    db = Mock()
    db.list_tables.return_value = ["docs"]
    table = db.protected_table.return_value
    keys = dict(
        file_id=file_id, file_wrapping_key_id="new", field_wrapping_key_id="new"
    )
    table.key_dependencies.return_value = keys
    retired = dict(role="retired", version=None, presence="missing")
    table.file_inventory.return_value = dict(
        file_generations=[
            dict(role="active", version="aa" * 16, presence="file"),
            retired,
        ]
    )
    history = dict(version=None, keys=dict(file_envelope_sha256=[238] * 32))
    table.policy.return_value = dict(retired_generations=dict(files=[history]))

    def retry():
        return advance(db, plan, path, operator_secret=secret, reclaim=kind == "retire")

    state = advance(db, plan, path, operator_secret=secret, dry_run=True)
    state["phase"] = "complete"
    if kind != "retire":
        state.update(file_id=file_id, rows=42)
    path.write_text(json.dumps(dict(state, tag=lifecycle._tag(state, secret))))
    path.chmod(0o600)
    original = path.stat()
    assert retry() == state
    if kind == "migrate":
        db.list_tables.return_value = []
        with pytest.raises(ValueError, match="no longer published"):
            retry()
        db.list_tables.return_value = ["docs"]
    elif kind == "rotate":
        keys["field_wrapping_key_id"] = "old"
        with pytest.raises(ValueError, match="unexpected successor key"):
            retry()
    else:
        retired["presence"] = "file"
        with pytest.raises(ValueError, match="reappeared"):
            retry()
        retired["presence"] = "missing"
        history["keys"]["file_envelope_sha256"] = [0] * 32
        with pytest.raises(ValueError, match="digest changed"):
            retry()
    keys["file_id"] = "aa" * 16
    with pytest.raises(ValueError, match="active file changed"):
        retry()
    db.migrate_plaintext_table.assert_not_called()
    table.rekey_field.assert_not_called()
    table.reclaim_retired_file.assert_not_called()
    assert os.path.samestat(original, path.stat())
    assert original.st_mtime_ns == path.stat().st_mtime_ns


def test_completed_retirement_requires_exact_bound_plan(tmp_path):
    from recovery import lifecycle

    plan = dict(
        operation="retire",
        table="docs",
        expected_file_id="aa" * 16,
        version=None,
        envelope_sha256="ee" * 32,
    )
    store = [str(tmp_path), 123, 456, "alice"]
    path = tmp_path / "retired"
    secret = secrets.token_bytes(32)

    def read(target=plan, binding=store):
        return lifecycle.completed_retirement(
            target, path, operator_secret=secret, store=binding
        )

    with pytest.raises(ValueError, match="missing completed"):
        read()
    state = advance(None, plan, path, operator_secret=secret, dry_run=True, store=store)
    for phase in ("verified", "reclaiming", "complete"):
        state["phase"] = phase
        path.write_text(json.dumps(dict(state, tag=lifecycle._tag(state, secret))))
        path.chmod(0o600)
        if phase != "complete":
            with pytest.raises(ValueError, match="missing completed"):
                read()
    assert read() == state["plan_sha256"]
    with pytest.raises(ValueError, match="expected retirement"):
        read(dict(plan, operation="recover"))
    with pytest.raises(ValueError, match="plan changed"):
        read(dict(plan, version="ff" * 16))
    with pytest.raises(ValueError, match="store changed"):
        read(binding=[str(tmp_path), 123, 789, "alice"])
    with pytest.raises(ValueError, match="missing lifecycle store"):
        read(binding=None)
    with pytest.raises(ValueError, match="unauthenticated"):
        lifecycle.completed_retirement(
            plan, path, operator_secret=secrets.token_bytes(32), store=store
        )
